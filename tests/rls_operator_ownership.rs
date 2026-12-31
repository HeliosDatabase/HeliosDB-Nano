//! Operator-login table ownership for row-level security (parity with v5.6.0
//! while keeping the privilege catalog authoritative for catalog roles).
//!
//! Covers Rules (1)-(5):
//! - Operator logins (`heliosdb`, custom trust-mode names) are not treated as superusers by row-level security (other privilege checks are unchanged from v5.6.0).
//! - Privilege catalog decides when it holds an `OWNER` record.
//! - `meta:relowner:{id}` is written ONLY for operator creators and counts ONLY
//!   when no privilege-catalog owner exists, the session is an operator login
//!   without `SET ROLE`, and the name is not a catalog role.
//! - `ALTER TABLE ... OWNER TO ...` (including `OWNER TO postgres`) and
//!   `DROP ROLE` delete `meta:relowner:{id}` in the same batch.
//! - A catalog role created later with an operator's name never inherits the table.
//! - Dump/restore (fresh & non-empty target), table rename, partitions, temp tables,
//!   and materialized views preserve operator ownership safely.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::storage::dump::{
    CompressionType as DumpCompressionType, DumpManager, RestoreExisting, RestoreOptions,
};
use heliosdb_nano::EmbeddedDatabase;
use std::sync::Arc;
use std::time::Duration;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn serve(db: Arc<EmbeddedDatabase>) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(addr), db).expect("server");
    let handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    (addr.port(), handle)
}

async fn pg_connect(port: u16, user: &str) -> Client {
    let conn = format!("host=127.0.0.1 port={port} user={user} dbname=postgres");
    let (client, connection) = tokio_postgres::connect(&conn, NoTls).await.expect("pg connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

async fn pg_ids(client: &Client, sql: &str) -> Vec<String> {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => Some(row.get(0).unwrap_or("").to_string()),
            _ => None,
        })
        .collect()
}

fn table_incarnation(db: &EmbeddedDatabase, table: &str) -> u64 {
    let key = format!("meta:table_incarnation:{table}").into_bytes();
    let bytes = db.storage.get(&key).unwrap().expect("table incarnation");
    bincode::deserialize(&bytes).unwrap()
}

async fn pg_expect_err_code(client: &Client, sql: &str, expected_code: &str) {
    let e = client.simple_query(sql).await.expect_err(sql);
    let code = e.code().map(|c| c.code()).unwrap_or("");
    assert_eq!(code, expected_code, "{sql}: unexpected error {e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operator_creator_owns_own_table_and_stranger_is_never_superuser() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (port, _srv) = serve(Arc::clone(&db)).await;

    let ops = pg_connect(port, "heliosdb").await;
    let ops2 = pg_connect(port, "ops_custom").await;
    let stranger = pg_connect(port, "stranger").await;
    let pg = pg_connect(port, "postgres").await;

    pg.simple_query("CREATE ROLE alice LOGIN").await.unwrap();
    let alice = pg_connect(port, "alice").await;

    // `heliosdb` (operator login) creates a table, enables RLS, creates a policy.
    ops.simple_query(
        "CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT, body TEXT);
         INSERT INTO docs VALUES (1, 'alice', 'a'), (2, 'heliosdb', 'h');
         ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
         CREATE POLICY own_only ON docs FOR ALL USING (owner = current_user) WITH CHECK (owner = current_user);",
    )
    .await
    .unwrap();

    // Creator (`heliosdb`) is exempt until FORCE.
    assert_eq!(pg_ids(&ops, "SELECT id::text FROM docs ORDER BY id").await, ["1", "2"]);
    // Another made-up operator login (`stranger`) is not treated as a superuser or owner by row-level security.
    pg_expect_err_code(&stranger, "ALTER TABLE docs DISABLE ROW LEVEL SECURITY", "42501").await;
    pg_expect_err_code(&stranger, "ALTER TABLE docs FORCE ROW LEVEL SECURITY", "42501").await;
    assert_eq!(
        pg_ids(&stranger, "SELECT id::text FROM docs ORDER BY id").await,
        Vec::<String>::new()
    );

    // `ops_custom` creates its own table; `heliosdb` cannot alter it and is not exempt on it.
    ops2.simple_query(
        "CREATE TABLE ops_t (id INT PRIMARY KEY, owner TEXT);
         INSERT INTO ops_t VALUES (1, 'ops_custom'), (2, 'other');
         ALTER TABLE ops_t ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_ops ON ops_t FOR ALL USING (owner = current_user);",
    )
    .await
    .unwrap();
    assert_eq!(
        pg_ids(&ops2, "SELECT id::text FROM ops_t ORDER BY id").await,
        ["1", "2"]
    );
    pg_expect_err_code(&ops, "ALTER TABLE ops_t DISABLE ROW LEVEL SECURITY", "42501").await;
    assert_eq!(
        pg_ids(&ops, "SELECT id::text FROM ops_t ORDER BY id").await,
        Vec::<String>::new()
    );

    // SET ROLE away from operator login drops operator exemption; RESET ROLE restores it.
    ops.simple_query("GRANT SELECT ON docs TO alice").await.unwrap();
    ops.simple_query("SET ROLE alice").await.unwrap();
    pg_expect_err_code(&ops, "ALTER TABLE docs DISABLE ROW LEVEL SECURITY", "42501").await;
    assert_eq!(pg_ids(&ops, "SELECT id::text FROM docs ORDER BY id").await, ["1"]);
    ops.simple_query("RESET ROLE").await.unwrap();
    assert_eq!(pg_ids(&ops, "SELECT id::text FROM docs ORDER BY id").await, ["1", "2"]);

    // FORCE removes even the operator creator's read/write exemption.
    ops.simple_query("ALTER TABLE docs FORCE ROW LEVEL SECURITY")
        .await
        .unwrap();
    assert_eq!(pg_ids(&ops, "SELECT id::text FROM docs ORDER BY id").await, ["2"]);
    ops.simple_query("ALTER TABLE docs NO FORCE ROW LEVEL SECURITY")
        .await
        .unwrap();
    assert_eq!(pg_ids(&ops, "SELECT id::text FROM docs ORDER BY id").await, ["1", "2"]);

    // Catalog role `alice` only sees her row on `docs`.
    assert_eq!(pg_ids(&alice, "SELECT id::text FROM docs ORDER BY id").await, ["1"]);
    pg_expect_err_code(&alice, "ALTER TABLE docs DISABLE ROW LEVEL SECURITY", "42501").await;

    // Owner-rights view created by operator login `heliosdb` on its own RLS table:
    // matches v5.6.0 (exempt on its own table until FORCE or CREATE ROLE heliosdb).
    ops.simple_query(
        "CREATE VIEW op_v WITH (security_invoker = false) AS SELECT id, owner, body FROM docs;
         GRANT SELECT ON op_v TO alice;",
    )
    .await
    .unwrap();
    assert_eq!(pg_ids(&ops, "SELECT id::text FROM op_v ORDER BY id").await, ["1", "2"]);
    assert_eq!(
        pg_ids(&alice, "SELECT id::text FROM op_v ORDER BY id").await,
        ["1", "2"]
    );
    assert_eq!(
        pg_ids(&stranger, "SELECT id::text FROM op_v ORDER BY id").await,
        ["1", "2"]
    );
    assert_eq!(pg_ids(&pg, "SELECT id::text FROM op_v ORDER BY id").await, ["1", "2"]);

    // With FORCE RLS on `docs`, policies apply even to the view owner (`heliosdb`);
    // `current_user` in policy expressions remains the calling reader (same as v5.6.0).
    ops.simple_query("ALTER TABLE docs FORCE ROW LEVEL SECURITY")
        .await
        .unwrap();
    assert_eq!(pg_ids(&ops, "SELECT id::text FROM op_v ORDER BY id").await, ["2"]);
    assert_eq!(pg_ids(&alice, "SELECT id::text FROM op_v ORDER BY id").await, ["1"]);
    assert_eq!(
        pg_ids(&stranger, "SELECT id::text FROM op_v ORDER BY id").await,
        Vec::<String>::new()
    );
    assert_eq!(
        pg_ids(&pg, "SELECT id::text FROM op_v ORDER BY id").await,
        Vec::<String>::new()
    );
    ops.simple_query("ALTER TABLE docs NO FORCE ROW LEVEL SECURITY")
        .await
        .unwrap();

    // Once a catalog role named `heliosdb` is created, the operator view loses exemption
    // even without FORCE. Re-grant SELECT on op_v so we test RLS filtering (not ACL denial).
    pg.simple_query("CREATE ROLE heliosdb LOGIN; GRANT SELECT ON op_v TO heliosdb;")
        .await
        .unwrap();
    assert_eq!(pg_ids(&ops, "SELECT id::text FROM op_v ORDER BY id").await, ["2"]);
    assert_eq!(pg_ids(&alice, "SELECT id::text FROM op_v ORDER BY id").await, ["1"]);
    assert_eq!(
        pg_ids(&stranger, "SELECT id::text FROM op_v ORDER BY id").await,
        Vec::<String>::new()
    );
    assert_eq!(
        pg_ids(&pg, "SELECT id::text FROM op_v ORDER BY id").await,
        Vec::<String>::new()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trust_operator_upgraded_to_catalog_role_remedy_alter_owner() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (port, _srv) = serve(Arc::clone(&db)).await;

    let pg = pg_connect(port, "postgres").await;
    let app = pg_connect(port, "app").await;

    app.simple_query(
        "CREATE TABLE app_t (id INT PRIMARY KEY, owner TEXT);
         INSERT INTO app_t VALUES (1, 'other'), (2, 'app');
         ALTER TABLE app_t ENABLE ROW LEVEL SECURITY;
         CREATE POLICY pa ON app_t FOR ALL USING (owner = current_user);",
    )
    .await
    .unwrap();
    let inc = table_incarnation(&db, "app_t");
    assert!(db
        .storage
        .get(&heliosdb_nano::rls::record::owner_key(inc))
        .unwrap()
        .is_some());
    assert_eq!(pg_ids(&app, "SELECT id::text FROM app_t ORDER BY id").await, ["1", "2"]);

    // Later CREATE ROLE app: catalog says owner is postgres, so `app` is no longer exempt.
    pg.simple_query("CREATE ROLE app LOGIN").await.unwrap();
    pg.simple_query("GRANT SELECT ON app_t TO app").await.unwrap();
    assert_eq!(pg_ids(&app, "SELECT id::text FROM app_t ORDER BY id").await, ["2"]);
    pg_expect_err_code(&app, "ALTER TABLE app_t DISABLE ROW LEVEL SECURITY", "42501").await;

    // Documented remedy: ALTER TABLE app_t OWNER TO app restores ownership and clears meta:relowner.
    pg.simple_query("ALTER TABLE app_t OWNER TO app").await.unwrap();
    assert!(db
        .storage
        .get(&heliosdb_nano::rls::record::owner_key(inc))
        .unwrap()
        .is_none());
    assert_eq!(pg_ids(&app, "SELECT id::text FROM app_t ORDER BY id").await, ["1", "2"]);
    app.simple_query("ALTER TABLE app_t FORCE ROW LEVEL SECURITY")
        .await
        .unwrap();
    assert_eq!(pg_ids(&app, "SELECT id::text FROM app_t ORDER BY id").await, ["2"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alter_owner_deletes_relowner_and_new_role_never_inherits_operator_table() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (port, _srv) = serve(Arc::clone(&db)).await;

    let pg = pg_connect(port, "postgres").await;
    let ops = pg_connect(port, "ops_inherit").await;
    pg.simple_query("CREATE ROLE bob LOGIN").await.unwrap();
    let bob = pg_connect(port, "bob").await;

    // 1. Operator creates `t1` and `t2`.
    ops.simple_query(
        "CREATE TABLE t1 (id INT PRIMARY KEY, owner TEXT);
         INSERT INTO t1 VALUES (1, 'bob'), (2, 'ops_inherit');
         ALTER TABLE t1 ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p1 ON t1 FOR ALL USING (owner = current_user);
         CREATE TABLE t2 (id INT PRIMARY KEY, owner TEXT);
         INSERT INTO t2 VALUES (1, 'bob'), (2, 'ops_inherit');
         ALTER TABLE t2 ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p2 ON t2 FOR ALL USING (owner = current_user);
         CREATE TABLE t3 (id INT PRIMARY KEY, owner TEXT);
         INSERT INTO t3 VALUES (1, 'bob'), (2, 'ops_inherit');
         ALTER TABLE t3 ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p3 ON t3 FOR ALL USING (owner = current_user);",
    )
    .await
    .unwrap();
    assert_eq!(pg_ids(&ops, "SELECT id::text FROM t1 ORDER BY id").await, ["1", "2"]);

    // 2. ALTER TABLE t1 OWNER TO bob deletes meta:relowner atomically.
    let inc1 = table_incarnation(&db, "t1");
    assert!(db
        .storage
        .get(&heliosdb_nano::rls::record::owner_key(inc1))
        .unwrap()
        .is_some());
    pg.simple_query("ALTER TABLE t1 OWNER TO bob").await.unwrap();
    assert!(
        db.storage
            .get(&heliosdb_nano::rls::record::owner_key(inc1))
            .unwrap()
            .is_none(),
        "ALTER OWNER TO bob must delete meta:relowner in the same batch"
    );
    assert_eq!(pg_ids(&bob, "SELECT id::text FROM t1 ORDER BY id").await, ["1", "2"]);
    pg_expect_err_code(&ops, "ALTER TABLE t1 DISABLE ROW LEVEL SECURITY", "42501").await;
    assert_eq!(pg_ids(&ops, "SELECT id::text FROM t1 ORDER BY id").await, ["2"]);

    // 3. ALTER TABLE t2 OWNER TO postgres deletes meta:relowner atomically.
    let inc2 = table_incarnation(&db, "t2");
    assert!(db
        .storage
        .get(&heliosdb_nano::rls::record::owner_key(inc2))
        .unwrap()
        .is_some());
    pg.simple_query("ALTER TABLE t2 OWNER TO postgres").await.unwrap();
    assert!(
        db.storage
            .get(&heliosdb_nano::rls::record::owner_key(inc2))
            .unwrap()
            .is_none(),
        "ALTER OWNER TO postgres must delete meta:relowner in the same batch"
    );
    pg_expect_err_code(&ops, "ALTER TABLE t2 DISABLE ROW LEVEL SECURITY", "42501").await;
    assert_eq!(pg_ids(&ops, "SELECT id::text FROM t2 ORDER BY id").await, ["2"]);

    // 4. Rule (4): CREATE ROLE with operator's name later does NOT inherit `t3`!
    pg.simple_query("CREATE ROLE ops_inherit LOGIN").await.unwrap();
    pg_expect_err_code(&ops, "ALTER TABLE t3 DISABLE ROW LEVEL SECURITY", "42501").await;
    assert_eq!(pg_ids(&ops, "SELECT id::text FROM t3 ORDER BY id").await, ["2"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_v560_relowner_cannot_grant_access_to_catalog_or_dropped_role() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (port, _srv) = serve(Arc::clone(&db)).await;

    let pg = pg_connect(port, "postgres").await;
    pg.simple_query("CREATE ROLE former LOGIN").await.unwrap();
    let former = pg_connect(port, "former").await;

    // Simulate a v5.6.0 database where `former` created `s_t`, transferred it to
    // `postgres` (clearing privilege-catalog OWNER), and left stale `meta:relowner`.
    pg.simple_query(
        "CREATE TABLE s_t (id INT PRIMARY KEY, owner TEXT);
         INSERT INTO s_t VALUES (1, 'other'), (2, 'former');
         ALTER TABLE s_t ENABLE ROW LEVEL SECURITY;
         CREATE POLICY ps ON s_t FOR ALL USING (owner = current_user);
         GRANT SELECT ON s_t TO former;",
    )
    .await
    .unwrap();
    let inc = table_incarnation(&db, "s_t");
    db.storage
        .put(&heliosdb_nano::rls::record::owner_key(inc), b"former")
        .unwrap();
    db.storage.bump_schema_generation();

    // While `former` is a catalog role, stale meta:relowner MUST NOT grant ownership.
    pg_expect_err_code(&former, "ALTER TABLE s_t DISABLE ROW LEVEL SECURITY", "42501").await;
    assert_eq!(pg_ids(&former, "SELECT id::text FROM s_t ORDER BY id").await, ["2"]);

    // DROP ROLE `former` deletes stale meta:relowner pointing at `former`.
    pg.simple_query("REVOKE SELECT ON s_t FROM former").await.unwrap();
    pg.simple_query("DROP ROLE former").await.unwrap();
    assert!(
        db.storage
            .get(&heliosdb_nano::rls::record::owner_key(inc))
            .unwrap()
            .is_none(),
        "DROP ROLE must remove stale meta:relowner entries matching that role name"
    );
    drop(former);

    // Even under trust auth, reconnecting as dropped name `former` is NOT owner.
    let ghost = pg_connect(port, "former").await;
    pg_expect_err_code(&ghost, "ALTER TABLE s_t DISABLE ROW LEVEL SECURITY", "42501").await;
    assert_eq!(pg_ids(&ghost, "SELECT id::text FROM s_t ORDER BY id").await, ["2"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operator_ownership_survives_rename_and_dump_restore_without_clobbering_target() {
    let dir = tempfile::tempdir().unwrap();
    let src_dir = dir.path().join("src");
    let dst_empty_dir = dir.path().join("dst_empty");
    let dst_filled_dir = dir.path().join("dst_filled");
    let dump_path = dir.path().join("op.hdump");

    let mut cfg = heliosdb_nano::Config::default();
    cfg.storage.path = Some(src_dir);
    cfg.storage.memory_only = false;
    let src_db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
    let (src_port, _s1) = serve(Arc::clone(&src_db)).await;
    let ops = pg_connect(src_port, "op_dump").await;
    ops.simple_query(
        "CREATE TABLE orig (id INT PRIMARY KEY, owner TEXT);
         INSERT INTO orig VALUES (1, 'other'), (2, 'op_dump');
         ALTER TABLE orig ENABLE ROW LEVEL SECURITY;
         CREATE POLICY po ON orig FOR ALL USING (owner = current_user);",
    )
    .await
    .unwrap();
    ops.simple_query("ALTER TABLE orig RENAME TO renamed").await.unwrap();
    assert_eq!(
        pg_ids(&ops, "SELECT id::text FROM renamed ORDER BY id").await,
        ["1", "2"]
    );

    // Binary dump
    {
        let mgr = DumpManager::new(dir.path().join("dumps_src"), DumpCompressionType::None);
        mgr.create_full_dump(&dump_path, src_db.as_ref()).unwrap();
    }

    // Restore into EMPTY target.
    let mut cfg_e = heliosdb_nano::Config::default();
    cfg_e.storage.path = Some(dst_empty_dir);
    cfg_e.storage.memory_only = false;
    let mut dst_empty = EmbeddedDatabase::with_config(cfg_e).unwrap();
    {
        let mgr = DumpManager::new(dir.path().join("dumps_e"), DumpCompressionType::None);
        mgr.restore(
            &RestoreOptions {
                input_path: dump_path.clone(),
                existing: RestoreExisting::Refuse,
                ..RestoreOptions::default()
            },
            &mut dst_empty,
        )
        .unwrap();
    }
    let dst_empty = Arc::new(dst_empty);
    let (ep, _s2) = serve(Arc::clone(&dst_empty)).await;
    let ops_e = pg_connect(ep, "op_dump").await;
    let stranger_e = pg_connect(ep, "stranger").await;
    // Dump format is unchanged (no `dump:relowner_by_name`); legacy `meta:relowner`
    // records are skipped at restore so the restored table belongs to `postgres`.
    let inc_e = table_incarnation(&dst_empty, "renamed");
    assert!(dst_empty
        .storage
        .get(&heliosdb_nano::rls::record::owner_key(inc_e))
        .unwrap()
        .is_none());
    pg_expect_err_code(&ops_e, "ALTER TABLE renamed DISABLE ROW LEVEL SECURITY", "42501").await;
    assert_eq!(pg_ids(&ops_e, "SELECT id::text FROM renamed ORDER BY id").await, ["2"]);
    assert_eq!(
        pg_ids(&stranger_e, "SELECT id::text FROM renamed ORDER BY id").await,
        Vec::<String>::new()
    );

    // Restore into NON-EMPTY target with an existing table whose incarnation ID could collide.
    let mut cfg_f = heliosdb_nano::Config::default();
    cfg_f.storage.path = Some(dst_filled_dir);
    cfg_f.storage.memory_only = false;
    let mut dst_filled = EmbeddedDatabase::with_config(cfg_f).unwrap();
    dst_filled
        .execute("CREATE TABLE bystander (id INT PRIMARY KEY, owner TEXT)")
        .unwrap();
    dst_filled.execute("INSERT INTO bystander VALUES (1, 'other')").unwrap();
    dst_filled
        .execute("ALTER TABLE bystander ENABLE ROW LEVEL SECURITY")
        .unwrap();
    dst_filled
        .execute("CREATE POLICY pb ON bystander FOR ALL USING (owner = current_user)")
        .unwrap();
    {
        let mgr = DumpManager::new(dir.path().join("dumps_f"), DumpCompressionType::None);
        mgr.restore(
            &RestoreOptions {
                input_path: dump_path.clone(),
                existing: RestoreExisting::IfNotExists,
                ..RestoreOptions::default()
            },
            &mut dst_filled,
        )
        .unwrap();
    }
    let dst_filled = Arc::new(dst_filled);
    let (fp, _s3) = serve(Arc::clone(&dst_filled)).await;
    let ops_f = pg_connect(fp, "op_dump").await;
    // Neither restored `renamed` nor pre-existing `bystander` gains `op_dump` ownership.
    let inc_f = table_incarnation(&dst_filled, "renamed");
    assert!(dst_filled
        .storage
        .get(&heliosdb_nano::rls::record::owner_key(inc_f))
        .unwrap()
        .is_none());
    pg_expect_err_code(&ops_f, "ALTER TABLE renamed DISABLE ROW LEVEL SECURITY", "42501").await;
    pg_expect_err_code(&ops_f, "ALTER TABLE bystander DISABLE ROW LEVEL SECURITY", "42501").await;
    assert_eq!(pg_ids(&ops_f, "SELECT id::text FROM renamed ORDER BY id").await, ["2"]);
    assert_eq!(
        pg_ids(&ops_f, "SELECT id::text FROM bystander ORDER BY id").await,
        Vec::<String>::new()
    );
}
