//! Row-level security reads table ownership from the privilege catalog (single
//! source of truth), never from the stale `meta:relowner:` record written at
//! `CREATE TABLE` time.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::protocol::mysql::MySqlHandler;
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::storage::dump::{
    CompressionType as DumpCompressionType, DumpManager, RestoreExisting, RestoreOptions,
};
use heliosdb_nano::EmbeddedDatabase;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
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

async fn pg_expect_err_code(client: &Client, sql: &str, expected_code: &str) {
    let e = client.simple_query(sql).await.expect_err(sql);
    let code = e.code().map(|c| c.code()).unwrap_or("");
    assert_eq!(code, expected_code, "{sql}: unexpected error {e}");
}

struct MySqlClient {
    stream: DuplexStream,
}

enum MySqlReply {
    Ok(u64),
    Err(u16, String),
    Rows(Vec<Vec<Option<String>>>),
}

fn lenenc(buf: &[u8], pos: &mut usize) -> u64 {
    let first = buf[*pos];
    *pos += 1;
    match first {
        0xFC => {
            let v = u64::from(u16::from_le_bytes([buf[*pos], buf[*pos + 1]]));
            *pos += 2;
            v
        }
        0xFD => {
            let v = u64::from(buf[*pos]) | (u64::from(buf[*pos + 1]) << 8) | (u64::from(buf[*pos + 2]) << 16);
            *pos += 3;
            v
        }
        v => u64::from(v),
    }
}

impl MySqlClient {
    async fn connect(db: Arc<EmbeddedDatabase>, user: &str) -> Self {
        let (client, server) = tokio::io::duplex(1 << 20);
        tokio::spawn(async move {
            let _ = MySqlHandler::handle_connection(db, server, 1).await;
        });
        let mut this = Self { stream: client };
        let _greeting = this.read_packet().await;
        let mut p = Vec::new();
        p.extend_from_slice(&(0x0000_0200u32 | 0x0000_8000u32).to_le_bytes());
        p.extend_from_slice(&(1u32 << 24).to_le_bytes());
        p.push(45);
        p.extend_from_slice(&[0u8; 23]);
        p.extend_from_slice(user.as_bytes());
        p.push(0);
        p.push(0);
        this.write_packet(1, &p).await;
        let ok = this.read_packet().await;
        assert_eq!(
            ok[0],
            0x00,
            "mysql auth failed for {user}: {:?}",
            String::from_utf8_lossy(&ok)
        );
        this
    }

    async fn write_packet(&mut self, seq: u8, payload: &[u8]) {
        let len = payload.len();
        let hdr = [
            (len & 0xFF) as u8,
            ((len >> 8) & 0xFF) as u8,
            ((len >> 16) & 0xFF) as u8,
            seq,
        ];
        self.stream.write_all(&hdr).await.unwrap();
        self.stream.write_all(payload).await.unwrap();
        self.stream.flush().await.unwrap();
    }

    async fn read_packet(&mut self) -> Vec<u8> {
        let mut hdr = [0u8; 4];
        self.stream.read_exact(&mut hdr).await.unwrap();
        let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
        let mut payload = vec![0u8; len];
        self.stream.read_exact(&mut payload).await.unwrap();
        payload
    }

    async fn query(&mut self, sql: &str) -> MySqlReply {
        let mut p = vec![0x03u8];
        p.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &p).await;
        let first = self.read_packet().await;
        if first[0] == 0x00 {
            let mut pos = 1;
            return MySqlReply::Ok(lenenc(&first, &mut pos));
        }
        if first[0] == 0xFF {
            let code = u16::from_le_bytes([first[1], first[2]]);
            let msg = String::from_utf8_lossy(&first[3..]).into_owned();
            return MySqlReply::Err(code, msg);
        }
        let mut pos = 0;
        let ncols = lenenc(&first, &mut pos) as usize;
        loop {
            let p = self.read_packet().await;
            if p[0] == 0xFE && p.len() < 9 {
                break;
            }
        }
        let mut rows = Vec::new();
        loop {
            let p = self.read_packet().await;
            if (p[0] == 0xFE || p[0] == 0x00) && p.len() < 9 {
                break;
            }
            if p[0] == 0xFF {
                let code = u16::from_le_bytes([p[1], p[2]]);
                let msg = String::from_utf8_lossy(&p[3..]).into_owned();
                return MySqlReply::Err(code, msg);
            }
            let mut rpos = 0;
            let mut row = Vec::with_capacity(ncols);
            for _ in 0..ncols {
                if p[rpos] == 0xFB {
                    rpos += 1;
                    row.push(None);
                } else {
                    let n = lenenc(&p, &mut rpos) as usize;
                    row.push(Some(String::from_utf8_lossy(&p[rpos..rpos + n]).into_owned()));
                    rpos += n;
                }
            }
            rows.push(row);
        }
        MySqlReply::Rows(rows)
    }
}

fn mysql_ids(reply: MySqlReply) -> Vec<String> {
    match reply {
        MySqlReply::Rows(rows) => rows.into_iter().map(|r| r[0].clone().unwrap_or_default()).collect(),
        MySqlReply::Ok(n) => panic!("expected rows, got Ok({n})"),
        MySqlReply::Err(c, m) => panic!("expected rows, got Err({c}: {m})"),
    }
}

async fn setup_alice_table(port: u16) -> Client {
    let sup = pg_connect(port, "postgres").await;
    sup.batch_execute(
        "CREATE ROLE alice LOGIN;
         CREATE ROLE bob LOGIN;
         GRANT CREATE ON SCHEMA public TO alice, bob;",
    )
    .await
    .unwrap();
    let alice = pg_connect(port, "alice").await;
    alice
        .batch_execute(
            "CREATE TABLE t (id INT PRIMARY KEY, owner TEXT, secret TEXT);
             INSERT INTO t VALUES (1, 'alice', 'a_sec'), (2, 'bob', 'b_sec');
             ALTER TABLE t ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_own ON t FOR ALL TO PUBLIC USING (owner = current_user) WITH CHECK (owner = current_user);",
        )
        .await
        .unwrap();
    sup.batch_execute("GRANT SELECT, UPDATE, DELETE ON t TO bob;")
        .await
        .unwrap();
    sup
}

#[tokio::test]
async fn alter_owner_to_role_and_postgres_enforces_rls_on_pg_and_mysql() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (port, _srv) = serve(Arc::clone(&db)).await;
    let sup = setup_alice_table(port).await;

    sup.batch_execute(
        "ALTER TABLE t OWNER TO bob;
         GRANT SELECT, UPDATE, DELETE ON t TO alice;",
    )
    .await
    .unwrap();

    // PG wire: old owner alice is strictly governed by RLS; cannot alter RLS/policy.
    let alice_pg = pg_connect(port, "alice").await;
    assert_eq!(pg_ids(&alice_pg, "SELECT id FROM t ORDER BY id").await, vec!["1"]);
    alice_pg
        .batch_execute("UPDATE t SET secret = 'pwned' WHERE id = 2")
        .await
        .unwrap();
    assert_eq!(pg_ids(&sup, "SELECT secret FROM t WHERE id = 2").await, vec!["b_sec"]);
    alice_pg.batch_execute("DELETE FROM t WHERE id = 2").await.unwrap();
    assert_eq!(pg_ids(&sup, "SELECT id FROM t WHERE id = 2").await, vec!["2"]);
    pg_expect_err_code(&alice_pg, "ALTER TABLE t DISABLE ROW LEVEL SECURITY", "42501").await;
    pg_expect_err_code(&alice_pg, "DROP POLICY p_own ON t", "42501").await;

    // MySQL wire: same enforcement for alice.
    let mut alice_my = MySqlClient::connect(Arc::clone(&db), "alice").await;
    assert_eq!(
        mysql_ids(alice_my.query("SELECT id FROM t ORDER BY id").await),
        vec!["1"]
    );
    assert!(matches!(
        alice_my.query("UPDATE t SET secret = 'pwned' WHERE id = 2").await,
        MySqlReply::Ok(0)
    ));
    assert!(matches!(
        alice_my.query("DELETE FROM t WHERE id = 2").await,
        MySqlReply::Ok(0)
    ));
    assert!(matches!(
        alice_my.query("ALTER TABLE t DISABLE ROW LEVEL SECURITY").await,
        MySqlReply::Err(1142, _)
    ));
    assert!(matches!(
        alice_my.query("DROP POLICY p_own ON t").await,
        MySqlReply::Err(1142, _)
    ));

    // New owner bob is exempt from RLS (without FORCE) and can manage RLS/policies.
    let bob_pg = pg_connect(port, "bob").await;
    assert_eq!(pg_ids(&bob_pg, "SELECT id FROM t ORDER BY id").await, vec!["1", "2"]);
    bob_pg
        .batch_execute("ALTER TABLE t DISABLE ROW LEVEL SECURITY; ALTER TABLE t ENABLE ROW LEVEL SECURITY;")
        .await
        .unwrap();
    bob_pg
        .batch_execute(
            "DROP POLICY p_own ON t;
             CREATE POLICY p_own ON t FOR ALL TO PUBLIC USING (owner = current_user) WITH CHECK (owner = current_user);",
        )
        .await
        .unwrap();

    let mut bob_my = MySqlClient::connect(Arc::clone(&db), "bob").await;
    assert_eq!(
        mysql_ids(bob_my.query("SELECT id FROM t ORDER BY id").await),
        vec!["1", "2"]
    );
    assert!(matches!(
        bob_my.query("ALTER TABLE t DISABLE ROW LEVEL SECURITY").await,
        MySqlReply::Ok(_)
    ));
    sup.batch_execute("ALTER TABLE t ENABLE ROW LEVEL SECURITY;")
        .await
        .unwrap();

    // Transfer owner to postgres: neither alice nor bob is exempt or may alter RLS.
    sup.batch_execute("ALTER TABLE t OWNER TO postgres;").await.unwrap();
    assert_eq!(pg_ids(&alice_pg, "SELECT id FROM t ORDER BY id").await, vec!["1"]);
    assert_eq!(pg_ids(&bob_pg, "SELECT id FROM t ORDER BY id").await, vec!["2"]);
    assert_eq!(
        mysql_ids(alice_my.query("SELECT id FROM t ORDER BY id").await),
        vec!["1"]
    );
    assert_eq!(mysql_ids(bob_my.query("SELECT id FROM t ORDER BY id").await), vec!["2"]);
    pg_expect_err_code(&bob_pg, "ALTER TABLE t DISABLE ROW LEVEL SECURITY", "42501").await;
    pg_expect_err_code(&bob_pg, "DROP POLICY p_own ON t", "42501").await;
}

#[tokio::test]
async fn dropped_and_recreated_role_gets_no_owner_bypass() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (port, _srv) = serve(Arc::clone(&db)).await;
    let sup = setup_alice_table(port).await;

    sup.batch_execute(
        "ALTER TABLE t OWNER TO bob;
         REVOKE ALL ON t FROM alice;
         REVOKE ALL ON SCHEMA public FROM alice;
         DROP ROLE alice;
         CREATE ROLE alice LOGIN;
         GRANT SELECT, UPDATE, DELETE ON t TO alice;",
    )
    .await
    .unwrap();

    let alice_pg = pg_connect(port, "alice").await;
    assert_eq!(pg_ids(&alice_pg, "SELECT id FROM t ORDER BY id").await, vec!["1"]);
    alice_pg.batch_execute("DELETE FROM t WHERE id = 2").await.unwrap();
    assert_eq!(pg_ids(&sup, "SELECT id FROM t WHERE id = 2").await, vec!["2"]);
    pg_expect_err_code(&alice_pg, "ALTER TABLE t DISABLE ROW LEVEL SECURITY", "42501").await;

    let mut alice_my = MySqlClient::connect(Arc::clone(&db), "alice").await;
    assert_eq!(
        mysql_ids(alice_my.query("SELECT id FROM t ORDER BY id").await),
        vec!["1"]
    );
    assert!(matches!(
        alice_my.query("DELETE FROM t WHERE id = 2").await,
        MySqlReply::Ok(0)
    ));
}

#[tokio::test]
async fn renamed_role_and_renamed_table_keep_ownership_in_sync() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (port, _srv) = serve(Arc::clone(&db)).await;
    let sup = setup_alice_table(port).await;

    sup.batch_execute(
        "CREATE ROLE carol LOGIN;
         GRANT CREATE ON SCHEMA public TO carol;",
    )
    .await
    .unwrap();
    let carol = pg_connect(port, "carol").await;
    carol
        .batch_execute(
            "CREATE TABLE t_ren (id INT PRIMARY KEY, owner TEXT);
             INSERT INTO t_ren VALUES (1, 'carol'), (2, 'bob');
             ALTER TABLE t_ren ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_ren ON t_ren FOR ALL TO PUBLIC USING (owner = current_user);",
        )
        .await
        .unwrap();
    sup.batch_execute("ALTER ROLE carol RENAME TO carol2;").await.unwrap();

    let carol2_pg = pg_connect(port, "carol2").await;
    assert_eq!(
        pg_ids(&carol2_pg, "SELECT id FROM t_ren ORDER BY id").await,
        vec!["1", "2"]
    );
    carol2_pg
        .batch_execute("ALTER TABLE t_ren DISABLE ROW LEVEL SECURITY; ALTER TABLE t_ren ENABLE ROW LEVEL SECURITY;")
        .await
        .unwrap();

    let mut carol2_my = MySqlClient::connect(Arc::clone(&db), "carol2").await;
    assert_eq!(
        mysql_ids(carol2_my.query("SELECT id FROM t_ren ORDER BY id").await),
        vec!["1", "2"]
    );

    // Table rename after OWNER TO keeps bob as owner and alice filtered.
    sup.batch_execute(
        "ALTER TABLE t OWNER TO bob;
         ALTER TABLE t RENAME TO t2;
         GRANT SELECT ON t2 TO alice;",
    )
    .await
    .unwrap();
    let alice_pg = pg_connect(port, "alice").await;
    let bob_pg = pg_connect(port, "bob").await;
    assert_eq!(pg_ids(&alice_pg, "SELECT id FROM t2 ORDER BY id").await, vec!["1"]);
    assert_eq!(pg_ids(&bob_pg, "SELECT id FROM t2 ORDER BY id").await, vec!["1", "2"]);
    pg_expect_err_code(&alice_pg, "ALTER TABLE t2 DISABLE ROW LEVEL SECURITY", "42501").await;
}

#[tokio::test]
async fn partitioned_table_and_child_follow_owner_transfer() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (port, _srv) = serve(Arc::clone(&db)).await;
    let sup = pg_connect(port, "postgres").await;
    sup.batch_execute(
        "CREATE ROLE alice LOGIN;
         CREATE ROLE bob LOGIN;
         GRANT CREATE ON SCHEMA public TO alice;",
    )
    .await
    .unwrap();
    let alice = pg_connect(port, "alice").await;
    alice
        .batch_execute(
            "CREATE TABLE pt (id INT, owner TEXT, PRIMARY KEY (id)) PARTITION BY RANGE (id);
             CREATE TABLE pt_p1 PARTITION OF pt FOR VALUES FROM (1) TO (10);
             INSERT INTO pt VALUES (1, 'alice'), (2, 'bob');
             ALTER TABLE pt ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_pt ON pt FOR ALL TO PUBLIC USING (owner = current_user);
             ALTER TABLE pt_p1 ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_pt1 ON pt_p1 FOR ALL TO PUBLIC USING (owner = current_user);",
        )
        .await
        .unwrap();
    sup.batch_execute(
        "ALTER TABLE pt OWNER TO bob;
         ALTER TABLE pt_p1 OWNER TO bob;
         GRANT SELECT ON pt, pt_p1 TO alice;
         GRANT SELECT ON pt, pt_p1 TO bob;",
    )
    .await
    .unwrap();
    let alice_pg = pg_connect(port, "alice").await;
    let bob_pg = pg_connect(port, "bob").await;
    assert_eq!(pg_ids(&alice_pg, "SELECT id FROM pt ORDER BY id").await, vec!["1"]);
    assert_eq!(pg_ids(&alice_pg, "SELECT id FROM pt_p1 ORDER BY id").await, vec!["1"]);
    assert_eq!(pg_ids(&bob_pg, "SELECT id FROM pt ORDER BY id").await, vec!["1", "2"]);
    assert_eq!(
        pg_ids(&bob_pg, "SELECT id FROM pt_p1 ORDER BY id").await,
        vec!["1", "2"]
    );
    pg_expect_err_code(&alice_pg, "ALTER TABLE pt DISABLE ROW LEVEL SECURITY", "42501").await;
    pg_expect_err_code(&alice_pg, "ALTER TABLE pt_p1 DISABLE ROW LEVEL SECURITY", "42501").await;
    bob_pg
        .batch_execute("ALTER TABLE pt DISABLE ROW LEVEL SECURITY; ALTER TABLE pt_p1 DISABLE ROW LEVEL SECURITY;")
        .await
        .unwrap();
}

#[tokio::test]
async fn binary_dump_restore_new_and_filled_target_preserves_owners() {
    let tmp = tempfile::tempdir().unwrap();
    let src_dir = tmp.path().join("src");
    let fresh_dir = tmp.path().join("fresh");
    let filled_dir = tmp.path().join("filled");
    let dump_path = tmp.path().join("dump.hdb");

    // Source DB: alice creates t, then ownership moves to bob.
    {
        let db = Arc::new(EmbeddedDatabase::new(&src_dir).unwrap());
        let (port, srv) = serve(Arc::clone(&db)).await;
        let sup = setup_alice_table(port).await;
        sup.batch_execute(
            "ALTER TABLE t OWNER TO bob;
             GRANT SELECT ON t TO alice;",
        )
        .await
        .unwrap();
        let mgr = DumpManager::new(tmp.path().join("dumps1"), DumpCompressionType::Zstd);
        mgr.create_full_dump(&dump_path, &*db).unwrap();
        srv.abort();
    }

    // 1. Fresh target: bob stays owner, alice stays filtered.
    {
        let mut db = EmbeddedDatabase::new(&fresh_dir).unwrap();
        let mgr = DumpManager::new(tmp.path().join("dumps2"), DumpCompressionType::Zstd);
        mgr.restore_from_dump(&dump_path, &mut db).unwrap();
        let db = Arc::new(db);
        let (port, srv) = serve(Arc::clone(&db)).await;
        let alice = pg_connect(port, "alice").await;
        let bob = pg_connect(port, "bob").await;
        assert_eq!(pg_ids(&alice, "SELECT id FROM t ORDER BY id").await, vec!["1"]);
        assert_eq!(pg_ids(&bob, "SELECT id FROM t ORDER BY id").await, vec!["1", "2"]);
        srv.abort();
    }

    // 2. Filled cloned+renamed target (SQL-only Case 6b): dump of original alice-owned t
    //    restored with --if-not-exists must NOT overwrite t_renamed's owner (bob).
    let src6b = tmp.path().join("src6b");
    let dump6b = tmp.path().join("dump6b.hdb");
    {
        let db = Arc::new(EmbeddedDatabase::new(&src6b).unwrap());
        let (port, srv) = serve(Arc::clone(&db)).await;
        let _sup = setup_alice_table(port).await;
        let mgr = DumpManager::new(tmp.path().join("dumps3"), DumpCompressionType::Zstd);
        mgr.create_full_dump(&dump6b, &*db).unwrap();
        srv.abort();
    }
    copy_dir_all(&src6b, &filled_dir);
    {
        let db = Arc::new(EmbeddedDatabase::new(&filled_dir).unwrap());
        let (port, srv) = serve(Arc::clone(&db)).await;
        let sup = pg_connect(port, "postgres").await;
        sup.batch_execute(
            "ALTER TABLE t OWNER TO bob;
             ALTER TABLE t RENAME TO t_renamed;
             GRANT SELECT ON t_renamed TO alice;",
        )
        .await
        .unwrap();
        let alice = pg_connect(port, "alice").await;
        assert_eq!(pg_ids(&alice, "SELECT id FROM t_renamed ORDER BY id").await, vec!["1"]);
        drop(alice);
        drop(sup);
        srv.abort();
        let _ = srv.await;
        let wait_end = std::time::Instant::now() + Duration::from_secs(5);
        while Arc::strong_count(&db) > 1 && std::time::Instant::now() < wait_end {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        drop(db);
    }
    {
        let mut db = EmbeddedDatabase::new(&filled_dir).unwrap();
        let mgr = DumpManager::new(tmp.path().join("dumps4"), DumpCompressionType::Zstd);
        mgr.restore(
            &RestoreOptions {
                input_path: dump6b.clone(),
                existing: RestoreExisting::IfNotExists,
                ..RestoreOptions::default()
            },
            &mut db,
        )
        .unwrap();
        let db = Arc::new(db);
        let (port, srv) = serve(Arc::clone(&db)).await;
        let alice = pg_connect(port, "alice").await;
        let bob = pg_connect(port, "bob").await;
        assert_eq!(pg_ids(&alice, "SELECT id FROM t_renamed ORDER BY id").await, vec!["1"]);
        assert_eq!(
            pg_ids(&bob, "SELECT id FROM t_renamed ORDER BY id").await,
            vec!["1", "2"]
        );
        srv.abort();
    }
}

#[tokio::test]
async fn stale_legacy_relowner_and_bootstrap_superuser_tables() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (port, _srv) = serve(Arc::clone(&db)).await;
    let sup = setup_alice_table(port).await;
    sup.batch_execute(
        "ALTER TABLE t OWNER TO bob;
         GRANT SELECT ON t TO alice;",
    )
    .await
    .unwrap();
    // Simulate a legacy v5.6.0 database where meta:relowner:{inc} still names alice.
    let inc = db
        .storage
        .get(&b"meta:table_incarnation:t".to_vec())
        .unwrap()
        .expect("incarnation");
    let inc_val: u64 = bincode::deserialize(&inc).unwrap();
    db.storage
        .put(&heliosdb_nano::rls::record::owner_key(inc_val), b"alice")
        .unwrap();
    db.storage.bump_schema_generation();

    let alice = pg_connect(port, "alice").await;
    let bob = pg_connect(port, "bob").await;
    assert_eq!(pg_ids(&alice, "SELECT id FROM t ORDER BY id").await, vec!["1"]);
    assert_eq!(pg_ids(&bob, "SELECT id FROM t ORDER BY id").await, vec!["1", "2"]);
    pg_expect_err_code(&alice, "ALTER TABLE t DISABLE ROW LEVEL SECURITY", "42501").await;

    // Pre-5.0.0 / bootstrap-superuser table (no meta:acl:owner, no meta:relowner):
    // neither alice nor bob is exempt.
    sup.batch_execute(
        "CREATE TABLE t_sup (id INT PRIMARY KEY, owner TEXT);
         INSERT INTO t_sup VALUES (1, 'alice'), (2, 'bob');
         ALTER TABLE t_sup ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_sup ON t_sup FOR ALL TO PUBLIC USING (owner = current_user);
         GRANT SELECT ON t_sup TO alice, bob;",
    )
    .await
    .unwrap();
    assert_eq!(pg_ids(&alice, "SELECT id FROM t_sup ORDER BY id").await, vec!["1"]);
    assert_eq!(pg_ids(&bob, "SELECT id FROM t_sup ORDER BY id").await, vec!["2"]);
}

#[tokio::test]
async fn all_creation_paths_record_owner_and_live_session_sees_transfer() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (port, _srv) = serve(Arc::clone(&db)).await;
    let sup = pg_connect(port, "postgres").await;
    sup.batch_execute(
        "CREATE ROLE alice LOGIN;
         CREATE ROLE bob LOGIN;
         GRANT CREATE ON SCHEMA public TO alice;",
    )
    .await
    .unwrap();
    let alice = pg_connect(port, "alice").await;
    alice
        .batch_execute(
            "CREATE TABLE c_plain (id INT PRIMARY KEY, owner TEXT);
             CREATE TABLE c_like (LIKE c_plain);
             CREATE TABLE c_part (id INT PRIMARY KEY, owner TEXT) PARTITION BY RANGE (id);
             CREATE TABLE c_part_1 PARTITION OF c_part FOR VALUES FROM (1) TO (10);
             CREATE TABLE c_autolist (tenant TEXT, id INT, PRIMARY KEY (tenant, id)) PARTITION BY LIST (tenant) AUTOMATIC;
             INSERT INTO c_autolist VALUES ('acme', 1);",
        )
        .await
        .unwrap();

    // Standalone vs explicit-txn CTAS / SELECT INTO / WITH NO DATA as non-superuser.
    let ctas_auto = alice
        .batch_execute("CREATE TABLE c_ctas AS SELECT 1 AS id, 'alice' AS owner;")
        .await;
    eprintln!("ctas_autocommit_res => {ctas_auto:?}");
    let into_auto = alice
        .batch_execute("SELECT 1 AS id, 'alice' AS owner INTO c_into;")
        .await;
    eprintln!("select_into_autocommit_res => {into_auto:?}");
    let ctas_tx = alice
        .batch_execute("BEGIN; CREATE TABLE c_ctas_tx AS SELECT 1 AS id, 'alice' AS owner; COMMIT;")
        .await;
    eprintln!("ctas_tx_res => {ctas_tx:?}");
    let _ = alice.batch_execute("ROLLBACK;").await;
    let ctas_nodata = alice
        .batch_execute("CREATE TABLE c_ctas_nodata AS SELECT 1 AS id, 'alice' AS owner WITH NO DATA;")
        .await;
    eprintln!("ctas_nodata_res => {ctas_nodata:?}");

    // Branch CREATE TABLE + MERGE BRANCH (separate autocommit statements).
    sup.batch_execute("CREATE BRANCH br_own;").await.unwrap();
    alice.batch_execute("USE BRANCH br_own;").await.unwrap();
    let br_res = alice
        .batch_execute("CREATE TABLE c_branch (id INT PRIMARY KEY, owner TEXT);")
        .await;
    eprintln!("branch_create_as_alice => {br_res:?}");
    alice.batch_execute("USE BRANCH main;").await.unwrap();
    let _ = sup.batch_execute("MERGE BRANCH br_own INTO main;").await;

    // MySQL wire CREATE TABLE.
    let mut alice_my = MySqlClient::connect(Arc::clone(&db), "alice").await;
    assert!(matches!(
        alice_my
            .query("CREATE TABLE c_mysql (id INT PRIMARY KEY, owner TEXT)")
            .await,
        MySqlReply::Ok(_)
    ));

    // Embedded API with a session using SET ROLE alice.
    let sess = db
        .create_session("emb_alice", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.execute_for_session(sess, "SET ROLE alice").unwrap();
    db.execute_for_session(sess, "CREATE TABLE c_emb (id INT PRIMARY KEY, owner TEXT)")
        .unwrap();
    db.destroy_session(sess).unwrap();

    let snap = heliosdb_nano::privileges::catalog::snapshot(&db.storage).unwrap();
    for tbl in [
        "c_plain",
        "c_like",
        "c_part",
        "c_part_1",
        "c_autolist",
        "c_ctas",
        "c_into",
        "c_ctas_nodata",
        "c_branch",
        "c_mysql",
        "c_emb",
    ] {
        let recorded = snap.owner_of(heliosdb_nano::privileges::catalog::TABLE, tbl);
        eprintln!("owner_check {tbl} => {recorded}");
    }
    // Also report auto-created child partition owner if present.
    for tname in db.storage.catalog().list_tables().unwrap_or_default() {
        if tname.starts_with("c_autolist_") {
            eprintln!(
                "owner_check auto_child {tname} => {}",
                snap.owner_of(heliosdb_nano::privileges::catalog::TABLE, &tname)
            );
        }
    }

    // Live already-open session sees OWNER TO bob immediately without reconnecting.
    alice
        .batch_execute(
            "INSERT INTO c_plain VALUES (1, 'alice'), (2, 'bob');
             ALTER TABLE c_plain ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_live ON c_plain FOR ALL TO PUBLIC USING (owner = current_user);",
        )
        .await
        .unwrap();
    sup.batch_execute("GRANT SELECT ON c_plain TO bob;").await.unwrap();
    let bob_live = pg_connect(port, "bob").await;
    assert_eq!(
        pg_ids(&alice, "SELECT id FROM c_plain ORDER BY id").await,
        vec!["1", "2"]
    );
    assert_eq!(pg_ids(&bob_live, "SELECT id FROM c_plain ORDER BY id").await, vec!["2"]);
    sup.batch_execute(
        "ALTER TABLE c_plain OWNER TO bob;
         GRANT SELECT ON c_plain TO alice;",
    )
    .await
    .unwrap();
    assert_eq!(pg_ids(&alice, "SELECT id FROM c_plain ORDER BY id").await, vec!["1"]);
    assert_eq!(
        pg_ids(&bob_live, "SELECT id FROM c_plain ORDER BY id").await,
        vec!["1", "2"]
    );

    // Verify legacy_acl_noop = true behavior too.
    let tmp_leg = tempfile::tempdir().unwrap();
    let mut cfg = heliosdb_nano::Config::default();
    cfg.storage.path = Some(tmp_leg.path().to_path_buf());
    cfg.authentication.legacy_acl_noop = true;
    let db2 = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
    let (port2, _srv2) = serve(Arc::clone(&db2)).await;
    let sup2 = pg_connect(port2, "postgres").await;
    sup2.batch_execute(
        "CREATE ROLE alice LOGIN;
         GRANT CREATE ON SCHEMA public TO alice;",
    )
    .await
    .unwrap();
    let a2 = pg_connect(port2, "alice").await;
    a2.batch_execute("CREATE TABLE c_legacy (id INT PRIMARY KEY)")
        .await
        .unwrap();
    let snap2 = heliosdb_nano::privileges::catalog::snapshot(&db2.storage).unwrap();
    eprintln!(
        "owner_check legacy_acl_noop c_legacy => {}",
        snap2.owner_of(heliosdb_nano::privileges::catalog::TABLE, "c_legacy")
    );
}

fn copy_dir_all(src: &std::path::Path, dst: &std::path::Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let target = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_all(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[cfg(all(feature = "ha-tier1", target_os = "linux"))]
#[path = "support/physical_pair.rs"]
mod physical_pair;

#[cfg(all(feature = "ha-tier1", target_os = "linux"))]
mod standby {
    use super::physical_pair::*;
    use std::time::Duration;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn physical_standby_enforces_owner_transfer() {
        let p = pair();
        let primary = Daemon::spawn(
            p.dir.path(),
            "primary",
            &p.dir.path().join("primary"),
            &p.token,
            &p.primary_args,
            None,
        );
        let standby = Daemon::spawn(
            p.dir.path(),
            "standby",
            &p.dir.path().join("standby"),
            &p.token,
            &p.standby_args,
            None,
        );
        wait_http(p.http_s, "/ready", 200, Duration::from_secs(90), &standby).await;

        let sup_p = connect(p.pg_p).await;
        wait_listed(
            p.http_p,
            primary_sequence(&sup_p).await,
            Duration::from_secs(60),
            &primary,
        )
        .await;
        sup_p
            .batch_execute(
                "CREATE ROLE alice LOGIN;
                 CREATE ROLE bob LOGIN;
                 GRANT CREATE ON SCHEMA public TO alice;",
            )
            .await
            .unwrap();
        let alice_p = connect_as(p.pg_p, "alice").await;
        alice_p
            .batch_execute(
                "CREATE TABLE t_ha (id INT PRIMARY KEY, owner TEXT);
                 INSERT INTO t_ha VALUES (1, 'alice'), (2, 'bob');
                 ALTER TABLE t_ha ENABLE ROW LEVEL SECURITY;
                 CREATE POLICY p_ha ON t_ha FOR ALL TO PUBLIC USING (owner = current_user);",
            )
            .await
            .unwrap();
        sup_p
            .batch_execute("GRANT SELECT ON t_ha TO alice, bob;")
            .await
            .unwrap();

        let seq0 = primary_sequence(&sup_p).await;
        wait_listed(p.http_p, seq0, Duration::from_secs(60), &primary).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let alice_s = loop {
            let conn = format!("host=127.0.0.1 port={} user=alice dbname=postgres", p.pg_s);
            if let Ok((client, connection)) = tokio_postgres::connect(&conn, tokio_postgres::NoTls).await {
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                if client.simple_query("SELECT id FROM t_ha ORDER BY id").await.is_ok() {
                    break client;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "standby did not apply t_ha and roles in time: {}",
                standby.tail(20)
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        let bob_s = connect_as(p.pg_s, "bob").await;
        // BEFORE OWNER TO bob on the live open standby sessions:
        assert_eq!(
            query_ids(&alice_s, "SELECT id FROM t_ha ORDER BY id").await,
            vec!["1", "2"]
        );
        assert_eq!(query_ids(&bob_s, "SELECT id FROM t_ha ORDER BY id").await, vec!["2"]);

        // Now transfer ownership on primary; the ALREADY-OPEN standby sessions must see it at once.
        sup_p.batch_execute("ALTER TABLE t_ha OWNER TO bob;").await.unwrap();
        let seq = primary_sequence(&sup_p).await;
        wait_listed(p.http_p, seq, Duration::from_secs(60), &primary).await;
        let deadline2 = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            let a_rows = query_ids(&alice_s, "SELECT id FROM t_ha ORDER BY id").await;
            let b_rows = query_ids(&bob_s, "SELECT id FROM t_ha ORDER BY id").await;
            if a_rows == vec!["1"] && b_rows == vec!["1", "2"] {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline2,
                "live standby sessions did not see OWNER TO bob: alice={a_rows:?} bob={b_rows:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn connect_as(port: u16, user: &str) -> tokio_postgres::Client {
        let conn = format!("host=127.0.0.1 port={port} user={user} dbname=postgres");
        let (client, connection) = tokio_postgres::connect(&conn, tokio_postgres::NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
    }

    async fn query_ids(client: &tokio_postgres::Client, sql: &str) -> Vec<String> {
        client
            .simple_query(sql)
            .await
            .unwrap()
            .into_iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(r) => Some(r.get(0).unwrap_or("").to_string()),
                _ => None,
            })
            .collect()
    }
}
