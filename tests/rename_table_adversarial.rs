#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::too_many_lines
)]

use heliosdb_nano::protocol::postgres::handler::sqlstate_for_error;
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::session::{IsolationLevel, SessionId};
use heliosdb_nano::storage::ddl_journal::{self, DdlJournal, StatementRecord};
use heliosdb_nano::storage::implicit_smfi::ImplicitSmfiManager;
use heliosdb_nano::storage::ArtIndexType;
use heliosdb_nano::{Config, EmbeddedDatabase, KeySource, Value, DDL_OVER_STAGED_ROWS_MARKER};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn int(value: &Value) -> i64 {
    match value {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        other => panic!("expected integer, got {other:?}"),
    }
}

fn run(db: &EmbeddedDatabase, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("exec failed `{sql}`: {e}"));
}

fn ids(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    let mut out: Vec<i64> = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("query failed `{sql}`: {e}"))
        .into_iter()
        .map(|r| match &r.values[0] {
            Value::Int2(n) => i64::from(*n),
            Value::Int4(n) => i64::from(*n),
            Value::Int8(n) => *n,
            other => panic!("query `{sql}` expected integer, got {other:?} in row {r:?}"),
        })
        .collect();
    out.sort_unstable();
    out
}

fn session_ids(db: &EmbeddedDatabase, sid: SessionId, sql: &str) -> Vec<i64> {
    db.query_in_session(sid, sql, &[])
        .unwrap_or_else(|e| panic!("session query failed `{sql}`: {e}"))
        .into_iter()
        .map(|r| match &r.values[0] {
            Value::Int2(n) => i64::from(*n),
            Value::Int4(n) => i64::from(*n),
            Value::Int8(n) => *n,
            other => panic!("session query `{sql}` expected integer, got {other:?} in row {r:?}"),
        })
        .collect()
}

fn sorted_texts(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    let mut out: Vec<String> = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("query failed `{sql}`: {e}"))
        .into_iter()
        .map(|r| match &r.values[0] {
            Value::String(s) => s.clone(),
            other => panic!("expected string, got {other:?}"),
        })
        .collect();
    out.sort();
    out
}

fn count(db: &EmbeddedDatabase, sql: &str) -> i64 {
    let rows = db.query(sql, &[]).unwrap();
    int(&rows[0].values[0])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn probe_1_escrow_ddl_matrix_session_pg_and_tde() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    run(&db, "CREATE TABLE esc_same (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_same VALUES (1, 100), (2, 200)");
    run(&db, "CREATE TABLE esc_mis (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_mis VALUES (1, 100)");
    run(&db, "CREATE TABLE esc_multi (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_multi VALUES (1, 50)");
    run(&db, "CREATE TABLE esc_t1 (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_t1 VALUES (1, 10)");
    run(&db, "CREATE TABLE esc_t2 (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_t2 VALUES (1, 20)");
    run(&db, "CREATE TABLE esc_other (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_other VALUES (1, 30)");
    run(&db, "CREATE TABLE esc_idx (id INT PRIMARY KEY, v INT)");
    run(&db, "CREATE UNIQUE INDEX esc_idx_v_uq ON esc_idx(v)");
    run(&db, "INSERT INTO esc_idx VALUES (1, 100), (2, 200)");

    let sid = db.create_session("p1_sess", IsolationLevel::ReadCommitted).unwrap();

    // Variant A: same-schema DROP+CREATE after escrow UPDATE
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_same SET v = v + $1 WHERE id = $2",
        &[Value::Int4(25), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "DROP TABLE esc_same").unwrap();
    db.execute_for_session(sid, "CREATE TABLE esc_same (id INT PRIMARY KEY, v INT)")
        .unwrap();
    assert_eq!(db.query_in_session(sid, "SELECT * FROM esc_same", &[]).unwrap(), vec![]);
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(db.query("SELECT * FROM esc_same", &[]).unwrap(), vec![]);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM esc_same"), 0);
    run(&db, "INSERT INTO esc_same VALUES (1, 7)");
    assert_eq!(ids(&db, "SELECT v FROM esc_same ORDER BY id"), [7]);

    // Variant B: mismatched-schema DROP+CREATE after escrow UPDATE
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_mis SET v = v + $1 WHERE id = $2",
        &[Value::Int4(25), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "DROP TABLE esc_mis").unwrap();
    db.execute_for_session(sid, "CREATE TABLE esc_mis (id INT PRIMARY KEY, label TEXT)")
        .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(db.query("SELECT * FROM esc_mis", &[]).unwrap(), vec![]);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM esc_mis"), 0);
    run(&db, "INSERT INTO esc_mis VALUES (1, 'fresh')");
    assert_eq!(sorted_texts(&db, "SELECT label FROM esc_mis"), vec!["fresh"]);

    // Variant E: multi-delta on same row (+10, -3) then DROP+CREATE
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_multi SET v = v + $1 WHERE id = $2",
        &[Value::Int4(10), Value::Int4(1)],
    )
    .unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_multi SET v = v - $1 WHERE id = $2",
        &[Value::Int4(3), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "DROP TABLE esc_multi").unwrap();
    db.execute_for_session(sid, "CREATE TABLE esc_multi (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(db.query("SELECT * FROM esc_multi", &[]).unwrap(), vec![]);

    // Variant F: multi-table escrow (t1, t2) + DROP t1 + CREATE t1 -> t1 empty, t2 updated
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_t1 SET v = v + $1 WHERE id = $2",
        &[Value::Int4(5), Value::Int4(1)],
    )
    .unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_t2 SET v = v + $1 WHERE id = $2",
        &[Value::Int4(7), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "DROP TABLE esc_t1").unwrap();
    db.execute_for_session(sid, "CREATE TABLE esc_t1 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(db.query("SELECT * FROM esc_t1", &[]).unwrap(), vec![]);
    assert_eq!(ids(&db, "SELECT v FROM esc_t2 WHERE id = 1"), [27]);

    // Variant G: escrow UPDATE on esc_t2 + RENAME+CREATE on esc_other -> esc_t2 updated, esc_other empty
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_t2 SET v = v + $1 WHERE id = $2",
        &[Value::Int4(3), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "ALTER TABLE esc_other RENAME TO esc_other_old")
        .unwrap();
    db.execute_for_session(sid, "CREATE TABLE esc_other (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(ids(&db, "SELECT v FROM esc_t2 WHERE id = 1"), [30]);
    assert_eq!(db.query("SELECT * FROM esc_other", &[]).unwrap(), vec![]);
    assert_eq!(ids(&db, "SELECT v FROM esc_other_old WHERE id = 1"), [30]);

    // Variant H: escrow UPDATE on esc_t2 + regular INSERT on esc_other + DROP t2 -> t2 gone, esc_other has insert
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_t2 SET v = v + $1 WHERE id = $2",
        &[Value::Int4(100), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "INSERT INTO esc_other VALUES (2, 222)")
        .unwrap();
    db.execute_for_session(sid, "DROP TABLE esc_t2").unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert!(db.query("SELECT * FROM esc_t2", &[]).is_err());
    assert_eq!(ids(&db, "SELECT v FROM esc_other ORDER BY id"), [222]);

    // Variant I: escrow UPDATE on table with UNIQUE index on v + DROP+CREATE -> no resurrection, index clean
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_idx SET v = v + $1 WHERE id = $2",
        &[Value::Int4(10), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "DROP TABLE esc_idx").unwrap();
    db.execute_for_session(sid, "CREATE TABLE esc_idx (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(db.query("SELECT * FROM esc_idx", &[]).unwrap(), vec![]);
    run(&db, "INSERT INTO esc_idx VALUES (1, 110)");
    assert_eq!(ids(&db, "SELECT id FROM esc_idx WHERE v = 110"), [1]);

    db.destroy_session(sid).unwrap();

    // Variant C: PgServer same-schema AND mismatched-schema DROP+CREATE
    run(&db, "CREATE TABLE esc_pg_same (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_pg_same VALUES (1, 100)");
    run(&db, "CREATE TABLE esc_pg_mis (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_pg_mis VALUES (1, 100)");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = PgServer::new(PgServerConfig::with_address(addr), Arc::clone(&db)).unwrap();
    let srv_task = tokio::spawn(async move { server.serve_with_listener(listener).await });
    tokio::time::timeout(Duration::from_secs(15), async {
        let conn_str = format!("host=127.0.0.1 port={} user=postgres", addr.port());
        let (client, conn) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls).await.unwrap();
        let conn_task = tokio::spawn(conn);

        client.batch_execute("BEGIN").await.unwrap();
        client
            .execute("UPDATE esc_pg_same SET v = v + $1 WHERE id = $2", &[&25i32, &1i32])
            .await
            .unwrap();
        client
            .execute("UPDATE esc_pg_mis SET v = v + $1 WHERE id = $2", &[&25i32, &1i32])
            .await
            .unwrap();
        client
            .batch_execute(
                "DROP TABLE esc_pg_same; CREATE TABLE esc_pg_same (id INT PRIMARY KEY, v INT); \
                 DROP TABLE esc_pg_mis; CREATE TABLE esc_pg_mis (id INT PRIMARY KEY, label TEXT); COMMIT;",
            )
            .await
            .unwrap();

        assert!(client
            .query("SELECT id, v FROM esc_pg_same", &[])
            .await
            .unwrap()
            .is_empty());
        assert!(client
            .query("SELECT id, label FROM esc_pg_mis", &[])
            .await
            .unwrap()
            .is_empty());
        let c1: i64 = client
            .query_one("SELECT COUNT(*) FROM esc_pg_same", &[])
            .await
            .unwrap()
            .get(0);
        let c2: i64 = client
            .query_one("SELECT COUNT(*) FROM esc_pg_mis", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!((c1, c2), (0, 0));

        client
            .execute("INSERT INTO esc_pg_same VALUES (1, 9)", &[])
            .await
            .unwrap();
        client
            .execute("INSERT INTO esc_pg_mis VALUES (1, 'pgok')", &[])
            .await
            .unwrap();
        let v: i32 = client
            .query_one("SELECT v FROM esc_pg_same WHERE id = 1", &[])
            .await
            .unwrap()
            .get(0);
        let l: String = client
            .query_one("SELECT label FROM esc_pg_mis WHERE id = 1", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!((v, l.as_str()), (9, "pgok"));

        drop(client);
        let _ = conn_task.await;
    })
    .await
    .unwrap();
    srv_task.abort();

    // Variant D: TDE-enabled escrow UPDATE + DROP+CREATE (both same & mismatched schema) + reopen
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("tde_escrow.key");
    std::fs::write(&key_path, "0123456789abcdef".repeat(4)).unwrap();

    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(dir.path().join("db"));
    cfg.encryption.enabled = true;
    cfg.encryption.key_source = KeySource::File(key_path);

    {
        let tde_db = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
        run(&tde_db, "CREATE TABLE tde_esc_same (id INT PRIMARY KEY, v INT)");
        run(&tde_db, "INSERT INTO tde_esc_same VALUES (1, 100)");
        run(&tde_db, "CREATE TABLE tde_esc_mis (id INT PRIMARY KEY, v INT)");
        run(&tde_db, "INSERT INTO tde_esc_mis VALUES (1, 100)");

        let tsid = tde_db.create_session("tde_s", IsolationLevel::ReadCommitted).unwrap();
        tde_db.begin_transaction_for_session(tsid).unwrap();
        tde_db
            .execute_params_for_session(
                tsid,
                "UPDATE tde_esc_same SET v = v + $1 WHERE id = $2",
                &[Value::Int4(25), Value::Int4(1)],
            )
            .unwrap();
        tde_db
            .execute_params_for_session(
                tsid,
                "UPDATE tde_esc_mis SET v = v + $1 WHERE id = $2",
                &[Value::Int4(25), Value::Int4(1)],
            )
            .unwrap();
        tde_db.execute_for_session(tsid, "DROP TABLE tde_esc_same").unwrap();
        tde_db
            .execute_for_session(tsid, "CREATE TABLE tde_esc_same (id INT PRIMARY KEY, v INT)")
            .unwrap();
        tde_db.execute_for_session(tsid, "DROP TABLE tde_esc_mis").unwrap();
        tde_db
            .execute_for_session(tsid, "CREATE TABLE tde_esc_mis (id INT PRIMARY KEY, label TEXT)")
            .unwrap();
        tde_db.commit_transaction_for_session(tsid).unwrap();
        tde_db.destroy_session(tsid).unwrap();

        assert_eq!(tde_db.query("SELECT * FROM tde_esc_same", &[]).unwrap(), vec![]);
        assert_eq!(tde_db.query("SELECT * FROM tde_esc_mis", &[]).unwrap(), vec![]);
        run(&tde_db, "INSERT INTO tde_esc_same VALUES (1, 42)");
        run(&tde_db, "INSERT INTO tde_esc_mis VALUES (1, 'tde_ok')");
    }
    let reopened = EmbeddedDatabase::with_config(cfg).unwrap();
    assert_eq!(ids(&reopened, "SELECT v FROM tde_esc_same"), [42]);
    assert_eq!(sorted_texts(&reopened, "SELECT label FROM tde_esc_mis"), vec!["tde_ok"]);
}

#[test]
fn probe_2_escrow_savepoints_refusals_and_concurrent_claim() {
    let mut cfg = Config::default();
    cfg.storage.memory_only = true;
    cfg.session.lock_timeout_ms = 80;
    let db = EmbeddedDatabase::with_config(cfg).unwrap();

    run(&db, "CREATE TABLE p_parent (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO p_parent VALUES (100), (110), (115), (116)");
    run(&db, "CREATE TABLE sp_t1 (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO sp_t1 VALUES (1, 100)");
    run(&db, "CREATE TABLE sp_t2 (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO sp_t2 VALUES (1, 200)");
    run(&db, "CREATE TABLE sp_conc (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO sp_conc VALUES (1, 100)");

    let sid = db.create_session("sp_s", IsolationLevel::ReadCommitted).unwrap();

    // 1. Multi-table escrow -> SAVEPOINT -> DROP t1 -> ROLLBACK TO SAVEPOINT -> COMMIT
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE sp_t1 SET v = v + $1 WHERE id = $2",
        &[Value::Int4(10), Value::Int4(1)],
    )
    .unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE sp_t2 SET v = v + $1 WHERE id = $2",
        &[Value::Int4(20), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp1").unwrap();
    db.execute_for_session(sid, "DROP TABLE sp_t1").unwrap();
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp1").unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(ids(&db, "SELECT v FROM sp_t1 WHERE id = 1"), [110]);
    assert_eq!(ids(&db, "SELECT v FROM sp_t2 WHERE id = 1"), [220]);

    // 2. Nested savepoints: escrow t1 -> SAVEPOINT sp1 -> UPDATE t2 -> SAVEPOINT sp2 -> DROP t1 -> ROLLBACK TO sp2 -> DROP t1 -> ROLLBACK TO sp1 -> COMMIT
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE sp_t1 SET v = v + $1 WHERE id = $2",
        &[Value::Int4(5), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp1").unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE sp_t2 SET v = v + $1 WHERE id = $2",
        &[Value::Int4(5), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp2").unwrap();
    db.execute_for_session(sid, "DROP TABLE sp_t1").unwrap();
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp2").unwrap();
    assert_eq!(session_ids(&db, sid, "SELECT v FROM sp_t1 WHERE id = 1"), [115]);
    db.execute_for_session(sid, "DROP TABLE sp_t1").unwrap();
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp1").unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(ids(&db, "SELECT v FROM sp_t1 WHERE id = 1"), [115]);
    assert_eq!(ids(&db, "SELECT v FROM sp_t2 WHERE id = 1"), [220]);

    // 3. All DDL refusals over staged escrow delta (0A000) + SAVEPOINT recovery preserves delta
    run(&db, "CREATE SCHEMA IF NOT EXISTS other_schema");
    let refusal_ddls = [
        "ALTER TABLE sp_t1 RENAME TO sp_t1_ren",
        "ALTER TABLE sp_t1 SET SCHEMA other_schema",
        "ALTER TABLE sp_t1 ALTER COLUMN v SET STORAGE COLUMNAR",
        "ALTER TABLE sp_t1 ADD CONSTRAINT uq_v UNIQUE (v)",
        "ALTER TABLE sp_t1 ADD PRIMARY KEY (v)",
        "ALTER TABLE sp_t1 ADD CONSTRAINT ck_v CHECK (v > 0)",
        "ALTER TABLE sp_t1 ADD CONSTRAINT fk_v FOREIGN KEY (v) REFERENCES p_parent(id)",
        "ALTER TABLE sp_t1 ADD COLUMN k INT UNIQUE",
        "ALTER TABLE sp_t1 ADD COLUMN k INT PRIMARY KEY",
        "CREATE INDEX idx_sp_t1_v ON sp_t1(v)",
    ];
    for (idx, ddl) in refusal_ddls.iter().enumerate() {
        let expected_v = 115 + i64::try_from(idx).unwrap() + 1;
        db.begin_transaction_for_session(sid).unwrap();
        db.execute_params_for_session(
            sid,
            "UPDATE sp_t1 SET v = v + $1 WHERE id = $2",
            &[Value::Int4(1), Value::Int4(1)],
        )
        .unwrap();
        db.execute_for_session(sid, "SAVEPOINT sp_ref").unwrap();
        let err = db
            .execute_for_session(sid, ddl)
            .expect_err(&format!("expected 0A000 refusal for `{ddl}`"));
        assert_eq!(sqlstate_for_error(&err), "0A000", "{ddl}: {err}");
        if !ddl.starts_with("CREATE INDEX") {
            assert!(err.to_string().contains(DDL_OVER_STAGED_ROWS_MARKER), "{ddl}: {err}");
        }
        db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp_ref").unwrap();
        db.commit_transaction_for_session(sid).unwrap();
        assert_eq!(ids(&db, "SELECT v FROM sp_t1 WHERE id = 1"), [expected_v]);
    }

    // 4. Concurrent escrow claim + SAVEPOINT + DROP TABLE
    let sid1 = db.create_session("conc_1", IsolationLevel::ReadCommitted).unwrap();
    let sid2 = db.create_session("conc_2", IsolationLevel::ReadCommitted).unwrap();

    db.begin_transaction_for_session(sid1).unwrap();
    db.execute_params_for_session(
        sid1,
        "UPDATE sp_conc SET v = v + $1 WHERE id = $2",
        &[Value::Int4(10), Value::Int4(1)],
    )
    .unwrap();
    db.begin_transaction_for_session(sid2).unwrap();
    db.execute_params_for_session(
        sid2,
        "UPDATE sp_conc SET v = v + $1 WHERE id = $2",
        &[Value::Int4(20), Value::Int4(1)],
    )
    .unwrap();

    db.execute_for_session(sid1, "SAVEPOINT sp_conc_drop").unwrap();
    let _drop_res = db.execute_for_session(sid1, "DROP TABLE sp_conc");
    db.execute_for_session(sid1, "ROLLBACK TO SAVEPOINT sp_conc_drop")
        .unwrap();
    db.commit_transaction_for_session(sid1).unwrap();
    db.commit_transaction_for_session(sid2).unwrap();
    assert_eq!(
        ids(&db, "SELECT v FROM sp_conc WHERE id = 1"),
        [130],
        "concurrent escrow + SAVEPOINT + DROP + ROLLBACK TO SAVEPOINT must preserve both +10 and +20"
    );

    db.destroy_session(sid).unwrap();
    db.destroy_session(sid1).unwrap();
    db.destroy_session(sid2).unwrap();
}

#[test]
fn probe_3_escrow_alter_create_index_and_truncate() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE alt_t (id INT PRIMARY KEY, pre INT, v INT)");
    run(&db, "INSERT INTO alt_t VALUES (1, 999, 100), (2, 888, 200)");
    run(&db, "CREATE TABLE idx_t (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO idx_t VALUES (1, 100), (2, 110)");
    run(&db, "CREATE TABLE tr_t (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO tr_t VALUES (1, 100)");

    let sid = db.create_session("p3_s", IsolationLevel::ReadCommitted).unwrap();

    // 1. Escrow UPDATE on v + ALTER TABLE DROP COLUMN pre (shifts v's col_idx from 2 to 1!)
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE alt_t SET v = v + $1 WHERE id = $2",
        &[Value::Int4(25), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "ALTER TABLE alt_t DROP COLUMN pre")
        .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(ids(&db, "SELECT v FROM alt_t WHERE id = 1"), [125]);
    assert_eq!(ids(&db, "SELECT v FROM alt_t WHERE id = 2"), [200]);

    // 2. Escrow UPDATE on v + ALTER TABLE RENAME COLUMN v TO v2
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE alt_t SET v = v + $1 WHERE id = $2",
        &[Value::Int4(5), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "ALTER TABLE alt_t RENAME COLUMN v TO v2")
        .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(ids(&db, "SELECT v2 FROM alt_t WHERE id = 1"), [130]);

    // 3. Escrow UPDATE on v2 + ALTER TABLE ADD COLUMN extra INT DEFAULT 9
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE alt_t SET v2 = v2 + $1 WHERE id = $2",
        &[Value::Int4(3), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "ALTER TABLE alt_t ADD COLUMN extra INT DEFAULT 9")
        .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(ids(&db, "SELECT v2 FROM alt_t WHERE id = 1"), [133]);
    let row3 = db.query("SELECT * FROM alt_t WHERE id = 1", &[]).unwrap();
    assert_eq!(
        row3[0].values.get(2),
        Some(&Value::Int4(9)),
        "after step 3 ADD COLUMN extra: {row3:?}"
    );

    // 4. Escrow UPDATE on v2 + ALTER TABLE ALTER COLUMN v2 TYPE BIGINT (refused 0A000 over promoted escrow; rollback keeps 133, standalone ALTER TYPE succeeds)
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE alt_t SET v2 = v2 + $1 WHERE id = $2",
        &[Value::Int4(7), Value::Int4(1)],
    )
    .unwrap();
    let alter_type_err = db
        .execute_for_session(sid, "ALTER TABLE alt_t ALTER COLUMN v2 TYPE BIGINT")
        .expect_err("ALTER COLUMN TYPE after escrow UPDATE must refuse 0A000");
    assert_eq!(sqlstate_for_error(&alter_type_err), "0A000", "{alter_type_err}");
    assert!(alter_type_err.to_string().contains(DDL_OVER_STAGED_ROWS_MARKER));
    db.rollback_transaction_for_session(sid).unwrap();
    assert_eq!(ids(&db, "SELECT v2 FROM alt_t WHERE id = 1"), [133]);
    run(&db, "ALTER TABLE alt_t ALTER COLUMN v2 TYPE BIGINT");
    assert_eq!(ids(&db, "SELECT v2 FROM alt_t WHERE id = 1"), [133]);

    // 5. Escrow UPDATE on v2 + ALTER TABLE DROP COLUMN v2
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE alt_t SET v2 = v2 + $1 WHERE id = $2",
        &[Value::Int8(10), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "ALTER TABLE alt_t DROP COLUMN v2").unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    let row5 = db.query("SELECT * FROM alt_t ORDER BY id", &[]).unwrap();
    assert_eq!(
        row5.iter().map(|r| r.values.clone()).collect::<Vec<_>>(),
        vec![
            vec![Value::Int4(1), Value::Int4(9)],
            vec![Value::Int4(2), Value::Int4(9)],
        ],
        "after step 5 DROP COLUMN v2: {row5:?}"
    );

    // 6. Escrow UPDATE + CREATE UNIQUE INDEX (duplicate 110 -> 23505, no index leaked)
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE idx_t SET v = v + $1 WHERE id = $2",
        &[Value::Int4(10), Value::Int4(1)],
    )
    .unwrap();
    let uq_err = db
        .execute_for_session(sid, "CREATE UNIQUE INDEX idx_t_uq ON idx_t(v)")
        .expect_err("duplicate after escrow UPDATE must fail 23505");
    assert_eq!(sqlstate_for_error(&uq_err), "23505", "{uq_err}");
    db.rollback_transaction_for_session(sid).unwrap();
    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("idx_t")
            .iter()
            .any(|(n, _, _)| n == "idx_t_uq"),
        "failed CREATE UNIQUE INDEX must not leak"
    );

    // 7. Escrow UPDATE + CREATE INDEX + ROLLBACK, then COMMIT
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE idx_t SET v = v + $1 WHERE id = $2",
        &[Value::Int4(50), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "CREATE INDEX idx_t_v ON idx_t(v)").unwrap();
    assert_eq!(session_ids(&db, sid, "SELECT id FROM idx_t WHERE v = 150"), [1]);
    assert_eq!(
        session_ids(&db, sid, "SELECT id FROM idx_t WHERE v = 100"),
        Vec::<i64>::new()
    );
    db.rollback_transaction_for_session(sid).unwrap();
    assert_eq!(ids(&db, "SELECT id FROM idx_t WHERE v = 100"), [1]);
    assert_eq!(ids(&db, "SELECT id FROM idx_t WHERE v = 150"), Vec::<i64>::new());

    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE idx_t SET v = v + $1 WHERE id = $2",
        &[Value::Int4(50), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "CREATE INDEX idx_t_v2 ON idx_t(v)")
        .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(ids(&db, "SELECT id FROM idx_t WHERE v = 150"), [1]);
    assert_eq!(ids(&db, "SELECT id FROM idx_t WHERE v = 100"), Vec::<i64>::new());

    // 8. Escrow UPDATE + TRUNCATE TABLE (ROLLBACK, then COMMIT)
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE tr_t SET v = v + $1 WHERE id = $2",
        &[Value::Int4(50), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "TRUNCATE TABLE tr_t").unwrap();
    assert_eq!(db.query_in_session(sid, "SELECT * FROM tr_t", &[]).unwrap(), vec![]);
    db.rollback_transaction_for_session(sid).unwrap();
    assert_eq!(ids(&db, "SELECT v FROM tr_t WHERE id = 1"), [100]);

    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE tr_t SET v = v + $1 WHERE id = $2",
        &[Value::Int4(50), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "TRUNCATE TABLE tr_t").unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(db.query("SELECT * FROM tr_t", &[]).unwrap(), vec![]);

    db.destroy_session(sid).unwrap();
}

#[test]
fn probe_4_scan_table_limit_offset_prefix_boundary() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE z_empty (id INT PRIMARY KEY, v INT)");
    run(&db, "CREATE TABLE z_masked (id INT PRIMARY KEY, v INT)");
    run(&db, "CREATE TABLE z_ren (id INT PRIMARY KEY, v INT)");
    let vals: String = (1..=45)
        .map(|i| format!("({i}, {})", i * 10))
        .collect::<Vec<_>>()
        .join(",");
    run(&db, &format!("INSERT INTO z_masked VALUES {vals}"));
    run(&db, &format!("INSERT INTO z_ren VALUES {vals}"));
    run(&db, "CREATE TABLE z_masked_next (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO z_masked_next VALUES (1, 9001), (2, 9002)");
    run(&db, "CREATE TABLE z_ren_next (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO z_ren_next VALUES (1, 9003)");
    run(&db, "CREATE TABLE zz_after (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO zz_after VALUES (1, 9004), (2, 9005)");

    assert_eq!(count(&db, "SELECT COUNT(*) FROM z_masked"), 45);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM z_ren"), 45);

    let journal = Arc::new(DdlJournal::new(1));
    journal
        .record_statement(
            &db.storage,
            StatementRecord {
                row_mask: Some(("z_masked".to_string(), 45)),
                ..Default::default()
            },
        )
        .unwrap();
    {
        let _guard = ddl_journal::bind(Arc::clone(&journal));
        assert_eq!(db.storage.scan_table_with_limit("z_empty", 5).unwrap(), vec![]);
        assert_eq!(
            db.storage.scan_table_with_offset_limit("z_empty", 0, 5).unwrap(),
            vec![]
        );
        assert_eq!(
            db.storage.scan_table_with_offset_limit("z_empty", 35, 5).unwrap(),
            vec![]
        );
        assert_eq!(db.storage.scan_table_with_limit("z_masked", 5).unwrap(), vec![]);
        assert_eq!(
            db.storage.scan_table_with_offset_limit("z_masked", 0, 5).unwrap(),
            vec![]
        );
        assert_eq!(
            db.storage.scan_table_with_offset_limit("z_masked", 2, 5).unwrap(),
            vec![]
        );
        assert_eq!(
            db.storage.scan_table_with_offset_limit("z_masked", 35, 5).unwrap(),
            vec![]
        );
    }

    run(
        &db,
        "INSERT INTO z_masked VALUES (46, 460), (47, 470), (48, 480), (49, 490), (50, 500)",
    );
    {
        let _guard = ddl_journal::bind(journal);
        let lim10 = db.storage.scan_table_with_limit("z_masked", 10).unwrap();
        assert_eq!(lim10.len(), 5, "only rows 46..=50 visible: {lim10:?}");
        for t in &lim10 {
            assert!(int(&t.values[0]) >= 46 && int(&t.values[0]) <= 50, "leaked row: {t:?}");
        }
        let off3 = db.storage.scan_table_with_offset_limit("z_masked", 3, 10).unwrap();
        assert_eq!(off3.len(), 2, "offset 3 over 5 visible rows: {off3:?}");
        assert_eq!(
            db.storage.scan_table_with_offset_limit("z_masked", 5, 10).unwrap(),
            vec![]
        );
        assert_eq!(
            db.storage.scan_table_with_offset_limit("z_masked", 35, 10).unwrap(),
            vec![]
        );
    }

    let sid = db.create_session("p4_s", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_for_session(sid, "DROP TABLE z_masked").unwrap();
    db.execute_for_session(sid, "CREATE TABLE z_masked (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db.execute_for_session(sid, "ALTER TABLE z_ren RENAME TO z_ren_old")
        .unwrap();
    db.execute_for_session(sid, "CREATE TABLE z_ren (id INT PRIMARY KEY, v INT)")
        .unwrap();

    for tbl in ["z_empty", "z_masked", "z_ren"] {
        assert_eq!(
            db.query_in_session(sid, &format!("SELECT * FROM {tbl} LIMIT 5"), &[])
                .unwrap(),
            vec![]
        );
        assert_eq!(
            db.query_in_session(sid, &format!("SELECT * FROM {tbl} LIMIT 5 OFFSET 2"), &[])
                .unwrap(),
            vec![]
        );
        assert_eq!(
            db.query_in_session(sid, &format!("SELECT * FROM {tbl} LIMIT 5 OFFSET 35"), &[])
                .unwrap(),
            vec![]
        );
    }
    db.rollback_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();
}

#[test]
fn probe_5_reverify_iter5_probe2_rc_mismatched_and_smfi() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE m_row (id INT PRIMARY KEY, k INT, v INT, note TEXT)");
    run(&db, "CREATE INDEX m_row_k ON m_row(k)");
    run(
        &db,
        "CREATE TABLE m_col (id INT PRIMARY KEY, k INT STORAGE COLUMNAR, v INT STORAGE COLUMNAR)",
    );
    run(&db, "CREATE TABLE m_drop (id INT PRIMARY KEY, k INT, v INT, note TEXT)");
    run(&db, "CREATE INDEX m_drop_k ON m_drop(k)");
    run(&db, "CREATE TABLE j_ref (id INT PRIMARY KEY, label TEXT)");
    run(&db, "INSERT INTO j_ref VALUES (1, 'ref1'), (10, 'ref10')");

    let vals_row: String = (1..=50)
        .map(|i| format!("({i}, {}, {}, 'old_{i}')", i % 5, i * 10))
        .collect::<Vec<_>>()
        .join(",");
    let vals_col: String = (1..=50)
        .map(|i| format!("({i}, {}, {})", i % 5, i * 10))
        .collect::<Vec<_>>()
        .join(",");
    run(&db, &format!("INSERT INTO m_row VALUES {vals_row}"));
    run(&db, &format!("INSERT INTO m_col VALUES {vals_col}"));
    run(&db, &format!("INSERT INTO m_drop VALUES {vals_row}"));

    for tbl in ["m_row", "m_col", "m_drop"] {
        assert_eq!(count(&db, &format!("SELECT COUNT(*) FROM {tbl}")), 50);
        assert_eq!(ids(&db, &format!("SELECT SUM(v) FROM {tbl}")), [12750]);
        assert_eq!(
            db.query(&format!("SELECT * FROM {tbl} LIMIT 5 OFFSET 35"), &[])
                .unwrap()
                .len(),
            5
        );
        assert!(ImplicitSmfiManager::current_clean_stamp(&db.storage, tbl).is_some());
    }

    let sid = db.create_session("p5_rc", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_for_session(sid, "ALTER TABLE m_row RENAME TO m_row_old")
        .unwrap();
    db.execute_for_session(sid, "CREATE TABLE m_row (id INT PRIMARY KEY, tag TEXT, payload BIGINT)")
        .unwrap();
    db.execute_for_session(sid, "ALTER TABLE m_col RENAME TO m_col_old")
        .unwrap();
    db.execute_for_session(
        sid,
        "CREATE TABLE m_col (id INT PRIMARY KEY, k INT STORAGE COLUMNAR, tag TEXT STORAGE COLUMNAR)",
    )
    .unwrap();
    db.execute_for_session(sid, "DROP TABLE m_drop").unwrap();
    db.execute_for_session(
        sid,
        "CREATE TABLE m_drop (id INT PRIMARY KEY, tag TEXT, payload BIGINT)",
    )
    .unwrap();

    for tbl in ["m_row", "m_col", "m_drop"] {
        assert_eq!(
            db.query_in_session(sid, &format!("SELECT * FROM {tbl} LIMIT 5"), &[])
                .unwrap(),
            vec![]
        );
        assert_eq!(
            db.query_in_session(sid, &format!("SELECT * FROM {tbl} LIMIT 5 OFFSET 35"), &[])
                .unwrap(),
            vec![]
        );
        assert_eq!(session_ids(&db, sid, &format!("SELECT COUNT(*) FROM {tbl}")), [0]);
        assert_eq!(session_ids(&db, sid, &format!("SELECT COUNT(id) FROM {tbl}")), [0]);
        let aggs = db
            .query_in_session(
                sid,
                &format!("SELECT MIN(id), MAX(id), SUM(id), AVG(id) FROM {tbl}"),
                &[],
            )
            .unwrap();
        assert_eq!(aggs[0].values, vec![Value::Null, Value::Null, Value::Null, Value::Null]);
        assert_eq!(
            db.query_in_session(sid, &format!("SELECT tag, COUNT(*) FROM {tbl} GROUP BY tag"), &[])
                .unwrap(),
            vec![]
        );
        assert_eq!(
            db.query_in_session(
                sid,
                &format!("SELECT a.id FROM {tbl} a JOIN j_ref b ON a.id = b.id"),
                &[]
            )
            .unwrap(),
            vec![]
        );
        assert_eq!(
            db.query_in_session(sid, &format!("SELECT id FROM {tbl} WHERE id = 1"), &[])
                .unwrap(),
            vec![]
        );
    }

    db.execute_for_session(sid, "SAVEPOINT sp_old_err").unwrap();
    let old_err = db
        .query_in_session(sid, "SELECT * FROM m_row_old LIMIT 5", &[])
        .expect_err("reading renamed m_row_old pre-commit must fail 0A000");
    assert_eq!(sqlstate_for_error(&old_err), "0A000", "{old_err}");
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp_old_err").unwrap();

    db.execute_for_session(sid, "INSERT INTO m_row VALUES (501, 'new_r', 9001)")
        .unwrap();
    db.execute_for_session(sid, "INSERT INTO m_col VALUES (502, 7, 'new_c')")
        .unwrap();
    db.execute_for_session(sid, "INSERT INTO m_drop VALUES (503, 'new_d', 9003)")
        .unwrap();

    assert_eq!(session_ids(&db, sid, "SELECT payload FROM m_row LIMIT 5"), [9001]);
    assert_eq!(session_ids(&db, sid, "SELECT k FROM m_col LIMIT 5"), [7]);
    assert_eq!(session_ids(&db, sid, "SELECT payload FROM m_drop LIMIT 5"), [9003]);

    db.commit_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    assert_eq!(ids(&db, "SELECT id FROM m_row"), [501]);
    assert_eq!(sorted_texts(&db, "SELECT tag FROM m_col"), vec!["new_c"]);
    assert_eq!(ids(&db, "SELECT id FROM m_drop"), [503]);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM m_row_old"), 50);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM m_col_old"), 50);
}

#[test]
fn probe_6_reverify_iter5_probe3_savepoint_and_swap() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE sp_a (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO sp_a VALUES (1, 10), (2, 20), (3, 30)");
    run(&db, "CREATE TABLE sp_b (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO sp_b VALUES (10, 100), (20, 200)");

    let sid = db.create_session("p6_rc", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_for_session(sid, "SAVEPOINT before_ddl").unwrap();
    db.execute_for_session(sid, "ALTER TABLE sp_a RENAME TO sp_tmp")
        .unwrap();
    db.execute_for_session(sid, "ALTER TABLE sp_b RENAME TO sp_a").unwrap();
    db.execute_for_session(sid, "ALTER TABLE sp_tmp RENAME TO sp_b")
        .unwrap();

    db.execute_for_session(sid, "SAVEPOINT sp_check").unwrap();
    let e = db
        .query_in_session(sid, "SELECT id FROM sp_a", &[])
        .expect_err("renamed table read pre-commit must fail 0A000");
    assert_eq!(sqlstate_for_error(&e), "0A000", "{e}");
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp_check").unwrap();

    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT before_ddl").unwrap();
    assert_eq!(session_ids(&db, sid, "SELECT COUNT(*) FROM sp_a"), [3]);
    assert_eq!(session_ids(&db, sid, "SELECT SUM(v) FROM sp_a"), [60]);
    assert_eq!(
        session_ids(&db, sid, "SELECT id FROM sp_a ORDER BY v DESC LIMIT 2"),
        [3, 2]
    );
    let lim2 = session_ids(&db, sid, "SELECT id FROM sp_a LIMIT 2");
    assert_eq!(lim2.len(), 2);
    for id in &lim2 {
        assert!([1, 2, 3].contains(id), "unexpected id in LIMIT 2: {lim2:?}");
    }

    db.execute_for_session(sid, "ALTER TABLE sp_a RENAME TO sp_tmp")
        .unwrap();
    db.execute_for_session(sid, "ALTER TABLE sp_b RENAME TO sp_a").unwrap();
    db.execute_for_session(sid, "ALTER TABLE sp_tmp RENAME TO sp_b")
        .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    assert_eq!(ids(&db, "SELECT id FROM sp_a"), [10, 20]);
    assert_eq!(ids(&db, "SELECT v FROM sp_a"), [100, 200]);
    assert_eq!(ids(&db, "SELECT id FROM sp_b"), [1, 2, 3]);
    assert_eq!(ids(&db, "SELECT v FROM sp_b"), [10, 20, 30]);
}

#[test]
fn probe_7_reverify_iter5_probe4_rr_ser_limit_dml_ddl() {
    for iso in [IsolationLevel::RepeatableRead, IsolationLevel::Serializable] {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        run(&db, "CREATE TABLE iso_ro (id INT PRIMARY KEY, v INT)");
        run(&db, "CREATE TABLE iso_t (id INT PRIMARY KEY, v INT)");
        run(&db, "CREATE TABLE iso_d (id INT PRIMARY KEY, v INT)");
        let vals: String = (1..=10)
            .map(|i| format!("({i}, {})", i * 10))
            .collect::<Vec<_>>()
            .join(",");
        run(&db, &format!("INSERT INTO iso_ro VALUES {vals}"));
        run(&db, &format!("INSERT INTO iso_t VALUES {vals}"));
        run(&db, &format!("INSERT INTO iso_d VALUES {vals}"));

        let tx = db.begin_transaction_with(iso).unwrap();
        if iso == IsolationLevel::RepeatableRead {
            run(&db, "INSERT INTO iso_ro VALUES (99, 990)");
        }
        assert_eq!(tx.query("SELECT * FROM iso_ro LIMIT 20", &[]).unwrap().len(), 10);

        tx.execute("DELETE FROM iso_d WHERE id = 1").unwrap();
        tx.execute("UPDATE iso_d SET v = 777 WHERE id = 2").unwrap();
        tx.execute("DROP TABLE iso_d").unwrap();
        tx.execute("CREATE TABLE iso_d (id INT PRIMARY KEY, label TEXT)")
            .unwrap();
        assert_eq!(tx.query("SELECT * FROM iso_d LIMIT 5", &[]).unwrap(), vec![]);
        assert_eq!(
            int(&tx.query("SELECT COUNT(*) FROM iso_d", &[]).unwrap()[0].values[0]),
            0
        );
        tx.execute("INSERT INTO iso_d VALUES (99, 'new_d')").unwrap();
        assert_eq!(tx.query("SELECT * FROM iso_d LIMIT 5", &[]).unwrap().len(), 1);

        tx.execute("ALTER TABLE iso_t RENAME TO iso_u").unwrap();
        tx.execute("CREATE TABLE iso_t (id INT PRIMARY KEY, label TEXT)")
            .unwrap();
        assert_eq!(tx.query("SELECT * FROM iso_t LIMIT 5", &[]).unwrap(), vec![]);
        assert_eq!(
            int(&tx.query("SELECT COUNT(*) FROM iso_t", &[]).unwrap()[0].values[0]),
            0
        );
        tx.execute("INSERT INTO iso_t VALUES (77, 'hi')").unwrap();
        let got = tx.query("SELECT label FROM iso_t LIMIT 5", &[]).unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].values[0], Value::String("hi".to_string()));

        tx.commit().unwrap();
        assert_eq!(sorted_texts(&db, "SELECT label FROM iso_t"), vec!["hi"]);
        assert_eq!(sorted_texts(&db, "SELECT label FROM iso_d"), vec!["new_d"]);
        assert_eq!(count(&db, "SELECT COUNT(*) FROM iso_u"), 10);
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM iso_ro"),
            if iso == IsolationLevel::RepeatableRead { 11 } else { 10 }
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn probe_8_unchallenged_inline_fk_rename_create_and_pgwire_savepoints() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());
        run(&db, "CREATE TABLE p8 (id INT PRIMARY KEY)");
        run(&db, "INSERT INTO p8 VALUES (10), (20)");
        run(
            &db,
            "CREATE TABLE c8 (id INT PRIMARY KEY, pid1 INT REFERENCES p8(id), pid2 INT)",
        );
        run(&db, "INSERT INTO c8 VALUES (1, 10, 20)");

        // 1. RENAME+CREATE using inline REFERENCES in CREATE TABLE
        run(&db, "BEGIN");
        run(&db, "ALTER TABLE c8 RENAME TO c8_old");
        run(
            &db,
            "CREATE TABLE c8 (id INT PRIMARY KEY, pid1 INT REFERENCES p8(id), pid2 INT)",
        );
        run(&db, "INSERT INTO c8 VALUES (2, 20, 10)");
        run(&db, "COMMIT");

        assert_eq!(ids(&db, "SELECT id FROM c8 WHERE pid1 = 20"), [2]);
        assert_eq!(ids(&db, "SELECT id FROM c8_old WHERE pid1 = 10"), [1]);
        let fk_err = db.execute("INSERT INTO c8 VALUES (3, 999, 10)").unwrap_err();
        assert_eq!(sqlstate_for_error(&fk_err), "23503", "{fk_err}");
        let fk_err_old = db.execute("INSERT INTO c8_old VALUES (3, 999, 10)").unwrap_err();
        assert_eq!(sqlstate_for_error(&fk_err_old), "23503", "{fk_err_old}");

        // 2. PgServer wire: SAVEPOINT + ADD CONSTRAINT over staged inserts + ROLLBACK TO SAVEPOINT, and multi-clause DROP+ADD+RENAME
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = PgServer::new(PgServerConfig::with_address(addr), Arc::clone(&db)).unwrap();
        let srv_task = tokio::spawn(async move { server.serve_with_listener(listener).await });
        tokio::time::timeout(Duration::from_secs(15), async {
            let conn_str = format!("host=127.0.0.1 port={} user=postgres", addr.port());
            let (client, conn) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls).await.unwrap();
            let conn_task = tokio::spawn(conn);

            client
                .batch_execute(
                    "BEGIN; \
                     CREATE TABLE pg_sp (id INT PRIMARY KEY, pid INT, u INT UNIQUE); \
                     INSERT INTO pg_sp VALUES (1, 10, 100); \
                     SAVEPOINT sp_fk; \
                     ALTER TABLE pg_sp ADD CONSTRAINT pg_sp_fk FOREIGN KEY (pid) REFERENCES p8(id); \
                     ROLLBACK TO SAVEPOINT sp_fk; \
                     COMMIT;",
                )
                .await
                .unwrap();

            assert!(client.execute("INSERT INTO pg_sp VALUES (1, 20, 200)", &[]).await.is_err());
            assert!(client.execute("INSERT INTO pg_sp VALUES (2, 20, 100)", &[]).await.is_err());
            client
                .execute("INSERT INTO pg_sp VALUES (2, 999, 200)", &[])
                .await
                .unwrap();

            client
                .batch_execute(
                    "CREATE TABLE pg_mc (id INT PRIMARY KEY, pid1 INT, pid2 INT); \
                     ALTER TABLE pg_mc ADD CONSTRAINT mc_fk FOREIGN KEY (pid1) REFERENCES p8(id); \
                     INSERT INTO pg_mc VALUES (1, 10, 20);",
                )
                .await
                .unwrap();
            client
                .batch_execute(
                    "BEGIN; \
                     ALTER TABLE pg_mc DROP CONSTRAINT mc_fk, ADD CONSTRAINT mc_fk FOREIGN KEY (pid2) REFERENCES p8(id); \
                     ALTER TABLE pg_mc RENAME TO pg_mc2; \
                     COMMIT;",
                )
                .await
                .unwrap();

            let r: i32 = client
                .query_one("SELECT id FROM pg_mc2 WHERE pid2 = 20", &[])
                .await
                .unwrap()
                .get(0);
            assert_eq!(r, 1);
            assert!(client
                .execute("INSERT INTO pg_mc2 VALUES (2, 999, 999)", &[])
                .await
                .is_err());

            drop(client);
            let _ = conn_task.await;
        })
        .await
        .unwrap();
        srv_task.abort();
        let _ = srv_task.await;
    }

    let reopened = EmbeddedDatabase::new(dir.path()).unwrap();
    for tbl in ["c8", "c8_old", "pg_mc2"] {
        assert!(
            reopened
                .storage
                .art_indexes()
                .list_table_indexes(tbl)
                .iter()
                .any(|(_, k, _)| *k == ArtIndexType::ForeignKey),
            "after reopen {tbl} missing FK index"
        );
    }
}

#[test]
fn non_escrow_tables_savepoint_drop_rollback_and_escrow_update() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE ne_t (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO ne_t VALUES (1, 100)");
    assert_eq!(count(&db, "SELECT COUNT(*) FROM ne_t"), 1);

    let sid = db.create_session("ne_sp", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    // Non-escrow INSERT marks ne_t in Transaction::non_escrow_tables.
    db.execute_for_session(sid, "INSERT INTO ne_t VALUES (2, 200)").unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp").unwrap();
    db.execute_for_session(sid, "DROP TABLE ne_t").unwrap();
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp").unwrap();
    // Escrow UPDATE after rolling back DROP TABLE.
    db.execute_params_for_session(
        sid,
        "UPDATE ne_t SET v = v + $1 WHERE id = $2",
        &[Value::Int4(5), Value::Int4(1)],
    )
    .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    assert_eq!(ids(&db, "SELECT v FROM ne_t"), [105, 200]);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM ne_t"), 2);
}

#[test]
fn same_txn_parent_rename_and_create_table_unique_index_fk_isolation() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE p_uq (id INT PRIMARY KEY, code INT)");
    run(&db, "CREATE UNIQUE INDEX p_uq_code ON p_uq(code)");
    run(&db, "INSERT INTO p_uq VALUES (1, 100)");

    // Pre-existing parent with CREATE UNIQUE INDEX renamed in txn -> child CREATE TABLE REFERENCES p_uq2(code) must succeed.
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE p_uq RENAME TO p_uq2");
    run(
        &db,
        "CREATE TABLE ch_uq (id INT PRIMARY KEY, pcode INT REFERENCES p_uq2(code))",
    );
    run(&db, "COMMIT");
    run(&db, "INSERT INTO ch_uq VALUES (1, 100)");
    let bad = db.execute("INSERT INTO ch_uq VALUES (2, 999)").unwrap_err();
    assert_eq!(sqlstate_for_error(&bad), "23503", "{bad}");

    // RENAME+CREATE isolation: new p_uq2 has NO unique index on code, so child referencing p_uq2(code) must fail 42830.
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE p_uq2 RENAME TO p_uq3");
    run(&db, "CREATE TABLE p_uq2 (id INT PRIMARY KEY, code INT)");
    let err = db
        .execute("CREATE TABLE ch_bad (id INT PRIMARY KEY, pcode INT REFERENCES p_uq2(code))")
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&err), "42830", "{err}");
    run(&db, "ROLLBACK");
}

#[test]
fn concurrent_read_committed_hides_uncommitted_fk_and_unique_indexes() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE par_vis (id INT PRIMARY KEY, code INT)");
    run(&db, "INSERT INTO par_vis VALUES (1, 10)");
    run(&db, "CREATE TABLE ch_vis (id INT PRIMARY KEY, pid INT)");
    run(&db, "INSERT INTO ch_vis VALUES (1, 1)");

    let s1 = db.create_session("vis_ddl", IsolationLevel::ReadCommitted).unwrap();
    let s2 = db.create_session("vis_read", IsolationLevel::ReadCommitted).unwrap();

    // 1. Uncommitted ADD FK hidden from pg_index / list_indexes
    db.begin_transaction_for_session(s1).unwrap();
    db.execute_for_session(
        s1,
        "ALTER TABLE ch_vis ADD CONSTRAINT fk_vis_c FOREIGN KEY (pid) REFERENCES par_vis(id)",
    )
    .unwrap();
    assert!(
        !db.storage
            .art_indexes()
            .list_indexes()
            .iter()
            .any(|(name, _, _, _)| name == "fk_vis_c"),
        "uncommitted hidden FK index must not appear in list_indexes"
    );
    let pg_idx_rows = db
        .query_in_session(
            s2,
            "SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = 'fk_vis_c'",
            &[],
        )
        .unwrap();
    assert!(pg_idx_rows.is_empty(), "pg_index leaked uncommitted hidden FK index");
    db.rollback_transaction_for_session(s1).unwrap();

    // 2. Uncommitted ADD UNIQUE hidden from concurrent unique_key_covers / validate_create_table_fk_targets
    db.begin_transaction_for_session(s1).unwrap();
    db.execute_for_session(s1, "ALTER TABLE par_vis ADD CONSTRAINT uq_vis UNIQUE (code)")
        .unwrap();
    assert!(
        !db.storage
            .catalog()
            .unique_key_covers("par_vis", &["code".to_string()])
            .unwrap(),
        "concurrent unique_key_covers must not see uncommitted hidden unique index"
    );
    db.rollback_transaction_for_session(s1).unwrap();
    let fk_err = db
        .execute_for_session(
            s2,
            "CREATE TABLE ch_race (id INT PRIMARY KEY, pcode INT REFERENCES par_vis(code))",
        )
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&fk_err), "42830", "{fk_err}");

    db.destroy_session(s1).unwrap();
    db.destroy_session(s2).unwrap();
}

fn disk_config(path: &Path) -> Config {
    let mut cfg = Config::default();
    cfg.storage.path = Some(path.to_path_buf());
    cfg.storage.memory_only = false;
    cfg
}

fn find_fk_index_names(db: &EmbeddedDatabase, table: &str) -> Vec<String> {
    db.storage
        .art_indexes()
        .list_table_indexes(table)
        .into_iter()
        .filter(|(_, k, _)| *k == ArtIndexType::ForeignKey)
        .map(|(n, _, _)| n)
        .collect()
}

// ===========================================================================
// Folded Probes from e4LyRT (Probe 1..3) + R2 regression test
// ===========================================================================

#[test]
fn probe1a_complex_txn_fk_chain_savepoint_drop_cascade_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("db");

    {
        let db = EmbeddedDatabase::with_config(disk_config(&db_path)).unwrap();

        run(&db, "BEGIN");
        run(&db, "CREATE TABLE p (id INT PRIMARY KEY)");
        run(&db, "CREATE TABLE c (id INT PRIMARY KEY, pid INT)");
        run(
            &db,
            "ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY (pid) REFERENCES p(id)",
        );
        run(&db, "ALTER TABLE p RENAME TO p2");
        run(&db, "CREATE TABLE p (id INT PRIMARY KEY)");
        run(&db, "CREATE TABLE c2 (id INT PRIMARY KEY, pid INT)");
        run(
            &db,
            "ALTER TABLE c2 ADD CONSTRAINT c2_fk FOREIGN KEY (pid) REFERENCES p(id)",
        );
        run(&db, "ALTER TABLE p2 RENAME TO p3");
        run(&db, "SAVEPOINT sp_r");
        run(&db, "ALTER TABLE p RENAME TO p4");
        run(&db, "ROLLBACK TO SAVEPOINT sp_r");
        run(&db, "COMMIT");
        run(&db, "INSERT INTO p3 VALUES (1)");
        run(&db, "INSERT INTO p VALUES (2)");

        let c_fks = find_fk_index_names(&db, "c");
        assert_eq!(c_fks.len(), 1, "c must have exactly 1 FK index: {c_fks:?}");
        let c_info = db.storage.art_indexes().get_fk_info(&c_fks[0]).unwrap();
        assert_eq!(c_info.table, "c");
        assert_eq!(c_info.ref_table, "p3");
        assert!(db.storage.art_indexes().has_fk_index(
            "c",
            &c_info.name,
            &["pid".to_string()],
            "p3",
            &["id".to_string()],
        ));

        let second_child_fks = find_fk_index_names(&db, "c2");
        assert_eq!(
            second_child_fks.len(),
            1,
            "c2 must have exactly 1 FK index: {second_child_fks:?}"
        );
        let second_child_info = db.storage.art_indexes().get_fk_info(&second_child_fks[0]).unwrap();
        assert_eq!(second_child_info.table, "c2");
        assert_eq!(second_child_info.ref_table, "p");
        assert!(db
            .storage
            .art_indexes()
            .has_fk_index("c2", "c2_fk", &["pid".to_string()], "p", &["id".to_string()],));

        run(&db, "INSERT INTO c VALUES (10, 1)");
        let err_c = db.execute("INSERT INTO c VALUES (11, 2)").unwrap_err();
        assert_eq!(sqlstate_for_error(&err_c), "23503", "{err_c}");

        run(&db, "INSERT INTO c2 VALUES (20, 2)");
        let err_c2 = db.execute("INSERT INTO c2 VALUES (21, 1)").unwrap_err();
        assert_eq!(sqlstate_for_error(&err_c2), "23503", "{err_c2}");
    }

    {
        let db = EmbeddedDatabase::with_config(disk_config(&db_path)).unwrap();

        let c_fks = find_fk_index_names(&db, "c");
        assert_eq!(c_fks.len(), 1, "after reopen, c must keep 1 FK index: {c_fks:?}");
        let c_info = db.storage.art_indexes().get_fk_info(&c_fks[0]).unwrap();
        assert_eq!(c_info.ref_table, "p3");
        assert!(db.storage.art_indexes().has_fk_index(
            "c",
            &c_info.name,
            &["pid".to_string()],
            "p3",
            &["id".to_string()],
        ));

        let second_child_fks = find_fk_index_names(&db, "c2");
        assert_eq!(
            second_child_fks.len(),
            1,
            "after reopen, c2 must keep 1 FK index: {second_child_fks:?}"
        );
        let second_child_info = db.storage.art_indexes().get_fk_info(&second_child_fks[0]).unwrap();
        assert_eq!(second_child_info.ref_table, "p");
        assert!(db
            .storage
            .art_indexes()
            .has_fk_index("c2", "c2_fk", &["pid".to_string()], "p", &["id".to_string()],));

        run(&db, "DROP TABLE p3 CASCADE");
        assert!(
            find_fk_index_names(&db, "c").is_empty(),
            "c must have 0 FK indexes after DROP p3 CASCADE"
        );
        assert!(db.storage.art_indexes().get_fk_info(&c_fks[0]).is_none());
        assert_eq!(
            find_fk_index_names(&db, "c2").len(),
            1,
            "c2 must keep its FK index after DROP p3 CASCADE"
        );

        run(&db, "DROP TABLE p CASCADE");
        assert!(
            find_fk_index_names(&db, "c2").is_empty(),
            "c2 must have 0 FK indexes after DROP p CASCADE"
        );
        assert!(db.storage.art_indexes().get_fk_info("c2_fk").is_none());
    }

    {
        let db = EmbeddedDatabase::with_config(disk_config(&db_path)).unwrap();
        assert_eq!(find_fk_index_names(&db, "c"), [] as [String; 0]);
        assert_eq!(find_fk_index_names(&db, "c2"), [] as [String; 0]);
        run(&db, "INSERT INTO c VALUES (12, 999)");
        run(&db, "INSERT INTO c2 VALUES (22, 999)");
    }
}

#[test]
fn probe1b_txn_created_child_drop_parent_cascade_then_rename_child_leaks_fk() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE p_leak (id INT PRIMARY KEY)");
    run(&db, "CREATE TABLE c_leak (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE c_leak ADD CONSTRAINT c_leak_fk FOREIGN KEY (pid) REFERENCES p_leak(id)",
    );
    run(&db, "DROP TABLE p_leak CASCADE");
    run(&db, "ALTER TABLE c_leak RENAME TO c_leak2");
    run(&db, "COMMIT");

    let leaked = find_fk_index_names(&db, "c_leak2");
    assert!(
        leaked.is_empty(),
        "c_leak2 leaked dropped FK ART index(es) after CREATE c -> DROP p CASCADE -> RENAME c TO c2: {leaked:?}"
    );
    assert!(db.storage.art_indexes().get_fk_info("c_leak_fk").is_none());
}

#[test]
fn probe1d_txn_created_child_rename_before_drop_parent_cascade() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE p_ord (id INT PRIMARY KEY)");
    run(&db, "CREATE TABLE c_ord (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE c_ord ADD CONSTRAINT c_ord_fk FOREIGN KEY (pid) REFERENCES p_ord(id)",
    );
    run(&db, "ALTER TABLE c_ord RENAME TO c_ord2");
    run(&db, "DROP TABLE p_ord CASCADE");
    run(&db, "COMMIT");

    let leaked = find_fk_index_names(&db, "c_ord2");
    assert!(
        leaked.is_empty(),
        "c_ord2 leaked FK ART index after RENAME c -> DROP p CASCADE: {leaked:?}"
    );
    assert!(db.storage.art_indexes().get_fk_info("c_ord_fk").is_none());
}

#[test]
fn probe1c_table_level_fk_rename_drop_cascade_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("db");

    {
        let db = EmbeddedDatabase::with_config(disk_config(&db_path)).unwrap();
        run(&db, "BEGIN");
        run(&db, "CREATE TABLE p_tl (id INT PRIMARY KEY)");
        run(
            &db,
            "CREATE TABLE c_tl (id INT PRIMARY KEY, pid INT, CONSTRAINT tl_fk FOREIGN KEY (pid) REFERENCES p_tl(id))",
        );
        run(&db, "ALTER TABLE p_tl RENAME TO p_tl2");
        run(&db, "COMMIT");
        run(&db, "INSERT INTO p_tl2 VALUES (1)");

        run(&db, "INSERT INTO c_tl VALUES (10, 1)");
        let err = db.execute("INSERT INTO c_tl VALUES (11, 999)").unwrap_err();
        assert_eq!(sqlstate_for_error(&err), "23503", "{err}");
    }

    {
        let db = EmbeddedDatabase::with_config(disk_config(&db_path)).unwrap();
        let fks = find_fk_index_names(&db, "c_tl");
        assert_eq!(fks.len(), 1, "table-level FK must hydrate on reopen: {fks:?}");
        let info = db.storage.art_indexes().get_fk_info(&fks[0]).unwrap();
        assert_eq!(info.ref_table, "p_tl2");

        run(&db, "DROP TABLE p_tl2 CASCADE");
        assert!(
            find_fk_index_names(&db, "c_tl").is_empty(),
            "DROP p_tl2 CASCADE must retire table-level FK index"
        );
    }
}

#[test]
fn probe2a_self_ref_fk_txn_rename_create_rename_column_savepoint_and_drop_cascade() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    run(&db, "BEGIN");
    run(&db, "CREATE TABLE emp (id INT PRIMARY KEY, mgr_id INT)");
    run(
        &db,
        "ALTER TABLE emp ADD CONSTRAINT mgr_fk FOREIGN KEY (mgr_id) REFERENCES emp(id)",
    );
    run(&db, "ALTER TABLE emp RENAME TO staff");
    run(&db, "CREATE TABLE emp (id INT PRIMARY KEY, mgr_id INT)");
    run(
        &db,
        "ALTER TABLE emp ADD CONSTRAINT new_mgr_fk FOREIGN KEY (mgr_id) REFERENCES emp(id)",
    );

    run(&db, "SAVEPOINT sp_col");
    run(&db, "ALTER TABLE staff RENAME COLUMN id TO emp_id");

    let info_mid = db.storage.art_indexes().get_fk_info("mgr_fk").unwrap();
    assert_eq!(info_mid.ref_columns, ["emp_id"]);

    let emp_info_mid = db.storage.art_indexes().get_fk_info("new_mgr_fk").unwrap();
    assert_eq!(emp_info_mid.ref_columns, ["id"], "new emp ref_columns leaked rename");

    run(&db, "ROLLBACK TO SAVEPOINT sp_col");
    let info_reverted = db.storage.art_indexes().get_fk_info("mgr_fk").unwrap();
    assert_eq!(
        info_reverted.ref_columns,
        ["id"],
        "UndoColumnRename failed to revert staff self-ref FK ref_columns"
    );

    run(&db, "ALTER TABLE staff RENAME COLUMN id TO emp_id");
    run(&db, "ALTER TABLE staff RENAME COLUMN mgr_id TO boss_id");
    run(&db, "COMMIT");

    let staff_fks = find_fk_index_names(&db, "staff");
    assert_eq!(staff_fks.len(), 1);
    let committed_staff_info = db.storage.art_indexes().get_fk_info(&staff_fks[0]).unwrap();
    assert_eq!(committed_staff_info.table, "staff");
    assert_eq!(committed_staff_info.ref_table, "staff");
    assert_eq!(committed_staff_info.columns, ["boss_id"]);
    assert_eq!(committed_staff_info.ref_columns, ["emp_id"]);

    let emp_fks = find_fk_index_names(&db, "emp");
    assert_eq!(emp_fks.len(), 1);
    let committed_emp_info = db.storage.art_indexes().get_fk_info(&emp_fks[0]).unwrap();
    assert_eq!(committed_emp_info.table, "emp");
    assert_eq!(committed_emp_info.ref_table, "emp");
    assert_eq!(committed_emp_info.columns, ["mgr_id"]);
    assert_eq!(committed_emp_info.ref_columns, ["id"]);

    run(&db, "INSERT INTO staff VALUES (1, NULL)");
    run(&db, "INSERT INTO staff VALUES (2, 1)");
    let err_s = db.execute("INSERT INTO staff VALUES (3, 999)").unwrap_err();
    assert_eq!(sqlstate_for_error(&err_s), "23503", "{err_s}");

    run(&db, "INSERT INTO emp VALUES (10, NULL)");
    run(&db, "INSERT INTO emp VALUES (20, 10)");
    let err_e = db.execute("INSERT INTO emp VALUES (30, 999)").unwrap_err();
    assert_eq!(sqlstate_for_error(&err_e), "23503", "{err_e}");

    run(&db, "DROP TABLE staff CASCADE");
    assert_eq!(find_fk_index_names(&db, "staff"), [] as [String; 0]);
    assert_eq!(find_fk_index_names(&db, "emp").len(), 1);
    run(&db, "DROP TABLE emp CASCADE");
    assert_eq!(find_fk_index_names(&db, "emp"), [] as [String; 0]);
}

#[test]
fn probe2b_alter_rename_column_txn_created_renamed_parent_savepoint_and_failed_multi_clause() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    run(&db, "BEGIN");
    run(&db, "CREATE TABLE p (id INT PRIMARY KEY, code INT UNIQUE)");
    run(&db, "CREATE TABLE c (id INT PRIMARY KEY, pcode INT)");
    run(
        &db,
        "ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY (pcode) REFERENCES p(code)",
    );
    run(&db, "ALTER TABLE p RENAME TO p2");
    run(&db, "CREATE TABLE p (id INT PRIMARY KEY, code INT UNIQUE)");
    run(&db, "CREATE TABLE c2 (id INT PRIMARY KEY, pcode INT)");
    run(
        &db,
        "ALTER TABLE c2 ADD CONSTRAINT c2_fk FOREIGN KEY (pcode) REFERENCES p(code)",
    );

    run(&db, "SAVEPOINT sp_before_col");
    run(&db, "ALTER TABLE p2 RENAME TO p3");
    run(&db, "ALTER TABLE p3 RENAME COLUMN code TO code_v3");
    assert_eq!(
        db.storage.art_indexes().get_fk_info("c_fk").unwrap().ref_columns,
        ["code_v3"]
    );
    assert_eq!(
        db.storage.art_indexes().get_fk_info("c2_fk").unwrap().ref_columns,
        ["code"]
    );
    run(&db, "ROLLBACK TO SAVEPOINT sp_before_col");

    assert_eq!(
        db.storage.art_indexes().get_fk_info("c_fk").unwrap().ref_columns,
        ["code"]
    );

    run(&db, "SAVEPOINT sp_fail_alter");
    let alter_err = db
        .execute("ALTER TABLE p2 RENAME COLUMN code TO code_bad, RENAME COLUMN no_such_col TO nope")
        .unwrap_err();
    assert_ne!(alter_err.to_string(), "");
    run(&db, "ROLLBACK TO SAVEPOINT sp_fail_alter");

    assert_eq!(
        db.storage.art_indexes().get_fk_info("c_fk").unwrap().ref_columns,
        ["code"],
        "failed multi-clause ALTER TABLE leaked column rename into c_fk.ref_columns"
    );

    run(&db, "ALTER TABLE p2 RENAME COLUMN code TO code2");
    run(&db, "COMMIT");

    let c_info = db.storage.art_indexes().get_fk_info("c_fk").unwrap();
    assert_eq!(c_info.ref_table, "p2");
    assert_eq!(c_info.ref_columns, ["code2"]);
    let second_child_info = db.storage.art_indexes().get_fk_info("c2_fk").unwrap();
    assert_eq!(second_child_info.ref_table, "p");
    assert_eq!(second_child_info.ref_columns, ["code"]);

    run(&db, "INSERT INTO p2 VALUES (1, 100)");
    run(&db, "INSERT INTO p VALUES (2, 200)");
    run(&db, "INSERT INTO c VALUES (10, 100)");
    let err_c = db.execute("INSERT INTO c VALUES (11, 200)").unwrap_err();
    assert_eq!(sqlstate_for_error(&err_c), "23503", "{err_c}");

    let dup_err = db.execute("INSERT INTO p2 VALUES (99, 100)").unwrap_err();
    assert_eq!(sqlstate_for_error(&dup_err), "23505", "{dup_err}");
}

#[test]
fn probe3a_promote_escrow_write_group_ceiling_failure_under_savepoint_preserves_delta() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE esc_cap (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_cap VALUES (1, 100)");

    let sid = db.create_session("cap_s", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_cap SET v = v + $1 WHERE id = $2",
        &[Value::Int4(25), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp1").unwrap();

    db.storage.debug_set_write_group_ceiling(Some(1));
    let drop_res = db.execute_for_session(sid, "DROP TABLE esc_cap");
    db.storage.debug_set_write_group_ceiling(None);
    assert!(
        drop_res.is_err(),
        "DROP TABLE must fail when promote exceeds write-group ceiling"
    );

    let aborted_err = db
        .query_in_session(sid, "SELECT v FROM esc_cap WHERE id = 1", &[])
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&aborted_err), "25P02", "{aborted_err}");

    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp1").unwrap();
    assert_eq!(
        session_ids(&db, sid, "SELECT v FROM esc_cap WHERE id = 1"),
        [125],
        "ROLLBACK TO SAVEPOINT lost staged delta after promote ceiling failure"
    );
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(
        ids(&db, "SELECT v FROM esc_cap WHERE id = 1"),
        [125],
        "COMMIT lost escrow delta after promote ceiling failure"
    );

    db.destroy_session(sid).unwrap();

    // Verify s1 did not leak an Exclusive lock on row 1 after commit.
    let s2 = db.create_session("cap_s2", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(s2).unwrap();
    db.execute_for_session(s2, "SET LOCAL lock_timeout = '100ms'").unwrap();
    db.execute_params_for_session(
        s2,
        "UPDATE esc_cap SET v = v + $1 WHERE id = $2",
        &[Value::Int4(1), Value::Int4(1)],
    )
    .unwrap();
    db.commit_transaction_for_session(s2).unwrap();
    assert_eq!(ids(&db, "SELECT v FROM esc_cap WHERE id = 1"), [126]);
    db.destroy_session(s2).unwrap();
}

#[test]
fn probe3b_multi_row_escrow_partial_promotion_contention_and_savepoint_rollback() {
    let mut cfg = Config::default();
    cfg.storage.memory_only = true;
    cfg.session.lock_timeout_ms = 60;
    let db = EmbeddedDatabase::with_config(cfg).unwrap();

    run(&db, "CREATE TABLE esc_multi (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_multi VALUES (1, 100), (2, 200)");

    let s1 = db.create_session("em1", IsolationLevel::ReadCommitted).unwrap();
    let s2 = db.create_session("em2", IsolationLevel::ReadCommitted).unwrap();

    db.begin_transaction_for_session(s1).unwrap();
    db.execute_params_for_session(
        s1,
        "UPDATE esc_multi SET v = v + $1 WHERE id = $2",
        &[Value::Int4(10), Value::Int4(1)],
    )
    .unwrap();
    db.execute_params_for_session(
        s1,
        "UPDATE esc_multi SET v = v + $1 WHERE id = $2",
        &[Value::Int4(20), Value::Int4(2)],
    )
    .unwrap();

    db.begin_transaction_for_session(s2).unwrap();
    db.execute_params_for_session(
        s2,
        "UPDATE esc_multi SET v = v + $1 WHERE id = $2",
        &[Value::Int4(50), Value::Int4(2)],
    )
    .unwrap();

    db.execute_for_session(s1, "SAVEPOINT sp1").unwrap();
    db.execute_params_for_session(
        s1,
        "UPDATE esc_multi SET v = v + $1 WHERE id = $2",
        &[Value::Int4(5), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(s1, "SAVEPOINT sp2").unwrap();

    let drop_err = db
        .execute_for_session(s1, "DROP TABLE esc_multi")
        .expect_err("DROP TABLE must fail under concurrent escrow claim on row 2");
    assert_ne!(drop_err.to_string(), "");

    db.execute_for_session(s1, "ROLLBACK TO SAVEPOINT sp1").unwrap();
    assert_eq!(session_ids(&db, s1, "SELECT v FROM esc_multi WHERE id = 1"), [110]);
    assert_eq!(session_ids(&db, s1, "SELECT v FROM esc_multi WHERE id = 2"), [220]);

    db.commit_transaction_for_session(s1).unwrap();
    db.commit_transaction_for_session(s2).unwrap();

    assert_eq!(ids(&db, "SELECT v FROM esc_multi WHERE id = 1"), [110]);
    assert_eq!(ids(&db, "SELECT v FROM esc_multi WHERE id = 2"), [270]);

    db.destroy_session(s1).unwrap();
    db.destroy_session(s2).unwrap();
}

#[test]
fn r2_promote_escrow_for_row_savepoint_updates_non_escrow_tables_for_implicit_smfi() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE r2_smfi (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO r2_smfi VALUES (1, 100), (2, 200)");
    // Warm implicit_smfi before the transaction.
    assert_eq!(count(&db, "SELECT SUM(v) FROM r2_smfi"), 300);

    let sid = db.create_session("r2_s", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    // Pre-savepoint escrow delta on row 1.
    db.execute_params_for_session(
        sid,
        "UPDATE r2_smfi SET v = v + $1 WHERE id = $2",
        &[Value::Int4(10), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp").unwrap();
    // DROP TABLE promotes row 1's pre-savepoint delta into sp.snapshot.write_set.
    db.execute_for_session(sid, "DROP TABLE r2_smfi").unwrap();
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp").unwrap();
    // Post-rollback escrow delta on row 2 ensures commit has escrow deltas too.
    db.execute_params_for_session(
        sid,
        "UPDATE r2_smfi SET v = v + $1 WHERE id = $2",
        &[Value::Int4(5), Value::Int4(2)],
    )
    .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    assert_eq!(
        count(&db, "SELECT SUM(v) FROM r2_smfi"),
        315,
        "implicit_smfi SUM(v) became stale because promote_escrow_for_row omitted sp.snapshot.non_escrow_tables"
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM r2_smfi"), 2);
}

// ===========================================================================
// Folded Probes from BB8rhK (Tracks 1..4)
// ===========================================================================

#[test]
fn probe_t1_c_created_then_renamed_fk_and_unique_drop_constraint_same_txn() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE p1c (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO p1c VALUES (1)");

    let sid = db.create_session("t1c", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_for_session(
        sid,
        "CREATE TABLE c1c (id INT PRIMARY KEY, pid INT, code INT, CONSTRAINT c_fk FOREIGN KEY (pid) REFERENCES p1c(id), CONSTRAINT c_uq UNIQUE (code))",
    )
    .unwrap();
    db.execute_for_session(sid, "ALTER TABLE c1c RENAME TO c1c_r").unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp_keep").unwrap();
    db.execute_for_session(sid, "ALTER TABLE c1c_r DROP CONSTRAINT c_fk")
        .unwrap();
    db.execute_for_session(sid, "ALTER TABLE c1c_r DROP CONSTRAINT c_uq")
        .unwrap();
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp_keep").unwrap();
    db.commit_transaction_for_session(sid).unwrap();

    run(&db, "INSERT INTO c1c_r VALUES (1, 1, 10)");
    let fk_err = db.execute("INSERT INTO c1c_r VALUES (2, 999, 20)").unwrap_err();
    assert_eq!(sqlstate_for_error(&fk_err), "23503", "{fk_err}");
    let uq_err = db.execute("INSERT INTO c1c_r VALUES (3, 1, 10)").unwrap_err();
    assert_eq!(sqlstate_for_error(&uq_err), "23505", "{uq_err}");

    db.begin_transaction_for_session(sid).unwrap();
    db.execute_for_session(sid, "ALTER TABLE c1c_r RENAME TO c1c_r2")
        .unwrap();
    let res_fk = db.execute_for_session(sid, "ALTER TABLE c1c_r2 DROP CONSTRAINT c_fk");
    if let Err(err) = res_fk {
        assert_eq!(sqlstate_for_error(&err), "0A000", "unexpected error: {err}");
        db.rollback_transaction_for_session(sid).unwrap();
    } else {
        db.execute_for_session(sid, "ALTER TABLE c1c_r2 DROP CONSTRAINT c_uq")
            .unwrap();
        db.commit_transaction_for_session(sid).unwrap();
        assert!(
            !db.storage
                .art_indexes()
                .list_table_indexes("c1c_r2")
                .iter()
                .any(|(_, k, _)| *k == ArtIndexType::ForeignKey),
            "DROP CONSTRAINT after RENAME in same txn leaked FK ART index"
        );
        run(&db, "INSERT INTO c1c_r2 VALUES (4, 999, 10)");
    }

    db.destroy_session(sid).unwrap();
}

#[test]
fn probe_t2_a_alter_table_pre_rewrite_staged_multi_step_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "CREATE TABLE alt_m (id INT PRIMARY KEY, pre INT, v INT, tag TEXT)");
        run(
            &db,
            "INSERT INTO alt_m VALUES (1, 10, 100, 'c1'), (2, 20, 200, 'c2'), (3, 30, 300, 'c3'), (4, 40, 400, 'c4')",
        );

        let sid = db.create_session("t2a", IsolationLevel::ReadCommitted).unwrap();
        db.begin_transaction_for_session(sid).unwrap();
        db.execute_params_for_session(
            sid,
            "UPDATE alt_m SET v = v + $1 WHERE id = $2",
            &[Value::Int4(5), Value::Int4(1)],
        )
        .unwrap();
        db.execute_for_session(sid, "UPDATE alt_m SET tag = 'u2' WHERE id = 2")
            .unwrap();
        db.execute_for_session(sid, "DELETE FROM alt_m WHERE id = 3").unwrap();
        db.execute_for_session(sid, "INSERT INTO alt_m VALUES (5, 50, 500, 'new5')")
            .unwrap();

        db.execute_for_session(
            sid,
            "ALTER TABLE alt_m DROP COLUMN pre, ADD COLUMN bonus INT DEFAULT 77, RENAME COLUMN v TO val",
        )
        .unwrap();

        let rows = db
            .query_in_session(sid, "SELECT id, val, tag, bonus FROM alt_m ORDER BY id", &[])
            .unwrap();
        assert_eq!(rows.len(), 4, "expected 4 rows, got {rows:?}");
        assert_eq!(int(&rows[0].values[0]), 1);
        assert_eq!(int(&rows[0].values[1]), 105);
        assert_eq!(rows[0].values[2], Value::String("c1".to_string()));
        assert_eq!(int(&rows[0].values[3]), 77);

        assert_eq!(int(&rows[1].values[0]), 2);
        assert_eq!(int(&rows[1].values[1]), 200);
        assert_eq!(rows[1].values[2], Value::String("u2".to_string()));
        assert_eq!(int(&rows[1].values[3]), 77);

        assert_eq!(int(&rows[2].values[0]), 4);
        assert_eq!(int(&rows[2].values[1]), 400);
        assert_eq!(rows[2].values[2], Value::String("c4".to_string()));
        assert_eq!(int(&rows[2].values[3]), 77);

        assert_eq!(int(&rows[3].values[0]), 5);
        assert_eq!(int(&rows[3].values[1]), 500);
        assert_eq!(rows[3].values[2], Value::String("new5".to_string()));
        assert_eq!(int(&rows[3].values[3]), 77);

        db.execute_for_session(sid, "SAVEPOINT sp_mid").unwrap();
        db.execute_params_for_session(
            sid,
            "UPDATE alt_m SET val = val + $1 WHERE id = $2",
            &[Value::Int4(9), Value::Int4(4)],
        )
        .unwrap();
        db.execute_for_session(sid, "INSERT INTO alt_m VALUES (6, 600, 'new6', 88)")
            .unwrap();
        db.execute_for_session(
            sid,
            "ALTER TABLE alt_m ADD COLUMN extra INT DEFAULT 999, RENAME COLUMN tag TO label",
        )
        .unwrap();
        db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp_mid").unwrap();

        assert_eq!(
            session_ids(&db, sid, "SELECT val FROM alt_m ORDER BY id"),
            [105, 200, 400, 500]
        );
        assert_eq!(
            session_ids(&db, sid, "SELECT bonus FROM alt_m ORDER BY id"),
            [77, 77, 77, 77]
        );

        db.execute_for_session(sid, "ALTER TABLE alt_m ADD COLUMN z TEXT DEFAULT 'ok'")
            .unwrap();
        db.commit_transaction_for_session(sid).unwrap();
        db.destroy_session(sid).unwrap();
    }

    let reopened = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(
        ids(&reopened, "SELECT val FROM alt_m ORDER BY id"),
        [105, 200, 400, 500]
    );
    assert_eq!(
        sorted_texts(&reopened, "SELECT z FROM alt_m"),
        vec!["ok", "ok", "ok", "ok"]
    );
}

#[test]
fn probe_t2_b_alter_table_only_escrow_promoted_and_failed_alter_savepoint() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE alt_esc (id INT PRIMARY KEY, pre INT, v INT)");
    run(&db, "INSERT INTO alt_esc VALUES (1, 10, 100)");

    let sid = db.create_session("t2b", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE alt_esc SET v = v + $1 WHERE id = $2",
        &[Value::Int4(15), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(
        sid,
        "ALTER TABLE alt_esc DROP COLUMN pre, ADD COLUMN b INT DEFAULT 7, RENAME COLUMN v TO val",
    )
    .unwrap();

    db.execute_for_session(sid, "SAVEPOINT sp_fail").unwrap();
    let alter_err = db
        .execute_for_session(
            sid,
            "ALTER TABLE alt_esc RENAME COLUMN val TO val_bad, RENAME COLUMN no_such TO nope",
        )
        .unwrap_err();
    assert_ne!(alter_err.to_string(), "");
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp_fail").unwrap();

    db.commit_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    assert_eq!(ids(&db, "SELECT val FROM alt_esc"), [115]);
    assert_eq!(ids(&db, "SELECT b FROM alt_esc"), [7]);
}

#[test]
fn probe_t3_a_non_escrow_tables_savepoint_drop_rollback_smfi_and_nested_sp() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE ne_smfi (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO ne_smfi VALUES (1, 100)");

    let sid = db.create_session("t3a", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp1").unwrap();
    db.execute_for_session(sid, "INSERT INTO ne_smfi VALUES (2, 200)")
        .unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp2").unwrap();
    db.execute_for_session(sid, "DROP TABLE ne_smfi").unwrap();
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp2").unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE ne_smfi SET v = v + $1 WHERE id = $2",
        &[Value::Int4(5), Value::Int4(1)],
    )
    .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    assert_eq!(count(&db, "SELECT COUNT(*) FROM ne_smfi"), 2);
    assert_eq!(count(&db, "SELECT SUM(v) FROM ne_smfi"), 305);
    assert_eq!(count(&db, "SELECT MIN(v) FROM ne_smfi"), 105);
    assert_eq!(count(&db, "SELECT MAX(v) FROM ne_smfi"), 200);

    run(&db, "UPDATE ne_smfi SET v = v + 10 WHERE id = 2");
    assert_eq!(count(&db, "SELECT SUM(v) FROM ne_smfi"), 315);
}

#[test]
fn probe_t3_b_multi_table_drop_failure_and_escrow_overflow() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE md_t1 (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO md_t1 VALUES (1, 100)");
    run(&db, "CREATE TABLE md_ref_p (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO md_ref_p VALUES (1)");
    run(
        &db,
        "CREATE TABLE md_ref_c (id INT PRIMARY KEY, pid INT REFERENCES md_ref_p(id))",
    );
    run(&db, "INSERT INTO md_ref_c VALUES (1, 1)");

    let sid = db.create_session("t3b", IsolationLevel::ReadCommitted).unwrap();

    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE md_t1 SET v = v + $1 WHERE id = $2",
        &[Value::Int4(7), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "INSERT INTO md_t1 VALUES (2, 200)")
        .unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp_drop").unwrap();
    assert!(db.execute_for_session(sid, "DROP TABLE md_t1, md_missing").is_err());
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp_drop").unwrap();

    db.execute_for_session(sid, "SAVEPOINT sp_fk_fail").unwrap();
    assert!(db.execute_for_session(sid, "DROP TABLE md_t1, md_ref_p").is_err());
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp_fk_fail").unwrap();

    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(count(&db, "SELECT COUNT(*) FROM md_t1"), 2);
    assert_eq!(count(&db, "SELECT SUM(v) FROM md_t1"), 307);

    run(&db, "CREATE TABLE ovf_t (id INT PRIMARY KEY, v INT)");
    run(&db, &format!("INSERT INTO ovf_t VALUES (1, {})", i32::MAX - 7));
    let sid2 = db.create_session("t3b_s2", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_for_session(sid, "SET LOCAL lock_timeout = '60ms'").unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE ovf_t SET v = v + $1 WHERE id = $2",
        &[Value::Int4(5), Value::Int4(1)],
    )
    .unwrap();
    db.begin_transaction_for_session(sid2).unwrap();
    db.execute_params_for_session(
        sid2,
        "UPDATE ovf_t SET v = v + $1 WHERE id = $2",
        &[Value::Int4(2), Value::Int4(1)],
    )
    .unwrap();

    db.execute_for_session(sid, "SAVEPOINT sp_ovf").unwrap();
    let drop_err = db.execute_for_session(sid, "DROP TABLE ovf_t").unwrap_err();
    assert!(
        !drop_err.to_string().is_empty(),
        "DROP TABLE must propagate promote_escrow error instead of swallowing"
    );
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp_ovf").unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE ovf_t SET v = v - $1 WHERE id = $2",
        &[Value::Int4(6), Value::Int4(1)],
    )
    .unwrap();
    db.commit_transaction_for_session(sid2).unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(ids(&db, "SELECT v FROM ovf_t"), [i64::from(i32::MAX) - 6]);

    db.destroy_session(sid).unwrap();
    db.destroy_session(sid2).unwrap();
}

#[test]
fn probe_t4_a_unique_index_names_rename_create_savepoint_and_drop_index() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE par_u (id INT PRIMARY KEY, code INT)");
    run(&db, "CREATE UNIQUE INDEX uq_par_code ON par_u(code)");
    run(&db, "INSERT INTO par_u VALUES (1, 100)");

    let sid = db.create_session("t4a", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp0").unwrap();
    db.execute_for_session(sid, "ALTER TABLE par_u RENAME TO par_u2")
        .unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp1").unwrap();
    db.execute_for_session(sid, "CREATE TABLE par_u (id INT PRIMARY KEY, code INT)")
        .unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp2").unwrap();

    let err_new = db
        .execute_for_session(
            sid,
            "CREATE TABLE ch_bad (id INT PRIMARY KEY, pcode INT REFERENCES par_u(code))",
        )
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&err_new), "42830", "{err_new}");
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp2").unwrap();

    db.execute_for_session(
        sid,
        "CREATE TABLE ch_ok (id INT PRIMARY KEY, pcode INT REFERENCES par_u2(code))",
    )
    .unwrap();

    db.execute_for_session(sid, "SAVEPOINT sp3").unwrap();
    db.execute_for_session(sid, "DROP INDEX uq_par_code").unwrap();
    let err_after_drop = db
        .execute_for_session(
            sid,
            "CREATE TABLE ch_drop (id INT PRIMARY KEY, pcode INT REFERENCES par_u2(code))",
        )
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&err_after_drop), "42830", "{err_after_drop}");
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp3").unwrap();

    db.execute_for_session(
        sid,
        "CREATE TABLE ch_ok2 (id INT PRIMARY KEY, pcode INT REFERENCES par_u2(code))",
    )
    .unwrap();

    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp1").unwrap();
    let err_missing = db
        .execute_for_session(
            sid,
            "CREATE TABLE ch_no_p (id INT PRIMARY KEY, pcode INT REFERENCES par_u(code))",
        )
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&err_missing), "42P01", "{err_missing}");

    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp0").unwrap();
    db.execute_for_session(
        sid,
        "CREATE TABLE ch_orig (id INT PRIMARY KEY, pcode INT REFERENCES par_u(code))",
    )
    .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    run(&db, "INSERT INTO ch_orig VALUES (1, 100)");
    let fk_err = db.execute("INSERT INTO ch_orig VALUES (2, 999)").unwrap_err();
    assert_eq!(sqlstate_for_error(&fk_err), "23503", "{fk_err}");
}

#[test]
fn probe_t4_b_concurrent_rc_hides_fk_unique_mv_and_pg_depend() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    run(&db, "CREATE TABLE rc_p (id INT PRIMARY KEY, code INT)");
    run(&db, "INSERT INTO rc_p VALUES (1, 10)");
    run(&db, "CREATE TABLE rc_c (id INT PRIMARY KEY, pid INT)");
    run(&db, "INSERT INTO rc_c VALUES (1, 1)");

    let s1 = db.create_session("rc_s1", IsolationLevel::ReadCommitted).unwrap();
    let s2 = db.create_session("rc_s2", IsolationLevel::ReadCommitted).unwrap();

    db.begin_transaction_for_session(s1).unwrap();
    db.execute_for_session(
        s1,
        "ALTER TABLE rc_c ADD CONSTRAINT fk_rc_c FOREIGN KEY (pid) REFERENCES rc_p(id)",
    )
    .unwrap();
    db.execute_for_session(s1, "ALTER TABLE rc_p ADD CONSTRAINT uq_rc_p UNIQUE (code)")
        .unwrap();

    let idx_rows = db
        .query_in_session(
            s2,
            "SELECT relname FROM pg_class WHERE relkind = 'i' AND (relname = 'fk_rc_c' OR relname LIKE '%uq_rc_p%' OR relname LIKE '%\x01%')",
            &[],
        )
        .unwrap();
    assert!(
        idx_rows.is_empty(),
        "pg_class leaked uncommitted/private index: {idx_rows:?}"
    );
    let dep_rows = db
        .query_in_session(
            s2,
            "SELECT c.relname FROM pg_depend d JOIN pg_class c ON c.oid = d.objid WHERE c.relname = 'fk_rc_c'",
            &[],
        )
        .unwrap();
    assert!(
        dep_rows.is_empty(),
        "pg_depend leaked uncommitted hidden index: {dep_rows:?}"
    );

    run(&db, "CREATE MATERIALIZED VIEW mv_rc AS SELECT id, code FROM rc_p");
    let mv_rows = db
        .query_in_session(s2, "SELECT id, code FROM mv_rc ORDER BY id", &[])
        .unwrap();
    assert_eq!(mv_rows.len(), 1);
    run(&db, "REFRESH MATERIALIZED VIEW mv_rc");

    db.rollback_transaction_for_session(s1).unwrap();
    let err = db
        .execute_for_session(
            s2,
            "CREATE TABLE rc_bad (id INT PRIMARY KEY, pcode INT REFERENCES rc_p(code))",
        )
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&err), "42830", "{err}");

    db.destroy_session(s1).unwrap();
    db.destroy_session(s2).unwrap();
}

#[test]
fn c2_promote_escrow_ceiling_failure_does_not_leak_exclusive_lock() {
    let mut cfg = Config::default();
    cfg.storage.memory_only = true;
    cfg.session.lock_timeout_ms = 100;
    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    run(&db, "CREATE TABLE esc_leak (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_leak VALUES (1, 100)");

    let s1 = db.create_session("leak_s1", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(s1).unwrap();
    db.execute_params_for_session(
        s1,
        "UPDATE esc_leak SET v = v + $1 WHERE id = $2",
        &[Value::Int4(25), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(s1, "SAVEPOINT sp1").unwrap();

    db.storage.debug_set_write_group_ceiling(Some(1));
    let drop_res = db.execute_for_session(s1, "DROP TABLE esc_leak");
    db.storage.debug_set_write_group_ceiling(None);
    assert!(
        drop_res.is_err(),
        "DROP TABLE must fail when promote exceeds write-group ceiling"
    );

    db.execute_for_session(s1, "ROLLBACK TO SAVEPOINT sp1").unwrap();
    db.rollback_transaction_for_session(s1).unwrap();
    db.destroy_session(s1).unwrap();

    let s2 = db.create_session("leak_s2", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(s2).unwrap();
    db.execute_params_for_session(
        s2,
        "UPDATE esc_leak SET v = v + $1 WHERE id = $2",
        &[Value::Int4(1), Value::Int4(1)],
    )
    .unwrap();
    db.commit_transaction_for_session(s2).unwrap();
    db.destroy_session(s2).unwrap();

    assert_eq!(ids(&db, "SELECT v FROM esc_leak WHERE id = 1"), [101]);
}

#[test]
fn refresh_materialized_view_in_txn_refuses_25001() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE mv_base (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO mv_base VALUES (1, 10), (2, 20)");
    run(&db, "CREATE MATERIALIZED VIEW mv_t AS SELECT id, v FROM mv_base");
    run(&db, "CREATE INDEX mv_t_v_idx ON __mv_mv_t (v)");
    run(&db, "INSERT INTO mv_base VALUES (3, 30)");

    for stmt in [
        "REFRESH MATERIALIZED VIEW mv_t",
        "REFRESH MATERIALIZED VIEW CONCURRENTLY mv_t",
        "ALTER MATERIALIZED VIEW mv_t SET (auto_refresh = true)",
    ] {
        run(&db, "BEGIN");
        let err = db
            .execute(stmt)
            .expect_err(&format!("expected 25001 inside BEGIN for `{stmt}`"));
        assert_eq!(sqlstate_for_error(&err), "25001", "{stmt}: {err}");
        run(&db, "ROLLBACK");
    }

    assert_eq!(ids(&db, "SELECT v FROM mv_t ORDER BY id"), [10, 20]);
    assert_eq!(ids(&db, "SELECT id FROM __mv_mv_t WHERE v = 20"), [2]);
    assert!(db.storage.art_indexes().index_exists("mv_t_v_idx"));
}

#[test]
fn concurrent_refresh_vs_alter_mv_and_base_table_rename_stress() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let mut cfg = Config::default();
    cfg.storage.memory_only = true;
    cfg.session.lock_timeout_ms = 2000;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
    run(&db, "CREATE TABLE base_t (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO base_t VALUES (1, 10), (2, 20), (3, 30)");
    run(
        &db,
        "CREATE MATERIALIZED VIEW mv_stress AS SELECT id, v FROM base_t WITH (auto_refresh = false)",
    );

    // M3 guard: renaming an internal MV backing table must be refused.
    assert!(
        db.execute("ALTER TABLE __mv_mv_stress RENAME TO evil_mv").is_err(),
        "must refuse renaming __mv_* backing table"
    );

    let stop = Arc::new(AtomicBool::new(false));
    let db1 = Arc::clone(&db);
    let stop1 = Arc::clone(&stop);
    let t_refresh = std::thread::spawn(move || {
        for i in 0usize..24 {
            let sql = if i.is_multiple_of(2) {
                "REFRESH MATERIALIZED VIEW mv_stress"
            } else {
                "REFRESH MATERIALIZED VIEW CONCURRENTLY mv_stress"
            };
            // Concurrent base-table rename may legitimately fail with table-not-found or lock timeout;
            // it must never panic or corrupt MV metadata/indexes.
            let _ = db1.execute(sql);
        }
        stop1.store(true, Ordering::Release);
    });

    let db2 = Arc::clone(&db);
    let stop2 = Arc::clone(&stop);
    let t_alter = std::thread::spawn(move || {
        let mut i = 0usize;
        while !stop2.load(Ordering::Acquire) && i < 20 {
            let auto = i.is_multiple_of(2);
            db2.execute(&format!(
                "ALTER MATERIALIZED VIEW mv_stress SET (auto_refresh = {auto})"
            ))
            .unwrap();
            let meta = db2.storage.mv_catalog().get_view("mv_stress").unwrap();
            let expected_strategy = if auto { "auto" } else { "manual" };
            assert_eq!(meta.refresh_strategy, expected_strategy);
            i += 1;
        }
    });

    let db3 = Arc::clone(&db);
    let stop3 = Arc::clone(&stop);
    let t_rename = std::thread::spawn(move || {
        let mut i = 0usize;
        while !stop3.load(Ordering::Acquire) && i < 12 {
            let _ = db3.execute("ALTER TABLE base_t RENAME TO base_t2");
            let _ = db3.execute("ALTER TABLE base_t2 RENAME TO base_t");
            i += 1;
        }
    });

    let db4 = Arc::clone(&db);
    let stop4 = Arc::clone(&stop);
    let t_read = std::thread::spawn(move || {
        while !stop4.load(Ordering::Acquire) {
            let rows = db4.query("SELECT id FROM mv_stress ORDER BY id", &[]).unwrap();
            assert_eq!(rows.len(), 3, "concurrent reader must never see empty/partial MV");
        }
    });

    t_refresh.join().unwrap();
    t_alter.join().unwrap();
    t_rename.join().unwrap();
    t_read.join().unwrap();

    // Ensure base_t is back if rename stopped mid-pair and final refresh succeeds cleanly.
    if !db.storage.catalog().table_exists("base_t").unwrap() && db.storage.catalog().table_exists("base_t2").unwrap() {
        run(&db, "ALTER TABLE base_t2 RENAME TO base_t");
    }
    run(&db, "REFRESH MATERIALIZED VIEW mv_stress");
    assert_eq!(ids(&db, "SELECT id FROM mv_stress ORDER BY id"), [1, 2, 3]);
    assert!(
        db.storage.art_indexes().list_table_indexes("__mv_mv_stress").is_empty(),
        "projection MV without PK/secondary index must not accumulate orphan ART indexes"
    );
}

#[test]
fn statement_view_after_escrow_update_observes_pre_statement_escrow_delta() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE esc_sv (id INT PRIMARY KEY, v INT, snap_v INT)");
    run(&db, "INSERT INTO esc_sv VALUES (1, 100, 0), (2, 200, 0)");

    let sid = db.create_session("sv1", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_sv SET v = v - $1 WHERE id = $2",
        &[Value::Int4(10), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(
        sid,
        "UPDATE esc_sv SET v = v + 50, snap_v = (SELECT COALESCE(SUM(v), 0) FROM esc_sv WHERE v < 150)",
    )
    .unwrap();
    assert_eq!(session_ids(&db, sid, "SELECT v FROM esc_sv ORDER BY id"), [140, 250]);
    assert_eq!(session_ids(&db, sid, "SELECT snap_v FROM esc_sv ORDER BY id"), [90, 90]);
    db.commit_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    assert_eq!(ids(&db, "SELECT snap_v FROM esc_sv ORDER BY id"), [90, 90]);
    assert_eq!(ids(&db, "SELECT v FROM esc_sv ORDER BY id"), [140, 250]);
}

#[test]
fn statement_view_after_escrow_update_with_indexed_pk_subquery() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE esc_sv_pk (id INT PRIMARY KEY, v INT, snap_v INT)");
    run(&db, "INSERT INTO esc_sv_pk VALUES (1, 100, 0), (2, 200, 0)");

    let sid = db.create_session("sv_pk", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_sv_pk SET v = v - $1 WHERE id = $2",
        &[Value::Int4(15), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(
        sid,
        "UPDATE esc_sv_pk SET v = v + 100, snap_v = (SELECT v FROM esc_sv_pk WHERE id = 1)",
    )
    .unwrap();
    assert_eq!(
        session_ids(&db, sid, "SELECT snap_v FROM esc_sv_pk ORDER BY id"),
        [85, 85]
    );
    assert_eq!(session_ids(&db, sid, "SELECT v FROM esc_sv_pk ORDER BY id"), [185, 300]);
    db.commit_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    assert_eq!(ids(&db, "SELECT snap_v FROM esc_sv_pk ORDER BY id"), [85, 85]);
}

#[test]
fn statement_view_after_escrow_update_with_savepoint_and_rollback_to() {
    let mut cfg = Config::default();
    cfg.storage.memory_only = true;
    cfg.session.lock_timeout_ms = 100;
    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    run(&db, "CREATE TABLE esc_sp (id INT PRIMARY KEY, v INT, snap_v INT)");
    run(&db, "INSERT INTO esc_sp VALUES (1, 100, 0), (2, 200, 0)");

    let s1 = db.create_session("sv_sp1", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(s1).unwrap();
    db.execute_params_for_session(
        s1,
        "UPDATE esc_sp SET v = v - $1 WHERE id = $2",
        &[Value::Int4(10), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(s1, "SAVEPOINT sp1").unwrap();
    db.execute_params_for_session(
        s1,
        "UPDATE esc_sp SET v = v - $1 WHERE id = $2",
        &[Value::Int4(20), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(
        s1,
        "UPDATE esc_sp SET v = v + 100, snap_v = (SELECT v FROM esc_sp WHERE id = 1)",
    )
    .unwrap();
    assert_eq!(session_ids(&db, s1, "SELECT snap_v FROM esc_sp ORDER BY id"), [70, 70]);
    assert_eq!(session_ids(&db, s1, "SELECT v FROM esc_sp ORDER BY id"), [170, 300]);

    db.execute_for_session(s1, "ROLLBACK TO SAVEPOINT sp1").unwrap();
    assert_eq!(session_ids(&db, s1, "SELECT v FROM esc_sp ORDER BY id"), [90, 200]);
    assert_eq!(session_ids(&db, s1, "SELECT snap_v FROM esc_sp ORDER BY id"), [0, 0]);
    db.commit_transaction_for_session(s1).unwrap();
    db.destroy_session(s1).unwrap();

    let s2 = db.create_session("sv_sp2", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(s2).unwrap();
    db.execute_params_for_session(
        s2,
        "UPDATE esc_sp SET v = v + $1 WHERE id = $2",
        &[Value::Int4(1), Value::Int4(1)],
    )
    .unwrap();
    db.commit_transaction_for_session(s2).unwrap();
    db.destroy_session(s2).unwrap();

    assert_eq!(ids(&db, "SELECT v FROM esc_sp ORDER BY id"), [91, 200]);
}

#[test]
fn statement_view_delete_after_escrow_update_observes_pre_statement_escrow_delta() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE esc_del (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_del VALUES (1, 100), (2, 120), (3, 200)");

    let sid = db.create_session("sv_del", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_del SET v = v - $1 WHERE id = $2",
        &[Value::Int4(30), Value::Int4(1)],
    )
    .unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_del SET v = v + $1 WHERE id = $2",
        &[Value::Int4(50), Value::Int4(2)],
    )
    .unwrap();
    // Pre-statement: (1, 70), (2, 170), (3, 200). MIN(v) = 70 -> only row 1 (< 170) is deleted.
    db.execute_for_session(sid, "DELETE FROM esc_del WHERE v < (SELECT MIN(v) + 100 FROM esc_del)")
        .unwrap();
    assert_eq!(session_ids(&db, sid, "SELECT id FROM esc_del ORDER BY id"), [2, 3]);
    db.commit_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    assert_eq!(ids(&db, "SELECT id FROM esc_del ORDER BY id"), [2, 3]);
    assert_eq!(ids(&db, "SELECT v FROM esc_del ORDER BY id"), [170, 200]);
}

#[test]
fn statement_view_before_trigger_escrow_update_does_not_leak_into_statement_view() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE esc_main (id INT PRIMARY KEY, snap_v INT)");
    run(&db, "INSERT INTO esc_main VALUES (1, 0), (2, 0)");
    run(&db, "CREATE TABLE esc_other (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_other VALUES (1, 100), (2, 200)");
    run(&db, "CREATE TABLE esc_after (id INT PRIMARY KEY, seen_v INT)");
    run(
        &db,
        "CREATE FUNCTION trg_bef_esc() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         BEGIN UPDATE esc_other SET v = v - 5 WHERE id = 2; RETURN NEW; END; $$",
    );
    run(
        &db,
        "CREATE FUNCTION trg_aft_esc() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         DECLARE cur_v INT; \
         BEGIN SELECT v INTO cur_v FROM esc_other WHERE id = 2; \
         INSERT INTO esc_after VALUES (NEW.id, cur_v); RETURN NULL; END; $$",
    );
    run(
        &db,
        "CREATE TRIGGER tr_m_bef BEFORE UPDATE ON esc_main FOR EACH ROW EXECUTE FUNCTION trg_bef_esc()",
    );
    run(
        &db,
        "CREATE TRIGGER tr_m_aft AFTER UPDATE ON esc_main FOR EACH ROW EXECUTE FUNCTION trg_aft_esc()",
    );

    let sid = db.create_session("sv_trg", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_other SET v = v - $1 WHERE id = $2",
        &[Value::Int4(10), Value::Int4(1)],
    )
    .unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_other SET v = v - $1 WHERE id = $2",
        &[Value::Int4(20), Value::Int4(2)],
    )
    .unwrap();
    // Pre-statement SUM(v) in esc_other is 90 + 180 = 270; BEFORE trigger decrements id=2 by 5 per row
    // and must NOT leak into the outer StatementView's subquery.
    db.execute_for_session(sid, "UPDATE esc_main SET snap_v = (SELECT SUM(v) FROM esc_other)")
        .unwrap();
    assert_eq!(
        session_ids(&db, sid, "SELECT snap_v FROM esc_main ORDER BY id"),
        [270, 270]
    );
    assert_eq!(session_ids(&db, sid, "SELECT v FROM esc_other ORDER BY id"), [90, 170]);
    assert_eq!(
        session_ids(&db, sid, "SELECT seen_v FROM esc_after ORDER BY id"),
        [170, 170]
    );
    db.commit_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    assert_eq!(ids(&db, "SELECT snap_v FROM esc_main ORDER BY id"), [270, 270]);
    assert_eq!(ids(&db, "SELECT v FROM esc_other ORDER BY id"), [90, 170]);
}

#[test]
fn statement_view_merge_into_and_insert_select_after_escrow_update() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE esc_ins (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_ins VALUES (1, 100), (2, 200)");
    run(&db, "CREATE TABLE esc_m (id INT PRIMARY KEY, v INT, snap_v INT)");
    run(&db, "INSERT INTO esc_m VALUES (1, 100, 0), (2, 200, 0)");

    let sid = db.create_session("sv_mi", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_ins SET v = v - $1 WHERE id = $2",
        &[Value::Int4(10), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(
        sid,
        "INSERT INTO esc_ins SELECT id + 10, (SELECT SUM(v) FROM esc_ins) FROM esc_ins",
    )
    .unwrap();
    assert_eq!(
        session_ids(&db, sid, "SELECT v FROM esc_ins WHERE id > 10 ORDER BY id"),
        [290, 290]
    );

    db.execute_params_for_session(
        sid,
        "UPDATE esc_m SET v = v - $1 WHERE id = $2",
        &[Value::Int4(15), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(
        sid,
        "MERGE INTO esc_m USING (SELECT id, (SELECT SUM(v) FROM esc_m) AS total_v FROM esc_m) AS src \
         ON esc_m.id = src.id \
         WHEN MATCHED THEN UPDATE SET snap_v = src.total_v, v = esc_m.v + 50",
    )
    .unwrap();
    assert_eq!(
        session_ids(&db, sid, "SELECT snap_v FROM esc_m ORDER BY id"),
        [285, 285]
    );
    assert_eq!(session_ids(&db, sid, "SELECT v FROM esc_m ORDER BY id"), [135, 250]);
    db.commit_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();
}

#[test]
fn statement_view_update_where_exists_with_before_trigger_mutation() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE esc_outer (id INT PRIMARY KEY, hit INT)");
    run(&db, "CREATE TABLE esc_inner (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_outer VALUES (1, 0), (2, 0)");
    run(&db, "INSERT INTO esc_inner VALUES (1, 100), (2, 100)");
    run(
        &db,
        "CREATE FUNCTION esc_upd_trg_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         BEGIN UPDATE esc_inner SET v = v - 50 WHERE id = 2; RETURN NEW; END; $$",
    );
    run(
        &db,
        "CREATE TRIGGER tr_esc_upd BEFORE UPDATE ON esc_outer FOR EACH ROW EXECUTE FUNCTION esc_upd_trg_fn()",
    );

    run(
        &db,
        "UPDATE esc_outer SET hit = 1 WHERE EXISTS (SELECT 1 FROM esc_inner WHERE esc_inner.id = esc_outer.id AND esc_inner.v = 100)",
    );
    assert_eq!(
        ids(&db, "SELECT hit FROM esc_outer ORDER BY id"),
        [1, 1],
        "EXISTS in UPDATE WHERE must observe pre-statement StatementView"
    );
    assert_eq!(ids(&db, "SELECT v FROM esc_inner ORDER BY id"), [0, 100]);
}

#[test]
fn statement_view_delete_where_in_subquery_with_before_trigger_mutation() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE del_outer (id INT PRIMARY KEY)");
    run(&db, "CREATE TABLE del_inner (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO del_outer VALUES (1), (2)");
    run(&db, "INSERT INTO del_inner VALUES (1, 100), (2, 100)");
    run(
        &db,
        "CREATE FUNCTION del_trg_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         BEGIN UPDATE del_inner SET v = 0 WHERE id = 2; RETURN OLD; END; $$",
    );
    run(
        &db,
        "CREATE TRIGGER tr_del_in BEFORE DELETE ON del_outer FOR EACH ROW EXECUTE FUNCTION del_trg_fn()",
    );

    run(
        &db,
        "DELETE FROM del_outer WHERE del_outer.id IN (SELECT del_inner.id FROM del_inner WHERE del_inner.id = del_outer.id AND del_inner.v = 100)",
    );
    assert_eq!(
        ids(&db, "SELECT id FROM del_outer ORDER BY id"),
        Vec::<i64>::new(),
        "IN (SELECT ...) in DELETE WHERE must observe pre-statement StatementView"
    );
    assert_eq!(ids(&db, "SELECT v FROM del_inner ORDER BY id"), [0, 100]);
}

#[test]
fn tuple_and_join_union_correlated_subqueries_bind_outer_refs() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let ordered_hits = |sql: &str| -> Vec<i64> {
        db.query(sql, &[])
            .unwrap()
            .into_iter()
            .map(|r| int(&r.values[0]))
            .collect()
    };
    run(&db, "CREATE TABLE o_tup (id INT PRIMARY KEY, x INT, y INT, hit INT)");
    run(&db, "CREATE TABLE i_tup (id INT PRIMARY KEY, a INT, b INT, v INT)");
    run(&db, "CREATE TABLE j_aux (id INT PRIMARY KEY, k INT)");
    run(&db, "INSERT INTO o_tup VALUES (1, 10, 20, 0), (2, 30, 40, 0)");
    run(&db, "INSERT INTO i_tup VALUES (1, 10, 20, 5), (2, 99, 99, 9)");
    run(&db, "INSERT INTO j_aux VALUES (1, 10), (2, 99)");

    // Tuple outer ref inside SELECT EXISTS
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM o_tup WHERE EXISTS (SELECT 1 FROM i_tup WHERE (i_tup.a, i_tup.b) = (o_tup.x, o_tup.y)) ORDER BY id"
        ),
        [1]
    );
    // ScalarSubquery inside Tuple in SELECT and UPDATE
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM o_tup WHERE (o_tup.x, (SELECT max(v) FROM i_tup WHERE i_tup.id = o_tup.id)) = (10, 5) ORDER BY id"
        ),
        [1]
    );
    run(
        &db,
        "UPDATE o_tup SET hit = 1 WHERE (o_tup.x, (SELECT max(v) FROM i_tup WHERE i_tup.id = o_tup.id)) = (10, 5)",
    );
    assert_eq!(ordered_hits("SELECT hit FROM o_tup ORDER BY id"), [1, 0]);

    // Aliased self-ref inside Tuple and Join / Union in DML
    run(&db, "UPDATE o_tup SET hit = 0");
    run(
        &db,
        "UPDATE o_tup SET hit = 2 WHERE EXISTS (SELECT 1 FROM o_tup AS a WHERE (a.x, a.id) = (o_tup.x, o_tup.id) AND a.id = 1)",
    );
    assert_eq!(ordered_hits("SELECT hit FROM o_tup ORDER BY id"), [2, 0]);

    run(&db, "UPDATE o_tup SET hit = 0");
    run(
        &db,
        "UPDATE o_tup SET hit = 3 WHERE EXISTS (SELECT 1 FROM o_tup AS a JOIN j_aux ON a.id = j_aux.id AND j_aux.k = o_tup.x)",
    );
    assert_eq!(ordered_hits("SELECT hit FROM o_tup ORDER BY id"), [3, 0]);

    run(&db, "UPDATE o_tup SET hit = 0");
    run(
        &db,
        "UPDATE o_tup SET hit = 4 WHERE EXISTS (SELECT a.id FROM o_tup AS a WHERE a.x = o_tup.x AND a.id = 1 UNION ALL SELECT j.id FROM j_aux j WHERE j.k = o_tup.x AND j.id = 999)",
    );
    assert_eq!(ordered_hits("SELECT hit FROM o_tup ORDER BY id"), [4, 0]);
}

#[test]
fn select_join_union_with_sort_and_dml_with_derived_scoping() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE o_tup (id INT PRIMARY KEY, x INT, y INT, hit INT)");
    run(&db, "CREATE TABLE i_tup (id INT PRIMARY KEY, a INT, b INT, v INT)");
    run(&db, "CREATE TABLE j_aux (id INT PRIMARY KEY, k INT)");
    run(&db, "INSERT INTO o_tup VALUES (1, 10, 20, 0), (2, 30, 40, 0)");
    run(&db, "INSERT INTO i_tup VALUES (1, 10, 20, 5), (2, 99, 99, 9)");
    run(&db, "INSERT INTO j_aux VALUES (1, 10), (2, 99)");

    // 1. SELECT correlated JOIN, UNION, INTERSECT, EXCEPT, WITH, ScalarSubquery, IN (UNION), aliased self-ref, Sort::exprs.
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM o_tup WHERE EXISTS (SELECT 1 FROM i_tup JOIN j_aux ON i_tup.id = j_aux.id AND j_aux.k = o_tup.x)"
        ),
        [1]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM o_tup WHERE NOT EXISTS (SELECT 1 FROM i_tup JOIN j_aux ON i_tup.id = j_aux.id AND j_aux.k = o_tup.x)"
        ),
        [2]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM o_tup WHERE EXISTS (SELECT 1 FROM i_tup WHERE i_tup.a = o_tup.x UNION SELECT 1 FROM j_aux WHERE j_aux.k = o_tup.x)"
        ),
        [1]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM o_tup WHERE EXISTS (SELECT 1 FROM i_tup WHERE i_tup.a = o_tup.x INTERSECT SELECT 1 FROM j_aux WHERE j_aux.k = o_tup.x)"
        ),
        [1]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM o_tup WHERE EXISTS (SELECT 1 FROM i_tup WHERE i_tup.a = o_tup.x EXCEPT SELECT 1 FROM j_aux WHERE j_aux.k = -1)"
        ),
        [1]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM o_tup WHERE EXISTS (WITH c AS (SELECT i.id FROM i_tup i WHERE i.a = o_tup.x) SELECT 1 FROM c)"
        ),
        [1]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM o_tup WHERE id IN (SELECT i.id FROM i_tup i WHERE i.a = o_tup.x UNION SELECT j.id FROM j_aux j WHERE j.k = o_tup.x)"
        ),
        [1]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM o_tup WHERE EXISTS (SELECT 1 FROM o_tup AS a JOIN j_aux ON a.id = j_aux.id AND j_aux.k = o_tup.x)"
        ),
        [1]
    );
    let scalar_rows = db
        .query(
            "SELECT id, (SELECT max(j.id) FROM i_tup i JOIN j_aux j ON i.id = j.id AND j.k = o_tup.x) FROM o_tup ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(int(&scalar_rows[0].values[1]), 1);
    assert_eq!(scalar_rows[1].values[1], Value::Null);

    // Sort::exprs outer ref + Aggregate/Window subquery materialization.
    let sort_rows = db
        .query(
            "SELECT id, (SELECT i.v FROM i_tup i ORDER BY ABS(i.v - o_tup.x) LIMIT 1) FROM o_tup ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(int(&sort_rows[0].values[1]), 9);
    assert_eq!(int(&sort_rows[1].values[1]), 9);
    let agg_win = db
        .query(
            "SELECT SUM((SELECT 2)), ROW_NUMBER() OVER (PARTITION BY (SELECT 1) ORDER BY id) FROM o_tup",
            &[],
        )
        .unwrap();
    assert_eq!(int(&agg_win[0].values[0]), 4);

    // Shadowing controls (inner o_tup must NOT bind to outer o_tup).
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM o_tup WHERE EXISTS (SELECT 1 FROM o_tup JOIN j_aux ON o_tup.id = j_aux.id WHERE o_tup.x = 10)"
        ),
        [1, 2]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM o_tup WHERE EXISTS ((SELECT 1 FROM o_tup WHERE o_tup.x = 10) UNION (SELECT 1 FROM j_aux WHERE j_aux.k = o_tup.x))"
        ),
        [1, 2]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM o_tup WHERE EXISTS (SELECT 1 FROM (SELECT id FROM o_tup WHERE o_tup.x = 10) AS d WHERE d.id = o_tup.id)"
        ),
        [1]
    );

    // 2. DML WITH & derived-table scoping.
    run(&db, "UPDATE o_tup SET hit = 0");
    run(
        &db,
        "UPDATE o_tup SET hit = 1 WHERE EXISTS (WITH cte AS (SELECT a.id FROM o_tup AS a WHERE a.id = 1 AND a.x = o_tup.x) SELECT 1 FROM o_tup JOIN cte ON cte.id = o_tup.id)",
    );
    assert_eq!(ids(&db, "SELECT id FROM o_tup WHERE hit = 1"), [1]);

    run(&db, "UPDATE o_tup SET hit = 0");
    run(
        &db,
        "UPDATE o_tup SET hit = 1 WHERE EXISTS (WITH o_tup AS (SELECT id FROM i_tup WHERE a = o_tup.x) SELECT 1 FROM o_tup)",
    );
    assert_eq!(ids(&db, "SELECT id FROM o_tup WHERE hit = 1"), [1]);

    run(&db, "UPDATE o_tup SET hit = 0");
    run(
        &db,
        "UPDATE o_tup SET hit = 1 WHERE EXISTS (WITH RECURSIVE o_tup AS (SELECT id FROM i_tup WHERE a = o_tup.x UNION ALL SELECT id + 1 FROM o_tup WHERE id < 2) SELECT 1 FROM o_tup)",
    );
    assert_eq!(ids(&db, "SELECT id FROM o_tup WHERE hit = 1"), [1]);

    run(&db, "UPDATE o_tup SET hit = 0");
    run(
        &db,
        "UPDATE o_tup SET hit = 1 WHERE EXISTS (SELECT 1 FROM (SELECT id FROM o_tup WHERE o_tup.x = 10) AS d WHERE d.id = o_tup.id)",
    );
    assert_eq!(ids(&db, "SELECT id FROM o_tup WHERE hit = 1"), [1]);
}

#[test]
fn partitioned_dml_subqueries_preserve_source_alias_and_cross_partition_fixes() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE p_src (id INT PRIMARY KEY, k INT, v INT, hit INT) PARTITION BY RANGE (id)",
        "CREATE TABLE p_src_p1 PARTITION OF p_src FOR VALUES FROM (0) TO (100)",
        "CREATE TABLE p_src_p2 PARTITION OF p_src FOR VALUES FROM (100) TO (200)",
        "CREATE TABLE p_aux (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id)",
        "CREATE TABLE p_aux_p1 PARTITION OF p_aux FOR VALUES FROM (0) TO (100)",
        "CREATE TABLE p_aux_p2 PARTITION OF p_aux FOR VALUES FROM (100) TO (200)",
        "CREATE TABLE np_aux (id INT PRIMARY KEY, v INT)",
        "INSERT INTO p_src VALUES (1, 10, 5, 0), (105, 110, 6, 0)",
        "INSERT INTO p_aux VALUES (1, 100), (105, 200)",
        "INSERT INTO np_aux VALUES (1, 100), (105, 200)",
    ] {
        run(&db, sql);
    }

    // Subquery reading partitioned p_aux and derived table AS d inside partitioned UPDATE.
    run(
        &db,
        "UPDATE p_src SET hit = 1 WHERE EXISTS (SELECT 1 FROM p_aux WHERE p_aux.id = p_src.id AND p_aux.v = 100)",
    );
    assert_eq!(ids(&db, "SELECT id FROM p_src WHERE hit = 1"), [1]);

    run(
        &db,
        "UPDATE p_src SET hit = 9 WHERE EXISTS (SELECT 1 FROM (SELECT id, v FROM np_aux) AS d WHERE d.id = p_src.id AND d.v = 200)",
    );
    assert_eq!(ids(&db, "SELECT id FROM p_src WHERE hit = 9"), [105]);

    // Derived table aliased to target table name p_src must shadow inside d without corrupting outer.
    run(
        &db,
        "UPDATE p_src SET hit = 7 WHERE EXISTS (SELECT 1 FROM (SELECT id FROM np_aux WHERE v = 100) AS p_src WHERE p_src.id = 1)",
    );
    assert_eq!(ids(&db, "SELECT id FROM p_src WHERE hit = 7"), [1, 105]);
}
