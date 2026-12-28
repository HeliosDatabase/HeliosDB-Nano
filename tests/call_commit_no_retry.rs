#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use axum::http::StatusCode;
use heliosdb_nano::api::models::ApiError;
use heliosdb_nano::protocol::postgres::handler::sqlstate_for_error;
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{Config, EmbeddedDatabase, Error, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;
use tokio_postgres::NoTls;

fn int_val(value: &Value) -> i64 {
    match value {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        other => panic!("expected integer, got {other:?}"),
    }
}

fn setup_db() -> Arc<EmbeddedDatabase> {
    let mut cfg = Config::default();
    cfg.storage.memory_only = true;
    cfg.locks.statement_retry_max = 3;
    cfg.locks.statement_retry_backoff_ms = 5;
    cfg.locks.statement_retry_backoff_max_ms = 20;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).expect("db"));
    db.execute("CREATE TABLE log (note TEXT)").unwrap();
    db.execute("CREATE TABLE ev (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO ev VALUES (1, 1)").unwrap();
    db.execute(
        "CREATE PROCEDURE steps() LANGUAGE plpgsql AS $$ \
         BEGIN \
           INSERT INTO log VALUES ('one'); \
           COMMIT; \
           INSERT INTO ev VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = 2; \
         END $$",
    )
    .unwrap();
    db
}

fn run_with_concurrent_delete<T>(db: &Arc<EmbeddedDatabase>, op: impl FnOnce() -> heliosdb_nano::Result<T>) -> Error {
    let holder = db
        .create_session("delete_holder", IsolationLevel::ReadCommitted)
        .unwrap();
    db.execute_for_session(holder, "BEGIN").unwrap();
    db.execute_for_session(holder, "DELETE FROM ev WHERE id = 1").unwrap();
    let db_commit = Arc::clone(db);
    let committer = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(60));
        db_commit.execute_for_session(holder, "COMMIT").unwrap();
        let _ = db_commit.destroy_session(holder);
    });
    let res = op();
    let _ = committer.join();
    res.err().expect("expected 40001 serialization failure after COMMIT")
}

#[test]
fn committed_procedure_does_not_retry_across_embedded_surfaces() {
    for mode in ["execute", "execute_params", "session_text", "session_params", "do_block"] {
        let db = setup_db();
        let sid = db
            .create_session("call_retry_test", IsolationLevel::ReadCommitted)
            .unwrap();
        let err = run_with_concurrent_delete(&db, || match mode {
            "execute" => db.execute("CALL steps()"),
            "execute_params" => db.execute_params("CALL steps()", &[]),
            "session_text" => db.execute_for_session(sid, "CALL steps()"),
            "session_params" => db.execute_params_for_session(sid, "CALL steps()", &[]),
            "do_block" => db.execute(
                "DO $$ BEGIN \
                   INSERT INTO log VALUES ('one'); \
                   COMMIT; \
                   INSERT INTO ev VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = 2; \
                 END $$",
            ),
            _ => unreachable!(),
        });
        assert_eq!(sqlstate_for_error(&err), "40001", "{mode}: {err}");
        match &err {
            Error::Raised { sqlstate, hint, .. } => {
                assert_eq!(sqlstate, "40001", "{mode}: {err}");
                assert!(hint.is_none(), "{mode}: retry hint must be suppressed: {hint:?}");
            }
            other => panic!("{mode}: expected non-retriable Error::Raised(40001), got {other:?}"),
        }
        let rows = db.query("SELECT count(*) FROM log", &[]).unwrap();
        assert_eq!(
            int_val(&rows[0].values[0]),
            1,
            "{mode}: committed batch inside procedure must execute exactly once"
        );
        let api_err = ApiError::from(err);
        assert_eq!(api_err.status, StatusCode::CONFLICT, "{mode}");
        assert_eq!(api_err.code.as_deref(), Some("40001"), "{mode}");
        assert_eq!(api_err.retryable, Some(false), "{mode}");
    }
}

#[tokio::test]
async fn committed_procedure_does_not_retry_over_pg_wire() {
    for extended in [false, true] {
        let db = setup_db();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let server = PgServer::new(PgServerConfig::with_address(addr), Arc::clone(&db)).unwrap();
        let server_handle = tokio::spawn(async move {
            let _ = server.serve().await;
        });
        tokio::time::sleep(Duration::from_millis(120)).await;

        let conn_str = format!("host=127.0.0.1 port={} user=postgres dbname=postgres", addr.port());
        let (client, connection) = timeout(Duration::from_secs(5), tokio_postgres::connect(&conn_str, NoTls))
            .await
            .unwrap()
            .unwrap();
        tokio::spawn(async move {
            let _ = connection.await;
        });

        let holder = db
            .create_session("wire_delete_holder", IsolationLevel::ReadCommitted)
            .unwrap();
        db.execute_for_session(holder, "BEGIN").unwrap();
        db.execute_for_session(holder, "DELETE FROM ev WHERE id = 1").unwrap();
        let db_commit = Arc::clone(&db);
        let committer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(60));
            db_commit.execute_for_session(holder, "COMMIT").unwrap();
            let _ = db_commit.destroy_session(holder);
        });

        let wire_err = if extended {
            timeout(Duration::from_secs(5), client.execute("CALL steps()", &[]))
                .await
                .unwrap()
                .unwrap_err()
        } else {
            timeout(Duration::from_secs(5), client.simple_query("CALL steps()"))
                .await
                .unwrap()
                .unwrap_err()
        };
        let _ = committer.join();
        server_handle.abort();

        let db_err = wire_err.as_db_error().expect("expected PG DB error");
        assert_eq!(db_err.code().code(), "40001", "extended={extended}: {db_err}");
        assert!(
            db_err.hint().is_none(),
            "extended={extended}: retry hint must be suppressed: {:?}",
            db_err.hint()
        );
        let rows = db.query("SELECT count(*) FROM log", &[]).unwrap();
        assert_eq!(
            int_val(&rows[0].values[0]),
            1,
            "extended={extended}: committed batch inside procedure must execute exactly once"
        );
    }
}
