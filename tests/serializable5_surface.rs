//! Wire, configuration, policy, retry, and branch surface tests for `SERIALIZABLE` isolation.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use heliosdb_nano::api::models::error::ApiError;
use heliosdb_nano::config::{Config, SerializablePolicy, TransactionIsolation};
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::repl::runner::{run_batch, BatchOptions, EXIT_STATEMENT};
use heliosdb_nano::repl::OutputFormat;
use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Error, Value};
use tokio::time::timeout;
use tokio_postgres::error::SqlState;
use tokio_postgres::NoTls;

#[test]
fn config_keys_wire_into_runtime_behavior() {
    let toml_text = r#"
[storage]
memory_only = true
serializable_policy = "enforce"
transaction_isolation = "serializable"
serializable_read_set_limit = 8192
serializable_write_log_limit = 65536
serializable_autocommit_retries = 4
"#;
    let cfg: Config = toml::from_str(toml_text).unwrap();
    assert_eq!(cfg.storage.serializable_policy, SerializablePolicy::Enforce);
    assert_eq!(cfg.storage.transaction_isolation, TransactionIsolation::Serializable);
    assert_eq!(cfg.storage.serializable_read_set_limit, 8192);
    assert_eq!(cfg.storage.serializable_write_log_limit, 65536);
    assert_eq!(cfg.storage.serializable_autocommit_retries, 4);

    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    let s = db.create_wire_session("u").unwrap();
    let rows = db
        .query_with_columns_for_session(s, "SHOW default_transaction_isolation")
        .unwrap()
        .0;
    assert_eq!(rows[0].values[0], Value::String("serializable".to_string()));
    db.destroy_session(s).unwrap();
}

#[test]
fn begin_isolation_clause_is_not_sticky_and_set_transaction_checks_first_query() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO t VALUES (1, 10)").unwrap();

    let s = db.create_wire_session("u").unwrap();
    let show = |db: &EmbeddedDatabase, s| -> String {
        let rows = db
            .query_with_columns_for_session(s, "SHOW transaction_isolation")
            .unwrap()
            .0;
        match &rows[0].values[0] {
            Value::String(v) => v.clone(),
            other => panic!("expected string, got {other:?}"),
        }
    };

    assert_eq!(show(&db, s), "read committed");

    // Non-sticky BEGIN ISOLATION LEVEL SERIALIZABLE
    db.execute_for_session(s, "BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
    assert_eq!(show(&db, s), "serializable");
    db.execute_for_session(s, "COMMIT").unwrap();
    assert_eq!(
        show(&db, s),
        "read committed",
        "BEGIN ISOLATION LEVEL must not mutate session default"
    );

    // SET TRANSACTION before first query succeeds; after first query fails with 25001 marker.
    db.execute_for_session(s, "BEGIN").unwrap();
    assert_eq!(show(&db, s), "read committed");
    db.execute_for_session(s, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .unwrap();
    assert_eq!(show(&db, s), "serializable");
    let _ = db.query_with_columns_for_session(s, "SELECT * FROM t").unwrap();
    let err = db
        .execute_for_session(s, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .unwrap_err();
    assert!(
        err.to_string().contains("before any query"),
        "expected 25001 refusal after first query, got: {err}"
    );
    db.execute_for_session(s, "ROLLBACK").unwrap();

    // READ ONLY refuses writes with 25006 marker and skips serializable read tracking (H3).
    db.execute_for_session(s, "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE")
        .unwrap();
    let ro_err = db.execute_for_session(s, "INSERT INTO t VALUES (2, 20)").unwrap_err();
    assert!(
        ro_err.to_string().contains("read-only transaction"),
        "expected 25006 read-only refusal, got: {ro_err}"
    );
    db.execute_for_session(s, "ROLLBACK").unwrap();

    db.destroy_session(s).unwrap();
}

#[test]
fn time_travel_disabled_refuses_serializable_under_enforce() {
    let mut cfg = Config::in_memory();
    cfg.storage.time_travel_enabled = false;
    cfg.storage.serializable_policy = SerializablePolicy::Enforce;
    let db = EmbeddedDatabase::with_config(cfg).unwrap();

    let s = db.create_session("u", IsolationLevel::Serializable).unwrap();
    let err = db.begin_transaction_for_session(s).unwrap_err();
    assert!(
        err.to_string().contains("storage.time_travel_enabled"),
        "expected time_travel_enabled refusal, got: {err}"
    );
    db.destroy_session(s).unwrap();
}

#[test]
fn rest_and_repl_surfaces_report_serialization_failure_as_retryable() {
    let err = Error::SerializationFailure {
        kind: heliosdb_nano::SerializationKind::ReadWriteDependency,
        reason: "rw_predicate",
        table: Some("doctors".to_string()),
        key: Some("row 2".to_string()),
    };
    assert!(err.is_retryable());
    assert!(err.is_serialization_failure());

    let api_err = ApiError::from(err);
    assert_eq!(api_err.status, axum::http::StatusCode::CONFLICT);
    assert_eq!(api_err.retryable, Some(true));
    assert!(api_err
        .details
        .as_deref()
        .unwrap()
        .contains("Reason code: rw_predicate"));

    // Shell batch runner prints `retryable: yes` on 40001
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO items VALUES (1, 10)").unwrap();

    // Hold global transaction while another session commits first to provoke 40001 at COMMIT
    db.begin_with(IsolationLevel::Serializable).unwrap();
    let _ = db.query("SELECT COUNT(*) FROM items", &[]).unwrap();
    let other = db.create_session("other", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(other).unwrap();
    db.execute_for_session(other, "INSERT INTO items VALUES (2, 20)")
        .unwrap();
    db.commit_transaction_for_session(other).unwrap();
    db.destroy_session(other).unwrap();

    // Write to another row in the global txn and commit via run_batch -> 40001!
    db.execute("INSERT INTO items VALUES (3, 30)").unwrap();
    let opts = BatchOptions {
        commands: vec!["COMMIT".to_string()],
        format: OutputFormat::Table,
        ..Default::default()
    };
    let mut stdin = std::io::empty();
    let mut out = Vec::new();
    let mut err_buf = Vec::new();
    let code = run_batch(&*db, &opts, &mut stdin, &mut out, &mut err_buf);
    assert_eq!(code, EXIT_STATEMENT);
    let stderr_text = String::from_utf8(err_buf).unwrap();
    assert!(
        stderr_text.contains("retryable: yes"),
        "expected retryable: yes in shell stderr, got: {stderr_text}"
    );
}

#[test]
fn branches_isolate_serializable_from_main_and_enforce_within_branch() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE doctors (id INT PRIMARY KEY, on_call INT)")
        .unwrap();
    db.execute("INSERT INTO doctors VALUES (1, 1), (2, 1)").unwrap();
    db.execute("CREATE DATABASE BRANCH feature").unwrap();

    // 1. A branch writer does NOT abort a main SERIALIZABLE reader/writer.
    let main_s = db.create_wire_session("m").unwrap();
    let branch_s = db.create_wire_session("b").unwrap();
    db.execute_for_session(branch_s, "USE BRANCH feature").unwrap();

    db.execute_for_session(main_s, "BEGIN ISOLATION LEVEL SERIALIZABLE")
        .unwrap();
    let _ = db
        .query_with_columns_for_session(main_s, "SELECT * FROM doctors WHERE on_call = 1")
        .unwrap();

    db.execute_for_session(branch_s, "UPDATE doctors SET on_call = 0 WHERE id = 1")
        .unwrap();

    db.execute_for_session(main_s, "UPDATE doctors SET on_call = 0 WHERE id = 2")
        .unwrap();
    db.execute_for_session(main_s, "COMMIT")
        .expect("branch write must not conflict with main SERIALIZABLE transaction");

    // 2. Two SERIALIZABLE transactions on the SAME branch prevent write skew!
    let b1 = db.create_wire_session("b1").unwrap();
    let b2 = db.create_wire_session("b2").unwrap();
    db.execute_for_session(b1, "USE BRANCH feature").unwrap();
    db.execute_for_session(b2, "USE BRANCH feature").unwrap();
    // Reset both doctors to on_call = 1 on feature branch
    db.execute_for_session(b1, "UPDATE doctors SET on_call = 1").unwrap();

    db.execute_for_session(b1, "BEGIN ISOLATION LEVEL SERIALIZABLE")
        .unwrap();
    db.execute_for_session(b2, "BEGIN ISOLATION LEVEL SERIALIZABLE")
        .unwrap();
    let _ = db
        .query_with_columns_for_session(b1, "SELECT COUNT(*) FROM doctors WHERE on_call = 1")
        .unwrap();
    let _ = db
        .query_with_columns_for_session(b2, "SELECT COUNT(*) FROM doctors WHERE on_call = 1")
        .unwrap();
    db.execute_for_session(b1, "UPDATE doctors SET on_call = 0 WHERE id = 1")
        .unwrap();
    db.execute_for_session(b2, "UPDATE doctors SET on_call = 0 WHERE id = 2")
        .unwrap();
    db.execute_for_session(b1, "COMMIT").unwrap();
    let err = db.execute_for_session(b2, "COMMIT").unwrap_err();
    assert!(
        err.is_serialization_failure(),
        "write skew within a branch must abort with 40001: {err}"
    );

    db.destroy_session(main_s).unwrap();
    db.destroy_session(branch_s).unwrap();
    db.destroy_session(b1).unwrap();
    db.destroy_session(b2).unwrap();
}

#[tokio::test]
async fn postgres_wire_40001_fields_and_startup_options_work() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    drop(listener);

    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE doctors (id INT PRIMARY KEY, on_call BOOLEAN)")
        .unwrap();
    db.execute("INSERT INTO doctors VALUES (1, true), (2, true)").unwrap();

    let server = PgServer::new(PgServerConfig::with_address(addr), Arc::clone(&db)).unwrap();
    let server_task = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(120)).await;

    let conn_str = format!(
        "host=127.0.0.1 port={} user=postgres dbname=postgres options='-c default_transaction_isolation=serializable'",
        addr.port()
    );
    let (c1, conn1) = timeout(Duration::from_secs(5), tokio_postgres::connect(&conn_str, NoTls))
        .await
        .unwrap()
        .unwrap();
    tokio::spawn(async move {
        let _ = conn1.await;
    });
    let (c2, conn2) = timeout(Duration::from_secs(5), tokio_postgres::connect(&conn_str, NoTls))
        .await
        .unwrap()
        .unwrap();
    tokio::spawn(async move {
        let _ = conn2.await;
    });

    let iso_row = c1.simple_query("SHOW transaction_isolation").await.unwrap();
    let shown = iso_row
        .into_iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
            _ => None,
        })
        .unwrap();
    assert_eq!(shown, "serializable");

    c1.batch_execute("BEGIN").await.unwrap();
    c2.batch_execute("BEGIN").await.unwrap();

    let _ = c1
        .query("SELECT COUNT(*) FROM doctors WHERE on_call = $1", &[&true])
        .await
        .unwrap();
    let _ = c2
        .query("SELECT COUNT(*) FROM doctors WHERE on_call = $1", &[&true])
        .await
        .unwrap();

    c1.execute("UPDATE doctors SET on_call = false WHERE id = $1", &[&1i32])
        .await
        .unwrap();
    c2.execute("UPDATE doctors SET on_call = false WHERE id = $1", &[&2i32])
        .await
        .unwrap();

    c1.batch_execute("COMMIT").await.unwrap();
    let err = c2.batch_execute("COMMIT").await.unwrap_err();
    let db_err = err.as_db_error().expect("expected DbError");
    assert_eq!(db_err.code(), &SqlState::T_R_SERIALIZATION_FAILURE);
    assert!(
        db_err.detail().is_some_and(|d| d.contains("Reason code:")),
        "missing DETAIL: {db_err:?}"
    );
    assert!(
        db_err.hint().is_some_and(|h| h.contains("retried")),
        "missing HINT: {db_err:?}"
    );
    assert_eq!(db_err.table(), Some("doctors"));

    server_task.abort();
}
