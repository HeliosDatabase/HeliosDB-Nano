//! Integration tests for unified live sessions, cross-protocol cancellation and
//! termination, lock introspection (`pg_locks`, `hdb_locks`, `pg_blocking_pids`),
//! per-role resource and connection limits (`SQLSTATE 53400`), tamper-evident
//! audit coverage and verification (`hdb_audit_log`, `hdb_audit_verify`, CLI
//! `audit verify`), and `[mcp]` TOML governance configuration.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

mod mysql_wire_client;

use axum::{
    body::Body,
    http::{header, Request, StatusCode},
};
#[cfg(feature = "mcp-endpoint")]
use heliosdb_nano::mcp::{
    mcp_router,
    principal::{auth_from_config, call_tool_in_session, McpServerConfig, McpSession},
    McpState,
};
use heliosdb_nano::{
    api::ApiServer,
    audit::{self, chain::EventClass, AuditConfig},
    cli::audit::{resolve_audit_log_dir, run_audit_verify},
    config::{Config, McpConfig, McpRoleConfig, McpTokenConfig},
    protocol::postgres::{
        auth::{AuthManager, AuthMethod},
        server::{PgServer, PgServerConfig},
    },
    session::IsolationLevel,
    EmbeddedDatabase, Value,
};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio_postgres::NoTls;
use tower::ServiceExt;

/// Serializes tests that install or uninstall the process-global audit sink.
static AUDIT_LOCK: Mutex<()> = Mutex::new(());

struct AuditSinkCleanup;
impl Drop for AuditSinkCleanup {
    fn drop(&mut self) {
        audit::sink::uninstall();
    }
}

async fn start_pg_server(db: Arc<EmbeddedDatabase>, auth: Option<AuthManager>) -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    drop(listener);
    let cfg = PgServerConfig::with_address(addr);
    let server = match auth {
        Some(am) => PgServer::with_auth_manager(cfg, db, am).expect("pg server with auth"),
        None => PgServer::new(cfg, db).expect("pg server"),
    };
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    addr.port()
}

async fn pg_connect(port: u16, user: &str, password: Option<&str>, app: &str) -> tokio_postgres::Client {
    let mut dsn = format!("host=127.0.0.1 port={port} user={user} dbname=heliosdb application_name={app}");
    if let Some(pw) = password {
        dsn.push_str(&format!(" password={pw}"));
    }
    let (client, conn) = tokio_postgres::connect(&dsn, NoTls).await.expect("pg connect");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

// ============================================================================
// 1. Unified Live Session Registry & Views Across PG, MySQL, HTTP, MCP, Embedded
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unified_session_views_across_pg_mysql_http_mcp_and_embedded() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE ROLE mcp_viewer LOGIN PASSWORD 'pw'").unwrap();

    // 1. PostgreSQL wire connection
    let pg_port = start_pg_server(Arc::clone(&db), None).await;
    let pg_client = pg_connect(pg_port, "postgres", None, "pg_app").await;
    let pg_pid: i32 = pg_client
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);

    // 2. MySQL wire connection
    let mut my_client = mysql_wire_client::trust_session_as(&db, mysql_wire_client::CAPS, "mysql_user").await;
    let my_pid = my_client.greeting.connection_id as i32;

    // 3. Embedded session
    let emb_sid = db
        .create_session("embedded_user", IsolationLevel::ReadCommitted)
        .unwrap();
    db.set_session_application_name(emb_sid, "emb_app").unwrap();
    let emb_pid = db.session_backend_pid(emb_sid).unwrap();

    // 4. MCP session (when `mcp-endpoint` feature is active)
    #[cfg(feature = "mcp-endpoint")]
    let (mcp_session, mcp_pid) = {
        let s = Arc::new(McpSession::new(Some("mcp_viewer")));
        let sid = s.ensure_db_session(&db).unwrap();
        let pid = db.session_backend_pid(sid).unwrap();
        (s, pid)
    };

    // 5. HTTP query in-flight (`SELECT pg_sleep(0.45)`)
    let app = ApiServer::new("127.0.0.1:0".parse().unwrap(), Arc::clone(&db)).into_router();
    let http_task = tokio::spawn({
        let app = app.clone();
        async move {
            let req = Request::post("/v1/databases/heliosdb/query")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "sql": "SELECT pg_sleep(0.45) /* http_live_marker */" }).to_string(),
                ))
                .unwrap();
            app.oneshot(req).await.unwrap()
        }
    });

    // Poll `hdb_sessions` until the in-flight HTTP session is visible alongside PG, MySQL, Embedded (and MCP).
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut saw_all_surfaces = false;
    while Instant::now() < deadline {
        let rows = pg_client
            .query(
                "SELECT pid, listener, role_name, state, current_statement, application_name, client_address \
                 FROM hdb_sessions ORDER BY pid",
                &[],
            )
            .await
            .unwrap();
        let listeners: Vec<Option<String>> = rows.iter().map(|r| r.get::<_, Option<String>>(1)).collect();
        #[cfg(feature = "mcp-endpoint")]
        let mcp_present = listeners.iter().any(|l| l.as_deref() == Some("mcp"));
        #[cfg(not(feature = "mcp-endpoint"))]
        let mcp_present = true;

        if listeners.iter().any(|l| l.as_deref() == Some("tcp"))
            && listeners.iter().any(|l| l.as_deref() == Some("mysql"))
            && listeners.iter().any(|l| l.is_none())
            && listeners.iter().any(|l| l.as_deref() == Some("http"))
            && mcp_present
        {
            let http_row = rows
                .iter()
                .find(|r| r.get::<_, Option<String>>(1).as_deref() == Some("http"))
                .unwrap();
            let http_state: String = http_row.get(3);
            let http_query: Option<String> = http_row.get(4);
            assert_eq!(http_state, "active");
            assert!(
                http_query.as_deref().is_some_and(|q| q.contains("http_live_marker")),
                "expected live HTTP query text, got {http_query:?}"
            );
            let pg_row = rows.iter().find(|r| r.get::<_, i32>(0) == pg_pid).unwrap();
            let pg_addr: Option<String> = pg_row.get(6);
            assert_eq!(pg_addr.as_deref(), Some("127.0.0.1"));
            saw_all_surfaces = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_all_surfaces, "all active surfaces must appear in hdb_sessions");

    let http_resp = http_task.await.unwrap();
    assert_eq!(http_resp.status(), StatusCode::OK);

    // Transaction state transitions on embedded session: idle -> idle in transaction -> aborted -> idle
    let state_of = |pid: i32| -> String {
        let (rows, _) = db
            .query_with_columns(&format!("SELECT state FROM pg_stat_activity WHERE pid = {pid}"))
            .unwrap();
        match &rows[0].values[0] {
            Value::String(s) => s.clone(),
            other => panic!("unexpected state {other:?}"),
        }
    };
    assert_eq!(state_of(emb_pid), "idle");
    db.begin_transaction_for_session(emb_sid).unwrap();
    assert_eq!(state_of(emb_pid), "idle in transaction");
    let _ = db.execute_for_session(emb_sid, "SELECT * FROM table_that_does_not_exist_xyz");
    assert_eq!(state_of(emb_pid), "idle in transaction (aborted)");
    db.rollback_transaction_for_session(emb_sid).unwrap();
    assert_eq!(state_of(emb_pid), "idle");

    // `information_schema.processlist` and MySQL `SHOW [FULL] PROCESSLIST` truncation
    let (plist_rows, _) = db
        .query_with_columns("SELECT id, user, command, state FROM information_schema.processlist")
        .unwrap();
    assert!(plist_rows.len() >= 3);

    let long_comment = "x".repeat(140);
    let long_sql = format!("SELECT pg_sleep(0.5) /* {long_comment} */");
    let bg_db = Arc::clone(&db);
    let bg = std::thread::spawn(move || {
        let _ = bg_db.query_with_columns_for_session(emb_sid, &long_sql);
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    // Non-superuser `mysql_user` sees masked `NULL` for another role's query
    let masked_plist = my_client.rows("SHOW PROCESSLIST").await;
    let masked_info = &masked_plist
        .iter()
        .find(|r| r[0] == emb_pid.to_string())
        .expect("emb in non-superuser SHOW PROCESSLIST")[7];
    assert_eq!(masked_info, "NULL");

    // Superuser MySQL client sees 100-char truncated Info on SHOW PROCESSLIST and full text on SHOW FULL PROCESSLIST
    let mut my_admin = mysql_wire_client::trust_session_as(&db, mysql_wire_client::CAPS, "postgres").await;
    let short_plist = my_admin.rows("SHOW PROCESSLIST").await;
    let full_plist = my_admin.rows("SHOW FULL PROCESSLIST").await;
    let short_info = &short_plist
        .iter()
        .find(|r| r[0] == emb_pid.to_string())
        .expect("emb in SHOW PROCESSLIST")[7];
    let full_info = &full_plist
        .iter()
        .find(|r| r[0] == emb_pid.to_string())
        .expect("emb in SHOW FULL PROCESSLIST")[7];
    assert_eq!(
        short_info.chars().count(),
        100,
        "SHOW PROCESSLIST truncates Info to 100 chars"
    );
    assert!(
        full_info.contains(&long_comment),
        "SHOW FULL PROCESSLIST preserves full query"
    );
    my_admin.write_packet(0, &[0x01]).await;
    drop(my_admin);
    bg.join().unwrap();

    // Disconnect / destroy removes sessions cleanly
    db.destroy_session(emb_sid).unwrap();
    #[cfg(feature = "mcp-endpoint")]
    mcp_session.close_on_db(&db);
    my_client.write_packet(0, &[0x01]).await;
    drop(my_client);

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let pids: Vec<i32> = pg_client
            .query("SELECT pid FROM pg_stat_activity", &[])
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.get(0))
            .collect();
        #[cfg(feature = "mcp-endpoint")]
        let mcp_gone = !pids.contains(&mcp_pid);
        #[cfg(not(feature = "mcp-endpoint"))]
        let mcp_gone = true;

        if !pids.contains(&emb_pid) && !pids.contains(&my_pid) && mcp_gone {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "disconnected sessions remained in pg_stat_activity: {pids:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// ============================================================================
// 2. Backend Cancellation & Termination (PG, MySQL KILL, REST Cancel, Privileges)
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_cancel_and_terminate_backend_and_cross_wire_mysql_kill() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE term_rollback (id INT PRIMARY KEY)").unwrap();
    db.execute("CREATE ROLE alice LOGIN PASSWORD 'apw'").unwrap();
    db.execute("CREATE ROLE bob LOGIN PASSWORD 'bpw'").unwrap();
    db.execute("GRANT SELECT, INSERT ON term_rollback TO alice").unwrap();

    let mut auth = AuthManager::with_scram_store(AuthMethod::ScramSha256);
    auth.add_user("postgres".to_string(), "pgpw".to_string());
    let port = start_pg_server(Arc::clone(&db), Some(auth)).await;

    let admin = pg_connect(port, "postgres", Some("pgpw"), "admin_conn").await;
    let victim = pg_connect(port, "alice", Some("apw"), "alice_conn").await;
    let bob = pg_connect(port, "bob", Some("bpw"), "bob_conn").await;

    let victim_pid: i32 = victim.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0);

    // Non-superuser `bob` targeting `alice` -> SQLSTATE 42501
    let err = bob
        .query_one("SELECT pg_cancel_backend($1::int)", &[&victim_pid])
        .await
        .expect_err("non-superuser cannot cancel another role");
    assert_eq!(err.code().map(|c| c.code()), Some("42501"));

    let err_term = bob
        .query_one("SELECT pg_terminate_backend($1::int)", &[&victim_pid])
        .await
        .expect_err("non-superuser cannot terminate another role");
    assert_eq!(err_term.code().map(|c| c.code()), Some("42501"));

    // `pg_cancel_backend(pid)` interrupts running `pg_sleep(15)` with 57014 and keeps connection alive
    let sleeper = pg_connect(port, "alice", Some("apw"), "alice_sleeper").await;
    let sleeper_pid: i32 = sleeper.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0);
    let running = tokio::spawn(async move {
        let res = sleeper.simple_query("SELECT pg_sleep(15)").await;
        (res, sleeper)
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    let cancelled: bool = admin
        .query_one("SELECT pg_cancel_backend($1::int)", &[&sleeper_pid])
        .await
        .unwrap()
        .get(0);
    assert!(cancelled);
    let (res, sleeper) = tokio::time::timeout(Duration::from_secs(3), running)
        .await
        .expect("pg_cancel_backend should interrupt promptly")
        .unwrap();
    let sq_err = res.expect_err("query must fail with 57014");
    assert_eq!(sq_err.code().map(|c| c.code()), Some("57014"));
    // Connection remains usable!
    let still_alive: i32 = sleeper.query_one("SELECT 42", &[]).await.unwrap().get(0);
    assert_eq!(still_alive, 42);

    // MySQL `KILL QUERY <pg_pid>` cancels a running PG query across protocols!
    let running_for_mysql = tokio::spawn(async move {
        let res = sleeper.simple_query("SELECT pg_sleep(15)").await;
        (res, sleeper)
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut my_admin = mysql_wire_client::trust_session_as(&db, mysql_wire_client::CAPS, "postgres").await;
    my_admin.ok(&format!("KILL QUERY {sleeper_pid}")).await;
    let (res2, _sleeper) = tokio::time::timeout(Duration::from_secs(3), running_for_mysql)
        .await
        .expect("MySQL KILL QUERY should interrupt PG backend")
        .unwrap();
    assert_eq!(res2.expect_err("cancelled").code().map(|c| c.code()), Some("57014"));

    // `pg_terminate_backend(pid, 3000)` aborts open transaction, releases locks, closes connection
    victim
        .batch_execute("BEGIN; INSERT INTO term_rollback VALUES (99);")
        .await
        .unwrap();
    let terminated: bool = admin
        .query_one("SELECT pg_terminate_backend($1::int, 3000)", &[&victim_pid])
        .await
        .unwrap()
        .get(0);
    assert!(terminated);

    // Rolled back uncommitted row and removed from pg_stat_activity
    let count: i64 = admin
        .query_one("SELECT COUNT(*) FROM term_rollback", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(count, 0, "open transaction must be rolled back on pg_terminate_backend");

    let gone_count: i64 = admin
        .query_one(
            "SELECT COUNT(*) FROM pg_stat_activity WHERE pid = $1::int",
            &[&victim_pid],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        gone_count, 0,
        "terminated session must be removed from pg_stat_activity"
    );

    // REST `POST /v1/queries/:pid/cancel` reaches a live backend
    let app = ApiServer::new("127.0.0.1:0".parse().unwrap(), Arc::clone(&db)).into_router();
    let bob_pid: i32 = bob.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0);
    let bob_sleep = tokio::spawn(async move {
        let res = bob.simple_query("SELECT pg_sleep(15)").await;
        (res, bob)
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    let cancel_req = Request::post(&format!("/v1/queries/{bob_pid}/cancel"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({ "reason": "rest test" }).to_string()))
        .unwrap();
    let cancel_resp = app.oneshot(cancel_req).await.unwrap();
    assert_eq!(cancel_resp.status(), StatusCode::OK);
    let (bob_res, _bob) = tokio::time::timeout(Duration::from_secs(3), bob_sleep)
        .await
        .expect("REST cancel must interrupt PG sleep")
        .unwrap();
    assert_eq!(bob_res.expect_err("cancelled").code().map(|c| c.code()), Some("57014"));
}

// ============================================================================
// 3. Lock Introspection (`pg_locks`, `hdb_locks`, `pg_blocking_pids`)
// ============================================================================

#[test]
fn lock_introspection_views_and_pg_blocking_pids_expose_row_and_advisory_waiters() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE lock_items (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db.execute("INSERT INTO lock_items VALUES (1, 10)").unwrap();

    let holder = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    let waiter = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    let observer = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();

    let holder_pid = db.session_backend_pid(holder).unwrap();
    let waiter_pid = db.session_backend_pid(waiter).unwrap();

    // 1. Contended row lock (`tuple` / `RowExclusiveLock`)
    db.begin_transaction_for_session(holder).unwrap();
    db.execute_for_session(holder, "UPDATE lock_items SET v = 20 WHERE id = 1")
        .unwrap();

    let db_waiter = Arc::clone(&db);
    let waiter_thread = std::thread::spawn(move || {
        db_waiter.begin_transaction_for_session(waiter).unwrap();
        let _ = db_waiter.execute_for_session(waiter, "UPDATE lock_items SET v = 30 WHERE id = 1");
        let _ = db_waiter.rollback_transaction_for_session(waiter);
    });

    // Poll until waiter is blocked on holder_pid
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut verified_row_wait = false;
    while Instant::now() < deadline {
        let (rows, _) = db
            .query_with_columns_for_session(observer, &format!("SELECT pg_blocking_pids({waiter_pid})"))
            .unwrap();
        if let Value::Array(ref blockers) = rows[0].values[0] {
            if blockers.contains(&Value::Int4(holder_pid)) {
                let (hlocks, _) = db
                    .query_with_columns_for_session(
                        observer,
                        "SELECT lock_kind, table_name, pid, is_granted, blocking_pids \
                         FROM hdb_locks WHERE table_name = 'lock_items'",
                    )
                    .unwrap();
                assert!(
                    hlocks
                        .iter()
                        .any(|r| r.values[2] == Value::Int4(holder_pid) && r.values[3] == Value::Boolean(true)),
                    "holder must appear granted in hdb_locks: {hlocks:?}"
                );
                assert!(
                    hlocks
                        .iter()
                        .any(|r| r.values[2] == Value::Int4(waiter_pid) && r.values[3] == Value::Boolean(false)),
                    "waiter must appear ungranted in hdb_locks: {hlocks:?}"
                );
                let (plocks, _) = db
                    .query_with_columns_for_session(
                        observer,
                        &format!("SELECT locktype, granted FROM pg_locks WHERE pid = {waiter_pid} AND NOT granted"),
                    )
                    .unwrap();
                assert!(!plocks.is_empty(), "pg_locks must list ungranted lock for waiter");

                let (act, _) = db
                    .query_with_columns_for_session(
                        observer,
                        &format!("SELECT wait_event_type, wait_event FROM pg_stat_activity WHERE pid = {waiter_pid}"),
                    )
                    .unwrap();
                assert_eq!(act[0].values[0], Value::String("Lock".to_string()));
                assert_eq!(act[0].values[1], Value::String("tuple".to_string()));

                verified_row_wait = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(verified_row_wait, "pg_blocking_pids must report row lock holder");

    db.rollback_transaction_for_session(holder).unwrap();
    waiter_thread.join().unwrap();

    // 2. Contended advisory lock (`advisory`)
    let _ = db
        .query_with_columns_for_session(holder, "SELECT pg_advisory_lock(99112233)")
        .unwrap();
    let adv_waiter = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    let adv_waiter_pid = db.session_backend_pid(adv_waiter).unwrap();
    let db_adv = Arc::clone(&db);
    let adv_thread = std::thread::spawn(move || {
        let _ = db_adv.query_with_columns_for_session(adv_waiter, "SELECT pg_advisory_lock(99112233)");
        let _ = db_adv.query_with_columns_for_session(adv_waiter, "SELECT pg_advisory_unlock(99112233)");
        let _ = db_adv.destroy_session(adv_waiter);
    });

    let deadline2 = Instant::now() + Duration::from_secs(3);
    let mut verified_adv_wait = false;
    while Instant::now() < deadline2 {
        let (rows, _) = db
            .query_with_columns_for_session(observer, &format!("SELECT pg_blocking_pids({adv_waiter_pid})"))
            .unwrap();
        if rows[0].values[0] == Value::Array(vec![Value::Int4(holder_pid)]) {
            verified_adv_wait = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(verified_adv_wait, "pg_blocking_pids must report advisory lock holder");
    let _ = db
        .query_with_columns_for_session(holder, "SELECT pg_advisory_unlock(99112233)")
        .unwrap();
    adv_thread.join().unwrap();
}

// ============================================================================
// 4. Per-Role Resource & Connection Limits (`SQLSTATE 53400`) Across Surfaces
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn per_role_limits_persist_and_enforce_53400_across_pg_mysql_mcp_and_embedded() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let db = EmbeddedDatabase::new(dir.path()).expect("open db");
        db.execute("CREATE TABLE lim_data (id INT PRIMARY KEY, payload TEXT)")
            .unwrap();
        for i in 1..=6 {
            db.execute(&format!("INSERT INTO lim_data VALUES ({i}, '{}')", "a".repeat(200)))
                .unwrap();
        }
        db.execute("CREATE ROLE capped LOGIN PASSWORD 'cappw' CONNECTION LIMIT 1")
            .unwrap();
        db.execute("GRANT SELECT ON lim_data TO capped").unwrap();
        db.execute(
            "ALTER ROLE capped SET LIMITS (max_connections = 1, max_result_rows = 3, max_memory_bytes = '8KiB', statement_timeout = '150ms')",
        )
        .unwrap();
    }

    // Reopen from disk to prove `RoleLimits` persistence in catalog v2 encoding!
    let db = Arc::new(EmbeddedDatabase::new(dir.path()).expect("reopen db"));
    let (_, limits) = db
        .storage
        .catalog()
        .get_role_with_limits("capped")
        .unwrap()
        .expect("capped role exists");
    assert_eq!(limits.max_result_rows, Some(3));
    assert_eq!(limits.max_memory_bytes, Some(8 * 1024));
    assert_eq!(limits.statement_timeout_ms, Some(150));

    let mut auth = AuthManager::with_scram_store(AuthMethod::ScramSha256);
    auth.add_user("postgres".to_string(), "pgpw".to_string());
    let pg_port = start_pg_server(Arc::clone(&db), Some(auth)).await;

    // 1st PG connection for `capped` succeeds
    let c1 = pg_connect(pg_port, "capped", Some("cappw"), "cap1").await;

    // 2nd PG connection for `capped` is refused with SQLSTATE 53400!
    let dsn2 = format!("host=127.0.0.1 port={pg_port} user=capped password=cappw dbname=heliosdb");
    let Err(err_pg2) = tokio_postgres::connect(&dsn2, NoTls).await else {
        panic!("2nd connection must hit CONNECTION LIMIT 1");
    };
    assert_eq!(err_pg2.code().map(|c| c.code()), Some("53400"));

    // MySQL connection for `capped` while PG holds slot 1 is ALSO refused with 1203 / 53400!
    let mut my_capped = mysql_wire_client::open(&db, None, false).await;
    my_capped
        .send_handshake_response(mysql_wire_client::CAPS, "capped", &[], None, None)
        .await;
    let pkt = my_capped.read_packet().await;
    assert_eq!(pkt[0], 0xFF, "expected MySQL ERR packet");
    let my_code = u16::from_le_bytes([pkt[1], pkt[2]]);
    let my_state = std::str::from_utf8(&pkt[4..9]).unwrap();
    assert_eq!(my_code, 1203);
    assert_eq!(my_state, "53400");
    drop(my_capped);

    // Embedded `create_session` for `capped` while PG holds slot 1 is refused with 53400!
    let emb_err = db
        .create_session("capped", IsolationLevel::ReadCommitted)
        .expect_err("embedded create_session must hit CONNECTION LIMIT 1");
    assert_eq!(
        heliosdb_nano::protocol::postgres::handler::sqlstate_for_error(&emb_err),
        "53400"
    );

    // MCP tool call for `capped` while PG holds slot 1 returns `sqlstate: "53400"`!
    #[cfg(feature = "mcp-endpoint")]
    {
        let mcp_capped = Arc::new(McpSession::new(Some("capped")));
        let mcp_out = call_tool_in_session(Some(&db), &mcp_capped, "heliosdb_query", json!({ "sql": "SELECT 1" }));
        assert!(mcp_out.is_error);
        assert_eq!(mcp_out.payload["sqlstate"], "53400");
    }

    // `max_result_rows = 3`: 3 rows succeed, 6 rows fail with 53400!
    let ok_rows = c1.query("SELECT id FROM lim_data LIMIT 3", &[]).await.unwrap();
    assert_eq!(ok_rows.len(), 3);
    let row_err = c1
        .query("SELECT id FROM lim_data", &[])
        .await
        .expect_err("6 rows exceeds max_result_rows = 3");
    assert_eq!(row_err.code().map(|c| c.code()), Some("53400"));

    // Per-role `statement_timeout = 150ms` aborts `pg_sleep(5)` with 53400!
    let to_err = c1
        .simple_query("SELECT pg_sleep(5)")
        .await
        .expect_err("role statement_timeout must enforce 53400");
    assert_eq!(to_err.code().map(|c| c.code()), Some("53400"));

    // `ALTER ROLE capped RESET LIMITS` + `ALTER ROLE capped CONNECTION LIMIT -1` lifts caps
    let admin = pg_connect(pg_port, "postgres", Some("pgpw"), "admin").await;
    admin
        .batch_execute("ALTER ROLE capped RESET LIMITS; ALTER ROLE capped CONNECTION LIMIT -1;")
        .await
        .unwrap();
    let all_rows = c1.query("SELECT id FROM lim_data", &[]).await.unwrap();
    assert_eq!(all_rows.len(), 6);
}

// ============================================================================
// 5. Tamper-Evident Audit Log, `hdb_audit_log`, `hdb_audit_verify`, CLI Verify
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn audit_log_covers_mysql_pg_http_mcp_enforces_superuser_and_detects_tamper() {
    let _serial = AUDIT_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let _cleanup = AuditSinkCleanup;

    let data_dir = tempfile::tempdir().expect("data_dir");
    let audit_cfg = AuditConfig {
        enabled: true,
        events: vec![
            EventClass::Connection,
            EventClass::Ddl,
            EventClass::Role,
            EventClass::Admin,
            EventClass::Write,
            EventClass::Read,
        ],
        ..AuditConfig::default()
    };
    assert!(audit::sink::install(&audit_cfg, Some(data_dir.path()), "test-node").unwrap());

    let db = Arc::new(EmbeddedDatabase::new(data_dir.path()).expect("open db"));
    db.execute("CREATE ROLE plain_user LOGIN PASSWORD 'upw'").unwrap();

    // PG wire DDL + role grant
    let pg_port = start_pg_server(Arc::clone(&db), None).await;
    let pg = pg_connect(pg_port, "postgres", None, "audit_pg").await;
    pg.batch_execute("CREATE TABLE aud_tbl (id INT PRIMARY KEY); GRANT SELECT ON aud_tbl TO plain_user;")
        .await
        .unwrap();

    // MySQL wire: connect, CREATE USER, DDL, KILL QUERY
    let mut my = mysql_wire_client::trust_session_as(&db, mysql_wire_client::CAPS, "postgres").await;
    let my_id = my.greeting.connection_id;
    my.ok("CREATE USER 'my_aud_role'@'%' IDENTIFIED BY 'secret123'").await;
    my.ok("CREATE TABLE my_aud_tbl (id INT PRIMARY KEY)").await;
    my.ok(&format!("KILL QUERY {my_id}")).await;
    my.write_packet(0, &[0x01]).await;
    drop(my);

    // HTTP query
    let app = ApiServer::new("127.0.0.1:0".parse().unwrap(), Arc::clone(&db)).into_router();
    let http_req = Request::post("/v1/databases/heliosdb/query")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({ "sql": "SELECT COUNT(*) FROM aud_tbl" }).to_string()))
        .unwrap();
    assert_eq!(app.oneshot(http_req).await.unwrap().status(), StatusCode::OK);

    // MCP tool call (when feature enabled)
    #[cfg(feature = "mcp-endpoint")]
    {
        let mcp_sess = Arc::new(McpSession::new(Some("plain_user")));
        let mcp_res = call_tool_in_session(
            Some(&db),
            &mcp_sess,
            "heliosdb_query",
            json!({ "sql": "SELECT * FROM aud_tbl" }),
        );
        assert!(!mcp_res.is_error);
    }

    // Non-superuser `plain_user` is refused `hdb_audit_log` and `hdb_audit_verify()` with 42501!
    let plain_sid = db.create_session("plain_user", IsolationLevel::ReadCommitted).unwrap();
    let err_log = db
        .query_with_columns_for_session(plain_sid, "SELECT * FROM hdb_audit_log")
        .expect_err("non-superuser must not read hdb_audit_log");
    assert_eq!(
        heliosdb_nano::protocol::postgres::handler::sqlstate_for_error(&err_log),
        "42501"
    );
    let err_ver = db
        .query_with_columns_for_session(plain_sid, "SELECT * FROM hdb_audit_verify()")
        .expect_err("non-superuser must not run hdb_audit_verify()");
    assert_eq!(
        heliosdb_nano::protocol::postgres::handler::sqlstate_for_error(&err_ver),
        "42501"
    );
    let err_scalar = db
        .query_with_columns_for_session(plain_sid, "SELECT hdb_audit_verify()")
        .expect_err("non-superuser must not run scalar hdb_audit_verify()");
    assert_eq!(
        heliosdb_nano::protocol::postgres::handler::sqlstate_for_error(&err_scalar),
        "42501"
    );

    // Superuser reads `hdb_audit_log` and sees PG, MySQL (`CREATE USER`, `KILL QUERY`), and HTTP entries!
    let log_rows = pg
        .query(
            "SELECT seq, event_class, role_name, statement, outcome FROM hdb_audit_log ORDER BY seq",
            &[],
        )
        .await
        .unwrap();
    assert!(
        log_rows.len() >= 6,
        "expected audit entries across surfaces, got {}",
        log_rows.len()
    );
    let statements: Vec<String> = log_rows.iter().map(|r| r.get::<_, String>(3)).collect();
    assert!(
        statements.iter().any(|s| s.contains("CREATE TABLE aud_tbl")),
        "{statements:?}"
    );
    assert!(
        statements.iter().any(|s| s.contains("CREATE USER")),
        "MySQL CREATE USER audited: {statements:?}"
    );
    assert!(
        statements.iter().any(|s| s.contains("KILL QUERY")),
        "MySQL KILL audited: {statements:?}"
    );
    #[cfg(feature = "mcp-endpoint")]
    assert!(
        statements.iter().any(|s| s.contains("mcp:heliosdb_query")),
        "MCP call audited: {statements:?}"
    );

    // `SELECT * FROM hdb_audit_verify()` and scalar `SELECT hdb_audit_verify()` and CLI verify all pass!
    let ver_row = pg
        .query_one(
            "SELECT is_valid, records_verified, broken_segment, broken_line, reason FROM hdb_audit_verify()",
            &[],
        )
        .await
        .unwrap();
    let ok: bool = ver_row.get(0);
    let rec_count: i64 = ver_row.get(1);
    assert!(ok);
    assert!(rec_count >= 6);

    let scalar_ok: bool = pg.query_one("SELECT hdb_audit_verify()", &[]).await.unwrap().get(0);
    assert!(scalar_ok);

    let resolved_dir = resolve_audit_log_dir(Some(data_dir.path().to_path_buf()), None, None, None).unwrap();
    assert_eq!(run_audit_verify(&resolved_dir, None, None, true).unwrap(), 0);

    // Uninstall writer so we can tamper with segment on disk deterministically
    audit::sink::uninstall();
    let seg_path = resolved_dir.join("audit-00000001.log");
    let original = std::fs::read_to_string(&seg_path).unwrap();
    let mut lines: Vec<String> = original.lines().map(String::from).collect();
    assert!(lines.len() >= 4);

    // Tamper 1: modify statement text on line 3 without updating hash -> exit code 2 + exact line 3!
    let original_line3 = lines[2].clone();
    lines[2] = lines[2].replace("ok", "tampered");
    std::fs::write(&seg_path, format!("{}\n", lines.join("\n"))).unwrap();

    assert_eq!(run_audit_verify(&resolved_dir, None, None, false).unwrap(), 2);
    let broken_row = pg
        .query_one(
            "SELECT is_valid, broken_segment, broken_line, reason FROM hdb_audit_verify()",
            &[],
        )
        .await
        .unwrap();
    assert!(!broken_row.get::<_, bool>(0));
    assert_eq!(
        broken_row.get::<_, Option<String>>(1).as_deref(),
        Some("audit-00000001.log")
    );
    assert_eq!(broken_row.get::<_, Option<i64>>(2), Some(3));

    // Tamper 2: restore line 3, delete record #1 (genesis anchor check!) -> exit code 2 at line 1!
    lines[2] = original_line3;
    let without_first = &lines[1..];
    std::fs::write(&seg_path, format!("{}\n", without_first.join("\n"))).unwrap();
    assert_eq!(run_audit_verify(&resolved_dir, None, None, true).unwrap(), 2);
    let genesis_row = pg
        .query_one("SELECT is_valid, broken_line, reason FROM hdb_audit_verify()", &[])
        .await
        .unwrap();
    assert!(!genesis_row.get::<_, bool>(0));
    assert_eq!(genesis_row.get::<_, Option<i64>>(1), Some(1));
}

// ============================================================================
// 6. `[mcp]` TOML Config Parsing, Validation & Governance Wiring
// ============================================================================

#[test]
fn mcp_toml_config_parses_and_validates() {
    let dir = tempfile::tempdir().unwrap();
    let tok_path = dir.path().join("bot.token");
    std::fs::write(&tok_path, "file-secret-tok\n").unwrap();

    let toml_str = format!(
        r#"
[mcp]
enabled = true
bind = "127.0.0.1:18999"
mount_path = "/mcp"
allow_superuser = false
allow_batches = false
auto_session_branch = true
statement_timeout_ms = 2500
rate_limit_per_minute = 120
max_branches_per_role = 4
max_branch_bytes = 1048576
session_branch_ttl_ms = 60000
max_rows = 4
max_bytes = 65536
max_calls = 10
max_concurrent = 2
role_tokens = {{ bot_reader = "inline-secret-tok" }}

[[mcp.tokens]]
token_file = "{}"
role = "bot_reader"

[mcp.role.bot_reader]
allow = ["select"]
"#,
        tok_path.display()
    );

    let cfg = Config::from_toml_str(&toml_str).expect("parse [mcp] TOML");
    cfg.validate().expect("valid [mcp] config");
    assert_eq!(cfg.mcp.enabled, Some(true));
    assert_eq!(cfg.mcp.statement_timeout_ms, Some(2500));
    assert_eq!(cfg.mcp.rate_limit_per_minute, Some(120));
    assert_eq!(cfg.mcp.max_branches_per_role, Some(4));
    assert!(cfg.mcp.auto_session_branch);

    let mut bad_bind = cfg.clone();
    bad_bind.mcp.bind = Some("not-an-addr".into());
    assert!(bad_bind.validate().is_err());

    let mut bad_mount = cfg.clone();
    bad_mount.mcp.mount_path = Some("relative/path".into());
    assert!(bad_mount.validate().is_err());

    let mut bad_class = McpConfig::default();
    bad_class.roles.insert(
        "bot_reader".into(),
        McpRoleConfig {
            allow: Some(vec!["truncate_everything".into()]),
        },
    );
    assert!(bad_class.validate().is_err());

    let _ = McpTokenConfig {
        token_file: tok_path,
        role: "bot_reader".into(),
    };
}

#[cfg(feature = "mcp-endpoint")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_toml_config_wires_into_auth_and_session() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE mcp_items (id INT PRIMARY KEY)").unwrap();
    for i in 1..=10 {
        db.execute(&format!("INSERT INTO mcp_items VALUES ({i})")).unwrap();
    }
    db.execute("CREATE ROLE bot_reader LOGIN PASSWORD 'pw'").unwrap();
    db.execute("GRANT SELECT ON mcp_items TO bot_reader").unwrap();

    let dir = tempfile::tempdir().unwrap();
    let tok_path = dir.path().join("bot.token");
    std::fs::write(&tok_path, "file-secret-tok\n").unwrap();

    let toml_str = format!(
        r#"
[mcp]
enabled = true
bind = "127.0.0.1:18999"
mount_path = "/mcp"
allow_superuser = false
allow_batches = false
auto_session_branch = true
statement_timeout_ms = 2500
rate_limit_per_minute = 120
max_branches_per_role = 4
max_branch_bytes = 1048576
session_branch_ttl_ms = 60000
max_rows = 4
max_bytes = 65536
max_calls = 10
max_concurrent = 2
role_tokens = {{ bot_reader = "inline-secret-tok" }}

[[mcp.tokens]]
token_file = "{}"
role = "bot_reader"

[mcp.role.bot_reader]
allow = ["select"]
"#,
        tok_path.display()
    );

    let cfg = Config::from_toml_str(&toml_str).expect("parse [mcp] TOML");
    cfg.validate().expect("valid [mcp] config");

    let srv_cfg = McpServerConfig::from_mcp_config(&cfg.mcp);
    assert_eq!(srv_cfg.statement_timeout_ms, Some(2500));
    assert_eq!(srv_cfg.rate_limit_per_minute, Some(120));
    assert_eq!(srv_cfg.branch_quotas.max_branches_per_role, Some(4));
    assert!(srv_cfg.auto_session_branch);
    assert_eq!(srv_cfg.caps.max_rows, 4);

    let auth = auth_from_config(&db, &cfg.mcp)
        .expect("auth_from_config")
        .expect("some auth");
    let app = mcp_router(McpState::new(Arc::clone(&db)).with_auth(auth));

    let rpc_body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": "heliosdb_query", "arguments": { "sql": "SELECT id FROM mcp_items ORDER BY id" } }
    });
    let req = Request::post("/")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, "Bearer inline-secret-tok")
        .body(Body::from(rpc_body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body_bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    let rpc_val: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    let inner_txt = rpc_val["result"]["content"][0]["text"].as_str().unwrap();
    let payload: serde_json::Value = serde_json::from_str(inner_txt).unwrap();
    assert_eq!(payload["truncated"], true);
    assert_eq!(payload["rows"].as_array().unwrap().len(), 4);
}
