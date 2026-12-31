#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
#![cfg(feature = "mcp-endpoint")]
//! MCP governance security suite:
//! - Role grants & session-gated execution (`execute_for_session` / `query_for_session`)
//! - RLS filtering, `SET row_security = off` refusal, and read-only transactions
//! - Non-leaking permission/missing error envelopes + audit log correlation
//! - Validated identifiers & bound-parameter time-travel (including WHERE clauses)
//! - Result cache isolation across `(role, branch, row_security, query)`

use std::sync::{Arc, Mutex};

use heliosdb_nano::audit::chain::EventClass;
use heliosdb_nano::audit::{sink as audit_sink, AuditConfig};
use heliosdb_nano::mcp::{call_tool_in_session, result_cache, McpSession};
use heliosdb_nano::EmbeddedDatabase;
use serde_json::json;

static CACHE_AND_AUDIT_LOCK: Mutex<()> = Mutex::new(());

fn setup_db() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE reader_a LOGIN").unwrap();
    db.execute("CREATE ROLE reader_b LOGIN").unwrap();
    db.execute("CREATE ROLE auditor LOGIN BYPASSRLS").unwrap();

    db.execute("CREATE TABLE records (id INT PRIMARY KEY, tenant TEXT, body TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO records VALUES \
         (1, 'reader_a', 'alpha'), \
         (2, 'reader_b', 'bravo')",
    )
    .unwrap();
    db.execute("ALTER TABLE records ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY tenant_iso ON records USING (tenant = current_user)")
        .unwrap();
    db.execute("GRANT SELECT ON records TO reader_a").unwrap();
    db.execute("GRANT SELECT ON records TO reader_b").unwrap();
    db.execute("GRANT SELECT ON records TO auditor").unwrap();

    db.execute("CREATE TABLE vault_hidden (id INT PRIMARY KEY, secret TEXT)")
        .unwrap();
    db.execute("INSERT INTO vault_hidden VALUES (1, 'top-secret')").unwrap();
    db
}

#[test]
fn non_leaking_errors_include_sqlstate_and_message_and_record_audit_correlation() {
    let _guard = CACHE_AND_AUDIT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = AuditConfig::default();
    cfg.enabled = true;
    cfg.log_path = Some(dir.path().to_path_buf());
    cfg.events = vec![EventClass::Read, EventClass::Write];
    audit_sink::install(&cfg, Some(dir.path()), "mcp-sec-node").unwrap();

    let db = setup_db();
    let s = Arc::new(McpSession::new(Some("reader_a")));

    let forbidden = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_query",
        json!({ "sql": "SELECT * FROM vault_hidden" }),
    );
    let missing = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_query",
        json!({ "sql": "SELECT * FROM completely_nonexistent_table" }),
    );
    audit_sink::uninstall();

    assert!(forbidden.is_error);
    assert!(missing.is_error);

    // Structured fields required on both: code, sqlstate, message, correlation_id
    assert_eq!(forbidden.payload["code"], "permission_or_missing");
    assert_eq!(forbidden.payload["sqlstate"], "42501");
    assert_eq!(
        forbidden.payload["message"],
        "permission denied or object does not exist"
    );
    let corr_id = forbidden.payload["correlation_id"]
        .as_str()
        .expect("correlation_id string");
    assert!(!corr_id.is_empty());

    // Indistinguishable between 42501 (forbidden) and 42P01 (missing)
    assert_eq!(forbidden.payload["code"], missing.payload["code"]);
    assert_eq!(forbidden.payload["sqlstate"], missing.payload["sqlstate"]);
    assert_eq!(forbidden.payload["message"], missing.payload["message"]);
    assert_eq!(forbidden.payload["error"], missing.payload["error"]);
    assert!(!forbidden.payload.to_string().contains("vault_hidden"));

    // Full correlation_id is written to the server audit log
    let mut log_contents = String::new();
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let p = entry.unwrap().path();
        if p.is_file() {
            log_contents.push_str(&std::fs::read_to_string(p).unwrap_or_default());
        }
    }
    assert!(
        log_contents.contains(corr_id),
        "audit log should contain correlation_id {corr_id}, got: {log_contents}"
    );
}

#[test]
fn session_gated_execution_enforces_row_security_setting_and_read_only_txns() {
    let db = setup_db();
    db.execute("GRANT INSERT ON records TO reader_a").unwrap();
    let s = Arc::new(McpSession::new(Some("reader_a")));
    let s_other = Arc::new(McpSession::new(Some("reader_b")));

    // Setting row_security = off on reader_a's SessionId makes filtered reads fail (42501)
    // for reader_a without affecting reader_b's session!
    let off = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_query",
        json!({ "sql": "SET row_security = off" }),
    );
    assert!(!off.is_error, "{:?}", off.payload);

    let filtered_read = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_query",
        json!({ "sql": "SELECT * FROM records" }),
    );
    assert!(
        filtered_read.is_error,
        "filtered SELECT with row_security = off must fail for non-BYPASSRLS role: {:?}",
        filtered_read.payload
    );
    assert_eq!(filtered_read.payload["sqlstate"], "42501");

    // reader_b's independent SessionId still has row_security = on
    let b_ok = call_tool_in_session(
        Some(&db),
        &s_other,
        "heliosdb_query",
        json!({ "sql": "SELECT id FROM records" }),
    );
    assert!(!b_ok.is_error, "{:?}", b_ok.payload);
    assert_eq!(b_ok.payload["row_count"], json!(1));

    // Reset row_security = on, then set default_transaction_read_only = on on reader_a's session
    let _ = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_query",
        json!({ "sql": "SET row_security = on" }),
    );
    let set_ro = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_query",
        json!({ "sql": "SET default_transaction_read_only = on" }),
    );
    assert!(
        !set_ro.is_error,
        "SET default_transaction_read_only failed: {:?}",
        set_ro.payload
    );

    let write_in_ro = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_insert",
        json!({ "table": "records", "rows": [{ "id": 99, "tenant": "reader_a", "body": "blocked" }] }),
    );
    assert!(
        write_in_ro.is_error,
        "insert must be refused in read-only session: {:?}",
        write_in_ro.payload
    );
    assert_eq!(write_in_ro.payload["sqlstate"], "25006");
}

#[test]
fn time_travel_binds_timestamp_parameter_and_supports_where_clauses_safely() {
    let mut cfg = heliosdb_nano::Config::default();
    cfg.storage.memory_only = true;
    cfg.storage.time_travel_enabled = true;
    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    db.execute("CREATE ROLE reader LOGIN").unwrap();
    db.execute("CREATE TABLE history_items (id INT PRIMARY KEY, val TEXT)")
        .unwrap();
    db.execute("INSERT INTO history_items VALUES (1, 'v1'), (2, 'v2')")
        .unwrap();
    db.execute("GRANT SELECT ON history_items TO reader").unwrap();

    let ts_dt = chrono::Utc::now();
    let ts = ts_dt.to_rfc3339();
    // Snapshot timestamp resolution uses whole-second granularity; advance past ts_dt's second
    // so the subsequent UPDATE lands in a strictly newer snapshot second.
    while chrono::Utc::now().timestamp() <= ts_dt.timestamp() {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    db.execute("UPDATE history_items SET val = 'v1_new' WHERE id = 1")
        .unwrap();

    let s = Arc::new(McpSession::new(Some("reader")));

    // Query with WHERE clause works (previously broken by naive trailing splice)
    let ok = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_time_travel",
        json!({
            "sql": "SELECT val FROM history_items WHERE id = 1",
            "timestamp": ts
        }),
    );
    assert!(!ok.is_error, "time travel with WHERE failed: {:?}", ok.payload);
    assert_eq!(ok.payload["rows"][0][0], json!("v1"));

    // Hostile timestamp & identifier inputs are rejected with invalid_input
    for bad_ts in [
        "2026-01-01'; DROP TABLE history_items; --",
        "NOW(); DELETE FROM history_items",
        "",
    ] {
        let r = call_tool_in_session(
            Some(&db),
            &s,
            "heliosdb_time_travel",
            json!({ "sql": "SELECT * FROM history_items", "timestamp": bad_ts }),
        );
        assert!(r.is_error, "expected error for {bad_ts}");
        assert_eq!(r.payload["code"], "invalid_input");
    }
}

#[test]
fn result_cache_is_isolated_by_role_branch_and_row_security() {
    let _guard = CACHE_AND_AUDIT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    result_cache::_set_disabled_for_tests(false);
    result_cache::_clear_for_tests();

    let db = setup_db();
    db.execute("CREATE TABLE branch_only (id INT PRIMARY KEY)").unwrap();
    db.execute("GRANT SELECT ON branch_only TO reader_a").unwrap();
    db.execute("GRANT CREATE ON SCHEMA public TO reader_a").unwrap();

    db.create_branch("dev_branch").unwrap();
    let reader_a_sess = db
        .create_session("reader_a", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.execute_for_session(reader_a_sess, "USE BRANCH dev_branch")
        .unwrap();
    // GRANT is not supported on a branch; create dev_extra owned by reader_a
    // so branch isolation is checked without calling GRANT on dev_branch.
    db.execute_for_session(reader_a_sess, "CREATE TABLE dev_extra (id INT PRIMARY KEY)")
        .unwrap();

    let sa = Arc::new(McpSession::new(Some("reader_a")));
    let sb = Arc::new(McpSession::new(Some("reader_b")));

    // 1. Role isolation on cacheable read tool (`heliosdb_list_tables`)
    let ta = call_tool_in_session(Some(&db), &sa, "heliosdb_list_tables", json!({}));
    let tb = call_tool_in_session(Some(&db), &sb, "heliosdb_list_tables", json!({}));
    let a_tables = ta.payload["tables"].as_array().unwrap();
    let b_tables = tb.payload["tables"].as_array().unwrap();
    assert!(a_tables.contains(&json!("branch_only")));
    assert!(!b_tables.contains(&json!("branch_only")));

    // 2. Branch isolation on cacheable read tool
    let main_list = call_tool_in_session(Some(&db), &sa, "heliosdb_list_tables", json!({ "branch": "main" }));
    let dev_list = call_tool_in_session(
        Some(&db),
        &sa,
        "heliosdb_list_tables",
        json!({ "branch": "dev_branch" }),
    );
    assert!(!main_list.payload["tables"]
        .as_array()
        .unwrap()
        .contains(&json!("dev_extra")));
    assert!(dev_list.payload["tables"]
        .as_array()
        .unwrap()
        .contains(&json!("dev_extra")));

    // 3. row_security isolation on cacheable vector search tool (`heliosdb_search`)
    db.execute("CREATE TABLE vec_docs (id INT PRIMARY KEY, tenant TEXT, embedding VECTOR(2))")
        .unwrap();
    db.execute(
        "INSERT INTO vec_docs VALUES \
         (1, 'auditor', '[1.0, 0.0]'), \
         (2, 'reader_a', '[0.9, 0.1]')",
    )
    .unwrap();
    db.execute("ALTER TABLE vec_docs ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("ALTER TABLE vec_docs FORCE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY vec_pol ON vec_docs USING (tenant = current_user)")
        .unwrap();
    db.execute("CREATE ROLE owner_bypass LOGIN").unwrap();
    // Give reader_a vs auditor distinct row_security states
    let s_ra = Arc::new(McpSession::new(Some("reader_a")));
    let s_aud = Arc::new(McpSession::new(Some("auditor")));
    db.execute("GRANT SELECT ON vec_docs TO reader_a").unwrap();
    db.execute("GRANT SELECT ON vec_docs TO auditor").unwrap();

    let ra_res = call_tool_in_session(
        Some(&db),
        &s_ra,
        "heliosdb_search",
        json!({ "table": "vec_docs", "vector": [1.0, 0.0], "top_k": 10 }),
    );
    let aud_res = call_tool_in_session(
        Some(&db),
        &s_aud,
        "heliosdb_search",
        json!({ "table": "vec_docs", "vector": [1.0, 0.0], "top_k": 10 }),
    );
    assert_eq!(ra_res.payload["count"], json!(1));
    assert_eq!(aud_res.payload["count"], json!(2));

    // Live cache-key isolation across SET row_security = on vs off on the same session/role
    result_cache::_clear_for_tests();
    let _ = call_tool_in_session(Some(&db), &s_aud, "heliosdb_list_tables", json!({}));
    let hits_before = result_cache::stats().hits;
    let _ = call_tool_in_session(Some(&db), &s_aud, "heliosdb_list_tables", json!({}));
    assert_eq!(result_cache::stats().hits, hits_before + 1);

    let _ = call_tool_in_session(
        Some(&db),
        &s_aud,
        "heliosdb_query",
        json!({ "sql": "SET row_security = off" }),
    );
    let misses_before = result_cache::stats().misses;
    let _ = call_tool_in_session(Some(&db), &s_aud, "heliosdb_list_tables", json!({}));
    assert_eq!(
        result_cache::stats().misses,
        misses_before + 1,
        "changing row_security must miss the row_security=true cache entry"
    );
}

#[test]
fn principal_login_superuser_hostile_identifiers_and_statement_policy() {
    use heliosdb_nano::mcp::auth::RoleToken;
    use heliosdb_nano::mcp::governed::StatementPolicy;
    use heliosdb_nano::mcp::{check_role, McpAuth, Scope};

    let db = setup_db();
    db.execute("CREATE ROLE nologin_role NOLOGIN").unwrap();
    db.execute("CREATE ROLE super_admin LOGIN SUPERUSER").unwrap();

    // Principal validation: NOLOGIN refused, SUPERUSER refused unless allow_superuser = true
    assert!(check_role(&db, "nologin_role", false).is_err());
    assert!(check_role(&db, "super_admin", false).is_err());
    assert!(check_role(&db, "super_admin", true).is_ok());
    assert!(check_role(&db, "", false).is_err());

    // HTTP token -> role map has zero anonymous/default fallback
    let auth = McpAuth::RoleTokens(Arc::from([
        RoleToken {
            token: Arc::from("tok-a"),
            session: Arc::new(McpSession::new(Some("reader_a"))),
        },
        RoleToken {
            token: Arc::from("tok-b"),
            session: Arc::new(McpSession::new(Some("reader_b"))),
        },
    ]));
    assert!(auth.check(None, Scope::Write).is_err());
    assert!(auth.check(Some("Bearer unknown"), Scope::Write).is_err());
    assert_eq!(auth.session_for(Some("Bearer tok-a")).unwrap().role(), Some("reader_a"));
    assert_eq!(auth.session_for(Some("Bearer tok-b")).unwrap().role(), Some("reader_b"));

    // Statement-class policy + single-statement enforcement + hostile identifier rejection
    let s = Arc::new(McpSession::new(Some("reader_a")).with_policy(StatementPolicy::with_classes(["select"])));
    let multi = call_tool_in_session(Some(&db), &s, "heliosdb_query", json!({ "sql": "SELECT 1; SELECT 2" }));
    assert!(multi.is_error);
    assert_eq!(multi.payload["code"], "batch_refused");

    let ddl_blocked = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_create_table",
        json!({ "name": "disallowed_tbl", "columns": [{ "name": "id", "type": "INT" }] }),
    );
    assert!(ddl_blocked.is_error);
    assert_eq!(ddl_blocked.payload["code"], "class_refused");

    for (tool, args) in [
        ("heliosdb_schema", json!({ "table": "records; DROP TABLE records --" })),
        ("heliosdb_schema", json!({ "table": "records", "branch": "bad;branch" })),
        (
            "heliosdb_search",
            json!({ "table": "records", "vector_column": "body\" || secret --", "vector": [1.0] }),
        ),
    ] {
        let r = call_tool_in_session(Some(&db), &s, tool, args);
        assert!(r.is_error, "expected hostile input rejection for {tool}");
        assert_eq!(r.payload["code"], "invalid_input");
    }
}
