#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
#![cfg(feature = "mcp-endpoint")]
//! MCP governed sessions, caps, sliding-window rate limiter, governed session
//! branches (`session_open`, `session_diff`, `session_merge`, `session_close`),
//! `hdb_sessions` visibility, and durable SQL-backed storage across restarts.

use std::sync::Arc;
use std::time::Duration;

use heliosdb_nano::mcp::governed::{Caps, StatementPolicy};
use heliosdb_nano::mcp::{
    bootstrap_durable_tables, call_tool_in_session, clear_role_limits, set_role_limits, McpSession, RoleLimits,
    SessionLimits,
};
use heliosdb_nano::EmbeddedDatabase;
use serde_json::json;
use uuid::Uuid;

#[test]
fn mcp_session_appears_in_hdb_sessions_view() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE mcp_worker LOGIN").unwrap();
    let s = Arc::new(McpSession::new(Some("mcp_worker")));

    let out = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_query",
        json!({ "sql": "SELECT role_name, application_name FROM hdb_sessions WHERE role_name = 'mcp_worker'" }),
    );
    assert!(!out.is_error, "{:?}", out.payload);
    let rows = out.payload["rows"].as_array().unwrap();
    assert!(
        !rows.is_empty(),
        "expected mcp_worker session in hdb_sessions, got {rows:?}"
    );
}

#[test]
fn session_open_diff_merge_and_close_isolate_and_govern_agent_writes() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE writer LOGIN").unwrap();
    db.execute("CREATE ROLE reader_only LOGIN").unwrap();
    db.execute("CREATE TABLE tasks (id INT PRIMARY KEY, title TEXT)")
        .unwrap();
    db.execute("INSERT INTO tasks VALUES (1, 'initial')").unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE ON tasks TO writer").unwrap();
    db.execute("GRANT SELECT ON tasks TO reader_only").unwrap();

    // writer has branch class allowed
    let s_writer = Arc::new(
        McpSession::new(Some("writer"))
            .with_policy(StatementPolicy::with_classes(["select", "insert", "update", "branch"])),
    );

    // Open governed session branch
    let opened = call_tool_in_session(
        Some(&db),
        &s_writer,
        "session_open",
        json!({ "label": "agent-task-1", "expires_in_secs": 3600 }),
    );
    assert!(!opened.is_error, "session_open failed: {:?}", opened.payload);
    let branch_name = opened.payload["branch"].as_str().unwrap().to_string();
    assert!(
        branch_name.starts_with("_mcp_"),
        "unexpected branch name: {branch_name}"
    );

    // Writes inside s_writer land on the session branch, leaving main untouched
    let ins = call_tool_in_session(
        Some(&db),
        &s_writer,
        "heliosdb_insert",
        json!({ "table": "tasks", "rows": [{ "id": 2, "title": "branched-row" }] }),
    );
    assert!(!ins.is_error, "insert on session branch failed: {:?}", ins.payload);
    assert_eq!(
        db.query("SELECT * FROM tasks", &[]).unwrap().len(),
        1,
        "main must not see uncommitted session branch writes"
    );

    // session_diff shows the change on `tasks`
    let diff = call_tool_in_session(Some(&db), &s_writer, "session_diff", json!({}));
    assert!(!diff.is_error, "session_diff failed: {:?}", diff.payload);
    assert!(
        diff.payload.to_string().contains("tasks"),
        "expected tasks in diff: {}",
        diff.payload
    );

    // Without branch class in policy, session_merge is refused
    let s_no_branch_class =
        Arc::new(McpSession::new(Some("writer")).with_policy(StatementPolicy::with_classes(["select", "insert"])));
    let open2 = call_tool_in_session(Some(&db), &s_no_branch_class, "session_open", json!({}));
    assert!(!open2.is_error, "{:?}", open2.payload);
    let _ = call_tool_in_session(
        Some(&db),
        &s_no_branch_class,
        "heliosdb_insert",
        json!({ "table": "tasks", "rows": [{ "id": 3, "title": "no-merge" }] }),
    );
    let refused_class = call_tool_in_session(Some(&db), &s_no_branch_class, "session_merge", json!({}));
    assert!(refused_class.is_error);
    assert_eq!(refused_class.payload["code"], "class_refused");
    let closed2 = call_tool_in_session(Some(&db), &s_no_branch_class, "session_close", json!({}));
    assert!(!closed2.is_error);

    // Merge authorized writer's branch into main
    let merged = call_tool_in_session(Some(&db), &s_writer, "session_merge", json!({}));
    assert!(!merged.is_error, "session_merge failed: {:?}", merged.payload);
    assert_eq!(
        db.query("SELECT * FROM tasks", &[]).unwrap().len(),
        2,
        "main must contain merged row"
    );

    let closed = call_tool_in_session(Some(&db), &s_writer, "session_close", json!({}));
    assert!(!closed.is_error, "session_close failed: {:?}", closed.payload);
}

#[test]
fn session_merge_reports_conflicts_explicitly_and_checks_object_privileges() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE agent_c LOGIN").unwrap();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, val TEXT)").unwrap();
    db.execute("INSERT INTO items VALUES (1, 'base')").unwrap();
    db.execute("GRANT SELECT, UPDATE ON items TO agent_c").unwrap();

    let s = Arc::new(
        McpSession::new(Some("agent_c")).with_policy(StatementPolicy::with_classes(["select", "update", "branch"])),
    );
    let open = call_tool_in_session(Some(&db), &s, "session_open", json!({}));
    assert!(!open.is_error, "{:?}", open.payload);

    // Modify row 1 on session branch AND concurrently on main -> conflict!
    let u = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_query",
        json!({ "sql": "UPDATE items SET val = 'from_branch' WHERE id = 1" }),
    );
    assert!(!u.is_error, "{:?}", u.payload);
    db.execute("UPDATE items SET val = 'from_main' WHERE id = 1").unwrap();

    let conflict = call_tool_in_session(Some(&db), &s, "session_merge", json!({}));
    assert!(conflict.is_error, "expected merge conflict, got {:?}", conflict.payload);
    assert_eq!(conflict.payload["code"], "merge_conflict");
    let _ = call_tool_in_session(Some(&db), &s, "session_close", json!({}));

    // Revoking UPDATE on main after branch edit blocks session_merge
    let open2 = call_tool_in_session(Some(&db), &s, "session_open", json!({}));
    assert!(!open2.is_error);
    let u2 = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_query",
        json!({ "sql": "UPDATE items SET val = 'from_branch_2' WHERE id = 1" }),
    );
    assert!(!u2.is_error);
    db.execute("REVOKE UPDATE ON items FROM agent_c").unwrap();
    let denied = call_tool_in_session(Some(&db), &s, "session_merge", json!({}));
    assert!(denied.is_error);
    assert_eq!(denied.payload["code"], "permission_or_missing");
    let _ = call_tool_in_session(Some(&db), &s, "session_close", json!({}));
}

#[test]
fn durable_bm25_hybrid_graph_and_embed_tools_persist_across_reopen_and_isolate_databases() {
    let dir = tempfile::tempdir().unwrap();
    let n1 = Uuid::new_v4();
    let n2 = Uuid::new_v4();
    let n3 = Uuid::new_v4();

    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        db.execute("CREATE ROLE rag_agent LOGIN").unwrap();
        db.execute("GRANT CREATE, USAGE ON SCHEMA public TO rag_agent").unwrap();
        let s = Arc::new(McpSession::new(Some("rag_agent")));

        let idx = call_tool_in_session(
            Some(&db),
            &s,
            "heliosdb_bm25_index",
            json!({
                "name": "docs_idx",
                "documents": [
                    { "doc_id": 10, "text": "durable storage rocksdb wal" },
                    { "doc_id": 20, "text": "network socket buffer" }
                ]
            }),
        );
        assert!(!idx.is_error, "bm25_index failed: {:?}", idx.payload);

        let emb = call_tool_in_session(
            Some(&db),
            &s,
            "heliosdb_embed_and_store",
            json!({
                "index_name": "docs_idx",
                "doc_id": 30,
                "text": "durable rocksdb snapshot checkpoint"
            }),
        );
        assert!(!emb.is_error, "embed_and_store failed: {:?}", emb.payload);

        for (from, to) in [(n1, n2), (n2, n3)] {
            let edge = call_tool_in_session(
                Some(&db),
                &s,
                "heliosdb_graph_add_edge",
                json!({
                    "from": from.to_string(),
                    "to": to.to_string(),
                    "label": "calls",
                    "weight": 1.5
                }),
            );
            assert!(!edge.is_error, "graph_add_edge failed: {:?}", edge.payload);
        }
    }

    // Separate in-memory database must NOT see dir's BM25 index or graph edges
    {
        let other_db = EmbeddedDatabase::new_in_memory().unwrap();
        other_db.execute("CREATE ROLE rag_agent LOGIN").unwrap();
        let s_other = Arc::new(McpSession::new(Some("rag_agent")));
        let miss = call_tool_in_session(
            Some(&other_db),
            &s_other,
            "heliosdb_hybrid_search",
            json!({ "index_name": "docs_idx", "query_text": "rocksdb" }),
        );
        assert!(miss.is_error, "other_db must not see docs_idx: {:?}", miss.payload);

        let no_path = call_tool_in_session(
            Some(&other_db),
            &s_other,
            "heliosdb_graph_path",
            json!({ "from": n1.to_string(), "to": n3.to_string(), "edge_label": "calls" }),
        );
        // Either table missing/permission error for ungranted role or path_found=false
        assert!(
            no_path.is_error || no_path.payload["path_found"] == json!(false),
            "other_db must not see graph edges: {:?}",
            no_path.payload
        );
    }

    // Reopen original database from disk and verify BM25 + embed_and_store + graph survive
    {
        let reopened = EmbeddedDatabase::new(dir.path()).unwrap();
        let s = Arc::new(McpSession::new(Some("rag_agent")));

        let search = call_tool_in_session(
            Some(&reopened),
            &s,
            "heliosdb_hybrid_search",
            json!({
                "index_name": "docs_idx",
                "query_text": "durable rocksdb",
                "fusion": "rrf",
                "limit": 5
            }),
        );
        assert!(
            !search.is_error,
            "hybrid_search after reopen failed: {:?}",
            search.payload
        );
        let hits = search.payload["results"].as_array().unwrap();
        assert!(hits.len() >= 2, "expected persisted BM25 hits, got {hits:?}");

        let trav = call_tool_in_session(
            Some(&reopened),
            &s,
            "heliosdb_graph_traverse",
            json!({ "start": n1.to_string(), "edge_label": "calls", "depth": 4 }),
        );
        assert!(!trav.is_error, "graph_traverse after reopen failed: {:?}", trav.payload);
        assert!(trav.payload["rows"].as_array().unwrap().len() >= 3);

        let path = call_tool_in_session(
            Some(&reopened),
            &s,
            "heliosdb_graph_path",
            json!({
                "from": n1.to_string(),
                "to": n3.to_string(),
                "algorithm": "dijkstra",
                "edge_label": "calls"
            }),
        );
        assert!(!path.is_error, "graph_path after reopen failed: {:?}", path.payload);
        assert_eq!(path.payload["hops"], json!(2));
    }
}

#[test]
fn caps_sliding_window_rate_limit_and_statement_timeout_clamp() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE limited_agent LOGIN").unwrap();
    db.execute("CREATE TABLE nums (id INT PRIMARY KEY, payload TEXT)")
        .unwrap();
    for i in 1..=10 {
        db.execute(&format!("INSERT INTO nums VALUES ({i}, 'row-payload-{i:04}')"))
            .unwrap();
    }
    db.execute("GRANT SELECT ON nums TO limited_agent").unwrap();

    // 1. Byte cap + row cap + statement timeout clamp
    let s_caps = Arc::new(
        McpSession::new(Some("limited_agent"))
            .with_caps(Caps {
                max_rows: 5,
                max_bytes: 60,
            })
            .with_statement_timeout_ms(250)
            .with_limits(SessionLimits {
                max_calls: Some(10),
                max_concurrent: Some(2),
            }),
    );
    let capped = call_tool_in_session(
        Some(&db),
        &s_caps,
        "heliosdb_query",
        json!({ "sql": "SELECT id, payload FROM nums ORDER BY id" }),
    );
    assert!(!capped.is_error, "{:?}", capped.payload);
    assert_eq!(capped.payload["truncated"], json!(true));
    assert!(capped.payload["rows"].as_array().unwrap().len() < 5);
    assert!(capped.payload["continuation"].is_string());

    // Agent attempts `SET statement_timeout = 0` (unlimited): next call re-clamps to 250ms!
    let _ = call_tool_in_session(
        Some(&db),
        &s_caps,
        "heliosdb_query",
        json!({ "sql": "SET statement_timeout = 0" }),
    );
    let shown = call_tool_in_session(
        Some(&db),
        &s_caps,
        "heliosdb_query",
        json!({ "sql": "SHOW statement_timeout" }),
    );
    assert!(!shown.is_error, "{:?}", shown.payload);
    assert!(
        shown.payload["rows"].to_string().contains("250ms"),
        "expected clamped 250ms timeout, got {}",
        shown.payload
    );

    // 2. Session sliding-window rate limit returns SQLSTATE 53400 + retry hint
    let s_rate = Arc::new(McpSession::new(Some("limited_agent")).with_rate_limit(2, Duration::from_millis(120)));
    assert!(!call_tool_in_session(Some(&db), &s_rate, "heliosdb_query", json!({ "sql": "SELECT 1" })).is_error);
    assert!(!call_tool_in_session(Some(&db), &s_rate, "heliosdb_query", json!({ "sql": "SELECT 1" })).is_error);
    let over = call_tool_in_session(Some(&db), &s_rate, "heliosdb_query", json!({ "sql": "SELECT 1" }));
    assert!(over.is_error);
    assert_eq!(over.payload["code"], "rate_limit");
    assert_eq!(over.payload["sqlstate"], "53400");
    assert!(over.payload["retry_after_ms"].as_u64().unwrap_or(0) >= 1);

    std::thread::sleep(Duration::from_millis(135));
    assert!(!call_tool_in_session(Some(&db), &s_rate, "heliosdb_query", json!({ "sql": "SELECT 1" })).is_error);

    // 3. Per-role shared rate budget across distinct sessions
    set_role_limits(
        db.storage.instance_id(),
        "limited_agent",
        RoleLimits {
            max_statements: Some(2),
            window: Duration::from_millis(150),
            max_concurrent: Some(2),
        },
    );
    let s1 = Arc::new(McpSession::new(Some("limited_agent")));
    let s2 = Arc::new(McpSession::new(Some("limited_agent")));
    assert!(!call_tool_in_session(Some(&db), &s1, "heliosdb_query", json!({ "sql": "SELECT 1" })).is_error);
    assert!(!call_tool_in_session(Some(&db), &s2, "heliosdb_query", json!({ "sql": "SELECT 1" })).is_error);
    let shared_over = call_tool_in_session(Some(&db), &s1, "heliosdb_query", json!({ "sql": "SELECT 1" }));
    assert!(shared_over.is_error);
    assert_eq!(shared_over.payload["sqlstate"], "53400");
    clear_role_limits(db.storage.instance_id(), "limited_agent");
}

#[test]
fn auto_session_branch_max_live_branches_and_expiry_and_rls_durable_tools() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE auto_agent LOGIN").unwrap();
    db.execute("CREATE ROLE other_agent LOGIN").unwrap();
    db.execute("CREATE TABLE notes (id INT PRIMARY KEY, txt TEXT)").unwrap();
    db.execute("GRANT SELECT, INSERT ON notes TO auto_agent").unwrap();

    // 1. session_branch = "auto" opens a branch on first tool call and max_branches_per_role caps live branches
    let s_auto_1 = Arc::new(
        McpSession::new(Some("auto_agent"))
            .with_auto_session_branch(true)
            .with_max_branches_per_role(1),
    );
    let w = call_tool_in_session(
        Some(&db),
        &s_auto_1,
        "heliosdb_insert",
        json!({ "table": "notes", "rows": [{ "id": 1, "txt": "isolated" }] }),
    );
    assert!(!w.is_error, "{:?}", w.payload);
    assert!(w.payload["branch"].as_str().unwrap().starts_with("_mcp_"));
    assert_eq!(db.query("SELECT * FROM notes", &[]).unwrap().len(), 0);

    // Second session of same role exceeds max_branches_per_role = 1 (53400)
    let s_auto_2 = Arc::new(McpSession::new(Some("auto_agent")).with_max_branches_per_role(1));
    let over_quota = call_tool_in_session(Some(&db), &s_auto_2, "session_open", json!({}));
    assert!(over_quota.is_error);
    assert_eq!(over_quota.payload["code"], "branch_limit");
    assert_eq!(over_quota.payload["sqlstate"], "53400");

    // Closing s_auto_1 frees the slot; short TTL branch expires and frees quota too
    let _ = call_tool_in_session(Some(&db), &s_auto_1, "session_close", json!({}));
    let short_open = call_tool_in_session(Some(&db), &s_auto_2, "session_open", json!({ "expires_in_ms": 25 }));
    assert!(!short_open.is_error, "{:?}", short_open.payload);
    std::thread::sleep(Duration::from_millis(40));

    let s_auto_3 = Arc::new(McpSession::new(Some("auto_agent")).with_max_branches_per_role(1));
    let after_expiry = call_tool_in_session(Some(&db), &s_auto_3, "session_open", json!({}));
    assert!(
        !after_expiry.is_error,
        "expired branch must be swept so new branch opens: {:?}",
        after_expiry.payload
    );
    let _ = call_tool_in_session(Some(&db), &s_auto_3, "session_close", json!({}));

    // 2. Durable BM25 obeys RLS policies when bootstrapped by operator
    bootstrap_durable_tables(&db).unwrap();
    db.execute("ALTER TABLE _helios_mcp_bm25_docs ENABLE ROW LEVEL SECURITY")
        .unwrap();
    db.execute(
        "CREATE POLICY mcp_bm25_rls ON _helios_mcp_bm25_docs \
         USING (owner_role = current_user) WITH CHECK (owner_role = current_user)",
    )
    .unwrap();
    db.execute("GRANT SELECT, INSERT, DELETE ON _helios_mcp_bm25_docs TO auto_agent")
        .unwrap();
    db.execute("GRANT SELECT, INSERT, DELETE ON _helios_mcp_bm25_docs TO other_agent")
        .unwrap();

    let s_a = Arc::new(McpSession::new(Some("auto_agent")));
    let s_b = Arc::new(McpSession::new(Some("other_agent")));
    let _ = call_tool_in_session(
        Some(&db),
        &s_a,
        "heliosdb_embed_and_store",
        json!({ "index_name": "shared_idx", "doc_id": 1, "text": "secret alpha project" }),
    );
    let _ = call_tool_in_session(
        Some(&db),
        &s_b,
        "heliosdb_embed_and_store",
        json!({ "index_name": "shared_idx", "doc_id": 2, "text": "secret alphaother project" }),
    );

    let res_a = call_tool_in_session(
        Some(&db),
        &s_a,
        "heliosdb_hybrid_search",
        json!({ "index_name": "shared_idx", "query_text": "secret project" }),
    );
    assert!(!res_a.is_error, "{:?}", res_a.payload);
    let ids_a: Vec<u64> = res_a.payload["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["doc_id"].as_u64().unwrap())
        .collect();
    assert_eq!(ids_a, vec![1], "RLS must hide other_agent's doc from auto_agent");
}
