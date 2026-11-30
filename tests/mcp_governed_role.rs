#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
#![cfg(feature = "mcp-endpoint")]
//! An MCP session bound to a role: every tool runs its SQL as that role
//! (grants, row-level security, `current_user`), the tools that work past the
//! gates are refused, the statement-class policy and the caps apply, and the
//! result cache never serves one principal's answer to another.

use std::sync::Arc;

use heliosdb_nano::mcp::governed::{Caps, StatementPolicy};
use heliosdb_nano::mcp::{call_tool, call_tool_in_session, check_role, McpSession, SessionLimits};
use heliosdb_nano::EmbeddedDatabase;
use serde_json::{json, Value as JsonValue};

fn db() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE agent LOGIN").unwrap();
    db.execute("CREATE ROLE other LOGIN").unwrap();
    db.execute("CREATE ROLE nologin").unwrap();
    db.execute("CREATE ROLE boss LOGIN SUPERUSER").unwrap();
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT)")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (1, 'agent'), (2, 'agent'), (3, 'other')")
        .unwrap();
    db.execute("ALTER TABLE docs ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY own ON docs USING (owner = current_user)")
        .unwrap();
    db.execute("GRANT SELECT ON docs TO agent").unwrap();
    db.execute("GRANT SELECT ON docs TO other").unwrap();
    db.execute("CREATE TABLE secret (id INT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.execute("INSERT INTO secret VALUES (1, 'classified')").unwrap();
    db
}

fn session(role: &str) -> Arc<McpSession> {
    Arc::new(McpSession::new(Some(role)))
}

fn ids(payload: &JsonValue) -> Vec<i64> {
    let mut out: Vec<i64> = payload["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let v = r.as_object().map_or(r, |o| o.values().next().unwrap());
            let v = v.as_array().map_or(v, |a| &a[0]);
            v.as_i64().unwrap()
        })
        .collect();
    out.sort_unstable();
    out
}

#[test]
fn the_role_must_exist_log_in_and_not_be_a_superuser() {
    let db = db();
    assert!(check_role(&db, "agent", false).is_ok());
    assert_eq!(check_role(&db, "nobody", false).unwrap_err().code, "role_refused");
    assert_eq!(check_role(&db, "nologin", false).unwrap_err().code, "role_refused");
    assert_eq!(check_role(&db, "boss", false).unwrap_err().code, "role_refused");
    assert!(check_role(&db, "boss", true).is_ok());
    assert!(check_role(&db, "", false).is_err());
}

#[test]
fn a_role_without_a_grant_cannot_read_through_any_tool_and_existence_is_not_revealed() {
    let db = db();
    let s = session("agent");
    let forbidden = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_query",
        json!({ "sql": "SELECT * FROM secret" }),
    );
    assert!(forbidden.is_error, "{:?}", forbidden.payload);
    assert!(!forbidden.payload.to_string().contains("secret"));
    let missing = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_query",
        json!({ "sql": "SELECT * FROM nothing_here" }),
    );
    assert!(missing.is_error);
    assert_eq!(forbidden.payload["error"], missing.payload["error"]);
    assert_eq!(forbidden.payload["code"], missing.payload["code"]);

    let schema = call_tool_in_session(Some(&db), &s, "heliosdb_schema", json!({ "table": "secret" }));
    assert!(schema.is_error);
    assert!(!schema.payload.to_string().contains("body"));

    let tt = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_time_travel",
        json!({ "sql": "SELECT * FROM secret", "timestamp": "2100-01-01T00:00:00Z" }),
    );
    assert!(tt.is_error);

    let list = call_tool_in_session(Some(&db), &s, "heliosdb_list_tables", json!({}));
    assert!(!list.is_error, "{:?}", list.payload);
    let tables: Vec<&str> = list.payload["tables"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t.as_str().unwrap())
        .collect();
    assert!(tables.contains(&"docs"), "{tables:?}");
    assert!(!tables.contains(&"secret"), "{tables:?}");

    let ins = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_insert",
        json!({ "table": "secret", "rows": [{ "id": 9, "body": "x" }] }),
    );
    assert!(ins.is_error);
    assert_eq!(db.query("SELECT id FROM secret", &[]).unwrap().len(), 1);
}

#[test]
fn current_user_is_the_role_and_the_policy_filters_tool_results() {
    let db = db();
    let r = call_tool_in_session(
        Some(&db),
        &session("agent"),
        "heliosdb_query",
        json!({ "sql": "SELECT current_user" }),
    );
    assert!(!r.is_error, "{:?}", r.payload);
    assert!(r.payload["rows"].to_string().contains("agent"), "{}", r.payload);

    let a = call_tool_in_session(
        Some(&db),
        &session("agent"),
        "heliosdb_query",
        json!({ "sql": "SELECT id FROM docs" }),
    );
    assert!(!a.is_error, "{:?}", a.payload);
    assert_eq!(ids(&a.payload), vec![1, 2]);
    let o = call_tool_in_session(
        Some(&db),
        &session("other"),
        "heliosdb_query",
        json!({ "sql": "SELECT id FROM docs" }),
    );
    assert!(!o.is_error, "{:?}", o.payload);
    assert_eq!(ids(&o.payload), vec![3]);
}

#[test]
fn the_result_cache_does_not_cross_principals() {
    let db = db();
    let args = json!({ "sql": "SELECT id FROM docs" });
    // The unbound (embedded) caller sees every row and may populate the cache.
    let all = call_tool(Some(&db), "heliosdb_query", args.clone());
    assert!(!all.is_error);
    assert_eq!(ids(&all.payload), vec![1, 2, 3]);
    let a = call_tool_in_session(Some(&db), &session("agent"), "heliosdb_query", args.clone());
    assert_eq!(ids(&a.payload), vec![1, 2]);
    let o = call_tool_in_session(Some(&db), &session("other"), "heliosdb_query", args.clone());
    assert_eq!(ids(&o.payload), vec![3]);
    let secret = json!({ "sql": "SELECT * FROM secret" });
    assert!(!call_tool(Some(&db), "heliosdb_query", secret.clone()).is_error);
    assert!(call_tool_in_session(Some(&db), &session("agent"), "heliosdb_query", secret).is_error);
}

#[test]
fn tools_that_work_past_the_gates_are_refused() {
    // BM25 and graph tools are now SQL-backed when `db` is supplied (so they
    // fail with 42501 when the role lacks CREATE/INSERT privileges); raw
    // ungoverned branch tools remain refused in favour of `session_*` tools.
    let db = db();
    let s = session("agent");
    for (tool, args) in [
        ("heliosdb_branch_create", json!({ "name": "b1" })),
        ("heliosdb_branch_drop", json!({ "name": "b1" })),
        ("heliosdb_branch_list", json!({})),
        ("heliosdb_branch_merge", json!({ "source": "b1" })),
        ("heliosdb_branch_diff", json!({ "source": "b1" })),
    ] {
        let r = call_tool_in_session(Some(&db), &s, tool, args);
        assert!(r.is_error, "{tool}");
        assert_eq!(r.payload["code"], "tool_unavailable", "{tool}");
    }
    for (tool, args) in [
        ("heliosdb_bm25_index", json!({ "name": "i", "documents": [] })),
        (
            "heliosdb_graph_add_edge",
            json!({
                "from": "00000000-0000-0000-0000-000000000001",
                "to": "00000000-0000-0000-0000-000000000002"
            }),
        ),
    ] {
        let r = call_tool_in_session(Some(&db), &s, tool, args);
        assert!(r.is_error, "{tool}");
        assert_eq!(r.payload["code"], "permission_or_missing", "{tool}");
    }
}

#[test]
fn a_dropped_role_stops_serving() {
    let db = db();
    let s = session("other");
    assert!(!call_tool_in_session(Some(&db), &s, "heliosdb_query", json!({ "sql": "SELECT 1" })).is_error);
    db.execute("REVOKE SELECT ON docs FROM other").unwrap();
    db.execute("DROP ROLE other").unwrap();
    let r = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_query",
        json!({ "sql": "SELECT * FROM secret" }),
    );
    assert!(r.is_error);
    assert_eq!(r.payload["code"], "role_refused");
}

#[test]
fn the_statement_class_policy_applies() {
    let db = db();
    db.execute("GRANT INSERT ON docs TO agent").unwrap();
    let s = Arc::new(McpSession::new(Some("agent")).with_policy(StatementPolicy::with_classes(["select"])));
    let r = call_tool_in_session(
        Some(&db),
        &s,
        "heliosdb_query",
        json!({ "sql": "INSERT INTO docs VALUES (7, 'agent')" }),
    );
    assert!(r.is_error);
    assert_eq!(r.payload["code"], "class_refused");
    assert!(!call_tool_in_session(Some(&db), &s, "heliosdb_query", json!({ "sql": "SELECT 1" })).is_error);
}

#[test]
fn row_and_call_caps() {
    let db = db();
    let s = Arc::new(
        McpSession::new(Some("agent"))
            .with_caps(Caps {
                max_rows: 1,
                max_bytes: 1 << 20,
            })
            .with_limits(SessionLimits {
                max_calls: Some(2),
                max_concurrent: None,
            }),
    );
    let r = call_tool_in_session(Some(&db), &s, "heliosdb_query", json!({ "sql": "SELECT id FROM docs" }));
    assert!(!r.is_error, "{:?}", r.payload);
    assert_eq!(r.payload["truncated"], true);
    assert_eq!(r.payload["rows"].as_array().unwrap().len(), 1);
    assert!(r.payload["continuation"].is_string());
    assert!(!call_tool_in_session(Some(&db), &s, "heliosdb_query", json!({ "sql": "SELECT 1" })).is_error);
    let over = call_tool_in_session(Some(&db), &s, "heliosdb_query", json!({ "sql": "SELECT 1" }));
    assert_eq!(over.payload["code"], "call_limit");
    assert_eq!(over.payload["sqlstate_class"], "53");
}
