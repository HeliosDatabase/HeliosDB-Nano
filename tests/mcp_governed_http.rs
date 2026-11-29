#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
#![cfg(feature = "mcp-endpoint")]
//! The HTTP MCP mount with `[[mcp.tokens]]`: each bearer token maps to one
//! role, requests run as it, an unmapped token is refused, and a role that
//! may not serve MCP stops the mount from being built. Requests go through
//! `tower::oneshot`, so no port is bound.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use heliosdb_nano::config::{McpConfig, McpRoleConfig, McpTokenConfig};
use heliosdb_nano::mcp::principal::auth_from_config;
use heliosdb_nano::mcp::{mcp_router, McpState};
use heliosdb_nano::EmbeddedDatabase;
use serde_json::{json, Value};
use tower::ServiceExt;

fn database() -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE ROLE agent LOGIN").unwrap();
    db.execute("CREATE ROLE boss LOGIN SUPERUSER").unwrap();
    db.execute("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.execute("INSERT INTO notes VALUES (1, 'n')").unwrap();
    db.execute("CREATE TABLE secret (id INT PRIMARY KEY)").unwrap();
    db.execute("GRANT SELECT ON notes TO agent").unwrap();
    db
}

fn token_file(dir: &tempfile::TempDir, name: &str, token: &str) -> std::path::PathBuf {
    let path = dir.path().join(name);
    std::fs::write(&path, format!("{token}\n")).unwrap();
    path
}

fn config(dir: &tempfile::TempDir, role: &str) -> McpConfig {
    McpConfig {
        tokens: vec![McpTokenConfig {
            token_file: token_file(dir, "agent.token", "tok-agent-1"),
            role: role.to_string(),
        }],
        ..McpConfig::default()
    }
}

async fn call(app: &axum::Router, token: Option<&str>, sql: &str) -> (StatusCode, Value) {
    let body = json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": "heliosdb_query", "arguments": { "sql": sql } }
    });
    let mut req = Request::post("/").header(header::CONTENT_TYPE, "application/json");
    if let Some(t) = token {
        req = req.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    let v: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, v)
}

fn tool_payload(v: &Value) -> (bool, Value) {
    let result = &v["result"];
    let text = result["content"][0]["text"].as_str().unwrap();
    (
        result["isError"].as_bool().unwrap(),
        serde_json::from_str(text).unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_runs_as_its_role_and_an_unmapped_token_is_refused() {
    let db = database();
    let dir = tempfile::tempdir().unwrap();
    let auth = auth_from_config(&db, &config(&dir, "agent")).unwrap().unwrap();
    let app = mcp_router(McpState::new(Arc::clone(&db)).with_auth(auth));

    let (status, v) = call(&app, Some("tok-agent-1"), "SELECT current_user").await;
    assert_eq!(status, StatusCode::OK);
    let (err, payload) = tool_payload(&v);
    assert!(!err, "{payload}");
    assert!(payload["rows"].to_string().contains("agent"), "{payload}");

    let (_, v) = call(&app, Some("tok-agent-1"), "SELECT * FROM secret").await;
    let (err, payload) = tool_payload(&v);
    assert!(err);
    assert_eq!(payload["code"], "permission_or_missing");
    assert!(!payload.to_string().contains("secret"));

    let (status, _) = call(&app, Some("not-a-token"), "SELECT 1").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = call(&app, None, "SELECT 1").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[test]
fn a_role_that_may_not_serve_stops_the_mount() {
    let db = database();
    let dir = tempfile::tempdir().unwrap();
    assert!(auth_from_config(&db, &config(&dir, "boss")).is_err());
    assert!(auth_from_config(&db, &config(&dir, "nobody")).is_err());
    let mut allowed = config(&dir, "boss");
    allowed.allow_superuser = true;
    assert!(auth_from_config(&db, &allowed).unwrap().is_some());

    let mut bad_class = config(&dir, "agent");
    bad_class.roles.insert(
        "agent".into(),
        McpRoleConfig {
            allow: Some(vec!["select".into(), "everything".into()]),
        },
    );
    assert!(auth_from_config(&db, &bad_class).is_err());

    let empty = McpConfig {
        tokens: vec![McpTokenConfig {
            token_file: token_file(&dir, "empty.token", ""),
            role: "agent".into(),
        }],
        ..McpConfig::default()
    };
    assert!(auth_from_config(&db, &empty).is_err());
    assert!(auth_from_config(&db, &McpConfig::default()).unwrap().is_none());
}

#[test]
fn the_mcp_section_parses() {
    let cfg = heliosdb_nano::Config::from_toml_str(
        r#"
[mcp]
allow_superuser = false
allow_batches = true
max_rows = 100
max_calls = 50

[[mcp.tokens]]
token_file = "/run/secrets/agent.token"
role = "agent"

[mcp.role.agent]
allow = ["select", "insert"]
"#,
    )
    .unwrap();
    assert!(cfg.mcp.allow_batches);
    assert_eq!(cfg.mcp.max_rows, Some(100));
    assert_eq!(cfg.mcp.tokens.len(), 1);
    assert_eq!(cfg.mcp.tokens[0].role, "agent");
    assert_eq!(
        cfg.mcp.roles["agent"].allow.as_deref(),
        Some(&["select".to_string(), "insert".to_string()][..])
    );
}
