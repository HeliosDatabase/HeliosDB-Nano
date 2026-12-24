#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Hrana / libSQL `/v2/pipeline` HTTP SQL endpoint and default-build CLI surface tests.

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use heliosdb_nano::{api::ApiServer, config::ApiConfig, EmbeddedDatabase};
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;
use tower::ServiceExt;

fn test_router(db: Arc<EmbeddedDatabase>) -> axum::Router {
    let addr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = ApiConfig::default();
    cfg.jwt_secret = "test-hrana-secret-key-at-least-32-bytes!!".to_string();
    let (server, _) = ApiServer::from_config(addr, Arc::clone(&db), &cfg);
    heliosdb_nano::privileges::request::attach_role_gate(server.into_router(), db)
}

async fn post_pipeline(app: &axum::Router, body: JsonValue) -> (StatusCode, JsonValue) {
    let req = Request::builder()
        .method("POST")
        .uri("/v2/pipeline")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    let parsed: JsonValue = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    (status, parsed)
}

#[tokio::test]
async fn hrana_v2_info_execute_params_store_sql_describe_and_sequence() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let app = test_router(Arc::clone(&db));

    // 1. GET /v2 returns server version and protocols
    let info_resp = app
        .clone()
        .oneshot(Request::builder().method("GET").uri("/v2").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(info_resp.status(), StatusCode::OK);
    let info_json: JsonValue =
        serde_json::from_slice(&axum::body::to_bytes(info_resp.into_body(), 4096).await.unwrap()).unwrap();
    assert!(info_json["protocols"].as_array().unwrap().iter().any(|p| p == "hrana2"));

    // 2. Sequence + store_sql + positional & named execute + blob round-trip + describe + close
    let blob_b64 = BASE64.encode(b"\x00\x01\xfe\xff");
    let (status, out) = post_pipeline(
        &app,
        json!({
            "requests": [
                {
                    "type": "sequence",
                    "sql": "CREATE TABLE items (id INT PRIMARY KEY, name TEXT, price DOUBLE PRECISION, raw BYTEA); INSERT INTO items VALUES (1, 'seed', 9.5, NULL);"
                },
                {
                    "type": "store_sql",
                    "sql_id": 7,
                    "sql": "INSERT INTO items VALUES (?1, :label, ?2, $payload)"
                },
                {
                    "type": "execute",
                    "stmt": {
                        "sql_id": 7,
                        "args": [
                            { "type": "integer", "value": "2" },
                            { "type": "float", "value": 19.75 }
                        ],
                        "named_args": [
                            { "name": ":label", "value": { "type": "text", "value": "widget" } },
                            { "name": "payload", "value": { "type": "blob", "base64": blob_b64 } }
                        ]
                    }
                },
                {
                    "type": "describe",
                    "sql": "SELECT id, name, price, raw FROM items WHERE id >= $1"
                },
                {
                    "type": "execute",
                    "stmt": {
                        "sql": "SELECT id, name, price, raw FROM items ORDER BY id"
                    }
                },
                {
                    "type": "close_sql",
                    "sql_id": 7
                },
                {
                    "type": "close"
                }
            ]
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{out}");
    assert!(out["baton"].is_null(), "close must omit baton: {out}");
    let results = out["results"].as_array().unwrap();
    assert_eq!(results.len(), 7);
    assert_eq!(results[0]["type"], "ok", "{out}");
    assert_eq!(results[0]["response"]["type"], "sequence");
    assert_eq!(results[2]["response"]["result"]["affected_row_count"], 1);
    assert_eq!(results[3]["response"]["type"], "describe");
    assert_eq!(results[3]["response"]["result"]["is_readonly"], true);
    assert_eq!(results[3]["response"]["result"]["cols"].as_array().unwrap().len(), 4);

    let rows = results[4]["response"]["result"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1][0], json!({ "type": "integer", "value": "2" }));
    assert_eq!(rows[1][1], json!({ "type": "text", "value": "widget" }));
    assert_eq!(rows[1][2], json!({ "type": "float", "value": 19.75 }));
    assert_eq!(rows[1][3], json!({ "type": "blob", "base64": blob_b64 }));
}

/// `DELETE … LIMIT` is SQLite's: it changes the rows of its limit and answers
/// its RETURNING.
#[tokio::test]
async fn hrana_v2_delete_with_order_by_and_limit() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE queue (id INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO queue VALUES (1), (2), (3), (4), (5)").unwrap();
    let app = test_router(Arc::clone(&db));
    let (status, out) = post_pipeline(
        &app,
        json!({
            "requests": [
                { "type": "execute", "stmt": { "sql": "DELETE FROM queue ORDER BY id LIMIT 2" } },
                {
                    "type": "execute",
                    "stmt": {
                        "sql": "DELETE FROM queue WHERE id > ? RETURNING id ORDER BY id DESC LIMIT ?",
                        "args": [{ "type": "integer", "value": "0" }, { "type": "integer", "value": "1" }]
                    }
                },
                { "type": "execute", "stmt": { "sql": "DELETE FROM queue RETURNING id ORDER BY id LIMIT 1" } },
                { "type": "close" }
            ]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(
        out["results"][0]["response"]["result"]["affected_row_count"], 2,
        "{out}"
    );
    for (at, id) in [(1, "5"), (2, "3")] {
        let result = &out["results"][at]["response"]["result"];
        assert_eq!(result["cols"][0]["name"], "id", "{out}");
        assert_eq!(result["rows"], json!([[{ "type": "integer", "value": id }]]), "{out}");
    }
    let rows = db.query("SELECT id FROM queue", &[]).unwrap();
    assert_eq!(rows.len(), 1);
}

#[tokio::test]
async fn hrana_v2_stateful_baton_transactions_batch_conditions_and_anti_replay() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE accounts (id INT PRIMARY KEY, bal INT)")
        .unwrap();
    db.execute("INSERT INTO accounts VALUES (1, 100)").unwrap();
    let app = test_router(Arc::clone(&db));

    // Round-trip 1: BEGIN + UPDATE (keep baton open!)
    let (s1, r1) = post_pipeline(
        &app,
        json!({
            "requests": [
                { "type": "execute", "stmt": { "sql": "BEGIN" } },
                { "type": "get_autocommit" },
                { "type": "execute", "stmt": { "sql": "UPDATE accounts SET bal = 250 WHERE id = 1" } }
            ]
        }),
    )
    .await;
    assert_eq!(s1, StatusCode::OK, "{r1}");
    let baton1 = r1["baton"].as_str().expect("baton issued").to_string();
    assert_eq!(r1["results"][1]["response"]["is_autocommit"], false);

    // Outside the baton's transaction, balance is still 100 (MVCC isolation!)
    let outside = db.query("SELECT bal FROM accounts WHERE id = 1", &[]).unwrap();
    assert_eq!(outside[0].values[0], heliosdb_nano::Value::Int4(100));

    // Round-trip 2: Conditional batch + COMMIT + close using baton1
    let (s2, r2) = post_pipeline(
        &app,
        json!({
            "baton": baton1,
            "requests": [
                {
                    "type": "batch",
                    "batch": {
                        "steps": [
                            { "stmt": { "sql": "SELECT bal FROM accounts WHERE id = 1" } },
                            {
                                "condition": { "type": "not", "cond": { "type": "is_autocommit" } },
                                "stmt": { "sql": "COMMIT" }
                            },
                            {
                                "condition": { "type": "error", "step": 0 },
                                "stmt": { "sql": "UPDATE accounts SET bal = -999 WHERE id = 1" }
                            }
                        ]
                    }
                },
                { "type": "get_autocommit" },
                { "type": "close" }
            ]
        }),
    )
    .await;
    assert_eq!(s2, StatusCode::OK, "{r2}");
    let step_results = r2["results"][0]["response"]["result"]["step_results"]
        .as_array()
        .unwrap();
    assert_eq!(
        step_results[0]["rows"][0][0],
        json!({ "type": "integer", "value": "250" })
    );
    assert!(step_results[2].is_null(), "skipped step must be null");
    assert_eq!(r2["results"][1]["response"]["is_autocommit"], true);

    // Committed balance is now 250!
    let committed = db.query("SELECT bal FROM accounts WHERE id = 1", &[]).unwrap();
    assert_eq!(committed[0].values[0], heliosdb_nano::Value::Int4(250));

    // Replaying consumed baton1 is rejected (400 Bad Request)
    let (s_replay, _) = post_pipeline(
        &app,
        json!({
            "baton": baton1,
            "requests": [{ "type": "get_autocommit" }]
        }),
    )
    .await;
    assert_eq!(s_replay, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn hrana_v2_enforces_role_grants_rls_and_cross_role_baton_isolation() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE ROLE alice LOGIN").unwrap();
    db.execute("CREATE ROLE bob LOGIN").unwrap();
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT, secret TEXT)")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (1, 'alice', 'a_only'), (2, 'bob', 'b_only')")
        .unwrap();
    db.execute("ALTER TABLE docs ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("ALTER TABLE docs FORCE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY own_docs ON docs FOR SELECT USING (owner = current_user)")
        .unwrap();
    db.execute("GRANT SELECT ON docs TO alice").unwrap();
    // `bob` has NO SELECT grant on `docs`!

    let app = test_router(Arc::clone(&db));

    // Alice sees only row 1 via RLS and gets a baton
    let (s_alice, r_alice) = heliosdb_nano::privileges::request::scope(
        Some("alice"),
        post_pipeline(
            &app,
            json!({
                "requests": [
                    { "type": "execute", "stmt": { "sql": "SELECT id, secret FROM docs ORDER BY id" } }
                ]
            }),
        ),
    )
    .await;
    assert_eq!(s_alice, StatusCode::OK, "{r_alice}");
    let alice_rows = r_alice["results"][0]["response"]["result"]["rows"].as_array().unwrap();
    assert_eq!(alice_rows.len(), 1);
    assert_eq!(alice_rows[0][1], json!({ "type": "text", "value": "a_only" }));
    let alice_baton = r_alice["baton"].as_str().unwrap().to_string();

    // Bob cannot hijack Alice's baton -> 403 Forbidden
    let (s_hijack, _) = heliosdb_nano::privileges::request::scope(
        Some("bob"),
        post_pipeline(
            &app,
            json!({
                "baton": alice_baton,
                "requests": [{ "type": "get_autocommit" }]
            }),
        ),
    )
    .await;
    assert_eq!(s_hijack, StatusCode::FORBIDDEN);

    // Bob running SELECT on `docs` without grant gets SQLSTATE 42501 inside Hrana stream result
    let (s_bob, r_bob) = heliosdb_nano::privileges::request::scope(
        Some("bob"),
        post_pipeline(
            &app,
            json!({
                "requests": [
                    { "type": "execute", "stmt": { "sql": "SELECT * FROM docs" } },
                    { "type": "close" }
                ]
            }),
        ),
    )
    .await;
    assert_eq!(s_bob, StatusCode::OK, "{r_bob}");
    assert_eq!(r_bob["results"][0]["type"], "error");
    assert_eq!(r_bob["results"][0]["error"]["code"], "42501");
}

#[test]
fn default_build_exposes_mcp_serve_and_code_graph_hook_cli_flags() {
    use std::io::Write;
    use std::process::{Command, Stdio};

    let bin = env!("CARGO_BIN_EXE_heliosdb-nano");
    let dir = tempfile::tempdir().unwrap();
    let db_dir = dir.path().join("mcp-db");
    let cfg_path = dir.path().join("heliosdb.toml");
    std::fs::write(
        &cfg_path,
        "[server]\nlisten_addr = \"127.0.0.1\"\n[storage]\nwal_enabled = true\n",
    )
    .unwrap();

    // Create `agent_reader` role first so `mcp serve --role agent_reader` succeeds cleanly
    {
        let db = EmbeddedDatabase::new(&db_dir).unwrap();
        db.execute("CREATE ROLE agent_reader LOGIN").unwrap();
    }

    // Exercise `heliosdb-nano mcp serve --data-dir ... --role ... --config ...` over stdio (pure JSON-RPC on stdout!)
    let mut child = Command::new(bin)
        .args([
            "mcp",
            "serve",
            "--data-dir",
            db_dir.to_str().unwrap(),
            "--role",
            "agent_reader",
            "--config",
            cfg_path.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let stdin = child.stdin.as_mut().unwrap();
        writeln!(
            stdin,
            r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{"protocolVersion":"2024-11-05","capabilities":{{}},"clientInfo":{{"name":"test","version":"1.0"}}}}}}"#
        )
        .unwrap();
    }
    drop(child.stdin.take());
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let stdout_str = String::from_utf8(out.stdout).unwrap();
    for line in stdout_str.lines() {
        let parsed: JsonValue = serde_json::from_str(line).expect("stdout must contain only JSON-RPC");
        assert_eq!(parsed["jsonrpc"], "2.0");
    }

    // Exercise `heliosdb-nano code-graph hook --data-dir ... --repo-root ... --source-table ...`
    let repo_dir = dir.path().join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::write(repo_dir.join("lib.rs"), "pub fn add(a: i32, b: i32) -> i32 { a + b }\n").unwrap();
    let cg_dir = dir.path().join("cg-db");
    let mut hook = Command::new(bin)
        .args([
            "code-graph",
            "hook",
            "--data-dir",
            cg_dir.to_str().unwrap(),
            "--repo-root",
            repo_dir.to_str().unwrap(),
            "--source-table",
            "src_files",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let stdin = hook.stdin.as_mut().unwrap();
        writeln!(stdin, "lib.rs").unwrap();
    }
    drop(hook.stdin.take());
    let hook_out = hook.wait_with_output().unwrap();
    assert!(
        hook_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&hook_out.stderr)
    );
}
