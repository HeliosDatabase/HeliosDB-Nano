#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
//! Conformance tests for libSQL / Hrana v2+v3 HTTP pipeline hardening (`N-P06`).

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use heliosdb_nano::{api::ApiServer, config::ApiConfig, EmbeddedDatabase};
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;
use tower::ServiceExt;

fn test_router(db: Arc<EmbeddedDatabase>) -> axum::Router {
    let addr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = ApiConfig::default();
    cfg.jwt_secret = "test-hrana-v3-secret-key-at-least-32-bytes!".to_string();
    let (server, _) = ApiServer::from_config(addr, Arc::clone(&db), &cfg);
    heliosdb_nano::privileges::request::attach_role_gate(server.into_router(), db)
}

async fn post_pipeline(
    app: &axum::Router,
    uri: &str,
    headers: &[(&str, &str)],
    body: JsonValue,
) -> (StatusCode, JsonValue) {
    let mut builder = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json");
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = builder.body(Body::from(serde_json::to_vec(&body).unwrap())).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    let parsed: JsonValue = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    (status, parsed)
}

#[tokio::test]
async fn hrana_v3_rowid_rows_rw_named_reuse_describe_pragma_and_sqlite_funcs() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let app = test_router(Arc::clone(&db));

    // GET /v3 advertises hrana3
    let resp = app
        .clone()
        .oneshot(Request::builder().method("GET").uri("/v3").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let info: JsonValue =
        serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), 4096).await.unwrap()).unwrap();
    assert!(info["protocols"].as_array().unwrap().iter().any(|p| p == "hrana3"));

    // Create table with AUTOINCREMENT, insert rows, check last_insert_rowid + rows_read/rows_written
    let (st, out) = post_pipeline(
        &app,
        "/v3/pipeline",
        &[],
        json!({
            "requests": [
                {
                    "type": "execute",
                    "stmt": {
                        "sql": "CREATE TABLE notes (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT, doc JSONB)"
                    }
                },
                {
                    "type": "execute",
                    "stmt": {
                        "sql": "INSERT INTO notes (body, doc) VALUES (:b, :d)",
                        "named_args": [
                            { "name": ":b", "value": { "type": "text", "value": "hello" } },
                            { "name": ":d", "value": { "type": "text", "value": "{\"user\":{\"name\":\"alice\"},\"tags\":[\"db\",\"rust\"]}" } }
                        ]
                    }
                },
                {
                    "type": "execute",
                    "stmt": { "sql": "SELECT last_insert_rowid(), typeof(42), typeof(3.5), typeof('hi'), typeof(NULL)" }
                },
                {
                    "type": "execute",
                    "stmt": { "sql": "SELECT json_extract(doc, '$.user.name'), json_extract(doc, '$.tags[1]') FROM notes WHERE body = :x OR body = :x", "named_args": [{ "name": "x", "value": { "type": "text", "value": "hello" } }] }
                },
                {
                    "type": "execute",
                    "stmt": { "sql": "SELECT DATETIME('now', '-1 day') < DATETIME('now')" }
                },
                {
                    "type": "describe",
                    "sql": "SELECT id, body FROM notes WHERE id = :id OR body = :body OR id = :id"
                },
                {
                    "type": "describe",
                    "sql": "PRAGMA table_info(notes)"
                },
                {
                    "type": "execute",
                    "stmt": { "sql": "PRAGMA table_info(notes)" }
                },
                {
                    "type": "open_cursor",
                    "cursor_id": 1
                },
                { "type": "close" }
            ]
        }),
    )
    .await;

    assert_eq!(st, StatusCode::OK, "{out}");
    let r = out["results"].as_array().unwrap();
    // INSERT returned last_insert_rowid as string + rows_written = 1
    assert_eq!(r[1]["type"], "ok", "{out}");
    let ins = &r[1]["response"]["result"];
    assert_eq!(ins["rows_written"], 1, "{ins}");
    assert_eq!(ins["rows_read"], 0, "{ins}");
    assert_eq!(ins["last_insert_rowid"], "1", "{ins}");

    // last_insert_rowid() + typeof()
    assert_eq!(r[2]["type"], "ok", "{out}");
    let fn_row = &r[2]["response"]["result"]["rows"][0];
    assert_eq!(fn_row[0], json!({ "type": "integer", "value": "1" }));
    assert_eq!(fn_row[1], json!({ "type": "text", "value": "integer" }));
    assert_eq!(fn_row[2], json!({ "type": "text", "value": "real" }));
    assert_eq!(fn_row[3], json!({ "type": "text", "value": "text" }));
    assert_eq!(fn_row[4], json!({ "type": "text", "value": "null" }));

    // json_extract + repeated named param reuse
    assert_eq!(r[3]["type"], "ok", "{out}");
    assert_eq!(r[3]["response"]["result"]["rows_read"], 1);
    assert_eq!(r[3]["response"]["result"]["rows_written"], 0);
    let jrow = &r[3]["response"]["result"]["rows"][0];
    assert_eq!(jrow[0], json!({ "type": "text", "value": "alice" }));
    assert_eq!(jrow[1], json!({ "type": "text", "value": "rust" }));

    // DATETIME('now', '-1 day') < DATETIME('now')
    assert_eq!(r[4]["type"], "ok", "{out}");
    assert_eq!(r[4]["response"]["result"]["rows"][0][0], json!({ "type": "integer", "value": "1" }));

    // describe deduplicates repeated :id and preserves named params
    assert_eq!(r[5]["type"], "ok", "{out}");
    let desc = &r[5]["response"]["result"];
    assert_eq!(desc["is_readonly"], true);
    assert_eq!(desc["params"].as_array().unwrap().len(), 2, "{desc}");
    assert_eq!(desc["params"][0]["name"], ":id");
    assert_eq!(desc["params"][1]["name"], ":body");
    assert_eq!(desc["cols"].as_array().unwrap().len(), 2);

    // PRAGMA describe marks readonly + PRAGMA execute returns columns
    assert_eq!(r[6]["response"]["result"]["is_readonly"], true);
    assert_eq!(r[7]["type"], "ok", "{out}");
    assert!(!r[7]["response"]["result"]["rows"].as_array().unwrap().is_empty());

    // Fail-closed open_cursor
    assert_eq!(r[8]["type"], "error", "{out}");
    assert_eq!(r[8]["error"]["code"], "HRANA_UNSUPPORTED");
}

#[tokio::test]
async fn hrana_v3_branch_header_and_concurrent_writers() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE counter_rows (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO counter_rows VALUES (1, 10)").unwrap();
    db.create_branch("preview").unwrap();

    let app = test_router(Arc::clone(&db));

    // Write via X-Helios-Branch header (alias for X-HeliosDB-Branch)
    let (st, br_res) = post_pipeline(
        &app,
        "/v3/pipeline",
        &[("x-helios-branch", "preview")],
        json!({
            "requests": [
                { "type": "execute", "stmt": { "sql": "UPDATE counter_rows SET v = 99 WHERE id = 1" } },
                { "type": "execute", "stmt": { "sql": "SELECT v FROM counter_rows WHERE id = 1" } },
                { "type": "close" }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{br_res}");
    assert_eq!(
        br_res["results"][1]["response"]["result"]["rows"][0][0],
        json!({ "type": "integer", "value": "99" })
    );

    // Main unaffected
    let main_rows = db.query("SELECT v FROM counter_rows WHERE id = 1", &[]).unwrap();
    assert_eq!(main_rows[0].values[0], heliosdb_nano::Value::Int4(10));

    // 16 concurrent HTTP writers in parallel (no SQLite single-writer lock)
    let mut handles = Vec::new();
    for i in 100..116 {
        let app_c = app.clone();
        handles.push(tokio::spawn(async move {
            post_pipeline(
                &app_c,
                "/v3/pipeline",
                &[],
                json!({
                    "requests": [
                        {
                            "type": "execute",
                            "stmt": {
                                "sql": "INSERT INTO counter_rows (id, v) VALUES (?, ?)",
                                "args": [
                                    { "type": "integer", "value": i.to_string() },
                                    { "type": "integer", "value": (i * 2).to_string() }
                                ]
                            }
                        },
                        { "type": "close" }
                    ]
                }),
            )
            .await
        }));
    }
    for h in handles {
        let (st, body) = h.await.unwrap();
        assert_eq!(st, StatusCode::OK, "{body}");
        assert_eq!(body["results"][0]["type"], "ok", "{body}");
    }
    let count_rows = db.query("SELECT COUNT(*) FROM counter_rows", &[]).unwrap();
    assert_eq!(count_rows[0].values[0], heliosdb_nano::Value::Int8(17));
}
