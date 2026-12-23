//! HTTP E2E verification for `OADS-010` AgentWASM bounded pure-Rust sandbox
//! when `--features agent-wasm` is enabled.

#![cfg(feature = "agent-wasm")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
};
use heliosdb_nano::{api::ApiServer, Config, EmbeddedDatabase};
use tower::ServiceExt;

const ADD_WASM_HEX: &str = "0061736d0100000001070160027f7f017f030201000707010361646400000a09010700200020016a0b";
const SPIN_WASM_HEX: &str = "0061736d0100000001040160000003020100070801047370696e00000a0901070003400c000b0b";
const IMPORT_WASM_HEX: &str = "0061736d01000000020100";

async fn post_json(app: &axum::Router, uri: &str, body: serde_json::Value) -> (StatusCode, serde_json::Value) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let st = resp.status();
    let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    (
        st,
        serde_json::from_slice(&bytes).unwrap_or_else(|_| serde_json::json!({})),
    )
}

#[tokio::test]
async fn agent_wasm_bounded_sandbox_http_e2e() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(dir.path().to_path_buf());
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
    let app = ApiServer::new("127.0.0.1:0".parse().unwrap(), db).into_router();

    // 1. Register & execute add(19, 23) -> 42.
    let (st, reg) = post_json(
        &app,
        "/v1/agentwasm/functions",
        serde_json::json!({"name": "add_fn", "wasm_hex": ADD_WASM_HEX, "fuel_limit": 100}),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(reg["runtime_enabled"], true);

    let (st, exec_ok) = post_json(
        &app,
        "/v1/agentwasm/functions/add_fn/exec",
        serde_json::json!({"entry": "add", "args": [19, 23]}),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(exec_ok["result"], 42);
    assert_eq!(exec_ok["sandbox"], "pure_rust_wasm_v1");
    assert!(exec_ok["fuel_used"].as_u64().unwrap() > 0);

    // 2. Infinite loop exhausts fuel -> 403/AW001.
    let (st, _) = post_json(
        &app,
        "/v1/agentwasm/functions",
        serde_json::json!({"name": "spin_fn", "wasm_hex": SPIN_WASM_HEX, "fuel_limit": 20}),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, spin_err) = post_json(
        &app,
        "/v1/agentwasm/functions/spin_fn/exec",
        serde_json::json!({"entry": "spin", "args": []}),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(spin_err["code"], "AW001");

    // 3. Import section refused -> 403/AW001.
    let (st, _) = post_json(
        &app,
        "/v1/agentwasm/functions",
        serde_json::json!({"name": "imp_fn", "wasm_hex": IMPORT_WASM_HEX, "fuel_limit": 50}),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, imp_err) = post_json(&app, "/v1/agentwasm/functions/imp_fn/exec", serde_json::json!({})).await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(imp_err["code"], "AW001");
}
