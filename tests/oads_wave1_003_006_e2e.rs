//! End-to-end tests for OADS Wave 1 (`OADS-003` TrustTags, `OADS-004` CtxQL,
//! `OADS-005` OCB `.mind`, `OADS-006` PolySpec) across SQL, HTTP, RocksDB reload,
//! and canonical error codes (`TT001`, `CX001`, `PS001`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
};
use heliosdb_nano::{api::ApiServer, Config, EmbeddedDatabase, Value};
use tower::ServiceExt;

fn open_temp_db(path: &std::path::Path) -> Arc<EmbeddedDatabase> {
    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(path.to_path_buf());
    Arc::new(EmbeddedDatabase::with_config(cfg).unwrap())
}

async fn req_json(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let req = match body {
        Some(v) => Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(v.to_string()))
            .unwrap(),
        None => Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::empty())
            .unwrap(),
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 4 * 1024 * 1024).await.unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or_else(|_| serde_json::json!({}));
    (status, json)
}

#[tokio::test]
async fn oads_wave1_003_006_full_stack_and_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_temp_db(dir.path());
    db.execute("CREATE TABLE kb_docs (id INT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.execute("INSERT INTO kb_docs VALUES (1, 'alpha policy doc'), (2, 'beta incident note')")
        .unwrap();

    let app = ApiServer::new("127.0.0.1:0".parse().unwrap(), Arc::clone(&db)).into_router();

    // Catalog lists all 20 standards.
    let (st, cat) = req_json(&app, "GET", "/v1/oads/standards", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cat["count"], 20);
    assert!(cat.to_string().contains("OADS-020"));

    // OADS-003 TrustTags: SQL + HTTP + TT001 403 + signed envelope verify.
    db.execute("CREATE TAINT POLICY deny_web DENY MASK 8 ON payments, secrets")
        .unwrap();
    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/trusttags/check",
        Some(serde_json::json!({"session_mask": 8, "table": "payments"})),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, deny_body) = req_json(
        &app,
        "POST",
        "/v1/trusttags/check",
        Some(serde_json::json!({"session_mask": 8, "table": "secrets"})),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(deny_body["code"], "TT001");
    let (st, allow_body) = req_json(
        &app,
        "POST",
        "/v1/trusttags/check",
        Some(serde_json::json!({"session_mask": 1, "table": "payments"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(allow_body["allowed"], true);

    let (st, signed) = req_json(
        &app,
        "POST",
        "/v1/trusttags/envelope",
        Some(serde_json::json!({"action": "sign", "session_id": "s1", "mask": 8, "sources": ["web:1"]})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let hdr = signed["header"].as_str().unwrap().to_string();
    let (st, verified) = req_json(
        &app,
        "POST",
        "/v1/trusttags/envelope",
        Some(serde_json::json!({"action": "verify", "header": hdr})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(verified["valid"], true);

    // OADS-004 CtxQL: deterministic KV-prefix hash + citations + CX001 budget check.
    let (st, ctx1) = req_json(
        &app,
        "POST",
        "/v1/context/compile",
        Some(serde_json::json!({"query": "alpha", "budget_tokens": 128, "kv_prefix_stable": true})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(ctx1["total_tokens"].as_u64().unwrap() > 0);
    assert!(ctx1["kv_prefix_hash"].as_str().unwrap().starts_with("sha256:"));
    let (ctx_sql_rows, _) = db
        .query_with_columns("COMPILE CONTEXT 'alpha' BUDGET 128 TOKENS KV_PREFIX_STABLE")
        .unwrap();
    assert_eq!(ctx_sql_rows.len(), 1);
    assert_eq!(
        ctx_sql_rows[0].values[2],
        Value::String(ctx1["kv_prefix_hash"].as_str().unwrap().to_string())
    );
    let (st, cx_err) = req_json(
        &app,
        "POST",
        "/v1/context/compile",
        Some(serde_json::json!({
            "query": "alpha",
            "budget_tokens": 2,
            "pinned_chunks": [{"id": "p1", "content": "one two three four five six"}]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert_eq!(cx_err["code"], "CX001");

    // OADS-005 OCB (.mind): 5-plane export -> hibernate -> wake.
    let (st, exp) = req_json(
        &app,
        "POST",
        "/v1/mind/export",
        Some(serde_json::json!({"name": "brain_1", "branch": "main"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(exp["digest"].as_str().unwrap().starts_with("sha256:"));
    assert_eq!(exp["layers"].as_array().unwrap().len(), 5);
    let (st, hib) = req_json(
        &app,
        "POST",
        "/v1/mind/hibernate",
        Some(serde_json::json!({"name": "brain_1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(hib["state"], "hibernated");
    let (st, woke) = req_json(
        &app,
        "POST",
        "/v1/mind/wake",
        Some(serde_json::json!({"name": "brain_1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(woke["state"], "active");

    // OADS-006 PolySpec: native allowed, unknown fails closed with 501/PS001.
    let (st, ok_stack) = req_json(
        &app,
        "POST",
        "/v1/polyspec/validate",
        Some(serde_json::json!({
            "name": "valid_stack",
            "engine_tier": "nano",
            "bindings": [{"protocol": "postgres", "port": 5432}, {"protocol": "mysql", "port": 3306}]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ok_stack["valid"], true);
    let (st, ps_err) = req_json(
        &app,
        "POST",
        "/v1/polyspec/validate",
        Some(serde_json::json!({
            "name": "bad_stack",
            "engine_tier": "nano",
            "bindings": [{"protocol": "unknown_proto", "port": 9999}]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(ps_err["code"], "PS001");

    // Reopen RocksDB and confirm persisted state survived restart.
    drop(app);
    drop(db);
    let db2 = open_temp_db(dir.path());
    let app2 = ApiServer::new("127.0.0.1:0".parse().unwrap(), Arc::clone(&db2)).into_router();
    let (st, tt_list) = req_json(&app2, "GET", "/v1/trusttags/policies", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tt_list.as_array().unwrap().len(), 1);
    let (st, mind_get) = req_json(&app2, "GET", "/v1/mind/brain_1", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(mind_get["layers"].as_array().unwrap().len(), 5);
    let (st, ps_list) = req_json(&app2, "GET", "/v1/polyspec/stacks", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ps_list.as_array().unwrap().len(), 1);
}
