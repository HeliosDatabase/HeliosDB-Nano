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
        None => Request::builder().method(method).uri(uri).body(Body::empty()).unwrap(),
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

    // N-L11: Immutable named snapshot tags (`CREATE TAG`, `AS OF TAG`, restart persistence, `DROP TAG`).
    db2.execute("CREATE TABLE tag_demo (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db2.execute("INSERT INTO tag_demo VALUES (1, 10)").unwrap();
    db2.execute("CREATE TAG v1_snap FROM main").unwrap();
    assert!(db2.execute("CREATE TAG v1_snap FROM main").is_err());
    db2.execute("UPDATE tag_demo SET v = 99 WHERE id = 1").unwrap();
    let (as_of_rows, _) = db2
        .query_with_columns("SELECT v FROM tag_demo AS OF TAG v1_snap WHERE id = 1")
        .unwrap();
    assert_eq!(as_of_rows.len(), 1);
    assert_eq!(as_of_rows[0].values[0], Value::Int4(10));
    let (st, tag_list) = req_json(&app2, "GET", "/v1/tags", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tag_list.as_array().unwrap().len(), 1);

    // OADS-003: Row-level taint tag + HTTP X-Trust-Envelope write enforcement (403/TT001).
    let (st, tagged) = req_json(
        &app2,
        "POST",
        "/v1/trusttags/tag",
        Some(serde_json::json!({"table": "payments", "pk": "42", "mask": 8})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tagged["mask"], 8);
    let env_req = Request::builder()
        .method("POST")
        .uri("/v1/databases/main/execute")
        .header("content-type", "application/json")
        .header("x-trust-envelope", "mask=0x0008;tags=UNTRUSTED_WEB")
        .body(Body::from(
            serde_json::json!({"sql": "INSERT INTO payments VALUES (1)"}).to_string(),
        ))
        .unwrap();
    let env_resp = app2.clone().oneshot(env_req).await.unwrap();
    assert_eq!(env_resp.status(), StatusCode::FORBIDDEN);

    // OADS-005: Tag-pinned export + .mind archive/import + tampered digest refusal (422/SX005).
    let (st, tagged_mind) = req_json(
        &app2,
        "POST",
        "/v1/mind/export",
        Some(serde_json::json!({"name": "brain_tag", "tag": "v1_snap"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tagged_mind["layers"].as_array().unwrap().len(), 5);
    let (st, arch) = req_json(
        &app2,
        "POST",
        "/v1/mind/archive",
        Some(serde_json::json!({"name": "brain_tag"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let bundle = arch["bundle_b64"].as_str().unwrap().to_string();
    let (st, imp) = req_json(
        &app2,
        "POST",
        "/v1/mind/import",
        Some(serde_json::json!({"bundle_b64": bundle})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(imp["name"], "brain_tag");
    let (st, bad_imp) = req_json(
        &app2,
        "POST",
        "/v1/mind/import",
        Some(serde_json::json!({"bundle_b64": "bm90LWpzb24="})),
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(bad_imp["code"], "SX005");

    // OADS-006: dbstack.yaml validator (native allowed, unsupported fails closed 501/PS001).
    let (st, y_ok) = req_json(
        &app2,
        "POST",
        "/v1/polyspec/validate-yaml",
        Some(serde_json::json!({
            "yaml": "name: y_ok\nengine_tier: nano\nbindings:\n  - protocol: postgres\n    port: 5432\n"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(y_ok["valid"], true);
    let (st, y_bad) = req_json(
        &app2,
        "POST",
        "/v1/polyspec/validate-yaml",
        Some(serde_json::json!({
            "yaml": "name: y_bad\nengine_tier: nano\nbindings:\n  - protocol: oracle\n    port: 1521\n"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(y_bad["code"], "PS001");

    // Tag drop cleanup.
    let (st, _) = req_json(&app2, "DELETE", "/v1/tags/v1_snap", None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, tag_empty) = req_json(&app2, "GET", "/v1/tags", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tag_empty.as_array().unwrap().len(), 0);
}
