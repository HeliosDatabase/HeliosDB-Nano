//! End-to-end tests for OADS Wave 3 (`OADS-014`–`OADS-020`): AWP, KVSQL, CausalTrace,
//! BudgetSQL (`429/BS001`), SemanticSQL (`422/SS001`), MeshSync (`MS001` replay guard),
//! and ShadowCut (`409/SH001` divergence guard).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
};
use heliosdb_nano::{api::ApiServer, Config, EmbeddedDatabase};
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
async fn oads_wave3_014_020_full_stack_and_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_temp_db(dir.path());
    db.execute("CREATE TABLE metrics (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO metrics VALUES (1, 10)").unwrap();
    let app = ApiServer::new("127.0.0.1:0".parse().unwrap(), Arc::clone(&db)).into_router();

    // OADS-014 AWP: create world -> join up to max_agents -> blackboard post.
    let (st, w) = req_json(
        &app,
        "POST",
        "/v1/awp/worlds",
        Some(serde_json::json!({"world_id": "w1", "base_branch": "main", "max_agents": 1})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(w["world_id"], "w1");
    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/awp/worlds/w1/join",
        Some(serde_json::json!({"agent_id": "a1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, wp_err) = req_json(
        &app,
        "POST",
        "/v1/awp/worlds/w1/join",
        Some(serde_json::json!({"agent_id": "a2"})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert_eq!(wp_err["code"], "WP001");
    let (st, bb) = req_json(
        &app,
        "POST",
        "/v1/awp/worlds/w1/blackboard",
        Some(serde_json::json!({"kind": "BELIEF", "key": "status", "value": "green", "author": "a1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bb["blackboard"].as_array().unwrap().len(), 1);

    // OADS-015 KVSQL: put -> get -> delete.
    let (st, put_kv) = req_json(
        &app,
        "POST",
        "/v1/kvsql/blocks",
        Some(serde_json::json!({"namespace": "ns1", "prefix_hash": "p1", "layer_index": 0, "payload_b64": "aGVsbG8="})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(put_kv["digest"].as_str().unwrap().starts_with("sha256:"));
    let (st, get_kv) = req_json(&app, "GET", "/v1/kvsql/blocks/ns1/p1/0", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(get_kv["payload_b64"], "aGVsbG8=");

    // OADS-016 CausalTrace: hash-chained receipts.
    let (st, t1) = req_json(
        &app,
        "POST",
        "/v1/causaltrace/record",
        Some(serde_json::json!({"trace_id": "t1", "branch": "main", "sql": "SELECT v FROM metrics WHERE id = 1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, t2) = req_json(
        &app,
        "POST",
        "/v1/causaltrace/record",
        Some(serde_json::json!({"trace_id": "t2", "branch": "main", "sql": "SELECT 1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(t2["prev_chain_hash"], t1["digest"]);

    // OADS-017 BudgetSQL: strict rejection (429/BS001) + approximate fallback.
    let (st, bs_err) = req_json(
        &app,
        "POST",
        "/v1/budgetsql/evaluate",
        Some(serde_json::json!({"max_latency_ms": 50, "max_rows_scanned": 10, "estimated_rows": 100, "allow_approximate": false})),
    )
    .await;
    assert_eq!(st, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(bs_err["code"], "BS001");
    let (st, bs_ok) = req_json(
        &app,
        "POST",
        "/v1/budgetsql/evaluate",
        Some(serde_json::json!({"max_latency_ms": 50, "max_rows_scanned": 10, "estimated_rows": 100, "allow_approximate": true})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bs_ok["approximate"], true);

    // OADS-018 SemanticSQL: cosine check passes aligned, blocks orthogonal (422/SS001).
    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/semanticsql/constraints",
        Some(serde_json::json!({"name": "sc1", "table": "docs", "column": "emb", "min_similarity": 0.8, "reference_vector": [1.0, 0.0]})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/semanticsql/check",
        Some(serde_json::json!({"name": "sc1", "vector": [0.99, 0.05]})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, ss_err) = req_json(
        &app,
        "POST",
        "/v1/semanticsql/check",
        Some(serde_json::json!({"name": "sc1", "vector": [0.0, 1.0]})),
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(ss_err["code"], "SS001");

    // OADS-019 MeshSync: accepts monotonic seq, rejects replay (400/MS001).
    let digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let (st, ms_ok) = req_json(
        &app,
        "POST",
        "/v1/meshsync/deltas",
        Some(serde_json::json!({"peer_id": "p1", "clock_seq": 1, "ciphertext_digest": digest, "ciphertext_bytes": 16, "key_id": "k1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ms_ok["status"], "accepted");
    let (st, ms_err) = req_json(
        &app,
        "POST",
        "/v1/meshsync/deltas",
        Some(serde_json::json!({"peer_id": "p1", "clock_seq": 1, "ciphertext_digest": digest, "ciphertext_bytes": 16, "key_id": "k1"})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert_eq!(ms_err["code"], "MS001");

    // OADS-020 ShadowCut: matching branch promotes; diverged branch blocked with 409/SH001.
    db.execute("CREATE BRANCH shadow_same FROM main").unwrap();
    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/shadowcut/cuts",
        Some(serde_json::json!({"cut_id": "cut_ok", "primary_branch": "main", "shadow_branch": "shadow_same"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/shadowcut/cuts/cut_ok/compare",
        Some(serde_json::json!({"sql": "SELECT v FROM metrics WHERE id = 1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, prom) = req_json(&app, "POST", "/v1/shadowcut/cuts/cut_ok/promote", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(prom["promoted"], true);

    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/shadowcut/cuts",
        Some(serde_json::json!({"cut_id": "cut_bad", "primary_branch": "main", "shadow_branch": "shadow_same"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let sid = db
        .create_session("heliosdb", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    {
        let lock = db.session_manager.get_session(sid).unwrap();
        let scoped = Arc::clone(&lock.read().scoped);
        db.storage.bind_session_branch(&scoped, "shadow_same").unwrap();
    }
    db.execute_for_session(sid, "UPDATE metrics SET v = 99 WHERE id = 1")
        .unwrap();
    let _ = db.destroy_session(sid);
    let (st, cmp_bad) = req_json(
        &app,
        "POST",
        "/v1/shadowcut/cuts/cut_bad/compare",
        Some(serde_json::json!({"sql": "SELECT v FROM metrics WHERE id = 1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cmp_bad["mismatches"], 1);
    let (st, sh_err) = req_json(&app, "POST", "/v1/shadowcut/cuts/cut_bad/promote", None).await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert_eq!(sh_err["code"], "SH001");

    // Persistence check across reopen.
    drop(app);
    drop(db);
    let db2 = open_temp_db(dir.path());
    let app2 = ApiServer::new("127.0.0.1:0".parse().unwrap(), Arc::clone(&db2)).into_router();
    let (st, awp_list) = req_json(&app2, "GET", "/v1/awp/worlds", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(awp_list.as_array().unwrap().len(), 1);
    let (st, tr_list) = req_json(&app2, "GET", "/v1/causaltrace", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tr_list.as_array().unwrap().len(), 2);
    let (st, sc_list) = req_json(&app2, "GET", "/v1/semanticsql/constraints", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sc_list.as_array().unwrap().len(), 1);
    let (st, ms_list) = req_json(&app2, "GET", "/v1/meshsync/deltas", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ms_list.as_array().unwrap().len(), 1);
    let (st, sh_list) = req_json(&app2, "GET", "/v1/shadowcut/cuts", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sh_list.as_array().unwrap().len(), 2);

    // OADS-014: AWP hibernate/wake + blackboard filter.
    let (st, w_hib) = req_json(&app2, "POST", "/v1/awp/worlds/w1/hibernate", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(w_hib["hibernated"], true);
    let (st, w_wk) = req_json(&app2, "POST", "/v1/awp/worlds/w1/wake", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(w_wk["hibernated"], false);
    let (st, bb_f) = req_json(&app2, "GET", "/v1/awp/worlds/w1/blackboard?kind=BELIEF&q=green", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bb_f.as_array().unwrap().len(), 1);

    // OADS-015: KVSQL prefix listing.
    let (st, kv_list) = req_json(&app2, "GET", "/v1/kvsql/blocks/ns1/p1", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(kv_list.as_array().unwrap().len(), 1);

    // OADS-016: CausalTrace chain verify + replay parity.
    let (st, tv) = req_json(&app2, "GET", "/v1/causaltrace/verify", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tv["valid"], true);
    assert_eq!(tv["count"], 2);
    let (st, tr_rep) = req_json(&app2, "POST", "/v1/causaltrace/t1/replay", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tr_rep["parity"], true);

    // OADS-017: BudgetSQL X-Budget-Status header.
    let breq = Request::builder()
        .method("POST")
        .uri("/v1/budgetsql/evaluate")
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::json!({"max_latency_ms": 50, "max_rows_scanned": 10, "estimated_rows": 100, "allow_approximate": true})
                .to_string(),
        ))
        .unwrap();
    let bresp = app2.clone().oneshot(breq).await.unwrap();
    assert_eq!(bresp.status(), StatusCode::OK);
    assert_eq!(
        bresp.headers().get("x-budget-status").and_then(|v| v.to_str().ok()),
        Some("approximate")
    );

    // OADS-018: SemanticSQL validate-row checks all constraints on table.column.
    let (st, vr_ok) = req_json(
        &app2,
        "POST",
        "/v1/semanticsql/validate-row",
        Some(serde_json::json!({"table": "docs", "column": "emb", "vector": [1.0, 0.0]})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(vr_ok["constraints_checked"], 1);
    let (st, vr_bad) = req_json(
        &app2,
        "POST",
        "/v1/semanticsql/validate-row",
        Some(serde_json::json!({"table": "docs", "column": "emb", "vector": [0.0, 1.0]})),
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(vr_bad["code"], "SS001");

    // OADS-019: MeshSync export-branch seals real branch patch digest.
    let (st, m_exp) = req_json(
        &app2,
        "POST",
        "/v1/meshsync/export-branch",
        Some(serde_json::json!({"source_branch": "shadow_same", "target_branch": "main", "peer_id": "p_exp", "key_id": "k1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(m_exp["patch_count"].as_u64().unwrap() >= 1);
    assert_eq!(m_exp["envelope"]["status"], "accepted");

    // OADS-020: ShadowCut merge_on_promote.
    db2.execute("CREATE BRANCH shadow_merge FROM main").unwrap();
    let (st, _) = req_json(
        &app2,
        "POST",
        "/v1/shadowcut/cuts",
        Some(serde_json::json!({"cut_id": "cut_mp", "primary_branch": "main", "shadow_branch": "shadow_merge"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = req_json(
        &app2,
        "POST",
        "/v1/shadowcut/cuts/cut_mp/compare",
        Some(serde_json::json!({"sql": "SELECT v FROM metrics WHERE id = 1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, mp) = req_json(
        &app2,
        "POST",
        "/v1/shadowcut/cuts/cut_mp/promote",
        Some(serde_json::json!({"merge_on_promote": true})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(mp["merged"], true);
}
