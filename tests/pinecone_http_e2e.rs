#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::float_cmp
)]
//! End-to-end HTTP tests for the Pinecone-compatible API (`N-P03`).

use axum::{
    body::Body,
    http::{Method, Request, StatusCode},
};
use heliosdb_nano::{api::ApiServer, config::ApiConfig, EmbeddedDatabase};
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;
use tower::ServiceExt;

fn test_router(db: Arc<EmbeddedDatabase>) -> axum::Router {
    let addr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = ApiConfig::default();
    cfg.jwt_secret = "test-pinecone-secret-key-at-least-32-bytes!".to_string();
    let (server, _) = ApiServer::from_config(addr, Arc::clone(&db), &cfg);
    server.into_router()
}

async fn call_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body: Option<JsonValue>,
) -> (StatusCode, JsonValue) {
    let mut builder = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let body_bytes = match body {
        Some(v) => {
            builder = builder.header("content-type", "application/json");
            Body::from(serde_json::to_vec(&v).unwrap())
        }
        None => Body::empty(),
    };
    let req = builder.body(body_bytes).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024).await.unwrap();
    let parsed: JsonValue = if bytes.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes).to_string() }))
    };
    (status, parsed)
}

#[tokio::test]
async fn pinecone_crud_filters_hybrid_sparse_stats_and_501() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let app = test_router(Arc::clone(&db));

    // Create cosine index
    let (st, created) = call_json(
        &app,
        Method::POST,
        "/indexes",
        &[],
        Some(json!({
            "name": "docs-cos",
            "dimension": 3,
            "metric": "cosine",
            "tags": { "env": "test" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{created}");
    assert_eq!(created["status"]["ready"], true);
    let sql_table = created["sql_table"].as_str().unwrap().to_string();

    // Fail-closed 501 on unsupported endpoints/features
    let (st, _) = call_json(&app, Method::GET, "/collections", &[], None).await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED);
    let (st, _) = call_json(&app, Method::POST, "/bulk/imports", &[], Some(json!({}))).await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED);
    let (st, _) = call_json(&app, Method::GET, "/assistants", &[], None).await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED);
    let (st, _) = call_json(
        &app,
        Method::POST,
        "/indexes",
        &[],
        Some(json!({ "name": "sparse-only", "vector_type": "sparse", "metric": "dotproduct" })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED);
    let (st, _) = call_json(
        &app,
        Method::PATCH,
        "/indexes/docs-cos",
        &[],
        Some(json!({ "spec": { "pod": { "replicas": 3 } } })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED);

    // Dimension mismatch rejected
    let (st, _) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/vectors/upsert",
        &[],
        Some(json!({ "vectors": [{ "id": "bad", "values": [1.0, 2.0] }] })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // Upsert default namespace vectors (with metadata + sparse + text for hybrid BM25)
    let (st, up) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/vectors/upsert",
        &[],
        Some(json!({
            "vectors": [
                {
                    "id": "v1",
                    "values": [1.0, 0.0, 0.0],
                    "sparseValues": { "indices": [1, 5], "values": [0.8, 0.2] },
                    "metadata": { "category": "rust", "year": 2026, "tags": ["db", "oltp"], "text": "rust embedded database acid mvcc" }
                },
                {
                    "id": "v2",
                    "values": [0.0, 1.0, 0.0],
                    "sparseValues": { "indices": [2, 5], "values": [0.9, 0.5] },
                    "metadata": { "category": "python", "year": 2024, "tags": ["ml"], "text": "python machine learning vector embeddings" }
                },
                {
                    "id": "v3",
                    "values": [0.9, 0.1, 0.0],
                    "metadata": { "category": "rust", "year": 2025, "text": "branching copy on write rust storage" }
                }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{up}");
    assert_eq!(up["upsertedCount"], 3);

    // Upsert into separate namespace
    let (st, _) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/vectors/upsert",
        &[],
        Some(json!({
            "namespace": "ns-b",
            "vectors": [{ "id": "b1", "values": [0.0, 0.0, 1.0], "metadata": { "category": "go" } }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Fetch multiple repeated ?ids=... query params (verifies RawQuery parsing)
    let (st, fetched) = call_json(
        &app,
        Method::GET,
        "/indexes/docs-cos/vectors/fetch?ids=v1&ids=v2",
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{fetched}");
    assert!(fetched["vectors"]["v1"].is_object());
    assert!(fetched["vectors"]["v2"].is_object());
    assert!(fetched["vectors"]["v3"].is_null());

    // Root data-plane alias via X-Pinecone-Index header
    let (st, q_root) = call_json(
        &app,
        Method::POST,
        "/query",
        &[("x-pinecone-index", "docs-cos")],
        Some(json!({ "vector": [1.0, 0.0, 0.0], "topK": 2, "includeMetadata": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q_root}");
    assert_eq!(q_root["matches"][0]["id"], "v1");
    assert_eq!(q_root["matches"].as_array().unwrap().len(), 2);

    // Query by id
    let (st, q_id) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/query",
        &[],
        Some(json!({ "id": "v2", "topK": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q_id}");
    assert_eq!(q_id["matches"][0]["id"], "v2");

    // Full metadata filter suite ($and, $or, $eq, $ne, $gt, $gte, $lt, $lte, $in, $nin, $exists)
    let (st, q_flt) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/query",
        &[],
        Some(json!({
            "vector": [1.0, 0.0, 0.0],
            "topK": 10,
            "includeMetadata": true,
            "filter": {
                "$and": [
                    { "category": { "$in": ["rust", "go"] } },
                    { "year": { "$gte": 2025, "$lt": 2027 } },
                    { "tags": { "$exists": true } }
                ]
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q_flt}");
    let matches = q_flt["matches"].as_array().unwrap();
    assert_eq!(matches.len(), 1, "{q_flt}");
    assert_eq!(matches[0]["id"], "v1");

    let (st, q_or) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/query",
        &[],
        Some(json!({
            "vector": [0.5, 0.5, 0.0],
            "topK": 10,
            "filter": {
                "$or": [
                    { "category": { "$eq": "python" } },
                    { "year": { "$ne": 2026, "$nin": [2024] } }
                ]
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q_or}");
    assert_eq!(q_or["matches"].as_array().unwrap().len(), 2);

    // Hybrid BM25 + dense vector query
    let (st, q_hyb) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/query",
        &[],
        Some(json!({
            "vector": [1.0, 0.0, 0.0],
            "hybridText": "machine learning embeddings",
            "alpha": 0.1,
            "topK": 2
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q_hyb}");
    assert_eq!(q_hyb["matches"][0]["id"], "v2", "{q_hyb}");

    // Sparse vector query
    let (st, q_sp) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/query",
        &[],
        Some(json!({
            "sparseVector": { "indices": [2], "values": [1.0] },
            "topK": 1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q_sp}");
    assert_eq!(q_sp["matches"][0]["id"], "v2", "{q_sp}");

    // SQL JOIN interoperability against backing table
    db.execute("CREATE TABLE doc_titles (id TEXT PRIMARY KEY, title TEXT)").unwrap();
    db.execute("INSERT INTO doc_titles VALUES ('v1', 'Nano ACID Guide'), ('v2', 'ML Intro')")
        .unwrap();
    let joined = db
        .query(
            &format!("SELECT p.id, t.title FROM \"{sql_table}\" p JOIN doc_titles t ON p.id = t.id ORDER BY p.id"),
            &[],
        )
        .unwrap();
    assert_eq!(joined.len(), 2);
    assert_eq!(joined[0].values[1], heliosdb_nano::Value::String("Nano ACID Guide".into()));

    // Update shallow-merges metadata
    let (st, _) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/vectors/update",
        &[],
        Some(json!({ "id": "v1", "setMetadata": { "reviewed": true } })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, f_upd) = call_json(
        &app,
        Method::GET,
        "/indexes/docs-cos/vectors/fetch?ids=v1",
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(f_upd["vectors"]["v1"]["metadata"]["reviewed"], true);
    assert_eq!(f_upd["vectors"]["v1"]["metadata"]["category"], "rust");

    // List pagination
    let (st, list1) = call_json(
        &app,
        Method::GET,
        "/indexes/docs-cos/vectors/list?prefix=v&limit=2",
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{list1}");
    assert_eq!(list1["vectors"].as_array().unwrap().len(), 2);
    let next = list1["pagination"]["next"].as_str().unwrap();
    let (st, list2) = call_json(
        &app,
        Method::GET,
        &format!("/indexes/docs-cos/vectors/list?prefix=v&limit=2&paginationToken={next}"),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{list2}");
    assert_eq!(list2["vectors"].as_array().unwrap().len(), 1);
    assert_eq!(list2["vectors"][0]["id"], "v3");

    // Describe index stats (per namespace)
    let (st, stats) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/describe_index_stats",
        &[],
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{stats}");
    assert_eq!(stats["totalVectorCount"], 4);
    assert_eq!(stats["namespaces"][""]["vectorCount"], 3);
    assert_eq!(stats["namespaces"]["ns-b"]["vectorCount"], 1);

    // Delete by filter, ids, and deleteAll
    let (st, _) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/vectors/delete",
        &[],
        Some(json!({ "filter": { "year": { "$eq": 2025 } } })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (_, stats) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/describe_index_stats",
        &[],
        Some(json!({})),
    )
    .await;
    assert_eq!(stats["totalVectorCount"], 3);

    let (st, _) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/vectors/delete",
        &[],
        Some(json!({ "namespace": "ns-b", "deleteAll": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (_, stats) = call_json(
        &app,
        Method::POST,
        "/indexes/docs-cos/describe_index_stats",
        &[],
        Some(json!({})),
    )
    .await;
    assert_eq!(stats["totalVectorCount"], 2);

    // Deletion protection refuses DELETE until disabled
    let (st, _) = call_json(
        &app,
        Method::PATCH,
        "/indexes/docs-cos",
        &[],
        Some(json!({ "deletion_protection": "enabled" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = call_json(&app, Method::DELETE, "/indexes/docs-cos", &[], None).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let (st, _) = call_json(
        &app,
        Method::PATCH,
        "/indexes/docs-cos",
        &[],
        Some(json!({ "deletion_protection": "disabled" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = call_json(&app, Method::DELETE, "/indexes/docs-cos", &[], None).await;
    assert_eq!(st, StatusCode::ACCEPTED);
}

#[tokio::test]
async fn pinecone_metrics_branch_isolation_and_disk_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("pinecone-persist");

    // 1. Create on-disk index (persistent HNSW), insert, branch, isolate
    {
        let db = Arc::new(EmbeddedDatabase::new(&db_path).unwrap());
        let app = test_router(Arc::clone(&db));

        let (st, _) = call_json(
            &app,
            Method::POST,
            "/indexes",
            &[],
            Some(json!({ "name": "l2-idx", "dimension": 2, "metric": "euclidean" })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);

        let (st, _) = call_json(
            &app,
            Method::POST,
            "/indexes/l2-idx/vectors/upsert",
            &[],
            Some(json!({
                "vectors": [
                    { "id": "a", "values": [0.0, 0.0] },
                    { "id": "b", "values": [3.0, 4.0] }
                ]
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        // Create branch and write only on branch
        db.create_branch("feature-rag").unwrap();
        let (st, _) = call_json(
            &app,
            Method::POST,
            "/indexes/l2-idx/vectors/upsert",
            &[("x-helios-branch", "feature-rag")],
            Some(json!({ "vectors": [{ "id": "c", "values": [0.1, 0.1] }] })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        // Main does NOT see "c"; branch DOES see "c"
        let (_, q_main) = call_json(
            &app,
            Method::POST,
            "/indexes/l2-idx/query",
            &[],
            Some(json!({ "vector": [0.0, 0.0], "topK": 3 })),
        )
        .await;
        assert_eq!(q_main["matches"].as_array().unwrap().len(), 2, "{q_main}");
        assert_eq!(q_main["matches"][0]["id"], "a");

        let (_, q_br) = call_json(
            &app,
            Method::POST,
            "/indexes/l2-idx/query",
            &[("x-helios-branch", "feature-rag")],
            Some(json!({ "vector": [0.0, 0.0], "topK": 3 })),
        )
        .await;
        assert_eq!(q_br["matches"].as_array().unwrap().len(), 3, "{q_br}");
        assert_eq!(q_br["matches"][1]["id"], "c");

        // Dotproduct index check
        let (st, _) = call_json(
            &app,
            Method::POST,
            "/indexes",
            &[],
            Some(json!({ "name": "dot-idx", "dimension": 2, "metric": "dotproduct" })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let _ = call_json(
            &app,
            Method::POST,
            "/indexes/dot-idx/vectors/upsert",
            &[],
            Some(json!({
                "vectors": [
                    { "id": "small", "values": [1.0, 0.0] },
                    { "id": "big", "values": [10.0, 0.0] }
                ]
            })),
        )
        .await;
        let (_, q_dot) = call_json(
            &app,
            Method::POST,
            "/indexes/dot-idx/query",
            &[],
            Some(json!({ "vector": [1.0, 0.0], "topK": 2 })),
        )
        .await;
        assert_eq!(q_dot["matches"][0]["id"], "big");
    }

    // 2. Reopen from disk — index metadata AND vectors persist!
    {
        let db = Arc::new(EmbeddedDatabase::new(&db_path).unwrap());
        let app = test_router(Arc::clone(&db));

        let (st, list) = call_json(&app, Method::GET, "/indexes", &[], None).await;
        assert_eq!(st, StatusCode::OK, "{list}");
        assert_eq!(list["indexes"].as_array().unwrap().len(), 2);

        let (st, fetched) = call_json(
            &app,
            Method::GET,
            "/indexes/l2-idx/vectors/fetch?ids=a&ids=b",
            &[],
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{fetched}");
        assert!(fetched["vectors"]["a"].is_object());
        assert!(fetched["vectors"]["b"].is_object());

        let (st, q) = call_json(
            &app,
            Method::POST,
            "/indexes/l2-idx/query",
            &[],
            Some(json!({ "vector": [0.0, 0.0], "topK": 2 })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{q}");
        assert_eq!(q["matches"][0]["id"], "a");
    }
}

async fn pinecone_fetch(
    app: &axum::Router,
    index: &str,
    id: &str,
    namespace: Option<&str>,
) -> (StatusCode, JsonValue) {
    let qs = namespace
        .filter(|ns| !ns.is_empty())
        .map(|ns| format!("&namespace={ns}"))
        .unwrap_or_default();
    call_json(
        app,
        Method::GET,
        &format!("/indexes/{index}/vectors/fetch?ids={id}{qs}"),
        &[],
        None,
    )
    .await
}

#[tokio::test]
async fn pinecone_d3_same_id_namespace_isolation_finite_check_and_atomic_upsert() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let app = test_router(Arc::clone(&db));

    let (st, _) = call_json(
        &app,
        Method::POST,
        "/indexes",
        &[],
        Some(json!({ "name": "ns-iso", "dimension": 2, "metric": "cosine" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    // Upsert identical ID "shared-1" into default "", "ns-a", and "ns-b"
    for (ns, vals, tag) in [
        ("", [1.0, 0.0], "def"),
        ("ns-a", [0.0, 1.0], "a"),
        ("ns-b", [-1.0, 0.0], "b"),
    ] {
        let (st, res) = call_json(
            &app,
            Method::POST,
            "/indexes/ns-iso/vectors/upsert",
            &[],
            Some(json!({
                "namespace": ns,
                "vectors": [{ "id": "shared-1", "values": vals, "metadata": { "ns": tag } }]
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{res}");
    }

    // Fetch each namespace -> distinct vector & metadata preserved
    for (ns, tag) in [(Some("ns-a"), "a"), (Some("ns-b"), "b"), (None, "def")] {
        let (st, f) = pinecone_fetch(&app, "ns-iso", "shared-1", ns).await;
        assert_eq!(st, StatusCode::OK, "ns={ns:?}: {f}");
        assert_eq!(f["vectors"]["shared-1"]["metadata"]["ns"], tag, "ns={ns:?}: {f}");
    }

    // Delete "shared-1" from "ns-a" -> default and "ns-b" unaffected
    let (st, _) = call_json(
        &app,
        Method::POST,
        "/indexes/ns-iso/vectors/delete",
        &[],
        Some(json!({ "ids": ["shared-1"], "namespace": "ns-a" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (_, fa) = pinecone_fetch(&app, "ns-iso", "shared-1", Some("ns-a")).await;
    assert!(fa["vectors"].as_object().unwrap().is_empty(), "{fa}");
    let (_, fb) = pinecone_fetch(&app, "ns-iso", "shared-1", Some("ns-b")).await;
    assert_eq!(fb["vectors"]["shared-1"]["metadata"]["ns"], "b", "{fb}");

    // DeleteAll on "ns-b" leaves default "" intact
    let (st, _) = call_json(
        &app,
        Method::POST,
        "/indexes/ns-iso/vectors/delete",
        &[],
        Some(json!({ "deleteAll": true, "namespace": "ns-b" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (_, fdef) = pinecone_fetch(&app, "ns-iso", "shared-1", None).await;
    assert_eq!(fdef["vectors"]["shared-1"]["metadata"]["ns"], "def", "{fdef}");

    // Atomic batch upsert rollback when second item fails dimension check
    let (st, bad_up) = call_json(
        &app,
        Method::POST,
        "/indexes/ns-iso/vectors/upsert",
        &[],
        Some(json!({
            "namespace": "ns-batch",
            "vectors": [
                { "id": "b1", "values": [1.0, 0.0] },
                { "id": "b2", "values": [1.0, 0.0, 9.0] }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_up}");
    let (_, fbatch) = pinecone_fetch(&app, "ns-iso", "b1", Some("ns-batch")).await;
    assert!(fbatch["vectors"].as_object().unwrap().is_empty(), "{fbatch}");
}

async fn assert_pinecone_large_metric_ok(app: &axum::Router, name: &str, dim: usize, metric: &str) {
    let (st, created) = call_json(
        app,
        Method::POST,
        "/indexes",
        &[],
        Some(json!({ "name": name, "dimension": dim, "metric": metric })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{created}");

    let mut v1 = vec![0.0_f64; dim];
    let mut v2 = vec![0.0_f64; dim];
    v1[0] = 1e20_f64;
    v2[0] = 1e38_f64;
    for ns in ["", "ns-a"] {
        let (st, up) = call_json(
            app,
            Method::POST,
            &format!("/indexes/{name}/vectors/upsert"),
            &[],
            Some(json!({
                "namespace": ns,
                "vectors": [
                    { "id": "p1", "values": v1 },
                    { "id": "p2", "values": v2 }
                ]
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{up}");

        let (st, q) = call_json(
            app,
            Method::POST,
            &format!("/indexes/{name}/query"),
            &[],
            Some(json!({ "namespace": ns, "vector": v1, "topK": 2 })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{q}");
        let matches = q["matches"].as_array().unwrap();
        assert!(!matches.is_empty(), "{q}");
        assert!(matches.iter().all(|m| m["score"].as_f64().is_some_and(f64::is_finite)), "{q}");
    }
}

#[tokio::test]
async fn pinecone_d3_large_finite_cosine_euclidean_dot_and_restart_recovery() {
    let mem_db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let mem_app = test_router(Arc::clone(&mem_db));
    for (name, dim, metric) in [
        ("cos-3", 3, "cosine"),
        ("cos-16", 16, "cosine"),
        ("euc-3", 3, "euclidean"),
        ("dot-3", 3, "dotproduct"),
    ] {
        assert_pinecone_large_metric_ok(&mem_app, name, dim, metric).await;
    }

    let dir = tempfile::tempdir().unwrap();
    {
        let disk_db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());
        let disk_app = test_router(Arc::clone(&disk_db));
        assert_pinecone_large_metric_ok(&disk_app, "disk-cos", 3, "cosine").await;
        assert_pinecone_large_metric_ok(&disk_app, "disk-euc", 3, "euclidean").await;

        disk_db
            .execute("CREATE TABLE sql_large_hnsw (id INT4 PRIMARY KEY, embedding VECTOR(3))")
            .unwrap();
        disk_db
            .execute("INSERT INTO sql_large_hnsw VALUES (1, '[1e20, 0.0, 0.0]'), (2, '[1e38, 0.0, 0.0]')")
            .unwrap();
        disk_db
            .execute("CREATE INDEX sql_large_hnsw_idx ON sql_large_hnsw USING hnsw (embedding vector_cosine_ops)")
            .unwrap();
    }

    let reopened = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());
    let reopened_app = test_router(Arc::clone(&reopened));
    for idx in ["disk-cos", "disk-euc"] {
        for ns in ["", "ns-a"] {
            let (st, q) = call_json(
                &reopened_app,
                Method::POST,
                &format!("/indexes/{idx}/query"),
                &[],
                Some(json!({ "namespace": ns, "vector": [1e20_f64, 0.0, 0.0], "topK": 2 })),
            )
            .await;
            assert_eq!(st, StatusCode::OK, "{q}");
            let matches = q["matches"].as_array().unwrap();
            assert!(!matches.is_empty(), "{q}");
            assert!(matches.iter().all(|m| m["score"].as_f64().is_some_and(f64::is_finite)), "{q}");
        }
    }
    let rows = reopened
        .query("SELECT id FROM sql_large_hnsw ORDER BY embedding <=> '[1e20, 0.0, 0.0]' LIMIT 2", &[])
        .unwrap();
    assert_eq!(rows.len(), 2);
}
