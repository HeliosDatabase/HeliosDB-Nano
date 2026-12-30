use std::collections::HashMap;

use heliosdb_nano::{EmbeddedDatabase, Result};

#[test]
fn vector_store_preserves_ids_metadata_namespace_and_fetches() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    let store = db.create_vector_store_with_options("docs", 3, "cosine", "hnsw")?;
    assert_eq!(store.index_type, "hnsw");

    let mut meta_a = HashMap::new();
    meta_a.insert("tenant".to_string(), serde_json::json!("acme"));
    meta_a.insert("kind".to_string(), serde_json::json!("guide"));
    let mut meta_b = HashMap::new();
    meta_b.insert("tenant".to_string(), serde_json::json!("acme"));
    meta_b.insert("kind".to_string(), serde_json::json!("ticket"));

    let ids = db.insert_vectors_with_options(
        "docs",
        Some(vec!["a".to_string(), "b".to_string()]),
        vec![vec![1.0, 0.0, 0.0], vec![0.0, 1.0, 0.0]],
        Some(vec![meta_a.clone(), meta_b]),
        Some("prod".to_string()),
    )?;
    assert_eq!(ids, vec!["a".to_string(), "b".to_string()]);

    let fetched = db.fetch_vector_records("docs", vec!["a".to_string()], Some("prod"))?;
    assert_eq!(fetched.len(), 1);
    assert_eq!(fetched[0].id, "a");
    assert_eq!(fetched[0].metadata.as_ref(), Some(&meta_a));

    let hidden = db.fetch_vector_records("docs", vec!["a".to_string()], Some("dev"))?;
    assert!(hidden.is_empty());
    Ok(())
}

#[test]
fn vector_store_search_applies_metadata_filter_before_top_k() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.create_vector_store_with_options("docs", 2, "euclidean", "hnsw")?;

    let mut keep = HashMap::new();
    keep.insert("team".to_string(), serde_json::json!("search"));
    let mut skip = HashMap::new();
    skip.insert("team".to_string(), serde_json::json!("billing"));

    db.insert_vectors_with_options(
        "docs",
        Some(vec!["keep".to_string(), "skip".to_string()]),
        vec![vec![0.0, 1.0], vec![0.0, 0.1]],
        Some(vec![keep.clone(), skip]),
        Some("ns".to_string()),
    )?;

    let results = db.search_vectors_with_options("docs", vec![0.0, 0.0], 1, Some(&keep), Some("ns"))?;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].id, "keep");
    assert_eq!(results[0].metadata.as_ref(), Some(&keep));
    assert!(results[0].vector.is_some());
    Ok(())
}

#[test]
fn vector_delete_removes_from_unfiltered_search() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.create_vector_store_with_options("docs", 2, "euclidean", "hnsw")?;
    db.insert_vectors_with_options("docs", Some(vec!["a".to_string()]), vec![vec![0.0, 0.0]], None, None)?;

    let deleted = db.delete_vectors_in_namespace("docs", vec!["a".to_string()], None)?;
    assert_eq!(deleted, 1);
    assert!(db
        .search_vectors_with_options("docs", vec![0.0, 0.0], 10, None, None)?
        .is_empty());
    assert_eq!(db.get_vector_store("docs")?.vector_count, 0);
    Ok(())
}

#[test]
fn vector_upsert_replaces_single_visible_record() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.create_vector_store_with_options("docs", 2, "euclidean", "hnsw")?;
    db.insert_vectors_with_options("docs", Some(vec!["a".to_string()]), vec![vec![0.0, 0.0]], None, None)?;

    db.upsert_vectors_with_options("docs", vec!["a".to_string()], vec![vec![10.0, 10.0]], None, None)?;

    let old_hits = db.search_vectors_with_options("docs", vec![0.0, 0.0], 10, None, None)?;
    assert!(old_hits.iter().all(|hit| hit.id != "vec_1"));
    let fetched = db.fetch_vectors("docs", vec!["a".to_string()])?;
    assert_eq!(fetched, vec![("a".to_string(), vec![10.0, 10.0])]);
    assert_eq!(db.get_vector_store("docs")?.vector_count, 1);
    Ok(())
}

#[test]
fn vector_namespace_scopes_external_ids() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.create_vector_store_with_options("docs", 2, "euclidean", "hnsw")?;
    db.insert_vectors_with_options(
        "docs",
        Some(vec!["same".to_string()]),
        vec![vec![0.0, 0.0]],
        None,
        Some("prod".to_string()),
    )?;
    db.insert_vectors_with_options(
        "docs",
        Some(vec!["same".to_string()]),
        vec![vec![5.0, 5.0]],
        None,
        Some("dev".to_string()),
    )?;

    let prod = db.fetch_vector_records("docs", vec!["same".to_string()], Some("prod"))?;
    let dev = db.fetch_vector_records("docs", vec!["same".to_string()], Some("dev"))?;
    assert_eq!(prod[0].vector, vec![0.0, 0.0]);
    assert_eq!(dev[0].vector, vec![5.0, 5.0]);

    let deleted = db.delete_vectors_in_namespace("docs", vec!["same".to_string()], Some("prod"))?;
    assert_eq!(deleted, 1);
    assert!(db
        .fetch_vector_records("docs", vec!["same".to_string()], Some("prod"))?
        .is_empty());
    assert_eq!(
        db.fetch_vector_records("docs", vec!["same".to_string()], Some("dev"))?[0].vector,
        vec![5.0, 5.0],
    );
    Ok(())
}

#[test]
fn empty_store_fetch_delete_filtered_search_are_empty() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.create_vector_store_with_options("docs", 2, "euclidean", "hnsw")?;
    let mut filter = HashMap::new();
    filter.insert("team".to_string(), serde_json::json!("search"));

    assert!(db.fetch_vectors("docs", vec!["missing".to_string()])?.is_empty());
    assert_eq!(
        db.delete_vectors_in_namespace("docs", vec!["missing".to_string()], None)?,
        0
    );
    assert!(db
        .search_vectors_with_options("docs", vec![0.0, 0.0], 5, Some(&filter), None)?
        .is_empty());
    Ok(())
}

#[test]
fn vector_dimension_mismatch_is_rejected_for_vector_literals() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, embedding VECTOR(3))")?;
    let err = db.execute("INSERT INTO docs VALUES (1, ARRAY[0.1, 0.2])");
    assert!(err.is_err(), "VECTOR(3) should reject a two-dimensional vector literal");
    Ok(())
}

#[test]
fn multi_precision_vector_type_aliases_parse_as_vectors() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute(
        "CREATE TABLE docs (
        id INT PRIMARY KEY,
        a VECTOR_F16(3),
        b VECTOR_I8(3),
        c VECTOR_I16(3),
        d HALFVEC(3)
    )",
    )?;
    db.execute(
        "INSERT INTO docs VALUES (
        1,
        ARRAY[0.1, 0.2, 0.3],
        ARRAY[0.1, 0.2, 0.3],
        ARRAY[0.1, 0.2, 0.3],
        ARRAY[0.1, 0.2, 0.3]
    )",
    )?;
    Ok(())
}

#[test]
fn persistent_vector_store_reports_feature_gate_without_vector_persist() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    let result = db.create_vector_store_with_options("docs", 3, "cosine", "persistent_hnsw");

    #[cfg(feature = "vector-persist")]
    assert!(result.is_ok());

    #[cfg(not(feature = "vector-persist"))]
    {
        let message = result
            .expect_err("persistent index should be feature-gated")
            .to_string();
        assert!(message.contains("vector-persist"), "{message}");
    }

    Ok(())
}

#[test]
fn vector_upsert_and_delete_preserve_other_namespaces() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.create_vector_store_with_options("docs", 2, "euclidean", "hnsw")?;

    let mut prod_meta = HashMap::new();
    prod_meta.insert("env".to_string(), serde_json::json!("prod"));
    let mut dev_meta = HashMap::new();
    dev_meta.insert("env".to_string(), serde_json::json!("dev"));

    db.upsert_vectors_with_options(
        "docs",
        vec!["shared".to_string()],
        vec![vec![1.0, 0.0]],
        Some(vec![prod_meta.clone()]),
        Some("prod".to_string()),
    )?;
    db.upsert_vectors_with_options(
        "docs",
        vec!["shared".to_string()],
        vec![vec![0.0, 1.0]],
        Some(vec![dev_meta.clone()]),
        Some("dev".to_string()),
    )?;
    db.upsert_vectors_with_options(
        "docs",
        vec!["shared".to_string()],
        vec![vec![2.0, 2.0]],
        None,
        None,
    )?;

    assert_eq!(
        db.fetch_vector_records("docs", vec!["shared".to_string()], Some("prod"))?
            .first()
            .map(|r| r.vector.as_slice()),
        Some([1.0_f32, 0.0].as_slice())
    );
    assert_eq!(
        db.fetch_vector_records("docs", vec!["shared".to_string()], Some("dev"))?
            .first()
            .map(|r| r.vector.as_slice()),
        Some([0.0_f32, 1.0].as_slice())
    );
    assert_eq!(
        db.fetch_vector_records("docs", vec!["shared".to_string()], None)?
            .first()
            .map(|r| r.vector.as_slice()),
        Some([2.0_f32, 2.0].as_slice())
    );

    // Deleting from default (None) namespace must leave named namespaces intact!
    let deleted = db.delete_vectors_in_namespace("docs", vec!["shared".to_string()], None)?;
    assert_eq!(deleted, 1);
    assert!(db
        .fetch_vector_records("docs", vec!["shared".to_string()], None)?
        .is_empty());
    assert_eq!(
        db.fetch_vector_records("docs", vec!["shared".to_string()], Some("prod"))?
            .first()
            .map(|r| r.vector.as_slice()),
        Some([1.0_f32, 0.0].as_slice())
    );
    assert_eq!(
        db.fetch_vector_records("docs", vec!["shared".to_string()], Some("dev"))?
            .first()
            .map(|r| r.vector.as_slice()),
        Some([0.0_f32, 1.0].as_slice())
    );

    // Dimension mismatch or NaN on second vector must fail upfront with zero partial writes or deletes
    let dim_err = db.upsert_vectors_with_options(
        "docs",
        vec!["shared".to_string(), "bad".to_string()],
        vec![vec![9.0, 9.0], vec![1.0, 2.0, 3.0]],
        None,
        Some("prod".to_string()),
    );
    assert!(dim_err.is_err());
    assert_eq!(
        db.fetch_vector_records("docs", vec!["shared".to_string()], Some("prod"))?
            .first()
            .map(|r| r.vector.as_slice()),
        Some([1.0_f32, 0.0].as_slice())
    );

    let nan_err = db.upsert_vectors_with_options(
        "docs",
        vec!["nan_vec".to_string()],
        vec![vec![f32::NAN, 0.0]],
        None,
        Some("prod".to_string()),
    );
    assert!(nan_err.is_err());
    Ok(())
}

#[tokio::test]
async fn vector_http_upsert_namespace_isolation_and_bad_request_mapping(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use heliosdb_nano::api::ApiServer;
    use heliosdb_nano::config::ApiConfig;
    use std::sync::Arc;
    use tower::ServiceExt;

    let db = Arc::new(EmbeddedDatabase::new_in_memory()?);
    db.create_vector_store_with_options("items", 2, "cosine", "hnsw")?;
    let (server, _) = ApiServer::from_config("127.0.0.1:0".parse()?, Arc::clone(&db), &ApiConfig::default());
    let app = server.into_router();

    let upsert_prod = Request::builder()
        .method(Method::POST)
        .uri("/v1/vectors/stores/items/upsert")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&serde_json::json!({
            "namespace": "ns_a",
            "vectors": [{ "id": "v1", "values": [1.0, 0.0] }]
        }))?))?;
    assert_eq!(app.clone().oneshot(upsert_prod).await?.status(), StatusCode::OK);

    let upsert_dev = Request::builder()
        .method(Method::POST)
        .uri("/v1/vectors/stores/items/upsert")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&serde_json::json!({
            "namespace": "ns_b",
            "vectors": [{ "id": "v1", "values": [0.0, 1.0] }]
        }))?))?;
    assert_eq!(app.clone().oneshot(upsert_dev).await?.status(), StatusCode::OK);

    assert_eq!(
        db.fetch_vector_records("items", vec!["v1".to_string()], Some("ns_a"))?
            .len(),
        1
    );

    // Dimension mismatch maps to 400 Bad Request, not 500
    let bad_dim = Request::builder()
        .method(Method::POST)
        .uri("/v1/vectors/stores/items/upsert")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&serde_json::json!({
            "namespace": "ns_a",
            "vectors": [{ "id": "v2", "values": [1.0, 0.0, 0.0] }]
        }))?))?;
    assert_eq!(app.clone().oneshot(bad_dim).await?.status(), StatusCode::BAD_REQUEST);
    Ok(())
}

async fn vector_http_req(
    app: &axum::Router,
    method: axum::http::Method,
    uri: &str,
    body: Option<serde_json::Value>,
) -> std::result::Result<(axum::http::StatusCode, serde_json::Value), Box<dyn std::error::Error>> {
    use axum::body::{to_bytes, Body};
    use axum::http::Request;
    use tower::ServiceExt;

    let builder = Request::builder().method(method).uri(uri);
    let req = match body {
        Some(json) => builder
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&json)?))?,
        None => builder.body(Body::empty())?,
    };
    let resp = app.clone().oneshot(req).await?;
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1 << 20).await?;
    let parsed = serde_json::from_slice(&bytes).unwrap_or_else(|_| serde_json::json!({}));
    Ok((status, parsed))
}

#[tokio::test]
async fn vector_http_search_rejects_bad_dimension_and_non_finite_without_panic(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    use axum::http::{Method, StatusCode};
    use heliosdb_nano::api::ApiServer;
    use heliosdb_nano::config::ApiConfig;
    use std::sync::Arc;

    let db = Arc::new(EmbeddedDatabase::new_in_memory()?);
    db.create_vector_store_with_options("cos3", 3, "cosine", "hnsw")?;
    db.upsert_vectors_with_options(
        "cos3",
        vec!["d1".to_string()],
        vec![vec![1.0, 0.0, 0.0]],
        None,
        None,
    )?;
    db.upsert_vectors_with_options(
        "cos3",
        vec!["r1".to_string()],
        vec![vec![0.0, 1.0, 0.0]],
        None,
        Some("roll".to_string()),
    )?;
    let (server, _) = ApiServer::from_config("127.0.0.1:0".parse()?, Arc::clone(&db), &ApiConfig::default());
    let app = server.into_router();

    for payload in [
        serde_json::json!({ "vector": [1e40_f64, 0.0, 0.0], "top_k": 5 }),
        serde_json::json!({ "namespace": "roll", "vector": [1e40_f64, 0.0, 0.0], "top_k": 5 }),
        serde_json::json!({ "namespace": "roll", "vector": [1.0, 2.0], "top_k": 5 }),
        serde_json::json!({ "vector": [1.0, 2.0], "top_k": 5 }),
    ] {
        let (st, resp) = vector_http_req(&app, Method::POST, "/v1/vectors/stores/cos3/search", Some(payload)).await?;
        assert_eq!(st, StatusCode::BAD_REQUEST, "invalid query must return 400: {resp}");
    }

    let (st, ok_resp) = vector_http_req(
        &app,
        Method::POST,
        "/v1/vectors/stores/cos3/search",
        Some(serde_json::json!({ "vector": [1.0, 0.0, 0.0], "top_k": 5 })),
    )
    .await?;
    assert_eq!(st, StatusCode::OK, "{ok_resp}");
    Ok(())
}

#[tokio::test]
async fn vector_http_default_namespace_normalization_and_search_isolation(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    use axum::http::{Method, StatusCode};
    use heliosdb_nano::api::ApiServer;
    use heliosdb_nano::config::ApiConfig;
    use std::sync::Arc;

    let db = Arc::new(EmbeddedDatabase::new_in_memory()?);
    db.create_vector_store_with_options("iso", 2, "cosine", "hnsw")?;
    let (server, _) = ApiServer::from_config("127.0.0.1:0".parse()?, Arc::clone(&db), &ApiConfig::default());
    let app = server.into_router();

    for (ns, id, vals) in [
        (Some(""), "shared", [1.0, 0.0]),
        (Some("ns-a"), "shared", [0.99, 0.01]),
        (Some("ns-b"), "shared", [0.0, 1.0]),
        (None, "omitted_only", [0.0, 1.0]),
    ] {
        let body = ns.map_or_else(
            || {
                serde_json::json!({
                    "vectors": [{ "id": id, "values": vals, "metadata": { "tag": "x" } }]
                })
            },
            |ns_val| {
                serde_json::json!({
                    "namespace": ns_val,
                    "vectors": [{ "id": id, "values": vals, "metadata": { "tag": "x" } }]
                })
            },
        );
        let (st, resp) = vector_http_req(&app, Method::POST, "/v1/vectors/stores/iso/upsert", Some(body)).await?;
        assert_eq!(st, StatusCode::OK, "{resp}");
    }

    let (st, f_omitted) = vector_http_req(
        &app,
        Method::GET,
        "/v1/vectors/stores/iso/vectors/omitted_only?namespace=",
        None,
    )
    .await?;
    assert_eq!(st, StatusCode::OK, "{f_omitted}");
    assert_eq!(f_omitted.pointer("/data/0/id"), Some(&serde_json::json!("omitted_only")));

    let (st, f_shared) = vector_http_req(
        &app,
        Method::GET,
        "/v1/vectors/stores/iso/vectors/shared?namespace=",
        None,
    )
    .await?;
    assert_eq!(st, StatusCode::OK, "{f_shared}");
    assert_eq!(f_shared.pointer("/data").and_then(|d| d.as_array()).map(Vec::len), Some(1));
    assert_eq!(f_shared.pointer("/data/0/values/0"), Some(&serde_json::json!(1.0)));

    for search_body in [
        serde_json::json!({ "vector": [1.0, 0.0], "top_k": 10 }),
        serde_json::json!({ "vector": [1.0, 0.0], "top_k": 10, "filter": { "tag": "x" } }),
        serde_json::json!({ "namespace": "", "vector": [1.0, 0.0], "top_k": 10 }),
    ] {
        let (st, s_resp) = vector_http_req(&app, Method::POST, "/v1/vectors/stores/iso/search", Some(search_body)).await?;
        assert_eq!(st, StatusCode::OK, "{s_resp}");
        let results = s_resp
            .pointer("/data/results")
            .and_then(|v| v.as_array())
            .ok_or("missing results")?;
        let ids: Vec<&str> = results
            .iter()
            .filter_map(|r| r.get("id").and_then(|id| id.as_str()))
            .collect();
        assert_eq!(results.len(), 2, "must see only 2 default-namespace records: {s_resp}");
        assert!(ids.contains(&"shared") && ids.contains(&"omitted_only"), "{ids:?}");
    }

    let (st, del_resp) = vector_http_req(
        &app,
        Method::POST,
        "/v1/vectors/stores/iso/delete",
        Some(serde_json::json!({ "ids": ["shared"] })),
    )
    .await?;
    assert_eq!(st, StatusCode::OK, "{del_resp}");
    assert_eq!(del_resp.pointer("/data/deleted_count"), Some(&serde_json::json!(1)));
    assert_eq!(db.fetch_vector_records("iso", vec!["shared".to_string()], Some("ns-a"))?.len(), 1);
    assert_eq!(db.fetch_vector_records("iso", vec!["shared".to_string()], Some("ns-b"))?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn vector_http_hybrid_search_validation_and_namespace_isolation(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    use axum::http::{Method, StatusCode};
    use heliosdb_nano::api::ApiServer;
    use heliosdb_nano::config::ApiConfig;
    use std::sync::Arc;

    let db = Arc::new(EmbeddedDatabase::new_in_memory()?);
    db.create_vector_store_with_options("hyb", 2, "cosine", "hnsw")?;
    let mut meta_a = HashMap::new();
    meta_a.insert("text".to_string(), serde_json::json!("alpha keyword"));
    meta_a.insert("env".to_string(), serde_json::json!("a"));
    let mut meta_b = HashMap::new();
    meta_b.insert("text".to_string(), serde_json::json!("alpha keyword"));
    meta_b.insert("env".to_string(), serde_json::json!("b"));
    db.upsert_vectors_with_options(
        "hyb",
        vec!["doc-a".to_string()],
        vec![vec![1.0, 0.0]],
        Some(vec![meta_a]),
        Some("ns-a".to_string()),
    )?;
    db.upsert_vectors_with_options(
        "hyb",
        vec!["doc-b".to_string()],
        vec![vec![0.0, 1.0]],
        Some(vec![meta_b]),
        Some("ns-b".to_string()),
    )?;
    let (server, _) = ApiServer::from_config("127.0.0.1:0".parse()?, Arc::clone(&db), &ApiConfig::default());
    let app = server.into_router();

    for bad_body in [
        serde_json::json!({ "vector": [1e40_f64, 0.0], "top_k": 5 }),
        serde_json::json!({ "vector": [1.0, 2.0, 3.0], "top_k": 5 }),
        serde_json::json!({ "text": "alpha", "vector": [1.0, 2.0, 3.0], "top_k": 5 }),
        serde_json::json!({ "text": "alpha", "vector": [1e40_f64, 0.0], "top_k": 5 }),
    ] {
        let (st, resp) = vector_http_req(&app, Method::POST, "/v1/vectors/stores/hyb/search/hybrid", Some(bad_body)).await?;
        assert_eq!(st, StatusCode::BAD_REQUEST, "must return 400 not 500: {resp}");
    }

    let (st, h_nsa) = vector_http_req(
        &app,
        Method::POST,
        "/v1/vectors/stores/hyb/search/hybrid",
        Some(serde_json::json!({
            "text": "alpha",
            "vector": [1.0, 0.0],
            "namespace": "ns-a",
            "filter": { "env": "a" },
            "top_k": 5
        })),
    )
    .await?;
    assert_eq!(st, StatusCode::OK, "{h_nsa}");
    assert_eq!(h_nsa.pointer("/data/results").and_then(|v| v.as_array()).map(Vec::len), Some(1));
    assert_eq!(h_nsa.pointer("/data/results/0/id"), Some(&serde_json::json!("doc-a")));

    let (st, h_def) = vector_http_req(
        &app,
        Method::POST,
        "/v1/vectors/stores/hyb/search/hybrid",
        Some(serde_json::json!({
            "text": "alpha",
            "vector": [1.0, 0.0],
            "top_k": 5
        })),
    )
    .await?;
    assert_eq!(st, StatusCode::OK, "{h_def}");
    assert_eq!(h_def.pointer("/data/results").and_then(|v| v.as_array()).map(Vec::len), Some(0));
    Ok(())
}

#[tokio::test]
async fn vector_http_secondary_routes_map_store_and_ai_errors(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    use axum::http::{Method, StatusCode};
    use heliosdb_nano::api::ApiServer;
    use heliosdb_nano::config::ApiConfig;
    use std::sync::Arc;

    let db = Arc::new(EmbeddedDatabase::new_in_memory()?);
    db.create_vector_store_with_options("hyb", 2, "cosine", "hnsw")?;
    let (server, _) = ApiServer::from_config("127.0.0.1:0".parse()?, Arc::clone(&db), &ApiConfig::default());
    let app = server.into_router();

    let (st_missing_txt, _) = vector_http_req(
        &app,
        Method::POST,
        "/v1/vectors/stores/missing/search/text",
        Some(serde_json::json!({ "text": "alpha", "top_k": 5 })),
    )
    .await?;
    assert_eq!(st_missing_txt, StatusCode::NOT_FOUND);

    let (st_missing_hyb, _) = vector_http_req(
        &app,
        Method::POST,
        "/v1/vectors/stores/missing/search/hybrid",
        Some(serde_json::json!({ "vector": [1.0, 0.0], "top_k": 5 })),
    )
    .await?;
    assert_eq!(st_missing_hyb, StatusCode::NOT_FOUND);

    let (st_unconf_ai, _) = vector_http_req(
        &app,
        Method::POST,
        "/v1/vectors/stores/hyb/texts",
        Some(serde_json::json!({ "texts": ["hello"] })),
    )
    .await?;
    assert_eq!(st_unconf_ai, StatusCode::UNPROCESSABLE_ENTITY);
    Ok(())
}

async fn assert_vector_search_finite_scores(
    app: &axum::Router,
    store: &str,
    body: serde_json::Value,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    use axum::http::{Method, StatusCode};

    let uri = format!("/v1/vectors/stores/{store}/search");
    let (st, resp) = vector_http_req(app, Method::POST, &uri, Some(body)).await?;
    assert_eq!(st, StatusCode::OK, "{uri} failed: {resp}");
    let results = resp
        .pointer("/data/results")
        .and_then(|v| v.as_array())
        .ok_or("missing /data/results")?;
    assert!(!results.is_empty(), "expected non-empty results for {uri}: {resp}");
    for hit in results {
        let hit_score = hit
            .get("score")
            .and_then(serde_json::Value::as_f64)
            .ok_or("expected finite numeric score (not null)")?;
        assert!(hit_score.is_finite(), "score must be finite: {resp}");
    }
    Ok(())
}

async fn check_large_cosine_http_store(
    app: &axum::Router,
    store: &str,
    dim: usize,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    use axum::http::{Method, StatusCode};

    let mut v1 = vec![0.0_f64; dim];
    let mut v2 = vec![0.0_f64; dim];
    if let Some(first) = v1.first_mut() {
        *first = 1e20_f64;
    }
    if let Some(first) = v2.first_mut() {
        *first = 1e38_f64;
    }
    let (st, _) = vector_http_req(
        app,
        Method::POST,
        "/v1/vectors/stores",
        Some(serde_json::json!({ "name": store, "dimensions": dim, "metric": "cosine" })),
    )
    .await?;
    assert_eq!(st, StatusCode::CREATED);

    let (st, up_resp) = vector_http_req(
        app,
        Method::POST,
        &format!("/v1/vectors/stores/{store}/upsert"),
        Some(serde_json::json!({
            "vectors": [
                { "id": "a", "values": v1, "metadata": { "k": "v" } },
                { "id": "b", "values": v2, "metadata": { "k": "v" } }
            ]
        })),
    )
    .await?;
    assert_eq!(st, StatusCode::OK, "{up_resp}");

    let (st, ns_resp) = vector_http_req(
        app,
        Method::POST,
        &format!("/v1/vectors/stores/{store}/upsert"),
        Some(serde_json::json!({
            "namespace": "ns-1",
            "vectors": [{ "id": "c", "values": v1, "metadata": { "k": "v" } }]
        })),
    )
    .await?;
    assert_eq!(st, StatusCode::OK, "{ns_resp}");

    assert_vector_search_finite_scores(app, store, serde_json::json!({ "vector": v1, "top_k": 2 })).await?;
    assert_vector_search_finite_scores(
        app,
        store,
        serde_json::json!({ "vector": v1, "top_k": 2, "filter": { "k": "v" } }),
    )
    .await?;
    assert_vector_search_finite_scores(
        app,
        store,
        serde_json::json!({ "vector": v1, "top_k": 2, "namespace": "ns-1" }),
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn vector_http_large_finite_vectors_and_texts_metadata_validation(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    use axum::http::{Method, StatusCode};
    use heliosdb_nano::api::ApiServer;
    use heliosdb_nano::config::ApiConfig;
    use std::sync::Arc;

    let db = Arc::new(EmbeddedDatabase::new_in_memory()?);
    let (server, _) = ApiServer::from_config("127.0.0.1:0".parse()?, Arc::clone(&db), &ApiConfig::default());
    let app = server.into_router();

    // 3-dim (scalar) and 16-dim (AVX2) cosine stores with [1e20, 0, ...] and [1e38, 0, ...]
    check_large_cosine_http_store(&app, "cos_large_3", 3).await?;
    check_large_cosine_http_store(&app, "cos_large_16", 16).await?;

    // Single-vector cosine upsert + search, plus euclidean and dot_product large finite vectors.
    for (name, metric) in [("cos_one", "cosine"), ("euc_large", "euclidean"), ("dot_large", "dot")] {
        let (st, _) = vector_http_req(
            &app,
            Method::POST,
            "/v1/vectors/stores",
            Some(serde_json::json!({ "name": name, "dimensions": 3, "metric": metric })),
        )
        .await?;
        assert_eq!(st, StatusCode::CREATED);
        let (st, up) = vector_http_req(
            &app,
            Method::POST,
            &format!("/v1/vectors/stores/{name}/upsert"),
            Some(serde_json::json!({
                "vectors": [
                    { "id": "v1", "values": [1e20_f64, 0.0, 0.0] },
                    { "id": "v2", "values": [1e38_f64, 0.0, 0.0] }
                ]
            })),
        )
        .await?;
        assert_eq!(st, StatusCode::OK, "{up}");
        assert_vector_search_finite_scores(&app, name, serde_json::json!({ "vector": [1e20_f64, 0.0, 0.0], "top_k": 2 }))
            .await?;
    }

    // /texts must reject mismatched metadatas array lengths with 400 Bad Request (before AI embed).
    for bad_metadatas in [
        serde_json::json!([]),
        serde_json::json!([{ "a": 1 }, { "b": 2 }]),
    ] {
        let (st, err_resp) = vector_http_req(
            &app,
            Method::POST,
            "/v1/vectors/stores/cos_one/texts",
            Some(serde_json::json!({
                "texts": ["only one"],
                "metadatas": bad_metadatas
            })),
        )
        .await?;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{err_resp}");
    }
    Ok(())
}
