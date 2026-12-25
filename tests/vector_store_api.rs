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
