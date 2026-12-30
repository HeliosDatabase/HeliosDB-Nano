//! Pinecone-compatible HTTP API backed by real HeliosDB-Nano SQL tables and HNSW indexes.
//!
//! Differentiators vs. `Pinecone Local`:
//! - Persistent ACID storage on RocksDB + AES-256-GCM TDE
//! - Backing SQL table (`pinecone_<name>`) directly JOINable with relational tables
//! - Copy-on-write branching via `X-Helios-Branch` / `X-HeliosDB-Branch`
//! - Native BM25 hybrid ranking via optional `hybridText` / `alpha` fields on `/query`

#![forbid(unsafe_code)]

use axum::{
    extract::{Path, RawQuery, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value as JsonValue};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::api::caller::Caller;
use crate::api::models::ApiError;
use crate::api::protocol_common::{
    extract_branch_header, open_protocol_session, quote_sql_ident, run_as_role, run_server_meta, sanitize_table_ident,
    ProtocolSessionGuard,
};
use crate::api::server::AppState;
use crate::search::Bm25Index;
use crate::types::Value;
use crate::EmbeddedDatabase;

const META_TABLE: &str = "_hdb_pinecone_indexes";
const MAX_DIMENSION: i32 = 16_384;

#[derive(Debug, Clone)]
struct IndexMeta {
    name: String,
    table_name: String,
    dimension: i32,
    metric: String,
    deletion_protection: String,
    spec: JsonValue,
    tags: JsonValue,
    created_at: String,
}

#[derive(Debug, Deserialize)]
pub struct CreateIndexRequest {
    pub name: String,
    pub dimension: Option<i32>,
    #[serde(default = "default_cosine")]
    pub metric: String,
    #[serde(default)]
    pub vector_type: Option<String>,
    #[serde(default)]
    pub spec: Option<JsonValue>,
    #[serde(default = "default_disabled")]
    pub deletion_protection: String,
    #[serde(default)]
    pub tags: Option<JsonValue>,
}

fn default_cosine() -> String {
    "cosine".to_string()
}

fn default_disabled() -> String {
    "disabled".to_string()
}

#[derive(Debug, Deserialize)]
pub struct ConfigureIndexRequest {
    #[serde(default)]
    pub deletion_protection: Option<String>,
    #[serde(default)]
    pub tags: Option<JsonValue>,
    #[serde(default)]
    pub spec: Option<JsonValue>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SparseValues {
    pub indices: Vec<u32>,
    pub values: Vec<f32>,
}

#[derive(Debug, Deserialize)]
pub struct PineconeVectorInput {
    pub id: String,
    pub values: Vec<f32>,
    #[serde(rename = "sparseValues", default)]
    pub sparse_values: Option<SparseValues>,
    #[serde(default)]
    pub metadata: Option<JsonValue>,
}

#[derive(Debug, Deserialize)]
pub struct UpsertRequest {
    pub vectors: Vec<PineconeVectorInput>,
    #[serde(default)]
    pub namespace: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct QueryRequest {
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(rename = "topK", default = "default_top_k")]
    pub top_k: usize,
    #[serde(default)]
    pub filter: Option<JsonValue>,
    #[serde(rename = "includeValues", default)]
    pub include_values: bool,
    #[serde(rename = "includeMetadata", default)]
    pub include_metadata: bool,
    #[serde(default)]
    pub vector: Option<Vec<f32>>,
    #[serde(rename = "sparseVector", default)]
    pub sparse_vector: Option<SparseValues>,
    #[serde(default)]
    pub id: Option<String>,
    /// HeliosDB-Nano extension: BM25 hybrid query text fused with vector scores.
    #[serde(rename = "hybridText", default)]
    pub hybrid_text: Option<String>,
    /// HeliosDB-Nano extension: dense weight in [0.0, 1.0] for hybrid fusion (default 0.5).
    #[serde(default)]
    pub alpha: Option<f64>,
}

fn default_top_k() -> usize {
    10
}

#[derive(Debug, Deserialize)]
pub struct UpdateVectorRequest {
    pub id: String,
    #[serde(default)]
    pub values: Option<Vec<f32>>,
    #[serde(rename = "sparseValues", default)]
    pub sparse_values: Option<SparseValues>,
    #[serde(rename = "setMetadata", default)]
    pub set_metadata: Option<JsonValue>,
    #[serde(default)]
    pub namespace: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct DeleteVectorsRequest {
    #[serde(default)]
    pub ids: Option<Vec<String>>,
    #[serde(rename = "deleteAll", default)]
    pub delete_all: bool,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub filter: Option<JsonValue>,
}

#[derive(Debug, Default, Deserialize)]
pub struct StatsRequest {
    #[serde(default)]
    pub filter: Option<JsonValue>,
}

fn row_key(namespace: &str, id: &str) -> String {
    format!("{}:{}:{}", namespace.len(), namespace, id)
}

fn ensure_meta_table(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard) -> Result<(), ApiError> {
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {META_TABLE} (\
            name TEXT PRIMARY KEY, \
            table_name TEXT NOT NULL, \
            dimension INT4 NOT NULL, \
            metric TEXT NOT NULL, \
            deletion_protection TEXT NOT NULL DEFAULT 'disabled', \
            spec JSONB NOT NULL DEFAULT '{{}}'::jsonb, \
            tags JSONB NOT NULL DEFAULT '{{}}'::jsonb, \
            created_at TEXT NOT NULL\
        )"
    );
    run_server_meta(db, guard.branch(), || {
        if db.storage.catalog().table_exists(META_TABLE).unwrap_or(false) {
            return Ok(());
        }
        db.execute(&sql).map(|_| ())
    })
    .map_err(ApiError::from)
}

fn val_to_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Json(s) => s.clone(),
        Value::Int4(i) => i.to_string(),
        Value::Int8(i) => i.to_string(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn val_to_json(v: &Value) -> JsonValue {
    match v {
        Value::Json(s) | Value::String(s) => serde_json::from_str(s).unwrap_or_else(|_| json!({})),
        Value::Null => JsonValue::Null,
        other => JsonValue::from(other),
    }
}

fn val_to_i32(v: &Value) -> i32 {
    match v {
        Value::Int2(i) => i32::from(*i),
        Value::Int4(i) => *i,
        Value::Int8(i) => i32::try_from(*i).unwrap_or(0),
        Value::String(s) => s.parse().unwrap_or(0),
        _ => 0,
    }
}

fn parse_meta_row(values: &[Value]) -> Option<IndexMeta> {
    Some(IndexMeta {
        name: val_to_string(values.first()?),
        table_name: val_to_string(values.get(1)?),
        dimension: val_to_i32(values.get(2)?),
        metric: val_to_string(values.get(3)?),
        deletion_protection: val_to_string(values.get(4)?),
        spec: val_to_json(values.get(5)?),
        tags: val_to_json(values.get(6)?),
        created_at: val_to_string(values.get(7)?),
    })
}

fn list_meta(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard) -> Result<Vec<IndexMeta>, ApiError> {
    ensure_meta_table(db, guard)?;
    let sql = format!(
        "SELECT name, table_name, dimension, metric, deletion_protection, spec, tags, created_at \
         FROM {META_TABLE} ORDER BY name"
    );
    let rows = run_server_meta(db, guard.branch(), || db.query_params(&sql, &[])).map_err(ApiError::from)?;
    Ok(rows.iter().filter_map(|t| parse_meta_row(&t.values)).collect())
}

fn get_meta(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    name: &str,
) -> Result<IndexMeta, ApiError> {
    ensure_meta_table(db, guard)?;
    let sql = format!(
        "SELECT name, table_name, dimension, metric, deletion_protection, spec, tags, created_at \
         FROM {META_TABLE} WHERE name = $1"
    );
    let rows = run_server_meta(db, guard.branch(), || {
        db.query_params(&sql, &[Value::String(name.to_string())])
    })
    .map_err(ApiError::from)?;
    rows.first()
        .and_then(|t| parse_meta_row(&t.values))
        .ok_or_else(|| ApiError::not_found(format!("Pinecone index '{name}' not found")))
}

fn resolve_index_name(
    headers: &HeaderMap,
    raw_query: Option<&str>,
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
) -> Result<String, ApiError> {
    if let Some(h) = headers.get("x-pinecone-index").and_then(|v| v.to_str().ok()) {
        let trimmed = h.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }
    if let Some(q) = raw_query {
        for (k, v) in parse_query_pairs(q) {
            if k == "index" && !v.is_empty() {
                return Ok(v);
            }
        }
    }
    let all = list_meta(db, guard)?;
    if all.len() == 1 {
        if let Some(only) = all.first() {
            return Ok(only.name.clone());
        }
    }
    Err(ApiError::bad_request(
        "Specify target index via /indexes/{name}/..., X-Pinecone-Index header, or ?index=<name>",
    ))
}

fn meta_to_json(m: &IndexMeta, headers: &HeaderMap) -> JsonValue {
    let host_base = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("127.0.0.1");
    let spec = if m.spec.is_null() || m.spec == json!({}) {
        json!({ "serverless": { "cloud": "local", "region": "heliosdb-nano" } })
    } else {
        m.spec.clone()
    };
    json!({
        "name": m.name,
        "dimension": m.dimension,
        "metric": m.metric,
        "vector_type": "dense",
        "host": format!("{host_base}/indexes/{}", m.name),
        "spec": spec,
        "deletion_protection": m.deletion_protection,
        "tags": m.tags,
        "status": {
            "ready": true,
            "state": "Ready"
        },
        "created_at": m.created_at,
        "sql_table": m.table_name
    })
}

fn validate_index_name(name: &str) -> Result<(), ApiError> {
    if name.is_empty() || name.len() > 63 {
        return Err(ApiError::bad_request(
            "Pinecone index name must be 1..=63 characters",
        ));
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        return Err(ApiError::bad_request(
            "Pinecone index name must contain only lowercase ASCII letters, digits, and '-'",
        ));
    }
    Ok(())
}

fn normalize_metric(metric: &str) -> Result<(&'static str, &'static str), ApiError> {
    match metric.trim().to_ascii_lowercase().as_str() {
        "cosine" => Ok(("cosine", "cosine")),
        "dotproduct" => Ok(("dotproduct", "inner_product")),
        "euclidean" => Ok(("euclidean", "l2")),
        other => Err(ApiError::bad_request(format!(
            "Unsupported metric '{other}'; expected cosine, dotproduct, or euclidean"
        ))),
    }
}

fn parse_query_pairs(raw: &str) -> Vec<(String, String)> {
    raw.split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let mut parts = pair.splitn(2, '=');
            let k = percent_decode(parts.next().unwrap_or(""));
            let v = percent_decode(parts.next().unwrap_or(""));
            (k, v)
        })
        .collect()
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let Some(&b) = bytes.get(i) else { break };
        if b == b'+' {
            out.push(b' ');
            i += 1;
        } else if b == b'%' && i + 2 < bytes.len() {
            let hi = bytes.get(i + 1).copied().and_then(hex_val);
            let lo = bytes.get(i + 2).copied().and_then(hex_val);
            if let (Some(h), Some(l)) = (hi, lo) {
                out.push((h << 4) | l);
                i += 3;
            } else {
                out.push(b);
                i += 1;
            }
        } else {
            out.push(b);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn open_ctx(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(Arc<EmbeddedDatabase>, ProtocolSessionGuard), ApiError> {
    let role = Caller::resolve(state, headers, &[], None)?.sql_role();
    let branch = extract_branch_header(headers)?;
    let db = Arc::clone(&state.db);
    let guard = open_protocol_session(&db, role.as_deref(), branch.as_deref(), "pinecone")?;
    Ok((db, guard))
}

fn json_not_implemented(feature: &str) -> Response {
    (
        StatusCode::NOT_IMPLEMENTED,
        Json(json!({
            "error": {
                "code": "UNIMPLEMENTED",
                "message": format!("Pinecone feature '{feature}' is not implemented in HeliosDB-Nano")
            },
            "status": 501
        })),
    )
        .into_response()
}

pub async fn not_implemented() -> Response {
    json_not_implemented("endpoint")
}

// ── Control plane ────────────────────────────────────────────────────────────

pub async fn list_indexes(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    let items = list_meta(&db, &guard)?;
    let indexes: Vec<JsonValue> = items.iter().map(|m| meta_to_json(m, &headers)).collect();
    Ok(Json(json!({ "indexes": indexes })))
}

pub async fn create_index(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateIndexRequest>,
) -> Result<Response, ApiError> {
    validate_index_name(&req.name)?;
    if matches!(
        req.vector_type.as_deref().map(str::to_ascii_lowercase).as_deref(),
        Some("sparse")
    ) {
        return Ok(json_not_implemented("sparse-only indexes"));
    }
    let dimension = req
        .dimension
        .ok_or_else(|| ApiError::bad_request("dimension is required for dense indexes"))?;
    if !(1..=MAX_DIMENSION).contains(&dimension) {
        return Err(ApiError::bad_request(format!(
            "dimension must be between 1 and {MAX_DIMENSION}"
        )));
    }
    let (metric_name, sql_metric) = normalize_metric(&req.metric)?;
    let deletion_protection = match req.deletion_protection.as_str() {
        "enabled" => "enabled",
        "disabled" | "" => "disabled",
        other => {
            return Err(ApiError::bad_request(format!(
                "Invalid deletion_protection '{other}'"
            )));
        }
    };

    let (db, guard) = open_ctx(&state, &headers)?;
    ensure_meta_table(&db, &guard)?;
    if get_meta(&db, &guard, &req.name).is_ok() {
        return Err(ApiError::conflict(format!(
            "Pinecone index '{}' already exists",
            req.name
        )));
    }

    let table_name = sanitize_table_ident("pinecone", &req.name);
    let q_table = quote_sql_ident(&table_name)?;
    let idx_ns_name = format!("{table_name}_ns_id_idx");
    let q_ns_idx = quote_sql_ident(&idx_ns_name)?;
    let idx_hnsw_name = format!("{table_name}_hnsw_idx");
    let q_hnsw_idx = quote_sql_ident(&idx_hnsw_name)?;

    run_as_role(guard.catalog_role(), || -> Result<(), ApiError> {
        let create_sql = format!(
            "CREATE TABLE IF NOT EXISTS {q_table} (\
                row_key TEXT PRIMARY KEY, \
                id TEXT NOT NULL, \
                namespace TEXT NOT NULL DEFAULT '', \
                embedding VECTOR({dimension}) NOT NULL, \
                metadata JSONB NOT NULL DEFAULT '{{}}'::jsonb, \
                sparse_indices JSONB, \
                sparse_values JSONB, \
                text_content TEXT\
            )"
        );
        db.execute_for_session(guard.session_id(), &create_sql)
            .map_err(ApiError::from)?;
        let ns_idx_sql = format!("CREATE INDEX IF NOT EXISTS {q_ns_idx} ON {q_table} (namespace, id)");
        db.execute_for_session(guard.session_id(), &ns_idx_sql)
            .map_err(ApiError::from)?;

        let want_persistent = !db.storage.is_in_memory();
        let hnsw_sql = format!(
            "CREATE INDEX IF NOT EXISTS {q_hnsw_idx} ON {q_table} USING HNSW (embedding) \
             WITH (metric = '{sql_metric}', persistent = {want_persistent})"
        );
        if want_persistent {
            if db.execute_for_session(guard.session_id(), &hnsw_sql).is_err() {
                let fallback_sql = format!(
                    "CREATE INDEX IF NOT EXISTS {q_hnsw_idx} ON {q_table} USING HNSW (embedding) \
                     WITH (metric = '{sql_metric}', persistent = false)"
                );
                db.execute_for_session(guard.session_id(), &fallback_sql)
                    .map_err(ApiError::from)?;
            }
        } else {
            db.execute_for_session(guard.session_id(), &hnsw_sql)
                .map_err(ApiError::from)?;
        }

        Ok(())
    })?;

    let spec_json = req
        .spec
        .clone()
        .unwrap_or_else(|| json!({ "serverless": { "cloud": "local", "region": "heliosdb-nano" } }));
    let tags_json = req.tags.clone().unwrap_or_else(|| json!({}));
    let created_at = chrono::Utc::now().to_rfc3339();
    let insert_sql = format!(
        "INSERT INTO {META_TABLE} \
         (name, table_name, dimension, metric, deletion_protection, spec, tags, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)"
    );
    run_server_meta(&db, guard.branch(), || {
        db.execute_params(
            &insert_sql,
            &[
                Value::String(req.name.clone()),
                Value::String(table_name.clone()),
                Value::Int4(dimension),
                Value::String(metric_name.to_string()),
                Value::String(deletion_protection.to_string()),
                Value::Json(spec_json.to_string()),
                Value::Json(tags_json.to_string()),
                Value::String(created_at.clone()),
            ],
        )
    })
    .map_err(ApiError::from)?;

    let meta = IndexMeta {
        name: req.name,
        table_name,
        dimension,
        metric: metric_name.to_string(),
        deletion_protection: deletion_protection.to_string(),
        spec: req.spec.unwrap_or_else(|| json!({})),
        tags: req.tags.unwrap_or_else(|| json!({})),
        created_at: chrono::Utc::now().to_rfc3339(),
    };
    Ok((StatusCode::CREATED, Json(meta_to_json(&meta, &headers))).into_response())
}

pub async fn describe_index(
    State(state): State<AppState>,
    Path(index_name): Path<String>,
    headers: HeaderMap,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    let meta = get_meta(&db, &guard, &index_name)?;
    Ok(Json(meta_to_json(&meta, &headers)))
}

pub async fn configure_index(
    State(state): State<AppState>,
    Path(index_name): Path<String>,
    headers: HeaderMap,
    Json(req): Json<ConfigureIndexRequest>,
) -> Result<Response, ApiError> {
    if let Some(ref spec) = req.spec {
        if spec.get("pod").is_some() {
            return Ok(json_not_implemented("pod replica scaling"));
        }
    }
    let (db, guard) = open_ctx(&state, &headers)?;
    let mut meta = get_meta(&db, &guard, &index_name)?;
    if let Some(dp) = req.deletion_protection {
        match dp.as_str() {
            "enabled" | "disabled" => meta.deletion_protection = dp,
            other => {
                return Err(ApiError::bad_request(format!(
                    "Invalid deletion_protection '{other}'"
                )));
            }
        }
    }
    if let Some(tags) = req.tags {
        meta.tags = tags;
    }
    run_as_role(guard.catalog_role(), || {
        db.with_request_branch_scope(guard.branch(), || {
            crate::privileges::gate::check_relation_owner(&db.storage, &meta.table_name)
        })
    })
    .map_err(ApiError::from)?;
    let sql = format!(
        "UPDATE {META_TABLE} SET deletion_protection = $1, tags = $2 WHERE name = $3"
    );
    run_server_meta(&db, guard.branch(), || {
        db.execute_params(
            &sql,
            &[
                Value::String(meta.deletion_protection.clone()),
                Value::Json(meta.tags.to_string()),
                Value::String(meta.name.clone()),
            ],
        )
    })
    .map_err(ApiError::from)?;
    Ok((StatusCode::OK, Json(meta_to_json(&meta, &headers))).into_response())
}

pub async fn delete_index(
    State(state): State<AppState>,
    Path(index_name): Path<String>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    let meta = get_meta(&db, &guard, &index_name)?;
    if meta.deletion_protection == "enabled" {
        return Err(ApiError::bad_request(format!(
            "Deletion protection is enabled for index '{index_name}'"
        )));
    }
    let q_table = quote_sql_ident(&meta.table_name)?;
    run_as_role(guard.catalog_role(), || -> Result<(), ApiError> {
        let drop_sql = format!("DROP TABLE IF EXISTS {q_table}");
        db.execute_for_session(guard.session_id(), &drop_sql)
            .map_err(ApiError::from)?;
        Ok(())
    })?;
    let del_sql = format!("DELETE FROM {META_TABLE} WHERE name = $1");
    run_server_meta(&db, guard.branch(), || {
        db.execute_params(&del_sql, &[Value::String(index_name)])
    })
    .map_err(ApiError::from)?;
    Ok(StatusCode::ACCEPTED)
}

// ── Data plane route wrappers ────────────────────────────────────────────────

pub async fn upsert_by_path(
    State(state): State<AppState>,
    Path(index_name): Path<String>,
    headers: HeaderMap,
    Json(req): Json<UpsertRequest>,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    upsert_impl(&db, &guard, &index_name, req)
}

pub async fn upsert_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_q): RawQuery,
    Json(req): Json<UpsertRequest>,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    let index_name = resolve_index_name(&headers, raw_q.as_deref(), &db, &guard)?;
    upsert_impl(&db, &guard, &index_name, req)
}

pub async fn query_by_path(
    State(state): State<AppState>,
    Path(index_name): Path<String>,
    headers: HeaderMap,
    Json(req): Json<QueryRequest>,
) -> Result<Json<JsonValue>, ApiError> {
    let branch = extract_branch_header(&headers)?;
    let (db, guard) = open_ctx(&state, &headers)?;
    query_impl(&db, &guard, &index_name, branch.as_deref(), req)
}

pub async fn query_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_q): RawQuery,
    Json(req): Json<QueryRequest>,
) -> Result<Json<JsonValue>, ApiError> {
    let branch = extract_branch_header(&headers)?;
    let (db, guard) = open_ctx(&state, &headers)?;
    let index_name = resolve_index_name(&headers, raw_q.as_deref(), &db, &guard)?;
    query_impl(&db, &guard, &index_name, branch.as_deref(), req)
}

pub async fn fetch_by_path(
    State(state): State<AppState>,
    Path(index_name): Path<String>,
    headers: HeaderMap,
    RawQuery(raw_q): RawQuery,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    fetch_impl(&db, &guard, &index_name, raw_q.as_deref())
}

pub async fn fetch_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_q): RawQuery,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    let index_name = resolve_index_name(&headers, raw_q.as_deref(), &db, &guard)?;
    fetch_impl(&db, &guard, &index_name, raw_q.as_deref())
}

pub async fn update_by_path(
    State(state): State<AppState>,
    Path(index_name): Path<String>,
    headers: HeaderMap,
    Json(req): Json<UpdateVectorRequest>,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    update_impl(&db, &guard, &index_name, req)
}

pub async fn update_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_q): RawQuery,
    Json(req): Json<UpdateVectorRequest>,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    let index_name = resolve_index_name(&headers, raw_q.as_deref(), &db, &guard)?;
    update_impl(&db, &guard, &index_name, req)
}

pub async fn delete_by_path(
    State(state): State<AppState>,
    Path(index_name): Path<String>,
    headers: HeaderMap,
    Json(req): Json<DeleteVectorsRequest>,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    delete_impl(&db, &guard, &index_name, req)
}

pub async fn delete_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_q): RawQuery,
    Json(req): Json<DeleteVectorsRequest>,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    let index_name = resolve_index_name(&headers, raw_q.as_deref(), &db, &guard)?;
    delete_impl(&db, &guard, &index_name, req)
}

pub async fn list_vectors_by_path(
    State(state): State<AppState>,
    Path(index_name): Path<String>,
    headers: HeaderMap,
    RawQuery(raw_q): RawQuery,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    list_vectors_impl(&db, &guard, &index_name, raw_q.as_deref())
}

pub async fn list_vectors_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_q): RawQuery,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    let index_name = resolve_index_name(&headers, raw_q.as_deref(), &db, &guard)?;
    list_vectors_impl(&db, &guard, &index_name, raw_q.as_deref())
}

pub async fn stats_by_path(
    State(state): State<AppState>,
    Path(index_name): Path<String>,
    headers: HeaderMap,
    body: Option<Json<StatsRequest>>,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    stats_impl(&db, &guard, &index_name, body.map(|b| b.0).unwrap_or_default())
}

pub async fn stats_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_q): RawQuery,
    body: Option<Json<StatsRequest>>,
) -> Result<Json<JsonValue>, ApiError> {
    let (db, guard) = open_ctx(&state, &headers)?;
    let index_name = resolve_index_name(&headers, raw_q.as_deref(), &db, &guard)?;
    stats_impl(&db, &guard, &index_name, body.map(|b| b.0).unwrap_or_default())
}

// ── Data plane implementations ───────────────────────────────────────────────

fn upsert_impl(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    index_name: &str,
    req: UpsertRequest,
) -> Result<Json<JsonValue>, ApiError> {
    let meta = get_meta(db, guard, index_name)?;
    let q_table = quote_sql_ident(&meta.table_name)?;
    let ns = req.namespace.unwrap_or_default();
    let expected_dim = usize::try_from(meta.dimension).unwrap_or(0);

    for v in &req.vectors {
        if v.id.is_empty() {
            return Err(ApiError::bad_request("Vector id must not be empty"));
        }
        if v.values.len() != expected_dim {
            return Err(ApiError::bad_request(format!(
                "Vector '{}' has dimension {}; index '{}' requires {}",
                v.id,
                v.values.len(),
                index_name,
                expected_dim
            )));
        }
        if !v.values.iter().all(|f| f.is_finite()) {
            return Err(ApiError::bad_request(format!(
                "Vector '{}' contains non-finite float values",
                v.id
            )));
        }
        if let Some(ref sp) = v.sparse_values {
            if sp.indices.len() != sp.values.len() {
                return Err(ApiError::bad_request(format!(
                    "Vector '{}' sparseValues indices and values lengths must match",
                    v.id
                )));
            }
            if !sp.values.iter().all(|f| f.is_finite()) {
                return Err(ApiError::bad_request(format!(
                    "Vector '{}' sparseValues contains non-finite float values",
                    v.id
                )));
            }
        }
    }

    let upsert_sql = format!(
        "INSERT INTO {q_table} (row_key, id, namespace, embedding, metadata, sparse_indices, sparse_values, text_content) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
         ON CONFLICT (row_key) DO UPDATE SET \
             embedding = EXCLUDED.embedding, \
             metadata = EXCLUDED.metadata, \
             sparse_indices = EXCLUDED.sparse_indices, \
             sparse_values = EXCLUDED.sparse_values, \
             text_content = EXCLUDED.text_content"
    );

    let count = req.vectors.len();
    run_as_role(guard.catalog_role(), || -> Result<(), ApiError> {
        let sid = guard.session_id();
        db.begin_transaction_for_session(sid).map_err(ApiError::from)?;
        for v in req.vectors {
            let rk = row_key(&ns, &v.id);
            let meta_json = v.metadata.unwrap_or_else(|| json!({}));
            let text_content = meta_json
                .get("text")
                .and_then(JsonValue::as_str)
                .map(ToOwned::to_owned);
            let (sp_idx, sp_val) = match v.sparse_values {
                Some(sp) => (
                    Value::Json(serde_json::to_string(&sp.indices).unwrap_or_else(|_| "[]".to_string())),
                    Value::Json(serde_json::to_string(&sp.values).unwrap_or_else(|_| "[]".to_string())),
                ),
                None => (Value::Null, Value::Null),
            };
            let text_param = text_content.map_or(Value::Null, Value::String);
            if let Err(e) = db.execute_params_for_session(
                sid,
                &upsert_sql,
                &[
                    Value::String(rk),
                    Value::String(v.id),
                    Value::String(ns.clone()),
                    Value::Vector(v.values),
                    Value::Json(meta_json.to_string()),
                    sp_idx,
                    sp_val,
                    text_param,
                ],
            ) {
                let _ = db.rollback_transaction_for_session(sid);
                return Err(ApiError::from(e));
            }
        }
        if let Err(e) = db.commit_transaction_for_session(sid) {
            let _ = db.rollback_transaction_for_session(sid);
            return Err(ApiError::from(e));
        }
        Ok(())
    })?;

    Ok(Json(json!({ "upsertedCount": count })))
}

struct StoredRow {
    row_key: String,
    id: String,
    namespace: String,
    embedding: Vec<f32>,
    metadata: JsonValue,
    sparse_values: Option<SparseValues>,
    text_content: Option<String>,
}

fn parse_stored_row(values: &[Value]) -> Option<StoredRow> {
    let rk = val_to_string(values.first()?);
    let id = val_to_string(values.get(1)?);
    let namespace = val_to_string(values.get(2)?);
    let embedding = match values.get(3)? {
        Value::Vector(vec) => vec.clone(),
        _ => return None,
    };
    let metadata = val_to_json(values.get(4)?);
    let sparse_values = match (values.get(5), values.get(6)) {
        (Some(Value::Json(idx_s) | Value::String(idx_s)), Some(Value::Json(val_s) | Value::String(val_s))) => {
            let indices: Option<Vec<u32>> = serde_json::from_str(idx_s).ok();
            let vals: Option<Vec<f32>> = serde_json::from_str(val_s).ok();
            match (indices, vals) {
                (Some(i), Some(v)) if i.len() == v.len() => Some(SparseValues { indices: i, values: v }),
                _ => None,
            }
        }
        _ => None,
    };
    let text_content = match values.get(7) {
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => metadata.get("text").and_then(JsonValue::as_str).map(ToOwned::to_owned),
    };
    Some(StoredRow {
        row_key: rk,
        id,
        namespace,
        embedding,
        metadata,
        sparse_values,
        text_content,
    })
}

fn load_namespace_rows(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    table_name: &str,
    namespace: Option<&str>,
) -> Result<Vec<StoredRow>, ApiError> {
    let q_table = quote_sql_ident(table_name)?;
    let rows = if let Some(ns) = namespace {
        let sql = format!(
            "SELECT row_key, id, namespace, embedding, metadata, sparse_indices, sparse_values, text_content \
             FROM {q_table} WHERE namespace = $1"
        );
        run_as_role(guard.catalog_role(), || {
            db.query_params_for_session(guard.session_id(), &sql, &[Value::String(ns.to_string())])
        })
        .map_err(ApiError::from)?
    } else {
        let sql = format!(
            "SELECT row_key, id, namespace, embedding, metadata, sparse_indices, sparse_values, text_content \
             FROM {q_table}"
        );
        run_as_role(guard.catalog_role(), || {
            db.query_params_for_session(guard.session_id(), &sql, &[])
        })
        .map_err(ApiError::from)?
    };
    Ok(rows.iter().filter_map(|t| parse_stored_row(&t.values)).collect())
}

fn query_impl(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    index_name: &str,
    branch: Option<&str>,
    req: QueryRequest,
) -> Result<Json<JsonValue>, ApiError> {
    let meta = get_meta(db, guard, index_name)?;
    let ns = req.namespace.clone().unwrap_or_default();
    let expected_dim = usize::try_from(meta.dimension).unwrap_or(0);

    // Resolve query vector (either directly provided or fetched via `id`).
    let query_vec: Option<Vec<f32>> = if let Some(ref vec) = req.vector {
        if vec.len() != expected_dim {
            return Err(ApiError::bad_request(format!(
                "Query vector has dimension {}; index '{}' requires {}",
                vec.len(),
                index_name,
                expected_dim
            )));
        }
        if !vec.iter().all(|f| f.is_finite()) {
            return Err(ApiError::bad_request(
                "Query vector contains non-finite float values",
            ));
        }
        Some(vec.clone())
    } else if let Some(ref target_id) = req.id {
        let q_table = quote_sql_ident(&meta.table_name)?;
        let rk = row_key(&ns, target_id);
        let sql = format!(
            "SELECT row_key, id, namespace, embedding, metadata, sparse_indices, sparse_values, text_content \
             FROM {q_table} WHERE row_key = $1"
        );
        let rows = run_as_role(guard.catalog_role(), || {
            db.query_params_for_session(guard.session_id(), &sql, &[Value::String(rk)])
        })
        .map_err(ApiError::from)?;
        match rows.first().and_then(|t| parse_stored_row(&t.values)) {
            Some(r) => Some(r.embedding),
            None => {
                return Ok(Json(json!({
                    "matches": [],
                    "namespace": ns,
                    "usage": { "readUnits": 1 }
                })));
            }
        }
    } else {
        None
    };

    if query_vec.is_none() && req.sparse_vector.is_none() && req.hybrid_text.is_none() {
        return Err(ApiError::bad_request(
            "Query requires one of 'vector', 'id', 'sparseVector', or 'hybridText'",
        ));
    }
    if let Some(ref sp) = req.sparse_vector {
        if sp.indices.len() != sp.values.len() {
            return Err(ApiError::bad_request(
                "Query sparseVector indices and values lengths must match",
            ));
        }
        if !sp.values.iter().all(|f| f.is_finite()) {
            return Err(ApiError::bad_request(
                "Query sparseVector contains non-finite float values",
            ));
        }
    }

    if let Some(ref filter) = req.filter {
        validate_filter(filter)?;
    }

    // Fast HNSW SQL path: unfiltered dense query on `main` with default namespace.
    let on_main = branch.is_none() || branch == Some("main");
    if on_main
        && ns.is_empty()
        && req.filter.is_none()
        && req.sparse_vector.is_none()
        && req.hybrid_text.is_none()
        && req.top_k > 0
    {
        if let Some(ref qvec) = query_vec {
            if let Ok(fast) = try_hnsw_fast_query(db, guard, &meta, qvec, &req) {
                if let Some(matches) = fast {
                    return Ok(Json(json!({
                        "matches": matches,
                        "namespace": ns,
                        "usage": { "readUnits": 1 }
                    })));
                }
            }
        }
    }

    // Filtered / namespace / branch / sparse / BM25-hybrid path.
    let rows = load_namespace_rows(db, guard, &meta.table_name, Some(&ns))?;
    let mut filtered: Vec<StoredRow> = Vec::with_capacity(rows.len());
    for row in rows {
        if let Some(ref filter) = req.filter {
            if !eval_filter(filter, &row.metadata)? {
                continue;
            }
        }
        filtered.push(row);
    }

    let bm25_scores: HashMap<usize, f64> = if let Some(ref text_q) = req.hybrid_text {
        let idx = Bm25Index::new();
        for (i, r) in filtered.iter().enumerate() {
            if let Some(ref text) = r.text_content {
                idx.add_document(i as u64, text);
            }
        }
        idx.score(text_q, None)
            .into_iter()
            .filter_map(|s| usize::try_from(s.doc_id).ok().map(|i| (i, s.score)))
            .collect()
    } else {
        HashMap::new()
    };

    let max_bm25 = bm25_scores
        .values()
        .copied()
        .fold(0.0_f64, f64::max)
        .max(1e-9);
    let alpha = req.alpha.unwrap_or(0.5).clamp(0.0, 1.0);
    let lower_is_better = meta.metric == "euclidean" && req.hybrid_text.is_none() && req.sparse_vector.is_none();

    let mut scored: Vec<(usize, f64)> = filtered
        .iter()
        .enumerate()
        .map(|(i, row)| {
            let dense_score = if let Some(ref qvec) = query_vec {
                score_dense(&meta.metric, qvec, &row.embedding)
            } else {
                0.0_f64
            };
            let sparse_score = match (&req.sparse_vector, &row.sparse_values) {
                (Some(qs), Some(rs)) => sparse_dot(qs, rs),
                _ => 0.0_f64,
            };
            let final_score = if req.hybrid_text.is_some() {
                let norm_dense = if meta.metric == "euclidean" {
                    1.0 / (1.0 + dense_score.max(0.0))
                } else {
                    dense_score
                };
                let norm_bm25 = bm25_scores.get(&i).copied().unwrap_or(0.0) / max_bm25;
                alpha * norm_dense + (1.0 - alpha) * norm_bm25 + sparse_score
            } else {
                dense_score + sparse_score
            };
            (i, final_score)
        })
        .collect();

    scored.sort_by(|a, b| {
        if lower_is_better {
            a.1.total_cmp(&b.1)
        } else {
            b.1.total_cmp(&a.1)
        }
    });
    scored.truncate(req.top_k);

    let matches: Vec<JsonValue> = scored
        .into_iter()
        .filter_map(|(i, score)| {
            let row = filtered.get(i)?;
            let mut obj = Map::new();
            obj.insert("id".to_string(), JsonValue::String(row.id.clone()));
            obj.insert("score".to_string(), json!(sanitize_json_score(score)));
            if req.include_values {
                obj.insert("values".to_string(), json!(row.embedding));
                if let Some(ref sp) = row.sparse_values {
                    obj.insert("sparseValues".to_string(), json!(sp));
                }
            }
            if req.include_metadata {
                obj.insert("metadata".to_string(), row.metadata.clone());
            }
            Some(JsonValue::Object(obj))
        })
        .collect();

    Ok(Json(json!({
        "matches": matches,
        "namespace": ns,
        "usage": { "readUnits": 1 }
    })))
}

fn try_hnsw_fast_query(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    meta: &IndexMeta,
    qvec: &[f32],
    req: &QueryRequest,
) -> Result<Option<Vec<JsonValue>>, ApiError> {
    // Only use fast SQL ORDER BY when all rows are in default namespace.
    let q_table = quote_sql_ident(&meta.table_name)?;
    let check_sql = format!("SELECT 1 FROM {q_table} WHERE namespace <> '' LIMIT 1");
    let non_default = run_as_role(guard.catalog_role(), || {
        db.query_params_for_session(guard.session_id(), &check_sql, &[])
    })
    .map_err(ApiError::from)?;
    if !non_default.is_empty() {
        return Ok(None);
    }

    let op = match meta.metric.as_str() {
        "cosine" => "<=>",
        "dotproduct" => "<#>",
        "euclidean" => "<->",
        _ => return Ok(None),
    };
    let sql = format!(
        "SELECT row_key, id, namespace, embedding, metadata, sparse_indices, sparse_values, text_content \
         FROM {q_table} ORDER BY embedding {op} $1 LIMIT {}",
        req.top_k
    );
    let rows = run_as_role(guard.catalog_role(), || {
        db.query_params_for_session(guard.session_id(), &sql, &[Value::Vector(qvec.to_vec())])
    })
    .map_err(ApiError::from)?;

    let mut matches = Vec::with_capacity(rows.len());
    for t in &rows {
        let Some(row) = parse_stored_row(&t.values) else {
            continue;
        };
        let score = sanitize_json_score(score_dense(&meta.metric, qvec, &row.embedding));
        let mut obj = Map::new();
        obj.insert("id".to_string(), JsonValue::String(row.id));
        obj.insert("score".to_string(), json!(score));
        if req.include_values {
            obj.insert("values".to_string(), json!(row.embedding));
            if let Some(ref sp) = row.sparse_values {
                obj.insert("sparseValues".to_string(), json!(sp));
            }
        }
        if req.include_metadata {
            obj.insert("metadata".to_string(), row.metadata);
        }
        matches.push(JsonValue::Object(obj));
    }
    Ok(Some(matches))
}

fn sanitize_json_score(score: f64) -> f64 {
    if score.is_finite() {
        score
    } else if score.is_nan() {
        0.0
    } else if score.is_sign_positive() {
        f64::MAX
    } else {
        -f64::MAX
    }
}

fn score_dense(metric: &str, a: &[f32], b: &[f32]) -> f64 {
    match metric {
        "cosine" => 1.0 - f64::from(crate::vector::cosine_distance(a, b)),
        "dotproduct" => a
            .iter()
            .zip(b.iter())
            .map(|(x, y)| f64::from(*x) * f64::from(*y))
            .sum(),
        "euclidean" => a
            .iter()
            .zip(b.iter())
            .map(|(x, y)| {
                let d = f64::from(*x) - f64::from(*y);
                d * d
            })
            .sum(),
        _ => 0.0,
    }
}

fn sparse_dot(a: &SparseValues, b: &SparseValues) -> f64 {
    let mut map: HashMap<u32, f32> = HashMap::with_capacity(a.indices.len());
    for (idx, val) in a.indices.iter().zip(a.values.iter()) {
        map.insert(*idx, *val);
    }
    let mut total = 0.0_f64;
    for (idx, val) in b.indices.iter().zip(b.values.iter()) {
        if let Some(av) = map.get(idx) {
            total += f64::from(*av) * f64::from(*val);
        }
    }
    total
}

fn fetch_impl(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    index_name: &str,
    raw_query: Option<&str>,
) -> Result<Json<JsonValue>, ApiError> {
    let meta = get_meta(db, guard, index_name)?;
    let mut ids: Vec<String> = Vec::new();
    let mut ns = String::new();
    if let Some(q) = raw_query {
        for (k, v) in parse_query_pairs(q) {
            match k.as_str() {
                "ids" if !v.is_empty() => ids.push(v),
                "namespace" => ns = v,
                _ => {}
            }
        }
    }
    if ids.is_empty() {
        return Err(ApiError::bad_request("At least one 'ids' query parameter is required"));
    }

    let q_table = quote_sql_ident(&meta.table_name)?;
    let sql = format!(
        "SELECT row_key, id, namespace, embedding, metadata, sparse_indices, sparse_values, text_content \
         FROM {q_table} WHERE row_key = $1"
    );
    let mut vectors_map = Map::new();
    run_as_role(guard.catalog_role(), || -> Result<(), ApiError> {
        for id in ids {
            let rk = row_key(&ns, &id);
            let rows = db
                .query_params_for_session(guard.session_id(), &sql, &[Value::String(rk)])
                .map_err(ApiError::from)?;
            if let Some(row) = rows.first().and_then(|t| parse_stored_row(&t.values)) {
                let mut obj = Map::new();
                obj.insert("id".to_string(), JsonValue::String(row.id.clone()));
                obj.insert("values".to_string(), json!(row.embedding));
                if let Some(sp) = row.sparse_values {
                    obj.insert("sparseValues".to_string(), json!(sp));
                }
                if row.metadata != json!({}) {
                    obj.insert("metadata".to_string(), row.metadata);
                }
                vectors_map.insert(row.id, JsonValue::Object(obj));
            }
        }
        Ok(())
    })?;

    Ok(Json(json!({
        "vectors": vectors_map,
        "namespace": ns,
        "usage": { "readUnits": 1 }
    })))
}

fn update_impl(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    index_name: &str,
    req: UpdateVectorRequest,
) -> Result<Json<JsonValue>, ApiError> {
    let meta = get_meta(db, guard, index_name)?;
    let ns = req.namespace.unwrap_or_default();
    let expected_dim = usize::try_from(meta.dimension).unwrap_or(0);
    if let Some(ref vals) = req.values {
        if vals.len() != expected_dim {
            return Err(ApiError::bad_request(format!(
                "Vector '{}' has dimension {}; index '{}' requires {}",
                req.id,
                vals.len(),
                index_name,
                expected_dim
            )));
        }
        if !vals.iter().all(|f| f.is_finite()) {
            return Err(ApiError::bad_request(format!(
                "Vector '{}' contains non-finite float values",
                req.id
            )));
        }
    }
    if let Some(ref sp) = req.sparse_values {
        if sp.indices.len() != sp.values.len() {
            return Err(ApiError::bad_request(format!(
                "Vector '{}' sparseValues indices and values lengths must match",
                req.id
            )));
        }
        if !sp.values.iter().all(|f| f.is_finite()) {
            return Err(ApiError::bad_request(format!(
                "Vector '{}' sparseValues contains non-finite float values",
                req.id
            )));
        }
    }
    let q_table = quote_sql_ident(&meta.table_name)?;
    let rk = row_key(&ns, &req.id);
    let select_sql = format!(
        "SELECT row_key, id, namespace, embedding, metadata, sparse_indices, sparse_values, text_content \
         FROM {q_table} WHERE row_key = $1"
    );
    let rows = run_as_role(guard.catalog_role(), || {
        db.query_params_for_session(guard.session_id(), &select_sql, &[Value::String(rk.clone())])
    })
    .map_err(ApiError::from)?;
    let Some(existing) = rows.first().and_then(|t| parse_stored_row(&t.values)) else {
        return Ok(Json(json!({})));
    };

    let new_vec = req.values.unwrap_or(existing.embedding);
    let mut new_meta = existing.metadata;
    if let Some(JsonValue::Object(patch)) = req.set_metadata {
        if let JsonValue::Object(ref mut base) = new_meta {
            for (k, v) in patch {
                base.insert(k, v);
            }
        } else {
            new_meta = JsonValue::Object(patch);
        }
    }
    let new_sparse = req.sparse_values.or(existing.sparse_values);
    let (sp_idx, sp_val) = match new_sparse {
        Some(sp) => (
            Value::Json(serde_json::to_string(&sp.indices).unwrap_or_else(|_| "[]".to_string())),
            Value::Json(serde_json::to_string(&sp.values).unwrap_or_else(|_| "[]".to_string())),
        ),
        None => (Value::Null, Value::Null),
    };
    let text_param = new_meta
        .get("text")
        .and_then(JsonValue::as_str)
        .map_or(Value::Null, |s| Value::String(s.to_string()));

    let update_sql = format!(
        "UPDATE {q_table} SET embedding = $1, metadata = $2, sparse_indices = $3, sparse_values = $4, text_content = $5 \
         WHERE row_key = $6"
    );
    run_as_role(guard.catalog_role(), || {
        db.execute_params_for_session(
            guard.session_id(),
            &update_sql,
            &[
                Value::Vector(new_vec),
                Value::Json(new_meta.to_string()),
                sp_idx,
                sp_val,
                text_param,
                Value::String(rk),
            ],
        )
    })
    .map_err(ApiError::from)?;
    Ok(Json(json!({})))
}

fn delete_impl(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    index_name: &str,
    req: DeleteVectorsRequest,
) -> Result<Json<JsonValue>, ApiError> {
    let meta = get_meta(db, guard, index_name)?;
    let ns = req.namespace.unwrap_or_default();
    let q_table = quote_sql_ident(&meta.table_name)?;

    if req.delete_all {
        let sql = format!("DELETE FROM {q_table} WHERE namespace = $1");
        run_as_role(guard.catalog_role(), || {
            db.execute_params_for_session(guard.session_id(), &sql, &[Value::String(ns)])
        })
        .map_err(ApiError::from)?;
        return Ok(Json(json!({})));
    }

    if let Some(ref filter) = req.filter {
        validate_filter(filter)?;
        let rows = load_namespace_rows(db, guard, &meta.table_name, Some(&ns))?;
        let del_sql = format!("DELETE FROM {q_table} WHERE row_key = $1");
        run_as_role(guard.catalog_role(), || -> Result<(), ApiError> {
            for row in rows {
                if eval_filter(filter, &row.metadata)? {
                    db.execute_params_for_session(
                        guard.session_id(),
                        &del_sql,
                        &[Value::String(row.row_key)],
                    )
                    .map_err(ApiError::from)?;
                }
            }
            Ok(())
        })?;
        return Ok(Json(json!({})));
    }

    if let Some(ids) = req.ids {
        let del_sql = format!("DELETE FROM {q_table} WHERE row_key = $1");
        run_as_role(guard.catalog_role(), || -> Result<(), ApiError> {
            for id in ids {
                let rk = row_key(&ns, &id);
                db.execute_params_for_session(guard.session_id(), &del_sql, &[Value::String(rk)])
                    .map_err(ApiError::from)?;
            }
            Ok(())
        })?;
        return Ok(Json(json!({})));
    }

    Err(ApiError::bad_request(
        "Delete requires 'ids', 'filter', or 'deleteAll: true'",
    ))
}

fn list_vectors_impl(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    index_name: &str,
    raw_query: Option<&str>,
) -> Result<Json<JsonValue>, ApiError> {
    let meta = get_meta(db, guard, index_name)?;
    let mut prefix = String::new();
    let mut limit: usize = 100;
    let mut token_after: Option<String> = None;
    let mut ns = String::new();
    if let Some(q) = raw_query {
        for (k, v) in parse_query_pairs(q) {
            match k.as_str() {
                "prefix" => prefix = v,
                "limit" => {
                    if let Ok(n) = v.parse::<usize>() {
                        limit = n.clamp(1, 1000);
                    }
                }
                "paginationToken" if !v.is_empty() => token_after = Some(v),
                "namespace" => ns = v,
                _ => {}
            }
        }
    }

    let q_table = quote_sql_ident(&meta.table_name)?;
    let sql = format!("SELECT id FROM {q_table} WHERE namespace = $1 ORDER BY id");
    let rows = run_as_role(guard.catalog_role(), || {
        db.query_params_for_session(guard.session_id(), &sql, &[Value::String(ns.clone())])
    })
    .map_err(ApiError::from)?;

    let matched: Vec<String> = rows
        .iter()
        .filter_map(|t| t.values.first().map(val_to_string))
        .filter(|id| id.starts_with(&prefix))
        .filter(|id| match token_after.as_deref() {
            Some(after) => id.as_str() > after,
            None => true,
        })
        .collect();

    let has_more = matched.len() > limit;
    let page: Vec<String> = matched.into_iter().take(limit).collect();
    let next_token = if has_more { page.last().cloned() } else { None };
    let vectors: Vec<JsonValue> = page.into_iter().map(|id| json!({ "id": id })).collect();

    let mut out = json!({
        "vectors": vectors,
        "namespace": ns,
        "usage": { "readUnits": 1 }
    });
    if let (Some(tok), Some(obj)) = (next_token, out.as_object_mut()) {
        obj.insert("pagination".to_string(), json!({ "next": tok }));
    }
    Ok(Json(out))
}

fn stats_impl(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    index_name: &str,
    req: StatsRequest,
) -> Result<Json<JsonValue>, ApiError> {
    let meta = get_meta(db, guard, index_name)?;
    if let Some(ref filter) = req.filter {
        validate_filter(filter)?;
    }
    let rows = load_namespace_rows(db, guard, &meta.table_name, None)?;
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut total: usize = 0;
    for row in rows {
        if let Some(ref filter) = req.filter {
            if !eval_filter(filter, &row.metadata)? {
                continue;
            }
        }
        *counts.entry(row.namespace).or_insert(0) += 1;
        total += 1;
    }
    let namespaces: Map<String, JsonValue> = counts
        .into_iter()
        .map(|(ns, c)| (ns, json!({ "vectorCount": c })))
        .collect();
    Ok(Json(json!({
        "namespaces": namespaces,
        "dimension": meta.dimension,
        "indexFullness": 0.0,
        "totalVectorCount": total
    })))
}

// ── Pinecone metadata filter evaluator ───────────────────────────────────────

fn validate_filter(filter: &JsonValue) -> Result<(), ApiError> {
    let JsonValue::Object(map) = filter else {
        return Err(ApiError::bad_request("Pinecone filter must be a JSON object"));
    };
    for (k, v) in map {
        if k == "$and" || k == "$or" {
            let JsonValue::Array(items) = v else {
                return Err(ApiError::bad_request(format!("{k} requires an array of filter objects")));
            };
            for item in items {
                validate_filter(item)?;
            }
        } else if k.starts_with('$') {
            return Err(ApiError::bad_request(format!("Unsupported filter operator '{k}'")));
        } else if let JsonValue::Object(ops) = v {
            for op in ops.keys() {
                if op.starts_with('$')
                    && !matches!(
                        op.as_str(),
                        "$eq" | "$ne" | "$gt" | "$gte" | "$lt" | "$lte" | "$in" | "$nin" | "$exists"
                    )
                {
                    return Err(ApiError::bad_request(format!("Unsupported filter operator '{op}'")));
                }
            }
        }
    }
    Ok(())
}

fn eval_filter(filter: &JsonValue, metadata: &JsonValue) -> Result<bool, ApiError> {
    let JsonValue::Object(map) = filter else {
        return Err(ApiError::bad_request("Pinecone filter must be a JSON object"));
    };
    for (k, cond) in map {
        match k.as_str() {
            "$and" => {
                let JsonValue::Array(items) = cond else {
                    return Ok(false);
                };
                for item in items {
                    if !eval_filter(item, metadata)? {
                        return Ok(false);
                    }
                }
            }
            "$or" => {
                let JsonValue::Array(items) = cond else {
                    return Ok(false);
                };
                let mut any = false;
                for item in items {
                    if eval_filter(item, metadata)? {
                        any = true;
                        break;
                    }
                }
                if !any {
                    return Ok(false);
                }
            }
            field => {
                let actual = metadata.get(field);
                if let JsonValue::Object(ops) = cond {
                    for (op, expected) in ops {
                        if !eval_field_op(op, actual, expected)? {
                            return Ok(false);
                        }
                    }
                } else if actual != Some(cond) {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

fn eval_field_op(op: &str, actual: Option<&JsonValue>, expected: &JsonValue) -> Result<bool, ApiError> {
    match op {
        "$exists" => {
            let want = expected.as_bool().unwrap_or(true);
            let exists = actual.is_some_and(|v| !v.is_null());
            Ok(exists == want)
        }
        "$eq" => Ok(actual == Some(expected)),
        "$ne" => Ok(actual != Some(expected)),
        "$gt" => Ok(compare_json_num(actual, expected).is_some_and(|o| o.is_gt())),
        "$gte" => Ok(compare_json_num(actual, expected).is_some_and(|o| o.is_ge())),
        "$lt" => Ok(compare_json_num(actual, expected).is_some_and(|o| o.is_lt())),
        "$lte" => Ok(compare_json_num(actual, expected).is_some_and(|o| o.is_le())),
        "$in" => {
            let Some(arr) = expected.as_array() else {
                return Err(ApiError::bad_request("$in requires an array"));
            };
            Ok(actual.is_some_and(|a| match a {
                JsonValue::Array(actual_arr) => actual_arr.iter().any(|elem| arr.contains(elem)),
                other => arr.contains(other),
            }))
        }
        "$nin" => {
            let Some(arr) = expected.as_array() else {
                return Err(ApiError::bad_request("$nin requires an array"));
            };
            Ok(match actual {
                None => true,
                Some(JsonValue::Array(actual_arr)) => !actual_arr.iter().any(|elem| arr.contains(elem)),
                Some(other) => !arr.contains(other),
            })
        }
        other => Err(ApiError::bad_request(format!("Unsupported filter operator '{other}'"))),
    }
}

fn compare_json_num(actual: Option<&JsonValue>, expected: &JsonValue) -> Option<std::cmp::Ordering> {
    let a = actual?.as_f64()?;
    let b = expected.as_f64()?;
    a.partial_cmp(&b)
}
