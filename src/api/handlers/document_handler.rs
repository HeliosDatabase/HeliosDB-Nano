//! Document API handlers backed by `hdb_app.documents` and `hdb_app.document_chunks`.

use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as JsonValue};
use std::collections::HashMap;
use std::time::Instant;

use crate::api::app_store::{
    build_highlights, cosine_similarity, encode_metadata_map, insert_document_and_chunks, load_document,
    load_document_chunks, parse_doc_row, rechunk_stored_document, search_visible_documents, AppSession, StoredChunk,
    StoredDocument,
};
use crate::api::models::ApiError;
use crate::api::server::AppState;
use crate::search::bm25::Bm25Index;
use crate::Value;

/// Document representation returned by REST endpoints.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Document {
    pub id: String,
    pub content: String,
    pub metadata: HashMap<String, JsonValue>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chunks: Option<Vec<DocumentChunk>>,
}

/// Document chunk representation.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct DocumentChunk {
    pub id: String,
    pub content: String,
    pub index: usize,
    pub start_offset: usize,
    pub end_offset: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<HashMap<String, JsonValue>>,
}

/// Create document request.
#[derive(Debug, Deserialize)]
pub struct CreateDocumentRequest {
    pub id: Option<String>,
    pub content: String,
    #[serde(default)]
    pub collection: Option<String>,
    #[serde(default)]
    pub metadata: HashMap<String, JsonValue>,
    pub chunking: Option<ChunkingConfig>,
    #[serde(default = "default_true")]
    pub embed: bool,
    pub vector_store: Option<String>,
}

fn default_true() -> bool {
    true
}

/// Chunking configuration.
#[derive(Debug, Deserialize, Clone)]
pub struct ChunkingConfig {
    #[serde(default = "default_strategy")]
    pub strategy: String,
    #[serde(default = "default_chunk_size")]
    pub chunk_size: usize,
    #[serde(default = "default_overlap")]
    pub overlap: usize,
    #[serde(default)]
    pub split_on_headers: bool,
    pub min_chunk_size: Option<usize>,
}

impl Default for ChunkingConfig {
    fn default() -> Self {
        Self {
            strategy: default_strategy(),
            chunk_size: default_chunk_size(),
            overlap: default_overlap(),
            split_on_headers: false,
            min_chunk_size: None,
        }
    }
}

fn default_strategy() -> String {
    "sentence".to_string()
}

fn default_chunk_size() -> usize {
    512
}

fn default_overlap() -> usize {
    50
}

/// Batch create documents request.
#[derive(Debug, Deserialize)]
pub struct BatchCreateRequest {
    pub documents: Vec<CreateDocumentRequest>,
    pub chunking: Option<ChunkingConfig>,
    pub vector_store: Option<String>,
}

/// Update document request.
#[derive(Debug, Deserialize)]
pub struct UpdateDocumentRequest {
    pub content: Option<String>,
    pub metadata: Option<HashMap<String, JsonValue>>,
    #[serde(default)]
    pub rechunk: bool,
    #[serde(default)]
    pub reembed: bool,
}

/// Search documents request.
#[derive(Debug, Deserialize)]
pub struct SearchDocumentsRequest {
    pub query: String,
    #[serde(default = "default_search_type")]
    pub search_type: String,
    #[serde(default = "default_limit")]
    pub limit: usize,
    pub collection: Option<String>,
    pub filter: Option<HashMap<String, JsonValue>>,
    #[serde(default = "default_true")]
    pub include_content: bool,
    #[serde(default)]
    pub include_chunks: bool,
    #[serde(default)]
    pub highlight: bool,
    pub alpha: Option<f32>,
}

fn default_search_type() -> String {
    "hybrid".to_string()
}

fn default_limit() -> usize {
    10
}

/// Search result entry.
#[derive(Debug, Serialize)]
pub struct DocumentSearchResult {
    pub id: String,
    pub score: f32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub highlights: Option<Vec<String>>,
    pub metadata: HashMap<String, JsonValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chunks: Option<Vec<ChunkSearchResult>>,
}

/// Chunk search result entry.
#[derive(Debug, Serialize)]
pub struct ChunkSearchResult {
    pub chunk_id: String,
    pub score: f32,
    pub content: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub highlight: Option<String>,
    pub index: usize,
}

/// Search response payload.
#[derive(Debug, Serialize)]
pub struct SearchResponse {
    pub results: Vec<DocumentSearchResult>,
    pub total: usize,
    pub query_time_ms: u64,
}

/// List documents query parameters.
#[derive(Debug, Deserialize)]
pub struct ListDocumentsQuery {
    pub limit: Option<usize>,
    pub offset: Option<usize>,
    pub collection: Option<String>,
    pub sort: Option<String>,
    pub order: Option<String>,
    pub filter: Option<String>,
}

/// Chunk document request.
#[derive(Debug, Deserialize)]
pub struct ChunkDocumentRequest {
    #[serde(default)]
    pub config: ChunkingConfig,
    #[serde(default = "default_true")]
    pub embed: bool,
    pub vector_store: Option<String>,
}

/// Similar documents request.
#[derive(Debug, Deserialize)]
pub struct SimilarDocumentsRequest {
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub include_content: bool,
}

fn map_chunk(c: StoredChunk) -> DocumentChunk {
    DocumentChunk {
        id: c.chunk_id,
        content: c.content,
        index: c.index,
        start_offset: c.start_offset,
        end_offset: c.end_offset,
        metadata: c.metadata,
    }
}

fn map_doc(d: StoredDocument, chunks: Option<Vec<StoredChunk>>) -> Document {
    Document {
        id: d.id,
        content: d.content,
        metadata: d.metadata,
        created_at: d.created_at,
        updated_at: d.updated_at,
        chunks: chunks.map(|cs| cs.into_iter().map(map_chunk).collect()),
    }
}

/// List visible documents with pagination (`GET /v1/documents/`).
pub async fn list_documents(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<ListDocumentsQuery>,
) -> Result<Json<JsonValue>, ApiError> {
    let sess = AppSession::open_http(&state, Some(&headers))?;
    let limit = query.limit.unwrap_or(100).min(1_000);
    let offset = query.offset.unwrap_or(0);
    let desc = query.order.as_deref().is_some_and(|o| o.eq_ignore_ascii_case("desc"));
    let dir = if desc { "DESC" } else { "ASC" };
    let sort_col = match query.sort.as_deref() {
        Some("updated_at") => "updated_at",
        Some("id") => "id",
        _ => "created_at",
    };

    let (all_rows, paged_rows) = if let Some(ref coll) = query.collection {
        let count_rows = sess
            .query(
                "SELECT id FROM hdb_app.documents WHERE collection = $1",
                &[Value::String(coll.clone())],
            )
            .map_err(ApiError::from)?;
        let sql = format!(
            "SELECT id, collection, owner, content, metadata, created_at, updated_at \
             FROM hdb_app.documents WHERE collection = $1 \
             ORDER BY {sort_col} {dir}, id ASC LIMIT $2 OFFSET $3"
        );
        let rows = sess
            .query(
                &sql,
                &[
                    Value::String(coll.clone()),
                    Value::Int8(limit as i64),
                    Value::Int8(offset as i64),
                ],
            )
            .map_err(ApiError::from)?;
        (count_rows.len(), rows)
    } else {
        let count_rows = sess
            .query("SELECT id FROM hdb_app.documents", &[])
            .map_err(ApiError::from)?;
        let sql = format!(
            "SELECT id, collection, owner, content, metadata, created_at, updated_at \
             FROM hdb_app.documents ORDER BY {sort_col} {dir}, id ASC LIMIT $1 OFFSET $2"
        );
        let rows = sess
            .query(&sql, &[Value::Int8(limit as i64), Value::Int8(offset as i64)])
            .map_err(ApiError::from)?;
        (count_rows.len(), rows)
    };

    let documents: Vec<Document> = paged_rows.iter().map(|r| map_doc(parse_doc_row(r), None)).collect();

    Ok(Json(json!({
        "documents": documents,
        "total": all_rows,
        "limit": limit,
        "offset": offset,
    })))
}

/// Create a document (`POST /v1/documents/`).
pub async fn create_document(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateDocumentRequest>,
) -> Result<(StatusCode, Json<Document>), ApiError> {
    let sess = AppSession::open_http(&state, Some(&headers))?;
    let id = req
        .id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let collection = req.collection.as_deref().unwrap_or("default");
    let spec = req
        .chunking
        .as_ref()
        .map(|c| (c.strategy.as_str(), c.chunk_size, c.overlap, c.min_chunk_size));
    let (doc, chunks) =
        insert_document_and_chunks(&sess, collection, &id, &req.content, &req.metadata, spec, req.embed)
            .map_err(ApiError::from)?;

    if let (Some(ref store_name), Some(ref built_chunks)) = (&req.vector_store, &chunks) {
        let texts: Vec<String> = built_chunks.iter().map(|c| c.content.clone()).collect();
        if !texts.is_empty() && req.embed {
            let _ = state.db.store_texts(store_name, texts).map_err(ApiError::from)?;
        }
    }

    Ok((StatusCode::CREATED, Json(map_doc(doc, chunks))))
}

/// Batch create documents (`POST /v1/documents/batch`).
pub async fn batch_create_documents(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<BatchCreateRequest>,
) -> Result<(StatusCode, Json<JsonValue>), ApiError> {
    let sess = AppSession::open_http(&state, Some(&headers))?;
    let mut ids = Vec::with_capacity(req.documents.len());
    for item in &req.documents {
        let id = item
            .id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let collection = item.collection.as_deref().unwrap_or("default");
        let chosen_chunk = item.chunking.as_ref().or(req.chunking.as_ref());
        let spec = chosen_chunk.map(|c| (c.strategy.as_str(), c.chunk_size, c.overlap, c.min_chunk_size));
        insert_document_and_chunks(&sess, collection, &id, &item.content, &item.metadata, spec, item.embed)
            .map_err(ApiError::from)?;
        ids.push(id);
    }

    Ok((
        StatusCode::CREATED,
        Json(json!({
            "created_count": ids.len(),
            "ids": ids,
        })),
    ))
}

/// Get document by ID (`GET /v1/documents/:doc_id`).
pub async fn get_document(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(doc_id): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Json<Document>, ApiError> {
    let sess = AppSession::open_http(&state, Some(&headers))?;
    let include_chunks = params.get("include_chunks").is_some_and(|s| s == "true");
    let doc = load_document(&sess, None, &doc_id)
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::not_found(format!("Document '{doc_id}' not found")))?;
    let chunks = if include_chunks {
        Some(load_document_chunks(&sess, &doc_id).map_err(ApiError::from)?)
    } else {
        None
    };
    Ok(Json(map_doc(doc, chunks)))
}

/// Update document (`PUT /v1/documents/:doc_id`).
pub async fn update_document(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(doc_id): Path<String>,
    Json(req): Json<UpdateDocumentRequest>,
) -> Result<Json<Document>, ApiError> {
    let sess = AppSession::open_http(&state, Some(&headers))?;
    let mut existing = load_document(&sess, None, &doc_id)
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::not_found(format!("Document '{doc_id}' not found")))?;

    if let Some(new_content) = req.content {
        existing.content = new_content;
    }
    if let Some(extra_meta) = req.metadata {
        for (k, v) in extra_meta {
            existing.metadata.insert(k, v);
        }
    }
    existing.updated_at = chrono::Utc::now().to_rfc3339();

    let affected = sess
        .exec(
            "UPDATE hdb_app.documents SET content = $1, metadata = $2, updated_at = $3 WHERE id = $4",
            &[
                Value::String(existing.content.clone()),
                encode_metadata_map(&existing.metadata),
                Value::String(existing.updated_at.clone()),
                Value::String(doc_id.clone()),
            ],
        )
        .map_err(ApiError::from)?;
    if affected == 0 {
        return Err(ApiError::not_found(format!("Document '{doc_id}' not found")));
    }

    let chunks = if req.rechunk || req.reembed {
        Some(
            rechunk_stored_document(&sess, &existing, "sentence", 512, 50, None, req.reembed)
                .map_err(ApiError::from)?,
        )
    } else {
        None
    };

    Ok(Json(map_doc(existing, chunks)))
}

/// Delete document (`DELETE /v1/documents/:doc_id`).
pub async fn delete_document(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(doc_id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let sess = AppSession::open_http(&state, Some(&headers))?;
    let _ = sess
        .exec(
            "DELETE FROM hdb_app.document_chunks WHERE doc_id = $1",
            &[Value::String(doc_id.clone())],
        )
        .map_err(ApiError::from)?;
    let affected = sess
        .exec(
            "DELETE FROM hdb_app.documents WHERE id = $1",
            &[Value::String(doc_id.clone())],
        )
        .map_err(ApiError::from)?;
    if affected == 0 {
        return Err(ApiError::not_found(format!("Document '{doc_id}' not found")));
    }
    Ok(StatusCode::NO_CONTENT)
}

/// Search documents (`POST /v1/documents/search`).
pub async fn search_documents(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<SearchDocumentsRequest>,
) -> Result<Json<SearchResponse>, ApiError> {
    let start = Instant::now();
    let sess = AppSession::open_http(&state, Some(&headers))?;
    let hits = search_visible_documents(
        &sess,
        req.collection.as_deref(),
        &req.query,
        &req.search_type,
        req.limit,
        req.filter.as_ref(),
    )
    .map_err(ApiError::from)?;

    let mut results = Vec::with_capacity(hits.len());
    for (doc, score) in hits {
        let highlights = if req.highlight {
            Some(build_highlights(&doc.content, &req.query))
        } else {
            None
        };
        let chunks = if req.include_chunks {
            let stored = load_document_chunks(&sess, &doc.id).map_err(ApiError::from)?;
            let mapped: Vec<ChunkSearchResult> = stored
                .into_iter()
                .map(|c| {
                    let hl = req
                        .highlight
                        .then(|| build_highlights(&c.content, &req.query).into_iter().next())
                        .flatten();
                    ChunkSearchResult {
                        chunk_id: c.chunk_id,
                        score,
                        content: c.content,
                        highlight: hl,
                        index: c.index,
                    }
                })
                .collect();
            Some(mapped)
        } else {
            None
        };
        results.push(DocumentSearchResult {
            id: doc.id,
            score,
            content: req.include_content.then_some(doc.content),
            highlights,
            metadata: doc.metadata,
            chunks,
        });
    }

    let total = results.len();
    Ok(Json(SearchResponse {
        results,
        total,
        query_time_ms: start.elapsed().as_millis() as u64,
    }))
}

/// Get document chunks (`GET /v1/documents/:doc_id/chunks`).
pub async fn get_chunks(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(doc_id): Path<String>,
) -> Result<Json<JsonValue>, ApiError> {
    let sess = AppSession::open_http(&state, Some(&headers))?;
    let _doc = load_document(&sess, None, &doc_id)
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::not_found(format!("Document '{doc_id}' not found")))?;
    let chunks: Vec<DocumentChunk> = load_document_chunks(&sess, &doc_id)
        .map_err(ApiError::from)?
        .into_iter()
        .map(map_chunk)
        .collect();
    Ok(Json(json!({
        "doc_id": doc_id,
        "chunks": chunks,
    })))
}

/// Chunk or re-chunk a document (`POST /v1/documents/:doc_id/chunk`).
pub async fn chunk_document(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(doc_id): Path<String>,
    Json(req): Json<ChunkDocumentRequest>,
) -> Result<Json<JsonValue>, ApiError> {
    let sess = AppSession::open_http(&state, Some(&headers))?;
    let doc = load_document(&sess, None, &doc_id)
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::not_found(format!("Document '{doc_id}' not found")))?;
    let chunks: Vec<DocumentChunk> = rechunk_stored_document(
        &sess,
        &doc,
        &req.config.strategy,
        req.config.chunk_size,
        req.config.overlap,
        req.config.min_chunk_size,
        req.embed,
    )
    .map_err(ApiError::from)?
    .into_iter()
    .map(map_chunk)
    .collect();

    Ok(Json(json!({
        "doc_id": doc_id,
        "chunks": chunks,
    })))
}

/// Find similar documents (`POST /v1/documents/:doc_id/similar`).
pub async fn similar_documents(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(doc_id): Path<String>,
    Json(req): Json<SimilarDocumentsRequest>,
) -> Result<Json<JsonValue>, ApiError> {
    let sess = AppSession::open_http(&state, Some(&headers))?;
    let anchor = load_document(&sess, None, &doc_id)
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::not_found(format!("Document '{doc_id}' not found")))?;
    let anchor_chunks = load_document_chunks(&sess, &doc_id).map_err(ApiError::from)?;
    let anchor_emb = anchor_chunks.into_iter().find_map(|c| c.embedding);

    let rows = sess
        .query(
            "SELECT id, collection, owner, content, metadata, created_at, updated_at \
             FROM hdb_app.documents WHERE id <> $1",
            &[Value::String(doc_id.clone())],
        )
        .map_err(ApiError::from)?;
    let candidates: Vec<StoredDocument> = rows.iter().map(parse_doc_row).collect();

    let mut scored: Vec<(StoredDocument, f32)> = Vec::new();
    if let Some(ref target_vec) = anchor_emb {
        for cand in &candidates {
            let c_chunks = load_document_chunks(&sess, &cand.id).map_err(ApiError::from)?;
            if let Some(sim) = c_chunks
                .iter()
                .filter_map(|c| c.embedding.as_ref())
                .map(|v| cosine_similarity(target_vec, v))
                .max_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal))
            {
                scored.push((cand.clone(), sim));
            }
        }
        scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    }
    if scored.is_empty() && !candidates.is_empty() {
        let bm25 = Bm25Index::new();
        for (slot, cand) in candidates.iter().enumerate() {
            bm25.add_document(slot as u64, &cand.content);
        }
        for hit in bm25.score(&anchor.content, Some(req.limit)) {
            if let Some(cand) = candidates.get(hit.doc_id as usize) {
                scored.push((cand.clone(), hit.score as f32));
            }
        }
    }

    let results: Vec<DocumentSearchResult> = scored
        .into_iter()
        .take(req.limit)
        .map(|(d, score)| DocumentSearchResult {
            id: d.id,
            score,
            content: req.include_content.then_some(d.content),
            highlights: None,
            metadata: d.metadata,
            chunks: None,
        })
        .collect();

    Ok(Json(json!({ "results": results })))
}
