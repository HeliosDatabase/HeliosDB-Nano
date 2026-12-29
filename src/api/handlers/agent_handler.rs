//! Agent memory API handlers backed by `hdb_app.agent_sessions` and `hdb_app.agent_messages`.

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as JsonValue};
use std::collections::HashMap;

use crate::ai::{AiChatMessage, AiChatOptions};
use crate::api::app_store::{
    append_session_message, cosine_similarity, encode_metadata_map, estimate_tokens, list_visible_sessions,
    load_session, load_session_messages_raw, AppSession, StoredSession,
};
use crate::api::caller::Caller;
use crate::api::models::ApiError;
use crate::api::server::AppState;
use crate::search::bm25::Bm25Index;
use crate::types::AgentMessage;
use crate::Value;

/// Conversation message returned by agent memory routes.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct MemoryMessage {
    pub role: String,
    pub content: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub function_call: Option<FunctionCall>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<ToolCall>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<HashMap<String, JsonValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
}

/// Function call descriptor.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct FunctionCall {
    pub name: String,
    pub arguments: String,
}

/// Tool call descriptor.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct ToolCall {
    pub id: String,
    #[serde(rename = "type")]
    pub call_type: String,
    pub function: FunctionCall,
}

/// Add message request.
#[derive(Debug, Deserialize)]
pub struct AddMessageRequest {
    pub role: String,
    pub content: String,
    pub name: Option<String>,
    pub function_call: Option<FunctionCall>,
    pub tool_calls: Option<Vec<ToolCall>>,
    pub metadata: Option<HashMap<String, JsonValue>>,
}

/// Batch add messages request.
#[derive(Debug, Deserialize)]
pub struct AddMessagesRequest {
    pub messages: Vec<AddMessageRequest>,
}

/// Session summary representation.
#[derive(Debug, Serialize)]
pub struct SessionInfo {
    pub session_id: String,
    pub message_count: usize,
    pub token_count: usize,
    pub metadata: HashMap<String, JsonValue>,
    pub created_at: String,
    pub updated_at: String,
}

/// Memory search request.
#[derive(Debug, Deserialize)]
pub struct SearchMemoryRequest {
    pub query: String,
    #[serde(default = "default_limit")]
    pub limit: usize,
    pub role_filter: Option<Vec<String>>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub min_score: Option<f32>,
}

fn default_limit() -> usize {
    10
}

/// Memory search hit.
#[derive(Debug, Serialize)]
pub struct MemorySearchResult {
    pub message: MemoryMessage,
    pub score: f32,
    pub index: usize,
}

/// Query parameters for listing messages.
#[derive(Debug, Deserialize)]
pub struct GetMessagesQuery {
    pub limit: Option<usize>,
    pub offset: Option<usize>,
    pub role: Option<String>,
    pub order: Option<String>,
    pub since: Option<String>,
}

/// Create session request.
#[derive(Debug, Deserialize)]
pub struct CreateSessionRequest {
    pub session_id: Option<String>,
    pub metadata: Option<HashMap<String, JsonValue>>,
    pub token_limit: Option<usize>,
    pub summarization: Option<String>,
}

/// Update session request.
#[derive(Debug, Deserialize)]
pub struct UpdateSessionRequest {
    pub metadata: Option<HashMap<String, JsonValue>>,
    pub token_limit: Option<usize>,
    pub summarization: Option<String>,
}

/// Summarize memory request.
#[derive(Debug, Deserialize)]
pub struct SummarizeRequest {
    #[serde(default = "default_strategy")]
    pub strategy: String,
    pub keep_last: Option<usize>,
    pub target_tokens: Option<usize>,
    pub prompt: Option<String>,
}

fn default_strategy() -> String {
    "rolling".to_string()
}

/// Summarize memory response.
#[derive(Debug, Serialize)]
pub struct SummaryResponse {
    pub summary: String,
    pub original_count: usize,
    pub new_count: usize,
    pub tokens_saved: usize,
}

/// Fork session request.
#[derive(Debug, Deserialize)]
pub struct ForkSessionRequest {
    pub new_session_id: Option<String>,
    pub from_index: Option<usize>,
    #[serde(default = "default_true")]
    pub include_summary: bool,
}

fn default_true() -> bool {
    true
}

/// Clear messages request.
#[derive(Debug, Deserialize)]
pub struct ClearMessagesRequest {
    pub keep_last: Option<usize>,
    #[serde(default = "default_true")]
    pub keep_system: bool,
}

/// Context window request.
#[derive(Debug, Deserialize)]
pub struct GetContextRequest {
    pub max_tokens: usize,
    #[serde(default = "default_true")]
    pub include_system: bool,
    #[serde(default = "default_true")]
    pub include_summary: bool,
    pub recency_bias: Option<f32>,
}

/// Context window response.
#[derive(Debug, Serialize)]
pub struct ContextResponse {
    pub messages: Vec<MemoryMessage>,
    pub token_count: usize,
    pub truncated: bool,
    pub summary_included: bool,
}

fn map_session(s: StoredSession) -> SessionInfo {
    SessionInfo {
        session_id: s.session_id,
        message_count: s.message_count,
        token_count: s.token_count,
        metadata: s.metadata,
        created_at: s.created_at,
        updated_at: s.updated_at,
    }
}

fn map_message(m: AgentMessage) -> MemoryMessage {
    let function_call = m
        .function_call
        .as_deref()
        .and_then(|s| serde_json::from_str::<FunctionCall>(s).ok());
    let tool_calls = m
        .tool_calls
        .and_then(|v| serde_json::from_value::<Vec<ToolCall>>(v).ok());
    let metadata = match m.metadata {
        JsonValue::Object(map) if !map.is_empty() => Some(map.into_iter().collect()),
        _ => None,
    };
    MemoryMessage {
        role: m.role,
        content: m.content,
        name: (!m.name.is_empty()).then_some(m.name),
        function_call,
        tool_calls,
        metadata,
        timestamp: Some(m.timestamp),
    }
}

/// List visible agent sessions (`GET /v1/agents/memory`).
pub async fn list_sessions(
    State(state): State<AppState>,
    caller: Caller,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Json<JsonValue>, ApiError> {
    let sess = AppSession::open_http(&state, &caller)?;
    let limit = params
        .get("limit")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(100)
        .min(1_000);
    let offset = params.get("offset").and_then(|s| s.parse::<usize>().ok()).unwrap_or(0);
    let (sessions, total) = list_visible_sessions(&sess, limit, offset).map_err(ApiError::from)?;
    let items: Vec<SessionInfo> = sessions.into_iter().map(map_session).collect();
    Ok(Json(json!({
        "sessions": items,
        "total": total,
        "limit": limit,
        "offset": offset,
    })))
}

/// Create a new agent session (`POST /v1/agents/memory`).
pub async fn create_session(
    State(state): State<AppState>,
    caller: Caller,
    Json(req): Json<CreateSessionRequest>,
) -> Result<(StatusCode, Json<SessionInfo>), ApiError> {
    let sess = AppSession::open_http(&state, &caller)?;
    let session_id = req
        .session_id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let now = chrono::Utc::now().to_rfc3339();
    let meta = req.metadata.unwrap_or_default();

    sess.exec(
        "INSERT INTO hdb_app.agent_sessions \
         (session_id, owner, token_limit, summarization, summary, metadata, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, NULL, $5, $6, $7)",
        &[
            Value::String(session_id.clone()),
            sess.new_owner().map_err(ApiError::from)?,
            req.token_limit.map_or(Value::Null, |n| Value::Int4(n as i32)),
            req.summarization
                .as_deref()
                .map_or(Value::Null, |s| Value::String(s.to_string())),
            encode_metadata_map(&meta),
            Value::String(now.clone()),
            Value::String(now.clone()),
        ],
    )
    .map_err(ApiError::from)?;

    Ok((
        StatusCode::CREATED,
        Json(SessionInfo {
            session_id,
            message_count: 0,
            token_count: 0,
            metadata: meta,
            created_at: now.clone(),
            updated_at: now,
        }),
    ))
}

/// Get session metadata (`GET /v1/agents/memory/:session_id`).
pub async fn get_session(
    State(state): State<AppState>,
    caller: Caller,
    Path(session_id): Path<String>,
) -> Result<Json<SessionInfo>, ApiError> {
    let sess = AppSession::open_http(&state, &caller)?;
    let found = load_session(&sess, &session_id)
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::not_found(format!("Session '{session_id}' not found")))?;
    Ok(Json(map_session(found)))
}

/// Update session settings (`PUT /v1/agents/memory/:session_id`).
pub async fn update_session(
    State(state): State<AppState>,
    caller: Caller,
    Path(session_id): Path<String>,
    Json(req): Json<UpdateSessionRequest>,
) -> Result<Json<SessionInfo>, ApiError> {
    let sess = AppSession::open_http(&state, &caller)?;
    let mut existing = load_session(&sess, &session_id)
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::not_found(format!("Session '{session_id}' not found")))?;

    if let Some(extra) = req.metadata {
        for (k, v) in extra {
            existing.metadata.insert(k, v);
        }
    }
    if req.token_limit.is_some() {
        existing.token_limit = req.token_limit;
    }
    if req.summarization.is_some() {
        existing.summarization = req.summarization;
    }
    existing.updated_at = chrono::Utc::now().to_rfc3339();

    let mut params = vec![
        encode_metadata_map(&existing.metadata),
        existing.token_limit.map_or(Value::Null, |n| Value::Int4(n as i32)),
        existing
            .summarization
            .as_deref()
            .map_or(Value::Null, |s| Value::String(s.to_string())),
        Value::String(existing.updated_at.clone()),
        Value::String(session_id.clone()),
    ];
    let own = sess.own_rows("AND", &mut params);
    let affected = sess
        .exec(
            &format!(
                "UPDATE hdb_app.agent_sessions \
                 SET metadata = $1, token_limit = $2, summarization = $3, updated_at = $4 \
                 WHERE session_id = $5{own}"
            ),
            &params,
        )
        .map_err(ApiError::from)?;
    if affected == 0 {
        return Err(ApiError::not_found(format!("Session '{session_id}' not found")));
    }

    Ok(Json(map_session(existing)))
}

/// Delete a session (`DELETE /v1/agents/memory/:session_id`).
pub async fn delete_session(
    State(state): State<AppState>,
    caller: Caller,
    Path(session_id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let sess = AppSession::open_http(&state, &caller)?;
    let mut params = vec![Value::String(session_id.clone())];
    let own = sess.own_rows("AND", &mut params);
    let _ = sess
        .exec(
            &format!("DELETE FROM hdb_app.agent_messages WHERE session_id = $1{own}"),
            &params,
        )
        .map_err(ApiError::from)?;
    let affected = sess
        .exec(
            &format!("DELETE FROM hdb_app.agent_sessions WHERE session_id = $1{own}"),
            &params,
        )
        .map_err(ApiError::from)?;
    if affected == 0 {
        return Err(ApiError::not_found(format!("Session '{session_id}' not found")));
    }
    Ok(StatusCode::NO_CONTENT)
}

/// Append one message (`POST /v1/agents/memory/:session_id/add`).
pub async fn add_message(
    State(state): State<AppState>,
    caller: Caller,
    Path(session_id): Path<String>,
    Json(req): Json<AddMessageRequest>,
) -> Result<(StatusCode, Json<MemoryMessage>), ApiError> {
    let sess = AppSession::open_http(&state, &caller)?;
    if load_session(&sess, &session_id).map_err(ApiError::from)?.is_none() {
        return Err(ApiError::not_found(format!("Session '{session_id}' not found")));
    }
    let fc_str = req.function_call.as_ref().and_then(|fc| serde_json::to_string(fc).ok());
    let tc_json = req.tool_calls.as_ref().and_then(|tc| serde_json::to_value(tc).ok());
    let (_, msg) = append_session_message(
        &sess,
        &session_id,
        &req.role,
        &req.content,
        req.name.as_deref(),
        fc_str.as_deref(),
        tc_json.as_ref(),
        req.metadata.as_ref(),
    )
    .map_err(ApiError::from)?;

    Ok((StatusCode::CREATED, Json(map_message(msg))))
}

/// Append batch of messages (`POST /v1/agents/memory/:session_id/messages/batch`).
pub async fn add_messages(
    State(state): State<AppState>,
    caller: Caller,
    Path(session_id): Path<String>,
    Json(req): Json<AddMessagesRequest>,
) -> Result<(StatusCode, Json<JsonValue>), ApiError> {
    let sess = AppSession::open_http(&state, &caller)?;
    if load_session(&sess, &session_id).map_err(ApiError::from)?.is_none() {
        return Err(ApiError::not_found(format!("Session '{session_id}' not found")));
    }
    let mut count = 0usize;
    for item in &req.messages {
        let fc_str = item
            .function_call
            .as_ref()
            .and_then(|fc| serde_json::to_string(fc).ok());
        let tc_json = item.tool_calls.as_ref().and_then(|tc| serde_json::to_value(tc).ok());
        append_session_message(
            &sess,
            &session_id,
            &item.role,
            &item.content,
            item.name.as_deref(),
            fc_str.as_deref(),
            tc_json.as_ref(),
            item.metadata.as_ref(),
        )
        .map_err(ApiError::from)?;
        count += 1;
    }

    Ok((
        StatusCode::CREATED,
        Json(json!({
            "added_count": count,
        })),
    ))
}

/// List messages in a session (`GET /v1/agents/memory/:session_id/messages`).
pub async fn get_messages(
    State(state): State<AppState>,
    caller: Caller,
    Path(session_id): Path<String>,
    Query(query): Query<GetMessagesQuery>,
) -> Result<Json<JsonValue>, ApiError> {
    let sess = AppSession::open_http(&state, &caller)?;
    if load_session(&sess, &session_id).map_err(ApiError::from)?.is_none() {
        return Err(ApiError::not_found(format!("Session '{session_id}' not found")));
    }
    let mut all = load_session_messages_raw(&sess, &session_id).map_err(ApiError::from)?;
    if let Some(ref role) = query.role {
        all.retain(|(_, m, _)| &m.role == role);
    }
    if let Some(ref since) = query.since {
        all.retain(|(_, m, _)| m.created_at.as_str() >= since.as_str());
    }
    if query.order.as_deref().is_some_and(|o| o.eq_ignore_ascii_case("desc")) {
        all.reverse();
    }
    let total = all.len();
    let offset = query.offset.unwrap_or(0);
    let limit = query.limit.unwrap_or(100).min(1_000);
    let messages: Vec<MemoryMessage> = all
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|(_, m, _)| map_message(m))
        .collect();

    Ok(Json(json!({
        "messages": messages,
        "total": total,
    })))
}

/// Search messages in a session (`POST /v1/agents/memory/:session_id/search`).
pub async fn search_memory(
    State(state): State<AppState>,
    caller: Caller,
    Path(session_id): Path<String>,
    Json(req): Json<SearchMemoryRequest>,
) -> Result<Json<JsonValue>, ApiError> {
    let sess = AppSession::open_http(&state, &caller)?;
    if load_session(&sess, &session_id).map_err(ApiError::from)?.is_none() {
        return Err(ApiError::not_found(format!("Session '{session_id}' not found")));
    }
    let items = load_session_messages_raw(&sess, &session_id).map_err(ApiError::from)?;
    let filtered: Vec<(usize, AgentMessage, Option<Vec<f32>>)> = items
        .into_iter()
        .filter(|(_, m, _)| {
            req.role_filter.as_ref().is_none_or(|roles| roles.contains(&m.role))
                && req.since.as_ref().is_none_or(|s| m.created_at.as_str() >= s.as_str())
                && req.until.as_ref().is_none_or(|u| m.created_at.as_str() <= u.as_str())
        })
        .collect();

    let mut scored: Vec<(usize, AgentMessage, f32)> = Vec::new();
    if sess.db.ai_runtime.has_default_embedding() {
        let _pin = sess.role_for_ai().map(crate::privileges::request::pin_account);
        let q_vec = sess.db.ai_runtime.embed_one(&req.query, None).map_err(ApiError::from)?;
        drop(_pin);
        for (idx, msg, emb) in &filtered {
            if let Some(v) = emb {
                scored.push((*idx, msg.clone(), cosine_similarity(&q_vec, v)));
            }
        }
        scored.sort_by(|a, b| b.2.partial_cmp(&a.2).unwrap_or(std::cmp::Ordering::Equal));
    }
    if scored.is_empty() && !filtered.is_empty() {
        let bm25 = Bm25Index::new();
        for (slot, (_, msg, _)) in filtered.iter().enumerate() {
            bm25.add_document(slot as u64, &msg.content);
        }
        for hit in bm25.score(&req.query, Some(req.limit)) {
            if let Some((orig_idx, msg, _)) = filtered.get(hit.doc_id as usize) {
                scored.push((*orig_idx, msg.clone(), hit.score as f32));
            }
        }
    }

    let min_score = req.min_score.unwrap_or(f32::NEG_INFINITY);
    let results: Vec<MemorySearchResult> = scored
        .into_iter()
        .filter(|(_, _, s)| *s >= min_score)
        .take(req.limit)
        .map(|(idx, msg, score)| MemorySearchResult {
            message: map_message(msg),
            score,
            index: idx,
        })
        .collect();

    Ok(Json(json!({ "results": results })))
}

/// Summarize session memory via configured chat provider (`POST /v1/agents/memory/:session_id/summarize`).
pub async fn summarize_memory(
    State(state): State<AppState>,
    caller: Caller,
    Path(session_id): Path<String>,
    Json(req): Json<SummarizeRequest>,
) -> Result<Json<SummaryResponse>, ApiError> {
    let sess = AppSession::open_http(&state, &caller)?;
    let existing = load_session(&sess, &session_id)
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::not_found(format!("Session '{session_id}' not found")))?;
    let items = load_session_messages_raw(&sess, &session_id).map_err(ApiError::from)?;
    let original_count = items.len();
    let before_tokens: usize = items.iter().map(|(_, m, _)| estimate_tokens(&m.content)).sum();

    let transcript = items
        .iter()
        .map(|(_, m, _)| format!("{}: {}", m.role, m.content))
        .collect::<Vec<_>>()
        .join("\n");
    let instruction = req.prompt.unwrap_or_else(|| {
        format!(
            "Summarize the following conversation concisely using the '{}' strategy:",
            req.strategy
        )
    });
    let prompt_msg = AiChatMessage {
        role: "user".to_string(),
        content: format!("{instruction}\n\n{transcript}"),
    };
    let opts = AiChatOptions {
        max_tokens: req.target_tokens.map(|t| t as u32),
        ..AiChatOptions::default()
    };

    let _pin = sess.role_for_ai().map(crate::privileges::request::pin_account);
    let chat_res = sess.db.ai_runtime.chat(&[prompt_msg], &opts).map_err(ApiError::from)?;
    drop(_pin);

    let now = chrono::Utc::now().to_rfc3339();
    let mut params = vec![
        Value::String(chat_res.content.clone()),
        Value::String(now),
        Value::String(existing.session_id),
    ];
    let own = sess.own_rows("AND", &mut params);
    sess.exec(
        &format!("UPDATE hdb_app.agent_sessions SET summary = $1, updated_at = $2 WHERE session_id = $3{own}"),
        &params,
    )
    .map_err(ApiError::from)?;

    let mut new_count = original_count;
    if let Some(keep) = req.keep_last {
        if items.len() > keep {
            let cut = items.len().saturating_sub(keep);
            if let Some((min_keep_idx, _, _)) = items.get(cut) {
                let mut params = vec![Value::String(session_id), Value::Int4(*min_keep_idx as i32)];
                let own = sess.own_rows("AND", &mut params);
                sess.exec(
                    &format!("DELETE FROM hdb_app.agent_messages WHERE session_id = $1 AND msg_index < $2{own}"),
                    &params,
                )
                .map_err(ApiError::from)?;
                new_count = keep;
            }
        }
    }
    let summary_tokens = estimate_tokens(&chat_res.content);
    let tokens_saved = before_tokens.saturating_sub(summary_tokens);

    Ok(Json(SummaryResponse {
        summary: chat_res.content,
        original_count,
        new_count,
        tokens_saved,
    }))
}

/// Assemble bounded context window (`POST /v1/agents/memory/:session_id/context`).
pub async fn get_context(
    State(state): State<AppState>,
    caller: Caller,
    Path(session_id): Path<String>,
    Json(req): Json<GetContextRequest>,
) -> Result<Json<ContextResponse>, ApiError> {
    let sess = AppSession::open_http(&state, &caller)?;
    let existing = load_session(&sess, &session_id)
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::not_found(format!("Session '{session_id}' not found")))?;
    let items = load_session_messages_raw(&sess, &session_id).map_err(ApiError::from)?;

    let budget = req.max_tokens.max(1);
    let mut used = 0usize;
    let mut prefix: Vec<MemoryMessage> = Vec::new();
    let mut summary_included = false;

    if req.include_summary {
        if let Some(ref sum_txt) = existing.summary.filter(|s| !s.is_empty()) {
            let cost = estimate_tokens(sum_txt);
            if used + cost <= budget {
                used += cost;
                summary_included = true;
                prefix.push(MemoryMessage {
                    role: "system".to_string(),
                    content: format!("Conversation summary: {sum_txt}"),
                    name: None,
                    function_call: None,
                    tool_calls: None,
                    metadata: None,
                    timestamp: Some(existing.updated_at.clone()),
                });
            }
        }
    }

    if req.include_system {
        for (_, m, _) in items.iter().filter(|(_, m, _)| m.role == "system") {
            let cost = estimate_tokens(&m.content);
            if used + cost <= budget {
                used += cost;
                prefix.push(map_message(m.clone()));
            }
        }
    }

    let non_system: Vec<&AgentMessage> = items
        .iter()
        .filter_map(|(_, m, _)| (m.role != "system").then_some(m))
        .collect();
    let mut tail_rev: Vec<MemoryMessage> = Vec::new();
    let mut truncated = false;
    for m in non_system.iter().rev() {
        let cost = estimate_tokens(&m.content);
        if used + cost <= budget || (prefix.is_empty() && tail_rev.is_empty()) {
            used += cost;
            tail_rev.push(map_message((*m).clone()));
        } else {
            truncated = true;
            break;
        }
    }
    tail_rev.reverse();
    prefix.extend(tail_rev);

    Ok(Json(ContextResponse {
        messages: prefix,
        token_count: used,
        truncated,
        summary_included,
    }))
}

/// Fork session history into a new session (`POST /v1/agents/memory/:session_id/fork`).
pub async fn fork_session(
    State(state): State<AppState>,
    caller: Caller,
    Path(session_id): Path<String>,
    Json(req): Json<ForkSessionRequest>,
) -> Result<(StatusCode, Json<SessionInfo>), ApiError> {
    let sess = AppSession::open_http(&state, &caller)?;
    let source = load_session(&sess, &session_id)
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::not_found(format!("Session '{session_id}' not found")))?;
    let items = load_session_messages_raw(&sess, &session_id).map_err(ApiError::from)?;

    let new_id = req
        .new_session_id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let now = chrono::Utc::now().to_rfc3339();
    let summary_val = if req.include_summary {
        source
            .summary
            .as_deref()
            .map_or(Value::Null, |s| Value::String(s.to_string()))
    } else {
        Value::Null
    };

    sess.exec(
        "INSERT INTO hdb_app.agent_sessions \
         (session_id, owner, token_limit, summarization, summary, metadata, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        &[
            Value::String(new_id.clone()),
            sess.new_owner().map_err(ApiError::from)?,
            source.token_limit.map_or(Value::Null, |n| Value::Int4(n as i32)),
            source
                .summarization
                .as_deref()
                .map_or(Value::Null, |s| Value::String(s.to_string())),
            summary_val,
            encode_metadata_map(&source.metadata),
            Value::String(now.clone()),
            Value::String(now.clone()),
        ],
    )
    .map_err(ApiError::from)?;

    let max_idx = req.from_index.unwrap_or(usize::MAX);
    let mut copied = 0usize;
    let mut tokens = 0usize;
    for (idx, msg, _) in items {
        if idx > max_idx {
            break;
        }
        tokens += estimate_tokens(&msg.content);
        let meta_map = match msg.metadata {
            JsonValue::Object(m) => Some(m.into_iter().collect::<HashMap<String, JsonValue>>()),
            _ => None,
        };
        append_session_message(
            &sess,
            &new_id,
            &msg.role,
            &msg.content,
            (!msg.name.is_empty()).then_some(msg.name.as_str()),
            msg.function_call.as_deref(),
            msg.tool_calls.as_ref(),
            meta_map.as_ref(),
        )
        .map_err(ApiError::from)?;
        copied += 1;
    }

    Ok((
        StatusCode::CREATED,
        Json(SessionInfo {
            session_id: new_id,
            message_count: copied,
            token_count: tokens,
            metadata: source.metadata,
            created_at: now.clone(),
            updated_at: now,
        }),
    ))
}

/// Clear session messages (`POST /v1/agents/memory/:session_id/clear`).
pub async fn clear_messages(
    State(state): State<AppState>,
    caller: Caller,
    Path(session_id): Path<String>,
    Json(req): Json<ClearMessagesRequest>,
) -> Result<Json<JsonValue>, ApiError> {
    let sess = AppSession::open_http(&state, &caller)?;
    if load_session(&sess, &session_id).map_err(ApiError::from)?.is_none() {
        return Err(ApiError::not_found(format!("Session '{session_id}' not found")));
    }
    let items = load_session_messages_raw(&sess, &session_id).map_err(ApiError::from)?;
    let keep_n = req.keep_last.unwrap_or(0);
    let non_sys_indices: Vec<usize> = items
        .iter()
        .filter_map(|(idx, m, _)| (!req.keep_system || m.role != "system").then_some(*idx))
        .collect();
    let delete_count = non_sys_indices.len().saturating_sub(keep_n);
    let mut deleted = 0u64;
    for idx in non_sys_indices.into_iter().take(delete_count) {
        let mut params = vec![Value::String(session_id.clone()), Value::Int4(idx as i32)];
        let own = sess.own_rows("AND", &mut params);
        deleted += sess
            .exec(
                &format!("DELETE FROM hdb_app.agent_messages WHERE session_id = $1 AND msg_index = $2{own}"),
                &params,
            )
            .map_err(ApiError::from)?;
    }

    Ok(Json(json!({ "deleted_count": deleted })))
}
