//! Chat completion and embedding API handlers backed by `AiRuntime` and `hdb_app`.

use axum::{
    extract::{Path, State},
    http::HeaderMap,
    Json,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::ai::{AiChatMessage, AiChatOptions};
use crate::api::app_store::{
    append_session_message, estimate_tokens, extract_http_role, load_session_messages_raw, search_visible_documents,
    AppSession,
};
use crate::api::models::ApiError;
use crate::api::server::AppState;

/// Chat message payload (OpenAI-compatible).
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct ChatMessage {
    pub role: String,
    pub content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub function_call: Option<FunctionCall>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<ToolCall>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
}

/// Function call payload.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct FunctionCall {
    pub name: String,
    pub arguments: String,
}

/// Tool call payload.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct ToolCall {
    pub id: String,
    #[serde(rename = "type")]
    pub call_type: String,
    pub function: FunctionCall,
}

/// Function definition.
#[derive(Debug, Deserialize, Clone)]
pub struct FunctionDef {
    pub name: String,
    pub description: Option<String>,
    pub parameters: serde_json::Value,
}

/// Tool definition.
#[derive(Debug, Deserialize, Clone)]
pub struct ToolDef {
    #[serde(rename = "type")]
    pub tool_type: String,
    pub function: FunctionDef,
}

/// Chat completion request.
#[derive(Debug, Deserialize)]
pub struct ChatCompletionRequest {
    pub model: Option<String>,
    pub messages: Vec<ChatMessage>,
    pub max_tokens: Option<usize>,
    pub temperature: Option<f32>,
    pub top_p: Option<f32>,
    pub n: Option<usize>,
    #[serde(default)]
    pub stream: bool,
    pub stop: Option<Vec<String>>,
    pub presence_penalty: Option<f32>,
    pub frequency_penalty: Option<f32>,
    pub functions: Option<Vec<FunctionDef>>,
    pub function_call: Option<serde_json::Value>,
    pub tools: Option<Vec<ToolDef>>,
    pub tool_choice: Option<serde_json::Value>,
    pub user: Option<String>,
    pub rag: Option<RagConfig>,
    pub session_id: Option<String>,
    pub branch: Option<String>,
}

/// RAG retrieval configuration for chat completions.
#[derive(Debug, Deserialize, Clone)]
pub struct RagConfig {
    pub vector_stores: Vec<String>,
    #[serde(default = "default_rag_k")]
    pub top_k: usize,
    pub min_score: Option<f32>,
    #[serde(default = "default_true")]
    pub include_sources: bool,
    #[serde(default)]
    pub rerank: bool,
    pub alpha: Option<f32>,
}

fn default_rag_k() -> usize {
    5
}

fn default_true() -> bool {
    true
}

/// Chat completion response.
#[derive(Debug, Serialize)]
pub struct ChatCompletionResponse {
    pub id: String,
    pub object: String,
    pub created: i64,
    pub model: String,
    pub choices: Vec<ChatChoice>,
    pub usage: Option<Usage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sources: Option<Vec<RagSource>>,
}

/// Single completion choice.
#[derive(Debug, Serialize)]
pub struct ChatChoice {
    pub index: usize,
    pub message: ChatMessage,
    pub finish_reason: Option<String>,
}

/// Token usage report.
#[derive(Debug, Serialize)]
pub struct Usage {
    pub prompt_tokens: usize,
    pub completion_tokens: usize,
    pub total_tokens: usize,
}

/// Cited RAG source.
#[derive(Debug, Serialize)]
pub struct RagSource {
    pub id: String,
    pub content: String,
    pub score: f32,
    pub metadata: HashMap<String, serde_json::Value>,
}

/// List models response.
#[derive(Debug, Serialize)]
pub struct ModelsResponse {
    pub object: String,
    pub data: Vec<ModelInfo>,
}

/// Single model descriptor.
#[derive(Debug, Serialize)]
pub struct ModelInfo {
    pub id: String,
    pub object: String,
    pub created: i64,
    pub owned_by: String,
}

/// Embeddings request.
#[derive(Debug, Deserialize)]
pub struct EmbeddingsRequest {
    pub model: Option<String>,
    pub input: EmbeddingInput,
    pub encoding_format: Option<String>,
    pub dimensions: Option<usize>,
    pub user: Option<String>,
}

/// Embedding input text(s).
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum EmbeddingInput {
    Single(String),
    Multiple(Vec<String>),
}

/// Embeddings response.
#[derive(Debug, Serialize)]
pub struct EmbeddingsResponse {
    pub object: String,
    pub model: String,
    pub data: Vec<EmbeddingData>,
    pub usage: EmbeddingUsage,
}

/// Single embedding vector entry.
#[derive(Debug, Serialize)]
pub struct EmbeddingData {
    pub object: String,
    pub index: usize,
    pub embedding: Vec<f32>,
}

/// Embedding token usage.
#[derive(Debug, Serialize)]
pub struct EmbeddingUsage {
    pub prompt_tokens: usize,
    pub total_tokens: usize,
}

/// Create chat completion (`POST /v1/chat/completions`).
pub async fn create_chat_completion(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ChatCompletionRequest>,
) -> Result<Json<ChatCompletionResponse>, ApiError> {
    let role = extract_http_role(Some(&headers), &state)?;

    // Assemble optional RAG context over visible `hdb_app.documents`.
    let retrieved_sources: Option<Vec<RagSource>> = if let Some(ref rag_cfg) = req.rag {
        let sess = AppSession::open_http(&state, Some(&headers))?;
        let user_query = req
            .messages
            .iter()
            .rev()
            .find(|m| m.role == "user")
            .and_then(|m| m.content.clone())
            .unwrap_or_default();
        let mut collected = Vec::new();
        if rag_cfg.vector_stores.is_empty() {
            let hits = search_visible_documents(&sess, None, &user_query, "hybrid", rag_cfg.top_k, None)
                .map_err(ApiError::from)?;
            for (doc, score) in hits {
                if rag_cfg.min_score.is_none_or(|min_s| score >= min_s) {
                    collected.push(RagSource {
                        id: doc.id,
                        content: doc.content,
                        score,
                        metadata: doc.metadata,
                    });
                }
            }
        } else {
            for store_or_coll in &rag_cfg.vector_stores {
                let hits = search_visible_documents(
                    &sess,
                    Some(store_or_coll.as_str()),
                    &user_query,
                    "hybrid",
                    rag_cfg.top_k,
                    None,
                )
                .map_err(ApiError::from)?;
                for (doc, score) in hits {
                    if rag_cfg.min_score.is_none_or(|min_s| score >= min_s) {
                        collected.push(RagSource {
                            id: doc.id,
                            content: doc.content,
                            score,
                            metadata: doc.metadata,
                        });
                    }
                }
            }
        }
        Some(collected)
    } else {
        None
    };

    let mut wire_messages: Vec<AiChatMessage> = Vec::new();
    for m in &req.messages {
        if m.role == "system" {
            wire_messages.push(AiChatMessage {
                role: "system".to_string(),
                content: m.content.clone().unwrap_or_default(),
            });
        }
    }

    if let Some(ref sources) = retrieved_sources {
        if !sources.is_empty() {
            let ctx_text = sources
                .iter()
                .map(|s| format!("Source [{}]: {}", s.id, s.content))
                .collect::<Vec<_>>()
                .join("\n\n");
            wire_messages.push(AiChatMessage {
                role: "system".to_string(),
                content: format!("Use the following retrieved context when answering the user:\n\n{ctx_text}"),
            });
        }
    }

    if let Some(ref session_id) = req.session_id {
        let sess = AppSession::open_http(&state, Some(&headers))?;
        let history = load_session_messages_raw(&sess, session_id).map_err(ApiError::from)?;
        for (_, hist_msg, _) in history {
            wire_messages.push(AiChatMessage {
                role: hist_msg.role,
                content: hist_msg.content,
            });
        }
    }

    for m in &req.messages {
        if m.role != "system" {
            wire_messages.push(AiChatMessage {
                role: m.role.clone(),
                content: m.content.clone().unwrap_or_default(),
            });
        }
    }

    let live_ai = state.db.ai_runtime.live_config();
    let (provider_override, model_override) = match req.model.as_deref() {
        Some(requested) if live_ai.provider.contains_key(requested) => (Some(requested.to_string()), None),
        Some(requested) => (None, Some(requested.to_string())),
        None => (None, None),
    };
    let opts = AiChatOptions {
        provider: provider_override,
        model: model_override,
        system: None,
        max_tokens: req.max_tokens.map(|n| n as u32),
        temperature: req.temperature,
    };

    let _pin = role.as_deref().map(crate::privileges::request::pin_account);
    let completion = state
        .db
        .ai_runtime
        .chat(&wire_messages, &opts)
        .map_err(ApiError::from)?;
    drop(_pin);

    if let Some(ref session_id) = req.session_id {
        let sess = AppSession::open_http(&state, Some(&headers))?;
        if let Some(user_msg) = req.messages.iter().rev().find(|m| m.role == "user") {
            let _ = append_session_message(
                &sess,
                session_id,
                "user",
                user_msg.content.as_deref().unwrap_or(""),
                None,
                None,
                None,
                None,
            );
        }
        let _ = append_session_message(
            &sess,
            session_id,
            "assistant",
            &completion.content,
            None,
            None,
            None,
            None,
        );
    }

    let prompt_tok = completion.prompt_tokens as usize;
    let comp_tok = completion.completion_tokens as usize;
    let include_sources = req.rag.as_ref().is_some_and(|r| r.include_sources);

    Ok(Json(ChatCompletionResponse {
        id: format!("chatcmpl-{}", uuid::Uuid::new_v4()),
        object: "chat.completion".to_string(),
        created: chrono::Utc::now().timestamp(),
        model: completion.model,
        choices: vec![ChatChoice {
            index: 0,
            message: ChatMessage {
                role: "assistant".to_string(),
                content: Some(completion.content),
                name: None,
                function_call: None,
                tool_calls: None,
                tool_call_id: None,
            },
            finish_reason: Some("stop".to_string()),
        }],
        usage: Some(Usage {
            prompt_tokens: prompt_tok,
            completion_tokens: comp_tok,
            total_tokens: prompt_tok + comp_tok,
        }),
        sources: include_sources.then_some(retrieved_sources).flatten(),
    }))
}

/// List configured AI models (`GET /v1/chat/models`).
pub async fn list_models(State(state): State<AppState>, headers: HeaderMap) -> Result<Json<ModelsResponse>, ApiError> {
    let _role = extract_http_role(Some(&headers), &state)?;
    let models = state.db.ai_runtime.list_configured_models();
    let data = models
        .into_iter()
        .map(|m| ModelInfo {
            id: m.id,
            object: "model".to_string(),
            created: 0,
            owned_by: m.provider,
        })
        .collect();

    Ok(Json(ModelsResponse {
        object: "list".to_string(),
        data,
    }))
}

/// Get a configured AI model (`GET /v1/chat/models/:model_id`).
pub async fn get_model(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(model_id): Path<String>,
) -> Result<Json<ModelInfo>, ApiError> {
    let _role = extract_http_role(Some(&headers), &state)?;
    let found = state
        .db
        .ai_runtime
        .list_configured_models()
        .into_iter()
        .find(|m| m.id == model_id || m.provider == model_id)
        .ok_or_else(|| ApiError::not_found(format!("Configured AI model '{model_id}' not found")))?;

    Ok(Json(ModelInfo {
        id: found.id,
        object: "model".to_string(),
        created: 0,
        owned_by: found.provider,
    }))
}

/// Generate embeddings via configured `[ai]` provider (`POST /v1/chat/embeddings`).
pub async fn create_embeddings(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<EmbeddingsRequest>,
) -> Result<Json<EmbeddingsResponse>, ApiError> {
    let role = extract_http_role(Some(&headers), &state)?;
    let inputs = match req.input {
        EmbeddingInput::Single(s) => vec![s],
        EmbeddingInput::Multiple(v) => v,
    };

    let live_ai = state.db.ai_runtime.live_config();
    let provider_override = req.model.as_deref().filter(|name| live_ai.provider.contains_key(*name));
    let model_name = req
        .model
        .clone()
        .or_else(|| {
            live_ai
                .default_embedding
                .as_deref()
                .and_then(|p| live_ai.provider.get(p))
                .and_then(|c| c.model.clone())
        })
        .unwrap_or_else(|| "default".to_string());

    let _pin = role.as_deref().map(crate::privileges::request::pin_account);
    let vectors = state
        .db
        .ai_runtime
        .embed_texts(&inputs, provider_override)
        .map_err(ApiError::from)?;
    drop(_pin);

    let prompt_tokens: usize = inputs.iter().map(|s| estimate_tokens(s)).sum();
    let data = vectors
        .into_iter()
        .enumerate()
        .map(|(index, embedding)| EmbeddingData {
            object: "embedding".to_string(),
            index,
            embedding,
        })
        .collect();

    Ok(Json(EmbeddingsResponse {
        object: "list".to_string(),
        model: model_name,
        data,
        usage: EmbeddingUsage {
            prompt_tokens,
            total_tokens: prompt_tokens,
        },
    }))
}
