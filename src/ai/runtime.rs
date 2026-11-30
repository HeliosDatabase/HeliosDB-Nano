//! Runtime execution for configured `[ai]` model providers.
//!
//! Enforces:
//! - Explicit configuration (`[ai] default_embedding`, `[ai] default_chat`) with `0A000` refusals
//! - Secret key loading from `api_key_file` only, zeroized in memory, reloaded on config reload
//! - Outbound host allowlist matching configured `base_url` origins, TLS verification, no redirects
//! - Standby / WAL-replay refusal
//! - Per-role sliding-window request rate limit and daily token spend cap (`53400`)
//! - One `audit::sink` record per outbound model call

use super::config::{parse_and_validate_base_url, AiConfig, ProviderConfig, ProviderKind};
use crate::runtime_config::RuntimeConfig;
use crate::storage::StorageEngine;
use crate::{Error, Result};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as JsonValue};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use zeroize::Zeroizing;

/// Zeroized in-memory API key that never prints its contents in `Debug`.
#[derive(Clone)]
struct SecretKey(Zeroizing<String>);

impl SecretKey {
    fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl fmt::Debug for SecretKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Chat message passed to [`AiRuntime::chat`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AiChatMessage {
    pub role: String,
    pub content: String,
}

/// Options for [`AiRuntime::chat`] and SQL `generate(prompt, options)`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AiChatOptions {
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub system: Option<String>,
    #[serde(default)]
    pub max_tokens: Option<u32>,
    #[serde(default)]
    pub temperature: Option<f32>,
}

/// Structured chat completion result.
#[derive(Debug, Clone)]
pub struct AiChatResult {
    pub content: String,
    pub provider: String,
    pub model: String,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
}

/// Model metadata surfaced by `/v1/chat/models`.
#[derive(Debug, Clone, Serialize)]
pub struct ConfiguredModelInfo {
    pub id: String,
    pub provider: String,
    pub kind: String,
    pub supports_chat: bool,
    pub supports_embeddings: bool,
}

#[derive(Default)]
struct RoleQuotaBucket {
    recent_calls: VecDeque<Instant>,
    day_index: u64,
    tokens_today: u64,
}

struct LoadedKeys {
    generation: u64,
    by_provider: BTreeMap<String, SecretKey>,
}

/// Runtime manager for outbound and local model calls.
pub struct AiRuntime {
    runtime_config: Arc<RuntimeConfig>,
    engine: Option<Weak<StorageEngine>>,
    keys: RwLock<LoadedKeys>,
    quotas: Mutex<HashMap<(String, String), RoleQuotaBucket>>,
}

impl fmt::Debug for AiRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AiRuntime").finish_non_exhaustive()
    }
}

thread_local! {
    static CURRENT_AI_RUNTIME: RefCell<Option<Arc<AiRuntime>>> = const { RefCell::new(None) };
}

/// Guard restoring the previous thread-local [`AiRuntime`] on drop.
pub struct AiRuntimeScope {
    prev: Option<Arc<AiRuntime>>,
}

impl Drop for AiRuntimeScope {
    fn drop(&mut self) {
        let prev = self.prev.take();
        CURRENT_AI_RUNTIME.with(|slot| {
            *slot.borrow_mut() = prev;
        });
    }
}

fn dedicated_io_runtime() -> Result<&'static tokio::runtime::Runtime> {
    static IO_RT: OnceLock<std::result::Result<tokio::runtime::Runtime, String>> = OnceLock::new();
    let res = IO_RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("hdb-ai-http")
            .enable_all()
            .build()
            .map_err(|e| format!("failed to build AI HTTP runtime: {e}"))
    });
    match res {
        Ok(rt) => Ok(rt),
        Err(msg) => Err(Error::internal(msg.clone())),
    }
}

fn run_async<F, T>(fut: F) -> Result<T>
where
    F: Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let rt = dedicated_io_runtime()?;
    let (tx, rx) = std::sync::mpsc::sync_channel::<Result<T>>(1);
    rt.spawn(async move {
        let out = fut.await;
        let _ = tx.send(out);
    });
    let wait = || {
        rx.recv()
            .map_err(|e| Error::internal(format!("AI HTTP worker channel closed: {e}")))?
    };
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
            return tokio::task::block_in_place(wait);
        }
    }
    wait()
}

fn current_utc_day() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() / 86_400)
}

fn effective_caller_role() -> String {
    if let Some(pinned) = crate::privileges::request::account() {
        if !pinned.is_empty() {
            return pinned.to_string();
        }
    }
    let user = crate::privileges::access::current_user_name();
    if user.is_empty() {
        "postgres".to_string()
    } else {
        user
    }
}

fn join_endpoint(base_url: &str, v1_suffix: &str) -> String {
    let trimmed = base_url.trim_end_matches('/');
    if let Some(without_v1) = trimmed.strip_suffix("/v1") {
        format!("{without_v1}/v1/{}", v1_suffix.trim_start_matches('/'))
    } else {
        format!("{trimmed}/v1/{}", v1_suffix.trim_start_matches('/'))
    }
}

fn build_http_client(cfg: &ProviderConfig) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_millis(cfg.connect_timeout_ms))
        .timeout(Duration::from_millis(cfg.request_timeout_ms))
        .build()
        .map_err(|e| Error::internal(format!("failed to construct AI HTTP client: {e}")))
}

fn verify_allowed_destination(ai: &AiConfig, target_url: &str) -> Result<()> {
    let parsed = reqwest::Url::parse(target_url)
        .map_err(|e| Error::config(format!("invalid outbound AI URL '{target_url}': {e}")))?;
    let scheme = parsed.scheme().to_ascii_lowercase();
    let Some(host) = parsed.host_str().map(str::to_ascii_lowercase) else {
        return Err(Error::sql_state(
            "42501",
            "outbound AI request refused: destination has no host",
        ));
    };
    let Some(port) = parsed.port_or_known_default() else {
        return Err(Error::sql_state(
            "42501",
            "outbound AI request refused: destination has no port",
        ));
    };

    let allowed = ai.provider.iter().any(|(name, p)| {
        p.base_url
            .as_deref()
            .and_then(|u| parse_and_validate_base_url(name, u).ok())
            .is_some_and(|(s, h, prt)| s == scheme && h == host && prt == port)
    });
    if !allowed {
        return Err(Error::sql_state(
            "42501",
            format!("outbound AI request refused: host '{host}:{port}' is not in configured [ai.provider] base_url"),
        ));
    }
    Ok(())
}

impl AiRuntime {
    /// Create a new [`AiRuntime`] bound to `runtime_config` and optional `StorageEngine`.
    pub fn new(runtime_config: Arc<RuntimeConfig>, engine: Option<Weak<StorageEngine>>) -> Arc<Self> {
        Arc::new(Self {
            runtime_config,
            engine,
            keys: RwLock::new(LoadedKeys {
                generation: 0,
                by_provider: BTreeMap::new(),
            }),
            quotas: Mutex::new(HashMap::new()),
        })
    }

    /// Bind `runtime` as the active [`AiRuntime`] on the current thread.
    #[must_use]
    pub fn enter_scope(runtime: &Arc<Self>) -> AiRuntimeScope {
        let prev = CURRENT_AI_RUNTIME.with(|slot| slot.borrow_mut().replace(Arc::clone(runtime)));
        AiRuntimeScope { prev }
    }

    /// Return the active thread-local [`AiRuntime`], if one is installed.
    pub fn current() -> Option<Arc<Self>> {
        CURRENT_AI_RUNTIME.with(|slot| slot.borrow().clone())
    }

    /// Snapshot of the live `[ai]` configuration.
    pub fn live_config(&self) -> AiConfig {
        self.runtime_config.live().ai.clone()
    }

    /// True if a default embedding provider is configured.
    pub fn has_default_embedding(&self) -> bool {
        let ai = self.live_config();
        ai.default_embedding
            .as_deref()
            .is_some_and(|name| ai.provider.contains_key(name))
    }

    /// True if a default chat provider is configured.
    pub fn has_default_chat(&self) -> bool {
        let ai = self.live_config();
        ai.default_chat
            .as_deref()
            .is_some_and(|name| ai.provider.contains_key(name))
    }

    /// List configured models across all `[ai.provider.<name>]` entries.
    pub fn list_configured_models(&self) -> Vec<ConfiguredModelInfo> {
        let ai = self.live_config();
        ai.provider
            .into_iter()
            .map(|(provider_name, cfg)| {
                let id = cfg
                    .model
                    .clone()
                    .unwrap_or_else(|| format!("local-embed-{provider_name}"));
                ConfiguredModelInfo {
                    id,
                    provider: provider_name,
                    kind: cfg.kind.as_str().to_string(),
                    supports_chat: cfg.kind.supports_chat(),
                    supports_embeddings: cfg.kind.supports_embeddings(),
                }
            })
            .collect()
    }

    fn ensure_not_standby_or_replay(&self) -> Result<()> {
        let engine_arc = self.engine.as_ref().and_then(Weak::upgrade);
        if engine_arc.as_deref().is_some_and(StorageEngine::is_replaying_wal)
            || crate::standby_posture::in_recovery(engine_arc.as_deref())
        {
            return Err(Error::sql_state(
                "25006",
                "outbound AI provider calls are refused on a standby or during WAL recovery",
            ));
        }
        Ok(())
    }

    fn secret_key_for(&self, ai: &AiConfig, provider_name: &str, cfg: &ProviderConfig) -> Result<Option<SecretKey>> {
        let gen = self.runtime_config.reload_generation();
        {
            let guard = self.keys.read();
            if guard.generation == gen {
                if cfg.api_key_file.is_none() {
                    return Ok(None);
                }
                if let Some(k) = guard.by_provider.get(provider_name) {
                    return Ok(Some(k.clone()));
                }
            }
        }
        let mut loaded = BTreeMap::new();
        for (name, p) in &ai.provider {
            if let Some(path) = &p.api_key_file {
                let raw = std::fs::read_to_string(path).map_err(|e| {
                    Error::config(format!(
                        "[ai.provider.{name}] failed to read api_key_file '{}': {e}",
                        path.display()
                    ))
                })?;
                let trimmed = raw.trim().to_string();
                if trimmed.is_empty() {
                    return Err(Error::config(format!(
                        "[ai.provider.{name}] api_key_file '{}' is empty",
                        path.display()
                    )));
                }
                loaded.insert(name.clone(), SecretKey(Zeroizing::new(trimmed)));
            }
        }
        let found = loaded.get(provider_name).cloned();
        let mut guard = self.keys.write();
        guard.generation = gen;
        guard.by_provider = loaded;
        Ok(found)
    }

    fn check_rate_and_spend(&self, provider_name: &str, role: &str, cfg: &ProviderConfig) -> Result<()> {
        let now = Instant::now();
        let today = current_utc_day();
        let mut map = self.quotas.lock();
        let bucket = map.entry((provider_name.to_string(), role.to_string())).or_default();
        if bucket.day_index != today {
            bucket.day_index = today;
            bucket.tokens_today = 0;
        }
        let window = Duration::from_secs(60);
        while let Some(&front) = bucket.recent_calls.front() {
            if now.duration_since(front) >= window {
                bucket.recent_calls.pop_front();
            } else {
                break;
            }
        }
        if let Some(limit) = cfg.rate_per_role_per_min {
            if bucket.recent_calls.len() >= limit as usize {
                return Err(Error::sql_state(
                    "53400",
                    format!(
                        "AI rate limit exceeded for role '{role}' on provider '{provider_name}' ({limit} requests/min)"
                    ),
                ));
            }
        }
        if let Some(spend_cap) = cfg.spend_cap_tokens_per_role_per_day {
            if bucket.tokens_today >= spend_cap {
                return Err(Error::sql_state(
                    "53400",
                    format!(
                        "AI daily token spend cap exceeded for role '{role}' on provider '{provider_name}' ({spend_cap} tokens/day)"
                    ),
                ));
            }
        }
        bucket.recent_calls.push_back(now);
        Ok(())
    }

    fn record_tokens(&self, provider_name: &str, role: &str, total_tokens: u64) {
        let today = current_utc_day();
        let mut map = self.quotas.lock();
        let bucket = map.entry((provider_name.to_string(), role.to_string())).or_default();
        if bucket.day_index != today {
            bucket.day_index = today;
            bucket.tokens_today = 0;
        }
        bucket.tokens_today = bucket.tokens_today.saturating_add(total_tokens);
    }

    fn emit_audit(
        &self,
        op: &str,
        role: &str,
        provider: &str,
        model: &str,
        prompt_tokens: u64,
        completion_tokens: u64,
        content: Option<(&str, &str)>,
        outcome: &str,
    ) {
        let branch = self
            .engine
            .as_ref()
            .and_then(Weak::upgrade)
            .and_then(|e| e.active_branch())
            .and_then(|bid| {
                self.engine
                    .as_ref()
                    .and_then(Weak::upgrade)
                    .and_then(|e| e.get_branch_name(bid.branch_id))
            })
            .unwrap_or_else(|| "main".to_string());
        let ctx = crate::audit::sink::Context {
            session: 0,
            role: role.to_string(),
            client: "ai".to_string(),
            database: "heliosdb".to_string(),
            branch,
        };
        let _ = crate::audit::sink::record_ai_call(
            &ctx,
            op,
            provider,
            model,
            prompt_tokens,
            completion_tokens,
            content,
            outcome,
        );
    }

    /// Embed one or more texts into float32 vectors.
    pub fn embed_texts(&self, texts: &[String], provider_override: Option<&str>) -> Result<Vec<Vec<f32>>> {
        self.ensure_not_standby_or_replay()?;
        let ai = self.live_config();
        let provider_name = match provider_override.filter(|s| !s.trim().is_empty()) {
            Some(explicit) => explicit.to_string(),
            None => ai.default_embedding.clone().ok_or_else(|| {
                Error::sql_state(
                    "0A000",
                    "AI embedding provider is not configured; set [ai] default_embedding and [ai.provider.<name>]",
                )
            })?,
        };
        let cfg = ai.provider.get(&provider_name).cloned().ok_or_else(|| {
            Error::sql_state(
                "0A000",
                format!(
                    "AI provider '{provider_name}' is not configured under [ai.provider.{provider_name}]: check [ai] default_embedding"
                ),
            )
        })?;
        if !cfg.kind.supports_embeddings() {
            return Err(Error::sql_state(
                "0A000",
                format!(
                    "AI provider '{provider_name}' of kind '{}' does not support embeddings",
                    cfg.kind.as_str()
                ),
            ));
        }

        let role = effective_caller_role();
        let model_label = cfg.model.clone().unwrap_or_else(|| "local-embed".to_string());
        if let Err(err) = self.check_rate_and_spend(&provider_name, &role, &cfg) {
            let code = err.raised_sqlstate().unwrap_or("53400");
            self.emit_audit("embed", &role, &provider_name, &model_label, 0, 0, None, code);
            return Err(err);
        }

        if texts.is_empty() {
            return Ok(Vec::new());
        }

        match cfg.kind {
            ProviderKind::LocalEmbed => {
                #[cfg(feature = "code-embed")]
                {
                    use crate::code_graph::{Embedder, FastEmbedder};
                    use once_cell::sync::OnceCell;

                    static LOCAL_EMBEDDER: OnceCell<FastEmbedder> = OnceCell::new();
                    let embedder = LOCAL_EMBEDDER.get_or_try_init(FastEmbedder::try_default)?;
                    let mut out = Vec::with_capacity(texts.len());
                    let mut chars_total = 0usize;
                    for t in texts {
                        chars_total = chars_total.saturating_add(t.len());
                        let v = embedder
                            .embed(t)?
                            .ok_or_else(|| Error::query_execution("local-embed returned empty embedding"))?;
                        out.push(v);
                    }
                    let approx_tokens = ((chars_total / 4).max(1)) as u64;
                    self.record_tokens(&provider_name, &role, approx_tokens);
                    let joined_in = texts.join("\n");
                    self.emit_audit(
                        "embed",
                        &role,
                        &provider_name,
                        &model_label,
                        approx_tokens,
                        0,
                        Some((&joined_in, "[vector]")),
                        "ok",
                    );
                    Ok(out)
                }
                #[cfg(not(feature = "code-embed"))]
                {
                    Err(Error::sql_state(
                        "0A000",
                        format!(
                            "AI provider '{provider_name}' of kind 'local-embed' requires Cargo feature 'code-embed'"
                        ),
                    ))
                }
            }
            ProviderKind::OpenaiCompatible => {
                let base_url = cfg
                    .base_url
                    .clone()
                    .ok_or_else(|| Error::config(format!("[ai.provider.{provider_name}] missing base_url")))?;
                let url = join_endpoint(&base_url, "embeddings");
                verify_allowed_destination(&ai, &url)?;
                let secret = self.secret_key_for(&ai, &provider_name, &cfg)?;
                let client = build_http_client(&cfg)?;
                let payload = json!({
                    "model": model_label,
                    "input": texts,
                });
                let expected_len = texts.len();
                let prov_for_err = provider_name.clone();
                let (vectors, prompt_tokens) = run_async(async move {
                    let mut req = client.post(&url).json(&payload);
                    if let Some(k) = secret {
                        req = req.bearer_auth(k.as_str());
                    }
                    let resp = req.send().await.map_err(|e| {
                        Error::query_execution(format!("AI provider '{prov_for_err}' embedding request failed: {e}"))
                    })?;
                    let status = resp.status();
                    let body: JsonValue = resp.json().await.map_err(|e| {
                        Error::query_execution(format!(
                            "AI provider '{prov_for_err}' returned invalid JSON ({status}): {e}"
                        ))
                    })?;
                    if !status.is_success() {
                        let detail = body
                            .get("error")
                            .and_then(|v| v.get("message").or(Some(v)))
                            .map(ToString::to_string)
                            .unwrap_or_else(|| status.to_string());
                        return Err(Error::query_execution(format!(
                            "AI provider '{prov_for_err}' returned HTTP {status}: {detail}"
                        )));
                    }
                    let Some(arr) = body.get("data").and_then(JsonValue::as_array) else {
                        return Err(Error::query_execution(format!(
                            "AI provider '{prov_for_err}' response missing 'data' array"
                        )));
                    };
                    let mut indexed: Vec<(usize, Vec<f32>)> = Vec::with_capacity(arr.len());
                    for (pos, item) in arr.iter().enumerate() {
                        let idx = item
                            .get("index")
                            .and_then(JsonValue::as_u64)
                            .map_or(pos, |v| v as usize);
                        let Some(raw_vec) = item.get("embedding").and_then(JsonValue::as_array) else {
                            return Err(Error::query_execution(format!(
                                "AI provider '{prov_for_err}' embedding item missing 'embedding' array"
                            )));
                        };
                        let mut vec_f32 = Vec::with_capacity(raw_vec.len());
                        for val in raw_vec {
                            let num = val
                                .as_f64()
                                .ok_or_else(|| Error::query_execution("embedding coordinate is not numeric"))?;
                            vec_f32.push(num as f32);
                        }
                        indexed.push((idx, vec_f32));
                    }
                    indexed.sort_by_key(|(idx, _)| *idx);
                    let vectors: Vec<Vec<f32>> = indexed.into_iter().map(|(_, v)| v).collect();
                    if vectors.len() != expected_len {
                        return Err(Error::query_execution(format!(
                            "AI provider '{prov_for_err}' returned {} embeddings for {expected_len} inputs",
                            vectors.len()
                        )));
                    }
                    let prompt_tokens = body
                        .get("usage")
                        .and_then(|u| u.get("prompt_tokens").or_else(|| u.get("total_tokens")))
                        .and_then(JsonValue::as_u64)
                        .unwrap_or(0);
                    Ok((vectors, prompt_tokens))
                })?;

                self.record_tokens(&provider_name, &role, prompt_tokens);
                let joined_in = texts.join("\n");
                self.emit_audit(
                    "embed",
                    &role,
                    &provider_name,
                    &model_label,
                    prompt_tokens,
                    0,
                    Some((&joined_in, "[vector]")),
                    "ok",
                );
                Ok(vectors)
            }
            ProviderKind::Anthropic => Err(Error::sql_state(
                "0A000",
                format!("AI provider '{provider_name}' of kind 'anthropic' does not support embeddings"),
            )),
        }
    }

    /// Convenience single-text embedding helper.
    pub fn embed_one(&self, text: &str, provider_override: Option<&str>) -> Result<Vec<f32>> {
        let mut vecs = self.embed_texts(&[text.to_string()], provider_override)?;
        vecs.pop()
            .ok_or_else(|| Error::internal("embedding response contained zero vectors"))
    }

    /// Generate a chat completion via the configured or explicitly requested provider.
    pub fn chat(&self, messages: &[AiChatMessage], opts: &AiChatOptions) -> Result<AiChatResult> {
        self.ensure_not_standby_or_replay()?;
        let ai = self.live_config();
        let provider_name = match opts.provider.as_deref().filter(|s| !s.trim().is_empty()) {
            Some(explicit) => explicit.to_string(),
            None => ai.default_chat.clone().ok_or_else(|| {
                Error::sql_state(
                    "0A000",
                    "AI chat provider is not configured; set [ai] default_chat and [ai.provider.<name>]",
                )
            })?,
        };
        let cfg = ai.provider.get(&provider_name).cloned().ok_or_else(|| {
            Error::sql_state(
                "0A000",
                format!(
                    "AI provider '{provider_name}' is not configured under [ai.provider.{provider_name}]: check [ai] default_chat"
                ),
            )
        })?;
        if !cfg.kind.supports_chat() {
            return Err(Error::sql_state(
                "0A000",
                format!(
                    "AI provider '{provider_name}' of kind '{}' does not support chat generation",
                    cfg.kind.as_str()
                ),
            ));
        }

        let model = opts
            .model
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(ToString::to_string)
            .or_else(|| cfg.model.clone())
            .ok_or_else(|| Error::config(format!("[ai.provider.{provider_name}] missing model")))?;

        let role = effective_caller_role();
        if let Err(err) = self.check_rate_and_spend(&provider_name, &role, &cfg) {
            let code = err.raised_sqlstate().unwrap_or("53400");
            self.emit_audit("chat", &role, &provider_name, &model, 0, 0, None, code);
            return Err(err);
        }

        let base_url = cfg
            .base_url
            .clone()
            .ok_or_else(|| Error::config(format!("[ai.provider.{provider_name}] missing base_url")))?;
        let secret = self.secret_key_for(&ai, &provider_name, &cfg)?;
        let client = build_http_client(&cfg)?;
        let prompt_preview: String = messages
            .iter()
            .map(|m| format!("{}={}", m.role, m.content))
            .collect::<Vec<_>>()
            .join(" | ");

        let result = match cfg.kind {
            ProviderKind::OpenaiCompatible => {
                let url = join_endpoint(&base_url, "chat/completions");
                verify_allowed_destination(&ai, &url)?;
                let mut wire_msgs = Vec::with_capacity(messages.len() + 1);
                if let Some(sys) = opts.system.as_deref().filter(|s| !s.is_empty()) {
                    wire_msgs.push(json!({ "role": "system", "content": sys }));
                }
                for m in messages {
                    wire_msgs.push(json!({ "role": m.role, "content": m.content }));
                }
                let mut payload = json!({
                    "model": model,
                    "messages": wire_msgs,
                });
                if let Some(obj) = payload.as_object_mut() {
                    if let Some(mt) = opts.max_tokens {
                        obj.insert("max_tokens".to_string(), json!(mt));
                    }
                    if let Some(temp) = opts.temperature {
                        obj.insert("temperature".to_string(), json!(temp));
                    }
                }
                let prov_err = provider_name.clone();
                let model_ret = model.clone();
                run_async(async move {
                    let mut req = client.post(&url).json(&payload);
                    if let Some(k) = secret {
                        req = req.bearer_auth(k.as_str());
                    }
                    let resp = req.send().await.map_err(|e| {
                        Error::query_execution(format!("AI provider '{prov_err}' chat request failed: {e}"))
                    })?;
                    let status = resp.status();
                    let body: JsonValue = resp.json().await.map_err(|e| {
                        Error::query_execution(format!(
                            "AI provider '{prov_err}' returned invalid JSON ({status}): {e}"
                        ))
                    })?;
                    if !status.is_success() {
                        let detail = body
                            .get("error")
                            .and_then(|v| v.get("message").or(Some(v)))
                            .map(ToString::to_string)
                            .unwrap_or_else(|| status.to_string());
                        return Err(Error::query_execution(format!(
                            "AI provider '{prov_err}' returned HTTP {status}: {detail}"
                        )));
                    }
                    let content = body
                        .get("choices")
                        .and_then(JsonValue::as_array)
                        .and_then(|arr| arr.first())
                        .and_then(|c| c.get("message"))
                        .and_then(|m| m.get("content"))
                        .and_then(JsonValue::as_str)
                        .ok_or_else(|| {
                            Error::query_execution(format!(
                                "AI provider '{prov_err}' response missing choices[0].message.content"
                            ))
                        })?
                        .to_string();
                    let prompt_tokens = body
                        .get("usage")
                        .and_then(|u| u.get("prompt_tokens"))
                        .and_then(JsonValue::as_u64)
                        .unwrap_or(0);
                    let completion_tokens = body
                        .get("usage")
                        .and_then(|u| u.get("completion_tokens"))
                        .and_then(JsonValue::as_u64)
                        .unwrap_or(0);
                    Ok(AiChatResult {
                        content,
                        provider: prov_err,
                        model: model_ret,
                        prompt_tokens,
                        completion_tokens,
                    })
                })
            }
            ProviderKind::Anthropic => {
                let url = join_endpoint(&base_url, "messages");
                verify_allowed_destination(&ai, &url)?;
                let mut system_parts: Vec<String> = Vec::new();
                if let Some(sys) = opts.system.as_deref().filter(|s| !s.is_empty()) {
                    system_parts.push(sys.to_string());
                }
                let mut wire_msgs = Vec::with_capacity(messages.len());
                for m in messages {
                    if m.role.eq_ignore_ascii_case("system") {
                        system_parts.push(m.content.clone());
                    } else {
                        let role_norm = if m.role.eq_ignore_ascii_case("assistant") {
                            "assistant"
                        } else {
                            "user"
                        };
                        wire_msgs.push(json!({ "role": role_norm, "content": m.content }));
                    }
                }
                if wire_msgs.is_empty() {
                    wire_msgs.push(json!({ "role": "user", "content": "" }));
                }
                let mut payload = json!({
                    "model": model,
                    "max_tokens": opts.max_tokens.unwrap_or(1024),
                    "messages": wire_msgs,
                });
                if let Some(obj) = payload.as_object_mut() {
                    if !system_parts.is_empty() {
                        obj.insert("system".to_string(), json!(system_parts.join("\n\n")));
                    }
                    if let Some(temp) = opts.temperature {
                        obj.insert("temperature".to_string(), json!(temp));
                    }
                }
                let prov_err = provider_name.clone();
                let model_ret = model.clone();
                run_async(async move {
                    let mut req = client
                        .post(&url)
                        .header("anthropic-version", "2023-06-01")
                        .json(&payload);
                    if let Some(k) = secret {
                        req = req.header("x-api-key", k.as_str());
                    }
                    let resp = req.send().await.map_err(|e| {
                        Error::query_execution(format!("AI provider '{prov_err}' chat request failed: {e}"))
                    })?;
                    let status = resp.status();
                    let body: JsonValue = resp.json().await.map_err(|e| {
                        Error::query_execution(format!(
                            "AI provider '{prov_err}' returned invalid JSON ({status}): {e}"
                        ))
                    })?;
                    if !status.is_success() {
                        let detail = body
                            .get("error")
                            .and_then(|v| v.get("message").or(Some(v)))
                            .map(ToString::to_string)
                            .unwrap_or_else(|| status.to_string());
                        return Err(Error::query_execution(format!(
                            "AI provider '{prov_err}' returned HTTP {status}: {detail}"
                        )));
                    }
                    let content = body
                        .get("content")
                        .and_then(JsonValue::as_array)
                        .map(|blocks| {
                            blocks
                                .iter()
                                .filter_map(|b| b.get("text").and_then(JsonValue::as_str))
                                .collect::<Vec<_>>()
                                .join("")
                        })
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            Error::query_execution(format!(
                                "AI provider '{prov_err}' response missing text content blocks"
                            ))
                        })?;
                    let prompt_tokens = body
                        .get("usage")
                        .and_then(|u| u.get("input_tokens"))
                        .and_then(JsonValue::as_u64)
                        .unwrap_or(0);
                    let completion_tokens = body
                        .get("usage")
                        .and_then(|u| u.get("output_tokens"))
                        .and_then(JsonValue::as_u64)
                        .unwrap_or(0);
                    Ok(AiChatResult {
                        content,
                        provider: prov_err,
                        model: model_ret,
                        prompt_tokens,
                        completion_tokens,
                    })
                })
            }
            ProviderKind::LocalEmbed => Err(Error::sql_state(
                "0A000",
                format!("AI provider '{provider_name}' of kind 'local-embed' does not support chat"),
            )),
        };

        match result {
            Ok(res) => {
                let total = res.prompt_tokens.saturating_add(res.completion_tokens);
                self.record_tokens(&provider_name, &role, total);
                self.emit_audit(
                    "chat",
                    &role,
                    &provider_name,
                    &model,
                    res.prompt_tokens,
                    res.completion_tokens,
                    Some((&prompt_preview, &res.content)),
                    "ok",
                );
                Ok(res)
            }
            Err(err) => {
                let code = err.raised_sqlstate().unwrap_or("XX000");
                self.emit_audit("chat", &role, &provider_name, &model, 0, 0, None, code);
                Err(err)
            }
        }
    }
}
