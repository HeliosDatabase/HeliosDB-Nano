//! Configuration for `[ai]` and `[ai.provider.<name>]`.
//!
//! No model vendor is configured by default. API keys are read from
//! `api_key_file` on disk by [`super::runtime::AiRuntime`] and never stored
//! inline in configuration, views, `SHOW` output, or `Debug` formatting.

use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::net::IpAddr;
use std::path::PathBuf;

/// Supported AI provider wire families.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProviderKind {
    /// In-process local text embedder (requires Cargo feature `code-embed`).
    LocalEmbed,
    /// OpenAI-compatible HTTP endpoints (`/v1/embeddings`, `/v1/chat/completions`).
    OpenaiCompatible,
    /// Anthropic Messages HTTP endpoint (`/v1/messages`; chat only).
    Anthropic,
}

impl ProviderKind {
    /// Canonical kebab-case identifier.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LocalEmbed => "local-embed",
            Self::OpenaiCompatible => "openai-compatible",
            Self::Anthropic => "anthropic",
        }
    }

    /// True if this provider kind supports vector embeddings.
    pub fn supports_embeddings(self) -> bool {
        matches!(self, Self::LocalEmbed | Self::OpenaiCompatible)
    }

    /// True if this provider kind supports chat/text generation.
    pub fn supports_chat(self) -> bool {
        matches!(self, Self::OpenaiCompatible | Self::Anthropic)
    }
}

fn default_connect_timeout_ms() -> u64 {
    5_000
}

fn default_request_timeout_ms() -> u64 {
    30_000
}

/// Configuration for one named `[ai.provider.<name>]` entry.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderConfig {
    /// Wire shape / runtime kind.
    pub kind: ProviderKind,
    /// Base URL (`https://...`, or `http://` strictly on loopback for local mock/dev servers).
    #[serde(default)]
    pub base_url: Option<String>,
    /// Path to file holding the API key. Secrets inline in TOML are rejected.
    #[serde(default)]
    pub api_key_file: Option<PathBuf>,
    /// Model identifier sent to the provider.
    #[serde(default)]
    pub model: Option<String>,
    /// TCP/TLS connect timeout in milliseconds.
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    /// Total HTTP request timeout in milliseconds.
    #[serde(default = "default_request_timeout_ms")]
    pub request_timeout_ms: u64,
    /// Maximum requests per database role per rolling 60-second window.
    #[serde(default, alias = "rate_limit_per_role_per_min")]
    pub rate_per_role_per_min: Option<u32>,
    /// Maximum total tokens (prompt + completion) per database role per UTC day.
    #[serde(default, alias = "token_spend_cap_per_role")]
    pub spend_cap_tokens_per_role_per_day: Option<u64>,
}

impl fmt::Debug for ProviderConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProviderConfig")
            .field("kind", &self.kind)
            .field("base_url", &self.base_url)
            .field("api_key_file", &self.api_key_file.as_ref().map(|_| "[configured-path]"))
            .field("model", &self.model)
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field("rate_per_role_per_min", &self.rate_per_role_per_min)
            .field(
                "spend_cap_tokens_per_role_per_day",
                &self.spend_cap_tokens_per_role_per_day,
            )
            .finish()
    }
}

/// Top-level `[ai]` configuration section.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AiConfig {
    /// Default provider name for `embed()` and semantic/hybrid text search.
    pub default_embedding: Option<String>,
    /// Default provider name for `generate()` and chat completions.
    pub default_chat: Option<String>,
    /// Named provider configurations (`[ai.provider.<name>]`).
    pub provider: BTreeMap<String, ProviderConfig>,
}

/// Returns true if `host` is a loopback address (`localhost`, `127.0.0.0/8`, or `::1`).
pub fn is_loopback_host(host: &str) -> bool {
    let trimmed = host.trim_start_matches('[').trim_end_matches(']');
    if trimmed.eq_ignore_ascii_case("localhost") {
        return true;
    }
    trimmed.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// Validate a `base_url` string and return `(scheme, host, effective_port)`.
pub fn parse_and_validate_base_url(name: &str, raw: &str) -> Result<(String, String, u16)> {
    let parsed = reqwest::Url::parse(raw)
        .map_err(|e| Error::config(format!("[ai.provider.{name}] invalid base_url '{raw}': {e}")))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(Error::config(format!(
            "[ai.provider.{name}] base_url must not embed credentials; use api_key_file"
        )));
    }
    let scheme = parsed.scheme().to_ascii_lowercase();
    let Some(host) = parsed.host_str().map(str::to_ascii_lowercase) else {
        return Err(Error::config(format!(
            "[ai.provider.{name}] base_url '{raw}' is missing a host"
        )));
    };
    match scheme.as_str() {
        "https" => {}
        "http" if is_loopback_host(&host) => {}
        "http" => {
            return Err(Error::config(format!(
                "[ai.provider.{name}] plain http base_url is allowed only on loopback (127.0.0.1, [::1], localhost); use https for '{host}'"
            )));
        }
        other => {
            return Err(Error::config(format!(
                "[ai.provider.{name}] unsupported URL scheme '{other}' in base_url; expected https"
            )));
        }
    }
    let Some(port) = parsed.port_or_known_default() else {
        return Err(Error::config(format!(
            "[ai.provider.{name}] base_url '{raw}' has no known port"
        )));
    };
    Ok((scheme, host, port))
}

impl AiConfig {
    /// Validate all `[ai]` settings and provider entries.
    pub fn validate(&self) -> Result<()> {
        for (name, p) in &self.provider {
            if name.trim().is_empty() {
                return Err(Error::config("[ai.provider] name must not be empty"));
            }
            if p.connect_timeout_ms == 0 || p.request_timeout_ms == 0 {
                return Err(Error::config(format!(
                    "[ai.provider.{name}] connect_timeout_ms and request_timeout_ms must be > 0"
                )));
            }
            if let Some(rate) = p.rate_per_role_per_min {
                if rate == 0 {
                    return Err(Error::config(format!(
                        "[ai.provider.{name}] rate_per_role_per_min must be > 0 when set"
                    )));
                }
            }
            if let Some(cap) = p.spend_cap_tokens_per_role_per_day {
                if cap == 0 {
                    return Err(Error::config(format!(
                        "[ai.provider.{name}] spend_cap_tokens_per_role_per_day must be > 0 when set"
                    )));
                }
            }
            if let Some(path) = &p.api_key_file {
                let raw = std::fs::read_to_string(path).map_err(|e| {
                    Error::config(format!(
                        "[ai.provider.{name}] failed to read api_key_file '{}': {e}",
                        path.display()
                    ))
                })?;
                if raw.trim().is_empty() {
                    return Err(Error::config(format!(
                        "[ai.provider.{name}] api_key_file '{}' is empty",
                        path.display()
                    )));
                }
            }
            match p.kind {
                ProviderKind::LocalEmbed => {
                    if !cfg!(feature = "code-embed") {
                        return Err(Error::config(format!(
                            "[ai.provider.{name}] kind 'local-embed' requires Cargo feature 'code-embed'"
                        )));
                    }
                    if p.base_url.is_some() {
                        return Err(Error::config(format!(
                            "[ai.provider.{name}] kind 'local-embed' does not accept base_url"
                        )));
                    }
                }
                ProviderKind::OpenaiCompatible | ProviderKind::Anthropic => {
                    let Some(url) = p.base_url.as_deref() else {
                        return Err(Error::config(format!(
                            "[ai.provider.{name}] kind '{}' requires base_url",
                            p.kind.as_str()
                        )));
                    };
                    let _ = parse_and_validate_base_url(name, url)?;
                    let Some(model) = p.model.as_deref() else {
                        return Err(Error::config(format!(
                            "[ai.provider.{name}] kind '{}' requires model",
                            p.kind.as_str()
                        )));
                    };
                    if model.trim().is_empty() {
                        return Err(Error::config(format!("[ai.provider.{name}] model must not be empty")));
                    }
                }
            }
        }

        if let Some(emb) = &self.default_embedding {
            let Some(p) = self.provider.get(emb) else {
                return Err(Error::config(format!(
                    "[ai] default_embedding references unknown provider '{emb}'"
                )));
            };
            if !p.kind.supports_embeddings() {
                return Err(Error::config(format!(
                    "[ai] default_embedding provider '{emb}' of kind '{}' does not support embeddings",
                    p.kind.as_str()
                )));
            }
        }

        if let Some(chat) = &self.default_chat {
            let Some(p) = self.provider.get(chat) else {
                return Err(Error::config(format!(
                    "[ai] default_chat references unknown provider '{chat}'"
                )));
            };
            if !p.kind.supports_chat() {
                return Err(Error::config(format!(
                    "[ai] default_chat provider '{chat}' of kind '{}' does not support chat",
                    p.kind.as_str()
                )));
            }
        }

        Ok(())
    }
}
