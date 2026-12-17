//! Pluggable embedder. Nano ships no inference runtime; a user who
//! wants `body_vec` populated points `HttpEmbedder` at an external
//! endpoint (ollama, voyage, openai, custom — any service returning
//! `{"embedding": [f32, ...]}` for a POSTed `{"input": "..."}`).
//!
//! If no embedder is configured, `NoopEmbedder` is used and `body_vec`
//! stays `NULL`. BM25 and hybrid retrieval still work — every callable
//! `lsp_*` function has a BM25 or literal-match path.

use crate::{Error, Result};

/// Dimensionality is determined by the server; Nano doesn't care as
/// long as the vector is stable across calls.
pub trait Embedder: Send + Sync {
    fn embed(&self, text: &str) -> Result<Option<Vec<f32>>>;

    /// Known fixed embedding vector dimension when statically determined by
    /// the embedder configuration. Returning `Some(dim)` allows `code_index`
    /// to add `_hdb_code_symbols.body_vec VECTOR(dim)` in autocommit mode before
    /// any chunk write transaction opens.
    fn dimension(&self) -> Option<usize> {
        None
    }

    /// Embed a retrieval query. Presets with asymmetric query/passage prefixes
    /// (`MultilingualE5Small`) override this to prepend `"query: "` instead of
    /// `"passage: "`.
    fn embed_query(&self, text: &str) -> Result<Option<Vec<f32>>> {
        self.embed(text)
    }

    /// Embed many texts in one call. Result is 1:1 with `texts` by index.
    ///
    /// Default impl loops `embed` so `NoopEmbedder`/`HttpEmbedder` work
    /// unchanged. Implementations backed by a batching runtime
    /// (`FastEmbedder` → fastembed/ORT) override this to amortize the
    /// per-call lock + inference overhead — the ingest path embeds hundreds
    /// of thousands of symbols, and a per-symbol single-element call under one
    /// `Mutex` is the dominant ingest cost. Opt-in / additive: nothing on the
    /// OLTP path embeds, so this cannot affect `pg35_benchmark`.
    fn embed_batch(&self, texts: &[&str]) -> Result<Vec<Option<Vec<f32>>>> {
        texts.iter().map(|t| self.embed(t)).collect()
    }
}

/// Default. Never emits a vector — `body_vec` stays `NULL`.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopEmbedder;

impl Embedder for NoopEmbedder {
    fn embed(&self, _text: &str) -> Result<Option<Vec<f32>>> {
        Ok(None)
    }
}

/// Calls a configured HTTP endpoint at embed time. Keeps the request
/// shape deliberately simple:
///
/// ```json
/// POST <endpoint>    { "input": "<text>" }
/// -> 200             { "embedding": [0.1, 0.2, ...] }
/// ```
///
/// Users who need a different wire shape can write their own
/// `Embedder`. Phase 1 scope is the above plus a bearer token.
#[derive(Debug, Clone)]
pub struct HttpEmbedder {
    endpoint: String,
    bearer_token: Option<String>,
    timeout_ms: u64,
}

impl HttpEmbedder {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            bearer_token: None,
            timeout_ms: 30_000,
        }
    }

    pub fn with_bearer(mut self, token: impl Into<String>) -> Self {
        self.bearer_token = Some(token.into());
        self
    }

    pub fn with_timeout_ms(mut self, ms: u64) -> Self {
        self.timeout_ms = ms;
        self
    }
}

impl Embedder for HttpEmbedder {
    fn embed(&self, text: &str) -> Result<Option<Vec<f32>>> {
        // Use blocking reqwest — the index path is itself synchronous
        // (runs inside a single `code_index` call), and we'd otherwise
        // need to pull in a Tokio runtime inside the embedded path.
        // reqwest is already a workspace dependency.
        let client = reqwest::blocking::Client::builder()
            .timeout(std::time::Duration::from_millis(self.timeout_ms))
            .build()
            .map_err(|e| Error::query_execution(format!("embedder client: {e}")))?;

        let body = serde_json::json!({ "input": text });
        let mut req = client.post(&self.endpoint).json(&body);
        if let Some(tok) = &self.bearer_token {
            req = req.bearer_auth(tok);
        }
        let resp = req
            .send()
            .map_err(|e| Error::query_execution(format!("embedder request: {e}")))?;
        if !resp.status().is_success() {
            return Err(Error::query_execution(format!(
                "embedder returned HTTP {}",
                resp.status()
            )));
        }
        let parsed: EmbeddingResponse = resp
            .json()
            .map_err(|e| Error::query_execution(format!("embedder response: {e}")))?;
        Ok(Some(parsed.embedding))
    }
}

#[derive(serde::Deserialize)]
struct EmbeddingResponse {
    embedding: Vec<f32>,
}

// ── In-process embedder via fastembed-rs ────────────────────────────────
//
// Gated on `code-embed`. Wraps `fastembed::TextEmbedding` so the
// indexer can populate `body_vec` without leaving the process.  The
// model cache (~150 MB on first run) is fastembed's default: `$HF_HOME`
// if set, else `$FASTEMBED_CACHE_DIR`, else `./.fastembed_cache`
// relative to the process working directory.

#[cfg(feature = "code-embed")]
pub use fastembed_impl::{resolve_fastembed_cache_dir, EmbedModelPreset, FastEmbedder};

#[cfg(feature = "code-embed")]
mod fastembed_impl {
    use super::{Embedder, Error, Result};
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    /// Pre-configured 384-dimensional local fastembed presets compatible with
    /// `_hdb_code_symbols.body_vec VECTOR(384)` and PQ-HNSW persistence.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
    pub enum EmbedModelPreset {
        #[default]
        BgeSmallEnV15,
        BgeSmallEnV15Q,
        MultilingualE5Small,
        ParaphraseMultilingualMiniLmL12V2,
    }

    impl EmbedModelPreset {
        /// Parse a preset slug (case-insensitive, `-` / `_` flexible).
        pub fn parse_preset(s: &str) -> Option<Self> {
            match s.trim().to_ascii_lowercase().as_str() {
                "bge-small-en-v1.5" | "bge_small_en_v1.5" | "bgesmallenv15" | "baai/bge-small-en-v1.5" => {
                    Some(Self::BgeSmallEnV15)
                }
                "bge-small-en-v1.5q" | "bge_small_en_v1.5q" | "bgesmallenv15q" => Some(Self::BgeSmallEnV15Q),
                "multilingual-e5-small" | "multilingual_e5_small" | "e5-small" | "intfloat/multilingual-e5-small" => {
                    Some(Self::MultilingualE5Small)
                }
                "paraphrase-multilingual-minilm-l12-v2"
                | "paraphrase_multilingual_minilm_l12_v2"
                | "minilm-l12-v2"
                | "sentence-transformers/paraphrase-multilingual-minilm-l12-v2" => {
                    Some(Self::ParaphraseMultilingualMiniLmL12V2)
                }
                _ => None,
            }
        }

        /// Canonical identifier slug for configuration and diagnostics.
        pub const fn slug(self) -> &'static str {
            match self {
                Self::BgeSmallEnV15 => "bge-small-en-v1.5",
                Self::BgeSmallEnV15Q => "bge-small-en-v1.5q",
                Self::MultilingualE5Small => "multilingual-e5-small",
                Self::ParaphraseMultilingualMiniLmL12V2 => "paraphrase-multilingual-minilm-l12-v2",
            }
        }

        /// Output embedding vector dimension (all presets produce 384 dims).
        pub const fn dimension(self) -> usize {
            384
        }

        /// Asymmetric `(query_prefix, passage_prefix)` pair for E5 models.
        pub const fn query_passage_prefixes(self) -> (&'static str, &'static str) {
            match self {
                Self::MultilingualE5Small => ("query: ", "passage: "),
                Self::BgeSmallEnV15 | Self::BgeSmallEnV15Q | Self::ParaphraseMultilingualMiniLmL12V2 => ("", ""),
            }
        }

        fn to_fastembed_model(self) -> fastembed::EmbeddingModel {
            match self {
                Self::BgeSmallEnV15 => fastembed::EmbeddingModel::BGESmallENV15,
                Self::BgeSmallEnV15Q => fastembed::EmbeddingModel::BGESmallENV15Q,
                Self::MultilingualE5Small => fastembed::EmbeddingModel::MultilingualE5Small,
                Self::ParaphraseMultilingualMiniLmL12V2 => fastembed::EmbeddingModel::ParaphraseMLMiniLML12V2,
            }
        }
    }

    impl std::str::FromStr for EmbedModelPreset {
        type Err = Error;

        fn from_str(s: &str) -> Result<Self> {
            Self::parse_preset(s).ok_or_else(|| Error::query_execution(format!("unknown EmbedModelPreset: '{s}'")))
        }
    }

    /// Resolve a deterministic, CWD-independent cache directory for fastembed
    /// weights: `explicit -> HF_HOME -> FASTEMBED_CACHE_DIR -> $XDG_CACHE_HOME/heliosdb-nano/fastembed -> $HOME/.cache/heliosdb-nano/fastembed -> .fastembed_cache`.
    pub fn resolve_fastembed_cache_dir(explicit: Option<&Path>) -> PathBuf {
        if let Some(dir) = explicit {
            return dir.to_path_buf();
        }
        if let Some(v) = std::env::var_os("HF_HOME").filter(|v| !v.is_empty()) {
            return PathBuf::from(v);
        }
        if let Some(v) = std::env::var_os("FASTEMBED_CACHE_DIR").filter(|v| !v.is_empty()) {
            return PathBuf::from(v);
        }
        if let Some(base) = std::env::var_os("XDG_CACHE_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME")
                    .filter(|v| !v.is_empty())
                    .map(|h| PathBuf::from(h).join(".cache"))
            })
        {
            return base.join("heliosdb-nano").join("fastembed");
        }
        PathBuf::from(".fastembed_cache")
    }

    /// Default in-process embedder. Lazily initialises a single
    /// `fastembed::TextEmbedding` instance behind a Mutex: in fastembed 7.x
    /// `embed` takes `&mut self` (the ORT session's `run` needs exclusive
    /// access), so the Mutex is what makes the embedder shareable. Default
    /// model is `BGESmallENV15` — 384-dim, English, ~30 MB.
    pub struct FastEmbedder {
        inner: Mutex<fastembed::TextEmbedding>,
        query_prefix: &'static str,
        passage_prefix: &'static str,
        dim: Option<usize>,
    }

    impl FastEmbedder {
        /// Construct with the default `BGESmallENV15` model and XDG cache dir.
        pub fn try_default() -> Result<Self> {
            Self::with_preset(EmbedModelPreset::BgeSmallEnV15, None)
        }

        /// Construct using an [`EmbedModelPreset`] and optional explicit cache dir.
        pub fn with_preset(preset: EmbedModelPreset, cache_dir: Option<&Path>) -> Result<Self> {
            let (query_prefix, passage_prefix) = preset.query_passage_prefixes();
            let resolved_dir = resolve_fastembed_cache_dir(cache_dir);
            let _ = std::fs::create_dir_all(&resolved_dir);
            let opts = fastembed::TextInitOptions::new(preset.to_fastembed_model()).with_cache_dir(resolved_dir);
            let inner = fastembed::TextEmbedding::try_new(opts)
                .map_err(|e| Error::query_execution(format!("fastembed init: {e}")))?;
            Ok(Self {
                inner: Mutex::new(inner),
                query_prefix,
                passage_prefix,
                dim: Some(preset.dimension()),
            })
        }

        pub fn with_model(model: fastembed::EmbeddingModel) -> Result<Self> {
            let (query_prefix, passage_prefix) = match model {
                fastembed::EmbeddingModel::MultilingualE5Small => ("query: ", "passage: "),
                _ => ("", ""),
            };
            let dim = match model {
                fastembed::EmbeddingModel::BGESmallENV15
                | fastembed::EmbeddingModel::BGESmallENV15Q
                | fastembed::EmbeddingModel::MultilingualE5Small
                | fastembed::EmbeddingModel::ParaphraseMLMiniLML12V2
                | fastembed::EmbeddingModel::ParaphraseMLMiniLML12V2Q => Some(384),
                _ => None,
            };
            let resolved_dir = resolve_fastembed_cache_dir(None);
            let _ = std::fs::create_dir_all(&resolved_dir);
            let opts = fastembed::TextInitOptions::new(model).with_cache_dir(resolved_dir);
            let inner = fastembed::TextEmbedding::try_new(opts)
                .map_err(|e| Error::query_execution(format!("fastembed init: {e}")))?;
            Ok(Self {
                inner: Mutex::new(inner),
                query_prefix,
                passage_prefix,
                dim,
            })
        }

        fn embed_prefixed(&self, prefix: &str, text: &str) -> Result<Option<Vec<f32>>> {
            let mut guard = self
                .inner
                .lock()
                .map_err(|e| Error::query_execution(format!("fastembed lock: {e}")))?;
            let owned;
            let input = if prefix.is_empty() {
                text
            } else {
                owned = format!("{prefix}{text}");
                owned.as_str()
            };
            let mut out = guard
                .embed([input], None)
                .map_err(|e| Error::query_execution(format!("fastembed embed: {e}")))?;
            Ok(out.pop())
        }
    }

    impl std::fmt::Debug for FastEmbedder {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("FastEmbedder").field("dim", &self.dim).finish()
        }
    }

    impl Embedder for FastEmbedder {
        fn dimension(&self) -> Option<usize> {
            self.dim
        }

        fn embed_query(&self, text: &str) -> Result<Option<Vec<f32>>> {
            self.embed_prefixed(self.query_prefix, text)
        }

        fn embed(&self, text: &str) -> Result<Option<Vec<f32>>> {
            self.embed_prefixed(self.passage_prefix, text)
        }

        /// One `embed` call per sub-batch instead of one per text. fastembed
        /// splits the input into `Some(256)`-row ORT inferences (run in order;
        /// 4.x ran them in parallel over rayon, 7.x runs them sequentially
        /// because `Session::run` needs `&mut`) and ORT itself uses every CPU
        /// (`intra_threads` default), so a single batched call collapses the
        /// serial per-symbol embed tail. `Some(256)` bounds peak memory
        /// (BGESmallENV15 is static-precision → batching is safe).
        /// Returns one `Some(vec)` per input text, in input order.
        fn embed_batch(&self, texts: &[&str]) -> Result<Vec<Option<Vec<f32>>>> {
            if texts.is_empty() {
                return Ok(Vec::new());
            }
            // Bound peak memory by processing the input in sub-batches, even
            // when the caller passes a very large slice. CodeIndexOptions
            // chunk_size=None batches the whole corpus, which on a >=10k-file
            // repo materializes ~344k strings + 384-dim vectors at once (tens of
            // GB RSS, measured 40.8 GB on a large corpus). MAX_BATCH caps peak
            // memory regardless of caller chunking; fastembed still batches the
            // ORT inference internally (Some(256)) within each sub-batch.
            const MAX_BATCH: usize = 2048;
            let mut guard = self
                .inner
                .lock()
                .map_err(|e| Error::query_execution(format!("fastembed lock: {e}")))?;
            let mut result: Vec<Option<Vec<f32>>> = Vec::with_capacity(texts.len());
            for chunk in texts.chunks(MAX_BATCH) {
                let out = if self.passage_prefix.is_empty() {
                    guard
                        .embed(chunk, Some(256))
                        .map_err(|e| Error::query_execution(format!("fastembed embed_batch: {e}")))?
                } else {
                    let prefixed: Vec<String> = chunk.iter().map(|t| format!("{}{}", self.passage_prefix, t)).collect();
                    guard
                        .embed(prefixed, Some(256))
                        .map_err(|e| Error::query_execution(format!("fastembed embed_batch: {e}")))?
                };
                // fastembed returns one embedding per input, in order.
                debug_assert_eq!(out.len(), chunk.len());
                result.extend(out.into_iter().map(Some));
            }
            Ok(result)
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn noop_returns_none() {
        let e = NoopEmbedder;
        assert!(e.embed("anything").unwrap().is_none());
        assert_eq!(e.dimension(), None);
        assert!(e.embed_query("anything").unwrap().is_none());
    }

    #[cfg(feature = "code-embed")]
    #[test]
    fn preset_metadata_and_cache_dir_resolution() {
        assert_eq!(
            EmbedModelPreset::parse_preset("multilingual-e5-small"),
            Some(EmbedModelPreset::MultilingualE5Small)
        );
        assert_eq!(EmbedModelPreset::MultilingualE5Small.dimension(), 384);
        assert_eq!(
            EmbedModelPreset::MultilingualE5Small.query_passage_prefixes(),
            ("query: ", "passage: ")
        );
        assert_eq!(EmbedModelPreset::BgeSmallEnV15.query_passage_prefixes(), ("", ""));
        let explicit = std::path::Path::new("/tmp/custom-fastembed");
        assert_eq!(resolve_fastembed_cache_dir(Some(explicit)), explicit);
    }
}
