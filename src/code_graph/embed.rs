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
pub use fastembed_impl::FastEmbedder;

#[cfg(feature = "code-embed")]
mod fastembed_impl {
    use super::{Embedder, Error, Result};
    use std::sync::Mutex;

    /// Default in-process embedder. Lazily initialises a single
    /// `fastembed::TextEmbedding` instance behind a Mutex: in fastembed 7.x
    /// `embed` takes `&mut self` (the ORT session's `run` needs exclusive
    /// access), so the Mutex is what makes the embedder shareable.  Default
    /// model is `BGESmallENV15` — 384-dim, English, ~30 MB.
    pub struct FastEmbedder {
        inner: Mutex<fastembed::TextEmbedding>,
    }

    impl FastEmbedder {
        /// Construct with the default `BGESmallENV15` model.
        pub fn try_default() -> Result<Self> {
            Self::with_model(fastembed::EmbeddingModel::BGESmallENV15)
        }

        pub fn with_model(model: fastembed::EmbeddingModel) -> Result<Self> {
            // `TextInitOptions` is the 7.x name; `InitOptions` is deprecated.
            // Defaults are unchanged from 4.x: cache dir from
            // `fastembed::get_cache_dir()`, max length 512, download progress
            // shown, intra-op threads = all CPUs.
            let opts = fastembed::TextInitOptions::new(model);
            let inner = fastembed::TextEmbedding::try_new(opts)
                .map_err(|e| Error::query_execution(format!("fastembed init: {e}")))?;
            Ok(Self {
                inner: Mutex::new(inner),
            })
        }
    }

    impl std::fmt::Debug for FastEmbedder {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("FastEmbedder").finish()
        }
    }

    impl Embedder for FastEmbedder {
        fn embed(&self, text: &str) -> Result<Option<Vec<f32>>> {
            let mut guard = self
                .inner
                .lock()
                .map_err(|e| Error::query_execution(format!("fastembed lock: {e}")))?;
            // The model expects a batch; run with a one-element slice.
            let mut out = guard
                .embed([text], None)
                .map_err(|e| Error::query_execution(format!("fastembed embed: {e}")))?;
            Ok(out.pop())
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
                // 7.x takes `impl AsRef<[S]>`, so the borrowed slice goes in
                // as-is (4.x required an owned `Vec<S>`, hence a String copy).
                let out = guard
                    .embed(chunk, Some(256))
                    .map_err(|e| Error::query_execution(format!("fastembed embed_batch: {e}")))?;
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
    }
}
