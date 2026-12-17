# `03_CODE_GRAPH_EMBEDDER_DDL_AND_GRAMMARS.md` — `body_vec` DDL Timing, `FastEmbedder` Presets/Cache, `tokenizers` Fix & Optional Shell Grammar

> **Parent index:** [`00_INDEX.md`](./00_INDEX.md)
> **Target files:** [`src/code_graph/storage.rs`](../../../src/code_graph/storage.rs), [`src/code_graph/embed.rs`](../../../src/code_graph/embed.rs), [`src/code_graph/parse.rs`](../../../src/code_graph/parse.rs), [`src/code_graph/symbols.rs`](../../../src/code_graph/symbols.rs), [`Cargo.toml`](../../../Cargo.toml)
> **Priority:** `P0` (`C1`, `C2`) / `P1` (`C3`)

---

## 1. C1 — Autocommit `ensure_body_vec_column` Outside Transactional `DdlJournal`

**File:** [`src/code_graph/storage.rs:380-405, 1093-1105, 1357-1365`](../../../src/code_graph/storage.rs#L1357-L1365)

### Problem
Today [`bulk_insert_symbols_batched`](../../../src/code_graph/storage.rs#L1093-L1098) calls `ensure_body_vec_column(db, dim)` **inside** `drain_chunk`'s `db.begin()` transaction. Because transactional `ALTER TABLE _hdb_code_symbols ADD COLUMN IF NOT EXISTS body_vec VECTOR(dim)` stages in `DdlJournal`, subsequent calls in the same transaction to `db.storage.catalog().get_table_schema("_hdb_code_symbols")` still see 12 columns and fail with:
`_hdb_code_symbols schema has 12 cols, fast path expects >= 13`.

Downstream (`heliosdb-codekb-mcp/src/ingest.rs:56-65`) currently works around this by invoking `code_index_with_embedder(NoopEmbedder)` followed by `heliosdb_nano::sql::dict::reserved::engine_ddl(|| db.execute("ALTER TABLE _hdb_code_symbols ADD COLUMN IF NOT EXISTS body_vec VECTOR(384)"))` before the real embedding pass.

### Exact Fix
1. Add optional dimension reporting on [`pub trait Embedder` (`src/code_graph/embed.rs:14-29`)](../../../src/code_graph/embed.rs#L14-L29):
   ```rust
   fn dimension(&self) -> Option<usize> {
       None // Overridden by FastEmbedder -> Some(384), custom -> Some(dim)
   }
   ```
2. Inside [`code_index_with_embedder`](../../../src/code_graph/storage.rs#L380-L398), **immediately after `bootstrap_tables(db)?` and while `!db.in_transaction()`**:
   - If `let Some(dim) = embedder.dimension()`, call `ensure_body_vec_column(db, dim)?` right away in autocommit mode (only on `"main"` / when column is absent).
   - Keep the existing `ensure_body_vec_column(db, dim)` call in `bulk_insert_symbols_batched` as a defensive check for dynamic custom embedders whose `dimension()` returns `None` (temporarily checking `!db.in_transaction()` or probing schema columns before opening the chunk transaction).

---

## 2. C2 — `FastEmbedder` Presets (`MultilingualE5Small`), Deterministic XDG Cache Dir & `tokenizers/fancy-regex`

**Files:** [`Cargo.toml:265, 405`](../../../Cargo.toml#L405), [`src/code_graph/embed.rs:14-29, 123-217`](../../../src/code_graph/embed.rs#L123-L217)

### 2A. Fix `tokenizers` Backend Feature Resolution (`Cargo.toml`)
`fastembed >= 7.8` dropped unconditional `tokenizers/onig` when `default-features = false` (matching Nano's `Cargo.toml:265`). Downstream crates enabling `heliosdb-nano` with `default-features = false, features = ["code-embed"]` fail compilation on `tokenizers 0.23` unless they manually pull `tokenizers` with `fancy-regex`.
- Add `tokenizers = { version = "0.23", optional = true, default-features = false, features = ["fancy-regex"] }` under `[dependencies]`.
- Update line 405:
  ```toml
  code-embed = ["dep:fastembed", "dep:tokenizers", "code-graph"]
  ```

### 2B. Deterministic Cache Directory (`src/code_graph/embed.rs`)
Currently `TextInitOptions::new(model)` defaults to `.fastembed_cache` relative to the process CWD whenever `HF_HOME` and `FASTEMBED_CACHE_DIR` are unset — polluting git repositories and failing inside containers whose `WORKDIR` is mounted read-only (`:ro`).
- Resolve the default cache path in priority order:
  1. Explicit `cache_dir: Option<&Path>` argument
  2. `HF_HOME` env var (already honored by `hf-hub` inside `fastembed`)
  3. `FASTEMBED_CACHE_DIR` env var
  4. `${XDG_CACHE_HOME:-$HOME/.cache}/heliosdb-nano/fastembed` (fallback `.fastembed_cache` only if neither `XDG_CACHE_HOME` nor `HOME` exists)
- Call `fastembed::TextInitOptions::new(model).with_cache_dir(resolved_dir)` and create the directory if needed.

### 2C. 384-Dim `EmbedModelPreset` & Asymmetric E5 Prefixing (`src/code_graph/embed.rs`)
Keep `body_vec VECTOR(384)` and PQ-HNSW `dim=384` intact while unlocking non-English / bilingual (`DE`/`FR`/`ES`/`EN`) retrieval:
1. Add preset enum gated on `#[cfg(feature = "code-embed")]`:
   ```rust
   #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
   pub enum EmbedModelPreset {
       #[default]
       BgeSmallEnV15,
       BgeSmallEnV15Q,
       MultilingualE5Small,
       ParaphraseMultilingualMiniLmL12V2,
   }
   ```
   With `EmbedModelPreset::from_str(&str)`, `slug(&self) -> &'static str`, `dimension(&self) -> usize` (`384` for all four), and `query_passage_prefixes(&self) -> (&'static str, &'static str)` (`("query: ", "passage: ")` for `MultilingualE5Small`, `("", "")` for BGE / MiniLM).
2. Add constructors on `FastEmbedder`:
   - `pub fn try_default() -> Result<Self>` (calls `with_preset(EmbedModelPreset::BgeSmallEnV15, None)`)
   - `pub fn with_preset(preset: EmbedModelPreset, cache_dir: Option<&Path>) -> Result<Self>`
   - Preserve `pub fn with_model(model: fastembed::EmbeddingModel) -> Result<Self>` for existing callers.
3. Add `fn embed_query(&self, text: &str) -> Result<Option<Vec<f32>>> { self.embed(text) }` to `pub trait Embedder`:
   - `FastEmbedder::embed` / `embed_batch` automatically prepend the preset's passage prefix (`"passage: "` for E5-small); `FastEmbedder::embed_query` prepends `"query: "` for search queries.

---

## 3. C3 — Optional `tree-sitter-bash` Grammar & Regression Lock-In Tests

**Files:** [`Cargo.toml:235-242, 381-390`](../../../Cargo.toml#L235-L242), [`src/code_graph/parse.rs:32-76`](../../../src/code_graph/parse.rs#L32-L76), [`src/code_graph/symbols.rs`](../../../src/code_graph/symbols.rs)

1. **Optional `Language::Bash` grammar (DevOps/runbook parity):**
   - Add `tree-sitter-bash = { version = "0.23", optional = true }` under `code-graph` (or gated under a sub-feature included in `code-graph`, `cargo:deny` clean).
   - Add `Language::Bash` mapping `"bash" | "sh" | "zsh"` → `"bash"` in [`parse.rs:32-76`](../../../src/code_graph/parse.rs#L32-L76) and extract `function_definition` symbols + command references in `symbols.rs` so `.sh` / `.bash` ops scripts referenced by runbooks get first-class `_hdb_code_symbols` & `MENTIONS` edges.
2. **Lock-in regression tests for issues already fixed on `dev/5.3`:**
   - **No-`ha-tier1` compile test** (in CI workflow / feature test): `cargo check --no-default-features --features encryption,vector-search,ring-crypto,code-graph,graph-rag,mcp-endpoint` must pass without `ha-tier1` (covering [`src/protocol/postgres/simple_fast.rs:29-38`](../../../src/protocol/postgres/simple_fast.rs#L29-L38)).
   - **Populated `force_reparse` test** (in `tests/`): Run `code_index` twice with `force_reparse = true` on a populated DB containing `_hdb_code_symbols` and `_hdb_code_symbol_refs` FK children to lock in [`src/code_graph/storage.rs:441`](../../../src/code_graph/storage.rs#L441) `TRUNCATE ... CASCADE`.
   - **Clean-start `body_vec` test** (in `tests/` with mock `Embedder` returning `dimension() -> Some(384)`): Verify first-run `code_index_with_embedder` on a brand-new DB succeeds without pre-running `ALTER TABLE _hdb_code_symbols ADD COLUMN body_vec` manually.
