# `01_GRAPHRAG_INGEST_AND_SEARCH.md` — Fence-Aware Markdown Chunking, Re-Ingest Correctness & Hybrid/Diverse Retrieval

> **Parent index:** [`00_INDEX.md`](./00_INDEX.md)
> **Target files:** [`src/graph_rag/ingest.rs`](../../../src/graph_rag/ingest.rs), [`src/graph_rag/search.rs`](../../../src/graph_rag/search.rs), [`src/graph_rag/schema.rs`](../../../src/graph_rag/schema.rs)
> **Priority:** `P0`

---

## 1. Benchmark Root Causes Triggering These Changes

Real-world Confluence/runbook (`IXODBS`) and monorepo (`Full`) benchmarks surfaced four concrete defects in `graph_rag::ingest_docs` and `graph_rag::graph_rag_search`:

1. **False headings inside fenced code blocks:** Operational Markdown runbooks contain ```` ```bash ````, ```` ```yaml ````, and ```` ```sql ```` blocks with `# comment` lines. [`split_markdown_headings`](../../../src/graph_rag/ingest.rs#L144-L171) treats every `# ` line as a Markdown ATX heading, turning shell comments into bogus `DocSection` rows.
2. **Stale chunks and orphaned `PART_OF` edges on re-ingest:** In [`ingest_docs`](../../../src/graph_rag/ingest.rs#L97-L138), `existing.contains(&src_ref)` and `existing.contains(&chunk_ref)` skip updates even when document text changes, and when `existing.contains(&section_ref)` skips creating a `DocSection`, `section_parent` is never updated to that section's `node_id` (leaving it `None` or pointing to the previous heading).
3. **Missing heading/title context and frontmatter provenance on chunks:** Generic section titles like `## Ziel`, `## Prerequisites`, or `## Debugging` lack parent document context in BM25/vector text, while YAML frontmatter (`--- ... ---`) consumes `doc:<id>:chunk:0` and forces extra full-file lookups just to recover `id`, `source_url`, and `updated_at`.
4. **No per-document diversity or BM25/hybrid ranking in `graph_rag_search`:** [`graph_rag_search`](../../../src/graph_rag/search.rs#L89-L163) performs case-insensitive substring matching (`!title.to_lowercase().contains(&needle) && !text.to_lowercase().contains(&needle)`) sorted by `(hop_distance ASC, node_id ASC)`. Multi-word paraphrases return zero seeds, broad synthesis queries saturate all slots on sections of one long file, and `_hdb_graph_nodes.extra` is neither selected nor returned on `GraphRagHit`.

---

## 2. G1 — Fence-Aware Markdown Splitter, Heading Stack & Optional Breadcrumbs

**File:** `src/graph_rag/ingest.rs` (`IngestDocsOptions`, `split_markdown_headings`)

### Exact Change

1. Extend `IngestDocsOptions` (using `#[derive(Default)]` fields or builder helpers so existing struct literals can adopt defaults cleanly, OR add a constructor + keep public fields with `Default` — note existing callers construct `IngestDocsOptions { source_table, id_col, text_col, title_col, chunk_by }`, so verify downstream semver impact before adding non-defaulted public fields vs. providing helper methods or bumping appropriately in `5.3.1`; wait: adding public fields to an existing struct without `#[non_exhaustive]` is a minor Rust struct-literal break unless paired with a `pub fn new(...)` migration note or separate `*OptionsV2` / `IngestDocsOptions` documented in `5.3.1` release notes! Calling this out explicitly keeps downstream crates clean).
   Proposed options:
   - `strip_frontmatter: bool` (default `false`; when `true`, extracts leading `--- ... ---` YAML key/values into document metadata and removes it before splitting).
   - `prepend_breadcrumbs: bool` (default `false`; when `true`, prepends `[<doc_title> > <H1> > <H2>]\n` to each `DocChunk.text`).
2. Fix `split_markdown_headings(body: &str)` unconditionally (safe bugfix for all callers):
   - Maintain `in_fence: Option<(char, usize)>` tracking `` ` `` and `~` opening fences of length `>= 3` (after `trim_start()`, valid up to 3 leading spaces per CommonMark).
   - Only match closing fences using the same fence character, length `>= open_len`, and nothing other than optional whitespace after the delimiter.
   - Ignore ATX `#` heading checks while `in_fence.is_some()`.
3. Maintain a heading stack `Vec<(u32, String)>` during chunking: pop any entry with `entry_level >= cur_level` before pushing `(cur_level, heading)`, yielding exact ancestor paths (`H1 > H2 > H3`) for breadcrumb prefixes without allocating extra DB tables.

---

## 3. G2 — Content-Hash Re-Ingest, `section_parent` Fix, Frontmatter `extra` & Bulk Multi-Row Writes

**File:** `src/graph_rag/ingest.rs` (`ingest_docs`, helpers)

### Exact Change

1. **Document content-hash & metadata root:**
   - Compute a per-document digest (reusing Nano's existing `sha256` helper) of `(body, chunk_by, opts_flags)` and store `{"sha256": "...", "frontmatter": {...}}` in `_hdb_graph_nodes.extra` on the first node (`doc:{id}` or `doc:{id}:meta` / `doc:{id}:section:0`).
   - On re-ingest: build `existing_doc_hashes: HashMap<String, String>` and `doc_node_ids: HashMap<String, Vec<i64>>` from one scan of `_hdb_graph_nodes WHERE source_ref LIKE 'doc:%'`.
     - If stored digest matches current digest → skip entire document in `O(1)`.
     - If digest differs (edited doc) → collect all prior `node_id`s for `doc:{id}` / `doc:{id}:*`, delete incident edges (`DELETE FROM _hdb_graph_edges WHERE from_node IN (...)` and `to_node IN (...)` in 250-id chunks) and stale nodes (`DELETE FROM _hdb_graph_nodes WHERE node_id IN (...)`), then re-insert cleanly.
2. **Fix `section_parent` resolution when sections pre-exist:**
   - Even if single-node incremental path is hit, always look up existing `section_ref -> node_id` so `section_parent` is populated for subsequent `DocChunk`s instead of remaining `None`.
3. **Lightweight YAML frontmatter extraction (pure Rust, zero new crates):**
   - Scan `---` at byte `0` through the next line containing only `---` (bounded at e.g. 8 KiB). Parse scalar keys (`id`, `page_id`, `title`, `updated_at`, `version`, `source_url`, `url`, `status`) and simple `tags:` lists into compact JSON stored in `_hdb_graph_nodes.extra` on every emitted `DocSection` / `DocChunk` of that document (or serialized onto a compact doc root metadata map).
4. **Bulk multi-row inserts:**
   - Stage nodes (`DocSection`, `DocChunk`) and `PART_OF` edges across batches matching `code_graph`'s `SET bulk_load_mode = true` + parameterized multi-row `INSERT ... VALUES` pattern instead of issuing 1 SQL `execute` per section/chunk (`11×` ingest speedup on docs observed during `v5` transitions).

---

## 4. G3 — `GraphRagOptions` Diversity, `extra` Return & Hybrid BM25/Vector Seeding

**File:** `src/graph_rag/search.rs` (`GraphRagOptions`, `GraphRagHit`, `graph_rag_search`)

### Exact Change

1. **Extend `GraphRagHit`:**
   - Include `pub extra: Option<String>` and `pub score: Option<f64>` (selected directly from `_hdb_graph_nodes.extra` in the initial `SELECT node_id, node_kind, title, text, source_ref, extra FROM _hdb_graph_nodes`). Zero extra round-trips for frontmatter/provenance consumers.
2. **Extend `GraphRagOptions`:**
   ```rust
   #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
   pub enum GraphRagScoring {
       /// Legacy case-insensitive substring seed match (preserved default for exact compatibility).
       #[default]
       Substring,
       /// Tokenized BM25 ranking over `_hdb_graph_nodes.{title, text}` via `crate::search::Bm25Index`.
       Bm25,
       /// Reciprocal Rank Fusion over BM25 + caller-supplied dense vector hits (`vector_seeds`).
       HybridRrf,
   }
   ```
   Add fields (all `Default`ed):
   - `pub scoring: GraphRagScoring` (default `Substring`)
   - `pub max_chunks_per_doc: Option<usize>` (default `None`; groups hits sharing the `doc:<path>` prefix in `source_ref` and caps per-doc hits in top-K selection so broad queries spread across distinct files/runbooks)
   - `pub vector_seeds: Vec<(i64, f32)>` (optional pre-computed dense scores `(node_id, distance_or_sim)` supplied by callers such as `FastEmbedder` + `PersistentVectorIndex`, fused cleanly via `crate::search::hybrid_search` with `FusionMethod::Rrf`)
3. **Preserve exact substring contract by default:** Existing callers using `GraphRagOptions { seed_text, ..Default::default() }` see zero behavioral change unless opting into `Bm25` / `HybridRrf` or `max_chunks_per_doc`.

---

## 5. Verification Plan (`cargo test --features graph-rag`)

1. **`split_markdown_headings_ignores_fenced_hash_comments`**: Markdown containing ```` ```bash\n# comment not heading\n``` ```` and `~~~yaml\n# also comment\n~~~` produces only real ATX sections (`PART_OF` count exact).
2. **`ingest_docs_updates_edited_doc_and_preserves_section_parent`**: Ingest doc v1 → edit body text + add chunk under existing heading → re-ingest → assert old chunk text replaced, no duplicate chunks, and `PART_OF` edge points to the right `DocSection`.
3. **`ingest_docs_strips_frontmatter_and_prepends_breadcrumbs`**: Verify leading YAML `--- ... ---` is excluded from `DocChunk.text`, stored in `extra`, and generic `## Ziel` chunks start with `[Runbook Title > ... > Ziel]`.
4. **`graph_rag_search_respects_max_chunks_per_doc_and_bm25`**: Two long 10-section docs sharing keywords → `max_chunks_per_doc = Some(2)` with `limit = 6` and `GraphRagScoring::Bm25` returns hits from both documents and populates `hit.extra` and `hit.score`.
