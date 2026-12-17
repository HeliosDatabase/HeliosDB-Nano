# HeliosDB-Nano v5.3.1 — CodeKB-MCP Upstream Requirements & Zero-Overhead Plan

> **Companion document:** [`../V5_3_1_PLPGSQL_ZERO_OVERHEAD_PLAN.md`](../V5_3_1_PLPGSQL_ZERO_OVERHEAD_PLAN.md)
> **Target branch:** `dev/5.3` (release `v5.3.1`)
> **Consumer crate:** `heliosdb-codekb-mcp` (`v0.4.0` roadmap)
> **Verdict:** **Non-blocking improvements + clean upstream consolidation.** Everything in [`Cargo.toml`](../../../Cargo.toml#L373-L406) required by CodeKB-MCP sits inside opt-in, feature-gated modules (`code-graph`, `graph-rag`, `code-embed`, `mcp-endpoint`) and imposes **`0.0%` runtime or binary tax on OLTP / SMFI / `pg35` / `pgbench` paths**.

---

## 1. Non-Negotiable `dev/5.3` Integration Rules

1. **Zero OLTP / SMFI / PG18 Regression:** All `v5.3.1` CodeKB changes live under `code-graph`, `graph-rag`, `code-embed`, or `mcp-endpoint`. None touch `try_direct_autocommit_*`, `fast_select_rows_*`, `nano-lgwr`, SMFI scans, or `Value` layout (`std::mem::size_of::<Value>() == 40`).
2. **Preserve Pure-Rust & Safety Constraints:** Retain `#![forbid(unsafe_code)]`, `rustls`-only TLS (`hf-hub-rustls-tls`, `ort-download-binaries-rustls-tls`), and zero C/OpenSSL dependencies (`deny.toml` compliance).
3. **Mandatory `v5.3.1` Gates After Implementation:**
   - `pg35_run.py` (`ROUNDS=2`), `pgwire_perf_gates.rs --tier release`, and `pgbench` remain within `v5.3.0` baselines.
   - CodeKB-specific feature-matrix checks pass:
     - `cargo check --no-default-features --features encryption,vector-search,ring-crypto,code-graph,graph-rag,mcp-endpoint` (without `ha-tier1`)
     - `cargo check --no-default-features --features code-embed,vector-persist`
     - `cargo test --features code-graph,graph-rag,mcp-endpoint,vector-persist`

---

## 2. Verified `dev/5.3` Baseline Audit (Already Resolved vs. Open)

Two of the four upstream items previously tracked against `heliosdb-nano 5.0.0` in `heliosdb-codekb-mcp/NANO_V5_UPGRADE_BENCHMARK_REPORT.md` are **already fixed on `dev/5.3`**:

| Prior `v5.0.0` Issue | `dev/5.3` / `v5.3.1` Status | Exact Evidence in HeliosDB-Nano | Remaining `v5.3.1` Action |
| :--- | :--- | :--- | :--- |
| Unconditional `ha_state()` in `simple_fast.rs` without `ha-tier1` guard | **Already fixed** | [`src/protocol/postgres/simple_fast.rs:28-38`](../../../src/protocol/postgres/simple_fast.rs#L28-L38) wraps `crate::replication::ha_state::ha_state().is_read_only()` in `#[cfg(feature = "ha-tier1")]` | Add CI `cargo check` regression test without `ha-tier1` ([`03`](./03_CODE_GRAPH_EMBEDDER_DDL_AND_GRAMMARS.md#3-c3--optional-tree-sitter-bash-grammar--regression-lock-in-tests)) |
| Non-cascading `TRUNCATE` in `code_index` under `force_reparse` | **Already fixed** | [`src/code_graph/storage.rs:431-442`](../../../src/code_graph/storage.rs#L431-L442) executes `format!("TRUNCATE {tbl} CASCADE")` | Add integration test verifying `force_reparse = true` on populated KBs ([`03`](./03_CODE_GRAPH_EMBEDDER_DDL_AND_GRAMMARS.md#3-c3--optional-tree-sitter-bash-grammar--regression-lock-in-tests)) |
| Transactional `DdlJournal` hides `body_vec` column during `code_index` | **Open (`P0`)** | [`src/code_graph/storage.rs:1098`](../../../src/code_graph/storage.rs#L1098), [`1357-1365`](../../../src/code_graph/storage.rs#L1357-L1365) | Move `ensure_body_vec_column` out of `db.begin()` transaction ([`03`](./03_CODE_GRAPH_EMBEDDER_DDL_AND_GRAMMARS.md#1-c1--autocommit-ensure_body_vec_column-outside-transactional-ddljournal)) |
| Missing `tokenizers/fancy-regex` when compiling `code-embed` | **Open (`P0`)** | [`Cargo.toml:265`](../../../Cargo.toml#L265), [`405`](../../../Cargo.toml#L405) | Add optional `tokenizers` `fancy-regex` dep to `code-embed` ([`03`](./03_CODE_GRAPH_EMBEDDER_DDL_AND_GRAMMARS.md#2-c2--fastembedder-presets-multilingual-e5-small-xdg-cache-dir--tokenizers)) |

---

## 3. Specification Index (`V5_3_1_CODEKB_UPSTREAM`)

| Doc | Scope & IDs | Target Nano Files | Priority | Est. Effort |
| :--- | :--- | :--- | :---: | :--- |
| [**`01_GRAPHRAG_INGEST_AND_SEARCH.md`**](./01_GRAPHRAG_INGEST_AND_SEARCH.md) | **G1** Fence-aware `split_markdown_headings` + ancestor breadcrumbs<br>**G2** Content-hash doc re-ingest, `section_parent` fix, frontmatter `extra` JSON & bulk multi-row writes<br>**G3** Per-doc diversity (`max_chunks_per_doc`), `extra` projection & BM25/Hybrid scoring in `graph_rag_search` | `src/graph_rag/ingest.rs`<br>`src/graph_rag/search.rs`<br>`src/graph_rag/schema.rs` | **`P0`** | ~2–3 days |
| [**`02_MCP_BRANCH_SCOPING_AND_CROSS_BRANCH_DIFF.md`**](./02_MCP_BRANCH_SCOPING_AND_CROSS_BRANCH_DIFF.md) | **B1** Optional `branch` scoping on all 10 `helios_lsp_*` tools & `helios_graphrag_search`<br>**B2** Native `AsOfRef::Branch(String)` for cross-branch `ast_diff`, `lsp_references_diff`, `lsp_body_diff` | `src/mcp/lsp_tools.rs`<br>`src/mcp/graphrag_tools.rs`<br>`src/code_graph/diff.rs` | **`P0/P1`** | ~1–2 days |
| [**`03_CODE_GRAPH_EMBEDDER_DDL_AND_GRAMMARS.md`**](./03_CODE_GRAPH_EMBEDDER_DDL_AND_GRAMMARS.md) | **C1** Autocommit `ensure_body_vec_column` before `db.begin()`<br>**C2** `EmbedModelPreset` (`MultilingualE5Small`, E5 query/passage prefixes, XDG cache dir) + `tokenizers/fancy-regex`<br>**C3** Optional `tree-sitter-bash` grammar (`Language::Bash`) & `v5.0.0` regression tests | `src/code_graph/storage.rs`<br>`src/code_graph/embed.rs`<br>`src/code_graph/parse.rs`<br>`src/code_graph/symbols.rs`<br>`Cargo.toml` | **`P0/P1`** | ~1–2 days |

---

## 4. Blocking vs. Non-Blocking Relationship with `heliosdb-codekb-mcp` `v0.4.0`

**Nothing in this specification blocks `heliosdb-codekb-mcp` progress today** against published `heliosdb-nano 5.2.1`, though coordinating cleanly avoids double work on the engine-coupled slice:

| Workstream | Can Ship Immediately in `codekb-mcp` on `Nano 5.2.1`? | Simplification Once `Nano 5.3.1` Releases |
| :--- | :--- | :--- |
| Walk hygiene (`.require_git(false)`, `.heliosignore`), `>64 KB` data-blob/lockfile guard | **Yes** (`codekb-mcp`-only) | None (stays in `codekb-mcp`) |
| `helios_ask` v2 router (exclude `.md` from `symbol_card`/`semantic_filter`, capitalized-word fix, byte budget) | **Yes** (`codekb-mcp`-only) | Passes `max_chunks_per_doc` & `scoring` natively to `graph_rag_search` (`01`) |
| Doc PQ-HNSW index (`0xC0DE_0002`), BM25 + RRF fusion, per-doc diversity & YAML `doc_meta` card enrichment | **Yes** (using Nano `5.2.1` `Bm25Index` + `PersistentVectorIndex` + `hybrid_search`) | Simplifies fallback paths via `GraphRagOptions::max_chunks_per_doc` + `extra` projection (`01`) |
| Virtual operational `Artifact` nodes (`REFERENCES_ARTIFACT`, `DOC_LINKS_TO`), unified PageRank `atlas`, `emit-agents-md`, `doctor --hygiene`, `doc_drift` | **Yes** (`codekb-mcp`-only) | Optional `.sh`/`.bash` symbol enrichment via `Language::Bash` (`03`) |
| `install.sh` prebuilt-first fetch & `manylinux_2_28` / `ORT_LIB_PATH` + `-static-libstdc++` CI release builds | **Yes** (`codekb-mcp`-only) | None |
| Worktree CoW branch scoping + cross-branch `ast_diff` (`P2.2`), `multilingual-e5-small` + XDG cache dir (`C2`), dropping `ha-tier1` / `tokenizers` / DDL workarounds | **Can be shimmed**, *or cleanly wait for `Nano 5.3.1`* | Eliminates `ha-tier1`, `tokenizers` workaround, `body_vec` pre-ALTER hack, custom `Embedder` wrapper, and plugin-side `with_request_branch_scope` dispatch shims |
