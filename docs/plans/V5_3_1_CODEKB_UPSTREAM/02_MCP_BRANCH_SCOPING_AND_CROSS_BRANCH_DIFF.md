# `02_MCP_BRANCH_SCOPING_AND_CROSS_BRANCH_DIFF.md` — Branch-Scoped LSP/GraphRAG MCP Tools & Cross-Branch `AsOfRef::Branch`

> **Parent index:** [`00_INDEX.md`](./00_INDEX.md)
> **Target files:** [`src/mcp/lsp_tools.rs`](../../../src/mcp/lsp_tools.rs), [`src/mcp/graphrag_tools.rs`](../../../src/mcp/graphrag_tools.rs), [`src/code_graph/diff.rs`](../../../src/code_graph/diff.rs)
> **Priority:** `P0 / P1` (enables zero-copy git worktree KBs in CodeKB-MCP `P2.2`)

---

## 1. Current Gap on `dev/5.3`

HeliosDB-Nano already supports CoW database branches (`CREATE BRANCH`, `db.with_request_branch_scope(branch, || ...)`), and [`src/mcp/tools.rs:535-650`](../../../src/mcp/tools.rs#L535-L650) exposes `"branch"` on `heliosdb_query`, `heliosdb_schema`, `heliosdb_list_tables`, `heliosdb_search`, and `heliosdb_time_travel_query`.

However, **none** of the 11 CodeGraph / GraphRAG extension MCP tools accept `"branch"`:
- [`src/mcp/lsp_tools.rs`](../../../src/mcp/lsp_tools.rs): `helios_lsp_definition`, `helios_lsp_references`, `helios_lsp_call_hierarchy`, `helios_lsp_hover`, `helios_lsp_document_symbols`, `helios_lsp_rename_preview`, `helios_lsp_rename_apply`, `helios_lsp_references_diff`, `helios_lsp_body_diff`, `helios_ast_diff`.
- [`src/mcp/graphrag_tools.rs`](../../../src/mcp/graphrag_tools.rs): `helios_graphrag_search`.

Furthermore, [`AsOfRef` in `src/code_graph/diff.rs:17-42`](../../../src/code_graph/diff.rs#L17-L42) only models `Now`, `Commit(String)`, and `Timestamp(String)`, so `ast_diff`, `lsp_references_diff`, and `lsp_body_diff` cannot compare symbols between `"main"` and a worktree delta branch (`"wt_feat"`).

---

## 2. B1 — Add Optional `branch` Parameter to All 11 LSP & GraphRAG MCP Tools

**Files:** `src/mcp/lsp_tools.rs`, `src/mcp/graphrag_tools.rs`

### Exact Change

1. Extract a tiny helper (shared via `super::` or duplicated identically in `lsp_tools.rs` / `graphrag_tools.rs` matching [`src/mcp/tools.rs:535-540`](../../../src/mcp/tools.rs#L535-L540)):
   ```rust
   fn with_optional_branch<F, R>(db: &EmbeddedDatabase, branch: Option<&str>, f: F) -> crate::Result<R>
   where
       F: FnOnce(&EmbeddedDatabase) -> crate::Result<R>,
   {
       match branch.map(str::trim).filter(|b| !b.is_empty() && *b != "main") {
           Some(b) => db.with_request_branch_scope(b, || f(db)),
           None => f(db),
       }
   }
   ```
   *(Zero overhead when `branch` is omitted or `"main"` — bypasses request branch binding completely.)*
2. Add `#[serde(default)] branch: Option<String>` to every request args struct in:
   - `src/mcp/lsp_tools.rs`: `DefArgs`, `RefsArgs`, `CallHierarchyArgs`, `HoverArgs`, `DocSymbolsArgs`, `RenamePreviewArgs`, `RenameApplyArgs`, `RefDiffArgs`, `BodyDiffArgs`, `AstDiffArgs` (where `RefDiffArgs`, `BodyDiffArgs`, and `AstDiffArgs` apply `branch` when `at_a`/`at_b` use `Now`/`Commit`/`Timestamp`, and see B2 below for per-side `Branch` selection).
   - `src/mcp/graphrag_tools.rs`: `SearchArgs`.
3. Add `"branch": { "type": "string", "default": "main", "description": "Database branch to query (defaults to active/main)." }` to each tool's JSON schema function.
4. Execute `code_graph::*` and `graph_rag::graph_rag_search` calls inside `with_optional_branch(db, input.branch.as_deref(), |db| ...)`.

> [!NOTE]
> `with_request_branch_scope` uses thread-local state and must never span an `.await` boundary (`src/lib.rs`). All handlers in `lsp_tools.rs` and `graphrag_tools.rs` are synchronous functions executed inside `spawn_blocking` or synchronous stdio dispatch, so wrapping them cleanly satisfies that invariant.

---

## 3. B2 — Cross-Branch `AsOfRef::Branch(String)` in `code_graph::diff` & MCP Schemas

**Files:** `src/code_graph/diff.rs`, `src/mcp/lsp_tools.rs`

### Exact Change

1. Extend [`AsOfRef` (`src/code_graph/diff.rs:17-42`)](../../../src/code_graph/diff.rs#L17-L42):
   ```rust
   #[derive(Debug, Clone, PartialEq, Eq)]
   pub enum AsOfRef {
       Now,
       Commit(String),
       Timestamp(String),
       Branch(String),
   }

   impl AsOfRef {
       pub fn branch(name: impl Into<String>) -> Self {
           Self::Branch(name.into())
       }
   }
   ```
   - `to_sql_clause(&self)` returns `String::new()` for `AsOfRef::Branch(_)` (branch selection happens at the session scope level rather than SQL `AS OF`).
2. Add a small execution helper inside `src/code_graph/diff.rs` wrapping `fetch_refs`, `fetch_signature`, and `fetch_symbols_for_path`:
   ```rust
   fn run_at_ref<R>(
       db: &EmbeddedDatabase,
       at: &AsOfRef,
       f: impl FnOnce() -> Result<R>,
   ) -> Result<R> {
       match at {
           AsOfRef::Branch(branch) => db.with_request_branch_scope(branch, f),
           _ => f(),
       }
   }
   ```
   - For `AsOfRef::Commit(_)` / `Timestamp(_)` / `Now`, `run_at_ref` adds zero branch-scope overhead (and if a caller already wrapped `ast_diff` in a session branch, `Now` continues reading that active branch unless a side explicitly specifies `AsOfRef::Branch(...)`).
3. Update `parse_as_of` and `as_of_schema_fragment` in [`src/mcp/lsp_tools.rs:548-573`](../../../src/mcp/lsp_tools.rs#L548-L573):
   - Accept `{ "branch": "<name>" }` alongside `now`, `commit`, and `timestamp`.
   - Include `{ "type": "object", "properties": { "branch": { "type": "string" } }, "required": ["branch"] }` in `as_of_schema_fragment`'s `oneOf` list.
   - *(Note: verify whether `codekb-mcp/tests/fixtures/tools_list_annotations.json` snapshots `helios_ast_diff` schemas so `codekb-mcp` updates its snapshot alongside bumping to Nano `5.3.1`.)*

---

## 4. Verification Plan (`cargo test --features code-graph,graph-rag,mcp-endpoint`)

1. **`mcp_lsp_and_graphrag_respect_branch_isolation`**:
   - Create `src` + `docs` on `main` (`fn alpha()`), run `code_index` + `graph_rag_ingest_docs`.
   - `db.create_branch("wt_a")`; inside `with_request_branch_scope("wt_a", ...)`, update `src` to `fn alpha_v2()` and add `fn beta()`, run `code_index`.
   - Call MCP `helios_lsp_definition` with `"branch": "main"` (sees `alpha`, not `beta`) vs `"branch": "wt_a"` (sees `beta`).
2. **`ast_diff_cross_branch_compares_main_and_worktree_branch`**:
   - Call `code_graph::ast_diff(&db, "src/lib.rs", &AsOfRef::branch("main"), &AsOfRef::branch("wt_a"))` and MCP `helios_ast_diff` with `at_a: {"branch": "main"}, at_b: {"branch": "wt_a"}`.
   - Assert `Added(beta)` / `Removed(alpha)` / `Moved(...)` rows match cleanly without mutating `main`.
