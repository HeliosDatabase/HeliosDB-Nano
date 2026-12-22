//! Unified MCP tool catalogue for HeliosDB-Nano.
//!
//! Combines two families of tools under a single dispatcher:
//!
//! * **DB-backed** (`heliosdb_query`, `heliosdb_schema`, `heliosdb_list_tables`,
//!   `heliosdb_create_table`, `heliosdb_insert`, `heliosdb_branch_create`,
//!   `heliosdb_branch_list`, `heliosdb_branch_merge`, `heliosdb_branch_drop`, `heliosdb_branch_diff`,
//!   `heliosdb_search`, `heliosdb_time_travel`) — require an `EmbeddedDatabase`
//!   reference. A tool that names a branch runs on it through a CALL-scoped
//!   binding (sprinter 6bc4a4040eb7), never by switching the database.
//! * **In-process** (`heliosdb_bm25_index`, `heliosdb_hybrid_search`,
//!   `heliosdb_graph_add_edge`, `heliosdb_graph_traverse`, `heliosdb_graph_path`,
//!   `heliosdb_embed_and_store`) — use process-static BM25 / graph state
//!   so they work from transports that don't thread a DB through.
//!
//! The dispatcher takes `Option<&EmbeddedDatabase>` so the same entry
//! point is reusable from the stdio server (has DB) and from HTTP
//! handlers that may choose to expose only the in-process subset.

use std::sync::Arc;

use dashmap::DashMap;
use once_cell::sync::Lazy;
use serde::Deserialize;
use serde_json::{json, Value as JsonValue};

use crate::graph::{
    sql as graph_sql,
    storage::{Edge, GraphStore},
};
use crate::search::{hybrid::bm25_hits, hybrid_search, Bm25Index, FusionMethod, ScoredHit};
use crate::{EmbeddedDatabase, Tuple, Value};

use super::governed;
use super::protocol::Tool;

/// Process-wide BM25 indexes keyed by user-supplied name.
pub static BM25_INDEXES: Lazy<DashMap<String, Arc<Bm25Index>>> = Lazy::new(DashMap::new);

/// Process-wide graph store used by `graph_traverse` / `graph_path`.
pub static GRAPH_STORE: Lazy<Arc<GraphStore>> = Lazy::new(|| Arc::new(GraphStore::new()));

/// MCP-style tool descriptor: name, human description, JSON-schema input.
#[derive(Debug, Clone)]
pub struct ToolDescriptor {
    pub name: &'static str,
    pub description: &'static str,
    pub input_schema: JsonValue,
}

impl ToolDescriptor {
    pub fn to_tool(&self) -> Tool {
        Tool {
            name: self.name.to_string(),
            description: self.description.to_string(),
            input_schema: self.input_schema.clone(),
        }
    }
}

/// Result of a tool invocation.
#[derive(Debug, Clone)]
pub struct ToolOutcome {
    pub is_error: bool,
    pub payload: JsonValue,
}

impl ToolOutcome {
    pub fn ok(v: JsonValue) -> Self {
        Self {
            is_error: false,
            payload: v,
        }
    }
    pub fn err<E: ToString>(e: E) -> Self {
        Self {
            is_error: true,
            payload: json!({ "error": e.to_string() }),
        }
    }
}

/// Full catalogue of tools — DB-backed and in-process alike. The stdio
/// server advertises all of them; an HTTP handler without a DB can still
/// list them but will error out on DB-backed `tools/call` requests.
///
/// Inventory-registered tools (declared via `mcp_tool!` from any module
/// gated on `mcp-endpoint`) are merged in here, so adding a new tool
/// from outside `tools.rs` doesn't require editing this file.
#[must_use]
pub fn list_tools() -> Vec<ToolDescriptor> {
    let mut out = db_tools();
    out.extend(in_process_tools());
    for entry in super::auto_register::registered() {
        out.push(ToolDescriptor {
            name: entry.name,
            description: entry.description,
            input_schema: (entry.schema)(),
        });
    }
    out
}

fn db_tools() -> Vec<ToolDescriptor> {
    vec![
        ToolDescriptor {
            name: "heliosdb_query",
            description: "Execute a SQL query against the database. Returns rows as JSON arrays.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "sql": { "type": "string" },
                    "params": { "type": "array", "items": {}, "default": [] },
                    "branch": { "type": "string", "default": "main" }
                },
                "required": ["sql"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_schema",
            description: "Return the column list of a given table from the catalog.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "table":  { "type": "string" },
                    "branch": { "type": "string", "default": "main" }
                },
                "required": ["table"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_list_tables",
            description: "List all user tables (filters out helios_* / mv_* internals).",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "branch": { "type": "string", "default": "main" }
                }
            }),
        },
        ToolDescriptor {
            name: "heliosdb_create_table",
            description: "Create a new table with the given columns.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string" },
                    "columns": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "name":        { "type": "string" },
                                "type":        { "type": "string" },
                                "nullable":    { "type": "boolean", "default": true },
                                "primary_key": { "type": "boolean", "default": false }
                            },
                            "required": ["name", "type"]
                        }
                    },
                    "branch": { "type": "string", "default": "main" }
                },
                "required": ["name", "columns"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_insert",
            description: "Insert one or more rows into a table.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "table":  { "type": "string" },
                    "rows":   { "type": "array", "items": { "type": "object" } },
                    "branch": { "type": "string", "default": "main" }
                },
                "required": ["table", "rows"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_branch_create",
            description: "Create a new branch (copy-on-write) starting from an existing one.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "name":        { "type": "string" },
                    "from_branch": { "type": "string", "default": "main" }
                },
                "required": ["name"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_branch_list",
            description: "List every branch known to the database.",
            input_schema: json!({ "type": "object", "properties": {} }),
        },
        ToolDescriptor {
            name: "heliosdb_branch_merge",
            description: "Merge a source branch into a target branch. Rows both sides changed since the fork \
                          are conflicts: refused by default (strategy 'fail'), or resolved with 'source_wins' / \
                          'target_wins'. dry_run returns what the merge would do and writes nothing.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "source":   { "type": "string" },
                    "target":   { "type": "string", "default": "main" },
                    "strategy": { "type": "string", "enum": ["fail", "source_wins", "target_wins"] },
                    "dry_run":  { "type": "boolean", "default": false }
                },
                "required": ["source"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_branch_diff",
            description: "What a branch changed against a target (default main): per-table counts and one \
                          entry per changed row with the row at the fork point, the branch's and the target's, \
                          and whether it conflicts. Read-only.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "source": { "type": "string" },
                    "target": { "type": "string", "default": "main" },
                    "table":  { "type": "string" }
                },
                "required": ["source"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_branch_drop",
            description: "Drop a branch (its rows, tombstones and history stop being visible; the name can be \
                          reused). Refuses `main`.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string" }
                },
                "required": ["name"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_search",
            description: "Vector-similarity search over a table with an embedding column.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "table":         { "type": "string" },
                    "vector":        { "type": "array", "items": { "type": "number" } },
                    "vector_column": { "type": "string", "default": "embedding" },
                    "top_k":         { "type": "integer", "default": 10 },
                    "branch":        { "type": "string", "default": "main" }
                },
                "required": ["table", "vector"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_time_travel",
            description: "Run a read-only query against a historical snapshot via AS OF TIMESTAMP.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "sql":       { "type": "string" },
                    "params":    { "type": "array", "items": {}, "default": [] },
                    "timestamp": { "type": "string", "description": "ISO-8601 timestamp" },
                    "branch":    { "type": "string", "default": "main" }
                },
                "required": ["sql", "timestamp"]
            }),
        },
        ToolDescriptor {
            name: "session_open",
            description: "Open an isolated, expiring `_mcp_*` database branch for the current MCP session.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "from_branch":     { "type": "string", "default": "main" },
                    "label":           { "type": "string" },
                    "expires_in_secs": { "type": "integer", "default": 3600 },
                    "expires_in_ms":   { "type": "integer" }
                }
            }),
        },
        ToolDescriptor {
            name: "session_diff",
            description: "Inspect row and table changes made inside the session's governed branch.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "table": { "type": "string" }
                }
            }),
        },
        ToolDescriptor {
            name: "session_merge",
            description: "Merge the session's governed branch into its parent after verifying role privileges and zero conflicts.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "dry_run": { "type": "boolean", "default": false }
                }
            }),
        },
        ToolDescriptor {
            name: "session_close",
            description: "Close and optionally drop the session's governed branch.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "drop": { "type": "boolean", "default": true }
                }
            }),
        },
        #[cfg(feature = "oads")]
        ToolDescriptor {
            name: "spectx/begin_proposal",
            description: "Begin a SpecTX speculative proposal backed by an isolated branch.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string" },
                    "parent": { "type": "string", "default": "main" },
                    "ttl_secs": { "type": "integer", "default": 3600 },
                    "author": { "type": "string" },
                    "reason": { "type": "string" },
                    "storage_mode": { "type": "string", "default": "ephemeral" },
                    "guards": { "type": "array", "items": { "type": "string" } }
                }
            }),
        },
        #[cfg(feature = "oads")]
        ToolDescriptor {
            name: "spectx/exec_in_proposal",
            description: "Execute SQL (read or write) inside an open SpecTX proposal branch.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "proposal": { "type": "string" },
                    "sql": { "type": "string" }
                },
                "required": ["proposal", "sql"]
            }),
        },
        #[cfg(feature = "oads")]
        ToolDescriptor {
            name: "spectx/diff_proposal",
            description: "Return schema changes, row patches, and 3-way conflicts for a SpecTX proposal.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "proposal": { "type": "string" }
                },
                "required": ["proposal"]
            }),
        },
        #[cfg(feature = "oads")]
        ToolDescriptor {
            name: "spectx/prove_proposal",
            description: "Evaluate guards, compute PK Merkle root, and sign the .dpr.json manifest.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "proposal": { "type": "string" },
                    "sign_mode": { "type": "string", "default": "ed25519" }
                },
                "required": ["proposal"]
            }),
        },
        #[cfg(feature = "oads")]
        ToolDescriptor {
            name: "spectx/race_proposals",
            description: "Score candidate SpecTX proposals in parallel, optionally promoting the winner.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "proposals": { "type": "array", "items": { "type": "string" } },
                    "score_expr": { "type": "string" },
                    "descending": { "type": "boolean", "default": true },
                    "timeout_ms": { "type": "integer", "default": 30000 },
                    "discard_losers": { "type": "boolean", "default": false },
                    "promote_winner": { "type": "boolean", "default": false }
                },
                "required": ["proposals", "score_expr"]
            }),
        },
        #[cfg(feature = "oads")]
        ToolDescriptor {
            name: "spectx/promote_proposal",
            description: "Atomically rebase and promote a SpecTX proposal onto its parent branch.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "proposal": { "type": "string" },
                    "require_proof": { "type": "boolean", "default": false },
                    "expected_sha256": { "type": "string" },
                    "with_rebase": { "type": "boolean", "default": true },
                    "approval_token": { "type": "string" }
                },
                "required": ["proposal"]
            }),
        },
        #[cfg(feature = "oads")]
        ToolDescriptor {
            name: "spectx/revert_proposal",
            description: "Abort an open proposal or atomically revert a promoted proposal.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "proposal": { "type": "string" },
                    "approval_token": { "type": "string" }
                },
                "required": ["proposal"]
            }),
        },
        #[cfg(feature = "oads")]
        ToolDescriptor {
            name: "trusttags/check",
            description: "Check whether a session TrustBitmask may access a table under active TrustTags policies.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "session_mask": { "type": "integer" },
                    "table": { "type": "string" }
                },
                "required": ["session_mask", "table"]
            }),
        },
        #[cfg(feature = "oads")]
        ToolDescriptor {
            name: "ctxql/compile",
            description: "Compile a deterministic, KV-prefix-stable, token-budgeted context packet with citations.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string" },
                    "budget_tokens": { "type": "integer" },
                    "kv_prefix_stable": { "type": "boolean", "default": true }
                },
                "required": ["query", "budget_tokens"]
            }),
        },
    ]
}

fn in_process_tools() -> Vec<ToolDescriptor> {
    vec![
        ToolDescriptor {
            name: "heliosdb_bm25_index",
            description: "Create or replace an in-memory BM25 index from a list of (doc_id, text) documents.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string" },
                    "documents": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "doc_id": { "type": "integer" },
                                "text":   { "type": "string"  }
                            },
                            "required": ["doc_id", "text"]
                        }
                    }
                },
                "required": ["name", "documents"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_hybrid_search",
            description: "Hybrid BM25 + vector search with RRF / MMR / weighted-linear fusion.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "index_name":  { "type": "string" },
                    "query_text":  { "type": "string" },
                    "vector_hits": { "type": "array", "default": [] },
                    "fusion":      { "type": "string", "enum": ["rrf", "mmr", "linear"], "default": "rrf" },
                    "lambda":      { "type": "number",  "default": 0.5 },
                    "limit":       { "type": "integer", "default": 10 }
                },
                "required": ["index_name", "query_text"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_graph_add_edge",
            description: "Add a directed edge to the in-process graph store.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "from":   { "type": "string" },
                    "to":     { "type": "string" },
                    "label":  { "type": "string", "default": "edge" },
                    "weight": { "type": "number", "default": 1.0 }
                },
                "required": ["from", "to"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_graph_traverse",
            description: "BFS traversal from a starting node, with optional label filter and depth bound.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "start":      { "type": "string" },
                    "edge_label": { "type": "string" },
                    "direction":  { "type": "string", "default": "out" },
                    "depth":      { "type": "integer", "default": 3 }
                },
                "required": ["start"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_graph_path",
            description: "Shortest-path query using BFS, Dijkstra, or bidirectional BFS.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "from":       { "type": "string" },
                    "to":         { "type": "string" },
                    "algorithm":  { "type": "string", "default": "bfs" },
                    "direction":  { "type": "string", "default": "out" },
                    "edge_label": { "type": "string" }
                },
                "required": ["from", "to"]
            }),
        },
        ToolDescriptor {
            name: "heliosdb_embed_and_store",
            description: "Stash a (doc_id, text) tuple into a BM25 index (auto-created on first call).",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "index_name": { "type": "string" },
                    "doc_id":     { "type": "integer" },
                    "text":       { "type": "string" }
                },
                "required": ["index_name", "doc_id", "text"]
            }),
        },
    ]
}

/// Unified dispatch. In-process tools ignore `db`; DB-backed tools error
/// with a clear message when `db` is `None`.
///
/// Wrapped in a server-side LRU cache for read-only tools (see
/// `super::result_cache`) — repeated identical calls inside an
/// agentic-coding session return the cached `ToolOutcome` without
/// re-running the handler. A DB-backed entry is valid only while the engine's
/// result-cache epoch is unchanged (any write to that database drops it); the
/// cache also invalidates on mutating in-process tool calls
/// (`super::result_cache::writes`) and on TTL expiry.
///
/// The cache is keyed by the DATABASE as well as by the tool and its
/// arguments. `db` is a parameter, not a process-wide fact: a process can
/// hold several `EmbeddedDatabase` handles, and a cache that ignored which
/// one was asked answered `heliosdb_list_tables` for database B with
/// database A's tables.
pub fn call_tool(db: Option<&EmbeddedDatabase>, name: &str, args: JsonValue) -> ToolOutcome {
    use super::result_cache;

    // Which database is being asked. `None` = an in-process tool with no
    // database at all, which gets its own scope.
    let database = db.map(|d| d.storage.instance_id());

    // The engine's write signal, read BEFORE the lookup and the handler. A hit
    // needs the same epoch now; a publish needs it unchanged after the handler.
    let epoch_before = db.map(|d| d.result_cache_epoch());

    // Cache-hit short-circuit. Read-only tools only.
    if let Some(cached) = result_cache::try_get_with_db(db, database, epoch_before, name, &args) {
        return cached;
    }

    let outcome = call_tool_inner(db, name, args.clone());

    // Populate cache (no-op for non-read-only tools, error outcomes, or when
    // the database was written while the handler ran).
    let epoch_now = db.map(|d| d.result_cache_epoch());
    result_cache::insert_with_db(db, database, epoch_before, epoch_now, name, &args, &outcome);

    // Bump generation on writes — invalidates everything cached so far.
    if !outcome.is_error && result_cache::writes(name) {
        result_cache::invalidate_for_writes();
    }

    outcome
}

fn call_tool_inner(db: Option<&EmbeddedDatabase>, name: &str, args: JsonValue) -> ToolOutcome {
    match name {
        "heliosdb_query" => require_db(db, "heliosdb_query", |d| do_query(d, args)),
        "heliosdb_schema" => require_db(db, "heliosdb_schema", |d| do_schema(d, args)),
        "heliosdb_list_tables" => require_db(db, "heliosdb_list_tables", |d| do_list_tables(d, args)),
        "heliosdb_create_table" => require_db(db, "heliosdb_create_table", |d| do_create_table(d, args)),
        "heliosdb_insert" => require_db(db, "heliosdb_insert", |d| do_insert(d, args)),
        "heliosdb_branch_create" => require_db(db, "heliosdb_branch_create", |d| do_branch_create(d, args)),
        "heliosdb_branch_list" => require_db(db, "heliosdb_branch_list", |d| do_branch_list(d)),
        "heliosdb_branch_merge" => require_db(db, "heliosdb_branch_merge", |d| do_branch_merge(d, args)),
        "heliosdb_branch_drop" => require_db(db, "heliosdb_branch_drop", |d| do_branch_drop(d, args)),
        "heliosdb_branch_diff" => require_db(db, "heliosdb_branch_diff", |d| do_branch_diff(d, args)),
        "heliosdb_search" => require_db(db, "heliosdb_search", |d| do_search(d, args)),
        "heliosdb_time_travel" => require_db(db, "heliosdb_time_travel", |d| do_time_travel(d, args)),
        "session_open" => require_db(db, "session_open", |d| do_session_open(d, args)),
        "session_diff" => require_db(db, "session_diff", |d| do_session_diff(d, args)),
        "session_merge" => require_db(db, "session_merge", |d| do_session_merge(d, args)),
        "session_close" => require_db(db, "session_close", |d| do_session_close(d, args)),
        #[cfg(feature = "oads")]
        "spectx/begin_proposal" => require_db(db, "spectx/begin_proposal", |d| do_spectx_begin(d, args)),
        #[cfg(feature = "oads")]
        "spectx/exec_in_proposal" => require_db(db, "spectx/exec_in_proposal", |d| do_spectx_exec(d, args)),
        #[cfg(feature = "oads")]
        "spectx/diff_proposal" => require_db(db, "spectx/diff_proposal", |d| do_spectx_diff(d, args)),
        #[cfg(feature = "oads")]
        "spectx/prove_proposal" => require_db(db, "spectx/prove_proposal", |d| do_spectx_prove(d, args)),
        #[cfg(feature = "oads")]
        "spectx/race_proposals" => require_db(db, "spectx/race_proposals", |d| do_spectx_race(d, args)),
        #[cfg(feature = "oads")]
        "spectx/promote_proposal" => require_db(db, "spectx/promote_proposal", |d| do_spectx_promote(d, args)),
        #[cfg(feature = "oads")]
        "spectx/revert_proposal" => require_db(db, "spectx/revert_proposal", |d| do_spectx_revert(d, args)),
        #[cfg(feature = "oads")]
        "trusttags/check" => require_db(db, "trusttags/check", |d| {
            let session_mask = args.get("session_mask").and_then(|v| v.as_u64()).unwrap_or(0) as u16;
            let Some(table) = args.get("table").and_then(|v| v.as_str()) else {
                return ToolOutcome::err("missing 'table'");
            };
            match d
                .oads_runtime
                .trusttags
                .check_access(&crate::oads::trusttags::CheckTaintRequest {
                    session_mask,
                    table: table.to_string(),
                }) {
                Ok(v) => ToolOutcome::ok(v),
                Err(e) => ToolOutcome::err(e),
            }
        }),
        #[cfg(feature = "oads")]
        "ctxql/compile" => require_db(db, "ctxql/compile", |d| {
            let req: crate::oads::ctxql::ContextCompileRequest = match serde_json::from_value(args) {
                Ok(r) => r,
                Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
            };
            match crate::oads::ctxql::compile_context(d, &req) {
                Ok(c) => ToolOutcome::ok(serde_json::to_value(c).unwrap_or_else(|_| json!({}))),
                Err(e) => ToolOutcome::err(e),
            }
        }),

        "heliosdb_bm25_index" => match db {
            Some(d) => super::durable_tools::bm25_index(d, args),
            None => do_bm25_index(args),
        },
        "heliosdb_hybrid_search" => match db {
            Some(d) => super::durable_tools::hybrid_search_durable(d, args),
            None => do_hybrid_search(args),
        },
        "heliosdb_graph_add_edge" => match db {
            Some(d) => super::durable_tools::graph_add_edge(d, args),
            None => do_graph_add_edge(args),
        },
        "heliosdb_graph_traverse" => match db {
            Some(d) => super::durable_tools::graph_traverse_durable(d, args),
            None => do_graph_traverse(args),
        },
        "heliosdb_graph_path" => match db {
            Some(d) => super::durable_tools::graph_path_durable(d, args),
            None => do_graph_path(args),
        },
        "heliosdb_embed_and_store" => match db {
            Some(d) => super::durable_tools::embed_and_store(d, args),
            None => do_embed_and_store(args),
        },

        other => {
            #[cfg(feature = "oads")]
            if let Some(d) = db {
                if d.oads_runtime.toolddl.get(other).is_some() {
                    let req: crate::oads::wave2::InvokeToolRequest =
                        serde_json::from_value(args).unwrap_or_default();
                    return match d.oads_runtime.toolddl.invoke(d, other, req) {
                        Ok(v) => ToolOutcome::ok(v),
                        Err(e) => ToolOutcome::err(e),
                    };
                }
            }
            super::auto_register::try_call(db, other, args)
                .unwrap_or_else(|| ToolOutcome::err(format!("unknown tool '{other}'")))
        }
    }
}

fn require_db<F>(db: Option<&EmbeddedDatabase>, tool: &str, f: F) -> ToolOutcome
where
    F: FnOnce(&EmbeddedDatabase) -> ToolOutcome,
{
    match db {
        Some(d) => f(d),
        None => ToolOutcome::err(format!(
            "tool '{tool}' requires a database connection; this transport is in-process-only"
        )),
    }
}

// ---- Branch scoping helper --------------------------------------------

/// Run `f` on `branch` through a CALL-scoped binding — sprinter 6bc4a4040eb7
/// (phase B1).
///
/// This used to switch the database's ONE engine-wide branch, run `f`, and
/// switch back: while the call ran, every other caller of the database — other
/// MCP calls, embedded callers, REST requests — ran on `branch`, and two
/// concurrent calls on different branches restored each other's switch. Now
/// `f` runs with a backend private to this call
/// (`EmbeddedDatabase::with_request_branch_scope`): nothing else sees the
/// binding, and a `USE BRANCH` inside the call's SQL moves nobody. `branch`
/// must be an active branch (or `main`); otherwise the call fails with the
/// 3D000 refusal rather than running on main.
fn with_branch<F, R>(db: &EmbeddedDatabase, branch: &str, f: F) -> crate::Result<R>
where
    F: FnOnce(&EmbeddedDatabase) -> crate::Result<R>,
{
    db.with_request_branch_scope(branch, || f(db))
}

// ---- DB tool input structs --------------------------------------------

#[derive(Debug, Deserialize)]
struct QueryInput {
    sql: String,
    #[serde(default)]
    params: Vec<JsonValue>,
    #[serde(default)]
    branch: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SchemaInput {
    table: String,
    #[serde(default)]
    branch: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ListTablesInput {
    #[serde(default)]
    branch: Option<String>,
}

#[derive(Debug, Deserialize)]
struct CreateTableInput {
    name: String,
    columns: Vec<ColumnDef>,
    #[serde(default)]
    branch: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ColumnDef {
    name: String,
    #[serde(rename = "type")]
    col_type: String,
    #[serde(default = "default_true")]
    nullable: bool,
    #[serde(default)]
    primary_key: bool,
}

#[derive(Debug, Deserialize)]
struct InsertInput {
    table: String,
    rows: Vec<serde_json::Map<String, JsonValue>>,
    #[serde(default)]
    branch: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BranchCreateInput {
    name: String,
    #[serde(default = "default_branch")]
    from_branch: String,
}

#[derive(Debug, Deserialize)]
struct BranchMergeInput {
    source: String,
    #[serde(default = "default_branch")]
    target: String,
    #[serde(default)]
    strategy: Option<String>,
    #[serde(default)]
    dry_run: bool,
}

#[derive(Debug, Deserialize)]
struct BranchDiffInput {
    source: String,
    #[serde(default = "default_branch")]
    target: String,
    #[serde(default)]
    table: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BranchDropInput {
    name: String,
}

#[derive(Debug, Deserialize)]
struct SearchInput {
    table: String,
    vector: Vec<f32>,
    #[serde(default = "default_vector_column")]
    vector_column: String,
    #[serde(default)]
    metric: Option<String>,
    #[serde(default = "default_top_k")]
    top_k: usize,
    #[serde(default)]
    branch: Option<String>,
}

#[derive(Debug, Deserialize)]
struct TimeTravelInput {
    sql: String,
    #[serde(default)]
    params: Vec<JsonValue>,
    timestamp: String,
    #[serde(default)]
    branch: Option<String>,
}

fn default_branch() -> String {
    "main".to_string()
}
fn default_vector_column() -> String {
    "embedding".to_string()
}
fn default_top_k() -> usize {
    10
}
fn default_true() -> bool {
    true
}

// ---- DB-backed handlers ------------------------------------------------

fn kept_len(p: &JsonValue) -> usize {
    p.get("rows").and_then(JsonValue::as_array).map_or(0, Vec::len)
}

fn do_query(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: QueryInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    if let Err(e) = super::principal::current_policy().check(&input.sql) {
        return governed::refusal(&e);
    }
    let effective_branch = match super::principal::resolve_branch(db, input.branch.as_deref()) {
        Ok(b) => b,
        Err(e) => return governed::engine_error("query failed", &e),
    };
    let params: Vec<Value> = input.params.iter().map(json_to_value).collect();
    let rows = match super::principal::query_params_in_context(db, Some(&effective_branch), &input.sql, &params) {
        Ok(r) => r,
        Err(e) => return governed::engine_error("query failed", &e),
    };
    let (kept, truncated) = governed::cap_rows(
        rows.iter().map(tuple_to_json).collect(),
        super::principal::current_caps(),
    );
    let mut payload = json!({
        "branch": effective_branch,
        "row_count": rows.len(),
        "rows": kept,
    });
    let kept = kept_len(&payload);
    governed::mark_truncated(&mut payload, truncated, kept);
    ToolOutcome::ok(payload)
}

fn do_schema(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: SchemaInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let qtable = match governed::quote_ident(&input.table) {
        Ok(t) => t,
        Err(e) => return governed::refusal(&e),
    };
    let effective_branch = match super::principal::resolve_branch(db, input.branch.as_deref()) {
        Ok(b) => b,
        Err(e) => return governed::engine_error("schema lookup failed", &e),
    };
    if super::principal::role_bound() {
        let probe = format!("SELECT * FROM {qtable} LIMIT 0");
        if let Err(e) = super::principal::query_params_in_context(db, Some(&effective_branch), &probe, &[]) {
            return governed::engine_error("schema lookup failed", &e);
        }
    }
    let lookup = |d: &EmbeddedDatabase| d.storage.catalog().get_table_schema(&input.table);
    let schema = match with_branch(db, &effective_branch, lookup) {
        Ok(s) => s,
        Err(e) => return governed::engine_error("schema lookup failed", &e),
    };
    let cols: Vec<JsonValue> = schema
        .columns
        .iter()
        .map(|c| {
            json!({
                "name": c.name,
                "data_type": format!("{:?}", c.data_type),
                "nullable": c.nullable,
                "primary_key": c.primary_key,
            })
        })
        .collect();
    ToolOutcome::ok(json!({
        "table": input.table,
        "branch": effective_branch,
        "columns": cols,
    }))
}

fn do_list_tables(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: ListTablesInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let effective_branch = match super::principal::resolve_branch(db, input.branch.as_deref()) {
        Ok(b) => b,
        Err(e) => return governed::engine_error("list tables failed", &e),
    };
    let run = |d: &EmbeddedDatabase| d.storage.catalog().list_tables();
    let names = match with_branch(db, &effective_branch, run) {
        Ok(r) => r,
        Err(e) => return governed::engine_error("list tables failed", &e),
    };
    let mut user_tables: Vec<String> = names
        .into_iter()
        .filter(|n| !crate::storage::internal_relations::is_hidden_storage_table(n) && !n.starts_with("_helios_mcp_"))
        .collect();
    if super::principal::role_bound() {
        user_tables.retain(|t| visible_to_role(db, &effective_branch, t));
    }
    ToolOutcome::ok(json!({ "branch": effective_branch, "tables": user_tables }))
}

/// True when the running role holds any table privilege on `table`. Asked
/// through SQL in the session, so the answer is the gate's; any failure hides the table.
fn visible_to_role(db: &EmbeddedDatabase, branch: &str, table: &str) -> bool {
    let Ok(quoted) = governed::quote_ident(table) else {
        return false;
    };
    let params = vec![Value::String(quoted)];
    let sql = "SELECT has_table_privilege($1, 'SELECT,INSERT,UPDATE,DELETE') \
               OR has_any_column_privilege($1, 'SELECT,INSERT,UPDATE')";
    match super::principal::query_params_in_context(db, Some(branch), sql, &params) {
        Ok(rows) => rows
            .first()
            .and_then(|t| t.values.first())
            .is_some_and(|v| matches!(v, Value::Boolean(true))),
        Err(_) => false,
    }
}

fn do_create_table(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: CreateTableInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let mut columns: Vec<String> = Vec::new();
    for c in &input.columns {
        let (n, t) = match (governed::quote_ident(&c.name), governed::column_type(&c.col_type)) {
            (Ok(n), Ok(t)) => (n, t),
            (Err(e), _) | (_, Err(e)) => return governed::refusal(&e),
        };
        let mut s = format!("{n} {t}");
        if !c.nullable {
            s.push_str(" NOT NULL");
        }
        if c.primary_key {
            s.push_str(" PRIMARY KEY");
        }
        columns.push(s);
    }
    let qname = match governed::quote_ident(&input.name) {
        Ok(n) => n,
        Err(e) => return governed::refusal(&e),
    };
    let sql = format!("CREATE TABLE {qname} ({})", columns.join(", "));
    if let Err(e) = super::principal::current_policy().check(&sql) {
        return governed::refusal(&e);
    }
    let effective_branch = match super::principal::resolve_branch(db, input.branch.as_deref()) {
        Ok(b) => b,
        Err(e) => return governed::engine_error("create table failed", &e),
    };
    match super::principal::execute_sql_in_context(db, Some(&effective_branch), &sql) {
        Ok(_) => ToolOutcome::ok(json!({
            "table": input.name,
            "branch": effective_branch,
            "created": true,
        })),
        Err(e) => governed::engine_error("create table failed", &e),
    }
}

fn do_insert(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: InsertInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    if input.rows.is_empty() {
        return ToolOutcome::err("no rows to insert");
    }
    let qtable = match governed::quote_ident(&input.table) {
        Ok(t) => t,
        Err(e) => return governed::refusal(&e),
    };
    for row in &input.rows {
        for k in row.keys() {
            if let Err(e) = governed::quote_ident(k) {
                return governed::refusal(&e);
            }
        }
    }
    if let Err(e) = super::principal::current_policy().check(&format!("INSERT INTO {qtable} VALUES (1)")) {
        return governed::refusal(&e);
    }
    let effective_branch = match super::principal::resolve_branch(db, input.branch.as_deref()) {
        Ok(b) => b,
        Err(e) => return governed::engine_error("insert failed", &e),
    };
    let mut inserted = 0usize;
    for row in &input.rows {
        let columns: Vec<String> = row.keys().filter_map(|k| governed::quote_ident(k).ok()).collect();
        let placeholders: Vec<String> = (1..=columns.len()).map(|i| format!("${i}")).collect();
        let values: Vec<Value> = row.values().map(json_to_value).collect();
        let sql = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            qtable,
            columns.join(", "),
            placeholders.join(", ")
        );
        if let Err(e) = super::principal::execute_params_in_context(db, Some(&effective_branch), &sql, &values) {
            return governed::engine_error("insert failed", &e);
        }
        inserted += 1;
    }
    ToolOutcome::ok(json!({
        "table": input.table,
        "branch": effective_branch,
        "inserted": inserted,
    }))
}

fn do_branch_create(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: BranchCreateInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    // Create from the requested parent branch: switch to it first, then
    // create. Restore afterwards.
    let parent_scope = |d: &EmbeddedDatabase| d.create_branch(&input.name);
    match with_branch(db, &input.from_branch, parent_scope) {
        Ok(_) => ToolOutcome::ok(json!({
            "branch": input.name,
            "from": input.from_branch,
            "created": true,
        })),
        Err(e) => ToolOutcome::err(format!("branch create failed: {e}")),
    }
}

fn do_branch_list(db: &EmbeddedDatabase) -> ToolOutcome {
    match db.storage.list_branches() {
        Ok(rows) => {
            let names: Vec<String> = rows.into_iter().map(|b| b.name).collect();
            ToolOutcome::ok(json!({ "branches": names }))
        }
        Err(e) => ToolOutcome::err(format!("list branches failed: {e}")),
    }
}

fn do_branch_merge(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: BranchMergeInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    if input.dry_run {
        return match db.storage.compare_branches(&input.source, &input.target, None) {
            Ok(comparison) => ToolOutcome::ok(crate::sql::branch_diff_functions::diff_json(&comparison)),
            Err(e) => ToolOutcome::err(format!("merge dry run failed: {e}")),
        };
    }
    if let Some(strategy) = &input.strategy {
        let merged = crate::sql::branch_diff_functions::strategy_named(strategy)
            .and_then(|strategy| db.merge_branch_into_with(&input.source, &input.target, strategy));
        return match merged {
            Ok(result) => ToolOutcome::ok(json!({
                "source": input.source,
                "target": input.target,
                "strategy": strategy,
                "merged": result.completed,
                "merged_keys": result.merged_keys,
            })),
            Err(e) => ToolOutcome::err(format!("merge failed: {e}")),
        };
    }
    // merge_branch merges `source` into the *current* branch; switch to
    // `target` first, then merge.
    let scope = |d: &EmbeddedDatabase| d.merge_branch(&input.source);
    match with_branch(db, &input.target, scope) {
        Ok(_) => ToolOutcome::ok(json!({
            "source": input.source,
            "target": input.target,
            "merged": true,
        })),
        Err(e) => ToolOutcome::err(format!("merge failed: {e}")),
    }
}

fn do_branch_diff(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: BranchDiffInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    match db
        .storage
        .compare_branches(&input.source, &input.target, input.table.as_deref())
    {
        Ok(comparison) => ToolOutcome::ok(crate::sql::branch_diff_functions::diff_json(&comparison)),
        Err(e) => ToolOutcome::err(format!("branch diff failed: {e}")),
    }
}

fn do_branch_drop(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: BranchDropInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    // sprinter 6bc4a4040eb7 (B1): `main` is the database, not a branch of it.
    if input.name.trim().eq_ignore_ascii_case("main") {
        return ToolOutcome::err("branch drop failed: the main branch cannot be dropped");
    }
    // A call-scoped backend on main: the drop is never refused as "the active
    // branch of this session" (the call's session is on main), and a session
    // bound to the dropped branch elsewhere fails closed on its next statement.
    let run = |d: &EmbeddedDatabase| d.drop_branch(&input.name);
    match with_branch(db, "main", run) {
        Ok(_) => ToolOutcome::ok(json!({
            "branch": input.name,
            "dropped": true,
        })),
        Err(e) => ToolOutcome::err(format!("branch drop failed: {e}")),
    }
}

fn do_search(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: SearchInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let (col, tbl, dist_fn) = match (
        governed::quote_ident(&input.vector_column),
        governed::quote_ident(&input.table),
        governed::distance_function(input.metric.as_deref()),
    ) {
        (Ok(c), Ok(t), Ok(f)) => (c, t, f),
        (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => return governed::refusal(&e),
    };
    let caps = super::principal::current_caps();
    let sql = format!(
        "SELECT *, {dist_fn}({col}, $1) AS distance \
         FROM {tbl} ORDER BY distance LIMIT {k}",
        k = input.top_k.min(caps.max_rows.max(1)),
    );
    if let Err(e) = super::principal::current_policy().check(&sql) {
        return governed::refusal(&e);
    }
    let effective_branch = match super::principal::resolve_branch(db, input.branch.as_deref()) {
        Ok(b) => b,
        Err(e) => return governed::engine_error("search failed", &e),
    };
    let params = vec![Value::Vector(input.vector)];
    match super::principal::query_params_in_context(db, Some(&effective_branch), &sql, &params) {
        Ok(rows) => {
            let (kept, truncated) = governed::cap_rows(rows.iter().map(tuple_to_json).collect(), caps);
            let kept_count = kept.len();
            let mut payload = json!({
                "table": input.table,
                "branch": effective_branch,
                "count": kept_count,
                "results": kept,
            });
            governed::mark_truncated(&mut payload, truncated, kept_count);
            ToolOutcome::ok(payload)
        }
        Err(e) => governed::engine_error("search failed", &e),
    }
}

fn do_time_travel(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: TimeTravelInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    if let Err(e) = super::principal::current_policy().check(&input.sql) {
        return governed::refusal(&e);
    }
    let ts_dt = match governed::parse_timestamp_param(&input.timestamp) {
        Ok(dt) => dt,
        Err(e) => return governed::refusal(&e),
    };
    let mut params: Vec<Value> = input.params.iter().map(json_to_value).collect();
    let ts_param_idx = params.len() + 1;
    let rewritten = match governed::rewrite_time_travel_with_param(&input.sql, ts_param_idx) {
        Ok(s) => s,
        Err(e) => return governed::refusal(&e),
    };
    params.push(Value::Timestamp(ts_dt));

    let effective_branch = match super::principal::resolve_branch(db, input.branch.as_deref()) {
        Ok(b) => b,
        Err(e) => return governed::engine_error("time-travel query failed", &e),
    };
    match super::principal::query_params_in_context(db, Some(&effective_branch), &rewritten, &params) {
        Ok(rows) => {
            let (kept, truncated) = governed::cap_rows(
                rows.iter().map(tuple_to_json).collect(),
                super::principal::current_caps(),
            );
            let mut payload = json!({
                "branch": effective_branch,
                "timestamp": input.timestamp,
                "count": rows.len(),
                "rows": kept,
            });
            let kept = kept_len(&payload);
            governed::mark_truncated(&mut payload, truncated, kept);
            ToolOutcome::ok(payload)
        }
        Err(e) => governed::engine_error("time-travel query failed", &e),
    }
}

fn do_session_open(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let session = super::principal::current().unwrap_or_else(|| Arc::new(super::principal::McpSession::new(None)));
    super::session_branch::open_for_session(db, &session, args)
}

fn do_session_diff(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let session = super::principal::current().unwrap_or_else(|| Arc::new(super::principal::McpSession::new(None)));
    super::session_branch::diff_for_session(db, &session, args)
}

fn do_session_merge(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let session = super::principal::current().unwrap_or_else(|| Arc::new(super::principal::McpSession::new(None)));
    super::session_branch::merge_for_session(db, &session, args)
}

fn do_session_close(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let session = super::principal::current().unwrap_or_else(|| Arc::new(super::principal::McpSession::new(None)));
    super::session_branch::close_for_session(db, &session, args)
}

// ---- In-process tool input structs ------------------------------------

#[derive(Debug, Deserialize)]
struct Bm25IndexInput {
    name: String,
    documents: Vec<Bm25Doc>,
}
#[derive(Debug, Deserialize)]
struct Bm25Doc {
    doc_id: u64,
    text: String,
}

#[derive(Debug, Deserialize)]
struct HybridInput {
    index_name: String,
    query_text: String,
    #[serde(default)]
    vector_hits: Vec<HybridVecHit>,
    #[serde(default = "default_fusion")]
    fusion: String,
    #[serde(default = "default_lambda")]
    lambda: f64,
    #[serde(default = "default_limit")]
    limit: usize,
}
#[derive(Debug, Deserialize)]
struct HybridVecHit {
    doc_id: u64,
    score: f64,
    #[serde(default)]
    vector: Option<Vec<f32>>,
}

#[derive(Debug, Deserialize)]
struct GraphAddEdgeInput {
    from: String,
    to: String,
    #[serde(default = "default_edge_label")]
    label: String,
    #[serde(default = "default_edge_weight")]
    weight: f64,
}

#[derive(Debug, Deserialize)]
struct GraphTraverseInput {
    start: String,
    #[serde(default)]
    edge_label: Option<String>,
    #[serde(default = "default_direction")]
    direction: String,
    #[serde(default = "default_depth")]
    depth: usize,
}

#[derive(Debug, Deserialize)]
struct GraphPathInput {
    from: String,
    to: String,
    #[serde(default = "default_algorithm")]
    algorithm: String,
    #[serde(default = "default_direction")]
    direction: String,
    #[serde(default)]
    edge_label: Option<String>,
}

#[derive(Debug, Deserialize)]
struct EmbedAndStoreInput {
    index_name: String,
    doc_id: u64,
    text: String,
}

fn default_fusion() -> String {
    "rrf".to_string()
}
fn default_lambda() -> f64 {
    0.5
}
fn default_limit() -> usize {
    10
}
fn default_edge_label() -> String {
    "edge".to_string()
}
fn default_edge_weight() -> f64 {
    1.0
}
fn default_direction() -> String {
    "out".to_string()
}
fn default_depth() -> usize {
    3
}
fn default_algorithm() -> String {
    "bfs".to_string()
}

// ---- In-process handlers ----------------------------------------------

fn do_bm25_index(args: JsonValue) -> ToolOutcome {
    let input: Bm25IndexInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let idx = Arc::new(Bm25Index::new());
    for d in &input.documents {
        idx.add_document(d.doc_id, &d.text);
    }
    let count = input.documents.len();
    BM25_INDEXES.insert(input.name.clone(), idx);
    ToolOutcome::ok(json!({
        "index": input.name,
        "indexed_documents": count,
    }))
}

fn do_hybrid_search(args: JsonValue) -> ToolOutcome {
    let input: HybridInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let Some(idx) = BM25_INDEXES.get(&input.index_name) else {
        return ToolOutcome::err(format!(
            "BM25 index '{}' not found -- create one via heliosdb_bm25_index first",
            input.index_name
        ));
    };
    let bm25 = bm25_hits(idx.value(), &input.query_text, Some(input.limit * 4));
    let vec_hits: Vec<ScoredHit> = input
        .vector_hits
        .into_iter()
        .map(|h| ScoredHit {
            doc_id: h.doc_id,
            score: h.score,
            vector: h.vector,
        })
        .collect();
    let fusion = match input.fusion.to_ascii_lowercase().as_str() {
        "rrf" => FusionMethod::Rrf,
        "mmr" => FusionMethod::Mmr,
        "linear" => FusionMethod::Linear,
        other => return ToolOutcome::err(format!("unknown fusion method '{other}'")),
    };
    let res = hybrid_search(&bm25, &vec_hits, fusion, input.lambda, input.limit);
    ToolOutcome::ok(json!({
        "index": input.index_name,
        "fusion": input.fusion,
        "results": res
            .iter()
            .map(|h| json!({ "doc_id": h.doc_id, "score": h.score }))
            .collect::<Vec<_>>(),
    }))
}

fn do_graph_add_edge(args: JsonValue) -> ToolOutcome {
    let input: GraphAddEdgeInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let from = match uuid::Uuid::parse_str(&input.from) {
        Ok(u) => u,
        Err(e) => return ToolOutcome::err(format!("invalid 'from' uuid: {e}")),
    };
    let to = match uuid::Uuid::parse_str(&input.to) {
        Ok(u) => u,
        Err(e) => return ToolOutcome::err(format!("invalid 'to' uuid: {e}")),
    };
    let id = GRAPH_STORE.add_edge(Edge::new(from, to, input.label).with_weight(input.weight));
    ToolOutcome::ok(json!({
        "edge_id": id.to_string(),
        "from": from.to_string(),
        "to": to.to_string(),
        "edge_count": GRAPH_STORE.edge_count(),
    }))
}

fn do_graph_traverse(args: JsonValue) -> ToolOutcome {
    let input: GraphTraverseInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let start = match uuid::Uuid::parse_str(&input.start) {
        Ok(u) => u,
        Err(e) => return ToolOutcome::err(format!("invalid 'start' uuid: {e}")),
    };
    let direction = match graph_sql::parse_direction(&input.direction) {
        Ok(d) => d,
        Err(e) => return ToolOutcome::err(e.to_string()),
    };
    let rows = graph_sql::graph_traverse(&GRAPH_STORE, start, input.edge_label.as_deref(), direction, input.depth);
    ToolOutcome::ok(json!({
        "start": start.to_string(),
        "direction": format!("{direction:?}"),
        "rows": rows
            .iter()
            .map(|r| json!({ "node": r.node.to_string(), "depth": r.depth }))
            .collect::<Vec<_>>(),
    }))
}

fn do_graph_path(args: JsonValue) -> ToolOutcome {
    let input: GraphPathInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let from = match uuid::Uuid::parse_str(&input.from) {
        Ok(u) => u,
        Err(e) => return ToolOutcome::err(format!("invalid 'from' uuid: {e}")),
    };
    let to = match uuid::Uuid::parse_str(&input.to) {
        Ok(u) => u,
        Err(e) => return ToolOutcome::err(format!("invalid 'to' uuid: {e}")),
    };
    let direction = match graph_sql::parse_direction(&input.direction) {
        Ok(d) => d,
        Err(e) => return ToolOutcome::err(e.to_string()),
    };
    let algorithm = match graph_sql::parse_algorithm(&input.algorithm) {
        Ok(a) => a,
        Err(e) => return ToolOutcome::err(e.to_string()),
    };
    let path = graph_sql::graph_shortest_path(
        &GRAPH_STORE,
        from,
        to,
        algorithm,
        direction,
        input.edge_label.as_deref(),
    );
    match path {
        Some(p) => ToolOutcome::ok(json!({
            "from": from.to_string(),
            "to": to.to_string(),
            "algorithm": input.algorithm,
            "hops": p.hops(),
            "total_weight": p.total_weight,
            "nodes": p.nodes.iter().map(uuid::Uuid::to_string).collect::<Vec<_>>(),
            "edges": p.edges.iter().map(uuid::Uuid::to_string).collect::<Vec<_>>(),
        })),
        None => ToolOutcome::ok(json!({
            "from": from.to_string(),
            "to": to.to_string(),
            "path_found": false,
        })),
    }
}

fn do_embed_and_store(args: JsonValue) -> ToolOutcome {
    let input: EmbedAndStoreInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let idx = BM25_INDEXES
        .entry(input.index_name.clone())
        .or_insert_with(|| Arc::new(Bm25Index::new()))
        .value()
        .clone();
    idx.add_document(input.doc_id, &input.text);
    ToolOutcome::ok(json!({
        "index": input.index_name,
        "doc_id": input.doc_id,
        "bm25": "indexed",
    }))
}

// ---- JSON <-> Value conversions ---------------------------------------

pub(crate) fn tuple_to_json(t: &Tuple) -> JsonValue {
    JsonValue::Array(t.values.iter().map(value_to_json).collect())
}

pub(crate) fn value_to_json(v: &Value) -> JsonValue {
    match v {
        Value::Null => JsonValue::Null,
        Value::Boolean(b) => JsonValue::Bool(*b),
        Value::Int2(n) => JsonValue::from(*n),
        Value::Int4(n) => JsonValue::from(*n),
        Value::Int8(n) => JsonValue::from(*n),
        Value::Float4(n) => serde_json::Number::from_f64(f64::from(*n))
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        Value::Float8(n) => serde_json::Number::from_f64(*n)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        Value::Numeric(s) | Value::String(s) => JsonValue::String(s.clone()),
        Value::Bytes(b) => {
            use base64::{engine::general_purpose::STANDARD as B64, Engine};
            JsonValue::String(B64.encode(b))
        }
        Value::Uuid(u) => JsonValue::String(u.to_string()),
        Value::Timestamp(t) => JsonValue::String(t.to_rfc3339()),
        Value::Date(d) => JsonValue::String(d.to_string()),
        Value::Time(t) => JsonValue::String(t.to_string()),
        Value::Interval(i) => JsonValue::from(*i),
        Value::Json(s) => serde_json::from_str(s).unwrap_or_else(|_| JsonValue::String(s.clone())),
        Value::Array(a) => JsonValue::Array(a.iter().map(value_to_json).collect()),
        Value::Vector(v) => JsonValue::Array(
            v.iter()
                .map(|f| {
                    serde_json::Number::from_f64(f64::from(*f))
                        .map(JsonValue::Number)
                        .unwrap_or(JsonValue::Null)
                })
                .collect(),
        ),
        Value::DictRef { dict_id } => json!({ "dict_id": dict_id }),
        Value::CasRef { hash } => json!({ "cas_ref": hex::encode(hash) }),
        Value::ColumnarRef => JsonValue::String("<columnar_ref>".to_string()),
        Value::PgScalar(s) => JsonValue::String(s.0.to_pg_text()),
    }
}

pub(crate) fn json_to_value(v: &JsonValue) -> Value {
    match v {
        JsonValue::Null => Value::Null,
        JsonValue::Bool(b) => Value::Boolean(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int8(i)
            } else if let Some(f) = n.as_f64() {
                Value::Float8(f)
            } else {
                Value::Null
            }
        }
        JsonValue::String(s) => Value::String(s.clone()),
        JsonValue::Array(arr) => {
            let floats: Result<Vec<f32>, ()> = arr.iter().map(|v| v.as_f64().map(|f| f as f32).ok_or(())).collect();
            if let Ok(vec) = floats {
                Value::Vector(vec)
            } else {
                Value::String(serde_json::to_string(arr).unwrap_or_default())
            }
        }
        JsonValue::Object(_) => Value::String(serde_json::to_string(v).unwrap_or_default()),
    }
}

/// Return true when `mcp.proposal_by_default` is active and `sql` is a mutating statement
/// that should be routed into a SpecTX proposal instead of mutating `main`.
#[cfg(feature = "oads")]
#[must_use]
pub fn should_route_to_proposal(mcp: &crate::config::McpConfig, sql: &str) -> bool {
    if !mcp.proposal_by_default {
        return false;
    }
    let head = sql.trim().split_ascii_whitespace().next().unwrap_or("");
    matches!(
        head.to_ascii_uppercase().as_str(),
        "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "CREATE" | "ALTER" | "DROP" | "TRUNCATE"
    )
}

#[cfg(feature = "oads")]
fn do_spectx_begin(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let _scoped = crate::SessionScopedStateGuard::install_if_absent(&db.embedded_scoped);
    let spec = crate::oads::core::spectx::BeginProposalSpec {
        name: args.get("name").and_then(|v| v.as_str()).map(str::to_string),
        parent: args
            .get("parent")
            .and_then(|v| v.as_str())
            .unwrap_or("main")
            .to_string(),
        ttl_secs: args.get("ttl_secs").and_then(|v| v.as_u64()).unwrap_or(3_600),
        author: args.get("author").and_then(|v| v.as_str()).map(str::to_string),
        reason: args.get("reason").and_then(|v| v.as_str()).map(str::to_string),
        storage_mode: args
            .get("storage_mode")
            .and_then(|v| v.as_str())
            .unwrap_or("ephemeral")
            .to_string(),
        inline_guards: args
            .get("guards")
            .and_then(|v| v.as_array())
            .map(|arr| arr.iter().filter_map(|x| x.as_str().map(str::to_string)).collect())
            .unwrap_or_default(),
    };
    match crate::oads::spectx_provider::begin_proposal(db, &db.oads_runtime, &spec, false) {
        Ok(rec) => ToolOutcome::ok(serde_json::to_value(rec).unwrap_or_else(|_| json!({}))),
        Err(e) => ToolOutcome::err(e),
    }
}

#[cfg(feature = "oads")]
fn do_spectx_exec(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let Some(proposal) = args.get("proposal").and_then(|v| v.as_str()) else {
        return ToolOutcome::err("missing 'proposal'");
    };
    let Some(sql) = args.get("sql").and_then(|v| v.as_str()) else {
        return ToolOutcome::err("missing 'sql'");
    };
    let rec = match crate::oads::spectx_provider::require_proposal(&db.oads_runtime, proposal) {
        Ok(r) => r,
        Err(e) => return ToolOutcome::err(e),
    };
    let sid = match db.create_session("heliosdb", crate::session::IsolationLevel::ReadCommitted) {
        Ok(s) => s,
        Err(e) => return ToolOutcome::err(e),
    };
    if let Ok(lock) = db.session_manager.get_session(sid) {
        let scoped = Arc::clone(&lock.read().scoped);
        if let Err(e) = db.storage.bind_session_branch(&scoped, &rec.branch_name) {
            let _ = db.destroy_session(sid);
            return ToolOutcome::err(e);
        }
    }
    let is_read = crate::starts_with_icase(sql.trim_start(), "SELECT")
        || crate::starts_with_icase(sql.trim_start(), "WITH")
        || crate::starts_with_icase(sql.trim_start(), "SHOW");
    let outcome = if is_read {
        match db.query_with_columns_for_session(sid, sql) {
            Ok((rows, cols)) => {
                let json_rows: Vec<JsonValue> = rows
                    .iter()
                    .map(|t| JsonValue::Array(t.values.iter().map(crate::api::models::data::value_to_json).collect()))
                    .collect();
                ToolOutcome::ok(json!({
                    "columns": cols,
                    "row_count": json_rows.len(),
                    "rows": json_rows,
                }))
            }
            Err(e) => ToolOutcome::err(e),
        }
    } else {
        match db.execute_for_session(sid, sql) {
            Ok(affected) => ToolOutcome::ok(json!({ "affected_rows": affected })),
            Err(e) => ToolOutcome::err(e),
        }
    };
    let _ = db.destroy_session(sid);
    outcome
}

#[cfg(feature = "oads")]
fn do_spectx_diff(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let Some(proposal) = args.get("proposal").and_then(|v| v.as_str()) else {
        return ToolOutcome::err("missing 'proposal'");
    };
    let rec = match crate::oads::spectx_provider::require_proposal(&db.oads_runtime, proposal) {
        Ok(r) => r,
        Err(e) => return ToolOutcome::err(e),
    };
    let schema = db
        .storage
        .compare_branch_schemas(&rec.branch_name, &rec.parent_branch)
        .unwrap_or_default();
    let rows = match db
        .storage
        .generate_branch_patch(&rec.branch_name, &rec.parent_branch, None)
    {
        Ok(r) => r,
        Err(e) => return ToolOutcome::err(e),
    };
    let conflicts = match db.storage.branch_conflicts(&rec.branch_name, &rec.parent_branch) {
        Ok(c) => c,
        Err(e) => return ToolOutcome::err(e),
    };
    ToolOutcome::ok(json!({
        "proposal": rec.name,
        "schema_changes": schema,
        "row_patches": rows,
        "conflicts": conflicts,
    }))
}

#[cfg(feature = "oads")]
fn do_spectx_prove(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let _scoped = crate::SessionScopedStateGuard::install_if_absent(&db.embedded_scoped);
    let Some(proposal) = args.get("proposal").and_then(|v| v.as_str()) else {
        return ToolOutcome::err("missing 'proposal'");
    };
    let mode = match args.get("sign_mode").and_then(|v| v.as_str()) {
        Some("none") | Some("sha256") => crate::oads::core::spectx::SignMode::None,
        _ => crate::oads::core::spectx::SignMode::Ed25519,
    };
    match crate::oads::spectx_provider::prove_proposal(db, &db.oads_runtime, proposal, mode) {
        Ok(m) => ToolOutcome::ok(serde_json::to_value(m).unwrap_or_else(|_| json!({}))),
        Err(e) => ToolOutcome::err(e),
    }
}

#[cfg(feature = "oads")]
fn do_spectx_race(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let _scoped = crate::SessionScopedStateGuard::install_if_absent(&db.embedded_scoped);
    let proposals: Vec<String> = args
        .get("proposals")
        .and_then(|v| v.as_array())
        .map(|arr| arr.iter().filter_map(|x| x.as_str().map(str::to_string)).collect())
        .unwrap_or_default();
    let Some(score_expr) = args.get("score_expr").and_then(|v| v.as_str()) else {
        return ToolOutcome::err("missing 'score_expr'");
    };
    let descending = args.get("descending").and_then(|v| v.as_bool()).unwrap_or(true);
    let timeout_ms = args.get("timeout_ms").and_then(|v| v.as_u64()).unwrap_or(30_000);
    let discard_losers = args.get("discard_losers").and_then(|v| v.as_bool()).unwrap_or(false);
    let promote_winner = args.get("promote_winner").and_then(|v| v.as_bool()).unwrap_or(false);
    match crate::oads::spectx_provider::race_proposals(
        db,
        &db.oads_runtime,
        &proposals,
        score_expr,
        descending,
        timeout_ms,
        discard_losers,
        promote_winner,
    ) {
        Ok(r) => ToolOutcome::ok(serde_json::to_value(r).unwrap_or_else(|_| json!({}))),
        Err(e) => ToolOutcome::err(e),
    }
}

#[cfg(feature = "oads")]
fn do_spectx_promote(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let _scoped = crate::SessionScopedStateGuard::install_if_absent(&db.embedded_scoped);
    let Some(proposal) = args.get("proposal").and_then(|v| v.as_str()) else {
        return ToolOutcome::err("missing 'proposal'");
    };
    let require_proof = args.get("require_proof").and_then(|v| v.as_bool()).unwrap_or(false);
    let expected_sha256 = args.get("expected_sha256").and_then(|v| v.as_str());
    let with_rebase = args.get("with_rebase").and_then(|v| v.as_bool()).unwrap_or(true);
    let approval_token = args.get("approval_token").and_then(|v| v.as_str());
    match crate::oads::spectx_provider::promote_proposal(
        db,
        &db.oads_runtime,
        proposal,
        require_proof,
        expected_sha256,
        with_rebase,
        approval_token,
    ) {
        Ok(rec) => ToolOutcome::ok(serde_json::to_value(rec).unwrap_or_else(|_| json!({}))),
        Err(e) => ToolOutcome::err(e),
    }
}

#[cfg(feature = "oads")]
fn do_spectx_revert(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let _scoped = crate::SessionScopedStateGuard::install_if_absent(&db.embedded_scoped);
    let Some(proposal) = args.get("proposal").and_then(|v| v.as_str()) else {
        return ToolOutcome::err("missing 'proposal'");
    };
    let approval_token = args.get("approval_token").and_then(|v| v.as_str());
    match crate::oads::spectx_provider::revert_proposal(db, &db.oads_runtime, proposal, approval_token) {
        Ok(rec) => ToolOutcome::ok(serde_json::to_value(rec).unwrap_or_else(|_| json!({}))),
        Err(e) => ToolOutcome::err(e),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn unique(prefix: &str) -> String {
        format!("{prefix}-{}", uuid::Uuid::new_v4())
    }

    #[test]
    fn list_tools_covers_db_and_in_process() {
        let names: Vec<_> = list_tools().into_iter().map(|t| t.name).collect();
        for n in [
            "heliosdb_query",
            "heliosdb_schema",
            "heliosdb_list_tables",
            "heliosdb_create_table",
            "heliosdb_insert",
            "heliosdb_branch_create",
            "heliosdb_branch_list",
            "heliosdb_branch_merge",
            "heliosdb_branch_drop",
            "heliosdb_search",
            "heliosdb_time_travel",
            "heliosdb_bm25_index",
            "heliosdb_hybrid_search",
            "heliosdb_graph_add_edge",
            "heliosdb_graph_traverse",
            "heliosdb_graph_path",
            "heliosdb_embed_and_store",
        ] {
            assert!(names.contains(&n), "missing {n} in {names:?}");
        }
    }

    #[test]
    fn db_tool_without_db_errors_cleanly() {
        let r = call_tool(None, "heliosdb_query", json!({ "sql": "SELECT 1" }));
        assert!(r.is_error);
        assert!(r.payload["error"].as_str().unwrap().contains("requires a database"));
    }

    #[test]
    fn in_process_tool_works_without_db() {
        let name = unique("tools-unit");
        let r = call_tool(
            None,
            "heliosdb_bm25_index",
            json!({
                "name": name,
                "documents": [
                    { "doc_id": 1, "text": "alpha beta" },
                    { "doc_id": 2, "text": "gamma delta" }
                ]
            }),
        );
        assert!(!r.is_error);
        assert_eq!(r.payload["indexed_documents"].as_u64(), Some(2));
    }

    #[test]
    fn unknown_tool_errors() {
        let r = call_tool(None, "heliosdb_missing", json!({}));
        assert!(r.is_error);
    }

    #[test]
    fn hybrid_search_without_index_errors() {
        let r = call_tool(
            None,
            "heliosdb_hybrid_search",
            json!({ "index_name": "nope", "query_text": "x" }),
        );
        assert!(r.is_error);
    }

    #[test]
    fn db_tool_with_db_works() {
        let db = EmbeddedDatabase::new_in_memory().expect("db");
        db.execute("CREATE TABLE t (id INT4 PRIMARY KEY, name TEXT)").unwrap();
        db.execute("INSERT INTO t VALUES (1, 'alpha')").unwrap();
        let r = call_tool(Some(&db), "heliosdb_query", json!({ "sql": "SELECT id, name FROM t" }));
        assert!(!r.is_error, "{:?}", r.payload);
        assert_eq!(r.payload["row_count"].as_u64(), Some(1));
    }
}
