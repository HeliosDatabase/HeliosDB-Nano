//! Server-side LRU cache for repeated MCP `tools/call` requests.
//!
//! Implements MCP tool-result caching. Within an
//! agentic-coding session the same `helios_lsp_definition` /
//! `helios_graphrag_search` / `heliosdb_hybrid_search` is often called
//! several times in a row (refactor-then-verify loops, Read-then-confirm
//! patterns). Each call re-parses, re-traverses, re-ranks. This cache
//! makes subsequent identical calls ~1 ms.
//!
//! ## Design
//!
//! - **Per-process LRU** keyed by
//!   `(database, tool_name, canonicalised_args)`, bounded at
//!   [`CACHE_CAPACITY`] entries. The `database` component is
//!   `StorageEngine::instance_id` and is NOT decoration: `call_tool`
//!   takes the `EmbeddedDatabase` as a PARAMETER, so one process can
//!   and does serve several databases through this one table (two
//!   `McpServer`s, or an `McpServer` beside an HTTP route bound to a
//!   different handle). Without it, `heliosdb_list_tables` answered for
//!   database A returned A's tables to a caller asking about B for the
//!   next [`CACHE_TTL`]. Tools that take no database (the in-process
//!   BM25/graph family) share one `nodb` scope, which is correct: their
//!   state is genuinely process-wide.
//! - **TTL** of [`CACHE_TTL`]. Entries past their TTL are dropped on
//!   read.
//! - **Generation counter** bumped on every call to a tool listed in
//!   [`writes`]; cached entries from a prior generation are
//!   unreachable and evict via LRU.
//! - **Read-only allow-list** — only tools in [`read_only`] are
//!   considered cacheable; everything else (including `heliosdb_query`
//!   which can be SELECT or DML) bypasses the cache entirely.
//! - **Argument canonicalisation** — JSON object keys sorted
//!   recursively; `_meta` / `_meta.progressToken` keys dropped so that
//!   the same logical call deduplicates regardless of progress
//!   token.
//! - **Errors are not cached** — a transient error shouldn't
//!   poison-pill the cache; the next call retries.
//!
//! ## What this is NOT
//!
//! - Not cross-process. RAM-only.
//! - Not persistent across restarts.
//! - Not a replacement for the engine's plan / parse / row caches —
//!   complements them at the MCP-tool boundary.

use std::num::NonZeroUsize;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use lru::LruCache;
use once_cell::sync::Lazy;
use serde_json::Value as JsonValue;

use super::tools::ToolOutcome;
use crate::ResultCacheEpoch;

/// The engine write signal an entry was computed under. `None` for the
/// in-process (`nodb`) tool family, which has no database to write to.
pub(crate) type DbEpoch = Option<ResultCacheEpoch>;

/// Default LRU capacity. Tunable via env `HELIOS_MCP_CACHE_CAPACITY`
/// at process start; mutating after the cache is built is not
/// supported in v1. `HELIOS_MCP_CACHE_CAPACITY=0` disables the cache.
pub const CACHE_CAPACITY: usize = 256;

/// Default TTL. Past this, entries are dropped on read regardless of
/// generation. Five minutes is the same TTL the rest of the engine
/// uses for its plan / parse / row caches.
pub const CACHE_TTL: Duration = Duration::from_secs(300);

#[derive(Clone)]
struct CacheEntry {
    outcome: ToolOutcome,
    inserted_at: Instant,
    generation: u64,
    /// Engine result-cache epoch taken BEFORE the handler ran.
    epoch: DbEpoch,
}

struct Cache {
    lru: LruCache<String, CacheEntry>,
    generation: u64,
    hits: u64,
    misses: u64,
    evictions: u64,
    stale_drops: u64,
    disabled: bool,
    ignore_epoch: bool,
    per_tool: std::collections::BTreeMap<String, (u64, u64)>,
}

static CACHE: Lazy<Mutex<Cache>> = Lazy::new(|| {
    let cap = std::env::var("HELIOS_MCP_CACHE_CAPACITY")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(CACHE_CAPACITY);
    let disabled = cap == 0;
    let cap = NonZeroUsize::new(cap)
        .or_else(|| NonZeroUsize::new(1))
        .unwrap_or(NonZeroUsize::MIN);
    Mutex::new(Cache {
        lru: LruCache::new(cap),
        generation: 0,
        hits: 0,
        misses: 0,
        evictions: 0,
        stale_drops: 0,
        disabled,
        ignore_epoch: false,
        per_tool: std::collections::BTreeMap::new(),
    })
});

/// Tools whose results are safe to cache. Read-only against
/// `_hdb_code_*`, `_hdb_graph_*`, `pg_catalog`, etc.
pub fn read_only(tool_name: &str) -> bool {
    matches!(
        tool_name,
        // Engine-DB read tools
        "heliosdb_schema"
            | "heliosdb_list_tables"
            | "heliosdb_branch_list"
            | "heliosdb_search"
            | "heliosdb_time_travel"
            | "heliosdb_hybrid_search"
            | "heliosdb_graph_traverse"
            | "heliosdb_graph_path"
            | "session_diff"
            // LSP-shaped tools — all reads against `_hdb_code_*`
            | "helios_lsp_definition"
            | "helios_lsp_references"
            | "helios_lsp_call_hierarchy"
            | "helios_lsp_hover"
            | "helios_lsp_document_symbols"
            | "helios_lsp_rename_preview"
            | "helios_lsp_references_diff"
            | "helios_lsp_body_diff"
            | "helios_ast_diff"
            // Cross-modal read
            | "helios_graphrag_search"
    )
}

/// Tools that mutate engine state. A call to any of these bumps the
/// generation counter, making all prior cache entries unreachable.
/// This list only covers the in-process (`nodb`) tool family and is a
/// belt-and-braces bump for DB-backed tools. It is NOT what keeps DB-backed
/// answers fresh: every DB-backed entry is stamped with the engine's
/// result-cache epoch (bumped by every SQL write, DDL and direct storage
/// write of that database) and is dropped on read when the epoch has moved.
/// `heliosdb_query` is therefore safe to leave off this list: a DML through
/// it moves the epoch, which makes every cached answer of that database stale.
pub fn writes(tool_name: &str) -> bool {
    matches!(
        tool_name,
        "heliosdb_create_table"
            | "heliosdb_insert"
            | "heliosdb_branch_create"
            | "heliosdb_branch_merge"
            | "heliosdb_branch_drop"
            | "session_open"
            | "session_merge"
            | "session_close"
            | "heliosdb_graph_add_edge"
            | "heliosdb_embed_and_store"
            | "heliosdb_bm25_index"
            | "helios_lsp_rename_apply"
    )
}

/// Recursively sort JSON object keys + drop `_meta` so identical
/// calls dedupe regardless of progress-token noise.
fn canonicalise(v: &JsonValue) -> JsonValue {
    match v {
        JsonValue::Object(map) => {
            let mut entries: Vec<(&String, &JsonValue)> = map.iter().filter(|(k, _)| !k.starts_with("_meta")).collect();
            entries.sort_by(|a, b| a.0.cmp(b.0));
            let new_map: serde_json::Map<String, JsonValue> =
                entries.into_iter().map(|(k, v)| (k.clone(), canonicalise(v))).collect();
            JsonValue::Object(new_map)
        }
        JsonValue::Array(arr) => JsonValue::Array(arr.iter().map(canonicalise).collect()),
        other => other.clone(),
    }
}

/// Keyed by `(database, role, branch, row_security, tool_name, canonical_args)`
/// so two roles, branches, or `row_security` states never share cached rows.
fn cache_key_with_db(
    db: Option<&crate::EmbeddedDatabase>,
    database: Option<u64>,
    tool_name: &str,
    args: &JsonValue,
) -> String {
    let who = super::principal::current()
        .and_then(|s| s.role().map(str::to_string))
        .or_else(|| crate::privileges::request::account().map(|a| a.to_string()))
        .unwrap_or_default();
    let branch = super::principal::current_effective_branch(args.get("branch").and_then(|v| v.as_str()));
    let row_security = super::principal::current_row_security(db);
    let canon = canonicalise(args);
    match database {
        Some(id) => format!("db{id}::role={who}::branch={branch}::rowsec={row_security}::{tool_name}::{canon}"),
        None => format!("nodb::role={who}::branch={branch}::rowsec={row_security}::{tool_name}::{canon}"),
    }
}

/// Look up `(database, tool_name, args)` in the cache.
#[allow(dead_code)]
pub(crate) fn try_get(database: Option<u64>, epoch: DbEpoch, tool_name: &str, args: &JsonValue) -> Option<ToolOutcome> {
    try_get_with_db(None, database, epoch, tool_name, args)
}

pub(crate) fn try_get_with_db(
    db: Option<&crate::EmbeddedDatabase>,
    database: Option<u64>,
    epoch: DbEpoch,
    tool_name: &str,
    args: &JsonValue,
) -> Option<ToolOutcome> {
    if !read_only(tool_name) {
        return None;
    }
    let key = cache_key_with_db(db, database, tool_name, args);
    let mut guard = CACHE.lock().ok()?;
    if guard.disabled {
        return None;
    }
    let current_gen = guard.generation;
    let entry = match guard.lru.get(&key) {
        Some(e) => e.clone(),
        None => {
            guard.misses += 1;
            guard.per_tool.entry(tool_name.to_string()).or_default().1 += 1;
            return None;
        }
    };
    let stale = !guard.ignore_epoch && entry.epoch != epoch;
    if stale || entry.inserted_at.elapsed() > CACHE_TTL || entry.generation != current_gen {
        guard.lru.pop(&key);
        guard.misses += 1;
        guard.evictions += 1;
        if stale {
            guard.stale_drops += 1;
        }
        guard.per_tool.entry(tool_name.to_string()).or_default().1 += 1;
        return None;
    }
    guard.hits += 1;
    guard.per_tool.entry(tool_name.to_string()).or_default().0 += 1;
    Some(entry.outcome)
}

/// Insert `(database, tool_name, args, outcome)` into the cache.
#[allow(dead_code)]
pub(crate) fn insert(
    database: Option<u64>,
    epoch_before: DbEpoch,
    epoch_now: DbEpoch,
    tool_name: &str,
    args: &JsonValue,
    outcome: &ToolOutcome,
) {
    insert_with_db(None, database, epoch_before, epoch_now, tool_name, args, outcome);
}

pub(crate) fn insert_with_db(
    db: Option<&crate::EmbeddedDatabase>,
    database: Option<u64>,
    epoch_before: DbEpoch,
    epoch_now: DbEpoch,
    tool_name: &str,
    args: &JsonValue,
    outcome: &ToolOutcome,
) {
    if !read_only(tool_name) || outcome.is_error || epoch_before != epoch_now {
        return;
    }
    let key = cache_key_with_db(db, database, tool_name, args);
    let mut guard = match CACHE.lock() {
        Ok(g) => g,
        Err(_) => return,
    };
    if guard.disabled {
        return;
    }
    let generation = guard.generation;
    guard.lru.put(
        key,
        CacheEntry {
            outcome: outcome.clone(),
            inserted_at: Instant::now(),
            generation,
            epoch: epoch_before,
        },
    );
}

/// Bump the generation counter. Called automatically when a
/// [`writes`] tool is invoked. All prior entries become
/// unreachable; LRU evicts on the next pass.
pub fn invalidate_for_writes() {
    if let Ok(mut guard) = CACHE.lock() {
        guard.generation = guard.generation.wrapping_add(1);
    }
}

/// Snapshot of cache statistics. Surfaced via `helios/info`.
#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct CacheStats {
    pub size: usize,
    pub capacity: usize,
    pub generation: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    /// Entries dropped on read because the database was written since they
    /// were computed.
    pub stale_drops: u64,
}

/// Per-tool `(hits, misses)`, for `helios/info`.
pub fn per_tool_stats() -> Vec<(String, u64, u64)> {
    match CACHE.lock() {
        Ok(g) => g.per_tool.iter().map(|(k, v)| (k.clone(), v.0, v.1)).collect(),
        Err(_) => Vec::new(),
    }
}

pub fn stats() -> CacheStats {
    match CACHE.lock() {
        Ok(g) => CacheStats {
            size: g.lru.len(),
            capacity: if g.disabled { 0 } else { g.lru.cap().get() },
            generation: g.generation,
            hits: g.hits,
            misses: g.misses,
            evictions: g.evictions,
            stale_drops: g.stale_drops,
        },
        Err(_) => CacheStats {
            size: 0,
            capacity: 0,
            generation: 0,
            hits: 0,
            misses: 0,
            evictions: 0,
            stale_drops: 0,
        },
    }
}

/// Test-only: clear the cache (state lives in `static CACHE`).
#[doc(hidden)]
pub fn _clear_for_tests() {
    if let Ok(mut g) = CACHE.lock() {
        g.lru.clear();
        g.generation = 0;
        g.hits = 0;
        g.misses = 0;
        g.evictions = 0;
        g.stale_drops = 0;
        g.per_tool.clear();
    }
}

/// Test-only: make `try_get` ignore the engine epoch, i.e. restore the lookup
/// the cache had before v09.2. Lets a test show that its staleness check
/// really detects the defect.
#[doc(hidden)]
pub fn _set_ignore_epoch_for_tests(ignore: bool) {
    if let Ok(mut g) = CACHE.lock() {
        g.ignore_epoch = ignore;
        g.lru.clear();
    }
}

/// Test-only: switch the disabled flag (what `HELIOS_MCP_CACHE_CAPACITY=0`
/// sets at start-up).
#[doc(hidden)]
pub fn _set_disabled_for_tests(disabled: bool) {
    if let Ok(mut g) = CACHE.lock() {
        g.disabled = disabled;
        g.lru.clear();
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::used_underscore_items
)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ok_outcome(v: JsonValue) -> ToolOutcome {
        ToolOutcome::ok(v)
    }

    #[test]
    fn read_only_classification() {
        assert!(read_only("helios_lsp_definition"));
        assert!(read_only("helios_graphrag_search"));
        assert!(read_only("heliosdb_hybrid_search"));
        assert!(!read_only("heliosdb_query")); // never-cache
        assert!(!read_only("helios_lsp_rename_apply"));
        assert!(!read_only("totally_unknown_tool"));
    }

    #[test]
    fn write_classification() {
        assert!(writes("helios_lsp_rename_apply"));
        assert!(writes("heliosdb_branch_create"));
        assert!(!writes("helios_lsp_definition"));
    }

    #[test]
    fn canonicalisation_sorts_keys_and_drops_meta() {
        let a = json!({ "z": 1, "a": 2, "_meta": { "progressToken": "x" } });
        let b = json!({ "a": 2, "z": 1 });
        assert_eq!(canonicalise(&a), canonicalise(&b));
    }

    #[test]
    fn miss_then_hit_then_invalidate() {
        _clear_for_tests();
        let args = json!({ "name": "foo" });
        // Miss
        assert!(try_get(Some(1), None, "helios_lsp_definition", &args).is_none());
        // Insert
        insert(
            Some(1),
            None,
            None,
            "helios_lsp_definition",
            &args,
            &ok_outcome(json!({ "rows": [] })),
        );
        // Hit
        let hit = try_get(Some(1), None, "helios_lsp_definition", &args).expect("expected cache hit");
        assert_eq!(hit.payload, json!({ "rows": [] }));
        // Invalidate via write
        invalidate_for_writes();
        assert!(try_get(Some(1), None, "helios_lsp_definition", &args).is_none());
    }

    #[test]
    fn errors_not_cached() {
        _clear_for_tests();
        let args = json!({ "name": "foo" });
        insert(
            Some(1),
            None,
            None,
            "helios_lsp_definition",
            &args,
            &ToolOutcome::err("boom"),
        );
        assert!(try_get(Some(1), None, "helios_lsp_definition", &args).is_none());
    }

    #[test]
    fn non_readonly_tools_bypass_cache() {
        _clear_for_tests();
        let args = json!({});
        insert(Some(1), None, None, "heliosdb_insert", &args, &ok_outcome(json!({})));
        assert!(try_get(Some(1), None, "heliosdb_insert", &args).is_none());
    }

    /// The same tool, the same arguments, two DIFFERENT databases: the second
    /// database must not be served the first one's answer. Before the
    /// `database` key component this asserted-hit was the shipped behaviour.
    #[test]
    fn entries_do_not_cross_databases() {
        _clear_for_tests();
        let args = json!({ "branch": "main" });
        insert(
            Some(7),
            None,
            None,
            "heliosdb_list_tables",
            &args,
            &ok_outcome(json!({ "tables": ["a"] })),
        );
        assert!(
            try_get(Some(8), None, "heliosdb_list_tables", &args).is_none(),
            "database 8 must not read database 7's cached tool result"
        );
        let own = try_get(Some(7), None, "heliosdb_list_tables", &args).expect("database 7 still hits its own entry");
        assert_eq!(own.payload, json!({ "tables": ["a"] }));
    }

    /// An in-process tool has no database, and its `None` scope must not
    /// collide with any database's scope.
    #[test]
    fn nodb_scope_is_distinct() {
        _clear_for_tests();
        let args = json!({});
        insert(
            None,
            None,
            None,
            "heliosdb_hybrid_search",
            &args,
            &ok_outcome(json!({ "hits": 0 })),
        );
        assert!(try_get(Some(1), None, "heliosdb_hybrid_search", &args).is_none());
        assert!(try_get(None, None, "heliosdb_hybrid_search", &args).is_some());
    }

    fn epoch(n: u64) -> DbEpoch {
        Some(ResultCacheEpoch {
            local: n,
            storage: 0,
            generic_mutations: 0,
        })
    }

    #[test]
    #[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
    fn epoch_mismatch_drops_entry() {
        _clear_for_tests();
        let args = json!({ "name": "foo" });
        insert(
            Some(1),
            epoch(1),
            epoch(1),
            "helios_lsp_definition",
            &args,
            &ok_outcome(json!(1)),
        );
        assert!(try_get(Some(1), epoch(1), "helios_lsp_definition", &args).is_some());
        let before = stats().stale_drops;
        assert!(try_get(Some(1), epoch(2), "helios_lsp_definition", &args).is_none());
        assert_eq!(stats().stale_drops, before + 1);
        // The entry was popped: even the old epoch no longer hits.
        assert!(try_get(Some(1), epoch(1), "helios_lsp_definition", &args).is_none());
    }

    #[test]
    #[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
    fn epoch_moved_during_handler_is_not_published() {
        _clear_for_tests();
        let args = json!({});
        insert(
            Some(1),
            epoch(1),
            epoch(2),
            "helios_lsp_definition",
            &args,
            &ok_outcome(json!(1)),
        );
        assert!(try_get(Some(1), epoch(2), "helios_lsp_definition", &args).is_none());
        assert!(try_get(Some(1), epoch(1), "helios_lsp_definition", &args).is_none());
    }

    #[test]
    #[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
    fn nodb_scope_unaffected_by_db_epoch() {
        _clear_for_tests();
        let args = json!({});
        insert(None, None, None, "heliosdb_hybrid_search", &args, &ok_outcome(json!(1)));
        assert!(try_get(None, None, "heliosdb_hybrid_search", &args).is_some());
    }
}
