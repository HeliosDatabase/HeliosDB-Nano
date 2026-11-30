//! Session-isolated, byte-bounded PostgreSQL wire query result cache.
//!
//! Keys every entry on `(engine_instance, sql, effective_role, row_security,
//! search_path, branch, DateStyle, TimeZone, IntervalStyle, bytea_output,
//! extra_float_digits, client_encoding)`, bounds both per-entry and total memory
//! in bytes, invalidates on any data or schema epoch advance, and NEVER serves or
//! populates inside an explicit or implicit transaction or temp-table session.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;

use super::messages::TransactionStatus;
use crate::session::SessionId;
use crate::{EmbeddedDatabase, ResultCacheEpoch, Schema, Tuple};

/// Composite isolation key for wire-level query result caching.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct WireCacheKey {
    pub engine_instance: u64,
    pub sql: String,
    pub role: String,
    pub row_security: bool,
    pub search_path: Vec<String>,
    pub branch: String,
    pub datestyle: String,
    pub timezone: String,
    pub intervalstyle: String,
    pub bytea_output: String,
    pub extra_float_digits: i32,
    pub client_encoding: String,
}

#[derive(Clone)]
struct WireCacheEntry {
    rows: Arc<Vec<Tuple>>,
    schema: Arc<Schema>,
    bytes: usize,
    epoch: ResultCacheEpoch,
}

struct WireCacheInner {
    entries: HashMap<WireCacheKey, WireCacheEntry>,
    lru: VecDeque<WireCacheKey>,
    total_bytes: usize,
}

impl Default for WireCacheInner {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            lru: VecDeque::new(),
            total_bytes: 0,
        }
    }
}

/// Observable statistics of the PostgreSQL wire query result cache.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WireCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub puts: u64,
    pub evictions: u64,
    pub refused_bytes: u64,
    pub bypassed: u64,
    pub live_entries: usize,
    pub live_bytes: usize,
}

struct GlobalWireCache {
    inner: Mutex<WireCacheInner>,
    hits: AtomicU64,
    misses: AtomicU64,
    puts: AtomicU64,
    evictions: AtomicU64,
    refused_bytes: AtomicU64,
    bypassed: AtomicU64,
}

impl Default for GlobalWireCache {
    fn default() -> Self {
        Self {
            inner: Mutex::new(WireCacheInner::default()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            puts: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            refused_bytes: AtomicU64::new(0),
            bypassed: AtomicU64::new(0),
        }
    }
}

const MAX_CACHE_ENTRIES: usize = 256;

fn global_cache() -> &'static GlobalWireCache {
    static CACHE: OnceLock<GlobalWireCache> = OnceLock::new();
    CACHE.get_or_init(GlobalWireCache::default)
}

/// Read a snapshot of the wire result cache counters and live memory usage.
pub fn wire_result_cache_stats() -> WireCacheStats {
    let c = global_cache();
    let guard = c.inner.lock();
    WireCacheStats {
        hits: c.hits.load(Ordering::Relaxed),
        misses: c.misses.load(Ordering::Relaxed),
        puts: c.puts.load(Ordering::Relaxed),
        evictions: c.evictions.load(Ordering::Relaxed),
        refused_bytes: c.refused_bytes.load(Ordering::Relaxed),
        bypassed: c.bypassed.load(Ordering::Relaxed),
        live_entries: guard.entries.len(),
        live_bytes: guard.total_bytes,
    }
}

/// Clear all entries and reset counters on the wire result cache (for deterministic tests).
pub fn reset_wire_result_cache() {
    let c = global_cache();
    {
        let mut guard = c.inner.lock();
        guard.entries.clear();
        guard.lru.clear();
        guard.total_bytes = 0;
    }
    c.hits.store(0, Ordering::Relaxed);
    c.misses.store(0, Ordering::Relaxed);
    c.puts.store(0, Ordering::Relaxed);
    c.evictions.store(0, Ordering::Relaxed);
    c.refused_bytes.store(0, Ordering::Relaxed);
    c.bypassed.store(0, Ordering::Relaxed);
}

/// Build the full session-isolated [`WireCacheKey`] if the session and query are eligible
/// for wire result caching; returns `None` (and increments `bypassed`) otherwise.
pub(crate) fn build_key_if_eligible(
    db: &EmbeddedDatabase,
    session_id: SessionId,
    txn_status: TransactionStatus,
    implicit_txn: bool,
    sql: &str,
) -> Option<WireCacheKey> {
    let perf = &db.storage.config().performance;
    if perf.result_cache_max_bytes == 0
        || perf.result_cache_max_entry_bytes == 0
        || txn_status != TransactionStatus::Idle
        || implicit_txn
        || db.session_in_transaction(session_id)
        || db.session_holds_temp_tables(session_id)
        || db.has_effective_tenant_context()
        || EmbeddedDatabase::is_wire_cache_unfit_sql(sql)
    {
        global_cache().bypassed.fetch_add(1, Ordering::Relaxed);
        return None;
    }

    let Ok(session_lock) = db.session_manager.get_session(session_id) else {
        global_cache().bypassed.fetch_add(1, Ordering::Relaxed);
        return None;
    };
    let (login_id, scoped) = {
        let s = session_lock.read();
        (s.login_identity.clone(), Arc::clone(&s.scoped))
    };

    // Determine effective SQL role (accounting for SET ROLE / SET SESSION AUTHORIZATION / login)
    let role = if let Some(active_role) = scoped.access().role().or_else(|| scoped.access().authorization()) {
        active_role.to_string()
    } else if let Some(login) = login_id.as_deref().filter(|s| !s.is_empty()) {
        login.to_string()
    } else if scoped.access().is_network() {
        "anonymous".to_string()
    } else {
        scoped.username()
    };

    let row_security = scoped.guc("row_security").and_then(|v| v.as_bool()).unwrap_or(true);
    let search_path = db.session_search_path(session_id).unwrap_or_default();
    let branch = scoped.branch_name();
    let wf = scoped.wire_format();

    Some(WireCacheKey {
        engine_instance: db.storage.instance_id(),
        sql: sql.to_string(),
        role,
        row_security,
        search_path,
        branch,
        datestyle: wf.datestyle,
        timezone: wf.timezone,
        intervalstyle: wf.intervalstyle,
        bytea_output: wf.bytea_output,
        extra_float_digits: wf.extra_float_digits,
        client_encoding: wf.client_encoding,
    })
}

/// Probe the wire result cache for `(db, session_id, sql)`.
pub(crate) fn probe(
    db: &EmbeddedDatabase,
    session_id: SessionId,
    txn_status: TransactionStatus,
    implicit_txn: bool,
    sql: &str,
) -> Option<(Arc<Vec<Tuple>>, Arc<Schema>)> {
    let key = build_key_if_eligible(db, session_id, txn_status, implicit_txn, sql)?;
    let current_epoch = db.result_cache_epoch();
    let c = global_cache();

    let hit = {
        let mut guard = c.inner.lock();
        match guard.entries.get(&key).cloned() {
            Some(entry) if entry.epoch == current_epoch => {
                if let Some(pos) = guard.lru.iter().position(|k| k == &key) {
                    guard.lru.remove(pos);
                }
                guard.lru.push_back(key);
                Some((entry.rows, entry.schema))
            }
            Some(stale) => {
                guard.entries.remove(&key);
                guard.total_bytes = guard.total_bytes.saturating_sub(stale.bytes);
                if let Some(pos) = guard.lru.iter().position(|k| k == &key) {
                    guard.lru.remove(pos);
                }
                None
            }
            None => None,
        }
    };

    let Some((rows, schema)) = hit else {
        c.misses.fetch_add(1, Ordering::Relaxed);
        return None;
    };

    // Re-verify privileges and per-role result row/memory caps on every cache hit
    if db.privilege_precheck_for_session(session_id, sql).is_err() {
        c.misses.fetch_add(1, Ordering::Relaxed);
        return None;
    }
    if db.enforce_session_result_limits(session_id, &rows).is_err() {
        c.misses.fetch_add(1, Ordering::Relaxed);
        return None;
    }

    c.hits.fetch_add(1, Ordering::Relaxed);
    Some((rows, schema))
}

/// Publish `(rows, schema)` into the wire result cache if still valid at `epoch_before`
/// and within configured byte bounds.
#[allow(clippy::too_many_arguments)]
pub(crate) fn store(
    db: &EmbeddedDatabase,
    session_id: SessionId,
    txn_status: TransactionStatus,
    implicit_txn: bool,
    sql: &str,
    rows: &[Tuple],
    schema: &Arc<Schema>,
    epoch_before: ResultCacheEpoch,
) {
    let Some(key) = build_key_if_eligible(db, session_id, txn_status, implicit_txn, sql) else {
        return;
    };
    if db.result_cache_epoch() != epoch_before {
        return;
    }
    let perf = &db.storage.config().performance;
    let max_total = perf.result_cache_max_bytes;
    let max_entry = perf.result_cache_max_entry_bytes.min(max_total);
    if max_entry == 0 {
        return;
    }

    let c = global_cache();
    let schema_overhead = schema.columns.len().saturating_mul(48);
    let approx = EmbeddedDatabase::approx_rows_bytes(rows, max_entry.saturating_add(1)).saturating_add(schema_overhead);
    if approx > max_entry {
        c.refused_bytes.fetch_add(1, Ordering::Relaxed);
        return;
    }

    let entry = WireCacheEntry {
        rows: Arc::new(rows.to_vec()),
        schema: Arc::clone(schema),
        bytes: approx,
        epoch: epoch_before,
    };

    let mut guard = c.inner.lock();
    if let Some(prev) = guard.entries.remove(&key) {
        guard.total_bytes = guard.total_bytes.saturating_sub(prev.bytes);
        if let Some(pos) = guard.lru.iter().position(|k| k == &key) {
            guard.lru.remove(pos);
        }
    }

    while (guard.total_bytes.saturating_add(approx) > max_total || guard.entries.len() >= MAX_CACHE_ENTRIES)
        && !guard.lru.is_empty()
    {
        let Some(oldest) = guard.lru.pop_front() else {
            break;
        };
        if let Some(removed) = guard.entries.remove(&oldest) {
            guard.total_bytes = guard.total_bytes.saturating_sub(removed.bytes);
            c.evictions.fetch_add(1, Ordering::Relaxed);
        }
    }

    if guard.total_bytes.saturating_add(approx) > max_total {
        c.refused_bytes.fetch_add(1, Ordering::Relaxed);
        return;
    }

    guard.total_bytes = guard.total_bytes.saturating_add(approx);
    guard.lru.push_back(key.clone());
    guard.entries.insert(key, entry);
    c.puts.fetch_add(1, Ordering::Relaxed);
}
