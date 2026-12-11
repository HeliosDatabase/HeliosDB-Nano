//! Session-isolated, byte-bounded PostgreSQL wire query result cache.
//!
//! Uses a 16-shard LRU layout indexed by SQL hash plus a lock-free per-shard
//! 128-bit SQL bloom filter so high-cardinality misses bypass session locks
//! and cache-key allocations completely. Preserves full session isolation over
//! `(engine_instance, sql, effective_role, row_security, search_path, branch,
//! DateStyle, TimeZone, IntervalStyle, bytea_output, extra_float_digits,
//! client_encoding)` and global byte/entry bounds.

use std::hash::Hash;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use lru::LruCache;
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
    sql_hash: u64,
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

const SHARD_COUNT: usize = 16;
const MAX_CACHE_ENTRIES: usize = 256;

struct WireShard {
    entries: Mutex<LruCache<WireCacheKey, WireCacheEntry>>,
    bloom_lo: AtomicU64,
    bloom_hi: AtomicU64,
}

impl WireShard {
    fn new() -> Self {
        let cap = std::num::NonZeroUsize::new(MAX_CACHE_ENTRIES).unwrap_or(std::num::NonZeroUsize::MIN);
        Self {
            entries: Mutex::new(LruCache::new(cap)),
            bloom_lo: AtomicU64::new(0),
            bloom_hi: AtomicU64::new(0),
        }
    }

    #[inline]
    fn bloom_contains(&self, sql_hash: u64) -> bool {
        let b1 = 1u64 << (sql_hash & 63);
        let b2 = 1u64 << ((sql_hash >> 6) & 63);
        let b3 = 1u64 << ((sql_hash >> 12) & 63);
        (self.bloom_lo.load(Ordering::Acquire) & b1) != 0
            && (self.bloom_hi.load(Ordering::Acquire) & (b2 | b3)) == (b2 | b3)
    }

    #[inline]
    fn bloom_add(&self, sql_hash: u64) {
        let b1 = 1u64 << (sql_hash & 63);
        let b2 = 1u64 << ((sql_hash >> 6) & 63);
        let b3 = 1u64 << ((sql_hash >> 12) & 63);
        self.bloom_lo.fetch_or(b1, Ordering::Release);
        self.bloom_hi.fetch_or(b2 | b3, Ordering::Release);
    }

    fn rebuild_bloom(&self, map: &LruCache<WireCacheKey, WireCacheEntry>) {
        let mut lo = 0u64;
        let mut hi = 0u64;
        for (_, entry) in map.iter() {
            let h = entry.sql_hash;
            lo |= 1u64 << (h & 63);
            hi |= (1u64 << ((h >> 6) & 63)) | (1u64 << ((h >> 12) & 63));
        }
        self.bloom_lo.store(lo, Ordering::Release);
        self.bloom_hi.store(hi, Ordering::Release);
    }
}

struct GlobalWireCache {
    shards: [WireShard; SHARD_COUNT],
    total_bytes: AtomicUsize,
    total_entries: AtomicUsize,
    evict_cursor: AtomicUsize,
    reset_gen: AtomicU64,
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
            shards: std::array::from_fn(|_| WireShard::new()),
            total_bytes: AtomicUsize::new(0),
            total_entries: AtomicUsize::new(0),
            evict_cursor: AtomicUsize::new(0),
            reset_gen: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            puts: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            refused_bytes: AtomicU64::new(0),
            bypassed: AtomicU64::new(0),
        }
    }
}

#[inline]
fn hash_sql(sql: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in sql.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^ (h >> 33)
}

#[inline]
fn shard_index(sql_hash: u64) -> usize {
    (sql_hash as usize) & (SHARD_COUNT - 1)
}

fn global_cache() -> &'static GlobalWireCache {
    static CACHE: OnceLock<GlobalWireCache> = OnceLock::new();
    CACHE.get_or_init(GlobalWireCache::default)
}

/// Read a snapshot of the wire result cache counters and live memory usage.
pub fn wire_result_cache_stats() -> WireCacheStats {
    let c = global_cache();
    WireCacheStats {
        hits: c.hits.load(Ordering::Relaxed),
        misses: c.misses.load(Ordering::Relaxed),
        puts: c.puts.load(Ordering::Relaxed),
        evictions: c.evictions.load(Ordering::Relaxed),
        refused_bytes: c.refused_bytes.load(Ordering::Relaxed),
        bypassed: c.bypassed.load(Ordering::Relaxed),
        live_entries: c.total_entries.load(Ordering::Relaxed),
        live_bytes: c.total_bytes.load(Ordering::Relaxed),
    }
}

/// Clear all entries and reset counters on the wire result cache (for deterministic tests).
pub fn reset_wire_result_cache() {
    let c = global_cache();
    for shard in &c.shards {
        let mut guard = shard.entries.lock();
        guard.clear();
        shard.bloom_lo.store(0, Ordering::Release);
        shard.bloom_hi.store(0, Ordering::Release);
    }
    c.total_bytes.store(0, Ordering::Relaxed);
    c.total_entries.store(0, Ordering::Relaxed);
    c.reset_gen.fetch_add(1, Ordering::Release);
    c.hits.store(0, Ordering::Relaxed);
    c.misses.store(0, Ordering::Relaxed);
    c.puts.store(0, Ordering::Relaxed);
    c.evictions.store(0, Ordering::Relaxed);
    c.refused_bytes.store(0, Ordering::Relaxed);
    c.bypassed.store(0, Ordering::Relaxed);
}

const LOCAL_WIRE_CACHE_CAP: usize = 64;

/// Session-level isolation attributes shared between L1 (`LocalWireCache`) and
/// L2 (`WireCacheKey`).
#[derive(Debug, Clone, PartialEq, Eq)]
struct SessionCacheContext {
    engine_instance: u64,
    role: String,
    row_security: bool,
    search_path: Vec<String>,
    branch: String,
    wire_format: crate::session::scoped::WireFormatSettings,
}

fn session_cache_context(db: &EmbeddedDatabase, session_id: SessionId) -> Option<SessionCacheContext> {
    let Ok(session_lock) = db.session_manager.get_session(session_id) else {
        return None;
    };
    let (login_id, scoped, search_path) = {
        let s = session_lock.read();
        (s.login_identity.clone(), Arc::clone(&s.scoped), s.search_path.clone())
    };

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
    let branch = scoped.branch_name();
    let wire_format = scoped.wire_format();

    Some(SessionCacheContext {
        engine_instance: db.storage.instance_id(),
        role,
        row_security,
        search_path,
        branch,
        wire_format,
    })
}

#[inline]
pub(super) fn effective_result_cache_bounds(db: &EmbeddedDatabase, session_id: SessionId) -> Option<(usize, usize)> {
    let perf = &db.storage.config().performance;
    match db.session_result_cache_override(session_id) {
        Some(false) => None,
        Some(true) => {
            let max_total = if perf.result_cache_max_bytes == 0 {
                16 * 1024 * 1024
            } else {
                perf.result_cache_max_bytes
            };
            let max_entry = if perf.result_cache_max_entry_bytes == 0 {
                256 * 1024
            } else {
                perf.result_cache_max_entry_bytes
            };
            Some((max_total, max_entry.min(max_total)))
        }
        None => {
            if perf.result_cache_max_bytes == 0 || perf.result_cache_max_entry_bytes == 0 {
                None
            } else {
                Some((
                    perf.result_cache_max_bytes,
                    perf.result_cache_max_entry_bytes.min(perf.result_cache_max_bytes),
                ))
            }
        }
    }
}

#[inline]
fn is_session_and_sql_eligible(
    db: &EmbeddedDatabase,
    session_id: SessionId,
    txn_status: TransactionStatus,
    implicit_txn: bool,
    sql: &str,
) -> bool {
    effective_result_cache_bounds(db, session_id).is_some()
        && txn_status == TransactionStatus::Idle
        && !implicit_txn
        && !db.session_in_transaction(session_id)
        && !db.session_holds_temp_tables(session_id)
        && !db.has_effective_tenant_context()
        && !EmbeddedDatabase::is_wire_cache_unfit_sql(sql)
}

#[inline]
fn is_local_wire_eligible(
    db: &EmbeddedDatabase,
    session_id: SessionId,
    txn_status: TransactionStatus,
    implicit_txn: bool,
    sql: &str,
) -> bool {
    is_session_and_sql_eligible(db, session_id, txn_status, implicit_txn, sql) && !db.session_schema_active(session_id)
}

#[derive(Clone)]
struct LocalWireEntry {
    sql: String,
    rows: Arc<Vec<Tuple>>,
    schema: Arc<Schema>,
    bytes: usize,
    epoch: ResultCacheEpoch,
    context: SessionCacheContext,
}

/// Lock-free, connection-private L1 wire result cache (fronted by L2 [`GlobalWireCache`]).
pub(crate) struct LocalWireCache {
    entries: LruCache<u64, LocalWireEntry>,
    total_bytes: usize,
    reset_gen: u64,
}

impl Default for LocalWireCache {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalWireCache {
    pub(crate) fn new() -> Self {
        let cap = std::num::NonZeroUsize::new(LOCAL_WIRE_CACHE_CAP).unwrap_or(std::num::NonZeroUsize::MIN);
        Self {
            entries: LruCache::new(cap),
            total_bytes: 0,
            reset_gen: global_cache().reset_gen.load(Ordering::Acquire),
        }
    }

    pub(crate) fn clear(&mut self) {
        self.entries.clear();
        self.total_bytes = 0;
    }

    fn sync_reset_gen(&mut self) {
        let gen = global_cache().reset_gen.load(Ordering::Acquire);
        if self.reset_gen != gen {
            self.clear();
            self.reset_gen = gen;
        }
    }

    pub(crate) fn probe(
        &mut self,
        db: &EmbeddedDatabase,
        session_id: SessionId,
        txn_status: TransactionStatus,
        implicit_txn: bool,
        sql: &str,
    ) -> Option<(Arc<Vec<Tuple>>, Arc<Schema>)> {
        self.sync_reset_gen();
        if self.entries.is_empty() || !is_local_wire_eligible(db, session_id, txn_status, implicit_txn, sql) {
            return None;
        }

        let sql_hash = hash_sql(sql);
        let current_epoch = db.result_cache_epoch();
        {
            let entry = self.entries.peek(&sql_hash)?;
            if entry.epoch != current_epoch {
                self.clear();
                return None;
            }
            if entry.sql != sql {
                return None;
            }
        }

        let ctx = session_cache_context(db, session_id)?;
        let (rows, schema) = {
            let entry = self.entries.peek(&sql_hash)?;
            if entry.context != ctx {
                return None;
            }
            (Arc::clone(&entry.rows), Arc::clone(&entry.schema))
        };

        if db.privilege_precheck_for_session(session_id, sql).is_err() {
            return None;
        }
        if db.enforce_session_result_limits(session_id, &rows).is_err() {
            return None;
        }

        // Promote in LRU after all isolation and privilege checks pass.
        let _ = self.entries.get(&sql_hash);
        global_cache().hits.fetch_add(1, Ordering::Relaxed);
        Some((rows, schema))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn store_arc(
        &mut self,
        db: &EmbeddedDatabase,
        session_id: SessionId,
        txn_status: TransactionStatus,
        implicit_txn: bool,
        sql: &str,
        rows: &Arc<Vec<Tuple>>,
        schema: &Arc<Schema>,
        epoch_before: ResultCacheEpoch,
    ) {
        self.sync_reset_gen();
        if !is_local_wire_eligible(db, session_id, txn_status, implicit_txn, sql) {
            return;
        }
        if db.result_cache_epoch() != epoch_before {
            return;
        }
        let Some((max_total, max_entry)) = effective_result_cache_bounds(db, session_id) else {
            return;
        };
        let schema_overhead = schema.columns.len().saturating_mul(48);
        let approx =
            EmbeddedDatabase::approx_rows_bytes(rows, max_entry.saturating_add(1)).saturating_add(schema_overhead);
        if approx > max_entry {
            return;
        }
        let Some(ctx) = session_cache_context(db, session_id) else {
            return;
        };

        let sql_hash = hash_sql(sql);
        if let Some(prev) = self.entries.pop(&sql_hash) {
            self.total_bytes = self.total_bytes.saturating_sub(prev.bytes);
            if prev.epoch != epoch_before {
                self.clear();
            }
        }
        while self.total_bytes.saturating_add(approx) > max_total {
            let Some((_, removed)) = self.entries.pop_lru() else {
                break;
            };
            self.total_bytes = self.total_bytes.saturating_sub(removed.bytes);
        }
        if self.total_bytes.saturating_add(approx) > max_total {
            return;
        }
        self.total_bytes = self.total_bytes.saturating_add(approx);
        if let Some((_, evicted)) = self.entries.push(
            sql_hash,
            LocalWireEntry {
                sql: sql.to_string(),
                rows: Arc::clone(rows),
                schema: Arc::clone(schema),
                bytes: approx,
                epoch: epoch_before,
                context: ctx,
            },
        ) {
            self.total_bytes = self.total_bytes.saturating_sub(evicted.bytes);
        }
    }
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
    if !is_session_and_sql_eligible(db, session_id, txn_status, implicit_txn, sql) {
        global_cache().bypassed.fetch_add(1, Ordering::Relaxed);
        return None;
    }

    let Some(ctx) = session_cache_context(db, session_id) else {
        global_cache().bypassed.fetch_add(1, Ordering::Relaxed);
        return None;
    };

    Some(WireCacheKey {
        engine_instance: ctx.engine_instance,
        sql: sql.to_string(),
        role: ctx.role,
        row_security: ctx.row_security,
        search_path: ctx.search_path,
        branch: ctx.branch,
        datestyle: ctx.wire_format.datestyle,
        timezone: ctx.wire_format.timezone,
        intervalstyle: ctx.wire_format.intervalstyle,
        bytea_output: ctx.wire_format.bytea_output,
        extra_float_digits: ctx.wire_format.extra_float_digits,
        client_encoding: ctx.wire_format.client_encoding,
    })
}

/// Probe the wire result cache for `(db, session_id, sql)`.
#[allow(dead_code)]
pub(crate) fn probe(
    db: &EmbeddedDatabase,
    session_id: SessionId,
    txn_status: TransactionStatus,
    implicit_txn: bool,
    sql: &str,
) -> Option<(Arc<Vec<Tuple>>, Arc<Schema>)> {
    probe_with_epoch(db, session_id, txn_status, implicit_txn, sql).map(|(rows, schema, _)| (rows, schema))
}

fn probe_with_epoch(
    db: &EmbeddedDatabase,
    session_id: SessionId,
    txn_status: TransactionStatus,
    implicit_txn: bool,
    sql: &str,
) -> Option<(Arc<Vec<Tuple>>, Arc<Schema>, ResultCacheEpoch)> {
    if !is_session_and_sql_eligible(db, session_id, txn_status, implicit_txn, sql) {
        global_cache().bypassed.fetch_add(1, Ordering::Relaxed);
        return None;
    }

    let sql_hash = hash_sql(sql);
    let c = global_cache();
    let shard = c.shards.get(shard_index(sql_hash))?;
    // Lock-free fast miss before taking any session lock or allocating a WireCacheKey.
    if !shard.bloom_contains(sql_hash) {
        c.misses.fetch_add(1, Ordering::Relaxed);
        return None;
    }

    let key = build_key_if_eligible(db, session_id, txn_status, implicit_txn, sql)?;
    let current_epoch = db.result_cache_epoch();

    let hit = {
        let mut guard = shard.entries.lock();
        match guard.get(&key).cloned() {
            Some(entry) if entry.epoch == current_epoch => Some((entry.rows, entry.schema, entry.epoch)),
            Some(_) => {
                if let Some(stale) = guard.pop(&key) {
                    c.total_bytes.fetch_sub(stale.bytes, Ordering::Relaxed);
                    c.total_entries.fetch_sub(1, Ordering::Relaxed);
                    shard.rebuild_bloom(&guard);
                }
                None
            }
            None => None,
        }
    };

    let Some((rows, schema, epoch)) = hit else {
        c.misses.fetch_add(1, Ordering::Relaxed);
        return None;
    };

    if db.privilege_precheck_for_session(session_id, sql).is_err() {
        c.misses.fetch_add(1, Ordering::Relaxed);
        return None;
    }
    if db.enforce_session_result_limits(session_id, &rows).is_err() {
        c.misses.fetch_add(1, Ordering::Relaxed);
        return None;
    }

    c.hits.fetch_add(1, Ordering::Relaxed);
    Some((rows, schema, epoch))
}

/// Probe the connection-private L1 [`LocalWireCache`] first, falling back to the
/// global L2 wire cache (and populating L1 on an L2 hit).
pub(crate) fn probe_with_local(
    local: &mut LocalWireCache,
    db: &EmbeddedDatabase,
    session_id: SessionId,
    txn_status: TransactionStatus,
    implicit_txn: bool,
    sql: &str,
) -> Option<(Arc<Vec<Tuple>>, Arc<Schema>)> {
    if let Some(hit) = local.probe(db, session_id, txn_status, implicit_txn, sql) {
        return Some(hit);
    }
    let (rows, schema, epoch) = probe_with_epoch(db, session_id, txn_status, implicit_txn, sql)?;
    local.store_arc(db, session_id, txn_status, implicit_txn, sql, &rows, &schema, epoch);
    Some((rows, schema))
}

fn evict_victim_across_shards(c: &GlobalWireCache, skip_idx: usize) -> bool {
    for step in 0..SHARD_COUNT {
        let idx = (c.evict_cursor.fetch_add(1, Ordering::Relaxed) + step) & (SHARD_COUNT - 1);
        if idx == skip_idx {
            continue;
        }
        if let Some(shard) = c.shards.get(idx) {
            if let Some(mut guard) = shard.entries.try_lock() {
                if let Some((_, removed)) = guard.pop_lru() {
                    c.total_bytes.fetch_sub(removed.bytes, Ordering::Relaxed);
                    c.total_entries.fetch_sub(1, Ordering::Relaxed);
                    c.evictions.fetch_add(1, Ordering::Relaxed);
                    shard.rebuild_bloom(&guard);
                    return true;
                }
            }
        }
    }
    false
}

/// Publish `(rows, schema)` into the wire result cache if still valid at `epoch_before`
/// and within configured byte bounds.
#[allow(clippy::too_many_arguments, dead_code)]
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
    store_arc_global(
        db,
        session_id,
        txn_status,
        implicit_txn,
        sql,
        Arc::new(rows.to_vec()),
        schema,
        epoch_before,
    );
}

/// Publish `(rows, schema)` into both the connection-private L1 [`LocalWireCache`]
/// and the global L2 wire result cache, sharing the same `Arc<Vec<Tuple>>`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn store_with_local(
    local: &mut LocalWireCache,
    db: &EmbeddedDatabase,
    session_id: SessionId,
    txn_status: TransactionStatus,
    implicit_txn: bool,
    sql: &str,
    rows: Arc<Vec<Tuple>>,
    schema: &Arc<Schema>,
    epoch_before: ResultCacheEpoch,
) {
    local.store_arc(
        db,
        session_id,
        txn_status,
        implicit_txn,
        sql,
        &rows,
        schema,
        epoch_before,
    );
    store_arc_global(
        db,
        session_id,
        txn_status,
        implicit_txn,
        sql,
        rows,
        schema,
        epoch_before,
    );
}

#[allow(clippy::too_many_arguments)]
fn store_arc_global(
    db: &EmbeddedDatabase,
    session_id: SessionId,
    txn_status: TransactionStatus,
    implicit_txn: bool,
    sql: &str,
    rows: Arc<Vec<Tuple>>,
    schema: &Arc<Schema>,
    epoch_before: ResultCacheEpoch,
) {
    let Some(key) = build_key_if_eligible(db, session_id, txn_status, implicit_txn, sql) else {
        return;
    };
    if db.result_cache_epoch() != epoch_before {
        return;
    }
    let Some((max_total, max_entry)) = effective_result_cache_bounds(db, session_id) else {
        return;
    };

    let c = global_cache();
    let schema_overhead = schema.columns.len().saturating_mul(48);
    let approx =
        EmbeddedDatabase::approx_rows_bytes(&rows, max_entry.saturating_add(1)).saturating_add(schema_overhead);
    if approx > max_entry {
        c.refused_bytes.fetch_add(1, Ordering::Relaxed);
        return;
    }

    let sql_hash = hash_sql(sql);
    let idx = shard_index(sql_hash);
    let Some(shard) = c.shards.get(idx) else {
        return;
    };

    let entry = WireCacheEntry {
        rows,
        schema: Arc::clone(schema),
        bytes: approx,
        epoch: epoch_before,
        sql_hash,
    };

    let mut guard = shard.entries.lock();
    if let Some(prev) = guard.pop(&key) {
        c.total_bytes.fetch_sub(prev.bytes, Ordering::Relaxed);
        c.total_entries.fetch_sub(1, Ordering::Relaxed);
    }

    while c.total_bytes.load(Ordering::Relaxed).saturating_add(approx) > max_total
        || c.total_entries.load(Ordering::Relaxed) >= MAX_CACHE_ENTRIES
    {
        if let Some((_, removed)) = guard.pop_lru() {
            c.total_bytes.fetch_sub(removed.bytes, Ordering::Relaxed);
            c.total_entries.fetch_sub(1, Ordering::Relaxed);
            c.evictions.fetch_add(1, Ordering::Relaxed);
            shard.rebuild_bloom(&guard);
            continue;
        }
        drop(guard);
        if !evict_victim_across_shards(c, idx) {
            c.refused_bytes.fetch_add(1, Ordering::Relaxed);
            return;
        }
        guard = shard.entries.lock();
        if let Some(prev) = guard.pop(&key) {
            c.total_bytes.fetch_sub(prev.bytes, Ordering::Relaxed);
            c.total_entries.fetch_sub(1, Ordering::Relaxed);
        }
    }

    if c.total_bytes.load(Ordering::Relaxed).saturating_add(approx) > max_total {
        c.refused_bytes.fetch_add(1, Ordering::Relaxed);
        return;
    }

    c.total_bytes.fetch_add(approx, Ordering::Relaxed);
    c.total_entries.fetch_add(1, Ordering::Relaxed);
    guard.put(key, entry);
    shard.bloom_add(sql_hash);
    c.puts.fetch_add(1, Ordering::Relaxed);
}
