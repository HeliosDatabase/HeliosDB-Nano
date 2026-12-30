//! Row-Level Result Cache
//!
//! High-performance sharded LRU cache for frequently accessed rows with:
//! - Configurable TTL (time-to-live) per entry
//! - Interned `(table_id: u32, row_id: u64)` `Copy` keys (zero per-entry `String` heap alloc)
//! - Compact packed `RowFormatV2` `Arc<[u8]>` storage + zero-copy `get_projected`
//! - Strict byte-budget enforcement (`MemoryBudget`) and immediate `evict_table` reclamation
//! - Cache hit/miss/byte statistics

use crate::Tuple;
use std::sync::Arc;

use lru::LruCache;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

const COARSE_CLOCK_TTL_THRESHOLD: Duration = Duration::from_millis(250);
const COARSE_CLOCK_TICK: Duration = Duration::from_millis(50);
const ROW_CACHE_ENTRY_OVERHEAD_BYTES: usize = 96;

static COARSE_EPOCH: OnceLock<Instant> = OnceLock::new();
static COARSE_MS: AtomicU64 = AtomicU64::new(0);
static COARSE_TICKER_STARTED: OnceLock<()> = OnceLock::new();

#[inline]
fn coarse_elapsed_ms() -> u64 {
    let epoch = COARSE_EPOCH.get_or_init(Instant::now);
    epoch.elapsed().as_millis().min(u128::from(u64::MAX)) as u64
}

fn ensure_coarse_ticker() {
    let _ = COARSE_EPOCH.get_or_init(Instant::now);
    COARSE_TICKER_STARTED.get_or_init(|| {
        let _ = std::thread::Builder::new()
            .name("hdb-coarse-clock".to_string())
            .spawn(|| loop {
                std::thread::sleep(COARSE_CLOCK_TICK);
                COARSE_MS.store(coarse_elapsed_ms(), Ordering::Relaxed);
            });
    });
}

#[inline]
fn refresh_coarse_ms() -> u64 {
    ensure_coarse_ticker();
    let now_ms = coarse_elapsed_ms();
    COARSE_MS.store(now_ms, Ordering::Relaxed);
    now_ms
}

#[inline]
fn read_coarse_ms() -> u64 {
    COARSE_MS.load(Ordering::Relaxed)
}

#[derive(Debug, Clone, Copy)]
enum ExpiryClock {
    CoarseMs { expires_at_ms: u64 },
    Exact { cached_at: Instant, ttl: Duration },
}

/// Compact `Copy` cache key using an interned `table_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RowCacheKey {
    /// Interned table identifier
    pub table_id: u32,
    /// Row ID
    pub row_id: u64,
}

impl RowCacheKey {
    /// Create a new compact cache key
    #[inline]
    pub const fn new(table_id: u32, row_id: u64) -> Self {
        Self { table_id, row_id }
    }
}

#[derive(Debug, Clone)]
struct TableMeta {
    id: u32,
    epoch: Arc<AtomicU64>,
}

/// Cached row entry with compact packed bytes and invalidation epoch metadata
#[derive(Debug, Clone)]
struct CachedRow {
    packed: Arc<[u8]>,
    table_epoch_ref: Arc<AtomicU64>,
    table_epoch: u64,
    expiry: ExpiryClock,
    access_count: u64,
}

impl CachedRow {
    fn from_packed(
        packed: Arc<[u8]>,
        ttl: Duration,
        table_epoch_ref: Arc<AtomicU64>,
        table_epoch: u64,
    ) -> Self {
        let expiry = if ttl >= COARSE_CLOCK_TTL_THRESHOLD {
            let now_ms = refresh_coarse_ms();
            let ttl_ms = ttl.as_millis().min(u128::from(u64::MAX)) as u64;
            ExpiryClock::CoarseMs {
                expires_at_ms: now_ms.saturating_add(ttl_ms),
            }
        } else {
            ExpiryClock::Exact {
                cached_at: Instant::now(),
                ttl,
            }
        };
        Self {
            packed,
            table_epoch_ref,
            table_epoch,
            expiry,
            access_count: 1,
        }
    }

    #[inline]
    fn approx_bytes(&self) -> usize {
        ROW_CACHE_ENTRY_OVERHEAD_BYTES.saturating_add(self.packed.len())
    }

    #[inline]
    fn is_epoch_stale(&self) -> bool {
        self.table_epoch_ref.load(Ordering::Acquire) != self.table_epoch
    }

    #[inline]
    fn is_expired(&self) -> bool {
        match self.expiry {
            ExpiryClock::CoarseMs { expires_at_ms } => read_coarse_ms() > expires_at_ms,
            ExpiryClock::Exact { cached_at, ttl } => cached_at.elapsed() > ttl,
        }
    }

    #[inline]
    fn decode_tuple(&self, row_id: u64) -> Option<Tuple> {
        let mut tuple = super::row_format_v2::decode_row_auto(&self.packed).ok()?;
        tuple.row_id = Some(row_id);
        Some(tuple)
    }

    fn access(&mut self, row_id: u64) -> Option<Arc<Tuple>> {
        self.access_count += 1;
        self.decode_tuple(row_id).map(Arc::new)
    }
}

#[inline]
fn encode_packed_row(tuple: &Tuple) -> Option<Arc<[u8]>> {
    let bytes = if tuple.values.len() <= usize::from(u16::MAX) {
        super::row_format_v2::encode_tuple_v2(tuple).ok()?
    } else {
        bincode::serialize(tuple).ok()?
    };
    Some(Arc::from(bytes.into_boxed_slice()))
}

/// Row cache statistics
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RowCacheStats {
    /// Total cache lookups
    pub lookups: u64,
    /// Cache hits (found and not expired)
    pub hits: u64,
    /// Cache misses (not found)
    pub misses: u64,
    /// Expired entries encountered
    pub expirations: u64,
    /// Entries evicted due to capacity or byte budget
    pub evictions: u64,
    /// Total entries inserted
    pub inserts: u64,
    /// Total invalidations
    pub invalidations: u64,
    /// Current entry count
    pub current_entries: u64,
    /// Peak entry count
    pub peak_entries: u64,
    /// Current tracked memory footprint (bytes)
    pub current_bytes: u64,
    /// Peak tracked memory footprint (bytes)
    pub peak_bytes: u64,
}

impl RowCacheStats {
    /// Calculate hit rate (0.0 to 1.0)
    pub fn hit_rate(&self) -> f64 {
        if self.lookups == 0 {
            0.0
        } else {
            self.hits as f64 / self.lookups as f64
        }
    }

    /// Calculate miss rate (0.0 to 1.0)
    pub fn miss_rate(&self) -> f64 {
        1.0 - self.hit_rate()
    }
}

/// Row cache configuration
#[derive(Debug, Clone)]
pub struct RowCacheConfig {
    /// Maximum number of entries in the cache
    pub max_entries: usize,
    /// Optional total byte budget across all shards
    pub max_bytes: Option<usize>,
    /// Default TTL for cached entries
    pub default_ttl: Duration,
    /// Minimum TTL (for frequently updated tables)
    pub min_ttl: Duration,
    /// Maximum TTL (for stable tables)
    pub max_ttl: Duration,
    /// Whether to enable the cache
    pub enabled: bool,
}

impl Default for RowCacheConfig {
    fn default() -> Self {
        Self {
            max_entries: 65_536,
            max_bytes: None,
            default_ttl: Duration::from_secs(60),
            min_ttl: Duration::from_secs(5),
            max_ttl: Duration::from_secs(300),
            enabled: true,
        }
    }
}

impl RowCache {
    /// Compute dynamic row cache capacity from configured storage cache size (bytes).
    pub fn max_entries_for_cache_size(cache_size_bytes: usize) -> usize {
        (cache_size_bytes / 256).clamp(1_024, 2_097_152)
    }

    /// Create a row cache sized from `config.storage.cache_size` (using the partitioned
    /// 12% row-cache slice when constructed without a full `MemoryBudget`).
    pub fn for_cache_size(cache_size_bytes: usize) -> Self {
        let budget_bytes = (cache_size_bytes.saturating_mul(12) / 100).max(64 * 1024);
        Self::with_config(RowCacheConfig {
            max_entries: Self::max_entries_for_cache_size(budget_bytes),
            max_bytes: Some(budget_bytes),
            ..Default::default()
        })
    }

    /// Create a row cache bound to a partitioned `MemoryBudget`.
    pub(crate) fn with_budget(
        max_bytes: usize,
        budget: Arc<super::memory_budget::MemoryBudget>,
    ) -> Self {
        let config = RowCacheConfig {
            max_entries: Self::max_entries_for_cache_size(max_bytes),
            max_bytes: Some(max_bytes),
            ..Default::default()
        };
        let mut cache = Self::with_config(config);
        cache.budget = Some(budget);
        cache
    }
}

/// Number of independent LRU shards (R-D3). Power of two so the shard index is
/// a mask.
const ROW_CACHE_SHARDS: usize = 64;

#[repr(align(128))]
struct CacheShard {
    cache: RwLock<LruCache<RowCacheKey, CachedRow>>,
    invalidations: AtomicU64,
    lookups: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    expirations: AtomicU64,
    inserts: AtomicU64,
    evictions: AtomicU64,
    stat_invalidations: AtomicU64,
    live_entries: AtomicU64,
    live_bytes: AtomicUsize,
}

/// What a reader captures BEFORE it reads a row from storage, so that it caches
/// the row afterwards only if nothing invalidated it in between
/// ([`RowCache::put_if_ticket`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowCacheFillTicket {
    generation: u64,
    invalidations: u64,
    table_epoch: u64,
}

/// High-performance sharded row cache with LRU eviction, byte bounds, and TTL.
pub struct RowCache {
    shards: Box<[CacheShard]>,
    shard_mask: usize,
    tables: dashmap::DashMap<String, TableMeta>,
    next_table_id: AtomicU32,
    hot_tables: RwLock<HashSet<String>>,
    hot_tables_last_reset: RwLock<Instant>,
    config: RowCacheConfig,
    stat_peak_entries: AtomicU64,
    total_bytes: AtomicUsize,
    stat_peak_bytes: AtomicU64,
    ever_inserted: AtomicBool,
    budget: Option<Arc<super::memory_budget::MemoryBudget>>,
}

impl RowCache {
    /// Create a new row cache with default configuration
    pub fn new() -> Self {
        Self::with_config(RowCacheConfig::default())
    }

    /// Create a row cache with custom configuration
    pub fn with_config(config: RowCacheConfig) -> Self {
        let num_shards = if config.max_entries >= ROW_CACHE_SHARDS {
            ROW_CACHE_SHARDS
        } else {
            1
        };
        let per_shard = (config.max_entries / num_shards).max(1);
        let per_shard = NonZeroUsize::new(per_shard).unwrap_or(NonZeroUsize::MIN);
        let shards = (0..num_shards)
            .map(|_| CacheShard {
                cache: RwLock::new(LruCache::new(per_shard)),
                invalidations: AtomicU64::new(0),
                lookups: AtomicU64::new(0),
                hits: AtomicU64::new(0),
                misses: AtomicU64::new(0),
                expirations: AtomicU64::new(0),
                inserts: AtomicU64::new(0),
                evictions: AtomicU64::new(0),
                stat_invalidations: AtomicU64::new(0),
                live_entries: AtomicU64::new(0),
                live_bytes: AtomicUsize::new(0),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();

        Self {
            shards,
            shard_mask: num_shards - 1,
            tables: dashmap::DashMap::new(),
            next_table_id: AtomicU32::new(1),
            hot_tables: RwLock::new(HashSet::new()),
            hot_tables_last_reset: RwLock::new(Instant::now()),
            config,
            stat_peak_entries: AtomicU64::new(0),
            total_bytes: AtomicUsize::new(0),
            stat_peak_bytes: AtomicU64::new(0),
            ever_inserted: AtomicBool::new(false),
            budget: None,
        }
    }

    #[inline]
    fn lookup_table_meta(&self, table: &str) -> Option<(u32, Arc<AtomicU64>)> {
        self.tables
            .get(table)
            .map(|entry| (entry.id, Arc::clone(&entry.epoch)))
    }

    #[inline]
    fn intern_table_meta(&self, table: &str) -> (u32, Arc<AtomicU64>) {
        if let Some(existing) = self.tables.get(table) {
            return (existing.id, Arc::clone(&existing.epoch));
        }
        let meta = self
            .tables
            .entry(table.to_string())
            .or_insert_with(|| TableMeta {
                id: self.next_table_id.fetch_add(1, Ordering::Relaxed),
                epoch: Arc::new(AtomicU64::new(0)),
            });
        (meta.id, Arc::clone(&meta.epoch))
    }

    #[inline]
    fn shard_for_id(&self, table_id: u32, row_id: u64) -> &CacheShard {
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        h ^= u64::from(table_id);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
        h ^= row_id;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
        let Some(shard) = self.shards.get((h as usize) & self.shard_mask) else {
            unreachable!("private cache geometry invariant");
        };
        shard
    }

    #[inline]
    fn record_peak_bytes(&self, cur: usize) {
        let cur_u64 = cur as u64;
        let mut peak = self.stat_peak_bytes.load(Ordering::Relaxed);
        while cur_u64 > peak {
            match self.stat_peak_bytes.compare_exchange_weak(
                peak,
                cur_u64,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => peak = actual,
            }
        }
    }

    #[inline]
    fn try_reserve_total_bytes(&self, bytes: usize, max_total: usize) -> std::result::Result<usize, usize> {
        let mut cur = self.total_bytes.load(Ordering::Acquire);
        loop {
            let Some(next) = cur.checked_add(bytes).filter(|&n| n <= max_total) else {
                return Err(cur);
            };
            match self
                .total_bytes
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Ok(next),
                Err(actual) => cur = actual,
            }
        }
    }

    #[inline]
    fn record_bytes_delta(&self, shard: &CacheShard, added: usize, removed: usize) {
        if added > removed {
            let delta = added - removed;
            shard.live_bytes.fetch_add(delta, Ordering::Relaxed);
            let cur = self.total_bytes.fetch_add(delta, Ordering::Relaxed) + delta;
            self.record_peak_bytes(cur);
        } else if removed > added {
            let delta = removed - added;
            sub_atomic_saturating(&shard.live_bytes, delta);
            sub_atomic_saturating(&self.total_bytes, delta);
        }
        if let Some(ref b) = self.budget {
            b.record_row_cache_delta(added, removed);
        }
    }

    fn total_len(&self) -> u64 {
        self.shards.iter().map(|s| s.cache.read().len() as u64).sum()
    }

    #[inline]
    fn record_peak_for_shard(&self, shard_after: usize) {
        let est = (shard_after as u64).saturating_mul(self.shards.len() as u64);
        if est <= self.stat_peak_entries.load(Ordering::Relaxed) {
            return;
        }
        let cur: u64 = self.shards.iter().map(|s| s.live_entries.load(Ordering::Relaxed)).sum();
        let mut peak = self.stat_peak_entries.load(Ordering::Relaxed);
        while cur > peak {
            match self
                .stat_peak_entries
                .compare_exchange_weak(peak, cur, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(observed) => peak = observed,
            }
        }
    }

    /// Create a row cache with specified entry capacity
    pub fn with_capacity(max_entries: usize) -> Self {
        Self::with_config(RowCacheConfig {
            max_entries,
            ..Default::default()
        })
    }

    /// Get a cached row by key as an owned `Tuple`.
    pub fn get(&self, table: &str, row_id: u64) -> Option<Tuple> {
        self.get_with(table, row_id, |entry| entry.decode_tuple(row_id))
    }

    /// Get a shared `Arc` handle to a cached row by key.
    pub fn get_arc(&self, table: &str, row_id: u64) -> Option<Arc<Tuple>> {
        self.get_with(table, row_id, |entry| entry.decode_tuple(row_id).map(Arc::new))
    }

    /// Zero-copy decode ONLY the sorted `columns` from a cached row without
    /// materializing unrequested columns.
    pub(crate) fn get_projected(
        &self,
        table: &str,
        row_id: u64,
        columns: &[usize],
        total_cols: usize,
        missing: Option<&super::row_shape::MissingValues>,
    ) -> Option<Tuple> {
        self.get_with(table, row_id, |entry| {
            let mut tuple =
                super::prefix_decode::decode_tuple_columns(&entry.packed, columns, total_cols, missing).ok()?;
            tuple.row_id = Some(row_id);
            Some(tuple)
        })
    }

    fn get_with<R>(&self, table: &str, row_id: u64, decode: impl FnOnce(&CachedRow) -> Option<R>) -> Option<R> {
        if !self.config.enabled {
            return None;
        }
        let (table_id, _) = self.lookup_table_meta(table)?;
        let key = RowCacheKey::new(table_id, row_id);
        let shard_ref = self.shard_for_id(table_id, row_id);
        shard_ref.lookups.fetch_add(1, Ordering::Relaxed);
        if !self.ever_inserted.load(Ordering::Acquire) {
            shard_ref.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }

        static LEGACY: once_cell::sync::Lazy<bool> =
            once_cell::sync::Lazy::new(|| std::env::var("HELIOS_ROWCACHE_LEGACY").is_ok());
        let shard = &shard_ref.cache;
        if *LEGACY {
            let mut cache = shard.write();
            if let Some(entry) = cache.get_mut(&key) {
                if entry.is_epoch_stale() {
                    if let Some(popped) = cache.pop(&key) {
                        shard_ref.live_entries.fetch_sub(1, Ordering::Relaxed);
                        self.record_bytes_delta(shard_ref, 0, popped.approx_bytes());
                    }
                    shard_ref.stat_invalidations.fetch_add(1, Ordering::Relaxed);
                    shard_ref.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
                if entry.is_expired() {
                    if let Some(popped) = cache.pop(&key) {
                        shard_ref.live_entries.fetch_sub(1, Ordering::Relaxed);
                        self.record_bytes_delta(shard_ref, 0, popped.approx_bytes());
                    }
                    shard_ref.expirations.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
                entry.access_count += 1;
                if let Some(decoded) = decode(entry) {
                    shard_ref.hits.fetch_add(1, Ordering::Relaxed);
                    return Some(decoded);
                }
                shard_ref.misses.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            shard_ref.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }

        {
            let cache = shard.read();
            match cache.peek(&key) {
                Some(entry) if !entry.is_epoch_stale() && !entry.is_expired() => {
                    if let Some(decoded) = decode(entry) {
                        shard_ref.hits.fetch_add(1, Ordering::Relaxed);
                        return Some(decoded);
                    }
                    shard_ref.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
                Some(_) => {}
                None => {
                    shard_ref.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
            }
        }

        let mut cache = shard.write();
        if let Some(entry) = cache.peek(&key) {
            if entry.is_epoch_stale() {
                if let Some(popped) = cache.pop(&key) {
                    shard_ref.live_entries.fetch_sub(1, Ordering::Relaxed);
                    self.record_bytes_delta(shard_ref, 0, popped.approx_bytes());
                }
                shard_ref.stat_invalidations.fetch_add(1, Ordering::Relaxed);
                shard_ref.misses.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            if entry.is_expired() {
                if let Some(popped) = cache.pop(&key) {
                    shard_ref.live_entries.fetch_sub(1, Ordering::Relaxed);
                    self.record_bytes_delta(shard_ref, 0, popped.approx_bytes());
                }
                shard_ref.expirations.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            if let Some(decoded) = decode(entry) {
                shard_ref.hits.fetch_add(1, Ordering::Relaxed);
                return Some(decoded);
            }
        }
        shard_ref.misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    /// Insert a row into the cache.
    pub fn put(&self, table: &str, row_id: u64, tuple: Tuple) {
        self.put_arc(table, row_id, Arc::new(tuple));
    }

    /// Insert an already-shared row into the cache.
    pub fn put_arc(&self, table: &str, row_id: u64, tuple: Arc<Tuple>) {
        self.put_arc_checked(table, row_id, tuple, None, None, None);
    }

    /// Publish a fetched row only if its storage generation is still current.
    pub fn put_if_generation(
        &self,
        table: &str,
        row_id: u64,
        tuple: Tuple,
        generation: &AtomicU64,
        expected_generation: u64,
    ) -> bool {
        self.put_arc_if_generation(table, row_id, Arc::new(tuple), generation, expected_generation)
    }

    /// Shared-tuple variant of [`Self::put_if_generation`].
    pub fn put_arc_if_generation(
        &self,
        table: &str,
        row_id: u64,
        tuple: Arc<Tuple>,
        generation: &AtomicU64,
        expected_generation: u64,
    ) -> bool {
        self.put_arc_checked(
            table,
            row_id,
            tuple,
            Some((generation, expected_generation)),
            None,
            None,
        )
    }

    /// Capture invalidation fences BEFORE reading `(table, row_id)` from storage.
    pub fn fill_ticket(&self, table: &str, row_id: u64, generation: &AtomicU64) -> RowCacheFillTicket {
        let (table_id, epoch_ref) = self.intern_table_meta(table);
        let table_epoch = epoch_ref.load(Ordering::Acquire);
        RowCacheFillTicket {
            generation: generation.load(Ordering::Acquire),
            invalidations: self.shard_for_id(table_id, row_id).invalidations.load(Ordering::Acquire),
            table_epoch,
        }
    }

    /// Cache a row read from storage only if its fill ticket is still valid.
    pub fn put_if_ticket(
        &self,
        table: &str,
        row_id: u64,
        tuple: Tuple,
        generation: &AtomicU64,
        ticket: RowCacheFillTicket,
    ) -> bool {
        self.put_arc_if_ticket(table, row_id, Arc::new(tuple), generation, ticket)
    }

    /// Shared-tuple variant of [`Self::put_if_ticket`].
    pub fn put_arc_if_ticket(
        &self,
        table: &str,
        row_id: u64,
        tuple: Arc<Tuple>,
        generation: &AtomicU64,
        ticket: RowCacheFillTicket,
    ) -> bool {
        self.put_arc_checked(
            table,
            row_id,
            tuple,
            Some((generation, ticket.generation)),
            Some(ticket.invalidations),
            Some(ticket.table_epoch),
        )
    }

    fn evict_other_shards_for_budget(
        &self,
        current_shard: &CacheShard,
        start_hint: usize,
        bytes_needed: usize,
    ) -> usize {
        if bytes_needed == 0 || self.shards.len() <= 1 {
            return 0;
        }
        let mut freed = 0usize;
        for offset in 0..self.shards.len() {
            let idx = start_hint.wrapping_add(offset) & self.shard_mask;
            let Some(other) = self.shards.get(idx) else {
                continue;
            };
            if std::ptr::eq(other, current_shard) {
                continue;
            }
            let Some(mut other_cache) = other.cache.try_write() else {
                continue;
            };
            let mut other_removed_bytes = 0usize;
            let mut other_removed_entries = 0u64;
            while freed.saturating_add(other_removed_bytes) < bytes_needed {
                let Some((_, victim)) = other_cache.pop_lru() else {
                    break;
                };
                other_removed_bytes = other_removed_bytes.saturating_add(victim.approx_bytes());
                other_removed_entries += 1;
            }
            if other_removed_entries > 0 {
                other.live_entries.fetch_sub(other_removed_entries, Ordering::Relaxed);
                other.evictions.fetch_add(other_removed_entries, Ordering::Relaxed);
                self.record_bytes_delta(other, 0, other_removed_bytes);
                freed = freed.saturating_add(other_removed_bytes);
            }
            if freed >= bytes_needed {
                break;
            }
        }
        freed
    }

    fn insert_into_shard_with_bounds(
        &self,
        shard: &CacheShard,
        cache: &mut LruCache<RowCacheKey, CachedRow>,
        key: RowCacheKey,
        entry: CachedRow,
        per_shard_cap: usize,
    ) -> (bool, u64, usize) {
        let new_bytes = entry.approx_bytes();
        let mut removed_bytes = 0usize;
        let mut removed_count = 0u64;
        let mut evicted_count = 0u64;

        if let Some(prev) = cache.pop(&key) {
            removed_bytes = removed_bytes.saturating_add(prev.approx_bytes());
            removed_count += 1;
        }

        if let Some(max_total) = self.config.max_bytes {
            let per_shard_bytes = if max_total == 0 {
                0
            } else {
                (max_total / self.shards.len()).max(16_384).min(max_total)
            };
            if new_bytes > max_total || new_bytes > per_shard_bytes {
                if removed_count > 0 {
                    shard.live_entries.fetch_sub(removed_count, Ordering::Relaxed);
                }
                if removed_bytes > 0 {
                    self.record_bytes_delta(shard, 0, removed_bytes);
                }
                return (false, 0, cache.len());
            }

            loop {
                let shard_used = shard.live_bytes.load(Ordering::Relaxed).saturating_sub(removed_bytes);
                let total_used = self.total_bytes.load(Ordering::Relaxed).saturating_sub(removed_bytes);
                let over_bytes = shard_used.saturating_add(new_bytes) > per_shard_bytes
                    || total_used.saturating_add(new_bytes) > max_total;
                let over_entries = cache.len() >= per_shard_cap;
                if !over_bytes && !over_entries {
                    break;
                }
                let Some((_, victim)) = cache.pop_lru() else {
                    break;
                };
                removed_bytes = removed_bytes.saturating_add(victim.approx_bytes());
                removed_count += 1;
                evicted_count += 1;
            }

            if removed_count > 0 {
                shard.live_entries.fetch_sub(removed_count, Ordering::Relaxed);
            }
            if removed_bytes > 0 {
                self.record_bytes_delta(shard, 0, removed_bytes);
            }

            if shard.live_bytes.load(Ordering::Relaxed).saturating_add(new_bytes) > per_shard_bytes
                || cache.len() >= per_shard_cap
            {
                return (false, evicted_count, cache.len());
            }

            let mut reserved_total = self.try_reserve_total_bytes(new_bytes, max_total);
            if let Err(mut cur_total) = reserved_total {
                for _ in 0..2 {
                    let needed = cur_total.saturating_add(new_bytes).saturating_sub(max_total);
                    let freed = self.evict_other_shards_for_budget(shard, key.row_id as usize, needed);
                    match self.try_reserve_total_bytes(new_bytes, max_total) {
                        Ok(after) => {
                            reserved_total = Ok(after);
                            break;
                        }
                        Err(actual) => {
                            reserved_total = Err(actual);
                            cur_total = actual;
                            if freed == 0 {
                                break;
                            }
                        }
                    }
                }
            }
            let Ok(new_total) = reserved_total else {
                return (false, evicted_count, cache.len());
            };

            cache.put(key, entry);
            let after_len = cache.len();
            shard.live_entries.fetch_add(1, Ordering::Relaxed);
            shard.live_bytes.fetch_add(new_bytes, Ordering::Relaxed);
            self.record_peak_bytes(new_total);
            if let Some(ref b) = self.budget {
                b.record_row_cache_delta(new_bytes, 0);
            }
            return (true, evicted_count, after_len);
        } else if cache.len() >= per_shard_cap {
            if let Some((_, victim)) = cache.pop_lru() {
                removed_bytes = removed_bytes.saturating_add(victim.approx_bytes());
                removed_count += 1;
                evicted_count += 1;
            }
        }

        cache.put(key, entry);
        let after_len = cache.len();

        if removed_count == 0 {
            shard.live_entries.fetch_add(1, Ordering::Relaxed);
        } else if removed_count > 1 {
            shard.live_entries.fetch_sub(removed_count - 1, Ordering::Relaxed);
        }
        self.record_bytes_delta(shard, new_bytes, removed_bytes);
        (true, evicted_count, after_len)
    }

    fn put_arc_checked(
        &self,
        table: &str,
        row_id: u64,
        tuple: Arc<Tuple>,
        generation: Option<(&AtomicU64, u64)>,
        invalidations: Option<u64>,
        expected_table_epoch: Option<u64>,
    ) -> bool {
        if !self.config.enabled {
            return false;
        }
        let Some(packed) = encode_packed_row(&tuple) else {
            return false;
        };

        let (table_id, epoch_ref) = self.intern_table_meta(table);
        let key = RowCacheKey::new(table_id, row_id);
        let ttl = self.get_ttl_for_table(table);
        let per_shard_cap = (self.config.max_entries / self.shards.len()).max(1);
        let shard = self.shard_for_id(table_id, row_id);
        if !self.ever_inserted.load(Ordering::Relaxed) {
            self.ever_inserted.store(true, Ordering::Release);
        }

        let (inserted, evicted_count, after_len) = {
            let mut cache = shard.cache.write();
            if let Some((current, expected)) = generation {
                if current.load(Ordering::Acquire) != expected {
                    return false;
                }
            }
            if let Some(expected) = invalidations {
                if shard.invalidations.load(Ordering::Acquire) != expected {
                    return false;
                }
            }
            let cur_epoch = epoch_ref.load(Ordering::Acquire);
            if let Some(expected_ep) = expected_table_epoch {
                if cur_epoch != expected_ep {
                    return false;
                }
            }
            let entry = CachedRow::from_packed(packed, ttl, Arc::clone(&epoch_ref), cur_epoch);
            self.insert_into_shard_with_bounds(shard, &mut cache, key, entry, per_shard_cap)
        };

        if inserted {
            self.record_peak_for_shard(after_len);
            shard.inserts.fetch_add(1, Ordering::Relaxed);
        }
        if evicted_count > 0 {
            shard.evictions.fetch_add(evicted_count, Ordering::Relaxed);
        }
        inserted
    }

    /// Write a freshly committed row image directly into the cache while bumping
    /// the shard's fill-ticket invalidation counter under the same shard write lock.
    pub fn write_through_committed_arc(&self, table: &str, row_id: u64, tuple: Arc<Tuple>) {
        if !self.config.enabled {
            return;
        }
        let Some(packed) = encode_packed_row(&tuple) else {
            return;
        };
        let ttl = self.get_ttl_for_table(table);
        let per_shard_cap = (self.config.max_entries / self.shards.len()).max(1);
        let (table_id, epoch_ref) = self.intern_table_meta(table);
        let shard = self.shard_for_id(table_id, row_id);
        if !self.ever_inserted.load(Ordering::Relaxed) {
            self.ever_inserted.store(true, Ordering::Release);
        }
        let key = RowCacheKey::new(table_id, row_id);
        let (inserted, evicted_count, after_len, had_entry) = {
            let mut cache = shard.cache.write();
            shard.invalidations.fetch_add(1, Ordering::AcqRel);
            let cur_epoch = epoch_ref.load(Ordering::Acquire);
            let existed_live = cache.peek(&key).is_some_and(|e| !e.is_epoch_stale());
            let entry = CachedRow::from_packed(packed, ttl, Arc::clone(&epoch_ref), cur_epoch);
            let (ins, ev, after) = self.insert_into_shard_with_bounds(shard, &mut cache, key, entry, per_shard_cap);
            (ins, ev, after, existed_live)
        };
        if inserted {
            self.record_peak_for_shard(after_len);
            shard.inserts.fetch_add(1, Ordering::Relaxed);
        }
        if evicted_count > 0 {
            shard.evictions.fetch_add(evicted_count, Ordering::Relaxed);
        }
        if had_entry {
            shard.stat_invalidations.fetch_add(1, Ordering::Relaxed);
            self.mark_table_hot(table);
        }
    }

    /// Invalidate a specific row.
    pub fn invalidate(&self, table: &str, row_id: u64) {
        self.invalidate_inner(table, row_id, None);
    }

    /// Announce an external storage mutation and remove its cached row in one critical section.
    pub fn invalidate_with_generation(&self, table: &str, row_id: u64, generation: &AtomicU64) {
        self.invalidate_inner(table, row_id, Some(generation));
    }

    fn invalidate_inner(&self, table: &str, row_id: u64, generation: Option<&AtomicU64>) {
        if !self.config.enabled {
            if let Some(generation) = generation {
                generation.fetch_add(1, Ordering::Release);
            }
            return;
        }

        let Some((table_id, _)) = self.lookup_table_meta(table) else {
            if let Some(generation) = generation {
                generation.fetch_add(1, Ordering::Release);
            }
            return;
        };
        let key = RowCacheKey::new(table_id, row_id);
        let shard = self.shard_for_id(table_id, row_id);
        let popped = if let Some(generation) = generation {
            let mut cache = shard.cache.write();
            generation.fetch_add(1, Ordering::Release);
            shard.invalidations.fetch_add(1, Ordering::Release);
            cache.pop(&key)
        } else {
            shard.invalidations.fetch_add(1, Ordering::AcqRel);
            if !self.ever_inserted.load(Ordering::Acquire) {
                return;
            }
            if shard.cache.read().peek(&key).is_none() {
                return;
            }
            shard.cache.write().pop(&key)
        };
        if let Some(entry) = popped {
            shard.live_entries.fetch_sub(1, Ordering::Relaxed);
            shard.stat_invalidations.fetch_add(1, Ordering::Relaxed);
            self.record_bytes_delta(shard, 0, entry.approx_bytes());
            self.mark_table_hot(table);
        }
    }

    /// Immediately evict all cached rows belonging to `table` and free their bytes.
    pub fn evict_table(&self, table: &str) {
        if !self.config.enabled {
            return;
        }
        let (table_id, epoch_ref) = self.intern_table_meta(table);
        epoch_ref.fetch_add(1, Ordering::AcqRel);
        let mut deferred: Vec<CachedRow> = Vec::new();
        for shard in self.shards.iter() {
            let mut cache = shard.cache.write();
            shard.invalidations.fetch_add(1, Ordering::Release);
            if cache.is_empty() {
                continue;
            }
            let matching: Vec<RowCacheKey> = cache
                .iter()
                .filter_map(|(&k, _)| (k.table_id == table_id).then_some(k))
                .collect();
            if matching.is_empty() {
                continue;
            }
            let mut removed_bytes = 0usize;
            let mut removed_count = 0u64;
            for k in matching {
                if let Some(entry) = cache.pop(&k) {
                    removed_bytes = removed_bytes.saturating_add(entry.approx_bytes());
                    removed_count += 1;
                    deferred.push(entry);
                }
            }
            if removed_count > 0 {
                shard.live_entries.fetch_sub(removed_count, Ordering::Relaxed);
                shard.stat_invalidations.fetch_add(removed_count, Ordering::Relaxed);
                self.record_bytes_delta(shard, 0, removed_bytes);
            }
        }
        drop(deferred);
    }

    /// Invalidate all cached rows for a table and immediately reclaim its cached bytes.
    pub fn invalidate_table(&self, table: &str) {
        if !self.config.enabled {
            return;
        }
        self.evict_table(table);
        self.mark_table_hot(table);
    }

    /// Clear all cached entries
    pub fn clear(&self) {
        for shard in self.shards.iter() {
            let mut cache = shard.cache.write();
            shard.invalidations.fetch_add(1, Ordering::Release);
            let count = cache.len() as u64;
            let bytes = shard.live_bytes.load(Ordering::Relaxed);
            cache.clear();
            if count > 0 {
                shard.live_entries.fetch_sub(count, Ordering::Relaxed);
                shard.stat_invalidations.fetch_add(count, Ordering::Relaxed);
            }
            if bytes > 0 {
                self.record_bytes_delta(shard, 0, bytes);
            }
        }
    }

    /// Get cache statistics
    pub fn stats(&self) -> RowCacheStats {
        let mut lookups = 0u64;
        let mut hits = 0u64;
        let mut misses = 0u64;
        let mut expirations = 0u64;
        let mut evictions = 0u64;
        let mut inserts = 0u64;
        let mut invalidations = 0u64;
        for s in self.shards.iter() {
            lookups += s.lookups.load(Ordering::Relaxed);
            hits += s.hits.load(Ordering::Relaxed);
            misses += s.misses.load(Ordering::Relaxed);
            expirations += s.expirations.load(Ordering::Relaxed);
            evictions += s.evictions.load(Ordering::Relaxed);
            inserts += s.inserts.load(Ordering::Relaxed);
            invalidations += s.stat_invalidations.load(Ordering::Relaxed);
        }
        let current_entries = self.total_len();
        let mut peak_entries = self.stat_peak_entries.load(Ordering::Relaxed);
        while current_entries > peak_entries {
            match self.stat_peak_entries.compare_exchange_weak(
                peak_entries,
                current_entries,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    peak_entries = current_entries;
                    break;
                }
                Err(observed) => peak_entries = observed,
            }
        }
        let current_bytes = self.total_bytes.load(Ordering::Relaxed) as u64;
        let peak_bytes = self.stat_peak_bytes.load(Ordering::Relaxed).max(current_bytes);
        RowCacheStats {
            lookups,
            hits,
            misses,
            expirations,
            evictions,
            inserts,
            invalidations,
            current_entries,
            peak_entries,
            current_bytes,
            peak_bytes,
        }
    }

    /// Reset statistics
    pub fn reset_stats(&self) {
        let current_entries = self.total_len();
        let current_bytes = self.total_bytes.load(Ordering::Relaxed) as u64;
        for s in self.shards.iter() {
            s.inserts.store(0, Ordering::Relaxed);
            s.evictions.store(0, Ordering::Relaxed);
            s.stat_invalidations.store(0, Ordering::Relaxed);
            s.lookups.store(0, Ordering::Relaxed);
            s.hits.store(0, Ordering::Relaxed);
            s.misses.store(0, Ordering::Relaxed);
            s.expirations.store(0, Ordering::Relaxed);
        }
        self.stat_peak_entries.store(current_entries, Ordering::Relaxed);
        self.stat_peak_bytes.store(current_bytes, Ordering::Relaxed);
    }

    /// Check if cache is enabled
    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    /// Enable or disable the cache
    pub fn set_enabled(&mut self, enabled: bool) {
        self.config.enabled = enabled;
        if !enabled {
            self.clear();
        }
    }

    /// Get current entry count
    pub fn len(&self) -> usize {
        self.total_len() as usize
    }

    /// Check if cache is empty
    pub fn is_empty(&self) -> bool {
        self.shards.iter().all(|s| s.cache.read().is_empty())
    }

    fn mark_table_hot(&self, table: &str) {
        let should_reset = self.hot_tables_last_reset.read().elapsed() > Duration::from_secs(60);
        if !should_reset && self.hot_tables.read().contains(table) {
            return;
        }
        if should_reset {
            let mut hot_tables = self.hot_tables.write();
            hot_tables.clear();
            hot_tables.insert(table.to_string());
            *self.hot_tables_last_reset.write() = Instant::now();
        } else {
            let mut hot_tables = self.hot_tables.write();
            hot_tables.insert(table.to_string());
        }
    }

    fn get_ttl_for_table(&self, table: &str) -> Duration {
        let hot_tables = self.hot_tables.read();
        if hot_tables.contains(table) {
            self.config.min_ttl
        } else {
            self.config.default_ttl
        }
    }

    /// Clear hot table markers (call periodically)
    pub fn reset_hot_tables(&self) {
        let mut hot_tables = self.hot_tables.write();
        hot_tables.clear();
    }
}

#[inline]
fn sub_atomic_saturating(counter: &AtomicUsize, delta: usize) {
    let mut cur = counter.load(Ordering::Relaxed);
    loop {
        let next = cur.saturating_sub(delta);
        match counter.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(actual) => cur = actual,
        }
    }
}

impl Default for RowCache {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::Value;

    fn make_tuple(id: i32, name: &str) -> Tuple {
        Tuple::new(vec![Value::Int4(id), Value::String(name.to_string())])
    }

    #[test]
    fn test_basic_cache_operations() {
        let cache = RowCache::new();

        cache.put("users", 1, make_tuple(1, "Alice"));

        let result = cache.get("users", 1);
        assert!(result.is_some());

        let tuple = result.unwrap();
        assert_eq!(tuple.values.len(), 2);

        assert!(cache.get("users", 999).is_none());

        let stats = cache.stats();
        assert_eq!(stats.inserts, 1);
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 1);
        assert!(stats.current_bytes > 0);
    }

    #[test]
    fn test_cache_invalidation() {
        let cache = RowCache::new();

        cache.put("users", 1, make_tuple(1, "Alice"));
        cache.put("users", 2, make_tuple(2, "Bob"));
        cache.put("orders", 1, make_tuple(100, "Order1"));

        cache.invalidate("users", 1);
        assert!(cache.get("users", 1).is_none());
        assert!(cache.get("users", 2).is_some());

        cache.invalidate_table("users");
        assert!(cache.get("users", 2).is_none());
        assert!(cache.get("orders", 1).is_some());
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn test_byte_budget_and_projected_read() {
        let cache = RowCache::with_config(RowCacheConfig {
            max_entries: 1024,
            max_bytes: Some(2048),
            ..Default::default()
        });
        for id in 1..=200 {
            cache.put(
                "wide",
                id,
                Tuple::new(vec![
                    Value::Int4(id as i32),
                    Value::String("payload-column-value".to_string()),
                    Value::Int8(id as i64 * 10),
                ]),
            );
        }
        let stats = cache.stats();
        assert!(stats.current_bytes <= 2048, "bytes {} exceeded 2048", stats.current_bytes);
        assert!(stats.evictions > 0);

        cache.clear();
        assert_eq!(cache.stats().current_bytes, 0);

        cache.put(
            "wide",
            42,
            Tuple::new(vec![
                Value::Int4(42),
                Value::String("only-this".to_string()),
                Value::Int8(420),
            ]),
        );
        let projected = cache.get_projected("wide", 42, &[1], 3, None).unwrap();
        assert_eq!(projected.values, vec![Value::Null, Value::String("only-this".to_string()), Value::Null]);

        cache.evict_table("wide");
        assert_eq!(cache.stats().current_bytes, 0);
        assert!(cache.get("wide", 42).is_none());
    }

    #[test]
    fn test_small_max_bytes_accepts_wide_row_and_enforces_concurrent_cap() {
        let small = RowCache::with_config(RowCacheConfig {
            max_entries: 128,
            max_bytes: Some(2048),
            ..Default::default()
        });
        let wide_val = "x".repeat(400);
        small.put("t", 1, make_tuple(1, &wide_val));
        assert!(
            small.get("t", 1).is_some(),
            "wide row fitting inside max_bytes <= 16384 must not be rejected by 256B shard floor"
        );
        assert!(small.stats().current_bytes <= 2048);

        let concurrent = Arc::new(RowCache::with_config(RowCacheConfig {
            max_entries: 4096,
            max_bytes: Some(4096),
            ..Default::default()
        }));
        std::thread::scope(|s| {
            for t in 0..8u64 {
                let c = Arc::clone(&concurrent);
                s.spawn(move || {
                    for i in 0..100u64 {
                        let rid = t * 1000 + i;
                        c.put("race", rid, make_tuple(rid as i32, "concurrent-payload-value"));
                        assert!(
                            c.stats().current_bytes <= 4096,
                            "concurrent multi-shard put overshot max_bytes"
                        );
                    }
                });
            }
        });
        let stats = concurrent.stats();
        assert!(stats.current_bytes <= 4096);
        assert!(stats.peak_bytes <= 4096);
    }

    #[test]
    fn guarded_fill_rejects_old_reader_after_external_invalidation() {
        use std::sync::mpsc;

        let cache = Arc::new(RowCache::new());
        let generation = Arc::new(AtomicU64::new(7));
        let (captured_tx, captured_rx) = mpsc::channel();
        let (publish_tx, publish_rx) = mpsc::channel();
        let reader = {
            let cache = Arc::clone(&cache);
            let generation = Arc::clone(&generation);
            std::thread::spawn(move || {
                let expected = generation.load(Ordering::Acquire);
                let old_row = make_tuple(1, "before replay");
                captured_tx.send(()).unwrap();
                publish_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                cache.put_if_generation("users", 1, old_row, &generation, expected)
            })
        };
        captured_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        cache.invalidate_with_generation("users", 1, &generation);
        publish_tx.send(()).unwrap();
        assert!(!reader.join().unwrap(), "old read must not resurrect stale cache data");
        assert!(cache.get("users", 1).is_none());
        assert_eq!(generation.load(Ordering::Acquire), 8);
        assert_eq!(cache.stats().inserts, 0);
    }

    #[test]
    fn external_invalidation_removes_a_publication_that_won_the_race() {
        let cache = RowCache::new();
        let generation = AtomicU64::new(9);
        let old_row = Arc::new(make_tuple(1, "before replay"));
        assert!(cache.put_arc_if_generation("users", 1, old_row, &generation, 9));
        cache.invalidate_with_generation("users", 1, &generation);
        assert_eq!(generation.load(Ordering::Acquire), 10);
        assert!(cache.get_arc("users", 1).is_none());

        let new_row = Arc::new(make_tuple(1, "after replay"));
        assert!(cache.put_arc_if_generation("users", 1, Arc::clone(&new_row), &generation, 10));
        let cached = cache.get_arc("users", 1).unwrap();
        assert_eq!(new_row.values, cached.values, "guarded fill preserves tuple values");
        assert_eq!(cache.stats().inserts, 2);
        assert_eq!(cache.stats().invalidations, 1);
    }

    #[test]
    fn stale_fill_cannot_replace_a_new_generation_value() {
        let cache = RowCache::new();
        let generation = AtomicU64::new(0);
        cache.invalidate_with_generation("users", 1, &generation);
        let current = make_tuple(1, "current");
        assert!(cache.put_if_generation("users", 1, current.clone(), &generation, 1));
        assert!(!cache.put_if_generation("users", 1, make_tuple(1, "stale"), &generation, 0));
        let mut expected = current;
        expected.row_id = Some(1);
        assert_eq!(cache.get("users", 1), Some(expected));
        assert_eq!(cache.stats().inserts, 1);
    }

    #[test]
    fn external_generation_advances_with_disabled_row_cache() {
        let cache = RowCache::with_config(RowCacheConfig {
            enabled: false,
            ..Default::default()
        });
        let generation = AtomicU64::new(2);
        cache.invalidate_with_generation("users", 1, &generation);
        assert_eq!(generation.load(Ordering::Acquire), 3);
        assert!(!cache.put_if_generation("users", 1, make_tuple(1, "uncached"), &generation, 3));
        assert_eq!(cache.stats().inserts, 0);
    }

    #[test]
    fn a_plain_invalidation_refuses_the_fill_of_a_reader_that_read_before_it() {
        let cache = RowCache::new();
        let generation = AtomicU64::new(4);
        let ticket = cache.fill_ticket("c", 1, &generation);
        cache.invalidate("c", 1);
        assert!(!cache.put_if_ticket("c", 1, make_tuple(1, "n=5"), &generation, ticket));
        assert!(cache.get("c", 1).is_none(), "the old image must stay out");

        let fresh = cache.fill_ticket("c", 1, &generation);
        assert!(cache.put_if_ticket("c", 1, make_tuple(1, "n=6"), &generation, fresh));
        let mut expected = make_tuple(1, "n=6");
        expected.row_id = Some(1);
        assert_eq!(cache.get("c", 1), Some(expected));

        let before_table = cache.fill_ticket("c", 2, &generation);
        cache.invalidate_table("c");
        assert!(!cache.put_if_ticket("c", 2, make_tuple(2, "old"), &generation, before_table));
        let before_clear = cache.fill_ticket("d", 3, &generation);
        cache.clear();
        assert!(!cache.put_if_ticket("d", 3, make_tuple(3, "old"), &generation, before_clear));

        let before_replay = cache.fill_ticket("c", 4, &generation);
        generation.fetch_add(1, Ordering::Release);
        assert!(!cache.put_if_ticket("c", 4, make_tuple(4, "old"), &generation, before_replay));
    }

    #[test]
    fn test_cache_ttl() {
        let config = RowCacheConfig {
            default_ttl: Duration::from_millis(50),
            ..Default::default()
        };
        let cache = RowCache::with_config(config);

        cache.put("test", 1, make_tuple(1, "Test"));
        assert!(cache.get("test", 1).is_some());

        std::thread::sleep(Duration::from_millis(100));

        assert!(cache.get("test", 1).is_none());

        let stats = cache.stats();
        assert_eq!(stats.expirations, 1);
    }

    #[test]
    fn test_cache_capacity() {
        let cache = RowCache::with_capacity(3);

        cache.put("t", 1, make_tuple(1, "One"));
        cache.put("t", 2, make_tuple(2, "Two"));
        cache.put("t", 3, make_tuple(3, "Three"));
        cache.put("t", 4, make_tuple(4, "Four"));

        assert_eq!(cache.len(), 3);

        let stats = cache.stats();
        assert!(stats.evictions >= 1);
    }

    #[test]
    fn test_hit_rate() {
        let cache = RowCache::new();

        cache.put("t", 1, make_tuple(1, "One"));

        cache.get("t", 1);
        cache.get("t", 1);
        cache.get("t", 1);

        cache.get("t", 999);

        let stats = cache.stats();
        assert_eq!(stats.hits, 3);
        assert_eq!(stats.misses, 1);
        assert!((stats.hit_rate() - 0.75).abs() < 0.01);
    }
}
