//! Row-Level Result Cache
//!
//! High-performance LRU cache for frequently accessed rows with:
//! - Configurable TTL (time-to-live) per entry
//! - Table-level invalidation for write operations
//! - Memory-bounded with configurable max entries
//! - Cache hit/miss statistics
//!
//! # Performance Impact
//! - Expected 10-100x speedup for repeated single-row lookups
//! - Reduces RocksDB read amplification
//! - Automatic invalidation on INSERT/UPDATE/DELETE

use crate::Tuple;
use std::sync::Arc;

use lru::LruCache;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

const COARSE_CLOCK_TTL_THRESHOLD: Duration = Duration::from_millis(250);
const COARSE_CLOCK_TICK: Duration = Duration::from_millis(50);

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

/// Cache key for row lookups
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RowCacheKey {
    /// Table name
    pub table: String,
    /// Row ID
    pub row_id: u64,
}

impl RowCacheKey {
    /// Create a new cache key
    pub fn new(table: impl Into<String>, row_id: u64) -> Self {
        Self {
            table: table.into(),
            row_id,
        }
    }
}

trait RowCacheKeyBorrow {
    fn key_parts(&self) -> (&str, u64);
}

impl RowCacheKeyBorrow for RowCacheKey {
    #[inline]
    fn key_parts(&self) -> (&str, u64) {
        (&self.table, self.row_id)
    }
}

struct RowCacheKeyRef<'a>(&'a str, u64);

impl RowCacheKeyBorrow for RowCacheKeyRef<'_> {
    #[inline]
    fn key_parts(&self) -> (&str, u64) {
        (self.0, self.1)
    }
}

impl PartialEq for dyn RowCacheKeyBorrow + '_ {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.key_parts() == other.key_parts()
    }
}

impl Eq for dyn RowCacheKeyBorrow + '_ {}

impl std::hash::Hash for dyn RowCacheKeyBorrow + '_ {
    #[inline]
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        let (table, row_id) = self.key_parts();
        table.hash(state);
        row_id.hash(state);
    }
}

impl<'a> std::borrow::Borrow<dyn RowCacheKeyBorrow + 'a> for RowCacheKey {
    #[inline]
    fn borrow(&self) -> &(dyn RowCacheKeyBorrow + 'a) {
        self
    }
}

/// Cached row entry with metadata
#[derive(Debug, Clone)]
struct CachedRow {
    /// The cached tuple, shared via `Arc` so a cache hit can hand out a cheap
    /// refcount bump (`get_arc`) instead of deep-copying the whole
    /// `Vec<Value>` — the win for index-nested-loop joins, where the right row
    /// is only borrowed to build the combined output tuple.
    tuple: Arc<Tuple>,
    /// Shared per-table invalidation epoch handle; bumped in `O(1)` by
    /// `invalidate_table` instead of walking every shard LRU.
    table_epoch_ref: Arc<AtomicU64>,
    /// Table invalidation epoch observed when this entry was inserted.
    table_epoch: u64,
    /// Expiry tracker: coarse atomic ms tick for normal TTLs (>= 250ms), exact
    /// `Instant` for sub-250ms TTLs so short-TTL tests stay deterministic.
    expiry: ExpiryClock,
    /// Number of times this entry has been accessed
    access_count: u64,
}

impl CachedRow {
    /// Create a cached row from an already-shared tuple (no deep copy).
    fn from_arc(tuple: Arc<Tuple>, ttl: Duration, table_epoch_ref: Arc<AtomicU64>, table_epoch: u64) -> Self {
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
            tuple,
            table_epoch_ref,
            table_epoch,
            expiry,
            access_count: 1,
        }
    }

    /// Check if this entry's table has been invalidated since insertion.
    #[inline]
    fn is_epoch_stale(&self) -> bool {
        self.table_epoch_ref.load(Ordering::Acquire) != self.table_epoch
    }

    /// Check if this entry has expired
    #[inline]
    fn is_expired(&self) -> bool {
        match self.expiry {
            ExpiryClock::CoarseMs { expires_at_ms } => read_coarse_ms() > expires_at_ms,
            ExpiryClock::Exact { cached_at, ttl } => cached_at.elapsed() > ttl,
        }
    }

    /// Record an access and return a shared handle to the tuple.
    fn access(&mut self) -> Arc<Tuple> {
        self.access_count += 1;
        Arc::clone(&self.tuple)
    }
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
    /// Entries evicted due to capacity
    pub evictions: u64,
    /// Total entries inserted
    pub inserts: u64,
    /// Total invalidations
    pub invalidations: u64,
    /// Current entry count
    pub current_entries: u64,
    /// Peak entry count
    pub peak_entries: u64,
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
        (cache_size_bytes / 384).clamp(65_536, 1_310_720)
    }

    /// Create a row cache sized from `config.storage.cache_size`.
    pub fn for_cache_size(cache_size_bytes: usize) -> Self {
        Self::with_capacity(Self::max_entries_for_cache_size(cache_size_bytes))
    }
}

/// Number of independent LRU shards (R-D3). Power of two so the shard index is
/// a mask. Sharding removes the single global cache lock that every committer
/// took per written row at commit time (the row-cache invalidation fence),
/// which convoyed concurrent writers to different rows.
const ROW_CACHE_SHARDS: usize = 64;

/// One independently-locked LRU partition of the row cache, padded to its own
/// cache-line pair so hot read hits/misses and shard-local invalidations never
/// bounce shared lines across cores.
#[repr(align(128))]
struct CacheShard {
    cache: RwLock<LruCache<RowCacheKey, CachedRow>>,
    /// Spec R5.4 (review F1): every invalidation of a key of this shard, counted
    /// under `cache`'s write lock.
    invalidations: AtomicU64,
    lookups: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    expirations: AtomicU64,
    inserts: AtomicU64,
    evictions: AtomicU64,
    stat_invalidations: AtomicU64,
    live_entries: AtomicU64,
}

/// What a reader captures BEFORE it reads a row from storage, so that it caches
/// the row afterwards only if nothing invalidated it in between
/// ([`RowCache::put_if_ticket`]): neither the caller's own generation (live
/// replay, schema changes) nor an invalidation of the row's shard (any write).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowCacheFillTicket {
    generation: u64,
    invalidations: u64,
    table_epoch: u64,
}

/// High-performance row cache with LRU eviction and TTL.
///
/// R-D3: storage is sharded across [`ROW_CACHE_SHARDS`] independently-locked
/// LRU partitions keyed by a hash of `(table, row_id)`, and the write-path
/// counters (inserts/evictions/invalidations/peak) are lock-free atomics — so
/// neither a point-read nor a commit-time invalidation of a written row takes a
/// process-global lock. Read-path counters were already atomics (P0#4).
pub struct RowCache {
    /// LRU storage, partitioned by key hash.
    shards: Box<[CacheShard]>,
    /// `shards.len() - 1`, used to mask a key hash to a shard index.
    shard_mask: usize,
    /// Per-table invalidation epochs so `invalidate_table` runs in O(1) per shard
    /// without scanning hundreds of thousands of cached rows under write locks.
    table_epochs: dashmap::DashMap<String, Arc<AtomicU64>>,
    /// Tables with active invalidation (recently written)
    hot_tables: RwLock<HashSet<String>>,
    /// Last time hot_tables was reset (auto-resets every 60s)
    hot_tables_last_reset: RwLock<Instant>,
    /// Configuration
    config: RowCacheConfig,
    /// High-water peak entry count, bumped only on estimated growth or `stats()`.
    stat_peak_entries: AtomicU64,
    /// Monotonic latch set to `true` (Release) before any insert acquires a shard write lock.
    ever_inserted: AtomicBool,
}

impl RowCache {
    /// Create a new row cache with default configuration
    pub fn new() -> Self {
        Self::with_config(RowCacheConfig::default())
    }

    /// Create a row cache with custom configuration
    pub fn with_config(config: RowCacheConfig) -> Self {
        // Shard only when the capacity is large enough that each shard still
        // holds a meaningful slice; a tiny cache stays a single exact LRU (so
        // small configured capacities keep precise total-capacity eviction).
        // Both branches are powers of two, so the shard index is a mask.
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
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();

        Self {
            shards,
            shard_mask: num_shards - 1,
            table_epochs: dashmap::DashMap::new(),
            hot_tables: RwLock::new(HashSet::new()),
            hot_tables_last_reset: RwLock::new(Instant::now()),
            config,
            stat_peak_entries: AtomicU64::new(0),
            ever_inserted: AtomicBool::new(false),
        }
    }

    #[inline]
    fn table_epoch_arc(&self, table: &str) -> Arc<AtomicU64> {
        if let Some(existing) = self.table_epochs.get(table) {
            return Arc::clone(existing.value());
        }
        Arc::clone(
            self.table_epochs
                .entry(table.to_string())
                .or_insert_with(|| Arc::new(AtomicU64::new(0)))
                .value(),
        )
    }

    /// Route a key to its shard's LRU by an FNV-1a hash of `(table, row_id)`.
    fn shard_for(&self, key: &RowCacheKey) -> &RwLock<LruCache<RowCacheKey, CachedRow>> {
        &self.shard_of(&key.table, key.row_id).cache
    }

    /// The shard `(table, row_id)` lives in, without building a key.
    fn shard_of(&self, table: &str, row_id: u64) -> &CacheShard {
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        for b in table.as_bytes() {
            h ^= u64::from(*b);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h ^= row_id;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
        // The constructor fixes a nonempty, power-of-two shard array and its
        // immutable mask. Preserve the old indexing panic if that invariant
        // is ever violated; a broken cache must not silently report a miss.
        let Some(shard) = self.shards.get((h as usize) & self.shard_mask) else {
            unreachable!("private cache geometry invariant");
        };
        shard
    }

    /// Current live entry count across all shards.
    fn total_len(&self) -> u64 {
        self.shards.iter().map(|s| s.cache.read().len() as u64).sum()
    }

    /// Bump the peak-entries high-water only when this shard's local growth
    /// suggests a new aggregate peak across shards.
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

    /// Create a row cache with specified capacity
    pub fn with_capacity(max_entries: usize) -> Self {
        Self::with_config(RowCacheConfig {
            max_entries,
            ..Default::default()
        })
    }

    /// Get a cached row by key as an owned `Tuple` (deep-copies the values on
    /// hit). Most callers want this; the index-nested-loop join uses
    /// [`Self::get_arc`] to avoid the copy when it only borrows the row.
    ///
    /// Returns `Some(Tuple)` if found and not expired, `None` otherwise.
    pub fn get(&self, table: &str, row_id: u64) -> Option<Tuple> {
        self.get_arc(table, row_id).map(|t| (*t).clone())
    }

    /// Get a shared `Arc` handle to a cached row by key (cheap refcount bump on
    /// hit, no `Vec<Value>` copy).
    ///
    /// Returns `Some(Arc<Tuple>)` if found and not expired, `None` otherwise.
    pub fn get_arc(&self, table: &str, row_id: u64) -> Option<Arc<Tuple>> {
        if !self.config.enabled {
            return None;
        }

        let lookup_ref = RowCacheKeyRef(table, row_id);
        let lookup: &dyn RowCacheKeyBorrow = &lookup_ref;

        // P0#4 + Wave 10: per-shard cache-line-isolated counters + shared read
        // lock + `peek` so concurrent point lookups never bounce a global counter
        // cache line across cores.
        let shard_ref = self.shard_of(table, row_id);
        shard_ref.lookups.fetch_add(1, Ordering::Relaxed);
        if !self.ever_inserted.load(Ordering::Acquire) {
            shard_ref.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }

        // HELIOS_ROWCACHE_LEGACY=1 restores the exclusive-write-lock + LRU-recency
        // read path for A/B comparison (and as a fallback if strict LRU recency is
        // required). Read once.
        static LEGACY: once_cell::sync::Lazy<bool> =
            once_cell::sync::Lazy::new(|| std::env::var("HELIOS_ROWCACHE_LEGACY").is_ok());
        let shard = &shard_ref.cache;
        if *LEGACY {
            let key = RowCacheKey::new(table, row_id);
            let mut cache = shard.write();
            if let Some(entry) = cache.get_mut(&key) {
                if entry.is_epoch_stale() {
                    if cache.pop(&key).is_some() {
                        shard_ref.live_entries.fetch_sub(1, Ordering::Relaxed);
                    }
                    shard_ref.stat_invalidations.fetch_add(1, Ordering::Relaxed);
                    shard_ref.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
                if entry.is_expired() {
                    if cache.pop(&key).is_some() {
                        shard_ref.live_entries.fetch_sub(1, Ordering::Relaxed);
                    }
                    shard_ref.expirations.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
                let tuple = entry.access();
                shard_ref.hits.fetch_add(1, Ordering::Relaxed);
                return Some(tuple);
            }
            shard_ref.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }

        {
            let cache = shard.read();
            match cache.peek(lookup) {
                Some(entry) if !entry.is_epoch_stale() && !entry.is_expired() => {
                    let tuple = entry.tuple.clone();
                    shard_ref.hits.fetch_add(1, Ordering::Relaxed);
                    return Some(tuple);
                }
                Some(_) => {} // stale epoch or expired — fall through to evict under the write lock
                None => {
                    shard_ref.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
            }
        }
        // Stale or expired entry: take the exclusive lock, re-check, and pop
        // exactly once (so counters advance once and the slot is reclaimed).
        // The hot, non-expired path above stays fully shared + lock-free.
        let mut cache = shard.write();
        if let Some(entry) = cache.peek(lookup) {
            if entry.is_epoch_stale() {
                if cache.pop(lookup).is_some() {
                    shard_ref.live_entries.fetch_sub(1, Ordering::Relaxed);
                }
                shard_ref.stat_invalidations.fetch_add(1, Ordering::Relaxed);
                shard_ref.misses.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            if entry.is_expired() {
                if cache.pop(lookup).is_some() {
                    shard_ref.live_entries.fetch_sub(1, Ordering::Relaxed);
                }
                shard_ref.expirations.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            // Refreshed by a concurrent writer between the read and write lock.
            let tuple = entry.tuple.clone();
            shard_ref.hits.fetch_add(1, Ordering::Relaxed);
            return Some(tuple);
        }
        shard_ref.misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    /// Insert a row into the cache.
    pub fn put(&self, table: &str, row_id: u64, tuple: Tuple) {
        self.put_arc(table, row_id, Arc::new(tuple));
    }

    /// Insert an already-shared row into the cache without a deep copy (used by
    /// the `Arc`-returning point/INLJ fetch path).
    pub fn put_arc(&self, table: &str, row_id: u64, tuple: Arc<Tuple>) {
        self.put_arc_checked(table, row_id, tuple, None, None, None);
    }

    /// Publish a fetched row only if its storage generation is still current.
    /// Capture `expected_generation` BEFORE reading the row from storage.
    /// Writers call [`Self::invalidate_with_generation`] AFTER their mutation.
    /// The generation check and insertion
    /// share the invalidator's shard lock: an earlier publication is removed;
    /// a publication after invalidation sees the new generation and is refused.
    /// Returns whether the row was inserted; cache hits remain unchanged.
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

    /// Spec R5.4 (review F1): what a reader captures BEFORE it reads `(table,
    /// row_id)` from storage, to cache the row afterwards with
    /// [`Self::put_if_ticket`]. `generation` is the caller's own (the engine's
    /// schema generation, which live replay also advances).
    pub fn fill_ticket(&self, table: &str, row_id: u64, generation: &AtomicU64) -> RowCacheFillTicket {
        let table_epoch = self.table_epoch_arc(table).load(Ordering::Acquire);
        RowCacheFillTicket {
            generation: generation.load(Ordering::Acquire),
            invalidations: self.shard_of(table, row_id).invalidations.load(Ordering::Acquire),
            table_epoch,
        }
    }

    /// Cache a row read from storage only if, since its [`Self::fill_ticket`],
    /// neither `generation` moved nor anything invalidated a row of its shard. The
    /// checks and the insertion share the invalidators' shard lock: a publication
    /// before an invalidation is removed by it, one after is refused. Every
    /// invalidation counts ([`Self::invalidate`] as much as
    /// [`Self::invalidate_with_generation`]), so a write that drops the row after
    /// this reader read its old image keeps that image out. Returns whether the
    /// row was inserted.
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

        let key = RowCacheKey::new(table, row_id);

        // Determine TTL based on table hotness
        let ttl = self.get_ttl_for_table(table);

        let per_shard_cap = (self.config.max_entries / self.shards.len()).max(1);
        let epoch_ref = self.table_epoch_arc(table);
        let shard = self.shard_of(table, row_id);
        if !self.ever_inserted.load(Ordering::Relaxed) {
            self.ever_inserted.store(true, Ordering::Release);
        }
        let (was_full, added, after_len) = {
            let mut cache = shard.cache.write();
            // Keep these loads UNDER the shard lock. Checking before taking it
            // allows an invalidation to finish while an old reader waits here,
            // after which that reader could resurrect the invalidated value.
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
            let before = cache.len();
            let full = before >= per_shard_cap;
            cache.put(key, CachedRow::from_arc(tuple, ttl, Arc::clone(&epoch_ref), cur_epoch));
            let after = cache.len();
            (full, after.saturating_sub(before), after)
        };

        if added > 0 {
            shard.live_entries.fetch_add(added as u64, Ordering::Relaxed);
            self.record_peak_for_shard(after_len);
        }
        shard.inserts.fetch_add(1, Ordering::Relaxed);
        if was_full {
            shard.evictions.fetch_add(1, Ordering::Relaxed);
        }
        true
    }

    /// Write a freshly committed row image directly into the cache while bumping
    /// the shard's fill-ticket invalidation counter under the same shard write lock
    /// so stale in-flight readers cannot republish an older image.
    pub fn write_through_committed_arc(&self, table: &str, row_id: u64, tuple: Arc<Tuple>) {
        if !self.config.enabled {
            return;
        }
        let ttl = self.get_ttl_for_table(table);
        let per_shard_cap = (self.config.max_entries / self.shards.len()).max(1);
        let epoch_ref = self.table_epoch_arc(table);
        let shard = self.shard_of(table, row_id);
        if !self.ever_inserted.load(Ordering::Relaxed) {
            self.ever_inserted.store(true, Ordering::Release);
        }
        let key = RowCacheKey::new(table, row_id);
        let (was_full, added, after_len, had_entry) = {
            let mut cache = shard.cache.write();
            shard.invalidations.fetch_add(1, Ordering::AcqRel);
            let cur_epoch = epoch_ref.load(Ordering::Acquire);
            let before = cache.len();
            let existed_slot = cache.contains(&key);
            let existed_live = cache.peek(&key).is_some_and(|e| !e.is_epoch_stale());
            let full = before >= per_shard_cap && !existed_slot;
            cache.put(key, CachedRow::from_arc(tuple, ttl, Arc::clone(&epoch_ref), cur_epoch));
            let after = cache.len();
            (full, after.saturating_sub(before), after, existed_live)
        };
        if added > 0 {
            shard.live_entries.fetch_add(added as u64, Ordering::Relaxed);
            self.record_peak_for_shard(after_len);
        }
        shard.inserts.fetch_add(1, Ordering::Relaxed);
        if was_full {
            shard.evictions.fetch_add(1, Ordering::Relaxed);
        }
        if had_entry {
            shard.stat_invalidations.fetch_add(1, Ordering::Relaxed);
            self.mark_table_hot(table);
        }
    }

    /// Invalidate a specific row. Call it AFTER the storage mutation: it also
    /// refuses the fills of readers that read before it ([`Self::put_if_ticket`]).
    pub fn invalidate(&self, table: &str, row_id: u64) {
        self.invalidate_inner(table, row_id, None);
    }

    /// Announce an external storage mutation and remove its cached row in one
    /// critical section. This must follow the storage/index mutation. Readers
    /// that observe the new generation cannot acquire this shard's read lock
    /// until the old cached row is gone; old readers cannot republish it through
    /// the guarded insertion APIs. The generation advances even with caching off.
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

        let lookup_ref = RowCacheKeyRef(table, row_id);
        let lookup: &dyn RowCacheKeyBorrow = &lookup_ref;

        let shard = self.shard_of(table, row_id);
        let removed = if let Some(generation) = generation {
            let mut cache = shard.cache.write();
            generation.fetch_add(1, Ordering::Release);
            // Spec R5.4 (review F1): every invalidation fences the fills of
            // readers that read before it (`CacheShard::invalidations`).
            shard.invalidations.fetch_add(1, Ordering::Release);
            cache.pop(lookup).is_some()
        } else {
            // Bump fill-ticket invalidations unconditionally so concurrent readers
            // cannot publish stale images, and only take the exclusive shard lock
            // when the row actually resides in this shard.
            shard.invalidations.fetch_add(1, Ordering::AcqRel);
            if !self.ever_inserted.load(Ordering::Acquire) {
                return;
            }
            if shard.cache.read().peek(lookup).is_none() {
                return;
            }
            shard.cache.write().pop(lookup).is_some()
        };
        if removed {
            shard.live_entries.fetch_sub(1, Ordering::Relaxed);
            shard.stat_invalidations.fetch_add(1, Ordering::Relaxed);
        }

        // Mark the table hot only when this invalidation actually removed a
        // cached row. UPDATE/DELETE fast paths often invalidate rows that were
        // never cached; paying hot-table bookkeeping on every miss is pure
        // write-path overhead and does not protect correctness.
        if removed {
            self.mark_table_hot(table);
        }
    }

    /// Invalidate all cached rows for a table in O(1) via per-table epoch bump.
    pub fn invalidate_table(&self, table: &str) {
        if !self.config.enabled {
            return;
        }

        // Advance this table's epoch BEFORE fencing each shard so any reader that
        // acquired a stale fill ticket cannot republish old rows under the shard lock,
        // and any cached entry carrying the older epoch is evicted lazily on lookup.
        self.table_epoch_arc(table).fetch_add(1, Ordering::AcqRel);
        for shard in self.shards.iter() {
            let _guard = shard.cache.write();
            shard.invalidations.fetch_add(1, Ordering::Release);
        }

        self.mark_table_hot(table);
    }

    /// Clear all cached entries
    pub fn clear(&self) {
        for shard in self.shards.iter() {
            let mut cache = shard.cache.write();
            shard.invalidations.fetch_add(1, Ordering::Release);
            let count = cache.len() as u64;
            cache.clear();
            if count > 0 {
                shard.live_entries.fetch_sub(count, Ordering::Relaxed);
                shard.stat_invalidations.fetch_add(count, Ordering::Relaxed);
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
        }
    }

    /// Reset statistics
    pub fn reset_stats(&self) {
        let current_entries = self.total_len();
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

    /// Mark a table as "hot" (recently written to).
    /// Auto-resets the hot set every 60 seconds to prevent unbounded growth.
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

    /// Get TTL for a table based on its hotness
    fn get_ttl_for_table(&self, table: &str) -> Duration {
        let hot_tables = self.hot_tables.read();
        if hot_tables.contains(table) {
            // Hot table - use shorter TTL
            self.config.min_ttl
        } else {
            // Cold table - use default TTL
            self.config.default_ttl
        }
    }

    /// Clear hot table markers (call periodically)
    pub fn reset_hot_tables(&self) {
        let mut hot_tables = self.hot_tables.write();
        hot_tables.clear();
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

        // Insert a row
        cache.put("users", 1, make_tuple(1, "Alice"));

        // Get the row back
        let result = cache.get("users", 1);
        assert!(result.is_some());

        let tuple = result.unwrap();
        assert_eq!(tuple.values.len(), 2);

        // Miss for non-existent row
        assert!(cache.get("users", 999).is_none());

        // Stats check
        let stats = cache.stats();
        assert_eq!(stats.inserts, 1);
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 1);
    }

    #[test]
    fn test_cache_invalidation() {
        let cache = RowCache::new();

        cache.put("users", 1, make_tuple(1, "Alice"));
        cache.put("users", 2, make_tuple(2, "Bob"));
        cache.put("orders", 1, make_tuple(100, "Order1"));

        // Single row invalidation
        cache.invalidate("users", 1);
        assert!(cache.get("users", 1).is_none());
        assert!(cache.get("users", 2).is_some());

        // Table invalidation
        cache.invalidate_table("users");
        assert!(cache.get("users", 2).is_none());
        assert!(cache.get("orders", 1).is_some());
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
        assert!(Arc::ptr_eq(&new_row, &cached), "guarded Arc fill preserves sharing");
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
        assert_eq!(cache.get("users", 1), Some(current));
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

    /// Spec R5.4 (review F1): a reader read row 1's old image, a writer then
    /// changed it and dropped it with the plain `invalidate` every DML path uses;
    /// the reader's fill must not put the old image back. Before the shard count,
    /// the fill checked only the schema generation, which a row write does not
    /// move, and the cache served the old image until its TTL: to readers, and to
    /// the next writer of the row, which computed its new value from it.
    #[test]
    fn a_plain_invalidation_refuses_the_fill_of_a_reader_that_read_before_it() {
        let cache = RowCache::new();
        let generation = AtomicU64::new(4);
        let ticket = cache.fill_ticket("c", 1, &generation);
        // ... the reader reads n = 5 from storage; the writer writes n = 6 ...
        cache.invalidate("c", 1);
        assert!(!cache.put_if_ticket("c", 1, make_tuple(1, "n=5"), &generation, ticket));
        assert!(cache.get("c", 1).is_none(), "the old image must stay out");

        // A reader that read after the write caches the new image.
        let fresh = cache.fill_ticket("c", 1, &generation);
        assert!(cache.put_if_ticket("c", 1, make_tuple(1, "n=6"), &generation, fresh));
        assert_eq!(cache.get("c", 1), Some(make_tuple(1, "n=6")));

        // A table-wide invalidation and a clear fence every shard.
        let before_table = cache.fill_ticket("c", 2, &generation);
        cache.invalidate_table("c");
        assert!(!cache.put_if_ticket("c", 2, make_tuple(2, "old"), &generation, before_table));
        let before_clear = cache.fill_ticket("d", 3, &generation);
        cache.clear();
        assert!(!cache.put_if_ticket("d", 3, make_tuple(3, "old"), &generation, before_clear));

        // The caller's own generation still counts.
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

        // Wait for TTL to expire
        std::thread::sleep(Duration::from_millis(100));

        // Should be expired now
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
        cache.put("t", 4, make_tuple(4, "Four")); // Should evict row 1

        assert_eq!(cache.len(), 3);

        let stats = cache.stats();
        assert!(stats.evictions >= 1);
    }

    #[test]
    fn test_hit_rate() {
        let cache = RowCache::new();

        cache.put("t", 1, make_tuple(1, "One"));

        // 3 hits
        cache.get("t", 1);
        cache.get("t", 1);
        cache.get("t", 1);

        // 1 miss
        cache.get("t", 999);

        let stats = cache.stats();
        assert_eq!(stats.hits, 3);
        assert_eq!(stats.misses, 1);
        assert!((stats.hit_rate() - 0.75).abs() < 0.01);
    }
}
