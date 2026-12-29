//! R4.3: Watermark-based MVCC version garbage collection.
//!
//! Every versioned INSERT/UPDATE/DELETE writes immortal version history
//! (`v:{table}:{row_id}:{ts}` values plus `v_idx:{table}:{row_id}:{rev_ts}`
//! reverse-index entries). Nothing ever collected them, so disk grows
//! without bound and aged databases pay for ever-longer dead version
//! chains. This module reclaims versions that no consumer can ever read
//! again, under a retention contract.
//!
//! ## Horizon (safe watermark)
//!
//! A GC cycle computes `horizon = min(of all of these)`:
//!
//! 1. **Retention**: the newest logical timestamp known (via persisted
//!    time anchors and snapshot-metadata wall clocks) to be older than
//!    `now - storage.version_retention`. No mapping old enough → no GC.
//! 2. **Pinned snapshots** (`WriteConflictRegistry::min_pinned_snapshot`):
//!    every open transaction pins its snapshot; statement-scoped `AS OF`
//!    readers and in-flight `CREATE BRANCH ... AS OF` pin theirs.
//!
//! A branch pins nothing once it exists (sprinter 6bc4a4040eb7, B4): it holds its
//! parent's old rows in its own overlay, frozen as the parent changes them, and an
//! `AS OF` anchor is materialized once at its creation, under a pin of the second
//! kind.
//!
//! ## Chain-preservation rule
//!
//! For each row the collector deletes only versions `ts < horizon` for
//! which a NEWER version with `ts' <= horizon` exists — i.e. it always
//! keeps the newest version at-or-below the horizon (the version visible
//! at the horizon and at every `t >= horizon` until the next version),
//! plus everything above the horizon. It never deletes the only/latest
//! version of a row, and reconstruction at any `t >= horizon` is exact.
//! A row deleted before delete events existed has none, so its final pre-delete
//! version is retained. One whose delete event is at or below the horizon is gone at
//! every time a read can still ask about (sprinter 6bc4a4040eb7, B4), so all of it
//! goes, the event too: with no event left a read falls back to `data:`, which has no
//! such row.
//!
//! ## Beyond-horizon semantics
//!
//! The highest horizon ever applied is persisted (`vgc:low_watermark`)
//! BEFORE the cycle's deletes (crash-safe direction: after a crash the
//! watermark may exceed what was actually deleted, so reads keep erroring
//! rather than seeing a half-pruned chain; deletes are idempotent and the
//! next cycle finishes the job). `AS OF` / `VERSIONS BETWEEN` starts /
//! branch anchors below the watermark fail with a clear error.
//!
//! ## Time anchors
//!
//! Version timestamps are logical. The retention window is wall-clock.
//! The collector maintains `vgc:anchor:{unix_secs:020} -> logical_ts`
//! records (one per cycle, pruned behind the cutoff) plus the snapshot
//! metadata wall clocks as the wallclock→logical mapping. Anchors stay
//! valid across restarts because the engine seeds its timestamp counter
//! from recovered snapshot metadata and the persisted watermark.

use crate::{Error, Result};
use parking_lot::{Mutex, RwLock};
use rocksdb::{WriteBatch, DB};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tracing::{debug, info, warn};

use super::conflict::WriteConflictRegistry;
use super::time_travel::SnapshotManager;
use super::write_gate::WriteGate;

/// Persisted low watermark: highest GC horizon ever applied (u64 BE).
pub const LOW_WATERMARK_KEY: &[u8] = b"vgc:low_watermark";
/// Persisted reserved history budget in bytes (`u64` BE; `u64::MAX` = unbounded).
pub const BUDGET_BYTES_KEY: &[u8] = b"vgc:budget_bytes";
/// Persisted wallclock→logical-ts anchors: `vgc:anchor:{unix_secs:020}`.
pub const ANCHOR_PREFIX: &[u8] = b"vgc:anchor:";
/// Per-table history retention override (`meta:history_retention:{table}` -> `u64` BE secs).
pub const TABLE_RETENTION_PREFIX: &[u8] = b"meta:history_retention:";

/// Apply collected deletes in batches of this many keys.
const DELETE_BATCH_KEYS: usize = 1024;
/// Per-cycle scan bound multiplier (keys scanned vs. max deletions) so a
/// cycle over a mostly-live keyspace still terminates promptly.
const SCAN_BOUND_FACTOR: usize = 8;
/// In-memory time-anchor history bound.
const MAX_MEMORY_ANCHORS: usize = 4096;

/// Version-GC runtime configuration (resolved from `StorageConfig`).
#[derive(Debug, Clone)]
pub struct VersionGcConfig {
    /// Retention window in seconds. `None` = infinite = time-based GC disabled.
    pub retention_secs: Option<u64>,
    /// Background cycle interval in seconds. `0` = no background worker.
    pub interval_secs: u64,
    /// Max versions reclaimed per cycle (latency bound).
    pub max_versions_per_cycle: usize,
    /// Reserved disk budget in bytes (`None` = unbounded).
    pub reserved_budget_bytes: Option<u64>,
    /// Optional percentage of total volume capacity (`0.0..=100.0`).
    pub reserved_volume_percent: Option<f64>,
    /// Early warning fill ratio (`0.0..=1.0`, default `0.80`).
    pub warn_fill_ratio: f64,
    /// Data directory path (for volume capacity lookup; `None` for in-memory).
    pub data_dir: Option<std::path::PathBuf>,
    /// Whether this open is on an existing store (so upgrades keep unbounded if no budget was persisted or overridden).
    pub existing_store: bool,
    /// Whether this handle is read-only.
    pub read_only: bool,
}

impl Default for VersionGcConfig {
    fn default() -> Self {
        Self {
            retention_secs: None,
            interval_secs: 0,
            max_versions_per_cycle: 50_000,
            reserved_budget_bytes: None,
            reserved_volume_percent: None,
            warn_fill_ratio: 0.80,
            data_dir: None,
            existing_store: false,
            read_only: false,
        }
    }
}

/// Statistics returned by on-demand or automatic history segment compaction.
#[derive(Debug, Clone, Default)]
pub struct HistoryCompactionStats {
    pub tables_compacted: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
}

/// Statistics returned by reserved-budget enforcement.
#[derive(Debug, Clone, Default)]
pub struct BudgetPurgeStats {
    pub budget_bytes: Option<u64>,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub versions_purged: u64,
    pub warned_fill: bool,
    pub new_horizon: Option<u64>,
}

/// Per-table history diagnostics for `hdb_table_stats`.
#[derive(Debug, Clone, Default)]
pub struct TableHistoryStats {
    pub version_keys: u64,
    pub version_index_keys: u64,
    pub approx_bytes: u64,
    pub oldest_version_ts: Option<u64>,
    pub effective_horizon_ts: u64,
    pub retention_secs: Option<u64>,
}

/// Result of one bounded GC cycle.
#[derive(Debug, Clone, Default)]
pub struct VersionGcCycleStats {
    /// `v:` version values deleted.
    pub versions_deleted: u64,
    /// `v_idx:` reverse-index entries deleted.
    pub index_entries_deleted: u64,
    /// Version keys scanned.
    pub keys_scanned: u64,
    /// True when the cycle reached the end of the `v:` keyspace.
    pub finished_pass: bool,
    /// Horizon used for this cycle (None = retention not yet resolvable).
    pub horizon: Option<u64>,
}

/// Counts/sizes of the MVCC version keyspaces (diagnostics + tests).
#[derive(Debug, Clone, Default)]
pub struct VersionStorageStats {
    pub version_keys: u64,
    pub version_index_keys: u64,
    pub approx_bytes: u64,
}

/// Shared version-GC state and collector. One per `StorageEngine`.
pub(crate) type BeforeHorizonAdvanceHook = Arc<dyn Fn(u64, Option<&str>) -> Result<()> + Send + Sync>;

pub struct VersionGc {
    db: Arc<DB>,
    /// The write gate of the engine that owns `db`. The collector only ever
    /// runs on a primary, but every component holding the raw handle writes
    /// through its gate, so the funnel has no exceptions to remember.
    gate: Arc<WriteGate>,
    snapshot_manager: Arc<SnapshotManager>,
    conflict_registry: Arc<WriteConflictRegistry>,
    /// Engine logical timestamp counter (read-only here, for anchors).
    timestamp: Arc<crate::storage::LogicalClock>,
    config: VersionGcConfig,
    /// Resume key for the next bounded cycle (None = start of `v:`).
    cursor: Mutex<Option<Vec<u8>>>,
    /// One collector at a time (background cycle vs. VACUUM VERSIONS).
    gc_lock: Mutex<()>,
    /// In-memory (unix_secs, logical_ts) anchors recorded this process.
    memory_anchors: Mutex<Vec<(i64, u64)>>,
    /// Effective reserved budget in bytes (`None` = unbounded).
    effective_budget: RwLock<Option<u64>>,
    /// Recent warning/purge diagnostic lines for tests and admin views.
    recent_events: Mutex<Vec<String>>,
    /// Hook invoked before advancing the durable GC low watermark or per-table purge horizon.
    before_horizon_advance: RwLock<Option<BeforeHorizonAdvanceHook>>,
}

impl VersionGc {
    pub fn new(
        db: Arc<DB>,
        gate: Arc<WriteGate>,
        snapshot_manager: Arc<SnapshotManager>,
        conflict_registry: Arc<WriteConflictRegistry>,
        timestamp: Arc<crate::storage::LogicalClock>,
        config: VersionGcConfig,
    ) -> Self {
        // Recover the persisted low watermark into the snapshot manager so
        // beyond-horizon reads error from the first statement after reopen,
        // and keep the engine timestamp counter at or above it.
        if let Ok(Some(raw)) = db.get(LOW_WATERMARK_KEY) {
            if let Some(bytes) = raw.get(0..8).and_then(|b| <[u8; 8]>::try_from(b).ok()) {
                let watermark = u64::from_be_bytes(bytes);
                snapshot_manager.set_gc_low_watermark(watermark);
                timestamp.raise_to(watermark);
            }
        }

        // Resolve reserved history budget:
        // - If `vgc:budget_bytes` already exists on disk, load it unless config explicitly
        //   sets a non-default override.
        // - On a brand-new directory, persist the configured default (`512 MiB` unless changed).
        // - On an upgraded existing directory without `vgc:budget_bytes`, preserve unbounded
        //   (`u64::MAX`) unless the operator explicitly set a non-default budget.
        let persisted_budget = db
            .get(BUDGET_BYTES_KEY)
            .ok()
            .flatten()
            .and_then(|raw| raw.get(0..8).and_then(|b| <[u8; 8]>::try_from(b).ok()))
            .map(u64::from_be_bytes);
        let default_budget = Some(512 * 1024 * 1024u64);
        let volume_cap = config
            .reserved_volume_percent
            .and_then(|pct| volume_percent_bytes(config.data_dir.as_deref(), pct));
        let explicit_override =
            config.reserved_budget_bytes != default_budget || config.reserved_volume_percent.is_some();

        let base_budget = match (persisted_budget, explicit_override, config.existing_store) {
            (_, true, _) => combine_budgets(config.reserved_budget_bytes, volume_cap),
            (Some(u64::MAX), false, _) => None,
            (Some(bytes), false, _) => combine_budgets(Some(bytes), volume_cap),
            (None, false, true) => None,
            (None, false, false) => combine_budgets(config.reserved_budget_bytes, volume_cap),
        };

        if !config.read_only && (persisted_budget.is_none() || explicit_override) {
            let encoded = base_budget.unwrap_or(u64::MAX).to_be_bytes();
            let _ = gate.put(&db, BUDGET_BYTES_KEY, encoded, None);
        }

        Self {
            db,
            gate,
            snapshot_manager,
            conflict_registry,
            timestamp,
            config,
            cursor: Mutex::new(None),
            gc_lock: Mutex::new(()),
            memory_anchors: Mutex::new(Vec::new()),
            effective_budget: RwLock::new(base_budget),
            recent_events: Mutex::new(Vec::new()),
            before_horizon_advance: RwLock::new(None),
        }
    }

    pub(crate) fn set_before_horizon_advance_hook(&self, hook: BeforeHorizonAdvanceHook) {
        *self.before_horizon_advance.write() = Some(hook);
    }

    fn notify_before_horizon_advance(&self, horizon: u64, only_table: Option<&str>) -> Result<()> {
        let hook = self.before_horizon_advance.read().clone();
        if let Some(hook) = hook {
            hook(horizon, only_table)?;
        }
        Ok(())
    }

    pub fn config(&self) -> &VersionGcConfig {
        &self.config
    }

    /// Record a wallclock→logical-ts anchor (in memory + persisted).
    pub fn record_time_anchor(&self) {
        let now_secs = chrono::Utc::now().timestamp();
        let ts = self.timestamp.now();

        {
            let mut anchors = self.memory_anchors.lock();
            anchors.push((now_secs, ts));
            if anchors.len() > MAX_MEMORY_ANCHORS {
                let excess = anchors.len() - MAX_MEMORY_ANCHORS;
                anchors.drain(0..excess);
            }
        }

        let key = anchor_key(now_secs);
        if let Err(e) = self.gate.put(&self.db, &key, ts.to_be_bytes(), None) {
            warn!("version-gc: failed to persist time anchor: {}", e);
        }
    }

    /// One bounded GC cycle. Returns what it did; safe to call anytime
    /// (no-op when retention and budget are infinite or not yet resolvable).
    pub fn run_cycle(&self) -> Result<VersionGcCycleStats> {
        let _guard = self.gc_lock.lock();
        self.record_time_anchor();
        let mut stats = self.run_cycle_locked()?;
        let per_table_deleted = self.enforce_per_table_retentions_locked()?;
        stats.versions_deleted = stats.versions_deleted.saturating_add(per_table_deleted);
        let purge = self.enforce_reserved_budget_locked()?;
        stats.versions_deleted = stats.versions_deleted.saturating_add(purge.versions_purged);
        if stats.horizon.is_none() {
            stats.horizon = purge.new_horizon;
        }
        Ok(stats)
    }

    /// `VACUUM VERSIONS`: restart from the beginning of the version
    /// keyspace and loop bounded cycles until a full pass completes.
    /// Returns the total number of version values reclaimed.
    pub fn vacuum(&self) -> Result<u64> {
        let _guard = self.gc_lock.lock();
        self.record_time_anchor();
        *self.cursor.lock() = None;

        let mut total = 0u64;
        loop {
            let stats = self.run_cycle_locked()?;
            total += stats.versions_deleted;
            if stats.finished_pass || stats.horizon.is_none() {
                break;
            }
        }
        total = total.saturating_add(self.enforce_per_table_retentions_locked()?);
        let purge = self.enforce_reserved_budget_locked()?;
        total = total.saturating_add(purge.versions_purged);
        Ok(total)
    }

    /// Current persisted `AS OF` low-watermark horizon (`0` = all history readable).
    pub fn history_horizon(&self) -> u64 {
        self.snapshot_manager.gc_low_watermark()
    }

    /// Effective reserved disk budget in bytes (`None` = unbounded).
    pub fn reserved_budget_bytes(&self) -> Option<u64> {
        *self.effective_budget.read()
    }

    /// Update and persist the reserved history budget (`None` = unbounded).
    pub fn set_reserved_budget_bytes(&self, bytes: Option<u64>) -> Result<()> {
        let encoded = bytes.unwrap_or(u64::MAX).to_be_bytes();
        self.gate
            .put(&self.db, BUDGET_BYTES_KEY, encoded, None)
            .map_err(|e| Error::storage(format!("version-gc: failed to persist budget: {e}")))?;
        *self.effective_budget.write() = bytes;
        Ok(())
    }

    /// Return a snapshot of recent warning/purge log events recorded by this collector.
    pub fn recent_events(&self) -> Vec<String> {
        self.recent_events.lock().clone()
    }

    fn record_event(&self, line: String) {
        let mut events = self.recent_events.lock();
        events.push(line);
        if events.len() > 256 {
            let excess = events.len() - 256;
            events.drain(0..excess);
        }
    }

    /// Persist or clear a per-table `history_retention` override in seconds.
    pub fn set_table_history_retention(&self, table: &str, retention_secs: Option<u64>) -> Result<()> {
        let mut key = Vec::with_capacity(TABLE_RETENTION_PREFIX.len() + table.len());
        key.extend_from_slice(TABLE_RETENTION_PREFIX);
        key.extend_from_slice(table.as_bytes());
        match retention_secs {
            Some(secs) => {
                let raw = secs.to_be_bytes();
                let km = super::tde::key_manager_for_db(&self.db);
                let stored = super::tde::seal(km.as_deref(), &raw)?;
                self.gate
                    .put(&self.db, &key, stored.as_ref(), None)
                    .map_err(|e| Error::storage(format!("version-gc: failed to persist table retention: {e}")))?;
            }
            None => self
                .gate
                .delete(&self.db, &key, None)
                .map_err(|e| Error::storage(format!("version-gc: failed to clear table retention: {e}")))?,
        }
        Ok(())
    }

    /// Read a table's `history_retention` override in seconds, if set.
    pub fn get_table_history_retention(&self, table: &str) -> Result<Option<u64>> {
        let mut key = Vec::with_capacity(TABLE_RETENTION_PREFIX.len() + table.len());
        key.extend_from_slice(TABLE_RETENTION_PREFIX);
        key.extend_from_slice(table.as_bytes());
        let Some(raw) = self
            .db
            .get(&key)
            .map_err(|e| Error::storage(format!("version-gc: table retention read failed: {e}")))?
        else {
            return Ok(None);
        };
        let decoded = super::tde::open_db_ref(&self.db, &key, &raw)?;
        Ok(<[u8; 8]>::try_from(decoded.as_ref()).ok().map(u64::from_be_bytes))
    }

    /// Compact RocksDB SST files covering `v:` and `v_idx:` (for one table or all history).
    pub fn compact_history(&self, table: Option<&str>) -> Result<HistoryCompactionStats> {
        let before = match table {
            Some(t) => self.table_history_stats(t)?.approx_bytes,
            None => version_storage_stats(&self.db)?.approx_bytes,
        };
        let tables_compacted = match table {
            Some(t) => {
                let v_start = format!("v:{t}:").into_bytes();
                let v_end = format!("v:{t};").into_bytes();
                let idx_start = format!("v_idx:{t}:").into_bytes();
                let idx_end = format!("v_idx:{t};").into_bytes();
                self.db.compact_range(Some(v_start.as_slice()), Some(v_end.as_slice()));
                self.db
                    .compact_range(Some(idx_start.as_slice()), Some(idx_end.as_slice()));
                1
            }
            None => {
                self.db.compact_range(Some(b"v:".as_slice()), Some(b"v;".as_slice()));
                self.db
                    .compact_range(Some(b"v_idx:".as_slice()), Some(b"v_idx;".as_slice()));
                list_version_tables(&self.db)?.len().max(1)
            }
        };
        let after = match table {
            Some(t) => self.table_history_stats(t)?.approx_bytes,
            None => version_storage_stats(&self.db)?.approx_bytes,
        };
        info!(
            table = table.unwrap_or("*"),
            tables_compacted,
            bytes_before = before,
            bytes_after = after,
            "version-gc: compacted history segments"
        );
        Ok(HistoryCompactionStats {
            tables_compacted,
            bytes_before: before,
            bytes_after: after,
        })
    }

    /// Enforce the reserved history disk budget: emit early fill warning when crossing
    /// `warn_fill_ratio`, auto-compact segments when fill crosses 70%, and purge oldest
    /// snapshots round-robin across tables when `approx_bytes > budget`.
    pub fn enforce_reserved_budget(&self) -> Result<BudgetPurgeStats> {
        let _guard = self.gc_lock.lock();
        self.record_time_anchor();
        self.enforce_reserved_budget_locked()
    }

    fn enforce_reserved_budget_locked(&self) -> Result<BudgetPurgeStats> {
        let budget_opt = *self.effective_budget.read();
        let initial = version_storage_stats(&self.db)?;
        let mut out = BudgetPurgeStats {
            budget_bytes: budget_opt,
            bytes_before: initial.approx_bytes,
            bytes_after: initial.approx_bytes,
            ..Default::default()
        };
        let Some(budget) = budget_opt else {
            return Ok(out);
        };
        if budget == 0 {
            // Budget 0: purge every unpinned historical version immediately.
        } else {
            let fill_ratio = initial.approx_bytes as f64 / budget as f64;
            let warn_ratio = self.config.warn_fill_ratio.clamp(0.05, 1.0);
            if fill_ratio >= warn_ratio {
                out.warned_fill = true;
                let msg = format!(
                    "history storage fill {:.1}% ({} / {} bytes) crossed warning threshold {:.1}%",
                    fill_ratio * 100.0,
                    initial.approx_bytes,
                    budget,
                    warn_ratio * 100.0
                );
                warn!("version-gc: {}", msg);
                self.record_event(msg);
            }
            if fill_ratio >= 0.70 || initial.version_keys >= 4096 {
                let _ = self.compact_history(None);
            }
            if initial.approx_bytes <= budget {
                return Ok(out);
            }
        }

        // Over budget: round-robin purge of oldest snapshots across tables in the
        // reserved space, advancing `vgc:low_watermark` before deleting so `AS OF`
        // below the purged horizon always fails cleanly naming the horizon.
        let _allowed = super::table_locks::allow_unlocked_row_writes("version GC budget purge");
        let max_pin = self.conflict_registry.min_pinned_snapshot().unwrap_or(u64::MAX);
        let tables = list_version_tables(&self.db)?;
        if tables.is_empty() {
            return Ok(out);
        }

        // Gather per-table purgeable `(oldest_ts, row_prefix, all_versions)` queues, sorted oldest first.
        let mut per_table_queues: Vec<(String, std::collections::VecDeque<(u64, Vec<u8>, u64)>)> = Vec::new();
        for tbl in &tables {
            let queue = collect_table_purgeable_versions(&self.db, tbl, max_pin)?;
            if !queue.is_empty() {
                per_table_queues.push((tbl.clone(), queue));
            }
        }

        let mut current_bytes = initial.approx_bytes;
        let mut max_purged_horizon = self.snapshot_manager.gc_low_watermark();
        let mut batch = WriteBatch::default();
        let mut batch_ops = 0usize;
        let mut purged = 0u64;

        while current_bytes > budget && !per_table_queues.is_empty() {
            let mut progressed = false;
            for (_, queue) in &mut per_table_queues {
                if current_bytes <= budget {
                    break;
                }
                let Some((purge_ts, row_prefix, keep_horizon)) = queue.pop_front() else {
                    continue;
                };
                progressed = true;
                // Advance horizon monotonically to `keep_horizon` BEFORE deleting `purge_ts < keep_horizon`
                // (or `purge_ts <= keep_horizon` for deleted rows) so no `AS OF` can observe a pruned chain.
                let candidate_horizon = self.clamp_horizon(keep_horizon)?;
                if purge_ts > candidate_horizon {
                    continue;
                }
                if candidate_horizon > max_purged_horizon {
                    self.notify_before_horizon_advance(candidate_horizon, None)?;
                    max_purged_horizon = candidate_horizon;
                    self.gate
                        .put(&self.db, LOW_WATERMARK_KEY, max_purged_horizon.to_be_bytes(), None)
                        .map_err(|e| Error::storage(format!("version-gc: failed to persist watermark: {e}")))?;
                    self.snapshot_manager.set_gc_low_watermark(max_purged_horizon);
                }

                let mut vkey = Vec::with_capacity(row_prefix.len() + 20);
                vkey.extend_from_slice(&row_prefix);
                vkey.extend_from_slice(purge_ts.to_string().as_bytes());
                let mut ikey = Vec::with_capacity(row_prefix.len() + 26);
                ikey.extend_from_slice(b"v_idx:");
                if let Some(tail) = row_prefix.get(2..) {
                    ikey.extend_from_slice(tail);
                }
                ikey.extend_from_slice(format!("{:020}", u64::MAX - purge_ts).as_bytes());

                let reclaimed = self
                    .db
                    .get(&vkey)
                    .ok()
                    .flatten()
                    .map(|v| (vkey.len() + v.len() + ikey.len() + 8) as u64)
                    .unwrap_or((vkey.len() + ikey.len() + 8) as u64);
                batch.delete(&vkey);
                batch.delete(&ikey);
                batch_ops += 2;
                purged += 1;
                current_bytes = current_bytes.saturating_sub(reclaimed);

                if batch_ops >= DELETE_BATCH_KEYS {
                    let owned = std::mem::take(&mut batch);
                    self.gate
                        .write(&self.db, owned, None)
                        .map_err(|e| Error::storage(format!("version-gc budget delete batch: {e}")))?;
                    batch_ops = 0;
                }
            }
            per_table_queues.retain(|(_, q)| !q.is_empty());
            if !progressed {
                break;
            }
        }

        if batch_ops > 0 {
            self.gate
                .write(&self.db, batch, None)
                .map_err(|e| Error::storage(format!("version-gc budget delete batch: {e}")))?;
        }

        if purged > 0 {
            let _ = self.snapshot_manager.gc_old_snapshots();
            let _ = self.compact_history(None);
            let after = version_storage_stats(&self.db)?.approx_bytes;
            out.bytes_after = after;
            out.versions_purged = purged;
            out.new_horizon = Some(max_purged_horizon);
            let msg = format!(
                "history budget exceeded ({} > {} bytes); purged {} version(s), new history_horizon = {}",
                initial.approx_bytes, budget, purged, max_purged_horizon
            );
            warn!("version-gc: {}", msg);
            self.record_event(msg);
        }

        Ok(out)
    }

    fn enforce_per_table_retentions_locked(&self) -> Result<u64> {
        let mut deleted_total = 0u64;
        let mut opts = super::time_travel::bounded_read_options(TABLE_RETENTION_PREFIX);
        opts.fill_cache(false);
        opts.set_readahead_size(2 * 1024 * 1024);
        let mut iter = self.db.raw_iterator_opt(opts);
        iter.seek(TABLE_RETENTION_PREFIX);
        let km = super::tde::key_manager_for_db(&self.db);
        let mut overrides: Vec<(String, u64)> = Vec::new();
        while iter.valid() {
            let Some(key) = iter.key() else { break };
            if !key.starts_with(TABLE_RETENTION_PREFIX) {
                break;
            }
            let Some(val) = iter.value() else { break };
            let tbl = key
                .get(TABLE_RETENTION_PREFIX.len()..)
                .and_then(|b| std::str::from_utf8(b).ok());
            let decoded = super::tde::open_ref(km.as_deref(), key, val)?;
            let secs = <[u8; 8]>::try_from(decoded.as_ref()).ok().map(u64::from_be_bytes);
            if let (Some(tbl), Some(secs)) = (tbl, secs) {
                overrides.push((tbl.to_string(), secs));
            }
            iter.next();
        }
        iter.status()
            .map_err(|e| Error::storage(format!("version-gc table retention scan: {e}")))?;

        let _allowed = super::table_locks::allow_unlocked_row_writes("version GC per-table retention");
        for (table, secs) in overrides {
            let cutoff_secs = chrono::Utc::now().timestamp() - secs as i64;
            let Some(ret_ts) = self.retention_horizon(cutoff_secs)? else {
                continue;
            };
            let horizon = self.clamp_horizon(ret_ts)?;
            let queue = collect_table_purgeable_versions(&self.db, &table, horizon)?;
            if queue.is_empty() {
                continue;
            }
            self.notify_before_horizon_advance(horizon, Some(&table))?;
            let mut batch = WriteBatch::default();
            for (purge_ts, row_prefix, keep_ts) in queue {
                if keep_ts > horizon || purge_ts > horizon {
                    continue;
                }
                let mut vkey = Vec::with_capacity(row_prefix.len() + 20);
                vkey.extend_from_slice(&row_prefix);
                vkey.extend_from_slice(purge_ts.to_string().as_bytes());
                let mut ikey = Vec::with_capacity(row_prefix.len() + 26);
                ikey.extend_from_slice(b"v_idx:");
                if let Some(tail) = row_prefix.get(2..) {
                    ikey.extend_from_slice(tail);
                }
                ikey.extend_from_slice(format!("{:020}", u64::MAX - purge_ts).as_bytes());
                batch.delete(&vkey);
                batch.delete(&ikey);
                deleted_total += 1;
            }
            if deleted_total > 0 {
                self.gate
                    .write(&self.db, batch, None)
                    .map_err(|e| Error::storage(format!("version-gc per-table delete: {e}")))?;
            }
        }
        Ok(deleted_total)
    }

    /// Compute history statistics for a single table (`hdb_table_stats`).
    pub fn table_history_stats(&self, table: &str) -> Result<TableHistoryStats> {
        let mut stats = TableHistoryStats {
            effective_horizon_ts: self.history_horizon(),
            retention_secs: self.get_table_history_retention(table)?,
            ..Default::default()
        };
        let v_prefix = format!("v:{table}:").into_bytes();
        let mut v_opts = super::time_travel::bounded_read_options(&v_prefix);
        v_opts.fill_cache(false);
        v_opts.set_readahead_size(2 * 1024 * 1024);
        let mut iter = self.db.raw_iterator_opt(v_opts);
        iter.seek(&v_prefix);
        while iter.valid() {
            let Some(key) = iter.key() else { break };
            if !key.starts_with(&v_prefix) {
                break;
            }
            let Some(val) = iter.value() else { break };
            stats.version_keys += 1;
            stats.approx_bytes += (key.len() + val.len()) as u64;
            if let Some(colon) = key.iter().rposition(|b| *b == b':') {
                if let Some(ts) = key
                    .get(colon + 1..)
                    .and_then(|b| std::str::from_utf8(b).ok())
                    .and_then(|s| s.parse::<u64>().ok())
                {
                    if ts >= stats.effective_horizon_ts {
                        stats.oldest_version_ts = Some(stats.oldest_version_ts.map_or(ts, |prev| prev.min(ts)));
                    }
                }
            }
            iter.next();
        }
        iter.status()
            .map_err(|e| Error::storage(format!("table history stats scan: {e}")))?;
        let idx_prefix = format!("v_idx:{table}:").into_bytes();
        let mut idx_opts = super::time_travel::bounded_read_options(&idx_prefix);
        idx_opts.fill_cache(false);
        idx_opts.set_readahead_size(2 * 1024 * 1024);
        let mut idx_iter = self.db.raw_iterator_opt(idx_opts);
        idx_iter.seek(&idx_prefix);
        while idx_iter.valid() {
            let Some(key) = idx_iter.key() else { break };
            if !key.starts_with(&idx_prefix) {
                break;
            }
            let Some(val) = idx_iter.value() else { break };
            stats.version_index_keys += 1;
            stats.approx_bytes += (key.len() + val.len()) as u64;
            idx_iter.next();
        }
        idx_iter
            .status()
            .map_err(|e| Error::storage(format!("table history idx scan: {e}")))?;
        Ok(stats)
    }

    fn run_cycle_locked(&self) -> Result<VersionGcCycleStats> {
        let Some(retention_secs) = self.config.retention_secs else {
            return Ok(VersionGcCycleStats {
                finished_pass: true,
                ..Default::default()
            });
        };

        // 1. Retention horizon: newest logical ts provably older than the
        //    wall-clock cutoff. Nothing datable that far back → no GC.
        let cutoff_secs = chrono::Utc::now().timestamp() - retention_secs as i64;
        let Some(retention_ts) = self.retention_horizon(cutoff_secs)? else {
            return Ok(VersionGcCycleStats {
                finished_pass: true,
                ..Default::default()
            });
        };

        // 2. Clamp by pinned snapshots.
        let horizon = self.clamp_horizon(retention_ts)?;

        // 3. Publish the watermark BEFORE deleting (see module docs: after
        //    a crash, "error too eagerly" is safe; "read a pruned chain"
        //    is not). Monotonic.
        if horizon > self.snapshot_manager.gc_low_watermark() {
            self.notify_before_horizon_advance(horizon, None)?;
            self.gate
                .put(&self.db, LOW_WATERMARK_KEY, horizon.to_be_bytes(), None)
                .map_err(|e| Error::storage(format!("version-gc: failed to persist watermark: {}", e)))?;
            self.snapshot_manager.set_gc_low_watermark(horizon);
        }

        // 4. Second look (closes the pin race): a reader pins BEFORE
        //    validating against the watermark, and the watermark store
        //    above precedes this re-read — so either we see the pin here,
        //    or the reader sees the new watermark and errors. Same for
        //    CREATE BRANCH (it pins its anchor while persisting).
        let delete_horizon = self.clamp_horizon(horizon)?;

        // 5. Collect.
        let mut stats = self.collect_below(delete_horizon)?;
        stats.horizon = Some(delete_horizon);

        // 6. The `snapshot:` records below the watermark resolve only to reads
        //    it refuses: the snapshot GC deletes them, a bounded number a call
        //    (`SnapshotManager::gc_old_snapshots`). Run here too, so they go
        //    on a store that registers too few snapshots to trigger it.
        if let Err(e) = self.snapshot_manager.gc_old_snapshots() {
            warn!(
                "version-gc: deleting snapshot records below the watermark failed: {}",
                e
            );
        }

        if stats.versions_deleted > 0 {
            debug!(
                horizon = delete_horizon,
                deleted = stats.versions_deleted,
                scanned = stats.keys_scanned,
                finished = stats.finished_pass,
                "version-gc cycle"
            );
        }
        Ok(stats)
    }

    /// Newest logical timestamp known to be older than `cutoff_secs`
    /// (wallclock), from snapshot metadata + in-memory + persisted anchors.
    /// Also prunes persisted anchors strictly behind the chosen one.
    fn retention_horizon(&self, cutoff_secs: i64) -> Result<Option<u64>> {
        let mut best = self
            .snapshot_manager
            .max_snapshot_ts_at_or_before_wallclock(cutoff_secs);

        {
            let anchors = self.memory_anchors.lock();
            for (secs, ts) in anchors.iter() {
                if *secs <= cutoff_secs {
                    best = Some(best.map_or(*ts, |b| b.max(*ts)));
                }
            }
        }

        // Persisted anchors (survive restarts; keys sort by unix seconds).
        let mut stale_anchor_keys: Vec<Vec<u8>> = Vec::new();
        let mut best_anchor: Option<(Vec<u8>, u64)> = None;
        let mut anchor_opts = super::time_travel::bounded_read_options(ANCHOR_PREFIX);
        anchor_opts.fill_cache(false);
        anchor_opts.set_readahead_size(2 * 1024 * 1024);
        let mut iter = self.db.raw_iterator_opt(anchor_opts);
        iter.seek(ANCHOR_PREFIX);
        while iter.valid() {
            let Some(key) = iter.key() else { break };
            if !key.starts_with(ANCHOR_PREFIX) {
                break;
            }
            let Some(secs) = parse_anchor_secs(key) else {
                iter.next();
                continue;
            };
            if secs > cutoff_secs {
                break;
            }
            let Some(value) = iter.value() else { break };
            let Some(bytes) = value.get(0..8).and_then(|b| <[u8; 8]>::try_from(b).ok()) else {
                iter.next();
                continue;
            };
            let ts = u64::from_be_bytes(bytes);
            if let Some((prev_key, _)) = best_anchor.take() {
                stale_anchor_keys.push(prev_key);
            }
            best_anchor = Some((key.to_vec(), ts));
            iter.next();
        }
        iter.status()
            .map_err(|e| Error::storage(format!("version-gc anchor scan: {}", e)))?;
        if let Some((_, ts)) = &best_anchor {
            best = Some(best.map_or(*ts, |b| b.max(*ts)));
        }
        if !stale_anchor_keys.is_empty() {
            let mut batch = WriteBatch::default();
            for key in stale_anchor_keys {
                batch.delete(&key);
            }
            self.gate
                .write(&self.db, batch, None)
                .map_err(|e| Error::storage(format!("version-gc anchor prune: {}", e)))?;
        }

        Ok(best)
    }

    /// min(candidate, pinned snapshots). A `CREATE BRANCH … AS OF` holds its pin
    /// while it materializes; a branch that exists needs no history.
    fn clamp_horizon(&self, candidate: u64) -> Result<u64> {
        let mut horizon = candidate;

        if let Some(pin_min) = self.conflict_registry.min_pinned_snapshot() {
            horizon = horizon.min(pin_min);
        }

        Ok(horizon)
    }

    /// Sprinter 6bc4a4040eb7 (B4): when the newest event of the row of `prefix`
    /// (`v:{table}:{row_id}:`) at or below `horizon` is its delete, its events at or
    /// below the horizon, newest first. `None` for any other row: one seek.
    fn probe_row_index(&self, v_prefix: &[u8], horizon: u64, max_older_idx: usize) -> Result<RowIndexProbe> {
        let Some(row) = v_prefix.get(2..) else {
            return Ok(RowIndexProbe::Unindexed);
        };
        let mut index_prefix = Vec::with_capacity(row.len() + 6);
        index_prefix.extend_from_slice(b"v_idx:");
        index_prefix.extend_from_slice(row);
        let mut seek = index_prefix.clone();
        seek.extend_from_slice(format!("{:020}", u64::MAX - horizon).as_bytes());
        let mut idx_opts = super::time_travel::bounded_read_options(&index_prefix);
        idx_opts.fill_cache(false);
        let mut iter = self.db.raw_iterator_opt(idx_opts);
        iter.seek(&seek);
        if !iter.valid() {
            iter.status()
                .map_err(|e| Error::storage(format!("version-gc index scan: {}", e)))?;
            return Ok(RowIndexProbe::Unindexed);
        }
        let Some(first_key) = iter.key() else {
            return Ok(RowIndexProbe::Unindexed);
        };
        if !first_key.starts_with(&index_prefix) {
            iter.status()
                .map_err(|e| Error::storage(format!("version-gc index scan: {}", e)))?;
            return Ok(RowIndexProbe::Unindexed);
        }
        let first_val = iter.value().unwrap_or(&[]);
        if super::time_travel::is_delete_event(first_val) {
            let mut events = vec![first_key.to_vec()];
            iter.next();
            while iter.valid() {
                let Some(key) = iter.key() else { break };
                if !key.starts_with(&index_prefix) {
                    break;
                }
                events.push(key.to_vec());
                iter.next();
            }
            iter.status()
                .map_err(|e| Error::storage(format!("version-gc index scan: {}", e)))?;
            return Ok(RowIndexProbe::DeletedRow { events });
        }
        let Some(keep_indexed) = first_key
            .get(index_prefix.len()..)
            .and_then(|b| std::str::from_utf8(b).ok())
            .and_then(|s| s.parse::<u64>().ok())
            .map(|rev| u64::MAX - rev)
        else {
            return Ok(RowIndexProbe::Unindexed);
        };
        let mut older_index_keys = Vec::new();
        iter.next();
        while iter.valid() {
            let Some(key) = iter.key() else { break };
            if !key.starts_with(&index_prefix) {
                break;
            }
            older_index_keys.push(key.to_vec());
            if older_index_keys.len() >= max_older_idx {
                break;
            }
            iter.next();
        }
        iter.status()
            .map_err(|e| Error::storage(format!("version-gc index scan: {}", e)))?;
        Ok(RowIndexProbe::Live {
            keep_indexed,
            older_index_keys,
        })
    }

    /// Scan the `v:` keyspace from the cursor and delete, per row, every
    /// version strictly older than the newest version at-or-below
    /// `horizon` (plus any superseded `v_idx:` twin). Bounded both across
    /// and within hot rows by `max_versions_per_cycle` / `scan_budget`.
    fn collect_below(&self, horizon: u64) -> Result<VersionGcCycleStats> {
        // Spec R5.1, the detector's allow-list: this deletes history below every
        // pinned snapshot, never a row and never a version a reader or a DDL's rewrite
        // can still need, so a schema statement beside it has nothing to lose. Taking
        // the lock would make GC wait for DDL, and DDL for GC, for no reason.
        let _allowed = super::table_locks::allow_unlocked_row_writes("version GC");
        let mut stats = VersionGcCycleStats::default();
        let max_deletes = self.config.max_versions_per_cycle.max(1);
        let scan_budget = max_deletes.saturating_mul(SCAN_BOUND_FACTOR).max(65_536);

        let start_key: Vec<u8> = self.cursor.lock().clone().unwrap_or_else(|| b"v:".to_vec());

        // total_order_seek: the column family uses a fixed 5-byte prefix
        // extractor; a cross-prefix scan over the whole `v:` range needs
        // total-order iteration.
        let mut scan_opts = super::time_travel::bounded_read_options(b"v:");
        scan_opts.fill_cache(false);
        scan_opts.set_readahead_size(2 * 1024 * 1024);
        let mut iter = self.db.raw_iterator_opt(scan_opts);
        iter.seek(&start_key);

        let mut batch = WriteBatch::default();
        let mut batch_keys = 0usize;
        let mut group_prefix: Vec<u8> = Vec::new();
        let mut probe = RowIndexProbe::Unindexed;
        // Streaming running max `(ts, v_key)` at-or-below `horizon` for the
        // active group; an empty `v_key` marks `keep_indexed` (never deleted).
        let mut anchor: Option<(u64, Vec<u8>)> = None;
        let mut next_cursor: Option<Vec<u8>> = None;
        let mut finished_pass = true;

        let flush = |batch: &mut WriteBatch, batch_keys: &mut usize, db: &DB, gate: &WriteGate| -> Result<()> {
            if *batch_keys > 0 {
                let owned = std::mem::take(batch);
                gate.write(db, owned, None)
                    .map_err(|e| Error::storage(format!("version-gc delete batch: {}", e)))?;
                *batch_keys = 0;
            }
            Ok(())
        };

        let delete_events = |probe: &mut RowIndexProbe,
                             batch: &mut WriteBatch,
                             batch_keys: &mut usize,
                             stats: &mut VersionGcCycleStats|
         -> Result<()> {
            if let RowIndexProbe::DeletedRow { ref mut events } = probe {
                for event in events.drain(..) {
                    batch.delete(&event);
                    stats.index_entries_deleted += 1;
                    *batch_keys += 1;
                    if *batch_keys >= DELETE_BATCH_KEYS {
                        flush(batch, batch_keys, &self.db, &self.gate)?;
                    }
                }
            }
            Ok(())
        };

        while iter.valid() {
            let Some(key) = iter.key() else { break };
            if !key.starts_with(b"v:") {
                // End of the `v:` range (`v_idx:` sorts after `v:`).
                break;
            }

            // Split `v:{table}:{row_id}:{ts}` at the LAST ':'.
            let Some(last_colon) = key.iter().rposition(|b| *b == b':') else {
                iter.next();
                continue;
            };
            let (Some(prefix), Some(ts_bytes)) = (key.get(..=last_colon), key.get(last_colon + 1..)) else {
                iter.next();
                continue;
            };
            let Some(ts) = std::str::from_utf8(ts_bytes).ok().and_then(|s| s.parse::<u64>().ok()) else {
                iter.next();
                continue; // never touch keys we can't parse
            };

            if prefix != group_prefix.as_slice() {
                if !group_prefix.is_empty() {
                    // The previous group finished cleanly: safe to drop its delete markers.
                    delete_events(&mut probe, &mut batch, &mut batch_keys, &mut stats)?;
                }
                if stats.versions_deleted >= max_deletes as u64 || stats.keys_scanned >= scan_budget as u64 {
                    group_prefix.clear();
                    probe = RowIndexProbe::Unindexed;
                    next_cursor = Some(key.to_vec());
                    finished_pass = false;
                    break;
                }
                group_prefix = prefix.to_vec();
                probe = self.probe_row_index(&group_prefix, horizon, max_deletes)?;
                anchor = match &probe {
                    RowIndexProbe::Live { keep_indexed, .. } => Some((*keep_indexed, Vec::new())),
                    RowIndexProbe::Unindexed | RowIndexProbe::DeletedRow { .. } => None,
                };
                if let RowIndexProbe::Live {
                    ref mut older_index_keys,
                    ..
                } = probe
                {
                    for idx_key in older_index_keys.drain(..) {
                        batch.delete(&idx_key);
                        stats.index_entries_deleted += 1;
                        batch_keys += 1;
                        if batch_keys >= DELETE_BATCH_KEYS {
                            flush(&mut batch, &mut batch_keys, &self.db, &self.gate)?;
                        }
                    }
                }
            } else if stats.versions_deleted >= max_deletes as u64 || stats.keys_scanned >= scan_budget as u64 {
                // Mid-row budget break: leave `DeletedRow` events intact for the
                // next bounded cycle to finish deleting the remaining `v:` keys.
                next_cursor = Some(key.to_vec());
                finished_pass = false;
                break;
            }

            stats.keys_scanned += 1;
            if ts <= horizon {
                match &probe {
                    RowIndexProbe::DeletedRow { .. } => {
                        batch.delete(key);
                        stats.versions_deleted += 1;
                        batch_keys += 1;
                    }
                    RowIndexProbe::Unindexed | RowIndexProbe::Live { .. } => match &mut anchor {
                        None => {
                            anchor = Some((ts, key.to_vec()));
                        }
                        Some((anc_ts, anc_key)) if ts > *anc_ts => {
                            if !anc_key.is_empty() {
                                batch.delete(anc_key.as_slice());
                                stats.versions_deleted += 1;
                                batch_keys += 1;
                            }
                            *anc_ts = ts;
                            anc_key.clear();
                            anc_key.extend_from_slice(key);
                        }
                        Some((anc_ts, anc_key)) if anc_key.is_empty() && ts == *anc_ts => {
                            // `ts == keep_indexed`; retained via `keep_indexed` above.
                        }
                        Some(_) => {
                            batch.delete(key);
                            stats.versions_deleted += 1;
                            batch_keys += 1;
                        }
                    },
                }
                if batch_keys >= DELETE_BATCH_KEYS {
                    flush(&mut batch, &mut batch_keys, &self.db, &self.gate)?;
                }
            }
            iter.next();
        }
        iter.status()
            .map_err(|e| Error::storage(format!("version-gc scan: {}", e)))?;

        if finished_pass && !group_prefix.is_empty() {
            delete_events(&mut probe, &mut batch, &mut batch_keys, &mut stats)?;
        }
        flush(&mut batch, &mut batch_keys, &self.db, &self.gate)?;

        *self.cursor.lock() = next_cursor;
        stats.finished_pass = finished_pass;
        Ok(stats)
    }
}

enum RowIndexProbe {
    Unindexed,
    DeletedRow {
        events: Vec<Vec<u8>>,
    },
    Live {
        keep_indexed: u64,
        older_index_keys: Vec<Vec<u8>>,
    },
}

/// Count `v:` / `v_idx:` keys and their approximate byte footprint.
pub fn version_storage_stats(db: &DB) -> Result<VersionStorageStats> {
    let mut stats = VersionStorageStats::default();
    for (prefix, counter) in [(b"v:".as_slice(), 0usize), (b"v_idx:".as_slice(), 1usize)] {
        let mut opts = super::time_travel::bounded_read_options(prefix);
        opts.fill_cache(false);
        opts.set_readahead_size(2 * 1024 * 1024);
        let mut iter = db.raw_iterator_opt(opts);
        iter.seek(prefix);
        while iter.valid() {
            let Some(key) = iter.key() else { break };
            if !key.starts_with(prefix) {
                break;
            }
            let Some(value) = iter.value() else { break };
            // The `v:` range scan must not double-count `v_idx:` (it
            // doesn't: `v_idx:` does not start with `v:`).
            if counter == 0 {
                stats.version_keys += 1;
            } else {
                stats.version_index_keys += 1;
            }
            stats.approx_bytes += (key.len() + value.len()) as u64;
            iter.next();
        }
        iter.status()
            .map_err(|e| Error::storage(format!("version stats scan: {}", e)))?;
    }
    Ok(stats)
}

fn combine_budgets(bytes: Option<u64>, volume_cap: Option<u64>) -> Option<u64> {
    match (bytes, volume_cap) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn volume_percent_bytes(path: Option<&std::path::Path>, pct: f64) -> Option<u64> {
    if !(pct > 0.0 && pct <= 100.0) {
        return None;
    }
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let check_path = path.unwrap_or_else(|| std::path::Path::new("."));
        let probe = if check_path.exists() {
            check_path
        } else {
            check_path.parent().unwrap_or_else(|| std::path::Path::new("."))
        };
        let c_path = CString::new(probe.as_os_str().as_bytes()).ok()?;
        let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
        if rc != 0 {
            return None;
        }
        let total = (stat.f_blocks as u128).saturating_mul(stat.f_frsize as u128);
        let budget = ((total as f64) * (pct / 100.0)) as u64;
        Some(budget)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

fn list_version_tables(db: &DB) -> Result<Vec<String>> {
    let mut out = std::collections::BTreeSet::new();
    let mut opts = super::time_travel::bounded_read_options(b"v:");
    opts.fill_cache(false);
    opts.set_readahead_size(2 * 1024 * 1024);
    let mut iter = db.raw_iterator_opt(opts);
    iter.seek(b"v:");
    while iter.valid() {
        let Some(key) = iter.key() else { break };
        if !key.starts_with(b"v:") {
            break;
        }
        let Some(rest) = key.get(2..) else {
            iter.next();
            continue;
        };
        let Some(last_colon) = rest.iter().rposition(|b| *b == b':') else {
            iter.next();
            continue;
        };
        let Some(without_ts) = rest.get(..last_colon) else {
            iter.next();
            continue;
        };
        let Some(row_colon) = without_ts.iter().rposition(|b| *b == b':') else {
            iter.next();
            continue;
        };
        if let Some(tbl) = without_ts.get(..row_colon).and_then(|b| std::str::from_utf8(b).ok()) {
            if !tbl.is_empty() {
                out.insert(tbl.to_string());
            }
        }
        iter.next();
    }
    iter.status()
        .map_err(|e| Error::storage(format!("version table scan: {e}")))?;
    Ok(out.into_iter().collect())
}

/// Collect purgeable `(purge_ts, row_prefix, needed_horizon)` tuples for `table` up to `max_pin`,
/// sorted oldest `purge_ts` first so budget purge evicts the oldest snapshots first.
fn collect_table_purgeable_versions(
    db: &DB,
    table: &str,
    max_pin: u64,
) -> Result<std::collections::VecDeque<(u64, Vec<u8>, u64)>> {
    let prefix_bytes = format!("v:{table}:").into_bytes();
    let mut opts = super::time_travel::bounded_read_options(&prefix_bytes);
    opts.fill_cache(false);
    opts.set_readahead_size(2 * 1024 * 1024);
    let mut iter = db.raw_iterator_opt(opts);
    iter.seek(&prefix_bytes);
    let mut groups: Vec<(Vec<u8>, Vec<u64>)> = Vec::new();
    while iter.valid() {
        let Some(key) = iter.key() else { break };
        if !key.starts_with(&prefix_bytes) {
            break;
        }
        let Some(last_colon) = key.iter().rposition(|b| *b == b':') else {
            iter.next();
            continue;
        };
        let Some(row_prefix) = key.get(..=last_colon) else {
            iter.next();
            continue;
        };
        let Some(ts) = key
            .get(last_colon + 1..)
            .and_then(|b| std::str::from_utf8(b).ok())
            .and_then(|s| s.parse::<u64>().ok())
        else {
            iter.next();
            continue;
        };
        if let Some((last_prefix, versions)) = groups.last_mut() {
            if last_prefix.as_slice() == row_prefix {
                versions.push(ts);
                iter.next();
                continue;
            }
        }
        groups.push((row_prefix.to_vec(), vec![ts]));
        iter.next();
    }
    iter.status()
        .map_err(|e| Error::storage(format!("version purge scan: {e}")))?;

    let mut candidates: Vec<(u64, Vec<u8>, u64)> = Vec::new();
    for (row_prefix, mut versions) in groups {
        versions.sort_unstable();
        versions.dedup();
        // Every version `v_i` that has a successor `v_{i+1} <= max_pin` can be purged once
        // the horizon advances to `v_{i+1}` (keeping `v_{i+1}` as the exact baseline at `v_{i+1}`).
        for pair in versions.windows(2) {
            if let [older, newer] = pair {
                if *newer <= max_pin {
                    candidates.push((*older, row_prefix.clone(), *newer));
                }
            }
        }
    }
    candidates.sort_unstable_by_key(|(older, _, _)| *older);
    Ok(candidates.into())
}

fn anchor_key(unix_secs: i64) -> Vec<u8> {
    let mut key = Vec::with_capacity(ANCHOR_PREFIX.len() + 20);
    key.extend_from_slice(ANCHOR_PREFIX);
    key.extend_from_slice(format!("{:020}", unix_secs.max(0)).as_bytes());
    key
}

fn parse_anchor_secs(key: &[u8]) -> Option<i64> {
    std::str::from_utf8(key.get(ANCHOR_PREFIX.len()..)?)
        .ok()?
        .parse::<i64>()
        .ok()
}

/// Background collector thread. Polls shutdown every 100ms so engine drop
/// joins promptly; runs one bounded cycle per interval.
pub struct VersionGcWorker {
    shutdown: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl VersionGcWorker {
    pub fn start(gc: Arc<VersionGc>, interval_secs: u64) -> Self {
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_clone = Arc::clone(&shutdown);
        // The retention clock starts now, not after the first interval. Written here and
        // not by the thread: once a database is open, nothing writes to it unasked
        // before that interval is over.
        gc.record_time_anchor();

        let handle = std::thread::Builder::new()
            .name("version-gc".into())
            .spawn(move || {
                info!(interval_secs, "version-gc worker started");
                let slices_per_interval = interval_secs.saturating_mul(10).max(1);
                'outer: loop {
                    for _ in 0..slices_per_interval {
                        if shutdown_clone.load(Ordering::Relaxed) {
                            break 'outer;
                        }
                        std::thread::sleep(std::time::Duration::from_millis(100));
                    }
                    if shutdown_clone.load(Ordering::Relaxed) {
                        break;
                    }
                    if let Err(e) = gc.run_cycle() {
                        warn!("version-gc cycle failed: {}", e);
                    }
                }
                debug!("version-gc worker stopped");
            })
            .ok();

        Self { shutdown, handle }
    }

    pub fn stop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for VersionGcWorker {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn test_gc(dir: &std::path::Path, max_versions_per_cycle: usize) -> VersionGc {
        let db = Arc::new(DB::open_default(dir).unwrap());
        let gate = WriteGate::open();
        let snapshot_manager = Arc::new(SnapshotManager::new(Arc::clone(&db), Arc::clone(&gate)));
        let conflict_registry = Arc::new(WriteConflictRegistry::new());
        let timestamp = Arc::new(crate::storage::LogicalClock::new(100_000));
        let config = VersionGcConfig {
            max_versions_per_cycle,
            data_dir: Some(dir.to_path_buf()),
            ..VersionGcConfig::default()
        };
        VersionGc::new(db, gate, snapshot_manager, conflict_registry, timestamp, config)
    }

    #[test]
    fn collect_below_bounds_80k_unindexed_hot_row_and_converges() {
        let tmp = tempfile::tempdir().unwrap();
        let gc = test_gc(tmp.path(), 4_000);

        let mut batch = WriteBatch::default();
        for ts in 1..=80_000u64 {
            let key = format!("v:bench:1:{ts}");
            batch.put(key.as_bytes(), ts.to_le_bytes());
            if ts % 10_000 == 0 {
                gc.db.write(std::mem::take(&mut batch)).unwrap();
            }
        }
        gc.db.write(batch).unwrap();

        let started = std::time::Instant::now();
        let first = gc.collect_below(75_000).unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert!(first.versions_deleted <= 4_000);
        assert!(first.versions_deleted > 0);
        assert_eq!(
            first.index_entries_deleted, 0,
            "C15 unindexed row emits no v_idx tombstones"
        );
        assert!(!first.finished_pass);

        for _ in 0..32 {
            let st = gc.collect_below(75_000).unwrap();
            assert_eq!(st.index_entries_deleted, 0);
            if st.finished_pass {
                break;
            }
        }
        // Final clean pass from start of `v:` merges any per-slice anchors.
        let final_pass = gc.collect_below(75_000).unwrap();
        assert!(final_pass.finished_pass);

        let mut remaining: Vec<u64> = Vec::new();
        for item in gc.db.iterator_opt(
            rocksdb::IteratorMode::From(b"v:bench:1:", rocksdb::Direction::Forward),
            super::super::time_travel::bounded_read_options(b"v:bench:1:"),
        ) {
            let (k, _) = item.unwrap();
            let s = std::str::from_utf8(&k).unwrap();
            remaining.push(s.rsplit(':').next().unwrap().parse().unwrap());
        }
        remaining.sort_unstable();
        let mut expected: Vec<u64> = vec![75_000];
        expected.extend(75_001..=80_000u64);
        assert_eq!(remaining, expected);
    }

    #[test]
    fn collect_below_preserves_keep_and_keep_indexed_and_purges_old_index() {
        let tmp = tempfile::tempdir().unwrap();
        let gc = test_gc(tmp.path(), 50_000);

        let mut batch = WriteBatch::default();
        // v: for ts = 10 (indexed), 20 (unindexed), 30 (indexed), 40 (unindexed), 50 (> horizon)
        for ts in [10u64, 20, 30, 40, 50] {
            batch.put(format!("v:t:7:{ts}").as_bytes(), ts.to_le_bytes());
        }
        for ts in [10u64, 30] {
            let rev = u64::MAX - ts;
            batch.put(format!("v_idx:t:7:{rev:020}").as_bytes(), [0u8; 8]);
        }
        gc.db.write(batch).unwrap();

        let stats = gc.collect_below(45).unwrap();
        assert!(stats.finished_pass);
        assert_eq!(stats.versions_deleted, 2, "ts=10 and ts=20 deleted");
        assert_eq!(stats.index_entries_deleted, 1, "only old indexed ts=10 deleted");

        assert!(gc.db.get(b"v:t:7:10").unwrap().is_none());
        assert!(gc.db.get(b"v:t:7:20").unwrap().is_none());
        assert!(gc.db.get(b"v:t:7:30").unwrap().is_some(), "keep_indexed preserved");
        assert!(gc.db.get(b"v:t:7:40").unwrap().is_some(), "newest <= horizon preserved");
        assert!(gc.db.get(b"v:t:7:50").unwrap().is_some(), "> horizon preserved");
        assert!(
            gc.db.get(format!("v_idx:t:7:{:020}", u64::MAX - 10)).unwrap().is_none(),
            "old index entry deleted"
        );
        assert!(
            gc.db.get(format!("v_idx:t:7:{:020}", u64::MAX - 30)).unwrap().is_some(),
            "keep_indexed index entry preserved"
        );
    }
}
