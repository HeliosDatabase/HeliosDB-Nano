//! Bounded in-memory log of committed writes per `(level, table)` for backward validation
//! and snapshot-validated index probes (`H1`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use dashmap::DashMap;
use parking_lot::Mutex;

use super::read_set::TableKey;
use super::stats::SerializableStats;

/// Above 1,024 rows in one table within one commit, publish `Coarse`.
pub const MAX_PRECISE_ROWS_PER_COMMIT: usize = 1_024;

/// Default global write-log memory cap (64 MiB).
pub const DEFAULT_WRITE_LOG_LIMIT_BYTES: usize = 64 * 1024 * 1024;

/// Announced commit timestamp paired with whether write-log publication was active
/// when the timestamp was minted inside the engine's clock lock.
#[derive(Debug, Clone, Copy)]
pub struct CommitStamp {
    pub ts: u64,
    pub publish: bool,
}

/// One committed entry in a table's write log.
#[derive(Debug, Clone)]
pub enum WriteLogEntry {
    Rows(Vec<u64>),
    Coarse,
    Schema { owner: u64 },
}

impl WriteLogEntry {
    pub fn estimated_bytes(&self) -> usize {
        match self {
            Self::Rows(ids) => std::mem::size_of::<Self>() + ids.capacity().saturating_mul(std::mem::size_of::<u64>()),
            Self::Coarse | Self::Schema { .. } => std::mem::size_of::<Self>(),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct TableLog {
    pub entries: BTreeMap<u64, WriteLogEntry>,
    pub overflow_floor: u64,
    pub bytes: usize,
}

/// Per-engine committed write log.
#[derive(Debug)]
pub struct WriteLog {
    tables: DashMap<TableKey, Mutex<TableLog>>,
    bytes: AtomicUsize,
    entries_count: AtomicUsize,
    publish_ops: AtomicU64,
    limit_bytes: AtomicUsize,
}

impl WriteLog {
    pub fn new(limit_bytes: usize) -> Self {
        Self {
            tables: DashMap::new(),
            bytes: AtomicUsize::new(0),
            entries_count: AtomicUsize::new(0),
            publish_ops: AtomicU64::new(0),
            limit_bytes: AtomicUsize::new(limit_bytes.max(64 * 1024)),
        }
    }

    pub fn set_limit_bytes(&self, limit_bytes: usize) {
        self.limit_bytes.store(limit_bytes.max(64 * 1024), Ordering::Release);
    }

    pub fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }

    pub fn entries_count(&self) -> usize {
        self.entries_count.load(Ordering::Relaxed)
    }

    pub fn clear(&self, stats: &SerializableStats) {
        self.tables.clear();
        self.bytes.store(0, Ordering::Release);
        self.entries_count.store(0, Ordering::Release);
        stats.write_log_bytes.store(0, Ordering::Relaxed);
        stats.write_log_entries.store(0, Ordering::Relaxed);
    }

    pub fn publish_rows(
        &self,
        stamp: &CommitStamp,
        level: u64,
        table: &str,
        row_ids: &[u64],
        stats: &SerializableStats,
    ) {
        if !stamp.publish || row_ids.is_empty() {
            return;
        }
        let entry = if row_ids.len() > MAX_PRECISE_ROWS_PER_COMMIT {
            stats.note_coarse_write(table, Some("commit_over_1024_rows"));
            WriteLogEntry::Coarse
        } else {
            let mut v = Vec::with_capacity(row_ids.len());
            v.extend_from_slice(row_ids);
            WriteLogEntry::Rows(v)
        };
        self.insert_entry(TableKey::new(level, table), stamp.ts, entry, stats);
    }

    pub fn publish_coarse(
        &self,
        stamp: &CommitStamp,
        level: u64,
        table: &str,
        caller: Option<&str>,
        stats: &SerializableStats,
    ) {
        if !stamp.publish {
            return;
        }
        stats.note_coarse_write(table, caller);
        self.insert_entry(TableKey::new(level, table), stamp.ts, WriteLogEntry::Coarse, stats);
    }

    pub fn publish_schema(&self, stamp: &CommitStamp, level: u64, table: &str, owner: u64, stats: &SerializableStats) {
        if !stamp.publish {
            return;
        }
        self.insert_entry(
            TableKey::new(level, table),
            stamp.ts,
            WriteLogEntry::Schema { owner },
            stats,
        );
    }

    fn insert_entry(&self, key: TableKey, ts: u64, entry: WriteLogEntry, stats: &SerializableStats) {
        let added_bytes = entry.estimated_bytes() + 24;
        {
            let bucket = self.tables.entry(key).or_default();
            let mut log = bucket.lock();
            match log.entries.get_mut(&ts) {
                Some(existing) => {
                    let old_est = existing.estimated_bytes();
                    match (existing, entry) {
                        (WriteLogEntry::Schema { .. }, _) => {}
                        (slot, WriteLogEntry::Schema { owner }) => {
                            *slot = WriteLogEntry::Schema { owner };
                        }
                        (WriteLogEntry::Coarse, _) => {}
                        (slot, WriteLogEntry::Coarse) => {
                            *slot = WriteLogEntry::Coarse;
                        }
                        (WriteLogEntry::Rows(ids), WriteLogEntry::Rows(more)) => {
                            if ids.len().saturating_add(more.len()) > MAX_PRECISE_ROWS_PER_COMMIT {
                                *ids = Vec::new();
                                // Upgrade merged entry to Coarse below
                            } else {
                                ids.extend(more);
                            }
                        }
                    }
                    if let Some(WriteLogEntry::Rows(ids)) = log.entries.get(&ts) {
                        if ids.is_empty() {
                            log.entries.insert(ts, WriteLogEntry::Coarse);
                        }
                    }
                    let new_est = log.entries.get(&ts).map_or(0, WriteLogEntry::estimated_bytes);
                    if new_est >= old_est {
                        let diff = new_est - old_est;
                        log.bytes = log.bytes.saturating_add(diff);
                        self.bytes.fetch_add(diff, Ordering::Relaxed);
                    }
                }
                None => {
                    log.entries.insert(ts, entry);
                    log.bytes = log.bytes.saturating_add(added_bytes);
                    self.bytes.fetch_add(added_bytes, Ordering::Relaxed);
                    self.entries_count.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        let total_bytes = self.bytes.load(Ordering::Relaxed);
        stats.write_log_bytes.store(total_bytes, Ordering::Relaxed);
        stats
            .write_log_entries
            .store(self.entries_count.load(Ordering::Relaxed), Ordering::Relaxed);

        if total_bytes > self.limit_bytes.load(Ordering::Relaxed) {
            self.enforce_space_limit(stats);
        } else if self.publish_ops.fetch_add(1, Ordering::Relaxed) & 4095 == 4095 {
            stats.write_log_bytes.store(self.bytes(), Ordering::Relaxed);
        }
    }

    /// Drop entries at or below `floor_ts` (the minimum active snapshot needing the log).
    pub fn trim_at_or_below(&self, floor_ts: u64, stats: &SerializableStats) {
        if floor_ts == 0 {
            return;
        }
        let mut freed_bytes = 0usize;
        let mut freed_entries = 0usize;
        for bucket in self.tables.iter() {
            let mut log = bucket.value().lock();
            while let Some((&oldest_ts, _)) = log.entries.first_key_value() {
                if oldest_ts > floor_ts {
                    break;
                }
                if let Some((_, removed)) = log.entries.pop_first() {
                    let b = removed.estimated_bytes() + 24;
                    log.bytes = log.bytes.saturating_sub(b);
                    freed_bytes = freed_bytes.saturating_add(b);
                    freed_entries += 1;
                }
            }
        }
        if freed_bytes > 0 {
            let _ = self.bytes.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some(cur.saturating_sub(freed_bytes))
            });
        }
        if freed_entries > 0 {
            let _ = self
                .entries_count
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                    Some(cur.saturating_sub(freed_entries))
                });
        }
        stats.write_log_bytes.store(self.bytes(), Ordering::Relaxed);
        stats.write_log_entries.store(self.entries_count(), Ordering::Relaxed);
    }

    fn enforce_space_limit(&self, stats: &SerializableStats) {
        let limit = self.limit_bytes.load(Ordering::Relaxed);
        while self.bytes.load(Ordering::Relaxed) > limit {
            let largest = self
                .tables
                .iter()
                .filter_map(|e| {
                    let log = e.value().lock();
                    (!log.entries.is_empty()).then_some((e.key().clone(), log.bytes))
                })
                .max_by_key(|(_, b)| *b)
                .map(|(k, _)| k);
            let Some(target) = largest else {
                break;
            };
            if let Some(bucket) = self.tables.get(&target) {
                let mut log = bucket.lock();
                let drop_count = (log.entries.len() / 2).max(1);
                let mut freed_b = 0usize;
                let mut freed_e = 0usize;
                for _ in 0..drop_count {
                    let Some((ts, removed)) = log.entries.pop_first() else {
                        break;
                    };
                    log.overflow_floor = log.overflow_floor.max(ts);
                    let b = removed.estimated_bytes() + 24;
                    log.bytes = log.bytes.saturating_sub(b);
                    freed_b = freed_b.saturating_add(b);
                    freed_e += 1;
                }
                if freed_b > 0 {
                    let _ = self.bytes.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                        Some(cur.saturating_sub(freed_b))
                    });
                }
                if freed_e > 0 {
                    let _ = self
                        .entries_count
                        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                            Some(cur.saturating_sub(freed_e))
                        });
                }
                stats.write_log_overflows.fetch_add(1, Ordering::Relaxed);
            } else {
                break;
            }
        }
        stats.write_log_bytes.store(self.bytes(), Ordering::Relaxed);
        stats.write_log_entries.store(self.entries_count(), Ordering::Relaxed);
    }

    pub(crate) fn with_table_log<R>(&self, key: &TableKey, f: impl FnOnce(Option<&TableLog>) -> R) -> R {
        match self.tables.get(key) {
            Some(bucket) => {
                let guard = bucket.lock();
                f(Some(&guard))
            }
            None => f(None),
        }
    }

    /// Collect precise row IDs written to `(level, table)` strictly after `snapshot_ts`
    /// for `H1` snapshot-validated index probes. Returns `None` if an overflow, `Coarse`,
    /// `Schema`, or >`max_rows` entry prevents exact probing (caller falls back to scan).
    pub fn rows_written_since_exact(&self, key: &TableKey, snapshot_ts: u64, max_rows: usize) -> Option<Vec<u64>> {
        let Some(bucket) = self.tables.get(key) else {
            return Some(Vec::new());
        };
        let log = bucket.lock();
        if snapshot_ts < log.overflow_floor {
            return None;
        }
        let mut out = Vec::new();
        for (_ts, entry) in log
            .entries
            .range((std::ops::Bound::Excluded(snapshot_ts), std::ops::Bound::Unbounded))
        {
            match entry {
                WriteLogEntry::Rows(ids) => {
                    if out.len().saturating_add(ids.len()) > max_rows {
                        return None;
                    }
                    out.extend_from_slice(ids);
                }
                WriteLogEntry::Coarse | WriteLogEntry::Schema { .. } => return None,
            }
        }
        out.sort_unstable();
        out.dedup();
        Some(out)
    }

    #[cfg(any(test, feature = "internal-tests"))]
    pub fn has_entry_at(&self, level: u64, table: &str, ts: u64) -> bool {
        let key = TableKey::new(level, table);
        self.tables
            .get(&key)
            .is_some_and(|b| b.lock().entries.contains_key(&ts))
    }
}
