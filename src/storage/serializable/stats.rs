//! Telemetry counters and latency histograms for serializable validation.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::Mutex;

/// Per-table serializable validation counters.
#[derive(Debug, Default)]
pub struct TableSerializableStats {
    pub serialization_failures: AtomicU64,
    pub read_records_collapsed: AtomicU64,
    pub coarse_writes: AtomicU64,
}

/// Snapshot of a microsecond latency histogram.
#[derive(Debug, Clone, Copy, Default)]
pub struct LatencySummary {
    pub count: u64,
    pub p50_micros: u64,
    pub p99_micros: u64,
    pub max_micros: u64,
}

/// Bounded power-of-two bucket histogram for microsecond durations.
#[derive(Debug)]
pub struct MicrosHistogram {
    buckets: [AtomicU64; 24],
    count: AtomicU64,
    max: AtomicU64,
}

impl Default for MicrosHistogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            max: AtomicU64::new(0),
        }
    }
}

impl MicrosHistogram {
    pub fn record(&self, micros: u64) {
        self.count.fetch_add(1, Ordering::Relaxed);
        let idx = if micros == 0 {
            0usize
        } else {
            ((63u32.saturating_sub(micros.leading_zeros())) as usize).min(23)
        };
        if let Some(bucket) = self.buckets.get(idx) {
            bucket.fetch_add(1, Ordering::Relaxed);
        }
        let mut prev = self.max.load(Ordering::Relaxed);
        while micros > prev {
            match self
                .max
                .compare_exchange_weak(prev, micros, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => prev = actual,
            }
        }
    }

    pub fn summary(&self) -> LatencySummary {
        let total = self.count.load(Ordering::Relaxed);
        if total == 0 {
            return LatencySummary::default();
        }
        let p50_target = total.div_ceil(2);
        let p99_target = total.saturating_mul(99).div_ceil(100);
        let mut cumulative = 0u64;
        let mut p50 = 0u64;
        let mut p99 = 0u64;
        let mut p50_set = false;
        for (i, b) in self.buckets.iter().enumerate() {
            cumulative = cumulative.saturating_add(b.load(Ordering::Relaxed));
            let upper = 1u64.checked_shl(i as u32).unwrap_or(u64::MAX);
            if !p50_set && cumulative >= p50_target {
                p50 = upper;
                p50_set = true;
            }
            if cumulative >= p99_target {
                p99 = upper;
                break;
            }
        }
        LatencySummary {
            count: total,
            p50_micros: p50,
            p99_micros: p99,
            max_micros: self.max.load(Ordering::Relaxed),
        }
    }
}

/// Global and per-table serializable statistics.
#[derive(Debug, Default)]
pub struct SerializableStats {
    pub failures_rw_row: AtomicU64,
    pub failures_rw_predicate: AtomicU64,
    pub failures_rw_table: AtomicU64,
    pub failures_schema: AtomicU64,
    pub failures_write_log_overflow: AtomicU64,
    pub failures_validation_budget: AtomicU64,
    pub failures_order_wait_timeout: AtomicU64,
    pub failures_ww_commit: AtomicU64,
    pub failures_ww_row_lock: AtomicU64,
    pub failures_other: AtomicU64,
    pub read_records_collapsed: AtomicU64,
    pub coarse_writes: AtomicU64,
    pub serializable_commits_validated: AtomicU64,
    pub serializable_commits_read_only: AtomicU64,
    pub write_log_bytes: AtomicUsize,
    pub write_log_entries: AtomicUsize,
    pub write_log_overflows: AtomicU64,
    pub active_serializable_transactions: AtomicUsize,
    pub autocommit_retries: AtomicU64,
    pub delta_image_fetch_passes: AtomicU64,
    pub validation_window_micros: MicrosHistogram,
    pub validation_delta_micros: MicrosHistogram,
    tables: DashMap<Arc<str>, Arc<TableSerializableStats>>,
    last_coarse_caller: Mutex<Option<String>>,
}

impl SerializableStats {
    pub fn note_failure(&self, reason: &str, table: Option<&str>) {
        match reason {
            "rw_row" => self.failures_rw_row.fetch_add(1, Ordering::Relaxed),
            "rw_predicate" => self.failures_rw_predicate.fetch_add(1, Ordering::Relaxed),
            "rw_table" => self.failures_rw_table.fetch_add(1, Ordering::Relaxed),
            "schema" => self.failures_schema.fetch_add(1, Ordering::Relaxed),
            "write_log_overflow" => self.failures_write_log_overflow.fetch_add(1, Ordering::Relaxed),
            "validation_budget" => self.failures_validation_budget.fetch_add(1, Ordering::Relaxed),
            "order_wait_timeout" => self.failures_order_wait_timeout.fetch_add(1, Ordering::Relaxed),
            "ww_commit" => self.failures_ww_commit.fetch_add(1, Ordering::Relaxed),
            "ww_row_lock" => self.failures_ww_row_lock.fetch_add(1, Ordering::Relaxed),
            _ => self.failures_other.fetch_add(1, Ordering::Relaxed),
        };
        if let Some(t) = table {
            self.table_entry(t)
                .serialization_failures
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn total_failures(&self) -> u64 {
        self.failures_rw_row.load(Ordering::Relaxed)
            + self.failures_rw_predicate.load(Ordering::Relaxed)
            + self.failures_rw_table.load(Ordering::Relaxed)
            + self.failures_schema.load(Ordering::Relaxed)
            + self.failures_write_log_overflow.load(Ordering::Relaxed)
            + self.failures_validation_budget.load(Ordering::Relaxed)
            + self.failures_order_wait_timeout.load(Ordering::Relaxed)
            + self.failures_ww_commit.load(Ordering::Relaxed)
            + self.failures_ww_row_lock.load(Ordering::Relaxed)
            + self.failures_other.load(Ordering::Relaxed)
    }

    pub fn note_collapse(&self, table: &str) {
        self.read_records_collapsed.fetch_add(1, Ordering::Relaxed);
        self.table_entry(table)
            .read_records_collapsed
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn note_coarse_write(&self, table: &str, caller: Option<&str>) {
        self.coarse_writes.fetch_add(1, Ordering::Relaxed);
        self.table_entry(table).coarse_writes.fetch_add(1, Ordering::Relaxed);
        if let Some(c) = caller {
            *self.last_coarse_caller.lock() = Some(c.to_string());
        }
    }

    pub fn table_stats(&self, table: &str) -> Option<(u64, u64, u64)> {
        self.tables.get(table).map(|entry| {
            (
                entry.serialization_failures.load(Ordering::Relaxed),
                entry.read_records_collapsed.load(Ordering::Relaxed),
                entry.coarse_writes.load(Ordering::Relaxed),
            )
        })
    }

    fn table_entry(&self, table: &str) -> Arc<TableSerializableStats> {
        if let Some(found) = self.tables.get(table) {
            return Arc::clone(found.value());
        }
        Arc::clone(self.tables.entry(Arc::from(table)).or_default().value())
    }
}
