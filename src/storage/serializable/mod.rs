//! Commit-time backward validation (`SERIALIZABLE`) and snapshot-validated index probes (`H1`).
//!
//! Techniques adapted from published literature:
//! - Kung & Robinson (ACM TODS 1981): optimistic backward validation in commit order
//! - Yabandeh & Gómez Ferro (EuroSys 2012, Write-Snapshot Isolation): write-set log validation
//! - Larson et al. (VLDB 2011, Hekaton): predicate validation over MVCC versions
//! - Fekete et al. (ACM TODS 2004/2005): read-only snapshot safety in commit-ordered serial histories

pub mod audit;
pub mod predicate;
pub mod read_set;
pub mod snapshot_probe;
pub mod stats;
pub mod validate;
pub mod write_log;

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use parking_lot::Mutex;

use crate::sql::LogicalExpr;
use crate::{Schema, Value};

use self::predicate::ColBound;
use self::read_set::{PredKind, TableKey, TableReads, TxnReads, DEFAULT_READ_SET_LIMIT_BYTES};
use self::stats::SerializableStats;
use self::write_log::{CommitStamp, WriteLog, DEFAULT_WRITE_LOG_LIMIT_BYTES};

/// Keep write-log publication armed for 10 seconds after the last `SERIALIZABLE` / `REPEATABLE READ`
/// transaction ends so occasional transactions avoid repeated gate arming pauses.
const DEACTIVATION_LINGER: Duration = Duration::from_secs(10);

/// Engine-wide coordinator for `SERIALIZABLE` validation and `H1` snapshot probes.
#[derive(Debug)]
pub struct SerializableRegistry {
    /// Active read-write `SERIALIZABLE` transactions.
    active_ser: AtomicUsize,
    /// Active `REPEATABLE READ` transactions enrolled for `H1` snapshot index probes.
    active_rr: AtomicUsize,
    /// True once armed and before linger expiry.
    armed: AtomicBool,
    /// Monotonic timestamp (nanos since `epoch_instant`) when linger expires after `active == 0`.
    linger_until_ns: AtomicU64,
    /// Minimum snapshot timestamp from which the current armed epoch has complete write-log coverage.
    armed_since_ts: AtomicU64,
    epoch_instant: Instant,
    /// Active snapshots (`txn_id -> snapshot_ts`) pinning write-log entries.
    active_snapshots: DashMap<u64, u64>,
    write_log: WriteLog,
    stats: SerializableStats,
    read_set_limit_bytes: AtomicUsize,
    autocommit_retries: AtomicUsize,
}

impl Default for SerializableRegistry {
    fn default() -> Self {
        Self::new(DEFAULT_READ_SET_LIMIT_BYTES, DEFAULT_WRITE_LOG_LIMIT_BYTES, 3)
    }
}

impl SerializableRegistry {
    pub fn new(read_set_limit_bytes: usize, write_log_limit_bytes: usize, autocommit_retries: usize) -> Self {
        Self {
            active_ser: AtomicUsize::new(0),
            active_rr: AtomicUsize::new(0),
            armed: AtomicBool::new(false),
            linger_until_ns: AtomicU64::new(0),
            armed_since_ts: AtomicU64::new(u64::MAX),
            epoch_instant: Instant::now(),
            active_snapshots: DashMap::new(),
            write_log: WriteLog::new(write_log_limit_bytes),
            stats: SerializableStats::default(),
            read_set_limit_bytes: AtomicUsize::new(read_set_limit_bytes.max(1024)),
            autocommit_retries: AtomicUsize::new(autocommit_retries),
        }
    }

    #[inline]
    pub fn stats(&self) -> &SerializableStats {
        &self.stats
    }

    #[inline]
    pub fn write_log(&self) -> &WriteLog {
        &self.write_log
    }

    #[inline]
    pub fn autocommit_retries(&self) -> usize {
        self.autocommit_retries.load(Ordering::Relaxed)
    }

    pub fn set_limits(&self, read_set_limit_bytes: usize, write_log_limit_bytes: usize, autocommit_retries: usize) {
        self.read_set_limit_bytes
            .store(read_set_limit_bytes.max(1024), Ordering::Release);
        self.write_log.set_limit_bytes(write_log_limit_bytes);
        self.autocommit_retries.store(autocommit_retries, Ordering::Release);
    }

    /// Fast O(1) check called inside the clock lock or `WriteGate` to decide whether
    /// commits must publish into `write_log`.
    #[inline]
    pub fn should_publish(&self) -> bool {
        if !self.armed.load(Ordering::Acquire) {
            return false;
        }
        if self.active_ser.load(Ordering::Acquire) > 0 || self.active_rr.load(Ordering::Acquire) > 0 {
            return true;
        }
        let now_ns = self.now_ns();
        if now_ns <= self.linger_until_ns.load(Ordering::Acquire) {
            return true;
        }
        self.armed.store(false, Ordering::Release);
        self.armed_since_ts.store(u64::MAX, Ordering::Release);
        false
    }

    #[inline]
    pub fn is_log_covering_snapshot(&self, snapshot_ts: u64) -> bool {
        self.armed.load(Ordering::Acquire) && snapshot_ts >= self.armed_since_ts.load(Ordering::Acquire)
    }

    /// Activate write-log tracking BEFORE allocating a transaction's snapshot timestamp.
    /// Returns `true` if this was a cold activation (`armed` transitioned `false -> true`),
    /// so the caller can drain in-flight undeclared writes at `WriteGate`.
    pub fn activate_before_snapshot(&self, is_serializable: bool, current_ts: u64) -> bool {
        if is_serializable {
            let n = self.active_ser.fetch_add(1, Ordering::SeqCst) + 1;
            self.stats.active_serializable_transactions.store(n, Ordering::Relaxed);
        } else {
            self.active_rr.fetch_add(1, Ordering::SeqCst);
        }

        if self.should_publish() {
            return false;
        }
        // Cold activation: clear stale post-linger entries, record coverage start, arm!
        self.write_log.clear(&self.stats);
        let _ = self
            .armed_since_ts
            .compare_exchange(u64::MAX, current_ts, Ordering::SeqCst, Ordering::SeqCst);
        !self.armed.swap(true, Ordering::SeqCst)
    }

    pub fn register_snapshot(&self, txn_id: u64, snapshot_ts: u64) {
        self.active_snapshots.insert(txn_id, snapshot_ts);
        let mut prev = self.armed_since_ts.load(Ordering::Acquire);
        while snapshot_ts < prev {
            match self
                .armed_since_ts
                .compare_exchange_weak(prev, snapshot_ts, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(actual) => prev = actual,
            }
        }
    }

    pub fn deregister_transaction(&self, txn_id: u64, is_serializable: bool) {
        self.active_snapshots.remove(&txn_id);
        let now_ns = self.now_ns();
        let linger_ns = now_ns.saturating_add(DEACTIVATION_LINGER.as_nanos() as u64);
        self.linger_until_ns.store(linger_ns, Ordering::Release);

        if is_serializable {
            let rem = self
                .active_ser
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| Some(v.saturating_sub(1)))
                .unwrap_or(1)
                .saturating_sub(1);
            self.stats
                .active_serializable_transactions
                .store(rem, Ordering::Relaxed);
        } else {
            let _ = self
                .active_rr
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| Some(v.saturating_sub(1)));
        }

        self.trim_log();
    }

    pub fn trim_log(&self) {
        let min_snap = self.active_snapshots.iter().map(|e| *e.value()).min();
        match min_snap {
            Some(floor) => self.write_log.trim_at_or_below(floor, &self.stats),
            None => self.write_log.clear(&self.stats),
        }
    }

    pub fn make_stamp(&self, ts: u64) -> CommitStamp {
        CommitStamp {
            ts,
            publish: self.should_publish(),
        }
    }

    fn now_ns(&self) -> u64 {
        self.epoch_instant.elapsed().as_nanos() as u64
    }
}

/// Per-transaction state attached to `Transaction` for `SERIALIZABLE` (or `REPEATABLE READ` `H1` pin).
#[derive(Debug)]
pub struct SerializableTxn {
    txn_id: u64,
    snapshot_ts: u64,
    is_serializable: bool,
    read_only: bool,
    reads: Mutex<TxnReads>,
    validated_upto: AtomicU64,
    registry: Arc<SerializableRegistry>,
}

impl SerializableTxn {
    pub fn new_serializable(
        txn_id: u64,
        snapshot_ts: u64,
        read_only: bool,
        registry: Arc<SerializableRegistry>,
    ) -> Self {
        let limit = registry.read_set_limit_bytes.load(Ordering::Relaxed);
        if !read_only {
            registry.register_snapshot(txn_id, snapshot_ts);
        }
        Self {
            txn_id,
            snapshot_ts,
            is_serializable: true,
            read_only,
            reads: Mutex::new(TxnReads::new(limit)),
            validated_upto: AtomicU64::new(snapshot_ts),
            registry,
        }
    }

    /// Lightweight pin for `REPEATABLE READ` so `WriteLog` keeps entries since `snapshot_ts` for `H1` probes.
    pub fn new_repeatable_read_pin(txn_id: u64, snapshot_ts: u64, registry: Arc<SerializableRegistry>) -> Self {
        registry.register_snapshot(txn_id, snapshot_ts);
        Self {
            txn_id,
            snapshot_ts,
            is_serializable: false,
            read_only: true,
            reads: Mutex::new(TxnReads::new(1024)),
            validated_upto: AtomicU64::new(snapshot_ts),
            registry,
        }
    }

    #[inline]
    pub fn is_serializable(&self) -> bool {
        self.is_serializable
    }

    #[inline]
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    #[inline]
    pub fn txn_id(&self) -> u64 {
        self.txn_id
    }

    #[inline]
    pub fn snapshot_ts(&self) -> u64 {
        self.snapshot_ts
    }

    #[inline]
    pub fn registry(&self) -> &Arc<SerializableRegistry> {
        &self.registry
    }

    #[inline]
    pub fn validated_upto(&self) -> u64 {
        self.validated_upto.load(Ordering::Acquire)
    }

    pub fn advance_validated_upto(&self, ts: u64) {
        let mut prev = self.validated_upto.load(Ordering::Acquire);
        while ts > prev {
            match self
                .validated_upto
                .compare_exchange_weak(prev, ts, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(actual) => prev = actual,
            }
        }
    }

    pub fn has_reads(&self) -> bool {
        if !self.is_serializable || self.read_only {
            return false;
        }
        !self.reads.lock().is_empty()
    }

    pub fn needs_validation_when_empty(&self) -> bool {
        if !self.is_serializable || self.read_only {
            return false;
        }
        self.reads.lock().needs_validation
    }

    pub fn clone_table_reads(&self) -> Vec<(TableKey, TableReads)> {
        let guard = self.reads.lock();
        guard.tables.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }

    pub fn record_whole(&self, level: u64, table: &str, non_snapshot: bool) {
        if !self.is_serializable || self.read_only {
            return;
        }
        self.reads
            .lock()
            .record_whole(TableKey::new(level, table), non_snapshot);
    }

    pub fn record_schema(&self, level: u64, table: &str) {
        if !self.is_serializable || self.read_only {
            return;
        }
        self.reads.lock().record_schema(TableKey::new(level, table));
    }

    pub fn record_filter(
        &self,
        level: u64,
        table: &str,
        schema: &Schema,
        filter: Option<&LogicalExpr>,
        params: &[Value],
        matched_rows: Option<&[u64]>,
        non_snapshot: bool,
    ) {
        if !self.is_serializable || self.read_only {
            return;
        }
        let key = TableKey::new(level, table);
        let extracted = filter.and_then(|expr| predicate::extract(expr, schema, params));
        let mut guard = self.reads.lock();
        match extracted {
            Some(bounds) => {
                guard.record_predicate(
                    key,
                    PredKind::Rows,
                    bounds,
                    matched_rows,
                    non_snapshot,
                    self.registry.stats(),
                );
            }
            None => {
                guard.record_whole(key, non_snapshot);
            }
        }
    }

    pub fn record_exists_bounds(&self, level: u64, table: &str, bounds: Vec<ColBound>, non_snapshot: bool) {
        if !self.is_serializable || self.read_only {
            return;
        }
        self.reads.lock().record_predicate(
            TableKey::new(level, table),
            PredKind::Exists,
            bounds,
            None,
            non_snapshot,
            self.registry.stats(),
        );
    }
}

impl Drop for SerializableTxn {
    fn drop(&mut self) {
        if self.is_serializable {
            if !self.read_only {
                self.registry.deregister_transaction(self.txn_id, true);
            }
        } else {
            self.registry.deregister_transaction(self.txn_id, false);
        }
    }
}
