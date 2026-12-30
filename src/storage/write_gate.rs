//! The one decision of whether this process may write to a database's RocksDB
//! store.
//!
//! Every storage component that holds the raw `Arc<DB>` — the engine, the
//! logical WAL, the snapshot manager, the branch manager, the version GC,
//! persistent vector indexes, and the stateless helpers the engine hands its
//! handle to — used to be able to write on its own authority. That is harmless
//! on a primary and fatal on a physical standby, whose default column family
//! must stay a byte-for-byte copy of the primary's: a single engine-initiated
//! write (a counter reseed, a snapshot registration, a lazy backfill) moves the
//! standby's sequence number and poisons the replica.
//!
//! So the decision is taken once, at open, from the engine's `OpenMode`, and
//! every raw write site asks this gate instead of calling
//! `DB::write`/`put`/`delete` itself. `tests/write_gate_funnel.rs`
//! fails, naming `file:line`, if a raw write appears anywhere in `src/` outside
//! this module and the two physical-replication modules that own a standby's
//! applier (`replication::physical`, `replication::checkpoint_transfer`; their
//! writes go through the `LocalWriter`, which owns the cursor invariant).
//!
//! # Fencing (spec P5.1 §3.2)
//!
//! The mode is fixed for the gate's lifetime, with ONE transition, made here:
//! a primary that a promoted standby fenced ([`WriteGate::fence`]). From that
//! moment every write is refused with the reason the fence gave — the primary
//! keeps serving reads — and the fence waits for the writes that were already
//! past the gate ([`WriteGate::wait_for_writes`]) before it reads its final
//! sequence, so no write lands after the sequence it reports. The two are one
//! protocol on two atomics: a writer announces itself (`in_flight + 1`) BEFORE
//! it looks at the fence, the fencer raises the fence BEFORE it looks at
//! `in_flight`, both sequentially consistent — so either the writer sees the
//! fence and is refused, or the fencer sees the writer and waits for it.
//! There is no way back: a fenced primary is rebuilt as a standby.
//!
//! # The branch fork point (sprinter 6bc4a4040eb7, phase B4)
//!
//! Every write of a store passes here, so this is where a parent's write
//! freezes what its live child branches see (`storage::branch_freeze`). The
//! cost when no branch exists is the one sequentially consistent load of
//! `freeze_active` in [`WriteGate::write`], [`WriteGate::put`] and
//! [`WriteGate::delete`], after the writer announced itself: the creation of a
//! first branch raises the flag and then waits for what is announced, the same
//! protocol as the fence, so either the writer sees the flag or the creator
//! waits for the writer. Past the flag the one function is
//! `WriteGate::write_frozen`. A standby's gate never has a hook: nothing
//! installs one on a store that does not accept writes.
//!
//! # One write group per schema statement (spec R5.3)
//!
//! A schema statement writes its whole change with one call here, through its
//! `storage::DdlBatch`; while the batch is open, any other write of this gate on
//! the statement's thread is a finding of the detector in `storage::ddl_batch`
//! (`check_gate_write`). And every group, whoever builds it, is held to the one
//! ceiling a standby can receive ([`MAX_WRITE_GROUP_BYTES`], decision 6), after the
//! freeze hook added its copies: refused 54000 before RocksDB sees it.
//!
//! # Layout epochs (spec R5.6)
//!
//! Every write here is, first, the running statement's last validation of its read
//! set before its first durable effect (`storage::layout_epochs::at_durable_effect`):
//! a statement that read a table whose layout moved since is refused before RocksDB
//! sees anything. Then a write carrying a layout key (`meta:table:`, a missing value,
//! an index definition, ...; `layout_epochs::LAYOUT_PREFIXES`) marks each table it
//! names in flight, is applied, has the engine drop what readers cache of those
//! tables' layouts, and ends the change. Any writer, in a statement batch or not.

use std::collections::VecDeque;
use std::sync::atomic::{fence, AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use rocksdb::{WriteBatch, WriteBatchIterator, WriteOptions, DB};

use super::branch_freeze::BranchFreeze;
use super::write_outcome::WriteAttempt;

const MAX_COMBINED_COHORT_BATCHES: usize = 128;

const SLOT_PENDING: u8 = 0;
const SLOT_DONE_OK: u8 = 1;
const SLOT_DONE_ERR: u8 = 2;
const SLOT_ELECTED_LEADER: u8 = 3;

#[allow(clippy::redundant_pub_crate)]
pub(crate) struct CombineWaitSlot {
    state_tag: AtomicU8,
    started: AtomicBool,
    succeeded: AtomicBool,
    parked: AtomicBool,
    err_msg: parking_lot::Mutex<Option<String>>,
    returned_payload: parking_lot::Mutex<Option<CombinePayload>>,
    cv_lock: parking_lot::Mutex<()>,
    cv: parking_lot::Condvar,
    async_notify: tokio::sync::Notify,
}

impl CombineWaitSlot {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state_tag: AtomicU8::new(SLOT_PENDING),
            started: AtomicBool::new(false),
            succeeded: AtomicBool::new(false),
            parked: AtomicBool::new(false),
            err_msg: parking_lot::Mutex::new(None),
            returned_payload: parking_lot::Mutex::new(None),
            cv_lock: parking_lot::Mutex::new(()),
            cv: parking_lot::Condvar::new(),
            async_notify: tokio::sync::Notify::new(),
        })
    }

    fn return_payload(&self, mut payload: CombinePayload) {
        // Leader keeps no reference to follower heap buffers; follower drops on its own thread.
        payload.follower_slot = None;
        payload.staged_wal = None;
        payload.staged_snapshot = None;
        payload.deferred_watermarks = None;
        payload.manual_index_update = None;
        *self.returned_payload.lock() = Some(payload);
    }

    #[inline]
    fn stage_done(&self, res: &std::result::Result<(), String>, started: bool, succeeded: bool) {
        self.started.store(started, Ordering::Relaxed);
        self.succeeded.store(succeeded, Ordering::Relaxed);
        let tag = match res {
            Ok(()) => SLOT_DONE_OK,
            Err(msg) => {
                *self.err_msg.lock() = Some(msg.clone());
                SLOT_DONE_ERR
            }
        };
        self.state_tag.store(tag, Ordering::Release);
    }

    #[inline]
    fn signal_done(&self) {
        self.async_notify.notify_one();
        if self.parked.load(Ordering::Acquire) {
            let _g = self.cv_lock.lock();
            self.cv.notify_one();
        }
    }

    fn notify_done(&self, res: &std::result::Result<(), String>, started: bool, succeeded: bool) {
        self.stage_done(res, started, succeeded);
        fence(Ordering::SeqCst);
        self.signal_done();
    }

    fn notify_cohort_done(slots: &[Arc<Self>], res: &std::result::Result<(), String>, started: bool, succeeded: bool) {
        if slots.is_empty() {
            return;
        }
        for slot in slots {
            slot.stage_done(res, started, succeeded);
        }
        fence(Ordering::SeqCst);
        for slot in slots {
            slot.signal_done();
        }
    }

    fn notify_elected_leader(&self) {
        if self
            .state_tag
            .compare_exchange(SLOT_PENDING, SLOT_ELECTED_LEADER, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            fence(Ordering::SeqCst);
            self.async_notify.notify_one();
            if self.parked.load(Ordering::Acquire) {
                let _g = self.cv_lock.lock();
                self.cv.notify_one();
            }
        }
    }

    fn wait_ready(&self) -> u8 {
        let spin_start = Instant::now();
        for iter in 0..256u32 {
            let cur = self.state_tag.load(Ordering::Acquire);
            if cur != SLOT_PENDING {
                return cur;
            }
            if iter & 63 == 63 && spin_start.elapsed() >= Duration::from_micros(10) {
                break;
            }
            std::hint::spin_loop();
        }
        self.parked.store(true, Ordering::Release);
        fence(Ordering::SeqCst);
        let mut tag = self.state_tag.load(Ordering::Acquire);
        if tag == SLOT_PENDING {
            crate::runtime_offload::off_worker(|| {
                let mut g = self.cv_lock.lock();
                loop {
                    let cur = self.state_tag.load(Ordering::Acquire);
                    if cur != SLOT_PENDING {
                        tag = cur;
                        break;
                    }
                    self.cv.wait(&mut g);
                }
            });
        }
        tag
    }

    pub(crate) async fn wait_ready_async(&self) -> u8 {
        for _ in 0..64u32 {
            let cur = self.state_tag.load(Ordering::Acquire);
            if cur != SLOT_PENDING {
                return cur;
            }
            std::hint::spin_loop();
        }
        loop {
            let notified = self.async_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let cur = self.state_tag.load(Ordering::Acquire);
            if cur != SLOT_PENDING {
                return cur;
            }
            notified.await;
        }
    }
}

#[allow(clippy::redundant_pub_crate)]
pub(crate) struct InFlightArc(Option<Arc<WriteGate>>);

impl InFlightArc {
    #[inline]
    fn disarm(&mut self) -> Option<Arc<WriteGate>> {
        self.0.take()
    }
}

impl Drop for InFlightArc {
    fn drop(&mut self) {
        if let Some(gate) = self.0.take() {
            gate.in_flight.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

#[allow(clippy::redundant_pub_crate)]
pub(crate) struct PendingCombineFollower {
    wait_slot: Arc<CombineWaitSlot>,
}

impl PendingCombineFollower {
    fn from_async_worker(wait_slot: Arc<CombineWaitSlot>) -> Self {
        Self { wait_slot }
    }

    pub(crate) async fn wait_async(&self, attempt: Option<&WriteAttempt>) -> Result<()> {
        let tag = self.wait_slot.wait_ready_async().await;
        self.outcome(tag, attempt)
    }

    /// [`Self::wait_async`] for a writer whose task went away while it waited: blocks
    /// until the combiner's own thread has written the batch or refused it.
    pub(crate) fn wait_blocking(&self, attempt: Option<&WriteAttempt>) -> Result<()> {
        let tag = self.wait_slot.wait_ready();
        self.outcome(tag, attempt)
    }

    fn outcome(&self, tag: u8, attempt: Option<&WriteAttempt>) -> Result<()> {
        let wait_slot = &self.wait_slot;
        match tag {
            SLOT_DONE_OK => {
                if let Some(attempt) = attempt {
                    if wait_slot.started.load(Ordering::Relaxed) {
                        attempt.native_started();
                    }
                    if wait_slot.succeeded.load(Ordering::Relaxed) {
                        attempt.native_succeeded();
                    }
                }
                let _ = wait_slot.returned_payload.lock().take();
                Ok(())
            }
            SLOT_DONE_ERR => {
                if let Some(attempt) = attempt {
                    if wait_slot.started.load(Ordering::Relaxed) {
                        attempt.native_started();
                    }
                    if wait_slot.succeeded.load(Ordering::Relaxed) {
                        attempt.native_succeeded();
                    }
                }
                let msg = wait_slot
                    .err_msg
                    .lock()
                    .take()
                    .unwrap_or_else(|| "combined write failed".to_string());
                let _ = wait_slot.returned_payload.lock().take();
                Err(Error::storage(msg))
            }
            _ => Err(Error::internal("combiner wakeup left ticket pending")),
        }
    }
}

type StagedWalRef = (
    Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>,
    super::wal::StagedWal,
);

struct StagedWalGuard(Option<StagedWalRef>);

impl StagedWalGuard {
    fn resolve(mut self, persisted: bool) {
        if let Some((wal, staged)) = self.0.take() {
            let wal = wal.read();
            if persisted {
                wal.publish_staged(staged);
            } else {
                wal.abandon_staged(staged);
            }
        }
    }

    fn resolve_no_checkpoint(mut self, persisted: bool) -> Option<Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>> {
        let (wal_arc, staged) = self.0.take()?;
        {
            let wal = wal_arc.read();
            if persisted {
                wal.publish_staged_no_checkpoint(staged);
            } else {
                wal.abandon_staged(staged);
            }
        }
        if persisted {
            Some(wal_arc)
        } else {
            None
        }
    }
}

#[inline]
pub(super) fn parse_data_key_table_str(key: &[u8]) -> Option<&str> {
    let rest = key.strip_prefix(b"data:".as_slice())?;
    let text = std::str::from_utf8(rest).ok()?;
    let pos = text.rfind(':')?;
    let row_id = text.get(pos + 1..)?;
    if row_id.is_empty() || !row_id.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.get(..pos)
}

#[allow(clippy::redundant_pub_crate)]
pub(crate) struct DeferredPlainInserts {
    pub(crate) commit_ts: u64,
    pub(crate) versioning_enabled: bool,
    pub(crate) elide: bool,
    pub(crate) rows: Vec<(Vec<u8>, Vec<u8>)>,
}

#[allow(clippy::redundant_pub_crate)]
pub(crate) struct DeferredDmlWal {
    pub(crate) wal: Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>,
    pub(crate) inserts: Vec<(Vec<u8>, Vec<u8>)>,
    pub(crate) write_ops: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    pub(crate) emit_counters: bool,
    pub(crate) skip_only: bool,
}

#[derive(Default)]
struct PendingCheckpoints {
    first: Option<Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>>,
    extra: Vec<Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>>,
    snapshots: Vec<(Arc<super::time_travel::SnapshotManager>, usize)>,
}

impl PendingCheckpoints {
    fn record_opt(&mut self, wal: Option<Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>>) {
        if let Some(w) = wal {
            self.record_owned(w);
        }
    }

    fn record_owned(&mut self, wal: Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>) {
        match &self.first {
            None => self.first = Some(wal),
            Some(existing) if Arc::ptr_eq(existing, &wal) => {}
            Some(_) if self.extra.iter().any(|w| Arc::ptr_eq(w, &wal)) => {}
            Some(_) => self.extra.push(wal),
        }
    }

    fn record_ref(&mut self, wal: &Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>) {
        match &self.first {
            None => self.first = Some(Arc::clone(wal)),
            Some(existing) if Arc::ptr_eq(existing, wal) => {}
            Some(_) if self.extra.iter().any(|w| Arc::ptr_eq(w, wal)) => {}
            Some(_) => self.extra.push(Arc::clone(wal)),
        }
    }

    fn record_snapshot_gc(&mut self, mgr: &Arc<super::time_travel::SnapshotManager>, held: usize) {
        if held == 0 {
            return;
        }
        if let Some((_, existing)) = self.snapshots.iter_mut().find(|(m, _)| Arc::ptr_eq(m, mgr)) {
            *existing = (*existing).max(held);
        } else {
            self.snapshots.push((Arc::clone(mgr), held));
        }
    }

    fn tick_all(self) {
        self.tick_all_with_handle(None);
    }

    fn tick_all_with_handle(self, rt_fallback: Option<&tokio::runtime::Handle>) {
        let mut due_wals = Vec::new();
        if let Some(wal) = self.first {
            if wal.read().bump_and_check_periodic_checkpoint_due() {
                due_wals.push(wal);
            }
        }
        for wal in self.extra {
            if wal.read().bump_and_check_periodic_checkpoint_due() {
                due_wals.push(wal);
            }
        }
        let mut due_snaps = Vec::new();
        for (mgr, held) in self.snapshots {
            if mgr.try_claim_background_gc(held) {
                due_snaps.push((mgr, held));
            }
        }
        if due_wals.is_empty() && due_snaps.is_empty() {
            return;
        }
        let run_tasks = move || {
            for wal in due_wals {
                wal.read().execute_periodic_checkpoint();
            }
            for (mgr, held) in due_snaps {
                mgr.run_gc_if_needed_background(held);
            }
        };
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn_blocking(run_tasks);
        } else if let Some(rt) = rt_fallback {
            rt.spawn_blocking(run_tasks);
        } else {
            run_tasks();
        }
    }
}

impl Drop for StagedWalGuard {
    fn drop(&mut self) {
        if let Some((wal, staged)) = self.0.take() {
            wal.read().abandon_staged(staged);
        }
    }
}

#[allow(clippy::redundant_pub_crate)]
pub(crate) struct ManualIndexScalarUpdate {
    pub(crate) art_manager: Arc<super::ArtIndexManager>,
    pub(crate) table_name: String,
    pub(crate) indexes: Vec<String>,
    pub(crate) is_int4: bool,
    pub(crate) old_val: i64,
    pub(crate) new_val: i64,
    pub(crate) row_id: u64,
}

impl ManualIndexScalarUpdate {
    fn apply_single(&self) {
        if self.old_val == self.new_val || self.indexes.is_empty() {
            return;
        }
        let item = [(self.old_val, self.new_val, self.row_id)];
        for idx_name in &self.indexes {
            if let Err(e) = self
                .art_manager
                .update_manual_single_col_index_int_batch(idx_name, self.is_int4, &item)
            {
                super::engine::StorageEngine::note_index_maintenance_failure(&self.table_name, self.row_id, &e);
            }
        }
    }
}

pub(super) type DeferredWatermarkTarget = (Arc<dashmap::DashMap<String, AtomicU64>>, u64);

struct CombinePayload {
    batch: Option<WriteBatch>,
    counters: Vec<(String, u64)>,
    wal_last_lsn: Option<u64>,
    staged_wal: Option<StagedWalRef>,
    deferred_wal: Option<DeferredDmlWal>,
    deferred_inserts: Option<DeferredPlainInserts>,
    escrow: Option<super::transaction::CohortEscrowTicket>,
    staged_snapshot: Option<(
        Arc<super::time_travel::SnapshotManager>,
        super::time_travel::SnapshotMetadata,
    )>,
    defer_snapshot_write: bool,
    deferred_watermarks: Option<DeferredWatermarkTarget>,
    manual_index_update: Option<ManualIndexScalarUpdate>,
    expected_shard_gen: Option<u64>,
    follower_slot: Option<Arc<CombineWaitSlot>>,
}

impl CombinePayload {
    #[inline]
    fn estimated_batch_bytes(&self) -> usize {
        let inserts_bytes: usize = self.deferred_inserts.as_ref().map_or(0, |di| {
            let mul = if di.versioning_enabled && !di.elide { 2 } else { 1 };
            di.rows
                .iter()
                .map(|(k, v)| k.len().saturating_add(v.len()).saturating_mul(mul).saturating_add(64))
                .sum()
        });
        let escrow_bytes = self.escrow.as_ref().map_or(0, |e| e.items.len().saturating_mul(320));
        let snap_bytes = if self.defer_snapshot_write { 96 } else { 0 };
        self.batch
            .as_ref()
            .map_or(0, WriteBatch::size_in_bytes)
            .saturating_add(inserts_bytes)
            .saturating_add(escrow_bytes)
            .saturating_add(snap_bytes)
    }
}

struct CombineTicket {
    payload: CombinePayload,
    slot: Arc<CombineWaitSlot>,
}

struct CohortEscrowParticipant<'a> {
    commit_ts: u64,
    ticket_idx: usize,
    txn_id: u64,
    versioning_enabled: bool,
    col_idx: usize,
    is_int4: bool,
    net_delta: i128,
    pos_added: i128,
    neg_added: i128,
    schema: &'a crate::Schema,
    schema_gen: u64,
}

struct CohortLockedRow {
    commit_owner: u64,
    row_key: super::row_locks::RowKey,
    first_ticket_idx: usize,
    first_item_idx: usize,
    row_id: u64,
    first_claim: (u64, i128, i128),
    extra_claims: Vec<(u64, i128, i128)>,
    pre_tuple: Option<crate::Tuple>,
    patched_old_val: Option<i64>,
    final_update: Option<super::row_locks::CachedEscrowUpdate>,
    data_key: super::engine::StackDataKey,
    final_raw: Option<Arc<Vec<u8>>>,
    wal_range: Option<(usize, usize)>,
    emit_wal: bool,
    has_versioned_participant: bool,
    was_hot_version_ready: bool,
    affected_manual_indexes: Arc<[String]>,
}

struct PreparedCohortEscrow {
    locks: Option<Arc<super::row_locks::RowLocks>>,
    locked_rows: Vec<CohortLockedRow>,
    wal: Option<Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>>,
    engine: Option<Arc<super::engine::StorageEngine>>,
    wal_arena: Vec<u8>,
}

struct CombinerInner {
    busy: bool,
    queue: VecDeque<CombineTicket>,
}

const COMBINER_STRIPES: usize = 16;
const ASYNC_COMBINER_STRIPES: usize = 16;

struct UnsyncedBatchCombiner {
    state: parking_lot::Mutex<CombinerInner>,
    last_cohort_multi: AtomicBool,
}

impl Default for UnsyncedBatchCombiner {
    fn default() -> Self {
        Self {
            state: parking_lot::Mutex::new(CombinerInner {
                busy: false,
                queue: VecDeque::new(),
            }),
            last_cohort_multi: AtomicBool::new(false),
        }
    }
}

impl std::fmt::Debug for UnsyncedBatchCombiner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnsyncedBatchCombiner").finish_non_exhaustive()
    }
}

impl UnsyncedBatchCombiner {
    fn finish_leader_turn(&self) {
        let mut inner = self.state.lock();
        if let Some(next_head) = inner.queue.pop_front() {
            let slot = Arc::clone(&next_head.slot);
            // Put ticket back at front so next leader drains it with the rest of queue,
            // wait: move ticket into its own ElectedLeader handoff OR wake ONLY after
            // popping — next leader brings its own `(batch, counters, wal_last_lsn)` which
            // it never moved unless pushed! Even simpler: keep `next_head`? No! `next_head`
            // moved its `WriteBatch` into `CombineTicket` — push `next_head` back to front
            // and wake it as leader; when woken as leader it pops itself + cohort!
            inner.queue.push_front(next_head);
            drop(inner);
            slot.notify_elected_leader();
        } else {
            inner.busy = false;
        }
    }
}

struct CombinerLeaderGuard<'a> {
    combiner: &'a UnsyncedBatchCombiner,
    active: bool,
}

impl<'a> CombinerLeaderGuard<'a> {
    fn new(combiner: &'a UnsyncedBatchCombiner) -> Self {
        Self { combiner, active: true }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for CombinerLeaderGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.combiner.finish_leader_turn();
        }
    }
}

/// SAFETY (local invariant): `WriteBatch` wraps an owned RocksDB `WriteBatch` handle
/// moved exclusively between threads synchronized by the combiner mutex/condvar.
unsafe impl Send for CombineTicket {}

struct AsyncCombineTicket {
    db: Arc<DB>,
    payload: CombinePayload,
    slot: Arc<CombineWaitSlot>,
    in_flight: InFlightArc,
    write_declared: bool,
}

/// SAFETY (local invariant): `CombinePayload` (`WriteBatch`) is transferred
/// exclusively under the `AsyncCombinerShared::state` mutex.
unsafe impl Send for AsyncCombineTicket {}

enum AsyncEnqueueOutcome {
    Enqueued(PendingCombineFollower),
    Shutdown(Box<(CombinePayload, InFlightArc)>),
    SpawnFailed(Box<(CombinePayload, InFlightArc)>),
}

struct AsyncCombinerState {
    queue: VecDeque<AsyncCombineTicket>,
    inline_busy: bool,
    worker_running: bool,
    worker_spawned: bool,
    shutdown: bool,
    rt_handle: Option<tokio::runtime::Handle>,
}

struct AsyncCombinerShared {
    state: parking_lot::Mutex<AsyncCombinerState>,
    queued_len: AtomicUsize,
    cv: parking_lot::Condvar,
}

impl Default for AsyncCombinerShared {
    fn default() -> Self {
        Self {
            state: parking_lot::Mutex::new(AsyncCombinerState {
                queue: VecDeque::new(),
                inline_busy: false,
                worker_running: false,
                worker_spawned: false,
                shutdown: false,
                rt_handle: None,
            }),
            queued_len: AtomicUsize::new(0),
            cv: parking_lot::Condvar::new(),
        }
    }
}

impl std::fmt::Debug for AsyncCombinerShared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncCombinerShared").finish_non_exhaustive()
    }
}

#[derive(Default)]
struct AsyncCombinerWorkerHandle(parking_lot::Mutex<Option<std::thread::JoinHandle<()>>>);

impl std::fmt::Debug for AsyncCombinerWorkerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncCombinerWorkerHandle").finish_non_exhaustive()
    }
}

#[cfg(any(test, feature = "internal-tests"))]
thread_local! {
    static FAIL_NEXT_NATIVE_WRITE_AFTER_APPLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_NATIVE_WRITE_BEFORE_APPLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static STALL_NEXT_WORKER_WRITE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// 4.42.0 R1: how a native write is made inside a bounded write that stays on
/// the async worker (`runtime_offload::WorkerWrite`).
///
/// RocksDB makes a writer wait when it stalls writes (too many unflushed
/// memtables or level-0 files, compaction behind): milliseconds, at worst
/// seconds. On the worker that would stall the server, which is what
/// `runtime_offload` exists to prevent. So inside the scope a write with the
/// default options is first made with `no_slowdown`: RocksDB then answers
/// `Incomplete` instead of waiting, before the write group reaches its log or
/// a memtable (`DBImpl::DelayWrite`, `WriteThread::BeginWriteStall`), so
/// nothing of it is applied. Only then is the same write made again, with the
/// default options and off the worker. To the caller it is one write: the
/// refused attempt is never reported, and the outcome is the second call's.
///
static DEFAULT_BATCH_WRITE_OPTS: OnceLock<WriteOptions> = OnceLock::new();
static MEMTABLE_ONLY_BATCH_WRITE_OPTS: OnceLock<WriteOptions> = OnceLock::new();

#[inline]
pub(super) fn default_batch_write_opts() -> &'static WriteOptions {
    DEFAULT_BATCH_WRITE_OPTS.get_or_init(|| {
        let mut options = WriteOptions::default();
        options.set_memtable_insert_hint_per_batch(true);
        options
    })
}

#[inline]
pub(super) fn memtable_only_batch_write_opts() -> &'static WriteOptions {
    MEMTABLE_ONLY_BATCH_WRITE_OPTS.get_or_init(|| {
        let mut options = WriteOptions::default();
        options.disable_wal(true);
        options.set_memtable_insert_hint_per_batch(true);
        options
    })
}

mod worker_write {
    use super::super::redo_lgwr::DirectRedoLgwr;
    use super::{AtomicU64, OnceLock, Ordering, WriteBatch, WriteOptions, DB};

    /// The default write options with `no_slowdown`.
    static NO_WAIT: OnceLock<WriteOptions> = OnceLock::new();
    /// Memtable-only write options with `no_slowdown` (when Option 2 `DirectRedoLgwr` is active).
    static MEMTABLE_ONLY_NO_WAIT: OnceLock<WriteOptions> = OnceLock::new();
    /// Writes RocksDB refused to make without waiting, and that were made again
    /// off the worker. A diagnostic and a test surface.
    static STALLED: AtomicU64 = AtomicU64::new(0);

    fn no_wait() -> &'static WriteOptions {
        NO_WAIT.get_or_init(|| {
            let mut options = WriteOptions::default();
            options.set_no_slowdown(true);
            options.set_memtable_insert_hint_per_batch(true);
            options
        })
    }

    fn memtable_only_no_wait() -> &'static WriteOptions {
        MEMTABLE_ONLY_NO_WAIT.get_or_init(|| {
            let mut options = WriteOptions::default();
            options.disable_wal(true);
            options.set_no_slowdown(true);
            options.set_memtable_insert_hint_per_batch(true);
            options
        })
    }

    /// Is this native write one to try without waiting first?
    #[inline]
    pub(super) fn applies(opts: Option<&WriteOptions>) -> bool {
        opts.is_none() && crate::runtime_offload::in_worker_write()
    }

    pub(super) fn stalled_writes() -> u64 {
        STALLED.load(Ordering::Relaxed)
    }

    /// Run `first` (the write with `no_wait`) and, when RocksDB would have
    /// had to wait, `again` off the worker.
    fn first_then_off_worker(
        first: impl FnOnce(&WriteOptions) -> Result<(), rocksdb::Error>,
        again: impl FnOnce() -> Result<(), rocksdb::Error>,
    ) -> Result<(), rocksdb::Error> {
        #[cfg(any(test, feature = "internal-tests"))]
        let injected = super::STALL_NEXT_WORKER_WRITE.with(|stall| stall.replace(false));
        #[cfg(not(any(test, feature = "internal-tests")))]
        let injected = false;
        if !injected {
            match first(no_wait()) {
                Err(error) if error.kind() == rocksdb::ErrorKind::Incomplete => {}
                outcome => return outcome,
            }
        }
        STALLED.fetch_add(1, Ordering::Relaxed);
        let _wait = crate::session::scoped::SessionScopedState::enter_current_wait("LWLock", "WriteStall");
        crate::runtime_offload::off_worker(again)
    }

    const SCRATCH_HIGH_WATER: usize = 256 * 1024;
    pub(super) const SCRATCH_RETAIN: usize = 64 * 1024;

    thread_local! {
        static WORKER_BATCH_SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
    }

    #[inline]
    pub(super) fn shrink_scratch_if_oversized(scratch: &mut Vec<u8>) {
        scratch.clear();
        if scratch.capacity() > SCRATCH_HIGH_WATER {
            scratch.shrink_to(SCRATCH_RETAIN);
        }
    }

    /// `DB::write` of a statement's group on the `DirectRedoLgwr` path, avoiding
    /// copying `batch.data()` into `WORKER_BATCH_SCRATCH` when a ring pin is held.
    pub(super) fn write_with_redo_pin(
        db: &DB,
        batch: WriteBatch,
        pin: Option<crate::storage::redo_lgwr::RedoRingReadPin<'_>>,
    ) -> Result<(), rocksdb::Error> {
        let Some(pin) = pin else {
            return write(db, batch, true);
        };
        #[cfg(any(test, feature = "internal-tests"))]
        let injected = super::STALL_NEXT_WORKER_WRITE.with(|stall| stall.get());
        #[cfg(not(any(test, feature = "internal-tests")))]
        let injected = false;
        if injected {
            drop(pin);
            return write(db, batch, true);
        }
        let nowait_opts = memtable_only_no_wait();
        let retry_opts = super::memtable_only_batch_write_opts();
        match db.write_opt(batch, nowait_opts) {
            Err(error) if error.kind() == rocksdb::ErrorKind::Incomplete => {
                let bytes = pin.read_payload_verified();
                drop(pin);
                let Some(bytes) = bytes else {
                    return Err(error);
                };
                let retry_batch = WriteBatch::from_data(&bytes);
                STALLED.fetch_add(1, Ordering::Relaxed);
                let _wait = crate::session::scoped::SessionScopedState::enter_current_wait("LWLock", "WriteStall");
                crate::runtime_offload::off_worker(|| db.write_opt(retry_batch, retry_opts))
            }
            outcome => outcome,
        }
    }

    /// `DB::write` of a statement's group, in a worker-write scope.
    pub(super) fn write(
        db: &DB,
        batch: WriteBatch,
        memtable_only: bool,
    ) -> Result<(), rocksdb::Error> {
        let nowait_opts = if memtable_only {
            memtable_only_no_wait()
        } else {
            no_wait()
        };
        let retry_opts = if memtable_only {
            super::memtable_only_batch_write_opts()
        } else {
            super::default_batch_write_opts()
        };
        #[cfg(any(test, feature = "internal-tests"))]
        let injected = super::STALL_NEXT_WORKER_WRITE.with(|stall| stall.get());
        #[cfg(not(any(test, feature = "internal-tests")))]
        let injected = false;
        if injected {
            let bytes = batch.data().to_vec();
            return first_then_off_worker(
                |_| db.write_opt(batch, nowait_opts),
                || db.write_opt(WriteBatch::from_data(&bytes), retry_opts),
            );
        }
        // Fast zero-malloc path: reuse thread-local byte scratch so un-stalled
        // writes avoid allocating a backup `Vec<u8>` on every batch, and shrink
        // back down after oversized batches so workers never hold 16 MiB TLS buffers.
        WORKER_BATCH_SCRATCH.with(|cell| {
            let Ok(mut scratch) = cell.try_borrow_mut() else {
                let bytes = batch.data().to_vec();
                return first_then_off_worker(
                    |_| db.write_opt(batch, nowait_opts),
                    || db.write_opt(WriteBatch::from_data(&bytes), retry_opts),
                );
            };
            scratch.clear();
            scratch.extend_from_slice(batch.data());
            match db.write_opt(batch, nowait_opts) {
                Err(error) if error.kind() == rocksdb::ErrorKind::Incomplete => {
                    let retry_batch = WriteBatch::from_data(&scratch);
                    shrink_scratch_if_oversized(&mut scratch);
                    drop(scratch);
                    STALLED.fetch_add(1, Ordering::Relaxed);
                    let _wait = crate::session::scoped::SessionScopedState::enter_current_wait("LWLock", "WriteStall");
                    crate::runtime_offload::off_worker(|| db.write_opt(retry_batch, retry_opts))
                }
                outcome => {
                    shrink_scratch_if_oversized(&mut scratch);
                    outcome
                }
            }
        })
    }

    /// `DB::put`, in a worker-write scope.
    pub(super) fn put(db: &DB, key: &[u8], value: &[u8], redo: Option<&DirectRedoLgwr>) -> Result<(), rocksdb::Error> {
        if redo.is_some() {
            let nowait = memtable_only_no_wait();
            let fallback = super::memtable_only_batch_write_opts();
            first_then_off_worker(|_| db.put_opt(key, value, nowait), || db.put_opt(key, value, fallback))
        } else {
            first_then_off_worker(|no_wait| db.put_opt(key, value, no_wait), || db.put(key, value))
        }
    }

    /// `DB::delete`, in a worker-write scope.
    pub(super) fn delete(db: &DB, key: &[u8], redo: Option<&DirectRedoLgwr>) -> Result<(), rocksdb::Error> {
        if redo.is_some() {
            let nowait = memtable_only_no_wait();
            let fallback = super::memtable_only_batch_write_opts();
            first_then_off_worker(|_| db.delete_opt(key, nowait), || db.delete_opt(key, fallback))
        } else {
            first_then_off_worker(|no_wait| db.delete_opt(key, no_wait), || db.delete(key))
        }
    }
}
use super::layout_epochs::{LayoutChange, LayoutEpochs, LayoutHook, LayoutKey};
use crate::{Error, Result};

/// Spec R5 decision 6: the most one write group may hold and still be shipped to a
/// standby and archived, since a group is never split
/// (`replication::physical::MAX_BATCH_BYTES`; the same limit in a build without the
/// replication modules, whose store may be served by one that has them).
#[cfg(feature = "ha-tier1")]
pub const MAX_WRITE_GROUP_BYTES: usize = crate::replication::physical::MAX_BATCH_BYTES;
/// See the `ha-tier1` definition.
#[cfg(not(feature = "ha-tier1"))]
pub const MAX_WRITE_GROUP_BYTES: usize = u32::MAX as usize - 4096;

/// Whether a [`WriteGate`] admits writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateMode {
    /// Every write is admitted: a primary, or a handle its caller owns outright.
    Open,
    /// Every write is refused. `reason` names the open mode in the error, e.g.
    /// "read-only open", "physical snapshot", "physical standby".
    Closed {
        /// The open mode that closed the gate.
        reason: &'static str,
    },
}

pub type RowCounterValues = dashmap::DashMap<String, AtomicU64>;

/// The one place that decides whether this process may write to the default
/// column family. Created at open and shared, as an `Arc`, by every component
/// that holds the raw `Arc<DB>`.
///
/// The mode is fixed for the gate's lifetime: a database's open mode does not
/// change while it is open. The one transition is the fence of a superseded
/// primary (spec P5.1, module documentation), made here, in one place.
#[derive(Debug)]
pub struct WriteGate {
    mode: GateMode,
    /// Writes refused so far. A diagnostic and a test surface: a read path that
    /// is genuinely write-free leaves it at zero because nothing even tried.
    refusals: AtomicU64,
    /// Actual reconciliation failure retires this table's trees. Until reopen
    /// rebuilds them, later writes must not bypass their constraints. Ordinary
    /// writes pay one false load, without a map lock or batch walk.
    has_unavailable_tables: AtomicBool,
    unavailable_tables: parking_lot::RwLock<std::collections::HashMap<String, String>>,
    /// Spec P5.1: raised by [`Self::fence`]; lowered only by an explicit operator [`Self::unfence`].
    fenced: AtomicBool,
    /// The refusal a fenced gate answers; set before `fenced` is raised.
    fence_reason: parking_lot::RwLock<Option<String>>,
    /// Writes past the gate whose RocksDB call has not returned yet. A write
    /// that goes through the freeze hook leaves this count once it holds the
    /// hook's registry ([`Self::write_frozen`]), which then answers for it.
    in_flight: AtomicU64,
    /// Spec R5.1: whether this gate's writes answer to the writer-lock detector
    /// (`storage::table_locks`): set when an `EmbeddedDatabase`'s open is done, so
    /// the open's own writes, and a component driven on a gate of its own, do not.
    row_lock_detector: AtomicBool,
    /// Sprinter 6bc4a4040eb7 (B4): some level has a live child branch. Shared
    /// with the hook, which alone changes it.
    freeze_active: Arc<AtomicBool>,
    /// The hook of the engine that owns this gate, set once at open, on a store
    /// that accepts writes.
    freeze: OnceLock<Arc<BranchFreeze>>,
    /// How many writes went through the hook. A test surface: this is what
    /// proves the path of a store with no branch never reaches it.
    freeze_runs: AtomicU64,
    /// Spec R5 decision 6: the largest write group this gate applies
    /// ([`MAX_WRITE_GROUP_BYTES`]; lowered only by a test).
    ceiling: AtomicUsize,
    /// All writers of one row counter stage and write under the same lock.
    /// Locks are sorted by table for multi-table transaction commits.
    counter_locks: dashmap::DashMap<String, Arc<parking_lot::Mutex<()>>>,
    /// Per-table monotonic apply tracking to skip redundant counter reconciliation.
    counter_apply_tracks: dashmap::DashMap<String, CounterApplyTrack>,
    /// The engine's allocation high-water map, shared with its transactions.
    counter_values: OnceLock<Arc<RowCounterValues>>,
    /// Per-table hashed monotonic epochs bumped whenever a table's row counter moves.
    counter_change_epochs: Box<[AtomicU64; 256]>,
    /// Spec R5.6: the layout epochs of the engine that owns this gate, and what to
    /// ask it about a batch that changes table layouts. Set once, at open, on a store
    /// that accepts writes.
    layout: OnceLock<LayoutWiring>,
    /// Shared by every DeltaTracker on this gate. Allocation never holds a lock
    /// across a write, and failed writes may leave harmless gaps.
    delta_id: AtomicU64,
    delta_ids_installed: AtomicBool,
    /// Acquired last, inside apply, after B4's registry/row work. Only writers
    /// touching the same allocator lane serialize; unrelated row groups do not.
    delta_floor_locks: [parking_lot::Mutex<()>; super::mv_delta::DELTA_ID_LANES],
    /// Writes of main's constraint records, counted as they start and as they end
    /// ([`Self::constraint_write_stamp`]).
    constraint_writes: ConstraintWrites,
    /// The store seals its values (encryption at rest): this gate cannot read
    /// a constraint record out of a batch ([`OwnerDelta`]).
    constraint_records_sealed: AtomicBool,
    /// Writes of main's index-definition records (`meta:index:{name}`), and
    /// the table each names ([`IndexDefinitionWrites`]).
    index_definition_writes: IndexDefinitionWrites,
    /// Optional serializable Layer-3 safety-net and schema-change publisher.
    serializable: OnceLock<SerializableGateWiring>,
    /// Shared shard ownership state for commit-time map re-checks.
    shard_state: OnceLock<Arc<crate::shard::identity::ShardEngineState>>,
    /// Weak engine handle for the `shard.verify_write_groups` batch verifier.
    shard_engine: OnceLock<std::sync::Weak<super::StorageEngine>>,
    /// Option 2 `DirectRedoLgwr` (when active, all native writes stage into
    /// the pre-allocated `O_DIRECT | O_DSYNC` redo ring and apply to RocksDB
    /// memtables with `disable_wal(true)`).
    direct_redo: OnceLock<Arc<super::redo_lgwr::DirectRedoLgwr>>,
    /// Clean-room sharded leader-follower batch combiners for contended sync/fallback commits.
    combiners: [UnsyncedBatchCombiner; COMBINER_STRIPES],
    /// Dedicated 16-stripe background OS worker queues (`"hdb-comb-0..15"`) for transactional/escrow (`0..11`) and CF0 autocommit (`12..15`) writes.
    async_combiners: [Arc<AsyncCombinerShared>; ASYNC_COMBINER_STRIPES],
    /// Join handles for lazily spawned `"hdb-comb-0..15"` background OS threads.
    async_combiner_workers: [AsyncCombinerWorkerHandle; ASYNC_COMBINER_STRIPES],
    /// Shared active explicit-session transaction counter used to skip inline blocking when `c >= 2`.
    session_txn_count_ref: OnceLock<Arc<AtomicUsize>>,
    /// Active concurrent `try_autocommit_binary_int_update_async` calls used to keep `c >= 2` off Tokio workers.
    fast_autocommit_in_flight: AtomicUsize,
}

/// RAII guard tracking an active `try_autocommit_binary_int_update_async` flight on [`WriteGate`].
#[allow(clippy::redundant_pub_crate)]
pub(crate) struct FastAutocommitGuard<'a>(&'a WriteGate);

impl Drop for FastAutocommitGuard<'_> {
    fn drop(&mut self) {
        self.0.fast_autocommit_in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Default, Debug)]
struct CounterApplyTrack {
    completed_max: AtomicU64,
    completion_epoch: AtomicU64,
}

/// Engine handles allowing `WriteGate` to publish Layer-3 coarse row writes and
/// layout `Schema { owner }` entries into the serializable write log.
pub(super) struct SerializableGateWiring {
    pub registry: Arc<super::serializable::SerializableRegistry>,
    pub conflict_registry: Arc<super::conflict::WriteConflictRegistry>,
    pub clock: Arc<super::LogicalClock>,
    pub table_locks: Arc<super::table_locks::TableLocks>,
}

impl std::fmt::Debug for SerializableGateWiring {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SerializableGateWiring").finish_non_exhaustive()
    }
}

struct PendingGateStamp<'a> {
    conflict_registry: &'a super::conflict::WriteConflictRegistry,
    stamp: super::serializable::write_log::CommitStamp,
}

impl Drop for PendingGateStamp<'_> {
    fn drop(&mut self) {
        self.conflict_registry.end_commit(self.stamp.ts);
    }
}

fn parse_gate_row_table(key: &[u8]) -> Option<(u64, &str)> {
    if let Some(rest) = key.strip_prefix(b"data:") {
        let s = std::str::from_utf8(rest).ok()?;
        let pos = s.rfind(':')?;
        let table = &s[..pos];
        let row_part = &s[pos + 1..];
        if !table.is_empty() && !row_part.is_empty() && row_part.bytes().all(|b| b.is_ascii_digit()) {
            return Some((super::table_locks::MAIN_LEVEL, table));
        }
        return None;
    }
    let rest = key.strip_prefix(b"bdata:").or_else(|| key.strip_prefix(b"bdel:"))?;
    let s = std::str::from_utf8(rest).ok()?;
    let (lvl_str, after_lvl) = s.split_once(':')?;
    let level = lvl_str.parse::<u64>().ok()?;
    let pos = after_lvl.rfind(':')?;
    let table = &after_lvl[..pos];
    if table.is_empty() {
        return None;
    }
    Some((level, table))
}

struct UndeclaredBatchCollector {
    tables: std::collections::BTreeSet<(u64, String)>,
}

impl rocksdb::WriteBatchIterator for UndeclaredBatchCollector {
    fn put(&mut self, key: Box<[u8]>, _value: Box<[u8]>) {
        if let Some((lvl, tbl)) = parse_gate_row_table(&key) {
            self.tables.insert((lvl, tbl.to_string()));
        }
    }
    fn delete(&mut self, key: Box<[u8]>) {
        if let Some((lvl, tbl)) = parse_gate_row_table(&key) {
            self.tables.insert((lvl, tbl.to_string()));
        }
    }
}

/// The prefix of main's index-definition records (`meta:index:{name}`).
const INDEX_DEFINITION_PREFIX: &[u8] = b"meta:index:";

/// Whether a key, or a deleted range, touches the index-definition records.
fn touches_index_definitions(key: &[u8], range_end: Option<&[u8]>) -> bool {
    match range_end {
        None => key.starts_with(INDEX_DEFINITION_PREFIX),
        Some(end) => key < b"meta:index;".as_slice() && end > INDEX_DEFINITION_PREFIX,
    }
}

/// Which index-definition records name which table, as [`ConstraintWrites`]
/// keeps the foreign-key owners: seeded by a walk of every record
/// ([`WriteGate::remember_index_definition_tables`]), then followed through
/// every write of a record (a put names its table, or none when it does not
/// decode; a delete removes the name), and given up whenever a write cannot be
/// followed exactly (sealed values, a range delete, an unwalkable batch, a
/// failed write, another such write in flight). A `DROP TABLE` reads only its
/// own table's records by name instead of every table's
/// (`Catalog::table_index_definitions`).
#[derive(Debug, Default)]
struct IndexDefinitionWrites {
    started: AtomicU64,
    finished: AtomicU64,
    tables: parking_lot::Mutex<Option<IndexDefinitionTables>>,
}

/// Index name -> the table its record names, and the reverse.
#[derive(Debug, Default)]
struct IndexDefinitionTables {
    by_name: std::collections::HashMap<String, String>,
    by_table: std::collections::HashMap<String, std::collections::BTreeSet<String>>,
}

impl IndexDefinitionTables {
    fn set(&mut self, name: &str, table: Option<&str>) {
        if let Some(previous) = self.by_name.remove(name) {
            if let Some(names) = self.by_table.get_mut(&previous) {
                names.remove(name);
                if names.is_empty() {
                    self.by_table.remove(&previous);
                }
            }
        }
        if let Some(table) = table {
            self.by_name.insert(name.to_string(), table.to_string());
            self.by_table
                .entry(table.to_string())
                .or_default()
                .insert(name.to_string());
        }
    }
}

/// What one write does to [`IndexDefinitionTables`].
#[derive(Debug)]
enum IndexDefinitionDelta {
    /// Each record put or deleted: its index name, and the table it names
    /// afterwards (`None`: deleted, or a record that does not decode, which a
    /// walk steps over too).
    Known(Vec<(String, Option<String>)>),
    Unknown,
}

impl IndexDefinitionDelta {
    fn entry(key: &[u8], value: Option<&[u8]>, sealed: bool) -> Option<(String, Option<String>)> {
        let name = std::str::from_utf8(key.strip_prefix(INDEX_DEFINITION_PREFIX)?).ok()?;
        match value {
            None => Some((name.to_string(), None)),
            Some(_) if sealed => None,
            Some(value) => Some((
                name.to_string(),
                super::catalog::Catalog::decode_persisted_index_definition(name, value)
                    .map(|definition| definition.table_name),
            )),
        }
    }

    fn note(delta: &mut Option<Self>, operation: super::layout_epochs::BatchKey<'_>, sealed: bool) {
        use super::layout_epochs::BatchKey;
        let (key, value, readable) = match operation {
            BatchKey::Put(key, value) => (key, Some(value), true),
            BatchKey::Delete(key) => (key, None, true),
            BatchKey::Merge(key) => (key, None, false),
            BatchKey::Range(start, end) => {
                if touches_index_definitions(start, Some(end)) {
                    *delta = Some(Self::Unknown);
                }
                return;
            }
        };
        if !touches_index_definitions(key, None) {
            return;
        }
        let entry = if readable {
            Self::entry(key, value, sealed)
        } else {
            None
        };
        match (delta.as_mut(), entry) {
            (Some(Self::Unknown), _) => {}
            (Some(Self::Known(entries)), Some(entry)) => entries.push(entry),
            (None, Some(entry)) => *delta = Some(Self::Known(vec![entry])),
            (_, None) => *delta = Some(Self::Unknown),
        }
    }
}

/// One write of [`IndexDefinitionWrites`]; dropped without [`Self::finish`]
/// it ends as a write that could not be followed.
struct IndexDefinitionWrite<'g> {
    writes: &'g IndexDefinitionWrites,
    delta: IndexDefinitionDelta,
}

impl<'g> IndexDefinitionWrite<'g> {
    fn begin(writes: &'g IndexDefinitionWrites, delta: IndexDefinitionDelta) -> Self {
        let mut tables = writes.tables.lock();
        let started = writes.started.fetch_add(1, Ordering::SeqCst) + 1;
        if matches!(delta, IndexDefinitionDelta::Unknown) || started != writes.finished.load(Ordering::SeqCst) + 1 {
            *tables = None;
        }
        drop(tables);
        Self { writes, delta }
    }

    fn finish(mut self, applied: bool) {
        if !applied {
            self.delta = IndexDefinitionDelta::Unknown;
        }
    }
}

impl Drop for IndexDefinitionWrite<'_> {
    fn drop(&mut self) {
        let mut tables = self.writes.tables.lock();
        match (&self.delta, tables.as_mut()) {
            (IndexDefinitionDelta::Known(entries), Some(map)) => {
                for (name, table) in entries {
                    map.set(name, table.as_deref());
                }
            }
            (IndexDefinitionDelta::Unknown, _) => *tables = None,
            (IndexDefinitionDelta::Known(_), None) => {}
        }
        self.writes.finished.fetch_add(1, Ordering::SeqCst);
    }
}

/// The prefix of main's constraint records (`table_constraints:{table}`).
const CONSTRAINT_RECORD_PREFIX: &[u8] = b"table_constraints:";

/// Whether a key, or a deleted range, touches main's constraint records.
fn touches_constraint_records(key: &[u8], range_end: Option<&[u8]>) -> bool {
    match range_end {
        None => key.starts_with(CONSTRAINT_RECORD_PREFIX),
        // Half-open `[key, end)` overlapping `[prefix, prefix-end)`.
        Some(end) => key < b"table_constraints;".as_slice() && end > CONSTRAINT_RECORD_PREFIX,
    }
}

/// Writes that touch main's constraint records, counted when each starts (before
/// RocksDB sees it) and when it ends (after RocksDB returned, whatever it
/// returned). While the two counts are equal no such write is in flight, and the
/// count names the records' state: a reader that listed them under one count may
/// trust the list while the count is unchanged.
///
/// `owners` is that list: the tables whose record names a foreign key
/// (`StorageEngine::foreign_key_owners`). A walk of every record seeds it
/// ([`WriteGate::remember_foreign_key_owners`]); after that each write keeps it
/// current from the records it puts and deletes, so a `CREATE TABLE` or a
/// `DROP TABLE` of a table with a key does not send the next `DROP TABLE` over
/// every record again. The list is given up (`None`, and the next reader walks)
/// whenever a write cannot be followed exactly: its records are sealed or do
/// not decode, it deletes a range, its keys could not be walked, RocksDB
/// returned an error, or another such write was in flight beside it. A list
/// that misses an owner would let a DROP leave a foreign key to a table that
/// is gone; a walk too many costs time only.
#[derive(Debug, Default)]
struct ConstraintWrites {
    started: AtomicU64,
    finished: AtomicU64,
    owners: parking_lot::Mutex<Option<std::collections::BTreeSet<String>>>,
}

/// What one write does to the list of foreign-key owners.
#[derive(Debug)]
enum OwnerDelta {
    /// Each constraint record the write puts or deletes, by table, with
    /// whether the table names a foreign key afterwards. The last entry of a
    /// table is the one that stands, as in the batch.
    Known(Vec<(String, bool)>),
    /// The write cannot be followed.
    Unknown,
}

impl OwnerDelta {
    /// Fold one batch operation into the delta of its batch. `sealed`: the
    /// store's values are encrypted and this gate cannot read a record.
    fn note(delta: &mut Option<Self>, operation: super::layout_epochs::BatchKey<'_>, sealed: bool) {
        use super::layout_epochs::BatchKey;
        let (key, value, readable) = match operation {
            BatchKey::Put(key, value) => (key, Some(value), true),
            BatchKey::Delete(key) => (key, None, true),
            BatchKey::Merge(key) => (key, None, false),
            BatchKey::Range(start, end) => {
                if touches_constraint_records(start, Some(end)) {
                    *delta = Some(Self::Unknown);
                }
                return;
            }
        };
        let Some(table) = key.strip_prefix(CONSTRAINT_RECORD_PREFIX) else {
            return;
        };
        let entry = match (readable, std::str::from_utf8(table), value) {
            (true, Ok(table), None) => Some((table.to_string(), false)),
            (true, Ok(table), Some(value)) if !sealed => bincode::deserialize::<crate::sql::TableConstraints>(value)
                .ok()
                .map(|constraints| (table.to_string(), !constraints.foreign_keys.is_empty())),
            _ => None,
        };
        match (delta.as_mut(), entry) {
            (Some(Self::Unknown), _) => {}
            (Some(Self::Known(entries)), Some(entry)) => entries.push(entry),
            (None, Some(entry)) => *delta = Some(Self::Known(vec![entry])),
            (_, None) => *delta = Some(Self::Unknown),
        }
    }
}

/// One write of [`ConstraintWrites`]. Dropped without [`Self::finish`] (an
/// early return, a panic) it ends as a write that could not be followed.
struct ConstraintWrite<'g> {
    writes: &'g ConstraintWrites,
    delta: OwnerDelta,
}

impl<'g> ConstraintWrite<'g> {
    fn begin(writes: &'g ConstraintWrites, delta: OwnerDelta) -> Self {
        let mut owners = writes.owners.lock();
        let started = writes.started.fetch_add(1, Ordering::SeqCst) + 1;
        // Beside another write in flight the order of the two is not known here.
        if matches!(delta, OwnerDelta::Unknown) || started != writes.finished.load(Ordering::SeqCst) + 1 {
            *owners = None;
        }
        drop(owners);
        Self { writes, delta }
    }

    /// End the write; `applied` is whether RocksDB took it.
    fn finish(mut self, applied: bool) {
        if !applied {
            self.delta = OwnerDelta::Unknown;
        }
        // `Drop` does the rest.
    }
}

impl Drop for ConstraintWrite<'_> {
    fn drop(&mut self) {
        let mut owners = self.writes.owners.lock();
        match (&self.delta, owners.as_mut()) {
            (OwnerDelta::Known(entries), Some(list)) => {
                for (table, names_a_foreign_key) in entries {
                    if *names_a_foreign_key {
                        list.insert(table.clone());
                    } else {
                        list.remove(table);
                    }
                }
            }
            (OwnerDelta::Unknown, _) => *owners = None,
            (OwnerDelta::Known(_), None) => {}
        }
        self.writes.finished.fetch_add(1, Ordering::SeqCst);
    }
}

/// Spec R5.6: [`WriteGate::install_layout`]'s two halves.
struct LayoutWiring {
    epochs: Arc<LayoutEpochs>,
    hook: Arc<dyn LayoutHook>,
}

impl std::fmt::Debug for LayoutWiring {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LayoutWiring").finish_non_exhaustive()
    }
}

/// The layout keys of a batch the raw walker could not read, read the copying way.
struct LayoutKeyCollector(Vec<(Box<[u8]>, Option<Box<[u8]>>)>);

impl WriteBatchIterator for LayoutKeyCollector {
    fn put(&mut self, key: Box<[u8]>, value: Box<[u8]>) {
        if super::layout_epochs::layout_key(&key).is_some() {
            self.0.push((key, Some(value)));
        }
    }

    fn delete(&mut self, key: Box<[u8]>) {
        if super::layout_epochs::layout_key(&key).is_some() {
            self.0.push((key, None));
        }
    }
}

/// Collected in the gate's existing borrowed layout-key pass. No row/value
/// copies, heap allocation or delta locks for an ordinary no-delta batch.
struct DeltaFloors {
    maxima: [u64; super::mv_delta::DELTA_ID_LANES],
    touched: u64,
}

impl Default for DeltaFloors {
    fn default() -> Self {
        Self {
            maxima: [0; super::mv_delta::DELTA_ID_LANES],
            touched: 0,
        }
    }
}

impl DeltaFloors {
    fn id(&mut self, id: u64) -> Result<()> {
        let lane = (id % super::mv_delta::DELTA_ID_LANES as u64) as usize;
        self.lane(lane, id)
    }

    fn lane(&mut self, lane: usize, id: u64) -> Result<()> {
        let maximum = self
            .maxima
            .get_mut(lane)
            .ok_or_else(|| Error::storage("Invalid delta allocator lane"))?;
        *maximum = (*maximum).max(id);
        self.touched |= 1u64 << lane;
        Ok(())
    }

    fn key(&mut self, db: &DB, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        use super::mv_delta::*;
        if key.starts_with(b"delta:") {
            self.id(delta_key_id(key).ok_or_else(|| Error::storage("Invalid delta record key"))?)?;
        } else if key.starts_with(DELTA_FLOOR_PREFIX) {
            let lane = delta_floor_lane(key).ok_or_else(|| Error::storage("Invalid delta allocator floor key"))?;
            let id = value.map(decode_delta_id).transpose()?.unwrap_or(0);
            self.lane(lane, id)?;
        } else if key == LEGACY_DELTA_ID_KEY {
            // Preserve even a legacy marker's deletion. A regressing late put
            // remains compatible input, but cannot lower a permanent floor.
            if let Some(value) = value {
                self.id(decode_delta_id(value)?)?;
            }
            if let Some(old) = db.get(key)? {
                self.id(decode_delta_id(&old)?)?;
            }
        }
        Ok(())
    }

    fn range(&mut self, db: &DB, start: &[u8], end: &[u8]) -> Result<()> {
        use super::mv_delta::*;
        // Only cold range cleanup scans retained IDs. Clip both scans to their
        // own prefixes rather than walking unrelated row payloads.
        for prefix in [b"delta:".as_slice(), DELTA_FLOOR_PREFIX] {
            let mut upper = prefix.to_vec();
            if let Some(last) = upper.last_mut() {
                *last += 1;
            }
            let lower = start.max(prefix);
            let upper = end.min(upper.as_slice());
            if lower >= upper {
                continue;
            }
            if prefix == DELTA_FLOOR_PREFIX {
                // A concurrent producer may create a previously absent lane
                // after this scan. Lock and republish every lane under the
                // range tombstone, so no such durable evidence is erased.
                self.touched = u64::MAX;
            }
            let mut options = rocksdb::ReadOptions::default();
            options.set_total_order_seek(true);
            options.set_iterate_upper_bound(upper.to_vec());
            let mut iter = db.raw_iterator_opt(options);
            iter.seek(lower);
            while iter.valid() {
                let key = iter.key().ok_or_else(|| Error::storage("Missing delta cleanup key"))?;
                if key >= upper {
                    break;
                }
                self.key(
                    db,
                    key,
                    if prefix == DELTA_FLOOR_PREFIX {
                        iter.value()
                    } else {
                        None
                    },
                )?;
                iter.next();
            }
            iter.status()?;
        }
        if start <= LEGACY_DELTA_ID_KEY && LEGACY_DELTA_ID_KEY < end {
            self.key(db, LEGACY_DELTA_ID_KEY, None)?;
        }
        Ok(())
    }

    fn inspect(&mut self, db: &DB, operation: super::layout_epochs::BatchKey<'_>) -> Result<()> {
        use super::layout_epochs::BatchKey;
        match operation {
            BatchKey::Put(key, value) => self.key(db, key, Some(value)),
            BatchKey::Delete(key) => self.key(db, key, None),
            BatchKey::Range(start, end) => self.range(db, start, end),
            BatchKey::Merge(key) if key.starts_with(b"delta:") || key.starts_with(b"meta:delta:") => Err(
                Error::storage("MV delta allocator records do not support merge operands"),
            ),
            BatchKey::Merge(_) => Ok(()),
        }
    }
}

/// A write past the gate, until its RocksDB call returned.
struct InFlight<'a>(&'a AtomicU64);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl InFlight<'_> {
    #[inline]
    fn into_arc(self, gate: &Arc<WriteGate>) -> InFlightArc {
        std::mem::forget(self);
        InFlightArc(Some(Arc::clone(gate)))
    }
}

impl WriteGate {
    pub(crate) fn quarantine_table(&self, table: &str, reason: &str) {
        self.unavailable_tables
            .write()
            .insert(table.to_string(), reason.to_string());
        self.has_unavailable_tables.store(true, Ordering::Release);
    }

    #[inline]
    pub(crate) fn has_quarantined_tables(&self) -> bool {
        self.has_unavailable_tables.load(Ordering::Acquire)
    }

    pub(crate) fn check_table_available(&self, table: &str) -> Result<()> {
        if !self.has_unavailable_tables.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some(reason) = self.unavailable_tables.read().get(table) {
            return Err(Error::storage(format!(
                "writes to table '{table}' are unavailable after index reconciliation failed ({reason}); reopen to rebuild its indexes"
            )));
        }
        Ok(())
    }

    fn check_available_key(&self, key: &[u8]) -> Result<()> {
        if !self.has_unavailable_tables.load(Ordering::Acquire) {
            return Ok(());
        }
        let unavailable = self.unavailable_tables.read();
        for (table, reason) in unavailable.iter() {
            if ["data:", "dict:", "col:", "colz:", "colp:"]
                .iter()
                .any(|prefix| key.starts_with(format!("{prefix}{table}:").as_bytes()))
            {
                return Err(Error::storage(format!(
                    "writes to table '{table}' are unavailable after index reconciliation failed ({reason}); reopen to rebuild its indexes"
                )));
            }
        }
        Ok(())
    }

    fn check_available_batch(&self, batch: &WriteBatch) -> Result<()> {
        if !self.has_unavailable_tables.load(Ordering::Acquire) {
            return Ok(());
        }
        // The C put/delete iterator omits range deletions. Decode this rare
        // failure-mode check from the pinned RocksDB record format, including
        // explicit column families, so a range cannot bypass the quarantine.
        fn varint(input: &mut &[u8]) -> Option<u32> {
            let mut value = 0;
            for shift in (0..35).step_by(7) {
                let (&byte, rest) = input.split_first()?;
                *input = rest;
                value |= u32::from(byte & 0x7f) << shift;
                if byte & 0x80 == 0 {
                    return Some(value);
                }
            }
            None
        }
        fn bytes<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
            let length = varint(input)? as usize;
            let (value, rest) = (*input).split_at_checked(length)?;
            *input = rest;
            Some(value)
        }
        let invalid = || Error::storage("cannot validate write batch while a table's indexes are unavailable");
        let mut input = batch.data().get(12..).ok_or_else(invalid)?;
        while let Some((&tag, rest)) = input.split_first() {
            input = rest;
            let (family, value, range) = match tag {
                0 | 7 => (false, false, false),
                1 | 2 => (false, true, false),
                4 | 8 => (true, false, false),
                5 | 6 => (true, true, false),
                15 => (false, false, true),
                14 => (true, false, true),
                3 => {
                    bytes(&mut input).ok_or_else(invalid)?;
                    continue;
                }
                _ => return Err(invalid()),
            };
            let family = if family {
                varint(&mut input).ok_or_else(invalid)?
            } else {
                0
            };
            let key = bytes(&mut input).ok_or_else(invalid)?;
            let second = if value || range {
                Some(bytes(&mut input).ok_or_else(invalid)?)
            } else {
                None
            };
            if family != 0 {
                continue;
            }
            if range {
                let end = second.ok_or_else(invalid)?;
                for (table, reason) in self.unavailable_tables.read().iter() {
                    for prefix in ["data:", "dict:", "col:", "colz:", "colp:"] {
                        let start = format!("{prefix}{table}:").into_bytes();
                        let mut limit = start.clone();
                        if let Some(last) = limit.last_mut() {
                            *last += 1;
                        }
                        if key < limit.as_slice() && end > start.as_slice() {
                            return Err(Error::storage(format!(
                                "writes to table '{table}' are unavailable after index reconciliation failed ({reason}); reopen to rebuild its indexes"
                            )));
                        }
                    }
                }
            } else {
                self.check_available_key(key)?;
            }
        }
        Ok(())
    }

    fn with_mode(mode: GateMode) -> Arc<Self> {
        Arc::new(Self {
            mode,
            refusals: AtomicU64::new(0),
            has_unavailable_tables: AtomicBool::new(false),
            unavailable_tables: parking_lot::RwLock::new(std::collections::HashMap::new()),
            fenced: AtomicBool::new(false),
            fence_reason: parking_lot::RwLock::new(None),
            in_flight: AtomicU64::new(0),
            row_lock_detector: AtomicBool::new(false),
            freeze_active: Arc::new(AtomicBool::new(false)),
            freeze: OnceLock::new(),
            freeze_runs: AtomicU64::new(0),
            ceiling: AtomicUsize::new(MAX_WRITE_GROUP_BYTES),
            layout: OnceLock::new(),
            counter_locks: dashmap::DashMap::new(),
            counter_apply_tracks: dashmap::DashMap::new(),
            counter_values: OnceLock::new(),
            counter_change_epochs: Box::new(std::array::from_fn(|_| AtomicU64::new(1))),
            delta_id: AtomicU64::new(0),
            delta_ids_installed: AtomicBool::new(false),
            delta_floor_locks: std::array::from_fn(|_| parking_lot::Mutex::new(())),
            constraint_writes: ConstraintWrites::default(),
            index_definition_writes: IndexDefinitionWrites::default(),
            constraint_records_sealed: AtomicBool::new(false),
            serializable: OnceLock::new(),
            shard_state: OnceLock::new(),
            shard_engine: OnceLock::new(),
            direct_redo: OnceLock::new(),
            combiners: std::array::from_fn(|_| UnsyncedBatchCombiner::default()),
            async_combiners: std::array::from_fn(|_| Arc::new(AsyncCombinerShared::default())),
            async_combiner_workers: std::array::from_fn(|_| AsyncCombinerWorkerHandle::default()),
            session_txn_count_ref: OnceLock::new(),
            fast_autocommit_in_flight: AtomicUsize::new(0),
        })
    }

    /// Install the owning database's active session-transaction counter so async
    /// commits only run inline when no concurrent session transactions are open.
    pub(crate) fn install_session_txn_counter(&self, counter: Arc<AtomicUsize>) {
        let _ = self.session_txn_count_ref.set(counter);
    }

    #[inline]
    pub(crate) fn enter_fast_autocommit(&self) -> FastAutocommitGuard<'_> {
        self.fast_autocommit_in_flight.fetch_add(1, Ordering::Relaxed);
        FastAutocommitGuard(self)
    }

    /// Install the engine's `ShardEngineState` once at open so every transaction
    /// committing through this gate can re-verify shard map generations under `map_lock`.
    pub(crate) fn install_shard_state(&self, state: Arc<crate::shard::identity::ShardEngineState>) {
        let _ = self.shard_state.set(state);
    }

    /// Access the installed `ShardEngineState`, if any.
    #[inline]
    pub(crate) fn shard_state(&self) -> Option<&Arc<crate::shard::identity::ShardEngineState>> {
        self.shard_state.get()
    }

    /// Install a weak `StorageEngine` handle once `Arc<StorageEngine>` is constructed.
    pub(crate) fn install_shard_engine(&self, engine: &Arc<super::StorageEngine>) {
        let _ = self.shard_engine.set(Arc::downgrade(engine));
    }

    /// Install the Option 2 `DirectRedoLgwr` durability engine onto this gate.
    pub(crate) fn install_direct_redo(&self, redo: Arc<super::redo_lgwr::DirectRedoLgwr>) {
        let _ = self.direct_redo.set(redo);
    }

    #[inline]
    fn can_combiner_serve_sharded(&self) -> bool {
        let Some(st) = self.shard_state.get() else {
            return true;
        };
        if !st.is_sharded_node() {
            return true;
        }
        if self.shard_dirty_active() || st.verify_write_groups.load(Ordering::Relaxed) {
            return false;
        }
        let view = st.map.load();
        view.version > 0 && view.confirmed
    }

    #[inline]
    fn current_shard_generation(&self) -> Option<u64> {
        let st = self.shard_state.get()?;
        if !st.is_sharded_node() {
            return None;
        }
        Some(crate::shard::guard::pinned_checked_generation().unwrap_or_else(|| st.map.load().generation))
    }

    fn verify_and_guard_sharded_combiner<'a>(
        &'a self,
        expected_gens: impl Iterator<Item = Option<u64>>,
        batch: &WriteBatch,
    ) -> Result<Option<parking_lot::RwLockReadGuard<'a, ()>>> {
        let Some(st) = self.shard_state.get() else {
            return Ok(None);
        };
        if !st.is_sharded_node() {
            return Ok(None);
        }
        let guard = st.map.map_lock.read();
        if self.shard_dirty_active() || st.verify_write_groups.load(Ordering::Relaxed) {
            return Err(Error::sql_state(
                "55000",
                "shard state changed before combined commit could apply",
            ));
        }
        let view = st.map.load();
        if view.version == 0 || !view.confirmed {
            return Err(Error::sql_state("HD001", "shard map is not confirmed on this node"));
        }
        if expected_gens.flatten().any(|g| g != view.generation) {
            let Some(eng) = self.shard_engine.get().and_then(std::sync::Weak::upgrade) else {
                return Err(Error::sql_state(
                    "55000",
                    "shard map generation moved while combined commit was queued",
                ));
            };
            crate::shard::guard::verify_write_batch_slots(&eng, batch)?;
        }
        Ok(Some(guard))
    }

    fn guard_sharded_fallback(
        &self,
        batch: &WriteBatch,
    ) -> Result<
        Option<(
            parking_lot::RwLockReadGuard<'_, ()>,
            crate::shard::guard::CheckedShardGenerationGuard,
        )>,
    > {
        let Some(st) = self.shard_state.get() else {
            return Ok(None);
        };
        if !st.is_sharded_node() {
            return Ok(None);
        }
        let guard = st.map.map_lock.read();
        if let Some(eng) = self.shard_engine.get().and_then(std::sync::Weak::upgrade) {
            crate::shard::guard::verify_write_batch_slots(&eng, batch)?;
        }
        let suspend = crate::shard::guard::suspend_checked_generation();
        Ok(Some((guard, suspend)))
    }

    #[inline]
    fn finish_redo_sync_wait(
        redo: &super::redo_lgwr::DirectRedoLgwr,
        redo_lsn: Option<u64>,
        sync: bool,
        mem_applied: Result<()>,
    ) -> Result<()> {
        if mem_applied.is_ok() {
            if let Some(lsn) = redo_lsn.filter(|_| sync) {
                let _wait = crate::session::scoped::SessionScopedState::enter_current_wait("LWLock", "WALWrite");
                return if crate::runtime_offload::in_worker_write() {
                    crate::runtime_offload::off_worker(|| redo.request_and_wait_durable(lsn))
                } else {
                    redo.request_and_wait_durable(lsn)
                };
            }
        }
        mem_applied
    }

    fn prepare_oversized_redo_wal<'a>(
        redo: &'a super::redo_lgwr::DirectRedoLgwr,
        db: &DB,
    ) -> Result<super::redo_lgwr::BypassGuard<'a>> {
        if crate::runtime_offload::in_worker_write() {
            crate::runtime_offload::off_worker(|| redo.bypass(db))
        } else {
            redo.bypass(db)
        }
    }

    /// Make sure that no record of the direct redo log from before this call is replayed
    /// after a crash. An ingested file is not in that log, so an older delete or put of
    /// one of its keys would otherwise be applied over it.
    pub(crate) fn checkpoint_redo_before_ingest(&self, db: &DB) -> Result<()> {
        let Some(redo) = self.direct_redo.get() else {
            return Ok(());
        };
        if crate::runtime_offload::in_worker_write() {
            crate::runtime_offload::off_worker(|| redo.checkpoint(db))
        } else {
            redo.checkpoint(db)
        }
    }

    /// Persist a small metadata batch durably in RocksDB's synced WAL and flushed SSTs,
    /// bypassing `DirectRedoLgwr` so preflight read-only opens observe it immediately
    /// after a crash without waiting for redo replay.
    #[track_caller]
    pub(crate) fn write_durable_bypassing_redo(&self, db: &DB, batch: WriteBatch) -> Result<()> {
        self.check_available_batch(&batch)?;
        if batch.is_empty() && !self.is_open() {
            return Ok(());
        }
        let _slot = self.admit()?;
        super::ddl_batch::check_gate_write(self, std::panic::Location::caller());
        if batch.is_empty() {
            return Ok(());
        }
        super::layout_epochs::at_durable_effect()?;
        self.refuse_oversized(&batch)?;
        let _redo_bypass = match self.direct_redo.get().map(Arc::as_ref) {
            Some(redo) => Some(Self::prepare_oversized_redo_wal(redo, db)?),
            None => None,
        };
        let mut sync_opts = WriteOptions::default();
        sync_opts.set_sync(true);
        Self::write_native_wal_batch(db, batch, Some(&sync_opts))?;
        Self::run_sync_write_opt(|| db.flush())
    }

    fn write_native_wal_batch(db: &DB, batch: WriteBatch, opts: Option<&WriteOptions>) -> Result<()> {
        match opts {
            Some(opts) => Self::run_sync_write_opt(|| db.write_opt(batch, opts)),
            // 4.42.0 R1: on the async worker, never a stalled wait (`worker_write`).
            None if worker_write::applies(opts) => worker_write::write(db, batch, false).map_err(Error::from),
            None => db.write_opt(batch, default_batch_write_opts()).map_err(Error::from),
        }
    }

    #[inline]
    fn run_sync_write_opt(f: impl FnOnce() -> std::result::Result<(), rocksdb::Error>) -> Result<()> {
        if crate::runtime_offload::in_worker_write() {
            let _wait = crate::session::scoped::SessionScopedState::enter_current_wait("LWLock", "WALWrite");
            crate::runtime_offload::off_worker(f).map_err(Error::from)
        } else {
            f().map_err(Error::from)
        }
    }

    /// The count of writes of main's constraint records, when none is in flight
    /// and this gate sees every key it writes (its engine installed the layout
    /// wiring, whose batch pass is where they are counted). `None` otherwise. A
    /// list of the records made between two equal readings holds while the
    /// reading stays the same.
    pub(crate) fn constraint_write_stamp(&self) -> Option<u64> {
        self.layout.get()?;
        let finished = self.constraint_writes.finished.load(Ordering::SeqCst);
        let started = self.constraint_writes.started.load(Ordering::SeqCst);
        (started == finished).then_some(started)
    }

    /// This gate's store seals its values: no constraint record can be read
    /// out of a batch, and every write of one gives the owner list up.
    pub(crate) fn mark_constraint_records_sealed(&self) {
        self.constraint_records_sealed.store(true, Ordering::SeqCst);
    }

    /// The tables whose constraint record names a foreign key, when the list is
    /// current: seeded by a walk and followed through every write since, none
    /// of them in flight now ([`ConstraintWrites`]).
    pub(crate) fn foreign_key_owners(&self) -> Option<Vec<String>> {
        let owners = self.constraint_writes.owners.lock();
        self.constraint_write_stamp()?;
        owners.as_ref().map(|list| list.iter().cloned().collect())
    }

    /// Seed the list with `owners`, listed by a walk of every constraint record
    /// that began under `stamp` ([`Self::constraint_write_stamp`]), unless a
    /// constraint write has started since.
    pub(crate) fn remember_foreign_key_owners(&self, stamp: u64, owners: Vec<String>) {
        let mut slot = self.constraint_writes.owners.lock();
        if self.constraint_write_stamp() == Some(stamp) {
            *slot = Some(owners.into_iter().collect());
        }
    }

    /// The count of writes of index-definition records, when none is in flight
    /// and this gate sees every key it writes; `None` otherwise (as
    /// [`Self::constraint_write_stamp`]).
    pub(crate) fn index_definition_write_stamp(&self) -> Option<u64> {
        self.layout.get()?;
        let finished = self.index_definition_writes.finished.load(Ordering::SeqCst);
        let started = self.index_definition_writes.started.load(Ordering::SeqCst);
        (started == finished).then_some(started)
    }

    /// The names of the index-definition records that name `table`, when the
    /// map is current ([`IndexDefinitionWrites`]).
    pub(crate) fn index_definitions_of_table(&self, table: &str) -> Option<Vec<String>> {
        let tables = self.index_definition_writes.tables.lock();
        self.index_definition_write_stamp()?;
        tables.as_ref().map(|map| {
            map.by_table
                .get(table)
                .map(|names| names.iter().cloned().collect())
                .unwrap_or_default()
        })
    }

    /// Seed the map with `(index, table)` pairs listed by a walk of every
    /// index-definition record that began under `stamp`, unless such a write
    /// has started since.
    pub(crate) fn remember_index_definition_tables(&self, stamp: u64, pairs: Vec<(String, String)>) {
        let mut slot = self.index_definition_writes.tables.lock();
        if self.index_definition_write_stamp() == Some(stamp) {
            let mut map = IndexDefinitionTables::default();
            for (name, table) in pairs {
                map.set(&name, Some(&table));
            }
            *slot = Some(map);
        }
    }

    pub(crate) fn install_delta_ids(&self, recovered: u64) {
        self.observe_delta_id(recovered);
        self.delta_ids_installed.store(true, Ordering::Release);
    }

    pub(crate) fn observe_delta_id(&self, id: u64) {
        self.delta_id.fetch_max(id, Ordering::AcqRel);
    }

    pub(crate) fn current_delta_id(&self) -> u64 {
        self.delta_id.load(Ordering::Acquire)
    }

    pub(crate) fn next_delta_id(&self) -> Result<u64> {
        self.delta_id
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |id| id.checked_add(1))
            .map(|previous| previous + 1)
            .map_err(|_| Error::storage("MV delta ID space is exhausted"))
    }

    /// A gate that admits every write.
    pub fn open() -> Arc<Self> {
        Self::with_mode(GateMode::Open)
    }

    /// A gate that refuses every write, naming `reason` in the error.
    pub fn closed(reason: &'static str) -> Arc<Self> {
        Self::with_mode(GateMode::Closed { reason })
    }

    /// Installed once while the owning engine is constructed, before writes.
    pub(crate) fn install_counter_values(&self, values: Arc<RowCounterValues>) {
        let _ = self.counter_values.set(values);
    }

    pub(crate) fn counter_lock(&self, table: &str) -> Arc<parking_lot::Mutex<()>> {
        if let Some(existing) = self.counter_locks.get(table) {
            return Arc::clone(existing.value());
        }
        self.counter_locks
            .entry(table.to_owned())
            .or_insert_with(|| Arc::new(parking_lot::Mutex::new(())))
            .clone()
    }

    /// True when the owning engine installed its lock-free row counter high-water map.
    #[inline]
    pub(crate) fn has_counter_values(&self) -> bool {
        self.counter_values.get().is_some()
    }

    #[inline]
    pub(crate) fn counter_table_hash(table: &str) -> u64 {
        let mut h = 0xcbf29ce484222325u64;
        for &b in table.as_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x100000001b3);
        }
        h
    }

    #[inline]
    pub(crate) fn bump_counter_change_epoch(&self, table: &str) {
        let slot = (Self::counter_table_hash(table) & 255) as usize;
        if let Some(atom) = self.counter_change_epochs.get(slot) {
            atom.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[inline]
    pub(crate) fn counter_change_epoch_by_hash(&self, hash: u64) -> u64 {
        self.counter_change_epochs
            .get((hash & 255) as usize)
            .map_or(0, |a| a.load(Ordering::Acquire))
    }

    /// Call under the counter lock, before staging its bytes and logical entry.
    /// Raising allocation state on a failed write only leaves harmless ID gaps.
    /// A standalone Transaction without an engine map reads its durable counter.
    pub(crate) fn raise_counter_high_water(&self, table: &str, minimum: u64) -> Option<u64> {
        let res = self.counter_values.get().map(|values| {
            if let Some(existing) = values.get(table) {
                existing.fetch_max(minimum, Ordering::AcqRel).max(minimum)
            } else {
                let value = values.entry(table.to_owned()).or_insert_with(|| AtomicU64::new(0));
                value.fetch_max(minimum, Ordering::AcqRel).max(minimum)
            }
        });
        if res.is_some() {
            self.bump_counter_change_epoch(table);
        }
        res
    }

    /// `table` names another table from here on, or none: what this process persisted of
    /// the counter under the name says nothing about it.
    pub(super) fn forget_applied_counter(&self, table: &str) {
        self.counter_apply_tracks.remove(table);
    }

    #[inline]
    fn counter_completion_epoch(&self, table: &str) -> u64 {
        self.counter_apply_tracks
            .get(table)
            .map_or(0, |t| t.completion_epoch.load(Ordering::SeqCst))
    }

    fn reconcile_counters_after_apply(&self, db: &DB, written: &[(&str, u64, u64)]) -> Result<()> {
        if written.is_empty() || self.constraint_records_sealed.load(Ordering::Acquire) {
            return Ok(());
        }
        for &(table, written_val, epoch_before) in written {
            // Where a table's keys count from may fall: the name can pass to another table.
            // Whoever writes it holds the table exclusively, so the last write is right.
            if super::identity_restart::is_restart_counter(table) {
                continue;
            }
            let (prev_completed, epoch_after, required) = if let Some(track) = self.counter_apply_tracks.get(table) {
                let prev = track.completed_max.fetch_max(written_val, Ordering::SeqCst);
                let after = track.completion_epoch.fetch_add(1, Ordering::SeqCst);
                let req = track.completed_max.load(Ordering::SeqCst);
                (prev, after, req)
            } else {
                let track = self.counter_apply_tracks.entry(table.to_owned()).or_default();
                let prev = track.completed_max.fetch_max(written_val, Ordering::SeqCst);
                let after = track.completion_epoch.fetch_add(1, Ordering::SeqCst);
                let req = track.completed_max.load(Ordering::SeqCst);
                (prev, after, req)
            };
            if prev_completed <= written_val && epoch_after == epoch_before {
                continue;
            }
            let mut key_stack = [0u8; 64];
            let mut key_heap: Vec<u8> = Vec::new();
            let key_len = 8 + table.len();
            let key_ref: &[u8] = if key_len <= key_stack.len() {
                for (dst, &b) in key_stack
                    .iter_mut()
                    .zip(b"counter:".iter().chain(table.as_bytes().iter()))
                {
                    *dst = b;
                }
                key_stack.get(..key_len).unwrap_or(&key_stack)
            } else {
                key_heap.reserve(key_len);
                key_heap.extend_from_slice(b"counter:");
                key_heap.extend_from_slice(table.as_bytes());
                &key_heap
            };
            let decode_counter = |raw: &[u8]| -> Option<u64> {
                <[u8; 8]>::try_from(raw)
                    .map(u64::from_le_bytes)
                    .ok()
                    .or_else(|| bincode::deserialize::<u64>(raw).ok())
            };
            let durable = db
                .get_pinned(key_ref)?
                .and_then(|raw| decode_counter(raw.as_ref()))
                .unwrap_or(0);
            if durable >= required {
                continue;
            }
            let lock = self.counter_lock(table);
            let _guard = lock.lock();
            let target = self
                .counter_apply_tracks
                .get(table)
                .map_or(required, |t| t.completed_max.load(Ordering::SeqCst))
                .max(required);
            let durable = db
                .get_pinned(key_ref)?
                .and_then(|raw| decode_counter(raw.as_ref()))
                .unwrap_or(0);
            if durable < target {
                let mut val_buf = [0u8; 8];
                bincode::serialize_into(val_buf.as_mut_slice(), &target)
                    .map_err(|e| Error::storage(format!("Failed to serialize row counter: {e}")))?;
                let redo = self.direct_redo.get().map(Arc::as_ref);
                let _ticket = match redo {
                    Some(r) => {
                        let mut ticket = r.admit_follow_up(key_ref, &val_buf)?;
                        ticket.stage_point_op(true, key_ref, Some(&val_buf))?;
                        Some(ticket)
                    }
                    None => None,
                };
                if worker_write::applies(None) {
                    worker_write::put(db, key_ref, &val_buf, redo).map_err(Error::from)?;
                } else {
                    let write_opts = if redo.is_some() {
                        memtable_only_batch_write_opts()
                    } else {
                        default_batch_write_opts()
                    };
                    db.put_opt(key_ref, val_buf, write_opts).map_err(Error::from)?;
                }
            }
        }
        Ok(())
    }

    /// This gate's mode (as opened; [`Self::is_fenced`] says whether a fence
    /// closed it since).
    pub fn mode(&self) -> GateMode {
        self.mode
    }

    /// Whether writes are admitted. Does not count as a refusal: callers whose
    /// write is an optional optimisation (a lazy backfill, a cache marker) ask
    /// this first and skip the write, so that only a write somebody actually
    /// needed shows up in [`Self::refusals`].
    pub fn is_open(&self) -> bool {
        matches!(self.mode, GateMode::Open) && !self.is_fenced()
    }

    /// How many writes this gate has refused.
    pub fn refusals(&self) -> u64 {
        self.refusals.load(Ordering::Relaxed)
    }

    /// Spec P5.1: whether a promoted standby fenced this primary.
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::SeqCst)
    }

    /// The refusal a fenced gate answers every write with.
    pub fn fence_reason(&self) -> Option<String> {
        if self.is_fenced() {
            self.fence_reason.read().clone()
        } else {
            None
        }
    }

    /// Spec P5.1 §3.2 step 1: refuse every write from now on with `reason`
    /// (which must start with [`crate::error::PRIMARY_FENCED_WRITE_REFUSED`]
    /// so the PostgreSQL wire answers it 25006). Returns whether this call
    /// raised the fence; a second fence keeps the first one's reason. Writes
    /// already past the gate are not interrupted: [`Self::wait_for_writes`]
    /// waits for them.
    pub fn fence(&self, reason: impl Into<String>) -> bool {
        {
            let mut guard = self.fence_reason.write();
            if guard.is_none() {
                *guard = Some(reason.into());
            }
        }
        !self.fenced.swap(true, Ordering::SeqCst)
    }

    /// Replace an operator fence's reason when a subsequent standby promotion
    /// supersedes this primary.
    pub fn upgrade_fence_reason(&self, reason: impl Into<String>) {
        *self.fence_reason.write() = Some(reason.into());
        self.fenced.store(true, Ordering::SeqCst);
    }

    /// Lower an operator fence (`UNFENCE`) after safety checks verified no
    /// standby was promoted past this node's epoch.
    pub fn unfence(&self) -> bool {
        let was_fenced = self.fenced.swap(false, Ordering::SeqCst);
        *self.fence_reason.write() = None;
        was_fenced
    }

    /// Wait until no write that passed the gate before the fence is still in
    /// its RocksDB call, for at most `timeout`. True when none is; false when
    /// the time ran out (a write blocked on a stalled disk) — the caller then
    /// reports its final sequence as uncertain instead of guessing.
    pub fn wait_for_writes(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        if !self.wait_for_announced(deadline) {
            return false;
        }
        // A write that went through the hook left the count when it took the
        // hook's registry, and holds it until its RocksDB call returned.
        match self.freeze.get() {
            Some(freeze) => freeze.wait_for_writers(deadline.saturating_duration_since(Instant::now())),
            None => true,
        }
    }

    fn wait_for_announced(&self, deadline: Instant) -> bool {
        loop {
            if self.in_flight.load(Ordering::SeqCst) == 0 {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Sprinter 6bc4a4040eb7 (B4): the flag `BranchFreeze` raises while some
    /// level has a live child.
    pub(crate) fn freeze_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.freeze_active)
    }

    /// Install the engine's hook. Once, at open, before the store takes writes.
    pub(crate) fn install_freeze(&self, freeze: Arc<BranchFreeze>) {
        let _ = self.freeze.set(freeze);
    }

    /// Spec R5.6: install the engine's layout epochs and hook. Once, at open, before
    /// the store takes writes.
    pub fn install_layout(&self, epochs: Arc<LayoutEpochs>, hook: Arc<dyn LayoutHook>) {
        let _ = self.layout.set(LayoutWiring { epochs, hook });
    }

    pub(super) fn install_serializable(&self, wiring: SerializableGateWiring) {
        let _ = self.serializable.set(wiring);
    }

    fn allocate_gate_stamp<'a>(&'a self, wiring: &'a SerializableGateWiring) -> PendingGateStamp<'a> {
        let (commit_ts, ()) = wiring
            .clock
            .allocate_with(|ts| wiring.conflict_registry.begin_commit(ts));
        let stamp = wiring.registry.make_stamp(commit_ts);
        PendingGateStamp {
            conflict_registry: &wiring.conflict_registry,
            stamp,
        }
    }

    fn undeclared_batch_tables(&self, batch: &WriteBatch) -> Vec<(u64, String)> {
        if super::serializable::audit::is_write_declared() || crate::shard::guard::is_import_or_drop_permit_active() {
            return Vec::new();
        }
        let Some(wiring) = self.serializable.get() else {
            return Vec::new();
        };
        if !wiring.registry.should_publish() {
            return Vec::new();
        }
        let mut collector = UndeclaredBatchCollector {
            tables: std::collections::BTreeSet::new(),
        };
        batch.iterate(&mut collector);
        collector.tables.into_iter().collect()
    }

    /// Spec R5.6: the tables a layout key names, into `tables`.
    fn layout_tables_of(
        wiring: &LayoutWiring,
        key: LayoutKey<'_>,
        value: Option<&[u8]>,
        tables: &mut Vec<String>,
        branches: &mut Vec<(u64, String)>,
    ) {
        match key {
            LayoutKey::Tables(table, other) => {
                tables.push(table.to_string());
                if let Some(other) = other {
                    tables.push(other.to_string());
                }
            }
            LayoutKey::BranchTable(level, table) => branches.push((level, table.to_string())),
            LayoutKey::Index(name) => {
                if let Some(table) = wiring.hook.index_table(name, value) {
                    tables.push(table);
                }
            }
        }
    }

    /// Spec R5.6: mark the tables whose layout `batch` changes in flight, before
    /// RocksDB sees it. No change for a batch with no layout key: a walk of the
    /// batch's bytes in place, one or two byte comparisons per key.
    /// Also what the batch does to main's constraint records, when it touches
    /// any (`Unknown` when its keys could not be walked), which the caller counts
    /// and follows ([`ConstraintWrites`]).
    fn begin_batch_change(
        &self,
        db: &DB,
        batch: &WriteBatch,
    ) -> Result<(
        LayoutChange,
        DeltaFloors,
        Option<OwnerDelta>,
        Option<IndexDefinitionDelta>,
    )> {
        use super::layout_epochs::BatchKey;
        let wiring = self.layout.get();
        let delta_ids = self.delta_ids_installed.load(Ordering::Acquire);
        let mut floors = DeltaFloors::default();
        if wiring.is_none() && !delta_ids {
            // No wiring: no stamp is ever given (`constraint_write_stamp`).
            return Ok((LayoutChange::none(), floors, None, None));
        }
        let mut tables: Vec<String> = Vec::new();
        let mut branches = Vec::new();
        let mut branch_wide = false;
        let mut constraints: Option<OwnerDelta> = None;
        let mut index_definitions: Option<IndexDefinitionDelta> = None;
        let sealed = self.constraint_records_sealed.load(Ordering::SeqCst);
        let mut inspected = Ok(());
        // One borrowed key pass, shared with the layout detector already on the
        // hot write path. Values are skipped in place; only metadata is decoded.
        let walked = super::layout_epochs::walk_batch_keys(batch.data(), |operation| {
            if delta_ids && inspected.is_ok() {
                inspected = floors.inspect(db, operation);
            }
            OwnerDelta::note(&mut constraints, operation, sealed);
            IndexDefinitionDelta::note(&mut index_definitions, operation, sealed);
            if let Some(wiring) = wiring {
                if let BatchKey::Range(start, end) = operation {
                    branch_wide |= super::layout_epochs::branch_catalog_range(start, end);
                }
                let (key, value) = match operation {
                    BatchKey::Put(key, value) => (key, Some(value)),
                    BatchKey::Delete(key) | BatchKey::Merge(key) | BatchKey::Range(key, _) => (key, None),
                };
                if let Some(found) = super::layout_epochs::layout_key(key) {
                    Self::layout_tables_of(wiring, found, value, &mut tables, &mut branches);
                }
            }
        });
        inspected?;
        if !walked {
            if delta_ids {
                return Err(Error::storage(
                    "Cannot inspect MV delta allocator operations in this write batch",
                ));
            }
            // Unknown keys: counted as a constraint write that cannot be followed.
            constraints = Some(OwnerDelta::Unknown);
            index_definitions = Some(IndexDefinitionDelta::Unknown);
            tables.clear();
            branches.clear();
            let mut collector = LayoutKeyCollector(Vec::new());
            batch.iterate(&mut collector);
            if let Some(wiring) = wiring {
                for (key, value) in &collector.0 {
                    if let Some(found) = super::layout_epochs::layout_key(key) {
                        Self::layout_tables_of(wiring, found, value.as_deref(), &mut tables, &mut branches);
                    }
                }
            }
        }
        let change = match wiring {
            Some(wiring) if !tables.is_empty() || !branches.is_empty() || branch_wide => {
                wiring.epochs.begin_scoped_change(
                    tables.iter().map(String::as_str),
                    branches.iter().map(|(level, table)| (*level, table.as_str())),
                    branch_wide,
                )
            }
            _ => LayoutChange::none(),
        };
        Ok((change, floors, constraints, index_definitions))
    }

    /// Spec R5.6: [`Self::begin_batch_change`] for one key.
    fn begin_layout_change_of_key(&self, key: &[u8], value: Option<&[u8]>) -> LayoutChange {
        let Some(wiring) = self.layout.get() else {
            return LayoutChange::none();
        };
        let Some(found) = super::layout_epochs::layout_key(key) else {
            return LayoutChange::none();
        };
        let mut tables = Vec::new();
        let mut branches = Vec::new();
        Self::layout_tables_of(wiring, found, value, &mut tables, &mut branches);
        wiring.epochs.begin_scoped_change(
            tables.iter().map(String::as_str),
            branches.iter().map(|(level, table)| (*level, table.as_str())),
            false,
        )
    }

    /// Spec R5.6: the write is done (or failed: what readers cache is dropped either
    /// way, which costs a reload): drop what readers cache of the changed tables'
    /// layouts, then end the change, so a reader that loads an epoch after it finds no
    /// cache from before it. Inside a schema statement's publication scope
    /// (`layout_epochs::PublicationScope`, `DdlBatch::commit`) the change ends when its
    /// publication is done instead.
    fn end_layout_change(&self, change: LayoutChange) {
        if change.is_empty() {
            return;
        }
        if let Some(ser) = self.serializable.get() {
            if ser.registry.should_publish() {
                let owner = ser.table_locks.current_owner_id().unwrap_or(0);
                let pending = self.allocate_gate_stamp(ser);
                for table in change.tables() {
                    ser.registry.write_log().publish_schema(
                        &pending.stamp,
                        super::table_locks::MAIN_LEVEL,
                        &table,
                        owner,
                        ser.registry.stats(),
                    );
                }
                for (level, table) in change.branch_tables() {
                    ser.registry
                        .write_log()
                        .publish_schema(&pending.stamp, level, &table, owner, ser.registry.stats());
                }
            }
        }
        if let Some(wiring) = self.layout.get() {
            let tables = change.tables();
            if !tables.is_empty() {
                wiring.hook.publish(&tables);
            }
            let branches = change.branch_tables();
            if !branches.is_empty() || change.branch_wide() {
                wiring.hook.publish_branches(&branches, change.branch_wide());
            }
        }
        super::layout_epochs::end_or_defer(change);
    }

    /// The hook, while some level has a live child. One atomic load otherwise.
    pub(crate) fn active_freeze(&self) -> Option<&Arc<BranchFreeze>> {
        if self.freeze_active.load(Ordering::SeqCst) {
            self.freeze.get()
        } else {
            None
        }
    }

    /// For the creation of a branch: a write announced before `freeze_active`
    /// was raised may not have seen it. Wait for those, until `deadline`.
    ///
    /// A write that does see the flag and has row keys leaves the count as soon
    /// as it holds the hook's registry, and one with no row keys cannot change
    /// what a child sees. So the count is only ever held for an instant under
    /// load, and a sustained stream of writers cannot starve this.
    pub(crate) fn wait_for_unhooked_writes(&self, deadline: Instant) -> bool {
        self.wait_for_announced(deadline)
    }

    /// Sprinter 6bc4a4040eb7 (B4): apply copies the hook staged itself, outside a
    /// write of the gate (`StorageEngine::freeze_row_before_side_write`). A copy
    /// changes no level's view, so it goes through nothing further.
    pub(crate) fn write_without_freeze(&self, db: &DB, batch: WriteBatch, opts: Option<&WriteOptions>) -> Result<()> {
        let slot = self.admit()?;
        let applied = self.apply(db, batch, opts, DeltaFloors::default(), None);
        drop(slot);
        applied
    }

    /// How many writes went through the freeze hook. For the tests.
    #[doc(hidden)]
    pub fn debug_freeze_runs(&self) -> u64 {
        self.freeze_runs.load(Ordering::Relaxed)
    }

    /// Sort default-column-family `Put`/`Delete` batches of >=4 ops by key using a single
    /// `WriteBatch::from_data` pass so RocksDB `set_memtable_insert_hint_per_batch(true)` hits
    /// adjacent `InlineSkipList` nodes instead of descending 21 levels per key from the root.
    fn sort_default_cf_batch_for_memtable_hint(batch: WriteBatch) -> WriteBatch {
        let count = batch.len();
        if count < 16 {
            return batch;
        }
        fn take_varint32(input: &mut &[u8]) -> Option<u32> {
            let mut value: u32 = 0;
            for shift in (0..35).step_by(7) {
                let (&byte, rest) = input.split_first()?;
                *input = rest;
                value |= u32::from(byte & 0x7f) << shift;
                if byte & 0x80 == 0 {
                    return Some(value);
                }
            }
            None
        }
        fn take_slice<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
            let length = take_varint32(input)? as usize;
            if length > input.len() {
                return None;
            }
            let (value, rest) = input.split_at(length);
            *input = rest;
            Some(value)
        }
        thread_local! {
            static SORTED_BATCH_SCRATCH: std::cell::RefCell<Vec<u8>> =
                const { std::cell::RefCell::new(Vec::new()) };
        }
        let raw = batch.data();
        let Some(header) = raw.get(..12) else {
            return batch;
        };
        let Some(mut input) = raw.get(12..) else {
            return batch;
        };
        let mut ops: Vec<(&[u8], &[u8])> = Vec::with_capacity(count);
        let mut already_sorted = true;
        let mut last_key: Option<&[u8]> = None;
        while !input.is_empty() {
            let rec_before = input;
            let Some((&tag, rest)) = input.split_first() else {
                break;
            };
            input = rest;
            match tag {
                1 => {
                    let Some(k) = take_slice(&mut input) else {
                        return batch;
                    };
                    if take_slice(&mut input).is_none() {
                        return batch;
                    }
                    if already_sorted && last_key.is_some_and(|prev| k < prev) {
                        already_sorted = false;
                    }
                    last_key = Some(k);
                    let rec_len = rec_before.len().saturating_sub(input.len());
                    let Some(rec_slice) = rec_before.get(..rec_len) else {
                        return batch;
                    };
                    ops.push((k, rec_slice));
                }
                0 => {
                    let Some(k) = take_slice(&mut input) else {
                        return batch;
                    };
                    if already_sorted && last_key.is_some_and(|prev| k < prev) {
                        already_sorted = false;
                    }
                    last_key = Some(k);
                    let rec_len = rec_before.len().saturating_sub(input.len());
                    let Some(rec_slice) = rec_before.get(..rec_len) else {
                        return batch;
                    };
                    ops.push((k, rec_slice));
                }
                _ => return batch,
            }
        }
        if already_sorted || ops.len() < 16 || ops.len() != count {
            return batch;
        }
        // Stable sort preserves exact intra-batch order for any repeated key while
        // eliminating backward jumps in RocksDB `InlineSkipList::Insert<true>`.
        ops.sort_by(|a, b| a.0.cmp(b.0));
        SORTED_BATCH_SCRATCH.with(|cell| {
            let mut buf = cell.borrow_mut();
            buf.clear();
            let total_len = raw.len();
            if buf.capacity() < total_len {
                buf.reserve(total_len);
            }
            buf.extend_from_slice(header);
            for (_, rec) in ops {
                buf.extend_from_slice(rec);
            }
            let sorted = WriteBatch::from_data(&buf);
            buf.clear();
            if buf.capacity() > 256 * 1024 {
                buf.shrink_to(64 * 1024);
            }
            sorted
        })
    }

    fn apply(
        &self,
        db: &DB,
        mut batch: WriteBatch,
        opts: Option<&WriteOptions>,
        floors: DeltaFloors,
        attempt: Option<&WriteAttempt>,
    ) -> Result<()> {
        // This is after the B4 registry and freeze-row locks. Nothing takes a
        // dictionary/stats/table lock while holding these sorted lane locks.
        let mut guards = Vec::new();
        if floors.touched != 0 {
            for (lane, lock) in self.delta_floor_locks.iter().enumerate() {
                if floors.touched & (1u64 << lane) == 0 {
                    continue;
                }
                guards.push(lock.lock());
            }
            for (lane, maximum) in floors.maxima.iter().enumerate() {
                if floors.touched & (1u64 << lane) == 0 {
                    continue;
                }
                let key = super::mv_delta::delta_floor_key(lane);
                let durable = db
                    .get(key.as_bytes())?
                    .as_deref()
                    .map(super::mv_delta::decode_delta_id)
                    .transpose()?
                    .unwrap_or(0);
                let floor = durable.max(*maximum);
                self.observe_delta_id(floor);
                // Appending overrides a stale put/delete/range in the original
                // group without cloning any payload. Floor evidence is permanent.
                batch.put(key.as_bytes(), floor.to_le_bytes());
            }
        }
        let batch = super::tde::maybe_seal_sidecar_batch(db, batch)?;
        // Include normalized metadata as well as B4 copies in the physical cap.
        self.refuse_oversized(&batch)?;
        let batch = Self::sort_default_cf_batch_for_memtable_hint(batch);
        let redo_engine = self.direct_redo.get().map(Arc::as_ref);
        // Find room in the redo log, or checkpoint for an oversized batch, BEFORE
        // marking `attempt` started, so that a refusal stays `NotWritten` instead of
        // quarantining the table as `Unknown`.
        // Fetch serialized batch bytes once when redo is active (avoiding duplicate FFI calls).
        let batch_is_empty = batch.is_empty();
        let redo_batch_bytes = match redo_engine {
            Some(_) if !batch_is_empty => Some(batch.data()),
            _ => None,
        };
        let oversized_redo_guard = match (redo_engine, redo_batch_bytes) {
            (Some(redo), Some(bytes)) if !redo.fits_in_ring(bytes.len()) => {
                Some(Self::prepare_oversized_redo_wal(redo, db)?)
            }
            _ => None,
        };
        let mut redo_ticket = match (redo_engine, redo_batch_bytes) {
            (Some(redo), Some(bytes)) if oversized_redo_guard.is_none() => Some(redo.admit(bytes.len())?),
            _ => None,
        };
        if let Some(attempt) = attempt {
            attempt.native_started();
        }
        #[cfg(any(test, feature = "internal-tests"))]
        if FAIL_NEXT_NATIVE_WRITE_BEFORE_APPLY.with(|fail| fail.replace(false)) {
            return Err(Error::storage(
                "injected native write error before apply; outcome is unknown",
            ));
        }
        let applied = if let Some(redo) = redo_engine.filter(|_| oversized_redo_guard.is_none()) {
            let in_worker = crate::runtime_offload::in_worker_write();
            let (redo_lsn, redo_pin) = match (redo_ticket.as_mut(), redo_batch_bytes) {
                (Some(ticket), Some(bytes)) => {
                    if in_worker {
                        let (lsn, pin) = ticket.stage_pinned(bytes)?;
                        (Some(lsn), pin)
                    } else {
                        (Some(ticket.stage(bytes)?), None)
                    }
                }
                _ => (None, None),
            };
            #[cfg(any(test, feature = "internal-tests"))]
            redo.test_hooks().run_after_stage()?;
            let mem_applied = if in_worker {
                worker_write::write_with_redo_pin(db, batch, redo_pin)
            } else {
                db.write_opt(batch, memtable_only_batch_write_opts())
            }
            .map_err(Error::from);
            // The rows are in the memtable: a checkpoint may pass this commit now.
            drop(redo_ticket);
            Self::finish_redo_sync_wait(redo, redo_lsn, opts.is_some(), mem_applied)
        } else {
            #[cfg(any(test, feature = "internal-tests"))]
            if let Some(redo) = redo_engine {
                redo.test_hooks().run_before_native_write()?;
            }
            Self::write_native_wal_batch(db, batch, opts)
        };
        drop(oversized_redo_guard);
        #[cfg(any(test, feature = "internal-tests"))]
        let applied = if applied.is_ok() && FAIL_NEXT_NATIVE_WRITE_AFTER_APPLY.with(|fail| fail.replace(false)) {
            Err(Error::storage(
                "injected native write error after apply; outcome is unknown",
            ))
        } else {
            applied
        };
        if applied.is_ok() {
            if let Some(attempt) = attempt {
                attempt.native_succeeded();
            }
        }
        drop(guards);
        applied
    }

    /// Simulate an ambiguous native error after applying the observed owning group.
    #[cfg(any(test, feature = "internal-tests"))]
    #[doc(hidden)]
    pub fn debug_fail_next_native_write_after_apply(&self) {
        FAIL_NEXT_NATIVE_WRITE_AFTER_APPLY.with(|fail| fail.set(true));
    }

    /// Make this thread's next write in a worker-write scope behave as if RocksDB
    /// had refused to make it without waiting: it is made off the worker.
    #[cfg(any(test, feature = "internal-tests"))]
    #[doc(hidden)]
    pub fn debug_stall_next_worker_write(&self) {
        STALL_NEXT_WORKER_WRITE.with(|stall| stall.set(true));
    }

    /// How many writes of a worker-write scope RocksDB refused to make without
    /// waiting, in this process: each was made again off the async worker.
    #[doc(hidden)]
    pub fn debug_stalled_worker_writes() -> u64 {
        worker_write::stalled_writes()
    }

    /// Simulate a native error that did not apply the owning group. An observer
    /// has already entered Unknown; this also exercises unobserved owners.
    #[cfg(any(test, feature = "internal-tests"))]
    #[doc(hidden)]
    pub fn debug_fail_next_native_write_before_apply(&self) {
        FAIL_NEXT_NATIVE_WRITE_BEFORE_APPLY.with(|fail| fail.set(true));
    }

    /// Spec R5 decision 6 (R5.3): the one ceiling of a write group. A group above
    /// [`MAX_WRITE_GROUP_BYTES`] can be neither served to a
    /// standby nor archived (`GroupTooLarge` at every poll, for good), so it is
    /// refused here, before RocksDB sees it: 54000, nothing written. Here, because
    /// this is the one place that sees B4's frozen copies, the logical-WAL entries a
    /// commit seals in last, and every writer that builds its own batch.
    pub(crate) fn refuse_oversized(&self, batch: &WriteBatch) -> Result<()> {
        self.refuse_encoded_group_bytes(batch.size_in_bytes())
    }

    #[inline]
    fn refuse_encoded_group_bytes(&self, bytes: usize) -> Result<()> {
        let limit = self.ceiling.load(Ordering::Relaxed);
        if bytes > limit {
            self.refusals.fetch_add(1, Ordering::Relaxed);
            return Err(Error::write_group_too_large(bytes, limit));
        }
        Ok(())
    }

    /// Exact CF0 point-operation encoding in the pinned RocksDB 8.10 native
    /// WriteBatch: 12-byte header, one-byte operation tag, then varint32-prefixed
    /// key and (for PUT) value. See write_batch_internal.h::kHeader and
    /// write_batch.cc::WriteBatchInternal::{Put,Delete}. Other CFs/operations
    /// and B4 augmentation always use the actual batch through `apply`.
    /// This avoids building/copying a second batch around DB::put/delete.
    #[inline]
    fn refuse_point_group(&self, key_len: usize, value_len: Option<usize>) -> Result<()> {
        #[inline]
        fn prefixed_bytes(bytes: usize) -> usize {
            let mut remaining = bytes;
            let mut prefix = 1usize;
            while remaining >= 128 {
                remaining >>= 7;
                prefix += 1;
            }
            bytes.saturating_add(prefix)
        }
        let bytes = 12usize
            .saturating_add(1)
            .saturating_add(prefixed_bytes(key_len))
            .saturating_add(value_len.map(prefixed_bytes).unwrap_or(0));
        self.refuse_encoded_group_bytes(bytes)
    }

    /// The ceiling [`Self::refuse_oversized`] applies now: [`MAX_WRITE_GROUP_BYTES`],
    /// unless a test lowered it. Spec R5.4 (review F13): a transaction staging a group
    /// refuses it as soon as what it staged passes this (`Transaction::put`), instead
    /// of building the whole batch to be refused here.
    pub fn write_group_ceiling(&self) -> usize {
        self.ceiling.load(Ordering::Relaxed)
    }

    /// Tests only: lower the ceiling of [`Self::refuse_oversized`] (it is
    /// [`MAX_WRITE_GROUP_BYTES`], about 4 GiB, otherwise), so a test can show a refusal
    /// without building a 4 GiB batch.
    #[doc(hidden)]
    pub fn debug_set_write_group_ceiling(&self, bytes: Option<usize>) {
        self.ceiling
            .store(bytes.unwrap_or(MAX_WRITE_GROUP_BYTES), Ordering::Relaxed);
    }

    /// Sprinter 6bc4a4040eb7 (B4): THE write funnel while some level has a live
    /// child branch; see `storage::branch_freeze`. `slot` is this write's
    /// announcement.
    ///
    /// It runs on the writer's own thread. Past `stage` the batch holds what the
    /// hook adds to it, and it holds the table locks or row stripes of
    /// `BranchFreeze`. Only the private, sorted delta-floor lane locks may be
    /// taken below them before RocksDB; they never acquire storage/table locks
    /// and are released before publication or replication waits.
    fn write_frozen(
        &self,
        db: &DB,
        mut batch: WriteBatch,
        opts: Option<&WriteOptions>,
        slot: InFlight<'_>,
        floors: DeltaFloors,
        attempt: Option<&WriteAttempt>,
    ) -> Result<()> {
        self.freeze_runs.fetch_add(1, Ordering::Relaxed);
        let Some(freeze) = self.freeze.get() else {
            let applied = self.apply(db, batch, opts, floors, attempt);
            drop(slot);
            return applied;
        };
        let touches = BranchFreeze::row_touches(&batch);
        if touches.is_empty() {
            let applied = self.apply(db, batch, opts, floors, attempt);
            drop(slot);
            return applied;
        }
        let registry = freeze.registry_for_write();
        // The registry answers for this write from here: holding it is what a
        // new branch waits for, and a fence too.
        drop(slot);
        let mut flush = |chunk: WriteBatch| self.apply(db, chunk, opts, DeltaFloors::default(), None);
        let work = freeze.stage(&registry, db, &touches, &mut batch, &mut flush)?;
        let applied = self.apply(db, batch, opts, floors, attempt);
        // Bumps what the frozen rows' readers cache, also after a failure: the
        // write may have reached RocksDB.
        work.finish(applied.is_ok());
        drop(registry);
        applied
    }

    /// The refusal of a fenced gate, counted.
    fn fenced_refusal(&self) -> Error {
        self.refusals.fetch_add(1, Ordering::Relaxed);
        Error::primary_fenced_write_refused(
            self.fence_reason
                .read()
                .clone()
                .unwrap_or_else(|| crate::error::PRIMARY_FENCED_WRITE_REFUSED.to_string()),
        )
    }

    /// `Ok` when writes are admitted; otherwise counts a refusal and returns
    /// the error a refused write reports. The mode is asked first, then the
    /// fence (spec P5.1).
    pub fn check(&self) -> Result<()> {
        match self.mode {
            GateMode::Open if self.is_fenced() => Err(self.fenced_refusal()),
            GateMode::Open => Ok(()),
            GateMode::Closed { reason } => {
                self.refusals.fetch_add(1, Ordering::Relaxed);
                Err(Error::storage(format!(
                    "write refused on a {reason}: this database was opened without write access, and only a \
                     primary open may change it"
                )))
            }
        }
    }

    /// Admit one write: announce it, then [`Self::check`] (module
    /// documentation, "Fencing"). The returned guard ends the announcement
    /// once the RocksDB call returned.
    fn admit(&self) -> Result<InFlight<'_>> {
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        let slot = InFlight(&self.in_flight);
        self.check()?;
        Ok(slot)
    }

    /// Spec R5.1: this database's statements are running from now on, so a row write
    /// with no lock on its table is a missed path.
    pub(crate) fn arm_row_lock_detector(&self) {
        self.row_lock_detector.store(true, Ordering::Relaxed);
    }

    /// Disarm the row-lock detector in unit tests that exercise the async combiner
    /// path (`try_enqueue_or_apply_combiner`), which debug builds otherwise bypass.
    #[cfg(test)]
    pub(crate) fn disarm_row_lock_detector_for_test(&self) {
        self.row_lock_detector.store(false, Ordering::Relaxed);
    }

    /// `DB::write` / `DB::write_opt` behind the gate.
    ///
    /// A batch with no operations changes nothing, so on a closed gate it is a
    /// no-op rather than a refusal: a read-only transaction's COMMIT applies an
    /// empty batch, and that is not an attempt to write. On an open gate it is
    /// handed to RocksDB unchanged, exactly as before the gate existed.
    #[track_caller]
    pub fn write(&self, db: &DB, batch: WriteBatch, opts: Option<&WriteOptions>) -> Result<()> {
        self.write_inner(db, batch, opts, None)
    }

    /// Observe only the owning native group, never B4's preliminary copy chunks.
    #[track_caller]
    pub(crate) fn write_observed(
        &self,
        db: &DB,
        batch: WriteBatch,
        opts: Option<&WriteOptions>,
        attempt: &WriteAttempt,
    ) -> Result<()> {
        self.write_inner(db, batch, opts, Some(attempt))
    }

    #[inline]
    fn batch_is_combinable_cf0(batch: &WriteBatch) -> bool {
        let mut only_cf0_put_del = true;
        let walked = super::layout_epochs::walk_batch_keys(batch.data(), |op| {
            if matches!(
                op,
                super::layout_epochs::BatchKey::Merge(_) | super::layout_epochs::BatchKey::Range(_, _)
            ) {
                only_cf0_put_del = false;
            }
        });
        walked && only_cf0_put_del
    }

    fn put_normalized_counters(&self, batch: &mut WriteBatch, sorted: &[(&str, u64)]) -> Result<Vec<u64>> {
        let mut key_buf = String::with_capacity(64);
        let mut val_buf = [0u8; 8];
        let mut currents = Vec::with_capacity(sorted.len());
        for (table, staged) in sorted {
            let current = self.raise_counter_high_water(table, *staged).unwrap_or(*staged);
            currents.push(current);
            key_buf.clear();
            key_buf.push_str("counter:");
            key_buf.push_str(table);
            bincode::serialize_into(val_buf.as_mut_slice(), &current)
                .map_err(|e| Error::storage(format!("Failed to serialize row counter: {e}")))?;
            batch.put(key_buf.as_bytes(), val_buf);
        }
        Ok(currents)
    }

    /// Execute an unsynced commit batch with optional `counter:` stages through
    /// the clean-room leader-follower combiner when contended (collapsing `N`
    /// concurrent RocksDB WAL writes + sorted `counter_locks` holds into `1`),
    /// and running zero-copy directly when uncontended.
    #[track_caller]
    pub(crate) fn can_accept_cohort_escrow(&self) -> bool {
        #[cfg(any(test, feature = "internal-tests"))]
        let fault_armed = FAIL_NEXT_NATIVE_WRITE_BEFORE_APPLY.with(|f| f.get())
            || FAIL_NEXT_NATIVE_WRITE_AFTER_APPLY.with(|f| f.get())
            || STALL_NEXT_WORKER_WRITE.with(|f| f.get());
        #[cfg(not(any(test, feature = "internal-tests")))]
        let fault_armed = false;

        self.counter_values.get().is_some()
            && !fault_armed
            && !self.has_unavailable_tables.load(Ordering::Acquire)
            && !self.freeze_active.load(Ordering::SeqCst)
            && self.can_combiner_serve_sharded()
    }

    pub(crate) fn write_with_counter_stages(
        &self,
        db: &DB,
        batch: WriteBatch,
        counters: Vec<(String, u64)>,
        wal_last_lsn: Option<u64>,
        attempt: Option<&WriteAttempt>,
    ) -> Result<()> {
        self.write_with_counter_stages_and_escrow(db, batch, counters, wal_last_lsn, None, None, None, false, attempt)
    }

    fn release_inflight_batch(&self, in_flights: &mut Vec<InFlightArc>) {
        let mut count = 0u64;
        for mut slot in in_flights.drain(..) {
            if slot.disarm().is_some() {
                count += 1;
            }
        }
        if count > 0 {
            self.in_flight.fetch_sub(count, Ordering::SeqCst);
        }
    }

    #[inline]
    fn async_combiner_stripe(&self, idx: usize) -> &Arc<AsyncCombinerShared> {
        let [s0, s1, s2, s3, s4, s5, s6, s7, s8, s9, s10, s11, s12, s13, s14, s15] = &self.async_combiners;
        match idx & 15 {
            0 => s0,
            1 => s1,
            2 => s2,
            3 => s3,
            4 => s4,
            5 => s5,
            6 => s6,
            7 => s7,
            8 => s8,
            9 => s9,
            10 => s10,
            11 => s11,
            12 => s12,
            13 => s13,
            14 => s14,
            _ => s15,
        }
    }

    #[inline]
    fn async_combiner_worker(&self, idx: usize) -> &AsyncCombinerWorkerHandle {
        let [w0, w1, w2, w3, w4, w5, w6, w7, w8, w9, w10, w11, w12, w13, w14, w15] = &self.async_combiner_workers;
        match idx & 15 {
            0 => w0,
            1 => w1,
            2 => w2,
            3 => w3,
            4 => w4,
            5 => w5,
            6 => w6,
            7 => w7,
            8 => w8,
            9 => w9,
            10 => w10,
            11 => w11,
            12 => w12,
            13 => w13,
            14 => w14,
            _ => w15,
        }
    }

    fn ensure_async_combiner_worker_locked(self: &Arc<Self>, stripe_idx: usize, st: &mut AsyncCombinerState) -> bool {
        if st.worker_spawned {
            return true;
        }
        if st.shutdown {
            return false;
        }
        let stripe_slot = stripe_idx & (ASYNC_COMBINER_STRIPES - 1);
        let weak_gate = Arc::downgrade(self);
        let shared = Arc::clone(self.async_combiner_stripe(stripe_slot));
        match std::thread::Builder::new()
            .name(format!("hdb-comb-{stripe_slot}"))
            .spawn(move || Self::run_async_combiner_worker(stripe_slot, weak_gate, shared))
        {
            Ok(join_handle) => {
                *self.async_combiner_worker(stripe_slot).0.lock() = Some(join_handle);
                st.worker_spawned = true;
                true
            }
            Err(_) => false,
        }
    }

    fn pop_async_cohort_locked(
        st: &mut AsyncCombinerState,
        queued_len: &AtomicUsize,
        first_db: &Arc<DB>,
        first_declared: bool,
        total_bytes: &mut usize,
        combine_limit: usize,
        cohort: &mut Vec<AsyncCombineTicket>,
        max_take: usize,
    ) {
        while cohort.len() < max_take {
            let Some(next) = st.queue.pop_front() else {
                break;
            };
            if !Arc::ptr_eq(&next.db, first_db) || next.write_declared != first_declared {
                st.queue.push_front(next);
                break;
            }
            let ticket_bytes = next.payload.estimated_batch_bytes();
            if *total_bytes > 0 && total_bytes.saturating_add(ticket_bytes) > combine_limit {
                st.queue.push_front(next);
                break;
            }
            queued_len.fetch_sub(1, Ordering::Relaxed);
            *total_bytes = total_bytes.saturating_add(ticket_bytes);
            cohort.push(next);
        }
    }

    fn run_async_combiner_worker(
        stripe_idx: usize,
        weak_gate: std::sync::Weak<Self>,
        shared: Arc<AsyncCombinerShared>,
    ) {
        const ASYNC_COMBINER_IDLE_HIBERNATE: Duration = Duration::from_secs(5);
        struct WorkerExitGuard {
            shared: Arc<AsyncCombinerShared>,
            exited_cleanly: bool,
        }
        impl Drop for WorkerExitGuard {
            fn drop(&mut self) {
                if self.exited_cleanly {
                    return;
                }
                let leftover: Vec<AsyncCombineTicket> = {
                    let mut st = self.shared.state.lock();
                    st.worker_running = false;
                    st.worker_spawned = false;
                    self.shared.queued_len.store(0, Ordering::Relaxed);
                    st.queue.drain(..).collect()
                };
                let err = Err("combiner worker exited".to_string());
                for ticket in leftover {
                    drop(ticket.in_flight);
                    ticket.slot.notify_done(&err, false, false);
                }
            }
        }

        let mut exit_guard = WorkerExitGuard {
            shared: Arc::clone(&shared),
            exited_cleanly: false,
        };

        let mut consecutive_cohorts: u32 = 0;

        loop {
            let mut st = shared.state.lock();
            if (st.queue.is_empty() || st.inline_busy) && !st.shutdown {
                if st.worker_running && !st.inline_busy {
                    let is_session_stripe = stripe_idx < 12 || stripe_idx == 13;
                    let (active_sessions, fast_auto) = weak_gate
                        .upgrade()
                        .map(|g| {
                            let s = if is_session_stripe {
                                g.session_txn_count_ref.get().map_or(0, |c| c.load(Ordering::Relaxed))
                            } else {
                                0
                            };
                            let fa = if stripe_idx == 12 {
                                g.fast_autocommit_in_flight.load(Ordering::Relaxed)
                            } else {
                                0
                            };
                            (s, fa)
                        })
                        .unwrap_or((0, 0));
                    let spin_us = if stripe_idx == 12 && (fast_auto >= 1 || consecutive_cohorts >= 2) {
                        25
                    } else if stripe_idx == 13 && active_sessions >= 8 {
                        35
                    } else if stripe_idx < 8 && active_sessions >= 16 {
                        25
                    } else if stripe_idx < 8 && active_sessions >= 4 {
                        12
                    } else if is_session_stripe && active_sessions >= 16 {
                        15
                    } else if is_session_stripe && active_sessions >= 4 {
                        8
                    } else {
                        0
                    };
                    drop(st);
                    if spin_us > 0 {
                        let spin_start = Instant::now();
                        let mut it = 0u32;
                        loop {
                            if shared.queued_len.load(Ordering::Acquire) != 0 {
                                break;
                            }
                            it = it.wrapping_add(1);
                            if it.trailing_zeros() >= 5 && spin_start.elapsed() >= Duration::from_micros(spin_us) {
                                break;
                            }
                            std::hint::spin_loop();
                        }
                    } else {
                        for _ in 0..64 {
                            if shared.queued_len.load(Ordering::Acquire) != 0 {
                                break;
                            }
                            std::hint::spin_loop();
                        }
                    }
                    st = shared.state.lock();
                }
                while (st.queue.is_empty() || st.inline_busy) && !st.shutdown {
                    st.worker_running = false;
                    consecutive_cohorts = 0;
                    if shared.cv.wait_for(&mut st, ASYNC_COMBINER_IDLE_HIBERNATE).timed_out()
                        && st.queue.is_empty()
                        && !st.inline_busy
                        && !st.shutdown
                    {
                        st.worker_spawned = false;
                        exit_guard.exited_cleanly = true;
                        return;
                    }
                }
            }
            if st.shutdown && st.queue.is_empty() {
                st.worker_running = false;
                st.worker_spawned = false;
                exit_guard.exited_cleanly = true;
                break;
            }
            let Some(gate) = weak_gate.upgrade() else {
                st.worker_running = false;
                st.worker_spawned = false;
                break;
            };
            st.worker_running = true;
            let Some(first) = st.queue.pop_front() else {
                continue;
            };
            shared.queued_len.fetch_sub(1, Ordering::Relaxed);
            consecutive_cohorts = consecutive_cohorts.saturating_add(1);
            let rt_handle = st.rt_handle.clone();
            let first_db = Arc::clone(&first.db);
            let first_declared = first.write_declared;
            let combine_limit = gate.write_group_ceiling().saturating_div(2).max(65_536);
            let mut total_bytes = first.payload.estimated_batch_bytes();
            let mut cohort = Vec::with_capacity(16);
            Self::pop_async_cohort_locked(
                &mut st,
                &shared.queued_len,
                &first_db,
                first_declared,
                &mut total_bytes,
                combine_limit,
                &mut cohort,
                MAX_COMBINED_COHORT_BATCHES - 1,
            );
            let active_sessions = gate
                .session_txn_count_ref
                .get()
                .map_or(0, |c| c.load(Ordering::Relaxed));
            let is_session_stripe = stripe_idx < 12 || stripe_idx == 13;
            let (target_cohort, spin_window) = if stripe_idx == 13 {
                let sync_target = if active_sessions >= 48 {
                    (active_sessions / 2).clamp(8, 32)
                } else {
                    8
                };
                (sync_target, Duration::from_micros(16))
            } else if stripe_idx < 8 {
                if active_sessions >= 96 {
                    (8usize, Duration::from_micros(4))
                } else if active_sessions >= 48 {
                    (6usize, Duration::from_micros(3))
                } else if active_sessions >= 16 {
                    (3usize, Duration::from_micros(2))
                } else {
                    (2usize, Duration::from_micros(1))
                }
            } else {
                (2usize, Duration::from_micros(2))
            };
            if is_session_stripe
                && active_sessions >= 8
                && 1 + cohort.len() < target_cohort
                && total_bytes < combine_limit
            {
                if 1 + cohort.len() < target_cohort {
                    drop(st);
                    let spin_start = Instant::now();
                    let mut it = 0u32;
                    while 1 + cohort.len() < target_cohort && total_bytes < combine_limit {
                        if shared.queued_len.load(Ordering::Acquire) != 0 {
                            let mut st_recheck = shared.state.lock();
                            Self::pop_async_cohort_locked(
                                &mut st_recheck,
                                &shared.queued_len,
                                &first_db,
                                first_declared,
                                &mut total_bytes,
                                combine_limit,
                                &mut cohort,
                                MAX_COMBINED_COHORT_BATCHES - 1,
                            );
                            if 1 + cohort.len() >= MAX_COMBINED_COHORT_BATCHES {
                                break;
                            }
                        }
                        it = it.wrapping_add(1);
                        if it.trailing_zeros() >= 5 && spin_start.elapsed() >= spin_window {
                            break;
                        }
                        std::hint::spin_loop();
                    }
                    if shared.queued_len.load(Ordering::Acquire) != 0
                        && 1 + cohort.len() < MAX_COMBINED_COHORT_BATCHES
                        && total_bytes < combine_limit
                    {
                        let mut st_recheck = shared.state.lock();
                        Self::pop_async_cohort_locked(
                            &mut st_recheck,
                            &shared.queued_len,
                            &first_db,
                            first_declared,
                            &mut total_bytes,
                            combine_limit,
                            &mut cohort,
                            MAX_COMBINED_COHORT_BATCHES - 1,
                        );
                    }
                } else {
                    drop(st);
                }
            } else if 1 + cohort.len() < 8
                && st.queue.is_empty()
                && gate.in_flight.load(Ordering::Relaxed) > (1 + cohort.len()) as u64
            {
                drop(st);
                for _ in 0..64 {
                    if shared.queued_len.load(Ordering::Acquire) != 0 {
                        break;
                    }
                    std::hint::spin_loop();
                }
                if shared.queued_len.load(Ordering::Acquire) != 0 {
                    let mut st_recheck = shared.state.lock();
                    Self::pop_async_cohort_locked(
                        &mut st_recheck,
                        &shared.queued_len,
                        &first_db,
                        first_declared,
                        &mut total_bytes,
                        combine_limit,
                        &mut cohort,
                        MAX_COMBINED_COHORT_BATCHES - 1,
                    );
                }
            } else {
                drop(st);
            }

            let mut payloads = Vec::with_capacity(1 + cohort.len());
            let mut followers = Vec::with_capacity(1 + cohort.len());
            let mut in_flights = Vec::with_capacity(1 + cohort.len());
            for mut ticket in std::iter::once(first).chain(cohort) {
                followers.push(Arc::clone(&ticket.slot));
                ticket.payload.follower_slot = Some(Arc::clone(&ticket.slot));
                payloads.push(ticket.payload);
                in_flights.push(ticket.in_flight);
            }

            let _declared = (first_declared && gate.serializable.get().is_some())
                .then(super::serializable::audit::DeclaredWriteGuard::enter);
            let mut checkpoints = PendingCheckpoints::default();
            let _ = gate.apply_cohort_payloads_with_inflights(
                first_db.as_ref(),
                payloads,
                followers,
                in_flights,
                None,
                &mut checkpoints,
            );
            checkpoints.tick_all_with_handle(rt_handle.as_ref());
        }
    }

    fn enqueue_async_combiner_ticket(
        self: &Arc<Self>,
        stripe_idx: usize,
        db: &Arc<DB>,
        payload: CombinePayload,
        in_flight: InFlightArc,
        write_declared: bool,
    ) -> AsyncEnqueueOutcome {
        let stripe_slot = stripe_idx & (ASYNC_COMBINER_STRIPES - 1);
        let stripe = self.async_combiner_stripe(stripe_slot);
        let mut st = stripe.state.lock();
        if st.shutdown {
            drop(st);
            return AsyncEnqueueOutcome::Shutdown(Box::new((payload, in_flight)));
        }
        if st.rt_handle.is_none() {
            st.rt_handle = tokio::runtime::Handle::try_current().ok();
        }
        if !self.ensure_async_combiner_worker_locked(stripe_slot, &mut st) {
            drop(st);
            return AsyncEnqueueOutcome::SpawnFailed(Box::new((payload, in_flight)));
        }
        let wait_slot = CombineWaitSlot::new();
        st.queue.push_back(AsyncCombineTicket {
            db: Arc::clone(db),
            payload,
            slot: Arc::clone(&wait_slot),
            in_flight,
            write_declared,
        });
        stripe.queued_len.fetch_add(1, Ordering::Release);
        if !st.inline_busy && !st.worker_running {
            st.worker_running = true;
            stripe.cv.notify_one();
        }
        AsyncEnqueueOutcome::Enqueued(PendingCombineFollower::from_async_worker(wait_slot))
    }

    fn materialize_deferred_payload_into_batch(
        batch: &mut WriteBatch,
        deferred_inserts: Option<&DeferredPlainInserts>,
        staged_snapshot: Option<&(
            Arc<super::time_travel::SnapshotManager>,
            super::time_travel::SnapshotMetadata,
        )>,
        defer_snapshot_write: bool,
        version_key_buf: &mut Vec<u8>,
        version_index_key_buf: &mut Vec<u8>,
    ) -> Result<()> {
        if let Some(di) = deferred_inserts {
            let mut commit_ts_itoa = itoa::Buffer::new();
            let commit_ts_slice: &[u8] = if di.versioning_enabled {
                commit_ts_itoa.format(di.commit_ts).as_bytes()
            } else {
                b""
            };
            let mut reverse_ts_padded = [b'0'; 20];
            let reverse_ts_slice: &[u8] = if di.versioning_enabled {
                let mut rev_itoa = itoa::Buffer::new();
                let digits = rev_itoa.format(u64::MAX - di.commit_ts).as_bytes();
                let start = 20usize.saturating_sub(digits.len());
                if let Some(dst) = reverse_ts_padded.get_mut(start..20) {
                    dst.copy_from_slice(digits);
                }
                &reverse_ts_padded
            } else {
                b""
            };
            let commit_ts_bytes = di.commit_ts.to_be_bytes();
            let snap_ref = staged_snapshot.map(|(mgr, _)| mgr.as_ref());
            for (k, v) in &di.rows {
                super::transaction::Transaction::put_plain_inline_insert_to_batch(
                    batch,
                    snap_ref,
                    k,
                    v,
                    di.versioning_enabled,
                    di.elide,
                    commit_ts_slice,
                    reverse_ts_slice,
                    &commit_ts_bytes,
                    version_key_buf,
                    version_index_key_buf,
                );
            }
        }
        if defer_snapshot_write {
            if let Some((mgr, meta)) = staged_snapshot {
                mgr.write_staged_snapshot_to_batch(batch, meta)?;
            }
        }
        Ok(())
    }

    fn apply_single_payload_fallback(
        &self,
        db: &DB,
        mut payload: CombinePayload,
        attempt: Option<&WriteAttempt>,
        checkpoints: &mut PendingCheckpoints,
    ) -> Result<()> {
        if payload.escrow.is_none() {
            let deferred_wal = payload.deferred_wal.take();
            let moved_wal = payload.staged_wal.take();
            let res = self.apply_single_with_counters(
                db,
                &mut payload.batch,
                &payload.counters,
                deferred_wal,
                payload.deferred_inserts.as_ref(),
                payload.staged_snapshot.as_ref(),
                payload.defer_snapshot_write,
                payload.deferred_watermarks.as_ref(),
                payload.expected_shard_gen,
                attempt,
                checkpoints,
            );
            checkpoints.record_opt(StagedWalGuard(moved_wal).resolve_no_checkpoint(res.is_ok()));
            if res.is_ok() {
                if let Some((mgr, meta)) = payload.staged_snapshot.take() {
                    Self::publish_single_snapshot(&mgr, meta, checkpoints);
                }
            }
            res
        } else {
            self.apply_cohort_payloads(db, vec![payload], Vec::new(), attempt, checkpoints)
        }
    }

    #[inline]
    fn current_counter_high_water(&self, table: &str) -> Option<u64> {
        self.counter_values
            .get()
            .and_then(|values| values.get(table).map(|v| v.load(Ordering::Relaxed)))
    }

    #[inline]
    fn combiner_stripe_index(
        &self,
        escrow: Option<&super::transaction::CohortEscrowTicket>,
        counters: &[(String, u64)],
        sync_commit: bool,
    ) -> usize {
        if sync_commit {
            return 13;
        }
        let active_sessions = self
            .session_txn_count_ref
            .get()
            .map_or(0, |c| c.load(Ordering::Relaxed));
        let max_hot_stripes: usize = if active_sessions > 48 {
            8
        } else if active_sessions >= 8 {
            4
        } else {
            2
        };
        if !counters.is_empty() {
            if let Some(esc) = escrow {
                if let Some(anchor) = esc.items.iter().min_by_key(|it| {
                    (
                        self.current_counter_high_water(&it.table_name).unwrap_or(u64::MAX),
                        it.row_id,
                    )
                }) {
                    let min_card = self.current_counter_high_water(&anchor.table_name).unwrap_or(u64::MAX);
                    if min_card <= 12 {
                        let fan = usize::try_from(min_card).unwrap_or(usize::MAX).min(max_hot_stripes);
                        return if fan <= 1 {
                            0
                        } else {
                            (anchor.row_id.wrapping_sub(1) as usize) % fan
                        };
                    }
                }
            }
            if let Some((table, _staged)) = counters.first() {
                let h = Self::counter_table_hash(table);
                return ((h ^ (h >> 32)) as usize) & (max_hot_stripes - 1);
            }
        }
        if let Some(esc) = escrow {
            if let Some(anchor) = esc.items.iter().min_by_key(|it| {
                (
                    self.current_counter_high_water(&it.table_name).unwrap_or(u64::MAX),
                    it.row_id,
                )
            }) {
                let min_card = self.current_counter_high_water(&anchor.table_name).unwrap_or(u64::MAX);
                if min_card <= 1 {
                    return 0;
                }
                if min_card <= 12 {
                    let fan = usize::try_from(min_card).unwrap_or(usize::MAX).min(max_hot_stripes);
                    return (anchor.row_id.wrapping_sub(1) as usize) % fan.max(1);
                }
                if min_card <= 64 {
                    return (anchor.row_id.wrapping_sub(1) as usize) % max_hot_stripes.max(1);
                }
                let base = Self::counter_table_hash(&anchor.table_name);
                let mixed = ((base ^ (base >> 32)) as usize).wrapping_add(anchor.row_id as usize);
                return mixed & (max_hot_stripes - 1);
            }
        }
        0
    }

    #[inline]
    fn combiner_stripe(&self, stripe_idx: usize) -> Result<&UnsyncedBatchCombiner> {
        self.combiners
            .get(stripe_idx & (COMBINER_STRIPES - 1))
            .ok_or_else(|| Error::internal("invalid combiner stripe index"))
    }

    /// Enqueue or apply an already-validated pure CF0 single-statement DML batch
    /// (`data:` / `v:` / `snapshot:` only) on the inline uncontended fast path (`c=1`)
    /// or the dedicated background OS combiner thread (`c>=2`), keeping Tokio workers non-blocking.
    #[allow(clippy::too_many_arguments)]
    #[track_caller]
    pub(crate) fn try_enqueue_or_apply_trusted_cf0_combiner(
        self: &Arc<Self>,
        db: &Arc<DB>,
        mut batch: WriteBatch,
        _stripe_hint: usize,
        staged_snapshot: Option<(
            Arc<super::time_travel::SnapshotManager>,
            super::time_travel::SnapshotMetadata,
        )>,
        manual_index_update: Option<ManualIndexScalarUpdate>,
        attempt: Option<&WriteAttempt>,
    ) -> Result<Option<PendingCombineFollower>> {
        struct InlineAsyncCombinerGuard<'a>(&'a Arc<WriteGate>, usize);
        impl Drop for InlineAsyncCombinerGuard<'_> {
            fn drop(&mut self) {
                let stripe = self.0.async_combiner_stripe(self.1);
                let mut st = stripe.state.lock();
                st.inline_busy = false;
                if !st.queue.is_empty() && !st.shutdown && self.0.ensure_async_combiner_worker_locked(self.1, &mut st) {
                    st.worker_running = true;
                    stripe.cv.notify_one();
                }
            }
        }

        #[cfg(any(test, feature = "internal-tests"))]
        let fault_armed = FAIL_NEXT_NATIVE_WRITE_BEFORE_APPLY.with(|f| f.get())
            || FAIL_NEXT_NATIVE_WRITE_AFTER_APPLY.with(|f| f.get())
            || STALL_NEXT_WORKER_WRITE.with(|f| f.get());
        #[cfg(not(any(test, feature = "internal-tests")))]
        let fault_armed = false;

        let shard_ok = self.can_combiner_serve_sharded();
        let expected_shard_gen = self.current_shard_generation();
        let gate_clean = self.counter_values.get().is_some()
            && !fault_armed
            && !self.has_unavailable_tables.load(Ordering::Acquire)
            && !self.freeze_active.load(Ordering::SeqCst)
            && shard_ok
            && !super::table_locks::detector_active(&self.row_lock_detector);
        if !gate_clean {
            if let Some((ref mgr, ref meta)) = staged_snapshot {
                mgr.write_staged_snapshot_to_batch(&mut batch, meta)?;
            }
            let _worker = crate::runtime_offload::WorkerWrite::enter();
            let _declared = self
                .serializable
                .get()
                .map(|_| super::serializable::audit::DeclaredWriteGuard::enter());
            self.write_single_with_counters_and_escrow_fallback(
                db.as_ref(),
                batch,
                Vec::new(),
                None,
                None,
                None,
                staged_snapshot,
                attempt,
            )?;
            if let Some(ref upd) = manual_index_update {
                upd.apply_single();
            }
            return Ok(None);
        }
        if batch.is_empty() && !self.is_open() {
            if let Some((mgr, meta)) = staged_snapshot {
                mgr.publish_staged_snapshot(meta);
            }
            return Ok(None);
        }
        let in_flight = self.admit()?;
        super::ddl_batch::check_gate_write(self, std::panic::Location::caller());
        if !batch.is_empty() {
            super::layout_epochs::at_durable_effect()?;
        }

        if self.direct_redo.get().is_none() {
            if let Some((ref mgr, ref meta)) = staged_snapshot {
                mgr.write_staged_snapshot_to_batch(&mut batch, meta)?;
            }
            let _worker = crate::runtime_offload::WorkerWrite::enter();
            let _declared = self
                .serializable
                .get()
                .map(|_| super::serializable::audit::DeclaredWriteGuard::enter());
            let mut checkpoints = PendingCheckpoints::default();
            let res = self
                .verify_and_guard_sharded_combiner(std::iter::once(expected_shard_gen), &batch)
                .and_then(|_shard_guard| self.apply(db.as_ref(), batch, None, DeltaFloors::default(), attempt));
            if res.is_ok() {
                if let Some((mgr, meta)) = staged_snapshot {
                    Self::publish_single_snapshot(&mgr, meta, &mut checkpoints);
                }
                if let Some(ref upd) = manual_index_update {
                    upd.apply_single();
                }
            }
            drop(in_flight);
            checkpoints.tick_all();
            return res.map(|()| None);
        }

        let stripe_idx = 12;
        let stripe = self.async_combiner_stripe(stripe_idx);
        let allow_inline = self.fast_autocommit_in_flight.load(Ordering::Relaxed) <= 1
            && self
                .session_txn_count_ref
                .get()
                .is_none_or(|c| c.load(Ordering::Relaxed) == 0);
        let claimed_inline = if allow_inline
            && self.in_flight.load(Ordering::Relaxed) <= 1
            && stripe.queued_len.load(Ordering::Relaxed) == 0
        {
            let mut st = stripe.state.lock();
            if !st.inline_busy && !st.worker_running && st.queue.is_empty() {
                st.inline_busy = true;
                true
            } else {
                false
            }
        } else {
            false
        };
        if claimed_inline {
            let inline_guard = InlineAsyncCombinerGuard(self, stripe_idx);
            if let Some((ref mgr, ref meta)) = staged_snapshot {
                mgr.write_staged_snapshot_to_batch(&mut batch, meta)?;
            }
            let _worker = crate::runtime_offload::WorkerWrite::enter();
            let _declared = self
                .serializable
                .get()
                .map(|_| super::serializable::audit::DeclaredWriteGuard::enter());
            let mut checkpoints = PendingCheckpoints::default();
            let res = self
                .verify_and_guard_sharded_combiner(std::iter::once(expected_shard_gen), &batch)
                .and_then(|_shard_guard| self.apply(db.as_ref(), batch, None, DeltaFloors::default(), attempt));
            if res.is_ok() {
                if let Some((mgr, meta)) = staged_snapshot {
                    Self::publish_single_snapshot(&mgr, meta, &mut checkpoints);
                }
                if let Some(ref upd) = manual_index_update {
                    upd.apply_single();
                }
            }
            drop(inline_guard);
            drop(in_flight);
            checkpoints.tick_all();
            return res.map(|()| None);
        }

        let defer_snapshot_write = staged_snapshot.is_some();
        let payload = CombinePayload {
            batch: Some(batch),
            counters: Vec::new(),
            wal_last_lsn: None,
            staged_wal: None,
            deferred_wal: None,
            deferred_inserts: None,
            escrow: None,
            staged_snapshot,
            defer_snapshot_write,
            deferred_watermarks: None,
            manual_index_update,
            expected_shard_gen,
            follower_slot: None,
        };
        match self.enqueue_async_combiner_ticket(stripe_idx, db, payload, in_flight.into_arc(self), true) {
            AsyncEnqueueOutcome::Enqueued(follower) => Ok(Some(follower)),
            AsyncEnqueueOutcome::Shutdown(boxed) => {
                drop(boxed);
                Err(Error::storage("write combiner is shutting down"))
            }
            AsyncEnqueueOutcome::SpawnFailed(boxed) => {
                let (mut fallback_payload, fallback_in_flight) = *boxed;
                let _worker = crate::runtime_offload::WorkerWrite::enter();
                let _declared = self
                    .serializable
                    .get()
                    .map(|_| super::serializable::audit::DeclaredWriteGuard::enter());
                let mut checkpoints = PendingCheckpoints::default();
                let mut fallback_batch = fallback_payload.batch.take().unwrap_or_default();
                if fallback_payload.defer_snapshot_write {
                    if let Some((ref mgr, ref meta)) = fallback_payload.staged_snapshot {
                        mgr.write_staged_snapshot_to_batch(&mut fallback_batch, meta)?;
                    }
                }
                let res = self
                    .verify_and_guard_sharded_combiner(
                        std::iter::once(fallback_payload.expected_shard_gen),
                        &fallback_batch,
                    )
                    .and_then(|_shard_guard| {
                        self.apply(db.as_ref(), fallback_batch, None, DeltaFloors::default(), attempt)
                    });
                if res.is_ok() {
                    if let Some((mgr, meta)) = fallback_payload.staged_snapshot {
                        Self::publish_single_snapshot(&mgr, meta, &mut checkpoints);
                    }
                    if let Some(ref upd) = fallback_payload.manual_index_update {
                        upd.apply_single();
                    }
                }
                drop(fallback_in_flight);
                checkpoints.tick_all();
                res.map(|()| None)
            }
        }
    }

    fn pop_cohort_locked(
        inner: &mut CombinerInner,
        initial_bytes: usize,
        combine_limit: usize,
        max_take: usize,
    ) -> Vec<CombineTicket> {
        let mut cohort = Vec::new();
        if inner.queue.is_empty() || max_take == 0 {
            return cohort;
        }
        let mut total_bytes = initial_bytes;
        while cohort.len() < max_take {
            let Some(next) = inner.queue.pop_front() else {
                break;
            };
            let ticket_bytes = next.payload.estimated_batch_bytes();
            if !(initial_bytes == 0 && cohort.is_empty()) && total_bytes.saturating_add(ticket_bytes) > combine_limit {
                inner.queue.push_front(next);
                break;
            }
            total_bytes = total_bytes.saturating_add(ticket_bytes);
            cohort.push(next);
        }
        cohort
    }

    #[inline]
    fn raise_watermark_fast(watermarks: &dashmap::DashMap<String, AtomicU64>, table: &str, ts: u64) {
        if let Some(occupied) = watermarks.get(table) {
            if occupied.value().load(Ordering::Relaxed) < ts {
                occupied.value().fetch_max(ts, Ordering::AcqRel);
            }
        } else {
            watermarks
                .entry(table.to_string())
                .or_insert_with(|| AtomicU64::new(0))
                .fetch_max(ts, Ordering::AcqRel);
        }
    }

    fn raise_deferred_watermarks_for_payload<'a>(
        deferred: Option<&'a DeferredWatermarkTarget>,
        escrow: Option<&'a super::transaction::CohortEscrowTicket>,
        deferred_inserts: Option<&'a DeferredPlainInserts>,
        counters: &'a [(String, u64)],
    ) {
        let Some((wm, ts)) = deferred else {
            return;
        };
        fn push_unique_table<'a>(tables: &mut Vec<&'a str>, tbl: &'a str) {
            if !tables.contains(&tbl) {
                tables.push(tbl);
            }
        }
        let mut tables: Vec<&'a str> = Vec::with_capacity(6);
        if let Some(esc) = escrow {
            for it in &esc.items {
                push_unique_table(&mut tables, it.table_name.as_str());
            }
        }
        if let Some(di) = deferred_inserts {
            for (k, _) in &di.rows {
                if let Some(tbl) = parse_data_key_table_str(k) {
                    push_unique_table(&mut tables, tbl);
                }
            }
        }
        for (tbl, _) in counters {
            push_unique_table(&mut tables, tbl.as_str());
        }
        for tbl in tables {
            Self::raise_watermark_fast(wm, tbl, *ts);
        }
    }

    fn raise_payload_deferred_watermarks(payloads: &[CombinePayload]) {
        if !payloads.iter().any(|p| p.deferred_watermarks.is_some()) {
            return;
        }
        fn push_watermark_target<'a>(
            seen: &mut Vec<(usize, &'a Arc<dashmap::DashMap<String, AtomicU64>>, &'a str, u64)>,
            wm: &'a Arc<dashmap::DashMap<String, AtomicU64>>,
            table: &'a str,
            ts: u64,
        ) {
            let wm_ptr = Arc::as_ptr(wm) as usize;
            if let Some(slot) = seen.iter_mut().find(|(ptr, _, t, _)| *ptr == wm_ptr && *t == table) {
                if ts > slot.3 {
                    slot.3 = ts;
                }
            } else {
                seen.push((wm_ptr, wm, table, ts));
            }
        }
        let mut seen: Vec<(usize, &Arc<dashmap::DashMap<String, AtomicU64>>, &str, u64)> = Vec::with_capacity(8);
        for p in payloads {
            let Some((ref wm, ts)) = p.deferred_watermarks else {
                continue;
            };
            if let Some(ref esc) = p.escrow {
                for it in &esc.items {
                    push_watermark_target(&mut seen, wm, it.table_name.as_str(), ts);
                }
            }
            if let Some(ref di) = p.deferred_inserts {
                for (k, _) in &di.rows {
                    if let Some(tbl) = parse_data_key_table_str(k) {
                        push_watermark_target(&mut seen, wm, tbl, ts);
                    }
                }
            }
            for (tbl, _) in &p.counters {
                push_watermark_target(&mut seen, wm, tbl.as_str(), ts);
            }
        }
        for (_, wm, tbl, max_ts) in seen {
            Self::raise_watermark_fast(wm, tbl, max_ts);
        }
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn settle_escrow_row_smfi(
        engine: &super::engine::StorageEngine,
        table_name: &str,
        row_id: u64,
        col_idx: usize,
        is_int4: bool,
        patched_old_val: Option<i64>,
        new_val: i64,
        pre_tuple: Option<&crate::Tuple>,
        post_tuple: Option<&crate::Tuple>,
    ) -> bool {
        engine.row_cache().invalidate(table_name, row_id);
        if !engine.implicit_smfi().has_table(table_name) {
            return false;
        }
        let smfi_ok = if let Some(old_v) = patched_old_val {
            engine
                .implicit_smfi()
                .on_fast_scalar_int_mutation(engine, table_name, row_id, col_idx, is_int4, old_v, new_val)
        } else {
            engine
                .implicit_smfi()
                .on_fast_scalar_int_upsert_no_old(engine, table_name, row_id, col_idx, is_int4, new_val)
                || pre_tuple.is_some_and(|pre| {
                    post_tuple.is_some_and(|post| {
                        engine.implicit_smfi().on_fast_row_mutation(
                            engine,
                            table_name,
                            row_id,
                            Some(pre),
                            Some(post),
                            false,
                        )
                    })
                })
        };
        if !smfi_ok {
            engine.implicit_smfi().invalidate_table(table_name);
        }
        smfi_ok
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_single_escrow_inline(
        &self,
        db: &DB,
        wal_last_lsn: Option<u64>,
        staged_wal: Option<StagedWalRef>,
        mut esc: super::transaction::CohortEscrowTicket,
        mut staged_snapshot: Option<(
            Arc<super::time_travel::SnapshotManager>,
            super::time_travel::SnapshotMetadata,
        )>,
        defer_snapshot_write: bool,
        deferred_watermarks: Option<DeferredWatermarkTarget>,
        expected_shard_gen: Option<u64>,
        attempt: Option<&WriteAttempt>,
        checkpoints: &mut PendingCheckpoints,
    ) -> Result<()> {
        let staged_guard = StagedWalGuard(staged_wal);
        let Some(first_item) = esc.items.first() else {
            staged_guard.resolve(true);
            if let Some((mgr, meta)) = staged_snapshot {
                Self::publish_single_snapshot(&mgr, meta, checkpoints);
            }
            esc.mark_settled();
            return Ok(());
        };
        let table_name = first_item.table_name.as_str();
        let row_id = first_item.row_id;
        let col_idx = first_item.col_idx;
        let is_int4 = first_item.is_int4;
        let net_delta = first_item.net_delta;
        let pos_added = first_item.pos_added;
        let neg_added = first_item.neg_added;
        let schema_gen = first_item.schema_gen;
        let schema = Arc::clone(&first_item.schema);
        let affected_manual_indexes = Arc::clone(&first_item.affected_manual_indexes);

        let row_key = super::row_locks::RowKey::new(table_name, row_id);
        let _in_flight = esc.locks.begin_table_mutation_owned(table_name);
        let expected_epoch = esc.locks.non_escrow_table_epoch(table_name);
        let bounds = esc.table_locks.row_lock_bounds();
        let cached = match esc.locks.acquire_escrow_commit(
            esc.txn_id,
            row_key,
            table_name,
            row_id,
            expected_epoch,
            schema_gen,
            bounds,
        ) {
            Ok(c) => c,
            Err(e) => {
                checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                return Err(e);
            }
        };

        let finish_err = |esc: &mut super::transaction::CohortEscrowTicket| {
            esc.locks
                .finish_escrow_commit(esc.txn_id, row_key, pos_added, neg_added, None);
            esc.mark_settled();
        };

        let mut combined = WriteBatch::default();
        if defer_snapshot_write {
            if let Some((ref mgr, ref meta)) = staged_snapshot {
                if let Err(e) = mgr.write_staged_snapshot_to_batch(&mut combined, meta) {
                    checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                    finish_err(&mut esc);
                    return Err(e);
                }
            }
        }

        let smfi_tracked = esc.engine.implicit_smfi().has_table(table_name);
        let cur_hot_epoch = esc.snapshot_manager.hot_version_epoch();
        let was_hot_version_ready = cached
            .as_ref()
            .is_some_and(|c| c.hot_version_ready_epoch == Some(cur_hot_epoch));
        let mut cold_tuple_fallback: Option<(crate::Tuple, Vec<u8>)> = None;
        let in_place_seed: Option<(i64, usize, Option<Arc<crate::Tuple>>, Option<Vec<u8>>)> = if let Some(ref hit) =
            cached
        {
            hit.raw_val_offset.and_then(|val_off| {
                (hit.col_idx == col_idx && hit.is_int4 == is_int4).then_some((hit.committed_val, val_off, None, None))
            })
        } else {
            let loaded = match esc
                .engine
                .load_row_for_escrow_scalar(table_name, row_id, &schema, None, col_idx, is_int4)
            {
                Ok(Some(v)) => v,
                Ok(None) => {
                    checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                    finish_err(&mut esc);
                    return Ok(());
                }
                Err(e) => {
                    checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                    finish_err(&mut esc);
                    return Err(e);
                }
            };
            let (maybe_tup, raw_vec, maybe_val, maybe_off) = loaded;
            match (maybe_val, maybe_off) {
                (Some(old_val), Some(val_off)) => Some((old_val, val_off, maybe_tup.map(Arc::new), Some(raw_vec))),
                _ => {
                    if let Some(tup) = maybe_tup {
                        cold_tuple_fallback = Some((tup, raw_vec));
                    } else if !raw_vec.is_empty() {
                        match super::row_format_v2::decode_row_auto(&raw_vec) {
                            Ok(tup) => cold_tuple_fallback = Some((tup, raw_vec)),
                            Err(e) => {
                                checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                                finish_err(&mut esc);
                                return Err(e);
                            }
                        }
                    }
                    None
                }
            }
        };

        let mut warm_stack_buf = [0u8; 256];
        let mut warm_heap_buf: Vec<u8> = Vec::new();
        let mut warm_raw_len: usize = 0;
        let data_key = super::engine::StackDataKey::build(table_name, row_id);
        let (patched_old_val, pre_tuple_for_smfi, post_tuple_for_smfi, new_val, final_raw, final_off, was_warm_cache) =
            if let Some((old_val, val_off, tup_opt, cold_raw_opt)) = in_place_seed {
                let was_warm_cache = cold_raw_opt.is_none() && cached.is_some();
                let pre_raw_slice: &[u8] = match (cold_raw_opt.as_ref(), cached.as_ref()) {
                    (Some(raw), _) => raw.as_slice(),
                    (None, Some(hit)) => hit.raw_bytes.as_slice(),
                    (None, None) => &[],
                };
                if esc.versioning_enabled && !was_hot_version_ready {
                    if let Err(e) = esc.snapshot_manager.stage_row_pre_history_with_image(
                        &mut combined,
                        table_name,
                        row_id,
                        esc.commit_ts,
                        Some(pre_raw_slice),
                    ) {
                        checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                        finish_err(&mut esc);
                        return Err(e);
                    }
                }
                let cur_val = match super::row_locks::apply_escrow_delta_checked(old_val, is_int4, net_delta) {
                    Ok(v) => v,
                    Err(e) => {
                        checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                        finish_err(&mut esc);
                        return Err(e);
                    }
                };
                let patched_slice: &[u8] = if pre_raw_slice.len() <= warm_stack_buf.len() {
                    let len = pre_raw_slice.len();
                    if let Some(dst) = warm_stack_buf.get_mut(..len) {
                        dst.copy_from_slice(pre_raw_slice);
                        if is_int4 {
                            let bytes = (cur_val as i32).to_le_bytes();
                            if let Some(slot) = dst.get_mut(val_off..val_off + 4) {
                                slot.copy_from_slice(&bytes);
                            }
                        } else {
                            let bytes = cur_val.to_le_bytes();
                            if let Some(slot) = dst.get_mut(val_off..val_off + 8) {
                                slot.copy_from_slice(&bytes);
                            }
                        }
                        dst
                    } else {
                        pre_raw_slice
                    }
                } else {
                    warm_heap_buf.extend_from_slice(pre_raw_slice);
                    if is_int4 {
                        let bytes = (cur_val as i32).to_le_bytes();
                        if let Some(slot) = warm_heap_buf.get_mut(val_off..val_off + 4) {
                            slot.copy_from_slice(&bytes);
                        }
                    } else {
                        let bytes = cur_val.to_le_bytes();
                        if let Some(slot) = warm_heap_buf.get_mut(val_off..val_off + 8) {
                            slot.copy_from_slice(&bytes);
                        }
                    }
                    warm_heap_buf.as_slice()
                };
                combined.put(data_key.as_slice(), patched_slice);
                if esc.versioning_enabled {
                    esc.snapshot_manager.stage_explicit_row_version_batch_only(
                        &mut combined,
                        table_name,
                        row_id,
                        esc.commit_ts,
                        patched_slice,
                    );
                }
                let final_raw = if was_warm_cache {
                    warm_raw_len = patched_slice.len();
                    None
                } else {
                    Some(if warm_heap_buf.is_empty() {
                        Arc::new(patched_slice.to_vec())
                    } else {
                        Arc::new(std::mem::take(&mut warm_heap_buf))
                    })
                };
                drop(cached);
                (
                    Some(old_val),
                    None,
                    if was_warm_cache { None } else { tup_opt },
                    cur_val,
                    final_raw,
                    Some(val_off),
                    was_warm_cache,
                )
            } else {
                let loaded = if let Some(pair) = cold_tuple_fallback {
                    Some(pair)
                } else if let Some(hit) = cached {
                    let mut tuple = match hit.tuple {
                        Some(t) => (*t).clone(),
                        None => match super::row_format_v2::decode_row_auto(&hit.raw_bytes) {
                            Ok(t) => t,
                            Err(e) => {
                                checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                                finish_err(&mut esc);
                                return Err(e);
                            }
                        },
                    };
                    if let Some(slot) = tuple.values.get_mut(hit.col_idx) {
                        *slot = if hit.is_int4 {
                            crate::Value::Int4(hit.committed_val as i32)
                        } else {
                            crate::Value::Int8(hit.committed_val)
                        };
                    }
                    Some((tuple, (*hit.raw_bytes).clone()))
                } else {
                    match esc.engine.get_row_by_id_for_write_with_raw(table_name, row_id, &schema) {
                        Ok(opt) => opt,
                        Err(e) => {
                            checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                            finish_err(&mut esc);
                            return Err(e);
                        }
                    }
                };
                let Some((mut tuple, raw_pre)) = loaded else {
                    checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                    finish_err(&mut esc);
                    return Ok(());
                };
                let old_scalar_val = match tuple.values.get(col_idx) {
                    Some(crate::Value::Int4(v)) if is_int4 => Some(i64::from(*v)),
                    Some(crate::Value::Int8(v)) if !is_int4 => Some(*v),
                    _ => None,
                };
                let pre_tup = (smfi_tracked && old_scalar_val.is_none()).then(|| tuple.clone());
                if esc.versioning_enabled && !was_hot_version_ready {
                    if let Err(e) = esc.snapshot_manager.stage_row_pre_history_with_image(
                        &mut combined,
                        table_name,
                        row_id,
                        esc.commit_ts,
                        Some(raw_pre.as_slice()),
                    ) {
                        checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                        finish_err(&mut esc);
                        return Err(e);
                    }
                }
                let final_val = match super::transaction::Transaction::apply_delta_to_tuple(
                    &mut tuple, col_idx, is_int4, net_delta,
                ) {
                    Ok(v) => v,
                    Err(e) => {
                        checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                        finish_err(&mut esc);
                        return Err(e);
                    }
                };
                tuple.row_id = None;
                tuple.branch_id = None;
                let final_raw_vec = match bincode::serialize(&tuple) {
                    Ok(v) => v,
                    Err(e) => {
                        checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                        finish_err(&mut esc);
                        return Err(Error::storage(format!("Failed to serialize tuple: {e}")));
                    }
                };
                let new_off =
                    super::row_locks::compute_bincode_numeric_offset(&final_raw_vec, &tuple, col_idx, is_int4);
                combined.put(data_key.as_slice(), &final_raw_vec);
                if esc.versioning_enabled {
                    esc.snapshot_manager.stage_explicit_row_version_batch_only(
                        &mut combined,
                        table_name,
                        row_id,
                        esc.commit_ts,
                        &final_raw_vec,
                    );
                }
                (
                    old_scalar_val,
                    pre_tup,
                    Some(Arc::new(tuple)),
                    final_val,
                    Some(Arc::new(final_raw_vec)),
                    new_off,
                    false,
                )
            };

        if let Some(lsn) = wal_last_lsn {
            combined.put(b"wal:last_lsn", lsn.to_le_bytes());
        }
        let mut extra_wal: Option<StagedWalRef> = None;
        if esc.derive_dml_wal {
            if let Some(ref wal_arc) = esc.wal {
                let wal_tuple_slice: &[u8] = match final_raw.as_deref() {
                    Some(v) => v.as_slice(),
                    None if warm_raw_len > 0 => {
                        if warm_heap_buf.is_empty() {
                            warm_stack_buf.get(..warm_raw_len).unwrap_or(&[])
                        } else {
                            warm_heap_buf.as_slice()
                        }
                    }
                    None => &[],
                };
                let staged_res = wal_arc.read().stage_streaming(
                    1,
                    |push| {
                        push(super::wal::WalOperationRef::Update {
                            table: table_name,
                            key: data_key.as_slice(),
                            tuple: wal_tuple_slice,
                        })
                    },
                    &mut combined,
                );
                match staged_res {
                    Ok(Some(staged)) => {
                        if let (Some(hi), Some(prev_hi)) = (staged.highest_lsn(), wal_last_lsn) {
                            if prev_hi > hi {
                                combined.put(b"wal:last_lsn", prev_hi.to_le_bytes());
                            }
                        }
                        extra_wal = Some((Arc::clone(wal_arc), staged));
                    }
                    Ok(None) => {}
                    Err(e) => {
                        checkpoints.record_opt(staged_guard.resolve_no_checkpoint(false));
                        finish_err(&mut esc);
                        return Err(e);
                    }
                }
            }
        }

        if let Some((ref wm, wm_ts)) = deferred_watermarks {
            Self::raise_watermark_fast(wm, table_name, wm_ts);
        }

        let applied = match self.verify_and_guard_sharded_combiner(std::iter::once(expected_shard_gen), &combined) {
            Ok(_shard_guard) => self.apply(db, combined, None, DeltaFloors::default(), attempt),
            Err(e) => Err(e),
        };
        let ok = applied.is_ok();
        checkpoints.record_opt(staged_guard.resolve_no_checkpoint(ok));
        if let Some((wal_arc, staged)) = extra_wal {
            wal_arc.read().resolve_staged_batch_no_checkpoint(&[staged], ok);
            if ok {
                checkpoints.record_owned(wal_arc);
            }
        }

        if ok {
            if esc.versioning_enabled {
                if !was_hot_version_ready {
                    esc.engine
                        .snapshot_manager()
                        .note_hot_materialized_version(table_name, row_id);
                }
            } else {
                esc.engine
                    .snapshot_manager()
                    .clear_hot_materialized_version(table_name, row_id);
            }
            if !affected_manual_indexes.is_empty() {
                if let Some(old_v) = patched_old_val {
                    if old_v != new_val {
                        let art = esc.engine.art_indexes();
                        let item = [(old_v, new_val, row_id)];
                        for idx_name in affected_manual_indexes.iter() {
                            if let Err(e) = art.update_manual_single_col_index_int_batch(idx_name, is_int4, &item) {
                                super::engine::StorageEngine::note_index_maintenance_failure(table_name, row_id, &e);
                            }
                        }
                    }
                }
            }
            let smfi_ok = Self::settle_escrow_row_smfi(
                &esc.engine,
                table_name,
                row_id,
                col_idx,
                is_int4,
                patched_old_val,
                new_val,
                pre_tuple_for_smfi.as_ref(),
                post_tuple_for_smfi.as_deref(),
            );
            if smfi_ok {
                esc.locks.note_rows_changed_escrow_smfi_tracked(table_name);
            } else {
                esc.locks.note_rows_changed_escrow_only(table_name);
            }
            let cache_raw = if was_warm_cache {
                drop(final_raw);
                None
            } else {
                final_raw
            };
            esc.locks.finish_escrow_commit(
                esc.txn_id,
                row_key,
                pos_added,
                neg_added,
                Some(super::row_locks::CachedEscrowUpdate {
                    non_escrow_epoch: expected_epoch,
                    schema_gen,
                    col_idx,
                    is_int4,
                    new_val,
                    hot_version_ready_epoch: esc.versioning_enabled.then_some(cur_hot_epoch),
                    tuple: post_tuple_for_smfi,
                    raw_bytes: cache_raw,
                    raw_val_offset: final_off,
                }),
            );
            esc.mark_settled();
            if let Some((mgr, meta)) = staged_snapshot.take() {
                Self::publish_single_snapshot(&mgr, meta, checkpoints);
            }
        } else {
            finish_err(&mut esc);
        }
        applied
    }

    #[allow(clippy::too_many_arguments)]
    #[track_caller]
    pub(crate) fn try_enqueue_or_apply_combiner(
        self: &Arc<Self>,
        db: &Arc<DB>,
        mut batch: Option<WriteBatch>,
        counters: Vec<(String, u64)>,
        wal_last_lsn: Option<u64>,
        staged_wal: Option<StagedWalRef>,
        deferred_wal: Option<DeferredDmlWal>,
        deferred_inserts: Option<DeferredPlainInserts>,
        escrow: Option<super::transaction::CohortEscrowTicket>,
        staged_snapshot: Option<(
            Arc<super::time_travel::SnapshotManager>,
            super::time_travel::SnapshotMetadata,
        )>,
        defer_snapshot_write: bool,
        deferred_watermarks: Option<DeferredWatermarkTarget>,
        trusted_cf0_dml: bool,
        expected_shard_gen: Option<u64>,
        sync_commit: bool,
        attempt: Option<&WriteAttempt>,
    ) -> Result<Option<PendingCombineFollower>> {
        let has_counter_values = self.counter_values.get().is_some();
        #[cfg(any(test, feature = "internal-tests"))]
        let fault_armed = FAIL_NEXT_NATIVE_WRITE_BEFORE_APPLY.with(|f| f.get())
            || FAIL_NEXT_NATIVE_WRITE_AFTER_APPLY.with(|f| f.get())
            || STALL_NEXT_WORKER_WRITE.with(|f| f.get());
        #[cfg(not(any(test, feature = "internal-tests")))]
        let fault_armed = false;

        let shard_ok = !trusted_cf0_dml || self.can_combiner_serve_sharded();
        let gate_clean = has_counter_values
            && !fault_armed
            && !self.has_unavailable_tables.load(Ordering::Acquire)
            && !self.freeze_active.load(Ordering::SeqCst)
            && !self.shard_dirty_active();
        let trusted_fast_cf0 =
            trusted_cf0_dml && gate_clean && shard_ok && !super::table_locks::detector_active(&self.row_lock_detector);

        if !trusted_fast_cf0 {
            Self::raise_deferred_watermarks_for_payload(
                deferred_watermarks.as_ref(),
                escrow.as_ref(),
                deferred_inserts.as_ref(),
                &counters,
            );
            let mut raw_batch = batch.unwrap_or_default();
            if deferred_inserts.is_some() || defer_snapshot_write {
                let mut v_buf = Vec::new();
                let mut vidx_buf = Vec::new();
                Self::materialize_deferred_payload_into_batch(
                    &mut raw_batch,
                    deferred_inserts.as_ref(),
                    staged_snapshot.as_ref(),
                    defer_snapshot_write,
                    &mut v_buf,
                    &mut vidx_buf,
                )?;
            }
            if let Some(dw) = deferred_wal {
                let mut sorted: Vec<(&str, u64)> = counters.iter().map(|(t, v)| (t.as_str(), *v)).collect();
                sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));
                sorted.dedup_by(|later, earlier| {
                    if later.0 == earlier.0 {
                        earlier.1 = earlier.1.max(later.1);
                        true
                    } else {
                        false
                    }
                });
                let locks: Vec<_> = sorted.iter().map(|(t, _)| self.counter_lock(t)).collect();
                let _guards: Vec<_> = locks.iter().map(|l| l.lock()).collect();
                let mut normalized = Vec::with_capacity(sorted.len());
                for (t, staged) in &sorted {
                    let cur = self.raise_counter_high_water(t, *staged).unwrap_or(*staged);
                    normalized.push((*t, cur));
                }
                drop(_guards);
                let deferred_rows: &[(Vec<u8>, Vec<u8>)] = if dw.inserts.is_empty() {
                    deferred_inserts.as_ref().map_or(&[][..], |d| d.rows.as_slice())
                } else {
                    dw.inserts.as_slice()
                };
                let insert_cnt = deferred_rows
                    .iter()
                    .filter(|(k, _)| parse_data_key_table_str(k).is_some())
                    .count();
                let write_cnt = dw
                    .write_ops
                    .iter()
                    .filter(|(k, _)| parse_data_key_table_str(k).is_some())
                    .count();
                let counter_cnt = if dw.emit_counters { normalized.len() } else { 0 };
                let op_count = insert_cnt + write_cnt + counter_cnt;
                let staged = if op_count > 0 {
                    dw.wal.read().stage_streaming(
                        op_count,
                        |push| {
                            for (k, v) in deferred_rows {
                                if let Some(table) = parse_data_key_table_str(k) {
                                    push(super::wal::WalOperationRef::Insert {
                                        table,
                                        key: k.as_slice(),
                                        tuple: v.as_slice(),
                                    })?;
                                }
                            }
                            for (k, maybe_v) in &dw.write_ops {
                                if let Some(table) = parse_data_key_table_str(k) {
                                    match maybe_v {
                                        Some(v) => push(super::wal::WalOperationRef::Update {
                                            table,
                                            key: k.as_slice(),
                                            tuple: v.as_slice(),
                                        })?,
                                        None => push(super::wal::WalOperationRef::Delete {
                                            table,
                                            key: k.as_slice(),
                                        })?,
                                    }
                                }
                            }
                            if dw.emit_counters {
                                for (t, val) in &normalized {
                                    push(super::wal::WalOperationRef::UpdateCounter {
                                        table_name: t,
                                        new_value: *val,
                                    })?;
                                }
                            }
                            Ok(())
                        },
                        &mut raw_batch,
                    )?
                } else {
                    None
                };
                let new_lsn = staged.as_ref().and_then(super::wal::StagedWal::highest_lsn);
                let moved_wal = match (staged_wal, staged) {
                    (Some((w, s)), None) => Some((w, s)),
                    (None, Some(s)) => Some((Arc::clone(&dw.wal), s)),
                    (Some((w1, s1)), Some(s2)) => {
                        w1.read().abandon_staged(s1);
                        Some((Arc::clone(&dw.wal), s2))
                    }
                    (None, None) => None,
                };
                self.write_with_counter_stages_and_escrow(
                    db.as_ref(),
                    raw_batch,
                    counters,
                    new_lsn.or(wal_last_lsn),
                    moved_wal,
                    escrow,
                    staged_snapshot,
                    trusted_cf0_dml,
                    attempt,
                )?;
                return Ok(None);
            }
            self.write_with_counter_stages_and_escrow(
                db.as_ref(),
                raw_batch,
                counters,
                wal_last_lsn,
                staged_wal,
                escrow,
                staged_snapshot,
                trusted_cf0_dml,
                attempt,
            )?;
            return Ok(None);
        }

        let has_deferred_rows = deferred_inserts.as_ref().is_some_and(|d| !d.rows.is_empty());
        let has_batch = batch.as_ref().is_some_and(|b| !b.is_empty());
        let has_any_work =
            has_batch || has_deferred_rows || defer_snapshot_write || !counters.is_empty() || escrow.is_some();
        let mut staged_wal = StagedWalGuard(staged_wal);
        if !has_any_work && !self.is_open() {
            staged_wal.resolve(true);
            if let Some((mgr, meta)) = staged_snapshot {
                mgr.publish_staged_snapshot(meta);
            }
            return Ok(None);
        }

        let in_flight = self.admit()?;
        super::ddl_batch::check_gate_write(self, std::panic::Location::caller());
        if has_any_work {
            super::layout_epochs::at_durable_effect()?;
        }

        let moved_wal = staged_wal.0.take();
        if escrow.is_none() && counters.is_empty() && deferred_wal.is_none() {
            Self::raise_deferred_watermarks_for_payload(
                deferred_watermarks.as_ref(),
                None,
                deferred_inserts.as_ref(),
                &counters,
            );
            let mut raw_batch = batch.unwrap_or_default();
            if deferred_inserts.is_some() || defer_snapshot_write {
                let mut v_buf = Vec::new();
                let mut vidx_buf = Vec::new();
                Self::materialize_deferred_payload_into_batch(
                    &mut raw_batch,
                    deferred_inserts.as_ref(),
                    staged_snapshot.as_ref(),
                    defer_snapshot_write,
                    &mut v_buf,
                    &mut vidx_buf,
                )?;
            }
            let mut checkpoints = PendingCheckpoints::default();
            let res = self
                .verify_and_guard_sharded_combiner(std::iter::once(expected_shard_gen), &raw_batch)
                .and_then(|_shard_guard| self.apply(db.as_ref(), raw_batch, None, DeltaFloors::default(), attempt));
            checkpoints.record_opt(StagedWalGuard(moved_wal).resolve_no_checkpoint(res.is_ok()));
            if res.is_ok() {
                if let Some((mgr, meta)) = staged_snapshot {
                    Self::publish_single_snapshot(&mgr, meta, &mut checkpoints);
                }
            }
            drop(in_flight);
            checkpoints.tick_all();
            return res.map(|()| None);
        }

        struct InlineAsyncCombinerGuard<'a>(&'a Arc<WriteGate>, usize);
        impl Drop for InlineAsyncCombinerGuard<'_> {
            fn drop(&mut self) {
                let stripe = self.0.async_combiner_stripe(self.1);
                let mut st = stripe.state.lock();
                st.inline_busy = false;
                if !st.queue.is_empty() && !st.shutdown && self.0.ensure_async_combiner_worker_locked(self.1, &mut st) {
                    st.worker_running = true;
                    stripe.cv.notify_one();
                }
            }
        }

        let stripe_idx = self.combiner_stripe_index(escrow.as_ref(), &counters, sync_commit);
        let stripe = self.async_combiner_stripe(stripe_idx);
        let allow_inline = self.fast_autocommit_in_flight.load(Ordering::Relaxed) == 0
            && self
                .session_txn_count_ref
                .get()
                .is_none_or(|c| c.load(Ordering::Relaxed) == 0);
        let claimed_inline = if allow_inline
            && self.in_flight.load(Ordering::Relaxed) <= 1
            && stripe.queued_len.load(Ordering::Relaxed) == 0
        {
            let mut st = stripe.state.lock();
            if !st.inline_busy && !st.worker_running && st.queue.is_empty() {
                st.inline_busy = true;
                true
            } else {
                false
            }
        } else {
            false
        };
        if claimed_inline {
            let inline_guard = InlineAsyncCombinerGuard(self, stripe_idx);
            let mut checkpoints = PendingCheckpoints::default();
            let can_inline_single_escrow = counters.is_empty()
                && deferred_inserts.is_none()
                && deferred_wal.as_ref().is_none_or(|dw| dw.skip_only)
                && batch.as_ref().is_none_or(WriteBatch::is_empty)
                && escrow.as_ref().is_some_and(|e| {
                    e.items.len() == 1
                        && e.engine.key_manager_ref().is_none()
                        && e.items
                            .first()
                            .is_some_and(|it| !super::engine::schema_uses_column_storage(&it.schema))
                });
            let applied = if can_inline_single_escrow {
                let res = match escrow {
                    Some(esc) => self.apply_single_escrow_inline(
                        db.as_ref(),
                        wal_last_lsn,
                        moved_wal,
                        esc,
                        staged_snapshot,
                        defer_snapshot_write,
                        deferred_watermarks,
                        expected_shard_gen,
                        attempt,
                        &mut checkpoints,
                    ),
                    None => Ok(()),
                };
                if res.is_ok() {
                    if let Some(dw) = deferred_wal {
                        if dw.skip_only {
                            dw.wal.read().increment_lsn();
                        }
                    }
                }
                res
            } else if escrow.is_none() {
                let res = self.apply_single_with_counters(
                    db.as_ref(),
                    &mut batch,
                    &counters,
                    deferred_wal,
                    deferred_inserts.as_ref(),
                    staged_snapshot.as_ref(),
                    defer_snapshot_write,
                    deferred_watermarks.as_ref(),
                    expected_shard_gen,
                    attempt,
                    &mut checkpoints,
                );
                checkpoints.record_opt(StagedWalGuard(moved_wal).resolve_no_checkpoint(res.is_ok()));
                if res.is_ok() {
                    if let Some((mgr, meta)) = staged_snapshot {
                        Self::publish_single_snapshot(&mgr, meta, &mut checkpoints);
                    }
                }
                res
            } else {
                self.apply_cohort_payloads(
                    db.as_ref(),
                    vec![CombinePayload {
                        batch,
                        counters,
                        wal_last_lsn,
                        staged_wal: moved_wal,
                        deferred_wal,
                        deferred_inserts,
                        escrow,
                        staged_snapshot,
                        defer_snapshot_write,
                        deferred_watermarks,
                        manual_index_update: None,
                        expected_shard_gen,
                        follower_slot: None,
                    }],
                    Vec::new(),
                    attempt,
                    &mut checkpoints,
                )
            };
            drop(inline_guard);
            drop(in_flight);
            checkpoints.tick_all();
            return applied.map(|()| None);
        }

        let write_declared = super::serializable::audit::is_write_declared();
        let payload = CombinePayload {
            batch,
            counters,
            wal_last_lsn,
            staged_wal: moved_wal,
            deferred_wal,
            deferred_inserts,
            escrow,
            staged_snapshot,
            defer_snapshot_write,
            deferred_watermarks,
            manual_index_update: None,
            expected_shard_gen,
            follower_slot: None,
        };
        match self.enqueue_async_combiner_ticket(stripe_idx, db, payload, in_flight.into_arc(self), write_declared) {
            AsyncEnqueueOutcome::Enqueued(follower) => Ok(Some(follower)),
            AsyncEnqueueOutcome::Shutdown(boxed) => {
                let (mut fallback_payload, fallback_in_flight) = *boxed;
                Self::resolve_payload_wals(
                    std::slice::from_mut(&mut fallback_payload),
                    Vec::new(),
                    false,
                    &mut PendingCheckpoints::default(),
                );
                drop(fallback_in_flight);
                Err(Error::storage("write combiner is shutting down"))
            }
            AsyncEnqueueOutcome::SpawnFailed(boxed) => {
                let (fallback_payload, fallback_in_flight) = *boxed;
                let mut checkpoints = PendingCheckpoints::default();
                let applied =
                    self.apply_single_payload_fallback(db.as_ref(), fallback_payload, attempt, &mut checkpoints);
                drop(fallback_in_flight);
                checkpoints.tick_all();
                applied.map(|()| None)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn write_with_counter_stages_and_escrow(
        &self,
        db: &DB,
        batch: WriteBatch,
        counters: Vec<(String, u64)>,
        wal_last_lsn: Option<u64>,
        staged_wal: Option<(
            Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>,
            super::wal::StagedWal,
        )>,
        escrow: Option<super::transaction::CohortEscrowTicket>,
        staged_snapshot: Option<(
            Arc<super::time_travel::SnapshotManager>,
            super::time_travel::SnapshotMetadata,
        )>,
        trusted_cf0_dml: bool,
        attempt: Option<&WriteAttempt>,
    ) -> Result<()> {
        let mut staged_wal = StagedWalGuard(staged_wal);
        let has_counter_values = self.counter_values.get().is_some();
        #[cfg(any(test, feature = "internal-tests"))]
        let fault_armed = FAIL_NEXT_NATIVE_WRITE_BEFORE_APPLY.with(|f| f.get())
            || FAIL_NEXT_NATIVE_WRITE_AFTER_APPLY.with(|f| f.get())
            || STALL_NEXT_WORKER_WRITE.with(|f| f.get());
        #[cfg(not(any(test, feature = "internal-tests")))]
        let fault_armed = false;

        let shard_ok = !trusted_cf0_dml || self.can_combiner_serve_sharded();
        let expected_shard_gen = if trusted_cf0_dml {
            self.current_shard_generation()
        } else {
            None
        };
        let gate_clean = has_counter_values
            && !fault_armed
            && !self.has_unavailable_tables.load(Ordering::Acquire)
            && !self.freeze_active.load(Ordering::SeqCst)
            && !self.shard_dirty_active();
        let trusted_fast_cf0 =
            trusted_cf0_dml && gate_clean && shard_ok && !super::table_locks::detector_active(&self.row_lock_detector);

        if !gate_clean || (!trusted_fast_cf0 && !Self::batch_is_combinable_cf0(&batch)) {
            return self.write_single_with_counters_and_escrow_fallback(
                db,
                batch,
                counters,
                wal_last_lsn,
                staged_wal.0.take(),
                escrow,
                staged_snapshot,
                attempt,
            );
        }

        if !trusted_fast_cf0 {
            self.check_available_batch(&batch)?;
        }
        if batch.is_empty() && counters.is_empty() && escrow.is_none() && !self.is_open() {
            staged_wal.resolve(true);
            if let Some((mgr, meta)) = staged_snapshot {
                mgr.publish_staged_snapshot(meta);
            }
            return Ok(());
        }
        let slot = self.admit()?;
        if !trusted_fast_cf0 && super::table_locks::detector_active(&self.row_lock_detector) {
            super::table_locks::check_row_batch(&batch, std::panic::Location::caller());
            if let Some(ref esc) = escrow {
                let mut escrow_keys = WriteBatch::default();
                for item in &esc.items {
                    let k = super::transaction::escrow_data_key(&item.table_name, item.row_id);
                    escrow_keys.put(&k, b"");
                }
                super::table_locks::check_row_batch(&escrow_keys, std::panic::Location::caller());
            }
        }
        super::ddl_batch::check_gate_write(self, std::panic::Location::caller());
        if !batch.is_empty() || !counters.is_empty() || escrow.is_some() {
            super::layout_epochs::at_durable_effect()?;
            if !trusted_fast_cf0 {
                if let Some(weak) = self.shard_engine.get() {
                    if let Some(eng) = weak.upgrade() {
                        crate::shard::guard::verify_write_batch(&eng, &batch)?;
                    }
                }
            }
        }
        let change = if trusted_fast_cf0 {
            LayoutChange::none()
        } else {
            let (change, floors, constraints, index_definitions) = self.begin_batch_change(db, &batch)?;
            let undeclared_tables = self.undeclared_batch_tables(&batch);
            if !change.is_empty()
                || floors.touched != 0
                || constraints.is_some()
                || index_definitions.is_some()
                || !undeclared_tables.is_empty()
            {
                // Rare metadata / delta batch: drop fast slot cleanly and run full inner funnel.
                drop(change);
                drop(slot);
                return self.write_single_with_counters_and_escrow_fallback(
                    db,
                    batch,
                    counters,
                    wal_last_lsn,
                    staged_wal.0.take(),
                    escrow,
                    staged_snapshot,
                    attempt,
                );
            }
            change
        };

        let moved_wal = staged_wal.0.take();
        if escrow.is_none() && counters.is_empty() {
            let mut checkpoints = PendingCheckpoints::default();
            let applied = self.apply(db, batch, None, DeltaFloors::default(), attempt);
            checkpoints.record_opt(StagedWalGuard(moved_wal).resolve_no_checkpoint(applied.is_ok()));
            if applied.is_ok() {
                if let Some((mgr, meta)) = staged_snapshot {
                    Self::publish_single_snapshot(&mgr, meta, &mut checkpoints);
                }
            }
            drop(slot);
            self.end_layout_change(change);
            checkpoints.tick_all();
            return applied;
        }

        let stripe_idx = self.combiner_stripe_index(escrow.as_ref(), &counters, false);
        let combiner = self.combiner_stripe(stripe_idx)?;
        let my_slot = {
            let mut inner = combiner.state.lock();
            if !inner.busy {
                inner.busy = true;
                drop(inner);
                let mut checkpoints = PendingCheckpoints::default();
                let mut leader_guard = CombinerLeaderGuard::new(combiner);
                let applied = if escrow.is_some() {
                    self.apply_cohort_payloads(
                        db,
                        vec![CombinePayload {
                            batch: Some(batch),
                            counters,
                            wal_last_lsn,
                            staged_wal: moved_wal,
                            deferred_wal: None,
                            deferred_inserts: None,
                            escrow,
                            staged_snapshot,
                            defer_snapshot_write: false,
                            deferred_watermarks: None,
                            manual_index_update: None,
                            expected_shard_gen,
                            follower_slot: None,
                        }],
                        Vec::new(),
                        attempt,
                        &mut checkpoints,
                    )
                } else {
                    let mut batch_opt = Some(batch);
                    let res = self.apply_single_with_counters(
                        db,
                        &mut batch_opt,
                        &counters,
                        None,
                        None,
                        staged_snapshot.as_ref(),
                        false,
                        None,
                        expected_shard_gen,
                        attempt,
                        &mut checkpoints,
                    );
                    checkpoints.record_opt(StagedWalGuard(moved_wal).resolve_no_checkpoint(res.is_ok()));
                    if res.is_ok() {
                        if let Some((mgr, meta)) = staged_snapshot {
                            Self::publish_single_snapshot(&mgr, meta, &mut checkpoints);
                        }
                    }
                    res
                };
                if applied.is_ok() {
                    self.drain_queued_combiner_cohorts(db, stripe_idx, 4, &mut checkpoints, &mut leader_guard);
                }
                drop(leader_guard);
                drop(slot);
                self.end_layout_change(change);
                checkpoints.tick_all();
                return applied;
            }
            let wait_slot = CombineWaitSlot::new();
            inner.queue.push_back(CombineTicket {
                payload: CombinePayload {
                    batch: Some(batch),
                    counters,
                    wal_last_lsn,
                    staged_wal: moved_wal,
                    deferred_wal: None,
                    deferred_inserts: None,
                    escrow,
                    staged_snapshot,
                    defer_snapshot_write: false,
                    deferred_watermarks: None,
                    manual_index_update: None,
                    expected_shard_gen,
                    follower_slot: None,
                },
                slot: Arc::clone(&wait_slot),
            });
            wait_slot
        };

        let tag = my_slot.wait_ready();
        match tag {
            SLOT_DONE_OK => {
                if let Some(attempt) = attempt {
                    if my_slot.started.load(Ordering::Relaxed) {
                        attempt.native_started();
                    }
                    if my_slot.succeeded.load(Ordering::Relaxed) {
                        attempt.native_succeeded();
                    }
                }
                drop(slot);
                self.end_layout_change(change);
                Ok(())
            }
            SLOT_DONE_ERR => {
                if let Some(attempt) = attempt {
                    if my_slot.started.load(Ordering::Relaxed) {
                        attempt.native_started();
                    }
                    if my_slot.succeeded.load(Ordering::Relaxed) {
                        attempt.native_succeeded();
                    }
                }
                let msg = my_slot
                    .err_msg
                    .lock()
                    .take()
                    .unwrap_or_else(|| "combined write failed".to_string());
                drop(slot);
                self.end_layout_change(change);
                Err(Error::storage(msg))
            }
            SLOT_ELECTED_LEADER => {
                let mut checkpoints = PendingCheckpoints::default();
                let mut leader_guard = CombinerLeaderGuard::new(combiner);
                let applied = self.run_elected_combiner_cohort(stripe_idx, db, &my_slot, attempt, &mut checkpoints);
                if applied.is_ok() {
                    self.drain_queued_combiner_cohorts(db, stripe_idx, 4, &mut checkpoints, &mut leader_guard);
                }
                drop(leader_guard);
                drop(slot);
                self.end_layout_change(change);
                checkpoints.tick_all();
                applied
            }
            _ => {
                drop(slot);
                self.end_layout_change(change);
                Err(Error::internal("combiner wakeup left ticket pending"))
            }
        }
    }

    fn drain_queued_combiner_cohorts(
        &self,
        db: &DB,
        stripe_idx: usize,
        max_cohorts: usize,
        checkpoints: &mut PendingCheckpoints,
        leader_guard: &mut CombinerLeaderGuard<'_>,
    ) {
        let Ok(combiner) = self.combiner_stripe(stripe_idx) else {
            return;
        };
        let combine_limit = self.write_group_ceiling().saturating_div(2).max(65_536);
        for _ in 0..max_cohorts {
            let cohort = {
                let mut inner = combiner.state.lock();
                let mut c = Self::pop_cohort_locked(&mut inner, 0, combine_limit, MAX_COMBINED_COHORT_BATCHES);
                if c.is_empty() && combiner.last_cohort_multi.load(Ordering::Relaxed) {
                    drop(inner);
                    for _ in 0..12 {
                        std::hint::spin_loop();
                    }
                    let mut inner_recheck = combiner.state.lock();
                    c = Self::pop_cohort_locked(&mut inner_recheck, 0, combine_limit, MAX_COMBINED_COHORT_BATCHES);
                    if c.is_empty() {
                        inner_recheck.busy = false;
                        combiner.last_cohort_multi.store(false, Ordering::Relaxed);
                        leader_guard.disarm();
                        return;
                    }
                    c
                } else if c.is_empty() {
                    inner.busy = false;
                    combiner.last_cohort_multi.store(false, Ordering::Relaxed);
                    leader_guard.disarm();
                    return;
                } else {
                    c
                }
            };
            combiner.last_cohort_multi.store(cohort.len() >= 2, Ordering::Relaxed);
            if cohort.len() == 1 && cohort.first().is_some_and(|t| t.payload.escrow.is_none()) {
                let Some(mut only) = cohort.into_iter().next() else {
                    break;
                };
                let combined_attempt = WriteAttempt::default();
                let deferred_wal = only.payload.deferred_wal.take();
                let applied = self.apply_single_with_counters(
                    db,
                    &mut only.payload.batch,
                    &only.payload.counters,
                    deferred_wal,
                    only.payload.deferred_inserts.as_ref(),
                    only.payload.staged_snapshot.as_ref(),
                    only.payload.defer_snapshot_write,
                    only.payload.deferred_watermarks.as_ref(),
                    only.payload.expected_shard_gen,
                    Some(&combined_attempt),
                    checkpoints,
                );
                checkpoints
                    .record_opt(StagedWalGuard(only.payload.staged_wal.take()).resolve_no_checkpoint(applied.is_ok()));
                if applied.is_ok() {
                    if let Some((mgr, meta)) = only.payload.staged_snapshot.take() {
                        Self::publish_single_snapshot(&mgr, meta, checkpoints);
                    }
                }
                let ok = applied.is_ok();
                let outcome = combined_attempt.outcome();
                let started = outcome != super::write_outcome::WriteOutcome::NotWritten;
                let succeeded = outcome == super::write_outcome::WriteOutcome::Applied;
                let follower_res = match &applied {
                    Ok(()) => Ok(()),
                    Err(e) => Err(e.to_string()),
                };
                only.slot.notify_done(&follower_res, started, succeeded);
                if !ok {
                    break;
                }
                continue;
            }
            let mut payloads = Vec::with_capacity(cohort.len());
            let mut followers = Vec::with_capacity(cohort.len());
            for mut ticket in cohort {
                followers.push(Arc::clone(&ticket.slot));
                ticket.payload.follower_slot = Some(Arc::clone(&ticket.slot));
                payloads.push(ticket.payload);
            }
            if self
                .apply_cohort_payloads(db, payloads, followers, None, checkpoints)
                .is_err()
            {
                break;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_single_with_counters(
        &self,
        db: &DB,
        batch: &mut Option<WriteBatch>,
        counters: &[(String, u64)],
        deferred_wal: Option<DeferredDmlWal>,
        deferred_inserts: Option<&DeferredPlainInserts>,
        staged_snapshot: Option<&(
            Arc<super::time_travel::SnapshotManager>,
            super::time_travel::SnapshotMetadata,
        )>,
        defer_snapshot_write: bool,
        deferred_watermarks: Option<&DeferredWatermarkTarget>,
        expected_shard_gen: Option<u64>,
        attempt: Option<&WriteAttempt>,
        checkpoints: &mut PendingCheckpoints,
    ) -> Result<()> {
        let raw_batch = batch.get_or_insert_with(WriteBatch::default);
        if deferred_inserts.is_some() || defer_snapshot_write {
            let mut v_buf = Vec::new();
            let mut vidx_buf = Vec::new();
            Self::materialize_deferred_payload_into_batch(
                raw_batch,
                deferred_inserts,
                staged_snapshot,
                defer_snapshot_write,
                &mut v_buf,
                &mut vidx_buf,
            )?;
        }
        let mut sorted: Vec<(&str, u64)> = counters.iter().map(|(t, v)| (t.as_str(), *v)).collect();
        sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));
        sorted.dedup_by(|later, earlier| {
            if later.0 == earlier.0 {
                earlier.1 = earlier.1.max(later.1);
                true
            } else {
                false
            }
        });
        let sealed = self.constraint_records_sealed.load(Ordering::Acquire);
        let locks: Vec<Arc<parking_lot::Mutex<()>>> = if sealed && !sorted.is_empty() {
            sorted.iter().map(|(t, _)| self.counter_lock(t)).collect()
        } else {
            Vec::new()
        };
        let guards: Option<Vec<parking_lot::MutexGuard<'_, ()>>> =
            (!locks.is_empty()).then(|| locks.iter().map(|l| l.lock()).collect());
        let mut counter_targets: Vec<(&str, u64, u64)> = Vec::with_capacity(sorted.len());
        if !sealed && !sorted.is_empty() {
            for (t, _) in &sorted {
                counter_targets.push((*t, 0, self.counter_completion_epoch(t)));
            }
        }
        let currents = if !sorted.is_empty() {
            self.put_normalized_counters(raw_batch, &sorted)?
        } else {
            Vec::new()
        };
        if !sealed {
            for (target, cur) in counter_targets.iter_mut().zip(currents.iter()) {
                target.1 = *cur;
            }
        }
        let dw_staged = if let Some(ref dw) = deferred_wal.as_ref().filter(|d| !d.skip_only) {
            let deferred_rows: &[(Vec<u8>, Vec<u8>)] = if dw.inserts.is_empty() {
                deferred_inserts.map_or(&[][..], |d| d.rows.as_slice())
            } else {
                dw.inserts.as_slice()
            };
            let insert_cnt = deferred_rows
                .iter()
                .filter(|(k, _)| parse_data_key_table_str(k).is_some())
                .count();
            let write_cnt = dw
                .write_ops
                .iter()
                .filter(|(k, _)| parse_data_key_table_str(k).is_some())
                .count();
            let counter_cnt = if dw.emit_counters { sorted.len() } else { 0 };
            let op_count = insert_cnt + write_cnt + counter_cnt;
            if op_count > 0 {
                dw.wal.read().stage_streaming(
                    op_count,
                    |push| {
                        for (k, v) in deferred_rows {
                            if let Some(table) = parse_data_key_table_str(k) {
                                push(super::wal::WalOperationRef::Insert {
                                    table,
                                    key: k.as_slice(),
                                    tuple: v.as_slice(),
                                })?;
                            }
                        }
                        for (k, maybe_v) in &dw.write_ops {
                            if let Some(table) = parse_data_key_table_str(k) {
                                match maybe_v {
                                    Some(v) => push(super::wal::WalOperationRef::Update {
                                        table,
                                        key: k.as_slice(),
                                        tuple: v.as_slice(),
                                    })?,
                                    None => push(super::wal::WalOperationRef::Delete {
                                        table,
                                        key: k.as_slice(),
                                    })?,
                                }
                            }
                        }
                        if dw.emit_counters {
                            for ((table_name, _), cur) in sorted.iter().zip(currents.iter()) {
                                push(super::wal::WalOperationRef::UpdateCounter {
                                    table_name,
                                    new_value: *cur,
                                })?;
                            }
                        }
                        Ok(())
                    },
                    raw_batch,
                )?
            } else {
                None
            }
        } else {
            None
        };
        Self::raise_deferred_watermarks_for_payload(deferred_watermarks, None, deferred_inserts, counters);
        let moved = batch.take().unwrap_or_default();
        let res = match self.verify_and_guard_sharded_combiner(std::iter::once(expected_shard_gen), &moved) {
            Ok(_shard_guard) => self.apply(db, moved, None, DeltaFloors::default(), attempt),
            Err(e) => Err(e),
        };
        drop(guards);
        if let Some(dw) = deferred_wal {
            if dw.skip_only {
                if res.is_ok() {
                    dw.wal.read().increment_lsn();
                }
            } else if let Some(staged) = dw_staged {
                if res.is_ok() {
                    dw.wal.read().publish_staged_no_checkpoint(staged);
                    checkpoints.record_owned(dw.wal);
                } else {
                    dw.wal.read().abandon_staged(staged);
                }
            }
        }
        if res.is_ok() && !sealed && !counter_targets.is_empty() {
            self.reconcile_counters_after_apply(db, &counter_targets)?;
        }
        res
    }

    fn run_elected_combiner_cohort(
        &self,
        stripe_idx: usize,
        db: &DB,
        leader_slot: &Arc<CombineWaitSlot>,
        leader_attempt: Option<&WriteAttempt>,
        checkpoints: &mut PendingCheckpoints,
    ) -> Result<()> {
        let combiner = self.combiner_stripe(stripe_idx)?;
        let combine_limit = self.write_group_ceiling().saturating_div(2).max(65_536);
        let cohort = {
            let mut inner = combiner.state.lock();
            Self::pop_cohort_locked(&mut inner, 0, combine_limit, MAX_COMBINED_COHORT_BATCHES)
        };
        if cohort.is_empty() {
            return Err(Error::internal("elected combiner leader found empty cohort"));
        }
        combiner.last_cohort_multi.store(cohort.len() >= 2, Ordering::Relaxed);
        if cohort.len() == 1 && cohort.first().is_some_and(|t| t.payload.escrow.is_none()) {
            let mut only = cohort
                .into_iter()
                .next()
                .ok_or_else(|| Error::internal("missing single cohort ticket"))?;
            let is_leader = Arc::ptr_eq(&only.slot, leader_slot);
            let combined_attempt = WriteAttempt::default();
            let attempt_ref = if is_leader {
                leader_attempt
            } else {
                Some(&combined_attempt)
            };
            let deferred_wal = only.payload.deferred_wal.take();
            let applied = self.apply_single_with_counters(
                db,
                &mut only.payload.batch,
                &only.payload.counters,
                deferred_wal,
                only.payload.deferred_inserts.as_ref(),
                only.payload.staged_snapshot.as_ref(),
                only.payload.defer_snapshot_write,
                only.payload.deferred_watermarks.as_ref(),
                only.payload.expected_shard_gen,
                attempt_ref,
                checkpoints,
            );
            checkpoints
                .record_opt(StagedWalGuard(only.payload.staged_wal.take()).resolve_no_checkpoint(applied.is_ok()));
            if applied.is_ok() {
                if let Some((mgr, meta)) = only.payload.staged_snapshot.take() {
                    Self::publish_single_snapshot(&mgr, meta, checkpoints);
                }
            }
            if !is_leader {
                let outcome = combined_attempt.outcome();
                let started = outcome != super::write_outcome::WriteOutcome::NotWritten;
                let succeeded = outcome == super::write_outcome::WriteOutcome::Applied;
                let follower_res = match &applied {
                    Ok(()) => Ok(()),
                    Err(e) => Err(e.to_string()),
                };
                only.slot.notify_done(&follower_res, started, succeeded);
            }
            return applied;
        }

        let has_leader_in_cohort = cohort.iter().any(|t| Arc::ptr_eq(&t.slot, leader_slot));
        let mut payloads = Vec::with_capacity(cohort.len());
        let mut followers = Vec::with_capacity(cohort.len());
        let mut single_non_leader_slot: Option<Arc<CombineWaitSlot>> = None;
        for mut ticket in cohort {
            if !Arc::ptr_eq(&ticket.slot, leader_slot) {
                if !has_leader_in_cohort && single_non_leader_slot.is_none() {
                    single_non_leader_slot = Some(Arc::clone(&ticket.slot));
                } else {
                    followers.push(Arc::clone(&ticket.slot));
                }
                ticket.payload.follower_slot = Some(Arc::clone(&ticket.slot));
            }
            payloads.push(ticket.payload);
        }
        if let Some(slot) = single_non_leader_slot {
            followers.push(slot);
        }
        self.apply_cohort_payloads(
            db,
            payloads,
            followers,
            if has_leader_in_cohort { leader_attempt } else { None },
            checkpoints,
        )
    }

    fn resolve_payload_wals(
        payloads: &mut [CombinePayload],
        extra_staged: Vec<StagedWalRef>,
        persisted: bool,
        checkpoints: &mut PendingCheckpoints,
    ) {
        let mut grouped: Vec<(
            Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>,
            Vec<super::wal::StagedWal>,
        )> = Vec::new();
        let mut push_staged = |wal_arc: &Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>,
                               staged: super::wal::StagedWal| {
            if let Some((_, list)) = grouped.iter_mut().find(|(w, _)| Arc::ptr_eq(w, wal_arc)) {
                list.push(staged);
            } else {
                grouped.push((Arc::clone(wal_arc), vec![staged]));
            }
        };
        for payload in payloads.iter_mut() {
            if let Some((wal_arc, staged)) = payload.staged_wal.take() {
                push_staged(&wal_arc, staged);
            }
        }
        for (wal_arc, staged) in extra_staged {
            push_staged(&wal_arc, staged);
        }
        for (wal, items) in grouped {
            wal.read().resolve_staged_batch_no_checkpoint(&items, persisted);
            if persisted {
                checkpoints.record_owned(wal);
            }
        }
    }

    fn return_follower_payloads(payloads: Vec<CombinePayload>) {
        for mut p in payloads {
            if let Some(slot) = p.follower_slot.take() {
                slot.return_payload(p);
            }
        }
    }

    fn apply_cohort_payloads(
        &self,
        db: &DB,
        payloads: Vec<CombinePayload>,
        followers: Vec<Arc<CombineWaitSlot>>,
        leader_attempt: Option<&WriteAttempt>,
        checkpoints: &mut PendingCheckpoints,
    ) -> Result<()> {
        self.apply_cohort_payloads_with_inflights(db, payloads, followers, Vec::new(), leader_attempt, checkpoints)
    }

    fn apply_cohort_payloads_with_inflights(
        &self,
        db: &DB,
        mut payloads: Vec<CombinePayload>,
        followers: Vec<Arc<CombineWaitSlot>>,
        mut in_flights: Vec<InFlightArc>,
        leader_attempt: Option<&WriteAttempt>,
        checkpoints: &mut PendingCheckpoints,
    ) -> Result<()> {
        let notify_followers_err = |in_flights: &mut Vec<InFlightArc>, msg: &str| {
            self.release_inflight_batch(in_flights);
            let err = Err(msg.to_string());
            CombineWaitSlot::notify_cohort_done(&followers, &err, false, false);
        };

        let max_lsn = payloads.iter().filter_map(|p| p.wal_last_lsn).max();
        let lsn_bytes = max_lsn.map(u64::to_le_bytes);
        let mut combined_opt: Option<WriteBatch> = None;
        let append_batch = |combined: &mut WriteBatch, b: &WriteBatch| {
            let _ = super::layout_epochs::walk_batch_keys(b.data(), |op| match op {
                super::layout_epochs::BatchKey::Put(k, v) => {
                    if lsn_bytes.is_none() || k != b"wal:last_lsn" {
                        combined.put(k, v);
                    }
                }
                super::layout_epochs::BatchKey::Delete(k) => combined.delete(k),
                super::layout_epochs::BatchKey::Merge(_) | super::layout_epochs::BatchKey::Range(_, _) => {}
            });
        };
        for p in &mut payloads {
            if p.follower_slot.is_none() {
                if let Some(b) = p.batch.take() {
                    if !b.is_empty() {
                        match &mut combined_opt {
                            None => combined_opt = Some(b),
                            Some(combined) => append_batch(combined, &b),
                        }
                    }
                }
            } else if let Some(ref b) = p.batch {
                if !b.is_empty() {
                    let combined = combined_opt.get_or_insert_with(WriteBatch::default);
                    append_batch(combined, b);
                }
            }
        }
        let mut combined = combined_opt.unwrap_or_default();

        let mut v_buf = Vec::new();
        let mut vidx_buf = Vec::new();
        for p in &payloads {
            if let Err(e) = Self::materialize_deferred_payload_into_batch(
                &mut combined,
                p.deferred_inserts.as_ref(),
                p.staged_snapshot.as_ref(),
                p.defer_snapshot_write,
                &mut v_buf,
                &mut vidx_buf,
            ) {
                Self::resolve_payload_wals(&mut payloads, Vec::new(), false, checkpoints);
                Self::return_follower_payloads(payloads);
                let msg = e.to_string();
                notify_followers_err(&mut in_flights, &msg);
                return Err(e);
            }
        }

        let has_any_escrow = payloads.iter().any(|p| p.escrow.is_some());
        let prepared_escrow = if has_any_escrow {
            match Self::prepare_cohort_escrow(&payloads, &mut combined) {
                Ok(p) => Some(p),
                Err(e) => {
                    Self::resolve_payload_wals(&mut payloads, Vec::new(), false, checkpoints);
                    Self::return_follower_payloads(payloads);
                    let msg = e.to_string();
                    notify_followers_err(&mut in_flights, &msg);
                    return Err(e);
                }
            }
        } else {
            None
        };

        let mut primary_wal: Option<Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>> =
            prepared_escrow.as_ref().and_then(|p| p.wal.as_ref().map(Arc::clone));
        if primary_wal.is_none() {
            primary_wal = payloads.iter().find_map(|p| {
                p.deferred_wal
                    .as_ref()
                    .filter(|d| !d.skip_only)
                    .map(|d| Arc::clone(&d.wal))
            });
        }

        Self::raise_payload_deferred_watermarks(&payloads);
        let any_counters = payloads.iter().any(|p| !p.counters.is_empty());
        let mut locks: Vec<Arc<parking_lot::Mutex<()>>> = Vec::new();
        let mut guards: Option<Vec<parking_lot::MutexGuard<'_, ()>>> = None;
        let mut counter_names: Vec<String> = Vec::new();
        let mut counter_targets: Vec<(&str, u64, u64)> = Vec::new();
        let mut wal_counters: Vec<(&str, u64)> = Vec::new();
        let sealed = self.constraint_records_sealed.load(Ordering::Acquire);
        let mut counter_meta: Vec<(usize, u64, u64)> = Vec::new();
        if any_counters {
            let mut counter_max: Vec<(String, u64, bool)> = Vec::with_capacity(2);
            for p in &mut payloads {
                let emit_c = p.deferred_wal.as_ref().is_some_and(|d| !d.skip_only && d.emit_counters);
                for (table, staged) in p.counters.drain(..) {
                    if let Some(entry) = counter_max.iter_mut().find(|(t, _, _)| *t == table) {
                        if staged > entry.1 {
                            entry.1 = staged;
                        }
                        entry.2 |= emit_c;
                    } else {
                        counter_max.push((table, staged, emit_c));
                    }
                }
            }
            if counter_max.len() > 1 {
                counter_max.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            }

            if !counter_max.is_empty() {
                if sealed {
                    locks.extend(counter_max.iter().map(|(t, _, _)| self.counter_lock(t)));
                    guards = (!locks.is_empty()).then(|| locks.iter().map(|l| l.lock()).collect());
                }
                counter_names.reserve(counter_max.len());
                counter_meta.reserve(counter_max.len());
                for (table, staged, emit_wal) in counter_max {
                    let epoch_before = if sealed {
                        0
                    } else {
                        self.counter_completion_epoch(&table)
                    };
                    let current = self.raise_counter_high_water(&table, staged).unwrap_or(staged);
                    let name_idx = counter_names.len();
                    counter_meta.push((name_idx, current, epoch_before));
                    let mut key_buf = Vec::with_capacity(8 + table.len());
                    key_buf.extend_from_slice(b"counter:");
                    key_buf.extend_from_slice(table.as_bytes());
                    let mut val_buf = [0u8; 8];
                    if let Err(e) = bincode::serialize_into(val_buf.as_mut_slice(), &current)
                        .map_err(|e| Error::storage(format!("Failed to serialize row counter: {e}")))
                    {
                        drop(guards);
                        drop(counter_meta);
                        drop(counter_names);
                        if let Some(p) = prepared_escrow {
                            Self::abandon_prepared_escrow_before_apply(p);
                        }
                        Self::resolve_payload_wals(&mut payloads, Vec::new(), false, checkpoints);
                        Self::return_follower_payloads(payloads);
                        let msg = e.to_string();
                        notify_followers_err(&mut in_flights, &msg);
                        return Err(e);
                    }
                    combined.put(&key_buf, val_buf);
                    counter_names.push(table);
                    if emit_wal {
                        counter_targets.push(("", current, name_idx as u64));
                    }
                }
                // Populate `&str` slices borrowing strictly from `counter_names` (not `payloads`).
                wal_counters.reserve(counter_targets.len());
                for &(_, current, name_idx) in &counter_targets {
                    if let Some(name) = counter_names.get(name_idx as usize) {
                        wal_counters.push((name.as_str(), current));
                    }
                }
                counter_targets.clear();
                counter_targets.reserve(counter_meta.len());
                for &(name_idx, current, epoch_before) in &counter_meta {
                    if let Some(name) = counter_names.get(name_idx) {
                        counter_targets.push((name.as_str(), current, epoch_before));
                    }
                }
            }
        }
        if let Some(bytes) = lsn_bytes {
            combined.put(b"wal:last_lsn", bytes);
        }

        let mut extra_staged_wals: Vec<StagedWalRef> = Vec::new();
        if let Some(ref wal_arc) = primary_wal {
            let mut primary_inserts = 0usize;
            for p in &payloads {
                if let Some(ref dw) = p.deferred_wal.as_ref().filter(|d| !d.skip_only) {
                    if Arc::ptr_eq(&dw.wal, wal_arc) {
                        let deferred_rows: &[(Vec<u8>, Vec<u8>)] = if dw.inserts.is_empty() {
                            p.deferred_inserts.as_ref().map_or(&[][..], |d| d.rows.as_slice())
                        } else {
                            dw.inserts.as_slice()
                        };
                        primary_inserts += deferred_rows
                            .iter()
                            .filter(|(k, _)| parse_data_key_table_str(k).is_some())
                            .count();
                        primary_inserts += dw
                            .write_ops
                            .iter()
                            .filter(|(k, _)| parse_data_key_table_str(k).is_some())
                            .count();
                    }
                }
            }
            let escrow_wal_cnt = prepared_escrow
                .as_ref()
                .map_or(0, |p| p.locked_rows.iter().filter(|r| r.emit_wal).count());
            let op_count = primary_inserts + wal_counters.len() + escrow_wal_cnt;
            if op_count > 0 {
                let staged_res = wal_arc.read().stage_streaming(
                    op_count,
                    |push| {
                        for p in &payloads {
                            if let Some(ref dw) = p.deferred_wal.as_ref().filter(|d| !d.skip_only) {
                                if Arc::ptr_eq(&dw.wal, wal_arc) {
                                    let deferred_rows: &[(Vec<u8>, Vec<u8>)] = if dw.inserts.is_empty() {
                                        p.deferred_inserts.as_ref().map_or(&[][..], |d| d.rows.as_slice())
                                    } else {
                                        dw.inserts.as_slice()
                                    };
                                    for (k, v) in deferred_rows {
                                        if let Some(table) = parse_data_key_table_str(k) {
                                            push(super::wal::WalOperationRef::Insert {
                                                table,
                                                key: k.as_slice(),
                                                tuple: v.as_slice(),
                                            })?;
                                        }
                                    }
                                    for (k, maybe_v) in &dw.write_ops {
                                        if let Some(table) = parse_data_key_table_str(k) {
                                            match maybe_v {
                                                Some(v) => push(super::wal::WalOperationRef::Update {
                                                    table,
                                                    key: k.as_slice(),
                                                    tuple: v.as_slice(),
                                                })?,
                                                None => push(super::wal::WalOperationRef::Delete {
                                                    table,
                                                    key: k.as_slice(),
                                                })?,
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        for (table_name, new_value) in &wal_counters {
                            push(super::wal::WalOperationRef::UpdateCounter {
                                table_name,
                                new_value: *new_value,
                            })?;
                        }
                        if let Some(ref p_esc) = prepared_escrow {
                            for r in &p_esc.locked_rows {
                                if r.emit_wal {
                                    let tuple_slice = r
                                        .final_raw
                                        .as_deref()
                                        .map(Vec::as_slice)
                                        .or_else(|| r.wal_range.and_then(|(s, e)| p_esc.wal_arena.get(s..e)));
                                    if let Some(tuple_bytes) = tuple_slice {
                                        let tbl = payloads
                                            .get(r.first_ticket_idx)
                                            .and_then(|pl| pl.escrow.as_ref())
                                            .and_then(|e| e.items.get(r.first_item_idx))
                                            .map_or("", |it| it.table_name.as_str());
                                        push(super::wal::WalOperationRef::Update {
                                            table: tbl,
                                            key: r.data_key.as_slice(),
                                            tuple: tuple_bytes,
                                        })?;
                                    }
                                }
                            }
                        }
                        Ok(())
                    },
                    &mut combined,
                );
                match staged_res {
                    Ok(Some(staged)) => {
                        if let Some(hi) = staged.highest_lsn() {
                            if let Some(prev_hi) = max_lsn {
                                if prev_hi > hi {
                                    combined.put(b"wal:last_lsn", prev_hi.to_le_bytes());
                                }
                            }
                        }
                        extra_staged_wals.push((Arc::clone(wal_arc), staged));
                    }
                    Ok(None) => {}
                    Err(e) => {
                        drop(guards);
                        drop(wal_counters);
                        drop(counter_targets);
                        if let Some(p) = prepared_escrow {
                            Self::abandon_prepared_escrow_before_apply(p);
                        }
                        Self::resolve_payload_wals(&mut payloads, extra_staged_wals, false, checkpoints);
                        Self::return_follower_payloads(payloads);
                        let msg = e.to_string();
                        notify_followers_err(&mut in_flights, &msg);
                        return Err(e);
                    }
                }
            }
        }
        drop(wal_counters);

        let cohort_in_flight = Self::begin_cohort_in_flight(prepared_escrow.as_ref(), &payloads);
        let cohort_attempt = WriteAttempt::default();
        let raw_applied =
            match self.verify_and_guard_sharded_combiner(payloads.iter().map(|p| p.expected_shard_gen), &combined) {
                Ok(_shard_guard) => self.apply(db, combined, None, DeltaFloors::default(), Some(&cohort_attempt)),
                Err(e) => Err(e),
            };
        drop(guards);
        Self::resolve_payload_wals(&mut payloads, extra_staged_wals, raw_applied.is_ok(), checkpoints);
        if let Some(p) = prepared_escrow {
            Self::settle_prepared_cohort(p, &mut payloads, raw_applied.is_ok());
        }
        drop(cohort_in_flight);
        if raw_applied.is_ok() {
            let mut skipped_wal: Option<(Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>, u64)> = None;
            for p in &payloads {
                if let Some(ref dw) = p.deferred_wal {
                    if dw.skip_only {
                        match &mut skipped_wal {
                            Some((w, cnt)) if Arc::ptr_eq(w, &dw.wal) => *cnt += 1,
                            Some((w, cnt)) => {
                                w.read().increment_lsn_by(*cnt);
                                *w = Arc::clone(&dw.wal);
                                *cnt = 1;
                            }
                            None => skipped_wal = Some((Arc::clone(&dw.wal), 1)),
                        }
                    }
                }
            }
            if let Some((w, cnt)) = skipped_wal {
                w.read().increment_lsn_by(cnt);
            }
            for p in &payloads {
                if let (Some(ref di), Some((ref mgr, ref snap_meta))) = (&p.deferred_inserts, &p.staged_snapshot) {
                    if di.versioning_enabled {
                        for (k, _) in &di.rows {
                            if let Some(rest) = k.strip_prefix(b"data:".as_slice()) {
                                if let Ok(text) = std::str::from_utf8(rest) {
                                    if let Some((table_slice, rid_str)) = text.rsplit_once(':') {
                                        if di.elide {
                                            if let Ok(row_id) = rid_str.parse::<u64>() {
                                                mgr.note_hot_elided_version(table_slice, row_id, snap_meta.timestamp);
                                            }
                                        } else if mgr.has_hot_version_table(table_slice) {
                                            if let Ok(row_id) = rid_str.parse::<u64>() {
                                                mgr.note_hot_materialized_version(table_slice, row_id);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            Self::publish_payload_snapshots(&mut payloads, checkpoints);
            let mut manual_groups: Vec<(
                *const super::ArtIndexManager,
                Arc<super::ArtIndexManager>,
                String,
                bool,
                String,
                Vec<(i64, i64, u64)>,
            )> = Vec::new();
            for p in &mut payloads {
                let Some(upd) = p.manual_index_update.take() else {
                    continue;
                };
                if upd.old_val == upd.new_val {
                    continue;
                }
                let mgr_ptr = Arc::as_ptr(&upd.art_manager);
                for idx_name in &upd.indexes {
                    if let Some((_, _, _, _, _, items)) = manual_groups
                        .iter_mut()
                        .find(|(ptr, _, n, i4, _, _)| *ptr == mgr_ptr && n == idx_name && *i4 == upd.is_int4)
                    {
                        items.push((upd.old_val, upd.new_val, upd.row_id));
                    } else {
                        let mut items = Vec::with_capacity(16);
                        items.push((upd.old_val, upd.new_val, upd.row_id));
                        manual_groups.push((
                            mgr_ptr,
                            Arc::clone(&upd.art_manager),
                            idx_name.clone(),
                            upd.is_int4,
                            upd.table_name.clone(),
                            items,
                        ));
                    }
                }
            }
            for (_, art_manager, idx_name, is_int4, tbl_name, items) in manual_groups {
                if let Err(e) = art_manager.update_manual_single_col_index_int_batch(&idx_name, is_int4, &items) {
                    let first_rid = items.first().map_or(0, |&(_, _, rid)| rid);
                    super::engine::StorageEngine::note_index_maintenance_failure(&tbl_name, first_rid, &e);
                }
            }
        }
        let reconcile_res = if raw_applied.is_ok() && !sealed && !counter_targets.is_empty() {
            self.reconcile_counters_after_apply(db, &counter_targets)
        } else {
            Ok(())
        };
        drop(counter_targets);

        let applied = raw_applied.and(reconcile_res);
        let outcome = cohort_attempt.outcome();
        let started = outcome != super::write_outcome::WriteOutcome::NotWritten;
        let succeeded = outcome == super::write_outcome::WriteOutcome::Applied;
        if let Some(attempt) = leader_attempt {
            if started {
                attempt.native_started();
            }
            if succeeded {
                attempt.native_succeeded();
            }
        }
        let follower_result = match &applied {
            Ok(()) => Ok(()),
            Err(e) => Err(e.to_string()),
        };
        Self::return_follower_payloads(payloads);
        self.release_inflight_batch(&mut in_flights);
        CombineWaitSlot::notify_cohort_done(&followers, &follower_result, started, succeeded);
        applied
    }

    fn release_commit_holders_only(locks: Option<&Arc<super::row_locks::RowLocks>>, locked: &[CohortLockedRow]) {
        if let Some(l) = locks {
            for r in locked {
                l.finish_escrow_commit(r.commit_owner, r.row_key, 0, 0, None);
            }
        }
    }

    fn abandon_prepared_escrow_before_apply(p: PreparedCohortEscrow) {
        Self::release_commit_holders_only(p.locks.as_ref(), &p.locked_rows);
    }

    fn prepare_cohort_escrow(payloads: &[CombinePayload], combined: &mut WriteBatch) -> Result<PreparedCohortEscrow> {
        struct FlatEscrowItem<'a> {
            table_name: &'a str,
            row_id: u64,
            item_idx: usize,
            part: CohortEscrowParticipant<'a>,
        }

        let mut flat: Vec<FlatEscrowItem<'_>> = Vec::with_capacity(payloads.len().saturating_mul(3));
        let mut wal_target: Option<Arc<parking_lot::RwLock<super::wal::WriteAheadLog>>> = None;
        let mut engine_ref: Option<Arc<super::engine::StorageEngine>> = None;
        let mut locks_ref: Option<Arc<super::row_locks::RowLocks>> = None;

        for (ticket_idx, payload) in payloads.iter().enumerate() {
            let Some(ref esc) = payload.escrow else {
                continue;
            };
            if engine_ref.is_none() {
                engine_ref = Some(Arc::clone(&esc.engine));
            }
            if locks_ref.is_none() {
                locks_ref = Some(Arc::clone(&esc.locks));
            }
            if wal_target.is_none() && esc.derive_dml_wal {
                if let Some(ref w) = esc.wal {
                    wal_target = Some(Arc::clone(w));
                }
            }
            for (item_idx, item) in esc.items.iter().enumerate() {
                flat.push(FlatEscrowItem {
                    table_name: item.table_name.as_str(),
                    row_id: item.row_id,
                    item_idx,
                    part: CohortEscrowParticipant {
                        commit_ts: esc.commit_ts,
                        ticket_idx,
                        txn_id: esc.txn_id,
                        versioning_enabled: esc.versioning_enabled,
                        col_idx: item.col_idx,
                        is_int4: item.is_int4,
                        net_delta: item.net_delta,
                        pos_added: item.pos_added,
                        neg_added: item.neg_added,
                        schema: &item.schema,
                        schema_gen: item.schema_gen,
                    },
                });
            }
        }

        if flat.len() > 1 {
            flat.sort_unstable_by(|a, b| {
                (a.table_name, a.row_id, a.part.commit_ts, a.part.ticket_idx).cmp(&(
                    b.table_name,
                    b.row_id,
                    b.part.commit_ts,
                    b.part.ticket_idx,
                ))
            });
        }

        let mut locked_rows: Vec<CohortLockedRow> = Vec::with_capacity(flat.len());
        let mut cached_by_row: Vec<Option<super::row_locks::AcquiredEscrowCached>> = Vec::with_capacity(flat.len());
        let mut runs: Vec<(usize, usize)> = Vec::with_capacity(flat.len());
        let mut wal_arena: Vec<u8> = Vec::with_capacity(if wal_target.is_some() {
            flat.len().saturating_mul(160)
        } else {
            0
        });

        let mut run_start = 0usize;
        while run_start < flat.len() {
            let (table_name, row_id) = match flat.get(run_start) {
                Some(entry) => (entry.table_name, entry.row_id),
                None => break,
            };
            let mut run_end = run_start + 1;
            while let Some(next_entry) = flat.get(run_end) {
                if next_entry.table_name == table_name && next_entry.row_id == row_id {
                    run_end += 1;
                } else {
                    break;
                }
            }
            let participants = flat.get(run_start..run_end).unwrap_or(&[]);
            run_start = run_end;
            let Some(first_entry) = participants.first() else {
                continue;
            };
            let Some(last_entry) = participants.last() else {
                continue;
            };
            let Some(ticket_first) = payloads
                .get(first_entry.part.ticket_idx)
                .and_then(|p| p.escrow.as_ref())
            else {
                continue;
            };
            let commit_owner = first_entry.part.txn_id;
            let row_key = super::row_locks::RowKey::new(table_name, row_id);
            let expected_epoch = ticket_first.locks.non_escrow_table_epoch(table_name);
            let bounds = ticket_first.table_locks.row_lock_bounds();
            let cached = match ticket_first.locks.acquire_escrow_commit(
                commit_owner,
                row_key,
                table_name,
                row_id,
                expected_epoch,
                last_entry.part.schema_gen,
                bounds,
            ) {
                Ok(c) => c,
                Err(e) => {
                    Self::release_commit_holders_only(locks_ref.as_ref(), &locked_rows);
                    return Err(e);
                }
            };
            let first_claim = (
                first_entry.part.txn_id,
                first_entry.part.pos_added,
                first_entry.part.neg_added,
            );
            let extra_claims = if let Some(rest) = participants.get(1..) {
                rest.iter()
                    .map(|e| (e.part.txn_id, e.part.pos_added, e.part.neg_added))
                    .collect()
            } else {
                Vec::new()
            };
            locked_rows.push(CohortLockedRow {
                commit_owner,
                row_key,
                first_ticket_idx: first_entry.part.ticket_idx,
                first_item_idx: first_entry.item_idx,
                row_id,
                first_claim,
                extra_claims,
                pre_tuple: None,
                patched_old_val: None,
                final_update: None,
                data_key: super::engine::StackDataKey::build("", 0),
                final_raw: None,
                wal_range: None,
                emit_wal: false,
                has_versioned_participant: false,
                was_hot_version_ready: false,
                affected_manual_indexes: ticket_first
                    .items
                    .get(first_entry.item_idx)
                    .map_or_else(Arc::default, |it| Arc::clone(&it.affected_manual_indexes)),
            });
            cached_by_row.push(cached);
            runs.push((run_start - participants.len(), run_end));
        }

        let fold_res: Result<()> = (|| {
            let mut ser_buf: Vec<u8> = Vec::with_capacity(256);
            for (idx, ((r_start, r_end), cached)) in runs.iter().zip(cached_by_row.into_iter()).enumerate() {
                let participants = flat.get(*r_start..*r_end).unwrap_or(&[]);
                let Some(first_entry) = participants.first() else {
                    continue;
                };
                let Some(last_entry) = participants.last() else {
                    continue;
                };
                let table_name = first_entry.table_name;
                let row_id = first_entry.row_id;
                let Some(first_esc) = payloads
                    .get(first_entry.part.ticket_idx)
                    .and_then(|p| p.escrow.as_ref())
                else {
                    continue;
                };
                let expected_epoch = locks_ref.as_ref().map_or(0, |l| l.non_escrow_table_epoch(table_name));
                let smfi_tracked = first_esc.engine.implicit_smfi().has_table(table_name);
                let cur_hot_epoch = first_esc.snapshot_manager.hot_version_epoch();
                let was_hot_version_ready = cached
                    .as_ref()
                    .is_some_and(|c| c.hot_version_ready_epoch == Some(cur_hot_epoch));
                let first_versioned_ts = participants
                    .iter()
                    .filter(|e| e.part.versioning_enabled)
                    .map(|e| e.part.commit_ts)
                    .min();

                let homogeneous_scalar = participants
                    .iter()
                    .all(|e| e.part.col_idx == first_entry.part.col_idx && e.part.is_int4 == first_entry.part.is_int4);
                let mut cold_tuple_fallback: Option<(crate::Tuple, Vec<u8>)> = None;
                let in_place_seed: Option<(i64, usize, Option<Arc<crate::Tuple>>, Option<Vec<u8>>)> =
                    if homogeneous_scalar {
                        if let Some(ref hit) = cached {
                            hit.raw_val_offset.and_then(|val_off| {
                                (hit.col_idx == first_entry.part.col_idx && hit.is_int4 == first_entry.part.is_int4)
                                    .then_some((hit.committed_val, val_off, None, None))
                            })
                        } else if first_esc.engine.key_manager_ref().is_none()
                            && !super::engine::schema_uses_column_storage(last_entry.part.schema)
                        {
                            let Some((maybe_tup, raw_vec, maybe_val, maybe_off)) =
                                first_esc.engine.load_row_for_escrow_scalar(
                                    table_name,
                                    row_id,
                                    last_entry.part.schema,
                                    None,
                                    first_entry.part.col_idx,
                                    first_entry.part.is_int4,
                                )?
                            else {
                                continue;
                            };
                            match (maybe_val, maybe_off) {
                                (Some(old_val), Some(val_off)) => {
                                    Some((old_val, val_off, maybe_tup.map(Arc::new), Some(raw_vec)))
                                }
                                _ => {
                                    if let Some(tup) = maybe_tup {
                                        cold_tuple_fallback = Some((tup, raw_vec));
                                    } else if !raw_vec.is_empty() {
                                        let tup: crate::Tuple = super::row_format_v2::decode_row_auto(&raw_vec)?;
                                        cold_tuple_fallback = Some((tup, raw_vec));
                                    }
                                    None
                                }
                            }
                        } else {
                            None
                        }
                    } else {
                        None
                    };

                if let Some((old_val, val_off, tup_opt, cold_raw_opt)) = in_place_seed {
                    let was_warm_cache = cold_raw_opt.is_none() && cached.is_some();
                    let pre_raw_slice: &[u8] = match (cold_raw_opt.as_ref(), cached.as_ref()) {
                        (Some(raw), _) => raw.as_slice(),
                        (None, Some(hit)) => hit.raw_bytes.as_slice(),
                        (None, None) => &[],
                    };
                    if !was_hot_version_ready {
                        if let Some(first_ts) = first_versioned_ts {
                            first_esc.snapshot_manager.stage_row_pre_history_with_image(
                                combined,
                                table_name,
                                row_id,
                                first_ts,
                                Some(pre_raw_slice),
                            )?;
                        }
                    }
                    ser_buf.clear();
                    ser_buf.extend_from_slice(pre_raw_slice);
                    let mut cur_val = old_val;
                    let mut any_wal = false;
                    let mut has_versioned_participant = false;
                    let total = participants.len();
                    for (p_idx, entry) in participants.iter().enumerate() {
                        let p = &entry.part;
                        if p.versioning_enabled {
                            has_versioned_participant = true;
                        }
                        if !any_wal
                            && payloads
                                .get(p.ticket_idx)
                                .and_then(|pl| pl.escrow.as_ref())
                                .is_some_and(|e| e.derive_dml_wal && e.wal.is_some())
                        {
                            any_wal = true;
                        }
                        cur_val = super::row_locks::apply_escrow_delta_checked(cur_val, p.is_int4, p.net_delta)?;
                        if p.is_int4 {
                            let bytes = (cur_val as i32).to_le_bytes();
                            if let Some(dst) = ser_buf.get_mut(val_off..val_off + 4) {
                                dst.copy_from_slice(&bytes);
                            }
                        } else {
                            let bytes = cur_val.to_le_bytes();
                            if let Some(dst) = ser_buf.get_mut(val_off..val_off + 8) {
                                dst.copy_from_slice(&bytes);
                            }
                        }
                        if p_idx + 1 < total {
                            if p.versioning_enabled {
                                first_esc.snapshot_manager.stage_explicit_row_version_batch_only(
                                    combined,
                                    table_name,
                                    row_id,
                                    p.commit_ts,
                                    &ser_buf,
                                );
                            }
                        } else {
                            let data_key = super::engine::StackDataKey::build(table_name, row_id);
                            combined.put(data_key.as_slice(), &ser_buf);
                            if p.versioning_enabled {
                                first_esc.snapshot_manager.stage_explicit_row_version_batch_only(
                                    combined,
                                    table_name,
                                    row_id,
                                    p.commit_ts,
                                    &ser_buf,
                                );
                            }
                            let (cache_raw_opt, wal_raw_opt, wal_range_opt) = if was_warm_cache {
                                let range = if any_wal {
                                    let start = wal_arena.len();
                                    wal_arena.extend_from_slice(&ser_buf);
                                    Some((start, wal_arena.len()))
                                } else {
                                    None
                                };
                                (None, None, range)
                            } else {
                                let cold_raw = if idx + 1 == runs.len() {
                                    Arc::new(std::mem::take(&mut ser_buf))
                                } else {
                                    Arc::new(ser_buf.clone())
                                };
                                let wal_raw = any_wal.then(|| Arc::clone(&cold_raw));
                                (Some(cold_raw), wal_raw, None)
                            };
                            if let Some(slot) = locked_rows.get_mut(idx) {
                                slot.pre_tuple = None;
                                slot.patched_old_val = Some(old_val);
                                slot.final_update = Some(super::row_locks::CachedEscrowUpdate {
                                    non_escrow_epoch: expected_epoch,
                                    schema_gen: p.schema_gen,
                                    col_idx: p.col_idx,
                                    is_int4: p.is_int4,
                                    new_val: cur_val,
                                    hot_version_ready_epoch: has_versioned_participant.then_some(cur_hot_epoch),
                                    tuple: if was_warm_cache { None } else { tup_opt.clone() },
                                    raw_bytes: cache_raw_opt,
                                    raw_val_offset: Some(val_off),
                                });
                                slot.data_key = data_key;
                                slot.final_raw = wal_raw_opt;
                                slot.wal_range = wal_range_opt;
                                slot.emit_wal = any_wal;
                                slot.has_versioned_participant = has_versioned_participant;
                                slot.was_hot_version_ready = was_hot_version_ready;
                            }
                            break;
                        }
                    }
                    continue;
                }

                let loaded = if let Some(pair) = cold_tuple_fallback {
                    Some(pair)
                } else if let Some(hit) = cached {
                    let mut tuple = match hit.tuple {
                        Some(t) => (*t).clone(),
                        None => super::row_format_v2::decode_row_auto(&hit.raw_bytes)?,
                    };
                    if let Some(slot) = tuple.values.get_mut(hit.col_idx) {
                        *slot = if hit.is_int4 {
                            crate::Value::Int4(hit.committed_val as i32)
                        } else {
                            crate::Value::Int8(hit.committed_val)
                        };
                    }
                    let raw = (*hit.raw_bytes).clone();
                    Some((tuple, raw))
                } else {
                    first_esc
                        .engine
                        .get_row_by_id_for_write_with_raw(table_name, row_id, last_entry.part.schema)?
                };
                let Some((mut tuple, raw_pre)) = loaded else {
                    continue;
                };

                let old_scalar_val = match tuple.values.get(first_entry.part.col_idx) {
                    Some(crate::Value::Int4(v)) if first_entry.part.is_int4 => Some(i64::from(*v)),
                    Some(crate::Value::Int8(v)) if !first_entry.part.is_int4 => Some(*v),
                    _ => None,
                };
                let pre_tuple = (smfi_tracked && old_scalar_val.is_none()).then(|| tuple.clone());
                if !was_hot_version_ready {
                    if let Some(first_ts) = first_versioned_ts {
                        first_esc.snapshot_manager.stage_row_pre_history_with_image(
                            combined,
                            table_name,
                            row_id,
                            first_ts,
                            Some(raw_pre.as_slice()),
                        )?;
                    }
                }

                let mut any_wal = false;
                let mut has_versioned_participant = false;
                let total = participants.len();
                for (p_idx, entry) in participants.iter().enumerate() {
                    let p = &entry.part;
                    if p.versioning_enabled {
                        has_versioned_participant = true;
                    }
                    if !any_wal
                        && payloads
                            .get(p.ticket_idx)
                            .and_then(|pl| pl.escrow.as_ref())
                            .is_some_and(|e| e.derive_dml_wal && e.wal.is_some())
                    {
                        any_wal = true;
                    }
                    let final_val = super::transaction::Transaction::apply_delta_to_tuple(
                        &mut tuple,
                        p.col_idx,
                        p.is_int4,
                        p.net_delta,
                    )?;
                    tuple.row_id = None;
                    tuple.branch_id = None;
                    if p_idx + 1 < total {
                        if p.versioning_enabled {
                            ser_buf.clear();
                            bincode::serialize_into(&mut ser_buf, &tuple)
                                .map_err(|e| Error::storage(format!("Failed to serialize tuple: {e}")))?;
                            first_esc.snapshot_manager.stage_explicit_row_version_batch_only(
                                combined,
                                table_name,
                                row_id,
                                p.commit_ts,
                                &ser_buf,
                            );
                        }
                    } else {
                        let final_raw_vec = bincode::serialize(&tuple)
                            .map_err(|e| Error::storage(format!("Failed to serialize tuple: {e}")))?;
                        let new_off = super::row_locks::compute_bincode_numeric_offset(
                            &final_raw_vec,
                            &tuple,
                            p.col_idx,
                            p.is_int4,
                        );
                        let data_key = super::engine::StackDataKey::build(table_name, row_id);
                        combined.put(data_key.as_slice(), &final_raw_vec);
                        if p.versioning_enabled {
                            first_esc.snapshot_manager.stage_explicit_row_version_batch_only(
                                combined,
                                table_name,
                                row_id,
                                p.commit_ts,
                                &final_raw_vec,
                            );
                        }
                        let final_raw = Arc::new(final_raw_vec);
                        let wal_raw = any_wal.then(|| Arc::clone(&final_raw));
                        if let Some(slot) = locked_rows.get_mut(idx) {
                            slot.pre_tuple = pre_tuple;
                            slot.patched_old_val = old_scalar_val;
                            slot.final_update = Some(super::row_locks::CachedEscrowUpdate {
                                non_escrow_epoch: expected_epoch,
                                schema_gen: p.schema_gen,
                                col_idx: p.col_idx,
                                is_int4: p.is_int4,
                                new_val: final_val,
                                hot_version_ready_epoch: has_versioned_participant.then_some(cur_hot_epoch),
                                tuple: Some(Arc::new(tuple)),
                                raw_bytes: Some(final_raw),
                                raw_val_offset: new_off,
                            });
                            slot.data_key = data_key;
                            slot.final_raw = wal_raw;
                            slot.emit_wal = any_wal;
                            slot.has_versioned_participant = has_versioned_participant;
                            slot.was_hot_version_ready = was_hot_version_ready;
                        }
                        break;
                    }
                }
            }
            Ok(())
        })();
        if let Err(e) = fold_res {
            Self::release_commit_holders_only(locks_ref.as_ref(), &locked_rows);
            return Err(e);
        }

        Ok(PreparedCohortEscrow {
            locks: locks_ref,
            locked_rows,
            wal: wal_target,
            engine: engine_ref,
            wal_arena,
        })
    }

    fn begin_cohort_in_flight(
        prepared: Option<&PreparedCohortEscrow>,
        payloads: &[CombinePayload],
    ) -> Vec<super::row_locks::OwnedInFlightTableMutationGuard> {
        let Some(p) = prepared else {
            return Vec::new();
        };
        let Some(ref locks) = p.locks else {
            return Vec::new();
        };
        let mut seen: Vec<&str> = Vec::with_capacity(4);
        for row in &p.locked_rows {
            if let Some(tbl) = payloads
                .get(row.first_ticket_idx)
                .and_then(|pl| pl.escrow.as_ref())
                .and_then(|e| e.items.get(row.first_item_idx))
                .map(|it| it.table_name.as_str())
            {
                if !seen.contains(&tbl) {
                    seen.push(tbl);
                }
            }
        }
        seen.into_iter()
            .map(|tbl| locks.begin_table_mutation_owned(tbl))
            .collect()
    }

    fn settle_prepared_cohort(mut prepared: PreparedCohortEscrow, payloads: &mut [CombinePayload], applied_ok: bool) {
        fn note_table<'a>(table_smfi: &mut Vec<(&'a str, bool)>, tbl: &'a str, ok: bool) {
            if let Some((_, existing)) = table_smfi.iter_mut().find(|(t, _)| *t == tbl) {
                *existing &= ok;
            } else {
                table_smfi.push((tbl, ok));
            }
        }

        let Some(ref locks) = prepared.locks else {
            return;
        };
        if applied_ok {
            let mut table_smfi: Vec<(&str, bool)> = Vec::with_capacity(4);
            let mut manual_batches: Option<Vec<(&str, bool, &str, Vec<(i64, i64, u64)>)>> = None;
            let mut manual_engine: Option<&Arc<super::engine::StorageEngine>> = None;
            for row in &mut prepared.locked_rows {
                let table_name = payloads
                    .get(row.first_ticket_idx)
                    .and_then(|p| p.escrow.as_ref())
                    .and_then(|e| e.items.get(row.first_item_idx))
                    .map_or("", |it| it.table_name.as_str());
                if let Some(ref engine) = prepared.engine {
                    if row.has_versioned_participant {
                        if !row.was_hot_version_ready {
                            engine
                                .snapshot_manager()
                                .note_hot_materialized_version(table_name, row.row_id);
                        }
                    } else {
                        engine
                            .snapshot_manager()
                            .clear_hot_materialized_version(table_name, row.row_id);
                    }
                    if let Some(ref upd) = row.final_update {
                        if !row.affected_manual_indexes.is_empty() {
                            if let Some(old_val) = row.patched_old_val {
                                if old_val != upd.new_val {
                                    manual_engine.get_or_insert(engine);
                                    let groups = manual_batches.get_or_insert_with(|| Vec::with_capacity(2));
                                    for idx_name in row.affected_manual_indexes.iter() {
                                        if let Some((_, _, _, items)) = groups.iter_mut().find(|(name, is_i4, _, _)| {
                                            *name == idx_name.as_str() && *is_i4 == upd.is_int4
                                        }) {
                                            items.push((old_val, upd.new_val, row.row_id));
                                        } else {
                                            let mut items = Vec::with_capacity(16);
                                            items.push((old_val, upd.new_val, row.row_id));
                                            groups.push((idx_name.as_str(), upd.is_int4, table_name, items));
                                        }
                                    }
                                }
                            }
                        }
                        let smfi_ok = Self::settle_escrow_row_smfi(
                            engine,
                            table_name,
                            row.row_id,
                            upd.col_idx,
                            upd.is_int4,
                            row.patched_old_val,
                            upd.new_val,
                            row.pre_tuple.as_ref(),
                            upd.tuple.as_deref(),
                        );
                        note_table(&mut table_smfi, table_name, smfi_ok);
                    } else {
                        engine.row_cache().invalidate(table_name, row.row_id);
                        note_table(&mut table_smfi, table_name, false);
                    }
                } else {
                    note_table(&mut table_smfi, table_name, false);
                }
            }
            if let (Some(engine), Some(groups)) = (manual_engine, manual_batches) {
                let art = engine.art_indexes();
                for (idx_name, is_int4, tbl_name, items) in groups {
                    if let Err(e) = art.update_manual_single_col_index_int_batch(idx_name, is_int4, &items) {
                        let first_rid = items.first().map_or(0, |&(_, _, rid)| rid);
                        super::engine::StorageEngine::note_index_maintenance_failure(tbl_name, first_rid, &e);
                    }
                }
            }
            for (table_name, smfi_ok) in table_smfi {
                if smfi_ok {
                    locks.note_rows_changed_escrow_smfi_tracked(table_name);
                } else {
                    locks.note_rows_changed_escrow_only(table_name);
                }
            }
            for row in prepared.locked_rows {
                locks.finish_cohort_escrow_commit(
                    row.commit_owner,
                    row.row_key,
                    row.first_claim,
                    &row.extra_claims,
                    row.final_update,
                );
            }
        } else {
            for row in prepared.locked_rows {
                locks.finish_cohort_escrow_commit(
                    row.commit_owner,
                    row.row_key,
                    row.first_claim,
                    &row.extra_claims,
                    None,
                );
            }
        }
        for payload in payloads {
            if let Some(ref mut esc) = payload.escrow {
                esc.mark_settled();
            }
        }
    }

    fn publish_single_snapshot(
        mgr: &Arc<super::time_travel::SnapshotManager>,
        meta: super::time_travel::SnapshotMetadata,
        checkpoints: &mut PendingCheckpoints,
    ) {
        let held = mgr.publish_staged_snapshots_batch_no_gc(std::slice::from_ref(&meta));
        checkpoints.record_snapshot_gc(mgr, held);
    }

    fn publish_payload_snapshots(payloads: &mut [CombinePayload], checkpoints: &mut PendingCheckpoints) {
        let mut mgr: Option<Arc<super::time_travel::SnapshotManager>> = None;
        let mut metas = Vec::new();
        let payload_count = payloads.len();
        for payload in payloads.iter_mut() {
            let Some((m, meta)) = payload.staged_snapshot.take() else {
                continue;
            };
            match &mgr {
                Some(cur) if Arc::ptr_eq(cur, &m) => metas.push(meta),
                Some(cur) => {
                    let held = cur.publish_staged_snapshots_batch_no_gc(&metas);
                    checkpoints.record_snapshot_gc(cur, held);
                    metas.clear();
                    mgr = Some(m);
                    metas.push(meta);
                }
                None => {
                    metas.reserve(payload_count);
                    mgr = Some(m);
                    metas.push(meta);
                }
            }
        }
        if let Some(cur) = mgr {
            let held = cur.publish_staged_snapshots_batch_no_gc(&metas);
            checkpoints.record_snapshot_gc(&cur, held);
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[track_caller]
    fn write_single_with_counters_and_escrow_fallback(
        &self,
        db: &DB,
        mut batch: WriteBatch,
        counters: Vec<(String, u64)>,
        wal_last_lsn: Option<u64>,
        staged_wal: Option<StagedWalRef>,
        escrow: Option<super::transaction::CohortEscrowTicket>,
        staged_snapshot: Option<(
            Arc<super::time_travel::SnapshotManager>,
            super::time_travel::SnapshotMetadata,
        )>,
        attempt: Option<&WriteAttempt>,
    ) -> Result<()> {
        let mut staged_guard = StagedWalGuard(staged_wal);
        if escrow.is_none() {
            let res = self.write_single_with_counters_fallback(db, batch, &counters, attempt);
            staged_guard.resolve(res.is_ok());
            if res.is_ok() {
                if let Some((mgr, meta)) = staged_snapshot {
                    mgr.publish_staged_snapshot(meta);
                }
            }
            return res;
        }
        let mut payloads = vec![CombinePayload {
            batch: None,
            counters,
            wal_last_lsn,
            staged_wal: staged_guard.0.take(),
            deferred_wal: None,
            deferred_inserts: None,
            escrow,
            staged_snapshot,
            defer_snapshot_write: false,
            deferred_watermarks: None,
            manual_index_update: None,
            expected_shard_gen: None,
            follower_slot: None,
        }];
        let mut checkpoints = PendingCheckpoints::default();
        let prepared = match Self::prepare_cohort_escrow(&payloads, &mut batch) {
            Ok(p) => p,
            Err(e) => {
                Self::resolve_payload_wals(&mut payloads, Vec::new(), false, &mut checkpoints);
                return Err(e);
            }
        };
        if let Some(lsn) = wal_last_lsn {
            batch.put(b"wal:last_lsn", lsn.to_le_bytes());
        }
        let mut extra_staged_wals: Vec<StagedWalRef> = Vec::new();
        if let Some(ref wal_arc) = prepared.wal {
            let op_count = prepared.locked_rows.iter().filter(|r| r.emit_wal).count();
            if op_count > 0 {
                let staged_res = wal_arc.read().stage_streaming(
                    op_count,
                    |push| {
                        for r in &prepared.locked_rows {
                            if r.emit_wal {
                                if let Some(ref raw_arc) = r.final_raw {
                                    let tbl = payloads
                                        .get(r.first_ticket_idx)
                                        .and_then(|pl| pl.escrow.as_ref())
                                        .and_then(|e| e.items.get(r.first_item_idx))
                                        .map_or("", |it| it.table_name.as_str());
                                    push(super::wal::WalOperationRef::Update {
                                        table: tbl,
                                        key: r.data_key.as_slice(),
                                        tuple: raw_arc.as_slice(),
                                    })?;
                                }
                            }
                        }
                        Ok(())
                    },
                    &mut batch,
                );
                match staged_res {
                    Ok(Some(staged)) => {
                        if let Some(hi) = staged.highest_lsn() {
                            if let Some(prev_hi) = wal_last_lsn {
                                if prev_hi > hi {
                                    batch.put(b"wal:last_lsn", prev_hi.to_le_bytes());
                                }
                            }
                        }
                        extra_staged_wals.push((Arc::clone(wal_arc), staged));
                    }
                    Ok(None) => {}
                    Err(e) => {
                        Self::abandon_prepared_escrow_before_apply(prepared);
                        Self::resolve_payload_wals(&mut payloads, extra_staged_wals, false, &mut checkpoints);
                        return Err(e);
                    }
                }
            }
        }
        let mut sorted: Vec<(&str, u64)> = payloads
            .first()
            .map_or(&[][..], |p| p.counters.as_slice())
            .iter()
            .map(|(t, v)| (t.as_str(), *v))
            .collect();
        sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));
        sorted.dedup_by(|later, earlier| {
            if later.0 == earlier.0 {
                earlier.1 = earlier.1.max(later.1);
                true
            } else {
                false
            }
        });
        let locks: Vec<_> = sorted.iter().map(|(t, _)| self.counter_lock(t)).collect();
        let _guards: Vec<_> = locks.iter().map(|l| l.lock()).collect();
        if !sorted.is_empty() {
            if let Err(e) = self.put_normalized_counters(&mut batch, &sorted) {
                Self::abandon_prepared_escrow_before_apply(prepared);
                Self::resolve_payload_wals(&mut payloads, extra_staged_wals, false, &mut checkpoints);
                return Err(e);
            }
        }
        let cohort_in_flight = Self::begin_cohort_in_flight(Some(&prepared), &payloads);
        let applied = match self.guard_sharded_fallback(&batch) {
            Ok(_shard_guard) => match attempt {
                Some(a) => self.write_observed(db, batch, None, a),
                None => self.write(db, batch, None),
            },
            Err(e) => Err(e),
        };
        drop(_guards);
        Self::resolve_payload_wals(&mut payloads, extra_staged_wals, applied.is_ok(), &mut checkpoints);
        Self::settle_prepared_cohort(prepared, &mut payloads, applied.is_ok());
        drop(cohort_in_flight);
        if applied.is_ok() {
            Self::publish_payload_snapshots(&mut payloads, &mut checkpoints);
        }
        checkpoints.tick_all();
        applied
    }

    #[track_caller]
    fn write_single_with_counters_fallback(
        &self,
        db: &DB,
        mut batch: WriteBatch,
        counters: &[(String, u64)],
        attempt: Option<&WriteAttempt>,
    ) -> Result<()> {
        let mut sorted: Vec<(&str, u64)> = counters.iter().map(|(t, v)| (t.as_str(), *v)).collect();
        sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));
        sorted.dedup_by(|later, earlier| {
            if later.0 == earlier.0 {
                earlier.1 = earlier.1.max(later.1);
                true
            } else {
                false
            }
        });
        let locks: Vec<_> = sorted.iter().map(|(t, _)| self.counter_lock(t)).collect();
        let _guards: Vec<_> = locks.iter().map(|l| l.lock()).collect();
        if !sorted.is_empty() {
            self.put_normalized_counters(&mut batch, &sorted)?;
        }
        let _shard_guard = self.guard_sharded_fallback(&batch)?;
        match attempt {
            Some(a) => self.write_observed(db, batch, None, a),
            None => self.write(db, batch, None),
        }
    }

    #[track_caller]
    fn write_inner(
        &self,
        db: &DB,
        batch: WriteBatch,
        opts: Option<&WriteOptions>,
        attempt: Option<&WriteAttempt>,
    ) -> Result<()> {
        let mut batch = batch;
        self.check_available_batch(&batch)?;
        if batch.is_empty() && !self.is_open() {
            return Ok(());
        }
        let slot = self.admit()?;
        // The writer's own keys, before the freeze hook adds the children's copies: those
        // are the parent statement's writes under its lock on the parent's table, ordered
        // against the child's own writers by the hook's locks (`storage::branch_freeze`,
        // "Lock order"), and no statement of the child's can hold that lock.
        if super::table_locks::detector_active(&self.row_lock_detector) {
            super::table_locks::check_row_batch(&batch, std::panic::Location::caller());
        }
        // Spec R5.3: a schema statement's writes are its batch's one commit.
        super::ddl_batch::check_gate_write(self, std::panic::Location::caller());
        let _pinned_shard_guard = if let Some(pinned_gen) = crate::shard::guard::pinned_checked_generation() {
            self.shard_state.get().filter(|st| st.is_sharded_node()).map(|st| {
                let guard = st.map.map_lock.read();
                (st, pinned_gen, guard)
            })
        } else {
            None
        };
        // Spec R5.6: the statement's last validation before its first durable effect
        // (refused here, nothing written), then the layout change the batch makes.
        if !batch.is_empty() {
            super::layout_epochs::at_durable_effect()?;
            if let Some(weak) = self.shard_engine.get() {
                if let Some(eng) = weak.upgrade() {
                    crate::shard::guard::verify_write_batch(&eng, &batch)?;
                    if let Some((st, pinned_gen, _)) = &_pinned_shard_guard {
                        let cur = st.map.load();
                        if cur.version == 0 || !cur.confirmed || cur.generation != *pinned_gen {
                            crate::shard::guard::verify_write_batch_slots(&eng, &batch)?;
                        }
                    }
                    if self.shard_dirty_active() {
                        crate::shard::moves::dirty_hook::append_dirty_keys_to_batch(&eng, db, &mut batch)?;
                    }
                }
            }
        }
        let (change, floors, constraints, index_definitions) = self.begin_batch_change(db, &batch)?;
        let caller_loc = std::panic::Location::caller();
        let undeclared_tables = self.undeclared_batch_tables(&batch);
        let layer3_stamp = if !undeclared_tables.is_empty() {
            self.serializable.get().map(|w| (w, self.allocate_gate_stamp(w)))
        } else {
            None
        };
        let constraint_write = constraints.map(|delta| ConstraintWrite::begin(&self.constraint_writes, delta));
        let index_definition_write =
            index_definitions.map(|delta| IndexDefinitionWrite::begin(&self.index_definition_writes, delta));
        let applied = if self.freeze_active.load(Ordering::SeqCst) {
            self.write_frozen(db, batch, opts, slot, floors, attempt)
        } else {
            let applied = self.apply(db, batch, opts, floors, attempt);
            drop(slot);
            applied
        };
        if let Some((wiring, pending)) = layer3_stamp {
            let loc_str = format!("{}:{}", caller_loc.file(), caller_loc.line());
            for (level, table) in &undeclared_tables {
                wiring.registry.write_log().publish_coarse(
                    &pending.stamp,
                    *level,
                    table,
                    Some(&loc_str),
                    wiring.registry.stats(),
                );
            }
            drop(pending);
        }
        if let Some(constraint_write) = constraint_write {
            constraint_write.finish(applied.is_ok());
        }
        if let Some(index_definition_write) = index_definition_write {
            index_definition_write.finish(applied.is_ok());
        }
        self.end_layout_change(change);
        applied
    }

    #[inline]
    pub(crate) fn shard_dirty_active(&self) -> bool {
        !crate::shard::guard::is_import_or_drop_permit_active()
            && self
                .shard_state
                .get()
                .is_some_and(|st| st.map.load().any_exporting_or_handover)
    }

    /// `DB::put` / `DB::put_opt` behind the gate.
    #[track_caller]
    pub fn put<K, V>(&self, db: &DB, key: K, value: V, opts: Option<&WriteOptions>) -> Result<()>
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        let key = key.as_ref();
        let value = value.as_ref();
        if (self.delta_ids_installed.load(Ordering::Acquire)
            && (key.starts_with(b"delta:") || key.starts_with(b"meta:delta:")))
            || (key.starts_with(b"data:") && self.shard_dirty_active())
        {
            let mut batch = WriteBatch::default();
            batch.put(key, value);
            return self.write(db, batch, opts);
        }
        self.check_available_key(key)?;
        let slot = self.admit()?;
        if super::table_locks::detector_active(&self.row_lock_detector) {
            super::table_locks::check_row_key(key, std::panic::Location::caller());
        }
        super::ddl_batch::check_gate_write(self, std::panic::Location::caller());
        // Spec R5.6: as `write`.
        super::layout_epochs::at_durable_effect()?;
        let change = self.begin_layout_change_of_key(key, Some(value));
        let caller_loc = std::panic::Location::caller();
        let point_layer3 = if !super::serializable::audit::is_write_declared() {
            self.serializable
                .get()
                .filter(|w| w.registry.should_publish())
                .and_then(|w| {
                    parse_gate_row_table(key).map(|(lvl, tbl)| (w, lvl, tbl.to_string(), self.allocate_gate_stamp(w)))
                })
        } else {
            None
        };
        // Ends when this function returns, after RocksDB has.
        let _constraint_write = touches_constraint_records(key, None)
            .then(|| ConstraintWrite::begin(&self.constraint_writes, OwnerDelta::Unknown));
        let index_definition_write = touches_index_definitions(key, None).then(|| {
            let sealed = self.constraint_records_sealed.load(Ordering::SeqCst);
            let delta = IndexDefinitionDelta::entry(key, Some(value), sealed)
                .map_or(IndexDefinitionDelta::Unknown, |entry| {
                    IndexDefinitionDelta::Known(vec![entry])
                });
            IndexDefinitionWrite::begin(&self.index_definition_writes, delta)
        });
        let sealed_point = super::tde::maybe_seal_sidecar_point(db, key, value)?;
        let value = sealed_point.as_ref();
        let applied = if self.freeze_active.load(Ordering::SeqCst) {
            let mut batch = WriteBatch::default();
            batch.put(key, value);
            self.write_frozen(db, batch, opts, slot, DeltaFloors::default(), None)
        } else {
            let applied = self.refuse_point_group(key.len(), Some(value.len())).and_then(|()| {
                // Retain the native owner and test seam. A cap refusal occurs
                // before consuming a native fault and still ends layout below.
                #[cfg(any(test, feature = "internal-tests"))]
                if FAIL_NEXT_NATIVE_WRITE_BEFORE_APPLY.with(|fail| fail.replace(false)) {
                    return Err(Error::storage(
                        "injected native write error before apply; outcome is unknown",
                    ));
                }
                let applied = if let Some(redo) = self.direct_redo.get().map(Arc::as_ref) {
                    if !redo.fits_in_ring(24usize.saturating_add(key.len()).saturating_add(value.len())) {
                        // (24 bytes cover the header, the tag and both lengths.)
                        let _oversized_guard = Self::prepare_oversized_redo_wal(redo, db)?;
                        match opts {
                            Some(opts) => Self::run_sync_write_opt(|| db.put_opt(key, value, opts)),
                            None if worker_write::applies(opts) => {
                                worker_write::put(db, key, value, None).map_err(Error::from)
                            }
                            None => db.put(key, value).map_err(Error::from),
                        }
                    } else {
                        let mut ticket = redo.admit_point_op(true, key, Some(value))?;
                        let redo_lsn = ticket.stage_point_op(true, key, Some(value))?;
                        let mem_applied = if crate::runtime_offload::in_worker_write() {
                            worker_write::put(db, key, value, Some(redo))
                        } else {
                            db.put_opt(key, value, memtable_only_batch_write_opts())
                        }
                        .map_err(Error::from);
                        drop(ticket);
                        Self::finish_redo_sync_wait(redo, Some(redo_lsn), opts.is_some(), mem_applied)
                    }
                } else {
                    match opts {
                        Some(opts) => Self::run_sync_write_opt(|| db.put_opt(key, value, opts)),
                        None if worker_write::applies(opts) => {
                            worker_write::put(db, key, value, None).map_err(Error::from)
                        }
                        None => db.put(key, value).map_err(Error::from),
                    }
                };
                #[cfg(any(test, feature = "internal-tests"))]
                let applied = if applied.is_ok() && FAIL_NEXT_NATIVE_WRITE_AFTER_APPLY.with(|fail| fail.replace(false))
                {
                    Err(Error::storage(
                        "injected native write error after apply; outcome is unknown",
                    ))
                } else {
                    applied
                };
                applied
            });
            drop(slot);
            applied
        };
        if let Some((wiring, lvl, tbl, pending)) = point_layer3 {
            let loc_str = format!("{}:{}", caller_loc.file(), caller_loc.line());
            wiring.registry.write_log().publish_coarse(
                &pending.stamp,
                lvl,
                &tbl,
                Some(&loc_str),
                wiring.registry.stats(),
            );
            drop(pending);
        }
        if let Some(index_definition_write) = index_definition_write {
            index_definition_write.finish(applied.is_ok());
        }
        self.end_layout_change(change);
        applied
    }

    /// `DB::delete` / `DB::delete_opt` behind the gate.
    #[track_caller]
    pub fn delete<K: AsRef<[u8]>>(&self, db: &DB, key: K, opts: Option<&WriteOptions>) -> Result<()> {
        let key = key.as_ref();
        if (self.delta_ids_installed.load(Ordering::Acquire)
            && (key.starts_with(b"delta:") || key.starts_with(b"meta:delta:")))
            || (key.starts_with(b"data:") && self.shard_dirty_active())
        {
            let mut batch = WriteBatch::default();
            batch.delete(key);
            return self.write(db, batch, opts);
        }
        self.check_available_key(key)?;
        let slot = self.admit()?;
        if super::table_locks::detector_active(&self.row_lock_detector) {
            super::table_locks::check_row_key(key, std::panic::Location::caller());
        }
        super::ddl_batch::check_gate_write(self, std::panic::Location::caller());
        // Spec R5.6: as `write`.
        super::layout_epochs::at_durable_effect()?;
        let change = self.begin_layout_change_of_key(key, None);
        let caller_loc = std::panic::Location::caller();
        let point_layer3 = if !super::serializable::audit::is_write_declared() {
            self.serializable
                .get()
                .filter(|w| w.registry.should_publish())
                .and_then(|w| {
                    parse_gate_row_table(key).map(|(lvl, tbl)| (w, lvl, tbl.to_string(), self.allocate_gate_stamp(w)))
                })
        } else {
            None
        };
        // Ends when this function returns, after RocksDB has.
        let _constraint_write = touches_constraint_records(key, None)
            .then(|| ConstraintWrite::begin(&self.constraint_writes, OwnerDelta::Unknown));
        let index_definition_write = touches_index_definitions(key, None).then(|| {
            let delta = IndexDefinitionDelta::entry(key, None, false).map_or(IndexDefinitionDelta::Unknown, |entry| {
                IndexDefinitionDelta::Known(vec![entry])
            });
            IndexDefinitionWrite::begin(&self.index_definition_writes, delta)
        });
        let applied = if self.freeze_active.load(Ordering::SeqCst) {
            let mut batch = WriteBatch::default();
            batch.delete(key);
            self.write_frozen(db, batch, opts, slot, DeltaFloors::default(), None)
        } else {
            let applied = self.refuse_point_group(key.len(), None).and_then(|()| {
                if let Some(redo) = self.direct_redo.get().map(Arc::as_ref) {
                    if !redo.fits_in_ring(18usize.saturating_add(key.len())) {
                        // (18 bytes cover the header, the tag and the key length.)
                        let _oversized_guard = Self::prepare_oversized_redo_wal(redo, db)?;
                        match opts {
                            Some(opts) => Self::run_sync_write_opt(|| db.delete_opt(key, opts)),
                            None if worker_write::applies(opts) => {
                                worker_write::delete(db, key, None).map_err(Error::from)
                            }
                            None => db.delete(key).map_err(Error::from),
                        }
                    } else {
                        let mut ticket = redo.admit_point_op(false, key, None)?;
                        let redo_lsn = ticket.stage_point_op(false, key, None)?;
                        let mem_applied = if crate::runtime_offload::in_worker_write() {
                            worker_write::delete(db, key, Some(redo))
                        } else {
                            db.delete_opt(key, memtable_only_batch_write_opts())
                        }
                        .map_err(Error::from);
                        drop(ticket);
                        Self::finish_redo_sync_wait(redo, Some(redo_lsn), opts.is_some(), mem_applied)
                    }
                } else {
                    match opts {
                        Some(opts) => Self::run_sync_write_opt(|| db.delete_opt(key, opts)),
                        None if worker_write::applies(opts) => worker_write::delete(db, key, None).map_err(Error::from),
                        None => db.delete(key).map_err(Error::from),
                    }
                }
            });
            drop(slot);
            applied
        };
        if let Some((wiring, lvl, tbl, pending)) = point_layer3 {
            let loc_str = format!("{}:{}", caller_loc.file(), caller_loc.line());
            wiring.registry.write_log().publish_coarse(
                &pending.stamp,
                lvl,
                &tbl,
                Some(&loc_str),
                wiring.registry.stats(),
            );
            drop(pending);
        }
        if let Some(index_definition_write) = index_definition_write {
            index_definition_write.finish(applied.is_ok());
        }
        self.end_layout_change(change);
        applied
    }
}

impl Drop for WriteGate {
    fn drop(&mut self) {
        for stripe in &self.async_combiners {
            let mut st = stripe.state.lock();
            st.shutdown = true;
            stripe.cv.notify_all();
        }
        for worker in &self.async_combiner_workers {
            if let Some(handle) = worker.0.lock().take() {
                if handle.thread().id() != std::thread::current().id() {
                    let _ = handle.join();
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn observed_owning_write_distinguishes_refusal_applied_and_unknown() {
        use super::super::write_outcome::{WriteAttempt, WriteOutcome};
        let (_dir, db) = scratch_db();
        let gate = WriteGate::open();
        let refused = WriteAttempt::default();
        let mut batch = WriteBatch::default();
        batch.put(b"proof:refused", [7; 128]);
        gate.debug_set_write_group_ceiling(Some(64));
        assert!(gate.write_observed(&db, batch, None, &refused).is_err());
        assert_eq!(refused.outcome(), WriteOutcome::NotWritten);
        assert!(db.get(b"proof:refused").unwrap().is_none());
        gate.debug_set_write_group_ceiling(None);
        let applied = WriteAttempt::default();
        let mut batch = WriteBatch::default();
        batch.put(b"proof:applied", b"yes");
        gate.write_observed(&db, batch, None, &applied).unwrap();
        assert_eq!(applied.outcome(), WriteOutcome::Applied);
        assert_eq!(db.get(b"proof:applied").unwrap().unwrap(), b"yes");
        let unknown = WriteAttempt::default();
        let mut batch = WriteBatch::default();
        batch.put(b"proof:unknown", b"actual");
        gate.debug_fail_next_native_write_after_apply();
        let error = gate.write_observed(&db, batch, None, &unknown).unwrap_err();
        assert!(error.to_string().contains("outcome is unknown"));
        assert_eq!(unknown.outcome(), WriteOutcome::Unknown);
        assert_eq!(db.get(b"proof:unknown").unwrap().unwrap(), b"actual");
    }

    #[test]
    fn a_quarantined_table_refuses_point_and_range_batches_without_blocking_other_tables() {
        let (_dir, db) = scratch_db();
        let gate = WriteGate::open();
        gate.quarantine_table("broken", "a committed image could not be decoded");
        assert!(gate.put(&db, b"data:broken:1", b"row", None).is_err());
        assert!(gate.delete(&db, b"data:broken:1", None).is_err());
        let mut point = WriteBatch::default();
        point.put(b"data:broken:2", b"row");
        assert!(gate.write(&db, point, None).is_err());
        let mut range = WriteBatch::default();
        range.delete_range(b"data:", b"data;");
        assert!(
            gate.write(&db, range, None).is_err(),
            "a C-iterator-invisible range must not bypass quarantine"
        );
        gate.put(&db, b"data:healthy:1", b"row", None).unwrap();
        assert_eq!(db.get(b"data:healthy:1").unwrap().as_deref(), Some(b"row".as_slice()));
    }

    /// A commit that stored a lower row counter than one before it is put right; where a
    /// table's keys count from is stored as written, for the name may have changed hands.
    #[test]
    fn a_restarted_numbering_may_be_stored_lower_and_a_row_counter_may_not() {
        let (_dir, db) = scratch_db();
        let gate = WriteGate::open();
        let values = Arc::new(RowCounterValues::new());
        gate.install_counter_values(Arc::clone(&values));
        for (name, kept) in [("t", 1000), ("t\0identity_base", 50), ("t\0identity_since", 50)] {
            for value in [1000, 50] {
                values.remove(name); // As a rename does.
                gate.write_with_counter_stages(&db, WriteBatch::default(), vec![(name.to_string(), value)], None, None)
                    .unwrap();
            }
            let stored = db.get(format!("counter:{name}")).unwrap().unwrap();
            assert_eq!(bincode::deserialize::<u64>(&stored).unwrap(), kept, "{name:?}");
        }
    }

    fn scratch_db() -> (tempfile::TempDir, DB) {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        let db = DB::open(&opts, dir.path()).expect("open");
        (dir, db)
    }

    /// 4.42.0 R1: inside a worker-write scope a write with the default options
    /// is tried without waiting, and one RocksDB would have stalled is made
    /// again (off the worker) and applied exactly once: to the caller it is one
    /// write. A write that names its own options, and any write outside the
    /// scope, is made as before.
    #[test]
    fn a_worker_write_that_would_stall_is_made_again_and_applied_once() {
        let (_dir, db) = scratch_db();
        let gate = WriteGate::open();
        let get = |key: &[u8]| db.get(key).unwrap();
        let stalled = WriteGate::debug_stalled_worker_writes;
        let start = stalled();

        // Outside the scope the injected stall is not even looked at.
        gate.debug_stall_next_worker_write();
        gate.put(&db, b"outside", b"1", None).unwrap();
        assert_eq!(get(b"outside").as_deref(), Some(&b"1"[..]));
        assert_eq!(stalled(), start);
        assert!(STALL_NEXT_WORKER_WRITE.with(|stall| stall.replace(false)));

        let scope = crate::runtime_offload::WorkerWrite::enter();
        // No stall: the no-wait call is the write.
        let mut batch = WriteBatch::default();
        batch.put(b"k1", b"v1");
        gate.write(&db, batch, None).unwrap();
        assert_eq!(get(b"k1").as_deref(), Some(&b"v1"[..]));
        assert_eq!(stalled(), start);

        // A stalled group: every operation of it lands, once.
        gate.debug_stall_next_worker_write();
        let mut batch = WriteBatch::default();
        batch.put(b"k2", b"v2");
        batch.delete(b"k1");
        gate.write(&db, batch, None).unwrap();
        assert_eq!(get(b"k2").as_deref(), Some(&b"v2"[..]));
        assert_eq!(get(b"k1"), None);
        assert_eq!(stalled(), start + 1);

        // The point writes take the same route.
        gate.debug_stall_next_worker_write();
        gate.put(&db, b"k3", b"v3", None).unwrap();
        assert_eq!(get(b"k3").as_deref(), Some(&b"v3"[..]));
        gate.debug_stall_next_worker_write();
        gate.delete(&db, b"k3", None).unwrap();
        assert_eq!(get(b"k3"), None);
        assert_eq!(stalled(), start + 3);

        // A write that names its own options is not tried without waiting.
        let own = WriteOptions::default();
        gate.debug_stall_next_worker_write();
        gate.put(&db, b"k4", b"v4", Some(&own)).unwrap();
        assert_eq!(get(b"k4").as_deref(), Some(&b"v4"[..]));
        assert_eq!(stalled(), start + 3);
        assert!(STALL_NEXT_WORKER_WRITE.with(|stall| stall.replace(false)));
        drop(scope);
        assert_eq!(gate.refusals(), 0);
    }

    #[test]
    fn an_open_gate_admits_every_write_and_counts_nothing() {
        let (_dir, db) = scratch_db();
        let gate = WriteGate::open();
        gate.put(&db, b"k", b"v", None).unwrap();
        let mut batch = WriteBatch::default();
        batch.put(b"b", b"1");
        gate.write(&db, batch, None).unwrap();
        gate.delete(&db, b"k", None).unwrap();
        assert!(gate.check().is_ok());
        assert_eq!(db.get(b"k").unwrap(), None);
        assert_eq!(db.get(b"b").unwrap().as_deref(), Some(b"1".as_slice()));
        assert_eq!(gate.refusals(), 0);
        assert_eq!(gate.mode(), GateMode::Open);
        assert!(!gate.is_fenced());
        assert!(
            gate.wait_for_writes(Duration::ZERO),
            "nothing is in flight after the calls returned"
        );
    }

    #[test]
    fn a_closed_gate_refuses_before_rocksdb_sees_the_write() {
        let (_dir, db) = scratch_db();
        db.put(b"present", b"before").unwrap();
        let sequence = db.latest_sequence_number();
        let gate = WriteGate::closed("physical snapshot");

        let error = gate.put(&db, b"k", b"v", None).unwrap_err().to_string();
        assert!(error.contains("write refused on a physical snapshot"), "{error}");
        let mut batch = WriteBatch::default();
        batch.delete(b"present");
        assert!(gate.write(&db, batch, None).is_err());
        assert!(gate.delete(&db, b"present", None).is_err());
        assert!(gate.check().is_err());

        assert_eq!(gate.refusals(), 4);
        assert_eq!(db.latest_sequence_number(), sequence);
        assert_eq!(db.get(b"present").unwrap().as_deref(), Some(b"before".as_slice()));
        assert_eq!(db.get(b"k").unwrap(), None);
        assert!(
            gate.wait_for_writes(Duration::ZERO),
            "a refused write leaves nothing in flight"
        );
    }

    #[test]
    fn asking_and_empty_batches_are_not_refusals() {
        let (_dir, db) = scratch_db();
        let sequence = db.latest_sequence_number();
        let gate = WriteGate::closed("read-only open");
        assert!(!gate.is_open());
        gate.write(&db, WriteBatch::default(), None).unwrap();
        assert_eq!(gate.refusals(), 0);
        assert_eq!(db.latest_sequence_number(), sequence);
    }

    /// Spec P5.1 §8: a fence makes `check()` fail with the fence's own text,
    /// closes `is_open()`, counts every refused write, is idempotent (the
    /// first reason stays), and refuses before RocksDB sees anything.
    #[test]
    fn a_fence_refuses_every_later_write_with_its_reason_and_is_idempotent() {
        let (_dir, db) = scratch_db();
        let gate = WriteGate::open();
        gate.put(&db, b"before", b"1", None).unwrap();
        let sequence = db.latest_sequence_number();
        let reason = format!(
            "{}: at 2026-10-24T00:00:00Z by epoch 2 (a standby was promoted)",
            crate::error::PRIMARY_FENCED_WRITE_REFUSED
        );
        assert!(gate.fence(reason.clone()), "the first fence raises it");
        assert!(!gate.fence("another reason"), "a second fence changes nothing");
        assert!(gate.is_fenced());
        assert!(!gate.is_open());
        assert_eq!(
            gate.mode(),
            GateMode::Open,
            "the open mode is unchanged; the fence is a state of its own"
        );
        assert_eq!(gate.fence_reason().as_deref(), Some(reason.as_str()));

        let error = gate.check().unwrap_err();
        assert!(error.is_primary_fenced_write_refusal(), "{error:?}");
        assert!(error.to_string().contains(&reason), "{error}");
        assert!(gate.put(&db, b"k", b"v", None).is_err());
        let mut batch = WriteBatch::default();
        batch.put(b"b", b"1");
        assert!(gate.write(&db, batch, None).is_err());
        assert!(gate.delete(&db, b"before", None).is_err());
        // An empty batch is still not an attempt to write.
        gate.write(&db, WriteBatch::default(), None).unwrap();
        assert_eq!(gate.refusals(), 4);
        assert_eq!(
            db.latest_sequence_number(),
            sequence,
            "nothing reached RocksDB after the fence"
        );
        assert!(gate.wait_for_writes(Duration::ZERO));
    }

    /// Spec R5 decision 6: a group above the ceiling is refused, 54000, and nothing
    /// reaches RocksDB; one at the ceiling goes through.
    #[test]
    fn a_group_above_the_ceiling_is_refused_before_rocksdb_sees_it() {
        let (_dir, db) = scratch_db();
        let gate = WriteGate::open();
        let mut small = WriteBatch::default();
        small.put(b"k", b"v");
        gate.debug_set_write_group_ceiling(Some(small.size_in_bytes()));
        gate.write(&db, small, None).unwrap();
        let sequence = db.latest_sequence_number();
        let mut large = WriteBatch::default();
        large.put(b"k2", vec![7_u8; 64]);
        let refused = gate.write(&db, large, None).unwrap_err().to_string();
        assert!(
            refused.contains(crate::error::BRANCH_MATERIALIZE_TOO_LARGE_MARKER),
            "{refused}"
        );
        assert_eq!(db.latest_sequence_number(), sequence, "nothing reached RocksDB");
        assert_eq!(db.get(b"k2").unwrap(), None);
        gate.debug_set_write_group_ceiling(None);
        let mut again = WriteBatch::default();
        again.put(b"k2", vec![7_u8; 64]);
        gate.write(&db, again, None).unwrap();
        assert!(
            gate.wait_for_writes(Duration::ZERO),
            "a refused write leaves nothing in flight"
        );
    }

    /// The fence waits for a write that was past the gate when it was raised
    /// (module documentation, "Fencing").
    #[test]
    fn the_fence_waits_for_a_write_already_past_the_gate() {
        let gate = WriteGate::open();
        let slot = gate.admit().unwrap();
        assert!(gate.fence(crate::error::PRIMARY_FENCED_WRITE_REFUSED));
        assert!(
            !gate.wait_for_writes(Duration::from_millis(20)),
            "the admitted write is still in flight"
        );
        assert!(gate.admit().is_err(), "a write after the fence is refused");
        drop(slot);
        assert!(gate.wait_for_writes(Duration::from_secs(1)));
    }

    #[test]
    fn scratch_buffer_shrinks_above_high_water() {
        let mut buf = Vec::with_capacity(512 * 1024);
        buf.resize(400 * 1024, 1u8);
        buf.clear();
        worker_write::shrink_scratch_if_oversized(&mut buf);
        assert!(buf.capacity() <= worker_write::SCRATCH_RETAIN);
    }
}

#[cfg(test)]
#[path = "point_write_cap_tests.rs"]
mod point_write_cap_tests;
