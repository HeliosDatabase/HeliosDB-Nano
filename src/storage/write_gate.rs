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
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use rocksdb::{WriteBatch, WriteBatchIterator, WriteOptions, DB};

use super::branch_freeze::BranchFreeze;
use super::write_outcome::WriteAttempt;

const MAX_COMBINED_COHORT_BATCHES: usize = 64;

enum CombineSlotState {
    Pending,
    ElectedLeader,
    Done {
        result: std::result::Result<(), String>,
        started: bool,
        succeeded: bool,
    },
}

struct CombineTicket {
    batch: WriteBatch,
    counters: Vec<(String, u64)>,
    wal_last_lsn: Option<u64>,
    slot: Arc<(parking_lot::Mutex<CombineSlotState>, parking_lot::Condvar)>,
}

struct CombinerInner {
    busy: bool,
    queue: VecDeque<CombineTicket>,
}

struct UnsyncedBatchCombiner {
    state: parking_lot::Mutex<CombinerInner>,
}

impl Default for UnsyncedBatchCombiner {
    fn default() -> Self {
        Self {
            state: parking_lot::Mutex::new(CombinerInner {
                busy: false,
                queue: VecDeque::new(),
            }),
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
            let mut g = slot.0.lock();
            if matches!(*g, CombineSlotState::Pending) {
                *g = CombineSlotState::ElectedLeader;
                slot.1.notify_one();
            }
        } else {
            inner.busy = false;
        }
    }
}

struct CombinerLeaderGuard<'a>(&'a UnsyncedBatchCombiner);

impl Drop for CombinerLeaderGuard<'_> {
    fn drop(&mut self) {
        self.0.finish_leader_turn();
    }
}

/// SAFETY (local invariant): `WriteBatch` wraps an owned RocksDB `WriteBatch` handle
/// moved exclusively between threads synchronized by the combiner mutex/condvar.
unsafe impl Send for CombineTicket {}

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
/// A write that names its own options (memory-only, or synchronous) is made as
/// before: the statements that stay on the worker are not chosen on a store
/// that needs them (`EmbeddedDatabase::worker_write_candidate`).
mod worker_write {
    use super::{AtomicU64, OnceLock, Ordering, WriteBatch, WriteOptions, DB};

    /// The default write options with `no_slowdown`.
    static NO_WAIT: OnceLock<WriteOptions> = OnceLock::new();
    /// Writes RocksDB refused to make without waiting, and that were made again
    /// off the worker. A diagnostic and a test surface.
    static STALLED: AtomicU64 = AtomicU64::new(0);

    fn no_wait() -> &'static WriteOptions {
        NO_WAIT.get_or_init(|| {
            let mut options = WriteOptions::default();
            options.set_no_slowdown(true);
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

    /// Run `first` (the write with [`no_wait`]) and, when RocksDB would have
    /// had to wait, `again` (the same write with the default options) off the
    /// worker.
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
        crate::runtime_offload::off_worker(again)
    }

    /// `DB::write` of a statement's group, in a worker-write scope.
    pub(super) fn write(db: &DB, batch: WriteBatch) -> Result<(), rocksdb::Error> {
        // `DB::write_opt` consumes the batch; its bytes are what a second call needs.
        let bytes = batch.data().to_vec();
        first_then_off_worker(
            |no_wait| db.write_opt(batch, no_wait),
            || db.write(WriteBatch::from_data(&bytes)),
        )
    }

    /// `DB::put`, in a worker-write scope.
    pub(super) fn put(db: &DB, key: &[u8], value: &[u8]) -> Result<(), rocksdb::Error> {
        first_then_off_worker(|no_wait| db.put_opt(key, value, no_wait), || db.put(key, value))
    }

    /// `DB::delete`, in a worker-write scope.
    pub(super) fn delete(db: &DB, key: &[u8]) -> Result<(), rocksdb::Error> {
        first_then_off_worker(|no_wait| db.delete_opt(key, no_wait), || db.delete(key))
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
    /// The engine's allocation high-water map, shared with its transactions.
    counter_values: OnceLock<Arc<RowCounterValues>>,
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
    /// Clean-room leader-follower batch combiner for contended unsynced commits.
    combiner: UnsyncedBatchCombiner,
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
            counter_values: OnceLock::new(),
            delta_id: AtomicU64::new(0),
            delta_ids_installed: AtomicBool::new(false),
            delta_floor_locks: std::array::from_fn(|_| parking_lot::Mutex::new(())),
            constraint_writes: ConstraintWrites::default(),
            index_definition_writes: IndexDefinitionWrites::default(),
            constraint_records_sealed: AtomicBool::new(false),
            serializable: OnceLock::new(),
            shard_state: OnceLock::new(),
            shard_engine: OnceLock::new(),
            combiner: UnsyncedBatchCombiner::default(),
        })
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

    /// Call under the counter lock, before staging its bytes and logical entry.
    /// Raising allocation state on a failed write only leaves harmless ID gaps.
    /// A standalone Transaction without an engine map reads its durable counter.
    pub(crate) fn raise_counter_high_water(&self, table: &str, minimum: u64) -> Option<u64> {
        self.counter_values.get().map(|values| {
            let value = values.entry(table.to_owned()).or_insert_with(|| AtomicU64::new(0));
            value.fetch_max(minimum, Ordering::AcqRel).max(minimum)
        })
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
        if let Some(attempt) = attempt {
            attempt.native_started();
        }
        #[cfg(any(test, feature = "internal-tests"))]
        if FAIL_NEXT_NATIVE_WRITE_BEFORE_APPLY.with(|fail| fail.replace(false)) {
            return Err(Error::storage(
                "injected native write error before apply; outcome is unknown",
            ));
        }
        let applied = match opts {
            Some(opts) => db.write_opt(batch, opts),
            // 4.42.0 R1: on the async worker, never a stalled wait (`worker_write`).
            None if worker_write::applies(opts) => worker_write::write(db, batch),
            None => db.write(batch),
        }
        .map_err(Error::from);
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
        drop(work);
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

    fn put_normalized_counters(&self, batch: &mut WriteBatch, sorted: &[(&str, u64)]) -> Result<()> {
        let mut key_buf = String::with_capacity(64);
        let mut val_buf = [0u8; 8];
        for (table, staged) in sorted {
            let current = self.raise_counter_high_water(table, *staged).unwrap_or(*staged);
            key_buf.clear();
            key_buf.push_str("counter:");
            key_buf.push_str(table);
            bincode::serialize_into(val_buf.as_mut_slice(), &current)
                .map_err(|e| Error::storage(format!("Failed to serialize row counter: {e}")))?;
            batch.put(key_buf.as_bytes(), val_buf);
        }
        Ok(())
    }

    /// Execute an unsynced commit batch with optional `counter:` stages through
    /// the clean-room leader-follower combiner when contended (collapsing `N`
    /// concurrent RocksDB WAL writes + sorted `counter_locks` holds into `1`),
    /// and running zero-copy directly when uncontended.
    #[track_caller]
    pub(crate) fn write_with_counter_stages(
        &self,
        db: &DB,
        mut batch: WriteBatch,
        counters: Vec<(String, u64)>,
        wal_last_lsn: Option<u64>,
        attempt: Option<&WriteAttempt>,
    ) -> Result<()> {
        let has_counter_values = self.counter_values.get().is_some();
        #[cfg(any(test, feature = "internal-tests"))]
        let fault_armed = FAIL_NEXT_NATIVE_WRITE_BEFORE_APPLY.with(|f| f.get())
            || FAIL_NEXT_NATIVE_WRITE_AFTER_APPLY.with(|f| f.get())
            || STALL_NEXT_WORKER_WRITE.with(|f| f.get());
        #[cfg(not(any(test, feature = "internal-tests")))]
        let fault_armed = false;

        if !has_counter_values
            || fault_armed
            || self.has_unavailable_tables.load(Ordering::Acquire)
            || self.freeze_active.load(Ordering::SeqCst)
            || self.shard_dirty_active()
            || !Self::batch_is_combinable_cf0(&batch)
        {
            return self.write_single_with_counters_fallback(db, batch, &counters, attempt);
        }

        self.check_available_batch(&batch)?;
        if batch.is_empty() && counters.is_empty() && !self.is_open() {
            return Ok(());
        }
        let slot = self.admit()?;
        if super::table_locks::detector_active(&self.row_lock_detector) {
            super::table_locks::check_row_batch(&batch, std::panic::Location::caller());
        }
        super::ddl_batch::check_gate_write(self, std::panic::Location::caller());
        if !batch.is_empty() || !counters.is_empty() {
            super::layout_epochs::at_durable_effect()?;
            if let Some(weak) = self.shard_engine.get() {
                if let Some(eng) = weak.upgrade() {
                    crate::shard::guard::verify_write_batch(&eng, &batch)?;
                }
            }
        }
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
            return self.write_single_with_counters_fallback(db, batch, &counters, attempt);
        }

        let my_slot = {
            let mut inner = self.combiner.state.lock();
            if !inner.busy {
                inner.busy = true;
                drop(inner);
                let _leader_guard = CombinerLeaderGuard(&self.combiner);
                let applied = self.apply_single_with_counters(db, &mut batch, &counters, attempt);
                drop(slot);
                self.end_layout_change(change);
                return applied;
            }
            let wait_slot = Arc::new((
                parking_lot::Mutex::new(CombineSlotState::Pending),
                parking_lot::Condvar::new(),
            ));
            inner.queue.push_back(CombineTicket {
                batch,
                counters,
                wal_last_lsn,
                slot: Arc::clone(&wait_slot),
            });
            wait_slot
        };

        crate::runtime_offload::off_worker(|| {
            let mut g = my_slot.0.lock();
            while matches!(*g, CombineSlotState::Pending) {
                my_slot.1.wait(&mut g);
            }
        });

        let state = std::mem::replace(&mut *my_slot.0.lock(), CombineSlotState::Pending);
        match state {
            CombineSlotState::Done {
                result,
                started,
                succeeded,
            } => {
                if let Some(attempt) = attempt {
                    if started {
                        attempt.native_started();
                    }
                    if succeeded {
                        attempt.native_succeeded();
                    }
                }
                drop(slot);
                self.end_layout_change(change);
                result.map_err(Error::storage)
            }
            CombineSlotState::ElectedLeader => {
                let _leader_guard = CombinerLeaderGuard(&self.combiner);
                let applied = self.run_elected_combiner_cohort(db, &my_slot, attempt);
                drop(slot);
                self.end_layout_change(change);
                applied
            }
            CombineSlotState::Pending => {
                drop(slot);
                self.end_layout_change(change);
                Err(Error::internal("combiner wakeup left ticket pending"))
            }
        }
    }

    fn apply_single_with_counters(
        &self,
        db: &DB,
        batch: &mut WriteBatch,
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
            self.put_normalized_counters(batch, &sorted)?;
        }
        let moved = std::mem::take(batch);
        self.apply(db, moved, None, DeltaFloors::default(), attempt)
    }

    fn run_elected_combiner_cohort(
        &self,
        db: &DB,
        leader_slot: &Arc<(parking_lot::Mutex<CombineSlotState>, parking_lot::Condvar)>,
        leader_attempt: Option<&WriteAttempt>,
    ) -> Result<()> {
        let combine_limit = self.write_group_ceiling().saturating_div(2).max(65_536);
        let mut cohort = Vec::with_capacity(MAX_COMBINED_COHORT_BATCHES);
        let mut total_bytes = 0usize;
        {
            let mut inner = self.combiner.state.lock();
            while cohort.len() < MAX_COMBINED_COHORT_BATCHES {
                let Some(next) = inner.queue.pop_front() else {
                    break;
                };
                let ticket_bytes = next.batch.size_in_bytes();
                if !cohort.is_empty() && total_bytes.saturating_add(ticket_bytes) > combine_limit {
                    inner.queue.push_front(next);
                    break;
                }
                total_bytes = total_bytes.saturating_add(ticket_bytes);
                cohort.push(next);
            }
        }
        if cohort.is_empty() {
            return Err(Error::internal("elected combiner leader found empty cohort"));
        }
        if cohort.len() == 1 {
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
            let applied = self.apply_single_with_counters(db, &mut only.batch, &only.counters, attempt_ref);
            if !is_leader {
                let outcome = combined_attempt.outcome();
                let started = outcome != super::write_outcome::WriteOutcome::NotWritten;
                let succeeded = outcome == super::write_outcome::WriteOutcome::Applied;
                let mut g = only.slot.0.lock();
                *g = CombineSlotState::Done {
                    result: match &applied {
                        Ok(()) => Ok(()),
                        Err(e) => Err(e.to_string()),
                    },
                    started,
                    succeeded,
                };
                only.slot.1.notify_one();
            }
            return applied;
        }

        let _ = total_bytes;
        let mut combined = WriteBatch::default();
        let mut counter_max: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
        let max_lsn = cohort.iter().filter_map(|ticket| ticket.wal_last_lsn).max();
        let mut followers: Vec<Arc<(parking_lot::Mutex<CombineSlotState>, parking_lot::Condvar)>> =
            Vec::with_capacity(cohort.len());

        for ticket in &cohort {
            if !Arc::ptr_eq(&ticket.slot, leader_slot) {
                followers.push(Arc::clone(&ticket.slot));
            }
            for (table, staged) in &ticket.counters {
                let entry = counter_max.entry(table.clone()).or_insert(*staged);
                if *staged > *entry {
                    *entry = *staged;
                }
            }
            let _ = super::layout_epochs::walk_batch_keys(ticket.batch.data(), |op| match op {
                super::layout_epochs::BatchKey::Put(k, v) => {
                    if max_lsn.is_none() || k != b"wal:last_lsn" {
                        combined.put(k, v);
                    }
                }
                super::layout_epochs::BatchKey::Delete(k) => {
                    combined.delete(k);
                }
                super::layout_epochs::BatchKey::Merge(_) | super::layout_epochs::BatchKey::Range(_, _) => {}
            });
        }

        let locks: Vec<_> = counter_max.keys().map(|t| self.counter_lock(t)).collect();
        let guards: Vec<_> = locks.iter().map(|l| l.lock()).collect();
        if !counter_max.is_empty() {
            let mut key_buf = String::with_capacity(64);
            let mut val_buf = [0u8; 8];
            for (table, staged) in &counter_max {
                let current = self.raise_counter_high_water(table, *staged).unwrap_or(*staged);
                key_buf.clear();
                key_buf.push_str("counter:");
                key_buf.push_str(table);
                if let Err(e) = bincode::serialize_into(val_buf.as_mut_slice(), &current)
                    .map_err(|e| Error::storage(format!("Failed to serialize row counter: {e}")))
                {
                    drop(guards);
                    let msg = e.to_string();
                    for slot in followers {
                        let mut g = slot.0.lock();
                        *g = CombineSlotState::Done {
                            result: Err(msg.clone()),
                            started: false,
                            succeeded: false,
                        };
                        slot.1.notify_one();
                    }
                    return Err(e);
                }
                combined.put(key_buf.as_bytes(), val_buf);
            }
        }
        if let Some(lsn) = max_lsn {
            combined.put(b"wal:last_lsn", lsn.to_le_bytes());
        }

        let cohort_attempt = WriteAttempt::default();
        let applied = self.apply(db, combined, None, DeltaFloors::default(), Some(&cohort_attempt));
        drop(guards);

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
        for slot in followers {
            let mut g = slot.0.lock();
            *g = CombineSlotState::Done {
                result: follower_result.clone(),
                started,
                succeeded,
            };
            slot.1.notify_one();
        }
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
        // Spec R5.6: the statement's last validation before its first durable effect
        // (refused here, nothing written), then the layout change the batch makes.
        if !batch.is_empty() {
            super::layout_epochs::at_durable_effect()?;
            if let Some(weak) = self.shard_engine.get() {
                if let Some(eng) = weak.upgrade() {
                    crate::shard::guard::verify_write_batch(&eng, &batch)?;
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
    fn shard_dirty_active(&self) -> bool {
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
                let applied = match opts {
                    Some(opts) => db.put_opt(key, value, opts),
                    None if worker_write::applies(opts) => worker_write::put(db, key, value),
                    None => db.put(key, value),
                }
                .map_err(Error::from);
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
                match opts {
                    Some(opts) => db.delete_opt(key, opts),
                    None if worker_write::applies(opts) => worker_write::delete(db, key),
                    None => db.delete(key),
                }
                .map_err(Error::from)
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
}

#[cfg(test)]
#[path = "point_write_cap_tests.rs"]
mod point_write_cap_tests;
