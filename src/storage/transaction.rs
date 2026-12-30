//! Transaction implementation
//!
//! Basic 2PL (Two-Phase Locking) with standard MVCC snapshot isolation.
//! Optimized with lock-free concurrent data structures for improved performance.
//!
//! v3.1.0: Enhanced with session-aware locking and isolation level support

use super::conflict::WriteConflictRegistry;
use super::dirty_tracker::DirtyTracker;
use super::lock_manager::{LockGuard, LockManager, LockType};
use super::store_view::StoreView;
use super::tde;
use super::time_travel::SnapshotManager;
use super::wal::WalOperationRef;
use super::write_gate::WriteGate;
use super::{Key, Snapshot, SnapshotId, WalOperation, WriteAheadLog};
use crate::crypto::KeyManager;
use crate::session::{IsolationLevel, SessionId};
use crate::{Error, Result, Tuple};
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rocksdb::{WriteOptions, DB};
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use tracing::{debug, trace, warn};

/// Spec R5.4 (review F13): the most copies of one staged row a commit's group holds:
/// the row, its version and its logical-WAL operation (`Transaction::write_group_copies`).
const MAX_GROUP_COPIES: usize = 3;

/// THE process-global transaction-id counter. ONE atomic, shared by EVERY
/// `Transaction` constructor in this module.
///
/// sprinter 1b7141f517ce: this used to be TWO function-local statics — one
/// inside [`Transaction::new`] (the embedded/global-slot path) and one inside
/// [`Transaction::new_with_session`] (the per-session path) — each starting at
/// 1. The very first embedded transaction and the very first session
/// transaction in a process therefore both got `transaction_id = 1`, and every
/// consumer that keys on this id treats them as ONE transaction:
///
/// * [`super::lock_manager::LockManager`] grants re-entrant access to the sole
///   holder BY ID (`LockEntry::can_acquire`), so a session transaction could
///   take a write lock a live embedded transaction was already holding;
/// * the deadlock wait-for graph and every `txn_id = …` diagnostic conflate the
///   two.
///
/// NEVER reintroduce a per-constructor counter. Any new constructor must draw
/// from this static.
static TXN_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

#[cfg(feature = "internal-tests")]
thread_local! {
    static FAIL_NEXT_APPLIED_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static NEXT_AFTER_COMMIT_BARRIER: std::cell::RefCell<Option<Box<dyn FnOnce() + Send>>> = std::cell::RefCell::new(None);
    static NEXT_AFTER_NATIVE_TRANSACTION_WRITE: std::cell::RefCell<Option<Box<dyn FnOnce() + Send>>> = std::cell::RefCell::new(None);
}

#[cfg(feature = "internal-tests")]
pub fn debug_fail_next_applied_commit() {
    FAIL_NEXT_APPLIED_COMMIT.with(|fail| fail.set(true));
}

#[cfg(feature = "internal-tests")]
pub fn debug_next_after_commit_barrier(hook: impl FnOnce() + Send + 'static) {
    NEXT_AFTER_COMMIT_BARRIER.with(|next| *next.borrow_mut() = Some(Box::new(hook)));
}

#[cfg(feature = "internal-tests")]
pub fn debug_next_after_native_transaction_write(hook: impl FnOnce() + Send + 'static) {
    NEXT_AFTER_NATIVE_TRANSACTION_WRITE.with(|next| *next.borrow_mut() = Some(Box::new(hook)));
}

/// `Transaction::announced`: the commit timestamp is not announced, announced in the
/// conflict registry's ledger (write-set commits), or in its INSERT-only ledger.
const ANNOUNCED_NONE: u8 = 0;
const ANNOUNCED_WRITES: u8 = 1;
const ANNOUNCED_INSERTS: u8 = 2;

/// One-shot test hook that runs on the committing thread after a row-writing commit
/// has taken its commit timestamp and before its write is applied. The argument names
/// the funnel (`"transaction"`, `"fast_batch"`) and the timestamp. Process-wide: a
/// caller arms it only while no other commit can run. Costs one relaxed load per
/// commit while disarmed.
type CommitStampHook = Box<dyn FnOnce(&'static str, u64) + Send>;
static COMMIT_STAMP_HOOK_ARMED: AtomicBool = AtomicBool::new(false);
static COMMIT_STAMP_HOOK: parking_lot::Mutex<Option<CommitStampHook>> = parking_lot::Mutex::new(None);

#[doc(hidden)]
pub fn debug_next_commit_stamped(hook: impl FnOnce(&'static str, u64) + Send + 'static) {
    *COMMIT_STAMP_HOOK.lock() = Some(Box::new(hook));
    COMMIT_STAMP_HOOK_ARMED.store(true, Ordering::Release);
}

#[inline]
pub fn run_commit_stamp_hook(site: &'static str, commit_ts: u64) {
    if !COMMIT_STAMP_HOOK_ARMED.load(Ordering::Relaxed) {
        return;
    }
    let hook = COMMIT_STAMP_HOOK.lock().take();
    COMMIT_STAMP_HOOK_ARMED.store(false, Ordering::Release);
    if let Some(hook) = hook {
        hook(site, commit_ts);
    }
}

/// Reuse one callback queue and lock for success publication and cache fences.
/// An attempted-write fence must also run when a failed write may have applied.
enum AfterWriteHook {
    Committed(Box<dyn FnOnce() + Send>),
    Attempted(Box<dyn FnOnce() + Send>),
}

/// Transaction state
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionState {
    /// Active (can read/write)
    Active,
    /// Committed
    Committed,
    /// Aborted
    Aborted,
}

impl TransactionState {
    /// Convert state to u8 for atomic storage
    const fn to_u8(self) -> u8 {
        match self {
            Self::Active => 0,
            Self::Committed => 1,
            Self::Aborted => 2,
        }
    }

    /// Convert u8 to state
    const fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Active,
            1 => Self::Committed,
            _ => Self::Aborted,
        }
    }
}

/// Transaction
///
/// Provides ACID guarantees using standard snapshot isolation.
///
/// Optimized with lock-free data structures:
/// - DashMap for concurrent write_set access without mutex contention
/// - AtomicU8 for lock-free state checking
/// This significantly reduces lock contention on the read path.
///
/// v3.1.0 enhancements:
/// - Session-aware transactions with isolation levels
/// - Lock manager integration for deadlock detection
/// - Dirty state tracking for dump operations
pub struct Transaction {
    /// Database handle. Commit writes it only through `gate`.
    db: Arc<DB>,
    /// The write gate of the engine that owns `db`: a transaction opened on a
    /// handle that may not write commits nothing.
    gate: Arc<WriteGate>,
    /// Snapshot for reads
    snapshot: Snapshot,
    /// Snapshot timestamp (read timestamp for MVCC). Atomic because a statement that
    /// waited for a table lock moves it with no exclusive hold of the transaction
    /// ([`Self::refresh_statement_snapshot`]).
    snapshot_ts: AtomicU64,
    /// Spec R5.1: the engine's schema generation read before `snapshot_ts` was taken.
    /// A statement whose locks it finds moved knows a schema statement or a merge
    /// ended since the snapshot, whose rows the snapshot does not see.
    snapshot_generation: AtomicU64,
    /// Unique transaction ID for locking and tracking
    transaction_id: u64,
    /// Snapshot manager for versioned reads
    snapshot_manager: Arc<SnapshotManager>,
    /// On a physical standby, the store this transaction reads in place of versions at
    /// `snapshot_ts` ([`Self::store_view`]); always `None` elsewhere.
    store_view: parking_lot::Mutex<Option<Arc<StoreView>>>,
    /// Write set (buffered writes) - lazily initializes DashMap only when non-escrow writes occur
    write_set: LazyWriteSet,
    /// Lock-free flag recording whether `write_set` has any entries so read-only /
    /// escrow-only / insert_log-only transactions skip scanning `DashMap` shards.
    write_set_nonempty: AtomicBool,
    /// Pre-update committed `data:` images captured during in-transaction row-locked reads,
    /// avoiding a duplicate RocksDB read during `stage_row_pre_history_with_image` at commit.
    pre_images: OnceLock<DashMap<Key, Vec<u8>>>,
    /// Append-only data-row inserts staged by SQL fast paths.
    ///
    /// Large explicit-transaction INSERT loops are single-writer in the embedded
    /// API and do not need per-row DashMap hashing. Updates/deletes still go to
    /// `write_set`; if both contain the same key, `write_set` is the final value.
    insert_log: RwLock<Vec<(Key, Vec<u8>)>>,
    /// Which in-flight ledger this transaction's commit timestamp was announced in
    /// (`ANNOUNCED_*`), so that every exit of the commit retires it there.
    announced: AtomicU8,
    /// Ring sequence returned by `begin_commit_with_seq` / `begin_insert_commit_with_seq`
    /// (`u64::MAX` when absent) for `O(1)` cross-thread completion.
    announced_seq: AtomicU64,
    /// Latest row-counter values staged by fast transactional inserts.
    ///
    /// Only the final counter value per table needs to be persisted at commit,
    /// so keeping it out of `write_set` avoids a redundant DashMap overwrite on
    /// every inserted row in large explicit transactions.
    row_counter_stages: RwLock<std::collections::HashMap<String, u64>>,
    /// R2.3: tables touched by this transaction's staged writes (parsed from
    /// `data:{table}:{row_id}` keys in `put`/`put_insert_fast`/`delete`, plus
    /// `stage_row_counter` tables). Lets the executor answer
    /// [`has_writes_for_table`](Self::has_writes_for_table) in O(1) instead of
    /// scanning `write_set`/`insert_log` on every SELECT gate check.
    ///
    /// Deliberately monotonic: ROLLBACK TO SAVEPOINT does not shrink it. An
    /// over-approximation only keeps a table on the slow (write-set-merging)
    /// read path, which is always correct.
    written_tables: TxnSet,
    /// R2.3: set when a staged write's key is not a parseable `data:` key
    /// (e.g. raw `counter:`/meta keys via `put`). From then on
    /// `has_writes_for_table` answers `true` for every table — conservative,
    /// keeps all reads on the slow path.
    has_unattributed_writes: AtomicBool,
    /// Transaction state - uses AtomicU8 for lock-free state checking
    state: AtomicU8,
    /// Session ID (for multi-user support)
    session_id: Option<SessionId>,
    /// Isolation level for this transaction
    isolation_level: IsolationLevel,
    /// Lock manager for concurrency control
    lock_manager: Option<Arc<LockManager>>,
    /// Acquired locks (RAII guards for automatic release)
    acquired_locks: RwLock<Vec<LockGuard>>,
    /// Dirty tracker for dump operations
    dirty_tracker: Option<Arc<DirtyTracker>>,
    /// Whether to emit MVCC version-history keys (`v:` / `v_idx:`) at commit.
    /// Mirrors `StorageConfig::time_travel_enabled`. When false, commit writes
    /// only the `data:` key per row (no version value + index, no double
    /// serialization) — for read-committed workloads that don't need
    /// AS OF / snapshot-history reads.
    versioning_enabled: bool,
    /// Whether RocksDB's own WAL should be used for the final WriteBatch.
    /// Disabled only for `memory_only` databases, where durability is not a
    /// contract and the temporary RocksDB directory is discarded on close.
    rocksdb_wal_enabled: bool,
    /// LOGICAL WAL handle for commit-time replication of this transaction's
    /// writes (ROADMAP_V5.md §1.8). Distinct from `rocksdb_wal_enabled` above,
    /// which is RocksDB's *physical* WAL: this one is the logical stream HA
    /// standbys and CDC consume. Explicit and session transactions suppress
    /// the per-statement `log_data_*` calls (`skip_fast_paths`) and this
    /// function writes straight to RocksDB, so COMMIT is the only point where
    /// their writes can reach that stream at all.
    ///
    /// `None` for every transaction from
    /// `StorageEngine::begin_autocommit_transaction` — that path already logs
    /// each statement as it executes, so wiring it here would double-log. See
    /// `set_wal`'s doc comment for that hazard.
    wal: Option<Arc<RwLock<WriteAheadLog>>>,
    /// Whether the commit-time logical-WAL batch (see `wal`) is fsynced.
    /// Mirrors `StorageConfig::logical_wal_per_statement`; default `false`,
    /// the same nosync-by-default rationale autocommit already uses (P0#2) —
    /// durability for these rows comes from this commit's own RocksDB batch,
    /// and the nosync arm still broadcasts.
    logical_wal_sync: bool,
    dml_logical_wal_enabled: bool,
    /// Log used ONLY to write the operations an autocommit statement buffered in its
    /// statement-capture frame, atomically with this transaction's data. Distinct from
    /// `wal`, which also derives operations from the write set (double-logging hazard).
    statement_wal: Option<Arc<RwLock<WriteAheadLog>>>,
    /// Spec R1 §4 (sprinter e21903322db7): logical-WAL operations a
    /// statement of this transaction asked to be logged WITH its commit
    /// ([`Self::log_on_commit`]) — a transactional TRUNCATE, whose entry an
    /// immediate append wrote even when the transaction then rolled back.
    /// Dropped with a rollback; cut back by `ROLLBACK TO SAVEPOINT`.
    commit_wal_ops: RwLock<Vec<WalOperation>>,
    /// Spec R5.3: in-memory changes a statement of this transaction made durable
    /// only by its COMMIT ([`Self::after_commit`]): run right after the commit's
    /// write succeeded, dropped unrun with a failed commit or a rollback. An
    /// autocommit TRUNCATE's clear of the table's ART trees, which used to run at
    /// the statement, before the deletes were durable (a failed commit left a table
    /// with its rows and empty trees, and a reader of the index saw none of them).
    after_commit: parking_lot::Mutex<Vec<AfterWriteHook>>,
    vector_rows: OnceLock<Arc<super::vector_row::VectorRowContext>>,
    /// Derived-state reconciliation for aborted direct executor operations. The
    /// callback sees the restored write set at a savepoint, or an empty write
    /// set at full abort/Drop, and must rebuild from actual stored rows rather
    /// than blindly undoing a possibly-applied failed RocksDB write.
    rollback_actions: parking_lot::Mutex<Vec<Box<dyn FnOnce(&Transaction) + Send>>>,
    /// Ownership cleanup (index key holds) survives savepoint rollback and
    /// runs at every transaction end, after abort reconciliation, before locks.
    end_actions: parking_lot::Mutex<Vec<Box<dyn FnOnce() + Send>>>,
    /// The partitioned tables whose rows this transaction moves between partitions.
    rows_landing: OnceLock<super::row_locks::RowsLanding>,
    /// What this transaction does only once ([`Self::first_time`]).
    done_once: parking_lot::Mutex<Vec<String>>,
    /// Parent-key NO ACTION checks belong to this transaction, including its
    /// savepoints. Captures storage components, never an EmbeddedDatabase clone.
    deferred_parent_fk_checks: parking_lot::Mutex<
        Vec<(
            Vec<u8>,
            crate::fk_update::FkTimingKey,
            Box<dyn Fn(&Transaction, &mut crate::fk_update::FkValidationRun) -> Result<()> + Send + Sync>,
        )>,
    >,
    /// SET CONSTRAINTS override: 0 = declaration, 1 = DEFERRED, 2 = IMMEDIATE.
    fk_check_timing: AtomicU8,
    /// Per-name overrides take precedence over the last ALL timing.
    named_fk_check_timing: parking_lot::Mutex<std::collections::HashMap<crate::fk_update::FkTimingKey, bool>>,
    /// R1.3: fsync the commit WriteBatch (power-loss durable commits).
    sync_commit: bool,
    /// R1.3 phase 2: engine-wide leader/follower group committer. When set
    /// (always, for engine/session-constructed transactions), a `sync_commit`
    /// writes its batch UNSYNCED and then waits on ONE cohort-wide
    /// `flush_wal(true)` instead of paying a private fsync. When absent,
    /// falls back to the phase-1 per-commit synced WriteBatch.
    group_committer: Option<Arc<super::group_commit::GroupCommitter>>,
    /// Engine row cache (R1.3-p2 correctness fix). Written rows are
    /// invalidated INSIDE commit — after the batch applies, BEFORE
    /// `end_commit` lifts the snapshot barrier — so a fresh snapshot that
    /// passes the barrier can never hit a stale cached pre-commit row (the
    /// R0.2 lost-update vector via the UPDATE arm's PK point-lookup; the
    /// caller-side invalidation after commit returns was too late, and the
    /// R1.3-p2 group-fsync wait would have widened that window to a whole
    /// fsync).
    row_cache: Option<Arc<super::RowCache>>,
    /// W2.5: engine per-table committed-write watermark map. When wired,
    /// commit raises each written table's watermark to `commit_ts` BEFORE the
    /// batch is applied (the same fence rationale as `row_cache`, but the
    /// opposite direction: the watermark must be visible to a racing reader
    /// *before* the write is, so a snapshot older than this commit keeps
    /// taking the snapshot read path for these tables). Branch commits carry
    /// `bdata:` keys that never enter `written_tables`, so this branch-blind
    /// map only records main-branch tables.
    write_watermarks: Option<Arc<DashMap<String, AtomicU64>>>,
    /// Write-write conflict registry (R0.2). When present, commits record
    /// their write-set keys; when `conflict_validation` is also set, commit
    /// aborts with a serialization failure if any key was committed after
    /// this transaction's snapshot (first-committer-wins).
    conflict_registry: Option<Arc<WriteConflictRegistry>>,
    conflict_validation: bool,
    validating_registration: Option<super::conflict::ValidatingTxnRegistration>,
    /// Spec R5.5: tables whose history this transaction cut itself (its own `ALTER
    /// TABLE … RENAME TO` gave them their name): its reads of them at its older
    /// snapshot are not refused ([`Self::note_own_history_cut`]).
    own_history_cuts: parking_lot::Mutex<Vec<String>>,
    /// R4.3: persistent version-GC pin slot `(pin_id, snapshot_ts_slot)` in
    /// the conflict registry (`u64::MAX` while idle in recycled pool). EVERY
    /// transaction with a registry pins its snapshot so the version GC never
    /// reclaims a version an open transaction may still read.
    gc_pin_slot: Option<(u64, Arc<AtomicU64>)>,
    /// TDE key manager, mirroring `StorageEngine::key_manager`.
    ///
    /// This type holds a raw `Arc<DB>` and applies its commit `WriteBatch`
    /// itself, so `StorageEngine::put` — historically the only place that
    /// encrypted — is never on this path. Without this field the on-disk form
    /// of a row would depend on WHICH code route wrote it. Reads have the
    /// matching obligation: `read_at_version`'s raw `db.get` fallbacks decode
    /// through the same rule.
    ///
    /// `None` (the default configuration) makes every use a single `Option`
    /// check with no allocation and no copy.
    key_manager: Option<Arc<KeyManager>>,
    /// HDB-008: a statement inside this transaction has failed, so the SQL
    /// transaction is ABORTED and only the recovery statements may still run
    /// (see [`mark_sql_aborted`](Self::mark_sql_aborted)).
    ///
    /// Owned by the transaction rather than by a protocol handler precisely
    /// because every caller — the embedded Rust API, the REPL, the Python
    /// binding, the REST/MCP layers and both wire protocols — must observe the
    /// same state. The PostgreSQL handler keeps its own `TransactionStatus`
    /// mirror for wire-exact `ReadyForQuery` reporting; this is the engine's,
    /// and it is what stops `COMMIT` from persisting partial work.
    ///
    /// Per transaction, so two sessions never share it, and deliberately NOT
    /// part of a savepoint snapshot: the flag is cleared by a successful
    /// `ROLLBACK TO SAVEPOINT`, not restored by one.
    sql_aborted: AtomicBool,
    /// sprinter 6bc4a4040eb7 (B1 second fix pass): the branch binding of the
    /// session that opened this transaction, CAPTURED at `BEGIN` (`None` =
    /// main). `COMMIT` re-validates this — not the session's live binding,
    /// which a shared session (the embedded handle's) could have rebound in
    /// between — and rolls back with 3D000 when the branch was dropped or
    /// merged while the transaction was open.
    branch_binding: parking_lot::Mutex<Option<Arc<crate::session::BranchBinding>>>,
    /// Membership in the engine's [`UncommittedWriteCensus`], armed on this
    /// transaction's first staged write and released in `Drop`.
    ///
    /// `Some` for every EXPLICIT transaction (`StorageEngine::begin_transaction`
    /// and the session transactions `lib.rs` builds with `new_with_session`);
    /// `None` for `begin_autocommit_transaction`, whose writes become visible
    /// within the statement that made them and which would otherwise hold the
    /// census non-zero for the whole of any write workload.
    write_census: Option<WriteCensusGate>,
    /// Spec R5.1: an explicit transaction's table locks, held from its first write
    /// statement on a table to its end. `None` for an autocommit transaction, which
    /// ends inside its statement: the statement's scope holds them.
    table_locks: Option<super::table_locks::TransactionLocks>,
    /// A raw autocommit writer with no ambient statement must keep its own
    /// table locks from its first staged row or metadata through publication. SQL autocommit
    /// continues to use its statement owner and never creates this holder.
    raw_table_locks: OnceLock<super::table_locks::TransactionLocks>,
    /// sprinter 37a5968e7698: THIS transaction's savepoint stack — innermost
    /// last. Read [`SavepointEntry`] for why it is here and not on the engine
    /// handle or the session.
    ///
    /// Not an `Arc`: nothing outside this transaction may reach it, which is
    /// the whole point. Destroyed with the transaction, which is exactly
    /// PostgreSQL's "savepoints are destroyed at COMMIT and ROLLBACK".
    savepoints: RwLock<Vec<SavepointEntry>>,
    /// Per-statement implicit savepoint (MySQL statement atomicity), kept
    /// separate from `savepoints` so `has_savepoints()` stays unchanged while
    /// escrow promotion, insert-log capture, and table-drop cleanup keep it in sync.
    implicit_savepoint: parking_lot::Mutex<Option<TransactionSavepointSnapshot>>,
    has_implicit_savepoint: AtomicBool,
    /// sprinter 6bc4a4040eb7 (phase B2): the branch rows this transaction has
    /// staged, indexed per (branch level, table) as the branch view stages
    /// them, so a constraint check reads them without rescanning the write
    /// set. A successful COMMIT publishes them (`commit_with_timestamp`):
    /// bumps each table's branch write generation and applies the rows to the
    /// cached committed overlays — BEFORE the claims below are released.
    /// ROLLBACK TO SAVEPOINT rewinds it (`rollback_to_savepoint`).
    branch_staged: parking_lot::Mutex<super::BranchStagedWrites>,
    branch_staged_touched: AtomicBool,
    /// sprinter 6bc4a4040eb7 (phase B2): the PRIMARY KEY / UNIQUE keys this
    /// transaction has claimed on a BRANCH (`super::BranchKeyClaim`). A
    /// branch's rows are in no ART index, so a key a branch transaction has
    /// staged is invisible to every other transaction until COMMIT; the claim
    /// is what makes a second writer of the same key on the same branch fail
    /// 23505 instead of committing a duplicate. Released when the transaction
    /// is dropped — after the commit batch is applied (so a later writer sees
    /// the row before it can claim the key) or on rollback. Empty for every
    /// transaction that never wrote a branch. A ROLLBACK TO SAVEPOINT
    /// releases the claims taken after the savepoint (main frees the same keys
    /// through `rollback_art_undo_to`).
    branch_claims: parking_lot::Mutex<Vec<super::BranchKeyClaim>>,
    /// Spec R5.4 (P12): the engine's row write locks, which this transaction takes
    /// for every existing row it changes ([`Self::lock_row`]) and holds until its
    /// commit is applied or it ends. `None` for a transaction built on a bare store.
    row_locks: Option<RowLockSet>,
    /// Spec R5.4: the rows this transaction holds locked. Shared with a
    /// [`RowLockHold`], which lets them go instead of `Drop` when a caller still has
    /// to replay the transaction's index undo after it ended.
    held_rows: Arc<parking_lot::Mutex<Vec<super::row_locks::RowKey>>>,
    /// Spec R5.4: derive this commit's logical-WAL operations from its staged writes
    /// through `statement_wal` ([`Self::log_staged_writes_at_commit`]), and whether to
    /// fsync them.
    derive_wal_at_commit: AtomicBool,
    derive_wal_sync: AtomicBool,
    /// Spec R5.4: this transaction is bound to the thread that opened it
    /// ([`Self::bind_row_locks_to_this_thread`]); it unbinds when it ends.
    bound_to_thread: AtomicBool,
    /// One autocommit statement's own transaction
    /// (`StorageEngine::begin_autocommit_transaction`), ended by that statement.
    statement_scoped: bool,
    /// See [`Self::read_only_its_snapshot`].
    reads_its_snapshot: AtomicBool,
    /// How many [`ReadsItsSnapshot`] there are, one within the other.
    snapshot_reads: std::sync::atomic::AtomicU32,
    /// Spec R5.4 (review F13): the bytes of the keys and values this transaction has
    /// staged so far (an overwritten write-set key counted once), so that a group
    /// past the write-group ceiling is refused while it is being staged
    /// ([`Self::note_staged_bytes`]), not after the whole group was built. May
    /// overstate (a row inserted and then updated in one transaction counts twice;
    /// a ROLLBACK TO SAVEPOINT does not take its rows back off); never understates.
    staged_bytes: AtomicUsize,
    /// Spec R5.4 (review F3): this transaction holds index keys it took out
    /// ([`Self::first_index_key_hold`]).
    holds_index_keys: AtomicBool,
    /// Engine-wide serializable registry for Layer-1 commit publication.
    serializable_registry: Option<Arc<super::serializable::SerializableRegistry>>,
    /// Per-transaction serializable read-set / repeatable-read snapshot pin.
    serializable_txn: parking_lot::Mutex<Option<Arc<super::serializable::SerializableTxn>>>,
    /// Lock-free mirror of `serializable_txn.is_some()` for hot-path RC checks.
    has_serializable_txn: AtomicBool,
    /// True when this transaction is `READ ONLY` (`SQLSTATE 25006` on writes).
    read_only_mode: AtomicBool,
    /// Command-id statement snapshot flag (`StatementView`).
    stmt_view_active: AtomicBool,
    stmt_insert_log_mark: AtomicUsize,
    #[allow(clippy::option_option)]
    stmt_shadow: parking_lot::Mutex<std::collections::HashMap<Key, Option<Option<Vec<u8>>>>>,
    /// Per-table high-water row-id masks for `DROP TABLE t; CREATE TABLE t` in one transaction.
    ddl_row_masks: parking_lot::Mutex<std::collections::HashMap<String, u64>>,
    /// Lazily allocated transactional DDL journal (`OnceLock` pays one load when unused).
    ddl_journal: OnceLock<Arc<super::ddl_journal::DdlJournal>>,
    /// Weak handle to the owning `StorageEngine` for DDL journal commit/abort/savepoint hooks.
    engine_weak: Option<std::sync::Weak<super::engine::StorageEngine>>,
    /// Noted shard slots and reference tables written by this transaction (`None` on unsharded paths).
    noted_shard_writes: parking_lot::Mutex<Option<crate::shard::guard::NotedShardWrites>>,
    /// True when a `READ COMMITTED` session transaction deferred its per-statement
    /// `snapshot_barrier` refresh until a non-PK-fast statement actually needs `snapshot_ts`.
    rc_snapshot_stale: AtomicBool,
    /// O(1) decoded cache of the most recent staged tuple (`2-Stmt RaW` avoids bincode::deserialize).
    last_staged_tuple: parking_lot::Mutex<Option<(Vec<u8>, crate::Tuple)>>,
    /// Wave 5C: external sorted `.sst` files staged for O(1) ingestion on COMMIT.
    pending_sst_copies: RwLock<Vec<super::sst_bulk_copy::PendingSstCopy>>,
    /// Lock-free mirror of `!pending_sst_copies.is_empty()` for zero-overhead OLTP bypass.
    has_pending_sst: AtomicBool,
    /// Uncommitted commutative arithmetic claims held via O'Neil's Escrow method.
    staged_deltas: parking_lot::Mutex<Vec<StagedEscrowDelta>>,
    /// Lock-free fast-path indicator mirroring `!self.staged_deltas.lock().is_empty()`.
    has_staged_deltas: AtomicBool,
    stmt_deltas_mark: AtomicUsize,
    /// Escrow deltas materialized at commit time awaiting settlement after WAL/WriteBatch finish.
    escrow_commits: parking_lot::Mutex<Vec<MaterializedEscrowCommit>>,
    /// Tables modified by non-escrow writes in this transaction (bumps `non_escrow_epochs`).
    non_escrow_tables: parking_lot::Mutex<Vec<String>>,
    /// True when this transaction staged or deferred logical WAL entries during commit
    /// (meaning `WriteAheadLog` already reserved & published its LSN).
    had_commit_wal: AtomicBool,
}

#[derive(Clone, Debug)]
pub struct StagedEscrowDelta {
    pub table_name: String,
    pub schema: Arc<crate::Schema>,
    pub row_id: u64,
    pub col_idx: usize,
    pub is_int4: bool,
    pub delta: i64,
    pub pos_added: i128,
    pub neg_added: i128,
    pub schema_gen: u64,
    pub affected_manual_indexes: Arc<[String]>,
}

#[derive(Clone, Debug)]
struct MaterializedEscrowCommit {
    table_name: String,
    row_id: u64,
    key: super::row_locks::RowKey,
    pos_added: i128,
    neg_added: i128,
    expected_non_escrow_epoch: u64,
    schema_gen: u64,
    col_idx: usize,
    is_int4: bool,
    old_val: Option<i64>,
    new_val: i64,
    new_tuple: Arc<crate::Tuple>,
    new_raw: Arc<Vec<u8>>,
    raw_val_offset: Option<usize>,
}

struct CommitPostGateCtx {
    commit_start: Option<std::time::Instant>,
    write_count: usize,
    wrote: bool,
    write_set_has_entries: bool,
    has_inserts: bool,
    writes_dictionaries: bool,
    has_pre_images: bool,
    has_held_row_locks: bool,
    has_materialized_escrow: bool,
    cohort_escrow_is_some: bool,
    deferred_escrow_tables: Vec<String>,
    staged_wal: Option<(Arc<RwLock<WriteAheadLog>>, super::wal::StagedWal)>,
    staged_snapshot: Option<super::time_travel::SnapshotMetadata>,
    handed_snapshot_to_gate: bool,
    pending_commit_events: Vec<super::commit_bus::CommittedRowEvent>,
    pending_tcdc_publish: Option<(
        Arc<crate::tenant::TenantManager>,
        Vec<(crate::tenant::TenantId, Vec<crate::tenant::ChangeEvent>)>,
    )>,
    group_fsync: bool,
    in_flight_guards: Vec<super::row_locks::OwnedInFlightTableMutationGuard>,
}

enum CommitPrepareOutcome {
    PendingAsync {
        pending: super::write_gate::PendingCombineFollower,
        ctx: CommitPostGateCtx,
    },
    Ready {
        result: Result<()>,
        ctx: CommitPostGateCtx,
    },
}

/// What [`Transaction::finish_commit_after_gate`] leaves for its caller to wait for.
type DeferredCommitWaits = (Option<Error>, Option<u64>, u64);

/// A commit whose batch the combiner holds. The task that commits may go away while
/// it waits (its session is told to end and then closed, its runtime shuts down),
/// and the batch is written all the same. What follows the write must not be lost
/// with the task: the commit's timestamp stays announced until then, and every later
/// snapshot waits for it. Dropped before [`Self::finish`], this waits for the write
/// and finishes the commit.
struct QueuedCommit<'a, F>
where
    F: FnOnce(&Transaction, super::write_outcome::WriteOutcome, bool),
{
    txn: &'a Transaction,
    commit_ts: u64,
    attempt: &'a super::write_outcome::WriteAttempt,
    engine_hint: Option<&'a Arc<super::engine::StorageEngine>>,
    follower: super::write_gate::PendingCombineFollower,
    /// `None` once the commit was finished.
    ctx: Option<CommitPostGateCtx>,
    settle: Option<F>,
}

impl<F> QueuedCommit<'_, F>
where
    F: FnOnce(&Transaction, super::write_outcome::WriteOutcome, bool),
{
    fn finish(&mut self, written: Result<()>) -> Result<Option<DeferredCommitWaits>> {
        let Some(ctx) = self.ctx.take() else {
            return Ok(None);
        };
        let settle = &mut self.settle;
        self.txn.finish_commit_after_gate(
            self.commit_ts,
            Some(self.attempt),
            written,
            ctx,
            None,
            self.engine_hint,
            true,
            None,
            &mut |txn, outcome, succeeded| {
                if let Some(settle) = settle.take() {
                    settle(txn, outcome, succeeded);
                }
            },
        )
    }
}

impl<F> Drop for QueuedCommit<'_, F>
where
    F: FnOnce(&Transaction, super::write_outcome::WriteOutcome, bool),
{
    fn drop(&mut self) {
        if self.ctx.is_none() {
            return;
        }
        let written = self.follower.wait_blocking(Some(self.attempt));
        let finished = self.finish(written);
        if let Some(settle) = self.settle.take() {
            settle(self.txn, self.attempt.outcome(), finished.is_ok());
        }
        // The caller that would have emptied the result cache is gone.
        if let Some(engine) = self.engine_hint {
            engine.bump_generic_mutation_generation();
        }
    }
}

pub fn escrow_data_key(table_name: &str, row_id: u64) -> Key {
    let mut key = Vec::with_capacity(6 + table_name.len() + 20);
    key.extend_from_slice(b"data:");
    key.extend_from_slice(table_name.as_bytes());
    key.push(b':');
    let mut itoa_buf = itoa::Buffer::new();
    key.extend_from_slice(itoa_buf.format(row_id).as_bytes());
    key
}

thread_local! {
    static STATEMENT_QUERY_READ: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// RAII scope marking reads on this thread as belonging to a statement's query part
/// (honouring `StatementView`), rather than constraint checks or AFTER triggers.
pub struct StatementQueryReadGuard {
    prev: bool,
}

impl StatementQueryReadGuard {
    #[inline]
    pub fn enter(enable: bool) -> Self {
        let prev = STATEMENT_QUERY_READ.with(|c| c.replace(enable));
        Self { prev }
    }
}

impl Drop for StatementQueryReadGuard {
    #[inline]
    fn drop(&mut self) {
        STATEMENT_QUERY_READ.with(|c| c.set(self.prev));
    }
}

#[inline]
fn is_statement_query_read() -> bool {
    STATEMENT_QUERY_READ.with(std::cell::Cell::get)
}

/// RAII guard capturing pre-statement staged state for command-id statement visibility.
pub struct StatementView<'a> {
    txn: &'a Transaction,
    armed_by_this: bool,
}

impl Drop for StatementView<'_> {
    fn drop(&mut self) {
        if self.armed_by_this {
            self.txn.stmt_view_active.store(false, Ordering::Release);
            self.txn.stmt_shadow.lock().clear();
        }
    }
}

fn parse_txn_row_key(key: &[u8]) -> Option<(u64, &str, u64)> {
    if let Some(rest) = key.strip_prefix(b"data:") {
        let s = std::str::from_utf8(rest).ok()?;
        let pos = s.rfind(':')?;
        let table = &s[..pos];
        let row_id = s[pos + 1..].parse::<u64>().ok()?;
        if !table.is_empty() {
            return Some((super::table_locks::MAIN_LEVEL, table, row_id));
        }
        return None;
    }
    let rest = key.strip_prefix(b"bdata:").or_else(|| key.strip_prefix(b"bdel:"))?;
    let s = std::str::from_utf8(rest).ok()?;
    let (lvl_str, after_lvl) = s.split_once(':')?;
    let level = lvl_str.parse::<u64>().ok()?;
    let pos = after_lvl.rfind(':')?;
    let table = &after_lvl[..pos];
    let row_id = after_lvl[pos + 1..].parse::<u64>().ok()?;
    if !table.is_empty() {
        return Some((level, table, row_id));
    }
    None
}

/// See [`Transaction::read_only_its_snapshot`].
#[must_use = "the statement reads the newest rows again when this drops"]
pub struct ReadsItsSnapshot<'t> {
    transaction: &'t Transaction,
    before: bool,
}

impl Drop for ReadsItsSnapshot<'_> {
    fn drop(&mut self) {
        self.transaction
            .reads_its_snapshot
            .store(self.before, Ordering::Relaxed);
        self.transaction.snapshot_reads.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Spec R5.4: what a transaction needs to lock rows and to commit after the rows'
/// previous writers.
struct RowLockSet {
    locks: Arc<super::row_locks::RowLocks>,
    /// Where a wait's bounds come from (`lock_timeout`, `statement_timeout`).
    table_locks: Arc<super::table_locks::TableLocks>,
    /// The engine's MVCC clock: a commit holding row locks takes a FRESH timestamp
    /// from it, above every earlier writer of those rows ([`Transaction::commit`]).
    clock: Arc<super::LogicalClock>,
}

pub struct CoalescedEscrowItem {
    pub table_name: String,
    pub schema: Arc<crate::Schema>,
    pub row_id: u64,
    pub col_idx: usize,
    pub is_int4: bool,
    pub net_delta: i128,
    pub pos_added: i128,
    pub neg_added: i128,
    pub schema_gen: u64,
    pub affected_manual_indexes: Arc<[String]>,
}

pub struct CohortEscrowTicket {
    pub txn_id: u64,
    pub commit_ts: u64,
    pub versioning_enabled: bool,
    pub derive_dml_wal: bool,
    pub wal: Option<Arc<RwLock<WriteAheadLog>>>,
    pub locks: Arc<super::row_locks::RowLocks>,
    pub table_locks: Arc<super::table_locks::TableLocks>,
    pub snapshot_manager: Arc<SnapshotManager>,
    pub engine: Arc<super::engine::StorageEngine>,
    pub items: Vec<CoalescedEscrowItem>,
    settled: bool,
}

impl CohortEscrowTicket {
    #[inline]
    pub(crate) fn mark_settled(&mut self) {
        self.settled = true;
    }
}

impl Drop for CohortEscrowTicket {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        for item in &self.items {
            self.locks.release_escrow_claim(
                self.txn_id,
                super::row_locks::RowKey::new(&item.table_name, item.row_id),
                item.pos_added,
                item.neg_added,
                true,
            );
        }
    }
}

/// Spec R5.4: a transaction's row locks, kept past the transaction for a caller that
/// replays its eager index undo after a rollback or a failed commit: a waiter must
/// not change the row before the index says again what the row says. Lets them go
/// when it drops. The sibling of [`UncommittedWriteHold`].
pub struct RowLockHold {
    locks: Arc<super::row_locks::RowLocks>,
    owner: u64,
    rows: Arc<parking_lot::Mutex<Vec<super::row_locks::RowKey>>>,
}

impl Drop for RowLockHold {
    fn drop(&mut self) {
        let keys = std::mem::take(&mut *self.rows.lock());
        self.locks.unlock_all(self.owner, &keys);
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        // Idempotent: deregister the snapshot however the transaction ends
        // (commit, rollback, or dropped on an error path) so registry
        // pruning is never blocked by a dead snapshot. Only validating
        // transactions register (only they read `recent_writes`).
        let _ = self.validating_registration.take();
        if self.conflict_validation {
            if let Some(registry) = &self.conflict_registry {
                registry.deregister_txn(self.transaction_id);
            }
        }
        if let Some(journal) = self.ddl_journal.get() {
            if let Some(engine) = self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade) {
                journal.abort(&engine);
            }
        }
        // R4.3: release the version-GC pin on every exit path.
        if let Some((pin_id, _)) = self.gc_pin_slot.take() {
            if let Some(registry) = &self.conflict_registry {
                registry.unpin_snapshot(pin_id);
            }
        }
        // A dropped/aborted direct executor statement has no surviving write
        // set. Rebuild its derived state from what is ACTUALLY stored (which
        // also handles an uncertain failed write) before its census/locks go.
        if self.write_set_nonempty.swap(false, Ordering::AcqRel) {
            self.write_set.clear();
        }
        if let Some(m) = self.pre_images.get() {
            if !m.is_empty() {
                m.clear();
            }
        }
        self.insert_log.write().clear();
        if self.has_pending_sst.swap(false, Ordering::AcqRel) {
            self.pending_sst_copies.write().clear();
        }
        self.row_counter_stages.write().clear();
        self.reconcile_rollback_actions_from(0);
        for action in std::mem::take(&mut *self.end_actions.lock()) {
            action();
        }
        // Leave the uncommitted-write census however this transaction ended.
        // `Drop` is the ONLY release point precisely because it is the one
        // thing every path shares (commit, rollback, an error path that drops
        // the transaction, a session map cleared at shutdown).
        //
        // ORDERING REQUIREMENT: the eager ART index entries this transaction
        // made are undone by the CALLER (`rollback_art_undo_log` /
        // `finish_session_art_undo`), not here. A caller that rolls back MUST
        // replay that undo log BEFORE dropping the transaction — otherwise the
        // census reads zero while the index still holds rows the rollback
        // erased, and a concurrent `COUNT(*)` takes the index fast path and
        // counts them. `rollback_internal_locked`, `destroy_session` and
        // `rollback_transaction_for_session_inner` are ordered that way.
        if let Some(gate) = &self.write_census {
            gate.release();
        }
        // Spec R5.4: the rows this transaction locked, unless a `RowLockHold` keeps
        // them for its caller's undo.
        if Arc::strong_count(&self.held_rows) == 1 {
            self.release_all_escrow_state();
            self.release_row_locks();
        }
        if self.bound_to_thread.load(Ordering::Acquire) {
            if let Some(set) = &self.row_locks {
                set.locks.unbind_owner(self.transaction_id);
            }
        }
    }
}

/// Census of the staged (uncommitted) writes that could make an ART index
/// answer for rows no other transaction may see.
///
/// ## Why this exists
///
/// The ART indexes are maintained EAGERLY: an `INSERT` inside an explicit
/// transaction adds its key at statement time (that is what makes PK/UNIQUE
/// conflicts fail immediately rather than at COMMIT), a `DELETE` strips its key
/// at statement time, and an `UPDATE` that moves an indexed value does both.
/// The rows themselves do not reach `data:` until commit. So the index — unlike
/// row storage — is a single process-wide DIRTY view: exactly right for the
/// transaction that staged those writes, and wrong for every other session.
///
/// Two different questions are asked of it, and they need different answers:
///
/// * **Cardinality** (`count_table_rows`'s `pk_index_len` shortcut,
///   `count_table_pk_int_range_with_schema`, the executor's PK-cardinality
///   probes). Broken by an insert (over-reports) AND by a delete
///   (under-reports), so it declines on ANY staged write for the table.
/// * **A probe that MISSES** (`index_get_all` / `pk_index_lookup` reporting "no
///   such row"). A staged INSERT can only ADD a key: it can never turn a
///   present key into an absent one, so it cannot cause a miss. ONLY a staged
///   REMOVAL — a `DELETE`, or an `UPDATE` that moved an indexed value — can
///   make a still-committed row look absent. Miss-based paths therefore decline
///   only on staged removals. (A probe HIT needs no rule in either direction:
///   rows are materialised from row storage, which holds no uncommitted rows,
///   so another transaction's staged INSERT contributes a key whose row simply
///   is not there.)
///
/// ## Shape
///
/// Both questions are per-TABLE — a staged write to `orders` cannot make the
/// index for `users` untrustworthy — but the overwhelmingly common case is that
/// nothing is staged anywhere, and that case must cost ONE atomic load. So
/// `open` is the global fast-out (`any_uncommitted_writes`) and the per-table
/// map is consulted only once it is non-zero. Callers must always go through
/// `StorageEngine::has_uncommitted_writes_for_table` /
/// `has_uncommitted_index_removals_for_table`, which enforce that order.
///
/// ## Who is counted
///
/// Explicit transactions (`Transaction::set_write_census`) for every staged
/// write. Autocommit transactions enroll on their eager index additions and
/// removals, before those mutations: a single multi-row statement can still
/// fail or roll back, and its partial cardinality is never committed truth.
/// Additions take only cardinality slots, leaving the narrower miss gate
/// unchanged. Their ordinary staged metadata does not arm unrelated tables.
/// Direct INSERT claims hold the same cardinality slots until publication or
/// rejected-claim undo. Direct removals that publish row storage before their
/// index maintenance keep their existing behavior.
///
/// A transaction contributes at most 1 to each counter for a given table,
/// however many rows it stages, and releases exactly what it took in its
/// `Drop`. Table entries are never removed (the number of tables is bounded,
/// and removal would race with concurrent arming for no benefit).
static NEXT_WRITE_CENSUS_ID: AtomicU64 = AtomicU64::new(1);
const TLS_WRITE_CENSUS_SLOTS: usize = 8;
const TLS_WRITE_CENSUS_MAX_NAME: usize = 31;

struct TlsCensusEntry {
    census_id: u64,
    name_len: u8,
    name_inline: [u8; TLS_WRITE_CENSUS_MAX_NAME],
    counts: Arc<TableWriteCensus>,
}

const NONE_TLS_CENSUS_ENTRY: Option<TlsCensusEntry> = None;

struct TlsWriteCensusCache {
    entries: [Option<TlsCensusEntry>; TLS_WRITE_CENSUS_SLOTS],
    next_slot: usize,
}

impl TlsWriteCensusCache {
    const fn new() -> Self {
        Self {
            entries: [NONE_TLS_CENSUS_ENTRY; TLS_WRITE_CENSUS_SLOTS],
            next_slot: 0,
        }
    }

    #[inline]
    fn find(&self, census_id: u64, table: &[u8]) -> Option<&Arc<TableWriteCensus>> {
        self.entries.iter().find_map(|slot| {
            let entry = slot.as_ref()?;
            if entry.census_id == census_id
                && usize::from(entry.name_len) == table.len()
                && entry.name_inline.get(..table.len()) == Some(table)
            {
                Some(&entry.counts)
            } else {
                None
            }
        })
    }

    fn insert(&mut self, census_id: u64, table: &[u8], counts: Arc<TableWriteCensus>) {
        if table.len() > TLS_WRITE_CENSUS_MAX_NAME {
            return;
        }
        let mut name_inline = [0_u8; TLS_WRITE_CENSUS_MAX_NAME];
        if let Some(dst) = name_inline.get_mut(..table.len()) {
            dst.copy_from_slice(table);
        } else {
            return;
        }
        let idx = self.next_slot % TLS_WRITE_CENSUS_SLOTS;
        self.next_slot = self.next_slot.wrapping_add(1);
        if let Some(slot) = self.entries.get_mut(idx) {
            *slot = Some(TlsCensusEntry {
                census_id,
                name_len: table.len() as u8,
                name_inline,
                counts,
            });
        }
    }
}

thread_local! {
    static TLS_WRITE_CENSUS_CACHE: RefCell<TlsWriteCensusCache> =
        const { RefCell::new(TlsWriteCensusCache::new()) };
}

const CENSUS_STRIPES: usize = 8;
static NEXT_CENSUS_GATE_STRIPE: AtomicUsize = AtomicUsize::new(0);

#[repr(align(64))]
#[derive(Debug, Default)]
struct OpenCensusStripe(AtomicUsize);

#[repr(align(64))]
#[derive(Debug, Default)]
struct TableWriteStripe {
    writes: AtomicUsize,
    generation: AtomicU64,
}

#[derive(Debug)]
pub struct UncommittedWriteCensus {
    census_id: u64,
    open_stripes: [OpenCensusStripe; CENSUS_STRIPES],
    /// Count of active removal entries + unattributed writers. Pure `INSERT` and
    /// non-index-removing `UPDATE` transactions never touch this cache line.
    any_removals_or_unattributed: OpenCensusStripe,
    /// Generation bumped on unattributed writer enter/leave.
    unattributed_generation: AtomicU64,
    tables: DashMap<String, Arc<TableWriteCensus>>,
    /// Transactions holding a staged key this census could not attribute to a
    /// table. Fail-closed: while non-zero, EVERY table reports both staged
    /// writes and staged removals.
    unattributed: AtomicUsize,
}

impl Default for UncommittedWriteCensus {
    fn default() -> Self {
        Self::new()
    }
}

/// Per-table half of an [`UncommittedWriteCensus`]. Counts TRANSACTIONS, not
/// rows or keys.
#[repr(align(64))]
#[derive(Debug, Default)]
struct TableWriteCensus {
    /// Striped counters + generations of transactions holding any staged write for this table.
    write_stripes: [TableWriteStripe; CENSUS_STRIPES],
    /// Transactions that have removed at least one index entry for this table
    /// (miss gate) — a staged `DELETE`, or an `UPDATE` that moved an indexed
    /// value.
    removals: OpenCensusStripe,
    /// Transactions that removed a PRIMARY KEY entry for this table (`DELETE`,
    /// `TRUNCATE`, or PK-column `UPDATE`). Secondary-index updates do NOT
    /// set this, keeping concurrent PK fast paths unlocked.
    pk_removals: OpenCensusStripe,
}

impl UncommittedWriteCensus {
    /// A census with nothing staged.
    pub fn new() -> Self {
        Self {
            census_id: NEXT_WRITE_CENSUS_ID.fetch_add(1, Ordering::Relaxed),
            open_stripes: std::array::from_fn(|_| OpenCensusStripe::default()),
            any_removals_or_unattributed: OpenCensusStripe::default(),
            unattributed_generation: AtomicU64::new(0),
            tables: DashMap::new(),
            unattributed: AtomicUsize::new(0),
        }
    }

    #[inline]
    fn get_or_create_table_counts(&self, table: &str) -> Arc<TableWriteCensus> {
        let table_bytes = table.as_bytes();
        if table_bytes.len() <= TLS_WRITE_CENSUS_MAX_NAME {
            if let Some(counts) = TLS_WRITE_CENSUS_CACHE.with(|cell| {
                cell.try_borrow()
                    .ok()
                    .and_then(|cache| cache.find(self.census_id, table_bytes).map(Arc::clone))
            }) {
                return counts;
            }
            let counts = if let Some(entry) = self.tables.get(table) {
                Arc::clone(entry.value())
            } else {
                let entry = self
                    .tables
                    .entry(table.to_string())
                    .or_insert_with(|| Arc::new(TableWriteCensus::default()));
                Arc::clone(entry.value())
            };
            let _ = TLS_WRITE_CENSUS_CACHE.try_with(|cell| {
                if let Ok(mut cache) = cell.try_borrow_mut() {
                    if cache.find(self.census_id, table_bytes).is_none() {
                        cache.insert(self.census_id, table_bytes, Arc::clone(&counts));
                    }
                }
            });
            return counts;
        }
        if let Some(entry) = self.tables.get(table) {
            Arc::clone(entry.value())
        } else {
            let entry = self
                .tables
                .entry(table.to_string())
                .or_insert_with(|| Arc::new(TableWriteCensus::default()));
            Arc::clone(entry.value())
        }
    }

    #[inline]
    fn with_table_counts<R>(&self, table: &str, create: bool, f: impl FnOnce(&TableWriteCensus) -> R) -> Option<R> {
        let mut f = Some(f);
        let table_bytes = table.as_bytes();
        if table_bytes.len() <= TLS_WRITE_CENSUS_MAX_NAME {
            let hit = TLS_WRITE_CENSUS_CACHE.with(|cell| {
                cell.try_borrow().ok().and_then(|cache| {
                    let counts = cache.find(self.census_id, table_bytes)?;
                    f.take().map(|op| op(counts))
                })
            });
            if let Some(res) = hit {
                return Some(res);
            }
            let counts = if let Some(entry) = self.tables.get(table) {
                Arc::clone(entry.value())
            } else if create {
                let entry = self
                    .tables
                    .entry(table.to_string())
                    .or_insert_with(|| Arc::new(TableWriteCensus::default()));
                Arc::clone(entry.value())
            } else {
                return None;
            };
            let res = f.take().map(|op| op(&counts));
            let _ = TLS_WRITE_CENSUS_CACHE.try_with(|cell| {
                if let Ok(mut cache) = cell.try_borrow_mut() {
                    if cache.find(self.census_id, table_bytes).is_none() {
                        cache.insert(self.census_id, table_bytes, counts);
                    }
                }
            });
            return res;
        }
        if let Some(entry) = self.tables.get(table) {
            return f.take().map(|op| op(entry.value()));
        }
        if create {
            let entry = self
                .tables
                .entry(table.to_string())
                .or_insert_with(|| Arc::new(TableWriteCensus::default()));
            return f.take().map(|op| op(entry.value()));
        }
        None
    }

    /// True when any transaction holds a staged index removal or unattributed write.
    #[inline]
    pub fn any_removals_or_unattributed(&self) -> bool {
        self.any_removals_or_unattributed.0.load(Ordering::Acquire) > 0
    }

    /// True when at least one transaction is holding staged writes ANYWHERE.
    #[inline]
    pub fn any_uncommitted_writes(&self) -> bool {
        self.open_stripes.iter().any(|s| s.0.load(Ordering::Acquire) > 0)
    }

    /// Number of transactions currently counted (diagnostics and tests).
    pub fn uncommitted_write_transactions(&self) -> usize {
        self.open_stripes.iter().map(|s| s.0.load(Ordering::Acquire)).sum()
    }

    /// Does any open transaction hold a staged write for `table`? Gate for the
    /// CARDINALITY fast paths. Call only after `any_uncommitted_writes`.
    pub fn table_has_staged_writes(&self, table: &str) -> bool {
        if self.unattributed.load(Ordering::Acquire) > 0 {
            return true;
        }
        self.with_table_counts(table, false, |counts| {
            counts
                .write_stripes
                .iter()
                .any(|s| s.writes.load(Ordering::Acquire) > 0)
        })
        .unwrap_or(false)
    }

    /// Has any open transaction REMOVED an index entry for `table`? Gate for
    /// the miss-based fast paths. Call only after `any_removals_or_unattributed`.
    pub fn table_has_staged_index_removals(&self, table: &str) -> bool {
        if self.unattributed.load(Ordering::Acquire) > 0 {
            return true;
        }
        self.with_table_counts(table, false, |counts| counts.removals.0.load(Ordering::Acquire) > 0)
            .unwrap_or(false)
    }

    /// Has any OTHER open transaction (excluding a caller whose own `own_removal` /
    /// `own_unattributed` enrollment is already pinned) removed an index entry for `table`?
    pub fn table_has_foreign_staged_index_removals(
        &self,
        table: &str,
        own_removal: bool,
        own_unattributed: bool,
    ) -> bool {
        let unattr_floor = usize::from(own_unattributed);
        if self.unattributed.load(Ordering::Acquire) > unattr_floor {
            return true;
        }
        let removal_floor = usize::from(own_removal);
        self.with_table_counts(table, false, |counts| {
            counts.removals.0.load(Ordering::Acquire) > removal_floor
        })
        .unwrap_or(false)
    }

    /// Has any OTHER open transaction (excluding a caller whose own PK removal /
    /// unattributed enrollment is pinned) removed a PRIMARY KEY entry for `table`?
    pub fn table_has_foreign_staged_pk_removals(
        &self,
        table: &str,
        own_pk_removal: bool,
        own_unattributed: bool,
    ) -> bool {
        let unattr_floor = usize::from(own_unattributed);
        if self.unattributed.load(Ordering::Acquire) > unattr_floor {
            return true;
        }
        let removal_floor = usize::from(own_pk_removal);
        self.with_table_counts(table, false, |counts| {
            counts.pk_removals.0.load(Ordering::Acquire) > removal_floor
        })
        .unwrap_or(false)
    }

    fn enter(&self, stripe: usize) {
        if let Some(slot) = self.open_stripes.get(stripe & (CENSUS_STRIPES - 1)) {
            slot.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn leave(&self, stripe: usize) {
        if let Some(slot) = self.open_stripes.get(stripe & (CENSUS_STRIPES - 1)) {
            Self::decrement(&slot.0);
        }
    }

    fn enter_unattributed(&self) {
        self.unattributed_generation.fetch_add(1, Ordering::AcqRel);
        self.any_removals_or_unattributed.0.fetch_add(1, Ordering::AcqRel);
        self.unattributed.fetch_add(1, Ordering::AcqRel);
    }

    fn leave_unattributed(&self) {
        self.unattributed_generation.fetch_add(1, Ordering::AcqRel);
        Self::decrement(&self.unattributed);
        Self::decrement(&self.any_removals_or_unattributed.0);
    }

    fn enter_table_write_arc(&self, table: &str, stripe: usize) -> Arc<TableWriteCensus> {
        let counts = self.get_or_create_table_counts(table);
        self.enter_table_write_existing(&counts, stripe);
        counts
    }

    #[inline]
    fn enter_table_write_existing(&self, counts: &TableWriteCensus, stripe: usize) {
        if let Some(st) = counts.write_stripes.get(stripe & (CENSUS_STRIPES - 1)) {
            st.generation.fetch_add(1, Ordering::AcqRel);
            st.writes.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn enter_table_write(&self, table: &str) {
        let _ = self.enter_table_write_arc(table, 0);
    }

    fn leave_tables_written(&self, tables: &[String]) {
        if tables.is_empty() {
            return;
        }
        for table in tables {
            let _ = self.with_table_counts(table, false, |counts| {
                if let Some(st) = counts.write_stripes.first() {
                    st.generation.fetch_add(1, Ordering::AcqRel);
                    Self::decrement(&st.writes);
                }
            });
        }
    }

    fn enter_table_removal(&self, table: &str) {
        self.any_removals_or_unattributed.0.fetch_add(1, Ordering::AcqRel);
        let _ = self.with_table_counts(table, true, |counts| {
            counts.removals.0.fetch_add(1, Ordering::AcqRel);
        });
    }

    fn leave_table_removal(&self, table: &str) {
        let _ = self.with_table_counts(table, false, |counts| {
            Self::decrement(&counts.removals.0);
        });
        Self::decrement(&self.any_removals_or_unattributed.0);
    }

    fn enter_table_pk_removal(&self, table: &str) {
        self.any_removals_or_unattributed.0.fetch_add(1, Ordering::AcqRel);
        let _ = self.with_table_counts(table, true, |counts| {
            counts.pk_removals.0.fetch_add(1, Ordering::AcqRel);
        });
    }

    fn leave_table_pk_removal(&self, table: &str) {
        let _ = self.with_table_counts(table, false, |counts| {
            Self::decrement(&counts.pk_removals.0);
        });
        Self::decrement(&self.any_removals_or_unattributed.0);
    }

    /// Wait-free decrement (`fetch_sub` with underflow heal) instead of a CAS
    /// retry loop across all writers.
    #[inline]
    fn decrement(slot: &AtomicUsize) {
        let prev = slot.fetch_sub(1, Ordering::AcqRel);
        if prev == 0 {
            slot.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Mark `tables` — or, with `every_table`, all of them — as having staged
    /// writes AND staged index removals until the returned hold drops.
    ///
    /// For a physical standby's applier. It applies a batch to row storage
    /// first and brings the ART indexes in line afterwards, and it may re-derive
    /// a table's indexes from a scan; in between, an index can miss a committed
    /// row or under-count a table. That is the exact shape of the dirty-index
    /// window this census already guards for eager transaction writes, so the
    /// applier takes a hold for the tables it is publishing: every miss-based
    /// and cardinality fast path declines to the planner, which reads row
    /// storage and is already exact. Counted like one transaction.
    pub(crate) fn hold_for_replay(self: &Arc<Self>, tables: Vec<String>, every_table: bool) -> UncommittedWriteHold {
        self.hold(CensusMembership {
            counted: true,
            unattributed: every_table,
            tables_written: tables.clone(),
            tables_removed: tables.clone(),
            tables_pk_removed: tables,
        })
    }

    /// Stamp an optimistic cardinality probe for `table`. Validate after the index read
    /// AND after checking that `table` still has no staged writes.
    pub(crate) fn cardinality_generation_for_table(&self, table: &str) -> u64 {
        let base = self.unattributed_generation.load(Ordering::Acquire);
        let tbl_gen = self
            .with_table_counts(table, false, |counts| {
                counts
                    .write_stripes
                    .iter()
                    .fold(0u64, |acc, s| acc.wrapping_add(s.generation.load(Ordering::Acquire)))
            })
            .unwrap_or(0);
        base.wrapping_add(tbl_gen)
    }

    /// An INSERT may add enforcing keys before its row reaches committed
    /// storage. Hold only cardinality slots: additions cannot cause a miss.
    pub(crate) fn hold_for_index_insert(self: &Arc<Self>, table: &str) -> UncommittedWriteHold {
        self.hold(CensusMembership {
            counted: true,
            tables_written: vec![table.to_string()],
            ..CensusMembership::default()
        })
    }

    /// Take a standalone set of census slots, released when the returned value
    /// drops. See [`UncommittedWriteHold`].
    fn hold(self: &Arc<Self>, membership: CensusMembership) -> UncommittedWriteHold {
        if membership.counted {
            self.enter(0);
        }
        if membership.unattributed {
            self.enter_unattributed();
        }
        for table in &membership.tables_written {
            self.enter_table_write(table);
        }
        for table in &membership.tables_removed {
            self.enter_table_removal(table);
        }
        for table in &membership.tables_pk_removed {
            self.enter_table_pk_removal(table);
        }
        UncommittedWriteHold {
            census: Arc::clone(self),
            membership,
        }
    }
}

/// The exact set of census slots one transaction holds. Used to hand an
/// identical set to an [`UncommittedWriteHold`].
#[derive(Debug, Default, Clone)]
struct CensusMembership {
    counted: bool,
    unattributed: bool,
    tables_written: Vec<String>,
    tables_removed: Vec<String>,
    tables_pk_removed: Vec<String>,
}

/// A standalone copy of one transaction's census membership, released on `Drop`.
///
/// For the one case a `Transaction`'s own membership cannot cover: a COMMIT
/// that FAILS. `commit_with_timestamp` consumes the transaction, so by the time
/// the caller learns the commit failed the transaction (and its census slots)
/// are already gone — while its eager ART index entries are still in place,
/// waiting for the caller to replay the undo log. Holding one of these across
/// the commit keeps the fast paths off the index until that undo has run. It
/// takes the SAME per-table slots the transaction held, so the narrowing is
/// preserved across the window.
#[derive(Debug)]
pub struct UncommittedWriteHold {
    census: Arc<UncommittedWriteCensus>,
    membership: CensusMembership,
}

impl Drop for UncommittedWriteHold {
    fn drop(&mut self) {
        for table in &self.membership.tables_pk_removed {
            self.census.leave_table_pk_removal(table);
        }
        for table in &self.membership.tables_removed {
            self.census.leave_table_removal(table);
        }
        self.census.leave_tables_written(&self.membership.tables_written);
        if self.membership.unattributed {
            self.census.leave_unattributed();
        }
        if self.membership.counted {
            self.census.leave(0);
        }
    }
}

/// Shards of a transaction's own concurrent maps and sets. dashmap's default is
/// four per CPU (128 on a 32-CPU host), and counting, walking or clearing a map
/// visits every shard: a commit did that several times over maps holding a few
/// keys, staged by the transaction's own statements, and every transaction —
/// each autocommit statement's own included — allocated every shard of each map
/// as it began. A few shards serve them.
const TXN_MAP_SHARDS: usize = 2;

#[derive(Debug)]
struct LazyWriteSet(OnceLock<DashMap<Key, Option<Vec<u8>>>>);

static EMPTY_WRITE_SET: OnceLock<DashMap<Key, Option<Vec<u8>>>> = OnceLock::new();

enum LazyWriteSetIter<'a> {
    Empty,
    Active(dashmap::iter::Iter<'a, Key, Option<Vec<u8>>>),
}

impl<'a> Iterator for LazyWriteSetIter<'a> {
    type Item = dashmap::mapref::multiple::RefMulti<'a, Key, Option<Vec<u8>>>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Empty => None,
            Self::Active(it) => it.next(),
        }
    }
}

enum LazyWriteSetIterMut<'a> {
    Empty,
    Active(dashmap::iter::IterMut<'a, Key, Option<Vec<u8>>>),
}

impl<'a> Iterator for LazyWriteSetIterMut<'a> {
    type Item = dashmap::mapref::multiple::RefMutMulti<'a, Key, Option<Vec<u8>>>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Empty => None,
            Self::Active(it) => it.next(),
        }
    }
}

impl LazyWriteSet {
    const fn new() -> Self {
        Self(OnceLock::new())
    }

    #[inline]
    fn get(&self, key: &[u8]) -> Option<dashmap::mapref::one::Ref<'_, Key, Option<Vec<u8>>>> {
        self.0.get().and_then(|m| m.get(key))
    }

    #[inline]
    fn contains_key(&self, key: &[u8]) -> bool {
        self.0.get().is_some_and(|m| m.contains_key(key))
    }

    #[inline]
    #[allow(clippy::option_option)]
    fn insert(&self, key: Key, value: Option<Vec<u8>>) -> Option<Option<Vec<u8>>> {
        self.0
            .get_or_init(|| DashMap::with_shard_amount(TXN_MAP_SHARDS))
            .insert(key, value)
    }

    #[inline]
    fn remove(&self, key: &[u8]) -> Option<(Key, Option<Vec<u8>>)> {
        self.0.get().and_then(|m| m.remove(key))
    }

    #[inline]
    fn clear(&self) {
        if let Some(m) = self.0.get() {
            m.clear();
        }
    }

    #[inline]
    fn retain(&self, f: impl FnMut(&Key, &mut Option<Vec<u8>>) -> bool) {
        if let Some(m) = self.0.get() {
            m.retain(f);
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.0.get().is_none_or(DashMap::is_empty)
    }

    #[inline]
    fn len(&self) -> usize {
        self.0.get().map_or(0, DashMap::len)
    }

    #[inline]
    fn iter(&self) -> LazyWriteSetIter<'_> {
        match self.0.get() {
            Some(m) => LazyWriteSetIter::Active(m.iter()),
            None => LazyWriteSetIter::Empty,
        }
    }

    #[inline]
    fn iter_mut(&self) -> LazyWriteSetIterMut<'_> {
        match self.0.get() {
            Some(m) => LazyWriteSetIterMut::Active(m.iter_mut()),
            None => LazyWriteSetIterMut::Empty,
        }
    }

    #[inline]
    fn as_dashmap(&self) -> &DashMap<Key, Option<Vec<u8>>> {
        self.0
            .get()
            .unwrap_or_else(|| EMPTY_WRITE_SET.get_or_init(|| DashMap::with_shard_amount(TXN_MAP_SHARDS)))
    }
}

/// A transaction's own set of table names: a lightweight lock-protected `Vec`
/// that avoids eager multi-shard `DashMap` allocations per transaction.
#[derive(Debug)]
struct TxnSet(RwLock<Vec<String>>);

impl TxnSet {
    fn new() -> Self {
        Self(RwLock::new(Vec::new()))
    }

    fn contains(&self, name: &str) -> bool {
        self.0.read().iter().any(|s| s == name)
    }

    /// `true` when `name` was not in the set yet.
    fn insert(&self, name: String) -> bool {
        let mut guard = self.0.write();
        if guard.iter().any(|s| s == &name) {
            return false;
        }
        guard.push(name);
        true
    }

    fn read_guard(&self) -> parking_lot::RwLockReadGuard<'_, Vec<String>> {
        self.0.read()
    }

    fn clear(&self) {
        self.0.write().clear();
    }

    fn is_empty(&self) -> bool {
        self.0.read().is_empty()
    }
}

/// One transaction's membership in an [`UncommittedWriteCensus`].
///
/// Owned by the `Transaction` itself, so membership ends on EVERY exit path —
/// commit, rollback, and a transaction dropped on an error path — through the
/// transaction's `Drop`. Exactness does not depend on finding every
/// commit/rollback/cleanup call site: it depends on Rust running `Drop` exactly
/// once for a value with a single owner, which `Transaction` is (it is not
/// `Clone`).
///
/// Every arming site is "insert into MY OWN set, and touch the shared census
/// only if the insert was the one that added it" — `DashSet::insert` returns
/// `false` for a value already present, atomically, so two threads staging the
/// same table for the same transaction cannot both arm a counter.
#[derive(Debug)]
struct TableWriteHold {
    name: String,
    counts: Arc<TableWriteCensus>,
    active: bool,
}

#[derive(Debug)]
struct WriteCensusGate {
    census: Arc<UncommittedWriteCensus>,
    stripe: usize,
    /// Only first enrollment is serialized. A ready flag/set entry is
    /// published after the shared census has become visible to readers.
    enrollment: Mutex<()>,
    /// Holds the global `open` slot.
    counted: AtomicBool,
    /// True once this transaction armed any `tables_removed` or `tables_pk_removed` slot.
    has_removals: AtomicBool,
    /// Holds the `unattributed` slot (a staged key with no attributable table).
    unattributed: AtomicBool,
    /// Tables whose `writes` slot this transaction holds (cached across recycled RC txns).
    tables_written: RwLock<Vec<TableWriteHold>>,
    /// Tables whose `removals` slot this transaction holds.
    tables_removed: TxnSet,
    /// Tables whose PRIMARY KEY index had a key removed by this transaction.
    tables_pk_removed: TxnSet,
    /// Ordinary staged values do not arm autocommit membership. Eager index
    /// additions explicitly arm cardinality; removals also arm missing-key
    /// probes. See [`Transaction::set_removal_census`].
    removals_only: bool,
}

impl WriteCensusGate {
    fn new(census: Arc<UncommittedWriteCensus>) -> Self {
        let stripe = NEXT_CENSUS_GATE_STRIPE.fetch_add(1, Ordering::Relaxed) & (CENSUS_STRIPES - 1);
        Self {
            census,
            stripe,
            enrollment: Mutex::new(()),
            counted: AtomicBool::new(false),
            has_removals: AtomicBool::new(false),
            unattributed: AtomicBool::new(false),
            tables_written: RwLock::new(Vec::new()),
            tables_removed: TxnSet::new(),
            tables_pk_removed: TxnSet::new(),
            removals_only: false,
        }
    }

    /// Called on every staged write; does work only for the first one. A
    /// removals-only gate is counted by its first removal instead.
    #[inline]
    fn note_write(&self) {
        if self.removals_only {
            return;
        }
        self.arm_counted();
    }

    fn arm_counted(&self) {
        if self.counted.load(Ordering::Acquire) {
            return;
        }
        let _enrollment = self.enrollment.lock();
        self.arm_counted_locked();
    }

    fn arm_counted_locked(&self) {
        if !self.counted.load(Ordering::Relaxed) {
            self.census.enter(self.stripe);
            self.counted.store(true, Ordering::Release);
        }
    }

    /// This transaction has staged a write for `table` (it may have ADDED index
    /// keys). Called once per table — from the branch that discovers the table
    /// is new to this transaction — so it is off the per-row path. A no-op for
    /// a removals-only gate.
    fn note_table_write(&self, table: &str) {
        if self.removals_only {
            return;
        }
        self.arm_table_write(table);
    }

    fn arm_table_write(&self, table: &str) {
        #[cfg(test)]
        super::art_manager::test_at_cardinality_enrollment_attempt(table);
        if self.tables_written.read().iter().any(|h| h.active && h.name == table) {
            return;
        }
        let _enrollment = self.enrollment.lock();
        let mut tw = self.tables_written.write();
        if tw.iter().any(|h| h.active && h.name == table) {
            return;
        }
        #[cfg(test)]
        super::art_manager::test_before_cardinality_enrollment(table);
        self.arm_counted_locked();
        if let Some(existing) = tw.iter_mut().find(|h| h.name == table) {
            self.census.enter_table_write_existing(&existing.counts, self.stripe);
            existing.active = true;
        } else {
            let counts = self.census.enter_table_write_arc(table, self.stripe);
            tw.push(TableWriteHold {
                name: table.to_string(),
                counts,
                active: true,
            });
        }
    }

    /// This transaction has REMOVED index entries for `table` (a staged DELETE,
    /// or an UPDATE that moved an indexed value). Cheap repeat calls: one
    /// `DashSet` probe, on the delete/update path only.
    fn note_table_removal(&self, table: &str) {
        if self.tables_removed.contains(table) {
            return;
        }
        self.arm_table_write(table);
        let _enrollment = self.enrollment.lock();
        if !self.tables_removed.contains(table) {
            self.census.enter_table_removal(table);
            self.tables_removed.insert(table.to_string());
            self.has_removals.store(true, Ordering::Release);
        }
    }

    #[inline]
    fn has_table_removal(&self, table: &str) -> bool {
        self.has_removals.load(Ordering::Acquire) && self.tables_removed.contains(table)
    }

    fn note_table_pk_removal(&self, table: &str) {
        if self.tables_pk_removed.contains(table) {
            return;
        }
        self.arm_table_write(table);
        let _enrollment = self.enrollment.lock();
        if !self.tables_pk_removed.contains(table) {
            self.census.enter_table_pk_removal(table);
            self.tables_pk_removed.insert(table.to_string());
            self.has_removals.store(true, Ordering::Release);
        }
    }

    #[inline]
    fn has_table_pk_removal(&self, table: &str) -> bool {
        self.has_removals.load(Ordering::Acquire) && self.tables_pk_removed.contains(table)
    }

    #[inline]
    fn has_unattributed(&self) -> bool {
        self.unattributed.load(Ordering::Acquire)
    }

    /// This transaction staged a key that could not be attributed to a table.
    /// Fail-closed: every table now reports staged writes AND staged removals
    /// until this transaction ends. A no-op for a removals-only gate, which
    /// answers for index removals only (they always name their table).
    fn note_unattributed(&self) {
        if self.removals_only || self.unattributed.load(Ordering::Acquire) {
            return;
        }
        let _enrollment = self.enrollment.lock();
        if !self.unattributed.load(Ordering::Relaxed) {
            self.arm_counted_locked();
            self.census.enter_unattributed();
            self.unattributed.store(true, Ordering::Release);
        }
    }

    /// The exact set of slots this transaction currently holds.
    fn membership(&self) -> CensusMembership {
        CensusMembership {
            counted: self.counted.load(Ordering::Acquire),
            unattributed: self.unattributed.load(Ordering::Acquire),
            tables_written: self
                .tables_written
                .read()
                .iter()
                .filter(|h| h.active)
                .map(|h| h.name.clone())
                .collect(),
            tables_removed: self.tables_removed.read_guard().clone(),
            tables_pk_removed: self.tables_pk_removed.read_guard().clone(),
        }
    }

    /// Idempotent: leaves every slot exactly once, however this transaction ends.
    fn release(&self) {
        if !self.counted.load(Ordering::Acquire)
            && !self.has_removals.load(Ordering::Acquire)
            && !self.unattributed.load(Ordering::Acquire)
        {
            return;
        }
        if self.has_removals.swap(false, Ordering::AcqRel) {
            for table in self.tables_pk_removed.read_guard().iter() {
                self.census.leave_table_pk_removal(table);
            }
            self.tables_pk_removed.clear();
            for table in self.tables_removed.read_guard().iter() {
                self.census.leave_table_removal(table);
            }
            self.tables_removed.clear();
        }
        {
            let mut tw = self.tables_written.write();
            if !tw.is_empty() {
                let idx = self.stripe & (CENSUS_STRIPES - 1);
                for hold in tw.iter_mut() {
                    if hold.active {
                        hold.active = false;
                        if let Some(st) = hold.counts.write_stripes.get(idx) {
                            st.generation.fetch_add(1, Ordering::AcqRel);
                            UncommittedWriteCensus::decrement(&st.writes);
                        }
                    }
                }
                if tw.len() > 16 {
                    tw.truncate(16);
                }
            }
        }
        if self.unattributed.load(Ordering::Acquire) && self.unattributed.swap(false, Ordering::AcqRel) {
            self.census.leave_unattributed();
        }
        if self.counted.load(Ordering::Acquire) && self.counted.swap(false, Ordering::AcqRel) {
            self.census.leave(self.stripe);
        }
    }
}

/// What a transaction has staged under one key ([`Transaction::read_staged`]).
enum StagedValue {
    /// Nothing: the committed value is the answer.
    Nothing,
    /// This value.
    Put(Vec<u8>),
    /// A delete.
    Deleted,
}

/// What a staged key does to the table's ART indexes: `Value` can only ADD keys
/// (an INSERT, or an UPDATE's new row), `Tombstone` REMOVES the row and its
/// keys. The distinction is what keeps a staged INSERT from slowing down every
/// missing-key lookup in the process — see [`UncommittedWriteCensus`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum StagedKey {
    Value,
    Tombstone,
}

/// Transaction state captured by a SAVEPOINT.
#[derive(Clone, Default)]
pub struct TransactionSavepointSnapshot {
    write_set: Vec<(Key, Option<Vec<u8>>)>,
    insert_log_len: usize,
    insert_log_copy: Option<Vec<(Key, Vec<u8>)>>,
    ddl_journal_len: usize,
    /// sprinter 6bc4a4040eb7 (B2): how many branch key claims the
    /// transaction held at the savepoint.
    branch_claims_len: usize,
    /// How many [`Transaction::log_on_commit`] operations preceded it.
    commit_wal_ops_len: usize,
    after_commit_len: usize,
    rollback_actions_len: usize,
    holds_index_keys: bool,
    deferred_parent_fk_checks_len: usize,
    fk_check_timing: u8,
    named_fk_check_timing: std::collections::HashMap<crate::fk_update::FkTimingKey, bool>,
    /// Spec R5.4 (review F9): how many rows the transaction held locked
    /// ([`Transaction::release_row_locks_after_savepoint`]).
    row_locks_len: usize,
    staged_deltas_len: usize,
    non_escrow_tables: Vec<String>,
    noted_shard_writes: Option<crate::shard::guard::NotedShardWrites>,
}

/// One entry of a transaction's savepoint stack.
///
/// # Why the stack lives on the TRANSACTION
///
/// sprinter 37a5968e7698 / afed6c8e8d1d. It used to be ONE
/// `Arc<RwLock<Vec<..>>>` on `EmbeddedDatabase`, shared by the global `BEGIN`
/// slot, the RAII `begin_transaction()` handle and every wire session at once,
/// and cleared only by the handle's `Drop`. Two consequences, both reported:
/// one connection could `RELEASE` or `ROLLBACK TO` another's savepoint, and a
/// savepoint outlived the transaction that established it, so
/// `BEGIN; SAVEPOINT s; ROLLBACK; BEGIN; ROLLBACK TO SAVEPOINT s` restored a
/// DEAD transaction's write set into a live one.
///
/// PostgreSQL destroys savepoints at COMMIT and at ROLLBACK, so the transaction
/// — not the session, and not the engine handle — is the correct owner: a
/// session-scoped stack would still have to be cleared by hand at every
/// transaction exit, and the state an entry carries is meaningful against no
/// other transaction anyway. A snapshot of THIS transaction's write set, and a
/// length into the owning engine's ART/vector undo log for THIS transaction,
/// cannot be applied to any other. Living here means `Transaction::drop` — the
/// one exit every path shares (see the `write_census` field, which makes the
/// same argument) — destroys them, with no clear-site census to keep in sync.
#[derive(Clone)]
struct SavepointEntry {
    /// The savepoint's name exactly as the planner produced it.
    name: String,
    /// The write set / `insert_log` position at establishment time.
    snapshot: TransactionSavepointSnapshot,
    /// The owning engine's ART/vector undo-log length at establishment time.
    art_undo_len: usize,
    /// GH#40: how many NOTIFYs the block had queued at establishment time.
    notify_len: usize,
}

impl Transaction {
    /// Create a new transaction (backwards compatible)
    pub fn new(
        db: Arc<DB>,
        gate: Arc<WriteGate>,
        snapshot_id: SnapshotId,
        snapshot_manager: Arc<SnapshotManager>,
    ) -> Result<Self> {
        // Module-scope [`TXN_COUNTER`] — shared with `new_with_session`. Read
        // its doc comment before touching this.
        let transaction_id = TXN_COUNTER.fetch_add(1, Ordering::SeqCst);

        debug!(
            txn_id = transaction_id,
            snapshot_id = snapshot_id,
            "Transaction started (legacy mode)"
        );

        Ok(Self {
            db,
            gate,
            snapshot: Snapshot::new(snapshot_id),
            snapshot_ts: AtomicU64::new(snapshot_id),
            snapshot_generation: AtomicU64::new(0),
            transaction_id,
            store_view: parking_lot::Mutex::new(snapshot_manager.store_view()),
            snapshot_manager,
            write_set: LazyWriteSet::new(),
            write_set_nonempty: AtomicBool::new(false),
            pre_images: OnceLock::new(),
            insert_log: RwLock::new(Vec::new()),
            announced: AtomicU8::new(ANNOUNCED_NONE),
            announced_seq: AtomicU64::new(u64::MAX),
            row_counter_stages: RwLock::new(std::collections::HashMap::new()),
            written_tables: TxnSet::new(),
            has_unattributed_writes: AtomicBool::new(false),
            state: AtomicU8::new(TransactionState::Active.to_u8()),
            session_id: None,
            isolation_level: IsolationLevel::ReadCommitted,
            lock_manager: None,
            acquired_locks: RwLock::new(Vec::new()),
            dirty_tracker: None,
            versioning_enabled: true,
            rocksdb_wal_enabled: true,
            wal: None,
            logical_wal_sync: false,
            dml_logical_wal_enabled: true,
            statement_wal: None,
            commit_wal_ops: RwLock::new(Vec::new()),
            after_commit: parking_lot::Mutex::new(Vec::new()),
            vector_rows: OnceLock::new(),
            rollback_actions: parking_lot::Mutex::new(Vec::new()),
            end_actions: parking_lot::Mutex::new(Vec::new()),
            rows_landing: OnceLock::new(),
            done_once: parking_lot::Mutex::new(Vec::new()),
            deferred_parent_fk_checks: parking_lot::Mutex::new(Vec::new()),
            fk_check_timing: AtomicU8::new(0),
            named_fk_check_timing: parking_lot::Mutex::new(std::collections::HashMap::new()),
            sync_commit: false,
            group_committer: None,
            row_cache: None,
            write_watermarks: None,
            conflict_registry: None,
            conflict_validation: false,
            validating_registration: None,
            own_history_cuts: parking_lot::Mutex::new(Vec::new()),
            gc_pin_slot: None,
            key_manager: None,
            sql_aborted: AtomicBool::new(false),
            branch_binding: parking_lot::Mutex::new(None),
            write_census: None,
            table_locks: None,
            raw_table_locks: OnceLock::new(),
            savepoints: RwLock::new(Vec::new()),
            implicit_savepoint: parking_lot::Mutex::new(None),
            has_implicit_savepoint: AtomicBool::new(false),
            branch_staged: parking_lot::Mutex::new(super::BranchStagedWrites::default()),
            branch_staged_touched: AtomicBool::new(false),
            branch_claims: parking_lot::Mutex::new(Vec::new()),
            row_locks: None,
            held_rows: Arc::new(parking_lot::Mutex::new(Vec::new())),
            derive_wal_at_commit: AtomicBool::new(false),
            derive_wal_sync: AtomicBool::new(false),
            bound_to_thread: AtomicBool::new(false),
            statement_scoped: false,
            reads_its_snapshot: AtomicBool::new(false),
            snapshot_reads: std::sync::atomic::AtomicU32::new(0),
            staged_bytes: AtomicUsize::new(0),
            holds_index_keys: AtomicBool::new(false),
            serializable_registry: None,
            serializable_txn: parking_lot::Mutex::new(None),
            has_serializable_txn: AtomicBool::new(false),
            read_only_mode: AtomicBool::new(false),
            stmt_view_active: AtomicBool::new(false),
            stmt_insert_log_mark: AtomicUsize::new(0),
            stmt_shadow: parking_lot::Mutex::new(std::collections::HashMap::new()),
            ddl_row_masks: parking_lot::Mutex::new(std::collections::HashMap::new()),
            ddl_journal: OnceLock::new(),
            engine_weak: None,
            noted_shard_writes: parking_lot::Mutex::new(None),
            rc_snapshot_stale: AtomicBool::new(false),
            last_staged_tuple: parking_lot::Mutex::new(None),
            pending_sst_copies: RwLock::new(Vec::new()),
            has_pending_sst: AtomicBool::new(false),
            staged_deltas: parking_lot::Mutex::new(Vec::new()),
            has_staged_deltas: AtomicBool::new(false),
            stmt_deltas_mark: AtomicUsize::new(0),
            escrow_commits: parking_lot::Mutex::new(Vec::new()),
            non_escrow_tables: parking_lot::Mutex::new(Vec::new()),
            had_commit_wal: AtomicBool::new(false),
        })
    }

    /// HDB-008: record that a statement inside this transaction failed.
    ///
    /// Until a ROLLBACK (the whole transaction) or a successful
    /// `ROLLBACK TO SAVEPOINT`, every other statement is refused with
    /// SQLSTATE 25P02 and `COMMIT` rolls back instead of committing —
    /// PostgreSQL's aborted-transaction-block semantics, owned by the engine
    /// so that EVERY caller gets them and not only the PostgreSQL wire.
    pub fn mark_sql_aborted(&self) {
        self.sql_aborted.store(true, Ordering::Release);
    }

    /// HDB-008: clear the aborted mark after a successful
    /// `ROLLBACK TO SAVEPOINT` — the one statement PostgreSQL allows inside an
    /// aborted block, and the one way back to a usable transaction without
    /// discarding the work that preceded the savepoint.
    pub fn clear_sql_aborted(&self) {
        self.sql_aborted.store(false, Ordering::Release);
    }

    /// HDB-008: is this transaction in the aborted (failed) SQL state?
    pub fn is_sql_aborted(&self) -> bool {
        self.sql_aborted.load(Ordering::Acquire)
    }

    /// sprinter 6bc4a4040eb7 (B1 second fix pass): record the branch binding
    /// this transaction was opened on (see the field). Set once, at `BEGIN`.
    pub fn capture_branch_binding(&self, binding: Option<Arc<crate::session::BranchBinding>>) {
        *self.branch_binding.lock() = binding;
    }

    /// The branch binding captured at `BEGIN` (`None` = main).
    pub fn captured_branch_binding(&self) -> Option<Arc<crate::session::BranchBinding>> {
        self.branch_binding.lock().clone()
    }

    /// sprinter 6bc4a4040eb7 (phase B2): keep a branch key claim until this
    /// transaction ends (see the `branch_claims` field).
    pub(crate) fn hold_branch_claim(&self, claim: super::BranchKeyClaim) {
        self.branch_claims.lock().push(claim);
    }

    /// sprinter 6bc4a4040eb7 (phase B2): this transaction's staged branch rows
    /// (see the `branch_staged` field). Locked briefly by the branch view; it
    /// may take the cached committed overlay's lock while holding this one,
    /// never the other way round.
    pub(crate) fn branch_staged(&self) -> parking_lot::MutexGuard<'_, super::BranchStagedWrites> {
        self.branch_staged_touched.store(true, Ordering::Release);
        self.branch_staged.lock()
    }

    /// sprinter 6bc4a4040eb7 (phase B2): what this transaction has STAGED for
    /// `key` — `Some(Some(value))` a staged value (plaintext; values are
    /// sealed only by the commit batch), `Some(None)` a staged delete, `None`
    /// nothing staged. The write set wins over the insert log, exactly as the
    /// commit batch applies them. The branch view (`super::BranchView`) reads a
    /// branch row through this so a transaction sees its own branch writes.
    // The two `None`s are different answers ("nothing staged" vs "staged delete").
    #[allow(clippy::option_option)]
    pub(crate) fn staged(&self, key: &[u8]) -> Option<Option<Vec<u8>>> {
        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        if self.write_set_nonempty.load(Ordering::Acquire) {
            if let Some(entry) = self.write_set.get(key) {
                return Some(entry.value().clone());
            }
        }
        let insert_log = self.insert_log.read();
        insert_log
            .iter()
            .rev()
            .find(|(logged_key, _)| logged_key.as_slice() == key)
            .map(|(_, value)| Some(value.clone()))
    }

    /// sprinter 6bc4a4040eb7 (phase B2): every staged entry whose key starts
    /// with `prefix`, with the same write-set-wins rule as [`Self::staged`].
    /// O(staged writes); the branch view calls it only to rebuild one table's
    /// staged-row index after a ROLLBACK TO SAVEPOINT rewound the write set
    /// (`branch_staged` is kept current as writes are staged otherwise).
    pub(crate) fn staged_with_prefix(&self, prefix: &[u8]) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        let mut out: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
        let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
        if self.write_set_nonempty.load(Ordering::Acquire) {
            for entry in self.write_set.iter() {
                if entry.key().starts_with(prefix) {
                    seen.insert(entry.key().clone());
                    out.push((entry.key().clone(), entry.value().clone()));
                }
            }
        }
        let insert_log = self.insert_log.read();
        for (key, value) in insert_log.iter().rev() {
            if key.starts_with(prefix) && seen.insert(key.clone()) {
                out.push((key.clone(), Some(value.clone())));
            }
        }
        out
    }

    /// This transaction's process-global id — the key the lock manager, the
    /// deadlock wait-for graph and every `txn_id = …` diagnostic use.
    ///
    /// Drawn from the single module-scope [`TXN_COUNTER`], so it is unique
    /// across EVERY constructor for the life of the process (sprinter
    /// 1b7141f517ce).
    pub fn transaction_id(&self) -> u64 {
        self.transaction_id
    }

    /// Attach the engine's TDE key manager so the commit batch seals the row
    /// values it writes (see the `key_manager` field docs).
    ///
    /// MUST be called for every transaction built against an encryption-enabled
    /// engine. A transaction without it writes row data in the clear, which is
    /// exactly the per-write-route encryption this field exists to remove; the
    /// five construction sites in the crate (`StorageEngine::begin_transaction`,
    /// `begin_autocommit_transaction`, the two `new_with_session` sites in
    /// `lib.rs`, and `BranchTransaction::new`) all call it.
    pub fn set_key_manager(&mut self, key_manager: Option<Arc<KeyManager>>) {
        self.key_manager = key_manager;
    }

    /// Enroll this transaction in the engine's uncommitted-write census (see
    /// [`UncommittedWriteCensus`]). Explicit transactions enroll every staged
    /// write. Autocommit uses explicit index-addition/removal enrollment so
    /// ordinary staged metadata does not arm unrelated tables.
    ///
    /// Enrollment costs nothing until the transaction stages its first write.
    ///
    /// MUST be called before the transaction stages anything. The per-table
    /// arming rides the branch that first sees a table (see
    /// `note_written_key`), so a write staged before enrollment would leave
    /// that table permanently unarmed for this transaction.
    pub fn set_write_census(&mut self, census: Arc<UncommittedWriteCensus>) {
        self.write_census = Some(WriteCensusGate::new(census));
    }

    /// Enroll an autocommit transaction without counting ordinary staged
    /// metadata. Eager additions explicitly take cardinality slots through
    /// `note_index_key_insertion`; removals also take the narrower miss slots.
    ///
    /// The eager ART maintenance does not wait for COMMIT in a statement
    /// transaction either: its DELETE / key-moving UPDATE / TRUNCATE takes the
    /// entries out at statement time and commits at the END of the statement,
    /// which for a multi-row statement is not an instant (seconds for a large
    /// `DELETE … WHERE`), and the statement can still fail and roll back after
    /// the removal (a later row's RESTRICT / UNIQUE / CHECK failure, a statement
    /// timeout or cancel). In that window a concurrent reader observed a
    /// committed row as absent: a branch's PRIMARY KEY / UNIQUE / FOREIGN KEY
    /// probe (`BranchView::rows_with_key` trusts main's index exactly when the
    /// removal census is clear — a branch could insert a duplicate of a row
    /// whose DELETE then rolled back) and main's own miss-based fast paths (a
    /// point lookup reported "no row" for a row that was never deleted).
    ///
    /// Only removals can make an index probe miss a committed row. An eager
    /// addition instead fences cardinality alone: an INSERT cannot cause a
    /// miss, but its reserved, uncommitted keys must not be counted. Both
    /// memberships last until committed publication or rejected-write undo.
    ///
    /// Same contract as `set_write_census`: call before anything is staged.
    pub fn set_removal_census(&mut self, census: Arc<UncommittedWriteCensus>) {
        let mut gate = WriteCensusGate::new(census);
        gate.removals_only = true;
        self.write_census = Some(gate);
    }

    /// Spec R5.1: this explicit transaction keeps table locks across its statements.
    pub(crate) fn set_table_locks(&mut self, locks: Arc<super::table_locks::TableLocks>) {
        self.table_locks = Some(super::table_locks::TransactionLocks::new(locks));
    }

    /// Spec R5.1: the statement on this thread acts for this transaction until the
    /// binding drops, so what it locks stays locked until the transaction ends. An
    /// autocommit transaction binds nothing: its statement's own scope is the owner.
    pub(crate) fn bind_table_locks(&self) -> super::table_locks::BoundLockOwner {
        match self.table_locks.as_ref().or_else(|| self.raw_table_locks.get()) {
            Some(locks) => locks.bind(),
            None => super::table_locks::BoundLockOwner::inert(),
        }
    }

    /// Spec R5.1: [`Self::bind_table_locks`], for a statement that may only read: it
    /// binds the transaction's owner if the transaction has one (it has written), and
    /// creates none. What the statement runs on this thread, a function body that
    /// writes included, then finds the transaction's locks as its own.
    pub(crate) fn bind_existing_table_locks(&self) -> super::table_locks::BoundLockOwner {
        match self.table_locks.as_ref().or_else(|| self.raw_table_locks.get()) {
            Some(locks) => locks.bind_existing(),
            None => super::table_locks::BoundLockOwner::inert(),
        }
    }

    /// Spec R5.1: a copy of what keeps this transaction's table locks, for work that
    /// outlives it: a FAILED commit consumes it, and the caller still has to replay
    /// its eager index undo with nobody else in the table. The sibling of
    /// [`Self::write_census_hold`].
    pub(crate) fn table_locks_hold(&self) -> Option<Arc<super::table_locks::TransactionLockHold>> {
        self.table_locks
            .as_ref()
            .or_else(|| self.raw_table_locks.get())
            .and_then(super::table_locks::TransactionLocks::hold_copy)
    }

    /// Lock before changing the write set, dirty tracker, or census. Explicit
    /// transactions retain their normal owner; an autocommit statement borrows
    /// its ambient Statement owner, or lazily retains an owner until commit.
    fn ensure_staged_table_shared(&self, table: &str) -> Result<()> {
        self.ensure_staged_table_shared_on_level(super::table_locks::MAIN_LEVEL, table)
    }

    fn ensure_staged_table_shared_on_level(&self, level: u64, table: &str) -> Result<()> {
        if level == super::table_locks::MAIN_LEVEL {
            self.refuse_rows_of_renamed(table)?;
        }
        if let Some(locks) = self.table_locks.as_ref().or_else(|| self.raw_table_locks.get()) {
            return locks.ensure_raw_write_shared(level, table);
        }
        let Some(set) = &self.row_locks else {
            return Ok(());
        };
        if set.table_locks.lock_raw_write_shared_in_statement(level, table)? {
            return Ok(());
        }
        self.raw_table_locks
            .get_or_init(|| super::table_locks::TransactionLocks::new(Arc::clone(&set.table_locks)))
            .ensure_raw_write_shared(level, table)
    }

    /// See `DdlJournal::refuse_rows_of_renamed`.
    #[inline]
    fn refuse_rows_of_renamed(&self, table: &str) -> Result<()> {
        match self.ddl_journal.get() {
            Some(journal) => journal.refuse_rows_of_renamed(table),
            None => Ok(()),
        }
    }

    /// Every nonempty table/column split is a possible owner, including a
    /// name a concurrent CREATE could introduce. Nested prefixes are already
    /// unique and sorted; borrow them so many colons cannot copy O(keylen²)
    /// bytes. Bound aggregate key-processing work before allocating the list
    /// or taking any lock, using the write group's existing resource ceiling.
    fn dictionary_owner_tables<'a>(&self, key: &'a [u8]) -> Result<Vec<&'a str>> {
        let suffix = key.strip_prefix(b"dict:").unwrap_or_default();
        let suffix = std::str::from_utf8(suffix).map_err(|_| Error::storage("invalid dictionary metadata name"))?;
        let limit = self.gate.write_group_ceiling();
        let mut work = key.len();
        let mut count = 0_usize;
        for (position, _) in suffix.match_indices(':') {
            if position != 0 && position + 1 < suffix.len() {
                work = work
                    .saturating_add(position)
                    .saturating_add(std::mem::size_of::<&str>());
                count = count.saturating_add(1);
                if work > limit {
                    return Err(Error::QueryExecution(format!(
                        "dictionary owner lock processing needs {work} bytes, {} (the limit is {limit}): nothing was staged",
                        crate::error::BRANCH_MATERIALIZE_TOO_LARGE_MARKER
                    )));
                }
            }
        }
        let mut owners = Vec::with_capacity(count);
        for (position, _) in suffix.match_indices(':') {
            if position != 0 && position + 1 < suffix.len() {
                owners.push(&suffix[..position]);
            }
        }
        Ok(owners)
    }

    fn enroll_staged_key(&self, key: &[u8]) -> Result<()> {
        if let Some(rest) = key.strip_prefix(b"data:") {
            if let Ok(text) = std::str::from_utf8(rest) {
                if let Some((table, _)) = text.rsplit_once(':') {
                    return self.ensure_staged_table_shared(table);
                }
            }
        }
        if let Some(table) = key.strip_prefix(b"counter:") {
            let table = std::str::from_utf8(table).map_err(|_| Error::storage("invalid row counter table name"))?;
            return self.ensure_staged_table_shared(table);
        }
        if !key.starts_with(b"dict:") {
            return Ok(());
        }
        let owners = self.dictionary_owner_tables(key)?;
        if owners.is_empty() {
            return Err(Error::storage("dictionary metadata must name a table and column"));
        }
        for table in &owners {
            self.ensure_staged_table_shared(table)?;
        }
        Ok(())
    }

    /// Spec R5.4 (P12): this transaction locks the rows it changes, on `locks`, and a
    /// commit that holds any takes its timestamp fresh from `clock`.
    pub fn set_row_locks(
        &mut self,
        locks: Arc<super::row_locks::RowLocks>,
        table_locks: Arc<super::table_locks::TableLocks>,
        clock: Arc<super::LogicalClock>,
    ) {
        self.row_locks = Some(RowLockSet {
            locks,
            table_locks,
            clock,
        });
    }

    /// Spec R5.4 (P12): lock row `row_id` of main's `table` for this transaction, until
    /// its commit is applied or it ends, waiting for another transaction's hold (READ
    /// COMMITTED's row lock). The caller then changes the row as it is NOW committed
    /// (`storage::row_locks`, "The protocol"). A no-op on a bare store.
    pub fn lock_row(&self, table: &str, row_id: u64) -> Result<()> {
        let _ = self.lock_row_returning_newly_acquired(table, row_id)?;
        Ok(())
    }

    /// Acquire the `READ COMMITTED` update lock on `(table, row_id)` and return `Ok(true)`
    /// iff this call newly acquired it (not previously held by `self`).
    pub(crate) fn lock_row_returning_newly_acquired(&self, table: &str, row_id: u64) -> Result<bool> {
        let Some(set) = &self.row_locks else {
            return Ok(false);
        };
        self.promote_escrow_for_row(table, row_id)?;
        let acquired = set
            .locks
            .lock(self.transaction_id, table, row_id, set.table_locks.row_lock_bounds())?;
        if acquired {
            self.held_rows.lock().push(super::row_locks::RowKey::new(table, row_id));
        }
        Ok(acquired)
    }

    /// Release a newly acquired lock when an uncontended probe discovers the row has no
    /// committed `data:` entry (foreign uncommitted insert).
    pub(crate) fn unlock_newly_acquired_row(&self, table: &str, row_id: u64) {
        let Some(set) = &self.row_locks else {
            return;
        };
        let target = super::row_locks::RowKey::new(table, row_id);
        let removed = {
            let mut held = self.held_rows.lock();
            if let Some(pos) = held.iter().rposition(|k| *k == target) {
                held.remove(pos);
                true
            } else {
                false
            }
        };
        if removed {
            set.locks.unlock_all(self.transaction_id, &[target]);
        }
    }

    /// Cache the committed `data:` pre-image of `key` on its first read under row lock
    /// so `commit` does not have to re-read `data:` from RocksDB to materialize history.
    #[inline]
    pub(crate) fn record_pre_image_if_absent(&self, key: Key, raw: Vec<u8>) {
        self.pre_images
            .get_or_init(|| DashMap::with_shard_amount(TXN_MAP_SHARDS))
            .entry(key)
            .or_insert(raw);
    }

    #[inline]
    pub(crate) fn has_pre_image_for_key(&self, key: &[u8]) -> bool {
        self.pre_images.get().is_some_and(|map| map.contains_key(key))
    }

    /// Acquire a `SELECT ... FOR UPDATE / FOR SHARE` row lock for this transaction under
    /// `wait_policy`. Returns `Ok(true)` if the row is now locked by this transaction, or
    /// `Ok(false)` if `SkipLocked` skipped an incompatibly-held row.
    pub fn lock_row_for_select(
        &self,
        branch_level: Option<u64>,
        table: &str,
        row_id: u64,
        mode: super::row_locks::RowLockMode,
        wait_policy: super::row_locks::RowLockWaitPolicy,
    ) -> Result<bool> {
        let Some(set) = &self.row_locks else {
            return Ok(true);
        };
        if branch_level.is_none() {
            self.promote_escrow_for_row(table, row_id)?;
        }
        let key = match branch_level {
            Some(level) => super::row_locks::RowKey::on_level(level, table, row_id),
            None => super::row_locks::RowKey::new(table, row_id),
        };
        match set.locks.lock_key_with_mode(
            self.transaction_id,
            key,
            table,
            row_id,
            mode,
            wait_policy,
            set.table_locks.row_lock_bounds(),
        )? {
            super::row_locks::RowLockOutcome::Acquired => {
                self.held_rows.lock().push(key);
                Ok(true)
            }
            super::row_locks::RowLockOutcome::AlreadyHeld => Ok(true),
            super::row_locks::RowLockOutcome::Skipped => Ok(false),
        }
    }

    /// Release a single row lock acquired by [`Self::lock_row_for_select`] when `EvalPlanQual`
    /// finds the row deleted or disqualified after waiting.
    pub fn unlock_row_for_select(&self, branch_level: Option<u64>, table: &str, row_id: u64) {
        let Some(set) = &self.row_locks else {
            return;
        };
        let key = match branch_level {
            Some(level) => super::row_locks::RowKey::on_level(level, table, row_id),
            None => super::row_locks::RowKey::new(table, row_id),
        };
        let mut held = self.held_rows.lock();
        if let Some(pos) = held.iter().rposition(|&k| k == key) {
            held.remove(pos);
            set.locks.unlock(self.transaction_id, key);
        }
    }

    /// Spec R5.4 (review F3): `true` the first time this transaction takes an index key
    /// out and holds it (`ArtIndexManager::on_delete_holding`): its caller then has
    /// the commit release them all, once (`after_commit`).
    pub fn first_index_key_hold(&self) -> bool {
        !self.holds_index_keys.swap(true, Ordering::AcqRel)
    }

    /// Spec R5.4 (review F5): [`Self::lock_row`] for row `row_id` of `table` on branch
    /// level `level`: a branch's rows are written by its own sessions, and two of them
    /// changing one row lost one change exactly as main's writers did.
    pub fn lock_branch_row(&self, level: u64, table: &str, row_id: u64) -> Result<()> {
        let Some(set) = &self.row_locks else {
            return Ok(());
        };
        let key = super::row_locks::RowKey::on_level(level, table, row_id);
        if set.locks.lock_key(
            self.transaction_id,
            key,
            table,
            row_id,
            set.table_locks.row_lock_bounds(),
        )? {
            self.held_rows.lock().push(key);
        }
        Ok(())
    }

    /// Spec R5.4 (review F6): hold the unique value `encoded` of `table` (an upsert's
    /// arbiter key, [`super::row_locks::RowKey::unique_value`]) for this transaction
    /// until it ends, waiting for another transaction's hold, bounded as a row lock.
    /// A no-op on a bare store.
    pub fn lock_unique_value(&self, table: &str, encoded: &[u8]) -> Result<()> {
        let Some(set) = &self.row_locks else {
            return Ok(());
        };
        let key = super::row_locks::RowKey::unique_value(table, encoded);
        if set
            .locks
            .lock_key(self.transaction_id, key, table, 0, set.table_locks.row_lock_bounds())?
        {
            self.held_rows.lock().push(key);
        }
        Ok(())
    }

    /// Spec R5.4: only the calling thread can end this transaction (the embedded
    /// handle's own `BEGIN`, whose `COMMIT` only the thread that opened it may run).
    /// A statement on this thread that would wait for one of its rows is refused at
    /// once (40001) instead of waiting for itself until `lock_timeout`.
    pub fn bind_row_locks_to_this_thread(&self) {
        if let Some(set) = &self.row_locks {
            set.locks.bind_owner_to_this_thread(self.transaction_id);
            self.bound_to_thread.store(true, Ordering::Release);
        }
    }

    /// This is one autocommit statement's own transaction, which that statement
    /// commits or rolls back (`StorageEngine::begin_autocommit_transaction`).
    pub fn mark_statement_scoped(&mut self) {
        self.statement_scoped = true;
    }

    /// Until the result drops, a statement reads what this transaction's snapshot holds,
    /// also where the snapshot is as new as the statement and the newest rows would do: they
    /// are moving between the partitions it reads one after the other.
    ///
    /// A read within a statement that does so already reads the same snapshot, on a standby
    /// the same view of the store: the rows of both make one result.
    pub(crate) fn read_only_its_snapshot(&self) -> ReadsItsSnapshot<'_> {
        if self.snapshot_reads.fetch_add(1, Ordering::Relaxed) == 0 {
            self.renew_store_view();
        }
        ReadsItsSnapshot {
            transaction: self,
            before: self.reads_its_snapshot.swap(true, Ordering::Relaxed),
        }
    }

    /// Until [`Self::read_its_snapshot_again`]: read the newest rows after all, for a part
    /// of the statement that finds out by itself whether rows moved meanwhile. The snapshot
    /// stays the one it is.
    pub(crate) fn read_the_newest_rows(&self) {
        self.reads_its_snapshot.store(false, Ordering::Relaxed);
    }

    /// The end of [`Self::read_the_newest_rows`].
    pub(crate) fn read_its_snapshot_again(&self) {
        self.reads_its_snapshot.store(true, Ordering::Relaxed);
    }

    /// What this transaction reads on a physical standby. `None` on any other database:
    /// there it reads the versions at its snapshot timestamp.
    #[inline]
    pub(crate) fn store_view(&self) -> Option<Arc<StoreView>> {
        if !self.snapshot_manager.follows_a_primary() {
            return None;
        }
        let mut view = self.store_view.lock();
        if view.is_none() {
            *view = self.snapshot_manager.store_view();
        }
        view.clone()
    }

    /// Read the store as it is now from here on. After the snapshot timestamp has moved:
    /// what the write log has at a later timestamp may be missing from the view, never what
    /// it has at an earlier one.
    fn renew_store_view(&self) {
        if self.snapshot_manager.follows_a_primary() {
            *self.store_view.lock() = self.snapshot_manager.store_view();
        }
    }

    #[inline]
    pub(crate) fn reads_its_snapshot(&self) -> bool {
        self.reads_its_snapshot.load(Ordering::Relaxed)
    }

    /// Is this one autocommit statement's own transaction? Such a statement's
    /// TRUNCATE clears the table's indexes once its commit is written
    /// (`Transaction::after_commit`) instead of removing each row with an undo entry.
    pub fn is_statement_scoped(&self) -> bool {
        self.statement_scoped
    }

    /// Spec R5.4: does this transaction keep its snapshot for the whole of it, and
    /// validate its writes at COMMIT (REPEATABLE READ, SERIALIZABLE, the embedded
    /// handle's own)? Such a transaction never re-evaluates a row that moved under it:
    /// that is a serialization failure.
    pub fn validates_writes(&self) -> bool {
        self.conflict_validation
    }

    /// Spec R5.4: how many rows this transaction holds locked. A test surface.
    pub fn row_locks_held(&self) -> usize {
        self.held_rows.lock().len()
    }

    /// Spec R5.4: keep this transaction's row locks past its end, until the returned
    /// hold drops (see [`RowLockHold`]). `None` when it holds none, or on a bare store.
    pub fn row_locks_hold(&self) -> Option<RowLockHold> {
        let set = self.row_locks.as_ref()?;
        Some(RowLockHold {
            locks: Arc::clone(&set.locks),
            owner: self.transaction_id,
            rows: Arc::clone(&self.held_rows),
        })
    }

    /// Spec R5.4: let every row lock go. After the commit's write is visible and the
    /// written tables' change epochs moved, or when the transaction ends.
    fn release_row_locks(&self) {
        let Some(set) = &self.row_locks else {
            return;
        };
        let escrow_commits = std::mem::take(&mut *self.escrow_commits.lock());
        for mc in escrow_commits {
            set.locks.finish_escrow_commit(
                self.transaction_id,
                mc.key,
                mc.pos_added,
                mc.neg_added,
                Some(super::row_locks::CachedEscrowUpdate {
                    non_escrow_epoch: mc.expected_non_escrow_epoch,
                    schema_gen: mc.schema_gen,
                    col_idx: mc.col_idx,
                    is_int4: mc.is_int4,
                    new_val: mc.new_val,
                    hot_version_ready_epoch: None,
                    tuple: Some(mc.new_tuple),
                    raw_bytes: Some(mc.new_raw),
                    raw_val_offset: mc.raw_val_offset,
                }),
            );
        }
        let keys = std::mem::take(&mut *self.held_rows.lock());
        if !keys.is_empty() {
            set.locks.unlock_all(self.transaction_id, &keys);
        }
    }

    /// Spec R5.4: a commit that holds row locks commits ABOVE every earlier writer of
    /// those rows, which committed before this transaction could lock them: a fresh
    /// timestamp, announced in flight inside the clock's lock exactly as
    /// `StorageEngine::next_commit_timestamp` announces one. An autocommit statement
    /// otherwise commits at its snapshot's timestamp, which may be below the commit of
    /// the transaction it waited for, and its version would sort under that one.
    ///
    /// A commit that stages a row write takes one too, even without row locks: at
    /// its snapshot's timestamp it would be neither announced nor above snapshots
    /// taken since, and a REPEATABLE READ reader that began in between would see its
    /// rows appear.
    fn fresh_commit_timestamp(&self) -> Option<u64> {
        // Not for a transaction that cannot commit: `commit_with_timestamp` refuses it
        // before it would end an announcement made here.
        let has_escrow = !self.escrow_commits.lock().is_empty() || self.has_staged_deltas.load(Ordering::Acquire);
        let no_held_rows = self.held_rows.lock().is_empty() && !has_escrow;
        if !self.is_active() || (no_held_rows && !self.has_staged_row_writes()) {
            return None;
        }
        let set = self.row_locks.as_ref()?;
        let hold_empty = self.held_rows.lock().is_empty() && !has_escrow;
        let (ts, ()) = set.clock.allocate_with(|ts| {
            if hold_empty {
                self.announce_insert_commit(ts);
            } else {
                self.announce_commit(ts);
            }
        });
        Some(ts)
    }

    /// Announce `commit_ts` in flight. The caller holds the engine clock's lock and
    /// allocated `commit_ts` under it. A commit with write-set keys goes to the
    /// conflict registry's ledger, which every new snapshot waits for; one that
    /// stages only INSERT rows (`insert_log`) goes to its INSERT-only ledger, which
    /// only a snapshot kept across statements waits for
    /// (`WriteConflictRegistry::repeatable_snapshot_barrier`). Retired by
    /// [`Self::retire_announcement`] on every exit of the commit.
    pub(crate) fn announce_commit(&self, commit_ts: u64) {
        let Some(registry) = &self.conflict_registry else {
            return;
        };
        if self.write_set_nonempty.load(Ordering::Acquire) || self.has_staged_deltas.load(Ordering::Acquire) {
            let seq = registry.begin_commit_with_seq(commit_ts);
            self.announced_seq.store(seq, Ordering::Relaxed);
            self.announced.store(ANNOUNCED_WRITES, Ordering::Release);
        } else if !self.insert_log.read().is_empty() || self.has_pending_sst.load(Ordering::Acquire) {
            let seq = registry.begin_insert_commit_with_seq(commit_ts).unwrap_or(u64::MAX);
            self.announced_seq.store(seq, Ordering::Relaxed);
            self.announced.store(ANNOUNCED_INSERTS, Ordering::Release);
        }
    }

    /// Announce `commit_ts` of a commit that holds no row lock in the INSERT-only
    /// ledger, whatever it staged (caller holds the clock's lock, as for
    /// [`Self::announce_commit`]). Such a commit changes no existing row a reader
    /// could have locked: an autocommit INSERT statement that is not served by a
    /// fast path. Until 4.42.2 it committed at its snapshot timestamp unannounced;
    /// only snapshots kept across statements need to wait for it, and per-statement
    /// snapshots of concurrent INSERT statements must not.
    fn announce_insert_commit(&self, commit_ts: u64) {
        let Some(registry) = &self.conflict_registry else {
            return;
        };
        if self.has_staged_row_writes() {
            let seq = registry.begin_insert_commit_with_seq(commit_ts).unwrap_or(u64::MAX);
            self.announced_seq.store(seq, Ordering::Relaxed);
            self.announced.store(ANNOUNCED_INSERTS, Ordering::Release);
        }
    }

    /// Retire the announcement [`Self::announce_commit`] made, if any. Idempotent.
    fn retire_announcement(&self, commit_ts: u64) {
        let Some(registry) = &self.conflict_registry else {
            return;
        };
        let seq = self.announced_seq.swap(u64::MAX, Ordering::Relaxed);
        let seq_hint = (seq != u64::MAX).then_some(seq);
        match self.announced.swap(ANNOUNCED_NONE, Ordering::AcqRel) {
            ANNOUNCED_WRITES => registry.end_commit_with_seq(commit_ts, seq_hint),
            ANNOUNCED_INSERTS => registry.end_insert_commit_with_seq(commit_ts, seq_hint),
            _ => {}
        }
    }

    /// True once this transaction has staged a write and is therefore counted
    /// by the engine census. Diagnostic/test accessor.
    pub fn is_counted_by_write_census(&self) -> bool {
        self.write_census
            .as_ref()
            .is_some_and(|gate| gate.counted.load(Ordering::Acquire))
    }

    /// Take a standalone copy of this transaction's census membership, to keep
    /// the fast paths off its tables across work that outlives the transaction
    /// object — specifically a FAILED commit, after which the caller still has
    /// to replay the eager ART undo log. `None` when this transaction holds no
    /// census slots. See [`UncommittedWriteHold`].
    pub fn write_census_hold(&self) -> Option<UncommittedWriteHold> {
        let gate = self.write_census.as_ref()?;
        let membership = gate.membership();
        if !membership.counted && !membership.unattributed {
            return None;
        }
        Some(gate.census.hold(membership))
    }

    /// Fence a cardinality probe BEFORE an eager enforcing-key reservation
    /// or insertion. Unlike a staged value, that mutation is already globally
    /// visible, including inside an autocommit statement that can still fail.
    pub(crate) fn note_index_key_insertion(&self, table: &str) {
        if let Some(gate) = &self.write_census {
            gate.arm_table_write(table);
        }
    }

    /// Record that this transaction REMOVED index entries for `table`.
    ///
    /// Called from the ONE funnel every eager ART mutation inside a transaction
    /// passes through — `EmbeddedDatabase::push_art_undo` — for the ops that
    /// take a key OUT of an index (`RestoreDeleted`, and `RestoreUpdated` for an
    /// UPDATE that moved an indexed value). The write-set layer cannot see the
    /// latter: an UPDATE stages a `data:` VALUE, so nothing about the staged key
    /// says an index entry disappeared. Without this, a `WHERE pk = <old value>`
    /// probe would miss a still-committed row and report it absent.
    ///
    /// No-op for a transaction not enrolled in a census.
    pub fn note_index_key_removal(&self, table: &str) {
        if let Some(gate) = &self.write_census {
            gate.note_table_removal(table);
        }
    }

    #[inline]
    pub fn has_own_index_removal_for_table(&self, table: &str) -> bool {
        self.write_census
            .as_ref()
            .is_some_and(|gate| gate.has_table_removal(table))
    }

    /// Record that this transaction removed a PRIMARY KEY entry for `table`.
    pub fn note_pk_index_key_removal(&self, table: &str) {
        if let Some(gate) = &self.write_census {
            gate.note_table_pk_removal(table);
        }
    }

    #[inline]
    pub fn has_own_pk_index_removal_for_table(&self, table: &str) -> bool {
        self.write_census
            .as_ref()
            .is_some_and(|gate| gate.has_table_pk_removal(table))
    }

    #[inline]
    pub fn has_own_unattributed_writes(&self) -> bool {
        self.write_census.as_ref().is_some_and(|gate| gate.has_unattributed())
    }

    /// Decode a value read straight from RocksDB by this transaction, applying
    /// the same tolerant rule the engine uses. `Cow::Borrowed`/unmoved bytes
    /// when encryption is off.
    pub(crate) fn decode_stored(&self, storage_key: &[u8], raw: Vec<u8>) -> Result<Vec<u8>> {
        tde::open_owned(self.key_manager.as_deref(), storage_key, raw)
    }

    /// Enable/disable MVCC version-history emission at commit (see field docs).
    /// Set by the engine from `StorageConfig::time_travel_enabled`.
    pub fn set_versioning_enabled(&mut self, enabled: bool) {
        self.versioning_enabled = enabled;
    }

    /// R1.3: request a synced (power-loss durable) commit WriteBatch.
    pub fn set_sync_commit(&mut self, enabled: bool) {
        self.sync_commit = enabled;
    }

    /// R1.3 phase 2: route this transaction's durability fsync through the
    /// engine's leader/follower group committer (see field docs).
    pub fn set_group_committer(&mut self, committer: Arc<super::group_commit::GroupCommitter>) {
        self.group_committer = Some(committer);
    }

    /// Attach the engine row cache so commit can invalidate written rows
    /// BEFORE lifting the snapshot barrier (see field docs).
    pub fn set_row_cache(&mut self, cache: Arc<super::RowCache>) {
        self.row_cache = Some(cache);
    }

    /// W2.5: attach the engine per-table committed-write watermark map so
    /// commit can raise each written table's watermark to the commit
    /// timestamp before the batch becomes visible (see field docs).
    pub fn set_write_watermarks(&mut self, watermarks: Arc<DashMap<String, AtomicU64>>) {
        self.write_watermarks = Some(watermarks);
    }

    /// True when the engine row cache is wired into this transaction, i.e.
    /// commit itself runs the stale-row fence and the caller-side
    /// `invalidate_row_cache_for` sweep would be redundant work on the
    /// commit hot path (R1.3-p2).
    pub fn has_row_cache(&self) -> bool {
        self.row_cache.is_some()
    }

    pub fn set_rocksdb_wal_enabled(&mut self, enabled: bool) {
        self.rocksdb_wal_enabled = enabled;
    }

    /// Wire the LOGICAL WAL for commit-time emission (ROADMAP_V5.md §1.8).
    ///
    /// Call this ONLY for transactions that will NOT also log per statement —
    /// i.e. explicit (`StorageEngine::begin_transaction`) and session
    /// (`Transaction::new_with_session` call sites in `lib.rs`) transactions,
    /// every statement of which runs with `skip_fast_paths = true`.
    ///
    /// MUST NOT be called for `StorageEngine::begin_autocommit_transaction`
    /// transactions: `execute_in_transaction_inner` already calls
    /// `log_data_insert`/`log_data_update`/`log_data_delete` for each of their
    /// statements (the `!skip_fast_paths` gate), so wiring `wal` there too
    /// would double-log every autocommit statement to every standby.
    ///
    /// `wal: None` (e.g. `StorageEngine::wal_arc()` when WAL is disabled) is
    /// accepted and simply leaves commit-time emission off, matching every
    /// other `Option`-typed engine handle on this struct (`row_cache`,
    /// `write_watermarks`, `conflict_registry`).
    ///
    /// `sync` mirrors `StorageConfig::logical_wal_per_statement` (see
    /// `logical_wal_sync`); it controls only the local fsync, never whether
    /// the batch is broadcast.
    pub fn set_wal(&mut self, wal: Option<Arc<RwLock<WriteAheadLog>>>, sync: bool) {
        self.wal = wal;
        self.logical_wal_sync = sync;
    }

    pub fn set_dml_logical_wal_enabled(&mut self, enabled: bool) {
        self.dml_logical_wal_enabled = enabled;
    }

    /// Let this (autocommit) transaction carry the logical-WAL operations its statement
    /// buffers, so they commit atomically with its data.
    pub fn set_statement_wal(&mut self, wal: Option<Arc<RwLock<WriteAheadLog>>>) {
        self.statement_wal = wal;
    }

    /// Spec R1 §4 (sprinter e21903322db7): log `operation` with this
    /// transaction's COMMIT, in the commit's own write group, after the
    /// operations its write set yields — never for a transaction that rolls
    /// back (nor for work a `ROLLBACK TO SAVEPOINT` undoes). Returns `false`
    /// when this transaction carries no logical WAL at all (neither an
    /// explicit transaction's nor an autocommit statement's), so the caller
    /// logs as it did before.
    pub(crate) fn log_on_commit(&self, operation: WalOperation) -> bool {
        if self.wal.is_none() && self.statement_wal.is_none() {
            return false;
        }
        self.commit_wal_ops.write().push(operation);
        true
    }

    /// Spec R5.3: run `hook` once this transaction's commit has written its batch,
    /// never if it fails or rolls back. For an in-memory change that must not be
    /// visible before the change it describes is durable.
    pub(crate) fn set_vector_row_context(&self, context: Option<Arc<super::vector_row::VectorRowContext>>) {
        if let Some(context) = context {
            let _ = self.vector_rows.set(context);
        }
    }

    pub(crate) fn has_vector_row_context(&self) -> bool {
        self.vector_rows.get().is_some()
    }

    pub(crate) fn after_commit(&self, hook: impl FnOnce() + Send + 'static) {
        self.after_commit.lock().push(AfterWriteHook::Committed(Box::new(hook)));
    }

    pub(crate) fn after_write_attempt(&self, hook: impl FnOnce() + Send + 'static) {
        self.after_commit.lock().push(AfterWriteHook::Attempted(Box::new(hook)));
    }

    /// Reconcile derived state if this operation is rolled back. At full abort
    /// the callback must use committed storage as its source of truth, including
    /// after a RocksDB write error whose application is uncertain. Successful
    /// writes discard these actions BEFORE any fsync/replication wait can fail.
    pub(crate) fn on_rollback(&self, action: impl FnOnce(&Transaction) + Send + 'static) {
        self.rollback_actions.lock().push(Box::new(action));
    }

    pub(crate) fn on_end(&self, action: impl FnOnce() + Send + 'static) {
        self.end_actions.lock().push(Box::new(action));
    }

    /// This transaction moves rows of `table` (of branch level `level`) from one partition
    /// to another: its commit tells the statements that read several of them.
    pub(crate) fn rows_land_in(&self, locks: &Arc<super::row_locks::RowLocks>, level: Option<u64>, table: &str) {
        self.rows_landing
            .get_or_init(|| super::row_locks::RowsLanding::new(Arc::clone(locks)))
            .add(level, table);
    }

    /// Is this the first call with `what` in this transaction?
    pub(crate) fn first_time(&self, what: &str) -> bool {
        let mut done = self.done_once.lock();
        let first = !done.iter().any(|known| known == what);
        if first {
            done.push(what.to_string());
        }
        first
    }

    fn reconcile_rollback_actions_from(&self, first: usize) {
        let actions = {
            let mut actions = self.rollback_actions.lock();
            if first >= actions.len() {
                return;
            }
            actions.split_off(first)
        };
        for action in actions.into_iter().rev() {
            action(self);
        }
    }

    /// Each immutable obligation has a separate identity. Appending a new row
    /// or old-key check after a savepoint never mutates a pre-savepoint capture.
    pub(crate) fn defer_parent_fk_check(
        &self,
        identity: Vec<u8>,
        constraint_name: crate::fk_update::FkTimingKey,
        check: impl Fn(&Transaction, &mut crate::fk_update::FkValidationRun) -> Result<()> + Send + Sync + 'static,
    ) {
        let mut checks = self.deferred_parent_fk_checks.lock();
        if checks.iter().any(|(key, _, _)| key == &identity) {
            return;
        }
        checks.push((identity, constraint_name, Box::new(check)));
    }

    pub(crate) fn validate_parent_fk_checks(&self) -> Result<()> {
        self.validate_parent_fk_checks_named(&[])
    }

    pub(crate) fn preflight_parent_fk_checks(&self) -> Result<()> {
        self.run_parent_fk_checks(&[], crate::fk_update::FkValidationRun::preflight())
    }

    pub(crate) fn validate_parent_fk_checks_named(&self, names: &[crate::fk_update::FkTimingKey]) -> Result<()> {
        self.run_parent_fk_checks(names, crate::fk_update::FkValidationRun::default())
    }

    fn run_parent_fk_checks(
        &self,
        names: &[crate::fk_update::FkTimingKey],
        mut run: crate::fk_update::FkValidationRun,
    ) -> Result<()> {
        for (_, name, check) in self.deferred_parent_fk_checks.lock().iter() {
            if names.is_empty() || names.contains(name) {
                check(self, &mut run)?;
            }
        }
        Ok(())
    }

    pub(crate) fn set_fk_check_timing(&self, names: &[crate::fk_update::FkTimingKey], deferred: bool) {
        let mut named = self.named_fk_check_timing.lock();
        if names.is_empty() {
            named.clear();
            self.fk_check_timing
                .store(if deferred { 1 } else { 2 }, Ordering::Release);
        } else {
            for name in names {
                named.insert(name.clone(), deferred);
            }
        }
    }

    pub(crate) fn defers_fk_check(&self, fk: &crate::sql::ForeignKeyConstraint) -> bool {
        fk.deferrable
            && self
                .named_fk_check_timing
                .lock()
                .get(&crate::fk_update::fk_timing_key(fk))
                .copied()
                .unwrap_or_else(|| match self.fk_check_timing.load(Ordering::Acquire) {
                    1 => true,
                    2 => false,
                    _ => fk.initially_deferred,
                })
    }

    pub(crate) fn derives_row_wal_at_commit(&self) -> bool {
        self.wal.is_some() || self.derive_wal_at_commit.load(Ordering::Acquire)
    }

    /// Spec R5.4: this autocommit statement staged rows it logged nothing for (the
    /// params family's DML arms, an autocommit `INSERT … SELECT`): derive their
    /// logical-WAL operations from the write set at commit, as an explicit
    /// transaction does (`collect_logical_wal_ops`), into the commit's own group,
    /// through the statement's log. `sync` fsyncs them (strict per-statement
    /// logging). A no-op for a transaction that derives them already (`set_wal`) or
    /// carries no log.
    pub fn log_staged_writes_at_commit(&self, sync: bool) {
        self.derive_wal_at_commit.store(true, Ordering::Release);
        if sync {
            self.derive_wal_sync.store(true, Ordering::Release);
        }
    }

    /// Open the statement-capture frame for this transaction. Hold the guard for the
    /// statement's whole lifetime including the commit: dropping it discards anything
    /// the commit did not take, which is exactly what a rollback needs.
    pub(crate) fn begin_statement_wal_capture(&self) -> Option<super::wal::statement_capture::Guard> {
        self.statement_wal
            .as_ref()
            .map(|wal| wal.read().begin_statement_capture(self.transaction_id))
    }

    /// Create a new transaction with session and lock manager support
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_session(
        db: Arc<DB>,
        gate: Arc<WriteGate>,
        snapshot_id: SnapshotId,
        snapshot_manager: Arc<SnapshotManager>,
        session_id: SessionId,
        isolation_level: IsolationLevel,
        lock_manager: Arc<LockManager>,
        dirty_tracker: Arc<DirtyTracker>,
    ) -> Result<Self> {
        // Module-scope [`TXN_COUNTER`] — THE SAME atomic `Transaction::new`
        // draws from, so an embedded and a session transaction can never share
        // an id. Read its doc comment before touching this.
        let transaction_id = TXN_COUNTER.fetch_add(1, Ordering::SeqCst);

        debug!(
            txn_id = transaction_id,
            session_id = ?session_id,
            snapshot_id = snapshot_id,
            isolation_level = ?isolation_level,
            "Transaction started with session"
        );

        Ok(Self {
            db,
            gate,
            snapshot: Snapshot::new(snapshot_id),
            snapshot_ts: AtomicU64::new(snapshot_id),
            snapshot_generation: AtomicU64::new(0),
            transaction_id,
            store_view: parking_lot::Mutex::new(snapshot_manager.store_view()),
            snapshot_manager,
            write_set: LazyWriteSet::new(),
            write_set_nonempty: AtomicBool::new(false),
            pre_images: OnceLock::new(),
            insert_log: RwLock::new(Vec::new()),
            announced: AtomicU8::new(ANNOUNCED_NONE),
            announced_seq: AtomicU64::new(u64::MAX),
            row_counter_stages: RwLock::new(std::collections::HashMap::new()),
            written_tables: TxnSet::new(),
            has_unattributed_writes: AtomicBool::new(false),
            state: AtomicU8::new(TransactionState::Active.to_u8()),
            session_id: Some(session_id),
            isolation_level,
            lock_manager: Some(lock_manager),
            acquired_locks: RwLock::new(Vec::new()),
            dirty_tracker: Some(dirty_tracker),
            versioning_enabled: true,
            rocksdb_wal_enabled: true,
            wal: None,
            logical_wal_sync: false,
            dml_logical_wal_enabled: true,
            statement_wal: None,
            commit_wal_ops: RwLock::new(Vec::new()),
            after_commit: parking_lot::Mutex::new(Vec::new()),
            vector_rows: OnceLock::new(),
            rollback_actions: parking_lot::Mutex::new(Vec::new()),
            end_actions: parking_lot::Mutex::new(Vec::new()),
            rows_landing: OnceLock::new(),
            done_once: parking_lot::Mutex::new(Vec::new()),
            deferred_parent_fk_checks: parking_lot::Mutex::new(Vec::new()),
            fk_check_timing: AtomicU8::new(0),
            named_fk_check_timing: parking_lot::Mutex::new(std::collections::HashMap::new()),
            sync_commit: false,
            group_committer: None,
            row_cache: None,
            write_watermarks: None,
            conflict_registry: None,
            conflict_validation: false,
            validating_registration: None,
            own_history_cuts: parking_lot::Mutex::new(Vec::new()),
            gc_pin_slot: None,
            key_manager: None,
            sql_aborted: AtomicBool::new(false),
            branch_binding: parking_lot::Mutex::new(None),
            write_census: None,
            table_locks: None,
            raw_table_locks: OnceLock::new(),
            savepoints: RwLock::new(Vec::new()),
            implicit_savepoint: parking_lot::Mutex::new(None),
            has_implicit_savepoint: AtomicBool::new(false),
            branch_staged: parking_lot::Mutex::new(super::BranchStagedWrites::default()),
            branch_staged_touched: AtomicBool::new(false),
            branch_claims: parking_lot::Mutex::new(Vec::new()),
            row_locks: None,
            held_rows: Arc::new(parking_lot::Mutex::new(Vec::new())),
            derive_wal_at_commit: AtomicBool::new(false),
            derive_wal_sync: AtomicBool::new(false),
            bound_to_thread: AtomicBool::new(false),
            statement_scoped: false,
            reads_its_snapshot: AtomicBool::new(false),
            snapshot_reads: std::sync::atomic::AtomicU32::new(0),
            staged_bytes: AtomicUsize::new(0),
            holds_index_keys: AtomicBool::new(false),
            serializable_registry: None,
            serializable_txn: parking_lot::Mutex::new(None),
            has_serializable_txn: AtomicBool::new(false),
            read_only_mode: AtomicBool::new(false),
            stmt_view_active: AtomicBool::new(false),
            stmt_insert_log_mark: AtomicUsize::new(0),
            stmt_shadow: parking_lot::Mutex::new(std::collections::HashMap::new()),
            ddl_row_masks: parking_lot::Mutex::new(std::collections::HashMap::new()),
            ddl_journal: OnceLock::new(),
            engine_weak: None,
            noted_shard_writes: parking_lot::Mutex::new(None),
            rc_snapshot_stale: AtomicBool::new(false),
            last_staged_tuple: parking_lot::Mutex::new(None),
            pending_sst_copies: RwLock::new(Vec::new()),
            has_pending_sst: AtomicBool::new(false),
            staged_deltas: parking_lot::Mutex::new(Vec::new()),
            has_staged_deltas: AtomicBool::new(false),
            stmt_deltas_mark: AtomicUsize::new(0),
            escrow_commits: parking_lot::Mutex::new(Vec::new()),
            non_escrow_tables: parking_lot::Mutex::new(Vec::new()),
            had_commit_wal: AtomicBool::new(false),
        })
    }

    /// Record a shard slot written by this transaction (Section 8.5).
    pub(crate) fn note_shard_slot(&self, generation: u64, table: &str, slot: u16) {
        let mut guard = self.noted_shard_writes.lock();
        let entry = guard.get_or_insert_with(|| crate::shard::guard::NotedShardWrites::new(generation));
        entry.note_slot(generation, table, slot);
    }

    /// Record a reference table written by this transaction under `hdb.reference_broadcast`.
    pub(crate) fn note_shard_reference_table(&self, root_table: &str) {
        let mut guard = self.noted_shard_writes.lock();
        let entry = guard.get_or_insert_with(|| crate::shard::guard::NotedShardWrites::new(0));
        entry.note_reference_table(root_table);
    }

    /// Read a value
    ///
    /// Standard MVCC read: see snapshot-consistent version.
    /// Optimized with lock-free atomic state check and DashMap write_set lookup.
    ///
    /// v3.1.0: Enhanced with isolation level support
    /// - READ COMMITTED: No read locks (fresh snapshot per statement)
    /// - REPEATABLE READ: Acquires read locks on accessed rows
    /// - SERIALIZABLE: Acquires read locks on accessed rows (prevents phantom reads)
    pub fn get(&self, key: &Key) -> Result<Option<Vec<u8>>> {
        match self.read_staged(key)? {
            StagedValue::Put(value) => Ok(Some(value)),
            StagedValue::Deleted => Ok(None),
            StagedValue::Nothing => {
                if self.ddl_journal.get().is_some() {
                    if let Some((super::table_locks::MAIN_LEVEL, table, _)) = parse_txn_row_key(key) {
                        self.refuse_rows_of_renamed(table)?;
                    }
                }
                if self.is_key_masked_by_ddl(key) {
                    return Ok(None);
                }
                self.read_at_version(key, self.snapshot_ts.load(Ordering::Acquire))
            }
        }
    }

    /// Read only what this transaction itself staged under `key`, without
    /// falling back to committed storage or version history.
    pub(crate) fn get_staged_only(&self, key: &Key) -> Result<Option<Vec<u8>>> {
        match self.read_staged(key)? {
            StagedValue::Put(value) => Ok(Some(value)),
            StagedValue::Deleted | StagedValue::Nothing => Ok(None),
        }
    }

    pub(crate) fn get_latest(&self, key: &Key) -> Result<Option<Vec<u8>>> {
        match self.read_staged(key)? {
            StagedValue::Put(value) => Ok(Some(value)),
            StagedValue::Deleted => Ok(None),
            StagedValue::Nothing => {
                if self.ddl_journal.get().is_some() {
                    if let Some((super::table_locks::MAIN_LEVEL, table, _)) = parse_txn_row_key(key) {
                        self.refuse_rows_of_renamed(table)?;
                    }
                }
                if self.is_key_masked_by_ddl(key) {
                    return Ok(None);
                }
                self.read_raw_decoded(key)
            }
        }
    }

    /// What this transaction staged under `key`. Takes the read lock the isolation level
    /// asks for.
    fn read_staged(&self, key: &Key) -> Result<StagedValue> {
        // Lock-free state check using atomic
        let state_value = self.state.load(Ordering::Acquire);
        let state = TransactionState::from_u8(state_value);
        if state != TransactionState::Active {
            return Err(Error::transaction("Transaction is not active"));
        }

        // Acquire read lock based on isolation level
        if let Some(ref lock_mgr) = self.lock_manager {
            match self.isolation_level {
                IsolationLevel::RepeatableRead | IsolationLevel::Serializable => {
                    // Acquire read lock to prevent non-repeatable reads
                    let lock_guard = match std::str::from_utf8(key) {
                        Ok(key_str) => lock_mgr.acquire_lock(key_str, self.transaction_id, LockType::Read)?,
                        Err(_) => {
                            let key_str = String::from_utf8_lossy(key);
                            lock_mgr.acquire_lock(&key_str, self.transaction_id, LockType::Read)?
                        }
                    };

                    // Store lock guard for automatic release on commit/rollback
                    self.acquired_locks.write().push(lock_guard);
                }
                IsolationLevel::ReadCommitted => {
                    // No read locks for READ COMMITTED
                }
            }
        }

        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        if self.is_statement_view_query_read() {
            if let Some(prior) = self.stmt_shadow.lock().get(key).cloned() {
                return Ok(match prior {
                    Some(Some(value)) => StagedValue::Put(value),
                    Some(None) => StagedValue::Deleted,
                    None => {
                        let mark = self.stmt_insert_log_mark.load(Ordering::Acquire);
                        let log = self.insert_log.read();
                        let capped = mark.min(log.len());
                        for (logged_key, logged_value) in log.get(..capped).unwrap_or_default().iter().rev() {
                            if logged_key == key {
                                return Ok(StagedValue::Put(logged_value.clone()));
                            }
                        }
                        StagedValue::Nothing
                    }
                });
            }
            if self.write_set_nonempty.load(Ordering::Acquire) {
                if let Some(entry) = self.write_set.get(key) {
                    return Ok(match entry.value() {
                        Some(value) => StagedValue::Put(value.clone()),
                        None => StagedValue::Deleted,
                    });
                }
            }
            let mark = self.stmt_insert_log_mark.load(Ordering::Acquire);
            let log = self.insert_log.read();
            let capped = mark.min(log.len());
            for (logged_key, logged_value) in log.get(..capped).unwrap_or_default().iter().rev() {
                if logged_key == key {
                    return Ok(StagedValue::Put(logged_value.clone()));
                }
            }
            drop(log);
            let deltas_cap = self.stmt_deltas_mark.load(Ordering::Acquire);
            return self.read_escrow_staged_value(key, Some(deltas_cap));
        }

        // Lock-free write set lookup using DashMap
        if self.write_set_nonempty.load(Ordering::Acquire) {
            if let Some(entry) = self.write_set.get(key) {
                return Ok(match entry.value() {
                    Some(value) => StagedValue::Put(value.clone()),
                    None => StagedValue::Deleted,
                });
            }
        }

        for (logged_key, logged_value) in self.insert_log.read().iter().rev() {
            if logged_key == key {
                return Ok(StagedValue::Put(logged_value.clone()));
            }
        }

        self.read_escrow_staged_value(key, None)
    }

    /// Read a versioned value at the transaction's snapshot timestamp
    ///
    /// Implements MVCC snapshot isolation by reading the latest version
    /// that is visible to this transaction (version timestamp <= snapshot_ts).
    ///
    /// Optimized with zero-copy key parsing to avoid allocations.
    ///
    /// Returns None if:
    /// - The key doesn't exist
    /// - All versions are newer than the snapshot timestamp
    /// - The key was deleted before the snapshot
    fn read_at_version(&self, key: &Key, snapshot_ts: u64) -> Result<Option<Vec<u8>>> {
        // Zero-copy key parsing optimization
        // Expected key format: "data:{table_name}:{row_id}"

        // Fast path: check prefix without UTF-8 conversion
        const DATA_PREFIX: &[u8] = b"data:";
        if !key.starts_with(DATA_PREFIX) {
            // Not a versioned data key, fallback to simple read.
            //
            // Every raw `db.get` in this function decodes through the shared
            // rule. This path reaches `counter:` and `meta:` keys, which
            // `put_internal` has always sealed, so before this it could hand a
            // caller ciphertext where it expected a value; it now also reaches
            // `data:` rows this transaction's own commit batch sealed.
            return self.read_raw_decoded(key);
        }

        // Parse key with minimal allocations
        let key_str = std::str::from_utf8(key).map_err(|e| Error::storage(format!("Invalid key encoding: {}", e)))?;

        // Manual parsing without allocation - skip "data:" prefix
        let rest = &key_str[5..];

        // Find first colon position for table name
        let colon_pos = match rest.find(':') {
            Some(pos) => pos,
            None => {
                // Invalid format, fallback to simple read
                return self.read_raw_decoded(key);
            }
        };

        let table_name = &rest[..colon_pos];
        let row_id_str = &rest[colon_pos + 1..];

        // Parse row ID directly from slice
        let row_id = match row_id_str.parse::<u64>() {
            Ok(id) => id,
            Err(_) => {
                // Invalid row ID format, fallback to simple read
                return self.read_raw_decoded(key);
            }
        };

        if let Some(view) = self.store_view() {
            return match self.snapshot_manager.read_row_in_view(&view, table_name, row_id)? {
                Some(tuple) => bincode::serialize(&tuple)
                    .map(Some)
                    .map_err(|e| Error::storage(format!("Failed to serialize a row: {e}"))),
                None => Ok(None),
            };
        }

        // P0#1 read-side gate: when versioning is disabled, version history is
        // not maintained, so stale pre-existing v_idx: must not be consulted —
        // read the current committed `data:` value directly (mirrors the commit
        // write-gate and the engine's scan_table_at_snapshot gate).
        if !self.versioning_enabled {
            return self.read_raw_decoded(key);
        }

        // Use snapshot manager to read the versioned value
        // This implements the core MVCC logic: find the latest version <= snapshot_ts.
        // `read_at_snapshot` decodes with the same rule before returning, so
        // this arm needs no decode of its own.
        //
        // Spec R5.5: in today's layout, as the caller decodes it under today's
        // schema: a version older than a DROP COLUMN is read across it, and a read
        // from before a cut of the table's history is refused (one map lookup when
        // the table's layout never moved).
        let layout = self.snapshot_manager.table_layout(table_name)?;
        if let Some(layout) = layout.as_deref() {
            if !self.made_history_cut(table_name) {
                layout.refuse_reads_before(table_name, snapshot_ts)?;
            }
        }
        self.snapshot_manager
            .read_at_snapshot_in_layout(table_name, row_id, snapshot_ts, layout.as_deref())
    }

    /// Spec R5.5: this transaction's own `RENAME TO` gave `table` its name. Its reads
    /// of the table at its snapshot, which is older, see the rows as the rename moved
    /// them (nothing else writes them after it: the rename holds the table until the
    /// transaction ends), not a refusal for a history the rename itself cut. DDL is not
    /// transactional here: the rename is durable, and this is what follows it.
    pub(crate) fn note_own_history_cut(&self, table: &str) {
        let mut cuts = self.own_history_cuts.lock();
        if !cuts.iter().any(|cut| cut.as_str() == table) {
            cuts.push(table.to_string());
        }
    }

    /// Spec R5.5: see [`Self::note_own_history_cut`].
    pub(crate) fn made_history_cut(&self, table: &str) -> bool {
        self.own_history_cuts.lock().iter().any(|cut| cut.as_str() == table)
    }

    /// Read a key straight from RocksDB and decode it through the shared
    /// storage-boundary rule.
    ///
    /// Zero cost when encryption is disabled: one `Option` check, and the
    /// fetched `Vec<u8>` is returned unmoved.
    fn read_raw_decoded(&self, key: &Key) -> Result<Option<Vec<u8>>> {
        let raw = self
            .db
            .get(key)
            .map_err(|e| Error::storage(format!("Transaction get failed: {}", e)))?;
        tde::open_opt(self.key_manager.as_deref(), key, raw)
    }

    /// Stage a row write along with its decoded `Tuple` for O(1) read-after-write
    /// lookups in the same transaction without a second `bincode::deserialize`.
    pub fn put_with_tuple(&self, key: Key, value: Vec<u8>, tuple: crate::Tuple) -> Result<()> {
        let key_copy = key.clone();
        self.put(key, value)?;
        *self.last_staged_tuple.lock() = Some((key_copy, tuple));
        Ok(())
    }

    /// Stage a data-row write along with its decoded `Tuple` when the caller
    /// already holds the `RowLocks` exclusive lock for `(table, row_id)` under
    /// `READ COMMITTED` with no savepoints or history-level dirty tracking,
    /// avoiding redundant legacy `LockManager` string allocations and locking.
    pub(crate) fn put_row_locked_with_tuple(&self, key: Key, value: Vec<u8>, tuple: crate::Tuple) -> Result<()> {
        let can_skip_legacy_lock = self.row_locks.is_some()
            && self.isolation_level == IsolationLevel::ReadCommitted
            && !self.has_savepoints()
            && !self
                .dirty_tracker
                .as_ref()
                .is_some_and(|tracker| tracker.records_history())
            && key.starts_with(b"data:")
            && !key.starts_with(b"counter:");
        if !can_skip_legacy_lock {
            return self.put_with_tuple(key, value, tuple);
        }
        let state = TransactionState::from_u8(self.state.load(Ordering::Acquire));
        if state != TransactionState::Active {
            return Err(Error::transaction("Transaction is not active"));
        }
        if self.read_only_mode.load(Ordering::Relaxed) {
            return Err(Error::read_only_sql_transaction("write"));
        }
        self.enroll_staged_key(&key)?;
        let key_copy = key.clone();
        self.record_stmt_shadow(&key)?;
        if self.has_staged_deltas.load(Ordering::Acquire) {
            if let Some((_, table, row_id)) =
                parse_txn_row_key(&key).filter(|(lvl, _, _)| *lvl == super::table_locks::MAIN_LEVEL)
            {
                self.promote_escrow_for_row(table, row_id)?;
            }
        }
        if let Some(ref tracker) = self.dirty_tracker {
            tracker.mark_dirty_fast();
        }
        self.note_written_key(&key, StagedKey::Value)?;
        let key_len = key.len();
        let added = key_len + value.len();
        self.write_set_nonempty.store(true, Ordering::Release);
        let replaced = self
            .write_set
            .insert(key, Some(value))
            .map_or(0, |old| key_len + old.map_or(0, |old| old.len()));
        self.note_staged_bytes(added, replaced)?;
        *self.last_staged_tuple.lock() = Some((key_copy, tuple));
        Ok(())
    }

    #[inline]
    fn invalidate_last_staged_tuple(&self, key: &[u8]) {
        let mut guard = self.last_staged_tuple.lock();
        if guard.as_ref().is_some_and(|(k, _)| k.as_slice() == key) {
            *guard = None;
        }
    }

    /// Write a value
    ///
    /// Buffered in write set until commit.
    /// Uses lock-free DashMap for concurrent access.
    ///
    /// v3.1.0: Enhanced with write lock acquisition for all isolation levels
    pub fn put(&self, key: Key, value: Vec<u8>) -> Result<()> {
        // Lock-free state check
        let state_value = self.state.load(Ordering::Acquire);
        let state = TransactionState::from_u8(state_value);
        if state != TransactionState::Active {
            return Err(Error::transaction("Transaction is not active"));
        }
        if self.read_only_mode.load(Ordering::Relaxed) {
            return Err(Error::read_only_sql_transaction("write"));
        }

        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        self.enroll_staged_key(&key)?;
        self.invalidate_last_staged_tuple(&key);
        self.record_stmt_shadow(&key)?;
        if self.has_staged_deltas.load(Ordering::Acquire) {
            if let Some((_, table, row_id)) =
                parse_txn_row_key(&key).filter(|(lvl, _, _)| *lvl == super::table_locks::MAIN_LEVEL)
            {
                self.promote_escrow_for_row(table, row_id)?;
            }
        }

        if let Some(table) = key.strip_prefix(b"counter:") {
            let table = std::str::from_utf8(table).map_err(|_| Error::storage("invalid row counter table name"))?;
            let high_water: u64 =
                bincode::deserialize(&value).map_err(|e| Error::storage(format!("invalid staged row counter: {e}")))?;
            self.stage_row_counter(table, high_water)?;
        }

        // Acquire write lock (all isolation levels require write locks)
        if let Some(ref lock_mgr) = self.lock_manager {
            let lock_guard = match std::str::from_utf8(&key) {
                Ok(key_str) => lock_mgr.acquire_lock(key_str, self.transaction_id, LockType::Write)?,
                Err(_) => {
                    let key_str = String::from_utf8_lossy(&key);
                    lock_mgr.acquire_lock(&key_str, self.transaction_id, LockType::Write)?
                }
            };

            // Store lock guard for automatic release on commit/rollback
            self.acquired_locks.write().push(lock_guard);
        }

        // Track dirty state with proper table/row granularity
        if let Some(ref tracker) = self.dirty_tracker {
            const DATA_PREFIX: &[u8] = b"data:";
            if key.starts_with(DATA_PREFIX) {
                if !tracker.records_history() {
                    tracker.mark_dirty_fast();
                } else if let Ok(key_str) = std::str::from_utf8(&key) {
                    let rest = &key_str[5..]; // Skip "data:" prefix
                    if let Some(colon_pos) = rest.find(':') {
                        let table_name = &rest[..colon_pos];
                        let row_key = &rest[colon_pos + 1..];
                        let _ = tracker.track_insert(table_name, row_key, &value);
                    }
                }
            }
        }

        // R2.3: attribute the staged write to its table for the executor's
        // write-set-empty fast-path gate.
        self.note_written_key(&key, StagedKey::Value)?;

        // Lock-free write_set insert using DashMap
        let key_len = key.len();
        let added = key_len + value.len();
        self.write_set_nonempty.store(true, Ordering::Release);
        let replaced = self
            .write_set
            .insert(key, Some(value))
            .map_or(0, |old| key_len + old.map_or(0, |old| old.len()));
        // Spec R5.4 (review F13): after the insert, so the hot path pays no second
        // probe; a refusal fails the statement, whose rollback takes the row back off.
        self.note_staged_bytes(added, replaced)
    }

    /// Stage a fast INSERT data row without the per-row DashMap overhead.
    ///
    /// Newly allocated engine `row_id`s are never shared with pre-existing rows,
    /// so session transactions (when no savepoint is active and history-level
    /// dirty tracking is disabled) stage directly into `insert_log` without a
    /// redundant `LockManager` acquisition or per-row `DashMap` entry.
    pub fn put_insert_fast(&self, key: Key, value: Vec<u8>) -> Result<()> {
        let state_value = self.state.load(Ordering::Acquire);
        let state = TransactionState::from_u8(state_value);
        if state != TransactionState::Active {
            return Err(Error::transaction("Transaction is not active"));
        }
        if self.read_only_mode.load(Ordering::Relaxed) {
            return Err(Error::read_only_sql_transaction("write"));
        }

        if key.starts_with(b"counter:")
            || key.starts_with(b"dict:")
            || self.has_savepoints()
            || self
                .dirty_tracker
                .as_ref()
                .is_some_and(|tracker| tracker.records_history())
        {
            return self.put(key, value);
        }

        if let Some(ref tracker) = self.dirty_tracker {
            if key.starts_with(b"data:") {
                tracker.mark_dirty_fast();
            }
        }

        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        self.enroll_staged_key(&key)?;
        self.invalidate_last_staged_tuple(&key);
        // R2.3: attribute the staged insert to its table (see `written_tables`).
        self.note_written_key(&key, StagedKey::Value)?;
        let added = key.len() + value.len();
        self.insert_log.write().push((key, value));
        // Spec R5.4 (review F13).
        self.note_staged_bytes(added, 0)
    }

    /// True when pending external SST copies must be materialized into the write-set/WAL
    /// at commit time rather than moving the `.sst` files directly into RocksDB.
    pub(crate) fn needs_sst_commit_materialization(&self, engine: Option<&super::engine::StorageEngine>) -> bool {
        self.key_manager.is_some()
            || self.is_on_branch()
            || (self.wal.is_some() && self.dml_logical_wal_enabled)
            || self.derive_wal_at_commit.load(Ordering::Acquire)
            || self.vector_rows.get().is_some()
            || (self.versioning_enabled && !super::engine::copy_vrange_enabled())
            || engine.is_some_and(|e| {
                e.should_track_mv_deltas() || e.commit_bus().has_any_listeners() || e.has_active_tenant_cdc()
            })
    }

    /// Stage a sorted external `.sst` bulk COPY for zero-WAL O(1) ingestion on COMMIT.
    pub(crate) fn stage_pending_sst_copy(&self, copy: super::sst_bulk_copy::PendingSstCopy) -> Result<()> {
        let state = TransactionState::from_u8(self.state.load(Ordering::Acquire));
        if state != TransactionState::Active {
            return Err(Error::transaction("Transaction is not active"));
        }
        if self.read_only_mode.load(Ordering::Relaxed) {
            return Err(Error::read_only_sql_transaction("write"));
        }
        if self.has_savepoints() || self.dirty_tracker.as_ref().is_some_and(|t| t.records_history()) {
            let mut copy = copy;
            self.enroll_staged_key(copy.rows_kv.first().map_or(&b"data:"[..], |(k, _)| k.as_slice()))?;
            let mut added = 0usize;
            for (k, v) in std::mem::take(&mut copy.rows_kv) {
                added += k.len() + v.len();
                self.put(k, v)?;
            }
            let _ = added;
            return Ok(());
        }
        let first_key = copy
            .rows_kv
            .first()
            .map(|(k, _)| k.clone())
            .unwrap_or_else(|| format!("data:{}:{}", copy.table_name, copy.first_row_id).into_bytes());
        self.enroll_staged_key(&first_key)?;
        self.note_written_key(&first_key, StagedKey::Value)?;
        if let Some(ref tracker) = self.dirty_tracker {
            tracker.mark_dirty_fast();
        }
        self.pending_sst_copies.write().push(copy);
        self.has_pending_sst.store(true, Ordering::Release);
        Ok(())
    }

    /// Materialize staged `.sst` COPY batches back into `insert_log` if intra-txn reads or mutations
    /// inspect uncommitted rows before `COMMIT`.
    ///
    /// Autocommit streaming `COPY` batches that omitted `rows_kv` (`rows_kv.is_empty() && row_count > 0`)
    /// cannot be materialized into `insert_log`; keep those `.sst` files intact in
    /// `pending_sst_copies` so they still ingest at `COMMIT`.
    pub(crate) fn materialize_all_pending_sst(&self) {
        if !self.has_pending_sst.load(Ordering::Acquire) {
            return;
        }
        let mut pending = self.pending_sst_copies.write();
        if pending.is_empty() {
            self.has_pending_sst.store(false, Ordering::Release);
            return;
        }
        let mut retained = Vec::new();
        let mut to_materialize = Vec::new();
        for sc in std::mem::take(&mut *pending) {
            if sc.rows_kv.is_empty() && sc.row_count > 0 {
                retained.push(sc);
            } else {
                to_materialize.push(sc);
            }
        }
        let still_has_pending = !retained.is_empty();
        *pending = retained;
        self.has_pending_sst.store(still_has_pending, Ordering::Release);
        drop(pending);
        if to_materialize.is_empty() {
            return;
        }
        let mut log = self.insert_log.write();
        let mut added = 0usize;
        for mut sc in to_materialize {
            for (k, v) in std::mem::take(&mut sc.rows_kv) {
                added += k.len() + v.len();
                log.push((k, v));
            }
        }
        drop(log);
        let _ = self.note_staged_bytes(added, 0);
    }

    #[inline]
    pub(crate) fn has_pending_sst_copies(&self) -> bool {
        self.has_pending_sst.load(Ordering::Acquire)
    }

    /// Stage a table row-counter update to be written once at commit.
    ///
    /// Fast transactional INSERTs allocate row IDs from the engine's volatile
    /// counter. Persisting the counter through `write_set` on every row creates
    /// avoidable per-row work because each insert overwrites the same key. This
    /// side staging map keeps only the highest row ID per table and emits one
    /// `counter:<table>` write in the final WriteBatch.
    pub fn stage_row_counter(&self, table_name: &str, row_id: u64) -> Result<()> {
        self.stage_row_counter_on_level(super::table_locks::MAIN_LEVEL, table_name, row_id)
    }

    /// Managed SQL supplies its validated statement level. The public raw
    /// counter API remains main-owned; a branch INSERT must not acquire a
    /// second, main-table lock for its shared allocation high-water mark.
    pub(super) fn stage_row_counter_on_level(&self, level: u64, table_name: &str, row_id: u64) -> Result<()> {
        let state_value = self.state.load(Ordering::Acquire);
        let state = TransactionState::from_u8(state_value);
        if state != TransactionState::Active {
            return Err(Error::transaction("Transaction is not active"));
        }

        self.ensure_staged_table_shared_on_level(level, table_name)?;
        #[cfg(test)]
        super::art_manager::test_at_cardinality_enrollment_attempt(table_name);

        // A staged row counter implies staged rows (see `note_written_key`).
        if let Some(gate) = &self.write_census {
            gate.note_write();
        }
        // R2.3: a staged row counter implies staged rows for this table.
        if !self.written_tables.contains(table_name) {
            if let Some(gate) = &self.write_census {
                gate.note_table_write(table_name);
            }
            self.written_tables.insert(table_name.to_string());
        }
        {
            let mut ne = self.non_escrow_tables.lock();
            if !ne.iter().any(|t| t == table_name) {
                ne.push(table_name.to_string());
            }
        }

        let mut stages = self.row_counter_stages.write();
        if let Some(current) = stages.get_mut(table_name) {
            if row_id > *current {
                *current = row_id;
            }
        } else {
            stages.insert(table_name.to_string(), row_id);
        }
        Ok(())
    }

    /// Stage counter `name` of a restarted numbering (`storage::identity_restart`) at
    /// `value`, or take it off this transaction's commit. Unlike a table's row counter
    /// it goes back with a rollback, so it is replaced, not raised. The caller holds the
    /// table exclusively and has staged its row counter.
    pub(super) fn replace_staged_counter(&self, name: &str, value: Option<u64>) {
        let mut stages = self.row_counter_stages.write();
        match value {
            Some(value) => {
                stages.insert(name.to_string(), value);
            }
            None => {
                stages.remove(name);
            }
        }
    }

    /// Delete a key
    ///
    /// Buffered as tombstone until commit.
    /// Uses lock-free DashMap for concurrent access.
    pub fn delete(&self, key: Key) -> Result<()> {
        // Lock-free state check
        let state_value = self.state.load(Ordering::Acquire);
        let state = TransactionState::from_u8(state_value);
        if state != TransactionState::Active {
            return Err(Error::transaction("Transaction is not active"));
        }
        if self.read_only_mode.load(Ordering::Relaxed) {
            return Err(Error::read_only_sql_transaction("write"));
        }

        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        self.enroll_staged_key(&key)?;
        self.invalidate_last_staged_tuple(&key);
        self.record_stmt_shadow(&key)?;
        if self.has_staged_deltas.load(Ordering::Acquire) {
            if let Some((_, table, row_id)) =
                parse_txn_row_key(&key).filter(|(lvl, _, _)| *lvl == super::table_locks::MAIN_LEVEL)
            {
                self.promote_escrow_for_row(table, row_id)?;
            }
        }

        // R2.3: attribute the staged tombstone to its table (see `written_tables`).
        self.note_written_key(&key, StagedKey::Tombstone)?;

        // Lock-free write_set insert (tombstone) using DashMap
        let key_len = key.len();
        self.write_set_nonempty.store(true, Ordering::Release);
        let replaced = self
            .write_set
            .insert(key, None)
            .map_or(0, |old| key_len + old.map_or(0, |old| old.len()));
        // Spec R5.4 (review F13).
        self.note_staged_bytes(key_len, replaced)
    }

    /// Spec R5.4 (review F13): count `added` staged bytes (less `replaced`, what the
    /// staging overwrote) and refuse the statement, 54000, as soon as what is staged
    /// can no longer fit one write group. The group is refused at its commit anyway
    /// (`WriteGate::apply`), but only after the whole statement ran and the batch was
    /// built from it: an `INSERT … SELECT` of 2.8 GB of rows built an 8.6 GB group,
    /// at 25 GB of RSS, before the refusal came. Here it comes once the rows staged
    /// reach the ceiling divided by the copies the group holds of each
    /// ([`Self::write_group_copies`]), and the statement's rollback frees them.
    ///
    /// One multiplication and one comparison per staged write while the total is
    /// below a third of the ceiling (a group holds at most three copies of a row);
    /// past it, [`Self::check_staged_group_size`].
    #[inline]
    fn note_staged_bytes(&self, added: usize, replaced: usize) -> Result<()> {
        let total = if added >= replaced {
            let grown = added - replaced;
            self.staged_bytes
                .fetch_add(grown, Ordering::Relaxed)
                .saturating_add(grown)
        } else {
            let shrunk = replaced - added;
            let previous = self
                .staged_bytes
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| Some(v.saturating_sub(shrunk)))
                .unwrap_or(0);
            previous.saturating_sub(shrunk)
        };
        if total.saturating_mul(MAX_GROUP_COPIES) <= self.gate.write_group_ceiling() {
            return Ok(());
        }
        self.check_staged_group_size(total)
    }

    /// How many copies of each staged `data:` row this transaction's commit writes in
    /// its group: the row; its version, with time travel on (unless the latest
    /// version is elided, W3.2); its logical-WAL operation, when the commit derives
    /// them (`set_wal`, [`Self::log_staged_writes_at_commit`]).
    fn write_group_copies(&self) -> usize {
        let version = self.versioning_enabled && !self.snapshot_manager.elide_latest_version();
        let log =
            self.wal.is_some() || (self.statement_wal.is_some() && self.derive_wal_at_commit.load(Ordering::Acquire));
        1 + usize::from(version) + usize::from(log)
    }

    /// Spec R5.4 (review F13): the cold half of [`Self::note_staged_bytes`]. The
    /// running total may overstate, so before refusing, what is staged is measured:
    /// every `data:` row times [`Self::write_group_copies`], everything else once,
    /// a lower bound of the group the commit would build (sealing, record headers
    /// and the snapshot record only add to it). Refused when that passes the
    /// ceiling; otherwise the total is corrected to the measure, so a walk is paid
    /// again only once as much more is staged as the overstatement was.
    #[cold]
    fn check_staged_group_size(&self, total: usize) -> Result<()> {
        let limit = self.gate.write_group_ceiling();
        let copies = self.write_group_copies();
        if total.saturating_mul(copies) <= limit {
            return Ok(());
        }
        let (data, other) = self.measure_staged_bytes();
        let estimate = data.saturating_mul(copies).saturating_add(other);
        if estimate > limit {
            return Err(Error::write_group_too_large(estimate, limit));
        }
        self.staged_bytes.store(data.saturating_add(other), Ordering::Relaxed);
        Ok(())
    }

    /// The bytes staged right now, as (`data:` rows, everything else): the write set,
    /// and every `insert_log` row the write set does not override (the commit skips
    /// those, as it does here).
    fn measure_staged_bytes(&self) -> (usize, usize) {
        let mut data = 0usize;
        let mut other = 0usize;
        let mut count = |key: &[u8], value_len: usize| {
            let bytes = key.len().saturating_add(value_len);
            if key.starts_with(b"data:") {
                data = data.saturating_add(bytes);
            } else {
                other = other.saturating_add(bytes);
            }
        };
        let overridden = if self.write_set_nonempty.load(Ordering::Acquire) {
            for entry in self.write_set.iter() {
                count(entry.key(), entry.value().as_ref().map_or(0, Vec::len));
            }
            !self.write_set.is_empty()
        } else {
            false
        };
        for (key, value) in self.insert_log.read().iter() {
            if overridden && self.write_set.contains_key(key) {
                continue;
            }
            count(key, value.len());
        }
        (data, other)
    }

    /// Update tuples within transaction
    ///
    /// Buffers updates in the transaction's write set instead of writing directly to storage.
    /// This ensures ACID guarantees - writes are only visible after commit.
    pub fn update_tuples(&self, table_name: &str, updates: Vec<(u64, crate::Tuple)>) -> Result<u64> {
        // Lock-free state check
        let state_value = self.state.load(Ordering::Acquire);
        let state = TransactionState::from_u8(state_value);
        if state != TransactionState::Active {
            return Err(Error::transaction("Transaction is not active"));
        }

        let mut update_count = 0u64;

        for (row_id, tuple) in updates {
            // Format key for data table (using main branch format)
            let key = format!("data:{}:{}", table_name, row_id).into_bytes();

            // Serialize tuple
            let use_v2 = self
                .engine_weak
                .as_ref()
                .and_then(std::sync::Weak::upgrade)
                .is_some_and(|e| e.config().storage.row_format_v2);
            let value = super::row_format_v2::encode_row_for_storage(&tuple, use_v2)?;

            // Buffer in write set (will be applied on commit)
            self.put(key, value)?;
            update_count += 1;
        }

        Ok(update_count)
    }

    /// Delete tuples within transaction
    ///
    /// Buffers deletions as tombstones in the transaction's write set.
    /// This ensures ACID guarantees - deletions are only visible after commit.
    pub fn delete_tuples(&self, table_name: &str, row_ids: Vec<u64>) -> Result<u64> {
        // Lock-free state check
        let state_value = self.state.load(Ordering::Acquire);
        let state = TransactionState::from_u8(state_value);
        if state != TransactionState::Active {
            return Err(Error::transaction("Transaction is not active"));
        }

        let mut delete_count = 0u64;

        for row_id in row_ids {
            // Format key for data table (using main branch format)
            let key = format!("data:{}:{}", table_name, row_id).into_bytes();

            // Buffer tombstone in write set (will be applied on commit)
            self.delete(key)?;
            delete_count += 1;
        }

        Ok(delete_count)
    }

    /// Check if transaction is active
    ///
    /// Lock-free atomic check for maximum performance.
    pub fn is_active(&self) -> bool {
        let state_value = self.state.load(Ordering::Acquire);
        TransactionState::from_u8(state_value) == TransactionState::Active
    }

    /// Commit the transaction with a specific timestamp. Tracks its caller, so that the
    /// writer-lock detector names whoever committed, not the write in here.
    #[track_caller]
    pub fn commit_with_timestamp(self, commit_ts: u64) -> Result<()> {
        self.commit_with_timestamp_inner(commit_ts, None, None, &mut |_, _, _| {})
    }

    #[track_caller]
    pub(crate) fn commit_with_timestamp_observed(
        self,
        commit_ts: u64,
        attempt: &super::write_outcome::WriteAttempt,
    ) -> Result<()> {
        self.commit_with_timestamp_inner(commit_ts, Some(attempt), None, &mut |_, _, _| {})
    }

    /// Settle eager indexes before this transaction's end-actions, key claims,
    /// write census and row locks can be released. Native errors settle before
    /// the commit barrier is lifted; early refusals and late durability errors
    /// settle on return while the transaction is still alive.
    #[track_caller]
    pub(crate) fn commit_with_timestamp_settled(
        self,
        commit_ts: u64,
        attempt: &super::write_outcome::WriteAttempt,
        settle: impl FnOnce(&Transaction, super::write_outcome::WriteOutcome, bool),
    ) -> Result<()> {
        self.commit_with_timestamp_settled_by_ref(commit_ts, attempt, settle)
    }

    #[track_caller]
    pub(crate) fn commit_with_timestamp_settled_by_ref(
        &self,
        commit_ts: u64,
        attempt: &super::write_outcome::WriteAttempt,
        settle: impl FnOnce(&Transaction, super::write_outcome::WriteOutcome, bool),
    ) -> Result<()> {
        let mut settle = Some(settle);
        let result =
            self.commit_with_timestamp_inner(commit_ts, Some(attempt), None, &mut |txn, outcome, succeeded| {
                if let Some(settle) = settle.take() {
                    settle(txn, outcome, succeeded);
                }
            });
        if let Some(settle) = settle.take() {
            settle(self, attempt.outcome(), result.is_ok());
        }
        result
    }

    pub(crate) async fn commit_with_timestamp_settled_async(
        &self,
        commit_ts: u64,
        attempt: &super::write_outcome::WriteAttempt,
        settle: impl FnOnce(&Transaction, super::write_outcome::WriteOutcome, bool),
    ) -> Result<()> {
        self.commit_with_timestamp_settled_async_with_engine(commit_ts, attempt, None, settle)
            .await
    }

    pub(crate) async fn commit_with_timestamp_settled_async_with_engine(
        &self,
        commit_ts: u64,
        attempt: &super::write_outcome::WriteAttempt,
        engine_hint: Option<&Arc<super::engine::StorageEngine>>,
        settle: impl FnOnce(&Transaction, super::write_outcome::WriteOutcome, bool),
    ) -> Result<()> {
        let mut settle = Some(settle);
        if self.vector_rows.get().is_some() || !self.is_async_session_commit() {
            let result = self.commit_with_timestamp_inner(
                commit_ts,
                Some(attempt),
                engine_hint,
                &mut |txn, outcome, succeeded| {
                    if let Some(settle) = settle.take() {
                        settle(txn, outcome, succeeded);
                    }
                },
            );
            if let Some(settle) = settle.take() {
                settle(self, attempt.outcome(), result.is_ok());
            }
            return result;
        }
        let prepared = {
            let _on_worker = crate::runtime_offload::WorkerWrite::enter();
            let mut no_vector = None;
            self.prepare_commit_and_write(commit_ts, Some(attempt), true, engine_hint, &mut no_vector)
        };
        let post_gate = match prepared {
            Ok(CommitPrepareOutcome::PendingAsync { pending, ctx }) => {
                let commit_start = ctx.commit_start;
                let write_count = ctx.write_count;
                let mut queued = QueuedCommit {
                    txn: self,
                    commit_ts,
                    attempt,
                    engine_hint,
                    follower: pending,
                    ctx: Some(ctx),
                    settle: settle.take(),
                };
                let written = queued.follower.wait_async(Some(attempt)).await;
                let finished = queued.finish(written);
                settle = queued.settle.take();
                finished.map(|deferred| (deferred, commit_start, write_count))
            }
            Ok(CommitPrepareOutcome::Ready { result, ctx }) => {
                let commit_start = ctx.commit_start;
                let write_count = ctx.write_count;
                self.finish_commit_after_gate(
                    commit_ts,
                    Some(attempt),
                    result,
                    ctx,
                    None,
                    engine_hint,
                    true,
                    None,
                    &mut |txn, outcome, succeeded| {
                        if let Some(settle) = settle.take() {
                            settle(txn, outcome, succeeded);
                        }
                    },
                )
                .map(|deferred| (deferred, commit_start, write_count))
            }
            Err(e) => Err(e),
        };
        let result = match post_gate {
            Ok((Some((mut publication_error, replication_barrier, wal_sync_seq)), commit_start, write_count)) => {
                let fsync_res = if let Some(committer) = &self.group_committer {
                    committer
                        .wait_durable_async_at_seq(Arc::clone(&self.db), wal_sync_seq)
                        .await
                        .map_err(|e| {
                            warn!(
                                txn_id = self.transaction_id,
                                error = %e,
                                "Group WAL fsync failed; commit applied but not durable"
                            );
                            publication_error.take().unwrap_or_else(|| {
                                Error::transaction(format!("Commit failed: WAL group fsync failed: {}", e))
                            })
                        })
                } else {
                    Ok(())
                };
                match fsync_res {
                    Ok(()) => {
                        if let Some(error) = publication_error {
                            Err(error)
                        } else {
                            self.finish_replication_wait_and_log(
                                commit_ts,
                                write_count,
                                commit_start,
                                replication_barrier,
                            );
                            let upgraded_engine;
                            let engine_ref = match engine_hint {
                                Some(e) => Some(e),
                                None => {
                                    upgraded_engine = self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade);
                                    upgraded_engine.as_ref()
                                }
                            };
                            if let Some(eng) = engine_ref {
                                let budget = eng.memory_budget();
                                if budget.total_budget_bytes() <= 64 * 1024 * 1024 {
                                    let needs_flush =
                                        budget.write_buffer_manager().get_usage() > budget.rocksdb_write_buffer_bytes();
                                    if needs_flush {
                                        let db = Arc::clone(&self.db);
                                        let _ = tokio::task::spawn_blocking(move || {
                                            let mut flush_opts = rocksdb::FlushOptions::default();
                                            flush_opts.set_wait(true);
                                            let _ = db.flush_opt(&flush_opts);
                                            super::memory_budget::run_edge_reclaim_hook();
                                        })
                                        .await;
                                    }
                                    if needs_flush || write_count >= 1024 {
                                        super::memory_budget::run_edge_reclaim_hook();
                                    }
                                }
                            }
                            Ok(())
                        }
                    }
                    Err(e) => Err(e),
                }
            }
            Ok((None, _, _)) => Ok(()),
            Err(e) => Err(e),
        };
        if let Some(settle) = settle.take() {
            settle(self, attempt.outcome(), result.is_ok());
        }
        result
    }

    #[track_caller]
    fn commit_with_timestamp_inner(
        &self,
        commit_ts: u64,
        attempt: Option<&super::write_outcome::WriteAttempt>,
        engine_hint: Option<&Arc<super::engine::StorageEngine>>,
        settle: &mut dyn FnMut(&Transaction, super::write_outcome::WriteOutcome, bool),
    ) -> Result<()> {
        let mut vector_plan = self.vector_rows.get().map(|context| context.plan());
        let vector_attempt = vector_plan
            .as_ref()
            .map(|_| super::write_outcome::WriteAttempt::default());
        let attempt = attempt.or(vector_attempt.as_ref());
        // Spec R5.6: as in a schema statement of its own, the layout changes the write makes
        // end after their publication (`DdlJournal::settle_commit`), so no reader takes the
        // new catalog together with what the engine still keeps of the old one.
        let journal = self.ddl_journal.get().filter(|journal| !journal.is_empty());
        let publication = journal.map(|_| super::layout_epochs::PublicationScope::enter());
        match self.prepare_commit_and_write(commit_ts, attempt, false, engine_hint, &mut vector_plan)? {
            CommitPrepareOutcome::Ready { result, ctx } => {
                self.finish_commit_after_gate(
                    commit_ts,
                    attempt,
                    result,
                    ctx,
                    vector_plan.as_mut(),
                    engine_hint,
                    false,
                    publication,
                    settle,
                )?;
                if let Some(journal) = journal {
                    if let Some(engine) = engine_hint
                        .cloned()
                        .or_else(|| self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade))
                    {
                        journal.purge_vacated_names(&engine);
                    }
                }
                Ok(())
            }
            CommitPrepareOutcome::PendingAsync { .. } => {
                Err(Error::internal("unexpected pending async follower in sync commit"))
            }
        }
    }

    #[track_caller]
    fn prepare_commit_and_write(
        &self,
        commit_ts: u64,
        attempt: Option<&super::write_outcome::WriteAttempt>,
        allow_async_follower: bool,
        engine_hint: Option<&Arc<super::engine::StorageEngine>>,
        vector_plan: &mut Option<super::vector_row::VectorRowPlan>,
    ) -> Result<CommitPrepareOutcome> {
        // Spec R5.1: this commit's write is made on behalf of the owner holding the
        // table locks, whichever thread runs it. They are released when the
        // transaction drops, after the write.
        let _bound_locks = self
            .table_locks
            .as_ref()
            .or_else(|| self.raw_table_locks.get())
            .map(super::table_locks::TransactionLocks::bind_existing);
        // Before any durable effect or the committed-state transition. A
        // failed deferred parent check aborts the same whole transaction.
        // The checks read the catalog as this transaction leaves it: a foreign
        // key it dropped (`DROP TABLE parent CASCADE`) has nothing left to check.
        let checked = {
            let _own_schema_changes = self
                .ddl_journal
                .get()
                .filter(|journal| !journal.is_empty())
                .map(|journal| super::ddl_journal::bind(Arc::clone(journal)));
            self.validate_parent_fk_checks()
        };
        if let Err(error) = checked {
            // Low-level callers may already have announced this timestamp. The
            // refusal precedes every write, but must retire that announcement.
            return Err(self.abort_partial_commit(commit_ts, error));
        }
        let upgraded_engine;
        let engine_ref: Option<&Arc<super::engine::StorageEngine>> = match engine_hint {
            Some(e) => Some(e),
            None => {
                upgraded_engine = self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade);
                upgraded_engine.as_ref()
            }
        };
        if let Some(journal) = self.ddl_journal.get().filter(|j| !j.is_empty()) {
            if let Some(engine) = engine_ref {
                if let Err(error) = journal.validate(engine) {
                    return Err(self.abort_partial_commit(commit_ts, error));
                }
            }
        }
        if let Some(landing) = self.rows_landing.get() {
            landing.begin();
        }
        let commit_start =
            if tracing::enabled!(tracing::Level::DEBUG) || self.has_serializable_txn.load(Ordering::Relaxed) {
                Some(std::time::Instant::now())
            } else {
                None
            };
        let mut insert_sidecars: Vec<(Key, Vec<u8>)> = Vec::new();
        let has_pending_sst_pre = self.has_pending_sst.load(Ordering::Acquire);
        if has_pending_sst_pre && self.needs_sst_commit_materialization(engine_ref.map(Arc::as_ref)) {
            self.materialize_all_pending_sst();
        }
        let mut sst_copies = if self.has_pending_sst.swap(false, Ordering::AcqRel) {
            std::mem::take(&mut *self.pending_sst_copies.write())
        } else {
            Vec::new()
        };
        let sst_row_count: usize = sst_copies.iter().map(|s| s.row_count).sum();
        for sc in &mut sst_copies {
            sc.rows_kv = Vec::new();
        }
        let has_pending_sst_commit = !sst_copies.is_empty();
        let (insert_count, small_plain_inserts) = {
            let insert_log = self.insert_log.read();
            let count = insert_log.len();
            if count == 0 {
                (0, true)
            } else {
                let mut all_data = count <= 4;
                let check_vec = self.versioning_enabled || self.vector_rows.get().is_some();
                for (key, value) in insert_log.iter() {
                    if all_data && !key.starts_with(b"data:") {
                        all_data = false;
                    }
                    let is_sc = key.starts_with(b"dict:")
                        || (check_vec
                            && (key.starts_with(b"col:")
                                || key.starts_with(b"cas:")
                                || key.starts_with(b"meta:table:")
                                || key.starts_with(b"meta:attmissing:")));
                    if is_sc {
                        insert_sidecars.push((key.clone(), value.clone()));
                    }
                }
                (count, all_data)
            }
        };
        let row_counter_count = self.row_counter_stages.read().len();
        let escrow_count = if self.has_staged_deltas.load(Ordering::Acquire) {
            self.staged_deltas.lock().len()
        } else {
            0
        };
        let write_set_count = if self.write_set_nonempty.load(Ordering::Acquire) {
            self.write_set.len()
        } else {
            0
        };
        let write_count = write_set_count + insert_count + row_counter_count + escrow_count + sst_row_count;
        let lock_count = if tracing::enabled!(tracing::Level::TRACE) {
            self.acquired_locks.read().len()
        } else {
            0
        };

        trace!(
            txn_id = self.transaction_id,
            session_id = ?self.session_id,
            commit_ts = commit_ts,
            write_count = write_count,
            lock_count = lock_count,
            "Committing transaction"
        );

        // Check and transition state atomically
        let current = self.state.compare_exchange(
            TransactionState::Active.to_u8(),
            TransactionState::Committed.to_u8(),
            Ordering::AcqRel,
            Ordering::Acquire,
        );

        if current.is_err() {
            warn!(txn_id = self.transaction_id, "Commit failed: transaction not active");
            // The caller may have announced this timestamp; retire it (a no-op otherwise).
            self.retire_announcement(commit_ts);
            return Err(Error::transaction("Transaction is not active"));
        }

        // Step (C): Serializable commit-time backward validation (Phase Delta) inside
        // the ordered commit window, before first-committer-wins write-set publication.
        if self.has_serializable_txn.load(Ordering::Acquire) {
            if let Some(ser) = self.serializable_txn() {
                if ser.is_serializable() && !ser.is_read_only() {
                    if ser.has_reads() {
                        if let Some(registry) = &self.conflict_registry {
                            let timeout = self
                                .table_locks
                                .as_ref()
                                .or_else(|| self.raw_table_locks.get())
                                .map_or(std::time::Duration::from_secs(30), |tl| tl.locks().timeout());
                            if registry
                                .wait_applied_at_or_below(commit_ts.saturating_sub(1), timeout)
                                .is_err()
                            {
                                ser.registry().stats().note_failure("order_wait_timeout", None);
                                let err = Error::SerializationFailure {
                                    kind: crate::error::SerializationKind::ReadWriteDependency,
                                    reason: "order_wait_timeout",
                                    table: None,
                                    key: None,
                                };
                                return Err(self.abort_partial_commit(commit_ts, err));
                            }
                        }
                        let tl_ref = self
                            .table_locks
                            .as_ref()
                            .or_else(|| self.raw_table_locks.get())
                            .map(|tl| tl.locks());
                        let owner_lock_id = tl_ref.and_then(|tl| tl.current_owner_id());
                        if let Err(err) = super::serializable::validate::delta_validate_with_reader(
                            tl_ref,
                            &ser,
                            commit_ts,
                            owner_lock_id,
                            &|tbl, rid, ts| self.snapshot_manager.read_row_tuple_at_snapshot(tbl, rid, ts),
                        ) {
                            return Err(self.abort_partial_commit(commit_ts, err));
                        }
                        ser.registry()
                            .stats()
                            .serializable_commits_validated
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        ser.registry()
                            .stats()
                            .serializable_commits_read_only
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }

        // R0.2: first-committer-wins. Validate the write set against commits
        // newer than our snapshot and record ours — atomically w.r.t. other
        // committers. Runs before the batch is built; insert_log rows use
        // never-reused engine row ids and skip the registry by design.
        if let Some(registry) = &self.conflict_registry {
            if self.conflict_validation || registry.has_validating_transactions() {
                if let Err((key, committed_ts)) = registry.validate_and_record(
                    self.write_set.as_dashmap(),
                    self.conflict_validation,
                    self.snapshot_ts.load(Ordering::Acquire),
                    commit_ts,
                ) {
                    self.retire_announcement(commit_ts);
                    self.acquired_locks.write().clear();
                    self.write_set.clear();
                    self.write_set_nonempty.store(false, Ordering::Release);
                    if let Some(pre_images) = self.pre_images.get() {
                        pre_images.clear();
                    }
                    self.insert_log.write().clear();
                    self.row_counter_stages.write().clear();
                    self.state.store(TransactionState::Aborted.to_u8(), Ordering::Release);
                    warn!(
                        txn_id = self.transaction_id,
                        snapshot_ts = self.snapshot_ts.load(Ordering::Acquire),
                        committed_ts = committed_ts,
                        "Commit aborted: write-write conflict"
                    );
                    let parsed = parse_txn_row_key(&key);
                    let table_opt = parsed.map(|(_, t, _)| t.to_string());
                    let key_opt = Some(match parsed {
                        Some((_, _, r)) => format!("row {r}"),
                        None => String::from_utf8_lossy(&key).into_owned(),
                    });
                    if let Some(ser_reg) = &self.serializable_registry {
                        ser_reg.stats().note_failure("ww_commit", table_opt.as_deref());
                    }
                    return Err(Error::SerializationFailure {
                        kind: crate::error::SerializationKind::ConcurrentUpdate,
                        reason: "ww_commit",
                        table: table_opt,
                        key: key_opt,
                    });
                }
            }
        }
        if write_count > 0 {
            run_commit_stamp_hook("transaction", commit_ts);
        }

        let reverse_ts = u64::MAX - commit_ts;
        let mut commit_ts_itoa = itoa::Buffer::new();
        let commit_ts_slice: &[u8] = if self.versioning_enabled {
            commit_ts_itoa.format(commit_ts).as_bytes()
        } else {
            b""
        };
        let mut reverse_ts_padded = [b'0'; 20];
        let reverse_ts_slice: &[u8] = if self.versioning_enabled {
            let mut rev_itoa = itoa::Buffer::new();
            let digits = rev_itoa.format(reverse_ts).as_bytes();
            let start = 20usize.saturating_sub(digits.len());
            if let Some(dst) = reverse_ts_padded.get_mut(start..20) {
                dst.copy_from_slice(digits);
            }
            &reverse_ts_padded
        } else {
            b""
        };
        let commit_ts_bytes = commit_ts.to_be_bytes();

        // Apply write set atomically using RocksDB batch (materialized lazily when eager keys are written)
        let mut batch_opt: Option<rocksdb::WriteBatch> = None;
        let mut ddl_wal_ops = Vec::new();
        let mut renamed_side_data = super::table_moves::SideDataGuards::default();
        if let Some(journal) = self.ddl_journal.get().filter(|j| !j.is_empty()) {
            if let Some(engine) = engine_ref {
                let batch = batch_opt.get_or_insert_with(rocksdb::WriteBatch::default);
                match journal.prepare_commit(engine, commit_ts, batch) {
                    Ok((ops, guards)) => {
                        ddl_wal_ops = ops;
                        renamed_side_data = guards;
                    }
                    Err(error) => return Err(self.abort_partial_commit(commit_ts, error)),
                }
            }
        }
        let elide = self.versioning_enabled && self.snapshot_manager.elide_latest_version();
        let mut version_key_buf = Vec::new();
        let mut version_index_key_buf = Vec::new();

        let mut history_sidecars = std::collections::HashMap::new();
        {
            let is_sidecar = |key: &[u8]| {
                key.starts_with(b"dict:")
                    || ((self.versioning_enabled || self.vector_rows.get().is_some())
                        && (key.starts_with(b"col:")
                            || key.starts_with(b"cas:")
                            || key.starts_with(b"meta:table:")
                            || key.starts_with(b"meta:attmissing:")))
            };
            for (key, value) in insert_sidecars {
                history_sidecars.insert(key, Some(value));
            }
            if self.write_set_nonempty.load(Ordering::Acquire) {
                for entry in self.write_set.iter().filter(|entry| is_sidecar(entry.key())) {
                    history_sidecars.insert(entry.key().clone(), entry.value().clone());
                }
            }
            if self.versioning_enabled || self.vector_rows.get().is_some() {
                if let Some(journal) = self.ddl_journal.get().filter(|j| !j.is_empty()) {
                    for prefix in [b"meta:table:".as_slice(), b"meta:attmissing:".as_slice()] {
                        for (key, op) in journal.scan_overlay_prefix(prefix) {
                            let value = match op {
                                super::ddl_journal::StagedCatalogOp::Put(plain) => {
                                    match super::tde::seal(self.key_manager.as_deref(), &plain) {
                                        Ok(sealed) => Some(sealed.into_owned()),
                                        Err(error) => return Err(self.abort_partial_commit(commit_ts, error)),
                                    }
                                }
                                super::ddl_journal::StagedCatalogOp::Deleted => None,
                            };
                            history_sidecars.insert(key, value);
                        }
                    }
                }
            }
        }
        let pending_history = |key: &[u8]| history_sidecars.get(key).cloned();
        let pending_history: Option<&super::time_travel::PendingHistoryRead<'_>> =
            (!history_sidecars.is_empty()).then_some(&pending_history);
        // Match direct writers' order: dictionary serialization BEFORE columnar
        // stats. Decode remains unlocked for the gate's old-row freeze hook.
        let writes_dictionaries = history_sidecars.keys().any(|key| key.starts_with(b"dict:"));

        let mut wal_target: Option<Arc<RwLock<WriteAheadLog>>> = self.wal.as_ref().map(Arc::clone);
        let skip_dml_wal_lsn = wal_target.is_some() && !self.dml_logical_wal_enabled;
        let mut derive_dml_wal = wal_target.is_some() && self.dml_logical_wal_enabled;
        let mut wal_sync_flag = if derive_dml_wal { self.logical_wal_sync } else { false };
        if wal_target.is_none() && self.derive_wal_at_commit.load(Ordering::Acquire) {
            if let Some(wal) = &self.statement_wal {
                if write_count > 0 {
                    wal_target = Some(Arc::clone(wal));
                    derive_dml_wal = true;
                    wal_sync_flag = self.derive_wal_sync.load(Ordering::Acquire);
                }
            }
        }
        let mut captured_wal_ops: Vec<WalOperation> = Vec::new();
        if super::wal::statement_capture::has_active_frames() {
            if let Some(wal) = &self.statement_wal {
                if let Some((captured, wants_sync)) = wal.read().take_statement_capture(self.transaction_id) {
                    if !captured.is_empty() {
                        if wal_target.is_none() {
                            wal_target = Some(Arc::clone(wal));
                            wal_sync_flag = wants_sync;
                        } else {
                            wal_sync_flag |= wants_sync;
                        }
                        captured_wal_ops = captured;
                    }
                }
            }
        }
        let on_commit = if self.commit_wal_ops.read().is_empty() {
            Vec::new()
        } else {
            std::mem::take(&mut *self.commit_wal_ops.write())
        };
        if !on_commit.is_empty() && wal_target.is_none() {
            if let Some(wal) = self.wal.as_ref().or(self.statement_wal.as_ref()) {
                wal_target = Some(Arc::clone(wal));
                wal_sync_flag = self.logical_wal_sync;
            }
        }
        if !ddl_wal_ops.is_empty() && wal_target.is_none() {
            if let Some(wal) = self.wal.as_ref().or(self.statement_wal.as_ref()) {
                wal_target = Some(Arc::clone(wal));
                wal_sync_flag = self.logical_wal_sync;
            }
        }

        let noted_shard = if self.gate.shard_state().is_some_and(|st| st.is_sharded_node()) {
            self.noted_shard_writes.lock().clone()
        } else {
            None
        };
        let has_shard_writes = noted_shard.is_some();
        let has_shard_ref_writes = noted_shard.as_ref().is_some_and(|n| !n.reference_tables.is_empty());
        let shard_blocks_combiner = has_shard_writes
            && (has_shard_ref_writes
                || self.gate.shard_dirty_active()
                || self.gate.shard_state().is_some_and(|st| {
                    st.verify_write_groups.load(Ordering::Relaxed)
                        || noted_shard.as_ref().is_some_and(|n| {
                            let v = st.map.load();
                            v.version == 0 || !v.confirmed || v.generation != n.first_generation
                        })
                }));
        let group_fsync_pre = self.sync_commit && self.rocksdb_wal_enabled && self.group_committer.is_some();
        let needs_sync_write_pre = (self.sync_commit && !group_fsync_pre) || wal_sync_flag;
        let had_staged_deltas = self.has_staged_deltas.load(Ordering::Acquire);
        let (mut cohort_escrow_ticket, deferred_escrow_tables) = if had_staged_deltas {
            let touches_columnar_pre = self.write_set_nonempty.load(Ordering::Acquire)
                && self.write_set.iter().any(|entry| {
                    let k = entry.key();
                    k.starts_with(b"col:")
                        || k.starts_with(b"colz:")
                        || k.starts_with(b"colp:")
                        || k.starts_with(b"colpm:")
                });
            let can_defer_now = self.can_defer_escrow_to_combiner_with_engine(engine_ref)
                && ddl_wal_ops.is_empty()
                && captured_wal_ops.is_empty()
                && on_commit.is_empty()
                && !needs_sync_write_pre
                && !writes_dictionaries
                && vector_plan.is_none()
                && !touches_columnar_pre
                && !shard_blocks_combiner
                && self.ddl_journal.get().is_none_or(|j| j.is_empty());
            if can_defer_now {
                match self.drain_escrow_to_cohort_ticket(
                    commit_ts,
                    derive_dml_wal,
                    wal_target.as_ref().map(Arc::clone),
                    engine_ref,
                ) {
                    Some((ticket, tables)) => (Some(ticket), tables),
                    None => (None, Vec::new()),
                }
            } else {
                if let Err(error) = self.materialize_all_escrow_for_commit() {
                    return Err(self.abort_partial_commit(commit_ts, error));
                }
                (None, Vec::new())
            }
        } else {
            (None, Vec::new())
        };
        let cohort_escrow_is_some = cohort_escrow_ticket.is_some();
        let has_materialized_escrow =
            had_staged_deltas && !cohort_escrow_is_some && !self.escrow_commits.lock().is_empty();
        let write_set_has_entries = self.write_set_nonempty.load(Ordering::Acquire);
        let mut all_staged_keys_are_data = true;
        let unattributed_writes = self.has_unattributed_writes.load(Ordering::Acquire);

        let mv_or_rt_active = engine_ref.is_some_and(|engine| {
            let check_mv = engine.should_track_mv_deltas();
            let check_rt = engine.commit_bus().has_any_listeners();
            let check_tcdc = engine.has_active_tenant_cdc();
            if !check_mv && !check_rt && !check_tcdc {
                return false;
            }
            let unattr = unattributed_writes;
            let tables_guard = (!unattr).then(|| self.written_tables.read_guard());
            (check_mv
                && (unattr
                    || tables_guard
                        .as_ref()
                        .is_some_and(|g| g.iter().any(|t| engine.should_track_mv_deltas_for_table(t)))))
                || (check_rt
                    && (unattr
                        || tables_guard
                            .as_ref()
                            .is_some_and(|g| g.iter().any(|t| engine.commit_bus().has_table_subscribers(t)))))
                || (check_tcdc
                    && (unattr
                        || tables_guard
                            .as_ref()
                            .is_some_and(|g| g.iter().any(|t| engine.should_track_tenant_cdc_for_table(t)))))
        });
        let mut cached_no_non_deferred_smfi: Option<bool> = None;
        let mut check_no_non_deferred_smfi = || -> bool {
            if let Some(cached) = cached_no_non_deferred_smfi {
                return cached;
            }
            let ok = engine_ref.is_none_or(|e| {
                let non_escrow = self.non_escrow_tables.lock();
                if non_escrow.is_empty()
                    && !has_materialized_escrow
                    && cohort_escrow_is_some
                    && !write_set_has_entries
                    && insert_count == 0
                    && !unattributed_writes
                {
                    return true;
                }
                !self.written_tables.read_guard().iter().any(|t| {
                    let only_deferred_escrow =
                        deferred_escrow_tables.iter().any(|dt| dt == t) && !non_escrow.iter().any(|ne| ne == t);
                    !only_deferred_escrow && e.implicit_smfi().has_table(t)
                })
            });
            cached_no_non_deferred_smfi = Some(ok);
            ok
        };
        let can_defer_batch_to_combiner = allow_async_follower
            && !write_set_has_entries
            && small_plain_inserts
            && cohort_escrow_is_some
            && self.key_manager.is_none()
            && !crate::write_volume::enabled()
            && self.gate.can_accept_cohort_escrow()
            && self.rocksdb_wal_enabled
            && !needs_sync_write_pre
            && !writes_dictionaries
            && history_sidecars.is_empty()
            && ddl_wal_ops.is_empty()
            && captured_wal_ops.is_empty()
            && on_commit.is_empty()
            && vector_plan.is_none()
            && !mv_or_rt_active
            && !self.is_on_branch()
            && !unattributed_writes
            && !shard_blocks_combiner
            && !has_materialized_escrow
            && !has_pending_sst_commit
            && self.ddl_journal.get().is_none_or(|j| j.is_empty())
            && self.serializable_registry.as_ref().is_none_or(|r| !r.should_publish())
            && check_no_non_deferred_smfi();

        if has_pending_sst_commit {
            let batch = batch_opt.get_or_insert_with(rocksdb::WriteBatch::default);
            for sc in &sst_copies {
                batch.delete(super::index_snapshot::art_snapshot_marker_key(&sc.table_name));
                if self.versioning_enabled {
                    let marker_key =
                        super::copy_marker::CopyMarkers::marker_key(&sc.table_name, sc.first_row_id, sc.last_row_id);
                    batch.put(marker_key.as_bytes(), commit_ts_bytes);
                    if crate::write_volume::enabled() {
                        crate::write_volume::add(crate::write_volume::Category::Version, (marker_key.len() + 8) as u64);
                    }
                }
            }
        }

        let active_journal = self.ddl_journal.get().filter(|j| !j.is_empty()).map(Arc::as_ref);
        if !can_defer_batch_to_combiner && insert_count > 0 {
            let batch = batch_opt.get_or_insert_with(rocksdb::WriteBatch::default);
            let insert_log = self.insert_log.read();
            for (key, val) in insert_log.iter() {
                if write_set_has_entries && self.write_set.contains_key(key) {
                    continue;
                }
                if all_staged_keys_are_data && !key.starts_with(b"data:") {
                    all_staged_keys_are_data = false;
                }
                if let Some(plan) = vector_plan.as_mut() {
                    if let Err(error) = plan.stage(key, Some(val.as_slice()), pending_history, active_journal, batch) {
                        return Err(self.abort_partial_commit(commit_ts, error));
                    }
                }
                if let Err(e) = Self::put_versioned_batch(
                    batch,
                    self.key_manager.as_deref(),
                    &self.snapshot_manager,
                    pending_history,
                    key,
                    val,
                    self.versioning_enabled,
                    elide,
                    commit_ts_slice,
                    reverse_ts_slice,
                    &commit_ts_bytes,
                    &mut version_key_buf,
                    &mut version_index_key_buf,
                ) {
                    // Sealing a row value can fail only if AES-GCM itself
                    // fails. It must abort the commit, never fall back to
                    // writing the row in the clear — but it must NOT `?` out
                    // past the in-flight bookkeeping (see the counter loop
                    // below for the same hazard). The `insert_log` read guard
                    // is released by this return; `abort_partial_commit`
                    // touches only the registry, the lock set and the state.
                    return Err(self.abort_partial_commit(commit_ts, e));
                }
            }
        }

        // Iterate over DashMap entries
        let mut touches_columnar = false;
        let has_held_row_locks = !self.held_rows.lock().is_empty() || has_materialized_escrow;
        let pre_images_map = self.pre_images.get();
        let has_pre_images = pre_images_map.is_some_and(|m| !m.is_empty());
        if write_set_has_entries {
            let batch = batch_opt.get_or_insert_with(rocksdb::WriteBatch::default);
            for entry in self.write_set.iter() {
                let (key, value) = (entry.key(), entry.value());
                if all_staged_keys_are_data && !key.starts_with(b"data:") {
                    all_staged_keys_are_data = false;
                }
                // R3.1/R3.3: columnar batches stage zone-stats (`colz:`) and
                // live-row presence (`colp:`) sidecars alongside the batch.
                // Applying them under the zone-stats write lock (below) keeps
                // lazy stats/presence backfill from racing this commit.
                if !touches_columnar
                    && (key.starts_with(b"col:")
                        || key.starts_with(b"colz:")
                        || key.starts_with(b"colp:")
                        || key.starts_with(b"colpm:"))
                {
                    touches_columnar = true;
                }
                let is_overwrite =
                    has_held_row_locks || (has_pre_images && pre_images_map.is_some_and(|m| m.contains_key(key)));
                // Preserve history in the SAME batch before replacing a main row.
                // A bulk-loaded/older row may have no version yet: without its
                // pre-image, the first transaction update makes it disappear from
                // every earlier snapshot. The helper also materializes COPY and
                // elided versions. Errors must retire the in-flight commit.
                if self.versioning_enabled {
                    if let Some(rest) = key.strip_prefix(b"data:".as_slice()) {
                        if let Ok(text) = std::str::from_utf8(rest) {
                            if let Some((table, row)) = text.rsplit_once(':') {
                                if let Ok(row_id) = row.parse::<u64>() {
                                    let cached_pre = if has_pre_images {
                                        pre_images_map.and_then(|m| m.get(key))
                                    } else {
                                        None
                                    };
                                    let pre_slice = cached_pre.as_deref().map(Vec::as_slice);
                                    if let Err(error) = self
                                        .snapshot_manager
                                        .stage_row_pre_history_with_image(batch, table, row_id, commit_ts, pre_slice)
                                    {
                                        return Err(self.abort_partial_commit(commit_ts, error));
                                    }
                                }
                            }
                        }
                    }
                }
                if let Some(plan) = vector_plan.as_mut() {
                    if let Err(error) = plan.stage(key, value.as_deref(), pending_history, active_journal, batch) {
                        return Err(self.abort_partial_commit(commit_ts, error));
                    }
                }
                match value {
                    Some(val) => {
                        if let Err(e) = Self::put_versioned_batch(
                            batch,
                            self.key_manager.as_deref(),
                            &self.snapshot_manager,
                            pending_history,
                            key,
                            val,
                            self.versioning_enabled,
                            elide && !is_overwrite,
                            commit_ts_slice,
                            reverse_ts_slice,
                            &commit_ts_bytes,
                            &mut version_key_buf,
                            &mut version_index_key_buf,
                        ) {
                            // See the insert_log loop: abort, never write in the clear.
                            return Err(self.abort_partial_commit(commit_ts, e));
                        }
                    }
                    None => {
                        batch.delete(key);
                        if let Some(rest) = key.strip_prefix(b"data:".as_slice()) {
                            if let Ok(text) = std::str::from_utf8(rest) {
                                if let Some((table, row)) = text.rsplit_once(':') {
                                    if let Ok(row_id) = row.parse::<u64>() {
                                        self.snapshot_manager.clear_hot_materialized_version(table, row_id);
                                    }
                                }
                            }
                        }
                        // Sprinter 6bc4a4040eb7 (B4): when the row went. In the same
                        // batch: `AS OF` a time before this returns the row, and an
                        // `AS OF` branch anchored there too.
                        if self.versioning_enabled {
                            Self::put_delete_event_batch(
                                batch,
                                key,
                                commit_ts,
                                reverse_ts_slice,
                                &mut version_index_key_buf,
                            );
                        }
                        // W3.2: buffered DELETE tombstone (`data:` key bytes).
                        if crate::write_volume::enabled() {
                            crate::write_volume::add_row();
                            crate::write_volume::add(crate::write_volume::Category::Data, key.len() as u64);
                        }
                    }
                }
            }
        }

        let (pending_commit_events, wrote_deltas) = if let Some(engine) = engine_ref {
            let unattr = self.has_unattributed_writes.load(Ordering::Acquire);
            let any_table_mv = engine.should_track_mv_deltas()
                && (unattr
                    || self
                        .written_tables
                        .read_guard()
                        .iter()
                        .any(|t| engine.should_track_mv_deltas_for_table(t)));
            let any_table_rt = engine.commit_bus().has_any_listeners()
                && (unattr
                    || self
                        .written_tables
                        .read_guard()
                        .iter()
                        .any(|t| engine.commit_bus().has_table_subscribers(t)));
            if any_table_mv || any_table_rt {
                let batch = batch_opt.get_or_insert_with(rocksdb::WriteBatch::default);
                match engine.prepare_txn_commit_notifications_and_deltas(
                    &self.insert_log.read(),
                    self.write_set.as_dashmap(),
                    batch,
                ) {
                    Ok(events) => (events, any_table_mv),
                    Err(error) => return Err(self.abort_partial_commit(commit_ts, error)),
                }
            } else {
                (Vec::new(), false)
            }
        } else {
            (Vec::new(), false)
        };
        if let Some(engine) = engine_ref {
            let tables_guard = self.written_tables.read_guard();
            if let Err(error) = engine.check_tenant_migration_fence_for_txn(
                unattributed_writes,
                tables_guard.iter().map(String::as_str),
                &self.insert_log.read(),
                self.write_set.as_dashmap(),
            ) {
                return Err(self.abort_partial_commit(commit_ts, error));
            }
        }
        let mut pending_tcdc_publish = if let Some(engine) = engine_ref {
            if engine.has_active_tenant_cdc() {
                let batch = batch_opt.get_or_insert_with(rocksdb::WriteBatch::default);
                match engine.stage_txn_tcdc_events(
                    &self.insert_log.read(),
                    self.write_set.as_dashmap(),
                    batch,
                ) {
                    Ok(tcdc) => tcdc,
                    Err(error) => return Err(self.abort_partial_commit(commit_ts, error)),
                }
            } else {
                None
            }
        } else {
            None
        };

        // W2.5: raise the committed-write watermark for every table this
        // transaction wrote to `commit_ts` BEFORE the batch is visible.
        // Deferred pure-CF0 combiner commits deduplicate and raise watermarks
        // on the combiner thread immediately before applying the cohort batch.
        let defer_watermarks_to_combiner =
            can_defer_batch_to_combiner && allow_async_follower && self.write_watermarks.is_some();
        if !defer_watermarks_to_combiner {
            self.raise_write_watermarks_for_written_tables(commit_ts);
        }

        // Normalize staged row counters before building logical WAL entries
        // (`UpdateCounter` ops read `row_counter_stages`). When the gate has the
        // engine's atomic high-water map, this is lock-free and `counter_lock`
        // is deferred into `WriteGate` right around the final write/cohort.
        let has_counter_stages = !self.row_counter_stages.read().is_empty();
        if has_counter_stages {
            for (name, staged) in self.row_counter_stages.write().iter_mut() {
                if super::identity_restart::is_restart_time(name) {
                    *staged = commit_ts;
                }
            }
        }
        if has_counter_stages
            && !(can_defer_batch_to_combiner && (!derive_dml_wal || !wal_sync_flag))
            && self.gate.has_counter_values()
        {
            for (table, staged) in self.row_counter_stages.write().iter_mut() {
                if let Some(current) = self.gate.raise_counter_high_water(table, *staged) {
                    *staged = current;
                }
            }
        }

        // Explicit/session transactions derive history from the final staged
        // insert_log, write_set and row_counter_stages. An implicit statement
        // can instead contribute its captured operations. In every case stage
        // the resulting operations into THIS data batch before its one write,
        // then publish or abandon after the write's outcome. Neither an append
        // before data nor an append after data is an atomic substitute.
        //
        // Current-format startup adopts durable RocksDB groups without logical
        // redo. It cannot repair detached history or re-execute an older image
        // over a later committed value. Explicit replay is a separate API.
        // Build the plan before the columnar stats guard; publication and ACK
        // occur after the data write and after inner storage guards release.
        // (`wal_target`, `derive_dml_wal`, `wal_sync_flag`, `captured_wal_ops`, `on_commit`
        // were resolved earlier before escrow deferral.)

        // R3.1: exclude zone-stats backfill while columnar batches + their
        // stats sidecars are applied (no-op guard for non-columnar commits).
        // Counter serialization (when present) is already held here. Keep the
        // direct INSERT order counter -> dictionary writer -> columnar stats.
        let dictionary_guard = writes_dictionaries.then(|| self.snapshot_manager.dictionary_writer_lock());
        for (key, proposed) in history_sidecars.iter().filter(|(key, _)| key.starts_with(b"dict:")) {
            if let Some(proposed) = proposed {
                if let Err(error) = self.snapshot_manager.validate_staged_dictionary(key, proposed) {
                    return Err(self.abort_partial_commit(commit_ts, error));
                }
            }
        }
        let _columnar_stats_guard = renamed_side_data
            .columnar
            .take()
            .or_else(|| touches_columnar.then(super::columnar::stats_write_lock));
        // A staged complete marker requests a cold manifest rebuild in THIS
        // group. Use current rows under the stats lock, plus final transaction
        // changes, so an intervening committed insert cannot be lost.
        if touches_columnar {
            let mut presence_tables: Vec<String> = self
                .write_set
                .iter()
                .filter_map(|entry| {
                    (entry.value().as_deref() == Some(&[1u8][..]))
                        .then(|| {
                            entry
                                .key()
                                .strip_prefix(b"colpm:")
                                .and_then(|name| std::str::from_utf8(name).ok())
                                .map(str::to_owned)
                        })
                        .flatten()
                })
                .collect();
            presence_tables.sort();
            for table in presence_tables {
                let data_prefix = format!("data:{table}:").into_bytes();
                let presence_prefix = format!("colp:{table}:").into_bytes();
                let parse_row = |key: &[u8]| {
                    key.strip_prefix(data_prefix.as_slice())
                        .and_then(|digits| std::str::from_utf8(digits).ok())
                        .and_then(|digits| digits.parse::<u64>().ok())
                };
                // insert_log precedes write_set in the batch. Applying the latter
                // last also handles an inserted row subsequently deleted/changed.
                let mut changes: Vec<(u64, bool)> = self
                    .insert_log
                    .read()
                    .iter()
                    .filter_map(|(key, _)| parse_row(key).map(|id| (id, true)))
                    .collect();
                let mut pending_presence_keys = Vec::new();
                for entry in self.write_set.iter() {
                    if let Some(id) = parse_row(entry.key()) {
                        changes.push((id, entry.value().is_some()));
                    } else if entry.key().starts_with(&presence_prefix) {
                        pending_presence_keys.push(entry.key().clone());
                    }
                }
                let skip_committed_rows = self
                    .ddl_journal
                    .get()
                    .is_some_and(|j| j.is_created_in_journal(&table) || j.hidden_row_ceiling(&table).is_some())
                    || self.ddl_row_masks.lock().contains_key(&table);
                let batch = batch_opt.get_or_insert_with(rocksdb::WriteBatch::default);
                if let Err(error) = super::columnar::ColumnarStore::stage_complete_presence_for_transaction(
                    &self.db,
                    batch,
                    &table,
                    &changes,
                    &pending_presence_keys,
                    skip_committed_rows,
                ) {
                    return Err(self.abort_partial_commit(commit_ts, error));
                }
            }
        }

        let group_fsync = self.sync_commit && self.rocksdb_wal_enabled && self.group_committer.is_some();

        // Stage the logical WAL entries into the commit batch (reserving their LSNs)
        // directly from borrowed staged buffers without per-entry Vec/String clones.
        let defer_dml_wal = wal_target.is_some()
            && allow_async_follower
            && derive_dml_wal
            && !wal_sync_flag
            && self.rocksdb_wal_enabled
            && self.gate.has_counter_values()
            && self.key_manager.is_none()
            && all_staged_keys_are_data
            && !touches_columnar
            && !writes_dictionaries
            && !wrote_deltas
            && history_sidecars.is_empty()
            && ddl_wal_ops.is_empty()
            && captured_wal_ops.is_empty()
            && on_commit.is_empty()
            && vector_plan.is_none()
            && !self.is_on_branch()
            && !unattributed_writes
            && !shard_blocks_combiner
            && !has_materialized_escrow
            && !has_pending_sst_commit
            && self.ddl_journal.get().is_none_or(|j| j.is_empty())
            && self.serializable_registry.as_ref().is_none_or(|r| !r.should_publish())
            && (batch_opt.as_ref().is_some_and(|b| !b.is_empty())
                || (can_defer_batch_to_combiner && insert_count > 0)
                || has_counter_stages
                || cohort_escrow_is_some)
            && check_no_non_deferred_smfi();
        self.had_commit_wal.store(false, Ordering::Relaxed);
        let mut staged_wal = None;
        let mut wal_force_sync = false;
        if !defer_dml_wal {
            if let Some(ref wal) = wal_target {
                match self.stage_commit_wal_into_batch_opt(
                    wal,
                    derive_dml_wal,
                    write_set_has_entries,
                    &ddl_wal_ops,
                    &captured_wal_ops,
                    &on_commit,
                    &mut batch_opt,
                ) {
                    Ok(Some(staged)) => {
                        wal_force_sync = wal_sync_flag;
                        staged_wal = Some((Arc::clone(wal), staged));
                        self.had_commit_wal.store(true, Ordering::Relaxed);
                    }
                    Ok(None) => {}
                    Err(e) => return Err(self.abort_staged_wal_commit(commit_ts, e)),
                }
            }
        }

        // Spec R5.4 (F1.5): the `snapshot:` record `AS OF` resolves this commit by
        // rides the commit's own group (it was a write group of its own after it).
        // A commit that writes nothing registers it as before, below.
        let (mut staged_snapshot, defer_snapshot_write) = if can_defer_batch_to_combiner {
            (
                Some(self.snapshot_manager.allocate_snapshot_only(commit_ts, None)),
                true,
            )
        } else if batch_opt.as_ref().is_none_or(rocksdb::WriteBatch::is_empty)
            && !has_counter_stages
            && !cohort_escrow_is_some
            && !has_pending_sst_commit
        {
            (None, false)
        } else {
            let batch = batch_opt.get_or_insert_with(rocksdb::WriteBatch::default);
            match self.snapshot_manager.stage_snapshot_record(batch, commit_ts, None) {
                Ok(metadata) => (Some(metadata), false),
                Err(e) => {
                    if let Some((wal, staged)) = staged_wal.take() {
                        wal.read().abandon_staged(staged);
                    }
                    return Err(self.abort_partial_commit(commit_ts, e));
                }
            }
        };

        let _shard_map_guard = if has_shard_writes {
            let batch = batch_opt.get_or_insert_with(rocksdb::WriteBatch::default);
            match crate::shard::guard::before_commit(
                self.db.as_ref(),
                self.gate.shard_state().map(Arc::as_ref),
                noted_shard.as_ref(),
                batch,
            ) {
                Ok(guard) => guard,
                Err(e) => {
                    if let Some((wal, staged)) = staged_wal.take() {
                        wal.read().abandon_staged(staged);
                    }
                    return Err(self.abort_partial_commit(commit_ts, e));
                }
            }
        } else {
            None
        };

        let wrote = batch_opt.as_ref().is_some_and(|b| !b.is_empty())
            || can_defer_batch_to_combiner
            || has_counter_stages
            || cohort_escrow_is_some
            || has_pending_sst_commit;
        if let Some(plan) = vector_plan.as_mut() {
            plan.write_call_started();
        }
        let wal_last_lsn = staged_wal.as_ref().and_then(|(_, staged)| staged.highest_lsn());
        let needs_sync_write =
            (self.sync_commit && !group_fsync) || has_pending_sst_commit || wal_force_sync;
        let can_combine = self.gate.has_counter_values()
            && self.rocksdb_wal_enabled
            && !needs_sync_write
            && !has_pending_sst_commit
            && self.key_manager.is_none()
            && !touches_columnar
            && !writes_dictionaries
            && !shard_blocks_combiner
            && !has_materialized_escrow
            && self.ddl_journal.get().is_none_or(|j| j.is_empty());

        let in_flight_guards: Vec<super::row_locks::OwnedInFlightTableMutationGuard> = if wrote && !self.is_on_branch()
        {
            self.row_locks
                .as_ref()
                .map(|set| {
                    self.written_tables
                        .read_guard()
                        .iter()
                        .map(|tbl| set.locks.begin_table_mutation_owned(tbl))
                        .collect()
                })
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let mut handed_snapshot_to_gate = false;
        macro_rules! post_ctx {
            ($sw:expr, $ss:expr, $h:expr) => {
                CommitPostGateCtx {
                    commit_start,
                    write_count,
                    wrote,
                    write_set_has_entries,
                    has_inserts: insert_count > 0,
                    writes_dictionaries,
                    has_pre_images,
                    has_held_row_locks,
                    has_materialized_escrow,
                    cohort_escrow_is_some,
                    deferred_escrow_tables,
                    staged_wal: $sw,
                    staged_snapshot: $ss,
                    handed_snapshot_to_gate: $h,
                    pending_commit_events,
                    pending_tcdc_publish: pending_tcdc_publish.take(),
                    group_fsync,
                    in_flight_guards,
                }
            };
        }

        if wrote && !has_pending_sst_commit && (can_combine || cohort_escrow_is_some) {
            let counter_stages: Vec<(String, u64)> = if has_counter_stages {
                self.row_counter_stages
                    .read()
                    .iter()
                    .map(|(k, v)| (k.clone(), *v))
                    .collect()
            } else {
                Vec::new()
            };
            let gate_snapshot = if defer_snapshot_write {
                staged_snapshot
                    .take()
                    .map(|meta| (Arc::clone(&self.snapshot_manager), meta))
            } else {
                None
            };
            handed_snapshot_to_gate = gate_snapshot.is_some();
            let trusted_cf0_dml = can_combine
                && all_staged_keys_are_data
                && !wrote_deltas
                && history_sidecars.is_empty()
                && ddl_wal_ops.is_empty()
                && captured_wal_ops.is_empty()
                && on_commit.is_empty()
                && vector_plan.is_none()
                && !self.is_on_branch()
                && !self.has_unattributed_writes.load(Ordering::Acquire)
                && pending_tcdc_publish.is_none();

            if allow_async_follower
                && trusted_cf0_dml
                && _columnar_stats_guard.is_none()
                && dictionary_guard.is_none()
                && !shard_blocks_combiner
            {
                let expected_shard_gen = noted_shard.as_ref().map(|n| n.first_generation);
                drop(_shard_map_guard);
                let moved_wal = staged_wal.take();
                let deferred_inserts = (can_defer_batch_to_combiner && insert_count > 0).then(|| {
                    let mut lg = self.insert_log.write();
                    let mut rows = Vec::with_capacity(lg.len());
                    rows.append(&mut *lg);
                    super::write_gate::DeferredPlainInserts {
                        commit_ts,
                        versioning_enabled: self.versioning_enabled,
                        elide,
                        rows,
                    }
                });
                let deferred_wal = if defer_dml_wal {
                    if cohort_escrow_is_some && insert_count == 0 && !write_set_has_entries && !has_counter_stages {
                        if wal_target.is_some() {
                            self.had_commit_wal.store(true, Ordering::Relaxed);
                        }
                        None
                    } else if can_defer_batch_to_combiner {
                        wal_target.take().map(|wal| {
                            self.had_commit_wal.store(true, Ordering::Relaxed);
                            super::write_gate::DeferredDmlWal {
                                wal,
                                inserts: Vec::new(),
                                write_ops: Vec::new(),
                                emit_counters: has_counter_stages,
                                skip_only: false,
                            }
                        })
                    } else {
                        wal_target.take().map(|wal| {
                            self.had_commit_wal.store(true, Ordering::Relaxed);
                            let raw_inserts = {
                                let mut lg = self.insert_log.write();
                                let mut out = Vec::with_capacity(lg.len());
                                out.append(&mut *lg);
                                out
                            };
                            let (inserts, write_ops) = if write_set_has_entries {
                                let filtered = raw_inserts
                                    .into_iter()
                                    .filter(|(k, _)| !self.write_set.contains_key(k))
                                    .collect();
                                let ops = self
                                    .write_set
                                    .iter()
                                    .map(|entry| (entry.key().clone(), entry.value().clone()))
                                    .collect();
                                (filtered, ops)
                            } else {
                                (raw_inserts, Vec::new())
                            };
                            super::write_gate::DeferredDmlWal {
                                wal,
                                inserts,
                                write_ops,
                                emit_counters: has_counter_stages,
                                skip_only: false,
                            }
                        })
                    }
                } else if skip_dml_wal_lsn && moved_wal.is_none() {
                    wal_target.take().map(|wal| {
                        self.had_commit_wal.store(true, Ordering::Relaxed);
                        super::write_gate::DeferredDmlWal {
                            wal,
                            inserts: Vec::new(),
                            write_ops: Vec::new(),
                            emit_counters: false,
                            skip_only: true,
                        }
                    })
                } else {
                    None
                };
                let deferred_watermarks = (can_defer_batch_to_combiner && defer_watermarks_to_combiner)
                    .then(|| self.write_watermarks.as_ref().map(|wm| (Arc::clone(wm), commit_ts)))
                    .flatten();
                let res = {
                    let _declared_write = self
                        .serializable_registry
                        .as_ref()
                        .map(|_| super::serializable::audit::DeclaredWriteGuard::enter());
                    self.gate.try_enqueue_or_apply_combiner(
                        &self.db,
                        batch_opt,
                        counter_stages,
                        wal_last_lsn,
                        moved_wal,
                        deferred_wal,
                        deferred_inserts,
                        cohort_escrow_ticket.take(),
                        gate_snapshot,
                        defer_snapshot_write,
                        deferred_watermarks,
                        trusted_cf0_dml,
                        expected_shard_gen,
                        self.sync_commit,
                        attempt,
                    )
                };
                let ctx = post_ctx!(None, staged_snapshot.take(), handed_snapshot_to_gate);
                return Ok(match res {
                    Ok(Some(pending)) => CommitPrepareOutcome::PendingAsync { pending, ctx },
                    Ok(None) => CommitPrepareOutcome::Ready { result: Ok(()), ctx },
                    Err(e) => CommitPrepareOutcome::Ready { result: Err(e), ctx },
                });
            }

            if defer_watermarks_to_combiner {
                self.raise_write_watermarks_for_written_tables(commit_ts);
            }
            if can_defer_batch_to_combiner {
                let batch = batch_opt.get_or_insert_with(rocksdb::WriteBatch::default);
                if insert_count > 0 {
                    let insert_log = self.insert_log.read();
                    for (key, val) in insert_log.iter() {
                        Self::put_plain_inline_insert_to_batch(
                            batch,
                            Some(&self.snapshot_manager),
                            key,
                            val,
                            self.versioning_enabled,
                            elide,
                            commit_ts_slice,
                            reverse_ts_slice,
                            &commit_ts_bytes,
                            &mut version_key_buf,
                            &mut version_index_key_buf,
                        );
                    }
                }
                if defer_snapshot_write {
                    if let Some((ref mgr, ref meta)) = gate_snapshot {
                        if let Err(e) = mgr.write_staged_snapshot_to_batch(batch, meta) {
                            drop(gate_snapshot);
                            drop(cohort_escrow_ticket);
                            return Err(self.abort_partial_commit(commit_ts, e));
                        }
                    }
                }
            }

            let mut wal_last_lsn = wal_last_lsn;
            if defer_dml_wal && staged_wal.is_none() {
                if let Some(ref wal) = wal_target {
                    match self.stage_commit_wal_into_batch_opt(
                        wal,
                        derive_dml_wal,
                        write_set_has_entries,
                        &ddl_wal_ops,
                        &captured_wal_ops,
                        &on_commit,
                        &mut batch_opt,
                    ) {
                        Ok(Some(staged)) => {
                            wal_last_lsn = staged.highest_lsn();
                            staged_wal = Some((Arc::clone(wal), staged));
                            self.had_commit_wal.store(true, Ordering::Relaxed);
                        }
                        Ok(None) => {}
                        Err(e) => {
                            drop(gate_snapshot);
                            drop(cohort_escrow_ticket);
                            return Err(self.abort_staged_wal_commit(commit_ts, e));
                        }
                    }
                }
            }

            drop(_shard_map_guard);
            let _declared_write = self
                .serializable_registry
                .as_ref()
                .map(|_| super::serializable::audit::DeclaredWriteGuard::enter());
            let batch = batch_opt.unwrap_or_default();
            let result = self.gate.write_with_counter_stages_and_escrow(
                &self.db,
                batch,
                counter_stages,
                wal_last_lsn,
                staged_wal.take(),
                cohort_escrow_ticket.take(),
                gate_snapshot,
                trusted_cf0_dml,
                attempt,
            );
            drop(_declared_write);
            drop(_columnar_stats_guard);
            if writes_dictionaries {
                self.snapshot_manager.forget_committed_dictionaries();
            }
            drop(dictionary_guard);
            return Ok(CommitPrepareOutcome::Ready {
                result,
                ctx: post_ctx!(staged_wal, staged_snapshot, handed_snapshot_to_gate),
            });
        }

        if wrote && defer_watermarks_to_combiner {
            self.raise_write_watermarks_for_written_tables(commit_ts);
        }
        let _declared_write = self
            .serializable_registry
            .as_ref()
            .map(|_| super::serializable::audit::DeclaredWriteGuard::enter());
        let result = if !wrote {
            if self.rocksdb_wal_enabled && needs_sync_write && self.gate.is_open() {
                self.db.flush_wal(true).map_err(Error::from)
            } else {
                Ok(())
            }
        } else {
            let counter_locks: Vec<_> = if has_counter_stages {
                let mut counter_tables: Vec<_> = self.row_counter_stages.read().keys().cloned().collect();
                counter_tables.sort();
                counter_tables
                    .iter()
                    .map(|table| self.gate.counter_lock(table))
                    .collect()
            } else {
                Vec::new()
            };
            let _counter_guards: Vec<_> = counter_locks.iter().map(|lock| lock.lock()).collect();
            if has_counter_stages {
                for (table, staged) in self.row_counter_stages.write().iter_mut() {
                    let current = match self.gate.raise_counter_high_water(table, *staged) {
                        Some(current) => current,
                        None => match self.read_raw_decoded(&format!("counter:{table}").into_bytes()) {
                            Ok(Some(bytes)) => match bincode::deserialize::<u64>(&bytes) {
                                Ok(durable) => durable.max(*staged),
                                Err(error) => {
                                    if let Some((wal, staged)) = staged_wal.take() {
                                        wal.read().abandon_staged(staged);
                                    }
                                    return Err(self.abort_partial_commit(
                                        commit_ts,
                                        Error::storage(format!("invalid durable row counter: {error}")),
                                    ));
                                }
                            },
                            Ok(None) => *staged,
                            Err(error) => {
                                if let Some((wal, staged)) = staged_wal.take() {
                                    wal.read().abandon_staged(staged);
                                }
                                return Err(self.abort_partial_commit(commit_ts, error));
                            }
                        },
                    };
                    *staged = current;
                }
                let batch = batch_opt.get_or_insert_with(rocksdb::WriteBatch::default);
                for (table_name, row_id) in self.row_counter_stages.read().iter() {
                    let key = format!("counter:{}", table_name);
                    let value = match bincode::serialize(row_id) {
                        Ok(value) => value,
                        Err(e) => {
                            if let Some((wal, staged)) = staged_wal.take() {
                                wal.read().abandon_staged(staged);
                            }
                            let e = Error::storage(format!("Failed to serialize counter: {}", e));
                            return Err(self.abort_partial_commit(commit_ts, e));
                        }
                    };
                    let stored = match tde::seal(self.key_manager.as_deref(), &value) {
                        Ok(stored) => stored,
                        Err(e) => {
                            if let Some((wal, staged)) = staged_wal.take() {
                                wal.read().abandon_staged(staged);
                            }
                            return Err(self.abort_partial_commit(commit_ts, e));
                        }
                    };
                    batch.put(key.as_bytes(), stored.as_ref());
                }
            }
            let batch = batch_opt.unwrap_or_default();
            if self.rocksdb_wal_enabled {
                if needs_sync_write {
                    let mut write_opts = WriteOptions::default();
                    write_opts.set_sync(true);
                    write_opts.set_memtable_insert_hint_per_batch(true);
                    match attempt {
                        Some(attempt) => self.gate.write_observed(&self.db, batch, Some(&write_opts), attempt),
                        None => self.gate.write(&self.db, batch, Some(&write_opts)),
                    }
                } else {
                    match attempt {
                        Some(attempt) => self.gate.write_observed(&self.db, batch, None, attempt),
                        None => self.gate.write(&self.db, batch, None),
                    }
                }
            } else {
                let mut write_opts = WriteOptions::default();
                write_opts.set_sync(false);
                write_opts.disable_wal(true);
                write_opts.set_memtable_insert_hint_per_batch(true);
                match attempt {
                    Some(attempt) => self.gate.write_observed(&self.db, batch, Some(&write_opts), attempt),
                    None => self.gate.write(&self.db, batch, Some(&write_opts)),
                }
            }
        };
        let mut result = result;
        if result.is_ok() && has_pending_sst_commit {
            // After the batch: it may delete the rows a TRUNCATE before the COPY removed.
            result = self.gate.checkpoint_redo_before_ingest(&self.db);
        }
        if result.is_ok() && has_pending_sst_commit {
            for mut sc in sst_copies {
                if let Err(err) = super::sst_bulk_copy::ingest_sst_file(&self.db, &mut sc.sst_file) {
                    result = Err(err);
                    break;
                }
                if self.versioning_enabled {
                    self.snapshot_manager.record_copy_marker(
                        &sc.table_name,
                        sc.first_row_id,
                        sc.last_row_id,
                        commit_ts,
                    );
                }
                if let Some(eng) = engine_ref {
                    eng.row_locks().note_rows_changed(&sc.table_name);
                    eng.implicit_smfi().invalidate_table(&sc.table_name);
                    eng.smfi_slab_cache.invalidate_table(&sc.table_name);
                    eng.predicate_pushdown().invalidate_or_mark_dirty(&sc.table_name);
                    eng.gin_indexes().mark_table_dirty(&sc.table_name);
                }
                if let Some(ser_reg) = &self.serializable_registry {
                    if ser_reg.should_publish() {
                        let stamp = ser_reg.make_stamp(commit_ts);
                        let rids: Vec<u64> = (sc.first_row_id..=sc.last_row_id).collect();
                        ser_reg.write_log().publish_rows(
                            &stamp,
                            super::table_locks::MAIN_LEVEL,
                            &sc.table_name,
                            &rids,
                            ser_reg.stats(),
                        );
                    }
                }
            }
        }
        drop(_declared_write);
        drop(_shard_map_guard);
        // Publish (or abandon) the staged logical WAL entries now that the data write
        // has definitively succeeded or failed; the zone-stats lock is released first
        // because the sync-mode ACK wait below must not hold it.
        drop(_columnar_stats_guard);
        // After dropping stats (the inverse order deadlocks a direct dictionary
        // writer waiting for stats), and before end_commit/publication/ACKs.
        // Forget after an error too, because the group may have reached RocksDB.
        if writes_dictionaries {
            self.snapshot_manager.forget_committed_dictionaries();
        }
        drop(dictionary_guard);
        Ok(CommitPrepareOutcome::Ready {
            result,
            ctx: post_ctx!(staged_wal, staged_snapshot, handed_snapshot_to_gate),
        })
    }

    fn raise_write_watermarks_for_written_tables(&self, commit_ts: u64) {
        if let Some(watermarks) = &self.write_watermarks {
            for table in self.written_tables.read_guard().iter() {
                let table_str = table.as_str();
                if let Some(occupied) = watermarks.get(table_str) {
                    if occupied.value().load(Ordering::Relaxed) < commit_ts {
                        occupied.value().fetch_max(commit_ts, Ordering::AcqRel);
                    }
                } else {
                    watermarks
                        .entry(table.clone())
                        .or_insert_with(|| AtomicU64::new(0))
                        .fetch_max(commit_ts, Ordering::AcqRel);
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_commit_wal_into_batch_opt(
        &self,
        wal: &Arc<RwLock<WriteAheadLog>>,
        derive_dml_wal: bool,
        write_set_has_entries: bool,
        ddl_wal_ops: &[WalOperation],
        captured_wal_ops: &[WalOperation],
        on_commit: &[WalOperation],
        batch_opt: &mut Option<rocksdb::WriteBatch>,
    ) -> Result<Option<super::wal::StagedWal>> {
        let insert_log_guard = derive_dml_wal.then(|| self.insert_log.read());
        let counters_guard = derive_dml_wal.then(|| self.row_counter_stages.read());
        let dml_count = match (&insert_log_guard, &counters_guard) {
            (Some(insert_log), Some(counters)) => {
                Self::count_logical_wal_ops(insert_log, self.write_set.as_dashmap(), write_set_has_entries, counters)
            }
            _ => 0,
        };
        let op_count = ddl_wal_ops.len() + dml_count + captured_wal_ops.len() + on_commit.len();
        if op_count == 0 {
            return Ok(None);
        }
        let batch = batch_opt.get_or_insert_with(rocksdb::WriteBatch::default);
        let wal_guard = wal.read();
        wal_guard.stage_streaming(
            op_count,
            |push| {
                for op in ddl_wal_ops {
                    push(WalOperationRef::Owned(op))?;
                }
                if let (Some(insert_log), Some(counters)) = (&insert_log_guard, &counters_guard) {
                    Self::stream_logical_wal_ops(
                        insert_log,
                        self.write_set.as_dashmap(),
                        write_set_has_entries,
                        counters,
                        push,
                    )?;
                }
                for op in captured_wal_ops {
                    push(WalOperationRef::Owned(op))?;
                }
                for op in on_commit {
                    push(WalOperationRef::Owned(op))?;
                }
                Ok(())
            },
            batch,
        )
    }

    fn abort_staged_wal_commit(&self, commit_ts: u64, error: Error) -> Error {
        self.retire_announcement(commit_ts);
        self.acquired_locks.write().clear();
        self.release_all_escrow_state();
        self.state.store(TransactionState::Aborted.to_u8(), Ordering::Release);
        warn!(
            txn_id = self.transaction_id,
            error = %error,
            "Commit aborted: logical WAL staging failed"
        );
        Error::transaction(format!("Commit failed: logical WAL staging failed: {}", error))
    }

    fn finish_replication_wait_and_log(
        &self,
        commit_ts: u64,
        write_count: usize,
        commit_start: Option<std::time::Instant>,
        replication_barrier: Option<u64>,
    ) {
        if replication_barrier.is_some() {
            if let Some(locks) = &self.table_locks {
                locks.release_for_replication_wait();
            }
            if let Some(locks) = self.raw_table_locks.get() {
                locks.release_for_replication_wait();
            }
        }
        if !super::table_locks::defer_replication_wait(replication_barrier)
            && !super::table_locks::defer_commit_replication_wait(replication_barrier)
        {
            WriteAheadLog::wait_replicated_sequence(replication_barrier);
        }

        if let Some(start) = commit_start {
            debug!(
                txn_id = self.transaction_id,
                session_id = ?self.session_id,
                commit_ts = commit_ts,
                write_count = write_count,
                duration_us = start.elapsed().as_micros() as u64,
                "Transaction committed successfully"
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[track_caller]
    fn finish_commit_after_gate(
        &self,
        commit_ts: u64,
        attempt: Option<&super::write_outcome::WriteAttempt>,
        result: Result<()>,
        ctx: CommitPostGateCtx,
        mut vector_plan: Option<&mut super::vector_row::VectorRowPlan>,
        engine_hint: Option<&Arc<super::engine::StorageEngine>>,
        defer_group_fsync: bool,
        publication: Option<super::layout_epochs::PublicationScope>,
        settle: &mut dyn FnMut(&Transaction, super::write_outcome::WriteOutcome, bool),
    ) -> Result<Option<DeferredCommitWaits>> {
        let upgraded_engine;
        let engine_ref: Option<&Arc<super::engine::StorageEngine>> = match engine_hint {
            Some(e) => Some(e),
            None => {
                upgraded_engine = self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade);
                upgraded_engine.as_ref()
            }
        };
        let CommitPostGateCtx {
            commit_start,
            write_count,
            wrote,
            write_set_has_entries,
            has_inserts,
            writes_dictionaries: _,
            has_pre_images,
            has_held_row_locks,
            has_materialized_escrow,
            cohort_escrow_is_some,
            deferred_escrow_tables,
            staged_wal,
            staged_snapshot,
            handed_snapshot_to_gate,
            pending_commit_events,
            pending_tcdc_publish,
            group_fsync,
            in_flight_guards,
        } = ctx;

        if result.is_ok() && wrote {
            #[cfg(feature = "internal-tests")]
            if let Some(hook) = NEXT_AFTER_NATIVE_TRANSACTION_WRITE.with(|next| next.borrow_mut().take()) {
                hook();
            }
            if let Some(plan) = vector_plan.as_deref() {
                plan.after_write_crash_point();
            }
        }

        // The data reached RocksDB. Never reconcile it as an abort merely
        // because a later group fsync/replication wait or publication fails.
        if result.is_ok()
            || attempt.is_some_and(|attempt| attempt.outcome() != super::write_outcome::WriteOutcome::NotWritten)
        {
            self.rollback_actions.lock().clear();
        }

        // Spec P2.1: the physical sequence this commit's standbys must
        // acknowledge, read right after its data write (a conservative upper
        // bound of its write group). `None` unless this is a sync/semi-sync
        // primary, so every other node pays one atomic load.
        let replication_barrier = if wrote && result.is_ok() {
            super::replication_wait::barrier(&self.db)
        } else {
            None
        };
        let wal_sync_seq = if group_fsync && wrote && result.is_ok() {
            self.db.latest_sequence_number()
        } else {
            0
        };

        if result.is_err() {
            if let Some(attempt) = attempt {
                settle(self, attempt.outcome(), false);
            }
        }

        // A write may have landed even when its fsync reports an error.
        // Invalidate historical lookup cache generations before readers pass
        // the commit barrier, just as the current-row cache is invalidated.
        if wrote && self.snapshot_manager.is_snapshot_cache_armed() {
            for table in self.written_tables.read_guard().iter() {
                self.snapshot_manager.invalidate_cached_versions(table);
            }
        }

        let pre_images_map = has_pre_images.then(|| self.pre_images.get()).flatten();
        // Stale-row-cache fence: written rows must leave the row cache
        // BEFORE end_commit lifts the snapshot barrier, or a fresh snapshot
        // could pass the barrier and the UPDATE arm's PK point-lookup would
        // serve the cached pre-commit value — both transactions then pass
        // first-committer-wins validation and an update is lost (observed
        // ~10-50% per contended bench run on a loaded 32-core host). Callers
        // skip their post-commit `invalidate_row_cache_for` sweep when this
        // fence is wired (`has_row_cache`), so this is the only invalidation
        // pass on the hot path; the table name is borrowed straight out of
        // the key to avoid `written_data_keys`'s per-row String allocation.
        if write_set_has_entries {
            for entry in self.write_set.iter() {
                if let Some(rest) = entry.key().strip_prefix(b"data:".as_slice()) {
                    if let Ok(text) = std::str::from_utf8(rest) {
                        if let Some(pos) = text.rfind(':') {
                            if let Ok(row_id) = text[pos + 1..].parse::<u64>() {
                                let table_slice = &text[..pos];
                                if result.is_ok() {
                                    if let Some(cache) = &self.row_cache {
                                        cache.invalidate(table_slice, row_id);
                                    }
                                    if wrote && self.versioning_enabled {
                                        if entry.value().is_some() {
                                            let is_overwrite = has_held_row_locks
                                                || (has_pre_images
                                                    && pre_images_map.is_some_and(|m| m.contains_key(entry.key())));
                                            if !self.snapshot_manager.elide_latest_version() || is_overwrite {
                                                self.snapshot_manager
                                                    .note_hot_materialized_version(table_slice, row_id);
                                            } else if !self
                                                .snapshot_manager
                                                .table_uses_side_storage_fast(table_slice)
                                                .unwrap_or(true)
                                            {
                                                self.snapshot_manager
                                                    .note_hot_elided_version(table_slice, row_id, commit_ts);
                                            } else {
                                                self.snapshot_manager
                                                    .note_hot_materialized_version(table_slice, row_id);
                                            }
                                        } else {
                                            self.snapshot_manager
                                                .clear_hot_materialized_version(table_slice, row_id);
                                        }
                                    }
                                } else {
                                    self.snapshot_manager
                                        .clear_hot_materialized_version(table_slice, row_id);
                                }
                            }
                        }
                    }
                }
            }
        }
        if result.is_ok() && wrote && has_inserts && self.versioning_enabled {
            let elide = self.snapshot_manager.elide_latest_version();
            let mut cached_side: Option<(&str, bool)> = None;
            let insert_log = self.insert_log.read();
            for (key, _) in insert_log.iter() {
                if write_set_has_entries && self.write_set.contains_key(key) {
                    continue;
                }
                if let Some(rest) = key.strip_prefix(b"data:".as_slice()) {
                    if let Ok(text) = std::str::from_utf8(rest) {
                        if let Some((table_slice, rid_str)) = text.rsplit_once(':') {
                            if let Ok(row_id) = rid_str.parse::<u64>() {
                                if elide {
                                    let uses_side_storage = match cached_side {
                                        Some((t, side)) if t == table_slice => side,
                                        _ => {
                                            let side = self
                                                .snapshot_manager
                                                .table_uses_side_storage_fast(table_slice)
                                                .unwrap_or(true);
                                            cached_side = Some((table_slice, side));
                                            side
                                        }
                                    };
                                    if !uses_side_storage {
                                        self.snapshot_manager
                                            .note_hot_elided_version(table_slice, row_id, commit_ts);
                                    } else {
                                        self.snapshot_manager
                                            .note_hot_materialized_version(table_slice, row_id);
                                    }
                                } else {
                                    self.snapshot_manager
                                        .note_hot_materialized_version(table_slice, row_id);
                                }
                            }
                        }
                    }
                }
            }
        }

        // Success publication and attempted-write cache fences share one queue.
        // A failed write may have applied; its fences still precede end_commit.
        // Native success remains the truth for every ownership callback, even
        // if a graph publisher fails. Settle the DDL journal first so vector
        // index metadata and table ownership reflect committed DDL before
        // `vector_plan.publish()` or `after_commit` hooks inspect them. Both
        // run under `publication` (dropped below).
        if let Some(journal) = self.ddl_journal.get() {
            if let Some(engine) = engine_ref {
                journal.settle_commit(engine, result.is_ok());
            }
        }
        let after_commit = std::mem::take(&mut *self.after_commit.lock());
        for hook in after_commit {
            match hook {
                AfterWriteHook::Committed(hook) if result.is_ok() => hook(),
                AfterWriteHook::Attempted(hook) => hook(),
                AfterWriteHook::Committed(_) => {}
            }
        }
        let mut publication_error = if result.is_ok() {
            if let Some(plan) = vector_plan.as_deref_mut() {
                plan.refresh_fault_baseline();
                plan.publish().err()
            } else {
                None
            }
        } else {
            None
        };
        // Before the waits below (a group fsync, a standby): no reader waits for them.
        drop(publication);
        if result.is_ok() && !pending_commit_events.is_empty() {
            if let Some(engine) = engine_ref {
                engine.commit_bus().publish(&pending_commit_events);
            }
        }
        if result.is_ok() {
            if let Some((tm, grouped_tcdc)) = pending_tcdc_publish {
                for (tid, tcdc_events) in grouped_tcdc {
                    tm.commit_cdc_events(tid, tcdc_events);
                }
            }
            if let Some(engine) = engine_ref {
                let tables_guard = self.written_tables.read_guard();
                engine.apply_txn_commit_filter_updates(
                    &self.insert_log.read(),
                    self.write_set.as_dashmap(),
                    tables_guard.iter().map(String::as_str),
                );
            }
        } else if let Some(engine) = engine_ref {
            for table in self.written_tables.read_guard().iter() {
                engine.predicate_pushdown().invalidate_or_mark_dirty(table);
                engine.gin_indexes().mark_table_dirty(table);
            }
        }

        if let Some(plan) = vector_plan.as_deref_mut() {
            plan.settle(
                attempt.map_or(super::write_outcome::WriteOutcome::NotWritten, |attempt| {
                    attempt.outcome()
                }),
                result.is_ok() && publication_error.is_none(),
            );
            if result.is_ok() && publication_error.is_none() {
                publication_error = plan.check_publication_available().err();
            }
        }
        // These are ONLY post-native publication failures. Native errors
        // keep their original classification and priority above/below.
        publication_error = publication_error.map(Error::applied_publication_failure);
        if publication_error.is_some() {
            if let Some(attempt) = attempt {
                // NativeOK is Applied. The caller clears its eager journal;
                // it must not undo rows or keys that actually committed.
                settle(self, attempt.outcome(), false);
            }
        }

        // sprinter 6bc4a4040eb7 (B2): the branch rows of this commit are
        // visible now — publish them (bump each written table's branch write
        // generation and apply the rows to the cached committed overlays)
        // while this transaction still holds its key claims, which `Drop`
        // releases only afterwards.
        //
        // A failed commit only invalidates (B2 fix pass): an error here can
        // come after the batch was applied (a failed fsync), and a cached
        // overlay must never be trusted past a write it did not see.
        let (staged, branch_tables) = if self.branch_staged_touched.load(Ordering::Acquire)
            && self.branch_staged_touched.swap(false, Ordering::AcqRel)
        {
            let staged = std::mem::take(&mut *self.branch_staged.lock());
            // Spec R5.4 (review F5): the branch tables this commit wrote, whose change
            // epochs move with main's below.
            let tables = if self.row_locks.is_some() {
                staged.touched_tables()
            } else {
                Vec::new()
            };
            (Some(staged), tables)
        } else {
            (None, Vec::new())
        };
        if let Some(staged) = staged {
            if result.is_ok() {
                let levels: std::collections::BTreeSet<u64> =
                    staged.touched_tables().into_iter().map(|(lvl, _)| lvl).collect();
                staged.publish();
                if let Some(engine) = engine_ref {
                    if let Some(mgr) = engine.branch_manager() {
                        for lvl in levels {
                            mgr.record_branch_commit(lvl);
                        }
                    }
                }
            } else {
                staged.invalidate();
            }
        }

        // Spec R5.4 (P12): the rows this commit changed are visible: move their
        // tables' change epochs, THEN let the rows go, so a writer that read one of
        // them before this commit and waited for its lock reads it again
        // (`storage::row_locks`, "The protocol"). Moved after a failure too: the
        // write may have reached RocksDB. A failed commit keeps its rows locked for
        // its caller's index undo (`RowLockHold`, else `Drop`).
        if let Some(set) = &self.row_locks {
            let skip_deferred_only_epochs = result.is_ok()
                && cohort_escrow_is_some
                && !write_set_has_entries
                && !has_inserts
                && !has_materialized_escrow
                && branch_tables.is_empty()
                && !self.has_unattributed_writes.load(Ordering::Acquire)
                && self.non_escrow_tables.lock().is_empty();
            if !skip_deferred_only_epochs {
                let written_tables_guard = self.written_tables.read_guard();
                if !written_tables_guard.is_empty() {
                    let small_smfi_engine =
                        if !self.is_on_branch() && self.key_manager.is_none() && result.is_ok() && write_count <= 64 {
                            engine_ref
                        } else {
                            None
                        };
                    let has_escrow_commits = has_materialized_escrow || cohort_escrow_is_some;
                    let non_escrow_guard = has_escrow_commits.then(|| self.non_escrow_tables.lock());
                    let escrow_guard =
                        (has_materialized_escrow && small_smfi_engine.is_some()).then(|| self.escrow_commits.lock());
                    for table in written_tables_guard.iter() {
                        let is_non_escrow = non_escrow_guard
                            .as_ref()
                            .is_some_and(|ne| ne.iter().any(|t| t == table));
                        if result.is_ok() && deferred_escrow_tables.iter().any(|dt| dt == table) && !is_non_escrow {
                            continue;
                        }
                        let escrow_only = has_escrow_commits && !is_non_escrow;
                        let maintained = if escrow_only && has_materialized_escrow {
                            if let (Some(engine), Some(esc_guard)) = (small_smfi_engine, escrow_guard.as_ref()) {
                                if engine.implicit_smfi().has_table(table) {
                                    let mut any_mc = false;
                                    let mut all_ok = true;
                                    for mc in esc_guard.iter().filter(|mc| mc.table_name == *table) {
                                        any_mc = true;
                                        let ok = match mc.old_val {
                                            Some(old_v) => engine.implicit_smfi().on_fast_scalar_int_mutation(
                                                engine, table, mc.row_id, mc.col_idx, mc.is_int4, old_v, mc.new_val,
                                            ),
                                            None => engine.implicit_smfi().on_fast_scalar_int_upsert_no_old(
                                                engine, table, mc.row_id, mc.col_idx, mc.is_int4, mc.new_val,
                                            ),
                                        };
                                        if !ok {
                                            engine.implicit_smfi().invalidate_table(table);
                                            all_ok = false;
                                            break;
                                        }
                                    }
                                    any_mc && all_ok
                                } else {
                                    false
                                }
                            } else {
                                false
                            }
                        } else {
                            let mut m = match small_smfi_engine {
                                Some(engine) if engine.implicit_smfi().has_table(table) => {
                                    let log = self.insert_log.read();
                                    engine.apply_small_txn_to_smfi(
                                        table,
                                        &log,
                                        self.write_set.as_dashmap(),
                                        self.pre_images.get(),
                                    )
                                }
                                _ => false,
                            };
                            if m && has_materialized_escrow {
                                if let (Some(engine), Some(esc_guard)) = (small_smfi_engine, escrow_guard.as_ref()) {
                                    if engine.implicit_smfi().has_table(table) {
                                        for mc in esc_guard.iter().filter(|mc| mc.table_name == *table) {
                                            let ok = match mc.old_val {
                                                Some(old_v) => engine.implicit_smfi().on_fast_scalar_int_mutation(
                                                    engine, table, mc.row_id, mc.col_idx, mc.is_int4, old_v, mc.new_val,
                                                ),
                                                None => engine.implicit_smfi().on_fast_scalar_int_upsert_no_old(
                                                    engine, table, mc.row_id, mc.col_idx, mc.is_int4, mc.new_val,
                                                ),
                                            };
                                            if !ok {
                                                engine.implicit_smfi().invalidate_table(table);
                                                m = false;
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                            m
                        };
                        if escrow_only {
                            if maintained {
                                set.locks.note_rows_changed_escrow_smfi_tracked(table);
                            } else {
                                set.locks.note_rows_changed_escrow_only(table);
                            }
                        } else if maintained {
                            set.locks.note_rows_changed_smfi_tracked(table);
                        } else {
                            set.locks.note_rows_changed(table);
                        }
                    }
                }
            }
            for (level, table) in &branch_tables {
                set.locks.note_rows_changed_on_level(*level, table);
            }
        }
        drop(in_flight_guards);

        if let Some((wal, staged)) = staged_wal {
            let wal = wal.read();
            if result.is_ok() {
                wal.publish_staged(staged);
            } else {
                wal.abandon_staged(staged);
            }
        }

        // Layer-1 serializable write-log publication BEFORE lifting the commit barrier:
        // guarantees Rule P (every announced commit <= w is in write_log once wait_applied_at_or_below(w) returns).
        if let Some(ser_reg) = &self.serializable_registry {
            let may_have_applied = result.is_ok()
                || attempt.is_some_and(|a| a.outcome() != super::write_outcome::WriteOutcome::NotWritten);
            if may_have_applied && ser_reg.should_publish() {
                let stamp = ser_reg.make_stamp(commit_ts);
                self.publish_committed_rows_to_write_log(ser_reg, &stamp);
            }
            if self.has_serializable_txn.load(Ordering::Acquire)
                && self
                    .serializable_txn
                    .lock()
                    .as_ref()
                    .is_some_and(|s| s.is_serializable() && !s.is_read_only())
            {
                if let Some(start) = commit_start {
                    ser_reg
                        .stats()
                        .validation_window_micros
                        .record(start.elapsed().as_micros() as u64);
                }
            }
        }

        // Register the snapshot so it's visible to future queries before lifting the commit barrier.
        // Not when it wrote nothing and a newer snapshot exists: it would take the newest SCN for an
        // older state (sprinter 6bc4a4040eb7). Nor on a standby, whose timestamps before this one can
        // still arrive: `AS OF` knows the snapshots of the primary there.
        if result.is_ok() {
            match staged_snapshot {
                Some(metadata) => self.snapshot_manager.publish_staged_snapshot(metadata),
                None if !handed_snapshot_to_gate
                    && !self.snapshot_manager.follows_a_primary()
                    && !self.snapshot_manager.has_snapshot_after(commit_ts) =>
                {
                    let _ = self.snapshot_manager.register_snapshot(commit_ts);
                }
                None => {}
            }
        }

        // The write is applied (or definitively failed): new snapshots may
        // proceed past this commit timestamp.
        self.retire_announcement(commit_ts);
        if let Some(landing) = self.rows_landing.get() {
            landing.end();
        }

        // Release all acquired locks
        #[cfg(feature = "internal-tests")]
        {
            let hook = NEXT_AFTER_COMMIT_BARRIER.with(|next| next.borrow_mut().take());
            if let Some(hook) = hook {
                hook();
            }
        }
        // Release LockManager guards BEFORE waking RowLocks waiters, after
        // WAL publication, serializable write-log publication, and commit barrier retire.
        if !self.acquired_locks.read().is_empty() {
            self.acquired_locks.write().clear();
        }
        if result.is_ok() && (has_held_row_locks || has_materialized_escrow) {
            self.release_row_locks();
        }

        result.map_err(|e| {
            warn!(
                txn_id = self.transaction_id,
                error = %e,
                "Transaction commit failed, aborting"
            );
            self.release_all_escrow_state();
            self.state.store(TransactionState::Aborted.to_u8(), Ordering::Release);
            Error::transaction(format!("Commit failed: {}", e))
        })?;

        // R1.3 phase 2: group durability barrier. The commit is already
        // applied and visible (memtable + unsynced WAL); block until a
        // cohort fsync covering it completes. On failure the commit is NOT
        // power-loss durable: report the error (RocksDB records the WAL-sync
        // failure as a background error and rejects subsequent writes, so a
        // lost generation cannot be silently followed by a "durable" one).
        #[cfg(feature = "internal-tests")]
        if FAIL_NEXT_APPLIED_COMMIT.with(|fail| fail.replace(false)) {
            return Err(publication_error
                .take()
                .unwrap_or_else(|| Error::transaction("injected durability failure after the commit applied")));
        }
        if defer_group_fsync && group_fsync && self.group_committer.is_some() {
            return Ok(Some((publication_error, replication_barrier, wal_sync_seq)));
        }
        if group_fsync {
            if let Some(committer) = &self.group_committer {
                committer
                    .wait_durable_at_seq(wal_sync_seq, || self.db.flush_wal(true).map_err(|e| e.to_string()))
                    .map_err(|e| {
                        warn!(
                            txn_id = self.transaction_id,
                            error = %e,
                            "Group WAL fsync failed; commit applied but not durable"
                        );
                        publication_error.take().unwrap_or_else(|| {
                            Error::transaction(format!("Commit failed: WAL group fsync failed: {}", e))
                        })
                    })?;
            }
        }

        if let Some(error) = publication_error {
            return Err(error);
        }

        // Spec P2.1: sync/semi-sync replication — the commit is durable here;
        // wait for its standbys to acknowledge its physical sequence. Locks
        // and the snapshot barrier are released, so the wait holds up nobody
        // else. It never fails the commit: every caller treats an error as
        // "nothing committed" and would undo index state of a committed
        // transaction; an unconfirmed commit under `sync_timeout_action =
        // "fail"` is reported to the client request instead
        // (`storage::replication_wait`).
        //
        // Spec R5.1: nor does anybody wait for a standby behind a table lock. This
        // commit is applied and durable, so its transaction lets go now; an autocommit
        // TRUNCATE, whose statement scope holds the table, waits when the scope let go.
        self.finish_replication_wait_and_log(commit_ts, write_count, commit_start, replication_barrier);

        if let Some(eng) = engine_ref {
            let budget = eng.memory_budget();
            if budget.total_budget_bytes() <= 64 * 1024 * 1024 {
                let needs_flush = budget.write_buffer_manager().get_usage() > budget.rocksdb_write_buffer_bytes();
                if needs_flush {
                    let mut flush_opts = rocksdb::FlushOptions::default();
                    flush_opts.set_wait(true);
                    let _ = self.db.flush_opt(&flush_opts);
                }
                if needs_flush || write_count >= 1024 {
                    super::memory_budget::run_edge_reclaim_hook();
                }
            }
        }

        Ok(None)
    }

    pub(crate) fn try_recycle_after_clean_rc_commit(&mut self) -> bool {
        if self.isolation_level != IsolationLevel::ReadCommitted
            || self.conflict_validation
            || self.validating_registration.is_some()
            || self
                .ddl_journal
                .get()
                .is_some_and(|j| !j.is_empty() || Arc::strong_count(j) != 1)
            || self.vector_rows.get().is_some()
            || self.raw_table_locks.get().is_some()
            || self.sql_aborted.load(Ordering::Relaxed)
            || self.bound_to_thread.load(Ordering::Relaxed)
            || self.branch_binding.get_mut().is_some()
            || self.serializable_txn.get_mut().is_some()
            || Arc::strong_count(&self.held_rows) != 1
            || self.write_census.as_ref().is_some_and(|g| g.removals_only)
        {
            return false;
        }
        let _ = self.ddl_journal.take();
        if let Some((_, ref slot)) = self.gc_pin_slot {
            slot.store(u64::MAX, Ordering::Release);
        }
        self.statement_scoped = false;
        *self.store_view.get_mut() = None;
        self.reads_its_snapshot.store(false, Ordering::Relaxed);
        if self.write_set_nonempty.swap(false, Ordering::AcqRel) {
            self.write_set.clear();
        }
        if let Some(m) = self.pre_images.get() {
            if !m.is_empty() {
                m.clear();
            }
        }
        self.insert_log.get_mut().clear();
        self.done_once.get_mut().clear();
        let _ = self.rows_landing.take();
        if self.has_pending_sst.swap(false, Ordering::AcqRel) {
            self.pending_sst_copies.get_mut().clear();
        }
        self.row_counter_stages.get_mut().clear();
        self.written_tables.clear();
        if !self.rollback_actions.get_mut().is_empty() {
            self.reconcile_rollback_actions_from(0);
        }
        for action in std::mem::take(self.end_actions.get_mut()) {
            action();
        }
        if let Some(gate) = &self.write_census {
            gate.release();
        }
        if !self.staged_deltas.get_mut().is_empty() || !self.escrow_commits.get_mut().is_empty() {
            self.release_all_escrow_state();
        }
        if !self.escrow_commits.get_mut().is_empty()
            || Arc::get_mut(&mut self.held_rows).is_none_or(|m| !m.get_mut().is_empty())
        {
            self.release_row_locks();
        }
        if let Some(tl) = &mut self.table_locks {
            tl.reset_for_reuse();
        }
        self.acquired_locks.get_mut().clear();
        self.commit_wal_ops.get_mut().clear();
        self.after_commit.get_mut().clear();
        self.deferred_parent_fk_checks.get_mut().clear();
        self.fk_check_timing.store(0, Ordering::Relaxed);
        self.named_fk_check_timing.get_mut().clear();
        self.own_history_cuts.get_mut().clear();
        self.savepoints.get_mut().clear();
        *self.implicit_savepoint.get_mut() = None;
        self.has_implicit_savepoint.store(false, Ordering::Relaxed);
        if *self.branch_staged_touched.get_mut() {
            *self.branch_staged.get_mut() = super::BranchStagedWrites::default();
            *self.branch_staged_touched.get_mut() = false;
        }
        self.branch_claims.get_mut().clear();
        self.staged_bytes.store(0, Ordering::Relaxed);
        self.holds_index_keys.store(false, Ordering::Relaxed);
        self.stmt_view_active.store(false, Ordering::Relaxed);
        self.stmt_insert_log_mark.store(0, Ordering::Relaxed);
        self.stmt_shadow.get_mut().clear();
        self.ddl_row_masks.get_mut().clear();
        *self.noted_shard_writes.get_mut() = None;
        *self.last_staged_tuple.get_mut() = None;
        self.staged_deltas.get_mut().clear();
        self.has_staged_deltas.store(false, Ordering::Relaxed);
        self.stmt_deltas_mark.store(0, Ordering::Relaxed);
        self.escrow_commits.get_mut().clear();
        self.non_escrow_tables.get_mut().clear();
        self.has_unattributed_writes.store(false, Ordering::Relaxed);
        self.statement_wal = None;
        self.derive_wal_at_commit.store(false, Ordering::Relaxed);
        self.derive_wal_sync.store(false, Ordering::Relaxed);
        self.had_commit_wal.store(false, Ordering::Relaxed);
        true
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn reinit_recycled_rc(
        &mut self,
        snapshot_id: SnapshotId,
        snapshot_generation: u64,
        versioning_enabled: bool,
        rocksdb_wal_enabled: bool,
        sync_commit: bool,
        read_only: bool,
        logical_wal_per_statement: bool,
    ) {
        self.transaction_id = TXN_COUNTER.fetch_add(1, Ordering::SeqCst);
        self.snapshot = Snapshot::new(snapshot_id);
        self.snapshot_ts.store(snapshot_id, Ordering::Relaxed);
        self.snapshot_generation.store(snapshot_generation, Ordering::Relaxed);
        self.rc_snapshot_stale.store(true, Ordering::Relaxed);
        self.announced.store(ANNOUNCED_NONE, Ordering::Relaxed);
        self.announced_seq.store(u64::MAX, Ordering::Relaxed);
        self.state.store(TransactionState::Active.to_u8(), Ordering::Release);
        self.sql_aborted.store(false, Ordering::Relaxed);
        self.versioning_enabled = versioning_enabled;
        self.rocksdb_wal_enabled = rocksdb_wal_enabled;
        self.sync_commit = sync_commit;
        self.logical_wal_sync = logical_wal_per_statement;
        self.has_serializable_txn.store(false, Ordering::Relaxed);
        self.read_only_mode.store(read_only, Ordering::Relaxed);
        if let Some(registry) = &self.conflict_registry {
            if let Some((_, ref slot)) = self.gc_pin_slot {
                slot.store(snapshot_id, Ordering::SeqCst);
            } else {
                self.gc_pin_slot = Some(registry.pin_snapshot_slot(snapshot_id));
            }
            registry.snapshot_barrier(snapshot_id);
        }
    }

    /// Build this commit's logical-WAL operations (ROADMAP_V5.md §1.8) from
    /// the SAME staging structures — and with the SAME `insert_log`-vs-
    /// `write_set` precedence, `write_set` winning on a key collision — that
    /// the RocksDB data batch above is built from.
    ///
    /// Sharing the source of truth is the whole design: "logged" and
    /// "committed" then cover the same writes *by construction*, so no present
    /// or future write call site can be silently missed the way the
    /// per-statement `log_data_*` gate missed every explicit-transaction write.
    /// Three correctness properties fall out for free, with no code here:
    ///   * `ROLLBACK` clears both structures, and never calls commit anyway.
    ///   * `ROLLBACK TO SAVEPOINT` has already restored `write_set` and
    ///     truncated `insert_log` by the time a later COMMIT reads them, so
    ///     only the surviving operations are emitted.
    ///   * `ON DELETE CASCADE` / `SET NULL` child writes stage into the
    ///     caller's transaction (`txn.delete`/`txn.put`) and only skip the
    ///     *per-statement* log, so they are picked up here like any other row.
    ///
    /// Only literal `data:{table}:{row_id}` keys replicate. Everything else in
    /// the write set is excluded, and each exclusion is deliberate:
    ///   * `bdata:`/`bdel:` — branch-scoped writes. Branches are local,
    ///     ephemeral fork-test-discard sandboxes; a standby exists to take
    ///     over serving main, so shipping a throwaway branch experiment into
    ///     it is never the intent. Follows the DELETE arm's W2.0 branch
    ///     carve-out in `lib.rs`, which also logs nothing for branch writes.
    ///   * `counter:` — staged separately in `row_counter_stages` and emitted
    ///     below as `UpdateCounter`.
    ///   * `col:`/`colz:`/`colp:` — columnar side-data, derived on the standby
    ///     from the rows that DO replicate.
    /// The parse is deliberately the same literal-prefix match
    /// `written_data_keys` uses, so those exclusions fall out of it rather
    /// than being special-cased (`"bdata:…"` fails `strip_prefix(b"data:")` at
    /// the very first byte).
    ///
    /// `row_counter_stages` becomes one `WalOperation::UpdateCounter` per
    /// table, the same variant the durable `next_row_id` allocator already
    /// emits "to ensure sequence values are preserved across failover" — the
    /// standby's `Insert` handler never derives a counter from the row ids it
    /// applies, so without this a promoted standby could reissue a row id for
    /// any table populated through the fast-insert-in-transaction path.
    ///
    /// Known, accepted fidelity gap: `write_set` carries no SQL-level
    /// operation kind, so a general-path INSERT (anything past the literal
    /// fast-insert shortcut, which is the only writer of `insert_log`) emits
    /// `Update` rather than `Insert`. Both are the identical `put` on replay,
    /// so convergence is unaffected; only a CDC consumer that distinguishes
    /// them would notice. Closing that needs operation-kind tagging at the
    /// statement call sites — a follow-up layered on top of this fix, not a
    /// replacement for it.
    fn count_logical_wal_ops(
        insert_log: &[(Key, Vec<u8>)],
        write_set: &DashMap<Key, Option<Vec<u8>>>,
        write_set_has_entries: bool,
        row_counter_stages: &std::collections::HashMap<String, u64>,
    ) -> usize {
        let mut count = row_counter_stages.len();
        for (key, _) in insert_log {
            if write_set_has_entries && write_set.contains_key(key) {
                continue;
            }
            if Self::parse_data_key_table_str(key).is_some() {
                count += 1;
            }
        }
        if write_set_has_entries {
            for entry in write_set.iter() {
                if Self::parse_data_key_table_str(entry.key()).is_some() {
                    count += 1;
                }
            }
        }
        count
    }

    fn stream_logical_wal_ops<'a>(
        insert_log: &'a [(Key, Vec<u8>)],
        write_set: &'a DashMap<Key, Option<Vec<u8>>>,
        write_set_has_entries: bool,
        row_counter_stages: &'a std::collections::HashMap<String, u64>,
        push: &mut dyn FnMut(WalOperationRef<'_>) -> Result<()>,
    ) -> Result<()> {
        for (key, val) in insert_log {
            // Same dedup as the data-batch loop: a key that was fast-inserted
            // and then updated in the same transaction must emit one final
            // Update, not a stale Insert followed by an Update.
            if write_set_has_entries && write_set.contains_key(key) {
                continue;
            }
            if let Some(table) = Self::parse_data_key_table_str(key) {
                push(WalOperationRef::Insert {
                    table,
                    key: key.as_slice(),
                    tuple: val.as_slice(),
                })?;
            }
        }

        if write_set_has_entries {
            for entry in write_set.iter() {
                let (key, value) = (entry.key(), entry.value());
                let Some(table) = Self::parse_data_key_table_str(key) else {
                    continue;
                };
                match value {
                    Some(val) => push(WalOperationRef::Update {
                        table,
                        key: key.as_slice(),
                        tuple: val.as_slice(),
                    })?,
                    None => push(WalOperationRef::Delete {
                        table,
                        key: key.as_slice(),
                    })?,
                }
            }
        }

        for (table_name, row_id) in row_counter_stages {
            push(WalOperationRef::UpdateCounter {
                table_name: table_name.as_str(),
                new_value: *row_id,
            })?;
        }

        Ok(())
    }

    /// Parse a `data:{table}:{row_id}` key into its borrowed table name. Returns
    /// `None` for every other key shape (branch, counter, columnar, meta, …).
    #[inline]
    fn parse_data_key_table_str(key: &[u8]) -> Option<&str> {
        let rest = key.strip_prefix(b"data:".as_slice())?;
        let text = std::str::from_utf8(rest).ok()?;
        let pos = text.rfind(':')?;
        let row_id = &text[pos + 1..];
        if row_id.is_empty() || !row_id.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        Some(&text[..pos])
    }

    /// Abort a commit that has already announced itself in flight.
    ///
    /// The batch-building loops in `commit_with_timestamp` must NOT `?` out:
    /// an announced in-flight commit that never reaches `end_commit` would
    /// stall the snapshot barrier forever. Every early exit from those loops
    /// goes through here so there is one copy of that unwind, not one per
    /// failure kind. Returns the error so call sites read `return
    /// Err(self.abort_partial_commit(..))`.
    ///
    /// Deliberately does not touch `insert_log` / `write_set` /
    /// `row_counter_stages`: the callers hold guards on them.
    fn abort_partial_commit(&self, commit_ts: u64, err: Error) -> Error {
        self.retire_announcement(commit_ts);
        self.acquired_locks.write().clear();
        self.release_all_escrow_state();
        self.state.store(TransactionState::Aborted.to_u8(), Ordering::Release);
        err
    }

    /// Stage one staged write into the commit batch: the `data:` row and, when
    /// versioning is on, its `v:`/`v_idx:` history.
    ///
    /// THIS IS THE STORAGE BOUNDARY for every explicit transaction, every
    /// session transaction, the params/extended-protocol DML family and every
    /// autocommit statement that falls through to an implicit transaction. The
    /// value is sealed HERE. Inline logical rows reuse that sealed image for
    /// their v: twin; compact physical rows get a separately sealed logical twin.
    ///
    /// `key_manager` is `None` on the default configuration, in which case
    /// `seal_row_value` returns the caller's slice borrowed and `batch.put` is
    /// byte-for-byte the call this function made before it could fail at all.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn put_plain_inline_insert_to_batch(
        batch: &mut rocksdb::WriteBatch,
        snapshots: Option<&SnapshotManager>,
        key: &[u8],
        val: &[u8],
        versioning_enabled: bool,
        elide: bool,
        commit_ts_text: &[u8],
        reverse_ts_text: &[u8],
        commit_ts_bytes: &[u8; 8],
        version_key_buf: &mut Vec<u8>,
        version_index_key_buf: &mut Vec<u8>,
    ) {
        batch.put(key, val);
        let parsed_main_row = key
            .strip_prefix(b"data:")
            .and_then(|rest| std::str::from_utf8(rest).ok())
            .and_then(|text| text.rsplit_once(':'))
            .and_then(|(table, row)| row.parse::<u64>().ok().map(|rid| (table, rid)));
        if versioning_enabled {
            if elide {
                if let (Some(sm), Some((table, row))) = (snapshots, parsed_main_row) {
                    sm.clear_hot_materialized_version(table, row);
                }
            }
            Self::put_version_index_batch(
                batch,
                key,
                val,
                elide,
                commit_ts_text,
                reverse_ts_text,
                commit_ts_bytes,
                version_key_buf,
                version_index_key_buf,
            );
        } else if let (Some(sm), Some((table, row))) = (snapshots, parsed_main_row) {
            sm.clear_hot_materialized_version(table, row);
        }
    }

    fn put_versioned_batch(
        batch: &mut rocksdb::WriteBatch,
        key_manager: Option<&KeyManager>,
        snapshots: &SnapshotManager,
        pending: Option<&super::time_travel::PendingHistoryRead<'_>>,
        key: &[u8],
        val: &[u8],
        versioning_enabled: bool,
        elide: bool,
        commit_ts_text: &[u8],
        reverse_ts_text: &[u8],
        commit_ts_bytes: &[u8; 8],
        version_key_buf: &mut Vec<u8>,
        version_index_key_buf: &mut Vec<u8>,
    ) -> Result<()> {
        // Key-driven, not route-driven: `seal_row_value` seals `data:` (and the
        // `v:` twin below) and leaves `bdata:`, `col:`/`colz:`/`colp:` and
        // `meta:` staged writes verbatim, because those keyspaces are read raw
        // by modules that own no key manager. See `storage::tde`.
        let stored = tde::seal_row_value(key_manager, key, val)?;
        batch.put(key, stored.as_ref());
        // W3.2: `data:` bytes for the buffered commit path (explicit txns and
        // autocommit-implicit txns). Class is the ambient scope — `other` for a
        // multi-statement txn whose writes land at COMMIT, decoupled from the
        // staging statement (documented in `W3_2_DESIGN.md`).
        if crate::write_volume::enabled() {
            crate::write_volume::add_row();
            crate::write_volume::add(crate::write_volume::Category::Data, (key.len() + stored.len()) as u64);
        }

        // Create version history (value + reverse-ts index) for AS OF /
        // snapshot-history reads. P0#1: skip entirely when versioning is
        // disabled — saves 2 extra keys/row and a second serialization of the
        // row value. Read-committed reads use the `data:` key directly, so they
        // are unaffected.
        let parsed_main_row = key
            .strip_prefix(b"data:")
            .and_then(|rest| std::str::from_utf8(rest).ok())
            .and_then(|text| text.rsplit_once(':'))
            .and_then(|(table, row)| row.parse::<u64>().ok().map(|rid| (table, rid)));
        if versioning_enabled {
            // The row store may contain compact physical references. The v:
            // twin must instead contain logical values, decoded from THIS
            // commit's sidecars when they are still pending. Such a twin cannot
            // be elided: data: does not contain the same logical row bytes.
            let logical = if let Some((table, row)) = parsed_main_row {
                snapshots.logical_current_row_for_history(table, row, val, pending)?
            } else {
                std::borrow::Cow::Borrowed(val)
            };
            let same_image = matches!(logical, std::borrow::Cow::Borrowed(_));
            let elide_this = elide && same_image;
            if elide_this {
                if let Some((table, row)) = parsed_main_row {
                    snapshots.clear_hot_materialized_version(table, row);
                }
            }
            let version = if same_image {
                std::borrow::Cow::Borrowed(stored.as_ref())
            } else {
                tde::seal(key_manager, logical.as_ref())?
            };
            Self::put_version_index_batch(
                batch,
                key,
                version.as_ref(),
                elide_this,
                commit_ts_text,
                reverse_ts_text,
                commit_ts_bytes,
                version_key_buf,
                version_index_key_buf,
            );
        } else if let Some((table, row)) = parsed_main_row {
            snapshots.clear_hot_materialized_version(table, row);
        }
        Ok(())
    }

    /// `val` is the sealed LOGICAL row image. It may share data:'s stored bytes
    /// only when the data row is already logical, which is also the elision gate.
    pub(super) fn put_version_index_batch(
        batch: &mut rocksdb::WriteBatch,
        key: &[u8],
        val: &[u8],
        elide: bool,
        commit_ts_text: &[u8],
        reverse_ts_text: &[u8],
        commit_ts_bytes: &[u8; 8],
        version_key_buf: &mut Vec<u8>,
        version_index_key_buf: &mut Vec<u8>,
    ) {
        if let Some(rest) = key.strip_prefix(b"bdata:") {
            let Some(b_colon) = rest.iter().position(|b| *b == b':') else {
                return;
            };
            let Some(branch_bytes) = rest.get(..b_colon) else {
                return;
            };
            let Some(after_branch) = rest.get(b_colon + 1..) else {
                return;
            };
            let Some(r_colon) = after_branch.iter().rposition(|b| *b == b':') else {
                return;
            };
            let (Some(table_bytes), Some(row_id)) = (after_branch.get(..r_colon), after_branch.get(r_colon + 1..))
            else {
                return;
            };
            if branch_bytes.is_empty()
                || table_bytes.is_empty()
                || row_id.is_empty()
                || !branch_bytes.iter().all(u8::is_ascii_digit)
                || !row_id.iter().all(u8::is_ascii_digit)
            {
                return;
            }
            version_key_buf.clear();
            version_key_buf.extend_from_slice(b"v:__b_");
            version_key_buf.extend_from_slice(branch_bytes);
            version_key_buf.push(b'_');
            version_key_buf.extend_from_slice(table_bytes);
            version_key_buf.push(b':');
            version_key_buf.extend_from_slice(row_id);
            version_key_buf.push(b':');
            version_key_buf.extend_from_slice(commit_ts_text);
            batch.put(&*version_key_buf, val);

            version_index_key_buf.clear();
            version_index_key_buf.extend_from_slice(b"v_idx:__b_");
            version_index_key_buf.extend_from_slice(branch_bytes);
            version_index_key_buf.push(b'_');
            version_index_key_buf.extend_from_slice(table_bytes);
            version_index_key_buf.push(b':');
            version_index_key_buf.extend_from_slice(row_id);
            version_index_key_buf.push(b':');
            version_index_key_buf.extend_from_slice(reverse_ts_text);
            batch.put(&*version_index_key_buf, *commit_ts_bytes);
            return;
        }
        if let Some(rest) = key.strip_prefix(b"bdel:") {
            let Some(b_colon) = rest.iter().position(|b| *b == b':') else {
                return;
            };
            let (Some(branch_bytes), Some(after_branch)) = (rest.get(..b_colon), rest.get(b_colon + 1..)) else {
                return;
            };
            let Some(r_colon) = after_branch.iter().rposition(|b| *b == b':') else {
                return;
            };
            let (Some(table_bytes), Some(row_id)) = (after_branch.get(..r_colon), after_branch.get(r_colon + 1..))
            else {
                return;
            };
            if branch_bytes.is_empty()
                || table_bytes.is_empty()
                || row_id.is_empty()
                || !branch_bytes.iter().all(u8::is_ascii_digit)
                || !row_id.iter().all(u8::is_ascii_digit)
            {
                return;
            }
            let commit_ts = u64::from_be_bytes(*commit_ts_bytes);
            version_index_key_buf.clear();
            version_index_key_buf.extend_from_slice(b"v_idx:__b_");
            version_index_key_buf.extend_from_slice(branch_bytes);
            version_index_key_buf.push(b'_');
            version_index_key_buf.extend_from_slice(table_bytes);
            version_index_key_buf.push(b':');
            version_index_key_buf.extend_from_slice(row_id);
            version_index_key_buf.push(b':');
            version_index_key_buf.extend_from_slice(reverse_ts_text);
            batch.put(
                &*version_index_key_buf,
                super::time_travel::encode_delete_event(commit_ts),
            );
            return;
        }
        let Some(rest) = key.strip_prefix(b"data:") else {
            return;
        };
        let Some(colon_pos) = rest.iter().position(|b| *b == b':') else {
            return;
        };
        let table_name = &rest[..colon_pos];
        let row_id = &rest[colon_pos + 1..];
        if table_name.is_empty() || row_id.is_empty() || !row_id.iter().all(u8::is_ascii_digit) {
            return;
        }

        // W3.2: when eliding, skip the `v:` copy entirely and flag the `v_idx:`
        // event value's high bit; the value is served from `data:` (this commit's
        // `data:` put, same batch) until the row's first later overwrite
        // materializes the real `v:`. `elide` mirrors the value the row-store /
        // `append_version_snapshot_to_batch` funnel writes for the fast path.
        if !elide {
            version_key_buf.clear();
            version_key_buf.extend_from_slice(b"v:");
            version_key_buf.extend_from_slice(table_name);
            version_key_buf.push(b':');
            version_key_buf.extend_from_slice(row_id);
            version_key_buf.push(b':');
            version_key_buf.extend_from_slice(commit_ts_text);
            batch.put(&version_key_buf, val);
        }

        version_index_key_buf.clear();
        version_index_key_buf.extend_from_slice(b"v_idx:");
        version_index_key_buf.extend_from_slice(table_name);
        version_index_key_buf.push(b':');
        version_index_key_buf.extend_from_slice(row_id);
        version_index_key_buf.push(b':');
        version_index_key_buf.extend_from_slice(reverse_ts_text);
        // Big-endian `commit_ts`, high bit = elided flag (see
        // `time_travel::VERSION_VALUE_ELIDED_FLAG`). Byte 0 is the MSB.
        let mut index_value = *commit_ts_bytes;
        if elide {
            if let Some(b0) = index_value.first_mut() {
                *b0 |= 0x80;
            }
        }
        batch.put(&version_index_key_buf, index_value);

        // W3.2: version-chain bytes for the buffered commit path. With elision on
        // the `v:` copy is gone, so this collapses to the `v_idx:` event size.
        if crate::write_volume::enabled() {
            let version_bytes = if elide {
                (version_index_key_buf.len() + index_value.len()) as u64
            } else {
                (version_key_buf.len() + val.len() + version_index_key_buf.len() + index_value.len()) as u64
            };
            crate::write_volume::add(crate::write_volume::Category::Version, version_bytes);
        }
    }

    /// Sprinter 6bc4a4040eb7 (B4): the delete event of a `data:{table}:{row_id}` key
    /// this commit removes (`time_travel::encode_delete_event`). Any other key is
    /// left alone, by the parse `put_version_index_batch` applies.
    fn put_delete_event_batch(
        batch: &mut rocksdb::WriteBatch,
        key: &[u8],
        commit_ts: u64,
        reverse_ts_text: &[u8],
        version_index_key_buf: &mut Vec<u8>,
    ) {
        let Some(rest) = key.strip_prefix(b"data:") else {
            return;
        };
        let Some(colon_pos) = rest.iter().position(|b| *b == b':') else {
            return;
        };
        let (Some(table_name), Some(row_id)) = (rest.get(..colon_pos), rest.get(colon_pos + 1..)) else {
            return;
        };
        if table_name.is_empty() || row_id.is_empty() || !row_id.iter().all(u8::is_ascii_digit) {
            return;
        }
        version_index_key_buf.clear();
        version_index_key_buf.extend_from_slice(b"v_idx:");
        version_index_key_buf.extend_from_slice(table_name);
        version_index_key_buf.push(b':');
        version_index_key_buf.extend_from_slice(row_id);
        version_index_key_buf.push(b':');
        version_index_key_buf.extend_from_slice(reverse_ts_text);
        batch.put(
            &*version_index_key_buf,
            super::time_travel::encode_delete_event(commit_ts),
        );
    }

    /// Commit the transaction
    ///
    /// Atomically apply all buffered writes and create version index entries.
    /// Uses atomic state transition for consistency.
    ///
    /// v3.1.0: Enhanced with lock release and dirty tracker integration
    #[track_caller]
    pub fn commit(self) -> Result<()> {
        if !self.can_defer_escrow_to_combiner() {
            self.materialize_all_escrow_for_commit()?;
        }
        // Spec R5.4: above the rows' earlier writers when it locked any.
        let ts = self
            .fresh_commit_timestamp()
            .unwrap_or_else(|| self.snapshot_ts.load(Ordering::Acquire));
        self.commit_with_timestamp(ts)
    }

    #[track_caller]
    pub(crate) fn commit_settled(
        self,
        attempt: &super::write_outcome::WriteAttempt,
        settle: impl FnOnce(&Transaction, super::write_outcome::WriteOutcome, bool),
    ) -> Result<()> {
        if !self.can_defer_escrow_to_combiner() {
            self.materialize_all_escrow_for_commit()?;
        }
        let ts = self
            .fresh_commit_timestamp()
            .unwrap_or_else(|| self.snapshot_ts.load(Ordering::Acquire));
        self.commit_with_timestamp_settled(ts, attempt, settle)
    }

    /// Rollback the transaction
    ///
    /// Discard all buffered writes.
    /// Uses atomic state transition.
    ///
    /// v3.1.0: Enhanced with lock release
    pub fn rollback(self) -> Result<()> {
        let write_count = self.write_set.len() + self.insert_log.read().len();
        let lock_count = if tracing::enabled!(tracing::Level::DEBUG) {
            self.acquired_locks.read().len()
        } else {
            0
        };

        debug!(
            txn_id = self.transaction_id,
            session_id = ?self.session_id,
            write_count = write_count,
            lock_count = lock_count,
            "Rolling back transaction"
        );

        // Check and transition state atomically
        let current = self.state.compare_exchange(
            TransactionState::Active.to_u8(),
            TransactionState::Aborted.to_u8(),
            Ordering::AcqRel,
            Ordering::Acquire,
        );

        if current.is_err() {
            warn!(txn_id = self.transaction_id, "Rollback failed: transaction not active");
            return Err(Error::transaction("Transaction is not active"));
        }

        // Settle any uncommitted DDL journal entries BEFORE releasing table locks.
        if let Some(journal) = self.ddl_journal.get() {
            if let Some(engine) = self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade) {
                journal.abort(&engine);
            }
        }

        // Release all acquired locks (RAII will handle this automatically when guards are dropped)
        // Explicitly clear the lock vector to trigger drops
        self.acquired_locks.write().clear();
        self.release_all_escrow_state();

        // Clear write set (DashMap handles concurrency)
        if self.write_set_nonempty.swap(false, Ordering::AcqRel) {
            self.write_set.clear();
        }
        if let Some(m) = self.pre_images.get() {
            if !m.is_empty() {
                m.clear();
            }
        }
        self.insert_log.write().clear();
        if self.has_pending_sst.swap(false, Ordering::AcqRel) {
            self.pending_sst_copies.write().clear();
        }
        self.row_counter_stages.write().clear();

        debug!(txn_id = self.transaction_id, "Transaction rolled back successfully");

        Ok(())
    }

    /// Get transaction state
    ///
    /// Lock-free atomic read.
    pub fn state(&self) -> TransactionState {
        let state_value = self.state.load(Ordering::Acquire);
        TransactionState::from_u8(state_value)
    }

    /// Get snapshot ID
    pub fn snapshot_id(&self) -> SnapshotId {
        self.snapshot_ts.load(Ordering::Acquire)
    }

    /// Session that owns this transaction, if it was created through the
    /// per-session API (`new_with_session`). `None` for the embedded
    /// global-slot transaction path.
    pub fn session_id(&self) -> Option<SessionId> {
        self.session_id
    }

    /// Attach the engine's write-conflict registry (R0.2). `validate`
    /// enables first-committer-wins abort at commit; recording always
    /// happens so other transactions can validate against this one.
    ///
    /// Applies the snapshot barrier: this transaction's snapshot timestamp
    /// must not cover commits whose writes have not been applied yet, or
    /// its reads would be stale while validating clean.
    pub fn set_validating_registration(&mut self, reg: super::conflict::ValidatingTxnRegistration) {
        self.validating_registration = Some(reg);
    }

    pub fn set_conflict_registry(&mut self, registry: Arc<WriteConflictRegistry>, validate: bool) {
        if validate && self.validating_registration.is_none() {
            self.validating_registration =
                Some(super::conflict::ValidatingTxnRegistration::enter(Arc::clone(&registry)));
        }
        let snapshot_ts = self.snapshot_ts.load(Ordering::Acquire);
        // A validating transaction keeps this snapshot across statements: it waits
        // for INSERT-only commits too.
        if validate {
            registry.repeatable_snapshot_barrier(snapshot_ts);
        } else {
            registry.snapshot_barrier(snapshot_ts);
        }
        if validate {
            registry.register_txn(self.transaction_id, snapshot_ts);
        }
        // R4.3: pin this snapshot against MVCC version GC regardless of
        // isolation level — snapshot scans (`scan_table_at_transaction_snapshot`) read
        // version history for every transaction kind. Released in Drop.
        if let Some(old_reg) = &self.conflict_registry {
            if let Some((old_id, _)) = self.gc_pin_slot.take() {
                old_reg.unpin_snapshot(old_id);
            }
        }
        self.gc_pin_slot = Some(registry.pin_snapshot_slot(snapshot_ts));
        self.conflict_registry = Some(registry);
        self.conflict_validation = validate;
    }

    /// True when this commit will record write-set keys in the conflict registry.
    /// INSERT-only transactions (`insert_log`) skip the registry's keys by design;
    /// their commit is still announced, in the INSERT-only ledger
    /// ([`Self::announce_commit`]).
    pub fn has_tracked_writes(&self) -> bool {
        self.conflict_registry.is_some() && !self.write_set.is_empty()
    }

    /// True when the commit stages a row write (write set or `insert_log`) that a
    /// snapshot must wait for: [`Self::announce_commit`] announces it.
    fn has_staged_row_writes(&self) -> bool {
        self.conflict_registry.is_some()
            && (!self.write_set.is_empty()
                || !self.insert_log.read().is_empty()
                || self.has_staged_deltas.load(Ordering::Acquire)
                || self.has_pending_sst.load(Ordering::Acquire))
    }

    /// (table, row_id) pairs written through the write set, parsed from
    /// `data:{table}:{row_id}` keys. Commit callers use this to invalidate
    /// row caches after the batch is applied — a transaction commit writes
    /// RocksDB directly, and a stale row-cache entry would otherwise serve
    /// pre-commit values to later snapshot-clean transactions (R0.2
    /// lost-update vector via the UPDATE arm's PK point-lookup read).
    /// Error-only attribution. Branch rows also fence their logical table;
    /// no per-row allocation or heap read is added to healthy commits.
    pub(crate) fn affected_row_tables(&self) -> Vec<String> {
        fn table_of(key: &[u8]) -> Option<&str> {
            let rest = if let Some(rest) = key.strip_prefix(b"data:") {
                rest
            } else if let Some(rest) = key.strip_prefix(b"bdata:").or_else(|| key.strip_prefix(b"bdel:")) {
                let colon = rest.iter().position(|byte| *byte == b':')?;
                rest.get(colon + 1..)?
            } else {
                return None;
            };
            let text = std::str::from_utf8(rest).ok()?;
            let (table, _) = text.rsplit_once(':')?;
            Some(table)
        }
        let mut tables = std::collections::BTreeSet::new();
        for entry in self.write_set.iter() {
            if let Some(table) = table_of(entry.key()) {
                tables.insert(table.to_owned());
            }
        }
        for (key, _) in self.insert_log.read().iter() {
            if let Some(table) = table_of(key) {
                tables.insert(table.to_owned());
            }
        }
        tables.into_iter().collect()
    }

    pub fn written_data_keys(&self) -> Vec<(String, u64)> {
        if self.write_set.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(self.write_set.len());
        for entry in self.write_set.iter() {
            let key = entry.key();
            if let Some(rest) = key.strip_prefix(b"data:".as_slice()) {
                if let Ok(text) = std::str::from_utf8(rest) {
                    if let Some(pos) = text.rfind(':') {
                        if let Ok(row_id) = text[pos + 1..].parse::<u64>() {
                            out.push((text[..pos].to_string(), row_id));
                        }
                    }
                }
            }
        }
        out
    }

    /// R2.3: record which table a staged write belongs to.
    ///
    /// Keys shaped `data:{table}:{suffix}` are attributed to `{table}`; any
    /// other key flips `has_unattributed_writes`, which conservatively makes
    /// [`has_writes_for_table`](Self::has_writes_for_table) report `true` for
    /// every table (the staged write could affect anything, so every read in
    /// this transaction must stay on the write-set-merging slow path).
    fn note_written_key(&self, key: &[u8], staged: StagedKey) -> Result<()> {
        self.note_written_key_with_mode(key, staged, false)
    }

    fn note_written_key_with_mode(&self, key: &[u8], staged: StagedKey, is_escrow_commit: bool) -> Result<()> {
        // sprinter 6bc4a4040eb7 (phase B2): a branch's row image or tombstone.
        // A branch write NEVER touches the process-wide ART (W2.0 — the shared
        // indexes describe main only), so it must not arm the census: an open
        // branch transaction would otherwise demote every main reader's index
        // fast path. The R2.3 gate below still learns "writes of an unknown
        // table" (conservative; the transaction's own branch reads go through
        // the branch view, which merges the write set regardless).
        // B3 fix pass: so is a copy marker's and a key-index entry's write.
        if key.starts_with(b"bdata:")
            || key.starts_with(b"bdel:")
            || key.starts_with(b"bfrz:")
            || key.starts_with(b"bkey:")
        {
            self.has_unattributed_writes.store(true, Ordering::Release);
            return Ok(());
        }
        // Every staged write funnels through here (`put`, `put_insert_fast`,
        // `delete`, and `update_tuples`/`delete_tuples` via those), so this is
        // the one place the census has to be armed. It is armed BEFORE the
        // write is staged and — in the SQL executor — before the eager ART
        // index mutation that follows the `txn.put`/`txn.delete`, so the census
        // is raised no later than the index entry a reader could observe.
        if let Some(gate) = &self.write_census {
            gate.note_write();
        }
        if let Some(rest) = key.strip_prefix(b"data:".as_slice()) {
            if let Ok(text) = std::str::from_utf8(rest) {
                // The LAST colon: the row id has none, and a quoted table name may
                // (`"a:b"` must not lock, or count as, table `a`).
                if let Some(pos) = text.rfind(':') {
                    let table = &text[..pos];
                    #[cfg(test)]
                    super::art_manager::test_at_cardinality_enrollment_attempt(table);
                    if !self.written_tables.contains(table) {
                        // All staging entry points acquired the table boundary
                        // before dirty tracking/census in enroll_staged_key.
                        // Arming the census rides the branch that discovers the
                        // table is new to this transaction, so the per-row cost
                        // of the census stays at the one relaxed load above.
                        if let Some(gate) = &self.write_census {
                            gate.note_table_write(table);
                        }
                        self.written_tables.insert(table.to_string());
                    }
                    if !is_escrow_commit {
                        let mut ne = self.non_escrow_tables.lock();
                        if !ne.iter().any(|t| t == table) {
                            ne.push(table.to_string());
                        }
                    }
                    // A tombstone REMOVES the row's index entries, which is the
                    // only thing that can make a probe MISS for a still-committed
                    // row. One `DashSet` probe, on the delete path only.
                    if staged == StagedKey::Tombstone {
                        if let Some(gate) = &self.write_census {
                            gate.note_table_removal(table);
                        }
                    }
                    return Ok(());
                }
            }
        }
        // Not a `data:` row key. Some of these are known to be incapable of
        // changing an ART index — they are sidecars and counters, written
        // alongside the row write that already armed the table — and the rest
        // this census cannot reason about, so they fail closed onto every table.
        if let Some(gate) = &self.write_census {
            if !Self::key_cannot_change_an_index(key) {
                gate.note_unattributed();
            }
        }
        self.has_unattributed_writes.store(true, Ordering::Release);
        Ok(())
    }

    /// Staged keys that provably cannot change any ART index, so the census can
    /// ignore them instead of declaring every table suspect.
    ///
    /// The ART indexes map INDEXED COLUMN VALUES to row ids, and are mutated
    /// only by the executor's `on_insert`/`on_update`/`on_delete` hooks, which
    /// always accompany a `data:{table}:{row_id}` write — the key shape handled
    /// above. Everything listed here is a per-table SIDECAR of such a write
    /// (columnar column batches, their zone stats and manifests, the presence
    /// map) or the table's row-id counter. None is read by any index probe.
    ///
    /// Deliberately an ALLOWLIST: an unrecognised key shape falls through to
    /// the fail-closed path, so a future key prefix cannot silently open a
    /// hole. Note this affects the CENSUS only — `has_unattributed_writes`,
    /// which R2.3's read gates gate on, is still set for every one of them.
    fn key_cannot_change_an_index(key: &[u8]) -> bool {
        const INDEX_IRRELEVANT_PREFIXES: [&[u8]; 7] = [
            b"col:",          // columnar column batch
            b"colz:",         // columnar zone stats
            b"colzm:",        // columnar zone-stats manifest
            b"colp:",         // columnar presence map
            b"colpm:",        // columnar presence manifest
            b"counter:",      // per-table row-id high-water mark
            b"branch:merge:", // MERGE BRANCH's intent, with the table it landed
        ];
        INDEX_IRRELEVANT_PREFIXES.iter().any(|prefix| key.starts_with(prefix))
    }

    /// R2.3: does this transaction hold staged writes that could affect reads
    /// of `table`?
    ///
    /// O(1): answered from the `written_tables` side-set maintained by
    /// `put`/`put_insert_fast`/`delete`/`stage_row_counter`, never by scanning
    /// `write_set` or `insert_log`. May over-approximate after
    /// ROLLBACK TO SAVEPOINT (the set is monotonic) and answers `true` for
    /// all tables once any non-`data:` key was staged — both directions of
    /// imprecision only force the (always-correct) slow read path.
    pub fn has_writes_for_table(&self, table: &str) -> bool {
        self.has_unattributed_writes.load(Ordering::Acquire) || self.written_tables.contains(table)
    }

    /// Isolation level this transaction runs under (R2.3: the executor's
    /// fast-path read gates are isolation-aware).
    pub fn isolation_level(&self) -> IsolationLevel {
        self.isolation_level
    }

    /// Refresh the snapshot timestamp to the current database state
    ///
    /// Useful for READ COMMITTED isolation level where each statement
    /// should see a fresh snapshot of the database.
    pub fn refresh_snapshot(&mut self, new_ts: u64) {
        self.refresh_snapshot_shared(new_ts);
        self.snapshot = Snapshot::new(new_ts);
    }

    /// Shared-reference snapshot refresh (`&self`), clearing any deferred `READ COMMITTED`
    /// stale marker and avoiding exclusive `SessionTxnSlot` write locks on every statement.
    pub fn refresh_snapshot_shared(&self, new_ts: u64) {
        self.rc_snapshot_stale.store(false, Ordering::Release);
        if let Some(registry) = &self.conflict_registry {
            if self.conflict_validation {
                registry.repeatable_snapshot_barrier(new_ts);
                registry.refresh_txn(self.transaction_id, new_ts);
            } else {
                registry.snapshot_barrier(new_ts);
            }
        }
        self.snapshot_ts.store(new_ts, Ordering::Release);
        self.renew_store_view();
    }

    /// Defer `READ COMMITTED` per-statement `snapshot_barrier` until a statement
    /// actually executes a non-PK-fast plan that consults `snapshot_ts`.
    #[inline]
    pub(crate) fn mark_rc_snapshot_stale(&self) {
        if !self.conflict_validation {
            self.rc_snapshot_stale.store(true, Ordering::Release);
        }
    }

    /// Materialize a deferred `READ COMMITTED` statement snapshot when entering
    /// general query/DML execution.
    #[inline]
    pub(crate) fn ensure_rc_snapshot_fresh(&self, storage: &super::StorageEngine) {
        if !self.conflict_validation && self.rc_snapshot_stale.swap(false, Ordering::AcqRel) {
            let generation = storage.schema_generation();
            self.refresh_snapshot_shared(storage.current_timestamp());
            self.set_snapshot_generation(generation);
        }
    }

    /// Spec R5.1: the schema generation read before this transaction's snapshot.
    pub(crate) fn snapshot_generation(&self) -> u64 {
        self.snapshot_generation.load(Ordering::Acquire)
    }

    /// Spec R5.1: see [`Self::snapshot_generation`]. The caller read it before it took
    /// the snapshot.
    pub(crate) fn set_snapshot_generation(&self, generation: u64) {
        self.snapshot_generation.store(generation, Ordering::Release);
    }

    /// Spec R5.1: a schema statement or a merge ended after this snapshot was taken,
    /// and this statement, holding its table locks now, reads nothing but what they
    /// left. An autocommit or READ COMMITTED transaction takes a new snapshot, as it
    /// does for every statement: reading the old one it would write back rows from
    /// before them, with no check at commit to stop it. A transaction that validates
    /// keeps its snapshot, and its commit gets the serialization failure.
    pub(crate) fn refresh_statement_snapshot(&self, new_ts: u64, generation: u64) {
        if self.conflict_validation {
            return;
        }
        if let Some(registry) = &self.conflict_registry {
            registry.snapshot_barrier(new_ts);
        }
        self.snapshot_ts.store(new_ts, Ordering::Release);
        self.renew_store_view();
        self.snapshot_generation.store(generation, Ordering::Release);
    }

    /// Create a snapshot of the current write set for savepoint support.
    ///
    /// Returns a copy of all key-value pairs currently in the write set.
    /// This snapshot can later be passed to `rollback_to_savepoint()` to
    /// restore the write set to this state.
    pub fn savepoint_snapshot(&self) -> TransactionSavepointSnapshot {
        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        TransactionSavepointSnapshot {
            write_set: self
                .write_set
                .iter()
                .map(|entry| (entry.key().clone(), entry.value().clone()))
                .collect(),
            insert_log_len: self.insert_log.read().len(),
            insert_log_copy: None,
            ddl_journal_len: self.ddl_journal.get().map_or(0, |j| j.statement_count()),
            branch_claims_len: self.branch_claims.lock().len(),
            commit_wal_ops_len: self.commit_wal_ops.read().len(),
            after_commit_len: self.after_commit.lock().len(),
            rollback_actions_len: self.rollback_actions.lock().len(),
            holds_index_keys: self.holds_index_keys.load(Ordering::Acquire),
            deferred_parent_fk_checks_len: self.deferred_parent_fk_checks.lock().len(),
            fk_check_timing: self.fk_check_timing.load(Ordering::Acquire),
            named_fk_check_timing: self.named_fk_check_timing.lock().clone(),
            row_locks_len: self.held_rows.lock().len(),
            staged_deltas_len: self.staged_deltas.lock().len(),
            non_escrow_tables: self.non_escrow_tables.lock().clone(),
            noted_shard_writes: self.noted_shard_writes.lock().clone(),
        }
    }

    /// Copy `insert_log` into any live savepoints that have no copy yet before a schema
    /// statement rewrites, re-keys, or discards staged rows (`designs/ddl-txn.md` §4.4).
    pub fn copy_insert_log_for_savepoints(&self) {
        let has_implicit = self.has_implicit_savepoint();
        let mut stack = self.savepoints.write();
        let mut implicit_guard = has_implicit.then(|| self.implicit_savepoint.lock());
        let need_stack = stack.iter().any(|sp| sp.snapshot.insert_log_copy.is_none());
        let need_implicit = implicit_guard
            .as_ref()
            .and_then(|g| g.as_ref())
            .is_some_and(|snap| snap.insert_log_copy.is_none());
        if !need_stack && !need_implicit {
            return;
        }
        let log_snapshot = self.insert_log.read().clone();
        for sp in stack.iter_mut() {
            if sp.snapshot.insert_log_copy.is_none() {
                let len = sp.snapshot.insert_log_len.min(log_snapshot.len());
                sp.snapshot.insert_log_copy = log_snapshot.get(..len).map(<[(Key, Vec<u8>)]>::to_vec);
            }
        }
        if let Some(ref mut guard) = implicit_guard {
            if let Some(ref mut snap) = **guard {
                if snap.insert_log_copy.is_none() {
                    let len = snap.insert_log_len.min(log_snapshot.len());
                    snap.insert_log_copy = log_snapshot.get(..len).map(<[(Key, Vec<u8>)]>::to_vec);
                }
            }
        }
    }

    /// Spec R5.4 (review F9): let go of the rows this transaction locked after
    /// `snapshot`, once a ROLLBACK TO SAVEPOINT (or a failed statement's implicit
    /// one) undid what it changed in them, as PostgreSQL ends the subtransaction that
    /// locked them. A writer waiting for one of them used to wait for the whole
    /// transaction, until its `lock_timeout`, for a change that no longer existed.
    /// A row locked before the savepoint stays locked (its lock was not taken again).
    ///
    /// Call AFTER the savepoint's index undo is replayed: a waiter must not change
    /// a row before the index says again what the row says (see [`RowLockHold`]).
    /// Nothing the released rows hold was written, so no change epoch moves: a
    /// waiter keeps the row it read.
    pub fn release_row_locks_after_savepoint(&self, snapshot: &TransactionSavepointSnapshot) {
        let Some(set) = &self.row_locks else {
            return;
        };
        let released = {
            let mut held = self.held_rows.lock();
            if held.len() <= snapshot.row_locks_len {
                return;
            }
            held.split_off(snapshot.row_locks_len)
        };
        set.locks.unlock_all(self.transaction_id, &released);
    }

    /// Rollback the write set to a previously captured savepoint snapshot.
    ///
    /// This removes any keys added after the savepoint was created and
    /// restores any keys that were modified to their values at savepoint time.
    /// Keys that existed at savepoint time but were deleted after are restored.
    ///
    /// # Arguments
    /// * `snapshot` - The write set snapshot captured at savepoint creation time
    pub fn rollback_to_savepoint(&self, snapshot: &TransactionSavepointSnapshot) {
        self.rollback_to_savepoint_with_index_undo(snapshot, || {});
    }

    /// Restore rows, undo the caller's ART/vector journal, then reconcile the
    /// storage-owned index actions. The latter must run last: restoring a
    /// TRUNCATE key before undoing a later INSERT of it would remove it again.
    pub(crate) fn rollback_to_savepoint_with_index_undo(
        &self,
        snapshot: &TransactionSavepointSnapshot,
        undo_indexes: impl FnOnce(),
    ) {
        // Build a set of keys that existed at savepoint time for quick lookup
        let snapshot_keys: std::collections::HashSet<&Key> = snapshot.write_set.iter().map(|(k, _)| k).collect();

        // Remove keys that were added after the savepoint
        if self.write_set_nonempty.load(Ordering::Acquire) {
            let current_keys: Vec<Key> = self.write_set.iter().map(|entry| entry.key().clone()).collect();
            let pre_images = self.pre_images.get();
            for key in &current_keys {
                if !snapshot_keys.contains(key) {
                    self.write_set.remove(key);
                    if let Some(map) = pre_images {
                        map.remove(key);
                    }
                }
            }
        }

        // Restore keys to their savepoint values (handles modifications and re-inserts)
        for (key, value) in &snapshot.write_set {
            self.write_set.insert(key.clone(), value.clone());
        }
        self.write_set_nonempty
            .store(!self.write_set.is_empty(), Ordering::Release);

        if let Some(saved_log) = &snapshot.insert_log_copy {
            *self.insert_log.write() = saved_log.clone();
        } else {
            self.insert_log.write().truncate(snapshot.insert_log_len);
        }
        *self.noted_shard_writes.lock() = snapshot.noted_shard_writes.clone();

        // sprinter 6bc4a4040eb7 (B2): the branch rows staged after the
        // savepoint are gone from the write set, so their index is rebuilt from
        // it on next use, and the key claims taken after the savepoint are
        // released — another writer may take those keys now, as on main.
        *self.last_staged_tuple.lock() = None;
        self.restore_staged_deltas_to(snapshot.staged_deltas_len);
        *self.non_escrow_tables.lock() = snapshot.non_escrow_tables.clone();
        self.branch_staged.lock().rewound();
        self.branch_claims.lock().truncate(snapshot.branch_claims_len);
        self.commit_wal_ops.write().truncate(snapshot.commit_wal_ops_len);
        self.after_commit.lock().truncate(snapshot.after_commit_len);
        self.holds_index_keys
            .store(snapshot.holds_index_keys, Ordering::Release);
        // Run index undo BEFORE rewinding `ddl_journal` so private ART
        // namespaces, vector index metadata/handles, and pre-savepoint ART
        // column names are still active; `reconcile_rollback_actions_from`
        // still runs last.
        undo_indexes();
        if let Some(journal) = self.ddl_journal.get() {
            if let Some(engine) = self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade) {
                journal.rollback_to_savepoint(&engine, snapshot.ddl_journal_len);
            }
        }
        self.reconcile_rollback_actions_from(snapshot.rollback_actions_len);
        self.deferred_parent_fk_checks
            .lock()
            .truncate(snapshot.deferred_parent_fk_checks_len);
        self.fk_check_timing.store(snapshot.fk_check_timing, Ordering::Release);
        *self.named_fk_check_timing.lock() = snapshot.named_fk_check_timing.clone();
    }

    /// Does THIS transaction have at least one live savepoint?
    ///
    /// sprinter 37a5968e7698: the fast-path gates that used to ask the
    /// process-wide stack "is anything anywhere non-empty?" ask this instead,
    /// which is both the correct question and a narrower one — another
    /// connection's savepoint can no longer demote this statement.
    #[inline]
    pub fn has_savepoints(&self) -> bool {
        !self.savepoints.read().is_empty()
    }

    #[inline]
    pub(crate) fn has_implicit_savepoint(&self) -> bool {
        self.has_implicit_savepoint.load(Ordering::Acquire)
    }

    pub(crate) fn begin_implicit_savepoint(&self) {
        let snap = self.savepoint_snapshot();
        *self.implicit_savepoint.lock() = Some(snap);
        self.has_implicit_savepoint.store(true, Ordering::Release);
    }

    pub(crate) fn take_implicit_savepoint(&self) -> Option<TransactionSavepointSnapshot> {
        self.has_implicit_savepoint.store(false, Ordering::Release);
        self.implicit_savepoint.lock().take()
    }

    pub(crate) fn end_implicit_savepoint(&self) {
        if self.has_implicit_savepoint.swap(false, Ordering::AcqRel) {
            *self.implicit_savepoint.lock() = None;
        }
    }

    /// `SAVEPOINT name` — establish a savepoint in this transaction.
    ///
    /// A repeated name is PUSHED again rather than replacing the earlier entry:
    /// PostgreSQL keeps both, and `RELEASE` / `ROLLBACK TO` resolve the most
    /// recent (the `rposition` searches below).
    pub fn push_savepoint(
        &self,
        name: String,
        snapshot: TransactionSavepointSnapshot,
        art_undo_len: usize,
        notify_len: usize,
    ) {
        self.savepoints.write().push(SavepointEntry {
            name,
            snapshot,
            art_undo_len,
            notify_len,
        });
    }

    /// `RELEASE SAVEPOINT name` — destroy the most recent savepoint with this
    /// name AND every savepoint established after it, keeping all their work.
    ///
    /// `false` when no savepoint of that name exists in THIS transaction, which
    /// the caller reports as `3B001 invalid_savepoint_specification`.
    pub fn release_savepoint(&self, name: &str) -> bool {
        let mut stack = self.savepoints.write();
        match stack.iter().rposition(|s| s.name == name) {
            Some(pos) => {
                stack.truncate(pos);
                true
            }
            None => false,
        }
    }

    /// `ROLLBACK TO SAVEPOINT name` — resolve the most recent savepoint with
    /// this name, destroy every savepoint established after it (the target
    /// itself STAYS established, as in PostgreSQL) and hand back the two pieces
    /// of state the caller must undo with: the write-set snapshot for
    /// [`rollback_to_savepoint`](Self::rollback_to_savepoint) and the ART/vector
    /// undo-log length for the engine's replay.
    ///
    /// The search and the truncation happen under ONE lock acquisition, so a
    /// concurrent statement on this same transaction cannot slip a push between
    /// them.
    ///
    /// `None` when no savepoint of that name exists in THIS transaction.
    pub fn resolve_savepoint_target(&self, name: &str) -> Option<(TransactionSavepointSnapshot, usize, usize)> {
        let mut stack = self.savepoints.write();
        let pos = stack.iter().rposition(|s| s.name == name)?;
        let restore = stack
            .get(pos)
            .map(|s| (s.snapshot.clone(), s.art_undo_len, s.notify_len))?;
        stack.truncate(pos + 1);
        Some(restore)
    }

    /// Merge a set of tuples with the transaction's write set
    ///
    /// This ensures "read-your-own-writes" consistency for scans.
    /// It replaces tuples with newer versions in the write set and adds new tuples.
    pub fn merge_with_write_set(&self, table_name: &str, tuples: Vec<Tuple>) -> Result<Vec<Tuple>> {
        self.merge_with_write_set_inner(table_name, tuples, None, true)
    }

    /// Forget every row this transaction staged for `table_name` (GH#62).
    ///
    /// `DROP TABLE` is applied to the catalog and storage immediately, but the
    /// rows an earlier statement of the SAME transaction staged in
    /// `write_set` / `insert_log` stay keyed `data:{table}:{row_id}`. At COMMIT
    /// they were flushed into whichever table now owned that name, so
    /// `INSERT; DROP TABLE; COMMIT; CREATE TABLE same_name` resurrected the
    /// dropped table's rows in the new one. Called by the DROP funnel with the
    /// dropped name; also clears the table's staged row counter.
    pub fn discard_staged_for_table(&self, table_name: &str) -> Result<()> {
        self.copy_insert_log_for_savepoints();
        if self.has_staged_deltas.load(Ordering::Acquire) {
            if self.has_savepoints() || self.has_implicit_savepoint() {
                self.promote_escrow_for_table(table_name)?;
            }
            let mut deltas = self.staged_deltas.lock();
            let has_matching = deltas.iter().any(|d| d.table_name == table_name);
            if has_matching {
                if self.has_savepoints() || self.has_implicit_savepoint() {
                    let has_implicit = self.has_implicit_savepoint();
                    let mut sp_stack = self.savepoints.write();
                    let mut implicit_guard = has_implicit.then(|| self.implicit_savepoint.lock());
                    for sp in sp_stack.iter_mut() {
                        let cap = sp.snapshot.staged_deltas_len.min(deltas.len());
                        let removed_before = deltas
                            .get(..cap)
                            .unwrap_or_default()
                            .iter()
                            .filter(|d| d.table_name == table_name)
                            .count();
                        sp.snapshot.staged_deltas_len = cap.saturating_sub(removed_before);
                    }
                    if let Some(ref mut guard) = implicit_guard {
                        if let Some(ref mut snap) = **guard {
                            let cap = snap.staged_deltas_len.min(deltas.len());
                            let removed_before = deltas
                                .get(..cap)
                                .unwrap_or_default()
                                .iter()
                                .filter(|d| d.table_name == table_name)
                                .count();
                            snap.staged_deltas_len = cap.saturating_sub(removed_before);
                        }
                    }
                }
                if self.stmt_view_active.load(Ordering::Acquire) {
                    let stmt_cap = self.stmt_deltas_mark.load(Ordering::Acquire).min(deltas.len());
                    let stmt_removed = deltas
                        .get(..stmt_cap)
                        .unwrap_or_default()
                        .iter()
                        .filter(|d| d.table_name == table_name)
                        .count();
                    self.stmt_deltas_mark
                        .store(stmt_cap.saturating_sub(stmt_removed), Ordering::Release);
                }
                let mut kept = Vec::with_capacity(deltas.len());
                let mut removed = Vec::new();
                for d in deltas.drain(..) {
                    if d.table_name == table_name {
                        removed.push(d);
                    } else {
                        kept.push(d);
                    }
                }
                *deltas = kept;
                self.has_staged_deltas.store(!deltas.is_empty(), Ordering::Release);
                if let Some(set) = &self.row_locks {
                    for d in removed {
                        let remove_owner = !deltas
                            .iter()
                            .any(|kept_d| kept_d.row_id == d.row_id && kept_d.table_name == d.table_name);
                        set.locks.release_escrow_claim(
                            self.transaction_id,
                            super::row_locks::RowKey::new(&d.table_name, d.row_id),
                            d.pos_added,
                            d.neg_added,
                            remove_owner,
                        );
                    }
                }
            }
        }
        self.non_escrow_tables.lock().retain(|t| t != table_name);
        if self.has_pending_sst.load(Ordering::Acquire) {
            let mut pending = self.pending_sst_copies.write();
            pending.retain(|sc| sc.table_name != table_name);
            self.has_pending_sst.store(!pending.is_empty(), Ordering::Release);
        }
        let prefix = format!("data:{}:", table_name).into_bytes();
        let col_prefix = format!("col:{}:", table_name).into_bytes();
        let colz_prefix = format!("colz:{}:", table_name).into_bytes();
        let colp_prefix = format!("colp:{}:", table_name).into_bytes();
        let colpm_key = format!("colpm:{}", table_name).into_bytes();
        let dict_prefix = format!("dict:{}:", table_name).into_bytes();
        let belongs_to_table = |key: &Vec<u8>| {
            key.starts_with(&prefix)
                || key.starts_with(&col_prefix)
                || key.starts_with(&colz_prefix)
                || key.starts_with(&colp_prefix)
                || key.as_slice() == colpm_key.as_slice()
                || key.starts_with(&dict_prefix)
        };
        self.write_set.retain(|key, _| !belongs_to_table(key));
        self.write_set_nonempty
            .store(!self.write_set.is_empty(), Ordering::Release);
        self.insert_log.write().retain(|(key, _)| !belongs_to_table(key));
        self.row_counter_stages.write().remove(table_name);
        Ok(())
    }

    /// `merge_with_write_set`, with every STAGED row through the row-shape
    /// funnel (spec R5.2). `ALTER TABLE … ADD COLUMN` inside a transaction leaves
    /// a row this transaction staged earlier at the old arity, and projecting
    /// the new column raised "Column index N out of bounds in tuple" (GH#61). A
    /// short staged row reads the column's missing value and a long one is cut,
    /// exactly as the committed-scan decode does. The transaction has no engine:
    /// the caller hands it the shape (`StorageEngine::row_shape`).
    pub fn merge_with_write_set_shaped(
        &self,
        table_name: &str,
        tuples: Vec<Tuple>,
        shape: &super::row_shape::RowShape,
    ) -> Result<Vec<Tuple>> {
        self.merge_with_write_set_inner(table_name, tuples, Some(shape), true)
    }

    /// [`Self::merge_with_write_set_shaped`] for some rows of the table only: what
    /// this transaction staged for them, and none of the rows it added.
    pub(crate) fn staged_view_of_rows(
        &self,
        table_name: &str,
        tuples: Vec<Tuple>,
        shape: &super::row_shape::RowShape,
    ) -> Result<Vec<Tuple>> {
        self.merge_with_write_set_inner(table_name, tuples, Some(shape), false)
    }

    /// Does this transaction hold a staged image of a row of `table_name`?
    /// O(staged writes), for a schema statement of the table.
    pub(crate) fn has_staged_rows(&self, table_name: &str) -> bool {
        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        let prefix = format!("data:{}:", table_name).into_bytes();
        self.write_set
            .iter()
            .any(|entry| entry.key().starts_with(&prefix) && entry.value().is_some())
            || self.insert_log.read().iter().any(|(key, _)| key.starts_with(&prefix))
            || self.has_staged_delta_for_table(table_name)
    }

    /// Does this transaction hold any staged change of a row of `table_name`: an
    /// image or a delete? [`Self::has_staged_rows`] answers for what would commit
    /// a row; this answers for a schema statement that moves the table away from
    /// under them or builds something over its committed rows, which a delete
    /// breaks as surely as an image. O(staged writes).
    pub(crate) fn has_staged_changes(&self, table_name: &str) -> bool {
        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        let prefix = format!("data:{}:", table_name).into_bytes();
        self.write_set.iter().any(|entry| entry.key().starts_with(&prefix))
            || self.insert_log.read().iter().any(|(key, _)| key.starts_with(&prefix))
            || self.has_staged_delta_for_table(table_name)
    }

    /// Spec R5.2: apply `each` to every staged image of a row of `table_name`, in
    /// the write set and the insert log, for a schema statement that changes the
    /// layout under them (`ALTER TABLE … DROP COLUMN`, a volatile `ADD COLUMN`).
    /// Staged values are plaintext (the commit batch seals them). Returns the
    /// images rewritten; on an error some may have been, and the statement fails.
    pub(crate) fn restage_table_rows(
        &self,
        table_name: &str,
        mut each: impl FnMut(&[u8], &mut Tuple) -> Result<()>,
    ) -> Result<usize> {
        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        let prefix = format!("data:{}:", table_name).into_bytes();
        let mut rewrite = |key: &[u8], value: &mut Vec<u8>| -> Result<()> {
            let was_v2 = super::row_format_v2::is_v2_row(value.as_slice());
            let mut tuple: Tuple = super::row_format_v2::decode_row_auto(value.as_slice())?;
            each(key, &mut tuple)?;
            *value = super::row_format_v2::encode_row_for_storage(&tuple, was_v2)?;
            Ok(())
        };
        let mut rewritten = 0usize;
        for mut entry in self.write_set.iter_mut() {
            if !entry.key().starts_with(&prefix) {
                continue;
            }
            let (key, value) = entry.pair_mut();
            if let Some(value) = value {
                rewrite(key, value)?;
                rewritten += 1;
            }
        }
        for (key, value) in self.insert_log.write().iter_mut() {
            if key.starts_with(&prefix) {
                rewrite(key, value)?;
                rewritten += 1;
            }
        }
        Ok(rewritten)
    }

    /// The keys of every staged image of a row of `table_name`, in the write set
    /// and the insert log, as [`Self::restage_table_rows`] visits them: what a
    /// schema statement must give a value before it writes anything.
    pub(crate) fn staged_image_keys(&self, table_name: &str) -> Vec<Vec<u8>> {
        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        let prefix = format!("data:{}:", table_name).into_bytes();
        let mut keys: Vec<Vec<u8>> = self
            .write_set
            .iter()
            .filter(|entry| entry.key().starts_with(&prefix) && entry.value().is_some())
            .map(|entry| entry.key().clone())
            .collect();
        keys.extend(
            self.insert_log
                .read()
                .iter()
                .filter(|(key, _)| key.starts_with(&prefix))
                .map(|(key, _)| key.clone()),
        );
        keys
    }

    /// True when this transaction's `COMMIT` is a bounded non-fsync write batch
    /// (`<= 16` staged rows, `sync_commit == false`, no logical-WAL fsync, no DDL,
    /// no branch overlay, no sync standby wait, no serializable read-set validation)
    /// that can safely execute inside `runtime_offload::WorkerWrite`.
    pub(crate) fn is_bounded_worker_commit(&self) -> bool {
        !self.sync_commit && self.is_bounded_commit_shape()
    }

    #[inline]
    pub(crate) fn had_commit_wal_activity(&self) -> bool {
        self.had_commit_wal.load(Ordering::Relaxed)
    }

    pub(crate) fn is_async_session_commit(&self) -> bool {
        (!self.sync_commit || (self.rocksdb_wal_enabled && self.group_committer.is_some()))
            && self.is_bounded_commit_shape()
    }

    fn is_bounded_commit_shape(&self) -> bool {
        !self.logical_wal_sync
            && !self.derive_wal_sync.load(Ordering::Relaxed)
            && self.rocksdb_wal_enabled
            && !self.is_sql_aborted()
            && !self.is_on_branch()
            && !self.has_pending_sst.load(Ordering::Acquire)
            && self.ddl_journal.get().is_none_or(|j| j.is_empty())
            && !self.has_serializable_txn.load(Ordering::Acquire)
            && self.deferred_parent_fk_checks.lock().is_empty()
            && super::replication_wait::barrier(&self.db).is_none()
            && {
                let ws_len = if self.write_set_nonempty.load(Ordering::Acquire) {
                    self.write_set.len()
                } else {
                    0
                };
                let delta_len = if self.has_staged_deltas.load(Ordering::Acquire) {
                    self.staged_deltas.lock().len()
                } else {
                    0
                };
                ws_len
                    .saturating_add(self.insert_log.read().len())
                    .saturating_add(delta_len)
                    <= 16
            }
    }

    pub fn set_serializable_registry(&mut self, registry: Arc<super::serializable::SerializableRegistry>) {
        self.serializable_registry = Some(registry);
    }

    pub fn attach_serializable(&self, ser: Option<Arc<super::serializable::SerializableTxn>>) {
        self.has_serializable_txn.store(ser.is_some(), Ordering::Release);
        *self.serializable_txn.lock() = ser;
    }

    pub fn has_any_writes(&self) -> bool {
        self.write_set_nonempty.load(Ordering::Acquire)
            || !self.insert_log.read().is_empty()
            || self.has_staged_deltas.load(Ordering::Acquire)
            || self.has_pending_sst.load(Ordering::Acquire)
    }

    /// True if `insert_log` or staged external `.sst` copies hold at least one staged `data:{table_name}:` insert.
    pub fn has_staged_inserts_for_table(&self, table_name: &str) -> bool {
        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
            if self
                .pending_sst_copies
                .read()
                .iter()
                .any(|sc| sc.table_name == table_name && sc.row_count > 0)
            {
                return true;
            }
        }
        let log = self.insert_log.read();
        if log.is_empty() {
            return false;
        }
        let mut prefix = Vec::with_capacity(6 + table_name.len());
        prefix.extend_from_slice(b"data:");
        prefix.extend_from_slice(table_name.as_bytes());
        prefix.push(b':');
        log.iter().any(|(k, _)| k.starts_with(&prefix))
    }

    #[allow(clippy::option_option)]
    pub fn staged_row_state(&self, table_name: &str, row_id: u64) -> Result<Option<Option<crate::Tuple>>> {
        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        let mut key = Vec::with_capacity(6 + table_name.len() + 20);
        key.extend_from_slice(b"data:");
        key.extend_from_slice(table_name.as_bytes());
        key.push(b':');
        let mut itoa_buf = itoa::Buffer::new();
        key.extend_from_slice(itoa_buf.format(row_id).as_bytes());
        if self.is_statement_view_query_read() {
            if let Some(prior) = self.stmt_shadow.lock().get(&key).cloned() {
                return match prior {
                    Some(Some(bytes)) => {
                        let mut tuple: crate::Tuple = bincode::deserialize(&bytes)
                            .map_err(|e| Error::storage(format!("Failed to deserialize staged tuple: {e}")))?;
                        tuple.row_id = Some(row_id);
                        Ok(Some(Some(tuple)))
                    }
                    Some(None) => Ok(Some(None)),
                    None => {
                        let mark = self.stmt_insert_log_mark.load(Ordering::Acquire);
                        let log = self.insert_log.read();
                        let capped = mark.min(log.len());
                        if let Some((_, bytes)) = log
                            .get(..capped)
                            .unwrap_or_default()
                            .iter()
                            .rev()
                            .find(|(k, _)| k == &key)
                        {
                            let mut tuple: crate::Tuple = bincode::deserialize(bytes).map_err(|e| {
                                Error::storage(format!("Failed to deserialize staged insert tuple: {e}"))
                            })?;
                            tuple.row_id = Some(row_id);
                            return Ok(Some(Some(tuple)));
                        }
                        Ok(None)
                    }
                };
            }
            if self.write_set_nonempty.load(Ordering::Acquire) {
                if let Some(entry) = self.write_set.get(&key) {
                    return match entry.value() {
                        Some(bytes) => {
                            let mut tuple: crate::Tuple = bincode::deserialize(bytes)
                                .map_err(|e| Error::storage(format!("Failed to deserialize staged tuple: {e}")))?;
                            tuple.row_id = Some(row_id);
                            Ok(Some(Some(tuple)))
                        }
                        None => Ok(Some(None)),
                    };
                }
            }
            let mark = self.stmt_insert_log_mark.load(Ordering::Acquire);
            let log = self.insert_log.read();
            let capped = mark.min(log.len());
            if let Some((_, bytes)) = log
                .get(..capped)
                .unwrap_or_default()
                .iter()
                .rev()
                .find(|(k, _)| k == &key)
            {
                let mut tuple: crate::Tuple = bincode::deserialize(bytes)
                    .map_err(|e| Error::storage(format!("Failed to deserialize staged insert tuple: {e}")))?;
                tuple.row_id = Some(row_id);
                return Ok(Some(Some(tuple)));
            }
            drop(log);
            if self.has_staged_deltas.load(Ordering::Acquire) {
                let deltas_cap = self.stmt_deltas_mark.load(Ordering::Acquire);
                if deltas_cap > 0 {
                    if let Some((col_idx, is_int4, net_delta, schema)) =
                        self.net_staged_delta_for_row_up_to(table_name, row_id, Some(deltas_cap))
                    {
                        if let Some(set) = &self.row_locks {
                            set.locks.mark_read_after_write_table(table_name);
                        }
                        let schema_gen = self.snapshot_generation();
                        if let Some(mut tuple) = self
                            .row_locks
                            .as_ref()
                            .and_then(|set| set.locks.peek_escrow_cached_tuple(table_name, row_id, schema_gen))
                        {
                            let _ = Self::apply_delta_to_tuple(&mut tuple, col_idx, is_int4, net_delta)?;
                            tuple.row_id = Some(row_id);
                            return Ok(Some(Some(tuple)));
                        }
                        if let Some(engine) = self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade) {
                            if let Some((mut tuple, _)) =
                                engine.get_row_by_id_for_write_with_raw(table_name, row_id, &schema)?
                            {
                                let _ = Self::apply_delta_to_tuple(&mut tuple, col_idx, is_int4, net_delta)?;
                                tuple.row_id = Some(row_id);
                                return Ok(Some(Some(tuple)));
                            }
                        } else if let Some(raw) = self.read_raw_decoded(&key)? {
                            let mut tuple: crate::Tuple = bincode::deserialize(&raw)
                                .map_err(|e| Error::storage(format!("Failed to deserialize committed tuple: {e}")))?;
                            self.shape_escrow_tuple_if_possible(table_name, &schema, &mut tuple)?;
                            let _ = Self::apply_delta_to_tuple(&mut tuple, col_idx, is_int4, net_delta)?;
                            tuple.row_id = Some(row_id);
                            return Ok(Some(Some(tuple)));
                        }
                    }
                }
            }
            return Ok(None);
        }
        {
            let cached = self.last_staged_tuple.lock();
            if let Some((cached_key, cached_tuple)) = cached.as_ref() {
                if cached_key == &key {
                    let mut tuple = cached_tuple.clone();
                    tuple.row_id = Some(row_id);
                    return Ok(Some(Some(tuple)));
                }
            }
        }
        if self.write_set_nonempty.load(Ordering::Acquire) {
            if let Some(entry) = self.write_set.get(&key) {
                return match entry.value() {
                    Some(bytes) => {
                        let mut tuple: crate::Tuple = super::row_format_v2::decode_row_auto(bytes)?;
                        tuple.row_id = Some(row_id);
                        Ok(Some(Some(tuple)))
                    }
                    None => Ok(Some(None)),
                };
            }
        }
        let log = self.insert_log.read();
        if !log.is_empty() {
            if let Some((_, bytes)) = log.iter().rev().find(|(k, _)| k == &key) {
                let mut tuple: crate::Tuple = super::row_format_v2::decode_row_auto(bytes)?;
                tuple.row_id = Some(row_id);
                return Ok(Some(Some(tuple)));
            }
        }
        drop(log);
        if self.has_staged_deltas.load(Ordering::Acquire) {
            if let Some((col_idx, is_int4, net_delta, schema)) =
                self.net_staged_delta_for_row_up_to(table_name, row_id, None)
            {
                let schema_gen = self.snapshot_generation();
                if let Some(mut tuple) = self
                    .row_locks
                    .as_ref()
                    .and_then(|set| set.locks.peek_escrow_cached_tuple(table_name, row_id, schema_gen))
                {
                    let _ = Self::apply_delta_to_tuple(&mut tuple, col_idx, is_int4, net_delta)?;
                    tuple.row_id = Some(row_id);
                    return Ok(Some(Some(tuple)));
                }
                if let Some(raw) = self.read_raw_decoded(&key)? {
                    let mut tuple: crate::Tuple = super::row_format_v2::decode_row_auto(&raw)?;
                    self.shape_escrow_tuple_if_possible(table_name, &schema, &mut tuple)?;
                    let _ = Self::apply_delta_to_tuple(&mut tuple, col_idx, is_int4, net_delta)?;
                    tuple.row_id = Some(row_id);
                    return Ok(Some(Some(tuple)));
                }
            }
        }
        Ok(None)
    }

    #[inline]
    fn shape_escrow_tuple_if_possible(
        &self,
        table_name: &str,
        schema: &crate::Schema,
        tuple: &mut crate::Tuple,
    ) -> Result<()> {
        if tuple.values.len() != schema.columns.len() {
            if let Some(engine) = self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade) {
                engine.shape_row(table_name, schema.columns.len(), tuple)?;
            }
        }
        Ok(())
    }

    /// True if `dirty_tracker` records row-level history (`write_set` mode required).
    #[inline]
    pub(crate) fn records_dirty_history(&self) -> bool {
        self.dirty_tracker
            .as_ref()
            .is_some_and(|tracker| tracker.records_history())
    }

    /// True if this transaction already has a write-set or insert-log entry for `(table_name, row_id)`.
    #[inline]
    pub(crate) fn has_write_set_or_insert_for_row(&self, table_name: &str, row_id: u64) -> bool {
        let ws = self.write_set_nonempty.load(Ordering::Acquire);
        let log = self.insert_log.read();
        if !ws && log.is_empty() {
            return false;
        }
        let key = escrow_data_key(table_name, row_id);
        if ws && self.write_set.contains_key(&key) {
            return true;
        }
        !log.is_empty() && log.iter().any(|(k, _)| k == &key)
    }

    /// True if this transaction currently holds an uncommitted escrow delta for `(table_name, row_id)`.
    #[inline]
    pub(crate) fn has_staged_delta_for_row(&self, table_name: &str, row_id: u64) -> bool {
        self.has_staged_deltas.load(Ordering::Acquire)
            && self
                .staged_deltas
                .lock()
                .iter()
                .any(|d| d.row_id == row_id && d.table_name == table_name)
    }

    /// True if this transaction currently holds any uncommitted escrow delta for `table_name`.
    #[inline]
    pub(crate) fn has_staged_delta_for_table(&self, table_name: &str) -> bool {
        self.has_staged_deltas.load(Ordering::Acquire)
            && self.staged_deltas.lock().iter().any(|d| d.table_name == table_name)
    }

    /// Upgrade all escrow claims on `table_name` into regular exclusive `RowLock` + `write_set` entries.
    pub(crate) fn promote_escrow_for_table(&self, table_name: &str) -> Result<()> {
        if !self.has_staged_deltas.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut row_ids: Vec<u64> = {
            let deltas = self.staged_deltas.lock();
            deltas
                .iter()
                .filter(|d| d.table_name == table_name)
                .map(|d| d.row_id)
                .collect()
        };
        row_ids.sort_unstable();
        row_ids.dedup();
        for row_id in row_ids {
            self.promote_escrow_for_row(table_name, row_id)?;
        }
        Ok(())
    }

    /// Append a commutative arithmetic claim under O'Neil's Escrow protocol.
    pub(crate) fn stage_escrow_delta(&self, delta: StagedEscrowDelta) -> Result<()> {
        let state = TransactionState::from_u8(self.state.load(Ordering::Acquire));
        if state != TransactionState::Active {
            return Err(Error::transaction("Transaction is not active"));
        }
        if self.read_only_mode.load(Ordering::Relaxed) {
            return Err(Error::read_only_sql_transaction("write"));
        }
        self.ensure_staged_table_shared(&delta.table_name)?;
        if let Some(ref tracker) = self.dirty_tracker {
            tracker.mark_dirty_fast();
        }
        if let Some(gate) = &self.write_census {
            gate.note_write();
            if !self.written_tables.contains(&delta.table_name) {
                gate.note_table_write(&delta.table_name);
                self.written_tables.insert(delta.table_name.clone());
            }
        } else if !self.written_tables.contains(&delta.table_name) {
            self.written_tables.insert(delta.table_name.clone());
        }
        self.staged_deltas.lock().push(delta);
        self.has_staged_deltas.store(true, Ordering::Release);
        Ok(())
    }

    fn restore_staged_deltas_to(&self, target_len: usize) {
        let mut deltas = self.staged_deltas.lock();
        if deltas.len() <= target_len {
            self.has_staged_deltas.store(!deltas.is_empty(), Ordering::Release);
            return;
        }
        let popped = deltas.split_off(target_len);
        self.has_staged_deltas.store(!deltas.is_empty(), Ordering::Release);
        if let Some(set) = &self.row_locks {
            for d in popped {
                let remove_owner = !deltas
                    .iter()
                    .any(|kept| kept.row_id == d.row_id && kept.table_name == d.table_name);
                set.locks.release_escrow_claim(
                    self.transaction_id,
                    super::row_locks::RowKey::new(&d.table_name, d.row_id),
                    d.pos_added,
                    d.neg_added,
                    remove_owner,
                );
            }
        }
    }

    /// Release all held escrow claims and unsettled commit slots (idempotent).
    fn release_all_escrow_state(&self) {
        let deltas = {
            let mut guard = self.staged_deltas.lock();
            self.has_staged_deltas.store(false, Ordering::Release);
            std::mem::take(&mut *guard)
        };
        let commits = std::mem::take(&mut *self.escrow_commits.lock());
        let Some(set) = &self.row_locks else {
            return;
        };
        for d in deltas {
            set.locks.release_escrow_claim(
                self.transaction_id,
                super::row_locks::RowKey::new(&d.table_name, d.row_id),
                d.pos_added,
                d.neg_added,
                true,
            );
        }
        for mc in commits {
            set.locks
                .finish_escrow_commit(self.transaction_id, mc.key, mc.pos_added, mc.neg_added, None);
        }
    }

    #[inline]
    pub(crate) fn has_staged_deltas(&self) -> bool {
        self.has_staged_deltas.load(Ordering::Acquire)
    }

    #[allow(clippy::type_complexity)]
    pub(crate) fn net_staged_delta_for_row_up_to(
        &self,
        table_name: &str,
        row_id: u64,
        cap: Option<usize>,
    ) -> Option<(usize, bool, i128, Arc<crate::Schema>)> {
        let deltas = self.staged_deltas.lock();
        let slice = match cap {
            Some(c) => deltas.get(..c.min(deltas.len())).unwrap_or_default(),
            None => deltas.as_slice(),
        };
        let mut net: i128 = 0;
        let mut meta: Option<(usize, bool, Arc<crate::Schema>)> = None;
        for d in slice {
            if d.row_id == row_id && d.table_name == table_name {
                net += i128::from(d.delta);
                if meta.is_none() {
                    meta = Some((d.col_idx, d.is_int4, Arc::clone(&d.schema)));
                }
            }
        }
        meta.map(|(col_idx, is_int4, schema)| (col_idx, is_int4, net, schema))
    }

    pub(crate) fn apply_delta_to_tuple(
        tuple: &mut crate::Tuple,
        col_idx: usize,
        is_int4: bool,
        net_delta: i128,
    ) -> Result<i64> {
        let slot = tuple
            .values
            .get_mut(col_idx)
            .ok_or_else(|| Error::storage("escrow column index out of bounds"))?;
        match slot {
            crate::Value::Null => Err(Error::storage("escrow target column is null")),
            crate::Value::Int4(v) if is_int4 => {
                let next = i128::from(*v)
                    .checked_add(net_delta)
                    .and_then(|n| i32::try_from(n).ok())
                    .ok_or_else(|| Error::sql_state("22003", "integer out of range"))?;
                *v = next;
                Ok(i64::from(next))
            }
            crate::Value::Int8(v) if !is_int4 => {
                let next = i128::from(*v)
                    .checked_add(net_delta)
                    .and_then(|n| i64::try_from(n).ok())
                    .ok_or_else(|| Error::sql_state("22003", "integer out of range"))?;
                *v = next;
                Ok(next)
            }
            _ => Err(Error::storage("escrow target column type mismatch")),
        }
    }

    fn read_escrow_staged_value(&self, key: &Key, cap: Option<usize>) -> Result<StagedValue> {
        if !self.has_staged_deltas.load(Ordering::Acquire) {
            return Ok(StagedValue::Nothing);
        }
        let Some((lvl, table, row_id)) = parse_txn_row_key(key) else {
            return Ok(StagedValue::Nothing);
        };
        if lvl != super::table_locks::MAIN_LEVEL || self.is_row_masked_by_ddl(table, row_id) {
            return Ok(StagedValue::Nothing);
        }
        let Some((col_idx, is_int4, net_delta, schema)) = self.net_staged_delta_for_row_up_to(table, row_id, cap)
        else {
            return Ok(StagedValue::Nothing);
        };
        if let Some(set) = &self.row_locks {
            set.locks.mark_read_after_write_table(table);
        }
        let (mut tuple, was_v2) = if let Some(engine) = self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade) {
            let Some((t, raw)) = engine.get_row_by_id_for_write_with_raw(table, row_id, &schema)? else {
                return Ok(StagedValue::Nothing);
            };
            (t, super::row_format_v2::is_v2_row(&raw))
        } else {
            let Some(raw) = self.read_raw_decoded(key)? else {
                return Ok(StagedValue::Nothing);
            };
            let was_v2 = super::row_format_v2::is_v2_row(&raw);
            let mut t: crate::Tuple = super::row_format_v2::decode_row_auto(&raw)?;
            self.shape_escrow_tuple_if_possible(table, &schema, &mut t)?;
            (t, was_v2)
        };
        tuple.row_id = None;
        tuple.branch_id = None;
        let _ = Self::apply_delta_to_tuple(&mut tuple, col_idx, is_int4, net_delta)?;
        let encoded = super::row_format_v2::encode_row_for_storage(&tuple, was_v2)?;
        Ok(StagedValue::Put(encoded))
    }

    /// Upgrade any escrow claims on `(table_name, row_id)` into a regular exclusive `RowLock` + `write_set` entry.
    pub(crate) fn promote_escrow_for_row(&self, table_name: &str, row_id: u64) -> Result<()> {
        if !self.has_staged_deltas.load(Ordering::Acquire) {
            return Ok(());
        }
        let matching_schema = {
            let deltas = self.staged_deltas.lock();
            deltas
                .iter()
                .find(|d| d.row_id == row_id && d.table_name == table_name)
                .map(|d| Arc::clone(&d.schema))
        };
        let Some(schema) = matching_schema else {
            return Ok(());
        };
        let Some(set) = &self.row_locks else {
            return Ok(());
        };
        let state = TransactionState::from_u8(self.state.load(Ordering::Acquire));
        if state != TransactionState::Active {
            return Err(Error::transaction("Transaction is not active"));
        }
        if self.read_only_mode.load(Ordering::Relaxed) {
            return Err(Error::read_only_sql_transaction("write"));
        }
        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        let key = escrow_data_key(table_name, row_id);
        self.enroll_staged_key(&key)?;

        let lock_guard = set.locks.lock_for_escrow_promotion(
            self.transaction_id,
            table_name,
            row_id,
            set.table_locks.row_lock_bounds(),
        )?;

        let loaded = if let Some(engine) = self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade) {
            engine.get_row_by_id_for_write_with_raw(table_name, row_id, &schema)?
        } else {
            match self.read_raw_decoded(&key)? {
                Some(raw) => {
                    let mut tuple: Tuple = super::row_format_v2::decode_row_auto(&raw)?;
                    self.shape_escrow_tuple_if_possible(table_name, &schema, &mut tuple)?;
                    tuple.row_id = Some(row_id);
                    Some((tuple, raw))
                }
                None => None,
            }
        };

        let mut deltas = self.staged_deltas.lock();
        let mut total_delta: i128 = 0;
        let mut col_info: Option<(usize, bool)> = None;
        for d in deltas
            .iter()
            .filter(|d| d.row_id == row_id && d.table_name == table_name)
        {
            total_delta += i128::from(d.delta);
            col_info = Some((d.col_idx, d.is_int4));
        }

        let row_key = super::row_locks::RowKey::new(table_name, row_id);
        let Some((base_tuple, raw_pre)) = loaded else {
            let has_implicit = self.has_implicit_savepoint();
            let mut sp_stack = self.savepoints.write();
            let mut implicit_guard = has_implicit.then(|| self.implicit_savepoint.lock());
            let mut first_pre_sp = sp_stack
                .iter()
                .filter(|sp| {
                    let cap = sp.snapshot.staged_deltas_len.min(deltas.len());
                    deltas
                        .get(..cap)
                        .unwrap_or_default()
                        .iter()
                        .any(|d| d.row_id == row_id && d.table_name == table_name)
                })
                .map(|sp| sp.snapshot.row_locks_len)
                .min();
            if let Some(Some(snap)) = implicit_guard.as_ref().map(|g| g.as_ref()) {
                let cap = snap.staged_deltas_len.min(deltas.len());
                if deltas
                    .get(..cap)
                    .unwrap_or_default()
                    .iter()
                    .any(|d| d.row_id == row_id && d.table_name == table_name)
                {
                    first_pre_sp = Some(first_pre_sp.map_or(snap.row_locks_len, |m| m.min(snap.row_locks_len)));
                }
            }
            let inserted_row_lock = {
                let mut held = self.held_rows.lock();
                if lock_guard.needs_held_rows_entry() && !held.contains(&row_key) {
                    if let Some(pos) = first_pre_sp {
                        let insert_idx = pos.min(held.len());
                        held.insert(insert_idx, row_key);
                    } else {
                        held.push(row_key);
                    }
                    true
                } else {
                    false
                }
            };
            for sp in sp_stack.iter_mut() {
                let cap = sp.snapshot.staged_deltas_len.min(deltas.len());
                let count_before = deltas
                    .get(..cap)
                    .unwrap_or_default()
                    .iter()
                    .filter(|d| d.row_id == row_id && d.table_name == table_name)
                    .count();
                if count_before > 0 {
                    if inserted_row_lock {
                        sp.snapshot.row_locks_len += 1;
                    }
                    if !sp.snapshot.non_escrow_tables.iter().any(|t| t == table_name) {
                        sp.snapshot.non_escrow_tables.push(table_name.to_string());
                    }
                }
                sp.snapshot.staged_deltas_len = cap.saturating_sub(count_before);
            }
            if let Some(ref mut guard) = implicit_guard {
                if let Some(ref mut snap) = **guard {
                    let cap = snap.staged_deltas_len.min(deltas.len());
                    let count_before = deltas
                        .get(..cap)
                        .unwrap_or_default()
                        .iter()
                        .filter(|d| d.row_id == row_id && d.table_name == table_name)
                        .count();
                    if count_before > 0 {
                        if inserted_row_lock {
                            snap.row_locks_len += 1;
                        }
                        if !snap.non_escrow_tables.iter().any(|t| t == table_name) {
                            snap.non_escrow_tables.push(table_name.to_string());
                        }
                    }
                    snap.staged_deltas_len = cap.saturating_sub(count_before);
                }
            }
            if self.stmt_view_active.load(Ordering::Acquire) {
                let stmt_cap = self.stmt_deltas_mark.load(Ordering::Acquire).min(deltas.len());
                let stmt_removed = deltas
                    .get(..stmt_cap)
                    .unwrap_or_default()
                    .iter()
                    .filter(|d| d.row_id == row_id && d.table_name == table_name)
                    .count();
                self.stmt_deltas_mark
                    .store(stmt_cap.saturating_sub(stmt_removed), Ordering::Release);
            }
            deltas.retain(|d| !(d.row_id == row_id && d.table_name == table_name));
            self.has_staged_deltas.store(!deltas.is_empty(), Ordering::Release);
            lock_guard.commit();
            return Ok(());
        };

        let (col_idx, is_int4) = col_info.ok_or_else(|| Error::storage("missing escrow delta metadata"))?;

        let mut final_tuple = base_tuple.clone();
        final_tuple.row_id = None;
        final_tuple.branch_id = None;
        let _ = Self::apply_delta_to_tuple(&mut final_tuple, col_idx, is_int4, total_delta)?;
        let final_bytes =
            bincode::serialize(&final_tuple).map_err(|e| Error::storage(format!("Failed to serialize tuple: {e}")))?;

        let encode_sp_bytes = |cap: usize| -> Result<Option<Vec<u8>>> {
            let pre_slice = deltas.get(..cap).unwrap_or_default();
            let mut count_before = 0usize;
            let mut delta_before: i128 = 0;
            for d in pre_slice
                .iter()
                .filter(|d| d.row_id == row_id && d.table_name == table_name)
            {
                count_before += 1;
                delta_before += i128::from(d.delta);
            }
            if count_before > 0 {
                let mut sp_tuple = base_tuple.clone();
                sp_tuple.row_id = None;
                sp_tuple.branch_id = None;
                let _ = Self::apply_delta_to_tuple(&mut sp_tuple, col_idx, is_int4, delta_before)?;
                let sp_bytes = bincode::serialize(&sp_tuple)
                    .map_err(|e| Error::storage(format!("Failed to serialize tuple: {e}")))?;
                Ok(Some(sp_bytes))
            } else {
                Ok(None)
            }
        };

        let (sp_bytes_list, implicit_sp_bytes) = {
            let has_implicit = self.has_implicit_savepoint();
            let sp_stack = self.savepoints.read();
            let implicit_guard = has_implicit.then(|| self.implicit_savepoint.lock());
            let mut list = Vec::with_capacity(sp_stack.len());
            for sp in sp_stack.iter() {
                let cap = sp.snapshot.staged_deltas_len.min(deltas.len());
                list.push(encode_sp_bytes(cap)?);
            }
            let implicit_bytes = if let Some(Some(snap)) = implicit_guard.as_ref().map(|g| g.as_ref()) {
                let cap = snap.staged_deltas_len.min(deltas.len());
                encode_sp_bytes(cap)?
            } else {
                None
            };
            (list, implicit_bytes)
        };
        drop(deltas);

        self.put_promoted_escrow_with_tuple(key.clone(), final_bytes, final_tuple)?;

        if self.key_manager.is_none() {
            self.record_pre_image_if_absent(key.clone(), raw_pre);
        }

        let mut deltas = self.staged_deltas.lock();
        {
            let has_implicit = self.has_implicit_savepoint();
            let mut sp_stack = self.savepoints.write();
            let mut implicit_guard = has_implicit.then(|| self.implicit_savepoint.lock());
            let mut first_pre_sp: Option<usize> = None;
            let mut promoted_sp_counts = Vec::with_capacity(sp_stack.len());
            for (sp, sp_bytes_opt) in sp_stack.iter_mut().zip(sp_bytes_list) {
                let cap = sp.snapshot.staged_deltas_len.min(deltas.len());
                let count_before = deltas
                    .get(..cap)
                    .unwrap_or_default()
                    .iter()
                    .filter(|d| d.row_id == row_id && d.table_name == table_name)
                    .count();
                if let Some(sp_bytes) = sp_bytes_opt {
                    first_pre_sp =
                        Some(first_pre_sp.map_or(sp.snapshot.row_locks_len, |m| m.min(sp.snapshot.row_locks_len)));
                    if let Some((_, val)) = sp.snapshot.write_set.iter_mut().find(|(k, _)| k == &key) {
                        *val = Some(sp_bytes);
                    } else {
                        sp.snapshot.write_set.push((key.clone(), Some(sp_bytes)));
                    }
                }
                sp.snapshot.staged_deltas_len = cap.saturating_sub(count_before);
                promoted_sp_counts.push(count_before > 0);
            }
            let mut implicit_had_pre = false;
            if let Some(ref mut guard) = implicit_guard {
                if let Some(ref mut snap) = **guard {
                    let cap = snap.staged_deltas_len.min(deltas.len());
                    let count_before = deltas
                        .get(..cap)
                        .unwrap_or_default()
                        .iter()
                        .filter(|d| d.row_id == row_id && d.table_name == table_name)
                        .count();
                    if let Some(sp_bytes) = implicit_sp_bytes {
                        first_pre_sp = Some(first_pre_sp.map_or(snap.row_locks_len, |m| m.min(snap.row_locks_len)));
                        if let Some((_, val)) = snap.write_set.iter_mut().find(|(k, _)| k == &key) {
                            *val = Some(sp_bytes);
                        } else {
                            snap.write_set.push((key.clone(), Some(sp_bytes)));
                        }
                    }
                    snap.staged_deltas_len = cap.saturating_sub(count_before);
                    implicit_had_pre = count_before > 0;
                }
            }
            let inserted_row_lock = {
                let mut held = self.held_rows.lock();
                if lock_guard.needs_held_rows_entry() && !held.contains(&row_key) {
                    if let Some(pos) = first_pre_sp {
                        let insert_idx = pos.min(held.len());
                        held.insert(insert_idx, row_key);
                    } else {
                        held.push(row_key);
                    }
                    true
                } else {
                    false
                }
            };
            for (sp, had_pre) in sp_stack.iter_mut().zip(promoted_sp_counts) {
                if had_pre {
                    if inserted_row_lock {
                        sp.snapshot.row_locks_len += 1;
                    }
                    if !sp.snapshot.non_escrow_tables.iter().any(|t| t == table_name) {
                        sp.snapshot.non_escrow_tables.push(table_name.to_string());
                    }
                }
            }
            if implicit_had_pre {
                if let Some(ref mut guard) = implicit_guard {
                    if let Some(ref mut snap) = **guard {
                        if inserted_row_lock {
                            snap.row_locks_len += 1;
                        }
                        if !snap.non_escrow_tables.iter().any(|t| t == table_name) {
                            snap.non_escrow_tables.push(table_name.to_string());
                        }
                    }
                }
            }
        }

        if self.stmt_view_active.load(Ordering::Acquire) {
            let stmt_cap = self.stmt_deltas_mark.load(Ordering::Acquire).min(deltas.len());
            let stmt_removed = deltas
                .get(..stmt_cap)
                .unwrap_or_default()
                .iter()
                .filter(|d| d.row_id == row_id && d.table_name == table_name)
                .count();
            self.stmt_deltas_mark
                .store(stmt_cap.saturating_sub(stmt_removed), Ordering::Release);
        }

        deltas.retain(|d| !(d.row_id == row_id && d.table_name == table_name));
        self.has_staged_deltas.store(!deltas.is_empty(), Ordering::Release);
        lock_guard.commit();
        Ok(())
    }

    fn check_staged_bytes_for_put(&self, key: &[u8], added: usize) -> Result<()> {
        let key_len = key.len();
        let replaced = self
            .write_set
            .get(key)
            .map_or(0, |old| key_len + old.value().as_ref().map_or(0, |v| v.len()));
        let current = self.staged_bytes.load(Ordering::Relaxed);
        let projected = if added >= replaced {
            current.saturating_add(added - replaced)
        } else {
            current.saturating_sub(replaced - added)
        };
        let limit = self.gate.write_group_ceiling();
        if projected.saturating_mul(MAX_GROUP_COPIES) <= limit {
            return Ok(());
        }
        let copies = self.write_group_copies();
        if projected.saturating_mul(copies) <= limit {
            return Ok(());
        }
        let (mut data, mut other) = self.measure_staged_bytes();
        if key.starts_with(b"data:") {
            data = if added >= replaced {
                data.saturating_add(added - replaced)
            } else {
                data.saturating_sub(replaced - added)
            };
        } else {
            other = if added >= replaced {
                other.saturating_add(added - replaced)
            } else {
                other.saturating_sub(replaced - added)
            };
        }
        let estimate = data.saturating_mul(copies).saturating_add(other);
        if estimate > limit {
            return Err(Error::write_group_too_large(estimate, limit));
        }
        Ok(())
    }

    fn put_promoted_escrow_with_tuple(&self, key: Key, value: Vec<u8>, tuple: crate::Tuple) -> Result<()> {
        let state = TransactionState::from_u8(self.state.load(Ordering::Acquire));
        if state != TransactionState::Active {
            return Err(Error::transaction("Transaction is not active"));
        }
        if self.read_only_mode.load(Ordering::Relaxed) {
            return Err(Error::read_only_sql_transaction("write"));
        }
        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        self.enroll_staged_key(&key)?;
        let key_len = key.len();
        let added = key_len + value.len();
        self.check_staged_bytes_for_put(&key, added)?;

        if let Some(ref lock_mgr) = self.lock_manager {
            let lock_guard = match std::str::from_utf8(&key) {
                Ok(key_str) => lock_mgr.acquire_lock(key_str, self.transaction_id, LockType::Write)?,
                Err(_) => {
                    let key_str = String::from_utf8_lossy(&key);
                    lock_mgr.acquire_lock(&key_str, self.transaction_id, LockType::Write)?
                }
            };
            self.acquired_locks.write().push(lock_guard);
        }

        if let Some(ref tracker) = self.dirty_tracker {
            const DATA_PREFIX: &[u8] = b"data:";
            if key.starts_with(DATA_PREFIX) {
                if !tracker.records_history() {
                    tracker.mark_dirty_fast();
                } else if let Ok(key_str) = std::str::from_utf8(&key) {
                    let rest = &key_str[5..];
                    if let Some(colon_pos) = rest.find(':') {
                        let table_name = &rest[..colon_pos];
                        let row_key = &rest[colon_pos + 1..];
                        let _ = tracker.track_insert(table_name, row_key, &value);
                    }
                }
            }
        }

        self.note_written_key(&key, StagedKey::Value)?;
        self.invalidate_last_staged_tuple(&key);
        self.record_stmt_shadow(&key)?;

        let key_copy = key.clone();
        let had_nonempty = self.write_set_nonempty.swap(true, Ordering::AcqRel);
        let prev_entry = self.write_set.insert(key.clone(), Some(value));
        let replaced = prev_entry
            .as_ref()
            .map_or(0, |old| key_len + old.as_ref().map_or(0, |old| old.len()));
        if let Err(err) = self.note_staged_bytes(added, replaced) {
            match prev_entry {
                Some(old) => {
                    self.write_set.insert(key, old);
                }
                None => {
                    self.write_set.remove(&key);
                }
            }
            if !had_nonempty {
                self.write_set_nonempty
                    .store(!self.write_set.is_empty(), Ordering::Release);
            }
            return Err(err);
        }
        *self.last_staged_tuple.lock() = Some((key_copy, tuple));
        Ok(())
    }

    fn put_escrow_committed_row(&self, key: Key, value: Vec<u8>) -> Result<()> {
        let state = TransactionState::from_u8(self.state.load(Ordering::Acquire));
        if state != TransactionState::Active {
            return Err(Error::transaction("Transaction is not active"));
        }
        if self.read_only_mode.load(Ordering::Relaxed) {
            return Err(Error::read_only_sql_transaction("write"));
        }
        self.enroll_staged_key(&key)?;
        self.invalidate_last_staged_tuple(&key);
        if let Some(ref lock_mgr) = self.lock_manager {
            let lock_guard = match std::str::from_utf8(&key) {
                Ok(key_str) => lock_mgr.acquire_lock(key_str, self.transaction_id, LockType::Write)?,
                Err(_) => {
                    let key_str = String::from_utf8_lossy(&key);
                    lock_mgr.acquire_lock(&key_str, self.transaction_id, LockType::Write)?
                }
            };
            self.acquired_locks.write().push(lock_guard);
        }
        if let Some(ref tracker) = self.dirty_tracker {
            tracker.mark_dirty_fast();
        }
        self.note_written_key_with_mode(&key, StagedKey::Value, true)?;
        let key_len = key.len();
        let added = key_len + value.len();
        self.write_set_nonempty.store(true, Ordering::Release);
        let replaced = self
            .write_set
            .insert(key, Some(value))
            .map_or(0, |old| key_len + old.map_or(0, |old| old.len()));
        self.note_staged_bytes(added, replaced)
    }

    /// Materialize all staged O'Neil Escrow deltas into regular `write_set` entries
    /// before taking `commit_ts` and building the commit `WriteBatch`.
    fn take_coalesced_escrow_items(&self) -> Vec<CoalescedEscrowItem> {
        let mut raw_deltas = {
            let mut guard = self.staged_deltas.lock();
            if guard.is_empty() {
                self.has_staged_deltas.store(false, Ordering::Release);
                return Vec::new();
            }
            let mut out = Vec::with_capacity(guard.len());
            out.append(&mut *guard);
            self.has_staged_deltas.store(false, Ordering::Release);
            out
        };
        raw_deltas.sort_by(|a, b| (a.table_name.as_str(), a.row_id).cmp(&(b.table_name.as_str(), b.row_id)));

        let mut coalesced: Vec<CoalescedEscrowItem> = Vec::with_capacity(raw_deltas.len());
        for d in raw_deltas {
            if let Some(last) = coalesced
                .last_mut()
                .filter(|last| last.row_id == d.row_id && last.table_name == d.table_name)
            {
                last.net_delta += i128::from(d.delta);
                last.pos_added += d.pos_added;
                last.neg_added += d.neg_added;
                last.schema = d.schema;
                last.schema_gen = d.schema_gen;
            } else {
                coalesced.push(CoalescedEscrowItem {
                    table_name: d.table_name,
                    schema: d.schema,
                    row_id: d.row_id,
                    col_idx: d.col_idx,
                    is_int4: d.is_int4,
                    net_delta: i128::from(d.delta),
                    pos_added: d.pos_added,
                    neg_added: d.neg_added,
                    schema_gen: d.schema_gen,
                    affected_manual_indexes: d.affected_manual_indexes,
                });
            }
        }
        coalesced
    }

    pub(crate) fn can_defer_escrow_to_combiner(&self) -> bool {
        self.can_defer_escrow_to_combiner_with_engine(None)
    }

    pub(crate) fn can_defer_escrow_to_combiner_with_engine(
        &self,
        engine_hint: Option<&Arc<super::engine::StorageEngine>>,
    ) -> bool {
        if !self.has_staged_deltas.load(Ordering::Acquire) {
            return false;
        }
        let group_fsync = self.sync_commit && self.rocksdb_wal_enabled && self.group_committer.is_some();
        let shard_blocks_escrow = self.gate.shard_state().is_some_and(|st| {
            st.is_sharded_node() && {
                let guard = self.noted_shard_writes.lock();
                guard.as_ref().is_some_and(|n| {
                    !n.reference_tables.is_empty()
                        || self.gate.shard_dirty_active()
                        || st.verify_write_groups.load(Ordering::Relaxed)
                        || {
                            let v = st.map.load();
                            v.version == 0 || !v.confirmed || v.generation != n.first_generation
                        }
                })
            }
        });
        if (self.sync_commit && !group_fsync)
            || self.logical_wal_sync
            || self.derive_wal_sync.load(Ordering::Acquire)
            || !self.rocksdb_wal_enabled
            || self.key_manager.is_some()
            || self.conflict_validation
            || self.has_serializable_txn.load(Ordering::Acquire)
            || self
                .conflict_registry
                .as_ref()
                .is_some_and(|r| r.has_validating_transactions())
            || self.ddl_journal.get().is_some_and(|j| !j.is_empty())
            || shard_blocks_escrow
            || self.row_locks.is_none()
            || !self.gate.can_accept_cohort_escrow()
        {
            return false;
        }
        let upgraded;
        let engine = match engine_hint {
            Some(e) => e,
            None => {
                let Some(e) = self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade) else {
                    return false;
                };
                upgraded = e;
                &upgraded
            }
        };
        let has_mv = engine.should_track_mv_deltas();
        let has_rt = engine.commit_bus().has_any_listeners();
        let has_tcdc = engine.has_active_tenant_cdc();
        if !has_mv && !has_rt && !has_tcdc {
            return true;
        }
        !self.staged_deltas.lock().iter().any(|d| {
            (has_mv && engine.should_track_mv_deltas_for_table(&d.table_name))
                || (has_rt && engine.commit_bus().has_table_subscribers(&d.table_name))
                || (has_tcdc && engine.should_track_tenant_cdc_for_table(&d.table_name))
        })
    }

    fn drain_escrow_to_cohort_ticket(
        &self,
        commit_ts: u64,
        derive_dml_wal: bool,
        wal: Option<Arc<RwLock<WriteAheadLog>>>,
        engine_hint: Option<&Arc<super::engine::StorageEngine>>,
    ) -> Option<(CohortEscrowTicket, Vec<String>)> {
        let row_locks = self.row_locks.as_ref()?;
        let engine = match engine_hint {
            Some(e) => Arc::clone(e),
            None => self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade)?,
        };
        let items = self.take_coalesced_escrow_items();
        if items.is_empty() {
            return None;
        }
        let mut tables: Vec<String> = Vec::with_capacity(items.len().min(4));
        for i in &items {
            if !tables.iter().any(|t| t == &i.table_name) {
                tables.push(i.table_name.clone());
            }
        }
        Some((
            CohortEscrowTicket {
                txn_id: self.transaction_id,
                commit_ts,
                versioning_enabled: self.versioning_enabled,
                derive_dml_wal,
                wal,
                locks: Arc::clone(&row_locks.locks),
                table_locks: Arc::clone(&row_locks.table_locks),
                snapshot_manager: Arc::clone(&self.snapshot_manager),
                engine,
                items,
                settled: false,
            },
            tables,
        ))
    }

    pub(crate) fn materialize_all_escrow_for_commit(&self) -> Result<()> {
        if !self.has_staged_deltas.load(Ordering::Acquire) {
            return Ok(());
        }
        let coalesced = self.take_coalesced_escrow_items();
        if coalesced.is_empty() {
            return Ok(());
        }

        let Some(set) = &self.row_locks else {
            return Err(Error::storage("row locks unavailable for escrow commit"));
        };
        let engine_opt = self.engine_weak.as_ref().and_then(std::sync::Weak::upgrade);
        let bounds = set.table_locks.row_lock_bounds();
        let mut iter = coalesced.into_iter();
        while let Some(item) = iter.next() {
            let row_key = super::row_locks::RowKey::new(&item.table_name, item.row_id);
            let expected_epoch = set.locks.non_escrow_table_epoch(&item.table_name);
            let cached = match set.locks.acquire_escrow_commit(
                self.transaction_id,
                row_key,
                &item.table_name,
                item.row_id,
                expected_epoch,
                item.schema_gen,
                bounds,
            ) {
                Ok(c) => c,
                Err(e) => {
                    set.locks
                        .release_escrow_claim(self.transaction_id, row_key, item.pos_added, item.neg_added, true);
                    for rem in iter {
                        set.locks.release_escrow_claim(
                            self.transaction_id,
                            super::row_locks::RowKey::new(&rem.table_name, rem.row_id),
                            rem.pos_added,
                            rem.neg_added,
                            true,
                        );
                    }
                    self.release_all_escrow_state();
                    return Err(e);
                }
            };

            let step_res: Result<()> = (|| {
                if self.is_row_masked_by_ddl(&item.table_name, item.row_id)
                    || self
                        .ddl_journal
                        .get()
                        .is_some_and(|j| j.check_readable_and_hidden_row_ceiling(&item.table_name).is_err())
                {
                    set.locks
                        .finish_escrow_commit(self.transaction_id, row_key, item.pos_added, item.neg_added, None);
                    return Ok(());
                }
                let data_key = escrow_data_key(&item.table_name, item.row_id);
                let loaded = if let Some(cached) = cached.filter(|_| self.key_manager.is_none()) {
                    let mut t = match cached.tuple {
                        Some(tup) => (*tup).clone(),
                        None => super::row_format_v2::decode_row_auto(&cached.raw_bytes)?,
                    };
                    if let Some(slot) = t.values.get_mut(cached.col_idx) {
                        *slot = if cached.is_int4 {
                            crate::Value::Int4(cached.committed_val as i32)
                        } else {
                            crate::Value::Int8(cached.committed_val)
                        };
                    }
                    Some((t, (*cached.raw_bytes).clone()))
                } else if let Some(ref engine) = engine_opt {
                    engine.get_row_by_id_for_write_with_raw(&item.table_name, item.row_id, &item.schema)?
                } else {
                    match self.read_raw_decoded(&data_key)? {
                        Some(raw) => {
                            let mut tuple: crate::Tuple = super::row_format_v2::decode_row_auto(&raw)?;
                            self.shape_escrow_tuple_if_possible(&item.table_name, &item.schema, &mut tuple)?;
                            Some((tuple, raw))
                        }
                        None => None,
                    }
                };

                let Some((mut tuple, raw_pre)) = loaded else {
                    set.locks
                        .finish_escrow_commit(self.transaction_id, row_key, item.pos_added, item.neg_added, None);
                    return Ok(());
                };

                let smfi_tracked = engine_opt
                    .as_ref()
                    .is_some_and(|e| e.implicit_smfi().has_table(&item.table_name));
                let has_non_escrow_for_table = self.non_escrow_tables.lock().iter().any(|t| t == &item.table_name);
                if (self.versioning_enabled || (smfi_tracked && has_non_escrow_for_table)) && self.key_manager.is_none()
                {
                    self.record_pre_image_if_absent(data_key.clone(), raw_pre);
                }
                let old_col_val = if item.affected_manual_indexes.is_empty() {
                    None
                } else {
                    tuple.values.get(item.col_idx).cloned()
                };
                let old_scalar_val = if smfi_tracked || !item.affected_manual_indexes.is_empty() {
                    match old_col_val.as_ref().or_else(|| tuple.values.get(item.col_idx)) {
                        Some(crate::Value::Int2(v)) => Some(i64::from(*v)),
                        Some(crate::Value::Int4(v)) => Some(i64::from(*v)),
                        Some(crate::Value::Int8(v)) => Some(*v),
                        _ => None,
                    }
                } else {
                    None
                };
                let new_val = Self::apply_delta_to_tuple(&mut tuple, item.col_idx, item.is_int4, item.net_delta)?;
                tuple.row_id = None;
                tuple.branch_id = None;
                let new_raw = bincode::serialize(&tuple)
                    .map_err(|e| Error::storage(format!("Failed to serialize tuple: {e}")))?;
                let raw_val_offset =
                    super::row_locks::compute_bincode_numeric_offset(&new_raw, &tuple, item.col_idx, item.is_int4);
                self.put_escrow_committed_row(data_key, new_raw.clone())?;
                if !item.affected_manual_indexes.is_empty() {
                    if let (Some(ref engine), Some(ref old_v)) = (&engine_opt, &old_col_val) {
                        let new_v = if item.is_int4 {
                            crate::Value::Int4(new_val as i32)
                        } else {
                            crate::Value::Int8(new_val)
                        };
                        if let Err(e) = engine.art_indexes().update_manual_single_col_indexes(
                            &item.affected_manual_indexes,
                            old_v,
                            &new_v,
                            item.row_id,
                        ) {
                            super::engine::StorageEngine::note_index_maintenance_failure(
                                &item.table_name,
                                item.row_id,
                                &e,
                            );
                        }
                    }
                }
                self.escrow_commits.lock().push(MaterializedEscrowCommit {
                    table_name: item.table_name.clone(),
                    row_id: item.row_id,
                    key: row_key,
                    pos_added: item.pos_added,
                    neg_added: item.neg_added,
                    expected_non_escrow_epoch: expected_epoch,
                    schema_gen: item.schema_gen,
                    col_idx: item.col_idx,
                    is_int4: item.is_int4,
                    old_val: old_scalar_val,
                    new_val,
                    new_tuple: Arc::new(tuple),
                    new_raw: Arc::new(new_raw),
                    raw_val_offset,
                });
                Ok(())
            })();

            if let Err(e) = step_res {
                set.locks
                    .finish_escrow_commit(self.transaction_id, row_key, item.pos_added, item.neg_added, None);
                for rem in iter {
                    set.locks.release_escrow_claim(
                        self.transaction_id,
                        super::row_locks::RowKey::new(&rem.table_name, rem.row_id),
                        rem.pos_added,
                        rem.neg_added,
                        true,
                    );
                }
                self.release_all_escrow_state();
                return Err(e);
            }
        }
        Ok(())
    }

    pub fn serializable_txn(&self) -> Option<Arc<super::serializable::SerializableTxn>> {
        if !self.has_serializable_txn.load(Ordering::Acquire) {
            return None;
        }
        self.serializable_txn.lock().clone()
    }

    pub fn set_read_only_mode(&self, read_only: bool) {
        self.read_only_mode.store(read_only, Ordering::Release);
    }

    pub fn is_read_only_mode(&self) -> bool {
        self.read_only_mode.load(Ordering::Acquire)
    }

    pub fn set_isolation_level_in_place(&mut self, isolation: IsolationLevel, conflict_validation: bool) {
        self.isolation_level = isolation;
        self.conflict_validation = conflict_validation;
        if let Some(reg) = &self.conflict_registry {
            let snap = self.snapshot_ts.load(Ordering::Acquire);
            if conflict_validation {
                reg.repeatable_snapshot_barrier(snap);
                reg.register_txn(self.transaction_id, snap);
            } else {
                reg.deregister_txn(self.transaction_id);
            }
        }
    }

    pub fn is_on_branch(&self) -> bool {
        self.branch_binding.lock().is_some()
    }

    pub(crate) fn set_engine_weak(&mut self, weak: Option<std::sync::Weak<super::engine::StorageEngine>>) {
        self.engine_weak = weak;
    }

    pub fn ddl_journal(&self) -> &Arc<super::ddl_journal::DdlJournal> {
        self.ddl_journal
            .get_or_init(|| Arc::new(super::ddl_journal::DdlJournal::new(self.transaction_id)))
    }

    #[inline]
    pub fn existing_ddl_journal(&self) -> Option<&Arc<super::ddl_journal::DdlJournal>> {
        self.ddl_journal.get()
    }

    pub fn mask_table_rows_through(&self, table: &str, max_row_id: u64) {
        self.ddl_row_masks
            .lock()
            .entry(table.to_string())
            .and_modify(|m| *m = (*m).max(max_row_id))
            .or_insert(max_row_id);
    }

    #[inline]
    fn effective_ddl_row_mask(&self, table: &str) -> Option<u64> {
        let local = self.ddl_row_masks.lock().get(table).copied();
        let from_journal = self.ddl_journal.get().and_then(|j| j.hidden_row_ceiling(table));
        match (local, from_journal) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    #[inline]
    pub fn is_row_masked_by_ddl(&self, table: &str, row_id: u64) -> bool {
        self.effective_ddl_row_mask(table).is_some_and(|floor| row_id <= floor)
    }

    #[inline]
    fn is_key_masked_by_ddl(&self, key: &[u8]) -> bool {
        let has_local = !self.ddl_row_masks.lock().is_empty();
        let has_journal = self.ddl_journal.get().is_some_and(|j| !j.is_empty());
        if !has_local && !has_journal {
            return false;
        }
        let Some((lvl, tbl, row_id)) = parse_txn_row_key(key) else {
            return false;
        };
        lvl == super::table_locks::MAIN_LEVEL && self.effective_ddl_row_mask(tbl).is_some_and(|floor| row_id <= floor)
    }

    /// Arm a command-id `StatementView` so nested query reads in the current statement
    /// see only writes from earlier statements in this transaction.
    pub fn begin_statement_view(&self) -> StatementView<'_> {
        if self
            .stmt_view_active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.stmt_shadow.lock().clear();
            if self.has_pending_sst.load(Ordering::Acquire) {
                self.materialize_all_pending_sst();
            }
            let mark = self.insert_log.read().len();
            self.stmt_insert_log_mark.store(mark, Ordering::Release);
            let deltas_mark = self.staged_deltas.lock().len();
            self.stmt_deltas_mark.store(deltas_mark, Ordering::Release);
            StatementView {
                txn: self,
                armed_by_this: true,
            }
        } else {
            StatementView {
                txn: self,
                armed_by_this: false,
            }
        }
    }

    #[inline]
    pub(crate) fn is_statement_view_query_read(&self) -> bool {
        self.stmt_view_active.load(Ordering::Acquire) && is_statement_query_read()
    }

    #[inline]
    fn record_stmt_shadow(&self, key: &Key) -> Result<()> {
        if !self.stmt_view_active.load(Ordering::Acquire) {
            return Ok(());
        }
        {
            let shadow = self.stmt_shadow.lock();
            if shadow.contains_key(key) {
                return Ok(());
            }
        }
        let prior = match self.write_set.get(key).map(|e| e.value().clone()) {
            Some(existing) => Some(existing),
            None if self.has_staged_deltas.load(Ordering::Acquire) => {
                let cap = self.stmt_deltas_mark.load(Ordering::Acquire);
                if cap > 0 {
                    match self.read_escrow_staged_value(key, Some(cap))? {
                        StagedValue::Put(encoded) => Some(Some(encoded)),
                        StagedValue::Deleted => Some(None),
                        StagedValue::Nothing => None,
                    }
                } else {
                    None
                }
            }
            None => None,
        };
        let mut shadow = self.stmt_shadow.lock();
        shadow.entry(key.clone()).or_insert(prior);
        Ok(())
    }

    fn publish_committed_rows_to_write_log(
        &self,
        ser_reg: &super::serializable::SerializableRegistry,
        stamp: &super::serializable::write_log::CommitStamp,
    ) {
        if !stamp.publish {
            return;
        }
        let mut by_table: std::collections::HashMap<(u64, String), Vec<u64>> = std::collections::HashMap::new();
        for entry in self.write_set.iter() {
            if let Some((lvl, tbl, rid)) = parse_txn_row_key(entry.key()) {
                by_table.entry((lvl, tbl.to_string())).or_default().push(rid);
            }
        }
        let has_ws = !self.write_set.is_empty();
        for (key, _) in self.insert_log.read().iter() {
            if has_ws && self.write_set.contains_key(key) {
                continue;
            }
            if let Some((lvl, tbl, rid)) = parse_txn_row_key(key) {
                by_table.entry((lvl, tbl.to_string())).or_default().push(rid);
            }
        }
        for ((lvl, tbl), mut ids) in by_table {
            ids.sort_unstable();
            ids.dedup();
            ser_reg
                .write_log()
                .publish_rows(stamp, lvl, &tbl, &ids, ser_reg.stats());
        }
        if let Some(journal) = self.ddl_journal.get().filter(|j| !j.is_empty()) {
            let owner = self
                .table_locks
                .as_ref()
                .or_else(|| self.raw_table_locks.get())
                .and_then(|tl| tl.locks().current_owner_id())
                .unwrap_or(self.transaction_id);
            for tbl in journal.touched_tables_snapshot() {
                ser_reg
                    .write_log()
                    .publish_schema(stamp, super::table_locks::MAIN_LEVEL, &tbl, owner, ser_reg.stats());
            }
        }
    }

    fn merge_with_write_set_inner(
        &self,
        table_name: &str,
        mut tuples: Vec<Tuple>,
        shape: Option<&super::row_shape::RowShape>,
        with_new_rows: bool,
    ) -> Result<Vec<Tuple>> {
        let pad = |t: &mut Tuple| {
            if let Some(shape) = shape {
                shape.apply(t);
            }
        };
        if self.has_pending_sst.load(Ordering::Acquire) {
            self.materialize_all_pending_sst();
        }
        let prefix = format!("data:{}:", table_name);
        let mask_floor = self.effective_ddl_row_mask(table_name);
        if let Some(floor) = mask_floor {
            tuples.retain(|t| t.row_id.is_none_or(|rid| rid > floor));
        }
        let use_stmt_view = self.is_statement_view_query_read();

        if use_stmt_view {
            let shadow = self.stmt_shadow.lock();
            let mark = self.stmt_insert_log_mark.load(Ordering::Acquire);
            let mut handled_row_ids = std::collections::HashSet::new();

            let mut i = 0;
            while i < tuples.len() {
                let current_row_id = tuples.get(i).and_then(|t| t.row_id);
                if let Some(row_id) = current_row_id {
                    handled_row_ids.insert(row_id);
                    let key = format!("{}{}", prefix, row_id).into_bytes();
                    let effective: Option<Option<Vec<u8>>> = match shadow.get(&key) {
                        Some(prior) => prior.clone(),
                        None => self.write_set.get(&key).map(|e| e.value().clone()),
                    };
                    if let Some(staged_opt) = effective {
                        match staged_opt {
                            Some(data) => {
                                let mut updated_tuple: Tuple = super::row_format_v2::decode_row_auto(&data)?;
                                updated_tuple.row_id = Some(row_id);
                                pad(&mut updated_tuple);
                                if let Some(slot) = tuples.get_mut(i) {
                                    *slot = updated_tuple;
                                }
                                i += 1;
                            }
                            None => {
                                tuples.remove(i);
                            }
                        }
                    } else if self.has_staged_deltas.load(Ordering::Acquire) {
                        let deltas_cap = self.stmt_deltas_mark.load(Ordering::Acquire);
                        if let Some((col_idx, is_int4, net_delta, _)) =
                            self.net_staged_delta_for_row_up_to(table_name, row_id, Some(deltas_cap))
                        {
                            if let Some(set) = &self.row_locks {
                                set.locks.mark_read_after_write_table(table_name);
                            }
                            if let Some(slot) = tuples.get_mut(i) {
                                pad(slot);
                                let _ = Self::apply_delta_to_tuple(slot, col_idx, is_int4, net_delta)?;
                            }
                        }
                        i += 1;
                    } else {
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }

            if !with_new_rows {
                return Ok(tuples);
            }

            // Include pre-statement write_set inserts (shadow overrides current statement writes)
            for (key, prior) in shadow.iter() {
                if let Some(Some(data)) = prior {
                    if let Ok(key_str) = std::str::from_utf8(key) {
                        if let Some(row_id_str) = key_str.strip_prefix(&prefix) {
                            if let Ok(row_id) = row_id_str.parse::<u64>() {
                                if handled_row_ids.insert(row_id) {
                                    let mut new_tuple: Tuple = super::row_format_v2::decode_row_auto(data)?;
                                    new_tuple.row_id = Some(row_id);
                                    pad(&mut new_tuple);
                                    tuples.push(new_tuple);
                                }
                            }
                        }
                    }
                }
            }
            for entry in self.write_set.iter() {
                let key = entry.key();
                if shadow.contains_key(key) {
                    continue;
                }
                if let Ok(key_str) = std::str::from_utf8(key) {
                    if let Some(row_id_str) = key_str.strip_prefix(&prefix) {
                        if let Ok(row_id) = row_id_str.parse::<u64>() {
                            if !handled_row_ids.contains(&row_id) {
                                if let Some(data) = entry.value() {
                                    let mut new_tuple: Tuple = super::row_format_v2::decode_row_auto(data)?;
                                    new_tuple.row_id = Some(row_id);
                                    pad(&mut new_tuple);
                                    tuples.push(new_tuple);
                                    handled_row_ids.insert(row_id);
                                }
                            }
                        }
                    }
                }
            }
            let log = self.insert_log.read();
            let capped = mark.min(log.len());
            for (key, data) in log.get(..capped).unwrap_or_default() {
                let overridden_by_pre_ws = match shadow.get(key) {
                    Some(prior) => prior.is_some(),
                    None => self.write_set.contains_key(key),
                };
                if overridden_by_pre_ws {
                    continue;
                }
                if let Ok(key_str) = std::str::from_utf8(key) {
                    if let Some(row_id_str) = key_str.strip_prefix(&prefix) {
                        if let Ok(row_id) = row_id_str.parse::<u64>() {
                            if handled_row_ids.insert(row_id) {
                                let mut new_tuple: Tuple = super::row_format_v2::decode_row_auto(data)?;
                                new_tuple.row_id = Some(row_id);
                                pad(&mut new_tuple);
                                tuples.push(new_tuple);
                            }
                        }
                    }
                }
            }
            return Ok(tuples);
        }

        // Track which row IDs we've already handled from the base set
        let mut handled_row_ids = std::collections::HashSet::new();

        // 1. Update existing tuples from write set and handle tombstones
        let mut i = 0;
        while i < tuples.len() {
            let current_row_id = tuples.get(i).and_then(|t| t.row_id);
            if let Some(row_id) = current_row_id {
                handled_row_ids.insert(row_id);
                let key = format!("{}{}", prefix, row_id).into_bytes();

                if let Some(entry) = self.write_set.get(&key) {
                    match entry.value() {
                        Some(data) => {
                            // Replace with updated version
                            let mut updated_tuple: Tuple = super::row_format_v2::decode_row_auto(data)?;
                            updated_tuple.row_id = Some(row_id);
                            pad(&mut updated_tuple);
                            if let Some(slot) = tuples.get_mut(i) {
                                *slot = updated_tuple;
                            }
                            i += 1;
                        }
                        None => {
                            // Remove deleted tuple
                            tuples.remove(i);
                            // Don't increment i
                        }
                    }
                } else if self.has_staged_deltas.load(Ordering::Acquire) {
                    if let Some((col_idx, is_int4, net_delta, _)) =
                        self.net_staged_delta_for_row_up_to(table_name, row_id, None)
                    {
                        if let Some(set) = &self.row_locks {
                            set.locks.mark_read_after_write_table(table_name);
                        }
                        if let Some(slot) = tuples.get_mut(i) {
                            pad(slot);
                            let _ = Self::apply_delta_to_tuple(slot, col_idx, is_int4, net_delta)?;
                        }
                    }
                    i += 1;
                } else {
                    i += 1;
                }
            } else {
                i += 1;
            }
        }

        if !with_new_rows {
            return Ok(tuples);
        }

        // 2. Add new tuples from write set that weren't in the base set
        for entry in self.write_set.iter() {
            let key = entry.key();
            if let Ok(key_str) = std::str::from_utf8(key) {
                if let Some(row_id_str) = key_str.strip_prefix(&prefix) {
                    if let Ok(row_id) = row_id_str.parse::<u64>() {
                        if !handled_row_ids.contains(&row_id) {
                            if let Some(data) = entry.value() {
                                let mut new_tuple: Tuple = super::row_format_v2::decode_row_auto(data)?;
                                new_tuple.row_id = Some(row_id);
                                pad(&mut new_tuple);
                                tuples.push(new_tuple);
                            }
                        }
                    }
                }
            }
        }

        let write_set_has_entries = self.write_set_nonempty.load(Ordering::Acquire);
        for (key, data) in self.insert_log.read().iter() {
            if write_set_has_entries && self.write_set.contains_key(key) {
                continue;
            }
            if let Ok(key_str) = std::str::from_utf8(key) {
                if let Some(row_id_str) = key_str.strip_prefix(&prefix) {
                    if let Ok(row_id) = row_id_str.parse::<u64>() {
                        if handled_row_ids.insert(row_id) {
                            let mut new_tuple: Tuple = match super::row_format_v2::decode_row_auto(data) {
                                Ok(t) => t,
                                Err(e) => {
                                    handled_row_ids.remove(&row_id);
                                    return Err(e);
                                }
                            };
                            new_tuple.row_id = Some(row_id);
                            pad(&mut new_tuple);
                            tuples.push(new_tuple);
                        }
                    }
                }
            }
        }

        Ok(tuples)
    }
}

#[cfg(test)]
#[path = "../branch_counter_lock_tests.rs"]
mod branch_counter_lock_tests;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::storage::StorageEngine;
    use crate::Config;

    #[test]
    fn a_read_within_a_read_of_the_snapshot_leaves_it_as_it_was() {
        let engine = StorageEngine::open_in_memory(&Config::in_memory()).unwrap();
        let txn = engine.begin_transaction().unwrap();
        let outer = txn.read_only_its_snapshot();
        for newest in [false, true] {
            if newest {
                txn.read_the_newest_rows();
            }
            let inner = txn.read_only_its_snapshot();
            assert!(txn.reads_its_snapshot());
            assert_eq!(txn.snapshot_reads.load(Ordering::Relaxed), 2, "no view of its own");
            drop(inner);
            assert_eq!(txn.reads_its_snapshot(), !newest);
        }
        txn.read_its_snapshot_again();
        drop(outer);
        assert!(!txn.reads_its_snapshot());
        assert_eq!(txn.snapshot_reads.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn deferred_prewrite_refusal_retires_an_already_announced_commit() {
        let engine = StorageEngine::open_in_memory(&Config::in_memory()).unwrap();
        let txn = engine.begin_transaction().unwrap();
        txn.put(b"meta:uncommitted".to_vec(), b"absent".to_vec()).unwrap();
        txn.defer_parent_fk_check(vec![1], ("c".into(), "fk".into()), |_, _| {
            Err(Error::constraint_violation("Foreign key deferred refusal"))
        });
        let timestamp = engine.next_txn_commit_timestamp(&txn);
        assert!(matches!(
            txn.commit_with_timestamp(timestamp),
            Err(Error::ConstraintViolation(_))
        ));
        assert!(engine.db.get(b"meta:uncommitted").unwrap().is_none());
        let registry = engine.conflict_registry();
        let (done, received) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            registry.snapshot_barrier(u64::MAX);
            done.send(()).unwrap();
        });
        received
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("refused low-level commit must retire its announced timestamp");
        waiter.join().unwrap();
    }

    /// A session is closed while the combiner writes its commit: the commit is finished
    /// all the same, or every later snapshot would wait for its timestamp for ever.
    #[test]
    fn a_commit_whose_task_goes_away_does_not_hold_up_later_snapshots() {
        use crate::session::IsolationLevel;
        use futures::FutureExt;

        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(crate::EmbeddedDatabase::new(dir.path()).unwrap());
        db.storage.write_gate().disarm_row_lock_detector_for_test();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)").unwrap();
        db.execute("CREATE TABLE t_busy (id INT PRIMARY KEY, v INT)").unwrap();
        // With another transaction open a commit is left to the combiner's thread.
        let other = db.create_session("other", IsolationLevel::ReadCommitted).unwrap();
        db.begin_transaction_for_session(other).unwrap();
        let stop_busy = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let busy_done = Arc::clone(&stop_busy);
        let busy_db = Arc::clone(&db);
        let busy = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let s = busy_db.create_session("busy", IsolationLevel::ReadCommitted).unwrap();
            let h = busy_db.session_handles(s).unwrap();
            let mut k = 0i64;
            while !busy_done.load(std::sync::atomic::Ordering::Relaxed) {
                k += 1;
                busy_db.begin_transaction_for_session_with_handles(s, &h).unwrap();
                busy_db
                    .execute_for_session(s, &format!("INSERT INTO t_busy VALUES ({k}, 0)"))
                    .unwrap();
                rt.block_on(busy_db.commit_transaction_for_session_with_handles_async(s, &h))
                    .unwrap();
            }
            busy_db.destroy_session(s).unwrap();
        });
        let mut committed = 0;
        let mut dropped = false;
        while !dropped && committed < 2000 {
            committed += 1;
            let session = db.create_session("writer", IsolationLevel::ReadCommitted).unwrap();
            let handles = db.session_handles(session).unwrap();
            db.begin_transaction_for_session_with_handles(session, &handles)
                .unwrap();
            db.execute_for_session(session, &format!("INSERT INTO t VALUES ({committed}, 0)"))
                .unwrap();
            // Polled once, then dropped.
            match db
                .commit_transaction_for_session_with_handles_async(session, &handles)
                .now_or_never()
            {
                Some(result) => result.unwrap(),
                None => dropped = true,
            }
            db.destroy_session(session).unwrap();
        }
        stop_busy.store(true, std::sync::atomic::Ordering::Release);
        busy.join().unwrap();
        assert!(dropped, "no commit was still being written when its task was dropped");

        let (done, seen) = std::sync::mpsc::channel();
        let reading = Arc::clone(&db);
        std::thread::spawn(move || {
            let reader = reading
                .create_session("reader", IsolationLevel::RepeatableRead)
                .unwrap();
            reading.begin_transaction_for_session(reader).unwrap();
            let rows = reading.query_in_session(reader, "SELECT id FROM t", &[]).unwrap();
            done.send(rows.len()).unwrap();
        });
        assert_eq!(
            seen.recv_timeout(std::time::Duration::from_secs(20)),
            Ok(committed),
            "a later snapshot sees the commit and does not wait for it"
        );
    }

    #[test]
    fn cold_presence_commit_uses_current_rows_and_discards_pending_orphan_bits() {
        use super::super::{BatchPresence, ColumnarStore};
        use crate::{Column, DataType, Schema, Tuple, Value};
        let engine = StorageEngine::open_in_memory(&Config::in_memory()).unwrap();
        engine
            .catalog()
            .create_table("p", Schema::new(vec![Column::new("id", DataType::Int4)]))
            .unwrap();
        let old = engine.insert_tuple("p", Tuple::new(vec![Value::Int4(1)])).unwrap();
        let txn = engine.begin_transaction().unwrap();
        txn.put(ColumnarStore::presence_marker_key("p"), vec![1]).unwrap();
        txn.delete(StorageEngine::build_data_key("p", old)).unwrap();
        let mut stale = BatchPresence::default();
        stale.set(999);
        txn.put(b"colp:p:0".to_vec(), bincode::serialize(&stale).unwrap())
            .unwrap();
        // This commit occurs AFTER the cold initialization was staged. A
        // snapshot-time backfill would omit its row from a complete manifest.
        let newer = engine.insert_tuple("p", Tuple::new(vec![Value::Int4(2)])).unwrap();
        let timestamp = engine.next_txn_commit_timestamp(&txn);
        txn.commit_with_timestamp(timestamp).unwrap();
        assert!(ColumnarStore::presence_manifest_complete(&engine.db, "p"));
        let map = ColumnarStore::load_presence_map(&engine.db, "p").unwrap();
        let expected_batch = newer / super::super::BATCH_SIZE as u64;
        assert_eq!(map.len(), 1);
        let (batch, presence) = map.first().expect("exactly one batch presence entry");
        assert_eq!(*batch, expected_batch);
        assert_eq!(presence.live_count, 1);
        assert!(presence.is_live((newer % super::super::BATCH_SIZE as u64) as usize));
        assert!(!presence.is_live(999));
        assert!(engine
            .db
            .get(StorageEngine::build_data_key("p", old))
            .unwrap()
            .is_none());
        assert!(engine
            .db
            .get(StorageEngine::build_data_key("p", newer))
            .unwrap()
            .is_some());
    }

    fn metadata_fixture() -> StorageEngine {
        let engine = StorageEngine::open_in_memory(&Config::in_memory()).unwrap();
        engine
            .catalog()
            .create_table(
                "guarded",
                crate::Schema::new(vec![crate::Column::new("body", crate::DataType::Text)]),
            )
            .unwrap();
        engine
    }

    fn metadata_dictionary() -> Vec<u8> {
        let mut dictionary = super::super::ColumnDictionary::new();
        dictionary.encode("kept");
        bincode::serialize(&dictionary).unwrap()
    }

    #[test]
    fn raw_metadata_uses_its_own_owner_and_refuses_an_unrelated_transaction_owner_before_staging() {
        let engine = metadata_fixture();
        let raw = engine.begin_autocommit_transaction().unwrap();
        raw.put(b"dict:guarded:body".to_vec(), metadata_dictionary()).unwrap();
        raw.stage_row_counter("guarded", 7).unwrap();
        assert!(raw.raw_table_locks.get().is_some());
        {
            let _bound = raw.bind_existing_table_locks();
            raw.stage_row_counter("guarded", 8).unwrap();
            raw.put(
                b"data:guarded:1".to_vec(),
                bincode::serialize(&Tuple::new(vec![crate::Value::String("own raw owner".into())])).unwrap(),
            )
            .unwrap();
        }
        raw.commit().unwrap();

        let owner = engine.begin_transaction().unwrap();
        {
            let _bound = owner.bind_table_locks();
            owner.put(b"dict:guarded:body".to_vec(), metadata_dictionary()).unwrap();
            owner.stage_row_counter("guarded", 9).unwrap();
            let unrelated = engine.begin_autocommit_transaction().unwrap();
            let error = unrelated
                .put(b"dict:guarded:body".to_vec(), metadata_dictionary())
                .unwrap_err();
            assert!(error.to_string().contains("unrelated transaction"));
            assert!(unrelated.delete(b"counter:guarded".to_vec()).is_err());
            assert!(unrelated.stage_row_counter("guarded", 99).is_err());
            let row = bincode::serialize(&Tuple::new(vec![crate::Value::String("refused".into())])).unwrap();
            assert!(unrelated.put(b"data:other:1".to_vec(), row.clone()).is_err());
            assert!(unrelated
                .put_insert_fast(b"data:other:1".to_vec(), row.clone())
                .is_err());
            assert!(unrelated.delete(b"data:other:1".to_vec()).is_err());
            assert!(unrelated.write_set.is_empty());
            assert!(unrelated.row_counter_stages.read().is_empty());
            assert!(unrelated.raw_table_locks.get().is_none());
            assert!(unrelated.written_tables.is_empty());
            let unrelated_explicit = engine.begin_transaction().unwrap();
            let error = unrelated_explicit
                .put(b"dict:guarded:body".to_vec(), metadata_dictionary())
                .unwrap_err();
            assert!(error.to_string().contains("unrelated transaction"));
            assert!(unrelated_explicit.stage_row_counter("guarded", 99).is_err());
            assert!(unrelated_explicit.put(b"data:other:1".to_vec(), row).is_err());
            assert!(unrelated_explicit.write_set.is_empty());
            assert!(unrelated_explicit.row_counter_stages.read().is_empty());
            assert!(unrelated_explicit.table_locks_hold().is_none());
        }
        owner.commit().unwrap();
        assert_eq!(
            bincode::deserialize::<u64>(&engine.get(&b"counter:guarded".to_vec()).unwrap().unwrap()).unwrap(),
            9
        );
    }

    #[test]
    fn metadata_autocommit_reuses_ambient_shared_and_exclusive_statement_owners() {
        let engine = metadata_fixture();
        engine.table_locks().set_timeout(std::time::Duration::from_millis(50));
        let write = |expected| {
            let raw = engine.begin_autocommit_transaction().unwrap();
            raw.put(b"dict:guarded:body".to_vec(), metadata_dictionary()).unwrap();
            raw.stage_row_counter("guarded", expected).unwrap();
            raw.put(
                b"data:guarded:1".to_vec(),
                bincode::serialize(&Tuple::new(vec![crate::Value::String("ambient owner".into())])).unwrap(),
            )
            .unwrap();
            assert!(raw.raw_table_locks.get().is_none(), "the statement owns these locks");
            raw.commit().unwrap();
        };
        {
            let _shared = engine.lock_main_table_for_write("guarded").unwrap();
            write(1);
        }
        {
            let _exclusive = engine
                .lock_tables_exclusive(super::super::table_locks::MAIN_LEVEL, &["guarded"], "test DDL")
                .unwrap();
            write(2);
        }
        assert_eq!(
            bincode::deserialize::<u64>(&engine.get(&b"counter:guarded".to_vec()).unwrap().unwrap()).unwrap(),
            2
        );
    }

    #[test]
    fn raw_row_and_metadata_staging_wait_for_table_ownership_before_census() {
        for operation in ["dictionary", "counter", "data", "fast", "delete"] {
            let engine = metadata_fixture();
            let txn = Arc::new(engine.begin_autocommit_transaction().unwrap());
            let guard = engine
                .lock_tables_exclusive(super::super::table_locks::MAIN_LEVEL, &["guarded"], "test DDL")
                .unwrap();
            std::thread::scope(|scope| {
                let writing = Arc::clone(&txn);
                let writer = scope.spawn(move || {
                    let row = bincode::serialize(&Tuple::new(vec![crate::Value::String("new".into())])).unwrap();
                    match operation {
                        "dictionary" => writing.put(b"dict:guarded:body".to_vec(), metadata_dictionary()),
                        "counter" => writing.put(b"counter:guarded".to_vec(), bincode::serialize(&42_u64).unwrap()),
                        "data" => writing.put(b"data:guarded:1".to_vec(), row),
                        "fast" => writing.put_insert_fast(b"data:guarded:1".to_vec(), row),
                        "delete" => writing.delete(b"data:guarded:1".to_vec()),
                        _ => unreachable!(),
                    }
                });
                let end = std::time::Instant::now() + std::time::Duration::from_secs(2);
                while engine.debug_table_lock_waiters("guarded").1 == 0 {
                    assert!(std::time::Instant::now() < end, "metadata writer did not wait");
                    std::thread::yield_now();
                }
                assert!(txn.write_set.is_empty());
                assert!(txn.row_counter_stages.read().is_empty());
                assert!(txn.written_tables.is_empty());
                assert!(!txn.write_census.as_ref().unwrap().counted.load(Ordering::Acquire));
                drop(guard);
                writer.join().unwrap().unwrap();
            });
            let transaction = Arc::try_unwrap(txn);
            assert!(transaction.is_ok(), "writer released its transaction");
            if let Ok(transaction) = transaction {
                transaction.rollback().unwrap();
            }
        }
    }

    #[test]
    fn dictionary_owner_processing_refuses_adversarial_names_before_allocation_locks_or_staging() {
        let engine = metadata_fixture();
        let txn = engine.begin_autocommit_transaction().unwrap();
        engine.debug_set_write_group_ceiling(Some(1024));
        let key = format!("dict:{}:body", "a:".repeat(64)).into_bytes();
        assert!(
            key.len() < 1024,
            "the key itself fits; aggregate ownership work does not"
        );
        let before = engine.debug_table_lock_late_acquisitions();
        let error = txn.put(key, metadata_dictionary()).unwrap_err();
        assert!(error
            .to_string()
            .contains(crate::error::BRANCH_MATERIALIZE_TOO_LARGE_MARKER));
        assert!(error.to_string().contains("dictionary owner lock processing"));
        assert!(txn.raw_table_locks.get().is_none());
        assert!(txn.write_set.is_empty());
        assert!(txn.row_counter_stages.read().is_empty());
        assert!(txn.written_tables.is_empty());
        assert_eq!(engine.debug_table_lock_late_acquisitions(), before);
        engine.debug_set_write_group_ceiling(None);
    }

    #[test]
    fn a_failed_metadata_commit_releases_its_locks_without_publishing_metadata() {
        for explicit in [false, true] {
            let engine = metadata_fixture();
            let txn = if explicit {
                engine.begin_transaction().unwrap()
            } else {
                engine.begin_autocommit_transaction().unwrap()
            };
            txn.put(b"dict:guarded:body".to_vec(), metadata_dictionary()).unwrap();
            txn.stage_row_counter("guarded", 42).unwrap();
            let before = engine.db().latest_sequence_number();
            let counter_before = engine.get(&b"counter:guarded".to_vec()).unwrap();
            engine.write_gate().fence("metadata test refusal");
            assert!(txn.commit().is_err());
            assert_eq!(engine.db().latest_sequence_number(), before);
            assert!(engine.get(&b"dict:guarded:body".to_vec()).unwrap().is_none());
            assert_eq!(engine.get(&b"counter:guarded".to_vec()).unwrap(), counter_before);
            let _guard = engine
                .lock_tables_exclusive(
                    super::super::table_locks::MAIN_LEVEL,
                    &["guarded"],
                    "after failed commit",
                )
                .unwrap();
        }
    }

    #[cfg(feature = "ha-tier1")]
    #[test]
    fn metadata_commits_publish_then_release_owned_locks_before_ack_and_defer_ambient_waits() {
        const CHILD: &str = "NANO_RAW_METADATA_ACK_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "storage::transaction::tests::metadata_commits_publish_then_release_owned_locks_before_ack_and_defer_ambient_waits",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("RAW_METADATA_ACK_OWNERSHIP_PROVED"));
            return;
        }
        use crate::replication::ha_state::{
            ha_state, HARole, NodeConfig, StandbyRegistration, StandbyState, SyncMode, SyncTimeoutAction,
        };
        use crate::storage::replication_wait::{report_scope, take_unconfirmed};
        use std::sync::mpsc;
        use std::time::Duration;
        let engine = metadata_fixture();
        engine.table_locks().set_timeout(Duration::from_millis(500));
        let history = uuid::Uuid::new_v4();
        ha_state().set_history(Some(history));
        let config = |timeout| NodeConfig {
            role: HARole::Primary,
            sync_mode: SyncMode::SemiSync,
            min_acks: 1,
            sync_timeout: timeout,
            sync_timeout_action: SyncTimeoutAction::Fail,
            ..NodeConfig::default()
        };
        ha_state().set_config(config(Duration::from_secs(5)));
        ha_state().set_replication_serving(true);
        assert!(ha_state().sync_wait_enabled());
        let standby = ha_state().register_standby(StandbyRegistration {
            node_id: uuid::Uuid::new_v4(),
            address: "test metadata ACK".into(),
            history: Some(history),
            pg_port: 0,
            sync_mode: SyncMode::SemiSync,
            cursor: Some(0),
            state: StandbyState::Streaming,
            counts_for_sync: true,
        });
        for explicit in [false, true] {
            let txn = if explicit {
                engine.begin_transaction().unwrap()
            } else {
                engine.begin_autocommit_transaction().unwrap()
            };
            txn.stage_row_counter("guarded", if explicit { 11 } else { 10 })
                .unwrap();
            let (published, publication) = mpsc::channel();
            txn.after_commit(move || published.send(()).unwrap());
            std::thread::scope(|scope| {
                let commit = scope.spawn(move || txn.commit());
                publication.recv_timeout(Duration::from_secs(2)).unwrap();
                // Acquire while the real ACK is still absent. Waiting behind
                // the committing owner here would hit the 500 ms lock bound.
                let guard = engine
                    .lock_tables_exclusive(super::super::table_locks::MAIN_LEVEL, &["guarded"], "during ACK")
                    .unwrap();
                assert!(!commit.is_finished(), "commit still waits for the missing ACK");
                let value = engine.get(&b"counter:guarded".to_vec()).unwrap().unwrap();
                assert_eq!(
                    bincode::deserialize::<u64>(&value).unwrap(),
                    if explicit { 11 } else { 10 }
                );
                let sequence = engine.db().latest_sequence_number();
                standby.record_ack(sequence, sequence);
                drop(guard);
                commit.join().unwrap().unwrap();
            });
        }
        drop(standby);
        ha_state().set_config(config(Duration::from_millis(20)));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(report_scope(async {
            let shared = engine.lock_main_table_for_write("guarded").unwrap();
            let txn = engine.begin_autocommit_transaction().unwrap();
            txn.stage_row_counter("guarded", 12).unwrap();
            assert!(txn.raw_table_locks.get().is_none());
            txn.commit().unwrap();
            assert!(
                take_unconfirmed().is_none(),
                "no ACK wait while shared statement is held"
            );
            drop(shared);
            assert!(
                take_unconfirmed().is_some(),
                "shared scope performs the actual wait after unlock"
            );
            assert!(take_unconfirmed().is_none());

            let exclusive = engine
                .lock_tables_exclusive(super::super::table_locks::MAIN_LEVEL, &["guarded"], "metadata DDL")
                .unwrap();
            let txn = engine.begin_autocommit_transaction().unwrap();
            txn.stage_row_counter("guarded", 13).unwrap();
            assert!(txn.raw_table_locks.get().is_none());
            txn.commit().unwrap();
            assert!(
                take_unconfirmed().is_none(),
                "no ACK wait while exclusive guard is held"
            );
            drop(exclusive);
            assert!(
                take_unconfirmed().is_some(),
                "exclusive guard waits after unlock in this request"
            );
            assert!(take_unconfirmed().is_none());
        }));
        assert!(runtime.block_on(report_scope(async { take_unconfirmed() })).is_none());
        ha_state().set_replication_serving(false);
        println!("RAW_METADATA_ACK_OWNERSHIP_PROVED");
    }

    /// A direct executor's owned transaction commits under a real exclusive
    /// guard. The ACK wait runs when that guard releases its locks, while the
    /// original client report scope still exists, and never reaches a later
    /// request. Use a fresh process because HA state is process-global.
    #[cfg(feature = "ha-tier1")]
    #[test]
    fn guarded_commit_defers_ack_until_unlock_and_preserves_report_scope() {
        const CHILD: &str = "HELIOS_R57_GUARDED_COMMIT_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "storage::transaction::tests::guarded_commit_defers_ack_until_unlock_and_preserves_report_scope",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("GUARDED_COMMIT_ACK_SCOPE_PROVED"));
            return;
        }
        use crate::replication::ha_state::{ha_state, HARole, NodeConfig, SyncMode, SyncTimeoutAction};
        use crate::storage::replication_wait::{report_scope, take_unconfirmed};
        let engine = StorageEngine::open_in_memory(&Config::in_memory()).unwrap();
        engine
            .catalog()
            .create_table(
                "guarded",
                crate::Schema::new(vec![crate::Column::new("id", crate::DataType::Int4)]),
            )
            .unwrap();
        engine
            .insert_tuple("guarded", Tuple::new(vec![crate::Value::Int4(1)]))
            .unwrap();
        ha_state().set_config(NodeConfig {
            role: HARole::Primary,
            sync_mode: SyncMode::SemiSync,
            min_acks: 1,
            sync_timeout: std::time::Duration::from_millis(20),
            sync_timeout_action: SyncTimeoutAction::Fail,
            ..NodeConfig::default()
        });
        ha_state().set_replication_serving(true);
        assert!(ha_state().sync_wait_enabled());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(report_scope(async {
            let guard = engine
                .lock_tables_exclusive(super::super::table_locks::MAIN_LEVEL, &["guarded"], "TRUNCATE")
                .unwrap();
            let txn = engine.begin_autocommit_transaction().unwrap();
            txn.delete(b"data:guarded:1".to_vec()).unwrap();
            txn.commit().unwrap();
            assert!(take_unconfirmed().is_none(), "commit did not wait under the guard");
            drop(guard);
            assert!(
                take_unconfirmed().is_some(),
                "guard drop waited inside the original report scope"
            );
            assert!(take_unconfirmed().is_none(), "reported only once");
        }));
        assert!(
            runtime.block_on(report_scope(async { take_unconfirmed() })).is_none(),
            "no report in the next request"
        );
        ha_state().set_replication_serving(false);
        println!("GUARDED_COMMIT_ACK_SCOPE_PROVED");
    }

    #[test]
    fn test_transaction_commit() {
        let config = Config::in_memory();
        let engine = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");

        let tx = engine.begin_transaction().expect("Failed to begin transaction");

        let key = b"test_key".to_vec();
        let value = b"test_value".to_vec();

        tx.put(key.clone(), value.clone()).expect("Failed to put value");
        tx.commit().expect("Failed to commit transaction");

        // Verify committed
        let result = engine.get(&key).expect("Failed to get value");
        assert_eq!(result, Some(value));
    }

    #[test]
    fn test_transaction_rollback() {
        let config = Config::in_memory();
        let engine = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");

        let tx = engine.begin_transaction().expect("Failed to begin transaction");

        let key = b"test_key".to_vec();
        let value = b"test_value".to_vec();

        tx.put(key.clone(), value.clone()).expect("Failed to put value");
        tx.rollback().expect("Failed to rollback transaction");

        // Verify not committed
        let result = engine.get(&key).expect("Failed to get value");
        assert_eq!(result, None);
    }

    #[test]
    fn test_read_your_own_writes() {
        let config = Config::in_memory();
        let engine = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");

        let tx = engine.begin_transaction().expect("Failed to begin transaction");

        let key = b"test_key".to_vec();
        let value = b"test_value".to_vec();

        tx.put(key.clone(), value.clone()).expect("Failed to put value");

        // Should see own writes before commit
        let result = tx.get(&key).expect("Failed to get value");
        assert_eq!(result, Some(value));
    }

    #[test]
    fn test_row_counter_staging_commits_latest_without_write_set_overwrites() {
        let config = Config::in_memory();
        let engine = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");

        let tx = engine.begin_transaction().expect("Failed to begin transaction");
        tx.stage_row_counter("users", 3).unwrap();
        tx.stage_row_counter("users", 9).unwrap();
        tx.stage_row_counter("users", 7).unwrap();
        tx.stage_row_counter("orders", 4).unwrap();

        assert_eq!(tx.write_set.len(), 0);
        assert_eq!(tx.row_counter_stages.read().len(), 2);

        tx.commit().expect("Failed to commit transaction");

        let users_counter = engine
            .get(&b"counter:users".to_vec())
            .expect("Failed to read users counter")
            .expect("users counter missing");
        let users_counter: u64 = bincode::deserialize(&users_counter).unwrap();
        assert_eq!(users_counter, 9);

        let orders_counter = engine
            .get(&b"counter:orders".to_vec())
            .expect("Failed to read orders counter")
            .expect("orders counter missing");
        let orders_counter: u64 = bincode::deserialize(&orders_counter).unwrap();
        assert_eq!(orders_counter, 4);
    }

    #[test]
    fn test_mvcc_snapshot_isolation() {
        use crate::{Column, DataType, Schema, Tuple, Value};

        let config = Config::in_memory();
        let engine = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");

        // Create a test table
        let schema = Schema {
            columns: vec![
                Column {
                    name: "id".to_string(),
                    data_type: DataType::Int4,
                    nullable: false,
                    primary_key: true,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: crate::ColumnStorageMode::Default,
                },
                Column {
                    name: "value".to_string(),
                    data_type: DataType::Text,
                    nullable: false,
                    primary_key: false,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: crate::ColumnStorageMode::Default,
                },
            ],
        };

        let catalog = engine.catalog();
        catalog
            .create_table("mvcc_test", schema)
            .expect("Failed to create table");

        // Insert initial data and create version
        let row_id = engine
            .insert_tuple_versioned(
                "mvcc_test",
                Tuple {
                    values: vec![Value::Int4(1), Value::String("initial".to_string())],
                    row_id: None,
                    branch_id: None,
                },
            )
            .expect("Failed to insert");

        let version1_ts = engine.current_timestamp();

        // Create snapshot manager reference for version writes
        let snapshot_mgr = engine.snapshot_manager();

        // Write a version at timestamp 1
        let key1 = format!("data:mvcc_test:{}", row_id).into_bytes();
        let value1 = bincode::serialize(&Tuple {
            values: vec![Value::Int4(1), Value::String("version1".to_string())],
            row_id: None,
            branch_id: None,
        })
        .expect("Failed to serialize");
        snapshot_mgr
            .write_version("mvcc_test", row_id, version1_ts, &value1)
            .expect("Failed to write version 1");

        // Start transaction 1 at this snapshot
        let tx1 = engine.begin_transaction().expect("Failed to begin tx1");

        // Update to version 2 (after tx1 started)
        let version2_ts = engine.current_timestamp();
        let value2 = bincode::serialize(&Tuple {
            values: vec![Value::Int4(1), Value::String("version2".to_string())],
            row_id: None,
            branch_id: None,
        })
        .expect("Failed to serialize");
        snapshot_mgr
            .write_version("mvcc_test", row_id, version2_ts, &value2)
            .expect("Failed to write version 2");

        // tx1 should still see version1 (snapshot isolation)
        let result = tx1.get(&key1).expect("Failed to read in tx1");
        assert!(result.is_some(), "tx1 should see version1");

        // Start transaction 2 at current snapshot (should see version2)
        let tx2 = engine.begin_transaction().expect("Failed to begin tx2");
        let result2 = tx2.get(&key1).expect("Failed to read in tx2");
        assert!(result2.is_some(), "tx2 should see version2");

        // Verify isolation: tx1 still sees version1 even after tx2 started
        let result_again = tx1.get(&key1).expect("Failed to read in tx1 again");
        assert_eq!(result, result_again, "tx1 should see consistent snapshot");
    }

    #[test]
    fn test_mvcc_concurrent_reads() {
        use crate::{Column, DataType, Schema, Tuple, Value};

        let config = Config::in_memory();
        let engine = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");

        // Create table
        let schema = Schema {
            columns: vec![Column {
                name: "id".to_string(),
                data_type: DataType::Int4,
                nullable: false,
                primary_key: true,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::ColumnStorageMode::Default,
            }],
        };

        let catalog = engine.catalog();
        catalog
            .create_table("concurrent_test", schema)
            .expect("Failed to create table");

        // Insert data
        let row_id = engine
            .insert_tuple_versioned(
                "concurrent_test",
                Tuple {
                    values: vec![Value::Int4(1)],
                    row_id: None,
                    branch_id: None,
                },
            )
            .expect("Failed to insert");

        let ts1 = engine.current_timestamp();
        let snapshot_mgr = engine.snapshot_manager();

        // Create version at ts1
        let value = bincode::serialize(&Tuple {
            values: vec![Value::Int4(100)],
            row_id: None,
            branch_id: None,
        })
        .expect("Failed to serialize");
        snapshot_mgr
            .write_version("concurrent_test", row_id, ts1, &value)
            .expect("Failed to write version");

        // Multiple concurrent transactions reading at same snapshot
        let tx1 = engine.begin_transaction().expect("Failed to begin tx1");
        let tx2 = engine.begin_transaction().expect("Failed to begin tx2");
        let tx3 = engine.begin_transaction().expect("Failed to begin tx3");

        let key = format!("data:concurrent_test:{}", row_id).into_bytes();

        // All should see same data (no phantom reads)
        let r1 = tx1.get(&key).expect("tx1 read failed");
        let r2 = tx2.get(&key).expect("tx2 read failed");
        let r3 = tx3.get(&key).expect("tx3 read failed");

        assert!(r1.is_some());
        assert_eq!(r1, r2);
        assert_eq!(r2, r3);
    }

    #[test]
    fn test_mvcc_deleted_row_visibility() {
        use crate::{Column, DataType, Schema, Tuple, Value};

        let config = Config::in_memory();
        let engine = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");

        // Create table
        let schema = Schema {
            columns: vec![Column {
                name: "id".to_string(),
                data_type: DataType::Int4,
                nullable: false,
                primary_key: true,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::ColumnStorageMode::Default,
            }],
        };

        let catalog = engine.catalog();
        catalog
            .create_table("delete_test", schema)
            .expect("Failed to create table");

        // Insert and version data
        let row_id = engine
            .insert_tuple_versioned(
                "delete_test",
                Tuple {
                    values: vec![Value::Int4(1)],
                    row_id: None,
                    branch_id: None,
                },
            )
            .expect("Failed to insert");

        let ts1 = engine.current_timestamp();
        let snapshot_mgr = engine.snapshot_manager();

        let value = bincode::serialize(&Tuple {
            values: vec![Value::Int4(42)],
            row_id: None,
            branch_id: None,
        })
        .expect("Failed to serialize");
        snapshot_mgr
            .write_version("delete_test", row_id, ts1, &value)
            .expect("Failed to write version");

        // Start tx1 (should see the row)
        let tx1 = engine.begin_transaction().expect("Failed to begin tx1");

        // Simulate delete by not creating a new version
        // (In real implementation, deletes would create tombstone versions)

        // tx1 should still see the row at its snapshot
        let key = format!("data:delete_test:{}", row_id).into_bytes();
        let result = tx1.get(&key).expect("Failed to read");
        assert!(result.is_some(), "tx1 should see row at its snapshot");
    }

    #[test]
    fn test_mvcc_read_at_version_parsing() {
        let config = Config::in_memory();
        let engine = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");

        let tx = engine.begin_transaction().expect("Failed to begin transaction");

        // Test non-versioned key (should fallback to simple read)
        let meta_key = b"meta:some_key".to_vec();
        let result = tx.get(&meta_key);
        assert!(result.is_ok(), "Should handle non-versioned keys");

        // Test invalid key format (should fallback to simple read)
        let invalid_key = b"data:invalid".to_vec();
        let result = tx.get(&invalid_key);
        assert!(result.is_ok(), "Should handle invalid key format");
    }

    /// sprinter 1b7141f517ce: an embedded (global-slot) transaction and a
    /// session transaction must never share a `transaction_id`.
    ///
    /// Lives here rather than in `tests/` because `Transaction::new_with_session`
    /// needs `StorageEngine::db` (`pub(crate)`), which no integration test can
    /// reach.
    ///
    /// Alternating the two constructors is what makes the pre-fix failure
    /// DETERMINISTIC: with two independent per-constructor counters the
    /// sequence is (E, 1, E+1, 2, …), so the strict-increase assertion fails on
    /// the very first session id regardless of how many transactions other
    /// tests in this binary have already created.
    #[test]
    fn embedded_and_session_transaction_ids_never_collide() {
        // `IsolationLevel`, `SessionId`, `LockManager` and `DirtyTracker` all
        // arrive through this module's `use super::*`.
        use std::collections::HashSet;

        let config = Config::in_memory();
        let engine = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");
        let lock_manager = Arc::new(LockManager::new(5_000));
        let dirty_tracker = Arc::new(DirtyTracker::new());

        let mut ids: Vec<u64> = Vec::with_capacity(40);
        for i in 0..20u64 {
            let embedded = Transaction::new(
                Arc::clone(&engine.db),
                Arc::clone(engine.write_gate()),
                engine.next_timestamp(),
                engine.snapshot_manager_arc(),
            )
            .expect("embedded transaction");
            ids.push(embedded.transaction_id());

            let session = Transaction::new_with_session(
                Arc::clone(&engine.db),
                Arc::clone(engine.write_gate()),
                engine.next_timestamp(),
                engine.snapshot_manager_arc(),
                SessionId(i + 1),
                IsolationLevel::ReadCommitted,
                Arc::clone(&lock_manager),
                Arc::clone(&dirty_tracker),
            )
            .expect("session transaction");
            ids.push(session.transaction_id());
        }

        // Pairwise distinct across BOTH constructors.
        let unique: HashSet<u64> = ids.iter().copied().collect();
        assert_eq!(
            unique.len(),
            ids.len(),
            "embedded and session transaction ids collided: {:?}",
            ids
        );

        // One monotonic process-global sequence: the alternating draw can only
        // be strictly increasing if BOTH constructors share the same atomic.
        for (prev, next) in ids.iter().zip(ids.iter().skip(1)) {
            assert!(
                next > prev,
                "transaction ids must come from ONE monotonic counter, saw {prev} then {next} in {ids:?}"
            );
        }
    }

    #[test]
    fn discard_staged_for_table_propagates_promote_error_and_preserves_deltas() {
        use crate::Schema;

        let config = Config::in_memory();
        let engine = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");
        let lock_manager = Arc::new(LockManager::new(25));
        let dirty_tracker = Arc::new(DirtyTracker::new());

        let schema = Arc::new(Schema::new(vec![
            crate::Column::new("id", crate::DataType::Int4).primary_key(),
            crate::Column::new("v", crate::DataType::Int4),
        ]));
        let row_key = escrow_data_key("esc_err", 1);
        let row_bytes = bincode::serialize(&Tuple::new(vec![crate::Value::Int4(1), crate::Value::Int4(100)])).unwrap();
        engine.db.put(&row_key, &row_bytes).unwrap();

        let tx1 = Transaction::new_with_session(
            Arc::clone(&engine.db),
            Arc::clone(engine.write_gate()),
            engine.next_timestamp(),
            engine.snapshot_manager_arc(),
            SessionId(1),
            IsolationLevel::ReadCommitted,
            Arc::clone(&lock_manager),
            Arc::clone(&dirty_tracker),
        )
        .unwrap();
        let tx2 = Transaction::new_with_session(
            Arc::clone(&engine.db),
            Arc::clone(engine.write_gate()),
            engine.next_timestamp(),
            engine.snapshot_manager_arc(),
            SessionId(2),
            IsolationLevel::ReadCommitted,
            Arc::clone(&lock_manager),
            Arc::clone(&dirty_tracker),
        )
        .unwrap();

        let table_locks = crate::storage::table_locks::TableLocks::new(1, 25, None, Arc::new(AtomicU64::new(0)));
        let tx1_row_locks = Arc::new(crate::storage::row_locks::RowLocks::new());
        let tx2_row_locks = Arc::clone(&tx1_row_locks);
        let clock = Arc::new(crate::storage::LogicalClock::new(1));
        let load_row = || {
            let tuple = Tuple::new(vec![crate::Value::Int4(1), crate::Value::Int4(100)]);
            Ok(Some((Some(tuple), row_bytes.clone(), Some(100), None)))
        };
        let (pos1, neg1) = match tx1_row_locks
            .try_claim_escrow(tx1.transaction_id(), "esc_err", 1, 1, true, 10, 1, load_row)
            .unwrap()
        {
            crate::storage::row_locks::EscrowClaimOutcome::Claimed { pos_added, neg_added } => (pos_added, neg_added),
            other => panic!("expected Claimed for tx1, got {other:?}"),
        };
        let (pos2, neg2) = match tx2_row_locks
            .try_claim_escrow(tx2.transaction_id(), "esc_err", 1, 1, true, 20, 1, load_row)
            .unwrap()
        {
            crate::storage::row_locks::EscrowClaimOutcome::Claimed { pos_added, neg_added } => (pos_added, neg_added),
            other => panic!("expected Claimed for tx2, got {other:?}"),
        };

        let mut tx1 = tx1;
        tx1.set_row_locks(Arc::clone(&tx1_row_locks), Arc::clone(&table_locks), Arc::clone(&clock));
        let mut tx2 = tx2;
        tx2.set_row_locks(Arc::clone(&tx2_row_locks), table_locks, clock);

        let delta = StagedEscrowDelta {
            table_name: "esc_err".to_string(),
            schema: Arc::clone(&schema),
            row_id: 1,
            col_idx: 1,
            is_int4: true,
            delta: 10,
            pos_added: pos1,
            neg_added: neg1,
            schema_gen: 1,
            affected_manual_indexes: Arc::from([]),
        };
        tx1.stage_escrow_delta(delta).unwrap();
        let snap = tx1.savepoint_snapshot();
        tx1.push_savepoint("sp".to_string(), snap, 0, 0);

        let err = tx1
            .discard_staged_for_table("esc_err")
            .expect_err("concurrent escrow claim must prevent silent promotion/discard");
        assert!(!err.to_string().is_empty());
        assert_eq!(tx1.staged_deltas.lock().len(), 1);
        assert_eq!(tx1.savepoints.read()[0].snapshot.staged_deltas_len, 1);

        let (restore_snap, _, _) = tx1.resolve_savepoint_target("sp").unwrap();
        tx1.rollback_to_savepoint(&restore_snap);
        assert_eq!(tx1.staged_deltas.lock().len(), 1);

        tx1.rollback().unwrap();
        tx2_row_locks.release_escrow_claim(
            tx2.transaction_id(),
            crate::storage::row_locks::RowKey::new("esc_err", 1),
            pos2,
            neg2,
            true,
        );
        tx2.rollback().unwrap();
    }

    #[test]
    fn promote_escrow_for_row_ceiling_failure_preserves_deltas_without_savepoint() {
        use crate::Schema;

        let config = Config::in_memory();
        let engine = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");
        let lock_manager = Arc::new(LockManager::new(25));
        let dirty_tracker = Arc::new(DirtyTracker::new());

        let schema = Arc::new(Schema::new(vec![
            crate::Column::new("id", crate::DataType::Int4).primary_key(),
            crate::Column::new("v", crate::DataType::Int4),
        ]));
        let row_key = escrow_data_key("esc_cap", 1);
        let row_bytes = bincode::serialize(&Tuple::new(vec![crate::Value::Int4(1), crate::Value::Int4(100)])).unwrap();
        engine.db.put(&row_key, &row_bytes).unwrap();

        let mut tx = Transaction::new_with_session(
            Arc::clone(&engine.db),
            Arc::clone(engine.write_gate()),
            engine.next_timestamp(),
            engine.snapshot_manager_arc(),
            SessionId(1),
            IsolationLevel::ReadCommitted,
            Arc::clone(&lock_manager),
            Arc::clone(&dirty_tracker),
        )
        .unwrap();
        let table_locks = crate::storage::table_locks::TableLocks::new(1, 25, None, Arc::new(AtomicU64::new(0)));
        let row_locks = Arc::new(crate::storage::row_locks::RowLocks::new());
        let clock = Arc::new(crate::storage::LogicalClock::new(1));
        let load_row = || {
            let tuple = Tuple::new(vec![crate::Value::Int4(1), crate::Value::Int4(100)]);
            Ok(Some((Some(tuple), row_bytes.clone(), Some(100), None)))
        };
        let (pos, neg) = match row_locks
            .try_claim_escrow(tx.transaction_id(), "esc_cap", 1, 1, true, 25, 1, load_row)
            .unwrap()
        {
            crate::storage::row_locks::EscrowClaimOutcome::Claimed { pos_added, neg_added } => (pos_added, neg_added),
            other => panic!("expected Claimed, got {other:?}"),
        };
        tx.set_row_locks(Arc::clone(&row_locks), table_locks, Arc::clone(&clock));

        tx.stage_escrow_delta(StagedEscrowDelta {
            table_name: "esc_cap".to_string(),
            schema,
            row_id: 1,
            col_idx: 1,
            is_int4: true,
            delta: 25,
            pos_added: pos,
            neg_added: neg,
            schema_gen: 1,
            affected_manual_indexes: Arc::from([]),
        })
        .unwrap();

        engine.debug_set_write_group_ceiling(Some(1));
        let err = tx
            .promote_escrow_for_row("esc_cap", 1)
            .expect_err("promote must fail under write-group ceiling");
        engine.debug_set_write_group_ceiling(None);
        assert!(!err.to_string().is_empty());
        assert_eq!(tx.staged_deltas.lock().len(), 1);
        assert!(tx.has_staged_deltas.load(Ordering::Acquire));
        assert!(tx.write_set.is_empty());
        assert_eq!(tx.staged_bytes.load(Ordering::Relaxed), 0);

        let tx_id = tx.transaction_id();
        let row_key = crate::storage::row_locks::RowKey::new("esc_cap", 1);
        assert!(
            matches!(row_locks.holder("esc_cap", 1), Some(h) if h == tx_id),
            "failed promotion must preserve the existing escrow claim holder"
        );
        tx.rollback().unwrap();
        assert!(
            row_locks.holder("esc_cap", 1).is_none(),
            "rollback after failed promote_escrow_for_row must not leak row lock"
        );

        let mut tx2 = Transaction::new_with_session(
            Arc::clone(&engine.db),
            Arc::clone(engine.write_gate()),
            engine.next_timestamp(),
            engine.snapshot_manager_arc(),
            SessionId(2),
            IsolationLevel::ReadCommitted,
            Arc::clone(&lock_manager),
            Arc::clone(&dirty_tracker),
        )
        .unwrap();
        let tl2 = crate::storage::table_locks::TableLocks::new(1, 25, None, Arc::new(AtomicU64::new(0)));
        let bounds = tl2.row_lock_bounds();
        tx2.set_row_locks(Arc::clone(&row_locks), tl2, Arc::clone(&clock));
        assert!(
            row_locks.lock(tx2.transaction_id(), "esc_cap", 1, bounds).unwrap(),
            "tx2 must acquire lock immediately without leaking Exclusive lock"
        );
        row_locks.unlock(tx2.transaction_id(), row_key);
        tx2.rollback().unwrap();
    }

    #[test]
    fn promote_escrow_for_row_savepoint_error_reverts_lock_and_allows_commit_or_rollback() {
        use crate::Schema;

        for do_commit in [true, false] {
            let config = Config::in_memory();
            let engine = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");
            let lock_manager = Arc::new(LockManager::new(25));
            let dirty_tracker = Arc::new(DirtyTracker::new());

            let schema = Arc::new(Schema::new(vec![
                crate::Column::new("id", crate::DataType::Int4).primary_key(),
                crate::Column::new("v", crate::DataType::Int4),
            ]));
            let row_key = escrow_data_key("esc_sp_err", 1);
            let row_bytes =
                bincode::serialize(&Tuple::new(vec![crate::Value::Int4(1), crate::Value::Int4(100)])).unwrap();
            engine.db.put(&row_key, &row_bytes).unwrap();

            let mut tx = Transaction::new_with_session(
                Arc::clone(&engine.db),
                Arc::clone(engine.write_gate()),
                engine.next_timestamp(),
                engine.snapshot_manager_arc(),
                SessionId(1),
                IsolationLevel::ReadCommitted,
                Arc::clone(&lock_manager),
                Arc::clone(&dirty_tracker),
            )
            .unwrap();
            let table_locks = crate::storage::table_locks::TableLocks::new(1, 25, None, Arc::new(AtomicU64::new(0)));
            let row_locks = Arc::new(crate::storage::row_locks::RowLocks::new());
            let clock = Arc::new(crate::storage::LogicalClock::new(1));
            let load_row = || {
                let tuple = Tuple::new(vec![crate::Value::Int4(1), crate::Value::Int4(100)]);
                Ok(Some((Some(tuple), row_bytes.clone(), Some(100), None)))
            };
            let (pos1, neg1) = match row_locks
                .try_claim_escrow(tx.transaction_id(), "esc_sp_err", 1, 1, true, 25, 1, load_row)
                .unwrap()
            {
                crate::storage::row_locks::EscrowClaimOutcome::Claimed { pos_added, neg_added } => {
                    (pos_added, neg_added)
                }
                other => panic!("expected Claimed, got {other:?}"),
            };
            tx.set_row_locks(Arc::clone(&row_locks), table_locks, Arc::clone(&clock));
            tx.stage_escrow_delta(StagedEscrowDelta {
                table_name: "esc_sp_err".to_string(),
                schema: Arc::clone(&schema),
                row_id: 1,
                col_idx: 1,
                is_int4: true,
                delta: 25,
                pos_added: pos1,
                neg_added: neg1,
                schema_gen: 1,
                affected_manual_indexes: Arc::from([]),
            })
            .unwrap();

            let sp = tx.savepoint_snapshot();
            let (pos2, neg2) = match row_locks
                .try_claim_escrow(tx.transaction_id(), "esc_sp_err", 1, 1, true, 10, 1, load_row)
                .unwrap()
            {
                crate::storage::row_locks::EscrowClaimOutcome::Claimed { pos_added, neg_added } => {
                    (pos_added, neg_added)
                }
                other => panic!("expected Claimed, got {other:?}"),
            };
            tx.stage_escrow_delta(StagedEscrowDelta {
                table_name: "esc_sp_err".to_string(),
                schema: Arc::clone(&schema),
                row_id: 1,
                col_idx: 1,
                is_int4: true,
                delta: 10,
                pos_added: pos2,
                neg_added: neg2,
                schema_gen: 1,
                affected_manual_indexes: Arc::from([]),
            })
            .unwrap();

            engine.debug_set_write_group_ceiling(Some(1));
            let err = tx
                .promote_escrow_for_row("esc_sp_err", 1)
                .expect_err("promote must fail under write-group ceiling");
            engine.debug_set_write_group_ceiling(None);
            assert!(!err.to_string().is_empty());

            // Lock must still be owned in Escrow state (not leaked Exclusive).
            assert_eq!(row_locks.holder("esc_sp_err", 1), Some(tx.transaction_id()));
            tx.rollback_to_savepoint(&sp);
            tx.release_row_locks_after_savepoint(&sp);
            assert_eq!(tx.staged_deltas.lock().len(), 1);
            assert_eq!(row_locks.holder("esc_sp_err", 1), Some(tx.transaction_id()));

            if do_commit {
                tx.commit().unwrap();
                let stored = engine.db.get(&row_key).unwrap().unwrap();
                let decoded: Tuple = bincode::deserialize(&stored).unwrap();
                assert_eq!(decoded.values[1], crate::Value::Int4(125));
            } else {
                tx.rollback().unwrap();
            }

            assert!(
                row_locks.holder("esc_sp_err", 1).is_none(),
                "do_commit={do_commit}: lock must be completely released after transaction end"
            );

            let mut tx2 = Transaction::new_with_session(
                Arc::clone(&engine.db),
                Arc::clone(engine.write_gate()),
                engine.next_timestamp(),
                engine.snapshot_manager_arc(),
                SessionId(2),
                IsolationLevel::ReadCommitted,
                Arc::clone(&lock_manager),
                Arc::clone(&dirty_tracker),
            )
            .unwrap();
            let tl2 = crate::storage::table_locks::TableLocks::new(1, 25, None, Arc::new(AtomicU64::new(0)));
            let bounds = tl2.row_lock_bounds();
            tx2.set_row_locks(Arc::clone(&row_locks), tl2, Arc::clone(&clock));
            assert!(row_locks.lock(tx2.transaction_id(), "esc_sp_err", 1, bounds).unwrap());
            row_locks.unlock(
                tx2.transaction_id(),
                crate::storage::row_locks::RowKey::new("esc_sp_err", 1),
            );
            tx2.rollback().unwrap();
        }
    }
}
