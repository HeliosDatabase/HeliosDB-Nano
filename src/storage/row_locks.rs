//! Spec R5.4 (P12): per-row write locks, and the per-table change epochs that tell a
//! statement whether a row it read can have moved since.
//!
//! # Why
//!
//! An UPDATE reads a row, computes the new image from it and writes the image back.
//! Two statements doing that to one row at once both read the same old image, and
//! the second write throws the first away: three clients running
//! `UPDATE t SET n = n + 1 WHERE id = 1` were told 576 times that their increment
//! had committed, and the counter ended at 426. R5.1's table lock does not order
//! them: every writer of a table holds it shared. PostgreSQL's READ COMMITTED does
//! not lose those: an UPDATE or DELETE locks each row it is about to change until
//! its transaction ends, a second writer of the row waits for the first, and then
//! evaluates its WHERE clause and its assignments again over the row the first one
//! committed (EvalPlanQual). This module is that lock.
//!
//! # The protocol
//!
//! A writer of an existing row (UPDATE, DELETE, the `ON CONFLICT DO UPDATE` leg, the
//! fast PK paths) takes the row's lock for its owner before it computes the new
//! image, and holds it until its write is visible: a transaction until its commit
//! has been applied (or until it ends), a fast path until its one write group has
//! been applied. The image it changes is the one committed when it held the lock.
//! Re-reading every row under its lock would cost a point read per row of a bulk
//! UPDATE, so the table's change epoch decides: the statement loads it BEFORE it
//! reads its rows, and every writer bumps it AFTER its write is visible and BEFORE it
//! lets its row locks go. A row the statement read before somebody else's write was
//! visible is then always found stale, once its lock is held:
//!
//! ```text
//! writer:   write (visible); bump epoch;          unlock rows
//! reader:   load epoch;      read rows;            lock row; load epoch again
//! ```
//!
//! The unlock and the lock are one mutex, so the second load sees the bump. If the
//! reader's first load already saw it, its read came after the write. An unchanged
//! epoch proves the row read is the row committed; a moved one only says "read it
//! again", so a collision of two tables' epoch slots costs a read, never a lost write.
//!
//! A transaction that validates (REPEATABLE READ, SERIALIZABLE, the embedded handle's
//! own transactions) does not re-evaluate: a row that moved under it is a
//! serialization failure, 40001, as in PostgreSQL. Its first-committer-wins check at
//! COMMIT stays as it was.
//!
//! # Waiting
//!
//! A waiter sleeps on its shard's condition variable, off the async workers
//! ([`crate::runtime_offload::off_worker`]), bounded like a table-lock wait: the
//! session's `lock_timeout` (55P03, [`Error::row_lock_timeout`]), its
//! `statement_timeout`, counted from the statement's start, and a cancel request
//! (57014). A wait that would close a cycle of waiters is a deadlock (40P01), refused
//! at once to the waiter that closes it.
//! An owner only waits for one row at a time, and lets its rows go only when it ends,
//! so the graph's edges always point at owners that are still running, or at owners
//! that ended and can no longer wait for anything: a stale edge never makes a cycle.
//!
//! # Lock order
//!
//! Inside the statement-long locks of `storage::branch_freeze` ("Lock order", 2): a
//! statement holds its table locks before it reads, so before any row lock, and holds
//! no stripe, registry or hook lock of the freeze while it waits for a row. Within one
//! shard the shard's mutex is taken before the wait graph's, never the other way.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::{Condvar, Mutex, RwLock};

use crate::{Error, Result};

fn current_backend_pid() -> i32 {
    crate::session_scoped_state_tls().map_or(0, |s| s.backend_pid())
}

fn now_unix_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

/// How many independently locked maps the rows are spread over.
const SHARDS: usize = 256;

/// How many change epochs the tables are spread over.
const EPOCH_SLOTS: usize = 1024;

/// The longest a waiter sleeps before it looks at its deadlines and the cancel flag.
const WAIT_TICK: Duration = Duration::from_millis(50);

/// The longest chain of waiters the deadlock check follows.
const MAX_WAIT_CHAIN: usize = 128;

/// Mixed into a table's hash for the keys of its unique values ([`RowKey::unique_value`]),
/// so they never meet its rows' keys.
const UNIQUE_VALUE_SPACE: u64 = 0x756e_6971_7565_5f76;

/// Mixed into a table's hash, with the level, for the rows of a branch level
/// ([`RowKey::on_level`]), so they never meet main's.
const BRANCH_LEVEL_SPACE: u64 = 0x6272_616e_6368_5f6c;

/// Owners of fast-path writes, which have no transaction: above every transaction id
/// (`storage::transaction`'s counter starts at 1 and counts up), so the two never meet.
static NEXT_STATEMENT_OWNER: AtomicU64 = AtomicU64::new(1 << 62);

/// A fresh owner for one fast-path write.
pub fn statement_owner() -> u64 {
    NEXT_STATEMENT_OWNER.fetch_add(1, Ordering::Relaxed)
}

/// This thread's identity for [`RowLocks::bind_owner_to_this_thread`]: never 0, never
/// handed to another thread, not reused after the thread ends.
fn current_thread_token() -> u64 {
    static NEXT_THREAD_TOKEN: AtomicU64 = AtomicU64::new(1);
    thread_local! {
        static THREAD_TOKEN: u64 = NEXT_THREAD_TOKEN.fetch_add(1, Ordering::Relaxed);
    }
    THREAD_TOKEN.with(|token| *token)
}

/// FNV-1a: a table's identity in a key and its epoch slot. A collision over-locks or
/// costs a read; it never lets two writers of one row through.
fn table_hash(table: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in table.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Spec R5.4 (review F5): a branch level's table, as the row locks and the change
/// epochs know it: its own lock space and epoch slot, apart from main's table of the
/// same name and from every other level's.
fn level_table_hash(level: u64, table: &str) -> u64 {
    table_hash(table) ^ level.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ BRANCH_LEVEL_SPACE
}

/// One row's identity: the hash of its table's name (and, on a branch, its level) and
/// its row id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RowKey {
    table: u64,
    row: u64,
}

impl RowKey {
    /// The key of row `row_id` of `table`.
    pub fn new(table: &str, row_id: u64) -> Self {
        Self {
            table: table_hash(table),
            row: row_id,
        }
    }

    /// Spec R5.4 (review F5): the key of row `row_id` of `table` on branch level `level`
    /// (a branch's own rows and the ones it inherited, as the branch writes them).
    pub fn on_level(level: u64, table: &str, row_id: u64) -> Self {
        Self {
            table: level_table_hash(level, table),
            row: row_id,
        }
    }

    /// Spec R5.4 (review F6): the key of one value of a unique key of `table`, `encoded`
    /// (the columns and the values, see `EmbeddedDatabase::lock_upsert_arbiter_keys`),
    /// apart from every row's key. An `INSERT … ON CONFLICT` holds the value it
    /// arbitrates on from its conflict check until its transaction ends, so a second
    /// upsert of the same new value waits for the first and then takes its DO UPDATE
    /// (or DO NOTHING) instead of losing the race to insert it (23505) or finding a
    /// row that is not there yet (40001). A hash collision only makes two upserts
    /// wait for each other.
    pub fn unique_value(table: &str, encoded: &[u8]) -> Self {
        let mut value: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in encoded {
            value ^= u64::from(*byte);
            value = value.wrapping_mul(0x0000_0100_0000_01b3);
        }
        Self {
            table: table_hash(table) ^ UNIQUE_VALUE_SPACE,
            row: value,
        }
    }

    fn shard(self) -> usize {
        let mixed = self.table ^ self.row.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        (mixed % SHARDS as u64) as usize
    }
}

/// Strength of a row-level lock (`SELECT ... FOR SHARE` vs `FOR UPDATE` / DML).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RowLockMode {
    /// Shared row lock (`FOR SHARE`, `FOR KEY SHARE`): compatible with other `Share` holders,
    /// blocks `Update` from other owners.
    Share,
    /// Exclusive row lock (`FOR UPDATE`, `FOR NO KEY UPDATE`, `UPDATE`, `DELETE`): blocks all
    /// other owners (`Share` and `Update`).
    Update,
}

/// Contention behavior for `SELECT ... FOR UPDATE / FOR SHARE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RowLockWaitPolicy {
    /// Wait bounded by `lock_timeout` and `statement_timeout`.
    Wait,
    /// Fail immediately with SQLSTATE `55P03` (`NOWAIT`).
    NoWait,
    /// Skip rows currently locked in an incompatible mode (`SKIP LOCKED`).
    SkipLocked,
}

/// Result of attempting to acquire a row lock under [`RowLockWaitPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowLockOutcome {
    /// A new lock entry was added for `owner` (caller must record `key` for unlock).
    Acquired,
    /// `owner` already held a sufficient lock (or upgraded its sole `Share` hold in place).
    AlreadyHeld,
    /// `SkipLocked` skipped an incompatibly-held row.
    Skipped,
}

/// Read-only snapshot of one held or awaited row lock (`pg_locks` / `hdb_locks`).
#[derive(Debug, Clone)]
pub struct RowLockSnapshot {
    pub table_hash: u64,
    pub table_name: Option<String>,
    pub row_id: u64,
    pub owner: u64,
    pub pid: i32,
    pub is_transaction: bool,
    pub mode: &'static str,
    pub granted: bool,
    pub wait_start_us: Option<i64>,
}

/// Outcome of attempting to reserve an O'Neil Escrow delta claim on a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EscrowClaimOutcome {
    /// Claim granted inside type overflow bounds; delta bounds deltas recorded.
    Claimed { pos_added: i128, neg_added: i128 },
    /// Committed row does not exist.
    RowMissing,
    /// Contended by an incompatible lock, null value, or potential overflow; caller falls back to `RowLock`.
    Fallback,
}

enum EscrowCommitTry {
    Busy,
    Acquired(Option<(crate::Tuple, Vec<u8>)>),
}

#[derive(Debug)]
struct EscrowHoldState {
    col_idx: usize,
    is_int4: bool,
    committed_val: i64,
    sum_pos_claims: i128,
    sum_neg_claims: i128,
    claims: Vec<(u64, i32)>,
    commit_holder: Option<(u64, i32)>,
}

impl EscrowHoldState {
    fn check_and_add(&mut self, owner: u64, pid: i32, delta: i64) -> Option<(i128, i128)> {
        let pos_add = i128::from(delta.max(0));
        let neg_add = i128::from(delta.min(0));
        let next_pos = self.sum_pos_claims.checked_add(pos_add)?;
        let next_neg = self.sum_neg_claims.checked_add(neg_add)?;
        let base = i128::from(self.committed_val);
        let min_possible = base.checked_add(next_neg)?;
        let max_possible = base.checked_add(next_pos)?;
        let (type_min, type_max) = if self.is_int4 {
            (i128::from(i32::MIN), i128::from(i32::MAX))
        } else {
            (i128::from(i64::MIN), i128::from(i64::MAX))
        };
        if min_possible < type_min || max_possible > type_max {
            return None;
        }
        self.sum_pos_claims = next_pos;
        self.sum_neg_claims = next_neg;
        if !self.claims.iter().any(|&(h, _)| h == owner) {
            self.claims.push((owner, pid));
        }
        Some((pos_add, neg_add))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CachedEscrowRow {
    pub non_escrow_epoch: u64,
    pub schema_gen: u64,
    pub col_idx: usize,
    pub is_int4: bool,
    pub committed_val: i64,
    pub tuple: crate::Tuple,
    pub raw_bytes: Vec<u8>,
}

const ESCROW_SHARD_CACHE_CAP: usize = 256;

#[derive(Debug)]
enum LockHolders {
    Exclusive { owner: u64, pid: i32 },
    Shared(Vec<(u64, i32)>),
    Escrow(Box<EscrowHoldState>),
}

#[derive(Debug, Clone)]
struct RowWaiter {
    owner: u64,
    pid: i32,
    key: RowKey,
    table_name: String,
    row_id: u64,
    mode: RowLockMode,
    wait_start_us: i64,
    escrow_commit: bool,
}

#[derive(Debug, Default)]
struct ShardState {
    /// Row -> current holder(s).
    rows: HashMap<RowKey, LockHolders>,
    /// Bounded hot committed base-row cache for O'Neil Escrow updates.
    escrow_cache: HashMap<RowKey, CachedEscrowRow>,
    /// Owners sleeping on this shard's condition variable.
    waiting: usize,
    /// Contended waiters currently sleeping on this shard.
    waiters: Vec<RowWaiter>,
}

#[derive(Debug, Default)]
struct Shard {
    state: Mutex<ShardState>,
    released: Condvar,
}

/// What a waiter is bounded by.
#[derive(Debug, Clone, Copy)]
pub struct RowLockBounds {
    /// `lock_timeout`: 55P03 after it.
    pub lock_timeout: Duration,
    /// When the statement's `statement_timeout` runs out: 57014 then. Counted from the
    /// start of the STATEMENT where it is known (review F12; `TableLocks::row_lock_bounds`),
    /// as PostgreSQL bounds the whole statement: a statement that reached the wait
    /// 0.4 s in with a 500 ms timeout used to wait until 0.9 s.
    pub statement_deadline: Option<Instant>,
}

/// The row write locks and change epochs of one engine.
#[derive(Debug)]
pub struct RowLocks {
    shards: Box<[Shard]>,
    /// Waiter -> the owner it waits for: edges of the wait graph, while contended.
    waits_for: Mutex<HashMap<u64, u64>>,
    epochs: Box<[AtomicU64]>,
    /// Change epoch counting ONLY mutations that did NOT update SMFI in-place.
    untracked_epochs: Box<[AtomicU64]>,
    /// Change epoch bumped ONLY by non-escrow mutations (normal UPDATE/DELETE/INSERT/DDL),
    /// keeping `escrow_cache` warm across consecutive escrow-only commits.
    non_escrow_epochs: Box<[AtomicU64]>,
    /// Tables where a transaction performed read-after-write after an escrow claim
    /// (bypassing escrow on that table on subsequent transactions).
    read_after_write_tables: RwLock<HashSet<String>>,
    /// Acquisitions that had to wait. A test surface.
    contended: AtomicU64,
    /// Waits refused as deadlocks. A test surface.
    deadlocks: AtomicU64,
    /// Owners only one thread can end -> that thread: the embedded handle's own
    /// transaction (`BEGIN` on the handle), whose `COMMIT` only the thread that opened
    /// it may run. A statement on that thread waiting for one of its rows would wait
    /// for itself.
    thread_bound: Mutex<HashMap<u64, u64>>,
    has_thread_bound: AtomicUsize,
}

impl Default for RowLocks {
    fn default() -> Self {
        Self::new()
    }
}

impl RowLocks {
    /// No row locked, every epoch at zero.
    pub fn new() -> Self {
        Self {
            shards: (0..SHARDS).map(|_| Shard::default()).collect(),
            waits_for: Mutex::new(HashMap::new()),
            epochs: (0..EPOCH_SLOTS).map(|_| AtomicU64::new(0)).collect(),
            untracked_epochs: (0..EPOCH_SLOTS).map(|_| AtomicU64::new(0)).collect(),
            non_escrow_epochs: (0..EPOCH_SLOTS).map(|_| AtomicU64::new(0)).collect(),
            read_after_write_tables: RwLock::new(HashSet::new()),
            contended: AtomicU64::new(0),
            deadlocks: AtomicU64::new(0),
            thread_bound: Mutex::new(HashMap::new()),
            has_thread_bound: AtomicUsize::new(0),
        }
    }

    /// `owner` can only be ended by the calling thread (see `thread_bound`).
    pub fn bind_owner_to_this_thread(&self, owner: u64) {
        let mut guard = self.thread_bound.lock();
        if guard.insert(owner, current_thread_token()).is_none() {
            self.has_thread_bound.fetch_add(1, Ordering::Release);
        }
    }

    /// `owner` ended.
    pub fn unbind_owner(&self, owner: u64) {
        if self.has_thread_bound.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut guard = self.thread_bound.lock();
        if guard.remove(&owner).is_some() {
            self.has_thread_bound.fetch_sub(1, Ordering::Release);
        }
    }

    /// Is `holder` an owner only this thread can end? Asked on contention only.
    #[inline]
    fn held_by_this_thread(&self, holder: u64) -> bool {
        if self.has_thread_bound.load(Ordering::Acquire) == 0 {
            return false;
        }
        self.thread_bound.lock().get(&holder) == Some(&current_thread_token())
    }

    /// In range: `RowKey::shard` is modulo the slice's length.
    #[inline]
    #[allow(clippy::indexing_slicing)]
    fn shard(&self, key: RowKey) -> &Shard {
        &self.shards[key.shard()]
    }

    /// In range: modulo the slice's length.
    #[inline]
    fn epoch_slot(&self, table: &str) -> &AtomicU64 {
        self.epoch_slot_of(table_hash(table))
    }

    /// In range: modulo the slice's length.
    #[inline]
    #[allow(clippy::indexing_slicing)]
    fn epoch_slot_of(&self, hash: u64) -> &AtomicU64 {
        &self.epochs[(hash % EPOCH_SLOTS as u64) as usize]
    }

    /// Spec R5.4 (review F5): [`Self::table_epoch`] of `table` on branch level `level`.
    #[inline]
    pub fn table_epoch_on_level(&self, level: u64, table: &str) -> u64 {
        self.epoch_slot_of(level_table_hash(level, table))
            .load(Ordering::SeqCst)
    }

    /// Spec R5.4 (review F5): [`Self::changed_since`] of `table` on branch level `level`.
    #[inline]
    pub fn changed_since_on_level(&self, level: u64, table: &str, epoch: u64) -> bool {
        self.table_epoch_on_level(level, table) != epoch
    }

    /// Spec R5.4 (review F5): [`Self::note_rows_changed`] of `table` on branch level
    /// `level`.
    #[inline]
    pub fn note_rows_changed_on_level(&self, level: u64, table: &str) {
        self.epoch_slot_of(level_table_hash(level, table))
            .fetch_add(1, Ordering::SeqCst);
    }

    /// `table`'s change epoch. Load it BEFORE reading the rows a statement may change
    /// (module documentation).
    #[inline]
    pub fn table_epoch(&self, table: &str) -> u64 {
        self.epoch_slot(table).load(Ordering::SeqCst)
    }

    /// Has a row of `table` (or of a table sharing its slot) been changed since
    /// `epoch` was loaded? Asked once the row's lock is held.
    #[inline]
    pub fn changed_since(&self, table: &str, epoch: u64) -> bool {
        self.table_epoch(table) != epoch
    }

    /// Rows of `table` changed and the change is visible. Call BEFORE the writer's row
    /// locks are released (module documentation).
    #[inline]
    pub fn note_rows_changed(&self, table: &str) {
        let hash = table_hash(table);
        self.epoch_slot_of(hash).fetch_add(1, Ordering::SeqCst);
        self.untracked_epoch_slot_of(hash).fetch_add(1, Ordering::SeqCst);
        self.non_escrow_epoch_slot_of(hash).fetch_add(1, Ordering::SeqCst);
    }

    /// Rows of `table` changed AND SMFI updated its in-place structures
    /// before releasing the row lock, so `untracked_epochs` stays unchanged.
    #[inline]
    pub fn note_rows_changed_smfi_tracked(&self, table: &str) {
        let hash = table_hash(table);
        self.epoch_slot_of(hash).fetch_add(1, Ordering::SeqCst);
        self.non_escrow_epoch_slot_of(hash).fetch_add(1, Ordering::SeqCst);
    }

    /// Rows of `table` changed solely via Escrow commits (leaving `non_escrow_epochs`
    /// untouched so hot `escrow_cache` entries updated by `finish_escrow_commit` remain valid).
    #[inline]
    pub fn note_rows_changed_escrow_only(&self, table: &str) {
        let hash = table_hash(table);
        self.epoch_slot_of(hash).fetch_add(1, Ordering::SeqCst);
        self.untracked_epoch_slot_of(hash).fetch_add(1, Ordering::SeqCst);
    }

    /// Escrow-only variant when SMFI was also updated in-place.
    #[inline]
    pub fn note_rows_changed_escrow_smfi_tracked(&self, table: &str) {
        self.epoch_slot(table).fetch_add(1, Ordering::SeqCst);
    }

    /// Monotonic counter of main-branch mutations on `table` that bypassed SMFI in-place maintenance.
    #[inline]
    pub fn untracked_table_epoch(&self, table: &str) -> u64 {
        self.untracked_epoch_slot_of(table_hash(table)).load(Ordering::SeqCst)
    }

    /// Monotonic counter of non-escrow main-branch mutations on `table`.
    #[inline]
    pub fn non_escrow_table_epoch(&self, table: &str) -> u64 {
        self.non_escrow_epoch_slot_of(table_hash(table)).load(Ordering::SeqCst)
    }

    #[inline]
    #[allow(clippy::indexing_slicing)]
    fn untracked_epoch_slot_of(&self, hash: u64) -> &AtomicU64 {
        &self.untracked_epochs[(hash % EPOCH_SLOTS as u64) as usize]
    }

    #[inline]
    #[allow(clippy::indexing_slicing)]
    fn non_escrow_epoch_slot_of(&self, hash: u64) -> &AtomicU64 {
        &self.non_escrow_epochs[(hash % EPOCH_SLOTS as u64) as usize]
    }

    #[inline]
    pub fn is_read_after_write_table(&self, table: &str) -> bool {
        let guard = self.read_after_write_tables.read();
        !guard.is_empty() && guard.contains(table)
    }

    pub fn mark_read_after_write_table(&self, table: &str) {
        if self.read_after_write_tables.read().contains(table) {
            return;
        }
        self.read_after_write_tables.write().insert(table.to_string());
    }

    /// Acquisitions that had to wait, so far.
    pub fn contended(&self) -> u64 {
        self.contended.load(Ordering::Relaxed)
    }

    /// Waits refused as deadlocks, so far.
    pub fn deadlocks(&self) -> u64 {
        self.deadlocks.load(Ordering::Relaxed)
    }

    /// Non-blocking check whether `(table, row_id)` is currently locked by any owner other than `owner`.
    #[inline]
    pub fn is_row_locked_by_other(&self, table: &str, row_id: u64, owner: u64) -> bool {
        let key = RowKey::new(table, row_id);
        let state = self.shard(key).state.lock();
        match state.rows.get(&key) {
            None => false,
            Some(LockHolders::Exclusive { owner: holder, .. }) => *holder != owner,
            Some(LockHolders::Shared(list)) => list.iter().any(|&(h, _)| h != owner),
            Some(LockHolders::Escrow(esc)) => {
                esc.commit_holder.is_some_and(|(h, _)| h != owner) || esc.claims.iter().any(|&(h, _)| h != owner)
            }
        }
    }

    /// Lock row `row_id` of `table` for `owner`, waiting for another owner's hold to
    /// end. `Ok(true)` when this call took it, `Ok(false)` when `owner` held it already.
    pub fn lock(&self, owner: u64, table: &str, row_id: u64, bounds: RowLockBounds) -> Result<bool> {
        self.lock_key(owner, RowKey::new(table, row_id), table, row_id, bounds)
    }

    /// Spec R5.4 (review F6): [`Self::lock`] for any key, a row's or a unique value's
    /// ([`RowKey::unique_value`]). `row_id` only names it in an error.
    pub fn lock_key(&self, owner: u64, key: RowKey, table: &str, row_id: u64, bounds: RowLockBounds) -> Result<bool> {
        Ok(matches!(
            self.lock_key_with_mode(
                owner,
                key,
                table,
                row_id,
                RowLockMode::Update,
                RowLockWaitPolicy::Wait,
                bounds,
            )?,
            RowLockOutcome::Acquired
        ))
    }

    /// Acquire `mode` on `key` for `owner` under `wait_policy`.
    #[allow(clippy::too_many_arguments)]
    pub fn lock_key_with_mode(
        &self,
        owner: u64,
        key: RowKey,
        table: &str,
        row_id: u64,
        mode: RowLockMode,
        wait_policy: RowLockWaitPolicy,
        bounds: RowLockBounds,
    ) -> Result<RowLockOutcome> {
        {
            let mut state = self.shard(key).state.lock();
            if let Some(outcome) = Self::try_acquire_in_shard(&mut state, owner, key, mode) {
                return Ok(outcome);
            }
            match wait_policy {
                RowLockWaitPolicy::SkipLocked => return Ok(RowLockOutcome::Skipped),
                RowLockWaitPolicy::NoWait => return Err(Error::row_lock_nowait(table, row_id)),
                RowLockWaitPolicy::Wait => {}
            }
        }
        self.lock_contended_with_mode(owner, key, table, row_id, mode, bounds)
    }

    #[inline]
    fn try_acquire_in_shard(
        state: &mut ShardState,
        owner: u64,
        key: RowKey,
        mode: RowLockMode,
    ) -> Option<RowLockOutcome> {
        let pid = current_backend_pid();
        match state.rows.get_mut(&key) {
            None => {
                let entry = match mode {
                    RowLockMode::Update => LockHolders::Exclusive { owner, pid },
                    RowLockMode::Share => LockHolders::Shared(vec![(owner, pid)]),
                };
                state.rows.insert(key, entry);
                Some(RowLockOutcome::Acquired)
            }
            Some(LockHolders::Exclusive { owner: holder, .. }) => {
                if *holder == owner {
                    Some(RowLockOutcome::AlreadyHeld)
                } else {
                    None
                }
            }
            Some(holders @ LockHolders::Shared(_)) => match mode {
                RowLockMode::Share => {
                    if let LockHolders::Shared(list) = holders {
                        if list.iter().any(|&(h, _)| h == owner) {
                            Some(RowLockOutcome::AlreadyHeld)
                        } else {
                            list.push((owner, pid));
                            Some(RowLockOutcome::Acquired)
                        }
                    } else {
                        None
                    }
                }
                RowLockMode::Update => {
                    let sole_owner = matches!(holders, LockHolders::Shared(list) if matches!(list.as_slice(), [(h, _)] if *h == owner));
                    if sole_owner {
                        *holders = LockHolders::Exclusive { owner, pid };
                        Some(RowLockOutcome::AlreadyHeld)
                    } else {
                        None
                    }
                }
            },
            Some(holders @ LockHolders::Escrow(_)) => {
                let sole_owner = matches!(
                    holders,
                    LockHolders::Escrow(esc)
                        if !esc.claims.iter().any(|&(h, _)| h != owner)
                            && esc.commit_holder.is_none_or(|(h, _)| h == owner)
                );
                if sole_owner {
                    state.escrow_cache.remove(&key);
                    *holders = LockHolders::Exclusive { owner, pid };
                    Some(RowLockOutcome::Acquired)
                } else {
                    None
                }
            }
        }
    }

    fn blockers_of(state: &ShardState, key: RowKey, owner: u64) -> Vec<u64> {
        match state.rows.get(&key) {
            None => Vec::new(),
            Some(LockHolders::Exclusive { owner: h, .. }) => {
                if *h == owner {
                    Vec::new()
                } else {
                    vec![*h]
                }
            }
            Some(LockHolders::Shared(list)) => list.iter().map(|&(h, _)| h).filter(|&h| h != owner).collect(),
            Some(LockHolders::Escrow(esc)) => {
                let mut out: Vec<u64> = esc.claims.iter().map(|&(h, _)| h).filter(|&h| h != owner).collect();
                if let Some((h, _)) = esc.commit_holder {
                    if h != owner && !out.contains(&h) {
                        out.push(h);
                    }
                }
                out
            }
        }
    }

    /// Another owner holds an incompatible lock on the row.
    #[cold]
    fn lock_contended_with_mode(
        &self,
        owner: u64,
        key: RowKey,
        table: &str,
        row_id: u64,
        mode: RowLockMode,
        bounds: RowLockBounds,
    ) -> Result<RowLockOutcome> {
        self.contended.fetch_add(1, Ordering::Relaxed);
        let shard = self.shard(key);
        let started = Instant::now();
        let wait_started_us = now_unix_micros();
        let waiter_pid = current_backend_pid();
        let statement_deadline = bounds.statement_deadline;
        let _wait_event = crate::session::scoped::SessionScopedState::enter_current_wait("Lock", "tuple");
        crate::runtime_offload::off_worker(|| {
            let mut state = shard.state.lock();
            state.waiters.push(RowWaiter {
                owner,
                pid: waiter_pid,
                key,
                table_name: table.to_string(),
                row_id,
                mode,
                wait_start_us: wait_started_us,
                escrow_commit: false,
            });
            let mut last_recorded_blocker: Option<u64> = None;
            let outcome = loop {
                if let Some(acquired) = Self::try_acquire_in_shard(&mut state, owner, key, mode) {
                    break Ok(acquired);
                }
                let blockers = Self::blockers_of(&state, key, owner);
                let Some(&first_blocker) = blockers.first() else {
                    continue;
                };
                if blockers.iter().any(|&h| self.held_by_this_thread(h)) {
                    break Err(Error::row_held_by_this_threads_transaction(table, row_id));
                }
                if let Some(scoped) = crate::session_scoped_state_tls() {
                    if scoped.is_terminated() {
                        let _ = crate::session_take_cancel_request();
                        break Err(Error::query_execution(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE));
                    }
                }
                if crate::session_take_cancel_request() {
                    break Err(Error::query_cancelled(format!(
                        "canceling statement due to user request while waiting for a lock on a row of table {table}"
                    )));
                }
                if let Err(role_err) = crate::session::role_limits::check_role_statement_timeout() {
                    break Err(role_err);
                }
                if statement_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                    break Err(Error::query_timeout(format!(
                        "canceling statement due to statement timeout while waiting for a lock on a row of table \
                         {table}"
                    )));
                }
                if blockers.len() > 1 || last_recorded_blocker != Some(first_blocker) {
                    if blockers.iter().any(|&h| self.closes_cycle(owner, h)) {
                        self.deadlocks.fetch_add(1, Ordering::Relaxed);
                        break Err(Error::deadlock(format!(
                            "detected deadlock: waiting for row {row_id} of table {table}, held by a transaction that \
                             waits, directly or through others, for a row this one holds; retry the transaction"
                        )));
                    }
                    if blockers.len() > 1 {
                        let _ = self.closes_cycle(owner, first_blocker);
                    }
                    last_recorded_blocker = Some(first_blocker);
                } else if self.chain_reaches_owner(first_blocker, owner) {
                    self.deadlocks.fetch_add(1, Ordering::Relaxed);
                    break Err(Error::deadlock(format!(
                        "detected deadlock: waiting for row {row_id} of table {table}, held by a transaction that \
                         waits, directly or through others, for a row this one holds; retry the transaction"
                    )));
                }
                let waited = started.elapsed();
                if waited >= bounds.lock_timeout {
                    break Err(Error::row_lock_timeout(table, row_id, waited));
                }
                let mut tick = WAIT_TICK.min(bounds.lock_timeout.saturating_sub(waited));
                if let Some(deadline) = statement_deadline {
                    tick = tick.min(deadline.saturating_duration_since(Instant::now()));
                }
                state.waiting += 1;
                let _ = shard.released.wait_for(&mut state, tick);
                state.waiting = state.waiting.saturating_sub(1);
            };
            if let Some(pos) = state.waiters.iter().position(|w| w.owner == owner && w.key == key) {
                state.waiters.swap_remove(pos);
            }
            if outcome.is_err() && state.waiting > 0 {
                shard.released.notify_all();
            }
            drop(state);
            if last_recorded_blocker.is_some() {
                self.waits_for.lock().remove(&owner);
            }
            outcome
        })
    }

    /// Record that `owner` waits for `holder`, and say whether that closes a cycle.
    /// A refused wait leaves no edge behind.
    fn closes_cycle(&self, owner: u64, holder: u64) -> bool {
        let mut graph = self.waits_for.lock();
        graph.insert(owner, holder);
        let mut current = holder;
        for _ in 0..MAX_WAIT_CHAIN {
            if current == owner {
                graph.remove(&owner);
                return true;
            }
            match graph.get(&current) {
                Some(next) => current = *next,
                None => return false,
            }
        }
        false
    }

    /// Check if `holder`'s wait chain now reaches `owner` without mutating `waits_for`.
    fn chain_reaches_owner(&self, holder: u64, owner: u64) -> bool {
        let graph = self.waits_for.lock();
        let mut current = holder;
        for _ in 0..MAX_WAIT_CHAIN {
            if current == owner {
                return true;
            }
            match graph.get(&current) {
                Some(next) => current = *next,
                None => return false,
            }
        }
        false
    }

    /// Let `owner`'s hold of `key` go (nothing if another owner holds it).
    pub fn unlock(&self, owner: u64, key: RowKey) {
        let shard = self.shard(key);
        let mut state = shard.state.lock();
        let mut released_any = false;
        let mut remove_entry = false;
        if let Some(holders) = state.rows.get_mut(&key) {
            match holders {
                LockHolders::Exclusive { owner: holder, .. } => {
                    if *holder == owner {
                        released_any = true;
                        remove_entry = true;
                    }
                }
                LockHolders::Shared(list) => {
                    if let Some(pos) = list.iter().position(|&(h, _)| h == owner) {
                        list.swap_remove(pos);
                        released_any = true;
                        remove_entry = list.is_empty();
                    }
                }
                LockHolders::Escrow(_) => {}
            }
        }
        if remove_entry {
            state.rows.remove(&key);
        }
        if released_any && state.waiting > 0 && state.waiters.iter().any(|w| w.key == key) {
            let single_exclusive_wakeup = remove_entry
                && state
                    .waiters
                    .iter()
                    .all(|w| w.key == key && w.mode == RowLockMode::Update);
            if single_exclusive_wakeup {
                shard.released.notify_one();
            } else {
                shard.released.notify_all();
            }
        }
    }

    /// Let every one of `keys` go, for `owner`.
    pub fn unlock_all(&self, owner: u64, keys: &[RowKey]) {
        for key in keys {
            self.unlock(owner, *key);
        }
    }

    /// Who holds row `row_id` of `table`, for the tests' handshakes.
    pub fn holder(&self, table: &str, row_id: u64) -> Option<u64> {
        let key = RowKey::new(table, row_id);
        match self.shard(key).state.lock().rows.get(&key) {
            None => None,
            Some(LockHolders::Exclusive { owner: h, .. }) => Some(*h),
            Some(LockHolders::Shared(list)) => list.first().map(|&(h, _)| h),
            Some(LockHolders::Escrow(esc)) => esc
                .commit_holder
                .map(|(h, _)| h)
                .or_else(|| esc.claims.first().map(|&(h, _)| h)),
        }
    }

    /// How many owners wait on any row right now, for the tests' handshakes.
    pub fn waiting(&self) -> usize {
        self.shards.iter().map(|shard| shard.state.lock().waiting).sum()
    }

    /// Main-branch table hash used in `RowKey`, for read-only catalog lock introspection.
    pub fn table_hash_for(table: &str) -> u64 {
        table_hash(table)
    }

    /// Branch-level table hash used in `RowKey`, for read-only catalog lock introspection.
    pub fn branch_table_hash_for(level: u64, table: &str) -> u64 {
        level_table_hash(level, table)
    }

    /// Read-only snapshot of all held and awaited row locks (`pg_locks` / `hdb_locks`).
    pub fn snapshot_locks(&self) -> Vec<RowLockSnapshot> {
        let mut out = Vec::new();
        let stmt_base: u64 = 1 << 62;
        for shard in &self.shards {
            let state = shard.state.lock();
            for (&key, holders) in &state.rows {
                match holders {
                    LockHolders::Exclusive { owner, pid } => {
                        out.push(RowLockSnapshot {
                            table_hash: key.table,
                            table_name: None,
                            row_id: key.row,
                            owner: *owner,
                            pid: *pid,
                            is_transaction: *owner < stmt_base,
                            mode: "ExclusiveLock",
                            granted: true,
                            wait_start_us: None,
                        });
                    }
                    LockHolders::Shared(list) => {
                        for &(owner, pid) in list {
                            out.push(RowLockSnapshot {
                                table_hash: key.table,
                                table_name: None,
                                row_id: key.row,
                                owner,
                                pid,
                                is_transaction: owner < stmt_base,
                                mode: "ShareLock",
                                granted: true,
                                wait_start_us: None,
                            });
                        }
                    }
                    LockHolders::Escrow(esc) => {
                        if let Some((owner, pid)) = esc.commit_holder {
                            out.push(RowLockSnapshot {
                                table_hash: key.table,
                                table_name: None,
                                row_id: key.row,
                                owner,
                                pid,
                                is_transaction: owner < stmt_base,
                                mode: "ExclusiveLock",
                                granted: true,
                                wait_start_us: None,
                            });
                        }
                        for &(owner, pid) in &esc.claims {
                            if esc.commit_holder.is_some_and(|(h, _)| h == owner) {
                                continue;
                            }
                            out.push(RowLockSnapshot {
                                table_hash: key.table,
                                table_name: None,
                                row_id: key.row,
                                owner,
                                pid,
                                is_transaction: owner < stmt_base,
                                mode: "RowExclusiveLock",
                                granted: true,
                                wait_start_us: None,
                            });
                        }
                    }
                }
            }
            for w in &state.waiters {
                out.push(RowLockSnapshot {
                    table_hash: w.key.table,
                    table_name: Some(w.table_name.clone()),
                    row_id: w.row_id,
                    owner: w.owner,
                    pid: w.pid,
                    is_transaction: w.owner < stmt_base,
                    mode: match w.mode {
                        RowLockMode::Update => "ExclusiveLock",
                        RowLockMode::Share => "ShareLock",
                    },
                    granted: false,
                    wait_start_us: (w.wait_start_us > 0).then_some(w.wait_start_us),
                });
            }
        }
        out
    }

    /// Backend PIDs currently blocking `waiter_pid` on any row lock (`pg_blocking_pids`).
    pub fn blocking_pids_of(&self, waiter_pid: i32) -> Vec<i32> {
        if waiter_pid <= 0 {
            return Vec::new();
        }
        let mut blockers = Vec::new();
        for shard in &self.shards {
            let state = shard.state.lock();
            for w in &state.waiters {
                if w.pid != waiter_pid {
                    continue;
                }
                if let Some(holders) = state.rows.get(&w.key) {
                    match holders {
                        LockHolders::Exclusive { owner, pid } => {
                            if *owner != w.owner && *pid > 0 && *pid != waiter_pid {
                                blockers.push(*pid);
                            }
                        }
                        LockHolders::Shared(list) => {
                            for &(owner, pid) in list {
                                if owner != w.owner && pid > 0 && pid != waiter_pid {
                                    blockers.push(pid);
                                }
                            }
                        }
                        LockHolders::Escrow(esc) => {
                            if let Some((owner, pid)) = esc.commit_holder {
                                if owner != w.owner && pid > 0 && pid != waiter_pid {
                                    blockers.push(pid);
                                }
                            }
                            for &(owner, pid) in &esc.claims {
                                if owner != w.owner && pid > 0 && pid != waiter_pid {
                                    blockers.push(pid);
                                }
                            }
                        }
                    }
                }
            }
        }
        blockers.sort_unstable();
        blockers.dedup();
        blockers
    }

    /// Reserve a commutative delta claim under O'Neil's Escrow method.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_claim_escrow<F>(
        &self,
        owner: u64,
        table: &str,
        row_id: u64,
        col_idx: usize,
        is_int4: bool,
        delta: i64,
        schema_gen: u64,
        load_committed: F,
    ) -> Result<EscrowClaimOutcome>
    where
        F: FnOnce() -> Result<Option<(crate::Tuple, Vec<u8>, Option<i64>)>>,
    {
        let key = RowKey::new(table, row_id);
        let shard = self.shard(key);
        let pid = current_backend_pid();
        let cur_epoch = self.non_escrow_table_epoch(table);

        {
            let mut state = shard.state.lock();
            match state.rows.get_mut(&key) {
                Some(LockHolders::Exclusive { .. } | LockHolders::Shared(_)) => {
                    return Ok(EscrowClaimOutcome::Fallback);
                }
                Some(LockHolders::Escrow(esc)) => {
                    if esc.col_idx != col_idx || esc.is_int4 != is_int4 {
                        return Ok(EscrowClaimOutcome::Fallback);
                    }
                    return Ok(match esc.check_and_add(owner, pid, delta) {
                        Some((pos_added, neg_added)) => EscrowClaimOutcome::Claimed { pos_added, neg_added },
                        None => EscrowClaimOutcome::Fallback,
                    });
                }
                None => {}
            }

            if let Some(cached) = state.escrow_cache.get(&key) {
                if cached.non_escrow_epoch == cur_epoch
                    && cached.schema_gen == schema_gen
                    && cached.col_idx == col_idx
                    && cached.is_int4 == is_int4
                {
                    let mut esc = Box::new(EscrowHoldState {
                        col_idx,
                        is_int4,
                        committed_val: cached.committed_val,
                        sum_pos_claims: 0,
                        sum_neg_claims: 0,
                        claims: Vec::with_capacity(4),
                        commit_holder: None,
                    });
                    return Ok(match esc.check_and_add(owner, pid, delta) {
                        Some((pos_added, neg_added)) => {
                            state.rows.insert(key, LockHolders::Escrow(esc));
                            EscrowClaimOutcome::Claimed { pos_added, neg_added }
                        }
                        None => EscrowClaimOutcome::Fallback,
                    });
                }
            }
        }

        // Cold cache miss: load committed row without holding the shard mutex.
        let pre_epoch = self.non_escrow_table_epoch(table);
        let Some((mut tuple, raw_bytes, maybe_val)) = load_committed()? else {
            return Ok(EscrowClaimOutcome::RowMissing);
        };
        let Some(committed_val) = maybe_val else {
            return Ok(EscrowClaimOutcome::Fallback);
        };
        tuple.row_id = None;
        tuple.branch_id = None;

        let mut state = shard.state.lock();
        if self.non_escrow_table_epoch(table) != pre_epoch {
            return Ok(EscrowClaimOutcome::Fallback);
        }
        match state.rows.get_mut(&key) {
            Some(LockHolders::Exclusive { .. } | LockHolders::Shared(_)) => {
                return Ok(EscrowClaimOutcome::Fallback);
            }
            Some(LockHolders::Escrow(esc)) => {
                if esc.col_idx != col_idx || esc.is_int4 != is_int4 {
                    return Ok(EscrowClaimOutcome::Fallback);
                }
                return Ok(match esc.check_and_add(owner, pid, delta) {
                    Some((pos_added, neg_added)) => EscrowClaimOutcome::Claimed { pos_added, neg_added },
                    None => EscrowClaimOutcome::Fallback,
                });
            }
            None => {}
        }

        if state.escrow_cache.len() >= ESCROW_SHARD_CACHE_CAP && !state.escrow_cache.contains_key(&key) {
            state.escrow_cache.clear();
        }
        state.escrow_cache.insert(
            key,
            CachedEscrowRow {
                non_escrow_epoch: pre_epoch,
                schema_gen,
                col_idx,
                is_int4,
                committed_val,
                tuple,
                raw_bytes,
            },
        );
        let mut esc = Box::new(EscrowHoldState {
            col_idx,
            is_int4,
            committed_val,
            sum_pos_claims: 0,
            sum_neg_claims: 0,
            claims: Vec::with_capacity(4),
            commit_holder: None,
        });
        Ok(match esc.check_and_add(owner, pid, delta) {
            Some((pos_added, neg_added)) => {
                state.rows.insert(key, LockHolders::Escrow(esc));
                EscrowClaimOutcome::Claimed { pos_added, neg_added }
            }
            None => EscrowClaimOutcome::Fallback,
        })
    }

    /// Release an uncommitted escrow claim (rollback, savepoint rewind, or own-read upgrade).
    pub(crate) fn release_escrow_claim(
        &self,
        owner: u64,
        key: RowKey,
        pos_added: i128,
        neg_added: i128,
        remove_owner: bool,
    ) {
        let shard = self.shard(key);
        let mut state = shard.state.lock();
        let mut owner_removed = false;
        let mut remove_entry = false;
        if let Some(LockHolders::Escrow(esc)) = state.rows.get_mut(&key) {
            esc.sum_pos_claims = (esc.sum_pos_claims - pos_added).max(0);
            esc.sum_neg_claims = (esc.sum_neg_claims - neg_added).min(0);
            if remove_owner {
                if let Some(pos) = esc.claims.iter().position(|&(h, _)| h == owner) {
                    esc.claims.swap_remove(pos);
                    owner_removed = true;
                }
            }
            if esc.claims.is_empty() && esc.commit_holder.is_none() {
                remove_entry = true;
            }
        }
        if remove_entry {
            state.rows.remove(&key);
        }
        if owner_removed && state.waiting > 0 && (remove_entry || state.waiters.iter().any(|w| w.key == key)) {
            shard.released.notify_all();
        }
    }

    #[inline]
    fn try_acquire_escrow_commit_in_shard(
        state: &mut ShardState,
        owner: u64,
        pid: i32,
        key: RowKey,
        expected_non_escrow_epoch: u64,
        schema_gen: u64,
    ) -> EscrowCommitTry {
        match state.rows.get_mut(&key) {
            Some(LockHolders::Exclusive { owner: h, .. }) if *h == owner => return EscrowCommitTry::Acquired(None),
            Some(LockHolders::Exclusive { .. } | LockHolders::Shared(_)) => return EscrowCommitTry::Busy,
            Some(LockHolders::Escrow(esc)) => {
                if esc.commit_holder.is_some_and(|(h, _)| h != owner) {
                    return EscrowCommitTry::Busy;
                }
                esc.commit_holder = Some((owner, pid));
            }
            None => {
                // Defensive: re-create minimal holder if somehow missing.
                state.rows.insert(
                    key,
                    LockHolders::Escrow(Box::new(EscrowHoldState {
                        col_idx: 0,
                        is_int4: false,
                        committed_val: 0,
                        sum_pos_claims: 0,
                        sum_neg_claims: 0,
                        claims: vec![(owner, pid)],
                        commit_holder: Some((owner, pid)),
                    })),
                );
            }
        }
        let cached = state
            .escrow_cache
            .get(&key)
            .filter(|c| c.non_escrow_epoch == expected_non_escrow_epoch && c.schema_gen == schema_gen)
            .map(|c| (c.tuple.clone(), c.raw_bytes.clone()));
        EscrowCommitTry::Acquired(cached)
    }

    /// Acquire the short in-memory commit slot for an escrow transaction WITHOUT
    /// waiting on other transactions' uncommitted `EscrowClaim`s. Returns `Some((tuple, raw))`
    /// when `escrow_cache` hits for `(expected_non_escrow_epoch, schema_gen)`.
    pub(crate) fn acquire_escrow_commit(
        &self,
        owner: u64,
        key: RowKey,
        table: &str,
        row_id: u64,
        expected_non_escrow_epoch: u64,
        schema_gen: u64,
        bounds: RowLockBounds,
    ) -> Result<Option<(crate::Tuple, Vec<u8>)>> {
        let pid = current_backend_pid();
        let shard = self.shard(key);
        {
            let mut state = shard.state.lock();
            if let EscrowCommitTry::Acquired(cached) = Self::try_acquire_escrow_commit_in_shard(
                &mut state,
                owner,
                pid,
                key,
                expected_non_escrow_epoch,
                schema_gen,
            ) {
                return Ok(cached);
            }
        }

        for _ in 0..24 {
            std::hint::spin_loop();
            let mut state = shard.state.lock();
            if let EscrowCommitTry::Acquired(cached) = Self::try_acquire_escrow_commit_in_shard(
                &mut state,
                owner,
                pid,
                key,
                expected_non_escrow_epoch,
                schema_gen,
            ) {
                return Ok(cached);
            }
        }

        self.contended.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        let wait_started_us = now_unix_micros();
        let statement_deadline = bounds.statement_deadline;
        let _wait_event = crate::session::scoped::SessionScopedState::enter_current_wait("Lock", "tuple");
        crate::runtime_offload::off_worker(|| {
            let mut state = shard.state.lock();
            state.waiters.push(RowWaiter {
                owner,
                pid,
                key,
                table_name: table.to_string(),
                row_id,
                mode: RowLockMode::Update,
                wait_start_us: wait_started_us,
                escrow_commit: true,
            });
            let mut last_recorded_blocker: Option<u64> = None;
            let outcome = loop {
                if let EscrowCommitTry::Acquired(cached) = Self::try_acquire_escrow_commit_in_shard(
                    &mut state,
                    owner,
                    pid,
                    key,
                    expected_non_escrow_epoch,
                    schema_gen,
                ) {
                    break Ok(cached);
                }
                let blocker = match state.rows.get(&key) {
                    Some(LockHolders::Exclusive { owner: h, .. }) if *h != owner => Some(*h),
                    Some(LockHolders::Shared(list)) => list.iter().map(|&(h, _)| h).find(|&h| h != owner),
                    Some(LockHolders::Escrow(esc)) => esc.commit_holder.map(|(h, _)| h).filter(|&h| h != owner),
                    _ => None,
                };
                let Some(first_blocker) = blocker else {
                    continue;
                };
                if self.held_by_this_thread(first_blocker) {
                    break Err(Error::row_held_by_this_threads_transaction(table, row_id));
                }
                if let Some(scoped) = crate::session_scoped_state_tls() {
                    if scoped.is_terminated() {
                        let _ = crate::session_take_cancel_request();
                        break Err(Error::query_execution(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE));
                    }
                }
                if crate::session_take_cancel_request() {
                    break Err(Error::query_cancelled(format!(
                        "canceling statement due to user request while waiting for an escrow commit on a row of table {table}"
                    )));
                }
                let waited = started.elapsed();
                if waited >= bounds.lock_timeout {
                    break Err(Error::row_lock_timeout(table, row_id, waited));
                }
                if waited >= Duration::from_millis(2) && last_recorded_blocker != Some(first_blocker) {
                    if self.closes_cycle(owner, first_blocker) {
                        self.deadlocks.fetch_add(1, Ordering::Relaxed);
                        break Err(Error::deadlock(format!(
                            "detected deadlock waiting for escrow commit on row {row_id} of table {table}"
                        )));
                    }
                    last_recorded_blocker = Some(first_blocker);
                }
                let mut tick = WAIT_TICK.min(bounds.lock_timeout.saturating_sub(waited));
                if let Some(deadline) = statement_deadline {
                    tick = tick.min(deadline.saturating_duration_since(Instant::now()));
                }
                state.waiting += 1;
                let _ = shard.released.wait_for(&mut state, tick);
                state.waiting = state.waiting.saturating_sub(1);
            };
            if let Some(pos) = state.waiters.iter().position(|w| w.owner == owner && w.key == key) {
                state.waiters.swap_remove(pos);
            }
            if outcome.is_err() && state.waiting > 0 {
                shard.released.notify_all();
            }
            drop(state);
            if last_recorded_blocker.is_some() {
                self.waits_for.lock().remove(&owner);
            }
            outcome
        })
    }

    /// Settle an escrow commit after its `WriteBatch` either succeeded or aborted.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn finish_escrow_commit(
        &self,
        owner: u64,
        key: RowKey,
        pos_added: i128,
        neg_added: i128,
        committed_update: Option<(u64, u64, usize, bool, i64, crate::Tuple, Vec<u8>)>,
    ) {
        let shard = self.shard(key);
        let mut state = shard.state.lock();
        let mut remove_entry = false;
        let mut invalidate_cache = false;
        let mut update_cache: Option<CachedEscrowRow> = None;

        if let Some(LockHolders::Escrow(esc)) = state.rows.get_mut(&key) {
            if esc.commit_holder.is_some_and(|(h, _)| h == owner) {
                esc.commit_holder = None;
            }
            if let Some(pos) = esc.claims.iter().position(|&(h, _)| h == owner) {
                esc.claims.swap_remove(pos);
            }
            esc.sum_pos_claims = (esc.sum_pos_claims - pos_added).max(0);
            esc.sum_neg_claims = (esc.sum_neg_claims - neg_added).min(0);
            if let Some((non_escrow_epoch, schema_gen, col_idx, is_int4, new_val, tuple, raw_bytes)) = committed_update
            {
                esc.committed_val = new_val;
                update_cache = Some(CachedEscrowRow {
                    non_escrow_epoch,
                    schema_gen,
                    col_idx,
                    is_int4,
                    committed_val: new_val,
                    tuple,
                    raw_bytes,
                });
            } else {
                invalidate_cache = true;
            }
            if esc.claims.is_empty() && esc.commit_holder.is_none() {
                remove_entry = true;
            }
        }

        if let Some(cached) = update_cache {
            if state.escrow_cache.len() >= ESCROW_SHARD_CACHE_CAP && !state.escrow_cache.contains_key(&key) {
                state.escrow_cache.clear();
            }
            state.escrow_cache.insert(key, cached);
        } else if invalidate_cache {
            state.escrow_cache.remove(&key);
        }

        if remove_entry {
            state.rows.remove(&key);
        }
        if state.waiting > 0 {
            if !remove_entry && state.waiters.iter().all(|w| w.escrow_commit && w.key == key) {
                shard.released.notify_one();
            } else {
                shard.released.notify_all();
            }
        }
    }
}

/// A fast-path write's hold of one row, released when it drops: after the write and
/// the epoch bump.
#[derive(Debug)]
pub struct RowLockGuard<'a> {
    locks: &'a RowLocks,
    owner: u64,
    key: RowKey,
    taken: bool,
}

impl<'a> RowLockGuard<'a> {
    /// Lock row `row_id` of `table` for a fresh owner of its own.
    pub fn acquire(locks: &'a RowLocks, table: &str, row_id: u64, bounds: RowLockBounds) -> Result<Self> {
        let owner = statement_owner();
        let taken = locks.lock(owner, table, row_id, bounds)?;
        Ok(Self {
            locks,
            owner,
            key: RowKey::new(table, row_id),
            taken,
        })
    }
}

impl Drop for RowLockGuard<'_> {
    fn drop(&mut self) {
        if self.taken {
            self.locks.unlock(self.owner, self.key);
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn bounds(ms: u64) -> RowLockBounds {
        RowLockBounds {
            lock_timeout: Duration::from_millis(ms),
            statement_deadline: None,
        }
    }

    #[test]
    fn a_held_row_is_reentrant_for_its_owner_and_free_after_unlock() {
        let locks = RowLocks::new();
        assert!(locks.lock(7, "t", 1, bounds(100)).unwrap());
        assert!(
            !locks.lock(7, "t", 1, bounds(100)).unwrap(),
            "the owner holds it already"
        );
        assert_eq!(locks.holder("t", 1), Some(7));
        locks.unlock(7, RowKey::new("t", 1));
        assert_eq!(locks.holder("t", 1), None);
        assert!(locks.lock(8, "t", 1, bounds(100)).unwrap());
    }

    #[test]
    fn a_second_owner_waits_for_the_first_and_times_out_55p03() {
        let locks = RowLocks::new();
        assert!(locks.lock(1, "t", 5, bounds(100)).unwrap());
        let refused = locks.lock(2, "t", 5, bounds(30)).unwrap_err().to_string();
        assert!(refused.contains(crate::error::ROW_LOCK_TIMEOUT_MARKER), "{refused}");
        assert_eq!(locks.holder("t", 5), Some(1), "the refused waiter took nothing");
        assert_eq!(locks.contended(), 1);
    }

    #[test]
    fn a_waiter_gets_the_row_when_its_holder_lets_go() {
        let locks = Arc::new(RowLocks::new());
        assert!(locks.lock(1, "t", 9, bounds(100)).unwrap());
        let waiter = {
            let locks = Arc::clone(&locks);
            std::thread::spawn(move || locks.lock(2, "t", 9, bounds(10_000)))
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while locks.waiting() == 0 {
            assert!(Instant::now() < deadline, "the waiter never started waiting");
            std::thread::yield_now();
        }
        locks.unlock(1, RowKey::new("t", 9));
        assert!(waiter.join().unwrap().unwrap(), "the waiter took the row");
        assert_eq!(locks.holder("t", 9), Some(2));
    }

    #[test]
    fn two_owners_waiting_for_each_others_rows_are_a_deadlock_40p01() {
        let locks = Arc::new(RowLocks::new());
        assert!(locks.lock(1, "t", 1, bounds(100)).unwrap());
        assert!(locks.lock(2, "t", 2, bounds(100)).unwrap());
        let first = {
            let locks = Arc::clone(&locks);
            std::thread::spawn(move || locks.lock(1, "t", 2, bounds(10_000)))
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while locks.waiting() == 0 {
            assert!(Instant::now() < deadline, "the first waiter never started waiting");
            std::thread::yield_now();
        }
        let refused = locks.lock(2, "t", 1, bounds(10_000)).unwrap_err();
        assert!(
            refused.to_string().to_ascii_lowercase().contains("deadlock"),
            "{refused}"
        );
        assert_eq!(locks.deadlocks(), 1);
        locks.unlock(2, RowKey::new("t", 2));
        assert!(first.join().unwrap().unwrap(), "the survivor gets its row");
    }

    #[test]
    fn a_row_held_by_a_transaction_only_this_thread_can_end_is_refused_at_once() {
        let locks = RowLocks::new();
        assert!(locks.lock(1, "t", 4, bounds(100)).unwrap());
        locks.bind_owner_to_this_thread(1);
        let started = Instant::now();
        let refused = locks.lock(2, "t", 4, bounds(60_000)).unwrap_err().to_string();
        assert!(refused.contains("serialization failure"), "{refused}");
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "refused at once, not at the timeout"
        );
        // Another thread may wait for it: the binding is this thread's.
        let other = std::thread::scope(|scope| scope.spawn(|| locks.lock(3, "t", 4, bounds(20))).join());
        let other = other.unwrap().unwrap_err().to_string();
        assert!(other.contains(crate::error::ROW_LOCK_TIMEOUT_MARKER), "{other}");
        locks.unbind_owner(1);
    }

    /// Review F12: the statement's deadline bounds the wait, not a timeout counted from
    /// the start of the wait: a statement whose time is up when it reaches the row is
    /// refused at once (57014), whatever `lock_timeout` allows.
    #[test]
    fn a_wait_ends_at_the_statements_deadline_not_a_timeout_from_the_wait() {
        let locks = RowLocks::new();
        assert!(locks.lock(1, "t", 6, bounds(100)).unwrap());
        let started = Instant::now();
        let refused = locks
            .lock(
                2,
                "t",
                6,
                RowLockBounds {
                    lock_timeout: Duration::from_secs(60),
                    statement_deadline: Some(Instant::now()),
                },
            )
            .unwrap_err()
            .to_string();
        assert!(refused.contains("statement timeout"), "{refused}");
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "at once, not at the lock timeout"
        );
        assert_eq!(locks.holder("t", 6), Some(1));
    }

    /// Review F5 / F6: a branch level's row, main's row of the same id and a unique
    /// value are three different locks; each level's epoch is its own.
    #[test]
    fn a_branch_row_and_a_unique_value_are_locks_of_their_own() {
        let locks = RowLocks::new();
        assert!(locks.lock(1, "t", 8, bounds(100)).unwrap());
        let on_level = RowKey::on_level(42, "t", 8);
        assert!(
            locks.lock_key(2, on_level, "t", 8, bounds(100)).unwrap(),
            "not main's row"
        );
        let value = RowKey::unique_value("t", b"id\0\x01\x80\0\0\x08");
        assert!(locks.lock_key(3, value, "t", 0, bounds(100)).unwrap(), "not a row");
        assert!(locks.lock_key(4, value, "t", 0, bounds(20)).is_err(), "held by 3");
        let main_before = locks.table_epoch("t");
        let level_before = locks.table_epoch_on_level(42, "t");
        locks.note_rows_changed_on_level(42, "t");
        assert!(locks.changed_since_on_level(42, "t", level_before));
        let slot = |hash: u64| hash % EPOCH_SLOTS as u64;
        if slot(level_table_hash(42, "t")) != slot(table_hash("t")) {
            assert!(!locks.changed_since("t", main_before), "main's epoch did not move");
        }
    }

    #[test]
    fn an_epoch_moves_only_when_rows_of_its_table_changed() {
        let locks = RowLocks::new();
        let before = locks.table_epoch("t");
        assert!(!locks.changed_since("t", before));
        locks.note_rows_changed("t");
        assert!(locks.changed_since("t", before));
    }

    #[test]
    fn a_guard_lets_its_row_go_when_it_drops() {
        let locks = RowLocks::new();
        {
            let _guard = RowLockGuard::acquire(&locks, "t", 3, bounds(100)).unwrap();
            assert!(locks.holder("t", 3).is_some());
        }
        assert_eq!(locks.holder("t", 3), None);
    }
}
