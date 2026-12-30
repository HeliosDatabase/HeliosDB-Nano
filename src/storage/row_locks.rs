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
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::{Condvar, Mutex, RwLock};

use crate::{Error, Result};

fn current_backend_pid() -> i32 {
    crate::session_backend_pid_tls()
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

/// How many table buckets and thread stripes track in-flight table mutations.
const IN_FLIGHT_BUCKETS: usize = 64;
const IN_FLIGHT_STRIPES: usize = 8;

#[repr(align(64))]
#[derive(Debug, Default)]
struct PaddedAtomicU64(AtomicU64);

/// RAII guard keeping a table's in-flight mutation stripe non-zero while a writer
/// is publishing RocksDB, row-cache, SMFI, and ART state before advancing epochs.
#[derive(Debug)]
pub struct InFlightTableMutationGuard<'a> {
    slot: Option<&'a AtomicU64>,
}

impl Drop for InFlightTableMutationGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if let Some(slot) = self.slot {
            slot.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// Owned variant of [`InFlightTableMutationGuard`] for commit paths that cross
/// async `.await` points or move across preparation/finish structs.
#[derive(Debug)]
pub struct OwnedInFlightTableMutationGuard {
    locks: Arc<RowLocks>,
    slot_idx: usize,
}

impl Drop for OwnedInFlightTableMutationGuard {
    #[inline]
    fn drop(&mut self) {
        if let Some(slot) = self.locks.in_flight_mutations.get(self.slot_idx) {
            slot.0.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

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
#[inline]
pub(super) fn table_hash(table: &str) -> u64 {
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
    Acquired(Option<AcquiredEscrowCached>),
}

#[derive(Debug)]
enum PrevEscrowPromoteLock {
    AlreadyExclusive,
    WasNone,
    WasShared(i32),
    WasEscrow(Box<EscrowHoldState>, Option<CachedEscrowRow>),
}

pub(crate) struct EscrowPromoteLockGuard<'a> {
    locks: &'a RowLocks,
    owner: u64,
    key: RowKey,
    prev: Option<PrevEscrowPromoteLock>,
}

impl EscrowPromoteLockGuard<'_> {
    #[inline]
    pub(crate) fn needs_held_rows_entry(&self) -> bool {
        matches!(
            self.prev,
            Some(PrevEscrowPromoteLock::WasNone | PrevEscrowPromoteLock::WasEscrow(_, _))
        )
    }

    #[inline]
    pub(crate) fn commit(mut self) {
        self.prev = None;
    }
}

impl Drop for EscrowPromoteLockGuard<'_> {
    fn drop(&mut self) {
        if let Some(prev) = self.prev.take() {
            self.locks.revert_escrow_promotion(self.owner, self.key, prev);
        }
    }
}

#[derive(Debug)]
struct EscrowHoldState {
    col_idx: usize,
    is_int4: bool,
    committed_val: i64,
    sum_pos_claims: i128,
    sum_neg_claims: i128,
    inline_claims: [(u64, i32); 2],
    inline_len: u8,
    extra_claims: Vec<(u64, i32)>,
    commit_holder: Option<(u64, i32)>,
}

impl EscrowHoldState {
    #[inline]
    fn with_empty_claims(col_idx: usize, is_int4: bool, committed_val: i64, commit_holder: Option<(u64, i32)>) -> Self {
        Self {
            col_idx,
            is_int4,
            committed_val,
            sum_pos_claims: 0,
            sum_neg_claims: 0,
            inline_claims: [(0, 0); 2],
            inline_len: 0,
            extra_claims: Vec::new(),
            commit_holder,
        }
    }

    #[inline]
    fn reset_with_empty_claims(
        &mut self,
        col_idx: usize,
        is_int4: bool,
        committed_val: i64,
        commit_holder: Option<(u64, i32)>,
    ) {
        self.col_idx = col_idx;
        self.is_int4 = is_int4;
        self.committed_val = committed_val;
        self.sum_pos_claims = 0;
        self.sum_neg_claims = 0;
        self.inline_len = 0;
        self.extra_claims.clear();
        self.commit_holder = commit_holder;
    }

    #[inline]
    fn claims_iter(&self) -> impl Iterator<Item = (u64, i32)> + '_ {
        self.inline_claims
            .iter()
            .take(usize::from(self.inline_len))
            .copied()
            .chain(self.extra_claims.iter().copied())
    }

    #[inline]
    fn claims_is_empty(&self) -> bool {
        self.inline_len == 0 && self.extra_claims.is_empty()
    }

    #[inline]
    fn contains_claim(&self, owner: u64) -> bool {
        self.claims_iter().any(|(h, _)| h == owner)
    }

    #[inline]
    fn push_claim(&mut self, owner: u64, pid: i32) {
        if self.contains_claim(owner) {
            return;
        }
        let idx = usize::from(self.inline_len);
        if let Some(slot) = self.inline_claims.get_mut(idx) {
            *slot = (owner, pid);
            self.inline_len = self.inline_len.saturating_add(1);
        } else {
            self.extra_claims.push((owner, pid));
        }
    }

    #[inline]
    fn remove_claim(&mut self, owner: u64) -> bool {
        let len = usize::from(self.inline_len);
        if let Some(pos) = self.inline_claims.iter().take(len).position(|&(h, _)| h == owner) {
            let last_idx = len.saturating_sub(1);
            if pos != last_idx {
                if let Some(&last_val) = self.inline_claims.get(last_idx) {
                    if let Some(slot) = self.inline_claims.get_mut(pos) {
                        *slot = last_val;
                    }
                }
            }
            self.inline_len = self.inline_len.saturating_sub(1);
            if let Some(promoted) = self.extra_claims.pop() {
                let new_idx = usize::from(self.inline_len);
                if let Some(slot) = self.inline_claims.get_mut(new_idx) {
                    *slot = promoted;
                    self.inline_len = self.inline_len.saturating_add(1);
                }
            }
            return true;
        }
        if let Some(pos) = self.extra_claims.iter().position(|&(h, _)| h == owner) {
            self.extra_claims.swap_remove(pos);
            return true;
        }
        false
    }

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
        self.push_claim(owner, pid);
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
    pub hot_version_ready_epoch: Option<u64>,
    pub tuple: Option<Arc<crate::Tuple>>,
    pub raw_bytes: Arc<Vec<u8>>,
    pub raw_val_offset: Option<usize>,
}

#[derive(Debug, Clone)]
pub(crate) struct AcquiredEscrowCached {
    pub col_idx: usize,
    pub is_int4: bool,
    pub committed_val: i64,
    pub hot_version_ready_epoch: Option<u64>,
    pub tuple: Option<Arc<crate::Tuple>>,
    pub raw_bytes: Arc<Vec<u8>>,
    pub raw_val_offset: Option<usize>,
}

#[derive(Debug, Clone)]
pub(crate) struct CachedEscrowUpdate {
    pub non_escrow_epoch: u64,
    pub schema_gen: u64,
    pub col_idx: usize,
    pub is_int4: bool,
    pub new_val: i64,
    pub hot_version_ready_epoch: Option<u64>,
    pub tuple: Option<Arc<crate::Tuple>>,
    pub raw_bytes: Option<Arc<Vec<u8>>>,
    pub raw_val_offset: Option<usize>,
}

#[inline]
fn step_bincode_value_offset(raw: &[u8], pos: usize, tag: u32) -> Option<usize> {
    match tag {
        0 | 20 => pos.checked_add(4),
        1 => pos.checked_add(5),
        2 => pos.checked_add(6),
        3 | 5 | 18 => pos.checked_add(8),
        4 | 6 | 14 => pos.checked_add(12),
        7 | 8 | 9 | 15 => {
            let slen_bytes: [u8; 8] = raw.get(pos + 4..pos + 12)?.try_into().ok()?;
            let slen = usize::try_from(u64::from_le_bytes(slen_bytes)).ok()?;
            pos.checked_add(12)?.checked_add(slen)
        }
        19 => pos.checked_add(36),
        _ => None,
    }
}

pub(crate) fn extract_bincode_col_value(raw: &[u8], target_col: usize) -> Option<crate::Value> {
    let len_bytes: [u8; 8] = raw.get(0..8)?.try_into().ok()?;
    let col_count = usize::try_from(u64::from_le_bytes(len_bytes)).ok()?;
    if target_col >= col_count {
        return None;
    }
    let mut pos = 8usize;
    for idx in 0..=target_col {
        let tag_bytes: [u8; 4] = raw.get(pos..pos + 4)?.try_into().ok()?;
        let tag = u32::from_le_bytes(tag_bytes);
        if idx == target_col {
            return match tag {
                0 => Some(crate::Value::Null),
                1 => Some(crate::Value::Boolean(*raw.get(pos + 4)? != 0)),
                2 => {
                    let bytes: [u8; 2] = raw.get(pos + 4..pos + 6)?.try_into().ok()?;
                    Some(crate::Value::Int2(i16::from_le_bytes(bytes)))
                }
                3 => {
                    let bytes: [u8; 4] = raw.get(pos + 4..pos + 8)?.try_into().ok()?;
                    Some(crate::Value::Int4(i32::from_le_bytes(bytes)))
                }
                4 => {
                    let bytes: [u8; 8] = raw.get(pos + 4..pos + 12)?.try_into().ok()?;
                    Some(crate::Value::Int8(i64::from_le_bytes(bytes)))
                }
                5 => {
                    let bytes: [u8; 4] = raw.get(pos + 4..pos + 8)?.try_into().ok()?;
                    Some(crate::Value::Float4(f32::from_le_bytes(bytes)))
                }
                6 => {
                    let bytes: [u8; 8] = raw.get(pos + 4..pos + 12)?.try_into().ok()?;
                    Some(crate::Value::Float8(f64::from_le_bytes(bytes)))
                }
                8 => {
                    let slen_bytes: [u8; 8] = raw.get(pos + 4..pos + 12)?.try_into().ok()?;
                    let slen = usize::try_from(u64::from_le_bytes(slen_bytes)).ok()?;
                    let s_bytes = raw.get(pos + 12..pos + 12 + slen)?;
                    let s = std::str::from_utf8(s_bytes).ok()?;
                    Some(crate::Value::String(s.to_owned()))
                }
                _ => None,
            };
        }
        pos = step_bincode_value_offset(raw, pos, tag)?;
    }
    None
}

pub(crate) fn inspect_raw_bincode_scalar_int(
    raw: &[u8],
    expected_cols: usize,
    pk_check: Option<(usize, &crate::Value)>,
    col_idx: usize,
    is_int4: bool,
) -> Option<(bool, i64, usize, Option<usize>)> {
    if col_idx >= expected_cols {
        return None;
    }
    let len_bytes: [u8; 8] = raw.get(0..8)?.try_into().ok()?;
    if u64::from_le_bytes(len_bytes) != expected_cols as u64 {
        return None;
    }
    let mut pos = 8usize;
    let mut pk_ok = pk_check.is_none();
    let mut found: Option<(i64, usize)> = None;
    for idx in 0..expected_cols {
        let tag_bytes: [u8; 4] = raw.get(pos..pos + 4)?.try_into().ok()?;
        let tag = u32::from_le_bytes(tag_bytes);
        if let Some((pk_idx, pk_val)) = pk_check {
            if idx == pk_idx {
                pk_ok = match (tag, pk_val) {
                    (2, crate::Value::Int2(v)) => raw.get(pos + 4..pos + 6)? == v.to_le_bytes(),
                    (3, crate::Value::Int4(v)) => raw.get(pos + 4..pos + 8)? == v.to_le_bytes(),
                    (4, crate::Value::Int8(v)) => raw.get(pos + 4..pos + 12)? == v.to_le_bytes(),
                    (8, crate::Value::String(s)) => {
                        let slen_bytes: [u8; 8] = raw.get(pos + 4..pos + 12)?.try_into().ok()?;
                        let slen = usize::try_from(u64::from_le_bytes(slen_bytes)).ok()?;
                        raw.get(pos + 12..pos + 12 + slen)? == s.as_bytes()
                    }
                    _ => return None,
                };
                if !pk_ok {
                    return Some((false, 0, 0, None));
                }
            }
        }
        if idx == col_idx {
            let val_off = pos.checked_add(4)?;
            if is_int4 {
                if tag != 3 {
                    return None;
                }
                let bytes: [u8; 4] = raw.get(val_off..val_off + 4)?.try_into().ok()?;
                found = Some((i64::from(i32::from_le_bytes(bytes)), val_off));
            } else {
                if tag != 4 {
                    return None;
                }
                let bytes: [u8; 8] = raw.get(val_off..val_off + 8)?.try_into().ok()?;
                found = Some((i64::from_le_bytes(bytes), val_off));
            }
        }
        pos = step_bincode_value_offset(raw, pos, tag)?;
    }
    let tail_to_normalize = if pos.checked_add(1) == Some(raw.len()) && raw.get(pos) == Some(&0) {
        None
    } else if pos.checked_add(9) == Some(raw.len()) && raw.get(pos) == Some(&1) {
        Some(pos)
    } else {
        return None;
    };
    let (old_val, val_off) = found?;
    Some((pk_ok, old_val, val_off, tail_to_normalize))
}

#[inline]
pub(crate) fn apply_escrow_delta_checked(base: i64, is_int4: bool, net_delta: i128) -> Result<i64> {
    let sum = i128::from(base)
        .checked_add(net_delta)
        .ok_or_else(|| Error::sql_state("22003", "integer out of range"))?;
    if is_int4 {
        let v = i32::try_from(sum).map_err(|_| Error::sql_state("22003", "integer out of range"))?;
        Ok(i64::from(v))
    } else {
        i64::try_from(sum).map_err(|_| Error::sql_state("22003", "integer out of range"))
    }
}

pub(crate) fn compute_bincode_numeric_offset_and_tail(
    raw: &[u8],
    tuple: &crate::Tuple,
    col_idx: usize,
    is_int4: bool,
) -> Option<(usize, Option<usize>)> {
    if col_idx >= tuple.values.len() {
        return None;
    }
    let len_bytes: [u8; 8] = raw.get(0..8)?.try_into().ok()?;
    if u64::from_le_bytes(len_bytes) != tuple.values.len() as u64 {
        return None;
    }
    let mut pos = 8usize;
    let mut found_val_off: Option<usize> = None;
    for idx in 0..tuple.values.len() {
        let tag_bytes: [u8; 4] = raw.get(pos..pos + 4)?.try_into().ok()?;
        let tag = u32::from_le_bytes(tag_bytes);
        if idx == col_idx {
            let val_off = pos.checked_add(4)?;
            if is_int4 {
                if tag != 3 {
                    return None;
                }
                let crate::Value::Int4(v) = tuple.values.get(idx)? else {
                    return None;
                };
                if raw.get(val_off..val_off + 4)? != v.to_le_bytes() {
                    return None;
                }
            } else {
                if tag != 4 {
                    return None;
                }
                let crate::Value::Int8(v) = tuple.values.get(idx)? else {
                    return None;
                };
                if raw.get(val_off..val_off + 8)? != v.to_le_bytes() {
                    return None;
                }
            }
            found_val_off = Some(val_off);
        }
        pos = match tag {
            0 | 19 => pos.checked_add(4)?,
            1 => pos.checked_add(5)?,
            2 => pos.checked_add(6)?,
            3 | 5 | 17 => pos.checked_add(8)?,
            4 | 6 | 13 => pos.checked_add(12)?,
            7 | 8 | 9 | 14 => {
                let slen_bytes: [u8; 8] = raw.get(pos + 4..pos + 12)?.try_into().ok()?;
                let slen = usize::try_from(u64::from_le_bytes(slen_bytes)).ok()?;
                pos.checked_add(12)?.checked_add(slen)?
            }
            _ => return None,
        };
    }
    let tail_to_normalize = if pos.checked_add(1) == Some(raw.len()) && raw.get(pos) == Some(&0) {
        None
    } else if pos.checked_add(9) == Some(raw.len()) && raw.get(pos) == Some(&1) {
        Some(pos)
    } else {
        return None;
    };
    found_val_off.map(|off| (off, tail_to_normalize))
}

pub(crate) fn compute_bincode_numeric_offset(
    raw: &[u8],
    tuple: &crate::Tuple,
    col_idx: usize,
    is_int4: bool,
) -> Option<usize> {
    compute_bincode_numeric_offset_and_tail(raw, tuple, col_idx, is_int4).map(|(off, _)| off)
}

const DEFAULT_ESCROW_CACHE_MAX_BYTES: usize = 32 * 1024 * 1024;
const ESCROW_FREE_HOLD_CAP: usize = 256;

impl CachedEscrowRow {
    #[inline]
    pub(crate) fn approx_bytes(&self) -> usize {
        128usize
            .saturating_add(self.raw_bytes.len())
            .saturating_add(self.tuple.as_ref().map_or(0, |_| self.raw_bytes.len().saturating_add(64)))
    }
}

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
    /// FIFO insertion order for O(1) idle eviction under byte cap.
    escrow_order: std::collections::VecDeque<RowKey>,
    /// Tracked bytes in `escrow_cache` for this shard.
    escrow_bytes: usize,
    /// Reusable per-shard `EscrowHoldState` boxes to eliminate cross-thread malloc/free churn.
    #[allow(clippy::vec_box)]
    free_escrow_holds: Vec<Box<EscrowHoldState>>,
    /// Owners sleeping on this shard's condition variable.
    waiting: usize,
    /// Contended waiters currently sleeping on this shard.
    waiters: Vec<RowWaiter>,
}

impl ShardState {
    #[inline]
    fn alloc_escrow_hold(
        &mut self,
        col_idx: usize,
        is_int4: bool,
        committed_val: i64,
        commit_holder: Option<(u64, i32)>,
    ) -> Box<EscrowHoldState> {
        match self.free_escrow_holds.pop() {
            Some(mut esc) => {
                esc.reset_with_empty_claims(col_idx, is_int4, committed_val, commit_holder);
                esc
            }
            None => Box::new(EscrowHoldState::with_empty_claims(
                col_idx,
                is_int4,
                committed_val,
                commit_holder,
            )),
        }
    }

    #[inline]
    fn recycle_or_defer_escrow_hold(&mut self, esc: Box<EscrowHoldState>) -> Option<Box<EscrowHoldState>> {
        if esc.extra_claims.capacity() <= 16 && self.free_escrow_holds.len() < ESCROW_FREE_HOLD_CAP {
            self.free_escrow_holds.push(esc);
            None
        } else {
            Some(esc)
        }
    }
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
    /// The partitions rows left for another one ([`Self::rows_leave`]), by table hash.
    left: Mutex<HashMap<u64, LeftPartition>>,
    /// The partitioned tables whose rows went to another partition, by table hash
    /// ([`RowsLanding`]).
    landings: Mutex<HashMap<u64, Landings>>,
    /// Per-table-bucket, thread-striped in-flight mutation counters fenced around
    /// RocksDB write -> row_cache.invalidate -> SMFI update -> epoch advance.
    in_flight_mutations: Box<[PaddedAtomicU64]>,
    /// Total byte budget across all shards for `escrow_cache`.
    escrow_max_bytes: usize,
    /// Soft per-shard byte cap (`max_bytes / SHARDS`).
    escrow_shard_cap_bytes: usize,
    /// Live tracked bytes currently held in `escrow_cache` across all shards.
    escrow_used_bytes: AtomicUsize,
    /// Optional shared memory budget coordinator for live accounting.
    budget: Option<Arc<super::memory_budget::MemoryBudget>>,
}

/// Rows of one partition were stored again in another one.
#[derive(Debug, Default)]
struct LeftPartition {
    /// Transactions that move rows out of it and have not ended.
    under_way: usize,
    /// Its change epoch when the last of the others ended.
    until: u64,
}

/// A transaction moves rows out of a partition, until this drops
/// ([`RowLocks::rows_leave`]).
#[must_use = "the move ends when this drops"]
pub(crate) struct RowsLeaving {
    locks: Arc<RowLocks>,
    table: u64,
}

impl Drop for RowsLeaving {
    fn drop(&mut self) {
        let mut left = self.locks.left.lock();
        let partition = left.entry(self.table).or_default();
        partition.under_way = partition.under_way.saturating_sub(1);
        partition.until = self.locks.epoch_slot_of(self.table).load(Ordering::SeqCst);
    }
}

/// The commits that brought rows of one partitioned table to another partition.
#[derive(Debug, Default)]
struct Landings {
    /// Those that are writing now: what they moved may be visible or not.
    under_way: usize,
    /// How many are done.
    done: u64,
}

/// The tables whose rows one transaction moves between partitions. They are in their old
/// place for everybody else until its commit writes them ([`Self::begin`]), and in the new
/// one after it ([`Self::end`]); a statement that read one partition before and another one
/// after that may have missed them ([`RowLocks::landed`]).
pub(crate) struct RowsLanding {
    locks: Arc<RowLocks>,
    tables: Mutex<Vec<u64>>,
    begun: AtomicBool,
}

impl RowsLanding {
    pub(crate) fn new(locks: Arc<RowLocks>) -> Self {
        Self {
            locks,
            tables: Mutex::new(Vec::new()),
            begun: AtomicBool::new(false),
        }
    }

    /// Rows of `table` (of branch level `level`) move.
    pub(crate) fn add(&self, level: Option<u64>, table: &str) {
        let table = level.map_or_else(|| table_hash(table), |level| level_table_hash(level, table));
        let mut tables = self.tables.lock();
        if !tables.contains(&table) {
            tables.push(table);
        }
    }

    /// The commit is about to write.
    pub(crate) fn begin(&self) {
        if self.begun.swap(true, Ordering::SeqCst) {
            return;
        }
        let tables = self.tables.lock();
        let mut landings = self.locks.landings.lock();
        for table in tables.iter() {
            landings.entry(*table).or_default().under_way += 1;
        }
    }

    /// What it wrote is visible, or it failed.
    pub(crate) fn end(&self) {
        if !self.begun.swap(false, Ordering::SeqCst) {
            return;
        }
        let tables = self.tables.lock();
        let mut landings = self.locks.landings.lock();
        for table in tables.iter() {
            let landing = landings.entry(*table).or_default();
            landing.under_way = landing.under_way.saturating_sub(1);
            landing.done = landing.done.wrapping_add(1);
        }
    }
}

impl Drop for RowsLanding {
    fn drop(&mut self) {
        self.end();
    }
}

impl Default for RowLocks {
    fn default() -> Self {
        Self::new()
    }
}

impl RowLocks {
    /// No row locked, every epoch at zero.
    pub fn new() -> Self {
        Self::with_budget(DEFAULT_ESCROW_CACHE_MAX_BYTES, None)
    }

    /// Construct with an explicit `escrow_cache` byte budget and optional shared `MemoryBudget`.
    pub(crate) fn with_budget(
        max_bytes: usize,
        budget: Option<Arc<super::memory_budget::MemoryBudget>>,
    ) -> Self {
        let escrow_shard_cap_bytes = if max_bytes == 0 {
            0
        } else {
            (max_bytes / SHARDS).max(1024).min(max_bytes)
        };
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
            left: Mutex::new(HashMap::new()),
            landings: Mutex::new(HashMap::new()),
            in_flight_mutations: (0..(IN_FLIGHT_BUCKETS * IN_FLIGHT_STRIPES))
                .map(|_| PaddedAtomicU64::default())
                .collect(),
            escrow_max_bytes: max_bytes,
            escrow_shard_cap_bytes,
            escrow_used_bytes: AtomicUsize::new(0),
            budget,
        }
    }

    /// Current tracked bytes resident in `escrow_cache`.
    pub fn escrow_cache_bytes(&self) -> usize {
        self.escrow_used_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    fn record_escrow_bytes_delta(&self, added: usize, removed: usize) {
        if added > removed {
            self.escrow_used_bytes.fetch_add(added - removed, Ordering::Relaxed);
        } else if removed > added {
            let diff = removed - added;
            let mut cur = self.escrow_used_bytes.load(Ordering::Relaxed);
            loop {
                let next = cur.saturating_sub(diff);
                match self
                    .escrow_used_bytes
                    .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
                {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        }
        if let Some(ref b) = self.budget {
            b.record_escrow_delta(added, removed);
        }
    }

    /// Evict all cached escrow base rows belonging to `table` and bump its
    /// non-escrow epoch so in-flight loads cannot re-populate stale entries.
    pub fn invalidate_table(&self, table: &str) {
        let target_hash = table_hash(table);
        self.non_escrow_epoch_slot_of(target_hash).fetch_add(1, Ordering::SeqCst);
        let mut total_removed = 0usize;
        let mut deferred: Vec<CachedEscrowRow> = Vec::new();
        for shard in self.shards.iter() {
            let mut state = shard.state.lock();
            if state.escrow_cache.is_empty() {
                continue;
            }
            let matching: Vec<RowKey> = state
                .escrow_cache
                .keys()
                .copied()
                .filter(|k| k.table == target_hash)
                .collect();
            if matching.is_empty() {
                continue;
            }
            let mut removed_shard_bytes = 0usize;
            for k in matching {
                if let Some(entry) = state.escrow_cache.remove(&k) {
                    removed_shard_bytes = removed_shard_bytes.saturating_add(entry.approx_bytes());
                    deferred.push(entry);
                }
            }
            state.escrow_bytes = state.escrow_bytes.saturating_sub(removed_shard_bytes);
            state.escrow_order.retain(|k| k.table != target_hash);
            total_removed = total_removed.saturating_add(removed_shard_bytes);
        }
        if total_removed > 0 {
            self.record_escrow_bytes_delta(0, total_removed);
        }
        drop(deferred);
    }

    /// A transaction stores rows of partition `table` (of branch level `level`) again in
    /// another partition, and ends after what this returns is dropped. Call it before the
    /// transaction can commit.
    pub(crate) fn rows_leave(self: &Arc<Self>, level: Option<u64>, table: &str) -> RowsLeaving {
        let table = level.map_or_else(|| table_hash(table), |level| level_table_hash(level, table));
        self.left.lock().entry(table).or_default().under_way += 1;
        RowsLeaving {
            locks: Arc::clone(self),
            table,
        }
    }

    /// How many commits have moved rows of partitioned table `table` (of branch level
    /// `level`) to another partition. `None`: one is doing it now.
    pub(crate) fn landed(&self, level: Option<u64>, table: &str) -> Option<u64> {
        let table = level.map_or_else(|| table_hash(table), |level| level_table_hash(level, table));
        let landings = self.landings.lock();
        landings
            .get(&table)
            .map_or(Some(0), |landings| (landings.under_way == 0).then_some(landings.done))
    }

    /// A statement that loaded change epoch `epoch` of `table` (of branch level `level`)
    /// before it read a row finds the row gone once it holds its lock: may it have been
    /// stored again in another partition, rather than deleted? A partition is remembered as
    /// a whole, so another row that left it meanwhile makes this true as well.
    pub(crate) fn rows_left_since(&self, level: Option<u64>, table: &str, epoch: u64) -> bool {
        let table = level.map_or_else(|| table_hash(table), |level| level_table_hash(level, table));
        self.left
            .lock()
            .get(&table)
            .is_some_and(|partition| partition.under_way > 0 || partition.until > epoch)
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

    #[inline]
    pub(super) fn untracked_table_epoch_by_hash(&self, hash: u64) -> u64 {
        self.untracked_epoch_slot_of(hash).load(Ordering::SeqCst)
    }

    /// Monotonic counter of non-escrow main-branch mutations on `table`.
    #[inline]
    pub fn non_escrow_table_epoch(&self, table: &str) -> u64 {
        self.non_escrow_epoch_slot_of(table_hash(table)).load(Ordering::SeqCst)
    }

    #[inline]
    fn in_flight_slot_idx(table: &str) -> usize {
        let bucket = (table_hash(table) as usize) % IN_FLIGHT_BUCKETS;
        let stripe = (current_thread_token() as usize) & (IN_FLIGHT_STRIPES - 1);
        bucket * IN_FLIGHT_STRIPES + stripe
    }

    /// Mark a table mutation in flight until the returned guard drops after
    /// RocksDB write, row-cache invalidation, SMFI/ART update, and epoch bump.
    #[inline]
    pub fn begin_table_mutation(&self, table: &str) -> InFlightTableMutationGuard<'_> {
        let idx = Self::in_flight_slot_idx(table);
        let slot = self.in_flight_mutations.get(idx).map(|entry| {
            entry.0.fetch_add(1, Ordering::SeqCst);
            &entry.0
        });
        InFlightTableMutationGuard { slot }
    }

    /// Owned variant of [`Self::begin_table_mutation`].
    #[inline]
    pub fn begin_table_mutation_owned(self: &Arc<Self>, table: &str) -> OwnedInFlightTableMutationGuard {
        let idx = Self::in_flight_slot_idx(table);
        if let Some(entry) = self.in_flight_mutations.get(idx) {
            entry.0.fetch_add(1, Ordering::SeqCst);
        }
        OwnedInFlightTableMutationGuard {
            locks: Arc::clone(self),
            slot_idx: idx,
        }
    }

    /// Returns `true` if any thread currently has an in-flight mutation fence
    /// on `table`'s bucket.
    #[inline]
    pub fn has_in_flight_mutation(&self, table: &str) -> bool {
        let bucket = (table_hash(table) as usize) % IN_FLIGHT_BUCKETS;
        let base = bucket * IN_FLIGHT_STRIPES;
        self.in_flight_mutations
            .get(base..base + IN_FLIGHT_STRIPES)
            .is_some_and(|slots| slots.iter().any(|slot| slot.0.load(Ordering::SeqCst) != 0))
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
                esc.commit_holder.is_some_and(|(h, _)| h != owner) || esc.claims_iter().any(|(h, _)| h != owner)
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
            if let Some(outcome) = self.try_acquire_in_shard(&mut state, owner, key, mode) {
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

    pub(crate) fn lock_for_escrow_promotion(
        &self,
        owner: u64,
        table: &str,
        row_id: u64,
        bounds: RowLockBounds,
    ) -> Result<EscrowPromoteLockGuard<'_>> {
        let key = RowKey::new(table, row_id);
        let prev = {
            let mut state = self.shard(key).state.lock();
            Self::try_acquire_for_escrow_promote_in_shard(&mut state, owner, key)
        };
        let prev = match prev {
            Some(prev) => prev,
            None => self.lock_contended_with_try(owner, key, table, row_id, RowLockMode::Update, bounds, |state| {
                Self::try_acquire_for_escrow_promote_in_shard(state, owner, key)
            })?,
        };
        Ok(EscrowPromoteLockGuard {
            locks: self,
            owner,
            key,
            prev: Some(prev),
        })
    }

    #[inline]
    fn try_acquire_for_escrow_promote_in_shard(
        state: &mut ShardState,
        owner: u64,
        key: RowKey,
    ) -> Option<PrevEscrowPromoteLock> {
        let pid = current_backend_pid();
        match state.rows.get_mut(&key) {
            None => {
                state.rows.insert(key, LockHolders::Exclusive { owner, pid });
                Some(PrevEscrowPromoteLock::WasNone)
            }
            Some(LockHolders::Exclusive { owner: holder, .. }) => {
                if *holder == owner {
                    Some(PrevEscrowPromoteLock::AlreadyExclusive)
                } else {
                    None
                }
            }
            Some(holders @ LockHolders::Shared(_)) => {
                let sole_owner_pid = match holders {
                    LockHolders::Shared(list) => match list.as_slice() {
                        [(h, old_pid)] if *h == owner => Some(*old_pid),
                        _ => None,
                    },
                    _ => None,
                };
                if let Some(old_pid) = sole_owner_pid {
                    *holders = LockHolders::Exclusive { owner, pid };
                    Some(PrevEscrowPromoteLock::WasShared(old_pid))
                } else {
                    None
                }
            }
            Some(LockHolders::Escrow(_)) => {
                let sole_owner = matches!(
                    state.rows.get(&key),
                    Some(LockHolders::Escrow(esc))
                        if !esc.claims_iter().any(|(h, _)| h != owner)
                            && esc.commit_holder.is_none_or(|(h, _)| h == owner)
                );
                if sole_owner {
                    let prev_cached = state.escrow_cache.remove(&key);
                    let Some(LockHolders::Escrow(prev_esc)) =
                        state.rows.insert(key, LockHolders::Exclusive { owner, pid })
                    else {
                        unreachable!();
                    };
                    Some(PrevEscrowPromoteLock::WasEscrow(prev_esc, prev_cached))
                } else {
                    None
                }
            }
        }
    }

    fn revert_escrow_promotion(&self, owner: u64, key: RowKey, prev: PrevEscrowPromoteLock) {
        if matches!(prev, PrevEscrowPromoteLock::AlreadyExclusive) {
            return;
        }
        let shard = self.shard(key);
        let mut evicted_cache = None;
        let mut state = shard.state.lock();
        let still_mine = matches!(
            state.rows.get(&key),
            Some(LockHolders::Exclusive { owner: holder, .. }) if *holder == owner
        );
        if !still_mine {
            return;
        }
        match prev {
            PrevEscrowPromoteLock::AlreadyExclusive => return,
            PrevEscrowPromoteLock::WasNone => {
                state.rows.remove(&key);
            }
            PrevEscrowPromoteLock::WasShared(pid) => {
                state.rows.insert(key, LockHolders::Shared(vec![(owner, pid)]));
            }
            PrevEscrowPromoteLock::WasEscrow(esc, cached_opt) => {
                state.rows.insert(key, LockHolders::Escrow(esc));
                if let Some(cached) = cached_opt {
                    evicted_cache = Some(self.upsert_escrow_cache(&mut state, key, cached));
                }
            }
        }
        if state.waiting > 0 && state.waiters.iter().any(|w| w.key == key) {
            shard.released.notify_all();
        }
        drop(state);
        drop(evicted_cache);
    }

    #[inline]
    fn try_acquire_in_shard(
        &self,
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
                        if !esc.claims_iter().any(|(h, _)| h != owner)
                            && esc.commit_holder.is_none_or(|(h, _)| h == owner)
                );
                if sole_owner {
                    if let Some(removed) = state.escrow_cache.remove(&key) {
                        let b = removed.approx_bytes();
                        state.escrow_bytes = state.escrow_bytes.saturating_sub(b);
                        self.record_escrow_bytes_delta(0, b);
                    }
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
                let mut out: Vec<u64> = esc.claims_iter().map(|(h, _)| h).filter(|&h| h != owner).collect();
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
        self.lock_contended_with_try(owner, key, table, row_id, mode, bounds, |state| {
            self.try_acquire_in_shard(state, owner, key, mode)
        })
    }

    #[cold]
    #[allow(clippy::too_many_arguments)]
    fn lock_contended_with_try<T: Send>(
        &self,
        owner: u64,
        key: RowKey,
        table: &str,
        row_id: u64,
        mode: RowLockMode,
        bounds: RowLockBounds,
        mut try_acquire: impl FnMut(&mut ShardState) -> Option<T> + Send,
    ) -> Result<T> {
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
                if let Some(acquired) = try_acquire(&mut state) {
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

    fn unlock_in_shard(shard: &Shard, state: &mut ShardState, owner: u64, key: RowKey) {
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
            if state.rows.is_empty() && state.rows.capacity() > 64 {
                state.rows.shrink_to_fit();
            } else if state.rows.capacity() > (state.rows.len().saturating_mul(8)).max(256) {
                state.rows.shrink_to_fit();
            }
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

    /// Let `owner`'s hold of `key` go (nothing if another owner holds it).
    pub fn unlock(&self, owner: u64, key: RowKey) {
        let shard = self.shard(key);
        let mut state = shard.state.lock();
        Self::unlock_in_shard(shard, &mut state, owner, key);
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
                .or_else(|| esc.claims_iter().next().map(|(h, _)| h)),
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
                        for (owner, pid) in esc.claims_iter() {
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
                            for (owner, pid) in esc.claims_iter() {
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

    #[inline]
    fn try_claim_existing_escrow(
        state: &mut ShardState,
        key: RowKey,
        owner: u64,
        pid: i32,
        col_idx: usize,
        is_int4: bool,
        delta: i64,
    ) -> Option<EscrowClaimOutcome> {
        match state.rows.get_mut(&key) {
            Some(LockHolders::Exclusive { .. } | LockHolders::Shared(_)) => Some(EscrowClaimOutcome::Fallback),
            Some(LockHolders::Escrow(esc)) => {
                if esc.col_idx != col_idx || esc.is_int4 != is_int4 {
                    return Some(EscrowClaimOutcome::Fallback);
                }
                Some(match esc.check_and_add(owner, pid, delta) {
                    Some((pos_added, neg_added)) => EscrowClaimOutcome::Claimed { pos_added, neg_added },
                    None => EscrowClaimOutcome::Fallback,
                })
            }
            None => None,
        }
    }

    #[inline]
    fn try_insert_escrow_claim(
        state: &mut ShardState,
        key: RowKey,
        col_idx: usize,
        is_int4: bool,
        committed_val: i64,
        owner: u64,
        pid: i32,
        delta: i64,
    ) -> EscrowClaimOutcome {
        let mut esc = state.alloc_escrow_hold(col_idx, is_int4, committed_val, None);
        match esc.check_and_add(owner, pid, delta) {
            Some((pos_added, neg_added)) => {
                state.rows.insert(key, LockHolders::Escrow(esc));
                EscrowClaimOutcome::Claimed { pos_added, neg_added }
            }
            None => {
                let _ = state.recycle_or_defer_escrow_hold(esc);
                EscrowClaimOutcome::Fallback
            }
        }
    }

    #[inline]
    fn matched_escrow_cache(
        state: &ShardState,
        key: RowKey,
        expected_epoch: u64,
        schema_gen: u64,
        col_idx: usize,
        is_int4: bool,
    ) -> Option<i64> {
        state
            .escrow_cache
            .get(&key)
            .filter(|cached| {
                cached.non_escrow_epoch == expected_epoch
                    && cached.schema_gen == schema_gen
                    && cached.col_idx == col_idx
                    && cached.is_int4 == is_int4
            })
            .map(|cached| cached.committed_val)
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
        F: FnOnce() -> Result<Option<(Option<crate::Tuple>, Vec<u8>, Option<i64>, Option<usize>)>>,
    {
        let key = RowKey::new(table, row_id);
        let shard = self.shard(key);
        let pid = current_backend_pid();
        let cur_epoch = self.non_escrow_table_epoch(table);

        {
            let mut state = shard.state.lock();
            if let Some(outcome) = Self::try_claim_existing_escrow(&mut state, key, owner, pid, col_idx, is_int4, delta)
            {
                return Ok(outcome);
            }
            if let Some(committed_val) =
                Self::matched_escrow_cache(&state, key, cur_epoch, schema_gen, col_idx, is_int4)
            {
                return Ok(Self::try_insert_escrow_claim(
                    &mut state,
                    key,
                    col_idx,
                    is_int4,
                    committed_val,
                    owner,
                    pid,
                    delta,
                ));
            }
        }

        let pre_epoch = self.non_escrow_table_epoch(table);

        // Cold cache miss: load committed row without holding the shard mutex.
        let Some((maybe_tuple, mut raw_bytes, maybe_val, precomputed_val_off)) = load_committed()? else {
            return Ok(EscrowClaimOutcome::RowMissing);
        };
        let Some(committed_val) = maybe_val else {
            return Ok(EscrowClaimOutcome::Fallback);
        };
        let (tuple_opt, raw_val_offset) = if let Some(val_off) = precomputed_val_off {
            (None, Some(val_off))
        } else if let Some(mut tuple) = maybe_tuple {
            tuple.row_id = None;
            tuple.branch_id = None;
            let val_off = match compute_bincode_numeric_offset_and_tail(&raw_bytes, &tuple, col_idx, is_int4) {
                Some((val_off, maybe_tail)) => {
                    if let Some(tail_pos) = maybe_tail {
                        raw_bytes.truncate(tail_pos + 1);
                        if let Some(tag) = raw_bytes.get_mut(tail_pos) {
                            *tag = 0;
                        }
                    }
                    Some(val_off)
                }
                None => {
                    if !super::row_format_v2::is_v2_row(&raw_bytes) {
                        if let Ok(norm) = bincode::serialize(&tuple) {
                            raw_bytes = norm;
                        }
                        compute_bincode_numeric_offset(&raw_bytes, &tuple, col_idx, is_int4)
                    } else {
                        None
                    }
                }
            };
            (None, val_off)
        } else {
            return Ok(EscrowClaimOutcome::Fallback);
        };

        let (evicted, outcome) = {
            let mut state = shard.state.lock();
            if self.non_escrow_table_epoch(table) != pre_epoch {
                return Ok(EscrowClaimOutcome::Fallback);
            }
            if let Some(outcome) = Self::try_claim_existing_escrow(&mut state, key, owner, pid, col_idx, is_int4, delta)
            {
                return Ok(outcome);
            }

            let evicted = self.upsert_escrow_cache(
                &mut state,
                key,
                CachedEscrowRow {
                    non_escrow_epoch: pre_epoch,
                    schema_gen,
                    col_idx,
                    is_int4,
                    committed_val,
                    hot_version_ready_epoch: None,
                    tuple: tuple_opt,
                    raw_bytes: Arc::new(raw_bytes),
                    raw_val_offset,
                },
            );
            let outcome =
                Self::try_insert_escrow_claim(&mut state, key, col_idx, is_int4, committed_val, owner, pid, delta);
            (evicted, outcome)
        };
        drop(evicted);
        Ok(outcome)
    }

    pub(crate) fn peek_escrow_cached_tuple(&self, table: &str, row_id: u64, schema_gen: u64) -> Option<crate::Tuple> {
        let key = RowKey::new(table, row_id);
        let cur_epoch = self.non_escrow_table_epoch(table);
        let shard = self.shard(key);
        let state = shard.state.lock();
        let cached = state.escrow_cache.get(&key)?;
        if cached.non_escrow_epoch == cur_epoch && cached.schema_gen == schema_gen {
            let mut tuple = match cached.tuple {
                Some(ref t) => (**t).clone(),
                None => super::row_format_v2::decode_row_auto(&cached.raw_bytes).ok()?,
            };
            if let Some(slot) = tuple.values.get_mut(cached.col_idx) {
                *slot = if cached.is_int4 {
                    crate::Value::Int4(cached.committed_val as i32)
                } else {
                    crate::Value::Int8(cached.committed_val)
                };
            }
            Some(tuple)
        } else {
            None
        }
    }

    pub(crate) fn peek_escrow_committed_projected(
        &self,
        table: &str,
        row_id: u64,
        schema_gen: u64,
        pk_col_idx: usize,
        output_indices: &[usize],
        out_vals: &mut Vec<crate::Value>,
    ) -> Option<Result<crate::Value>> {
        self.peek_escrow_cached_projected(
            table,
            row_id,
            schema_gen,
            pk_col_idx,
            usize::MAX,
            false,
            0,
            output_indices,
            out_vals,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn peek_escrow_cached_projected(
        &self,
        table: &str,
        row_id: u64,
        schema_gen: u64,
        pk_col_idx: usize,
        delta_col_idx: usize,
        is_int4: bool,
        net_delta: i128,
        output_indices: &[usize],
        out_vals: &mut Vec<crate::Value>,
    ) -> Option<Result<crate::Value>> {
        let key = RowKey::new(table, row_id);
        let cur_epoch = self.non_escrow_table_epoch(table);
        let shard = self.shard(key);
        let state = shard.state.lock();
        let cached = state.escrow_cache.get(&key)?;
        if cached.non_escrow_epoch != cur_epoch || cached.schema_gen != schema_gen {
            return None;
        }
        let mut fallback_tuple: Option<crate::Tuple> = None;
        let mut col_val = |idx: usize| -> Option<Result<crate::Value>> {
            let val = if idx == cached.col_idx {
                if cached.is_int4 {
                    crate::Value::Int4(cached.committed_val as i32)
                } else {
                    crate::Value::Int8(cached.committed_val)
                }
            } else if let Some(ref t) = cached.tuple {
                t.values.get(idx)?.clone()
            } else if super::row_format_v2::is_v2_row(&cached.raw_bytes) {
                super::row_format_v2::RowV2Ref::parse(&cached.raw_bytes)?.decode_column(idx)?
            } else if let Some(extracted) = extract_bincode_col_value(&cached.raw_bytes, idx) {
                extracted
            } else {
                if fallback_tuple.is_none() {
                    fallback_tuple = super::row_format_v2::decode_row_auto(&cached.raw_bytes).ok();
                }
                fallback_tuple.as_ref()?.values.get(idx)?.clone()
            };
            if idx != delta_col_idx || net_delta == 0 {
                return Some(Ok(val));
            }
            match val {
                crate::Value::Int4(v) if is_int4 => match apply_escrow_delta_checked(i64::from(v), true, net_delta) {
                    Ok(next) => Some(Ok(crate::Value::Int4(next as i32))),
                    Err(e) => Some(Err(e)),
                },
                crate::Value::Int8(v) if !is_int4 => match apply_escrow_delta_checked(v, false, net_delta) {
                    Ok(next) => Some(Ok(crate::Value::Int8(next))),
                    Err(e) => Some(Err(e)),
                },
                _ => None,
            }
        };
        let pk_val = match col_val(pk_col_idx)? {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        };
        out_vals.clear();
        out_vals.reserve(output_indices.len());
        for &idx in output_indices {
            match col_val(idx) {
                Some(Ok(v)) => out_vals.push(v),
                Some(Err(e)) => {
                    out_vals.clear();
                    return Some(Err(e));
                }
                None => {
                    out_vals.clear();
                    return None;
                }
            }
        }
        Some(Ok(pk_val))
    }

    #[inline]
    fn remove_escrow_cache_entry(&self, state: &mut ShardState, key: &RowKey) -> Option<CachedEscrowRow> {
        let removed = state.escrow_cache.remove(key);
        if let Some(ref e) = removed {
            let b = e.approx_bytes();
            state.escrow_bytes = state.escrow_bytes.saturating_sub(b);
            self.record_escrow_bytes_delta(0, b);
        }
        removed
    }

    #[inline]
    fn upsert_escrow_cache(
        &self,
        state: &mut ShardState,
        key: RowKey,
        cached: CachedEscrowRow,
    ) -> Vec<CachedEscrowRow> {
        let new_bytes = cached.approx_bytes();
        let mut evicted: Vec<CachedEscrowRow> = Vec::new();
        if self.escrow_max_bytes == 0 || new_bytes > self.escrow_max_bytes || new_bytes > self.escrow_shard_cap_bytes {
            if let Some(removed) = self.remove_escrow_cache_entry(state, &key) {
                evicted.push(removed);
            }
            evicted.push(cached);
            return evicted;
        }
        if let Some(old_bytes) = state.escrow_cache.get(&key).map(CachedEscrowRow::approx_bytes) {
            if new_bytes <= old_bytes {
                if let Some(old_entry) = state.escrow_cache.insert(key, cached) {
                    evicted.push(old_entry);
                }
                let freed = old_bytes - new_bytes;
                if freed > 0 {
                    state.escrow_bytes = state.escrow_bytes.saturating_sub(freed);
                    self.record_escrow_bytes_delta(0, freed);
                }
                return evicted;
            }
            if let Some(old_entry) = self.remove_escrow_cache_entry(state, &key) {
                evicted.push(old_entry);
            }
            state.escrow_order.retain(|k| *k != key);
        }

        let mut removed_bytes = 0usize;
        let mut deferred_active: Vec<RowKey> = Vec::new();
        let max_steps = state.escrow_order.len();
        let mut steps = 0usize;
        while (state.escrow_bytes.saturating_add(new_bytes) > self.escrow_shard_cap_bytes
            || self
                .escrow_used_bytes
                .load(Ordering::Relaxed)
                .saturating_sub(removed_bytes)
                .saturating_add(new_bytes)
                > self.escrow_max_bytes)
            && steps < max_steps
        {
            steps += 1;
            let Some(victim) = state.escrow_order.pop_front() else {
                break;
            };
            if !state.escrow_cache.contains_key(&victim) {
                continue;
            }
            if state.rows.contains_key(&victim) {
                deferred_active.push(victim);
                continue;
            }
            if let Some(entry) = state.escrow_cache.remove(&victim) {
                let b = entry.approx_bytes();
                state.escrow_bytes = state.escrow_bytes.saturating_sub(b);
                removed_bytes = removed_bytes.saturating_add(b);
                evicted.push(entry);
            }
        }
        for active_key in deferred_active {
            state.escrow_order.push_back(active_key);
        }
        if removed_bytes > 0 {
            self.record_escrow_bytes_delta(0, removed_bytes);
        }
        if state.escrow_bytes.saturating_add(new_bytes) > self.escrow_shard_cap_bytes {
            evicted.push(cached);
            return evicted;
        }
        let reserved = {
            let mut cur = self.escrow_used_bytes.load(Ordering::Acquire);
            loop {
                let Some(next) = cur.checked_add(new_bytes).filter(|&n| n <= self.escrow_max_bytes) else {
                    break false;
                };
                match self
                    .escrow_used_bytes
                    .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                {
                    Ok(_) => break true,
                    Err(actual) => cur = actual,
                }
            }
        };
        if !reserved {
            evicted.push(cached);
            return evicted;
        }
        if let Some(ref b) = self.budget {
            b.record_escrow_delta(new_bytes, 0);
        }
        state.escrow_order.push_back(key);
        state.escrow_bytes = state.escrow_bytes.saturating_add(new_bytes);
        state.escrow_cache.insert(key, cached);
        evicted
    }

    #[inline]
    fn apply_cached_escrow_update(
        &self,
        state: &mut ShardState,
        key: RowKey,
        upd: CachedEscrowUpdate,
    ) -> Vec<CachedEscrowRow> {
        match upd.raw_bytes {
            Some(raw_bytes) => self.upsert_escrow_cache(
                state,
                key,
                CachedEscrowRow {
                    non_escrow_epoch: upd.non_escrow_epoch,
                    schema_gen: upd.schema_gen,
                    col_idx: upd.col_idx,
                    is_int4: upd.is_int4,
                    committed_val: upd.new_val,
                    hot_version_ready_epoch: upd.hot_version_ready_epoch,
                    tuple: None,
                    raw_bytes,
                    raw_val_offset: upd.raw_val_offset,
                },
            ),
            None => {
                if let (Some(existing), Some(val_off)) = (state.escrow_cache.get_mut(&key), upd.raw_val_offset) {
                    let old_bytes = existing.approx_bytes();
                    let raw = Arc::make_mut(&mut existing.raw_bytes);
                    let patched_ok = if upd.is_int4 {
                        raw.get_mut(val_off..val_off + 4).is_some_and(|slot| {
                            slot.copy_from_slice(&(upd.new_val as i32).to_le_bytes());
                            true
                        })
                    } else {
                        raw.get_mut(val_off..val_off + 8).is_some_and(|slot| {
                            slot.copy_from_slice(&upd.new_val.to_le_bytes());
                            true
                        })
                    };
                    if patched_ok {
                        existing.non_escrow_epoch = upd.non_escrow_epoch;
                        existing.schema_gen = upd.schema_gen;
                        existing.col_idx = upd.col_idx;
                        existing.is_int4 = upd.is_int4;
                        existing.committed_val = upd.new_val;
                        existing.hot_version_ready_epoch = upd.hot_version_ready_epoch;
                        existing.tuple = None;
                        existing.raw_val_offset = Some(val_off);
                        let new_bytes = existing.approx_bytes();
                        if new_bytes != old_bytes {
                            state.escrow_bytes =
                                state.escrow_bytes.saturating_sub(old_bytes).saturating_add(new_bytes);
                            self.record_escrow_bytes_delta(new_bytes, old_bytes);
                        }
                        return Vec::new();
                    }
                }
                self.remove_escrow_cache_entry(state, &key).into_iter().collect()
            }
        }
    }

    /// Probe `escrow_cache` for a single-row autocommit binary update while holding `owner`'s
    /// exclusive row lock (or when no lock holder exists on `key`).
    pub(crate) fn peek_escrow_cached_for_autocommit(
        &self,
        table: &str,
        row_id: u64,
        owner: u64,
        schema_gen: u64,
        col_idx: usize,
        is_int4: bool,
    ) -> Option<(u64, AcquiredEscrowCached)> {
        let key = RowKey::new(table, row_id);
        let cur_epoch = self.non_escrow_table_epoch(table);
        let shard = self.shard(key);
        let state = shard.state.lock();
        let holder_ok = match state.rows.get(&key) {
            None => true,
            Some(LockHolders::Exclusive { owner: h, .. }) => *h == owner,
            Some(_) => false,
        };
        if !holder_ok {
            return None;
        }
        let cached = state.escrow_cache.get(&key)?;
        if cached.non_escrow_epoch != cur_epoch
            || cached.schema_gen != schema_gen
            || cached.col_idx != col_idx
            || cached.is_int4 != is_int4
        {
            return None;
        }
        Some((
            cur_epoch,
            AcquiredEscrowCached {
                col_idx: cached.col_idx,
                is_int4: cached.is_int4,
                committed_val: cached.committed_val,
                hot_version_ready_epoch: cached.hot_version_ready_epoch,
                tuple: cached.tuple.clone(),
                raw_bytes: Arc::clone(&cached.raw_bytes),
                raw_val_offset: cached.raw_val_offset,
            },
        ))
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
        let mut deferred_hold: Option<Box<EscrowHoldState>> = None;
        {
            let mut state = shard.state.lock();
            let mut owner_removed = false;
            let mut remove_entry = false;
            if let Some(LockHolders::Escrow(esc)) = state.rows.get_mut(&key) {
                esc.sum_pos_claims = (esc.sum_pos_claims - pos_added).max(0);
                esc.sum_neg_claims = (esc.sum_neg_claims - neg_added).min(0);
                if remove_owner && esc.remove_claim(owner) {
                    owner_removed = true;
                }
                if esc.claims_is_empty() && esc.commit_holder.is_none() {
                    remove_entry = true;
                }
            }
            if remove_entry {
                if let Some(LockHolders::Escrow(esc)) = state.rows.remove(&key) {
                    deferred_hold = state.recycle_or_defer_escrow_hold(esc);
                }
            }
            if owner_removed && state.waiting > 0 && (remove_entry || state.waiters.iter().any(|w| w.key == key)) {
                shard.released.notify_all();
            }
        }
        drop(deferred_hold);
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
                let mut esc = state.alloc_escrow_hold(0, false, 0, Some((owner, pid)));
                esc.push_claim(owner, pid);
                state.rows.insert(key, LockHolders::Escrow(esc));
            }
        }
        let cached = state
            .escrow_cache
            .get(&key)
            .filter(|c| c.non_escrow_epoch == expected_non_escrow_epoch && c.schema_gen == schema_gen)
            .map(|c| AcquiredEscrowCached {
                col_idx: c.col_idx,
                is_int4: c.is_int4,
                committed_val: c.committed_val,
                hot_version_ready_epoch: c.hot_version_ready_epoch,
                tuple: c.tuple.clone(),
                raw_bytes: Arc::clone(&c.raw_bytes),
                raw_val_offset: c.raw_val_offset,
            });
        EscrowCommitTry::Acquired(cached)
    }

    /// Acquire the short in-memory commit slot for an escrow transaction WITHOUT
    /// waiting on other transactions' uncommitted `EscrowClaim`s. Returns `Some(AcquiredEscrowCached)`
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
    ) -> Result<Option<AcquiredEscrowCached>> {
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
        committed_update: Option<CachedEscrowUpdate>,
    ) {
        let shard = self.shard(key);
        let deferred_cached;
        let mut deferred_hold: Option<Box<EscrowHoldState>> = None;
        {
            let mut state = shard.state.lock();
            let mut remove_entry = false;

            if let Some(LockHolders::Escrow(esc)) = state.rows.get_mut(&key) {
                if esc.commit_holder.is_some_and(|(h, _)| h == owner) {
                    esc.commit_holder = None;
                }
                esc.remove_claim(owner);
                esc.sum_pos_claims = (esc.sum_pos_claims - pos_added).max(0);
                esc.sum_neg_claims = (esc.sum_neg_claims - neg_added).min(0);
                if let Some(ref upd) = committed_update {
                    esc.committed_val = upd.new_val;
                }
                if esc.claims_is_empty() && esc.commit_holder.is_none() {
                    remove_entry = true;
                }
            }

            deferred_cached = match committed_update {
                Some(upd) if self.non_escrow_epoch_slot_of(key.table).load(Ordering::SeqCst) == upd.non_escrow_epoch => {
                    self.apply_cached_escrow_update(&mut state, key, upd)
                }
                _ => self.remove_escrow_cache_entry(&mut state, &key).into_iter().collect(),
            };

            if remove_entry {
                if let Some(LockHolders::Escrow(esc)) = state.rows.remove(&key) {
                    deferred_hold = state.recycle_or_defer_escrow_hold(esc);
                }
            }
            if state.waiting > 0 {
                if !remove_entry && state.waiters.iter().all(|w| w.escrow_commit && w.key == key) {
                    shard.released.notify_one();
                } else {
                    shard.released.notify_all();
                }
            }
        }
        drop(deferred_hold);
        drop(deferred_cached);
    }

    /// Atomically settle multiple cohort participants' escrow claims and release
    /// the leader's commit holder for `key` under a single shard lock.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn finish_cohort_escrow_commit(
        &self,
        commit_owner: u64,
        key: RowKey,
        first_claim: (u64, i128, i128),
        extra_claims: &[(u64, i128, i128)],
        committed_update: Option<CachedEscrowUpdate>,
    ) {
        let shard = self.shard(key);
        let deferred_cached;
        let mut deferred_hold: Option<Box<EscrowHoldState>> = None;
        {
            let mut state = shard.state.lock();
            let mut remove_entry = false;

            if let Some(LockHolders::Escrow(esc)) = state.rows.get_mut(&key) {
                if esc.commit_holder.is_some_and(|(h, _)| h == commit_owner) {
                    esc.commit_holder = None;
                }
                for &(txn_id, pos_added, neg_added) in std::iter::once(&first_claim).chain(extra_claims.iter()) {
                    esc.remove_claim(txn_id);
                    esc.sum_pos_claims = (esc.sum_pos_claims - pos_added).max(0);
                    esc.sum_neg_claims = (esc.sum_neg_claims - neg_added).min(0);
                }
                if let Some(ref upd) = committed_update {
                    esc.committed_val = upd.new_val;
                }
                if esc.claims_is_empty() && esc.commit_holder.is_none() {
                    remove_entry = true;
                }
            }

            deferred_cached = match committed_update {
                Some(upd) if self.non_escrow_epoch_slot_of(key.table).load(Ordering::SeqCst) == upd.non_escrow_epoch => {
                    self.apply_cached_escrow_update(&mut state, key, upd)
                }
                _ => self.remove_escrow_cache_entry(&mut state, &key).into_iter().collect(),
            };

            if remove_entry {
                if let Some(LockHolders::Escrow(esc)) = state.rows.remove(&key) {
                    deferred_hold = state.recycle_or_defer_escrow_hold(esc);
                }
            }
            if state.waiting > 0 {
                if !remove_entry && state.waiters.iter().all(|w| w.escrow_commit && w.key == key) {
                    shard.released.notify_one();
                } else {
                    shard.released.notify_all();
                }
            }
        }
        drop(deferred_hold);
        drop(deferred_cached);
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

/// Owned (`Send + 'static`) handle to one row's exclusive write lock for async fast-path writes.
#[derive(Debug)]
pub struct OwnedRowLockGuard {
    locks: Arc<RowLocks>,
    owner: u64,
    key: RowKey,
    taken: bool,
}

impl OwnedRowLockGuard {
    pub fn acquire(locks: &Arc<RowLocks>, table: &str, row_id: u64, bounds: RowLockBounds) -> Result<Self> {
        let owner = statement_owner();
        let taken = locks.lock(owner, table, row_id, bounds)?;
        Ok(Self {
            locks: Arc::clone(locks),
            owner,
            key: RowKey::new(table, row_id),
            taken,
        })
    }

    /// Acquire an exclusive row lock and peek `escrow_cache` under the same shard mutex.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub(crate) fn acquire_and_peek_escrow_cached(
        locks: &Arc<RowLocks>,
        table: &str,
        row_id: u64,
        bounds: RowLockBounds,
        schema_gen: u64,
        col_idx: usize,
        is_int4: bool,
    ) -> Result<(Self, Option<(u64, AcquiredEscrowCached)>)> {
        let owner = statement_owner();
        let key = RowKey::new(table, row_id);
        let cur_epoch = locks.non_escrow_table_epoch(table);
        {
            let mut state = locks.shard(key).state.lock();
            if let Some(outcome) = locks.try_acquire_in_shard(&mut state, owner, key, RowLockMode::Update) {
                let taken = matches!(outcome, RowLockOutcome::Acquired);
                let peeked = state
                    .escrow_cache
                    .get(&key)
                    .filter(|cached| {
                        cached.non_escrow_epoch == cur_epoch
                            && cached.schema_gen == schema_gen
                            && cached.col_idx == col_idx
                            && cached.is_int4 == is_int4
                    })
                    .map(|cached| {
                        (
                            cur_epoch,
                            AcquiredEscrowCached {
                                col_idx: cached.col_idx,
                                is_int4: cached.is_int4,
                                committed_val: cached.committed_val,
                                hot_version_ready_epoch: cached.hot_version_ready_epoch,
                                tuple: cached.tuple.clone(),
                                raw_bytes: Arc::clone(&cached.raw_bytes),
                                raw_val_offset: cached.raw_val_offset,
                            },
                        )
                    });
                return Ok((
                    Self {
                        locks: Arc::clone(locks),
                        owner,
                        key,
                        taken,
                    },
                    peeked,
                ));
            }
        }
        let taken = locks
            .lock_contended_with_mode(owner, key, table, row_id, RowLockMode::Update, bounds)
            .map(|outcome| matches!(outcome, RowLockOutcome::Acquired))?;
        let peeked = locks.peek_escrow_cached_for_autocommit(table, row_id, owner, schema_gen, col_idx, is_int4);
        Ok((
            Self {
                locks: Arc::clone(locks),
                owner,
                key,
                taken,
            },
            peeked,
        ))
    }

    /// Store the updated `escrow_cache` entry and release the exclusive row lock under one shard lock.
    pub(crate) fn release_and_store_escrow_cached(mut self, table: &str, upd: CachedEscrowUpdate) {
        let was_taken = std::mem::replace(&mut self.taken, false);
        let store_ok = self.locks.non_escrow_table_epoch(table) == upd.non_escrow_epoch;
        let shard = self.locks.shard(self.key);
        let deferred_cached = {
            let mut state = shard.state.lock();
            let evicted = if store_ok && self.locks.non_escrow_table_epoch(table) == upd.non_escrow_epoch {
                self.locks.apply_cached_escrow_update(&mut state, self.key, upd)
            } else {
                Vec::new()
            };
            if was_taken {
                RowLocks::unlock_in_shard(shard, &mut state, self.owner, self.key);
            }
            evicted
        };
        drop(deferred_cached);
    }

    #[inline]
    pub fn owner(&self) -> u64 {
        self.owner
    }
}

impl Drop for OwnedRowLockGuard {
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

    #[test]
    fn in_flight_mutation_guard_fences_concurrent_threads_until_drop() {
        let locks = Arc::new(RowLocks::new());
        assert!(!locks.has_in_flight_mutation("t"));
        {
            let _g1 = locks.begin_table_mutation("t");
            assert!(locks.has_in_flight_mutation("t"));
            let _g2 = locks.begin_table_mutation_owned("t");
            assert!(locks.has_in_flight_mutation("t"));
            drop(_g1);
            assert!(locks.has_in_flight_mutation("t"));
        }
        assert!(!locks.has_in_flight_mutation("t"));
    }

    #[test]
    fn escrow_cache_respects_byte_budget_and_invalidates_table() {
        let budget = Arc::new(super::super::memory_budget::MemoryBudget::with_cache_size(
            16 * 1024 * 1024,
        ));
        let max_bytes = 8 * 1024;
        let locks = RowLocks::with_budget(max_bytes, Some(Arc::clone(&budget)));

        for rid in 1..=200u64 {
            let tup = crate::Tuple::new(vec![
                crate::Value::Int4(rid as i32),
                crate::Value::String("escrow-row-payload".to_string()),
                crate::Value::Int8(100),
            ]);
            let raw = bincode::serialize(&tup).unwrap();
            let outcome = locks
                .try_claim_escrow(rid, "hot_tbl", rid, 2, false, 10, 1, || {
                    Ok(Some((Some(tup), raw, Some(100), None)))
                })
                .unwrap();
            match outcome {
                EscrowClaimOutcome::Claimed { pos_added, neg_added } => {
                    locks.release_escrow_claim(rid, RowKey::new("hot_tbl", rid), pos_added, neg_added, true);
                }
                other => {
                    assert!(
                        matches!(other, EscrowClaimOutcome::Claimed { .. }),
                        "expected EscrowClaimOutcome::Claimed, got {other:?}"
                    );
                }
            }
        }

        assert!(
            locks.escrow_cache_bytes() <= max_bytes,
            "escrow cache bytes {} must stay within budget {}",
            locks.escrow_cache_bytes(),
            max_bytes
        );
        assert_eq!(
            budget.snapshot().escrow_cache_used_bytes,
            locks.escrow_cache_bytes()
        );

        let before_epoch = locks.non_escrow_table_epoch("hot_tbl");
        locks.invalidate_table("hot_tbl");
        assert_eq!(locks.escrow_cache_bytes(), 0);
        assert_eq!(budget.snapshot().escrow_cache_used_bytes, 0);
        assert_ne!(locks.non_escrow_table_epoch("hot_tbl"), before_epoch);
    }

    #[test]
    fn escrow_cache_enforces_existing_growth_cap_and_rejects_stale_commit_after_invalidate() {
        let max_bytes = 2048;
        let locks = RowLocks::with_budget(max_bytes, None);
        let key = RowKey::new("tbl_stale", 1);
        let pre_epoch = locks.non_escrow_table_epoch("tbl_stale");
        let tup = crate::Tuple::new(vec![crate::Value::Int4(1), crate::Value::Int8(10)]);
        let small_raw = bincode::serialize(&tup).unwrap();
        let outcome = locks
            .try_claim_escrow(100, "tbl_stale", 1, 1, false, 1, 1, || {
                Ok(Some((Some(tup), small_raw, Some(10), None)))
            })
            .unwrap();
        let (pos, neg) = match outcome {
            EscrowClaimOutcome::Claimed { pos_added, neg_added } => (pos_added, neg_added),
            other => {
                assert!(
                    matches!(other, EscrowClaimOutcome::Claimed { .. }),
                    "unexpected outcome: {other:?}"
                );
                return;
            }
        };

        // Growing update exceeding shard/total cap must not bypass budget.
        let big_raw = vec![0xAAu8; 4096];
        locks.finish_escrow_commit(
            100,
            key,
            pos,
            neg,
            Some(CachedEscrowUpdate {
                non_escrow_epoch: pre_epoch,
                schema_gen: 1,
                col_idx: 1,
                is_int4: false,
                new_val: 11,
                hot_version_ready_epoch: None,
                tuple: None,
                raw_bytes: Some(Arc::new(big_raw)),
                raw_val_offset: None,
            }),
        );
        assert!(locks.escrow_cache_bytes() <= max_bytes);

        // In-flight commit finishing after invalidate_table must not resurrect stale entry.
        let stale_epoch = locks.non_escrow_table_epoch("tbl_stale");
        let tup2 = crate::Tuple::new(vec![crate::Value::Int4(1), crate::Value::Int8(20)]);
        let raw2 = bincode::serialize(&tup2).unwrap();
        let outcome2 = locks
            .try_claim_escrow(101, "tbl_stale", 1, 1, false, 1, 1, || {
                Ok(Some((Some(tup2), raw2.clone(), Some(20), None)))
            })
            .unwrap();
        let (pos2, neg2) = match outcome2 {
            EscrowClaimOutcome::Claimed { pos_added, neg_added } => (pos_added, neg_added),
            other => panic!("unexpected outcome: {other:?}"),
        };
        locks.invalidate_table("tbl_stale");
        assert_eq!(locks.escrow_cache_bytes(), 0);

        locks.finish_escrow_commit(
            101,
            key,
            pos2,
            neg2,
            Some(CachedEscrowUpdate {
                non_escrow_epoch: stale_epoch,
                schema_gen: 1,
                col_idx: 1,
                is_int4: false,
                new_val: 21,
                hot_version_ready_epoch: None,
                tuple: None,
                raw_bytes: Some(Arc::new(raw2)),
                raw_val_offset: None,
            }),
        );
        assert_eq!(
            locks.escrow_cache_bytes(),
            0,
            "stale commit after invalidate_table must not resurrect escrow_cache entry"
        );
    }
}
