//! ART Index Manager
//!
//! Manages the lifecycle of ART indexes with automatic creation for:
//! - Primary Keys (PKs)
//! - Foreign Keys (FKs)
//! - Unique Constraints
//!
//! The manager handles:
//! - Automatic index creation during DDL operations
//! - Constraint enforcement (uniqueness, referential integrity)
//! - Index maintenance on DML operations (INSERT/UPDATE/DELETE)
//! - Index persistence and recovery

use super::art_index::{AdaptiveRadixTree, ArtIndexError, ArtIndexStats, ArtIndexType, ArtResult};
use super::art_node::RowId;
use super::index_form::IndexForm;
use super::index_snapshot::ArtIndexSnapshot;
use crate::{DataType, Schema, Tuple, Value};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard};

/// Shared handle to a single ART index tree.
///
/// Callers must keep the read/write lock scope as tight as possible and must
/// follow the locking rules documented on [`ArtIndexManager`].
pub type SharedArtIndex = Arc<RwLock<AdaptiveRadixTree>>;

/// Reversible live-replay index changes. The storage engine commits this only
/// after the corresponding RocksDB row/counter batch succeeds. No tree lock is
/// held across another tree lock or the storage write.
pub(crate) struct ReplicatedIndexChange {
    undo: Vec<ReplicatedIndexUndo>,
}

struct ReplicatedIndexUndo {
    tree: SharedArtIndex,
    key: Vec<u8>,
    row_id: RowId,
    unique: bool,
    dense_int: Option<(i64, usize)>,
    /// Restore a removed membership; otherwise remove an added membership.
    restore: bool,
}

impl ReplicatedIndexChange {
    pub(crate) fn commit(mut self) {
        self.undo.clear();
    }

    pub(crate) fn rollback(&mut self) -> ArtResult<()> {
        let mut first_error = None;
        while let Some(change) = self.undo.pop() {
            let mut tree = change.tree.write().unwrap_or_else(|e| e.into_inner());
            let result = if change.restore {
                let present = if change.unique {
                    match tree.get(&change.key) {
                        Some(owner) if owner != change.row_id => {
                            if first_error.is_none() {
                                first_error = Some(ArtIndexError::Internal(
                                    "live replay rollback encountered a different index owner".into(),
                                ));
                            }
                            continue;
                        }
                        Some(_) => true,
                        None => false,
                    }
                } else {
                    tree.get_all(&change.key).contains(&change.row_id)
                };
                if present {
                    Ok(())
                } else {
                    tree.insert(&change.key, change.row_id).map(|()| {
                        if let Some((value, width)) = change.dense_int {
                            tree.record_dense_int_insert(width, value);
                        }
                    })
                }
            } else if change.unique {
                // Never remove a different row's claim during rollback.
                if tree.get(&change.key) == Some(change.row_id) {
                    tree.remove(&change.key).map(|removed| {
                        if removed.is_some() {
                            if let Some((value, _)) = change.dense_int {
                                tree.record_dense_int_delete(value);
                            }
                        }
                    })
                } else {
                    Ok(())
                }
            } else {
                tree.remove_value(&change.key, change.row_id).map(|_| ())
            };
            if let Err(error) = result {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

impl Drop for ReplicatedIndexChange {
    fn drop(&mut self) {
        if let Err(error) = self.rollback() {
            tracing::error!("Failed to roll back live replication index changes: {}", error);
        }
    }
}

/// What [`ArtIndexManager::register_index_entry`] does when the key it is asked
/// for is already held by another index (sprinter 3f8e05a39baf).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IndexNamePolicy {
    /// The RELATION namespace — the caller NAMED this index (`CREATE INDEX ux`,
    /// a named FK constraint). A taken name is the user's to resolve, so the DDL
    /// fails with `IndexAlreadyExists` rather than quietly using another name.
    Refuse,
    /// The CONSTRAINT namespace — the name is DERIVED from `(table, columns)`,
    /// so a clash is the engine's to solve: register under the smallest free
    /// `{base}_{n}`. Never fails for a name reason, and never evicts the holder.
    MintFree,
}

/// A registered index: per-registration metadata plus the shared tree handle.
///
/// The metadata mirrors the immutable identity fields inside the tree
/// (`table`, `columns`, `index_type`) so hot paths can answer "which indexes
/// belong to this table?" without taking any tree lock. The metadata is only
/// mutated while holding the global `indexes` WRITE lock (table rename).
#[derive(Debug, Clone)]
struct IndexEntry {
    /// Table this index belongs to (mirrors `tree.table()`).
    table: String,
    /// Indexed columns (mirrors `tree.columns()`).
    columns: Vec<String>,
    /// Index kind (mirrors `tree.index_type()`).
    index_type: ArtIndexType,
    /// The user-facing CONSTRAINT name this index enforces, when the registry
    /// key was MINTED rather than chosen by the user.
    ///
    /// NOT a registry key, and NOT persisted: `IndexEntry` derives
    /// `Debug, Clone` only — there is no `serde` on it — so this field changes
    /// no on-disk format. It exists because a constraint's name and its index's
    /// name live in two different namespaces (see
    /// [`ArtIndexManager::create_constraint_unique_index`]) and a 23505 has to
    /// print the one the USER wrote: Prisma parses that name out of the message
    /// into `P2002`.
    ///
    /// `None` for a user `CREATE INDEX` (whose key IS its user-facing name),
    /// for a column-flag UNIQUE (which has no user-written constraint name),
    /// and for a constraint whose name is the minted one anyway.
    constraint_label: Option<String>,
    /// What the index holds beyond a column list: a partial index's predicate,
    /// an expression index's key expressions ([`IndexForm`]). `None` for an
    /// index over plain columns of every row. Not persisted: compiled from the
    /// index's durable definition when the index is registered.
    form: Option<Arc<IndexForm>>,
    /// The actual tree, individually locked.
    tree: SharedArtIndex,
    /// Spec R5.4 (review F3): the keys of this (PRIMARY KEY / UNIQUE) index that an
    /// open transaction took out — its DELETE, or its UPDATE that moved the value —
    /// with the transaction and the row that held them ([`KeyHold`]). Read and
    /// written only under `tree`'s WRITE lock, so a claim of a key and its removal
    /// or restore are one step each. Empty for every other index.
    holds: Arc<parking_lot::Mutex<HashMap<Vec<u8>, (u64, RowId)>>>,
    /// How many keys `holds` has: a claim's one load while nobody holds a key.
    hold_count: Arc<AtomicUsize>,
}

impl IndexEntry {
    fn new(tree: AdaptiveRadixTree) -> Self {
        Self::with_label(tree, None)
    }

    fn with_label(tree: AdaptiveRadixTree, constraint_label: Option<String>) -> Self {
        Self {
            table: tree.table().to_string(),
            columns: tree.columns().to_vec(),
            index_type: tree.index_type(),
            constraint_label,
            form: None,
            tree: Arc::new(RwLock::new(tree)),
            holds: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            hold_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// The entry of a partial or expression index over `form`.
    fn with_form(tree: AdaptiveRadixTree, form: Arc<IndexForm>) -> Self {
        let mut entry = Self::with_label(tree, None);
        entry.form = Some(form);
        entry
    }

    /// A partial or expression index's key for a row given as a map from column
    /// name to value.
    fn form_key_for_map(&self, row: &HashMap<String, Value>) -> FormKey {
        match &self.form {
            None => FormKey::Plain,
            Some(form) => form.key_for_map(row).map_or(FormKey::NoEntry, FormKey::Key),
        }
    }

    /// [`Self::form_key_for_map`] for a row given as its schema and tuple.
    fn form_key_for_tuple(&self, schema: &Schema, tuple: &Tuple) -> FormKey {
        match &self.form {
            None => FormKey::Plain,
            Some(form) => form.key_for_tuple(schema, tuple).map_or(FormKey::NoEntry, FormKey::Key),
        }
    }

    /// Spec R5.4 (review F3): the hold of `key`, taken under `tree`'s write lock.
    /// `rule` decides what an insert of `key` for `row_id` does about it: a hold of
    /// this same row is lifted (the key is restored, or the row is written back
    /// with it); one of another row refuses a claim by any other transaction
    /// ([`HoldRule::Claim`]) and is left in place by maintenance of a stored row
    /// ([`HoldRule::Maintain`], which inserts as it always did). `Err` carries the
    /// hold that refused.
    fn settle_hold(&self, name: &str, key: &[u8], row_id: RowId, rule: HoldRule) -> Result<(), KeyHold> {
        if self.hold_count.load(Ordering::Acquire) == 0 {
            return Ok(());
        }
        let mut holds = self.holds.lock();
        let Some(&(owner, held_row)) = holds.get(key) else {
            return Ok(());
        };
        let lifted = held_row == row_id || matches!(rule, HoldRule::Claim(Some(claimant)) if claimant == owner);
        if lifted {
            holds.remove(key);
            self.hold_count.fetch_sub(1, Ordering::AcqRel);
            return Ok(());
        }
        match rule {
            HoldRule::Maintain => Ok(()),
            HoldRule::Claim(_) => Err(KeyHold {
                index: name.to_string(),
                key: key.to_vec(),
                owner,
                row_id: held_row,
            }),
        }
    }

    /// Spec R5.4 (review F3): `owner` took `key` of row `row_id` out. Under `tree`'s
    /// write lock, with the removal.
    fn hold(&self, key: Vec<u8>, owner: u64, row_id: RowId) {
        if self.holds.lock().insert(key, (owner, row_id)).is_none() {
            self.hold_count.fetch_add(1, Ordering::AcqRel);
        }
    }
}

/// Spec R5.4 (review F3): a PRIMARY KEY / UNIQUE key an open transaction took out of
/// its index — its DELETE, or its UPDATE that moved the value — which it will put
/// back if it rolls back. Until that transaction ends the key is not free for any
/// other writer: an INSERT that claimed it went ahead at once, and after the
/// remover's ROLLBACK two rows shared one primary key; an UPDATE or DELETE that
/// probed it found nothing and lost its change. A claim of a held key is refused
/// with the hold; the claimant waits for the row's write lock, which the remover
/// holds until it ends (`StorageEngine::wait_out_key_hold`), and claims again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyHold {
    /// The index whose key is held.
    pub index: String,
    /// The encoded key.
    pub key: Vec<u8>,
    /// The transaction that took it out.
    pub owner: u64,
    /// The row that had it.
    pub row_id: RowId,
}

/// One key of several tables ([`ArtIndexManager::key_across_tables`]).
#[derive(Debug)]
pub(crate) struct KeyAcrossTables {
    /// Table, index name, index.
    held_in: Vec<(String, String, IndexEntry)>,
}

/// Which table has a key ([`KeyAcrossTables::find`]).
#[derive(Debug)]
pub(crate) enum KeyFound<'a> {
    /// A row of this table.
    In(&'a str),
    /// A row that another transaction has taken it from, and may give it back to.
    TakenOutOf(&'a str, KeyHold),
}

impl KeyAcrossTables {
    /// Where the row with the key `row[column]…` is, apart from the table `except` and
    /// from what the transaction `own` itself took out.
    pub(crate) fn find(&self, row: &HashMap<String, Value>, except: &str, own: u64) -> Option<KeyFound<'_>> {
        self.find_in(row, except, own, None)
    }

    /// Like [`Self::find`], optionally restricting probes to tables in `only` (`RS-14(a)`).
    pub(crate) fn find_in(
        &self,
        row: &HashMap<String, Value>,
        except: &str,
        own: u64,
        only: Option<&[String]>,
    ) -> Option<KeyFound<'_>> {
        // The indexes agree on their column order as a rule: encode once.
        let mut encoded: Option<(&[String], Vec<u8>)> = None;
        for (table, name, entry) in self
            .held_in
            .iter()
            .filter(|(table, _, _)| table != except && only.is_none_or(|allowed| allowed.iter().any(|a| a == table)))
        {
            if encoded.as_ref().is_none_or(|(columns, _)| *columns != entry.columns) {
                let values: Option<Vec<&Value>> = entry
                    .columns
                    .iter()
                    .map(|column| row.get(column).filter(|v| !matches!(v, Value::Null)))
                    .collect();
                encoded = Some((
                    &entry.columns,
                    ArtIndexManager::encode_key_from_values(values?.into_iter()),
                ));
            }
            let Some((_, key)) = &encoded else {
                continue;
            };
            let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
            if tree.contains(key) {
                return Some(KeyFound::In(table));
            }
            if entry.hold_count.load(Ordering::Acquire) > 0 {
                if let Some(&(owner, row_id)) = entry.holds.lock().get(key).filter(|(owner, _)| *owner != own) {
                    let hold = KeyHold {
                        index: name.clone(),
                        key: key.clone(),
                        owner,
                        row_id,
                    };
                    return Some(KeyFound::TakenOutOf(table, hold));
                }
            }
        }
        None
    }
}

/// Spec R5.4 (review F3): what an insert into an enforcing index does about a held
/// key ([`IndexEntry::settle_hold`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HoldRule {
    /// Maintenance of a row that is stored, or is written whatever the index says
    /// (an UPDATE's new key, a restore): another row's hold stays, the key goes in.
    Maintain,
    /// A claim for a row not yet written, by this transaction (`None`: no
    /// transaction): another transaction's hold refuses it.
    Claim(Option<u64>),
}

/// Whether the row whose index entries are being maintained is ALREADY STORED
/// at the moment an index refuses its key.
///
/// This one fact decides what a refusal is allowed to do to the ART, and it is
/// a property of the CALLER, not of the row: the same funnels are reached both
/// from a path that is about to unwind the row and from paths that have already
/// written it (or will write it whatever the ART answers). Guessing it wrong in
/// either direction corrupts something:
///
/// * [`RowState::NotStored`] — the caller propagates the refusal and the row
///   never becomes a tuple. Every entry it wrote before the refusal is a
///   PHANTOM: nothing will ever delete it (there is no row whose DELETE would),
///   the next legitimate writer of that value is rejected as a duplicate of a
///   row that does not exist, and a lookup that finds it resolves to a row id
///   holding nothing. So the row is maintained ALL-OR-NOTHING.
/// * [`RowState::Stored`] — the row is durable, or the caller stores it
///   regardless of what the ART returns. Taking its entries back would strip a
///   STORED row of its PRIMARY KEY and of every other unique entry it
///   legitimately owns: a full scan would still count the row while
///   `WHERE pk = …` could not find it, and its primary key would be FREE for a
///   second row to claim. So nothing is ever taken back — the funnel keeps
///   maintaining the row's other indexes and reports the refusal, which means a
///   duplicate is now stored and must be surfaced, never swallowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowState {
    /// The row does not exist yet, and the caller unwinds it on a refusal.
    NotStored,
    /// The row is already stored, or will be stored whatever the ART returns.
    Stored,
}

/// sprinter 6bc4a4040eb7 (B3 fourth fix pass): what one row does to main's indexes
/// in a table a MERGE BRANCH lands.
pub(crate) struct MergedRowChange<'a> {
    /// The row.
    pub(crate) row_id: RowId,
    /// Its committed image on main, if it has one.
    pub(crate) old: Option<&'a Tuple>,
    /// What it becomes; `None` when it is deleted.
    pub(crate) new: Option<&'a Tuple>,
}

/// What [`ArtIndexManager::claim_merged_table_keys`] found.
pub(crate) enum MergedKeysOutcome {
    /// Every key the rows take is theirs now. Hold the claim across the commit.
    Claimed(MergedKeysClaim),
    /// An enforcing index holds a key for a row outside the merge.
    HeldBy {
        /// The merged row that wanted the key.
        wanted_by: RowId,
        /// The constraint, as a 23505 names it.
        constraint: String,
        /// Its columns.
        columns: Vec<String>,
    },
}

/// One tree's part of a claim.
struct MergedTreeClaim {
    tree: SharedArtIndex,
    enforcing: bool,
    /// Keys this claim entered, for that row.
    entered: Vec<(Vec<u8>, RowId, Option<(i64, usize)>)>,
    /// Keys this claim moved from one merged row to another: `(key, from, to)`.
    moved: Vec<(Vec<u8>, RowId, RowId)>,
    /// Keys only an old image holds. They stay with that row until its new image is
    /// committed, so no key is ever without an owner.
    freed: Vec<(Vec<u8>, RowId, Option<(i64, usize)>)>,
}

/// The index side of one table's landing, between the claim and the commit:
/// [`Self::finish`] once the rows are committed, dropped to put every key back
/// when they are not (also on an unwind). Putting back cannot fail for lack of a
/// key: nothing else can have taken a key this claim holds, and no key it moved
/// away from a row was given to anyone but the row it moved to.
pub(crate) struct MergedKeysClaim {
    trees: Vec<MergedTreeClaim>,
    settled: bool,
}

impl MergedKeysClaim {
    /// A failed write may have applied. The caller will reconcile every affected
    /// membership from committed storage; dropping must not blindly undo it.
    pub(crate) fn disarm_for_reconciliation(mut self) {
        self.settled = true;
    }
    /// The rows are committed: the keys only their old images held go.
    pub(crate) fn finish(mut self) -> ArtResult<()> {
        self.settled = true;
        let mut first_error = None;
        for claim in &self.trees {
            let mut tree = claim.tree.write().unwrap_or_else(|e| e.into_inner());
            for (key, row_id, dense) in &claim.freed {
                let removed = if claim.enforcing {
                    if tree.get(key) != Some(*row_id) {
                        continue;
                    }
                    tree.remove(key).map(|removed| {
                        if removed.is_some() {
                            if let Some((value, _)) = dense {
                                tree.record_dense_int_delete(*value);
                            }
                        }
                    })
                } else {
                    tree.remove_value(key, *row_id).map(|_| ())
                };
                if let Err(e) = removed {
                    first_error.get_or_insert(e);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

impl Drop for MergedKeysClaim {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        for claim in self.trees.iter().rev() {
            let mut tree = claim.tree.write().unwrap_or_else(|e| e.into_inner());
            for (key, from, to) in claim.moved.iter().rev() {
                if tree.get(key) == Some(*to) {
                    let back = tree.remove(key).and_then(|_| tree.insert(key, *from));
                    if let Err(e) = back {
                        tracing::error!("MERGE BRANCH: giving a key back to row {}: {}", from, e);
                    }
                }
            }
            for (key, row_id, dense) in claim.entered.iter().rev() {
                let removed = if claim.enforcing {
                    if tree.get(key) != Some(*row_id) {
                        continue;
                    }
                    tree.remove(key).map(|removed| {
                        if removed.is_some() {
                            if let Some((value, _)) = dense {
                                tree.record_dense_int_delete(*value);
                            }
                        }
                    })
                } else {
                    tree.remove_value(key, *row_id).map(|_| ())
                };
                if let Err(e) = removed {
                    tracing::error!("MERGE BRANCH: taking back a key of row {}: {}", row_id, e);
                }
            }
        }
    }
}

/// One row a transaction has staged a change of, as
/// [`ArtIndexManager::apply_staged_rows_to_index`] takes it: both images full width.
pub(crate) struct StagedIndexRow {
    pub(crate) row_id: RowId,
    /// The committed image: `None` for a row only this transaction has.
    pub(crate) committed: Option<Tuple>,
    /// The staged image: `None` for a staged delete.
    pub(crate) staged: Option<Tuple>,
}

/// One such row's keys in one index. `None`: the image has no entry there.
#[derive(Debug, Clone)]
pub(crate) struct StagedIndexKeys {
    pub(crate) row_id: RowId,
    pub(crate) committed: Option<Vec<u8>>,
    pub(crate) staged: Option<Vec<u8>>,
}

/// Compact rollback record for a single index's batch-claimed entries during
/// transactional streaming `COPY`. Stores only `(encoded_key, row_id, dense_int_pk_value)`
/// instead of full `Tuple` / `HashMap` clones.
#[derive(Clone)]
pub struct ClaimedIndexBatch {
    pub index_name: String,
    pub entries: Vec<(Vec<u8>, RowId, Option<i64>)>,
}

/// What a row's key in one index is, as far as the index's form decides it.
enum FormKey {
    /// An index over plain columns: the caller resolves them.
    Plain,
    /// A partial or expression index in which the row has no entry.
    NoEntry,
    /// A partial or expression index's key for the row.
    Key(Vec<Value>),
}

/// What [`ArtIndexManager::form_unique_check_for_update`] found.
#[derive(Debug)]
pub enum FormUniqueCheck {
    /// No partial or expression UNIQUE index objects to the row's new image.
    Free,
    /// The new image's key is another row's: the index's name, as a 23505 prints it.
    Taken(String),
    /// The key was taken out by a transaction that has not ended.
    Held(KeyHold),
}

/// One index of a table as a reader sees it
/// ([`ArtIndexManager::table_index_shapes`]).
#[derive(Debug, Clone)]
pub struct IndexShapeView {
    /// The index's name.
    pub name: String,
    /// Its kind.
    pub index_type: ArtIndexType,
    /// Its key parts: column names, or the text of an expression.
    pub columns: Vec<String>,
    /// Its form, when it is a partial or expression index.
    pub form: Option<Arc<IndexForm>>,
}

/// Outcome of a selective in-place index update (`ArtIndexManager::on_update_holding`).
#[derive(Debug, Default)]
pub struct UpdateIndexOutcome {
    /// True iff the table's PRIMARY KEY index had a key removed or replaced.
    pub pk_removed: bool,
    /// True iff any PRIMARY KEY or UNIQUE hold was recorded for the caller's txn.
    pub took_hold: bool,
    /// Names of the specific ART indexes that actually had entries mutated.
    pub touched_indexes: Vec<String>,
    /// Pre-image column values restricted to the touched indexes (for undo).
    pub old_values: HashMap<String, Value>,
    /// Post-image column values restricted to the touched indexes (for undo).
    pub new_values: HashMap<String, Value>,
}

/// Metadata about a foreign key constraint
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForeignKeyInfo {
    /// Name of the foreign key constraint
    pub name: String,
    /// Source table
    pub table: String,
    /// Source columns
    pub columns: Vec<String>,
    /// Referenced table
    pub ref_table: String,
    /// Referenced columns
    pub ref_columns: Vec<String>,
    /// Index name for this FK
    pub index_name: String,
}

#[derive(Debug, Clone)]
struct FkInfoRecord {
    info: ForeignKeyInfo,
    uid: u64,
}

/// sprinter 6bc4a4040eb7 (phase B2): one PRIMARY KEY / UNIQUE rule of a
/// table, as [`ArtIndexManager::enforced_unique_indexes`] reports it.
#[derive(Debug, Clone)]
pub struct EnforcedUniqueIndex {
    /// Registry key of the index (what `index_get_all` takes).
    pub index_name: String,
    /// The name a 23505 prints: the user's constraint name when the index
    /// key was minted for it, the index name otherwise.
    pub label: String,
    /// The indexed columns, in index order.
    pub columns: Vec<String>,
    /// PRIMARY KEY rather than UNIQUE.
    pub is_primary_key: bool,
}

/// A PK/UNIQUE index that already holds the key a write proposes, and the row
/// that holds it. Produced by [`ArtIndexManager::find_unique_conflict`].
#[derive(Debug, Clone)]
pub struct UniqueConflict {
    /// Name of the PK/UNIQUE index that reported the conflict.
    pub index_name: String,
    /// The indexed columns, in index order.
    pub columns: Vec<String>,
    /// The row_id of the conflicting (existing) row.
    pub row_id: RowId,
    /// Whether the conflict is on the PRIMARY KEY rather than a UNIQUE index.
    pub is_primary_key: bool,
}

/// Statistics for the ART manager
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ArtManagerStats {
    /// Total number of indexes
    pub total_indexes: u64,
    /// Number of PK indexes
    pub pk_indexes: u64,
    /// Number of FK indexes
    pub fk_indexes: u64,
    /// Number of UNIQUE indexes
    pub unique_indexes: u64,
    /// Number of manual indexes
    pub manual_indexes: u64,
    /// Total constraint checks performed
    pub constraint_checks: u64,
    /// Number of constraint violations caught
    pub violations_caught: u64,
    /// Number of index renames performed
    pub index_renames: u64,
}

#[derive(Debug, Default)]
struct AtomicArtManagerStats {
    total_indexes: AtomicU64,
    pk_indexes: AtomicU64,
    fk_indexes: AtomicU64,
    unique_indexes: AtomicU64,
    manual_indexes: AtomicU64,
    constraint_checks: AtomicU64,
    violations_caught: AtomicU64,
    index_renames: AtomicU64,
}

impl AtomicArtManagerStats {
    fn snapshot(&self) -> ArtManagerStats {
        ArtManagerStats {
            total_indexes: self.total_indexes.load(Ordering::Relaxed),
            pk_indexes: self.pk_indexes.load(Ordering::Relaxed),
            fk_indexes: self.fk_indexes.load(Ordering::Relaxed),
            unique_indexes: self.unique_indexes.load(Ordering::Relaxed),
            manual_indexes: self.manual_indexes.load(Ordering::Relaxed),
            constraint_checks: self.constraint_checks.load(Ordering::Relaxed),
            violations_caught: self.violations_caught.load(Ordering::Relaxed),
            index_renames: self.index_renames.load(Ordering::Relaxed),
        }
    }

    fn add_index(&self, index_type: ArtIndexType) {
        self.total_indexes.fetch_add(1, Ordering::Relaxed);
        match index_type {
            ArtIndexType::PrimaryKey => {
                self.pk_indexes.fetch_add(1, Ordering::Relaxed);
            }
            ArtIndexType::ForeignKey => {
                self.fk_indexes.fetch_add(1, Ordering::Relaxed);
            }
            ArtIndexType::Unique => {
                self.unique_indexes.fetch_add(1, Ordering::Relaxed);
            }
            ArtIndexType::Manual => {
                self.manual_indexes.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn remove_index(&self, index_type: ArtIndexType) {
        self.total_indexes.fetch_sub(1, Ordering::Relaxed);
        match index_type {
            ArtIndexType::PrimaryKey => {
                self.pk_indexes.fetch_sub(1, Ordering::Relaxed);
            }
            ArtIndexType::ForeignKey => {
                self.fk_indexes.fetch_sub(1, Ordering::Relaxed);
            }
            ArtIndexType::Unique => {
                self.unique_indexes.fetch_sub(1, Ordering::Relaxed);
            }
            ArtIndexType::Manual => {
                self.manual_indexes.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }
}

/// ART Index Manager
///
/// Thread-safe manager for all ART indexes in the database.
///
/// # Locking rules (deadlock safety)
///
/// Each index tree carries its own `RwLock` (see [`SharedArtIndex`]) so that
/// writers on one table no longer block readers/writers on unrelated tables.
///
/// 1. The global `indexes` map lock is taken as READ on all DML/lookup paths
///    (concurrent across tables). It is taken as WRITE only for registry
///    changes: create, drop, and rename.
/// 2. Lock order is strictly `global map lock -> (at most one) tree lock`.
///    A tree lock may be acquired while holding the global lock, but the
///    global lock must NEVER be acquired while holding a tree lock.
/// 3. INVARIANT: never hold two tree locks simultaneously. Iteration loops
///    (`on_insert*`, `on_delete*`, constraint checks, `clear_table_indexes`)
///    lock one tree, release it, then lock the next. In particular, the FK
///    existence check (`check_fk_constraints` / `unique_key_exists` reading
///    another table's PK index) acquires the referenced tree's lock only
///    while holding no other tree lock. Because no thread ever waits on a
///    tree lock while holding another tree lock, no lock-cycle (deadlock)
///    can form regardless of table/FK topology.
/// 4. The name maps (`pk_indexes`, `fk_indexes`, `fk_info`, `unique_indexes`,
///    `table_indexes`) are leaf locks: clone the names you need and release
///    them before taking the global map lock or any tree lock. In particular
///    `table_indexes` is NEVER held while `indexes` (or a tree) is held, so it
///    adds no new lock rank — a writer must not hold `indexes` and
///    `table_indexes` at once (register/drop/rename take each in its own
///    block), which is what keeps the leaf discipline cycle-free.
/// 5. Per-table filtering uses the metadata cached in [`IndexEntry`]
///    (no tree lock needed). The DML mutation loops (`on_insert*`,
///    `on_delete*`) resolve a table's complete index set from `table_indexes`
///    (leaf lock: clone the names, release, then look each entry up in
///    `indexes`) — an O(own indexes) lookup that DOES cover Manual (plain
///    secondary) indexes, unlike the partial `pk_indexes`/`fk_indexes`/
///    `unique_indexes` maps. DDL / snapshot scans (`drop_table_indexes`,
///    `rename_table_indexes`, `export_table_snapshot`, `list_table_indexes`)
///    still filter the entry map by `entry.table`.
#[derive(Debug)]
pub struct ArtIndexManager {
    /// All indexes by name
    indexes: RwLock<HashMap<String, IndexEntry>>,
    /// Primary key index name by table
    pk_indexes: RwLock<HashMap<String, String>>,
    /// Foreign key indexes by table (table -> list of FK index names)
    fk_indexes: RwLock<HashMap<String, Vec<String>>>,
    /// Foreign key metadata by index name
    fk_info: RwLock<HashMap<String, FkInfoRecord>>,
    /// Monotonic FK registration sequence for statement-cutoff parent renames
    next_fk_uid: AtomicU64,
    /// Unique constraint indexes by table (table -> list of unique index names)
    unique_indexes: RwLock<HashMap<String, Vec<String>>>,
    /// W3.4 §3.2: complete per-table index name list — PK, FK, Unique, AND
    /// Manual. The DML mutation loops resolve a table's own indexes here in
    /// O(own indexes) instead of scanning the global `indexes` map, whose cost
    /// is O(all registered indexes system-wide) (the "many-table scaling
    /// cliff"). It is a DERIVED index of `indexes`, kept in lock-step at every
    /// register/drop/rename choke point so it can never drift (asserted by the
    /// register/drop/rename/clear consistency test). TRUNCATE
    /// (`clear_table_indexes`) does NOT touch it — the registrations survive,
    /// only the trees are emptied. Leaf lock (see locking rules #4/#5).
    table_indexes: RwLock<HashMap<String, Vec<String>>>,
    /// Statistics
    stats: AtomicArtManagerStats,
    /// Spec R5 decision 7 (R5.3): indexes a `CREATE INDEX` is building, by name,
    /// each with how many statements hold it hidden. Writers maintain a hidden index
    /// (it is a registered index like any other), and the lookups that choose an
    /// index for a read skip it ([`Self::find_column_index`],
    /// [`Self::index_covering_columns`]), so a reader never takes an index whose
    /// backfill has not finished for the whole truth (it used to answer 0 rows
    /// while one ran). It becomes visible in the statement's publication, after its
    /// durable group. A count, so two statements racing on one name cannot reveal
    /// each other's.
    hidden: RwLock<HashMap<String, usize>>,
    /// How many names [`Self::hidden`] holds: the read path's one load while no
    /// index is being built.
    hidden_names: AtomicU64,
    /// Has a partial or expression index ever been registered? The write path's
    /// one load ([`Self::table_forms`]) while none has.
    any_form: AtomicBool,
    /// R4.2 durable-snapshot validity tracking. `true` means the persisted
    /// snapshot markers (if any) still describe the current in-memory state.
    /// The FIRST mutation after a checkpoint flips it and fires
    /// `snapshot_invalidation_hook` exactly once, which durably deletes the
    /// markers — so a crash can never leave a stale snapshot trusted.
    /// Hot-path cost: one relaxed atomic load per index mutation.
    snapshot_clean: AtomicBool,
    /// Engine-wired callback that deletes the ART snapshot markers in RocksDB.
    snapshot_invalidation_hook: RwLock<Option<InvalidationHook>>,
    /// Monotonic process-unique manager identity for `Weak` ART probe side-caching.
    manager_id: u64,
    /// Monotonic registry generation bumped on every index registration, drop,
    /// retirement, rename, or hide/reveal state transition.
    registry_epoch: AtomicU64,
}

/// Opaque wrapper so the manager can keep `#[derive(Debug)]`.
#[derive(Clone)]
pub struct InvalidationHook(pub Arc<dyn Fn() + Send + Sync>);

impl std::fmt::Debug for InvalidationHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InvalidationHook")
    }
}

impl Default for ArtIndexManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Stable on-disk tag for [`ArtIndexType`] (snapshot format).
pub(crate) fn index_type_tag(index_type: ArtIndexType) -> u8 {
    match index_type {
        ArtIndexType::PrimaryKey => 0,
        ArtIndexType::ForeignKey => 1,
        ArtIndexType::Unique => 2,
        ArtIndexType::Manual => 3,
    }
}

/// Decode a sign-flipped big-endian integer key (encoding v2 — the inverse of
/// `ArtIndexManager::encode_value_into` for `Int2/Int4/Int8`).
#[inline]
fn decode_int_key(key: &[u8], width: usize) -> Option<i64> {
    super::art_index::decode_v2_int_key(key, width)
}

static NEXT_ART_MANAGER_ID: AtomicU64 = AtomicU64::new(1);

/// Weak handle to an `AdaptiveRadixTree` lock so probe side-caches never extend
/// the lifetime of a dropped or rebuilt index.
pub type WeakArtTree = std::sync::Weak<RwLock<AdaptiveRadixTree>>;

struct WeakProbeSlot {
    manager_id: u64,
    epoch: u64,
    is_pk: bool,
    name: String,
    tree: WeakArtTree,
}

const WEAK_PROBE_SLOTS: usize = 8;

thread_local! {
    static WEAK_ART_PROBE_CACHE: std::cell::RefCell<(usize, Vec<WeakProbeSlot>)> =
        const { std::cell::RefCell::new((0, Vec::new())) };
}

fn tls_lookup_weak_tree(
    manager_id: u64,
    epoch: u64,
    is_pk: bool,
    name: &str,
) -> Option<Arc<RwLock<AdaptiveRadixTree>>> {
    WEAK_ART_PROBE_CACHE.with(|cell| {
        let Ok(cache) = cell.try_borrow() else {
            return None;
        };
        for slot in &cache.1 {
            if slot.manager_id == manager_id && slot.epoch == epoch && slot.is_pk == is_pk && slot.name == name {
                return slot.tree.upgrade();
            }
        }
        None
    })
}

fn tls_store_weak_tree(manager_id: u64, epoch: u64, is_pk: bool, name: &str, tree: WeakArtTree) {
    WEAK_ART_PROBE_CACHE.with(|cell| {
        let Ok(mut cache) = cell.try_borrow_mut() else {
            return;
        };
        for slot in &mut cache.1 {
            if slot.manager_id == manager_id && slot.is_pk == is_pk && slot.name == name {
                slot.epoch = epoch;
                slot.tree = tree;
                return;
            }
        }
        if cache.1.len() < WEAK_PROBE_SLOTS {
            cache.1.push(WeakProbeSlot {
                manager_id,
                epoch,
                is_pk,
                name: name.to_string(),
                tree,
            });
        } else {
            let idx = cache.0 % WEAK_PROBE_SLOTS;
            cache.0 = cache.0.wrapping_add(1);
            if let Some(slot) = cache.1.get_mut(idx) {
                slot.manager_id = manager_id;
                slot.epoch = epoch;
                slot.is_pk = is_pk;
                slot.name.clear();
                slot.name.push_str(name);
                slot.tree = tree;
            }
        }
    });
}

const DENSE_PK_MAP_SLOTS: usize = 4;

struct DensePkMapSlot {
    manager_id: u64,
    registry_epoch: u64,
    table: String,
    mutation_epoch: Arc<std::sync::atomic::AtomicU64>,
    map: Arc<super::art_index::DenseIntRowMap>,
}

thread_local! {
    static TLS_DENSE_PK_MAP: std::cell::RefCell<(usize, Vec<DensePkMapSlot>)> =
        const { std::cell::RefCell::new((0, Vec::new())) };
}

#[inline]
#[allow(clippy::option_option)]
fn tls_lookup_dense_pk_map(
    manager_id: u64,
    registry_epoch: u64,
    table: &str,
    key_width: usize,
    key_val: i64,
) -> Option<Option<RowId>> {
    TLS_DENSE_PK_MAP.with(|cell| {
        let Ok(cache) = cell.try_borrow() else {
            return None;
        };
        for slot in &cache.1 {
            if slot.manager_id == manager_id
                && slot.registry_epoch == registry_epoch
                && slot.table == table
                && slot.map.key_width == key_width
                && slot.mutation_epoch.load(Ordering::Acquire) == slot.map.built_epoch
            {
                return Some(slot.map.get(key_val));
            }
        }
        None
    })
}

/// Free this thread's map of `table`, for a caller that found it outdated and got no other.
fn tls_release_dense_pk_map(manager_id: u64, table: &str) {
    TLS_DENSE_PK_MAP.with(|cell| {
        if let Ok(mut cache) = cell.try_borrow_mut() {
            cache
                .1
                .retain(|slot| slot.manager_id != manager_id || slot.table != table);
        }
    });
}

fn tls_store_dense_pk_map(
    manager_id: u64,
    registry_epoch: u64,
    table: &str,
    mutation_epoch: Arc<std::sync::atomic::AtomicU64>,
    map: Arc<super::art_index::DenseIntRowMap>,
) {
    TLS_DENSE_PK_MAP.with(|cell| {
        let Ok(mut cache) = cell.try_borrow_mut() else {
            return;
        };
        for slot in &mut cache.1 {
            if slot.manager_id == manager_id && slot.table == table {
                slot.registry_epoch = registry_epoch;
                slot.mutation_epoch = mutation_epoch;
                slot.map = map;
                return;
            }
        }
        if cache.1.len() < DENSE_PK_MAP_SLOTS {
            cache.1.push(DensePkMapSlot {
                manager_id,
                registry_epoch,
                table: table.to_string(),
                mutation_epoch,
                map,
            });
        } else {
            let idx = cache.0 % DENSE_PK_MAP_SLOTS;
            cache.0 = cache.0.wrapping_add(1);
            if let Some(slot) = cache.1.get_mut(idx) {
                slot.manager_id = manager_id;
                slot.registry_epoch = registry_epoch;
                slot.table.clear();
                slot.table.push_str(table);
                slot.mutation_epoch = mutation_epoch;
                slot.map = map;
            }
        }
    });
}

impl ArtIndexManager {
    /// Create a new ART index manager
    pub fn new() -> Self {
        Self {
            indexes: RwLock::new(HashMap::new()),
            pk_indexes: RwLock::new(HashMap::new()),
            fk_indexes: RwLock::new(HashMap::new()),
            fk_info: RwLock::new(HashMap::new()),
            next_fk_uid: AtomicU64::new(0),
            unique_indexes: RwLock::new(HashMap::new()),
            table_indexes: RwLock::new(HashMap::new()),
            hidden: RwLock::new(HashMap::new()),
            hidden_names: AtomicU64::new(0),
            any_form: AtomicBool::new(false),
            stats: AtomicArtManagerStats::default(),
            // Armed at startup: markers from a previous clean shutdown must
            // be invalidated by the first mutation of this process.
            snapshot_clean: AtomicBool::new(true),
            snapshot_invalidation_hook: RwLock::new(None),
            manager_id: NEXT_ART_MANAGER_ID.fetch_add(1, Ordering::Relaxed),
            registry_epoch: AtomicU64::new(1),
        }
    }

    /// Current registry epoch (changes whenever any index is registered,
    /// dropped, retired, renamed, hidden, or revealed).
    #[inline]
    pub fn registry_epoch(&self) -> u64 {
        self.registry_epoch.load(Ordering::Acquire)
    }

    #[inline]
    fn bump_registry_epoch(&self) {
        self.registry_epoch.fetch_add(1, Ordering::AcqRel);
    }

    /// Resolve a `Weak` handle to `table`'s PK ART tree alongside the current
    /// `registry_epoch` (never retains an `Arc` once dropped).
    pub fn pk_tree_weak(&self, table: &str) -> Option<(WeakArtTree, u64)> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let epoch = self.registry_epoch();
        let pk_name = {
            let pk_indexes = self.pk_indexes_read();
            pk_indexes.get(table).cloned()?
        };
        let indexes = self.indexes_read();
        let entry = indexes.get(&pk_name)?;
        Some((Arc::downgrade(&entry.tree), epoch))
    }

    /// Resolve a `Weak` handle to a named ART tree alongside `registry_epoch`.
    pub fn index_tree_weak(&self, index_name: &str) -> Option<(WeakArtTree, u64)> {
        let epoch = self.registry_epoch();
        let indexes = self.indexes_read();
        let entry = indexes.get(index_name)?;
        Some((Arc::downgrade(&entry.tree), epoch))
    }

    #[inline]
    fn resolve_pk_tree_cached(&self, table: &str) -> Option<Arc<RwLock<AdaptiveRadixTree>>> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let epoch = self.registry_epoch();
        if let Some(tree) = tls_lookup_weak_tree(self.manager_id, epoch, true, table) {
            return Some(tree);
        }
        let pk_name = {
            let pk_indexes = self.pk_indexes_read();
            pk_indexes.get(table).cloned()?
        };
        let arc_tree = {
            let indexes = self.indexes_read();
            Arc::clone(&indexes.get(&pk_name)?.tree)
        };
        tls_store_weak_tree(self.manager_id, epoch, true, table, Arc::downgrade(&arc_tree));
        Some(arc_tree)
    }

    #[inline]
    fn resolve_index_tree_cached(&self, index_name: &str) -> Option<Arc<RwLock<AdaptiveRadixTree>>> {
        let epoch = self.registry_epoch();
        if let Some(tree) = tls_lookup_weak_tree(self.manager_id, epoch, false, index_name) {
            return Some(tree);
        }
        let arc_tree = {
            let indexes = self.indexes_read();
            Arc::clone(&indexes.get(index_name)?.tree)
        };
        tls_store_weak_tree(self.manager_id, epoch, false, index_name, Arc::downgrade(&arc_tree));
        Some(arc_tree)
    }

    // =========================================================================
    // R4.2: DURABLE SNAPSHOT SUPPORT
    // =========================================================================

    /// Wire the callback that durably deletes the persisted snapshot markers.
    /// Called once by the storage engine at open.
    pub fn set_snapshot_invalidation_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self
            .snapshot_invalidation_hook
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(InvalidationHook(hook));
    }

    /// Re-arm the validity flag after a checkpoint wrote fresh markers.
    pub fn mark_snapshot_clean(&self) {
        self.snapshot_clean.store(true, Ordering::Release);
    }

    /// True when no index mutation happened since the last checkpoint /
    /// `mark_snapshot_clean`. The checkpoint writer uses this to detect a
    /// concurrent mutation racing the marker write.
    pub fn snapshot_is_clean(&self) -> bool {
        self.snapshot_clean.load(Ordering::Acquire)
    }

    /// Record an index mutation. The first call after a checkpoint fires the
    /// invalidation hook (durable marker delete); subsequent calls are a
    /// single relaxed atomic load.
    #[inline]
    fn note_mutation(&self) {
        if self.snapshot_clean.load(Ordering::Relaxed) && self.snapshot_clean.swap(false, Ordering::AcqRel) {
            let hook = self
                .snapshot_invalidation_hook
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some(hook) = hook {
                (hook.0)();
            }
        }
    }

    /// Export every ART index registered on `table` as snapshot entries.
    /// Each tree is read-locked one at a time (manager locking rules hold).
    pub fn export_table_snapshot(&self, table: &str) -> Vec<ArtIndexSnapshot> {
        if table.starts_with('\x01') {
            return Vec::new();
        }
        let owned_names: Vec<String> = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            let Some(names) = table_indexes.get(table) else {
                return Vec::new();
            };
            names.clone()
        };
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::with_capacity(owned_names.len());
        for name in &owned_names {
            if Self::is_retired_for_caller(name) {
                continue;
            }
            let Some(entry) = indexes.get(name) else {
                continue;
            };
            if entry.table != table {
                continue;
            }
            // A form index that lacks a row is left out: the snapshot then does
            // not match the registered set, and the next open rebuilds the
            // table's indexes from its rows, which finds the row again.
            if entry.form.as_ref().is_some_and(|form| form.is_incomplete()) {
                continue;
            }
            let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
            let mut entries: Vec<(Vec<u8>, Vec<u64>)> = Vec::new();
            for (key, row_id) in tree.iter() {
                match entries.last_mut() {
                    Some((last_key, ids)) if *last_key == key => ids.push(row_id),
                    _ => entries.push((key, vec![row_id])),
                }
            }
            out.push(ArtIndexSnapshot {
                name: name.clone(),
                table: entry.table.clone(),
                columns: entry.columns.clone(),
                index_type: index_type_tag(entry.index_type),
                entries,
            });
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    /// Bulk-load snapshot entries into an already-registered (empty) index.
    ///
    /// `dense_int_width` carries the byte width of a single-column integer
    /// primary key so the dense-int range-count stats are restored exactly as
    /// the scan path's `on_insert` would have built them.
    pub fn load_index_entries(
        &self,
        name: &str,
        entries: &[(Vec<u8>, Vec<u64>)],
        dense_int_width: Option<usize>,
    ) -> ArtResult<usize> {
        let empty = std::collections::HashSet::new();
        let (loaded, _) = self.load_index_entries_excluding(name, entries, dense_int_width, &empty)?;
        Ok(loaded)
    }

    /// Bulk-load snapshot entries while excluding any `row_id` present in
    /// `excluded_row_ids` (used by WAL-tail incremental crash recovery so
    /// post-checkpoint modified/deleted rows are re-inserted cleanly from
    /// their post-crash RocksDB state). Returns `(entries_loaded, max_row_id)`.
    pub fn load_index_entries_excluding(
        &self,
        name: &str,
        entries: &[(Vec<u8>, Vec<u64>)],
        dense_int_width: Option<usize>,
        excluded_row_ids: &std::collections::HashSet<u64>,
    ) -> ArtResult<(usize, Option<u64>)> {
        let entry = {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            indexes
                .get(name)
                .cloned()
                .ok_or_else(|| ArtIndexError::IndexNotFound(name.to_string()))?
        };
        let mut tree = entry.tree.write().unwrap_or_else(|e| e.into_inner());
        if tree.len() != 0 {
            return Err(ArtIndexError::Internal(format!(
                "Refusing to load snapshot into non-empty index '{}' ({} entries)",
                name,
                tree.len()
            )));
        }
        // Keys loaded here were not computed here: what kinds of value an
        // expression index holds is then unknown, and no query probes it.
        if let Some(form) = &entry.form {
            if !entries.is_empty() {
                form.mark_classes_unknown();
            }
        }
        let mut loaded = 0usize;
        let mut max_row_id: Option<u64> = None;
        for (key, row_ids) in entries {
            let mut inserted_for_key = false;
            for &row_id in row_ids {
                max_row_id = Some(max_row_id.map_or(row_id, |m| m.max(row_id)));
                if excluded_row_ids.contains(&row_id) {
                    continue;
                }
                tree.insert(key, row_id)?;
                loaded += 1;
                inserted_for_key = true;
            }
            if inserted_for_key && entry.index_type == ArtIndexType::PrimaryKey {
                if let Some(width) = dense_int_width {
                    if key.len() == width {
                        if let Some(value) = decode_int_key(key, width) {
                            tree.record_dense_int_insert(width, value);
                        }
                    }
                }
            }
        }
        Ok((loaded, max_row_id))
    }

    /// Generate index name for a primary key
    fn pk_index_name(table: &str) -> String {
        format!("{}_pkey", table)
    }

    /// Generate index name for a foreign key
    pub(crate) fn fk_index_name(table: &str, columns: &[String]) -> String {
        format!("{}_{}_fkey", table, columns.join("_"))
    }

    /// Generate index name for a unique constraint
    fn unique_index_name(table: &str, columns: &[String]) -> String {
        format!("{}_{}_key", table, columns.join("_"))
    }

    /// The name [`Self::create_pk_index`] generates — `{table}_pkey`. Public
    /// for the `Catalog::create_table` unwind, which has to find the PK index
    /// it just registered in order to drop it again.
    pub fn generated_pk_index_name(table: &str) -> String {
        Self::pk_index_name(table)
    }

    /// The name the index of a UNIQUE constraint on `columns` gets, if it is free.
    pub(crate) fn generated_unique_index_name(table: &str, columns: &[String]) -> String {
        Self::unique_index_name(table, columns)
    }

    /// W3.4 §3.2: record a newly-registered index in the per-table entry list.
    /// Called at every `indexes` registration choke point AFTER the entry lands
    /// in `indexes`, so the two never disagree. Leaf lock (rules #4/#5): taken
    /// alone, never while holding `indexes` or a tree lock.
    fn table_index_add(&self, table: &str, name: &str) {
        let mut table_indexes = self.table_indexes.write().unwrap_or_else(|e| e.into_inner());
        table_indexes
            .entry(table.to_string())
            .or_insert_with(Vec::new)
            .push(name.to_string());
    }

    /// W3.4 §3.2: drop an index name from the per-table entry list, removing
    /// the table key once its last index is gone (so the map stays byte-for-byte
    /// identical to a full `indexes` filter — the §3.2 consistency invariant).
    fn table_index_remove(&self, table: &str, name: &str) {
        let mut table_indexes = self.table_indexes.write().unwrap_or_else(|e| e.into_inner());
        if let Some(list) = table_indexes.get_mut(table) {
            list.retain(|n| n != name);
            if list.is_empty() {
                table_indexes.remove(table);
            }
        }
    }

    // =========================================================================
    // INDEX CREATION
    // =========================================================================

    /// THE one place an entry is added to the database-global `indexes` map, and
    /// the one place that decides what a name clash means (sprinter 3f8e05a39baf).
    ///
    /// `indexes` is ONE map for the whole database while every name that feeds it
    /// is derived per TABLE (`{table}_pkey`, `{table}_{cols}_key`,
    /// `{table}_{cols}_fkey`) or chosen by a user who has no idea what the engine
    /// derives. A bare `insert` therefore EVICTS whatever held the key, and the
    /// evicted index's side maps (`pk_indexes` / `unique_indexes` / `fk_indexes`
    /// / `table_indexes`) go on naming it — so it is claimed, gone, and its
    /// former owner's rows are silently maintained in, or probed against, the
    /// wrong tree. Every registration goes through here so that cannot happen by
    /// omission at a sixth site.
    ///
    /// Two policies, because the two namespaces mean different things:
    ///
    /// * [`IndexNamePolicy::Refuse`] — the caller NAMED the index
    ///   (`CREATE INDEX ux …`, a named FK constraint). A taken name is the user's
    ///   to resolve and the DDL must say so.
    /// * [`IndexNamePolicy::MintFree`] — the name is DERIVED, so a clash is the
    ///   engine's problem: take the smallest free `{base}_{n}` from `n = 2` and
    ///   name the squatter at WARN. Refusing would turn a name clash into a
    ///   rejected CREATE (or a database that cannot reopen enforcing), whereas a
    ///   suffixed name still INSTALLS the index — which is the point of failing
    ///   closed. The map is finite so the loop terminates; not a tunable.
    ///
    /// The `indexes` write lock covers "pick a free key AND claim it" in one
    /// critical section: testing under a read lock and inserting under a write
    /// lock lets a concurrent DDL claim the key in between. `make` runs while
    /// that lock is held, so it must take no other lock (locking rule #4) —
    /// building an `AdaptiveRadixTree` takes none.
    fn register_index_entry(
        &self,
        base: &str,
        policy: IndexNamePolicy,
        describe: impl FnOnce() -> String,
        make: impl FnOnce(&str) -> IndexEntry,
    ) -> ArtResult<String> {
        let mut indexes = self.indexes.write().unwrap_or_else(|e| e.into_inner());
        if policy == IndexNamePolicy::Refuse {
            if indexes.contains_key(base) {
                return Err(ArtIndexError::IndexAlreadyExists(base.to_string()));
            }
            indexes.insert(base.to_string(), make(base));
            self.bump_registry_epoch();
            return Ok(base.to_string());
        }

        let mut candidate = base.to_string();
        let mut n: u32 = 1;
        while indexes.contains_key(&candidate) {
            n += 1;
            candidate = format!("{}_{}", base, n);
        }
        if n > 1 {
            let squatter = indexes
                .get(base)
                .map(|e| format!("{} on {}({})", e.index_type, e.table, e.columns.join(", ")))
                .unwrap_or_else(|| "an unknown index".to_string());
            tracing::warn!(
                "{} registered as '{}': the derived name '{}' is already taken by {}. \
                 The index IS installed and enforcing, under the suffixed name.",
                describe(),
                candidate,
                base,
                squatter
            );
        }
        let entry = make(&candidate);
        indexes.insert(candidate.clone(), entry);
        self.bump_registry_epoch();
        Ok(candidate)
    }

    /// Create a primary key index (auto-called on CREATE TABLE with PRIMARY KEY)
    ///
    /// sprinter 3f8e05a39baf: the derived name `{table}_pkey` is NOT unique by
    /// construction — `CREATE INDEX t_pkey ON other (x)` is a perfectly legal
    /// statement that claims it before table `t` exists. This used to check only
    /// the per-table `pk_indexes` map and then insert into the database-global
    /// `indexes` map unconditionally, evicting the other table's entry while
    /// `table_indexes["other"]` went on listing the name — after which every
    /// INSERT into `other` was maintained in THIS table's PK tree (`on_insert`
    /// resolves names from `table_indexes` and does not re-check the owner), so
    /// `other`'s keys raised duplicate-key errors on this table's PRIMARY KEY.
    /// The PK now mints a free key exactly as the constraint path does: a name
    /// clash costs a suffix, never an evicted index and never an unenforced
    /// PRIMARY KEY.
    pub fn create_pk_index(&self, table: &str, columns: &[String]) -> ArtResult<String> {
        self.note_mutation();
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();

        // Check if PK already exists for this table. Unchanged and still FIRST:
        // it is what makes a second registration for the same table idempotent
        // (`Catalog::rebuild_all_indexes` re-calls this after `create_table` ran
        // in the same process and relies on the `IndexAlreadyExists`), and
        // minting instead would install a duplicate `{table}_pkey_2` tree.
        {
            let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
            if pk_indexes.contains_key(table) {
                return Err(ArtIndexError::IndexAlreadyExists(format!(
                    "Primary key already exists for table '{}'",
                    table
                )));
            }
        }

        let columns_owned = columns.to_vec();
        let index_name = self.register_index_entry(
            &Self::pk_index_name(table),
            IndexNamePolicy::MintFree,
            || format!("PRIMARY KEY index for {}({})", table, columns.join(", ")),
            |name| {
                IndexEntry::new(AdaptiveRadixTree::new(
                    name,
                    table,
                    columns_owned,
                    ArtIndexType::PrimaryKey,
                ))
            },
        )?;

        {
            let mut pk_indexes = self.pk_indexes.write().unwrap_or_else(|e| e.into_inner());
            pk_indexes.insert(table.to_string(), index_name.clone());
        }

        self.table_index_add(table, &index_name);
        self.stats.add_index(ArtIndexType::PrimaryKey);

        Ok(index_name)
    }

    /// Create a foreign key index (auto-called on ALTER TABLE ADD FOREIGN KEY)
    pub fn create_fk_index(
        &self,
        table: &str,
        columns: &[String],
        ref_table: &str,
        ref_columns: &[String],
        constraint_name: Option<&str>,
    ) -> ArtResult<String> {
        self.create_fk_index_inner(table, columns, ref_table, ref_columns, constraint_name, false)
    }

    /// [`Self::create_fk_index`], registered HIDDEN in the same critical section
    /// that mints its name, so no reader takes it before backfill and commit.
    pub(crate) fn create_fk_index_hidden(
        &self,
        table: &str,
        columns: &[String],
        ref_table: &str,
        ref_columns: &[String],
        constraint_name: Option<&str>,
    ) -> ArtResult<String> {
        self.create_fk_index_inner(table, columns, ref_table, ref_columns, constraint_name, true)
    }

    fn create_fk_index_inner(
        &self,
        table: &str,
        columns: &[String],
        ref_table: &str,
        ref_columns: &[String],
        constraint_name: Option<&str>,
        hidden: bool,
    ) -> ArtResult<String> {
        self.note_mutation();
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let base_name = constraint_name
            .map(|n| n.to_string())
            .unwrap_or_else(|| Self::fk_index_name(table, columns));

        let columns_owned = columns.to_vec();
        let index_name = self.register_index_entry(
            &base_name,
            IndexNamePolicy::MintFree,
            || format!("FOREIGN KEY index for {}({})", table, columns.join(", ")),
            |name| {
                if hidden {
                    self.hide_index(name);
                }
                let tree = AdaptiveRadixTree::new(name, table, columns_owned, ArtIndexType::ForeignKey);
                let label = constraint_name.filter(|l| *l != name).map(str::to_string);
                IndexEntry::with_label(tree, label)
            },
        )?;

        // Create FK info (keep `name` as the constraint name, distinct from `index_name`).
        let fk_info = ForeignKeyInfo {
            name: constraint_name.unwrap_or(&index_name).to_string(),
            table: table.to_string(),
            columns: columns.to_vec(),
            ref_table: ref_table.to_string(),
            ref_columns: ref_columns.to_vec(),
            index_name: index_name.clone(),
        };

        {
            let mut fk_indexes = self.fk_indexes.write().unwrap_or_else(|e| e.into_inner());
            fk_indexes
                .entry(table.to_string())
                .or_insert_with(Vec::new)
                .push(index_name.clone());
        }

        {
            let uid = self.next_fk_uid.fetch_add(1, Ordering::AcqRel) + 1;
            let mut fk_info_map = self.fk_info.write().unwrap_or_else(|e| e.into_inner());
            fk_info_map.insert(index_name.clone(), FkInfoRecord { info: fk_info, uid });
        }

        self.table_index_add(table, &index_name);
        self.stats.add_index(ArtIndexType::ForeignKey);

        Ok(index_name)
    }

    /// Whether `table` already owns a live (non-retired) FK ART index matching
    /// `(constraint_name, columns, ref_table, ref_columns)`.
    pub fn has_fk_index(
        &self,
        table: &str,
        constraint_name: &str,
        columns: &[String],
        ref_table: &str,
        ref_columns: &[String],
    ) -> bool {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let names: Vec<String> = {
            let fk_indexes = self.fk_indexes.read().unwrap_or_else(|e| e.into_inner());
            fk_indexes.get(table).cloned().unwrap_or_default()
        };
        if names.is_empty() {
            return false;
        }
        let infos = self.fk_info.read().unwrap_or_else(|e| e.into_inner());
        names.into_iter().any(|name| {
            !Self::is_retired_for_caller(&name)
                && infos.get(&name).is_some_and(|rec| {
                    let info = &rec.info;
                    info.table == table
                        && info.name.eq_ignore_ascii_case(constraint_name)
                        && info.columns == columns
                        && info.ref_table == ref_table
                        && info.ref_columns == ref_columns
                })
        })
    }

    /// Registry keys of live (non-retired) FK ART indexes on `table` belonging
    /// to `constraint_name` (case-insensitive).
    pub fn fk_indexes_for_constraint(&self, table: &str, constraint_name: &str) -> Vec<String> {
        let resolved = super::ddl_journal::resolve_unique_art_table(table);
        let table = resolved.as_ref();
        let names: Vec<String> = {
            let fk_indexes = self.fk_indexes.read().unwrap_or_else(|e| e.into_inner());
            fk_indexes.get(table).cloned().unwrap_or_default()
        };
        if names.is_empty() {
            return Vec::new();
        }
        let infos = self.fk_info.read().unwrap_or_else(|e| e.into_inner());
        names
            .into_iter()
            .filter(|name| {
                !Self::is_retired_for_caller(name)
                    && infos.get(name).is_some_and(|rec| {
                        rec.info.table == table && rec.info.name.eq_ignore_ascii_case(constraint_name)
                    })
            })
            .collect()
    }

    /// Register a UNIQUE index under the caller's OWN name — the RELATION
    /// namespace: `CREATE UNIQUE INDEX`, and its re-registration at open from
    /// the `meta:index:` record. Fails with `IndexAlreadyExists` on a taken
    /// name, which is right for a name the user chose. Every CONSTRAINT path
    /// (column-flag `UNIQUE`, table-level `UNIQUE (…)`, `ADD CONSTRAINT`)
    /// goes through [`Self::create_constraint_unique_index`] instead, which
    /// mints a free key; `None` here still derives `{table}_{cols}_key` but no
    /// production caller passes it.
    pub fn create_unique_index(
        &self,
        table: &str,
        columns: &[String],
        constraint_name: Option<&str>,
    ) -> ArtResult<String> {
        self.note_mutation();
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let index_name = constraint_name
            .map(|n| n.to_string())
            .unwrap_or_else(|| Self::unique_index_name(table, columns));

        // sprinter 3f8e05a39baf: check-and-claim in ONE `indexes` critical
        // section. RELATION namespace — a taken name is still refused, exactly
        // as before.
        let columns_owned = columns.to_vec();
        let index_name = self.register_index_entry(
            &index_name,
            IndexNamePolicy::Refuse,
            || format!("UNIQUE index for {}({})", table, columns.join(", ")),
            |name| IndexEntry::new(AdaptiveRadixTree::new(name, table, columns_owned, ArtIndexType::Unique)),
        )?;

        {
            let mut unique_indexes = self.unique_indexes.write().unwrap_or_else(|e| e.into_inner());
            unique_indexes
                .entry(table.to_string())
                .or_insert_with(Vec::new)
                .push(index_name.clone());
        }

        self.table_index_add(table, &index_name);
        self.stats.add_index(ArtIndexType::Unique);

        Ok(index_name)
    }

    /// Register the index that ENFORCES a uniqueness CONSTRAINT.
    ///
    /// There are TWO namespaces and this is the constraint one. The registry
    /// key is MINTED from `(table, columns)` — PostgreSQL's own
    /// `{table}_{cols}_key` — and `constraint_label` (the user's
    /// `CONSTRAINT ux` name) is carried as a LABEL for messages only.
    /// [`Self::create_unique_index`] is the RELATION namespace, where the
    /// caller really is naming an index (`CREATE UNIQUE INDEX`); it is
    /// deliberately left alone. ADD, never repurpose: a parameter that silently
    /// means the opposite of what it says is a future fail-open.
    ///
    /// Why a user constraint name must never be a registry key: `indexes` is
    /// ONE database-global map, while a constraint name is per-TABLE in both
    /// PostgreSQL and MySQL. `CONSTRAINT ux` on a second table therefore
    /// collided with the first table's entry, and the caller swallowed the
    /// collision — so the DDL SUCCEEDED with the constraint enforced by
    /// NOTHING (GH#21 / tests/gh_issue_24.rs:776). Two unnamed table-level
    /// constraints on one table hit the same wall through another door, both
    /// minting the record name `{table}_unique` (tests/gh_issue_24.rs:731).
    ///
    /// # It never fails for a NAME reason
    ///
    /// If the minted key is already taken — a user index squatting it, or the
    /// degenerate `UNIQUE (a_b)` + `UNIQUE (a, b)` pair, which mint the same
    /// string — the smallest free `{key}_{n}` from `n = 2` is taken and the
    /// squatter is named at WARN. Refusing would turn a name clash into a
    /// rejected CREATE (or, on the reopen path, a database that cannot come
    /// back enforcing), whereas a suffixed name still INSTALLS the enforcement
    /// — which is the entire point of failing closed. No bound constant is
    /// needed: the map is finite, so the loop terminates; this is deliberately
    /// not a tunable.
    ///
    /// The `ArtResult` is kept for a non-name failure (a poisoned tree, a
    /// future validation); callers must still treat `Err` as fatal on a DDL
    /// path.
    pub fn create_constraint_unique_index(
        &self,
        table: &str,
        columns: &[String],
        constraint_label: Option<&str>,
    ) -> ArtResult<String> {
        self.create_constraint_unique_index_inner(table, columns, constraint_label, false)
    }

    /// Spec R5.3: [`Self::create_constraint_unique_index`], registered HIDDEN
    /// ([`Self::hide_index`]) in the same critical section that mints its name, so no
    /// reader takes it before its backfill and its statement's durable group. The
    /// caller reveals it ([`Self::reveal_index`]) once.
    pub(crate) fn create_constraint_unique_index_hidden(
        &self,
        table: &str,
        columns: &[String],
        constraint_label: Option<&str>,
    ) -> ArtResult<String> {
        self.create_constraint_unique_index_inner(table, columns, constraint_label, true)
    }

    fn create_constraint_unique_index_inner(
        &self,
        table: &str,
        columns: &[String],
        constraint_label: Option<&str>,
        hidden: bool,
    ) -> ArtResult<String> {
        self.note_mutation();
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let base = Self::unique_index_name(table, columns);

        // sprinter 3f8e05a39baf: the free-key mint now lives in
        // `register_index_entry`, THE single `indexes` registration choke point,
        // so the PRIMARY KEY path gets the identical treatment from the identical
        // code. Same one-critical-section "pick a free key AND claim it", same
        // WARN naming the squatter; only the message's leading clause moved into
        // `describe`.
        let columns_owned = columns.to_vec();
        let index_name = self.register_index_entry(
            &base,
            IndexNamePolicy::MintFree,
            || format!("Constraint index for {}({})", table, columns.join(", ")),
            |name| {
                // Inside the registration's critical section (lock order: `indexes`,
                // then `hidden`, as the read path takes them).
                if hidden {
                    self.hide_index(name);
                }
                let tree = AdaptiveRadixTree::new(name, table, columns_owned, ArtIndexType::Unique);
                // A label identical to the key carries no information; keeping it
                // `None` there means the violation text is byte-for-byte what it
                // was before this change.
                let label = constraint_label.filter(|l| *l != name).map(|l| l.to_string());
                IndexEntry::with_label(tree, label)
            },
        )?;

        {
            let mut unique_indexes = self.unique_indexes.write().unwrap_or_else(|e| e.into_inner());
            unique_indexes
                .entry(table.to_string())
                .or_insert_with(Vec::new)
                .push(index_name.clone());
        }

        self.table_index_add(table, &index_name);
        self.stats.add_index(ArtIndexType::Unique);

        Ok(index_name)
    }

    /// The names of the live UNIQUE ART indexes of `table` whose column set is
    /// `columns` (case-insensitive and ORDER-INDEPENDENT — a unique constraint
    /// is a SET of columns).
    ///
    /// `DROP CONSTRAINT` resolves the index to retire through this, never by
    /// guessing at a name. Once a key can be minted with a `_2` suffix, name
    /// guessing cannot be complete; worse, a guess list headed by the user's
    /// constraint name would drop a user's `CREATE UNIQUE INDEX ux ON t (w)`
    /// because some constraint on entirely different columns happened to be
    /// called `ux`. PRIMARY KEY indexes are excluded BY KIND, so a retirement
    /// can never take the PK index with it.
    pub fn unique_indexes_on_columns(&self, table: &str, columns: &[String]) -> Vec<String> {
        let resolved = super::ddl_journal::resolve_unique_art_table(table);
        let table = resolved.as_ref();
        // Leaf lock first and released (rule #4), so `indexes` is never taken
        // while `unique_indexes` is held.
        let names: Vec<String> = {
            let unique_indexes = self.unique_indexes.read().unwrap_or_else(|e| e.into_inner());
            unique_indexes.get(table).cloned().unwrap_or_default()
        };
        if names.is_empty() {
            return Vec::new();
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        names
            .into_iter()
            .filter(|name| {
                !Self::is_retired_for_caller(name)
                    && indexes.get(name).is_some_and(|entry| {
                        entry.table == table
                            && entry.index_type == ArtIndexType::Unique
                            && entry.form.is_none()
                            && Self::column_sets_match(&entry.columns, columns)
                    })
            })
            .collect()
    }

    /// The name a PK/UNIQUE violation must PRINT for `entry`.
    ///
    /// The registry key is an implementation detail once constraint indexes are
    /// minted ([`Self::create_constraint_unique_index`]); the user wrote
    /// `CONSTRAINT ux`, and Prisma parses `ux` out of the 23505 into `P2002`.
    /// Falls back to the key, which is the right answer for a
    /// `CREATE UNIQUE INDEX` (whose key IS its user-facing name) and for a
    /// column-flag UNIQUE (which has no user-written name at all).
    fn violation_name<'a>(entry: &'a IndexEntry, index_name: &'a str) -> &'a str {
        entry.constraint_label.as_deref().unwrap_or(index_name)
    }

    /// Register a partial or expression index (`CREATE [UNIQUE] INDEX … WHERE
    /// predicate`, `CREATE [UNIQUE] INDEX … (expression)`) under the name the
    /// user gave it. The tree is empty; the caller backfills it. The registry
    /// lists the form's key parts as the index's columns.
    pub fn create_form_index(&self, name: &str, table: &str, unique: bool, form: Arc<IndexForm>) -> ArtResult<String> {
        self.note_mutation();
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let index_type = if unique {
            ArtIndexType::Unique
        } else {
            ArtIndexType::Manual
        };
        self.any_form.store(true, Ordering::Relaxed);
        let columns = form.part_names().to_vec();
        let described = columns.join(", ");
        self.register_index_entry(
            name,
            IndexNamePolicy::Refuse,
            || format!("Index '{}' for {}({})", name, table, described),
            |index_name| IndexEntry::with_form(AdaptiveRadixTree::new(index_name, table, columns, index_type), form),
        )?;
        if unique {
            let mut unique_indexes = self.unique_indexes.write().unwrap_or_else(|e| e.into_inner());
            unique_indexes
                .entry(table.to_string())
                .or_insert_with(Vec::new)
                .push(name.to_string());
        }
        self.table_index_add(table, name);
        self.stats.add_index(index_type);
        Ok(name.to_string())
    }

    /// Every index of `table` a reader may take, with what it holds: its name,
    /// kind, key parts and form. Never one a `CREATE INDEX` is still building.
    /// In name order, so a choice among them is the same on every call.
    pub fn table_index_shapes(&self, table: &str) -> Vec<IndexShapeView> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let mut names = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            table_indexes.get(table).cloned().unwrap_or_default()
        };
        names.sort();
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        names
            .iter()
            .filter(|name| !self.is_index_hidden(name))
            .filter_map(|name| {
                indexes.get(name).map(|entry| IndexShapeView {
                    name: name.clone(),
                    index_type: entry.index_type,
                    columns: entry.columns.clone(),
                    form: entry.form.clone(),
                })
            })
            .collect()
    }

    /// The forms of every partial and expression index of `table`, including
    /// one a `CREATE INDEX` is still building (writers maintain it).
    pub fn table_forms(&self, table: &str) -> Vec<Arc<IndexForm>> {
        if !self.any_form.load(Ordering::Relaxed) {
            return Vec::new();
        }
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let names = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            match table_indexes.get(table) {
                Some(names) => names.clone(),
                None => return Vec::new(),
            }
        };
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        names
            .iter()
            .filter_map(|name| indexes.get(name).and_then(|entry| entry.form.clone()))
            .collect()
    }

    /// The form of a partial or expression index; `None` for any other index.
    pub fn index_form(&self, name: &str) -> Option<Arc<IndexForm>> {
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        indexes.get(name).and_then(|entry| entry.form.clone())
    }

    /// Does `table` have a partial or expression UNIQUE index?
    pub fn has_form_unique_index(&self, table: &str) -> bool {
        let names = self.unique_index_names(table);
        if names.is_empty() {
            return false;
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        names
            .iter()
            .filter_map(|name| indexes.get(name))
            .any(|entry| entry.form.is_some())
    }

    /// An UPDATE's check against the partial and expression UNIQUE indexes of
    /// `table`, for a row whose image goes from `old_tuple` to `new_tuple`.
    ///
    /// `seen` is the statement's record of the keys rows updated earlier moved
    /// onto (an index is named there by a one-element column list that no column
    /// set can equal, its key as bytes) and takes this row's. A key another open
    /// transaction (not `own`) took out of the index is reported as held: the
    /// caller waits for that transaction and asks again.
    ///
    /// A row whose key does not change (or that has none: the predicate is not
    /// true for it, or a key part is NULL) conflicts with nothing.
    #[allow(clippy::too_many_arguments)]
    pub fn form_unique_check_for_update(
        &self,
        table: &str,
        schema: &Schema,
        old_tuple: &Tuple,
        new_tuple: &Tuple,
        row_id: Option<RowId>,
        own: u64,
        seen: &mut Vec<(Vec<String>, Vec<Value>, Option<RowId>)>,
    ) -> FormUniqueCheck {
        let names = self.unique_index_names(table);
        if names.is_empty() {
            return FormUniqueCheck::Free;
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        for name in &names {
            if Self::is_retired_for_caller(name) {
                continue;
            }
            let Some(entry) = indexes.get(name) else {
                continue;
            };
            if entry.form.is_none() {
                continue;
            }
            let Some(new_key) = Self::entry_row_key(entry, schema, new_tuple) else {
                continue;
            };
            if Self::entry_row_key(entry, schema, old_tuple).as_ref() == Some(&new_key) {
                continue;
            }
            let label = Self::violation_name(entry, name).to_string();
            let marker = vec![format!("\u{1}index:{name}")];
            let key_value = vec![Value::Bytes(new_key.clone())];
            let already = seen
                .iter()
                .find(|(columns, values, _)| columns == &marker && values == &key_value)
                .map(|(_, _, row)| *row);
            match already {
                // This row's own entry, from an earlier look at it.
                Some(row) if row.is_some() && row == row_id => continue,
                Some(_) => return FormUniqueCheck::Taken(label),
                None => {}
            }
            {
                let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
                if entry.hold_count.load(Ordering::Acquire) != 0 {
                    if let Some(&(owner, held_row)) = entry.holds.lock().get(&new_key) {
                        if owner != own {
                            return FormUniqueCheck::Held(KeyHold {
                                index: name.clone(),
                                key: new_key,
                                owner,
                                row_id: held_row,
                            });
                        }
                    }
                }
                let taken = match row_id {
                    Some(this) => tree.get_all(&new_key).into_iter().any(|holder| holder != this),
                    None => tree.contains(&new_key),
                };
                if taken {
                    return FormUniqueCheck::Taken(label);
                }
            }
            seen.push((marker, key_value, row_id));
        }
        FormUniqueCheck::Free
    }

    /// Encode the leading `values` of a key of `total_parts` parts, as the full
    /// key's encoding begins: a single-part key is the value's own encoding, a
    /// multi-part key escapes each value and joins them with the separator (no
    /// separator after the last one given).
    pub fn encode_key_prefix(values: &[Value], total_parts: usize) -> Vec<u8> {
        if total_parts <= 1 {
            return Self::encode_key_from_values(values.iter().take(1));
        }
        let mut key = Vec::new();
        for (i, value) in values.iter().enumerate() {
            if i > 0 {
                key.push(0);
            }
            Self::encode_value_into(&mut key, value, true);
        }
        key
    }

    /// Create a manual index (via CREATE INDEX ... USING ART)
    pub fn create_manual_index(&self, name: &str, table: &str, columns: &[String]) -> ArtResult<String> {
        self.note_mutation();
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        // sprinter 3f8e05a39baf: check-and-claim in ONE `indexes` critical
        // section. RELATION namespace — the user named this index, so a taken
        // name is refused, exactly as before.
        let columns_owned = columns.to_vec();
        self.register_index_entry(
            name,
            IndexNamePolicy::Refuse,
            || format!("Index '{}' for {}({})", name, table, columns.join(", ")),
            |index_name| {
                IndexEntry::new(AdaptiveRadixTree::new(
                    index_name,
                    table,
                    columns_owned,
                    ArtIndexType::Manual,
                ))
            },
        )?;

        self.table_index_add(table, name);
        self.stats.add_index(ArtIndexType::Manual);

        Ok(name.to_string())
    }

    /// Populate an existing manual index from already-materialized table rows.
    ///
    /// This is intentionally scoped to one named manual index. Calling the normal
    /// table insert maintenance path would also touch PK/UNIQUE indexes and hit
    /// duplicates for rows that were already present before CREATE INDEX.
    pub fn backfill_manual_index(&self, name: &str, schema: &Schema, tuples: &[Tuple]) -> ArtResult<usize> {
        self.note_mutation();
        // Global READ is enough: the registry is not changed, only one tree.
        let entry = {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            indexes
                .get(name)
                .cloned()
                .ok_or_else(|| ArtIndexError::IndexNotFound(name.to_string()))?
        };
        if entry.index_type != ArtIndexType::Manual {
            return Err(ArtIndexError::Internal(format!(
                "Index '{}' is not a manual secondary index",
                name
            )));
        }

        let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
        let mut inserted = 0usize;
        for tuple in tuples {
            let Some(row_id) = tuple.row_id else {
                return Err(ArtIndexError::Internal(format!(
                    "Cannot backfill index '{}' from tuple without row_id",
                    name
                )));
            };
            if let Some(values) = Self::entry_values(&entry, schema, tuple) {
                let key = Self::encode_key_from_values(values.iter().map(AsRef::as_ref));
                index.insert(&key, row_id)?;
                inserted += 1;
            }
        }

        Ok(inserted)
    }

    /// Spec R5.2: bring one manual or UNIQUE index, just built from the committed
    /// rows, up to what a transaction has staged: every committed key a staged
    /// change replaces comes out first, then every staged key goes in, as if the
    /// index had existed when the transaction wrote them. A duplicate is an error,
    /// and the caller drops the index. Returns each row's keys for
    /// [`Self::restore_committed_rows_in_index`].
    pub(crate) fn apply_staged_rows_to_index(
        &self,
        name: &str,
        schema: &Schema,
        rows: &[StagedIndexRow],
    ) -> ArtResult<Vec<StagedIndexKeys>> {
        self.note_mutation();
        let entry = {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            indexes
                .get(name)
                .cloned()
                .ok_or_else(|| ArtIndexError::IndexNotFound(name.to_string()))?
        };
        let key_of = |tuple: &Tuple| -> Option<Vec<u8>> {
            let values = Self::entry_values(&entry, schema, tuple)?;
            if Self::key_is_null_distinct(entry.index_type, values.iter().map(AsRef::as_ref)) {
                return None;
            }
            Some(Self::encode_key_from_values(values.iter().map(AsRef::as_ref)))
        };
        let keys: Vec<StagedIndexKeys> = rows
            .iter()
            .map(|row| StagedIndexKeys {
                row_id: row.row_id,
                committed: row.committed.as_ref().and_then(&key_of),
                staged: row.staged.as_ref().and_then(&key_of),
            })
            .collect();
        let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
        for row in &keys {
            if row.committed != row.staged {
                if let Some(key) = &row.committed {
                    Self::remove_row_key(&mut index, entry.index_type, key, row.row_id)?;
                }
            }
        }
        for row in &keys {
            if row.committed != row.staged {
                if let Some(key) = &row.staged {
                    index.insert(key, row.row_id).map_err(|error| match error {
                        ArtIndexError::DuplicateKey(_) => ArtIndexError::DuplicateKey(format!(
                            "Duplicate key value violates UNIQUE constraint \"{}\"",
                            Self::violation_name(&entry, name)
                        )),
                        other => other,
                    })?;
                }
            }
        }
        Ok(keys)
    }

    /// The ROLLBACK of [`Self::apply_staged_rows_to_index`]: these rows' entries
    /// in the index are their committed keys again. Safe after the transaction's
    /// other undo entries have run over the same index, whichever of them could
    /// see its columns: a key already gone stays gone, one already back is not
    /// added twice. An index dropped since has nothing to restore.
    pub(crate) fn restore_committed_rows_in_index(&self, name: &str, rows: &[StagedIndexKeys]) -> ArtResult<()> {
        self.note_mutation();
        let entry = {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            match indexes.get(name) {
                Some(entry) => entry.clone(),
                None => return Ok(()),
            }
        };
        let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
        for row in rows {
            if row.committed != row.staged {
                if let Some(key) = &row.staged {
                    if index.get_all(key).contains(&row.row_id) {
                        Self::remove_row_key(&mut index, entry.index_type, key, row.row_id)?;
                    }
                }
            }
        }
        for row in rows {
            if let Some(key) = &row.committed {
                if !index.get_all(key).contains(&row.row_id) {
                    index.insert(key, row.row_id)?;
                }
            }
        }
        Ok(())
    }

    /// Take `row_id`'s entry for `key` out of one tree.
    fn remove_row_key(
        index: &mut AdaptiveRadixTree,
        index_type: ArtIndexType,
        key: &[u8],
        row_id: RowId,
    ) -> ArtResult<()> {
        match index_type {
            ArtIndexType::PrimaryKey | ArtIndexType::Unique => {
                index.remove(key)?;
            }
            ArtIndexType::ForeignKey | ArtIndexType::Manual => {
                index.remove_value(key, row_id)?;
            }
        }
        Ok(())
    }

    /// Backfill a foreign-key index from existing rows. Mirrors
    /// `backfill_manual_index` but for `ForeignKey` indexes. Needed when a
    /// foreign key is added to a table that already holds data: `create_fk_index`
    /// registers an empty tree, and the planner may answer `WHERE fk_col = …`
    /// (and FK-column joins) from it — so without this backfill the pre-existing
    /// rows are invisible and such lookups silently return zero matches.
    pub fn backfill_fk_index(&self, name: &str, schema: &Schema, tuples: &[Tuple]) -> ArtResult<usize> {
        self.note_mutation();
        let entry = {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            indexes
                .get(name)
                .cloned()
                .ok_or_else(|| ArtIndexError::IndexNotFound(name.to_string()))?
        };
        if entry.index_type != ArtIndexType::ForeignKey {
            return Err(ArtIndexError::Internal(format!(
                "Index '{}' is not a foreign-key index",
                name
            )));
        }

        let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
        let mut inserted = 0usize;
        for tuple in tuples {
            let Some(row_id) = tuple.row_id else {
                return Err(ArtIndexError::Internal(format!(
                    "Cannot backfill index '{}' from tuple without row_id",
                    name
                )));
            };
            if let Some(values) = Self::entry_values(&entry, schema, tuple) {
                let key = Self::encode_key_from_values(values.iter().map(AsRef::as_ref));
                index.insert(&key, row_id)?;
                inserted += 1;
            }
        }

        Ok(inserted)
    }

    // =========================================================================
    // INDEX REMOVAL
    // =========================================================================

    /// Drop an index by name
    pub fn drop_index(&self, name: &str) -> ArtResult<()> {
        self.note_mutation();
        let index_type;
        let table;

        // Remove from main index map
        {
            let mut indexes = self.indexes.write().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = indexes.remove(name) {
                index_type = entry.index_type;
                table = entry.table;
                self.bump_registry_epoch();
            } else {
                return Err(ArtIndexError::IndexNotFound(name.to_string()));
            }
        }

        // W3.4 §3.2: drop the name from the per-table entry list (leaf lock,
        // taken alone — never while `indexes` is held).
        self.table_index_remove(&table, name);

        // Remove from type-specific maps
        match index_type {
            ArtIndexType::PrimaryKey => {
                let mut pk_indexes = self.pk_indexes.write().unwrap_or_else(|e| e.into_inner());
                pk_indexes.retain(|_, v| v != name);
            }
            ArtIndexType::ForeignKey => {
                let mut fk_indexes = self.fk_indexes.write().unwrap_or_else(|e| e.into_inner());
                for fks in fk_indexes.values_mut() {
                    fks.retain(|n| n != name);
                }
                let mut fk_info = self.fk_info.write().unwrap_or_else(|e| e.into_inner());
                fk_info.remove(name);
            }
            ArtIndexType::Unique => {
                let mut unique_indexes = self.unique_indexes.write().unwrap_or_else(|e| e.into_inner());
                for uqs in unique_indexes.values_mut() {
                    uqs.retain(|n| n != name);
                }
            }
            ArtIndexType::Manual => {
                // No additional cleanup needed
            }
        }

        self.stats.remove_index(index_type);

        Ok(())
    }

    /// Retire one owned FK after its metadata and snapshot-marker changes
    /// already committed. No invalidation hook or global snapshot-clean flip:
    /// the owner batch deleted this table's marker, while another table's
    /// next mutation must still invalidate its own previously clean dump.
    pub(crate) fn retire_fk_index_ram_only(&self, fk: &crate::sql::ForeignKeyConstraint) -> bool {
        let resolved = super::ddl_journal::resolve_private_art_table(&fk.table_name);
        let table = resolved.as_ref();
        let candidate_names: Vec<String> = {
            let fk_indexes = self.fk_indexes.read().unwrap_or_else(|e| e.into_inner());
            fk_indexes.get(table).cloned().unwrap_or_default()
        };
        let matched: Vec<String> = {
            let infos = self.fk_info.read().unwrap_or_else(|e| e.into_inner());
            candidate_names
                .into_iter()
                .filter(|name| {
                    infos.get(name).is_some_and(|rec| {
                        let info = &rec.info;
                        let ref_matches =
                            (&info.ref_table, &info.ref_columns) == (&fk.references_table, &fk.references_columns);
                        info.table == table
                            && info.name.eq_ignore_ascii_case(&fk.name)
                            && info.columns == fk.columns
                            && ref_matches
                    })
                })
                .collect()
        };
        if matched.is_empty() {
            return self.retire_owned_index_ram_only(&fk.name, table, Some(fk));
        }
        let mut any = false;
        for name in matched {
            any |= self.retire_owned_index_ram_only(&name, table, Some(fk));
        }
        any
    }

    pub(crate) fn fk_index_uids_for_constraint(&self, table: &str, fk: &crate::sql::ForeignKeyConstraint) -> Vec<u64> {
        let art_table = super::ddl_journal::registered_art_table(table);
        let ref_targets = super::ddl_journal::fk_ref_targets(&fk.references_table);
        let candidate_names: Vec<String> = {
            let fk_indexes = self.fk_indexes.read().unwrap_or_else(|e| e.into_inner());
            fk_indexes.get(&art_table).cloned().unwrap_or_default()
        };
        if candidate_names.is_empty() {
            return Vec::new();
        }
        let infos = self.fk_info.read().unwrap_or_else(|e| e.into_inner());
        candidate_names
            .into_iter()
            .filter_map(|name| {
                if Self::is_retired_for_caller(&name) {
                    return None;
                }
                infos.get(&name).and_then(|rec| {
                    let info = &rec.info;
                    let ref_matches = ref_targets.iter().any(|(ref_tbl, min_uid, max_uid)| {
                        info.ref_table == *ref_tbl && rec.uid >= *min_uid && rec.uid <= *max_uid
                    }) && info.ref_columns == fk.references_columns;
                    (info.table == art_table
                        && info.name.eq_ignore_ascii_case(&fk.name)
                        && info.columns == fk.columns
                        && ref_matches)
                        .then_some(rec.uid)
                })
            })
            .collect()
    }

    pub(crate) fn retire_fk_index_by_uid(&self, uid: u64) -> bool {
        let found = {
            let infos = self.fk_info.read().unwrap_or_else(|e| e.into_inner());
            infos
                .iter()
                .find(|(_, rec)| rec.uid == uid)
                .map(|(name, rec)| (name.clone(), rec.info.table.clone()))
        };
        let Some((index_name, table)) = found else {
            return false;
        };
        self.retire_owned_index_ram_only(&index_name, &table, None)
    }

    /// A fenced table's RAM indexes are unusable. The caller publishes its
    /// layout/gate/data fences first; retirement must not perform a durable
    /// compensating marker write after an uncertain native outcome.
    pub(crate) fn retire_table_indexes_ram_only(&self, table: &str) {
        let names: Vec<String> = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|error| error.into_inner());
            table_indexes.get(table).cloned().unwrap_or_default()
        };
        for name in names {
            self.retire_owned_index_ram_only(&name, table, None);
        }
    }

    fn retire_owned_index_ram_only(
        &self,
        name: &str,
        table: &str,
        fk: Option<&crate::sql::ForeignKeyConstraint>,
    ) -> bool {
        let removed = {
            let mut indexes = self.indexes.write().unwrap_or_else(|error| error.into_inner());
            let Some(entry) = indexes.get(name) else { return false };
            if entry.table != table {
                return false;
            }
            if let Some(fk) = fk {
                if entry.index_type != ArtIndexType::ForeignKey || entry.columns != fk.columns {
                    return false;
                }
                let infos = self.fk_info.read().unwrap_or_else(|error| error.into_inner());
                if !infos.get(name).is_some_and(|rec| {
                    let info = &rec.info;
                    info.table == table
                        && info.columns == fk.columns
                        && info.ref_table == fk.references_table
                        && info.ref_columns == fk.references_columns
                }) {
                    return false;
                }
            }
            let out = indexes.remove(name);
            if out.is_some() {
                self.bump_registry_epoch();
            }
            out
        };
        let Some(entry) = removed else { return false };
        self.table_index_remove(table, name);
        // Remove only the old TABLE's leaf entry. A different table may have
        // reclaimed the global name after the atomic registry removal.
        match entry.index_type {
            ArtIndexType::PrimaryKey => {
                let mut indexes = self.pk_indexes.write().unwrap_or_else(|error| error.into_inner());
                if indexes.get(table).is_some_and(|current| current == name) {
                    indexes.remove(table);
                }
            }
            ArtIndexType::ForeignKey => {
                let mut indexes = self.fk_indexes.write().unwrap_or_else(|error| error.into_inner());
                if let Some(names) = indexes.get_mut(table) {
                    names.retain(|current| current != name);
                }
                drop(indexes);
                let mut infos = self.fk_info.write().unwrap_or_else(|error| error.into_inner());
                if infos
                    .get(name)
                    .is_some_and(|rec| rec.info.table == table && rec.info.columns == entry.columns)
                {
                    infos.remove(name);
                }
            }
            ArtIndexType::Unique => {
                let mut indexes = self.unique_indexes.write().unwrap_or_else(|error| error.into_inner());
                if let Some(names) = indexes.get_mut(table) {
                    names.retain(|current| current != name);
                }
            }
            ArtIndexType::Manual => {}
        }
        self.stats.remove_index(entry.index_type);
        true
    }

    /// Drop all indexes for a table (called on DROP TABLE).
    pub fn drop_table_indexes(&self, table: &str) -> ArtResult<()> {
        let to_drop: Vec<String> = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            table_indexes.get(table).cloned().unwrap_or_default()
        };

        // Drop each index (ignore already-gone names from concurrent cleanup)
        for name in to_drop {
            match self.drop_index(&name) {
                Ok(()) | Err(ArtIndexError::IndexNotFound(_)) => {}
                Err(e) => return Err(e),
            }
        }

        Ok(())
    }

    /// Rename all indexes for a table (called on RENAME TABLE).
    ///
    /// `preserve` names the indexes whose NAME must survive the rename
    /// untouched — the ones that have a durable `meta:index:<name>` definition
    /// record (every `CREATE INDEX` / `CREATE UNIQUE INDEX`). Their entry still
    /// follows the table (`entry.table` and the tree's owning table are
    /// rewritten), only the registry KEY stays put. This is also what
    /// PostgreSQL does: `ALTER TABLE … RENAME TO` does not rename indexes.
    ///
    /// Why it is a parameter rather than a rule inferred here: the manager has
    /// no storage handle, so only [`Catalog::rename_table`] can tell which
    /// names are backed by a record — and it is the same place that rewrites
    /// those records' `table_name`, so the two halves cannot drift.
    ///
    /// Renaming a recorded index WOULD desync it from its record: `DROP INDEX
    /// "Account_email_key"` after `ALTER TABLE "Account" RENAME TO "Account2"`
    /// would find no live index under that name, delete the record, and leave
    /// the renamed entry enforcing forever — an index nobody can name or drop.
    /// The guard used to be `index_type != Manual`, which is not the same
    /// question: `CREATE UNIQUE INDEX` registers as `Unique` and DOES persist a
    /// record, and the infix replacements below never consulted the guard at
    /// all, so a manual `idx_orders_col` was rewritten too.
    pub fn rename_table_indexes(&self, old_table: &str, new_table: &str, preserve: &HashSet<String>) -> ArtResult<()> {
        self.note_mutation();
        self.bump_registry_epoch();
        // Move the entries under the global WRITE lock. Trees are renamed in
        // place (one tree lock at a time, see locking rules) — no tree clone.
        let mut renames: Vec<(String, String)> = Vec::new();

        {
            let mut indexes = self.indexes.write().unwrap_or_else(|e| e.into_inner());

            let matching: Vec<String> = indexes
                .iter()
                .filter(|(_, entry)| entry.table == old_table)
                .map(|(name, _)| name.clone())
                .collect();

            for old_name in matching {
                let keep_name = preserve.contains(&old_name)
                    || Self::is_retired_for_caller(&old_name)
                    || super::ddl_journal::is_settling_retired(&old_name);
                // An index with a durable definition record (or retired in this txn) keeps its name.
                let mut new_name = if keep_name {
                    old_name.clone()
                } else {
                    // Generate new index name by replacing table name
                    old_name
                        .replace(&format!("_{}_", old_table), &format!("_{}_", new_table))
                        .replace(&format!("pk_{}", old_table), &format!("pk_{}", new_table))
                        .replace(&format!("fk_{}", old_table), &format!("fk_{}", new_table))
                        .replace(&format!("unique_{}", old_table), &format!("unique_{}", new_table))
                };

                // The CONSTRAINT namespace is `{table}_pkey` / `{table}_{cols}_key`
                // / `{table}_{cols}_fkey` — a PREFIX, which none of the infix
                // replacements above match. Left un-renamed, the old name goes
                // on squatting the global registry: re-creating a table under
                // the ORIGINAL name then cannot register its own constraint
                // index (and `Catalog::create_table` now fails closed rather
                // than shipping an unenforced constraint). Auto-generated
                // constraint indexes only — anything in `preserve` or retired
                // was skipped above and must not reach here.
                let is_generated_constraint_index = !keep_name
                    && indexes
                        .get(&old_name)
                        .is_some_and(|entry| entry.index_type != ArtIndexType::Manual);
                if new_name == old_name && is_generated_constraint_index {
                    if let Some(rest) = old_name.strip_prefix(&format!("{}_", old_table)) {
                        new_name = format!("{}_{}", new_table, rest);
                    }
                }

                if new_name != old_name && !keep_name && indexes.contains_key(&new_name) {
                    let base = new_name.clone();
                    let mut suffix = 2u32;
                    while indexes.contains_key(&format!("{base}_{suffix}")) {
                        suffix += 1;
                    }
                    new_name = format!("{base}_{suffix}");
                }

                if let Some(mut entry) = indexes.remove(&old_name) {
                    {
                        let mut tree = entry.tree.write().unwrap_or_else(|e| e.into_inner());
                        tree.rename(new_table.to_string(), new_name.clone());
                    }
                    entry.table = new_table.to_string();
                    indexes.insert(new_name.clone(), entry);
                    renames.push((old_name, new_name));
                }
            }
        }

        // W3.4 §3.2: move the per-table entry list to the new table key with
        // the renamed index names (leaf lock, taken alone — after the `indexes`
        // WRITE block above has been released).
        {
            let mut table_indexes = self.table_indexes.write().unwrap_or_else(|e| e.into_inner());
            if table_indexes.remove(old_table).is_some() {
                let new_names: Vec<String> = renames.iter().map(|(_, new_name)| new_name.clone()).collect();
                if !new_names.is_empty() {
                    table_indexes.insert(new_table.to_string(), new_names);
                }
            }
        }

        // Apply name-map updates (leaf locks, taken one at a time).
        //
        // ONE pass per map, over the COMPLETE rename set. This used to be a loop
        // over `renames` that did `remove(old_table)` inside each iteration: the
        // first rename moved the list to `new_table`, so the second and later
        // renames found nothing under `old_table` and left their OLD names in
        // the moved list. A stale name resolves to nothing in `indexes`, and
        // `check_unique_constraints` silently SKIPS an index it cannot resolve —
        // so the second UNIQUE index of a renamed table would have stopped being
        // enforced. Latent until now (constraint index names were not actually
        // rewritten by the replacements above); it is a live hazard the moment
        // any of them are, so it is fixed here rather than left as a trap.
        let rename_of = |name: &String| -> String {
            renames
                .iter()
                .find(|(old, _)| old == name)
                .map(|(_, new)| new.clone())
                .unwrap_or_else(|| name.clone())
        };

        {
            let mut pk_indexes = self.pk_indexes.write().unwrap_or_else(|e| e.into_inner());
            if let Some(name) = pk_indexes.remove(old_table) {
                let renamed = rename_of(&name);
                pk_indexes.insert(new_table.to_string(), renamed);
            }
        }

        {
            let mut fk_indexes = self.fk_indexes.write().unwrap_or_else(|e| e.into_inner());
            if let Some(fks) = fk_indexes.remove(old_table) {
                let new_fks: Vec<String> = fks.iter().map(|n| rename_of(n)).collect();
                fk_indexes.insert(new_table.to_string(), new_fks);
            }
        }

        {
            let mut unique_indexes = self.unique_indexes.write().unwrap_or_else(|e| e.into_inner());
            if let Some(uniques) = unique_indexes.remove(old_table) {
                let new_uniques: Vec<String> = uniques.iter().map(|n| rename_of(n)).collect();
                unique_indexes.insert(new_table.to_string(), new_uniques);
            }
        }

        // The FK metadata is keyed by index name too, and its `table` field
        // still points at the old table — both must follow the rename or a FK
        // check on the renamed child resolves nothing.
        {
            let mut fk_info = self.fk_info.write().unwrap_or_else(|e| e.into_inner());
            for (old_name, new_name) in &renames {
                if let Some(mut rec) = fk_info.remove(old_name) {
                    rec.info.index_name = new_name.clone();
                    if rec.info.table == old_table {
                        rec.info.table = new_table.to_string();
                    }
                    fk_info.insert(new_name.clone(), rec);
                }
            }
        }

        self.stats.index_renames.fetch_add(1, Ordering::Relaxed);

        Ok(())
    }

    #[inline]
    pub(crate) fn current_fk_uid(&self) -> u64 {
        self.next_fk_uid.load(Ordering::Acquire)
    }

    pub(crate) fn rename_fk_ref_table_up_to(&self, old_ref: &str, new_ref: &str, max_uid: u64) {
        if old_ref == new_ref {
            return;
        }
        let mut fk_info = self.fk_info.write().unwrap_or_else(|e| e.into_inner());
        for rec in fk_info.values_mut() {
            if rec.uid <= max_uid && rec.info.ref_table == old_ref {
                rec.info.ref_table = new_ref.to_string();
            }
        }
    }

    /// Repoint every live index of `table` from column `old` to column `new`
    /// (`ALTER TABLE … RENAME COLUMN`, sprinter 0f258ed23d13). Returns the
    /// registry keys of the entries that changed.
    ///
    /// # Why this is not cosmetic
    ///
    /// `IndexEntry.columns` is resolved against the CURRENT schema, BY EXACT
    /// NAME, on every probe: `index_value_refs_from_tuple` calls
    /// `Schema::get_column_index` and returns `None` for a name the schema no
    /// longer has, whereupon `check_unique_constraints_tuple` silently SKIPS
    /// that index. So without this call a `RENAME COLUMN` un-enforces every
    /// PRIMARY KEY / UNIQUE rule over the renamed column *in the running
    /// process*, before any restart is involved — the persisted-record half of
    /// the same defect is fixed in `Catalog::rename_column_in_constraints`.
    ///
    /// The trees are NOT rebuilt: an ART key encodes VALUES, not column names,
    /// so the existing entries stay exactly correct (see
    /// [`AdaptiveRadixTree::rename_column`]).
    ///
    /// The registry KEY is left alone, exactly as `ALTER TABLE … RENAME TO`
    /// leaves a `CREATE INDEX` name alone and as PostgreSQL leaves an index
    /// name alone on a column rename. Nothing resolves a constraint index by
    /// name any more — `constraint_owned_unique_index_on` and
    /// `unique_indexes_on_columns` both match on the COLUMN SET — so a
    /// `t_u_key` that now covers `u2` is a stale label, not a stale lookup. At
    /// the next open the mint derives `t_u2_key` from the new schema, which is
    /// the same index under the name it would have been created with.
    pub fn rename_column_in_indexes(&self, table: &str, old: &str, new: &str) -> Vec<String> {
        let targets = [(table.to_string(), 0, u64::MAX)];
        self.rename_column_in_indexes_with_refs(table, &targets, old, new)
    }

    pub(crate) fn rename_column_in_indexes_with_refs(
        &self,
        art_table: &str,
        ref_targets: &[(String, u64, u64)],
        old: &str,
        new: &str,
    ) -> Vec<String> {
        if old.eq_ignore_ascii_case(new) {
            return Vec::new();
        }
        self.note_mutation();
        self.bump_registry_epoch();
        let mut changed = Vec::new();
        let mut indexes = self.indexes.write().unwrap_or_else(|e| e.into_inner());
        for (name, entry) in indexes.iter_mut() {
            // A partial or expression index keeps SQL text over the column
            // names; ALTER TABLE refuses to rename a column one reads.
            if entry.table != art_table
                || entry.form.is_some()
                || !entry.columns.iter().any(|c| c.eq_ignore_ascii_case(old))
            {
                continue;
            }
            for col in entry.columns.iter_mut() {
                if col.eq_ignore_ascii_case(old) {
                    *col = new.to_string();
                }
            }
            {
                let mut tree = entry.tree.write().unwrap_or_else(|e| e.into_inner());
                tree.rename_column(old, new);
            }
            changed.push(name.clone());
        }
        drop(indexes);

        // The FK sidecar carries its own copy of both column lists (child and
        // parent side); leaving it stale would make the FK probe resolve
        // nothing on a renamed column while the tree itself was correct.
        {
            let mut fk_info = self.fk_info.write().unwrap_or_else(|e| e.into_inner());
            for rec in fk_info.values_mut() {
                if rec.info.table == art_table {
                    for col in rec.info.columns.iter_mut() {
                        if col.eq_ignore_ascii_case(old) {
                            *col = new.to_string();
                        }
                    }
                }
                if ref_targets.iter().any(|(tbl, min_uid, max_uid)| {
                    rec.info.ref_table == *tbl && rec.uid >= *min_uid && rec.uid <= *max_uid
                }) {
                    for col in rec.info.ref_columns.iter_mut() {
                        if col.eq_ignore_ascii_case(old) {
                            *col = new.to_string();
                        }
                    }
                }
            }
        }
        changed
    }

    // =========================================================================
    // INDEX ACCESS
    // =========================================================================

    /// Read-lock the index registry through the lock-census (W3.1). Off the
    /// `lock-census` feature this inlines to the previous
    /// `self.indexes.read().unwrap_or_else(poison)` at zero cost.
    #[inline]
    fn indexes_read(&self) -> RwLockReadGuard<'_, HashMap<String, IndexEntry>> {
        crate::lock_census::rwlock_read(crate::lock_census::Site::ArtIndexRegistry, &self.indexes)
    }

    /// Read-lock the table→PK-index-name map through the lock-census (W3.1).
    #[inline]
    fn pk_indexes_read(&self) -> RwLockReadGuard<'_, HashMap<String, String>> {
        crate::lock_census::rwlock_read(crate::lock_census::Site::ArtPkRegistry, &self.pk_indexes)
    }

    /// Spec R5.3 (decision 7): hold `name` hidden from the read path's index
    /// choice until a matching [`Self::reveal_index`]. Called BEFORE the index is
    /// registered, so no reader can take it in between.
    pub(crate) fn hide_index(&self, name: &str) {
        let mut hidden = self.hidden.write().unwrap_or_else(|e| e.into_inner());
        let held = hidden.entry(name.to_string()).or_insert(0);
        if *held == 0 {
            self.hidden_names.fetch_add(1, Ordering::SeqCst);
            self.bump_registry_epoch();
        }
        *held += 1;
    }

    /// Spec R5.3: end one [`Self::hide_index`] of `name`.
    pub(crate) fn reveal_index(&self, name: &str) {
        let mut hidden = self.hidden.write().unwrap_or_else(|e| e.into_inner());
        if let Some(held) = hidden.get_mut(name) {
            *held = held.saturating_sub(1);
            if *held == 0 {
                hidden.remove(name);
                self.hidden_names.fetch_sub(1, Ordering::SeqCst);
                self.bump_registry_epoch();
            }
        }
    }

    #[inline]
    fn is_retired_for_caller(name: &str) -> bool {
        super::ddl_journal::current_non_empty().is_some_and(|j| j.is_index_retired(name))
    }

    /// Whether a statement holds `name` hidden (or retired in the active transaction's `DdlJournal`).
    pub fn is_index_hidden(&self, name: &str) -> bool {
        if Self::is_retired_for_caller(name) {
            return true;
        }
        if self.hidden_names.load(Ordering::SeqCst) == 0 {
            return false;
        }
        self.hidden.read().unwrap_or_else(|e| e.into_inner()).contains_key(name)
    }

    /// Get a shared handle to an index by name.
    ///
    /// Returns an `Arc<RwLock<…>>` handle instead of cloning the whole tree.
    /// Keep the lock scope on the returned handle as tight as possible.
    pub fn get_index(&self, name: &str) -> Option<SharedArtIndex> {
        let indexes = self.indexes_read();
        indexes.get(name).map(|entry| Arc::clone(&entry.tree))
    }

    /// Get the primary key index for a table
    pub fn get_pk_index(&self, table: &str) -> Option<SharedArtIndex> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let pk_name = {
            let pk_indexes = self.pk_indexes_read();
            pk_indexes.get(table).cloned()
        };

        pk_name.and_then(|name| self.get_index(&name))
    }

    /// Get all foreign key indexes for a table
    pub fn get_fk_indexes(&self, table: &str) -> Vec<SharedArtIndex> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let fk_names = {
            let fk_indexes = self.fk_indexes.read().unwrap_or_else(|e| e.into_inner());
            fk_indexes.get(table).cloned().unwrap_or_default()
        };

        fk_names.iter().filter_map(|name| self.get_index(name)).collect()
    }

    /// Get all unique indexes for a table
    pub fn get_unique_indexes(&self, table: &str) -> Vec<SharedArtIndex> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let unique_names = {
            let unique_indexes = self.unique_indexes.read().unwrap_or_else(|e| e.into_inner());
            unique_indexes.get(table).cloned().unwrap_or_default()
        };

        unique_names.iter().filter_map(|name| self.get_index(name)).collect()
    }

    /// Get FK info by index name
    pub fn get_fk_info(&self, index_name: &str) -> Option<ForeignKeyInfo> {
        let fk_info = self.fk_info.read().unwrap_or_else(|e| e.into_inner());
        fk_info.get(index_name).map(|rec| rec.info.clone())
    }

    /// List all indexes
    pub fn list_indexes(&self) -> Vec<(String, String, ArtIndexType, Vec<String>)> {
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        indexes
            .iter()
            .filter(|(name, entry)| !entry.table.contains('\x01') && !self.is_index_hidden(name))
            .map(|(name, entry)| {
                (
                    name.clone(),
                    entry.table.clone(),
                    entry.index_type,
                    entry.columns.clone(),
                )
            })
            .collect()
    }

    /// Find an index for a specific column in a table (returns index name if found)
    ///
    /// Spec R5.3: never one a `CREATE INDEX` is still building ([`Self::hide_index`]).
    pub fn find_column_index(&self, table: &str, column: &str) -> Option<String> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let owned_names: Vec<String> = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            table_indexes.get(table)?.clone()
        };
        let indexes = self.indexes_read();
        for name in &owned_names {
            if Self::is_retired_for_caller(name) {
                continue;
            }
            let Some(entry) = indexes.get(name) else {
                continue;
            };
            // A partial or expression index does not answer for a column: it
            // leaves rows out, or its key is not the column's value.
            if entry.table == table && entry.columns.len() == 1 && entry.form.is_none() {
                if let Some(col) = entry.columns.first() {
                    if col == column && !self.is_index_hidden(name) {
                        return Some(name.clone());
                    }
                }
            }
        }
        None
    }

    /// Look up all row_ids for a key in a named index (avoids cloning the entire tree)
    pub fn index_get_all(&self, index_name: &str, key: &[u8]) -> Vec<RowId> {
        if let Some(tree) = self.resolve_index_tree_cached(index_name) {
            let guard = tree.read().unwrap_or_else(|e| e.into_inner());
            guard.get_all(key)
        } else {
            Vec::new()
        }
    }

    /// Return `true` when `index_name` currently holds at least one entry for exact `key`.
    pub fn index_has_key(&self, index_name: &str, key: &[u8]) -> bool {
        self.resolve_index_tree_cached(index_name).is_some_and(|tree| {
            let guard = tree.read().unwrap_or_else(|e| e.into_inner());
            guard.contains(key)
        })
    }

    /// Aggregate a complete single-column integer (`Int2`/`Int4`/`Int8`, width `2`/`4`/`8`)
    /// ART index covering every live row in `table`. Returns
    /// `(total_rows, non_null_rows, sum_i128, min_i64, max_i64)`.
    pub fn aggregate_int_column_index(
        &self,
        table: &str,
        index_name: &str,
        int_width: usize,
    ) -> Option<(u64, i64, i128, Option<i64>, Option<i64>)> {
        let pk_len = self.pk_index_len(table)?;
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let resolved_table = resolved.as_ref();
        if Self::is_retired_for_caller(index_name) || self.is_index_hidden(index_name) {
            return None;
        }
        let tree = {
            let indexes = self.indexes_read();
            let entry = indexes.get(index_name)?;
            if entry.table != resolved_table || entry.columns.len() != 1 || entry.form.is_some() {
                return None;
            }
            Arc::clone(&entry.tree)
        };
        let guard = tree.read().unwrap_or_else(|e| e.into_inner());
        let expected_rows = u64::try_from(pk_len).ok()?;
        if guard.len() != expected_rows {
            return None;
        }
        guard.aggregate_v2_int_keys(int_width)
    }

    /// R4.4: ordered, bounded range scan over a named index.
    ///
    /// Bounds are ENCODED keys (`encode_key_from_values` of a single value of
    /// the indexed column's type — encoding v2 is order-preserving per type).
    /// Returns `(key, row_id)` pairs in ascending key order.
    pub fn index_range_scan(
        &self,
        index_name: &str,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        limit: Option<usize>,
    ) -> Vec<(Vec<u8>, RowId)> {
        if let Some(tree) = self.resolve_index_tree_cached(index_name) {
            let guard = tree.read().unwrap_or_else(|e| e.into_inner());
            guard.range_scan(lower, upper, limit)
        } else {
            Vec::new()
        }
    }

    /// Bounded descending (`DESC`) range scan over a named index.
    pub fn index_range_scan_rev(
        &self,
        index_name: &str,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        limit: Option<usize>,
    ) -> Vec<(Vec<u8>, RowId)> {
        if let Some(tree) = self.resolve_index_tree_cached(index_name) {
            let guard = tree.read().unwrap_or_else(|e| e.into_inner());
            guard.range_scan_rev(lower, upper, limit)
        } else {
            Vec::new()
        }
    }

    fn dense_int_range_count(
        tree: &AdaptiveRadixTree,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
    ) -> Option<usize> {
        let width = tree.dense_int_width()?;
        let lower_i64 = match lower {
            Some((bytes, inc)) => Some((decode_int_key(bytes, width)?, inc)),
            None => None,
        };
        let upper_i64 = match upper {
            Some((bytes, inc)) => Some((decode_int_key(bytes, width)?, inc)),
            None => None,
        };
        tree.dense_int_count(width, lower_i64, upper_i64)
    }

    /// Zero-key-clone directional range scan returning `RowId`s only.
    pub fn index_range_scan_row_ids(
        &self,
        index_name: &str,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        ascending: bool,
        limit: Option<usize>,
    ) -> Vec<RowId> {
        if let Some(tree) = self.resolve_index_tree_cached(index_name) {
            let guard = tree.read().unwrap_or_else(|e| e.into_inner());
            guard.range_scan_row_ids(lower, upper, ascending, limit)
        } else {
            Vec::new()
        }
    }

    /// Zero-key-clone directional range scan returning the scanned tree's
    /// `(mutation_epoch_arc, epoch_at_scan, row_ids)`, or `None` if `index_name` is missing.
    pub(crate) fn index_range_scan_row_ids_with_epoch(
        &self,
        index_name: &str,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        ascending: bool,
        limit: Option<usize>,
    ) -> Option<(Arc<AtomicU64>, u64, Vec<RowId>)> {
        let tree = self.resolve_index_tree_cached(index_name)?;
        let guard = tree.read().unwrap_or_else(|e| e.into_inner());
        let (epoch_arc, epoch_before) = guard.mutation_epoch_snapshot();
        let row_ids = guard.range_scan_row_ids(lower, upper, ascending, limit);
        Some((epoch_arc, epoch_before, row_ids))
    }

    /// Bounded ascending range scan returning `(mutation_epoch_arc, epoch_at_scan, pairs)`,
    /// or `None` if `index_name` is missing.
    pub(crate) fn index_range_scan_with_epoch(
        &self,
        index_name: &str,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        limit: Option<usize>,
    ) -> Option<(Arc<AtomicU64>, u64, Vec<(Vec<u8>, RowId)>)> {
        let tree = self.resolve_index_tree_cached(index_name)?;
        let guard = tree.read().unwrap_or_else(|e| e.into_inner());
        let (epoch_arc, epoch_before) = guard.mutation_epoch_snapshot();
        let pairs = guard.range_scan(lower, upper, limit);
        Some((epoch_arc, epoch_before, pairs))
    }

    /// Zero-key-clone directional range scan skipping `offset` entries and returning at most
    /// `limit` `RowId`s together with `(mutation_epoch_arc, epoch_at_scan, has_null_key)`.
    /// When `abort_if_null_present` is `true` and `[0u8]` exists in the tree, skips the scan
    /// and returns `has_null_key = true` with an empty `Vec`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn index_range_scan_row_ids_offset_limit_with_epoch(
        &self,
        index_name: &str,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        ascending: bool,
        offset: usize,
        limit: usize,
        check_null_key: bool,
        abort_if_null_present: bool,
    ) -> Option<(Arc<AtomicU64>, u64, bool, Vec<RowId>)> {
        let tree = self.resolve_index_tree_cached(index_name)?;
        let guard = tree.read().unwrap_or_else(|e| e.into_inner());
        let (epoch_arc, epoch_before) = guard.mutation_epoch_snapshot();
        let has_null = check_null_key && guard.contains(&[0u8]);
        if limit == 0 || (abort_if_null_present && has_null) {
            return Some((epoch_arc, epoch_before, has_null, Vec::new()));
        }
        let row_ids = guard.range_scan_row_ids_offset_limit(lower, upper, ascending, offset, limit);
        Some((epoch_arc, epoch_before, has_null, row_ids))
    }

    /// Atomic split NULL + descending non-NULL ART scan under a single `tree.read()` lock.
    /// Returns `(mutation_epoch_arc, epoch_at_scan, row_ids, exhausted)`, or `None` if missing.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn index_range_scan_desc_split_nulls_with_epoch(
        &self,
        index_name: &str,
        lower_above_zero: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        fetch_k: usize,
        k_target: usize,
        nulls_last: bool,
        zero_in_bounds: bool,
        has_residual: bool,
    ) -> Option<(Arc<AtomicU64>, u64, Vec<RowId>, bool)> {
        const ZERO_KEY: &[u8] = &[0u8];
        let tree = self.resolve_index_tree_cached(index_name)?;
        let guard = tree.read().unwrap_or_else(|e| e.into_inner());
        let (epoch_arc, epoch_before) = guard.mutation_epoch_snapshot();
        let (combined, exhausted) = if !nulls_last {
            let mut combined = if zero_in_bounds {
                guard.range_scan_row_ids(Some((ZERO_KEY, true)), Some((ZERO_KEY, true)), true, Some(fetch_k))
            } else {
                Vec::new()
            };
            let null_exhausted = combined.len() < fetch_k;
            let rev = guard.range_scan_row_ids(lower_above_zero, upper, false, Some(fetch_k));
            let exhausted = rev.len() < fetch_k && null_exhausted;
            combined.extend(rev);
            (combined, exhausted)
        } else {
            let mut combined = guard.range_scan_row_ids(lower_above_zero, upper, false, Some(fetch_k));
            let rev_exhausted = combined.len() < fetch_k;
            let null_exhausted = if !zero_in_bounds {
                true
            } else if has_residual || combined.len() < k_target {
                let nulls =
                    guard.range_scan_row_ids(Some((ZERO_KEY, true)), Some((ZERO_KEY, true)), true, Some(fetch_k));
                let exhausted_nulls = nulls.len() < fetch_k;
                combined.extend(nulls);
                exhausted_nulls
            } else {
                false
            };
            (combined, rev_exhausted && null_exhausted)
        };
        Some((epoch_arc, epoch_before, combined, exhausted))
    }

    /// Zero-key-clone directional range scan skipping `offset` entries and returning at most `limit` `RowId`s.
    pub fn index_range_scan_row_ids_offset_limit(
        &self,
        index_name: &str,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        ascending: bool,
        offset: usize,
        limit: usize,
    ) -> Vec<RowId> {
        if limit == 0 {
            return Vec::new();
        }
        if let Some(tree) = self.resolve_index_tree_cached(index_name) {
            let guard = tree.read().unwrap_or_else(|e| e.into_inner());
            guard.range_scan_row_ids_offset_limit(lower, upper, ascending, offset, limit)
        } else {
            Vec::new()
        }
    }

    /// Selectivity-guarded range scan returning `RowId`s only (`<= total / 4` entries).
    /// Uses `DenseIntStats::count_range` for O(1) rejection/empty detection when valid,
    /// falling back to capped `range_scan_row_ids` with no `Vec<u8>` key clones.
    pub fn index_guarded_range_row_ids(
        &self,
        index_name: &str,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
    ) -> Option<Vec<RowId>> {
        let tree = self.resolve_index_tree_cached(index_name)?;
        let guard = tree.read().unwrap_or_else(|e| e.into_inner());
        let total = guard.len();
        if let Some(count) = Self::dense_int_range_count(&guard, lower, upper) {
            if total > 0 && (count as u64).saturating_mul(4) > total {
                return None;
            }
            if count == 0 {
                return Some(Vec::new());
            }
        }
        let cap = usize::try_from(total / 4 + 1).ok()?;
        let row_ids = guard.range_scan_row_ids(lower, upper, true, Some(cap));
        if total > 0 && (row_ids.len() as u64).saturating_mul(4) > total {
            return None;
        }
        Some(row_ids)
    }

    /// Selectivity-guarded range scan returning `(key, RowId)` pairs (`<= total / 4` entries),
    /// using O(1) dense-int rejection when available.
    pub fn index_guarded_range_pairs(
        &self,
        index_name: &str,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
    ) -> Option<Vec<(Vec<u8>, RowId)>> {
        let tree = self.resolve_index_tree_cached(index_name)?;
        let guard = tree.read().unwrap_or_else(|e| e.into_inner());
        let total = guard.len();
        if let Some(count) = Self::dense_int_range_count(&guard, lower, upper) {
            if total > 0 && (count as u64).saturating_mul(4) > total {
                return None;
            }
            if count == 0 {
                return Some(Vec::new());
            }
        }
        let cap = usize::try_from(total / 4 + 1).ok()?;
        let pairs = guard.range_scan(lower, upper, Some(cap));
        if total > 0 && (pairs.len() as u64).saturating_mul(4) > total {
            return None;
        }
        Some(pairs)
    }

    /// Total `(key, row_id)` entry count of a named index (one entry per
    /// indexed row, including NULL-keyed entries).
    pub fn index_entry_count(&self, index_name: &str) -> Option<u64> {
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        indexes.get(index_name).map(|entry| {
            let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
            tree.len()
        })
    }

    /// PK index point lookup without cloning the tree (~50μs saved vs get_pk_index)
    pub fn pk_index_lookup(&self, table: &str, key: &[u8]) -> Option<RowId> {
        let tree = self.resolve_pk_tree_cached(table)?;
        let guard = tree.read().unwrap_or_else(|e| e.into_inner());
        guard.get(key)
    }

    /// Return the schema column names of `table`'s plain (non-form) PRIMARY KEY ART index.
    pub fn pk_index_columns(&self, table: &str) -> Option<Vec<String>> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table_ref = resolved.as_ref();
        let pk_name = {
            let pk_indexes = self.pk_indexes_read();
            pk_indexes.get(table_ref).cloned()?
        };
        if Self::is_retired_for_caller(&pk_name) {
            return None;
        }
        let indexes = self.indexes_read();
        let entry = indexes.get(&pk_name)?;
        (entry.form.is_none() && !entry.columns.is_empty()).then(|| entry.columns.clone())
    }

    /// True if `table` has any registered ART index (PK, Unique, FK, or Manual).
    #[inline]
    pub fn table_has_any_index(&self, table: &str) -> bool {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        self.table_indexes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(table)
            .is_some_and(|v| !v.is_empty())
    }

    /// PK index point lookup by typed `Value`, using a thread-local epoch-validated
    /// `DenseIntRowMap` (zero locks, zero `Arc` clones, zero key allocation) for hot
    /// single-column integer PKs, with stack-encoded fallback for ART lookup.
    #[inline]
    pub fn pk_index_lookup_value(&self, table: &str, pk_value: &Value) -> Option<RowId> {
        let (width, iv) = match pk_value {
            Value::Int2(v) => (2usize, i64::from(*v)),
            Value::Int4(v) => (4usize, i64::from(*v)),
            Value::Int8(v) => (8usize, *v),
            _ => {
                let key = Self::encode_key_from_values(std::iter::once(pk_value));
                return self.pk_index_lookup(table, &key);
            }
        };
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table_ref = resolved.as_ref();
        let reg_ep = self.registry_epoch();
        if let Some(hit) = tls_lookup_dense_pk_map(self.manager_id, reg_ep, table_ref, width, iv) {
            return hit;
        }
        let tree = self.resolve_pk_tree_cached(table_ref)?;
        let guard = tree.read().unwrap_or_else(|e| e.into_inner());
        if let Some((mut_ep, map)) = guard.lookup_or_build_dense_int_map() {
            if map.key_width == width {
                let hit = map.get(iv);
                tls_store_dense_pk_map(self.manager_id, reg_ep, table_ref, mut_ep, map);
                return hit;
            }
        } else {
            tls_release_dense_pk_map(self.manager_id, table_ref);
        }
        match pk_value {
            Value::Int2(v) => {
                let bytes = ((*v as u16) ^ 0x8000).to_be_bytes();
                guard.get(&bytes)
            }
            Value::Int4(v) => {
                let bytes = ((*v as u32) ^ 0x8000_0000).to_be_bytes();
                guard.get(&bytes)
            }
            Value::Int8(v) => {
                let bytes = ((*v as u64) ^ 0x8000_0000_0000_0000).to_be_bytes();
                guard.get(&bytes)
            }
            _ => None,
        }
    }

    /// Check if a PK value exists without cloning the tree
    pub fn pk_index_contains(&self, table: &str, key: &[u8]) -> Option<bool> {
        #[cfg(test)]
        count_publication_tests::before_cardinality_probe(table);
        let tree = self.resolve_pk_tree_cached(table)?;
        let guard = tree.read().unwrap_or_else(|e| e.into_inner());
        Some(guard.contains(key))
    }

    /// Count how many encoded keys exist in a table's PK index while holding
    /// the index read lock once. Callers are responsible for SQL-level
    /// duplicate handling before passing keys.
    pub fn pk_index_count_keys(&self, table: &str, keys: &[Vec<u8>]) -> Option<usize> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        #[cfg(test)]
        count_publication_tests::before_cardinality_probe(table);
        let pk_name = {
            let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
            pk_indexes.get(table).cloned()
        }?;
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let entry = indexes.get(&pk_name)?;
        let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
        Some(keys.iter().filter(|key| tree.contains(key)).count())
    }

    /// Return `(row_ids, entry_count)` starting at rank `offset` up to `limit` rows using the
    /// table's single-column primary-key ART index.
    pub fn pk_index_offset_limit_row_ids(
        &self,
        table: &str,
        offset: usize,
        limit: usize,
    ) -> Option<(Vec<RowId>, usize)> {
        if limit == 0 {
            return Some((Vec::new(), self.pk_index_len(table)?));
        }
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        #[cfg(test)]
        count_publication_tests::before_cardinality_probe(table);
        let pk_name = {
            let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
            pk_indexes.get(table).cloned()
        }?;
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let entry = indexes.get(&pk_name)?;
        if entry.columns.len() != 1 {
            return None;
        }
        let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
        let total = usize::try_from(tree.len()).ok()?;
        let row_ids = tree.range_scan_row_ids_offset_limit(None, None, true, offset, limit);
        Some((row_ids, total))
    }

    /// Return the number of live entries in a table's primary-key index.
    ///
    /// For a PK index this is the table row count. This avoids cloning the ART
    /// and lets COUNT(*) skip a RocksDB key-prefix walk on ordinary PK tables.
    pub fn pk_index_len(&self, table: &str) -> Option<usize> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        #[cfg(test)]
        count_publication_tests::before_cardinality_probe(table);
        let pk_name = {
            let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
            pk_indexes.get(table).cloned()
        }?;
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        indexes.get(&pk_name).map(|entry| {
            let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
            tree.len() as usize
        })
    }

    /// Return true when the table has exactly one ART index: a single-column
    /// primary-key index. Such tables can delete by PK without materializing
    /// the old tuple because no secondary index needs old column values.
    pub fn has_only_single_column_pk_index(&self, table: &str) -> bool {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut pk_count = 0usize;

        for entry in indexes.values().filter(|entry| entry.table == table) {
            match entry.index_type {
                ArtIndexType::PrimaryKey if entry.columns.len() == 1 => {
                    pk_count += 1;
                }
                _ => return false,
            }
        }

        pk_count == 1
    }

    /// Count rows in a single-column integer PK index that satisfy an optional
    /// numeric range. Iterates the in-memory ART only; it does not fetch or
    /// deserialize table rows.
    pub fn pk_index_count_int_range(
        &self,
        table: &str,
        pk_type: &DataType,
        lower: Option<(i64, bool)>,
        upper: Option<(i64, bool)>,
    ) -> Option<usize> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        #[cfg(test)]
        count_publication_tests::before_cardinality_probe(table);
        let key_width = match pk_type {
            DataType::Int2 => 2,
            DataType::Int4 => 4,
            DataType::Int8 => 8,
            _ => return None,
        };
        let pk_name = {
            let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
            pk_indexes.get(table).cloned()
        }?;
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let entry = indexes.get(&pk_name)?;
        if entry.columns.len() != 1 {
            return None;
        }
        let index = entry.tree.read().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = index.dense_int_count(key_width, lower, upper) {
            return Some(count);
        }

        Some(
            index
                .iter()
                .filter_map(|(key, _)| decode_int_key(&key, key_width))
                .filter(|value| {
                    lower.map_or(
                        true,
                        |(bound, inclusive)| {
                            if inclusive {
                                *value >= bound
                            } else {
                                *value > bound
                            }
                        },
                    ) && upper.map_or(
                        true,
                        |(bound, inclusive)| {
                            if inclusive {
                                *value <= bound
                            } else {
                                *value < bound
                            }
                        },
                    )
                })
                .count(),
        )
    }

    /// Inverse of `decode_int_key` (`encode_value_into` order-preserving integer keys).
    fn encode_int_key(val: i64, width: usize) -> Option<Vec<u8>> {
        match width {
            2 => i16::try_from(val)
                .ok()
                .map(|v| ((v as u16) ^ 0x8000).to_be_bytes().to_vec()),
            4 => i32::try_from(val)
                .ok()
                .map(|v| ((v as u32) ^ 0x8000_0000).to_be_bytes().to_vec()),
            8 => Some(((val as u64) ^ 0x8000_0000_0000_0000).to_be_bytes().to_vec()),
            _ => None,
        }
    }

    fn resolve_single_int_pk_entry<'a>(
        indexes: &'a HashMap<String, IndexEntry>,
        pk_indexes: &HashMap<String, String>,
        table: &str,
        pk_type: &DataType,
    ) -> Option<(usize, &'a IndexEntry)> {
        let key_width = match pk_type {
            DataType::Int2 => 2,
            DataType::Int4 => 4,
            DataType::Int8 => 8,
            _ => return None,
        };
        let pk_name = pk_indexes.get(table)?;
        let entry = indexes.get(pk_name)?;
        if entry.columns.len() != 1 || entry.hold_count.load(Ordering::Acquire) != 0 {
            return None;
        }
        Some((key_width, entry))
    }

    /// Pre-build the dense integer primary-key row-ID map in RAM during `ANALYZE` so the first
    /// PK-range aggregate or Range-TopK query pays zero cold ART traversal cost.
    pub fn warm_pk_dense_int_map(&self, table: &str) {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
        let Some(pk_name) = pk_indexes.get(table) else {
            return;
        };
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = indexes.get(pk_name) else {
            return;
        };
        if entry.columns.len() != 1 || entry.hold_count.load(Ordering::Acquire) != 0 {
            return;
        }
        let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
        let _ = tree.lookup_or_build_dense_int_map_eager();
    }

    /// Return `(min_pk, max_pk)` for a table's single-column integer PK index in O(depth).
    pub fn pk_index_int_min_max(&self, table: &str, pk_type: &DataType) -> Option<(i64, i64)> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let (key_width, entry) = Self::resolve_single_int_pk_entry(&indexes, &pk_indexes, table, pk_type)?;
        let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
        let min_entry = tree.range_scan(None, None, Some(1));
        let max_entry = tree.range_scan_rev(None, None, Some(1));
        let min_k = min_entry.first().and_then(|(k, _)| decode_int_key(k, key_width))?;
        let max_k = max_entry.first().and_then(|(k, _)| decode_int_key(k, key_width))?;
        Some((min_k, max_k))
    }

    /// Return all `RowId`s in `[lo, hi]` (inclusive) from a single-column integer PK ART index.
    pub fn pk_index_int_range_row_ids(&self, table: &str, pk_type: &DataType, lo: i64, hi: i64) -> Option<Vec<RowId>> {
        match self.pk_index_int_range_resolved(table, pk_type, lo, hi)? {
            super::art_index::PkIntRangeRowIds::Empty => Some(Vec::new()),
            super::art_index::PkIntRangeRowIds::Contiguous {
                start_row_id,
                end_row_id,
            } => Some((start_row_id..=end_row_id).collect()),
            super::art_index::PkIntRangeRowIds::DenseMapSlice {
                map,
                start_idx,
                end_idx,
                has_holes,
            } => {
                let slice = map.row_ids.get(start_idx..=end_idx)?;
                Some(if has_holes {
                    slice.iter().copied().filter(|&rid| rid != 0).collect()
                } else {
                    slice.to_vec()
                })
            }
            super::art_index::PkIntRangeRowIds::RowIds(ids) => Some(ids),
        }
    }

    /// Resolve `[lo, hi]` (inclusive) on a single-column integer PK index to an `O(1)`
    /// contiguous `RowId` range whenever dense affine mapping holds, or explicit `RowId`s.
    pub fn pk_index_int_range_resolved(
        &self,
        table: &str,
        pk_type: &DataType,
        lo: i64,
        hi: i64,
    ) -> Option<super::art_index::PkIntRangeRowIds> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let (key_width, entry) = Self::resolve_single_int_pk_entry(&indexes, &pk_indexes, table, pk_type)?;
        let (type_min, type_max) = match key_width {
            2 => (i64::from(i16::MIN), i64::from(i16::MAX)),
            4 => (i64::from(i32::MIN), i64::from(i32::MAX)),
            8 => (i64::MIN, i64::MAX),
            _ => return None,
        };
        let clamped_lo = lo.max(type_min);
        let clamped_hi = hi.min(type_max);
        if clamped_lo > clamped_hi {
            return Some(super::art_index::PkIntRangeRowIds::Empty);
        }
        let start = Self::encode_int_key(clamped_lo, key_width)?;
        let end = Self::encode_int_key(clamped_hi, key_width)?;
        let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
        tree.resolve_pk_int_range_row_ids(Some(&start), Some(&end))
    }

    /// Resolve a general (inclusive or exclusive) integer PK range for Range-TopK (`M5`)
    /// directly from `DenseIntRowMap` when `index_name` is `table`'s single-column PK index.
    pub fn try_resolve_table_pk_int_range_for_topk(
        &self,
        table: &str,
        index_name: &str,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
    ) -> Option<super::art_index::DensePkIntRangeForTopK> {
        self.with_single_column_pk_tree(table, index_name, |tree| {
            tree.try_resolve_dense_pk_int_range_for_topk(lower, upper)
        })
        .flatten()
    }

    /// Whether `index_name` is the PRIMARY KEY index of `table` and its keys can have a dense
    /// map, so that [`Self::try_resolve_table_pk_int_range_for_topk`] answers once enough
    /// reads have paid for one.
    pub(crate) fn pk_range_suits_dense_map(&self, table: &str, index_name: &str) -> bool {
        self.with_single_column_pk_tree(table, index_name, AdaptiveRadixTree::suits_dense_int_map)
            .unwrap_or(false)
    }

    /// Run `f` on the tree of `index_name`, if that is the PRIMARY KEY index of `table` over
    /// one column.
    fn with_single_column_pk_tree<R>(
        &self,
        table: &str,
        index_name: &str,
        f: impl FnOnce(&AdaptiveRadixTree) -> R,
    ) -> Option<R> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
        let pk_index_name = pk_indexes.get(table)?;
        if pk_index_name != index_name {
            return None;
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let entry = indexes.get(index_name)?;
        if entry.table != table || entry.columns.len() != 1 {
            return None;
        }
        let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
        Some(f(&tree))
    }

    /// List indexes for a specific table
    pub fn list_table_indexes(&self, table: &str) -> Vec<(String, ArtIndexType, Vec<String>)> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        self.list_registered_table_indexes(resolved.as_ref())
    }

    /// List indexes registered under `table` without re-applying `resolve_private_art_table`.
    /// Callers passing [`super::ddl_journal::registered_art_table`] must use this so a
    /// renamed stored table is not redirected into a recreated table's private namespace.
    pub fn list_registered_table_indexes(&self, table: &str) -> Vec<(String, ArtIndexType, Vec<String>)> {
        let owned_names: Vec<String> = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            let Some(names) = table_indexes.get(table) else {
                return Vec::new();
            };
            names.clone()
        };
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        owned_names
            .iter()
            .filter_map(|name| {
                let entry = indexes.get(name)?;
                (entry.table == table).then(|| (name.clone(), entry.index_type, entry.columns.clone()))
            })
            .collect()
    }

    // =========================================================================
    // CONSTRAINT ENFORCEMENT
    // =========================================================================

    /// Encode a composite key from multiple values
    pub fn encode_key(values: &[Value]) -> Vec<u8> {
        Self::encode_key_from_values(values.iter())
    }

    /// Encode a composite key from borrowed values.
    ///
    /// Hot insert validation paths often already hold references into a tuple;
    /// this avoids cloning strings/arrays solely to call `encode_key`.
    ///
    /// R4.4 — encoding v2, ORDER-PRESERVING for the range-scannable types:
    /// unsigned byte-wise comparison of two encoded single-column keys of the
    /// same column type matches SQL value order. Concretely:
    /// - integers: sign-flipped big-endian (`v XOR MIN` reinterpreted
    ///   unsigned), so negatives sort before positives;
    /// - floats: IEEE-754 total-order transform (positive: flip sign bit;
    ///   negative: flip all bits);
    /// - TEXT/BYTEA: raw bytes (UTF-8 byte order == code-point order).
    /// Composite (multi-column) keys additionally escape `0x00 -> 0x00 0xFF`
    /// inside variable-length values so a value byte can never collide with
    /// the `0x00` column separator. Single-column keys are NEVER escaped —
    /// range scans rely on their raw byte order.
    ///
    /// Persisted index snapshots stamp this version
    /// (`index_snapshot::ART_KEY_ENCODING_VERSION`); a snapshot written with
    /// a different version is ignored and rebuilt from rows, so the encoding
    /// can evolve without an on-disk migration step.
    pub fn encode_key_from_values<'a>(values: impl IntoIterator<Item = &'a Value>) -> Vec<u8> {
        let mut key = Vec::new();
        let mut iter = values.into_iter();
        let Some(first) = iter.next() else {
            return key;
        };
        let Some(second) = iter.next() else {
            // Single-column key: no separator, no escaping.
            Self::encode_value_into(&mut key, first, false);
            return key;
        };
        Self::encode_value_into(&mut key, first, true);
        key.push(0); // Separator
        Self::encode_value_into(&mut key, second, true);
        for value in iter {
            key.push(0); // Separator
            Self::encode_value_into(&mut key, value, true);
        }
        key
    }

    /// Append one value's encoding to `key`. `escape` is true in composite
    /// (multi-column) keys: `0x00` bytes inside variable-length values are
    /// escaped as `0x00 0xFF` so they cannot collide with the separator.
    fn encode_value_into(key: &mut Vec<u8>, value: &Value, escape: bool) {
        match value {
            Value::Null => key.extend_from_slice(b"\x00"),
            Value::Boolean(b) => key.push(if *b { 1 } else { 0 }),
            // Sign-flip: maps signed integer order onto unsigned byte order.
            Value::Int2(v) => key.extend_from_slice(&((*v as u16) ^ 0x8000).to_be_bytes()),
            Value::Int4(v) => key.extend_from_slice(&((*v as u32) ^ 0x8000_0000).to_be_bytes()),
            Value::Int8(v) => key.extend_from_slice(&((*v as u64) ^ 0x8000_0000_0000_0000).to_be_bytes()),
            // IEEE-754 total order with PostgreSQL canonicalization:
            // `-0.0 == +0.0` and every NaN encodes as canonical +qNaN (> +Inf).
            Value::Float4(v) => {
                let bits = if *v == 0.0 {
                    0u32
                } else if v.is_nan() {
                    0x7fc0_0000u32
                } else {
                    v.to_bits()
                };
                let ordered = if bits & 0x8000_0000 == 0 {
                    bits ^ 0x8000_0000
                } else {
                    !bits
                };
                key.extend_from_slice(&ordered.to_be_bytes());
            }
            Value::Float8(v) => {
                let bits = if *v == 0.0 {
                    0u64
                } else if v.is_nan() {
                    0x7ff8_0000_0000_0000u64
                } else {
                    v.to_bits()
                };
                let ordered = if bits & 0x8000_0000_0000_0000 == 0 {
                    bits ^ 0x8000_0000_0000_0000
                } else {
                    !bits
                };
                key.extend_from_slice(&ordered.to_be_bytes());
            }
            Value::String(s) => Self::extend_maybe_escaped(key, s.as_bytes(), escape),
            Value::Bytes(b) => Self::extend_maybe_escaped(key, b, escape),
            Value::Uuid(u) => key.extend_from_slice(u.as_bytes()),
            Value::Numeric(d) => Self::encode_numeric_order_preserving(key, d),
            Value::Date(d) => key.extend_from_slice(d.to_string().as_bytes()),
            Value::Time(t) => key.extend_from_slice(t.to_string().as_bytes()),
            Value::Timestamp(ts) => key.extend_from_slice(ts.to_rfc3339().as_bytes()),
            Value::Array(arr) => {
                // Recursively encode array elements
                let nested = Self::encode_key_from_values(arr.iter());
                Self::extend_maybe_escaped(key, &nested, escape);
            }
            Value::Json(j) => Self::extend_maybe_escaped(key, j.as_bytes(), escape),
            Value::Vector(v) => {
                for f in v {
                    key.extend_from_slice(&f.to_be_bytes());
                }
            }
            // Handle storage mode references
            Value::DictRef { dict_id } => key.extend_from_slice(&dict_id.to_be_bytes()),
            Value::CasRef { hash } => key.extend_from_slice(hash),
            Value::ColumnarRef => {
                // Columnar reference doesn't have direct key encoding
                // The actual value should be resolved before indexing
                key.extend_from_slice(b"columnar_ref");
            }
            Value::PgScalar(s) => Self::extend_maybe_escaped(key, s.0.to_pg_text().as_bytes(), escape),
            Value::Interval(iv) => key.extend_from_slice(&iv.to_be_bytes()), // Encode interval microseconds
        }
    }

    fn extend_maybe_escaped(key: &mut Vec<u8>, bytes: &[u8], escape: bool) {
        if !escape || !bytes.contains(&0) {
            key.extend_from_slice(bytes);
            return;
        }
        for &b in bytes {
            if b == 0 {
                key.push(0);
                key.push(0xFF);
            } else {
                key.push(b);
            }
        }
    }

    /// Encode a SQL `NUMERIC` / `DECIMAL` text representation into canonical,
    /// scale-normalized, unsigned-byte-order-preserving bytes (`0x01..=0xFE`,
    /// never emitting `0x00` or `0xFF`, so composite `0x00` separators never
    /// collide).
    ///
    /// Equal numerical values (`"6"`, `"6.0"`, `"6.00"`, `"+006.000"`, `"0.6e1"`)
    /// produce byte-for-byte identical keys, and `encode(a) < encode(b)` holds
    /// iff `a < b` across negative, zero, and positive numbers.
    fn encode_numeric_order_preserving(key: &mut Vec<u8>, raw: &str) {
        let trimmed = raw.trim();
        let (neg, body) = if let Some(rest) = trimmed.strip_prefix('-') {
            (true, rest.trim_start())
        } else if let Some(rest) = trimmed.strip_prefix('+') {
            (false, rest.trim_start())
        } else {
            (false, trimmed)
        };

        if body.eq_ignore_ascii_case("nan") {
            key.push(0xFE);
            return;
        }
        if body.eq_ignore_ascii_case("inf") || body.eq_ignore_ascii_case("infinity") {
            key.push(if neg { 0x01 } else { 0xFD });
            return;
        }

        let (mantissa, sci_exp): (&str, i64) = match body.find(['e', 'E']) {
            Some(pos) => {
                let m = body.get(..pos).unwrap_or("");
                let e_str = body.get(pos + 1..).unwrap_or("");
                match e_str.trim().parse::<i64>() {
                    Ok(exp) => (m, exp),
                    Err(_) => {
                        Self::encode_fallback_non_null_bytes(key, trimmed.as_bytes());
                        return;
                    }
                }
            }
            None => (body, 0),
        };

        let (int_part, frac_part) = match mantissa.split_once('.') {
            Some((i, f)) => (i, f),
            None => (mantissa, ""),
        };
        if (int_part.is_empty() && frac_part.is_empty())
            || !int_part.bytes().all(|b| b.is_ascii_digit())
            || !frac_part.bytes().all(|b| b.is_ascii_digit())
        {
            Self::encode_fallback_non_null_bytes(key, trimmed.as_bytes());
            return;
        }

        let mut digits: Vec<u8> = Vec::with_capacity(int_part.len() + frac_part.len());
        digits.extend(int_part.bytes().map(|b| b - b'0'));
        digits.extend(frac_part.bytes().map(|b| b - b'0'));

        let Some(first_nz) = digits.iter().position(|&d| d != 0) else {
            key.push(0x80);
            return;
        };
        let last_nz = digits.iter().rposition(|&d| d != 0).unwrap_or(first_nz);
        let sig = digits.get(first_nz..=last_nz).unwrap_or(&[]);

        let exp10 = (int_part.len() as i64)
            .saturating_sub(first_nz as i64)
            .saturating_add(sci_exp);
        const EXP_BIAS: i64 = 8_000_000;
        const EXP_MAX: i64 = 254 * 254 * 254 - 1;
        let biased = (exp10.saturating_add(EXP_BIAS)).clamp(0, EXP_MAX) as u64;
        let e2 = (1 + (biased / (254 * 254))) as u8;
        let e1 = (1 + ((biased / 254) % 254)) as u8;
        let e0 = (1 + (biased % 254)) as u8;

        if !neg {
            key.push(0x90);
            key.extend_from_slice(&[e2, e1, e0]);
            for &d in sig {
                key.push(2 + d);
            }
            key.push(0x01);
        } else {
            key.push(0x10);
            key.extend_from_slice(&[!e2, !e1, !e0]);
            for &d in sig {
                key.push(!(2 + d));
            }
            key.push(!0x01);
        }
    }

    fn encode_fallback_non_null_bytes(key: &mut Vec<u8>, bytes: &[u8]) {
        key.push(0xFC);
        for &b in bytes {
            if b == 0 {
                key.extend_from_slice(&[0x01, 0x01]);
            } else if b == 0xFF {
                key.extend_from_slice(&[0xFE, 0xFE]);
            } else {
                key.push(b);
            }
        }
    }

    /// The key values of `entry` for one row: its columns' values, or, for a
    /// partial or expression index, what its form computes. `None`: the row has
    /// no entry in this index (a column does not resolve, or the form leaves the
    /// row out).
    fn entry_values<'a>(
        entry: &IndexEntry,
        schema: &Schema,
        tuple: &'a Tuple,
    ) -> Option<Vec<std::borrow::Cow<'a, Value>>> {
        if let Some(form) = &entry.form {
            return Some(
                form.key_for_tuple(schema, tuple)?
                    .into_iter()
                    .map(std::borrow::Cow::Owned)
                    .collect(),
            );
        }
        let mut values = Vec::with_capacity(entry.columns.len());
        for column in &entry.columns {
            let idx = schema.get_column_index(column)?;
            values.push(std::borrow::Cow::Borrowed(tuple.values.get(idx)?));
        }
        Some(values)
    }

    /// Does this PK/UNIQUE index have to SKIP this row entirely, because one
    /// of its key components is NULL?
    ///
    /// PostgreSQL semantics: **NULLs are DISTINCT under `PRIMARY KEY` /
    /// `UNIQUE`** (the default, `NULLS DISTINCT`). A NULL never equals another
    /// NULL, so a NULL-bearing key is never entered into a uniqueness index at
    /// all — any number of rows may carry it, and none of them conflict.
    ///
    /// The ART encodes `Value::Null` as the single byte `0x00`
    /// ([`Self::encode_value_into`]), so every NULL in the same column produces
    /// the SAME key. Feeding that key to an enforcing tree makes the SECOND
    /// NULL row a "duplicate": the tree refuses it. That refusal used to be
    /// swallowed by the post-fact maintenance call sites, which is why NULLs
    /// looked correct — by accident — while the all-or-nothing undo that a
    /// refusal now triggers would take the row's PRIMARY KEY entry and every
    /// other index entry back out, leaving a STORED row invisible to indexed
    /// lookups and its primary key free for a second row to claim.
    ///
    /// So the skip is the root fix, applied uniformly:
    ///   * INSERT maintenance never writes the key (so the undo never fires for
    ///     a row that is being stored, and the undo log never holds it);
    ///   * DELETE maintenance never tries to remove a key that was never
    ///     written;
    ///   * the probes never look for one.
    ///
    /// Single-column and composite constraints follow the same rule — ANY NULL
    /// component makes the whole key non-enforcing, which is what PostgreSQL's
    /// default `NULLS DISTINCT` does for a multi-column unique index.
    ///
    /// Non-enforcing indexes (`ForeignKey`, `Manual`) are UNAFFECTED: they hold
    /// multiple row ids per key and index NULLs like any other value, so their
    /// lookups keep working.
    ///
    /// A PRIMARY KEY column is `NOT NULL`, so for a PK tree this predicate is
    /// only ever true for a row that some other check must already have
    /// rejected ([`Self::check_pk_constraint`] → `NullPrimaryKey`, and the
    /// NOT NULL validation upstream). Skipping rather than inserting there
    /// cannot open a hole the NOT NULL check does not already close.
    fn key_is_null_distinct<'a, I>(index_type: ArtIndexType, values: I) -> bool
    where
        I: IntoIterator<Item = &'a Value>,
    {
        matches!(index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique)
            && values.into_iter().any(|v| matches!(v, Value::Null))
    }

    /// W3.4 §3.3 (encode-once): return the encoding of one column value,
    /// building it once per `(schema column index, escape)` and caching it in
    /// `cache` for reuse across the row's other indexes that share the column.
    ///
    /// The cache key includes `escape` because a value's encoding depends on
    /// it: single-column keys are never escaped while multi-column keys escape
    /// every value (`encode_key_from_values`), so a column shared by a
    /// single-column and a multi-column index needs two distinct fragments.
    /// `cache` holds row-scoped fragments and MUST be cleared between rows.
    fn encode_fragment<'c>(
        cache: &'c mut Vec<(usize, bool, Vec<u8>)>,
        col_idx: usize,
        value: &Value,
        escape: bool,
    ) -> &'c [u8] {
        let pos = match cache.iter().position(|(ci, esc, _)| *ci == col_idx && *esc == escape) {
            Some(pos) => pos,
            None => {
                let mut buf = Vec::new();
                Self::encode_value_into(&mut buf, value, escape);
                cache.push((col_idx, escape, buf));
                cache.len() - 1
            }
        };
        &cache[pos].2
    }

    /// W3.4 §3.3 (encode-once): build one index key from already-resolved
    /// `(schema column index, value)` pairs, reusing per-column encoded
    /// fragments from `cache`.
    ///
    /// BYTE-IDENTICAL to `encode_key_from_values(cols.iter().map(|(_, v)| v))`
    /// (ART keys are on-disk-durable via snapshots, so this is load-bearing):
    /// a single-column key is the column's unescaped fragment; a multi-column
    /// key escapes every fragment and joins them with the `0x00` separator —
    /// exactly the two branches of `encode_key_from_values`.
    fn encode_key_cached(cache: &mut Vec<(usize, bool, Vec<u8>)>, cols: &[(usize, &Value)]) -> Vec<u8> {
        let escape = cols.len() > 1;
        let mut key = Vec::new();
        for (i, (sidx, v)) in cols.iter().enumerate() {
            if i > 0 {
                key.push(0); // column separator (matches encode_key_from_values)
            }
            let frag = Self::encode_fragment(cache, *sidx, v, escape);
            key.extend_from_slice(frag);
        }
        key
    }

    /// W3.4 §3.2 + §3.3: maintain every index in `names` (the table's complete
    /// entry list, resolved by the caller) for one inserted row, reusing the
    /// row-scoped encode-once `frag_cache` (cleared per row by the caller).
    ///
    /// `names` are looked up in the already-read `indexes` map (rule 2: the
    /// global read lock is held by the caller, one tree write lock is taken at
    /// a time). A column that does not resolve against `schema`/`tuple` skips
    /// that index — matching `index_value_refs_from_tuple` returning `None`.
    ///
    /// # What a refusal costs is decided by `row_state`, not guessed
    ///
    /// [`RowState::NotStored`] — the caller unwinds the row, so this is
    /// ALL-OR-NOTHING per row: the first index that REFUSES its key ends the
    /// row, the entries it already wrote into the indexes visited BEFORE that
    /// one are removed again ([`Self::undo_row_index_entries`]), the indexes
    /// after it are never touched, and the refusal is returned. A rejected row
    /// must not leave keys behind: nothing would ever clean them up.
    ///
    /// [`RowState::Stored`] — the row is written whatever this returns, so
    /// NOTHING IS EVER TAKEN BACK. The refusing index simply gets no entry for
    /// this row (the entry it holds belongs to the row that claimed the value
    /// first, which is why the next writer of that value is still rejected);
    /// every index visited before it KEEPS the entry it took, every index after
    /// it is still maintained, and the FIRST refusal is returned once the row is
    /// finished. Undoing on this arm was a durability bug: it stripped a STORED
    /// row of its PRIMARY KEY entry, so a full scan still counted the row while
    /// `WHERE pk = …` returned nothing and a later INSERT could claim the same
    /// primary key a second time. The error returned on this arm means A
    /// DUPLICATE IS NOW STORED — callers must surface it (post-fact callers via
    /// `StorageEngine::note_index_maintenance_failure`, which logs a stored
    /// duplicate at ERROR), never drop it.
    ///
    /// Neither arm ever fires for a NULL: NULLs are DISTINCT in PostgreSQL, so a
    /// NULL-bearing PK/UNIQUE key is skipped before it is ever offered to a tree
    /// ([`Self::key_is_null_distinct`]) and can never be refused.
    ///
    /// `hold_rule` / `held`: spec R5.4 (review F3). A key another open transaction
    /// took out refuses a [`HoldRule::Claim`] all-or-nothing (as a duplicate does,
    /// for a `NotStored` row), and the hold that refused is left in `held`.
    #[allow(clippy::too_many_arguments)]
    fn insert_row_indexes(
        indexes: &HashMap<String, IndexEntry>,
        names: &[String],
        row_id: RowId,
        schema: &Schema,
        tuple: &Tuple,
        frag_cache: &mut Vec<(usize, bool, Vec<u8>)>,
        wv: bool,
        row_state: RowState,
        hold_rule: HoldRule,
        held: &mut Option<KeyHold>,
    ) -> ArtResult<()> {
        // Encode-once only pays off when >1 index may share a column; a
        // single-index table takes the original direct encode (zero overhead).
        let multi_index = names.len() > 1;
        // The row's own undo log, oldest first: what has to come back out if an
        // index further down the list refuses this row.
        //
        // Filled only when BOTH (a) the caller unwinds the row (`NotStored`) and
        // (b) the table has more than one index — with a single index there IS no
        // "index further down the list", so a refusal has nothing to take back and
        // recording the entry is pure waste. That second condition is a hot-path
        // matter, not a tidiness one (sprinter 5a78b8288153): claim-first made
        // `NotStored` the shape every INSERT now takes, and a single-index table
        // is the overwhelmingly common one, so an unconditional push would add an
        // allocation per row to the insert path. `undo_row_index_entries` on an
        // empty log is a no-op, which is exactly right for that case.
        let track_undo = row_state == RowState::NotStored && multi_index;
        let mut inserted: Vec<(&IndexEntry, Vec<u8>, Option<i64>)> = Vec::new();
        // `RowState::Stored` reports the FIRST refusal only after the whole row
        // has been maintained (maintenance-shaped, exactly like `on_insert`).
        let mut first_error: Option<ArtIndexError> = None;
        for name in names {
            let Some(entry) = indexes.get(name) else {
                continue;
            };
            let cols = &entry.columns;
            // A partial or expression index computes its key; the row may have none.
            let form_key = entry.form_key_for_tuple(schema, tuple);
            let mut resolved: Vec<(usize, &Value)> = Vec::with_capacity(cols.len());
            let mut missing = false;
            match &form_key {
                FormKey::NoEntry => continue,
                FormKey::Key(values) => resolved.extend(values.iter().map(|v| (usize::MAX, v))),
                FormKey::Plain => {
                    for column in cols {
                        let Some(sidx) = schema.get_column_index(column) else {
                            missing = true;
                            break;
                        };
                        let Some(v) = tuple.values.get(sidx) else {
                            missing = true;
                            break;
                        };
                        resolved.push((sidx, v));
                    }
                }
            }
            if missing {
                continue;
            }
            // NULLs are DISTINCT under PK/UNIQUE: the key is never entered
            // into an enforcing tree, so it can never be refused — neither the
            // `NotStored` undo nor the `Stored` "a duplicate is now stored"
            // report can fire for a legal second NULL. See
            // `key_is_null_distinct`.
            if Self::key_is_null_distinct(entry.index_type, resolved.iter().map(|(_, v)| *v)) {
                continue;
            }
            let key = if multi_index && matches!(form_key, FormKey::Plain) {
                Self::encode_key_cached(frag_cache, &resolved)
            } else {
                Self::encode_key_from_values(resolved.iter().map(|(_, v)| *v))
            };
            // W3.2: one ART entry = encoded key + the u64 row-id payload.
            if wv {
                crate::write_volume::add(crate::write_volume::Category::IndexKey, (key.len() + 8) as u64);
            }
            let enforces = matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique);
            let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
            if enforces {
                if let Err(hold) = entry.settle_hold(name, &key, row_id, hold_rule) {
                    drop(index);
                    Self::undo_row_index_entries(&inserted, row_id);
                    let refusal = ArtIndexError::DuplicateKey(format!(
                        "a key of \"{}\" was removed by a transaction that has not ended",
                        Self::violation_name(entry, name)
                    ));
                    *held = Some(hold);
                    return Err(refusal);
                }
            }
            // Bound to a `let` (not matched inline) so the `&key` borrow ends
            // here and the key can be MOVED into the undo log below.
            let outcome = index.insert(&key, row_id);
            match outcome {
                Ok(()) => {
                    // `insert` on a PK/UNIQUE tree refuses a key the tree
                    // already holds, so an `Ok` means THIS row created the
                    // entry — undoing it can only take back our own.
                    let mut dense_int = None;
                    if entry.index_type == ArtIndexType::PrimaryKey && cols.len() == 1 {
                        if let Some((value, key_width)) = Self::int_value_width(resolved[0].1) {
                            index.record_dense_int_insert(key_width, value);
                            dense_int = Some(value);
                        }
                    }
                    drop(index);
                    if track_undo {
                        inserted.push((entry, key, dense_int));
                    }
                }
                Err(e) => {
                    // Release this tree BEFORE walking back over the earlier
                    // ones — one tree write lock at a time (rule 3).
                    drop(index);
                    if enforces {
                        match row_state {
                            RowState::NotStored => {
                                Self::undo_row_index_entries(&inserted, row_id);
                                // sprinter 5a78b8288153: report the CONSTRAINT,
                                // not the tree's internal "key already exists".
                                return Err(Self::rejected_duplicate_error(
                                    Self::violation_name(entry, name),
                                    entry.index_type,
                                    &e,
                                ));
                            }
                            RowState::Stored => {
                                // The row is stored. Keep every entry it already
                                // owns (its PRIMARY KEY above all) and carry on
                                // maintaining the indexes after this one, so the
                                // row stays findable by every unique column that
                                // did NOT refuse it. The refusal is reported
                                // after the row is finished.
                                if first_error.is_none() {
                                    first_error = Some(Self::stored_duplicate_error(
                                        Self::violation_name(entry, name),
                                        row_id,
                                        &e,
                                    ));
                                }
                            }
                        }
                    }
                    // A non-unique index accepts duplicates, so it only fails on
                    // a corrupt tree; ignored, exactly as before.
                }
            }
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// The error a [`RowState::Stored`] refusal reports: the constraint, the
    /// row, and the original refusal in ONE message — for a GENUINE duplicate
    /// key, and for nothing else.
    ///
    /// Its caller can only LOG this (the row is already stored, or is stored
    /// regardless), so everything an operator needs to find the stored duplicate
    /// has to be inside the message — which index refused, which row, and that
    /// the row is there anyway. Kept a `DuplicateKey` so that a path which does
    /// convert it still maps to SQLSTATE 23505.
    ///
    /// # Every other kind passes through unchanged (sprinter fa2d11f140fe)
    ///
    /// This used to wrap the LOT — [`ArtIndexError::NullPrimaryKey`],
    /// [`ArtIndexError::Internal`] (a corrupt tree), anything an enforcing
    /// index can answer — in `DuplicateKey` carrying the "the table now holds a
    /// duplicate" label. Two things went wrong with that. The operator was told
    /// a duplicate exists when none does (and the real fault — a NULL primary
    /// key, a broken node — was buried inside the wrapper's text); and
    /// `StorageEngine::note_index_maintenance_failure`, which branches on
    /// `DuplicateKey` to choose ERROR-with-duplicate-advice over
    /// WARN-with-rebuild-advice, took that branch for every one of them. A
    /// caller that converts the error instead of logging it had the same
    /// problem one layer up: 23505 unique_violation for a refusal that is not
    /// one.
    ///
    /// Nothing is lost by keeping the original kind: every caller's log line
    /// already carries the table and the row id.
    fn stored_duplicate_error(index_name: &str, row_id: RowId, err: &ArtIndexError) -> ArtIndexError {
        if !matches!(err, ArtIndexError::DuplicateKey(_)) {
            return err.clone();
        }
        ArtIndexError::DuplicateKey(format!(
            "index \"{index_name}\" refused the key of row {row_id}, which is stored anyway ({err}) — \
             that index cannot find this row, and its entry belongs to the row that claimed the value first"
        ))
    }

    /// The error a [`RowState::NotStored`] refusal reports: the REJECTED-row
    /// twin of [`Self::stored_duplicate_error`] (sprinter 5a78b8288153).
    ///
    /// The row is being refused and nothing is written, so the user-visible
    /// message is the whole output of this path — and it has to be the message
    /// the engine has always produced for a rejected duplicate:
    /// `Duplicate key value violates PRIMARY KEY|UNIQUE constraint "<name>"`,
    /// the exact wording of `check_unique_constraints_tuple`. That matters
    /// because sprinter 5a78b8288153 makes the ENFORCING TREE the arbiter for
    /// the autocommit insert funnels instead of the separate pre-check that
    /// used to answer first: without this the message would degrade to the
    /// tree's own internal text (`Key already exists in PrimaryKey index`),
    /// which names neither the constraint nor the column and is not what the
    /// PostgreSQL wire has been reporting.
    ///
    /// Only a genuine duplicate is relabelled — every other kind (a corrupt
    /// tree, [`ArtIndexError::NullPrimaryKey`]) passes through untouched, for
    /// the same reason its `Stored` twin leaves them alone: reporting "a
    /// duplicate" for a fault that is not one buries the real one.
    ///
    /// SQLSTATE is unaffected either way (`sqlstate_for_error` sniffs
    /// `duplicate key`, which both spellings contain); this is about the text a
    /// human reads.
    fn rejected_duplicate_error(index_name: &str, index_type: ArtIndexType, err: &ArtIndexError) -> ArtIndexError {
        if !matches!(err, ArtIndexError::DuplicateKey(_)) {
            return err.clone();
        }
        let kind = if index_type == ArtIndexType::PrimaryKey {
            "PRIMARY KEY"
        } else {
            "UNIQUE"
        };
        ArtIndexError::DuplicateKey(format!(
            "Duplicate key value violates {kind} constraint \"{index_name}\""
        ))
    }

    /// Take back the ART entries one row already wrote, when a later index of
    /// the same table refused its key.
    ///
    /// # Reachable from [`RowState::NotStored`] arms ONLY
    ///
    /// This is correct exactly where the row is NOT stored when the refusal
    /// happens and the caller unwinds it: then every entry written for it is a
    /// PHANTOM — the next legitimate row carrying one of those keys is rejected
    /// as a duplicate of a row that does not exist, and a lookup that finds the
    /// phantom resolves to a row id holding nothing. Nothing ever cleans them up
    /// (there is no tuple whose DELETE would remove them), so leaving them
    /// behind is permanent index poisoning.
    ///
    /// Calling it for a STORED row is the inverse corruption, and was a real
    /// bug: it takes the row's PRIMARY KEY entry (and every other unique entry
    /// it legitimately owns) away from a row that stays in the heap — a full
    /// scan still counts it, `WHERE pk = …` cannot find it, and a later INSERT
    /// can claim the same primary key a second time. Hence the
    /// [`RowState::Stored`] arms of `insert_row_indexes` and
    /// `on_insert_tuple_collect_index_values` never call this: they keep every
    /// entry and report the refusal instead. The two callers that DO reach it
    /// are those funnels' `NotStored` arms.
    ///
    /// The visit-everything-and-keep-going rule is right wherever the row change
    /// is already a FACT and the ART merely has to keep describing it:
    /// `on_delete`/`on_delete_tuple` after a committed delete, `on_update`'s two
    /// halves (whose re-insert must run even if the delete half complained, or
    /// the row ends up indexed by nothing), and now the `Stored` insert arms.
    /// An INSERT that is being REJECTED is the opposite case: all-or-nothing.
    ///
    /// Only ever reached from a GENUINE refusal: a key the tree legitimately
    /// already holds. NULL-bearing PK/UNIQUE keys never enter the undo log
    /// because they are never inserted ([`Self::key_is_null_distinct`]).
    ///
    /// Walked newest-first, one tree write lock at a time (rule 3). Best effort
    /// by design — the caller returns the original refusal, which is the error
    /// the user has to see; a failure to undo must not replace it.
    fn undo_row_index_entries(inserted: &[(&IndexEntry, Vec<u8>, Option<i64>)], row_id: RowId) {
        for (entry, key, dense_int) in inserted.iter().rev() {
            let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
            match entry.index_type {
                ArtIndexType::PrimaryKey | ArtIndexType::Unique => {
                    if let Ok(Some(_)) = index.remove(key) {
                        if let Some(value) = dense_int {
                            index.record_dense_int_delete(*value);
                        }
                    }
                }
                // Multi-value leaves: take back THIS row's id only, never the
                // whole key (another row may legitimately share it).
                ArtIndexType::ForeignKey | ArtIndexType::Manual => {
                    let _ = index.remove_value(key, row_id);
                }
            }
        }
    }

    /// Check primary key constraint before INSERT
    pub fn check_pk_constraint(&self, table: &str, key_values: &[Value]) -> ArtResult<()> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        // Check for NULL values
        for v in key_values {
            if matches!(v, Value::Null) {
                return Err(ArtIndexError::NullPrimaryKey);
            }
        }

        let pk_name = {
            let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
            pk_indexes.get(table).cloned()
        };

        if let Some(pk_name) = pk_name.filter(|n| !Self::is_retired_for_caller(n)) {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = indexes.get(&pk_name) {
                let key = Self::encode_key(key_values);
                let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
                if tree.contains(&key) {
                    return Err(ArtIndexError::DuplicateKey(format!(
                        "Duplicate key value violates PRIMARY KEY constraint \"{}\"",
                        Self::violation_name(entry, &pk_name)
                    )));
                }
            }
        }

        self.stats.constraint_checks.fetch_add(1, Ordering::Relaxed);

        Ok(())
    }

    /// Check unique constraint before INSERT/UPDATE.
    ///
    /// Also checks the PRIMARY KEY index (which is stored separately from
    /// UNIQUE indexes) so that a single call covers both constraint kinds.
    pub fn check_unique_constraints(&self, table: &str, column_values: &HashMap<String, Value>) -> ArtResult<()> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        // Resolve names from the leaf maps first (released before tree locks).
        let pk_name = {
            let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
            pk_indexes.get(table).cloned()
        }
        .filter(|n| !Self::is_retired_for_caller(n));
        let mut unique_names: Vec<String> = {
            let unique_indexes = self.unique_indexes.read().unwrap_or_else(|e| e.into_inner());
            unique_indexes.get(table).cloned().unwrap_or_default()
        };
        unique_names.retain(|n| !Self::is_retired_for_caller(n));

        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());

        // --- Check PK index (stored separately in pk_indexes) ---
        if let Some(pk_name) = pk_name {
            if let Some(entry) = indexes.get(&pk_name) {
                let columns = &entry.columns;
                let mut has_null = false;
                let mut values = Vec::new();

                for col in columns {
                    if let Some(v) = column_values.get(col) {
                        if matches!(v, Value::Null) {
                            has_null = true;
                            break;
                        }
                        values.push(v.clone());
                    }
                }

                if !has_null && values.len() == columns.len() {
                    let key = Self::encode_key(&values);
                    let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
                    if tree.contains(&key) {
                        return Err(ArtIndexError::DuplicateKey(format!(
                            "Duplicate key value violates PRIMARY KEY constraint \"{}\"",
                            Self::violation_name(entry, &pk_name)
                        )));
                    }
                }
            }
        }

        // --- Check UNIQUE indexes (one tree lock at a time) ---
        for unique_name in &unique_names {
            if let Some(entry) = indexes.get(unique_name) {
                // Extract values for this unique constraint's columns
                let columns = &entry.columns;
                let mut has_null = false;
                let mut values = Vec::new();

                match entry.form_key_for_map(column_values) {
                    // A partial or expression index: the row may have no key.
                    FormKey::NoEntry => continue,
                    FormKey::Key(key) => {
                        has_null = key.iter().any(|v| matches!(v, Value::Null));
                        values = key;
                    }
                    FormKey::Plain => {
                        for col in columns {
                            if let Some(v) = column_values.get(col) {
                                if matches!(v, Value::Null) {
                                    has_null = true;
                                    break;
                                }
                                values.push(v.clone());
                            }
                        }
                    }
                }

                // NULL values are allowed in UNIQUE constraints
                if has_null {
                    continue;
                }

                if values.len() == columns.len() {
                    let key = Self::encode_key(&values);
                    let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
                    if tree.contains(&key) {
                        return Err(ArtIndexError::DuplicateKey(format!(
                            "Duplicate key value violates UNIQUE constraint \"{}\"",
                            Self::violation_name(entry, unique_name)
                        )));
                    }
                }
            }
        }

        self.stats.constraint_checks.fetch_add(1, Ordering::Relaxed);

        Ok(())
    }

    /// Tuple-backed PK/UNIQUE constraint check for storage fast paths.
    ///
    /// This avoids building a column-name map for every inserted row when the
    /// values are already available in schema order.
    pub fn check_unique_constraints_tuple(&self, table: &str, schema: &Schema, tuple: &Tuple) -> ArtResult<()> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        // Resolve names from the leaf maps first (released before tree locks).
        let pk_name = {
            let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
            pk_indexes.get(table).cloned()
        }
        .filter(|n| !Self::is_retired_for_caller(n));
        let mut unique_names: Vec<String> = {
            let unique_indexes = self.unique_indexes.read().unwrap_or_else(|e| e.into_inner());
            unique_indexes.get(table).cloned().unwrap_or_default()
        };
        unique_names.retain(|n| !Self::is_retired_for_caller(n));

        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());

        if let Some(pk_name) = pk_name {
            if let Some(entry) = indexes.get(&pk_name) {
                if let Some(values) = Self::entry_values(entry, schema, tuple) {
                    if !values.iter().any(|v| matches!(**v, Value::Null)) {
                        let key = Self::encode_key_from_values(values.iter().map(AsRef::as_ref));
                        let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
                        if tree.contains(&key) {
                            return Err(ArtIndexError::DuplicateKey(format!(
                                "Duplicate key value violates PRIMARY KEY constraint \"{}\"",
                                Self::violation_name(entry, &pk_name)
                            )));
                        }
                    }
                }
            }
        }

        for unique_name in &unique_names {
            if let Some(entry) = indexes.get(unique_name) {
                if let Some(values) = Self::entry_values(entry, schema, tuple) {
                    if values.iter().any(|v| matches!(**v, Value::Null)) {
                        continue;
                    }
                    let key = Self::encode_key_from_values(values.iter().map(AsRef::as_ref));
                    let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
                    if tree.contains(&key) {
                        return Err(ArtIndexError::DuplicateKey(format!(
                            "Duplicate key value violates UNIQUE constraint \"{}\"",
                            Self::violation_name(entry, unique_name)
                        )));
                    }
                }
            }
        }

        self.stats.constraint_checks.fetch_add(1, Ordering::Relaxed);

        Ok(())
    }

    /// Return whether a PK/UNIQUE ART index already contains this key.
    pub fn unique_key_exists(&self, table: &str, columns: &[String], values: &[Value]) -> bool {
        self.unique_key_taken_by_other_row(table, columns, values, None)
    }

    /// Return whether a PK/UNIQUE ART index holds this key for some row OTHER
    /// than `exclude_row_id`.
    ///
    /// This is the UPDATE-shaped question, and it is not the same as
    /// [`Self::unique_key_exists`]: the row being updated is still IN the index
    /// under its own key, so a row can only ever be found colliding with
    /// itself. PostgreSQL compares the index entry's tid against the row being
    /// written and never reports a self-collision — `UPDATE t SET v = v` and
    /// `UPDATE t SET v = 'x'` on a row that already holds `'x'` are legal
    /// there, and so is re-assigning a value the row itself owns after a
    /// NULL round-trip.
    ///
    /// `None` means "no row is excluded" and reduces to plain existence, which
    /// is what INSERT wants and what a caller with no row id must fall back to
    /// — that direction fails CLOSED (it can only reject more, never less).
    ///
    /// # Which index answers
    ///
    /// The index is selected with `column_sets_match` — the SAME
    /// case-insensitive, order-independent set equality
    /// [`Self::find_unique_conflict`] uses for an `ON CONFLICT` arbiter. It used
    /// to be exact `Vec<String>` equality, which is a FAIL-OPEN mismatch: the
    /// callers hand over column names as the CONSTRAINT RECORD spells them
    /// (`TableConstraints.unique_constraints[i].columns`) or as the SCHEMA
    /// spells them, while `entry.columns` is however the index was registered.
    /// A constraint recorded as `UNIQUE ("Email")` against an index registered
    /// on `email` — or a composite recorded `(w, v)` against an index on
    /// `(v, w)` — matched NO index, so the UPDATE probe silently found nothing
    /// to collide with and let the duplicate through.
    ///
    /// When the two orders differ, the probe key is re-encoded in the INDEX's
    /// column order: an ART key is the ordered concatenation of its columns, so
    /// probing `(w, v)` values against a `(v, w)` tree with the caller's order
    /// would look up a key that tree can never contain — matching the index and
    /// then missing on the key is no better than skipping it.
    pub fn unique_key_taken_by_other_row(
        &self,
        table: &str,
        columns: &[String],
        values: &[Value],
        exclude_row_id: Option<RowId>,
    ) -> bool {
        // NULLs are DISTINCT under PK/UNIQUE, so a NULL-bearing key is taken by
        // nobody — the maintenance paths never wrote it into an enforcing tree
        // in the first place (`key_is_null_distinct`), and probing for it would
        // ask a tree for a key it cannot hold. This mirrors the skip that
        // `check_unique_constraints` / `check_unique_constraints_tuple` /
        // `find_unique_conflict` / `backfill_unique_index` already apply.
        //
        // Only PK/UNIQUE indexes are consulted below, so the answer is
        // unconditional here. It is NOT a fail-open: a NULL PRIMARY KEY is
        // rejected by the NOT NULL / `check_pk_constraint` path before any
        // uniqueness question is asked, and `enforce_unique_on_update` raises
        // on a NULL into a PK column before it ever calls this.
        if values.iter().any(|v| matches!(v, Value::Null)) {
            return false;
        }
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        // Encoded once for the overwhelmingly common case (the index's column
        // order is the caller's); a differing order re-encodes per index.
        let key = Self::encode_key(values);

        // Metadata filter first; tree locks taken one at a time.
        indexes.iter().any(|(name, entry)| {
            if Self::is_retired_for_caller(name)
                || entry.table != table
                || entry.form.is_some()
                || !matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique)
                || !Self::column_sets_match(&entry.columns, columns)
            {
                return false;
            }
            // Same SET, different spelling/order: permute the values into the
            // index's own column order before encoding. `columns` and `values`
            // are parallel, and `column_sets_match` already proved every one of
            // `entry.columns` is present in `columns`.
            let reordered: Option<Vec<u8>> = if entry.columns == columns {
                None
            } else {
                let mut ordered: Vec<&Value> = Vec::with_capacity(entry.columns.len());
                for want in &entry.columns {
                    let Some(pos) = columns.iter().position(|c| c.eq_ignore_ascii_case(want)) else {
                        return false;
                    };
                    let Some(v) = values.get(pos) else {
                        return false;
                    };
                    ordered.push(v);
                }
                Some(Self::encode_key_from_values(ordered.into_iter()))
            };
            let probe: &[u8] = reordered.as_deref().unwrap_or(&key);
            let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
            match exclude_row_id {
                // `get_all`, not `get`: a unique tree should hold one
                // row per key, and if it ever holds more, "some OTHER
                // row owns this key" must still come out true.
                Some(excluded) => tree.get_all(probe).into_iter().any(|row_id| row_id != excluded),
                None => tree.contains(probe),
            }
        })
    }

    /// The unique/PK ART index that would reject `column_values`, and the
    /// row_id of the row it collides with.
    ///
    /// `check_unique_constraints` answers *whether* there is a conflict;
    /// `INSERT … ON CONFLICT DO UPDATE` also needs *which row* to update, and
    /// both executor families used to re-derive that themselves from
    /// `schema.columns` — the column-level `unique` flag plus a PRIMARY KEY
    /// fallback. That derivation missed every constraint the flag does not
    /// describe (a composite `UNIQUE (a, b)`, a `CREATE UNIQUE INDEX`) and, in
    /// the text family, could only decode an `Int4`/`Int8` primary key, so an
    /// upsert on a table with a `UUID`/`TEXT` primary key failed with
    /// "could not find existing row". Resolving the conflict against the ART
    /// registry — the structure that actually holds the keys — covers every
    /// spelling by construction.
    ///
    /// # The ARBITER
    ///
    /// `arbiter` is the `ON CONFLICT (<cols>)` conflict target, already
    /// resolved by the planner. When it is `Some`, ONLY the PK/UNIQUE index
    /// over exactly that column set is probed, because that is the only
    /// constraint PostgreSQL lets the statement handle: a collision on any
    /// OTHER constraint is a plain 23505 there, not an upsert. Returning the
    /// first index that happens to trip instead — which is what this did, with
    /// the PRIMARY KEY chained FIRST — turned
    /// `INSERT INTO oc VALUES (1,'z',5) ON CONFLICT (v) DO UPDATE …` (PK
    /// conflict, target `v` clean) into a silent update of a row the statement
    /// never named, and made a row colliding on BOTH the PK and the target
    /// update the PK's row rather than the target's. The caller re-raises the
    /// original unique violation when an arbitrated probe finds nothing, so the
    /// non-target conflict fails CLOSED.
    ///
    /// Matching is case-insensitive and ORDER-INDEPENDENT (a unique constraint
    /// is a SET of columns), matching the planner's own target resolution.
    ///
    /// With no arbiter (`ON CONFLICT DO UPDATE` without a target, and MySQL's
    /// `ON DUPLICATE KEY UPDATE`, which really do mean "any unique constraint")
    /// PRIMARY KEY is probed first — PostgreSQL reports the PK conflict first
    /// too — then the UNIQUE indexes in registration order. NULL-bearing keys
    /// are skipped exactly as the checks do: a NULL never conflicts.
    pub fn find_unique_conflict(
        &self,
        table: &str,
        column_values: &HashMap<String, Value>,
        arbiter: Option<&[String]>,
    ) -> Option<UniqueConflict> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let pk_name = {
            let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
            pk_indexes.get(table).cloned()
        }
        .filter(|n| !Self::is_retired_for_caller(n));
        let mut unique_names: Vec<String> = {
            let unique_indexes = self.unique_indexes.read().unwrap_or_else(|e| e.into_inner());
            unique_indexes.get(table).cloned().unwrap_or_default()
        };
        unique_names.retain(|n| !Self::is_retired_for_caller(n));

        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        for (name, is_primary_key) in pk_name
            .iter()
            .map(|n| (n, true))
            .chain(unique_names.iter().map(|n| (n, false)))
        {
            let Some(entry) = indexes.get(name) else {
                continue;
            };
            if let Some(arbiter) = arbiter {
                // A partial or expression index is never the arbiter a column
                // list names: its key is not those columns' values.
                if entry.form.is_some() || !Self::column_sets_match(&entry.columns, arbiter) {
                    continue;
                }
            }
            let form_key = entry.form_key_for_map(column_values);
            let mut values = Vec::with_capacity(entry.columns.len());
            let mut usable = true;
            match &form_key {
                FormKey::NoEntry => usable = false,
                FormKey::Key(key) => {
                    usable = !key.iter().any(|v| matches!(v, Value::Null));
                    values.extend(key.iter());
                }
                FormKey::Plain => {
                    for column in &entry.columns {
                        match column_values.get(column) {
                            Some(Value::Null) | None => {
                                usable = false;
                                break;
                            }
                            Some(v) => values.push(v),
                        }
                    }
                }
            }
            if !usable || values.len() != entry.columns.len() {
                continue;
            }
            let key = Self::encode_key_from_values(values.into_iter());
            let row_id = {
                let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
                tree.get(&key)
            };
            if let Some(row_id) = row_id {
                return Some(UniqueConflict {
                    index_name: name.clone(),
                    columns: entry.columns.clone(),
                    row_id,
                    is_primary_key,
                });
            }
        }
        None
    }

    /// sprinter 6bc4a4040eb7 (phase B2): every PRIMARY KEY / UNIQUE rule the
    /// registry enforces on `table` — PRIMARY KEY first, then the UNIQUE
    /// indexes in registration order, the order [`Self::check_unique_constraints`]
    /// probes them — with the label a 23505 must print.
    ///
    /// The branch view enforces exactly these rules over a branch's rows
    /// (a branch's rows are in no ART index; main's indexes still name the
    /// rules), so a branch and main agree on WHICH constraints exist and on
    /// how a violation of each reads.
    pub fn enforced_unique_indexes(&self, table: &str) -> Vec<EnforcedUniqueIndex> {
        let names = self.unique_index_names(table);
        if names.is_empty() {
            return Vec::new();
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        names
            .iter()
            .filter_map(|name| {
                indexes
                    .get(name)
                    .filter(|entry| entry.form.is_none())
                    .map(|entry| EnforcedUniqueIndex {
                        index_name: name.clone(),
                        label: Self::violation_name(entry, name).to_string(),
                        columns: entry.columns.clone(),
                        is_primary_key: matches!(entry.index_type, ArtIndexType::PrimaryKey),
                    })
            })
            .collect()
    }

    /// Does `table` have a PRIMARY KEY, UNIQUE constraint or unique index of any form?
    pub fn has_unique_index(&self, table: &str) -> bool {
        !self.unique_index_names(table).is_empty()
    }

    /// sprinter 6bc4a4040eb7 (phase B2): an index of `table` over exactly the
    /// column SET `columns` (case-insensitive, order-independent), with its
    /// columns in INDEX order — PRIMARY KEY / UNIQUE preferred, then any
    /// foreign-key or manual index. `None` when no index covers the set, and
    /// the caller has to scan.
    ///
    /// The branch view's `rows_with_key` takes its main-row candidates from it:
    /// one probe instead of a scan of main.
    pub fn index_covering_columns(&self, table: &str, columns: &[String]) -> Option<(String, Vec<String>)> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let owned_names: Vec<String> = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            table_indexes.get(table)?.clone()
        };
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut best: Option<(u8, &String, &IndexEntry)> = None;
        for name in &owned_names {
            if Self::is_retired_for_caller(name) {
                continue;
            }
            let Some(entry) = indexes.get(name) else {
                continue;
            };
            if entry.table != table || entry.form.is_some() || !Self::column_sets_match(&entry.columns, columns) {
                continue;
            }
            // Spec R5.3: an index still being built answers for none of its rows yet.
            if self.is_index_hidden(name) {
                continue;
            }
            let rank = match entry.index_type {
                ArtIndexType::PrimaryKey => 0,
                ArtIndexType::Unique => 1,
                _ => 2,
            };
            // Ties broken by name so the choice is deterministic.
            let better = match &best {
                None => true,
                Some((best_rank, best_name, _)) => rank < *best_rank || (rank == *best_rank && name < *best_name),
            };
            if better {
                best = Some((rank, name, entry));
            }
        }
        best.map(|(_, name, entry)| (name.clone(), entry.columns.clone()))
    }

    /// [`Self::column_sets_match`] for callers outside the registry (the branch
    /// view keys its per-statement maps on the same set equality).
    pub fn same_column_set(a: &[String], b: &[String]) -> bool {
        Self::column_sets_match(a, b)
    }

    /// Do two column sets describe the same unique rule?
    ///
    /// Case-insensitive and ORDER-INDEPENDENT: a unique constraint is a SET of
    /// columns, so `(v, w)` and `(w, v)` are the same rule (PostgreSQL agrees).
    /// Allocation-free for the overwhelmingly common single-column case and for
    /// any pair of different arities.
    fn column_sets_match(a: &[String], b: &[String]) -> bool {
        if a.len() != b.len() {
            return false;
        }
        if a.len() == 1 {
            return a.first().zip(b.first()).is_some_and(|(x, y)| x.eq_ignore_ascii_case(y));
        }
        // Multi-column: containment BOTH ways, so a list that repeats a column
        // cannot pass as a set it is not equal to (`["a","a"]` vs `["a","b"]`
        // are the same length and one-way-contained). Lists here are constraint
        // column lists — one or two entries in practice — so the quadratic scan
        // is cheaper than allocating to sort.
        a.iter().all(|x| b.iter().any(|y| x.eq_ignore_ascii_case(y)))
            && b.iter().all(|y| a.iter().any(|x| x.eq_ignore_ascii_case(y)))
    }

    /// The names of every PK/UNIQUE index registered for `table`.
    ///
    /// PERF (the reason this exists): the metadata predicates below used to
    /// answer their question by scanning the SINGLE GLOBAL `indexes` map —
    /// O(every index in the database) per call, on paths that run per UPDATE
    /// ROW and per fast-path spec build. `pk_indexes` / `unique_indexes` are
    /// maintained in lock-step with `indexes` by the only four registration
    /// sites (`create_pk_index`, `create_unique_index`, `drop_index`,
    /// `rename_table_indexes`), so resolving through them is exact AND
    /// O(indexes on THIS table).
    ///
    /// Leaf-lock discipline (locking rule #4): the two name maps are cloned and
    /// released here, so the caller can take the `indexes` lock afterwards
    /// without ever holding both. Returns empty — with no allocation — for a
    /// table that has neither, which is the common miss.
    fn unique_index_names(&self, table: &str) -> Vec<String> {
        let resolved = super::ddl_journal::resolve_unique_art_table(table);
        let table = resolved.as_ref();
        let pk_name = {
            let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
            pk_indexes.get(table).cloned()
        }
        .filter(|n| !self.is_index_hidden(n));
        let mut unique_names: Vec<String> = {
            let unique_indexes = self.unique_indexes.read().unwrap_or_else(|e| e.into_inner());
            unique_indexes.get(table).cloned().unwrap_or_default()
        };
        unique_names.retain(|n| !self.is_index_hidden(n));
        if pk_name.is_none() && unique_names.is_empty() {
            return Vec::new();
        }
        let mut names = Vec::with_capacity(unique_names.len() + usize::from(pk_name.is_some()));
        names.extend(pk_name);
        names.extend(unique_names);
        names
    }

    /// Is there already a PK/UNIQUE index on exactly `columns` of `table`?
    ///
    /// Metadata only — no tree lock. Answers "is this column set covered by
    /// ANY unique index", which a user `CREATE UNIQUE INDEX` satisfies. The
    /// constraint registration paths ask the narrower
    /// `Catalog::constraint_owned_unique_index_on` (same equality, but only
    /// indexes WITHOUT a `meta:index:` record count), so a constraint never
    /// rides on an index the user can `DROP INDEX`.
    pub fn has_unique_index_on(&self, table: &str, columns: &[String]) -> bool {
        let names = self.unique_index_names(table);
        if names.is_empty() {
            return false;
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        names
            .iter()
            .filter_map(|name| indexes.get(name))
            .any(|entry| entry.form.is_none() && entry.columns == columns)
    }

    /// Does any PK/UNIQUE index of `table` include `column`?
    ///
    /// The UPDATE fast paths bail on a uniqueness-bearing column so the full
    /// path can run `enforce_unique_on_update`. They used to ask the SCHEMA
    /// (`column.unique`), which is blind to a `CREATE UNIQUE INDEX` and to
    /// `ALTER TABLE … ADD CONSTRAINT … UNIQUE` — so an UPDATE onto a duplicate
    /// value took the fast path and was never checked. Asking the index registry
    /// covers every spelling, including a composite constraint the column merely
    /// participates in.
    pub fn column_in_unique_index(&self, table: &str, column: &str) -> bool {
        let names = self.unique_index_names(table);
        if names.is_empty() {
            return false;
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        names
            .iter()
            .filter_map(|name| indexes.get(name))
            .any(|entry| match &entry.form {
                // A partial or expression UNIQUE index: any column it reads.
                Some(form) => form.referenced_columns().iter().any(|c| c.eq_ignore_ascii_case(column)),
                None => entry.columns.iter().any(|c| c.eq_ignore_ascii_case(column)),
            })
    }

    /// Every column set on `table` that a live PK/UNIQUE ART index enforces.
    ///
    /// The `ON CONFLICT (…)` conflict-target resolver matches against this, so
    /// every spelling that produced an enforcing index — inline `UNIQUE`,
    /// table-level `UNIQUE (…)`, composite, `CREATE UNIQUE INDEX`,
    /// `ALTER TABLE … ADD CONSTRAINT … UNIQUE` — is a valid target, and
    /// anything else raises 42P10 instead of silently upserting on a different
    /// constraint.
    ///
    /// ALLOCATES one `Vec<String>` per matching index, so callers on a per-ROW
    /// path must hoist it to per-STATEMENT (see `enforce_unique_on_update`,
    /// whose two callers now compute it once before their row loop).
    pub fn unique_column_sets(&self, table: &str) -> Vec<Vec<String>> {
        let names = self.unique_index_names(table);
        if names.is_empty() {
            return Vec::new();
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        names
            .iter()
            .filter_map(|name| indexes.get(name))
            // A partial or expression UNIQUE index is not a column set: see
            // `form_unique_check_for_update`.
            .filter(|entry| entry.form.is_none())
            .map(|entry| entry.columns.clone())
            .collect()
    }

    /// The PRIMARY KEY / UNIQUE index over `columns` of each of `tables` that has
    /// one: to ask, row by row, which of them holds a key.
    /// The rows of `table` that hold `values` in `columns`, by a unique index on exactly
    /// these columns in any order. `None`: there is no such index.
    pub(crate) fn rows_with_unique_key(&self, table: &str, columns: &[String], values: &[Value]) -> Option<Vec<RowId>> {
        let names = self.unique_index_names(table);
        let (name, key) = {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            names.into_iter().find_map(|name| {
                let entry = indexes.get(&name)?;
                if entry.form.is_some() || !Self::column_sets_match(&entry.columns, columns) {
                    return None;
                }
                let in_order: Option<Vec<Value>> = entry
                    .columns
                    .iter()
                    .map(|column| {
                        values
                            .get(columns.iter().position(|c| c.eq_ignore_ascii_case(column))?)
                            .cloned()
                    })
                    .collect();
                Some((name, Self::encode_key(&in_order?)))
            })?
        };
        Some(self.index_get_all(&name, &key))
    }

    pub(crate) fn key_across_tables(&self, tables: &[String], columns: &[String]) -> KeyAcrossTables {
        let names: Vec<(String, Vec<String>)> = tables
            .iter()
            .map(|table| (table.clone(), self.unique_index_names(table)))
            .collect();
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut held_in = Vec::with_capacity(tables.len());
        for (table, names) in names {
            let found = names.into_iter().find_map(|name| {
                let entry = indexes.get(&name)?;
                let same = entry.form.is_none() && Self::column_sets_match(&entry.columns, columns);
                same.then(|| (name, entry.clone()))
            });
            if let Some((name, entry)) = found {
                held_in.push((table, name, entry));
            }
        }
        KeyAcrossTables { held_in }
    }

    /// Populate a UNIQUE index from the rows already in the table, REJECTING
    /// the first duplicate.
    ///
    /// The unique twin of [`Self::backfill_manual_index`], and the reason
    /// `CREATE UNIQUE INDEX` / `ALTER TABLE … ADD CONSTRAINT … UNIQUE` can fail
    /// closed on an already-duplicated column instead of registering a
    /// constraint that the existing rows violate. NULL-bearing keys are skipped
    /// (PostgreSQL: NULLs are distinct), matching `check_unique_constraints`.
    pub fn backfill_unique_index(&self, name: &str, schema: &Schema, tuples: &[Tuple]) -> ArtResult<usize> {
        self.note_mutation();
        let entry = {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            indexes
                .get(name)
                .cloned()
                .ok_or_else(|| ArtIndexError::IndexNotFound(name.to_string()))?
        };
        if !matches!(entry.index_type, ArtIndexType::Unique | ArtIndexType::PrimaryKey) {
            return Err(ArtIndexError::Internal(format!(
                "Index '{}' is not a unique index",
                name
            )));
        }

        let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
        let mut inserted = 0usize;
        for tuple in tuples {
            let Some(row_id) = tuple.row_id else {
                return Err(ArtIndexError::Internal(format!(
                    "Cannot backfill index '{}' from tuple without row_id",
                    name
                )));
            };
            let Some(values) = Self::entry_values(&entry, schema, tuple) else {
                continue;
            };
            if values.iter().any(|v| matches!(**v, Value::Null)) {
                continue;
            }
            let key = Self::encode_key_from_values(values.iter().map(AsRef::as_ref));
            if index.contains(&key) {
                return Err(ArtIndexError::DuplicateKey(format!(
                    "Duplicate key value violates UNIQUE constraint \"{}\"",
                    Self::violation_name(&entry, name)
                )));
            }
            index.insert(&key, row_id)?;
            inserted += 1;
        }

        Ok(inserted)
    }

    /// Backfill a unique / primary-key ART index from pre-encoded `(row_id, key_bytes)` pairs
    /// (Wave 5C fast parallel `ALTER TABLE ... ADD PRIMARY KEY` projection path).
    pub fn backfill_unique_index_encoded(&self, name: &str, encoded: &[(u64, Vec<u8>)]) -> ArtResult<usize> {
        self.note_mutation();
        let entry = {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            indexes
                .get(name)
                .cloned()
                .ok_or_else(|| ArtIndexError::IndexNotFound(name.to_string()))?
        };
        if !matches!(entry.index_type, ArtIndexType::Unique | ArtIndexType::PrimaryKey) {
            return Err(ArtIndexError::Internal(format!(
                "Index '{}' is not a unique index",
                name
            )));
        }

        let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
        let mut inserted = 0usize;
        for (row_id, key) in encoded {
            if index.contains(key) {
                return Err(ArtIndexError::DuplicateKey(format!(
                    "Duplicate key value violates UNIQUE constraint \"{}\"",
                    Self::violation_name(&entry, name)
                )));
            }
            index.insert(key, *row_id)?;
            inserted += 1;
        }
        Ok(inserted)
    }

    /// Check foreign key constraint before INSERT/UPDATE
    ///
    /// Deadlock safety: the referenced table's PK tree lock is the ONLY tree
    /// lock this function ever holds, and it is released before the next FK
    /// is checked. Leaf name maps are snapshotted up front and released
    /// before any tree lock is taken.
    pub fn check_fk_constraints(&self, table: &str, column_values: &HashMap<String, Value>) -> ArtResult<()> {
        // Snapshot FK metadata from the leaf maps (released before tree locks).
        let fk_names: Vec<String> = {
            let fk_indexes = self.fk_indexes.read().unwrap_or_else(|e| e.into_inner());
            fk_indexes.get(table).cloned().unwrap_or_default()
        };

        if !fk_names.is_empty() {
            let fk_infos: Vec<ForeignKeyInfo> = {
                let fk_info_map = self.fk_info.read().unwrap_or_else(|e| e.into_inner());
                fk_names
                    .iter()
                    .filter_map(|name| fk_info_map.get(name).map(|rec| rec.info.clone()))
                    .collect()
            };

            for fk_info in &fk_infos {
                // Extract values for FK columns
                let mut values = Vec::new();
                let mut has_null = false;

                for col in &fk_info.columns {
                    if let Some(v) = column_values.get(col) {
                        if matches!(v, Value::Null) {
                            has_null = true;
                            break;
                        }
                        values.push(v.clone());
                    }
                }

                // NULL values in FK columns are allowed (no reference check)
                if has_null {
                    continue;
                }

                // Check if referenced row exists in parent table's PK index
                let ref_table = &fk_info.ref_table;
                let ref_pk_name = {
                    let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
                    pk_indexes.get(ref_table).cloned()
                };

                if let Some(ref_pk_name) = ref_pk_name {
                    let contains = {
                        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
                        indexes.get(&ref_pk_name).map(|entry| {
                            let key = Self::encode_key(&values);
                            let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
                            tree.contains(&key)
                        })
                    };
                    if contains == Some(false) {
                        self.stats.violations_caught.fetch_add(1, Ordering::Relaxed);
                        return Err(ArtIndexError::ForeignKeyViolation(format!(
                            "Key ({:?}) not present in table \"{}\"",
                            values, ref_table
                        )));
                    }
                }
            }
        }

        self.stats.constraint_checks.fetch_add(1, Ordering::Relaxed);

        Ok(())
    }

    // =========================================================================
    // INDEX MAINTENANCE
    // =========================================================================

    /// Update indexes after INSERT
    ///
    /// Takes the global map lock as READ (concurrent across tables) and the
    /// per-tree WRITE locks one at a time (serializes only same-index writers).
    ///
    /// Every index of the table is visited even when one of them refuses its
    /// key; the FIRST error is returned once the loop is done. This used to
    /// `?` out of the loop on the first failure, which made a single bad key
    /// silently unmaintain every index registered AFTER it — the amplifier
    /// that turned a wrong-arguments bug in the `ON CONFLICT DO UPDATE` leg
    /// into "the updated row vanished from `=` lookups": the PRIMARY KEY
    /// index (registered first) rejected an unchanged key as a duplicate and
    /// the UNIQUE index behind it never got its entry back. Partial
    /// maintenance is bad enough on its own; it must not be contagious.
    ///
    /// This is the MAINTENANCE-shaped entry point: it is reached from
    /// `on_update`'s re-insert half and from call sites that have already
    /// written (or staged) the row and only log what comes back — so the row is
    /// a FACT, and taking its entries away would leave a stored row indexed by
    /// nothing. Rolling one back is the transaction's job
    /// (`ArtUndoOp::RemoveInserted`), not this function's.
    ///
    /// The tuple twins (`insert_row_indexes`,
    /// `on_insert_tuple_collect_index_values`) behave EXACTLY like this function
    /// when their caller passes [`RowState::Stored`] — same reason, same rule.
    /// They differ only on [`RowState::NotStored`], where the row is about to be
    /// unwound and all-or-nothing is the only way to keep phantom keys out of
    /// the ART. `RowState` is what separates the two cases; this entry point has
    /// no `NotStored` caller, so it is fixed at the maintenance rule.
    pub fn on_insert(&self, table: &str, row_id: RowId, column_values: &HashMap<String, Value>) -> ArtResult<()> {
        self.on_insert_internal(table, row_id, column_values, None, true, true, false)
    }

    /// [`Self::on_insert`] for a row an earlier process stored, when the indexes
    /// are filled from the table: a key it repeats is not an error in an index
    /// that earlier version read differently (`IndexForm::note_duplicate_rows`).
    pub(crate) fn on_insert_stored(
        &self,
        table: &str,
        row_id: RowId,
        column_values: &HashMap<String, Value>,
    ) -> ArtResult<()> {
        self.on_insert_internal(table, row_id, column_values, None, true, true, true)
    }

    pub(crate) fn on_insert_for_undo(
        &self,
        table: &str,
        row_id: RowId,
        column_values: &HashMap<String, Value>,
    ) -> ArtResult<()> {
        self.on_insert_internal(table, row_id, column_values, None, false, false, false)
    }

    #[allow(clippy::too_many_arguments)]
    fn on_insert_internal(
        &self,
        table: &str,
        row_id: RowId,
        column_values: &HashMap<String, Value>,
        only_indexes: Option<&[String]>,
        resolve_table: bool,
        filter_retired: bool,
        stored: bool,
    ) -> ArtResult<()> {
        if matches!(only_indexes, Some([])) {
            return Ok(());
        }
        let resolved = if resolve_table {
            super::ddl_journal::resolve_private_art_table(table)
        } else {
            std::borrow::Cow::Borrowed(table)
        };
        let table = resolved.as_ref();
        self.note_mutation();
        // W3.4 §3.2: resolve the table's own indexes from the per-table entry
        // list (leaf lock: clone the names, release) instead of scanning the
        // whole `indexes` map.
        let mut names = match only_indexes {
            Some(filter) => filter.to_vec(),
            None => {
                let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
                match table_indexes.get(table) {
                    Some(list) if !list.is_empty() => list.clone(),
                    _ => return Ok(()),
                }
            }
        };
        if filter_retired {
            names.retain(|n| !Self::is_retired_for_caller(n));
        }
        if names.is_empty() {
            return Ok(());
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut first_error: Option<ArtIndexError> = None;

        for name in &names {
            if filter_retired && Self::is_retired_for_caller(name) {
                continue;
            }
            let Some(entry) = indexes.get(name) else {
                continue;
            };

            // Extract values for indexed columns
            let values: Vec<Value> = match entry.form_key_for_map(column_values) {
                // A partial or expression index: the row may have no key.
                FormKey::NoEntry => continue,
                FormKey::Key(key) => key,
                FormKey::Plain => entry
                    .columns
                    .iter()
                    .filter_map(|col| column_values.get(col).cloned())
                    .collect(),
            };

            // NULLs are DISTINCT under PK/UNIQUE (`key_is_null_distinct`):
            // no key is written, so the second NULL row is not a "duplicate".
            // This is the arm `on_update`'s re-insert half comes through, so it
            // also covers `UPDATE … SET v = NULL` onto a column another row has
            // already set to NULL.
            if values.len() == entry.columns.len() && !Self::key_is_null_distinct(entry.index_type, values.iter()) {
                let key = Self::encode_key(&values);
                // Note: Constraint checking should have already been done
                // For non-unique indexes, we allow "duplicates" (same key, different row_id)
                let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
                match entry.index_type {
                    ArtIndexType::PrimaryKey | ArtIndexType::Unique => {
                        // Spec R5.4 (review F3): a restore (or this row's own
                        // re-insert) lifts the row's hold of the key; maintenance
                        // never refuses on one.
                        let _ = entry.settle_hold(name, &key, row_id, HoldRule::Maintain);
                        // Already checked, just insert
                        match index.insert(&key, row_id) {
                            Ok(()) => {
                                if entry.index_type == ArtIndexType::PrimaryKey && values.len() == 1 {
                                    if let Some((value, key_width)) = Self::int_value_width(&values[0]) {
                                        index.record_dense_int_insert(key_width, value);
                                    }
                                }
                            }
                            Err(e) => {
                                let accepted_before = stored
                                    && matches!(e, ArtIndexError::DuplicateKey(_))
                                    && entry.form.as_ref().is_some_and(|form| form.note_duplicate_rows(name));
                                if !accepted_before && first_error.is_none() {
                                    first_error = Some(e);
                                }
                            }
                        }
                    }
                    ArtIndexType::ForeignKey | ArtIndexType::Manual => {
                        // These allow duplicates
                        let _ = index.insert(&key, row_id);
                    }
                }
            }
        }

        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Update indexes after INSERT using an already-materialized tuple.
    ///
    /// [`RowState::Stored`], always: a caller has already `put()` the row (and
    /// appended its logical-WAL record) before it gets here, so a refusal cannot
    /// unmake the row — it can only describe it. The row therefore keeps every
    /// entry it already owns, the indexes after the refusing one are still
    /// maintained, and the refusal comes back as an error the caller reports
    /// through `note_index_maintenance_failure` (ERROR for a stored duplicate).
    /// Undoing here would strip a durable row of its PRIMARY KEY entry.
    ///
    /// # No production caller since sprinter 5a78b8288153
    ///
    /// `StorageEngine::insert_tuple_fast` was the one, and it is now the reason
    /// this entry point is idle: that funnel used to `put()` the row and then
    /// ask the ART to keep up, which is precisely how a duplicate that raced
    /// past the pre-check ended up STORED and merely logged. It now CLAIMS its
    /// keys first through [`Self::reserve_insert_tuple`], so a refusal arrives
    /// before anything is written and becomes the statement's error instead of
    /// an ERROR-level report about a row that is already there.
    ///
    /// Kept as the `Stored` reference shape — it is what an after-the-fact
    /// maintenance caller must use, and the unit tests below pin that contract.
    ///
    /// The funnels that may undo are the `NotStored` ones:
    /// [`Self::reserve_insert_tuple`] and
    /// [`Self::on_insert_tuple_collect_index_values`] — the shapes whose caller
    /// unwinds the row.
    pub fn on_insert_tuple(&self, table: &str, row_id: RowId, schema: &Schema, tuple: &Tuple) -> ArtResult<()> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        self.note_mutation();
        // W3.2: hoist the write-volume census fast-out (one relaxed load for the
        // whole per-index loop). Attributed to the ambient INSERT class scope.
        let wv = crate::write_volume::enabled();
        // W3.4 §3.2: resolve the table's own indexes (leaf lock, cloned+released).
        let mut names = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            match table_indexes.get(table) {
                Some(list) if !list.is_empty() => list.clone(),
                _ => return Ok(()),
            }
        };
        names.retain(|n| !Self::is_retired_for_caller(n));
        if names.is_empty() {
            return Ok(());
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut frag_cache: Vec<(usize, bool, Vec<u8>)> = Vec::new();
        Self::insert_row_indexes(
            &indexes,
            &names,
            row_id,
            schema,
            tuple,
            &mut frag_cache,
            wv,
            RowState::Stored,
            HoldRule::Maintain,
            &mut None,
        )
    }

    /// CLAIM this row's PK/UNIQUE keys before the row is written — the
    /// [`RowState::NotStored`] twin of [`Self::on_insert_tuple`]
    /// (sprinter 5a78b8288153).
    ///
    /// # Why this exists: the tree IS the check
    ///
    /// The autocommit insert funnels used to answer "is this key free?" with a
    /// separate pre-check (`check_unique_constraints_tuple`, a READ lock per
    /// enforcing tree) and only later take the WRITE lock to enter the key.
    /// Between those two the lock is NOT held, so two concurrent INSERTs of the
    /// same UNIQUE value both saw a free key, both wrote their row, and only the
    /// loser's INDEX entry was refused — leaving a REAL DUPLICATE in the table,
    /// visible by scan and by primary key, with one of the two unreachable
    /// through the constraint's own index.
    ///
    /// `ArtIndex::insert` already decides "free or taken" and claims the key in
    /// ONE critical section under the tree's write lock, so making it the
    /// arbiter closes the window with no new lock at all. The caller writes the
    /// row only if this returns `Ok`, and gives the claim back
    /// ([`Self::on_delete_tuple`]) if the write then fails.
    ///
    /// # Lock ordering
    ///
    /// Unchanged from every other maintenance funnel, and that is the point:
    /// `insert_row_indexes` holds ONE tree write lock at a time (it `drop`s each
    /// before touching the next — rule 3), under the `indexes` map READ lock
    /// taken first. A thread therefore never holds two tree locks at once, so no
    /// cycle can form between the several unique trees of one table and no
    /// deterministic acquisition order is even required for safety. The order IS
    /// deterministic anyway — every thread walks the one shared
    /// `table_indexes[table]` list — which additionally rules out two rows
    /// aborting each other: whichever thread claims the first contended tree
    /// goes on to win, and the loser gives back only the entries it took.
    ///
    /// All-or-nothing per row: if a later index refuses, the entries taken by
    /// the earlier ones are removed again before the refusal is returned, so a
    /// rejected row never leaves a phantom key behind.
    pub fn reserve_insert_tuple(&self, table: &str, row_id: RowId, schema: &Schema, tuple: &Tuple) -> ArtResult<()> {
        match self.reserve_insert_tuple_as(table, row_id, schema, tuple, None)? {
            None => Ok(()),
            Some(hold) => Err(ArtIndexError::DuplicateKey(format!(
                "a key of \"{}\" was removed by a transaction that has not ended",
                hold.index
            ))),
        }
    }

    /// Spec R5.4 (review F3): [`Self::reserve_insert_tuple`] by `claimant` (the
    /// claiming transaction; `None` for none), which a key another open transaction
    /// took out does not admit: `Ok(Some(hold))`, with nothing claimed, says which.
    /// The caller waits for the hold's row and claims again
    /// (`StorageEngine::wait_out_key_hold`). A hold of `claimant`'s own (its DELETE,
    /// then its INSERT of the same key) is lifted by the claim.
    pub fn reserve_insert_tuple_as(
        &self,
        table: &str,
        row_id: RowId,
        schema: &Schema,
        tuple: &Tuple,
        claimant: Option<u64>,
    ) -> ArtResult<Option<KeyHold>> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        self.note_mutation();
        let wv = crate::write_volume::enabled();
        let mut names = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            match table_indexes.get(table) {
                Some(list) if !list.is_empty() => list.clone(),
                _ => return Ok(None),
            }
        };
        names.retain(|n| !Self::is_retired_for_caller(n));
        if names.is_empty() {
            return Ok(None);
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut frag_cache: Vec<(usize, bool, Vec<u8>)> = Vec::new();
        let mut held = None;
        let outcome = Self::insert_row_indexes(
            &indexes,
            &names,
            row_id,
            schema,
            tuple,
            &mut frag_cache,
            wv,
            RowState::NotStored,
            HoldRule::Claim(claimant),
            &mut held,
        );
        #[cfg(test)]
        drop(indexes);
        match (outcome, held) {
            (Ok(()), _) => {
                #[cfg(test)]
                count_publication_tests::after_index_insertion(table, row_id);
                Ok(None)
            }
            (Err(_), Some(hold)) => Ok(Some(hold)),
            (Err(refusal), None) => Err(refusal),
        }
    }

    /// Batch pre-commit claim of PK/UNIQUE and non-unique ART entries for `rows`
    /// (`RowState::NotStored`, all-or-nothing), resolving table indexes ONCE per batch
    /// instead of re-acquiring `table_indexes` + `indexes` read locks on every row.
    /// Increments `claimed` for each fully claimed leading row so `Drop` unwinds exact
    /// committed-prefix claims on error.
    pub fn claim_insert_tuples_batch(
        &self,
        table: &str,
        schema: &Schema,
        rows: &[(RowId, Tuple)],
        claimed: &mut usize,
    ) -> ArtResult<Option<KeyHold>> {
        if rows.is_empty() {
            return Ok(None);
        }
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        self.note_mutation();
        let wv = crate::write_volume::enabled();
        let mut names = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            match table_indexes.get(table) {
                Some(list) if !list.is_empty() => list.clone(),
                _ => {
                    *claimed += rows.len();
                    return Ok(None);
                }
            }
        };
        names.retain(|n| !Self::is_retired_for_caller(n));
        if names.is_empty() {
            *claimed += rows.len();
            return Ok(None);
        }

        #[cfg(test)]
        if count_publication_tests::has_insertion_hook(table) {
            for (row_id, tuple) in rows {
                if let Some(hold) = self.reserve_insert_tuple_as(table, *row_id, schema, tuple, None)? {
                    return Ok(Some(hold));
                }
                *claimed += 1;
            }
            return Ok(None);
        }

        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut frag_cache: Vec<(usize, bool, Vec<u8>)> = Vec::new();
        let mut held = None;

        // Fast single-index path (e.g. initial COPY INTO table with only PRIMARY KEY):
        // resolve column indices once and hold the single tree write lock per 4096-row chunk.
        if names.len() == 1 {
            if let Some(only_name) = names.first() {
                if let Some(entry) = indexes.get(only_name) {
                    if entry.form.is_none() {
                        let mut col_indices = Vec::with_capacity(entry.columns.len());
                        let mut all_cols = true;
                        for column in &entry.columns {
                            if let Some(idx) = schema.get_column_index(column) {
                                col_indices.push(idx);
                            } else {
                                all_cols = false;
                                break;
                            }
                        }
                        if all_cols {
                            let enforces = matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique);
                            let mut col_refs: Vec<&Value> = Vec::with_capacity(col_indices.len());
                            for chunk in rows.chunks(4096) {
                                let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
                                for (row_id, tuple) in chunk {
                                    col_refs.clear();
                                    let mut missing = false;
                                    for &idx in &col_indices {
                                        if let Some(v) = tuple.values.get(idx) {
                                            col_refs.push(v);
                                        } else {
                                            missing = true;
                                            break;
                                        }
                                    }
                                    if missing {
                                        *claimed += 1;
                                        continue;
                                    }
                                    if Self::key_is_null_distinct(entry.index_type, col_refs.iter().copied()) {
                                        *claimed += 1;
                                        continue;
                                    }
                                    let key = Self::encode_key_from_values(col_refs.iter().copied());
                                    if wv {
                                        crate::write_volume::add(
                                            crate::write_volume::Category::IndexKey,
                                            (key.len() + 8) as u64,
                                        );
                                    }
                                    if enforces {
                                        if let Err(hold) =
                                            entry.settle_hold(only_name, &key, *row_id, HoldRule::Claim(None))
                                        {
                                            drop(index);
                                            return Ok(Some(hold));
                                        }
                                    }
                                    match index.insert(&key, *row_id) {
                                        Ok(()) => {
                                            if entry.index_type == ArtIndexType::PrimaryKey && col_refs.len() == 1 {
                                                if let Some((value, key_width)) =
                                                    col_refs.first().copied().and_then(Self::int_value_width)
                                                {
                                                    index.record_dense_int_insert(key_width, value);
                                                }
                                            }
                                            *claimed += 1;
                                        }
                                        Err(e) if enforces => {
                                            drop(index);
                                            return Err(Self::rejected_duplicate_error(
                                                Self::violation_name(entry, only_name),
                                                entry.index_type,
                                                &e,
                                            ));
                                        }
                                        Err(_) => {
                                            *claimed += 1;
                                        }
                                    }
                                }
                            }
                            return Ok(None);
                        }
                    }
                }
            }
        }

        for (row_id, tuple) in rows {
            frag_cache.clear();
            let outcome = Self::insert_row_indexes(
                &indexes,
                &names,
                *row_id,
                schema,
                tuple,
                &mut frag_cache,
                wv,
                RowState::NotStored,
                HoldRule::Claim(None),
                &mut held,
            );
            match (outcome, held.take()) {
                (Ok(()), _) => *claimed += 1,
                (Err(_), Some(hold)) => return Ok(Some(hold)),
                (Err(refusal), None) => return Err(refusal),
            }
        }
        Ok(None)
    }

    /// Batch pre-commit claim of plain PK/UNIQUE and non-unique ART entries for
    /// a transaction-owned streaming `COPY`, recording compact rollback entries
    /// `(encoded_key, row_id, dense_int_pk_value)` in `undo_batches` so rollback
    /// releases claimed keys without cloning full tuples or hash maps.
    #[allow(clippy::too_many_arguments)]
    pub fn claim_insert_tuples_batch_for_txn(
        &self,
        table: &str,
        schema: &Schema,
        rows: &[(RowId, Tuple)],
        claimed: &mut usize,
        owner_txn_id: u64,
        undo_batches: &mut Vec<ClaimedIndexBatch>,
    ) -> ArtResult<Option<KeyHold>> {
        if rows.is_empty() {
            return Ok(None);
        }
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        self.note_mutation();
        let wv = crate::write_volume::enabled();
        let mut names = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            match table_indexes.get(table) {
                Some(list) if !list.is_empty() => list.clone(),
                _ => {
                    *claimed += rows.len();
                    return Ok(None);
                }
            }
        };
        names.retain(|n| !Self::is_retired_for_caller(n));
        if names.is_empty() {
            *claimed += rows.len();
            return Ok(None);
        }

        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        #[cfg(test)]
        let mut undo_targets: Vec<(usize, String)> = Vec::with_capacity(names.len());
        let mut resolved_specs: Vec<(usize, &String, &IndexEntry, bool, Vec<usize>)> = Vec::with_capacity(names.len());
        for name in &names {
            let Some(entry) = indexes.get(name) else {
                continue;
            };
            if entry.form.is_some() {
                return Err(ArtIndexError::Internal(format!(
                    "transactional streaming COPY batch claim does not support non-plain index '{name}'"
                )));
            }
            let slot = if let Some(pos) = undo_batches.iter().position(|b| b.index_name == *name) {
                pos
            } else {
                let pos = undo_batches.len();
                undo_batches.push(ClaimedIndexBatch {
                    index_name: name.clone(),
                    entries: Vec::with_capacity(rows.len()),
                });
                pos
            };
            #[cfg(test)]
            undo_targets.push((slot, name.clone()));
            let mut col_indices = Vec::with_capacity(entry.columns.len());
            let mut all_cols = true;
            for column in &entry.columns {
                if let Some(idx) = schema.get_column_index(column) {
                    col_indices.push(idx);
                } else {
                    all_cols = false;
                    break;
                }
            }
            if all_cols {
                let enforces = matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique);
                resolved_specs.push((slot, name, entry, enforces, col_indices));
            }
        }
        if resolved_specs.is_empty() {
            *claimed += rows.len();
            return Ok(None);
        }

        #[cfg(test)]
        if count_publication_tests::has_insertion_hook(table) {
            drop(indexes);
            for (row_id, tuple) in rows {
                if let Some(hold) = self.reserve_insert_tuple_as(table, *row_id, schema, tuple, Some(owner_txn_id))? {
                    return Ok(Some(hold));
                }
                let idx_map = self.indexes.read().unwrap_or_else(|e| e.into_inner());
                for (slot, name) in &undo_targets {
                    let Some(entry) = idx_map.get(name) else {
                        continue;
                    };
                    let mut col_refs = Vec::with_capacity(entry.columns.len());
                    let mut missing = false;
                    for col in &entry.columns {
                        match schema.get_column_index(col).and_then(|i| tuple.values.get(i)) {
                            Some(v) => col_refs.push(v),
                            None => {
                                missing = true;
                                break;
                            }
                        }
                    }
                    if missing || Self::key_is_null_distinct(entry.index_type, col_refs.iter().copied()) {
                        continue;
                    }
                    let key = Self::encode_key_from_values(col_refs.iter().copied());
                    let dense_val = (entry.index_type == ArtIndexType::PrimaryKey && col_refs.len() == 1)
                        .then(|| col_refs.first().copied().and_then(Self::int_value_width).map(|(v, _)| v))
                        .flatten();
                    if let Some(batch) = undo_batches.get_mut(*slot) {
                        batch.entries.push((key, *row_id, dense_val));
                    }
                }
                *claimed += 1;
            }
            return Ok(None);
        }

        // Single-index fast path (e.g. COPY into table with only PRIMARY KEY):
        // hold the single tree write lock per 4,096-row chunk.
        if resolved_specs.len() == 1 {
            if let Some(&(slot, only_name, entry, enforces, ref col_indices)) = resolved_specs.first() {
                let mut col_refs: Vec<&Value> = Vec::with_capacity(col_indices.len());
                for chunk in rows.chunks(4096) {
                    let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
                    for (row_id, tuple) in chunk {
                        col_refs.clear();
                        let mut missing = false;
                        for &idx in col_indices {
                            if let Some(v) = tuple.values.get(idx) {
                                col_refs.push(v);
                            } else {
                                missing = true;
                                break;
                            }
                        }
                        if missing || Self::key_is_null_distinct(entry.index_type, col_refs.iter().copied()) {
                            *claimed += 1;
                            continue;
                        }
                        let key = Self::encode_key_from_values(col_refs.iter().copied());
                        if wv {
                            crate::write_volume::add(crate::write_volume::Category::IndexKey, (key.len() + 8) as u64);
                        }
                        if enforces {
                            if let Err(hold) =
                                entry.settle_hold(only_name, &key, *row_id, HoldRule::Claim(Some(owner_txn_id)))
                            {
                                drop(index);
                                return Ok(Some(hold));
                            }
                        }
                        match index.insert(&key, *row_id) {
                            Ok(()) => {
                                let dense_val = (entry.index_type == ArtIndexType::PrimaryKey && col_refs.len() == 1)
                                    .then(|| {
                                        col_refs.first().copied().and_then(Self::int_value_width).map(|(v, w)| {
                                            index.record_dense_int_insert(w, v);
                                            v
                                        })
                                    })
                                    .flatten();
                                if let Some(batch) = undo_batches.get_mut(slot) {
                                    batch.entries.push((key, *row_id, dense_val));
                                }
                                *claimed += 1;
                            }
                            Err(e) if enforces => {
                                drop(index);
                                return Err(Self::rejected_duplicate_error(
                                    Self::violation_name(entry, only_name),
                                    entry.index_type,
                                    &e,
                                ));
                            }
                            Err(_) => {
                                *claimed += 1;
                            }
                        }
                    }
                }
                return Ok(None);
            }
        }

        // Multi-index path: claim each row across all plain indexes without holding
        // two tree locks simultaneously; unwind partial row claims on hold or refusal.
        let mut col_refs: Vec<&Value> = Vec::new();
        let mut row_pushed: Vec<usize> = Vec::with_capacity(resolved_specs.len());
        for (row_id, tuple) in rows {
            row_pushed.clear();
            for (spec_idx, &(slot, name, entry, enforces, ref col_indices)) in resolved_specs.iter().enumerate() {
                col_refs.clear();
                let mut missing = false;
                for &idx in col_indices {
                    if let Some(v) = tuple.values.get(idx) {
                        col_refs.push(v);
                    } else {
                        missing = true;
                        break;
                    }
                }
                if missing || Self::key_is_null_distinct(entry.index_type, col_refs.iter().copied()) {
                    continue;
                }
                let key = Self::encode_key_from_values(col_refs.iter().copied());
                if wv {
                    crate::write_volume::add(crate::write_volume::Category::IndexKey, (key.len() + 8) as u64);
                }
                let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
                if enforces {
                    if let Err(hold) = entry.settle_hold(name, &key, *row_id, HoldRule::Claim(Some(owner_txn_id))) {
                        drop(index);
                        for prev_idx in row_pushed.iter().rev().copied() {
                            if let Some(&(prev_slot, _, prev_entry, prev_enforces, _)) = resolved_specs.get(prev_idx) {
                                if let Some((pk, prid, pdense)) = undo_batches.get_mut(prev_slot).and_then(|b| b.entries.pop()) {
                                    let mut ptree = prev_entry.tree.write().unwrap_or_else(|e| e.into_inner());
                                    if prev_enforces {
                                        if ptree.get(&pk) == Some(prid) && ptree.remove(&pk).ok().flatten().is_some() {
                                            if let Some(v) = pdense {
                                                ptree.record_dense_int_delete(v);
                                            }
                                        }
                                    } else {
                                        let _ = ptree.remove_value(&pk, prid);
                                    }
                                }
                            }
                        }
                        return Ok(Some(hold));
                    }
                }
                match index.insert(&key, *row_id) {
                    Ok(()) => {
                        let dense_val = (entry.index_type == ArtIndexType::PrimaryKey && col_refs.len() == 1)
                            .then(|| {
                                col_refs.first().copied().and_then(Self::int_value_width).map(|(v, w)| {
                                    index.record_dense_int_insert(w, v);
                                    v
                                })
                            })
                            .flatten();
                        drop(index);
                        if let Some(batch) = undo_batches.get_mut(slot) {
                            batch.entries.push((key, *row_id, dense_val));
                        }
                        row_pushed.push(spec_idx);
                    }
                    Err(e) if enforces => {
                        drop(index);
                        for prev_idx in row_pushed.iter().rev().copied() {
                            if let Some(&(prev_slot, _, prev_entry, prev_enforces, _)) = resolved_specs.get(prev_idx) {
                                if let Some((pk, prid, pdense)) = undo_batches.get_mut(prev_slot).and_then(|b| b.entries.pop()) {
                                    let mut ptree = prev_entry.tree.write().unwrap_or_else(|e| e.into_inner());
                                    if prev_enforces {
                                        if ptree.get(&pk) == Some(prid) && ptree.remove(&pk).ok().flatten().is_some() {
                                            if let Some(v) = pdense {
                                                ptree.record_dense_int_delete(v);
                                            }
                                        }
                                    } else {
                                        let _ = ptree.remove_value(&pk, prid);
                                    }
                                }
                            }
                        }
                        return Err(Self::rejected_duplicate_error(
                            Self::violation_name(entry, name),
                            entry.index_type,
                            &e,
                        ));
                    }
                    Err(_) => {}
                }
            }
            *claimed += 1;
        }
        Ok(None)
    }

    /// Release compact batch-claimed ART entries from transactional streaming `COPY`.
    pub fn release_claimed_keys_batch(&self, batches: &[ClaimedIndexBatch]) {
        if batches.is_empty() {
            return;
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        for batch in batches {
            if batch.entries.is_empty() {
                continue;
            }
            let Some(entry) = indexes.get(&batch.index_name) else {
                continue;
            };
            let unique = matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique);
            for chunk in batch.entries.chunks(4096) {
                let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
                for (key, row_id, dense_val) in chunk {
                    if unique {
                        if index.get(key) == Some(*row_id) && index.remove(key).ok().flatten().is_some() {
                            if let Some(v) = dense_val {
                                index.record_dense_int_delete(*v);
                            }
                        }
                    } else {
                        let _ = index.remove_value(key, *row_id);
                    }
                }
            }
        }
    }
    /// resolving table indexes once per batch.
    pub fn release_insert_tuples_batch(&self, table: &str, schema: &Schema, rows: &[(RowId, Tuple)]) {
        if rows.is_empty() {
            return;
        }
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let mut names = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            match table_indexes.get(table) {
                Some(list) if !list.is_empty() => list.clone(),
                _ => return,
            }
        };
        names.retain(|n| !Self::is_retired_for_caller(n));
        if names.is_empty() {
            return;
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut frag_cache: Vec<(usize, bool, Vec<u8>)> = Vec::new();
        for (row_id, tuple) in rows {
            frag_cache.clear();
            let _ = Self::delete_tuple_indexes(&indexes, &names, *row_id, schema, tuple, &mut frag_cache);
        }
    }

    /// W3.4 §3.2/§3.3: batch INSERT index maintenance for the COPY funnel.
    ///
    /// Resolves the table's complete index set ONCE (one `table_indexes` read +
    /// one `indexes` read for the whole batch) instead of per row, and reuses a
    /// single encode-once fragment cache across the batch's rows. Tree write
    /// locks are still taken one row at a time (rule 3); ART maintenance runs
    /// post-commit, so single-WriteBatch durability is untouched.
    ///
    /// # Every row here is [`RowState::Stored`]
    ///
    /// This runs AFTER the batch has been written, so a refusal cannot unmake
    /// the row it refers to. The row therefore keeps every entry it already owns
    /// — its PRIMARY KEY above all — the refusing index keeps the entry of
    /// whoever claimed that value first (so the next writer of it is still
    /// rejected), the row's remaining indexes are still maintained, and the rest
    /// of the batch is maintained normally: one bad row costs only the one
    /// constraint it collided on. Undoing the row's entries here would strip a
    /// COMMITTED row of its PRIMARY KEY entry, leaving it countable by a scan
    /// and unreachable by `WHERE pk = …`.
    ///
    /// A refusal is not a debug detail: it means the committed batch holds a row
    /// a unique index cannot find. Each one is logged at ERROR with the table,
    /// the row id and the refusing index, and the FIRST one is RETURNED so the
    /// caller can add its own recovery note. The single caller
    /// (`insert_prepared_tuples_fast_batch`) pre-checks PK/UNIQUE for every row
    /// it hands over, so this stays defensive.
    pub fn on_insert_tuples(&self, table: &str, schema: &Schema, rows: &[(RowId, Tuple)]) -> ArtResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        self.note_mutation();
        let wv = crate::write_volume::enabled();
        let mut names = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            match table_indexes.get(table) {
                Some(list) if !list.is_empty() => list.clone(),
                _ => return Ok(()),
            }
        };
        names.retain(|n| !Self::is_retired_for_caller(n));
        if names.is_empty() {
            return Ok(());
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        // One row-scoped fragment cache, cleared per row (fragments are
        // row-specific but the buffer capacity is reused across the batch).
        let mut frag_cache: Vec<(usize, bool, Vec<u8>)> = Vec::new();
        // The batch is already committed, so a refused row is a STORED
        // duplicate: name every one of them (only the first can be returned),
        // and never stop maintaining the rows that follow.
        let mut first_error: Option<ArtIndexError> = None;
        for (row_id, tuple) in rows {
            frag_cache.clear();
            if let Err(e) = Self::insert_row_indexes(
                &indexes,
                &names,
                *row_id,
                schema,
                tuple,
                &mut frag_cache,
                wv,
                RowState::Stored,
                HoldRule::Maintain,
                &mut None,
            ) {
                tracing::error!(
                    "ART index maintenance refused a committed row of table '{}': {} — the row stays in \
                     the heap, so a full scan and an indexed lookup now disagree for it. The ART is \
                     rebuilt from `data:` when the database is next opened, which restores agreement \
                     for a transient failure; a refusal the rebuild meets again — a stored duplicate \
                     above all — does not clear, and persists until one of the rows is explicitly \
                     removed and the index rebuilt.",
                    table,
                    e
                );
                if first_error.is_none() {
                    first_error = Some(e);
                }
            }
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Update indexes after INSERT using an already-materialized tuple and
    /// return only the indexed column values needed to undo the insert.
    ///
    /// The buffered/transactional INSERT twin of [`Self::insert_row_indexes`],
    /// and the ONLY funnel with callers of both kinds — which is why the kind is
    /// a parameter rather than an assumption
    /// (`EmbeddedDatabase::insert_prepared_tuple_in_transaction` passes it from
    /// its own `constraints_prechecked` flag):
    ///
    /// * [`RowState::NotStored`] — the caller turns the refusal into
    ///   `Error::constraint_violation` and the row is never written.
    ///   ALL-OR-NOTHING: the first index that refuses this row's key takes back
    ///   the entries the row already wrote into the indexes before it
    ///   ([`Self::undo_row_index_entries`]), leaves the ones after it untouched,
    ///   and returns the refusal. A key left behind would belong to a row that
    ///   never existed.
    /// * [`RowState::Stored`] — the caller has already validated the batch and
    ///   writes this row whatever comes back, so NOTHING is taken back: every
    ///   entry the row owns stays (its PRIMARY KEY included), the indexes after
    ///   the refusing one are still maintained, and the first refusal is
    ///   returned for the caller to REPORT. Undoing here would leave a row that
    ///   is written and committed with no PRIMARY KEY entry — countable by a
    ///   full scan, unreachable by `WHERE pk = …`, and its key free for the next
    ///   INSERT to claim.
    ///
    /// On `Err` the `indexed_values` map is not returned; a `Stored` caller that
    /// still needs it (for its own rollback bookkeeping) rebuilds it from the
    /// tuple, which is a superset of what this collects.
    pub fn on_insert_tuple_collect_index_values(
        &self,
        table: &str,
        row_id: RowId,
        schema: &Schema,
        tuple: &Tuple,
        row_state: RowState,
    ) -> ArtResult<HashMap<String, Value>> {
        let rule = match row_state {
            RowState::NotStored => HoldRule::Claim(None),
            RowState::Stored => HoldRule::Maintain,
        };
        let mut held = None;
        self.collect_index_values_inner(table, row_id, schema, tuple, row_state, rule, &mut held)
    }

    /// Spec R5.4 (review F3): [`Self::on_insert_tuple_collect_index_values`] by
    /// transaction `claimant`. A `NotStored` row's claim of a key another open
    /// transaction took out is refused all-or-nothing: `Ok(Err(hold))`, nothing
    /// claimed, says which ([`Self::reserve_insert_tuple_as`]).
    pub fn on_insert_tuple_collect_index_values_as(
        &self,
        table: &str,
        row_id: RowId,
        schema: &Schema,
        tuple: &Tuple,
        row_state: RowState,
        claimant: Option<u64>,
    ) -> ArtResult<std::result::Result<HashMap<String, Value>, KeyHold>> {
        let rule = match row_state {
            RowState::NotStored => HoldRule::Claim(claimant),
            RowState::Stored => HoldRule::Maintain,
        };
        let mut held = None;
        let outcome = self.collect_index_values_inner(table, row_id, schema, tuple, row_state, rule, &mut held);
        match (outcome, held) {
            (Ok(values), _) => {
                #[cfg(test)]
                count_publication_tests::after_index_insertion(table, row_id);
                Ok(Ok(values))
            }
            (Err(_), Some(hold)) => Ok(Err(hold)),
            (Err(refusal), None) => Err(refusal),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn collect_index_values_inner(
        &self,
        table: &str,
        row_id: RowId,
        schema: &Schema,
        tuple: &Tuple,
        row_state: RowState,
        hold_rule: HoldRule,
        held: &mut Option<KeyHold>,
    ) -> ArtResult<HashMap<String, Value>> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        self.note_mutation();
        // W3.2: census fast-out for the buffered/txn insert index path.
        let wv = crate::write_volume::enabled();
        // W3.4 §3.2: resolve the table's own indexes (leaf lock, cloned+released).
        let mut names = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            match table_indexes.get(table) {
                Some(list) if !list.is_empty() => list.clone(),
                _ => return Ok(HashMap::new()),
            }
        };
        names.retain(|n| !Self::is_retired_for_caller(n));
        if names.is_empty() {
            return Ok(HashMap::new());
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let multi_index = names.len() > 1;
        let mut frag_cache: Vec<(usize, bool, Vec<u8>)> = Vec::new();
        let mut indexed_values = HashMap::new();
        // The row's own undo log, oldest first (see `undo_row_index_entries`).
        // Filled only on the `NotStored` arm AND only for a multi-index table —
        // with one index there is nothing earlier to give back. Same reasoning as
        // the `insert_row_indexes` twin (sprinter 5a78b8288153).
        let track_undo = row_state == RowState::NotStored && multi_index;
        let mut inserted: Vec<(&IndexEntry, Vec<u8>, Option<i64>)> = Vec::new();
        // `RowState::Stored` reports the FIRST refusal only after the whole row
        // has been maintained.
        let mut first_error: Option<ArtIndexError> = None;

        for name in &names {
            if Self::is_retired_for_caller(name) {
                continue;
            }
            let Some(entry) = indexes.get(name) else {
                continue;
            };

            let mut resolved: Vec<(usize, &Value)> = Vec::with_capacity(entry.columns.len());
            let mut missing = false;
            // A partial or expression index computes its key. The columns it
            // reads go into the returned map, which is what a later removal of
            // this row's entries (a rollback) is given to find the key again.
            let form_key = entry.form_key_for_tuple(schema, tuple);
            if let Some(form) = &entry.form {
                for column in form.referenced_columns() {
                    if let Some(value) = schema.get_column_index(column).and_then(|i| tuple.values.get(i)) {
                        indexed_values.entry(column.clone()).or_insert_with(|| value.clone());
                    }
                }
            }
            match &form_key {
                FormKey::NoEntry => missing = true,
                FormKey::Key(values) => resolved.extend(values.iter().map(|v| (usize::MAX, v))),
                FormKey::Plain => {
                    for column in &entry.columns {
                        let Some(idx) = schema.get_column_index(column) else {
                            missing = true;
                            break;
                        };
                        let Some(value) = tuple.values.get(idx) else {
                            missing = true;
                            break;
                        };
                        indexed_values.entry(column.clone()).or_insert_with(|| value.clone());
                        resolved.push((idx, value));
                    }
                }
            }

            // NULLs are DISTINCT under PK/UNIQUE (`key_is_null_distinct`).
            // The resolved values above are still recorded in `indexed_values`
            // — the caller's undo map describes the ROW, not the tree — but no
            // key is written, so nothing has to be taken back either.
            if !missing
                && resolved.len() == entry.columns.len()
                && !Self::key_is_null_distinct(entry.index_type, resolved.iter().map(|(_, v)| *v))
            {
                let key = if multi_index && matches!(form_key, FormKey::Plain) {
                    Self::encode_key_cached(&mut frag_cache, &resolved)
                } else {
                    Self::encode_key_from_values(resolved.iter().map(|(_, v)| *v))
                };
                // W3.2: one ART entry = encoded key + the u64 row-id payload.
                if wv {
                    crate::write_volume::add(crate::write_volume::Category::IndexKey, (key.len() + 8) as u64);
                }
                let enforces = matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique);
                let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
                if enforces {
                    if let Err(hold) = entry.settle_hold(name, &key, row_id, hold_rule) {
                        drop(index);
                        Self::undo_row_index_entries(&inserted, row_id);
                        let refusal = ArtIndexError::DuplicateKey(format!(
                            "a key of \"{}\" was removed by a transaction that has not ended",
                            Self::violation_name(entry, name)
                        ));
                        *held = Some(hold);
                        return Err(refusal);
                    }
                }
                // `let`-bound so the `&key` borrow ends before the move below.
                let outcome = index.insert(&key, row_id);
                match outcome {
                    Ok(()) => {
                        let mut dense_int = None;
                        if entry.index_type == ArtIndexType::PrimaryKey && entry.columns.len() == 1 {
                            if let Some((value, key_width)) = Self::int_value_width(resolved[0].1) {
                                index.record_dense_int_insert(key_width, value);
                                dense_int = Some(value);
                            }
                        }
                        drop(index);
                        if track_undo {
                            inserted.push((entry, key, dense_int));
                        }
                    }
                    Err(e) => {
                        // Release this tree before walking back over the earlier
                        // ones (one tree write lock at a time).
                        drop(index);
                        if enforces {
                            match row_state {
                                RowState::NotStored => {
                                    Self::undo_row_index_entries(&inserted, row_id);
                                    // sprinter 5a78b8288153: same relabelling as
                                    // the `insert_row_indexes` twin — a rejected
                                    // row must name the constraint it violated.
                                    return Err(Self::rejected_duplicate_error(
                                        Self::violation_name(entry, name),
                                        entry.index_type,
                                        &e,
                                    ));
                                }
                                RowState::Stored => {
                                    // The caller writes this row whatever we
                                    // answer: keep every entry it already owns
                                    // and keep maintaining the rest, then report.
                                    if first_error.is_none() {
                                        first_error = Some(Self::stored_duplicate_error(
                                            Self::violation_name(entry, name),
                                            row_id,
                                            &e,
                                        ));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        match first_error {
            Some(e) => Err(e),
            None => Ok(indexed_values),
        }
    }

    /// Update indexes after DELETE
    ///
    /// Global map lock as READ + per-tree WRITE locks one at a time.
    pub fn on_delete(&self, table: &str, row_id: RowId, column_values: &HashMap<String, Value>) -> ArtResult<()> {
        self.on_delete_inner(table, row_id, column_values, None)
    }

    /// Spec R5.4 (review F3): [`Self::on_delete`] by open transaction `owner`, which
    /// may still roll back: every PRIMARY KEY / UNIQUE key it takes out of row
    /// `row_id` is held for it ([`KeyHold`]) in the same step, until the restore of
    /// its rollback or [`Self::release_holds_of`] at its commit. The key looks
    /// absent to a reader, as before; a writer that claims it waits for `owner`.
    pub fn on_delete_holding(
        &self,
        table: &str,
        row_id: RowId,
        column_values: &HashMap<String, Value>,
        owner: u64,
    ) -> ArtResult<()> {
        self.on_delete_inner(table, row_id, column_values, Some(owner))
    }

    fn on_delete_inner(
        &self,
        table: &str,
        row_id: RowId,
        column_values: &HashMap<String, Value>,
        holder: Option<u64>,
    ) -> ArtResult<()> {
        self.on_delete_internal(table, row_id, column_values, holder, None, true, true)
    }

    pub(crate) fn on_delete_for_undo(
        &self,
        table: &str,
        row_id: RowId,
        column_values: &HashMap<String, Value>,
    ) -> ArtResult<()> {
        self.on_delete_internal(table, row_id, column_values, None, None, false, false)
    }

    #[allow(clippy::too_many_arguments)]
    fn on_delete_internal(
        &self,
        table: &str,
        row_id: RowId,
        column_values: &HashMap<String, Value>,
        holder: Option<u64>,
        only_indexes: Option<&[String]>,
        resolve_table: bool,
        filter_retired: bool,
    ) -> ArtResult<()> {
        if matches!(only_indexes, Some([])) {
            return Ok(());
        }
        let resolved = if resolve_table {
            super::ddl_journal::resolve_private_art_table(table)
        } else {
            std::borrow::Cow::Borrowed(table)
        };
        let table = resolved.as_ref();
        self.note_mutation();
        // W3.4 §3.2: resolve the table's own indexes (leaf lock, cloned+released).
        let mut names = match only_indexes {
            Some(filter) => filter.to_vec(),
            None => {
                let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
                match table_indexes.get(table) {
                    Some(list) if !list.is_empty() => list.clone(),
                    _ => return Ok(()),
                }
            }
        };
        if filter_retired {
            names.retain(|n| !Self::is_retired_for_caller(n));
        }
        if names.is_empty() {
            return Ok(());
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        // Same rule as `on_insert`: visit every index, report the first error
        // afterwards. Bailing mid-loop leaves the indexes AFTER the failing one
        // still holding the deleted row.
        let mut first_error: Option<ArtIndexError> = None;

        for name in &names {
            if filter_retired && Self::is_retired_for_caller(name) {
                continue;
            }
            let Some(entry) = indexes.get(name) else {
                continue;
            };

            let values: Vec<Value> = match entry.form_key_for_map(column_values) {
                // A partial or expression index: the row may have no key.
                FormKey::NoEntry => continue,
                FormKey::Key(key) => key,
                FormKey::Plain => entry
                    .columns
                    .iter()
                    .filter_map(|col| column_values.get(col).cloned())
                    .collect(),
            };

            // A NULL-bearing key was never written to an enforcing tree
            // (`key_is_null_distinct`), so there is nothing to remove — and
            // trying would risk removing an entry this row never owned.
            if values.len() == entry.columns.len() && !Self::key_is_null_distinct(entry.index_type, values.iter()) {
                let key = Self::encode_key(&values);
                let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
                match entry.index_type {
                    ArtIndexType::PrimaryKey | ArtIndexType::Unique => {
                        // Unique indexes: remove only when this row_id still owns the key.
                        if index.get(&key) != Some(row_id) {
                            continue;
                        }
                        match index.remove(&key) {
                            Ok(previous) => {
                                if let (Some(owner), Some(previous_row)) = (holder, previous) {
                                    if previous_row == row_id {
                                        entry.hold(key.clone(), owner, row_id);
                                    }
                                }
                                if previous.is_some()
                                    && entry.index_type == ArtIndexType::PrimaryKey
                                    && values.len() == 1
                                {
                                    if let Some((value, _)) = Self::int_value_width(&values[0]) {
                                        index.record_dense_int_delete(value);
                                    }
                                }
                            }
                            Err(e) => {
                                if first_error.is_none() {
                                    first_error = Some(e);
                                }
                            }
                        }
                    }
                    ArtIndexType::ForeignKey | ArtIndexType::Manual => {
                        // Non-unique indexes: remove only the specific row_id
                        let _ = index.remove_value(&key, row_id);
                    }
                }
            }
        }

        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Stage one live-replicated row's index memberships, preserving its row ID.
    /// Duplicate delivery is a no-op for memberships already owned by this row;
    /// a different PK/UNIQUE owner is refused before the durable row is changed.
    /// Missing memberships are repaired without rebuilding any table's indexes.
    pub(crate) fn stage_replicated_row(
        &self,
        table: &str,
        row_id: RowId,
        schema: &Schema,
        old: Option<&Tuple>,
        new: Option<&Tuple>,
    ) -> ArtResult<ReplicatedIndexChange> {
        self.note_mutation();
        let names = self
            .table_indexes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(table)
            .cloned()
            .unwrap_or_default();
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut changes = ReplicatedIndexChange { undo: Vec::new() };
        let result = (|| {
            for name in names {
                let entry = indexes
                    .get(&name)
                    .ok_or_else(|| ArtIndexError::IndexNotFound(name.clone()))?;
                let encode = |tuple: Option<&Tuple>| -> ArtResult<Option<(Vec<u8>, Option<(i64, usize)>)>> {
                    let Some(tuple) = tuple else {
                        return Ok(None);
                    };
                    match entry.form_key_for_tuple(schema, tuple) {
                        FormKey::Plain => {}
                        // A partial or expression index: the row may have no key.
                        FormKey::NoEntry => return Ok(None),
                        FormKey::Key(values) => {
                            if Self::key_is_null_distinct(entry.index_type, values.iter()) {
                                return Ok(None);
                            }
                            return Ok(Some((Self::encode_key_from_values(values.iter()), None)));
                        }
                    }
                    let values: Vec<&Value> = entry
                        .columns
                        .iter()
                        .map(|column| {
                            schema
                                .get_column_index(column)
                                .and_then(|i| tuple.values.get(i))
                                .ok_or_else(|| ArtIndexError::Internal(format!("missing replay index column {column}")))
                        })
                        .collect::<ArtResult<_>>()?;
                    if Self::key_is_null_distinct(entry.index_type, values.iter().copied()) {
                        return Ok(None);
                    }
                    let dense = match (entry.index_type == ArtIndexType::PrimaryKey, values.as_slice()) {
                        (true, [only]) => Self::int_value_width(only),
                        _ => None,
                    };
                    Ok(Some((Self::encode_key_from_values(values.into_iter()), dense)))
                };
                let old_key = encode(old)?;
                let new_key = encode(new)?;
                let unique = matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique);
                let mut tree = entry.tree.write().unwrap_or_else(|e| e.into_inner());
                // Check both keys while holding this tree's write lock. In
                // particular, never remove an old unique key owned by someone else.
                for (key, _) in old_key.iter().chain(new_key.iter()) {
                    if unique && tree.get(key).is_some_and(|owner| owner != row_id) {
                        return Err(ArtIndexError::DuplicateKey(format!(
                            "live replication index {name} key belongs to a different row"
                        )));
                    }
                }
                if old_key.as_ref().map(|(key, _)| key) != new_key.as_ref().map(|(key, _)| key) {
                    if let Some((key, dense_int)) = old_key {
                        let removed = if unique {
                            tree.remove(&key)?.is_some()
                        } else {
                            tree.remove_value(&key, row_id)?
                        };
                        if removed {
                            if let Some((value, _)) = dense_int {
                                tree.record_dense_int_delete(value);
                            }
                            changes.undo.push(ReplicatedIndexUndo {
                                tree: Arc::clone(&entry.tree),
                                key,
                                row_id,
                                unique,
                                dense_int,
                                restore: true,
                            });
                        }
                    }
                }
                if let Some((key, dense_int)) = new_key {
                    let present = if unique {
                        tree.get(&key) == Some(row_id)
                    } else {
                        tree.get_all(&key).contains(&row_id)
                    };
                    if !present {
                        tree.insert(&key, row_id)?;
                        if let Some((value, width)) = dense_int {
                            tree.record_dense_int_insert(width, value);
                        }
                        changes.undo.push(ReplicatedIndexUndo {
                            tree: Arc::clone(&entry.tree),
                            key,
                            row_id,
                            unique,
                            dense_int,
                            restore: false,
                        });
                    }
                }
            }
            Ok(())
        })();
        if let Err(error) = result {
            if let Err(rollback) = changes.rollback() {
                return Err(ArtIndexError::Internal(format!(
                    "{error}; index rollback failed: {rollback}"
                )));
            }
            return Err(error);
        }
        Ok(changes)
    }

    fn delete_tuple_indexes(
        indexes: &HashMap<String, IndexEntry>,
        names: &[String],
        row_id: RowId,
        schema: &Schema,
        tuple: &Tuple,
        frag_cache: &mut Vec<(usize, bool, Vec<u8>)>,
    ) -> ArtResult<()> {
        let multi_index = names.len() > 1;
        let mut first_error: Option<ArtIndexError> = None;

        for name in names {
            if Self::is_retired_for_caller(name) {
                continue;
            }
            let Some(entry) = indexes.get(name) else {
                continue;
            };

            let form_key = entry.form_key_for_tuple(schema, tuple);
            let mut resolved: Vec<(usize, &Value)> = Vec::with_capacity(entry.columns.len());
            let mut missing = false;
            match &form_key {
                FormKey::NoEntry => continue,
                FormKey::Key(values) => resolved.extend(values.iter().map(|v| (usize::MAX, v))),
                FormKey::Plain => {
                    for column in &entry.columns {
                        let Some(sidx) = schema.get_column_index(column) else {
                            missing = true;
                            break;
                        };
                        let Some(v) = tuple.values.get(sidx) else {
                            missing = true;
                            break;
                        };
                        resolved.push((sidx, v));
                    }
                }
            }
            if missing {
                continue;
            }
            // Symmetric with the insert twin: a NULL-bearing PK/UNIQUE key was
            // never written, so it must not be removed (`key_is_null_distinct`).
            if Self::key_is_null_distinct(entry.index_type, resolved.iter().map(|(_, v)| *v)) {
                continue;
            }

            let key = if multi_index && matches!(form_key, FormKey::Plain) {
                Self::encode_key_cached(frag_cache, &resolved)
            } else {
                Self::encode_key_from_values(resolved.iter().map(|(_, v)| *v))
            };
            let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
            match entry.index_type {
                ArtIndexType::PrimaryKey | ArtIndexType::Unique => {
                    if index.get(&key) != Some(row_id) {
                        continue;
                    }
                    match index.remove(&key) {
                        Ok(previous) => {
                            if previous.is_some()
                                && entry.index_type == ArtIndexType::PrimaryKey
                                && entry.columns.len() == 1
                            {
                                if let Some((value, _)) = resolved.first().and_then(|(_, v)| Self::int_value_width(v)) {
                                    index.record_dense_int_delete(value);
                                }
                            }
                        }
                        Err(e) => {
                            if first_error.is_none() {
                                first_error = Some(e);
                            }
                        }
                    }
                }
                ArtIndexType::ForeignKey | ArtIndexType::Manual => {
                    let _ = index.remove_value(&key, row_id);
                }
            }
        }

        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Update indexes after DELETE using the already-materialized tuple.
    pub fn on_delete_tuple(&self, table: &str, row_id: RowId, schema: &Schema, tuple: &Tuple) -> ArtResult<()> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        self.note_mutation();
        // W3.4 §3.2: resolve the table's own indexes (leaf lock, cloned+released).
        let mut names = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            match table_indexes.get(table) {
                Some(list) if !list.is_empty() => list.clone(),
                _ => return Ok(()),
            }
        };
        names.retain(|n| !Self::is_retired_for_caller(n));
        if names.is_empty() {
            return Ok(());
        }
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut frag_cache: Vec<(usize, bool, Vec<u8>)> = Vec::new();
        Self::delete_tuple_indexes(&indexes, &names, row_id, schema, tuple, &mut frag_cache)
    }

    /// Selective in-place index update (PostgreSQL HOT-inspired): only inspects,
    /// locks, removes/holds, and re-inserts the specific indexes whose key or
    /// partial predicate actually changed between `pre_image` and `updated`.
    /// Unchanged indexes (such as the PRIMARY KEY during a balance update) are
    /// untouched, avoiding phantom PK removal census entries.
    pub fn on_update_holding(
        &self,
        table: &str,
        row_id: RowId,
        schema: &Schema,
        pre_image: &Tuple,
        updated: &Tuple,
        owner_txn_id: u64,
    ) -> ArtResult<UpdateIndexOutcome> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let mut outcome = UpdateIndexOutcome::default();
        let mut names = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            match table_indexes.get(table) {
                Some(list) if !list.is_empty() => list.clone(),
                _ => return Ok(outcome),
            }
        };
        names.retain(|n| !Self::is_retired_for_caller(n));
        if names.is_empty() {
            return Ok(outcome);
        }
        self.note_mutation();
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut first_error: Option<ArtIndexError> = None;

        for name in &names {
            if Self::is_retired_for_caller(name) {
                continue;
            }
            let Some(entry) = indexes.get(name) else {
                continue;
            };
            let ref_cols = entry
                .form
                .as_ref()
                .map_or(entry.columns.as_slice(), |f| f.referenced_columns());
            let col_changed = ref_cols.iter().any(|col_name| {
                let Some(idx) = schema.get_column_index(col_name) else {
                    return true;
                };
                pre_image.values.get(idx) != updated.values.get(idx)
            });
            if !col_changed {
                continue;
            }

            let old_key = Self::entry_row_key(entry, schema, pre_image);
            let new_key = Self::entry_row_key(entry, schema, updated);
            if old_key == new_key {
                continue;
            }

            for col_name in ref_cols {
                if let Some(idx) = schema.get_column_index(col_name) {
                    if let Some(val) = pre_image.values.get(idx) {
                        outcome
                            .old_values
                            .entry(col_name.clone())
                            .or_insert_with(|| val.clone());
                    }
                    if let Some(val) = updated.values.get(idx) {
                        outcome
                            .new_values
                            .entry(col_name.clone())
                            .or_insert_with(|| val.clone());
                    }
                }
            }
            outcome.touched_indexes.push(name.clone());

            let enforces = matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique);
            let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());

            if let Some(ref k) = old_key {
                match entry.index_type {
                    ArtIndexType::PrimaryKey | ArtIndexType::Unique => match index.remove(k) {
                        Ok(previous) => {
                            if previous == Some(row_id) {
                                entry.hold(k.clone(), owner_txn_id, row_id);
                                outcome.took_hold = true;
                            }
                            if previous.is_some() && entry.index_type == ArtIndexType::PrimaryKey {
                                outcome.pk_removed = true;
                                if let Some((value, _)) = Self::entry_dense_int(entry, schema, pre_image) {
                                    index.record_dense_int_delete(value);
                                }
                            }
                        }
                        Err(e) => {
                            if first_error.is_none() {
                                first_error = Some(e);
                            }
                        }
                    },
                    ArtIndexType::ForeignKey | ArtIndexType::Manual => {
                        let _ = index.remove_value(k, row_id);
                    }
                }
            }

            if let Some(k) = new_key {
                if enforces {
                    let _ = entry.settle_hold(name, &k, row_id, HoldRule::Maintain);
                }
                match index.insert(&k, row_id) {
                    Ok(()) => {
                        if entry.index_type == ArtIndexType::PrimaryKey {
                            if let Some((value, key_width)) = Self::entry_dense_int(entry, schema, updated) {
                                index.record_dense_int_insert(key_width, value);
                            }
                        }
                    }
                    Err(e) if enforces => {
                        if first_error.is_none() {
                            first_error = Some(Self::stored_duplicate_error(
                                Self::violation_name(entry, name),
                                row_id,
                                &e,
                            ));
                        }
                    }
                    Err(e) => {
                        if first_error.is_none() {
                            first_error = Some(e);
                        }
                    }
                }
            }
        }

        match first_error {
            Some(e) => Err(e),
            None => Ok(outcome),
        }
    }

    /// Returns `true` when every multi-column or single-column unique constraint index
    /// set in `specs` has a corresponding live, non-retired enforcing (`PrimaryKey | Unique`)
    /// plain-column ART index on `table`.
    pub fn all_unique_specs_enforced_by_art(&self, table: &str, schema: &Schema, specs: &[Vec<usize>]) -> bool {
        if specs.is_empty() {
            return true;
        }
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let names = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            match table_indexes.get(table) {
                Some(list) if !list.is_empty() => list.clone(),
                _ => return false,
            }
        };
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        specs.iter().all(|spec| {
            names.iter().any(|name| {
                if Self::is_retired_for_caller(name) {
                    return false;
                }
                let Some(entry) = indexes.get(name) else {
                    return false;
                };
                if entry.form.is_some()
                    || !matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique)
                    || entry.columns.len() != spec.len()
                {
                    return false;
                }
                entry
                    .columns
                    .iter()
                    .zip(spec.iter())
                    .all(|(col_name, &idx)| schema.get_column_index(col_name) == Some(idx))
            })
        })
    }

    /// Delete `(row_id, column_values)` only from `only_indexes` (selective rollback).
    pub fn on_delete_named_indexes(
        &self,
        table: &str,
        row_id: RowId,
        column_values: &HashMap<String, Value>,
        only_indexes: &[String],
    ) -> ArtResult<()> {
        self.on_delete_internal(table, row_id, column_values, None, Some(only_indexes), true, true)
    }

    pub(crate) fn on_delete_named_indexes_for_undo(
        &self,
        table: &str,
        row_id: RowId,
        column_values: &HashMap<String, Value>,
        only_indexes: &[String],
    ) -> ArtResult<()> {
        self.on_delete_internal(table, row_id, column_values, None, Some(only_indexes), false, false)
    }

    /// Insert `(row_id, column_values)` only into `only_indexes` (selective rollback).
    pub fn on_insert_named_indexes(
        &self,
        table: &str,
        row_id: RowId,
        column_values: &HashMap<String, Value>,
        only_indexes: &[String],
    ) -> ArtResult<()> {
        self.on_insert_internal(table, row_id, column_values, Some(only_indexes), true, true, false)
    }

    pub(crate) fn on_insert_named_indexes_for_undo(
        &self,
        table: &str,
        row_id: RowId,
        column_values: &HashMap<String, Value>,
        only_indexes: &[String],
    ) -> ArtResult<()> {
        self.on_insert_internal(table, row_id, column_values, Some(only_indexes), false, false, false)
    }

    /// Remove one single-column primary-key entry when the caller already has
    /// the encoded PK key. This avoids fetching/deserializing the old row for
    /// PK-only DELETE fast paths.
    pub fn remove_single_pk_key(&self, table: &str, key: &[u8], row_id: RowId, pk_value: &Value) -> ArtResult<bool> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        self.note_mutation();
        let pk_name = {
            let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
            match pk_indexes.get(table) {
                Some(name) => name.clone(),
                None => return Ok(false),
            }
        };

        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = indexes.get(&pk_name) else {
            return Ok(false);
        };
        if !matches!(entry.index_type, ArtIndexType::PrimaryKey) || entry.columns.len() != 1 {
            return Ok(false);
        }

        let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());
        if index.get(key) != Some(row_id) {
            return Ok(false);
        }

        let removed = index.remove(key)?.is_some();
        if removed {
            if let Some((value, _)) = Self::int_value_width(pk_value) {
                index.record_dense_int_delete(value);
            }
        }
        Ok(removed)
    }

    /// Update indexes after UPDATE
    ///
    /// The insert half runs even when the delete half reported a problem, for
    /// the same reason `on_insert` visits every index: half-maintained is bad,
    /// and skipping the re-insert would leave the row indexed by NOTHING. The
    /// first error of the two is returned once both have run.
    pub fn on_update(
        &self,
        table: &str,
        row_id: RowId,
        old_values: &HashMap<String, Value>,
        new_values: &HashMap<String, Value>,
    ) -> ArtResult<()> {
        // Remove old index entries and add new ones
        let deleted = self.on_delete(table, row_id, old_values);
        let inserted = self.on_insert(table, row_id, new_values);
        deleted.and(inserted)
    }

    /// Update only the ART indexes whose referenced columns or entry keys changed
    /// between `pre_image` and `updated`, avoiding per-row `HashMap` allocations
    /// and untouched PRIMARY KEY / secondary tree write-locks. Rolls back all
    /// prior index mutations in reverse if any enforcing index fails.
    pub fn on_update_tuples(
        &self,
        table: &str,
        row_id: RowId,
        schema: &Schema,
        pre_image: &Tuple,
        updated: &Tuple,
    ) -> ArtResult<()> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let mut names = {
            let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
            match table_indexes.get(table) {
                Some(list) if !list.is_empty() => list.clone(),
                _ => return Ok(()),
            }
        };
        names.retain(|n| !Self::is_retired_for_caller(n));
        if names.is_empty() {
            return Ok(());
        }
        self.note_mutation();
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut applied: Vec<(&str, Option<Vec<u8>>, Option<Vec<u8>>)> = Vec::new();

        for name in &names {
            if Self::is_retired_for_caller(name) {
                continue;
            }
            let Some(entry) = indexes.get(name) else {
                continue;
            };
            let ref_cols = entry
                .form
                .as_ref()
                .map_or(entry.columns.as_slice(), |f| f.referenced_columns());
            let col_changed = ref_cols.iter().any(|col_name| {
                let Some(idx) = schema.get_column_index(col_name) else {
                    return true;
                };
                pre_image.values.get(idx) != updated.values.get(idx)
            });
            if !col_changed {
                continue;
            }
            let old_key = Self::entry_row_key(entry, schema, pre_image);
            let new_key = Self::entry_row_key(entry, schema, updated);
            if old_key == new_key {
                continue;
            }

            let enforces = matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique);
            let mut index = entry.tree.write().unwrap_or_else(|e| e.into_inner());

            if let Some(ref k) = old_key {
                match entry.index_type {
                    ArtIndexType::PrimaryKey | ArtIndexType::Unique => {
                        if let Ok(previous) = index.remove(k) {
                            if previous.is_some() && entry.index_type == ArtIndexType::PrimaryKey {
                                if let Some((value, _)) = Self::entry_dense_int(entry, schema, pre_image) {
                                    index.record_dense_int_delete(value);
                                }
                            }
                        }
                    }
                    ArtIndexType::ForeignKey | ArtIndexType::Manual => {
                        let _ = index.remove_value(k, row_id);
                    }
                }
            }

            if let Some(ref k) = new_key {
                if enforces {
                    let _ = entry.settle_hold(name, k, row_id, HoldRule::Maintain);
                }
                match index.insert(k, row_id) {
                    Ok(()) => {
                        if entry.index_type == ArtIndexType::PrimaryKey {
                            if let Some((value, key_width)) = Self::entry_dense_int(entry, schema, updated) {
                                index.record_dense_int_insert(key_width, value);
                            }
                        }
                    }
                    Err(e) => {
                        if let Some(ref ok) = old_key {
                            let _ = index.insert(ok, row_id);
                            if entry.index_type == ArtIndexType::PrimaryKey {
                                if let Some((value, key_width)) = Self::entry_dense_int(entry, schema, pre_image) {
                                    index.record_dense_int_insert(key_width, value);
                                }
                            }
                        }
                        drop(index);
                        for (prev_name, prev_old, prev_new) in applied.into_iter().rev() {
                            let Some(prev_entry) = indexes.get(prev_name) else {
                                continue;
                            };
                            let mut prev_idx = prev_entry.tree.write().unwrap_or_else(|e| e.into_inner());
                            if let Some(ref nk) = prev_new {
                                match prev_entry.index_type {
                                    ArtIndexType::PrimaryKey | ArtIndexType::Unique => {
                                        if let Ok(prev) = prev_idx.remove(nk) {
                                            if prev.is_some() && prev_entry.index_type == ArtIndexType::PrimaryKey {
                                                if let Some((value, _)) =
                                                    Self::entry_dense_int(prev_entry, schema, updated)
                                                {
                                                    prev_idx.record_dense_int_delete(value);
                                                }
                                            }
                                        }
                                    }
                                    ArtIndexType::ForeignKey | ArtIndexType::Manual => {
                                        let _ = prev_idx.remove_value(nk, row_id);
                                    }
                                }
                            }
                            if let Some(ref ok) = prev_old {
                                let _ = prev_idx.insert(ok, row_id);
                                if prev_entry.index_type == ArtIndexType::PrimaryKey {
                                    if let Some((value, key_width)) =
                                        Self::entry_dense_int(prev_entry, schema, pre_image)
                                    {
                                        prev_idx.record_dense_int_insert(key_width, value);
                                    }
                                }
                            }
                        }
                        return Err(if enforces {
                            Self::stored_duplicate_error(Self::violation_name(entry, name), row_id, &e)
                        } else {
                            e
                        });
                    }
                }
            }

            applied.push((name.as_str(), old_key, new_key));
        }

        Ok(())
    }

    /// Spec R5.4 (review F3): `owner` ended with its commit: the keys it took out are
    /// free now. Run before its row locks go, so a writer that waited for one of its
    /// rows finds the key free, not held.
    pub fn release_holds_of(&self, owner: u64) {
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        for entry in indexes.values() {
            if entry.hold_count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let _tree = entry.tree.write().unwrap_or_else(|e| e.into_inner());
            let mut holds = entry.holds.lock();
            let before = holds.len();
            holds.retain(|_, (holder, _)| *holder != owner);
            let released = before - holds.len();
            if released > 0 {
                entry.hold_count.fetch_sub(released, Ordering::AcqRel);
            }
        }
    }

    /// Spec R5.4 (review F3): lift `hold` if it is still there, unchanged: its owner
    /// ended without lifting it (its row lock is free, or another's). A committed
    /// removal leaves the key free; a rolled-back one has restored it.
    pub fn clear_stale_hold(&self, hold: &KeyHold) {
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = indexes.get(&hold.index) else {
            return;
        };
        let _tree = entry.tree.write().unwrap_or_else(|e| e.into_inner());
        let mut holds = entry.holds.lock();
        if holds.get(&hold.key) == Some(&(hold.owner, hold.row_id)) {
            holds.remove(&hold.key);
            entry.hold_count.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Spec R5.4 (review F3): the hold of `table`'s PRIMARY KEY `key`, if an open
    /// transaction took it out: the row a writer of that key must wait for.
    pub fn pk_hold(&self, table: &str, key: &[u8]) -> Option<KeyHold> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let name = self
            .pk_indexes_read()
            .get(table)
            .cloned()
            .filter(|n| !Self::is_retired_for_caller(n))?;
        let indexes = self.indexes_read();
        let entry = indexes.get(&name)?;
        if entry.hold_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        let _tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
        let (owner, row_id) = *entry.holds.lock().get(key)?;
        Some(KeyHold {
            index: name,
            key: key.to_vec(),
            owner,
            row_id,
        })
    }

    /// Spec R5.4 (review F3): a hold, by a transaction other than `except`, of a key
    /// this row would take on the PRIMARY KEY / UNIQUE indexes `arbiter` names (all
    /// of them with no arbiter). An `ON CONFLICT` statement waits it out before it
    /// decides between its insert and its update. NULL-bearing keys are skipped.
    pub fn held_key_for(
        &self,
        table: &str,
        column_values: &HashMap<String, Value>,
        arbiter: Option<&[String]>,
        except: u64,
    ) -> Option<KeyHold> {
        let names = self.unique_index_names(table);
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        for name in &names {
            if Self::is_retired_for_caller(name) {
                continue;
            }
            let Some(entry) = indexes.get(name) else {
                continue;
            };
            if entry.hold_count.load(Ordering::Acquire) == 0 {
                continue;
            }
            if let Some(arbiter) = arbiter {
                if entry.form.is_some() || !Self::column_sets_match(&entry.columns, arbiter) {
                    continue;
                }
            }
            let form_key = entry.form_key_for_map(column_values);
            let mut values = Vec::with_capacity(entry.columns.len());
            match &form_key {
                FormKey::NoEntry => continue,
                FormKey::Key(key) => {
                    if key.iter().any(|v| matches!(v, Value::Null)) {
                        continue;
                    }
                    values.extend(key.iter());
                }
                FormKey::Plain => {
                    for column in &entry.columns {
                        match column_values.get(column) {
                            Some(Value::Null) | None => break,
                            Some(v) => values.push(v),
                        }
                    }
                }
            }
            if values.len() != entry.columns.len() {
                continue;
            }
            let key = Self::encode_key_from_values(values.into_iter());
            let _tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
            if let Some(&(owner, row_id)) = entry.holds.lock().get(&key) {
                if owner != except {
                    return Some(KeyHold {
                        index: name.clone(),
                        key,
                        owner,
                        row_id,
                    });
                }
            }
        }
        None
    }

    /// Return true if a tuple update changes any column covered by an ART index.
    ///
    /// Most OLTP updates mutate payload columns while the PK/unique/manual index
    /// columns stay unchanged. In that case callers can skip the expensive
    /// delete+insert index maintenance path entirely.
    pub fn tuple_update_affects_indexes(
        &self,
        table: &str,
        schema: &Schema,
        old_tuple: &Tuple,
        new_tuple: &Tuple,
    ) -> bool {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        // Metadata-only check: no tree locks needed.
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());

        for (name, entry) in indexes.iter() {
            if entry.table != table || Self::is_retired_for_caller(name) {
                continue;
            }

            let columns = match &entry.form {
                Some(form) => form.referenced_columns(),
                None => entry.columns.as_slice(),
            };
            for column_name in columns {
                let Some(idx) = schema.get_column_index(column_name) else {
                    return true;
                };
                if old_tuple.values.get(idx) != new_tuple.values.get(idx) {
                    return true;
                }
            }
        }

        false
    }

    /// Return true when any provided column participates in an ART index for
    /// this table. Fast UPDATE paths use this statement-level hint to avoid a
    /// per-row old/new tuple comparison for payload-only updates.
    pub fn columns_affect_indexes(&self, table: &str, column_names: &[String]) -> bool {
        if column_names.is_empty() {
            return false;
        }
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();

        // Metadata-only check: no tree locks needed.
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        for (name, entry) in indexes.iter() {
            if entry.table != table || Self::is_retired_for_caller(name) {
                continue;
            }

            let columns = match &entry.form {
                Some(form) => form.referenced_columns(),
                None => entry.columns.as_slice(),
            };
            for indexed_column in columns {
                if column_names
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case(indexed_column))
                {
                    return true;
                }
            }
        }

        false
    }

    /// Return the active manual single-column ART index names covering `col_name`
    /// if and only if every index referencing `col_name` on `table` is a plain
    /// single-column `ArtIndexType::Manual` index (no PK/Unique/FK/expression/partial).
    pub fn single_col_manual_indexes_covering_all(&self, table: &str, col_name: &str) -> Option<Vec<String>> {
        let resolved = super::ddl_journal::resolve_private_art_table(table);
        let table = resolved.as_ref();
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        let mut names = Vec::new();
        for (name, entry) in indexes.iter() {
            if entry.table != table || Self::is_retired_for_caller(name) {
                continue;
            }
            let columns = match &entry.form {
                Some(form) => form.referenced_columns(),
                None => entry.columns.as_slice(),
            };
            if !columns.iter().any(|c| c.eq_ignore_ascii_case(col_name)) {
                continue;
            }
            if entry.index_type != ArtIndexType::Manual || entry.form.is_some() || entry.columns.len() != 1 {
                return None;
            }
            names.push(name.clone());
        }
        Some(names)
    }

    #[inline]
    fn encode_single_col_stack(value: &Value) -> Option<([u8; 8], usize)> {
        let mut buf = [0u8; 8];
        let len = match value {
            Value::Null => 1,
            Value::Boolean(b) => {
                if let Some(slot) = buf.first_mut() {
                    *slot = u8::from(*b);
                }
                1
            }
            Value::Int2(v) => {
                if let Some(dst) = buf.get_mut(..2) {
                    dst.copy_from_slice(&((*v as u16) ^ 0x8000).to_be_bytes());
                }
                2
            }
            Value::Int4(v) => {
                if let Some(dst) = buf.get_mut(..4) {
                    dst.copy_from_slice(&((*v as u32) ^ 0x8000_0000).to_be_bytes());
                }
                4
            }
            Value::Int8(v) => {
                buf.copy_from_slice(&((*v as u64) ^ 0x8000_0000_0000_0000).to_be_bytes());
                8
            }
            _ => return None,
        };
        Some((buf, len))
    }

    /// Update plain single-column manual ART indexes for a scalar binary-patched row mutation.
    pub fn update_manual_single_col_indexes(
        &self,
        index_names: &[String],
        old_val: &Value,
        new_val: &Value,
        row_id: RowId,
    ) -> ArtResult<()> {
        if index_names.is_empty() || old_val == new_val {
            return Ok(());
        }
        let heap_old: Vec<u8>;
        let heap_new: Vec<u8>;
        let stack_old = Self::encode_single_col_stack(old_val);
        let stack_new = Self::encode_single_col_stack(new_val);
        let old_key: &[u8] = match stack_old.as_ref() {
            Some((buf, len)) => buf.get(..*len).unwrap_or(buf.as_slice()),
            None => {
                heap_old = Self::encode_key_from_values(std::iter::once(old_val));
                heap_old.as_slice()
            }
        };
        let new_key: &[u8] = match stack_new.as_ref() {
            Some((buf, len)) => buf.get(..*len).unwrap_or(buf.as_slice()),
            None => {
                heap_new = Self::encode_key_from_values(std::iter::once(new_val));
                heap_new.as_slice()
            }
        };
        if old_key == new_key {
            return Ok(());
        }
        self.note_mutation();
        for name in index_names {
            if Self::is_retired_for_caller(name) {
                continue;
            }
            let Some(tree_arc) = self.resolve_index_tree_cached(name) else {
                continue;
            };
            let mut tree = tree_arc.write().unwrap_or_else(|e| e.into_inner());
            tree.reposition_non_unique_value(old_key, new_key, row_id)?;
        }
        Ok(())
    }

    /// Apply a batch of scalar integer updates `(old_val, new_val, row_id)` to a single-column manual
    /// ART index under one cached tree write lock.
    pub fn update_manual_single_col_index_int_batch(
        &self,
        index_name: &str,
        is_int4: bool,
        items: &[(i64, i64, RowId)],
    ) -> ArtResult<()> {
        if items.is_empty() || Self::is_retired_for_caller(index_name) {
            return Ok(());
        }
        self.note_mutation();
        let Some(tree_arc) = self.resolve_index_tree_cached(index_name) else {
            return Ok(());
        };
        let mut tree = tree_arc.write().unwrap_or_else(|e| e.into_inner());
        tree.bump_mutation_epoch();
        if is_int4 {
            for &(old_val, new_val, row_id) in items {
                let old_i32 = old_val as i32;
                let new_i32 = new_val as i32;
                if old_i32 == new_i32 {
                    continue;
                }
                let old_key = ((old_i32 as u32) ^ 0x8000_0000).to_be_bytes();
                let new_key = ((new_i32 as u32) ^ 0x8000_0000).to_be_bytes();
                tree.reposition_non_unique_value_no_epoch(&old_key, &new_key, row_id)?;
            }
        } else {
            for &(old_val, new_val, row_id) in items {
                if old_val == new_val {
                    continue;
                }
                let old_key = ((old_val as u64) ^ 0x8000_0000_0000_0000).to_be_bytes();
                let new_key = ((new_val as u64) ^ 0x8000_0000_0000_0000).to_be_bytes();
                tree.reposition_non_unique_value_no_epoch(&old_key, &new_key, row_id)?;
            }
        }
        Ok(())
    }

    /// Clear all index data for a table without removing the index structures.
    ///
    /// This is used by TRUNCATE TABLE to reset index contents while keeping
    /// the PK/FK/UNIQUE/Manual index registrations intact. After clearing,
    /// the indexes are empty but still exist, so new inserts will correctly
    /// populate them.
    ///
    /// The registry itself is unchanged, so the global lock is taken as READ;
    /// each table tree is write-locked one at a time.
    pub fn clear_table_indexes(&self, table: &str) {
        self.note_mutation();
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        for entry in indexes.values() {
            if entry.table == table {
                let mut tree = entry.tree.write().unwrap_or_else(|e| e.into_inner());
                tree.clear();
            }
        }
    }

    /// sprinter 6bc4a4040eb7 (B3 third fix pass): the key one row holds in one
    /// index; `None` when it holds none there (a column the row does not have, or
    /// a NULL under PK/UNIQUE, which is never entered: `key_is_null_distinct`).
    fn entry_row_key(entry: &IndexEntry, schema: &Schema, tuple: &Tuple) -> Option<Vec<u8>> {
        let values = Self::entry_values(entry, schema, tuple)?;
        if Self::key_is_null_distinct(entry.index_type, values.iter().map(AsRef::as_ref)) {
            return None;
        }
        Some(Self::encode_key_from_values(values.iter().map(AsRef::as_ref)))
    }

    /// The value the dense-int statistics count for this row in this index:
    /// what `insert_row_indexes` and `on_delete_tuple` record.
    fn entry_dense_int(entry: &IndexEntry, schema: &Schema, tuple: &Tuple) -> Option<(i64, usize)> {
        if entry.index_type != ArtIndexType::PrimaryKey || entry.columns.len() != 1 {
            return None;
        }
        let column = entry.columns.first()?;
        Self::int_value_width(tuple.values.get(schema.get_column_index(column)?)?)
    }

    /// One index built again from `tuples` (every row of its table, values resolved,
    /// with row ids), in a tree of its own: the registered tree is not touched, so
    /// a reader of it sees the old entries until [`Self::install_index_tree`]. A
    /// PRIMARY KEY or UNIQUE index refuses two rows under one key
    /// ([`ArtIndexError::DuplicateKey`], naming the constraint). `REINDEX`, and
    /// `ALTER COLUMN … TYPE`, whose new values encode to other keys.
    pub(crate) fn build_index_tree(
        &self,
        name: &str,
        schema: &Schema,
        tuples: &[Tuple],
    ) -> ArtResult<AdaptiveRadixTree> {
        let entry = {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            indexes
                .get(name)
                .cloned()
                .ok_or_else(|| ArtIndexError::IndexNotFound(name.to_string()))?
        };
        let enforces = matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique);
        let mut tree = AdaptiveRadixTree::new(name, &entry.table, entry.columns.clone(), entry.index_type);
        for tuple in tuples {
            let Some(row_id) = tuple.row_id else {
                return Err(ArtIndexError::Internal(format!(
                    "Cannot rebuild index '{}' from a tuple without row_id",
                    name
                )));
            };
            let Some(key) = Self::entry_row_key(&entry, schema, tuple) else {
                continue;
            };
            if enforces && tree.contains(&key) {
                return Err(ArtIndexError::DuplicateKey(format!(
                    "Duplicate key value violates UNIQUE constraint \"{}\"",
                    Self::violation_name(&entry, name)
                )));
            }
            tree.insert(&key, row_id)?;
            if let Some((value, key_width)) = Self::entry_dense_int(&entry, schema, tuple) {
                tree.record_dense_int_insert(key_width, value);
            }
        }
        Ok(tree)
    }

    /// Put `tree` ([`Self::build_index_tree`]) in the place of index `name`'s tree,
    /// in one step under the tree's write lock: a reader sees the old entries or
    /// the new ones, never an empty index. The dense key maps that threads keep of the
    /// old tree go out of date with it.
    pub(crate) fn install_index_tree(&self, name: &str, tree: AdaptiveRadixTree) -> ArtResult<()> {
        self.note_mutation();
        let entry = {
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            indexes
                .get(name)
                .cloned()
                .ok_or_else(|| ArtIndexError::IndexNotFound(name.to_string()))?
        };
        let mut current = entry.tree.write().unwrap_or_else(|e| e.into_inner());
        // The new tree counts its own epochs. A map of the old tree is checked against the
        // old tree's, which nothing would raise from here on.
        current.bump_mutation_epoch();
        *current = tree;
        Ok(())
    }

    /// sprinter 6bc4a4040eb7 (B3 fourth fix pass): all of a table's key changes for
    /// a MERGE BRANCH, one tree at a time and all at once in each, under that tree's
    /// write lock: nothing gets between looking at a key and taking it, and a row
    /// never sees a key without an owner.
    ///
    /// For each tree, in one critical section: refuse a key held by a row that is not
    /// giving it up in this merge; then move the keys that pass between merged rows
    /// (so a swap, a chain or a key freed by a deletion is nothing special) and enter
    /// the free ones. A refusal in any tree takes back the trees before it. Keys only
    /// an old image holds stay until [`MergedKeysClaim::finish`]. The merge holds the
    /// table's writer lock (spec R5.1), so no statement is in the middle of moving a
    /// key here: what can still refuse is a key held by a row validation did not see,
    /// which is a fail-safe, and the claim is still what makes a swap one step.
    /// A key this row already holds is nothing to do. The dense-int statistics count
    /// what enters and leaves, not what moves.
    ///
    /// Only the enforcing trees can refuse, so they go first; rule 3 holds, one tree
    /// lock at a time, and the keys are computed outside the locks.
    pub(crate) fn claim_merged_table_keys(
        &self,
        table: &str,
        schema: &Schema,
        changes: &[MergedRowChange<'_>],
    ) -> ArtResult<MergedKeysOutcome> {
        self.note_mutation();
        let mut entries: Vec<(String, IndexEntry)> = {
            let names = {
                let table_indexes = self.table_indexes.read().unwrap_or_else(|e| e.into_inner());
                table_indexes.get(table).cloned().unwrap_or_default()
            };
            let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
            names
                .into_iter()
                .filter_map(|name| indexes.get(&name).cloned().map(|entry| (name, entry)))
                .collect()
        };
        entries.sort_by_key(|(_, entry)| !matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique));

        let mut claim = MergedKeysClaim {
            trees: Vec::with_capacity(entries.len()),
            settled: false,
        };
        for (name, entry) in &entries {
            let enforcing = matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique);
            // The keys that change, outside the lock.
            let mut new_keys: Vec<(Vec<u8>, RowId, Option<(i64, usize)>)> = Vec::new();
            let mut old_keys: Vec<(Vec<u8>, RowId, Option<(i64, usize)>)> = Vec::new();
            for change in changes {
                let old = change.old.and_then(|tuple| Self::entry_row_key(entry, schema, tuple));
                let new = change.new.and_then(|tuple| Self::entry_row_key(entry, schema, tuple));
                if old == new {
                    continue;
                }
                if let Some(key) = new {
                    let dense = change.new.and_then(|tuple| Self::entry_dense_int(entry, schema, tuple));
                    new_keys.push((key, change.row_id, dense));
                }
                if let Some(key) = old {
                    let dense = change.old.and_then(|tuple| Self::entry_dense_int(entry, schema, tuple));
                    old_keys.push((key, change.row_id, dense));
                }
            }
            let giving_up: HashMap<&[u8], RowId> =
                old_keys.iter().map(|(key, row, _)| (key.as_slice(), *row)).collect();
            let taken: HashSet<&[u8]> = new_keys.iter().map(|(key, _, _)| key.as_slice()).collect();
            let mut part = MergedTreeClaim {
                tree: Arc::clone(&entry.tree),
                enforcing,
                entered: Vec::new(),
                moved: Vec::new(),
                freed: Vec::new(),
            };

            let mut tree = entry.tree.write().unwrap_or_else(|e| e.into_inner());
            if !enforcing {
                for (key, row_id, _) in &new_keys {
                    if !tree.get_all(key).contains(row_id) && tree.insert(key, *row_id).is_ok() {
                        part.entered.push((key.clone(), *row_id, None));
                    }
                }
                part.freed = old_keys.iter().map(|(key, row, _)| (key.clone(), *row, None)).collect();
                drop(tree);
                claim.trees.push(part);
                continue;
            }

            // Look at every key before touching one: a refusal changes nothing here.
            let mut wanted: HashMap<&[u8], RowId> = HashMap::with_capacity(new_keys.len());
            for (key, row_id, _) in &new_keys {
                if let Some(first) = wanted.insert(key.as_slice(), *row_id) {
                    // Two merged rows want it: validation refuses that first, so
                    // only a change on the source after it can get here.
                    tracing::warn!("MERGE BRANCH: rows {} and {} of {} want one key", first, row_id, table);
                    return Ok(MergedKeysOutcome::HeldBy {
                        wanted_by: *row_id,
                        constraint: Self::violation_name(entry, name).to_string(),
                        columns: entry.columns.clone(),
                    });
                }
                match tree.get(key) {
                    None => {}
                    Some(holder) if holder == *row_id => {}
                    Some(holder) if giving_up.get(key.as_slice()) == Some(&holder) => {}
                    Some(_) => {
                        return Ok(MergedKeysOutcome::HeldBy {
                            wanted_by: *row_id,
                            constraint: Self::violation_name(entry, name).to_string(),
                            columns: entry.columns.clone(),
                        });
                    }
                }
            }
            let mut failed = None;
            for (key, row_id, dense) in &new_keys {
                let done = match tree.get(key) {
                    Some(holder) if holder == *row_id => continue,
                    Some(holder) => tree.remove(key).and_then(|_| tree.insert(key, *row_id)).map(|()| {
                        part.moved.push((key.clone(), holder, *row_id));
                    }),
                    None => tree.insert(key, *row_id).map(|()| {
                        if let Some((value, width)) = dense {
                            tree.record_dense_int_insert(*width, *value);
                        }
                        part.entered.push((key.clone(), *row_id, *dense));
                    }),
                };
                if let Err(e) = done {
                    failed = Some(e);
                    break;
                }
            }
            for (key, row_id, dense) in &old_keys {
                if !taken.contains(key.as_slice()) && tree.get(key) == Some(*row_id) {
                    part.freed.push((key.clone(), *row_id, *dense));
                }
            }
            drop(tree);
            claim.trees.push(part);
            if let Some(e) = failed {
                return Err(e);
            }
        }
        Ok(MergedKeysOutcome::Claimed(claim))
    }

    /// Reconcile a cold generic mutation after an uncertain write. Its caller
    /// holds the table exclusively and the full write/removal census. Remove the
    /// old, proposed and actual memberships of affected rows first, then install
    /// actual rows, so unique-key swaps are repaired without a transient conflict.
    pub(crate) fn reconcile_mutated_rows(
        &self,
        table: &str,
        schema: &Schema,
        proposed: &[MergedRowChange<'_>],
        actual: &[MergedRowChange<'_>],
    ) -> ArtResult<()> {
        self.note_mutation();
        let entries: Vec<IndexEntry> = self
            .indexes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter(|entry| entry.table == table)
            .cloned()
            .collect();
        for entry in entries {
            let mut candidates = HashMap::new();
            for change in proposed.iter().chain(actual) {
                for tuple in change.old.iter().chain(change.new.iter()) {
                    if let Some(key) = Self::entry_row_key(&entry, schema, tuple) {
                        candidates.insert((key, change.row_id), Self::entry_dense_int(&entry, schema, tuple));
                    }
                }
            }
            let mut tree = entry.tree.write().unwrap_or_else(|e| e.into_inner());
            let enforcing = matches!(entry.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique);
            for ((key, row), dense) in candidates {
                let removed = if enforcing {
                    if tree.get(&key) != Some(row) {
                        continue;
                    }
                    tree.remove(&key)?.is_some()
                } else {
                    tree.remove_value(&key, row)?
                };
                if removed {
                    if let Some((value, _)) = dense {
                        tree.record_dense_int_delete(value);
                    }
                }
            }
            for change in actual {
                let Some(tuple) = change.new else { continue };
                if let Some(key) = Self::entry_row_key(&entry, schema, tuple) {
                    tree.insert(&key, change.row_id)?;
                    if let Some((value, width)) = Self::entry_dense_int(&entry, schema, tuple) {
                        tree.record_dense_int_insert(width, value);
                    }
                }
            }
        }
        Ok(())
    }

    fn int_value_width(value: &Value) -> Option<(i64, usize)> {
        match value {
            Value::Int2(v) => Some((i64::from(*v), 2)),
            Value::Int4(v) => Some((i64::from(*v), 4)),
            Value::Int8(v) => Some((*v, 8)),
            _ => None,
        }
    }

    // =========================================================================
    // STATISTICS
    // =========================================================================

    /// Get manager statistics
    pub fn stats(&self) -> ArtManagerStats {
        self.stats.snapshot()
    }

    /// Get statistics for a specific index
    pub fn index_stats(&self, name: &str) -> Option<ArtIndexStats> {
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        indexes.get(name).map(|entry| {
            let tree = entry.tree.read().unwrap_or_else(|e| e.into_inner());
            tree.stats().clone()
        })
    }

    /// Check if a table has foreign key indexes
    pub fn has_fk(&self, table: &str) -> bool {
        let fk_indexes = self.fk_indexes.read().unwrap_or_else(|e| e.into_inner());
        fk_indexes.get(table).is_some_and(|v| !v.is_empty())
    }

    /// Check if a table has a primary key
    pub fn has_pk(&self, table: &str) -> bool {
        let pk_indexes = self.pk_indexes.read().unwrap_or_else(|e| e.into_inner());
        pk_indexes.contains_key(table)
    }

    /// Check if a specific index exists
    pub fn index_exists(&self, name: &str) -> bool {
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        indexes.contains_key(name)
    }

    /// The registered kind and owning table of the index called `name`, or
    /// `None` if no index by that name is registered.
    ///
    /// Exists so `DROP INDEX` can REFUSE to touch a `PrimaryKey` / `Unique` /
    /// `ForeignKey` index — dropping one would silently remove constraint
    /// enforcement while every affected INSERT kept reporting success — and can
    /// name the owning table in the refusal the way PostgreSQL does. The
    /// alternative, `list_indexes()`, allocates the whole registry and is
    /// O(indexes); this is a single map probe under the same read lock.
    pub fn index_kind_and_table(&self, name: &str) -> Option<(ArtIndexType, String)> {
        let indexes = self.indexes.read().unwrap_or_else(|e| e.into_inner());
        indexes.get(name).map(|entry| (entry.index_type, entry.table.clone()))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// `t(id INT PRIMARY KEY)` with ids `1..=rows`, row id = id.
    fn int_pk_table(rows: i32) -> (ArtIndexManager, Schema, Vec<Tuple>) {
        let manager = ArtIndexManager::new();
        manager.create_pk_index("t", &["id".into()]).unwrap();
        let schema = Schema::new(vec![crate::Column::new("id", DataType::Int4).primary_key()]);
        let rows: Vec<Tuple> = (1..=rows)
            .map(|id| Tuple::with_row_id(vec![Value::Int4(id)], id as RowId))
            .collect();
        for row in &rows {
            manager.on_insert_tuple("t", row.row_id.unwrap(), &schema, row).unwrap();
        }
        (manager, schema, rows)
    }

    fn look_up(manager: &ArtIndexManager, id: i32) -> Option<RowId> {
        manager.pk_index_lookup_value("t", &Value::Int4(id))
    }

    /// A handle on the map of the keys that this thread has kept.
    fn kept_dense_map(manager: &ArtIndexManager) -> std::sync::Weak<super::super::art_index::DenseIntRowMap> {
        TLS_DENSE_PK_MAP.with(|cell| {
            let cache = cell.borrow();
            let slot = cache.1.iter().find(|slot| slot.manager_id == manager.manager_id);
            Arc::downgrade(&slot.unwrap().map)
        })
    }

    /// The new tree counts its changes on its own: what a thread kept of the old one is out
    /// of date the moment the new one is in its place.
    #[test]
    fn a_replaced_index_leaves_no_thread_with_the_old_keys() {
        let (manager, schema, mut rows) = int_pk_table(50);
        for id in 1..=50 {
            assert_eq!(look_up(&manager, id), Some(id as RowId));
        }
        assert!(kept_dense_map(&manager).upgrade().is_some());
        let name = manager.pk_indexes_read().get("t").cloned().unwrap();
        rows.retain(|row| row.row_id != Some(20));
        let tree = manager.build_index_tree(&name, &schema, &rows).unwrap();
        manager.install_index_tree(&name, tree).unwrap();
        let new = Tuple::with_row_id(vec![Value::Int4(51)], 51);
        manager.on_insert_tuple("t", 51, &schema, &new).unwrap();
        for _ in 0..40 {
            assert_eq!(look_up(&manager, 20), None);
            assert_eq!(look_up(&manager, 21), Some(21));
            assert_eq!(look_up(&manager, 51), Some(51));
        }
    }

    /// The first lookup after a write frees the map of the keys before it, in the index and
    /// in the thread. On a table that keeps being written no other map takes its place.
    #[test]
    fn an_outdated_key_map_is_freed_by_the_next_lookup() {
        let (manager, schema, _) = int_pk_table(5_000);
        for id in 1..=40 {
            assert_eq!(look_up(&manager, id), Some(id as RowId));
        }
        let map = kept_dense_map(&manager);
        assert!(map.upgrade().is_some());
        let new = Tuple::with_row_id(vec![Value::Int4(5_001)], 5_001);
        manager.on_insert_tuple("t", 5_001, &schema, &new).unwrap();
        assert_eq!(look_up(&manager, 5_001), Some(5_001));
        assert!(map.upgrade().is_none());
    }

    #[test]
    fn live_replay_memberships_are_idempotent_and_reversible() {
        use crate::Column;
        let manager = ArtIndexManager::new();
        manager.create_pk_index("replay", &["id".into()]).unwrap();
        manager
            .create_manual_index("replay_v", "replay", &["v".into()])
            .unwrap();
        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4).primary_key(),
            Column::new("v", DataType::Int4),
        ]);
        let old = Tuple::new(vec![Value::Int4(1), Value::Int4(10)]);
        let new = Tuple::new(vec![Value::Int4(2), Value::Int4(20)]);
        for _ in 0..2 {
            manager
                .stage_replicated_row("replay", 7, &schema, None, Some(&old))
                .unwrap()
                .commit();
        }
        assert_eq!(manager.pk_index_len("replay"), Some(1));
        assert_eq!(manager.index_entry_count("replay_v"), Some(1));
        // Simulate a storage write failure: dropping the staged update must
        // restore both old memberships and remove the new ones.
        drop(
            manager
                .stage_replicated_row("replay", 7, &schema, Some(&old), Some(&new))
                .unwrap(),
        );
        assert_eq!(
            manager.pk_index_lookup("replay", &ArtIndexManager::encode_key(&[Value::Int4(1)])),
            Some(7)
        );
        assert_eq!(
            manager.pk_index_lookup("replay", &ArtIndexManager::encode_key(&[Value::Int4(2)])),
            None
        );
        assert_eq!(manager.index_entry_count("replay_v"), Some(1));
        drop(
            manager
                .stage_replicated_row("replay", 7, &schema, Some(&old), None)
                .unwrap(),
        );
        assert_eq!(manager.pk_index_len("replay"), Some(1));
        manager
            .stage_replicated_row("replay", 7, &schema, Some(&old), None)
            .unwrap()
            .commit();
        manager
            .stage_replicated_row("replay", 7, &schema, None, None)
            .unwrap()
            .commit();
        assert_eq!(manager.pk_index_len("replay"), Some(0));
        assert_eq!(manager.index_entry_count("replay_v"), Some(0));
    }

    #[test]
    fn live_replay_unique_conflict_preserves_every_existing_owner() {
        use crate::Column;
        let manager = ArtIndexManager::new();
        manager.create_pk_index("replay", &["id".into()]).unwrap();
        manager.create_unique_index("replay", &["v".into()], None).unwrap();
        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4).primary_key(),
            Column::new("v", DataType::Int4).unique(),
        ]);
        let first = Tuple::new(vec![Value::Int4(1), Value::Int4(10)]);
        let second = Tuple::new(vec![Value::Int4(2), Value::Int4(20)]);
        manager
            .stage_replicated_row("replay", 7, &schema, None, Some(&first))
            .unwrap()
            .commit();
        manager
            .stage_replicated_row("replay", 8, &schema, None, Some(&second))
            .unwrap()
            .commit();
        // PK can be staged first; UNIQUE then refuses. Both old owners survive,
        // and the partially claimed new PK is returned to the tree.
        let conflict = Tuple::new(vec![Value::Int4(3), Value::Int4(20)]);
        assert!(manager
            .stage_replicated_row("replay", 7, &schema, Some(&first), Some(&conflict))
            .is_err());
        // A purported old key owned by row 8 must never be removed for row 7.
        assert!(manager
            .stage_replicated_row("replay", 7, &schema, Some(&second), None)
            .is_err());
        assert_eq!(
            manager.pk_index_lookup("replay", &ArtIndexManager::encode_key(&[Value::Int4(1)])),
            Some(7)
        );
        assert_eq!(
            manager.pk_index_lookup("replay", &ArtIndexManager::encode_key(&[Value::Int4(2)])),
            Some(8)
        );
        assert_eq!(
            manager.pk_index_lookup("replay", &ArtIndexManager::encode_key(&[Value::Int4(3)])),
            None
        );
        assert!(manager.unique_key_exists("replay", &["v".into()], &[Value::Int4(10)]));
        assert!(manager.unique_key_exists("replay", &["v".into()], &[Value::Int4(20)]));
        assert_eq!(manager.pk_index_len("replay"), Some(2));
    }

    #[test]
    fn test_create_pk_index() {
        let manager = ArtIndexManager::new();

        let result = manager.create_pk_index("users", &["id".to_string()]);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "users_pkey");

        // Duplicate should fail
        let result = manager.create_pk_index("users", &["id".to_string()]);
        assert!(result.is_err());
    }

    /// sprinter 3f8e05a39baf: `{table}_pkey` is DERIVED, `indexes` is ONE
    /// database-global map, and `CREATE INDEX t_pkey ON other (x)` is a legal
    /// statement that claims the name before table `t` exists. `create_pk_index`
    /// used to check only the per-table `pk_indexes` map and then insert into
    /// `indexes` unconditionally, EVICTING the other table's entry — after which
    /// `other`'s index was claimed (still listed in `table_indexes` and still
    /// named by whoever created it) but gone, and `on_insert` maintained
    /// `other`'s rows in THIS table's PRIMARY KEY tree.
    #[test]
    fn test_pk_index_does_not_evict_a_squatting_index_of_the_same_name() {
        let manager = ArtIndexManager::new();
        manager
            .create_manual_index("t_pkey", "other", &["x".to_string()])
            .unwrap();

        let pk_name = manager.create_pk_index("t", &["id".to_string()]).unwrap();

        // The PK took the smallest free key instead of the squatter's.
        assert_eq!(pk_name, "t_pkey_2");
        // The squatter is intact: same key, same table, same column.
        assert_eq!(
            manager.find_column_index("other", "x").as_deref(),
            Some("t_pkey"),
            "the user's index on `other` must still be registered under its own name"
        );
        // And the PRIMARY KEY is registered, resolvable and usable for `t`.
        assert_eq!(manager.find_column_index("t", "id").as_deref(), Some("t_pkey_2"));
        assert!(manager.index_exists("t_pkey_2"));

        // Idempotency is unchanged: the per-table `pk_indexes` gate still
        // refuses a second PK for the same table rather than minting `_3`.
        assert!(manager.create_pk_index("t", &["id".to_string()]).is_err());
    }

    #[test]
    fn test_create_unique_index() {
        let manager = ArtIndexManager::new();

        let result = manager.create_unique_index("users", &["email".to_string()], None);
        assert!(result.is_ok());

        let result = manager.create_unique_index("users", &["username".to_string()], Some("users_username_unique"));
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "users_username_unique");
    }

    #[test]
    fn test_create_fk_index() {
        let manager = ArtIndexManager::new();

        // Create parent table PK
        manager.create_pk_index("departments", &["id".to_string()]).unwrap();

        // Create FK
        let result = manager.create_fk_index(
            "employees",
            &["dept_id".to_string()],
            "departments",
            &["id".to_string()],
            None,
        );
        assert!(result.is_ok());
    }

    #[test]
    fn test_pk_constraint_check() {
        let manager = ArtIndexManager::new();
        manager.create_pk_index("users", &["id".to_string()]).unwrap();

        // Insert first row
        let mut values = HashMap::new();
        values.insert("id".to_string(), Value::Int8(1));
        manager.check_pk_constraint("users", &[Value::Int8(1)]).unwrap();
        manager.on_insert("users", 1, &values).unwrap();

        // Duplicate should fail
        let result = manager.check_pk_constraint("users", &[Value::Int8(1)]);
        assert!(matches!(result, Err(ArtIndexError::DuplicateKey(_))));

        // Different key should succeed
        let result = manager.check_pk_constraint("users", &[Value::Int8(2)]);
        assert!(result.is_ok());
    }

    #[test]
    fn test_pk_int_range_count_handles_negative_keys() {
        let manager = ArtIndexManager::new();
        manager.create_pk_index("events", &["id".to_string()]).unwrap();

        for (row_id, id) in [(-3_i64), -1, 0, 1, 4].into_iter().enumerate() {
            let mut values = HashMap::new();
            values.insert("id".to_string(), Value::Int8(id));
            manager.on_insert("events", row_id as u64 + 1, &values).unwrap();
        }

        assert_eq!(
            manager.pk_index_count_int_range("events", &DataType::Int8, Some((0, true)), None),
            Some(3)
        );
        assert_eq!(
            manager.pk_index_count_int_range("events", &DataType::Int8, None, Some((0, false))),
            Some(2)
        );
        assert_eq!(
            manager.pk_index_count_int_range("events", &DataType::Int8, Some((-1, true)), Some((1, true))),
            Some(3)
        );
    }

    #[test]
    fn test_dense_pk_int_range_count_stays_exact_after_edge_deletes() {
        let manager = ArtIndexManager::new();
        manager.create_pk_index("events", &["id".to_string()]).unwrap();

        for id in 0_i32..10 {
            let mut values = HashMap::new();
            values.insert("id".to_string(), Value::Int4(id));
            manager.on_insert("events", id as u64 + 1, &values).unwrap();
        }

        assert_eq!(
            manager.pk_index_count_int_range("events", &DataType::Int4, Some((3, true)), None),
            Some(7)
        );
        assert_eq!(
            manager.pk_index_count_int_range("events", &DataType::Int4, Some((2, true)), Some((5, true))),
            Some(4)
        );

        for id in [0_i32, 9] {
            let mut values = HashMap::new();
            values.insert("id".to_string(), Value::Int4(id));
            manager.on_delete("events", id as u64 + 1, &values).unwrap();
        }

        assert_eq!(
            manager.pk_index_count_int_range("events", &DataType::Int4, None, None),
            Some(8)
        );
        assert_eq!(
            manager.pk_index_count_int_range("events", &DataType::Int4, Some((1, true)), Some((8, true))),
            Some(8)
        );
    }

    #[test]
    fn test_dense_pk_int_range_count_falls_back_after_gap_delete() {
        let manager = ArtIndexManager::new();
        manager.create_pk_index("events", &["id".to_string()]).unwrap();

        for id in 0_i32..10 {
            let mut values = HashMap::new();
            values.insert("id".to_string(), Value::Int4(id));
            manager.on_insert("events", id as u64 + 1, &values).unwrap();
        }

        let mut values = HashMap::new();
        values.insert("id".to_string(), Value::Int4(5));
        manager.on_delete("events", 6, &values).unwrap();

        assert_eq!(
            manager.pk_index_count_int_range("events", &DataType::Int4, None, None),
            Some(9)
        );
        assert_eq!(
            manager.pk_index_count_int_range("events", &DataType::Int4, Some((4, true)), Some((6, true))),
            Some(2)
        );
    }

    #[test]
    fn test_unique_constraint_check() {
        let manager = ArtIndexManager::new();
        manager
            .create_unique_index("users", &["email".to_string()], None)
            .unwrap();

        // Insert first row
        let mut values = HashMap::new();
        values.insert("email".to_string(), Value::String("alice@example.com".to_string()));
        manager.check_unique_constraints("users", &values).unwrap();
        manager.on_insert("users", 1, &values).unwrap();

        // Duplicate should fail
        let result = manager.check_unique_constraints("users", &values);
        assert!(matches!(result, Err(ArtIndexError::DuplicateKey(_))));

        // NULL should be allowed
        let mut null_values = HashMap::new();
        null_values.insert("email".to_string(), Value::Null);
        let result = manager.check_unique_constraints("users", &null_values);
        assert!(result.is_ok());
    }

    #[test]
    fn test_tuple_update_affects_indexes_only_for_index_columns() {
        use crate::Column;

        let manager = ArtIndexManager::new();
        manager.create_pk_index("users", &["id".to_string()]).unwrap();
        manager
            .create_unique_index("users", &["email".to_string()], None)
            .unwrap();

        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4).primary_key(),
            Column::new("email", DataType::Text).unique(),
            Column::new("balance", DataType::Int4),
        ]);

        let old_tuple = Tuple::new(vec![
            Value::Int4(1),
            Value::String("a@example.com".to_string()),
            Value::Int4(10),
        ]);
        let payload_update = Tuple::new(vec![
            Value::Int4(1),
            Value::String("a@example.com".to_string()),
            Value::Int4(11),
        ]);
        let unique_update = Tuple::new(vec![
            Value::Int4(1),
            Value::String("b@example.com".to_string()),
            Value::Int4(10),
        ]);
        let pk_update = Tuple::new(vec![
            Value::Int4(2),
            Value::String("a@example.com".to_string()),
            Value::Int4(10),
        ]);

        assert!(!manager.tuple_update_affects_indexes("users", &schema, &old_tuple, &payload_update));
        assert!(manager.tuple_update_affects_indexes("users", &schema, &old_tuple, &unique_update));
        assert!(manager.tuple_update_affects_indexes("users", &schema, &old_tuple, &pk_update));

        assert!(!manager.columns_affect_indexes("users", &["balance".to_string()]));
        assert!(manager.columns_affect_indexes("users", &["email".to_string()]));
        assert!(manager.columns_affect_indexes("users", &["ID".to_string()]));
    }

    #[test]
    fn test_tuple_backed_insert_constraints_and_index_update() {
        use crate::Column;

        let manager = ArtIndexManager::new();
        manager.create_pk_index("users", &["id".to_string()]).unwrap();
        manager
            .create_unique_index("users", &["email".to_string()], None)
            .unwrap();

        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4).primary_key(),
            Column::new("email", DataType::Text).unique(),
            Column::new("balance", DataType::Int4),
        ]);
        let tuple = Tuple::new(vec![
            Value::Int4(1),
            Value::String("a@example.com".to_string()),
            Value::Int4(10),
        ]);

        manager
            .check_unique_constraints_tuple("users", &schema, &tuple)
            .unwrap();
        let indexed_values = manager
            .on_insert_tuple_collect_index_values("users", 1, &schema, &tuple, RowState::NotStored)
            .unwrap();
        assert_eq!(indexed_values.len(), 2);
        assert_eq!(indexed_values.get("id"), Some(&Value::Int4(1)));
        assert_eq!(
            indexed_values.get("email"),
            Some(&Value::String("a@example.com".to_string()))
        );
        assert!(!indexed_values.contains_key("balance"));

        let dup_pk = Tuple::new(vec![
            Value::Int4(1),
            Value::String("b@example.com".to_string()),
            Value::Int4(20),
        ]);
        assert!(matches!(
            manager.check_unique_constraints_tuple("users", &schema, &dup_pk),
            Err(ArtIndexError::DuplicateKey(_))
        ));

        let dup_unique = Tuple::new(vec![
            Value::Int4(2),
            Value::String("a@example.com".to_string()),
            Value::Int4(20),
        ]);
        assert!(matches!(
            manager.check_unique_constraints_tuple("users", &schema, &dup_unique),
            Err(ArtIndexError::DuplicateKey(_))
        ));

        let null_unique = Tuple::new(vec![Value::Int4(2), Value::Null, Value::Int4(20)]);
        assert!(manager
            .check_unique_constraints_tuple("users", &schema, &null_unique)
            .is_ok());

        manager.on_delete("users", 1, &indexed_values).unwrap();
        assert!(manager
            .check_unique_constraints_tuple("users", &schema, &dup_pk)
            .is_ok());
    }

    #[test]
    fn test_drop_table_indexes() {
        let manager = ArtIndexManager::new();

        manager.create_pk_index("users", &["id".to_string()]).unwrap();
        manager
            .create_unique_index("users", &["email".to_string()], None)
            .unwrap();

        assert_eq!(manager.stats().total_indexes, 2);

        manager.drop_table_indexes("users").unwrap();

        assert_eq!(manager.stats().total_indexes, 0);
    }

    #[test]
    fn test_list_indexes() {
        let manager = ArtIndexManager::new();

        manager.create_pk_index("users", &["id".to_string()]).unwrap();
        manager
            .create_unique_index("users", &["email".to_string()], None)
            .unwrap();
        manager
            .create_manual_index("users_name_idx", "users", &["name".to_string()])
            .unwrap();

        let indexes = manager.list_indexes();
        assert_eq!(indexes.len(), 3);

        let table_indexes = manager.list_table_indexes("users");
        assert_eq!(table_indexes.len(), 3);
    }

    // W3.4 §3.2: the per-table entry list must stay byte-for-byte identical to
    // a full `indexes`-map filter after every register / drop / rename / clear.
    #[test]
    fn table_indexes_stays_consistent_across_register_drop_rename_clear() {
        // Expected = group the source-of-truth `indexes` map by table.
        fn expected(m: &ArtIndexManager) -> HashMap<String, Vec<String>> {
            let indexes = m.indexes.read().unwrap();
            let mut exp: HashMap<String, Vec<String>> = HashMap::new();
            for (name, entry) in indexes.iter() {
                exp.entry(entry.table.clone()).or_default().push(name.clone());
            }
            for v in exp.values_mut() {
                v.sort();
            }
            exp
        }
        // Actual = the derived `table_indexes` map.
        fn actual(m: &ArtIndexManager) -> HashMap<String, Vec<String>> {
            let ti = m.table_indexes.read().unwrap();
            let mut act: HashMap<String, Vec<String>> = ti.clone();
            for v in act.values_mut() {
                v.sort();
            }
            act
        }

        let m = ArtIndexManager::new();
        assert_eq!(expected(&m), actual(&m));

        // Register all four index kinds, incl. Manual (which the partial
        // pk/fk/unique maps do NOT cover — the whole reason for this map).
        m.create_pk_index("orders", &["id".to_string()]).unwrap();
        m.create_unique_index("orders", &["code".to_string()], None).unwrap();
        m.create_pk_index("cust", &["id".to_string()]).unwrap();
        m.create_fk_index("orders", &["cust_id".to_string()], "cust", &["id".to_string()], None)
            .unwrap();
        m.create_manual_index("orders_total_idx", "orders", &["total".to_string()])
            .unwrap();
        assert_eq!(expected(&m), actual(&m));
        assert!(actual(&m)["orders"].contains(&"orders_total_idx".to_string()));

        // Drop a single (Manual) index.
        m.drop_index("orders_total_idx").unwrap();
        assert_eq!(expected(&m), actual(&m));

        // TRUNCATE (clear): registrations survive → table_indexes UNCHANGED.
        let before_clear = actual(&m);
        m.clear_table_indexes("orders");
        assert_eq!(before_clear, actual(&m));
        assert_eq!(expected(&m), actual(&m));

        // Rename: the whole entry list moves to the new table key.
        m.rename_table_indexes("orders", "orders2", &HashSet::new()).unwrap();
        assert_eq!(expected(&m), actual(&m));
        assert!(!actual(&m).contains_key("orders"));
        assert!(actual(&m).contains_key("orders2"));

        // Drop every index for a table → its key disappears entirely.
        m.drop_table_indexes("orders2").unwrap();
        assert_eq!(expected(&m), actual(&m));
        assert!(!actual(&m).contains_key("orders2"));
        // The untouched parent table's entry is still intact.
        assert_eq!(actual(&m).get("cust"), Some(&vec!["cust_pkey".to_string()]));
    }

    // W3.4 §3.3: the encode-once fragment path must produce BYTE-IDENTICAL keys
    // to `encode_key_from_values` for every DataType, single- and multi-column
    // (ART keys are on-disk-durable via snapshots — a divergence corrupts them).
    #[test]
    fn encode_once_is_byte_identical_to_encode_key_from_values() {
        let samples: Vec<Value> = vec![
            Value::Null,
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Int2(-7),
            Value::Int2(12345),
            Value::Int4(0),
            Value::Int4(i32::MIN),
            Value::Int8(9_000_000_000),
            Value::Float4(-1.5),
            Value::Float4(0.0),
            Value::Float8(3.25),
            Value::String("hello".to_string()),
            Value::String(String::new()),
            // embedded 0x00: single-col (unescaped) vs multi-col (escaped) differ
            Value::String("has\u{0}nul\u{0}bytes".to_string()),
            Value::Bytes(vec![1, 0, 2, 0xFF, 0]),
            Value::Bytes(Vec::new()),
            Value::Numeric("123.45".to_string()),
            Value::Json("{\"k\":1}".to_string()),
            Value::Array(vec![Value::Int4(1), Value::Int4(2)]),
            Value::Array(vec![Value::String("a\u{0}b".to_string())]),
        ];

        // Single-column keys (escape = false).
        for v in &samples {
            let direct = ArtIndexManager::encode_key_from_values(std::iter::once(v));
            let mut cache: Vec<(usize, bool, Vec<u8>)> = Vec::new();
            let cached = ArtIndexManager::encode_key_cached(&mut cache, &[(0usize, v)]);
            assert_eq!(direct, cached, "single-column key mismatch for {:?}", v);
        }

        // Two-column keys (escape = true) — every ordered pair.
        for a in &samples {
            for b in &samples {
                let direct = ArtIndexManager::encode_key_from_values([a, b].iter().copied());
                let mut cache: Vec<(usize, bool, Vec<u8>)> = Vec::new();
                let cached = ArtIndexManager::encode_key_cached(&mut cache, &[(0usize, a), (1usize, b)]);
                assert_eq!(direct, cached, "two-column key mismatch for {:?} + {:?}", a, b);
            }
        }

        // Three columns reusing the SAME column index (shared-fragment reuse
        // must not corrupt later columns).
        for a in &samples {
            let direct = ArtIndexManager::encode_key_from_values([a, a, a].iter().copied());
            let mut cache: Vec<(usize, bool, Vec<u8>)> = Vec::new();
            let cached = ArtIndexManager::encode_key_cached(&mut cache, &[(0usize, a), (0usize, a), (0usize, a)]);
            assert_eq!(direct, cached, "three-column repeated key mismatch for {:?}", a);
        }

        // One column shared by a single-column (escape=false) and a two-column
        // (escape=true) index within one row must cache TWO distinct fragments
        // and stay byte-identical to each direct form.
        let shared = Value::String("x\u{0}y".to_string());
        let other = Value::Int4(7);
        let mut cache: Vec<(usize, bool, Vec<u8>)> = Vec::new();
        let single = ArtIndexManager::encode_key_cached(&mut cache, &[(0usize, &shared)]);
        let composite = ArtIndexManager::encode_key_cached(&mut cache, &[(0usize, &shared), (1usize, &other)]);
        assert_eq!(
            single,
            ArtIndexManager::encode_key_from_values(std::iter::once(&shared))
        );
        assert_eq!(
            composite,
            ArtIndexManager::encode_key_from_values([&shared, &other].iter().copied())
        );
        assert_eq!(
            cache.iter().filter(|(ci, _, _)| *ci == 0).count(),
            2,
            "shared column must cache one unescaped and one escaped fragment"
        );
    }

    // -----------------------------------------------------------------------
    // Prisma P0 — the ON CONFLICT arbiter, per-table metadata lookups, and the
    // RENAME-TABLE name-preservation guard.
    // -----------------------------------------------------------------------

    /// A unique constraint is a SET of columns: case and order do not matter,
    /// but membership does — including for a list that repeats a column, which
    /// must not pass as a same-length set it is not equal to.
    #[test]
    fn column_sets_match_is_case_and_order_insensitive_set_equality() {
        let one = |a: &str| vec![a.to_string()];
        let two = |a: &str, b: &str| vec![a.to_string(), b.to_string()];

        assert!(ArtIndexManager::column_sets_match(&one("v"), &one("V")));
        assert!(!ArtIndexManager::column_sets_match(&one("v"), &one("w")));
        assert!(ArtIndexManager::column_sets_match(&two("v", "w"), &two("W", "V")));
        assert!(!ArtIndexManager::column_sets_match(&two("v", "w"), &one("v")));
        // The repeat case: same length, one-way contained, NOT equal.
        assert!(!ArtIndexManager::column_sets_match(&two("a", "a"), &two("a", "b")));
    }

    /// `find_unique_conflict` must arbitrate on the ON CONFLICT target: the PK
    /// is probed FIRST when there is no arbiter, and NOT AT ALL when the
    /// arbiter names a different column set.
    #[test]
    fn find_unique_conflict_honours_the_arbiter() {
        let m = ArtIndexManager::new();
        m.create_pk_index("oc", &["id".to_string()]).unwrap();
        m.create_unique_index("oc", &["v".to_string()], None).unwrap();

        // Row 1: id = 1, v = 'a'.  Row 2: id = 2, v = 'b'.
        for (row_id, id, v) in [(1u64, 1i32, "a"), (2, 2, "b")] {
            let mut values = HashMap::new();
            values.insert("id".to_string(), Value::Int4(id));
            values.insert("v".to_string(), Value::String(v.to_string()));
            m.on_insert("oc", row_id, &values).unwrap();
        }

        // A row colliding on BOTH: id = 2 (row 2) and v = 'a' (row 1).
        let mut proposed = HashMap::new();
        proposed.insert("id".to_string(), Value::Int4(2));
        proposed.insert("v".to_string(), Value::String("a".to_string()));

        // No arbiter → PK first (row 2), the historical behaviour.
        let any = m.find_unique_conflict("oc", &proposed, None).expect("a conflict");
        assert!(any.is_primary_key, "with no target the PK is reported first");
        assert_eq!(any.row_id, 2);

        // Arbiter (v) → the TARGET's row (row 1), never the PK's.
        let arbiter = vec!["v".to_string()];
        let targeted = m
            .find_unique_conflict("oc", &proposed, Some(&arbiter))
            .expect("a conflict on the arbiter");
        assert!(
            !targeted.is_primary_key,
            "the arbiter names the UNIQUE index, not the PK"
        );
        assert_eq!(targeted.row_id, 1, "*** WRONG ROW *** the arbiter was ignored");

        // Arbiter (v) with a value that does NOT collide on v: no conflict is
        // reported even though the PK collides — the caller re-raises 23505.
        let mut pk_only = HashMap::new();
        pk_only.insert("id".to_string(), Value::Int4(1));
        pk_only.insert("v".to_string(), Value::String("zzz".to_string()));
        assert!(
            m.find_unique_conflict("oc", &pk_only, Some(&arbiter)).is_none(),
            "*** FAIL-OPEN *** a PK conflict was reported for an ON CONFLICT (v) statement"
        );
        assert!(
            m.find_unique_conflict("oc", &pk_only, None).is_some(),
            "the targetless probe must still see the PK conflict"
        );
    }

    /// The per-table metadata predicates must answer from THIS table's indexes
    /// only — the same answers the old global scan gave, without scanning it.
    #[test]
    fn per_table_unique_lookups_ignore_other_tables() {
        let m = ArtIndexManager::new();
        m.create_pk_index("a", &["id".to_string()]).unwrap();
        m.create_unique_index("a", &["email".to_string()], None).unwrap();
        m.create_pk_index("b", &["id".to_string()]).unwrap();
        m.create_manual_index("b_note_idx", "b", &["note".to_string()]).unwrap();

        assert!(m.has_unique_index_on("a", &["email".to_string()]));
        assert!(!m.has_unique_index_on("b", &["email".to_string()]));
        assert!(m.column_in_unique_index("a", "EMAIL"));
        assert!(
            !m.column_in_unique_index("b", "note"),
            "a Manual index is not a constraint"
        );
        assert!(m.column_in_unique_index("b", "id"));

        let mut sets = m.unique_column_sets("a");
        sets.sort();
        assert_eq!(sets, vec![vec!["email".to_string()], vec!["id".to_string()]]);
        assert_eq!(m.unique_column_sets("nosuch"), Vec::<Vec<String>>::new());
    }

    /// RENAME TABLE: a PRESERVED index (one with a durable `meta:index:` record)
    /// keeps its NAME while its entry follows the table; an auto-generated
    /// constraint index is renamed into the new table's namespace so the old
    /// name stops squatting the global registry.
    #[test]
    fn rename_table_indexes_preserves_recorded_names() {
        let m = ArtIndexManager::new();
        m.create_pk_index("Account", &["id".to_string()]).unwrap();
        m.create_unique_index("Account", &["email".to_string()], Some("Account_email_key"))
            .unwrap();

        let mut preserve = HashSet::new();
        preserve.insert("Account_email_key".to_string());
        m.rename_table_indexes("Account", "Account2", &preserve).unwrap();

        // The user index kept its name and moved to the new table…
        assert_eq!(
            m.index_kind_and_table("Account_email_key"),
            Some((ArtIndexType::Unique, "Account2".to_string())),
            "a recorded index must keep its name and follow the table"
        );
        // …and is still resolvable through the per-table maps, so it still
        // enforces (`check_unique_constraints` resolves names through them).
        assert!(m.column_in_unique_index("Account2", "email"));
        // The generated PK index moved into the new namespace.
        assert!(
            m.index_exists("Account2_pkey"),
            "the generated PK index was not renamed"
        );
        assert!(!m.index_exists("Account_pkey"), "the old generated name still squats");
    }

    // -----------------------------------------------------------------------
    // `RowState::NotStored`: an INSERT that is REFUSED and UNWOUND must leave
    // no key of its own behind — and a committed DELETE must still be swept out
    // of every index.
    //
    // This is the ONLY state the undo is correct in. The `Stored` half of the
    // contract (the row is written anyway, so nothing is ever taken back) is
    // pinned further down, and again — through the public API, so it can be run
    // against an unfixed tree — in `tests/prisma_p0_unique_on_conflict.rs`.
    // -----------------------------------------------------------------------

    /// Drive the shared row funnel with the row state spelled out.
    ///
    /// `on_insert_tuple` is hard-wired to [`RowState::Stored`] (its only caller
    /// has already written the row), so the `NotStored` arm of
    /// `insert_row_indexes` is reached in production only through the
    /// transactional twin — and here, directly, which is the point: the
    /// parameter, not the entry point, is what decides.
    fn insert_row_with_state(
        m: &ArtIndexManager,
        table: &str,
        row_id: RowId,
        schema: &Schema,
        tuple: &Tuple,
        row_state: RowState,
    ) -> ArtResult<()> {
        let names = {
            let table_indexes = m.table_indexes.read().unwrap();
            table_indexes.get(table).cloned().unwrap_or_default()
        };
        let indexes = m.indexes.read().unwrap();
        let mut frag_cache = Vec::new();
        ArtIndexManager::insert_row_indexes(
            &indexes,
            &names,
            row_id,
            schema,
            tuple,
            &mut frag_cache,
            false,
            row_state,
            match row_state {
                RowState::NotStored => HoldRule::Claim(None),
                RowState::Stored => HoldRule::Maintain,
            },
            &mut None,
        )
    }

    /// A three-index table whose MIDDLE index refuses the row.
    ///
    /// Registration order IS the visit order (`table_indexes` is a push-list),
    /// so `pk(id)`, `unique(v)`, `unique(w)` are visited in that order and a row
    /// that collides only on `v` fails in the middle of the loop.
    ///
    /// [`RowState::NotStored`], stated explicitly at the call: the row is being
    /// REJECTED and unwound, so it never becomes a stored row and every entry
    /// written for it is a phantom that nothing will ever clean up (there is no
    /// tuple whose DELETE would remove it). Two failure modes have to stay dead:
    ///   * carrying on past the refusal — the entry for `w = 'q'` would name a
    ///     row id that holds nothing, and the next real row with `w = 'q'` would
    ///     be rejected as a duplicate of it;
    ///   * keeping the entry the PK index took BEFORE the refusal — same
    ///     poisoning, one index earlier (`id = 2` would be permanently taken).
    ///
    /// So: the refusal is reported, and the table's ART is byte-for-byte what it
    /// was before the attempt.
    #[test]
    fn a_refused_insert_leaves_no_entry_in_any_index() {
        use crate::Column;

        let m = ArtIndexManager::new();
        m.create_pk_index("mid", &["id".to_string()]).unwrap();
        m.create_unique_index("mid", &["v".to_string()], None).unwrap();
        m.create_unique_index("mid", &["w".to_string()], None).unwrap();

        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4).primary_key(),
            Column::new("v", DataType::Text).unique(),
            Column::new("w", DataType::Text).unique(),
        ]);
        let first = Tuple::new(vec![
            Value::Int4(1),
            Value::String("a".to_string()),
            Value::String("p".to_string()),
        ]);
        insert_row_with_state(&m, "mid", 1, &schema, &first, RowState::NotStored).unwrap();

        // Collides on the MIDDLE index (v = 'a') and on nothing else.
        let second = Tuple::new(vec![
            Value::Int4(2),
            Value::String("a".to_string()),
            Value::String("q".to_string()),
        ]);
        let err = insert_row_with_state(&m, "mid", 2, &schema, &second, RowState::NotStored)
            .expect_err("the duplicate on `v` must be reported");
        assert!(
            matches!(err, ArtIndexError::DuplicateKey(_)),
            "the reported error must be the duplicate, got {err:?}"
        );

        // The index visited BEFORE the refusal gave its entry back…
        assert!(
            !m.unique_key_exists("mid", &["id".to_string()], &[Value::Int4(2)]),
            "*** ART POISONED *** the PK entry of a row that was never stored survived: \
             id = 2 is now permanently taken by nothing"
        );
        // …and the index AFTER it was never touched.
        assert!(
            !m.unique_key_exists("mid", &["w".to_string()], &[Value::String("q".to_string())]),
            "*** ART POISONED *** the rejected row's key was inserted into the index after \
             the failing one: w = 'q' is now taken by a row that does not exist"
        );

        // The row that IS stored is untouched by the failed attempt.
        assert!(m.unique_key_exists("mid", &["id".to_string()], &[Value::Int4(1)]));
        assert!(m.unique_key_exists("mid", &["v".to_string()], &[Value::String("a".to_string())]));
        assert!(m.unique_key_exists("mid", &["w".to_string()], &[Value::String("p".to_string())]));

        // And the proof that the undo restored a USABLE state, not just an
        // empty-looking one: the keys the rejected row had claimed are still
        // free for a legitimate row.
        let third = Tuple::new(vec![
            Value::Int4(2),
            Value::String("b".to_string()),
            Value::String("q".to_string()),
        ]);
        insert_row_with_state(&m, "mid", 2, &schema, &third, RowState::NotStored)
            .expect("a legitimate row must not collide with the phantom keys of a rejected one");
        assert!(m.unique_key_exists("mid", &["w".to_string()], &[Value::String("q".to_string())]));
    }

    /// The same rule for the buffered/transactional insert twin
    /// (`on_insert_tuple_collect_index_values` with [`RowState::NotStored`]) —
    /// the one PRODUCTION path that unwinds the row
    /// (`insert_prepared_tuple_in_transaction` with
    /// `constraints_prechecked = false`, whose `Err` arm is
    /// `return Err(Error::constraint_violation(…))`). A key left behind there
    /// belongs to a row that never existed.
    #[test]
    fn a_refused_insert_leaves_no_entry_in_any_index_collect_twin() {
        use crate::Column;

        let m = ArtIndexManager::new();
        m.create_pk_index("midc", &["id".to_string()]).unwrap();
        m.create_unique_index("midc", &["v".to_string()], None).unwrap();
        m.create_unique_index("midc", &["w".to_string()], None).unwrap();

        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4).primary_key(),
            Column::new("v", DataType::Text).unique(),
            Column::new("w", DataType::Text).unique(),
        ]);
        let first = Tuple::new(vec![
            Value::Int4(1),
            Value::String("a".to_string()),
            Value::String("p".to_string()),
        ]);
        m.on_insert_tuple_collect_index_values("midc", 1, &schema, &first, RowState::NotStored)
            .unwrap();

        let second = Tuple::new(vec![
            Value::Int4(2),
            Value::String("a".to_string()),
            Value::String("q".to_string()),
        ]);
        let err = m
            .on_insert_tuple_collect_index_values("midc", 2, &schema, &second, RowState::NotStored)
            .expect_err("the duplicate on `v` must be reported");
        assert!(matches!(err, ArtIndexError::DuplicateKey(_)), "got {err:?}");

        assert!(
            !m.unique_key_exists("midc", &["id".to_string()], &[Value::Int4(2)]),
            "*** ART POISONED *** the PK entry taken before the refusal was not given back"
        );
        assert!(
            !m.unique_key_exists("midc", &["w".to_string()], &[Value::String("q".to_string())]),
            "*** ART POISONED *** the rejected row's key was inserted into the index after \
             the failing one"
        );
        assert!(m.unique_key_exists("midc", &["id".to_string()], &[Value::Int4(1)]));
        assert!(m.unique_key_exists("midc", &["w".to_string()], &[Value::String("p".to_string())]));

        let third = Tuple::new(vec![
            Value::Int4(2),
            Value::String("b".to_string()),
            Value::String("q".to_string()),
        ]);
        m.on_insert_tuple_collect_index_values("midc", 2, &schema, &third, RowState::NotStored)
            .expect("a legitimate row must not collide with the phantom keys of a rejected one");
    }

    /// `on_delete_tuple` traverses EVERY index of the table, including the ones
    /// registered after an index that had nothing to remove.
    ///
    /// NOTE on coverage: the delete twin's mid-loop `?` fired on
    /// `AdaptiveRadixTree::remove`, whose only error arms are
    /// `ArtIndexError::Internal` corruption reports ("Missing root node",
    /// "Inconsistent NodeN child") — unreachable through any public API, so this
    /// cannot induce the failure the way the insert tests above do. It pins the
    /// traversal itself (every entry gone, including the last index's), which is
    /// what the `?` removal preserves; the fix is otherwise defensive, and
    /// matches the rule its `HashMap` twin `on_delete` already documents.
    #[test]
    fn on_delete_tuple_visits_every_index() {
        use crate::Column;

        let m = ArtIndexManager::new();
        m.create_pk_index("del", &["id".to_string()]).unwrap();
        m.create_unique_index("del", &["v".to_string()], None).unwrap();
        m.create_unique_index("del", &["w".to_string()], None).unwrap();

        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4).primary_key(),
            Column::new("v", DataType::Text).unique(),
            Column::new("w", DataType::Text).unique(),
        ]);
        let row = Tuple::new(vec![
            Value::Int4(1),
            Value::String("a".to_string()),
            Value::String("p".to_string()),
        ]);
        m.on_insert_tuple("del", 1, &schema, &row).unwrap();

        m.on_delete_tuple("del", 1, &schema, &row).unwrap();

        assert!(!m.unique_key_exists("del", &["id".to_string()], &[Value::Int4(1)]));
        assert!(!m.unique_key_exists("del", &["v".to_string()], &[Value::String("a".to_string())]));
        assert!(
            !m.unique_key_exists("del", &["w".to_string()], &[Value::String("p".to_string())]),
            "the LAST index still holds an entry for the deleted row"
        );
    }

    // -----------------------------------------------------------------------
    // The UPDATE-shaped unique probe selects its index the same way the
    // ON CONFLICT arbiter does.
    // -----------------------------------------------------------------------

    /// `unique_key_taken_by_other_row` used to select its index by EXACT
    /// `Vec<String>` equality while `find_unique_conflict` used
    /// `column_sets_match`. The callers spell the columns as the CONSTRAINT
    /// RECORD (or the schema) spells them, not as the index was registered, so a
    /// constraint recorded with a different CASE or a different ORDER matched no
    /// index at all and the probe silently found nothing — fail-open on UPDATE.
    ///
    /// Re-ordering also has to reach the KEY: an ART key is the ordered
    /// concatenation of its columns, so a `(w, v)`-spelled probe has to be
    /// re-encoded in the index's `(v, w)` order or it looks up a key the tree
    /// can never hold.
    #[test]
    fn unique_key_taken_by_other_row_matches_a_differently_spelled_column_set() {
        let m = ArtIndexManager::new();
        m.create_unique_index("cs", &["v".to_string(), "w".to_string()], Some("cs_vw_key"))
            .unwrap();

        let mut owned = HashMap::new();
        owned.insert("v".to_string(), Value::String("a".to_string()));
        owned.insert("w".to_string(), Value::String("p".to_string()));
        m.on_insert("cs", 1, &owned).unwrap();

        let vw = vec!["v".to_string(), "w".to_string()];
        let wv = vec!["w".to_string(), "v".to_string()];
        let upper = vec!["V".to_string(), "W".to_string()];
        let taken = [Value::String("a".to_string()), Value::String("p".to_string())];
        let taken_swapped = [Value::String("p".to_string()), Value::String("a".to_string())];

        assert!(
            m.unique_key_taken_by_other_row("cs", &vw, &taken, None),
            "the exact spelling must still match"
        );
        assert!(
            m.unique_key_taken_by_other_row("cs", &upper, &taken, None),
            "*** FAIL-OPEN *** a constraint recorded in a different CASE matched no index"
        );
        assert!(
            m.unique_key_taken_by_other_row("cs", &wv, &taken_swapped, None),
            "*** FAIL-OPEN *** a constraint recorded in a different ORDER matched no index"
        );

        // A key nobody owns stays free in every spelling — the re-encode must
        // not smear one column's value onto another.
        let free = [Value::String("a".to_string()), Value::String("q".to_string())];
        let free_swapped = [Value::String("q".to_string()), Value::String("a".to_string())];
        assert!(!m.unique_key_taken_by_other_row("cs", &vw, &free, None));
        assert!(!m.unique_key_taken_by_other_row("cs", &wv, &free_swapped, None));
        // `(p, a)` read in the index's own order is NOT the stored `(a, p)`.
        assert!(!m.unique_key_taken_by_other_row("cs", &vw, &taken_swapped, None));

        // Excluding the owning row frees the key — in every spelling.
        assert!(!m.unique_key_taken_by_other_row("cs", &vw, &taken, Some(1)));
        assert!(!m.unique_key_taken_by_other_row("cs", &upper, &taken, Some(1)));
        assert!(!m.unique_key_taken_by_other_row("cs", &wv, &taken_swapped, Some(1)));
        // …but excluding a DIFFERENT row does not.
        assert!(m.unique_key_taken_by_other_row("cs", &upper, &taken, Some(99)));

        // A column set that is not this index's set still matches nothing.
        let v_only = ["v".to_string()];
        assert!(!m.unique_key_taken_by_other_row("cs", &v_only, &taken[..1], None));
    }

    // -----------------------------------------------------------------------
    // NULLs are DISTINCT under PK/UNIQUE (PostgreSQL `NULLS DISTINCT`)
    // -----------------------------------------------------------------------

    /// A NULL-bearing key must never reach an enforcing tree — through EVERY
    /// maintenance funnel.
    ///
    /// `Value::Null` encodes to the single byte `0x00`, so all NULLs in one
    /// column share a key. Offering that key to a PK/UNIQUE tree makes the
    /// second NULL row a "duplicate", which the all-or-nothing undo then
    /// punishes by stripping the row of the entries it legitimately owns.
    /// This pins the skip at the level it lives on, for all four funnels:
    /// `insert_row_indexes` (via `on_insert_tuple`), the batch twin
    /// (`on_insert_tuples`), the buffered/txn twin
    /// (`on_insert_tuple_collect_index_values`) and the `HashMap` shape
    /// (`on_insert`, which is also `on_update`'s re-insert half).
    ///
    /// FAILS on the pre-fix tree: every second NULL row comes back as
    /// `DuplicateKey` — and on the tree where the undo still fired for a row
    /// that was being stored, the row's PRIMARY KEY entry had been taken back by
    /// the time the caller saw it. Both halves of that (the skip, and the undo
    /// only on [`RowState::NotStored`]) are what keep this green.
    #[test]
    fn a_null_key_is_never_offered_to_an_enforcing_tree() {
        use crate::Column;

        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4).primary_key(),
            Column::new("v", DataType::Text).unique(),
        ]);
        let row = |id: i32| Tuple::new(vec![Value::Int4(id), Value::Null]);

        // --- tuple funnel (`on_insert_tuple` -> `insert_row_indexes`) --------
        let m = ArtIndexManager::new();
        m.create_pk_index("nt", &["id".to_string()]).unwrap();
        m.create_unique_index("nt", &["v".to_string()], None).unwrap();
        for id in 1..=3 {
            m.on_insert_tuple("nt", id as u64, &schema, &row(id))
                .unwrap_or_else(|e| panic!("NULL row {id} refused by the tuple funnel: {e}"));
            assert!(
                m.unique_key_exists("nt", &["id".to_string()], &[Value::Int4(id)]),
                "*** ROW UNINDEXED *** the PRIMARY KEY entry of NULL row {id} is missing"
            );
        }
        // A real duplicate on the same index is still refused.
        let dup = Tuple::new(vec![Value::Int4(9), Value::String("a".to_string())]);
        m.on_insert_tuple("nt", 9, &schema, &dup).unwrap();
        let dup2 = Tuple::new(vec![Value::Int4(10), Value::String("a".to_string())]);
        assert!(
            matches!(
                m.on_insert_tuple("nt", 10, &schema, &dup2),
                Err(ArtIndexError::DuplicateKey(_))
            ),
            "a genuine duplicate must still be refused — the skip is about NULL, not about the column"
        );

        // --- buffered/transactional twin ------------------------------------
        let m = ArtIndexManager::new();
        m.create_pk_index("nc", &["id".to_string()]).unwrap();
        m.create_unique_index("nc", &["v".to_string()], None).unwrap();
        for id in 1..=3 {
            m.on_insert_tuple_collect_index_values("nc", id as u64, &schema, &row(id), RowState::NotStored)
                .unwrap_or_else(|e| panic!("NULL row {id} refused by the transactional funnel: {e}"));
            assert!(
                m.unique_key_exists("nc", &["id".to_string()], &[Value::Int4(id)]),
                "*** ROW UNINDEXED *** the PRIMARY KEY entry of NULL row {id} is missing"
            );
        }

        // --- `HashMap` shape (also `on_update`'s re-insert half) ------------
        let m = ArtIndexManager::new();
        m.create_pk_index("nh", &["id".to_string()]).unwrap();
        m.create_unique_index("nh", &["v".to_string()], None).unwrap();
        for id in 1..=3 {
            let mut cv = HashMap::new();
            cv.insert("id".to_string(), Value::Int4(id));
            cv.insert("v".to_string(), Value::Null);
            m.on_insert("nh", id as u64, &cv)
                .unwrap_or_else(|e| panic!("NULL row {id} refused by the HashMap funnel: {e}"));
            assert!(m.unique_key_exists("nh", &["id".to_string()], &[Value::Int4(id)]));
        }
        // …and the delete half is symmetric: removing a NULL row must not
        // disturb anything (there was never a key to remove).
        let mut cv = HashMap::new();
        cv.insert("id".to_string(), Value::Int4(2));
        cv.insert("v".to_string(), Value::Null);
        m.on_delete("nh", 2, &cv).unwrap();
        assert!(
            m.unique_key_exists("nh", &["id".to_string()], &[Value::Int4(1)])
                && m.unique_key_exists("nh", &["id".to_string()], &[Value::Int4(3)]),
            "deleting a NULL-bearing row disturbed the other rows' entries"
        );
        assert!(!m.unique_key_exists("nh", &["id".to_string()], &[Value::Int4(2)]));

        // --- the UPDATE probe -----------------------------------------------
        // `UPDATE … SET v = NULL` when another row already holds NULL: the
        // probe must report the key as FREE (NULLs never conflict).
        assert!(
            !m.unique_key_taken_by_other_row("nh", &["v".to_string()], &[Value::Null], Some(3)),
            "*** SPURIOUS 23505 *** a NULL was reported as taken by another row"
        );
        assert!(!m.unique_key_taken_by_other_row("nh", &["v".to_string()], &[Value::Null], None));
    }

    /// Composite constraints follow the same rule: ANY NULL component makes the
    /// whole key non-enforcing (PostgreSQL's default `NULLS DISTINCT` on a
    /// multi-column unique index), while a fully non-NULL duplicate still
    /// rejects.
    #[test]
    fn a_composite_key_with_one_null_component_is_also_distinct() {
        use crate::Column;

        let m = ArtIndexManager::new();
        m.create_pk_index("cnp", &["id".to_string()]).unwrap();
        m.create_unique_index("cnp", &["v".to_string(), "w".to_string()], Some("cnp_vw_key"))
            .unwrap();

        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4).primary_key(),
            Column::new("v", DataType::Text),
            Column::new("w", DataType::Text),
        ]);
        let half_null = |id: i32| Tuple::new(vec![Value::Int4(id), Value::String("a".to_string()), Value::Null]);

        m.on_insert_tuple("cnp", 1, &schema, &half_null(1)).unwrap();
        m.on_insert_tuple("cnp", 2, &schema, &half_null(2))
            .expect("(a, NULL) twice is legal — one NULL component makes the key distinct");
        assert!(
            m.unique_key_exists("cnp", &["id".to_string()], &[Value::Int4(2)]),
            "*** ROW UNINDEXED *** the second (a, NULL) row lost its PRIMARY KEY entry"
        );

        // Fully non-NULL: still enforced.
        let full = |id: i32| {
            Tuple::new(vec![
                Value::Int4(id),
                Value::String("a".to_string()),
                Value::String("p".to_string()),
            ])
        };
        m.on_insert_tuple("cnp", 3, &schema, &full(3)).unwrap();
        assert!(
            matches!(
                m.on_insert_tuple("cnp", 4, &schema, &full(4)),
                Err(ArtIndexError::DuplicateKey(_))
            ),
            "a fully non-NULL composite duplicate must still be refused"
        );
        // …and the refusal cost row 4 exactly the entry it was refused.
        // `on_insert_tuple` is a `RowState::Stored` funnel (its caller has
        // already written the row), so the row KEEPS its primary key: taking it
        // back would hide a stored row from `WHERE id = 4` and leave the key
        // free for a second row to claim.
        assert!(
            m.unique_key_exists("cnp", &["id".to_string()], &[Value::Int4(4)]),
            "*** ROW UNINDEXED *** the stored row lost its PRIMARY KEY entry to a refusal on another index"
        );
        // The composite entry still belongs to the row that got there first.
        assert!(m.unique_key_exists("cnp", &["id".to_string()], &[Value::Int4(3)]));
        assert!(matches!(
            m.on_insert_tuple("cnp", 5, &schema, &full(5)),
            Err(ArtIndexError::DuplicateKey(_))
        ));
    }

    // -----------------------------------------------------------------------
    // `RowState::Stored`: the row is written whatever the ART answers, so a
    // refusal may cost it the ONE entry it was refused and NOTHING else.
    //
    // Three callers are in this state: `StorageEngine::insert_tuple_fast`
    // (`put()` then `on_insert_tuple`), `insert_prepared_tuples_fast_batch`
    // (COPY, `on_insert_tuples`, rows already committed) and the transactional
    // twin when `constraints_prechecked` is true (the caller writes the row
    // whatever comes back). All three pre-check PK/UNIQUE first, so a refusal
    // here means a duplicate raced past that check — the row is stored, and the
    // refusal has to be reported, not swallowed.
    // -----------------------------------------------------------------------

    /// `insert_tuple_fast`'s contract, modelled exactly (was
    /// `a_swallowed_refusal_costs_only_the_refused_row`, which asserted the
    /// OPPOSITE — that the stored row lost every entry including its primary
    /// key).
    ///
    /// The row is durable by the time `on_insert_tuple` runs, so the undo is not
    /// merely unnecessary, it is destructive: it takes the PRIMARY KEY entry of
    /// a row that stays in the heap. That row is then countable by a full scan,
    /// invisible to `SELECT … WHERE id = 3`, and its primary key is FREE — the
    /// next INSERT with `id = 3` is accepted and the table holds two rows with
    /// the same primary key.
    ///
    /// So the contract asserted here is: the refused row keeps its PK entry and
    /// every other unique entry, only the entry it was REFUSED is absent (and it
    /// belongs to the row that claimed the value first, which is still enforced
    /// against the next writer), the other rows are untouched, and the refusal
    /// comes back as an error the caller must report.
    #[test]
    fn a_stored_row_keeps_every_entry_but_the_refused_one() {
        use crate::Column;

        let m = ArtIndexManager::new();
        m.create_pk_index("pf", &["id".to_string()]).unwrap();
        m.create_unique_index("pf", &["v".to_string()], None).unwrap();
        m.create_unique_index("pf", &["w".to_string()], None).unwrap();

        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4).primary_key(),
            Column::new("v", DataType::Text).unique(),
            Column::new("w", DataType::Text).unique(),
        ]);
        let mk = |id: i32, v: &str, w: &str| {
            Tuple::new(vec![
                Value::Int4(id),
                Value::String(v.to_string()),
                Value::String(w.to_string()),
            ])
        };

        m.on_insert_tuple("pf", 1, &schema, &mk(1, "a", "p")).unwrap();
        m.on_insert_tuple("pf", 2, &schema, &mk(2, "b", "q")).unwrap();

        // Row 3 is STORED (its `put()` is above this call in `insert_tuple_fast`)
        // and collides with row 1 on the MIDDLE index.
        let err = m
            .on_insert_tuple("pf", 3, &schema, &mk(3, "a", "r"))
            .expect_err("the duplicate on `v` must be reported to the caller, not dropped");
        assert!(matches!(err, ArtIndexError::DuplicateKey(_)), "got {err:?}");
        let text = err.to_string();
        assert!(
            text.contains("row 3"),
            "the report must name the row an operator has to go and look at, got: {text}"
        );

        // The entry taken BEFORE the refusal is kept: the stored row is still
        // reachable by its primary key.
        assert!(
            m.unique_key_exists("pf", &["id".to_string()], &[Value::Int4(3)]),
            "*** ROW UNINDEXED *** the stored row lost its PRIMARY KEY entry to the undo: a full scan \
             still counts it, `WHERE id = 3` cannot find it, and `id = 3` is free for a second row"
        );
        // The indexes AFTER the refusing one are still maintained.
        assert!(
            m.unique_key_exists("pf", &["w".to_string()], &[Value::String("r".to_string())]),
            "*** ROW UNINDEXED *** the stored row is not findable by `w`, an index that never refused it"
        );
        // Only the refused entry is missing — and it still belongs to row 1.
        assert!(m.unique_key_exists("pf", &["v".to_string()], &[Value::String("a".to_string())]));
        assert!(
            !m.unique_key_taken_by_other_row("pf", &["v".to_string()], &[Value::String("a".to_string())], Some(1)),
            "the `v = 'a'` entry must still be row 1's — it was there first"
        );

        // Everyone else is untouched.
        for (id, v, w) in [(1, "a", "p"), (2, "b", "q")] {
            assert!(
                m.unique_key_exists("pf", &["id".to_string()], &[Value::Int4(id)])
                    && m.unique_key_exists("pf", &["v".to_string()], &[Value::String(v.to_string())])
                    && m.unique_key_exists("pf", &["w".to_string()], &[Value::String(w.to_string())]),
                "*** COLLATERAL DAMAGE *** row {id} lost an entry to another row's refusal"
            );
        }

        // The next writer of the refused VALUE is still rejected (the winner's
        // entry was never taken away)…
        assert!(
            matches!(
                m.on_insert_tuple("pf", 5, &schema, &mk(5, "a", "s")),
                Err(ArtIndexError::DuplicateKey(_))
            ),
            "*** UNENFORCED CONSTRAINT *** `v = 'a'` was handed out a third time"
        );
        // …and the next writer of the stored row's PRIMARY KEY is too.
        assert!(
            matches!(
                m.on_insert_tuple("pf", 6, &schema, &mk(3, "z", "t")),
                Err(ArtIndexError::DuplicateKey(_))
            ),
            "*** DUPLICATE PRIMARY KEY *** `id = 3` was accepted a second time: the stored row's PK entry \
             is missing from the index"
        );
        // The values the refused row does hold are NOT free either.
        assert!(
            matches!(
                m.on_insert_tuple("pf", 7, &schema, &mk(8, "y", "r")),
                Err(ArtIndexError::DuplicateKey(_))
            ),
            "*** UNENFORCED CONSTRAINT *** `w = 'r'` is held by the stored row and was handed out again"
        );
    }

    /// The same contract for the COPY batch funnel
    /// (`insert_prepared_tuples_fast_batch` -> `on_insert_tuples`): the rows are
    /// COMMITTED before ART maintenance runs, so a refused row keeps everything
    /// but the entry it was refused, the rows around it keep everything, and the
    /// refusal is surfaced (ERROR per row, first one returned) instead of being
    /// dropped at `debug!`.
    ///
    /// The previous version of this test asserted the opposite for the refused
    /// row itself — that it lost its PRIMARY KEY entry too, i.e. that a
    /// COMMITTED COPY row could end up unreachable by `WHERE pk = …` with its
    /// key free for the next INSERT to claim. "Costs only itself" now means what
    /// it says: one entry, on the one constraint it collided on.
    #[test]
    fn a_refused_row_inside_a_batch_costs_only_itself() {
        use crate::Column;

        let m = ArtIndexManager::new();
        m.create_pk_index("bt", &["id".to_string()]).unwrap();
        m.create_unique_index("bt", &["v".to_string()], None).unwrap();
        m.create_unique_index("bt", &["w".to_string()], None).unwrap();

        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4).primary_key(),
            Column::new("v", DataType::Text).unique(),
            Column::new("w", DataType::Text).unique(),
        ]);
        let mk = |id: i32, v: &str, w: &str| {
            Tuple::new(vec![
                Value::Int4(id),
                Value::String(v.to_string()),
                Value::String(w.to_string()),
            ])
        };

        // Row 2 collides with row 1 on `v`; rows 1 and 3 are clean. Every row of
        // the batch is already durable.
        let rows = vec![
            (1u64, mk(1, "a", "p")),
            (2u64, mk(2, "a", "q")),
            (3u64, mk(3, "b", "s")),
        ];
        let outcome = m.on_insert_tuples("bt", &schema, &rows);

        // The clean rows are FULLY indexed — the refusal did not stop the loop
        // and did not take anything from them.
        for (id, v, w) in [(1, "a", "p"), (3, "b", "s")] {
            assert!(
                m.unique_key_exists("bt", &["id".to_string()], &[Value::Int4(id)])
                    && m.unique_key_exists("bt", &["v".to_string()], &[Value::String(v.to_string())])
                    && m.unique_key_exists("bt", &["w".to_string()], &[Value::String(w.to_string())]),
                "*** COLLATERAL DAMAGE *** batch row {id} is missing an entry"
            );
        }

        // The refused row is COMMITTED, so it keeps its primary key and the
        // entry of the index that never refused it.
        assert!(
            m.unique_key_exists("bt", &["id".to_string()], &[Value::Int4(2)]),
            "*** ROW UNINDEXED *** the committed batch row lost its PRIMARY KEY entry: a full scan still \
             counts it, `WHERE id = 2` cannot find it, and `id = 2` is free for a second row"
        );
        assert!(
            m.unique_key_exists("bt", &["w".to_string()], &[Value::String("q".to_string())]),
            "*** ROW UNINDEXED *** the committed batch row is not findable by `w`, which never refused it"
        );
        // Only the refused entry is absent, and it is row 1's.
        assert!(
            !m.unique_key_taken_by_other_row("bt", &["v".to_string()], &[Value::String("a".to_string())], Some(1)),
            "the `v = 'a'` entry must still be row 1's"
        );

        // A later writer of any of those values is rejected: nothing was freed.
        for (id, v, w, what) in [
            (4, "c", "q", "`w = 'q'`, held by the committed batch row"),
            (2, "d", "z", "`id = 2`, the committed batch row's PRIMARY KEY"),
            (5, "a", "y", "`v = 'a'`, held by batch row 1"),
        ] {
            assert!(
                matches!(
                    m.on_insert_tuple("bt", 90 + id as u64, &schema, &mk(id, v, w)),
                    Err(ArtIndexError::DuplicateKey(_))
                ),
                "*** UNENFORCED CONSTRAINT *** {what} was handed out again"
            );
        }

        // And the batch SURFACED the refusal instead of dropping it at `debug!`:
        // the caller has to be able to tell the operator a duplicate is stored.
        let err = outcome.expect_err("a per-row refusal in a committed batch must be reported");
        let text = err.to_string();
        assert!(
            text.contains("row 2"),
            "the report must name the refused row, got: {text}"
        );
    }

    /// The batch funnel with NULLs: a COPY of many rows carrying NULL in a
    /// nullable UNIQUE column must index every one of them by primary key.
    ///
    /// FAILS on the pre-fix tree: rows 2..n are refused on the (encoded NULL)
    /// UNIQUE key and the undo takes their PRIMARY KEY entries back, so a COPY
    /// leaves most of its rows invisible to indexed lookups.
    #[test]
    fn a_batch_of_null_rows_is_fully_indexed() {
        use crate::Column;

        let m = ArtIndexManager::new();
        m.create_pk_index("bn", &["id".to_string()]).unwrap();
        m.create_unique_index("bn", &["v".to_string()], None).unwrap();

        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4).primary_key(),
            Column::new("v", DataType::Text).unique(),
        ]);
        let rows: Vec<(RowId, Tuple)> = (1..=5)
            .map(|id| (id as u64, Tuple::new(vec![Value::Int4(id), Value::Null])))
            .collect();
        m.on_insert_tuples("bn", &schema, &rows).unwrap();

        for id in 1..=5 {
            assert!(
                m.unique_key_exists("bn", &["id".to_string()], &[Value::Int4(id)]),
                "*** ROW UNINDEXED *** batch NULL row {id} lost its PRIMARY KEY entry"
            );
        }
    }

    /// sprinter fa2d11f140fe: `stored_duplicate_error` labels a stored
    /// DUPLICATE, and must relabel nothing else. A NULL primary key and a
    /// corrupt-tree `Internal` are not duplicates, and
    /// `StorageEngine::note_index_maintenance_failure` picks both its severity
    /// and its recovery advice off exactly this variant.
    ///
    /// FAILS on the pre-fix tree: every kind came back as `DuplicateKey`
    /// carrying the "the table now holds a duplicate" label.
    #[test]
    fn stored_duplicate_error_relabels_only_a_duplicate_key() {
        let null_pk = ArtIndexManager::stored_duplicate_error("t_pkey", 7, &ArtIndexError::NullPrimaryKey);
        assert_eq!(
            null_pk,
            ArtIndexError::NullPrimaryKey,
            "*** RELABELLED *** a NULL primary key was reported as a stored duplicate"
        );

        let corrupt = ArtIndexError::Internal("corrupt node".to_string());
        let internal = ArtIndexManager::stored_duplicate_error("t_pkey", 7, &corrupt);
        assert_eq!(
            internal, corrupt,
            "*** RELABELLED *** a corrupt-tree error was reported as a stored duplicate"
        );

        // Control: a genuine duplicate still gets the stored-duplicate label,
        // with the index, the row and the "stored anyway" fact in the message.
        let refusal = ArtIndexError::DuplicateKey("v = 1".to_string());
        let dup = ArtIndexManager::stored_duplicate_error("t_v_unique", 9, &refusal);
        assert!(
            matches!(dup, ArtIndexError::DuplicateKey(_)),
            "a genuine duplicate lost its DuplicateKey kind"
        );
        let message = dup.to_string();
        assert!(message.contains("t_v_unique"), "{message}");
        assert!(message.contains("row 9"), "{message}");
        assert!(message.contains("stored anyway"), "{message}");
        assert!(message.contains("v = 1"), "{message}");
    }

    #[test]
    fn fk_indexes_and_unique_indexes_resolve_moved_table_under_rename_create() {
        use super::super::ddl_journal::{self, DdlJournal, StatementRecord};
        use super::super::table_moves::{StagedRename, TableChange};
        use super::super::StorageEngine;

        let engine = StorageEngine::open_in_memory(&crate::Config::in_memory()).unwrap();
        let manager = ArtIndexManager::new();
        let uq_old = manager
            .create_constraint_unique_index("c", &["code".into()], Some("c_uq"))
            .unwrap();
        let fk_old = manager
            .create_fk_index("c", &["pid".into()], "p", &["id".into()], Some("c_fk"))
            .unwrap();

        let journal = Arc::new(DdlJournal::new(1));
        let staged = StagedRename::prepare(&engine, &journal, "c", "c2").unwrap();
        journal
            .record_statement(
                &engine,
                StatementRecord {
                    table_changes: vec![TableChange::Renamed(staged)],
                    ..Default::default()
                },
            )
            .unwrap();

        let created_priv = journal.private_art_name("c");
        let uq_new = manager
            .create_constraint_unique_index(&created_priv, &["code".into()], Some("c_uq"))
            .unwrap();
        let fk_new = manager
            .create_fk_index(&created_priv, &["pid".into()], "p", &["id".into()], Some("c_fk"))
            .unwrap();
        journal
            .record_statement(
                &engine,
                StatementRecord {
                    table_changes: vec![TableChange::Created {
                        table: "c".to_string(),
                        art: created_priv,
                        fk_uid_start: 0,
                    }],
                    ..Default::default()
                },
            )
            .unwrap();

        let _guard = ddl_journal::bind(journal);
        assert_eq!(manager.fk_indexes_for_constraint("c2", "c_fk"), vec![fk_old]);
        assert_eq!(manager.unique_indexes_on_columns("c2", &["code".into()]), vec![uq_old]);
        assert_eq!(manager.fk_indexes_for_constraint("c", "c_fk"), vec![fk_new]);
        assert_eq!(manager.unique_indexes_on_columns("c", &["code".into()]), vec![uq_new]);
    }
}

#[cfg(test)]
pub(crate) fn test_after_cardinality_probe(table: &str, count: usize) {
    count_publication_tests::after_cardinality_probe(table, count);
}

#[cfg(test)]
pub(crate) fn test_before_cardinality_enrollment(table: &str) {
    count_publication_tests::before_cardinality_enrollment(table);
}

#[cfg(test)]
pub(crate) fn test_at_cardinality_enrollment_attempt(table: &str) {
    count_publication_tests::at_cardinality_enrollment_attempt(table);
}

#[cfg(test)]
#[path = "../count_publication_tests.rs"]
mod count_publication_tests;
