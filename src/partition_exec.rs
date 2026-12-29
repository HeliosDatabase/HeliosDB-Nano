//! Statements on partitioned tables: the DDL that declares them, and the DML
//! that goes through them.
//!
//! * `CREATE TABLE … PARTITION BY`, `CREATE TABLE … PARTITION OF`,
//!   `ALTER TABLE … ATTACH | DETACH PARTITION` write the partition catalog
//!   (`storage::partition_catalog`) in the statement's own DDL batch.
//! * `INSERT`, `UPDATE`, `DELETE` and `TRUNCATE` whose target is a partitioned
//!   table are turned into statements on its partitions
//!   ([`EmbeddedDatabase::partition_dml`]): an inserted row goes to the
//!   partition its key routes to, an update or delete runs on every partition
//!   its WHERE clause does not exclude, an update of the partition key moves
//!   the row. The statements on the partitions run in the caller's
//!   transaction, so the whole statement commits or fails as one.
//! * `ALTER TABLE t PARTITION BY …` turns an existing table into a partitioned
//!   one whose rows stay where they are until `ALTER TABLE t REDISTRIBUTE`
//!   moves them into partitions.
//!
//! A write straight to a partition is checked by the partition's implicit
//! bound constraint (`sql::partition::eval_partition_check`).

use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::rc::Rc;
use std::sync::Arc;

use crate::partition_end_exec::WaitingRow;
use crate::partition_move_exec::{Landing, LeftRows};
use crate::sql::logical_plan::{
    AlterColumnAction, IndexOption, LogicalExpr, LogicalPlan, ReturningItem, TableConstraint,
};
use crate::sql::partition::{
    self, extract_partition_by, parse_bound, KeyDatum, PartitionBound, PartitionKey, PartitionStrategy,
    RelationNames, BOUND_CONSTRAINT_NAME, PARENT_CONSTRAINT_NAME,
};
use crate::sql::partition_transform;
use crate::sql::trigger_exec::TriggerOp;
use crate::storage::partition_catalog::{self as catalog, PartitionKeyRecord, PartitionedTable};
use crate::user_code::{CellSetAside, SetAside};
use crate::{sql, storage, EmbeddedDatabase, Error, Result, Schema, SessionNotice, Tuple, Value};

thread_local! {
    /// Tables whose own storage the running statement addresses: a statement
    /// on one of them is not turned into statements on its partitions.
    static OWN_STORAGE: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    /// The next statement on a partitioned table is `ALTER TABLE … REDISTRIBUTE`.
    static REDISTRIBUTE: Cell<bool> = const { Cell::new(false) };
    /// True while a partitioned table's DDL is propagating to its child partitions.
    static PROPAGATING: Cell<bool> = const { Cell::new(false) };
    /// Root partitioned table name when `ON CONFLICT DO UPDATE` runs through a parent.
    static PARTITION_UPSERT_ROOT: RefCell<Option<String>> = const { RefCell::new(None) };
    /// Suppress delete-side FK enforcement/actions while a cross-partition move
    /// (`UPDATE` changing the partition key, `REDISTRIBUTE`, or `ON CONFLICT DO UPDATE`
    /// move) deletes the row from its source partition before reinserting it.
    static SUPPRESS_DELETE_FK_FOR_PARTITION_MOVE: Cell<bool> = const { Cell::new(false) };
    /// See [`LeavingRows`].
    static LEAVING: RefCell<Option<Rc<LeavingRows>>> = const { RefCell::new(None) };
    /// The partition that is being created by the engine, and who will own it: nobody else
    /// can tell the partitions below it.
    static NEW_PARTITION: RefCell<Option<(String, Option<String>)>> = const { RefCell::new(None) };
    /// See [`InternalPartition`].
    static INTERNAL_PARTITION: Cell<bool> = const { Cell::new(false) };
    /// See [`WaitingForPartitions`]: the partitions, whether there are any, whether one came
    /// since the last attempt, and whether the attempt that runs has yet to lock for them.
    static NEEDS_PARTITION: RefCell<Vec<NeededPartition>> = const { RefCell::new(Vec::new()) };
    static ANY_NEEDS_PARTITION: Cell<bool> = const { Cell::new(false) };
    static NEWLY_NEEDS_PARTITION: Cell<bool> = const { Cell::new(false) };
    static LOCK_FOR_PARTITION: Cell<bool> = const { Cell::new(false) };
    /// See [`KeyWithoutPartitionColumns`].
    static ANY_UNIQUE_KEY: Cell<bool> = const { Cell::new(false) };
    /// See [`EmptyClusterCreation`].
    static EMPTY_CLUSTER_CREATION: Cell<bool> = const { Cell::new(false) };
}

/// What this module tells the statements below it ([`crate::user_code`]).
pub type SetAsideForUserCode = (
    SetAside<Vec<String>>,
    SetAside<Option<String>>,
    SetAside<Option<Rc<LeavingRows>>>,
    [CellSetAside<bool>; 6],
);

pub fn set_aside_for_user_code() -> SetAsideForUserCode {
    (
        SetAside::of(&OWN_STORAGE),
        SetAside::of(&PARTITION_UPSERT_ROOT),
        SetAside::of(&LEAVING),
        [
            CellSetAside::of(&REDISTRIBUTE),
            CellSetAside::of(&PROPAGATING),
            CellSetAside::of(&SUPPRESS_DELETE_FK_FOR_PARTITION_MOVE),
            CellSetAside::of(&INTERNAL_PARTITION),
            CellSetAside::of(&ANY_UNIQUE_KEY),
            CellSetAside::of(&EMPTY_CLUSTER_CREATION),
        ],
    )
}

/// The rows that need a partition which is not there.
#[derive(Clone)]
pub enum RowsWithout {
    /// Those with this partition key.
    Key(Vec<KeyDatum>),
    /// Those that go where this partition of the referenced table is mirrored.
    Mirror(String),
}

impl RowsWithout {
    fn have_one_in(&self, table: &PartitionedTable) -> bool {
        match self {
            Self::Key(key) => table.route_active_write(key).is_some(),
            Self::Mirror(leaf) => table.mirror_of(leaf).is_some(),
        }
    }
}

/// A partition that a statement could not make.
#[derive(Clone)]
struct NeededPartition {
    table: String,
    name: String,
    rows: RowsWithout,
    /// It lacked one of the same table before that.
    again: bool,
}

/// The partitions a statement needs and could not lock the tables for, because another
/// statement that holds them wants the same: it lets go of everything and runs again, and
/// then locks them before it reads anything ([`EmbeddedDatabase::partition_lock_noted`]).
/// Lives as long as the statement with all its attempts.
#[must_use]
pub struct WaitingForPartitions(());

impl WaitingForPartitions {
    #[inline]
    pub(crate) fn none() -> Self {
        Self(())
    }

    /// The statement runs again. `true` when the attempt before found something else to wait
    /// for.
    pub(crate) fn run_again(&self) -> bool {
        LOCK_FOR_PARTITION.with(|lock| lock.set(ANY_NEEDS_PARTITION.with(Cell::get)));
        NEWLY_NEEDS_PARTITION.with(|newly| newly.replace(false))
    }

    fn note(needed: NeededPartition) {
        NEEDS_PARTITION.with(|noted| {
            let mut noted = noted.borrow_mut();
            match noted.iter_mut().find(|known| known.table == needed.table) {
                Some(known) if known.again => return,
                Some(known) => *known = NeededPartition { again: true, ..needed },
                None => noted.push(needed),
            }
            ANY_NEEDS_PARTITION.with(|any| any.set(true));
            NEWLY_NEEDS_PARTITION.with(|newly| newly.set(true));
        });
    }
}

impl Drop for WaitingForPartitions {
    #[inline]
    fn drop(&mut self) {
        if ANY_NEEDS_PARTITION.with(|any| any.replace(false)) {
            NEEDS_PARTITION.with(|noted| noted.borrow_mut().clear());
            NEWLY_NEEDS_PARTITION.with(|newly| newly.set(false));
            LOCK_FOR_PARTITION.with(|lock| lock.set(false));
        }
    }
}

/// Is `e` the refusal of a value that another row has in a unique key?
pub fn is_duplicate_key(e: &Error) -> bool {
    matches!(e, Error::ConstraintViolation(_)) && crate::protocol::postgres::handler::sqlstate_for_error(e) == "23505"
}

/// An UPDATE of a partitioned table runs on its partitions, and a row can be for another
/// one afterwards. The partition's UPDATE finds such a row and leaves it as it is; then a
/// DELETE takes the ones that were found out of their partitions, and they are stored again
/// through the table of the statement.
///
/// A row that stays, but whose new unique key is still that of another row, waits: that row
/// may be giving it up in the same statement. It is updated like any other, only later
/// ([`EmbeddedDatabase::partition_store_waiting`]).
#[derive(Default)]
pub struct LeavingRows {
    /// By the partition that holds them.
    from: RefCell<BTreeMap<String, LeavingOne>>,
    /// Those that wait, by their partition.
    waiting: RefCell<BTreeMap<String, Vec<WaitingRow>>>,
    /// They are taken out now.
    taking_out: Cell<bool>,
}

/// The [`LeavingRows`] of one partition.
#[derive(Default)]
struct LeavingOne {
    rows: Vec<LeavingRow>,
    /// The numbers of those that are out.
    taken_out: HashSet<u64>,
}

struct LeavingRow {
    before: Tuple,
    /// In the columns of the partition it leaves. `None`: a trigger does not want it stored.
    after: Option<Tuple>,
}

impl LeavingRows {
    fn active(taking_out: bool) -> Option<Rc<Self>> {
        LEAVING.with(|leaving| {
            let leaving = leaving.borrow();
            leaving
                .as_ref()
                .filter(|rows| rows.taking_out.get() == taking_out)
                .cloned()
        })
    }

    /// For an UPDATE of one partition: where the rows go that are for another one, when the
    /// statement is on a table above and can move any.
    pub(crate) fn to_find() -> Option<Rc<Self>> {
        Self::active(false)
    }

    /// For a DELETE: the only rows it is about, when it is there to take these out.
    pub(crate) fn to_take_out() -> Option<Rc<Self>> {
        Self::active(true)
    }

    pub(crate) fn found(&self, partition: &str, before: Tuple, after: Tuple) {
        let row = LeavingRow {
            before,
            after: Some(after),
        };
        let mut from = self.from.borrow_mut();
        if let Some(leaving) = from.get_mut(partition) {
            leaving.rows.push(row);
        } else {
            from.entry(partition.to_string()).or_default().rows.push(row);
        }
    }

    pub(crate) fn wait(&self, partition: &str, mut rows: Vec<WaitingRow>) {
        let mut waiting = self.waiting.borrow_mut();
        waiting.entry(partition.to_string()).or_default().append(&mut rows);
    }

    /// The rows found in `partition`, as they are stored.
    pub(crate) fn of(&self, partition: &str) -> Vec<Tuple> {
        let from = self.from.borrow();
        from.get(partition)
            .map(|leaving| leaving.rows.iter().map(|row| row.before.clone()).collect())
            .unwrap_or_default()
    }

    pub(crate) fn took_out(&self, partition: &str, row_id: u64) {
        if let Some(leaving) = self.from.borrow_mut().get_mut(partition) {
            leaving.taken_out.insert(row_id);
        }
    }
}

/// Rows for a partitioned table, and which of its partitions each is for.
struct RoutedRows<'t> {
    /// The table: with the partitions that were created for these rows, if any were.
    table: Cow<'t, PartitionedTable>,
    columns: Vec<String>,
    rows: Vec<Vec<LogicalExpr>>,
    /// For each row, the position of its partition in `table`.
    targets: Vec<usize>,
    /// The table's BEFORE INSERT ROW triggers have fired.
    fired_before_insert: bool,
}

/// [`LeavingRows`] are looked for or taken out until this drops.
#[must_use]
struct LeavingRowsGuard(Option<Rc<LeavingRows>>);

impl LeavingRowsGuard {
    fn enter(rows: &Rc<LeavingRows>) -> Self {
        Self(LEAVING.with(|leaving| leaving.replace(Some(Rc::clone(rows)))))
    }
}

impl Drop for LeavingRowsGuard {
    fn drop(&mut self) {
        LEAVING.with(|leaving| *leaving.borrow_mut() = self.0.take());
    }
}

struct SuppressDeleteFkForPartitionMoveGuard(bool);

impl SuppressDeleteFkForPartitionMoveGuard {
    fn enter() -> Self {
        Self(SUPPRESS_DELETE_FK_FOR_PARTITION_MOVE.with(|f| f.replace(true)))
    }
}

impl Drop for SuppressDeleteFkForPartitionMoveGuard {
    fn drop(&mut self) {
        SUPPRESS_DELETE_FK_FOR_PARTITION_MOVE.with(|f| f.set(self.0));
    }
}

/// True while a cross-partition row move is removing the row from its source partition.
pub(crate) fn is_suppress_delete_fk_for_partition_move() -> bool {
    SUPPRESS_DELETE_FK_FOR_PARTITION_MOVE.with(Cell::get)
}

pub(crate) fn to_logical_referential_action(
    action: sql::constraints::ReferentialAction,
) -> sql::logical_plan::ReferentialAction {
    match action {
        sql::constraints::ReferentialAction::NoAction => sql::logical_plan::ReferentialAction::NoAction,
        sql::constraints::ReferentialAction::Restrict => sql::logical_plan::ReferentialAction::Restrict,
        sql::constraints::ReferentialAction::Cascade => sql::logical_plan::ReferentialAction::Cascade,
        sql::constraints::ReferentialAction::SetNull => sql::logical_plan::ReferentialAction::SetNull,
        sql::constraints::ReferentialAction::SetDefault => sql::logical_plan::ReferentialAction::SetDefault,
    }
}

fn same_fk_definition(a: &sql::ForeignKeyConstraint, b: &sql::ForeignKeyConstraint) -> bool {
    a.references_table.eq_ignore_ascii_case(&b.references_table)
        && a.columns.len() == b.columns.len()
        && a.columns
            .iter()
            .zip(b.columns.iter())
            .all(|(x, y)| x.eq_ignore_ascii_case(y))
        && a.references_columns.len() == b.references_columns.len()
        && a.references_columns
            .iter()
            .zip(b.references_columns.iter())
            .all(|(x, y)| x.eq_ignore_ascii_case(y))
        && a.on_delete == b.on_delete
        && a.on_update == b.on_update
}

fn non_colliding_fk_name(constraints: &sql::TableConstraints, table: &str, desired: &str) -> String {
    let exists = |cand: &str| {
        constraints
            .foreign_keys
            .iter()
            .map(|c| c.name.as_str())
            .chain(constraints.check_constraints.iter().map(|c| c.name.as_str()))
            .chain(constraints.unique_constraints.iter().map(|c| c.name.as_str()))
            .any(|name| name.eq_ignore_ascii_case(cand))
    };
    if !exists(desired) {
        return desired.to_string();
    }
    for n in 1u32.. {
        let candidate = format!("{}_{}_{n}", display_name(table), desired);
        if !exists(&candidate) {
            return candidate;
        }
    }
    unreachable!()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DetachMode {
    Plain,
    Concurrently,
    Finalize,
}

struct PartitionUpsertRootGuard(Option<String>);

impl PartitionUpsertRootGuard {
    fn enter(root: String) -> Self {
        let prev = PARTITION_UPSERT_ROOT.with(|r| r.replace(Some(root)));
        Self(prev)
    }
}

impl Drop for PartitionUpsertRootGuard {
    fn drop(&mut self) {
        let prev = self.0.take();
        PARTITION_UPSERT_ROOT.with(|r| *r.borrow_mut() = prev);
    }
}

pub(crate) fn active_partition_upsert_root() -> Option<String> {
    PARTITION_UPSERT_ROOT.with(|r| r.borrow().clone())
}

/// While it lives, the engine creates partitions on this thread that no user could write.
pub struct InternalPartition(bool);

impl InternalPartition {
    pub(crate) fn enter() -> Self {
        Self(INTERNAL_PARTITION.with(|f| f.replace(true)))
    }

    pub(crate) fn is_active() -> bool {
        INTERNAL_PARTITION.with(Cell::get)
    }
}

impl Drop for InternalPartition {
    fn drop(&mut self) {
        INTERNAL_PARTITION.with(|f| f.set(self.0));
    }
}

/// Scoped guard for `R-8` empty curve cluster creation under `lock_shared(parent)`:
/// creates empty child partitions without taking `EXCLUSIVE` on `parent` or
/// `fk.references_table`.
pub struct EmptyClusterCreation(bool);

impl EmptyClusterCreation {
    pub(crate) fn enter() -> Self {
        Self(EMPTY_CLUSTER_CREATION.with(|f| f.replace(true)))
    }
}

impl Drop for EmptyClusterCreation {
    fn drop(&mut self) {
        EMPTY_CLUSTER_CREATION.with(|f| f.set(self.0));
    }
}

pub fn is_empty_cluster_creation() -> bool {
    EMPTY_CLUSTER_CREATION.with(Cell::get)
}

/// While it lives, a unique index on a partitioned table may leave out the partition key:
/// the partitions share its keys (`partition_keys_exec`).
pub struct KeyWithoutPartitionColumns(bool);

impl KeyWithoutPartitionColumns {
    pub(crate) fn allow() -> Self {
        Self(ANY_UNIQUE_KEY.with(|f| f.replace(true)))
    }
}

impl Drop for KeyWithoutPartitionColumns {
    fn drop(&mut self) {
        ANY_UNIQUE_KEY.with(|f| f.set(self.0));
    }
}

struct OwnStorage;

impl OwnStorage {
    fn enter(table: &str) -> Self {
        OWN_STORAGE.with(|t| t.borrow_mut().push(table.to_string()));
        OwnStorage
    }

    fn is(table: &str) -> bool {
        OWN_STORAGE.with(|t| t.borrow().iter().any(|n| n == table))
    }
}

impl Drop for OwnStorage {
    fn drop(&mut self) {
        OWN_STORAGE.with(|t| {
            t.borrow_mut().pop();
        });
    }
}

struct Propagating(bool);

impl Propagating {
    fn enter() -> Self {
        Propagating(PROPAGATING.with(|p| p.replace(true)))
    }
}

impl Drop for Propagating {
    fn drop(&mut self) {
        PROPAGATING.with(|p| p.set(self.0));
    }
}

/// True while a partitioned table's DDL is propagating to its child partitions.
pub(crate) fn is_propagating_partition_ddl() -> bool {
    PROPAGATING.with(Cell::get)
}

/// What a `CREATE TABLE` adds to the partition catalog.
pub struct PartitionCreate<'a> {
    /// The statement's plan with the partition's inherited definitions and
    /// the implicit constraint.
    pub(crate) plan: LogicalPlan,
    key: Option<PartitionKeyRecord>,
    partition_of: Option<(String, String)>,
    /// Inherited foreign keys to link in `meta:partfk:` on commit: `(child_fk, parent_table, parent_fk)`.
    inherited_fks: Vec<(String, String, String)>,
    /// `… PARTITION OF parent`: the parent's catalog lock, taken before the
    /// bound is checked against the other partitions and held until this
    /// value drops, after the statement's records are written. Concurrent
    /// statements that add or remove partitions of the parent wait for it.
    _parent_lock: Option<ParentLock<'a>>,
}

impl PartitionCreate<'_> {
    pub(crate) fn is_partition_child(&self) -> bool {
        self.partition_of.is_some()
    }

    /// Does the statement create a partitioned table?
    pub(crate) fn is_partitioned(&self) -> bool {
        self.key.is_some()
    }

    pub(crate) fn parent_table(&self) -> Option<&str> {
        self.partition_of.as_ref().map(|(p, _)| p.as_str())
    }

    pub(crate) fn reference_spec(&self) -> Option<&partition::ReferencePartitionSpec> {
        self.key.as_ref().and_then(|k| k.reference_spec.as_ref())
    }

    /// How the new table itself is partitioned.
    pub(crate) fn key_record(&self) -> Option<&PartitionKeyRecord> {
        self.key.as_ref()
    }
}

/// A table's catalog lock, held by a statement that changes its partitions.
pub struct ParentLock<'a> {
    // In this order: the lock is let go before the scope that owns it ends.
    _guard: storage::branch_catalog::MainDdlGuard,
    _scope: storage::table_locks::StatementLockScope<'a>,
}

fn remap_partition_targets(targets: &mut [usize], prev: &PartitionedTable, next: &PartitionedTable) {
    for t in targets {
        if let Some(old_name) = prev.partitions.get(*t).map(|p| p.name.as_str()) {
            if let Some(new_idx) = next.partitions.iter().position(|p| p.name == old_name) {
                *t = new_idx;
            }
        }
    }
}

pub fn quote_ident(name: &str) -> String {
    name.split('.')
        .map(|part| format!("\"{}\"", part.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(".")
}

/// The table with the catalog key `name` in SQL text, with its schema: no search path
/// makes it another table.
pub fn internal_name(name: &str) -> String {
    if name.contains('.') {
        quote_ident(name)
    } else {
        quote_ident(&format!("public.{name}"))
    }
}

pub(crate) fn display_name(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

/// Name of the index a partition gets for index `index` of its partitioned table.
fn partition_index_name(partition: &str, index: &str) -> String {
    format!("{}_{}", display_name(partition), index)
}

/// The names the copy of `index` on `partition` may get, in the order they are tried: it
/// gets the first that is free.
pub fn partition_index_names(partition: &str, index: &str) -> impl Iterator<Item = String> {
    let name = partition_index_name(partition, index);
    std::iter::once(name.clone()).chain((1_u32..).map(move |n| format!("{name}{n}")))
}

/// Do the two definitions, whichever tables they are of, make the same index?
pub fn makes_the_same_index(a: &storage::PersistedIndexDefinition, b: &storage::PersistedIndexDefinition) -> bool {
    let shape = |d: &storage::PersistedIndexDefinition| {
        let family = storage::index_family(d.index_type.as_deref());
        let is_vector = family == Some(storage::IndexFamily::Vector);
        let metric = d.options.iter().find_map(|o| match o {
            IndexOption::DistanceMetric(metric) => Some(match metric.to_ascii_lowercase().as_str() {
                "euclidean" => "l2".to_string(),
                "inner_product" => "ip".to_string(),
                other => other.to_string(),
            }),
            _ => None,
        });
        let metric = metric.or_else(|| is_vector.then(|| "l2".to_string()));
        let mut shape = storage::index_form::IndexShape::of(&d.column_name, d.index_type.as_deref(), &d.options);
        // One tree serves these methods, and a stored definition says `art` for each.
        if shape.is_tree_method() {
            shape.method = "btree".to_string();
        } else if is_vector {
            // It says how the index was built.
            shape.method = "hnsw".to_string();
        }
        (shape, metric)
    };
    shape(a) == shape(b)
}

/// The whole key of a `CREATE UNIQUE INDEX`, `None` for an index that is not unique.
fn unique_index_key(options: &[IndexOption], column_name: &str) -> Option<Vec<String>> {
    if !options.iter().any(|o| matches!(o, IndexOption::Unique(true))) {
        return None;
    }
    options
        .iter()
        .find_map(|o| match o {
            IndexOption::UniqueColumns(columns) if !columns.is_empty() => Some(columns.clone()),
            _ => None,
        })
        .or_else(|| Some(vec![column_name.to_string()]))
}

/// Does the unique key `key` contain all of `columns`?
pub fn contains_columns(key: &[String], columns: &[String]) -> bool {
    columns.iter().all(|c| key.iter().any(|k| k.eq_ignore_ascii_case(c)))
}

/// The refusal of a unique key that partitions would share, in a statement on a branch:
/// only main has the indexes by which each partition is asked for it.
pub fn unique_key_shared_on_branch(what: &str) -> Error {
    partition::unsupported(format!(
        "{what} constraint on a branch that does not contain the columns the table is partitioned by"
    ))
}

pub(crate) fn same_columns(a: &[String], b: &[String]) -> bool {
    a.len() == b.len() && a.iter().all(|x| b.iter().any(|y| y.eq_ignore_ascii_case(x)))
}

/// The keys a table enforces, as `(columns, is the primary key)`. A key is
/// recorded with the table's constraints, or only on its columns (a key added
/// by `ALTER TABLE … ADD PRIMARY KEY` is): both are read.
pub(crate) fn table_keys(schema: &Schema, constraints: &sql::TableConstraints) -> Vec<(Vec<String>, bool)> {
    let mut keys: Vec<(Vec<String>, bool)> = Vec::new();
    let flagged: Vec<String> = schema
        .columns
        .iter()
        .filter(|c| c.primary_key)
        .map(|c| c.name.clone())
        .collect();
    let primary = constraints
        .unique_constraints
        .iter()
        .filter(|u| u.is_primary_key)
        .max_by_key(|u| u.columns.len());
    match primary {
        Some(pk) if pk.columns.len() >= flagged.len() => keys.push((pk.columns.clone(), true)),
        _ if !flagged.is_empty() => keys.push((flagged, true)),
        Some(pk) => keys.push((pk.columns.clone(), true)),
        None => {}
    }
    let others = constraints
        .unique_constraints
        .iter()
        .filter(|u| !u.is_primary_key)
        .map(|u| u.columns.clone())
        .chain(
            schema
                .columns
                .iter()
                .filter(|c| c.unique && !c.primary_key)
                .map(|c| vec![c.name.clone()]),
        );
    for columns in others {
        if !keys.iter().any(|(known, _)| same_columns(known, &columns)) {
            keys.push((columns, false));
        }
    }
    keys
}

fn plan_table_name(plan: &LogicalPlan) -> Option<String> {
    match plan {
        LogicalPlan::Scan { table_name, .. }
        | LogicalPlan::FilteredScan { table_name, .. }
        | LogicalPlan::Insert { table_name, .. }
        | LogicalPlan::InsertSelect { table_name, .. }
        | LogicalPlan::Truncate { table_name }
        | LogicalPlan::Update { table_name, .. }
        | LogicalPlan::Delete { table_name, .. }
        | LogicalPlan::CreateIndex { table_name, .. }
        | LogicalPlan::AlterColumnStorage { table_name, .. }
        | LogicalPlan::AlterTableAddColumn { table_name, .. }
        | LogicalPlan::AlterTableDropColumn { table_name, .. }
        | LogicalPlan::AlterTableRenameColumn { table_name, .. }
        | LogicalPlan::AlterTableAlterColumnNullability { table_name, .. }
        | LogicalPlan::AlterTableRename { table_name, .. }
        | LogicalPlan::AlterTableSetSchema { table_name, .. }
        | LogicalPlan::AlterTableAddForeignKey { table_name, .. }
        | LogicalPlan::AlterTableAlterConstraintEnforcement { table_name, .. }
        | LogicalPlan::AlterTableDropConstraint { table_name, .. }
        | LogicalPlan::CreateTrigger { table_name, .. }
        | LogicalPlan::AlterTableAddUnique { table_name, .. }
        | LogicalPlan::AlterTableAddPrimaryKey { table_name, .. }
        | LogicalPlan::AlterTableAddCheck { table_name, .. }
        | LogicalPlan::AlterTableAlterColumn { table_name, .. } => Some(table_name.clone()),
        LogicalPlan::DropTrigger { table_name, .. } | LogicalPlan::CopyFile { table_name, .. } => table_name.clone(),
        LogicalPlan::Filter { .. }
        | LogicalPlan::Project { .. }
        | LogicalPlan::Aggregate { .. }
        | LogicalPlan::Join { .. }
        | LogicalPlan::Sort { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::Union { .. }
        | LogicalPlan::Intersect { .. }
        | LogicalPlan::Except { .. }
        | LogicalPlan::CreateTable { .. }
        | LogicalPlan::DropTable { .. }
        | LogicalPlan::DropMulti { .. }
        | LogicalPlan::CreateSequence { .. }
        | LogicalPlan::AlterSequence(_)
        | LogicalPlan::DropSequence { .. }
        | LogicalPlan::CreateEnumType { .. }
        | LogicalPlan::DropEnumType { .. }
        | LogicalPlan::PgUtilityDdl(_)
        | LogicalPlan::CreateSchema { .. }
        | LogicalPlan::DropSchema { .. }
        | LogicalPlan::CreateExtension { .. }
        | LogicalPlan::CreateDatabase { .. }
        | LogicalPlan::DropDatabase { .. }
        | LogicalPlan::DropExtension { .. }
        | LogicalPlan::AlterTableMulti { .. }
        | LogicalPlan::CreateBranch { .. }
        | LogicalPlan::DropBranch { .. }
        | LogicalPlan::AlterBranch { .. }
        | LogicalPlan::ResetBranch { .. }
        | LogicalPlan::MergeBranch { .. }
        | LogicalPlan::UseBranch { .. }
        | LogicalPlan::ShowBranches
        | LogicalPlan::CreateMaterializedView { .. }
        | LogicalPlan::RefreshMaterializedView { .. }
        | LogicalPlan::DropMaterializedView { .. }
        | LogicalPlan::AlterMaterializedView { .. }
        | LogicalPlan::CreateView { .. }
        | LogicalPlan::DropView { .. }
        | LogicalPlan::SystemView { .. }
        | LogicalPlan::TableFunction { .. }
        | LogicalPlan::With { .. }
        | LogicalPlan::Explain { .. }
        | LogicalPlan::StartTransaction
        | LogicalPlan::Commit
        | LogicalPlan::Rollback
        | LogicalPlan::Savepoint { .. }
        | LogicalPlan::ReleaseSavepoint { .. }
        | LogicalPlan::RollbackToSavepoint { .. }
        | LogicalPlan::Prepare { .. }
        | LogicalPlan::Execute { .. }
        | LogicalPlan::Deallocate { .. }
        | LogicalPlan::SetConstraints { .. }
        | LogicalPlan::CreateFunction { .. }
        | LogicalPlan::CreateProcedure { .. }
        | LogicalPlan::DropFunction { .. }
        | LogicalPlan::DropProcedure { .. }
        | LogicalPlan::Call { .. }
        | LogicalPlan::DualScan
        | LogicalPlan::Noop
        | LogicalPlan::CreateTableAs { .. }
        | LogicalPlan::DropRole { .. }
        | LogicalPlan::CreateRole { .. }
        | LogicalPlan::AlterRole { .. }
        | LogicalPlan::GrantPrivileges { .. }
        | LogicalPlan::RevokePrivileges { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::DropTableCascade { .. }
        | LogicalPlan::Notification(_)
        | LogicalPlan::RowSecurity(_)
        | LogicalPlan::ViewAsOwner { .. }
        | LogicalPlan::AccessControl(_)
        | LogicalPlan::MergeInto { .. }
        | LogicalPlan::Do { .. }
        | LogicalPlan::TruncateTables { .. }
        | LogicalPlan::LockRows { .. } => None,
        #[cfg(feature = "ha-tier1")]
        LogicalPlan::Switchover { .. }
        | LogicalPlan::SwitchoverCheck { .. }
        | LogicalPlan::ClusterStatus
        | LogicalPlan::SetNodeAlias { .. }
        | LogicalPlan::ShowTopology => None,
    }
}

fn plan_with_table_name(plan: &LogicalPlan, table: &str) -> LogicalPlan {
    let mut out = plan.clone();
    match &mut out {
        LogicalPlan::Scan { table_name, .. }
        | LogicalPlan::FilteredScan { table_name, .. }
        | LogicalPlan::Insert { table_name, .. }
        | LogicalPlan::InsertSelect { table_name, .. }
        | LogicalPlan::Truncate { table_name }
        | LogicalPlan::Update { table_name, .. }
        | LogicalPlan::Delete { table_name, .. }
        | LogicalPlan::CreateIndex { table_name, .. }
        | LogicalPlan::AlterColumnStorage { table_name, .. }
        | LogicalPlan::AlterTableAddColumn { table_name, .. }
        | LogicalPlan::AlterTableDropColumn { table_name, .. }
        | LogicalPlan::AlterTableRenameColumn { table_name, .. }
        | LogicalPlan::AlterTableAlterColumnNullability { table_name, .. }
        | LogicalPlan::AlterTableRename { table_name, .. }
        | LogicalPlan::AlterTableSetSchema { table_name, .. }
        | LogicalPlan::AlterTableAddForeignKey { table_name, .. }
        | LogicalPlan::AlterTableAlterConstraintEnforcement { table_name, .. }
        | LogicalPlan::AlterTableDropConstraint { table_name, .. }
        | LogicalPlan::CreateTrigger { table_name, .. }
        | LogicalPlan::AlterTableAddUnique { table_name, .. }
        | LogicalPlan::AlterTableAddPrimaryKey { table_name, .. }
        | LogicalPlan::AlterTableAddCheck { table_name, .. }
        | LogicalPlan::AlterTableAlterColumn { table_name, .. } => {
            *table_name = table.to_string();
        }
        LogicalPlan::DropTrigger { table_name, .. } | LogicalPlan::CopyFile { table_name, .. } => {
            *table_name = Some(table.to_string());
        }
        LogicalPlan::Filter { .. }
        | LogicalPlan::Project { .. }
        | LogicalPlan::Aggregate { .. }
        | LogicalPlan::Join { .. }
        | LogicalPlan::Sort { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::Union { .. }
        | LogicalPlan::Intersect { .. }
        | LogicalPlan::Except { .. }
        | LogicalPlan::CreateTable { .. }
        | LogicalPlan::DropTable { .. }
        | LogicalPlan::DropMulti { .. }
        | LogicalPlan::CreateSequence { .. }
        | LogicalPlan::AlterSequence(_)
        | LogicalPlan::DropSequence { .. }
        | LogicalPlan::CreateEnumType { .. }
        | LogicalPlan::DropEnumType { .. }
        | LogicalPlan::PgUtilityDdl(_)
        | LogicalPlan::CreateSchema { .. }
        | LogicalPlan::DropSchema { .. }
        | LogicalPlan::CreateExtension { .. }
        | LogicalPlan::CreateDatabase { .. }
        | LogicalPlan::DropDatabase { .. }
        | LogicalPlan::DropExtension { .. }
        | LogicalPlan::AlterTableMulti { .. }
        | LogicalPlan::CreateBranch { .. }
        | LogicalPlan::DropBranch { .. }
        | LogicalPlan::AlterBranch { .. }
        | LogicalPlan::ResetBranch { .. }
        | LogicalPlan::MergeBranch { .. }
        | LogicalPlan::UseBranch { .. }
        | LogicalPlan::ShowBranches
        | LogicalPlan::CreateMaterializedView { .. }
        | LogicalPlan::RefreshMaterializedView { .. }
        | LogicalPlan::DropMaterializedView { .. }
        | LogicalPlan::AlterMaterializedView { .. }
        | LogicalPlan::CreateView { .. }
        | LogicalPlan::DropView { .. }
        | LogicalPlan::SystemView { .. }
        | LogicalPlan::TableFunction { .. }
        | LogicalPlan::With { .. }
        | LogicalPlan::Explain { .. }
        | LogicalPlan::StartTransaction
        | LogicalPlan::Commit
        | LogicalPlan::Rollback
        | LogicalPlan::Savepoint { .. }
        | LogicalPlan::ReleaseSavepoint { .. }
        | LogicalPlan::RollbackToSavepoint { .. }
        | LogicalPlan::Prepare { .. }
        | LogicalPlan::Execute { .. }
        | LogicalPlan::Deallocate { .. }
        | LogicalPlan::SetConstraints { .. }
        | LogicalPlan::CreateFunction { .. }
        | LogicalPlan::CreateProcedure { .. }
        | LogicalPlan::DropFunction { .. }
        | LogicalPlan::DropProcedure { .. }
        | LogicalPlan::Call { .. }
        | LogicalPlan::DualScan
        | LogicalPlan::Noop
        | LogicalPlan::CreateTableAs { .. }
        | LogicalPlan::DropRole { .. }
        | LogicalPlan::CreateRole { .. }
        | LogicalPlan::AlterRole { .. }
        | LogicalPlan::GrantPrivileges { .. }
        | LogicalPlan::RevokePrivileges { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::DropTableCascade { .. }
        | LogicalPlan::Notification(_)
        | LogicalPlan::RowSecurity(_)
        | LogicalPlan::ViewAsOwner { .. }
        | LogicalPlan::AccessControl(_)
        | LogicalPlan::MergeInto { .. }
        | LogicalPlan::Do { .. }
        | LogicalPlan::TruncateTables { .. }
        | LogicalPlan::LockRows { .. } => {}
        #[cfg(feature = "ha-tier1")]
        LogicalPlan::Switchover { .. }
        | LogicalPlan::SwitchoverCheck { .. }
        | LogicalPlan::ClusterStatus
        | LogicalPlan::SetNodeAlias { .. }
        | LogicalPlan::ShowTopology => {}
    }
    out
}

/// Does `expr` hold a subquery? Uses the exhaustive structural expression walk.
fn has_subquery(expr: &LogicalExpr) -> bool {
    sql::Executor::expr_contains_subquery(expr)
}

fn table_names_in_as_of(as_of: &sql::logical_plan::AsOfClause, out: &mut Vec<String>) {
    use sql::logical_plan::AsOfClause;
    match as_of {
        AsOfClause::VersionsBetween { start, end } => {
            table_names_in_as_of(start, out);
            table_names_in_as_of(end, out);
        }
        AsOfClause::TimestampExpr(expr) => table_names_in_expr(expr, out),
        AsOfClause::Now
        | AsOfClause::Timestamp(_)
        | AsOfClause::Transaction(_)
        | AsOfClause::Scn(_)
        | AsOfClause::Commit(_) => {}
    }
}

fn table_names_in_returning(returning: &[ReturningItem], out: &mut Vec<String>) {
    for item in returning {
        match item {
            ReturningItem::Expression { expr, .. } => table_names_in_expr(expr, out),
            ReturningItem::Wildcard | ReturningItem::Column(_) => {}
        }
    }
}

fn table_names_in_on_conflict(on_conflict: &sql::logical_plan::OnConflictAction, out: &mut Vec<String>) {
    match on_conflict {
        sql::logical_plan::OnConflictAction::DoNothing { .. } => {}
        sql::logical_plan::OnConflictAction::DoUpdate {
            assignments, selection, ..
        } => {
            for (_, expr) in assignments {
                table_names_in_expr(expr, out);
            }
            if let Some(expr) = selection {
                table_names_in_expr(expr, out);
            }
        }
    }
}

fn table_names_in_expr(expr: &LogicalExpr, out: &mut Vec<String>) {
    match expr {
        LogicalExpr::Column { .. }
        | LogicalExpr::Literal(_)
        | LogicalExpr::DefaultValue
        | LogicalExpr::Wildcard
        | LogicalExpr::Parameter { .. }
        | LogicalExpr::NewRow { .. }
        | LogicalExpr::OldRow { .. }
        | LogicalExpr::BoundColumn { .. } => {}
        LogicalExpr::BinaryExpr { left, right, .. } => {
            table_names_in_expr(left, out);
            table_names_in_expr(right, out);
        }
        LogicalExpr::UnaryExpr { expr, .. }
        | LogicalExpr::Cast { expr, .. }
        | LogicalExpr::IsNull { expr, .. }
        | LogicalExpr::InSet { expr, .. } => {
            table_names_in_expr(expr, out);
        }
        LogicalExpr::Between { expr, low, high, .. } => {
            table_names_in_expr(expr, out);
            table_names_in_expr(low, out);
            table_names_in_expr(high, out);
        }
        LogicalExpr::InList { expr, list, .. } => {
            table_names_in_expr(expr, out);
            for item in list {
                table_names_in_expr(item, out);
            }
        }
        LogicalExpr::AggregateFunction { args, .. } | LogicalExpr::ScalarFunction { args, .. } => {
            for arg in args {
                table_names_in_expr(arg, out);
            }
        }
        LogicalExpr::Tuple { items } => {
            for item in items {
                table_names_in_expr(item, out);
            }
        }
        LogicalExpr::ArraySubscript { array, index } => {
            table_names_in_expr(array, out);
            table_names_in_expr(index, out);
        }
        LogicalExpr::Case {
            expr,
            when_then,
            else_result,
        } => {
            if let Some(e) = expr {
                table_names_in_expr(e, out);
            }
            for (w, t) in when_then {
                table_names_in_expr(w, out);
                table_names_in_expr(t, out);
            }
            if let Some(e) = else_result {
                table_names_in_expr(e, out);
            }
        }
        LogicalExpr::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for arg in args {
                table_names_in_expr(arg, out);
            }
            for p in partition_by {
                table_names_in_expr(p, out);
            }
            for (o, _) in order_by {
                table_names_in_expr(o, out);
            }
        }
        LogicalExpr::ScalarSubquery { subquery } | LogicalExpr::Exists { subquery, .. } => {
            table_names_in_plan(subquery, out);
        }
        LogicalExpr::InSubquery { expr, subquery, .. } => {
            table_names_in_expr(expr, out);
            table_names_in_plan(subquery, out);
        }
    }
}

fn table_names_in_plan(plan: &LogicalPlan, out: &mut Vec<String>) {
    match plan {
        LogicalPlan::Scan { table_name, as_of, .. } => {
            out.push(table_name.clone());
            if let Some(a) = as_of {
                table_names_in_as_of(a, out);
            }
        }
        LogicalPlan::FilteredScan {
            table_name,
            predicate,
            as_of,
            ..
        } => {
            out.push(table_name.clone());
            if let Some(p) = predicate {
                table_names_in_expr(p, out);
            }
            if let Some(a) = as_of {
                table_names_in_as_of(a, out);
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            table_names_in_plan(input, out);
            table_names_in_expr(predicate, out);
        }
        LogicalPlan::Project {
            input,
            exprs,
            distinct_on,
            ..
        } => {
            table_names_in_plan(input, out);
            for e in exprs {
                table_names_in_expr(e, out);
            }
            if let Some(es) = distinct_on {
                for e in es {
                    table_names_in_expr(e, out);
                }
            }
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            having,
        } => {
            table_names_in_plan(input, out);
            for e in group_by.iter().chain(aggr_exprs.iter()).chain(having.iter()) {
                table_names_in_expr(e, out);
            }
        }
        LogicalPlan::Join { left, right, on, .. } => {
            table_names_in_plan(left, out);
            table_names_in_plan(right, out);
            if let Some(e) = on {
                table_names_in_expr(e, out);
            }
        }
        LogicalPlan::Sort { input, exprs, .. } => {
            table_names_in_plan(input, out);
            for e in exprs {
                table_names_in_expr(e, out);
            }
        }
        LogicalPlan::Limit { input, .. }
        | LogicalPlan::LockRows { input, .. }
        | LogicalPlan::ViewAsOwner { input, .. }
        | LogicalPlan::Explain { input, .. } => {
            table_names_in_plan(input, out);
        }
        LogicalPlan::Union { left, right, .. }
        | LogicalPlan::Intersect { left, right, .. }
        | LogicalPlan::Except { left, right, .. } => {
            table_names_in_plan(left, out);
            table_names_in_plan(right, out);
        }
        LogicalPlan::With { ctes, query, .. } => {
            for (_, cte, _) in ctes {
                table_names_in_plan(cte, out);
            }
            table_names_in_plan(query, out);
        }
        LogicalPlan::TableFunction { args, .. } | LogicalPlan::SystemView { args, .. } => {
            for arg in args {
                table_names_in_expr(arg, out);
            }
        }
        LogicalPlan::Insert {
            table_name,
            values,
            returning,
            on_conflict,
            ..
        } => {
            out.push(table_name.clone());
            for row in values {
                for e in row {
                    table_names_in_expr(e, out);
                }
            }
            if let Some(ret) = returning {
                table_names_in_returning(ret, out);
            }
            if let Some(oc) = on_conflict {
                table_names_in_on_conflict(oc, out);
            }
        }
        LogicalPlan::InsertSelect {
            table_name,
            source,
            returning,
            on_conflict,
            ..
        } => {
            out.push(table_name.clone());
            table_names_in_plan(source, out);
            if let Some(ret) = returning {
                table_names_in_returning(ret, out);
            }
            if let Some(oc) = on_conflict {
                table_names_in_on_conflict(oc, out);
            }
        }
        LogicalPlan::Update {
            table_name,
            assignments,
            selection,
            returning,
            ..
        } => {
            out.push(table_name.clone());
            for (_, e) in assignments {
                table_names_in_expr(e, out);
            }
            if let Some(e) = selection {
                table_names_in_expr(e, out);
            }
            if let Some(ret) = returning {
                table_names_in_returning(ret, out);
            }
        }
        LogicalPlan::Delete {
            table_name,
            selection,
            returning,
            ..
        } => {
            out.push(table_name.clone());
            if let Some(e) = selection {
                table_names_in_expr(e, out);
            }
            if let Some(ret) = returning {
                table_names_in_returning(ret, out);
            }
        }
        LogicalPlan::CreateTable {
            columns, constraints, ..
        } => {
            for col in columns {
                if let Some(d) = &col.default {
                    table_names_in_expr(d, out);
                }
            }
            for c in constraints {
                if let TableConstraint::Check { expression, .. } = c {
                    table_names_in_expr(expression, out);
                }
            }
        }
        LogicalPlan::AlterTableAddColumn {
            table_name, column_def, ..
        } => {
            out.push(table_name.clone());
            if let Some(d) = &column_def.default {
                table_names_in_expr(d, out);
            }
        }
        LogicalPlan::AlterTableAddCheck {
            table_name, expression, ..
        } => {
            out.push(table_name.clone());
            table_names_in_expr(expression, out);
        }
        LogicalPlan::AlterTableAlterColumn { table_name, action, .. } => {
            out.push(table_name.clone());
            match action {
                sql::logical_plan::AlterColumnAction::SetDefault(e) => table_names_in_expr(e, out),
                sql::logical_plan::AlterColumnAction::SetDataType { using: Some(e), .. } => table_names_in_expr(e, out),
                sql::logical_plan::AlterColumnAction::DropDefault
                | sql::logical_plan::AlterColumnAction::SetDataType { using: None, .. }
                | sql::logical_plan::AlterColumnAction::AddIdentity
                | sql::logical_plan::AlterColumnAction::DropIdentity { .. }
                | sql::logical_plan::AlterColumnAction::SetStatistics(_) => {}
            }
        }
        LogicalPlan::CreateTrigger {
            table_name,
            when_condition,
            body,
            ..
        } => {
            out.push(table_name.clone());
            if let Some(w) = when_condition {
                table_names_in_expr(w, out);
            }
            for stmt in body {
                table_names_in_plan(stmt, out);
            }
        }
        LogicalPlan::Truncate { table_name }
        | LogicalPlan::CreateIndex { table_name, .. }
        | LogicalPlan::AlterColumnStorage { table_name, .. }
        | LogicalPlan::AlterTableDropColumn { table_name, .. }
        | LogicalPlan::AlterTableRenameColumn { table_name, .. }
        | LogicalPlan::AlterTableAlterColumnNullability { table_name, .. }
        | LogicalPlan::AlterTableRename { table_name, .. }
        | LogicalPlan::AlterTableSetSchema { table_name, .. }
        | LogicalPlan::AlterTableAddForeignKey { table_name, .. }
        | LogicalPlan::AlterTableAlterConstraintEnforcement { table_name, .. }
        | LogicalPlan::AlterTableDropConstraint { table_name, .. }
        | LogicalPlan::AlterTableAddUnique { table_name, .. }
        | LogicalPlan::AlterTableAddPrimaryKey { table_name, .. } => {
            out.push(table_name.clone());
        }
        LogicalPlan::DropTrigger { table_name, .. } => {
            if let Some(t) = table_name {
                out.push(t.clone());
            }
        }
        LogicalPlan::CopyFile { table_name, query, .. } => {
            if let Some(t) = table_name {
                out.push(t.clone());
            }
            if let Some(q) = query {
                table_names_in_plan(q, out);
            }
        }
        LogicalPlan::TruncateTables { table_names, .. } => {
            out.extend(table_names.iter().cloned());
        }
        LogicalPlan::DropMulti { drops } => {
            for d in drops {
                table_names_in_plan(d, out);
            }
        }
        LogicalPlan::AlterTableMulti { operations } => {
            for op in operations {
                table_names_in_plan(op, out);
            }
        }
        LogicalPlan::CreateMaterializedView { query, .. } | LogicalPlan::CreateTableAs { query, .. } => {
            table_names_in_plan(query, out);
        }
        LogicalPlan::Prepare { statement, .. } => {
            table_names_in_plan(statement, out);
        }
        LogicalPlan::Execute { parameters, .. } => {
            for p in parameters {
                table_names_in_expr(p, out);
            }
        }
        LogicalPlan::Call { args, .. } => {
            for a in args {
                table_names_in_expr(a, out);
            }
        }
        LogicalPlan::CreateFunction { params, .. } | LogicalPlan::CreateProcedure { params, .. } => {
            for p in params {
                if let Some(d) = &p.default {
                    table_names_in_expr(d, out);
                }
            }
        }
        LogicalPlan::DropTable { .. }
        | LogicalPlan::CreateSequence { .. }
        | LogicalPlan::AlterSequence(_)
        | LogicalPlan::DropSequence { .. }
        | LogicalPlan::CreateEnumType { .. }
        | LogicalPlan::DropEnumType { .. }
        | LogicalPlan::PgUtilityDdl(_)
        | LogicalPlan::CreateSchema { .. }
        | LogicalPlan::DropSchema { .. }
        | LogicalPlan::CreateExtension { .. }
        | LogicalPlan::CreateDatabase { .. }
        | LogicalPlan::DropDatabase { .. }
        | LogicalPlan::DropExtension { .. }
        | LogicalPlan::CreateBranch { .. }
        | LogicalPlan::DropBranch { .. }
        | LogicalPlan::AlterBranch { .. }
        | LogicalPlan::ResetBranch { .. }
        | LogicalPlan::MergeBranch { .. }
        | LogicalPlan::UseBranch { .. }
        | LogicalPlan::ShowBranches
        | LogicalPlan::RefreshMaterializedView { .. }
        | LogicalPlan::DropMaterializedView { .. }
        | LogicalPlan::AlterMaterializedView { .. }
        | LogicalPlan::CreateView { .. }
        | LogicalPlan::DropView { .. }
        | LogicalPlan::StartTransaction
        | LogicalPlan::Commit
        | LogicalPlan::Rollback
        | LogicalPlan::Savepoint { .. }
        | LogicalPlan::ReleaseSavepoint { .. }
        | LogicalPlan::RollbackToSavepoint { .. }
        | LogicalPlan::Deallocate { .. }
        | LogicalPlan::SetConstraints { .. }
        | LogicalPlan::DropFunction { .. }
        | LogicalPlan::DropProcedure { .. }
        | LogicalPlan::DualScan
        | LogicalPlan::Noop
        | LogicalPlan::DropRole { .. }
        | LogicalPlan::CreateRole { .. }
        | LogicalPlan::AlterRole { .. }
        | LogicalPlan::GrantPrivileges { .. }
        | LogicalPlan::RevokePrivileges { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::DropTableCascade { .. }
        | LogicalPlan::Notification(_)
        | LogicalPlan::RowSecurity(_)
        | LogicalPlan::AccessControl(_)
        | LogicalPlan::MergeInto { .. }
        | LogicalPlan::Do { .. } => {}
        #[cfg(feature = "ha-tier1")]
        LogicalPlan::Switchover { .. }
        | LogicalPlan::SwitchoverCheck { .. }
        | LogicalPlan::ClusterStatus
        | LogicalPlan::SetNodeAlias { .. }
        | LogicalPlan::ShowTopology => {}
    }
}

fn relation_matches(exposed: &str, target: &str) -> bool {
    exposed.eq_ignore_ascii_case(target)
        || exposed
            .rsplit_once('.')
            .is_some_and(|(_, bare)| bare.eq_ignore_ascii_case(target))
}

fn requalify_returning(items: Vec<ReturningItem>, from: &str, to: &str) -> Vec<ReturningItem> {
    items
        .into_iter()
        .map(|item| match item {
            ReturningItem::Expression { expr, alias } => ReturningItem::Expression {
                expr: requalify_expr(expr, from, to),
                alias,
            },
            other => other,
        })
        .collect()
}

fn requalify_on_conflict(
    oc: sql::logical_plan::OnConflictAction,
    from: &str,
    to: &str,
) -> sql::logical_plan::OnConflictAction {
    match oc {
        sql::logical_plan::OnConflictAction::DoNothing { conflict_target } => {
            sql::logical_plan::OnConflictAction::DoNothing { conflict_target }
        }
        sql::logical_plan::OnConflictAction::DoUpdate {
            assignments,
            selection,
            conflict_target,
        } => sql::logical_plan::OnConflictAction::DoUpdate {
            assignments: assignments
                .into_iter()
                .map(|(col, expr)| (col, requalify_expr(expr, from, to)))
                .collect(),
            selection: selection.map(|expr| requalify_expr(expr, from, to)),
            conflict_target,
        },
    }
}

fn requalify_expr(expr: LogicalExpr, from: &str, to: &str) -> LogicalExpr {
    match expr {
        LogicalExpr::Column { table: Some(t), name } if t == from => LogicalExpr::Column {
            table: Some(to.to_string()),
            name,
        },
        LogicalExpr::BoundColumn {
            index,
            table: Some(t),
            name,
        } if t == from => LogicalExpr::BoundColumn {
            index,
            table: Some(to.to_string()),
            name,
        },
        LogicalExpr::Column { table: None, .. }
        | LogicalExpr::Column { table: Some(_), .. }
        | LogicalExpr::BoundColumn { table: None, .. }
        | LogicalExpr::BoundColumn { table: Some(_), .. }
        | LogicalExpr::Literal(_)
        | LogicalExpr::DefaultValue
        | LogicalExpr::Wildcard
        | LogicalExpr::Parameter { .. }
        | LogicalExpr::NewRow { .. }
        | LogicalExpr::OldRow { .. } => expr,
        LogicalExpr::BinaryExpr { left, op, right } => LogicalExpr::BinaryExpr {
            left: Box::new(requalify_expr(*left, from, to)),
            op,
            right: Box::new(requalify_expr(*right, from, to)),
        },
        LogicalExpr::UnaryExpr { op, expr } => LogicalExpr::UnaryExpr {
            op,
            expr: Box::new(requalify_expr(*expr, from, to)),
        },
        LogicalExpr::Cast { expr, data_type } => LogicalExpr::Cast {
            expr: Box::new(requalify_expr(*expr, from, to)),
            data_type,
        },
        LogicalExpr::IsNull { expr, is_null } => LogicalExpr::IsNull {
            expr: Box::new(requalify_expr(*expr, from, to)),
            is_null,
        },
        LogicalExpr::InSet { expr, values, negated } => LogicalExpr::InSet {
            expr: Box::new(requalify_expr(*expr, from, to)),
            values,
            negated,
        },
        LogicalExpr::Between {
            expr,
            low,
            high,
            negated,
        } => LogicalExpr::Between {
            expr: Box::new(requalify_expr(*expr, from, to)),
            low: Box::new(requalify_expr(*low, from, to)),
            high: Box::new(requalify_expr(*high, from, to)),
            negated,
        },
        LogicalExpr::InList { expr, list, negated } => LogicalExpr::InList {
            expr: Box::new(requalify_expr(*expr, from, to)),
            list: list.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
            negated,
        },
        LogicalExpr::AggregateFunction { fun, args, distinct } => LogicalExpr::AggregateFunction {
            fun,
            args: args.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
            distinct,
        },
        LogicalExpr::ScalarFunction { fun, args } => LogicalExpr::ScalarFunction {
            fun,
            args: args.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
        },
        LogicalExpr::Tuple { items } => LogicalExpr::Tuple {
            items: items.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
        },
        LogicalExpr::ArraySubscript { array, index } => LogicalExpr::ArraySubscript {
            array: Box::new(requalify_expr(*array, from, to)),
            index: Box::new(requalify_expr(*index, from, to)),
        },
        LogicalExpr::Case {
            expr,
            when_then,
            else_result,
        } => LogicalExpr::Case {
            expr: expr.map(|e| Box::new(requalify_expr(*e, from, to))),
            when_then: when_then
                .into_iter()
                .map(|(w, t)| (requalify_expr(w, from, to), requalify_expr(t, from, to)))
                .collect(),
            else_result: else_result.map(|e| Box::new(requalify_expr(*e, from, to))),
        },
        LogicalExpr::WindowFunction {
            fun,
            args,
            partition_by,
            order_by,
            frame,
        } => LogicalExpr::WindowFunction {
            fun,
            args: args.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
            partition_by: partition_by.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
            order_by: order_by
                .into_iter()
                .map(|(e, asc)| (requalify_expr(e, from, to), asc))
                .collect(),
            frame,
        },
        LogicalExpr::ScalarSubquery { subquery } => LogicalExpr::ScalarSubquery {
            subquery: Box::new(requalify_subquery(*subquery, from, to)),
        },
        LogicalExpr::Exists { subquery, negated } => LogicalExpr::Exists {
            subquery: Box::new(requalify_subquery(*subquery, from, to)),
            negated,
        },
        LogicalExpr::InSubquery {
            expr,
            subquery,
            negated,
        } => LogicalExpr::InSubquery {
            expr: Box::new(requalify_expr(*expr, from, to)),
            subquery: Box::new(requalify_subquery(*subquery, from, to)),
            negated,
        },
    }
}

fn requalify_subquery(plan: LogicalPlan, from: &str, to: &str) -> LogicalPlan {
    match plan {
        LogicalPlan::Union { left, right, all } => LogicalPlan::Union {
            left: Box::new(requalify_subquery(*left, from, to)),
            right: Box::new(requalify_subquery(*right, from, to)),
            all,
        },
        LogicalPlan::Intersect { left, right, all } => LogicalPlan::Intersect {
            left: Box::new(requalify_subquery(*left, from, to)),
            right: Box::new(requalify_subquery(*right, from, to)),
            all,
        },
        LogicalPlan::Except { left, right, all } => LogicalPlan::Except {
            left: Box::new(requalify_subquery(*left, from, to)),
            right: Box::new(requalify_subquery(*right, from, to)),
            all,
        },
        LogicalPlan::With { ctes, query, recursive } => {
            let query_shadowed = ctes.iter().any(|(n, _, _)| relation_matches(n, from));
            let ctes = ctes
                .into_iter()
                .map(|(cte_name, cte_plan, cols)| {
                    let cte_plan = if recursive && relation_matches(&cte_name, from) {
                        cte_plan
                    } else {
                        Box::new(requalify_subquery(*cte_plan, from, to))
                    };
                    (cte_name, cte_plan, cols)
                })
                .collect();
            let query = if query_shadowed {
                query
            } else {
                Box::new(requalify_subquery(*query, from, to))
            };
            LogicalPlan::With { ctes, query, recursive }
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            lateral,
        } => {
            let left_shadows = EmbeddedDatabase::subquery_has_relation_named(&left, from);
            let right_shadows = EmbeddedDatabase::subquery_has_relation_named(&right, from);
            let on = if left_shadows || right_shadows {
                on
            } else {
                on.map(|e| requalify_expr(e, from, to))
            };
            let left = if left_shadows {
                left
            } else {
                Box::new(requalify_subquery(*left, from, to))
            };
            let right = if right_shadows || (lateral && left_shadows) {
                right
            } else {
                Box::new(requalify_subquery(*right, from, to))
            };
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                lateral,
            }
        }
        LogicalPlan::FilteredScan {
            table_name,
            alias,
            schema,
            projection,
            predicate,
            as_of,
        } => {
            let shadowed = relation_matches(alias.as_deref().unwrap_or(&table_name), from);
            let predicate = if shadowed {
                predicate
            } else {
                predicate.map(|p| requalify_expr(p, from, to))
            };
            LogicalPlan::FilteredScan {
                table_name,
                alias,
                schema,
                projection,
                predicate,
                as_of,
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            let predicate = if EmbeddedDatabase::subquery_has_relation_named(&input, from) {
                predicate
            } else {
                requalify_expr(predicate, from, to)
            };
            LogicalPlan::Filter {
                input: Box::new(requalify_subquery(*input, from, to)),
                predicate,
            }
        }
        LogicalPlan::Project {
            input,
            exprs,
            aliases,
            distinct,
            distinct_on,
            source_alias,
        } => {
            let shadowed = EmbeddedDatabase::subquery_has_relation_named(&input, from);
            let exprs = if shadowed {
                exprs
            } else {
                exprs.into_iter().map(|e| requalify_expr(e, from, to)).collect()
            };
            let distinct_on = if shadowed {
                distinct_on
            } else {
                distinct_on.map(|es| es.into_iter().map(|e| requalify_expr(e, from, to)).collect())
            };
            LogicalPlan::Project {
                input: Box::new(requalify_subquery(*input, from, to)),
                exprs,
                aliases,
                distinct,
                distinct_on,
                source_alias,
            }
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            having,
        } => {
            let shadowed = EmbeddedDatabase::subquery_has_relation_named(&input, from);
            let (group_by, aggr_exprs, having) = if shadowed {
                (group_by, aggr_exprs, having)
            } else {
                (
                    group_by.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
                    aggr_exprs.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
                    having.map(|e| requalify_expr(e, from, to)),
                )
            };
            LogicalPlan::Aggregate {
                input: Box::new(requalify_subquery(*input, from, to)),
                group_by,
                aggr_exprs,
                having,
            }
        }
        LogicalPlan::Sort { input, exprs, asc } => {
            let exprs = if EmbeddedDatabase::subquery_has_relation_named(&input, from) {
                exprs
            } else {
                exprs.into_iter().map(|e| requalify_expr(e, from, to)).collect()
            };
            LogicalPlan::Sort {
                input: Box::new(requalify_subquery(*input, from, to)),
                exprs,
                asc,
            }
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
            limit_param,
            offset_param,
        } => LogicalPlan::Limit {
            input: Box::new(requalify_subquery(*input, from, to)),
            limit,
            offset,
            limit_param,
            offset_param,
        },
        LogicalPlan::LockRows {
            input,
            tables,
            mode,
            wait_policy,
        } => LogicalPlan::LockRows {
            input: Box::new(requalify_subquery(*input, from, to)),
            tables,
            mode,
            wait_policy,
        },
        LogicalPlan::ViewAsOwner { input, view, owner } => LogicalPlan::ViewAsOwner {
            input: Box::new(requalify_subquery(*input, from, to)),
            view,
            owner,
        },
        LogicalPlan::Explain { input, options } => LogicalPlan::Explain {
            input: Box::new(requalify_subquery(*input, from, to)),
            options,
        },
        LogicalPlan::TableFunction {
            function_name,
            args,
            alias,
            column_alias,
        } => LogicalPlan::TableFunction {
            function_name,
            args: args.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
            alias,
            column_alias,
        },
        other @ (LogicalPlan::Scan { .. }
        | LogicalPlan::DualScan
        | LogicalPlan::Insert { .. }
        | LogicalPlan::InsertSelect { .. }
        | LogicalPlan::CreateTable { .. }
        | LogicalPlan::DropTable { .. }
        | LogicalPlan::DropMulti { .. }
        | LogicalPlan::Truncate { .. }
        | LogicalPlan::Update { .. }
        | LogicalPlan::Delete { .. }
        | LogicalPlan::CreateIndex { .. }
        | LogicalPlan::CreateSequence { .. }
        | LogicalPlan::AlterSequence(_)
        | LogicalPlan::DropSequence { .. }
        | LogicalPlan::CreateEnumType { .. }
        | LogicalPlan::DropEnumType { .. }
        | LogicalPlan::PgUtilityDdl(_)
        | LogicalPlan::CreateSchema { .. }
        | LogicalPlan::DropSchema { .. }
        | LogicalPlan::CreateExtension { .. }
        | LogicalPlan::CreateDatabase { .. }
        | LogicalPlan::DropDatabase { .. }
        | LogicalPlan::DropExtension { .. }
        | LogicalPlan::AlterColumnStorage { .. }
        | LogicalPlan::AlterTableAddColumn { .. }
        | LogicalPlan::AlterTableDropColumn { .. }
        | LogicalPlan::AlterTableRenameColumn { .. }
        | LogicalPlan::AlterTableAlterColumnNullability { .. }
        | LogicalPlan::AlterTableRename { .. }
        | LogicalPlan::AlterTableSetSchema { .. }
        | LogicalPlan::AlterTableAddForeignKey { .. }
        | LogicalPlan::AlterTableAlterConstraintEnforcement { .. }
        | LogicalPlan::AlterTableDropConstraint { .. }
        | LogicalPlan::AlterTableAddUnique { .. }
        | LogicalPlan::AlterTableAddPrimaryKey { .. }
        | LogicalPlan::AlterTableAddCheck { .. }
        | LogicalPlan::AlterTableAlterColumn { .. }
        | LogicalPlan::AlterTableMulti { .. }
        | LogicalPlan::CreateBranch { .. }
        | LogicalPlan::DropBranch { .. }
        | LogicalPlan::AlterBranch { .. }
        | LogicalPlan::ResetBranch { .. }
        | LogicalPlan::MergeBranch { .. }
        | LogicalPlan::UseBranch { .. }
        | LogicalPlan::ShowBranches
        | LogicalPlan::CreateMaterializedView { .. }
        | LogicalPlan::RefreshMaterializedView { .. }
        | LogicalPlan::DropMaterializedView { .. }
        | LogicalPlan::AlterMaterializedView { .. }
        | LogicalPlan::CreateView { .. }
        | LogicalPlan::DropView { .. }
        | LogicalPlan::SystemView { .. }
        | LogicalPlan::CreateTrigger { .. }
        | LogicalPlan::DropTrigger { .. }
        | LogicalPlan::StartTransaction
        | LogicalPlan::Commit
        | LogicalPlan::Rollback
        | LogicalPlan::Savepoint { .. }
        | LogicalPlan::ReleaseSavepoint { .. }
        | LogicalPlan::RollbackToSavepoint { .. }
        | LogicalPlan::Prepare { .. }
        | LogicalPlan::Execute { .. }
        | LogicalPlan::Deallocate { .. }
        | LogicalPlan::SetConstraints { .. }
        | LogicalPlan::CreateFunction { .. }
        | LogicalPlan::CreateProcedure { .. }
        | LogicalPlan::DropFunction { .. }
        | LogicalPlan::DropProcedure { .. }
        | LogicalPlan::Call { .. }
        | LogicalPlan::Noop
        | LogicalPlan::CreateTableAs { .. }
        | LogicalPlan::DropRole { .. }
        | LogicalPlan::CreateRole { .. }
        | LogicalPlan::AlterRole { .. }
        | LogicalPlan::GrantPrivileges { .. }
        | LogicalPlan::RevokePrivileges { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::DropTableCascade { .. }
        | LogicalPlan::Notification(_)
        | LogicalPlan::RowSecurity(_)
        | LogicalPlan::AccessControl(_)
        | LogicalPlan::MergeInto { .. }
        | LogicalPlan::Do { .. }
        | LogicalPlan::TruncateTables { .. }
        | LogicalPlan::CopyFile { .. }) => other,
        #[cfg(feature = "ha-tier1")]
        other @ (LogicalPlan::Switchover { .. }
        | LogicalPlan::SwitchoverCheck { .. }
        | LogicalPlan::ClusterStatus
        | LogicalPlan::SetNodeAlias { .. }
        | LogicalPlan::ShowTopology) => other,
    }
}

/// Replace the qualifier `from` of column references by `to`, in every
/// expression of `plan` that refers to the statement's own table: a subquery
/// with a relation of its own named `from` keeps its references.
fn requalify(plan: LogicalPlan, from: &str, to: &str) -> LogicalPlan {
    if from == to {
        return plan;
    }
    match plan {
        LogicalPlan::Update {
            table_name,
            assignments,
            selection,
            returning,
            only,
        } => LogicalPlan::Update {
            table_name,
            assignments: assignments
                .into_iter()
                .map(|(col, expr)| (col, requalify_expr(expr, from, to)))
                .collect(),
            selection: selection.map(|e| requalify_expr(e, from, to)),
            returning: returning.map(|items| requalify_returning(items, from, to)),
            only,
        },
        LogicalPlan::Delete {
            table_name,
            selection,
            returning,
            only,
        } => LogicalPlan::Delete {
            table_name,
            selection: selection.map(|e| requalify_expr(e, from, to)),
            returning: returning.map(|items| requalify_returning(items, from, to)),
            only,
        },
        LogicalPlan::Insert {
            table_name,
            columns,
            values,
            returning,
            on_conflict,
        } => LogicalPlan::Insert {
            table_name,
            columns,
            values: values
                .into_iter()
                .map(|row| row.into_iter().map(|e| requalify_expr(e, from, to)).collect())
                .collect(),
            returning: returning.map(|items| requalify_returning(items, from, to)),
            on_conflict: on_conflict.map(|oc| requalify_on_conflict(oc, from, to)),
        },
        LogicalPlan::InsertSelect {
            table_name,
            columns,
            source,
            returning,
            on_conflict,
        } => LogicalPlan::InsertSelect {
            table_name,
            columns,
            source: Box::new(requalify_subquery(*source, from, to)),
            returning: returning.map(|items| requalify_returning(items, from, to)),
            on_conflict: on_conflict.map(|oc| requalify_on_conflict(oc, from, to)),
        },
        other => requalify_subquery(other, from, to),
    }
}

/// What follows the partition's name in `ALTER TABLE … ATTACH | DETACH
/// PARTITION name …`.
fn text_after_partition_name(statement: &str) -> &str {
    let lower = statement.to_ascii_lowercase();
    let Some(verb) = lower.find("attach").or_else(|| lower.find("detach")) else {
        return "";
    };
    let Some(keyword) = lower.get(verb..).and_then(|rest| rest.find("partition")) else {
        return "";
    };
    let after = statement.get(verb + keyword + "partition".len()..).unwrap_or_default();
    let after = after.trim_start();
    // The name: one word, a quoted span kept whole.
    let mut quoted = false;
    let mut end = after.len();
    for (index, ch) in after.char_indices() {
        if ch == '"' {
            quoted = !quoted;
        } else if ch.is_whitespace() && !quoted {
            end = index;
            break;
        }
    }
    after.get(end..).unwrap_or_default().trim().trim_end_matches(';').trim()
}

/// At open: name the tables an operator has to look at. Reads only.
pub fn warn_at_open(storage: &storage::StorageEngine) {
    if let Ok(tables) = catalog::schema_only_parents(storage) {
        if !tables.is_empty() {
            tracing::warn!(
                "tables with partitions declared by an older, schema-only release: {}. They are ordinary tables \
                     holding their own rows; nothing is routed to or read from their partitions. To partition one: \
                     ALTER TABLE t PARTITION BY …, ALTER TABLE t ATTACH PARTITION p FOR VALUES … for each \
                     partition, then ALTER TABLE t REDISTRIBUTE",
                tables.join(", ")
            );
        }
    }
    if let Ok(tables) = catalog::tables_with_unrouted_rows(storage) {
        if !tables.is_empty() {
            tracing::warn!(
                "partitioned tables that still hold rows of their own: {}. Reads include them; ALTER TABLE t \
                     REDISTRIBUTE moves them into partitions",
                tables.join(", ")
            );
        }
    }
}

impl EmbeddedDatabase {
    /// Is `table` a partitioned table or a partition of one? Two cached lookups.
    pub(crate) fn partition_involved(&self, table: &str) -> bool {
        catalog::partitioned_table(&self.storage, table)
            .map(|t| t.is_some())
            .unwrap_or(true)
            || catalog::parent_of(&self.storage, table)
                .map(|p| p.is_some())
                .unwrap_or(true)
    }

    /// Is `table` a partitioned table? Its own storage holds no rows, so a
    /// read path that looks only there must step aside.
    pub(crate) fn partition_is_parent(&self, table: &str) -> bool {
        catalog::partitioned_table(&self.storage, table)
            .map(|t| t.is_some())
            .unwrap_or(true)
    }

    /// The partitioned table at the top of `table`'s hierarchy, else `table`
    /// itself.
    pub(crate) fn partition_root(&self, table: &str) -> String {
        let mut current = table.to_string();
        for _ in 0..64 {
            match catalog::parent_of(&self.storage, &current) {
                Ok(Some(parent)) => current = parent,
                _ => break,
            }
        }
        current
    }

    pub(crate) fn partition_planner_name(&self, raw: &str) -> String {
        let meta = self.storage.catalog();
        sql::Planner::with_catalog(&meta)
            .with_current_schema(self.current_schema())
            .with_search_path(self.current_search_path())
            .resolve_partition_name(raw)
    }

    pub(crate) fn partition_notice(&self, severity: &str, message: String) {
        if let Some(state) = crate::session_scoped_state_tls() {
            state.push_notice(SessionNotice {
                severity: severity.to_string(),
                code: if severity == "WARNING" { "01000" } else { "00000" }.to_string(),
                message,
            });
        }
    }

    /// Every row of `table`'s own storage, as the running statement sees it.
    pub(crate) fn partition_table_rows(
        &self,
        table: &str,
        txn: Option<&storage::Transaction>,
    ) -> Result<(Vec<Tuple>, Schema)> {
        let schema = self.storage.catalog().get_table_schema(table)?;
        let plan = LogicalPlan::Scan {
            table_name: table.to_string(),
            alias: None,
            schema: Arc::new(schema.clone()),
            projection: None,
            as_of: None,
        };
        let mut executor = sql::Executor::with_storage(&self.storage);
        if let Some(t) = txn {
            executor = executor.with_transaction(t);
        }
        Ok((executor.execute(&plan)?, schema))
    }

    /// Every row of `table`'s own storage as it is now, for a statement that changes the
    /// partitions and has the table to itself: the committed rows, also those that came after
    /// the snapshot of `txn`, with what `txn` itself wrote laid over them. On a branch a table
    /// that `txn` wrote is refused, as by every schema statement there.
    pub(crate) fn partition_rows_now(
        &self,
        table: &str,
        txn: Option<&storage::Transaction>,
    ) -> Result<(Vec<Tuple>, Schema)> {
        if let Some(view) = self.storage.branch_view()? {
            self.refuse_branch_ddl_after_writes(&view, txn, table, "changing the partitions")?;
            return self.partition_table_rows(table, None);
        }
        match txn.filter(|txn| txn.has_staged_changes(table)) {
            Some(txn) => {
                let schema = self.storage.catalog().get_table_schema(table)?;
                let committed = self.storage.scan_table_with_schema(table, &schema)?;
                let shape = self.storage.row_shape(table, schema.columns.len())?;
                Ok((txn.merge_with_write_set_shaped(table, committed, &shape)?, schema))
            }
            None => self.partition_table_rows(table, None),
        }
    }

    /// The key of `row` (a row of a table with `schema`) for partitioned table `table`.
    pub(crate) fn partition_key_of_row(
        table: &PartitionedTable,
        schema: &Schema,
        row: &Tuple,
    ) -> Result<Vec<KeyDatum>> {
        let mut key = Vec::with_capacity(table.key.len());
        if table.is_all_plain_cols {
            for (column, data_type) in table.key.columns.iter().zip(table.key_types.iter()) {
                let index = schema
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(column))
                    .ok_or_else(|| Error::query_execution(format!("column \"{column}\" does not exist")))?;
                let value = row.values.get(index).unwrap_or(&Value::Null);
                key.push(KeyDatum::from_value(value, data_type)?);
            }
        } else {
            let value_of = |column: &str| {
                let at = schema
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(column))?;
                Some(Cow::Borrowed(row.values.get(at).unwrap_or(&Value::Null)))
            };
            let evaluator = std::cell::OnceCell::new();
            key = table.key_of(value_of, |expr| {
                evaluator
                    .get_or_init(|| sql::Evaluator::new(Arc::new(schema.clone())))
                    .evaluate(expr, row)
            })?;
        }
        Ok(key)
    }

    pub(crate) fn build_partition_key_record(
        clause: &partition::PartitionByClause,
        schema: &Schema,
    ) -> Result<PartitionKeyRecord> {
        if clause.strategy == partition::PartitionStrategy::Community {
            return Err(partition::unsupported(format!(
                "PARTITION BY {}",
                clause.strategy.keyword()
            )));
        }
        if matches!(
            clause.strategy,
            partition::PartitionStrategy::Hilbert | partition::PartitionStrategy::Zorder
        ) {
            if !(2..=4).contains(&clause.items.len()) {
                return Err(Error::sql_state(
                    "42P17",
                    format!(
                        "PARTITION BY {} requires 2 to 4 columns",
                        clause.strategy.keyword()
                    ),
                ));
            }
            if clause.lifecycle.is_some()
                || clause.auto_spec.is_some()
                || clause.vector_subpartition.is_some()
                || clause.mysql_inline.is_some()
            {
                return Err(partition::unsupported(format!(
                    "LIFECYCLE, AUTOMATIC, INTERVAL, or SUBPARTITION with PARTITION BY {}",
                    clause.strategy.keyword()
                )));
            }
            let mut columns = Vec::with_capacity(clause.items.len());
            let mut elems = Vec::with_capacity(clause.items.len());
            for item in &clause.items {
                if item.expr_sql.is_some() || item.opclass.is_some() {
                    return Err(partition::unsupported(format!(
                        "expressions or operator classes in PARTITION BY {}",
                        clause.strategy.keyword()
                    )));
                }
                if item
                    .collation
                    .as_ref()
                    .is_some_and(|c| !c.eq_ignore_ascii_case("C"))
                {
                    return Err(partition::unsupported(format!(
                        "non-C collation in PARTITION BY {}",
                        clause.strategy.keyword()
                    )));
                }
                let wanted = item.column.as_deref().unwrap_or_default();
                let column = schema
                    .columns
                    .iter()
                    .find(|c| c.name == wanted)
                    .or_else(|| schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case(wanted)))
                    .ok_or_else(|| {
                        if matches!(
                            wanted.to_ascii_lowercase().as_str(),
                            "ctid" | "xmin" | "xmax" | "cmin" | "cmax" | "tableoid"
                        ) {
                            Error::sql_state(
                                "42P17",
                                format!("system column \"{wanted}\" cannot be used in partition key"),
                            )
                        } else {
                            Error::query_execution(format!(
                                "column \"{wanted}\" named in partition key does not exist"
                            ))
                        }
                    })?;
                if !partition::key_type_supported(&column.data_type)
                    || matches!(column.data_type, crate::DataType::Char(_))
                {
                    return Err(partition::unsupported(format!(
                        "column \"{}\" of type {} in PARTITION BY {}",
                        column.name,
                        column.data_type,
                        clause.strategy.keyword()
                    )));
                }
                if columns.iter().any(|c: &String| c.eq_ignore_ascii_case(&column.name)) {
                    return Err(Error::sql_state(
                        "42P17",
                        format!(
                            "duplicate column \"{}\" in PARTITION BY {}",
                            column.name,
                            clause.strategy.keyword()
                        ),
                    ));
                }
                columns.push(column.name.clone());
                elems.push(partition::PartitionKeyElem::plain(column.name.clone()));
            }
            return Ok(PartitionKeyRecord {
                key: PartitionKey {
                    strategy: clause.strategy,
                    columns,
                    elems,
                },
                unrouted_rows: false,
                hash_mode: sql::params::partition_hash_mode(),
                auto_spec: None,
                vector_spec: None,
                vector_subpartition: None,
                reference_spec: None,
                curve_spec: Some(clause.curve_spec.clone().unwrap_or_default()),
                community_spec: None,
            });
        }
        if clause.strategy == partition::PartitionStrategy::Reference {
            let fk_name = clause.reference_fk.clone().unwrap_or_default();
            return Ok(PartitionKeyRecord {
                key: PartitionKey {
                    strategy: partition::PartitionStrategy::Reference,
                    columns: vec![fk_name],
                    elems: Vec::new(),
                },
                unrouted_rows: false,
                hash_mode: sql::params::partition_hash_mode(),
                auto_spec: None,
                vector_spec: None,
                vector_subpartition: None,
                reference_spec: None,
                curve_spec: None,
                community_spec: None,
            });
        }
        if clause.strategy == partition::PartitionStrategy::Vector {
            let vspec = clause
                .vector_spec
                .clone()
                .ok_or_else(|| Error::sql_parse("PARTITION BY VECTOR requires a vector specification"))?;
            let col = schema
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(&vspec.column))
                .ok_or_else(|| {
                    Error::query_execution(format!(
                        "column \"{}\" named in VECTOR partition key does not exist",
                        vspec.column
                    ))
                })?;
            if !matches!(col.data_type, crate::DataType::Vector(_)) {
                return Err(Error::sql_state(
                    "42P17",
                    format!(
                        "PARTITION BY VECTOR column \"{}\" must have type VECTOR, got {}",
                        col.name, col.data_type
                    ),
                ));
            }
            return Ok(PartitionKeyRecord {
                key: PartitionKey {
                    strategy: partition::PartitionStrategy::Vector,
                    columns: vec![col.name.clone()],
                    elems: vec![partition::PartitionKeyElem::plain(col.name.clone())],
                },
                unrouted_rows: false,
                hash_mode: sql::params::partition_hash_mode(),
                auto_spec: None,
                vector_spec: Some(partition::VectorPartitionSpec {
                    column: col.name.clone(),
                    ..vspec
                }),
                vector_subpartition: None,
                reference_spec: None,
                curve_spec: None,
                community_spec: None,
            });
        }
        if let Some(ref vsub) = clause.vector_subpartition {
            let col = schema
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(&vsub.column))
                .ok_or_else(|| {
                    Error::query_execution(format!(
                        "column \"{}\" named in SUBPARTITION BY VECTOR does not exist",
                        vsub.column
                    ))
                })?;
            if !matches!(col.data_type, crate::DataType::Vector(_)) {
                return Err(Error::sql_state(
                    "42P17",
                    format!(
                        "SUBPARTITION BY VECTOR column \"{}\" must have type VECTOR, got {}",
                        col.name, col.data_type
                    ),
                ));
            }
        }
        let mysql_form = clause.mysql_style || sql::params::sql_dialect_name() == "mysql";
        if let Some(sub) = clause
            .mysql_inline
            .as_ref()
            .and_then(|inline| inline.subpartition.as_ref())
        {
            for item in &sub.columns {
                partition_transform::mysql_item(item)?;
            }
        }
        let mut columns: Vec<String> = Vec::with_capacity(clause.items.len());
        let mut elems = Vec::with_capacity(clause.items.len());
        let mut key_types: Vec<crate::DataType> = Vec::with_capacity(clause.items.len());
        let mut seen_plain = Vec::new();
        for item in &clause.items {
            if let Some(coll) = &item.collation {
                sql::collation::resolve_collation_spec(coll)?;
            }
            if let Some(wanted) = &item.column {
                let column = schema
                    .columns
                    .iter()
                    .find(|c| c.name == *wanted)
                    .or_else(|| schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case(wanted)))
                    .ok_or_else(|| {
                        Error::query_execution(format!("column \"{wanted}\" named in partition key does not exist"))
                    })?;
                if !partition::key_type_supported(&column.data_type) {
                    return Err(partition::unsupported(format!(
                        "a partition key column of type {} (column \"{}\")",
                        column.data_type, column.name
                    )));
                }
                if seen_plain.contains(&column.name) {
                    return Err(Error::query_execution(format!(
                        "column \"{}\" appears more than once in partition key",
                        column.name
                    )));
                }
                seen_plain.push(column.name.clone());
                columns.push(column.name.clone());
                key_types.push(column.data_type.clone());
                elems.push(partition::PartitionKeyElem {
                    column: Some(column.name.clone()),
                    expr_sql: None,
                    expr_json: None,
                    collation: item.collation.clone(),
                    opclass: item.opclass.clone(),
                });
            } else {
                let mut expr_sql = item.expr_sql.as_deref().unwrap_or_default();
                let in_other_words = if mysql_form {
                    partition_transform::mysql_item(expr_sql)?
                } else {
                    None
                };
                if let Some(other) = &in_other_words {
                    expr_sql = other;
                }
                let (expr, ty) = partition::compile_key_expr(expr_sql, schema)?;
                if partition_transform::is_stored_transform(&expr) {
                    if let Some(opclass) = &item.opclass {
                        return Err(partition::unsupported(format!(
                            "an operator class for a transform in a partition key (\"{expr_sql} {opclass}\")"
                        )));
                    }
                    if let Some(collation) = item.collation.as_ref().filter(|name| *name != "C") {
                        return Err(partition::unsupported(format!(
                            "COLLATE \"{collation}\" for a transform in a partition key (\"{expr_sql}\"); it orders \
                             text by its bytes, as COLLATE \"C\" does"
                        )));
                    }
                }
                if !partition::key_type_supported(&ty) {
                    return Err(partition::unsupported(format!(
                        "a partition key expression of type {ty} (\"{expr_sql}\")"
                    )));
                }
                let expr_json = serde_json::to_string(&expr)
                    .map_err(|e| Error::internal(format!("serialize partition key expression: {e}")))?;
                columns.push(String::new());
                key_types.push(ty);
                elems.push(partition::PartitionKeyElem {
                    column: None,
                    expr_sql: Some(expr_sql.to_string()),
                    expr_json: Some(expr_json),
                    collation: item.collation.clone(),
                    opclass: item.opclass.clone(),
                });
            }
        }
        if let Some(ref auto_spec) = clause.auto_spec {
            let temp_key = PartitionKey {
                strategy: clause.strategy,
                columns: columns.clone(),
                elems: elems.clone(),
            };
            partition::validate_auto_spec_for_key(auto_spec, &temp_key, &key_types)?;
        }
        let key = PartitionKey {
            strategy: clause.strategy,
            columns,
            elems,
        };
        if clause.lifecycle.is_some() {
            partition::refuse_lifecycle_without_time(&key)?;
        }
        Ok(PartitionKeyRecord {
            key,
            unrouted_rows: false,
            hash_mode: sql::params::partition_hash_mode(),
            auto_spec: clause.auto_spec.clone(),
            vector_spec: None,
            vector_subpartition: clause.vector_subpartition.clone(),
            reference_spec: None,
            curve_spec: None,
            community_spec: None,
        })
    }

    pub(crate) fn partition_materialize_mysql_inline(
        &self,
        parent: &str,
        inline: &partition::MySqlInlineSpec,
    ) -> Result<()> {
        // The statements below are not in the MySQL form.
        let subpartitioned_by = match &inline.subpartition {
            None => String::new(),
            Some(sub) => {
                let items: Result<Vec<String>> = sub
                    .columns
                    .iter()
                    .map(|item| Ok(partition_transform::mysql_item(item)?.unwrap_or_else(|| item.clone())))
                    .collect();
                items?.join(", ")
            }
        };
        let run = || {
            let parent_disp = display_name(parent);
            for (idx, p) in inline.partitions.iter().enumerate() {
                let child_name = p
                    .name
                    .clone()
                    .unwrap_or_else(|| format!("{parent_disp}_p{idx}"));
                // They belong to the owner of the table and are in its schema.
                let in_its_schema = |name: &str| match parent.rsplit_once('.') {
                    Some((schema, _)) => format!("{schema}.{name}"),
                    None => name.to_string(),
                };
                let child = in_its_schema(&child_name);
                let by = inline
                    .subpartition
                    .as_ref()
                    .map(|sp| format!("PARTITION BY {} ({subpartitioned_by})", sp.strategy.keyword()));
                self.partition_create_child_as(parent, &child, &p.bound_sql, by.as_deref(), None)?;
                if let Some(sp) = &inline.subpartition {
                    for s in 0..sp.count {
                        let bound = format!("FOR VALUES WITH (modulus {}, remainder {s})", sp.count);
                        let below = in_its_schema(&format!("{child_name}_sp{s}"));
                        self.partition_create_child_as(&child, &below, &bound, None, None)?;
                    }
                }
            }
            Ok(())
        };
        if self.storage.is_branch_active() {
            run()
        } else {
            storage::ddl_journal::run_atomic_ddl(&self.storage, run)
        }
    }

    /// Every table that holds rows of `name`: `name` itself when it is not
    /// partitioned, else the leaves below it.
    pub(crate) fn partition_row_holders(&self, name: &str) -> Result<Vec<String>> {
        let mut holders = catalog::leaves(&self.storage, name)?;
        if let Some(table) = catalog::partitioned_table(&self.storage, name)? {
            if table.unrouted_rows {
                holders.push(table.name.clone());
            }
        }
        Ok(holders)
    }

    /// Refuse when the DEFAULT partition of `table` holds a row that the new
    /// bound claims.
    pub(crate) fn partition_default_has_no_row_for(
        &self,
        table: &PartitionedTable,
        bound: &PartitionBound,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        if bound.is_default() {
            return Ok(());
        }
        let Some(default) = table.partitions.iter().find(|p| p.bound.is_default()) else {
            return Ok(());
        };
        for holder in self.partition_row_holders(&default.name)? {
            let (rows, schema) = self.partition_rows_now(&holder, txn)?;
            for row in &rows {
                let key = Self::partition_key_of_row(table, &schema, row)?;
                if bound.contains_with(&key, &table.key_types, table.hash_mode, &table.key_collations) {
                    return Err(Error::constraint_violation(format!(
                        "updated partition constraint for default partition \"{}\" {}",
                        display_name(&default.name),
                        partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn partition_refuse_unique_without_key(
        key_columns: &[String],
        unique_columns: &[String],
        what: &str,
    ) -> Result<()> {
        if ANY_UNIQUE_KEY.with(Cell::get) {
            return Ok(());
        }
        let missing = key_columns
            .iter()
            .find(|k| !unique_columns.iter().any(|u| u.eq_ignore_ascii_case(k)));
        match missing {
            Some(column) => Err(partition::unsupported(format!(
                "{what} constraint on a partitioned table must include all partitioning columns (column \"{column}\" \
                 is part of the partition key and missing from the constraint)"
            ))),
            None => Ok(()),
        }
    }

    /// May a table partitioned by `key` be declared with a unique key over `columns`? One
    /// partitioned by hidden transforms may have any: its partitions share those that do
    /// not contain the columns (`partition_keys_exec`).
    pub(crate) fn partition_refuse_unique_for(key: &PartitionKey, columns: &[String], what: &str) -> Result<()> {
        if key.is_all_plain_cols() {
            return Self::partition_refuse_unique_without_key(&key.columns, columns, what);
        }
        if key.placing_columns().is_some() {
            return Ok(());
        }
        Err(partition::unsupported(format!(
            "{what} constraint on a table partitioned by an expression"
        )))
    }

    /// May `table`, which exists, get a unique key over `columns`? With the partition key
    /// among them each partition enforces it alone. A table whose partitions share their
    /// keys (`partition_keys_exec`) may have any, unless two of its rows are in the way.
    fn partition_admit_key(
        &self,
        table: &PartitionedTable,
        columns: &[String],
        what: &str,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        if ANY_UNIQUE_KEY.with(Cell::get) {
            return Ok(());
        }
        if !table.makes_its_partitions() && table.placing.is_none() {
            return Self::partition_refuse_unique_for(&table.key, columns, what);
        }
        if table.shares_key(columns) {
            if table.placing.is_some() && self.storage.is_branch_active() {
                return Err(unique_key_shared_on_branch(what));
            }
            self.partition_refuse_key_twice(&table.name, columns, txn)?;
        }
        Ok(())
    }

    /// What a `CREATE TABLE` statement means for the partition catalog.
    /// `None` for a statement that neither creates a partitioned table nor a
    /// partition. Everything the statement can be refused for is refused
    /// here, before anything is staged.
    pub(crate) fn partition_prepare_create(
        &self,
        plan: &LogicalPlan,
        original_sql: Option<&str>,
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<PartitionCreate<'_>>> {
        let LogicalPlan::CreateTable {
            name,
            columns,
            if_not_exists,
            constraints,
        } = plan
        else {
            return Ok(None);
        };
        let Some(sql_text) = original_sql else {
            return Ok(None);
        };
        let spec = sql::Parser::extract_partition_of(sql_text);
        let by_clause = extract_partition_by(sql_text).transpose()?;
        if spec.is_none() && by_clause.is_none() {
            return Ok(None);
        }
        let meta = self.storage.catalog();
        if *if_not_exists && meta.table_exists(name).unwrap_or(false) {
            return Ok(None);
        }
        if self.storage.is_branch_active() {
            return Err(partition::unsupported(
                "creating a partitioned table or a partition on a branch",
            ));
        }
        let mut new_columns = columns.clone();
        let mut new_constraints = constraints.clone();
        let mut inherited_fks: Vec<(String, String, String)> = Vec::new();
        let mut parent_lock = None;
        let partition_of = if let Some(spec) = &spec {
            let parent = self.partition_planner_name(&spec.parent);
            if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
                gate.require_relation_owner(&parent)?;
            }
            // The bound is checked against the partitions the parent has while
            // no other statement can add one. `stage_table_constraints` finds
            // every owner lock already held by this statement.
            parent_lock =
                Some(self.partition_lock_create(&parent, name, constraints, "CREATE TABLE … PARTITION OF")?);
            let Some(table) = catalog::partitioned_table(&self.storage, &parent)? else {
                return Err(partition::wrong_object(format!(
                    "\"{}\" is not partitioned. A table that was given partitions by an older release has no \
                     partition key: declare it with ALTER TABLE {} PARTITION BY …, then attach the partitions",
                    display_name(&parent),
                    display_name(&parent)
                )));
            };
            let bound = parse_bound(&spec.bound, &table.key, &table.key_types)?;
            if table.makes_its_partitions() && !INTERNAL_PARTITION.with(Cell::get) {
                return Err(partition::wrong_object(format!(
                    "\"{}\" creates its partitions itself",
                    display_name(&parent)
                )));
            }
            partition::validate_new_bound_with(
                display_name(name),
                &bound,
                table.partitions.iter().map(|p| (display_name(&p.name), &p.bound)),
                &table.key_collations,
            )?;
            self.partition_default_has_no_row_for(&table, &bound, txn)?;

            // The partition takes the parent's keys, defaults and checks.
            let parent_schema = meta.get_table_schema(&parent)?;
            let parent_constraints = meta.load_table_constraints(&parent)?;
            let parent_keys = table_keys(&parent_schema, &parent_constraints);
            let in_key = |column: &str, primary: bool, single: bool| {
                parent_keys.iter().any(|(columns, is_primary)| {
                    *is_primary == primary
                        && (!single || columns.len() == 1)
                        && columns.iter().any(|c| c.eq_ignore_ascii_case(column))
                })
            };
            for column in new_columns.iter_mut() {
                let Some(source) = parent_schema.columns.iter().find(|c| c.name == column.name) else {
                    continue;
                };
                // As a CREATE TABLE that declares the same keys marks them:
                // every primary key column, and a column that is a key alone.
                column.primary_key = in_key(&column.name, true, false);
                column.unique = !column.primary_key && in_key(&column.name, false, true);
                if column.default.is_none() {
                    if let Some(json) = &source.default_expr {
                        column.default = Some(serde_json::from_str::<LogicalExpr>(json).map_err(|e| {
                            Error::query_execution(format!(
                                "default of column \"{}\" of \"{}\" cannot be copied to the partition: {e}",
                                source.name,
                                display_name(&parent)
                            ))
                        })?);
                    }
                }
            }
            for (columns, primary) in &parent_keys {
                if columns.len() == 1 {
                    // Declared on the column above.
                    continue;
                }
                let constraint_name = format!(
                    "{}_{}_{}",
                    display_name(name),
                    columns.join("_"),
                    if *primary { "pkey" } else { "key" }
                );
                new_constraints.push(if *primary {
                    TableConstraint::PrimaryKey {
                        name: Some(constraint_name),
                        columns: columns.clone(),
                    }
                } else {
                    TableConstraint::Unique {
                        name: Some(constraint_name),
                        columns: columns.clone(),
                    }
                });
            }
            for check in &parent_constraints.check_constraints {
                if partition::is_internal_constraint(&check.name) {
                    continue;
                }
                let expression = serde_json::from_str::<LogicalExpr>(&check.expression).map_err(|_| {
                    partition::unsupported(format!(
                        "copying CHECK constraint \"{}\" of \"{}\" to a new partition",
                        check.name,
                        display_name(&parent)
                    ))
                })?;
                new_constraints.push(TableConstraint::Check {
                    name: Some(check.name.clone()),
                    expression,
                });
            }
            // Inherit parent foreign keys (keeping references_table unchanged, including self-refs).
            for fk in &parent_constraints.foreign_keys {
                new_constraints.push(TableConstraint::ForeignKey {
                    name: Some(fk.name.clone()),
                    columns: fk.columns.clone(),
                    references_table: fk.references_table.clone(),
                    references_columns: fk.references_columns.clone(),
                    on_delete: Some(to_logical_referential_action(fk.on_delete)),
                    on_update: Some(to_logical_referential_action(fk.on_update)),
                    deferrable: fk.deferrable,
                    initially_deferred: fk.initially_deferred,
                    enforcement: fk.enforcement,
                });
                inherited_fks.push((fk.name.clone(), parent.clone(), fk.name.clone()));
            }
            let key_columns = catalog::ancestor_key_columns(&self.storage, &parent, &table.key)?;
            new_constraints.push(TableConstraint::Check {
                name: Some(BOUND_CONSTRAINT_NAME.to_string()),
                expression: partition::bound_check_expr(name, &key_columns),
            });
            Some((parent, bound.to_sql()))
        } else {
            None
        };

        let key_record = if let Some(clause) = by_clause {
            let temp_schema = Schema {
                columns: new_columns
                    .iter()
                    .map(|c| crate::Column {
                        name: c.name.clone(),
                        data_type: c.data_type.clone(),
                        nullable: !c.not_null,
                        primary_key: c.primary_key,
                        unique: c.unique,
                        default_expr: None,
                        storage_mode: crate::ColumnStorageMode::Default,
                        source_table_name: None,
                        source_table: None,
                    })
                    .collect(),
            };
            let mut record = if clause.strategy == partition::PartitionStrategy::Community {
                if clause.lifecycle.is_some() || clause.vector_subpartition.is_some() {
                    return Err(partition::unsupported(
                        "PARTITION BY COMMUNITY with LIFECYCLE or SUBPARTITION",
                    ));
                }
                let parsed = clause
                    .community_spec
                    .as_ref()
                    .ok_or_else(|| Error::sql_parse("PARTITION BY COMMUNITY requires a specification"))?;
                let (col_name, _col_type, spec) = self.resolve_community_spec(name, &temp_schema, parsed)?;
                crate::partition_community_exec::build_community_key_record(
                    col_name,
                    spec,
                    sql::params::partition_hash_mode(),
                )
            } else {
                Self::build_partition_key_record(&clause, &temp_schema)?
            };
            if clause.strategy == partition::PartitionStrategy::Reference {
                let target_fk = clause.reference_fk.as_deref().unwrap_or_default();
                let mut resolved_ref = None;
                for c in &mut new_constraints {
                    if let TableConstraint::ForeignKey {
                        name: fk_name,
                        columns: fk_cols,
                        references_table,
                        references_columns,
                        deferrable,
                        enforcement,
                        ..
                    } = c
                    {
                        let matches_name = fk_name.as_deref().is_some_and(|n| n.eq_ignore_ascii_case(target_fk));
                        let matches_col = fk_cols.len() == 1
                            && fk_cols.first().is_some_and(|col| col.eq_ignore_ascii_case(target_fk));
                        if matches_name || matches_col {
                            // The planner has resolved the name.
                            let parent_key = references_table.clone();
                            if catalog::partitioned_table(&self.storage, &parent_key)?.is_none() {
                                return Err(partition::wrong_object(format!(
                                    "PARTITION BY REFERENCE parent table \"{}\" must be partitioned",
                                    display_name(&parent_key)
                                )));
                            }
                            if *deferrable || *enforcement != sql::ConstraintEnforcement::Immediate {
                                return Err(partition::unsupported(format!(
                                    "PARTITION BY REFERENCE ({target_fk}) over a foreign key that is DEFERRABLE or NOT \
                                     ENFORCED"
                                )));
                            }
                            if let Some(column) = new_columns.iter().find(|column| {
                                !column.not_null
                                    && !column.primary_key
                                    && fk_cols.iter().any(|fk| fk.eq_ignore_ascii_case(&column.name))
                            }) {
                                return Err(partition::unsupported(format!(
                                    "PARTITION BY REFERENCE ({target_fk}) over column \"{}\", which may be NULL (declare \
                                     it NOT NULL),",
                                    column.name
                                )));
                            }
                            let eff_ref_cols = if references_columns.is_empty() {
                                meta.primary_key_columns(&parent_key)?
                            } else {
                                references_columns.clone()
                            };
                            // A foreign key without a name gets the one it would get.
                            let fk_name =
                                fk_name.get_or_insert_with(|| storage::ArtIndexManager::fk_index_name(name, fk_cols));
                            resolved_ref = Some(partition::ReferencePartitionSpec {
                                fk_name: fk_name.clone(),
                                parent_table: parent_key,
                                fk_columns: fk_cols.clone(),
                                ref_columns: eff_ref_cols,
                            });
                            break;
                        }
                    }
                }
                let rspec = resolved_ref.ok_or_else(|| {
                    Error::sql_state(
                        "42704",
                        format!(
                            "foreign key constraint \"{target_fk}\" referenced by PARTITION BY REFERENCE does not exist"
                        ),
                    )
                })?;
                self.reference_check_parent(name, &rspec)?;
                record.reference_spec = Some(rspec);
            }
            let skip_unique_key_rule = clause.strategy.makes_its_partitions();
            if !skip_unique_key_rule {
                // The columns marked as the primary key are one key together.
                let primary: Vec<String> = new_columns
                    .iter()
                    .filter(|c| c.primary_key)
                    .map(|c| c.name.clone())
                    .collect();
                if !primary.is_empty() {
                    Self::partition_refuse_unique_for(&record.key, &primary, "PRIMARY KEY")?;
                }
                for column in &new_columns {
                    if column.unique && !column.primary_key {
                        let columns = std::slice::from_ref(&column.name);
                        Self::partition_refuse_unique_for(&record.key, columns, "UNIQUE")?;
                    }
                }
                for constraint in &new_constraints {
                    match constraint {
                        TableConstraint::PrimaryKey { columns, .. } => {
                            Self::partition_refuse_unique_for(&record.key, columns, "PRIMARY KEY")?;
                        }
                        TableConstraint::Unique { columns, .. } => {
                            Self::partition_refuse_unique_for(&record.key, columns, "UNIQUE")?;
                        }
                        TableConstraint::ForeignKey { .. } | TableConstraint::Check { .. } => {}
                    }
                }
            }
            new_constraints.push(TableConstraint::Check {
                name: Some(PARENT_CONSTRAINT_NAME.to_string()),
                expression: LogicalExpr::Literal(Value::Boolean(true)),
            });
            Some(record)
        } else {
            None
        };

        Ok(Some(PartitionCreate {
            plan: LogicalPlan::CreateTable {
                name: name.clone(),
                columns: new_columns,
                if_not_exists: *if_not_exists,
                constraints: new_constraints,
            },
            key: key_record,
            partition_of,
            inherited_fks,
            _parent_lock: parent_lock,
        }))
    }

    /// The catalog locks of `tables`, for a statement that changes the
    /// partitions of one of them: taken before it reads the partitions it
    /// checks against, held until the value drops. All of them or none while it waits, since
    /// transactions write these tables in any order.
    pub(crate) fn partition_lock(&self, tables: &[&str], statement: &str) -> Result<ParentLock<'_>> {
        let mut sorted: Vec<&str> = tables.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        let scope = self.storage.table_locks().statement_scope();
        let guard = self.storage.main_catalog_write_together(&sorted, statement)?;
        Ok(ParentLock {
            _guard: guard,
            _scope: scope,
        })
    }

    /// Lock what a new partition `name` of `parent` concerns ([`Self::partition_tables_of_new`]).
    fn partition_lock_create(
        &self,
        parent: &str,
        name: &str,
        constraints: &[TableConstraint],
        statement: &str,
    ) -> Result<ParentLock<'_>> {
        let find = || Ok((self.partition_tables_of_new(parent, name, constraints)?, ()));
        let (locked, ()) = self.partition_lock_found(statement, find)?;
        Ok(locked)
    }

    /// What a new partition `name` of `parent` concerns: both, the tables that get a partition
    /// to go with it, the tables that the foreign keys of all these refer to, and the DEFAULT
    /// partition, whose rows it is checked against.
    fn partition_tables_of_new(
        &self,
        parent: &str,
        name: &str,
        constraints: &[TableConstraint],
    ) -> Result<BTreeSet<String>> {
        if is_empty_cluster_creation() {
            return Ok(BTreeSet::from([name.to_string()]));
        }
        let mut touched = BTreeSet::from([name.to_string()]);
        for constraint in constraints {
            if let TableConstraint::ForeignKey { references_table, .. } = constraint {
                touched.insert(references_table.clone());
            }
        }
        let mut get_one = BTreeSet::new();
        let mut next = vec![parent.to_string()];
        while let Some(table) = next.pop() {
            if get_one.contains(&table) {
                continue;
            }
            if let Ok(inherited) = self.storage.catalog().load_table_constraints(&table) {
                touched.extend(inherited.foreign_keys.into_iter().map(|key| key.references_table));
            }
            next.extend(self.reference_children_of(&table)?);
            get_one.insert(table);
        }
        touched.extend(get_one);
        touched.extend(self.partition_default_tables(parent)?);
        Ok(touched)
    }

    /// The DEFAULT partition of `parent` and the partitions below it.
    fn partition_default_tables(&self, parent: &str) -> Result<Vec<String>> {
        let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
            return Ok(Vec::new());
        };
        let Some(default) = table.partitions.iter().find(|p| p.bound.is_default()) else {
            return Ok(Vec::new());
        };
        let mut tables = catalog::tables_below(&self.storage, &default.name)?;
        tables.push(default.name.clone());
        Ok(tables)
    }

    /// Lock what `ATTACH PARTITION child` to `parent` reads or changes.
    fn partition_lock_attach(&self, parent: &str, child: &str) -> Result<ParentLock<'_>> {
        let find = || {
            let mut changed = catalog::tables_below(&self.storage, child)?;
            changed.push(child.to_string());
            changed.push(parent.to_string());
            let mut touched = BTreeSet::new();
            for table in changed {
                for key in self.storage.catalog().load_table_constraints(&table)?.foreign_keys {
                    touched.insert(key.references_table);
                }
                touched.insert(table);
            }
            touched.extend(self.partition_default_tables(parent)?);
            Ok((touched, ()))
        };
        let (locked, ()) = self.partition_lock_found("ALTER TABLE … ATTACH PARTITION", find)?;
        Ok(locked)
    }

    /// Before the statement's own locks, those of `ALTER TABLE … ALTER CONSTRAINT` on a
    /// partitioned table: every table with a copy of the key, and the tables these refer to.
    /// `None` for any other statement.
    pub(crate) fn partition_lock_constraint_change(&self, plan: &LogicalPlan) -> Result<Option<ParentLock<'_>>> {
        let LogicalPlan::AlterTableAlterConstraintEnforcement {
            table_name,
            constraint_name,
            enforcement,
        } = plan
        else {
            return Ok(None);
        };
        if self.storage.is_branch_active() || catalog::partitioned_table(&self.storage, table_name)?.is_none() {
            return Ok(None);
        }
        let find = || {
            let keys = self.partition_fk_and_copies(table_name, constraint_name, *enforcement)?;
            let tables = keys.into_iter().map(|(table, _)| table).chain([table_name.clone()]);
            let owners = self.storage.catalog().main_constraint_result_owners(tables.collect())?;
            Ok((owners.into_iter().collect(), ()))
        };
        let (locked, ()) = self.partition_lock_found("ALTER TABLE … ALTER CONSTRAINT", find)?;
        Ok(Some(locked))
    }

    /// An attempt of a statement that could not get the tables for a new partition before
    /// ([`WaitingForPartitions`]) locks them here, before anything else, unless somebody made
    /// the partition meanwhile.
    #[inline]
    pub(crate) fn partition_lock_noted(&self, scope: &storage::table_locks::StatementLockScope<'_>) -> Result<()> {
        if !LOCK_FOR_PARTITION.with(Cell::get) {
            return Ok(());
        }
        self.partition_lock_noted_tables(scope)
    }

    #[cold]
    fn partition_lock_noted_tables(&self, scope: &storage::table_locks::StatementLockScope<'_>) -> Result<()> {
        LOCK_FOR_PARTITION.with(|lock| lock.set(false));
        if self.storage.is_branch_active() {
            return Ok(());
        }
        // One that lacks a second partition of a table goes on to have the table to itself, or
        // it could be sent back for each of its rows.
        let is_missing = |needed: &NeededPartition| -> Result<bool> {
            Ok(needed.again
                || catalog::partitioned_table(&self.storage, &needed.table)?
                    .is_some_and(|table| !needed.rows.have_one_in(&table)))
        };
        let level = storage::table_locks::MAIN_LEVEL;
        let noted = NEEDS_PARTITION.with(|noted| noted.borrow().clone());
        loop {
            let mut missing = Vec::new();
            for needed in &noted {
                if is_missing(needed)? {
                    missing.push(needed);
                }
            }
            if missing.is_empty() {
                break;
            }
            // The tables above them shared, from the root down, as statements do that come to
            // them through these.
            let mut above: BTreeSet<(usize, String)> = BTreeSet::new();
            for needed in &missing {
                let path = catalog::tables_above(&self.storage, &needed.table)?;
                above.extend(path.into_iter().rev().enumerate());
            }
            for (_, table) in &above {
                if !missing.iter().any(|needed| needed.table == *table) {
                    scope.lock_shared(level, table)?;
                }
            }
            // Then all that the partitions need, together.
            let find = || {
                let mut all = BTreeSet::new();
                let mut of_each = Vec::new();
                for needed in &missing {
                    let tables = self.partition_tables_of_new(&needed.table, &needed.name, &[])?;
                    all.extend(tables.iter().cloned());
                    of_each.push((needed.table.as_str(), tables));
                }
                Ok((all, of_each))
            };
            let (mut locked, of_each) = self.partition_lock_found("a new partition", find)?;
            let mut all_missing = true;
            for needed in &missing {
                all_missing = all_missing && is_missing(needed)?;
            }
            if all_missing {
                locked._guard.leave_to_the_statement();
                for (table, tables) in &of_each {
                    self.storage
                        .table_locks()
                        .expect_partition(level, table, tables.iter().map(String::as_str));
                }
                break;
            }
            // Whom this one waited for made it: nothing to keep others out for.
        }
        // The statement was planned before it waited. It keeps the locks and is planned again.
        if !storage::layout_epochs::statement_still_valid() {
            let table = noted.first().map_or("", |needed| needed.table.as_str());
            return Err(storage::layout_epochs::layout_changed(table));
        }
        Ok(())
    }

    /// Until the value drops, what the running statement locks to make partitions is held
    /// exclusively, and shared from then on: a partition is there for everybody at once,
    /// unless a transaction made it, and the statement can be a routine that goes on for long.
    pub(crate) fn partition_locks_shared_afterwards(&self) -> Option<storage::table_locks::SharedAfterwards<'_>> {
        if storage::ddl_journal::current().is_some() {
            return None;
        }
        self.storage.table_locks().shared_afterwards()
    }

    /// Make partition `name` of `parent`, which `rows` of the running statement need. With the
    /// table as it is then, and whether this statement made it: another can have been first.
    ///
    /// A statement that has made one partition cannot be run again, so it must not be refused
    /// the next one: it keeps the locks until its rows are stored
    /// ([`Self::partition_locks_shared_afterwards`]).
    pub(crate) fn partition_make_for_rows(
        &self,
        parent: &str,
        name: &str,
        bound: &PartitionBound,
        rows: RowsWithout,
        txn: Option<&storage::Transaction>,
    ) -> Result<(Arc<PartitionedTable>, bool)> {
        let there = || -> Result<Option<Arc<PartitionedTable>>> {
            Ok(catalog::partitioned_table(&self.storage, parent)?.filter(|table| rows.have_one_in(table)))
        };
        let make = || -> Result<bool> {
            let _locked = if self.storage.is_branch_active() {
                None
            } else {
                let mut locked = self.partition_lock_create(parent, name, &[], "a new partition")?;
                if there()?.is_some() {
                    return Ok(false);
                }
                locked._guard.leave_to_the_statement();
                Some(locked)
            };
            self.partition_create_child(parent, name, bound, txn)?;
            Ok(true)
        };
        let locks = self.storage.table_locks();
        let before = if storage::ddl_journal::current().is_none() {
            locks.before_new_partition()
        } else {
            None
        };
        let made = make();
        if let Some(before) = before {
            locks.partition_is_made(before, storage::table_locks::MAIN_LEVEL, parent);
        }
        let made = match made {
            Ok(made) => made,
            Err(err) => {
                if let Some(table) = there()? {
                    return Ok((table, false));
                }
                // Two statements that both hold the table and both need a partition: this one
                // lets go, by running again.
                if err.is_table_lock_upgrade_refused() && storage::layout_epochs::statement_may_retry() {
                    WaitingForPartitions::note(NeededPartition {
                        table: parent.to_string(),
                        name: name.to_string(),
                        rows,
                        again: false,
                    });
                    return Err(storage::layout_epochs::layout_changed(parent));
                }
                return Err(err);
            }
        };
        let table = catalog::partitioned_table(&self.storage, parent)?
            .ok_or_else(|| Error::internal("a partitioned table disappeared while it got a partition"))?;
        Ok((table, made))
    }

    /// Lock the tables `find` names, all together, so that no other statement holds one of
    /// them while it waits for another. With what `find` gives besides, as it is under the locks.
    pub(crate) fn partition_lock_found<T>(
        &self,
        statement: &str,
        find: impl Fn() -> Result<(BTreeSet<String>, T)>,
    ) -> Result<(ParentLock<'_>, T)> {
        let (mut tables, _) = find()?;
        loop {
            let names: Vec<&str> = tables.iter().map(String::as_str).collect();
            let locked = self.partition_lock(&names, statement)?;
            let (now, found) = find()?;
            if now.is_subset(&tables) {
                return Ok((locked, found));
            }
            drop(locked);
            tables = now;
        }
    }

    /// Stage the partition records of a `CREATE TABLE` into its DDL batch.
    pub(crate) fn partition_stage_create(
        &self,
        create: &PartitionCreate<'_>,
        name: &str,
        ddl: &mut storage::DdlBatch<'_>,
    ) -> Result<()> {
        if let Some(record) = &create.key {
            catalog::stage_key_record(name, record, ddl)?;
            if let Some(ref rspec) = record.reference_spec {
                catalog::stage_reference_child(&rspec.parent_table, name, ddl)?;
            }
            if let Some(ref cspec) = record.community_spec {
                catalog::stage_community_edges_ref(&cspec.edges, name, ddl)?;
            }
        }
        if let Some((parent, bound_sql)) = &create.partition_of {
            catalog::stage_partition(parent, name, bound_sql, ddl)?;
        }
        for (fk_name, parent_table, parent_fk_name) in &create.inherited_fks {
            catalog::stage_fk_parent(name, fk_name, parent_table, parent_fk_name, ddl)?;
        }
        Ok(())
    }

    fn partition_after_ddl(&self) {
        catalog::forget(&self.storage);
        self.invalidate_plan_cache();
        self.invalidate_result_cache();
    }

    /// `ALTER TABLE parent ATTACH PARTITION child { FOR VALUES … | DEFAULT }`.
    pub(crate) fn partition_attach(
        &self,
        parent: &str,
        child: &str,
        statement: &str,
        txn: Option<&storage::Transaction>,
    ) -> Result<u64> {
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            gate.require_relation_owner(parent)?;
            gate.require_relation_owner(child)?;
        }
        let bound_text = text_after_partition_name(statement);
        let meta = self.storage.catalog();
        if self.storage.is_branch_active() {
            return self.partition_attach_on_branch(parent, child, bound_text, txn);
        }
        // Everything is locked before the partitions and rows are checked, so
        // no other statement adds a partition or a row in between.
        let _lock = self.partition_lock_attach(parent, child)?;
        let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
            return Err(partition::wrong_object(format!(
                "\"{}\" is not partitioned. Declare its partition key first: ALTER TABLE {} PARTITION BY …",
                display_name(parent),
                display_name(parent)
            )));
        };
        if table.makes_its_partitions() {
            return Err(partition::wrong_object(format!(
                "\"{}\" creates its partitions itself",
                display_name(parent)
            )));
        }
        if catalog::detach_pending_ts(&self.storage, child)?.is_some() {
            return Err(partition::object_not_in_prerequisite_state(format!(
                "cannot attach \"{}\" while it is pending detach; run DETACH PARTITION ... FINALIZE first",
                display_name(child)
            )));
        }
        if catalog::parent_of(&self.storage, child)?.is_some() {
            return Err(partition::wrong_object(format!(
                "\"{}\" is already a partition",
                display_name(child)
            )));
        }
        if crate::storage::shard_catalog::key_record(&self.storage, child)?.is_some() {
            return Err(Error::sql_state(
                "42809",
                format!(
                    "cannot attach \"{}\" because it declares its own SHARD KEY; drop its SHARD KEY first",
                    display_name(child)
                ),
            ));
        }
        if let Some(root_sk) = crate::storage::shard_catalog::shard_key_info(&self.storage, parent)? {
            crate::shard::ddl::check_no_active_move_for_ddl(&self.storage, "ATTACH PARTITION on a sharded table")?;
            crate::shard::ddl::validate_existing_rows_served(&self.storage, child, &root_sk.columns)?;
        }
        // A table cannot become a partition of itself, at any distance.
        let mut above = parent.to_string();
        for _ in 0..64 {
            if above == child {
                return Err(partition::wrong_object(format!(
                    "\"{}\" cannot become a partition of \"{}\": that would make it a partition of itself",
                    display_name(child),
                    display_name(parent)
                )));
            }
            match catalog::parent_of(&self.storage, &above)? {
                Some(next) => above = next,
                None => break,
            }
        }
        let parent_schema = meta.get_table_schema(parent)?;
        let child_schema = meta.get_table_schema(child)?;
        let same_shape = parent_schema.columns.len() == child_schema.columns.len()
            && parent_schema
                .columns
                .iter()
                .zip(child_schema.columns.iter())
                .all(|(p, c)| p.name == c.name && p.data_type == c.data_type);
        if !same_shape {
            return Err(partition::unsupported(format!(
                "attaching \"{}\": its columns must have the names, types and order of the columns of \"{}\"",
                display_name(child),
                display_name(parent)
            )));
        }
        let mut constraints = meta.load_table_constraints(child)?;
        let parent_constraints = meta.load_table_constraints(parent)?;
        let child_keys = table_keys(&child_schema, &constraints);
        for (columns, primary) in table_keys(&parent_schema, &parent_constraints) {
            if !child_keys.iter().any(|(known, _)| same_columns(known, &columns)) {
                return Err(partition::unsupported(format!(
                    "attaching \"{}\": it needs a {} constraint on ({}) like the one of \"{}\"",
                    display_name(child),
                    if primary { "PRIMARY KEY" } else { "UNIQUE" },
                    columns.join(", "),
                    display_name(parent)
                )));
            }
        }
        let bound = parse_bound(bound_text, &table.key, &table.key_types)?;
        partition::validate_new_bound_with(
            display_name(child),
            &bound,
            table.partitions.iter().map(|p| (display_name(&p.name), &p.bound)),
            &table.key_collations,
        )?;
        // The rows the table already holds (in its partitions, when it is
        // itself partitioned) must fit the bound.
        let others: Vec<&PartitionBound> = table.partitions.iter().map(|p| &p.bound).collect();
        let holds = |bound: &PartitionBound, key: &[KeyDatum]| {
            bound.contains_with(key, &table.key_types, table.hash_mode, &table.key_collations)
        };
        for holder in self.partition_row_holders(child)? {
            let (rows, schema) = self.partition_rows_now(&holder, txn)?;
            for row in &rows {
                let key = Self::partition_key_of_row(&table, &schema, row)?;
                let fits = if bound.is_default() {
                    !others.iter().any(|b| holds(b, &key))
                } else {
                    holds(&bound, &key)
                };
                if !fits {
                    return Err(Error::constraint_violation(format!(
                        "partition constraint of relation \"{}\" {}",
                        display_name(child),
                        partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                    )));
                }
            }
        }
        self.partition_default_has_no_row_for(&table, &bound, txn)?;
        self.partition_refuse_shared_keys_twice(&table, child, txn)?;

        // Validate parent foreign keys against existing rows of `child` (and link/clone them).
        let mut fk_links: Vec<(String, String, String, String)> = Vec::new();
        let mut child_fk_specs: Vec<(String, sql::ForeignKeyConstraint)> = Vec::new();
        for pfk in &parent_constraints.foreign_keys {
            if let Some(existing) = constraints
                .foreign_keys
                .iter()
                .find(|cfk| same_fk_definition(cfk, pfk))
            {
                fk_links.push((child.to_string(), existing.name.clone(), parent.to_string(), pfk.name.clone()));
                child_fk_specs.push((existing.name.clone(), pfk.clone()));
            } else {
                self.partition_validate_fk_rows(
                    child,
                    &pfk.columns,
                    &pfk.references_table,
                    &pfk.references_columns,
                    pfk.enforcement,
                    txn,
                )?;
                let cloned_name = non_colliding_fk_name(&constraints, child, &pfk.name);
                let mut cloned = pfk.clone();
                cloned.name = cloned_name.clone();
                cloned.table_name = child.to_string();
                constraints.foreign_keys.push(cloned);
                fk_links.push((child.to_string(), cloned_name.clone(), parent.to_string(), pfk.name.clone()));
                child_fk_specs.push((cloned_name, pfk.clone()));
            }
        }

        let key_columns = catalog::ancestor_key_columns(&self.storage, parent, &table.key)?;
        constraints
            .check_constraints
            .retain(|c| c.name != BOUND_CONSTRAINT_NAME);
        constraints.add_check(sql::CheckConstraint::new(
            BOUND_CONSTRAINT_NAME.to_string(),
            child.to_string(),
            serde_json::to_string(&partition::bound_check_expr(child, &key_columns)).unwrap_or_default(),
        ));
        // The partitions below the attached table, at every level: their bound
        // constraints now also have to see the key columns of the tables above it,
        // and any inherited parent FKs propagate downward too.
        let mut below: Vec<(String, sql::TableConstraints)> = Vec::new();
        let mut frontier: Vec<(String, Vec<(String, sql::ForeignKeyConstraint)>)> =
            vec![(child.to_string(), child_fk_specs)];
        while let Some((name, parent_fks)) = frontier.pop() {
            let Some(level) = catalog::partitioned_table(&self.storage, &name)? else {
                continue;
            };
            let mut columns = catalog::ancestor_key_columns(&self.storage, &name, &level.key)?;
            for column in &key_columns {
                if !columns.iter().any(|c| c.eq_ignore_ascii_case(column)) {
                    columns.push(column.clone());
                }
            }
            for partition in &level.partitions {
                let mut theirs = meta.load_table_constraints(&partition.name)?;
                theirs.check_constraints.retain(|c| c.name != BOUND_CONSTRAINT_NAME);
                theirs.add_check(sql::CheckConstraint::new(
                    BOUND_CONSTRAINT_NAME.to_string(),
                    partition.name.clone(),
                    serde_json::to_string(&partition::bound_check_expr(&partition.name, &columns)).unwrap_or_default(),
                ));
                let mut next_fks = Vec::new();
                for (parent_fk_name, pfk) in &parent_fks {
                    if let Some(existing) = theirs
                        .foreign_keys
                        .iter()
                        .find(|cfk| same_fk_definition(cfk, pfk))
                    {
                        fk_links.push((
                            partition.name.clone(),
                            existing.name.clone(),
                            name.clone(),
                            parent_fk_name.clone(),
                        ));
                        next_fks.push((existing.name.clone(), pfk.clone()));
                    } else {
                        let cloned_name = non_colliding_fk_name(&theirs, &partition.name, parent_fk_name);
                        let mut cloned = pfk.clone();
                        cloned.name = cloned_name.clone();
                        cloned.table_name = partition.name.clone();
                        theirs.foreign_keys.push(cloned);
                        fk_links.push((
                            partition.name.clone(),
                            cloned_name.clone(),
                            name.clone(),
                            parent_fk_name.clone(),
                        ));
                        next_fks.push((cloned_name, pfk.clone()));
                    }
                }
                below.push((partition.name.clone(), theirs));
                frontier.push((partition.name.clone(), next_fks));
            }
        }
        // Gap H: index inheritance, trigger inheritance, bound constraints, FK links, and catalog link commit atomically.
        storage::ddl_journal::run_atomic_ddl(&self.storage, || {
            self.partition_inherit_indexes(parent, child, txn)?;
            self.inherit_row_triggers_to_partition(parent, child)?;
            let mut ddl = storage::DdlBatch::new(&self.storage);
            // Every table whose records this statement writes, locked together in sorted order.
            let scope = self.storage.table_locks().statement_scope();
            ddl.hold_until_published(scope);
            let mut written: Vec<&str> = vec![parent, child];
            written.extend(below.iter().map(|(name, _)| name.as_str()));
            for fk in &constraints.foreign_keys {
                written.push(fk.references_table.as_str());
            }
            for (_, theirs) in &below {
                for fk in &theirs.foreign_keys {
                    written.push(fk.references_table.as_str());
                }
            }
            written.sort_unstable();
            written.dedup();
            let guard = self
                .storage
                .main_catalog_write(&written, "ALTER TABLE … ATTACH PARTITION")?;
            ddl.hold_until_published(guard);
            catalog::stage_partition(parent, child, &bound.to_sql(), &mut ddl)?;
            meta.stage_table_constraints(child, &constraints, &mut ddl)?;
            for (name, theirs) in &below {
                meta.stage_table_constraints(name, theirs, &mut ddl)?;
            }
            for (child_tbl, child_fk, parent_tbl, parent_fk) in &fk_links {
                catalog::stage_fk_parent(child_tbl, child_fk, parent_tbl, parent_fk, &mut ddl)?;
            }
            ddl.commit()?.wait_replicated();
            Ok(())
        })?;
        self.partition_after_ddl();
        Ok(0)
    }

    /// The partitions of a table that VECTOR or REFERENCE partitioning concerns, or whose
    /// partitions share a unique key, are main's alone: a branch that changes them is
    /// refused before it changes anything.
    pub(crate) fn partition_refuse_change_on_branch(&self, table: &PartitionedTable) -> Result<()> {
        let shares_keys = table.placing.is_some() && !self.partition_shared_keys(table)?.is_empty();
        let concerned = if table.placing.is_some() {
            table.referenced || shares_keys
        } else {
            table.placed_by().is_some()
        };
        if !concerned && table.vector_subpartition.is_none() {
            return Ok(());
        }
        Err(partition::unsupported(format!(
            "changing the partitions of \"{}\" on a branch: {}",
            display_name(&table.name),
            if table.referenced {
                "a table partitioned by REFERENCE follows them"
            } else if shares_keys {
                "they share a unique key that does not contain the columns of the partition key"
            } else {
                "the table creates them itself"
            }
        )))
    }

    /// `ALTER TABLE parent ATTACH PARTITION child ...` scoped to the active branch overlay.
    fn partition_attach_on_branch(
        &self,
        parent: &str,
        child: &str,
        bound_text: &str,
        txn: Option<&storage::Transaction>,
    ) -> Result<u64> {
        let Some(view) = self.storage.branch_view()? else {
            return Err(partition::unsupported("ATTACH PARTITION on an inactive branch"));
        };
        let _section = self.branch_ddl_section(&view)?;
        let mut lock_order = [parent, child];
        lock_order.sort_unstable();
        let _locks: Vec<_> = lock_order
            .into_iter()
            .map(|t| self.branch_ddl_preflight(&view, txn, t, "ALTER TABLE … ATTACH PARTITION"))
            .collect::<Result<Vec<_>>>()?;

        let meta = self.storage.catalog();
        let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
            return Err(partition::wrong_object(format!(
                "\"{}\" is not partitioned. Declare its partition key first: ALTER TABLE {} PARTITION BY …",
                display_name(parent),
                display_name(parent)
            )));
        };
        self.partition_refuse_change_on_branch(&table)?;
        if catalog::parent_of(&self.storage, child)?.is_some() {
            return Err(partition::wrong_object(format!(
                "\"{}\" is already a partition",
                display_name(child)
            )));
        }
        let mut above = parent.to_string();
        for _ in 0..64 {
            if above == child {
                return Err(partition::wrong_object(format!(
                    "\"{}\" cannot become a partition of \"{}\": that would make it a partition of itself",
                    display_name(child),
                    display_name(parent)
                )));
            }
            match catalog::parent_of(&self.storage, &above)? {
                Some(next) => above = next,
                None => break,
            }
        }
        let parent_schema = meta.get_table_schema(parent)?;
        let child_schema = meta.get_table_schema(child)?;
        let same_shape = parent_schema.columns.len() == child_schema.columns.len()
            && parent_schema
                .columns
                .iter()
                .zip(child_schema.columns.iter())
                .all(|(p, c)| p.name == c.name && p.data_type == c.data_type);
        if !same_shape {
            return Err(partition::unsupported(format!(
                "attaching \"{}\": its columns must have the names, types and order of the columns of \"{}\"",
                display_name(child),
                display_name(parent)
            )));
        }
        let constraints = meta.load_table_constraints(child)?;
        let parent_constraints = meta.load_table_constraints(parent)?;
        let child_keys = table_keys(&child_schema, &constraints);
        for (columns, primary) in table_keys(&parent_schema, &parent_constraints) {
            if !child_keys.iter().any(|(known, _)| same_columns(known, &columns)) {
                return Err(partition::unsupported(format!(
                    "attaching \"{}\": it needs a {} constraint on ({}) like the one of \"{}\"",
                    display_name(child),
                    if primary { "PRIMARY KEY" } else { "UNIQUE" },
                    columns.join(", "),
                    display_name(parent)
                )));
            }
        }
        let bound = parse_bound(bound_text, &table.key, &table.key_types)?;
        partition::validate_new_bound_with(
            display_name(child),
            &bound,
            table.partitions.iter().map(|p| (display_name(&p.name), &p.bound)),
            &table.key_collations,
        )?;
        let others: Vec<&PartitionBound> = table.partitions.iter().map(|p| &p.bound).collect();
        let holds = |bound: &PartitionBound, key: &[KeyDatum]| {
            bound.contains_with(key, &table.key_types, table.hash_mode, &table.key_collations)
        };
        for holder in self.partition_row_holders(child)? {
            let (rows, schema) = self.partition_rows_now(&holder, txn)?;
            for row in &rows {
                let key = Self::partition_key_of_row(&table, &schema, row)?;
                let fits = if bound.is_default() {
                    !others
                        .iter()
                        .any(|b| b.contains_with(&key, &table.key_types, table.hash_mode, &table.key_collations))
                } else {
                    bound.contains_with(&key, &table.key_types, table.hash_mode, &table.key_collations)
                };
                if !fits {
                    return Err(Error::constraint_violation(format!(
                        "partition constraint of relation \"{}\" {}",
                        display_name(child),
                        partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                    )));
                }
            }
        }
        self.partition_default_has_no_row_for(&table, &bound, txn)?;

        let level = view.branch_id();
        let pchain = crate::branch_schema::parent_chain(&view);
        let mut children = catalog::child_list_active(&self.storage, parent)?;
        if !children.iter().any(|c| c == child) {
            children.push(child.to_string());
        }
        let mut batch = rocksdb::WriteBatch::default();
        catalog::stage_branch_partbase_if_absent(&self.storage, level, parent, pchain, &mut batch)?;
        catalog::stage_branch_partbound(&self.storage, level, child, Some(&bound.to_sql()), &mut batch)?;
        catalog::stage_branch_partparent(&self.storage, level, child, Some(parent), &mut batch)?;
        catalog::stage_branch_partchild(&self.storage, level, parent, &children, &mut batch)?;
        catalog::commit_branch_partition_batch(&self.storage, level, batch)?;
        Ok(0)
    }

    /// `ALTER TABLE parent DETACH PARTITION child` scoped to the active branch overlay.
    fn partition_detach_on_branch(
        &self,
        parent: &str,
        child: &str,
        mode: DetachMode,
        txn: Option<&storage::Transaction>,
    ) -> Result<u64> {
        if mode == DetachMode::Finalize {
            return Err(partition::object_not_in_prerequisite_state(format!(
                "partition \"{}\" is not pending detach on this branch",
                display_name(child)
            )));
        }
        if mode == DetachMode::Concurrently {
            self.partition_notice(
                "NOTICE",
                "DETACH PARTITION CONCURRENTLY on a branch runs as plain DETACH PARTITION (branch DDL is exclusive)"
                    .to_string(),
            );
        }
        let Some(view) = self.storage.branch_view()? else {
            return Err(partition::unsupported("DETACH PARTITION on an inactive branch"));
        };
        let _section = self.branch_ddl_section(&view)?;
        let mut lock_order = [parent, child];
        lock_order.sort_unstable();
        let _locks: Vec<_> = lock_order
            .into_iter()
            .map(|t| self.branch_ddl_preflight(&view, txn, t, "ALTER TABLE … DETACH PARTITION"))
            .collect::<Result<Vec<_>>>()?;

        if catalog::parent_of(&self.storage, child)?.as_deref() != Some(parent) {
            return Err(Error::query_execution(format!(
                "relation \"{}\" is not a partition of relation \"{}\"",
                display_name(child),
                display_name(parent)
            )));
        }
        if let Some(table) = catalog::partitioned_table(&self.storage, parent)? {
            self.partition_refuse_change_on_branch(&table)?;
        }
        self.partition_check_detach_inbound_fks(parent, child, txn)?;

        let level = view.branch_id();
        let pchain = crate::branch_schema::parent_chain(&view);
        let mut children = catalog::child_list_active(&self.storage, parent)?;
        children.retain(|c| c != child);
        let mut batch = rocksdb::WriteBatch::default();
        catalog::stage_branch_partbase_if_absent(&self.storage, level, parent, pchain, &mut batch)?;
        catalog::stage_branch_partbound(&self.storage, level, child, None, &mut batch)?;
        catalog::stage_branch_partparent(&self.storage, level, child, None, &mut batch)?;
        catalog::stage_branch_partchild(&self.storage, level, parent, &children, &mut batch)?;
        catalog::commit_branch_partition_batch(&self.storage, level, batch)?;
        Ok(0)
    }
    /// against an outbound foreign key (MATCH SIMPLE: rows with any NULL key column pass).
    fn partition_validate_fk_rows(
        &self,
        table_or_child: &str,
        fk_columns: &[String],
        references_table: &str,
        references_columns: &[String],
        enforcement: sql::ConstraintEnforcement,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        if enforcement == sql::ConstraintEnforcement::NotEnforced
            || self.session_fk_mode() == crate::FkValidationMode::Off
            || *self.fk_validation_source.read() == crate::FkValidationSource::Proxy
        {
            return Ok(());
        }
        let catalog = self.storage.catalog();
        let ref_cols = Self::resolve_fk_referenced_columns(&catalog, references_table, references_columns)?;
        for holder in self.partition_row_holders(table_or_child)? {
            let (rows, schema) = self.partition_rows_now(&holder, txn)?;
            for row in &rows {
                let mut probe = Vec::with_capacity(fk_columns.len());
                let mut has_null = false;
                for col in fk_columns {
                    let Some(idx) = schema.get_column_index(col) else {
                        return Err(Self::fk_column_does_not_exist(col));
                    };
                    let val = row.values.get(idx).cloned().unwrap_or(Value::Null);
                    if matches!(val, Value::Null) {
                        has_null = true;
                        break;
                    }
                    probe.push(val);
                }
                if has_null {
                    continue;
                }
                if !self.check_referencing_rows_exist(references_table, &ref_cols, &probe, txn)? {
                    return Err(Error::constraint_violation(format!(
                        "foreign key constraint on table \"{}\" referencing \"{}\" violated by existing row",
                        display_name(table_or_child),
                        display_name(references_table)
                    )));
                }
            }
        }
        Ok(())
    }

    /// Refuse `DETACH PARTITION` if any inbound FK referencing `parent` (or its
    /// ancestors) still has referencing rows matching rows held in `child`.
    fn partition_check_detach_inbound_fks(
        &self,
        parent: &str,
        child: &str,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        if self.session_fk_mode() == crate::FkValidationMode::Off
            || *self.fk_validation_source.read() == crate::FkValidationSource::Proxy
        {
            return Ok(());
        }
        let referencing = self.storage.catalog().get_referencing_fks_with_ancestors(parent)?;
        if referencing.is_empty() {
            return Ok(());
        }
        let mut child_tree: HashSet<String> = HashSet::new();
        let mut frontier = vec![child.to_string()];
        while let Some(cur) = frontier.pop() {
            if child_tree.insert(cur.clone()) {
                if let Some(pt) = catalog::partitioned_table(&self.storage, &cur)? {
                    frontier.extend(pt.partitions.iter().map(|p| p.name.clone()));
                }
            }
        }
        let holders = self.partition_row_holders(child)?;
        for fk in &referencing {
            if fk.enforcement == sql::ConstraintEnforcement::NotEnforced
                || child_tree.contains(&fk.table_name)
            {
                continue;
            }
            if let Some(pt) = catalog::partitioned_table(&self.storage, &fk.table_name)? {
                if !pt.unrouted_rows {
                    continue;
                }
            }
            for holder in &holders {
                let (rows, schema) = self.partition_rows_now(holder, txn)?;
                for row in &rows {
                    let mut ref_vals = Vec::with_capacity(fk.references_columns.len());
                    let mut has_null = false;
                    for col in &fk.references_columns {
                        let val = schema
                            .get_column_index(col)
                            .and_then(|idx| row.values.get(idx).cloned())
                            .unwrap_or(Value::Null);
                        if matches!(val, Value::Null) {
                            has_null = true;
                            break;
                        }
                        ref_vals.push(val);
                    }
                    if has_null {
                        continue;
                    }
                    if self.check_referencing_rows_exist(&fk.table_name, &fk.columns, &ref_vals, txn)? {
                        return Err(Error::constraint_violation(format!(
                            "removing partition \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
                            display_name(child),
                            fk.name,
                            display_name(&fk.table_name)
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    fn partition_wait_detach_snapshots(&self, child: &str, step1a_commit_ts: u64) -> Result<()> {
        let timeout_ms = crate::session_lock_timeout_tls()
            .filter(|&ms| ms > 0)
            .or_else(|| self.effective_statement_timeout_ms());
        let started = std::time::Instant::now();
        let conflict = self.storage.conflict_registry();
        while conflict.has_active_snapshot_at_or_below(step1a_commit_ts) {
            if crate::session_take_cancel_request() {
                return Err(Error::query_cancelled("DETACH PARTITION CONCURRENTLY cancelled"));
            }
            let waited = started.elapsed();
            if let Some(limit_ms) = timeout_ms {
                if waited >= std::time::Duration::from_millis(limit_ms) {
                    return Err(Error::table_lock_timeout(
                        child,
                        "an active transaction holds a snapshot from before DETACH CONCURRENTLY",
                        waited,
                    ));
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        Ok(())
    }

    /// Lock every table that `DETACH PARTITION child` of `parent` reads or changes: no row
    /// comes to refer to one of the partition between the check and the end.
    fn partition_lock_detach(&self, parent: &str, child: &str) -> Result<ParentLock<'_>> {
        let find = || Ok((self.partition_detach_touches(parent, child)?, ()));
        let (locked, ()) = self.partition_lock_found("ALTER TABLE … DETACH PARTITION", find)?;
        Ok(locked)
    }

    fn partition_detach_touches(&self, parent: &str, child: &str) -> Result<BTreeSet<String>> {
        let meta = self.storage.catalog();
        let mut touched = BTreeSet::from([parent.to_string()]);
        // What is taken out: the partition, those below it, and their mirrors.
        let mut taken_out = vec![child.to_string()];
        while let Some(table) = taken_out.pop() {
            if !touched.insert(table.clone()) {
                continue;
            }
            for key in meta.load_table_constraints(&table)?.foreign_keys {
                touched.insert(key.references_table);
            }
            if let Some(partitioned) = catalog::partitioned_table(&self.storage, &table)? {
                taken_out.extend(partitioned.partitions.iter().map(|p| p.name.clone()));
            }
            let Some(of) = catalog::parent_of(&self.storage, &table)? else {
                continue;
            };
            for follower in self.reference_children_of(&of)? {
                touched.insert(follower);
            }
            taken_out.extend(self.reference_mirrors_under(&of, &table)?);
        }
        for key in meta.get_referencing_fks_with_ancestors(parent)? {
            touched.insert(key.table_name);
        }
        Ok(touched)
    }

    /// `ALTER TABLE parent DETACH PARTITION child [CONCURRENTLY | FINALIZE]`:
    /// the partition becomes an ordinary table again and keeps its rows.
    /// `CONCURRENTLY` executes the PostgreSQL 2-phase protocol using
    /// `meta:partdetach:<child>` and `WriteConflictRegistry::has_active_snapshot_at_or_below`.
    pub(crate) fn partition_detach(
        &self,
        parent: &str,
        child: &str,
        statement: &str,
        txn: Option<&storage::Transaction>,
    ) -> Result<u64> {
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            gate.require_relation_owner(parent)?;
        }
        let tail = text_after_partition_name(statement);
        let mode = if tail.is_empty() {
            DetachMode::Plain
        } else if tail.eq_ignore_ascii_case("CONCURRENTLY") {
            DetachMode::Concurrently
        } else if tail.eq_ignore_ascii_case("FINALIZE") {
            DetachMode::Finalize
        } else {
            return Err(Error::sql_parse(format!(
                "unexpected text after DETACH PARTITION: {tail}"
            )));
        };
        // They commit in steps and wait for transactions, their own among them.
        if mode != DetachMode::Plain && txn.is_some() {
            return Err(crate::ddl_txn::refuse(
                &format!("ALTER TABLE ... DETACH PARTITION {tail}"),
                "it commits in steps and waits for other transactions",
            ));
        }
        if self.storage.is_branch_active() {
            return self.partition_detach_on_branch(parent, child, mode, txn);
        }
        let meta = self.storage.catalog();
        if catalog::parent_of(&self.storage, child)?.as_deref() != Some(parent) {
            return Err(Error::query_execution(format!(
                "relation \"{}\" is not a partition of relation \"{}\"",
                display_name(child),
                display_name(parent)
            )));
        }
        if catalog::partitioned_table(&self.storage, parent)?
            .is_some_and(|pt| pt.moves_rows_itself() && pt.partitions.len() <= 1)
            && !INTERNAL_PARTITION.with(Cell::get)
        {
            return Err(partition::wrong_object(format!(
                "cannot detach the last partition of \"{}\"",
                display_name(parent)
            )));
        }
        if catalog::partitioned_table(&self.storage, parent)?
            .is_some_and(|pt| pt.makes_its_partitions())
            && !INTERNAL_PARTITION.with(Cell::get)
        {
            return Err(partition::unsupported(format!(
                "DETACH PARTITION on \"{}\" (its partitions are managed by the engine)",
                display_name(parent)
            )));
        }
        let pending_ts = catalog::detach_pending_ts(&self.storage, child)?;
        match (mode, pending_ts) {
            (DetachMode::Plain | DetachMode::Concurrently, Some(_)) => {
                return Err(partition::object_not_in_prerequisite_state(format!(
                    "partition \"{}\" is already pending detach; run ALTER TABLE {} DETACH PARTITION {} FINALIZE",
                    display_name(child),
                    display_name(parent),
                    display_name(child)
                )));
            }
            (DetachMode::Finalize, None) => {
                return Err(partition::object_not_in_prerequisite_state(format!(
                    "partition \"{}\" is not pending detach",
                    display_name(child)
                )));
            }
            _ => {}
        }

        // Phase 1a + 1b for CONCURRENTLY / FINALIZE.
        match mode {
            DetachMode::Plain => {}
            DetachMode::Concurrently => {
                // Under the locks, so that a row that would make phase 2 fail is seen before
                // the partition is marked.
                let locked = self.partition_lock_detach(parent, child)?;
                self.partition_check_detach_inbound_fks(parent, child, txn)?;
                let step1a_commit_ts = storage::ddl_journal::run_atomic_ddl(&self.storage, || {
                    let mut ddl = storage::DdlBatch::new(&self.storage);
                    let scope = self.storage.table_locks().statement_scope();
                    ddl.hold_until_published(scope);
                    let mut tables_lock = [parent, child];
                    tables_lock.sort_unstable();
                    let guard = self
                        .storage
                        .main_catalog_write(&tables_lock, "ALTER TABLE … DETACH PARTITION CONCURRENTLY")?;
                    ddl.hold_until_published(guard);
                    let ts = self.storage.current_timestamp();
                    let _ = self.storage.next_timestamp();
                    catalog::stage_detach_pending(child, ts, &mut ddl)?;
                    ddl.commit()?.wait_replicated();
                    Ok(ts)
                })?;
                drop(locked);
                self.partition_after_ddl();
                // Wait outside any catalog lock; on timeout meta:partdetach:<child> stays persisted.
                self.partition_wait_detach_snapshots(child, step1a_commit_ts)?;
            }
            DetachMode::Finalize => {
                if let Some(ts) = pending_ts {
                    self.partition_wait_detach_snapshots(child, ts)?;
                }
            }
        }

        // Phase 2: finalize detach atomically.
        let _locked = self.partition_lock_detach(parent, child)?;
        storage::ddl_journal::run_atomic_ddl(&self.storage, || {
            self.partition_check_detach_inbound_fks(parent, child, txn)?;
            let mut ddl = storage::DdlBatch::new(&self.storage);
            let scope = self.storage.table_locks().statement_scope();
            ddl.hold_until_published(scope);
            let fk_refs: Vec<String> = meta
                .load_table_constraints(child)?
                .foreign_keys
                .into_iter()
                .map(|fk| fk.references_table)
                .collect();
            let mut tables_lock: Vec<&str> = vec![parent, child];
            for r in &fk_refs {
                tables_lock.push(r.as_str());
            }
            tables_lock.sort_unstable();
            tables_lock.dedup();
            let guard = self
                .storage
                .main_catalog_write(&tables_lock, "ALTER TABLE … DETACH PARTITION")?;
            ddl.hold_until_published(guard);
            if !catalog::stage_detach(parent, child, &mut ddl)? {
                return Err(Error::query_execution(format!(
                    "relation \"{}\" is not a partition of relation \"{}\"",
                    display_name(child),
                    display_name(parent)
                )));
            }
            catalog::stage_detach_pending_clear(child, &mut ddl);
            let mut constraints = meta.load_table_constraints(child)?;
            let before = constraints.check_constraints.len();
            constraints
                .check_constraints
                .retain(|c| c.name != BOUND_CONSTRAINT_NAME);
            if constraints.check_constraints.len() != before {
                meta.stage_table_constraints(child, &constraints, &mut ddl)?;
            }
            // Detached partition keeps its indexes as independent standalone indexes.
            for (idx_name, def) in meta.list_index_definitions()? {
                if def.table_name == child && catalog::index_parent(&self.storage, &idx_name)?.is_some() {
                    catalog::stage_index_parent_delete(&idx_name, &mut ddl);
                }
            }
            // Detached partition keeps its foreign keys as standalone FKs.
            for (fk_name, _, _) in catalog::all_fk_parents_for_table(&self.storage, child)? {
                catalog::stage_fk_parent_delete(child, &fk_name, &mut ddl);
            }
            // No row references the partition, so its mirrors are empty.
            let mirrors = self.reference_mirrors_under(parent, child)?;
            ddl.commit()?.wait_replicated();
            for mirror in mirrors {
                // It can be another user's table.
                let _as_the_system =
                    crate::privileges::access::act_as(crate::privileges::access::Principal::Unrestricted);
                let plan = self.partition_internal_plan(&format!("DROP TABLE {}", internal_name(&mirror)))?;
                self.execute_plan_with_params_inner(&plan, &[], txn, None, None)?;
            }
            // Gap G: remove inherited row triggers linked to this parent.
            self.detach_inherited_triggers_from_partition(parent, child)?;
            Ok(())
        })?;
        self.partition_after_ddl();
        Ok(0)
    }

    /// The table, as written, whose rows the statement moves into its partitions: `ALTER TABLE …
    /// REDISTRIBUTE`, or `PARTITION BY` with a list of the partitions.
    fn partition_table_that_moves(sql_text: &str) -> Option<String> {
        let clean = sql::Parser::strip_sql_comments(sql_text);
        let mut words = partition::words(clean.trim()).skip(2).peekable();
        if words.peek().is_some_and(|w| w.eq_ignore_ascii_case("IF")) {
            words.next();
            words.next();
        }
        if words.peek().is_some_and(|w| w.eq_ignore_ascii_case("ONLY")) {
            words.next();
        }
        let raw_name = words.next()?;
        let verb = words.next()?.trim_end_matches(';');
        let moves = verb.eq_ignore_ascii_case("REDISTRIBUTE")
            || (verb.eq_ignore_ascii_case("PARTITION")
                && matches!(extract_partition_by(&clean), Some(Ok(clause)) if clause.mysql_inline.is_some()));
        moves.then(|| raw_name.to_string())
    }

    /// Does this `ALTER` move the rows of a table into its partitions? In a transaction block
    /// it has to run in the transaction, which can have made the partitions.
    pub(crate) fn partition_moves_rows(sql_text: &str) -> bool {
        Self::partition_table_that_moves(sql_text).is_some()
    }

    /// Rows that `txn` changed itself do not move into partitions (0A000).
    pub(crate) fn partition_refuse_move_over_staged_rows(
        &self,
        sql_text: &str,
        txn: &storage::Transaction,
    ) -> Result<()> {
        let Some(raw_name) = Self::partition_table_that_moves(sql_text) else {
            return Ok(());
        };
        let name = self.partition_planner_name(&raw_name);
        if txn.has_staged_changes(&name) {
            return Err(Error::ddl_over_staged_rows("ALTER TABLE … REDISTRIBUTE", &name));
        }
        Ok(())
    }

    /// `ALTER TABLE t PARTITION BY …` and `ALTER TABLE t REDISTRIBUTE`: `None`
    /// for any other statement. In `txn` when a session's transaction is open.
    pub(crate) fn partition_alter_statement(
        &self,
        sql_text: &str,
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<u64>> {
        let clean = sql::Parser::strip_sql_comments(sql_text);
        let trimmed = clean.trim().trim_end_matches(';').trim_end();
        if !crate::starts_with_icase(trimmed, "ALTER TABLE") {
            return Ok(None);
        }
        if let Some(reb) = partition::parse_rebalance_command(&clean)? {
            let name = self.partition_planner_name(&reb.table);
            crate::sql::dict::reserved::refuse_engine_table_ddl(&name, "ALTER TABLE")?;
            let meta = self.storage.catalog();
            if reb.if_exists && !meta.table_exists(&name)? {
                return Ok(Some(0));
            }
            if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
                gate.require_relation_owner(&name)?;
            }
            if !meta.table_exists(&name)? {
                return Err(Error::query_execution(format!(
                    "relation \"{}\" does not exist",
                    reb.table.trim_matches('"')
                )));
            }
            if self.storage.is_branch_active() {
                return Err(partition::unsupported(
                    "REBALANCE PARTITIONS cannot run on a branch",
                ));
            }
            let Some(table) = catalog::partitioned_table(&self.storage, &name)? else {
                return Err(partition::wrong_object(format!(
                    "\"{}\" is not partitioned",
                    display_name(&name)
                )));
            };
            return match table.key.strategy {
                partition::PartitionStrategy::Community => {
                    let Some(raw_algo) = reb.algorithm_raw.as_deref() else {
                        return Err(Error::sql_state(
                            "42601",
                            "REBALANCE PARTITIONS on a COMMUNITY table requires USING LEIDEN or \
                             USING LABEL_PROPAGATION",
                        ));
                    };
                    let algo = crate::graph::community::CommunityAlgorithm::parse(raw_algo)?;
                    self.community_rebalance(&name, reb.partitions, algo).map(Some)
                }
                partition::PartitionStrategy::Hilbert | partition::PartitionStrategy::Zorder => {
                    if reb.algorithm_raw.is_some() || reb.partitions.is_some() {
                        return Err(Error::sql_state(
                            "42601",
                            format!(
                                "REBALANCE PARTITIONS on a {} table does not accept USING or PARTITIONS",
                                table.key.strategy.keyword()
                            ),
                        ));
                    }
                    self.curve_rebalance_command(&name).map(Some)
                }
                _ => Err(partition::wrong_object(format!(
                    "\"{}\" does not support REBALANCE PARTITIONS",
                    display_name(&name)
                ))),
            };
        }
        let mut words = partition::words(trimmed).skip(2).peekable();
        if words.peek().is_some_and(|w| w.eq_ignore_ascii_case("IF")) {
            words.next();
            words.next();
        }
        if words.peek().is_some_and(|w| w.eq_ignore_ascii_case("ONLY")) {
            words.next();
        }
        let (Some(raw_name), Some(verb)) = (words.next(), words.next()) else {
            return Ok(None);
        };
        let redistribute = verb.eq_ignore_ascii_case("REDISTRIBUTE");
        let partition_by =
            verb.eq_ignore_ascii_case("PARTITION") && words.peek().is_some_and(|w| w.eq_ignore_ascii_case("BY"));
        // Wave P6 (Gap O): SET PARTITION TIER / SET PARTITION LIFECYCLE / DROP PARTITION LIFECYCLE / RUN PARTITION LIFECYCLE.
        let rest_tokens: Vec<&str> = words.collect();
        let redistribute_extra = redistribute && !rest_tokens.is_empty();
        let set_tier = verb.eq_ignore_ascii_case("SET")
            && rest_tokens.len() >= 3
            && rest_tokens.first().is_some_and(|w| w.eq_ignore_ascii_case("PARTITION"))
            && rest_tokens.get(1).is_some_and(|w| w.eq_ignore_ascii_case("TIER"));
        let set_lifecycle = verb.eq_ignore_ascii_case("SET")
            && rest_tokens.len() >= 2
            && rest_tokens.first().is_some_and(|w| w.eq_ignore_ascii_case("PARTITION"))
            && rest_tokens.get(1).is_some_and(|w| w.eq_ignore_ascii_case("LIFECYCLE"));
        let drop_lifecycle = verb.eq_ignore_ascii_case("DROP")
            && rest_tokens.len() == 2
            && rest_tokens.first().is_some_and(|w| w.eq_ignore_ascii_case("PARTITION"))
            && rest_tokens.get(1).is_some_and(|w| w.eq_ignore_ascii_case("LIFECYCLE"));
        let run_lifecycle = verb.eq_ignore_ascii_case("RUN")
            && rest_tokens.len() >= 2
            && rest_tokens.first().is_some_and(|w| w.eq_ignore_ascii_case("PARTITION"))
            && rest_tokens.get(1).is_some_and(|w| w.eq_ignore_ascii_case("LIFECYCLE"));
        let train_vector = verb.eq_ignore_ascii_case("TRAIN")
            && rest_tokens.len() == 2
            && rest_tokens.first().is_some_and(|w| w.eq_ignore_ascii_case("VECTOR"))
            && rest_tokens.get(1).is_some_and(|w| w.eq_ignore_ascii_case("CENTROIDS"));
        let split_vector = verb.eq_ignore_ascii_case("SPLIT")
            && rest_tokens.len() == 3
            && rest_tokens.first().is_some_and(|w| w.eq_ignore_ascii_case("VECTOR"))
            && rest_tokens.get(1).is_some_and(|w| w.eq_ignore_ascii_case("PARTITION"));
        if !redistribute
            && !partition_by
            && !set_tier
            && !set_lifecycle
            && !drop_lifecycle
            && !run_lifecycle
            && !train_vector
            && !split_vector
        {
            return Ok(None);
        }
        let name = self.partition_planner_name(raw_name);
        crate::sql::dict::reserved::refuse_engine_table_ddl(&name, "ALTER TABLE")?;
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            gate.require_relation_owner(&name)?;
        }
        let meta = self.storage.catalog();
        if !meta.table_exists(&name)? {
            return Err(Error::query_execution(format!(
                "relation \"{}\" does not exist",
                raw_name.trim_matches('"')
            )));
        }
        if self.storage.is_branch_active() {
            return Err(partition::unsupported(
                "changing the partitioning of a table on a branch",
            ));
        }
        if set_tier {
            let tier_tok = rest_tokens.get(2).copied().unwrap_or_default();
            let tier = partition::PartitionTier::parse(tier_tok)
                .ok_or_else(|| Error::sql_state("22023", format!("unknown partition tier \"{tier_tok}\"")))?;
            let prec = if rest_tokens.get(3).is_some_and(|w| w.eq_ignore_ascii_case("PRECISION")) {
                let ptok = rest_tokens.get(4).copied().unwrap_or_default();
                Some(
                    partition::TierPrecision::parse(ptok)
                        .ok_or_else(|| Error::sql_state("22023", format!("unknown precision \"{ptok}\"")))?,
                )
            } else {
                None
            };
            self.set_partition_tier(&name, tier, prec)?;
            return Ok(Some(0));
        }
        if set_lifecycle {
            let pos = trimmed
                .to_ascii_uppercase()
                .find("LIFECYCLE")
                .ok_or_else(|| Error::sql_parse("missing LIFECYCLE clause"))?;
            let after = trimmed.get(pos + "LIFECYCLE".len()..).unwrap_or_default().trim();
            let inner = after
                .strip_prefix('(')
                .and_then(|s| s.strip_suffix(')'))
                .ok_or_else(|| Error::sql_parse("LIFECYCLE requires parentheses (...)"))?;
            let policy = partition::parse_lifecycle_clause(inner)?;
            let Some(table) = catalog::partitioned_table(&self.storage, &name)? else {
                return Err(partition::wrong_object(format!("\"{}\" is not partitioned", display_name(&name))));
            };
            if matches!(
                table.key.strategy,
                partition::PartitionStrategy::Community
                    | partition::PartitionStrategy::Hilbert
                    | partition::PartitionStrategy::Zorder
            ) {
                return Err(partition::unsupported(format!(
                    "LIFECYCLE on PARTITION BY {}",
                    table.key.strategy.keyword()
                )));
            }
            partition::refuse_lifecycle_without_time(&table.key)?;
            let mut ddl = storage::DdlBatch::new(&self.storage);
            catalog::stage_lifecycle_policy(&name, Some(&policy), &mut ddl)?;
            ddl.commit()?.wait_replicated();
            return Ok(Some(0));
        }
        if drop_lifecycle {
            let mut ddl = storage::DdlBatch::new(&self.storage);
            catalog::stage_lifecycle_policy(&name, None, &mut ddl)?;
            ddl.commit()?.wait_replicated();
            return Ok(Some(0));
        }
        if run_lifecycle {
            let ref_ts = if rest_tokens.len() >= 5
                && rest_tokens.get(2).is_some_and(|w| w.eq_ignore_ascii_case("AS"))
                && rest_tokens.get(3).is_some_and(|w| w.eq_ignore_ascii_case("OF"))
            {
                let lit = rest_tokens.get(4..).unwrap_or_default().join(" ");
                partition::parse_timestamp_unix_secs(&lit)?
            } else {
                chrono::Utc::now().timestamp()
            };
            let report = self.run_partition_lifecycle(Some(&name), ref_ts)?;
            return Ok(Some(report.total() as u64));
        }
        if train_vector {
            return self.vector_train_command(&name).map(Some);
        }
        if split_vector {
            let child_raw = rest_tokens.get(2).copied().unwrap_or_default();
            let child_full = self.partition_planner_name(child_raw);
            return self.vector_split_command(&name, &child_full).map(Some);
        }
        if redistribute {
            if redistribute_extra {
                return Err(partition::unsupported(
                    "ALTER TABLE … REDISTRIBUTE does not accept extra clauses (use REBALANCE PARTITIONS PARTITIONS m)",
                ));
            }
            return self.partition_redistribute(&name, txn).map(Some);
        }

        // ALTER TABLE t PARTITION BY …
        if catalog::partitioned_table(&self.storage, &name)?.is_some() {
            return Err(partition::wrong_object(format!(
                "\"{}\" is already partitioned",
                display_name(&name)
            )));
        }
        if catalog::parent_of(&self.storage, &name)?.is_some() {
            return Err(partition::unsupported(format!(
                "partitioning \"{}\", which is a partition",
                display_name(&name)
            )));
        }
        let Some(clause) = extract_partition_by(trimmed).transpose()? else {
            return Ok(None);
        };
        if clause.strategy == partition::PartitionStrategy::Reference {
            return Err(partition::unsupported(
                "ALTER TABLE … PARTITION BY REFERENCE (create the table with it, then copy the rows)",
            ));
        }
        let schema = meta.get_table_schema(&name)?;
        let mut record = if clause.strategy == partition::PartitionStrategy::Community {
            if clause.lifecycle.is_some() || clause.vector_subpartition.is_some() {
                return Err(partition::unsupported(
                    "PARTITION BY COMMUNITY with LIFECYCLE or SUBPARTITION",
                ));
            }
            let parsed = clause
                .community_spec
                .as_ref()
                .ok_or_else(|| Error::sql_parse("PARTITION BY COMMUNITY requires a specification"))?;
            let (col_name, _col_type, spec) = self.resolve_community_spec(&name, &schema, parsed)?;
            crate::partition_community_exec::build_community_key_record(
                col_name,
                spec,
                sql::params::partition_hash_mode(),
            )
        } else {
            Self::build_partition_key_record(&clause, &schema)?
        };
        record.unrouted_rows = true;
        // Keys without the partition key: shared by the partitions (`partition_keys_exec`).
        let _any_key = record.moves_rows_itself().then(KeyWithoutPartitionColumns::allow);
        let mut constraints = meta.load_table_constraints(&name)?;
        for (columns, primary) in table_keys(&schema, &constraints) {
            let what = if primary { "PRIMARY KEY" } else { "UNIQUE" };
            Self::partition_refuse_unique_for(&record.key, &columns, what)?;
        }
        let placing = record.key.placing_columns();
        for (index, definition) in meta.list_index_definitions()? {
            if definition.table_name != name {
                continue;
            }
            if let Some(columns) = unique_index_key(&definition.options, &definition.column_name) {
                Self::partition_refuse_unique_for(&record.key, &columns, "UNIQUE")?;
                let Some(placing) = &placing else {
                    continue;
                };
                // The partitions could not share one of these.
                let shape = storage::index_form::IndexShape::of(
                    &definition.column_name,
                    definition.index_type.as_deref(),
                    &definition.options,
                );
                if shape.expression || (shape.predicate.is_some() && !contains_columns(&shape.parts, placing)) {
                    return Err(partition::unsupported(format!(
                        "a UNIQUE index over an expression or with a condition (\"{index}\") that leaves out what \
                         the table is partitioned by"
                    )));
                }
            }
        }
        if self.trigger_registry.has_triggers_for_table(&name) {
            return Err(partition::unsupported(format!(
                "partitioning \"{}\", which has triggers",
                display_name(&name)
            )));
        }
        constraints
            .check_constraints
            .retain(|c| c.name != PARENT_CONSTRAINT_NAME);
        constraints.add_check(sql::CheckConstraint::new(
            PARENT_CONSTRAINT_NAME.to_string(),
            name.clone(),
            serde_json::to_string(&LogicalExpr::Literal(Value::Boolean(true))).unwrap_or_default(),
        ));
        let mut ddl = storage::DdlBatch::new(&self.storage);
        catalog::stage_key_record(&name, &record, &mut ddl)?;
        if let Some(cspec) = &record.community_spec {
            catalog::stage_community_edges_ref(&cspec.edges, &name, &mut ddl)?;
        }
        if let Some(policy) = &clause.lifecycle {
            catalog::stage_lifecycle_policy(&name, Some(policy), &mut ddl)?;
        }
        meta.stage_table_constraints(&name, &constraints, &mut ddl)?;
        ddl.commit()?.wait_replicated();
        self.partition_after_ddl();
        if let Some(spec) = &record.vector_spec {
            self.vector_create_clusters(&name, spec, None)?;
        }
        if record.curve_spec.is_some() {
            self.curve_create_cluster_zero(&name, None)?;
        }
        if let Some(cspec) = &record.community_spec {
            self.community_create_partitions(&name, cspec, None)?;
        }
        if let Some(inline) = &clause.mysql_inline {
            self.partition_materialize_mysql_inline(&name, inline)?;
            self.partition_redistribute(&name, txn)?;
            return Ok(Some(0));
        }
        let move_hint = if record.community_spec.is_some() {
            format!("ALTER TABLE {} REBALANCE PARTITIONS USING LEIDEN | LABEL_PROPAGATION", display_name(&name))
        } else {
            format!("ALTER TABLE {} REDISTRIBUTE", display_name(&name))
        };
        self.partition_notice(
            "NOTICE",
            format!(
                "table \"{}\" is now partitioned; the rows it holds stay readable through it and are moved into \
                 partitions by {move_hint}",
                display_name(&name),
            ),
        );
        Ok(Some(0))
    }

    /// `ALTER TABLE t REDISTRIBUTE`: move the rows the table itself still
    /// holds into its partitions, all or none.
    fn partition_redistribute(&self, name: &str, txn: Option<&storage::Transaction>) -> Result<u64> {
        let Some(table) = catalog::partitioned_table(&self.storage, name)? else {
            return Err(partition::wrong_object(format!(
                "\"{}\" is not partitioned",
                display_name(name)
            )));
        };
        if table.key.strategy == partition::PartitionStrategy::Community {
            return Err(Error::sql_state(
                "55000",
                format!(
                    "cannot REDISTRIBUTE \"{}\" directly; use ALTER TABLE {} REBALANCE PARTITIONS USING LEIDEN",
                    display_name(name),
                    display_name(name),
                ),
            ));
        }
        self.partition_redistribute_unrouted(name, txn)
    }

    /// Sweep unrouted rows still residing directly in `name` into its partitions.
    pub(crate) fn partition_redistribute_unrouted(
        &self,
        name: &str,
        txn: Option<&storage::Transaction>,
    ) -> Result<u64> {
        let Some(table) = catalog::partitioned_table(&self.storage, name)? else {
            return Err(partition::wrong_object(format!(
                "\"{}\" is not partitioned",
                display_name(name)
            )));
        };
        if !table.unrouted_rows {
            return Ok(0);
        }
        if table.curve_spec.is_some() {
            self.curve_redistribute_pre_cut(name, txn)?;
        }
        let plan = LogicalPlan::Delete {
            table_name: name.to_string(),
            selection: None,
            returning: None,
            only: false,
        };
        REDISTRIBUTE.with(|r| r.set(true));
        let moved = self.execute_plan_with_params_checked(&plan, &[], txn, None, None);
        REDISTRIBUTE.with(|r| r.set(false));
        let (count, _) = moved?;
        // Nobody looks for rows in the table itself any more. One that came after the snapshot
        // of `txn` has not moved.
        if txn.is_some() && !self.partition_rows_now(name, txn)?.0.is_empty() {
            return Err(Error::concurrent_update(name));
        }
        let record = PartitionKeyRecord {
            key: table.key.clone(),
            unrouted_rows: false,
            hash_mode: table.hash_mode,
            auto_spec: table.auto_spec.clone(),
            vector_spec: table.vector_spec.clone(),
            vector_subpartition: table.vector_subpartition.clone(),
            reference_spec: table.reference_spec.clone(),
            curve_spec: table.curve_spec.clone(),
            community_spec: table.community_spec.clone(),
        };
        let mut ddl = storage::DdlBatch::new(&self.storage);
        catalog::stage_key_record(name, &record, &mut ddl)?;
        ddl.commit()?.wait_replicated();
        self.partition_after_ddl();
        Ok(count)
    }

    // -----------------------------------------------------------------
    // DML through a partitioned table
    // -----------------------------------------------------------------

    /// Does `expr` read a table of the hierarchy whose top is `root`?
    fn partition_expr_reads(&self, expr: &LogicalExpr, root: &str) -> bool {
        let mut names = Vec::new();
        table_names_in_expr(expr, &mut names);
        names.iter().any(|name| self.partition_root(name) == root)
    }

    /// The statement on a partitioned table runs once per partition, in one
    /// transaction, so a subquery left in it would be answered again for
    /// each partition, after the earlier partitions were written. Each
    /// subquery is answered here once instead, before anything is written,
    /// and stands in the statement as its value. `None`: `expr` stays as it
    /// is (no subquery, or a correlated one that reads no table of this
    /// hierarchy). A correlated subquery that reads one is refused (0A000):
    /// it cannot be answered once and would see the statement's own writes.
    fn partition_freeze_expr(
        &self,
        table: &PartitionedTable,
        schema: &Schema,
        expr: &LogicalExpr,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<LogicalExpr>> {
        if !has_subquery(expr) {
            return Ok(None);
        }
        let root = self.partition_root(&table.name);
        let refused = || {
            partition::unsupported(format!(
                "a subquery that reads partitioned table \"{}\" and refers to the row being changed, in a statement \
                 that changes that table",
                display_name(&root)
            ))
        };
        let correlated = Self::dml_predicate_is_correlated(expr, schema, &table.name)
            || Self::dml_predicate_is_correlated(expr, schema, display_name(&table.name));
        if correlated {
            if self.partition_expr_reads(expr, &root) {
                return Err(refused());
            }
            return Ok(None);
        }
        let filtered = if self.has_effective_tenant_context() {
            Some(self.apply_rls_to_expr(expr.clone())?)
        } else {
            None
        };
        let probe = Tuple::new(vec![Value::Null; schema.columns.len()]);
        let frozen = self.materialize_scalar_subqueries_for_row(
            filtered.as_ref().unwrap_or(expr),
            &probe,
            schema,
            &table.name,
            params,
            txn,
        )?;
        if has_subquery(&frozen) && self.partition_expr_reads(&frozen, &root) {
            return Err(refused());
        }
        Ok(Some(frozen))
    }

    /// `plan` (an UPDATE or DELETE on `table`) with its subqueries answered
    /// once ([`Self::partition_freeze_expr`]); `None` when nothing changes.
    fn partition_freeze_plan(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<LogicalPlan>> {
        let (assignments, selection, returning) = match plan {
            LogicalPlan::Update {
                assignments,
                selection,
                returning,
                ..
            } => (assignments.as_slice(), selection, returning),
            LogicalPlan::Delete {
                selection, returning, ..
            } => (&[][..], selection, returning),
            _ => return Ok(None),
        };
        let returned = returning.iter().flatten().filter_map(|item| match item {
            ReturningItem::Expression { expr, .. } => Some(expr),
            _ => None,
        });
        let mut all = assignments
            .iter()
            .map(|(_, expr)| expr)
            .chain(selection)
            .chain(returned);
        if !all.any(has_subquery) {
            return Ok(None);
        }
        let schema = self.storage.catalog().get_table_schema(&table.name)?;
        let freeze = |expr: &LogicalExpr| -> Result<LogicalExpr> {
            Ok(self
                .partition_freeze_expr(table, &schema, expr, params, txn)?
                .unwrap_or_else(|| expr.clone()))
        };
        let selection = selection.as_ref().map(&freeze).transpose()?;
        let returning = returning
            .as_ref()
            .map(|items| {
                items
                    .iter()
                    .map(|item| match item {
                        ReturningItem::Expression { expr, alias } => Ok(ReturningItem::Expression {
                            expr: freeze(expr)?,
                            alias: alias.clone(),
                        }),
                        other => Ok(other.clone()),
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?;
        Ok(Some(match plan {
            LogicalPlan::Update { table_name, only, .. } => LogicalPlan::Update {
                table_name: table_name.clone(),
                assignments: assignments
                    .iter()
                    .map(|(column, expr)| Ok((column.clone(), freeze(expr)?)))
                    .collect::<Result<Vec<_>>>()?,
                selection,
                returning,
                only: *only,
            },
            LogicalPlan::Delete { table_name, only, .. } => LogicalPlan::Delete {
                table_name: table_name.clone(),
                selection,
                returning,
                only: *only,
            },
            _ => return Ok(None),
        }))
    }

    /// The rows of an INSERT through `table`, with every subquery in them
    /// answered once, before the first partition is written.
    fn partition_freeze_rows(
        &self,
        table: &PartitionedTable,
        rows: &mut [Vec<LogicalExpr>],
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let empty = Schema { columns: vec![] };
        for cell in rows.iter_mut().flatten() {
            if !has_subquery(cell) {
                continue;
            }
            if let Some(frozen) = self.partition_freeze_expr(table, &empty, cell, params, txn)? {
                *cell = frozen;
            }
        }
        Ok(())
    }

    fn partition_run(
        &self,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        self.execute_plan_with_params_inner(plan, params, txn, None, None)
    }

    /// Run the statements of one partitioned statement; when one fails inside
    /// a transaction, what the earlier ones staged is taken back.
    fn partition_atomic<T>(&self, txn: Option<&storage::Transaction>, body: impl FnOnce() -> Result<T>) -> Result<T> {
        let Some(txn) = txn else {
            return body();
        };
        let snapshot = txn.savepoint_snapshot();
        let undo_len = self.art_undo_len_for(txn);
        match body() {
            Ok(out) => Ok(out),
            Err(e) => {
                txn.rollback_to_savepoint_with_index_undo(&snapshot, || {
                    self.rollback_art_undo_to(txn, undo_len);
                });
                txn.release_row_locks_after_savepoint(&snapshot);
                Err(e)
            }
        }
    }

    /// The text family's entry: a statement on a partitioned table runs
    /// through [`Self::partition_dml`] on the statement's transaction.
    #[inline(never)]
    pub(crate) fn partition_text_statement(
        &self,
        plan: &LogicalPlan,
        txn: &storage::Transaction,
        autocommit: bool,
    ) -> Result<Option<u64>> {
        if !matches!(
            plan,
            LogicalPlan::Insert { .. }
                | LogicalPlan::InsertSelect { .. }
                | LogicalPlan::Update { .. }
                | LogicalPlan::Delete { .. }
        ) {
            return self
                .partition_dml(plan, &[], Some(txn))
                .map(|done| done.map(|(n, _)| n));
        }
        let Some(target) = plan_table_name(plan) else {
            return Ok(None);
        };
        if OwnStorage::is(&target)
            || (catalog::partitioned_table(&self.storage, &target)?.is_none()
                && (matches!(plan, LogicalPlan::Delete { .. }) || self.partition_open_direct(&target)?.is_none()))
        {
            return Ok(None);
        }
        if autocommit {
            // The statements on the partitions stage their rows; the commit logs them.
            txn.log_staged_writes_at_commit(self.storage.logical_wal_per_statement());
        }
        self.partition_dml(plan, &[], Some(txn))
            .map(|done| done.map(|(n, _)| n))
    }

    /// A statement whose target is a partitioned table, run as statements on
    /// its partitions. `None`: not such a statement, the caller runs it.
    #[inline(never)]
    pub(crate) fn partition_dml(
        &self,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<(u64, Vec<Tuple>)>> {
        match plan {
            LogicalPlan::Insert { table_name, .. }
            | LogicalPlan::InsertSelect { table_name, .. }
            | LogicalPlan::Update { table_name, .. }
            | LogicalPlan::Delete { table_name, .. } => {
                if OwnStorage::is(table_name) {
                    return Ok(None);
                }
                let table = catalog::partitioned_table(&self.storage, table_name)?;
                let direct = match plan {
                    LogicalPlan::Delete { .. } => None,
                    _ => self.partition_open_direct(table_name)?,
                };
                if table.is_none() && direct.is_none() {
                    return Ok(None);
                }
                if txn.is_none() {
                    if !self.global_txn_visible() {
                        // More than one table is written: the statement needs a
                        // transaction of its own.
                        return self
                            .execute_plan_with_params_in_implicit_transaction(plan, params, None, None)
                            .map(Some);
                    }
                    // The embedded handle's own BEGIN: all of the statement runs in it.
                    if !crate::GLOBAL_TXN_LOCK_HELD.with(Cell::get) {
                        let slot = self.lock_owned_global_txn();
                        if let Some(open) = slot.as_ref().and_then(|slot| slot.as_ref()) {
                            let _held = crate::GlobalTxnLockMarker::set();
                            drop(direct);
                            return self.partition_dml(plan, params, Some(open));
                        }
                    }
                }
                let Some(table) = table else {
                    // A partition by its own name. The table above that shares its keys is held
                    // as well, so nothing changes which partitions there are to ask for them.
                    let _above = match &direct {
                        Some(routing) => {
                            let locks = self.storage.table_locks().statement_scope();
                            locks.lock_shared(self.storage.statement_lock_level(), routing.table())?;
                            Some(locks)
                        }
                        None => None,
                    };
                    return self
                        .partition_atomic(txn, || self.partition_run(plan, params, txn))
                        .map(Some);
                };
                let _shared_afterwards = self.partition_locks_shared_afterwards();
                let table = if table.moves_rows_itself() && !self.storage.is_branch_active() {
                    let locks = self.storage.table_locks().statement_scope();
                    locks.lock_shared(self.storage.statement_lock_level(), &table.name)?;
                    let Some(fresh) = catalog::partitioned_table(&self.storage, table_name)? else {
                        return Ok(None);
                    };
                    fresh
                } else {
                    table
                };
                let operation = match plan {
                    LogicalPlan::Insert { .. } | LogicalPlan::InsertSelect { .. } => "INSERT",
                    LogicalPlan::Update { .. } => "UPDATE",
                    _ => "DELETE",
                };
                if REDISTRIBUTE.with(|r| r.replace(false)) {
                    return self.partition_move_own_rows(&table, params, active_txn).map(Some);
                }
                if matches!(
                    plan,
                    LogicalPlan::Update { only: true, .. } | LogicalPlan::Delete { only: true, .. }
                ) {
                    if !table.unrouted_rows {
                        return Ok(Some((0, Vec::new())));
                    }
                    let _rls_scope = self.partition_policies_of(&table.name)?;
                    return self.partition_run_on(&table, plan, &table.name, true, params, txn).map(Some);
                }
                // Gap G: open parent statement-level trigger guard once before fan-out.
                let trig_schema = self.storage.catalog().get_table_schema(&table.name)?;
                let (trig_op, trig_cols) = match plan {
                    LogicalPlan::Insert { .. } | LogicalPlan::InsertSelect { .. } => {
                        (crate::sql::trigger_exec::TriggerOp::Insert, Vec::new())
                    }
                    LogicalPlan::Update { assignments, .. } => (
                        crate::sql::trigger_exec::TriggerOp::Update,
                        assignments.iter().map(|(c, _)| c.clone()).collect(),
                    ),
                    LogicalPlan::Delete { .. } => (crate::sql::trigger_exec::TriggerOp::Delete, Vec::new()),
                    LogicalPlan::Truncate { .. } => (crate::sql::trigger_exec::TriggerOp::Truncate, Vec::new()),
                    _ => (crate::sql::trigger_exec::TriggerOp::Delete, Vec::new()),
                };
                let _stmt_trig = self.open_partition_statement_gate(
                    &table.name,
                    trig_op,
                    &trig_cols,
                    &trig_schema,
                    txn,
                )?;
                // Gap E: enforce parent's RLS policies (ignoring child policies) across fan-out.
                let _rls_scope = self.partition_policies_of(&table.name)?;
                let _ = operation;
                match plan {
                    LogicalPlan::Insert {
                        columns,
                        values,
                        returning,
                        on_conflict,
                        ..
                    } => self
                        .partition_insert(
                            &table,
                            columns.as_deref(),
                            values,
                            returning,
                            on_conflict,
                            params,
                            active_txn,
                        )
                        .map(Some),
                    LogicalPlan::InsertSelect {
                        columns,
                        source,
                        returning,
                        on_conflict,
                        ..
                    } => {
                        let filtered = if self.has_effective_tenant_context() {
                            Some(self.apply_rls_to_plan((**source).clone())?)
                        } else {
                            None
                        };
                        let source_plan: &LogicalPlan = filtered.as_ref().unwrap_or(source);
                        let mut executor = sql::Executor::with_storage(&self.storage)
                            .with_timeout(self.effective_statement_timeout_ms())
                            .with_parameters(params.to_vec());
                        if let Some(t) = active_txn {
                            executor = executor.with_transaction(t);
                        }
                        let values: Vec<Vec<LogicalExpr>> = executor
                            .execute(source_plan)?
                            .into_iter()
                            .map(|row| row.values.into_iter().map(LogicalExpr::Literal).collect())
                            .collect();
                        self.partition_insert(
                            &table,
                            columns.as_deref(),
                            &values,
                            returning,
                            on_conflict,
                            params,
                            active_txn,
                        )
                        .map(Some)
                    }
                    LogicalPlan::Update { .. } | LogicalPlan::Delete { .. } => self
                        .partition_update_or_delete(&table, plan, params, active_txn)
                        .map(Some),
                    _ => self
                        .partition_each_source(&table, plan, None, params, active_txn)
                        .map(Some),
                }
            }
            LogicalPlan::CreateIndex { table_name, .. } => {
                if PROPAGATING.with(Cell::get) {
                    return Ok(None);
                }
                // The copy a partition already has of an index of its table.
                if self.partition_index_copy_exists(plan)? {
                    return Ok(Some((0, Vec::new())));
                }
                if let Some(table) = catalog::partitioned_table(&self.storage, table_name)? {
                    if self.storage.is_branch_active() {
                        return Err(partition::unsupported(
                            "CREATE INDEX on a partitioned table on a branch",
                        ));
                    }
                    // Gap H: all child indexes + parent index + meta:partidx:* commit as ONE atomic DDL group.
                    let run_res = storage::ddl_journal::run_atomic_ddl(&self.storage, || {
                        self.partition_create_index(&table, plan, params, txn)?;
                        let _propagating = Propagating::enter();
                        self.partition_run(plan, params, txn)
                    })?;
                    self.partition_after_ddl();
                    return Ok(Some(run_res));
                }
                Ok(None)
            }
            LogicalPlan::DropIndex { name, .. } => {
                if PROPAGATING.with(Cell::get) {
                    return Ok(None);
                }
                let is_part_root = self
                    .storage
                    .catalog()
                    .get_index_definition(name)?
                    .map(|d| catalog::partitioned_table(&self.storage, &d.table_name))
                    .transpose()?
                    .flatten()
                    .is_some();
                if is_part_root {
                    let run_res = storage::ddl_journal::run_atomic_ddl(&self.storage, || {
                        if let Some(definition) = self.storage.catalog().get_index_definition(name)? {
                            self.reference_keep_key(&definition.table_name, name)?;
                        }
                        self.partition_drop_index(name, params, txn)?;
                        let _propagating = Propagating::enter();
                        self.partition_run(plan, params, txn)
                    })?;
                    self.partition_after_ddl();
                    return Ok(Some(run_res));
                }
                Ok(None)
            }
            LogicalPlan::AlterTableAddForeignKey { .. }
            | LogicalPlan::AlterTableAddColumn { .. }
            | LogicalPlan::AlterTableDropColumn { .. }
            | LogicalPlan::AlterTableRenameColumn { .. }
            | LogicalPlan::AlterTableAlterColumnNullability { .. }
            | LogicalPlan::AlterTableAlterColumn { .. }
            | LogicalPlan::AlterColumnStorage { .. }
            | LogicalPlan::AlterTableAddUnique { .. }
            | LogicalPlan::AlterTableAddPrimaryKey { .. }
            | LogicalPlan::AlterTableAddCheck { .. }
            | LogicalPlan::AlterTableDropConstraint { .. }
            | LogicalPlan::AlterTableMulti { .. }
            | LogicalPlan::CreateTrigger { .. } => {
                if PROPAGATING.with(Cell::get) {
                    return Ok(None);
                }
                if self.partition_schema_change_handles_atomically(plan)? {
                    let ddl_txn = txn.filter(|t| !t.is_statement_scoped());
                    let _lock_scope = self.storage.table_locks().statement_scope();
                    let root = plan_table_name(plan).or_else(|| match plan {
                        LogicalPlan::AlterTableMulti { operations } => operations.first().and_then(plan_table_name),
                        _ => None,
                    });
                    if let Some(root) = root {
                        let mut lock_targets = vec![root.clone()];
                        let mut frontier = vec![root];
                        while let Some(cur) = frontier.pop() {
                            if let Ok(tc) = self.storage.catalog().load_table_constraints(&cur) {
                                for fk in &tc.foreign_keys {
                                    lock_targets.push(fk.references_table.clone());
                                }
                            }
                            if let Some(pt) = catalog::partitioned_table(&self.storage, &cur)? {
                                for p in &pt.partitions {
                                    lock_targets.push(p.name.clone());
                                    frontier.push(p.name.clone());
                                }
                            }
                        }
                        match plan {
                            LogicalPlan::AlterTableAddForeignKey { references_table, .. } => {
                                lock_targets.push(references_table.clone());
                            }
                            LogicalPlan::AlterTableMulti { operations } => {
                                for op in operations {
                                    if let LogicalPlan::AlterTableAddForeignKey { references_table, .. } = op {
                                        lock_targets.push(references_table.clone());
                                    }
                                }
                            }
                            _ => {}
                        }
                        lock_targets.sort();
                        lock_targets.dedup();
                        let level = self.storage.statement_lock_level();
                        for tbl in &lock_targets {
                            _lock_scope.lock_exclusive(level, tbl, "ALTER TABLE")?;
                        }
                    }
                    let run_res = storage::ddl_journal::run_atomic_ddl(&self.storage, || {
                        self.partition_schema_change(plan, params, ddl_txn)?;
                        let _propagating = Propagating::enter();
                        self.partition_run(plan, params, ddl_txn)
                    })?;
                    self.partition_after_ddl();
                    return Ok(Some(run_res));
                }
                self.partition_schema_change(plan, params, txn)?;
                Ok(None)
            }
            _ => Ok(None),
        }
    }

    /// The policies of `table` hold for the statements on its partitions. `None`: those of
    /// a table above it do already, the one the user named, or the engine writes to it
    /// for a foreign key.
    fn partition_policies_of(&self, table: &str) -> Result<Option<crate::rls::rewrite::RlsPartitionScopeGuard>> {
        use crate::rls::rewrite::{active_rls_partition_scope, RlsPartitionScope, RlsPartitionScopeGuard};
        if let Some(active) = active_rls_partition_scope() {
            if active.policy_table == table
                || catalog::tables_above(&self.storage, table)?.contains(&active.policy_table)
            {
                return Ok(None);
            }
        }
        Ok(Some(RlsPartitionScopeGuard::enter(RlsPartitionScope {
            policy_table: table.to_string(),
            command_override: None,
            skip_using: false,
            skip_with_check: false,
        })))
    }

    /// The policies for one half of an UPDATE that moves rows of `table`: `taking` them out,
    /// where the rows it may change count, or storing them, where the new rows do. They are
    /// those in force ([`Self::partition_policies_of`]), which may be of a table above.
    fn partition_policies_of_move(table: &str, taking: bool) -> crate::rls::rewrite::RlsPartitionScopeGuard {
        use crate::rls::rewrite::{active_rls_partition_scope, RlsPartitionScope, RlsPartitionScopeGuard};
        let active = active_rls_partition_scope();
        let skips = |of: fn(&RlsPartitionScope) -> bool| active.as_ref().is_some_and(of);
        RlsPartitionScopeGuard::enter(RlsPartitionScope {
            skip_using: !taking || skips(|scope| scope.skip_using),
            skip_with_check: taking || skips(|scope| scope.skip_with_check),
            command_override: Some("UPDATE"),
            policy_table: active.map_or_else(|| table.to_string(), |scope| scope.policy_table),
        })
    }

    /// The tables a statement on `table` runs on: the partitions `selection`
    /// does not exclude, and the table's own storage while it holds rows.
    /// For `PARTITION BY COMMUNITY` on main, acquires shared locks on the kept
    /// partitions in sorted name order and reloads `table` until `CommunityHead.version`
    /// matches (`RS-22`).
    fn partition_sources(
        &self,
        table: &mut Cow<'_, PartitionedTable>,
        selection: Option<&LogicalExpr>,
        params: &[Value],
    ) -> Result<Vec<(String, bool)>> {
        let keep = if table.key.strategy == PartitionStrategy::Community {
            let names = RelationNames::new([table.name.clone(), display_name(&table.name).to_string()]);
            let points = match selection {
                Some(predicate) => partition::key_points(
                    &table.key,
                    &table.key_exprs,
                    &table.key_transforms,
                    &table.key_types,
                    &table.key_collations,
                    &[predicate],
                    &names,
                    params,
                ),
                None => partition::KeyPoints::All,
            };
            if self.storage.is_branch_active() {
                crate::storage::partition_community::keep(&self.storage, table, &points, None)?
            } else {
                let reader_ts = catalog::current_read_snapshot_ts();
                let locks = self.storage.table_locks().statement_scope();
                loop {
                    let keep_vec = crate::storage::partition_community::keep(&self.storage, table, &points, None)?;
                    let mut to_lock: Vec<String> = table
                        .partitions
                        .iter()
                        .zip(keep_vec.iter())
                        .filter(|(p, kept)| {
                            **kept
                                && (!p.detach_pending
                                    || reader_ts.is_some_and(|ts| p.detach_commit_ts.is_none_or(|cts| ts <= cts)))
                        })
                        .map(|(p, _)| p.name.clone())
                        .collect();
                    to_lock.sort_unstable();
                    to_lock.dedup();
                    for part in &to_lock {
                        locks.lock_shared(self.storage.statement_lock_level(), part)?;
                    }
                    let Some(fresh) = catalog::partitioned_table(&self.storage, &table.name)? else {
                        return Ok(Vec::new());
                    };
                    let old_ver = table.community.as_ref().map(|h| h.version);
                    let new_ver = fresh.community.as_ref().map(|h| h.version);
                    *table = Cow::Owned(fresh.as_ref().clone());
                    if old_ver == new_ver {
                        break keep_vec;
                    }
                }
            }
        } else if matches!(
            table.key.strategy,
            partition::PartitionStrategy::Hilbert | partition::PartitionStrategy::Zorder
        ) {
            if self.storage.is_branch_active() {
                vec![true; table.partitions.len()]
            } else {
                let names = RelationNames::new([table.name.clone(), display_name(&table.name).to_string()]);
                let preds: Vec<&LogicalExpr> = selection.into_iter().collect();
                let restrictions = partition::collect_restrictions(
                    &table.key,
                    &table.key_exprs,
                    &table.key_transforms,
                    &table.key_types,
                    &table.key_collations,
                    &preds,
                    &names,
                    params,
                );
                let reader_ts = catalog::current_read_snapshot_ts();
                let locks = self.storage.table_locks().statement_scope();
                loop {
                    let keep_vec = match table.curve_layout.as_deref() {
                        Some(cached) => {
                            let table_clusters = table.cluster_ids();
                            let kept_ids = crate::storage::partition_curve::curve_partitions(
                                &cached.layout,
                                cached.zones(),
                                &table_clusters,
                                &restrictions,
                                false,
                                false,
                                reader_ts,
                            );
                            table
                                .partitions
                                .iter()
                                .map(|p| match p.bound {
                                    PartitionBound::VectorCluster { cluster_id } => {
                                        kept_ids.binary_search(&cluster_id).is_ok()
                                    }
                                    _ => true,
                                })
                                .collect()
                        }
                        None => vec![true; table.partitions.len()],
                    };
                    let mut to_lock: Vec<String> = table
                        .partitions
                        .iter()
                        .zip(keep_vec.iter())
                        .filter(|(p, kept)| {
                            **kept
                                && (!p.detach_pending
                                    || reader_ts.is_some_and(|ts| p.detach_commit_ts.is_none_or(|cts| ts <= cts)))
                        })
                        .map(|(p, _)| p.name.clone())
                        .collect();
                    to_lock.sort_unstable();
                    to_lock.dedup();
                    for part in &to_lock {
                        locks.lock_shared(self.storage.statement_lock_level(), part)?;
                    }
                    let Some(fresh) = catalog::partitioned_table(&self.storage, &table.name)? else {
                        return Ok(Vec::new());
                    };
                    let old_ver = table.curve_layout.as_ref().map(|c| c.layout.state.version);
                    let new_ver = fresh.curve_layout.as_ref().map(|c| c.layout.state.version);
                    *table = Cow::Owned(fresh.as_ref().clone());
                    if old_ver == new_ver {
                        break keep_vec;
                    }
                }
            }
        } else {
            let bounds: Vec<&PartitionBound> = table.partitions.iter().map(|p| &p.bound).collect();
            match selection {
                Some(predicate) => partition::prune_with(
                    &table.key,
                    &table.key_exprs,
                    &table.key_transforms,
                    &table.key_types,
                    table.hash_mode,
                    &table.key_collations,
                    &bounds,
                    &[predicate],
                    &RelationNames::new([table.name.clone(), display_name(&table.name).to_string()]),
                    params,
                ),
                None => vec![true; bounds.len()],
            }
        };
        let mut sources: Vec<(String, bool)> = Vec::new();
        if table.unrouted_rows {
            sources.push((table.name.clone(), true));
        }
        let reader_ts = catalog::current_read_snapshot_ts();
        for (partition, kept) in table.partitions.iter().zip(keep.iter()) {
            if !*kept {
                continue;
            }
            if partition.detach_pending {
                let visible =
                    reader_ts.is_some_and(|ts| partition.detach_commit_ts.is_none_or(|cts| ts <= cts));
                if !visible {
                    continue;
                }
            }
            sources.push((partition.name.clone(), false));
        }
        Ok(sources)
    }

    fn partition_run_on(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        source: &str,
        own_storage: bool,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        if own_storage {
            let _own = OwnStorage::enter(source);
            return self.partition_run(plan, params, txn);
        }
        let on_partition = plan_with_table_name(plan, source);
        let on_partition = requalify(on_partition, &table.name, source);
        let on_partition = requalify(on_partition, display_name(&table.name), source);
        // The rules of a partition are for statements that name it.
        let _no_rules = crate::inherits_rules_exec::enter_bypass_rules_guard();
        self.partition_run(&on_partition, params, txn)
    }

    /// UPDATE or DELETE through `table`: its subqueries answered once, then
    /// the statement on the partitions.
    fn partition_update_or_delete(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let _snap = txn.map(|t| catalog::ReadSnapshotScope::enter(Some(t.snapshot_id())));
        let _stmt_view = txn.map(storage::Transaction::begin_statement_view);
        let frozen = self.partition_freeze_plan(table, plan, params, txn)?;
        let plan = frozen.as_ref().unwrap_or(plan);
        match plan {
            LogicalPlan::Update {
                assignments,
                selection,
                returning,
                ..
            } => self.partition_update(table, plan, assignments, selection, returning, params, txn),
            LogicalPlan::Delete { selection, .. } => {
                self.partition_each_source(table, plan, selection.as_ref(), params, txn)
            }
            _ => Err(Error::internal("partition_update_or_delete: not an UPDATE or DELETE")),
        }
    }

    /// UPDATE without a key change, DELETE, TRUNCATE: the same statement on
    /// every source.
    fn partition_each_source(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        selection: Option<&LogicalExpr>,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let mut table = Cow::Borrowed(table);
        let sources = self.partition_sources(&mut table, selection, params)?;
        let run = || {
            let _stmt_view = txn.map(storage::Transaction::begin_statement_view);
            self.partition_run_on_each(&table, plan, &sources, params, txn)
        };
        if sources.len() > 1 {
            self.partition_atomic(txn, || self.partition_ends_once(txn, run))
        } else {
            run()
        }
    }

    /// Run `plan`, an UPDATE or DELETE of `table`, on `sources`.
    fn partition_run_on_each(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        sources: &[(String, bool)],
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        // The rows that an UPDATE takes out are locked and known: it does not look for them.
        let moves = if sources.len() > 1 && LeavingRows::to_take_out().is_none() {
            Some(self.partition_moves_before(&table.name)?)
        } else {
            None
        };
        let mut count = 0_u64;
        let mut returned = Vec::new();
        for (source, own_storage) in sources {
            let (n, mut rows) = self.partition_run_on(table, plan, source, *own_storage, params, txn)?;
            count += n;
            returned.append(&mut rows);
        }
        if let Some(moves) = moves {
            self.partition_moves_after(&moves)?;
        }
        Ok((count, returned))
    }

    #[allow(clippy::too_many_arguments)]
    fn partition_update(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        assignments: &[(String, LogicalExpr)],
        selection: &Option<LogicalExpr>,
        returning: &Option<Vec<ReturningItem>>,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let mut ref_cols = match &table.reference_spec {
            Some(rspec) => rspec.fk_columns.clone(),
            None => table.key.referenced_columns(),
        };
        if let Some(placed) = table.placed_by() {
            for col in placed {
                if !ref_cols.iter().any(|c| c.eq_ignore_ascii_case(col)) {
                    ref_cols.push(col.clone());
                }
            }
        }
        let changes_key = assignments
            .iter()
            .any(|(column, _)| ref_cols.iter().any(|k| k.eq_ignore_ascii_case(column)));
        // Without that only a trigger can give a row a new partition. In a partition that is
        // itself partitioned, the statement on the table above moves the rows.
        let can_move = LeavingRows::to_find().is_none() && (changes_key || self.partition_rows_fire_triggers(table)?);
        if !can_move {
            let _on_its_behalf = self.partition_open_routing(table)?;
            return self.partition_each_source(table, plan, selection.as_ref(), params, txn);
        }
        let schema = self.storage.catalog().get_table_schema(&table.name)?;
        let mut table = Cow::Borrowed(table);
        let sources = self.partition_sources(&mut table, selection.as_ref(), params)?;
        let table = table.as_ref();
        self.partition_atomic(txn, || {
            self.partition_ends_once(txn, || {
                let leaving = Rc::new(LeavingRows::default());
                let (mut count, mut returned) = {
                    let _on_its_behalf = self.partition_open_routing(table)?;
                    let _leaving = LeavingRowsGuard::enter(&leaving);
                    self.partition_run_on_each(table, plan, &sources, params, txn)?
                };
                let waiting = leaving.waiting.take();
                if waiting.is_empty() && leaving.from.borrow().is_empty() {
                    return Ok((count, returned));
                }
                let txn = txn.ok_or_else(|| Error::internal("rows change their place outside a transaction"))?;
                if self.partition_rows_fire_triggers(table)? {
                    self.partition_ask_triggers(table, &schema, &leaving, txn)?;
                    self.partition_refuse_changed(&leaving, &waiting, txn)?;
                }
                {
                    let _on_its_behalf = self.partition_open_routing(table)?;
                    let _leaving = LeavingRowsGuard::enter(&leaving);
                    if !leaving.from.borrow().is_empty() {
                        self.partition_take_out(table, &leaving, &sources, txn)?;
                    }
                    self.partition_store_waiting(&waiting, txn)?;
                }
                let (n, mut rows) =
                    self.partition_store_moved(table, &schema, leaving.from.take(), returning, params, txn)?;
                count += n;
                returned.append(&mut rows);
                Ok((count, returned))
            })
        })
    }

    /// Fire the BEFORE DELETE and BEFORE INSERT ROW triggers for the rows that an UPDATE of
    /// `table` moves, while every row is still where it was: a trigger can read all of them,
    /// and one that it changes is noticed ([`Self::partition_refuse_changed`]). Neither
    /// taking the rows out nor storing them fires these triggers again.
    fn partition_ask_triggers(
        &self,
        table: &PartitionedTable,
        schema: &Schema,
        leaving: &LeavingRows,
        txn: &storage::Transaction,
    ) -> Result<()> {
        let catalog = self.storage.catalog();
        let mut from = leaving.from.take();
        for (partition, found) in &mut from {
            let stored_as = catalog.get_table_schema(partition)?;
            let Some(gate) = self.before_row_gate(partition, &stored_as, TriggerOp::Delete) else {
                continue;
            };
            // A trigger can keep a row where it is.
            let mut going = Vec::with_capacity(found.rows.len());
            for row in std::mem::take(&mut found.rows) {
                if self.trigger_before_row(&gate, Some(&row.before), None, txn)? {
                    going.push(row);
                }
            }
            found.rows = going;
        }
        from.retain(|_, found| !found.rows.is_empty());
        let asks_insert = self.table_fires_before_row(&table.name, TriggerOp::Insert)
            || catalog::leaves(&self.storage, &table.name)?
                .iter()
                .any(|leaf| self.table_fires_before_row(leaf, TriggerOp::Insert));
        if asks_insert {
            let columns: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
            for (partition, found) in &mut from {
                let stored_as = catalog.get_table_schema(partition)?;
                for row in &mut found.rows {
                    let Some(after) = row.after.take() else {
                        continue;
                    };
                    let after = crate::partition_move_exec::in_columns_of(&stored_as, schema, &after)?;
                    Self::partition_refuse_null_key(&table.name, schema, &after)?;
                    let after = after.into_iter().map(LogicalExpr::Literal).collect();
                    if let Some((to, after)) = self.partition_ask_before_insert(table, &columns, after, txn)? {
                        let to = catalog.get_table_schema(&to)?;
                        let after = crate::partition_move_exec::in_columns_of(&to, &stored_as, &after)?;
                        row.after = Some(Tuple::new(after));
                    }
                }
            }
        }
        *leaving.from.borrow_mut() = from;
        Ok(())
    }

    /// Fire the BEFORE INSERT ROW triggers for `row`, on its way through `table` to its
    /// partition, and store nothing: that partition, and the row as they leave it. `None`:
    /// one of them does not want it.
    fn partition_ask_before_insert(
        &self,
        table: &PartitionedTable,
        columns: &[String],
        row: Vec<LogicalExpr>,
        txn: &storage::Transaction,
    ) -> Result<Option<(String, Tuple)>> {
        let routed = self.partition_route_rows(table, Some(columns), &[row], &[], Some(txn))?;
        let (Some(row), Some(target)) = (routed.rows.first(), routed.targets.first()) else {
            return Ok(None);
        };
        let Some(partition) = routed.table.partitions.get(*target) else {
            return Err(Error::internal("routed to a partition that is not there"));
        };
        let _suppress_bi = crate::trigger_runtime::SuppressChildBeforeInsertGuard::enter(routed.fired_before_insert);
        if let Some(below) = catalog::partitioned_table(&self.storage, &partition.name)? {
            return self.partition_ask_before_insert(&below, &routed.columns, row.clone(), txn);
        }
        let schema = self.storage.catalog().get_table_schema(&partition.name)?;
        let value_of = |column: &crate::Column| {
            let slot = routed.columns.iter().position(|c| c.eq_ignore_ascii_case(&column.name));
            match slot.and_then(|slot| row.get(slot)) {
                Some(LogicalExpr::Literal(value)) => value.clone(),
                _ => Value::Null,
            }
        };
        let sent = Tuple::new(schema.columns.iter().map(value_of).collect());
        let mut row = sent.clone();
        if self.fire_partition_before_insert_row(&partition.name, &schema, &mut row, Some(txn))? == Some(false) {
            return Ok(None);
        }
        if !self.partition_row_stays(&partition.name, &schema, &sent, &row, Some(txn))? {
            return Err(Error::sql_state(
                "0A000",
                "moving row to another partition during a BEFORE FOR EACH ROW trigger is not supported",
            ));
        }
        Ok(Some((partition.name.clone(), row)))
    }

    /// See [`Self::partition_refuse_changed_by_trigger`].
    fn partition_refuse_changed(
        &self,
        leaving: &LeavingRows,
        waiting: &BTreeMap<String, Vec<WaitingRow>>,
        txn: &storage::Transaction,
    ) -> Result<()> {
        let catalog = self.storage.catalog();
        for (partition, found) in leaving.from.borrow().iter() {
            let schema = catalog.get_table_schema(partition)?;
            for row in &found.rows {
                self.partition_refuse_changed_by_trigger(partition, &schema, &row.before, txn)?;
            }
        }
        for (partition, rows) in waiting {
            let schema = catalog.get_table_schema(partition)?;
            for (_, before, _) in rows {
                self.partition_refuse_changed_by_trigger(partition, &schema, before, txn)?;
            }
        }
        Ok(())
    }

    /// Store the rows that an UPDATE of `table` took out of their partitions in the ones they
    /// are for now. Their BEFORE INSERT ROW triggers have fired
    /// ([`Self::partition_ask_triggers`]).
    fn partition_store_moved(
        &self,
        table: &PartitionedTable,
        schema: &Schema,
        leaving: BTreeMap<String, LeavingOne>,
        returning: &Option<Vec<ReturningItem>>,
        params: &[Value],
        txn: &storage::Transaction,
    ) -> Result<(u64, Vec<Tuple>)> {
        let _asked = crate::trigger_runtime::SuppressChildBeforeInsertGuard::enter(true);
        let columns: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
        // Gap E: reinsert-phase evaluates parent UPDATE WITH CHECK (+ SELECT USING).
        let _rls_put = Self::partition_policies_of_move(&table.name, false);
        let mut count = 0_u64;
        let mut returned = Vec::new();
        let mut together: Vec<Vec<LogicalExpr>> = Vec::new();
        for (partition, LeavingOne { rows, taken_out }) in leaving {
            let stored_as = self.storage.catalog().get_table_schema(&partition)?;
            let one_by_one = self.partition_has_foreign_keys(&partition)?;
            for LeavingRow { before, after } in rows {
                if !before.row_id.is_some_and(|row_id| taken_out.contains(&row_id)) {
                    continue;
                }
                let from = (partition.as_str(), &stored_as, &before);
                let Some(after) = after else {
                    if one_by_one {
                        self.partition_row_went((table.name.as_str(), schema), from, None, txn)?;
                    }
                    continue;
                };
                let after = crate::partition_move_exec::in_columns_of(&stored_as, schema, &after)?;
                Self::partition_refuse_null_key(&table.name, schema, &after)?;
                let row: Vec<LogicalExpr> = after.into_iter().map(LogicalExpr::Literal).collect();
                if !one_by_one {
                    together.push(row);
                    continue;
                }
                // The foreign keys act on it, and check it, when all rows are stored: they
                // have to know which row it is now.
                let ((n, mut rows), place) = {
                    let landing = Landing::watch();
                    let columns = Some(columns.as_slice());
                    let stored = self.partition_insert(table, columns, &[row], returning, &None, params, Some(txn))?;
                    (stored, landing.place())
                };
                self.partition_row_went((table.name.as_str(), schema), from, place, txn)?;
                count += n;
                returned.append(&mut rows);
            }
        }
        if !together.is_empty() {
            let columns = Some(columns.as_slice());
            let (n, mut rows) =
                self.partition_insert(table, columns, &together, returning, &None, params, Some(txn))?;
            count += n;
            returned.append(&mut rows);
        }
        Ok((count, returned))
    }

    /// Can a trigger change a row that an UPDATE of `table` changes?
    fn partition_rows_fire_triggers(&self, table: &PartitionedTable) -> Result<bool> {
        if !self.trigger_registry.has_exec_triggers() {
            return Ok(false);
        }
        let leaves = catalog::leaves(&self.storage, &table.name)?;
        Ok(self.table_fires_triggers(&table.name) || leaves.iter().any(|leaf| self.table_fires_triggers(leaf)))
    }

    /// Delete the rows an UPDATE of `table` moves to another partition from the ones they
    /// are in. Nobody else can have changed them: the statement has locked them.
    fn partition_take_out(
        &self,
        table: &PartitionedTable,
        leaving: &LeavingRows,
        sources: &[(String, bool)],
        txn: &storage::Transaction,
    ) -> Result<()> {
        let from: Vec<String> = leaving.from.borrow().keys().cloned().collect();
        if !self.storage.is_branch_active() {
            self.partition_rows_move(&table.name, txn)?;
        }
        for partition in &from {
            self.partition_rows_leave(partition, txn)?;
        }
        let take = LogicalPlan::Delete {
            table_name: table.name.clone(),
            selection: None,
            returning: None,
            only: false,
        };
        leaving.taking_out.set(true);
        // Which foreign keys see the rows gone depends on where they are stored again
        // ([`Self::partition_row_went`]).
        let _noted_later = LeftRows::watch();
        // The keys the partitions share are locked before a row leaves its partition.
        let _suppress_fk = SuppressDeleteFkForPartitionMoveGuard::enter();
        // Gap E: take-phase evaluates parent UPDATE USING (not DELETE USING).
        let _rls_take = Self::partition_policies_of_move(&table.name, true);
        for (source, own_storage) in sources {
            let holds_some = from.contains(source)
                || (!*own_storage
                    && catalog::leaves(&self.storage, source)?
                        .iter()
                        .any(|leaf| from.contains(leaf)));
            if holds_some {
                self.partition_run_on(table, &take, source, *own_storage, &[], Some(txn))?;
            }
        }
        Ok(())
    }

    /// `ALTER TABLE … REDISTRIBUTE`: the table's own rows, stored again
    /// through the table.
    fn partition_move_own_rows(
        &self,
        table: &PartitionedTable,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let schema = self.storage.catalog().get_table_schema(&table.name)?;
        let columns: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
        let take = LogicalPlan::Delete {
            table_name: table.name.clone(),
            selection: None,
            returning: Some(vec![ReturningItem::Wildcard]),
            only: false,
        };
        if let Some(txn) = txn.filter(|_| !self.storage.is_branch_active()) {
            self.partition_rows_move(&table.name, txn)?;
            self.partition_rows_leave(&table.name, txn)?;
        }
        self.partition_atomic(txn, || {
            let rows = {
                let _suppress_fk = SuppressDeleteFkForPartitionMoveGuard::enter();
                self.partition_run_on(table, &take, &table.name, true, params, txn)?.1
            };
            if rows.is_empty() {
                return Ok((0, Vec::new()));
            }
            let moved: Vec<Vec<LogicalExpr>> = rows
                .into_iter()
                .map(|row| row.values.into_iter().map(LogicalExpr::Literal).collect())
                .collect();
            self.partition_insert(table, Some(columns.as_slice()), &moved, &None, &None, &[], txn)
        })
    }

    /// Which partition of `table` each row is for, after the table's BEFORE INSERT ROW
    /// triggers. A partition that is missing is created where the table does that by itself.
    fn partition_route_rows<'t>(
        &self,
        table: &'t PartitionedTable,
        columns: Option<&[String]>,
        values: &[Vec<LogicalExpr>],
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<RoutedRows<'t>> {
        let schema = self.storage.catalog().get_table_schema(&table.name)?;
        let width = values.first().map(Vec::len).unwrap_or(0);
        let mut column_list: Vec<String> = match columns {
            Some(list) => list.to_vec(),
            None => {
                if width > schema.columns.len() {
                    return Err(Error::query_execution(format!(
                        "INSERT has more expressions than target columns ({width} for {})",
                        schema.columns.len()
                    )));
                }
                schema.columns.iter().take(width).map(|c| c.name.clone()).collect()
            }
        };
        let mut rows: Vec<Vec<LogicalExpr>> = values.to_vec();
        self.partition_freeze_rows(table, &mut rows, params, txn)?;
        if rows.iter().any(|row| row.len() != column_list.len()) {
            return Err(Error::query_execution(format!(
                "INSERT has {} target columns but a row with a different number of expressions",
                column_list.len()
            )));
        }
        let evaluator = sql::Evaluator::with_parameters(Arc::new(Schema { columns: vec![] }), params.to_vec());
        let empty = Tuple::new(vec![]);

        // Gap G: if parent has BEFORE INSERT row triggers, fire them before routing
        // so NEW.<key_col> mutations affect destination partition (and RETURN NULL skips).
        let mut fired_parent_bi = false;
        let has_parent_bi = self
            .trigger_registry
            .firing_triggers(&table.name)
            .is_some_and(|set| {
                set.triggers.iter().any(|t| {
                    t.definition.timing == sql::logical_plan::TriggerTiming::Before
                        && t.definition.for_each == sql::logical_plan::TriggerFor::Row
                        && t.definition
                            .events
                            .iter()
                            .any(|e| matches!(e, sql::logical_plan::TriggerEvent::Insert))
                })
            });
        let mut kept_rows = Vec::with_capacity(rows.len());
        if has_parent_bi {
            fired_parent_bi = true;
            for row in rows {
                let mut tuple_vals = Vec::with_capacity(schema.columns.len());
                for col in &schema.columns {
                    let v = match column_list.iter().position(|c| c.eq_ignore_ascii_case(&col.name)) {
                        Some(pos) => match row.get(pos).unwrap_or(&LogicalExpr::DefaultValue) {
                            LogicalExpr::DefaultValue => col
                                .default_expr
                                .as_ref()
                                .and_then(|j| serde_json::from_str::<LogicalExpr>(j).ok())
                                .and_then(|e| evaluator.evaluate(&e, &empty).ok())
                                .unwrap_or(Value::Null),
                            LogicalExpr::Literal(v) => v.clone(),
                            expr => evaluator.evaluate(expr, &empty)?,
                        },
                        None => col
                            .default_expr
                            .as_ref()
                            .and_then(|j| serde_json::from_str::<LogicalExpr>(j).ok())
                            .and_then(|e| evaluator.evaluate(&e, &empty).ok())
                            .unwrap_or(Value::Null),
                    };
                    tuple_vals.push(v);
                }
                let mut tuple = Tuple::new(tuple_vals);
                if self.fire_partition_before_insert_row(&table.name, &schema, &mut tuple, txn)? == Some(false) {
                    continue;
                }
                let mut updated_row = Vec::with_capacity(schema.columns.len());
                for (i, col) in schema.columns.iter().enumerate() {
                    let val = tuple.values.get(i).cloned().unwrap_or(Value::Null);
                    let _ = col;
                    updated_row.push(LogicalExpr::Literal(val));
                }
                kept_rows.push(updated_row);
            }
            column_list = schema.columns.iter().map(|c| c.name.clone()).collect();
            rows = kept_rows;
            if rows.is_empty() {
                return Ok(RoutedRows {
                    table: Cow::Borrowed(table),
                    columns: column_list,
                    rows,
                    targets: Vec::new(),
                    fired_before_insert: fired_parent_bi,
                });
            }
        }
        self.partition_fill_generated_ids(table, &schema, &mut column_list, &mut rows, &evaluator, txn)?;
        // Non-key SERIAL and IDENTITY columns draw from the parent table's sequence here:
        // an attached partition may have no default of its own for them.
        let mut drawn: Vec<(usize, LogicalExpr)> = Vec::new();
        for column in &schema.columns {
            let in_key = table
                .key
                .columns
                .iter()
                .any(|key| key.eq_ignore_ascii_case(&column.name));
            let Some(sequence) = crate::serial_columns::sequence_in_default(column.default_expr.as_deref()) else {
                continue;
            };
            if in_key {
                continue;
            }
            let slot = match column_list.iter().position(|c| c.eq_ignore_ascii_case(&column.name)) {
                Some(slot) => slot,
                None => {
                    column_list.push(column.name.clone());
                    for row in rows.iter_mut() {
                        row.push(LogicalExpr::DefaultValue);
                    }
                    column_list.len() - 1
                }
            };
            drawn.push((slot, crate::serial_columns::nextval_of(&sequence)));
        }
        if !drawn.is_empty() {
            for row in rows.iter_mut() {
                for &(slot, ref nextval) in &drawn {
                    if matches!(row.get(slot), Some(LogicalExpr::DefaultValue)) {
                        if let Some(cell) = row.get_mut(slot) {
                            *cell = LogicalExpr::Literal(evaluator.evaluate(nextval, &empty)?);
                        }
                    }
                }
            }
        }

        if table.auto_spec.is_some() || table.reference_spec.is_some() {
            self.storage
                .table_locks()
                .partition_was_expected(storage::table_locks::MAIN_LEVEL, &table.name);
        }
        // Wave P6 (Gap N): materialize an AUTO LIST or INTERVAL child partition on routing miss.
        let mut current_table = Cow::Borrowed(table);
        // Evaluate each row's key once; plain-column keys bypass `Evaluator` over full rows.
        let mut targets: Vec<usize> = Vec::with_capacity(rows.len());
        if current_table.key.strategy == partition::PartitionStrategy::Vector {
            targets = self.vector_route(
                &mut current_table,
                &schema,
                &mut column_list,
                &mut rows,
                &evaluator,
                txn,
            )?;
        } else if current_table.key.strategy == partition::PartitionStrategy::Reference {
            targets = self.reference_route(
                &mut current_table,
                &schema,
                &mut column_list,
                &mut rows,
                &evaluator,
                txn,
            )?;
        } else if current_table.key.strategy == partition::PartitionStrategy::Community {
            targets = self.community_route(
                &mut current_table,
                &schema,
                &mut column_list,
                &mut rows,
                &evaluator,
                txn,
            )?;
        } else if matches!(
            current_table.key.strategy,
            partition::PartitionStrategy::Hilbert | partition::PartitionStrategy::Zorder
        ) {
            targets = self.curve_route(
                &mut current_table,
                &schema,
                &mut column_list,
                &mut rows,
                &evaluator,
                txn,
            )?;
        } else if current_table.is_all_plain_cols {
            let mut key_slots: Vec<(usize, Option<LogicalExpr>)> = Vec::with_capacity(current_table.key.columns.len());
            for key_column in &current_table.key.columns {
                let default = schema
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(key_column))
                    .and_then(|c| c.default_expr.as_ref())
                    .map(|json| {
                        serde_json::from_str::<LogicalExpr>(json).map_err(|e| {
                            Error::query_execution(format!(
                                "default of partition key column \"{key_column}\" cannot be read: {e}"
                            ))
                        })
                    })
                    .transpose()?;
                let slot = match column_list.iter().position(|c| c.eq_ignore_ascii_case(key_column)) {
                    Some(slot) => slot,
                    None => {
                        column_list.push(key_column.clone());
                        for row in rows.iter_mut() {
                            row.push(LogicalExpr::DefaultValue);
                        }
                        column_list.len() - 1
                    }
                };
                key_slots.push((slot, default));
            }
            for row in rows.iter_mut() {
                let mut key = Vec::with_capacity(key_slots.len());
                for ((slot, default), data_type) in key_slots.iter().zip(current_table.key_types.iter()) {
                    let Some(cell) = row.get_mut(*slot) else {
                        return Err(Error::internal("partition key slot outside the row"));
                    };
                    let value = match (&*cell, default) {
                        (LogicalExpr::DefaultValue, Some(expr)) => evaluator.evaluate(expr, &empty)?,
                        (LogicalExpr::DefaultValue, None) => Value::Null,
                        (LogicalExpr::Literal(v), _) => v.clone(),
                        (expr, _) => evaluator.evaluate(expr, &empty)?,
                    };
                    key.push(KeyDatum::from_value(&value, data_type)?);
                    *cell = LogicalExpr::Literal(value);
                }
                match current_table.route_active_write(&key) {
                    Some(index) => targets.push(index),
                    None if current_table.auto_spec.is_some() => {
                        let reloaded = self.partition_ensure_auto_child(&current_table, &key, txn)?;
                        remap_partition_targets(&mut targets, &current_table, &reloaded);
                        let index = reloaded.route_active_write(&key).ok_or_else(|| {
                            partition::no_partition_error(
                                display_name(&reloaded.name),
                                &reloaded.key.columns,
                                &key,
                            )
                        })?;
                        current_table = Cow::Owned((*reloaded).clone());
                        targets.push(index);
                    }
                    None => {
                        return Err(partition::no_partition_error(
                            display_name(&current_table.name),
                            &current_table.key.columns,
                            &key,
                        ))
                    }
                }
            }
        } else {
            // The key is made of what the columns will hold: the values cast to their types,
            // each default evaluated once.
            for column in current_table.key.referenced_columns() {
                Self::partition_routing_values(&schema, &column, &mut column_list, &mut rows, &evaluator)?;
            }
            let row_eval = std::cell::OnceCell::new();
            let key_labels = current_table.key.labels();
            for row in &rows {
                let value_of = |column: &str| {
                    let slot = column_list.iter().position(|c| c.eq_ignore_ascii_case(column))?;
                    match row.get(slot) {
                        Some(LogicalExpr::Literal(value)) => Some(Cow::Borrowed(value)),
                        _ => None,
                    }
                };
                let tuple = std::cell::OnceCell::new();
                let key = current_table.key_of(value_of, |expr| {
                    // Only the columns of the key are read.
                    let tuple = tuple.get_or_init(|| {
                        let value = |col: &crate::Column| value_of(&col.name).map_or(Value::Null, Cow::into_owned);
                        Tuple::new(schema.columns.iter().map(value).collect())
                    });
                    row_eval
                        .get_or_init(|| sql::Evaluator::with_parameters(Arc::new(schema.clone()), params.to_vec()))
                        .evaluate(expr, tuple)
                })?;
                match current_table.route_active_write(&key) {
                    Some(index) => targets.push(index),
                    None if current_table.auto_spec.is_some() => {
                        let reloaded = self.partition_ensure_auto_child(&current_table, &key, txn)?;
                        remap_partition_targets(&mut targets, &current_table, &reloaded);
                        let index = reloaded.route_active_write(&key).ok_or_else(|| {
                            partition::no_partition_error(display_name(&reloaded.name), &key_labels, &key)
                        })?;
                        current_table = Cow::Owned((*reloaded).clone());
                        targets.push(index);
                    }
                    None => {
                        return Err(partition::no_partition_error(
                            display_name(&current_table.name),
                            &key_labels,
                            &key,
                        ))
                    }
                }
            }
        }
        Ok(RoutedRows {
            table: current_table,
            columns: column_list,
            rows,
            targets,
            fired_before_insert: fired_parent_bi,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn partition_insert(
        &self,
        table: &PartitionedTable,
        columns: Option<&[String]>,
        values: &[Vec<LogicalExpr>],
        returning: &Option<Vec<ReturningItem>>,
        on_conflict: &Option<sql::logical_plan::OnConflictAction>,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let RoutedRows {
            table: current_table,
            columns: column_list,
            rows,
            targets,
            fired_before_insert,
        } = self.partition_route_rows(table, columns, values, params, txn)?;
        if rows.is_empty() {
            return Ok((0, Vec::new()));
        }
        // The statements on the partitions run on behalf of this one, which knows the keys
        // the partitions share. The row of an upsert may turn out to have its key in another
        // partition than the one it belongs to, so each of them runs alone.
        let routing = self.partition_open_routing(&current_table)?;
        let row_by_row = routing.has_shared_keys()
            && matches!(on_conflict, Some(sql::logical_plan::OnConflictAction::DoUpdate { .. }));
        let mut added: Vec<(u32, u64)> = Vec::new();
        if current_table.vector_spec.is_some() || current_table.curve_spec.is_some() {
            for target in &targets {
                let cluster = match current_table.partitions.get(*target).map(|p| &p.bound) {
                    Some(partition::PartitionBound::VectorCluster { cluster_id }) => *cluster_id,
                    _ => continue,
                };
                match added.iter_mut().find(|(id, _)| *id == cluster) {
                    Some((_, rows)) => *rows += 1,
                    None => added.push((cluster, 1)),
                }
            }
            for (slot, next) in &drawn {
                if let Some(cell) = row.get_mut(*slot) {
                    if matches!(cell, LogicalExpr::DefaultValue) {
                        *cell = LogicalExpr::Literal(evaluator.evaluate(next, &empty)?);
                    }
                }
            }
        }

        // Group the rows by partition. With RETURNING the rows keep the order
        // they were written in, so only neighbours are grouped.
        let mut groups: Vec<(usize, Vec<Vec<LogicalExpr>>)> = Vec::new();
        for (row, target) in rows.into_iter().zip(targets) {
            let slot = if row_by_row {
                None
            } else if returning.is_some() {
                match groups.last_mut() {
                    Some(last) if last.0 == target => Some(last),
                    _ => None,
                }
            } else {
                groups.iter_mut().find(|g| g.0 == target)
            };
            match slot {
                Some(group) => group.1.push(row),
                None => groups.push((target, vec![row])),
            }
        }
        let do_update_may_move = match on_conflict {
            Some(sql::logical_plan::OnConflictAction::DoUpdate { assignments, .. }) => {
                let mut anc = catalog::ancestor_key_columns(&self.storage, &table.name, &table.key)?;
                if let Some(spec) = &table.reference_spec {
                    anc.extend(spec.fk_columns.iter().cloned());
                }
                assignments
                    .iter()
                    .any(|(col, _)| anc.iter().any(|k| k.eq_ignore_ascii_case(col)))
            }
            _ => false,
        };
        // A row that lands is one of a statement that can be taken back as a whole.
        let several = (groups.len() > 1 || do_update_may_move || routing.has_shared_keys())
            && !crate::partition_move_exec::is_landing();
        let run = || {
            // The AFTER triggers fire when all rows are stored.
            let _triggers_wait = crate::trigger_runtime::AfterRowsWait::begin();
            let mut count = 0u64;
            let mut returned = Vec::new();
            let _suppress_bi = crate::trigger_runtime::SuppressChildBeforeInsertGuard::enter(fired_before_insert);
            // A row goes back to the table of the statement, which can be above this one.
            let _upsert_root = match active_partition_upsert_root() {
                Some(root) if catalog::tables_above(&self.storage, &table.name)?.contains(&root) => None,
                _ if do_update_may_move => Some(PartitionUpsertRootGuard::enter(table.name.clone())),
                _ => None,
            };
            for (target, group) in groups {
                let Some(target) = current_table.partitions.get(target) else {
                    return Err(Error::internal("routed to a partition that is not there"));
                };
                let insert_into = |partition: &str, values: Vec<Vec<LogicalExpr>>| {
                    let insert = LogicalPlan::Insert {
                        table_name: partition.to_string(),
                        columns: Some(column_list.clone()),
                        values,
                        returning: returning.clone(),
                        on_conflict: on_conflict.clone(),
                    };
                    let insert = requalify(insert, &current_table.name, partition);
                    let insert = requalify(insert, display_name(&current_table.name), partition);
                    let _no_rules = crate::inherits_rules_exec::enter_bypass_rules_guard();
                    self.partition_run(&insert, params, txn)
                };
                let (n, mut tuples) = if row_by_row {
                    routing.upsert(&target.name, |partition| insert_into(partition, group.clone()))?
                } else {
                    insert_into(&target.name, group)?
                };
                count += n;
                returned.append(&mut tuples);
            }
            Ok((count, returned))
        };
        let res = if several {
            self.partition_atomic(txn, run)
        } else {
            run()
        }?;
        if !added.is_empty() {
            if current_table.vector_spec.is_some() {
                self.vector_rows_added(&current_table, &added);
            }
            if current_table.curve_spec.is_some() {
                self.curve_rows_added(&current_table, &added);
            }
        }
        if current_table.community_spec.is_some() {
            self.community_rows_added(&current_table);
        }
        Ok(res)
    }

    /// The plan of a statement the engine writes itself. Its tables are named by their
    /// catalog keys ([`internal_name`]), whatever the session's search path.
    pub(crate) fn partition_internal_plan(&self, sql: &str) -> Result<LogicalPlan> {
        let statement = sql::Parser::new().parse_one(sql)?;
        let meta = self.storage.catalog();
        sql::Planner::with_catalog(&meta)
            .with_sql(sql.to_string())
            .statement_to_plan(statement)
    }

    /// Create the partition `name` of `parent` for `bound`: the statement that is running
    /// needs it, its user did not write it and need not be allowed to. It belongs to the
    /// owner of `parent`.
    pub(crate) fn partition_create_child(
        &self,
        parent: &str,
        name: &str,
        bound: &PartitionBound,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        self.partition_create_child_as(parent, name, &bound.to_sql(), None, txn)
    }

    /// [`Self::partition_create_child`] with the bound as SQL, and how the partition is itself
    /// partitioned.
    fn partition_create_child_as(
        &self,
        parent: &str,
        name: &str,
        bound: &str,
        partitioned_by: Option<&str>,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        use crate::privileges::{access, catalog as grants, ownership};
        let sql = format!(
            "CREATE TABLE {} PARTITION OF {} {bound} {}",
            internal_name(name),
            internal_name(parent),
            partitioned_by.unwrap_or_default()
        );
        let sql = sql.trim_end().to_string();
        // `parent` can itself be such a partition, which this statement creates.
        let above = NEW_PARTITION.with(|new| {
            let new = new.borrow();
            new.as_ref()
                .filter(|(table, _)| table == parent)
                .map(|(_, owner)| owner.clone())
        });
        let owner = match above.or_else(|| ownership::owner_to_be(parent)) {
            Some(owner) => owner,
            None => {
                let owner = grants::snapshot(&self.storage)?
                    .owner_of(grants::TABLE, parent)
                    .to_string();
                (!storage::is_reserved_role_name(&owner)).then_some(owner)
            }
        };
        let _as_the_system = access::act_as(access::Principal::Unrestricted);
        let plan = self.partition_internal_plan(&sql)?;
        let _internal = InternalPartition::enter();
        let outer = NEW_PARTITION.with(|new| new.replace(Some((name.to_string(), owner.clone()))));
        let created = self.execute_plan_with_params_inner(&plan, &[], txn, Some(&sql), None);
        NEW_PARTITION.with(|new| *new.borrow_mut() = outer);
        created?;
        if let Some(owner) = owner {
            grants::set_owner(&self.storage.catalog(), grants::TABLE, name, &owner)?;
        }
        Ok(())
    }

    /// Wave P6 (Gap N): auto-materialize a missing child partition for `AUTO LIST` / `INTERVAL`.
    /// Runs via `execute_plan_with_params_inner` so explicit `BEGIN ... INSERT ... COMMIT` never
    /// deadlocks on `global_txn`, and handles concurrent creators by reloading the parent.
    fn partition_ensure_auto_child(
        &self,
        table: &PartitionedTable,
        key: &[KeyDatum],
        txn: Option<&storage::Transaction>,
    ) -> Result<Arc<PartitionedTable>> {
        let Some(auto_spec) = &table.auto_spec else {
            return Err(partition::no_partition_error(
                display_name(&table.name),
                &table.key.labels(),
                key,
            ));
        };
        let (child_bare, bound) =
            match partition::auto_child_spec(display_name(&table.name), auto_spec, key, &table.key_types) {
                Ok(pair) => pair,
                Err(_) => {
                    return Err(partition::no_partition_error(
                        display_name(&table.name),
                        &table.key.labels(),
                        key,
                    ));
                }
            };
        let child_full = match table.name.rsplit_once('.') {
            Some((schema, _)) => format!("{schema}.{child_bare}"),
            None => child_bare,
        };
        let rows = RowsWithout::Key(key.to_vec());
        let (reloaded, made) = self.partition_make_for_rows(&table.name, &child_full, &bound, rows, txn)?;
        if !made {
            return Ok(reloaded);
        }
        if !self.storage.is_branch_active() {
            if let Some(policy) = catalog::lifecycle_policy(&self.storage, &table.name)? {
                let state = partition::PartitionTierState {
                    tier: partition::PartitionTier::Hot,
                    precision: policy.hot_precision,
                    updated_at_unix_secs: chrono::Utc::now().timestamp(),
                };
                let mut ddl = storage::DdlBatch::new(&self.storage);
                catalog::stage_partition_tier(&child_full, Some(&state), &mut ddl)?;
                ddl.commit()?.wait_replicated();
            }
        }
        catalog::partitioned_table(&self.storage, &table.name)?
            .ok_or_else(|| Error::internal("auto-partitioned parent disappeared after child creation"))
    }

    /// `CREATE INDEX` on a partitioned table: the same index on every
    /// partition, under the partition's name for it. The caller then creates
    /// the index on the table itself, where it is the definition partitions
    /// created later take ([`Self::partition_inherit_indexes`]). A unique
    /// index must include the partition key: each partition enforces it alone.
    fn partition_create_index(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let LogicalPlan::CreateIndex {
            name,
            column_name,
            index_type,
            options,
            ..
        } = plan
        else {
            return Ok(());
        };
        let shape = storage::index_form::IndexShape::of(column_name, index_type.as_deref(), options);
        let mut _writers_wait = None;
        if shape.unique {
            if shape.expression {
                return Err(partition::unsupported(
                    "UNIQUE expression index on a partitioned table must include all partitioning columns",
                ));
            }
            if table.shares_key(&shape.parts) {
                if shape.predicate.is_some() {
                    return Err(partition::unsupported(format!(
                        "a partial UNIQUE index on \"{}\" that leaves out what the table is partitioned by",
                        display_name(&table.name)
                    )));
                }
                // No row comes in between the look for two with one key and the index.
                _writers_wait = Some(self.partition_lock(&[&table.name], "CREATE UNIQUE INDEX")?);
            }
            self.partition_admit_key(table, &shape.parts, "UNIQUE", txn)?;
        }
        let meta = self.storage.catalog();
        // The index is there already: the caller answers (IF NOT EXISTS, or the error).
        if meta.get_index_definition(name)?.is_some() {
            return Ok(());
        }
        let mut sorted_parts: Vec<&crate::storage::partition_catalog::Partition> = table.partitions.iter().collect();
        sorted_parts.sort_by(|a, b| a.name.cmp(&b.name));
        let linked: Vec<(String, String)> = catalog::all_index_parents(&self.storage)?;
        let definition = storage::PersistedIndexDefinition {
            table_name: table.name.clone(),
            column_name: column_name.clone(),
            index_type: index_type.clone(),
            options: options.clone(),
        };
        for partition in sorted_parts {
            let existing_child = linked.iter().find(|(child_idx, parent_idx)| {
                parent_idx == name
                    && meta
                        .get_index_definition(child_idx)
                        .ok()
                        .flatten()
                        .is_some_and(|d| d.table_name == partition.name)
            });
            if existing_child.is_some() {
                continue;
            }
            let (index, is_there) = self.partition_name_for_copy(&partition.name, name, &definition)?;
            if is_there {
                let mut ddl = storage::DdlBatch::new(&self.storage);
                catalog::stage_index_parent(&index, name, &mut ddl)?;
                ddl.commit()?.wait_replicated();
                continue;
            }
            let on_partition = LogicalPlan::CreateIndex {
                name: index.clone(),
                table_name: partition.name.clone(),
                column_name: column_name.clone(),
                index_type: index_type.clone(),
                options: options.clone(),
                if_not_exists: false,
            };
            // Recurse into sub-partitioned children BEFORE creating the child's own record.
            if let Some(sub) = catalog::partitioned_table(&self.storage, &partition.name)? {
                self.partition_create_index(&sub, &on_partition, params, txn)?;
            }
            {
                let _propagating = Propagating::enter();
                self.partition_run(&on_partition, params, txn)?;
            }
            let mut ddl = storage::DdlBatch::new(&self.storage);
            catalog::stage_index_parent(&index, name, &mut ddl)?;
            ddl.commit()?.wait_replicated();
        }
        Ok(())
    }

    /// The name of the copy of index `above`, defined by `definition`, on `partition`, and
    /// whether that copy is there already. An index that only has the name is another one.
    fn partition_name_for_copy(
        &self,
        partition: &str,
        above: &str,
        definition: &storage::PersistedIndexDefinition,
    ) -> Result<(String, bool)> {
        let meta = self.storage.catalog();
        for name in partition_index_names(partition, above) {
            let Some(existing) = meta.get_index_definition(&name)? else {
                // The index of a key or a foreign key has a name, but no definition.
                if self.storage.art_indexes().index_exists(&name) {
                    continue;
                }
                return Ok((name, false));
            };
            if existing.table_name == partition
                && makes_the_same_index(&existing, definition)
                && catalog::index_parent(&self.storage, &name)?.is_none_or(|of| of == above)
            {
                return Ok((name, true));
            }
        }
        Err(Error::internal("no name is free for the index of a partition"))
    }

    /// Is this `CREATE INDEX` on a partition the copy the partition already
    /// has of an index of its partitioned table (same name, same column)? A
    /// dump lists the copies next to the index they copy, so a restore creates
    /// both, in either order: the second one is then already there.
    fn partition_index_copy_exists(&self, plan: &LogicalPlan) -> Result<bool> {
        let LogicalPlan::CreateIndex {
            name,
            table_name,
            column_name,
            index_type,
            options,
            ..
        } = plan
        else {
            return Ok(false);
        };
        let Some(parent) = catalog::parent_of(&self.storage, table_name)? else {
            return Ok(false);
        };
        let meta = self.storage.catalog();
        let Some(existing) = meta.get_index_definition(name)? else {
            return Ok(false);
        };
        let wanted = storage::PersistedIndexDefinition {
            table_name: table_name.clone(),
            column_name: column_name.clone(),
            index_type: index_type.clone(),
            options: options.clone(),
        };
        if existing.table_name != *table_name || !makes_the_same_index(&existing, &wanted) {
            return Ok(false);
        }
        if let Some(parent_idx) = catalog::index_parent(&self.storage, name)? {
            return Ok(meta
                .get_index_definition(&parent_idx)?
                .is_some_and(|d| d.table_name == parent && d.column_name == *column_name));
        }
        let Some(copied) = name.strip_prefix(&format!("{}_", display_name(table_name))) else {
            return Ok(false);
        };
        Ok(meta
            .get_index_definition(copied)?
            .is_some_and(|d| d.table_name == parent && d.column_name == *column_name))
    }

    /// `DROP INDEX` of an index of a partitioned table: the partitions' copies
    /// go first.
    fn partition_drop_index(&self, name: &str, params: &[Value], txn: Option<&storage::Transaction>) -> Result<()> {
        let meta = self.storage.catalog();
        let Some(definition) = meta.get_index_definition(name)? else {
            return Ok(());
        };
        let Some(table) = catalog::partitioned_table(&self.storage, &definition.table_name)? else {
            return Ok(());
        };
        let mut to_drop: Vec<String> = catalog::child_indexes_of_parent_index(&self.storage, name)?;
        let mut with_a_copy: HashSet<String> = HashSet::new();
        for copy in &to_drop {
            with_a_copy.extend(meta.get_index_definition(copy)?.map(|d| d.table_name));
        }
        // A copy an older release made is known by its name. One that is linked is not it, nor
        // is an index of the partition's own that happens to have the name.
        for partition in table.partitions.iter().filter(|p| !with_a_copy.contains(&p.name)) {
            let legacy = partition_index_name(&partition.name, name);
            let is_copy = meta
                .get_index_definition(&legacy)?
                .is_some_and(|d| d.table_name == partition.name && makes_the_same_index(&d, &definition));
            if is_copy && catalog::index_parent(&self.storage, &legacy)?.is_none() {
                to_drop.push(legacy);
            }
        }
        to_drop.sort();
        to_drop.dedup();
        for index in to_drop {
            self.partition_drop_index(&index, params, txn)?;
            let drop = LogicalPlan::DropIndex {
                name: index,
                if_exists: true,
            };
            let _propagating = Propagating::enter();
            self.partition_run(&drop, params, txn)?;
        }
        Ok(())
    }

    /// Give `child`, a new partition of `parent`, the indexes declared on
    /// `parent`. An index `child` already owns for that parent index is kept.
    fn partition_inherit_indexes(&self, parent: &str, child: &str, txn: Option<&storage::Transaction>) -> Result<()> {
        let meta = self.storage.catalog();
        let existing_links = catalog::all_index_parents(&self.storage)?;
        // Whoever may create the partition gets its indexes with it.
        let _as_the_system = crate::privileges::access::act_as(crate::privileges::access::Principal::Unrestricted);
        for (parent_index, definition) in meta.list_index_definitions()? {
            if definition.table_name != parent {
                continue;
            }
            let already_linked = existing_links.iter().any(|(ci, pi)| {
                pi == &parent_index
                    && meta
                        .get_index_definition(ci)
                        .ok()
                        .flatten()
                        .is_some_and(|d| d.table_name == child)
            });
            if already_linked {
                continue;
            }
            let (index, is_there) = self.partition_name_for_copy(child, &parent_index, &definition)?;
            if is_there {
                let mut ddl = storage::DdlBatch::new(&self.storage);
                catalog::stage_index_parent(&index, &parent_index, &mut ddl)?;
                ddl.commit()?.wait_replicated();
                continue;
            }
            let plan = LogicalPlan::CreateIndex {
                name: index.clone(),
                table_name: child.to_string(),
                column_name: definition.column_name,
                index_type: definition.index_type,
                options: definition.options,
                if_not_exists: false,
            };
            {
                let _propagating = Propagating::enter();
                match txn {
                    Some(_) => self.partition_run(&plan, &[], txn)?,
                    None => self.execute_plan_with_params_checked(&plan, &[], None, None, None)?,
                };
            }
            let mut ddl = storage::DdlBatch::new(&self.storage);
            catalog::stage_index_parent(&index, &parent_index, &mut ddl)?;
            ddl.commit()?.wait_replicated();
        }
        Ok(())
    }

    /// `ALTER INDEX parent_idx ATTACH PARTITION child_idx`.
    pub(crate) fn partition_alter_index_attach(&self, parent_idx: &str, child_idx: &str) -> Result<u64> {
        let meta = self.storage.catalog();
        let Some(p_def) = meta.get_index_definition(parent_idx)? else {
            return Err(Error::query_execution(format!("index \"{parent_idx}\" does not exist")));
        };
        let Some(c_def) = meta.get_index_definition(child_idx)? else {
            return Err(Error::query_execution(format!("index \"{child_idx}\" does not exist")));
        };
        if catalog::partitioned_table(&self.storage, &p_def.table_name)?.is_none() {
            return Err(partition::wrong_object(format!(
                "\"{parent_idx}\" is not a partitioned index"
            )));
        }
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            gate.require_relation_owner(&p_def.table_name)?;
            gate.require_relation_owner(&c_def.table_name)?;
        }
        let child_parent = catalog::parent_of(&self.storage, &c_def.table_name)?;
        if child_parent.as_deref() != Some(p_def.table_name.as_str()) {
            return Err(partition::wrong_object(format!(
                "table \"{}\" is not a partition of \"{}\"",
                display_name(&c_def.table_name),
                display_name(&p_def.table_name)
            )));
        }
        if !makes_the_same_index(&c_def, &p_def) {
            return Err(Error::query_execution(format!(
                "index \"{child_idx}\" is not compatible with partitioned index \"{parent_idx}\""
            )));
        }
        storage::ddl_journal::run_atomic_ddl(&self.storage, || {
            let mut ddl = storage::DdlBatch::new(&self.storage);
            catalog::stage_index_parent(child_idx, parent_idx, &mut ddl)?;
            ddl.commit()?.wait_replicated();
            Ok(())
        })?;
        self.partition_after_ddl();
        Ok(0)
    }

    /// `ALTER INDEX old_idx RENAME TO new_idx` (updates `meta:partidx:*` links atomically).
    pub(crate) fn partition_alter_index_rename(&self, old_idx: &str, new_idx: &str) -> Result<u64> {
        let meta = self.storage.catalog();
        let Some(def) = meta.get_index_definition(old_idx)? else {
            return Err(Error::query_execution(format!("index \"{old_idx}\" does not exist")));
        };
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            gate.require_relation_owner(&def.table_name)?;
        }
        if meta.get_index_definition(new_idx)?.is_some() {
            return Err(Error::query_execution(format!("relation \"{new_idx}\" already exists")));
        }
        let is_part_root = catalog::partitioned_table(&self.storage, &def.table_name)?.is_some();
        let own_parent = catalog::index_parent(&self.storage, old_idx)?;
        let child_links = if is_part_root {
            catalog::child_indexes_of_parent_index(&self.storage, old_idx)?
        } else {
            Vec::new()
        };
        storage::ddl_journal::run_atomic_ddl(&self.storage, || {
            let mut ddl = storage::DdlBatch::new(&self.storage);
            let scope = self.storage.table_locks().statement_scope();
            ddl.hold_until_published(scope);
            let guard = self
                .storage
                .main_catalog_write(&[def.table_name.as_str()], "ALTER INDEX … RENAME TO")?;
            ddl.hold_until_published(guard);
            ddl.affect_table(&def.table_name);
            storage::Catalog::stage_index_definition_drop(old_idx, &mut ddl);
            meta.stage_index_definition(new_idx, &def, &mut ddl)?;
            if let Some(parent_name) = own_parent {
                catalog::stage_index_parent_delete(old_idx, &mut ddl);
                catalog::stage_index_parent(new_idx, &parent_name, &mut ddl)?;
            }
            for child_idx in child_links {
                catalog::stage_index_parent(&child_idx, new_idx, &mut ddl)?;
            }
            ddl.commit()?.wait_replicated();
            Ok(())
        })?;
        self.partition_after_ddl();
        // Keep in-RAM ART index registry aligned with renamed index key.
        let _ = self.storage.art_indexes().drop_index(old_idx);
        let _ = meta.rebuild_all_indexes();
        Ok(0)
    }

    /// Move an `ON CONFLICT DO UPDATE` row that escaped `source_partition`'s bound
    /// through `root_table`, deleting the old row from `source_partition` and
    /// re-inserting into `root_table` without a second `ON CONFLICT`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn move_upsert_row_across_partitions(
        &self,
        root_table: &str,
        source_partition: &str,
        source_schema: &Schema,
        existing_row_id: u64,
        pre_update_tuple: &Tuple,
        updated_tuple: &Tuple,
        txn: &storage::Transaction,
        run_parent_fk_updates: bool,
    ) -> Result<()> {
        let Some(root_pt) = catalog::partitioned_table(&self.storage, root_table)? else {
            return Err(Error::internal("upsert root is not a partitioned table"));
        };
        Self::partition_refuse_null_key(root_table, source_schema, &updated_tuple.values)?;
        let left = LeftRows::watch();
        self.partition_note_left_rows(
            source_partition,
            Some(root_table),
            source_schema,
            std::iter::once(pre_update_tuple),
        )?;
        let _suppress_fk = SuppressDeleteFkForPartitionMoveGuard::enter();
        self.partition_shared_keys(&root_pt)?
            .hold(txn, source_schema, pre_update_tuple)?;
        let view = self.storage.branch_view()?;
        if view.is_none() {
            self.partition_rows_move(&root_pt.name, txn)?;
        }
        self.partition_rows_leave(source_partition, txn)?;
        self.take_row_out(
            txn,
            view.as_ref(),
            source_partition,
            source_schema,
            existing_row_id,
            pre_update_tuple,
        )?;
        let col_names: Vec<String> = source_schema.columns.iter().map(|c| c.name.clone()).collect();
        let row_literals: Vec<LogicalExpr> = updated_tuple
            .values
            .iter()
            .cloned()
            .map(LogicalExpr::Literal)
            .collect();
        // Suppress recursive upsert-root tracking and parent BEFORE INSERT re-run on destination.
        let _clear_upsert = PARTITION_UPSERT_ROOT.with(|r| r.replace(None));
        // The new row answers to the UPDATE policies, as after an UPDATE that moves it.
        let _rls_put = Self::partition_policies_of_move(&root_pt.name, false);
        let res = self.partition_insert(
            &root_pt,
            Some(&col_names),
            &[row_literals],
            &None,
            &None,
            &[],
            Some(txn),
        );
        PARTITION_UPSERT_ROOT.with(|r| *r.borrow_mut() = _clear_upsert);
        res?;
        self.partition_check_left_rows(&left, Some(txn))?;
        if run_parent_fk_updates {
            let change = [(existing_row_id, pre_update_tuple.clone(), updated_tuple.clone())];
            self.apply_fk_parent_updates(txn, &root_pt.name, source_schema, &change)?;
        }
        let moved = [(source_partition.to_string(), updated_tuple.clone())];
        self.reference_follow(source_schema, &moved, Some(txn))
    }

    /// Does a row of partition `leaf` that a statement on a table above changes from `old` to
    /// `new` stay in it?
    pub(crate) fn partition_row_stays(
        &self,
        leaf: &str,
        schema: &Schema,
        old: &Tuple,
        new: &Tuple,
        txn: Option<&storage::Transaction>,
    ) -> Result<bool> {
        let value = |row: &Tuple, column: &str| {
            let at = schema
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(column))?;
            row.values.get(at).cloned()
        };
        let mut at = leaf.to_string();
        for _ in 0..64 {
            let Some(parent) = catalog::parent_of(&self.storage, &at)? else {
                break;
            };
            let table = catalog::partitioned_table(&self.storage, &parent)?;
            if let Some((table, spec)) = table.as_ref().and_then(|t| Some((t, t.reference_spec.as_ref()?))) {
                let key = |row: &Tuple| -> Vec<Value> {
                    let values = spec.fk_columns.iter().map(|column| value(row, column));
                    values.map(|value| value.unwrap_or(Value::Null)).collect()
                };
                let now = key(new);
                if key(old) != now {
                    // The partition of the row it points to now. Without one it has no place.
                    let home = match now.contains(&Value::Null) {
                        true => None,
                        false => self.partition_leaf_with_key(&spec.parent_table, &spec.ref_columns, &now, txn)?,
                    };
                    let mirror = home.and_then(|home| table.partitions.get(table.mirror_of(&home)?));
                    if mirror.is_none_or(|mirror| mirror.name != at) {
                        return Ok(false);
                    }
                }
                at = parent;
                continue;
            }
            // Rows whose own-moving placement columns did not change stay where they are,
            // moved or not yet.
            let kept = table.as_ref().is_some_and(|t| {
                t.moves_rows_itself()
                    && t.placed_by()
                        .is_some_and(|cols| cols.iter().all(|c| value(old, c) == value(new, c)))
            });
            if kept {
                at = parent;
                continue;
            }
            break;
        }
        partition::row_belongs_in(&self.storage, &at, |column| value(new, column))
    }

    /// `txn` is about to move rows between partitions of the hierarchy `table` is in:
    /// SELECTs that ran over some of them are told when it has, or has not.
    pub(crate) fn partition_rows_move(&self, table: &str, txn: &storage::Transaction) -> Result<()> {
        let top = catalog::top_of(&self.storage, table)?;
        if txn.first_time(&format!("rows of {top} move")) {
            let moving = self.storage.layout_epochs().rows_moving(&top);
            txn.on_end(move || drop(moving));
        }
        Ok(())
    }

    /// `txn` is about to store rows of `partition` again in another one. A statement that waits
    /// for one of them is told, or it would take the row for deleted; and one that changes
    /// rows of several partitions, or it could miss the row
    /// ([`Self::partition_moves_after`]).
    pub(crate) fn partition_rows_leave(&self, partition: &str, txn: &storage::Transaction) -> Result<()> {
        if txn.first_time(&format!("rows leave {partition}")) {
            let level = self.storage.branch_view()?.map(|view| view.branch_id());
            txn.rows_land_in(
                self.storage.row_locks(),
                level,
                &catalog::top_of(&self.storage, partition)?,
            );
            let leaving = self.storage.row_locks().rows_leave(level, partition);
            txn.on_end(move || drop(leaving));
        }
        Ok(())
    }

    /// True if `plan` is a schema change targeting a partitioned table (wrapped atomically in `partition_dml`).
    fn partition_schema_change_handles_atomically(&self, plan: &LogicalPlan) -> Result<bool> {
        let target = match plan_table_name(plan) {
            Some(t) => Some(t),
            None => match plan {
                LogicalPlan::AlterTableMulti { operations } => operations.first().and_then(plan_table_name),
                _ => None,
            },
        };
        let Some(target) = target else {
            return Ok(false);
        };
        Ok(catalog::partitioned_table(&self.storage, &target)?.is_some())
    }

    /// Rows given as values in the order of `schema`'s columns, inserted into
    /// `table` (a partitioned table or a partition) through one `INSERT`
    /// statement, so each row is routed to its partition, or checked against
    /// the partition's bound, all or nothing. For the REST insert route, which
    /// otherwise writes rows straight to a table's storage.
    pub(crate) fn partition_insert_values(&self, table: &str, schema: &Schema, rows: Vec<Vec<Value>>) -> Result<u64> {
        if rows.is_empty() {
            return Ok(0);
        }
        let columns: Vec<String> = schema.columns.iter().map(|c| quote_ident(&c.name)).collect();
        let mut params: Vec<Value> = Vec::with_capacity(rows.len() * columns.len());
        let mut tuples: Vec<String> = Vec::with_capacity(rows.len());
        for row in rows {
            if row.len() != columns.len() {
                return Err(Error::query_execution(format!(
                    "a row of {} values for the {} columns of \"{}\"",
                    row.len(),
                    columns.len(),
                    display_name(table)
                )));
            }
            let first = params.len();
            let placeholders: Vec<String> = (1..=row.len()).map(|i| format!("${}", first + i)).collect();
            tuples.push(format!("({})", placeholders.join(", ")));
            params.extend(row);
        }
        let sql = format!(
            "INSERT INTO {} ({}) VALUES {}",
            crate::storage::dump::sql_text::quote_table_name(table),
            columns.join(", "),
            tuples.join(", ")
        );
        self.execute_params(&sql, &params)
    }

    /// Before `MERGE BRANCH source`: every row `source` holds in a partition
    /// must still belong there under the partitions the tables have now (a
    /// partition added, detached or dropped since the branch was made can
    /// claim a row the branch put in another one). The merge copies rows
    /// table by table and routes none, so a row that no longer belongs is
    /// refused here (23514) and nothing is merged.
    pub(crate) fn partition_check_merge(&self, source: &str, target: &str) -> Result<()> {
        if !self.storage.has_partitions() || source.eq_ignore_ascii_case("main") {
            return Ok(());
        }
        let Ok(binding) = self.storage.resolve_active_branch(source).map(Arc::new) else {
            return Ok(());
        };
        let target_is_main = target.eq_ignore_ascii_case("main");
        let target_binding = if target_is_main {
            None
        } else {
            match self.storage.resolve_active_branch(target).map(Arc::new) {
                Ok(b) => Some(b),
                Err(_) => return Ok(()),
            }
        };
        let target_chain: Vec<u64> = match &target_binding {
            None => Vec::new(),
            Some(tb) => self.storage.get_branch_chain(tb.branch_id)?,
        };
        let source_chain = self.storage.get_branch_chain(binding.branch_id)?;
        let overlay = catalog::load_branch_partition_overlay(&self.storage, binding.branch_id)?;

        // Defer topology divergence to `plan_branch_merge` so callers receive SQLSTATE 55000 (not spurious 23514).
        for (parent, base_fp) in &overlay.partbases {
            if catalog::partition_topology_fingerprint(&self.storage, &target_chain, parent)? != *base_fp {
                return Ok(());
            }
        }

        // Check A: any partition added/attached by `source` must not claim an existing row in `target`'s DEFAULT.
        if !overlay.partparents.is_empty() {
            let target_tables_to_check: Vec<(String, String, String)> = overlay
                .partparents
                .iter()
                .filter_map(|(child, parent_opt)| {
                    let parent = parent_opt.as_ref()?;
                    let bound_sql = overlay.partbounds.get(child)?.as_ref()?;
                    Some((child.clone(), parent.clone(), bound_sql.clone()))
                })
                .collect();
            for (_child, parent, bound_sql) in target_tables_to_check {
                let already_on_target = catalog::parent_of_for_chain(&self.storage, &target_chain, &_child)?
                    .as_deref()
                    == Some(parent.as_str());
                if already_on_target {
                    continue;
                }
                let Some(target_pt) = catalog::partitioned_table_for_chain(&self.storage, &target_chain, &parent)?
                else {
                    continue;
                };
                let Some(default_part) = target_pt.partitions.iter().find(|p| p.bound.is_default()) else {
                    continue;
                };
                let new_bound = partition::parse_bound(&bound_sql, &target_pt.key, &target_pt.key_types)?;
                let target_rows = if let Some(tb) = &target_binding {
                    let thold = self.storage.enter_branch(tb)?;
                    self.storage.validate_branch_binding(tb)?;
                    let _on_target = crate::BranchStatementScope::install(
                        crate::StatementBranch {
                            engine_instance: self.storage.instance_id(),
                            binding: Some(Arc::clone(tb)),
                        },
                        thold,
                    );
                    let mut all = Vec::new();
                    for holder in self.partition_row_holders(&default_part.name)? {
                        all.push(self.partition_table_rows(&holder, None)?);
                    }
                    all
                } else {
                    let _main = crate::main_statement_scope(self.storage.instance_id());
                    let mut all = Vec::new();
                    for holder in self.partition_row_holders(&default_part.name)? {
                        all.push(self.partition_table_rows(&holder, None)?);
                    }
                    all
                };
                for (rows, schema) in target_rows {
                    for row in &rows {
                        let key = Self::partition_key_of_row(&target_pt, &schema, row)?;
                        if new_bound.contains_with(&key, &target_pt.key_types, target_pt.hash_mode, &target_pt.key_collations) {
                            return Err(Error::constraint_violation(format!(
                                "MERGE BRANCH {source} INTO {target}: updated partition constraint for default \
                                 partition \"{}\" {}",
                                display_name(&default_part.name),
                                partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                            )));
                        }
                    }
                }
            }
        }

        // Check B: validate source rows of target's existing leaves (unless detached or re-parented by source).
        let target_table_names: Vec<String> = if target_is_main {
            self.storage.catalog().list_main_tables()?
        } else {
            let mut set: std::collections::BTreeSet<String> =
                self.storage.catalog().list_main_tables()?.into_iter().collect();
            set.extend(self.storage.branch_tables_in_chain(&target_chain)?.into_keys());
            set.into_iter().collect()
        };
        let mut leaves: Vec<String> = Vec::new();
        for name in target_table_names {
            if let Some(table) = catalog::partitioned_table_for_chain(&self.storage, &target_chain, &name)? {
                for p in &table.partitions {
                    if catalog::partitioned_table_for_chain(&self.storage, &target_chain, &p.name)?.is_none() {
                        if matches!(overlay.partparents.get(&p.name), Some(None)) {
                            continue;
                        }
                        leaves.push(p.name.clone());
                    }
                }
            }
        }
        if leaves.is_empty() {
            return Ok(());
        }
        // Choose effective chain for checking each leaf: if source modified the leaf's parent topology,
        // validate against source_chain (which passed source's own attach/write checks); otherwise validate
        // against target_chain so concurrent target partition additions refuse stale source rows (23514).
        let hold = self.storage.enter_branch(&binding)?;
        self.storage.validate_branch_binding(&binding)?;
        let _on_source = crate::BranchStatementScope::install(
            crate::StatementBranch {
                engine_instance: self.storage.instance_id(),
                binding: Some(binding),
            },
            hold,
        );
        let meta = self.storage.catalog();
        let Some(view) = self.storage.branch_view()? else {
            return Ok(());
        };
        for leaf in &leaves {
            if !meta.table_exists(leaf)? {
                continue;
            }
            // Only what the branch changed is merged: main's other rows are in their place.
            let changed = self.storage.branch_changed_row_ids(view.branch_id(), leaf)?;
            if changed.is_empty() {
                continue;
            }
            let effective_chain = match catalog::parent_of_for_chain(&self.storage, &target_chain, leaf)? {
                Some(p) if overlay.partchildren.contains_key(&p) => source_chain.as_slice(),
                _ => target_chain.as_slice(),
            };
            // The levels above the leaf that say which rows belong in it. Where a row's
            // cluster or the mirror of its parent row is, the merge finds out itself.
            let mut levels: Vec<(PartitionedTable, String)> = Vec::new();
            let mut cur = leaf.clone();
            for _ in 0..64 {
                let Some(parent) = catalog::parent_of_for_chain(&self.storage, effective_chain, &cur)? else {
                    break;
                };
                let Some(pt) = catalog::partitioned_table_for_chain(&self.storage, effective_chain, &parent)? else {
                    break;
                };
                if pt.bound_tells() {
                    levels.push((pt, cur));
                }
                cur = parent;
            }
            if levels.is_empty() {
                continue;
            }
            let schema = meta.get_table_schema(leaf)?;
            let mut unchanged = self.storage.branch_frozen_row_ids(view.branch_id(), leaf)?;
            unchanged.extend(self.storage.branch_tombstone_row_ids(view.branch_id(), leaf)?);
            view.for_each_own_changed_image(leaf, schema.columns.len(), &unchanged, |_, row| {
                for (table, partition) in &levels {
                    let key = Self::partition_key_of_row(table, &schema, &row)?;
                    let belongs_in = table.route_active_write(&key).and_then(|at| table.partitions.get(at));
                    if belongs_in.map(|p| &p.name) != Some(partition) {
                        return Err(Error::constraint_violation(format!(
                            "MERGE BRANCH {source}: a row of partition \"{}\" on the branch no longer belongs in it \
                             (the partitions changed since the branch was made); {}. Move or delete the row on the \
                             branch, then merge again",
                            display_name(leaf),
                            partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                        )));
                    }
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    /// Before `MERGE BRANCH`: validate that every row on the `source` branch targeting
    /// a sharded or reference table passes `ShardGuard::check_insert` against the current
    /// shard map (Section 8.2 & 15.1), so any refusal stops the merge before writing a byte.
    pub(crate) fn shard_check_merge(&self, source: &str) -> Result<()> {
        if !self.storage.shard_state().is_sharded_node() {
            return Ok(());
        }
        if source.eq_ignore_ascii_case("main") {
            return Ok(());
        }
        let Ok(binding) = self.storage.resolve_active_branch(source).map(Arc::new) else {
            return Ok(());
        };
        let hold = self.storage.enter_branch(&binding)?;
        self.storage.validate_branch_binding(&binding)?;
        let _on_source = crate::BranchStatementScope::install(
            crate::StatementBranch {
                engine_instance: self.storage.instance_id(),
                binding: Some(binding),
            },
            hold,
        );
        let meta = self.storage.catalog();
        for table in meta.list_tables()? {
            if storage::internal_relations::is_internal_relation(&table).is_some()
                || sql::temp_tables::is_temp_key(&table)
            {
                continue;
            }
            if let Some(pt) = catalog::partitioned_table(&self.storage, &table)? {
                if !pt.unrouted_rows {
                    continue;
                }
            }
            let Some(guard) = crate::shard::guard::ShardGuard::for_write(&self.storage, &table)? else {
                continue;
            };
            let schema = meta.get_table_schema(&table)?;
            for row in self.storage.scan_table_branch_aware_with_schema(&table, &schema)? {
                guard.check_insert(&row, None)?;
            }
        }
        Ok(())
    }

    /// After a `CREATE TABLE`: a new partition gets the indexes and row triggers
    /// of its partitioned table; a MySQL-style inline partitioned table materializes
    /// its declared child partitions (and subpartitions) atomically.
    pub(crate) fn partition_after_create(
        &self,
        plan: &LogicalPlan,
        txn: Option<&storage::Transaction>,
        original_sql: Option<&str>,
    ) -> Result<()> {
        let LogicalPlan::CreateTable {
            name, if_not_exists, ..
        } = plan
        else {
            return Ok(());
        };
        if let Some(parent) = catalog::parent_of(&self.storage, name)? {
            storage::ddl_journal::run_atomic_ddl(&self.storage, || {
                self.partition_inherit_indexes(&parent, name, txn)?;
                self.inherit_row_triggers_to_partition(&parent, name)
            })?;
            // Wave P7 (Gap P): if parent declares SUBPARTITION BY VECTOR, stamp & materialize vector clusters on child.
            if let Some(parent_pt) = catalog::partitioned_table(&self.storage, &parent)? {
                if let Some(vsub) = &parent_pt.vector_subpartition {
                    if catalog::key_record(&self.storage, name)?.is_none() {
                        let sub_rec = PartitionKeyRecord {
                            key: PartitionKey {
                                strategy: partition::PartitionStrategy::Vector,
                                columns: vec![vsub.column.clone()],
                                elems: vec![partition::PartitionKeyElem::plain(vsub.column.clone())],
                            },
                            unrouted_rows: false,
                            hash_mode: parent_pt.hash_mode,
                            auto_spec: None,
                            vector_spec: Some(vsub.clone()),
                            vector_subpartition: None,
                            reference_spec: None,
                            curve_spec: None,
                            community_spec: None,
                        };
                        let mut ddl = storage::DdlBatch::new(&self.storage);
                        catalog::stage_key_record(name, &sub_rec, &mut ddl)?;
                        ddl.commit()?.wait_replicated();
                        catalog::forget(&self.storage);
                        self.vector_create_clusters(name, vsub, txn)?;
                    }
                }
            }
            // Wave P7 (Gap Q): if this new partition is a leaf under an ancestor with REFERENCE children,
            // mirror the new leaf on every REFERENCE child table automatically.
            if catalog::partitioned_table(&self.storage, name)?.is_none() {
                let mut anc = parent.clone();
                for _ in 0..64 {
                    for rc in catalog::reference_children(&self.storage, &anc)? {
                        if rc != *name {
                            self.reference_create_mirror(&rc, name, txn)?;
                        }
                    }
                    let Some(next_anc) = catalog::parent_of(&self.storage, &anc)? else {
                        break;
                    };
                    anc = next_anc;
                }
            }
        }
        // Wave P7 (Gap P & Q): initialize clusters for standalone PARTITION BY VECTOR or mirror existing leaves for REFERENCE.
        if let Some(pt) = catalog::partitioned_table(&self.storage, name)? {
            if let Some(vspec) = &pt.vector_spec {
                if pt.partitions.is_empty() {
                    self.vector_create_clusters(name, vspec, txn)?;
                }
            }
            if pt.curve_spec.is_some() && pt.partitions.is_empty() {
                self.curve_create_cluster_zero(name, txn)?;
            }
            if let Some(cspec) = &pt.community_spec {
                if pt.partitions.is_empty() {
                    self.community_create_partitions(name, cspec, txn)?;
                }
            }
            if let Some(rspec) = &pt.reference_spec {
                self.reference_key_of_parent(rspec, txn)?;
                for leaf in catalog::leaves(&self.storage, &rspec.parent_table)? {
                    let mirrored = pt.partitions.iter().any(|p| {
                        matches!(&p.bound, PartitionBound::Reference { parent_partition } if *parent_partition == leaf)
                    });
                    if !mirrored {
                        self.reference_create_mirror(name, &leaf, txn)?;
                    }
                }
            }
        }
        if let Some(sql_text) = original_sql {
            if let Some(Ok(clause)) = extract_partition_by(sql_text) {
                if let Some(policy) = &clause.lifecycle {
                    if !self.storage.is_branch_active() {
                        let already_set = *if_not_exists
                            && catalog::lifecycle_policy(&self.storage, name)?.is_some();
                        if !already_set {
                            let mut ddl = storage::DdlBatch::new(&self.storage);
                            catalog::stage_lifecycle_policy(name, Some(policy), &mut ddl)?;
                            ddl.commit()?.wait_replicated();
                        }
                    }
                }
                if let Some(inline) = &clause.mysql_inline {
                    let already_materialized = *if_not_exists
                        && catalog::partitioned_table(&self.storage, name)?
                            .is_some_and(|pt| !pt.partitions.is_empty());
                    if !already_materialized {
                        self.partition_materialize_mysql_inline(name, inline)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// `ALTER CONSTRAINT … [NOT] ENFORCED` of the foreign key `name` of `table`: the key,
    /// and its copies in the partitions below, as `(table, name)`. Refused for the key
    /// that places the rows of `table`, which has to hold.
    pub(crate) fn partition_fk_and_copies(
        &self,
        table: &str,
        name: &str,
        enforcement: sql::ConstraintEnforcement,
    ) -> Result<Vec<(String, String)>> {
        let mut all = vec![(table.to_string(), name.to_string())];
        if !catalog::can_see_any(&self.storage) {
            return Ok(all);
        }
        let inherited = catalog::all_fk_parents_for_table(&self.storage, table)?;
        if let Some((_, parent, _)) = inherited.iter().find(|(key, _, _)| key.eq_ignore_ascii_case(name)) {
            return Err(partition::object_not_in_prerequisite_state(format!(
                "cannot alter constraint \"{name}\" on relation \"{}\": it is the constraint of \"{}\", of which \
                 this is a partition. Alter the constraint there",
                display_name(table),
                display_name(parent)
            )));
        }
        let mut next = 0;
        while let Some((parent, key)) = all.get(next).cloned() {
            next += 1;
            let Some(partitioned) = catalog::partitioned_table(&self.storage, &parent)? else {
                continue;
            };
            let places = partitioned.reference_spec.as_ref().map(|spec| &spec.fk_name);
            if enforcement != sql::ConstraintEnforcement::Immediate
                && places.is_some_and(|name| name.eq_ignore_ascii_case(&key))
            {
                return Err(partition::unsupported(format!(
                    "foreign key \"{key}\" that is NOT ENFORCED, by which \"{}\" is partitioned,",
                    display_name(&parent)
                )));
            }
            for partition in &partitioned.partitions {
                let copy = catalog::all_fk_parents_for_table(&self.storage, &partition.name)?
                    .into_iter()
                    .find(|(_, table, name)| *table == parent && name.eq_ignore_ascii_case(&key));
                all.extend(copy.map(|(name, _, _)| (partition.name.clone(), name)));
            }
        }
        Ok(all)
    }

    /// A schema change aimed at a partitioned table or at a partition:
    /// refuse what would break the partitioning, and apply to the partitions
    /// what the parent's definition gives them.
    fn partition_schema_change(
        &self,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        if PROPAGATING.with(Cell::get) {
            return Ok(());
        }
        let Some(target) = plan_table_name(plan) else {
            if let LogicalPlan::AlterTableMulti { operations } = plan {
                // Every clause names the same table.
                if let Some(first) = operations.first().and_then(plan_table_name) {
                    return self.partition_schema_change_on(&first, plan, operations, params, txn);
                }
            }
            return Ok(());
        };
        self.partition_schema_change_on(&target, plan, std::slice::from_ref(plan), params, txn)
    }

    /// The table that `column` of `table` places the rows of: the table itself, a partition
    /// with partitions at any level below, or a table partitioned by REFERENCE to one of them.
    fn partitioned_by_column(&self, table: &PartitionedTable, column: &str) -> Result<Option<String>> {
        let mut key = table.key.referenced_columns();
        key.extend(table.placed_by().unwrap_or_default().iter().cloned());
        // What the partitions to come will be partitioned by.
        key.extend(table.vector_subpartition.as_ref().map(|spec| spec.column.clone()));
        if let Some(spec) = &table.community_spec {
            if spec.edges == table.name {
                key.push(spec.from.clone());
                key.push(spec.to.clone());
                if let Some(w) = &spec.weight {
                    key.push(w.clone());
                }
            }
        }
        if key.iter().any(|k| k.eq_ignore_ascii_case(column)) {
            return Ok(Some(table.name.clone()));
        }
        if let Some(child) = self.reference_child_over(&table.name, column)? {
            return Ok(Some(child));
        }
        for partition in &table.partitions {
            if let Some(below) = catalog::partitioned_table(&self.storage, &partition.name)? {
                if let Some(keyed) = self.partitioned_by_column(&below, column)? {
                    return Ok(Some(keyed));
                }
            }
        }
        Ok(None)
    }

    fn partition_schema_change_on(
        &self,
        target: &str,
        statement: &LogicalPlan,
        clauses: &[LogicalPlan],
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        if catalog::can_see_any(&self.storage) {
            for user in catalog::community_edge_users(&self.storage, target)? {
                let Some(pt) = catalog::partitioned_table(&self.storage, &user)? else {
                    continue;
                };
                let Some(spec) = &pt.community_spec else {
                    continue;
                };
                for clause in clauses {
                    let col = match clause {
                        LogicalPlan::AlterTableDropColumn { column_name, .. }
                        | LogicalPlan::AlterTableRenameColumn {
                            old_column_name: column_name,
                            ..
                        } => Some(column_name.as_str()),
                        LogicalPlan::AlterTableAlterColumn {
                            column_name,
                            action: AlterColumnAction::SetDataType { .. },
                            ..
                        } => Some(column_name.as_str()),
                        _ => None,
                    };
                    if let Some(c) = col {
                        let used = spec.from.eq_ignore_ascii_case(c)
                            || spec.to.eq_ignore_ascii_case(c)
                            || spec.weight.as_deref().is_some_and(|w| w.eq_ignore_ascii_case(c));
                        if used {
                            return Err(partition::unsupported(format!(
                                "altering edge column \"{c}\" of \"{}\", used by PARTITION BY COMMUNITY on \"{}\"",
                                display_name(target),
                                display_name(&user),
                            )));
                        }
                    }
                }
            }
        }
        let is_partition = catalog::parent_of(&self.storage, target)?.is_some();
        let table = catalog::partitioned_table(&self.storage, target)?;
        if !is_partition && table.is_none() {
            return Ok(());
        }
        for clause in clauses {
            match clause {
                LogicalPlan::CreateTrigger { for_each, .. } if table.is_some() => {
                    // Gap G: statement triggers stay on the parent ONLY (do not clone onto children).
                    if matches!(for_each, sql::logical_plan::TriggerFor::Statement) {
                        return Ok(());
                    }
                }
                LogicalPlan::AlterTableAlterColumn {
                    column_name,
                    action: AlterColumnAction::SetDataType { .. },
                    ..
                } if is_partition => {
                    return Err(partition::wrong_object(format!(
                        "cannot alter the type of inherited column \"{column_name}\" of partition \"{}\"; change \
                         the partitioned table",
                        display_name(target)
                    )));
                }
                LogicalPlan::AlterTableAddColumn { .. }
                | LogicalPlan::AlterTableDropColumn { .. }
                | LogicalPlan::AlterTableRenameColumn { .. }
                    if is_partition =>
                {
                    return Err(partition::wrong_object(format!(
                        "cannot add, drop or rename a column of partition \"{}\"; change the partitioned table",
                        display_name(target)
                    )));
                }
                LogicalPlan::AlterTableDropConstraint { constraint_name, .. }
                    if partition::is_internal_constraint(constraint_name) =>
                {
                    return Err(partition::wrong_object(
                        "the partition constraint is dropped by DETACH PARTITION, not by DROP CONSTRAINT",
                    ));
                }
                LogicalPlan::AlterTableDropConstraint { constraint_name, .. } if is_partition => {
                    if let Some((_, parent_tbl, _)) = catalog::all_fk_parents_for_table(&self.storage, target)?
                        .into_iter()
                        .find(|(fk_name, _, _)| fk_name.eq_ignore_ascii_case(constraint_name))
                    {
                        return Err(partition::wrong_object(format!(
                            "cannot drop inherited constraint \"{constraint_name}\" of partition \"{}\"; drop it from \"{}\"",
                            display_name(target),
                            display_name(&parent_tbl)
                        )));
                    }
                }
                _ => {}
            }
            let Some(table) = &table else {
                continue;
            };
            match clause {
                LogicalPlan::AlterTableDropColumn { column_name, .. }
                | LogicalPlan::AlterTableRenameColumn {
                    old_column_name: column_name,
                    ..
                } => {
                    if let Some(keyed) = self.partitioned_by_column(table, column_name)? {
                        return Err(partition::unsupported(format!(
                            "dropping or renaming column \"{column_name}\" of \"{}\", which \"{}\" is partitioned by",
                            display_name(target),
                            display_name(&keyed)
                        )));
                    }
                }
                // The bounds, centroids and references say where the rows are in the old type.
                LogicalPlan::AlterTableAlterColumn {
                    column_name,
                    action: AlterColumnAction::SetDataType { .. },
                    ..
                } => {
                    if let Some(keyed) = self.partitioned_by_column(table, column_name)? {
                        let keyed_tbl = catalog::partitioned_table(&self.storage, &keyed)?;
                        if keyed_tbl
                            .as_deref()
                            .is_some_and(|pt| pt.key.strategy == partition::PartitionStrategy::Community)
                        {
                            return Err(partition::unsupported(format!(
                                "altering the type of COMMUNITY partition key column \"{column_name}\" on \"{}\"",
                                display_name(&keyed)
                            )));
                        }
                        return Err(Error::sql_state(
                            "42P16",
                            format!(
                                "cannot alter column \"{column_name}\" because it is part of the partition key of \
                                 relation \"{}\"",
                                display_name(&keyed)
                            ),
                        ));
                    }
                }
                LogicalPlan::AlterTableAlterColumnNullability {
                    column_name,
                    nullable: true,
                    ..
                } => {
                    let places = table.reference_spec.as_ref().map(|spec| &spec.fk_columns);
                    if places.is_some_and(|columns| columns.iter().any(|c| c.eq_ignore_ascii_case(column_name))) {
                        return Err(partition::unsupported(format!(
                            "DROP NOT NULL on column \"{column_name}\", which \"{}\" is partitioned by",
                            display_name(target)
                        )));
                    }
                }
                LogicalPlan::AlterTableDropConstraint { constraint_name, .. } => {
                    let places = table.reference_spec.as_ref().map(|spec| &spec.fk_name);
                    if places.is_some_and(|name| name.eq_ignore_ascii_case(constraint_name)) {
                        return Err(partition::unsupported(format!(
                            "dropping foreign key \"{constraint_name}\", which \"{}\" is partitioned by",
                            display_name(target)
                        )));
                    }
                    self.reference_keep_key(target, constraint_name)?;
                }
                LogicalPlan::AlterTableAddColumn {
                    column_def,
                    if_not_exists,
                    ..
                } if column_def.is_identity && column_def.default.is_none() => {
                    let schema = self.storage.catalog().get_table_schema(target)?;
                    if *if_not_exists && schema.columns.iter().any(|c| c.name == column_def.name) {
                        continue;
                    }
                    return Err(partition::unsupported(format!(
                        "adding serial or identity column \"{}\" to partitioned table \"{}\"",
                        column_def.name,
                        display_name(target)
                    )));
                }
                LogicalPlan::AlterTableAlterColumn {
                    column_name,
                    action:
                        sql::logical_plan::AlterColumnAction::AddIdentity(_)
                        | sql::logical_plan::AlterColumnAction::DropIdentity { .. },
                    ..
                } => {
                    return Err(partition::unsupported(format!(
                        "adding or dropping the identity of column \"{column_name}\" of partitioned table \"{}\"",
                        display_name(target)
                    )));
                }
                LogicalPlan::AlterTableAddUnique { columns, .. } => {
                    self.partition_admit_key(table, columns, "UNIQUE", txn)?;
                }
                LogicalPlan::AlterTableAddPrimaryKey { columns, .. } => {
                    self.partition_admit_key(table, columns, "PRIMARY KEY", txn)?;
                }
                LogicalPlan::AlterTableAddForeignKey {
                    columns,
                    references_table,
                    references_columns,
                    enforcement,
                    ..
                } => {
                    self.partition_validate_fk_rows(
                        target,
                        columns,
                        references_table,
                        references_columns,
                        *enforcement,
                        txn,
                    )?;
                }
                _ => {}
            }
        }
        let Some(table) = table else {
            return Ok(());
        };
        // Propagate FK ADD / DROP clauses with exact link tracking; handle other clauses normally.
        let _propagating = Propagating::enter();
        let has_fk_or_drop_clause = clauses.iter().any(|c| {
            matches!(
                c,
                LogicalPlan::AlterTableAddForeignKey { .. } | LogicalPlan::AlterTableDropConstraint { .. }
            )
        });
        if has_fk_or_drop_clause {
            let mut existing_parent_fks: Vec<String> = self
                .storage
                .catalog()
                .load_table_constraints(target)?
                .foreign_keys
                .into_iter()
                .map(|f| f.name)
                .collect();
            for clause in clauses {
                match clause {
                    LogicalPlan::AlterTableAddForeignKey {
                        constraint_name,
                        columns,
                        references_table,
                        references_columns,
                        on_delete,
                        on_update,
                        deferrable,
                        initially_deferred,
                        enforcement,
                        ..
                    } => {
                        let resolved_name = constraint_name.clone().unwrap_or_else(|| {
                            sql::ForeignKeyConstraint::generate_unique_name(
                                target,
                                columns,
                                references_table,
                                &existing_parent_fks,
                            )
                        });
                        existing_parent_fks.push(resolved_name.clone());
                        let mut frontier: Vec<(String, String)> = table
                            .partitions
                            .iter()
                            .map(|p| (target.to_string(), p.name.clone()))
                            .collect();
                        while let Some((cur_parent, cur_child)) = frontier.pop() {
                            let child_plan = LogicalPlan::AlterTableAddForeignKey {
                                table_name: cur_child.clone(),
                                constraint_name: Some(resolved_name.clone()),
                                columns: columns.clone(),
                                references_table: references_table.clone(),
                                references_columns: references_columns.clone(),
                                on_delete: *on_delete,
                                on_update: *on_update,
                                deferrable: *deferrable,
                                initially_deferred: *initially_deferred,
                                enforcement: *enforcement,
                            };
                            self.partition_run(&child_plan, params, txn)?;
                            let mut ddl = storage::DdlBatch::new(&self.storage);
                            catalog::stage_fk_parent(
                                &cur_child,
                                &resolved_name,
                                &cur_parent,
                                &resolved_name,
                                &mut ddl,
                            )?;
                            ddl.commit()?.wait_replicated();
                            if let Some(sub) = catalog::partitioned_table(&self.storage, &cur_child)? {
                                for p in &sub.partitions {
                                    frontier.push((cur_child.clone(), p.name.clone()));
                                }
                            }
                        }
                    }
                    LogicalPlan::AlterTableDropConstraint {
                        constraint_name,
                        if_exists,
                        ..
                    } => {
                        let is_parent_fk = self
                            .storage
                            .catalog()
                            .load_table_constraints(target)?
                            .foreign_keys
                            .iter()
                            .any(|fk| fk.name.eq_ignore_ascii_case(constraint_name));
                        if is_parent_fk {
                            let mut frontier: Vec<(String, String, String)> = table
                                .partitions
                                .iter()
                                .map(|p| (target.to_string(), constraint_name.clone(), p.name.clone()))
                                .collect();
                            while let Some((cur_parent, cur_fk, cur_child)) = frontier.pop() {
                                let linked = catalog::all_fk_parents_for_table(&self.storage, &cur_child)?
                                    .into_iter()
                                    .find(|(_, ptbl, pfk)| {
                                        ptbl == &cur_parent && pfk.eq_ignore_ascii_case(&cur_fk)
                                    });
                                let Some((child_fk, _, _)) = linked else {
                                    continue;
                                };
                                let drop_child = LogicalPlan::AlterTableDropConstraint {
                                    table_name: cur_child.clone(),
                                    constraint_name: child_fk.clone(),
                                    if_exists: true,
                                };
                                self.partition_run(&drop_child, params, txn)?;
                                let mut ddl = storage::DdlBatch::new(&self.storage);
                                catalog::stage_fk_parent_delete(&cur_child, &child_fk, &mut ddl);
                                ddl.commit()?.wait_replicated();
                                if let Some(sub) = catalog::partitioned_table(&self.storage, &cur_child)? {
                                    for p in &sub.partitions {
                                        frontier.push((cur_child.clone(), child_fk.clone(), p.name.clone()));
                                    }
                                }
                            }
                        } else {
                            let _ = if_exists;
                            let mut below: Vec<String> = Vec::new();
                            let mut frontier: Vec<String> =
                                table.partitions.iter().map(|p| p.name.clone()).collect();
                            while let Some(name) = frontier.pop() {
                                if let Some(sub) = catalog::partitioned_table(&self.storage, &name)? {
                                    frontier.extend(sub.partitions.iter().map(|p| p.name.clone()));
                                }
                                below.push(name);
                            }
                            below.sort();
                            below.dedup();
                            for partition_name in below {
                                let on_partition = plan_with_table_name(clause, &partition_name)?;
                                self.partition_run(&on_partition, params, txn)?;
                            }
                        }
                    }
                    other => {
                        let mut below: Vec<String> = Vec::new();
                        let mut frontier: Vec<String> = table.partitions.iter().map(|p| p.name.clone()).collect();
                        while let Some(name) = frontier.pop() {
                            if let Some(sub) = catalog::partitioned_table(&self.storage, &name)? {
                                frontier.extend(sub.partitions.iter().map(|p| p.name.clone()));
                            }
                            below.push(name);
                        }
                        below.sort();
                        below.dedup();
                        for partition_name in below {
                            let on_partition = plan_with_table_name(other, &partition_name)?;
                            self.partition_run(&on_partition, params, txn)?;
                        }
                    }
                }
            }
            return Ok(());
        }
        // The partitions first, then (by the caller) the table itself.
        let mut below: Vec<String> = Vec::new();
        let mut frontier: Vec<String> = table.partitions.iter().map(|p| p.name.clone()).collect();
        while let Some(name) = frontier.pop() {
            if let Some(sub) = catalog::partitioned_table(&self.storage, &name)? {
                frontier.extend(sub.partitions.iter().map(|p| p.name.clone()));
            }
            below.push(name);
        }
        below.sort();
        below.dedup();
        for partition_name in below {
            if let LogicalPlan::CreateTrigger { name: trig_name, .. } = statement {
                // Gap G: clone row trigger definition/exec/recipe and link meta:parttrig:.
                let _ = (trig_name,);
                let on_partition = plan_with_table_name(statement, &partition_name)?;
                self.partition_run(&on_partition, params, txn)?;
                let mut ddl = storage::DdlBatch::new(&self.storage);
                catalog::stage_trigger_parent(&partition_name, trig_name, target, trig_name, &mut ddl)?;
                ddl.commit()?.wait_replicated();
                continue;
            }
            let on_partition = match statement {
                LogicalPlan::AlterTableMulti { operations } => LogicalPlan::AlterTableMulti {
                    operations: operations
                        .iter()
                        .map(|op| plan_with_table_name(op, &partition_name))
                        .collect(),
                },
                other => plan_with_table_name(other, &partition_name),
            };
            self.partition_run(&on_partition, params, txn)?;
        }
        Ok(())
    }
}
