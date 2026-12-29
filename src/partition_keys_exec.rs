//! Keys that the partitions of one table share.
//!
//! An index covers one partition. A unique key without the partition key in it could
//! therefore be stored twice, in two partitions, and PostgreSQL refuses to declare
//! one. A table `PARTITION BY VECTOR` cannot do without (no primary key contains an
//! embedding), nor can one `PARTITION BY REFERENCE`, which takes its placement from
//! another table. A statement that stores such a key
//!
//! 1. locks the key's value in the name of the parent until its transaction ends, so
//!    that no two statements store it at once,
//! 2. waits for a transaction that has taken it out of another partition, and
//! 3. looks for it in the other partitions.
//!
//! The statement on the parent opens a [`Routing`] with its shared keys; the statements
//! it runs on the partitions check their rows against it. All other statements pay one
//! thread-local read per row.
//!
//! The row of an upsert may belong to one partition and find its key in another. The
//! statement on the first is refused, and the row is sent to the second
//! ([`RoutingGuard::upsert`]), where it can only update.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use crate::sql::logical_plan::{LogicalExpr, OnConflictAction};
use crate::sql::partition::{partition_hash, KeyDatum, PartitionBound, PartitionStrategy, VectorMetric};
use crate::storage::art_manager::{KeyAcrossTables, KeyFound};
use crate::storage::partition_catalog::{self as catalog, CachedCurveLayout, PartitionedTable};
use crate::storage::partition_community::CommunityHead;
use crate::storage::partition_vector::VectorCentroidTable;
use crate::user_code::{CellSetAside, SetAside};
use crate::{sql, storage, DataType, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

thread_local! {
    /// The partitioned tables whose statement is running on their partitions,
    /// innermost last.
    static ROUTINGS: RefCell<Vec<Rc<Routing>>> = const { RefCell::new(Vec::new()) };
}

/// A statement on a partitioned table, while it runs on the partitions.
pub struct Routing {
    table: String,
    keys: SharedKeys,
    /// Placement metadata for `RS-14(a)` probe narrowing when a unique key contains placing columns.
    probe_scope: Option<RefCell<ProbeScope>>,
    /// Not a statement on the table, but one that writes to a partition by its own name.
    direct: bool,
    /// Why an upsert's row was refused where it was tried.
    refused: RefCell<Option<Refused>>,
    /// The next row comes to a partition only to update the row with its key.
    sent: Cell<bool>,
    /// The table asked about last ([`EmbeddedDatabase::shared_keys_over`]): is it one of
    /// the partitions? Rows come partition by partition.
    asked: RefCell<Option<(String, bool)>>,
}

enum Refused {
    /// The row with its key is in this partition.
    KeyIsIn(String),
    /// The row with its key is not in the partition it was sent to any more.
    KeyIsGone,
}

/// The keys of one partitioned table that two of its partitions could both hold.
#[derive(Default)]
pub struct SharedKeys {
    keys: Vec<SharedKey>,
}

struct ProbeScope {
    table_name: String,
    strategy: PartitionStrategy,
    placed_cols: Vec<String>,
    placed_types: Vec<DataType>,
    unrouted_rows: bool,
    version: Option<u64>,
    by_id: HashMap<u32, String>,
    first_cluster: Option<u32>,
    community: Option<Arc<CommunityHead>>,
    community_partitions: u32,
    centroids: Option<Arc<VectorCentroidTable>>,
    vector_metric: Option<VectorMetric>,
    curve_layout: Option<Arc<CachedCurveLayout>>,
}

impl ProbeScope {
    fn from_table(table: &PartitionedTable) -> Option<Self> {
        if !table.moves_rows_itself() {
            return None;
        }
        let placed_cols = table.placed_by()?.to_vec();
        let placed_types = table.key_types.clone();
        let mut by_id = HashMap::with_capacity(table.partitions.len());
        let mut first_cluster: Option<u32> = None;
        for p in &table.partitions {
            match p.bound {
                PartitionBound::Community { id } => {
                    by_id.insert(id, p.name.clone());
                }
                PartitionBound::VectorCluster { cluster_id } => {
                    by_id.insert(cluster_id, p.name.clone());
                    first_cluster = Some(first_cluster.map_or(cluster_id, |c| c.min(cluster_id)));
                }
                _ => {}
            }
        }
        let version = match table.key.strategy {
            PartitionStrategy::Community => table.community.as_ref().map(|h| h.version),
            PartitionStrategy::Vector => table.centroids.as_ref().map(|c| c.version),
            PartitionStrategy::Hilbert | PartitionStrategy::Zorder => {
                table.curve_layout.as_ref().map(|c| c.layout.state.version)
            }
            _ => None,
        };
        Some(Self {
            table_name: table.name.clone(),
            strategy: table.key.strategy,
            placed_cols,
            placed_types,
            unrouted_rows: table.unrouted_rows,
            version,
            by_id,
            first_cluster,
            community: table.community.clone(),
            community_partitions: table
                .community_spec
                .as_ref()
                .map_or(table.partitions.len() as u32, |s| s.partitions.max(1)),
            centroids: table.centroids.clone(),
            vector_metric: table.vector_spec.as_ref().map(|s| s.metric),
            curve_layout: table.curve_layout.clone(),
        })
    }

    fn candidates(&self, engine: &storage::StorageEngine, row: &HashMap<String, Value>) -> Result<Option<Vec<String>>> {
        let mut out: Vec<String> = Vec::new();
        let mut push_id = |id: u32| {
            if let Some(name) = self.by_id.get(&id) {
                if !out.contains(name) {
                    out.push(name.clone());
                }
            }
        };
        match self.strategy {
            PartitionStrategy::Community => {
                let Some(head) = self.community.as_deref() else {
                    return Ok(None);
                };
                let (Some(col), Some(ty)) = (self.placed_cols.first(), self.placed_types.first()) else {
                    return Ok(None);
                };
                let val = row_value_ci(row, col).unwrap_or(&Value::Null);
                let datum = KeyDatum::from_value(val, ty)?;
                let h = partition_hash(std::slice::from_ref(&datum));
                if let Some(old_id) = head.prev_home(engine, h, self.community_partitions)? {
                    push_id(old_id);
                }
                for &sid in &head.strays {
                    push_id(sid);
                }
                let new_id = head.home(engine, h, self.community_partitions)?;
                push_id(new_id);
            }
            PartitionStrategy::Vector => {
                let Some(centroids) = self.centroids.as_deref() else {
                    return Ok(None);
                };
                for &uid in &centroids.unsettled {
                    push_id(uid);
                }
                let home = match (
                    self.vector_metric,
                    self.placed_cols.first().and_then(|c| row_value_ci(row, c)),
                ) {
                    (Some(metric), Some(Value::Vector(v))) => centroids.route(metric, v).or(self.first_cluster),
                    _ => self.first_cluster,
                };
                if let Some(hid) = home {
                    push_id(hid);
                }
            }
            PartitionStrategy::Hilbert | PartitionStrategy::Zorder => {
                let Some(cached) = self.curve_layout.as_deref() else {
                    return Ok(None);
                };
                if self.placed_cols.len() != self.placed_types.len() {
                    return Ok(None);
                }
                let mut key = Vec::with_capacity(self.placed_cols.len());
                for (col, ty) in self.placed_cols.iter().zip(self.placed_types.iter()) {
                    let val = row_value_ci(row, col).unwrap_or(&Value::Null);
                    key.push(KeyDatum::from_value(val, ty)?);
                }
                for &uid in &cached.layout.state.unsettled {
                    push_id(uid);
                }
                if let Some(hid) = cached.layout.route(&key).or(self.first_cluster) {
                    push_id(hid);
                }
            }
            _ => return Ok(None),
        }
        if self.unrouted_rows && !out.contains(&self.table_name) {
            out.push(self.table_name.clone());
        }
        Ok(Some(out))
    }
}

fn row_value_ci<'a>(row: &'a HashMap<String, Value>, col: &str) -> Option<&'a Value> {
    row.get(col)
        .or_else(|| row.iter().find(|(k, _)| k.eq_ignore_ascii_case(col)).map(|(_, v)| v))
}

struct SharedKey {
    /// The table in whose name the key is locked.
    table: String,
    columns: Vec<String>,
    primary: bool,
    /// True when the table moves rows itself and this key contains all placing columns (`RS-14(a)`).
    contains_placing: bool,
    /// The partitions that hold rows, and the table itself while it holds some
    /// (`ALTER TABLE .. PARTITION BY` before `REDISTRIBUTE`).
    leaves: Vec<String>,
    indexes: KeyAcrossTables,
}

/// Until it drops, statements on partitions of the table run on its behalf.
#[must_use]
pub struct RoutingGuard(Rc<Routing>);

impl RoutingGuard {
    /// The table whose keys this routing holds for.
    pub(crate) fn table(&self) -> &str {
        &self.0.table
    }

    pub(crate) fn has_shared_keys(&self) -> bool {
        !self.0.keys.keys.is_empty()
    }

    /// Run one row of an upsert by `run`, which gets the partition to run it on: `home`,
    /// where the row belongs, or the one that turns out to hold its key.
    pub(crate) fn upsert<T>(&self, home: &str, mut run: impl FnMut(&str) -> Result<T>) -> Result<T> {
        const MOST_TRIES: usize = 16;
        for _ in 0..MOST_TRIES {
            let refused = match run(home) {
                Ok(done) => return Ok(done),
                Err(e) => e,
            };
            let Some(Refused::KeyIsIn(holder)) = self.0.refused.take() else {
                return Err(refused);
            };
            self.0.sent.set(true);
            let done = run(&holder);
            self.0.sent.set(false);
            if done.is_ok() || !matches!(self.0.refused.take(), Some(Refused::KeyIsGone)) {
                return done;
            }
        }
        Err(Error::concurrent_update(&self.0.table))
    }
}

/// Is the row this INSERT is at one that was sent to the partition with its key? The
/// answer is `true` once per row.
pub fn take_sent_here() -> bool {
    ROUTINGS.with(|open| open.borrow().last().is_some_and(|routing| routing.sent.take()))
}

/// The answer to a row that was sent here, when the row with its key is not here.
pub fn not_here() -> Error {
    ROUTINGS.with(|open| match open.borrow().last() {
        Some(routing) => {
            routing.refused.replace(Some(Refused::KeyIsGone));
            Error::concurrent_update(&routing.table)
        }
        None => Error::internal("a row was sent to a partition by no statement"),
    })
}

pub type SetAsideForUserCode = (SetAside<Vec<Rc<Routing>>>, CellSetAside<bool>);

/// The statements of a routine open routings of their own ([`crate::user_code`]).
pub fn set_aside_for_user_code() -> SetAsideForUserCode {
    (SetAside::of(&ROUTINGS), CellSetAside::of(&IN_PLACE))
}

impl Drop for RoutingGuard {
    fn drop(&mut self) {
        ROUTINGS.with(|open| open.borrow_mut().pop());
    }
}

/// Is a statement on `table` running on its partitions on this thread, or the engine
/// changing rows where they are ([`InPlace`])?
pub fn routing_for(table: &str) -> bool {
    IN_PLACE.get()
        || ROUTINGS.with(|open| {
            open.borrow()
                .iter()
                .any(|routing| !routing.direct && routing.table == table)
        })
}

thread_local! {
    static IN_PLACE: Cell<bool> = const { Cell::new(false) };
}

/// While it lives, the engine itself changes rows of partitions on this thread: a foreign
/// key's action, a merge. They stay in their partition or are moved afterwards.
#[must_use]
pub struct InPlace(bool);

impl InPlace {
    pub(crate) fn enter() -> Self {
        Self(IN_PLACE.replace(true))
    }
}

impl Drop for InPlace {
    fn drop(&mut self) {
        IN_PLACE.set(self.0);
    }
}

fn same_columns(a: &[String], b: &[String]) -> bool {
    a.len() == b.len() && a.iter().all(|x| b.iter().any(|y| x.eq_ignore_ascii_case(y)))
}

impl SharedKey {
    /// The values of the key in `row`, `None` when one is NULL: NULLs are distinct.
    fn values(&self, row: &HashMap<String, Value>) -> Option<Vec<Value>> {
        self.columns
            .iter()
            .map(|column| row.get(column).filter(|v| !matches!(v, Value::Null)).cloned())
            .collect()
    }

    fn duplicate(&self) -> Error {
        let table = self.table.rsplit('.').next().unwrap_or(&self.table);
        let (kind, name) = if self.primary {
            ("PRIMARY KEY", format!("{table}_pkey"))
        } else {
            ("UNIQUE", format!("{table}_{}_key", self.columns.join("_")))
        };
        Error::constraint_violation(format!("Duplicate key value violates {kind} constraint \"{name}\""))
    }
}

/// `row` as a map from column to value.
fn by_column(schema: &Schema, row: &Tuple) -> HashMap<String, Value> {
    schema
        .columns
        .iter()
        .zip(&row.values)
        .map(|(column, value)| (column.name.clone(), value.clone()))
        .collect()
}

impl EmbeddedDatabase {
    /// The keys of `table` its partitions share. Empty for every table PostgreSQL
    /// would accept, without a look at its keys.
    pub(crate) fn partition_shared_keys(&self, table: &PartitionedTable) -> Result<SharedKeys> {
        if table.placed_by().is_none() {
            return Ok(SharedKeys::default());
        }
        let art = self.storage.art_indexes();
        let mut keys = Vec::new();
        let mut leaves: Option<Vec<String>> = None;
        for (position, columns) in art.unique_column_sets(&table.name).into_iter().enumerate() {
            if !table.shares_key(&columns) {
                continue;
            }
            let leaves = match &leaves {
                Some(known) => known.clone(),
                None => {
                    let mut holders = catalog::leaves(&self.storage, &table.name)?;
                    if table.unrouted_rows {
                        holders.push(table.name.clone());
                    }
                    leaves.insert(holders).clone()
                }
            };
            let primary = position == 0
                && self
                    .storage
                    .catalog()
                    .primary_key_columns(&table.name)
                    .is_ok_and(|pk| same_columns(&pk, &columns));
            let contains_placing = table.moves_rows_itself()
                && table.placed_by().is_some_and(|placed| {
                    placed
                        .iter()
                        .all(|c| columns.iter().any(|k| k.eq_ignore_ascii_case(c)))
                });
            keys.push(SharedKey {
                table: table.name.clone(),
                indexes: art.key_across_tables(&leaves, &columns),
                columns,
                primary,
                contains_placing,
                leaves,
            });
        }
        Ok(SharedKeys { keys })
    }

    /// Refuse `child`, which is about to become a partition of `table`, when it holds a
    /// key that a partition holds already and that all of them share. The caller has both
    /// tables to itself.
    pub(crate) fn partition_refuse_shared_keys_twice(
        &self,
        table: &PartitionedTable,
        child: &str,
        txn: Option<&crate::storage::Transaction>,
    ) -> Result<()> {
        for key in &self.partition_shared_keys(table)?.keys {
            for holder in catalog::leaves(&self.storage, child)? {
                if let Some(txn) = txn {
                    // An index tells where to look, the rows of this transaction decide.
                    let (rows, schema) = self.partition_rows_now(&holder, Some(txn))?;
                    for row in &rows {
                        let row = by_column(&schema, row);
                        let Some(KeyFound::In(_)) = key.indexes.find(&row, &holder, txn.transaction_id()) else {
                            continue;
                        };
                        let Some(values) = key.values(&row) else {
                            continue;
                        };
                        if self.check_referencing_rows_exist(&table.name, &key.columns, &values, Some(txn))? {
                            return Err(key.duplicate());
                        }
                    }
                    continue;
                }
                let schema = self.storage.catalog().get_table_schema(&holder)?;
                self.storage
                    .visit_rows(&holder, &schema, None, false, &mut |_, row| match key.indexes.find(
                        &by_column(&schema, &row),
                        &holder,
                        0,
                    ) {
                        Some(KeyFound::In(_)) => Err(key.duplicate()),
                        _ => Ok(true),
                    })?;
            }
        }
        Ok(())
    }

    /// Statements this thread runs on partitions of `table`, until the guard drops, run
    /// on its behalf.
    pub(crate) fn partition_open_routing(&self, table: &PartitionedTable) -> Result<RoutingGuard> {
        let keys = self.partition_shared_keys(table)?;
        Ok(Self::open_routing(table, keys, false))
    }

    fn open_routing(table: &PartitionedTable, keys: SharedKeys, direct: bool) -> RoutingGuard {
        let probe_scope = if keys.keys.is_empty() {
            None
        } else {
            ProbeScope::from_table(table).map(RefCell::new)
        };
        let routing = Rc::new(Routing {
            table: table.name.clone(),
            keys,
            probe_scope,
            direct,
            refused: RefCell::new(None),
            sent: Cell::new(false),
            asked: RefCell::new(None),
        });
        ROUTINGS.with(|open| open.borrow_mut().push(Rc::clone(&routing)));
        RoutingGuard(routing)
    }

    /// A statement is about to write rows to `partition` by its own name: the keys it
    /// shares with others under the tables above it hold for them too. `None`: there are
    /// none, or the statement runs on behalf of one on such a table.
    pub(crate) fn partition_open_direct(&self, partition: &str) -> Result<Option<RoutingGuard>> {
        let mut at = catalog::parent_of(&self.storage, partition)?;
        for _ in 0..64 {
            let Some(name) = at else {
                break;
            };
            if ROUTINGS.with(|open| open.borrow().iter().any(|routing| routing.table == name)) {
                break;
            }
            if let Some(table) = catalog::partitioned_table(&self.storage, &name)? {
                let keys = self.partition_shared_keys(&table)?;
                if !keys.keys.is_empty() {
                    return Ok(Some(Self::open_routing(&table, keys, true)));
                }
            }
            at = catalog::parent_of(&self.storage, &name)?;
        }
        Ok(None)
    }

    /// The open routings with shared keys that `leaf` is a partition for: a statement on one
    /// table brings about writes to others (a foreign key's action), which share nothing
    /// with it. Allocates only when there are any.
    fn shared_keys_over(&self, leaf: &str) -> Result<Vec<Rc<Routing>>> {
        let mut over: Vec<Rc<Routing>> = ROUTINGS.with(|open| {
            open.borrow()
                .iter()
                .filter(|routing| !routing.keys.keys.is_empty())
                .cloned()
                .collect()
        });
        if over.is_empty() {
            return Ok(over);
        }
        let mut above: Option<Vec<String>> = None;
        let mut failed = None;
        over.retain(|routing| {
            if let Some((table, answer)) = &*routing.asked.borrow() {
                if table == leaf {
                    return *answer;
                }
            }
            if above.is_none() {
                match catalog::tables_above(&self.storage, leaf) {
                    Ok(tables) => above = Some(tables),
                    Err(e) => failed = Some(e),
                }
            }
            let answer = leaf == routing.table || above.as_ref().is_some_and(|above| above.contains(&routing.table));
            routing.asked.replace(Some((leaf.to_string(), answer)));
            answer
        });
        match failed {
            Some(e) => Err(e),
            None => Ok(over),
        }
    }

    /// Before a row is taken out of partition `leaf` to be stored in another one: lock the
    /// keys it shares with other partitions, so that nobody looks for them while it is in
    /// neither.
    pub(crate) fn hold_keys_of_moving_row(
        &self,
        txn: &storage::Transaction,
        leaf: &str,
        schema: &Schema,
        row: &Tuple,
    ) -> Result<()> {
        if !crate::partition_exec::is_suppress_delete_fk_for_partition_move() {
            return Ok(());
        }
        for routing in self.shared_keys_over(leaf)? {
            routing.keys.hold(txn, schema, row)?;
        }
        Ok(())
    }

    /// The partition other than `leaf` that holds `key` of `row`, once no other
    /// transaction can change the answer before `txn` ends.
    fn shared_key_holder(
        &self,
        routing: &Routing,
        key: &SharedKey,
        leaf: &str,
        schema: &Schema,
        row: &HashMap<String, Value>,
        txn: &storage::Transaction,
    ) -> Result<Option<String>> {
        let Some(values) = key.values(row) else {
            return Ok(None);
        };
        if let Some(view) = self.storage.branch_view()? {
            for other in key.leaves.iter().filter(|other| *other != leaf) {
                if view.key_taken_by_other_row(Some(txn), other, schema, &key.columns, &values, None)? {
                    return Ok(Some(other.clone()));
                }
            }
            return Ok(None);
        }
        txn.lock_unique_value(&key.table, &encoded(&key.columns, &values))?;
        let mut refreshed_once = false;
        loop {
            let only = if key.contains_placing && !refreshed_once {
                match &routing.probe_scope {
                    Some(scope) => scope.borrow().candidates(&self.storage, row)?,
                    None => None,
                }
            } else {
                None
            };
            match key.indexes.find_in(row, leaf, txn.transaction_id(), only.as_deref()) {
                Some(KeyFound::In(table)) => return Ok(Some(table.to_string())),
                Some(KeyFound::TakenOutOf(table, hold)) => self.storage.wait_out_key_hold(table, &hold, Some(txn))?,
                None => {
                    if only.is_some() && !refreshed_once {
                        if let Some(scope_cell) = &routing.probe_scope {
                            let (tbl_name, cur_ver) = {
                                let s = scope_cell.borrow();
                                (s.table_name.clone(), s.version)
                            };
                            if let Some(fresh) = catalog::partitioned_table(&self.storage, &tbl_name)? {
                                if let Some(new_scope) = ProbeScope::from_table(&fresh) {
                                    if new_scope.version != cur_ver {
                                        *scope_cell.borrow_mut() = new_scope;
                                        refreshed_once = true;
                                        continue;
                                    }
                                }
                            }
                        }
                    }
                    return Ok(None);
                }
            }
        }
    }

    /// Before `leaf` decides whether an INSERT's `row` conflicts: does it conflict with a
    /// row of another partition, on a key the ON CONFLICT clause names? DO NOTHING:
    /// `true`, skip it. DO UPDATE: an error, after which [`RoutingGuard::upsert`] runs
    /// the row on that partition.
    pub(crate) fn shared_key_arbiter(
        &self,
        leaf: &str,
        schema: &Schema,
        row: &HashMap<String, Value>,
        on_conflict: &OnConflictAction,
        txn: Option<&storage::Transaction>,
    ) -> Result<bool> {
        let (target, update) = match on_conflict {
            OnConflictAction::DoNothing { conflict_target } => (conflict_target, false),
            OnConflictAction::DoUpdate { conflict_target, .. } => (conflict_target, true),
        };
        for routing in self.shared_keys_over(leaf)? {
            for key in &routing.keys.keys {
                if target
                    .as_ref()
                    .is_some_and(|target| !same_columns(target, &key.columns))
                {
                    continue;
                }
                let txn = in_transaction(txn)?;
                let Some(holder) = self.shared_key_holder(&routing, key, leaf, schema, row, txn)? else {
                    // The key decides on its own table, before the keys after it do.
                    let here = key.values(row).is_some_and(|values| {
                        self.storage
                            .art_indexes()
                            .unique_key_taken_by_other_row(leaf, &key.columns, &values, None)
                    });
                    if here {
                        return Ok(false);
                    }
                    continue;
                };
                if update {
                    // A row that the table itself still holds is in no partition.
                    if holder != routing.table {
                        routing.refused.replace(Some(Refused::KeyIsIn(holder)));
                    }
                    return Err(key.duplicate());
                }
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Refuse a `row` that is about to be stored in `leaf` with a key that another
    /// partition holds.
    pub(crate) fn shared_keys_on_insert(
        &self,
        leaf: &str,
        schema: &Schema,
        row: &HashMap<String, Value>,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        for routing in self.shared_keys_over(leaf)? {
            for key in &routing.keys.keys {
                if self
                    .shared_key_holder(&routing, key, leaf, schema, row, in_transaction(txn)?)?
                    .is_some()
                {
                    return Err(key.duplicate());
                }
            }
        }
        Ok(())
    }

    /// The same for an UPDATE of a row that stays in `leaf`, for the keys it changes.
    pub(crate) fn shared_keys_on_update(
        &self,
        leaf: &str,
        schema: &Schema,
        old: &Tuple,
        new: &Tuple,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        for routing in self.shared_keys_over(leaf)? {
            for key in &routing.keys.keys {
                let changed = key.columns.iter().any(|column| {
                    schema
                        .get_column_index(column)
                        .is_some_and(|at| old.values.get(at) != new.values.get(at))
                });
                if changed
                    && self
                        .shared_key_holder(&routing, key, leaf, schema, &by_column(schema, new), in_transaction(txn)?)?
                        .is_some()
                {
                    return Err(key.duplicate());
                }
            }
        }
        Ok(())
    }
}

impl SharedKeys {
    pub(crate) fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// Lock the keys of a `row` that is about to move to another partition: nobody may
    /// look for them while it is in neither.
    pub(crate) fn hold(&self, txn: &storage::Transaction, schema: &Schema, row: &Tuple) -> Result<()> {
        if self.keys.is_empty() {
            return Ok(());
        }
        let row = by_column(schema, row);
        for key in &self.keys {
            if let Some(values) = key.values(&row) {
                txn.lock_unique_value(&key.table, &encoded(&key.columns, &values))?;
            }
        }
        Ok(())
    }
}

/// How [`storage::Transaction::lock_unique_value`] names a value, the same for every
/// statement that locks it.
pub fn encoded(columns: &[String], values: &[Value]) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(64);
    for column in columns {
        encoded.extend_from_slice(column.as_bytes());
        encoded.push(0);
    }
    encoded.push(1);
    encoded.extend_from_slice(&storage::ArtIndexManager::encode_key(values));
    encoded
}

fn in_transaction(txn: Option<&storage::Transaction>) -> Result<&storage::Transaction> {
    txn.ok_or_else(|| Error::internal("a statement on a partition runs outside its parent's transaction"))
}

// ---------------------------------------------------------------------
// Generated ids
// ---------------------------------------------------------------------

impl EmbeddedDatabase {
    /// Give the rows of an INSERT into `partitioned` their generated ids here, from one
    /// counter for all partitions: each partition would otherwise count for itself, and
    /// ids would repeat. `rows` are parallel to `columns`.
    pub(crate) fn partition_fill_generated_ids(
        &self,
        partitioned: &PartitionedTable,
        schema: &Schema,
        columns: &mut Vec<String>,
        rows: &mut [Vec<LogicalExpr>],
        evaluator: &sql::Evaluator,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let table = partitioned.name.as_str();
        let no_row = Tuple::new(Vec::new());
        let key_columns = schema.columns.iter().filter(|column| column.primary_key).count();
        // A key column that counts up by itself is one that may be left out.
        let generated = |column: &&crate::Column| {
            column.primary_key
                && column.nullable
                && column.default_expr.is_none()
                && crate::is_identity_pk_type(&column.data_type)
        };
        for column in schema.columns.iter().filter(generated) {
            // The number of a tenant, say, is part of the key but nobody counts it up.
            let places = key_columns > 1
                && partitioned
                    .placing
                    .as_ref()
                    .unwrap_or(&partitioned.key.columns)
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case(&column.name));
            let slot = match columns.iter().position(|name| name.eq_ignore_ascii_case(&column.name)) {
                Some(slot) => slot,
                None => {
                    columns.push(column.name.clone());
                    for row in rows.iter_mut() {
                        row.push(LogicalExpr::DefaultValue);
                    }
                    columns.len().saturating_sub(1)
                }
            };
            let mut counted = false;
            let mut last = None;
            for row in rows.iter_mut() {
                let Some(cell) = row.get_mut(slot) else {
                    continue;
                };
                if !matches!(cell, LogicalExpr::DefaultValue | LogicalExpr::Literal(_)) {
                    *cell = LogicalExpr::Literal(evaluator.evaluate(cell, &no_row)?);
                }
                if let LogicalExpr::Literal(value) = cell {
                    if !matches!(value, Value::Null) {
                        crate::note_explicit_identity_pk(&self.storage, table, column, Some(value));
                        continue;
                    }
                }
                if places {
                    return Err(Error::constraint_violation(format!(
                        "null value in column \"{}\" of relation \"{}\" {}",
                        column.name,
                        table.rsplit('.').next().unwrap_or(table),
                        crate::error::NOT_NULL_VIOLATION_MARKER
                    )));
                }
                if !counted {
                    self.partition_counter_covers_leaves(table)?;
                    counted = true;
                }
                let id = self.storage.next_row_id_volatile(table);
                *cell = LogicalExpr::Literal(crate::pk_autofill_value(&self.storage, table, &schema.columns, column, id)?);
                last = Some(id);
            }
            if let Some(id) = last {
                let own = match txn {
                    Some(_) => None,
                    None => self.lock_owned_global_txn(),
                };
                let global = own.as_ref().and_then(|slot| slot.as_ref());
                if let Some(txn) = txn.or(global) {
                    self.storage.stage_row_counter_in_transaction(table, id, txn)?;
                }
                crate::note_session_lastval(i64::try_from(id).unwrap_or(i64::MAX));
            }
        }
        Ok(())
    }

    /// Raise `table`'s counter above every id its partitions gave out themselves: rows
    /// stored before the parent counted, or through a partition. Once per process and
    /// number of partitions.
    fn partition_counter_covers_leaves(&self, table: &str) -> Result<()> {
        let leaves = catalog::leaves(&self.storage, table)?;
        let known = self.partition_counters.get(table).map(|leaves| *leaves);
        if known == Some(leaves.len()) {
            return Ok(());
        }
        let highest = leaves
            .iter()
            .map(|leaf| self.storage.current_row_counter_high_water(leaf))
            .chain([self.storage.current_row_counter_high_water(table)])
            .max()
            .unwrap_or(0);
        self.storage.raise_row_counter_to(table, highest);
        self.partition_counters.insert(table.to_string(), leaves.len());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_is_named_after_its_columns() {
        let named = |columns: &[&str], value: i32| {
            let columns: Vec<String> = columns.iter().map(|c| c.to_string()).collect();
            encoded(&columns, &[Value::Int4(value)])
        };
        assert_eq!(named(&["id"], 7), named(&["id"], 7));
        assert_ne!(named(&["id"], 7), named(&["id"], 8));
        assert_ne!(named(&["id"], 7), named(&["ext"], 7));
    }

    #[test]
    fn null_keys_are_nobodys_duplicate() {
        let key = SharedKey {
            table: "s.t".into(),
            columns: vec!["a".into(), "b".into()],
            primary: false,
            contains_placing: false,
            leaves: Vec::new(),
            indexes: storage::ArtIndexManager::new().key_across_tables(&[], &[]),
        };
        let row = |b: Value| HashMap::from([("a".to_string(), Value::Int4(1)), ("b".to_string(), b)]);
        assert!(key.values(&row(Value::Null)).is_none());
        assert_eq!(key.values(&row(Value::Int4(2))).map(|v| v.len()), Some(2));
        assert!(
            key.duplicate().to_string().contains("\"t_a_b_key\""),
            "{}",
            key.duplicate()
        );
    }
}
