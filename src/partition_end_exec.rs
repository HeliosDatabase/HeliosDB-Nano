//! The end of an UPDATE or DELETE that ran on several partitions.
//!
//! The statement on each partition ends by itself, but what PostgreSQL does at the end of
//! a statement waits for the last one, and for the rows that change their partition: a
//! foreign key compares and changes rows wherever they are, and an AFTER trigger may read
//! or change any of them ([`EmbeddedDatabase::partition_ends_once`]).
//!
//! A row that the statement did not see because it went from a partition not read yet to
//! one that was read already makes the statement fail with 40001 ([`MovesSeen`]).

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use crate::fk_update::ChangedRows;
use crate::partition_move_exec::{in_columns_of, LeftRows};
use crate::storage::partition_catalog as catalog;
use crate::trigger_runtime::{AfterRowsWait, NotOfTheStatement};
use crate::user_code::SetAside;
use crate::{storage, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

thread_local! {
    static AT_THE_END: RefCell<Option<Rc<AtTheEnd>>> = const { RefCell::new(None) };
}

/// What the statements on the partitions leave to the end of the statement on their table.
#[derive(Default)]
pub struct AtTheEnd {
    changed: RefCell<Vec<ChangedRows>>,
    went: RefCell<Vec<Went>>,
}

/// Rows of `table` that are in another partition now, as [`EmbeddedDatabase::reference_follow`]
/// takes them.
struct Went {
    table: String,
    schema: Schema,
    rows: Vec<(String, Tuple)>,
}

impl AtTheEnd {
    /// `None`: no statement on a table above is running, and the one that is ends for itself.
    pub(crate) fn of_this_statement() -> Option<Rc<Self>> {
        AT_THE_END.with(|end| end.borrow().clone())
    }

    pub(crate) fn rows_changed(&self, rows: ChangedRows) {
        self.changed.borrow_mut().push(rows);
    }

    /// `row` of `table`, which reads as `schema` says, was in partition `from`.
    fn row_went(&self, table: &str, schema: &Schema, from: &str, row: Tuple) {
        let mut went = self.went.borrow_mut();
        let row = (from.to_string(), row);
        match went.last_mut() {
            Some(last) if last.table == table => last.rows.push(row),
            _ => went.push(Went {
                table: table.to_string(),
                schema: schema.clone(),
                rows: vec![row],
            }),
        }
    }
}

/// The statements on this thread leave their end to `AtTheEnd` until this drops.
#[must_use]
struct Leaving(Option<Rc<AtTheEnd>>);

impl Leaving {
    fn to(end: &Rc<AtTheEnd>) -> Self {
        Self(AT_THE_END.with(|now| now.replace(Some(Rc::clone(end)))))
    }
}

impl Drop for Leaving {
    fn drop(&mut self) {
        AT_THE_END.with(|now| *now.borrow_mut() = self.0.take());
    }
}

pub type SetAsideForUserCode = SetAside<Option<Rc<AtTheEnd>>>;

/// The statements of a routine end for themselves ([`crate::user_code`]).
pub fn set_aside_for_user_code() -> SetAsideForUserCode {
    SetAside::of(&AT_THE_END)
}

/// The moves of rows between the partitions of one table that were done when a statement
/// began to read them.
pub struct MovesSeen {
    level: Option<u64>,
    top: String,
    done: u64,
}

/// A row that stays in its partition, but whose new unique key another row still had: its
/// number, the row as it is, and as it will be.
pub type WaitingRow = (u64, Tuple, Tuple);

impl EmbeddedDatabase {
    /// `run` runs one statement on several partitions, for `txn`. When all of them are done,
    /// the foreign keys act once for all rows; the AFTER triggers wait for that.
    pub(crate) fn partition_ends_once<T>(
        &self,
        txn: Option<&storage::Transaction>,
        run: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        if AtTheEnd::of_this_statement().is_some() {
            return run();
        }
        let _triggers_wait = AfterRowsWait::begin();
        let left = LeftRows::watch();
        let end = Rc::new(AtTheEnd::default());
        let done = {
            let _leaving = Leaving::to(&end);
            run()?
        };
        let changed = end.changed.take();
        if let Some(txn) = txn {
            let _not_of_it = NotOfTheStatement::begins();
            self.partition_check_left_rows_first(&left, Some(txn))?;
            self.apply_fk_changes(txn, changed)?;
            self.partition_check_left_rows(&left, Some(txn))?;
            for Went { schema, rows, .. } in end.went.take() {
                self.reference_follow(&schema, &rows, Some(txn))?;
            }
        }
        Ok(done)
    }

    /// Does a foreign key refer to rows of `partition`, or they to other rows?
    pub(crate) fn partition_has_foreign_keys(&self, partition: &str) -> Result<bool> {
        let catalog = self.storage.catalog();
        Ok(!catalog.get_referencing_fks_with_ancestors(partition)?.is_empty()
            || !catalog.load_table_constraints(partition)?.foreign_keys.is_empty())
    }

    /// An UPDATE of `table` took row `before` out of partition `from` and stored it again in
    /// `place`, its partition now and its number there; not at all when that is `None`,
    /// because a trigger did not want it. The foreign keys learn of it at the end.
    pub(crate) fn partition_row_went(
        &self,
        (table, schema): (&str, &Schema),
        (from, from_schema, before): (&str, &Schema, &Tuple),
        place: Option<(String, u64)>,
        txn: &storage::Transaction,
    ) -> Result<()> {
        let end = AtTheEnd::of_this_statement()
            .ok_or_else(|| Error::internal("a row changes its partition outside a statement"))?;
        let Some((to, row_id)) = place else {
            // Gone for every table above as well: no table has an empty name.
            return self.partition_note_left_rows(from, Some(""), from_schema, std::iter::once(before));
        };
        let common = self.partition_table_above_both(from, &to)?;
        self.partition_note_left_rows(from, Some(&common), from_schema, std::iter::once(before))?;
        let to_schema = self.storage.catalog().get_table_schema(&to)?;
        let branch = self.storage.active_branch();
        let after = crate::fk_update::row_at(&self.storage, txn, branch.as_deref(), &to, &to_schema, row_id)?
            .ok_or_else(|| Error::internal("a row is not where it was stored"))?;
        let before = Tuple::new(in_columns_of(from_schema, &to_schema, before)?);
        end.row_went(
            table,
            schema,
            from,
            Tuple::new(in_columns_of(&to_schema, schema, &after)?),
        );
        end.rows_changed(ChangedRows {
            table: to,
            schema: Arc::new(to_schema),
            seen_by: Some(common),
            rows: vec![(row_id, before, Some(after))],
        });
        Ok(())
    }

    /// The nearest table that both partitions are in; one of them, if the other is in it.
    fn partition_table_above_both(&self, one: &str, other: &str) -> Result<String> {
        let mut over_other = catalog::tables_above(&self.storage, other)?;
        over_other.push(other.to_string());
        let over_one = catalog::tables_above(&self.storage, one)?;
        std::iter::once(one.to_string())
            .chain(over_one)
            .find(|name| over_other.contains(name))
            .ok_or_else(|| Error::internal("a row went to a partition of another table"))
    }

    /// Store rows that waited for a key in their partitions, where they are. They were
    /// checked, and their triggers know them as updated; but the keys are free only now that
    /// all rows of the statement that gave one up are out of the indexes. One that is still
    /// taken is refused.
    pub(crate) fn partition_store_waiting(
        &self,
        waiting: &BTreeMap<String, Vec<WaitingRow>>,
        txn: &storage::Transaction,
    ) -> Result<()> {
        let catalog = self.storage.catalog();
        let view = self.storage.branch_view()?;
        for (partition, rows) in waiting {
            let schema = catalog.get_table_schema(partition)?;
            for (row_id, before, _) in rows {
                match &view {
                    Some(view) => view.delete(Some(txn), partition, *row_id)?,
                    None => self.stage_index_removal(txn, partition, &schema, *row_id, before),
                }
            }
        }
        for (partition, rows) in waiting {
            let schema = catalog.get_table_schema(partition)?;
            let constraints = catalog.load_table_constraints(partition)?;
            let unique_sets = self.storage.art_indexes().unique_column_sets(partition);
            // Those of a table between the partition and the one of the statement.
            let _shared_keys = self.partition_open_direct(partition)?;
            let mut column_keys = Vec::new();
            let mut table_keys = Vec::new();
            for (row_id, before, after) in rows {
                self.enforce_unique_on_update(
                    partition,
                    &schema,
                    &constraints,
                    before,
                    after,
                    &mut column_keys,
                    &mut table_keys,
                    &unique_sets,
                    Some(txn),
                )?;
                match &view {
                    Some(view) => view.put(Some(txn), partition, *row_id, after)?,
                    None => {
                        self.stage_new_row(txn, partition, &schema, *row_id, after)?;
                        self.storage.row_cache().invalidate(partition, *row_id);
                    }
                }
            }
            self.apply_fk_parent_updates(txn, partition, &schema, rows)?;
        }
        Ok(())
    }

    /// Row `found` of `partition` is about to be stored with the values the statement gave
    /// it. Refuse that when a trigger of the statement has changed the row since: its change
    /// would be lost.
    pub(crate) fn partition_refuse_changed_by_trigger(
        &self,
        partition: &str,
        schema: &Schema,
        found: &Tuple,
        txn: &storage::Transaction,
    ) -> Result<()> {
        let Some(row_id) = found.row_id else {
            return Ok(());
        };
        let branch = self.storage.active_branch();
        let now = crate::fk_update::row_at(&self.storage, txn, branch.as_deref(), partition, schema, row_id)?;
        // As they are stored: a NaN is not equal to itself.
        let stored = |values: &[Value]| bincode::serialize(values).map_err(|e| Error::storage(e.to_string()));
        if let Some(now) = now {
            if now.values == found.values || stored(&now.values)? == stored(&found.values)? {
                return Ok(());
            }
        }
        Err(Error::sql_state(
            "27000",
            "tuple to be updated was already modified by an operation triggered by the current command",
        ))
    }

    /// Refuse a NULL in the primary key of a row of `table` that goes to another partition:
    /// stored there like a new row, it would be given a number.
    pub(crate) fn partition_refuse_null_key(table: &str, schema: &Schema, values: &[Value]) -> Result<()> {
        for (column, value) in schema.columns.iter().zip(values) {
            if column.primary_key && matches!(value, Value::Null) {
                return Err(Error::constraint_violation(format!(
                    "null value in column \"{}\" of relation \"{}\" {}",
                    column.name,
                    table.rsplit('.').next().unwrap_or(table),
                    crate::error::NOT_NULL_VIOLATION_MARKER
                )));
            }
        }
        Ok(())
    }

    /// An UPDATE or DELETE is about to read partitions of `table`, one after the other.
    pub(crate) fn partition_moves_before(&self, table: &str) -> Result<MovesSeen> {
        /// How often to look, one millisecond apart, for the end of a commit that moves rows.
        const LOOKS: u32 = 200;
        let level = self.storage.branch_view()?.map(|view| view.branch_id());
        let top = catalog::top_of(&self.storage, table)?;
        for look in 0..LOOKS {
            if look > 0 {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            if let Some(done) = self.storage.row_locks().landed(level, &top) {
                return Ok(MovesSeen { level, top, done });
            }
        }
        Err(Error::rows_moved_meanwhile(&top))
    }

    /// It has read them all. A row that another transaction moved meanwhile may have been in
    /// none of them when it was read: the statement has to run again.
    pub(crate) fn partition_moves_after(&self, seen: &MovesSeen) -> Result<()> {
        if self.storage.row_locks().landed(seen.level, &seen.top) == Some(seen.done) {
            return Ok(());
        }
        Err(Error::rows_moved_meanwhile(&seen.top))
    }
}
