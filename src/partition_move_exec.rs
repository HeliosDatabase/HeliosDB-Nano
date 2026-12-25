//! Rows that a statement on a partitioned table takes out of one partition and stores in
//! another one, and the foreign keys that name such a partition instead of the table.
//!
//! A foreign key to the partitioned table sees the row updated. One that references the
//! partition the row leaves (or a table between it and the one the statement names) sees
//! it gone. PostgreSQL refuses that or runs the key's `ON DELETE` action; here the
//! statement fails while a row references the one that left, whatever the action.
//!
//! Some rows move although nobody changed them: to the vector cluster that is nearest now,
//! or after the parent row that places them ([`EmbeddedDatabase::relocate_row`]).

use std::cell::{Cell, RefCell};

use crate::partition_keys_exec::routing_for;
use crate::privileges::access;
use crate::rls::rewrite::{RlsPartitionScope, RlsPartitionScopeGuard};
use crate::storage::partition_catalog as catalog;
use crate::{
    sql, storage, EmbeddedDatabase, Error, FkValidationMode, FkValidationSource, Result, Schema, Tuple, Value,
};

thread_local! {
    static LEFT: RefCell<Vec<LeftRow>> = const { RefCell::new(Vec::new()) };
    /// See [`Landing`].
    static LANDED: RefCell<Option<(String, u64)>> = const { RefCell::new(None) };
    static LANDING: Cell<bool> = const { Cell::new(false) };
}

/// While it lives, one row goes to another partition because of a foreign key's action:
/// where it is stored is remembered, and its own foreign keys are checked when all actions
/// of the statement are done (two of them may change it).
#[must_use]
pub struct Landing(bool);

impl Landing {
    pub(crate) fn watch() -> Self {
        LANDED.with(|landed| landed.borrow_mut().take());
        Self(LANDING.replace(true))
    }

    /// The partition the row is in now, and its number there.
    pub(crate) fn place(&self) -> Option<(String, u64)> {
        LANDED.with(|landed| landed.borrow_mut().take())
    }
}

impl Drop for Landing {
    fn drop(&mut self) {
        LANDING.set(self.0);
    }
}

/// Does a row land for a foreign key's action ([`Landing`])?
pub fn is_landing() -> bool {
    LANDING.get()
}

/// The row that lands ([`is_landing`]) was stored in `partition`.
#[cold]
pub fn note_landed(partition: &str, row_id: u64) {
    LANDED.with(|landed| *landed.borrow_mut() = Some((partition.to_string(), row_id)));
}

pub type SetAsideForUserCode = (
    crate::user_code::SetAside<Option<(String, u64)>>,
    crate::user_code::CellSetAside<bool>,
);

/// Rows that a routine stores are not the one that lands ([`crate::user_code`]).
pub fn set_aside_for_user_code() -> SetAsideForUserCode {
    (
        crate::user_code::SetAside::of(&LANDED),
        crate::user_code::CellSetAside::of(&LANDING),
    )
}

/// While it lives, the engine writes to `table` because the user changed another table:
/// as for every action of a foreign key, neither privileges nor policies are asked.
#[must_use]
pub struct ForForeignKey {
    _principal: access::ActingAs,
    _policies: RlsPartitionScopeGuard,
}

impl ForForeignKey {
    pub(crate) fn acts_on(table: &str) -> Self {
        Self {
            _principal: access::act_as(access::Principal::Unrestricted),
            _policies: RlsPartitionScopeGuard::enter(RlsPartitionScope {
                policy_table: table.to_string(),
                command_override: None,
                skip_using: true,
                skip_with_check: true,
            }),
        }
    }
}

#[derive(Clone)]
struct LeftRow {
    foreign_key: sql::ForeignKeyConstraint,
    /// The referenced columns of the row that left.
    values: Vec<Value>,
}

/// While it lives, the rows a move takes out of their partitions are remembered as far as
/// a foreign key may miss them ([`EmbeddedDatabase::partition_note_left_rows`]).
#[must_use]
pub struct LeftRows(usize);

impl LeftRows {
    pub(crate) fn watch() -> Self {
        Self(LEFT.with(|left| left.borrow().len()))
    }
}

impl Drop for LeftRows {
    fn drop(&mut self) {
        LEFT.with(|left| left.borrow_mut().truncate(self.0));
    }
}

/// The values of `row`, which reads as `from` says, in the column order of `to`.
pub fn in_columns_of(from: &Schema, to: &Schema, row: &Tuple) -> Result<Vec<Value>> {
    let same = from.columns.len() == to.columns.len()
        && from
            .columns
            .iter()
            .zip(&to.columns)
            .all(|(a, b)| a.name == b.name && a.data_type == b.data_type);
    if same {
        return Ok(row.values.clone());
    }
    to.columns
        .iter()
        .map(|column| {
            let at = from
                .get_column_index(&column.name)
                .filter(|at| from.columns.get(*at).is_some_and(|c| c.data_type == column.data_type));
            at.and_then(|at| row.values.get(at)).cloned().ok_or_else(|| {
                Error::internal(format!(
                    "two partitions of one table have different columns: \"{}\"",
                    column.name
                ))
            })
        })
        .collect()
}

fn still_referenced(fk: &sql::ForeignKeyConstraint) -> Error {
    Error::constraint_violation(format!(
        "Foreign key constraint '{}' violated: cannot move row out of partition '{}' - referenced by '{}', which names \
         the partition and not the partitioned table",
        fk.name, fk.references_table, fk.table_name
    ))
}

impl EmbeddedDatabase {
    /// Store `row` of partition `from` in partition `to` of the same table. It is the same
    /// row with the same values: no trigger fires, no policy or privilege is asked, no
    /// foreign key acts. The caller has locked it, and the keys it shares with other
    /// partitions. Its number in `to`.
    pub(crate) fn relocate_row(
        &self,
        txn: &storage::Transaction,
        view: Option<&storage::BranchView<'_>>,
        (from, from_schema): (&str, &Schema),
        (to, to_schema): (&str, &Schema),
        row: &Tuple,
    ) -> Result<u64> {
        let old_id = row
            .row_id
            .ok_or_else(|| Error::internal("a stored row has no row id"))?;
        let moved = Tuple::new(in_columns_of(from_schema, to_schema, row)?);
        self.take_row_out(txn, view, from, from_schema, old_id, row)?;
        let new_id = self.storage.next_row_id_volatile(to);
        self.storage.stage_row_counter_in_transaction(to, new_id, txn)?;
        match view {
            Some(view) => view.insert_checked(Some(txn), to, to_schema, new_id, &moved)?,
            None => self.stage_new_row(txn, to, to_schema, new_id, &moved)?,
        }
        Ok(new_id)
    }

    /// Stage the removal of a row that is stored again elsewhere, on main or a branch.
    pub(crate) fn take_row_out(
        &self,
        txn: &storage::Transaction,
        view: Option<&storage::BranchView<'_>>,
        table: &str,
        schema: &Schema,
        row_id: u64,
        row: &Tuple,
    ) -> Result<()> {
        match view {
            Some(view) => view.delete(Some(txn), table, row_id),
            None => self.stage_row_removal(txn, table, schema, row_id, row),
        }
    }

    /// A move takes `rows` out of partition `leaf` on behalf of a statement on `top`, or on
    /// the table whose statement is running when that is `None`. The foreign keys that name
    /// `leaf` or a table below `top` see them gone.
    pub(crate) fn partition_note_left_rows<'r>(
        &self,
        leaf: &str,
        top: Option<&str>,
        schema: &Schema,
        rows: impl Iterator<Item = &'r Tuple> + Clone,
    ) -> Result<()> {
        if self.session_fk_mode() == FkValidationMode::Off
            || *self.fk_validation_source.read() == FkValidationSource::Proxy
        {
            return Ok(());
        }
        let mut at = Some(leaf.to_string());
        while let Some(name) = at {
            if top.map_or_else(|| routing_for(&name), |top| name == top) {
                break;
            }
            for foreign_key in self.storage.catalog().get_referencing_fks(&name)? {
                if foreign_key.enforcement != sql::ConstraintEnforcement::Immediate {
                    continue;
                }
                let slots: Option<Vec<usize>> = foreign_key
                    .references_columns
                    .iter()
                    .map(|column| schema.get_column_index(column))
                    .collect();
                let Some(slots) = slots else {
                    continue;
                };
                for row in rows.clone() {
                    let values: Vec<Value> = slots.iter().filter_map(|at| row.values.get(*at).cloned()).collect();
                    if values.len() == slots.len() && !values.iter().any(|v| matches!(v, Value::Null)) {
                        LEFT.with(|left| {
                            left.borrow_mut().push(LeftRow {
                                foreign_key: foreign_key.clone(),
                                values,
                            });
                        });
                    }
                }
            }
            at = catalog::parent_of(&self.storage, &name)?;
        }
        Ok(())
    }

    /// The rows are stored again, and no foreign key has acted yet. Refuse the statement when
    /// a row references one that `watched` saw leave, by a key with an `ON DELETE` action: it
    /// has to act on that row, though another one may have the referenced key by now, or get
    /// it with rows that reference it.
    pub(crate) fn partition_check_left_rows_first(
        &self,
        watched: &LeftRows,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let left: Vec<LeftRow> = LEFT.with(|left| {
            let left = left.borrow();
            let since = left.iter().skip(watched.0);
            since
                .filter(|row| row.foreign_key.on_delete != sql::ReferentialAction::NoAction)
                .cloned()
                .collect()
        });
        for LeftRow { foreign_key, values } in left {
            if self.check_referencing_rows_exist(&foreign_key.table_name, &foreign_key.columns, &values, txn)? {
                return Err(still_referenced(&foreign_key));
            }
        }
        Ok(())
    }

    /// The rows are stored again. Refuse the statement when one that `watched` saw leave
    /// is still referenced where it no longer is.
    pub(crate) fn partition_check_left_rows(
        &self,
        watched: &LeftRows,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let left = LEFT.with(|left| {
            let mut left = left.borrow_mut();
            let from = watched.0.min(left.len());
            left.split_off(from)
        });
        for LeftRow {
            foreign_key: fk,
            values,
        } in left
        {
            // It came back, or is in another partition under the table the key names.
            if self.check_referencing_rows_exist(&fk.references_table, &fk.references_columns, &values, txn)? {
                continue;
            }
            if self.check_referencing_rows_exist(&fk.table_name, &fk.columns, &values, txn)? {
                return Err(still_referenced(&fk));
            }
        }
        Ok(())
    }
}
