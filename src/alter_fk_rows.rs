//! `ALTER TABLE … ADD [CONSTRAINT n] FOREIGN KEY`: the rows the table already holds
//! are validated against the referenced table before the constraint is recorded.
//!
//! A row with NULL in any referencing column is exempt (MATCH SIMPLE, as on the
//! write path). Every other row must find its key in the referenced table, or the
//! statement is refused (23503) and nothing is written.
//!
//! Schema statements are not transactional: the constraint stays when the
//! statement's transaction rolls back. So inside a transaction the two kinds of
//! row are judged differently:
//!
//! * a COMMITTED row of the table must be satisfied by a referenced row that is
//!   committed and that the transaction has not removed: whichever way the
//!   transaction ends, the row and its parent are both there;
//! * a row the transaction INSERTED exists only if it commits, so a referenced
//!   row the transaction sees (committed, or inserted by it) satisfies it.

use std::collections::HashSet;

use super::AlterStatement;
use crate::storage::ArtIndexManager;
use crate::{sql, EmbeddedDatabase, Error, FkValidationMode, FkValidationSource, Result, Schema, Tuple, Value};

/// The referenced keys a row of the table may point at.
enum ParentKeys {
    /// Asked of the referenced table, row by row (its key index when it has one).
    Probe,
    /// Read once: the keys of the committed referenced rows, and of the rows the
    /// statement's transaction sees.
    Sets {
        schema: Schema,
        committed: HashSet<Vec<u8>>,
        in_transaction: HashSet<Vec<u8>>,
    },
}

/// The values of `columns` in `row`, or `None` when one is NULL or absent.
fn key_values(schema: &Schema, columns: &[String], row: &Tuple) -> Option<Vec<Value>> {
    let mut values = Vec::with_capacity(columns.len());
    for column in columns {
        let position = schema
            .columns
            .iter()
            .position(|c| c.name == *column)
            .or_else(|| schema.columns.iter().position(|c| c.name.eq_ignore_ascii_case(column)))?;
        match row.values.get(position) {
            None | Some(Value::Null) => return None,
            Some(value) => values.push(value.clone()),
        }
    }
    Some(values)
}

fn key_set(schema: &Schema, columns: &[String], rows: &[Tuple]) -> HashSet<Vec<u8>> {
    rows.iter()
        .filter_map(|row| key_values(schema, columns, row))
        .map(|values| ArtIndexManager::encode_key(&values))
        .collect()
}

impl EmbeddedDatabase {
    /// Validate the rows of the statement's table against `fk`, about to be added
    /// (see the module docs). `fk.references_columns` is resolved.
    pub(super) fn alter_validate_foreign_key_rows(
        &self,
        st: &AlterStatement<'_>,
        fk: &sql::ForeignKeyConstraint,
    ) -> Result<()> {
        let mode = *self.fk_validation_mode.read();
        if fk.enforcement == sql::ConstraintEnforcement::NotEnforced
            || mode == FkValidationMode::Off
            || *self.fk_validation_source.read() == FkValidationSource::Proxy
        {
            return Ok(());
        }
        let committed_rows = self.alter_current_rows(st)?;
        let inserted_rows = self.alter_own_inserted_rows(st)?;
        if committed_rows.is_empty() && inserted_rows.is_empty() {
            return Ok(());
        }
        let parent = fk.references_table.as_str();
        let parent_keys = if parent == st.table {
            // A self-reference: the referenced rows are the table's own, as the
            // statement has them.
            let committed = key_set(&st.schema, &fk.references_columns, &committed_rows);
            let mut in_transaction = committed.clone();
            in_transaction.extend(key_set(&st.schema, &fk.references_columns, &inserted_rows));
            ParentKeys::Sets {
                schema: st.schema.clone(),
                committed,
                in_transaction,
            }
        } else {
            let staged_parent = st.txn.filter(|txn| txn.has_staged_changes(parent));
            let has_key_index = match fk.references_columns.as_slice() {
                [column] => self.storage.art_indexes().find_column_index(parent, column).is_some(),
                _ => false,
            };
            if has_key_index && staged_parent.is_none() {
                ParentKeys::Probe
            } else {
                // The transaction has changed the referenced table (its key index
                // then holds the transaction's rows with the committed ones), or
                // no index answers for the key: both views are read from the rows,
                // once.
                let schema = self.storage.catalog().get_table_schema(parent)?;
                let committed_parents = self.storage.scan_table(parent)?;
                let committed = key_set(&schema, &fk.references_columns, &committed_parents);
                let in_transaction = match staged_parent {
                    Some(txn) => {
                        let shape = self.storage.row_shape(parent, schema.columns.len())?;
                        let seen = txn.merge_with_write_set_shaped(parent, committed_parents, &shape)?;
                        key_set(&schema, &fk.references_columns, &seen)
                    }
                    None => committed.clone(),
                };
                ParentKeys::Sets {
                    schema,
                    committed,
                    in_transaction,
                }
            }
        };

        let rows = committed_rows
            .iter()
            .map(|row| (row, true))
            .chain(inserted_rows.iter().map(|row| (row, false)));
        for (row, is_committed) in rows {
            let Some(values) = key_values(&st.schema, &fk.columns, row) else {
                continue;
            };
            let satisfied = match &parent_keys {
                ParentKeys::Probe => {
                    self.check_referencing_rows_exist(parent, &fk.references_columns, &values, st.txn)?
                }
                ParentKeys::Sets {
                    schema,
                    committed,
                    in_transaction,
                } => {
                    let probe = Self::coerce_fk_probe_values(schema, &fk.references_columns, &values);
                    let key = ArtIndexManager::encode_key(&probe);
                    in_transaction.contains(&key) && (!is_committed || committed.contains(&key))
                }
            };
            if satisfied {
                continue;
            }
            if mode == FkValidationMode::Audit || fk.enforcement == sql::ConstraintEnforcement::LockFree {
                self.record_fk_violation(fk, &values)?;
                continue;
            }
            let shown: Vec<String> = values.iter().map(ToString::to_string).collect();
            return Err(Error::constraint_violation(format!(
                "Foreign key constraint '{}' violated: a row of '{}' references non-existent {}({}) = ({}); the \
                 constraint was not added",
                fk.name,
                st.table,
                parent,
                fk.references_columns.join(", "),
                shown.join(", "),
            )));
        }
        Ok(())
    }
}
