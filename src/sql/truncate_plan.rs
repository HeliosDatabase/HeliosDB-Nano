//! Multi-table TRUNCATE planning and dependency resolution (`CASCADE` / `RESTRICT` / `RESTART IDENTITY`).

use crate::sql::LogicalExpr;
use crate::storage::{StorageEngine, Transaction};
use crate::{Error, Result};
use std::collections::HashSet;

/// Resolve the full ordered set of tables to truncate, enforcing foreign-key
/// `RESTRICT` or expanding `CASCADE` across referencing tables.
pub fn expand_truncate_targets(storage: &StorageEngine, requested: &[String], cascade: bool) -> Result<Vec<String>> {
    let catalog = storage.catalog();
    let mut ordered: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for name in requested {
        // Ensure every explicitly named table exists before modifying anything.
        let _ = catalog
            .get_table_schema(name)
            .map_err(|_| Error::query_execution(format!("Table '{}' does not exist", name)))?;
        if seen.insert(name.clone()) {
            ordered.push(name.clone());
        }
    }

    if cascade {
        let mut cursor = 0usize;
        while let Some(table) = ordered.get(cursor).cloned() {
            cursor += 1;
            for fk in catalog.get_referencing_fks(&table)? {
                if fk.table_name != table && seen.insert(fk.table_name.clone()) {
                    ordered.push(fk.table_name);
                }
            }
        }
    } else {
        for table in &ordered {
            for fk in catalog.get_referencing_fks(table)? {
                if fk.table_name != *table && !seen.contains(&fk.table_name) {
                    return Err(Error::query_execution(format!(
                        "cannot truncate a table referenced in a foreign key constraint: table \"{}\" references \"{}\"",
                        fk.table_name, table
                    )));
                }
            }
        }
    }

    Ok(ordered)
}

/// Start the generated keys of `table_name` and the sequences its defaults draw from
/// over (`TRUNCATE … RESTART IDENTITY`), with `txn` when there is one: a rollback
/// brings them back. The caller holds the table exclusively and has truncated it.
///
/// On a branch the generated keys start over there alone. A named sequence belongs to
/// all branches, so it starts over for all of them, as with `setval`.
pub fn restart_table_identities(storage: &StorageEngine, txn: Option<&Transaction>, table_name: &str) -> Result<()> {
    let catalog = storage.catalog();
    let schema = catalog.get_table_schema(table_name)?;

    let has_identity = !catalog.list_identity_columns(table_name)?.is_empty()
        || schema
            .columns
            .iter()
            .any(|c| c.primary_key && crate::is_identity_pk_type(&c.data_type));
    if has_identity {
        storage.restart_generated_keys(txn, table_name)?;
    }
    for sequence in default_sequences(&schema) {
        match txn {
            Some(txn) => crate::sql::sequences::restart_with_transaction(storage, txn, &sequence)?,
            None => crate::sql::sequences::restart_at_once(storage, &sequence)?,
        }
    }
    Ok(())
}

/// The sequences the columns' defaults call `nextval` on, by the name they give.
fn default_sequences(schema: &crate::Schema) -> Vec<String> {
    schema
        .columns
        .iter()
        .filter_map(|column| serde_json::from_str::<LogicalExpr>(column.default_expr.as_ref()?).ok())
        .filter_map(|default| extract_nextval_sequence(&default))
        .collect()
}

fn extract_nextval_sequence(expr: &LogicalExpr) -> Option<String> {
    match expr {
        LogicalExpr::ScalarFunction { fun, args } if fun.eq_ignore_ascii_case("nextval") => {
            if let Some(LogicalExpr::Literal(crate::Value::String(name))) = args.first() {
                return Some(name.clone());
            }
            None
        }
        LogicalExpr::Cast { expr: inner, .. } => extract_nextval_sequence(inner),
        _ => None,
    }
}
