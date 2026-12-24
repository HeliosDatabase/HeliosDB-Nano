//! Multi-table TRUNCATE planning and dependency resolution (`CASCADE` / `RESTRICT` / `RESTART IDENTITY`).

use crate::sql::LogicalExpr;
use crate::storage::StorageEngine;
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

    // Expand every requested partitioned table recursively into all its partitions
    // for both CASCADE and non-CASCADE TRUNCATE (matching PostgreSQL).
    let mut part_cursor = 0usize;
    while let Some(table) = ordered.get(part_cursor).cloned() {
        part_cursor += 1;
        if let Some(pt) = crate::storage::partition_catalog::partitioned_table(storage, &table)? {
            for p in &pt.partitions {
                if seen.insert(p.name.clone()) {
                    ordered.push(p.name.clone());
                }
            }
        }
    }

    if cascade {
        let mut cursor = 0usize;
        while let Some(table) = ordered.get(cursor).cloned() {
            cursor += 1;
            if let Some(pt) = crate::storage::partition_catalog::partitioned_table(storage, &table)? {
                for p in &pt.partitions {
                    if seen.insert(p.name.clone()) {
                        ordered.push(p.name.clone());
                    }
                }
            }
            for fk in catalog.get_referencing_fks_with_ancestors(&table)? {
                if fk.table_name != table && seen.insert(fk.table_name.clone()) {
                    ordered.push(fk.table_name);
                }
            }
        }
    } else {
        for table in &ordered {
            for fk in catalog.get_referencing_fks_with_ancestors(table)? {
                if !seen.contains(&fk.table_name) {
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

/// Reset identity/serial row-id counters and any named sequences referenced in
/// `DEFAULT nextval(...)` for `table_name` (`TRUNCATE ... RESTART IDENTITY`).
pub fn restart_table_identities(storage: &StorageEngine, table_name: &str) -> Result<()> {
    let catalog = storage.catalog();
    let schema = catalog.get_table_schema(table_name)?;

    let has_identity = !catalog.list_identity_columns(table_name)?.is_empty()
        || schema
            .columns
            .iter()
            .any(|c| c.primary_key && crate::is_identity_pk_type(&c.data_type));
    if has_identity {
        storage.rename_row_counter(table_name, "__hdb_discarded_counter");
        storage.flush_row_counter(table_name)?;
    }

    for col in &schema.columns {
        let Some(ref json) = col.default_expr else {
            continue;
        };
        let Ok(expr) = serde_json::from_str::<LogicalExpr>(json) else {
            continue;
        };
        if let Some(seq_name) = extract_nextval_sequence(&expr) {
            if let Ok(Some(meta)) = catalog.get_sequence(&seq_name) {
                let _ = crate::sql::sequences::try_setval(&seq_name, meta.start_value, false);
            }
        }
    }

    Ok(())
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
