//! Multi-table TRUNCATE planning and dependency resolution (`CASCADE` / `RESTRICT` / `RESTART IDENTITY`).

use crate::sql::constraints::ForeignKeyConstraint;
use crate::sql::LogicalExpr;
use crate::storage::{partition_catalog, StorageEngine, Transaction};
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
        add_partitions(storage, &table, &mut ordered, &mut seen)?;
    }

    if cascade {
        let mut cursor = 0usize;
        while let Some(table) = ordered.get(cursor).cloned() {
            cursor += 1;
            add_partitions(storage, &table, &mut ordered, &mut seen)?;
            for fk in catalog.get_referencing_fks_with_ancestors(&table)? {
                if fk.table_name == table
                    || seen.contains(&fk.table_name)
                    || emptied_along(storage, &table, &fk, &seen)?
                {
                    continue;
                }
                seen.insert(fk.table_name.clone());
                ordered.push(fk.table_name);
            }
        }
    } else {
        for table in &ordered {
            for fk in catalog.get_referencing_fks_with_ancestors(table)? {
                if !seen.contains(&fk.table_name) && !emptied_along(storage, table, &fk, &seen)? {
                    return Err(Error::query_execution(format!(
                        "cannot truncate a table referenced in a foreign key constraint: table \"{}\" references \"{}\"",
                        fk.table_name, table
                    )));
                }
            }
        }
    }

    may_empty(storage, requested, &ordered)?;
    Ok(ordered)
}

/// The rights on the tables a TRUNCATE names were checked with the statement, and hold for
/// their partitions. A table that is emptied because it refers to one of them (`CASCADE`,
/// `PARTITION BY REFERENCE`) needs the right as well.
fn may_empty(storage: &StorageEngine, requested: &[String], targets: &[String]) -> Result<()> {
    let Some(gate) = crate::privileges::gate::Gate::current(storage)? else {
        return Ok(());
    };
    if gate.is_superuser() {
        return Ok(());
    }
    let table_wide = crate::privileges::gate::RequiredColumns::TableWide;
    for target in targets {
        let mut names = vec![target.clone()];
        names.extend(partition_catalog::tables_above(storage, target)?);
        let granted = names
            .iter()
            .any(|name| requested.contains(name) || gate.relation_privilege(name, "TRUNCATE", &table_wide));
        if !granted {
            gate.require_relation(names.last().unwrap_or(target), "TRUNCATE", &table_wide)?;
        }
    }
    Ok(())
}

/// Add the partitions of `table`, and the partitions of REFERENCE tables that mirror it:
/// they are emptied with it.
fn add_partitions(
    storage: &StorageEngine,
    table: &str,
    ordered: &mut Vec<String>,
    seen: &mut HashSet<String>,
) -> Result<()> {
    let mut along = partition_catalog::mirrors_of(storage, table)?;
    if let Some(partitioned) = partition_catalog::partitioned_table(storage, table)? {
        along.extend(partitioned.partitions.iter().map(|p| p.name.clone()));
    }
    along.retain(|name| seen.insert(name.clone()));
    ordered.append(&mut along);
    Ok(())
}

/// Are the rows that `fk` lets reference the partition `table` emptied with it? They are
/// when their table is `PARTITION BY REFERENCE (fk)`, or a partition of such a table: only
/// the mirrors of the partition hold such rows.
fn emptied_along(
    storage: &StorageEngine,
    table: &str,
    fk: &ForeignKeyConstraint,
    emptied: &HashSet<String>,
) -> Result<bool> {
    if partition_catalog::parent_of(storage, table)?.is_none() {
        return Ok(false);
    }
    let holder = partition_catalog::parent_of(storage, &fk.table_name)?.unwrap_or_else(|| fk.table_name.clone());
    let Some(child) = partition_catalog::partitioned_table(storage, &holder)? else {
        return Ok(false);
    };
    if child.reference_spec.as_ref().is_none_or(|spec| spec.fk_name != fk.name) {
        return Ok(false);
    }
    let leaves = partition_catalog::leaves(storage, table)?;
    let mut mirrors = leaves
        .iter()
        .filter_map(|leaf| child.partitions.get(child.mirror_of(leaf)?));
    Ok(mirrors.all(|mirror| emptied.contains(&mirror.name)))
}

/// Reset identity/serial row-id counters and any named sequences referenced in
/// `DEFAULT nextval(...)` for `table_name` (`TRUNCATE ... RESTART IDENTITY`).

/// Start the generated keys of `table_name` and the sequences its defaults draw from
/// over (`TRUNCATE … RESTART IDENTITY`). The caller holds the table exclusively and has
/// truncated it.
///
/// The generated keys start over with `txn` when there is one, so a rollback brings the
/// old numbering back, and only on the branch the statement runs on. A named sequence
/// is not transactional and belongs to all branches: it starts over at once and for
/// good, as with `setval`, and a rollback leaves it so.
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
