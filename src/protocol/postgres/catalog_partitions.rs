//! What `psql`'s `\d` asks `pg_inherits` and `pg_get_partkeydef` about partitions.
//!
//! `\d` on a partitioned table lists its partitions, and on a partition names
//! the table it belongs to and its bound, with two queries that cast OIDs to
//! `regclass`. They are answered here from the partition catalog, in the shape
//! psql reads; every other query on `pg_inherits` goes to the planner-backed
//! system view.

use super::catalog::PgCatalog;
use crate::storage::partition_catalog;
use crate::{Column, DataType, Result, Schema, Tuple, Value};

/// Resolve the table named by a quoted `pg_class.oid` after `marker` in `query`.
fn table_for_oid_after(storage: &crate::storage::StorageEngine, query: &str, marker: &str) -> Option<String> {
    let start = query.find(marker)?;
    let after = query.get(start + marker.len()..)?;
    let end = after.find('\'')?;
    let oid: i64 = after.get(..end)?.trim().parse().ok()?;
    crate::sql::phase3::system_views::pg_table_name_for_oid(storage, oid)
}

fn display(name: &str) -> String {
    name.to_string()
}

impl PgCatalog {
    /// The answer to one of psql's two partition queries, or `None` when
    /// `query_lower` (lower-cased, literals kept) is not one of them.
    pub(super) fn psql_partition_query(&self, query_lower: &str) -> Result<Option<(Schema, Vec<Tuple>)>> {
        let Some(db) = self.database.as_ref() else {
            return Ok(None);
        };
        let storage = &db.storage;
        let detach_pending = query_lower.contains("inhdetachpending");

        // The partition key of a partitioned table:
        //   SELECT pg_catalog.pg_get_partkeydef('<oid>'::pg_catalog.oid);
        if query_lower.contains("pg_get_partkeydef('") && !query_lower.contains(" from ") {
            let key = match table_for_oid_after(storage, query_lower, "pg_get_partkeydef('") {
                Some(table) => partition_catalog::partitioned_table(storage, &table)?.map(|t| t.key.definition()),
                None => None,
            };
            let columns = vec![Column::new("pg_get_partkeydef", DataType::Text)];
            let value = key.map_or(Value::Null, Value::String);
            return Ok(Some((Schema::new(columns), vec![Tuple::new(vec![value])])));
        }

        // The partitions of a partitioned table:
        //   SELECT c.oid::pg_catalog.regclass, c.relkind, inhdetachpending,
        //          pg_catalog.pg_get_expr(c.relpartbound, c.oid)
        //   FROM pg_catalog.pg_class c, pg_catalog.pg_inherits i
        //   WHERE c.oid = i.inhrelid AND i.inhparent = '<oid>' ORDER BY …
        if query_lower.contains("c.oid = i.inhrelid") && query_lower.contains("i.inhparent = '") {
            let mut columns = vec![
                Column::new("oid", DataType::Text),
                Column::new("relkind", DataType::Char(1)),
            ];
            if detach_pending {
                columns.push(Column::new("inhdetachpending", DataType::Boolean));
            }
            columns.push(Column::new("pg_get_expr", DataType::Text));
            let mut rows = Vec::new();
            let parent = table_for_oid_after(storage, query_lower, "i.inhparent = '");
            if let Some(table) = match parent.as_deref() {
                Some(parent) => partition_catalog::partitioned_table(storage, parent)?,
                None => None,
            } {
                let mut partitions: Vec<_> = table.partitions.iter().collect();
                // psql orders the DEFAULT partition last, the others by name.
                partitions.sort_by(|a, b| {
                    (a.bound.is_default(), a.name.as_str()).cmp(&(b.bound.is_default(), b.name.as_str()))
                });
                for partition in partitions {
                    let kind = if partition_catalog::partitioned_table(storage, &partition.name)?.is_some() {
                        "p"
                    } else {
                        "r"
                    };
                    let mut values = vec![Value::String(display(&partition.name)), Value::String(kind.into())];
                    if detach_pending {
                        values.push(Value::Boolean(partition.detach_pending));
                    }
                    values.push(Value::String(partition.bound.to_sql()));
                    rows.push(Tuple::new(values));
                }
            }
            return Ok(Some((Schema::new(columns), rows)));
        }

        // The partitioned table of a partition, and its bound:
        //   SELECT inhparent::pg_catalog.regclass,
        //          pg_catalog.pg_get_expr(c.relpartbound, c.oid), inhdetachpending [, …]
        //   FROM pg_catalog.pg_class c JOIN pg_catalog.pg_inherits i ON c.oid = inhrelid
        //   WHERE c.oid = '<oid>';
        if query_lower.contains("inhparent::pg_catalog.regclass") && query_lower.contains("c.oid = '") {
            let with_constraint = query_lower.contains("pg_get_partition_constraintdef");
            let mut columns = vec![
                Column::new("inhparent", DataType::Text),
                Column::new("pg_get_expr", DataType::Text),
            ];
            if detach_pending {
                columns.push(Column::new("inhdetachpending", DataType::Boolean));
            }
            if with_constraint {
                columns.push(Column::new("pg_get_partition_constraintdef", DataType::Text));
            }
            let mut rows = Vec::new();
            if let Some(child) = table_for_oid_after(storage, query_lower, "c.oid = '") {
                if let Some(parent) = partition_catalog::parent_of(storage, &child)? {
                    let bound = partition_catalog::bound_text(storage, &child)?.unwrap_or_default();
                    let mut values = vec![Value::String(display(&parent)), Value::String(bound)];
                    if detach_pending {
                        let pending = partition_catalog::detach_pending_ts(storage, &child)?.is_some();
                        values.push(Value::Boolean(pending));
                    }
                    if with_constraint {
                        let constraint_def = crate::sql::partition::format_partition_constraintdef(storage, &child)?;
                        values.push(constraint_def.map_or(Value::Null, Value::String));
                    }
                    rows.push(Tuple::new(values));
                }
            }
            return Ok(Some((Schema::new(columns), rows)));
        }
        Ok(None)
    }
}
