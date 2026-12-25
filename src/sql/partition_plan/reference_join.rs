//! Joins on the foreign key of a `PARTITION BY REFERENCE` table.
//!
//! Such a table has one partition for each partition of the table it refers to,
//! and a row is in the partition that mirrors the one its referenced row is in.
//! So a join that needs a match, and reads only some partitions of the referenced
//! table, needs only their mirrors on the other side.

use std::collections::HashSet;

use super::leaf_expr::{conjuncts, onto_leaf};
use super::{append, append_leaves, as_of_leaf, no_rows, unmarked};
use crate::sql::logical_plan::{BinaryOperator, LogicalExpr, LogicalPlan};
use crate::sql::partition::PartitionBound;
use crate::storage::partition_catalog as catalog;
use crate::storage::StorageEngine;
use crate::Result;

/// A scan, or an append of scans, under projections and conditions.
struct Source<'p> {
    /// The nodes above the scans, top first.
    chain: Vec<&'p LogicalPlan>,
    /// The tables scanned, each with its scan.
    scans: Vec<(&'p str, &'p LogicalPlan)>,
}

impl<'p> Source<'p> {
    fn of(plan: &'p LogicalPlan) -> Option<Self> {
        let mut chain = Vec::new();
        let mut node = plan;
        let mut leaves = Vec::new();
        while !append_leaves(node, &mut leaves) {
            leaves.clear();
            chain.push(node);
            node = match node {
                LogicalPlan::Project {
                    input,
                    distinct_on: None,
                    ..
                }
                | LogicalPlan::Filter { input, .. }
                | LogicalPlan::Sort { input, .. } => input,
                _ => return None,
            };
        }
        Some(Self {
            chain,
            scans: leaves.into_iter().map(|leaf| (leaf.table, leaf.plan)).collect(),
        })
    }

    /// Every source of `plan`: itself, or those of the joins it is made of.
    fn all_of(plan: &'p LogicalPlan, out: &mut Vec<Self>) {
        match plan {
            LogicalPlan::Join { left, right, .. } => {
                Self::all_of(left, out);
                Self::all_of(right, out);
            }
            _ => out.extend(Self::of(plan)),
        }
    }

    /// The column of the table `table` that `expr` is, seen from above this
    /// source.
    fn column_of(&self, expr: &LogicalExpr, table: &str) -> Option<String> {
        if !matches!(expr, LogicalExpr::Column { .. }) {
            return None;
        }
        let columns = self.scans.first()?.1.schema();
        match onto_leaf(expr, &self.chain, table, &columns)? {
            LogicalExpr::Column { name, .. } => Some(name),
            _ => None,
        }
    }
}

/// `child`, one side of a join on `on`, without the partitions that cannot hold a
/// match for what `other` reads. `None` when it reads none of those. Only for a
/// side whose rows are in the result as matches alone.
pub(super) fn mirrors_only(
    child: &LogicalPlan,
    other: &LogicalPlan,
    on: &LogicalExpr,
    storage: &StorageEngine,
) -> Result<Option<LogicalPlan>> {
    let Some(source) = Source::of(child) else {
        return Ok(None);
    };
    let Some(first) = source.scans.first() else {
        return Ok(None);
    };
    let Some(table) = catalog::parent_of(storage, first.0)? else {
        return Ok(None);
    };
    let Some(table) = catalog::partitioned_table(storage, &table)? else {
        return Ok(None);
    };
    let Some(spec) = &table.reference_spec else {
        return Ok(None);
    };

    // The source on the other side that reads the table referred to, by the
    // columns the foreign key names.
    let referenced: HashSet<String> = catalog::leaves(storage, &spec.parent_table)?.into_iter().collect();
    let mut others = Vec::new();
    Source::all_of(other, &mut others);
    let conditions = conjuncts(on);
    let joined_on_the_key = |parent: &Source<'_>| {
        spec.fk_columns.len() == spec.ref_columns.len()
            && !spec.fk_columns.is_empty()
            && spec.fk_columns.iter().zip(&spec.ref_columns).all(|(fk, key)| {
                conditions.iter().any(|condition| {
                    let LogicalExpr::BinaryExpr {
                        left,
                        op: BinaryOperator::Eq,
                        right,
                    } = condition
                    else {
                        return false;
                    };
                    // Each operand is a column of one side only, else it is not
                    // clear whose it is.
                    let side = |expr: &LogicalExpr| {
                        (
                            source.column_of(expr, &table.name),
                            parent.column_of(expr, &spec.parent_table),
                        )
                    };
                    match (side(left), side(right)) {
                        ((Some(a), None), (None, Some(b))) | ((None, Some(b)), (Some(a), None)) => {
                            a.eq_ignore_ascii_case(fk) && b.eq_ignore_ascii_case(key)
                        }
                        _ => false,
                    }
                })
            })
    };
    let Some(parent) = others.iter().find(|parent| {
        !parent.scans.is_empty()
            && parent.scans.iter().all(|(name, _)| referenced.contains(*name))
            && joined_on_the_key(parent)
    }) else {
        return Ok(None);
    };
    // A row and the one it references are in partitions that belong together at every
    // moment, not one of them now and the other then.
    let now = |source: &Source<'_>| source.scans.iter().all(|(_, scan)| as_of_leaf(scan).is_none());
    if !now(&source) || !now(parent) {
        return Ok(None);
    }

    let read: HashSet<&str> = parent.scans.iter().map(|(name, _)| *name).collect();
    let can_match = |name: &str| match table.partition(name).map(|p| &p.bound) {
        Some(PartitionBound::Reference { parent_partition }) => read.contains(parent_partition.as_str()),
        // Not a mirror (rows from before the table was partitioned).
        _ => true,
    };
    let kept: Vec<LogicalPlan> = source
        .scans
        .iter()
        .filter(|(name, _)| can_match(name))
        .map(|(_, scan)| unmarked((*scan).clone()))
        .collect();
    if kept.len() == source.scans.len() {
        return Ok(None);
    }
    let base = append(kept).unwrap_or_else(|| no_rows(unmarked(first.1.clone())));
    Ok(Some(source.chain.iter().rev().fold(base, |input, node| match node {
        LogicalPlan::Project {
            exprs,
            aliases,
            distinct,
            distinct_on,
            source_alias,
            ..
        } => LogicalPlan::Project {
            input: Box::new(input),
            exprs: exprs.clone(),
            aliases: aliases.clone(),
            distinct: *distinct,
            distinct_on: distinct_on.clone(),
            source_alias: source_alias.clone(),
        },
        LogicalPlan::Filter { predicate, .. } => LogicalPlan::Filter {
            input: Box::new(input),
            predicate: predicate.clone(),
        },
        LogicalPlan::Sort { exprs, asc, .. } => LogicalPlan::Sort {
            input: Box::new(input),
            exprs: exprs.clone(),
            asc: asc.clone(),
        },
        _ => input,
    })))
}
