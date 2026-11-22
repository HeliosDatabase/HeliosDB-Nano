//! Reads through a partitioned table: the plan of a scan of the table (one
//! scan per partition that holds rows, appended), and the pass that removes
//! the partitions a predicate on the partition key excludes.
//!
//! The planner replaces a reference to a partitioned table by
//! [`parent_scan`]. [`prune_plan`] runs when a plan is executed, with the
//! statement's parameters bound, so `WHERE k = $1` prunes like `WHERE k = 5`;
//! `EXPLAIN` shows the plan after it.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

use super::logical_plan::{AsOfClause, LogicalExpr, LogicalPlan};
use super::partition::{prune, PartitionBound, RelationNames};
use crate::storage::partition_catalog as catalog;
use crate::storage::StorageEngine;
use crate::{Result, Value};

thread_local! {
    static LAST_PRUNING: Cell<Option<(usize, usize)>> = const { Cell::new(None) };
}

/// `(partitions of the table, partitions scanned)` of the last scan of a
/// partitioned table that this thread executed (or explained); `None` when
/// none ran since [`reset_last_pruning`]. A measurement aid for tests and
/// diagnostics.
pub fn last_pruning() -> Option<(usize, usize)> {
    LAST_PRUNING.with(Cell::get)
}

/// Forget what [`last_pruning`] remembers.
pub fn reset_last_pruning() {
    LAST_PRUNING.with(|c| c.set(None));
}

/// The plan that reads partitioned table `table_name`: an append (UNION ALL)
/// of one scan per table that holds its rows. `None` when `table_name` is not
/// a partitioned table.
pub(crate) fn parent_scan(
    storage: &StorageEngine,
    table_name: &str,
    as_of: &Option<AsOfClause>,
) -> Result<Option<LogicalPlan>> {
    let Some(table) = catalog::partitioned_table(storage, table_name)? else {
        return Ok(None);
    };
    let mut sources: Vec<String> = Vec::new();
    if table.unrouted_rows {
        sources.push(table.name.clone());
    }
    sources.extend(catalog::leaves(storage, table_name)?);
    let meta = storage.catalog();
    if storage.is_branch_active() {
        // A partition added on main after the branch forked is not a table there.
        sources.retain(|s| meta.table_exists(s).unwrap_or(false));
    }
    if sources.is_empty() {
        // No partition yet: the table's own (empty) storage gives the columns.
        sources.push(table.name.clone());
    }
    let mut plan: Option<LogicalPlan> = None;
    for source in sources {
        let scan = LogicalPlan::Scan {
            schema: Arc::new(meta.get_table_schema(&source)?),
            table_name: source,
            alias: None,
            projection: None,
            as_of: as_of.clone(),
        };
        plan = Some(match plan {
            None => scan,
            Some(left) => LogicalPlan::Union {
                left: Box::new(left),
                right: Box::new(scan),
                all: true,
            },
        });
    }
    Ok(plan)
}

/// `TRUNCATE ONLY t`: refused for a partitioned table, whose rows are all in
/// its partitions (SQLSTATE 42809).
pub(crate) fn refuse_truncate_only(storage: Option<&StorageEngine>, table_name: &str) -> Result<()> {
    let Some(storage) = storage else {
        return Ok(());
    };
    if catalog::partitioned_table(storage, table_name)?.is_some() {
        return Err(super::partition::wrong_object(format!(
            "cannot truncate only a partitioned table: \"{}\". Leave out ONLY, or truncate its partitions",
            table_name.rsplit('.').next().unwrap_or(table_name)
        )));
    }
    Ok(())
}

/// What the nodes above a scan say about its rows.
#[derive(Clone, Default)]
struct Above<'p> {
    predicates: Vec<&'p LogicalExpr>,
    names: Vec<String>,
}

/// One leaf of an append of partition scans.
struct Leaf<'p> {
    plan: &'p LogicalPlan,
    table: &'p str,
    alias: Option<&'p String>,
    predicates: Vec<&'p LogicalExpr>,
}

fn leaf_of(plan: &LogicalPlan) -> Option<Leaf<'_>> {
    match plan {
        LogicalPlan::Scan { table_name, alias, .. } => Some(Leaf {
            plan,
            table: table_name,
            alias: alias.as_ref(),
            predicates: Vec::new(),
        }),
        LogicalPlan::FilteredScan {
            table_name,
            alias,
            predicate,
            ..
        } => Some(Leaf {
            plan,
            table: table_name,
            alias: alias.as_ref(),
            predicates: predicate.iter().collect(),
        }),
        LogicalPlan::Filter { input, predicate } => {
            let mut leaf = leaf_of(input)?;
            leaf.plan = plan;
            leaf.predicates.push(predicate);
            Some(leaf)
        }
        _ => None,
    }
}

/// The leaves of a tree of `UNION ALL` nodes over scans, left to right.
fn append_leaves<'p>(plan: &'p LogicalPlan, out: &mut Vec<Leaf<'p>>) -> bool {
    match plan {
        LogicalPlan::Union { left, right, all: true } => append_leaves(left, out) && append_leaves(right, out),
        other => match leaf_of(other) {
            Some(leaf) => {
                out.push(leaf);
                true
            }
            None => false,
        },
    }
}

/// The partitioned table at the top of the hierarchy `table` belongs to, and
/// the `(partition, partitioned table)` links from `table` up to it.
fn chain_to_root(storage: &StorageEngine, table: &str) -> Result<Option<(String, Vec<(String, String)>)>> {
    let mut links = Vec::new();
    let mut current = table.to_string();
    for _ in 0..64 {
        match catalog::parent_of(storage, &current)? {
            Some(parent) => {
                links.push((current, parent.clone()));
                current = parent;
            }
            None => break,
        }
    }
    if links.is_empty() && catalog::partitioned_table(storage, table)?.is_none() {
        return Ok(None);
    }
    Ok(Some((current, links)))
}

/// Remove from an append of partition scans the partitions its predicates
/// exclude. `None`: `plan` is not such an append, or nothing can be removed.
fn prune_append<'p>(
    plan: &'p LogicalPlan,
    above: &Above<'p>,
    storage: &StorageEngine,
    params: &[Value],
) -> Result<Option<LogicalPlan>> {
    let mut leaves = Vec::new();
    if !append_leaves(plan, &mut leaves) || leaves.is_empty() {
        return Ok(None);
    }
    // Every leaf must belong to one partitioned table: only then do the
    // predicates above the append name its columns.
    let mut root: Option<String> = None;
    let mut chains = Vec::with_capacity(leaves.len());
    for leaf in &leaves {
        let Some((leaf_root, links)) = chain_to_root(storage, leaf.table)? else {
            return Ok(None);
        };
        match &root {
            None => root = Some(leaf_root),
            Some(r) if *r == leaf_root => {}
            Some(_) => return Ok(None),
        }
        chains.push(links);
    }
    let Some(root) = root else {
        return Ok(None);
    };
    if leaves.len() == 1 && chains.first().is_some_and(Vec::is_empty) {
        // A scan of the table's own storage alone.
        return Ok(None);
    }

    let mut verdicts: HashMap<(String, usize), Vec<bool>> = HashMap::new();
    let mut keep = Vec::with_capacity(leaves.len());
    for (index, (leaf, links)) in leaves.iter().zip(chains.iter()).enumerate() {
        let mut predicates = above.predicates.clone();
        predicates.extend(leaf.predicates.iter().copied());
        let mut kept = true;
        if !predicates.is_empty() {
            let mut names = above.names.clone();
            names.push(root.clone());
            names.push(leaf.table.to_string());
            if let Some(alias) = leaf.alias {
                names.push(alias.clone());
            }
            let names = RelationNames::new(names);
            for (child, parent) in links {
                let Some(table) = catalog::partitioned_table(storage, parent)? else {
                    continue;
                };
                // Leaves with predicates of their own are judged one by one.
                let cache_key = (
                    parent.clone(),
                    if leaf.predicates.is_empty() { usize::MAX } else { index },
                );
                let verdict = match verdicts.get(&cache_key) {
                    Some(v) => v.clone(),
                    None => {
                        let bounds: Vec<&PartitionBound> = table.partitions.iter().map(|p| &p.bound).collect();
                        let v = prune(&table.key, &table.key_types, &bounds, &predicates, &names, params);
                        verdicts.insert(cache_key, v.clone());
                        v
                    }
                };
                let position = table.partitions.iter().position(|p| p.name == *child);
                if position.and_then(|i| verdict.get(i)).copied() == Some(false) {
                    kept = false;
                    break;
                }
            }
        }
        keep.push(kept);
    }
    let scanned = keep.iter().filter(|k| **k).count();
    LAST_PRUNING.with(|c| c.set(Some((leaves.len(), scanned))));
    if scanned == leaves.len() {
        return Ok(None);
    }
    let mut rebuilt: Option<LogicalPlan> = None;
    for (leaf, kept) in leaves.iter().zip(keep.iter()) {
        if !kept {
            continue;
        }
        rebuilt = Some(match rebuilt {
            None => leaf.plan.clone(),
            Some(left) => LogicalPlan::Union {
                left: Box::new(left),
                right: Box::new(leaf.plan.clone()),
                all: true,
            },
        });
    }
    Ok(Some(match rebuilt {
        Some(plan) => plan,
        // Every partition is excluded: no row, with the table's columns.
        None => match leaves.first() {
            Some(first) => LogicalPlan::Limit {
                input: Box::new(first.plan.clone()),
                limit: 0,
                offset: 0,
                limit_param: None,
                offset_param: None,
            },
            None => return Ok(None),
        },
    }))
}

/// True when a projection hands its input's columns on under their own names,
/// so a predicate above it names the columns below it.
fn passes_columns_through(exprs: &[LogicalExpr], aliases: &[String]) -> bool {
    exprs.len() == aliases.len()
        && exprs.iter().zip(aliases.iter()).all(|(expr, alias)| match expr {
            LogicalExpr::Column { table: None, name } => name == alias,
            LogicalExpr::BoundColumn { name, .. } => name == alias,
            _ => false,
        })
}

fn has_append(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Union { .. } => true,
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Explain { input, .. } => has_append(input),
        LogicalPlan::Join { left, right, .. }
        | LogicalPlan::Intersect { left, right, .. }
        | LogicalPlan::Except { left, right, .. } => has_append(left) || has_append(right),
        _ => false,
    }
}

fn rewrite<'p>(
    plan: &'p LogicalPlan,
    above: &Above<'p>,
    storage: &StorageEngine,
    params: &[Value],
) -> Result<Option<LogicalPlan>> {
    let fresh: Above<'p> = Above::default();
    Ok(match plan {
        LogicalPlan::Filter { input, predicate } => {
            let mut next = above.clone();
            next.predicates.push(predicate);
            rewrite(input, &next, storage, params)?.map(|new| LogicalPlan::Filter {
                input: Box::new(new),
                predicate: predicate.clone(),
            })
        }
        LogicalPlan::Project {
            input,
            exprs,
            aliases,
            distinct,
            distinct_on,
            source_alias,
        } => {
            let next = if passes_columns_through(exprs, aliases) {
                let mut next = above.clone();
                if let Some(alias) = source_alias {
                    next.names.push(alias.clone());
                }
                next
            } else {
                fresh
            };
            rewrite(input, &next, storage, params)?.map(|new| LogicalPlan::Project {
                input: Box::new(new),
                exprs: exprs.clone(),
                aliases: aliases.clone(),
                distinct: *distinct,
                distinct_on: distinct_on.clone(),
                source_alias: source_alias.clone(),
            })
        }
        LogicalPlan::Union { left, right, all } => {
            if *all {
                if let Some(pruned) = prune_append(plan, above, storage, params)? {
                    return Ok(Some(pruned));
                }
                let mut probe = Vec::new();
                if append_leaves(plan, &mut probe) {
                    return Ok(None);
                }
            }
            let l = rewrite(left, &fresh, storage, params)?;
            let r = rewrite(right, &fresh, storage, params)?;
            if l.is_none() && r.is_none() {
                None
            } else {
                Some(LogicalPlan::Union {
                    left: Box::new(l.unwrap_or_else(|| (**left).clone())),
                    right: Box::new(r.unwrap_or_else(|| (**right).clone())),
                    all: *all,
                })
            }
        }
        LogicalPlan::Intersect { left, right, all } => {
            let l = rewrite(left, &fresh, storage, params)?;
            let r = rewrite(right, &fresh, storage, params)?;
            if l.is_none() && r.is_none() {
                None
            } else {
                Some(LogicalPlan::Intersect {
                    left: Box::new(l.unwrap_or_else(|| (**left).clone())),
                    right: Box::new(r.unwrap_or_else(|| (**right).clone())),
                    all: *all,
                })
            }
        }
        LogicalPlan::Except { left, right, all } => {
            let l = rewrite(left, &fresh, storage, params)?;
            let r = rewrite(right, &fresh, storage, params)?;
            if l.is_none() && r.is_none() {
                None
            } else {
                Some(LogicalPlan::Except {
                    left: Box::new(l.unwrap_or_else(|| (**left).clone())),
                    right: Box::new(r.unwrap_or_else(|| (**right).clone())),
                    all: *all,
                })
            }
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            lateral,
        } => {
            let l = rewrite(left, &fresh, storage, params)?;
            let r = rewrite(right, &fresh, storage, params)?;
            if l.is_none() && r.is_none() {
                None
            } else {
                Some(LogicalPlan::Join {
                    left: Box::new(l.unwrap_or_else(|| (**left).clone())),
                    right: Box::new(r.unwrap_or_else(|| (**right).clone())),
                    join_type: *join_type,
                    on: on.clone(),
                    lateral: *lateral,
                })
            }
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            having,
        } => rewrite(input, &fresh, storage, params)?.map(|new| LogicalPlan::Aggregate {
            input: Box::new(new),
            group_by: group_by.clone(),
            aggr_exprs: aggr_exprs.clone(),
            having: having.clone(),
        }),
        LogicalPlan::Sort { input, exprs, asc } => {
            rewrite(input, &fresh, storage, params)?.map(|new| LogicalPlan::Sort {
                input: Box::new(new),
                exprs: exprs.clone(),
                asc: asc.clone(),
            })
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
            limit_param,
            offset_param,
        } => rewrite(input, &fresh, storage, params)?.map(|new| LogicalPlan::Limit {
            input: Box::new(new),
            limit: *limit,
            offset: *offset,
            limit_param: *limit_param,
            offset_param: *offset_param,
        }),
        LogicalPlan::Explain { input, options } => {
            rewrite(input, &fresh, storage, params)?.map(|new| LogicalPlan::Explain {
                input: Box::new(new),
                options: options.clone(),
            })
        }
        _ => None,
    })
}

/// `plan` without the partitions its predicates on the partition key exclude,
/// with `params` bound. `None` when the plan stays as it is (always, for a
/// plan that appends nothing). An error while reading the partition catalog
/// leaves the plan unpruned.
pub(crate) fn prune_plan(plan: &LogicalPlan, storage: &StorageEngine, params: &[Value]) -> Option<LogicalPlan> {
    if !has_append(plan) {
        return None;
    }
    rewrite(plan, &Above::default(), storage, params).ok().flatten()
}
