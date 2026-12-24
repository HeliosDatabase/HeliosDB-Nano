//! Reads through a partitioned table: the plan of a scan of the table (one
//! scan per partition that holds rows, appended), and the pass that brings
//! that plan up to date and removes the partitions a predicate on the
//! partition key excludes.
//!
//! The planner replaces a reference to a partitioned table by
//! [`parent_scan`]. Every scan in it carries an alias that names the
//! partitioned table, so the plan says which table it reads however long it
//! is kept (a prepared statement, a materialized view). [`prune_plan`] runs
//! when a plan is executed, with the statement's parameters bound: it reads
//! the table's partitions as they are then (a partition added since the plan
//! was made is scanned, one that is gone is not), and `WHERE k = $1` prunes
//! like `WHERE k = 5`. `EXPLAIN` shows the plan after it.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

use super::logical_plan::{AsOfClause, LogicalExpr, LogicalPlan};
use super::partition::{PartitionBound, RelationNames};
use crate::storage::partition_catalog::{self as catalog, PartitionedTable};
use crate::storage::StorageEngine;
use crate::{Result, Schema, Value};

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

/// Prefix of the alias every scan of a partitioned table's scan carries; the
/// table's catalog key follows it.
const PARTITIONS_OF: &str = "__heliosdb_partitions_of:";

/// The table whose row-level security policies govern a scan of `table`
/// with `alias`: the partitioned table read, for a scan of one of its
/// partitions made by a read through it (PostgreSQL applies only the policies
/// of the table named in the statement); else `table` itself, also for a
/// partition read by name.
pub(crate) fn policy_table_of_scan<'a>(table: &'a str, alias: Option<&'a str>) -> &'a str {
    alias.and_then(|a| a.strip_prefix(PARTITIONS_OF)).unwrap_or(table)
}

/// True when `alias` is the synthetic marker attached by partition scan expansion.
#[inline]
pub(crate) fn is_partition_scan_alias(alias: &str) -> bool {
    alias.starts_with(PARTITIONS_OF)
}

/// `UNION ALL` of `plans` in order, as a balanced tree: a table with a
/// thousand partitions is ten levels deep, not a thousand.
fn append(mut plans: Vec<LogicalPlan>) -> Option<LogicalPlan> {
    match plans.len() {
        0 => None,
        1 => plans.pop(),
        n => {
            let right = plans.split_off(n / 2);
            Some(LogicalPlan::Union {
                left: Box::new(append(plans)?),
                right: Box::new(append(right)?),
                all: true,
            })
        }
    }
}

/// The tables that hold the rows of `table`, in order: its own storage while
/// it still holds rows, then the partitions at every level that hold rows.
/// Never empty: a table without partitions answers with its own (empty)
/// storage, which gives the columns.
fn row_holders(storage: &StorageEngine, table: &PartitionedTable) -> Result<Vec<String>> {
    let mut sources: Vec<String> = Vec::new();
    if table.unrouted_rows {
        sources.push(table.name.clone());
    }
    sources.extend(catalog::leaves_visible(
        storage,
        &table.name,
        catalog::current_read_snapshot_ts(),
    )?);
    if storage.is_branch_active() {
        // A partition added on main after the branch forked is not a table there.
        let meta = storage.catalog();
        sources.retain(|s| meta.table_exists(s).unwrap_or(false));
    }
    if sources.is_empty() {
        sources.push(table.name.clone());
    }
    Ok(sources)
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
    let meta = storage.catalog();
    let alias = format!("{PARTITIONS_OF}{}", table.name);
    let mut scans = Vec::new();
    for source in row_holders(storage, &table)? {
        scans.push(LogicalPlan::Scan {
            schema: Arc::new(meta.get_table_schema(&source)?),
            table_name: source,
            alias: Some(alias.clone()),
            projection: None,
            as_of: as_of.clone(),
        });
    }
    Ok(append(scans))
}

/// [`parent_scan`] for a FROM clause, known by the name `known_as` gives
/// (`stamp` puts it on the plan). Boxed and out of line: the frames of the
/// planner's recursion over FROM keep a pointer, not a plan.
#[inline(never)]
pub(crate) fn parent_scan_known_as(
    storage: &StorageEngine,
    table_name: &str,
    as_of: &Option<AsOfClause>,
    known_as: impl FnOnce() -> String,
    stamp: fn(LogicalPlan, &str, &[String]) -> Result<LogicalPlan>,
) -> Result<Option<Box<LogicalPlan>>> {
    match parent_scan(storage, table_name, as_of)? {
        Some(append) => Ok(Some(Box::new(stamp(append, &known_as(), &[])?))),
        None => Ok(None),
    }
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

/// The partitioned table whose scan these leaves are: every one of them
/// carries its mark.
fn marked_root<'p>(leaves: &[Leaf<'p>]) -> Option<&'p str> {
    let mut root: Option<&'p str> = None;
    for leaf in leaves {
        let named = leaf.alias?.strip_prefix(PARTITIONS_OF)?;
        match root {
            None => root = Some(named),
            Some(r) if r == named => {}
            Some(_) => return None,
        }
    }
    root
}

/// The `(partition, partitioned table)` links from `table` up to `root`.
fn links_to_root(storage: &StorageEngine, table: &str, root: &str) -> Result<Vec<(String, String)>> {
    let mut links = Vec::new();
    let mut current = table.to_string();
    for _ in 0..64 {
        if current == root {
            break;
        }
        match catalog::parent_of(storage, &current)? {
            Some(parent) => {
                links.push((current, parent.clone()));
                current = parent;
            }
            None => break,
        }
    }
    Ok(links)
}

/// `template`, a leaf of the scan of a partitioned table, as the same leaf
/// over `source`, another table that holds rows of that table (the tables
/// have the same columns in the same order).
fn leaf_over(template: &LogicalPlan, source: &str) -> Option<LogicalPlan> {
    fn schema_over(schema: &Arc<Schema>, from: &str, source: &str) -> Arc<Schema> {
        let mut schema = (**schema).clone();
        for column in schema.columns.iter_mut() {
            if column.source_table_name.as_deref() == Some(from) {
                column.source_table_name = Some(source.to_string());
            }
            if column.source_table.as_deref() == Some(from) {
                column.source_table = Some(source.to_string());
            }
        }
        Arc::new(schema)
    }
    match template {
        LogicalPlan::Scan {
            table_name,
            alias,
            schema,
            projection,
            as_of,
        } => Some(LogicalPlan::Scan {
            schema: schema_over(schema, table_name, source),
            table_name: source.to_string(),
            alias: alias.clone(),
            projection: projection.clone(),
            as_of: as_of.clone(),
        }),
        LogicalPlan::FilteredScan {
            table_name,
            alias,
            schema,
            projection,
            predicate,
            as_of,
        } => Some(LogicalPlan::FilteredScan {
            schema: schema_over(schema, table_name, source),
            table_name: source.to_string(),
            alias: alias.clone(),
            projection: projection.clone(),
            predicate: predicate.clone(),
            as_of: as_of.clone(),
        }),
        LogicalPlan::Filter { input, predicate } => Some(LogicalPlan::Filter {
            input: Box::new(leaf_over(input, source)?),
            predicate: predicate.clone(),
        }),
        _ => None,
    }
}

/// `plan`, a leaf of the scan of a partitioned table, without its mark: the
/// form in which it is executed.
fn unmarked(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        LogicalPlan::Scan {
            table_name,
            schema,
            projection,
            as_of,
            ..
        } => LogicalPlan::Scan {
            table_name,
            alias: None,
            schema,
            projection,
            as_of,
        },
        LogicalPlan::FilteredScan {
            table_name,
            schema,
            projection,
            predicate,
            as_of,
            ..
        } => LogicalPlan::FilteredScan {
            table_name,
            alias: None,
            schema,
            projection,
            predicate,
            as_of,
        },
        LogicalPlan::Filter { input, predicate } => LogicalPlan::Filter {
            input: Box::new(unmarked(*input)),
            predicate,
        },
        other => other,
    }
}

/// The scan of partitioned table `root` that `leaves` were planned as, as it
/// is executed: one leaf per table that holds its rows now, without the
/// partitions the predicates exclude, and without the marks (so the result is
/// not brought up to date a second time). `None`: `root` is no longer a
/// partitioned table and the plan stays as it is.
fn current_scan<'p>(
    leaves: &[Leaf<'p>],
    root: &str,
    above: &Above<'p>,
    storage: &StorageEngine,
    params: &[Value],
) -> Result<Option<LogicalPlan>> {
    let Some(table) = catalog::partitioned_table(storage, root)? else {
        // No longer a partitioned table: the plan reads what it names.
        return Ok(None);
    };
    let Some(template) = leaves.first() else {
        return Ok(None);
    };
    let sources = row_holders(storage, &table)?;
    let planned: HashMap<&str, &Leaf<'p>> = leaves.iter().map(|leaf| (leaf.table, leaf)).collect();

    let mut verdicts: HashMap<(String, usize), Vec<bool>> = HashMap::new();
    let mut keep = Vec::with_capacity(sources.len());
    for (index, source) in sources.iter().enumerate() {
        // The leaf the plan has for this table, else the first one stands in.
        let leaf = planned.get(source.as_str()).copied().unwrap_or(template);
        let mut predicates = above.predicates.clone();
        predicates.extend(leaf.predicates.iter().copied());
        let mut kept = true;
        if !predicates.is_empty() {
            let mut names = above.names.clone();
            names.push(table.name.clone());
            names.push(source.clone());
            let names = RelationNames::new(names);
            for (child, parent) in links_to_root(storage, source, &table.name)? {
                let Some(level) = catalog::partitioned_table(storage, &parent)? else {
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
                        let bounds: Vec<&PartitionBound> = level.partitions.iter().map(|p| &p.bound).collect();
                        let v = super::partition::prune_with(
                            &level.key,
                            &level.key_exprs,
                            &level.key_types,
                            level.hash_mode,
                            &level.key_collations,
                            &bounds,
                            &predicates,
                            &names,
                            params,
                        );
                        verdicts.insert(cache_key, v.clone());
                        v
                    }
                };
                let position = level.partitions.iter().position(|p| p.name == child);
                if position.and_then(|i| verdict.get(i)).copied() == Some(false) {
                    kept = false;
                    break;
                }
            }
        }
        keep.push(kept);
    }
    let scanned = keep.iter().filter(|k| **k).count();
    LAST_PRUNING.with(|c| c.set(Some((sources.len(), scanned))));
    let mut plans = Vec::with_capacity(scanned);
    for (source, kept) in sources.iter().zip(keep.iter()) {
        if !kept {
            continue;
        }
        let plan = match planned.get(source.as_str()) {
            Some(leaf) => leaf.plan.clone(),
            None => leaf_over(template.plan, source).ok_or_else(|| {
                crate::Error::internal("the scan of a partitioned table has a leaf that is not a scan")
            })?,
        };
        plans.push(unmarked(plan));
    }
    Ok(Some(match append(plans) {
        Some(plan) => plan,
        // Every partition is excluded: no row, with the table's columns.
        None => LogicalPlan::Limit {
            input: Box::new(unmarked(template.plan.clone())),
            limit: 0,
            offset: 0,
            limit_param: None,
            offset_param: None,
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

/// Does `plan` scan a partitioned table anywhere?
fn has_partition_scan(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Scan { alias, .. } | LogicalPlan::FilteredScan { alias, .. } => {
            alias.as_deref().is_some_and(|a| a.starts_with(PARTITIONS_OF))
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::LockRows { input, .. }
        | LogicalPlan::Explain { input, .. }
        | LogicalPlan::ViewAsOwner { input, .. } => has_partition_scan(input),
        LogicalPlan::Join { left, right, .. }
        | LogicalPlan::Union { left, right, .. }
        | LogicalPlan::Intersect { left, right, .. }
        | LogicalPlan::Except { left, right, .. } => has_partition_scan(left) || has_partition_scan(right),
        LogicalPlan::With { ctes, query, .. } => {
            has_partition_scan(query) || ctes.iter().any(|(_, cte, _)| has_partition_scan(cte))
        }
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
    // The scan of a partitioned table: one scan, or an append of scans.
    let mut leaves = Vec::new();
    if append_leaves(plan, &mut leaves) {
        if let Some(root) = marked_root(&leaves) {
            return current_scan(&leaves, root, above, storage, params);
        }
        if !matches!(plan, LogicalPlan::Union { .. }) {
            // A scan of an ordinary table.
            return Ok(None);
        }
    }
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
        LogicalPlan::LockRows {
            input,
            tables,
            mode,
            wait_policy,
        } => rewrite(input, &fresh, storage, params)?.map(|new| LogicalPlan::LockRows {
            input: Box::new(new),
            tables: tables.clone(),
            mode: *mode,
            wait_policy: *wait_policy,
        }),
        LogicalPlan::ViewAsOwner { input, view, owner } => {
            rewrite(input, &fresh, storage, params)?.map(|new| LogicalPlan::ViewAsOwner {
                input: Box::new(new),
                view: view.clone(),
                owner: owner.clone(),
            })
        }
        LogicalPlan::With { ctes, query, recursive } => {
            let main = rewrite(query, &fresh, storage, params)?;
            let mut changed = main.is_some();
            let mut new_ctes = Vec::with_capacity(ctes.len());
            for (name, cte, columns) in ctes {
                let new = rewrite(cte, &fresh, storage, params)?;
                changed |= new.is_some();
                new_ctes.push((
                    name.clone(),
                    Box::new(new.unwrap_or_else(|| (**cte).clone())),
                    columns.clone(),
                ));
            }
            if changed {
                Some(LogicalPlan::With {
                    ctes: new_ctes,
                    query: Box::new(main.unwrap_or_else(|| (**query).clone())),
                    recursive: *recursive,
                })
            } else {
                None
            }
        }
        LogicalPlan::Explain { input, options } => {
            rewrite(input, &fresh, storage, params)?.map(|new| LogicalPlan::Explain {
                input: Box::new(new),
                options: options.clone(),
            })
        }
        _ => None,
    })
}

/// For the executor, when it is about to run `plan`: if `plan` is the scan of
/// a partitioned table as the planner wrote it, that scan over the partitions
/// the table has now. This is what keeps a plan that was stored (a
/// materialized view's, a prepared statement's) right after a partition is
/// added or dropped, on every way into the executor. `None` for any other
/// plan, and for a scan [`prune_plan`] already went over.
pub(crate) fn current_partition_scan(
    plan: &LogicalPlan,
    storage: &StorageEngine,
    params: &[Value],
) -> Result<Option<LogicalPlan>> {
    fn first_leaf_is_marked(plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::Scan { alias, .. } | LogicalPlan::FilteredScan { alias, .. } => {
                alias.as_deref().is_some_and(|a| a.starts_with(PARTITIONS_OF))
            }
            LogicalPlan::Union { left, all: true, .. } => first_leaf_is_marked(left),
            _ => false,
        }
    }
    if !first_leaf_is_marked(plan) {
        return Ok(None);
    }
    let mut leaves = Vec::new();
    if !append_leaves(plan, &mut leaves) {
        return Ok(None);
    }
    match marked_root(&leaves) {
        Some(root) => current_scan(&leaves, root, &Above::default(), storage, params),
        None => Ok(None),
    }
}

/// `plan` with every scan of a partitioned table over the partitions the
/// table has now, without those its predicates on the partition key exclude,
/// with `params` bound. `None` when the plan stays as it is (always, for a
/// plan that scans no partitioned table). An error while reading the
/// partition catalog leaves the plan as it is.
///
/// Boxed and out of line: the executor's frames that recursion passes through
/// keep a pointer, not a plan.
#[inline(never)]
pub(crate) fn prune_plan(
    plan: &LogicalPlan,
    storage: Option<&StorageEngine>,
    params: &[Value],
) -> Option<Box<LogicalPlan>> {
    let storage = storage?;
    if !has_partition_scan(plan) {
        return None;
    }
    rewrite(plan, &Above::default(), storage, params)
        .ok()
        .flatten()
        .map(Box::new)
}
