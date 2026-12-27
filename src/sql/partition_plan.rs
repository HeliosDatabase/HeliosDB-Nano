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
//! like `WHERE k = 5`. The conditions then move into the scans of the partitions
//! that are left, where each partition's own indexes can serve them.
//!
//! Two shapes get more: a `LIMIT` is read partition by partition ([`limited`]),
//! and a join on the foreign key of a `PARTITION BY REFERENCE` table reads only
//! the partitions that mirror those read on the other side
//! ([`reference_join`]).
//!
//! `EXPLAIN` shows the plan after the pass ([`shown_plan`]).

use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::logical_plan::{AsOfClause, JoinType, LogicalExpr, LogicalPlan};
use super::partition::{PartitionBound, PartitionStrategy, RelationNames};
use crate::storage::partition_catalog::{self as catalog, PartitionedTable};
use crate::storage::StorageEngine;
use crate::{Result, Schema, Value};

mod leaf_expr;
pub(crate) mod limited;
mod reference_join;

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

/// Record what [`last_pruning`] reports.
pub(crate) fn note_pruning(partitions: usize, scanned: usize) {
    LAST_PRUNING.with(|c| c.set(Some((partitions, scanned))));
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

/// The name a scan of `table` with `alias` goes by in its FROM clause.
pub(crate) fn name_of_scan<'a>(table: &'a str, alias: Option<&'a str>) -> &'a str {
    alias.map_or(table, |a| a.strip_prefix(PARTITIONS_OF).unwrap_or(a))
}

/// True when `alias` is the synthetic marker attached by partition scan expansion.
#[inline]
pub(crate) fn is_partition_scan_alias(alias: &str) -> bool {
    alias.starts_with(PARTITIONS_OF)
}

/// True when `plan` is a leaf scan (possibly under `Filter`) still carrying a
/// partition expansion alias (`PARTITIONS_OF`).
pub(crate) fn is_marked_leaf(plan: &LogicalPlan) -> bool {
    let mut cur = plan;
    while let LogicalPlan::Filter { input, .. } = cur {
        cur = input;
    }
    match cur {
        LogicalPlan::Scan { alias, .. } | LogicalPlan::FilteredScan { alias, .. } => {
            alias.as_deref().is_some_and(is_partition_scan_alias)
        }
        _ => false,
    }
}

/// `UNION ALL` of `plans` in order, as a balanced tree: a table with a
/// thousand partitions is ten levels deep, not a thousand.
fn append(mut plans: Vec<LogicalPlan>) -> Option<LogicalPlan> {
    if plans.is_empty() {
        return None;
    }
    while plans.len() > 1 {
        let mut next = Vec::with_capacity(plans.len().div_ceil(2));
        let mut iter = plans.into_iter();
        while let Some(left) = iter.next() {
            if let Some(right) = iter.next() {
                next.push(LogicalPlan::Union {
                    left: Box::new(left),
                    right: Box::new(right),
                    all: true,
                });
            } else {
                next.push(left);
            }
        }
        plans = next;
    }
    plans.pop()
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

/// The tables that hold the rows of `table_name`: itself, unless it is partitioned.
pub(crate) fn tables_with_rows_of(storage: &StorageEngine, table_name: &str) -> Result<Vec<String>> {
    match catalog::partitioned_table(storage, table_name)? {
        Some(table) => row_holders(storage, &table),
        None => Ok(vec![table_name.to_string()]),
    }
}

/// A partitioned table at a time in the past.
struct Then {
    at: u64,
    /// The columns it had.
    columns: Schema,
}

impl Then {
    /// `None`: `as_of` names no time in the past, or one that is not known yet
    /// (a parameter without its value) or cannot be read (the scans say so).
    fn new(
        storage: &StorageEngine,
        table: &PartitionedTable,
        as_of: &Option<AsOfClause>,
        params: &[Value],
    ) -> Result<Option<Self>> {
        let Some(clause) = as_of.as_ref().filter(|clause| {
            storage.is_time_travel_enabled() && !matches!(clause, AsOfClause::Now | AsOfClause::VersionsBetween { .. })
        }) else {
            return Ok(None);
        };
        let snapshots = storage.snapshot_manager();
        let at = super::executor::scan::evaluate_as_of_anchor(clause, params).and_then(|c| snapshots.resolve_as_of(&c));
        let Ok(at) = at else {
            return Ok(None);
        };
        let columns = storage.catalog().table_schema_as_of(&table.name, at)?;
        Ok(Some(Self { at, columns }))
    }

    /// The columns `source` had. `None`: it held no row of the table, because it did
    /// not exist or had other columns than the table (a partition has the same).
    fn columns_of(&self, storage: &StorageEngine, source: &str) -> Result<Option<Schema>> {
        let columns = storage.catalog().table_schema_then(source, self.at)?;
        Ok(columns.filter(|then| {
            then.columns.len() == self.columns.columns.len()
                && then
                    .columns
                    .iter()
                    .zip(&self.columns.columns)
                    .all(|(a, b)| a.name == b.name)
        }))
    }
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
    let then = Then::new(storage, &table, as_of, &[])?;
    let scan = |source: String, schema: Schema| LogicalPlan::Scan {
        schema: Arc::new(schema),
        table_name: source,
        alias: Some(format!("{PARTITIONS_OF}{}", table.name)),
        projection: None,
        as_of: as_of.clone(),
    };
    let mut scans = Vec::new();
    for source in row_holders(storage, &table)? {
        let columns = match &then {
            None => Some(meta.get_table_schema(&source)?),
            Some(then) => then.columns_of(storage, &source)?,
        };
        if let Some(columns) = columns {
            scans.push(scan(source, columns));
        }
    }
    if let Some(then) = then.filter(|_| scans.is_empty()) {
        // It had no partition then: its own storage, which is empty, gives the columns.
        scans.push(scan(table.name.clone(), then.columns));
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

/// The time a leaf reads its table at.
fn as_of_leaf(plan: &LogicalPlan) -> &Option<AsOfClause> {
    match plan {
        LogicalPlan::Scan { as_of, .. } | LogicalPlan::FilteredScan { as_of, .. } => as_of,
        LogicalPlan::Filter { input, .. } => as_of_leaf(input),
        _ => &None,
    }
}

/// The leaves of a tree of `UNION ALL` nodes over scans, left to right.
fn append_leaves<'p>(plan: &'p LogicalPlan, out: &mut Vec<Leaf<'p>>) -> bool {
    let mut stack = vec![plan];
    while let Some(cur) = stack.pop() {
        match cur {
            LogicalPlan::Union { left, right, all: true } => {
                stack.push(right);
                stack.push(left);
            }
            other => match leaf_of(other) {
                Some(leaf) => out.push(leaf),
                None => return false,
            },
        }
    }
    true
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
fn unmarked(mut plan: LogicalPlan) -> LogicalPlan {
    match &mut plan {
        LogicalPlan::Scan {
            table_name,
            schema,
            projection,
            as_of,
            ..
        } => LogicalPlan::Scan {
            table_name: std::mem::take(table_name),
            alias: None,
            schema: Arc::clone(schema),
            projection: projection.take(),
            as_of: as_of.take(),
        },
        LogicalPlan::FilteredScan {
            table_name,
            schema,
            projection,
            predicate,
            as_of,
            ..
        } => LogicalPlan::FilteredScan {
            table_name: std::mem::take(table_name),
            alias: None,
            schema: Arc::clone(schema),
            projection: projection.take(),
            predicate: predicate.take(),
            as_of: as_of.take(),
        },
        LogicalPlan::Filter { input, predicate } => LogicalPlan::Filter {
            input: Box::new(unmarked(input.take())),
            predicate: std::mem::replace(predicate, LogicalExpr::DefaultValue),
        },
        _ => plan,
    }
}

/// A condition above a scan, on its way down to it.
#[derive(Clone)]
struct Condition<'p> {
    /// Where the plan has it. `None` when the plan has to keep it there whatever
    /// happens below (it came through a join).
    origin: Option<&'p LogicalExpr>,
    /// The condition over the output of the node the pass has got to.
    expr: Cow<'p, LogicalExpr>,
}

/// What the nodes above a node say about its rows.
#[derive(Clone, Default)]
struct Above<'p> {
    /// Conditions the rows have to meet to be used, the one checked first first.
    conditions: Vec<Condition<'p>>,
    /// A node above checks the conditions again by where they stand in the plan
    /// (`FOR UPDATE`, after waiting for a row): they stay in place.
    in_place: bool,
}

impl<'p> Above<'p> {
    /// What holds below a node that no condition may pass.
    fn nothing(&self) -> Self {
        Self {
            conditions: Vec::new(),
            in_place: self.in_place,
        }
    }

    /// What holds below a `WHERE predicate`.
    fn filtered(&self, predicate: &'p LogicalExpr) -> Self {
        let mut conditions: Vec<Condition<'p>> = leaf_expr::conjuncts(predicate)
            .into_iter()
            .map(|expr| Condition {
                origin: Some(expr),
                expr: Cow::Borrowed(expr),
            })
            .collect();
        conditions.extend(self.conditions.iter().cloned());
        Self {
            conditions,
            in_place: self.in_place,
        }
    }

    /// What holds below a projection.
    fn projected(&self, exprs: &[LogicalExpr], aliases: &[String], known_as: Option<&str>) -> Self {
        let through = |condition: &Condition<'p>| {
            Some(Condition {
                origin: condition.origin,
                expr: Cow::Owned(leaf_expr::through_projection(
                    &condition.expr,
                    exprs,
                    aliases,
                    known_as,
                )?),
            })
        };
        Self {
            conditions: self.conditions.iter().filter_map(through).collect(),
            in_place: self.in_place,
        }
    }

    /// What holds for one side of a join: of the conditions above the join
    /// (when `kept_whole`: a row of this side is in the result whenever it
    /// passes them) and of the `ON` clause (when `matched_only`: a row of this
    /// side is in the result only as a match), those on this side's columns.
    fn joined(
        &self,
        side: &LogicalPlan,
        other: &LogicalPlan,
        on: Option<&'p LogicalExpr>,
        kept_whole: bool,
        matched_only: bool,
    ) -> Self {
        let above = self.conditions.iter().filter(|_| kept_whole).map(|c| c.expr.clone());
        let of_on = on
            .filter(|_| matched_only)
            .map(leaf_expr::conjuncts)
            .unwrap_or_default()
            .into_iter()
            .map(Cow::Borrowed);
        let candidates: Vec<Cow<'p, LogicalExpr>> = above.chain(of_on).collect();
        if candidates.is_empty() {
            return self.nothing();
        }
        let (mut own, mut others) = (Vec::new(), Vec::new());
        relation_names(side, &mut own);
        relation_names(other, &mut others);
        let known = |names: &[&str], q: &str| names.iter().any(|name| leaf_expr::names_relation(q, name));
        let on_this_side = |expr: &LogicalExpr| {
            let mut columns = 0;
            let all = leaf_expr::map_columns(expr, &mut |qualifier, name| {
                columns += 1;
                qualifier
                    .filter(|q| known(&own, q) && !known(&others, q))
                    .map(|q| LogicalExpr::Column {
                        table: Some(q.to_string()),
                        name: name.to_string(),
                    })
            });
            all.is_some() && columns > 0
        };
        Self {
            conditions: candidates
                .into_iter()
                .filter(|expr| on_this_side(expr))
                .map(|expr| Condition { origin: None, expr })
                .collect(),
            in_place: self.in_place,
        }
    }
}

/// The names by which a node above `plan` can qualify its columns.
fn relation_names<'p>(plan: &'p LogicalPlan, out: &mut Vec<&'p str>) {
    match plan {
        LogicalPlan::Project {
            source_alias: Some(name),
            ..
        } => out.push(name),
        LogicalPlan::Scan { table_name, alias, .. } | LogicalPlan::FilteredScan { table_name, alias, .. } => {
            out.push(name_of_scan(table_name, alias.as_deref()));
        }
        LogicalPlan::Filter { input, .. } | LogicalPlan::Sort { input, .. } | LogicalPlan::Limit { input, .. } => {
            relation_names(input, out);
        }
        LogicalPlan::Join { left, right, .. } => {
            relation_names(left, out);
            relation_names(right, out);
        }
        _ => {}
    }
}

/// `leaf`, the scan of one partition, with `more` checked after its own
/// conditions.
fn narrowed(mut leaf: LogicalPlan, more: Option<&LogicalExpr>) -> LogicalPlan {
    let Some(more) = more else {
        return leaf;
    };
    if let LogicalPlan::Filter { input, predicate } = &mut leaf {
        let inner_input = Box::new(input.take());
        let inner_pred = std::mem::replace(predicate, LogicalExpr::DefaultValue);
        LogicalPlan::Filter {
            input: inner_input,
            predicate: LogicalExpr::BinaryExpr {
                left: Box::new(inner_pred),
                op: super::logical_plan::BinaryOperator::And,
                right: Box::new(more.clone()),
            },
        }
    } else {
        LogicalPlan::Filter {
            input: Box::new(leaf),
            predicate: more.clone(),
        }
    }
}

/// The tables that hold the rows of a partitioned table now, as far as a scan of
/// it has to read them.
struct PartitionsNow {
    /// The table.
    table: Arc<PartitionedTable>,
    /// How many tables hold its rows.
    total: usize,
    /// Those to read, in order, each with its scan. The scans carry no mark, so
    /// the pass does not take them up again.
    scans: Vec<(String, LogicalPlan)>,
}

/// The tables to read for the scan of partitioned table `root` that `leaves`
/// were planned as: those that hold its rows now, without the partitions
/// `conditions` (in the partitions' own columns) exclude. `None`: `root` is no
/// longer a partitioned table and the plan reads what it names.
fn partitions_now(
    leaves: &[Leaf<'_>],
    root: &str,
    conditions: &[LogicalExpr],
    storage: &StorageEngine,
    params: &[Value],
) -> Result<Option<PartitionsNow>> {
    let (Some(table), Some(template)) = (catalog::partitioned_table(storage, root)?, leaves.first()) else {
        return Ok(None);
    };
    let mut sources = row_holders(storage, &table)?;
    if let Some(then) = Then::new(storage, &table, as_of_leaf(template.plan), params)? {
        let mut held = Vec::with_capacity(sources.len());
        for source in sources {
            if then.columns_of(storage, &source)?.is_some() {
                held.push(source);
            }
        }
        sources = held;
        if sources.is_empty() {
            sources.push(table.name.clone());
        }
    }
    let planned: HashMap<&str, &Leaf<'_>> = leaves.iter().map(|leaf| (leaf.table, leaf)).collect();
    let total = sources.len();

    let mut verdicts: HashMap<(String, usize), Vec<bool>> = HashMap::new();
    let mut scans = Vec::with_capacity(total);
    'sources: for (index, source) in sources.into_iter().enumerate() {
        // The leaf the plan has for this table, else the first one stands in.
        let leaf = planned.get(source.as_str()).copied();
        let own = &leaf.unwrap_or(template).predicates;
        let predicates: Vec<&LogicalExpr> = conditions.iter().chain(own.iter().copied()).collect();
        if !predicates.is_empty() {
            let names = RelationNames::new([table.name.clone(), source.clone()]);
            for (child, parent) in links_to_root(storage, &source, &table.name)? {
                let Some(level) = catalog::partitioned_table(storage, &parent)? else {
                    continue;
                };
                // Nothing a predicate says about a row tells its cluster/community, or the
                // partition of the row it refers to.
                if !matches!(
                    level.key.strategy,
                    PartitionStrategy::Community | PartitionStrategy::Hilbert | PartitionStrategy::Zorder
                ) && !level.bound_tells()
                {
                    continue;
                }
                // Leaves with predicates of their own are judged one by one.
                let judged_as = (parent, if own.is_empty() { usize::MAX } else { index });
                let verdict = match verdicts.entry(judged_as) {
                    std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let computed = if level.key.strategy == PartitionStrategy::Community {
                            let points = super::partition::key_points(
                                &level.key,
                                &level.key_exprs,
                                &level.key_transforms,
                                &level.key_types,
                                &level.key_collations,
                                &predicates,
                                &names,
                                params,
                            );
                            let snap_ts = if as_of_leaf(template.plan).is_some() {
                                Some(0)
                            } else {
                                catalog::current_read_snapshot_ts()
                            };
                            crate::storage::partition_community::keep(storage, &level, &points, snap_ts)?
                        } else if matches!(
                            level.key.strategy,
                            PartitionStrategy::Hilbert | PartitionStrategy::Zorder
                        ) {
                            if storage.is_branch_active() || as_of_leaf(template.plan).is_some() {
                                vec![true; level.partitions.len()]
                            } else if let Some(cached) = level.curve_layout.as_ref() {
                                let restrictions = super::partition::collect_restrictions(
                                    &level.key,
                                    &level.key_exprs,
                                    &level.key_transforms,
                                    &level.key_types,
                                    &level.key_collations,
                                    &predicates,
                                    &names,
                                    params,
                                );
                                let table_clusters = level.cluster_ids();
                                let kept_ids = crate::storage::partition_curve::curve_partitions(
                                    &cached.layout,
                                    cached.zones(),
                                    &table_clusters,
                                    &restrictions,
                                    false,
                                    false,
                                    catalog::current_read_snapshot_ts(),
                                );
                                level
                                    .partitions
                                    .iter()
                                    .map(|p| match p.bound {
                                        PartitionBound::VectorCluster { cluster_id } => {
                                            kept_ids.binary_search(&cluster_id).is_ok()
                                        }
                                        _ => true,
                                    })
                                    .collect()
                            } else {
                                vec![true; level.partitions.len()]
                            }
                        } else {
                            let bounds: Vec<&PartitionBound> = level.partitions.iter().map(|p| &p.bound).collect();
                            super::partition::prune_with(
                                &level.key,
                                &level.key_exprs,
                                &level.key_transforms,
                                &level.key_types,
                                level.hash_mode,
                                &level.key_collations,
                                &bounds,
                                &predicates,
                                &names,
                                params,
                            )
                        };
                        entry.insert(computed)
                    }
                };
                let position = level.partitions.iter().position(|p| p.name == child);
                if position.and_then(|i| verdict.get(i)) == Some(&false) {
                    continue 'sources;
                }
            }
        }
        let scan = match leaf {
            Some(leaf) => leaf.plan.clone(),
            None => leaf_over(template.plan, &source).ok_or_else(|| {
                crate::Error::internal("the scan of a partitioned table has a leaf that is not a scan")
            })?,
        };
        scans.push((source, unmarked(scan)));
    }
    Ok(Some(PartitionsNow { table, total, scans }))
}

/// Does `plan` scan a partitioned table anywhere?
fn has_partition_scan(plan: &LogicalPlan) -> bool {
    finds_partition_scan(plan, &mut |_| true)
}

/// `plan` is about to read the partitions of each partitioned table it scans, one after
/// the other. `true`: rows are moving between some of them, so that it would read them
/// twice or not at all, and it must read a snapshot (see
/// [`LayoutEpochs::note_partition_reads`]).
///
/// [`LayoutEpochs::note_partition_reads`]: crate::storage::layout_epochs::LayoutEpochs::note_partition_reads
#[inline(never)]
pub(crate) fn note_partition_reads(tables: &[String], storage: &StorageEngine) -> bool {
    if tables.is_empty() {
        return false;
    }
    let epochs = storage.layout_epochs();
    if tables.iter().any(|top| epochs.partition_moves(top).is_none()) {
        return true;
    }
    if epochs.begin_partition_read_attempt() {
        return true;
    }
    let mut moving = false;
    for top in tables {
        moving |= epochs.note_partition_reads(top);
    }
    moving
}

/// Is there a node that `node` picks or an expression that `expr` picks in the query `plan`,
/// its subqueries included?
fn any_in_plan(plan: &LogicalPlan, node: &dyn Fn(&LogicalPlan) -> bool, expr: &dyn Fn(&LogicalExpr) -> bool) -> bool {
    enum Item<'a> {
        Plan(&'a LogicalPlan),
        Expr(&'a LogicalExpr),
    }

    let mut stack = vec![Item::Plan(plan)];
    while let Some(item) = stack.pop() {
        match item {
            Item::Plan(cur) => {
                if node(cur) {
                    return true;
                }
                match cur {
                    LogicalPlan::Filter { input, predicate } => {
                        stack.push(Item::Plan(input));
                        stack.push(Item::Expr(predicate));
                    }
                    LogicalPlan::FilteredScan {
                        predicate: Some(predicate),
                        ..
                    } => {
                        stack.push(Item::Expr(predicate));
                    }
                    LogicalPlan::Project {
                        input,
                        exprs,
                        distinct_on,
                        ..
                    } => {
                        stack.push(Item::Plan(input));
                        for e in exprs.iter().chain(distinct_on.iter().flatten()) {
                            stack.push(Item::Expr(e));
                        }
                    }
                    LogicalPlan::Sort { input, exprs, .. } => {
                        stack.push(Item::Plan(input));
                        for e in exprs {
                            stack.push(Item::Expr(e));
                        }
                    }
                    LogicalPlan::Aggregate {
                        input,
                        group_by,
                        aggr_exprs,
                        having,
                    } => {
                        stack.push(Item::Plan(input));
                        for e in group_by.iter().chain(aggr_exprs).chain(having) {
                            stack.push(Item::Expr(e));
                        }
                    }
                    LogicalPlan::Limit { input, .. }
                    | LogicalPlan::LockRows { input, .. }
                    | LogicalPlan::ViewAsOwner { input, .. } => {
                        stack.push(Item::Plan(input));
                    }
                    LogicalPlan::Join { left, right, on, .. } => {
                        stack.push(Item::Plan(right));
                        stack.push(Item::Plan(left));
                        if let Some(on_expr) = on {
                            stack.push(Item::Expr(on_expr));
                        }
                    }
                    LogicalPlan::Union { left, right, .. }
                    | LogicalPlan::Intersect { left, right, .. }
                    | LogicalPlan::Except { left, right, .. } => {
                        stack.push(Item::Plan(right));
                        stack.push(Item::Plan(left));
                    }
                    LogicalPlan::With { ctes, query, .. } => {
                        stack.push(Item::Plan(query));
                        for (_, cte, _) in ctes {
                            stack.push(Item::Plan(cte));
                        }
                    }
                    LogicalPlan::TableFunction { args, .. } | LogicalPlan::SystemView { args, .. } => {
                        for arg in args {
                            stack.push(Item::Expr(arg));
                        }
                    }
                    _ => {}
                }
            }
            Item::Expr(e) => {
                if expr(e) {
                    return true;
                }
                match e {
                    LogicalExpr::ScalarSubquery { subquery }
                    | LogicalExpr::Exists { subquery, .. }
                    | LogicalExpr::InSubquery { subquery, .. } => {
                        stack.push(Item::Plan(subquery));
                    }
                    _ => {}
                }
                crate::sql::executor::walk_expr_children(e, &mut |child| {
                    stack.push(Item::Expr(child));
                });
            }
        }
    }
    false
}

/// [`any_in_plan`], for an expression of a query.
fn any_in_expr(expr: &LogicalExpr, node: &dyn Fn(&LogicalPlan) -> bool, picked: &dyn Fn(&LogicalExpr) -> bool) -> bool {
    leaf_expr::any_nested(expr, &|e| {
        picked(e)
            || match e {
                LogicalExpr::ScalarSubquery { subquery }
                | LogicalExpr::Exists { subquery, .. }
                | LogicalExpr::InSubquery { subquery, .. } => any_in_plan(subquery, node, picked),
                _ => false,
            }
    })
}

/// Is `fun` a routine of the user?
fn is_routine(fun: &str) -> bool {
    crate::storage::index_form::is_user_defined(&fun.to_ascii_lowercase())
}

/// Is `fun` a routine of the user that may write?
fn is_volatile_routine(fun: &str) -> bool {
    !crate::sql::default_volatility::function_is_stable(fun) && is_routine(fun)
}

/// Is `plan` the call of such a routine in `FROM`?
fn is_volatile_source(plan: &LogicalPlan) -> bool {
    matches!(plan, LogicalPlan::TableFunction { function_name, .. } if is_volatile_routine(function_name))
}

/// Is `expr` the call of such a routine?
fn is_volatile_call(expr: &LogicalExpr) -> bool {
    matches!(expr, LogicalExpr::ScalarFunction { fun, .. } if is_volatile_routine(fun))
}

/// Does `plan` call a routine of the user that may write? What it did cannot be undone when
/// only the read is run again.
pub(crate) fn calls_volatile_routine(plan: &LogicalPlan) -> bool {
    crate::sql::functions::any_function_known() && any_in_plan(plan, &is_volatile_source, &is_volatile_call)
}

/// Does `plan` read partitions and call a routine that may write, so that it must not be run
/// again when rows move between the partitions?
pub(crate) fn runs_once(plan: &LogicalPlan, storage: &StorageEngine) -> bool {
    // First what costs one look: most databases have no function of the user's.
    storage.has_partitions()
        && crate::sql::functions::any_function_known()
        && !storage.is_branch_active()
        && any_in_plan(plan, &|plan| scan_of_partitions(plan).is_some(), &|_| false)
        && calls_volatile_routine(plan)
}

/// How many rows a plan can give, compared with those it reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum RowsGiven {
    /// Not more, or it keeps them all before it gives the first.
    Read,
    /// As a rule not many more: a join by equality.
    Joined,
    /// Up to each row of one table with each of another, one after the other.
    Product,
}

/// See [`RowsGiven`].
pub(crate) fn rows_given(plan: &LogicalPlan) -> RowsGiven {
    let mut max_given = RowsGiven::Read;
    let mut stack = vec![(plan, false)];
    while let Some((cur, under_limit)) = stack.pop() {
        match cur {
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Project { input, .. }
            | LogicalPlan::LockRows { input, .. }
            | LogicalPlan::ViewAsOwner { input, .. } => stack.push((input, under_limit)),
            // It ends by itself.
            LogicalPlan::Limit { input, .. } => stack.push((input, true)),
            LogicalPlan::With { query, .. } => stack.push((query, under_limit)),
            LogicalPlan::Union { left, right, .. }
            | LogicalPlan::Intersect { left, right, .. }
            | LogicalPlan::Except { left, right, .. } => {
                stack.push((right, under_limit));
                stack.push((left, under_limit));
            }
            LogicalPlan::Join {
                left,
                right,
                on,
                lateral: false,
                ..
            } => {
                let by_equality = on
                    .as_ref()
                    .is_some_and(|on| leaf_expr::conjuncts(on).into_iter().any(leaf_expr::compares_columns));
                let own = if by_equality {
                    RowsGiven::Joined
                } else {
                    RowsGiven::Product
                };
                let capped = if under_limit {
                    own.min(RowsGiven::Joined)
                } else {
                    own
                };
                max_given = max_given.max(capped);
                stack.push((right, under_limit));
                stack.push((left, under_limit));
            }
            _ => {}
        }
    }
    max_given
}

/// May `plan`, which writes nothing, be run as a statement of its own? Not when it runs other
/// plans, in a subquery, a routine or for each row of a `LATERAL` join: these would take
/// themselves for statements too. Nor when it locks rows, for the transaction it runs in.
pub(crate) fn runs_alone(plan: &LogicalPlan) -> bool {
    let not_alone = |plan: &LogicalPlan| match plan {
        LogicalPlan::LockRows { .. } | LogicalPlan::Join { lateral: true, .. } => true,
        LogicalPlan::TableFunction { function_name, .. } => is_routine(function_name),
        _ => false,
    };
    let runs_another = |expr: &LogicalExpr| match expr {
        LogicalExpr::ScalarSubquery { .. } | LogicalExpr::Exists { .. } | LogicalExpr::InSubquery { .. } => true,
        LogicalExpr::ScalarFunction { fun, .. } => is_routine(fun),
        _ => false,
    };
    !any_in_plan(plan, &not_alone, &runs_another)
}

/// `plan`, a condition of which calls a routine that may write, with these conditions checked
/// after the others: the others can find the rows by an index. `None` when there are none.
pub(crate) fn volatile_conditions_last(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let (LogicalPlan::Filter { predicate, .. }
    | LogicalPlan::FilteredScan {
        predicate: Some(predicate),
        projection: None,
        ..
    }) = plan
    else {
        return None;
    };
    let calls = |e: &LogicalExpr| any_in_expr(e, &is_volatile_source, &is_volatile_call);
    let (last, first): (Vec<_>, Vec<_>) = leaf_expr::conjuncts(predicate).into_iter().partition(|e| calls(e));
    let first = leaf_expr::all_of(first.into_iter().cloned())?;
    let last = leaf_expr::all_of(last.into_iter().cloned())?;
    let mut input = plan.clone();
    match &mut input {
        LogicalPlan::Filter { predicate, .. } => *predicate = first,
        LogicalPlan::FilteredScan { predicate, .. } => *predicate = Some(first),
        _ => return None,
    }
    Some(LogicalPlan::Filter {
        input: Box::new(input),
        predicate: last,
    })
}

/// The partitioned table that `plan` is the scan of a partition of, as the planner wrote it.
fn scan_of_partitions(plan: &LogicalPlan) -> Option<&str> {
    match plan {
        LogicalPlan::Scan { alias, .. } | LogicalPlan::FilteredScan { alias, .. } => {
            alias.as_deref().and_then(|a| a.strip_prefix(PARTITIONS_OF))
        }
        _ => None,
    }
}

/// [`partitioned_tables_read`], with those that only subqueries of `plan` read.
pub(crate) fn partitioned_tables_anywhere(plan: &LogicalPlan, storage: &StorageEngine) -> Result<Vec<String>> {
    if !storage.has_partitions() || storage.is_branch_active() {
        return Ok(Vec::new());
    }
    let tables: RefCell<Vec<String>> = RefCell::new(Vec::new());
    any_in_plan(
        plan,
        &|plan| {
            if let Some(table) = scan_of_partitions(plan) {
                let mut tables = tables.borrow_mut();
                if !tables.iter().any(|known| known == table) {
                    tables.push(table.to_string());
                }
            }
            false
        },
        &|_| false,
    );
    let mut tops: Vec<String> = Vec::new();
    for table in tables.into_inner() {
        let top = catalog::top_of(storage, &table)?;
        if !tops.contains(&top) {
            tops.push(top);
        }
    }
    Ok(tops)
}

/// The tables at the top of the hierarchies that `plan` scans partitions of. Allocates
/// only when there are any.
pub(crate) fn partitioned_tables_read(plan: &LogicalPlan, storage: &StorageEngine) -> Result<Vec<String>> {
    if !storage.has_partitions() || storage.is_branch_active() {
        return Ok(Vec::new());
    }
    let mut tables: Vec<&str> = Vec::new();
    finds_partition_scan(plan, &mut |table| {
        if !tables.contains(&table) {
            tables.push(table);
        }
        false
    });
    let mut tops: Vec<String> = Vec::with_capacity(tables.len());
    for table in tables {
        let top = catalog::top_of(storage, table)?;
        if !tops.contains(&top) {
            tops.push(top);
        }
    }
    Ok(tops)
}

/// Is there a scan of a partitioned table in `plan` that `wanted` accepts by the table's
/// name?
fn finds_partition_scan<'p>(plan: &'p LogicalPlan, wanted: &mut dyn FnMut(&'p str) -> bool) -> bool {
    let mut stack = vec![plan];
    while let Some(cur) = stack.pop() {
        match cur {
            LogicalPlan::Scan { .. } | LogicalPlan::FilteredScan { .. } => {
                if scan_of_partitions(cur).is_some_and(&mut *wanted) {
                    return true;
                }
            }
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Project { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::LockRows { input, .. }
            | LogicalPlan::ViewAsOwner { input, .. } => stack.push(input),
            LogicalPlan::Join { left, right, .. }
            | LogicalPlan::Union { left, right, .. }
            | LogicalPlan::Intersect { left, right, .. }
            | LogicalPlan::Except { left, right, .. } => {
                stack.push(right);
                stack.push(left);
            }
            LogicalPlan::With { ctes, query, .. } => {
                stack.push(query);
                for (_, cte, _) in ctes {
                    stack.push(cte);
                }
            }
            _ => {}
        }
    }
    false
}

/// One run of the pass over a plan.
struct Pass<'a> {
    storage: &'a StorageEngine,
    params: &'a [Value],
    /// The plan is to be shown, not run: a `LIMIT` that is run partition by
    /// partition is written out as far as it is known beforehand.
    shown: bool,
    /// The conditions that every scan below them now checks itself, by address
    /// (each stands in one place of the plan, which outlives the pass).
    moved: RefCell<HashSet<*const LogicalExpr>>,
}

impl Pass<'_> {
    /// The scan of partitioned table `root` that `leaves` were planned as, as it
    /// is executed. `None`: the plan stays as it is.
    fn current_scan(&self, leaves: &[Leaf<'_>], root: &str, above: &Above<'_>) -> Result<Option<LogicalPlan>> {
        let Some(template) = leaves.first() else {
            return Ok(None);
        };
        let columns = template.plan.schema();
        let conditions: Vec<(Option<&LogicalExpr>, LogicalExpr)> = above
            .conditions
            .iter()
            .filter_map(|c| Some((c.origin, leaf_expr::over_columns(&c.expr, root, &columns)?)))
            .collect();
        let exprs: Vec<LogicalExpr> = conditions.iter().map(|(_, expr)| expr.clone()).collect();
        let Some(now) = partitions_now(leaves, root, &exprs, self.storage, self.params)? else {
            return Ok(None);
        };
        note_pruning(now.total, now.scans.len());
        // A condition every partition checks needs no check above.
        let mut pushed = Vec::new();
        if !above.in_place {
            for (origin, expr) in conditions {
                if leaf_expr::is_repeatable(&expr) {
                    self.moved.borrow_mut().extend(origin.map(std::ptr::from_ref));
                    pushed.push(expr);
                }
            }
        }
        let pushed = leaf_expr::all_of(pushed);
        let scans = now.scans.into_iter().map(|(_, scan)| narrowed(scan, pushed.as_ref()));
        Ok(Some(append(scans.collect()).unwrap_or_else(|| {
            // Every partition is excluded: no row, with the table's columns.
            no_rows(unmarked(template.plan.clone()))
        })))
    }

    fn rewrite<'p>(&self, plan: &'p LogicalPlan, above: &Above<'p>) -> Result<Option<LogicalPlan>> {
        if matches!(
            plan,
            LogicalPlan::Union { .. } | LogicalPlan::Intersect { .. } | LogicalPlan::Except { .. }
        ) {
            self.rewrite_set_op_spine(plan, above)
        } else {
            self.rewrite_non_set_op(plan, above)
        }
    }

    fn collect_pure_marked_unions<'a>(root: &'a LogicalPlan) -> HashSet<*const LogicalPlan> {
        enum Task<'b> {
            Visit(&'b LogicalPlan),
            JoinUnion(&'b LogicalPlan),
        }
        let mut pure_nodes = HashSet::new();
        let mut node_root: HashMap<*const LogicalPlan, Option<&'a str>> = HashMap::new();
        let mut stack = vec![Task::Visit(root)];
        while let Some(task) = stack.pop() {
            match task {
                Task::Visit(plan) => match plan {
                    LogicalPlan::Union { left, right, all: true } => {
                        stack.push(Task::JoinUnion(plan));
                        stack.push(Task::Visit(right));
                        stack.push(Task::Visit(left));
                    }
                    LogicalPlan::Union { left, right, all: false }
                    | LogicalPlan::Intersect { left, right, .. }
                    | LogicalPlan::Except { left, right, .. } => {
                        stack.push(Task::Visit(right));
                        stack.push(Task::Visit(left));
                    }
                    other => {
                        let r = leaf_of(other)
                            .and_then(|leaf| leaf.alias.and_then(|a| a.strip_prefix(PARTITIONS_OF)));
                        node_root.insert(std::ptr::from_ref(other), r);
                    }
                },
                Task::JoinUnion(plan) => {
                    if let LogicalPlan::Union { left, right, all: true } = plan {
                        let lr = node_root.get(&std::ptr::from_ref(&**left)).copied().flatten();
                        let rr = node_root.get(&std::ptr::from_ref(&**right)).copied().flatten();
                        let combined = match (lr, rr) {
                            (Some(a), Some(b)) if a == b => Some(a),
                            _ => None,
                        };
                        if combined.is_some() {
                            pure_nodes.insert(std::ptr::from_ref(plan));
                        }
                        node_root.insert(std::ptr::from_ref(plan), combined);
                    }
                }
            }
        }
        pure_nodes
    }

    #[inline(never)]
    fn rewrite_set_op_spine<'p>(
        &self,
        root: &'p LogicalPlan,
        above: &Above<'p>,
    ) -> Result<Option<LogicalPlan>> {
        enum SpineTask<'a> {
            Visit(&'a LogicalPlan),
            RebuildUnion {
                left: &'a LogicalPlan,
                right: &'a LogicalPlan,
                all: bool,
            },
            RebuildIntersect {
                left: &'a LogicalPlan,
                right: &'a LogicalPlan,
                all: bool,
            },
            RebuildExcept {
                left: &'a LogicalPlan,
                right: &'a LogicalPlan,
                all: bool,
            },
        }

        let pure_unions = Self::collect_pure_marked_unions(root);
        if matches!(root, LogicalPlan::Union { all: true, .. })
            && pure_unions.contains(&std::ptr::from_ref(root))
        {
            let mut leaves = Vec::new();
            if append_leaves(root, &mut leaves) {
                if let Some(root_name) = marked_root(&leaves) {
                    return self.current_scan(&leaves, root_name, above);
                }
            }
        }

        let empty_above = above.nothing();
        let mut stack = vec![SpineTask::Visit(root)];
        let mut out: Vec<Option<LogicalPlan>> = Vec::new();

        while let Some(task) = stack.pop() {
            match task {
                SpineTask::Visit(node) => match node {
                    LogicalPlan::Union { left, right, all } => {
                        if *all && pure_unions.contains(&std::ptr::from_ref(node)) {
                            let mut leaves = Vec::new();
                            if append_leaves(node, &mut leaves) {
                                if let Some(root_name) = marked_root(&leaves) {
                                    out.push(self.current_scan(&leaves, root_name, &empty_above)?);
                                    continue;
                                }
                            }
                        }
                        stack.push(SpineTask::RebuildUnion {
                            left,
                            right,
                            all: *all,
                        });
                        stack.push(SpineTask::Visit(right));
                        stack.push(SpineTask::Visit(left));
                    }
                    LogicalPlan::Intersect { left, right, all } => {
                        stack.push(SpineTask::RebuildIntersect {
                            left,
                            right,
                            all: *all,
                        });
                        stack.push(SpineTask::Visit(right));
                        stack.push(SpineTask::Visit(left));
                    }
                    LogicalPlan::Except { left, right, all } => {
                        stack.push(SpineTask::RebuildExcept {
                            left,
                            right,
                            all: *all,
                        });
                        stack.push(SpineTask::Visit(right));
                        stack.push(SpineTask::Visit(left));
                    }
                    other => {
                        out.push(self.rewrite_non_set_op(other, &empty_above)?);
                    }
                },
                SpineTask::RebuildUnion { left, right, all } => {
                    let r = out.pop().flatten();
                    let l = out.pop().flatten();
                    let combined = (l.is_some() || r.is_some()).then(|| LogicalPlan::Union {
                        left: Box::new(l.unwrap_or_else(|| left.clone())),
                        right: Box::new(r.unwrap_or_else(|| right.clone())),
                        all,
                    });
                    out.push(combined);
                }
                SpineTask::RebuildIntersect { left, right, all } => {
                    let r = out.pop().flatten();
                    let l = out.pop().flatten();
                    let combined = (l.is_some() || r.is_some()).then(|| LogicalPlan::Intersect {
                        left: Box::new(l.unwrap_or_else(|| left.clone())),
                        right: Box::new(r.unwrap_or_else(|| right.clone())),
                        all,
                    });
                    out.push(combined);
                }
                SpineTask::RebuildExcept { left, right, all } => {
                    let r = out.pop().flatten();
                    let l = out.pop().flatten();
                    let combined = (l.is_some() || r.is_some()).then(|| LogicalPlan::Except {
                        left: Box::new(l.unwrap_or_else(|| left.clone())),
                        right: Box::new(r.unwrap_or_else(|| right.clone())),
                        all,
                    });
                    out.push(combined);
                }
            }
        }

        Ok(out.pop().flatten())
    }

    #[inline(never)]
    fn rewrite_non_set_op<'p>(&self, plan: &'p LogicalPlan, above: &Above<'p>) -> Result<Option<LogicalPlan>> {
        // The scan of a partitioned table: one scan.
        if let Some(leaf) = leaf_of(plan) {
            if let Some(root) = leaf.alias.and_then(|a| a.strip_prefix(PARTITIONS_OF)) {
                return self.current_scan(&[leaf], root, above);
            }
            // A scan of an ordinary table.
            return Ok(None);
        }
        let below = |input: &'p LogicalPlan| self.rewrite(input, &above.nothing());
        // Both inputs of a node, when either changed.
        let both = |l: Option<LogicalPlan>, left: &LogicalPlan, r: Option<LogicalPlan>, right: &LogicalPlan| {
            (l.is_some() || r.is_some()).then(|| {
                (
                    Box::new(l.unwrap_or_else(|| left.clone())),
                    Box::new(r.unwrap_or_else(|| right.clone())),
                )
            })
        };
        Ok(match plan {
            LogicalPlan::Filter { input, predicate } => self.rewrite(input, &above.filtered(predicate))?.map(|input| {
                let moved = self.moved.borrow();
                let conjuncts = leaf_expr::conjuncts(predicate);
                let stays = |c: &&LogicalExpr| !moved.contains(&std::ptr::from_ref(*c));
                let left = if conjuncts.iter().all(stays) {
                    Some(predicate.clone())
                } else {
                    leaf_expr::all_of(conjuncts.into_iter().filter(stays).cloned())
                };
                match left {
                    Some(predicate) => LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    },
                    None => input,
                }
            }),
            LogicalPlan::Project {
                input,
                exprs,
                aliases,
                distinct,
                distinct_on,
                source_alias,
            } => {
                // `DISTINCT ON` keeps the first row of each group: which one that
                // is must not depend on a condition that is checked after it.
                let next = if distinct_on.is_some() {
                    above.nothing()
                } else {
                    above.projected(exprs, aliases, source_alias.as_deref())
                };
                self.rewrite(input, &next)?.map(|new| LogicalPlan::Project {
                    input: Box::new(new),
                    exprs: exprs.clone(),
                    aliases: aliases.clone(),
                    distinct: *distinct,
                    distinct_on: distinct_on.clone(),
                    source_alias: source_alias.clone(),
                })
            }
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                lateral,
            } => {
                let (left_whole, right_whole) = match join_type {
                    JoinType::Inner | JoinType::Cross => (true, true),
                    JoinType::Left => (true, false),
                    JoinType::Right => (false, true),
                    JoinType::Full => (false, false),
                };
                // The side an outer join fills up with NULLs has only its matches
                // in the result, and so have both sides of an inner join.
                let inner = matches!(join_type, JoinType::Inner);
                let left_above = above.joined(
                    left,
                    right,
                    on.as_ref(),
                    left_whole,
                    inner || matches!(join_type, JoinType::Right),
                );
                let right_above = if *lateral {
                    above.nothing()
                } else {
                    above.joined(
                        right,
                        left,
                        on.as_ref(),
                        right_whole,
                        inner || matches!(join_type, JoinType::Left),
                    )
                };
                let mut l = self.rewrite(left, &left_above)?;
                let mut r = self.rewrite(right, &right_above)?;
                if let Some(on) = on.as_ref().filter(|_| !*lateral) {
                    let (now_l, now_r) = (l.as_ref().unwrap_or(left), r.as_ref().unwrap_or(right));
                    if inner || matches!(join_type, JoinType::Left) {
                        if let Some(fewer) = reference_join::mirrors_only(now_r, now_l, on, self.storage)? {
                            r = Some(fewer);
                        }
                    }
                    let now_r = r.as_ref().unwrap_or(right);
                    if inner || matches!(join_type, JoinType::Right) {
                        if let Some(fewer) = reference_join::mirrors_only(now_l, now_r, on, self.storage)? {
                            l = Some(fewer);
                        }
                    }
                }
                both(l, left, r, right).map(|(left, right)| LogicalPlan::Join {
                    left,
                    right,
                    join_type: *join_type,
                    on: on.clone(),
                    lateral: *lateral,
                })
            }
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                having,
            } => below(input)?.map(|new| LogicalPlan::Aggregate {
                input: Box::new(new),
                group_by: group_by.clone(),
                aggr_exprs: aggr_exprs.clone(),
                having: having.clone(),
            }),
            LogicalPlan::Sort { input, exprs, asc } => self.rewrite(input, above)?.map(|new| LogicalPlan::Sort {
                input: Box::new(new),
                exprs: exprs.clone(),
                asc: asc.clone(),
            }),
            // Which rows a `LIMIT` lets through must not depend on a condition
            // that is checked after it.
            LogicalPlan::Limit {
                input,
                limit,
                offset,
                limit_param,
                offset_param,
            } => {
                let bounds = (
                    limited::bound(*limit, *limit_param, self.params),
                    limited::bound(*offset, *offset_param, self.params),
                );
                if let (Some(rows), Some(skipped), false) = (bounds.0, bounds.1, above.in_place) {
                    if limited::applies(input, rows, skipped, self.storage) {
                        // The executor takes it apart itself.
                        if !self.shown {
                            return Ok(None);
                        }
                        if let Some(scan) = limited::take_apart(input, rows, skipped, self.storage, self.params)? {
                            return Ok(Some(LogicalPlan::Limit {
                                input: Box::new(scan.shown()),
                                limit: *limit,
                                offset: *offset,
                                limit_param: *limit_param,
                                offset_param: *offset_param,
                            }));
                        }
                    }
                }
                below(input)?.map(|new| LogicalPlan::Limit {
                    input: Box::new(new),
                    limit: *limit,
                    offset: *offset,
                    limit_param: *limit_param,
                    offset_param: *offset_param,
                })
            }
            LogicalPlan::LockRows {
                input,
                tables,
                mode,
                wait_policy,
            } => {
                let next = Above {
                    conditions: Vec::new(),
                    in_place: true,
                };
                self.rewrite(input, &next)?.map(|new| LogicalPlan::LockRows {
                    input: Box::new(new),
                    tables: tables.clone(),
                    mode: *mode,
                    wait_policy: *wait_policy,
                })
            }
            LogicalPlan::ViewAsOwner { input, view, owner } => below(input)?.map(|new| LogicalPlan::ViewAsOwner {
                input: Box::new(new),
                view: view.clone(),
                owner: owner.clone(),
            }),
            LogicalPlan::With { ctes, query, recursive } => {
                let main = below(query)?;
                let mut changed = main.is_some();
                let mut new_ctes = Vec::with_capacity(ctes.len());
                for (name, cte, columns) in ctes {
                    let new = below(cte)?;
                    changed |= new.is_some();
                    new_ctes.push((
                        name.clone(),
                        Box::new(new.unwrap_or_else(|| (**cte).clone())),
                        columns.clone(),
                    ));
                }
                changed.then(|| LogicalPlan::With {
                    ctes: new_ctes,
                    query: Box::new(main.unwrap_or_else(|| (**query).clone())),
                    recursive: *recursive,
                })
            }
            _ => None,
        })
    }
}

/// `plan`'s columns without a row.
fn no_rows(plan: LogicalPlan) -> LogicalPlan {
    LogicalPlan::Limit {
        input: Box::new(plan),
        limit: 0,
        offset: 0,
        limit_param: None,
        offset_param: None,
    }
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
    fn first_leaf_is_marked(mut plan: &LogicalPlan) -> bool {
        while let LogicalPlan::Union { left, all: true, .. } = plan {
            plan = left;
        }
        matches!(
            plan,
            LogicalPlan::Scan { alias: Some(a), .. } | LogicalPlan::FilteredScan { alias: Some(a), .. }
                if a.starts_with(PARTITIONS_OF)
        )
    }
    if !first_leaf_is_marked(plan) {
        return Ok(None);
    }
    let mut leaves = Vec::new();
    if !append_leaves(plan, &mut leaves) {
        return Ok(None);
    }
    match marked_root(&leaves) {
        Some(root) => pass(storage, params, false).current_scan(&leaves, root, &Above::default()),
        None => Ok(None),
    }
}

fn pass<'a>(storage: &'a StorageEngine, params: &'a [Value], shown: bool) -> Pass<'a> {
    Pass {
        storage,
        params,
        shown,
        moved: RefCell::default(),
    }
}

/// `plan` with every scan of a partitioned table over the partitions the
/// table has now, without those its predicates on the partition key exclude,
/// with `params` bound. `None` when the plan stays as it is (always, for a
/// plan that scans no partitioned table). A scan under a `LIMIT` may keep its
/// marks: the executor reads it partition by partition ([`limited`]). An error
/// while reading the partition catalog leaves the plan as it is.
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
    pass(storage, params, false)
        .rewrite(plan, &Above::default())
        .ok()
        .flatten()
        .map(Box::new)
}

/// [`prune_plan`] for `EXPLAIN`: the plan as it runs, with a `LIMIT` over a
/// partitioned table written out as what it reads first (more follows only when
/// that gives too few rows).
#[inline(never)]
pub(crate) fn shown_plan(
    plan: &LogicalPlan,
    storage: Option<&StorageEngine>,
    params: &[Value],
) -> Option<Box<LogicalPlan>> {
    let storage = storage?;
    if !has_partition_scan(plan) {
        return None;
    }
    pass(storage, params, true)
        .rewrite(plan, &Above::default())
        .ok()
        .flatten()
        .map(Box::new)
}
