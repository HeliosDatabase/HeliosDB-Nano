//! `LIMIT` over a partitioned table, read partition by partition.
//!
//! The plain plan sorts or cuts what the append of all partitions gives, so it
//! reads every partition in full and no partition's index can serve the order.
//! Here every partition gives its own first rows in the order asked for, from its
//! own index when it has one (an HNSW graph for `ORDER BY v <=> q`, an ordered
//! index for `ORDER BY c`), and the rest of the query runs over the rows found.
//!
//! For a search in a `PARTITION BY VECTOR` table the partitions are read in
//! steps: the `helios.vector_nprobe` clusters nearest to the query first, and
//! further ones only while there are fewer rows than the query asks for. Which
//! rows a search finds depends on the clusters it reads, how many it finds does
//! not: it comes up short only when the table does.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::leaf_expr::{all_of, any_nested, conjuncts, is_repeatable, onto_leaf};
use super::{append, append_leaves, links_to_root, marked_root, narrowed, no_rows, partitions_now, Leaf};
use crate::sql::logical_plan::{BinaryOperator, LogicalExpr, LogicalPlan};
use crate::sql::partition::{PartitionBound, PartitionStrategy, VectorMetric};
use crate::storage::partition_catalog::{self as catalog, PartitionedTable};
use crate::storage::partition_vector::parse_vector_text;
use crate::storage::StorageEngine;
use crate::{DataType, Result, Schema, Value};

/// The most rows (`LIMIT` and `OFFSET` together) read this way. Every partition
/// may give that many, so for more the append is as good.
const MAX_ROWS: usize = 100_000;

/// The table name under which the rest of the query reads the rows found.
pub const ROWS: &str = "__heliosdb_partition_rows";

/// The value of a `LIMIT` or `OFFSET`: `written`, or the parameter it stands for.
/// `None` when the parameter is no row count (running the plan reports it).
pub(super) fn bound(written: usize, param: Option<usize>, params: &[Value]) -> Option<usize> {
    let Some(index) = param else {
        return Some(written);
    };
    let count = match params.get(index.checked_sub(1)?)? {
        Value::Null => return Some(written),
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        Value::String(text) => return text.parse().ok(),
        _ => return None,
    };
    Some(usize::try_from(count).unwrap_or(0))
}

/// How many rows the partitions together have to give, when that is few enough.
fn rows_wanted(limit: usize, offset: usize) -> Option<usize> {
    let wanted = limit.checked_add(offset)?;
    (limit > 0 && wanted <= MAX_ROWS).then_some(wanted)
}

/// What is under a `LIMIT`, when it can be read partition by partition: a scan
/// of a partitioned table below nothing but projections, conditions and one sort.
struct Shape<'p> {
    root: &'p str,
    leaves: Vec<Leaf<'p>>,
    /// The nodes from the `LIMIT` down to the scan, top first.
    chain: Vec<&'p LogicalPlan>,
    /// Every condition of `chain`, in the partitions' own columns, the one
    /// checked first first.
    conditions: Vec<LogicalExpr>,
    /// The sort of `chain`, in the partitions' own columns.
    order: Option<(Vec<LogicalExpr>, &'p [bool])>,
    /// The places in `order` of the vector distances the query sorts by under a name of its
    /// own (`v <-> q AS d … ORDER BY d`). A row without a vector then is a row like the others;
    /// one sorted by the distance itself is a neighbour or left out.
    named_distances: Vec<usize>,
    /// What the scan of a partition gives.
    columns: Arc<Schema>,
}

impl<'p> Shape<'p> {
    fn of(input: &'p LogicalPlan) -> Option<Self> {
        let mut chain: Vec<&'p LogicalPlan> = Vec::new();
        let mut node = input;
        let mut leaves = Vec::new();
        while !append_leaves(node, &mut leaves) {
            leaves.clear();
            chain.push(node);
            node = match node {
                LogicalPlan::Project {
                    input,
                    distinct: false,
                    distinct_on: None,
                    ..
                }
                | LogicalPlan::Filter { input, .. }
                | LogicalPlan::Sort { input, .. } => input,
                _ => return None,
            };
        }
        let root = marked_root(&leaves)?;
        let columns = leaves.first()?.plan.schema();
        if leaves.iter().any(|leaf| reads_history(leaf.plan)) {
            return None;
        }

        let mut conditions = Vec::new();
        let mut order = None;
        let mut named_distances = Vec::new();
        for (depth, node) in chain.iter().enumerate() {
            let below = chain.get(depth + 1..)?;
            let on_leaf = |expr: &LogicalExpr| onto_leaf(expr, below, root, &columns).filter(is_repeatable);
            match node {
                LogicalPlan::Filter { predicate, .. } => {
                    let own = conjuncts(predicate)
                        .into_iter()
                        .map(on_leaf)
                        .collect::<Option<Vec<_>>>()?;
                    // A node further down checks its conditions first.
                    conditions.splice(0..0, own);
                }
                LogicalPlan::Sort { exprs, asc, .. } => {
                    if order.is_some() || exprs.len() != asc.len() {
                        return None;
                    }
                    let keys = exprs.iter().map(on_leaf).collect::<Option<Vec<_>>>()?;
                    named_distances = exprs
                        .iter()
                        .zip(&keys)
                        .enumerate()
                        .filter(|(_, (expr, key))| !is_distance(expr) && is_distance(key))
                        .map(|(at, _)| at)
                        .collect();
                    order = Some((keys, asc.as_slice()));
                }
                LogicalPlan::Project { exprs, .. } => {
                    // What a window function or an aggregate shows on one row
                    // depends on all the others. And a value that every row of the
                    // table gets before the sort (`nextval(…)`) is not left out
                    // for some of them.
                    let sorted_above = order.is_some();
                    let whole = |e: &LogicalExpr| {
                        matches!(
                            e,
                            LogicalExpr::WindowFunction { .. } | LogicalExpr::AggregateFunction { .. }
                        )
                    };
                    if exprs
                        .iter()
                        .any(|e| any_nested(e, &whole) || (sorted_above && !is_repeatable(e)))
                    {
                        return None;
                    }
                }
                _ => return None,
            }
        }
        Some(Self {
            root,
            leaves,
            chain,
            conditions,
            order,
            named_distances,
            columns,
        })
    }

    /// The order of the rows of one partition. In a search for the nearest rows (`search`) the
    /// distance is left as it is, for the vector index. Any other distance with a name is a
    /// value like others: a `LIMIT` over a sort leaves out the rows without the distance it
    /// sorts by, unless it does not recognise it as one.
    fn order_of_partition(&self, search: bool) -> Option<(Vec<LogicalExpr>, &'p [bool])> {
        let (exprs, asc) = self.order.as_ref()?;
        let searched = search.then_some(first_key(exprs));
        let keys = exprs.iter().enumerate().map(|(at, key)| {
            if self.named_distances.contains(&at) && searched != Some(at) {
                LogicalExpr::Cast {
                    expr: Box::new(key.clone()),
                    data_type: DataType::Float8,
                }
            } else {
                key.clone()
            }
        });
        Some((keys.collect(), asc))
    }

    /// In a search for the nearest rows by a distance with a name: the condition of the rows
    /// without it, and their order.
    fn rows_without_distance(&self) -> Option<(LogicalExpr, Vec<LogicalExpr>, Vec<bool>)> {
        let (exprs, asc) = self.order_of_partition(true)?;
        let first = first_key(&exprs);
        if !self.named_distances.contains(&first) {
            return None;
        }
        let (exprs, asc) = (exprs.get(first..)?.split_first()?, asc.get(first..)?.split_first()?);
        let absent = LogicalExpr::IsNull {
            expr: Box::new(exprs.0.clone()),
            is_null: true,
        };
        Some((absent, exprs.1.to_vec(), asc.1.to_vec()))
    }
}

/// Where the first key of an order is: PostgreSQL's `ASC` puts NULLs last, which the planner
/// writes as two keys, `key IS NULL, key`. The key alone puts them first.
fn first_key(exprs: &[LogicalExpr]) -> usize {
    match exprs {
        [LogicalExpr::IsNull { expr, is_null: true }, key, ..] if **expr == *key => 1,
        _ => 0,
    }
}

/// Is `expr` the distance of two vectors, as the sort of the nearest rows has it?
fn is_distance(expr: &LogicalExpr) -> bool {
    matches!(
        expr,
        LogicalExpr::BinaryExpr {
            op: BinaryOperator::VectorCosineDistance
                | BinaryOperator::VectorL2Distance
                | BinaryOperator::VectorInnerProduct,
            ..
        }
    )
}

fn reads_history(leaf: &LogicalPlan) -> bool {
    match leaf {
        LogicalPlan::Scan { as_of, .. } | LogicalPlan::FilteredScan { as_of, .. } => as_of.is_some(),
        LogicalPlan::Filter { input, .. } => reads_history(input),
        _ => true,
    }
}

/// Is a `LIMIT limit OFFSET offset` over `input` read partition by partition?
pub(super) fn applies(input: &LogicalPlan, limit: usize, offset: usize, storage: &StorageEngine) -> bool {
    // The shard guard judges a statement by the plan it is given: it sees the
    // pruned one.
    rows_wanted(limit, offset).is_some() && !storage.shard_state().is_sharded_node() && Shape::of(input).is_some()
}

/// A `LIMIT` over a partitioned table, taken apart.
pub struct LimitedScan<'p> {
    /// What to read, a step at a time until there are enough rows: scans of one
    /// partition each, with the query's conditions and order, limited to the
    /// number of rows wanted.
    pub(crate) steps: Vec<Vec<LogicalPlan>>,
    /// How many partitions hold rows of the table.
    pub(crate) partitions: usize,
    /// Is there an `ORDER BY`? Without one, any rows do.
    pub(crate) ordered: bool,
    /// The column searched, when there is more than one step. A row without a
    /// vector is no neighbour: it does not count as found.
    pub(crate) searched: Option<usize>,
    /// The columns of the rows found.
    pub(crate) columns: Arc<Schema>,
    /// The table's name.
    root: &'p str,
    chain: Vec<&'p LogicalPlan>,
}

impl LimitedScan<'_> {
    /// The query, without its conditions and its `LIMIT`, over the rows `base`
    /// gives.
    pub(crate) fn over(&self, base: LogicalPlan) -> LogicalPlan {
        self.chain.iter().rev().fold(base, |input, node| match node {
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
            LogicalPlan::Sort { exprs, asc, .. } => LogicalPlan::Sort {
                input: Box::new(input),
                exprs: exprs.clone(),
                asc: asc.clone(),
            },
            _ => input,
        })
    }

    /// The query over the rows found, which it reads as the table [`ROWS`].
    pub(crate) fn rest(&self, limit: usize, offset: usize) -> LogicalPlan {
        LogicalPlan::Limit {
            input: Box::new(self.over(LogicalPlan::Scan {
                table_name: ROWS.to_string(),
                alias: Some(self.root.to_string()),
                schema: Arc::clone(&self.columns),
                projection: None,
                as_of: None,
            })),
            limit,
            offset,
            limit_param: None,
            offset_param: None,
        }
    }

    /// The query with its first step written out, for `EXPLAIN`.
    pub(super) fn shown(&self) -> LogicalPlan {
        let first = self.steps.first().cloned().unwrap_or_default();
        let read: HashSet<&str> = first.iter().filter_map(scanned_table).collect();
        super::note_pruning(self.partitions, read.len());
        let base = append(first).unwrap_or_else(|| {
            no_rows(LogicalPlan::Scan {
                table_name: self.root.to_string(),
                alias: None,
                schema: Arc::clone(&self.columns),
                projection: None,
                as_of: None,
            })
        });
        self.over(base)
    }
}

/// `LIMIT limit OFFSET offset` over `input`, taken apart. `None` when it is not
/// read partition by partition.
#[inline(never)]
pub fn take_apart<'p>(
    input: &'p LogicalPlan,
    limit: usize,
    offset: usize,
    storage: &StorageEngine,
    params: &[Value],
) -> Result<Option<LimitedScan<'p>>> {
    let Some(wanted) = rows_wanted(limit, offset) else {
        return Ok(None);
    };
    if storage.shard_state().is_sharded_node() {
        return Ok(None);
    }
    let Some(shape) = Shape::of(input) else {
        return Ok(None);
    };
    let Some(now) = partitions_now(&shape.leaves, shape.root, &shape.conditions, storage, params)? else {
        return Ok(None);
    };
    let search = shape
        .order
        .as_ref()
        .and_then(|(exprs, asc)| Search::of(exprs, asc, &shape.columns, params));
    let mut probes = search.as_ref().map(|search| search.probes(storage));

    let condition = all_of(shape.conditions.iter().cloned());
    let limited = |input: LogicalPlan| LogicalPlan::Limit {
        input: Box::new(input),
        limit: wanted,
        offset: 0,
        limit_param: None,
        offset_param: None,
    };
    let sorted = |input: LogicalPlan, exprs: Vec<LogicalExpr>, asc: &[bool]| {
        if exprs.is_empty() {
            return input;
        }
        LogicalPlan::Sort {
            input: Box::new(input),
            exprs,
            asc: asc.to_vec(),
        }
    };
    let order = shape.order_of_partition(search.is_some());
    let without = search.as_ref().and_then(|_| shape.rows_without_distance());
    let mut without_distance: Vec<LogicalPlan> = Vec::new();
    let mut steps: Vec<Vec<LogicalPlan>> = Vec::new();
    for (partition, scan) in now.scans {
        let step = match &mut probes {
            Some(probes) => probes.step_of(&partition, &now.table)?,
            None => 0,
        };
        if let Some((absent, exprs, asc)) = &without {
            let rows = narrowed(scan.clone(), all_of(condition.iter().chain([absent]).cloned()).as_ref());
            without_distance.push(limited(sorted(rows, exprs.clone(), asc)));
        }
        let filtered = narrowed(scan, condition.as_ref());
        let part = match &order {
            Some((exprs, asc)) => sorted(filtered, exprs.clone(), asc),
            None => filtered,
        };
        if steps.len() <= step {
            steps.resize_with(step + 1, Vec::new);
        }
        if let Some(step) = steps.get_mut(step) {
            step.push(limited(part));
        }
    }
    // Where they come last, they are only wanted when there are not enough others.
    let come_first = matches!(&shape.order, Some((exprs, _)) if first_key(exprs) == 0);
    match steps.first_mut() {
        Some(first) if come_first => first.append(&mut without_distance),
        _ => steps.push(without_distance),
    }
    steps.retain(|step| !step.is_empty());
    Ok(Some(LimitedScan {
        searched: search.filter(|_| steps.len() > 1).map(|search| search.column_at),
        steps,
        partitions: now.total,
        ordered: shape.order.is_some(),
        columns: shape.columns,
        root: shape.root,
        chain: shape.chain,
    }))
}

/// The table that the scan of one partition reads.
pub fn scanned_table(part: &LogicalPlan) -> Option<&str> {
    match part {
        LogicalPlan::Scan { table_name, .. } | LogicalPlan::FilteredScan { table_name, .. } => Some(table_name),
        LogicalPlan::Limit { input, .. } | LogicalPlan::Sort { input, .. } | LogicalPlan::Filter { input, .. } => {
            scanned_table(input)
        }
        _ => None,
    }
}

/// `ORDER BY <vector column> <distance> <constant>`: a search for the nearest
/// rows.
struct Search {
    column: String,
    column_at: usize,
    metric: VectorMetric,
    query: Vec<f32>,
}

impl Search {
    fn of(exprs: &[LogicalExpr], asc: &[bool], columns: &Schema, params: &[Value]) -> Option<Self> {
        let first = first_key(exprs);
        let (key, directions) = (exprs.get(first)?, asc.get(..=first)?);
        if directions.contains(&false) {
            return None;
        }
        let LogicalExpr::BinaryExpr { left, op, right } = key else {
            return None;
        };
        let metric = match op {
            BinaryOperator::VectorCosineDistance => VectorMetric::Cosine,
            BinaryOperator::VectorL2Distance => VectorMetric::L2,
            BinaryOperator::VectorInnerProduct => VectorMetric::Ip,
            _ => return None,
        };
        let (column, query) = match (left.as_ref(), right.as_ref()) {
            (LogicalExpr::Column { name, .. }, constant) | (constant, LogicalExpr::Column { name, .. }) => {
                (name.clone(), vector_constant(constant, params)?)
            }
            _ => return None,
        };
        Some(Self {
            column_at: columns.columns.iter().position(|c| c.name == column)?,
            column,
            metric,
            query,
        })
    }

    fn probes<'s>(&'s self, storage: &'s StorageEngine) -> Probes<'s> {
        Probes {
            search: self,
            storage,
            steps: HashMap::new(),
        }
    }
}

/// `expr` as a vector, when it is a constant.
fn vector_constant(expr: &LogicalExpr, params: &[Value]) -> Option<Vec<f32>> {
    let value = match expr {
        LogicalExpr::Literal(value) => value,
        LogicalExpr::Cast { expr, .. } => return vector_constant(expr, params),
        LogicalExpr::Parameter { index } => params.get(index.checked_sub(1)?)?,
        _ => return None,
    };
    match value {
        Value::Vector(vector) => Some(vector.clone()),
        Value::String(text) => parse_vector_text(text),
        _ => None,
    }
}

/// In which step a search reads each partition.
struct Probes<'s> {
    search: &'s Search,
    storage: &'s StorageEngine,
    /// For each table partitioned by the column searched, by the same distance:
    /// the step of each of its clusters that is not read in the first one.
    steps: HashMap<String, HashMap<u32, usize>>,
}

impl Probes<'_> {
    /// The step in which `partition`, a leaf of `root`, is read.
    fn step_of(&mut self, partition: &str, root: &PartitionedTable) -> Result<usize> {
        // The clusters are main's, and a branch keeps the partitions it forked
        // with: it reads them all.
        if self.storage.is_branch_active() {
            return Ok(0);
        }
        let mut step = 0;
        for (child, parent) in links_to_root(self.storage, partition, &root.name)? {
            let Some(level) = catalog::partitioned_table(self.storage, &parent)? else {
                continue;
            };
            if level.key.strategy != PartitionStrategy::Vector {
                continue;
            }
            if let Some(PartitionBound::VectorCluster { cluster_id }) = level.partition(&child).map(|p| &p.bound) {
                let search = self.search;
                let steps = self
                    .steps
                    .entry(parent)
                    .or_insert_with(|| later_clusters(&level, search));
                step = step.max(steps.get(cluster_id).copied().unwrap_or(0));
            }
        }
        Ok(step)
    }
}

/// The clusters of `table` that `search` does not read in its first step, each
/// with the step it is read in. Each step reads twice as many as the one before.
fn later_clusters(table: &PartitionedTable, search: &Search) -> HashMap<u32, usize> {
    let mut later = HashMap::new();
    if let (Some(spec), Some(centroids)) = (&table.vector_spec, &table.centroids) {
        // In a snapshot from before the last rows moved, they are where they were then.
        let as_it_was = catalog::current_read_snapshot_ts().is_some_and(|ts| ts < centroids.settled_at);
        if spec.metric == search.metric && spec.column.eq_ignore_ascii_case(&search.column) && !as_it_was {
            let first = crate::sql::params::vector_nprobe()
                .unwrap_or(spec.nprobe_default as usize)
                .saturating_add(usize::from(spec.boundary_replication > 0))
                .max(1);
            let ranked = centroids.by_distance(spec.metric, &search.query);
            for (rank, cluster) in ranked.into_iter().enumerate() {
                let step = (rank / first + 1).ilog2() as usize;
                if step > 0 && centroids.unsettled.binary_search(&cluster).is_err() {
                    later.insert(cluster, step);
                }
            }
        }
    }
    later
}
