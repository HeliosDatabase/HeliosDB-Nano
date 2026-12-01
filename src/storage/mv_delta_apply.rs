//! Incremental Materialized View Delta Application Engine
//!
//! Applies durable `mv_delta::DeltaSet` streams directly to an existing
//! materialized view's backing table (`__mv_<view_name>`) for supported
//! relational shapes:
//! 1. Single-table projection and filter (`SELECT ... FROM t [WHERE ...]`)
//! 2. Inner equi-joins (`SELECT ... FROM l INNER JOIN r ON l.k = r.k [WHERE ...]`)
//! 3. Single-table grouped `COUNT`, `SUM`, `MIN`, `MAX` (`GROUP BY ...`)
//!
//! Unsupported plan shapes (`LEFT/RIGHT/FULL/CROSS JOIN`, `LATERAL`, `DISTINCT`,
//! `HAVING`, `AVG`/`ARRAY_AGG`/`STRING_AGG`/`JSON_AGG`, set operations, `LIMIT`,
//! `ORDER BY`, window functions, subqueries, `AS OF`, or volatile expressions)
//! return [`IncrementalOutcome::Fallback`] with a human-readable reason so the
//! caller falls back to an atomic full refresh and records the reason in
//! `hdb_materialized_views.last_refresh_mode`.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use rust_decimal::Decimal;

use super::mv_delta::{DeltaOperation, DeltaSet};
use super::{MaterializedViewCatalog, StorageEngine};
use crate::sql::executor::aggregate::AggregateOperator;
use crate::sql::executor::compare_values;
use crate::sql::logical_plan::{AggregateFunction, BinaryOperator, JoinType, LogicalExpr, LogicalPlan};
use crate::sql::Evaluator;
use crate::{Error, Result, Schema, Tuple, Value};

/// Result of attempting an incremental materialized view refresh.
pub enum IncrementalOutcome {
    /// Incremental delta application succeeded and produced the new view rows.
    Applied { tuples: Vec<Tuple>, deltas_processed: u64 },
    /// Plan shape or state requires falling back to a full refresh, with reason.
    Fallback(&'static str),
}

/// Deterministic total-order wrapper around a tuple's values for multiset and group maps.
#[derive(Clone, Debug)]
struct RowBagKey(Vec<Value>);

impl PartialEq for RowBagKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for RowBagKey {}

impl PartialOrd for RowBagKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RowBagKey {
    fn cmp(&self, other: &Self) -> Ordering {
        for (a, b) in self.0.iter().zip(&other.0) {
            let ord = compare_values(a, b);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        self.0.len().cmp(&other.0.len())
    }
}

fn bag_insert(bag: &mut BTreeMap<RowBagKey, usize>, values: Vec<Value>, count: usize) {
    if count == 0 {
        return;
    }
    *bag.entry(RowBagKey(values)).or_insert(0) += count;
}

fn bag_remove(bag: &mut BTreeMap<RowBagKey, usize>, values: &[Value], count: usize) -> bool {
    if count == 0 {
        return true;
    }
    let key = RowBagKey(values.to_vec());
    let Some(cur) = bag.get_mut(&key) else {
        return false;
    };
    if *cur < count {
        return false;
    }
    *cur -= count;
    if *cur == 0 {
        bag.remove(&key);
    }
    true
}

fn bag_to_tuples(bag: BTreeMap<RowBagKey, usize>) -> Vec<Tuple> {
    let total: usize = bag.values().copied().sum();
    let mut out = Vec::with_capacity(total);
    for (RowBagKey(vals), count) in bag {
        for _ in 0..count {
            out.push(Tuple::new(vals.clone()));
        }
    }
    out
}

#[derive(Clone)]
struct ScanSpec {
    table_name: String,
    source_name: String,
    base_schema_with_source: Arc<Schema>,
    scan_predicate: Option<LogicalExpr>,
    projection: Option<Vec<usize>>,
    projected_schema: Arc<Schema>,
}

impl ScanSpec {
    fn from_plan(plan: &LogicalPlan) -> std::result::Result<(Self, Vec<LogicalExpr>), &'static str> {
        let mut filters = Vec::new();
        let mut cur = plan;
        while let LogicalPlan::Filter { input, predicate } = cur {
            if !expr_is_pure(predicate) {
                return Err("volatile_or_subquery_filter");
            }
            filters.push(predicate.clone());
            cur = input.as_ref();
        }
        filters.reverse();

        match cur {
            LogicalPlan::Scan {
                table_name,
                alias,
                schema,
                projection,
                as_of,
            } => {
                if as_of.is_some() {
                    return Err("time_travel_scan");
                }
                Self::build(table_name, alias.as_ref(), schema, projection.clone(), None).map(|spec| (spec, filters))
            }
            LogicalPlan::FilteredScan {
                table_name,
                alias,
                schema,
                projection,
                predicate,
                as_of,
            } => {
                if as_of.is_some() {
                    return Err("time_travel_scan");
                }
                if let Some(pred) = predicate {
                    if !expr_is_pure(pred) {
                        return Err("volatile_or_subquery_filter");
                    }
                }
                Self::build(
                    table_name,
                    alias.as_ref(),
                    schema,
                    projection.clone(),
                    predicate.clone(),
                )
                .map(|spec| (spec, filters))
            }
            LogicalPlan::Join { join_type, .. } => match join_type {
                JoinType::Left | JoinType::Right | JoinType::Full | JoinType::Cross => Err("outer_or_cross_join"),
                JoinType::Inner => Err("nested_multi_way_join"),
            },
            LogicalPlan::Union { .. } | LogicalPlan::Intersect { .. } | LogicalPlan::Except { .. } => {
                Err("set_operation")
            }
            LogicalPlan::Sort { .. } | LogicalPlan::Limit { .. } => Err("order_or_limit"),
            LogicalPlan::TableFunction { .. } => Err("table_function"),
            _ => Err("unsupported_plan_shape"),
        }
    }

    fn build(
        table_name: &str,
        alias: Option<&String>,
        schema: &Arc<Schema>,
        projection: Option<Vec<usize>>,
        scan_predicate: Option<LogicalExpr>,
    ) -> std::result::Result<Self, &'static str> {
        let source_name = alias.cloned().unwrap_or_else(|| table_name.to_string());
        let mut base = (**schema).clone();
        for col in &mut base.columns {
            col.source_table = Some(source_name.clone());
            col.source_table_name = Some(table_name.to_string());
        }
        let projected_cols = if let Some(ref indices) = projection {
            let mut cols = Vec::with_capacity(indices.len());
            for &idx in indices {
                let col = base.columns.get(idx).ok_or("scan_projection_out_of_bounds")?.clone();
                cols.push(col);
            }
            cols
        } else {
            base.columns.clone()
        };
        Ok(Self {
            table_name: table_name.to_string(),
            source_name,
            base_schema_with_source: Arc::new(base),
            scan_predicate,
            projection,
            projected_schema: Arc::new(Schema {
                columns: projected_cols,
            }),
        })
    }

    fn eval_scan_and_filters(&self, full_tuple: &Tuple, outer_filters: &[LogicalExpr]) -> Result<Option<Tuple>> {
        if let Some(ref pred) = self.scan_predicate {
            let eval = Evaluator::new(Arc::clone(&self.base_schema_with_source));
            if !matches!(eval.evaluate(pred, full_tuple)?, Value::Boolean(true)) {
                return Ok(None);
            }
        }
        let projected = if let Some(ref indices) = self.projection {
            let mut vals = Vec::with_capacity(indices.len());
            for &idx in indices {
                let v = full_tuple
                    .values
                    .get(idx)
                    .cloned()
                    .ok_or_else(|| Error::storage("MV delta tuple shorter than base table projection"))?;
                vals.push(v);
            }
            Tuple::new(vals)
        } else {
            Tuple::new(full_tuple.values.clone())
        };

        if !outer_filters.is_empty() {
            let eval = Evaluator::new(Arc::clone(&self.projected_schema));
            for filt in outer_filters {
                if !matches!(eval.evaluate(filt, &projected)?, Value::Boolean(true)) {
                    return Ok(None);
                }
            }
        }
        Ok(Some(projected))
    }
}

enum IncrementalPlan {
    SingleTable {
        scan: ScanSpec,
        filters: Vec<LogicalExpr>,
        project_exprs: Option<Vec<LogicalExpr>>,
    },
    InnerJoin {
        left: ScanSpec,
        left_filters: Vec<LogicalExpr>,
        right: ScanSpec,
        right_filters: Vec<LogicalExpr>,
        equi_pairs: Vec<(LogicalExpr, LogicalExpr)>,
        on_expr: LogicalExpr,
        outer_filters: Vec<LogicalExpr>,
        project_exprs: Option<Vec<LogicalExpr>>,
    },
    GroupedAggregate {
        scan: ScanSpec,
        filters: Vec<LogicalExpr>,
        group_by: Vec<LogicalExpr>,
        aggr_exprs: Vec<LogicalExpr>,
        agg_specs: Vec<AggSpec>,
        row_count_agg_idx: usize,
        agg_output_schema: Arc<Schema>,
        group_mv_pos: Vec<usize>,
        agg_mv_pos: Vec<usize>,
        project_exprs: Option<Vec<LogicalExpr>>,
    },
}

#[derive(Clone)]
enum AggKind {
    CountStar,
    CountExpr(LogicalExpr),
    Sum {
        arg: LogicalExpr,
        non_null_count_agg_idx: usize,
    },
    Min(LogicalExpr),
    Max(LogicalExpr),
}

#[derive(Clone)]
struct AggSpec {
    kind: AggKind,
}

fn expr_is_pure(expr: &LogicalExpr) -> bool {
    match expr {
        LogicalExpr::Literal(_)
        | LogicalExpr::Column { .. }
        | LogicalExpr::BoundColumn { .. }
        | LogicalExpr::Wildcard => true,
        LogicalExpr::BinaryExpr { left, right, .. }
        | LogicalExpr::ArraySubscript {
            array: left,
            index: right,
        } => expr_is_pure(left) && expr_is_pure(right),
        LogicalExpr::UnaryExpr { expr: inner, .. }
        | LogicalExpr::Cast { expr: inner, .. }
        | LogicalExpr::IsNull { expr: inner, .. }
        | LogicalExpr::InSet { expr: inner, .. } => expr_is_pure(inner),
        LogicalExpr::Between { expr: e, low, high, .. } => expr_is_pure(e) && expr_is_pure(low) && expr_is_pure(high),
        LogicalExpr::InList { expr: e, list, .. } => expr_is_pure(e) && list.iter().all(expr_is_pure),
        LogicalExpr::Case {
            expr: op,
            when_then,
            else_result,
        } => {
            op.as_deref().is_none_or(expr_is_pure)
                && when_then.iter().all(|(w, t)| expr_is_pure(w) && expr_is_pure(t))
                && else_result.as_deref().is_none_or(expr_is_pure)
        }
        LogicalExpr::Tuple { items } => items.iter().all(expr_is_pure),
        LogicalExpr::ScalarFunction { fun, args } => {
            let lower = fun.to_ascii_lowercase();
            let volatile = matches!(
                lower.as_str(),
                "random"
                    | "gen_random_uuid"
                    | "uuid_generate_v4"
                    | "now"
                    | "current_timestamp"
                    | "current_date"
                    | "current_time"
                    | "clock_timestamp"
                    | "statement_timestamp"
                    | "transaction_timestamp"
                    | "embed"
                    | "generate"
                    | "code_embed"
                    | "nextval"
                    | "setval"
                    | "currval"
                    | "lastval"
            );
            !volatile && args.iter().all(expr_is_pure)
        }
        LogicalExpr::AggregateFunction { args, .. } => args.iter().all(expr_is_pure),
        _ => false,
    }
}

fn expr_refs_only_schema(expr: &LogicalExpr, schema: &Schema, other_schema: &Schema) -> bool {
    match expr {
        LogicalExpr::Literal(_) => true,
        LogicalExpr::Column { table, name } => {
            let in_target = schema.get_qualified_column_index(table.as_deref(), name).is_some();
            let in_other = other_schema
                .get_qualified_column_index(table.as_deref(), name)
                .is_some();
            in_target && !in_other
        }
        LogicalExpr::Cast { expr: inner, .. } | LogicalExpr::UnaryExpr { expr: inner, .. } => {
            expr_refs_only_schema(inner, schema, other_schema)
        }
        LogicalExpr::BinaryExpr { left, right, .. } => {
            expr_refs_only_schema(left, schema, other_schema) && expr_refs_only_schema(right, schema, other_schema)
        }
        _ => false,
    }
}

fn collect_equi_pairs(
    expr: &LogicalExpr,
    left_schema: &Schema,
    right_schema: &Schema,
    out: &mut Vec<(LogicalExpr, LogicalExpr)>,
) {
    match expr {
        LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            collect_equi_pairs(left, left_schema, right_schema, out);
            collect_equi_pairs(right, left_schema, right_schema, out);
        }
        LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            if expr_refs_only_schema(left, left_schema, right_schema)
                && expr_refs_only_schema(right, right_schema, left_schema)
                && !matches!(left.as_ref(), LogicalExpr::Literal(_))
                && !matches!(right.as_ref(), LogicalExpr::Literal(_))
            {
                out.push(((**left).clone(), (**right).clone()));
            } else if expr_refs_only_schema(left, right_schema, left_schema)
                && expr_refs_only_schema(right, left_schema, right_schema)
                && !matches!(left.as_ref(), LogicalExpr::Literal(_))
                && !matches!(right.as_ref(), LogicalExpr::Literal(_))
            {
                out.push(((**right).clone(), (**left).clone()));
            }
        }
        _ => {}
    }
}

fn compile_plan(plan: &LogicalPlan) -> std::result::Result<IncrementalPlan, &'static str> {
    let (project_exprs, body) = match plan {
        LogicalPlan::Project {
            input,
            exprs,
            distinct,
            distinct_on,
            ..
        } => {
            if *distinct || distinct_on.is_some() {
                return Err("distinct_projection");
            }
            if !exprs.iter().all(expr_is_pure) {
                return Err("volatile_or_subquery_projection");
            }
            (Some(exprs.clone()), input.as_ref())
        }
        other => (None, other),
    };

    // Check for Grouped Aggregate
    if let LogicalPlan::Aggregate {
        input,
        group_by,
        aggr_exprs,
        having,
    } = body
    {
        if having.is_some() {
            return Err("aggregate_having");
        }
        if group_by.is_empty() {
            return Err("ungrouped_scalar_aggregate");
        }
        if !group_by.iter().all(expr_is_pure) {
            return Err("volatile_group_by");
        }
        let (scan, filters) = ScanSpec::from_plan(input)?;
        let agg_output_schema = AggregateOperator::output_schema(group_by, aggr_exprs, &scan.projected_schema);

        // Map every group_i and agg_j to a column position in the MV output tuple.
        let mut group_mv_pos = Vec::with_capacity(group_by.len());
        let mut agg_mv_pos = Vec::with_capacity(aggr_exprs.len());
        if let Some(ref p_exprs) = project_exprs {
            for i in 0..group_by.len() {
                let target = format!("group_{i}");
                let pos = p_exprs
                    .iter()
                    .position(|e| {
                        matches!(
                            e,
                            LogicalExpr::Column { table: None, name } if name == &target
                        )
                    })
                    .ok_or("projected_away_group_key")?;
                group_mv_pos.push(pos);
            }
            for j in 0..aggr_exprs.len() {
                let target = format!("agg_{j}");
                let pos = p_exprs
                    .iter()
                    .position(|e| {
                        matches!(
                            e,
                            LogicalExpr::Column { table: None, name } if name == &target
                        )
                    })
                    .ok_or("compound_or_missing_aggregate_projection")?;
                agg_mv_pos.push(pos);
            }
        } else {
            for i in 0..group_by.len() {
                group_mv_pos.push(i);
            }
            for j in 0..aggr_exprs.len() {
                agg_mv_pos.push(group_by.len() + j);
            }
        }

        // First pass: validate aggregate functions and find COUNT(*) / non-null COUNT slots.
        let mut row_count_agg_idx: Option<usize> = None;
        for (j, expr) in aggr_exprs.iter().enumerate() {
            let LogicalExpr::AggregateFunction { fun, args, distinct } = expr else {
                return Err("non_aggregate_in_aggr_exprs");
            };
            if *distinct {
                return Err("distinct_aggregate");
            }
            if args.len() != 1 {
                return Err("ordered_or_multi_arg_aggregate");
            }
            let Some(arg) = args.first() else {
                return Err("empty_aggregate_args");
            };
            if !expr_is_pure(arg) {
                return Err("volatile_aggregate_arg");
            }
            if matches!(fun, AggregateFunction::Count) {
                if matches!(arg, LogicalExpr::Wildcard) {
                    row_count_agg_idx = Some(j);
                } else if row_count_agg_idx.is_none() && expr_is_not_null_column(arg, &scan.projected_schema) {
                    row_count_agg_idx = Some(j);
                }
            }
        }
        let Some(row_count_agg_idx) = row_count_agg_idx else {
            return Err("grouped_agg_requires_count");
        };

        // Second pass: build AggSpecs (linking SUM to a matching non-null COUNT slot).
        let mut agg_specs = Vec::with_capacity(aggr_exprs.len());
        for expr in aggr_exprs {
            let LogicalExpr::AggregateFunction { fun, args, .. } = expr else {
                return Err("non_aggregate_in_aggr_exprs");
            };
            let Some(arg) = args.first() else {
                return Err("empty_aggregate_args");
            };
            let kind = match fun {
                AggregateFunction::Count => {
                    if matches!(arg, LogicalExpr::Wildcard) {
                        AggKind::CountStar
                    } else {
                        AggKind::CountExpr(arg.clone())
                    }
                }
                AggregateFunction::Sum => {
                    let count_idx = if expr_is_not_null_column(arg, &scan.projected_schema) {
                        Some(row_count_agg_idx)
                    } else {
                        aggr_exprs.iter().position(|other| {
                            matches!(
                                other,
                                LogicalExpr::AggregateFunction {
                                    fun: AggregateFunction::Count,
                                    args: oargs,
                                    distinct: false,
                                } if oargs.first() == Some(arg)
                            )
                        })
                    };
                    let Some(non_null_count_agg_idx) = count_idx else {
                        return Err("sum_without_matching_count");
                    };
                    AggKind::Sum {
                        arg: arg.clone(),
                        non_null_count_agg_idx,
                    }
                }
                AggregateFunction::Min => AggKind::Min(arg.clone()),
                AggregateFunction::Max => AggKind::Max(arg.clone()),
                AggregateFunction::Avg => return Err("avg_aggregate"),
                AggregateFunction::JsonAgg | AggregateFunction::ArrayAgg | AggregateFunction::StringAgg { .. } => {
                    return Err("collection_aggregate")
                }
                AggregateFunction::AnyValue => return Err("any_value_aggregate"),
            };
            agg_specs.push(AggSpec { kind });
        }

        return Ok(IncrementalPlan::GroupedAggregate {
            scan,
            filters,
            group_by: group_by.clone(),
            aggr_exprs: aggr_exprs.clone(),
            agg_specs,
            row_count_agg_idx,
            agg_output_schema,
            group_mv_pos,
            agg_mv_pos,
            project_exprs,
        });
    }

    // Peel outer filters above Join or Scan
    let mut outer_filters = Vec::new();
    let mut cur = body;
    while let LogicalPlan::Filter { input, predicate } = cur {
        if !expr_is_pure(predicate) {
            return Err("volatile_or_subquery_filter");
        }
        outer_filters.push(predicate.clone());
        cur = input.as_ref();
    }
    outer_filters.reverse();

    if let LogicalPlan::Join {
        left,
        right,
        join_type,
        on,
        lateral,
    } = cur
    {
        if *lateral {
            return Err("lateral_join");
        }
        if *join_type != JoinType::Inner {
            return Err("outer_or_cross_join");
        }
        let Some(on_expr) = on.as_ref() else {
            return Err("join_without_on");
        };
        if !expr_is_pure(on_expr) {
            return Err("volatile_or_subquery_join_on");
        }
        let (left_spec, left_filters) = ScanSpec::from_plan(left)?;
        let (right_spec, right_filters) = ScanSpec::from_plan(right)?;
        if left_spec.source_name == right_spec.source_name {
            return Err("unaliased_self_join");
        }
        let mut equi_pairs = Vec::new();
        collect_equi_pairs(
            on_expr,
            &left_spec.projected_schema,
            &right_spec.projected_schema,
            &mut equi_pairs,
        );
        if equi_pairs.is_empty() {
            return Err("non_equi_join");
        }
        return Ok(IncrementalPlan::InnerJoin {
            left: left_spec,
            left_filters,
            right: right_spec,
            right_filters,
            equi_pairs,
            on_expr: on_expr.clone(),
            outer_filters,
            project_exprs,
        });
    }

    let (scan, mut scan_filters) = ScanSpec::from_plan(cur)?;
    scan_filters.extend(outer_filters);
    Ok(IncrementalPlan::SingleTable {
        scan,
        filters: scan_filters,
        project_exprs,
    })
}

fn expr_is_not_null_column(expr: &LogicalExpr, schema: &Schema) -> bool {
    match expr {
        LogicalExpr::Column { table, name } => schema
            .get_qualified_column_index(table.as_deref(), name)
            .and_then(|idx| schema.columns.get(idx))
            .is_some_and(|col| !col.nullable),
        _ => false,
    }
}

/// Check whether `plan` is supported for incremental maintenance without applying deltas.
pub fn check_incremental_plan_support(plan: &LogicalPlan) -> std::result::Result<(), &'static str> {
    compile_plan(plan).map(|_| ())
}

/// Apply `deltas_by_table` incrementally to `view_name`, or return `Fallback(reason)`.
pub fn apply_incremental_refresh(
    storage: &StorageEngine,
    view_name: &str,
    plan: &LogicalPlan,
    mv_schema: &Schema,
    deltas_by_table: &HashMap<String, DeltaSet>,
) -> Result<IncrementalOutcome> {
    let compiled = match compile_plan(plan) {
        Ok(c) => c,
        Err(reason) => return Ok(IncrementalOutcome::Fallback(reason)),
    };

    let mv_table = MaterializedViewCatalog::mv_data_table_name(view_name);
    let existing = storage.scan_table_with_schema(&mv_table, mv_schema)?;

    match compiled {
        IncrementalPlan::SingleTable {
            scan,
            filters,
            project_exprs,
        } => apply_single_table(existing, &scan, &filters, project_exprs.as_deref(), deltas_by_table),

        IncrementalPlan::InnerJoin {
            left,
            left_filters,
            right,
            right_filters,
            equi_pairs,
            on_expr,
            outer_filters,
            project_exprs,
        } => apply_inner_join(
            storage,
            existing,
            &left,
            &left_filters,
            &right,
            &right_filters,
            &equi_pairs,
            &on_expr,
            &outer_filters,
            project_exprs.as_deref(),
            deltas_by_table,
        ),

        IncrementalPlan::GroupedAggregate {
            scan,
            filters,
            group_by,
            aggr_exprs,
            agg_specs,
            row_count_agg_idx,
            agg_output_schema,
            group_mv_pos,
            agg_mv_pos,
            project_exprs,
        } => apply_grouped_aggregate(
            storage,
            existing,
            &scan,
            &filters,
            &group_by,
            &aggr_exprs,
            &agg_specs,
            row_count_agg_idx,
            &agg_output_schema,
            &group_mv_pos,
            &agg_mv_pos,
            project_exprs.as_deref(),
            deltas_by_table,
        ),
    }
}

fn eval_projection(
    tuple: Tuple,
    input_schema: &Arc<Schema>,
    project_exprs: Option<&[LogicalExpr]>,
) -> Result<Vec<Value>> {
    let Some(exprs) = project_exprs else {
        return Ok(tuple.values);
    };
    let eval = Evaluator::new(Arc::clone(input_schema));
    let mut out = Vec::with_capacity(exprs.len());
    for expr in exprs {
        out.push(eval.evaluate(expr, &tuple)?);
    }
    Ok(out)
}

fn apply_single_table(
    existing: Vec<Tuple>,
    scan: &ScanSpec,
    filters: &[LogicalExpr],
    project_exprs: Option<&[LogicalExpr]>,
    deltas_by_table: &HashMap<String, DeltaSet>,
) -> Result<IncrementalOutcome> {
    let mut bag: BTreeMap<RowBagKey, usize> = BTreeMap::new();
    for t in existing {
        bag_insert(&mut bag, t.values, 1);
    }

    let Some(delta_set) = deltas_by_table.get(&scan.table_name) else {
        return Ok(IncrementalOutcome::Applied {
            tuples: bag_to_tuples(bag),
            deltas_processed: 0,
        });
    };

    let eval_base = |base_tuple: &Tuple| -> Result<Option<Vec<Value>>> {
        let Some(scanned) = scan.eval_scan_and_filters(base_tuple, filters)? else {
            return Ok(None);
        };
        eval_projection(scanned, &scan.projected_schema, project_exprs).map(Some)
    };

    let mut processed = 0u64;
    for delta in &delta_set.deltas {
        processed += 1;
        match &delta.operation {
            DeltaOperation::Insert { tuple } => {
                if let Some(vals) = eval_base(tuple)? {
                    bag_insert(&mut bag, vals, 1);
                }
            }
            DeltaOperation::Delete { tuple } => {
                if let Some(vals) = eval_base(tuple)? {
                    if !bag_remove(&mut bag, &vals, 1) {
                        return Ok(IncrementalOutcome::Fallback("delta_row_mismatch"));
                    }
                }
            }
            DeltaOperation::Update { old_tuple, new_tuple } => {
                if let Some(old_vals) = eval_base(old_tuple)? {
                    if !bag_remove(&mut bag, &old_vals, 1) {
                        return Ok(IncrementalOutcome::Fallback("delta_row_mismatch"));
                    }
                }
                if let Some(new_vals) = eval_base(new_tuple)? {
                    bag_insert(&mut bag, new_vals, 1);
                }
            }
        }
    }

    Ok(IncrementalOutcome::Applied {
        tuples: bag_to_tuples(bag),
        deltas_processed: processed,
    })
}

#[allow(clippy::too_many_arguments)]
fn apply_inner_join(
    storage: &StorageEngine,
    existing: Vec<Tuple>,
    left: &ScanSpec,
    left_filters: &[LogicalExpr],
    right: &ScanSpec,
    right_filters: &[LogicalExpr],
    equi_pairs: &[(LogicalExpr, LogicalExpr)],
    on_expr: &LogicalExpr,
    outer_filters: &[LogicalExpr],
    project_exprs: Option<&[LogicalExpr]>,
    deltas_by_table: &HashMap<String, DeltaSet>,
) -> Result<IncrementalOutcome> {
    let mut mv_bag: BTreeMap<RowBagKey, usize> = BTreeMap::new();
    for t in existing {
        bag_insert(&mut mv_bag, t.values, 1);
    }

    let left_deltas = deltas_by_table
        .get(&left.table_name)
        .map(|ds| ds.deltas.as_slice())
        .unwrap_or(&[]);
    let right_deltas = deltas_by_table
        .get(&right.table_name)
        .map(|ds| ds.deltas.as_slice())
        .unwrap_or(&[]);

    if left_deltas.is_empty() && right_deltas.is_empty() {
        return Ok(IncrementalOutcome::Applied {
            tuples: bag_to_tuples(mv_bag),
            deltas_processed: 0,
        });
    }

    let mut combined_cols = left.projected_schema.columns.clone();
    combined_cols.extend(right.projected_schema.columns.clone());
    let combined_schema = Arc::new(Schema { columns: combined_cols });
    let combined_eval = Evaluator::new(Arc::clone(&combined_schema));

    let eval_pair = |l_tup: &Tuple, r_tup: &Tuple| -> Result<Option<Vec<Value>>> {
        let mut vals = Vec::with_capacity(l_tup.values.len() + r_tup.values.len());
        vals.extend(l_tup.values.iter().cloned());
        vals.extend(r_tup.values.iter().cloned());
        let combined = Tuple::new(vals);
        if !matches!(combined_eval.evaluate(on_expr, &combined)?, Value::Boolean(true)) {
            return Ok(None);
        }
        for filt in outer_filters {
            if !matches!(combined_eval.evaluate(filt, &combined)?, Value::Boolean(true)) {
                return Ok(None);
            }
        }
        eval_projection(combined, &combined_schema, project_exprs).map(Some)
    };

    let left_key_exprs: Vec<LogicalExpr> = equi_pairs.iter().map(|(l, _)| l.clone()).collect();
    let right_key_exprs: Vec<LogicalExpr> = equi_pairs.iter().map(|(_, r)| r.clone()).collect();

    let eval_keys = |schema: &Arc<Schema>, exprs: &[LogicalExpr], tup: &Tuple| -> Result<Option<RowBagKey>> {
        let eval = Evaluator::new(Arc::clone(schema));
        let mut vals = Vec::with_capacity(exprs.len());
        for e in exprs {
            let v = eval.evaluate(e, tup)?;
            if matches!(v, Value::Null) {
                return Ok(None);
            }
            vals.push(v);
        }
        Ok(Some(RowBagKey(vals)))
    };

    let load_side_bag = |spec: &ScanSpec, filters: &[LogicalExpr]| -> Result<BTreeMap<RowBagKey, usize>> {
        let base_rows = storage.scan_table(&spec.table_name)?;
        let mut side_bag = BTreeMap::new();
        for t in base_rows {
            if let Some(proj) = spec.eval_scan_and_filters(&t, filters)? {
                bag_insert(&mut side_bag, proj.values, 1);
            }
        }
        Ok(side_bag)
    };

    let build_index = |side_bag: &BTreeMap<RowBagKey, usize>,
                       schema: &Arc<Schema>,
                       key_exprs: &[LogicalExpr]|
     -> Result<BTreeMap<RowBagKey, Vec<(Tuple, usize)>>> {
        let mut idx: BTreeMap<RowBagKey, Vec<(Tuple, usize)>> = BTreeMap::new();
        for (RowBagKey(vals), &cnt) in side_bag {
            let tup = Tuple::new(vals.clone());
            if let Some(k) = eval_keys(schema, key_exprs, &tup)? {
                idx.entry(k).or_default().push((tup, cnt));
            }
        }
        Ok(idx)
    };

    // Step 1: Apply left_deltas against R_old (reconstructed from R_now if right_deltas is non-empty).
    if !left_deltas.is_empty() {
        let mut r_partner_bag = load_side_bag(right, right_filters)?;
        if !right_deltas.is_empty() {
            for delta in right_deltas.iter().rev() {
                match &delta.operation {
                    DeltaOperation::Insert { tuple } => {
                        if let Some(proj) = right.eval_scan_and_filters(tuple, right_filters)? {
                            if !bag_remove(&mut r_partner_bag, &proj.values, 1) {
                                return Ok(IncrementalOutcome::Fallback("join_partner_delta_mismatch"));
                            }
                        }
                    }
                    DeltaOperation::Delete { tuple } => {
                        if let Some(proj) = right.eval_scan_and_filters(tuple, right_filters)? {
                            bag_insert(&mut r_partner_bag, proj.values, 1);
                        }
                    }
                    DeltaOperation::Update { old_tuple, new_tuple } => {
                        if let Some(new_proj) = right.eval_scan_and_filters(new_tuple, right_filters)? {
                            if !bag_remove(&mut r_partner_bag, &new_proj.values, 1) {
                                return Ok(IncrementalOutcome::Fallback("join_partner_delta_mismatch"));
                            }
                        }
                        if let Some(old_proj) = right.eval_scan_and_filters(old_tuple, right_filters)? {
                            bag_insert(&mut r_partner_bag, old_proj.values, 1);
                        }
                    }
                }
            }
        }

        let r_index = build_index(&r_partner_bag, &right.projected_schema, &right_key_exprs)?;
        for delta in left_deltas {
            let apply_left_row =
                |base_t: &Tuple, is_insert: bool, mv_bag: &mut BTreeMap<RowBagKey, usize>| -> Result<bool> {
                    let Some(l_proj) = left.eval_scan_and_filters(base_t, left_filters)? else {
                        return Ok(true);
                    };
                    let Some(l_key) = eval_keys(&left.projected_schema, &left_key_exprs, &l_proj)? else {
                        return Ok(true);
                    };
                    if let Some(matches) = r_index.get(&l_key) {
                        for (r_tup, r_cnt) in matches {
                            if let Some(out_vals) = eval_pair(&l_proj, r_tup)? {
                                if is_insert {
                                    bag_insert(mv_bag, out_vals, *r_cnt);
                                } else if !bag_remove(mv_bag, &out_vals, *r_cnt) {
                                    return Ok(false);
                                }
                            }
                        }
                    }
                    Ok(true)
                };

            match &delta.operation {
                DeltaOperation::Insert { tuple } => {
                    if !apply_left_row(tuple, true, &mut mv_bag)? {
                        return Ok(IncrementalOutcome::Fallback("join_delta_row_mismatch"));
                    }
                }
                DeltaOperation::Delete { tuple } => {
                    if !apply_left_row(tuple, false, &mut mv_bag)? {
                        return Ok(IncrementalOutcome::Fallback("join_delta_row_mismatch"));
                    }
                }
                DeltaOperation::Update { old_tuple, new_tuple } => {
                    if !apply_left_row(old_tuple, false, &mut mv_bag)? {
                        return Ok(IncrementalOutcome::Fallback("join_delta_row_mismatch"));
                    }
                    if !apply_left_row(new_tuple, true, &mut mv_bag)? {
                        return Ok(IncrementalOutcome::Fallback("join_delta_row_mismatch"));
                    }
                }
            }
        }
    }

    // Step 2: Apply right_deltas against L_now.
    if !right_deltas.is_empty() {
        let l_now_bag = load_side_bag(left, left_filters)?;
        let l_index = build_index(&l_now_bag, &left.projected_schema, &left_key_exprs)?;
        for delta in right_deltas {
            let apply_right_row =
                |base_t: &Tuple, is_insert: bool, mv_bag: &mut BTreeMap<RowBagKey, usize>| -> Result<bool> {
                    let Some(r_proj) = right.eval_scan_and_filters(base_t, right_filters)? else {
                        return Ok(true);
                    };
                    let Some(r_key) = eval_keys(&right.projected_schema, &right_key_exprs, &r_proj)? else {
                        return Ok(true);
                    };
                    if let Some(matches) = l_index.get(&r_key) {
                        for (l_tup, l_cnt) in matches {
                            if let Some(out_vals) = eval_pair(l_tup, &r_proj)? {
                                if is_insert {
                                    bag_insert(mv_bag, out_vals, *l_cnt);
                                } else if !bag_remove(mv_bag, &out_vals, *l_cnt) {
                                    return Ok(false);
                                }
                            }
                        }
                    }
                    Ok(true)
                };

            match &delta.operation {
                DeltaOperation::Insert { tuple } => {
                    if !apply_right_row(tuple, true, &mut mv_bag)? {
                        return Ok(IncrementalOutcome::Fallback("join_delta_row_mismatch"));
                    }
                }
                DeltaOperation::Delete { tuple } => {
                    if !apply_right_row(tuple, false, &mut mv_bag)? {
                        return Ok(IncrementalOutcome::Fallback("join_delta_row_mismatch"));
                    }
                }
                DeltaOperation::Update { old_tuple, new_tuple } => {
                    if !apply_right_row(old_tuple, false, &mut mv_bag)? {
                        return Ok(IncrementalOutcome::Fallback("join_delta_row_mismatch"));
                    }
                    if !apply_right_row(new_tuple, true, &mut mv_bag)? {
                        return Ok(IncrementalOutcome::Fallback("join_delta_row_mismatch"));
                    }
                }
            }
        }
    }

    Ok(IncrementalOutcome::Applied {
        tuples: bag_to_tuples(mv_bag),
        deltas_processed: (left_deltas.len() + right_deltas.len()) as u64,
    })
}

fn add_sum_value(current: &Value, operand: &Value) -> std::result::Result<Value, ()> {
    if matches!(operand, Value::Null) {
        return Ok(current.clone());
    }
    if let Value::Numeric(s) = operand {
        if crate::sql::numeric_special::special_of(s).is_some() {
            return Err(());
        }
    }
    if let Value::Numeric(s) = current {
        if crate::sql::numeric_special::special_of(s).is_some() {
            return Err(());
        }
    }

    match (current, operand) {
        (Value::Null, Value::Int2(i)) => Ok(Value::Int8(i64::from(*i))),
        (Value::Null, Value::Int4(i)) => Ok(Value::Int8(i64::from(*i))),
        (Value::Null, Value::Int8(i)) => Ok(Value::Int8(*i)),
        (Value::Null, Value::Float4(f)) => {
            let d = Decimal::try_from(f64::from(*f)).map_err(|_| ())?;
            Ok(Value::Numeric(d.to_string()))
        }
        (Value::Null, Value::Float8(f)) => {
            let d = Decimal::try_from(*f).map_err(|_| ())?;
            Ok(Value::Numeric(d.to_string()))
        }
        (Value::Null, Value::Numeric(n)) => {
            let d = n.parse::<Decimal>().map_err(|_| ())?;
            Ok(Value::Numeric(d.to_string()))
        }
        (Value::Int8(cur), Value::Int2(i)) => cur.checked_add(i64::from(*i)).map(Value::Int8).ok_or(()),
        (Value::Int8(cur), Value::Int4(i)) => cur.checked_add(i64::from(*i)).map(Value::Int8).ok_or(()),
        (Value::Int8(cur), Value::Int8(i)) => cur.checked_add(*i).map(Value::Int8).ok_or(()),
        _ => {
            let d_cur = value_to_decimal(current)?;
            let d_op = value_to_decimal(operand)?;
            Ok(Value::Numeric((d_cur + d_op).to_string()))
        }
    }
}

fn sub_sum_value(current: &Value, operand: &Value) -> std::result::Result<Value, ()> {
    if matches!(operand, Value::Null) {
        return Ok(current.clone());
    }
    if let Value::Numeric(s) = current {
        if crate::sql::numeric_special::special_of(s).is_some() {
            return Err(());
        }
    }
    match (current, operand) {
        (Value::Int8(cur), Value::Int2(i)) => cur.checked_sub(i64::from(*i)).map(Value::Int8).ok_or(()),
        (Value::Int8(cur), Value::Int4(i)) => cur.checked_sub(i64::from(*i)).map(Value::Int8).ok_or(()),
        (Value::Int8(cur), Value::Int8(i)) => cur.checked_sub(*i).map(Value::Int8).ok_or(()),
        _ => {
            let d_cur = value_to_decimal(current)?;
            let d_op = value_to_decimal(operand)?;
            Ok(Value::Numeric((d_cur - d_op).to_string()))
        }
    }
}

fn value_to_decimal(v: &Value) -> std::result::Result<Decimal, ()> {
    match v {
        Value::Int2(i) => Ok(Decimal::from(*i)),
        Value::Int4(i) => Ok(Decimal::from(*i)),
        Value::Int8(i) => Ok(Decimal::from(*i)),
        Value::Float4(f) => Decimal::try_from(f64::from(*f)).map_err(|_| ()),
        Value::Float8(f) => Decimal::try_from(*f).map_err(|_| ()),
        Value::Numeric(s) => s.parse::<Decimal>().map_err(|_| ()),
        _ => Err(()),
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_grouped_aggregate(
    storage: &StorageEngine,
    existing: Vec<Tuple>,
    scan: &ScanSpec,
    filters: &[LogicalExpr],
    group_by: &[LogicalExpr],
    aggr_exprs: &[LogicalExpr],
    agg_specs: &[AggSpec],
    row_count_agg_idx: usize,
    agg_output_schema: &Arc<Schema>,
    group_mv_pos: &[usize],
    agg_mv_pos: &[usize],
    project_exprs: Option<&[LogicalExpr]>,
    deltas_by_table: &HashMap<String, DeltaSet>,
) -> Result<IncrementalOutcome> {
    let Some(delta_set) = deltas_by_table.get(&scan.table_name) else {
        return Ok(IncrementalOutcome::Applied {
            tuples: existing,
            deltas_processed: 0,
        });
    };

    let mut groups: BTreeMap<RowBagKey, Vec<Value>> = BTreeMap::new();
    for row in existing {
        let mut g_vals = Vec::with_capacity(group_mv_pos.len());
        for &pos in group_mv_pos {
            let Some(v) = row.values.get(pos).cloned() else {
                return Ok(IncrementalOutcome::Fallback("mv_group_column_out_of_bounds"));
            };
            g_vals.push(v);
        }
        let mut a_vals = Vec::with_capacity(agg_mv_pos.len());
        for &pos in agg_mv_pos {
            let Some(v) = row.values.get(pos).cloned() else {
                return Ok(IncrementalOutcome::Fallback("mv_agg_column_out_of_bounds"));
            };
            a_vals.push(v);
        }
        groups.insert(RowBagKey(g_vals), a_vals);
    }

    let input_eval = Evaluator::new(Arc::clone(&scan.projected_schema));
    let eval_group_key = |proj_tup: &Tuple| -> Result<RowBagKey> {
        let mut g = Vec::with_capacity(group_by.len());
        for expr in group_by {
            g.push(input_eval.evaluate(expr, proj_tup)?);
        }
        Ok(RowBagKey(g))
    };

    let mut dirty_groups: BTreeSet<RowBagKey> = BTreeSet::new();

    let on_insert = |base_tup: &Tuple,
                     groups: &mut BTreeMap<RowBagKey, Vec<Value>>,
                     dirty_groups: &mut BTreeSet<RowBagKey>|
     -> Result<()> {
        let Some(proj_tup) = scan.eval_scan_and_filters(base_tup, filters)? else {
            return Ok(());
        };
        let gkey = eval_group_key(&proj_tup)?;
        if dirty_groups.contains(&gkey) {
            return Ok(());
        }
        let state = groups.entry(gkey.clone()).or_insert_with(|| {
            agg_specs
                .iter()
                .map(|spec| match spec.kind {
                    AggKind::CountStar | AggKind::CountExpr(_) => Value::Int8(0),
                    AggKind::Sum { .. } | AggKind::Min(_) | AggKind::Max(_) => Value::Null,
                })
                .collect()
        });

        for (j, spec) in agg_specs.iter().enumerate() {
            let Some(slot) = state.get_mut(j) else {
                continue;
            };
            match &spec.kind {
                AggKind::CountStar => {
                    if let Value::Int8(c) = slot {
                        *c += 1;
                    }
                }
                AggKind::CountExpr(arg) => {
                    let v = input_eval.evaluate(arg, &proj_tup)?;
                    if !matches!(v, Value::Null) {
                        if let Value::Int8(c) = slot {
                            *c += 1;
                        }
                    }
                }
                AggKind::Sum { arg, .. } => {
                    let v = input_eval.evaluate(arg, &proj_tup)?;
                    match add_sum_value(slot, &v) {
                        Ok(next) => *slot = next,
                        Err(()) => {
                            dirty_groups.insert(gkey.clone());
                            break;
                        }
                    }
                }
                AggKind::Min(arg) => {
                    let v = input_eval.evaluate(arg, &proj_tup)?;
                    if !matches!(v, Value::Null)
                        && (matches!(slot, Value::Null) || compare_values(&v, slot) == Ordering::Less)
                    {
                        *slot = v;
                    }
                }
                AggKind::Max(arg) => {
                    let v = input_eval.evaluate(arg, &proj_tup)?;
                    if !matches!(v, Value::Null)
                        && (matches!(slot, Value::Null) || compare_values(&v, slot) == Ordering::Greater)
                    {
                        *slot = v;
                    }
                }
            }
        }
        Ok(())
    };

    let on_delete = |base_tup: &Tuple,
                     groups: &mut BTreeMap<RowBagKey, Vec<Value>>,
                     dirty_groups: &mut BTreeSet<RowBagKey>|
     -> Result<bool> {
        let Some(proj_tup) = scan.eval_scan_and_filters(base_tup, filters)? else {
            return Ok(true);
        };
        let gkey = eval_group_key(&proj_tup)?;
        if dirty_groups.contains(&gkey) {
            return Ok(true);
        }
        let Some(state) = groups.get_mut(&gkey) else {
            return Ok(false);
        };

        // Pass 1: decrement COUNTs first so SUM knows post-delete non-null counts.
        for (j, spec) in agg_specs.iter().enumerate() {
            let Some(slot) = state.get_mut(j) else {
                continue;
            };
            match &spec.kind {
                AggKind::CountStar => {
                    if let Value::Int8(c) = slot {
                        *c -= 1;
                    }
                }
                AggKind::CountExpr(arg) => {
                    let v = input_eval.evaluate(arg, &proj_tup)?;
                    if !matches!(v, Value::Null) {
                        if let Value::Int8(c) = slot {
                            *c -= 1;
                        }
                    }
                }
                _ => {}
            }
        }

        let remaining_rows = match state.get(row_count_agg_idx) {
            Some(Value::Int8(c)) => *c,
            _ => return Ok(false),
        };
        if remaining_rows < 0 {
            return Ok(false);
        }
        if remaining_rows == 0 {
            groups.remove(&gkey);
            return Ok(true);
        }

        // Pass 2: update SUM, MIN, MAX for surviving groups.
        let mut mark_dirty = false;
        for (j, spec) in agg_specs.iter().enumerate() {
            match &spec.kind {
                AggKind::Sum {
                    arg,
                    non_null_count_agg_idx,
                } => {
                    let v = input_eval.evaluate(arg, &proj_tup)?;
                    if !matches!(v, Value::Null) {
                        let non_null_left = match state.get(*non_null_count_agg_idx) {
                            Some(Value::Int8(c)) => *c,
                            _ => -1,
                        };
                        if non_null_left <= 0 {
                            if let Some(slot) = state.get_mut(j) {
                                *slot = Value::Null;
                            }
                        } else if let Some(cur) = state.get(j).cloned() {
                            match sub_sum_value(&cur, &v) {
                                Ok(next) => {
                                    if let Some(slot) = state.get_mut(j) {
                                        *slot = next;
                                    }
                                }
                                Err(()) => {
                                    mark_dirty = true;
                                    break;
                                }
                            }
                        }
                    }
                }
                AggKind::Min(arg) | AggKind::Max(arg) => {
                    let v = input_eval.evaluate(arg, &proj_tup)?;
                    if !matches!(v, Value::Null) {
                        if let Some(cur) = state.get(j) {
                            if compare_values(&v, cur) == Ordering::Equal {
                                mark_dirty = true;
                                break;
                            }
                        }
                    }
                }
                AggKind::CountStar | AggKind::CountExpr(_) => {}
            }
        }
        if mark_dirty {
            dirty_groups.insert(gkey);
        }
        Ok(true)
    };

    let mut processed = 0u64;
    for delta in &delta_set.deltas {
        processed += 1;
        match &delta.operation {
            DeltaOperation::Insert { tuple } => on_insert(tuple, &mut groups, &mut dirty_groups)?,
            DeltaOperation::Delete { tuple } => {
                if !on_delete(tuple, &mut groups, &mut dirty_groups)? {
                    return Ok(IncrementalOutcome::Fallback("agg_delta_group_mismatch"));
                }
            }
            DeltaOperation::Update { old_tuple, new_tuple } => {
                if !on_delete(old_tuple, &mut groups, &mut dirty_groups)? {
                    return Ok(IncrementalOutcome::Fallback("agg_delta_group_mismatch"));
                }
                on_insert(new_tuple, &mut groups, &mut dirty_groups)?;
            }
        }
    }

    // Recompute ONLY the specific groups whose current MIN/MAX extremum or special numeric SUM was invalidated.
    if !dirty_groups.is_empty() {
        let mut buckets: BTreeMap<RowBagKey, Vec<Tuple>> = BTreeMap::new();
        for full_tup in storage.scan_table(&scan.table_name)? {
            if let Some(proj_tup) = scan.eval_scan_and_filters(&full_tup, filters)? {
                let gkey = eval_group_key(&proj_tup)?;
                if dirty_groups.contains(&gkey) {
                    buckets.entry(gkey).or_default().push(proj_tup);
                }
            }
        }
        for gkey in dirty_groups {
            match buckets.remove(&gkey) {
                Some(group_tuples) if !group_tuples.is_empty() => {
                    let mut recomputed = Vec::with_capacity(aggr_exprs.len());
                    for expr in aggr_exprs {
                        recomputed.push(AggregateOperator::evaluate_aggregate(expr, &group_tuples, &input_eval)?);
                    }
                    groups.insert(gkey, recomputed);
                }
                _ => {
                    groups.remove(&gkey);
                }
            }
        }
    }

    let mut out_tuples = Vec::with_capacity(groups.len());
    for (RowBagKey(mut g_vals), mut a_vals) in groups {
        g_vals.append(&mut a_vals);
        let agg_tup = Tuple::new(g_vals);
        let projected = eval_projection(agg_tup, agg_output_schema, project_exprs)?;
        out_tuples.push(Tuple::new(projected));
    }

    Ok(IncrementalOutcome::Applied {
        tuples: out_tuples,
        deltas_processed: processed,
    })
}
