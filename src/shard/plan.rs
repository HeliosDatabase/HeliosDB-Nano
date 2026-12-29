//! Read-path shard enforcement (`guard_plan`), keyed-predicate slot extraction,
//! hidden-row `hdb_shard_visible` filter injection, and `AS OF` arrival-horizon checks.

use std::sync::Arc;

use super::errors::{shard_slot_refused, SlotRefusalReason};
use super::guard::is_import_or_drop_permit_active;
use super::hash::{datum_for_column, slot_of};
use super::map::{ShardMapView, SlotRange};
use super::pins::allow_foreign_slots_enabled;
use crate::sql::logical_plan::{AsOfClause, BinaryOperator, JoinType, LogicalExpr, LogicalPlan, UnaryOperator};
use crate::sql::partition::KeyDatum;
use crate::sql::partition_plan::policy_table_of_scan;
use crate::sql::Evaluator;
use crate::storage::shard_catalog::{self, ShardKeyInfo, TableShardClass};
use crate::storage::StorageEngine;
use crate::{DataType, Error, Result, Schema, Tuple, Value};

/// Maximum Cartesian combinations of shard-key `IN` lists before a scan degrades to unkeyed.
const MAX_KEYED_COMBINATIONS: usize = 1024;

#[derive(Default, Clone)]
struct Above<'a> {
    predicates: Vec<&'a LogicalExpr>,
    aliases: Vec<String>,
}

/// Guard every scan of a sharded table in `plan` (Section 8.3 & 15.2).
///
/// Fast path: one atomic load (`is_sharded_node()`) on an unsharded node.
#[inline]
pub fn guard_plan(
    plan: &LogicalPlan,
    storage: Option<&StorageEngine>,
    params: &[Value],
) -> Result<Option<Box<LogicalPlan>>> {
    let Some(engine) = storage else {
        return Ok(None);
    };
    if !engine.shard_state().is_sharded_node() || is_import_or_drop_permit_active() {
        return Ok(None);
    }
    guard_plan_slow(plan, engine, params)
}

#[inline(never)]
fn guard_plan_slow(plan: &LogicalPlan, engine: &StorageEngine, params: &[Value]) -> Result<Option<Box<LogicalPlan>>> {
    let map_view = engine.shard_state().map.load();
    let allow_foreign = allow_foreign_slots_enabled();
    let ctx = GuardCtx {
        engine,
        map_view: &map_view,
        params,
        allow_foreign,
    };
    Ok(rewrite(plan, &Above::default(), &ctx)?.map(Box::new))
}

struct GuardCtx<'a> {
    engine: &'a StorageEngine,
    map_view: &'a ShardMapView,
    params: &'a [Value],
    allow_foreign: bool,
}

fn passes_columns_through(exprs: &[LogicalExpr], aliases: &[String]) -> bool {
    exprs.len() == aliases.len()
        && exprs.iter().zip(aliases.iter()).all(|(expr, alias)| match expr {
            LogicalExpr::Column { table: None, name } => name.eq_ignore_ascii_case(alias),
            LogicalExpr::BoundColumn { name, .. } => name.eq_ignore_ascii_case(alias),
            _ => false,
        })
}

fn rewrite<'p>(plan: &'p LogicalPlan, above: &Above<'p>, ctx: &GuardCtx<'_>) -> Result<Option<LogicalPlan>> {
    let fresh = Above::default();
    match plan {
        LogicalPlan::Scan {
            table_name,
            alias,
            schema,
            projection,
            as_of,
        } => rewrite_scan(
            plan,
            table_name,
            alias.as_deref(),
            schema,
            projection.as_deref(),
            None,
            as_of.as_ref(),
            above,
            ctx,
        ),
        LogicalPlan::FilteredScan {
            table_name,
            alias,
            schema,
            projection,
            predicate,
            as_of,
        } => {
            let new_pred = match predicate {
                Some(p) => rewrite_expr(p, ctx)?,
                None => None,
            };
            let base_plan;
            let effective_plan = if let Some(ref np) = new_pred {
                base_plan = LogicalPlan::FilteredScan {
                    table_name: table_name.clone(),
                    alias: alias.clone(),
                    schema: Arc::clone(schema),
                    projection: projection.clone(),
                    predicate: Some(np.clone()),
                    as_of: as_of.clone(),
                };
                &base_plan
            } else {
                plan
            };
            let scanned = rewrite_scan(
                effective_plan,
                table_name,
                alias.as_deref(),
                schema,
                projection.as_deref(),
                predicate.as_ref(),
                as_of.as_ref(),
                above,
                ctx,
            )?;
            Ok(scanned.or_else(|| new_pred.map(|_| effective_plan.clone())))
        }
        LogicalPlan::Filter { input, predicate } => {
            let new_pred = rewrite_expr(predicate, ctx)?;
            let mut next = above.clone();
            next.predicates.push(predicate);
            let new_in = rewrite(input, &next, ctx)?;
            if new_in.is_none() && new_pred.is_none() {
                Ok(None)
            } else {
                Ok(Some(LogicalPlan::Filter {
                    input: Box::new(new_in.unwrap_or_else(|| (**input).clone())),
                    predicate: new_pred.unwrap_or_else(|| predicate.clone()),
                }))
            }
        }
        LogicalPlan::Project {
            input,
            exprs,
            aliases,
            distinct,
            distinct_on,
            source_alias,
        } => {
            let mut expr_changed = false;
            let mut new_exprs = Vec::with_capacity(exprs.len());
            for e in exprs {
                if let Some(ne) = rewrite_expr(e, ctx)? {
                    expr_changed = true;
                    new_exprs.push(ne);
                } else {
                    new_exprs.push(e.clone());
                }
            }
            let next = if passes_columns_through(exprs, aliases) {
                let mut next = above.clone();
                if let Some(a) = source_alias {
                    next.aliases.push(a.clone());
                }
                next
            } else {
                fresh
            };
            let new_in = rewrite(input, &next, ctx)?;
            if new_in.is_none() && !expr_changed {
                Ok(None)
            } else {
                Ok(Some(LogicalPlan::Project {
                    input: Box::new(new_in.unwrap_or_else(|| (**input).clone())),
                    exprs: if expr_changed { new_exprs } else { exprs.clone() },
                    aliases: aliases.clone(),
                    distinct: *distinct,
                    distinct_on: distinct_on.clone(),
                    source_alias: source_alias.clone(),
                }))
            }
        }
        LogicalPlan::Union { .. } | LogicalPlan::Intersect { .. } | LogicalPlan::Except { .. } => {
            enum ShardSetOp<'a> {
                Visit(&'a LogicalPlan, bool),
                RebuildUnion(&'a LogicalPlan, &'a LogicalPlan, bool),
                RebuildIntersect(&'a LogicalPlan, &'a LogicalPlan, bool),
                RebuildExcept(&'a LogicalPlan, &'a LogicalPlan, bool),
            }
            let mut stack = vec![ShardSetOp::Visit(plan, true)];
            let mut out: Vec<Option<LogicalPlan>> = Vec::new();
            while let Some(task) = stack.pop() {
                match task {
                    ShardSetOp::Visit(node, use_above) => match node {
                        LogicalPlan::Union { left, right, all } => {
                            let child_above = use_above && *all;
                            stack.push(ShardSetOp::RebuildUnion(left, right, *all));
                            stack.push(ShardSetOp::Visit(right, child_above));
                            stack.push(ShardSetOp::Visit(left, child_above));
                        }
                        LogicalPlan::Intersect { left, right, all } => {
                            stack.push(ShardSetOp::RebuildIntersect(left, right, *all));
                            stack.push(ShardSetOp::Visit(right, false));
                            stack.push(ShardSetOp::Visit(left, false));
                        }
                        LogicalPlan::Except { left, right, all } => {
                            stack.push(ShardSetOp::RebuildExcept(left, right, *all));
                            stack.push(ShardSetOp::Visit(right, false));
                            stack.push(ShardSetOp::Visit(left, false));
                        }
                        other => {
                            let cur_above = if use_above { above } else { &fresh };
                            out.push(rewrite(other, cur_above, ctx)?);
                        }
                    },
                    ShardSetOp::RebuildUnion(left, right, all) => {
                        let r = out.pop().flatten();
                        let l = out.pop().flatten();
                        out.push((l.is_some() || r.is_some()).then(|| LogicalPlan::Union {
                            left: Box::new(l.unwrap_or_else(|| left.clone())),
                            right: Box::new(r.unwrap_or_else(|| right.clone())),
                            all,
                        }));
                    }
                    ShardSetOp::RebuildIntersect(left, right, all) => {
                        let r = out.pop().flatten();
                        let l = out.pop().flatten();
                        out.push((l.is_some() || r.is_some()).then(|| LogicalPlan::Intersect {
                            left: Box::new(l.unwrap_or_else(|| left.clone())),
                            right: Box::new(r.unwrap_or_else(|| right.clone())),
                            all,
                        }));
                    }
                    ShardSetOp::RebuildExcept(left, right, all) => {
                        let r = out.pop().flatten();
                        let l = out.pop().flatten();
                        out.push((l.is_some() || r.is_some()).then(|| LogicalPlan::Except {
                            left: Box::new(l.unwrap_or_else(|| left.clone())),
                            right: Box::new(r.unwrap_or_else(|| right.clone())),
                            all,
                        }));
                    }
                }
            }
            Ok(out.pop().flatten())
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            lateral,
        } => {
            let new_on = match on {
                Some(cond) => rewrite_expr(cond, ctx)?,
                None => None,
            };
            let mut left_above = match join_type {
                JoinType::Inner | JoinType::Left | JoinType::Cross => above.clone(),
                JoinType::Right | JoinType::Full => fresh.clone(),
            };
            let mut right_above = match join_type {
                JoinType::Inner | JoinType::Right | JoinType::Cross => above.clone(),
                JoinType::Left | JoinType::Full => fresh.clone(),
            };
            if let Some(cond) = on.as_ref() {
                match join_type {
                    JoinType::Inner => {
                        left_above.predicates.push(cond);
                        right_above.predicates.push(cond);
                    }
                    JoinType::Left => {
                        right_above.predicates.push(cond);
                    }
                    JoinType::Right => {
                        left_above.predicates.push(cond);
                    }
                    JoinType::Full | JoinType::Cross => {}
                }
            }
            let l = rewrite(left, &left_above, ctx)?;
            let r = rewrite(right, &right_above, ctx)?;
            if l.is_none() && r.is_none() && new_on.is_none() {
                Ok(None)
            } else {
                Ok(Some(LogicalPlan::Join {
                    left: Box::new(l.unwrap_or_else(|| (**left).clone())),
                    right: Box::new(r.unwrap_or_else(|| (**right).clone())),
                    join_type: *join_type,
                    on: new_on.or_else(|| on.clone()),
                    lateral: *lateral,
                }))
            }
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            having,
        } => {
            let new_having = match having {
                Some(h) => rewrite_expr(h, ctx)?,
                None => None,
            };
            let new_in = rewrite(input, &fresh, ctx)?;
            if new_in.is_none() && new_having.is_none() {
                Ok(None)
            } else {
                Ok(Some(LogicalPlan::Aggregate {
                    input: Box::new(new_in.unwrap_or_else(|| (**input).clone())),
                    group_by: group_by.clone(),
                    aggr_exprs: aggr_exprs.clone(),
                    having: new_having.or_else(|| having.clone()),
                }))
            }
        }
        LogicalPlan::Sort { input, exprs, asc } => Ok(rewrite(input, above, ctx)?.map(|new| LogicalPlan::Sort {
            input: Box::new(new),
            exprs: exprs.clone(),
            asc: asc.clone(),
        })),
        LogicalPlan::Limit {
            input,
            limit,
            offset,
            limit_param,
            offset_param,
        } => Ok(rewrite(input, above, ctx)?.map(|new| LogicalPlan::Limit {
            input: Box::new(new),
            limit: *limit,
            offset: *offset,
            limit_param: *limit_param,
            offset_param: *offset_param,
        })),
        LogicalPlan::LockRows {
            input,
            tables,
            mode,
            wait_policy,
        } => Ok(rewrite(input, above, ctx)?.map(|new| LogicalPlan::LockRows {
            input: Box::new(new),
            tables: tables.clone(),
            mode: *mode,
            wait_policy: *wait_policy,
        })),
        LogicalPlan::ViewAsOwner { input, view, owner } => {
            Ok(rewrite(input, above, ctx)?.map(|new| LogicalPlan::ViewAsOwner {
                input: Box::new(new),
                view: view.clone(),
                owner: owner.clone(),
            }))
        }
        LogicalPlan::With { ctes, query, recursive } => {
            let mut changed = false;
            let mut new_ctes = Vec::with_capacity(ctes.len());
            for (name, cte, cols) in ctes {
                let nc = rewrite(cte, &fresh, ctx)?;
                changed |= nc.is_some();
                new_ctes.push((
                    name.clone(),
                    Box::new(nc.unwrap_or_else(|| (**cte).clone())),
                    cols.clone(),
                ));
            }
            let main = rewrite(query, above, ctx)?;
            changed |= main.is_some();
            if changed {
                Ok(Some(LogicalPlan::With {
                    ctes: new_ctes,
                    query: Box::new(main.unwrap_or_else(|| (**query).clone())),
                    recursive: *recursive,
                }))
            } else {
                Ok(None)
            }
        }
        LogicalPlan::Explain { input, options } => Ok(rewrite(input, above, ctx)?.map(|new| LogicalPlan::Explain {
            input: Box::new(new),
            options: options.clone(),
        })),
        _ => Ok(None),
    }
}

fn rewrite_expr(expr: &LogicalExpr, ctx: &GuardCtx<'_>) -> Result<Option<LogicalExpr>> {
    crate::stack_guard::check()?;
    match expr {
        LogicalExpr::ScalarSubquery { subquery } => {
            Ok(
                rewrite(subquery, &Above::default(), ctx)?.map(|new| LogicalExpr::ScalarSubquery {
                    subquery: Box::new(new),
                }),
            )
        }
        LogicalExpr::InSubquery {
            expr: inner,
            subquery,
            negated,
        } => {
            let ni = rewrite_expr(inner, ctx)?;
            let ns = rewrite(subquery, &Above::default(), ctx)?;
            if ni.is_none() && ns.is_none() {
                Ok(None)
            } else {
                Ok(Some(LogicalExpr::InSubquery {
                    expr: Box::new(ni.unwrap_or_else(|| (**inner).clone())),
                    subquery: Box::new(ns.unwrap_or_else(|| (**subquery).clone())),
                    negated: *negated,
                }))
            }
        }
        LogicalExpr::Exists { subquery, negated } => {
            Ok(
                rewrite(subquery, &Above::default(), ctx)?.map(|new| LogicalExpr::Exists {
                    subquery: Box::new(new),
                    negated: *negated,
                }),
            )
        }
        LogicalExpr::BinaryExpr { left, op, right } => {
            let nl = rewrite_expr(left, ctx)?;
            let nr = rewrite_expr(right, ctx)?;
            if nl.is_none() && nr.is_none() {
                Ok(None)
            } else {
                Ok(Some(LogicalExpr::BinaryExpr {
                    left: Box::new(nl.unwrap_or_else(|| (**left).clone())),
                    op: *op,
                    right: Box::new(nr.unwrap_or_else(|| (**right).clone())),
                }))
            }
        }
        LogicalExpr::UnaryExpr { op, expr: inner } => Ok(rewrite_expr(inner, ctx)?.map(|ni| LogicalExpr::UnaryExpr {
            op: *op,
            expr: Box::new(ni),
        })),
        _ => Ok(None),
    }
}

#[allow(clippy::too_many_arguments)]
fn rewrite_scan(
    original: &LogicalPlan,
    table_name: &str,
    alias: Option<&str>,
    schema: &Arc<Schema>,
    projection: Option<&[usize]>,
    pushed_predicate: Option<&LogicalExpr>,
    as_of: Option<&AsOfClause>,
    above: &Above<'_>,
    ctx: &GuardCtx<'_>,
) -> Result<Option<LogicalPlan>> {
    let TableShardClass::Sharded(info) = shard_catalog::table_shard_class(ctx.engine, table_name)? else {
        return Ok(None);
    };
    if ctx.allow_foreign {
        return Ok(None);
    }

    let reported_table = policy_table_of_scan(table_name, alias);
    let mut allowed_qualifiers: Vec<&str> = vec![table_name, reported_table, info.root.as_str()];
    if let Some(a) = alias {
        if !crate::sql::partition_plan::is_partition_scan_alias(a) {
            allowed_qualifiers.push(a);
        }
    }
    for extra in &above.aliases {
        allowed_qualifiers.push(extra.as_str());
    }

    let mut preds: Vec<&LogicalExpr> = above.predicates.clone();
    if let Some(p) = pushed_predicate {
        preds.push(p);
    }

    if let Some(slots) = extract_keyed_slots(&preds, &allowed_qualifiers, schema, &info, ctx.params)? {
        for &slot in &slots {
            ctx.map_view.check_slot_served(Some(reported_table), slot)?;
        }
        if let Some(as_of_clause) = as_of {
            check_as_of_keyed(
                ctx.engine,
                ctx.map_view,
                reported_table,
                &slots,
                as_of_clause,
                ctx.params,
            )?;
        }
        return Ok(None);
    }

    // Unkeyed read
    if ctx.map_view.version == 0 {
        return Err(shard_slot_refused(
            Some(reported_table),
            0,
            0,
            SlotRefusalReason::MapUnset,
            None,
        ));
    }
    if !ctx.map_view.confirmed {
        return Err(shard_slot_refused(
            Some(reported_table),
            0,
            ctx.map_view.version,
            SlotRefusalReason::MapUnconfirmed,
            None,
        ));
    }
    if let Some(as_of_clause) = as_of {
        check_as_of_unkeyed(ctx.engine, ctx.map_view, reported_table, as_of_clause, ctx.params)?;
    }

    if !ctx.map_view.foreign_rows_possible {
        return Ok(None);
    }

    // Inject `hdb_shard_visible(table, sk_col_1, ...)` filter so hidden `importing` and `retained`
    // rows are excluded from unkeyed scans while preserving any projection above the scan.
    let mut fn_args = Vec::with_capacity(1 + info.columns.len());
    fn_args.push(LogicalExpr::Literal(Value::String(table_name.to_string())));
    let qualifier = alias
        .filter(|a| !crate::sql::partition_plan::is_partition_scan_alias(a))
        .map(str::to_string);
    for col_name in &info.columns {
        fn_args.push(LogicalExpr::Column {
            table: qualifier.clone(),
            name: col_name.clone(),
        });
    }
    let vis_pred = LogicalExpr::ScalarFunction {
        fun: "hdb_shard_visible".to_string(),
        args: fn_args,
    };

    if let Some(proj) = projection {
        let missing_key_col = info.key_indices.iter().any(|idx| !proj.contains(idx));
        if missing_key_col {
            let unprojected_scan = match original {
                LogicalPlan::Scan {
                    table_name,
                    alias,
                    schema,
                    as_of,
                    ..
                } => LogicalPlan::Scan {
                    table_name: table_name.clone(),
                    alias: alias.clone(),
                    schema: Arc::clone(schema),
                    projection: None,
                    as_of: as_of.clone(),
                },
                LogicalPlan::FilteredScan {
                    table_name,
                    alias,
                    schema,
                    predicate,
                    as_of,
                    ..
                } => LogicalPlan::FilteredScan {
                    table_name: table_name.clone(),
                    alias: alias.clone(),
                    schema: Arc::clone(schema),
                    projection: None,
                    predicate: predicate.clone(),
                    as_of: as_of.clone(),
                },
                other => other.clone(),
            };
            let filtered = LogicalPlan::Filter {
                input: Box::new(unprojected_scan),
                predicate: vis_pred,
            };
            let mut proj_exprs = Vec::with_capacity(proj.len());
            let mut proj_aliases = Vec::with_capacity(proj.len());
            for &col_idx in proj {
                if let Some(col) = schema.columns.get(col_idx) {
                    proj_exprs.push(LogicalExpr::Column {
                        table: qualifier.clone(),
                        name: col.name.clone(),
                    });
                    proj_aliases.push(col.name.clone());
                }
            }
            return Ok(Some(LogicalPlan::Project {
                input: Box::new(filtered),
                exprs: proj_exprs,
                aliases: proj_aliases,
                distinct: false,
                distinct_on: None,
                source_alias: qualifier,
            }));
        }
    }

    Ok(Some(LogicalPlan::Filter {
        input: Box::new(original.clone()),
        predicate: vis_pred,
    }))
}

/// Extract target slots from a single `WHERE` expression when every shard-key column is fixed
/// to constants/parameters/`IN` lists (`<= 1024` combinations).
pub fn extract_keyed_slots_from_expr(
    predicate: &LogicalExpr,
    schema: &Schema,
    info: &ShardKeyInfo,
    params: &[Value],
) -> Result<Option<Vec<u16>>> {
    let qualifiers = [info.root.as_str()];
    extract_keyed_slots(&[predicate], &qualifiers, schema, info, params)
}

fn extract_keyed_slots(
    predicates: &[&LogicalExpr],
    allowed_qualifiers: &[&str],
    _schema: &Schema,
    info: &ShardKeyInfo,
    params: &[Value],
) -> Result<Option<Vec<u16>>> {
    if predicates.is_empty() || info.columns.is_empty() {
        return Ok(None);
    }
    let mut conjuncts = Vec::new();
    for &p in predicates {
        collect_conjuncts(p, &mut conjuncts);
    }

    // Per shard-key column: intersection (or first constrained finite set) of candidate values.
    let mut per_col_values: Vec<Option<Vec<Value>>> = vec![None; info.columns.len()];

    for conj in conjuncts {
        if let Some((col_idx, vals)) = match_key_conjunct(conj, allowed_qualifiers, info, params) {
            if let Some(slot_entry) = per_col_values.get_mut(col_idx) {
                match slot_entry {
                    None => *slot_entry = Some(vals),
                    Some(existing) => {
                        existing.retain(|v| vals.contains(v));
                    }
                }
            }
        }
    }

    let mut resolved_cols = Vec::with_capacity(info.columns.len());
    let mut total_combos = 1usize;
    for maybe_vals in per_col_values {
        let Some(vals) = maybe_vals else {
            return Ok(None);
        };
        if vals.is_empty() {
            // Contradictory equality predicates (e.g. `k = 1 AND k = 2`): 0 target slots, keyed empty.
            return Ok(Some(Vec::new()));
        }
        total_combos = total_combos.saturating_mul(vals.len());
        if total_combos > MAX_KEYED_COMBINATIONS {
            return Ok(None);
        }
        resolved_cols.push(vals);
    }

    // Convert each candidate per column into `KeyDatum` — if any candidate fails coercion
    // (e.g. an out-of-range integer or non-numeric string), treat as unkeyed so normal SQL
    // execution handles the cast/comparison error.
    let mut datum_cols: Vec<Vec<KeyDatum>> = Vec::with_capacity(resolved_cols.len());
    for (vals, col_type) in resolved_cols.iter().zip(&info.key_types) {
        let mut col_datums = Vec::with_capacity(vals.len());
        for v in vals {
            if matches!(v, Value::Null) {
                continue;
            }
            match datum_for_column(v, col_type) {
                Ok(d) => col_datums.push(d),
                Err(_) => return Ok(None),
            }
        }
        if col_datums.is_empty() {
            return Ok(Some(Vec::new()));
        }
        datum_cols.push(col_datums);
    }

    let mut slots = Vec::with_capacity(total_combos);
    let mut current = Vec::with_capacity(datum_cols.len());
    enumerate_slot_combos(&datum_cols, 0, &mut current, &mut slots);
    Ok(Some(slots))
}

fn enumerate_slot_combos(cols: &[Vec<KeyDatum>], depth: usize, current: &mut Vec<KeyDatum>, out: &mut Vec<u16>) {
    let Some(choices) = cols.get(depth) else {
        let slot = slot_of(current);
        if !out.contains(&slot) {
            out.push(slot);
        }
        return;
    };
    for datum in choices {
        current.push(datum.clone());
        enumerate_slot_combos(cols, depth + 1, current, out);
        current.pop();
    }
}

fn collect_conjuncts<'a>(expr: &'a LogicalExpr, out: &mut Vec<&'a LogicalExpr>) {
    match expr {
        LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            collect_conjuncts(left, out);
            collect_conjuncts(right, out);
        }
        other => out.push(other),
    }
}

fn match_key_conjunct(
    expr: &LogicalExpr,
    allowed_qualifiers: &[&str],
    info: &ShardKeyInfo,
    params: &[Value],
) -> Option<(usize, Vec<Value>)> {
    match expr {
        LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            if let Some(col_idx) = match_key_column(left, allowed_qualifiers, info) {
                if let Some(val) = eval_const_expr(right, params) {
                    return Some((col_idx, vec![val]));
                }
            }
            if let Some(col_idx) = match_key_column(right, allowed_qualifiers, info) {
                if let Some(val) = eval_const_expr(left, params) {
                    return Some((col_idx, vec![val]));
                }
            }
            None
        }
        LogicalExpr::InList {
            expr: target,
            list,
            negated: false,
        } => {
            let col_idx = match_key_column(target, allowed_qualifiers, info)?;
            if list.len() > MAX_KEYED_COMBINATIONS {
                return None;
            }
            let mut vals = Vec::with_capacity(list.len());
            for item in list {
                vals.push(eval_const_expr(item, params)?);
            }
            Some((col_idx, vals))
        }
        LogicalExpr::InSet {
            expr: target,
            values,
            negated: false,
        } => {
            let col_idx = match_key_column(target, allowed_qualifiers, info)?;
            if values.len() > MAX_KEYED_COMBINATIONS {
                return None;
            }
            Some((col_idx, values.iter().cloned().collect()))
        }
        _ => None,
    }
}

fn match_key_column(expr: &LogicalExpr, allowed_qualifiers: &[&str], info: &ShardKeyInfo) -> Option<usize> {
    match expr {
        LogicalExpr::Column { table, name } => {
            if let Some(q) = table {
                let q_unquoted = q.trim_matches('"');
                let bare_q = q_unquoted.rsplit('.').next().unwrap_or(q_unquoted);
                let ok = allowed_qualifiers.iter().any(|allowed| {
                    let bare_a = allowed.rsplit('.').next().unwrap_or(allowed);
                    bare_a.eq_ignore_ascii_case(bare_q) || allowed.eq_ignore_ascii_case(q_unquoted)
                });
                if !ok {
                    return None;
                }
            }
            info.columns.iter().position(|c| c.eq_ignore_ascii_case(name))
        }
        LogicalExpr::BoundColumn { name, .. } => info.columns.iter().position(|c| c.eq_ignore_ascii_case(name)),
        LogicalExpr::Cast { expr: inner, data_type } => {
            let idx = match_key_column(inner, allowed_qualifiers, info)?;
            let col_type = info.key_types.get(idx)?;
            if same_key_family(col_type, data_type) {
                Some(idx)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn same_key_family(a: &DataType, b: &DataType) -> bool {
    super::hash::shard_key_family(a) == super::hash::shard_key_family(b)
}

fn eval_const_expr(expr: &LogicalExpr, params: &[Value]) -> Option<Value> {
    match expr {
        LogicalExpr::Literal(v) => Some(v.clone()),
        LogicalExpr::Parameter { index } => {
            if *index == 0 {
                None
            } else {
                params.get(index - 1).cloned()
            }
        }
        LogicalExpr::UnaryExpr {
            op: UnaryOperator::Minus,
            expr: inner,
        } => match eval_const_expr(inner, params)? {
            Value::Int2(i) => i
                .checked_neg()
                .map(Value::Int2)
                .or_else(|| Some(Value::Int4(-i32::from(i)))),
            Value::Int4(i) => i
                .checked_neg()
                .map(Value::Int4)
                .or_else(|| Some(Value::Int8(-i64::from(i)))),
            Value::Int8(i) => i.checked_neg().map(Value::Int8),
            Value::Numeric(s) => {
                let trimmed = s.trim();
                if let Some(rest) = trimmed.strip_prefix('-') {
                    Some(Value::Numeric(rest.to_string()))
                } else {
                    Some(Value::Numeric(format!("-{trimmed}")))
                }
            }
            _ => None,
        },
        LogicalExpr::Cast { .. } | LogicalExpr::ScalarFunction { .. } => {
            // Evaluate pure constant expressions (such as `'...'::uuid` or `TIMESTAMP '...'`)
            let eval = Evaluator::with_parameters(Arc::new(Schema::new(Vec::new())), params.to_vec());
            eval.evaluate(expr, &Tuple::new(Vec::new())).ok()
        }
        _ => None,
    }
}

/// Check fast-path point `SELECT ... WHERE pk_col = val` on a sharded node before row/result cache.
/// Returns `Ok(true)` when handled (fast path may proceed), `Ok(false)` when the fast path must
/// decline to the general planner (e.g. composite shard key or hidden foreign rows without PK=SK),
/// or `Err(HD001)` when `slot` is not served!
pub fn check_fast_point_select(
    engine: &StorageEngine,
    table_name: &str,
    pk_col: &str,
    pk_value: &Value,
) -> Result<bool> {
    let st = engine.shard_state();
    if !st.is_sharded_node() || is_import_or_drop_permit_active() {
        return Ok(true);
    }
    let TableShardClass::Sharded(info) = shard_catalog::table_shard_class(engine, table_name)? else {
        return Ok(true);
    };
    if allow_foreign_slots_enabled() {
        return Ok(true);
    }
    if info.columns.len() != 1 || !info.columns.first().is_some_and(|c| c.eq_ignore_ascii_case(pk_col)) {
        return Ok(false);
    }
    let Some(col_type) = info.key_types.first() else {
        return Ok(false);
    };
    let datum = datum_for_column(pk_value, col_type)?;
    let slot = slot_of(&[datum]);
    let view = st.map.load();
    view.check_slot_served(Some(&info.root), slot)?;
    Ok(true)
}

fn check_as_of_keyed(
    engine: &StorageEngine,
    map_view: &ShardMapView,
    table: &str,
    slots: &[u16],
    as_of: &AsOfClause,
    params: &[Value],
) -> Result<()> {
    if matches!(as_of, AsOfClause::Now) {
        return Ok(());
    }
    let mut relevant: Vec<&SlotRange> = Vec::new();
    for &slot in slots {
        if let Some(r) = map_view.range_for_slot(slot) {
            if r.arrived_at_scn > 0 || r.move_id.is_some() {
                relevant.push(r);
            }
        }
    }
    if relevant.is_empty() {
        return Ok(());
    }
    check_as_of_against_ranges(engine, table, &relevant, as_of, params)
}

fn check_as_of_unkeyed(
    engine: &StorageEngine,
    map_view: &ShardMapView,
    table: &str,
    as_of: &AsOfClause,
    params: &[Value],
) -> Result<()> {
    if matches!(as_of, AsOfClause::Now) {
        return Ok(());
    }
    let relevant: Vec<&SlotRange> = map_view
        .ranges
        .iter()
        .filter(|r| r.state.is_served() && (r.arrived_at_scn > 0 || r.move_id.is_some()))
        .collect();
    if relevant.is_empty() {
        return Ok(());
    }
    check_as_of_against_ranges(engine, table, &relevant, as_of, params)
}

fn check_as_of_against_ranges(
    engine: &StorageEngine,
    table: &str,
    ranges: &[&SlotRange],
    as_of: &AsOfClause,
    params: &[Value],
) -> Result<()> {
    let resolved_clause = match as_of {
        AsOfClause::TimestampExpr(expr) => {
            let eval = Evaluator::with_parameters(Arc::new(Schema::new(Vec::new())), params.to_vec());
            let v = eval.evaluate(expr, &Tuple::new(Vec::new()))?;
            match v {
                Value::Timestamp(ts) => AsOfClause::Timestamp(ts.to_rfc3339()),
                Value::String(s) => AsOfClause::Timestamp(s),
                _ => return Ok(()),
            }
        }
        other => other.clone(),
    };

    // Check explicit wall-clock timestamp against `since_time` (microseconds since UNIX_EPOCH)
    // BEFORE `resolve_as_of` in case no snapshot exists before `since_time`.
    if let AsOfClause::Timestamp(ref ts_str) = resolved_clause {
        if let Some(target_us) = parse_timestamp_micros(ts_str) {
            for r in ranges {
                if r.since_time > 0 && target_us < r.since_time {
                    return Err(as_of_before_arrival_error(table, r, target_us as u64));
                }
            }
        }
    }

    match &resolved_clause {
        AsOfClause::VersionsBetween { start, .. } => {
            if let Ok(start_scn) = engine.snapshot_manager().resolve_as_of(start) {
                for r in ranges {
                    if r.arrived_at_scn > 0 && start_scn < r.arrived_at_scn {
                        return Err(as_of_before_arrival_error(table, r, start_scn));
                    }
                }
            }
        }
        AsOfClause::Commit(_) | AsOfClause::Now => {}
        single => {
            if let Ok(target_scn) = engine.snapshot_manager().resolve_as_of(single) {
                for r in ranges {
                    if r.arrived_at_scn > 0 && target_scn < r.arrived_at_scn {
                        return Err(as_of_before_arrival_error(table, r, target_scn));
                    }
                }
            } else {
                // If `resolve_as_of` failed because the requested timestamp precedes all local
                // snapshots on a target shard where the range arrived later, report the arrival horizon.
                if let Some(r) = ranges.first() {
                    if r.arrived_at_scn > 0 {
                        return Err(as_of_before_arrival_error(table, r, 0));
                    }
                }
            }
        }
    }
    Ok(())
}

fn parse_timestamp_micros(ts_str: &str) -> Option<i64> {
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(ts_str) {
        return Some(dt.timestamp_micros());
    }
    if let Ok(dt) = chrono::DateTime::parse_from_str(ts_str, "%Y-%m-%d %H:%M:%S%.f%:z")
        .or_else(|_| chrono::DateTime::parse_from_str(ts_str, "%Y-%m-%d %H:%M:%S%:z"))
    {
        return Some(dt.timestamp_micros());
    }
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(ts_str, "%Y-%m-%d %H:%M:%S%.f")
        .or_else(|_| chrono::NaiveDateTime::parse_from_str(ts_str, "%Y-%m-%d %H:%M:%S"))
        .or_else(|_| chrono::NaiveDateTime::parse_from_str(ts_str, "%Y-%m-%dT%H:%M:%S%.f"))
        .or_else(|_| chrono::NaiveDateTime::parse_from_str(ts_str, "%Y-%m-%dT%H:%M:%S"))
    {
        return Some(dt.and_utc().timestamp_micros());
    }
    None
}

fn as_of_before_arrival_error(table: &str, r: &SlotRange, requested: u64) -> Error {
    Error::query_execution(format!(
        "historical read at timestamp {} on sharded table \"{}\" is older than the version-GC low watermark \
         for slot range ({}, {}), which arrived at since_time={} (scn {}); history prior to range arrival \
         is not present on this shard",
        requested, table, r.first, r.last, r.since_time, r.arrived_at_scn
    ))
}

/// Evaluate `hdb_shard_visible(table_name, k1, ...)` for hidden-row filtering.
pub(crate) fn eval_shard_visible(evaluator: &Evaluator, args: &[LogicalExpr], tuple: &Tuple) -> Result<Value> {
    let Some((table_expr, key_exprs)) = args.split_first() else {
        return Err(Error::sql_state(
            "42883",
            "function hdb_shard_visible(text, ...) requires at least 2 arguments",
        ));
    };
    if allow_foreign_slots_enabled() || is_import_or_drop_permit_active() {
        return Ok(Value::Boolean(true));
    }
    let Some(engine) = crate::sql::sequences::current_engine() else {
        return Ok(Value::Boolean(true));
    };
    if !engine.shard_state().is_sharded_node() {
        return Ok(Value::Boolean(true));
    }
    let table_val = evaluator.evaluate(table_expr, tuple)?;
    let Value::String(table_name) = table_val else {
        return Ok(Value::Boolean(true));
    };
    let Some(info) = shard_catalog::shard_key_info(&engine, &table_name)? else {
        return Ok(Value::Boolean(true));
    };
    if key_exprs.len() != info.key_types.len() {
        return Err(Error::sql_state(
            "22023",
            format!(
                "hdb_shard_visible expected {} key column(s) for \"{}\", got {}",
                info.key_types.len(),
                table_name,
                key_exprs.len()
            ),
        ));
    }
    let mut datums = Vec::with_capacity(key_exprs.len());
    for (expr, col_type) in key_exprs.iter().zip(&info.key_types) {
        let val = evaluator.evaluate(expr, tuple)?;
        datums.push(datum_for_column(&val, col_type)?);
    }
    let slot = slot_of(&datums);
    let view = engine.shard_state().map.load();
    Ok(Value::Boolean(
        view.version > 0 && view.confirmed && view.slot_state(slot).is_served(),
    ))
}
