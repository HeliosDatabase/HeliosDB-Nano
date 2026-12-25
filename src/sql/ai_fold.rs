//! Statement-level constant folding for `embed(...)` calls.
//!
//! When `embed('<const>' [, '<provider>'])` (or `embed($1)` with bound query
//! parameters) appears in `ORDER BY v <=> embed(...)`, `WHERE`, or `SELECT`,
//! evaluating it once per statement avoids N outbound HTTP calls over an N-row
//! table and turns the query vector into a `LogicalExpr::Literal(Value::Vector)`
//! so `Executor::try_vector_knn_topk` can dispatch through the HNSW index.

use crate::sql::{Evaluator, LogicalExpr, LogicalPlan};
use crate::{Result, Schema, Tuple, Value};
use std::collections::HashMap;
use std::sync::Arc;

fn is_const_arg(expr: &LogicalExpr) -> bool {
    match expr {
        LogicalExpr::Literal(_) | LogicalExpr::Parameter { .. } => true,
        LogicalExpr::Cast { expr: inner, .. } => is_const_arg(inner),
        _ => false,
    }
}

/// Is `expr` an `embed(…)` call this module folds to a literal?
pub fn is_const_embed(expr: &LogicalExpr) -> bool {
    matches!(expr, LogicalExpr::ScalarFunction { fun, args }
        if fun.eq_ignore_ascii_case("embed") && !args.is_empty() && args.iter().all(is_const_arg))
}

fn expr_has_const_embed(expr: &LogicalExpr) -> bool {
    match expr {
        _ if is_const_embed(expr) => true,
        LogicalExpr::ScalarFunction { args, .. } => args.iter().any(expr_has_const_embed),
        LogicalExpr::BinaryExpr { left, right, .. } => expr_has_const_embed(left) || expr_has_const_embed(right),
        LogicalExpr::UnaryExpr { expr: inner, .. }
        | LogicalExpr::Cast { expr: inner, .. }
        | LogicalExpr::IsNull { expr: inner, .. } => expr_has_const_embed(inner),
        LogicalExpr::Between { expr: e, low, high, .. } => {
            expr_has_const_embed(e) || expr_has_const_embed(low) || expr_has_const_embed(high)
        }
        LogicalExpr::InList { expr: e, list, .. } => expr_has_const_embed(e) || list.iter().any(expr_has_const_embed),
        LogicalExpr::Case {
            expr: base,
            when_then,
            else_result,
        } => {
            base.as_deref().is_some_and(expr_has_const_embed)
                || when_then
                    .iter()
                    .any(|(w, t)| expr_has_const_embed(w) || expr_has_const_embed(t))
                || else_result.as_deref().is_some_and(expr_has_const_embed)
        }
        _ => false,
    }
}

fn plan_has_scan_leaf(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Scan { .. } | LogicalPlan::FilteredScan { .. } | LogicalPlan::TableFunction { .. } => true,
        LogicalPlan::Sort { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Aggregate { input, .. } => plan_has_scan_leaf(input),
        LogicalPlan::Join { left, right, .. } => plan_has_scan_leaf(left) || plan_has_scan_leaf(right),
        LogicalPlan::With { query, .. } => plan_has_scan_leaf(query),
        _ => false,
    }
}

fn plan_needs_const_embed_fold(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort { input, exprs, .. } => {
            exprs.iter().any(expr_has_const_embed) || plan_needs_const_embed_fold(input)
        }
        LogicalPlan::Project { input, exprs, .. } => {
            (plan_has_scan_leaf(input) && exprs.iter().any(expr_has_const_embed)) || plan_needs_const_embed_fold(input)
        }
        LogicalPlan::Filter { input, predicate } => {
            expr_has_const_embed(predicate) || plan_needs_const_embed_fold(input)
        }
        LogicalPlan::FilteredScan { predicate, .. } => predicate.as_ref().is_some_and(expr_has_const_embed),
        LogicalPlan::Limit { input, .. } | LogicalPlan::Aggregate { input, .. } => plan_needs_const_embed_fold(input),
        LogicalPlan::Join { left, right, on, .. } => {
            on.as_ref().is_some_and(expr_has_const_embed)
                || plan_needs_const_embed_fold(left)
                || plan_needs_const_embed_fold(right)
        }
        LogicalPlan::With { ctes, query, .. } => {
            ctes.iter().any(|c| plan_needs_const_embed_fold(&c.1)) || plan_needs_const_embed_fold(query)
        }
        _ => false,
    }
}

struct EmbedFolder {
    evaluator: Evaluator,
    empty_tuple: Tuple,
    memo: HashMap<(String, Option<String>), Value>,
}

impl EmbedFolder {
    fn new(params: &[Value]) -> Self {
        let empty_schema = Arc::new(Schema::new(Vec::new()));
        Self {
            evaluator: Evaluator::with_parameters(empty_schema, params.to_vec()),
            empty_tuple: Tuple::new(Vec::new()),
            memo: HashMap::new(),
        }
    }

    fn eval_const_val(&self, expr: &LogicalExpr) -> Result<Value> {
        self.evaluator.evaluate(expr, &self.empty_tuple)
    }

    fn fold_expr(&mut self, expr: &LogicalExpr) -> Result<LogicalExpr> {
        match expr {
            LogicalExpr::ScalarFunction { fun, args }
                if fun.eq_ignore_ascii_case("embed") && !args.is_empty() && args.iter().all(is_const_arg) =>
            {
                let first = args
                    .first()
                    .map(|e| self.eval_const_val(e))
                    .transpose()?
                    .unwrap_or(Value::Null);
                let second = match args.get(1) {
                    Some(e) => Some(self.eval_const_val(e)?),
                    None => None,
                };
                if matches!(first, Value::Null) {
                    return Ok(LogicalExpr::Literal(Value::Null));
                }
                let key_opt = match (&first, &second) {
                    (Value::String(t), None | Some(Value::Null)) => Some((t.clone(), None)),
                    (Value::String(t), Some(Value::String(p))) => Some((t.clone(), Some(p.clone()))),
                    _ => None,
                };
                if let Some(cache_key) = key_opt {
                    if let Some(cached) = self.memo.get(&cache_key) {
                        return Ok(LogicalExpr::Literal(cached.clone()));
                    }
                    let evaluated = self.evaluator.evaluate(expr, &self.empty_tuple)?;
                    self.memo.insert(cache_key, evaluated.clone());
                    return Ok(LogicalExpr::Literal(evaluated));
                }
                let evaluated = self.evaluator.evaluate(expr, &self.empty_tuple)?;
                Ok(LogicalExpr::Literal(evaluated))
            }
            LogicalExpr::ScalarFunction { fun, args } => {
                let mut out = Vec::with_capacity(args.len());
                for a in args {
                    out.push(self.fold_expr(a)?);
                }
                Ok(LogicalExpr::ScalarFunction {
                    fun: fun.clone(),
                    args: out,
                })
            }
            LogicalExpr::BinaryExpr { left, op, right } => Ok(LogicalExpr::BinaryExpr {
                left: Box::new(self.fold_expr(left)?),
                op: *op,
                right: Box::new(self.fold_expr(right)?),
            }),
            LogicalExpr::UnaryExpr { op, expr: inner } => Ok(LogicalExpr::UnaryExpr {
                op: *op,
                expr: Box::new(self.fold_expr(inner)?),
            }),
            LogicalExpr::Cast { expr: inner, data_type } => Ok(LogicalExpr::Cast {
                expr: Box::new(self.fold_expr(inner)?),
                data_type: data_type.clone(),
            }),
            LogicalExpr::IsNull { expr: inner, is_null } => Ok(LogicalExpr::IsNull {
                expr: Box::new(self.fold_expr(inner)?),
                is_null: *is_null,
            }),
            LogicalExpr::Between {
                expr: e,
                low,
                high,
                negated,
            } => Ok(LogicalExpr::Between {
                expr: Box::new(self.fold_expr(e)?),
                low: Box::new(self.fold_expr(low)?),
                high: Box::new(self.fold_expr(high)?),
                negated: *negated,
            }),
            LogicalExpr::InList { expr: e, list, negated } => {
                let mut folded_list = Vec::with_capacity(list.len());
                for item in list {
                    folded_list.push(self.fold_expr(item)?);
                }
                Ok(LogicalExpr::InList {
                    expr: Box::new(self.fold_expr(e)?),
                    list: folded_list,
                    negated: *negated,
                })
            }
            LogicalExpr::Case {
                expr: base,
                when_then,
                else_result,
            } => {
                let folded_base = match base {
                    Some(op) => Some(Box::new(self.fold_expr(op)?)),
                    None => None,
                };
                let mut folded_wt = Vec::with_capacity(when_then.len());
                for (w, t) in when_then {
                    folded_wt.push((self.fold_expr(w)?, self.fold_expr(t)?));
                }
                let folded_else = match else_result {
                    Some(el) => Some(Box::new(self.fold_expr(el)?)),
                    None => None,
                };
                Ok(LogicalExpr::Case {
                    expr: folded_base,
                    when_then: folded_wt,
                    else_result: folded_else,
                })
            }
            other => Ok(other.clone()),
        }
    }

    fn fold_plan(&mut self, plan: &LogicalPlan) -> Result<LogicalPlan> {
        match plan {
            LogicalPlan::Sort { input, exprs, asc } => {
                let folded_input = Box::new(self.fold_plan(input)?);
                let mut folded_exprs = Vec::with_capacity(exprs.len());
                for e in exprs {
                    folded_exprs.push(self.fold_expr(e)?);
                }
                Ok(LogicalPlan::Sort {
                    input: folded_input,
                    exprs: folded_exprs,
                    asc: asc.clone(),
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
                let folded_input = Box::new(self.fold_plan(input)?);
                let mut folded_exprs = Vec::with_capacity(exprs.len());
                for e in exprs {
                    folded_exprs.push(self.fold_expr(e)?);
                }
                Ok(LogicalPlan::Project {
                    input: folded_input,
                    exprs: folded_exprs,
                    aliases: aliases.clone(),
                    distinct: *distinct,
                    distinct_on: distinct_on.clone(),
                    source_alias: source_alias.clone(),
                })
            }
            LogicalPlan::Filter { input, predicate } => Ok(LogicalPlan::Filter {
                input: Box::new(self.fold_plan(input)?),
                predicate: self.fold_expr(predicate)?,
            }),
            LogicalPlan::FilteredScan {
                table_name,
                alias,
                schema,
                projection,
                predicate,
                as_of,
            } => {
                let folded_pred = match predicate {
                    Some(p) => Some(self.fold_expr(p)?),
                    None => None,
                };
                Ok(LogicalPlan::FilteredScan {
                    table_name: table_name.clone(),
                    alias: alias.clone(),
                    schema: schema.clone(),
                    projection: projection.clone(),
                    predicate: folded_pred,
                    as_of: as_of.clone(),
                })
            }
            LogicalPlan::Limit {
                input,
                limit,
                offset,
                limit_param,
                offset_param,
            } => Ok(LogicalPlan::Limit {
                input: Box::new(self.fold_plan(input)?),
                limit: *limit,
                offset: *offset,
                limit_param: *limit_param,
                offset_param: *offset_param,
            }),
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                lateral,
            } => {
                let folded_on = match on {
                    Some(e) => Some(self.fold_expr(e)?),
                    None => None,
                };
                Ok(LogicalPlan::Join {
                    left: Box::new(self.fold_plan(left)?),
                    right: Box::new(self.fold_plan(right)?),
                    join_type: *join_type,
                    on: folded_on,
                    lateral: *lateral,
                })
            }
            other => Ok(other.clone()),
        }
    }
}

/// Rewrite constant `embed(...)` invocations in `plan` once per statement.
/// Returns `Ok(None)` when `plan` contains no constant `embed(...)` over a scan/sort.
pub fn fold_const_ai_in_plan(plan: &LogicalPlan, params: &[Value]) -> Result<Option<LogicalPlan>> {
    if !plan_needs_const_embed_fold(plan) {
        return Ok(None);
    }
    let mut folder = EmbedFolder::new(params);
    let rewritten = folder.fold_plan(plan)?;
    Ok(Some(rewritten))
}
