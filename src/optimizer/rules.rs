//! Optimization rules
//!
//! Standard textbook optimization rules for query plan transformation.
//! Each rule transforms a logical plan to an equivalent but more efficient plan.

#![allow(unreachable_patterns)]

use super::cost::{ColumnStats, CostEstimator};
use crate::sql::evaluator::Evaluator;
use crate::sql::logical_plan::{BinaryOperator, LogicalExpr, LogicalPlan};
use crate::Result;
use std::collections::HashSet;

/// Trait for optimization rules
pub trait OptimizationRule: Send + Sync {
    /// Get the name of this rule
    fn name(&self) -> &'static str;

    /// Apply the rule to a logical plan
    /// Returns Some(new_plan) if the rule was applied, None if not applicable
    fn apply(&self, plan: LogicalPlan, cost_estimator: &CostEstimator) -> Result<Option<LogicalPlan>>;

    /// Check if this rule is applicable to a plan
    fn is_applicable(&self, plan: &LogicalPlan) -> bool;
}

// =============================================================================
// Rule 1: Selection Pushdown (Filter Pushdown)
// =============================================================================

/// Pushes filter predicates as close to the data source as possible
///
/// Example transformation:
/// ```text
/// Project(Filter(Scan)) -> Filter(Scan)  // Push filter below projection
/// Filter(Filter(Scan)) -> Filter(Scan)   // Merge multiple filters
/// Join(Filter(A), B) -> Filter(Join(A, B))  // Push filter before join
/// ```
pub struct SelectionPushdownRule;

impl SelectionPushdownRule {
    /// The longest `AND` list that becomes one filter per part. Every part is a
    /// level of the plan then, and the passes that merge and split the filters again
    /// double their work with each one. A longer list stays one filter: it goes
    /// through projections and joins like that, a scan reads its parts itself, and
    /// the executor evaluates the parts without a subquery first
    /// (`executor::scan::LongCondition`).
    pub(crate) const MOST_PARTS: usize = 8;

    /// Create a new selection pushdown rule
    pub fn new() -> Self {
        Self
    }

    /// Push filter through projection
    fn push_through_projection(
        &self,
        mut project: Box<LogicalPlan>,
        filter_pred: LogicalExpr,
    ) -> Result<Option<LogicalPlan>> {
        if let LogicalPlan::Project {
            input,
            exprs,
            aliases,
            distinct,
            distinct_on,
            source_alias,
        } = project.as_mut()
        {
            if source_alias.is_some() && Self::contains_subquery(&filter_pred) {
                return Ok(None);
            }
            let filter_pred = match source_alias.as_deref() {
                Some(alias) => Self::strip_source_alias_qualifier(filter_pred, alias),
                None => filter_pred,
            };
            if *distinct
                || distinct_on.is_some()
                || exprs.iter().any(Self::contains_window_call)
                || Self::predicate_names_aggregate_alias(&filter_pred, exprs, aliases)
                || (source_alias.is_some() && Self::contains_subquery(&filter_pred))
            {
                return Ok(None);
            }
            let rewritten_pred = Self::rewrite_predicate_for_pushdown(&filter_pred, exprs, aliases);

            let new_filter = LogicalPlan::Filter {
                input: Box::new(input.take()),
                predicate: rewritten_pred,
            };

            Ok(Some(LogicalPlan::Project {
                input: Box::new(new_filter),
                exprs: std::mem::take(exprs),
                aliases: std::mem::take(aliases),
                distinct: *distinct,
                distinct_on: distinct_on.take(),
                source_alias: source_alias.take(),
            }))
        } else {
            Ok(None)
        }
    }

    /// GH#29: turn `alias.col` into the bare `col` for every column reference
    /// of `pred` whose qualifier is exactly `alias` (the `source_alias` of the
    /// projection the predicate is being pushed through). Uses the shared
    /// column walker, so sub-plans and aggregate/window arguments are left
    /// untouched, exactly like the alias rewrite below.
    fn strip_source_alias_qualifier(pred: LogicalExpr, alias: &str) -> LogicalExpr {
        crate::sql::evaluator::map_column_refs(pred, &mut |table, name| match table {
            Some(ref q) if q == alias => LogicalExpr::Column { table: None, name },
            other => LogicalExpr::Column { table: other, name },
        })
    }

    /// GH#29 (c3, m5): does any bare column reference of `pred` name a
    /// projection alias whose expression contains an aggregate call? Such a
    /// reference must stay above the projection.
    fn predicate_names_aggregate_alias(pred: &LogicalExpr, exprs: &[LogicalExpr], aliases: &[String]) -> bool {
        let mut hit = false;
        let _ = crate::sql::evaluator::map_column_refs(pred.clone(), &mut |table, name| {
            if table.is_none() {
                if let Some(idx) = aliases.iter().position(|a| *a == name) {
                    if exprs.get(idx).is_some_and(Self::contains_operator_managed_call) {
                        hit = true;
                    }
                }
            }
            LogicalExpr::Column { table, name }
        });
        hit
    }

    /// Is there a subquery (`EXISTS`, `IN (SELECT …)`, a scalar subquery)
    /// anywhere inside `expr`?
    fn contains_subquery(expr: &LogicalExpr) -> bool {
        match expr {
            LogicalExpr::Exists { .. } | LogicalExpr::InSubquery { .. } | LogicalExpr::ScalarSubquery { .. } => true,
            other => Self::walk_children_any(other, Self::contains_subquery),
        }
    }

    /// Does a subquery in `conjunct` name a column of a join input other than
    /// the one input the rest of `conjunct` names? Then it can run only for a
    /// row of the join: [`Self::extract_column_table_refs`] does not look into
    /// subqueries, so its answer alone must not decide where `conjunct` goes.
    fn subquery_needs_joined_row(
        conjunct: &LogicalExpr,
        left: &LogicalPlan,
        right: &LogicalPlan,
        touches_left: bool,
        touches_right: bool,
    ) -> bool {
        use crate::sql::executor::outer_refs::subquery_names_row_of;
        Self::contains_subquery(conjunct)
            && ((touches_right && subquery_names_row_of(conjunct, left))
                || (touches_left && subquery_names_row_of(conjunct, right)))
    }

    /// Is there a window call anywhere inside `expr`?
    fn contains_window_call(expr: &LogicalExpr) -> bool {
        match expr {
            LogicalExpr::WindowFunction { .. } => true,
            other => Self::walk_children_any(other, Self::contains_window_call),
        }
    }

    /// Is there a window or aggregate call anywhere inside `expr`?
    fn contains_operator_managed_call(expr: &LogicalExpr) -> bool {
        match expr {
            LogicalExpr::AggregateFunction { .. } | LogicalExpr::WindowFunction { .. } => true,
            other => Self::walk_children_any(other, Self::contains_operator_managed_call),
        }
    }

    /// `any` over the scalar children of `expr` (sub-plans are separate
    /// scopes and are not descended into); the window / aggregate arms are
    /// the callers' own.
    fn walk_children_any(expr: &LogicalExpr, pred: fn(&LogicalExpr) -> bool) -> bool {
        match expr {
            LogicalExpr::AggregateFunction { args, .. } | LogicalExpr::ScalarFunction { args, .. } => {
                args.iter().any(pred)
            }
            LogicalExpr::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => args.iter().any(pred) || partition_by.iter().any(pred) || order_by.iter().any(|(e, _)| pred(e)),
            LogicalExpr::BinaryExpr { left, right, .. } => pred(left) || pred(right),
            LogicalExpr::UnaryExpr { expr, .. }
            | LogicalExpr::Cast { expr, .. }
            | LogicalExpr::IsNull { expr, .. }
            | LogicalExpr::InSet { expr, .. } => pred(expr),
            LogicalExpr::Between { expr, low, high, .. } => pred(expr) || pred(low) || pred(high),
            LogicalExpr::InList { expr, list, .. } => pred(expr) || list.iter().any(pred),
            LogicalExpr::Case {
                expr,
                when_then,
                else_result,
            } => {
                expr.as_deref().is_some_and(pred)
                    || when_then.iter().any(|(when, then)| pred(when) || pred(then))
                    || else_result.as_deref().is_some_and(pred)
            }
            LogicalExpr::Tuple { items } => items.iter().any(pred),
            LogicalExpr::ArraySubscript { array, index } => pred(array) || pred(index),
            LogicalExpr::Column { .. }
            | LogicalExpr::BoundColumn { .. }
            | LogicalExpr::Literal(_)
            | LogicalExpr::ScalarSubquery { .. }
            | LogicalExpr::InSubquery { .. }
            | LogicalExpr::Exists { .. }
            | LogicalExpr::DefaultValue
            | LogicalExpr::Wildcard
            | LogicalExpr::Parameter { .. }
            | LogicalExpr::NewRow { .. }
            | LogicalExpr::OldRow { .. } => false,
        }
    }

    /// Rewrite a filter predicate for pushdown below a projection.
    ///
    /// Replaces column references that match projection aliases with
    /// the corresponding projection expressions, so the predicate
    /// is valid against the projection's input schema.
    fn rewrite_predicate_for_pushdown(
        pred: &LogicalExpr,
        proj_exprs: &[LogicalExpr],
        proj_aliases: &[String],
    ) -> LogicalExpr {
        match pred {
            LogicalExpr::Column { table: None, name } => {
                // Check if this column name matches a projection alias
                if let Some(idx) = proj_aliases.iter().position(|a| a == name) {
                    if let Some(expr) = proj_exprs.get(idx) {
                        return expr.clone();
                    }
                }
                pred.clone()
            }
            LogicalExpr::BinaryExpr { left, op, right } => LogicalExpr::BinaryExpr {
                left: Box::new(Self::rewrite_predicate_for_pushdown(left, proj_exprs, proj_aliases)),
                op: op.clone(),
                right: Box::new(Self::rewrite_predicate_for_pushdown(right, proj_exprs, proj_aliases)),
            },
            LogicalExpr::UnaryExpr { op, expr } => LogicalExpr::UnaryExpr {
                op: *op,
                expr: Box::new(Self::rewrite_predicate_for_pushdown(expr, proj_exprs, proj_aliases)),
            },
            LogicalExpr::IsNull { expr, is_null } => LogicalExpr::IsNull {
                expr: Box::new(Self::rewrite_predicate_for_pushdown(expr, proj_exprs, proj_aliases)),
                is_null: *is_null,
            },
            LogicalExpr::Between {
                expr,
                low,
                high,
                negated,
            } => LogicalExpr::Between {
                expr: Box::new(Self::rewrite_predicate_for_pushdown(expr, proj_exprs, proj_aliases)),
                low: Box::new(Self::rewrite_predicate_for_pushdown(low, proj_exprs, proj_aliases)),
                high: Box::new(Self::rewrite_predicate_for_pushdown(high, proj_exprs, proj_aliases)),
                negated: *negated,
            },
            LogicalExpr::InList { expr, list, negated } => LogicalExpr::InList {
                expr: Box::new(Self::rewrite_predicate_for_pushdown(expr, proj_exprs, proj_aliases)),
                list: list
                    .iter()
                    .map(|e| Self::rewrite_predicate_for_pushdown(e, proj_exprs, proj_aliases))
                    .collect(),
                negated: *negated,
            },
            LogicalExpr::Case {
                expr: case_expr,
                when_then,
                else_result,
            } => LogicalExpr::Case {
                expr: case_expr
                    .as_ref()
                    .map(|o| Box::new(Self::rewrite_predicate_for_pushdown(o, proj_exprs, proj_aliases))),
                when_then: when_then
                    .iter()
                    .map(|(w, t)| {
                        (
                            Self::rewrite_predicate_for_pushdown(w, proj_exprs, proj_aliases),
                            Self::rewrite_predicate_for_pushdown(t, proj_exprs, proj_aliases),
                        )
                    })
                    .collect(),
                else_result: else_result
                    .as_ref()
                    .map(|e| Box::new(Self::rewrite_predicate_for_pushdown(e, proj_exprs, proj_aliases))),
            },
            LogicalExpr::ScalarFunction { fun, args } => LogicalExpr::ScalarFunction {
                fun: fun.clone(),
                args: args
                    .iter()
                    .map(|a| Self::rewrite_predicate_for_pushdown(a, proj_exprs, proj_aliases))
                    .collect(),
            },
            LogicalExpr::Cast { expr, data_type } => LogicalExpr::Cast {
                expr: Box::new(Self::rewrite_predicate_for_pushdown(expr, proj_exprs, proj_aliases)),
                data_type: data_type.clone(),
            },
            // For all other expression types (literals, wildcards, subqueries,
            // table-qualified columns, etc.), return as-is
            _ => pred.clone(),
        }
    }

    /// Merge consecutive filters using AND
    fn merge_filters(
        &self,
        mut inner_filter: Box<LogicalPlan>,
        outer_pred: LogicalExpr,
    ) -> Result<Option<LogicalPlan>> {
        if let LogicalPlan::Filter {
            input,
            predicate: inner_pred,
        } = inner_filter.as_mut()
        {
            // Combine predicates with AND
            let combined = LogicalExpr::BinaryExpr {
                left: Box::new(outer_pred),
                op: BinaryOperator::And,
                right: Box::new(std::mem::replace(inner_pred, LogicalExpr::DefaultValue)),
            };

            Ok(Some(LogicalPlan::Filter {
                input: Box::new(input.take()),
                predicate: combined,
            }))
        } else {
            Ok(None)
        }
    }

    /// Split AND predicates and push each part down separately, up to
    /// [`Self::MOST_PARTS`]
    fn split_and_push_conjuncts(
        &self,
        mut input: Box<LogicalPlan>,
        predicate: LogicalExpr,
    ) -> Result<Option<LogicalPlan>> {
        let conjuncts = Self::extract_conjuncts(&predicate);

        if conjuncts.len() <= 1 || conjuncts.len() > Self::MOST_PARTS {
            return Ok(None); // Nothing to split
        }

        // Create nested filters for each conjunct
        let mut current = input.take();
        for conjunct in conjuncts {
            current = LogicalPlan::Filter {
                input: Box::new(current),
                predicate: conjunct,
            };
        }

        Ok(Some(current))
    }

    /// Push filter predicates through a join.
    ///
    /// Splits AND conjuncts and classifies each by which side of the join it
    /// references. Predicates that only touch the left side push below as
    /// Filter(left), those touching only the right side push below as
    /// Filter(right), and cross-table predicates remain above the join.
    fn push_through_join(
        &self,
        mut join_node: Box<LogicalPlan>,
        predicate: LogicalExpr,
    ) -> Result<Option<LogicalPlan>> {
        if let LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            lateral,
        } = join_node.as_mut()
        {
            // Collect table names/aliases reachable from each side
            let left_tables = Self::collect_table_refs(left);
            let right_tables = Self::collect_table_refs(right);

            // Split predicate into AND conjuncts
            let conjuncts = Self::extract_conjuncts(&predicate);

            let mut left_preds = Vec::new();
            let mut right_preds = Vec::new();
            let mut on_preds = Vec::new();
            let mut remaining_preds = Vec::new();

            for conjunct in conjuncts {
                let refs = Self::extract_column_table_refs(&conjunct);

                // If no table qualifiers, can't push down safely
                if refs.is_empty() {
                    remaining_preds.push(conjunct);
                    continue;
                }

                if Self::has_unqualified_column_ref(&conjunct) {
                    remaining_preds.push(conjunct);
                    continue;
                }

                let touches_left = refs.iter().any(|r| left_tables.contains(r));
                let touches_right = refs.iter().any(|r| right_tables.contains(r));

                // Above the join a correlated subquery runs for each joined
                // row. Below it, or in ON, the row it names is not there.
                if Self::subquery_needs_joined_row(&conjunct, left, right, touches_left, touches_right) {
                    remaining_preds.push(conjunct);
                    continue;
                }

                match (touches_left, touches_right) {
                    (true, false) => {
                        if matches!(
                            *join_type,
                            crate::sql::JoinType::Inner | crate::sql::JoinType::Left | crate::sql::JoinType::Cross
                        ) {
                            left_preds.push(conjunct);
                        } else {
                            remaining_preds.push(conjunct);
                        }
                    }
                    (false, true) => {
                        if matches!(
                            *join_type,
                            crate::sql::JoinType::Inner | crate::sql::JoinType::Right | crate::sql::JoinType::Cross
                        ) {
                            right_preds.push(conjunct);
                        } else {
                            remaining_preds.push(conjunct);
                        }
                    }
                    (true, true)
                        if !*lateral
                            && matches!(*join_type, crate::sql::JoinType::Cross | crate::sql::JoinType::Inner)
                            && refs.iter().all(|r| left_tables.contains(r) || right_tables.contains(r)) =>
                    {
                        on_preds.push(conjunct);
                    }
                    _ => remaining_preds.push(conjunct),
                }
            }

            // Only proceed if we can push at least one predicate down or into ON
            if left_preds.is_empty() && right_preds.is_empty() && on_preds.is_empty() {
                return Ok(None);
            }

            // Wrap left input with pushed-down filters
            let new_left = if left_preds.is_empty() {
                Box::new(left.take())
            } else {
                let combined = Self::combine_conjuncts(left_preds);
                Box::new(LogicalPlan::Filter {
                    input: Box::new(left.take()),
                    predicate: combined,
                })
            };

            // Wrap right input with pushed-down filters
            let new_right = if right_preds.is_empty() {
                Box::new(right.take())
            } else {
                let combined = Self::combine_conjuncts(right_preds);
                Box::new(LogicalPlan::Filter {
                    input: Box::new(right.take()),
                    predicate: combined,
                })
            };

            let join_type_val = *join_type;
            let (new_join_type, new_on) = if on_preds.is_empty() {
                (join_type_val, on.take())
            } else {
                let mut all_on = Vec::new();
                if let Some(existing) = on.take() {
                    all_on.push(existing);
                }
                all_on.extend(on_preds);
                let combined_on = Self::combine_conjuncts(all_on);
                let upgraded = if matches!(join_type_val, crate::sql::JoinType::Cross) {
                    crate::sql::JoinType::Inner
                } else {
                    join_type_val
                };
                (upgraded, Some(combined_on))
            };

            // Reconstruct join
            let new_join = LogicalPlan::Join {
                left: new_left,
                right: new_right,
                join_type: new_join_type,
                on: new_on,
                lateral: *lateral,
            };

            // If remaining predicates exist, wrap with Filter
            if remaining_preds.is_empty() {
                Ok(Some(new_join))
            } else {
                let combined = Self::combine_conjuncts(remaining_preds);
                Ok(Some(LogicalPlan::Filter {
                    input: Box::new(new_join),
                    predicate: combined,
                }))
            }
        } else {
            Ok(None)
        }
    }

    /// Collect all table names and aliases reachable from a plan subtree
    pub(crate) fn collect_table_refs(plan: &LogicalPlan) -> HashSet<String> {
        let mut refs = HashSet::new();
        Self::collect_table_refs_inner(plan, &mut refs);
        refs
    }

    fn collect_table_refs_inner(plan: &LogicalPlan, refs: &mut HashSet<String>) {
        let mut stack = vec![plan];
        while let Some(cur) = stack.pop() {
            match cur {
                LogicalPlan::Scan { table_name, alias, .. } | LogicalPlan::FilteredScan { table_name, alias, .. } => {
                    refs.insert(table_name.clone());
                    if let Some(a) = alias {
                        refs.insert(a.clone());
                    }
                }
                LogicalPlan::TableFunction {
                    function_name, alias, ..
                } => {
                    refs.insert(function_name.clone());
                    if let Some(a) = alias {
                        refs.insert(a.clone());
                    }
                }
                LogicalPlan::Filter { input, .. }
                | LogicalPlan::Sort { input, .. }
                | LogicalPlan::Limit { input, .. }
                | LogicalPlan::LockRows { input, .. }
                | LogicalPlan::Aggregate { input, .. } => stack.push(input),
                LogicalPlan::Project {
                    input, source_alias, ..
                } => {
                    // GH#29: a derived table / view is a range entry of its own,
                    // named by its alias, so `s.x = 1` can be pushed to its side of
                    // a join (and then through the projection, see
                    // `strip_source_alias_qualifier`).
                    if let Some(alias) = source_alias {
                        refs.insert(alias.clone());
                    }
                    stack.push(input);
                }
                LogicalPlan::Join { left, right, .. } => {
                    stack.push(right);
                    stack.push(left);
                }
                _ => {}
            }
        }
    }

    /// Extract all table references from column expressions in a predicate
    pub(crate) fn extract_column_table_refs(expr: &LogicalExpr) -> HashSet<String> {
        let mut refs = HashSet::new();
        Self::extract_column_table_refs_inner(expr, &mut refs);
        refs
    }

    /// Does `expr` reference any column WITHOUT a table qualifier?
    ///
    /// A conjunct that does cannot be attributed to one side of a join by
    /// [`Self::extract_column_table_refs`] alone (which collects qualifiers
    /// and is therefore blind to a bare name), so it must not be pushed —
    /// see the call site in [`JoinPredicatePushdownRule`] (GH#29 c7, M2b).
    /// Walks the same node set as `extract_column_table_refs_inner`; a node
    /// neither of them descends into is not pushable anyway (the rule's
    /// `_ => keep_on` arms), so the two stay in step.
    pub(crate) fn has_unqualified_column_ref(expr: &LogicalExpr) -> bool {
        let mut found = false;
        Self::has_unqualified_column_ref_inner(expr, &mut found);
        found
    }

    fn has_unqualified_column_ref_inner(expr: &LogicalExpr, found: &mut bool) {
        if *found {
            return;
        }
        match expr {
            LogicalExpr::Column { table: None, .. } | LogicalExpr::Wildcard => *found = true,
            LogicalExpr::Column { table: Some(_), .. } => {}
            LogicalExpr::BinaryExpr { left, right, .. } => {
                Self::has_unqualified_column_ref_inner(left, found);
                Self::has_unqualified_column_ref_inner(right, found);
            }
            LogicalExpr::UnaryExpr { expr, .. } | LogicalExpr::IsNull { expr, .. } => {
                Self::has_unqualified_column_ref_inner(expr, found);
            }
            LogicalExpr::InList { expr, list, .. } => {
                Self::has_unqualified_column_ref_inner(expr, found);
                for item in list {
                    Self::has_unqualified_column_ref_inner(item, found);
                }
            }
            LogicalExpr::InSet { expr, .. } => Self::has_unqualified_column_ref_inner(expr, found),
            LogicalExpr::Between { expr, low, high, .. } => {
                Self::has_unqualified_column_ref_inner(expr, found);
                Self::has_unqualified_column_ref_inner(low, found);
                Self::has_unqualified_column_ref_inner(high, found);
            }
            LogicalExpr::Case {
                expr,
                when_then,
                else_result,
            } => {
                if let Some(op) = expr {
                    Self::has_unqualified_column_ref_inner(op, found);
                }
                for (w, t) in when_then {
                    Self::has_unqualified_column_ref_inner(w, found);
                    Self::has_unqualified_column_ref_inner(t, found);
                }
                if let Some(e) = else_result {
                    Self::has_unqualified_column_ref_inner(e, found);
                }
            }
            LogicalExpr::Cast { expr, .. } => Self::has_unqualified_column_ref_inner(expr, found),
            LogicalExpr::ScalarFunction { args, .. } | LogicalExpr::AggregateFunction { args, .. } => {
                for arg in args {
                    Self::has_unqualified_column_ref_inner(arg, found);
                }
            }
            LogicalExpr::ArraySubscript { array, index } => {
                Self::has_unqualified_column_ref_inner(array, found);
                Self::has_unqualified_column_ref_inner(index, found);
            }
            LogicalExpr::Tuple { items } => {
                for item in items {
                    Self::has_unqualified_column_ref_inner(item, found);
                }
            }
            _ => {} // Literals, parameters, subqueries, row markers…
        }
    }

    fn extract_column_table_refs_inner(expr: &LogicalExpr, refs: &mut HashSet<String>) {
        match expr {
            LogicalExpr::Column { table: Some(t), .. } => {
                refs.insert(t.clone());
            }
            LogicalExpr::BinaryExpr { left, right, .. } => {
                Self::extract_column_table_refs_inner(left, refs);
                Self::extract_column_table_refs_inner(right, refs);
            }
            LogicalExpr::UnaryExpr { expr, .. } => {
                Self::extract_column_table_refs_inner(expr, refs);
            }
            LogicalExpr::IsNull { expr, .. } => {
                Self::extract_column_table_refs_inner(expr, refs);
            }
            LogicalExpr::InList { expr, list, .. } => {
                Self::extract_column_table_refs_inner(expr, refs);
                for item in list {
                    Self::extract_column_table_refs_inner(item, refs);
                }
            }
            LogicalExpr::Between { expr, low, high, .. } => {
                Self::extract_column_table_refs_inner(expr, refs);
                Self::extract_column_table_refs_inner(low, refs);
                Self::extract_column_table_refs_inner(high, refs);
            }
            LogicalExpr::Case {
                expr,
                when_then,
                else_result,
            } => {
                if let Some(op) = expr {
                    Self::extract_column_table_refs_inner(op, refs);
                }
                for (w, t) in when_then {
                    Self::extract_column_table_refs_inner(w, refs);
                    Self::extract_column_table_refs_inner(t, refs);
                }
                if let Some(e) = else_result {
                    Self::extract_column_table_refs_inner(e, refs);
                }
            }
            LogicalExpr::ScalarFunction { args, .. } | LogicalExpr::AggregateFunction { args, .. } => {
                for arg in args {
                    Self::extract_column_table_refs_inner(arg, refs);
                }
            }
            LogicalExpr::Cast { expr, .. } | LogicalExpr::InSet { expr, .. } => {
                Self::extract_column_table_refs_inner(expr, refs);
            }
            LogicalExpr::ArraySubscript { array, index } => {
                Self::extract_column_table_refs_inner(array, refs);
                Self::extract_column_table_refs_inner(index, refs);
            }
            LogicalExpr::Tuple { items } => {
                for item in items {
                    Self::extract_column_table_refs_inner(item, refs);
                }
            }
            _ => {} // Literals, parameters, wildcards, etc.
        }
    }

    /// Combine conjuncts with AND
    pub(crate) fn combine_conjuncts(conjuncts: Vec<LogicalExpr>) -> LogicalExpr {
        debug_assert!(!conjuncts.is_empty());
        StorageFilterPushdownRule::combine_predicates(conjuncts)
            .unwrap_or(LogicalExpr::Literal(crate::Value::Boolean(true)))
    }

    /// Extract AND conjuncts from a predicate
    pub(crate) fn extract_conjuncts(expr: &LogicalExpr) -> Vec<LogicalExpr> {
        match expr {
            LogicalExpr::BinaryExpr {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                let mut result = Self::extract_conjuncts(left);
                result.extend(Self::extract_conjuncts(right));
                result
            }
            _ => vec![expr.clone()],
        }
    }
}

impl OptimizationRule for SelectionPushdownRule {
    fn name(&self) -> &'static str {
        "SelectionPushdown"
    }

    fn is_applicable(&self, plan: &LogicalPlan) -> bool {
        matches!(plan, LogicalPlan::Filter { .. })
    }

    fn apply(&self, mut plan: LogicalPlan, _cost_estimator: &CostEstimator) -> Result<Option<LogicalPlan>> {
        match &mut plan {
            LogicalPlan::Filter { input, predicate } => {
                // Try to push filter through projection
                if matches!(**input, LogicalPlan::Project { .. }) {
                    return self.push_through_projection(
                        Box::new(input.take()),
                        std::mem::replace(predicate, LogicalExpr::DefaultValue),
                    );
                }

                // Try to merge with inner filter
                if matches!(**input, LogicalPlan::Filter { .. }) {
                    return self.merge_filters(
                        Box::new(input.take()),
                        std::mem::replace(predicate, LogicalExpr::DefaultValue),
                    );
                }

                // Try to push filter through join
                if matches!(**input, LogicalPlan::Join { .. }) {
                    return self.push_through_join(
                        Box::new(input.take()),
                        std::mem::replace(predicate, LogicalExpr::DefaultValue),
                    );
                }

                // Try to split AND conjuncts
                self.split_and_push_conjuncts(
                    Box::new(input.take()),
                    std::mem::replace(predicate, LogicalExpr::DefaultValue),
                )
            }
            _ => Ok(None),
        }
    }
}

impl Default for SelectionPushdownRule {
    fn default() -> Self {
        Self::new()
    }
}

// =============================================================================
// Rule 2: Projection Pruning (Column Elimination)
// =============================================================================

/// Removes unused columns from projections to reduce data transfer
///
/// Example transformation:
/// ```text
/// Project(a, b) <- Project(a, b, c) <- Scan
/// Becomes: Project(a, b) <- Scan
/// ```
pub struct ProjectionPruningRule;

impl ProjectionPruningRule {
    /// Create a new projection pruning rule
    pub fn new() -> Self {
        Self
    }

    /// Collect columns used by expressions
    fn collect_used_columns(expr: &LogicalExpr, columns: &mut HashSet<String>) {
        match expr {
            LogicalExpr::Column { name, .. } | LogicalExpr::BoundColumn { name, .. } => {
                columns.insert(name.clone());
            }
            LogicalExpr::BinaryExpr { left, right, .. } => {
                Self::collect_used_columns(left, columns);
                Self::collect_used_columns(right, columns);
            }
            LogicalExpr::UnaryExpr { expr, .. } => {
                Self::collect_used_columns(expr, columns);
            }
            LogicalExpr::AggregateFunction { args, .. } | LogicalExpr::ScalarFunction { args, .. } => {
                for arg in args {
                    Self::collect_used_columns(arg, columns);
                }
            }
            LogicalExpr::Case {
                expr,
                when_then,
                else_result,
            } => {
                if let Some(e) = expr {
                    Self::collect_used_columns(e, columns);
                }
                for (when, then) in when_then {
                    Self::collect_used_columns(when, columns);
                    Self::collect_used_columns(then, columns);
                }
                if let Some(e) = else_result {
                    Self::collect_used_columns(e, columns);
                }
            }
            LogicalExpr::Cast { expr, .. } => {
                Self::collect_used_columns(expr, columns);
            }
            LogicalExpr::IsNull { expr, .. } => {
                Self::collect_used_columns(expr, columns);
            }
            LogicalExpr::Between { expr, low, high, .. } => {
                Self::collect_used_columns(expr, columns);
                Self::collect_used_columns(low, columns);
                Self::collect_used_columns(high, columns);
            }
            LogicalExpr::InList { expr, list, .. } => {
                Self::collect_used_columns(expr, columns);
                for item in list {
                    Self::collect_used_columns(item, columns);
                }
            }
            LogicalExpr::InSet { expr, .. } => {
                Self::collect_used_columns(expr, columns);
            }
            LogicalExpr::InSubquery { expr, .. } => {
                // Collect from the main expression; subquery columns are independent
                Self::collect_used_columns(expr, columns);
            }
            LogicalExpr::ScalarSubquery { .. } => {
                // Subquery columns are independent of the outer plan.
            }
            LogicalExpr::DefaultValue => {
                // DEFAULT marker has no outer-column dependencies.
            }
            LogicalExpr::Exists { .. } => {
                // EXISTS subquery has no direct column references from outer query
                // (correlated subqueries would need different handling)
            }
            LogicalExpr::NewRow { column } => {
                columns.insert(column.clone());
            }
            LogicalExpr::OldRow { column } => {
                columns.insert(column.clone());
            }
            LogicalExpr::ArraySubscript { array, index } => {
                Self::collect_used_columns(array, columns);
                Self::collect_used_columns(index, columns);
            }
            LogicalExpr::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => {
                for arg in args {
                    Self::collect_used_columns(arg, columns);
                }
                for expr in partition_by {
                    Self::collect_used_columns(expr, columns);
                }
                for (expr, _) in order_by {
                    Self::collect_used_columns(expr, columns);
                }
            }
            LogicalExpr::Tuple { items } => {
                for item in items {
                    Self::collect_used_columns(item, columns);
                }
            }
            LogicalExpr::Literal(_) | LogicalExpr::Wildcard | LogicalExpr::Parameter { .. } => {}
        }
    }

    /// Is there a scalar, `IN` or `EXISTS` subquery anywhere inside `expr`?
    fn contains_subquery(expr: &LogicalExpr) -> bool {
        match expr {
            LogicalExpr::ScalarSubquery { .. } | LogicalExpr::InSubquery { .. } | LogicalExpr::Exists { .. } => true,
            other => SelectionPushdownRule::walk_children_any(other, Self::contains_subquery),
        }
    }

    /// Prune projection to only include used columns
    fn prune_projection(
        &self,
        input: Box<LogicalPlan>,
        exprs: Vec<LogicalExpr>,
        aliases: Vec<String>,
        source_alias: Option<String>,
    ) -> Result<Option<LogicalPlan>> {
        // A subquery in the select list may read the outer row
        // (`SELECT id, (SELECT COUNT(*) FROM acct AS a WHERE a.grp = acct.grp)
        // FROM acct`). `collect_used_columns` does not descend into sub-plans,
        // so pruning would drop `grp` from the scan: the executor then no
        // longer sees an outer column to bind, runs the subquery once, and the
        // real-name fallback reads `acct.grp` as the inner `a.grp` (the
        // whole-table count on every row). Keep every column instead.
        if exprs.iter().any(Self::contains_subquery) {
            return Ok(None);
        }
        // Collect columns actually used
        let mut used_columns = HashSet::new();
        for expr in &exprs {
            Self::collect_used_columns(expr, &mut used_columns);
        }

        // If input is a scan, add projection to it
        let mut input = input;
        if let LogicalPlan::Scan {
            table_name,
            alias,
            schema,
            projection,
            as_of,
        } = input.as_mut()
        {
            if projection.is_some() {
                // Already has projection, can't optimize further
                return Ok(None);
            }

            // Calculate which column indices to keep
            let mut new_projection = Vec::new();
            for (idx, column) in schema.columns.iter().enumerate() {
                if used_columns.contains(&column.name) {
                    new_projection.push(idx);
                }
            }

            if new_projection.len() < schema.columns.len() {
                // We can prune some columns
                let new_scan = LogicalPlan::Scan {
                    table_name: std::mem::take(table_name),
                    alias: alias.take(),
                    schema: std::sync::Arc::clone(schema),
                    projection: Some(new_projection),
                    as_of: as_of.take(),
                };

                return Ok(Some(LogicalPlan::Project {
                    input: Box::new(new_scan),
                    exprs,
                    aliases,
                    distinct: false,
                    distinct_on: None,
                    source_alias,
                }));
            }
        }

        Ok(None)
    }
}

impl OptimizationRule for ProjectionPruningRule {
    fn name(&self) -> &'static str {
        "ProjectionPruning"
    }

    fn is_applicable(&self, plan: &LogicalPlan) -> bool {
        matches!(plan, LogicalPlan::Project { .. })
    }

    fn apply(&self, mut plan: LogicalPlan, _cost_estimator: &CostEstimator) -> Result<Option<LogicalPlan>> {
        match &mut plan {
            LogicalPlan::Project {
                input,
                exprs,
                aliases,
                distinct: false,
                distinct_on: None,
                source_alias,
            } => self.prune_projection(
                Box::new(input.take()),
                std::mem::take(exprs),
                std::mem::take(aliases),
                source_alias.take(),
            ),
            _ => Ok(None),
        }
    }
}

impl Default for ProjectionPruningRule {
    fn default() -> Self {
        Self::new()
    }
}

// =============================================================================
// Rule 3: Join Reordering (Put Smallest Tables First)
// =============================================================================

/// Reorders joins to process smallest tables first, reducing intermediate result sizes
///
/// Strategy: Place smaller table on the left (build side) for hash joins
pub struct JoinReorderingRule;

impl JoinReorderingRule {
    /// Create a new join reordering rule
    pub fn new() -> Self {
        Self
    }

    /// Get estimated size of a plan
    fn estimate_size(plan: &LogicalPlan, cost_estimator: &CostEstimator) -> Result<f64> {
        cost_estimator.estimate_cardinality(plan)
    }
}

impl OptimizationRule for JoinReorderingRule {
    fn name(&self) -> &'static str {
        "JoinReordering"
    }

    fn is_applicable(&self, plan: &LogicalPlan) -> bool {
        matches!(plan, LogicalPlan::Join { .. })
    }

    fn apply(&self, mut plan: LogicalPlan, cost_estimator: &CostEstimator) -> Result<Option<LogicalPlan>> {
        match &mut plan {
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                lateral,
            } => {
                // Only reorder inner joins (outer joins are order-dependent)
                // Also don't reorder LATERAL joins (right depends on left)
                if !matches!(*join_type, crate::sql::logical_plan::JoinType::Inner) || *lateral {
                    return Ok(None);
                }

                let left_size = Self::estimate_size(left, cost_estimator)?;
                let right_size = Self::estimate_size(right, cost_estimator)?;

                // If right is smaller, swap
                if right_size < left_size {
                    // Swap left and right
                    Ok(Some(LogicalPlan::Join {
                        left: Box::new(right.take()),
                        right: Box::new(left.take()),
                        join_type: *join_type,
                        on: on.take(),
                        lateral: false,
                    }))
                } else {
                    Ok(None) // Already in optimal order
                }
            }
            _ => Ok(None),
        }
    }
}

impl Default for JoinReorderingRule {
    fn default() -> Self {
        Self::new()
    }
}

// =============================================================================
// Rule 4: Index Selection
// =============================================================================

/// Chooses the best index for filter predicates
///
/// Marks scans to use indexes when beneficial predicates exist
pub struct IndexSelectionRule;

impl IndexSelectionRule {
    /// Create a new index selection rule
    pub fn new() -> Self {
        Self
    }

    /// Find filter predicate above scan
    fn find_filter_for_scan(plan: &LogicalPlan) -> Option<&LogicalExpr> {
        match plan {
            LogicalPlan::Filter { predicate, .. } => Some(predicate),
            _ => None,
        }
    }

    /// Check if predicate can use index on column
    fn can_use_index(predicate: &LogicalExpr, column_name: &str) -> bool {
        match predicate {
            LogicalExpr::BinaryExpr { left, op, .. } => {
                // Check if left side is the indexed column
                if let LogicalExpr::Column { name, .. } = left.as_ref() {
                    if name == column_name {
                        // Check if operator is index-compatible
                        return matches!(
                            op,
                            BinaryOperator::Eq
                                | BinaryOperator::Lt
                                | BinaryOperator::LtEq
                                | BinaryOperator::Gt
                                | BinaryOperator::GtEq
                                | BinaryOperator::VectorL2Distance
                                | BinaryOperator::VectorCosineDistance
                                | BinaryOperator::VectorInnerProduct
                        );
                    }
                }
                false
            }
            LogicalExpr::BinaryExpr {
                op: BinaryOperator::And,
                left,
                right,
            } => {
                // Check both sides of AND
                Self::can_use_index(left, column_name) || Self::can_use_index(right, column_name)
            }
            _ => false,
        }
    }

    /// Score index usefulness (higher is better)
    fn score_index(_index_type: &str, _predicate: &LogicalExpr, col_stats: &ColumnStats) -> f64 {
        // If index exists and has good selectivity, it's useful
        if col_stats.has_index {
            // Estimate selectivity improvement
            let selectivity = col_stats.estimate_selectivity(&BinaryOperator::Eq);
            // Lower selectivity (fewer rows) = higher score
            1.0 - selectivity
        } else {
            0.0
        }
    }
}

impl OptimizationRule for IndexSelectionRule {
    fn name(&self) -> &'static str {
        "IndexSelection"
    }

    fn is_applicable(&self, plan: &LogicalPlan) -> bool {
        // Applicable to Filter -> Scan patterns
        match plan {
            LogicalPlan::Filter { input, .. } => {
                matches!(&**input, LogicalPlan::Scan { .. })
            }
            _ => false,
        }
    }

    fn apply(&self, plan: LogicalPlan, cost_estimator: &CostEstimator) -> Result<Option<LogicalPlan>> {
        match &plan {
            LogicalPlan::Filter { input, predicate } => {
                if let LogicalPlan::Scan {
                    table_name,
                    alias,
                    schema,
                    projection,
                    as_of,
                } = input.as_ref()
                {
                    // Get table statistics
                    let stats = match cost_estimator.stats().get_table_stats(table_name) {
                        Some(s) => s,
                        None => return Ok(None), // No stats available
                    };

                    // Find best index for this predicate
                    let mut best_index: Option<(String, f64)> = None;

                    for (col_name, col_stats) in &stats.column_stats {
                        if col_stats.has_index && Self::can_use_index(predicate, col_name) {
                            let score = Self::score_index(
                                col_stats.index_type.as_ref().map(|s| s.as_str()).unwrap_or(""),
                                predicate,
                                col_stats,
                            );

                            if let Some((_, current_score)) = best_index {
                                if score > current_score {
                                    best_index = Some((col_name.clone(), score));
                                }
                            } else {
                                best_index = Some((col_name.clone(), score));
                            }
                        }
                    }

                    if best_index.is_some() {
                        // Index would be beneficial
                    }

                    let _ = (alias, schema, projection, as_of);
                    Ok(None)
                } else {
                    Ok(None)
                }
            }
            _ => Ok(None),
        }
    }
}

impl Default for IndexSelectionRule {
    fn default() -> Self {
        Self::new()
    }
}

// =============================================================================
// Rule 5: Constant Folding
// =============================================================================

/// Evaluates constant expressions at planning time
///
/// Example transformations:
/// - `1 + 2` -> `3`
/// - `'hello' || 'world'` -> `'helloworld'`
/// - `NOT FALSE` -> `TRUE`
pub struct ConstantFoldingRule;

impl ConstantFoldingRule {
    /// Create a new constant folding rule
    pub fn new() -> Self {
        Self
    }

    /// Wrap the `i64` result of an `Int4 op Int4` fold exactly as the runtime
    /// evaluator does.
    ///
    /// The runtime arms — `Evaluator::arithmetic_add` (src/sql/evaluator.rs:4238),
    /// `arithmetic_subtract` (:4405), `arithmetic_multiply` (:4576) and
    /// `arithmetic_divide` (:4716) — all share one shape: widen both operands to
    /// `i64`, apply the operator, then narrow back to `Int4` when the result fits
    /// and keep `Int8` when it does not. Folding must produce the same value for
    /// the same operands, so it computes in `i64` too. Two `i32` operands can
    /// never overflow an `i64` under `+ - * /` (|i32 * i32| <= 2^62), so the
    /// widened arithmetic is total and the fold cannot fail at plan time.
    fn int4_arith_literal(result: i64) -> LogicalExpr {
        match i32::try_from(result) {
            Ok(narrowed) => LogicalExpr::Literal(crate::Value::Int4(narrowed)),
            Err(_) => LogicalExpr::Literal(crate::Value::Int8(result)),
        }
    }

    /// Wrap the result of a folded comparison.
    ///
    /// SQL comparisons are three-valued, so `compare_values` answers `NULL`
    /// whenever either operand is NULL. A bare `NULL` literal, however, infers
    /// as TEXT, while `LogicalExpr::Cast` yields its own `data_type`
    /// (src/sql/type_inference.rs:198) — and PostgreSQL clients expect a
    /// comparison column to be described as `bool`. So a NULL comparison result
    /// is wrapped in a Boolean cast, which `Evaluator::cast_value`
    /// (src/sql/evaluator.rs:5511) evaluates straight back to `Value::Null`
    /// because it short-circuits NULL for every target type.
    fn comparison_literal(value: crate::Value) -> LogicalExpr {
        if matches!(&value, crate::Value::Null) {
            LogicalExpr::Cast {
                expr: Box::new(LogicalExpr::Literal(crate::Value::Null)),
                data_type: crate::DataType::Boolean,
            }
        } else {
            LogicalExpr::Literal(value)
        }
    }

    /// Try to fold an expression to a constant iteratively (zero stack recursion).
    fn fold_expr(expr: LogicalExpr) -> Result<LogicalExpr> {
        Self::fold_expr_tracked(expr).map(|(folded, _)| folded)
    }

    /// Try to fold an expression to a constant iteratively (zero stack recursion),
    /// returning `(folded, changed)`.
    #[inline(never)]
    fn fold_expr_tracked(expr: LogicalExpr) -> Result<(LogicalExpr, bool)> {
        enum FoldStep {
            Visit(LogicalExpr),
            BuildBinary(BinaryOperator),
            BuildUnary(crate::sql::logical_plan::UnaryOperator),
        }

        let mut work = vec![FoldStep::Visit(expr)];
        let mut out: Vec<LogicalExpr> = Vec::new();
        let mut changed = false;

        while let Some(step) = work.pop() {
            match step {
                FoldStep::Visit(node) => match node {
                    LogicalExpr::BinaryExpr { left, op, right } => {
                        work.push(FoldStep::BuildBinary(op));
                        work.push(FoldStep::Visit(*right));
                        work.push(FoldStep::Visit(*left));
                    }
                    LogicalExpr::UnaryExpr { op, expr } => {
                        work.push(FoldStep::BuildUnary(op));
                        work.push(FoldStep::Visit(*expr));
                    }
                    other => out.push(other),
                },
                FoldStep::BuildBinary(op) => {
                    let (Some(right), Some(left)) = (out.pop(), out.pop()) else {
                        return Err(crate::Error::internal("constant folding stack underflow"));
                    };
                    let mut folded: Option<LogicalExpr> = None;
                    // If both sides are literals, try to evaluate
                    if let (LogicalExpr::Literal(left_val), LogicalExpr::Literal(right_val)) = (&left, &right) {
                        match op {
                            // Arithmetic: the crate builds with overflow-checks, so folding in
                            // `i32` aborted the process on `2147483647 + 1`. Widen to `i64` and
                            // narrow exactly as the runtime arms do (`int4_arith_literal`).
                            BinaryOperator::Plus => {
                                if let (crate::Value::Int4(l), crate::Value::Int4(r)) = (left_val, right_val) {
                                    folded = Some(Self::int4_arith_literal(i64::from(*l) + i64::from(*r)));
                                }
                            }
                            BinaryOperator::Minus => {
                                if let (crate::Value::Int4(l), crate::Value::Int4(r)) = (left_val, right_val) {
                                    folded = Some(Self::int4_arith_literal(i64::from(*l) - i64::from(*r)));
                                }
                            }
                            BinaryOperator::Multiply => {
                                if let (crate::Value::Int4(l), crate::Value::Int4(r)) = (left_val, right_val) {
                                    folded = Some(Self::int4_arith_literal(i64::from(*l) * i64::from(*r)));
                                }
                            }
                            BinaryOperator::Divide => {
                                if let (crate::Value::Int4(l), crate::Value::Int4(r)) = (left_val, right_val) {
                                    // `x / 0` stays unfolded so the runtime raises "Division by
                                    // zero" only if execution actually reaches the expression.
                                    if *r != 0 {
                                        folded = Some(Self::int4_arith_literal(i64::from(*l) / i64::from(*r)));
                                    }
                                }
                            }
                            // Comparisons: `Value`'s derived `PartialEq` is Rust equality, not SQL
                            // (`NULL = NULL` was TRUE, `1 = NULL` FALSE, `1 = 1.0` FALSE). Delegate
                            // to the very function the runtime uses so a fold cannot disagree with
                            // an unfolded evaluation of the same operands.
                            BinaryOperator::Eq => {
                                // Err (an incomparable pair) leaves the expression unfolded: the
                                // runtime then raises the error only if execution reaches it.
                                if let Ok(v) = Evaluator::compare_values(left_val, right_val, |o| o.is_eq()) {
                                    folded = Some(Self::comparison_literal(v));
                                }
                            }
                            BinaryOperator::NotEq => {
                                if let Ok(v) = Evaluator::compare_values(left_val, right_val, |o| o.is_ne()) {
                                    folded = Some(Self::comparison_literal(v));
                                }
                            }
                            BinaryOperator::And => {
                                if let (crate::Value::Boolean(l), crate::Value::Boolean(r)) = (left_val, right_val) {
                                    folded = Some(LogicalExpr::Literal(crate::Value::Boolean(*l && *r)));
                                }
                            }
                            BinaryOperator::Or => {
                                if let (crate::Value::Boolean(l), crate::Value::Boolean(r)) = (left_val, right_val) {
                                    folded = Some(LogicalExpr::Literal(crate::Value::Boolean(*l || *r)));
                                }
                            }
                            _ => {}
                        }
                    }
                    if folded.is_some() {
                        changed = true;
                    }
                    out.push(folded.unwrap_or_else(|| LogicalExpr::BinaryExpr {
                        left: Box::new(left),
                        op,
                        right: Box::new(right),
                    }));
                }
                FoldStep::BuildUnary(op) => {
                    let Some(inner) = out.pop() else {
                        return Err(crate::Error::internal("constant folding stack underflow"));
                    };
                    let mut folded: Option<LogicalExpr> = None;
                    if let LogicalExpr::Literal(val) = &inner {
                        match op {
                            crate::sql::logical_plan::UnaryOperator::Not => {
                                if let crate::Value::Boolean(b) = val {
                                    folded = Some(LogicalExpr::Literal(crate::Value::Boolean(!b)));
                                }
                            }
                            crate::sql::logical_plan::UnaryOperator::Minus => {
                                if let crate::Value::Int4(i) = val {
                                    // `-i32::MIN` overflows. The runtime
                                    // (`Evaluator::evaluate_unary_op`, src/sql/evaluator.rs:3630)
                                    // answers Err("integer overflow: INT negation"); folding leaves
                                    // the expression alone so that error is raised at run time
                                    // instead of aborting the planner.
                                    if let Some(negated) = i.checked_neg() {
                                        folded = Some(LogicalExpr::Literal(crate::Value::Int4(negated)));
                                    }
                                }
                            }
                            crate::sql::logical_plan::UnaryOperator::Plus => {
                                folded = Some(LogicalExpr::Literal(val.clone()));
                            }
                        }
                    }
                    if folded.is_some() {
                        changed = true;
                    }
                    out.push(folded.unwrap_or_else(|| LogicalExpr::UnaryExpr {
                        op,
                        expr: Box::new(inner),
                    }));
                }
            }
        }
        let result = out
            .pop()
            .ok_or_else(|| crate::Error::internal("constant folding produced no expression"))?;
        Ok((result, changed))
    }

    /// Fold expressions in a plan, returning `(plan, changed)`.
    fn fold_plan_tracked(&self, mut plan: LogicalPlan) -> Result<(LogicalPlan, bool)> {
        match &mut plan {
            LogicalPlan::Filter { input, predicate } => {
                let (folded_predicate, changed) = Self::fold_expr_tracked(
                    std::mem::replace(predicate, LogicalExpr::DefaultValue),
                )?;
                Ok((
                    LogicalPlan::Filter {
                        input: Box::new(input.take()),
                        predicate: folded_predicate,
                    },
                    changed,
                ))
            }
            LogicalPlan::Project {
                input,
                exprs,
                aliases,
                distinct,
                distinct_on,
                source_alias,
            } => {
                let mut any_changed = false;
                let exprs_taken = std::mem::take(exprs);
                let mut folded_exprs = Vec::with_capacity(exprs_taken.len());
                for e in exprs_taken {
                    let (folded, changed) = Self::fold_expr_tracked(e)?;
                    any_changed |= changed;
                    folded_exprs.push(folded);
                }
                Ok((
                    LogicalPlan::Project {
                        input: Box::new(input.take()),
                        exprs: folded_exprs,
                        aliases: std::mem::take(aliases),
                        distinct: *distinct,
                        distinct_on: distinct_on.take(),
                        source_alias: source_alias.take(),
                    },
                    any_changed,
                ))
            }
            _ => Ok((plan, false)),
        }
    }
}

impl OptimizationRule for ConstantFoldingRule {
    fn name(&self) -> &'static str {
        "ConstantFolding"
    }

    fn is_applicable(&self, plan: &LogicalPlan) -> bool {
        matches!(plan, LogicalPlan::Filter { .. } | LogicalPlan::Project { .. })
    }

    fn apply(&self, plan: LogicalPlan, _cost_estimator: &CostEstimator) -> Result<Option<LogicalPlan>> {
        let (folded, changed) = self.fold_plan_tracked(plan)?;
        if changed {
            Ok(Some(folded))
        } else {
            Ok(None)
        }
    }
}

impl Default for ConstantFoldingRule {
    fn default() -> Self {
        Self::new()
    }
}

// =============================================================================
// Rule 6: Storage-Level Filter Pushdown
// =============================================================================

/// Pushes filter predicates directly into the storage layer scan operation
///
/// This rule transforms Filter → Scan patterns into a single FilteredScan
/// that can leverage bloom filters, zone maps, and SIMD-accelerated filtering
/// at the storage level.
///
/// Example transformation:
/// ```text
/// Filter(predicate, Scan(table)) -> FilteredScan(table, predicate)
/// ```
///
/// Benefits:
/// - Bloom filters can skip entire tables for equality predicates
/// - Zone maps can skip data blocks for range predicates
/// - SIMD filtering evaluates predicates in vectorized batches
/// - Early termination with LIMIT pushed to storage
pub struct StorageFilterPushdownRule {
    /// Minimum estimated selectivity to push down (0.0 - 1.0)
    /// Lower selectivity = more selective = better for pushdown
    selectivity_threshold: f64,
}

impl StorageFilterPushdownRule {
    /// Create a new storage filter pushdown rule
    pub fn new() -> Self {
        Self {
            selectivity_threshold: 0.5, // Push down predicates with < 50% selectivity
        }
    }

    /// Create with custom selectivity threshold
    pub fn with_threshold(selectivity_threshold: f64) -> Self {
        Self {
            selectivity_threshold: selectivity_threshold.clamp(0.0, 1.0),
        }
    }

    /// Check if a predicate can be pushed to storage level
    fn can_push_predicate(predicate: &LogicalExpr) -> bool {
        match predicate {
            // Simple column comparisons can be pushed
            LogicalExpr::BinaryExpr { left, op, right } => {
                match op {
                    // Equality and comparison operators
                    BinaryOperator::Eq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq => {
                        // Check if it's column vs literal.
                        //
                        // W1.4 HISTORY (reverted 2026-07-16): Parameter was
                        // briefly accepted here so normalized `WHERE c.id = $1`
                        // could reach FilteredScan/INLJ like its literal twin
                        // (the pg35 4-table-JOIN parity item). It regressed
                        // aggregate-less GROUP BY over a projected subset
                        // (`SELECT a FROM t WHERE tenant = $1 GROUP BY a, b` →
                        // "Column 'b' not found in schema": projection pruning
                        // around the FilteredScan shape drops GROUP-BY-only
                        // keys). Re-land only after FilteredScan+GROUP-BY key
                        // retention is fixed and tested — see
                        // docs/plans/PERF_STABILITY_2026_07 (W1.4) and
                        // tests/v334_t8_mv_group_by_dedup.rs.
                        matches!(
                            (left.as_ref(), right.as_ref()),
                            (LogicalExpr::Column { .. }, LogicalExpr::Literal(v))
                                | (LogicalExpr::Literal(v), LogicalExpr::Column { .. })
                                if !matches!(v, crate::Value::Null)
                        )
                    }
                    // AND predicates can be pushed if all parts can be pushed
                    BinaryOperator::And => Self::can_push_predicate(left) && Self::can_push_predicate(right),
                    // The storage predicate analyzer does not preserve full
                    // OR semantics, so keep OR predicates at executor level.
                    BinaryOperator::Or => false,
                    // LIKE can be pushed for prefix patterns
                    BinaryOperator::Like => {
                        matches!(
                            (left.as_ref(), right.as_ref()),
                            (LogicalExpr::Column { .. }, LogicalExpr::Literal(_))
                        )
                    }
                    _ => false,
                }
            }
            // IS NULL / IS NOT NULL can be pushed
            LogicalExpr::IsNull { expr, .. } => {
                matches!(expr.as_ref(), LogicalExpr::Column { .. })
            }
            // BETWEEN can be pushed
            LogicalExpr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                matches!(expr.as_ref(), LogicalExpr::Column { .. })
                    && matches!(low.as_ref(), LogicalExpr::Literal(v) if !matches!(v, crate::Value::Null))
                    && matches!(high.as_ref(), LogicalExpr::Literal(v) if !matches!(v, crate::Value::Null))
            }
            // IN lists can be pushed
            LogicalExpr::InList {
                expr,
                list,
                negated: false,
            } => {
                matches!(expr.as_ref(), LogicalExpr::Column { .. })
                    && list
                        .iter()
                        .all(|e| matches!(e, LogicalExpr::Literal(v) if !matches!(v, crate::Value::Null)))
            }
            _ => false,
        }
    }

    /// Estimate selectivity of a predicate
    fn estimate_selectivity(&self, predicate: &LogicalExpr, cost_estimator: &CostEstimator) -> f64 {
        match predicate {
            LogicalExpr::BinaryExpr { left, op, right } => {
                match op {
                    BinaryOperator::Eq => {
                        // For equality, try to get column stats
                        if let LogicalExpr::Column { name, .. } = left.as_ref() {
                            if let Some(stats) = self.get_column_stats(name, cost_estimator) {
                                return 1.0 / (stats.distinct_count.max(1) as f64);
                            }
                        }
                        0.1 // Default equality selectivity
                    }
                    BinaryOperator::NotEq => 0.9,
                    BinaryOperator::Lt | BinaryOperator::LtEq | BinaryOperator::Gt | BinaryOperator::GtEq => 0.33,
                    BinaryOperator::And => {
                        let left_sel = self.estimate_selectivity(left, cost_estimator);
                        let right_sel = self.estimate_selectivity(right, cost_estimator);
                        left_sel * right_sel
                    }
                    BinaryOperator::Or => {
                        let left_sel = self.estimate_selectivity(left, cost_estimator);
                        let right_sel = self.estimate_selectivity(right, cost_estimator);
                        left_sel + right_sel - (left_sel * right_sel)
                    }
                    BinaryOperator::Like => 0.1,
                    _ => 0.5,
                }
            }
            LogicalExpr::IsNull { .. } => 0.01, // Nulls are usually rare
            LogicalExpr::Between { .. } => 0.25,
            LogicalExpr::InList { list, .. } => {
                (list.len() as f64 * 0.05).min(0.5) // Rough estimate
            }
            _ => 0.5,
        }
    }

    fn get_column_stats(&self, _column_name: &str, _cost_estimator: &CostEstimator) -> Option<ColumnStats> {
        // In a full implementation, this would look up actual column statistics
        None
    }

    /// Split pushable and non-pushable predicates from an AND expression
    fn split_predicates(&self, predicate: &LogicalExpr) -> (Vec<LogicalExpr>, Vec<LogicalExpr>) {
        let mut pushable = Vec::new();
        let mut remaining = Vec::new();

        Self::collect_conjuncts(predicate, &mut |p| {
            if Self::can_push_predicate(p) {
                pushable.push(p.clone());
            } else {
                remaining.push(p.clone());
            }
        });

        (pushable, remaining)
    }

    fn collect_conjuncts<F>(expr: &LogicalExpr, collector: &mut F)
    where
        F: FnMut(&LogicalExpr),
    {
        if let LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::And,
            right,
        } = expr
        {
            Self::collect_conjuncts(left, collector);
            Self::collect_conjuncts(right, collector);
        } else {
            collector(expr);
        }
    }

    /// Combine predicates with AND
    fn combine_predicates(predicates: Vec<LogicalExpr>) -> Option<LogicalExpr> {
        crate::sql::stmt_depth::join_chain(predicates, |left, right| LogicalExpr::BinaryExpr {
            left: Box::new(left),
            op: BinaryOperator::And,
            right: Box::new(right),
        })
    }
}

impl OptimizationRule for StorageFilterPushdownRule {
    fn name(&self) -> &'static str {
        "StorageFilterPushdown"
    }

    fn is_applicable(&self, plan: &LogicalPlan) -> bool {
        // Look for Filter over Scan pattern
        if let LogicalPlan::Filter { input, predicate } = plan {
            return matches!(input.as_ref(), LogicalPlan::Scan { .. }) && Self::can_push_predicate(predicate);
        }
        false
    }

    fn apply(&self, mut plan: LogicalPlan, cost_estimator: &CostEstimator) -> Result<Option<LogicalPlan>> {
        if let LogicalPlan::Filter { input, predicate } = &mut plan {
            if let LogicalPlan::Scan {
                table_name,
                alias,
                schema,
                projection,
                as_of,
            } = input.as_mut()
            {
                // Check if predicate can be pushed down
                if !Self::can_push_predicate(predicate) {
                    // Cannot push - leave the original plan unchanged.
                    return Ok(None);
                }

                // Estimate selectivity
                let selectivity = self.estimate_selectivity(predicate, cost_estimator);

                // Only push if selectivity is below threshold
                if selectivity <= self.selectivity_threshold {
                    // Split into pushable and remaining predicates
                    let (pushable, remaining) = self.split_predicates(predicate);

                    let filtered_scan = LogicalPlan::FilteredScan {
                        table_name: std::mem::take(table_name),
                        alias: alias.take(),
                        schema: std::sync::Arc::clone(schema),
                        projection: projection.take(),
                        predicate: Self::combine_predicates(pushable),
                        as_of: as_of.take(),
                    };

                    // If there are remaining predicates, wrap in Filter
                    if let Some(remaining_pred) = Self::combine_predicates(remaining) {
                        return Ok(Some(LogicalPlan::Filter {
                            input: Box::new(filtered_scan),
                            predicate: remaining_pred,
                        }));
                    }

                    return Ok(Some(filtered_scan));
                }
            }
        }

        Ok(None)
    }
}

impl Default for StorageFilterPushdownRule {
    fn default() -> Self {
        Self::new()
    }
}

// =============================================================================
// Rule N: Join Predicate Pushdown
// =============================================================================

/// Pushes one-sided ON predicates from `Join` nodes down into `Filter` wrappers
/// above each input.
///
/// `SelectionPushdownRule` already handles `Filter(Join(...))` — predicates
/// sitting *above* a join. This rule covers predicates **inside** a join's
/// `ON` clause, which the executor's join builder
/// (`src/sql/executor/join.rs::collect_and_terms`) misclassifies as equi-join
/// keys whenever they're shaped like `<expr> = <expr>` — even if one side is
/// a literal. That misclassification produced wrong results in queries like
/// `JOIN t ON t.col = 'literal'`, where the hash join collapsed every left
/// row onto every right row. See
/// `FEATURE_REQUEST_cte_in_join_constant_predicate.md`.
///
/// By pushing left-only / right-only ON conjuncts into Filter wrappers above
/// each input, only true cross-side predicates reach the join builder, which
/// is then correct by construction.
///
/// Outer-join semantics are preserved:
/// * `INNER`: push left-only and right-only.
/// * `LEFT`:  push only right-only (left-only would change which left rows
///   participate in NULL extension).
/// * `RIGHT`: push only left-only (mirror of `LEFT`).
/// * `FULL`:  push neither (both sides are preservation-side).
///
/// LATERAL joins are skipped — the right side may reference left columns;
/// pushing predicates can be unsafe. (Constant predicates would be safe but
/// the analysis to prove that is more than this rule wants to know.)
pub struct JoinPredicatePushdownRule;

impl JoinPredicatePushdownRule {
    /// Create a new join predicate pushdown rule
    pub fn new() -> Self {
        Self
    }

    /// Push pushable ON conjuncts on a single `Join` node without re-descending
    /// into its children (for bottom-up callers).
    pub(crate) fn rewrite_top_join(mut plan: LogicalPlan) -> Option<LogicalPlan> {
        if let LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            lateral,
        } = &mut plan
        {
            let (rewritten, changed) = Self::rewrite_single_join(
                Box::new(left.take()),
                Box::new(right.take()),
                *join_type,
                on.take(),
                *lateral,
            );
            if changed {
                Some(rewritten)
            } else {
                None
            }
        } else {
            None
        }
    }

    #[inline(never)]
    fn rewrite_single_join(
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
        join_type: crate::sql::JoinType,
        on: Option<LogicalExpr>,
        lateral: bool,
    ) -> (LogicalPlan, bool) {
        // LATERAL joins: don't try to push.
        if lateral {
            return (
                LogicalPlan::Join {
                    left,
                    right,
                    join_type,
                    on,
                    lateral,
                },
                false,
            );
        }

        // Cross join (no ON): nothing to push.
        let Some(on_expr) = on else {
            return (
                LogicalPlan::Join {
                    left,
                    right,
                    join_type,
                    on: None,
                    lateral,
                },
                false,
            );
        };

        let conjuncts = SelectionPushdownRule::extract_conjuncts(&on_expr);
        let left_tables = SelectionPushdownRule::collect_table_refs(&left);
        let right_tables = SelectionPushdownRule::collect_table_refs(&right);

        let mut left_preds = Vec::new();
        let mut right_preds = Vec::new();
        let mut keep_on = Vec::new();

        for conjunct in conjuncts {
            let refs = SelectionPushdownRule::extract_column_table_refs(&conjunct);

            // Constants or unqualified-only refs: can't classify safely; keep on join.
            if refs.is_empty() {
                keep_on.push(conjunct);
                continue;
            }

            // GH#29 (c7, M2b): a conjunct that MIXES a qualified ref with a bare one
            // cannot be classified either — and a pushed conjunct is REMOVED from the
            // ON clause, so misclassifying one deletes a join predicate outright.
            if SelectionPushdownRule::has_unqualified_column_ref(&conjunct) {
                keep_on.push(conjunct);
                continue;
            }

            let touches_left = refs.iter().any(|r| left_tables.contains(r));
            let touches_right = refs.iter().any(|r| right_tables.contains(r));
            let all_in_left = refs.iter().all(|r| left_tables.contains(r));
            let all_in_right = refs.iter().all(|r| right_tables.contains(r));

            if SelectionPushdownRule::subquery_needs_joined_row(
                &conjunct,
                &left,
                &right,
                touches_left,
                touches_right,
            ) {
                keep_on.push(conjunct);
                continue;
            }

            match (all_in_left && !touches_right, all_in_right && !touches_left) {
                (true, false) => {
                    if matches!(join_type, crate::sql::JoinType::Inner | crate::sql::JoinType::Right) {
                        left_preds.push(conjunct);
                    } else {
                        keep_on.push(conjunct);
                    }
                }
                (false, true) => {
                    if matches!(join_type, crate::sql::JoinType::Inner | crate::sql::JoinType::Left) {
                        right_preds.push(conjunct);
                    } else {
                        keep_on.push(conjunct);
                    }
                }
                _ => keep_on.push(conjunct),
            }
        }

        if left_preds.is_empty() && right_preds.is_empty() {
            return (
                LogicalPlan::Join {
                    left,
                    right,
                    join_type,
                    on: Some(on_expr),
                    lateral,
                },
                false,
            );
        }

        let new_left = if left_preds.is_empty() {
            left
        } else {
            Box::new(LogicalPlan::Filter {
                input: left,
                predicate: SelectionPushdownRule::combine_conjuncts(left_preds),
            })
        };
        let new_right = if right_preds.is_empty() {
            right
        } else {
            Box::new(LogicalPlan::Filter {
                input: right,
                predicate: SelectionPushdownRule::combine_conjuncts(right_preds),
            })
        };
        let new_on = if keep_on.is_empty() {
            None
        } else {
            Some(SelectionPushdownRule::combine_conjuncts(keep_on))
        };

        (
            LogicalPlan::Join {
                left: new_left,
                right: new_right,
                join_type,
                on: new_on,
                lateral,
            },
            true,
        )
    }

    /// Iteratively rewrite any `Join` node in the tree to push pushable
    /// ON conjuncts into Filter wrappers above the inputs.
    #[inline(never)]
    fn rewrite(plan: LogicalPlan) -> (LogicalPlan, bool) {
        enum JppShell {
            Join {
                join_type: crate::sql::JoinType,
                on: Option<LogicalExpr>,
                lateral: bool,
            },
            Filter {
                predicate: LogicalExpr,
            },
            Project {
                exprs: Vec<LogicalExpr>,
                aliases: Vec<String>,
                distinct: bool,
                distinct_on: Option<Vec<LogicalExpr>>,
                source_alias: Option<String>,
            },
            Sort {
                exprs: Vec<LogicalExpr>,
                asc: Vec<bool>,
            },
            Limit {
                limit: usize,
                offset: usize,
                limit_param: Option<usize>,
                offset_param: Option<usize>,
            },
            LockRows {
                tables: Vec<String>,
                mode: crate::storage::row_locks::RowLockMode,
                wait_policy: crate::storage::row_locks::RowLockWaitPolicy,
            },
            Aggregate {
                group_by: Vec<LogicalExpr>,
                aggr_exprs: Vec<LogicalExpr>,
                having: Option<LogicalExpr>,
            },
            Union {
                all: bool,
            },
            Intersect {
                all: bool,
            },
            Except {
                all: bool,
            },
            With {
                cte_meta: Vec<(String, Option<Vec<String>>)>,
                recursive: bool,
            },
            InsertSelect {
                table_name: String,
                columns: Option<Vec<String>>,
                returning: Option<Vec<crate::sql::logical_plan::ReturningItem>>,
                on_conflict: Option<crate::sql::logical_plan::OnConflictAction>,
            },
        }
        enum JppTask {
            Visit(LogicalPlan),
            Rebuild(JppShell),
        }

        let mut stack = vec![JppTask::Visit(plan)];
        let mut out: Vec<LogicalPlan> = Vec::new();
        let mut changed = false;

        while let Some(task) = stack.pop() {
            match task {
                JppTask::Visit(mut node) => match &mut node {
                    LogicalPlan::Join {
                        left,
                        right,
                        join_type,
                        on,
                        lateral,
                    } => {
                        stack.push(JppTask::Rebuild(JppShell::Join {
                            join_type: *join_type,
                            on: on.take(),
                            lateral: *lateral,
                        }));
                        stack.push(JppTask::Visit(right.take()));
                        stack.push(JppTask::Visit(left.take()));
                    }
                    LogicalPlan::Filter { input, predicate } => {
                        stack.push(JppTask::Rebuild(JppShell::Filter {
                            predicate: std::mem::replace(predicate, LogicalExpr::DefaultValue),
                        }));
                        stack.push(JppTask::Visit(input.take()));
                    }
                    LogicalPlan::Project {
                        input,
                        exprs,
                        aliases,
                        distinct,
                        distinct_on,
                        source_alias,
                    } => {
                        stack.push(JppTask::Rebuild(JppShell::Project {
                            exprs: std::mem::take(exprs),
                            aliases: std::mem::take(aliases),
                            distinct: *distinct,
                            distinct_on: distinct_on.take(),
                            source_alias: source_alias.take(),
                        }));
                        stack.push(JppTask::Visit(input.take()));
                    }
                    LogicalPlan::Sort { input, exprs, asc } => {
                        stack.push(JppTask::Rebuild(JppShell::Sort {
                            exprs: std::mem::take(exprs),
                            asc: std::mem::take(asc),
                        }));
                        stack.push(JppTask::Visit(input.take()));
                    }
                    LogicalPlan::Limit {
                        input,
                        limit,
                        offset,
                        limit_param,
                        offset_param,
                    } => {
                        stack.push(JppTask::Rebuild(JppShell::Limit {
                            limit: *limit,
                            offset: *offset,
                            limit_param: *limit_param,
                            offset_param: *offset_param,
                        }));
                        stack.push(JppTask::Visit(input.take()));
                    }
                    LogicalPlan::LockRows {
                        input,
                        tables,
                        mode,
                        wait_policy,
                    } => {
                        stack.push(JppTask::Rebuild(JppShell::LockRows {
                            tables: std::mem::take(tables),
                            mode: *mode,
                            wait_policy: *wait_policy,
                        }));
                        stack.push(JppTask::Visit(input.take()));
                    }
                    LogicalPlan::Aggregate {
                        input,
                        group_by,
                        aggr_exprs,
                        having,
                    } => {
                        stack.push(JppTask::Rebuild(JppShell::Aggregate {
                            group_by: std::mem::take(group_by),
                            aggr_exprs: std::mem::take(aggr_exprs),
                            having: having.take(),
                        }));
                        stack.push(JppTask::Visit(input.take()));
                    }
                    LogicalPlan::Union { left, right, all } => {
                        stack.push(JppTask::Rebuild(JppShell::Union { all: *all }));
                        stack.push(JppTask::Visit(right.take()));
                        stack.push(JppTask::Visit(left.take()));
                    }
                    LogicalPlan::Intersect { left, right, all } => {
                        stack.push(JppTask::Rebuild(JppShell::Intersect { all: *all }));
                        stack.push(JppTask::Visit(right.take()));
                        stack.push(JppTask::Visit(left.take()));
                    }
                    LogicalPlan::Except { left, right, all } => {
                        stack.push(JppTask::Rebuild(JppShell::Except { all: *all }));
                        stack.push(JppTask::Visit(right.take()));
                        stack.push(JppTask::Visit(left.take()));
                    }
                    LogicalPlan::With {
                        ctes,
                        query,
                        recursive,
                    } => {
                        let ctes_taken = std::mem::take(ctes);
                        let mut cte_meta = Vec::with_capacity(ctes_taken.len());
                        let mut cte_plans = Vec::with_capacity(ctes_taken.len());
                        for (name, mut p, aliases) in ctes_taken {
                            cte_meta.push((name, aliases));
                            cte_plans.push(p.take());
                        }
                        stack.push(JppTask::Rebuild(JppShell::With {
                            cte_meta,
                            recursive: *recursive,
                        }));
                        stack.push(JppTask::Visit(query.take()));
                        for p in cte_plans.into_iter().rev() {
                            stack.push(JppTask::Visit(p));
                        }
                    }
                    LogicalPlan::InsertSelect {
                        table_name,
                        columns,
                        source,
                        returning,
                        on_conflict,
                    } => {
                        stack.push(JppTask::Rebuild(JppShell::InsertSelect {
                            table_name: std::mem::take(table_name),
                            columns: columns.take(),
                            returning: returning.take(),
                            on_conflict: on_conflict.take(),
                        }));
                        stack.push(JppTask::Visit(source.take()));
                    }
                    _ => out.push(node),
                },
                JppTask::Rebuild(shell) => match shell {
                    JppShell::Join {
                        join_type,
                        on,
                        lateral,
                    } => {
                        let right = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        let left = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        let (rewritten, node_changed) =
                            Self::rewrite_single_join(left, right, join_type, on, lateral);
                        changed |= node_changed;
                        out.push(rewritten);
                    }
                    JppShell::Filter { predicate } => {
                        let input = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        out.push(LogicalPlan::Filter { input, predicate });
                    }
                    JppShell::Project {
                        exprs,
                        aliases,
                        distinct,
                        distinct_on,
                        source_alias,
                    } => {
                        let input = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        out.push(LogicalPlan::Project {
                            input,
                            exprs,
                            aliases,
                            distinct,
                            distinct_on,
                            source_alias,
                        });
                    }
                    JppShell::Sort { exprs, asc } => {
                        let input = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        out.push(LogicalPlan::Sort { input, exprs, asc });
                    }
                    JppShell::Limit {
                        limit,
                        offset,
                        limit_param,
                        offset_param,
                    } => {
                        let input = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        out.push(LogicalPlan::Limit {
                            input,
                            limit,
                            offset,
                            limit_param,
                            offset_param,
                        });
                    }
                    JppShell::LockRows {
                        tables,
                        mode,
                        wait_policy,
                    } => {
                        let input = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        out.push(LogicalPlan::LockRows {
                            input,
                            tables,
                            mode,
                            wait_policy,
                        });
                    }
                    JppShell::Aggregate {
                        group_by,
                        aggr_exprs,
                        having,
                    } => {
                        let input = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        out.push(LogicalPlan::Aggregate {
                            input,
                            group_by,
                            aggr_exprs,
                            having,
                        });
                    }
                    JppShell::Union { all } => {
                        let right = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        let left = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        out.push(LogicalPlan::Union { left, right, all });
                    }
                    JppShell::Intersect { all } => {
                        let right = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        let left = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        out.push(LogicalPlan::Intersect { left, right, all });
                    }
                    JppShell::Except { all } => {
                        let right = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        let left = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        out.push(LogicalPlan::Except { left, right, all });
                    }
                    JppShell::With { cte_meta, recursive } => {
                        let query = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        let start = out.len().saturating_sub(cte_meta.len());
                        let cte_plans: Vec<_> = out.drain(start..).collect();
                        let ctes = cte_meta
                            .into_iter()
                            .zip(cte_plans)
                            .map(|((name, aliases), p)| (name, Box::new(p), aliases))
                            .collect();
                        out.push(LogicalPlan::With {
                            ctes,
                            query,
                            recursive,
                        });
                    }
                    JppShell::InsertSelect {
                        table_name,
                        columns,
                        returning,
                        on_conflict,
                    } => {
                        let source = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                        out.push(LogicalPlan::InsertSelect {
                            table_name,
                            columns,
                            source,
                            returning,
                            on_conflict,
                        });
                    }
                },
            }
        }

        (out.pop().unwrap_or(LogicalPlan::DualScan), changed)
    }
}

impl OptimizationRule for JoinPredicatePushdownRule {
    fn name(&self) -> &'static str {
        "JoinPredicatePushdown"
    }

    /// Cheap pre-filter: only run if the tree contains a Join with a
    /// non-empty ON. Avoids the iterative walk on plans with no joins.
    fn is_applicable(&self, plan: &LogicalPlan) -> bool {
        let mut stack = vec![plan];
        while let Some(cur) = stack.pop() {
            match cur {
                LogicalPlan::Join {
                    on: Some(_),
                    lateral: false,
                    ..
                } => return true,
                LogicalPlan::Join { left, right, .. }
                | LogicalPlan::Union { left, right, .. }
                | LogicalPlan::Intersect { left, right, .. }
                | LogicalPlan::Except { left, right, .. } => {
                    stack.push(right);
                    stack.push(left);
                }
                LogicalPlan::Filter { input, .. }
                | LogicalPlan::Project { input, .. }
                | LogicalPlan::Sort { input, .. }
                | LogicalPlan::Limit { input, .. }
                | LogicalPlan::LockRows { input, .. }
                | LogicalPlan::Aggregate { input, .. } => stack.push(input),
                LogicalPlan::With { ctes, query, .. } => {
                    stack.push(query);
                    for (_, p, _) in ctes {
                        stack.push(p);
                    }
                }
                LogicalPlan::InsertSelect { source, .. } => stack.push(source),
                _ => {}
            }
        }
        false
    }

    /// Apply the rewrite. Returns `Some` only when the plan actually
    /// changed — keeps the optimizer driver from spinning at fixed-point.
    fn apply(&self, plan: LogicalPlan, _cost_estimator: &CostEstimator) -> Result<Option<LogicalPlan>> {
        let (rewritten, changed) = Self::rewrite(plan);
        if changed {
            Ok(Some(rewritten))
        } else {
            Ok(None)
        }
    }
}

impl Default for JoinPredicatePushdownRule {
    fn default() -> Self {
        Self::new()
    }
}

/// Create all standard optimization rules
pub fn create_default_rules() -> Vec<Box<dyn OptimizationRule>> {
    vec![
        Box::new(ConstantFoldingRule::new()),       // Apply first - simplifies expressions
        Box::new(SelectionPushdownRule::new()),     // Push filters above joins/projections down
        Box::new(JoinPredicatePushdownRule::new()), // Push one-sided ON conjuncts into inputs
        Box::new(ProjectionPruningRule::new()),     // Reduce columns early
        Box::new(IndexSelectionRule::new()),        // Choose indexes
        Box::new(JoinReorderingRule::new()),        // Optimize join order
        Box::new(StorageFilterPushdownRule::new()), // Storage-level filtering (last - converts Filter+Scan to FilteredScan)
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::optimizer::cost::{StatsCatalog, TableStats};
    use crate::sql::logical_plan::*;
    use crate::{Column, DataType, Schema, Value};
    use std::sync::Arc;

    fn create_test_schema() -> Arc<Schema> {
        Arc::new(Schema {
            columns: vec![
                Column {
                    name: "id".to_string(),
                    data_type: DataType::Int4,
                    nullable: false,
                    primary_key: true,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: crate::ColumnStorageMode::Default,
                },
                Column {
                    name: "name".to_string(),
                    data_type: DataType::Text,
                    nullable: true,
                    primary_key: false,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: crate::ColumnStorageMode::Default,
                },
            ],
        })
    }

    #[test]
    fn test_constant_folding_arithmetic() {
        let rule = ConstantFoldingRule::new();

        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Literal(Value::Int4(10))),
            op: BinaryOperator::Plus,
            right: Box::new(LogicalExpr::Literal(Value::Int4(5))),
        };

        let folded = ConstantFoldingRule::fold_expr(expr).unwrap();

        assert!(matches!(folded, LogicalExpr::Literal(Value::Int4(15))));
    }

    #[test]
    fn test_constant_folding_boolean() {
        let _rule = ConstantFoldingRule::new();

        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Literal(Value::Boolean(true))),
            op: BinaryOperator::And,
            right: Box::new(LogicalExpr::Literal(Value::Boolean(false))),
        };

        let folded = ConstantFoldingRule::fold_expr(expr).unwrap();

        assert!(matches!(folded, LogicalExpr::Literal(Value::Boolean(false))));
    }

    /// Fold `expr`, turning an overflow panic from a regressed fold into a test
    /// failure instead of an aborted test process. The pre-fix code did raw `i32`
    /// arithmetic and the crate builds with overflow-checks, so `2147483647 + 1`
    /// unwound at PLAN time (embedded/REPL mode: exit 101).
    fn fold_without_panicking(expr: LogicalExpr, what: &str) -> LogicalExpr {
        let fold = std::panic::AssertUnwindSafe(|| ConstantFoldingRule::fold_expr(expr));
        std::panic::catch_unwind(fold)
            .unwrap_or_else(|_| panic!("constant folding {what} panicked at plan time"))
            .unwrap()
    }

    fn lit_binary(left: Value, op: BinaryOperator, right: Value) -> LogicalExpr {
        LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Literal(left)),
            op,
            right: Box::new(LogicalExpr::Literal(right)),
        }
    }

    fn unary_minus(value: Value) -> LogicalExpr {
        LogicalExpr::UnaryExpr {
            op: UnaryOperator::Minus,
            expr: Box::new(LogicalExpr::Literal(value)),
        }
    }

    /// HDB-006. `Int4 op Int4` folded with raw `i32` arithmetic, so any overflowing
    /// literal expression killed the planner. The fold must mirror the runtime arms
    /// (`Evaluator::arithmetic_add` src/sql/evaluator.rs:4238, `arithmetic_subtract`
    /// :4405, `arithmetic_multiply` :4576): widen to `i64`, narrow back to `Int4`
    /// only when the result fits, otherwise answer `Int8`.
    #[test]
    fn test_constant_folding_int4_overflow_matches_runtime_promotion() {
        let cases = [
            (i32::MAX, BinaryOperator::Plus, 1, Value::Int8(2_147_483_648)),
            (i32::MIN, BinaryOperator::Minus, 1, Value::Int8(-2_147_483_649)),
            (1_073_741_824, BinaryOperator::Multiply, 2, Value::Int8(2_147_483_648)),
            (
                i32::MAX,
                BinaryOperator::Multiply,
                i32::MAX,
                Value::Int8(4_611_686_014_132_420_609),
            ),
        ];

        for (l, op, r, expected) in cases {
            let what = format!("{l} {op:?} {r}");
            let folded = fold_without_panicking(lit_binary(Value::Int4(l), op, Value::Int4(r)), &what);
            assert_eq!(folded, LogicalExpr::Literal(expected), "{what}");
        }

        // In-range arithmetic still folds to Int4, exactly as the runtime narrows it.
        let in_range = lit_binary(Value::Int4(2), BinaryOperator::Plus, Value::Int4(3));
        assert_eq!(
            fold_without_panicking(in_range, "2 + 3"),
            LogicalExpr::Literal(Value::Int4(5))
        );
    }

    /// HDB-006. `i32::MIN / -1` overflows in `i32`; the runtime's `arithmetic_divide`
    /// Int4/Int4 arm (src/sql/evaluator.rs:4716) computes in `i64` and narrows, so it
    /// yields `Int8(2147483648)`. `x / 0` must stay unfolded so the runtime — not the
    /// planner — raises "Division by zero".
    #[test]
    fn test_constant_folding_division_matches_runtime() {
        let min_over_minus_one = lit_binary(Value::Int4(i32::MIN), BinaryOperator::Divide, Value::Int4(-1));
        assert_eq!(
            fold_without_panicking(min_over_minus_one, "i32::MIN / -1"),
            LogicalExpr::Literal(Value::Int8(2_147_483_648)),
            "arithmetic_divide's Int4/Int4 arm widens to i64 and keeps Int8 when the result \
             does not fit i32, so i32::MIN / -1 is Int8(2147483648)"
        );

        let div_by_zero = lit_binary(Value::Int4(1), BinaryOperator::Divide, Value::Int4(0));
        assert_eq!(
            ConstantFoldingRule::fold_expr(div_by_zero.clone()).unwrap(),
            div_by_zero,
            "1 / 0 must stay a BinaryExpr so the runtime raises Division by zero"
        );
    }

    /// HDB-006. `-(i32::MIN)` overflows. The runtime (`Evaluator::evaluate_unary_op`,
    /// src/sql/evaluator.rs:3630) answers Err("integer overflow: INT negation") via
    /// `checked_neg`, so the fold must leave the expression alone rather than abort.
    #[test]
    fn test_constant_folding_unary_minus_overflow_stays_unfolded() {
        let min = unary_minus(Value::Int4(i32::MIN));
        assert_eq!(
            fold_without_panicking(min.clone(), "-(i32::MIN)"),
            min,
            "-(i32::MIN) must stay a UnaryExpr so the runtime raises the negation overflow"
        );

        assert_eq!(
            fold_without_panicking(unary_minus(Value::Int4(5)), "-(5)"),
            LogicalExpr::Literal(Value::Int4(-5))
        );
    }

    /// HDB-010. `Eq`/`NotEq` folded with `Value`'s DERIVED `PartialEq` — Rust
    /// equality, not SQL — so `NULL = NULL` was TRUE and `1 = NULL` FALSE. SQL is
    /// three-valued: `Evaluator::compare_values` (src/sql/evaluator.rs:3786) answers
    /// NULL when either side is NULL. The folded expression must evaluate to NULL AND
    /// still be described as `bool`, hence the Boolean cast — a bare NULL literal
    /// infers as TEXT, while a Cast yields its own type (src/sql/type_inference.rs:198).
    #[test]
    fn test_constant_folding_null_comparison_is_boolean_typed_null() {
        use crate::sql::TypeInference;

        let empty_schema = Schema::new(Vec::new());
        let boolean_null = LogicalExpr::Cast {
            expr: Box::new(LogicalExpr::Literal(Value::Null)),
            data_type: DataType::Boolean,
        };
        let null_pairs = [
            (Value::Null, Value::Null),
            (Value::Null, Value::Int4(1)),
            (Value::Int4(1), Value::Null),
        ];

        for op in [BinaryOperator::Eq, BinaryOperator::NotEq] {
            for (left, right) in &null_pairs {
                let expr = lit_binary(left.clone(), op, right.clone());
                let folded = ConstantFoldingRule::fold_expr(expr).unwrap();
                assert_eq!(folded, boolean_null, "{left:?} {op:?} {right:?}");
                assert_eq!(
                    folded.infer_type(&empty_schema).unwrap(),
                    DataType::Boolean,
                    "a comparison column must be described as bool, not text"
                );
            }
        }
    }

    /// HDB-010. Derived `PartialEq` made `Int4(1) = Numeric("1.0")` FALSE, while the
    /// runtime coerces across numeric types (`compare_values`' Int4/Numeric arm,
    /// src/sql/evaluator.rs:3880) and answers TRUE.
    #[test]
    fn test_constant_folding_cross_type_equality_matches_runtime() {
        let numeric = Value::Numeric("1.0".to_string());
        let eq = lit_binary(Value::Int4(1), BinaryOperator::Eq, numeric.clone());
        let ne = lit_binary(Value::Int4(1), BinaryOperator::NotEq, numeric);

        assert_eq!(
            ConstantFoldingRule::fold_expr(eq).unwrap(),
            LogicalExpr::Literal(Value::Boolean(true))
        );
        assert_eq!(
            ConstantFoldingRule::fold_expr(ne).unwrap(),
            LogicalExpr::Literal(Value::Boolean(false))
        );
    }

    /// A non-NULL comparison still folds to a plain boolean literal — the Boolean cast
    /// is only for the three-valued NULL result. `compare_values` has a Boolean/Boolean
    /// arm (src/sql/evaluator.rs:3992).
    #[test]
    fn test_constant_folding_boolean_equality_still_folds() {
        let expr = lit_binary(Value::Boolean(true), BinaryOperator::Eq, Value::Boolean(true));
        assert_eq!(
            ConstantFoldingRule::fold_expr(expr).unwrap(),
            LogicalExpr::Literal(Value::Boolean(true))
        );
    }

    /// HDB-010. A pair `compare_values` cannot order falls through to its trailing arm
    /// (src/sql/evaluator.rs:4124, "Cannot compare …"). Folding must then leave the
    /// expression alone: a plan-time error would reject a whole statement whose
    /// comparison may never be evaluated.
    #[test]
    fn test_constant_folding_incomparable_pair_stays_unfolded() {
        let expr = lit_binary(Value::Int4(1), BinaryOperator::Eq, Value::Vector(Vec::new()));
        assert_eq!(ConstantFoldingRule::fold_expr(expr.clone()).unwrap(), expr);
    }

    #[test]
    fn test_selection_pushdown_merge() {
        let rule = SelectionPushdownRule::new();
        let stats_catalog = StatsCatalog::new();
        let estimator = CostEstimator::new(stats_catalog);

        let schema = create_test_schema();

        // Create Filter(Filter(Scan))
        let scan = LogicalPlan::Scan {
            table_name: "users".to_string(),
            alias: None,
            schema,
            projection: None,
            as_of: None,
        };

        let inner_filter = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: LogicalExpr::BinaryExpr {
                left: Box::new(LogicalExpr::Column {
                    table: None,
                    name: "id".to_string(),
                }),
                op: BinaryOperator::Gt,
                right: Box::new(LogicalExpr::Literal(Value::Int4(0))),
            },
        };

        let outer_filter = LogicalPlan::Filter {
            input: Box::new(inner_filter),
            predicate: LogicalExpr::BinaryExpr {
                left: Box::new(LogicalExpr::Column {
                    table: None,
                    name: "id".to_string(),
                }),
                op: BinaryOperator::Lt,
                right: Box::new(LogicalExpr::Literal(Value::Int4(100))),
            },
        };

        let result = rule.apply(outer_filter, &estimator).unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_projection_pruning_columns() {
        let rule = ProjectionPruningRule::new();

        let mut used = HashSet::new();
        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "id".to_string(),
            }),
            op: BinaryOperator::Eq,
            right: Box::new(LogicalExpr::Literal(Value::Int4(1))),
        };

        ProjectionPruningRule::collect_used_columns(&expr, &mut used);

        assert!(used.contains("id"));
        assert_eq!(used.len(), 1);
    }

    #[test]
    fn test_join_reordering() {
        let mut stats_catalog = StatsCatalog::new();

        // Small table (100 rows)
        stats_catalog.add_table_stats(
            TableStats::new("small".to_string())
                .with_row_count(100)
                .with_avg_row_size(100),
        );

        // Large table (10000 rows)
        stats_catalog.add_table_stats(
            TableStats::new("large".to_string())
                .with_row_count(10000)
                .with_avg_row_size(100),
        );

        let estimator = CostEstimator::new(stats_catalog);
        let rule = JoinReorderingRule::new();

        let schema = create_test_schema();

        // Join with large table on left
        let large_scan = LogicalPlan::Scan {
            table_name: "large".to_string(),
            alias: None,
            schema: schema.clone(),
            projection: None,
            as_of: None,
        };

        let small_scan = LogicalPlan::Scan {
            table_name: "small".to_string(),
            alias: None,
            schema,
            projection: None,
            as_of: None,
        };

        let join = LogicalPlan::Join {
            left: Box::new(large_scan),
            right: Box::new(small_scan),
            join_type: JoinType::Inner,
            on: None,
            lateral: false,
        };

        let result = rule.apply(join, &estimator).unwrap();

        // Should swap to put small table first
        assert!(result.is_some());

        if let Some(LogicalPlan::Join { left, .. }) = &result {
            if let LogicalPlan::Scan { table_name, .. } = &**left {
                assert_eq!(table_name, "small");
            }
        }
    }

    // =============================================================================
    // JoinPredicatePushdown rule tests
    // =============================================================================

    fn make_scan(name: &str) -> LogicalPlan {
        LogicalPlan::Scan {
            table_name: name.to_string(),
            alias: None,
            schema: create_test_schema(),
            projection: None,
            as_of: None,
        }
    }

    fn make_filtered_scan(name: &str, alias: &str) -> LogicalPlan {
        LogicalPlan::FilteredScan {
            table_name: name.to_string(),
            alias: Some(alias.to_string()),
            schema: create_test_schema(),
            projection: None,
            predicate: Some(binary(col(alias, "name"), BinaryOperator::Eq, lit_str("alice"))),
            as_of: None,
        }
    }

    fn col(table: &str, name: &str) -> LogicalExpr {
        LogicalExpr::Column {
            table: Some(table.to_string()),
            name: name.to_string(),
        }
    }

    fn lit_int(v: i32) -> LogicalExpr {
        LogicalExpr::Literal(Value::Int4(v))
    }

    fn lit_str(s: &str) -> LogicalExpr {
        LogicalExpr::Literal(Value::String(s.to_string()))
    }

    fn binary(left: LogicalExpr, op: BinaryOperator, right: LogicalExpr) -> LogicalExpr {
        LogicalExpr::BinaryExpr {
            left: Box::new(left),
            op,
            right: Box::new(right),
        }
    }

    fn make_join(left: LogicalPlan, right: LogicalPlan, on: Option<LogicalExpr>, jt: JoinType) -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: jt,
            on,
            lateral: false,
        }
    }

    /// Right-only literal predicate on INNER → push to right.
    #[test]
    fn jpp_pushes_right_only_literal_inner() {
        let rule = JoinPredicatePushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());
        let plan = make_join(
            make_scan("l"),
            make_scan("r"),
            Some(binary(col("r", "name"), BinaryOperator::Eq, lit_str("alice"))),
            JoinType::Inner,
        );
        let result = rule.apply(plan, &estimator).unwrap().expect("should rewrite");
        if let LogicalPlan::Join { left, right, on, .. } = &result {
            assert!(matches!(&**left, LogicalPlan::Scan { .. }), "left untouched");
            assert!(matches!(&**right, LogicalPlan::Filter { .. }), "right wrapped in Filter");
            assert!(on.is_none(), "ON cleared after pushdown");
        } else {
            panic!("expected Join at top level");
        }
    }

    /// Left-only non-constant predicate on INNER → push to left.
    #[test]
    fn jpp_pushes_left_only_non_constant_inner() {
        let rule = JoinPredicatePushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());
        let plan = make_join(
            make_scan("l"),
            make_scan("r"),
            Some(binary(col("l", "id"), BinaryOperator::Gt, lit_int(10))),
            JoinType::Inner,
        );
        let result = rule.apply(plan, &estimator).unwrap().expect("should rewrite");
        if let LogicalPlan::Join { left, right, on, .. } = &result {
            assert!(matches!(&**left, LogicalPlan::Filter { .. }));
            assert!(matches!(&**right, LogicalPlan::Scan { .. }));
            assert!(on.is_none());
        } else {
            panic!("expected Join");
        }
    }

    /// Cross-side equi-join predicate → no rewrite.
    #[test]
    fn jpp_keeps_cross_side_equi_predicate() {
        let rule = JoinPredicatePushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());
        let on = binary(col("l", "id"), BinaryOperator::Eq, col("r", "id"));
        let plan = make_join(make_scan("l"), make_scan("r"), Some(on), JoinType::Inner);
        let result = rule.apply(plan, &estimator).unwrap();
        // No conjunct is pushable, so the rule should return None.
        assert!(
            result.is_none(),
            "cross-side ON should NOT be rewritten, got {:?}",
            result
        );
    }

    #[test]
    fn jpp_keeps_cross_side_equi_predicate_with_filtered_scan_input() {
        let rule = JoinPredicatePushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());
        let on = binary(col("l", "id"), BinaryOperator::Eq, col("r", "id"));
        let plan = make_join(
            make_filtered_scan("left_table", "l"),
            make_scan("r"),
            Some(on),
            JoinType::Inner,
        );
        let result = rule.apply(plan, &estimator).unwrap();
        assert!(
            result.is_none(),
            "cross-side ON should stay on Join when one side is already a FilteredScan, got {:?}",
            result
        );
    }

    /// GH#29 (c7, M2b). A conjunct that mixes a BARE column reference with a
    /// qualified one cannot be attributed to one side — `extract_column_table_refs`
    /// sees qualifiers only — and pushing it DELETES it from the ON clause.
    /// `ON id = b.id` looked right-only, was pushed whole into `b` (where the
    /// bare `id` resolved to b's own column: a tautology), and the join was
    /// left with no condition at all: a cartesian product. This is the
    /// HAND-WRITTEN spelling: the generated `NATURAL` / `USING` term has TWO
    /// bare operands and is kept on the join by the older `refs.is_empty()`
    /// guard. (Candidate 6's lowering qualified one operand and did produce
    /// the mixed shape; candidate 10 removed that lowering.)
    #[test]
    fn jpp_never_pushes_a_conjunct_carrying_a_bare_column_reference() {
        let rule = JoinPredicatePushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());
        let bare = LogicalExpr::Column {
            table: None,
            name: "id".to_string(),
        };
        let on = binary(bare.clone(), BinaryOperator::Eq, col("r", "id"));
        let plan = make_join(make_scan("l"), make_scan("r"), Some(on.clone()), JoinType::Inner);
        assert!(
            rule.apply(plan, &estimator).unwrap().is_none(),
            "a half-qualified conjunct must be left on the join, not pushed"
        );
        // …and the same in an AND chain: the pushable half moves, the
        // half-qualified equality STAYS.
        let mixed = binary(
            on,
            BinaryOperator::And,
            binary(col("r", "name"), BinaryOperator::Eq, lit_str("alice")),
        );
        let plan = make_join(make_scan("l"), make_scan("r"), Some(mixed), JoinType::Inner);
        let result = rule
            .apply(plan, &estimator)
            .unwrap()
            .expect("the literal term is pushable");
        if let LogicalPlan::Join { right, on, .. } = &result {
            assert!(matches!(&**right, LogicalPlan::Filter { .. }), "the literal term moved");
            assert!(
                on.as_ref()
                    .is_some_and(SelectionPushdownRule::has_unqualified_column_ref),
                "the join must KEEP the half-qualified equality: {on:?}"
            );
        } else {
            panic!("expected Join");
        }
    }

    /// Mixed: equi-join key AND right-only constant → split, push the constant.
    #[test]
    fn jpp_splits_mixed_predicate() {
        let rule = JoinPredicatePushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());
        let on = binary(
            binary(col("l", "id"), BinaryOperator::Eq, col("r", "id")),
            BinaryOperator::And,
            binary(col("r", "name"), BinaryOperator::Eq, lit_str("alice")),
        );
        let plan = make_join(make_scan("l"), make_scan("r"), Some(on), JoinType::Inner);
        let result = rule.apply(plan, &estimator).unwrap().expect("should rewrite");
        if let LogicalPlan::Join { left, right, on, .. } = &result {
            assert!(matches!(&**left, LogicalPlan::Scan { .. }), "left untouched");
            assert!(matches!(&**right, LogicalPlan::Filter { .. }), "right gets Filter");
            assert!(on.is_some(), "equi-join key stays on the join");
        } else {
            panic!("expected Join");
        }
    }

    /// LEFT JOIN with a left-only ON predicate must NOT be pushed (would
    /// change which left rows participate in NULL extension).
    #[test]
    fn jpp_left_join_does_not_push_left_only() {
        let rule = JoinPredicatePushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());
        let on = binary(col("l", "id"), BinaryOperator::Gt, lit_int(10));
        let plan = make_join(make_scan("l"), make_scan("r"), Some(on), JoinType::Left);
        let result = rule.apply(plan, &estimator).unwrap();
        assert!(result.is_none(), "LEFT JOIN must keep left-only ON predicate");
    }

    /// LEFT JOIN with a right-only ON predicate IS safe to push.
    #[test]
    fn jpp_left_join_pushes_right_only() {
        let rule = JoinPredicatePushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());
        let on = binary(col("r", "id"), BinaryOperator::Gt, lit_int(10));
        let plan = make_join(make_scan("l"), make_scan("r"), Some(on), JoinType::Left);
        let result = rule.apply(plan, &estimator).unwrap().expect("should rewrite");
        if let LogicalPlan::Join { right, .. } = &result {
            assert!(matches!(&**right, LogicalPlan::Filter { .. }));
        } else {
            panic!("expected Join");
        }
    }

    /// FULL JOIN: never push either side.
    #[test]
    fn jpp_full_join_pushes_nothing() {
        let rule = JoinPredicatePushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());
        let on = binary(col("r", "id"), BinaryOperator::Gt, lit_int(10));
        let plan = make_join(make_scan("l"), make_scan("r"), Some(on), JoinType::Full);
        let result = rule.apply(plan, &estimator).unwrap();
        assert!(result.is_none(), "FULL JOIN must preserve ON predicate");
    }

    /// LATERAL: skip — right may depend on left.
    #[test]
    fn jpp_skips_lateral_joins() {
        let rule = JoinPredicatePushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());
        let plan = LogicalPlan::Join {
            left: Box::new(make_scan("l")),
            right: Box::new(make_scan("r")),
            join_type: JoinType::Inner,
            on: Some(binary(col("r", "name"), BinaryOperator::Eq, lit_str("alice"))),
            lateral: true,
        };
        let result = rule.apply(plan, &estimator).unwrap();
        assert!(result.is_none(), "LATERAL joins must be left alone");
    }

    /// Cross join (no ON): rule is no-op.
    #[test]
    fn jpp_cross_join_no_op() {
        let rule = JoinPredicatePushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());
        let plan = make_join(make_scan("l"), make_scan("r"), None, JoinType::Inner);
        let result = rule.apply(plan, &estimator).unwrap();
        assert!(result.is_none());
    }

    /// Idempotency: applying the rule twice yields no further change.
    #[test]
    fn jpp_is_idempotent() {
        let rule = JoinPredicatePushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());
        let plan = make_join(
            make_scan("l"),
            make_scan("r"),
            Some(binary(col("r", "name"), BinaryOperator::Eq, lit_str("alice"))),
            JoinType::Inner,
        );
        let once = rule.apply(plan, &estimator).unwrap().unwrap();
        let twice = rule.apply(once.clone(), &estimator).unwrap();
        assert!(twice.is_none(), "second pass should be a no-op");
    }

    /// Recursion: rule descends through Project/Filter/With/Sort/Limit/Aggregate
    /// and rewrites Joins nested anywhere in the tree.
    #[test]
    fn jpp_descends_through_wrappers() {
        let rule = JoinPredicatePushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());

        let join = make_join(
            make_scan("l"),
            make_scan("r"),
            Some(binary(col("r", "name"), BinaryOperator::Eq, lit_str("alice"))),
            JoinType::Inner,
        );
        let project = LogicalPlan::Project {
            input: Box::new(join),
            exprs: vec![col("l", "id")],
            aliases: vec!["id".to_string()],
            distinct: false,
            distinct_on: None,
            source_alias: None,
        };

        let result = rule.apply(project, &estimator).unwrap().expect("should rewrite");
        if let LogicalPlan::Project { input, .. } = &result {
            if let LogicalPlan::Join { right, on, .. } = input.as_ref() {
                assert!(matches!(&**right, LogicalPlan::Filter { .. }));
                assert!(on.is_none());
            } else {
                panic!("expected Join under Project");
            }
        } else {
            panic!("expected Project at top");
        }
    }

    /// is_applicable cheap pre-filter: returns false for plans with no Joins.
    #[test]
    fn jpp_is_applicable_skips_join_free_plans() {
        let rule = JoinPredicatePushdownRule::new();
        let scan = make_scan("t");
        assert!(!rule.is_applicable(&scan));

        let project = LogicalPlan::Project {
            input: Box::new(scan),
            exprs: vec![col("t", "id")],
            aliases: vec!["id".to_string()],
            distinct: false,
            distinct_on: None,
            source_alias: None,
        };
        assert!(!rule.is_applicable(&project));
    }

    #[test]
    fn storage_pushdown_keeps_or_predicates_at_executor_level() {
        let rule = StorageFilterPushdownRule::new();
        let estimator = CostEstimator::new(StatsCatalog::new());
        let predicate = binary(
            binary(col("t", "id"), BinaryOperator::Eq, lit_int(1)),
            BinaryOperator::Or,
            binary(col("t", "id"), BinaryOperator::Eq, lit_int(2)),
        );
        let plan = LogicalPlan::Filter {
            input: Box::new(make_scan("t")),
            predicate,
        };

        assert!(!rule.is_applicable(&plan));
        assert!(rule.apply(plan, &estimator).unwrap().is_none());
    }

    #[test]
    fn test_selection_pushdown_cast_wrapped_three_way_comma_join() -> crate::Result<()> {
        use crate::optimizer::{Optimizer, OptimizerConfig};

        let make_aliased_scan = |table: &str, alias: &str| LogicalPlan::Scan {
            table_name: table.to_string(),
            alias: Some(alias.to_string()),
            schema: create_test_schema(),
            projection: None,
            as_of: None,
        };
        let cast_text = |expr: LogicalExpr| LogicalExpr::Cast {
            expr: Box::new(expr),
            data_type: DataType::Text,
        };

        let inner_join = LogicalPlan::Join {
            left: Box::new(make_aliased_scan("server_cpuinfo", "s")),
            right: Box::new(make_aliased_scan("fmw", "f")),
            join_type: JoinType::Cross,
            on: None,
            lateral: false,
        };
        let outer_join = LogicalPlan::Join {
            left: Box::new(inner_join),
            right: Box::new(make_aliased_scan("oracle_price_list", "l")),
            join_type: JoinType::Cross,
            on: None,
            lateral: false,
        };
        let predicate = binary(
            binary(
                cast_text(col("s", "name")),
                BinaryOperator::Eq,
                cast_text(col("f", "name")),
            ),
            BinaryOperator::And,
            binary(
                cast_text(col("f", "name")),
                BinaryOperator::Eq,
                cast_text(col("l", "name")),
            ),
        );
        let plan = LogicalPlan::Filter {
            input: Box::new(outer_join),
            predicate,
        };

        let mut stats = StatsCatalog::new();
        for (tbl, rows) in [("server_cpuinfo", 128), ("fmw", 10_589), ("oracle_price_list", 16_638)] {
            stats.add_table_stats(TableStats::new(tbl.to_string()).with_row_count(rows));
        }
        let rules: Vec<Box<dyn OptimizationRule>> = vec![
            Box::new(ConstantFoldingRule::new()),
            Box::new(SelectionPushdownRule::new()),
            Box::new(JoinPredicatePushdownRule::new()),
            Box::new(ProjectionPruningRule::new()),
            Box::new(StorageFilterPushdownRule::new()),
        ];
        let opt = Optimizer::with_rules(stats, rules, OptimizerConfig::default());
        let optimized = opt.optimize_recursive(plan)?;

        let LogicalPlan::Join {
            left,
            join_type: outer_type,
            on: outer_on,
            ..
        } = &optimized
        else {
            return Err(crate::Error::query_execution("expected outer Join"));
        };
        assert_eq!(*outer_type, JoinType::Inner);
        assert!(outer_on.is_some());

        let LogicalPlan::Join {
            join_type: inner_type,
            on: inner_on,
            ..
        } = left.as_ref()
        else {
            return Err(crate::Error::query_execution("expected inner Join under outer Join"));
        };
        assert_eq!(*inner_type, JoinType::Inner);
        assert!(inner_on.is_some());
        Ok(())
    }
}
