//! Aggregation and sorting operators
//!
//! This module provides operators for GROUP BY, aggregates (COUNT, SUM, AVG, etc.),
//! and ORDER BY operations.

use super::{compare_values, PhysicalOperator, TimeoutContext};
use crate::{Error, Result, Schema, Tuple};
use std::sync::Arc;

/// Group key for aggregate grouping
#[derive(Debug, Clone, PartialEq, Hash)]
struct GroupKey(Vec<crate::Value>);

impl Eq for GroupKey {}

impl PartialOrd for GroupKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for GroupKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        for (a, b) in self.0.iter().zip(&other.0) {
            let cmp = compare_values(a, b);
            if cmp != std::cmp::Ordering::Equal {
                return cmp;
            }
        }
        self.0.len().cmp(&other.0.len())
    }
}

/// Aggregate operator
///
/// Groups tuples and computes aggregate functions.
/// Note: This is a blocking operator that materializes all input.
pub struct AggregateOperator {
    output_tuples: Vec<Tuple>,
    current_index: usize,
    schema: Arc<Schema>,
    timeout_ctx: Option<TimeoutContext>,
}

impl AggregateOperator {
    pub fn new(
        mut input: Box<dyn PhysicalOperator>,
        group_by: Vec<crate::sql::LogicalExpr>,
        aggr_exprs: Vec<crate::sql::LogicalExpr>,
        having: Option<crate::sql::LogicalExpr>,
        parameters: Vec<crate::Value>,
        timeout_ctx: Option<TimeoutContext>,
    ) -> Result<Self> {
        let input_schema = input.schema();
        // Resolve aggregate arguments even when the input is empty. Evaluating
        // only per row let a CASE/scalar expression hide an unknown column and
        // return COUNT(0)/SUM(NULL), unlike an ordinary direct-column argument.
        // The shared binder walker skips subplans and operator-owned schemas;
        // it never evaluates a sequence, function, or CASE branch.
        let streamable = Self::all_streamable(&aggr_exprs);
        if !streamable {
            AggregateArgAccessor::validate_arguments(&aggr_exprs, &input_schema)?;
        }
        // sprinter a3a6cc7c59d6: the HAVING evaluator below needs the SAME bind
        // vector this one gets, so keep a copy before ownership moves. Cloned
        // only when there is a HAVING clause — the common no-HAVING aggregate
        // stays allocation-free.
        let having_parameters = if having.is_some() {
            parameters.clone()
        } else {
            Vec::new()
        };
        let evaluator = crate::sql::Evaluator::with_parameters(input_schema.clone(), parameters);

        // Streaming fast path: no DISTINCT and all aggregates are streamable.
        let mut output_tuples = if streamable {
            if group_by.is_empty() {
                let result =
                    Self::streaming_aggregate(&mut input, &aggr_exprs, &evaluator, &input_schema, &timeout_ctx)?;
                vec![Tuple::new(result)]
            } else {
                Self::streaming_grouped_aggregate(
                    &mut input,
                    &group_by,
                    &aggr_exprs,
                    &evaluator,
                    &input_schema,
                    &timeout_ctx,
                )?
            }
        } else {
            // Standard materialization path
            Self::materialized_aggregate(&mut input, &group_by, &aggr_exprs, &evaluator, &timeout_ctx)?
        };

        let schema = Self::output_schema(&group_by, &aggr_exprs, &input_schema);

        // Filter output tuples based on HAVING clause if present
        if let Some(having_expr) = having {
            // Rewrite HAVING expression to replace aggregate functions with column references
            let rewritten_having = Self::rewrite_having_expr(&having_expr, &aggr_exprs);

            // sprinter a3a6cc7c59d6 — two stacked defects lived in the three
            // lines this replaces.
            //
            // 1. PARAMETERS. The evaluator was `Evaluator::new(schema)`, i.e.
            //    an EMPTY bind vector, so `HAVING count(*) > $1` evaluated to
            //    `Err("Parameter $1 not provided")` for EVERY group. Nothing
            //    substitutes `$n` ahead of execution on the params family
            //    (`query_params` / `execute_params`, the PostgreSQL extended
            //    protocol through `parameterized_plan_cached`, and the MySQL
            //    prepared path through `query_params_with_schema`), so the bind
            //    vector is the only source — the very one the input `evaluator`
            //    built at the top of this function already uses for the
            //    aggregate INPUTS.
            // 2. ERRORS ARE NOT A FILTER VERDICT. The `_ => false` arm swallowed
            //    that `Err` and reported it as "this group does not qualify", so
            //    the caller got a SUCCESSFUL, EMPTY result set instead of an
            //    error. `Iterator::filter` cannot carry a failure, which is why
            //    this is a fallible loop: `Ok(Boolean(true))` keeps the row,
            //    every other `Ok` — NULL included, SQL three-valued logic —
            //    drops it, and `Err` PROPAGATES. Kept in lockstep with
            //    `Executor::apply_having_post_filter`, the aggregate-pushdown
            //    twin of this filter.
            let having_evaluator = crate::sql::Evaluator::with_parameters(schema.clone(), having_parameters);
            let mut kept = Vec::with_capacity(output_tuples.len());
            for tuple in output_tuples {
                if matches!(
                    having_evaluator.evaluate(&rewritten_having, &tuple)?,
                    crate::Value::Boolean(true)
                ) {
                    kept.push(tuple);
                }
            }
            output_tuples = kept;
        }

        Ok(Self {
            output_tuples,
            current_index: 0,
            schema,
            timeout_ctx,
        })
    }

    pub(crate) fn output_schema(
        group_by: &[crate::sql::LogicalExpr],
        aggr_exprs: &[crate::sql::LogicalExpr],
        input_schema: &Schema,
    ) -> Arc<Schema> {
        use crate::sql::TypeInference;
        use crate::DataType;
        let mut columns = Vec::new();

        // Add GROUP BY columns with type inference
        for (i, expr) in group_by.iter().enumerate() {
            // Infer type from GROUP BY expression, fallback to Text if inference fails
            let data_type = expr.infer_type(&input_schema).unwrap_or(DataType::Text);

            columns.push(crate::Column {
                name: format!("group_{}", i),
                data_type,
                nullable: true,
                primary_key: false,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::ColumnStorageMode::Default,
            });
        }

        // Add aggregate columns with type inference
        for (i, expr) in aggr_exprs.iter().enumerate() {
            // Infer type from aggregate expression, fallback to Int8 if inference fails
            let data_type = expr.infer_type(&input_schema).unwrap_or(DataType::Int8);

            columns.push(crate::Column {
                name: format!("agg_{}", i),
                data_type,
                nullable: true,
                primary_key: false,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::ColumnStorageMode::Default,
            });
        }

        Arc::new(Schema { columns })
    }

    /// Set timeout context (no-op since timeout is set during construction)
    ///
    /// Note: This method exists for API consistency but does nothing since
    /// AggregateOperator materializes data during `new()`, so timeout must
    /// be passed to the constructor.
    pub fn with_timeout(self, _timeout_ctx: Option<TimeoutContext>) -> Self {
        // Timeout already set during construction, ignore this call
        self
    }

    /// Evaluate an aggregate expression over a group of tuples
    pub(crate) fn evaluate_aggregate(
        expr: &crate::sql::LogicalExpr,
        tuples: &[Tuple],
        evaluator: &crate::sql::Evaluator,
    ) -> Result<crate::Value> {
        use crate::sql::{AggregateFunction, LogicalExpr};
        use crate::Value;

        match expr {
            LogicalExpr::AggregateFunction { fun, args, distinct } => {
                let order_specs = if args.len() == 2 {
                    if let Some(LogicalExpr::ScalarFunction { fun: mf, args: margs }) = args.get(1) {
                        if mf == "__hdb_agg_order" && margs.len().is_multiple_of(2) {
                            let mut specs = Vec::with_capacity(margs.len() / 2);
                            for [asc_expr, key_expr] in margs.as_chunks::<2>().0 {
                                let LogicalExpr::Literal(Value::Boolean(asc)) = asc_expr else {
                                    return Err(Error::query_execution("Malformed aggregate ORDER BY specification"));
                                };
                                specs.push((*asc, key_expr));
                            }
                            Some(specs)
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                } else {
                    None
                };

                if args.len() != 1 && order_specs.is_none() {
                    return Err(Error::query_execution(
                        "Aggregate functions must have exactly one argument",
                    ));
                }

                let arg_expr = args
                    .first()
                    .ok_or_else(|| Error::query_execution("Aggregate function has no arguments"))?;

                // Special case: COUNT(*)
                if matches!(fun, AggregateFunction::Count)
                    && matches!(arg_expr, LogicalExpr::Wildcard)
                    && order_specs.is_none()
                {
                    return Ok(Value::Int8(tuples.len() as i64));
                }

                // Evaluate argument (and sort keys when ORDER BY is present)
                let mut values: Vec<Value> = if let Some(specs) = order_specs {
                    let mut keyed: Vec<(Value, Vec<Value>)> = Vec::with_capacity(tuples.len());
                    for tuple in tuples {
                        let val = evaluator.evaluate(arg_expr, tuple)?;
                        let mut keys = Vec::with_capacity(specs.len());
                        for (_, key_expr) in &specs {
                            keys.push(evaluator.evaluate(key_expr, tuple)?);
                        }
                        keyed.push((val, keys));
                    }
                    keyed.sort_by(|(_, ka), (_, kb)| {
                        for ((asc, _), (a, b)) in specs.iter().zip(ka.iter().zip(kb.iter())) {
                            let cmp = compare_values(a, b);
                            if cmp != std::cmp::Ordering::Equal {
                                return if *asc { cmp } else { cmp.reverse() };
                            }
                        }
                        std::cmp::Ordering::Equal
                    });
                    let vals: Vec<Value> = keyed.into_iter().map(|(v, _)| v).collect();
                    if *distinct {
                        let mut deduped = Vec::with_capacity(vals.len());
                        let mut seen = std::collections::HashSet::with_capacity(vals.len());
                        for v in vals {
                            if seen.insert(v.clone()) {
                                deduped.push(v);
                            }
                        }
                        deduped
                    } else {
                        vals
                    }
                } else {
                    let evaluated: Result<Vec<Value>> =
                        tuples.iter().map(|tuple| evaluator.evaluate(arg_expr, tuple)).collect();
                    let mut vals = evaluated?;
                    if *distinct {
                        vals.sort_by(|a, b| compare_values(a, b));
                        vals.dedup();
                    }
                    vals
                };

                // Filter out NULLs (except for COUNT)
                if !matches!(fun, AggregateFunction::Count) {
                    values.retain(|v| !matches!(v, Value::Null));
                }

                // Compute aggregate
                match fun {
                    AggregateFunction::Count => {
                        // COUNT excludes NULLs
                        let count = values.iter().filter(|v| !matches!(v, Value::Null)).count();
                        Ok(Value::Int8(count as i64))
                    }
                    AggregateFunction::Sum => {
                        // SQL: SUM over no non-NULL input is NULL, not 0 (GH#65;
                        // the streaming path already did this).
                        if values.is_empty() {
                            return Ok(Value::Null);
                        }
                        // PG: a NaN/±Infinity numeric operand makes the whole SUM
                        // special. Decimal accumulation below cannot represent it
                        // and would silently drop it, so fold the specials first.
                        if let Some(sp) = crate::sql::numeric_special::fold_sum_specials(values.iter()) {
                            return Ok(sp.to_value());
                        }
                        // Check if any value is Numeric or floating-point
                        let has_decimal = values
                            .iter()
                            .any(|v| matches!(v, Value::Numeric(_) | Value::Float4(_) | Value::Float8(_)));

                        if has_decimal {
                            // Sum as Numeric for precision
                            use rust_decimal::Decimal;
                            let mut sum = Decimal::from(0);
                            for val in values {
                                match val {
                                    Value::Int2(i) => sum += Decimal::from(i),
                                    Value::Int4(i) => sum += Decimal::from(i),
                                    Value::Int8(i) => sum += Decimal::from(i),
                                    Value::Float4(f) => {
                                        if let Ok(dec) = Decimal::try_from(f as f64) {
                                            sum += dec;
                                        }
                                    }
                                    Value::Float8(f) => {
                                        if let Ok(dec) = Decimal::try_from(f) {
                                            sum += dec;
                                        }
                                    }
                                    Value::Numeric(n) => {
                                        if let Ok(dec) = n.parse::<Decimal>() {
                                            sum += dec;
                                        }
                                    }
                                    _ => return Err(Error::query_execution("SUM requires numeric values")),
                                }
                            }
                            Ok(Value::Numeric(format!("{}", sum)))
                        } else {
                            // Sum as Int64 for integer values
                            let mut sum = 0i64;
                            for val in values {
                                #[allow(clippy::cast_lossless)]
                                let addend: i64 = match val {
                                    Value::Int2(i) => i as i64,
                                    Value::Int4(i) => i as i64,
                                    Value::Int8(i) => i,
                                    _ => return Err(Error::query_execution("SUM requires numeric values")),
                                };
                                sum = sum
                                    .checked_add(addend)
                                    .ok_or_else(|| Error::query_execution("integer overflow: BIGINT SUM"))?;
                            }
                            Ok(Value::Int8(sum))
                        }
                    }
                    AggregateFunction::Avg => {
                        if values.is_empty() {
                            return Ok(Value::Null);
                        }
                        let mut sum = 0.0f64;
                        for val in &values {
                            match val {
                                Value::Int2(i) => sum += *i as f64,
                                Value::Int4(i) => sum += *i as f64,
                                Value::Int8(i) => sum += *i as f64,
                                Value::Float4(f) => sum += *f as f64,
                                Value::Float8(f) => sum += *f,
                                Value::Numeric(n) => {
                                    if let Ok(f) = n.parse::<f64>() {
                                        sum += f;
                                    }
                                }
                                _ => return Err(Error::query_execution("AVG requires numeric values")),
                            }
                        }
                        let avg = sum / values.len() as f64;
                        Ok(Value::Float8(avg))
                    }
                    AggregateFunction::Min => {
                        // SQL standard: MIN on empty set returns NULL
                        Ok(values
                            .into_iter()
                            .min_by(|a, b| compare_values(a, b))
                            .unwrap_or(Value::Null))
                    }
                    AggregateFunction::Max => {
                        // SQL standard: MAX on empty set returns NULL
                        Ok(values
                            .into_iter()
                            .max_by(|a, b| compare_values(a, b))
                            .unwrap_or(Value::Null))
                    }
                    AggregateFunction::AnyValue => {
                        // SQL standard / PG 16: ANY_VALUE returns an arbitrary non-NULL
                        // value from the group, or NULL if no non-NULL input exists.
                        Ok(values.into_iter().next().unwrap_or(Value::Null))
                    }
                    AggregateFunction::JsonAgg => {
                        // JSON_AGG collects all values into a JSON array
                        use serde_json::json;
                        let mut json_values = Vec::new();

                        for val in values {
                            let json_val = match val {
                                Value::Null => json!(null),
                                Value::Boolean(b) => json!(b),
                                Value::Int2(n) => json!(n),
                                Value::Int4(n) => json!(n),
                                Value::Int8(n) => json!(n),
                                Value::Float4(f) => json!(f as f64),
                                Value::Float8(f) => json!(f),
                                Value::String(s) => json!(s),
                                Value::Bytes(b) => json!(hex::encode(&b)),
                                Value::Uuid(u) => json!(u.to_string()),
                                Value::Timestamp(ts) => json!(ts.to_rfc3339()),
                                Value::Json(j) => serde_json::from_str(j.as_str()).unwrap_or_else(|_| json!(j)),
                                Value::Array(arr) => {
                                    // Recursively convert array elements
                                    let json_arr: Vec<serde_json::Value> = arr
                                        .iter()
                                        .map(|v| match v {
                                            Value::Null => json!(null),
                                            Value::Boolean(b) => json!(b),
                                            Value::Int2(n) => json!(n),
                                            Value::Int4(n) => json!(n),
                                            Value::Int8(n) => json!(n),
                                            Value::Float4(f) => json!(*f as f64),
                                            Value::Float8(f) => json!(f),
                                            Value::String(s) => json!(s),
                                            Value::Bytes(b) => json!(hex::encode(b)),
                                            Value::Uuid(u) => json!(u.to_string()),
                                            Value::Timestamp(ts) => json!(ts.to_rfc3339()),
                                            Value::Json(j) => serde_json::from_str(j).unwrap_or_else(|_| json!(j)),
                                            _ => json!(null),
                                        })
                                        .collect();
                                    serde_json::Value::Array(json_arr)
                                }
                                _ => json!(null),
                            };
                            json_values.push(json_val);
                        }

                        Ok(Value::Json(json!(json_values).to_string()))
                    }
                    AggregateFunction::ArrayAgg => {
                        // ARRAY_AGG collects all values into an array
                        Ok(Value::Array(values))
                    }
                    AggregateFunction::StringAgg { delimiter } => {
                        // STRING_AGG concatenates string values with delimiter
                        let strings: Vec<String> = values
                            .into_iter()
                            .filter_map(|v| match v {
                                Value::Null => None,
                                Value::String(s) => Some(s),
                                other => Some(other.to_string()),
                            })
                            .collect();
                        // PG / SQLite: no non-NULL input yields NULL, not '' (GH#65).
                        if strings.is_empty() {
                            return Ok(Value::Null);
                        }
                        Ok(Value::String(strings.join(delimiter)))
                    }
                }
            }
            _ => Err(Error::query_execution("Expected aggregate function expression")),
        }
    }

    /// Rewrite HAVING expression to replace aggregate functions with column references
    /// This allows the HAVING clause to reference already-computed aggregate values
    ///
    /// `pub(crate)`: R2.3 reuses this from the aggregate-pushdown fast paths
    /// (`Executor::apply_having_post_filter`) so HAVING semantics stay
    /// identical between the slow and pushdown paths.
    pub(crate) fn rewrite_having_expr(
        expr: &crate::sql::LogicalExpr,
        aggr_exprs: &[crate::sql::LogicalExpr],
    ) -> crate::sql::LogicalExpr {
        use crate::sql::LogicalExpr;

        match expr {
            LogicalExpr::AggregateFunction { fun, args, distinct } => {
                // Find this aggregate function in aggr_exprs
                for (i, aggr_expr) in aggr_exprs.iter().enumerate() {
                    if let LogicalExpr::AggregateFunction {
                        fun: aggr_fun,
                        args: aggr_args,
                        distinct: aggr_distinct,
                    } = aggr_expr
                    {
                        if fun == aggr_fun && args == aggr_args && distinct == aggr_distinct {
                            // Replace with column reference to agg_{i}
                            return LogicalExpr::Column {
                                table: None,
                                name: format!("agg_{}", i),
                            };
                        }
                    }
                }
                // If not found, keep as is (will likely fail evaluation, but that's okay)
                expr.clone()
            }
            LogicalExpr::BinaryExpr { left, op, right } => LogicalExpr::BinaryExpr {
                left: Box::new(Self::rewrite_having_expr(left, aggr_exprs)),
                op: *op,
                right: Box::new(Self::rewrite_having_expr(right, aggr_exprs)),
            },
            LogicalExpr::UnaryExpr { op, expr: inner_expr } => LogicalExpr::UnaryExpr {
                op: *op,
                expr: Box::new(Self::rewrite_having_expr(inner_expr, aggr_exprs)),
            },
            LogicalExpr::Cast { expr: inner, data_type } => LogicalExpr::Cast {
                expr: Box::new(Self::rewrite_having_expr(inner, aggr_exprs)),
                data_type: data_type.clone(),
            },
            LogicalExpr::IsNull { expr: inner, is_null } => LogicalExpr::IsNull {
                expr: Box::new(Self::rewrite_having_expr(inner, aggr_exprs)),
                is_null: *is_null,
            },
            LogicalExpr::Between {
                expr: inner,
                low,
                high,
                negated,
            } => LogicalExpr::Between {
                expr: Box::new(Self::rewrite_having_expr(inner, aggr_exprs)),
                low: Box::new(Self::rewrite_having_expr(low, aggr_exprs)),
                high: Box::new(Self::rewrite_having_expr(high, aggr_exprs)),
                negated: *negated,
            },
            LogicalExpr::InList {
                expr: inner,
                list,
                negated,
            } => LogicalExpr::InList {
                expr: Box::new(Self::rewrite_having_expr(inner, aggr_exprs)),
                list: list.iter().map(|e| Self::rewrite_having_expr(e, aggr_exprs)).collect(),
                negated: *negated,
            },
            LogicalExpr::ScalarFunction { fun, args } => LogicalExpr::ScalarFunction {
                fun: fun.clone(),
                args: args.iter().map(|e| Self::rewrite_having_expr(e, aggr_exprs)).collect(),
            },
            LogicalExpr::Case {
                expr: operand,
                when_then,
                else_result,
            } => LogicalExpr::Case {
                expr: operand
                    .as_deref()
                    .map(|e| Box::new(Self::rewrite_having_expr(e, aggr_exprs))),
                when_then: when_then
                    .iter()
                    .map(|(w, t)| {
                        (
                            Self::rewrite_having_expr(w, aggr_exprs),
                            Self::rewrite_having_expr(t, aggr_exprs),
                        )
                    })
                    .collect(),
                else_result: else_result
                    .as_deref()
                    .map(|e| Box::new(Self::rewrite_having_expr(e, aggr_exprs))),
            },
            // For other expression types (including subqueries), leave untouched.
            _ => expr.clone(),
        }
    }

    /// Check if all aggregate expressions can be computed in a single streaming pass
    fn all_streamable(aggr_exprs: &[crate::sql::LogicalExpr]) -> bool {
        use crate::sql::{AggregateFunction, LogicalExpr};
        aggr_exprs.iter().all(|expr| {
            matches!(expr,
                LogicalExpr::AggregateFunction { fun, args, distinct: false }
                if args.len() == 1 && matches!(fun,
                    AggregateFunction::Count | AggregateFunction::Sum |
                    AggregateFunction::Avg | AggregateFunction::Min |
                    AggregateFunction::Max | AggregateFunction::AnyValue
                )
            )
        })
    }

    /// Compute aggregates in a single streaming pass (no GROUP BY, no DISTINCT).
    /// Avoids materializing all input tuples — O(1) memory instead of O(N).
    fn streaming_aggregate(
        input: &mut Box<dyn PhysicalOperator>,
        aggr_exprs: &[crate::sql::LogicalExpr],
        evaluator: &crate::sql::Evaluator,
        input_schema: &Schema,
        timeout_ctx: &Option<TimeoutContext>,
    ) -> Result<Vec<crate::Value>> {
        let arg_accessors: Vec<AggregateArgAccessor> = aggr_exprs
            .iter()
            .map(|expr| AggregateArgAccessor::for_aggregate(expr, input_schema))
            .collect::<Result<Vec<_>>>()?;

        // Initialize accumulators for each aggregate expression
        let mut accumulators = Self::new_streaming_accumulators(aggr_exprs);

        // Process input tuples one at a time
        while let Some(tuple) = input.next()? {
            if let Some(ref ctx) = timeout_ctx {
                ctx.check_timeout()?;
            }

            // Update each accumulator
            for (i, accessor) in arg_accessors.iter().enumerate() {
                if let Some(acc) = accumulators.get_mut(i) {
                    Self::update_streaming_accumulator(acc, accessor, &tuple, evaluator)?;
                }
            }
        }

        // Finalize accumulators into result values
        accumulators.into_iter().map(|acc| acc.finalize()).collect()
    }

    /// Compute GROUP BY aggregates in one pass for non-DISTINCT streamable
    /// aggregates. Avoids storing every tuple inside each group.
    ///
    /// R3.2 note: this path is intentionally NOT parallelized. The large
    /// simple GROUP BY shapes (plain table scan + simple predicates, no
    /// HAVING/transaction/branch) are intercepted by the storage pushdowns
    /// (`try_aggregate_row_columns` / `aggregate_columnar_columns`), which do
    /// chunked rayon partial aggregation. What remains here is either small
    /// or would require materializing the pull-based operator input into a
    /// Vec, trading away this path's O(groups) memory contract. Revisit if
    /// profiling shows large HAVING/expression-keyed GROUP BYs are hot.
    fn streaming_grouped_aggregate(
        input: &mut Box<dyn PhysicalOperator>,
        group_by: &[crate::sql::LogicalExpr],
        aggr_exprs: &[crate::sql::LogicalExpr],
        evaluator: &crate::sql::Evaluator,
        input_schema: &Schema,
        timeout_ctx: &Option<TimeoutContext>,
    ) -> Result<Vec<Tuple>> {
        use crate::Value;
        use std::collections::HashMap;

        let arg_accessors: Vec<AggregateArgAccessor> = aggr_exprs
            .iter()
            .map(|expr| AggregateArgAccessor::for_aggregate(expr, input_schema))
            .collect::<Result<Vec<_>>>()?;
        let group_accessors: Vec<GroupByAccessor> = group_by
            .iter()
            .map(|expr| GroupByAccessor::for_group_expr(expr, input_schema))
            .collect::<Result<Vec<_>>>()?;

        let mut groups: HashMap<GroupKey, Vec<StreamingAccumulator>> = HashMap::new();
        while let Some(tuple) = input.next()? {
            if let Some(ref ctx) = timeout_ctx {
                ctx.check_timeout()?;
            }

            let key_values: Result<Vec<Value>> = group_accessors
                .iter()
                .map(|accessor| accessor.value(&tuple, evaluator))
                .collect();
            let accumulators = groups
                .entry(GroupKey(key_values?))
                .or_insert_with(|| Self::new_streaming_accumulators(aggr_exprs));

            for (acc, accessor) in accumulators.iter_mut().zip(&arg_accessors) {
                Self::update_streaming_accumulator(acc, accessor, &tuple, evaluator)?;
            }
        }

        let mut grouped: Vec<(GroupKey, Vec<StreamingAccumulator>)> = groups.into_iter().collect();
        grouped.sort_by(|(left, _), (right, _)| left.cmp(right));

        let mut output_tuples = Vec::with_capacity(grouped.len());
        for (group_key, accumulators) in grouped {
            if let Some(ref ctx) = timeout_ctx {
                ctx.check_timeout()?;
            }
            let mut output_values = group_key.0;
            let aggr_values: Result<Vec<Value>> =
                accumulators.into_iter().map(StreamingAccumulator::finalize).collect();
            output_values.append(&mut aggr_values?);
            output_tuples.push(Tuple::new(output_values));
        }
        Ok(output_tuples)
    }

    fn new_streaming_accumulators(aggr_exprs: &[crate::sql::LogicalExpr]) -> Vec<StreamingAccumulator> {
        use crate::sql::{AggregateFunction, LogicalExpr};

        aggr_exprs
            .iter()
            .map(|expr| {
                if let LogicalExpr::AggregateFunction { fun, .. } = expr {
                    match fun {
                        AggregateFunction::Count => StreamingAccumulator::Count(0),
                        AggregateFunction::Sum => StreamingAccumulator::Sum(SumState::Empty),
                        AggregateFunction::Avg => StreamingAccumulator::Avg { sum: 0.0, count: 0 },
                        AggregateFunction::Min => StreamingAccumulator::Min(None),
                        AggregateFunction::Max => StreamingAccumulator::Max(None),
                        AggregateFunction::AnyValue => StreamingAccumulator::AnyValue(None),
                        _ => StreamingAccumulator::Count(0), // unreachable due to all_streamable check
                    }
                } else {
                    StreamingAccumulator::Count(0) // unreachable
                }
            })
            .collect()
    }

    fn update_streaming_accumulator(
        acc: &mut StreamingAccumulator,
        accessor: &AggregateArgAccessor,
        tuple: &Tuple,
        evaluator: &crate::sql::Evaluator,
    ) -> Result<()> {
        use crate::Value;

        match accessor {
            AggregateArgAccessor::Wildcard => {
                let val = Value::Null; // sentinel — COUNT(*) counts all rows
                acc.update(&val, true)
            }
            AggregateArgAccessor::Column(index) => {
                let val = tuple.get(*index).ok_or_else(|| {
                    Error::query_execution(format!("Column index {} out of bounds in aggregate input tuple", index))
                })?;
                acc.update(val, false)
            }
            AggregateArgAccessor::Expr(expr) => {
                let val = evaluator.evaluate(expr, tuple)?;
                acc.update(&val, false)
            }
        }
    }

    /// Standard materialization path for GROUP BY queries
    fn materialized_aggregate(
        input: &mut Box<dyn PhysicalOperator>,
        group_by: &[crate::sql::LogicalExpr],
        aggr_exprs: &[crate::sql::LogicalExpr],
        evaluator: &crate::sql::Evaluator,
        timeout_ctx: &Option<TimeoutContext>,
    ) -> Result<Vec<Tuple>> {
        use crate::Value;
        use std::collections::HashMap;

        // Collect all input tuples
        let mut tuples = Vec::new();
        while let Some(tuple) = input.next()? {
            if let Some(ref ctx) = timeout_ctx {
                ctx.check_timeout()?;
            }
            tuples.push(tuple);
        }

        // Group tuples
        let mut groups: HashMap<GroupKey, Vec<Tuple>> = HashMap::new();
        if group_by.is_empty() {
            let key = GroupKey(vec![]);
            groups.insert(key, tuples);
        } else {
            let group_accessors: Vec<GroupByAccessor> = group_by
                .iter()
                .map(|expr| GroupByAccessor::for_group_expr(expr, evaluator.schema().as_ref()))
                .collect::<Result<Vec<_>>>()?;
            for tuple in tuples {
                let key: Result<Vec<Value>> = group_accessors
                    .iter()
                    .map(|accessor| accessor.value(&tuple, evaluator))
                    .collect();
                let key = GroupKey(key?);
                groups.entry(key).or_insert_with(Vec::new).push(tuple);
            }
        }

        // Compute aggregates for each group
        let mut grouped: Vec<(GroupKey, Vec<Tuple>)> = groups.into_iter().collect();
        grouped.sort_by(|(left, _), (right, _)| left.cmp(right));

        let mut output_tuples = Vec::with_capacity(grouped.len());
        for (group_key, group_tuples) in grouped {
            if let Some(ref ctx) = timeout_ctx {
                ctx.check_timeout()?;
            }
            let aggr_values: Result<Vec<Value>> = aggr_exprs
                .iter()
                .map(|expr| Self::evaluate_aggregate(expr, &group_tuples, evaluator))
                .collect();
            let mut aggr_values = aggr_values?;
            let mut output_values = group_key.0;
            output_values.append(&mut aggr_values);
            output_tuples.push(Tuple::new(output_values));
        }

        Ok(output_tuples)
    }
}

enum GroupByAccessor {
    Column(usize),
    Expr(crate::sql::LogicalExpr),
}

impl GroupByAccessor {
    fn for_group_expr(expr: &crate::sql::LogicalExpr, schema: &Schema) -> Result<Self> {
        use crate::sql::LogicalExpr;

        match expr {
            LogicalExpr::Column { table, name } => {
                let index = schema
                    .get_qualified_column_index(table.as_deref(), name)
                    .ok_or_else(|| {
                        Error::query_execution(format!(
                            "Column '{}' not found in GROUP BY input schema",
                            if let Some(t) = table {
                                format!("{}.{}", t, name)
                            } else {
                                name.clone()
                            }
                        ))
                    })?;
                Ok(Self::Column(index))
            }
            _ => Ok(Self::Expr(expr.clone())),
        }
    }

    fn value(&self, tuple: &Tuple, evaluator: &crate::sql::Evaluator) -> Result<crate::Value> {
        match self {
            Self::Column(index) => tuple
                .get(*index)
                .cloned()
                .ok_or_else(|| Error::query_execution(format!("Column index {} out of bounds in GROUP BY", index))),
            Self::Expr(expr) => evaluator.evaluate(expr, tuple),
        }
    }
}

enum AggregateArgAccessor {
    Wildcard,
    Column(usize),
    Expr(crate::sql::LogicalExpr),
}

impl AggregateArgAccessor {
    fn validate_argument(argument: crate::sql::LogicalExpr, schema: &Schema) -> Result<crate::sql::LogicalExpr> {
        use crate::sql::LogicalExpr;
        let mut failure = None;
        let argument = crate::sql::evaluator::map_column_refs(argument, &mut |table, name| {
            if failure.is_none() && schema.get_qualified_column_index(table.as_deref(), &name).is_none() {
                failure = Some(Error::query_execution(format!(
                    "Column '{}' not found in aggregate input schema",
                    table
                        .as_ref()
                        .map_or_else(|| name.clone(), |table| format!("{table}.{name}"))
                )));
            }
            LogicalExpr::Column { table, name }
        });
        failure.map_or(Ok(argument), Err)
    }

    fn validate_arguments(expressions: &[crate::sql::LogicalExpr], schema: &Schema) -> Result<()> {
        use crate::sql::LogicalExpr;
        for expression in expressions {
            let LogicalExpr::AggregateFunction { args, .. } = expression else {
                return Err(Error::query_execution("Expected aggregate function expression"));
            };
            for argument in args {
                Self::validate_argument(argument.clone(), schema)?;
            }
        }
        Ok(())
    }

    fn for_aggregate(expr: &crate::sql::LogicalExpr, schema: &Schema) -> Result<Self> {
        use crate::sql::LogicalExpr;

        let LogicalExpr::AggregateFunction { args, .. } = expr else {
            return Err(Error::query_execution("Expected aggregate function expression"));
        };
        let arg_expr = args
            .first()
            .ok_or_else(|| Error::query_execution("Aggregate function has no arguments"))?;

        match arg_expr {
            LogicalExpr::Wildcard => Ok(Self::Wildcard),
            LogicalExpr::Column { table, name } => {
                let index = schema
                    .get_qualified_column_index(table.as_deref(), name)
                    .ok_or_else(|| {
                        Error::query_execution(format!(
                            "Column '{}' not found in aggregate input schema",
                            if let Some(t) = table {
                                format!("{}.{}", t, name)
                            } else {
                                name.clone()
                            }
                        ))
                    })?;
                Ok(Self::Column(index))
            }
            _ => Ok(Self::Expr(Self::validate_argument(arg_expr.clone(), schema)?)),
        }
    }
}

/// Running sum state that preserves type (integer vs decimal)
enum SumState {
    Empty,
    Int(i64),
    Decimal(rust_decimal::Decimal),
    /// A NaN/±Infinity numeric operand was seen; PG makes the whole SUM
    /// special and finite operands no longer change it.
    Special(crate::sql::numeric_special::Special),
}

/// Streaming accumulator for single-pass aggregation
enum StreamingAccumulator {
    Count(i64),
    Sum(SumState),
    Avg { sum: f64, count: u64 },
    Min(Option<crate::Value>),
    Max(Option<crate::Value>),
    AnyValue(Option<crate::Value>),
}

impl StreamingAccumulator {
    fn update(&mut self, val: &crate::Value, is_wildcard: bool) -> Result<()> {
        use crate::Value;
        match self {
            Self::Count(ref mut c) => {
                // COUNT(*) counts all rows; COUNT(expr) skips NULLs
                if is_wildcard || !matches!(val, Value::Null) {
                    *c += 1;
                }
            }
            Self::Sum(ref mut state) => {
                if matches!(val, Value::Null) {
                    return Ok(());
                }
                // A `SumState::Special` (a NaN/±Infinity was already seen) is
                // never changed by a further finite operand — the `Special`
                // arms below are the no-op that encodes that.
                match val {
                    Value::Int2(i) => match state {
                        SumState::Empty => *state = SumState::Int(*i as i64),
                        SumState::Int(s) => *s += *i as i64,
                        SumState::Decimal(s) => *s += rust_decimal::Decimal::from(*i),
                        SumState::Special(_) => {}
                    },
                    Value::Int4(i) => match state {
                        SumState::Empty => *state = SumState::Int(*i as i64),
                        SumState::Int(s) => *s += *i as i64,
                        SumState::Decimal(s) => *s += rust_decimal::Decimal::from(*i),
                        SumState::Special(_) => {}
                    },
                    Value::Int8(i) => match state {
                        SumState::Empty => *state = SumState::Int(*i),
                        SumState::Int(s) => *s += *i,
                        SumState::Decimal(s) => *s += rust_decimal::Decimal::from(*i),
                        SumState::Special(_) => {}
                    },
                    Value::Float4(f) => {
                        let dec = rust_decimal::Decimal::try_from(*f as f64).unwrap_or_default();
                        match state {
                            SumState::Empty => *state = SumState::Decimal(dec),
                            SumState::Int(s) => *state = SumState::Decimal(rust_decimal::Decimal::from(*s) + dec),
                            SumState::Decimal(s) => *s += dec,
                            SumState::Special(_) => {}
                        }
                    }
                    Value::Float8(f) => {
                        let dec = rust_decimal::Decimal::try_from(*f).unwrap_or_default();
                        match state {
                            SumState::Empty => *state = SumState::Decimal(dec),
                            SumState::Int(s) => *state = SumState::Decimal(rust_decimal::Decimal::from(*s) + dec),
                            SumState::Decimal(s) => *s += dec,
                            SumState::Special(_) => {}
                        }
                    }
                    Value::Numeric(n) => {
                        if let Some(sp) = crate::sql::numeric_special::special_of(n) {
                            // NaN/±Infinity: fold into (and switch to) the special state.
                            let cur = if let SumState::Special(c) = state {
                                Some(*c)
                            } else {
                                None
                            };
                            *state = SumState::Special(crate::sql::numeric_special::combine_sum(cur, sp));
                        } else {
                            let dec = n.parse::<rust_decimal::Decimal>().unwrap_or_default();
                            match state {
                                SumState::Empty => *state = SumState::Decimal(dec),
                                SumState::Int(s) => *state = SumState::Decimal(rust_decimal::Decimal::from(*s) + dec),
                                SumState::Decimal(s) => *s += dec,
                                SumState::Special(_) => {}
                            }
                        }
                    }
                    _ => return Err(Error::query_execution("SUM requires numeric values")),
                }
            }
            Self::Avg {
                ref mut sum,
                ref mut count,
            } => {
                if matches!(val, Value::Null) {
                    return Ok(());
                }
                match val {
                    Value::Int2(i) => {
                        *sum += *i as f64;
                        *count += 1;
                    }
                    Value::Int4(i) => {
                        *sum += *i as f64;
                        *count += 1;
                    }
                    Value::Int8(i) => {
                        *sum += *i as f64;
                        *count += 1;
                    }
                    Value::Float4(f) => {
                        *sum += *f as f64;
                        *count += 1;
                    }
                    Value::Float8(f) => {
                        *sum += *f;
                        *count += 1;
                    }
                    Value::Numeric(n) => {
                        if let Ok(f) = n.parse::<f64>() {
                            *sum += f;
                            *count += 1;
                        }
                    }
                    _ => return Err(Error::query_execution("AVG requires numeric values")),
                }
            }
            Self::Min(ref mut current) => {
                if matches!(val, Value::Null) {
                    return Ok(());
                }
                match current {
                    None => *current = Some(val.clone()),
                    Some(c) => {
                        if compare_values(val, c) == std::cmp::Ordering::Less {
                            *current = Some(val.clone());
                        }
                    }
                }
            }
            Self::Max(ref mut current) => {
                if matches!(val, Value::Null) {
                    return Ok(());
                }
                match current {
                    None => *current = Some(val.clone()),
                    Some(c) => {
                        if compare_values(val, c) == std::cmp::Ordering::Greater {
                            *current = Some(val.clone());
                        }
                    }
                }
            }
            Self::AnyValue(ref mut current) => {
                if current.is_none() && !matches!(val, Value::Null) {
                    *current = Some(val.clone());
                }
            }
        }
        Ok(())
    }

    fn finalize(self) -> Result<crate::Value> {
        use crate::Value;
        match self {
            Self::Count(c) => Ok(Value::Int8(c)),
            Self::Sum(state) => match state {
                SumState::Empty => Ok(Value::Null),
                SumState::Int(s) => Ok(Value::Int8(s)),
                SumState::Decimal(s) => Ok(Value::Numeric(format!("{s}"))),
                SumState::Special(sp) => Ok(sp.to_value()),
            },
            Self::Avg { sum, count } => {
                if count == 0 {
                    Ok(Value::Null)
                } else {
                    Ok(Value::Float8(sum / count as f64))
                }
            }
            // SQL standard: MIN/MAX/ANY_VALUE on empty set returns NULL
            Self::Min(v) | Self::Max(v) | Self::AnyValue(v) => Ok(v.unwrap_or(Value::Null)),
        }
    }
}

impl PhysicalOperator for AggregateOperator {
    fn next(&mut self) -> Result<Option<Tuple>> {
        if self.current_index >= self.output_tuples.len() {
            return Ok(None);
        }

        let tuple = self
            .output_tuples
            .get(self.current_index)
            .cloned()
            .ok_or_else(|| Error::query_execution("Aggregate index out of bounds"))?;
        self.current_index += 1;
        Ok(Some(tuple))
    }

    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }
}

/// Sort operator
///
/// Sorts tuples based on sort expressions.
/// Note: This is a blocking operator that materializes all input.
pub struct SortOperator {
    sorted_tuples: Vec<Tuple>,
    current_index: usize,
    schema: Arc<Schema>,
    timeout_ctx: Option<TimeoutContext>,
}

impl SortOperator {
    pub fn new(
        mut input: Box<dyn PhysicalOperator>,
        exprs: Vec<crate::sql::LogicalExpr>,
        asc: Vec<bool>,
        parameters: Vec<crate::Value>,
        timeout_ctx: Option<TimeoutContext>,
    ) -> Result<Self> {
        let schema = input.schema();
        // Parameters must reach the sort-key evaluator: an `ORDER BY <expr>`
        // key can reference a bound parameter (e.g. `ORDER BY embedding <=> $1`).
        // Without them the key evaluates to an error for every row and the sort
        // becomes a no-op — silently unsorted output. See NANO-DEFICIENCIES A17.
        let evaluator = crate::sql::Evaluator::with_parameters(schema.clone(), parameters);
        // R3.5 item 1: resolve sort-key column refs to positional indices once
        // instead of a per-comparison linear schema scan.
        let exprs: Vec<crate::sql::LogicalExpr> = exprs.into_iter().map(|e| evaluator.bind(e)).collect();
        let sort_collations: Vec<Option<crate::sql::collation::CollationSpec>> = exprs
            .iter()
            .map(|e| {
                crate::sql::collation::extract_explicit_collation(e)
                    .map(crate::sql::collation::resolve_collation_spec)
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;

        // R3.5 item 2: decorate-sort-undecorate. Evaluate each sort key ONCE
        // per row during materialization (like TopKOperator) instead of
        // O(N log N) times inside the comparator, and SURFACE evaluation
        // errors instead of silently skipping the comparison — the old
        // `continue`-on-error produced silently mis-sorted output.
        let mut decorated: Vec<(Vec<crate::Value>, Tuple)> = Vec::new();
        while let Some(tuple) = input.next()? {
            // Check timeout during materialization (blocking operation)
            if let Some(ref ctx) = timeout_ctx {
                ctx.check_timeout()?;
            }
            let mut key = Vec::with_capacity(exprs.len());
            let mut skip_null_knn_row = false;
            for expr in &exprs {
                let val = evaluator.evaluate(expr, &tuple)?;
                if matches!(val, crate::Value::Null)
                    && matches!(
                        expr,
                        crate::sql::LogicalExpr::BinaryExpr {
                            op: crate::sql::BinaryOperator::VectorCosineDistance
                                | crate::sql::BinaryOperator::VectorL2Distance
                                | crate::sql::BinaryOperator::VectorInnerProduct,
                            ..
                        }
                    )
                {
                    skip_null_knn_row = true;
                    break;
                }
                key.push(val);
            }
            if skip_null_knn_row {
                continue;
            }
            decorated.push((key, tuple));
        }

        // Sort by the precomputed keys. `sort_by` is stable, so rows with
        // equal keys keep their input order exactly as before.
        decorated.sort_by(|(key_a, _), (key_b, _)| {
            use std::cmp::Ordering;
            for (i, (val_a, val_b)) in key_a.iter().zip(key_b.iter()).enumerate() {
                let cmp = match (sort_collations.get(i).and_then(|c| c.as_ref()), val_a, val_b) {
                    (Some(spec), crate::Value::String(sa), crate::Value::String(sb)) => {
                        crate::sql::collation::cmp_with_spec(sa, sb, spec)
                    }
                    _ => compare_values(val_a, val_b),
                };

                // Apply ascending/descending
                let cmp = if asc.get(i).copied().unwrap_or(true) {
                    cmp
                } else {
                    cmp.reverse()
                };

                if cmp != Ordering::Equal {
                    return cmp;
                }
            }
            Ordering::Equal
        });

        let tuples: Vec<Tuple> = decorated.into_iter().map(|(_, tuple)| tuple).collect();

        Ok(Self {
            sorted_tuples: tuples,
            current_index: 0,
            schema,
            timeout_ctx,
        })
    }

    /// Set timeout context (no-op since timeout is set during construction)
    ///
    /// Note: This method exists for API consistency but does nothing since
    /// SortOperator materializes data during `new()`, so timeout must
    /// be passed to the constructor.
    pub fn with_timeout(self, _timeout_ctx: Option<TimeoutContext>) -> Self {
        // Timeout already set during construction, ignore this call
        self
    }
}

impl PhysicalOperator for SortOperator {
    fn next(&mut self) -> Result<Option<Tuple>> {
        if self.current_index >= self.sorted_tuples.len() {
            return Ok(None);
        }

        let tuple = self
            .sorted_tuples
            .get(self.current_index)
            .cloned()
            .ok_or_else(|| Error::query_execution("Sort index out of bounds"))?;
        self.current_index += 1;
        Ok(Some(tuple))
    }

    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }
}
