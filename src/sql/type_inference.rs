//! Type inference for SQL expressions
//!
//! This module provides type inference capabilities for logical expressions,
//! enabling the query executor to determine correct column types at compile time
//! rather than defaulting everything to Text.

use super::{AggregateFunction, BinaryOperator, LogicalExpr, UnaryOperator};
use crate::{Column, DataType, Error, Result, Schema};

/// Type inference trait for logical expressions
pub trait TypeInference {
    /// Infer the data type of this expression given a schema context
    ///
    /// # Arguments
    ///
    /// * `schema` - The input schema providing column type information
    ///
    /// # Returns
    ///
    /// The inferred data type or an error if type cannot be determined
    fn infer_type(&self, schema: &Schema) -> Result<DataType>;

    /// Infer nullability of this expression
    ///
    /// # Arguments
    ///
    /// * `schema` - The input schema providing column nullability information
    ///
    /// # Returns
    ///
    /// True if the expression can produce NULL values, false otherwise
    fn infer_nullable(&self, schema: &Schema) -> bool;

    /// Create a Column definition from this expression
    ///
    /// Infers both type and nullability to create a complete column definition.
    ///
    /// # Arguments
    ///
    /// * `name` - The column name (or alias)
    /// * `schema` - The input schema providing type information
    ///
    /// # Returns
    ///
    /// A Column definition with inferred type and nullability
    fn to_column(&self, name: String, schema: &Schema) -> Column;
}

impl TypeInference for LogicalExpr {
    // SAFETY: All args[0] accesses are guarded by args.is_empty() checks.
    #[allow(clippy::indexing_slicing)]
    fn infer_type(&self, schema: &Schema) -> Result<DataType> {
        crate::stack_guard::check()?;
        thread_local! {
            static INFER_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        }
        struct InferDepthGuard;
        impl Drop for InferDepthGuard {
            fn drop(&mut self) {
                INFER_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
            }
        }
        let depth = INFER_DEPTH.with(|d| {
            let next = d.get().saturating_add(1);
            d.set(next);
            next
        });
        let _guard = InferDepthGuard;
        if depth > super::parser::MAX_EXPR_DEPTH + 16 {
            return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
        }
        match self {
            // Column reference: look up in schema
            LogicalExpr::Column { name, .. } => schema
                .get_column(name)
                .map(|col| col.data_type.clone())
                .ok_or_else(|| Error::type_conversion(format!("Column '{}' not found in schema", name))),

            // Pre-bound column reference (R3.5): positional lookup
            LogicalExpr::BoundColumn { index, name, .. } => schema
                .get_column_at(*index)
                .map(|col| col.data_type.clone())
                .ok_or_else(|| Error::type_conversion(format!("Column '{}' not found in schema", name))),

            // Literal: get type from value
            LogicalExpr::Literal(value) => Ok(value.data_type()),

            // Binary expression: apply type coercion rules
            LogicalExpr::BinaryExpr { left, op, right } => {
                // GitHub #52: a comparison, logical or pattern operator is
                // boolean whatever its operands are, so an operand that cannot
                // be typed yet (a bound parameter, `data = $1`) must not turn
                // the result into the `text` fallback.
                if operator_is_boolean(op) {
                    return Ok(DataType::Boolean);
                }
                let left_type = left.infer_type(schema)?;
                let right_type = right.infer_type(schema)?;
                coerce_binary_types(left_type, right_type, op)
            }

            // Unary expression: preserve operand type (with exceptions)
            LogicalExpr::UnaryExpr { op, expr } => match op {
                UnaryOperator::Not => Ok(DataType::Boolean),
                UnaryOperator::Minus | UnaryOperator::Plus => expr.infer_type(schema),
            },

            // Aggregate function: determine result type based on function
            LogicalExpr::AggregateFunction { fun, args, .. } => {
                match fun {
                    AggregateFunction::Count => Ok(DataType::Int8),
                    AggregateFunction::Sum => {
                        if args.is_empty() {
                            return Err(Error::type_conversion("SUM requires at least one argument"));
                        }
                        // Integer sums widen INT2/INT4 -> INT8 (matches PG & Nano's executor);
                        // Int8, Float4, Float8, Numeric, etc. keep their input type.
                        match args[0].infer_type(schema)? {
                            DataType::Int2 | DataType::Int4 => Ok(DataType::Int8),
                            other => Ok(other),
                        }
                    }
                    AggregateFunction::Avg => {
                        // AVG always returns Float8
                        Ok(DataType::Float8)
                    }
                    AggregateFunction::Min | AggregateFunction::Max | AggregateFunction::AnyValue => {
                        if args.is_empty() {
                            return Err(Error::type_conversion(format!(
                                "{:?} requires at least one argument",
                                fun
                            )));
                        }
                        // Preserve input type for MIN/MAX/ANY_VALUE
                        args[0].infer_type(schema)
                    }
                    AggregateFunction::JsonAgg => {
                        // JSON_AGG always returns Jsonb
                        Ok(DataType::Jsonb)
                    }
                    AggregateFunction::ArrayAgg => {
                        // ARRAY_AGG returns an array of the input type
                        if args.is_empty() {
                            return Ok(DataType::Array(Box::new(DataType::Text)));
                        }
                        let elem_type = args[0].infer_type(schema)?;
                        Ok(DataType::Array(Box::new(elem_type)))
                    }
                    AggregateFunction::StringAgg { .. } => {
                        // STRING_AGG always returns Text
                        Ok(DataType::Text)
                    }
                }
            }

            // Scalar function: need function registry for proper typing
            // For now, use conservative Text default
            LogicalExpr::ScalarFunction { fun, args } => {
                match fun.to_lowercase().as_str() {
                    "length" | "char_length" | "character_length" => Ok(DataType::Int8),
                    "upper" | "lower" => Ok(
                        infer_pg_scalar_fn_type(fun.to_lowercase().as_str(), args, schema).unwrap_or(DataType::Text)
                    ),
                    "trim" | "ltrim" | "rtrim" => Ok(DataType::Text),
                    "substring" | "substr" => Ok(DataType::Text),
                    "concat" => Ok(DataType::Text),
                    "abs" => {
                        if args.is_empty() {
                            Ok(DataType::Float8)
                        } else {
                            args[0].infer_type(schema)
                        }
                    }
                    // GH#23 (candidate 3): these keep the ARGUMENT's variant at
                    // runtime (`Evaluator::func_round` / `func_floor` /
                    // `func_ceil`: Int → Int, Numeric → Numeric, Float → Float),
                    // so the inferred type must be the first argument's — a
                    // hard-coded `Float8` advertised `round(price, 2)` over a
                    // NUMERIC column as 701 and a money value lost decimal
                    // fidelity in a typed client. An un-inferable or
                    // non-numeric argument keeps the historical `Float8`.
                    "round" | "floor" | "ceil" | "ceiling" => Ok(rounding_result_type(
                        fun,
                        args.first().and_then(|a| a.infer_type(schema).ok()),
                    )),
                    // sprinter 6dc0cc115db9 / f4f5d450e816: declared types for the
                    // two session scalars. The EXTENDED protocol's Describe runs
                    // BEFORE any row exists, so it cannot fall back to the
                    // simple path's value sniff (`result_schema_for_rows`) — an
                    // undeclared function is advertised as `text` and a typed
                    // client (`row.get::<i64>`) then fails on a perfectly good
                    // answer. PostgreSQL's own return types: `lastval()` bigint,
                    // `pg_backend_pid()` integer.
                    "lastval" | "pg_catalog.lastval" => Ok(DataType::Int8),
                    // sprinter 7903b7111cb4: the same reasoning covers the other
                    // three sequence scalars, which were left undeclared when
                    // `lastval` was added. PostgreSQL returns bigint from all of
                    // `nextval`, `currval` and `setval`, and leaving them out
                    // meant the extended protocol advertised `text` (OID 25)
                    // while the value arrived as an INT8 — a binary-format client
                    // then failed with 22P03 on a correct answer.
                    "nextval" | "pg_catalog.nextval" => Ok(DataType::Int8),
                    "currval" | "pg_catalog.currval" => Ok(DataType::Int8),
                    "setval" | "pg_catalog.setval" => Ok(DataType::Int8),
                    "pg_backend_pid" | "pg_catalog.pg_backend_pid" => Ok(DataType::Int4),
                    "hdb_shard_slot"
                    | "pg_catalog.hdb_shard_slot"
                    | "hdb_shard_slot_for"
                    | "pg_catalog.hdb_shard_slot_for" => Ok(DataType::Int4),
                    "hdb_shard_key_bytes"
                    | "pg_catalog.hdb_shard_key_bytes"
                    | "hdb_shard_key_bytes_for"
                    | "pg_catalog.hdb_shard_key_bytes_for" => Ok(DataType::Bytea),
                    "hdb_wait_for_position" | "pg_catalog.hdb_wait_for_position" => Ok(DataType::Boolean),
                    "hdb_shard_visible" | "pg_catalog.hdb_shard_visible" => Ok(DataType::Boolean),
                    "hdb_table_digest" | "pg_catalog.hdb_table_digest" => Ok(DataType::Text),
                    "hdb_reference_expect" | "pg_catalog.hdb_reference_expect" => Ok(DataType::Boolean),
                    // Spec P1.3: the standby probes. PostgreSQL types the LSN
                    // functions `pg_lsn`; this server answers their `HI/LO`
                    // text, so `text` is the honest declaration.
                    "pg_is_in_recovery" | "pg_catalog.pg_is_in_recovery" | "heliosdb_require_ready" => {
                        Ok(DataType::Boolean)
                    }
                    // Spec P5.2 §2: PostgreSQL's `boolean`; the extended
                    // protocol's Describe advertises it, the session answers it.
                    "pg_promote"
                    | "pg_catalog.pg_promote"
                    | "pg_cancel_backend"
                    | "pg_catalog.pg_cancel_backend"
                    | "pg_terminate_backend"
                    | "pg_catalog.pg_terminate_backend"
                    | "hdb_audit_verify" => Ok(DataType::Boolean),
                    "pg_blocking_pids" | "pg_catalog.pg_blocking_pids" => Ok(DataType::Array(Box::new(DataType::Int4))),
                    "pg_sleep" | "pg_catalog.pg_sleep" => Ok(DataType::Text),
                    // v01.10: `x op ANY / ALL (array)`.
                    "__hdb_quantified" => Ok(DataType::Boolean),
                    // v01.7: `LIKE … ESCAPE`.
                    "like_escape" | "similar_to_escape" => Ok(DataType::Boolean),
                    // GitHub #52: PostgreSQL declares these `boolean`. Typed by
                    // name, never by their arguments, so `pg_try_advisory_lock($1)`
                    // is described as boolean (OID 16) at Parse as it is with a
                    // literal key.
                    "pg_try_advisory_lock"
                    | "pg_catalog.pg_try_advisory_lock"
                    | "pg_try_advisory_xact_lock"
                    | "pg_catalog.pg_try_advisory_xact_lock"
                    | "pg_advisory_unlock"
                    | "pg_catalog.pg_advisory_unlock" => Ok(DataType::Boolean),
                    "pg_current_wal_lsn"
                    | "pg_catalog.pg_current_wal_lsn"
                    | "pg_current_wal_insert_lsn"
                    | "pg_current_wal_flush_lsn"
                    | "pg_last_wal_replay_lsn"
                    | "pg_catalog.pg_last_wal_replay_lsn"
                    | "pg_last_wal_receive_lsn" => Ok(DataType::Text),
                    "now" | "current_timestamp" | "to_timestamp" | "pg_catalog.to_timestamp" => Ok(DataType::Timestamp),
                    "current_date" | "to_date" | "pg_catalog.to_date" => Ok(DataType::Date),
                    "current_time" => Ok(DataType::Time),
                    "to_char" | "pg_catalog.to_char" => Ok(DataType::Text),
                    "to_number" | "pg_catalog.to_number" => Ok(DataType::Numeric),

                    // Phase 1: New JSON/JSONB functions
                    "jsonb_build_object" | "json_build_object" => Ok(DataType::Jsonb),
                    "jsonb_build_array" | "json_build_array" => Ok(DataType::Jsonb),
                    "jsonb_set" | "json_set" => Ok(DataType::Jsonb),
                    "jsonb_concat" => Ok(DataType::Jsonb),
                    "jsonb_delete" => Ok(DataType::Jsonb),
                    "jsonb_extract_path" | "json_extract_path" => Ok(DataType::Jsonb),
                    "jsonb_extract_path_text" | "json_extract_path_text" => Ok(DataType::Text),
                    "jsonb_array_elements" => Ok(DataType::Jsonb),
                    "jsonb_array_elements_text" => Ok(DataType::Array(Box::new(DataType::Text))),
                    "jsonb_each" => Ok(DataType::Array(Box::new(DataType::Text))),
                    "jsonb_each_text" => Ok(DataType::Array(Box::new(DataType::Text))),
                    "jsonb_object_keys" => Ok(DataType::Array(Box::new(DataType::Text))),
                    "jsonb_array_length" => Ok(DataType::Int4),
                    "jsonb_typeof" => Ok(DataType::Text),
                    "jsonb_path_query"
                    | "pg_catalog.jsonb_path_query"
                    | "jsonb_path_query_first"
                    | "pg_catalog.jsonb_path_query_first" => Ok(DataType::Jsonb),
                    "jsonb_path_query_array" | "pg_catalog.jsonb_path_query_array" => {
                        Ok(DataType::Array(Box::new(DataType::Jsonb)))
                    }
                    "jsonb_path_exists"
                    | "pg_catalog.jsonb_path_exists"
                    | "jsonb_path_match"
                    | "pg_catalog.jsonb_path_match" => Ok(DataType::Boolean),

                    // HDB-002: the FTS constructors have their own declared
                    // types now. They used to fall into the conservative
                    // `Text` default below, so `SELECT to_tsvector(body)` was
                    // advertised on the wire as OID 25 even though the value
                    // is a token array. `@@` still infers Boolean (see
                    // `BinaryOperator::TsMatch`).
                    "to_tsvector" | "pg_catalog.to_tsvector" | "setweight" | "pg_catalog.setweight" => {
                        Ok(DataType::TsVector)
                    }
                    "to_tsquery"
                    | "plainto_tsquery"
                    | "phraseto_tsquery"
                    | "websearch_to_tsquery"
                    | "pg_catalog.to_tsquery"
                    | "pg_catalog.plainto_tsquery"
                    | "pg_catalog.phraseto_tsquery"
                    | "pg_catalog.websearch_to_tsquery" => Ok(DataType::TsQuery),
                    "ts_rank" | "ts_rank_cd" | "pg_catalog.ts_rank" | "pg_catalog.ts_rank_cd" | "julianday" => {
                        Ok(DataType::Float8)
                    }
                    "strftime" => Ok(DataType::Text),
                    "cbrt" => Ok(DataType::Float8),
                    "__pg_is_json" => Ok(DataType::Boolean),
                    "__mysql_div" => {
                        let left_ty = args.first().and_then(|a| a.infer_type(schema).ok());
                        let right_ty = args.get(1).and_then(|a| a.infer_type(schema).ok());
                        match (left_ty, right_ty) {
                            (Some(DataType::Interval), _) => Ok(DataType::Interval),
                            (Some(DataType::Float4 | DataType::Float8), _)
                            | (_, Some(DataType::Float4 | DataType::Float8)) => Ok(DataType::Float8),
                            _ => Ok(DataType::Numeric),
                        }
                    }
                    "__mysql_int_div" => Ok(DataType::Int8),
                    "__pg_overlay" => Ok(DataType::Text),
                    "__pg_collate" | "__pg_domain_enforce" => {
                        args.first().map_or(Ok(DataType::Text), |a| a.infer_type(schema))
                    }
                    "__pg_unary_op" => args.get(1).map_or(Ok(DataType::Int8), |a| a.infer_type(schema)),
                    "__pg_at_time_zone" => match args.first().and_then(|a| a.infer_type(schema).ok()) {
                        Some(DataType::Timestamptz) => Ok(DataType::Timestamp),
                        _ => Ok(DataType::Timestamptz),
                    },
                    "__pg_op" => {
                        let op_name = match args.first() {
                            Some(LogicalExpr::Literal(crate::Value::String(s))) => s.as_str(),
                            _ => "",
                        };
                        let lhs_ty = args.get(1).and_then(|a| a.infer_type(schema).ok());
                        match op_name {
                            "^@" | "-|-" | "&<" | "&>" | "<<=" | ">>=" | "@?" | "<<|" | ">>|" | "|>>" | "<^" | ">^"
                            | "&<|" | "|>&" => Ok(DataType::Boolean),
                            "#-" | "?-" => Ok(DataType::Jsonb),
                            "@-@" => Ok(DataType::Float8),
                            "##" => Ok(DataType::Point),
                            "&&" => Ok(DataType::Boolean),
                            "<<" | ">>" => {
                                if lhs_ty.as_ref().is_some_and(DataType::is_pg_scalar_type) {
                                    Ok(DataType::Boolean)
                                } else {
                                    Ok(lhs_ty.unwrap_or(DataType::Int8))
                                }
                            }
                            "&" | "|" | "#" => Ok(lhs_ty.unwrap_or(DataType::Int8)),
                            _ => Ok(DataType::Text),
                        }
                    }
                    "date_bin" | "pg_catalog.date_bin" => match args.get(1).and_then(|a| a.infer_type(schema).ok()) {
                        Some(DataType::Timestamp) => Ok(DataType::Timestamp),
                        _ => Ok(DataType::Timestamptz),
                    },
                    name if name.starts_with("__extract_") => {
                        let field = &name["__extract_".len()..];
                        match field {
                            "epoch" | "millisecond" | "milliseconds" | "microsecond" | "microseconds" => {
                                Ok(DataType::Float8)
                            }
                            _ => Ok(DataType::Int4),
                        }
                    }
                    name if crate::sql::partition_transform::is_stored_name(name) => {
                        crate::sql::partition_transform::KeyTransform::of_call(name, args, schema)
                            .map(|transform| transform.key_type())
                            .ok_or_else(|| {
                                crate::Error::query_execution(format!("function {name} exists only in a partition key"))
                            })
                    }
                    "year" | "month" | "day" | "dayofmonth" | "to_days" => Ok(DataType::Int4),
                    "array_sort"
                    | "pg_catalog.array_sort"
                    | "array_reverse"
                    | "pg_catalog.array_reverse"
                    | "array_shuffle"
                    | "pg_catalog.array_shuffle"
                    | "array_sample"
                    | "pg_catalog.array_sample" => Ok(infer_array_polymorphic_type(args, schema)),
                    name if infer_pg_scalar_fn_type(name, args, schema).is_some() => {
                        Ok(infer_pg_scalar_fn_type(name, args, schema).unwrap_or(DataType::Text))
                    }
                    name if crate::sql::json_sql_std::infer_json_std_return_type(name).is_some() => {
                        Ok(crate::sql::json_sql_std::infer_json_std_return_type(name).unwrap_or(DataType::Text))
                    }
                    name if crate::sql::pg_compat_funcs::infer_pg_compat_return_type(name).is_some() => {
                        Ok(crate::sql::pg_compat_funcs::infer_pg_compat_return_type(name).unwrap_or(DataType::Text))
                    }

                    _ => {
                        let arg_types: Vec<Option<DataType>> = args.iter().map(|a| a.infer_type(schema).ok()).collect();
                        Ok(
                            crate::sql::procedural::srf::user_scalar_function_return_type_for_args(fun, &arg_types)
                                .unwrap_or(DataType::Text),
                        )
                    }
                }
            }

            // CASE expression: infer from THEN/ELSE branches
            LogicalExpr::Case {
                when_then, else_result, ..
            } => {
                // Try to infer from first THEN branch
                if let Some((_, then_expr)) = when_then.first() {
                    return then_expr.infer_type(schema);
                }
                // Otherwise try ELSE branch
                if let Some(else_expr) = else_result {
                    return else_expr.infer_type(schema);
                }
                // Conservative fallback
                Ok(DataType::Text)
            }

            // CAST expression: use target type
            LogicalExpr::Cast { data_type, .. } => Ok(data_type.clone()),

            // IS NULL / IS NOT NULL: always boolean
            LogicalExpr::IsNull { .. } => Ok(DataType::Boolean),

            // BETWEEN: always boolean
            LogicalExpr::Between { .. } => Ok(DataType::Boolean),

            // IN list: always boolean
            LogicalExpr::InList { .. } => Ok(DataType::Boolean),

            // IN set (HashSet-based): always boolean
            LogicalExpr::InSet { .. } => Ok(DataType::Boolean),

            // IN subquery: always returns boolean
            LogicalExpr::InSubquery { .. } => Ok(DataType::Boolean),

            // Scalar subquery: type is the first column of the subplan
            LogicalExpr::ScalarSubquery { subquery } => subquery
                .schema()
                .columns
                .first()
                .map(|c| c.data_type.clone())
                .ok_or_else(|| Error::type_conversion("Scalar subquery returned no columns".to_string())),

            // DEFAULT marker — the real type is the target column's,
            // resolved by the INSERT executor at execute time.
            LogicalExpr::DefaultValue => Ok(DataType::Text),

            // EXISTS subquery: always returns boolean
            LogicalExpr::Exists { .. } => Ok(DataType::Boolean),

            // Wildcard: cannot infer type
            LogicalExpr::Wildcard => Err(Error::type_conversion("Cannot infer type for wildcard expression")),

            // Parameter: cannot infer without parameter values
            LogicalExpr::Parameter { index } => Err(Error::type_conversion(format!(
                "Cannot infer type for parameter ${}",
                index
            ))),

            // NEW row: look up in schema (same as column reference)
            LogicalExpr::NewRow { column } => schema
                .get_column(column)
                .map(|col| col.data_type.clone())
                .ok_or_else(|| Error::type_conversion(format!("Column '{}' not found in NEW row", column))),

            // OLD row: look up in schema (same as column reference)
            LogicalExpr::OldRow { column } => schema
                .get_column(column)
                .map(|col| col.data_type.clone())
                .ok_or_else(|| Error::type_conversion(format!("Column '{}' not found in OLD row", column))),

            // Array/JSONB subscript: arr[n] returns element type; jsonb[k] returns jsonb
            LogicalExpr::ArraySubscript { array, .. } => {
                let array_type = array.infer_type(schema)?;
                match array_type {
                    DataType::Array(elem_type) => Ok(*elem_type),
                    DataType::Jsonb => Ok(DataType::Jsonb),
                    DataType::Json => Err(Error::type_conversion(
                        "cannot subscript type json because it is not subscriptable".to_string(),
                    )),
                    _ => Err(Error::type_conversion(
                        "Array subscript requires an array type".to_string(),
                    )),
                }
            }

            // Row constructor: only appears inside comparisons, where the
            // overall expression type is Boolean. If someone asks for the
            // type of a bare tuple, fall back to Boolean (caller will error
            // at evaluation time anyway).
            LogicalExpr::Tuple { .. } => Ok(DataType::Boolean),

            // Window function: infer based on function type
            LogicalExpr::WindowFunction { fun, args, .. } => {
                use super::logical_plan::WindowFunctionType;
                match fun {
                    WindowFunctionType::RowNumber
                    | WindowFunctionType::Rank
                    | WindowFunctionType::DenseRank
                    | WindowFunctionType::Ntile => Ok(DataType::Int8),
                    WindowFunctionType::PercentRank | WindowFunctionType::CumeDist => Ok(DataType::Float8),
                    WindowFunctionType::Lag
                    | WindowFunctionType::Lead
                    | WindowFunctionType::FirstValue
                    | WindowFunctionType::LastValue
                    | WindowFunctionType::NthValue => {
                        // Return type matches the argument type
                        if args.is_empty() {
                            Ok(DataType::Text) // Fallback
                        } else {
                            args[0].infer_type(schema)
                        }
                    }
                    WindowFunctionType::Aggregate(aggr) => {
                        // Delegate to aggregate type inference
                        match aggr {
                            crate::sql::AggregateFunction::Count => Ok(DataType::Int8),
                            crate::sql::AggregateFunction::Sum => {
                                if args.is_empty() {
                                    Ok(DataType::Float8)
                                } else {
                                    match args[0].infer_type(schema)? {
                                        DataType::Int2 | DataType::Int4 => Ok(DataType::Int8),
                                        other => Ok(other),
                                    }
                                }
                            }
                            crate::sql::AggregateFunction::Avg => Ok(DataType::Float8),
                            crate::sql::AggregateFunction::Min
                            | crate::sql::AggregateFunction::Max
                            | crate::sql::AggregateFunction::AnyValue => {
                                if args.is_empty() {
                                    Ok(DataType::Float8)
                                } else {
                                    args[0].infer_type(schema)
                                }
                            }
                            crate::sql::AggregateFunction::JsonAgg => Ok(DataType::Jsonb),
                            crate::sql::AggregateFunction::ArrayAgg => {
                                if args.is_empty() {
                                    Ok(DataType::Array(Box::new(DataType::Text)))
                                } else {
                                    let elem_type = args[0].infer_type(schema)?;
                                    Ok(DataType::Array(Box::new(elem_type)))
                                }
                            }
                            crate::sql::AggregateFunction::StringAgg { .. } => Ok(DataType::Text),
                        }
                    }
                }
            }
        }
    }

    fn infer_nullable(&self, schema: &Schema) -> bool {
        match self {
            // Column: check schema for nullability
            LogicalExpr::Column { name, .. } => {
                schema.get_column(name).map(|col| col.nullable).unwrap_or(true) // Default to nullable if not found
            }

            // Pre-bound column reference (R3.5): positional lookup
            LogicalExpr::BoundColumn { index, .. } => {
                schema.get_column_at(*index).map(|col| col.nullable).unwrap_or(true)
            }

            // Literal: only NULL is nullable
            LogicalExpr::Literal(value) => {
                matches!(value, crate::Value::Null)
            }

            // Binary expressions: nullable if either operand is nullable
            LogicalExpr::BinaryExpr { left, right, .. } => left.infer_nullable(schema) || right.infer_nullable(schema),

            // Unary expressions: preserve operand nullability
            LogicalExpr::UnaryExpr { expr, .. } => expr.infer_nullable(schema),

            // Aggregate functions: generally nullable except COUNT(*)
            LogicalExpr::AggregateFunction { fun, args, .. } => {
                match fun {
                    AggregateFunction::Count => {
                        // COUNT(*) is never null, COUNT(col) can be
                        if args.is_empty() {
                            false // COUNT(*)
                        } else {
                            true // COUNT(col) - returns NULL if no rows
                        }
                    }
                    // Other aggregates can return NULL if no rows match
                    AggregateFunction::Sum
                    | AggregateFunction::Avg
                    | AggregateFunction::Min
                    | AggregateFunction::Max
                    | AggregateFunction::AnyValue
                    | AggregateFunction::JsonAgg
                    | AggregateFunction::ArrayAgg
                    | AggregateFunction::StringAgg { .. } => true,
                }
            }

            // Scalar functions: generally nullable if any arg is nullable
            LogicalExpr::ScalarFunction { args, .. } => args.iter().any(|arg| arg.infer_nullable(schema)),

            // CASE: nullable if any branch is nullable
            LogicalExpr::Case {
                when_then, else_result, ..
            } => {
                // Check all THEN branches
                let any_then_nullable = when_then.iter().any(|(_, then_expr)| then_expr.infer_nullable(schema));

                // Check ELSE branch
                let else_nullable = else_result
                    .as_ref()
                    .map(|expr| expr.infer_nullable(schema))
                    .unwrap_or(true); // No ELSE means implicit NULL

                any_then_nullable || else_nullable
            }

            // CAST: preserve source nullability
            LogicalExpr::Cast { expr, .. } => expr.infer_nullable(schema),

            // IS NULL/IS NOT NULL: never nullable (always returns boolean)
            LogicalExpr::IsNull { .. } => false,

            // BETWEEN: never nullable (always returns boolean)
            LogicalExpr::Between { .. } => false,

            // IN list: never nullable (always returns boolean)
            LogicalExpr::InList { .. } => false,

            // IN set (HashSet-based): never nullable (always returns boolean)
            LogicalExpr::InSet { .. } => false,

            // IN subquery: never nullable (always returns boolean)
            LogicalExpr::InSubquery { .. } => false,

            // Scalar subquery: may return zero rows → NULL.
            LogicalExpr::ScalarSubquery { .. } => true,

            // DEFAULT marker — nullable iff the column is.
            LogicalExpr::DefaultValue => true,

            // EXISTS subquery: never nullable (always returns boolean)
            LogicalExpr::Exists { .. } => false,

            // Wildcard: treated as nullable
            LogicalExpr::Wildcard => true,

            // Parameter: treated as nullable (unknown)
            LogicalExpr::Parameter { .. } => true,

            // NEW row: check schema for nullability (same as column)
            LogicalExpr::NewRow { column } => {
                schema.get_column(column).map(|col| col.nullable).unwrap_or(true)
                // Default to nullable if not found
            }

            // OLD row: check schema for nullability (same as column)
            LogicalExpr::OldRow { column } => {
                schema.get_column(column).map(|col| col.nullable).unwrap_or(true)
                // Default to nullable if not found
            }

            // Array subscript: arr[n] is nullable (could be out of bounds or null input)
            LogicalExpr::ArraySubscript { .. } => true,

            // Row constructor: boolean comparison, nullable only if any
            // inner element is nullable.
            LogicalExpr::Tuple { items } => items.iter().any(|e| e.infer_nullable(schema)),

            // Window function: most are nullable
            LogicalExpr::WindowFunction { fun, .. } => {
                use super::logical_plan::WindowFunctionType;
                match fun {
                    // Ranking functions are never null
                    WindowFunctionType::RowNumber
                    | WindowFunctionType::Rank
                    | WindowFunctionType::DenseRank
                    | WindowFunctionType::Ntile => false,
                    // Statistical functions are never null
                    WindowFunctionType::PercentRank | WindowFunctionType::CumeDist => false,
                    // Offset and value functions can return null
                    _ => true,
                }
            }
        }
    }

    fn to_column(&self, name: String, schema: &Schema) -> Column {
        let data_type = self.infer_type(schema).unwrap_or(DataType::Text); // Fallback to Text if inference fails
        let nullable = self.infer_nullable(schema);

        Column {
            name,
            data_type,
            nullable,
            primary_key: false,
            source_table: None,
            source_table_name: None,
            default_expr: None,
            unique: false,
            storage_mode: crate::ColumnStorageMode::Default,
        }
    }
}

/// The result type of `round` / `floor` / `ceil` / `ceiling` given the
/// inferred type of the FIRST argument, mirroring what the evaluator produces
/// per `Value` variant:
///
/// * `Int2` / `Int4` / `Int8` → the same integer type (`func_round` returns
///   the integer untouched);
/// * `Numeric` → `Numeric` (`Decimal::round_dp` / `ceil` / `floor`, the text
///   form keeps its scale);
/// * `Float8` → `Float8`;
/// * `Float4` → `Float4` for `round` (which keeps the f32), `Float8` for
///   `floor` / `ceil` / `ceiling` (which widen to f64 — evaluator.rs
///   `func_ceil` / `func_floor`);
/// * anything else — a non-numeric argument (the evaluator refuses it at run
///   time), an un-inferable one (`round($1)`) or a missing one → `Float8`,
///   the type this arm hard-coded before GH#23.
fn rounding_result_type(fun: &str, arg_type: Option<DataType>) -> DataType {
    match arg_type {
        Some(t @ (DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Numeric | DataType::Float8)) => t,
        Some(DataType::Float4) => {
            if fun.eq_ignore_ascii_case("round") {
                DataType::Float4
            } else {
                DataType::Float8
            }
        }
        _ => DataType::Float8,
    }
}

/// GitHub #52: operators whose result is boolean whatever the operand types.
fn operator_is_boolean(op: &BinaryOperator) -> bool {
    matches!(
        op,
        BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::IsDistinctFrom
            | BinaryOperator::IsNotDistinctFrom
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
            | BinaryOperator::And
            | BinaryOperator::Or
            | BinaryOperator::Like
            | BinaryOperator::NotLike
            | BinaryOperator::ILike
            | BinaryOperator::NotILike
            | BinaryOperator::RegexMatch
            | BinaryOperator::RegexIMatch
            | BinaryOperator::NotRegexMatch
            | BinaryOperator::NotRegexIMatch
            | BinaryOperator::SimilarTo
            | BinaryOperator::NotSimilarTo
            | BinaryOperator::TsMatch
    )
}

/// Type coercion rules for binary operations
///
/// Implements SQL-standard type promotion and coercion rules.
///
/// # Arguments
///
/// * `left` - Left operand type
/// * `right` - Right operand type
/// * `op` - Binary operator
///
/// # Returns
///
/// The result type after type coercion or an error if types are incompatible
fn coerce_binary_types(left: DataType, right: DataType, op: &BinaryOperator) -> Result<DataType> {
    match op {
        // Comparison operators always return boolean
        BinaryOperator::Eq | BinaryOperator::NotEq |
        BinaryOperator::IsDistinctFrom | BinaryOperator::IsNotDistinctFrom |
        BinaryOperator::Lt | BinaryOperator::LtEq |
        BinaryOperator::Gt | BinaryOperator::GtEq => {
            Ok(DataType::Boolean)
        }

        // Logical operators require boolean operands and return boolean
        BinaryOperator::And | BinaryOperator::Or => {
            Ok(DataType::Boolean)
        }

        // String pattern matching operators
        BinaryOperator::Like | BinaryOperator::NotLike |
        BinaryOperator::ILike | BinaryOperator::NotILike |
        BinaryOperator::RegexMatch | BinaryOperator::RegexIMatch |
        BinaryOperator::NotRegexMatch | BinaryOperator::NotRegexIMatch |
        BinaryOperator::SimilarTo | BinaryOperator::NotSimilarTo |
        // FTS match
        BinaryOperator::TsMatch => {
            Ok(DataType::Boolean)
        }

        // Arithmetic operators: interval/temporal + PgScalar + numeric type promotion
        BinaryOperator::Plus => match (left, right) {
            (DataType::Interval, DataType::Interval) => Ok(DataType::Interval),
            (DataType::Timestamp, DataType::Interval) | (DataType::Interval, DataType::Timestamp) => {
                Ok(DataType::Timestamp)
            }
            (DataType::Timestamptz, DataType::Interval) | (DataType::Interval, DataType::Timestamptz) => {
                Ok(DataType::Timestamptz)
            }
            (DataType::Date, DataType::Interval) | (DataType::Interval, DataType::Date) => Ok(DataType::Timestamp),
            (DataType::Time, DataType::Interval) | (DataType::Interval, DataType::Time) => Ok(DataType::Time),
            (DataType::Date, DataType::Int2 | DataType::Int4 | DataType::Int8)
            | (DataType::Int2 | DataType::Int4 | DataType::Int8, DataType::Date) => Ok(DataType::Date),
            (DataType::Inet | DataType::Cidr, _) | (_, DataType::Inet | DataType::Cidr) => Ok(DataType::Inet),
            (l, _) if l.is_pg_scalar_type() => Ok(l),
            (_, r) if r.is_pg_scalar_type() => Ok(r),
            (l, r) => coerce_numeric_types(l, r),
        },
        BinaryOperator::Minus => match (left, right) {
            (DataType::Interval, DataType::Interval) => Ok(DataType::Interval),
            (DataType::Timestamp, DataType::Interval) => Ok(DataType::Timestamp),
            (DataType::Timestamptz, DataType::Interval) => Ok(DataType::Timestamptz),
            (DataType::Date, DataType::Interval) => Ok(DataType::Timestamp),
            (DataType::Time, DataType::Interval) => Ok(DataType::Time),
            (DataType::Timestamp | DataType::Timestamptz, DataType::Timestamp | DataType::Timestamptz) => {
                Ok(DataType::Interval)
            }
            (DataType::Date, DataType::Date) => Ok(DataType::Int4),
            (DataType::Date, DataType::Int2 | DataType::Int4 | DataType::Int8) => Ok(DataType::Date),
            (DataType::Inet | DataType::Cidr, DataType::Inet | DataType::Cidr) => Ok(DataType::Int8),
            (DataType::Inet | DataType::Cidr, _) => Ok(DataType::Inet),
            (DataType::PgLsn, DataType::PgLsn) => Ok(DataType::Numeric),
            (l, _) if l.is_pg_scalar_type() => Ok(l),
            (_, r) if r.is_pg_scalar_type() => Ok(r),
            (l, r) => coerce_numeric_types(l, r),
        },
        BinaryOperator::Multiply => match (left, right) {
            (DataType::Interval, r) | (r, DataType::Interval) if is_numeric(&r) => Ok(DataType::Interval),
            (l, _) if l.is_pg_scalar_type() => Ok(l),
            (_, r) if r.is_pg_scalar_type() => Ok(r),
            (l, r) => coerce_numeric_types(l, r),
        },
        BinaryOperator::Divide => match (left, right) {
            (DataType::Interval, r) if is_numeric(&r) => Ok(DataType::Interval),
            (DataType::Money, DataType::Money) => Ok(DataType::Float8),
            (l, _) if l.is_pg_scalar_type() => Ok(l),
            (_, r) if r.is_pg_scalar_type() => Ok(r),
            (l, r) => coerce_numeric_types(l, r),
        },
        BinaryOperator::Modulo => coerce_numeric_types(left, right),

        // Vector & geometry distance operators return float distance
        BinaryOperator::VectorL2Distance |
        BinaryOperator::VectorCosineDistance |
        BinaryOperator::VectorInnerProduct => {
            match (&left, &right) {
                (DataType::Vector(_), DataType::Vector(_)) => Ok(DataType::Float8),
                (l, r) if l.is_pg_scalar_type() || r.is_pg_scalar_type() => Ok(DataType::Float8),
                _ => Err(Error::type_conversion(
                    format!("Vector operators require vector operands, got {:?} and {:?}", left, right)
                ))
            }
        }

        // JSONB operators
        BinaryOperator::JsonGet => {
            // -> returns JSON
            Ok(DataType::Jsonb)
        }
        BinaryOperator::JsonGetText => {
            // ->> returns text
            Ok(DataType::Text)
        }
        BinaryOperator::JsonPathGet => {
            // #> returns JSON (mirrors ->)
            Ok(DataType::Jsonb)
        }
        BinaryOperator::JsonPathGetText => {
            // #>> returns text (mirrors ->>)
            Ok(DataType::Text)
        }
        BinaryOperator::JsonContains |
        BinaryOperator::JsonContainedBy |
        BinaryOperator::JsonExists |
        BinaryOperator::JsonExistsAny |
        BinaryOperator::JsonExistsAll => {
            // All return boolean
            Ok(DataType::Boolean)
        }

        // String concatenation: || operator
        // If either operand is an array, treat as array concatenation
        // Otherwise returns text
        BinaryOperator::StringConcat => {
            match (&left, &right) {
                (DataType::Array(elem), DataType::Array(_)) => {
                    Ok(DataType::Array(elem.clone()))
                }
                (DataType::Array(elem), _) | (_, DataType::Array(elem)) => {
                    Ok(DataType::Array(elem.clone()))
                }
                _ => Ok(DataType::Text),
            }
        }

        // Array operators
        BinaryOperator::ArrayConcat => {
            // Both operands must be arrays of compatible types
            match (&left, &right) {
                (DataType::Array(left_elem), DataType::Array(right_elem)) => {
                    // Both are arrays - return array of left element type
                    // PostgreSQL behavior: array || array -> array
                    Ok(DataType::Array(left_elem.clone()))
                }
                (DataType::Array(elem), other) | (other, DataType::Array(elem)) => {
                    // One is array, other is scalar - wrap scalar in array
                    // PostgreSQL behavior: array || element -> array
                    Ok(DataType::Array(elem.clone()))
                }
                _ => Err(Error::type_conversion(
                    format!("Array concatenation requires at least one array operand, got {:?} and {:?}", left, right)
                ))
            }
        }
    }
}

/// Numeric type coercion following SQL standard rules
///
/// Type promotion hierarchy (lowest to highest):
/// Int2 -> Int4 -> Int8 -> Float4 -> Float8 -> Numeric
///
/// # Arguments
///
/// * `left` - Left operand type
/// * `right` - Right operand type
///
/// # Returns
///
/// The promoted numeric type or an error if not numeric
fn coerce_numeric_types(left: DataType, right: DataType) -> Result<DataType> {
    use DataType::*;

    match (left, right) {
        // If either is Numeric, result is Numeric
        (Numeric, _) | (_, Numeric) => Ok(Numeric),

        // If either is Float8, result is Float8
        (Float8, _) | (_, Float8) => Ok(Float8),

        // If either is Float4, result is Float4 (unless other is Int8)
        (Float4, Int8) | (Int8, Float4) => Ok(Float8),
        (Float4, _) | (_, Float4) => Ok(Float4),

        // Integer promotions
        (Int8, Int8) => Ok(Int8),
        (Int8, Int4) | (Int4, Int8) => Ok(Int8),
        (Int8, Int2) | (Int2, Int8) => Ok(Int8),
        (Int4, Int4) => Ok(Int4),
        (Int4, Int2) | (Int2, Int4) => Ok(Int4),
        (Int2, Int2) => Ok(Int2),

        // Text can be coerced for arithmetic (PostgreSQL behavior)
        (Text, n) | (n, Text) if is_numeric(&n) => Ok(n),

        // Non-numeric types in arithmetic
        (l, r) => Err(Error::type_conversion(format!(
            "Cannot perform arithmetic on types {:?} and {:?}",
            l, r
        ))),
    }
}

/// Infer SQL return types for Wave 3 `PgScalar` functions (`int4range`, `lower`, `host`, `area`, ...).
fn infer_pg_scalar_fn_type(name: &str, args: &[LogicalExpr], schema: &Schema) -> Option<DataType> {
    let bare = name.strip_prefix("pg_catalog.").unwrap_or(name);
    let arg0_ty = args.first().and_then(|a| a.infer_type(schema).ok());
    match bare {
        "int4range" => Some(DataType::Int4Range),
        "int8range" => Some(DataType::Int8Range),
        "numrange" => Some(DataType::NumRange),
        "tsrange" => Some(DataType::TsRange),
        "tstzrange" => Some(DataType::TstzRange),
        "daterange" => Some(DataType::DateRange),
        "int4multirange" => Some(DataType::Int4Multirange),
        "int8multirange" => Some(DataType::Int8Multirange),
        "nummultirange" => Some(DataType::NumMultirange),
        "tsmultirange" => Some(DataType::TsMultirange),
        "tstzmultirange" => Some(DataType::TstzMultirange),
        "datemultirange" => Some(DataType::DateMultirange),
        "multirange" => match arg0_ty {
            Some(DataType::Int4Range) => Some(DataType::Int4Multirange),
            Some(DataType::Int8Range) => Some(DataType::Int8Multirange),
            Some(DataType::NumRange) => Some(DataType::NumMultirange),
            Some(DataType::TsRange) => Some(DataType::TsMultirange),
            Some(DataType::TstzRange) => Some(DataType::TstzMultirange),
            Some(DataType::DateRange) => Some(DataType::DateMultirange),
            _ => None,
        },
        "isempty" | "lower_inc" | "upper_inc" | "lower_inf" | "upper_inf" | "isclosed" | "isopen"
        | "satisfies_hash_partition" => Some(DataType::Boolean),
        "lower" | "upper" => match arg0_ty {
            Some(DataType::Int4Range) => Some(DataType::Int4),
            Some(DataType::Int8Range) => Some(DataType::Int8),
            Some(DataType::NumRange) => Some(DataType::Numeric),
            Some(DataType::TsRange) => Some(DataType::Timestamp),
            Some(DataType::TstzRange) => Some(DataType::Timestamptz),
            Some(DataType::DateRange) => Some(DataType::Date),
            _ => None,
        },
        "range_merge" => arg0_ty.filter(DataType::is_pg_scalar_type),
        "host" | "abbrev" => Some(DataType::Text),
        "network" => Some(DataType::Cidr),
        "broadcast" | "netmask" | "hostmask" | "set_masklen" => Some(DataType::Inet),
        "masklen" | "family" | "npoints" => Some(DataType::Int4),
        "point" | "center" => Some(DataType::Point),
        "area" | "radius" | "diameter" | "width" | "height" => Some(DataType::Float8),
        "trunc" => arg0_ty.filter(DataType::is_pg_scalar_type),
        _ => None,
    }
}

/// Check if a type is numeric
fn is_numeric(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Float4 | DataType::Float8 | DataType::Numeric
    )
}

/// Infer the return type of polymorphic array functions (`array_sort`,
/// `array_reverse`, `array_shuffle`, `array_sample`) from their first argument.
fn infer_array_polymorphic_type(args: &[LogicalExpr], schema: &Schema) -> DataType {
    if let Some(arg0) = args.first() {
        if let LogicalExpr::Literal(crate::Value::Array(elems)) = arg0 {
            if let Some(non_null) = elems.iter().find(|v| !matches!(v, crate::Value::Null)) {
                return DataType::Array(Box::new(non_null.data_type()));
            }
        }
        if let Ok(dt @ DataType::Array(_)) = arg0.infer_type(schema) {
            return dt;
        }
    }
    DataType::Array(Box::new(DataType::Text))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::{Column, Value};

    fn test_schema() -> Schema {
        Schema::new(vec![
            Column::new("id", DataType::Int4),
            Column::new("name", DataType::Text),
            Column::new("price", DataType::Float8),
            Column::new("quantity", DataType::Int8),
            Column::new("active", DataType::Boolean),
            Column::new("embedding", DataType::Vector(128)),
        ])
    }

    #[test]
    fn test_column_type_inference() {
        let schema = test_schema();
        let expr = LogicalExpr::Column {
            table: None,
            name: "price".to_string(),
        };
        assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Float8);
    }

    #[test]
    fn test_literal_type_inference() {
        let schema = test_schema();
        let expr = LogicalExpr::Literal(Value::Int4(42));
        assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Int4);
    }

    #[test]
    fn test_aggregate_count() {
        let schema = test_schema();
        let expr = LogicalExpr::AggregateFunction {
            fun: AggregateFunction::Count,
            args: vec![LogicalExpr::Column {
                table: None,
                name: "id".to_string(),
            }],
            distinct: false,
        };
        assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Int8);
    }

    #[test]
    fn test_aggregate_sum_preserves_type() {
        let schema = test_schema();
        let expr = LogicalExpr::AggregateFunction {
            fun: AggregateFunction::Sum,
            args: vec![LogicalExpr::Column {
                table: None,
                name: "price".to_string(),
            }],
            distinct: false,
        };
        assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Float8);
    }

    #[test]
    fn test_aggregate_avg_returns_float() {
        let schema = test_schema();
        let expr = LogicalExpr::AggregateFunction {
            fun: AggregateFunction::Avg,
            args: vec![LogicalExpr::Column {
                table: None,
                name: "quantity".to_string(),
            }],
            distinct: false,
        };
        assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Float8);
    }

    #[test]
    fn test_arithmetic_type_coercion() {
        let schema = test_schema();
        // Int4 + Float8 = Float8
        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "id".to_string(),
            }),
            op: BinaryOperator::Plus,
            right: Box::new(LogicalExpr::Column {
                table: None,
                name: "price".to_string(),
            }),
        };
        assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Float8);
    }

    #[test]
    fn test_comparison_returns_boolean() {
        let schema = test_schema();
        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "price".to_string(),
            }),
            op: BinaryOperator::Gt,
            right: Box::new(LogicalExpr::Literal(Value::Float8(100.0))),
        };
        assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Boolean);
    }

    #[test]
    fn test_cast_expression() {
        let schema = test_schema();
        let expr = LogicalExpr::Cast {
            expr: Box::new(LogicalExpr::Column {
                table: None,
                name: "id".to_string(),
            }),
            data_type: DataType::Text,
        };
        assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Text);
    }

    #[test]
    fn test_is_null_returns_boolean() {
        let schema = test_schema();
        let expr = LogicalExpr::IsNull {
            expr: Box::new(LogicalExpr::Column {
                table: None,
                name: "name".to_string(),
            }),
            is_null: true,
        };
        assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Boolean);
    }

    #[test]
    fn test_vector_distance_returns_float() {
        let schema = test_schema();
        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "embedding".to_string(),
            }),
            op: BinaryOperator::VectorL2Distance,
            right: Box::new(LogicalExpr::Column {
                table: None,
                name: "embedding".to_string(),
            }),
        };
        assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Float8);
    }

    #[test]
    fn test_unknown_column_error() {
        let schema = test_schema();
        let expr = LogicalExpr::Column {
            table: None,
            name: "nonexistent".to_string(),
        };
        assert!(expr.infer_type(&schema).is_err());
    }

    // ===== Nullability Inference Tests =====

    #[test]
    fn test_nullable_column() {
        let schema = test_schema();
        let expr = LogicalExpr::Column {
            table: None,
            name: "name".to_string(),
        };
        assert!(expr.infer_nullable(&schema)); // name is nullable
    }

    #[test]
    fn test_non_nullable_literal() {
        let schema = test_schema();
        let expr = LogicalExpr::Literal(Value::Int4(42));
        assert!(!expr.infer_nullable(&schema)); // Literal is not nullable
    }

    #[test]
    fn test_nullable_literal() {
        let schema = test_schema();
        let expr = LogicalExpr::Literal(Value::Null);
        assert!(expr.infer_nullable(&schema)); // NULL is nullable
    }

    #[test]
    fn test_binary_expr_nullability() {
        let schema = test_schema();
        // nullable + non-nullable = nullable
        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "name".to_string(),
            }),
            op: BinaryOperator::Plus,
            right: Box::new(LogicalExpr::Literal(Value::Int4(1))),
        };
        assert!(expr.infer_nullable(&schema));
    }

    #[test]
    fn test_count_star_not_nullable() {
        let schema = test_schema();
        // COUNT(*) is never nullable
        let expr = LogicalExpr::AggregateFunction {
            fun: AggregateFunction::Count,
            args: vec![], // COUNT(*)
            distinct: false,
        };
        assert!(!expr.infer_nullable(&schema));
    }

    #[test]
    fn test_count_column_nullable() {
        let schema = test_schema();
        // COUNT(col) can return NULL if no rows
        let expr = LogicalExpr::AggregateFunction {
            fun: AggregateFunction::Count,
            args: vec![LogicalExpr::Column {
                table: None,
                name: "id".to_string(),
            }],
            distinct: false,
        };
        assert!(expr.infer_nullable(&schema));
    }

    #[test]
    fn test_sum_nullable() {
        let schema = test_schema();
        let expr = LogicalExpr::AggregateFunction {
            fun: AggregateFunction::Sum,
            args: vec![LogicalExpr::Column {
                table: None,
                name: "price".to_string(),
            }],
            distinct: false,
        };
        assert!(expr.infer_nullable(&schema)); // SUM returns NULL for empty set
    }

    #[test]
    fn test_is_null_not_nullable() {
        let schema = test_schema();
        let expr = LogicalExpr::IsNull {
            expr: Box::new(LogicalExpr::Column {
                table: None,
                name: "name".to_string(),
            }),
            is_null: true,
        };
        assert!(!expr.infer_nullable(&schema)); // IS NULL always returns boolean
    }

    #[test]
    fn test_case_without_else_nullable() {
        let schema = test_schema();
        let expr = LogicalExpr::Case {
            expr: None,
            when_then: vec![(
                LogicalExpr::Literal(Value::Boolean(true)),
                LogicalExpr::Literal(Value::Int4(1)),
            )],
            else_result: None, // No ELSE = implicit NULL
        };
        assert!(expr.infer_nullable(&schema));
    }

    #[test]
    fn test_case_with_nullable_branch() {
        let schema = test_schema();
        let expr = LogicalExpr::Case {
            expr: None,
            when_then: vec![(
                LogicalExpr::Literal(Value::Boolean(true)),
                LogicalExpr::Literal(Value::Null), // Nullable branch
            )],
            else_result: Some(Box::new(LogicalExpr::Literal(Value::Int4(0)))),
        };
        assert!(expr.infer_nullable(&schema));
    }

    #[test]
    fn test_cast_preserves_nullability() {
        let schema = test_schema();
        let expr = LogicalExpr::Cast {
            expr: Box::new(LogicalExpr::Column {
                table: None,
                name: "name".to_string(),
            }),
            data_type: DataType::Int4,
        };
        assert!(expr.infer_nullable(&schema)); // Cast preserves nullability
    }

    // ===== to_column() Tests =====

    #[test]
    fn test_to_column_from_literal() {
        let schema = test_schema();
        let expr = LogicalExpr::Literal(Value::Int4(42));
        let col = expr.to_column("test_col".to_string(), &schema);

        assert_eq!(col.name, "test_col");
        assert_eq!(col.data_type, DataType::Int4);
        assert!(!col.nullable);
        assert!(!col.primary_key);
    }

    #[test]
    fn test_to_column_from_nullable_column() {
        let schema = test_schema();
        let expr = LogicalExpr::Column {
            table: None,
            name: "name".to_string(),
        };
        let col = expr.to_column("result".to_string(), &schema);

        assert_eq!(col.name, "result");
        assert_eq!(col.data_type, DataType::Text);
        assert!(col.nullable);
    }

    #[test]
    fn test_to_column_from_aggregate() {
        let schema = test_schema();
        let expr = LogicalExpr::AggregateFunction {
            fun: AggregateFunction::Avg,
            args: vec![LogicalExpr::Column {
                table: None,
                name: "price".to_string(),
            }],
            distinct: false,
        };
        let col = expr.to_column("avg_price".to_string(), &schema);

        assert_eq!(col.name, "avg_price");
        assert_eq!(col.data_type, DataType::Float8);
        assert!(col.nullable);
    }

    #[test]
    fn test_to_column_from_arithmetic() {
        let schema = test_schema();
        // price * quantity (Float8 * Int8 = Float8)
        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "price".to_string(),
            }),
            op: BinaryOperator::Multiply,
            right: Box::new(LogicalExpr::Column {
                table: None,
                name: "quantity".to_string(),
            }),
        };
        let col = expr.to_column("total".to_string(), &schema);

        assert_eq!(col.name, "total");
        assert_eq!(col.data_type, DataType::Float8);
        assert!(col.nullable); // Either operand could be nullable
    }

    // ===== Complex Expression Tests =====

    #[test]
    fn test_nested_arithmetic_coercion() {
        let schema = test_schema();
        // id + (price * 2.0) -> Int4 + Float8 = Float8
        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "id".to_string(),
            }),
            op: BinaryOperator::Plus,
            right: Box::new(LogicalExpr::BinaryExpr {
                left: Box::new(LogicalExpr::Column {
                    table: None,
                    name: "price".to_string(),
                }),
                op: BinaryOperator::Multiply,
                right: Box::new(LogicalExpr::Literal(Value::Float8(2.0))),
            }),
        };
        assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Float8);
    }

    #[test]
    fn test_scalar_function_string_length() {
        let schema = test_schema();
        let expr = LogicalExpr::ScalarFunction {
            fun: "length".to_string(),
            args: vec![LogicalExpr::Column {
                table: None,
                name: "name".to_string(),
            }],
        };
        assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Int8);
        assert!(expr.infer_nullable(&schema)); // Function arg is nullable
    }

    #[test]
    fn test_scalar_function_concat() {
        let schema = test_schema();
        let expr = LogicalExpr::ScalarFunction {
            fun: "concat".to_string(),
            args: vec![
                LogicalExpr::Column {
                    table: None,
                    name: "name".to_string(),
                },
                LogicalExpr::Literal(Value::String(" suffix".to_string())),
            ],
        };
        assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Text);
    }

    #[test]
    fn test_multiple_aggregates_distinct_types() {
        let schema = test_schema();

        // COUNT(*)
        let count_expr = LogicalExpr::AggregateFunction {
            fun: AggregateFunction::Count,
            args: vec![],
            distinct: false,
        };
        assert_eq!(count_expr.infer_type(&schema).unwrap(), DataType::Int8);
        assert!(!count_expr.infer_nullable(&schema));

        // SUM(quantity)
        let sum_expr = LogicalExpr::AggregateFunction {
            fun: AggregateFunction::Sum,
            args: vec![LogicalExpr::Column {
                table: None,
                name: "quantity".to_string(),
            }],
            distinct: false,
        };
        assert_eq!(sum_expr.infer_type(&schema).unwrap(), DataType::Int8);
        assert!(sum_expr.infer_nullable(&schema));

        // AVG(price)
        let avg_expr = LogicalExpr::AggregateFunction {
            fun: AggregateFunction::Avg,
            args: vec![LogicalExpr::Column {
                table: None,
                name: "price".to_string(),
            }],
            distinct: false,
        };
        assert_eq!(avg_expr.infer_type(&schema).unwrap(), DataType::Float8);
        assert!(avg_expr.infer_nullable(&schema));
    }

    #[test]
    fn test_json_operators() {
        let mut schema_cols = test_schema().columns;
        schema_cols.push(Column::new("metadata", DataType::Jsonb));
        let schema = Schema::new(schema_cols);

        // -> returns JSONB
        let json_get = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "metadata".to_string(),
            }),
            op: BinaryOperator::JsonGet,
            right: Box::new(LogicalExpr::Literal(Value::String("key".to_string()))),
        };
        assert_eq!(json_get.infer_type(&schema).unwrap(), DataType::Jsonb);

        // ->> returns TEXT
        let json_get_text = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "metadata".to_string(),
            }),
            op: BinaryOperator::JsonGetText,
            right: Box::new(LogicalExpr::Literal(Value::String("key".to_string()))),
        };
        assert_eq!(json_get_text.infer_type(&schema).unwrap(), DataType::Text);

        // @> returns BOOLEAN
        let json_contains = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "metadata".to_string(),
            }),
            op: BinaryOperator::JsonContains,
            right: Box::new(LogicalExpr::Literal(Value::Json("{}".to_string()))),
        };
        assert_eq!(json_contains.infer_type(&schema).unwrap(), DataType::Boolean);
    }

    /// GH#23 (candidate 3): `round` / `floor` / `ceil` / `ceiling` are typed
    /// like the FIRST ARGUMENT, the way the evaluator produces them — never a
    /// blanket `Float8`. The runtime pairing is in evaluator.rs
    /// (`func_round` keeps Int/Numeric/Float4/Float8; `func_floor` and
    /// `func_ceil` keep Int/Numeric/Float8 and widen Float4 to Float8).
    #[test]
    fn rounding_functions_keep_the_argument_type() {
        let schema = Schema::new(vec![
            Column::new("i2", DataType::Int2),
            Column::new("i4", DataType::Int4),
            Column::new("i8", DataType::Int8),
            Column::new("f4", DataType::Float4),
            Column::new("f8", DataType::Float8),
            Column::new("num", DataType::Numeric),
            Column::new("txt", DataType::Text),
        ]);
        let call = |fun: &str, args: Vec<LogicalExpr>| LogicalExpr::ScalarFunction {
            fun: fun.to_string(),
            args,
        };
        let col = |name: &str| LogicalExpr::Column {
            table: None,
            name: name.to_string(),
        };

        for fun in ["round", "ROUND", "floor", "ceil", "ceiling"] {
            assert_eq!(
                call(fun, vec![col("i2")]).infer_type(&schema).unwrap(),
                DataType::Int2,
                "{fun}"
            );
            assert_eq!(
                call(fun, vec![col("i4")]).infer_type(&schema).unwrap(),
                DataType::Int4,
                "{fun}"
            );
            assert_eq!(
                call(fun, vec![col("i8")]).infer_type(&schema).unwrap(),
                DataType::Int8,
                "{fun}"
            );
            assert_eq!(
                call(fun, vec![col("f8")]).infer_type(&schema).unwrap(),
                DataType::Float8,
                "{fun}"
            );
            assert_eq!(
                call(fun, vec![col("num")]).infer_type(&schema).unwrap(),
                DataType::Numeric,
                "{fun}: a NUMERIC argument stays numeric (1700), never float8"
            );
            // Non-numeric / missing argument: the historical Float8.
            assert_eq!(
                call(fun, vec![col("txt")]).infer_type(&schema).unwrap(),
                DataType::Float8,
                "{fun}"
            );
            assert_eq!(
                call(fun, vec![]).infer_type(&schema).unwrap(),
                DataType::Float8,
                "{fun}"
            );
            // Un-inferable argument (`round($1)`): Float8, not an error.
            assert_eq!(
                call(fun, vec![LogicalExpr::Parameter { index: 1 }])
                    .infer_type(&schema)
                    .unwrap(),
                DataType::Float8,
                "{fun}"
            );
        }
        // The two-argument form types by the FIRST argument only.
        assert_eq!(
            call("round", vec![col("num"), LogicalExpr::Literal(Value::Int4(2))])
                .infer_type(&schema)
                .unwrap(),
            DataType::Numeric
        );
        // Float4: `round` keeps the f32; the others widen to f64 like the evaluator.
        assert_eq!(
            call("round", vec![col("f4")]).infer_type(&schema).unwrap(),
            DataType::Float4
        );
        for fun in ["floor", "ceil", "ceiling"] {
            assert_eq!(
                call(fun, vec![col("f4")]).infer_type(&schema).unwrap(),
                DataType::Float8,
                "{fun}"
            );
        }
    }

    #[test]
    fn wave5_track5e_and_sum_int_widening() {
        use super::super::logical_plan::WindowFunctionType;
        let schema = Schema::new(vec![
            Column::new("i2", DataType::Int2),
            Column::new("i4", DataType::Int4),
            Column::new("i8", DataType::Int8),
            Column::new("f4", DataType::Float4),
            Column::new("num", DataType::Numeric),
            Column::new("ts", DataType::Timestamp),
            Column::new("tstz", DataType::Timestamptz),
            Column::new("int_arr", DataType::Array(Box::new(DataType::Int4))),
            Column::new("doc_jsonb", DataType::Jsonb),
            Column::new("doc_json", DataType::Json),
        ]);
        let col = |name: &str| LogicalExpr::Column {
            table: None,
            name: name.to_string(),
        };

        // SUM(Int2|Int4) widens to Int8 for both aggregate and window SUM
        for c in ["i2", "i4", "i8"] {
            let agg = LogicalExpr::AggregateFunction {
                fun: AggregateFunction::Sum,
                args: vec![col(c)],
                distinct: false,
            };
            assert_eq!(agg.infer_type(&schema).unwrap(), DataType::Int8, "agg sum({c})");
            let win = LogicalExpr::WindowFunction {
                fun: WindowFunctionType::Aggregate(AggregateFunction::Sum),
                args: vec![col(c)],
                partition_by: vec![],
                order_by: vec![],
                frame: None,
            };
            assert_eq!(win.infer_type(&schema).unwrap(), DataType::Int8, "win sum({c})");
        }
        assert_eq!(
            LogicalExpr::AggregateFunction {
                fun: AggregateFunction::Sum,
                args: vec![col("f4")],
                distinct: false,
            }
            .infer_type(&schema)
            .unwrap(),
            DataType::Float4
        );
        assert_eq!(
            LogicalExpr::AggregateFunction {
                fun: AggregateFunction::Sum,
                args: vec![col("num")],
                distinct: false,
            }
            .infer_type(&schema)
            .unwrap(),
            DataType::Numeric
        );

        // ANY_VALUE preserves input type and is nullable
        let any_val = LogicalExpr::AggregateFunction {
            fun: AggregateFunction::AnyValue,
            args: vec![col("i4")],
            distinct: false,
        };
        assert_eq!(any_val.infer_type(&schema).unwrap(), DataType::Int4);
        assert!(any_val.infer_nullable(&schema));

        // UUIDv7 / UUIDv4 / extractors
        for fn_name in ["uuidv7", "pg_catalog.uuidv7", "uuidv4", "pg_catalog.uuidv4"] {
            let expr = LogicalExpr::ScalarFunction {
                fun: fn_name.to_string(),
                args: vec![],
            };
            assert_eq!(expr.infer_type(&schema).unwrap(), DataType::Uuid);
        }
        assert_eq!(
            LogicalExpr::ScalarFunction {
                fun: "uuid_extract_version".to_string(),
                args: vec![],
            }
            .infer_type(&schema)
            .unwrap(),
            DataType::Int2
        );
        assert_eq!(
            LogicalExpr::ScalarFunction {
                fun: "pg_catalog.uuid_extract_timestamp".to_string(),
                args: vec![],
            }
            .infer_type(&schema)
            .unwrap(),
            DataType::Timestamptz
        );

        // date_bin matches args[1] Timestamp vs Timestamptz
        assert_eq!(
            LogicalExpr::ScalarFunction {
                fun: "date_bin".to_string(),
                args: vec![LogicalExpr::Literal(Value::Interval(60_000_000)), col("ts"), col("ts"),],
            }
            .infer_type(&schema)
            .unwrap(),
            DataType::Timestamp
        );
        assert_eq!(
            LogicalExpr::ScalarFunction {
                fun: "pg_catalog.date_bin".to_string(),
                args: vec![
                    LogicalExpr::Literal(Value::Interval(60_000_000)),
                    col("tstz"),
                    col("tstz"),
                ],
            }
            .infer_type(&schema)
            .unwrap(),
            DataType::Timestamptz
        );

        // Polymorphic array functions preserve Array(elem)
        for fn_name in [
            "array_sort",
            "pg_catalog.array_reverse",
            "array_shuffle",
            "array_sample",
        ] {
            assert_eq!(
                LogicalExpr::ScalarFunction {
                    fun: fn_name.to_string(),
                    args: vec![col("int_arr")],
                }
                .infer_type(&schema)
                .unwrap(),
                DataType::Array(Box::new(DataType::Int4))
            );
        }

        // JSONB vs JSON subscripting
        let jb_sub = LogicalExpr::ArraySubscript {
            array: Box::new(col("doc_jsonb")),
            index: Box::new(LogicalExpr::Literal(Value::String("a".to_string()))),
        };
        assert_eq!(jb_sub.infer_type(&schema).unwrap(), DataType::Jsonb);
        let jb_nested = LogicalExpr::ArraySubscript {
            array: Box::new(jb_sub),
            index: Box::new(LogicalExpr::Literal(Value::Int4(0))),
        };
        assert_eq!(jb_nested.infer_type(&schema).unwrap(), DataType::Jsonb);
        let j_sub = LogicalExpr::ArraySubscript {
            array: Box::new(col("doc_json")),
            index: Box::new(LogicalExpr::Literal(Value::String("a".to_string()))),
        };
        assert!(j_sub
            .infer_type(&schema)
            .unwrap_err()
            .to_string()
            .contains("cannot subscript type json because it is not subscriptable"));
    }
}
