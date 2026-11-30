//! Canonical shard slot hashing (`partition_hash_v1`) and SQL scalar helpers.
//!
//! Calls [`crate::sql::partition`] directly so HASH partitioning and 16,384-slot
//! shard ownership share one canonical encoding and XXH64 seed-0 implementation.

use std::str::FromStr;

use chrono::{Datelike, Timelike};

use crate::sql::logical_plan::LogicalExpr;
use crate::sql::partition::{key_type_supported, partition_hash, partition_key_bytes, KeyDatum, PARTITION_HASH_NAME};
use crate::sql::Evaluator;
use crate::{DataType, Error, Result, Tuple, Value};

/// Fixed slot count of every shard ownership map.
pub const SLOT_COUNT: u16 = 16_384;

/// Low 14-bit mask (`hash mod 16384`).
pub const SLOT_MASK: u64 = 0x3FFF;

/// Compute the 14-bit shard slot (`0..16384`) of `datums`.
#[inline]
pub fn slot_of(datums: &[KeyDatum]) -> u16 {
    (partition_hash(datums) & SLOT_MASK) as u16
}

/// Canonical byte sequence hashed by `partition_hash_v1`.
#[inline]
pub fn canonical_bytes(datums: &[KeyDatum]) -> Vec<u8> {
    partition_key_bytes(datums)
}

/// Name of the canonical hash function (`"partition_hash_v1"`).
#[inline]
pub const fn hash_name() -> &'static str {
    PARTITION_HASH_NAME
}

/// Canonical type family published in `hdb_shard_keys.key_family` for a valid
/// shard key column type (`None` for floats and types without a canonical form).
pub fn shard_key_family(data_type: &DataType) -> Option<&'static str> {
    match data_type {
        DataType::Boolean => Some("boolean"),
        DataType::Int2 | DataType::Int4 | DataType::Int8 => Some("integer"),
        DataType::Numeric => Some("numeric"),
        DataType::Text | DataType::Varchar(_) | DataType::Char(_) => Some("text"),
        DataType::Bytea => Some("bytes"),
        DataType::Date => Some("date"),
        DataType::Timestamp | DataType::Timestamptz => Some("timestamp"),
        DataType::Time => Some("time"),
        DataType::Uuid => Some("uuid"),
        _ => None,
    }
}

/// Parse a `NUMERIC` / `DECIMAL` text into its normalized `Decimal`, returning
/// SQLSTATE `22003` when `NaN`, `Infinity`, or outside the 96-bit / scale-28 domain.
pub fn parse_canonical_decimal(text: &str) -> Result<rust_decimal::Decimal> {
    let trimmed = text.trim();
    let parsed = rust_decimal::Decimal::from_str(trimmed)
        .or_else(|_| rust_decimal::Decimal::from_scientific(trimmed))
        .map_err(|_| {
            Error::sql_state(
                "22003",
                format!("numeric value {trimmed:?} is outside the canonical partition_hash_v1 domain"),
            )
        })?;
    Ok(if parsed.is_zero() {
        rust_decimal::Decimal::ZERO
    } else {
        parsed.normalize()
    })
}

/// Convert a runtime [`Value`] by its own type (with optional `CAST` target hint
/// so `CHAR(n)` trims trailing spaces) into a [`KeyDatum`].
pub fn datum_from_own_value(value: &Value, cast_target: Option<&DataType>) -> Result<KeyDatum> {
    match value {
        Value::Null => Ok(KeyDatum::Null),
        Value::Boolean(b) => Ok(KeyDatum::Bool(*b)),
        Value::Int2(i) => Ok(KeyDatum::Int(i64::from(*i))),
        Value::Int4(i) => Ok(KeyDatum::Int(i64::from(*i))),
        Value::Int8(i) => Ok(KeyDatum::Int(*i)),
        Value::Float4(f) => Ok(KeyDatum::Float(f64::from(*f))),
        Value::Float8(f) => Ok(KeyDatum::Float(*f)),
        Value::Numeric(s) => parse_canonical_decimal(s).map(KeyDatum::Numeric),
        Value::String(s) => {
            if matches!(cast_target, Some(DataType::Char(_))) {
                Ok(KeyDatum::Text(s.trim_end_matches(' ').to_string()))
            } else {
                Ok(KeyDatum::Text(s.clone()))
            }
        }
        Value::Bytes(b) => Ok(KeyDatum::Bytes(b.clone())),
        Value::Uuid(u) => Ok(KeyDatum::Uuid(*u.as_bytes())),
        Value::Timestamp(t) => Ok(KeyDatum::Timestamp(t.timestamp_micros())),
        Value::Date(d) => Ok(KeyDatum::Date(d.num_days_from_ce())),
        Value::Time(t) => {
            let micros = i64::from(t.num_seconds_from_midnight()) * 1_000_000 + i64::from(t.nanosecond() / 1_000);
            Ok(KeyDatum::Time(micros))
        }
        other => Err(Error::sql_state(
            "0A000",
            format!(
                "type {} has no canonical partition_hash_v1 representation",
                other.data_type()
            ),
        )),
    }
}

/// Cast `value` to declared column `data_type` and convert into [`KeyDatum`].
pub fn datum_for_column(value: &Value, data_type: &DataType) -> Result<KeyDatum> {
    if !key_type_supported(data_type) {
        return Err(Error::sql_state(
            "0A000",
            format!("type {data_type} has no canonical partition_hash_v1 representation"),
        ));
    }
    if matches!(value, Value::Null) {
        return Ok(KeyDatum::Null);
    }
    if matches!(data_type, DataType::Numeric) {
        let text = match value {
            Value::Numeric(s) | Value::String(s) => s.clone(),
            Value::Int2(i) => i.to_string(),
            Value::Int4(i) => i.to_string(),
            Value::Int8(i) => i.to_string(),
            Value::Float4(f) => {
                if !f.is_finite() {
                    return Err(Error::sql_state(
                        "22003",
                        format!("numeric value {f} is outside the canonical partition_hash_v1 domain"),
                    ));
                }
                f.to_string()
            }
            Value::Float8(f) => {
                if !f.is_finite() {
                    return Err(Error::sql_state(
                        "22003",
                        format!("numeric value {f} is outside the canonical partition_hash_v1 domain"),
                    ));
                }
                f.to_string()
            }
            _ => {
                let ev = Evaluator::new(std::sync::Arc::new(crate::Schema { columns: Vec::new() }));
                match ev.cast_value(value.clone(), &DataType::Numeric)? {
                    Value::Numeric(s) => s,
                    other => other.to_string(),
                }
            }
        };
        return parse_canonical_decimal(&text).map(KeyDatum::Numeric);
    }
    KeyDatum::from_value(value, data_type)
}

/// Lower bare non-integer numeric literals inside `hdb_shard_slot` and
/// `hdb_shard_key_bytes` as `Value::Numeric` (PostgreSQL types `1.5` as `numeric`,
/// whereas `Planner::number_literal_to_value` defaults bare decimals to `Float8`).
pub(crate) fn lower_untyped_decimal_arg(expr: &sqlparser::ast::Expr) -> Option<LogicalExpr> {
    use sqlparser::ast::{Expr, UnaryOperator, Value as AstValue};
    match expr {
        Expr::Nested(inner) => lower_untyped_decimal_arg(inner),
        Expr::Value(AstValue::Number(n, _)) => {
            if n.parse::<i64>().is_ok() {
                None
            } else {
                Some(LogicalExpr::Literal(Value::Numeric(n.clone())))
            }
        }
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } => {
            if let Expr::Value(AstValue::Number(n, _)) = inner.as_ref() {
                let signed = format!("-{n}");
                if signed.parse::<i64>().is_ok() {
                    None
                } else {
                    Some(LogicalExpr::Literal(Value::Numeric(signed)))
                }
            } else {
                None
            }
        }
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr: inner,
        } => lower_untyped_decimal_arg(inner),
        _ => None,
    }
}

/// True when `fun_name` (qualified or bare) is `hdb_shard_slot` or `hdb_shard_key_bytes`.
pub(crate) fn takes_own_typed_variadic(fun_name: &str) -> bool {
    let lower = fun_name.to_ascii_lowercase();
    let bare = lower.strip_prefix("pg_catalog.").unwrap_or(&lower);
    matches!(bare, "hdb_shard_slot" | "hdb_shard_key_bytes")
}

/// Parse a SQL type token (for type-signature CSV calls to `hdb_shard_slot_for`).
pub fn parse_type_token(token: &str) -> Option<DataType> {
    let t = token.trim().to_ascii_lowercase();
    if let Some(inner) = t
        .strip_prefix("char(")
        .or_else(|| t.strip_prefix("character("))
        .and_then(|r| r.strip_suffix(')'))
    {
        let len = inner.trim().parse::<usize>().ok()?;
        return Some(DataType::Char(len));
    }
    if let Some(inner) = t
        .strip_prefix("varchar(")
        .or_else(|| t.strip_prefix("character varying("))
        .and_then(|r| r.strip_suffix(')'))
    {
        let len = inner.trim().parse::<usize>().ok()?;
        return Some(DataType::Varchar(Some(len)));
    }
    match t.as_str() {
        "bool" | "boolean" => Some(DataType::Boolean),
        "int2" | "smallint" | "smallserial" => Some(DataType::Int2),
        "int" | "int4" | "integer" | "serial" => Some(DataType::Int4),
        "int8" | "bigint" | "bigserial" => Some(DataType::Int8),
        "float4" | "real" => Some(DataType::Float4),
        "float8" | "double" | "double precision" => Some(DataType::Float8),
        "numeric" | "decimal" => Some(DataType::Numeric),
        "text" => Some(DataType::Text),
        "varchar" | "character varying" => Some(DataType::Varchar(None)),
        "char" | "character" | "bpchar" => Some(DataType::Char(1)),
        "bytea" | "bytes" | "blob" => Some(DataType::Bytea),
        "date" => Some(DataType::Date),
        "time" | "time without time zone" => Some(DataType::Time),
        "timestamp" | "timestamp without time zone" => Some(DataType::Timestamp),
        "timestamptz" | "timestamp with time zone" => Some(DataType::Timestamptz),
        "uuid" => Some(DataType::Uuid),
        _ => None,
    }
}

fn parse_type_csv(spec: &str) -> Option<Vec<DataType>> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut out = Vec::new();
    for part in trimmed.split(',') {
        out.push(parse_type_token(part)?);
    }
    Some(out)
}

fn cast_target_of(expr: &LogicalExpr) -> Option<&DataType> {
    match expr {
        LogicalExpr::Cast { data_type, .. } => Some(data_type),
        _ => None,
    }
}

/// Evaluate `hdb_shard_slot`, `hdb_shard_key_bytes`, or `hdb_shard_slot_for`.
pub(crate) fn evaluate_function(
    evaluator: &Evaluator,
    fun_dispatch: &str,
    args: &[LogicalExpr],
    tuple: &Tuple,
) -> Option<Result<Value>> {
    match fun_dispatch {
        "hdb_shard_slot" => Some(eval_own_args(evaluator, args, tuple).map(|d| Value::Int4(i32::from(slot_of(&d))))),
        "hdb_shard_key_bytes" => Some(eval_own_args(evaluator, args, tuple).map(|d| Value::Bytes(canonical_bytes(&d)))),
        "hdb_shard_slot_for" => Some(eval_for_target(evaluator, args, tuple, false)),
        "hdb_shard_key_bytes_for" => Some(eval_for_target(evaluator, args, tuple, true)),
        _ => None,
    }
}

fn eval_own_args(evaluator: &Evaluator, args: &[LogicalExpr], tuple: &Tuple) -> Result<Vec<KeyDatum>> {
    if args.is_empty() {
        return Err(Error::sql_state(
            "42883",
            "function hdb_shard_slot requires at least one argument",
        ));
    }
    let mut datums = Vec::with_capacity(args.len());
    for arg in args {
        let val = evaluator.evaluate(arg, tuple)?;
        datums.push(datum_from_own_value(&val, cast_target_of(arg))?);
    }
    Ok(datums)
}

fn eval_for_target(evaluator: &Evaluator, args: &[LogicalExpr], tuple: &Tuple, return_bytes: bool) -> Result<Value> {
    let Some((first_expr, key_exprs)) = args.split_first() else {
        return Err(Error::sql_state(
            "42883",
            "function hdb_shard_slot_for(text, variadic any) requires a table name and at least one key value",
        ));
    };
    let target_val = evaluator.evaluate(first_expr, tuple)?;
    let target = match target_val {
        Value::String(s) => s,
        Value::Null => {
            return Err(Error::sql_state(
                "22023",
                "table name in hdb_shard_slot_for cannot be NULL",
            ))
        }
        other => other.to_string(),
    };

    let key_types = resolve_target_key_types(&target)?;
    if key_exprs.len() != key_types.len() {
        return Err(Error::sql_state(
            "22023",
            format!(
                "hdb_shard_slot_for(\"{target}\") expects {} key argument(s), got {}",
                key_types.len(),
                key_exprs.len()
            ),
        ));
    }
    let mut datums = Vec::with_capacity(key_exprs.len());
    for (expr, dt) in key_exprs.iter().zip(key_types.iter()) {
        let val = evaluator.evaluate(expr, tuple)?;
        datums.push(datum_for_column(&val, dt)?);
    }
    if return_bytes {
        Ok(Value::Bytes(canonical_bytes(&datums)))
    } else {
        Ok(Value::Int4(i32::from(slot_of(&datums))))
    }
}

fn resolve_target_key_types(target: &str) -> Result<Vec<DataType>> {
    // 1. Check real table in current engine catalog first (resolving schema/quotes).
    if let Some(engine) = crate::sql::sequences::current_engine() {
        let clean = normalize_table_ident(target);
        if engine.catalog().table_exists(&clean).unwrap_or(false) {
            let Some(info) = crate::storage::shard_catalog::shard_key_info(&engine, &clean)? else {
                return Err(Error::sql_state(
                    "42809",
                    format!("table \"{clean}\" does not declare a SHARD KEY"),
                ));
            };
            return Ok(info.key_types.clone());
        }
    }
    // 2. Support comma-separated SQL type signature (e.g. 'bigint,text') when no table matches.
    if let Some(types) = parse_type_csv(target) {
        return Ok(types);
    }
    Err(Error::query_execution(format!("Table '{target}' does not exist")))
}

fn normalize_table_ident(raw: &str) -> String {
    let trimmed = raw.trim();
    let parts: Vec<String> = trimmed
        .split('.')
        .map(|p| p.trim().trim_matches('"').to_ascii_lowercase())
        .collect();
    match parts.as_slice() {
        [schema, table] if schema == "public" => table.clone(),
        [schema, table] => format!("{schema}.{table}"),
        [table] => table.clone(),
        _ => trimmed.trim_matches('"').to_string(),
    }
}
