//! Design B reference-table helpers (`hdb_table_digest` and `hdb_reference_expect`).

use crate::sql::partition::xxh64;

use super::errors::{reference_digest_mismatch, reference_version_mismatch};
use super::guard::slot_for_tuple;
use super::pins::allow_foreign_slots_enabled;
use crate::privileges::gate;
use crate::sql::logical_plan::LogicalExpr;
use crate::sql::Evaluator;
use crate::storage::shard_catalog::{self, TableShardClass};
use crate::storage::StorageEngine;
use crate::{Error, Result, Tuple, Value};

/// Compute the deterministic order-independent content digest `"<row_count>:<xor_xxh64_hex16>"`
/// across all visible rows of `table` on `engine`.
pub fn compute_table_digest(engine: &StorageEngine, raw_table: &str) -> Result<String> {
    let table = normalize_relation_name(raw_table);
    gate::check_relation(engine, table, "SELECT", &[])?;
    if !engine.catalog().table_exists(table)? {
        return Err(Error::sql_state(
            "42P01",
            format!("relation \"{table}\" does not exist"),
        ));
    }
    let schema = engine.catalog().get_table_schema(table)?;
    let rows = crate::sql::udf_bridge::with_matching_caller_transaction(engine.instance_id(), |caller_txn| {
        if let Some(view) = engine.branch_view()? {
            return view.scan(caller_txn, table, &schema);
        }
        let base = engine.scan_table_branch_aware_with_schema(table, &schema)?;
        if let Some(txn) = caller_txn {
            txn.merge_with_write_set_shaped(table, base, &engine.row_shape(table, schema.columns.len())?)
        } else {
            Ok(base)
        }
    })?;

    let shard_filter = if engine.shard_state().is_sharded_node() && !allow_foreign_slots_enabled() {
        match shard_catalog::table_shard_class(engine, table)? {
            TableShardClass::Sharded(info) => Some((info, engine.shard_state().map.load())),
            _ => None,
        }
    } else {
        None
    };

    let mut count: u64 = 0;
    let mut xor_digest: u64 = 0;
    let mut buf = Vec::with_capacity(128);

    for row in &rows {
        if let Some((ref info, ref map_view)) = shard_filter {
            if map_view.version == 0 || !map_view.confirmed {
                continue;
            }
            let slot = slot_for_tuple(info, row)?;
            if !map_view.slot_state(slot).is_served() {
                continue;
            }
        }
        buf.clear();
        encode_row_canonical_for_digest(&row.values, &mut buf);
        xor_digest ^= xxh64(&buf, 0);
        count = count.saturating_add(1);
    }

    Ok(format!("{count}:{xor_digest:016x}"))
}

fn encode_row_canonical_for_digest(values: &[Value], out: &mut Vec<u8>) {
    out.extend_from_slice(&(values.len() as u32).to_be_bytes());
    for v in values {
        encode_value_for_digest(v, out);
    }
}

fn encode_value_for_digest(val: &Value, out: &mut Vec<u8>) {
    match val {
        Value::Null => out.push(0x00),
        Value::Boolean(b) => {
            out.push(0x01);
            out.push(u8::from(*b));
        }
        Value::Int2(i) => {
            out.push(0x02);
            out.extend_from_slice(&i64::from(*i).to_be_bytes());
        }
        Value::Int4(i) => {
            out.push(0x02);
            out.extend_from_slice(&i64::from(*i).to_be_bytes());
        }
        Value::Int8(i) => {
            out.push(0x02);
            out.extend_from_slice(&i.to_be_bytes());
        }
        Value::Float4(f) => {
            out.push(0x03);
            let norm = if f.is_nan() {
                f64::NAN.to_bits()
            } else if *f == 0.0 {
                0.0f64.to_bits()
            } else {
                f64::from(*f).to_bits()
            };
            out.extend_from_slice(&norm.to_be_bytes());
        }
        Value::Float8(f) => {
            out.push(0x03);
            let norm = if f.is_nan() {
                f64::NAN.to_bits()
            } else if *f == 0.0 {
                0.0f64.to_bits()
            } else {
                f.to_bits()
            };
            out.extend_from_slice(&norm.to_be_bytes());
        }
        Value::Numeric(s) => {
            out.push(0x04);
            let norm = super::hash::parse_canonical_decimal(s)
                .map(|d| d.to_string())
                .unwrap_or_else(|_| s.trim().to_string());
            out.extend_from_slice(&(norm.len() as u32).to_be_bytes());
            out.extend_from_slice(norm.as_bytes());
        }
        Value::String(s) | Value::Json(s) => {
            out.push(0x05);
            out.extend_from_slice(&(s.len() as u32).to_be_bytes());
            out.extend_from_slice(s.as_bytes());
        }
        Value::Bytes(b) => {
            out.push(0x06);
            out.extend_from_slice(&(b.len() as u32).to_be_bytes());
            out.extend_from_slice(b);
        }
        Value::Uuid(u) => {
            out.push(0x07);
            out.extend_from_slice(u.as_bytes());
        }
        Value::Date(d) => {
            use chrono::Datelike;
            out.push(0x08);
            out.extend_from_slice(&d.num_days_from_ce().to_be_bytes());
        }
        Value::Time(t) => {
            use chrono::Timelike;
            out.push(0x09);
            let micros = i64::from(t.num_seconds_from_midnight()) * 1_000_000 + i64::from(t.nanosecond() / 1_000);
            out.extend_from_slice(&micros.to_be_bytes());
        }
        Value::Timestamp(ts) => {
            out.push(0x0A);
            out.extend_from_slice(&ts.timestamp_micros().to_be_bytes());
        }
        Value::Interval(iv) => {
            out.push(0x0B);
            let s = iv.to_string();
            out.extend_from_slice(&(s.len() as u32).to_be_bytes());
            out.extend_from_slice(s.as_bytes());
        }
        Value::Array(items) => {
            out.push(0x0C);
            out.extend_from_slice(&(items.len() as u32).to_be_bytes());
            for item in items {
                encode_value_for_digest(item, out);
            }
        }
        other => {
            out.push(0x0F);
            let s = other.to_string();
            out.extend_from_slice(&(s.len() as u32).to_be_bytes());
            out.extend_from_slice(s.as_bytes());
        }
    }
}

/// Evaluate `hdb_table_digest(table_name)`.
pub(crate) fn eval_table_digest(evaluator: &Evaluator, args: &[LogicalExpr], tuple: &Tuple) -> Result<Value> {
    let [table_expr] = args else {
        return Err(Error::sql_state(
            "42883",
            "function hdb_table_digest(text) requires 1 argument",
        ));
    };
    let val = evaluator.evaluate(table_expr, tuple)?;
    if matches!(val, Value::Null) {
        return Ok(Value::Null);
    }
    let Value::String(table_name) = val else {
        return Err(Error::sql_state(
            "42883",
            format!("function hdb_table_digest({}) does not exist", val.data_type()),
        ));
    };
    let Some(engine) = crate::sql::sequences::current_engine() else {
        return Err(Error::sql_state(
            "55000",
            "hdb_table_digest requires an attached storage engine",
        ));
    };
    compute_table_digest(&engine, &table_name).map(Value::String)
}

/// Evaluate `hdb_reference_expect(table_name, expected_version_or_digest)`.
///
/// Accepts either:
/// - an integer `content_version` (`SELECT hdb_reference_expect('countries', 3)`), or
/// - a `"<row_count>:<hex>"` digest string (`SELECT hdb_reference_expect('countries', '2:...')`),
/// raising `HD003` (`DETAIL: reference_version=<actual>`) when the table has drifted.
pub(crate) fn eval_reference_expect(evaluator: &Evaluator, args: &[LogicalExpr], tuple: &Tuple) -> Result<Value> {
    let [table_expr, expected_expr] = args else {
        return Err(Error::sql_state(
            "42883",
            "function hdb_reference_expect(text, any) requires 2 arguments",
        ));
    };
    let table_val = evaluator.evaluate(table_expr, tuple)?;
    let expected_val = evaluator.evaluate(expected_expr, tuple)?;
    if matches!(table_val, Value::Null) || matches!(expected_val, Value::Null) {
        return Ok(Value::Null);
    }
    let Value::String(raw_table) = table_val else {
        return Err(Error::sql_state(
            "42883",
            format!(
                "function hdb_reference_expect({}, {}) does not exist",
                table_val.data_type(),
                expected_val.data_type()
            ),
        ));
    };
    let Some(engine) = crate::sql::sequences::current_engine() else {
        return Err(Error::sql_state(
            "55000",
            "hdb_reference_expect requires an attached storage engine",
        ));
    };
    let table = normalize_relation_name(&raw_table);
    gate::check_relation(&engine, table, "SELECT", &[])?;
    if !engine.catalog().table_exists(table)? {
        return Err(Error::sql_state(
            "42P01",
            format!("relation \"{table}\" does not exist"),
        ));
    }
    let root = shard_catalog::root_table_of(&engine, table)?;
    let actual_ver = shard_catalog::reference_version(&engine, &root)?.content_version;

    match expected_val {
        Value::Int2(i) if i >= 0 => {
            let exp = i as u64;
            if actual_ver != exp {
                return Err(reference_version_mismatch(&root, exp, actual_ver));
            }
            Ok(Value::Boolean(true))
        }
        Value::Int4(i) if i >= 0 => {
            let exp = i as u64;
            if actual_ver != exp {
                return Err(reference_version_mismatch(&root, exp, actual_ver));
            }
            Ok(Value::Boolean(true))
        }
        Value::Int8(i) if i >= 0 => {
            let exp = i as u64;
            if actual_ver != exp {
                return Err(reference_version_mismatch(&root, exp, actual_ver));
            }
            Ok(Value::Boolean(true))
        }
        Value::Int2(_) | Value::Int4(_) | Value::Int8(_) => Err(Error::sql_state(
            "22023",
            "expected reference version must be non-negative",
        )),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.contains(':') {
                let actual_digest = compute_table_digest(&engine, table)?;
                if !actual_digest.eq_ignore_ascii_case(trimmed) {
                    return Err(reference_digest_mismatch(&root, trimmed, &actual_digest, actual_ver));
                }
                Ok(Value::Boolean(true))
            } else if let Ok(exp) = trimmed.parse::<u64>() {
                if actual_ver != exp {
                    return Err(reference_version_mismatch(&root, exp, actual_ver));
                }
                Ok(Value::Boolean(true))
            } else {
                // Treat any other string as an expected digest string and compare against actual digest.
                let actual_digest = compute_table_digest(&engine, table)?;
                if !actual_digest.eq_ignore_ascii_case(trimmed) {
                    return Err(reference_digest_mismatch(&root, trimmed, &actual_digest, actual_ver));
                }
                Ok(Value::Boolean(true))
            }
        }
        other => Err(Error::sql_state(
            "42883",
            format!(
                "function hdb_reference_expect(text, {}) does not exist",
                other.data_type()
            ),
        )),
    }
}

fn normalize_relation_name(raw: &str) -> &str {
    let trimmed = raw.trim().trim_matches('"');
    trimmed.strip_prefix("public.").unwrap_or(trimmed).trim_matches('"')
}
