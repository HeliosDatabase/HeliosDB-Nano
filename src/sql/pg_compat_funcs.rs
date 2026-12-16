//! PostgreSQL compatibility scalar and temporal series functions.
//!
//! Provides PostgreSQL-compatible array, regular expression, formatting,
//! identifier/literal quoting, encoding, mathematical, system, and GUC
//! functions, plus temporal `generate_series` for `DATE` and
//! `TIMESTAMP`/`TIMESTAMPTZ` ranges.

use base64::Engine as _;
use chrono::{DateTime, Datelike, Duration, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use regex::{Regex, RegexBuilder};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::OnceLock;

use crate::{Column, ColumnStorageMode, DataType, Error, Result, Schema, Tuple, Value};

const MAX_SERIES_ROWS: usize = 1_000_000;
const MAX_ARRAY_FILL_ELEMENTS: usize = 1_000_000;
const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;
const MICROS_PER_WEEK: i64 = 7 * MICROS_PER_DAY;

static POSTMASTER_START_TIME: OnceLock<DateTime<Utc>> = OnceLock::new();
static TXID_FALLBACK_COUNTER: AtomicI64 = AtomicI64::new(1);

fn postmaster_start_time() -> DateTime<Utc> {
    *POSTMASTER_START_TIME.get_or_init(Utc::now)
}

/// Strip an optional `pg_catalog.` schema qualifier (ASCII case-insensitive).
fn strip_pg_catalog(name_lower: &str) -> String {
    let lower = name_lower.to_ascii_lowercase();
    lower.strip_prefix("pg_catalog.").unwrap_or(&lower).to_string()
}

/// Returns `true` if `name_lower` (with optional `pg_catalog.` prefix) is a
/// scalar compatibility function handled by [`eval_pg_compat_function`].
pub fn is_pg_compat_function(name_lower: &str) -> bool {
    infer_pg_compat_return_type(name_lower).is_some()
}

/// Infer the SQL return [`DataType`] for a PostgreSQL compatibility function.
pub fn infer_pg_compat_return_type(name_lower: &str) -> Option<DataType> {
    match strip_pg_catalog(name_lower).as_str() {
        "array_positions" => Some(DataType::Array(Box::new(DataType::Int4))),
        "array_ndims" | "regexp_count" | "regexp_instr" | "ascii" | "width_bucket" | "scale" | "min_scale"
        | "num_nonnulls" | "num_nulls" | "pg_column_size" => Some(DataType::Int4),
        "uuid_extract_version" => Some(DataType::Int2),
        "uuidv7" | "uuidv4" => Some(DataType::Uuid),
        "gcd" | "lcm" | "txid_current" | "pg_current_xact_id" => Some(DataType::Int8),
        "factorial" | "trim_scale" | "div" => Some(DataType::Numeric),
        "sind" | "cosd" | "tand" => Some(DataType::Float8),
        "starts_with" | "isfinite" | "pg_input_is_valid" => Some(DataType::Boolean),
        "decode" => Some(DataType::Bytea),
        "pg_conf_load_time" | "pg_postmaster_start_time" | "uuid_extract_timestamp" | "date_bin" => {
            Some(DataType::Timestamptz)
        }
        "array_dims" | "regexp_substr" | "format" | "quote_ident" | "quote_literal" | "quote_nullable" | "chr"
        | "translate" | "overlay" | "md5" | "to_hex" | "encode" | "pg_current_logfile" | "set_config"
        | "pg_input_error_info" | "helios.pipe_sql" | "pipe_sql" => Some(DataType::Text),
        "trim_array" | "array_fill" | "array_sort" | "array_reverse" | "array_shuffle" | "array_sample"
        | "string_to_table" | "regexp_match" | "regexp_matches" | "parse_ident" => {
            Some(DataType::Array(Box::new(DataType::Text)))
        }
        _ => None,
    }
}

/// Evaluate a PostgreSQL compatibility scalar function.
///
/// Returns `None` if `name_lower` is not handled by this module.
pub fn eval_pg_compat_function(name_lower: &str, args: &[Value]) -> Option<Result<Value>> {
    let bare = strip_pg_catalog(name_lower);
    let res = match bare.as_str() {
        "array_positions" => eval_array_positions(args),
        "array_ndims" => eval_array_ndims(args),
        "array_dims" => eval_array_dims(args),
        "trim_array" => eval_trim_array(args),
        "array_fill" => eval_array_fill(args),
        "array_sort" => eval_array_sort(args),
        "array_reverse" => eval_array_reverse(args),
        "array_shuffle" => eval_array_shuffle(args),
        "array_sample" => eval_array_sample(args),
        "uuidv7" => eval_uuidv7(args),
        "uuidv4" => eval_uuidv4(args),
        "uuid_extract_version" => eval_uuid_extract_version(args),
        "uuid_extract_timestamp" => eval_uuid_extract_timestamp(args),
        "date_bin" => eval_date_bin(args),
        "string_to_table" => eval_string_to_table(args),
        "regexp_count" => eval_regexp_count(args),
        "regexp_instr" => eval_regexp_instr(args),
        "regexp_substr" => eval_regexp_substr(args),
        "regexp_match" => eval_regexp_match(args),
        "regexp_matches" => eval_regexp_matches(args),
        "format" => eval_format(args),
        "quote_ident" => eval_quote_ident(args),
        "quote_literal" => eval_quote_literal(args),
        "quote_nullable" => eval_quote_nullable(args),
        "parse_ident" => eval_parse_ident(args),
        "starts_with" => eval_starts_with(args),
        "chr" => eval_chr(args),
        "ascii" => eval_ascii(args),
        "translate" => eval_translate(args),
        "overlay" => eval_overlay(args),
        "md5" => eval_md5(args),
        "to_hex" => eval_to_hex(args),
        "encode" => eval_encode(args),
        "decode" => eval_decode(args),
        "width_bucket" => eval_width_bucket(args),
        "gcd" => eval_gcd(args),
        "lcm" => eval_lcm(args),
        "factorial" => eval_factorial(args),
        "scale" => eval_scale(args),
        "min_scale" => eval_min_scale(args),
        "trim_scale" => eval_trim_scale(args),
        "div" => eval_div(args),
        "sind" => eval_trig_deg(args, TrigOp::Sin),
        "cosd" => eval_trig_deg(args, TrigOp::Cos),
        "tand" => eval_trig_deg(args, TrigOp::Tan),
        "isfinite" => eval_isfinite(args),
        "num_nonnulls" => Ok(eval_num_nonnulls(args)),
        "num_nulls" => Ok(eval_num_nulls(args)),
        "pg_column_size" => eval_pg_column_size(args),
        "pg_current_logfile" => eval_pg_current_logfile(args),
        "pg_conf_load_time" | "pg_postmaster_start_time" => eval_server_start_time(args),
        "txid_current" | "pg_current_xact_id" => eval_txid_current(args),
        "set_config" => eval_set_config(args),
        "pg_input_is_valid" => eval_pg_input_is_valid(args),
        "pg_input_error_info" => eval_pg_input_error_info(args),
        "helios.pipe_sql" | "pipe_sql" => eval_pipe_sql(args),
        _ => return None,
    };
    Some(res)
}

/// Evaluate `generate_series(start, stop, step)` for `Date` and `Timestamp`/`Timestamptz`.
///
/// Returns `None` when the arguments are not temporal values so integer
/// `generate_series` stays untouched.
pub fn eval_temporal_generate_series(args: &[Value]) -> Option<Result<(Schema, Vec<Tuple>)>> {
    let first = args.first();
    let second = args.get(1);
    let is_temporal_arg = |v: &Value| matches!(v, Value::Date(_) | Value::Timestamp(_));
    let is_int_arg = |v: &Value| matches!(v, Value::Int2(_) | Value::Int4(_) | Value::Int8(_));

    if first.is_some_and(is_int_arg) || second.is_some_and(is_int_arg) {
        return None;
    }

    let has_temporal = first.is_some_and(is_temporal_arg) || second.is_some_and(is_temporal_arg);
    if !has_temporal {
        return None;
    }

    Some(eval_temporal_generate_series_inner(args))
}

#[derive(Clone, Copy)]
struct ParsedInterval {
    months: i64,
    micros: i64,
}

fn eval_temporal_generate_series_inner(args: &[Value]) -> Result<(Schema, Vec<Tuple>)> {
    if args.len() != 3 {
        return Err(Error::sql_state(
            "42883",
            "generate_series(timestamp/date, timestamp/date, interval) requires 3 arguments",
        ));
    }

    let schema = Schema {
        columns: vec![Column {
            name: "generate_series".to_string(),
            data_type: DataType::Timestamp,
            nullable: false,
            primary_key: false,
            source_table: Some("generate_series".to_string()),
            source_table_name: Some("generate_series".to_string()),
            default_expr: None,
            unique: false,
            storage_mode: ColumnStorageMode::Default,
        }],
    };

    let (Some(start_arg), Some(stop_arg), Some(step_arg)) = (args.first(), args.get(1), args.get(2)) else {
        return Err(Error::sql_state("42883", "generate_series requires 3 arguments"));
    };

    if matches!(start_arg, Value::Null) || matches!(stop_arg, Value::Null) || matches!(step_arg, Value::Null) {
        return Ok((schema, Vec::new()));
    }

    let start = value_to_utc_timestamp(start_arg)?;
    let stop = value_to_utc_timestamp(stop_arg)?;
    let step = parse_interval_arg(step_arg)?;

    if step.months == 0 && step.micros == 0 {
        return Err(Error::sql_state("22023", "step size cannot equal zero"));
    }

    let approx_sign = i128::from(step.months) * 30 * i128::from(MICROS_PER_DAY) + i128::from(step.micros);
    let forward = match approx_sign.cmp(&0) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Less => false,
        std::cmp::Ordering::Equal => {
            let probe = advance_timestamp(start, step, 1)?;
            if probe == start {
                return Err(Error::sql_state("22023", "step size cannot equal zero"));
            }
            probe > start
        }
    };

    if (forward && start > stop) || (!forward && start < stop) {
        return Ok((schema, Vec::new()));
    }

    let mut rows = Vec::new();
    let mut step_idx = 0_i64;
    loop {
        let current = advance_timestamp(start, step, step_idx)?;
        if (forward && current > stop) || (!forward && current < stop) {
            break;
        }
        if rows.len() >= MAX_SERIES_ROWS {
            return Err(Error::sql_state(
                "54000",
                format!("generate_series exceeded maximum of {MAX_SERIES_ROWS} rows"),
            ));
        }
        rows.push(Tuple::new(vec![Value::Timestamp(current)]));
        step_idx = step_idx
            .checked_add(1)
            .ok_or_else(|| Error::sql_state("22008", "timestamp out of range"))?;
    }

    Ok((schema, rows))
}

fn value_to_utc_timestamp(val: &Value) -> Result<DateTime<Utc>> {
    value_to_utc_timestamp_for(val, "generate_series")
}

fn value_to_utc_timestamp_for(val: &Value, fn_name: &str) -> Result<DateTime<Utc>> {
    match val {
        Value::Timestamp(ts) => Ok(*ts),
        Value::Date(d) => {
            let ndt = NaiveDateTime::new(*d, NaiveTime::MIN);
            Ok(DateTime::from_naive_utc_and_offset(ndt, Utc))
        }
        Value::String(s) => parse_temporal_string(s),
        other => Err(Error::sql_state(
            "42883",
            format!("expected date or timestamp in {fn_name}, got {other:?}"),
        )),
    }
}

fn parse_temporal_string(s: &str) -> Result<DateTime<Utc>> {
    let trimmed = s.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(dt.with_timezone(&Utc));
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f%#z",
        "%Y-%m-%d %H:%M:%S%#z",
        "%Y-%m-%dT%H:%M:%S%.f%#z",
        "%Y-%m-%dT%H:%M:%S%#z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(trimmed, fmt) {
            return Ok(dt.with_timezone(&Utc));
        }
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            return Ok(DateTime::from_naive_utc_and_offset(ndt, Utc));
        }
    }
    if let Ok(d) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        let ndt = NaiveDateTime::new(d, NaiveTime::MIN);
        return Ok(DateTime::from_naive_utc_and_offset(ndt, Utc));
    }
    Err(Error::sql_state(
        "22007",
        format!("invalid input syntax for type timestamp: \"{trimmed}\""),
    ))
}

fn parse_interval_arg(val: &Value) -> Result<ParsedInterval> {
    parse_interval_arg_for(val, "generate_series")
}

fn parse_interval_arg_for(val: &Value, fn_name: &str) -> Result<ParsedInterval> {
    match val {
        Value::Interval(us) => Ok(ParsedInterval { months: 0, micros: *us }),
        Value::String(s) => parse_pg_interval_str(s),
        other => Err(Error::sql_state(
            "42883",
            format!("expected interval in {fn_name}, got {other:?}"),
        )),
    }
}

fn parse_pg_interval_str(raw: &str) -> Result<ParsedInterval> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Error::sql_state(
            "22007",
            "invalid input syntax for type interval: \"\"",
        ));
    }

    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    let mut months: i64 = 0;
    let mut micros: i64 = 0;
    let mut idx = 0_usize;

    while idx < tokens.len() {
        let tok = tokens
            .get(idx)
            .copied()
            .ok_or_else(|| Error::sql_state("22007", "invalid input syntax for type interval"))?;

        if tok.contains(':') {
            let hms_us = parse_hms_micros(tok)?;
            micros = micros
                .checked_add(hms_us)
                .ok_or_else(|| Error::sql_state("22015", "interval out of range"))?;
            idx += 1;
            continue;
        }

        let amount: f64 = tok
            .parse()
            .map_err(|_| Error::sql_state("22007", format!("invalid input syntax for type interval: \"{raw}\"")))?;

        let Some(unit) = tokens.get(idx + 1).copied() else {
            if amount.total_cmp(&0.0).is_eq() {
                idx += 1;
                continue;
            }
            return Err(Error::sql_state(
                "22007",
                format!("invalid input syntax for type interval: \"{raw}\""),
            ));
        };

        let unit_lower = unit.to_ascii_lowercase();
        let unit_norm = match unit_lower.as_str() {
            "ms" | "us" | "mons" => unit_lower.as_str(),
            _ => unit_lower.trim_end_matches('s'),
        };

        match unit_norm {
            "y" | "yr" | "year" => {
                let total_months = amount * 12.0;
                add_fractional_months(&mut months, &mut micros, total_months)?;
            }
            "mon" | "mons" | "month" => {
                add_fractional_months(&mut months, &mut micros, amount)?;
            }
            "w" | "week" => {
                add_scaled_micros(&mut micros, amount, MICROS_PER_WEEK)?;
            }
            "d" | "day" => {
                add_scaled_micros(&mut micros, amount, MICROS_PER_DAY)?;
            }
            "h" | "hr" | "hour" => {
                add_scaled_micros(&mut micros, amount, MICROS_PER_HOUR)?;
            }
            "m" | "min" | "minute" => {
                add_scaled_micros(&mut micros, amount, MICROS_PER_MINUTE)?;
            }
            "s" | "sec" | "second" => {
                add_scaled_micros(&mut micros, amount, MICROS_PER_SECOND)?;
            }
            "ms" | "msec" | "millisecond" => {
                add_scaled_micros(&mut micros, amount, 1_000)?;
            }
            "us" | "usec" | "microsecond" => {
                add_scaled_micros(&mut micros, amount, 1)?;
            }
            _ => {
                return Err(Error::sql_state(
                    "22007",
                    format!("invalid input syntax for type interval: \"{raw}\""),
                ));
            }
        }
        idx += 2;
    }

    Ok(ParsedInterval { months, micros })
}

fn add_fractional_months(months: &mut i64, micros: &mut i64, amount: f64) -> Result<()> {
    if !amount.is_finite() {
        return Err(Error::sql_state("22015", "interval out of range"));
    }
    let whole = amount.trunc();
    let frac = amount - whole;
    let whole_i64 = f64_to_i64_checked(whole)?;
    *months = months
        .checked_add(whole_i64)
        .ok_or_else(|| Error::sql_state("22015", "interval out of range"))?;
    if !frac.total_cmp(&0.0).is_eq() {
        add_scaled_micros(micros, frac, 30 * MICROS_PER_DAY)?;
    }
    Ok(())
}

fn add_scaled_micros(micros: &mut i64, amount: f64, scale: i64) -> Result<()> {
    let dec = Decimal::try_from(amount).map_err(|_| Error::sql_state("22015", "interval out of range"))?;
    let scaled = dec
        .checked_mul(Decimal::from(scale))
        .ok_or_else(|| Error::sql_state("22015", "interval out of range"))?;
    let delta = scaled
        .round()
        .to_i64()
        .ok_or_else(|| Error::sql_state("22015", "interval out of range"))?;
    *micros = micros
        .checked_add(delta)
        .ok_or_else(|| Error::sql_state("22015", "interval out of range"))?;
    Ok(())
}

fn f64_to_i64_checked(val: f64) -> Result<i64> {
    Decimal::try_from(val)
        .ok()
        .and_then(|d| d.trunc().to_i64())
        .ok_or_else(|| Error::sql_state("22015", "interval out of range"))
}

fn parse_hms_micros(tok: &str) -> Result<i64> {
    let (sign, rest) = if let Some(s) = tok.strip_prefix('-') {
        (-1_i64, s)
    } else if let Some(s) = tok.strip_prefix('+') {
        (1_i64, s)
    } else {
        (1_i64, tok)
    };
    let parts: Vec<&str> = rest.split(':').collect();
    if parts.len() != 2 && parts.len() != 3 {
        return Err(Error::sql_state(
            "22007",
            format!("invalid input syntax for type interval: \"{tok}\""),
        ));
    }
    let hours: i64 = parts
        .first()
        .and_then(|p| p.parse().ok())
        .ok_or_else(|| Error::sql_state("22007", format!("invalid interval hours: \"{tok}\"")))?;
    let mins: i64 = parts
        .get(1)
        .and_then(|p| p.parse().ok())
        .ok_or_else(|| Error::sql_state("22007", format!("invalid interval minutes: \"{tok}\"")))?;
    let secs_f64: f64 = match parts.get(2) {
        Some(s) => s
            .parse()
            .map_err(|_| Error::sql_state("22007", format!("invalid interval seconds: \"{tok}\"")))?,
        None => 0.0,
    };
    let sec_us = Decimal::try_from(secs_f64)
        .ok()
        .and_then(|d| d.checked_mul(Decimal::from(MICROS_PER_SECOND)))
        .and_then(|d| d.round().to_i64())
        .ok_or_else(|| Error::sql_state("22015", "interval out of range"))?;
    let total = hours
        .checked_mul(MICROS_PER_HOUR)
        .and_then(|h| mins.checked_mul(MICROS_PER_MINUTE).and_then(|m| h.checked_add(m)))
        .and_then(|hm| hm.checked_add(sec_us))
        .and_then(|t| t.checked_mul(sign))
        .ok_or_else(|| Error::sql_state("22015", "interval out of range"))?;
    Ok(total)
}

const fn is_leap_year(year: i32) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

const fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

fn add_months_to_date(date: NaiveDate, delta_months: i64) -> Option<NaiveDate> {
    let total_months = i64::from(date.year())
        .checked_mul(12)?
        .checked_add(i64::from(date.month0()))?
        .checked_add(delta_months)?;
    let new_year = i32::try_from(total_months.div_euclid(12)).ok()?;
    let new_month = u32::try_from(total_months.rem_euclid(12)).ok()? + 1;
    let max_day = days_in_month(new_year, new_month);
    let new_day = date.day().min(max_day);
    NaiveDate::from_ymd_opt(new_year, new_month, new_day)
}

fn advance_timestamp(start: DateTime<Utc>, step: ParsedInterval, step_idx: i64) -> Result<DateTime<Utc>> {
    let total_months = step
        .months
        .checked_mul(step_idx)
        .ok_or_else(|| Error::sql_state("22008", "timestamp out of range"))?;
    let total_micros = step
        .micros
        .checked_mul(step_idx)
        .ok_or_else(|| Error::sql_state("22008", "timestamp out of range"))?;
    let date_shifted = add_months_to_date(start.date_naive(), total_months)
        .ok_or_else(|| Error::sql_state("22008", "timestamp out of range"))?;
    let ndt = NaiveDateTime::new(date_shifted, start.time());
    let base = DateTime::from_naive_utc_and_offset(ndt, Utc);
    base.checked_add_signed(Duration::microseconds(total_micros))
        .ok_or_else(|| Error::sql_state("22008", "timestamp out of range"))
}

// ============================================================================
// Shared value conversion / equality helpers
// ============================================================================

fn extract_int64(val: &Value, fn_name: &str) -> Result<i64> {
    match val {
        Value::Int2(n) => Ok(i64::from(*n)),
        Value::Int4(n) => Ok(i64::from(*n)),
        Value::Int8(n) => Ok(*n),
        Value::Numeric(s) => {
            let d = s
                .trim()
                .parse::<Decimal>()
                .map_err(|_| Error::sql_state("22023", format!("{fn_name}: invalid integer value \"{s}\"")))?;
            if !d.fract().is_zero() {
                return Err(Error::sql_state(
                    "22023",
                    format!("{fn_name}: expected integer value, got \"{s}\""),
                ));
            }
            d.to_i64()
                .ok_or_else(|| Error::sql_state("22003", format!("{fn_name}: integer out of range")))
        }
        other => Err(Error::sql_state(
            "42883",
            format!("{fn_name}: expected integer argument, got {other:?}"),
        )),
    }
}

fn extract_int32(val: &Value, fn_name: &str) -> Result<i32> {
    let v = extract_int64(val, fn_name)?;
    i32::try_from(v).map_err(|_| Error::sql_state("22003", format!("{fn_name}: integer out of range")))
}

fn extract_string(val: &Value, fn_name: &str) -> Result<String> {
    match val {
        Value::String(s) => Ok(s.clone()),
        other => Ok(val_to_pg_text(other).map_err(|e| Error::sql_state("22023", format!("{fn_name}: {e}")))?),
    }
}

fn val_to_pg_text(val: &Value) -> std::result::Result<String, &'static str> {
    match val {
        Value::Null => Err("unexpected NULL"),
        Value::Boolean(b) => Ok(if *b { "true" } else { "false" }.to_string()),
        Value::Int2(n) => Ok(n.to_string()),
        Value::Int4(n) => Ok(n.to_string()),
        Value::Int8(n) => Ok(n.to_string()),
        Value::Float4(f) => Ok(f.to_string()),
        Value::Float8(f) => Ok(f.to_string()),
        Value::Numeric(s) | Value::String(s) | Value::Json(s) => Ok(s.clone()),
        Value::Bytes(b) => Ok(format!("\\x{}", hex::encode(b))),
        Value::Uuid(u) => Ok(u.to_string()),
        Value::Date(d) => Ok(d.format("%Y-%m-%d").to_string()),
        Value::Time(t) => Ok(t.format("%H:%M:%S%.f").to_string()),
        Value::Timestamp(ts) => Ok(ts.format("%Y-%m-%d %H:%M:%S%.f").to_string()),
        Value::Interval(us) => Ok(format!("{us} microseconds")),
        Value::Array(items) => {
            let parts: Vec<String> = items
                .iter()
                .map(|item| match item {
                    Value::Null => "NULL".to_string(),
                    other => val_to_pg_text(other).unwrap_or_default(),
                })
                .collect();
            Ok(format!("{{{}}}", parts.join(",")))
        }
        Value::Vector(v) => {
            let parts: Vec<String> = v.iter().map(ToString::to_string).collect();
            Ok(format!("[{}]", parts.join(",")))
        }
        Value::DictRef { dict_id } => Ok(format!("dict:{dict_id}")),
        Value::CasRef { hash } => Ok(format!("cas:{}", hex::encode(hash))),
        Value::ColumnarRef => Ok("columnar".to_string()),
        Value::PgScalar(s) => Ok(s.0.to_pg_text()),
    }
}

fn values_is_not_distinct_from(left: &Value, right: &Value) -> bool {
    if let Some(ord) = crate::sql::numeric_special::special_operator_cmp(left, right) {
        return ord == std::cmp::Ordering::Equal;
    }
    match (left, right) {
        (Value::Null, Value::Null) => true,
        (Value::Null, _) | (_, Value::Null) => false,
        (Value::Boolean(a), Value::Boolean(b)) => a == b,
        (Value::Int2(a), Value::Int2(b)) => a == b,
        (Value::Int4(a), Value::Int4(b)) => a == b,
        (Value::Int8(a), Value::Int8(b)) => a == b,
        (Value::Int2(a), Value::Int4(b)) => i32::from(*a) == *b,
        (Value::Int4(a), Value::Int2(b)) => *a == i32::from(*b),
        (Value::Int2(a), Value::Int8(b)) => i64::from(*a) == *b,
        (Value::Int8(a), Value::Int2(b)) => *a == i64::from(*b),
        (Value::Int4(a), Value::Int8(b)) => i64::from(*a) == *b,
        (Value::Int8(a), Value::Int4(b)) => *a == i64::from(*b),
        (Value::Float4(a), Value::Float4(b)) => float_eq_pg(f64::from(*a), f64::from(*b)),
        (Value::Float8(a), Value::Float8(b)) => float_eq_pg(*a, *b),
        (Value::Float4(a), Value::Float8(b)) => float_eq_pg(f64::from(*a), *b),
        (Value::Float8(a), Value::Float4(b)) => float_eq_pg(*a, f64::from(*b)),
        (Value::Numeric(a), Value::Numeric(b)) => {
            if let (Ok(ad), Ok(bd)) = (a.trim().parse::<Decimal>(), b.trim().parse::<Decimal>()) {
                ad == bd
            } else {
                a == b
            }
        }
        (Value::Numeric(a), Value::Int2(b)) => a.trim().parse::<Decimal>().is_ok_and(|d| d == Decimal::from(*b)),
        (Value::Int2(a), Value::Numeric(b)) => b.trim().parse::<Decimal>().is_ok_and(|d| Decimal::from(*a) == d),
        (Value::Numeric(a), Value::Int4(b)) => a.trim().parse::<Decimal>().is_ok_and(|d| d == Decimal::from(*b)),
        (Value::Int4(a), Value::Numeric(b)) => b.trim().parse::<Decimal>().is_ok_and(|d| Decimal::from(*a) == d),
        (Value::Numeric(a), Value::Int8(b)) => a.trim().parse::<Decimal>().is_ok_and(|d| d == Decimal::from(*b)),
        (Value::Int8(a), Value::Numeric(b)) => b.trim().parse::<Decimal>().is_ok_and(|d| Decimal::from(*a) == d),
        (Value::String(a), Value::String(b)) => a == b,
        (Value::Bytes(a), Value::Bytes(b)) => a == b,
        (Value::Uuid(a), Value::Uuid(b)) => a == b,
        (Value::Date(a), Value::Date(b)) => a == b,
        (Value::Time(a), Value::Time(b)) => a == b,
        (Value::Timestamp(a), Value::Timestamp(b)) => a == b,
        (Value::Interval(a), Value::Interval(b)) => a == b,
        (Value::Json(a), Value::Json(b)) => a == b,
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| values_is_not_distinct_from(x, y))
        }
        _ => left == right,
    }
}

fn float_eq_pg(a: f64, b: f64) -> bool {
    if a.is_nan() && b.is_nan() {
        return true;
    }
    a.total_cmp(&b).is_eq()
}

// ============================================================================
// 1. Array functions
// ============================================================================

fn eval_array_positions(args: &[Value]) -> Result<Value> {
    let [arr_arg, elem_arg] = args else {
        return Err(Error::sql_state(
            "42883",
            "array_positions() requires exactly 2 arguments",
        ));
    };
    match arr_arg {
        Value::Null => Ok(Value::Null),
        Value::Array(items) => {
            let mut positions = Vec::new();
            for (idx, item) in items.iter().enumerate() {
                if values_is_not_distinct_from(item, elem_arg) {
                    let pos = i32::try_from(idx + 1)
                        .map_err(|_| Error::sql_state("22003", "array position exceeds int4 range"))?;
                    positions.push(Value::Int4(pos));
                }
            }
            Ok(Value::Array(positions))
        }
        other => Err(Error::sql_state(
            "42883",
            format!("array_positions() requires an array as first argument, got {other:?}"),
        )),
    }
}

fn array_dimension_lengths(items: &[Value]) -> Vec<usize> {
    if items.is_empty() {
        return Vec::new();
    }
    let mut dims = vec![items.len()];
    let mut cur = items.first();
    while let Some(Value::Array(inner)) = cur {
        if inner.is_empty() {
            break;
        }
        dims.push(inner.len());
        cur = inner.first();
    }
    dims
}

fn eval_array_ndims(args: &[Value]) -> Result<Value> {
    let [arr_arg] = args else {
        return Err(Error::sql_state("42883", "array_ndims() requires exactly 1 argument"));
    };
    match arr_arg {
        Value::Null => Ok(Value::Null),
        Value::Array(items) => {
            if items.is_empty() {
                Ok(Value::Null)
            } else {
                let dims = array_dimension_lengths(items);
                let ndims = i32::try_from(dims.len()).unwrap_or(i32::MAX);
                Ok(Value::Int4(ndims))
            }
        }
        other => Err(Error::sql_state(
            "42883",
            format!("array_ndims() requires an array argument, got {other:?}"),
        )),
    }
}

fn eval_array_dims(args: &[Value]) -> Result<Value> {
    let [arr_arg] = args else {
        return Err(Error::sql_state("42883", "array_dims() requires exactly 1 argument"));
    };
    match arr_arg {
        Value::Null => Ok(Value::Null),
        Value::Array(items) => {
            if items.is_empty() {
                Ok(Value::Null)
            } else {
                let dims = array_dimension_lengths(items);
                let mut out = String::new();
                for len in dims {
                    out.push_str(&format!("[1:{len}]"));
                }
                Ok(Value::String(out))
            }
        }
        other => Err(Error::sql_state(
            "42883",
            format!("array_dims() requires an array argument, got {other:?}"),
        )),
    }
}

fn eval_trim_array(args: &[Value]) -> Result<Value> {
    let [arr_arg, n_arg] = args else {
        return Err(Error::sql_state("42883", "trim_array() requires exactly 2 arguments"));
    };
    if matches!(arr_arg, Value::Null) || matches!(n_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let items = match arr_arg {
        Value::Array(items) => items,
        other => {
            return Err(Error::sql_state(
                "42883",
                format!("trim_array() requires an array as first argument, got {other:?}"),
            ))
        }
    };
    let n = extract_int64(n_arg, "trim_array")?;
    let len_i64 = i64::try_from(items.len()).unwrap_or(i64::MAX);
    if n < 0 || n > len_i64 {
        return Err(Error::sql_state(
            "2202E",
            format!("number of elements to trim ({n}) must be between 0 and {len_i64}"),
        ));
    }
    let keep = usize::try_from(len_i64 - n).unwrap_or(0);
    Ok(Value::Array(items.iter().take(keep).cloned().collect()))
}

fn eval_array_fill(args: &[Value]) -> Result<Value> {
    if args.len() != 2 && args.len() != 3 {
        return Err(Error::sql_state("42883", "array_fill() requires 2 or 3 arguments"));
    }
    let (Some(fill_val), Some(dims_arg)) = (args.first(), args.get(1)) else {
        return Err(Error::sql_state("42883", "array_fill() requires 2 or 3 arguments"));
    };
    if matches!(dims_arg, Value::Null) {
        return Ok(Value::Null);
    }
    if let Some(lb_arg) = args.get(2) {
        if matches!(lb_arg, Value::Null) {
            return Ok(Value::Null);
        }
    }

    let dim_vals = match dims_arg {
        Value::Array(v) => v,
        other => {
            return Err(Error::sql_state(
                "42883",
                format!("array_fill() requires an integer array for dimensions, got {other:?}"),
            ))
        }
    };

    let mut dims = Vec::with_capacity(dim_vals.len());
    let mut total_elems: usize = 1;
    for d in dim_vals {
        if matches!(d, Value::Null) {
            return Err(Error::sql_state("22004", "dimension values cannot be null"));
        }
        let n = extract_int64(d, "array_fill")?;
        if n < 0 {
            return Err(Error::sql_state("2202E", "array size cannot be negative"));
        }
        let u = usize::try_from(n).map_err(|_| Error::sql_state("54000", "array size exceeds platform maximum"))?;
        total_elems = total_elems
            .checked_mul(u)
            .ok_or_else(|| Error::sql_state("54000", "array size exceeds maximum"))?;
        if total_elems > MAX_ARRAY_FILL_ELEMENTS {
            return Err(Error::sql_state("54000", "array size exceeds maximum"));
        }
        dims.push(u);
    }

    if let Some(lb_arg) = args.get(2) {
        let lb_vals = match lb_arg {
            Value::Array(v) => v,
            other => {
                return Err(Error::sql_state(
                    "42883",
                    format!("array_fill() requires an integer array for lower bounds, got {other:?}"),
                ))
            }
        };
        if lb_vals.len() != dims.len() {
            return Err(Error::sql_state("2202E", "wrong number of array subscripts"));
        }
        for lb in lb_vals {
            if matches!(lb, Value::Null) {
                return Err(Error::sql_state("22004", "dimension values cannot be null"));
            }
            let _ = extract_int32(lb, "array_fill")?;
        }
    }

    if dims.is_empty() || dims.contains(&0) {
        return Ok(Value::Array(Vec::new()));
    }

    Ok(build_filled_array(fill_val, &dims))
}

fn build_filled_array(fill_val: &Value, dims: &[usize]) -> Value {
    let Some((&first, rest)) = dims.split_first() else {
        return fill_val.clone();
    };
    if rest.is_empty() {
        return Value::Array(vec![fill_val.clone(); first]);
    }
    let child = build_filled_array(fill_val, rest);
    Value::Array(vec![child; first])
}

fn eval_array_sort(args: &[Value]) -> Result<Value> {
    if args.is_empty() || args.len() > 3 {
        return Err(Error::sql_state("42883", "array_sort() takes 1 to 3 arguments"));
    }
    if args.iter().any(|a| matches!(a, Value::Null)) {
        return Ok(Value::Null);
    }
    let Some(arr_arg) = args.first() else {
        return Err(Error::sql_state("42883", "array_sort() requires an array argument"));
    };
    let items = match arr_arg {
        Value::Array(v) => v,
        other => {
            return Err(Error::sql_state(
                "42883",
                format!("array_sort() requires an array as first argument, got {other:?}"),
            ))
        }
    };
    let descending = match args.get(1) {
        None => false,
        Some(Value::Boolean(b)) => *b,
        Some(other) => {
            return Err(Error::sql_state(
                "42883",
                format!("array_sort() descending argument must be boolean, got {other:?}"),
            ))
        }
    };
    let nulls_first = match args.get(2) {
        None => descending,
        Some(Value::Boolean(b)) => *b,
        Some(other) => {
            return Err(Error::sql_state(
                "42883",
                format!("array_sort() nulls_first argument must be boolean, got {other:?}"),
            ))
        }
    };

    let mut out = items.clone();
    out.sort_by(|a, b| match (matches!(a, Value::Null), matches!(b, Value::Null)) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => {
            if nulls_first {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }
        (false, false) => {
            let ord = compare_values_pg_sort(a, b);
            if descending {
                ord.reverse()
            } else {
                ord
            }
        }
    });
    Ok(Value::Array(out))
}

fn eval_array_reverse(args: &[Value]) -> Result<Value> {
    let [arr_arg] = args else {
        return Err(Error::sql_state("42883", "array_reverse() requires exactly 1 argument"));
    };
    match arr_arg {
        Value::Null => Ok(Value::Null),
        Value::Array(items) => {
            let mut out = items.clone();
            out.reverse();
            Ok(Value::Array(out))
        }
        other => Err(Error::sql_state(
            "42883",
            format!("array_reverse() requires an array argument, got {other:?}"),
        )),
    }
}

fn random_u64() -> u64 {
    let [b0, b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, b11, b12, b13, b14, b15] = uuid::Uuid::new_v4().into_bytes();
    // Mix bytes avoiding the fixed UUIDv4 version/variant bits in b6/b8 alone.
    u64::from_le_bytes([b0, b1, b2, b3, b4, b5, b7, b9]) ^ u64::from_le_bytes([b10, b11, b12, b13, b14, b15, b6, b8])
}

fn random_index_inclusive(max_inclusive: usize) -> usize {
    if max_inclusive == 0 {
        return 0;
    }
    let bound = (max_inclusive as u128) + 1;
    let r = u128::from(random_u64());
    usize::try_from((r * bound) >> 64).unwrap_or(0)
}

fn eval_array_shuffle(args: &[Value]) -> Result<Value> {
    let [arr_arg] = args else {
        return Err(Error::sql_state("42883", "array_shuffle() requires exactly 1 argument"));
    };
    match arr_arg {
        Value::Null => Ok(Value::Null),
        Value::Array(items) => {
            let mut out = items.clone();
            for i in (1..out.len()).rev() {
                let j = random_index_inclusive(i);
                out.swap(i, j);
            }
            Ok(Value::Array(out))
        }
        other => Err(Error::sql_state(
            "42883",
            format!("array_shuffle() requires an array argument, got {other:?}"),
        )),
    }
}

fn eval_array_sample(args: &[Value]) -> Result<Value> {
    let [arr_arg, n_arg] = args else {
        return Err(Error::sql_state("42883", "array_sample() requires exactly 2 arguments"));
    };
    if matches!(arr_arg, Value::Null) || matches!(n_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let items = match arr_arg {
        Value::Array(v) => v,
        other => {
            return Err(Error::sql_state(
                "42883",
                format!("array_sample() requires an array as first argument, got {other:?}"),
            ))
        }
    };
    let n = extract_int64(n_arg, "array_sample")?;
    let len_i64 = i64::try_from(items.len()).unwrap_or(i64::MAX);
    if n < 0 || n > len_i64 {
        return Err(Error::sql_state(
            "22023",
            "sample size must be between 0 and array length",
        ));
    }
    let count = usize::try_from(n).unwrap_or(items.len());
    let mut pool = items.clone();
    let len = pool.len();
    for i in 0..count {
        let j = i + random_index_inclusive(len - 1 - i);
        pool.swap(i, j);
    }
    pool.truncate(count);
    Ok(Value::Array(pool))
}

fn cmp_f64_pg(a: f64, b: f64) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => {
            let norm = |x: f64| if x.total_cmp(&-0.0).is_eq() { 0.0 } else { x };
            norm(a).total_cmp(&norm(b))
        }
    }
}

fn cmp_i128_f64(i: i128, f: f64) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    if f.is_nan() {
        return Ordering::Less;
    }
    if f.is_infinite() {
        return if f.is_sign_positive() {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    if let Ok(fd) = Decimal::try_from(f) {
        return Decimal::from(i).cmp(&fd);
    }
    if f.abs() < 1.0 {
        // Underflowed Decimal only when 0 < |f| < 1e-28
        match i.cmp(&0) {
            Ordering::Equal => {
                if f > 0.0 {
                    Ordering::Less
                } else if f < 0.0 {
                    Ordering::Greater
                } else {
                    Ordering::Equal
                }
            }
            ord => ord,
        }
    } else if f.is_sign_positive() {
        Ordering::Less
    } else {
        Ordering::Greater
    }
}

fn numeric_as_int(v: &Value) -> Option<i128> {
    match v {
        Value::Int2(n) => Some(i128::from(*n)),
        Value::Int4(n) => Some(i128::from(*n)),
        Value::Int8(n) => Some(i128::from(*n)),
        _ => None,
    }
}

fn numeric_as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Float4(f) => Some(f64::from(*f)),
        Value::Float8(f) => Some(*f),
        _ => None,
    }
}

fn compare_values_pg_sort(a: &Value, b: &Value) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    if let Some(ord) = crate::sql::numeric_special::special_operator_cmp(a, b) {
        return ord;
    }
    if let (Some(ia), Some(ib)) = (numeric_as_int(a), numeric_as_int(b)) {
        return ia.cmp(&ib);
    }
    if let (Some(fa), Some(fb)) = (numeric_as_f64(a), numeric_as_f64(b)) {
        return cmp_f64_pg(fa, fb);
    }
    if let (Some(ia), Some(fb)) = (numeric_as_int(a), numeric_as_f64(b)) {
        return cmp_i128_f64(ia, fb);
    }
    if let (Some(fa), Some(ib)) = (numeric_as_f64(a), numeric_as_int(b)) {
        return cmp_i128_f64(ib, fa).reverse();
    }
    match (a, b) {
        (Value::Boolean(x), Value::Boolean(y)) => x.cmp(y),
        (Value::Numeric(x), Value::Numeric(y)) => crate::sql::numeric_special::cmp_sort(x, y),
        (Value::Numeric(x), other) if numeric_as_int(other).is_some() => {
            let iy = numeric_as_int(other).unwrap_or(0);
            if let Ok(dx) = x.trim().parse::<Decimal>() {
                dx.cmp(&Decimal::from(iy))
            } else {
                x.trim()
                    .parse::<f64>()
                    .map_or_else(|_| x.cmp(&iy.to_string()), |fx| cmp_i128_f64(iy, fx).reverse())
            }
        }
        (other, Value::Numeric(y)) if numeric_as_int(other).is_some() => {
            let ix = numeric_as_int(other).unwrap_or(0);
            if let Ok(dy) = y.trim().parse::<Decimal>() {
                Decimal::from(ix).cmp(&dy)
            } else {
                y.trim()
                    .parse::<f64>()
                    .map_or_else(|_| ix.to_string().cmp(y), |fy| cmp_i128_f64(ix, fy))
            }
        }
        (Value::Numeric(x), other) if numeric_as_f64(other).is_some() => {
            let fy = numeric_as_f64(other).unwrap_or(0.0);
            if let (Ok(dx), Ok(dy)) = (x.trim().parse::<Decimal>(), Decimal::try_from(fy)) {
                dx.cmp(&dy)
            } else {
                x.trim()
                    .parse::<f64>()
                    .map_or_else(|_| Ordering::Less, |fx| cmp_f64_pg(fx, fy))
            }
        }
        (other, Value::Numeric(y)) if numeric_as_f64(other).is_some() => {
            let fx = numeric_as_f64(other).unwrap_or(0.0);
            if let (Ok(dx), Ok(dy)) = (Decimal::try_from(fx), y.trim().parse::<Decimal>()) {
                dx.cmp(&dy)
            } else {
                y.trim()
                    .parse::<f64>()
                    .map_or_else(|_| Ordering::Greater, |fy| cmp_f64_pg(fx, fy))
            }
        }
        (Value::String(x), Value::String(y)) => x.cmp(y),
        (Value::Bytes(x), Value::Bytes(y)) => x.cmp(y),
        (Value::Uuid(x), Value::Uuid(y)) => x.cmp(y),
        (Value::Date(x), Value::Date(y)) => x.cmp(y),
        (Value::Time(x), Value::Time(y)) => x.cmp(y),
        (Value::Timestamp(x), Value::Timestamp(y)) => x.cmp(y),
        (Value::Interval(x), Value::Interval(y)) => x.cmp(y),
        (Value::Json(x), Value::Json(y)) => x.cmp(y),
        (Value::Array(x), Value::Array(y)) => {
            for (ea, eb) in x.iter().zip(y.iter()) {
                let ord = match (matches!(ea, Value::Null), matches!(eb, Value::Null)) {
                    (true, true) => Ordering::Equal,
                    (true, false) => Ordering::Greater,
                    (false, true) => Ordering::Less,
                    (false, false) => compare_values_pg_sort(ea, eb),
                };
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            x.len().cmp(&y.len())
        }
        _ => val_to_pg_text(a)
            .unwrap_or_default()
            .cmp(&val_to_pg_text(b).unwrap_or_default()),
    }
}

fn eval_uuidv4(args: &[Value]) -> Result<Value> {
    if !args.is_empty() {
        return Err(Error::sql_state("42883", "uuidv4() takes 0 arguments"));
    }
    Ok(Value::Uuid(uuid::Uuid::new_v4()))
}

fn eval_uuidv7(args: &[Value]) -> Result<Value> {
    if args.len() > 1 {
        return Err(Error::sql_state("42883", "uuidv7() takes 0 or 1 arguments"));
    }
    let now = Utc::now();
    let shifted_ms: i128 = if let Some(shift_arg) = args.first() {
        if matches!(shift_arg, Value::Null) {
            return Ok(Value::Null);
        }
        let parsed = parse_interval_arg_for(shift_arg, "uuidv7")?;
        if parsed.months == 0 {
            i128::from(now.timestamp_millis()) + (i128::from(parsed.micros) / 1000)
        } else {
            let shifted = advance_timestamp(now, parsed, 1)?;
            i128::from(shifted.timestamp_millis())
        }
    } else {
        i128::from(now.timestamp_millis())
    };

    if !(0..=0xffff_ffff_ffff_i128).contains(&shifted_ms) {
        return Err(Error::sql_state("22008", "timestamp out of range for UUIDv7"));
    }
    let ms_u64 =
        u64::try_from(shifted_ms).map_err(|_| Error::sql_state("22008", "timestamp out of range for UUIDv7"))?;
    let [_, _, m0, m1, m2, m3, m4, m5] = ms_u64.to_be_bytes();
    let [_, _, _, _, _, _, r6, r7, r8, r9, r10, r11, r12, r13, r14, r15] = uuid::Uuid::new_v4().into_bytes();
    let bytes = [
        m0,
        m1,
        m2,
        m3,
        m4,
        m5,
        (r6 & 0x0f) | 0x70,
        r7,
        (r8 & 0x3f) | 0x80,
        r9,
        r10,
        r11,
        r12,
        r13,
        r14,
        r15,
    ];
    Ok(Value::Uuid(uuid::Uuid::from_bytes(bytes)))
}

fn extract_uuid(val: &Value, fn_name: &str) -> Result<uuid::Uuid> {
    match val {
        Value::Uuid(u) => Ok(*u),
        Value::String(s) => uuid::Uuid::parse_str(s.trim()).map_err(|e| {
            Error::sql_state(
                "22P02",
                format!("invalid input syntax for type uuid in {fn_name}: \"{s}\": {e}"),
            )
        }),
        other => Err(Error::sql_state(
            "42883",
            format!("{fn_name}() requires a uuid argument, got {other:?}"),
        )),
    }
}

fn eval_uuid_extract_version(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state(
            "42883",
            "uuid_extract_version() requires exactly 1 argument",
        ));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    let u = extract_uuid(arg, "uuid_extract_version")?;
    let [_, _, _, _, _, _, b6, ..] = u.into_bytes();
    Ok(Value::Int2(i16::from((b6 >> 4) & 0x0f)))
}

fn eval_uuid_extract_timestamp(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state(
            "42883",
            "uuid_extract_timestamp() requires exactly 1 argument",
        ));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    let u = extract_uuid(arg, "uuid_extract_timestamp")?;
    let [b0, b1, b2, b3, b4, b5, b6, ..] = u.into_bytes();
    if ((b6 >> 4) & 0x0f) != 7 {
        return Ok(Value::Null);
    }
    let ms = i64::from_be_bytes([0, 0, b0, b1, b2, b3, b4, b5]);
    let dt = DateTime::from_timestamp_millis(ms).ok_or_else(|| Error::sql_state("22008", "timestamp out of range"))?;
    Ok(Value::Timestamp(dt))
}

fn eval_date_bin(args: &[Value]) -> Result<Value> {
    let [stride_arg, source_arg, origin_arg] = args else {
        return Err(Error::sql_state("42883", "date_bin() requires exactly 3 arguments"));
    };
    if matches!(stride_arg, Value::Null) || matches!(source_arg, Value::Null) || matches!(origin_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let parsed = parse_interval_arg_for(stride_arg, "date_bin")?;
    if parsed.months != 0 {
        return Err(Error::sql_state(
            "0A000",
            "timestamps cannot be binned into intervals containing months or years",
        ));
    }
    if parsed.micros <= 0 {
        return Err(Error::sql_state("22023", "stride must be greater than zero"));
    }

    let source = value_to_utc_timestamp_for(source_arg, "date_bin")?;
    let origin = value_to_utc_timestamp_for(origin_arg, "date_bin")?;
    let stride_us = i128::from(parsed.micros);
    let source_us = i128::from(source.timestamp_micros());
    let origin_us = i128::from(origin.timestamp_micros());
    let diff = source_us - origin_us;
    let binned_us = origin_us + diff.div_euclid(stride_us) * stride_us;
    let binned_i64 = i64::try_from(binned_us).map_err(|_| Error::sql_state("22008", "timestamp out of range"))?;
    let dt = DateTime::from_timestamp_micros(binned_i64)
        .ok_or_else(|| Error::sql_state("22008", "timestamp out of range"))?;
    Ok(Value::Timestamp(dt))
}

fn eval_string_to_table(args: &[Value]) -> Result<Value> {
    if args.len() != 2 && args.len() != 3 {
        return Err(Error::sql_state("42883", "string_to_table() requires 2 or 3 arguments"));
    }
    let (Some(str_arg), Some(delim_arg)) = (args.first(), args.get(1)) else {
        return Err(Error::sql_state("42883", "string_to_table() requires 2 or 3 arguments"));
    };
    if matches!(str_arg, Value::Null) {
        return Ok(Value::Array(Vec::new()));
    }
    let text = extract_string(str_arg, "string_to_table")?;
    let null_str = match args.get(2) {
        Some(Value::Null) | None => None,
        Some(v) => Some(extract_string(v, "string_to_table")?),
    };

    let raw_parts: Vec<String> = match delim_arg {
        Value::Null => text.chars().map(|c| c.to_string()).collect(),
        _ => {
            let delim = extract_string(delim_arg, "string_to_table")?;
            if delim.is_empty() {
                if text.is_empty() {
                    Vec::new()
                } else {
                    vec![text]
                }
            } else {
                text.split(&delim).map(ToString::to_string).collect()
            }
        }
    };

    let out = raw_parts
        .into_iter()
        .map(|part| {
            if null_str.as_deref() == Some(part.as_str()) {
                Value::Null
            } else {
                Value::String(part)
            }
        })
        .collect();
    Ok(Value::Array(out))
}

// ============================================================================
// 2. Regular expression functions
// ============================================================================

struct PgRegexFlags {
    case_insensitive: bool,
    multi_line: bool,
    dot_matches_new_line: bool,
    ignore_whitespace: bool,
    global: bool,
}

fn parse_pg_regex_flags(flags: &str) -> Result<PgRegexFlags> {
    let mut parsed = PgRegexFlags {
        case_insensitive: false,
        multi_line: false,
        dot_matches_new_line: false,
        ignore_whitespace: false,
        global: false,
    };
    for ch in flags.chars() {
        match ch {
            'i' => parsed.case_insensitive = true,
            'c' => parsed.case_insensitive = false,
            'n' | 'm' => parsed.multi_line = true,
            's' => parsed.dot_matches_new_line = true,
            'p' => {
                parsed.multi_line = true;
                parsed.dot_matches_new_line = false;
            }
            'w' => {
                parsed.multi_line = false;
                parsed.dot_matches_new_line = true;
            }
            'x' => parsed.ignore_whitespace = true,
            'g' => parsed.global = true,
            other => {
                return Err(Error::sql_state(
                    "22023",
                    format!("invalid regular expression option: \"{other}\""),
                ));
            }
        }
    }
    Ok(parsed)
}

fn compile_pg_regex(pattern: &str, flags: &PgRegexFlags) -> Result<Regex> {
    RegexBuilder::new(pattern)
        .case_insensitive(flags.case_insensitive)
        .multi_line(flags.multi_line)
        .dot_matches_new_line(flags.dot_matches_new_line)
        .ignore_whitespace(flags.ignore_whitespace)
        .build()
        .map_err(|e| Error::sql_state("2201B", format!("invalid regular expression: {e}")))
}

fn char_pos_to_byte_offset(s: &str, one_based_char: usize) -> Option<usize> {
    if one_based_char <= 1 {
        return Some(0);
    }
    let zero_based = one_based_char - 1;
    let total_chars = s.chars().count();
    if zero_based > total_chars {
        return None;
    }
    if zero_based == total_chars {
        return Some(s.len());
    }
    s.char_indices().nth(zero_based).map(|(byte_idx, _)| byte_idx)
}

fn byte_offset_to_one_based_char_pos(s: &str, byte_offset: usize) -> i32 {
    let prefix = s.get(..byte_offset).unwrap_or(s);
    i32::try_from(prefix.chars().count() + 1).unwrap_or(i32::MAX)
}

fn eval_regexp_count(args: &[Value]) -> Result<Value> {
    if args.len() < 2 || args.len() > 4 {
        return Err(Error::sql_state("42883", "regexp_count() requires 2 to 4 arguments"));
    }
    if args.iter().any(|v| matches!(v, Value::Null)) {
        return Ok(Value::Null);
    }
    let (Some(text_arg), Some(pat_arg)) = (args.first(), args.get(1)) else {
        return Err(Error::sql_state("42883", "regexp_count() requires 2 to 4 arguments"));
    };
    let text = extract_string(text_arg, "regexp_count")?;
    let pattern = extract_string(pat_arg, "regexp_count")?;
    let start = match args.get(2) {
        Some(v) => extract_int64(v, "regexp_count")?,
        None => 1,
    };
    if start < 1 {
        return Err(Error::sql_state(
            "22023",
            "invalid value for parameter \"start\": must be >= 1",
        ));
    }
    let flags_str = match args.get(3) {
        Some(v) => extract_string(v, "regexp_count")?,
        None => String::new(),
    };
    let flags = parse_pg_regex_flags(&flags_str)?;
    if flags.global {
        return Err(Error::sql_state(
            "22023",
            "regexp_count() does not support the \"g\" option",
        ));
    }
    let re = compile_pg_regex(&pattern, &flags)?;

    let start_usize = usize::try_from(start).unwrap_or(usize::MAX);
    let Some(start_byte) = char_pos_to_byte_offset(&text, start_usize) else {
        return Ok(Value::Int4(0));
    };
    let slice = text.get(start_byte..).unwrap_or("");
    let count = i32::try_from(re.find_iter(slice).count()).unwrap_or(i32::MAX);
    Ok(Value::Int4(count))
}

fn eval_regexp_instr(args: &[Value]) -> Result<Value> {
    if args.len() < 2 || args.len() > 7 {
        return Err(Error::sql_state("42883", "regexp_instr() requires 2 to 7 arguments"));
    }
    if args.iter().any(|v| matches!(v, Value::Null)) {
        return Ok(Value::Null);
    }
    let (Some(text_arg), Some(pat_arg)) = (args.first(), args.get(1)) else {
        return Err(Error::sql_state("42883", "regexp_instr() requires 2 to 7 arguments"));
    };
    let text = extract_string(text_arg, "regexp_instr")?;
    let pattern = extract_string(pat_arg, "regexp_instr")?;
    let start = match args.get(2) {
        Some(v) => extract_int64(v, "regexp_instr")?,
        None => 1,
    };
    let occurrence = match args.get(3) {
        Some(v) => extract_int64(v, "regexp_instr")?,
        None => 1,
    };
    let endoption = match args.get(4) {
        Some(v) => extract_int64(v, "regexp_instr")?,
        None => 0,
    };
    let flags_str = match args.get(5) {
        Some(v) => extract_string(v, "regexp_instr")?,
        None => String::new(),
    };
    let subexpr = match args.get(6) {
        Some(v) => extract_int64(v, "regexp_instr")?,
        None => 0,
    };

    if start < 1 {
        return Err(Error::sql_state(
            "22023",
            "invalid value for parameter \"start\": must be >= 1",
        ));
    }
    if occurrence < 1 {
        return Err(Error::sql_state(
            "22023",
            "invalid value for parameter \"N\": must be >= 1",
        ));
    }
    if endoption != 0 && endoption != 1 {
        return Err(Error::sql_state(
            "22023",
            "invalid value for parameter \"endoption\": must be 0 or 1",
        ));
    }
    if subexpr < 0 {
        return Err(Error::sql_state(
            "22023",
            "invalid value for parameter \"subexpr\": must be >= 0",
        ));
    }

    let flags = parse_pg_regex_flags(&flags_str)?;
    if flags.global {
        return Err(Error::sql_state(
            "22023",
            "regexp_instr() does not support the \"g\" option",
        ));
    }
    let re = compile_pg_regex(&pattern, &flags)?;

    let start_usize = usize::try_from(start).unwrap_or(usize::MAX);
    let Some(start_byte) = char_pos_to_byte_offset(&text, start_usize) else {
        return Ok(Value::Int4(0));
    };
    let slice = text.get(start_byte..).unwrap_or("");
    let occ_idx = usize::try_from(occurrence - 1).unwrap_or(usize::MAX);
    let Some(caps) = re.captures_iter(slice).nth(occ_idx) else {
        return Ok(Value::Int4(0));
    };

    let sub_idx = usize::try_from(subexpr).unwrap_or(usize::MAX);
    let Some(matched) = caps.get(sub_idx) else {
        return Ok(Value::Int4(0));
    };
    let abs_byte = start_byte + if endoption == 1 { matched.end() } else { matched.start() };
    Ok(Value::Int4(byte_offset_to_one_based_char_pos(&text, abs_byte)))
}

fn eval_regexp_substr(args: &[Value]) -> Result<Value> {
    if args.len() < 2 || args.len() > 6 {
        return Err(Error::sql_state("42883", "regexp_substr() requires 2 to 6 arguments"));
    }
    if args.iter().any(|v| matches!(v, Value::Null)) {
        return Ok(Value::Null);
    }
    let (Some(text_arg), Some(pat_arg)) = (args.first(), args.get(1)) else {
        return Err(Error::sql_state("42883", "regexp_substr() requires 2 to 6 arguments"));
    };
    let text = extract_string(text_arg, "regexp_substr")?;
    let pattern = extract_string(pat_arg, "regexp_substr")?;
    let start = match args.get(2) {
        Some(v) => extract_int64(v, "regexp_substr")?,
        None => 1,
    };
    let occurrence = match args.get(3) {
        Some(v) => extract_int64(v, "regexp_substr")?,
        None => 1,
    };
    let flags_str = match args.get(4) {
        Some(v) => extract_string(v, "regexp_substr")?,
        None => String::new(),
    };
    let subexpr = match args.get(5) {
        Some(v) => extract_int64(v, "regexp_substr")?,
        None => 0,
    };

    if start < 1 {
        return Err(Error::sql_state(
            "22023",
            "invalid value for parameter \"start\": must be >= 1",
        ));
    }
    if occurrence < 1 {
        return Err(Error::sql_state(
            "22023",
            "invalid value for parameter \"N\": must be >= 1",
        ));
    }
    if subexpr < 0 {
        return Err(Error::sql_state(
            "22023",
            "invalid value for parameter \"subexpr\": must be >= 0",
        ));
    }

    let flags = parse_pg_regex_flags(&flags_str)?;
    if flags.global {
        return Err(Error::sql_state(
            "22023",
            "regexp_substr() does not support the \"g\" option",
        ));
    }
    let re = compile_pg_regex(&pattern, &flags)?;

    let start_usize = usize::try_from(start).unwrap_or(usize::MAX);
    let Some(start_byte) = char_pos_to_byte_offset(&text, start_usize) else {
        return Ok(Value::Null);
    };
    let slice = text.get(start_byte..).unwrap_or("");
    let occ_idx = usize::try_from(occurrence - 1).unwrap_or(usize::MAX);
    let Some(caps) = re.captures_iter(slice).nth(occ_idx) else {
        return Ok(Value::Null);
    };

    let sub_idx = usize::try_from(subexpr).unwrap_or(usize::MAX);
    Ok(caps
        .get(sub_idx)
        .map_or(Value::Null, |m| Value::String(m.as_str().to_string())))
}

fn captures_to_pg_array(re: &Regex, caps: &regex::Captures<'_>) -> Vec<Value> {
    if re.captures_len() > 1 {
        caps.iter()
            .skip(1)
            .map(|m| m.map_or(Value::Null, |mat| Value::String(mat.as_str().to_string())))
            .collect()
    } else {
        match caps.get(0) {
            Some(m) => vec![Value::String(m.as_str().to_string())],
            None => Vec::new(),
        }
    }
}

fn eval_regexp_match(args: &[Value]) -> Result<Value> {
    if args.len() != 2 && args.len() != 3 {
        return Err(Error::sql_state("42883", "regexp_match() requires 2 or 3 arguments"));
    }
    if args.iter().any(|v| matches!(v, Value::Null)) {
        return Ok(Value::Null);
    }
    let (Some(text_arg), Some(pat_arg)) = (args.first(), args.get(1)) else {
        return Err(Error::sql_state("42883", "regexp_match() requires 2 or 3 arguments"));
    };
    let text = extract_string(text_arg, "regexp_match")?;
    let pattern = extract_string(pat_arg, "regexp_match")?;
    let flags_str = match args.get(2) {
        Some(v) => extract_string(v, "regexp_match")?,
        None => String::new(),
    };
    let flags = parse_pg_regex_flags(&flags_str)?;
    if flags.global {
        return Err(Error::sql_state(
            "0A000",
            "regexp_match() does not support the \"g\" option",
        ));
    }
    let re = compile_pg_regex(&pattern, &flags)?;
    Ok(re
        .captures(&text)
        .map_or(Value::Null, |caps| Value::Array(captures_to_pg_array(&re, &caps))))
}

fn eval_regexp_matches(args: &[Value]) -> Result<Value> {
    if args.len() != 2 && args.len() != 3 {
        return Err(Error::sql_state("42883", "regexp_matches() requires 2 or 3 arguments"));
    }
    if args.iter().any(|v| matches!(v, Value::Null)) {
        return Ok(Value::Null);
    }
    let (Some(text_arg), Some(pat_arg)) = (args.first(), args.get(1)) else {
        return Err(Error::sql_state("42883", "regexp_matches() requires 2 or 3 arguments"));
    };
    let text = extract_string(text_arg, "regexp_matches")?;
    let pattern = extract_string(pat_arg, "regexp_matches")?;
    let flags_str = match args.get(2) {
        Some(v) => extract_string(v, "regexp_matches")?,
        None => String::new(),
    };
    let flags = parse_pg_regex_flags(&flags_str)?;
    let re = compile_pg_regex(&pattern, &flags)?;

    if flags.global {
        let all: Vec<Value> = re
            .captures_iter(&text)
            .map(|caps| Value::Array(captures_to_pg_array(&re, &caps)))
            .collect();
        Ok(Value::Array(all))
    } else {
        Ok(re
            .captures(&text)
            .map_or(Value::Null, |caps| Value::Array(captures_to_pg_array(&re, &caps))))
    }
}

// ============================================================================
// 3. Formatting / Quoting / Identifiers / String functions
// ============================================================================

fn is_pg_unquoted_keyword(ident: &str) -> bool {
    matches!(
        ident,
        "all"
            | "analyse"
            | "analyze"
            | "and"
            | "any"
            | "array"
            | "as"
            | "asc"
            | "asymmetric"
            | "authorization"
            | "binary"
            | "both"
            | "case"
            | "cast"
            | "check"
            | "collate"
            | "collation"
            | "column"
            | "concurrently"
            | "constraint"
            | "create"
            | "cross"
            | "current_catalog"
            | "current_date"
            | "current_role"
            | "current_schema"
            | "current_time"
            | "current_timestamp"
            | "current_user"
            | "default"
            | "deferrable"
            | "desc"
            | "distinct"
            | "do"
            | "else"
            | "end"
            | "except"
            | "false"
            | "fetch"
            | "for"
            | "foreign"
            | "freeze"
            | "from"
            | "full"
            | "grant"
            | "group"
            | "having"
            | "ilike"
            | "in"
            | "initially"
            | "inner"
            | "intersect"
            | "into"
            | "is"
            | "isnull"
            | "join"
            | "lateral"
            | "leading"
            | "left"
            | "like"
            | "limit"
            | "localtime"
            | "localtimestamp"
            | "natural"
            | "not"
            | "notnull"
            | "null"
            | "offset"
            | "on"
            | "only"
            | "or"
            | "order"
            | "outer"
            | "overlaps"
            | "placing"
            | "primary"
            | "references"
            | "returning"
            | "right"
            | "select"
            | "session_user"
            | "similar"
            | "some"
            | "symmetric"
            | "system_user"
            | "table"
            | "tablesample"
            | "then"
            | "to"
            | "trailing"
            | "true"
            | "union"
            | "unique"
            | "user"
            | "using"
            | "variadic"
            | "verbose"
            | "when"
            | "where"
            | "window"
            | "with"
    )
}

fn quote_ident_str(ident: &str) -> String {
    let mut bytes = ident.bytes();
    let safe_unquoted = bytes
        .next()
        .is_some_and(|first| first.is_ascii_lowercase() || first == b'_')
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !is_pg_unquoted_keyword(ident);
    if safe_unquoted {
        ident.to_string()
    } else {
        format!("\"{}\"", ident.replace('"', "\"\""))
    }
}

fn quote_literal_str(lit: &str) -> String {
    if lit.contains('\\') {
        let escaped = lit.replace('\\', "\\\\").replace('\'', "''");
        format!("E'{escaped}'")
    } else {
        let escaped = lit.replace('\'', "''");
        format!("'{escaped}'")
    }
}

fn eval_quote_ident(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state("42883", "quote_ident() requires exactly 1 argument"));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    let s = extract_string(arg, "quote_ident")?;
    Ok(Value::String(quote_ident_str(&s)))
}

fn eval_quote_literal(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state("42883", "quote_literal() requires exactly 1 argument"));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    let s = extract_string(arg, "quote_literal")?;
    Ok(Value::String(quote_literal_str(&s)))
}

fn eval_quote_nullable(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state(
            "42883",
            "quote_nullable() requires exactly 1 argument",
        ));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::String("NULL".to_string()));
    }
    let s = extract_string(arg, "quote_nullable")?;
    Ok(Value::String(quote_literal_str(&s)))
}

fn eval_format(args: &[Value]) -> Result<Value> {
    let Some(fmt_arg) = args.first() else {
        return Err(Error::sql_state("42883", "format() requires at least 1 argument"));
    };
    if matches!(fmt_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let fmt = extract_string(fmt_arg, "format")?;
    let varargs = args.get(1..).unwrap_or(&[]);

    let chars: Vec<char> = fmt.chars().collect();
    let mut i = 0_usize;
    let mut next_arg = 1_usize;
    let mut out = String::with_capacity(fmt.len());

    while let Some(&ch) = chars.get(i) {
        if ch != '%' {
            out.push(ch);
            i += 1;
            continue;
        }
        i += 1;
        let Some(&after_pct) = chars.get(i) else {
            return Err(Error::sql_state("22023", "unterminated format() type specifier"));
        };
        if after_pct == '%' {
            out.push('%');
            i += 1;
            continue;
        }

        // Parse optional [position$] or digits that could be width
        let mut explicit_pos: Option<usize> = None;
        let digits_start = i;
        while chars.get(i).is_some_and(char::is_ascii_digit) {
            i += 1;
        }
        if i > digits_start && chars.get(i) == Some(&'$') {
            let num_str: String = chars.get(digits_start..i).unwrap_or(&[]).iter().collect();
            let pos = num_str
                .parse::<usize>()
                .map_err(|_| Error::sql_state("22023", "invalid format() argument position"))?;
            if pos == 0 {
                return Err(Error::sql_state("22023", "format() argument position must be >= 1"));
            }
            explicit_pos = Some(pos);
            i += 1;
        } else {
            i = digits_start;
        }

        // Parse optional '-' flag
        let mut left_align = false;
        while chars.get(i) == Some(&'-') {
            left_align = true;
            i += 1;
        }

        // Parse optional width: '*' with optional 'pos$' or integer digits
        let mut width: usize = 0;
        if chars.get(i) == Some(&'*') {
            i += 1;
            let width_arg_num = if chars.get(i) == Some(&'$') {
                return Err(Error::sql_state("22023", "invalid format() width specifier"));
            } else {
                // Check if digits followed by '$' appear after '*'? PG syntax is `*pos$` or `*`.
                let mut w_pos: Option<usize> = None;
                let w_start = i;
                while chars.get(i).is_some_and(char::is_ascii_digit) {
                    i += 1;
                }
                if i > w_start && chars.get(i) == Some(&'$') {
                    let s: String = chars.get(w_start..i).unwrap_or(&[]).iter().collect();
                    let p = s
                        .parse::<usize>()
                        .map_err(|_| Error::sql_state("22023", "invalid format() width position"))?;
                    if p == 0 {
                        return Err(Error::sql_state("22023", "format() argument position must be >= 1"));
                    }
                    i += 1;
                    w_pos = Some(p);
                } else {
                    i = w_start;
                }
                if let Some(p) = w_pos {
                    next_arg = p + 1;
                    p
                } else {
                    let p = next_arg;
                    next_arg += 1;
                    p
                }
            };
            let w_val = varargs
                .get(width_arg_num - 1)
                .ok_or_else(|| Error::sql_state("22023", "too few arguments for format()"))?;
            if !matches!(w_val, Value::Null) {
                let w_i64 = extract_int64(w_val, "format")?;
                if w_i64 < 0 {
                    left_align = true;
                    width = usize::try_from(w_i64.saturating_neg()).unwrap_or(usize::MAX);
                } else {
                    width = usize::try_from(w_i64).unwrap_or(usize::MAX);
                }
            }
        } else {
            let w_start = i;
            while chars.get(i).is_some_and(char::is_ascii_digit) {
                i += 1;
            }
            if i > w_start {
                let s: String = chars.get(w_start..i).unwrap_or(&[]).iter().collect();
                width = s
                    .parse::<usize>()
                    .map_err(|_| Error::sql_state("22023", "invalid format() width"))?;
            }
        }

        let Some(&spec) = chars.get(i) else {
            return Err(Error::sql_state("22023", "unterminated format() type specifier"));
        };
        i += 1;

        let arg_pos = if let Some(pos) = explicit_pos {
            next_arg = pos + 1;
            pos
        } else {
            let pos = next_arg;
            next_arg += 1;
            pos
        };
        let arg_val = varargs
            .get(arg_pos - 1)
            .ok_or_else(|| Error::sql_state("22023", "too few arguments for format()"))?;

        let rendered = match spec {
            's' => match arg_val {
                Value::Null => String::new(),
                other => val_to_pg_text(other).unwrap_or_default(),
            },
            'I' => match arg_val {
                Value::Null => {
                    return Err(Error::sql_state(
                        "22004",
                        "null values cannot be formatted as an SQL identifier",
                    ))
                }
                other => quote_ident_str(&val_to_pg_text(other).unwrap_or_default()),
            },
            'L' => match arg_val {
                Value::Null => "NULL".to_string(),
                other => quote_literal_str(&val_to_pg_text(other).unwrap_or_default()),
            },
            other => {
                return Err(Error::sql_state(
                    "22023",
                    format!("unrecognized format() type specifier \"{other}\""),
                ))
            }
        };

        let char_len = rendered.chars().count();
        if width > char_len {
            let pad = width - char_len;
            if left_align {
                out.push_str(&rendered);
                for _ in 0..pad {
                    out.push(' ');
                }
            } else {
                for _ in 0..pad {
                    out.push(' ');
                }
                out.push_str(&rendered);
            }
        } else {
            out.push_str(&rendered);
        }
    }

    Ok(Value::String(out))
}

fn eval_parse_ident(args: &[Value]) -> Result<Value> {
    if args.len() != 1 && args.len() != 2 {
        return Err(Error::sql_state("42883", "parse_ident() requires 1 or 2 arguments"));
    }
    if args.iter().any(|v| matches!(v, Value::Null)) {
        return Ok(Value::Null);
    }
    let Some(str_arg) = args.first() else {
        return Err(Error::sql_state("42883", "parse_ident() requires 1 or 2 arguments"));
    };
    let input = extract_string(str_arg, "parse_ident")?;
    let strict = match args.get(1) {
        Some(Value::Boolean(b)) => *b,
        Some(other) => {
            return Err(Error::sql_state(
                "42883",
                format!("parse_ident() strict argument must be boolean, got {other:?}"),
            ))
        }
        None => true,
    };

    let chars: Vec<char> = input.chars().collect();
    let mut idx = 0_usize;
    let mut parts = Vec::new();

    let skip_ws = |pos: &mut usize| {
        while chars.get(*pos).is_some_and(|c| c.is_whitespace()) {
            *pos += 1;
        }
    };

    loop {
        skip_ws(&mut idx);
        let Some(&ch) = chars.get(idx) else {
            return Err(Error::sql_state(
                "42602",
                format!("string is not a valid identifier: \"{input}\""),
            ));
        };

        if ch == '"' {
            idx += 1;
            let mut ident = String::new();
            let mut closed = false;
            while let Some(&c) = chars.get(idx) {
                idx += 1;
                if c == '"' {
                    if chars.get(idx) == Some(&'"') {
                        ident.push('"');
                        idx += 1;
                    } else {
                        closed = true;
                        break;
                    }
                } else {
                    ident.push(c);
                }
            }
            if !closed || ident.is_empty() {
                return Err(Error::sql_state(
                    "42602",
                    format!("string is not a valid identifier: \"{input}\""),
                ));
            }
            parts.push(Value::String(ident));
        } else if ch.is_alphabetic() || ch == '_' {
            let mut ident = String::new();
            while let Some(&c) = chars.get(idx) {
                if c.is_alphanumeric() || c == '_' || c == '$' {
                    ident.push(c);
                    idx += 1;
                } else {
                    break;
                }
            }
            parts.push(Value::String(ident.to_lowercase()));
        } else {
            return Err(Error::sql_state(
                "42602",
                format!("string is not a valid identifier: \"{input}\""),
            ));
        }

        skip_ws(&mut idx);
        match chars.get(idx) {
            Some(&'.') => {
                idx += 1;
            }
            Some(_) if !strict => break,
            Some(_) => {
                return Err(Error::sql_state(
                    "42602",
                    format!("string is not a valid identifier: \"{input}\""),
                ));
            }
            None => break,
        }
    }

    Ok(Value::Array(parts))
}

fn eval_starts_with(args: &[Value]) -> Result<Value> {
    let [str_arg, prefix_arg] = args else {
        return Err(Error::sql_state("42883", "starts_with() requires exactly 2 arguments"));
    };
    if matches!(str_arg, Value::Null) || matches!(prefix_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let s = extract_string(str_arg, "starts_with")?;
    let p = extract_string(prefix_arg, "starts_with")?;
    Ok(Value::Boolean(s.starts_with(&p)))
}

fn eval_chr(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state("42883", "chr() requires exactly 1 argument"));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    let code = extract_int64(arg, "chr")?;
    if code == 0 {
        return Err(Error::sql_state("22023", "null character not permitted"));
    }
    let code_u32 = u32::try_from(code)
        .map_err(|_| Error::sql_state("22023", format!("requested character too large for encoding: {code}")))?;
    let ch = char::from_u32(code_u32)
        .ok_or_else(|| Error::sql_state("22023", format!("requested character too large for encoding: {code}")))?;
    Ok(Value::String(ch.to_string()))
}

fn eval_ascii(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state("42883", "ascii() requires exactly 1 argument"));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    let s = extract_string(arg, "ascii")?;
    let code = s
        .chars()
        .next()
        .map_or(0_i32, |c| i32::try_from(u32::from(c)).unwrap_or(i32::MAX));
    Ok(Value::Int4(code))
}

fn eval_translate(args: &[Value]) -> Result<Value> {
    let [str_arg, from_arg, to_arg] = args else {
        return Err(Error::sql_state("42883", "translate() requires exactly 3 arguments"));
    };
    if matches!(str_arg, Value::Null) || matches!(from_arg, Value::Null) || matches!(to_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let input = extract_string(str_arg, "translate")?;
    let from = extract_string(from_arg, "translate")?;
    let to = extract_string(to_arg, "translate")?;

    let to_chars: Vec<char> = to.chars().collect();
    let mut map: HashMap<char, Option<char>> = HashMap::new();
    for (idx, fc) in from.chars().enumerate() {
        map.entry(fc).or_insert_with(|| to_chars.get(idx).copied());
    }

    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match map.get(&ch) {
            Some(Some(repl)) => out.push(*repl),
            Some(None) => {}
            None => out.push(ch),
        }
    }
    Ok(Value::String(out))
}

fn eval_overlay(args: &[Value]) -> Result<Value> {
    if args.len() != 3 && args.len() != 4 {
        return Err(Error::sql_state("42883", "overlay() requires 3 or 4 arguments"));
    }
    if args.iter().any(|v| matches!(v, Value::Null)) {
        return Ok(Value::Null);
    }
    let (Some(str_arg), Some(repl_arg), Some(start_arg)) = (args.first(), args.get(1), args.get(2)) else {
        return Err(Error::sql_state("42883", "overlay() requires 3 or 4 arguments"));
    };
    let input = extract_string(str_arg, "overlay")?;
    let repl = extract_string(repl_arg, "overlay")?;
    let start = extract_int64(start_arg, "overlay")?;
    if start <= 0 {
        return Err(Error::sql_state("22011", "negative substring length not allowed"));
    }

    let count = match args.get(3) {
        Some(v) => {
            let c = extract_int64(v, "overlay")?;
            if c < 0 {
                return Err(Error::sql_state("22011", "negative substring length not allowed"));
            }
            usize::try_from(c).unwrap_or(usize::MAX)
        }
        None => repl.chars().count(),
    };

    let start_zero = usize::try_from(start - 1).unwrap_or(usize::MAX);
    let mut out = String::with_capacity(input.len() + repl.len());
    for ch in input.chars().take(start_zero) {
        out.push(ch);
    }
    out.push_str(&repl);
    let skip_total = start_zero.saturating_add(count);
    for ch in input.chars().skip(skip_total) {
        out.push(ch);
    }
    Ok(Value::String(out))
}

fn eval_md5(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state("42883", "md5() requires exactly 1 argument"));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    let digest = match arg {
        Value::Bytes(b) => md5::compute(b),
        Value::String(s) => md5::compute(s.as_bytes()),
        other => {
            let s = extract_string(other, "md5")?;
            md5::compute(s.as_bytes())
        }
    };
    Ok(Value::String(format!("{digest:x}")))
}

fn eval_to_hex(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state("42883", "to_hex() requires exactly 1 argument"));
    };
    match arg {
        Value::Null => Ok(Value::Null),
        Value::Int2(n) => {
            let bits = u32::from_ne_bytes(i32::from(*n).to_ne_bytes());
            Ok(Value::String(format!("{bits:x}")))
        }
        Value::Int4(n) => {
            let bits = u32::from_ne_bytes(n.to_ne_bytes());
            Ok(Value::String(format!("{bits:x}")))
        }
        Value::Int8(n) => {
            let bits = u64::from_ne_bytes(n.to_ne_bytes());
            Ok(Value::String(format!("{bits:x}")))
        }
        other => Err(Error::sql_state(
            "42883",
            format!("to_hex() requires an integer argument, got {other:?}"),
        )),
    }
}

fn eval_encode(args: &[Value]) -> Result<Value> {
    let [data_arg, fmt_arg] = args else {
        return Err(Error::sql_state("42883", "encode() requires exactly 2 arguments"));
    };
    if matches!(data_arg, Value::Null) || matches!(fmt_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let bytes: Vec<u8> = match data_arg {
        Value::Bytes(b) => b.clone(),
        Value::String(s) => s.as_bytes().to_vec(),
        other => {
            return Err(Error::sql_state(
                "42883",
                format!("encode() requires bytea as first argument, got {other:?}"),
            ))
        }
    };
    let fmt = extract_string(fmt_arg, "encode")?.to_ascii_lowercase();
    let encoded = match fmt.as_str() {
        "hex" => hex::encode(bytes),
        "base64" => base64::engine::general_purpose::STANDARD.encode(bytes),
        "escape" => encode_pg_escape(&bytes),
        other => return Err(Error::sql_state("22023", format!("unrecognized encoding: \"{other}\""))),
    };
    Ok(Value::String(encoded))
}

fn encode_pg_escape(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len());
    for &b in bytes {
        if b == b'\\' {
            out.push_str("\\\\");
        } else if (0x20..=0x7E).contains(&b) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("\\{b:03o}"));
        }
    }
    out
}

fn eval_decode(args: &[Value]) -> Result<Value> {
    let [text_arg, fmt_arg] = args else {
        return Err(Error::sql_state("42883", "decode() requires exactly 2 arguments"));
    };
    if matches!(text_arg, Value::Null) || matches!(fmt_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let text = extract_string(text_arg, "decode")?;
    let fmt = extract_string(fmt_arg, "decode")?.to_ascii_lowercase();
    let decoded = match fmt.as_str() {
        "hex" => {
            let cleaned: String = text.chars().filter(|c| !c.is_ascii_whitespace()).collect();
            hex::decode(cleaned).map_err(|e| Error::sql_state("22023", format!("invalid hexadecimal data: {e}")))?
        }
        "base64" => {
            let cleaned: String = text.chars().filter(|c| !c.is_ascii_whitespace()).collect();
            base64::engine::general_purpose::STANDARD
                .decode(cleaned)
                .map_err(|e| Error::sql_state("22023", format!("invalid base64 data: {e}")))?
        }
        "escape" => decode_pg_escape(&text)?,
        other => return Err(Error::sql_state("22023", format!("unrecognized encoding: \"{other}\""))),
    };
    Ok(Value::Bytes(decoded))
}

fn decode_pg_escape(text: &str) -> Result<Vec<u8>> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0_usize;
    while let Some(&b) = bytes.get(i) {
        if b != b'\\' {
            out.push(b);
            i += 1;
            continue;
        }
        let Some(&next) = bytes.get(i + 1) else {
            return Err(Error::sql_state("22023", "invalid input syntax for type bytea"));
        };
        if next == b'\\' {
            out.push(b'\\');
            i += 2;
            continue;
        }
        let (Some(&d1), Some(&d2), Some(&d3)) = (bytes.get(i + 1), bytes.get(i + 2), bytes.get(i + 3)) else {
            return Err(Error::sql_state("22023", "invalid input syntax for type bytea"));
        };
        if !(b'0'..=b'3').contains(&d1) || !(b'0'..=b'7').contains(&d2) || !(b'0'..=b'7').contains(&d3) {
            return Err(Error::sql_state("22023", "invalid input syntax for type bytea"));
        }
        let val = (d1 - b'0') * 64 + (d2 - b'0') * 8 + (d3 - b'0');
        out.push(val);
        i += 4;
    }
    Ok(out)
}

// ============================================================================
// 4. Math / System / GUC functions
// ============================================================================

fn value_to_decimal(val: &Value, fn_name: &str) -> Result<Decimal> {
    match val {
        Value::Int2(n) => Ok(Decimal::from(*n)),
        Value::Int4(n) => Ok(Decimal::from(*n)),
        Value::Int8(n) => Ok(Decimal::from(*n)),
        Value::Float4(f) => Decimal::try_from(f64::from(*f))
            .map_err(|_| Error::sql_state("22003", format!("{fn_name}: value out of numeric range"))),
        Value::Float8(f) => Decimal::try_from(*f)
            .map_err(|_| Error::sql_state("22003", format!("{fn_name}: value out of numeric range"))),
        Value::Numeric(s) | Value::String(s) => {
            let trimmed = s.trim();
            trimmed
                .parse::<Decimal>()
                .or_else(|_| Decimal::from_scientific(trimmed))
                .map_err(|_| Error::sql_state("22P02", format!("{fn_name}: invalid numeric \"{s}\"")))
        }
        other => Err(Error::sql_state(
            "42883",
            format!("{fn_name}: expected numeric value, got {other:?}"),
        )),
    }
}

fn value_to_f64(val: &Value, fn_name: &str) -> Result<f64> {
    match val {
        Value::Int2(n) => Ok(f64::from(*n)),
        Value::Int4(n) => Ok(f64::from(*n)),
        Value::Int8(n) => Decimal::from(*n)
            .to_f64()
            .ok_or_else(|| Error::sql_state("22003", format!("{fn_name}: value out of range"))),
        Value::Float4(f) => Ok(f64::from(*f)),
        Value::Float8(f) => Ok(*f),
        Value::Numeric(s) | Value::String(s) => match crate::sql::numeric_special::parse_special(s) {
            Some(sp) => Ok(sp.to_f64()),
            None => s
                .trim()
                .parse::<f64>()
                .map_err(|_| Error::sql_state("22P02", format!("{fn_name}: invalid number \"{s}\""))),
        },
        other => Err(Error::sql_state(
            "42883",
            format!("{fn_name}: expected numeric value, got {other:?}"),
        )),
    }
}

fn eval_width_bucket(args: &[Value]) -> Result<Value> {
    let [op_arg, low_arg, high_arg, count_arg] = args else {
        return Err(Error::sql_state("42883", "width_bucket() requires exactly 4 arguments"));
    };
    if matches!(op_arg, Value::Null)
        || matches!(low_arg, Value::Null)
        || matches!(high_arg, Value::Null)
        || matches!(count_arg, Value::Null)
    {
        return Ok(Value::Null);
    }

    let count = extract_int32(count_arg, "width_bucket")?;
    if count <= 0 {
        return Err(Error::sql_state("2201G", "count must be greater than zero"));
    }

    // Try exact Decimal path first when none of the operands are floats or special numerics.
    let any_float = matches!(op_arg, Value::Float4(_) | Value::Float8(_))
        || matches!(low_arg, Value::Float4(_) | Value::Float8(_))
        || matches!(high_arg, Value::Float4(_) | Value::Float8(_));
    if !any_float {
        if let (Ok(op_d), Ok(low_d), Ok(high_d)) = (
            value_to_decimal(op_arg, "width_bucket"),
            value_to_decimal(low_arg, "width_bucket"),
            value_to_decimal(high_arg, "width_bucket"),
        ) {
            if low_d == high_d {
                return Err(Error::sql_state("2201G", "lower bound cannot equal upper bound"));
            }
            if low_d < high_d {
                if op_d < low_d {
                    return Ok(Value::Int4(0));
                }
                if op_d >= high_d {
                    return Ok(Value::Int4(count.saturating_add(1)));
                }
                if let (Some(num), Some(den)) = ((op_d - low_d).checked_mul(Decimal::from(count)), Some(high_d - low_d))
                {
                    if let Some(bucket) = (num / den).floor().to_i32() {
                        return Ok(Value::Int4((bucket + 1).clamp(1, count)));
                    }
                }
            } else {
                if op_d > low_d {
                    return Ok(Value::Int4(0));
                }
                if op_d <= high_d {
                    return Ok(Value::Int4(count.saturating_add(1)));
                }
                if let (Some(num), Some(den)) = ((low_d - op_d).checked_mul(Decimal::from(count)), Some(low_d - high_d))
                {
                    if let Some(bucket) = (num / den).floor().to_i32() {
                        return Ok(Value::Int4((bucket + 1).clamp(1, count)));
                    }
                }
            }
        }
    }

    let op = value_to_f64(op_arg, "width_bucket")?;
    let low = value_to_f64(low_arg, "width_bucket")?;
    let high = value_to_f64(high_arg, "width_bucket")?;

    if low.is_nan() || high.is_nan() || low.is_infinite() || high.is_infinite() {
        return Err(Error::sql_state("2201G", "lower bound and upper bound must be finite"));
    }
    if low.total_cmp(&high).is_eq() {
        return Err(Error::sql_state("2201G", "lower bound cannot equal upper bound"));
    }
    if op.is_nan() {
        return Ok(Value::Int4(count.saturating_add(1)));
    }

    let count_f = f64::from(count);
    let bucket = if low < high {
        if op < low {
            0
        } else if op >= high {
            count.saturating_add(1)
        } else {
            let ratio = ((op - low) / (high - low)) * count_f;
            let idx = Decimal::try_from(ratio.floor())
                .ok()
                .and_then(|d| d.to_i32())
                .unwrap_or(count - 1);
            (idx + 1).clamp(1, count)
        }
    } else if op > low {
        0
    } else if op <= high {
        count.saturating_add(1)
    } else {
        let ratio = ((low - op) / (low - high)) * count_f;
        let idx = Decimal::try_from(ratio.floor())
            .ok()
            .and_then(|d| d.to_i32())
            .unwrap_or(count - 1);
        (idx + 1).clamp(1, count)
    };
    Ok(Value::Int4(bucket))
}

const fn gcd_u128(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

fn eval_gcd(args: &[Value]) -> Result<Value> {
    let [a_arg, b_arg] = args else {
        return Err(Error::sql_state("42883", "gcd() requires exactly 2 arguments"));
    };
    if matches!(a_arg, Value::Null) || matches!(b_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let a = extract_int64(a_arg, "gcd")?;
    let b = extract_int64(b_arg, "gcd")?;
    let g = gcd_u128(i128::from(a).unsigned_abs(), i128::from(b).unsigned_abs());
    let g_i64 = i64::try_from(g).map_err(|_| Error::sql_state("22003", "bigint out of range"))?;
    Ok(Value::Int8(g_i64))
}

fn eval_lcm(args: &[Value]) -> Result<Value> {
    let [a_arg, b_arg] = args else {
        return Err(Error::sql_state("42883", "lcm() requires exactly 2 arguments"));
    };
    if matches!(a_arg, Value::Null) || matches!(b_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let a = extract_int64(a_arg, "lcm")?;
    let b = extract_int64(b_arg, "lcm")?;
    if a == 0 || b == 0 {
        return Ok(Value::Int8(0));
    }
    let ua = i128::from(a).unsigned_abs();
    let ub = i128::from(b).unsigned_abs();
    let g = gcd_u128(ua, ub);
    let lcm_val = (ua / g)
        .checked_mul(ub)
        .ok_or_else(|| Error::sql_state("22003", "bigint out of range"))?;
    let lcm_i64 = i64::try_from(lcm_val).map_err(|_| Error::sql_state("22003", "bigint out of range"))?;
    Ok(Value::Int8(lcm_i64))
}

fn eval_factorial(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state("42883", "factorial() requires exactly 1 argument"));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    let n = extract_int64(arg, "factorial")?;
    if n < 0 {
        return Err(Error::sql_state("22003", "factorial of a negative number is undefined"));
    }
    if n > 1000 {
        return Err(Error::sql_state("22003", "value overflows numeric format"));
    }
    let n_u32 = u32::try_from(n).unwrap_or(0);
    Ok(Value::Numeric(big_factorial_string(n_u32)))
}

fn big_factorial_string(n: u32) -> String {
    if n <= 1 {
        return "1".to_string();
    }
    // Base-10^9 limbs for exact arbitrary-precision factorial without overflow.
    const BASE: u64 = 1_000_000_000;
    let mut limbs: Vec<u64> = vec![1];
    for factor in 2..=u64::from(n) {
        let mut carry = 0_u64;
        for limb in &mut limbs {
            let prod = (*limb) * factor + carry;
            *limb = prod % BASE;
            carry = prod / BASE;
        }
        while carry > 0 {
            limbs.push(carry % BASE);
            carry /= BASE;
        }
    }
    let mut out = String::new();
    if let Some((&top, rest)) = limbs.split_last() {
        out.push_str(&top.to_string());
        for &limb in rest.iter().rev() {
            out.push_str(&format!("{limb:09}"));
        }
    }
    out
}

fn eval_scale(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state("42883", "scale() requires exactly 1 argument"));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    if let Value::Numeric(s) = arg {
        if crate::sql::numeric_special::is_special(s) {
            return Ok(Value::Null);
        }
    }
    let d = value_to_decimal(arg, "scale")?;
    let scale = i32::try_from(d.scale()).unwrap_or(i32::MAX);
    Ok(Value::Int4(scale))
}

fn eval_min_scale(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state("42883", "min_scale() requires exactly 1 argument"));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    if let Value::Numeric(s) = arg {
        if crate::sql::numeric_special::is_special(s) {
            return Ok(Value::Null);
        }
    }
    let d = value_to_decimal(arg, "min_scale")?;
    let scale = i32::try_from(d.normalize().scale()).unwrap_or(i32::MAX);
    Ok(Value::Int4(scale))
}

fn eval_trim_scale(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state("42883", "trim_scale() requires exactly 1 argument"));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    if let Value::Numeric(s) = arg {
        if let Some(sp) = crate::sql::numeric_special::special_of(s) {
            return Ok(sp.to_value());
        }
    }
    let d = value_to_decimal(arg, "trim_scale")?;
    let norm = d.normalize();
    let text = if norm.is_zero() {
        "0".to_string()
    } else {
        norm.to_string()
    };
    Ok(Value::Numeric(text))
}

fn eval_div(args: &[Value]) -> Result<Value> {
    let [y_arg, x_arg] = args else {
        return Err(Error::sql_state("42883", "div() requires exactly 2 arguments"));
    };
    if matches!(y_arg, Value::Null) || matches!(x_arg, Value::Null) {
        return Ok(Value::Null);
    }

    if let Some(special_val) =
        crate::sql::numeric_special::special_arith(crate::sql::numeric_special::ArithOp::Div, y_arg, x_arg)?
    {
        if let Value::Numeric(ref s) = special_val {
            if crate::sql::numeric_special::is_special(s) {
                return Ok(special_val);
            }
        }
    }

    let y = value_to_decimal(y_arg, "div")?;
    let x = value_to_decimal(x_arg, "div")?;
    if x.is_zero() {
        return Err(Error::sql_state("22012", "division by zero"));
    }
    let q = (y / x).trunc().normalize();
    let text = if q.is_zero() { "0".to_string() } else { q.to_string() };
    Ok(Value::Numeric(text))
}

#[derive(Clone, Copy)]
enum TrigOp {
    Sin,
    Cos,
    Tan,
}

fn eval_trig_deg(args: &[Value], op: TrigOp) -> Result<Value> {
    let fn_name = match op {
        TrigOp::Sin => "sind",
        TrigOp::Cos => "cosd",
        TrigOp::Tan => "tand",
    };
    let [arg] = args else {
        return Err(Error::sql_state(
            "42883",
            format!("{fn_name}() requires exactly 1 argument"),
        ));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    let deg = value_to_f64(arg, fn_name)?;
    if deg.is_nan() {
        return Ok(Value::Float8(f64::NAN));
    }
    if deg.is_infinite() {
        return Err(Error::sql_state("22003", "input is out of range"));
    }

    let rem = deg.rem_euclid(360.0);
    let result = match op {
        TrigOp::Sin => {
            if rem.total_cmp(&0.0).is_eq() || rem.total_cmp(&180.0).is_eq() {
                0.0
            } else if rem.total_cmp(&30.0).is_eq() || rem.total_cmp(&150.0).is_eq() {
                0.5
            } else if rem.total_cmp(&90.0).is_eq() {
                1.0
            } else if rem.total_cmp(&210.0).is_eq() || rem.total_cmp(&330.0).is_eq() {
                -0.5
            } else if rem.total_cmp(&270.0).is_eq() {
                -1.0
            } else {
                rem.to_radians().sin()
            }
        }
        TrigOp::Cos => {
            if rem.total_cmp(&0.0).is_eq() {
                1.0
            } else if rem.total_cmp(&60.0).is_eq() || rem.total_cmp(&300.0).is_eq() {
                0.5
            } else if rem.total_cmp(&90.0).is_eq() || rem.total_cmp(&270.0).is_eq() {
                0.0
            } else if rem.total_cmp(&120.0).is_eq() || rem.total_cmp(&240.0).is_eq() {
                -0.5
            } else if rem.total_cmp(&180.0).is_eq() {
                -1.0
            } else {
                rem.to_radians().cos()
            }
        }
        TrigOp::Tan => {
            if rem.total_cmp(&0.0).is_eq() || rem.total_cmp(&180.0).is_eq() {
                0.0
            } else if rem.total_cmp(&45.0).is_eq() || rem.total_cmp(&225.0).is_eq() {
                1.0
            } else if rem.total_cmp(&135.0).is_eq() || rem.total_cmp(&315.0).is_eq() {
                -1.0
            } else if rem.total_cmp(&90.0).is_eq() {
                f64::INFINITY
            } else if rem.total_cmp(&270.0).is_eq() {
                f64::NEG_INFINITY
            } else {
                rem.to_radians().tan()
            }
        }
    };
    Ok(Value::Float8(result))
}

fn eval_isfinite(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state("42883", "isfinite() requires exactly 1 argument"));
    };
    match arg {
        Value::Null => Ok(Value::Null),
        Value::Float4(f) => Ok(Value::Boolean(f.is_finite())),
        Value::Float8(f) => Ok(Value::Boolean(f.is_finite())),
        Value::Numeric(s) => Ok(Value::Boolean(!crate::sql::numeric_special::is_special(s))),
        Value::Date(_) | Value::Timestamp(_) | Value::Time(_) | Value::Interval(_) => Ok(Value::Boolean(true)),
        other => Err(Error::sql_state(
            "42883",
            format!("isfinite() is not supported for {other:?}"),
        )),
    }
}

fn eval_num_nonnulls(args: &[Value]) -> Value {
    let count = args.iter().filter(|v| !matches!(v, Value::Null)).count();
    Value::Int4(i32::try_from(count).unwrap_or(i32::MAX))
}

fn eval_num_nulls(args: &[Value]) -> Value {
    let count = args.iter().filter(|v| matches!(v, Value::Null)).count();
    Value::Int4(i32::try_from(count).unwrap_or(i32::MAX))
}

fn estimate_column_size(val: &Value) -> usize {
    match val {
        Value::Null => 0,
        Value::Boolean(_) => 1,
        Value::Int2(_) => 2,
        Value::Int4(_) | Value::Float4(_) | Value::Date(_) | Value::DictRef { .. } => 4,
        Value::Int8(_) | Value::Float8(_) | Value::Timestamp(_) | Value::Time(_) | Value::ColumnarRef => 8,
        Value::Uuid(_) | Value::Interval(_) => 16,
        Value::String(s) | Value::Json(s) | Value::Numeric(s) => s.len().saturating_add(4),
        Value::Bytes(b) => b.len().saturating_add(4),
        Value::Vector(v) => v.len().saturating_mul(4).saturating_add(4),
        Value::Array(items) => items
            .iter()
            .fold(24_usize, |acc, item| acc.saturating_add(estimate_column_size(item))),
        Value::CasRef { .. } => 32,
        Value::PgScalar(s) => s.0.to_pg_text().len().saturating_add(4),
    }
}

fn eval_pg_column_size(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state(
            "42883",
            "pg_column_size() requires exactly 1 argument",
        ));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    let size = i32::try_from(estimate_column_size(arg)).unwrap_or(i32::MAX);
    Ok(Value::Int4(size))
}

fn eval_pg_current_logfile(args: &[Value]) -> Result<Value> {
    if args.len() > 1 {
        return Err(Error::sql_state(
            "42883",
            "pg_current_logfile() accepts 0 or 1 arguments",
        ));
    }
    if let Some(fmt_arg) = args.first() {
        if matches!(fmt_arg, Value::Null) {
            return Ok(Value::Null);
        }
        let fmt = extract_string(fmt_arg, "pg_current_logfile")?;
        if !matches!(fmt.as_str(), "stderr" | "csvlog" | "jsonlog") {
            return Err(Error::sql_state(
                "22023",
                format!("log format \"{fmt}\" is not supported"),
            ));
        }
    }
    Ok(Value::Null)
}

fn eval_server_start_time(args: &[Value]) -> Result<Value> {
    if !args.is_empty() {
        return Err(Error::sql_state("42883", "function takes 0 arguments"));
    }
    Ok(Value::Timestamp(postmaster_start_time()))
}

fn eval_txid_current(args: &[Value]) -> Result<Value> {
    if !args.is_empty() {
        return Err(Error::sql_state("42883", "function takes 0 arguments"));
    }
    if let Some(state) = crate::session_scoped_state_tls() {
        if let Some(xid) = state.snapshot().backend_xid {
            if xid > 0 {
                return Ok(Value::Int8(i64::from(xid)));
            }
        }
    }
    let next = TXID_FALLBACK_COUNTER.fetch_add(1, Ordering::Relaxed);
    Ok(Value::Int8(next))
}

fn is_valid_custom_guc_name(name: &str) -> bool {
    let Some((prefix, suffix)) = name.split_once('.') else {
        return false;
    };
    let valid_part = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    valid_part(prefix) && valid_part(suffix)
}

fn is_valid_search_path(raw: &str) -> bool {
    if raw.trim().is_empty() {
        return true;
    }
    raw.split(',').all(|entry| {
        let entry = entry.trim().trim_matches('"');
        !entry.is_empty()
            && entry
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$')
    })
}

fn eval_set_config(args: &[Value]) -> Result<Value> {
    let [name_arg, val_arg, is_local_arg] = args else {
        return Err(Error::sql_state("42883", "set_config() requires exactly 3 arguments"));
    };
    if matches!(name_arg, Value::Null) {
        return Ok(Value::Null);
    }

    let raw_name = extract_string(name_arg, "set_config")?;
    let name = raw_name.trim().to_ascii_lowercase();
    let is_local = match is_local_arg {
        Value::Boolean(b) => *b,
        Value::Null => false,
        other => {
            return Err(Error::sql_state(
                "42883",
                format!("set_config() is_local must be boolean, got {other:?}"),
            ))
        }
    };

    let known = crate::sql::settings::is_registered(&name) || crate::sql::params::find(&name).is_some();
    let is_custom = is_valid_custom_guc_name(&name);
    if !known && !is_custom {
        return Err(Error::sql_state(
            "42704",
            format!("unrecognized configuration parameter \"{raw_name}\""),
        ));
    }

    if matches!(
        name.as_str(),
        "server_version" | "server_encoding" | "max_connections" | "port" | "authentication_timeout"
    ) {
        return Err(Error::sql_state(
            "55P02",
            format!("parameter \"{name}\" cannot be changed now"),
        ));
    }

    if matches!(val_arg, Value::Null) {
        if let Some(state) = crate::session_scoped_state_tls() {
            if name == "application_name" {
                if is_local {
                    state.set_local_application_name("");
                } else {
                    state.set_application_name("");
                }
            } else if !is_local {
                state.reset_guc(&name);
            }
        }
        let reset_text = crate::sql::settings::default_value(&name)
            .map(|v| crate::sql::settings::render_value(&v))
            .unwrap_or_default();
        return Ok(Value::String(reset_text));
    }

    let new_value = extract_string(val_arg, "set_config")?;
    if name == "search_path" && !is_valid_search_path(&new_value) {
        return Err(Error::sql_state(
            "22023",
            format!("invalid value for parameter \"search_path\": \"{new_value}\""),
        ));
    }

    let parsed = if name == "application_name" || (is_custom && !name.starts_with("hdb.")) {
        crate::sql::settings::SettingValue::String(new_value.clone())
    } else {
        crate::sql::settings::parse_setting_value(&new_value)
    };
    crate::sql::settings::SessionSettings::validate(&name, &parsed)?;

    if let Some(state) = crate::session_scoped_state_tls() {
        if name == "application_name" {
            if is_local {
                state.set_local_application_name(&new_value);
            } else {
                state.set_application_name(&new_value);
            }
        } else if is_local {
            state.set_local_guc(&name, parsed);
        } else {
            state.set_guc(&name, parsed);
        }
    }

    Ok(Value::String(new_value))
}

fn eval_pipe_sql(args: &[Value]) -> Result<Value> {
    let [arg] = args else {
        return Err(Error::sql_state("42883", "pipe_sql() requires exactly 1 argument"));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    let raw = extract_string(arg, "pipe_sql")?;
    crate::repl::pipe_syntax::desugar_pipe_query(&raw, None)
        .map(Value::String)
        .map_err(Error::sql_parse)
}

fn eval_pg_input_is_valid(args: &[Value]) -> Result<Value> {
    let [str_arg, type_arg] = args else {
        return Err(Error::sql_state("42883", "pg_input_is_valid() requires 2 arguments"));
    };
    if matches!(str_arg, Value::Null) || matches!(type_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let input = extract_string(str_arg, "pg_input_is_valid")?;
    let type_name = extract_string(type_arg, "pg_input_is_valid")?;
    match check_pg_input_validity(&input, &type_name)? {
        None => Ok(Value::Boolean(true)),
        Some(_) => Ok(Value::Boolean(false)),
    }
}

fn eval_pg_input_error_info(args: &[Value]) -> Result<Value> {
    let row = eval_pg_input_error_info_row(args)?;
    let fmt_field = |v: &Value| match v {
        Value::Null => String::new(),
        Value::String(s) => {
            if s.contains(',') || s.contains('"') || s.contains('(') || s.contains(')') {
                format!("\"{}\"", s.replace('"', "\"\""))
            } else {
                s.clone()
            }
        }
        other => other.to_string(),
    };
    Ok(Value::String(format!(
        "({},{},{},{})",
        fmt_field(row.first().unwrap_or(&Value::Null)),
        fmt_field(row.get(1).unwrap_or(&Value::Null)),
        fmt_field(row.get(2).unwrap_or(&Value::Null)),
        fmt_field(row.get(3).unwrap_or(&Value::Null)),
    )))
}

/// Evaluate `pg_input_error_info(str text, type_name text)` -> 4 columns
/// `(message text, detail text, hint text, sql_error_code text)`.
pub fn eval_pg_input_error_info_row(args: &[Value]) -> Result<Vec<Value>> {
    let [str_arg, type_arg] = args else {
        return Err(Error::sql_state("42883", "pg_input_error_info() requires 2 arguments"));
    };
    if matches!(type_arg, Value::Null) || matches!(str_arg, Value::Null) {
        return Ok(vec![Value::Null, Value::Null, Value::Null, Value::Null]);
    }
    let input = extract_string(str_arg, "pg_input_error_info")?;
    let type_name = extract_string(type_arg, "pg_input_error_info")?;
    match check_pg_input_validity(&input, &type_name)? {
        None => Ok(vec![Value::Null, Value::Null, Value::Null, Value::Null]),
        Some((msg, code)) => Ok(vec![
            Value::String(msg),
            Value::Null,
            Value::Null,
            Value::String(code.to_string()),
        ]),
    }
}

fn check_pg_input_validity(input: &str, raw_type_name: &str) -> Result<Option<(String, &'static str)>> {
    let cleaned = raw_type_name.trim();
    let no_catalog = cleaned
        .strip_prefix("pg_catalog.")
        .or_else(|| cleaned.strip_prefix("PG_CATALOG."))
        .unwrap_or(cleaned)
        .trim();
    let (base_raw, mod_str) = match no_catalog.find('(') {
        Some(open) => {
            let base = no_catalog[..open].trim();
            let mods = no_catalog[open + 1..].trim().trim_end_matches(')');
            (base, Some(mods))
        }
        None => (no_catalog, None),
    };
    let lower_owned = base_raw.trim_matches('"').to_ascii_lowercase();
    let trimmed = input.trim();

    let err = match lower_owned.as_str() {
        "bool" | "boolean" => {
            if matches!(
                trimmed.to_ascii_lowercase().as_str(),
                "true" | "t" | "yes" | "y" | "on" | "1" | "false" | "f" | "no" | "n" | "off" | "0"
            ) {
                None
            } else {
                Some((
                    format!("invalid input syntax for type boolean: \"{input}\""),
                    "22P02",
                ))
            }
        }
        "int2" | "smallint" => match trimmed.parse::<i128>() {
            Ok(v) if i16::try_from(v).is_ok() => None,
            Ok(_) => Some((
                format!("value \"{input}\" is out of range for type smallint"),
                "22003",
            )),
            Err(_) => Some((
                format!("invalid input syntax for type smallint: \"{input}\""),
                "22P02",
            )),
        },
        "int4" | "int" | "integer" => match trimmed.parse::<i128>() {
            Ok(v) if i32::try_from(v).is_ok() => None,
            Ok(_) => Some((
                format!("value \"{input}\" is out of range for type integer"),
                "22003",
            )),
            Err(_) => Some((
                format!("invalid input syntax for type integer: \"{input}\""),
                "22P02",
            )),
        },
        "oid" => match trimmed.parse::<i128>() {
            Ok(v) if u32::try_from(v).is_ok() => None,
            Ok(_) => Some((format!("value \"{input}\" is out of range for type oid"), "22003")),
            Err(_) => Some((format!("invalid input syntax for type oid: \"{input}\""), "22P02")),
        },
        "int8" | "bigint" => match trimmed.parse::<i128>() {
            Ok(v) if i64::try_from(v).is_ok() => None,
            Ok(_) => Some((
                format!("value \"{input}\" is out of range for type bigint"),
                "22003",
            )),
            Err(_) => Some((
                format!("invalid input syntax for type bigint: \"{input}\""),
                "22P02",
            )),
        },
        "float4" | "real" => {
            let low = trimmed.to_ascii_lowercase();
            if matches!(low.as_str(), "nan" | "inf" | "+inf" | "-inf" | "infinity" | "+infinity" | "-infinity") {
                None
            } else if trimmed.is_empty() || trimmed.parse::<f32>().is_err() {
                Some((
                    format!("invalid input syntax for type real: \"{input}\""),
                    "22P02",
                ))
            } else {
                None
            }
        }
        "float8" | "double precision" => {
            let low = trimmed.to_ascii_lowercase();
            if matches!(low.as_str(), "nan" | "inf" | "+inf" | "-inf" | "infinity" | "+infinity" | "-infinity") {
                None
            } else if trimmed.is_empty() || trimmed.parse::<f64>().is_err() {
                Some((
                    format!("invalid input syntax for type double precision: \"{input}\""),
                    "22P02",
                ))
            } else {
                None
            }
        }
        "numeric" | "decimal" => {
            let low = trimmed.to_ascii_lowercase();
            if matches!(low.as_str(), "nan" | "infinity" | "+infinity" | "-infinity") {
                None
            } else if trimmed.is_empty()
                || trimmed.contains('_')
                || (Decimal::from_str_exact(trimmed).is_err() && Decimal::from_scientific(trimmed).is_err())
            {
                Some((
                    format!("invalid input syntax for type numeric: \"{input}\""),
                    "22P02",
                ))
            } else if let Some(mods) = mod_str {
                let parts: Vec<i32> = mods.split(',').filter_map(|p| p.trim().parse::<i32>().ok()).collect();
                if let Some(&prec) = parts.first() {
                    let scale = parts.get(1).copied().unwrap_or(0);
                    let d = Decimal::from_str_exact(trimmed)
                        .or_else(|_| Decimal::from_scientific(trimmed))
                        .unwrap_or(Decimal::ZERO);
                    let rounded = d.round_dp(scale.max(0) as u32);
                    let int_limit = prec - scale;
                    if int_limit >= 0 && rounded.trunc().mantissa().unsigned_abs() >= 10_u128.pow(int_limit as u32) {
                        Some(("numeric field overflow".to_string(), "22003"))
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            }
        }
        "uuid" => {
            if uuid::Uuid::parse_str(trimmed).is_ok() {
                None
            } else {
                Some((format!("invalid input syntax for type uuid: \"{input}\""), "22P02"))
            }
        }
        "date" => {
            let low = trimmed.to_ascii_lowercase();
            if matches!(low.as_str(), "today" | "tomorrow" | "yesterday" | "now" | "epoch" | "infinity" | "+infinity" | "-infinity")
                || NaiveDate::parse_from_str(trimmed, "%Y-%m-%d").is_ok()
                || NaiveDate::parse_from_str(trimmed, "%Y/%m/%d").is_ok()
            {
                None
            } else {
                Some((format!("invalid input syntax for type date: \"{input}\""), "22007"))
            }
        }
        "time" | "time without time zone" => {
            let low = trimmed.to_ascii_lowercase();
            if matches!(low.as_str(), "allballs" | "now")
                || NaiveTime::parse_from_str(trimmed, "%H:%M:%S").is_ok()
                || NaiveTime::parse_from_str(trimmed, "%H:%M:%S%.f").is_ok()
                || NaiveTime::parse_from_str(trimmed, "%H:%M").is_ok()
            {
                None
            } else {
                Some((format!("invalid input syntax for type time: \"{input}\""), "22007"))
            }
        }
        "timestamp" | "timestamp without time zone" | "timestamptz" | "timestamp with time zone" => {
            let low = trimmed.to_ascii_lowercase();
            if matches!(low.as_str(), "now" | "today" | "tomorrow" | "yesterday" | "epoch" | "infinity" | "+infinity" | "-infinity")
                || DateTime::parse_from_rfc3339(trimmed).is_ok()
                || DateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S%.f%#z").is_ok()
                || DateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S%#z").is_ok()
                || NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S%.f").is_ok()
                || NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S").is_ok()
                || NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M").is_ok()
                || NaiveDate::parse_from_str(trimmed, "%Y-%m-%d").is_ok()
            {
                None
            } else {
                Some((format!("invalid input syntax for type {base_raw}: \"{input}\""), "22007"))
            }
        }
        "interval" => match crate::sql::Planner::parse_interval_text(trimmed) {
            Ok(_) => None,
            Err(_) => Some((format!("invalid input syntax for type interval: \"{input}\""), "22007")),
        },
        "json" | "jsonb" => match serde_json::from_str::<serde_json::Value>(input) {
            Ok(_) => None,
            Err(_) => Some((format!("invalid input syntax for type {base_raw}: \"{input}\""), "22P02")),
        },
        "bytea" => {
            if let Some(hex) = trimmed.strip_prefix("\\x") {
                if hex.len() % 2 != 0 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                    Some(("invalid hexadecimal data: odd number of digits".to_string(), "22P02"))
                } else {
                    None
                }
            } else {
                None
            }
        }
        "text" | "varchar" | "character varying" | "char" | "bpchar" | "character" | "name" => None,
        other if wave3_pg_input_data_type(other).is_some() => {
            let dt = wave3_pg_input_data_type(other).unwrap_or(DataType::Text);
            match crate::pg_scalar::PgScalar::parse_for_data_type(&dt, trimmed) {
                Ok(_) => None,
                Err(e) => Some((e.to_string(), "22P02")),
            }
        }
        _ => {
            return Err(Error::sql_state(
                "42704",
                format!("type \"{raw_type_name}\" does not exist"),
            ));
        }
    };
    Ok(err)
}

fn wave3_pg_input_data_type(lower_name: &str) -> Option<DataType> {
    match lower_name {
        "jsonpath" => Some(DataType::Jsonpath),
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
        "inet" => Some(DataType::Inet),
        "cidr" => Some(DataType::Cidr),
        "macaddr" => Some(DataType::Macaddr),
        "macaddr8" => Some(DataType::Macaddr8),
        "point" => Some(DataType::Point),
        "line" => Some(DataType::Line),
        "lseg" => Some(DataType::Lseg),
        "box" => Some(DataType::Box2D),
        "path" => Some(DataType::GeoPath),
        "polygon" => Some(DataType::Polygon),
        "circle" => Some(DataType::Circle),
        "oid" => Some(DataType::Oid),
        "money" => Some(DataType::Money),
        "pg_lsn" => Some(DataType::PgLsn),
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn strip_prefix_and_type_inference() {
        assert!(is_pg_compat_function("array_positions"));
        assert!(is_pg_compat_function("pg_catalog.array_positions"));
        assert!(is_pg_compat_function("PG_CATALOG.FORMAT"));
        assert!(!is_pg_compat_function("nonexistent_fn"));
        assert_eq!(
            infer_pg_compat_return_type("pg_catalog.regexp_instr"),
            Some(DataType::Int4)
        );
        assert_eq!(
            infer_pg_compat_return_type("pg_catalog.factorial"),
            Some(DataType::Numeric)
        );
    }

    #[test]
    fn array_helpers_pg_semantics() {
        let arr = Value::Array(vec![Value::Int4(1), Value::Null, Value::Int4(2), Value::Null]);
        assert_eq!(
            eval_pg_compat_function("array_positions", &[arr.clone(), Value::Null])
                .unwrap()
                .unwrap(),
            Value::Array(vec![Value::Int4(2), Value::Int4(4)])
        );
        assert_eq!(
            eval_pg_compat_function("array_positions", &[Value::Null, Value::Int4(1)])
                .unwrap()
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_pg_compat_function("array_ndims", &[Value::Array(vec![])])
                .unwrap()
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_pg_compat_function("array_ndims", std::slice::from_ref(&arr))
                .unwrap()
                .unwrap(),
            Value::Int4(1)
        );
        assert_eq!(
            eval_pg_compat_function(
                "array_dims",
                &[Value::Array(vec![
                    Value::Array(vec![Value::Int4(1), Value::Int4(2)]),
                    Value::Array(vec![Value::Int4(3), Value::Int4(4)]),
                ])]
            )
            .unwrap()
            .unwrap(),
            Value::String("[1:2][1:2]".to_string())
        );
        assert_eq!(
            eval_pg_compat_function("trim_array", &[arr.clone(), Value::Int4(2)])
                .unwrap()
                .unwrap(),
            Value::Array(vec![Value::Int4(1), Value::Null])
        );
        assert_eq!(
            eval_pg_compat_function("trim_array", &[arr.clone(), Value::Int4(4)])
                .unwrap()
                .unwrap(),
            Value::Array(vec![])
        );
        let err = eval_pg_compat_function("trim_array", &[arr, Value::Int4(5)])
            .unwrap()
            .unwrap_err();
        assert_eq!(err.raised_sqlstate(), Some("2202E"));
        assert_eq!(
            eval_pg_compat_function(
                "array_fill",
                &[Value::Int4(7), Value::Array(vec![Value::Int4(2), Value::Int4(2)]),]
            )
            .unwrap()
            .unwrap(),
            Value::Array(vec![
                Value::Array(vec![Value::Int4(7), Value::Int4(7)]),
                Value::Array(vec![Value::Int4(7), Value::Int4(7)]),
            ])
        );
    }

    #[test]
    fn regex_functions_pg_semantics() {
        assert_eq!(
            eval_pg_compat_function(
                "regexp_instr",
                &[
                    Value::String("foobarbaz".into()),
                    Value::String("b(a)r".into()),
                    Value::Int4(1),
                    Value::Int4(1),
                    Value::Int4(0),
                    Value::String(String::new()),
                    Value::Int4(1),
                ]
            )
            .unwrap()
            .unwrap(),
            Value::Int4(5)
        );
        assert_eq!(
            eval_pg_compat_function(
                "regexp_instr",
                &[
                    Value::String("ababab".into()),
                    Value::String("ab".into()),
                    Value::Int4(2),
                    Value::Int4(2),
                    Value::Int4(1),
                ]
            )
            .unwrap()
            .unwrap(),
            Value::Int4(7)
        );
        assert_eq!(
            eval_pg_compat_function(
                "regexp_substr",
                &[
                    Value::String("foobarbaz".into()),
                    Value::String("b(a.)".into()),
                    Value::Int4(1),
                    Value::Int4(1),
                    Value::String(String::new()),
                    Value::Int4(1),
                ]
            )
            .unwrap()
            .unwrap(),
            Value::String("ar".into())
        );
        assert_eq!(
            eval_pg_compat_function(
                "regexp_match",
                &[Value::String("foobar".into()), Value::String("o(o)(b)".into())]
            )
            .unwrap()
            .unwrap(),
            Value::Array(vec![Value::String("o".into()), Value::String("b".into())])
        );
        assert_eq!(
            eval_pg_compat_function(
                "regexp_count",
                &[
                    Value::String("AaA".into()),
                    Value::String("a".into()),
                    Value::Int4(1),
                    Value::String("i".into()),
                ]
            )
            .unwrap()
            .unwrap(),
            Value::Int4(3)
        );
    }

    #[test]
    fn format_quoting_and_strings() {
        assert_eq!(
            eval_pg_compat_function(
                "format",
                &[
                    Value::String("%2$s %1$I %3$L".into()),
                    Value::String("MyCol".into()),
                    Value::String("hi".into()),
                    Value::String("a'b".into()),
                ]
            )
            .unwrap()
            .unwrap(),
            Value::String("hi \"MyCol\" 'a''b'".into())
        );
        let null_ident_err = eval_pg_compat_function("format", &[Value::String("%I".into()), Value::Null])
            .unwrap()
            .unwrap_err();
        assert_eq!(null_ident_err.raised_sqlstate(), Some("22004"));

        assert_eq!(
            eval_pg_compat_function("quote_nullable", &[Value::Null])
                .unwrap()
                .unwrap(),
            Value::String("NULL".into())
        );
        assert_eq!(
            eval_pg_compat_function("quote_literal", &[Value::String("a\\b'c".into())])
                .unwrap()
                .unwrap(),
            Value::String("E'a\\\\b''c'".into())
        );
        assert_eq!(
            eval_pg_compat_function("parse_ident", &[Value::String("Public.\"My\"\"Col\"".into())])
                .unwrap()
                .unwrap(),
            Value::Array(vec![Value::String("public".into()), Value::String("My\"Col".into()),])
        );
        assert_eq!(
            eval_pg_compat_function("chr", &[Value::Int4(0)])
                .unwrap()
                .unwrap_err()
                .raised_sqlstate(),
            Some("22023")
        );
        assert_eq!(
            eval_pg_compat_function(
                "overlay",
                &[
                    Value::String("Txxxxas".into()),
                    Value::String("hom".into()),
                    Value::Int4(2),
                    Value::Int4(4),
                ]
            )
            .unwrap()
            .unwrap(),
            Value::String("Thomas".into())
        );
        assert_eq!(
            eval_pg_compat_function(
                "translate",
                &[
                    Value::String("12345".into()),
                    Value::String("143".into()),
                    Value::String("ax".into()),
                ]
            )
            .unwrap()
            .unwrap(),
            Value::String("a2x5".into())
        );
    }

    #[test]
    fn math_and_encoding_and_set_config() {
        assert_eq!(
            eval_pg_compat_function(
                "width_bucket",
                &[Value::Int4(5), Value::Int4(0), Value::Int4(10), Value::Int4(5)]
            )
            .unwrap()
            .unwrap(),
            Value::Int4(3)
        );
        assert_eq!(
            eval_pg_compat_function(
                "width_bucket",
                &[Value::Int4(9), Value::Int4(10), Value::Int4(0), Value::Int4(5)]
            )
            .unwrap()
            .unwrap(),
            Value::Int4(1)
        );
        assert_eq!(
            eval_pg_compat_function("gcd", &[Value::Int4(12), Value::Int4(-18)])
                .unwrap()
                .unwrap(),
            Value::Int8(6)
        );
        assert_eq!(
            eval_pg_compat_function("lcm", &[Value::Int4(12), Value::Int4(18)])
                .unwrap()
                .unwrap(),
            Value::Int8(36)
        );
        assert_eq!(
            eval_pg_compat_function("factorial", &[Value::Int4(25)])
                .unwrap()
                .unwrap(),
            Value::Numeric("15511210043330985984000000".into())
        );
        assert_eq!(
            eval_pg_compat_function("scale", &[Value::Numeric("8.410".into())])
                .unwrap()
                .unwrap(),
            Value::Int4(3)
        );
        assert_eq!(
            eval_pg_compat_function("min_scale", &[Value::Numeric("8.4100".into())])
                .unwrap()
                .unwrap(),
            Value::Int4(2)
        );
        assert_eq!(
            eval_pg_compat_function("trim_scale", &[Value::Numeric("8.4100".into())])
                .unwrap()
                .unwrap(),
            Value::Numeric("8.41".into())
        );
        assert_eq!(
            eval_pg_compat_function("div", &[Value::Numeric("9".into()), Value::Numeric("4".into())])
                .unwrap()
                .unwrap(),
            Value::Numeric("2".into())
        );
        assert_eq!(
            eval_pg_compat_function("sind", &[Value::Float8(30.0)])
                .unwrap()
                .unwrap(),
            Value::Float8(0.5)
        );
        assert_eq!(
            eval_pg_compat_function("isfinite", &[Value::Float8(f64::INFINITY)])
                .unwrap()
                .unwrap(),
            Value::Boolean(false)
        );
        assert_eq!(
            eval_pg_compat_function(
                "num_nonnulls",
                &[Value::Int4(1), Value::Null, Value::String("x".into())]
            )
            .unwrap()
            .unwrap(),
            Value::Int4(2)
        );
        assert_eq!(
            eval_pg_compat_function("num_nulls", &[Value::Int4(1), Value::Null, Value::Null])
                .unwrap()
                .unwrap(),
            Value::Int4(2)
        );
        let raw = Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef]);
        let enc = eval_pg_compat_function("encode", &[raw.clone(), Value::String("base64".into())])
            .unwrap()
            .unwrap();
        assert_eq!(
            eval_pg_compat_function("decode", &[enc, Value::String("base64".into())])
                .unwrap()
                .unwrap(),
            raw
        );
        assert_eq!(
            eval_pg_compat_function(
                "set_config",
                &[
                    Value::String("app.tenant_id".into()),
                    Value::String("42".into()),
                    Value::Boolean(false),
                ]
            )
            .unwrap()
            .unwrap(),
            Value::String("42".into())
        );
    }

    #[test]
    fn temporal_generate_series_forward_reverse_and_months() {
        assert!(eval_temporal_generate_series(&[Value::Int4(1), Value::Int4(5)]).is_none());

        let d1 = Value::Date(NaiveDate::from_ymd_opt(2024, 1, 31).unwrap());
        let d2 = Value::Date(NaiveDate::from_ymd_opt(2024, 4, 30).unwrap());
        let (schema, rows) = eval_temporal_generate_series(&[d1, d2, Value::String("1 month".into())])
            .unwrap()
            .unwrap();
        assert_eq!(schema.columns.len(), 1);
        assert_eq!(rows.len(), 4);
        assert_eq!(
            rows[1].values[0],
            Value::Timestamp(DateTime::from_naive_utc_and_offset(
                NaiveDate::from_ymd_opt(2024, 2, 29)
                    .unwrap()
                    .and_hms_opt(0, 0, 0)
                    .unwrap(),
                Utc
            ))
        );

        let t1 = Value::Timestamp(DateTime::from_naive_utc_and_offset(
            NaiveDate::from_ymd_opt(2024, 1, 5)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap(),
            Utc,
        ));
        let t2 = Value::Timestamp(DateTime::from_naive_utc_and_offset(
            NaiveDate::from_ymd_opt(2024, 1, 3)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap(),
            Utc,
        ));
        let (_, rev_rows) = eval_temporal_generate_series(&[t1.clone(), t2.clone(), Value::String("-1 day".into())])
            .unwrap()
            .unwrap();
        assert_eq!(rev_rows.len(), 3);

        let zero_err = eval_temporal_generate_series(&[t1, t2, Value::Interval(0)])
            .unwrap()
            .unwrap_err();
        assert_eq!(zero_err.raised_sqlstate(), Some("22023"));
    }

    #[test]
    fn uuid_v7_v4_and_extractors() {
        assert!(is_pg_compat_function("uuidv7"));
        assert!(is_pg_compat_function("pg_catalog.uuidv7"));
        assert!(is_pg_compat_function("uuidv4"));
        assert!(is_pg_compat_function("pg_catalog.uuid_extract_version"));
        assert!(is_pg_compat_function("pg_catalog.uuid_extract_timestamp"));
        assert_eq!(infer_pg_compat_return_type("uuidv7"), Some(DataType::Uuid));
        assert_eq!(infer_pg_compat_return_type("uuidv4"), Some(DataType::Uuid));
        assert_eq!(
            infer_pg_compat_return_type("uuid_extract_version"),
            Some(DataType::Int2)
        );
        assert_eq!(
            infer_pg_compat_return_type("uuid_extract_timestamp"),
            Some(DataType::Timestamptz)
        );

        let v4 = eval_pg_compat_function("uuidv4", &[]).unwrap().unwrap();
        assert_eq!(
            eval_pg_compat_function("uuid_extract_version", std::slice::from_ref(&v4))
                .unwrap()
                .unwrap(),
            Value::Int2(4)
        );
        assert_eq!(
            eval_pg_compat_function("uuid_extract_timestamp", &[v4])
                .unwrap()
                .unwrap(),
            Value::Null
        );

        let before_ms = Utc::now().timestamp_millis();
        let v7 = eval_pg_compat_function("pg_catalog.uuidv7", &[]).unwrap().unwrap();
        let after_ms = Utc::now().timestamp_millis();
        assert_eq!(
            eval_pg_compat_function("uuid_extract_version", std::slice::from_ref(&v7))
                .unwrap()
                .unwrap(),
            Value::Int2(7)
        );
        let Value::Timestamp(extracted_ts) = eval_pg_compat_function("uuid_extract_timestamp", &[v7])
            .unwrap()
            .unwrap()
        else {
            panic!("expected timestamp");
        };
        assert!(extracted_ts.timestamp_millis() >= before_ms);
        assert!(extracted_ts.timestamp_millis() <= after_ms);

        // Shift and NULL propagation
        let shifted = eval_pg_compat_function("uuidv7", &[Value::Interval(60_000_000)])
            .unwrap()
            .unwrap();
        let Value::Timestamp(shifted_ts) = eval_pg_compat_function("uuid_extract_timestamp", &[shifted])
            .unwrap()
            .unwrap()
        else {
            panic!("expected shifted timestamp");
        };
        assert!(shifted_ts.timestamp_millis() >= before_ms + 60_000);
        assert_eq!(
            eval_pg_compat_function("uuidv7", &[Value::Null]).unwrap().unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_pg_compat_function("uuid_extract_version", &[Value::Null])
                .unwrap()
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_pg_compat_function("uuid_extract_timestamp", &[Value::Null])
                .unwrap()
                .unwrap(),
            Value::Null
        );
    }

    #[test]
    fn date_bin_pg_semantics() {
        let origin = Value::Timestamp(DateTime::from_naive_utc_and_offset(
            NaiveDate::from_ymd_opt(2001, 1, 1)
                .unwrap()
                .and_hms_opt(0, 5, 0)
                .unwrap(),
            Utc,
        ));
        let source_before = Value::Timestamp(DateTime::from_naive_utc_and_offset(
            NaiveDate::from_ymd_opt(2001, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap(),
            Utc,
        ));
        let expected_before = Value::Timestamp(DateTime::from_naive_utc_and_offset(
            NaiveDate::from_ymd_opt(2000, 12, 31)
                .unwrap()
                .and_hms_opt(23, 50, 0)
                .unwrap(),
            Utc,
        ));
        assert_eq!(
            eval_pg_compat_function(
                "date_bin",
                &[Value::Interval(15 * MICROS_PER_MINUTE), source_before, origin.clone()]
            )
            .unwrap()
            .unwrap(),
            expected_before
        );

        let source_after = Value::String("2001-01-01 00:34:59".into());
        let expected_after = Value::Timestamp(DateTime::from_naive_utc_and_offset(
            NaiveDate::from_ymd_opt(2001, 1, 1)
                .unwrap()
                .and_hms_opt(0, 20, 0)
                .unwrap(),
            Utc,
        ));
        assert_eq!(
            eval_pg_compat_function(
                "pg_catalog.date_bin",
                &[Value::String("15 minutes".into()), source_after, origin.clone()]
            )
            .unwrap()
            .unwrap(),
            expected_after
        );

        assert_eq!(
            eval_pg_compat_function("date_bin", &[Value::Interval(60_000_000), Value::Null, origin.clone()])
                .unwrap()
                .unwrap(),
            Value::Null
        );

        let zero_err = eval_pg_compat_function("date_bin", &[Value::Interval(0), origin.clone(), origin.clone()])
            .unwrap()
            .unwrap_err();
        assert_eq!(zero_err.raised_sqlstate(), Some("22023"));

        let neg_err = eval_pg_compat_function("date_bin", &[Value::Interval(-1000), origin.clone(), origin.clone()])
            .unwrap()
            .unwrap_err();
        assert_eq!(neg_err.raised_sqlstate(), Some("22023"));

        let month_err = eval_pg_compat_function("date_bin", &[Value::String("1 month".into()), origin.clone(), origin])
            .unwrap()
            .unwrap_err();
        assert_eq!(month_err.raised_sqlstate(), Some("0A000"));
    }

    #[test]
    fn array_sort_reverse_shuffle_sample_pg_semantics() {
        let arr = Value::Array(vec![Value::Int4(3), Value::Null, Value::Int4(1), Value::Int4(2)]);
        assert_eq!(
            eval_pg_compat_function("array_sort", std::slice::from_ref(&arr))
                .unwrap()
                .unwrap(),
            Value::Array(vec![Value::Int4(1), Value::Int4(2), Value::Int4(3), Value::Null])
        );
        assert_eq!(
            eval_pg_compat_function("array_sort", &[arr.clone(), Value::Boolean(true)])
                .unwrap()
                .unwrap(),
            Value::Array(vec![Value::Null, Value::Int4(3), Value::Int4(2), Value::Int4(1)])
        );
        assert_eq!(
            eval_pg_compat_function(
                "array_sort",
                &[arr.clone(), Value::Boolean(true), Value::Boolean(false)]
            )
            .unwrap()
            .unwrap(),
            Value::Array(vec![Value::Int4(3), Value::Int4(2), Value::Int4(1), Value::Null])
        );
        assert_eq!(
            eval_pg_compat_function("array_sort", &[arr.clone(), Value::Null])
                .unwrap()
                .unwrap(),
            Value::Null
        );

        assert_eq!(
            eval_pg_compat_function("array_reverse", std::slice::from_ref(&arr))
                .unwrap()
                .unwrap(),
            Value::Array(vec![Value::Int4(2), Value::Int4(1), Value::Null, Value::Int4(3)])
        );
        assert_eq!(
            eval_pg_compat_function("array_reverse", &[Value::Null])
                .unwrap()
                .unwrap(),
            Value::Null
        );

        let Value::Array(shuffled) = eval_pg_compat_function("array_shuffle", std::slice::from_ref(&arr))
            .unwrap()
            .unwrap()
        else {
            panic!("expected array");
        };
        assert_eq!(shuffled.len(), 4);

        let Value::Array(sampled) = eval_pg_compat_function("array_sample", &[arr.clone(), Value::Int4(2)])
            .unwrap()
            .unwrap()
        else {
            panic!("expected array");
        };
        assert_eq!(sampled.len(), 2);

        let err_neg = eval_pg_compat_function("array_sample", &[arr.clone(), Value::Int4(-1)])
            .unwrap()
            .unwrap_err();
        assert_eq!(err_neg.raised_sqlstate(), Some("22023"));
        let err_big = eval_pg_compat_function("array_sample", &[arr, Value::Int4(5)])
            .unwrap()
            .unwrap_err();
        assert_eq!(err_big.raised_sqlstate(), Some("22023"));
    }
}
