#![forbid(unsafe_code)]
//! Pure-Rust evaluation helpers for PG 18 SQL expressions lowered by Wave 2
//! (`COLLATE`, `AT TIME ZONE`, `OVERLAY`, `IS [NOT] JSON ... [WITH UNIQUE KEYS]`,
//! `cbrt`, custom operators `^@`/`#-`/`?-`/`~`, and `DOMAIN` cast enforcement).

use std::collections::HashSet;

use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta, Timelike, Utc};

use crate::{DataType, Error, Result, Value};

/// Validate a JSON/JSONB payload for `IS [NOT] JSON [VALUE|ARRAY|OBJECT|SCALAR] [WITH UNIQUE KEYS]`.
pub fn eval_pg_is_json(args: &[Value]) -> Result<Value> {
    let Some(val) = args.first() else {
        return Err(Error::query_execution("__pg_is_json requires 3 arguments"));
    };
    if matches!(val, Value::Null) {
        return Ok(Value::Null);
    }
    let kind = match args.get(1) {
        Some(Value::String(s)) => s.to_ascii_uppercase(),
        _ => "VALUE".to_string(),
    };
    let unique_keys = matches!(args.get(2), Some(Value::Boolean(true)));

    let raw = match val {
        Value::Json(s) | Value::String(s) => s.as_str(),
        _ => return Ok(Value::Boolean(false)),
    };

    let Ok(parsed) = serde_json::from_str::<serde_json::Value>(raw) else {
        return Ok(Value::Boolean(false));
    };

    let kind_ok = match kind.as_str() {
        "VALUE" => true,
        "OBJECT" => parsed.is_object(),
        "ARRAY" => parsed.is_array(),
        "SCALAR" => !parsed.is_object() && !parsed.is_array(),
        _ => false,
    };
    if !kind_ok {
        return Ok(Value::Boolean(false));
    }

    if unique_keys && !json_text_has_unique_keys(raw) {
        return Ok(Value::Boolean(false));
    }
    Ok(Value::Boolean(true))
}

/// Pure-Rust recursive JSON object duplicate-key detector over raw JSON text.
/// Returns `false` if any object at any nesting level repeats a key name.
fn json_text_has_unique_keys(raw: &str) -> bool {
    let mut parser = JsonKeyCheck {
        bytes: raw.as_bytes(),
        pos: 0,
    };
    parser.check_value()
}

struct JsonKeyCheck<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl JsonKeyCheck<'_> {
    fn skip_ws(&mut self) {
        while let Some(&b) = self.bytes.get(self.pos) {
            if b.is_ascii_whitespace() {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn check_value(&mut self) -> bool {
        self.skip_ws();
        match self.bytes.get(self.pos).copied() {
            Some(b'{') => self.check_object(),
            Some(b'[') => self.check_array(),
            Some(b'"') => self.scan_string().is_some(),
            Some(b't') => self.expect_bytes(b"true"),
            Some(b'f') => self.expect_bytes(b"false"),
            Some(b'n') => self.expect_bytes(b"null"),
            Some(b) if b == b'-' || b.is_ascii_digit() => self.skip_number(),
            _ => false,
        }
    }

    fn check_object(&mut self) -> bool {
        self.pos += 1; // '{'
        self.skip_ws();
        if self.bytes.get(self.pos) == Some(&b'}') {
            self.pos += 1;
            return true;
        }
        let mut keys = HashSet::new();
        loop {
            self.skip_ws();
            if self.bytes.get(self.pos) != Some(&b'"') {
                return false;
            }
            let Some(key) = self.scan_string() else {
                return false;
            };
            if !keys.insert(key) {
                return false;
            }
            self.skip_ws();
            if self.bytes.get(self.pos) != Some(&b':') {
                return false;
            }
            self.pos += 1;
            if !self.check_value() {
                return false;
            }
            self.skip_ws();
            match self.bytes.get(self.pos).copied() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return true;
                }
                _ => return false,
            }
        }
    }

    fn check_array(&mut self) -> bool {
        self.pos += 1; // '['
        self.skip_ws();
        if self.bytes.get(self.pos) == Some(&b']') {
            self.pos += 1;
            return true;
        }
        loop {
            if !self.check_value() {
                return false;
            }
            self.skip_ws();
            match self.bytes.get(self.pos).copied() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return true;
                }
                _ => return false,
            }
        }
    }

    fn scan_string(&mut self) -> Option<String> {
        if self.bytes.get(self.pos) != Some(&b'"') {
            return None;
        }
        let start = self.pos;
        let mut cursor = start + 1;
        while let Some(&b) = self.bytes.get(cursor) {
            if b == b'\\' {
                cursor += 2;
                continue;
            }
            if b == b'"' {
                cursor += 1;
                let raw = std::str::from_utf8(self.bytes.get(start..cursor)?).ok()?;
                let decoded = serde_json::from_str::<String>(raw).ok()?;
                self.pos = cursor;
                return Some(decoded);
            }
            cursor += 1;
        }
        None
    }

    fn expect_bytes(&mut self, expected: &[u8]) -> bool {
        if self.bytes.get(self.pos..self.pos + expected.len()) == Some(expected) {
            self.pos += expected.len();
            true
        } else {
            false
        }
    }

    fn skip_number(&mut self) -> bool {
        let start = self.pos;
        if self.bytes.get(self.pos) == Some(&b'-') {
            self.pos += 1;
        }
        while let Some(&b) = self.bytes.get(self.pos) {
            if b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-') {
                self.pos += 1;
            } else {
                break;
            }
        }
        self.pos > start
    }
}

/// PostgreSQL `OVERLAY(s PLACING repl FROM start [FOR count])` (1-based chars).
pub fn eval_pg_overlay(args: &[Value]) -> Result<Value> {
    if args.len() < 3 || args.len() > 4 {
        return Err(Error::query_execution("OVERLAY requires 3 or 4 arguments"));
    }
    let Some(s_val) = args.first() else {
        return Ok(Value::Null);
    };
    let Some(repl_val) = args.get(1) else {
        return Ok(Value::Null);
    };
    let Some(start_val) = args.get(2) else {
        return Ok(Value::Null);
    };
    if matches!(s_val, Value::Null)
        || matches!(repl_val, Value::Null)
        || matches!(start_val, Value::Null)
        || args.get(3).is_some_and(|v| matches!(v, Value::Null))
    {
        return Ok(Value::Null);
    }

    let s = match s_val {
        Value::String(v) => v,
        _ => return Err(Error::query_execution("OVERLAY string must be text")),
    };
    let repl = match repl_val {
        Value::String(v) => v,
        _ => return Err(Error::query_execution("OVERLAY replacement must be text")),
    };
    let start = match start_val {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        _ => return Err(Error::query_execution("OVERLAY start position must be integer")),
    };
    if start < 1 {
        return Err(Error::sql_state(
            "22011",
            "negative substring length / start position must be >= 1 in OVERLAY",
        ));
    }
    let count = match args.get(3) {
        Some(Value::Int2(n)) => Some(i64::from(*n)),
        Some(Value::Int4(n)) => Some(i64::from(*n)),
        Some(Value::Int8(n)) => Some(*n),
        Some(_) => return Err(Error::query_execution("OVERLAY count must be integer")),
        None => None,
    };
    if count.is_some_and(|c| c < 0) {
        return Err(Error::sql_state("22011", "negative length in OVERLAY"));
    }

    let chars: Vec<char> = s.chars().collect();
    let repl_char_len = repl.chars().count();
    let replace_len = count.map_or(repl_char_len, |c| c as usize);
    let prefix_len = ((start - 1) as usize).min(chars.len());
    let suffix_start = prefix_len.saturating_add(replace_len).min(chars.len());

    let mut out = String::with_capacity(s.len() + repl.len());
    for ch in chars.get(..prefix_len).unwrap_or_default() {
        out.push(*ch);
    }
    out.push_str(repl);
    for ch in chars.get(suffix_start..).unwrap_or_default() {
        out.push(*ch);
    }
    Ok(Value::String(out))
}

/// Custom PostgreSQL binary operators routed by `pg_frontend::pratt` (`^@`, `#-`, `?-`).
pub fn eval_pg_custom_op(args: &[Value]) -> Result<Value> {
    let (Some(op_val), Some(lhs), Some(rhs)) = (args.first(), args.get(1), args.get(2)) else {
        return Err(Error::query_execution("__pg_op requires (op, lhs, rhs)"));
    };
    let Value::String(op) = op_val else {
        return Err(Error::query_execution("__pg_op operator name must be text"));
    };
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Ok(Value::Null);
    }
    if let Some(res) = crate::pg_scalar::eval_custom_op(op.as_str(), lhs, rhs)? {
        return Ok(res);
    }

    match op.as_str() {
        "^@" => {
            let lstr = value_as_text(lhs);
            let rstr = value_as_text(rhs);
            Ok(Value::Boolean(lstr.starts_with(rstr.as_str())))
        }
        "#-" => json_delete_path(lhs, rhs),
        "?-" => json_delete_key(lhs, rhs),
        "&" | "|" | "#" => eval_pg_bitwise(op.as_str(), lhs, rhs),
        "<<" | ">>" => eval_pg_bitshift(op.as_str(), lhs, rhs),
        "@@" => crate::sql::Evaluator::evaluate_ts_or_jsonpath_match(lhs, rhs),
        "^" => {
            let lnum = value_as_f64(lhs).ok_or_else(|| Error::query_execution("^ requires numeric left operand"))?;
            let rnum = value_as_f64(rhs).ok_or_else(|| Error::query_execution("^ requires numeric right operand"))?;
            let res = lnum.powf(rnum);
            if !res.is_finite() {
                return Err(Error::sql_state("22003", "value out of range: overflow"));
            }
            Ok(Value::Float8(res))
        }
        "&&" => match (lhs, rhs) {
            (Value::Array(left_arr), Value::Array(right_arr)) => {
                let overlaps = left_arr.iter().any(|litem| {
                    !matches!(litem, Value::Null)
                        && right_arr
                            .iter()
                            .any(|ritem| !matches!(ritem, Value::Null) && litem == ritem)
                });
                Ok(Value::Boolean(overlaps))
            }
            _ => Err(Error::sql_state(
                "0A000",
                "operator \"&&\" requires array operands in this context",
            )),
        },
        "@?" => {
            let Some((items, _)) = crate::sql::json_sql_std::eval_pg_jsonpath_items(&[lhs.clone(), rhs.clone()], "@?")?
            else {
                return Ok(Value::Null);
            };
            Ok(Value::Boolean(!items.is_empty()))
        }
        other => Err(Error::sql_state(
            "0A000",
            format!("operator \"{other}\" is not implemented in this runtime"),
        )),
    }
}

fn value_as_int_width(val: &Value) -> Option<(i64, u8)> {
    match val {
        Value::Int2(n) => Some((i64::from(*n), 2)),
        Value::Int4(n) => Some((i64::from(*n), 4)),
        Value::Int8(n) => Some((*n, 8)),
        _ => None,
    }
}

fn value_as_f64(val: &Value) -> Option<f64> {
    match val {
        Value::Int2(n) => Some(f64::from(*n)),
        Value::Int4(n) => Some(f64::from(*n)),
        Value::Int8(n) => Some(*n as f64),
        Value::Float4(f) => Some(f64::from(*f)),
        Value::Float8(f) => Some(*f),
        Value::Numeric(s) => s.parse::<f64>().ok(),
        _ => None,
    }
}

fn eval_pg_bitwise(op: &str, lhs: &Value, rhs: &Value) -> Result<Value> {
    let (Some((lv, lw)), Some((rv, rw))) = (value_as_int_width(lhs), value_as_int_width(rhs)) else {
        return Err(Error::query_execution(format!(
            "bitwise operator \"{op}\" requires integer operands"
        )));
    };
    let out = match op {
        "&" => lv & rv,
        "|" => lv | rv,
        "#" => lv ^ rv,
        _ => unreachable!(),
    };
    match lw.max(rw) {
        2 => Ok(Value::Int2(out as i16)),
        4 => Ok(Value::Int4(out as i32)),
        _ => Ok(Value::Int8(out)),
    }
}

fn eval_pg_bitshift(op: &str, lhs: &Value, rhs: &Value) -> Result<Value> {
    let (Some((lv, lw)), Some((shift, _))) = (value_as_int_width(lhs), value_as_int_width(rhs)) else {
        return Err(Error::query_execution(format!(
            "bit-shift operator \"{op}\" requires integer operands"
        )));
    };
    if shift < 0 {
        return Err(Error::sql_state("22023", "negative shift count in bit-shift operator"));
    }
    let shift_u32 = u32::try_from(shift).unwrap_or(u32::MAX);
    match lw {
        2 => {
            let v = lv as i16;
            let res = if op == "<<" {
                v.checked_shl(shift_u32).unwrap_or(0)
            } else {
                v.checked_shr(shift_u32).unwrap_or(if v < 0 { -1 } else { 0 })
            };
            Ok(Value::Int2(res))
        }
        4 => {
            let v = lv as i32;
            let res = if op == "<<" {
                v.checked_shl(shift_u32).unwrap_or(0)
            } else {
                v.checked_shr(shift_u32).unwrap_or(if v < 0 { -1 } else { 0 })
            };
            Ok(Value::Int4(res))
        }
        _ => {
            let res = if op == "<<" {
                lv.checked_shl(shift_u32).unwrap_or(0)
            } else {
                lv.checked_shr(shift_u32).unwrap_or(if lv < 0 { -1 } else { 0 })
            };
            Ok(Value::Int8(res))
        }
    }
}

/// Custom unary PG operators routed by `pg_frontend::pratt`.
pub fn eval_pg_unary_op(args: &[Value]) -> Result<Value> {
    let (Some(op_val), Some(arg)) = (args.first(), args.get(1)) else {
        return Err(Error::query_execution("__pg_unary_op requires (op, arg)"));
    };
    let Value::String(op) = op_val else {
        return Err(Error::query_execution("__pg_unary_op operator name must be text"));
    };
    if matches!(arg, Value::Null) {
        return Ok(Value::Null);
    }
    if let Some(res) = crate::pg_scalar::eval_unary_op(op.as_str(), arg)? {
        return Ok(res);
    }
    match (op.as_str(), arg) {
        ("~", Value::Int2(n)) => Ok(Value::Int2(!*n)),
        ("~", Value::Int4(n)) => Ok(Value::Int4(!*n)),
        ("~", Value::Int8(n)) => Ok(Value::Int8(!*n)),
        (other, _) => Err(Error::sql_state(
            "0A000",
            format!("unary operator \"{other}\" is not supported for this type"),
        )),
    }
}

/// Evaluate `<ts> AT TIME ZONE <tz>` using pure-Rust offset/DST rules.
pub fn eval_pg_at_time_zone(ts_static_type: Option<&DataType>, args: &[Value]) -> Result<Value> {
    let (Some(ts_val), Some(tz_val)) = (args.first(), args.get(1)) else {
        return Err(Error::query_execution("AT TIME ZONE requires 2 arguments"));
    };
    if matches!(ts_val, Value::Null) || matches!(tz_val, Value::Null) {
        return Ok(Value::Null);
    }

    let (dt_utc, input_is_timestamptz) = parse_ts_for_tz(ts_static_type, ts_val)?;
    let offset_secs = match tz_val {
        Value::Interval(micros) => (*micros / 1_000_000) as i32,
        Value::String(name) => resolve_tz_offset_seconds(name.trim(), dt_utc)?,
        _ => return Err(Error::sql_state("22023", "invalid time zone specification")),
    };

    let delta = TimeDelta::seconds(i64::from(offset_secs));
    let result = if input_is_timestamptz {
        // TIMESTAMPTZ -> TIMESTAMP WITHOUT TZ: convert UTC instant to wall clock in target zone.
        dt_utc + delta
    } else {
        // TIMESTAMP WITHOUT TZ -> TIMESTAMPTZ: interpret wall clock in `tz` and shift to UTC.
        dt_utc - delta
    };
    Ok(Value::Timestamp(result))
}

fn parse_ts_for_tz(static_type: Option<&DataType>, val: &Value) -> Result<(DateTime<Utc>, bool)> {
    let is_tz = matches!(static_type, Some(DataType::Timestamptz));
    match val {
        Value::Timestamp(dt) => Ok((*dt, is_tz)),
        Value::Date(d) => {
            let ndt = d.and_hms_opt(0, 0, 0).unwrap_or_default();
            Ok((DateTime::from_naive_utc_and_offset(ndt, Utc), false))
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if let Ok(fixed) = DateTime::parse_from_rfc3339(trimmed) {
                return Ok((fixed.with_timezone(&Utc), true));
            }
            for fmt in [
                "%Y-%m-%d %H:%M:%S%.f%#z",
                "%Y-%m-%d %H:%M:%S%#z",
                "%Y-%m-%d %H:%M:%S%.f",
                "%Y-%m-%d %H:%M:%S",
                "%Y-%m-%d",
            ] {
                if fmt.contains("%#z") {
                    if let Ok(dt) = DateTime::parse_from_str(trimmed, fmt) {
                        return Ok((dt.with_timezone(&Utc), true));
                    }
                } else if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
                    return Ok((DateTime::from_naive_utc_and_offset(ndt, Utc), is_tz));
                } else if fmt == "%Y-%m-%d" {
                    if let Ok(d) = NaiveDate::parse_from_str(trimmed, fmt) {
                        let ndt = d.and_time(NaiveTime::MIN);
                        return Ok((DateTime::from_naive_utc_and_offset(ndt, Utc), false));
                    }
                }
            }
            Err(Error::sql_state(
                "22007",
                format!("invalid input syntax for type timestamp: \"{trimmed}\""),
            ))
        }
        _ => Err(Error::query_execution("AT TIME ZONE requires a timestamp or date")),
    }
}

/// Pure-Rust timezone offset lookup (seconds East of UTC) covering fixed offsets,
/// standard PG abbreviations, US/EU POSIX DST rules, and common IANA zones.
fn resolve_tz_offset_seconds(zone: &str, instant: DateTime<Utc>) -> Result<i32> {
    let upper = zone.trim().to_ascii_uppercase();
    if matches!(upper.as_str(), "UTC" | "GMT" | "Z" | "UCT" | "GREENWICH" | "UNIVERSAL") {
        return Ok(0);
    }

    // Parse `+HH`, `-HH:MM`, `UTC+2`, `GMT-05:30`
    let offset_part = upper
        .strip_prefix("UTC")
        .or_else(|| upper.strip_prefix("GMT"))
        .unwrap_or(&upper);
    if (offset_part.starts_with('+') || offset_part.starts_with('-')) && offset_part.len() >= 2 {
        if let Some(secs) = parse_numeric_tz_offset(offset_part) {
            return Ok(secs);
        }
    }

    let us_dst = is_us_dst(instant);
    let eu_dst = is_eu_dst(instant);
    let secs = match upper.as_str() {
        "EST" => -5 * 3600,
        "EDT" => -4 * 3600,
        "CST" => -6 * 3600,
        "CDT" => -5 * 3600,
        "MST" => -7 * 3600,
        "MDT" => -6 * 3600,
        "PST" => -8 * 3600,
        "PDT" => -7 * 3600,
        "HST" => -10 * 3600,
        "AKST" => -9 * 3600,
        "AKDT" => -8 * 3600,
        "CET" | "MET" => 3600,
        "CEST" => 2 * 3600,
        "EET" => 2 * 3600,
        "EEST" => 3 * 3600,
        "BST" | "WEST" | "WET" => {
            if upper == "BST" {
                3600
            } else {
                0
            }
        }
        "JST" => 9 * 3600,
        "IST" => 5 * 3600 + 1800,
        "CST8" => 8 * 3600,
        "EST5EDT" | "US/EASTERN" | "AMERICA/NEW_YORK" | "AMERICA/TORONTO" | "AMERICA/DETROIT" => {
            if us_dst {
                -4 * 3600
            } else {
                -5 * 3600
            }
        }
        "CST6CDT" | "US/CENTRAL" | "AMERICA/CHICAGO" | "AMERICA/WINNIPEG" => {
            if us_dst {
                -5 * 3600
            } else {
                -6 * 3600
            }
        }
        "MST7MDT" | "US/MOUNTAIN" | "AMERICA/DENVER" | "AMERICA/EDMONTON" => {
            if us_dst {
                -6 * 3600
            } else {
                -7 * 3600
            }
        }
        "PST8PDT" | "US/PACIFIC" | "AMERICA/LOS_ANGELES" | "AMERICA/VANCOUVER" => {
            if us_dst {
                -7 * 3600
            } else {
                -8 * 3600
            }
        }
        "AMERICA/PHOENIX" => -7 * 3600,
        "AMERICA/ANCHORAGE" => {
            if us_dst {
                -8 * 3600
            } else {
                -9 * 3600
            }
        }
        "PACIFIC/HONOLULU" => -10 * 3600,
        "AMERICA/SAO_PAULO" => -3 * 3600,
        "EUROPE/LONDON" | "EUROPE/DUBLIN" | "EUROPE/LISBON" => {
            if eu_dst {
                3600
            } else {
                0
            }
        }
        "EUROPE/BERLIN" | "EUROPE/PARIS" | "EUROPE/AMSTERDAM" | "EUROPE/MADRID" | "EUROPE/ROME" | "EUROPE/ZURICH"
        | "EUROPE/VIENNA" | "EUROPE/WARSAW" => {
            if eu_dst {
                2 * 3600
            } else {
                3600
            }
        }
        "EUROPE/ATHENS" | "EUROPE/HELSINKI" | "EUROPE/BUCHAREST" => {
            if eu_dst {
                3 * 3600
            } else {
                2 * 3600
            }
        }
        "EUROPE/MOSCOW" | "EUROPE/ISTANBUL" => 3 * 3600,
        "ASIA/DUBAI" => 4 * 3600,
        "ASIA/KOLKATA" | "ASIA/CALCUTTA" => 5 * 3600 + 1800,
        "ASIA/SINGAPORE" | "ASIA/SHANGHAI" | "ASIA/HONG_KONG" | "ASIA/TAIPEI" => 8 * 3600,
        "ASIA/TOKYO" | "ASIA/SEOUL" => 9 * 3600,
        "AUSTRALIA/SYDNEY" | "AUSTRALIA/MELBOURNE" => 10 * 3600,
        "PACIFIC/AUCKLAND" => 12 * 3600,
        _ => {
            return Err(Error::sql_state(
                "22023",
                format!("time zone \"{zone}\" not recognized"),
            ))
        }
    };
    Ok(secs)
}

fn parse_numeric_tz_offset(raw: &str) -> Option<i32> {
    let sign = match raw.as_bytes().first().copied()? {
        b'+' => 1i32,
        b'-' => -1i32,
        _ => return None,
    };
    let rest = raw.get(1..)?;
    let mut parts = rest.split(':');
    let h: i32 = parts.next()?.parse().ok()?;
    let m: i32 = parts.next().map_or(Ok(0), str::parse).ok()?;
    let s: i32 = parts.next().map_or(Ok(0), str::parse).ok()?;
    if parts.next().is_some() || h > 15 || m >= 60 || s >= 60 {
        return None;
    }
    Some(sign * (h * 3600 + m * 60 + s))
}

fn is_us_dst(dt: DateTime<Utc>) -> bool {
    // 2nd Sunday in March through 1st Sunday in November.
    let y = dt.year();
    let march1 = NaiveDate::from_ymd_opt(y, 3, 1);
    let nov1 = NaiveDate::from_ymd_opt(y, 11, 1);
    let (Some(m1), Some(n1)) = (march1, nov1) else {
        return false;
    };
    let m_off = (7 - m1.weekday().num_days_from_sunday()) % 7;
    let dst_start_day = 1 + m_off + 7;
    let n_off = (7 - n1.weekday().num_days_from_sunday()) % 7;
    let dst_end_day = 1 + n_off;
    let cur = dt.date_naive();
    let start = NaiveDate::from_ymd_opt(y, 3, dst_start_day).unwrap_or(cur);
    let end = NaiveDate::from_ymd_opt(y, 11, dst_end_day).unwrap_or(cur);
    cur > start && cur < end || (cur == start && dt.hour() >= 7) || (cur == end && dt.hour() < 6)
}

fn is_eu_dst(dt: DateTime<Utc>) -> bool {
    // Last Sunday in March (01:00 UTC) through last Sunday in October (01:00 UTC).
    let y = dt.year();
    let (Some(m31), Some(o31)) = (NaiveDate::from_ymd_opt(y, 3, 31), NaiveDate::from_ymd_opt(y, 10, 31)) else {
        return false;
    };
    let start = m31 - TimeDelta::days(i64::from(m31.weekday().num_days_from_sunday()));
    let end = o31 - TimeDelta::days(i64::from(o31.weekday().num_days_from_sunday()));
    let cur = dt.date_naive();
    (cur > start && cur < end) || (cur == start && dt.hour() >= 1) || (cur == end && dt.hour() < 1)
}

fn value_as_text(val: &Value) -> String {
    match val {
        Value::String(s) | Value::Json(s) | Value::Numeric(s) => s.clone(),
        Value::Int2(n) => n.to_string(),
        Value::Int4(n) => n.to_string(),
        Value::Int8(n) => n.to_string(),
        Value::Float4(f) => f.to_string(),
        Value::Float8(f) => f.to_string(),
        Value::Boolean(b) => b.to_string(),
        Value::Uuid(u) => u.to_string(),
        Value::Date(d) => d.to_string(),
        Value::Time(t) => t.to_string(),
        Value::Timestamp(ts) => ts.to_rfc3339(),
        _ => String::new(),
    }
}

fn json_delete_key(lhs: &Value, rhs: &Value) -> Result<Value> {
    let raw = match lhs {
        Value::Json(s) | Value::String(s) => s,
        _ => return Err(Error::query_execution("?- requires a JSON/JSONB left operand")),
    };
    let key = value_as_text(rhs);
    let mut doc: serde_json::Value = serde_json::from_str(raw)
        .map_err(|e| Error::sql_state("22P02", format!("invalid input syntax for type json: {e}")))?;
    match &mut doc {
        serde_json::Value::Object(map) => {
            map.remove(&key);
        }
        serde_json::Value::Array(arr) => {
            if let Ok(idx_raw) = key.parse::<isize>() {
                let idx = if idx_raw < 0 {
                    (arr.len() as isize) + idx_raw
                } else {
                    idx_raw
                };
                if idx >= 0 && (idx as usize) < arr.len() {
                    arr.remove(idx as usize);
                }
            }
        }
        _ => {}
    }
    Ok(Value::Json(doc.to_string()))
}

fn json_delete_path(lhs: &Value, rhs: &Value) -> Result<Value> {
    let raw = match lhs {
        Value::Json(s) | Value::String(s) => s,
        _ => return Err(Error::query_execution("#- requires a JSON/JSONB left operand")),
    };
    let path = extract_json_path_elems(rhs)?;
    let mut doc: serde_json::Value = serde_json::from_str(raw)
        .map_err(|e| Error::sql_state("22P02", format!("invalid input syntax for type json: {e}")))?;
    if !path.is_empty() {
        delete_at_path(&mut doc, &path);
    }
    Ok(Value::Json(doc.to_string()))
}

fn extract_json_path_elems(val: &Value) -> Result<Vec<String>> {
    match val {
        Value::Array(items) => Ok(items.iter().map(value_as_text).collect()),
        Value::String(s) => {
            let trimmed = s.trim();
            if let Some(inner) = trimmed.strip_prefix('{').and_then(|r| r.strip_suffix('}')) {
                if inner.trim().is_empty() {
                    return Ok(Vec::new());
                }
                return Ok(inner
                    .split(',')
                    .map(|p| p.trim().trim_matches('"').to_string())
                    .collect());
            }
            Ok(vec![s.clone()])
        }
        _ => Err(Error::sql_state("22P02", "invalid text[] path literal")),
    }
}

fn delete_at_path(node: &mut serde_json::Value, path: &[String]) {
    let Some((head, tail)) = path.split_first() else {
        return;
    };
    if tail.is_empty() {
        match node {
            serde_json::Value::Object(map) => {
                map.remove(head);
            }
            serde_json::Value::Array(arr) => {
                if let Ok(idx_raw) = head.parse::<isize>() {
                    let idx = if idx_raw < 0 {
                        (arr.len() as isize) + idx_raw
                    } else {
                        idx_raw
                    };
                    if idx >= 0 && (idx as usize) < arr.len() {
                        arr.remove(idx as usize);
                    }
                }
            }
            _ => {}
        }
        return;
    }
    match node {
        serde_json::Value::Object(map) => {
            if let Some(child) = map.get_mut(head) {
                delete_at_path(child, tail);
            }
        }
        serde_json::Value::Array(arr) => {
            if let Ok(idx_raw) = head.parse::<isize>() {
                let idx = if idx_raw < 0 {
                    (arr.len() as isize) + idx_raw
                } else {
                    idx_raw
                };
                if idx >= 0 {
                    if let Some(child) = arr.get_mut(idx as usize) {
                        delete_at_path(child, tail);
                    }
                }
            }
        }
        _ => {}
    }
}
