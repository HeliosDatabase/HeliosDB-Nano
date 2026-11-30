//! Session-scoped PostgreSQL wire formatting settings and output encoders:
//! `client_encoding`, `DateStyle`, `TimeZone`, `IntervalStyle`, `bytea_output`,
//! and `extra_float_digits`.

use chrono::{Datelike, FixedOffset};

use super::codec::{ColumnCodec, TextForm};
use crate::session::scoped::WireFormatSettings;
use crate::Value;

/// Error returned when a wire formatting GUC receives an invalid or unsupported value (`22023`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WireGucError {
    pub code: &'static str,
    pub message: String,
    pub detail: Option<String>,
}

impl WireGucError {
    fn invalid_value(param: &str, raw: &str, detail: Option<&str>) -> Self {
        Self {
            code: "22023",
            message: format!("invalid value for parameter \"{param}\": \"{raw}\""),
            detail: detail.map(str::to_string),
        }
    }
}

/// Outcome of handling a `SET` / `RESET` of one of the wire formatting GUCs.
#[derive(Debug, Clone)]
pub(crate) struct WireGucUpdate {
    /// Optional `ParameterStatus` `(name, value)` to echo to the client (`GUC_REPORT`).
    pub parameter_status: Option<(&'static str, String)>,
}

/// Normalize and validate `client_encoding`. Only UTF-8 spellings are accepted;
/// any non-UTF8 encoding is refused with `22023` and an explicit reason.
pub(crate) fn validate_client_encoding(raw: &str) -> Result<String, WireGucError> {
    let cleaned = unquote_guc_value(raw);
    let compact: String = cleaned
        .chars()
        .filter(|c| !matches!(*c, '-' | '_' | ' '))
        .collect::<String>()
        .to_ascii_uppercase();
    if matches!(compact.as_str(), "UTF8" | "UNICODE" | "DEFAULT") {
        Ok("UTF8".to_string())
    } else {
        Err(WireGucError::invalid_value(
            "client_encoding",
            &cleaned,
            Some("Only UTF8 client_encoding is supported by this server."),
        ))
    }
}

/// Parse and validate `DateStyle` (`ISO`, `SQL`, `Postgres`, `German` + `MDY`, `DMY`, `YMD`).
pub(crate) fn parse_datestyle(raw: &str, current: &str) -> Result<String, WireGucError> {
    let cleaned = unquote_guc_value(raw);
    if cleaned.eq_ignore_ascii_case("default") {
        return Ok("ISO, MDY".to_string());
    }
    let (mut style, mut order) = split_datestyle_pair(current);
    let mut saw_any = false;
    for part in cleaned.split(|c: char| c == ',' || c.is_ascii_whitespace()) {
        let tok = part.trim();
        if tok.is_empty() {
            continue;
        }
        saw_any = true;
        match tok.to_ascii_uppercase().as_str() {
            "ISO" => style = "ISO",
            "SQL" => style = "SQL",
            "POSTGRES" => style = "Postgres",
            "GERMAN" => {
                style = "German";
                order = "DMY";
            }
            "MDY" | "US" | "NONEURO" | "NONEUROPEAN" => order = "MDY",
            "DMY" | "EURO" | "EUROPEAN" => order = "DMY",
            "YMD" => order = "YMD",
            _ => {
                return Err(WireGucError::invalid_value(
                    "DateStyle",
                    &cleaned,
                    Some("Valid styles are ISO, Postgres, SQL, and German; valid orders are MDY, DMY, and YMD."),
                ));
            }
        }
    }
    if !saw_any {
        return Err(WireGucError::invalid_value("DateStyle", &cleaned, None));
    }
    Ok(format!("{style}, {order}"))
}

fn split_datestyle_pair(current: &str) -> (&'static str, &'static str) {
    let mut parts = current.split(',');
    let s = match parts.next().unwrap_or("ISO").trim() {
        "SQL" => "SQL",
        "Postgres" => "Postgres",
        "German" => "German",
        _ => "ISO",
    };
    let o = match parts.next().unwrap_or("MDY").trim() {
        "DMY" => "DMY",
        "YMD" => "YMD",
        _ => "MDY",
    };
    (s, o)
}

/// Parse and validate `TimeZone` into `(canonical_display, offset_seconds_east_of_utc)`.
pub(crate) fn parse_timezone(raw: &str) -> Result<(String, i32), WireGucError> {
    let cleaned = unquote_guc_value(raw);
    if cleaned.eq_ignore_ascii_case("default")
        || cleaned.eq_ignore_ascii_case("utc")
        || cleaned.eq_ignore_ascii_case("z")
    {
        return Ok(("UTC".to_string(), 0));
    }
    if cleaned.eq_ignore_ascii_case("gmt") {
        return Ok(("GMT".to_string(), 0));
    }
    if cleaned.eq_ignore_ascii_case("etc/utc") || cleaned.eq_ignore_ascii_case("etc/gmt") {
        return Ok((cleaned.clone(), 0));
    }

    // Named IANA / POSIX zones commonly probed by drivers and ORMs
    let lower = cleaned.to_ascii_lowercase();
    let named = match lower.as_str() {
        "america/new_york" | "us/eastern" | "est5edt" | "est" => Some(("America/New_York", -5 * 3600)),
        "america/chicago" | "us/central" | "cst6cdt" | "cst" => Some(("America/Chicago", -6 * 3600)),
        "america/denver" | "us/mountain" | "mst7mdt" | "mst" => Some(("America/Denver", -7 * 3600)),
        "america/los_angeles" | "us/pacific" | "pst8pdt" | "pst" => Some(("America/Los_Angeles", -8 * 3600)),
        "europe/london" => Some(("Europe/London", 0)),
        "europe/berlin" => Some(("Europe/Berlin", 3600)),
        "europe/paris" => Some(("Europe/Paris", 3600)),
        "asia/tokyo" | "jst" => Some(("Asia/Tokyo", 9 * 3600)),
        "asia/shanghai" => Some(("Asia/Shanghai", 8 * 3600)),
        "asia/kolkata" | "asia/calcutta" => Some(("Asia/Kolkata", 5 * 3600 + 1800)),
        "australia/sydney" => Some(("Australia/Sydney", 10 * 3600)),
        _ => None,
    };
    if let Some((canonical, offset)) = named {
        return Ok((canonical.to_string(), offset));
    }

    // Numeric or ISO fixed offset: `+02`, `+02:00`, `-05:30`, `0`, `2`, `-5`
    if let Some(secs) = parse_iso_offset_seconds(&cleaned) {
        let display = format_pg_tz_name(&cleaned, secs);
        return Ok((display, secs));
    }

    Err(WireGucError::invalid_value(
        "TimeZone",
        &cleaned,
        Some("Unrecognized time zone name or offset."),
    ))
}

fn parse_iso_offset_seconds(s: &str) -> Option<i32> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    let (sign, rest) = if let Some(r) = s.strip_prefix('+') {
        (1i32, r)
    } else if let Some(r) = s.strip_prefix('-') {
        (-1i32, r)
    } else {
        (1i32, s)
    };
    let (h_str, m_str) = match rest.split_once(':') {
        Some((h, m)) => (h, Some(m)),
        None => (rest, None),
    };
    let hours: i32 = h_str.parse().ok()?;
    let mins: i32 = match m_str {
        Some(m) => {
            if m.len() != 2 {
                return None;
            }
            m.parse().ok()?
        }
        None => 0,
    };
    if !(0..=15).contains(&hours) || !(0..=59).contains(&mins) {
        return None;
    }
    if hours == 15 && mins > 0 {
        return None;
    }
    Some(sign * (hours * 3600 + mins * 60))
}

fn format_pg_tz_name(raw: &str, offset_secs: i32) -> String {
    if offset_secs == 0 && (raw == "0" || raw == "+00" || raw == "+00:00" || raw == "-00:00") {
        return "+00:00".to_string();
    }
    let sign = if offset_secs >= 0 { '+' } else { '-' };
    let abs = offset_secs.abs();
    let h = abs / 3600;
    let m = (abs % 3600) / 60;
    format!("{sign}{h:02}:{m:02}")
}

/// Parse and validate `IntervalStyle`.
pub(crate) fn parse_intervalstyle(raw: &str) -> Result<String, WireGucError> {
    let cleaned = unquote_guc_value(raw);
    if cleaned.eq_ignore_ascii_case("default") {
        return Ok("postgres".to_string());
    }
    match cleaned.to_ascii_lowercase().as_str() {
        "postgres" => Ok("postgres".to_string()),
        "postgres_verbose" => Ok("postgres_verbose".to_string()),
        "sql_standard" => Ok("sql_standard".to_string()),
        "iso_8601" => Ok("iso_8601".to_string()),
        _ => Err(WireGucError::invalid_value(
            "IntervalStyle",
            &cleaned,
            Some("Available values: postgres, postgres_verbose, sql_standard, iso_8601."),
        )),
    }
}

/// Parse and validate `bytea_output`.
pub(crate) fn parse_bytea_output(raw: &str) -> Result<String, WireGucError> {
    let cleaned = unquote_guc_value(raw);
    if cleaned.eq_ignore_ascii_case("default") {
        return Ok("hex".to_string());
    }
    match cleaned.to_ascii_lowercase().as_str() {
        "hex" => Ok("hex".to_string()),
        "escape" => Ok("escape".to_string()),
        _ => Err(WireGucError::invalid_value(
            "bytea_output",
            &cleaned,
            Some("Available values: hex, escape."),
        )),
    }
}

/// Parse and validate `extra_float_digits` (`-15..=3`).
pub(crate) fn parse_extra_float_digits(raw: &str) -> Result<i32, WireGucError> {
    let cleaned = unquote_guc_value(raw);
    if cleaned.eq_ignore_ascii_case("default") {
        return Ok(1);
    }
    let val: i32 = cleaned
        .parse()
        .map_err(|_| WireGucError::invalid_value("extra_float_digits", &cleaned, None))?;
    if !(-15..=3).contains(&val) {
        return Err(WireGucError::invalid_value(
            "extra_float_digits",
            &cleaned,
            Some("extra_float_digits must be between -15 and 3."),
        ));
    }
    Ok(val)
}

fn unquote_guc_value(raw: &str) -> String {
    let t = raw.trim().trim_end_matches(';').trim();
    if t.len() >= 2 && ((t.starts_with('\'') && t.ends_with('\'')) || (t.starts_with('"') && t.ends_with('"'))) {
        let quote = t.chars().next().unwrap_or('\'');
        let inner = t.get(1..t.len() - 1).unwrap_or("");
        if quote == '\'' {
            return inner.replace("''", "'");
        }
        return inner.replace("\"\"", "\"");
    }
    t.to_string()
}

/// Try to parse a `SET` statement targeting one of the wire formatting GUCs:
/// - `SET [SESSION | LOCAL] client_encoding [= | TO] <val>`
/// - `SET NAMES [<val>]`
/// - `SET [SESSION | LOCAL] DateStyle [= | TO] <val>`
/// - `SET [SESSION | LOCAL] TimeZone [= | TO] <val>` / `SET TIME ZONE <val>`
/// - `SET [SESSION | LOCAL] IntervalStyle [= | TO] <val>`
/// - `SET [SESSION | LOCAL] bytea_output [= | TO] <val>`
/// - `SET [SESSION | LOCAL] extra_float_digits [= | TO] <val>`
pub(crate) fn try_apply_set_wire_guc(
    trimmed: &str,
    settings: &mut WireFormatSettings,
) -> Option<Result<WireGucUpdate, WireGucError>> {
    let s = trimmed.trim().trim_end_matches(';').trim();
    let rest = strip_kw_ws(s, "SET")?;
    let rest = strip_kw_ws(rest, "SESSION")
        .or_else(|| strip_kw_ws(rest, "LOCAL"))
        .unwrap_or(rest)
        .trim_start();

    // `SET NAMES 'UTF8'` / `SET NAMES DEFAULT`
    if let Some(after_names) = strip_kw_ws(rest, "NAMES") {
        let val = after_names.trim();
        let target = if val.is_empty() { "DEFAULT" } else { val };
        return Some(validate_client_encoding(target).map(|enc| {
            settings.client_encoding = enc.clone();
            WireGucUpdate {
                parameter_status: Some(("client_encoding", enc)),
            }
        }));
    }

    // `SET TIME ZONE <val>` / `SET TIME ZONE LOCAL` / `SET TIME ZONE DEFAULT`
    if let Some(after_time) = strip_kw_ws(rest, "TIME") {
        if let Some(after_zone) = strip_kw_ws(after_time, "ZONE") {
            let val = after_zone.trim();
            let effective = if val.eq_ignore_ascii_case("LOCAL") { "UTC" } else { val };
            return Some(parse_timezone(effective).map(|(tz, off)| {
                settings.timezone = tz.clone();
                settings.timezone_offset_secs = off;
                WireGucUpdate {
                    parameter_status: Some(("TimeZone", tz)),
                }
            }));
        }
    }

    // Standard `SET <name> [= | TO] <value...>`
    let sep_pos = rest.find(|c: char| c == '=' || c.is_ascii_whitespace())?;
    let raw_name = rest.get(..sep_pos)?.trim().trim_matches('"').to_ascii_lowercase();
    if !matches!(
        raw_name.as_str(),
        "client_encoding" | "datestyle" | "timezone" | "intervalstyle" | "bytea_output" | "extra_float_digits"
    ) {
        return None;
    }
    let mut rhs = rest.get(sep_pos..)?.trim_start();
    if let Some(after_eq) = rhs.strip_prefix('=') {
        rhs = after_eq.trim_start();
    } else if let Some(after_to) = strip_kw_ws(rhs, "TO") {
        rhs = after_to.trim_start();
    } else {
        return None;
    }

    Some(match raw_name.as_str() {
        "client_encoding" => validate_client_encoding(rhs).map(|enc| {
            settings.client_encoding = enc.clone();
            WireGucUpdate {
                parameter_status: Some(("client_encoding", enc)),
            }
        }),
        "datestyle" => {
            // `SET DateStyle = 'ISO', 'DMY'` may pass two comma-separated string literals
            let combined: String = rhs.split(',').map(unquote_guc_value).collect::<Vec<_>>().join(", ");
            parse_datestyle(&combined, &settings.datestyle).map(|ds| {
                settings.datestyle = ds.clone();
                WireGucUpdate {
                    parameter_status: Some(("DateStyle", ds)),
                }
            })
        }
        "timezone" => parse_timezone(rhs).map(|(tz, off)| {
            settings.timezone = tz.clone();
            settings.timezone_offset_secs = off;
            WireGucUpdate {
                parameter_status: Some(("TimeZone", tz)),
            }
        }),
        "intervalstyle" => parse_intervalstyle(rhs).map(|is_val| {
            settings.intervalstyle = is_val.clone();
            WireGucUpdate {
                parameter_status: Some(("IntervalStyle", is_val)),
            }
        }),
        "bytea_output" => parse_bytea_output(rhs).map(|bo| {
            settings.bytea_output = bo;
            WireGucUpdate { parameter_status: None }
        }),
        "extra_float_digits" => parse_extra_float_digits(rhs).map(|efd| {
            settings.extra_float_digits = efd;
            WireGucUpdate { parameter_status: None }
        }),
        _ => return None,
    })
}

/// Try to parse a `RESET <name>` statement targeting one of the wire formatting GUCs.
pub(crate) fn try_apply_reset_wire_guc(trimmed: &str, settings: &mut WireFormatSettings) -> Option<WireGucUpdate> {
    let s = trimmed.trim().trim_end_matches(';').trim();
    let rest = strip_kw_ws(s, "RESET")?.trim();
    if rest.eq_ignore_ascii_case("time zone") {
        settings.timezone = "UTC".to_string();
        settings.timezone_offset_secs = 0;
        return Some(WireGucUpdate {
            parameter_status: Some(("TimeZone", "UTC".to_string())),
        });
    }
    let name = rest.trim_matches('"').to_ascii_lowercase();
    match name.as_str() {
        "client_encoding" => {
            settings.client_encoding = "UTF8".to_string();
            Some(WireGucUpdate {
                parameter_status: Some(("client_encoding", "UTF8".to_string())),
            })
        }
        "datestyle" => {
            settings.datestyle = "ISO, MDY".to_string();
            Some(WireGucUpdate {
                parameter_status: Some(("DateStyle", "ISO, MDY".to_string())),
            })
        }
        "timezone" => {
            settings.timezone = "UTC".to_string();
            settings.timezone_offset_secs = 0;
            Some(WireGucUpdate {
                parameter_status: Some(("TimeZone", "UTC".to_string())),
            })
        }
        "intervalstyle" => {
            settings.intervalstyle = "postgres".to_string();
            Some(WireGucUpdate {
                parameter_status: Some(("IntervalStyle", "postgres".to_string())),
            })
        }
        "bytea_output" => {
            settings.bytea_output = "hex".to_string();
            Some(WireGucUpdate { parameter_status: None })
        }
        "extra_float_digits" => {
            settings.extra_float_digits = 1;
            Some(WireGucUpdate { parameter_status: None })
        }
        _ => None,
    }
}

/// True if `trimmed` is a `SET` or `RESET` of one of the wire formatting GUCs
/// (so Extended `Execute` delegates it to `handle_single_query` for `ParameterStatus`).
pub(crate) fn is_wire_format_guc_statement(trimmed: &str) -> bool {
    let mut scratch = WireFormatSettings::default();
    try_apply_set_wire_guc(trimmed, &mut scratch).is_some() || try_apply_reset_wire_guc(trimmed, &mut scratch).is_some()
}

/// Resolve `SHOW <param>` for one of the per-session wire formatting GUCs.
pub(crate) fn show_wire_format_guc(param_lower: &str, settings: &WireFormatSettings) -> Option<(String, String)> {
    match param_lower {
        "client_encoding" => Some(("client_encoding".to_string(), settings.client_encoding.clone())),
        "datestyle" => Some(("DateStyle".to_string(), settings.datestyle.clone())),
        "timezone" | "time zone" => Some(("TimeZone".to_string(), settings.timezone.clone())),
        "intervalstyle" => Some(("IntervalStyle".to_string(), settings.intervalstyle.clone())),
        "bytea_output" => Some(("bytea_output".to_string(), settings.bytea_output.clone())),
        "extra_float_digits" => Some((
            "extra_float_digits".to_string(),
            settings.extra_float_digits.to_string(),
        )),
        _ => None,
    }
}

fn strip_kw_ws<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let s = s.trim_start();
    let head = s.get(..kw.len())?;
    if !head.eq_ignore_ascii_case(kw) {
        return None;
    }
    let after = s.get(kw.len()..)?;
    if after.is_empty() || after.starts_with(char::is_whitespace) {
        Some(after)
    } else {
        None
    }
}

/// Render one `Value` in PostgreSQL text format under non-default [`WireFormatSettings`].
/// Returns `None` for `Value::Null`.
pub(crate) fn format_value_text_with_settings(
    value: &Value,
    codec: Option<&ColumnCodec>,
    settings: &WireFormatSettings,
) -> Option<Vec<u8>> {
    match value {
        Value::Null => None,
        Value::Bytes(bytes) => {
            if settings.bytea_output == "escape" {
                Some(encode_bytea_escape(bytes))
            } else {
                let mut out = Vec::with_capacity(2 + bytes.len() * 2);
                out.extend_from_slice(b"\\x");
                out.extend_from_slice(hex::encode(bytes).as_bytes());
                Some(out)
            }
        }
        Value::Date(d) => Some(format_date(*d, &settings.datestyle).into_bytes()),
        Value::Timestamp(ts) => {
            let is_tstz = matches!(codec.map(|c| c.text), Some(TextForm::TimestamptzUtc))
                || matches!(codec.map(|c| &c.data_type), Some(crate::DataType::Timestamptz));
            Some(format_timestamp(ts, is_tstz, settings).into_bytes())
        }
        Value::Interval(micros) => Some(format_interval(*micros, &settings.intervalstyle).into_bytes()),
        Value::Float4(f) if settings.extra_float_digits <= 0 && f.is_finite() => {
            let sig = usize::try_from((6 + settings.extra_float_digits).max(1)).unwrap_or(6);
            Some(format_significant_float(f64::from(*f), sig).into_bytes())
        }
        Value::Float8(f) if settings.extra_float_digits <= 0 && f.is_finite() => {
            let sig = usize::try_from((15 + settings.extra_float_digits).max(1)).unwrap_or(15);
            Some(format_significant_float(*f, sig).into_bytes())
        }
        _ => super::handler::single_value_to_pg_text(value, codec),
    }
}

fn encode_bytea_escape(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len() * 2);
    for &b in bytes {
        if b == b'\\' {
            out.extend_from_slice(b"\\\\");
        } else if (0x20..=0x7e).contains(&b) {
            out.push(b);
        } else {
            out.extend_from_slice(format!("\\{b:03o}").as_bytes());
        }
    }
    out
}

fn format_date(d: chrono::NaiveDate, datestyle: &str) -> String {
    let (style, order) = split_datestyle_pair(datestyle);
    let y = d.year();
    let m = d.month();
    let day = d.day();
    match style {
        "German" => format!("{day:02}.{m:02}.{y:04}"),
        "SQL" => match order {
            "DMY" => format!("{day:02}/{m:02}/{y:04}"),
            _ => format!("{m:02}/{day:02}/{y:04}"),
        },
        "Postgres" => match order {
            "DMY" => format!("{day:02}-{m:02}-{y:04}"),
            _ => format!("{m:02}-{day:02}-{y:04}"),
        },
        _ => format!("{y:04}-{m:02}-{day:02}"),
    }
}

fn format_timestamp(ts: &chrono::DateTime<chrono::Utc>, with_tz: bool, settings: &WireFormatSettings) -> String {
    let offset_secs = if with_tz { settings.timezone_offset_secs } else { 0 };
    let fixed = FixedOffset::east_opt(offset_secs)
        .or_else(|| FixedOffset::east_opt(0))
        .map(|off| ts.with_timezone(&off).naive_local())
        .unwrap_or_else(|| ts.naive_utc());

    let (style, order) = split_datestyle_pair(&settings.datestyle);
    let date_part = format_date(fixed.date(), &settings.datestyle);
    let time_part = fixed.time().format("%H:%M:%S%.6f").to_string();
    // Trim trailing `.000000` on non-ISO styles if zero, or keep consistent fractional microseconds:
    // PostgreSQL prints fractional digits only when non-zero; keeping `%H:%M:%S%.6f` on ISO matches
    // existing wire output byte-for-byte.
    let base = if style == "Postgres" {
        let wd = fixed.weekday().to_string();
        let mon = month_short(fixed.month());
        let d = fixed.day();
        let y = fixed.year();
        let hms = trim_trailing_zero_frac(&time_part);
        if order == "DMY" {
            format!("{wd} {d:02} {mon} {hms} {y:04}")
        } else {
            format!("{wd} {mon} {d:02} {hms} {y:04}")
        }
    } else {
        format!("{date_part} {time_part}")
    };

    if !with_tz {
        return base;
    }
    let sign = if offset_secs >= 0 { '+' } else { '-' };
    let abs = offset_secs.abs();
    let h = abs / 3600;
    let m = (abs % 3600) / 60;
    let suffix = if m == 0 {
        format!("{sign}{h:02}")
    } else {
        format!("{sign}{h:02}:{m:02}")
    };
    if style == "Postgres" {
        format!("{base} {suffix}")
    } else {
        format!("{base}{suffix}")
    }
}

fn trim_trailing_zero_frac(hms: &str) -> String {
    let Some((head, frac)) = hms.split_once('.') else {
        return hms.to_string();
    };
    let trimmed = frac.trim_end_matches('0');
    if trimmed.is_empty() {
        head.to_string()
    } else {
        format!("{head}.{trimmed}")
    }
}

fn month_short(m: u32) -> &'static str {
    match m {
        1 => "Jan",
        2 => "Feb",
        3 => "Mar",
        4 => "Apr",
        5 => "May",
        6 => "Jun",
        7 => "Jul",
        8 => "Aug",
        9 => "Sep",
        10 => "Oct",
        11 => "Nov",
        _ => "Dec",
    }
}

fn format_interval(micros: i64, intervalstyle: &str) -> String {
    let neg = micros < 0;
    let abs_micros = micros.unsigned_abs();
    let total_secs = abs_micros / 1_000_000;
    let rem_micros = abs_micros % 1_000_000;
    let days = total_secs / 86_400;
    let hours = (total_secs % 86_400) / 3_600;
    let mins = (total_secs % 3_600) / 60;
    let secs = total_secs % 60;
    let sign_prefix = if neg { "-" } else { "" };

    match intervalstyle {
        "iso_8601" => {
            if abs_micros == 0 {
                return "PT0S".to_string();
            }
            let mut out = String::from("P");
            if days > 0 {
                out.push_str(&format!("{sign_prefix}{days}D"));
            }
            if hours > 0 || mins > 0 || secs > 0 || rem_micros > 0 {
                out.push('T');
                if hours > 0 {
                    out.push_str(&format!("{sign_prefix}{hours}H"));
                }
                if mins > 0 {
                    out.push_str(&format!("{sign_prefix}{mins}M"));
                }
                if secs > 0 || rem_micros > 0 {
                    if rem_micros == 0 {
                        out.push_str(&format!("{sign_prefix}{secs}S"));
                    } else {
                        let frac = format!("{rem_micros:06}").trim_end_matches('0').to_string();
                        out.push_str(&format!("{sign_prefix}{secs}.{frac}S"));
                    }
                }
            }
            out
        }
        "postgres_verbose" => {
            if abs_micros == 0 {
                return "@ 0".to_string();
            }
            let mut parts = vec!["@".to_string()];
            if days > 0 {
                parts.push(format!("{days} {}", if days == 1 { "day" } else { "days" }));
            }
            if hours > 0 {
                parts.push(format!("{hours} {}", if hours == 1 { "hour" } else { "hours" }));
            }
            if mins > 0 {
                parts.push(format!("{mins} {}", if mins == 1 { "min" } else { "mins" }));
            }
            if secs > 0 || rem_micros > 0 {
                if rem_micros == 0 {
                    parts.push(format!("{secs} {}", if secs == 1 { "sec" } else { "secs" }));
                } else {
                    let frac = format!("{rem_micros:06}").trim_end_matches('0').to_string();
                    parts.push(format!("{secs}.{frac} secs"));
                }
            }
            if neg {
                parts.push("ago".to_string());
            }
            parts.join(" ")
        }
        "sql_standard" => {
            let hms = if rem_micros == 0 {
                format!("{hours}:{mins:02}:{secs:02}")
            } else {
                let frac = format!("{rem_micros:06}").trim_end_matches('0').to_string();
                format!("{hours}:{mins:02}:{secs:02}.{frac}")
            };
            if days > 0 {
                format!("{sign_prefix}{days} {hms}")
            } else {
                format!("{sign_prefix}{hms}")
            }
        }
        _ => {
            let hms = if rem_micros == 0 {
                format!("{sign_prefix}{hours:02}:{mins:02}:{secs:02}")
            } else {
                let frac = format!("{rem_micros:06}").trim_end_matches('0').to_string();
                format!("{sign_prefix}{hours:02}:{mins:02}:{secs:02}.{frac}")
            };
            if days > 0 {
                let d_signed = if neg { -(days as i64) } else { days as i64 };
                if hours == 0 && mins == 0 && secs == 0 && rem_micros == 0 {
                    format!("{d_signed} days 00:00:00")
                } else {
                    format!("{d_signed} days {hms}")
                }
            } else {
                hms
            }
        }
    }
}

fn format_significant_float(val: f64, sig_digits: usize) -> String {
    if val == 0.0 {
        return if val.is_sign_negative() {
            "-0".to_string()
        } else {
            "0".to_string()
        };
    }
    let abs = val.abs();
    let exp10 = abs.log10().floor() as i32;
    let decimals_i32 = (sig_digits as i32) - 1 - exp10;
    if (-4..sig_digits as i32).contains(&exp10) && decimals_i32 >= 0 {
        let dec = usize::try_from(decimals_i32).unwrap_or(0);
        let raw = format!("{val:.dec$}");
        if raw.contains('.') {
            let trimmed = raw.trim_end_matches('0').trim_end_matches('.');
            trimmed.to_string()
        } else {
            raw
        }
    } else {
        let prec = sig_digits.saturating_sub(1);
        format!("{val:.prec$e}")
    }
}
