//! SQLite-to-Helios SQL compatibility translator.
//!
//! Pre-parser SQL rewrites that absorb SQLite-specific syntax so existing
//! `sqlite3`-driven Python apps work over the PostgreSQL wire / embedded
//! REPL with a one-line import swap.
//!
//! Handles:
//! - `?` positional placeholders → `$1, $2, ...` (quote-aware, statement-local).
//! - `INTEGER PRIMARY KEY AUTOINCREMENT` → `BIGSERIAL PRIMARY KEY` (CREATE / ALTER
//!   only, outside quoted text).
//! - `DATETIME('now')` → `CURRENT_TIMESTAMP`.
//!
//! `INSERT OR REPLACE` / `INSERT OR IGNORE` are NOT rewritten here: the parser
//! reads them (`Insert.or`) and the planner builds the conflict clause, so no
//! text is ever altered (see `Planner::sqlite_conflict_clause`).
//!
//! `sqlite_master` is handled as a system view (see `system_views.rs`).
//! `PRAGMA …` is intercepted at the protocol layer / parser entry.

use crate::{Error, Result};
use regex::Regex;
use std::sync::OnceLock;

#[allow(clippy::expect_used)]
fn init_regex(pattern: &str) -> Regex {
    Regex::new(pattern).expect("static SQLite-compat regex must be valid")
}

/// Apply every SQLite-compat rewrite to `sql` and return a SQL string the
/// PostgreSQL parser can consume directly.
///
/// Errors only on `?`/`$N` placeholder mixing; other failures (unrecognised
/// constructs) fall through unchanged so the downstream parser can produce
/// the canonical diagnostic.
pub fn translate(sql: &str) -> Result<String> {
    let s = rewrite_question_placeholders(sql)?;
    let s = rewrite_autoincrement(&s);
    let s = rewrite_datetime_now(&s);
    Ok(s)
}

thread_local! {
    static EMBEDDED_POSITIONAL_PARAMS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(crate) struct EmbeddedPositionalParamsGuard {
    prev: bool,
}

impl Drop for EmbeddedPositionalParamsGuard {
    fn drop(&mut self) {
        EMBEDDED_POSITIONAL_PARAMS.with(|cell| cell.set(self.prev));
    }
}

pub(crate) fn enter_embedded_positional_params(enable: bool) -> EmbeddedPositionalParamsGuard {
    let prev = EMBEDDED_POSITIONAL_PARAMS.with(|cell| {
        let prev = cell.get();
        cell.set(enable);
        prev
    });
    EmbeddedPositionalParamsGuard { prev }
}

#[inline]
pub(crate) fn embedded_positional_params_active() -> bool {
    EMBEDDED_POSITIONAL_PARAMS.with(std::cell::Cell::get)
}

/// Quote-aware replacement of `?` placeholders with PostgreSQL-style
/// `$1, $2, ...` markers. Preserves `?` inside single-quoted strings,
/// double-quoted identifiers, dollar-quoted strings, line comments
/// (`-- ...`) and block comments (`/* ... */`).
///
/// Errors if the input mixes both `?` and `$N` placeholders, since
/// the renumbering would otherwise silently corrupt parameter binding.
pub fn rewrite_question_placeholders(sql: &str) -> Result<String> {
    let bytes = sql.as_bytes();
    let preserve_bare_question = crate::sql::params::sql_dialect_is_postgres() && !embedded_positional_params_active();
    let mut out = String::with_capacity(sql.len() + 8);
    let mut i = 0_usize;
    let mut next_idx = 1_usize;
    let mut saw_dollar_n = false;
    let mut saw_question = false;

    while i < bytes.len() {
        let c = bytes[i];

        // -- line comment
        if c == b'-' && bytes.get(i + 1) == Some(&b'-') {
            while i < bytes.len() && bytes[i] != b'\n' {
                out.push(bytes[i] as char);
                i += 1;
            }
            continue;
        }

        // /* block comment */
        if c == b'/' && bytes.get(i + 1) == Some(&b'*') {
            out.push('/');
            out.push('*');
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                out.push(bytes[i] as char);
                i += 1;
            }
            if i + 1 < bytes.len() {
                out.push('*');
                out.push('/');
                i += 2;
            }
            continue;
        }

        // 'single-quoted string' (with '' escape)
        if c == b'\'' {
            out.push('\'');
            i += 1;
            while i < bytes.len() {
                let cc = bytes[i];
                if cc == b'\'' {
                    out.push('\'');
                    i += 1;
                    if bytes.get(i) == Some(&b'\'') {
                        out.push('\'');
                        i += 1;
                        continue;
                    }
                    break;
                }
                out.push(cc as char);
                i += 1;
            }
            continue;
        }

        // "double-quoted identifier"
        if c == b'"' {
            out.push('"');
            i += 1;
            while i < bytes.len() {
                let cc = bytes[i];
                out.push(cc as char);
                i += 1;
                if cc == b'"' {
                    break;
                }
            }
            continue;
        }

        // $tag$ ... $tag$ dollar-quoted string OR $N positional placeholder
        if c == b'$' {
            let tag_start = i + 1;
            let mut tag_end = tag_start;
            while tag_end < bytes.len() && (bytes[tag_end].is_ascii_alphanumeric() || bytes[tag_end] == b'_') {
                tag_end += 1;
            }

            // Empty tag ($$ … $$) or tag followed by another `$` → dollar-quoted string
            if bytes.get(tag_end) == Some(&b'$') {
                let tag = &bytes[tag_start..tag_end];
                let close_total = (tag_end - tag_start) + 2; // `$tag$`
                let mut j = tag_end + 1;
                let mut closed_at: Option<usize> = None;
                while j < bytes.len() {
                    if bytes[j] == b'$'
                        && j + 1 + tag.len() <= bytes.len()
                        && &bytes[j + 1..j + 1 + tag.len()] == tag
                        && bytes.get(j + 1 + tag.len()) == Some(&b'$')
                    {
                        closed_at = Some(j + close_total);
                        break;
                    }
                    j += 1;
                }
                if let Some(close) = closed_at {
                    out.push_str(&sql[i..close]);
                    i = close;
                    continue;
                }
            }

            // $N (PG positional placeholder)
            if tag_end > tag_start && bytes[tag_start..tag_end].iter().all(|b| b.is_ascii_digit()) {
                saw_dollar_n = true;
            }
            out.push_str(&sql[i..tag_end]);
            i = tag_end;
            continue;
        }

        // ? positional placeholder.
        //
        // `?|` and `?&` are PostgreSQL's jsonb key-existence operators, never
        // placeholders — a `$N` cannot be followed by `|`/`&` in any valid
        // statement. Rewriting them produced `$1|` / `$1&`, so those operators
        // could never reach the parser at all. This translate() runs on EVERY
        // statement, not only SQLite-dialect ones, so the rewrite has to leave
        // them alone.
        //
        // The bare `?` key-existence operator stays ambiguous with a positional
        // placeholder and is still rewritten: that ambiguity is real in
        // PostgreSQL too, and SQLite placeholder compatibility is this
        // function's whole purpose.
        //
        // Workaround for the single-key form: `col ?| ARRAY['key']`, which is
        // exempted above and means the same thing. (PostgreSQL's own escape
        // hatch, `jsonb_exists(col, 'key')`, is NOT implemented here — do not
        // recommend it until it is.)
        // `?|` and `?&` are PostgreSQL's jsonb key-existence operators, never
        // placeholders. `@?`, `?-`, `?#`, `?||` are likewise PG jsonpath / jsonb
        // operators and must never be rewritten into `$N`.
        // When `sql_dialect = 'postgres'` (including PG wire by default unless
        // an embedded call passes positional params without `$1`), preserve
        // standalone `?` as PostgreSQL's jsonb key-existence operator too.
        if c == b'?' {
            let prev = i.checked_sub(1).and_then(|k| bytes.get(k)).copied();
            let next = bytes.get(i + 1).copied();
            if prev == Some(b'@') || matches!(next, Some(b'|' | b'&' | b'-' | b'#')) {
                out.push('?');
                if matches!(next, Some(b'|' | b'&' | b'-' | b'#')) {
                    out.push(next.unwrap_or(b'?') as char);
                    i += 2;
                } else {
                    i += 1;
                }
                continue;
            }
            if preserve_bare_question {
                out.push('?');
                i += 1;
                continue;
            }
            saw_question = true;
            out.push('$');
            out.push_str(&next_idx.to_string());
            next_idx += 1;
            i += 1;
            continue;
        }

        out.push(c as char);
        i += 1;
    }

    if saw_question && saw_dollar_n {
        return Err(Error::sql_parse(
            "Cannot mix `?` and `$N` placeholders in the same statement".to_string(),
        ));
    }

    Ok(out)
}

/// `INTEGER PRIMARY KEY AUTOINCREMENT` → `BIGSERIAL PRIMARY KEY`.
///
/// SQLite's clause is the canonical idiom for a single-column auto-incrementing
/// PK. Map it to PostgreSQL's `BIGSERIAL`. Other AUTOINCREMENT forms (e.g.
/// MySQL `AUTO_INCREMENT`) are handled separately in the MySQL translator.
fn rewrite_autoincrement(sql: &str) -> String {
    // A column clause: only CREATE / ALTER statements, and never inside a quoted
    // region (`SELECT 'x INTEGER PRIMARY KEY AUTOINCREMENT y'` is data).
    let head = sql.trim_start();
    let first: String = head.chars().take_while(char::is_ascii_alphabetic).collect();
    if !(first.eq_ignore_ascii_case("CREATE") || first.eq_ignore_ascii_case("ALTER")) {
        return sql.to_string();
    }
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| init_regex(r"(?i)\b(?:INTEGER|INT|BIGINT)\s+PRIMARY\s+KEY\s+AUTOINCREMENT\b"));
    let mut out = String::with_capacity(sql.len());
    let mut segment = String::new();
    let mut quote: Option<char> = None;
    for ch in sql.chars() {
        match quote {
            Some(q) => {
                out.push(ch);
                if ch == q {
                    quote = None;
                }
            }
            None if ch == '\'' || ch == '"' => {
                out.push_str(&re.replace_all(&segment, "BIGSERIAL PRIMARY KEY"));
                segment.clear();
                out.push(ch);
                quote = Some(ch);
            }
            None => segment.push(ch),
        }
    }
    out.push_str(&re.replace_all(&segment, "BIGSERIAL PRIMARY KEY"));
    out
}

/// `DATETIME('now')` and `DATETIME('now', '+/-N unit')` → `CURRENT_TIMESTAMP` expressions.
fn rewrite_datetime_now(sql: &str) -> String {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        init_regex(r"(?i)\bDATETIME\s*\(\s*'now'\s*(?:,\s*'([+-]?\d+)\s+(seconds?|minutes?|hours?|days?)'\s*)?\)")
    });
    re.replace_all(sql, |caps: &regex::Captures<'_>| {
        match (caps.get(1), caps.get(2)) {
            (Some(num_m), Some(unit_m)) => {
                let raw_n = num_m.as_str();
                let unit = unit_m.as_str().to_ascii_lowercase();
                if let Some(neg) = raw_n.strip_prefix('-') {
                    format!("(CURRENT_TIMESTAMP - INTERVAL '{neg} {unit}')")
                } else {
                    let pos = raw_n.strip_prefix('+').unwrap_or(raw_n);
                    format!("(CURRENT_TIMESTAMP + INTERVAL '{pos} {unit}')")
                }
            }
            _ => "CURRENT_TIMESTAMP".to_string(),
        }
    })
    .to_string()
}

/// Detect a `PRAGMA …` statement (used by the parser/protocol layer to short-
/// circuit before sqlparser sees it). Returns `Some((name, optional_arg))`
/// or `None`. Whitespace and case-insensitive.
pub fn parse_pragma(sql: &str) -> Option<(String, Option<String>)> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if !trimmed
        .as_bytes()
        .get(..6)
        .is_some_and(|b| b.eq_ignore_ascii_case(b"PRAGMA"))
    {
        return None;
    }
    let rest = trimmed.get(6..)?.trim();
    if rest.is_empty() {
        return None;
    }

    // PRAGMA name(arg) | PRAGMA name = value | PRAGMA name
    if let Some(open) = rest.find('(') {
        let close = rest.rfind(')')?;
        if close <= open {
            return None;
        }
        let name = rest.get(..open)?.trim().to_string();
        let arg = rest.get(open + 1..close)?.trim().to_string();
        return Some((name, Some(arg)));
    }
    if let Some(eq) = rest.find('=') {
        let name = rest.get(..eq)?.trim().to_string();
        let arg = rest.get(eq + 1..)?.trim().to_string();
        return Some((name, Some(arg)));
    }
    Some((rest.to_string(), None))
}

const UNIX_EPOCH_JULIAN_DAY: f64 = 2_440_587.5;

fn parse_sqlite_datetime_arg(v: &crate::Value, next_is_unixepoch: bool) -> Option<chrono::NaiveDateTime> {
    use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
    match v {
        crate::Value::Null => None,
        crate::Value::Timestamp(dt) => Some(dt.naive_utc()),
        crate::Value::Date(d) => d.and_hms_opt(0, 0, 0),
        crate::Value::Int2(n) => parse_sqlite_numeric(f64::from(*n), next_is_unixepoch),
        crate::Value::Int4(n) => parse_sqlite_numeric(f64::from(*n), next_is_unixepoch),
        crate::Value::Int8(n) => parse_sqlite_numeric(*n as f64, next_is_unixepoch),
        crate::Value::Float4(f) => parse_sqlite_numeric(f64::from(*f), next_is_unixepoch),
        crate::Value::Float8(f) => parse_sqlite_numeric(*f, next_is_unixepoch),
        crate::Value::Numeric(s) => s
            .parse::<f64>()
            .ok()
            .and_then(|f| parse_sqlite_numeric(f, next_is_unixepoch)),
        crate::Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.eq_ignore_ascii_case("now") {
                return Some(Utc::now().naive_utc());
            }
            if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
                return Some(dt.naive_utc());
            }
            for fmt in [
                "%Y-%m-%d %H:%M:%S%.f",
                "%Y-%m-%dT%H:%M:%S%.f",
                "%Y-%m-%d %H:%M:%S",
                "%Y-%m-%dT%H:%M:%S",
                "%Y-%m-%d %H:%M",
            ] {
                if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
                    return Some(ndt);
                }
            }
            if let Ok(d) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
                return d.and_hms_opt(0, 0, 0);
            }
            if let Ok(t) =
                NaiveTime::parse_from_str(trimmed, "%H:%M:%S").or_else(|_| NaiveTime::parse_from_str(trimmed, "%H:%M"))
            {
                let base = NaiveDate::from_ymd_opt(2000, 1, 1)?;
                return Some(NaiveDateTime::new(base, t));
            }
            trimmed
                .parse::<f64>()
                .ok()
                .and_then(|f| parse_sqlite_numeric(f, next_is_unixepoch))
        }
        _ => None,
    }
}

fn parse_sqlite_numeric(val: f64, is_unixepoch: bool) -> Option<chrono::NaiveDateTime> {
    if !val.is_finite() {
        return None;
    }
    let unix_secs = if is_unixepoch {
        val
    } else {
        (val - UNIX_EPOCH_JULIAN_DAY) * 86_400.0
    };
    let whole = unix_secs.floor() as i64;
    let nanos = ((unix_secs - (whole as f64)) * 1_000_000_000.0).round() as u32;
    let (whole, nanos) = if nanos >= 1_000_000_000 {
        (whole.saturating_add(1), nanos - 1_000_000_000)
    } else {
        (whole, nanos)
    };
    chrono::DateTime::from_timestamp(whole, nanos).map(|dt| dt.naive_utc())
}

fn apply_sqlite_modifier(dt: chrono::NaiveDateTime, modifier: &str) -> Option<chrono::NaiveDateTime> {
    use chrono::{Datelike, Duration, NaiveDate, Timelike};
    let m = modifier.trim().to_ascii_lowercase();
    match m.as_str() {
        "utc" | "unixepoch" | "julianday" | "auto" => return Some(dt),
        "start of day" => return dt.date().and_hms_opt(0, 0, 0),
        "start of month" => {
            let d = NaiveDate::from_ymd_opt(dt.year(), dt.month(), 1)?;
            return d.and_hms_opt(0, 0, 0);
        }
        "start of year" => {
            let d = NaiveDate::from_ymd_opt(dt.year(), 1, 1)?;
            return d.and_hms_opt(0, 0, 0);
        }
        _ => {}
    }
    let mut parts = m.split_whitespace();
    let num_str = parts.next()?;
    let unit = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let amount: f64 = num_str.parse().ok()?;
    if !amount.is_finite() {
        return None;
    }
    match unit.trim_end_matches('s') {
        "day" => dt.checked_add_signed(Duration::microseconds((amount * 86_400_000_000.0).round() as i64)),
        "hour" => dt.checked_add_signed(Duration::microseconds((amount * 3_600_000_000.0).round() as i64)),
        "minute" => dt.checked_add_signed(Duration::microseconds((amount * 60_000_000.0).round() as i64)),
        "second" => dt.checked_add_signed(Duration::microseconds((amount * 1_000_000.0).round() as i64)),
        "month" => {
            let months = amount.trunc() as i32;
            let total_months = dt.year().saturating_mul(12).saturating_add(dt.month() as i32 - 1) + months;
            let new_year = total_months.div_euclid(12);
            let new_month = u32::try_from(total_months.rem_euclid(12) + 1).ok()?;
            let d = NaiveDate::from_ymd_opt(new_year, new_month, dt.day())?;
            d.and_hms_nano_opt(dt.hour(), dt.minute(), dt.second(), dt.nanosecond())
        }
        "year" => {
            let years = amount.trunc() as i32;
            let d = NaiveDate::from_ymd_opt(dt.year().saturating_add(years), dt.month(), dt.day())?;
            d.and_hms_nano_opt(dt.hour(), dt.minute(), dt.second(), dt.nanosecond())
        }
        _ => None,
    }
}

fn resolve_sqlite_datetime(args: &[crate::Value]) -> Result<Option<chrono::NaiveDateTime>> {
    if args.is_empty() {
        return Ok(Some(chrono::Utc::now().naive_utc()));
    }
    if args.iter().any(|v| matches!(v, crate::Value::Null)) {
        return Ok(None);
    }
    let first = args
        .first()
        .ok_or_else(|| Error::query_execution("missing time argument"))?;
    let next_is_unixepoch = matches!(
        args.get(1),
        Some(crate::Value::String(s)) if s.trim().eq_ignore_ascii_case("unixepoch")
    );
    let Some(mut dt) = parse_sqlite_datetime_arg(first, next_is_unixepoch) else {
        return Ok(None);
    };
    for modifier in args.iter().skip(1) {
        let crate::Value::String(mod_str) = modifier else {
            return Ok(None);
        };
        let Some(updated) = apply_sqlite_modifier(dt, mod_str) else {
            return Ok(None);
        };
        dt = updated;
    }
    Ok(Some(dt))
}

fn naive_to_julian_day(dt: chrono::NaiveDateTime) -> f64 {
    let micros = dt.and_utc().timestamp_micros();
    (micros as f64) / 86_400_000_000.0 + UNIX_EPOCH_JULIAN_DAY
}

/// Evaluate SQLite `JULIANDAY([timestring, modifier...]) -> FLOAT8`.
pub fn eval_julianday(args: &[crate::Value]) -> Result<crate::Value> {
    let Some(dt) = resolve_sqlite_datetime(args)? else {
        return Ok(crate::Value::Null);
    };
    Ok(crate::Value::Float8(naive_to_julian_day(dt)))
}

/// Evaluate SQLite `STRFTIME(format [, timestring, modifier...]) -> TEXT`.
pub fn eval_strftime(args: &[crate::Value]) -> Result<crate::Value> {
    use chrono::{Datelike, Timelike};
    let Some(fmt_val) = args.first() else {
        return Err(Error::query_execution("STRFTIME requires at least 1 argument"));
    };
    let fmt = match fmt_val {
        crate::Value::Null => return Ok(crate::Value::Null),
        crate::Value::String(s) => s.as_str(),
        other => {
            return Err(Error::query_execution(format!(
                "STRFTIME format must be a string, got {other:?}"
            )));
        }
    };
    let rest = args.get(1..).unwrap_or(&[]);
    let Some(dt) = resolve_sqlite_datetime(rest)? else {
        return Ok(crate::Value::Null);
    };

    let mut out = String::with_capacity(fmt.len() + 16);
    let mut chars = fmt.chars();
    while let Some(ch) = chars.next() {
        if ch != '%' {
            out.push(ch);
            continue;
        }
        let Some(spec) = chars.next() else {
            out.push('%');
            break;
        };
        match spec {
            'd' => out.push_str(&format!("{:02}", dt.day())),
            'f' => {
                let millis = dt.nanosecond() / 1_000_000;
                out.push_str(&format!("{:02}.{:03}", dt.second(), millis));
            }
            'H' => out.push_str(&format!("{:02}", dt.hour())),
            'j' => out.push_str(&format!("{:03}", dt.ordinal())),
            'J' => out.push_str(&format!("{:.9}", naive_to_julian_day(dt))),
            'm' => out.push_str(&format!("{:02}", dt.month())),
            'M' => out.push_str(&format!("{:02}", dt.minute())),
            's' => out.push_str(&format!("{}", dt.and_utc().timestamp())),
            'S' => out.push_str(&format!("{:02}", dt.second())),
            'w' => out.push_str(&format!("{}", dt.weekday().num_days_from_sunday())),
            'W' => {
                let week = dt.format("%W").to_string();
                out.push_str(&week);
            }
            'Y' => out.push_str(&format!("{:04}", dt.year())),
            '%' => out.push('%'),
            other => {
                out.push('%');
                out.push(other);
            }
        }
    }
    Ok(crate::Value::String(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn question_placeholder_basic() {
        let r = rewrite_question_placeholders("SELECT * FROM t WHERE a = ? AND b = ?").unwrap();
        assert_eq!(r, "SELECT * FROM t WHERE a = $1 AND b = $2");
    }

    #[test]
    fn question_placeholder_skips_string_literal() {
        let r = rewrite_question_placeholders("SELECT 'hello?world' WHERE x = ?").unwrap();
        assert_eq!(r, "SELECT 'hello?world' WHERE x = $1");
    }

    #[test]
    fn question_placeholder_skips_quoted_ident() {
        let r = rewrite_question_placeholders(r#"SELECT "col?name" FROM t WHERE x = ?"#).unwrap();
        assert_eq!(r, r#"SELECT "col?name" FROM t WHERE x = $1"#);
    }

    #[test]
    fn question_placeholder_skips_dollar_quoted() {
        let r = rewrite_question_placeholders("DO $$ BEGIN RAISE NOTICE 'a?b'; END $$;").unwrap();
        assert_eq!(r, "DO $$ BEGIN RAISE NOTICE 'a?b'; END $$;");
    }

    #[test]
    fn question_placeholder_skips_line_comment() {
        let r = rewrite_question_placeholders("SELECT 1 -- comment ?\nWHERE a=?").unwrap();
        assert_eq!(r, "SELECT 1 -- comment ?\nWHERE a=$1");
    }

    #[test]
    fn question_placeholder_mixed_rejected() {
        let err = rewrite_question_placeholders("SELECT $1, ?").unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("Cannot mix"), "msg: {msg}");
    }

    #[test]
    fn autoincrement_rewrite() {
        let r = rewrite_autoincrement("CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT)");
        assert_eq!(r, "CREATE TABLE t (id BIGSERIAL PRIMARY KEY)");
    }

    #[test]
    fn datetime_now_rewrite() {
        let r = rewrite_datetime_now("INSERT INTO t VALUES (DATETIME('now'))");
        assert_eq!(r, "INSERT INTO t VALUES (CURRENT_TIMESTAMP)");
    }

    #[test]
    fn translate_pipeline_leaves_conflict_clauses_to_the_parser() {
        let sql = "INSERT OR REPLACE INTO files (path, mtime) VALUES (?, ?)";
        assert_eq!(
            translate(sql).unwrap(),
            "INSERT OR REPLACE INTO files (path, mtime) VALUES ($1, $2)"
        );
    }

    #[test]
    fn autoincrement_only_in_ddl_and_outside_quotes() {
        assert_eq!(
            rewrite_autoincrement("SELECT 'x INTEGER PRIMARY KEY AUTOINCREMENT y'"),
            "SELECT 'x INTEGER PRIMARY KEY AUTOINCREMENT y'"
        );
        assert_eq!(
            rewrite_autoincrement(
                "CREATE TABLE t (\"INTEGER PRIMARY KEY AUTOINCREMENT\" INT, id INTEGER PRIMARY KEY AUTOINCREMENT)"
            ),
            "CREATE TABLE t (\"INTEGER PRIMARY KEY AUTOINCREMENT\" INT, id BIGSERIAL PRIMARY KEY)"
        );
    }

    #[test]
    fn parse_pragma_table_info() {
        let p = parse_pragma("PRAGMA table_info(messages);").unwrap();
        assert_eq!(p.0, "table_info");
        assert_eq!(p.1.as_deref(), Some("messages"));
    }

    #[test]
    fn parse_pragma_assignment() {
        let p = parse_pragma("PRAGMA foreign_keys = ON").unwrap();
        assert_eq!(p.0, "foreign_keys");
        assert_eq!(p.1.as_deref(), Some("ON"));
    }

    #[test]
    fn parse_pragma_bare() {
        let p = parse_pragma("PRAGMA journal_mode").unwrap();
        assert_eq!(p.0, "journal_mode");
        assert!(p.1.is_none());
    }

    #[test]
    fn parse_pragma_none_for_select() {
        assert!(parse_pragma("SELECT 1").is_none());
    }
}
