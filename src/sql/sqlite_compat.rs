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

use crate::sql::sql_scan::{self, TokKind};
use crate::{Error, Result};
use regex::Regex;
use sqlparser::ast::{visit_expressions_mut, Expr, Value as SqlValue, VisitMut};
use std::ops::ControlFlow;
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
    let s = if s.is_ascii() { s } else { spell_names_as_stored(&s) };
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

/// True when `sql` contains a bare `?` token outside string literals,
/// quoted identifiers, dollar-quoted strings, and comments (excluding
/// PostgreSQL multi-character JSON operators `@?`, `?|`, `?&`, `?-`, `?#`).
pub(crate) fn has_bare_question_mark(sql: &str) -> bool {
    if !sql.contains('?') {
        return false;
    }
    let bytes = sql.as_bytes();
    for tok in sql_scan::tokens(sql) {
        if !tok.is_punct(sql, '?') {
            continue;
        }
        let prev = tok.start.checked_sub(1).and_then(|k| bytes.get(k)).copied();
        let next = bytes.get(tok.end).copied();
        if prev == Some(b'@') || matches!(next, Some(b'|' | b'&' | b'-' | b'#')) {
            continue;
        }
        return true;
    }
    false
}

/// Replace `?` placeholders with PostgreSQL-style `$1, $2, ...` markers.
/// Everything else is copied as it is; a `?` in a literal, a quoted name or a
/// comment is not a placeholder.
///
/// Errors if the input mixes both `?` and `$N` placeholders, since
/// the renumbering would otherwise silently corrupt parameter binding.
pub fn rewrite_question_placeholders(sql: &str) -> Result<String> {
    if !sql.contains('?') {
        return Ok(sql.to_string());
    }
    // When `sql_dialect = 'postgres'` (including PG wire by default unless
    // an embedded call passes positional params without `$1`), a standalone
    // `?` is PostgreSQL's jsonb key-existence operator.
    let preserve_bare_question = crate::sql::params::sql_dialect_is_postgres() && !embedded_positional_params_active();
    let bytes = sql.as_bytes();
    let toks = sql_scan::tokens(sql);
    let mut out = String::with_capacity(sql.len() + 8);
    let mut copied = 0_usize;
    let mut next_idx = 1_usize;
    let mut saw_dollar_n = false;

    for (at, tok) in toks.iter().enumerate() {
        // $N (PG positional placeholder)
        if tok.is_punct(sql, '$')
            && toks
                .get(at + 1)
                .is_some_and(|next| next.start == tok.end && next.kind == TokKind::Number)
        {
            saw_dollar_n = true;
            continue;
        }
        if !tok.is_punct(sql, '?') {
            continue;
        }
        // `?|` and `?&` are PostgreSQL's jsonb key-existence operators, never
        // placeholders — a `$N` cannot be followed by `|`/`&` in any valid
        // statement. `@?`, `?-`, `?#`, `?||` are likewise jsonpath / jsonb
        // operators and must never be rewritten into `$N`.
        //
        // The bare `?` key-existence operator stays ambiguous with a positional
        // placeholder and is rewritten outside the PostgreSQL dialect: that
        // ambiguity is real in PostgreSQL too, and SQLite placeholder
        // compatibility is this function's whole purpose. For the single-key
        // form use `col ?| ARRAY['key']`, which means the same thing.
        let prev = tok.start.checked_sub(1).and_then(|k| bytes.get(k)).copied();
        let next = bytes.get(tok.end).copied();
        if preserve_bare_question || prev == Some(b'@') || matches!(next, Some(b'|' | b'&' | b'-' | b'#')) {
            continue;
        }
        out.push_str(sql.get(copied..tok.start).unwrap_or(""));
        out.push('$');
        out.push_str(&next_idx.to_string());
        next_idx += 1;
        copied = tok.end;
    }

    if next_idx > 1 && saw_dollar_n {
        return Err(Error::sql_parse(
            "Cannot mix `?` and `$N` placeholders in the same statement".to_string(),
        ));
    }
    out.push_str(sql.get(copied..).unwrap_or(""));
    Ok(out)
}

/// Spell names with characters outside ASCII as the catalog holds them.
///
/// The catalog has always stored such a name with each byte of its UTF-8 text
/// as one character (`año` as `aÃ±o`). Statements must keep that spelling to
/// find the tables and columns that exist. Literals are values, not names, and
/// are left as they are. A name that already has the stored spelling keeps it.
fn spell_names_as_stored(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 16);
    let mut copied = 0_usize;
    for tok in sql_scan::tokens(sql) {
        match tok.kind {
            TokKind::Str => {
                spell_code(sql.get(copied..tok.start).unwrap_or(""), &mut out);
                out.push_str(tok.text(sql));
            }
            TokKind::Quoted => {
                spell_code(sql.get(copied..tok.start).unwrap_or(""), &mut out);
                spell_name(tok.text(sql), &mut out);
            }
            TokKind::Word | TokKind::Number | TokKind::Punct => continue,
        }
        copied = tok.end;
    }
    spell_code(sql.get(copied..).unwrap_or(""), &mut out);
    out
}

/// Append `code`, a stretch without literals and quoted names, to `out`: each
/// run of letters, digits, `_`, `$` and characters outside ASCII is a name.
fn spell_code(code: &str, out: &mut String) {
    let in_name = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '$' || !c.is_ascii();
    let mut rest = code;
    while !rest.is_empty() {
        let name_end = rest.find(|c: char| !in_name(c)).unwrap_or(rest.len());
        let (name, after) = rest.split_at(name_end);
        spell_unquoted_name(name, out);
        let next_name = after.find(in_name).unwrap_or(after.len());
        let (between, after) = after.split_at(next_name);
        out.push_str(between);
        rest = after;
    }
}

fn spell_name(name: &str, out: &mut String) {
    if name.is_ascii() || narrowed(name).is_some() {
        out.push_str(name);
    } else {
        out.extend(name.bytes().map(char::from));
    }
}

/// Unquoted identifiers with non-ASCII characters are folded to lowercase and
/// quoted after byte-widening, because widened UTF-8 continuation bytes
/// (such as `±`) are not alphabetic and would otherwise fail `sqlparser`.
fn spell_unquoted_name(name: &str, out: &mut String) {
    if name.is_ascii() || narrowed(name).is_some() {
        out.push_str(name);
    } else {
        let lowered = name.to_lowercase();
        out.push('"');
        out.extend(lowered.bytes().map(char::from));
        out.push('"');
    }
}

/// The text whose UTF-8 bytes are the characters of `text` (`año` for `aÃ±o`),
/// or `None` when `text` is not of that kind.
fn narrowed(text: &str) -> Option<String> {
    if text.is_ascii() {
        return None;
    }
    let bytes: Option<Vec<u8>> = text.chars().map(|c| u8::try_from(c).ok()).collect();
    String::from_utf8(bytes?).ok()
}

/// Give the literals of an expression that was stored as text their characters
/// back. Up to version 5.5.0 a literal with characters outside ASCII was
/// stored with each byte of its UTF-8 text as one character. Index predicates,
/// index keys and CHECK constraints of that time still are.
pub fn repair_stored_literals<V: VisitMut>(node: &mut V) {
    let _ = visit_expressions_mut(node, |expr: &mut Expr| {
        let text = match expr {
            Expr::Value(SqlValue::SingleQuotedString(text)) => Some(text),
            Expr::Value(SqlValue::DollarQuotedString(quoted)) => Some(&mut quoted.value),
            _ => None,
        };
        if let Some(text) = text {
            if let Some(repaired) = narrowed(text) {
                *text = repaired;
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

/// `INTEGER PRIMARY KEY AUTOINCREMENT` → `BIGSERIAL PRIMARY KEY`.
///
/// SQLite's clause is the canonical idiom for a single-column auto-incrementing
/// PK. Map it to PostgreSQL's `BIGSERIAL`. Other AUTOINCREMENT forms (e.g.
/// MySQL `AUTO_INCREMENT`) are handled separately in the MySQL translator.
fn rewrite_autoincrement(sql: &str) -> String {
    // A column clause: only CREATE / ALTER statements, and only in their code
    // (`SELECT 'x INTEGER PRIMARY KEY AUTOINCREMENT y'` is data).
    let head = sql.trim_start();
    let first: String = head.chars().take_while(char::is_ascii_alphabetic).collect();
    if !(first.eq_ignore_ascii_case("CREATE") || first.eq_ignore_ascii_case("ALTER")) {
        return sql.to_string();
    }
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| init_regex(r"(?i)\b(?:INTEGER|INT|BIGINT)\s+PRIMARY\s+KEY\s+AUTOINCREMENT\b"));
    if !re.is_match(sql) {
        return sql.to_string();
    }
    sql_scan::rewrite_code(sql, |code| re.replace_all(code, "BIGSERIAL PRIMARY KEY").into_owned())
}

/// `DATETIME('now')` and `DATETIME('now', '+/-N unit')` → `CURRENT_TIMESTAMP` expressions.
fn rewrite_datetime_now(sql: &str) -> String {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        init_regex(r"(?i)\bDATETIME\s*\(\s*'now'\s*(?:,\s*'([+-]?\d+)\s+(seconds?|minutes?|hours?|days?)'\s*)?\)")
    });
    if !re.is_match(sql) {
        return sql.to_string();
    }
    // The call itself holds a literal, so what must not be touched is a match
    // that starts inside one.
    let quoted: Vec<(usize, usize)> = sql_scan::tokens(sql)
        .iter()
        .filter(|tok| matches!(tok.kind, TokKind::Str | TokKind::Quoted))
        .map(|tok| (tok.start, tok.end))
        .collect();
    re.replace_all(sql, |caps: &regex::Captures<'_>| {
        if let Some(call) = caps.get(0) {
            if quoted
                .iter()
                .any(|&(from, to)| from <= call.start() && call.start() < to)
            {
                return call.as_str().to_string();
            }
        }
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
#[allow(clippy::unwrap_used)]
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
    fn question_placeholders_leave_every_character_alone() {
        let sql = "SELECT E'é\\'?', 'é ? ''', \"é?\", $x$é ?$x$ /* é ? */ WHERE é = ?";
        assert_eq!(
            rewrite_question_placeholders(sql).unwrap(),
            format!("{}$1", sql.strip_suffix('?').unwrap())
        );
        let sql = "SELECT E'é\\'', 'é', $x$é$x$";
        assert_eq!(translate(sql).unwrap(), sql);
    }

    #[test]
    fn names_keep_the_spelling_the_catalog_has() {
        // `ñ` is the bytes C3 B1.
        assert_eq!(
            translate("SELECT año, \"ñ\", 'año' FROM t").unwrap(),
            "SELECT \"aÃ±o\", \"Ã±\", 'año' FROM t"
        );
        // A name read back from the catalog is found again.
        assert_eq!(translate("SELECT aÃ±o, \"Ã±\"").unwrap(), "SELECT aÃ±o, \"Ã±\"");
    }

    #[test]
    fn stored_literals_get_their_characters_back() {
        let mut parser = sqlparser::parser::Parser::new(&crate::sql::pg_dialect::PgDialect)
            .try_with_sql("a = 'aÃ±o' OR a = 'año' OR a = 'plain' OR a = '日本'")
            .unwrap();
        let mut expr = parser.parse_expr().unwrap();
        repair_stored_literals(&mut expr);
        assert_eq!(expr.to_string(), "a = 'año' OR a = 'año' OR a = 'plain' OR a = '日本'");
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
    fn sqlite_spellings_inside_quoted_text_stay() {
        for sql in [
            "CREATE TABLE t (a TEXT DEFAULT E'x\\'INTEGER PRIMARY KEY AUTOINCREMENT')",
            "CREATE FUNCTION f() RETURNS text LANGUAGE sql AS $$ SELECT 'INTEGER PRIMARY KEY AUTOINCREMENT' $$",
            "INSERT INTO t VALUES ('use datetime(''now'') here', \"datetime('now')\", $$datetime('now')$$)",
        ] {
            assert_eq!(translate(sql).unwrap(), sql);
        }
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

    #[test]
    fn has_bare_question_mark_distinguishes_placeholders_from_literals_and_json_ops() {
        for yes in [
            "SELECT * FROM t WHERE id = ?",
            "SELECT id FROM t WHERE id = ? AND k = 'abc'",
            "UPDATE t SET v = ? WHERE id = ?",
            "SELECT payload ? 'a' FROM t",
        ] {
            assert!(has_bare_question_mark(yes), "expected true for: {yes}");
        }
        for no in [
            "SELECT 1 FROM t WHERE id = 1",
            "SELECT '?' FROM t",
            "SELECT 'a?b' FROM t WHERE id = 1",
            r#"SELECT "col?" FROM t"#,
            "SELECT $$?$$ FROM t",
            "SELECT /* ? */ 1",
            "SELECT 1 -- ?\nFROM t",
            "SELECT p ?| ARRAY['a'] FROM t",
            "SELECT p ?& ARRAY['a'] FROM t",
            "SELECT p @? '$.a' FROM t",
            "SELECT p ?- 'a' FROM t",
            "SELECT p ?# '{a}' FROM t",
        ] {
            assert!(!has_bare_question_mark(no), "expected false for: {no}");
        }
    }
}
