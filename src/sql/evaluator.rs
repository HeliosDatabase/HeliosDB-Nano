//! Expression evaluation
//!
//! Evaluates logical expressions against tuples to produce values.

use super::LogicalExpr;
use crate::tenant::{get_current_tenant_id, get_current_user_id};
use crate::{DataType, Error, Result, Schema, Tuple, Value};
use chrono::{Datelike, Local, Timelike, Utc};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use std::sync::Arc;

pub(crate) const ANY_ARRAY_MARKER_FUNCTION: &str = "__hdb_any_array";
/// v01.10: `x op ANY / ALL (array)`, built by `Planner::quantified_to_logical`.
const QUANTIFIED_MARKER_FUNCTION: &str = "__hdb_quantified";

/// v01.7: `~`, `SIMILAR TO` compile their pattern once per statement rather
/// than once per row: a single-entry, per-thread cache keyed by the compiled
/// pattern text (which already carries the flags). `Regex` clones share the
/// compiled program.
fn cached_regex(pattern: &str) -> std::result::Result<regex::Regex, regex::Error> {
    thread_local! {
        static LAST: std::cell::RefCell<Option<(String, regex::Regex)>> = const { std::cell::RefCell::new(None) };
    }
    LAST.with(|last| {
        if let Some((key, re)) = last.borrow().as_ref() {
            if key == pattern {
                return Ok(re.clone());
            }
        }
        let re = regex::Regex::new(pattern)?;
        *last.borrow_mut() = Some((pattern.to_string(), re.clone()));
        Ok(re)
    })
}

/// Upper bound (1 GiB) on a string length that string-building functions
/// (repeat/lpad/rpad) will attempt to allocate. Beyond this the allocation
/// would panic on capacity overflow and drop the connection; PostgreSQL
/// likewise rejects fields above ~1GB with "requested length too large".
const MAX_STRING_LEN: usize = 1_073_741_824;

/// PostgreSQL float ordering: `NaN == NaN`, `NaN > +Inf > finite > -Inf`, and `-0.0 == +0.0`.
#[inline]
pub(crate) fn cmp_pg_f64(a: f64, b: f64) -> std::cmp::Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(std::cmp::Ordering::Equal),
    }
}

/// Expression evaluator
///
/// Evaluates expressions in the context of a tuple and schema.
pub struct Evaluator {
    schema: Arc<Schema>,
    /// Parameter values for parameterized queries ($1, $2, etc.)
    parameters: Vec<Value>,
    /// Trigger row context for NEW and OLD row access (only set during trigger execution)
    /// Uses the TriggerRowContext from triggers module
    trigger_row_context: Option<(super::triggers::TriggerRowContext, Arc<Schema>)>,
    eval_depth: std::sync::atomic::AtomicUsize,
}

impl Evaluator {
    /// Create a new evaluator with the given schema
    pub fn new(schema: Arc<Schema>) -> Self {
        Self {
            schema,
            parameters: Vec::new(),
            trigger_row_context: None,
            eval_depth: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Create a new evaluator with schema and parameters
    pub fn with_parameters(schema: Arc<Schema>, parameters: Vec<Value>) -> Self {
        Self {
            schema,
            parameters,
            trigger_row_context: None,
            eval_depth: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Create a new evaluator with trigger row context
    ///
    /// # Arguments
    ///
    /// * `schema` - The schema context for evaluating expressions
    /// * `parameters` - Query parameters
    /// * `trigger_row_context` - The trigger row context with NEW/OLD tuples
    /// * `row_schema` - The schema of the NEW/OLD rows (usually the table schema)
    pub fn with_trigger_row_context(
        schema: Arc<Schema>,
        parameters: Vec<Value>,
        trigger_row_context: super::triggers::TriggerRowContext,
        row_schema: Arc<Schema>,
    ) -> Self {
        Self {
            schema,
            parameters,
            trigger_row_context: Some((trigger_row_context, row_schema)),
            eval_depth: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Get the schema
    pub fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// Bind column references in `expr` to positional indices against this
    /// evaluator's schema (R3.5 item 1).
    ///
    /// Today the evaluator resolves every `LogicalExpr::Column` by a *per-row
    /// linear string scan* of the schema (`get_qualified_column_index`). A
    /// 3-column predicate over 1M rows is ~3M string scans. Calling `bind`
    /// once at physical-operator construction rewrites each resolvable
    /// `Column` into a `BoundColumn { index }`, which evaluates as a direct
    /// `tuple.get(index)`.
    ///
    /// Semantics are preserved exactly: resolution uses the *same* schema and
    /// the *same* lookup the per-row path would use, and columns that do not
    /// resolve at bind time are left untouched so the per-row error path (and
    /// its message) is unchanged. Sub-plans (scalar/IN/EXISTS subqueries) and
    /// operator-managed nodes (aggregate/window functions) are not descended
    /// into — their column references resolve against different schemas or
    /// are handled by dedicated operators.
    pub fn bind(&self, expr: LogicalExpr) -> LogicalExpr {
        bind_expr_columns(expr, &self.schema)
    }
}

/// Normalize a scalar function name into the evaluator's dispatch form:
/// lowercase, with any `pg_catalog.` prefix stripped (R3.5 item 3). The
/// per-row dispatch performs exactly this transformation; doing it once at
/// bind time lets the hot path skip the `to_lowercase()` allocation.
fn normalize_function_name(fun: String) -> String {
    if !fun.is_ascii() || fun.bytes().any(|b| b.is_ascii_uppercase()) {
        let lowered = fun.to_lowercase();
        match lowered.strip_prefix("pg_catalog.") {
            Some(stripped) => stripped.to_string(),
            None => lowered,
        }
    } else {
        match fun.strip_prefix("pg_catalog.") {
            Some(stripped) => stripped.to_string(),
            None => fun,
        }
    }
}

/// Recursively rewrite resolvable `Column` nodes into `BoundColumn` nodes.
/// See [`Evaluator::bind`] for the contract.
pub fn bind_expr_columns(expr: LogicalExpr, schema: &Schema) -> LogicalExpr {
    rewrite_leaves(
        expr,
        &mut |table, name| match schema.get_qualified_column_index(table.as_deref(), &name) {
            Some(index) => LogicalExpr::BoundColumn { index, table, name },
            // Unresolvable here — keep the by-name node so per-row behavior
            // (including the error message) is byte-identical.
            None => LogicalExpr::Column { table, name },
        },
        // R3.5 item 3: normalize the function name ONCE at bind time
        // (lowercase + `pg_catalog.` prefix strip) so the per-row dispatch in
        // `evaluate_scalar_function` takes its allocation-free fast path.
        &mut |fun| normalize_function_name(fun),
    )
}

/// Rewrite every `LogicalExpr::Column { table, name }` of `expr` through `f`,
/// leaving everything else (including scalar-function names) untouched.
///
/// The ONE expression walker shared by the evaluator's own binder
/// ([`bind_expr_columns`]) and the RETURNING binder
/// (`sql::returning::ReturningProjection::bind`), so both descend into exactly
/// the same node set: sub-plans (scalar/IN/EXISTS subqueries) and
/// operator-managed nodes (aggregate/window functions) are NOT descended into
/// — their column references resolve against different schemas.
pub fn map_column_refs(expr: LogicalExpr, f: &mut dyn FnMut(Option<String>, String) -> LogicalExpr) -> LogicalExpr {
    rewrite_leaves(expr, f, &mut |fun| fun)
}

/// The walker behind [`bind_expr_columns`] and [`map_column_refs`]:
/// `on_column` rewrites each `Column` node, `on_function` each scalar-function
/// name, children first.
fn rewrite_leaves(
    expr: LogicalExpr,
    on_column: &mut dyn FnMut(Option<String>, String) -> LogicalExpr,
    on_function: &mut dyn FnMut(String) -> String,
) -> LogicalExpr {
    enum Step {
        Visit(LogicalExpr),
        BuildBinary(super::BinaryOperator),
        BuildUnary(super::UnaryOperator),
        BuildIsNull(bool),
        BuildBetween(bool),
        BuildInList { len: usize, negated: bool },
        BuildInSet { values: std::collections::HashSet<Value>, negated: bool },
        BuildCase { has_expr: bool, when_len: usize, has_else: bool },
        BuildCast(DataType),
        BuildScalarFunction { fun: String, len: usize },
        BuildArraySubscript,
        BuildTuple(usize),
    }

    let mut work = vec![Step::Visit(expr)];
    let mut out: Vec<LogicalExpr> = Vec::new();

    while let Some(step) = work.pop() {
        match step {
            Step::Visit(node) => match node {
                LogicalExpr::Column { table, name } => out.push(on_column(table, name)),
                LogicalExpr::BinaryExpr { left, op, right } => {
                    work.push(Step::BuildBinary(op));
                    work.push(Step::Visit(*right));
                    work.push(Step::Visit(*left));
                }
                LogicalExpr::UnaryExpr { op, expr } => {
                    work.push(Step::BuildUnary(op));
                    work.push(Step::Visit(*expr));
                }
                LogicalExpr::IsNull { expr, is_null } => {
                    work.push(Step::BuildIsNull(is_null));
                    work.push(Step::Visit(*expr));
                }
                LogicalExpr::Between {
                    expr,
                    low,
                    high,
                    negated,
                } => {
                    work.push(Step::BuildBetween(negated));
                    work.push(Step::Visit(*high));
                    work.push(Step::Visit(*low));
                    work.push(Step::Visit(*expr));
                }
                LogicalExpr::InList { expr, list, negated } => {
                    let len = list.len();
                    work.push(Step::BuildInList { len, negated });
                    for item in list.into_iter().rev() {
                        work.push(Step::Visit(item));
                    }
                    work.push(Step::Visit(*expr));
                }
                LogicalExpr::InSet { expr, values, negated } => {
                    work.push(Step::BuildInSet { values, negated });
                    work.push(Step::Visit(*expr));
                }
                LogicalExpr::Case {
                    expr,
                    when_then,
                    else_result,
                } => {
                    let has_expr = expr.is_some();
                    let when_len = when_then.len();
                    let has_else = else_result.is_some();
                    work.push(Step::BuildCase {
                        has_expr,
                        when_len,
                        has_else,
                    });
                    if let Some(el) = else_result {
                        work.push(Step::Visit(*el));
                    }
                    for (w, t) in when_then.into_iter().rev() {
                        work.push(Step::Visit(t));
                        work.push(Step::Visit(w));
                    }
                    if let Some(e) = expr {
                        work.push(Step::Visit(*e));
                    }
                }
                LogicalExpr::Cast { expr, data_type } => {
                    work.push(Step::BuildCast(data_type));
                    work.push(Step::Visit(*expr));
                }
                LogicalExpr::ScalarFunction { fun, args } => {
                    let len = args.len();
                    let fun = on_function(fun);
                    work.push(Step::BuildScalarFunction { fun, len });
                    for a in args.into_iter().rev() {
                        work.push(Step::Visit(a));
                    }
                }
                LogicalExpr::ArraySubscript { array, index } => {
                    work.push(Step::BuildArraySubscript);
                    work.push(Step::Visit(*index));
                    work.push(Step::Visit(*array));
                }
                LogicalExpr::Tuple { items } => {
                    let len = items.len();
                    work.push(Step::BuildTuple(len));
                    for item in items.into_iter().rev() {
                        work.push(Step::Visit(item));
                    }
                }
                other => out.push(other),
            },
            Step::BuildBinary(op) => {
                if let (Some(right), Some(left)) = (out.pop(), out.pop()) {
                    out.push(LogicalExpr::BinaryExpr {
                        left: Box::new(left),
                        op,
                        right: Box::new(right),
                    });
                }
            }
            Step::BuildUnary(op) => {
                if let Some(expr) = out.pop() {
                    out.push(LogicalExpr::UnaryExpr {
                        op,
                        expr: Box::new(expr),
                    });
                }
            }
            Step::BuildIsNull(is_null) => {
                if let Some(expr) = out.pop() {
                    out.push(LogicalExpr::IsNull {
                        expr: Box::new(expr),
                        is_null,
                    });
                }
            }
            Step::BuildBetween(negated) => {
                if let (Some(high), Some(low), Some(expr)) = (out.pop(), out.pop(), out.pop()) {
                    out.push(LogicalExpr::Between {
                        expr: Box::new(expr),
                        low: Box::new(low),
                        high: Box::new(high),
                        negated,
                    });
                }
            }
            Step::BuildInList { len, negated } => {
                let start = out.len().saturating_sub(len);
                let list = out.split_off(start);
                if let Some(expr) = out.pop() {
                    out.push(LogicalExpr::InList {
                        expr: Box::new(expr),
                        list,
                        negated,
                    });
                }
            }
            Step::BuildInSet { values, negated } => {
                if let Some(expr) = out.pop() {
                    out.push(LogicalExpr::InSet {
                        expr: Box::new(expr),
                        values,
                        negated,
                    });
                }
            }
            Step::BuildCase {
                has_expr,
                when_len,
                has_else,
            } => {
                let else_result = if has_else { out.pop().map(Box::new) } else { None };
                let pairs_start = out.len().saturating_sub(when_len * 2);
                let flat = out.split_off(pairs_start);
                let mut when_then = Vec::with_capacity(when_len);
                let mut iter = flat.into_iter();
                while let (Some(w), Some(t)) = (iter.next(), iter.next()) {
                    when_then.push((w, t));
                }
                let expr = if has_expr { out.pop().map(Box::new) } else { None };
                out.push(LogicalExpr::Case {
                    expr,
                    when_then,
                    else_result,
                });
            }
            Step::BuildCast(data_type) => {
                if let Some(expr) = out.pop() {
                    out.push(LogicalExpr::Cast {
                        expr: Box::new(expr),
                        data_type,
                    });
                }
            }
            Step::BuildScalarFunction { fun, len } => {
                let start = out.len().saturating_sub(len);
                let args = out.split_off(start);
                out.push(LogicalExpr::ScalarFunction { fun, args });
            }
            Step::BuildArraySubscript => {
                if let (Some(index), Some(array)) = (out.pop(), out.pop()) {
                    out.push(LogicalExpr::ArraySubscript {
                        array: Box::new(array),
                        index: Box::new(index),
                    });
                }
            }
            Step::BuildTuple(len) => {
                let start = out.len().saturating_sub(len);
                let items = out.split_off(start);
                out.push(LogicalExpr::Tuple { items });
            }
        }
    }
    out.pop().unwrap_or(LogicalExpr::Wildcard)
}

/// Parse the TEXT form of a timestamp literal into the engine's UTC
/// `DateTime`, for the `TIMESTAMP` and `TIMESTAMPTZ` cast arms.
///
/// Accepted spellings: RFC 3339 (`2026-01-02T03:04:05Z`, `…+02:00`),
/// PostgreSQL's space-separated form with an offset
/// (`2026-06-28 05:52:42.692688+00`, `… +02`), the offset-less forms
/// (`2026-01-02 03:04:05[.ffffff]`) and a bare date (midnight).
///
/// `honour_offset` is the ONE difference between the two targets (GH#23):
///
/// * `true` — the `timestamptz` cast: an offset-bearing literal denotes an
///   INSTANT and is converted to UTC (`'2026-01-01 10:00+02'` → 08:00 UTC),
///   exactly as PostgreSQL does. A literal WITHOUT an offset is interpreted
///   as UTC. PostgreSQL would apply the session `TimeZone`; this engine has
///   no per-session zone (every connection is pinned `TimeZone=UTC`, and the
///   wire renders every `timestamptz` as `…+00`), so UTC is the fixed,
///   honest rule — the instant read back is the instant written.
/// * `false` — the `timestamp` cast: the offset is ACCEPTED and DROPPED,
///   keeping the written wall-clock — matching PostgreSQL `::timestamp` and
///   the bulk-COPY path (a2h BUG C: COPY tolerated the offset while the
///   cast rejected the identical value with "trailing input"). Every
///   offset-bearing form drops the zone uniformly (rfc3339 must NOT
///   UTC-convert here, or `+05:30` would shift while `-08` would not).
fn scale_numeric_decimal(d: Decimal, precision: i32, round: bool) -> Decimal {
    if precision >= 0 {
        let p = (precision as u32).min(28);
        let mut res = if round {
            d.round_dp_with_strategy(p, rust_decimal::RoundingStrategy::MidpointAwayFromZero)
        } else {
            d.trunc_with_scale(p)
        };
        if p > 0 && res.scale() < p {
            let diff = p - res.scale();
            if let Some(factor) = 10_i128.checked_pow(diff) {
                if let Some(m) = res.mantissa().checked_mul(factor) {
                    if let Ok(scaled) = Decimal::try_from_i128_with_scale(m, p) {
                        res = scaled;
                    }
                }
            }
        }
        res
    } else {
        let shift = ((-precision) as u32).min(28);
        if let Some(pow_int) = 10_i128.checked_pow(shift) {
            let pow = Decimal::from_i128_with_scale(pow_int, 0);
            if !pow.is_zero() {
                let q = d / pow;
                let whole = if round {
                    q.round_dp_with_strategy(0, rust_decimal::RoundingStrategy::MidpointAwayFromZero)
                } else {
                    q.trunc()
                };
                return (whole * pow).normalize();
            }
        }
        Decimal::ZERO
    }
}

fn contains_ascii_tag(haystack: &str, tag: &[u8]) -> bool {
    haystack
        .as_bytes()
        .windows(tag.len())
        .any(|w| w.eq_ignore_ascii_case(tag))
}

fn session_prefers_dmy() -> bool {
    let Some(scoped) = crate::session_scoped_state_tls() else {
        return false;
    };
    if let Some(wf) = scoped.wire_format_if_nondefault() {
        if contains_ascii_tag(&wf.datestyle, b"DMY") {
            return true;
        }
        if contains_ascii_tag(&wf.datestyle, b"MDY") {
            return false;
        }
    }
    if let Some(crate::sql::settings::SettingValue::String(ds)) = scoped.guc("datestyle") {
        if contains_ascii_tag(&ds, b"DMY") {
            return true;
        }
    }
    false
}

fn ordered_non_iso_date_formats() -> &'static [&'static str] {
    if session_prefers_dmy() {
        &["%d-%m-%Y", "%d/%m/%Y", "%d.%m.%Y", "%m-%d-%Y", "%m/%d/%Y"]
    } else {
        &["%m-%d-%Y", "%m/%d/%Y", "%d-%m-%Y", "%d/%m/%Y", "%d.%m.%Y"]
    }
}

fn parse_non_iso_date_fallback(trimmed: &str) -> Option<chrono::NaiveDate> {
    for fmt in ordered_non_iso_date_formats() {
        if let Ok(d) = chrono::NaiveDate::parse_from_str(trimmed, fmt) {
            return Some(d);
        }
    }
    None
}

fn parse_non_iso_timestamp_fallback(trimmed: &str, honour_offset: bool) -> Option<chrono::DateTime<Utc>> {
    for df in ordered_non_iso_date_formats() {
        for tz_tail in ["%H:%M:%S%.f%#z", "%H:%M:%S%#z"] {
            let fmt = format!("{df} {tz_tail}");
            if let Ok(dt) = chrono::DateTime::parse_from_str(trimmed, &fmt) {
                return Some(if honour_offset {
                    dt.with_timezone(&Utc)
                } else {
                    chrono::DateTime::from_naive_utc_and_offset(dt.naive_local(), Utc)
                });
            }
        }
        for naive_tail in ["%H:%M:%S%.f", "%H:%M:%S", "%H:%M"] {
            let fmt = format!("{df} {naive_tail}");
            if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(trimmed, &fmt) {
                return Some(chrono::DateTime::from_naive_utc_and_offset(ndt, Utc));
            }
        }
        if let Ok(date) = chrono::NaiveDate::parse_from_str(trimmed, df) {
            if let Some(ndt) = date.and_hms_opt(0, 0, 0) {
                return Some(chrono::DateTime::from_naive_utc_and_offset(ndt, Utc));
            }
        }
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(trimmed, "%Y/%m/%d") {
        if let Some(ndt) = date.and_hms_opt(0, 0, 0) {
            return Some(chrono::DateTime::from_naive_utc_and_offset(ndt, Utc));
        }
    }
    None
}

fn parse_pg_date_literal(s: &str) -> Result<chrono::NaiveDate> {
    let trimmed = s.trim();
    if trimmed.eq_ignore_ascii_case("today") || trimmed.eq_ignore_ascii_case("now") {
        return Ok(Utc::now().date_naive());
    }
    if trimmed.eq_ignore_ascii_case("tomorrow") {
        return Ok((Utc::now() + chrono::Duration::days(1)).date_naive());
    }
    if trimmed.eq_ignore_ascii_case("yesterday") {
        return Ok((Utc::now() - chrono::Duration::days(1)).date_naive());
    }
    if trimmed.eq_ignore_ascii_case("epoch") {
        return Ok(chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap_or(chrono::NaiveDate::MIN));
    }
    if trimmed.eq_ignore_ascii_case("infinity") || trimmed.eq_ignore_ascii_case("+infinity") {
        return Ok(chrono::NaiveDate::MAX);
    }
    if trimmed.eq_ignore_ascii_case("-infinity") {
        return Ok(chrono::NaiveDate::MIN);
    }
    chrono::NaiveDate::parse_from_str(trimmed, "%Y-%m-%d")
        .or_else(|_| chrono::NaiveDate::parse_from_str(trimmed, "%Y/%m/%d"))
        .or_else(|e| parse_non_iso_date_fallback(trimmed).ok_or(e))
        .or_else(|_| parse_timestamp_literal(trimmed, false).map(|dt| dt.date_naive()))
        .map_err(|e| Error::sql_state("22007", format!("Cannot cast '{}' to DATE: {}", s, e)))
}

fn parse_pg_time_literal(s: &str) -> Result<chrono::NaiveTime> {
    let trimmed = s.trim();
    if trimmed.eq_ignore_ascii_case("allballs") {
        return chrono::NaiveTime::from_hms_opt(0, 0, 0)
            .ok_or_else(|| Error::sql_state("22007", "Invalid time allballs"));
    }
    if trimmed.eq_ignore_ascii_case("now") {
        return Ok(Utc::now().time());
    }
    chrono::NaiveTime::parse_from_str(trimmed, "%H:%M:%S")
        .or_else(|_| chrono::NaiveTime::parse_from_str(trimmed, "%H:%M:%S%.f"))
        .or_else(|_| chrono::NaiveTime::parse_from_str(trimmed, "%H:%M"))
        .map_err(|e| Error::sql_state("22007", format!("Cannot cast '{}' to TIME: {}", s, e)))
}

fn parse_timestamp_literal(
    s: &str,
    honour_offset: bool,
) -> std::result::Result<chrono::DateTime<Utc>, chrono::ParseError> {
    let trimmed = s.trim();
    if trimmed.eq_ignore_ascii_case("now") {
        return Ok(Utc::now());
    }
    if trimmed.eq_ignore_ascii_case("today") {
        if let Some(ndt) = Utc::now().date_naive().and_hms_opt(0, 0, 0) {
            return Ok(chrono::DateTime::from_naive_utc_and_offset(ndt, Utc));
        }
    }
    if trimmed.eq_ignore_ascii_case("tomorrow") {
        if let Some(ndt) = (Utc::now().date_naive() + chrono::Duration::days(1)).and_hms_opt(0, 0, 0) {
            return Ok(chrono::DateTime::from_naive_utc_and_offset(ndt, Utc));
        }
    }
    if trimmed.eq_ignore_ascii_case("yesterday") {
        if let Some(ndt) = (Utc::now().date_naive() - chrono::Duration::days(1)).and_hms_opt(0, 0, 0) {
            return Ok(chrono::DateTime::from_naive_utc_and_offset(ndt, Utc));
        }
    }
    if trimmed.eq_ignore_ascii_case("epoch") {
        return Ok(chrono::DateTime::<Utc>::UNIX_EPOCH);
    }
    if trimmed.eq_ignore_ascii_case("infinity") || trimmed.eq_ignore_ascii_case("+infinity") {
        return Ok(chrono::DateTime::<Utc>::MAX_UTC);
    }
    if trimmed.eq_ignore_ascii_case("-infinity") {
        return Ok(chrono::DateTime::<Utc>::MIN_UTC);
    }
    chrono::DateTime::parse_from_rfc3339(trimmed)
        .or_else(|_| chrono::DateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S%.f%#z"))
        .or_else(|_| chrono::DateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S%#z"))
        .map(|dt| {
            if honour_offset {
                // The instant the literal denotes.
                dt.with_timezone(&Utc)
            } else {
                // Drop the zone, keep the written wall-clock.
                chrono::DateTime::from_naive_utc_and_offset(dt.naive_local(), Utc)
            }
        })
        .or_else(|_| {
            chrono::NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S")
                .map(|ndt| chrono::DateTime::from_naive_utc_and_offset(ndt, Utc))
        })
        .or_else(|_| {
            chrono::NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S%.f")
                .map(|ndt| chrono::DateTime::from_naive_utc_and_offset(ndt, Utc))
        })
        .or_else(|_| {
            chrono::NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M")
                .map(|ndt| chrono::DateTime::from_naive_utc_and_offset(ndt, Utc))
        })
        .or_else(|e| {
            // Date-only format: treat as midnight UTC
            if let Ok(date) = chrono::NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
                if let Some(ndt) = date.and_hms_opt(0, 0, 0) {
                    return Ok(chrono::DateTime::from_naive_utc_and_offset(ndt, Utc));
                }
            }
            if let Some(dt) = parse_non_iso_timestamp_fallback(trimmed, honour_offset) {
                return Ok(dt);
            }
            Err(e)
        })
}

impl Evaluator {
    /// Evaluate an expression against a tuple
    pub fn evaluate(&self, expr: &LogicalExpr, tuple: &Tuple) -> Result<Value> {
        if !matches!(
            expr,
            LogicalExpr::BoundColumn { .. }
                | LogicalExpr::Column { .. }
                | LogicalExpr::Literal(_)
                | LogicalExpr::Parameter { .. }
        ) {
            crate::stack_guard::check()?;
        }
        struct EvalDepthGuard<'a>(&'a std::sync::atomic::AtomicUsize);
        impl Drop for EvalDepthGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let depth = self.eval_depth.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        let _depth_guard = EvalDepthGuard(&self.eval_depth);
        if depth > super::parser::MAX_EXPR_DEPTH + 16 {
            return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
        }
        match expr {
            LogicalExpr::Literal(value) => Ok(value.clone()),

            LogicalExpr::Parameter { index } => {
                // PostgreSQL uses 1-based parameter indices
                if *index == 0 {
                    return Err(Error::query_execution(
                        "Parameter indices must be 1-based (e.g., $1, $2)",
                    ));
                }

                // Convert to 0-based index for Vec
                let zero_based_index = index - 1;

                self.parameters.get(zero_based_index).cloned().ok_or_else(|| {
                    Error::query_execution(format!(
                        "Parameter ${} not provided. Expected {} parameters, got {}",
                        index,
                        index,
                        self.parameters.len()
                    ))
                })
            }

            LogicalExpr::Column { table, name } => {
                // Inside a trigger, `NEW.col` / `OLD.col` qualifiers resolve
                // against the row context rather than the operator tuple. Gated
                // on a live trigger context, so normal queries are unaffected.
                if let Some((ctx, row_schema)) = &self.trigger_row_context {
                    if let Some(t) = table {
                        let qualifier = t.to_ascii_lowercase();
                        if qualifier == "new" || qualifier == "old" {
                            let is_new = qualifier == "new";
                            let row = if is_new {
                                ctx.new_tuple.as_ref()
                            } else {
                                ctx.old_tuple.as_ref()
                            }
                            .ok_or_else(|| {
                                Error::query_execution(format!(
                                    "{} is not available in this trigger",
                                    qualifier.to_uppercase()
                                ))
                            })?;
                            let idx = row_schema.get_column_index(name).ok_or_else(|| {
                                Error::query_execution(format!(
                                    "Column '{}' not found in {} row",
                                    name,
                                    qualifier.to_uppercase()
                                ))
                            })?;
                            return row.get(idx).cloned().ok_or_else(|| {
                                Error::query_execution(format!(
                                    "Column index {} out of bounds in {} row",
                                    idx,
                                    qualifier.to_uppercase()
                                ))
                            });
                        }
                    }
                }

                // Find column index in schema, using table qualifier for disambiguation if provided
                let index = self
                    .schema
                    .get_qualified_column_index(table.as_deref(), name)
                    .ok_or_else(|| {
                        Error::query_execution(format!(
                            "Column '{}' not found in schema",
                            if let Some(t) = table {
                                format!("{}.{}", t, name)
                            } else {
                                name.clone()
                            }
                        ))
                    })?;

                // Get value from tuple
                tuple
                    .get(index)
                    .cloned()
                    .ok_or_else(|| Error::query_execution(format!("Column index {} out of bounds in tuple", index)))
            }

            LogicalExpr::BoundColumn { index, .. } => {
                // Pre-resolved column reference (see Evaluator::bind): the
                // schema lookup already happened once at operator construction.
                tuple
                    .get(*index)
                    .cloned()
                    .ok_or_else(|| Error::query_execution(format!("Column index {} out of bounds in tuple", index)))
            }

            LogicalExpr::BinaryExpr { left, op, right } => {
                // AND/OR require short-circuit evaluation with SQL three-valued logic.
                // We must not evaluate the right side if the left side already
                // determines the result (e.g., `val IS NOT NULL AND val != 10`
                // must skip `val != 10` when `val IS NOT NULL` is false).
                match op {
                    super::BinaryOperator::And => {
                        return self.evaluate_and_short_circuit(left, right, tuple);
                    }
                    super::BinaryOperator::Or => {
                        return self.evaluate_or_short_circuit(left, right, tuple);
                    }
                    _ => {}
                }
                // Row-constructor comparison: `(a, b) <op> (c, d)` evaluates
                // each side element-wise and compares lexicographically.
                // Used for keyset pagination `WHERE (col, id) < ($1, $2)`.
                if let (LogicalExpr::Tuple { items: l_items }, LogicalExpr::Tuple { items: r_items }) =
                    (left.as_ref(), right.as_ref())
                {
                    return self.evaluate_tuple_compare(l_items, op, r_items, tuple);
                }
                let explicit_collation = if matches!(
                    op,
                    super::BinaryOperator::Eq
                        | super::BinaryOperator::NotEq
                        | super::BinaryOperator::Lt
                        | super::BinaryOperator::LtEq
                        | super::BinaryOperator::Gt
                        | super::BinaryOperator::GtEq
                ) {
                    crate::sql::collation::resolve_binary_expr_collation(
                        crate::sql::collation::extract_explicit_collation(left),
                        crate::sql::collation::extract_explicit_collation(right),
                    )?
                } else {
                    None
                };
                let left_val = self.evaluate(left, tuple)?;
                let right_val = self.evaluate(right, tuple)?;
                if let Some(coll_name) = explicit_collation {
                    if matches!(left_val, Value::Null) || matches!(right_val, Value::Null) {
                        let _ = crate::sql::collation::resolve_collation_spec(coll_name)?;
                        return Ok(Value::Null);
                    }
                    if let Some(ord) = crate::sql::collation::compare_values_collated(&left_val, &right_val, coll_name)?
                    {
                        use std::cmp::Ordering;
                        let matched = match op {
                            super::BinaryOperator::Eq => ord == Ordering::Equal,
                            super::BinaryOperator::NotEq => ord != Ordering::Equal,
                            super::BinaryOperator::Lt => ord == Ordering::Less,
                            super::BinaryOperator::LtEq => ord != Ordering::Greater,
                            super::BinaryOperator::Gt => ord == Ordering::Greater,
                            super::BinaryOperator::GtEq => ord != Ordering::Less,
                            _ => false,
                        };
                        return Ok(Value::Boolean(matched));
                    }
                }
                self.evaluate_binary_op(&left_val, op, &right_val)
            }

            LogicalExpr::Tuple { .. } => {
                // Bare tuples only make sense inside row-constructor
                // comparisons, which we intercept in `BinaryExpr` above.
                Err(Error::query_execution(
                    "Row constructor used outside a comparison — expected (a, b) <op> (c, d)",
                ))
            }

            LogicalExpr::UnaryExpr { op, expr } => {
                let val = self.evaluate(expr, tuple)?;
                self.evaluate_unary_op(op, &val)
            }

            LogicalExpr::IsNull { expr, is_null } => {
                let val = self.evaluate(expr, tuple)?;
                let is_actually_null = matches!(val, Value::Null);
                // is_null is true for IS NULL, false for IS NOT NULL
                Ok(Value::Boolean(is_actually_null == *is_null))
            }

            LogicalExpr::ScalarFunction { fun, args } => self.evaluate_scalar_function(fun, args, tuple),

            LogicalExpr::Cast { expr, data_type } => {
                let value = self.evaluate(expr, tuple)?;
                self.cast_value(value, data_type)
            }

            LogicalExpr::Wildcard => {
                // Wildcards should be expanded during planning, not evaluation
                Err(Error::query_execution(
                    "Wildcard expressions should be expanded before evaluation",
                ))
            }

            LogicalExpr::NewRow { column } => {
                // Access NEW row from trigger row context
                let (ctx, row_schema) = self
                    .trigger_row_context
                    .as_ref()
                    .ok_or_else(|| Error::query_execution("NEW is only valid in trigger context"))?;

                let new_tuple = ctx.new_tuple.as_ref().ok_or_else(|| {
                    Error::query_execution("NEW is not available in this trigger (DELETE triggers only have OLD)")
                })?;

                // Find column index in trigger row schema
                let index = row_schema
                    .get_column_index(column)
                    .ok_or_else(|| Error::query_execution(format!("Column '{}' not found in NEW row", column)))?;

                // Get value from NEW tuple
                new_tuple
                    .get(index)
                    .cloned()
                    .ok_or_else(|| Error::query_execution(format!("Column index {} out of bounds in NEW row", index)))
            }

            LogicalExpr::OldRow { column } => {
                // Access OLD row from trigger row context
                let (ctx, row_schema) = self
                    .trigger_row_context
                    .as_ref()
                    .ok_or_else(|| Error::query_execution("OLD is only valid in trigger context"))?;

                let old_tuple = ctx.old_tuple.as_ref().ok_or_else(|| {
                    Error::query_execution("OLD is not available in this trigger (INSERT triggers only have NEW)")
                })?;

                // Find column index in trigger row schema
                let index = row_schema
                    .get_column_index(column)
                    .ok_or_else(|| Error::query_execution(format!("Column '{}' not found in OLD row", column)))?;

                // Get value from OLD tuple
                old_tuple
                    .get(index)
                    .cloned()
                    .ok_or_else(|| Error::query_execution(format!("Column index {} out of bounds in OLD row", index)))
            }

            LogicalExpr::ArraySubscript { array, index } => {
                if matches!(self.static_type_of(array), Some(DataType::Json)) {
                    return Err(Error::sql_state(
                        "42804",
                        "cannot subscript type json because it is not subscriptable",
                    ));
                }
                let array_val = self.evaluate(array, tuple)?;
                let index_val = self.evaluate(index, tuple)?;
                self.evaluate_array_subscript(&array_val, &index_val)
            }

            LogicalExpr::InList { expr, list, negated } => {
                // Nothing to compare with (a subquery that returned no row):
                // `IN` is false and `NOT IN` true for every left value, NULL
                // included.
                if list.is_empty() {
                    return Ok(Value::Boolean(*negated));
                }
                let value = self.evaluate(expr, tuple)?;

                // Check if value is NULL - SQL semantics: NULL IN (...) = NULL
                if matches!(value, Value::Null) {
                    return Ok(Value::Null);
                }

                // Evaluate all list items and check for membership
                let mut found = false;
                let mut has_null = false;

                for item in list {
                    if let LogicalExpr::ScalarFunction { fun, args } = item {
                        if fun == ANY_ARRAY_MARKER_FUNCTION {
                            if args.len() != 1 {
                                return Err(Error::query_execution("ANY array marker expects one argument"));
                            }
                            let array_value = self.evaluate(
                                args.first()
                                    .ok_or_else(|| Error::query_execution("ANY array marker missing argument"))?,
                                tuple,
                            )?;
                            // A bound list parameter for `col = ANY($1)` may
                            // arrive either already decoded as `Value::Array`
                            // or — for text-protocol clients like psycopg —
                            // as the PostgreSQL array *text* literal
                            // `{a,b,c}` in a `Value::String`. Accept both so
                            // the parameter form behaves like an IN-list.
                            // See NANO-DEFICIENCIES A1.
                            let (resolved_array, from_text_array) = match &array_value {
                                Value::Array(values) => (Some(values.clone()), false),
                                Value::String(s) => (Self::parse_pg_text_array(s), true),
                                _ => (None, false),
                            };
                            match resolved_array {
                                Some(values) => {
                                    let left_type = value.data_type();
                                    for item_value in values {
                                        if matches!(item_value, Value::Null) {
                                            has_null = true;
                                            continue;
                                        }
                                        let item_value = if from_text_array
                                            && matches!(item_value, Value::String(_))
                                            && !matches!(value, Value::String(_))
                                        {
                                            self.cast_value(item_value.clone(), &left_type)
                                                .unwrap_or(item_value)
                                        } else {
                                            item_value
                                        };
                                        if self.values_equal(&value, &item_value) {
                                            found = true;
                                            break;
                                        }
                                    }
                                }
                                None => match array_value {
                                    Value::Null => has_null = true,
                                    other => {
                                        return Err(Error::query_execution(format!(
                                            "ANY expects an array expression, got {:?}",
                                            other
                                        )))
                                    }
                                },
                            }
                            if found {
                                break;
                            }
                            continue;
                        }
                    }

                    let item_value = self.evaluate(item, tuple)?;
                    if matches!(item_value, Value::Null) {
                        has_null = true;
                        continue;
                    }
                    if self.values_equal(&value, &item_value) {
                        found = true;
                        break;
                    }
                }

                // SQL semantics for IN with NULLs:
                // - If found, result is true (or false for NOT IN)
                // - If not found and list has NULL, result is NULL
                // - If not found and no NULL, result is false (or true for NOT IN)
                let result = if found {
                    !*negated
                } else if has_null {
                    return Ok(Value::Null);
                } else {
                    *negated
                };

                Ok(Value::Boolean(result))
            }

            LogicalExpr::InSet { expr, values, negated } => {
                if values.is_empty() {
                    return Ok(Value::Boolean(*negated));
                }
                let value = self.evaluate(expr, tuple)?;
                if matches!(value, Value::Null) {
                    return Ok(Value::Null);
                }
                // Use values_equal for cross-type coercion (String("9") matches Int8(9))
                let found = values
                    .iter()
                    .any(|v| !matches!(v, Value::Null) && self.values_equal(&value, v));
                // The rule of the list form above: no match beside a NULL
                // member is unknown, not false. `x NOT IN (…, NULL)` keeps no
                // row, whatever the size of the set.
                if !found && values.contains(&Value::Null) {
                    return Ok(Value::Null);
                }
                Ok(Value::Boolean(if *negated { !found } else { found }))
            }

            LogicalExpr::InSubquery { .. } => {
                // Subquery evaluation requires executor context
                // This should be handled at the executor level, not evaluator
                Err(Error::query_execution(
                    "IN subquery evaluation requires executor context. Use executor for subquery evaluation.",
                ))
            }

            LogicalExpr::DefaultValue => {
                // `DEFAULT` keyword appearing outside an INSERT VALUES
                // list — there's no target column to resolve against.
                Err(Error::query_execution(
                    "DEFAULT keyword is only valid inside INSERT … VALUES (…)",
                ))
            }

            LogicalExpr::ScalarSubquery { .. } => {
                // Scalar subquery must be materialised before evaluation.
                // Uncorrelated ones are materialised by
                // `Executor::materialize_subqueries`; correlated ones
                // by the caller (see the UPDATE path).
                Err(Error::query_execution(
                    "Scalar subquery reached the evaluator without materialisation. \
                     Correlated subqueries are only supported in UPDATE SET at the moment; \
                     rewrite other uses as UPDATE … FROM joins or plain SELECT expressions.",
                ))
            }

            LogicalExpr::Exists { .. } => {
                // EXISTS evaluation requires executor context
                // This should be handled at the executor level, not evaluator
                Err(Error::query_execution(
                    "EXISTS subquery evaluation requires executor context. Use executor for subquery evaluation.",
                ))
            }

            LogicalExpr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let value = self.evaluate(expr, tuple)?;
                let low_value = self.evaluate(low, tuple)?;
                let high_value = self.evaluate(high, tuple)?;

                // NULL handling: if any value is NULL, result is NULL
                if matches!(value, Value::Null) || matches!(low_value, Value::Null) || matches!(high_value, Value::Null)
                {
                    return Ok(Value::Null);
                }

                // value BETWEEN low AND high is equivalent to: value >= low AND value <= high
                let gte_low = Self::compare_values(&value, &low_value, |ord| ord != std::cmp::Ordering::Less)?;
                let lte_high = Self::compare_values(&value, &high_value, |ord| ord != std::cmp::Ordering::Greater)?;

                // Both comparisons must be true for value to be in range
                let in_range = matches!(gte_low, Value::Boolean(true)) && matches!(lte_high, Value::Boolean(true));
                let result = if *negated { !in_range } else { in_range };

                Ok(Value::Boolean(result))
            }

            LogicalExpr::Case {
                expr: operand,
                when_then,
                else_result,
            } => {
                // If there's an operand, we're doing: CASE operand WHEN val THEN result...
                // Otherwise, we're doing: CASE WHEN condition THEN result...
                if let Some(op) = operand {
                    let op_value = self.evaluate(op, tuple)?;

                    for (when_expr, then_expr) in when_then {
                        let when_value = self.evaluate(when_expr, tuple)?;
                        if self.values_equal(&op_value, &when_value) {
                            return self.evaluate(then_expr, tuple);
                        }
                    }
                } else {
                    // Searched CASE: CASE WHEN condition THEN result...
                    for (when_expr, then_expr) in when_then {
                        let condition = self.evaluate(when_expr, tuple)?;
                        if matches!(condition, Value::Boolean(true)) {
                            return self.evaluate(then_expr, tuple);
                        }
                    }
                }

                // No condition matched, return ELSE result or NULL
                if let Some(else_expr) = else_result {
                    self.evaluate(else_expr, tuple)
                } else {
                    Ok(Value::Null)
                }
            }

            LogicalExpr::WindowFunction { .. } => {
                // Window functions cannot be evaluated row-by-row
                // They need access to all rows in a partition and are handled
                // by the WindowOperator in the executor
                Err(Error::query_execution(
                    "Window functions must be evaluated by WindowOperator, not row-by-row",
                ))
            }

            _ => Err(Error::query_execution(format!(
                "Expression not yet implemented: {:?}",
                expr
            ))),
        }
    }

    /// The SQL session identity (HDB-009): the login name this connection
    /// authenticated with — the PG-wire startup `user` AFTER authentication,
    /// the MySQL handshake user, or the name handed to
    /// `EmbeddedDatabase::create_session` — installed for the duration of the
    /// statement by the engine's session entry points and read here through
    /// `crate::session_login_user_tls`, because this evaluator has no session
    /// handle of its own.
    ///
    /// Falls back to `heliosdb`, the documented service user, for a caller with
    /// no session identity at all: the embedded `query()` / `execute()` funnels,
    /// the REPL and every engine-internal evaluation.
    ///
    /// After `SET ROLE` / `SET SESSION AUTHORIZATION` the answer is the role the
    /// session switched to: the role its statements are checked as
    /// (`crate::privileges::access`).
    fn session_identity() -> String {
        crate::privileges::access::current_user_name()
    }

    /// Evaluate a scalar function
    fn evaluate_scalar_function(&self, fun: &str, args: &[LogicalExpr], tuple: &Tuple) -> Result<Value> {
        if fun == QUANTIFIED_MARKER_FUNCTION {
            return super::quantified::evaluate_quantified_call(self, args, tuple);
        }
        {
            let lowered: String;
            let bare = if !fun.is_ascii() || fun.bytes().any(|b| b.is_ascii_uppercase()) {
                lowered = fun.to_lowercase();
                lowered.as_str()
            } else {
                fun
            };
            let bare = bare.strip_prefix("pg_catalog.").unwrap_or(bare);
            if bare == "hdb_wait_for_position" {
                return crate::shard::identity::eval_wait_for_position(self, args, tuple);
            }
            if bare == "hdb_shard_visible" {
                return crate::shard::plan::eval_shard_visible(self, args, tuple);
            }
            if bare == "hdb_table_digest" {
                return crate::shard::reference::eval_table_digest(self, args, tuple);
            }
            if bare == "hdb_reference_expect" {
                return crate::shard::reference::eval_reference_expect(self, args, tuple);
            }
            if let Some(res) = crate::shard::hash::evaluate_function(self, bare, args, tuple) {
                return res;
            }
        }

        // Evaluate all arguments
        let arg_values: Result<Vec<Value>> = args.iter().map(|arg| self.evaluate(arg, tuple)).collect();
        let arg_values = arg_values?;

        // KanttBan #23 (v3.31.1 phase 1): drizzle-kit / psql /
        // pgAdmin call several pg_catalog helpers both with and
        // without the `pg_catalog.` prefix. Strip it so the dispatch
        // arms only need to list the bare name.
        //
        // R3.5 item 3: when the name is already in dispatch form (ASCII with
        // no uppercase — guaranteed after `Evaluator::bind` normalization),
        // skip the per-row `to_lowercase()` String allocation entirely.
        let fun_lowered: String;
        let fun_dispatch: &str = if !fun.is_ascii() || fun.bytes().any(|b| b.is_ascii_uppercase()) {
            fun_lowered = fun.to_lowercase();
            &fun_lowered
        } else {
            fun
        };
        let fun_dispatch = fun_dispatch.strip_prefix("pg_catalog.").unwrap_or(fun_dispatch);
        if crate::privileges::functions::is_access_function(fun_dispatch) {
            return crate::privileges::functions::evaluate(fun_dispatch, &arg_values);
        }
        if crate::session::functions::is_session_function(fun_dispatch) {
            return crate::session::functions::evaluate(fun_dispatch, &arg_values);
        }
        match fun_dispatch {
            // JSONB extraction functions
            "jsonb_extract_path" | "json_extract_path" => self.jsonb_extract_path(&arg_values),
            "jsonb_extract_path_text" | "json_extract_path_text" => self.jsonb_extract_path_text(&arg_values),
            // SQLite-compatible `json_extract(doc, '$.a.b[0]')`
            "json_extract" => sqlite_json_extract(&arg_values),

            // JSONB array functions
            "jsonb_array_elements" => self.jsonb_array_elements(&arg_values),
            "jsonb_array_elements_text" => self.jsonb_array_elements_text(&arg_values),

            // JSONB object functions
            "jsonb_object_keys" => self.jsonb_object_keys(&arg_values),

            // JSONB aggregation
            "jsonb_array_length" => self.jsonb_array_length(&arg_values),

            // JSONB type check
            "jsonb_typeof" => self.jsonb_typeof(&arg_values),

            // JSON validity predicate — the lowering target for `<expr> IS
            // [NOT] JSON` (BUG H), also directly callable.
            "json_valid" | "jsonb_valid" => self.func_json_valid(&arg_values),
            "__pg_internal_char" => {
                let Some(arg) = arg_values.first() else {
                    return Ok(Value::Null);
                };
                match arg {
                    Value::Null => Ok(Value::Null),
                    Value::Int2(n) => Ok(Value::String(
                        u8::try_from(*n)
                            .ok()
                            .filter(|&b| b > 0)
                            .map(|b| (b as char).to_string())
                            .unwrap_or_default(),
                    )),
                    Value::Int4(n) => Ok(Value::String(
                        u8::try_from(*n)
                            .ok()
                            .filter(|&b| b > 0)
                            .map(|b| (b as char).to_string())
                            .unwrap_or_default(),
                    )),
                    Value::Int8(n) => Ok(Value::String(
                        u8::try_from(*n)
                            .ok()
                            .filter(|&b| b > 0)
                            .map(|b| (b as char).to_string())
                            .unwrap_or_default(),
                    )),
                    Value::Boolean(true) => Ok(Value::String("t".to_string())),
                    Value::Boolean(false) => Ok(Value::String("f".to_string())),
                    other => {
                        let s = Self::cast_text_repr(other.clone());
                        Ok(Value::String(
                            s.chars().next().map(|c| c.to_string()).unwrap_or_default(),
                        ))
                    }
                }
            }
            "__pg_collate" => arg_values
                .first()
                .cloned()
                .ok_or_else(|| Error::query_execution("__pg_collate requires an expression")),
            "__pg_is_json" => crate::sql::pg_eval_helpers::eval_pg_is_json(&arg_values),
            "__pg_overlay" => crate::sql::pg_eval_helpers::eval_pg_overlay(&arg_values),
            "__pg_op" => crate::sql::pg_eval_helpers::eval_pg_custom_op(&arg_values),
            "__mysql_div" => self.eval_mysql_div(&arg_values),
            "__mysql_int_div" => self.eval_mysql_int_div(&arg_values),
            "__hdb_array" => Ok(Value::Array(arg_values)),
            "__pg_unary_op" => crate::sql::pg_eval_helpers::eval_pg_unary_op(&arg_values),
            "__pg_at_time_zone" => {
                let ts_static_type = args.first().and_then(|e| self.static_type_of(e));
                crate::sql::pg_eval_helpers::eval_pg_at_time_zone(ts_static_type.as_ref(), &arg_values)
            }
            "__pg_domain_enforce" => crate::sql::pg_ddl_exec::eval_pg_domain_enforce(&arg_values),
            "__pg_row" => Ok(crate::sql::functions::format_composite_row(
                &arg_values,
                arg_values.len(),
            )),
            "__pg_composite_field_idx" => {
                let [row_val, idx_val] = arg_values.as_slice() else {
                    return Ok(Value::Null);
                };
                if matches!(row_val, Value::Null) {
                    return Ok(Value::Null);
                }
                let idx = match idx_val {
                    Value::Int2(n) => usize::try_from(*n).ok(),
                    Value::Int4(n) => usize::try_from(*n).ok(),
                    Value::Int8(n) => usize::try_from(*n).ok(),
                    _ => None,
                };
                let Some(idx) = idx else {
                    return Ok(Value::Null);
                };
                let Value::String(raw) = row_val else {
                    return Ok(Value::Null);
                };
                let fields = crate::sql::functions::parse_composite_row(raw, idx + 1);
                Ok(fields.get(idx).cloned().unwrap_or(Value::Null))
            }
            "__pg_composite_field_name" => {
                let [row_val, name_val] = arg_values.as_slice() else {
                    return Ok(Value::Null);
                };
                let (Value::String(raw), Value::String(field_name)) = (row_val, name_val) else {
                    return Ok(Value::Null);
                };
                if let Some(num) = field_name.strip_prefix('f').and_then(|n| n.parse::<usize>().ok()) {
                    if num > 0 {
                        let fields = crate::sql::functions::parse_composite_row(raw, num);
                        return Ok(fields.get(num - 1).cloned().unwrap_or(Value::Null));
                    }
                }
                Ok(Value::Null)
            }
            "cbrt" => {
                let [arg] = arg_values.as_slice() else {
                    return Err(Error::query_execution("CBRT requires exactly one argument"));
                };
                if matches!(arg, Value::Null) {
                    Ok(Value::Null)
                } else {
                    Ok(Value::Float8(self.value_to_f64(arg)?.cbrt()))
                }
            }

            // JSONB path query (basic support)
            "jsonb_path_query" => self.jsonb_path_query(&arg_values),
            "jsonb_path_query_array" => self.jsonb_path_query_array(&arg_values),
            "jsonb_path_query_first" => self.jsonb_path_query_first(&arg_values),
            "jsonb_path_exists" => self.jsonb_path_exists(&arg_values),
            "jsonb_path_match" => self.jsonb_path_match(&arg_values),

            // JSONB formatting functions
            "jsonb_pretty" => self.jsonb_pretty(&arg_values),
            "jsonb_strip_nulls" => self.jsonb_strip_nulls(&arg_values),

            // JSONB construction functions (Phase 1)
            "jsonb_build_object" | "json_build_object" => self.jsonb_build_object(&arg_values),
            "jsonb_build_array" | "json_build_array" => self.jsonb_build_array(&arg_values),
            "jsonb_set" | "json_set" => self.jsonb_set(&arg_values),
            "jsonb_concat" => self.jsonb_concat(&arg_values),
            "jsonb_delete" => self.jsonb_delete(&arg_values),
            "jsonb_each" | "json_each" => self.jsonb_each(&arg_values),
            "jsonb_each_text" | "json_each_text" => self.jsonb_each_text(&arg_values),

            // Vector distance functions
            "cosine_similarity" => self.vector_cosine_similarity(&arg_values),
            "cosine_distance" => self.vector_cosine_distance(&arg_values),
            "l2_distance" | "euclidean_distance" => self.vector_l2_distance(&arg_values),
            "inner_product" => self.vector_inner_product(&arg_values),
            "code_embed" | "heliosdb_code_embed" => Self::code_embed(&arg_values),
            "embed" => Self::embed_builtin(&arg_values),
            "generate" => Self::generate_builtin(&arg_values),
            "heliosdb_recommend_indexes" => Self::recommend_indexes_json(&arg_values),
            "heliosdb_self_drive_plan" => Self::self_drive_plan_json(&arg_values),

            // Date/Time functions - PostgreSQL, Oracle, SQL Server, MySQL compatible aliases
            "current_timestamp" | "now" | "sysdate" | "getdate" | "systimestamp" | "sysdatetime" | "getutcdate"
            | "utc_timestamp" => {
                // Return current timestamp in UTC
                Ok(Value::Timestamp(Utc::now()))
            }
            "current_date" | "curdate" => {
                // Return current date (without time)
                Ok(Value::Date(Utc::now().date_naive()))
            }
            "current_time" | "curtime" => {
                // Return current time (without date)
                Ok(Value::Time(Utc::now().time()))
            }
            "localtimestamp" | "localtime" => {
                // Return local timestamp (using local timezone, stored as UTC equivalent)
                Ok(Value::Timestamp(Local::now().with_timezone(&Utc)))
            }

            // Multi-tenant context functions
            "current_tenant" | "current_tenant_id" => {
                // Return the current tenant ID from thread-local storage
                if let Some(tenant_id) = get_current_tenant_id() {
                    Ok(Value::String(tenant_id.to_string()))
                } else {
                    // No tenant context set - return NULL (allows queries to run without tenant)
                    Ok(Value::Null)
                }
            }

            "current_user_id" => {
                // Return the current user ID from thread-local storage
                if let Some(user_id) = get_current_user_id() {
                    Ok(Value::String(user_id))
                } else {
                    Ok(Value::Null)
                }
            }

            // NULL handling functions
            "coalesce" => self.func_coalesce(&arg_values),
            "nullif" => self.func_nullif(&arg_values),
            "ifnull" | "nvl" => self.func_coalesce(&arg_values), // Aliases for COALESCE(a, b)

            // Array functions (PostgreSQL compatible)
            "array_length" => self.array_length(&arg_values),
            "array_upper" => self.array_upper(&arg_values),
            "array_lower" => self.array_lower(&arg_values),
            "array_append" => self.array_append(&arg_values),
            "array_prepend" => self.array_prepend(&arg_values),
            "array_cat" => self.array_cat(&arg_values),
            "array_remove" => self.array_remove(&arg_values),
            "array_position" => self.array_position(&arg_values),
            "cardinality" => self.array_cardinality(&arg_values),

            // String functions (with PgScalar range/network overrides)
            "upper" => {
                if matches!(arg_values.first(), Some(Value::PgScalar(_))) {
                    if let Some(v) = crate::pg_scalar::eval_scalar_function("upper", &arg_values)? {
                        return Ok(v);
                    }
                }
                self.func_upper(&arg_values)
            }
            "lower" => {
                if matches!(arg_values.first(), Some(Value::PgScalar(_))) {
                    if let Some(v) = crate::pg_scalar::eval_scalar_function("lower", &arg_values)? {
                        return Ok(v);
                    }
                }
                self.func_lower(&arg_values)
            }
            "length" | "char_length" | "character_length" => self.func_length(&arg_values),
            "substr" | "substring" => self.func_substr(&arg_values),
            "trim" => self.func_trim(&arg_values, None),
            "ltrim" => self.func_trim(&arg_values, Some("left")),
            "rtrim" => self.func_trim(&arg_values, Some("right")),
            "btrim" => self.func_trim(&arg_values, Some("both")),
            "concat" => self.func_concat(&arg_values),
            "concat_ws" => self.func_concat_ws(&arg_values),
            "left" => self.func_left(&arg_values),
            "right" => self.func_right(&arg_values),
            "repeat" => self.func_repeat(&arg_values),
            "replace" => self.func_replace(&arg_values),
            "reverse" => self.func_reverse(&arg_values),
            "position" | "strpos" => self.func_position(&arg_values),
            "split_part" => self.func_split_part(&arg_values),
            "initcap" => self.func_initcap(&arg_values),
            "lpad" => self.func_lpad(&arg_values),
            "rpad" => self.func_rpad(&arg_values),

            // Math functions
            "abs" => self.func_abs(&arg_values),
            "round" => self.func_round(&arg_values),
            "ceil" | "ceiling" => self.func_ceil(&arg_values),
            "floor" => self.func_floor(&arg_values),
            "trunc" | "truncate" => {
                if matches!(arg_values.first(), Some(Value::PgScalar(_))) {
                    if let Some(v) = crate::pg_scalar::eval_scalar_function("trunc", &arg_values)? {
                        return Ok(v);
                    }
                }
                self.func_trunc(&arg_values)
            }
            "sqrt" => self.func_sqrt(&arg_values),
            "power" | "pow" => self.func_power(&arg_values),
            "mod" => self.func_mod(&arg_values),
            "sign" => self.func_sign(&arg_values),
            "greatest" => self.func_greatest(&arg_values),
            "least" => self.func_least(&arg_values),
            "random" => self.func_random(&arg_values),
            "pi" => Ok(Value::Float8(std::f64::consts::PI)),
            "exp" => self.func_exp(&arg_values),
            "ln" | "log" => self.func_ln(&arg_values),
            "log10" => self.func_log10(&arg_values),
            "sin" => self.func_sin(&arg_values),
            "cos" => self.func_cos(&arg_values),
            "tan" => self.func_tan(&arg_values),
            "asin" => self.func_asin(&arg_values),
            "acos" => self.func_acos(&arg_values),
            "atan" => self.func_atan(&arg_values),
            "atan2" => self.func_atan2(&arg_values),
            "degrees" => self.func_degrees(&arg_values),
            "radians" => self.func_radians(&arg_values),

            // MySQL date/time functions (WordPress compatibility)
            "date_format" => self.func_date_format(&arg_values),
            "date" => self.func_date_extract(&arg_values),
            "year" => self.func_year(&arg_values),
            "month" => self.func_month(&arg_values),
            "day" | "dayofmonth" => self.func_day(&arg_values),
            "date_add" | "adddate" => self.func_date_add(&arg_values),
            "date_sub" | "subdate" => self.func_date_sub(&arg_values),
            "datediff" => self.func_datediff(&arg_values),
            "timestampdiff" => self.func_timestampdiff(&arg_values),
            "unix_timestamp" => self.func_unix_timestamp(&arg_values),
            "from_unixtime" => self.func_from_unixtime(&arg_values),

            // PostgreSQL & SQLite date/time surface — drop-in for PG clients
            // (psycopg, Drizzle, Prisma, sqlx) plus SQLite STRFTIME / JULIANDAY.
            "strftime" => crate::sql::sqlite_compat::eval_strftime(&arg_values),
            "julianday" => crate::sql::sqlite_compat::eval_julianday(&arg_values),
            "to_char" => self.func_to_char(&arg_values),
            "to_number" => self.func_to_number(&arg_values),
            "to_date" => self.func_to_date(&arg_values),
            "to_timestamp" => self.func_to_timestamp(&arg_values),
            "date_trunc" => self.func_date_trunc(&arg_values),
            "make_date" => self.func_make_date(&arg_values),
            "make_timestamp" => self.func_make_timestamp(&arg_values),
            "age" => self.func_age(&arg_values),
            "date_part" => {
                // PostgreSQL alias: date_part('field', expr) ≡ EXTRACT(field FROM expr).
                let [field_arg, val_arg] = arg_values.as_slice() else {
                    return Err(Error::query_execution("DATE_PART requires exactly 2 arguments"));
                };
                let field = match field_arg {
                    Value::String(s) => s.to_lowercase(),
                    Value::Null => return Ok(Value::Null),
                    other => {
                        return Err(Error::query_execution(format!(
                            "DATE_PART field must be a string, got {:?}",
                            other
                        )))
                    }
                };
                Self::extract_field(&field, std::slice::from_ref(val_arg))
            }

            // MySQL string functions (WordPress plugin compatibility)
            "locate" => self.func_locate(&arg_values),
            "instr" => self.func_instr(&arg_values),

            // Internal lowering target for `SIMILAR TO ... ESCAPE 'x'` (emitted
            // by the planner only when an ESCAPE clause is present — see
            // `similar_to_escape_fn`). Not a user-facing function.
            "similar_to_escape" => self.similar_to_escape_fn(&arg_values),
            // v01.7: internal lowering target for `LIKE … ESCAPE 'x'`.
            "like_escape" => self.like_escape_fn(&arg_values),

            // PostgreSQL compatibility functions (SQLAlchemy, psql, pgAdmin, DBeaver)
            "version" | "pg_catalog.version" => Ok(Value::String(crate::sql::params::pg_version_function_string())),
            // Session-aware: the effective current schema is the first
            // `search_path` entry the session installed (threaded via the
            // per-statement thread-local both the wire and embedded paths set),
            // falling back to `public` for the default namespace.
            "current_schema" => Ok(Value::String(
                crate::session_current_schema_tls().unwrap_or_else(|| "public".to_string()),
            )),
            // `current_schemas(include_implicit)` returns the ordered array of
            // schemas the `search_path` resolves to (I-SP): every entry in order,
            // with `public` guaranteed present (it is always the bare fallback in
            // `resolve_table_ref`). With `true`, the implicit `pg_catalog` is
            // prepended (PostgreSQL parity). The default path is `[public]`.
            "current_schemas" => {
                let include_implicit = matches!(arg_values.first(), Some(Value::Boolean(true)));
                let mut schemas: Vec<Value> = Vec::with_capacity(4);
                if include_implicit {
                    schemas.push(Value::String("pg_catalog".to_string()));
                }
                let path = crate::session_search_path_tls();
                let mut has_public = false;
                for s in &path {
                    if s == "public" {
                        has_public = true;
                    }
                    schemas.push(Value::String(s.clone()));
                }
                if !has_public {
                    schemas.push(Value::String("public".to_string()));
                }
                Ok(Value::Array(schemas))
            }
            "current_database" => Ok(Value::String("heliosdb".to_string())),
            // Session-aware identity (HDB-009), threaded in by exactly the
            // mechanism `current_schema()` above uses. `user` is the bare SQL
            // keyword form: sqlparser lowers `SELECT user` (and `SELECT
            // current_user`, `SELECT session_user`) to a zero-argument function
            // call, which is why the keyword forms land here at all. `SELECT
            // current_role` WITHOUT parentheses is the one spelling sqlparser
            // 0.53 does not lower to a function — it arrives as an identifier,
            // so the PLANNER lowers that one itself (`expr_to_logical`'s
            // `Expr::Identifier` arm) and it lands here too.
            "current_user" | "current_role" | "user" => Ok(Value::String(Self::session_identity())),
            "session_user" => Ok(Value::String(crate::privileges::access::session_user_name())),
            // Random UUID v4 — the default for Postgres 13+ PK columns.
            "gen_random_uuid" | "pg_catalog.gen_random_uuid" | "uuid_generate_v4" => {
                Ok(Value::Uuid(uuid::Uuid::new_v4()))
            }

            // `nextval('seq')` / `currval('seq')` / `setval('seq', n)`.
            // Backed by the process-scoped sequence store in
            // `crate::sql::sequences`. Returns Int8 to match Postgres.
            // The implicit bound constraint of a partition.
            crate::sql::partition::CHECK_FUNCTION => crate::sql::partition::eval_partition_check(&arg_values),

            "nextval" | "pg_catalog.nextval" => {
                let name = match arg_values.first() {
                    Some(Value::String(s)) => s.clone(),
                    Some(Value::Null) => return Ok(Value::Null),
                    _ => {
                        return Err(Error::query_execution(
                            "nextval() requires a text argument (sequence name)",
                        ))
                    }
                };
                crate::privileges::gate::check_sequence_call("nextval", &name)?;
                // SEQ-5: propagate the real error (NO-CYCLE overflow /
                // out-of-range) with the PostgreSQL message instead of clamping
                // to the boundary. The durable cached-block reservation lives in
                // `try_nextval`; the process-global persistence handle lets this
                // storage-less evaluator reach storage without any per-statement
                // hot-path cost.
                // GH#51: the sequence of a serial column is its generator.
                let (name, value) = match crate::sql::sequences::resolve_target(&name)? {
                    crate::sql::sequences::SequenceTarget::Serial { table } => {
                        let value = crate::sql::sequences::next_serial_value(&table)?;
                        (name, value)
                    }
                    crate::sql::sequences::SequenceTarget::Named(stored) => {
                        let value = crate::sql::sequences::try_nextval(&stored)?;
                        (stored, value)
                    }
                };
                // sprinter 6dc0cc115db9: `lastval()` is "the value most recently
                // returned by nextval IN THIS SESSION", so it is recorded HERE,
                // on the one arm that returns such a value — never derived from
                // the sequence store, which is process-scoped and would answer
                // another connection's id. The SERIAL / IDENTITY half of the
                // same contract is recorded by the insert funnels, which fill
                // those columns from the row-id allocator without ever
                // evaluating a `nextval()` call.
                //
                // sprinter 7903b7111cb4: the SAME write also records this
                // session's `currval('<name>')`. One call, so `lastval()` and
                // `currval()` can never disagree about what "this session" means
                // — they did: `LASTVAL()` shipped session-scoped while `currval`
                // still read the process-wide sequence runtime and handed
                // connection B the id connection A had just allocated.
                crate::note_session_nextval(&name, value);
                Ok(Value::Int8(value))
            }
            // sprinter 6dc0cc115db9: `lastval()` — the value most recently
            // returned by `nextval` in THIS session, for ANY sequence. This is
            // the function every DB-API-2.0 shim implements `cursor.lastrowid`
            // on top of, precisely because — unlike `currval('seq')` — it does
            // not require the caller to know the sequence name, which a generic
            // driver does not.
            //
            // Reads the per-statement session backend
            // (`crate::session_scoped_state_tls`), the same mechanism
            // `current_user` above uses, because this evaluator holds no session
            // handle. A session that has produced no sequence value ERRORS with
            // PostgreSQL's own wording and SQLSTATE 55000 — it must NOT answer
            // 0 or NULL, either of which a driver would hand back as a real row
            // id.
            "lastval" | "pg_catalog.lastval" => {
                match crate::session_scoped_state_tls().and_then(|state| state.lastval()) {
                    Some(v) => Ok(Value::Int8(v)),
                    None => Err(Error::query_execution(
                        crate::session::scoped::LASTVAL_UNDEFINED_MESSAGE,
                    )),
                }
            }
            // SQLite-compatible `last_insert_rowid()`: returns 0 if no sequence value produced yet.
            "last_insert_rowid" => {
                let v = crate::session_scoped_state_tls()
                    .and_then(|state| state.lastval())
                    .unwrap_or(0);
                Ok(Value::Int8(v))
            }
            // SQLite-compatible `typeof(x)`: returns null|integer|real|text|blob.
            "typeof" => {
                let val = arg_values
                    .first()
                    .ok_or_else(|| Error::query_execution("typeof() requires 1 argument"))?;
                let ty = match val {
                    Value::Null => "null",
                    Value::Boolean(_) | Value::Int2(_) | Value::Int4(_) | Value::Int8(_) => "integer",
                    Value::Float4(_) | Value::Float8(_) | Value::Numeric(_) => "real",
                    Value::Bytes(_) => "blob",
                    _ => "text",
                };
                Ok(Value::String(ty.to_string()))
            }
            // sprinter f4f5d450e816: `pg_backend_pid()` — the stable, unique
            // identifier of THIS connection, which is how a pool proves that
            // statement A and statement B ran on the same backend and how a
            // client joins itself to `pg_stat_activity`. Not an OS pid (every
            // connection in this process would then report the same number);
            // the per-connection id minted by `session::scoped`, which is also
            // what `pg_stat_activity.pid` reports, so the join holds.
            // GH#40: `pg_notify(channel, payload)` — NOTIFY with a computed
            // channel or payload. A NULL channel is PostgreSQL's "channel name
            // cannot be empty"; a NULL payload is an empty one. Returns void,
            // rendered as NULL.
            "pg_notify" => {
                let [channel, payload] = arg_values.as_slice() else {
                    return Err(Error::query_execution(
                        "function pg_notify requires exactly 2 arguments (channel, payload)",
                    ));
                };
                let text = |value: &Value| match value {
                    Value::Null => String::new(),
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                if let Some(state) = crate::session_scoped_state_tls() {
                    state.ensure_notify_txn_armed();
                }
                crate::notify::pg_notify(&text(channel), &text(payload))?;
                Ok(Value::Null)
            }
            "pg_backend_pid" | "pg_catalog.pg_backend_pid" => Ok(Value::Int4(
                crate::session_scoped_state_tls().map_or(0, |state| state.backend_pid()),
            )),
            // Spec P1.3 (the HeliosDB Proxy contract, plan §D8): the standby
            // probes, answered from this node's posture
            // (`crate::standby_posture`) and the physical sequence of
            // the database this statement runs against (the per-statement
            // engine scope, the same one `nextval` resolves through). The LSN
            // functions return PostgreSQL's `HI/LO` text of that sequence;
            // `::text` is an identity cast on it.
            "pg_is_in_recovery" => Ok(Value::Boolean(crate::standby_posture::in_recovery(
                crate::sql::sequences::current_engine().as_deref(),
            ))),
            "pg_current_wal_lsn" | "pg_current_wal_insert_lsn" | "pg_current_wal_flush_lsn" => {
                Ok(Value::String(crate::standby_posture::format_lsn(
                    crate::standby_posture::current_sequence(crate::sql::sequences::current_engine().as_deref()),
                )))
            }
            "pg_last_wal_replay_lsn" | "pg_last_wal_receive_lsn" => Ok(crate::standby_posture::replay_sequence(
                crate::sql::sequences::current_engine().as_deref(),
            )
            .map_or(Value::Null, |sequence| {
                Value::String(crate::standby_posture::format_lsn(sequence))
            })),
            // `t`, or SQLSTATE 55000 "standby is not ready: …" — meant as a
            // proxy's health `check_query`.
            "heliosdb_require_ready" => {
                crate::standby_posture::require_ready(crate::sql::sequences::current_engine().as_deref())
                    .map(Value::Boolean)
            }
            // Spec P5.2 §2: `pg_promote(wait, wait_seconds)` exists, but the
            // PostgreSQL wire session answers it (`SELECT pg_promote(…)`
            // alone): the promotion reopens the store this very statement
            // runs against, which only the session can let go of. Reached
            // here — inside another statement, or through the embedded API —
            // it is 55000, never an undefined function.
            "pg_promote" | "pg_catalog.pg_promote" => Err(Error::Generic(format!(
                "{}, as `SELECT pg_promote(wait, wait_seconds)` alone with literal arguments (e.g. `SELECT \
                 pg_promote(true, 60)` on the running standby); not inside another statement, and not by the \
                 embedded API — offline, a stopped standby is promoted with `heliosdb-nano promote --data-dir <dir>`",
                crate::error::PG_PROMOTE_SERVER_ONLY
            ))),
            // Spec P5.2 §8.K, `internal-tests` builds only: a statement that
            // stays INSIDE the engine (on its thread, not at an await point)
            // while the file named by `HELIOSDB_NANO_TEST_HOLD_STATEMENT_FILE`
            // exists, at most 120 s — the long statement an online promotion
            // must wait for rather than assume gone. `t` once released.
            #[cfg(feature = "internal-tests")]
            "heliosdb_test_hold" => {
                if let Some(file) =
                    std::env::var_os("HELIOSDB_NANO_TEST_HOLD_STATEMENT_FILE").map(std::path::PathBuf::from)
                {
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
                    tracing::warn!(
                        "heliosdb_test_hold(): this statement holds while {} exists",
                        file.display()
                    );
                    // Held INLINE, exactly like any long statement (sprinter
                    // ccebc95977f1): the statement's entry point already runs
                    // it off the async worker (`runtime_offload`), so the
                    // server keeps accepting connections and serving other
                    // sessions and replication while it holds. This hook used
                    // to hand the worker over itself (`block_in_place`); that
                    // would hide a missing entry-point offload from every test
                    // that holds a statement, so it no longer does — and with
                    // `HELIOSDB_NANO_STATEMENT_OFFLOAD=off` it stalls the
                    // server, which is how `tests/statement_off_worker.rs`
                    // shows that those tests detect the stall.
                    while file.exists() && std::time::Instant::now() < deadline {
                        std::thread::sleep(std::time::Duration::from_millis(20));
                    }
                    tracing::warn!("heliosdb_test_hold(): released");
                }
                Ok(Value::Boolean(true))
            }
            // sprinter ccebc95977f1, `internal-tests` builds only: how many
            // times work has left the async worker in this process
            // (`runtime_offload::handoffs`), so a test can tell a bounded read
            // (no handoff) from a general one (one) on the real server.
            #[cfg(feature = "internal-tests")]
            "heliosdb_test_offloads" => {
                let handoffs = crate::runtime_offload::handoffs();
                Ok(Value::Int8(i64::try_from(handoffs).unwrap_or(i64::MAX)))
            }
            // sprinter 7903b7111cb4: `currval('s')` — the value THIS SESSION's
            // last `nextval('s')` (or `setval('s', …)`) returned.
            //
            // It used to read the process-global sequence runtime, which has two
            // observable consequences a client cannot defend against: connection
            // A's `nextval` became connection B's `currval` (a client recovering
            // the id it just inserted could be handed ANOTHER TENANT's id, with
            // no error), and a sequence this session had never advanced answered
            // `0` instead of raising. Both are now closed — the durable sequence
            // STORE stays process-wide (that is the durability decision
            // documented in `crate::sql::sequences`), but the OBSERVABLE value
            // comes from the session, exactly as PostgreSQL defines it.
            //
            // Fails closed with PostgreSQL's own wording under SQLSTATE 55000,
            // the same contract `lastval()` uses: a `0` handed to a caller that
            // asked "what id did I just get?" is strictly worse than an error.
            "currval" | "pg_catalog.currval" => {
                let name = match arg_values.first() {
                    Some(Value::String(s)) => s.clone(),
                    Some(Value::Null) => return Ok(Value::Null),
                    _ => {
                        return Err(Error::query_execution(
                            "currval() requires a text argument (sequence name)",
                        ))
                    }
                };
                crate::privileges::gate::check_sequence_call("currval", &name)?;
                match crate::session_currval(&name) {
                    Some(v) => Ok(Value::Int8(v)),
                    None => Err(Error::query_execution(
                        crate::session::scoped::currval_undefined_message(&name),
                    )),
                }
            }
            "setval" | "pg_catalog.setval" => {
                let name = match arg_values.first() {
                    Some(Value::String(s)) => s.clone(),
                    Some(Value::Null) => return Ok(Value::Null),
                    _ => return Err(Error::query_execution("setval() requires (text, integer) arguments")),
                };
                crate::privileges::gate::check_sequence_call("setval", &name)?;
                let value = match arg_values.get(1) {
                    Some(Value::Int8(n)) => *n,
                    Some(Value::Int4(n)) => *n as i64,
                    Some(Value::Int2(n)) => *n as i64,
                    _ => return Err(Error::query_execution("setval() second argument must be an integer")),
                };
                // Optional third argument `is_called` (PostgreSQL). When false
                // the next nextval returns exactly `value`; when true or
                // omitted it returns `value + increment`. pg_dump emits the
                // three-arg form, so honour it for round-trip fidelity.
                let is_called = match arg_values.get(2) {
                    None | Some(Value::Null) => true,
                    Some(Value::Boolean(b)) => *b,
                    _ => return Err(Error::query_execution("setval() third argument must be a boolean")),
                };
                // SEQ-5: propagate an out-of-bounds `setval` as a PostgreSQL
                // error rather than swallowing it. `try_setval` also fsyncs the
                // new high-water before returning, so a pg_dump-emitted
                // `setval(seq, max(col))` survives a restart.
                // GH#51: the sequence of a serial column is its generator.
                let name = match crate::sql::sequences::resolve_target(&name)? {
                    crate::sql::sequences::SequenceTarget::Serial { table } => {
                        let applied = crate::sql::sequences::set_serial_generator(&table, value, is_called)?;
                        crate::note_session_currval(&name, applied);
                        return Ok(Value::Int8(applied));
                    }
                    crate::sql::sequences::SequenceTarget::Named(name) => name,
                };
                let applied = crate::sql::sequences::try_setval(&name, value, is_called)?;
                // sprinter 7903b7111cb4: PostgreSQL documents `setval` as setting
                // `currval` for the CALLING session, so record it here — but NOT
                // through `note_session_nextval`: this is not a value `nextval`
                // returned, so it must not move `lastval()`.
                crate::note_session_currval(&name, applied);
                Ok(Value::Int8(applied))
            }
            // Self-introspection: summarise what HeliosDB Nano supports
            // vs. stock PostgreSQL. Useful for drivers / migration tools
            // to probe at connect-time without guessing.
            "heliosdb_capability_report" => Ok(Value::String(
                concat!(
                    "HeliosDB Nano ",
                    env!("CARGO_PKG_VERSION"),
                    "\n",
                    "  SERIAL / BIGSERIAL / GENERATED AS IDENTITY  : yes\n",
                    "  ON CONFLICT DO NOTHING / DO UPDATE         : yes\n",
                    "  RETURNING *                                : yes\n",
                    "  EXTRACT(EPOCH|YEAR|MONTH|... FROM ...)     : yes\n",
                    "  gen_random_uuid() / uuid_generate_v4()     : yes\n",
                    "  Full-text search (tsvector/@@/ts_rank_cd)  : yes (unstemmed, no phrase)\n",
                    "  pg_catalog.pg_type / pg_tables / pg_indexes: yes\n",
                    "  Keyset pagination (row constructor <,<=,=) : yes\n",
                    "  Dollar-quoted strings $$text$$             : yes\n",
                    "  DO $$ … $$ blocks                          : yes (PL/pgSQL interpreter)\n",
                    "  Multi-statement simple query (Q message)   : yes\n",
                    "  Case-folding of unquoted identifiers       : yes (lowercase, PG-compatible)\n",
                    "  CREATE SEQUENCE / nextval / currval / setval: yes\n",
                    "  pg_advisory_lock family (session + xact)   : yes (exclusive only, no _shared;\n",
                    "                                               session scope needs a connection —\n",
                    "                                               PG/MySQL wire or create_session())\n",
                    "  GIN / GiST indexes                         : DDL accepted, no backing store yet\n",
                    "  PL/pgSQL control flow (IF/LOOP) in DO      : yes ($-sigil variables)\n",
                    "  Language-specific FTS stemmers             : no — tokenize + lowercase only\n",
                )
                .to_string(),
            )),

            // EXTRACT(<field> FROM <expr>) — the planner lowers these
            // to `__extract_<field>(expr)` so we don't need a separate
            // match arm for Expr::Extract.
            f if f.starts_with("__extract_") => {
                let field = &f["__extract_".len()..];
                Self::extract_field(field, &arg_values)
            }

            f if super::partition_transform::is_stored_name(f) => {
                super::partition_transform::KeyTransform::evaluate(f, args, &self.schema, arg_values.first())
            }

            // ---- Postgres full-text search (FTS) ----
            // `to_tsvector(text)` and `to_tsvector(config, text)`:
            // tokenise with the shared search::tokenizer and return a
            // JSON-encoded array of normalised tokens. The optional
            // `config` argument (e.g. 'english') is accepted for
            // compatibility but ignored — we use a single Unicode-word
            // tokenizer regardless.
            "to_tsvector" | "pg_catalog.to_tsvector" => Self::fts_build_from_text(&arg_values, "to_tsvector"),
            "setweight" | "pg_catalog.setweight" => crate::sql::fts_eval::eval_setweight(&arg_values),
            "to_tsquery"
            | "plainto_tsquery"
            | "phraseto_tsquery"
            | "websearch_to_tsquery"
            | "pg_catalog.to_tsquery"
            | "pg_catalog.plainto_tsquery"
            | "pg_catalog.phraseto_tsquery"
            | "pg_catalog.websearch_to_tsquery" => crate::sql::fts_eval::eval_tsquery_constructor(&arg_values, fun),
            "ts_rank" | "ts_rank_cd" | "pg_catalog.ts_rank" | "pg_catalog.ts_rank_cd" => Self::fts_score(&arg_values),

            // Set session configuration parameter via expression/function evaluation.
            "set_config" => crate::sql::pg_compat_funcs::eval_pg_compat_function("set_config", &arg_values)
                .unwrap_or_else(|| Err(Error::query_execution("set_config evaluation failed"))),

            "current_setting" => {
                let name = match arg_values.first() {
                    Some(Value::String(s)) => s.to_lowercase(),
                    _ => {
                        return Err(Error::query_execution(
                            "current_setting() requires a setting name as its first argument".to_string(),
                        ))
                    }
                };
                let missing_ok = matches!(arg_values.get(1), Some(Value::Boolean(true)));
                // v07.2: ONE registry (`sql::params`) answers every name `SHOW`,
                // `SHOW ALL` and `pg_settings` answer, with the same value:
                // the fixed compatibility names, this session's overrides of
                // the user-settable GUCs (read off the per-statement session
                // backend, never the process-global registry), the server-level
                // values of the engine this statement runs on, and the
                // per-session identity / path / branch. An UNREGISTERED name is
                // still `None`, so the 42704 / `missing_ok` behaviour for a GUC
                // this server does not know is unchanged.
                let value = match name.as_str() {
                    // Not GUCs in PostgreSQL either, but probed through here.
                    "current_user" | "current_role" => Some(Self::session_identity()),
                    // sprinter 6bc4a4040eb7 (B1): THIS session's branch.
                    "heliosdb.branch" => Some(crate::statement_branch_name_tls().unwrap_or_else(|| {
                        crate::session_scoped_state_tls()
                            .and_then(|state| state.branch_binding())
                            .map_or_else(|| "main".to_string(), |binding| binding.name.clone())
                    })),
                    other => crate::sql::params::current_value(other),
                };
                match value {
                    Some(v) => Ok(Value::String(v)),
                    None if missing_ok => Ok(Value::String(String::new())),
                    None => Err(Error::query_execution(format!(
                        "unrecognized configuration parameter '{name}'"
                    ))),
                }
            }

            // PostgreSQL advisory locks. Prisma Migrate serialises every
            // migration run with `SELECT pg_advisory_lock(72707369)` and
            // releases it with `pg_advisory_unlock(72707369)`; Rails, Flyway,
            // Liquibase and Atlas do the same. The lock table itself is
            // process-global (`crate::advisory_lock::manager`); the OWNER and
            // the effective `statement_timeout` reach this storage-less
            // evaluator through the per-statement thread-local context the
            // engine's session/embedded entry points install — the same
            // mechanism `current_schema()` above uses.
            //
            // The `_shared` variants are NOT listed: they fall through to the
            // `Unknown scalar function` arm below rather than being served as
            // exclusive locks, which would be a correctness lie in the unsafe
            // direction.
            "pg_advisory_lock"
            | "pg_advisory_xact_lock"
            | "pg_try_advisory_lock"
            | "pg_try_advisory_xact_lock"
            | "pg_advisory_unlock"
            | "pg_advisory_unlock_all" => crate::advisory_lock::evaluate(fun_dispatch, &arg_values),

            // KanttBan #23 (v3.31.1 phase 1): pg_catalog helpers
            // drizzle-kit's getColumnsInfoQuery calls into.
            //
            // pg_get_expr(pg_node_tree, oid[, prettify]) — pretty-prints
            //   a serialized node tree (default expression / constraint).
            //   Returns NULL when pg_attrdef is empty (Nano phase 1),
            //   so drizzle's EXISTS subquery against pg_attrdef
            //   never reaches this call. Stubbed as NULL so explicit
            //   calls don't error.
            //
            // pg_get_serial_sequence(table, column) — returns the
            //   regclass name ('public.<seq>') of the sequence backing
            //   a column, or NULL if there is none. Resolves via the
            //   process-global durable persistence handle (the evaluator
            //   is itself storage-less): a real CREATE SEQUENCE … OWNED
            //   BY t.c wins; otherwise a SERIAL/IDENTITY column maps to
            //   the synthetic '<table>_<col>_seq'. NULL when storage is
            //   absent or the column owns no sequence.
            //
            // format_type(oid, typmod) — render a type OID as the
            //   textual form (e.g. 23 → "integer"). Mirrors
            //   `PgCatalog::pg_format_type` but at the SQL layer so
            //   `SELECT format_type(a.atttypid, a.atttypmod)` works.
            // pg_get_expr(node_tree, oid[, prettify]): `pg_attrdef` now stores
            // the already-rendered default SQL in `adbin`, so return that first
            // argument verbatim (NULL when there is no node-tree text).
            // `pg_get_partkeydef(oid)`: `RANGE (a, b)` for a partitioned table.
            "pg_get_partkeydef" | "pg_catalog.pg_get_partkeydef" => {
                crate::sql::partition::eval_partkeydef(arg_values.first())
            }
            "pg_partition_root" | "pg_catalog.pg_partition_root" => {
                crate::sql::partition::eval_partition_root(arg_values.first())
            }
            "pg_get_partition_constraintdef" | "pg_catalog.pg_get_partition_constraintdef" => {
                crate::sql::partition::eval_partition_constraintdef(arg_values.first())
            }
            "satisfies_hash_partition" | "pg_catalog.satisfies_hash_partition" => {
                crate::sql::partition::eval_satisfies_hash_partition(&arg_values)
            }
            "__hdb_regclass_oid" => eval_regclass_oid(arg_values.first(), true),
            "to_regclass" => eval_regclass_oid(arg_values.first(), false),
            // The comment `COMMENT ON` stored for an object id, or NULL.
            "obj_description" | "col_description" | "shobj_description" => {
                crate::comments::description_function(fun_dispatch, &arg_values)
            }
            "pg_get_expr" => Ok(match arg_values.first() {
                Some(Value::String(s)) if !s.is_empty() => Value::String(s.clone()),
                _ => Value::Null,
            }),
            "pg_get_serial_sequence" => {
                let as_text = |v: &Value| match v {
                    Value::String(s) => Some(s.clone()),
                    _ => None,
                };
                let table_arg = arg_values.first().and_then(as_text);
                let col = arg_values.get(1).and_then(as_text);
                let (table, col) = match (table_arg, col) {
                    (Some(t), Some(c)) => (t, c),
                    _ => return Ok(Value::Null),
                };
                // The table by the name the catalog keeps it under: 'public.t' and
                // '"public"."t"' -> 't', 's.t' -> 's.t'; and by its own name alone.
                let unquoted = table.replace('"', "");
                let qualified = unquoted.strip_prefix("public.").unwrap_or(&unquoted).to_string();
                let bare = table.rsplit('.').next().unwrap_or(&table).trim_matches('"').to_string();
                let col = col.trim_matches('"').to_string();

                match crate::sql::sequences::persist_handle() {
                    None => Ok(Value::Null), // storage-absent (pure in-mem eval)
                    Some(s) => {
                        let catalog = s.catalog();
                        let sequences = catalog.list_sequences()?;
                        for table in [&qualified, &bare] {
                            // (1) Real sequence explicitly OWNED BY this column.
                            let owned = sequences.iter().find(|def| {
                                def.owned_by_table
                                    .as_deref()
                                    .is_some_and(|t| t.eq_ignore_ascii_case(table))
                                    && def
                                        .owned_by_column
                                        .as_deref()
                                        .is_some_and(|c| c.eq_ignore_ascii_case(&col))
                            });
                            if let Some(def) = owned {
                                return Ok(Value::String(format!("public.{}", def.name)));
                            }
                            // (2) SERIAL/IDENTITY column -> synthetic owned sequence.
                            if catalog.is_identity_column(table, &col)? {
                                let schema = if table.contains('.') { "" } else { "public." };
                                return Ok(Value::String(format!("{schema}{table}_{col}_seq")));
                            }
                        }
                        Ok(Value::Null)
                    }
                }
            }
            "format_type" => {
                // KanttBan #23 phase 2.4: accept both OID and text
                // input. drizzle calls `format_type('int4'::regtype, NULL)`
                // where the first arg is the regtype cast result —
                // currently text (regtype is registered as DataType::Text
                // in phase 1, the cast is identity for text input). Map
                // text type-names back to OIDs via the same table
                // regtype_label_to_oid uses in the planner.
                let oid = arg_values.first().and_then(|v| match v {
                    Value::Int2(n) => Some(*n as i32),
                    Value::Int4(n) => Some(*n),
                    Value::Int8(n) => Some(*n as i32),
                    Value::String(s) => Some(regtype_label_to_oid_str(s)),
                    _ => None,
                });
                Ok(Value::String(format_pg_type_oid(oid)))
            }

            // pg_typeof(any) -> regtype: the PostgreSQL type NAME of the
            // argument. `regtype` is surfaced as text in Nano (same as the
            // `::regtype` cast), so this returns a `Value::String`.
            "pg_typeof" => {
                let [arg_expr] = args else {
                    return Err(Error::query_execution(format!(
                        "pg_typeof() takes exactly one argument, got {}",
                        args.len()
                    )));
                };
                let value = arg_values
                    .first()
                    .ok_or_else(|| Error::query_execution("pg_typeof(): argument produced no value"))?;
                Ok(Value::String(self.pg_typeof_name(arg_expr, value)?))
            }

            // ================= TERMINAL ARM — USER-DEFINED FUNCTIONS =================
            //
            // PERF CONTRACT: this is reached ONLY after every built-in arm above
            // has failed to match, so a built-in call pays nothing for the
            // lookup below — no mutex, no `Weak::upgrade`, no registry read.
            // Do NOT hoist any part of this ahead of the built-in dispatch;
            // `evaluate_scalar_function` is the hottest expression path in the
            // engine and `benches/public/ci_perf_smoke.sh` gates it.
            //
            // `arg_values` is already evaluated above, so NULL arguments pass
            // straight through to the routine (PostgreSQL's non-STRICT
            // behaviour — `volatility`/`STRICT` are stored but not yet honoured).
            _ => {
                if let Some(res) = crate::sql::json_sql_std::eval_json_std_function(fun_dispatch, &arg_values) {
                    return res;
                }
                if let Some(res) = crate::sql::pg_compat_funcs::eval_pg_compat_function(fun_dispatch, &arg_values) {
                    return res;
                }
                if let Some(res) = crate::sql::extensions::try_eval(fun_dispatch, &arg_values)? {
                    return Ok(res);
                }
                if let Some(res) = crate::pg_scalar::eval_scalar_function(
                    fun_dispatch.strip_prefix("pg_catalog.").unwrap_or(fun_dispatch),
                    &arg_values,
                )? {
                    return Ok(res);
                }
                // Resolve user-defined scalar functions via UdfBridge (which delegates
                // schema/search_path and overload resolution to FunctionRegistry).
                let base = fun_dispatch.strip_prefix("public.").unwrap_or(fun_dispatch);
                if let Some(bridge) = crate::sql::udf_bridge::resolve_owned(base)? {
                    return crate::sql::udf_bridge::call_scalar(&bridge, base, &arg_values);
                }
                Err(Error::query_execution(format!("Unknown scalar function: {}", fun)))
            }
        }
    }

    /// PostgreSQL type name reported by `pg_typeof(expr)`.
    ///
    /// Resolution order: the expression's DECLARED type when the expression
    /// shape carries one (see [`Evaluator::static_type_of`]), otherwise the
    /// runtime value's type.
    ///
    /// # Known limitation
    ///
    /// Nano's planner does not annotate expressions with a resolved result
    /// type, so there is no general "declared type of this expression" to read
    /// at scalar-dispatch time. Column references, `CAST`/`::` expressions and
    /// literals are answered exactly; every other shape (arithmetic, function
    /// results, CASE, subqueries, parameters) falls back to the runtime value,
    /// which cannot separate declared types that share one representation —
    /// `varchar(n)`/`char(n)` report `text`, `json` reports `jsonb`, and
    /// `timestamptz` reports `timestamp without time zone`. NULL is handled
    /// correctly for the shapes above (`pg_typeof(uuid_col)` is `uuid` even
    /// when the row's value is NULL, and bare `pg_typeof(NULL)` is `text`,
    /// matching PostgreSQL's `unknown` -> `text` resolution). Closing the
    /// remaining gap requires planner-side type annotation on `LogicalExpr`,
    /// which is out of scope here and filed as a follow-up.
    fn pg_typeof_name(&self, expr: &LogicalExpr, value: &Value) -> Result<String> {
        if let Some(data_type) = self.static_type_of(expr) {
            return Ok(pg_type_name_of_datatype(&data_type));
        }
        pg_type_name_of_value(value).ok_or_else(|| {
            Error::query_execution(
                "pg_typeof(): the argument is an internal storage placeholder with no SQL type; \
                 the expression carries no declared type either",
            )
        })
    }

    /// Declared [`DataType`] of `expr` when the expression shape carries one.
    ///
    /// Returns `None` for every shape whose type is only knowable from the
    /// planner; callers must then fall back to the runtime value.
    fn static_type_of(&self, expr: &LogicalExpr) -> Option<DataType> {
        match expr {
            // An explicit cast states the type outright.
            LogicalExpr::Cast { data_type, .. } => Some(data_type.clone()),
            // A column reference resolves against the evaluator's schema, so a
            // NULL row value still reports the DECLARED type (PostgreSQL's rule).
            LogicalExpr::Column { table, name } => {
                let index = self.schema.get_qualified_column_index(table.as_deref(), name)?;
                self.schema.columns.get(index).map(|c| c.data_type.clone())
            }
            LogicalExpr::BoundColumn { index, .. } => self.schema.columns.get(*index).map(|c| c.data_type.clone()),
            _ => None,
        }
    }

    fn embed_builtin(args: &[Value]) -> Result<Value> {
        if args.is_empty() || args.len() > 2 {
            return Err(Error::query_execution(
                "embed() requires 1 or 2 arguments: embed(text [, provider])",
            ));
        }
        let text = match args.first() {
            Some(Value::Null) => return Ok(Value::Null),
            Some(Value::String(s)) => s.as_str(),
            Some(other) => {
                return Err(Error::query_execution(format!(
                    "embed() requires a text argument, got {other:?}"
                )));
            }
            None => return Ok(Value::Null),
        };
        let provider = match args.get(1) {
            None | Some(Value::Null) => None,
            Some(Value::String(p)) => Some(p.as_str()),
            Some(other) => {
                return Err(Error::query_execution(format!(
                    "embed() optional provider argument must be text, got {other:?}"
                )));
            }
        };
        let rt = crate::ai::AiRuntime::current().ok_or_else(|| {
            Error::sql_state(
                "0A000",
                "AI embedding provider is not configured; set [ai] default_embedding and [ai.provider.<name>]",
            )
        })?;
        let vec = rt.embed_one(text, provider)?;
        Ok(Value::Vector(vec))
    }

    fn generate_builtin(args: &[Value]) -> Result<Value> {
        if args.is_empty() || args.len() > 2 {
            return Err(Error::query_execution(
                "generate() requires 1 or 2 arguments: generate(prompt [, options])",
            ));
        }
        let prompt = match args.first() {
            Some(Value::Null) => return Ok(Value::Null),
            Some(Value::String(s)) => s.clone(),
            Some(other) => {
                return Err(Error::query_execution(format!(
                    "generate() requires a text prompt argument, got {other:?}"
                )));
            }
            None => return Ok(Value::Null),
        };
        let opts: crate::ai::AiChatOptions = match args.get(1) {
            None | Some(Value::Null) => crate::ai::AiChatOptions::default(),
            Some(Value::Json(raw)) => serde_json::from_str(raw)
                .map_err(|e| Error::query_execution(format!("generate() options JSON is invalid: {e}")))?,
            Some(Value::String(raw)) => {
                let trimmed = raw.trim();
                if trimmed.starts_with('{') {
                    serde_json::from_str(trimmed)
                        .map_err(|e| Error::query_execution(format!("generate() options JSON is invalid: {e}")))?
                } else {
                    crate::ai::AiChatOptions {
                        provider: Some(trimmed.to_string()),
                        ..crate::ai::AiChatOptions::default()
                    }
                }
            }
            Some(other) => {
                return Err(Error::query_execution(format!(
                    "generate() options must be jsonb or text, got {other:?}"
                )));
            }
        };
        let rt = crate::ai::AiRuntime::current().ok_or_else(|| {
            Error::sql_state(
                "0A000",
                "AI chat provider is not configured; set [ai] default_chat and [ai.provider.<name>]",
            )
        })?;
        let res = rt.chat(
            &[crate::ai::AiChatMessage {
                role: "user".to_string(),
                content: prompt,
            }],
            &opts,
        )?;
        Ok(Value::String(res.content))
    }

    fn recommend_indexes_json(args: &[Value]) -> Result<Value> {
        let arg_opt = match args.first() {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) | Some(Value::Json(s)) => Some(s.as_str()),
            Some(_) => {
                return Err(Error::query_execution(
                    "heliosdb_recommend_indexes() argument must be text",
                ))
            }
        };
        let recs = crate::sql::index_recommender::recommend_for_sql_or_engine(
            crate::sql::sequences::current_engine().as_deref(),
            arg_opt,
        )?;
        let json_recs: Vec<serde_json::Value> = recs
            .into_iter()
            .map(|r| {
                serde_json::json!({
                    "table": r.table_name,
                    "columns": r.columns,
                    "index_type": r.index_type.as_str(),
                    "estimated_selectivity": r.estimated_selectivity,
                    "estimated_scan_savings": r.estimated_scan_savings,
                    "roi_score": r.roi_score,
                    "reason": r.reason,
                    "create_statement": r.create_statement,
                })
            })
            .collect();
        Ok(Value::Json(serde_json::Value::Array(json_recs).to_string()))
    }

    fn self_drive_plan_json(args: &[Value]) -> Result<Value> {
        let sql = Self::required_string_arg(args, 0, "heliosdb_self_drive_plan")?;
        let recs = crate::sql::index_recommender::recommend_for_sql_or_engine(
            crate::sql::sequences::current_engine().as_deref(),
            Some(sql),
        )?;
        let recommendations: Vec<serde_json::Value> = recs
            .into_iter()
            .map(|r| {
                serde_json::json!({
                    "table": r.table_name,
                    "columns": r.columns,
                    "index_type": r.index_type.as_str(),
                    "estimated_selectivity": r.estimated_selectivity,
                    "estimated_scan_savings": r.estimated_scan_savings,
                    "roi_score": r.roi_score,
                    "reason": r.reason,
                    "create_statement": r.create_statement,
                })
            })
            .collect();
        let plan = serde_json::json!({
            "mode": "preview",
            "safe_loop": [
                "create branch",
                "apply recommended indexes on branch",
                "benchmark branch against main",
                "promote only if measured faster"
            ],
            "recommendations": recommendations,
            "auto_promote": false,
        });
        Ok(Value::Json(plan.to_string()))
    }

    fn required_string_arg<'a>(args: &'a [Value], index: usize, function_name: &str) -> Result<&'a str> {
        match args.get(index) {
            Some(Value::String(s)) => Ok(s.as_str()),
            Some(Value::Json(s)) => Ok(s.as_str()),
            Some(Value::Null) | None => Err(Error::query_execution(format!(
                "{function_name}() requires a text argument at position {}",
                index + 1
            ))),
            Some(_) => Err(Error::query_execution(format!(
                "{function_name}() argument {} must be text",
                index + 1
            ))),
        }
    }

    fn numeric_vector_from_value(value: &Value) -> Result<Vec<f32>> {
        match value {
            Value::Vector(v) => Ok(v.clone()),
            Value::Array(values) => values.iter().map(Self::value_to_f32).collect(),
            Value::Json(s) | Value::String(s) => {
                let parsed: serde_json::Value = serde_json::from_str(s)
                    .map_err(|e| Error::query_execution(format!("invalid feature vector JSON: {e}")))?;
                match parsed {
                    serde_json::Value::Array(items) => items
                        .iter()
                        .map(|item| {
                            item.as_f64()
                                .map(|n| n as f32)
                                .ok_or_else(|| Error::query_execution("feature vector must contain only numbers"))
                        })
                        .collect(),
                    _ => Err(Error::query_execution(
                        "feature argument must be a vector or numeric JSON array",
                    )),
                }
            }
            _ => Err(Error::query_execution(
                "feature argument must be a vector or numeric array",
            )),
        }
    }

    fn value_to_f32(value: &Value) -> Result<f32> {
        match value {
            Value::Int2(v) => Ok(*v as f32),
            Value::Int4(v) => Ok(*v as f32),
            Value::Int8(v) => Ok(*v as f32),
            Value::Float4(v) => Ok(*v),
            Value::Float8(v) => Ok(*v as f32),
            Value::Numeric(s) => s
                .parse::<f32>()
                .map_err(|e| Error::query_execution(format!("invalid numeric feature '{s}': {e}"))),
            _ => Err(Error::query_execution("feature vector must contain only numbers")),
        }
    }

    fn value_to_json(value: &Value) -> serde_json::Value {
        match value {
            Value::Null => serde_json::Value::Null,
            Value::Boolean(v) => serde_json::json!(v),
            Value::Int2(v) => serde_json::json!(v),
            Value::Int4(v) => serde_json::json!(v),
            Value::Int8(v) => serde_json::json!(v),
            Value::Float4(v) => serde_json::json!(v),
            Value::Float8(v) => serde_json::json!(v),
            Value::Numeric(v) => serde_json::json!(v),
            Value::String(v) => serde_json::json!(v),
            Value::Vector(v) => serde_json::json!(v),
            Value::Array(v) => serde_json::Value::Array(v.iter().map(Self::value_to_json).collect()),
            Value::Json(v) => serde_json::from_str(v).unwrap_or_else(|_| serde_json::json!(v)),
            other => serde_json::json!(other.to_string()),
        }
    }

    // ---- Postgres FTS helpers ----
    //
    // Internal representation of `tsvector` / `tsquery`:
    //   `Value::Json(serde_json::to_string(&["tok1","tok2",...]))`.
    // This lets the value flow through the whole pipeline (wire
    // protocol, storage, bincode) unchanged while still being
    // introspectable by psql and clients as a JSON array. Full Postgres
    // fidelity (positions, weights, phrase queries) is intentionally
    // out of scope — see docs/compatibility/fts.md.

    fn fts_build_from_text(args: &[Value], fn_name: &str) -> Result<Value> {
        // Accept (text) or (config, text); first arg is treated as
        // config iff there are exactly two args.
        let text_val = match args.len() {
            1 => &args[0],
            2 => &args[1],
            n => {
                return Err(Error::query_execution(format!(
                    "{fn_name} expects 1 or 2 arguments, got {n}"
                )))
            }
        };
        let text = match text_val {
            Value::Null => return Ok(Value::Null),
            Value::String(s) => s.as_str(),
            Value::Json(s) => s.as_str(),
            _ => return Err(Error::query_execution(format!("{fn_name} expects text argument"))),
        };
        let tokens = crate::search::tokenizer::tokenize(text);
        Self::fts_tokens_to_value(&tokens)
    }

    /// Encode a token list in the canonical tsvector/tsquery representation:
    /// `Value::Json` holding a JSON array of strings.
    pub(crate) fn fts_tokens_to_value(tokens: &[String]) -> Result<Value> {
        let json =
            serde_json::to_string(tokens).map_err(|e| Error::query_execution(format!("tsvector encode: {e}")))?;
        Ok(Value::Json(json))
    }

    /// Decode a tsvector/tsquery value back into a `Vec<String>`.
    /// Accepts:
    ///   • `Value::Json("[\"a\",\"b\"]")` — our canonical encoding. A
    ///     `Value::Json` that is not a token array is tokenised as raw text.
    ///   • `Value::String("hello world")` — TOKENISED, never parsed as the
    ///     quoted-lexeme form. This is the READ side, and it is reached for
    ///     plain `text` columns used with `@@` as well as for declared
    ///     tsvector ones; `'Hello' 'World'` stored in a `text` column has
    ///     always matched `to_tsquery('hello')` and must keep doing so. The
    ///     quoted-lexeme spelling is an INPUT form, handled once on the write
    ///     side by `fts_input_tokens` via `cast_value`'s TsVector arm.
    ///   • `Value::Array([String, ...])` — if someone hand-builds one;
    ///     non-string elements are skipped here (the write side rejects them).
    pub(crate) fn fts_decode_tokens(v: &Value) -> Vec<String> {
        crate::sql::fts_eval::decode_doc_tokens_and_weights(v).0
    }

    fn fts_score(args: &[Value]) -> Result<Value> {
        crate::sql::fts_eval::evaluate_rank(args)
    }

    /// tsvector @@ tsquery: boolean (`&`, `|`, `!`), prefix (`:*`), and phrase (`<->`) match.
    pub(crate) fn evaluate_ts_match(left: &Value, right: &Value) -> Result<Value> {
        crate::sql::fts_eval::evaluate_match(left, right)
    }

    // ---- MySQL date/time helper functions (WordPress compatibility) ----

    /// Convert a Value to a `chrono::NaiveDateTime`, accepting Timestamp, Date, or String.
    fn value_to_naive_datetime(val: &Value) -> Result<chrono::NaiveDateTime> {
        match val {
            Value::Timestamp(ts) => Ok(ts.naive_utc()),
            Value::Date(d) => d
                .and_hms_opt(0, 0, 0)
                .ok_or_else(|| Error::query_execution("Invalid date for datetime conversion")),
            Value::String(s) => chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
                .or_else(|_| chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f"))
                .or_else(|e| match chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
                    Ok(d) => match d.and_hms_opt(0, 0, 0) {
                        Some(ndt) => Ok(ndt),
                        None => Err(e),
                    },
                    Err(e2) => Err(e2),
                })
                .map_err(|e| Error::query_execution(format!("Cannot parse '{}' as datetime: {}", s, e))),
            Value::Int8(epoch) => chrono::DateTime::from_timestamp(*epoch, 0)
                .map(|dt| dt.naive_utc())
                .ok_or_else(|| Error::query_execution(format!("Invalid unix timestamp: {}", epoch))),
            Value::Int4(epoch) => chrono::DateTime::from_timestamp(i64::from(*epoch), 0)
                .map(|dt| dt.naive_utc())
                .ok_or_else(|| Error::query_execution(format!("Invalid unix timestamp: {}", epoch))),
            Value::Null => Err(Error::query_execution("NULL datetime")),
            _ => Err(Error::query_execution(format!("Cannot convert {:?} to datetime", val))),
        }
    }

    /// Convert a Value to `chrono::NaiveDate`, accepting Date, Timestamp, or String.
    fn value_to_naive_date(val: &Value) -> Result<chrono::NaiveDate> {
        match val {
            Value::Date(d) => Ok(*d),
            Value::Timestamp(ts) => Ok(ts.date_naive()),
            Value::String(s) => {
                chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                    .or_else(|_| {
                        // Also accept datetime strings — just take the date part
                        chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").map(|ndt| ndt.date())
                    })
                    .map_err(|e| Error::query_execution(format!("Cannot parse '{}' as date: {}", s, e)))
            }
            Value::Null => Err(Error::query_execution("NULL date")),
            _ => Err(Error::query_execution(format!("Cannot convert {:?} to date", val))),
        }
    }

    pub(crate) fn evaluate_ts_or_jsonpath_match(left: &Value, right: &Value) -> Result<Value> {
        let eval = Evaluator::new(Arc::new(Schema { columns: vec![] }));
        eval.eval_ts_or_jsonpath_match_instance(left, right)
    }

    fn eval_ts_or_jsonpath_match_instance(&self, left: &Value, right: &Value) -> Result<Value> {
        let is_rhs_jsonpath_scalar = matches!(
            right,
            Value::PgScalar(sc) if matches!(sc.0.as_ref(), crate::pg_scalar::PgScalar::Jsonpath(_))
        );
        let is_fts_right = match right {
            Value::Json(s) => {
                let t = s.trim_start();
                t.starts_with('[') || t.contains("\"tsq\"") || t.contains("\"t\"")
            }
            _ => false,
        };
        let is_rhs_jsonpath_text = matches!(right, Value::String(s) if {
            let t = s.trim_start();
            t.starts_with('$') || t.starts_with("strict ") || t.starts_with("lax ")
        });
        if is_rhs_jsonpath_scalar || (matches!(left, Value::Json(_)) && !is_fts_right && is_rhs_jsonpath_text) {
            return self.jsonb_path_match(&[left.clone(), right.clone()]);
        }
        // Commutative tsquery @@ tsvector
        if matches!(left, Value::Json(s) if s.contains("\"tsq\""))
            && !matches!(right, Value::Json(s) if s.contains("\"tsq\""))
        {
            return Self::evaluate_ts_match(right, left);
        }
        Self::evaluate_ts_match(left, right)
    }

    /// Convert MySQL format specifiers to chrono format specifiers.
    ///
    /// MySQL and chrono share some specifiers but differ on others.
    /// Replacement order matters to avoid conflicts (e.g., MySQL `%i` = minutes,
    /// chrono `%M` = minutes, but MySQL `%M` = month name).
    fn mysql_format_to_chrono(format: &str) -> String {
        // We process character by character to avoid replacement conflicts.
        let mut result = String::with_capacity(format.len());
        let mut chars = format.chars();
        while let Some(ch) = chars.next() {
            if ch == '%' {
                match chars.next() {
                    Some('Y') => result.push_str("%Y"),             // 4-digit year
                    Some('y') => result.push_str("%y"),             // 2-digit year
                    Some('m') => result.push_str("%m"),             // month 01-12
                    Some('c') => result.push_str("%-m"),            // month 1-12 (no leading zero)
                    Some('d') => result.push_str("%d"),             // day 01-31
                    Some('e') => result.push_str("%-d"),            // day 1-31 (no leading zero)
                    Some('H') => result.push_str("%H"),             // hour 00-23
                    Some('h') | Some('I') => result.push_str("%I"), // hour 01-12
                    Some('i') => result.push_str("%M"),             // minutes 00-59 (MySQL %i → chrono %M)
                    Some('s') | Some('S') => result.push_str("%S"), // seconds 00-59
                    Some('p') => result.push_str("%p"),             // AM/PM
                    Some('W') => result.push_str("%A"),             // full weekday name
                    Some('a') => result.push_str("%a"),             // abbreviated weekday name
                    Some('M') => result.push_str("%B"),             // full month name (MySQL %M → chrono %B)
                    Some('b') => result.push_str("%b"),             // abbreviated month name
                    Some('j') => result.push_str("%j"),             // day of year 001-366
                    Some('w') => result.push_str("%w"),             // day of week 0=Sunday
                    Some('T') => result.push_str("%H:%M:%S"),       // time 24-hour
                    Some('r') => result.push_str("%I:%M:%S %p"),    // time 12-hour
                    Some('%') => result.push('%'),                  // literal %
                    Some(other) => {
                        // Unknown specifier — pass through as-is
                        result.push('%');
                        result.push(other);
                    }
                    None => result.push('%'), // trailing %
                }
            } else {
                result.push(ch);
            }
        }
        result
    }

    /// DATE_FORMAT(date, format) — format a timestamp using MySQL format specifiers.
    fn func_date_format(&self, args: &[Value]) -> Result<Value> {
        let [date_arg, fmt_arg] = args else {
            return Err(Error::query_execution("DATE_FORMAT requires exactly 2 arguments"));
        };
        if matches!(date_arg, Value::Null) || matches!(fmt_arg, Value::Null) {
            return Ok(Value::Null);
        }
        let ndt = Self::value_to_naive_datetime(date_arg)?;
        let format_str = match fmt_arg {
            Value::String(s) => s,
            _ => {
                return Err(Error::query_execution(
                    "DATE_FORMAT second argument must be a format string",
                ))
            }
        };
        let chrono_fmt = Self::mysql_format_to_chrono(format_str);
        Ok(Value::String(ndt.format(&chrono_fmt).to_string()))
    }

    /// Translate a PostgreSQL `TO_CHAR` template string into a chrono format
    /// string. Covers the codes that show up in the wild: YYYY/YY, MM/MON/Mon,
    /// DD/DDD/DY/Day, HH24/HH12/HH, MI, SS, MS/US, AM/PM, am/pm, Q, IW/IYYY,
    /// W, D.
    ///
    /// Case-sensitive PG codes (MON vs Mon vs mon, DAY vs Day vs day) and
    /// codes with no chrono equivalent (Q, W) are emitted as `\u{1}TAG\u{2}`
    /// markers so the post-processing pass can substitute the correctly-
    /// cased value while leaving everything chrono produces alone.
    /// Unknown codes pass through verbatim — same fail-soft policy as
    /// `TO_CHAR(value, format)` — PostgreSQL-compatible date/timestamp and numeric formatting.
    fn func_to_char(&self, args: &[Value]) -> Result<Value> {
        let [val, fmt] = args else {
            return Err(Error::query_execution("TO_CHAR requires exactly 2 arguments"));
        };
        if matches!(val, Value::Null) || matches!(fmt, Value::Null) {
            return Ok(Value::Null);
        }
        let format_str = match fmt {
            Value::String(s) => s.clone(),
            other => {
                return Err(Error::query_execution(format!(
                    "TO_CHAR format must be a string, got {:?}",
                    other
                )))
            }
        };
        match val {
            Value::Int2(_)
            | Value::Int4(_)
            | Value::Int8(_)
            | Value::Float4(_)
            | Value::Float8(_)
            | Value::Numeric(_) => Ok(Value::String(super::pg_format::format_pg_number(val, &format_str)?)),
            Value::Date(_) | Value::Timestamp(_) | Value::String(_) => {
                let ndt = Self::value_to_naive_datetime(val)?;
                Ok(Value::String(super::pg_format::format_pg_datetime(ndt, &format_str)?))
            }
            other => Err(Error::query_execution(format!("TO_CHAR({:?}) is not supported", other))),
        }
    }

    /// `TO_NUMBER(text, format)` — parse formatted text into `Value::Numeric`.
    fn func_to_number(&self, args: &[Value]) -> Result<Value> {
        let [text, fmt] = args else {
            return Err(Error::query_execution("TO_NUMBER requires exactly 2 arguments"));
        };
        if matches!(text, Value::Null) || matches!(fmt, Value::Null) {
            return Ok(Value::Null);
        }
        let s = match text {
            Value::String(s) => s.as_str(),
            other => {
                return Err(Error::query_execution(format!(
                    "TO_NUMBER input must be a string, got {:?}",
                    other
                )))
            }
        };
        let f = match fmt {
            Value::String(s) => s.as_str(),
            other => {
                return Err(Error::query_execution(format!(
                    "TO_NUMBER format must be a string, got {:?}",
                    other
                )))
            }
        };
        Ok(Value::Numeric(super::pg_format::parse_pg_number(s, f)?))
    }

    /// `TO_DATE(text, format)` — parse text into a Date using a validated Postgres template.
    fn func_to_date(&self, args: &[Value]) -> Result<Value> {
        let [text, fmt] = args else {
            return Err(Error::query_execution("TO_DATE requires exactly 2 arguments"));
        };
        if matches!(text, Value::Null) || matches!(fmt, Value::Null) {
            return Ok(Value::Null);
        }
        let s = match text {
            Value::String(s) => s.clone(),
            other => {
                return Err(Error::query_execution(format!(
                    "TO_DATE input must be a string, got {:?}",
                    other
                )))
            }
        };
        let f = match fmt {
            Value::String(s) => s.clone(),
            other => {
                return Err(Error::query_execution(format!(
                    "TO_DATE format must be a string, got {:?}",
                    other
                )))
            }
        };
        let chrono_fmt = super::pg_format::pg_datetime_parse_to_chrono(&f)?;
        let parsed = chrono::NaiveDate::parse_from_str(&s, &chrono_fmt)
            .map_err(|e| Error::query_execution(format!("TO_DATE('{}','{}') failed: {}", s, f, e)))?;
        Ok(Value::Date(parsed))
    }

    /// `TO_TIMESTAMP(text, format)` — parse text into a Timestamp.
    fn func_to_timestamp(&self, args: &[Value]) -> Result<Value> {
        match args {
            [arg] => {
                if matches!(arg, Value::Null) {
                    return Ok(Value::Null);
                }
                let secs: f64 = match arg {
                    Value::Int4(n) => *n as f64,
                    Value::Int8(n) => *n as f64,
                    Value::Float4(f) => *f as f64,
                    Value::Float8(f) => *f,
                    other => {
                        return Err(Error::query_execution(format!(
                            "TO_TIMESTAMP({:?}) requires a numeric epoch",
                            other
                        )))
                    }
                };
                let s = secs as i64;
                let nanos = ((secs - s as f64) * 1e9) as u32;
                let ts = chrono::DateTime::from_timestamp(s, nanos)
                    .ok_or_else(|| Error::query_execution(format!("TO_TIMESTAMP: invalid epoch {}", secs)))?;
                Ok(Value::Timestamp(ts))
            }
            [text, fmt] => {
                if matches!(text, Value::Null) || matches!(fmt, Value::Null) {
                    return Ok(Value::Null);
                }
                let s = match text {
                    Value::String(s) => s.clone(),
                    other => {
                        return Err(Error::query_execution(format!(
                            "TO_TIMESTAMP input must be a string, got {:?}",
                            other
                        )))
                    }
                };
                let f = match fmt {
                    Value::String(s) => s.clone(),
                    other => {
                        return Err(Error::query_execution(format!(
                            "TO_TIMESTAMP format must be a string, got {:?}",
                            other
                        )))
                    }
                };
                let chrono_fmt = super::pg_format::pg_datetime_parse_to_chrono(&f)?;
                let parsed = chrono::NaiveDateTime::parse_from_str(&s, &chrono_fmt)
                    .map_err(|e| Error::query_execution(format!("TO_TIMESTAMP('{}','{}') failed: {}", s, f, e)))?;
                Ok(Value::Timestamp(parsed.and_utc()))
            }
            _ => Err(Error::query_execution("TO_TIMESTAMP requires 1 or 2 arguments")),
        }
    }

    /// `DATE_TRUNC(field, value)` — round a timestamp/date down to the
    /// boundary of the specified field. PostgreSQL standard: returns a
    /// Timestamp (or Date if input was Date).
    fn func_date_trunc(&self, args: &[Value]) -> Result<Value> {
        use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
        let [field_arg, val_arg] = args else {
            return Err(Error::query_execution("DATE_TRUNC requires exactly 2 arguments"));
        };
        if matches!(val_arg, Value::Null) || matches!(field_arg, Value::Null) {
            return Ok(Value::Null);
        }
        let field = match field_arg {
            Value::String(s) => s.to_lowercase(),
            other => {
                return Err(Error::query_execution(format!(
                    "DATE_TRUNC field must be a string, got {:?}",
                    other
                )))
            }
        };
        let was_date = matches!(val_arg, Value::Date(_));
        let ndt = Self::value_to_naive_datetime(val_arg)?;
        let truncated: NaiveDateTime = match field.as_str() {
            "microseconds" => ndt,
            "milliseconds" => {
                let ns = ndt.nanosecond();
                let trimmed = (ns / 1_000_000) * 1_000_000;
                ndt.with_nanosecond(trimmed).unwrap_or(ndt)
            }
            "second" | "seconds" => ndt.with_nanosecond(0).unwrap_or(ndt),
            "minute" | "minutes" => ndt.with_second(0).unwrap_or(ndt).with_nanosecond(0).unwrap_or(ndt),
            "hour" | "hours" => ndt
                .with_minute(0)
                .unwrap_or(ndt)
                .with_second(0)
                .unwrap_or(ndt)
                .with_nanosecond(0)
                .unwrap_or(ndt),
            "day" | "days" => ndt
                .date()
                .and_time(NaiveTime::from_hms_opt(0, 0, 0).unwrap_or_default()),
            "week" | "weeks" => {
                // ISO week: truncate to Monday.
                let date = ndt.date();
                let weekday = date.weekday().num_days_from_monday();
                let monday = date - chrono::Duration::days(weekday as i64);
                monday.and_time(NaiveTime::from_hms_opt(0, 0, 0).unwrap_or_default())
            }
            "month" | "months" => NaiveDate::from_ymd_opt(ndt.year(), ndt.month(), 1)
                .ok_or_else(|| Error::query_execution("DATE_TRUNC(month): invalid date"))?
                .and_time(NaiveTime::from_hms_opt(0, 0, 0).unwrap_or_default()),
            "quarter" | "quarters" => {
                let q_start_month = ((ndt.month() - 1) / 3) * 3 + 1;
                NaiveDate::from_ymd_opt(ndt.year(), q_start_month, 1)
                    .ok_or_else(|| Error::query_execution("DATE_TRUNC(quarter): invalid date"))?
                    .and_time(NaiveTime::from_hms_opt(0, 0, 0).unwrap_or_default())
            }
            "year" | "years" => NaiveDate::from_ymd_opt(ndt.year(), 1, 1)
                .ok_or_else(|| Error::query_execution("DATE_TRUNC(year): invalid date"))?
                .and_time(NaiveTime::from_hms_opt(0, 0, 0).unwrap_or_default()),
            "decade" | "decades" => NaiveDate::from_ymd_opt(ndt.year() / 10 * 10, 1, 1)
                .ok_or_else(|| Error::query_execution("DATE_TRUNC(decade): invalid date"))?
                .and_time(NaiveTime::from_hms_opt(0, 0, 0).unwrap_or_default()),
            "century" | "centuries" => {
                let century_year = ((ndt.year() - 1) / 100) * 100 + 1;
                NaiveDate::from_ymd_opt(century_year, 1, 1)
                    .ok_or_else(|| Error::query_execution("DATE_TRUNC(century): invalid date"))?
                    .and_time(NaiveTime::from_hms_opt(0, 0, 0).unwrap_or_default())
            }
            "millennium" | "millennia" => {
                let millennium_year = ((ndt.year() - 1) / 1000) * 1000 + 1;
                NaiveDate::from_ymd_opt(millennium_year, 1, 1)
                    .ok_or_else(|| Error::query_execution("DATE_TRUNC(millennium): invalid date"))?
                    .and_time(NaiveTime::from_hms_opt(0, 0, 0).unwrap_or_default())
            }
            other => {
                return Err(Error::query_execution(format!(
                    "DATE_TRUNC: unsupported field '{}'",
                    other
                )))
            }
        };
        if was_date {
            Ok(Value::Date(truncated.date()))
        } else {
            Ok(Value::Timestamp(truncated.and_utc()))
        }
    }

    /// `MAKE_DATE(year, month, day)` — construct a Date from integer
    /// components. Returns an error for invalid combinations (matches
    /// PostgreSQL).
    fn func_make_date(&self, args: &[Value]) -> Result<Value> {
        let [y, m, d] = args else {
            return Err(Error::query_execution("MAKE_DATE requires exactly 3 arguments"));
        };
        let to_i32 = |v: &Value, name: &str| -> Result<i32> {
            match v {
                Value::Int2(n) => Ok(*n as i32),
                Value::Int4(n) => Ok(*n),
                Value::Int8(n) => Ok(*n as i32),
                Value::Null => Err(Error::query_execution(format!(
                    "MAKE_DATE: NULL not allowed for {}",
                    name
                ))),
                other => Err(Error::query_execution(format!(
                    "MAKE_DATE: {} must be integer, got {:?}",
                    name, other
                ))),
            }
        };
        let year = to_i32(y, "year")?;
        let month = to_i32(m, "month")? as u32;
        let day = to_i32(d, "day")? as u32;
        let date = chrono::NaiveDate::from_ymd_opt(year, month, day)
            .ok_or_else(|| Error::query_execution(format!("MAKE_DATE: invalid date ({}, {}, {})", year, month, day)))?;
        Ok(Value::Date(date))
    }

    /// `MAKE_TIMESTAMP(year, month, day, hour, minute, sec)` — construct a
    /// timestamp from integer components plus a numeric seconds value
    /// (sec may be a float for sub-second precision). Returns Timestamp.
    fn func_make_timestamp(&self, args: &[Value]) -> Result<Value> {
        let [y, mo, d, h, mi, s] = args else {
            return Err(Error::query_execution(
                "MAKE_TIMESTAMP requires exactly 6 arguments (year, month, day, hour, min, sec)",
            ));
        };
        let to_i32 = |v: &Value, name: &str| -> Result<i32> {
            match v {
                Value::Int2(n) => Ok(*n as i32),
                Value::Int4(n) => Ok(*n),
                Value::Int8(n) => Ok(*n as i32),
                Value::Null => Err(Error::query_execution(format!(
                    "MAKE_TIMESTAMP: NULL not allowed for {}",
                    name
                ))),
                other => Err(Error::query_execution(format!(
                    "MAKE_TIMESTAMP: {} must be integer, got {:?}",
                    name, other
                ))),
            }
        };
        let year = to_i32(y, "year")?;
        let month = to_i32(mo, "month")? as u32;
        let day = to_i32(d, "day")? as u32;
        let hour = to_i32(h, "hour")? as u32;
        let minute = to_i32(mi, "minute")? as u32;
        let secs: f64 = match s {
            Value::Int2(n) => *n as f64,
            Value::Int4(n) => *n as f64,
            Value::Int8(n) => *n as f64,
            Value::Float4(f) => *f as f64,
            Value::Float8(f) => *f,
            Value::Null => return Err(Error::query_execution("MAKE_TIMESTAMP: NULL second")),
            other => {
                return Err(Error::query_execution(format!(
                    "MAKE_TIMESTAMP: sec must be numeric, got {:?}",
                    other
                )))
            }
        };
        let whole = secs.trunc() as u32;
        let nanos = ((secs - secs.trunc()) * 1e9) as u32;
        let date = chrono::NaiveDate::from_ymd_opt(year, month, day).ok_or_else(|| {
            Error::query_execution(format!("MAKE_TIMESTAMP: invalid date ({}, {}, {})", year, month, day))
        })?;
        let time = chrono::NaiveTime::from_hms_nano_opt(hour, minute, whole, nanos).ok_or_else(|| {
            Error::query_execution(format!("MAKE_TIMESTAMP: invalid time ({}:{}:{})", hour, minute, secs))
        })?;
        Ok(Value::Timestamp(date.and_time(time).and_utc()))
    }

    /// `AGE(timestamp1, timestamp2)` — interval between two timestamps
    /// (`t1 - t2`). Single-argument form uses the current timestamp as
    /// `t1`. Result is a microsecond-precision `Interval`.
    fn func_age(&self, args: &[Value]) -> Result<Value> {
        let (a, b) = match args.len() {
            1 => {
                let arg = args.first().expect("len 1");
                if matches!(arg, Value::Null) {
                    return Ok(Value::Null);
                }
                (Value::Timestamp(chrono::Utc::now()), arg.clone())
            }
            2 => {
                let lhs = args.first().expect("len 2");
                let rhs = args.get(1).expect("len 2");
                if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
                    return Ok(Value::Null);
                }
                (lhs.clone(), rhs.clone())
            }
            _ => return Err(Error::query_execution("AGE requires 1 or 2 arguments")),
        };
        let lhs_ndt = Self::value_to_naive_datetime(&a)?;
        let rhs_ndt = Self::value_to_naive_datetime(&b)?;
        let delta = lhs_ndt.and_utc().timestamp_micros() - rhs_ndt.and_utc().timestamp_micros();
        Ok(Value::Interval(delta))
    }

    /// DATE(timestamp) — extract the date part from a timestamp.
    fn func_date_extract(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("DATE() requires exactly 1 argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let d = Self::value_to_naive_date(arg)?;
        Ok(Value::Date(d))
    }

    /// `EXTRACT(<field> FROM <timestamp|date|interval>)` — the planner
    /// lowers this into a call to `__extract_<field>(expr)` so we can
    /// dispatch here with all the normal function-evaluation
    /// machinery (null propagation, type inference).
    ///
    /// Returns `Float8` for `Epoch` / sub-second fields (matching
    /// Postgres' `double precision` output) and `Int4` for calendar
    /// fields (year, month, day, hour, minute, dow, doy, week, quarter).
    fn extract_field(field: &str, args: &[Value]) -> Result<Value> {
        use chrono::{Datelike, Timelike};
        let [arg] = args else {
            return Err(Error::query_execution(format!(
                "EXTRACT({field}) requires exactly one argument"
            )));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }

        // EPOCH is the one field that works on any temporal type
        // (timestamp, date, interval) and returns Float8 (seconds).
        if field == "epoch" {
            let secs = match arg {
                Value::Timestamp(ts) => ts.timestamp() as f64 + ts.timestamp_subsec_nanos() as f64 / 1e9,
                Value::Date(d) => d
                    .and_hms_opt(0, 0, 0)
                    .map(|dt| dt.and_utc().timestamp() as f64)
                    .unwrap_or(0.0),
                Value::Time(t) => (t.num_seconds_from_midnight() as f64) + (t.nanosecond() as f64) / 1e9,
                Value::Interval(us) => *us as f64 / 1e6,
                Value::Int8(n) => *n as f64, // treat as unix seconds
                Value::Int4(n) => *n as f64,
                Value::String(s) => Self::value_to_naive_datetime(&Value::String(s.clone()))?
                    .and_utc()
                    .timestamp() as f64,
                _ => {
                    return Err(Error::query_execution(format!(
                        "EXTRACT(EPOCH) does not accept {:?}",
                        arg
                    )))
                }
            };
            return Ok(Value::Float8(secs));
        }

        // Interval extraction: components measured as ints.
        if let Value::Interval(us) = arg {
            let total_secs = (*us as i64) / 1_000_000;
            return Ok(Value::Int4(match field {
                "year" | "years" => (total_secs / (365 * 24 * 3600)) as i32,
                "month" | "months" => ((total_secs / (30 * 24 * 3600)) % 12) as i32,
                "day" | "days" => (total_secs / (24 * 3600)) as i32,
                "hour" | "hours" => ((total_secs / 3600) % 24) as i32,
                "minute" | "minutes" => ((total_secs / 60) % 60) as i32,
                "second" | "seconds" => (total_secs % 60) as i32,
                _ => {
                    return Err(Error::query_execution(format!(
                        "EXTRACT({field}) from interval not supported"
                    )))
                }
            }));
        }

        // Date / timestamp / string: dispatch on field.
        let ndt = Self::value_to_naive_datetime(arg)?;
        let out = match field {
            "year" | "years" => ndt.year(),
            "month" | "months" => ndt.month() as i32,
            "day" | "days" => ndt.day() as i32,
            "hour" | "hours" => ndt.hour() as i32,
            "minute" | "minutes" => ndt.minute() as i32,
            "second" | "seconds" => ndt.second() as i32,
            "dow" => ndt.weekday().num_days_from_sunday() as i32,
            "isodow" => ndt.weekday().number_from_monday() as i32,
            "doy" => ndt.ordinal() as i32,
            "week" => ndt.iso_week().week() as i32,
            "quarter" => ((ndt.month() - 1) / 3 + 1) as i32,
            "decade" => ndt.year() / 10,
            "century" => (ndt.year() - 1) / 100 + 1,
            "millennium" => (ndt.year() - 1) / 1000 + 1,
            "millisecond" | "milliseconds" => {
                return Ok(Value::Float8(ndt.second() as f64 + ndt.nanosecond() as f64 / 1e6))
            }
            "microsecond" | "microseconds" => {
                return Ok(Value::Float8(ndt.second() as f64 * 1e6 + ndt.nanosecond() as f64 / 1e3))
            }
            _ => return Err(Error::query_execution(format!("EXTRACT({field}) is not supported"))),
        };
        Ok(Value::Int4(out))
    }

    /// YEAR(date) — extract the year from a date/timestamp. Returns Int4.
    fn func_year(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("YEAR() requires exactly 1 argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let d = Self::value_to_naive_date(arg)?;
        Ok(Value::Int4(d.year()))
    }

    /// MONTH(date) — extract the month (1-12) from a date/timestamp. Returns Int4.
    fn func_month(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("MONTH() requires exactly 1 argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let d = Self::value_to_naive_date(arg)?;
        Ok(Value::Int4(d.month() as i32))
    }

    /// DAY(date) / DAYOFMONTH(date) — extract the day (1-31). Returns Int4.
    fn func_day(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("DAY() requires exactly 1 argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let d = Self::value_to_naive_date(arg)?;
        Ok(Value::Int4(d.day() as i32))
    }

    /// Parse an interval from the second argument of DATE_ADD/DATE_SUB.
    ///
    /// Accepts either:
    ///  - `Value::Interval(micros)` (already parsed by planner)
    ///  - `Value::String("INTERVAL N UNIT")` or just `Value::String("N")`
    ///    paired with an optional third argument for the unit
    ///  - A numeric value (N) with a third argument for the unit string
    fn parse_date_add_interval(args: &[Value]) -> Result<(i64, String)> {
        let interval_arg = args
            .get(1)
            .ok_or_else(|| Error::query_execution("DATE_ADD/DATE_SUB requires at least 2 arguments"))?;
        let unit_arg = args.get(2);

        // Case 1: Second arg is an Interval value (microseconds)
        if let Value::Interval(micros) = interval_arg {
            return Ok((*micros, String::new()));
        }

        // Case 2: Second arg is a string like "INTERVAL 1 DAY" or just the amount
        if let Value::String(s) = interval_arg {
            let trimmed = s.trim();
            // Try parsing "INTERVAL N UNIT" format
            let stripped = trimmed
                .strip_prefix("INTERVAL ")
                .or_else(|| trimmed.strip_prefix("interval "));
            if let Some(rest) = stripped {
                let parts: Vec<&str> = rest.split_whitespace().collect();
                if let (Some(amt_str), Some(unit_str)) = (parts.first(), parts.get(1)) {
                    let amount: i64 = amt_str
                        .parse()
                        .map_err(|_| Error::query_execution(format!("Invalid interval amount: {}", amt_str)))?;
                    return Ok((amount, unit_str.to_uppercase()));
                }
            }
            // Try parsing a plain number with a third argument for the unit
            if let Ok(amount) = trimmed.parse::<i64>() {
                let unit = match unit_arg {
                    Some(Value::String(u)) => u.to_uppercase(),
                    _ => "DAY".to_string(),
                };
                return Ok((amount, unit));
            }
        }

        // Case 3: Second arg is numeric (the interval amount), third is the unit
        let amount = match interval_arg {
            Value::Int2(n) => i64::from(*n),
            Value::Int4(n) => i64::from(*n),
            Value::Int8(n) => *n,
            Value::Float8(f) => *f as i64,
            _ => {
                return Err(Error::query_execution(
                    "DATE_ADD/DATE_SUB second argument must be an interval, number, or string",
                ))
            }
        };
        let unit = match unit_arg {
            Some(Value::String(u)) => u.to_uppercase(),
            _ => "DAY".to_string(),
        };
        Ok((amount, unit))
    }

    /// Apply an interval (amount, unit) to a `NaiveDateTime`, returning a new datetime.
    /// `sign` is 1 for DATE_ADD and -1 for DATE_SUB.
    fn apply_interval(ndt: chrono::NaiveDateTime, amount: i64, unit: &str, sign: i64) -> Result<chrono::NaiveDateTime> {
        let signed = amount * sign;
        match unit {
            "SECOND" => Ok(ndt + chrono::Duration::seconds(signed)),
            "MINUTE" => Ok(ndt + chrono::Duration::minutes(signed)),
            "HOUR" => Ok(ndt + chrono::Duration::hours(signed)),
            "DAY" => Ok(ndt + chrono::Duration::days(signed)),
            "WEEK" => Ok(ndt + chrono::Duration::weeks(signed)),
            "MONTH" => {
                // Month arithmetic: shift the month, clamping the day if needed
                let total_months = i64::from(ndt.year()) * 12 + i64::from(ndt.month0() as i32) + signed;
                let new_year = (total_months / 12) as i32;
                let new_month0 = total_months.rem_euclid(12) as u32;
                let new_month = new_month0 + 1;
                let max_day = Self::days_in_month(new_year, new_month);
                let new_day = ndt.day().min(max_day);
                chrono::NaiveDate::from_ymd_opt(new_year, new_month, new_day)
                    .and_then(|d| d.and_hms_opt(ndt.hour(), ndt.minute(), ndt.second()))
                    .ok_or_else(|| Error::query_execution("Date overflow in MONTH interval"))
            }
            "YEAR" => {
                let new_year = ndt.year() + signed as i32;
                let max_day = Self::days_in_month(new_year, ndt.month());
                let new_day = ndt.day().min(max_day);
                chrono::NaiveDate::from_ymd_opt(new_year, ndt.month(), new_day)
                    .and_then(|d| d.and_hms_opt(ndt.hour(), ndt.minute(), ndt.second()))
                    .ok_or_else(|| Error::query_execution("Date overflow in YEAR interval"))
            }
            "" => {
                // Interval was already in microseconds; apply directly
                Ok(ndt + chrono::Duration::microseconds(amount * sign))
            }
            _ => Err(Error::query_execution(format!("Unsupported interval unit: {}", unit))),
        }
    }

    /// Return the number of days in a given month.
    fn days_in_month(year: i32, month: u32) -> u32 {
        match month {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 => {
                if (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0) {
                    29
                } else {
                    28
                }
            }
            _ => 30,
        }
    }

    /// DATE_ADD(date, INTERVAL n unit) — add an interval to a date/timestamp.
    fn func_date_add(&self, args: &[Value]) -> Result<Value> {
        if args.len() < 2 || args.len() > 3 {
            return Err(Error::query_execution(
                "DATE_ADD requires 2 or 3 arguments: DATE_ADD(date, interval [, unit])",
            ));
        }
        let date_arg = args
            .first()
            .ok_or_else(|| Error::query_execution("DATE_ADD requires a date argument"))?;
        let interval_arg = args
            .get(1)
            .ok_or_else(|| Error::query_execution("DATE_ADD requires an interval argument"))?;
        if matches!(date_arg, Value::Null) || matches!(interval_arg, Value::Null) {
            return Ok(Value::Null);
        }
        let ndt = Self::value_to_naive_datetime(date_arg)?;
        let (amount, unit) = Self::parse_date_add_interval(args)?;
        let result = Self::apply_interval(ndt, amount, &unit, 1)?;
        Ok(Value::Timestamp(chrono::DateTime::from_naive_utc_and_offset(
            result, Utc,
        )))
    }

    /// DATE_SUB(date, INTERVAL n unit) — subtract an interval from a date/timestamp.
    fn func_date_sub(&self, args: &[Value]) -> Result<Value> {
        if args.len() < 2 || args.len() > 3 {
            return Err(Error::query_execution(
                "DATE_SUB requires 2 or 3 arguments: DATE_SUB(date, interval [, unit])",
            ));
        }
        let date_arg = args
            .first()
            .ok_or_else(|| Error::query_execution("DATE_SUB requires a date argument"))?;
        let interval_arg = args
            .get(1)
            .ok_or_else(|| Error::query_execution("DATE_SUB requires an interval argument"))?;
        if matches!(date_arg, Value::Null) || matches!(interval_arg, Value::Null) {
            return Ok(Value::Null);
        }
        let ndt = Self::value_to_naive_datetime(date_arg)?;
        let (amount, unit) = Self::parse_date_add_interval(args)?;
        let result = Self::apply_interval(ndt, amount, &unit, -1)?;
        Ok(Value::Timestamp(chrono::DateTime::from_naive_utc_and_offset(
            result, Utc,
        )))
    }

    /// DATEDIFF(date1, date2) — returns integer number of days between two dates.
    fn func_datediff(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("DATEDIFF requires exactly 2 arguments"));
        };
        if matches!(a, Value::Null) || matches!(b, Value::Null) {
            return Ok(Value::Null);
        }
        let d1 = Self::value_to_naive_date(a)?;
        let d2 = Self::value_to_naive_date(b)?;
        let diff = (d1 - d2).num_days();
        #[allow(clippy::cast_possible_truncation)]
        Ok(Value::Int4(diff as i32))
    }

    /// TIMESTAMPDIFF(unit, start, end) — returns integer difference in specified unit.
    fn func_timestampdiff(&self, args: &[Value]) -> Result<Value> {
        let [unit_arg, start_arg, end_arg] = args else {
            return Err(Error::query_execution(
                "TIMESTAMPDIFF requires exactly 3 arguments: TIMESTAMPDIFF(unit, start, end)",
            ));
        };
        let unit = match unit_arg {
            Value::String(s) => s.to_uppercase(),
            Value::Null => return Ok(Value::Null),
            _ => {
                return Err(Error::query_execution(
                    "TIMESTAMPDIFF first argument must be a unit string (SECOND, MINUTE, HOUR, DAY, MONTH, YEAR)",
                ))
            }
        };
        if matches!(start_arg, Value::Null) || matches!(end_arg, Value::Null) {
            return Ok(Value::Null);
        }
        let start = Self::value_to_naive_datetime(start_arg)?;
        let end = Self::value_to_naive_datetime(end_arg)?;
        let diff = match unit.as_str() {
            "SECOND" => (end - start).num_seconds(),
            "MINUTE" => (end - start).num_minutes(),
            "HOUR" => (end - start).num_hours(),
            "DAY" => (end - start).num_days(),
            "WEEK" => (end - start).num_weeks(),
            "MONTH" => {
                let months_end = i64::from(end.year()) * 12 + i64::from(end.month0() as i32);
                let months_start = i64::from(start.year()) * 12 + i64::from(start.month0() as i32);
                months_end - months_start
            }
            "YEAR" => i64::from(end.year() - start.year()),
            _ => {
                return Err(Error::query_execution(format!(
                    "TIMESTAMPDIFF unsupported unit: {}. Use SECOND, MINUTE, HOUR, DAY, MONTH, or YEAR",
                    unit
                )))
            }
        };
        #[allow(clippy::cast_possible_truncation)]
        Ok(Value::Int8(diff))
    }

    /// UNIX_TIMESTAMP() — returns seconds since epoch (no args = now).
    /// UNIX_TIMESTAMP(date) — converts a date/timestamp to seconds since epoch.
    fn func_unix_timestamp(&self, args: &[Value]) -> Result<Value> {
        if args.is_empty() {
            return Ok(Value::Int8(Utc::now().timestamp()));
        }
        let [arg] = args else {
            return Err(Error::query_execution("UNIX_TIMESTAMP requires 0 or 1 arguments"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let ndt = Self::value_to_naive_datetime(arg)?;
        let ts: chrono::DateTime<Utc> = chrono::DateTime::from_naive_utc_and_offset(ndt, Utc);
        Ok(Value::Int8(ts.timestamp()))
    }

    /// FROM_UNIXTIME(timestamp) — converts Unix timestamp (seconds) to datetime string.
    fn func_from_unixtime(&self, args: &[Value]) -> Result<Value> {
        if args.is_empty() || args.len() > 2 {
            return Err(Error::query_execution(
                "FROM_UNIXTIME requires 1 or 2 arguments: FROM_UNIXTIME(unix_ts [, format])",
            ));
        }
        let ts_arg = args
            .first()
            .ok_or_else(|| Error::query_execution("FROM_UNIXTIME requires an argument"))?;
        if matches!(ts_arg, Value::Null) {
            return Ok(Value::Null);
        }
        let epoch = match ts_arg {
            Value::Int2(n) => i64::from(*n),
            Value::Int4(n) => i64::from(*n),
            Value::Int8(n) => *n,
            Value::Float8(f) => *f as i64,
            Value::String(s) => s
                .parse::<i64>()
                .map_err(|_| Error::query_execution(format!("Invalid unix timestamp: {}", s)))?,
            _ => return Err(Error::query_execution("FROM_UNIXTIME argument must be numeric")),
        };
        let dt = chrono::DateTime::from_timestamp(epoch, 0)
            .ok_or_else(|| Error::query_execution(format!("Invalid unix timestamp: {}", epoch)))?;
        if let Some(fmt_arg) = args.get(1) {
            // Optional format string (MySQL syntax)
            if matches!(fmt_arg, Value::Null) {
                return Ok(Value::Null);
            }
            let format_str = match fmt_arg {
                Value::String(s) => s,
                _ => return Err(Error::query_execution("FROM_UNIXTIME format must be a string")),
            };
            let chrono_fmt = Self::mysql_format_to_chrono(format_str);
            Ok(Value::String(dt.naive_utc().format(&chrono_fmt).to_string()))
        } else {
            Ok(Value::Timestamp(dt))
        }
    }

    // ---- MySQL string functions ----

    /// LOCATE(substr, str [, pos]) — find position of substring (1-indexed, 0 if not found).
    fn func_locate(&self, args: &[Value]) -> Result<Value> {
        if args.len() < 2 || args.len() > 3 {
            return Err(Error::query_execution(
                "LOCATE requires 2 or 3 arguments: LOCATE(substr, str [, pos])",
            ));
        }
        let needle_arg = args
            .first()
            .ok_or_else(|| Error::query_execution("LOCATE requires arguments"))?;
        let haystack_arg = args
            .get(1)
            .ok_or_else(|| Error::query_execution("LOCATE requires 2 arguments"))?;
        if matches!(needle_arg, Value::Null) || matches!(haystack_arg, Value::Null) {
            return Ok(Value::Null);
        }
        let needle = match needle_arg {
            Value::String(s) => s.as_str(),
            _ => return Err(Error::query_execution("LOCATE first argument must be a string")),
        };
        let haystack = match haystack_arg {
            Value::String(s) => s.as_str(),
            _ => return Err(Error::query_execution("LOCATE second argument must be a string")),
        };
        // Optional starting position (1-indexed)
        let start_pos = if let Some(pos_arg) = args.get(2) {
            match pos_arg {
                Value::Null => return Ok(Value::Null),
                Value::Int2(n) => (*n as usize).saturating_sub(1),
                Value::Int4(n) => (*n as usize).saturating_sub(1),
                Value::Int8(n) => (*n as usize).saturating_sub(1),
                _ => return Err(Error::query_execution("LOCATE third argument must be an integer")),
            }
        } else {
            0
        };
        if start_pos >= haystack.len() {
            return Ok(Value::Int4(0));
        }
        // Use .get() to safely slice the haystack
        let search_region = haystack.get(start_pos..).unwrap_or("");
        match search_region.find(needle) {
            Some(pos) => Ok(Value::Int4((pos + start_pos + 1) as i32)), // 1-indexed
            None => Ok(Value::Int4(0)),
        }
    }

    /// INSTR(str, substr) — same as LOCATE but with reversed argument order.
    fn func_instr(&self, args: &[Value]) -> Result<Value> {
        let [str_arg, substr_arg] = args else {
            return Err(Error::query_execution("INSTR requires exactly 2 arguments"));
        };
        // INSTR(str, substr) is LOCATE(substr, str), so swap args
        let swapped = [substr_arg.clone(), str_arg.clone()];
        self.func_locate(&swapped)
    }

    /// Shared body of `jsonb_extract_path` / `json_extract_path` and their
    /// `_text` variants: resolve the first argument to a JSON document and walk
    /// the remaining arguments as a path.
    ///
    /// `Ok(None)` means "no such path" (→ SQL NULL), never an error. The walk
    /// itself is [`json_path_extract`], which the `#>` / `#>>` operators use
    /// too — one traversal, one set of semantics, so the function form and the
    /// operator form cannot drift apart.
    fn jsonb_extract_path_value(&self, args: &[Value]) -> Result<Option<serde_json::Value>> {
        let (first, rest) = args
            .split_first()
            .ok_or_else(|| Error::query_execution("jsonb_extract_path requires at least one argument"))?;

        let json_str = match first {
            Value::Json(j) | Value::String(j) => j,
            Value::Null => return Ok(None),
            _ => return Err(Error::query_execution("First argument must be JSON")),
        };

        // Parse the JSON string
        let root: serde_json::Value =
            serde_json::from_str(json_str).map_err(|e| Error::sql_state("22P02", format!("Invalid JSON: {}", e)))?;

        json_path_extract(root, rest)
    }

    /// jsonb_extract_path(json, path_elements...)
    /// Extract JSON sub-object at the specified path
    fn jsonb_extract_path(&self, args: &[Value]) -> Result<Value> {
        match self.jsonb_extract_path_value(args)? {
            Some(found) => Ok(Value::Json(found.to_string())),
            None => Ok(Value::Null),
        }
    }

    /// jsonb_extract_path_text(json, path_elements...)
    /// Extract JSON sub-object at the specified path as text
    fn jsonb_extract_path_text(&self, args: &[Value]) -> Result<Value> {
        match self.jsonb_extract_path_value(args)? {
            Some(found) => Ok(json_value_as_text(&found)),
            None => Ok(Value::Null),
        }
    }

    /// jsonb_array_elements(json)
    /// Expands JSON array to set of JSON values (returns first element for now)
    fn jsonb_array_elements(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution(
                "jsonb_array_elements requires exactly one argument",
            ));
        };

        let json_str = match arg {
            Value::Json(j) | Value::String(j) => j,
            Value::Null => return Ok(Value::Null),
            _ => return Err(Error::query_execution("Argument must be JSON")),
        };

        // Parse JSON string to serde_json::Value
        let json_val: serde_json::Value =
            serde_json::from_str(json_str).map_err(|e| Error::sql_state("22P02", format!("Invalid JSON: {}", e)))?;

        if let Some(arr) = json_val.as_array() {
            if let Some(first) = arr.first() {
                Ok(Value::Json(first.to_string()))
            } else {
                Ok(Value::Null)
            }
        } else {
            Err(Error::query_execution("Argument must be a JSON array"))
        }
    }

    /// jsonb_array_elements_text(json)
    /// Expands JSON array to set of text values
    fn jsonb_array_elements_text(&self, args: &[Value]) -> Result<Value> {
        let result = self.jsonb_array_elements(args)?;
        match result {
            Value::Json(json_str) => {
                // Parse the JSON string to extract text value
                let json_val: serde_json::Value = serde_json::from_str(&json_str)
                    .map_err(|e| Error::query_execution(format!("Invalid JSON: {}", e)))?;

                match json_val {
                    serde_json::Value::String(s) => Ok(Value::String(s)),
                    _ => Ok(Value::String(json_val.to_string())),
                }
            }
            other => Ok(other),
        }
    }

    /// jsonb_object_keys(json)
    /// Returns set of keys in the JSON object (returns array for now)
    fn jsonb_object_keys(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution(
                "jsonb_object_keys requires exactly one argument",
            ));
        };

        let json_str = match arg {
            Value::Json(j) | Value::String(j) => j,
            Value::Null => return Ok(Value::Null),
            _ => return Err(Error::query_execution("Argument must be JSON")),
        };

        // Parse JSON string to serde_json::Value
        let json_val: serde_json::Value =
            serde_json::from_str(json_str).map_err(|e| Error::sql_state("22P02", format!("Invalid JSON: {}", e)))?;

        if let Some(obj) = json_val.as_object() {
            let keys: Vec<Value> = obj.keys().map(|k| Value::String(k.clone())).collect();
            Ok(Value::Array(keys))
        } else {
            Err(Error::query_execution("Argument must be a JSON object"))
        }
    }

    /// jsonb_array_length(json)
    /// Returns the number of elements in the JSON array
    fn jsonb_array_length(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution(
                "jsonb_array_length requires exactly one argument",
            ));
        };

        let json_str = match arg {
            Value::Json(j) | Value::String(j) => j,
            Value::Null => return Ok(Value::Null),
            _ => return Err(Error::query_execution("Argument must be JSON")),
        };

        // Parse JSON string to serde_json::Value
        let json_val: serde_json::Value =
            serde_json::from_str(json_str).map_err(|e| Error::sql_state("22P02", format!("Invalid JSON: {}", e)))?;

        if let Some(arr) = json_val.as_array() {
            Ok(Value::Int4(arr.len() as i32))
        } else {
            Err(Error::query_execution("Argument must be a JSON array"))
        }
    }

    /// jsonb_typeof(json)
    /// Returns the type of the JSON value as text
    fn jsonb_typeof(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("jsonb_typeof requires exactly one argument"));
        };

        let json_str = match arg {
            Value::Json(j) | Value::String(j) => j,
            Value::Null => return Ok(Value::String("null".to_string())),
            _ => return Err(Error::query_execution("Argument must be JSON")),
        };

        // Parse JSON string to serde_json::Value
        let json_val: serde_json::Value =
            serde_json::from_str(json_str).map_err(|e| Error::sql_state("22P02", format!("Invalid JSON: {}", e)))?;

        let type_name = match json_val {
            serde_json::Value::Null => "null",
            serde_json::Value::Bool(_) => "boolean",
            serde_json::Value::Number(_) => "number",
            serde_json::Value::String(_) => "string",
            serde_json::Value::Array(_) => "array",
            serde_json::Value::Object(_) => "object",
        };

        Ok(Value::String(type_name.to_string()))
    }

    /// jsonb_path_query(json, path [, vars [, silent]])
    /// SQL/JSON path query (scalar fallback; top-level SELECT/FROM uses TableFunction SRF).
    fn jsonb_path_query(&self, args: &[Value]) -> Result<Value> {
        let Some((items, _)) = crate::sql::json_sql_std::eval_pg_jsonpath_items(args, "jsonb_path_query")? else {
            return Ok(Value::Null);
        };
        Ok(items
            .into_iter()
            .next()
            .map_or(Value::Null, |v| Value::Json(v.to_string())))
    }

    /// jsonb_path_query_array(target, path [, vars [, silent]])
    /// Query JSON using path and return results as an array
    fn jsonb_path_query_array(&self, args: &[Value]) -> Result<Value> {
        let Some((items, _)) = crate::sql::json_sql_std::eval_pg_jsonpath_items(args, "jsonb_path_query_array")? else {
            return Ok(Value::Null);
        };
        Ok(Value::Array(
            items.into_iter().map(|v| Value::Json(v.to_string())).collect(),
        ))
    }

    /// jsonb_path_query_first(target, path [, vars [, silent]])
    /// Query JSON using path and return first result
    fn jsonb_path_query_first(&self, args: &[Value]) -> Result<Value> {
        let Some((items, _)) = crate::sql::json_sql_std::eval_pg_jsonpath_items(args, "jsonb_path_query_first")? else {
            return Ok(Value::Null);
        };
        Ok(items
            .into_iter()
            .next()
            .map_or(Value::Null, |v| Value::Json(v.to_string())))
    }

    /// jsonb_path_exists(target, path [, vars [, silent]])
    /// Check if path exists in JSON
    fn jsonb_path_exists(&self, args: &[Value]) -> Result<Value> {
        let Some((items, _)) = crate::sql::json_sql_std::eval_pg_jsonpath_items(args, "jsonb_path_exists")? else {
            return Ok(Value::Null);
        };
        Ok(Value::Boolean(!items.is_empty()))
    }

    /// jsonb_path_match(target, path [, vars [, silent]])
    /// Check if path returns a single boolean predicate result
    fn jsonb_path_match(&self, args: &[Value]) -> Result<Value> {
        let Some((items, silent)) = crate::sql::json_sql_std::eval_pg_jsonpath_items(args, "jsonb_path_match")? else {
            return Ok(Value::Null);
        };
        match items.as_slice() {
            [] | [serde_json::Value::Null] => Ok(Value::Null),
            [serde_json::Value::Bool(b)] => Ok(Value::Boolean(*b)),
            _ => {
                if silent {
                    Ok(Value::Null)
                } else {
                    Err(Error::sql_state("22032", "single boolean result is expected"))
                }
            }
        }
    }

    /// jsonb_pretty(json)
    /// Pretty print JSON
    fn jsonb_pretty(&self, args: &[Value]) -> Result<Value> {
        let first = args
            .first()
            .ok_or_else(|| Error::query_execution("jsonb_pretty requires an argument"))?;

        let json_str = match first {
            Value::Json(j) | Value::String(j) => j,
            Value::Null => return Ok(Value::Null),
            _ => return Err(Error::query_execution("Argument must be JSON")),
        };

        let json: serde_json::Value =
            serde_json::from_str(json_str).map_err(|e| Error::sql_state("22P02", format!("Invalid JSON: {}", e)))?;

        let pretty = serde_json::to_string_pretty(&json)
            .map_err(|e| Error::query_execution(format!("Failed to format JSON: {}", e)))?;

        Ok(Value::String(pretty))
    }

    /// jsonb_strip_nulls(json)
    /// Remove null values from JSON
    fn jsonb_strip_nulls(&self, args: &[Value]) -> Result<Value> {
        let first = args
            .first()
            .ok_or_else(|| Error::query_execution("jsonb_strip_nulls requires an argument"))?;

        let json_str = match first {
            Value::Json(j) | Value::String(j) => j,
            Value::Null => return Ok(Value::Null),
            _ => return Err(Error::query_execution("Argument must be JSON")),
        };

        let json: serde_json::Value =
            serde_json::from_str(json_str).map_err(|e| Error::sql_state("22P02", format!("Invalid JSON: {}", e)))?;

        fn strip_nulls(val: serde_json::Value) -> serde_json::Value {
            match val {
                serde_json::Value::Object(map) => {
                    let new_map: serde_json::Map<String, serde_json::Value> = map
                        .into_iter()
                        .filter(|(_, v)| !v.is_null())
                        .map(|(k, v)| (k, strip_nulls(v)))
                        .collect();
                    serde_json::Value::Object(new_map)
                }
                serde_json::Value::Array(arr) => serde_json::Value::Array(arr.into_iter().map(strip_nulls).collect()),
                other => other,
            }
        }

        let stripped = strip_nulls(json);
        Ok(Value::Json(stripped.to_string()))
    }

    /// jsonb_build_object(key1, val1, key2, val2, ...)
    /// Constructs a JSONB object from alternating key-value pairs
    fn jsonb_build_object(&self, args: &[Value]) -> Result<Value> {
        if args.len() % 2 != 0 {
            return Err(Error::query_execution(
                "jsonb_build_object requires an even number of arguments (key-value pairs)",
            ));
        }

        let mut obj = serde_json::Map::new();

        for pair in args.chunks(2) {
            let key_val = pair
                .first()
                .ok_or_else(|| Error::query_execution("Missing key in jsonb_build_object"))?;
            let value = pair
                .get(1)
                .ok_or_else(|| Error::query_execution("Missing value in jsonb_build_object"))?;

            // Convert key to string
            let key = match key_val {
                Value::String(s) => s.clone(),
                Value::Null => continue, // Skip null keys
                other => other.to_string().trim_matches('\'').to_string(),
            };

            // Convert value to serde_json::Value
            let json_val = match value {
                Value::Null => serde_json::json!(null),
                Value::Boolean(b) => serde_json::json!(b),
                Value::Int2(i) => serde_json::json!(i),
                Value::Int4(i) => serde_json::json!(i),
                Value::Int8(i) => serde_json::json!(i),
                Value::Float4(f) => serde_json::json!(f),
                Value::Float8(f) => serde_json::json!(f),
                Value::Numeric(n) => {
                    // JSON has no NaN/±Infinity; PG renders numeric specials as
                    // JSON strings ("NaN" etc.), so check for them before the
                    // f64 parse (which would otherwise succeed and collapse to
                    // a JSON null).
                    if crate::sql::numeric_special::is_special(n) {
                        serde_json::json!(n.as_str())
                    } else if let Ok(num) = n.parse::<f64>() {
                        serde_json::json!(num)
                    } else {
                        serde_json::json!(n.as_str())
                    }
                }
                Value::String(s) => serde_json::json!(s),
                Value::Bytes(b) => {
                    // Encode bytes as hex string
                    let hex: String = b.iter().fold(String::new(), |mut acc, byte| {
                        use std::fmt::Write;
                        let _ = write!(acc, "{:02x}", byte);
                        acc
                    });
                    serde_json::json!(hex)
                }
                Value::Uuid(u) => serde_json::json!(u.to_string()),
                Value::Timestamp(ts) => serde_json::json!(ts.to_rfc3339()),
                Value::Date(d) => serde_json::json!(d.format("%Y-%m-%d").to_string()),
                Value::Time(t) => serde_json::json!(t.format("%H:%M:%S%.f").to_string()),
                Value::Json(j) => {
                    // Parse JSON string
                    serde_json::from_str(j).unwrap_or_else(|_| serde_json::json!(j.as_str()))
                }
                Value::Array(arr) => {
                    // Convert array to JSON array
                    let json_arr: Vec<serde_json::Value> = arr
                        .iter()
                        .map(|v| match v {
                            Value::Null => serde_json::json!(null),
                            Value::Boolean(b) => serde_json::json!(b),
                            Value::Int2(i) => serde_json::json!(i),
                            Value::Int4(i) => serde_json::json!(i),
                            Value::Int8(i) => serde_json::json!(i),
                            Value::Float4(f) => serde_json::json!(f),
                            Value::Float8(f) => serde_json::json!(f),
                            Value::String(s) => serde_json::json!(s),
                            _ => serde_json::json!(v.to_string()),
                        })
                        .collect();
                    serde_json::json!(json_arr)
                }
                Value::Vector(_) => {
                    // Convert vector to JSON array
                    return Err(Error::query_execution(
                        "Vector type not supported in jsonb_build_object",
                    ));
                }
                // Storage references (should be resolved before reaching here)
                Value::DictRef { dict_id } => serde_json::json!(format!("dict:{}", dict_id)),
                Value::CasRef { hash } => serde_json::json!(format!("cas:{}", hex::encode(hash))),
                Value::ColumnarRef => serde_json::json!("columnar_ref"),
                Value::PgScalar(s) => serde_json::json!(s.0.to_pg_text()),
                Value::Interval(iv) => serde_json::json!(format!("{} microseconds", iv)),
            };

            obj.insert(key, json_val);
        }

        Ok(Value::Json(serde_json::Value::Object(obj).to_string()))
    }

    /// jsonb_build_array(val1, val2, ...)
    /// Constructs a JSONB array from individual values
    fn jsonb_build_array(&self, args: &[Value]) -> Result<Value> {
        let mut arr = Vec::new();

        for value in args {
            let json_val = match value {
                Value::Null => serde_json::json!(null),
                Value::Boolean(b) => serde_json::json!(b),
                Value::Int2(i) => serde_json::json!(i),
                Value::Int4(i) => serde_json::json!(i),
                Value::Int8(i) => serde_json::json!(i),
                Value::Float4(f) => serde_json::json!(f),
                Value::Float8(f) => serde_json::json!(f),
                Value::Numeric(n) => {
                    // JSON has no NaN/±Infinity; PG renders numeric specials as
                    // JSON strings, so check before the f64 parse (which would
                    // otherwise succeed and collapse them to a JSON null).
                    if crate::sql::numeric_special::is_special(n) {
                        serde_json::json!(n.as_str())
                    } else if let Ok(num) = n.parse::<f64>() {
                        serde_json::json!(num)
                    } else {
                        serde_json::json!(n.as_str())
                    }
                }
                Value::String(s) => serde_json::json!(s),
                Value::Bytes(b) => {
                    let hex: String = b.iter().fold(String::new(), |mut acc, byte| {
                        use std::fmt::Write;
                        let _ = write!(acc, "{:02x}", byte);
                        acc
                    });
                    serde_json::json!(hex)
                }
                Value::Uuid(u) => serde_json::json!(u.to_string()),
                Value::Timestamp(ts) => serde_json::json!(ts.to_rfc3339()),
                Value::Date(d) => serde_json::json!(d.format("%Y-%m-%d").to_string()),
                Value::Time(t) => serde_json::json!(t.format("%H:%M:%S%.f").to_string()),
                Value::Json(j) => serde_json::from_str(j).unwrap_or_else(|_| serde_json::json!(j.as_str())),
                Value::Array(inner) => {
                    let json_arr: Vec<serde_json::Value> = inner
                        .iter()
                        .map(|v| match v {
                            Value::Null => serde_json::json!(null),
                            Value::Boolean(b) => serde_json::json!(b),
                            Value::Int2(i) => serde_json::json!(i),
                            Value::Int4(i) => serde_json::json!(i),
                            Value::Int8(i) => serde_json::json!(i),
                            Value::Float4(f) => serde_json::json!(f),
                            Value::Float8(f) => serde_json::json!(f),
                            Value::String(s) => serde_json::json!(s),
                            _ => serde_json::json!(v.to_string()),
                        })
                        .collect();
                    serde_json::json!(json_arr)
                }
                Value::Vector(_) => {
                    return Err(Error::query_execution("Vector type not supported in jsonb_build_array"));
                }
                // Storage references (should be resolved before reaching here)
                Value::DictRef { dict_id } => serde_json::json!(format!("dict:{}", dict_id)),
                Value::CasRef { hash } => serde_json::json!(format!("cas:{}", hex::encode(hash))),
                Value::ColumnarRef => serde_json::json!("columnar_ref"),
                Value::PgScalar(s) => serde_json::json!(s.0.to_pg_text()),
                Value::Interval(iv) => serde_json::json!(format!("{} microseconds", iv)),
            };

            arr.push(json_val);
        }

        Ok(Value::Json(serde_json::json!(arr).to_string()))
    }

    /// jsonb_set(jsonb, path_array, new_value, [create_missing])
    /// Sets the value at the specified path in a JSONB object
    fn jsonb_set(&self, args: &[Value]) -> Result<Value> {
        if args.len() < 3 || args.len() > 4 {
            return Err(Error::query_execution(
                "jsonb_set requires 3 or 4 arguments: jsonb_set(target, path_array, new_value, [create_missing])",
            ));
        }

        let arg0 = args
            .get(0)
            .ok_or_else(|| Error::query_execution("jsonb_set: missing target"))?;
        let arg1 = args
            .get(1)
            .ok_or_else(|| Error::query_execution("jsonb_set: missing path"))?;
        let arg2 = args
            .get(2)
            .ok_or_else(|| Error::query_execution("jsonb_set: missing new_value"))?;

        let json_str = match arg0 {
            Value::Json(j) | Value::String(j) => j.clone(),
            Value::Null => return Ok(Value::Null),
            _ => return Err(Error::query_execution("First argument must be JSON")),
        };

        let path_arr = match arg1 {
            Value::Array(arr) => arr,
            _ => return Err(Error::query_execution("Second argument must be an array (path)")),
        };

        let create_missing = if let Some(arg3) = args.get(3) {
            match arg3 {
                Value::Boolean(b) => *b,
                _ => true,
            }
        } else {
            true
        };

        // Parse path elements
        let mut path = Vec::new();
        for elem in path_arr {
            match elem {
                Value::String(s) => path.push(s.clone()),
                Value::Int4(i) => path.push(i.to_string()),
                Value::Int8(i) => path.push(i.to_string()),
                _ => {
                    return Err(Error::query_execution(
                        "Path array elements must be strings or integers",
                    ))
                }
            }
        }

        let mut current: serde_json::Value =
            serde_json::from_str(&json_str).map_err(|e| Error::query_execution(format!("Invalid JSON: {}", e)))?;

        // Convert new_value to JSON
        let new_val = match arg2 {
            Value::Null => serde_json::json!(null),
            Value::Boolean(b) => serde_json::json!(b),
            Value::Int2(i) => serde_json::json!(i),
            Value::Int4(i) => serde_json::json!(i),
            Value::Int8(i) => serde_json::json!(i),
            Value::Float4(f) => serde_json::json!(f),
            Value::Float8(f) => serde_json::json!(f),
            Value::String(s) => serde_json::json!(s),
            Value::Uuid(u) => serde_json::json!(u.to_string()),
            Value::Json(j) => serde_json::from_str(j).unwrap_or_else(|_| serde_json::json!(j.as_str())),
            other => serde_json::json!(other.to_string()),
        };

        // Navigate and set the value
        if !path.is_empty() {
            self.jsonb_set_recursive(&mut current, &path, 0, &new_val, create_missing)?;
        }

        Ok(Value::Json(current.to_string()))
    }

    /// Helper function for recursive JSON path setting
    fn jsonb_set_recursive(
        &self,
        current: &mut serde_json::Value,
        path: &[String],
        index: usize,
        value: &serde_json::Value,
        create_missing: bool,
    ) -> Result<()> {
        jsonb_set_recursive_impl(current, path, index, value, create_missing)
    }

    /// jsonb_concat(jsonb1, jsonb2)
    /// Merges two JSONB objects
    fn jsonb_concat(&self, args: &[Value]) -> Result<Value> {
        let [first, second] = args else {
            return Err(Error::query_execution("jsonb_concat requires exactly 2 arguments"));
        };

        let json1_str = match first {
            Value::Json(j) | Value::String(j) => j.clone(),
            Value::Null => return Ok(Value::Null),
            _ => return Err(Error::query_execution("First argument must be JSON")),
        };

        let json2_str = match second {
            Value::Json(j) | Value::String(j) => j.clone(),
            Value::Null => return Ok(Value::Json(json1_str)),
            _ => return Err(Error::query_execution("Second argument must be JSON")),
        };

        let mut json1: serde_json::Value = serde_json::from_str(&json1_str)
            .map_err(|e| Error::query_execution(format!("Invalid JSON in first argument: {}", e)))?;
        let json2: serde_json::Value = serde_json::from_str(&json2_str)
            .map_err(|e| Error::query_execution(format!("Invalid JSON in second argument: {}", e)))?;

        match (&mut json1, &json2) {
            // Object merge: right overwrites left
            (serde_json::Value::Object(obj1), serde_json::Value::Object(obj2)) => {
                for (key, value) in obj2.iter() {
                    obj1.insert(key.clone(), value.clone());
                }
            }
            // Array concatenation
            (serde_json::Value::Array(arr1), serde_json::Value::Array(arr2)) => {
                arr1.extend(arr2.iter().cloned());
            }
            // If types differ, second replaces first
            _ => {
                json1 = json2;
            }
        }

        Ok(Value::Json(json1.to_string()))
    }

    /// jsonb_delete(jsonb, path_array)
    /// Deletes the element at the specified path
    fn jsonb_delete(&self, args: &[Value]) -> Result<Value> {
        let [first, second] = args else {
            return Err(Error::query_execution("jsonb_delete requires exactly 2 arguments"));
        };

        let json_str = match first {
            Value::Json(j) | Value::String(j) => j.clone(),
            Value::Null => return Ok(Value::Null),
            _ => return Err(Error::query_execution("First argument must be JSON")),
        };

        let path_arr = match second {
            Value::Array(arr) => arr,
            _ => return Err(Error::query_execution("Second argument must be an array (path)")),
        };

        let mut path = Vec::new();
        for elem in path_arr {
            match elem {
                Value::String(s) => path.push(s.clone()),
                Value::Int4(i) => path.push(i.to_string()),
                Value::Int8(i) => path.push(i.to_string()),
                _ => {
                    return Err(Error::query_execution(
                        "Path array elements must be strings or integers",
                    ))
                }
            }
        }

        let mut current: serde_json::Value =
            serde_json::from_str(&json_str).map_err(|e| Error::query_execution(format!("Invalid JSON: {}", e)))?;

        self.jsonb_delete_recursive(&mut current, &path, 0)?;

        Ok(Value::Json(current.to_string()))
    }

    /// Helper function for recursive JSON path deletion
    fn jsonb_delete_recursive(&self, current: &mut serde_json::Value, path: &[String], index: usize) -> Result<()> {
        jsonb_delete_recursive_impl(current, path, index)
    }

    /// jsonb_each(jsonb_object)
    /// Returns object key-value pairs (returns array of keys for MVP)
    fn jsonb_each(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("jsonb_each requires exactly 1 argument"));
        };

        let json_str = match arg {
            Value::Json(j) | Value::String(j) => j,
            Value::Null => return Ok(Value::Null),
            _ => return Err(Error::query_execution("Argument must be JSON")),
        };

        let json_val: serde_json::Value =
            serde_json::from_str(json_str).map_err(|e| Error::sql_state("22P02", format!("Invalid JSON: {}", e)))?;

        // For MVP, return array of key-value pairs flattened
        let mut result = Vec::new();
        if let Some(obj) = json_val.as_object() {
            for (key, value) in obj.iter() {
                result.push(Value::String(key.clone()));
                result.push(Value::Json(value.to_string()));
            }
        }

        Ok(Value::Array(result))
    }

    /// jsonb_each_text(jsonb_object)
    /// Returns object key-value pairs as text (returns array for MVP)
    fn jsonb_each_text(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("jsonb_each_text requires exactly 1 argument"));
        };

        let json_str = match arg {
            Value::Json(j) | Value::String(j) => j,
            Value::Null => return Ok(Value::Null),
            _ => return Err(Error::query_execution("Argument must be JSON")),
        };

        let json_val: serde_json::Value =
            serde_json::from_str(json_str).map_err(|e| Error::sql_state("22P02", format!("Invalid JSON: {}", e)))?;

        // For MVP, return array of key-value pairs as text
        let mut result = Vec::new();
        if let Some(obj) = json_val.as_object() {
            for (key, value) in obj.iter() {
                result.push(Value::String(key.clone()));
                // Convert value to string without JSON quotes
                let val_str = match value {
                    serde_json::Value::String(s) => s.clone(),
                    serde_json::Value::Null => "".to_string(),
                    _ => value.to_string(),
                };
                result.push(Value::String(val_str));
            }
        }

        Ok(Value::Array(result))
    }

    /// Evaluate a binary operation
    pub(crate) fn evaluate_binary_op(&self, left: &Value, op: &super::BinaryOperator, right: &Value) -> Result<Value> {
        use super::BinaryOperator;

        match op {
            // Comparison operators with type coercion
            // Use compare_values for Eq/NotEq to handle cross-type comparisons (e.g., 1 = 1.0)
            BinaryOperator::Eq => Self::compare_values(left, right, |cmp| cmp.is_eq()),
            BinaryOperator::NotEq => Self::compare_values(left, right, |cmp| cmp.is_ne()),
            BinaryOperator::IsDistinctFrom => self.evaluate_is_distinct_from(left, right, true),
            BinaryOperator::IsNotDistinctFrom => self.evaluate_is_distinct_from(left, right, false),
            BinaryOperator::Lt => Self::compare_values(left, right, |cmp| cmp.is_lt()),
            BinaryOperator::LtEq => Self::compare_values(left, right, |cmp| cmp.is_le()),
            BinaryOperator::Gt => Self::compare_values(left, right, |cmp| cmp.is_gt()),
            BinaryOperator::GtEq => Self::compare_values(left, right, |cmp| cmp.is_ge()),

            // Logical operators - SQL three-valued logic for NULL
            BinaryOperator::And => Self::three_valued_and(left, right),
            BinaryOperator::Or => Self::three_valued_or(left, right),

            // Arithmetic operators
            BinaryOperator::Plus => {
                if matches!(left, Value::Null) || matches!(right, Value::Null) {
                    return Ok(Value::Null);
                }
                if matches!(left, Value::PgScalar(_)) || matches!(right, Value::PgScalar(_)) {
                    if let Some(v) = crate::pg_scalar::eval_arith('+', left, right)? {
                        return Ok(v);
                    }
                }
                self.arithmetic_add(left, right)
            }
            BinaryOperator::Minus => {
                if matches!(left, Value::Null) || matches!(right, Value::Null) {
                    return Ok(Value::Null);
                }
                if matches!(left, Value::PgScalar(_)) || matches!(right, Value::PgScalar(_)) {
                    if let Some(v) = crate::pg_scalar::eval_arith('-', left, right)? {
                        return Ok(v);
                    }
                }
                self.arithmetic_subtract(left, right)
            }
            BinaryOperator::Multiply => {
                if matches!(left, Value::Null) || matches!(right, Value::Null) {
                    return Ok(Value::Null);
                }
                if matches!(left, Value::PgScalar(_)) || matches!(right, Value::PgScalar(_)) {
                    if let Some(v) = crate::pg_scalar::eval_arith('*', left, right)? {
                        return Ok(v);
                    }
                }
                self.arithmetic_multiply(left, right)
            }
            BinaryOperator::Divide => {
                // SQL standard: NULL / x or x / NULL = NULL
                if matches!(left, Value::Null) || matches!(right, Value::Null) {
                    return Ok(Value::Null);
                }
                if matches!(left, Value::PgScalar(_)) || matches!(right, Value::PgScalar(_)) {
                    if let Some(v) = crate::pg_scalar::eval_arith('/', left, right)? {
                        return Ok(v);
                    }
                }
                // Check for division by zero
                if self.is_zero(right) {
                    return Err(Error::query_execution("Division by zero"));
                }
                self.arithmetic_divide(left, right)
            }

            // Vector & geometry distance operators
            BinaryOperator::VectorL2Distance => {
                if matches!(left, Value::PgScalar(_)) || matches!(right, Value::PgScalar(_)) {
                    if let Some(d) = crate::pg_scalar::eval_distance_op(left, right)? {
                        return Ok(d);
                    }
                }
                match self.vector_distance_op(left, right, crate::vector::l2_distance) {
                    Ok(v) => Ok(v),
                    Err(e) => {
                        if let (Value::String(a), Value::String(b)) = (left, right) {
                            Ok(Value::Float8(crate::sql::extensions::trigram_distance(a, b)))
                        } else {
                            Err(e)
                        }
                    }
                }
            }
            BinaryOperator::VectorCosineDistance => {
                self.vector_distance_op(left, right, crate::vector::cosine_distance)
            }
            BinaryOperator::VectorInnerProduct => {
                self.vector_distance_op(left, right, crate::vector::inner_product_distance)
            }

            // JSONB / Range / Network / Geometry operators
            BinaryOperator::JsonGet => self.json_get_op(left, right, false),
            BinaryOperator::JsonGetText => self.json_get_op(left, right, true),
            BinaryOperator::JsonContains => {
                if let Some(v) = crate::pg_scalar::eval_contains(left, right)? {
                    return Ok(v);
                }
                self.json_contains_op(left, right)
            }
            BinaryOperator::JsonContainedBy => {
                if let Some(v) = crate::pg_scalar::eval_contains(right, left)? {
                    return Ok(v);
                }
                self.json_contains_op(right, left)
            }
            BinaryOperator::JsonExists => self.json_exists_op(left, right, false),
            BinaryOperator::JsonExistsAny => self.json_exists_op(left, right, true),
            BinaryOperator::JsonExistsAll => self.json_exists_all_op(left, right),
            BinaryOperator::JsonPathGet => self.json_path_get_op(left, right, false),
            BinaryOperator::JsonPathGetText => self.json_path_get_op(left, right, true),

            // Array operators
            BinaryOperator::ArrayConcat => self.array_concat_op(left, right),

            // String concatenation: ||
            BinaryOperator::StringConcat => self.string_concat_op(left, right),

            // Full-text search match (tsvector @@ tsquery) or JSONB path match (jsonb @@ jsonpath)
            BinaryOperator::TsMatch => self.eval_ts_or_jsonpath_match_instance(left, right),

            // String pattern matching (LIKE)
            BinaryOperator::Like => self.like_op(left, right, false),
            BinaryOperator::NotLike => self.like_op(left, right, true),

            // Case-insensitive LIKE (ILIKE)
            BinaryOperator::ILike => self.ilike_op(left, right, false),
            BinaryOperator::NotILike => self.ilike_op(left, right, true),

            // Regular expression matching
            BinaryOperator::RegexMatch => self.regex_op(left, right, false, false),
            BinaryOperator::RegexIMatch => self.regex_op(left, right, false, true),
            BinaryOperator::NotRegexMatch => self.regex_op(left, right, true, false),
            BinaryOperator::NotRegexIMatch => self.regex_op(left, right, true, true),

            // SQL SIMILAR TO (uses SQL regex syntax)
            BinaryOperator::SimilarTo => self.similar_to_op(left, right, false),
            BinaryOperator::NotSimilarTo => self.similar_to_op(left, right, true),

            // Modulo operator
            BinaryOperator::Modulo => self.arithmetic_modulo(left, right),
        }
    }

    fn evaluate_is_distinct_from(&self, left: &Value, right: &Value, distinct: bool) -> Result<Value> {
        let is_distinct = match (left, right) {
            (Value::Null, Value::Null) => false,
            (Value::Null, _) | (_, Value::Null) => true,
            _ => !self.values_equal(left, right),
        };
        Ok(Value::Boolean(if distinct { is_distinct } else { !is_distinct }))
    }

    /// Evaluate a unary operation
    pub(crate) fn evaluate_unary_op(&self, op: &super::UnaryOperator, value: &Value) -> Result<Value> {
        use super::UnaryOperator;

        match op {
            UnaryOperator::Not => {
                // SQL standard: NOT NULL = NULL (three-valued logic)
                if matches!(value, Value::Null) {
                    return Ok(Value::Null);
                }
                let bool_val = self.to_boolean(value)?;
                Ok(Value::Boolean(!bool_val))
            }
            UnaryOperator::Minus => match value {
                Value::Int2(i) => i
                    .checked_neg()
                    .map(Value::Int2)
                    .ok_or_else(|| Error::query_execution("integer overflow: SMALLINT negation")),
                Value::Int4(i) => i
                    .checked_neg()
                    .map(Value::Int4)
                    .ok_or_else(|| Error::query_execution("integer overflow: INT negation")),
                Value::Int8(i) => i
                    .checked_neg()
                    .map(Value::Int8)
                    .ok_or_else(|| Error::query_execution("integer overflow: BIGINT negation")),
                Value::Float4(f) => Ok(Value::Float4(-f)),
                Value::Float8(f) => Ok(Value::Float8(-f)),
                Value::Numeric(n) => {
                    // Negate a numeric value by inverting the sign of its string
                    // form. `-NaN` is NaN in PG (and would be an invalid token),
                    // so NaN negates to itself; `-Infinity`/`Infinity` flip via
                    // the generic sign-toggle below.
                    let negated = if n == crate::sql::numeric_special::NAN_TEXT {
                        n.clone()
                    } else if let Some(rest) = n.strip_prefix('-') {
                        rest.to_string()
                    } else {
                        format!("-{}", n)
                    };
                    Ok(Value::Numeric(negated))
                }
                Value::Interval(us) => us
                    .checked_neg()
                    .map(Value::Interval)
                    .ok_or_else(|| Error::sql_state("22003", "interval out of range")),
                _ => Err(Error::query_execution(format!(
                    "Cannot apply unary minus to {:?}",
                    value
                ))),
            },
            UnaryOperator::Plus => Ok(value.clone()),
        }
    }

    /// Lexicographic row-constructor comparison:
    /// `(a1, a2, …) <op> (b1, b2, …)` compares element-by-element with
    /// three-valued logic. Supports Eq/NotEq/Lt/LtEq/Gt/GtEq.
    fn evaluate_tuple_compare(
        &self,
        left: &[LogicalExpr],
        op: &super::BinaryOperator,
        right: &[LogicalExpr],
        tuple: &Tuple,
    ) -> Result<Value> {
        use super::BinaryOperator as Op;
        if left.len() != right.len() {
            return Err(Error::query_execution(format!(
                "Row constructor size mismatch: {} vs {}",
                left.len(),
                right.len()
            )));
        }

        // Evaluate pairs from left to right; for Eq/NotEq we can
        // short-circuit on the first inequality, for ordering ops we
        // walk until we find the first non-equal pair.
        let mut saw_null = false;
        for (l_expr, r_expr) in left.iter().zip(right.iter()) {
            let l_val = self.evaluate(l_expr, tuple)?;
            let r_val = self.evaluate(r_expr, tuple)?;

            if matches!(l_val, Value::Null) || matches!(r_val, Value::Null) {
                // PostgreSQL 9.24.5 treats the two families differently, and so
                // must we — a uniform rule is wrong for one of them.
                //
                // Ordering ops: "the row elements are compared left-to-right,
                // stopping as soon as an unequal or null pair of elements is
                // found. If either of this pair is null, the result is unknown."
                // So a NULL pair STOPS the walk. Continuing past it let a later
                // decisive pair answer a comparison PostgreSQL leaves unknown:
                // (NULL,1) < (2,3) returned TRUE here, where PostgreSQL says NULL.
                //
                // `=` / `<>`: rows are unequal if ANY corresponding members are
                // non-null and unequal, so these must keep scanning for a
                // decisive pair and only fall through to NULL if none exists —
                // (NULL,1) = (2,3) is FALSE, not NULL. `saw_null` handles that.
                match op {
                    Op::Lt | Op::LtEq | Op::Gt | Op::GtEq => return Ok(Value::Null),
                    _ => {
                        saw_null = true;
                        continue;
                    }
                }
            }

            let eq = Self::compare_values(&l_val, &r_val, |c| c.is_eq())?;
            let is_eq = matches!(eq, Value::Boolean(true));
            if is_eq {
                continue;
            }

            // First unequal pair decides the comparison.
            return match op {
                Op::Eq => Ok(Value::Boolean(false)),
                Op::NotEq => Ok(Value::Boolean(true)),
                Op::Lt => Self::compare_values(&l_val, &r_val, |c| c.is_lt()),
                Op::LtEq => Self::compare_values(&l_val, &r_val, |c| c.is_lt()),
                Op::Gt => Self::compare_values(&l_val, &r_val, |c| c.is_gt()),
                Op::GtEq => Self::compare_values(&l_val, &r_val, |c| c.is_gt()),
                _ => Err(Error::query_execution(format!(
                    "Operator {:?} not supported on row constructors",
                    op
                ))),
            };
        }

        // All pairs equal (or NULL).
        if saw_null {
            return Ok(Value::Null);
        }
        match op {
            Op::Eq | Op::LtEq | Op::GtEq => Ok(Value::Boolean(true)),
            Op::NotEq | Op::Lt | Op::Gt => Ok(Value::Boolean(false)),
            _ => Err(Error::query_execution(format!(
                "Operator {:?} not supported on row constructors",
                op
            ))),
        }
    }

    /// Parse an ISO-8601 / PG-timestamp string into a UTC DateTime.
    /// Accepts the same formats the TIMESTAMP cast path accepts —
    /// RFC 3339 (`2026-04-23T00:00:00Z`, `…+00:00`), space-separated
    /// (`2026-04-23 00:00:00[.ffffff]`), and date-only
    /// (`2026-04-23`, treated as midnight UTC).
    pub(crate) fn parse_timestamp_string(s: &str) -> Option<chrono::DateTime<chrono::Utc>> {
        use chrono::Utc;
        if let Ok(ts) = chrono::DateTime::parse_from_rfc3339(s) {
            return Some(ts.with_timezone(&Utc));
        }
        if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f") {
            return Some(chrono::DateTime::from_naive_utc_and_offset(ndt, Utc));
        }
        if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S") {
            return Some(chrono::DateTime::from_naive_utc_and_offset(ndt, Utc));
        }
        if let Ok(d) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
            if let Some(ndt) = d.and_hms_opt(0, 0, 0) {
                return Some(chrono::DateTime::from_naive_utc_and_offset(ndt, Utc));
            }
        }
        None
    }

    /// Parse a date string into a NaiveDate. Accepts `YYYY-MM-DD` and
    /// the leading date portion of an ISO 8601 timestamp.
    pub(crate) fn parse_date_string(s: &str) -> Option<chrono::NaiveDate> {
        if let Ok(d) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
            return Some(d);
        }
        // Fall back to parsing a timestamp and extracting the date.
        Self::parse_timestamp_string(s).map(|ts| ts.date_naive())
    }

    /// Compare two values using a comparison function
    pub(crate) fn compare_values<F>(left: &Value, right: &Value, cmp: F) -> Result<Value>
    where
        F: FnOnce(std::cmp::Ordering) -> bool,
    {
        // SQL standard: any comparison with NULL yields NULL (three-valued logic)
        if matches!(left, Value::Null) || matches!(right, Value::Null) {
            return Ok(Value::Null);
        }

        // PG special-numeric semantics: when a NaN/±Infinity Numeric operand is
        // involved, the finite Decimal-parsing arms below cannot handle it
        // (`Decimal` can't represent it). Resolve the ordering here per PG rules
        // (NaN greatest, `NaN = NaN` true, ±Infinity vs finite). Fires only when
        // a special Numeric participates; finite comparisons fall through.
        if let Some(ord) = crate::sql::numeric_special::special_operator_cmp(left, right) {
            return Ok(Value::Boolean(cmp(ord)));
        }

        if matches!(left, Value::PgScalar(_)) || matches!(right, Value::PgScalar(_)) {
            let ord = crate::pg_scalar::cmp_pg_scalar_values(left, right)?;
            return Ok(Value::Boolean(cmp(ord)));
        }

        let ordering = match (left, right) {
            // Same type comparisons
            (Value::Int2(a), Value::Int2(b)) => a.cmp(b),
            (Value::Int4(a), Value::Int4(b)) => a.cmp(b),
            (Value::Int8(a), Value::Int8(b)) => a.cmp(b),
            (Value::Float4(a), Value::Float4(b)) => cmp_pg_f64(f64::from(*a), f64::from(*b)),
            (Value::Float8(a), Value::Float8(b)) => cmp_pg_f64(*a, *b),
            (Value::String(a), Value::String(b)) => a.cmp(b),

            // Cross-type integer comparisons (promote to i64)
            (Value::Int2(a), Value::Int4(b)) => (*a as i64).cmp(&(*b as i64)),
            (Value::Int4(a), Value::Int2(b)) => (*a as i64).cmp(&(*b as i64)),
            (Value::Int2(a), Value::Int8(b)) => (*a as i64).cmp(b),
            (Value::Int8(a), Value::Int2(b)) => a.cmp(&(*b as i64)),
            (Value::Int4(a), Value::Int8(b)) => (*a as i64).cmp(b),
            (Value::Int8(a), Value::Int4(b)) => a.cmp(&(*b as i64)),

            // Integer to float comparisons (promote to f64)
            (Value::Int2(a), Value::Float4(b)) => cmp_pg_f64(f64::from(*a), f64::from(*b)),
            (Value::Float4(a), Value::Int2(b)) => cmp_pg_f64(f64::from(*a), f64::from(*b)),
            (Value::Int2(a), Value::Float8(b)) => cmp_pg_f64(f64::from(*a), *b),
            (Value::Float8(a), Value::Int2(b)) => cmp_pg_f64(*a, f64::from(*b)),
            (Value::Int4(a), Value::Float4(b)) => cmp_pg_f64(f64::from(*a), f64::from(*b)),
            (Value::Float4(a), Value::Int4(b)) => cmp_pg_f64(f64::from(*a), f64::from(*b)),
            (Value::Int4(a), Value::Float8(b)) => cmp_pg_f64(f64::from(*a), *b),
            (Value::Float8(a), Value::Int4(b)) => cmp_pg_f64(*a, f64::from(*b)),
            (Value::Int8(a), Value::Float4(b)) => cmp_pg_f64(*a as f64, f64::from(*b)),
            (Value::Float4(a), Value::Int8(b)) => cmp_pg_f64(f64::from(*a), *b as f64),
            (Value::Int8(a), Value::Float8(b)) => cmp_pg_f64(*a as f64, *b),
            (Value::Float8(a), Value::Int8(b)) => cmp_pg_f64(*a, *b as f64),

            // Float4 to Float8 comparisons
            (Value::Float4(a), Value::Float8(b)) => cmp_pg_f64(f64::from(*a), *b),
            (Value::Float8(a), Value::Float4(b)) => cmp_pg_f64(*a, f64::from(*b)),

            // Numeric to Numeric comparisons (same type)
            (Value::Numeric(a), Value::Numeric(b)) => match (a.parse::<Decimal>(), b.parse::<Decimal>()) {
                (Ok(a_dec), Ok(b_dec)) => a_dec.cmp(&b_dec),
                _ => {
                    return Err(Error::query_execution(format!(
                        "Cannot compare invalid NUMERIC values '{}' and '{}'",
                        a, b
                    )))
                }
            },

            // Numeric to Int comparisons
            (Value::Numeric(a), Value::Int2(b)) => match a.parse::<Decimal>() {
                Ok(a_dec) => a_dec.cmp(&Decimal::from(*b)),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Invalid NUMERIC value '{}' in comparison",
                        a
                    )))
                }
            },
            (Value::Int2(a), Value::Numeric(b)) => match b.parse::<Decimal>() {
                Ok(b_dec) => Decimal::from(*a).cmp(&b_dec),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Invalid NUMERIC value '{}' in comparison",
                        b
                    )))
                }
            },
            (Value::Numeric(a), Value::Int4(b)) => match a.parse::<Decimal>() {
                Ok(a_dec) => a_dec.cmp(&Decimal::from(*b)),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Invalid NUMERIC value '{}' in comparison",
                        a
                    )))
                }
            },
            (Value::Int4(a), Value::Numeric(b)) => match b.parse::<Decimal>() {
                Ok(b_dec) => Decimal::from(*a).cmp(&b_dec),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Invalid NUMERIC value '{}' in comparison",
                        b
                    )))
                }
            },
            (Value::Numeric(a), Value::Int8(b)) => match a.parse::<Decimal>() {
                Ok(a_dec) => a_dec.cmp(&Decimal::from(*b)),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Invalid NUMERIC value '{}' in comparison",
                        a
                    )))
                }
            },
            (Value::Int8(a), Value::Numeric(b)) => match b.parse::<Decimal>() {
                Ok(b_dec) => Decimal::from(*a).cmp(&b_dec),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Invalid NUMERIC value '{}' in comparison",
                        b
                    )))
                }
            },

            // Numeric to Float comparisons (convert to f64 for comparison)
            (Value::Numeric(a), Value::Float4(b)) => match a.parse::<f64>() {
                Ok(a_f) => cmp_pg_f64(a_f, f64::from(*b)),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Invalid NUMERIC value '{}' in comparison",
                        a
                    )))
                }
            },
            (Value::Float4(a), Value::Numeric(b)) => match b.parse::<f64>() {
                Ok(b_f) => cmp_pg_f64(f64::from(*a), b_f),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Invalid NUMERIC value '{}' in comparison",
                        b
                    )))
                }
            },
            (Value::Numeric(a), Value::Float8(b)) => match a.parse::<f64>() {
                Ok(a_f) => cmp_pg_f64(a_f, *b),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Invalid NUMERIC value '{}' in comparison",
                        a
                    )))
                }
            },
            (Value::Float8(a), Value::Numeric(b)) => match b.parse::<f64>() {
                Ok(b_f) => cmp_pg_f64(*a, b_f),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Invalid NUMERIC value '{}' in comparison",
                        b
                    )))
                }
            },

            // UUID comparisons
            (Value::Uuid(a), Value::Uuid(b)) => a.cmp(b),
            // String-to-UUID coercion (WHERE uuid_col = 'string-literal')
            (Value::Uuid(a), Value::String(b)) => match uuid::Uuid::parse_str(b) {
                Ok(b_uuid) => a.cmp(&b_uuid),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Cannot compare UUID with invalid UUID string '{}'",
                        b
                    )))
                }
            },
            (Value::String(a), Value::Uuid(b)) => match uuid::Uuid::parse_str(a) {
                Ok(a_uuid) => a_uuid.cmp(b),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Cannot compare invalid UUID string '{}' with UUID",
                        a
                    )))
                }
            },
            // Bytes-to-UUID coercion: a binary-format wire parameter bound
            // with no declared OID arrives as raw bytes; 16 bytes are the
            // UUID itself (matches the index-probe coercion in
            // executor/scan.rs — without this the probe finds the row and
            // the re-filter then rejects it).
            (Value::Uuid(a), Value::Bytes(b)) => match uuid::Uuid::from_slice(b) {
                Ok(b_uuid) => a.cmp(&b_uuid),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Cannot compare UUID with {}-byte binary value",
                        b.len()
                    )))
                }
            },
            (Value::Bytes(a), Value::Uuid(b)) => match uuid::Uuid::from_slice(a) {
                Ok(a_uuid) => a_uuid.cmp(b),
                Err(_) => {
                    return Err(Error::query_execution(format!(
                        "Cannot compare {}-byte binary value with UUID",
                        a.len()
                    )))
                }
            },

            // Boolean comparisons (false < true)
            (Value::Boolean(a), Value::Boolean(b)) => a.cmp(b),

            // Timestamp comparisons
            (Value::Timestamp(a), Value::Timestamp(b)) => a.cmp(b),
            (Value::Date(a), Value::Date(b)) => a.cmp(b),
            (Value::Time(a), Value::Time(b)) => a.cmp(b),
            // Timestamp to Date comparisons (compare dates only)
            (Value::Timestamp(a), Value::Date(b)) => a.date_naive().cmp(b),
            (Value::Date(a), Value::Timestamp(b)) => a.cmp(&b.date_naive()),

            // Timestamp ↔ String: implicit coercion mirrors stock
            // PostgreSQL, which accepts `timestamp = 'YYYY-MM-DD…'`
            // by casting the literal to TIMESTAMP. Drizzle binds
            // JavaScript `Date`s as ISO 8601 strings into gte/lte
            // helpers over OID 1114 columns — without this the
            // analytics endpoints fail with "Cannot compare" (B32).
            (Value::Timestamp(a), Value::String(b)) => match Self::parse_timestamp_string(b) {
                Some(b_ts) => a.cmp(&b_ts),
                None => a.to_rfc3339().as_str().cmp(b.as_str()),
            },
            (Value::String(a), Value::Timestamp(b)) => match Self::parse_timestamp_string(a) {
                Some(a_ts) => a_ts.cmp(b),
                None => a.as_str().cmp(b.to_rfc3339().as_str()),
            },
            // Date ↔ String: same rationale for `date` columns.
            (Value::Date(a), Value::String(b)) => match Self::parse_date_string(b) {
                Some(b_d) => a.cmp(&b_d),
                None => a.to_string().as_str().cmp(b.as_str()),
            },
            (Value::String(a), Value::Date(b)) => match Self::parse_date_string(a) {
                Some(a_d) => a_d.cmp(b),
                None => a.as_str().cmp(b.to_string().as_str()),
            },

            // String-to-Integer coercion (MySQL compatibility: WHERE int_col = '0')
            (Value::String(a), Value::Int2(b)) => {
                if let Ok(a_i) = a.parse::<i16>() {
                    a_i.cmp(b)
                } else {
                    a.as_str().cmp(&b.to_string().as_str())
                }
            }
            (Value::Int2(a), Value::String(b)) => {
                if let Ok(b_i) = b.parse::<i16>() {
                    a.cmp(&b_i)
                } else {
                    a.to_string().as_str().cmp(b.as_str())
                }
            }
            (Value::String(a), Value::Int4(b)) => {
                if let Ok(a_i) = a.parse::<i32>() {
                    a_i.cmp(b)
                } else {
                    a.as_str().cmp(&b.to_string().as_str())
                }
            }
            (Value::Int4(a), Value::String(b)) => {
                if let Ok(b_i) = b.parse::<i32>() {
                    a.cmp(&b_i)
                } else {
                    a.to_string().as_str().cmp(b.as_str())
                }
            }
            (Value::String(a), Value::Int8(b)) => {
                if let Ok(a_i) = a.parse::<i64>() {
                    a_i.cmp(b)
                } else {
                    a.as_str().cmp(&b.to_string().as_str())
                }
            }
            (Value::Int8(a), Value::String(b)) => {
                if let Ok(b_i) = b.parse::<i64>() {
                    a.cmp(&b_i)
                } else {
                    a.to_string().as_str().cmp(b.as_str())
                }
            }
            // String-to-Float coercion
            (Value::String(a), Value::Float4(b)) => {
                if let Ok(a_f) = a.parse::<f32>() {
                    cmp_pg_f64(f64::from(a_f), f64::from(*b))
                } else {
                    a.as_str().cmp(&b.to_string().as_str())
                }
            }
            (Value::Float4(a), Value::String(b)) => {
                if let Ok(b_f) = b.parse::<f32>() {
                    cmp_pg_f64(f64::from(*a), f64::from(b_f))
                } else {
                    a.to_string().as_str().cmp(b.as_str())
                }
            }
            (Value::String(a), Value::Float8(b)) => {
                if let Ok(a_f) = a.parse::<f64>() {
                    cmp_pg_f64(a_f, *b)
                } else {
                    a.as_str().cmp(&b.to_string().as_str())
                }
            }
            (Value::Float8(a), Value::String(b)) => {
                if let Ok(b_f) = b.parse::<f64>() {
                    cmp_pg_f64(*a, b_f)
                } else {
                    a.to_string().as_str().cmp(b.as_str())
                }
            }
            // Boolean-to-String coercion
            (Value::Boolean(a), Value::String(b)) => {
                let b_bool = crate::bool_text::parse(b)?;
                a.cmp(&b_bool)
            }
            (Value::String(a), Value::Boolean(b)) => {
                let a_bool = crate::bool_text::parse(a)?;
                a_bool.cmp(b)
            }
            // Boolean-to-Integer coercion
            (Value::Boolean(a), Value::Int4(b)) => {
                let a_i = i32::from(*a);
                a_i.cmp(b)
            }
            (Value::Int4(a), Value::Boolean(b)) => {
                let b_i = i32::from(*b);
                a.cmp(&b_i)
            }
            (Value::Boolean(a), Value::Int8(b)) => {
                let a_i = i64::from(*a);
                a_i.cmp(b)
            }
            (Value::Int8(a), Value::Boolean(b)) => {
                let b_i = i64::from(*b);
                a.cmp(&b_i)
            }
            (Value::Bytes(a), Value::Bytes(b)) => a.cmp(b),
            (Value::Bytes(a), Value::String(b)) => {
                let b_bytes = b
                    .strip_prefix("\\x")
                    .or_else(|| b.strip_prefix("\\X"))
                    .and_then(|h| hex::decode(h).ok());
                match b_bytes {
                    Some(decoded) => a.as_slice().cmp(decoded.as_slice()),
                    None => a.as_slice().cmp(b.as_bytes()),
                }
            }
            (Value::String(a), Value::Bytes(b)) => {
                let a_bytes = a
                    .strip_prefix("\\x")
                    .or_else(|| a.strip_prefix("\\X"))
                    .and_then(|h| hex::decode(h).ok());
                match a_bytes {
                    Some(decoded) => decoded.as_slice().cmp(b.as_slice()),
                    None => a.as_bytes().cmp(b.as_slice()),
                }
            }

            (Value::Interval(a), Value::Interval(b)) => a.cmp(b),

            // Vectors compare element by element, as pgvector's do; text is read as one.
            (Value::Vector(a), Value::Vector(b)) => Self::compare_vectors(a, b)?,
            (Value::Vector(a), Value::String(b)) => Self::compare_vectors(a, &Self::vector_from_text(b)?)?,
            (Value::String(a), Value::Vector(b)) => Self::compare_vectors(&Self::vector_from_text(a)?, b)?,

            _ => {
                return Err(Error::query_execution(format!(
                    "Cannot compare {:?} and {:?}",
                    left, right
                )))
            }
        };

        Ok(Value::Boolean(cmp(ordering)))
    }

    fn vector_from_text(text: &str) -> Result<Vec<f32>> {
        crate::types::parse_vector_text(text)
            .filter(|vector| !vector.is_empty())
            .ok_or_else(|| Error::sql_state("22P02", format!("invalid input syntax for type vector: \"{text}\"")))
    }

    fn compare_vectors(a: &[f32], b: &[f32]) -> Result<std::cmp::Ordering> {
        if a.len() != b.len() {
            return Err(Error::sql_state(
                "22000",
                format!("different vector dimensions {} and {}", a.len(), b.len()),
            ));
        }
        let mut components = a
            .iter()
            .zip(b)
            .map(|(a, b)| cmp_pg_f64(f64::from(*a), f64::from(*b)));
        Ok(components
            .find(|order| order.is_ne())
            .unwrap_or(std::cmp::Ordering::Equal))
    }

    /// Perform arithmetic operation on two values
    fn arithmetic_op<F>(&self, left: &Value, right: &Value, op: F) -> Result<Value>
    where
        F: Fn(i64, i64) -> i64,
    {
        // SQL standard: NULL op anything = NULL
        if matches!(left, Value::Null) || matches!(right, Value::Null) {
            return Ok(Value::Null);
        }
        match (left, right) {
            (Value::Int4(a), Value::Int4(b)) => {
                let result = op(*a as i64, *b as i64);
                Ok(i32::try_from(result).map_or(Value::Int8(result), Value::Int4))
            }
            (Value::Int8(a), Value::Int8(b)) => Ok(Value::Int8(op(*a, *b))),
            _ => Err(Error::query_execution(format!(
                "Cannot perform arithmetic on {:?} and {:?}",
                left, right
            ))),
        }
    }

    /// Addition operator with support for Numeric precision
    fn arithmetic_add(&self, left: &Value, right: &Value) -> Result<Value> {
        // SQL standard: NULL + anything = NULL
        if matches!(left, Value::Null) || matches!(right, Value::Null) {
            return Ok(Value::Null);
        }
        // PG NaN/±Infinity arithmetic (NaN propagates, Inf+(-Inf)=NaN, …). Fires
        // only when a special Numeric meets a Numeric/Int operand; float-mixed
        // and finite cases fall through to the Decimal/f64 arms below.
        if let Some(v) =
            crate::sql::numeric_special::special_arith(crate::sql::numeric_special::ArithOp::Add, left, right)?
        {
            return Ok(v);
        }
        match (left, right) {
            // Numeric + Numeric: preserve precision
            (Value::Numeric(a), Value::Numeric(b)) => {
                // Parse both numeric strings and add
                let a_dec = a
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                let b_dec = b
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Numeric(format!("{}", a_dec + b_dec)))
            }
            // Numeric + Int: convert int to numeric
            (Value::Numeric(a), Value::Int4(b)) => {
                let a_dec = a
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                let b_dec = Decimal::from(*b);
                Ok(Value::Numeric(format!("{}", a_dec + b_dec)))
            }
            (Value::Int4(a), Value::Numeric(b)) => {
                let a_dec = Decimal::from(*a);
                let b_dec = b
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Numeric(format!("{}", a_dec + b_dec)))
            }
            (Value::Numeric(a), Value::Int8(b)) => {
                let a_dec = a
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                let b_dec = Decimal::from(*b);
                Ok(Value::Numeric(format!("{}", a_dec + b_dec)))
            }
            (Value::Int8(a), Value::Numeric(b)) => {
                let a_dec = Decimal::from(*a);
                let b_dec = b
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Numeric(format!("{}", a_dec + b_dec)))
            }
            // Numeric + Float: convert to float
            (Value::Numeric(a), Value::Float8(b)) => {
                let a_f = a
                    .parse::<f64>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                Ok(Value::Float8(a_f + b))
            }
            (Value::Float8(a), Value::Numeric(b)) => {
                let b_f = b
                    .parse::<f64>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Float8(a + b_f))
            }
            (Value::Numeric(a), Value::Float4(b)) => {
                let a_f = a
                    .parse::<f32>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                Ok(Value::Float4(a_f + b))
            }
            (Value::Float4(a), Value::Numeric(b)) => {
                let b_f = b
                    .parse::<f32>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Float4(a + b_f))
            }
            // Existing Int/Float operations
            (Value::Int4(a), Value::Int4(b)) => {
                let result = (*a as i64) + (*b as i64);
                Ok(i32::try_from(result).map_or(Value::Int8(result), Value::Int4))
            }
            (Value::Int8(a), Value::Int8(b)) => a
                .checked_add(*b)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT addition")),
            (Value::Float4(a), Value::Float4(b)) => Ok(Value::Float4(a + b)),
            (Value::Float8(a), Value::Float8(b)) => Ok(Value::Float8(a + b)),
            (Value::Int4(a), Value::Int8(b)) => (*a as i64)
                .checked_add(*b)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT addition")),
            (Value::Int8(a), Value::Int4(b)) => a
                .checked_add(*b as i64)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT addition")),
            // Cross-type Float/Int coercion
            (Value::Float4(a), Value::Int4(b)) => Ok(Value::Float4(a + (*b as f32))),
            (Value::Int4(a), Value::Float4(b)) => Ok(Value::Float4((*a as f32) + b)),
            (Value::Float8(a), Value::Int4(b)) => Ok(Value::Float8(a + (*b as f64))),
            (Value::Int4(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) + b)),
            (Value::Float4(a), Value::Int8(b)) => Ok(Value::Float8((*a as f64) + (*b as f64))),
            (Value::Int8(a), Value::Float4(b)) => Ok(Value::Float8((*a as f64) + (*b as f64))),
            (Value::Float8(a), Value::Int8(b)) => Ok(Value::Float8(a + (*b as f64))),
            (Value::Int8(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) + b)),
            (Value::Float4(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) + b)),
            (Value::Float8(a), Value::Float4(b)) => Ok(Value::Float8(a + (*b as f64))),
            // Int2 coercion
            (Value::Int2(a), Value::Int4(b)) => {
                let result = (*a as i64) + (*b as i64);
                Ok(i32::try_from(result).map_or(Value::Int8(result), Value::Int4))
            }
            (Value::Int4(a), Value::Int2(b)) => {
                let result = (*a as i64) + (*b as i64);
                Ok(i32::try_from(result).map_or(Value::Int8(result), Value::Int4))
            }
            (Value::Int2(a), Value::Int8(b)) => (*a as i64)
                .checked_add(*b)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT addition")),
            (Value::Int8(a), Value::Int2(b)) => a
                .checked_add(*b as i64)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT addition")),
            (Value::Int2(a), Value::Int2(b)) => {
                let result = (*a as i32) + (*b as i32);
                Ok(i16::try_from(result).map_or(Value::Int4(result), Value::Int2))
            }
            (Value::Int2(a), Value::Float4(b)) => Ok(Value::Float4((*a as f32) + b)),
            (Value::Float4(a), Value::Int2(b)) => Ok(Value::Float4(a + (*b as f32))),
            (Value::Int2(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) + b)),
            (Value::Float8(a), Value::Int2(b)) => Ok(Value::Float8(a + (*b as f64))),
            // Timestamp + Interval arithmetic
            (Value::Timestamp(ts), Value::Interval(micros)) => {
                let duration = chrono::Duration::microseconds(*micros);
                let new_ts = *ts + duration;
                Ok(Value::Timestamp(new_ts))
            }
            (Value::Interval(micros), Value::Timestamp(ts)) => {
                let duration = chrono::Duration::microseconds(*micros);
                let new_ts = *ts + duration;
                Ok(Value::Timestamp(new_ts))
            }
            // Date + Interval arithmetic (add days)
            (Value::Date(d), Value::Interval(micros)) => {
                let days = (*micros / 86_400_000_000) as i64;
                let new_date = *d + chrono::Duration::days(days);
                Ok(Value::Date(new_date))
            }
            (Value::Interval(micros), Value::Date(d)) => {
                let days = (*micros / 86_400_000_000) as i64;
                let new_date = *d + chrono::Duration::days(days);
                Ok(Value::Date(new_date))
            }
            // Interval + Interval
            // checked_add: interval micros are a single i64; summing two large
            // intervals overflows and (with overflow-checks=true) panics, dropping
            // the connection (corpus interval seq 383-386). PostgreSQL returns
            // 'interval out of range'.
            (Value::Interval(a), Value::Interval(b)) => a
                .checked_add(*b)
                .map(Value::Interval)
                .ok_or_else(|| Error::query_execution("interval out of range")),
            _ => Err(Error::query_execution(format!("Cannot add {:?} and {:?}", left, right))),
        }
    }

    /// Subtraction operator with support for Numeric precision
    fn arithmetic_subtract(&self, left: &Value, right: &Value) -> Result<Value> {
        // SQL standard: NULL - anything = NULL
        if matches!(left, Value::Null) || matches!(right, Value::Null) {
            return Ok(Value::Null);
        }
        // PG NaN/±Infinity arithmetic (Inf-Inf=NaN, finite-Inf=-Inf, …).
        if let Some(v) =
            crate::sql::numeric_special::special_arith(crate::sql::numeric_special::ArithOp::Sub, left, right)?
        {
            return Ok(v);
        }
        match (left, right) {
            // Numeric - Numeric: preserve precision
            (Value::Numeric(a), Value::Numeric(b)) => {
                let a_dec = a
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                let b_dec = b
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Numeric(format!("{}", a_dec - b_dec)))
            }
            // Numeric - Int: convert int to numeric
            (Value::Numeric(a), Value::Int4(b)) => {
                let a_dec = a
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                let b_dec = Decimal::from(*b);
                Ok(Value::Numeric(format!("{}", a_dec - b_dec)))
            }
            (Value::Int4(a), Value::Numeric(b)) => {
                let a_dec = Decimal::from(*a);
                let b_dec = b
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Numeric(format!("{}", a_dec - b_dec)))
            }
            (Value::Numeric(a), Value::Int8(b)) => {
                let a_dec = a
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                let b_dec = Decimal::from(*b);
                Ok(Value::Numeric(format!("{}", a_dec - b_dec)))
            }
            (Value::Int8(a), Value::Numeric(b)) => {
                let a_dec = Decimal::from(*a);
                let b_dec = b
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Numeric(format!("{}", a_dec - b_dec)))
            }
            // Numeric - Float: convert to float
            (Value::Numeric(a), Value::Float8(b)) => {
                let a_f = a
                    .parse::<f64>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                Ok(Value::Float8(a_f - b))
            }
            (Value::Float8(a), Value::Numeric(b)) => {
                let b_f = b
                    .parse::<f64>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Float8(a - b_f))
            }
            (Value::Numeric(a), Value::Float4(b)) => {
                let a_f = a
                    .parse::<f32>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                Ok(Value::Float4(a_f - b))
            }
            (Value::Float4(a), Value::Numeric(b)) => {
                let b_f = b
                    .parse::<f32>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Float4(a - b_f))
            }
            // Existing Int/Float operations
            (Value::Int4(a), Value::Int4(b)) => {
                let result = (*a as i64) - (*b as i64);
                Ok(i32::try_from(result).map_or(Value::Int8(result), Value::Int4))
            }
            (Value::Int8(a), Value::Int8(b)) => a
                .checked_sub(*b)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT subtraction")),
            (Value::Float4(a), Value::Float4(b)) => Ok(Value::Float4(a - b)),
            (Value::Float8(a), Value::Float8(b)) => Ok(Value::Float8(a - b)),
            (Value::Int4(a), Value::Int8(b)) => (*a as i64)
                .checked_sub(*b)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT subtraction")),
            (Value::Int8(a), Value::Int4(b)) => a
                .checked_sub(*b as i64)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT subtraction")),
            // Cross-type Float/Int coercion
            (Value::Float4(a), Value::Int4(b)) => Ok(Value::Float4(a - (*b as f32))),
            (Value::Int4(a), Value::Float4(b)) => Ok(Value::Float4((*a as f32) - b)),
            (Value::Float8(a), Value::Int4(b)) => Ok(Value::Float8(a - (*b as f64))),
            (Value::Int4(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) - b)),
            (Value::Float4(a), Value::Int8(b)) => Ok(Value::Float8((*a as f64) - (*b as f64))),
            (Value::Int8(a), Value::Float4(b)) => Ok(Value::Float8((*a as f64) - (*b as f64))),
            (Value::Float8(a), Value::Int8(b)) => Ok(Value::Float8(a - (*b as f64))),
            (Value::Int8(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) - b)),
            (Value::Float4(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) - b)),
            (Value::Float8(a), Value::Float4(b)) => Ok(Value::Float8(a - (*b as f64))),
            // Int2 coercion
            (Value::Int2(a), Value::Int4(b)) => {
                let result = (*a as i64) - (*b as i64);
                Ok(i32::try_from(result).map_or(Value::Int8(result), Value::Int4))
            }
            (Value::Int4(a), Value::Int2(b)) => {
                let result = (*a as i64) - (*b as i64);
                Ok(i32::try_from(result).map_or(Value::Int8(result), Value::Int4))
            }
            (Value::Int2(a), Value::Int8(b)) => (*a as i64)
                .checked_sub(*b)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT subtraction")),
            (Value::Int8(a), Value::Int2(b)) => a
                .checked_sub(*b as i64)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT subtraction")),
            (Value::Int2(a), Value::Int2(b)) => {
                let result = (*a as i32) - (*b as i32);
                Ok(i16::try_from(result).map_or(Value::Int4(result), Value::Int2))
            }
            (Value::Int2(a), Value::Float4(b)) => Ok(Value::Float4((*a as f32) - b)),
            (Value::Float4(a), Value::Int2(b)) => Ok(Value::Float4(a - (*b as f32))),
            (Value::Int2(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) - b)),
            (Value::Float8(a), Value::Int2(b)) => Ok(Value::Float8(a - (*b as f64))),
            // Timestamp - Interval arithmetic
            (Value::Timestamp(ts), Value::Interval(micros)) => {
                let duration = chrono::Duration::microseconds(*micros);
                let new_ts = *ts - duration;
                Ok(Value::Timestamp(new_ts))
            }
            // Date - Interval arithmetic (subtract days)
            (Value::Date(d), Value::Interval(micros)) => {
                let days = (*micros / 86_400_000_000) as i64;
                let new_date = *d - chrono::Duration::days(days);
                Ok(Value::Date(new_date))
            }
            // Timestamp - Timestamp = Interval
            (Value::Timestamp(a), Value::Timestamp(b)) => {
                let diff = *a - *b;
                let micros = diff.num_microseconds().unwrap_or(0);
                Ok(Value::Interval(micros))
            }
            // Date - Date = Interval (in days)
            (Value::Date(a), Value::Date(b)) => {
                let diff = *a - *b;
                let micros = diff.num_days() * 86_400_000_000;
                Ok(Value::Interval(micros))
            }
            // Interval - Interval
            // checked_sub mirrors checked_add in arithmetic_add: an i64
            // microsecond overflow panics under overflow-checks; PostgreSQL
            // returns 'interval out of range' (corpus interval seq 383-386).
            (Value::Interval(a), Value::Interval(b)) => a
                .checked_sub(*b)
                .map(Value::Interval)
                .ok_or_else(|| Error::query_execution("interval out of range")),
            _ => Err(Error::query_execution(format!(
                "Cannot subtract {:?} and {:?}",
                left, right
            ))),
        }
    }

    fn parse_interval_factor(val: &Value) -> Result<Option<f64>> {
        match val {
            Value::Int2(n) => Ok(Some(f64::from(*n))),
            Value::Int4(n) => Ok(Some(f64::from(*n))),
            Value::Int8(n) => Ok(Some(*n as f64)),
            Value::Float4(f) => Ok(Some(f64::from(*f))),
            Value::Float8(f) => Ok(Some(*f)),
            Value::Numeric(s) => s
                .trim()
                .parse::<f64>()
                .map(Some)
                .map_err(|e| Error::query_execution(format!("Invalid numeric value '{s}': {e}"))),
            _ => Ok(None),
        }
    }

    fn finish_interval_f64(scaled: f64) -> Result<Value> {
        let rounded = scaled.round();
        if !rounded.is_finite() || rounded < (i64::MIN as f64) || rounded >= (i64::MAX as f64) {
            return Err(Error::sql_state("22003", "interval out of range"));
        }
        Ok(Value::Interval(rounded as i64))
    }

    /// Multiplication operator with support for Numeric precision
    fn arithmetic_multiply(&self, left: &Value, right: &Value) -> Result<Value> {
        // SQL standard: NULL * anything = NULL
        if matches!(left, Value::Null) || matches!(right, Value::Null) {
            return Ok(Value::Null);
        }
        match (left, right) {
            (Value::Interval(us), other) | (other, Value::Interval(us)) => match other {
                Value::Int2(n) => {
                    return us
                        .checked_mul(i64::from(*n))
                        .map(Value::Interval)
                        .ok_or_else(|| Error::sql_state("22003", "interval out of range"));
                }
                Value::Int4(n) => {
                    return us
                        .checked_mul(i64::from(*n))
                        .map(Value::Interval)
                        .ok_or_else(|| Error::sql_state("22003", "interval out of range"));
                }
                Value::Int8(n) => {
                    return us
                        .checked_mul(*n)
                        .map(Value::Interval)
                        .ok_or_else(|| Error::sql_state("22003", "interval out of range"));
                }
                _ => {
                    if let Some(factor) = Self::parse_interval_factor(other)? {
                        if !factor.is_finite() {
                            return Err(Error::sql_state("22003", "interval out of range"));
                        }
                        return Self::finish_interval_f64(*us as f64 * factor);
                    }
                }
            },
            _ => {}
        }
        // PG NaN/±Infinity arithmetic (Inf*0=NaN, sign of In*finite, …).
        if let Some(v) =
            crate::sql::numeric_special::special_arith(crate::sql::numeric_special::ArithOp::Mul, left, right)?
        {
            return Ok(v);
        }
        match (left, right) {
            // Numeric * Numeric: preserve precision
            (Value::Numeric(a), Value::Numeric(b)) => {
                let a_dec = a
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                let b_dec = b
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Numeric(format!("{}", a_dec * b_dec)))
            }
            // Numeric * Int: convert int to numeric
            (Value::Numeric(a), Value::Int4(b)) => {
                let a_dec = a
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                let b_dec = Decimal::from(*b);
                Ok(Value::Numeric(format!("{}", a_dec * b_dec)))
            }
            (Value::Int4(a), Value::Numeric(b)) => {
                let a_dec = Decimal::from(*a);
                let b_dec = b
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Numeric(format!("{}", a_dec * b_dec)))
            }
            (Value::Numeric(a), Value::Int8(b)) => {
                let a_dec = a
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                let b_dec = Decimal::from(*b);
                Ok(Value::Numeric(format!("{}", a_dec * b_dec)))
            }
            (Value::Int8(a), Value::Numeric(b)) => {
                let a_dec = Decimal::from(*a);
                let b_dec = b
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Numeric(format!("{}", a_dec * b_dec)))
            }
            // Numeric * Float: convert to float
            (Value::Numeric(a), Value::Float8(b)) => {
                let a_f = a
                    .parse::<f64>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                Ok(Value::Float8(a_f * b))
            }
            (Value::Float8(a), Value::Numeric(b)) => {
                let b_f = b
                    .parse::<f64>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Float8(a * b_f))
            }
            (Value::Numeric(a), Value::Float4(b)) => {
                let a_f = a
                    .parse::<f32>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                Ok(Value::Float4(a_f * b))
            }
            (Value::Float4(a), Value::Numeric(b)) => {
                let b_f = b
                    .parse::<f32>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Float4(a * b_f))
            }
            // Existing Int/Float operations
            (Value::Int4(a), Value::Int4(b)) => {
                let result = (*a as i64) * (*b as i64);
                Ok(i32::try_from(result).map_or(Value::Int8(result), Value::Int4))
            }
            (Value::Int8(a), Value::Int8(b)) => a
                .checked_mul(*b)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT multiplication")),
            (Value::Float4(a), Value::Float4(b)) => Ok(Value::Float4(a * b)),
            (Value::Float8(a), Value::Float8(b)) => Ok(Value::Float8(a * b)),
            (Value::Int4(a), Value::Int8(b)) => (*a as i64)
                .checked_mul(*b)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT multiplication")),
            (Value::Int8(a), Value::Int4(b)) => a
                .checked_mul(*b as i64)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT multiplication")),
            // Cross-type Float/Int coercion
            (Value::Float4(a), Value::Int4(b)) => Ok(Value::Float4(a * (*b as f32))),
            (Value::Int4(a), Value::Float4(b)) => Ok(Value::Float4((*a as f32) * b)),
            (Value::Float8(a), Value::Int4(b)) => Ok(Value::Float8(a * (*b as f64))),
            (Value::Int4(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) * b)),
            (Value::Float4(a), Value::Int8(b)) => Ok(Value::Float8((*a as f64) * (*b as f64))),
            (Value::Int8(a), Value::Float4(b)) => Ok(Value::Float8((*a as f64) * (*b as f64))),
            (Value::Float8(a), Value::Int8(b)) => Ok(Value::Float8(a * (*b as f64))),
            (Value::Int8(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) * b)),
            (Value::Float4(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) * b)),
            (Value::Float8(a), Value::Float4(b)) => Ok(Value::Float8(a * (*b as f64))),
            // Int2 coercion
            (Value::Int2(a), Value::Int4(b)) => {
                let result = (*a as i64) * (*b as i64);
                Ok(i32::try_from(result).map_or(Value::Int8(result), Value::Int4))
            }
            (Value::Int4(a), Value::Int2(b)) => {
                let result = (*a as i64) * (*b as i64);
                Ok(i32::try_from(result).map_or(Value::Int8(result), Value::Int4))
            }
            (Value::Int2(a), Value::Int8(b)) => (*a as i64)
                .checked_mul(*b)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT multiplication")),
            (Value::Int8(a), Value::Int2(b)) => a
                .checked_mul(*b as i64)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT multiplication")),
            (Value::Int2(a), Value::Int2(b)) => {
                let result = (*a as i32) * (*b as i32);
                Ok(i16::try_from(result).map_or(Value::Int4(result), Value::Int2))
            }
            (Value::Int2(a), Value::Float4(b)) => Ok(Value::Float4((*a as f32) * b)),
            (Value::Float4(a), Value::Int2(b)) => Ok(Value::Float4(a * (*b as f32))),
            (Value::Int2(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) * b)),
            (Value::Float8(a), Value::Int2(b)) => Ok(Value::Float8(a * (*b as f64))),
            _ => Err(Error::query_execution(format!(
                "Cannot multiply {:?} and {:?}",
                left, right
            ))),
        }
    }

    /// Division operator with support for Numeric precision
    fn arithmetic_divide(&self, left: &Value, right: &Value) -> Result<Value> {
        // SQL standard: NULL / anything = NULL
        if matches!(left, Value::Null) || matches!(right, Value::Null) {
            return Ok(Value::Null);
        }
        if let Value::Interval(us) = left {
            if let Some(divisor) = Self::parse_interval_factor(right)? {
                if divisor == 0.0 {
                    return Err(Error::sql_state("22012", "division by zero"));
                }
                if !divisor.is_finite() {
                    return Err(Error::sql_state("22003", "interval out of range"));
                }
                return Self::finish_interval_f64(*us as f64 / divisor);
            }
        }
        // PG NaN/±Infinity arithmetic (Inf/Inf=NaN, finite/Inf=0, NaN/0=NaN;
        // Inf/0 still raises division-by-zero).
        if let Some(v) =
            crate::sql::numeric_special::special_arith(crate::sql::numeric_special::ArithOp::Div, left, right)?
        {
            return Ok(v);
        }
        match (left, right) {
            // Numeric / Numeric: preserve precision
            (Value::Numeric(a), Value::Numeric(b)) => {
                let a_dec = a
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                let b_dec = b
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Numeric(format!("{}", a_dec / b_dec)))
            }
            // Numeric / Int: convert int to numeric
            (Value::Numeric(a), Value::Int4(b)) => {
                let a_dec = a
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                let b_dec = Decimal::from(*b);
                Ok(Value::Numeric(format!("{}", a_dec / b_dec)))
            }
            (Value::Int4(a), Value::Numeric(b)) => {
                let a_dec = Decimal::from(*a);
                let b_dec = b
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Numeric(format!("{}", a_dec / b_dec)))
            }
            (Value::Numeric(a), Value::Int8(b)) => {
                let a_dec = a
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                let b_dec = Decimal::from(*b);
                Ok(Value::Numeric(format!("{}", a_dec / b_dec)))
            }
            (Value::Int8(a), Value::Numeric(b)) => {
                let a_dec = Decimal::from(*a);
                let b_dec = b
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Numeric(format!("{}", a_dec / b_dec)))
            }
            // Numeric / Float: convert to float
            (Value::Numeric(a), Value::Float8(b)) => {
                let a_f = a
                    .parse::<f64>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                Ok(Value::Float8(a_f / b))
            }
            (Value::Float8(a), Value::Numeric(b)) => {
                let b_f = b
                    .parse::<f64>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Float8(a / b_f))
            }
            (Value::Numeric(a), Value::Float4(b)) => {
                let a_f = a
                    .parse::<f32>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", a, e)))?;
                Ok(Value::Float4(a_f / b))
            }
            (Value::Float4(a), Value::Numeric(b)) => {
                let b_f = b
                    .parse::<f32>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", b, e)))?;
                Ok(Value::Float4(a / b_f))
            }
            // Existing Int/Float operations
            (Value::Int4(a), Value::Int4(b)) => {
                let result = (*a as i64) / (*b as i64);
                Ok(i32::try_from(result).map_or(Value::Int8(result), Value::Int4))
            }
            (Value::Int8(a), Value::Int8(b)) => a
                .checked_div(*b)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT division")),
            (Value::Float4(a), Value::Float4(b)) => Ok(Value::Float4(a / b)),
            (Value::Float8(a), Value::Float8(b)) => Ok(Value::Float8(a / b)),
            (Value::Int4(a), Value::Int8(b)) => (*a as i64)
                .checked_div(*b)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT division")),
            (Value::Int8(a), Value::Int4(b)) => a
                .checked_div(*b as i64)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT division")),
            // Cross-type Float/Int coercion
            (Value::Float4(a), Value::Int4(b)) => Ok(Value::Float4(a / (*b as f32))),
            (Value::Int4(a), Value::Float4(b)) => Ok(Value::Float4((*a as f32) / b)),
            (Value::Float8(a), Value::Int4(b)) => Ok(Value::Float8(a / (*b as f64))),
            (Value::Int4(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) / b)),
            (Value::Float4(a), Value::Int8(b)) => Ok(Value::Float8((*a as f64) / (*b as f64))),
            (Value::Int8(a), Value::Float4(b)) => Ok(Value::Float8((*a as f64) / (*b as f64))),
            (Value::Float8(a), Value::Int8(b)) => Ok(Value::Float8(a / (*b as f64))),
            (Value::Int8(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) / b)),
            (Value::Float4(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) / b)),
            (Value::Float8(a), Value::Float4(b)) => Ok(Value::Float8(a / (*b as f64))),
            // Int2 coercion
            (Value::Int2(a), Value::Int4(b)) => {
                let result = (*a as i64) / (*b as i64);
                Ok(i32::try_from(result).map_or(Value::Int8(result), Value::Int4))
            }
            (Value::Int4(a), Value::Int2(b)) => {
                let result = (*a as i64) / (*b as i64);
                Ok(i32::try_from(result).map_or(Value::Int8(result), Value::Int4))
            }
            (Value::Int2(a), Value::Int8(b)) => (*a as i64)
                .checked_div(*b)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT division")),
            (Value::Int8(a), Value::Int2(b)) => a
                .checked_div(*b as i64)
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("integer overflow: BIGINT division")),
            (Value::Int2(a), Value::Int2(b)) => {
                let result = (*a as i32) / (*b as i32);
                Ok(i16::try_from(result).map_or(Value::Int4(result), Value::Int2))
            }
            (Value::Int2(a), Value::Float4(b)) => Ok(Value::Float4((*a as f32) / b)),
            (Value::Float4(a), Value::Int2(b)) => Ok(Value::Float4(a / (*b as f32))),
            (Value::Int2(a), Value::Float8(b)) => Ok(Value::Float8((*a as f64) / b)),
            (Value::Float8(a), Value::Int2(b)) => Ok(Value::Float8(a / (*b as f64))),
            _ => Err(Error::query_execution(format!(
                "Cannot divide {:?} and {:?}",
                left, right
            ))),
        }
    }

    /// MySQL `/` operator: exact decimal division with `div_precision_increment = 4`
    /// for integer and numeric operands, preserving `Float4`/`Float8`, `Interval`,
    /// `PgScalar`, `Null`, and division-by-zero behavior.
    fn eval_mysql_div(&self, arg_values: &[Value]) -> Result<Value> {
        let [left, right] = arg_values else {
            return Err(Error::query_execution("__mysql_div requires exactly 2 arguments"));
        };
        if matches!(left, Value::Null) || matches!(right, Value::Null) {
            return Ok(Value::Null);
        }
        if matches!(left, Value::PgScalar(_)) || matches!(right, Value::PgScalar(_)) {
            if let Some(v) = crate::pg_scalar::eval_arith('/', left, right)? {
                return Ok(v);
            }
        }
        if matches!(left, Value::Interval(_)) {
            return self.arithmetic_divide(left, right);
        }
        if let Some(v) =
            crate::sql::numeric_special::special_arith(crate::sql::numeric_special::ArithOp::Div, left, right)?
        {
            return Ok(v);
        }
        if self.is_zero(right) {
            return Err(Error::sql_state("22012", "Division by zero"));
        }
        if matches!(left, Value::Float4(_) | Value::Float8(_))
            || matches!(right, Value::Float4(_) | Value::Float8(_))
        {
            return self.arithmetic_divide(left, right);
        }
        fn to_decimal(v: &Value) -> Option<Result<Decimal>> {
            match v {
                Value::Boolean(b) => Some(Ok(Decimal::from(i64::from(*b)))),
                Value::Int2(n) => Some(Ok(Decimal::from(*n))),
                Value::Int4(n) => Some(Ok(Decimal::from(*n))),
                Value::Int8(n) => Some(Ok(Decimal::from(*n))),
                Value::Numeric(s) => Some(
                    s.parse::<Decimal>()
                        .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", s, e))),
                ),
                _ => None,
            }
        }
        if let (Some(l_res), Some(r_res)) = (to_decimal(left), to_decimal(right)) {
            let l_dec = l_res?;
            let r_dec = r_res?;
            if r_dec.is_zero() {
                return Err(Error::sql_state("22012", "Division by zero"));
            }
            let q = l_dec
                .checked_div(r_dec)
                .ok_or_else(|| Error::query_execution("Numeric division overflow"))?;
            let target_scale = (l_dec.scale().saturating_add(4)).min(28) as i32;
            let scaled = scale_numeric_decimal(q, target_scale, true);
            return Ok(Value::Numeric(scaled.to_string()));
        }
        self.arithmetic_divide(left, right)
    }

    /// MySQL `DIV` operator: truncated integer quotient toward zero.
    fn eval_mysql_int_div(&self, arg_values: &[Value]) -> Result<Value> {
        let [left, right] = arg_values else {
            return Err(Error::query_execution("DIV requires exactly 2 arguments"));
        };
        if matches!(left, Value::Null) || matches!(right, Value::Null) {
            return Ok(Value::Null);
        }
        if self.is_zero(right) {
            return Err(Error::sql_state("22012", "Division by zero"));
        }
        fn to_decimal(v: &Value) -> Result<Decimal> {
            match v {
                Value::Boolean(b) => Ok(Decimal::from(i64::from(*b))),
                Value::Int2(n) => Ok(Decimal::from(*n)),
                Value::Int4(n) => Ok(Decimal::from(*n)),
                Value::Int8(n) => Ok(Decimal::from(*n)),
                Value::Float4(f) => Decimal::try_from(*f)
                    .map_err(|e| Error::query_execution(format!("Invalid float for DIV: {e}"))),
                Value::Float8(f) => Decimal::try_from(*f)
                    .map_err(|e| Error::query_execution(format!("Invalid float for DIV: {e}"))),
                Value::Numeric(s) | Value::String(s) => s
                    .trim()
                    .parse::<Decimal>()
                    .map_err(|e| Error::query_execution(format!("Invalid numeric value '{}': {}", s, e))),
                other => Err(Error::query_execution(format!("Cannot apply DIV to {:?}", other))),
            }
        }
        let l = to_decimal(left)?;
        let r = to_decimal(right)?;
        if r.is_zero() {
            return Err(Error::sql_state("22012", "Division by zero"));
        }
        let q = l
            .checked_div(r)
            .ok_or_else(|| Error::query_execution("Numeric division overflow"))?
            .trunc();
        if let Some(i) = q.to_i64() {
            Ok(Value::Int8(i))
        } else {
            let text = if q.is_zero() {
                "0".to_string()
            } else {
                q.normalize().to_string()
            };
            Ok(Value::Numeric(text))
        }
    }

    /// Convert a value to boolean
    fn to_boolean(&self, value: &Value) -> Result<bool> {
        match value {
            Value::Boolean(b) => Ok(*b),
            Value::Null => Ok(false),
            _ => Err(Error::query_execution(format!("Cannot convert {:?} to boolean", value))),
        }
    }

    /// Convert a value to an `Option<bool>` for SQL three-valued logic.
    /// Returns `None` for NULL, `Some(true/false)` for booleans.
    fn to_tri_bool(value: &Value) -> Result<Option<bool>> {
        match value {
            Value::Boolean(b) => Ok(Some(*b)),
            Value::Null => Ok(None),
            _ => Err(Error::query_execution(format!("Cannot convert {:?} to boolean", value))),
        }
    }

    /// SQL three-valued AND on two already-evaluated values.
    ///
    /// Truth table:
    /// - false AND anything = false
    /// - true  AND true     = true
    /// - true  AND false    = false
    /// - true  AND NULL     = NULL
    /// - NULL  AND false    = false
    /// - NULL  AND true     = NULL
    /// - NULL  AND NULL     = NULL
    fn three_valued_and(left: &Value, right: &Value) -> Result<Value> {
        let l = Self::to_tri_bool(left)?;
        let r = Self::to_tri_bool(right)?;
        match (l, r) {
            (Some(false), _) | (_, Some(false)) => Ok(Value::Boolean(false)),
            (Some(true), Some(true)) => Ok(Value::Boolean(true)),
            _ => Ok(Value::Null), // At least one NULL and neither is false
        }
    }

    /// SQL three-valued OR on two already-evaluated values.
    ///
    /// Truth table:
    /// - true  OR anything = true
    /// - false OR false    = false
    /// - false OR true     = true
    /// - false OR NULL     = NULL
    /// - NULL  OR true     = true
    /// - NULL  OR false    = NULL
    /// - NULL  OR NULL     = NULL
    fn three_valued_or(left: &Value, right: &Value) -> Result<Value> {
        let l = Self::to_tri_bool(left)?;
        let r = Self::to_tri_bool(right)?;
        match (l, r) {
            (Some(true), _) | (_, Some(true)) => Ok(Value::Boolean(true)),
            (Some(false), Some(false)) => Ok(Value::Boolean(false)),
            _ => Ok(Value::Null), // At least one NULL and neither is true
        }
    }

    /// Short-circuit AND evaluation with SQL three-valued NULL logic.
    ///
    /// Evaluates the left side first. If left is definitively false, returns
    /// false without evaluating the right side (preventing errors like
    /// comparing NULL values on the right side).
    fn evaluate_and_short_circuit(&self, left: &LogicalExpr, right: &LogicalExpr, tuple: &Tuple) -> Result<Value> {
        let left_val = self.evaluate(left, tuple)?;
        match &left_val {
            // false AND anything = false (short-circuit)
            Value::Boolean(false) => Ok(Value::Boolean(false)),
            // true AND right = right (must evaluate right)
            Value::Boolean(true) => {
                let right_val = self.evaluate(right, tuple)?;
                match &right_val {
                    Value::Boolean(b) => Ok(Value::Boolean(*b)),
                    Value::Null => Ok(Value::Null),
                    _ => Err(Error::query_execution(format!(
                        "Cannot convert {:?} to boolean",
                        right_val
                    ))),
                }
            }
            // NULL AND right: must evaluate right to check for false
            // NULL AND false = false, NULL AND true = NULL, NULL AND NULL = NULL
            Value::Null => {
                let right_val = self.evaluate(right, tuple)?;
                match &right_val {
                    Value::Boolean(false) => Ok(Value::Boolean(false)),
                    Value::Boolean(true) | Value::Null => Ok(Value::Null),
                    _ => Err(Error::query_execution(format!(
                        "Cannot convert {:?} to boolean",
                        right_val
                    ))),
                }
            }
            _ => Err(Error::query_execution(format!(
                "Cannot convert {:?} to boolean",
                left_val
            ))),
        }
    }

    /// Short-circuit OR evaluation with SQL three-valued NULL logic.
    ///
    /// Evaluates the left side first. If left is definitively true, returns
    /// true without evaluating the right side.
    fn evaluate_or_short_circuit(&self, left: &LogicalExpr, right: &LogicalExpr, tuple: &Tuple) -> Result<Value> {
        let left_val = self.evaluate(left, tuple)?;
        match &left_val {
            // true OR anything = true (short-circuit)
            Value::Boolean(true) => Ok(Value::Boolean(true)),
            // false OR right = right (must evaluate right)
            Value::Boolean(false) => {
                let right_val = self.evaluate(right, tuple)?;
                match &right_val {
                    Value::Boolean(b) => Ok(Value::Boolean(*b)),
                    Value::Null => Ok(Value::Null),
                    _ => Err(Error::query_execution(format!(
                        "Cannot convert {:?} to boolean",
                        right_val
                    ))),
                }
            }
            // NULL OR right: must evaluate right to check for true
            // NULL OR true = true, NULL OR false = NULL, NULL OR NULL = NULL
            Value::Null => {
                let right_val = self.evaluate(right, tuple)?;
                match &right_val {
                    Value::Boolean(true) => Ok(Value::Boolean(true)),
                    Value::Boolean(false) | Value::Null => Ok(Value::Null),
                    _ => Err(Error::query_execution(format!(
                        "Cannot convert {:?} to boolean",
                        right_val
                    ))),
                }
            }
            _ => Err(Error::query_execution(format!(
                "Cannot convert {:?} to boolean",
                left_val
            ))),
        }
    }

    /// Check if a value is zero
    fn is_zero(&self, value: &Value) -> bool {
        match value {
            Value::Int2(0) | Value::Int4(0) | Value::Int8(0) | Value::Float4(0.0) | Value::Float8(0.0) => true,
            Value::Numeric(n) => {
                // Check if numeric string represents zero
                match n.parse::<Decimal>() {
                    Ok(dec) => dec == Decimal::from(0),
                    Err(_) => false,
                }
            }
            _ => false,
        }
    }

    /// Compute vector distance between two vectors
    fn vector_distance_op<F>(&self, left: &Value, right: &Value, distance_fn: F) -> Result<Value>
    where
        F: Fn(&[f32], &[f32]) -> f32,
    {
        // ONE coercion rule for both operands, shared with the HNSW fast path
        // and `cast_value`: `[…]`, `{…}` (what the PG wire printed through
        // v4.29.0) and bare `a,b,c` are all vectors; anything else is an
        // ERROR on every operator — identically for `<->`, `<=>` and `<#>`.
        fn operand(side: &str, v: &Value, other: &Value) -> Result<Vec<f32>> {
            match v {
                Value::Vector(x) => Ok(x.clone()),
                Value::Array(items) => items
                    .iter()
                    .map(|it| match it {
                        Value::Float4(f) => Ok(*f),
                        Value::Float8(f) => Ok(*f as f32),
                        Value::Int2(i) => Ok(*i as f32),
                        Value::Int4(i) => Ok(*i as f32),
                        Value::Int8(i) => Ok(*i as f32),
                        o => Err(Error::query_execution(format!(
                            "Vector distance operators require numeric array elements, got {o:?}"
                        ))),
                    })
                    .collect(),
                Value::String(text) => crate::types::parse_vector_text(text).ok_or_else(|| {
                    Error::query_execution(format!(
                        "Vector distance operators require vector operands: the {side} operand {:?} is not a vector \
                         literal (expected '[1,2,3]' or '{{1,2,3}}'); the other operand is {}",
                        text,
                        match other {
                            Value::Vector(o) => format!("a {}-dimensional vector", o.len()),
                            o => format!("{o:?}"),
                        }
                    ))
                }),
                o => Err(Error::query_execution(format!(
                    "Vector distance operators require vector operands, got {o:?}"
                ))),
            }
        }
        let left_opt = match left {
            Value::Null => None,
            _ => Some(operand("left", left, right)?),
        };
        let right_opt = match right {
            Value::Null => None,
            _ => Some(operand("right", right, left)?),
        };
        let (Some(left_vec), Some(right_vec)) = (left_opt, right_opt) else {
            return Ok(Value::Null);
        };
        if left_vec.len() != right_vec.len() {
            return Err(Error::query_execution(format!(
                "Vector dimension mismatch: {} vs {}",
                left_vec.len(),
                right_vec.len()
            )));
        }
        let distance = distance_fn(&left_vec, &right_vec);
        Ok(Value::Float4(distance))
    }

    /// COSINE_SIMILARITY(v1, v2) - returns similarity (1 - cosine_distance)
    fn vector_cosine_similarity(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution(
                "COSINE_SIMILARITY requires exactly 2 vector arguments".to_string(),
            ));
        };
        let distance = self.vector_distance_op(a, b, crate::vector::cosine_distance)?;
        match distance {
            Value::Null => Ok(Value::Null),
            Value::Float4(d) => Ok(Value::Float4(1.0 - d)),
            _ => Err(Error::query_execution("Unexpected result type".to_string())),
        }
    }

    /// COSINE_DISTANCE(v1, v2) - returns cosine distance
    fn vector_cosine_distance(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution(
                "COSINE_DISTANCE requires exactly 2 vector arguments".to_string(),
            ));
        };
        self.vector_distance_op(a, b, crate::vector::cosine_distance)
    }

    /// L2_DISTANCE(v1, v2) - returns Euclidean distance
    fn vector_l2_distance(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution(
                "L2_DISTANCE requires exactly 2 vector arguments".to_string(),
            ));
        };
        self.vector_distance_op(a, b, crate::vector::l2_distance)
    }

    /// INNER_PRODUCT(v1, v2) - returns inner product distance
    fn vector_inner_product(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution(
                "INNER_PRODUCT requires exactly 2 vector arguments".to_string(),
            ));
        };
        self.vector_distance_op(a, b, crate::vector::inner_product_distance)
    }

    /// CODE_EMBED(text) - local code-embed feature SQL surface.
    fn code_embed(args: &[Value]) -> Result<Value> {
        let [text] = args else {
            return Err(Error::query_execution("CODE_EMBED requires exactly 1 text argument"));
        };
        let text = match text {
            Value::String(s) => s.as_str(),
            Value::Null => return Ok(Value::Null),
            other => {
                return Err(Error::query_execution(format!(
                    "CODE_EMBED requires a text argument, got {:?}",
                    other
                )))
            }
        };

        #[cfg(feature = "code-embed")]
        {
            use crate::code_graph::{Embedder, FastEmbedder};
            use once_cell::sync::OnceCell;

            static EMBEDDER: OnceCell<FastEmbedder> = OnceCell::new();
            let embedder = EMBEDDER.get_or_try_init(FastEmbedder::try_default)?;
            match embedder.embed(text)? {
                Some(vector) => Ok(Value::Vector(vector)),
                None => Ok(Value::Null),
            }
        }

        #[cfg(not(feature = "code-embed"))]
        {
            let _ = text;
            Err(Error::query_execution(
                "CODE_EMBED requires the 'code-embed' feature".to_string(),
            ))
        }
    }

    /// COALESCE(val1, val2, ...) - return first non-null value
    fn func_coalesce(&self, args: &[Value]) -> Result<Value> {
        for arg in args {
            if !matches!(arg, Value::Null) {
                return Ok(arg.clone());
            }
        }
        // All values are NULL, return NULL
        Ok(Value::Null)
    }

    /// NULLIF(val1, val2) - return NULL if val1 = val2, else val1
    fn func_nullif(&self, args: &[Value]) -> Result<Value> {
        let [val1, val2] = args else {
            return Err(Error::query_execution("NULLIF requires exactly 2 arguments"));
        };

        // If val1 equals val2, return NULL
        if self.values_equal(val1, val2) {
            Ok(Value::Null)
        } else {
            Ok(val1.clone())
        }
    }

    /// array_length(arr, dimension) - returns length of array dimension (1-based)
    /// PostgreSQL compatible: dimension is typically 1 for one-dimensional arrays
    fn array_length(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("array_length requires exactly two arguments"));
        };

        match (a, b) {
            (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
            (Value::Array(arr), Value::Int2(dim)) if *dim == 1 => Ok(Value::Int4(arr.len() as i32)),
            (Value::Array(arr), Value::Int4(dim)) if *dim == 1 => Ok(Value::Int4(arr.len() as i32)),
            (Value::Array(arr), Value::Int8(dim)) if *dim == 1 => Ok(Value::Int4(arr.len() as i32)),
            // Also support Vector type
            (Value::Vector(vec), Value::Int2(dim)) if *dim == 1 => Ok(Value::Int4(vec.len() as i32)),
            (Value::Vector(vec), Value::Int4(dim)) if *dim == 1 => Ok(Value::Int4(vec.len() as i32)),
            (Value::Vector(vec), Value::Int8(dim)) if *dim == 1 => Ok(Value::Int4(vec.len() as i32)),
            (Value::Array(_), _) | (Value::Vector(_), _) => {
                // Dimension other than 1 for one-dimensional array returns NULL
                Ok(Value::Null)
            }
            _ => Err(Error::query_execution(
                "array_length requires an array and an integer dimension",
            )),
        }
    }

    /// array_upper(arr, dimension) - returns upper bound of array dimension (1-based)
    fn array_upper(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("array_upper requires exactly two arguments"));
        };

        match (a, b) {
            (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
            (Value::Array(arr), Value::Int2(dim)) if *dim == 1 => Ok(Value::Int4(arr.len() as i32)),
            (Value::Array(arr), Value::Int4(dim)) if *dim == 1 => Ok(Value::Int4(arr.len() as i32)),
            (Value::Array(arr), Value::Int8(dim)) if *dim == 1 => Ok(Value::Int4(arr.len() as i32)),
            (Value::Array(_), _) => Ok(Value::Null),
            _ => Err(Error::query_execution(
                "array_upper requires an array and an integer dimension",
            )),
        }
    }

    /// array_lower(arr, dimension) - returns lower bound of array dimension (always 1 in PostgreSQL)
    fn array_lower(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("array_lower requires exactly two arguments"));
        };

        match (a, b) {
            (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
            (Value::Array(arr), _) if arr.is_empty() => Ok(Value::Null),
            (Value::Array(_), Value::Int2(dim)) if *dim == 1 => Ok(Value::Int4(1)),
            (Value::Array(_), Value::Int4(dim)) if *dim == 1 => Ok(Value::Int4(1)),
            (Value::Array(_), Value::Int8(dim)) if *dim == 1 => Ok(Value::Int4(1)),
            (Value::Array(_), _) => Ok(Value::Null),
            _ => Err(Error::query_execution(
                "array_lower requires an array and an integer dimension",
            )),
        }
    }

    /// array_append(arr, element) - appends element to array
    fn array_append(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("array_append requires exactly two arguments"));
        };

        match (a, b) {
            (Value::Array(arr), elem) => {
                let mut result = arr.clone();
                result.push(elem.clone());
                Ok(Value::Array(result))
            }
            (Value::Null, elem) => Ok(Value::Array(vec![elem.clone()])),
            _ => Err(Error::query_execution(
                "array_append requires an array as first argument",
            )),
        }
    }

    /// array_prepend(element, arr) - prepends element to array
    fn array_prepend(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("array_prepend requires exactly two arguments"));
        };

        match (a, b) {
            (elem, Value::Array(arr)) => {
                let mut result = vec![elem.clone()];
                result.extend(arr.clone());
                Ok(Value::Array(result))
            }
            (elem, Value::Null) => Ok(Value::Array(vec![elem.clone()])),
            _ => Err(Error::query_execution(
                "array_prepend requires an array as second argument",
            )),
        }
    }

    /// array_cat(arr1, arr2) - concatenates two arrays
    fn array_cat(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("array_cat requires exactly two arguments"));
        };

        self.array_concat_op(a, b)
    }

    /// array_remove(arr, element) - removes all occurrences of element from array
    fn array_remove(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("array_remove requires exactly two arguments"));
        };

        match (a, b) {
            (Value::Array(arr), elem) => {
                let result: Vec<Value> = arr.iter().filter(|v| *v != elem).cloned().collect();
                Ok(Value::Array(result))
            }
            (Value::Null, _) => Ok(Value::Null),
            _ => Err(Error::query_execution(
                "array_remove requires an array as first argument",
            )),
        }
    }

    /// array_position(arr, element) - returns 1-based position of first occurrence
    fn array_position(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("array_position requires exactly two arguments"));
        };

        match (a, b) {
            (Value::Array(arr), elem) => {
                for (i, v) in arr.iter().enumerate() {
                    if v == elem {
                        return Ok(Value::Int4((i + 1) as i32)); // 1-based index
                    }
                }
                Ok(Value::Null)
            }
            (Value::Null, _) => Ok(Value::Null),
            _ => Err(Error::query_execution(
                "array_position requires an array as first argument",
            )),
        }
    }

    /// cardinality(arr) - returns total number of elements in array
    fn array_cardinality(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("cardinality requires exactly one argument"));
        };

        match arg {
            Value::Array(arr) => Ok(Value::Int8(arr.len() as i64)),
            Value::Vector(vec) => Ok(Value::Int8(vec.len() as i64)),
            Value::Null => Ok(Value::Null),
            _ => Err(Error::query_execution("cardinality requires an array argument")),
        }
    }

    /// JSON get operator: -> or ->>
    /// Extracts field from JSON object
    /// If as_text is true, returns text value (->>), otherwise returns JSON (->)
    fn json_get_op(&self, json_val: &Value, key_val: &Value, as_text: bool) -> Result<Value> {
        let op = if as_text { "->>" } else { "->" };
        // Left operand: native JSON, or an untyped/TEXT operand parsed as JSON
        // (see `json_operand` for the unknown-literal rule). NULL -> NULL.
        let json = match json_operand(json_val, op, "left")? {
            Some(j) => j,
            None => return Ok(Value::Null),
        };

        let key = match key_val {
            Value::String(s) => s.as_str(),
            Value::Int4(i) => {
                // Array index access
                if let Some(arr) = json.as_array() {
                    let idx = if *i < 0 {
                        // Negative index: count from end
                        (arr.len() as i32 + i) as usize
                    } else {
                        *i as usize
                    };

                    return if let Some(elem) = arr.get(idx) {
                        if as_text {
                            // Return as text
                            match elem {
                                serde_json::Value::String(s) => Ok(Value::String(s.clone())),
                                _ => Ok(Value::String(elem.to_string())),
                            }
                        } else {
                            // Return as JSON
                            Ok(Value::Json(elem.to_string()))
                        }
                    } else {
                        Ok(Value::Null)
                    };
                }
                return Err(Error::query_execution(
                    "Integer index can only be used with JSON arrays",
                ));
            }
            Value::Null => return Ok(Value::Null),
            other => {
                return Err(Error::query_execution(format!(
                    "operator {op} needs a text key or an integer index on its right side, but got {}",
                    describe_operand(other)
                )))
            }
        };

        // Object field access
        if let Some(obj) = json.as_object() {
            if let Some(field) = obj.get(key) {
                if as_text {
                    // Return as text
                    match field {
                        serde_json::Value::String(s) => Ok(Value::String(s.clone())),
                        _ => Ok(Value::String(field.to_string())),
                    }
                } else {
                    // Return as JSON
                    Ok(Value::Json(field.to_string()))
                }
            } else {
                Ok(Value::Null)
            }
        } else {
            Err(Error::query_execution("String key can only be used with JSON objects"))
        }
    }

    /// JSON path extraction operators: `#>` (JSON result) and `#>>` (text
    /// result). PostgreSQL's signature is `jsonb #> text[] → jsonb` /
    /// `jsonb #>> text[] → text`.
    ///
    /// The traversal itself is [`json_path_extract`] — the same one
    /// `jsonb_extract_path` uses — so `data #> '{a,b}'` and
    /// `jsonb_extract_path(data,'a','b')` are the same query by construction,
    /// not by coincidence.
    ///
    /// A path that does not exist yields SQL NULL, matching PostgreSQL; it is
    /// not an error.
    fn json_path_get_op(&self, json_val: &Value, path_val: &Value, as_text: bool) -> Result<Value> {
        let op = if as_text { "#>>" } else { "#>" };
        // Left operand: native JSON, or an untyped/TEXT operand parsed as JSON
        // (see `json_operand` for the unknown-literal rule). NULL -> NULL.
        let root = match json_operand(json_val, op, "left")? {
            Some(j) => j,
            None => return Ok(Value::Null),
        };

        // Right operand is text[]. An uncast literal `'{a,b}'` arrives as a
        // `Value::String` holding the PostgreSQL array text form — resolve it
        // the same way `?|`, `?&` and `= ANY($1)` do rather than rejecting it.
        // `ARRAY['a','b']` and a bound text[] parameter arrive as
        // `Value::Array` and need no conversion.
        let parsed_text_array = match path_val {
            Value::String(s) => Self::parse_pg_text_array(s),
            _ => None,
        };
        let path: &[Value] = match (path_val, &parsed_text_array) {
            (_, Some(elems)) => elems.as_slice(),
            (Value::Array(elems), _) => elems.as_slice(),
            (Value::Null, _) => return Ok(Value::Null),
            (other, _) => {
                return Err(Error::query_execution(format!(
                    "operator {op} needs a text array on its right side, but got {}",
                    describe_operand(other)
                )))
            }
        };

        match json_path_extract(root, path)? {
            Some(found) if as_text => Ok(json_value_as_text(&found)),
            Some(found) => Ok(Value::Json(found.to_string())),
            None => Ok(Value::Null),
        }
    }

    /// JSON contains operator: `@>` (and `<@`, which the dispatch swaps the
    /// operands of).
    ///
    /// `@>`/`<@` are overloaded in PostgreSQL: `jsonb @> jsonb` AND
    /// `anyarray @> anyarray`. The two never alias here because a SQL array is
    /// `Value::Array` while a JSON document is `Value::Json` (or an untyped
    /// `Value::String` literal) — so the array arm below is taken only when
    /// BOTH operands are real SQL arrays, and everything else is resolved as
    /// JSON.
    fn json_contains_op(&self, left: &Value, right: &Value) -> Result<Value> {
        // --- anyarray @> anyarray -------------------------------------------
        // Every element of the right array must appear in the left array.
        if let (Value::Array(l_elems), Value::Array(r_elems)) = (left, right) {
            let contained = r_elems.iter().all(|r| l_elems.iter().any(|l| self.values_equal(l, r)));
            return Ok(Value::Boolean(contained));
        }

        // --- jsonb @> jsonb --------------------------------------------------
        // NULL semantics are preserved from the original implementation:
        // a NULL left side contains nothing, and NULL is contained in anything.
        let left_json = match json_operand(left, "@>", "left")? {
            Some(j) => j,
            None => return Ok(Value::Boolean(false)),
        };
        let right_json = match json_operand(right, "@>", "right")? {
            Some(j) => j,
            None => return Ok(Value::Boolean(true)),
        };

        Ok(Value::Boolean(json_contains(&left_json, &right_json)))
    }

    /// JSON exists operator: ? or ?|
    /// Checks if key(s) exist in JSON object
    fn json_exists_op(&self, json_val: &Value, key_val: &Value, any: bool) -> Result<Value> {
        let op = if any { "?|" } else { "?" };
        let json = match json_operand(json_val, op, "left")? {
            Some(j) => j,
            None => return Ok(Value::Boolean(false)),
        };

        let obj = match json.as_object() {
            Some(o) => o,
            None => return Ok(Value::Boolean(false)),
        };

        // `?` takes a single text key; `?|` takes text[]. An untyped literal on
        // the right of `?|` arrives as the PostgreSQL array text form
        // (`'{a,b}'`) — resolve it the same way `= ANY($1)` does rather than
        // rejecting it.
        let key_val = match (any, key_val) {
            (true, Value::String(s)) => match Self::parse_pg_text_array(s) {
                Some(elems) => std::borrow::Cow::Owned(Value::Array(elems)),
                None => std::borrow::Cow::Borrowed(key_val),
            },
            _ => std::borrow::Cow::Borrowed(key_val),
        };

        match &*key_val {
            Value::String(key) => Ok(Value::Boolean(obj.contains_key(key.as_str()))),
            Value::Array(keys) => {
                // For ?| (any), return true if any key exists
                for key in keys {
                    if let Value::String(k) = key {
                        if obj.contains_key(k.as_str()) {
                            if any {
                                return Ok(Value::Boolean(true));
                            }
                        } else if !any {
                            // For ?&, if any key is missing, return false
                            return Ok(Value::Boolean(false));
                        }
                    }
                }
                // If any==true and we get here, no keys matched
                // If any==false and we get here, all keys matched
                Ok(Value::Boolean(!any))
            }
            Value::Null => Ok(Value::Null),
            other => Err(Error::query_execution(format!(
                "operator {op} needs a text key{} on its right side, but got {}",
                if any { " or a text array" } else { "" },
                describe_operand(other)
            ))),
        }
    }

    /// JSON exists all operator: ?&
    /// Checks if all keys exist in JSON object
    fn json_exists_all_op(&self, json_val: &Value, keys_val: &Value) -> Result<Value> {
        let json = match json_operand(json_val, "?&", "left")? {
            Some(j) => j,
            None => return Ok(Value::Boolean(false)),
        };

        let obj = match json.as_object() {
            Some(o) => o,
            None => return Ok(Value::Boolean(false)),
        };

        // Same unknown-literal resolution as `?|`: `'{a,b}'` with no cast is
        // the PostgreSQL text[] literal form, not an opaque string.
        let parsed_text_array = match keys_val {
            Value::String(s) => Self::parse_pg_text_array(s),
            _ => None,
        };
        let keys: &Vec<Value> = match (keys_val, &parsed_text_array) {
            (_, Some(elems)) => elems,
            (Value::Array(k), _) => k,
            (Value::Null, _) => return Ok(Value::Null),
            (other, _) => {
                return Err(Error::query_execution(format!(
                    "operator ?& needs a text array on its right side, but got {}",
                    describe_operand(other)
                )))
            }
        };

        // Check if all keys exist
        for key in keys {
            if let Value::String(k) = key {
                if !obj.contains_key(k.as_str()) {
                    return Ok(Value::Boolean(false));
                }
            }
        }

        Ok(Value::Boolean(true))
    }

    /// Float → INTEGER keeps the established truncation, but NaN / out-of-range
    /// values are an error rather than a saturated or wrapped integer (GH#58).
    fn float_to_i32(f: f64) -> Result<Value> {
        let t = f.trunc();
        if t.is_nan() || t < f64::from(i32::MIN) || t > f64::from(i32::MAX) {
            return Err(Error::query_execution(format!("integer out of range: {}", f)));
        }
        Ok(Value::Int4(t as i32))
    }

    /// Render a non-NULL value for a character cast, without SQL delimiters.
    fn cast_text_repr(value: Value) -> String {
        // Display renders SQL literals. Character casts store the value
        // itself; timestamps retain the existing UTC microsecond text format.
        match value {
            Value::String(s) | Value::Json(s) => s,
            Value::Bytes(b) if crate::sql::params::sql_dialect_name() == "mysql" => {
                String::from_utf8_lossy(&b).into_owned()
            }
            Value::Uuid(u) => u.to_string(),
            Value::Timestamp(ts) => ts.format("%Y-%m-%d %H:%M:%S%.6f+00").to_string(),
            Value::Date(date) => date.format("%Y-%m-%d").to_string(),
            Value::Time(time) => time.format("%H:%M:%S%.6f").to_string(),
            other => other.to_string(),
        }
    }

    /// Cast a value to a target data type.
    pub fn cast_value(&self, value: Value, target_type: &DataType) -> Result<Value> {
        use crate::DataType;

        // NULL casts to NULL for any type
        if matches!(value, Value::Null) {
            return Ok(Value::Null);
        }

        if target_type.is_pg_scalar_type() || matches!(value, Value::PgScalar(_)) {
            if let Some(converted) = crate::pg_scalar::cast_pg_scalar(&value, target_type)? {
                return Ok(converted);
            }
        }

        match target_type {
            DataType::Boolean => match value {
                Value::Boolean(b) => Ok(Value::Boolean(b)),
                Value::Int4(i) => Ok(Value::Boolean(i != 0)),
                Value::Int8(i) => Ok(Value::Boolean(i != 0)),
                Value::String(s) => crate::bool_text::parse(&s).map(Value::Boolean),
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to BOOLEAN", value))),
            },

            DataType::Int2 => match value {
                Value::Int2(i) => Ok(Value::Int2(i)),
                Value::Int4(i) => i16::try_from(i)
                    .map(Value::Int2)
                    .map_err(|_| Error::query_execution(format!("value out of range for SMALLINT: {}", i))),
                Value::Int8(i) => i16::try_from(i)
                    .map(Value::Int2)
                    .map_err(|_| Error::query_execution(format!("value out of range for SMALLINT: {}", i))),
                Value::Float4(f) => {
                    let i = f as i64;
                    i16::try_from(i)
                        .map(Value::Int2)
                        .map_err(|_| Error::query_execution(format!("value out of range for SMALLINT: {}", f)))
                }
                Value::Float8(f) => {
                    let i = f as i64;
                    i16::try_from(i)
                        .map(Value::Int2)
                        .map_err(|_| Error::query_execution(format!("value out of range for SMALLINT: {}", f)))
                }
                Value::Numeric(n) => {
                    // Parse as decimal, truncate to integer, then to i16
                    n.parse::<Decimal>()
                        .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to INT2: {}", n, e)))
                        .and_then(|dec| {
                            // Truncate decimal to integer
                            let int_val = dec.trunc().to_i128().unwrap_or(0);
                            if int_val >= i16::MIN as i128 && int_val <= i16::MAX as i128 {
                                Ok(Value::Int2(int_val as i16))
                            } else {
                                Err(Error::query_execution(format!(
                                    "Numeric value {} out of range for INT2",
                                    n
                                )))
                            }
                        })
                }
                // `.trim()` before parsing: Postgres' pg_strtoint16
                // explicitly skips leading/trailing whitespace, but Rust's
                // FromStr for integers does not, so whitespace-padded
                // literals (CSV imports, fixed-width exports) previously
                // failed here with a spurious "Cannot cast" error. Same
                // trim applied to the other five numeric String arms
                // below (INT4/INT8/FLOAT4/FLOAT8/NUMERIC).
                Value::String(s) => s
                    .trim()
                    .parse::<i16>()
                    .map(Value::Int2)
                    .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to INT2: {}", s, e))),
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to INT2", value))),
            },

            DataType::Int4 => match value {
                Value::Int2(i) => Ok(Value::Int4(i as i32)),
                Value::Int4(i) => Ok(Value::Int4(i)),
                // GH#58: a bare `as i32` wrapped modulo 2^32 and stored the
                // wrapped value; PostgreSQL raises 22003 instead.
                Value::Int8(i) => i32::try_from(i)
                    .map(Value::Int4)
                    .map_err(|_| Error::query_execution(format!("integer out of range: {}", i))),
                Value::Float4(f) => Self::float_to_i32(f64::from(f)),
                Value::Float8(f) => Self::float_to_i32(f),
                Value::Numeric(n) => {
                    // Parse as decimal, truncate to integer, then to i32
                    n.parse::<Decimal>()
                        .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to INT4: {}", n, e)))
                        .and_then(|dec| {
                            // Truncate decimal to integer
                            let int_val = dec.trunc().to_i128().unwrap_or(0);
                            if int_val >= i32::MIN as i128 && int_val <= i32::MAX as i128 {
                                Ok(Value::Int4(int_val as i32))
                            } else {
                                Err(Error::query_execution(format!(
                                    "Numeric value {} out of range for INT4",
                                    n
                                )))
                            }
                        })
                }
                Value::String(s) => s
                    .trim()
                    .parse::<i32>()
                    .map(Value::Int4)
                    .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to INT4: {}", s, e))),
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to INT4", value))),
            },

            DataType::Int8 => match value {
                Value::Int2(i) => Ok(Value::Int8(i as i64)),
                Value::Int4(i) => Ok(Value::Int8(i as i64)),
                Value::Int8(i) => Ok(Value::Int8(i)),
                Value::Float4(f) => Ok(Value::Int8(f as i64)),
                Value::Float8(f) => Ok(Value::Int8(f as i64)),
                Value::Numeric(n) => {
                    // Parse as decimal, truncate to integer, then to i64
                    n.parse::<Decimal>()
                        .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to INT8: {}", n, e)))
                        .and_then(|dec| {
                            // Truncate decimal to integer
                            let int_val = dec.trunc().to_i128().unwrap_or(0);
                            if int_val >= i64::MIN as i128 && int_val <= i64::MAX as i128 {
                                Ok(Value::Int8(int_val as i64))
                            } else {
                                Err(Error::query_execution(format!(
                                    "Numeric value {} out of range for INT8",
                                    n
                                )))
                            }
                        })
                }
                Value::String(s) => s
                    .trim()
                    .parse::<i64>()
                    .map(Value::Int8)
                    .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to INT8: {}", s, e))),
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to INT8", value))),
            },

            DataType::Float4 => match value {
                Value::Int2(i) => Ok(Value::Float4(i as f32)),
                Value::Int4(i) => Ok(Value::Float4(i as f32)),
                Value::Int8(i) => Ok(Value::Float4(i as f32)),
                Value::Float4(f) => Ok(Value::Float4(f)),
                Value::Float8(f) => Ok(Value::Float4(f as f32)),
                Value::Numeric(n) => {
                    // NaN/±Infinity have native float representations (PG allows
                    // 'NaN'::numeric::float4 etc.), so map them directly.
                    if let Some(sp) = crate::sql::numeric_special::special_of(&n) {
                        Ok(Value::Float4(sp.to_f64() as f32))
                    } else {
                        // Parse as decimal and convert to f32
                        n.parse::<Decimal>()
                            .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to FLOAT4: {}", n, e)))
                            .and_then(|dec| {
                                dec.to_f32().map(Value::Float4).ok_or_else(|| {
                                    Error::query_execution(format!("Cannot cast '{}' to FLOAT4: value out of range", n))
                                })
                            })
                    }
                }
                Value::String(s) => s
                    .trim()
                    .parse::<f32>()
                    .map(Value::Float4)
                    .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to FLOAT4: {}", s, e))),
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to FLOAT4", value))),
            },

            DataType::Float8 => match value {
                Value::Int2(i) => Ok(Value::Float8(i as f64)),
                Value::Int4(i) => Ok(Value::Float8(i as f64)),
                Value::Int8(i) => Ok(Value::Float8(i as f64)),
                Value::Float4(f) => Ok(Value::Float8(f as f64)),
                Value::Float8(f) => Ok(Value::Float8(f)),
                Value::Numeric(n) => {
                    // NaN/±Infinity have native float representations (PG allows
                    // 'NaN'::numeric::float8 etc.), so map them directly.
                    if let Some(sp) = crate::sql::numeric_special::special_of(&n) {
                        Ok(Value::Float8(sp.to_f64()))
                    } else {
                        // Parse as decimal and convert to f64
                        n.parse::<Decimal>()
                            .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to FLOAT8: {}", n, e)))
                            .and_then(|dec| {
                                dec.to_f64().map(Value::Float8).ok_or_else(|| {
                                    Error::query_execution(format!("Cannot cast '{}' to FLOAT8: value out of range", n))
                                })
                            })
                    }
                }
                Value::String(s) => s
                    .trim()
                    .parse::<f64>()
                    .map(Value::Float8)
                    .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to FLOAT8: {}", s, e))),
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to FLOAT8", value))),
            },

            DataType::Text | DataType::Varchar(_) => {
                // KanttBan #23 phase 2.5: identity-preserve strings.
                // Value::String's Display impl wraps in single quotes
                // (`'foo'`) for SQL-literal rendering — using
                // `value.to_string()` here corrupted text-to-text
                // casts (e.g. `'int4'::regtype` came out as
                // `Value::String("'int4'")`, which broke
                // format_type's downstream OID lookup). Bytes use
                // raw_string_repr; other types fall back to Display.
                //
                // ada-core compat: Value::Uuid's Display also wraps in
                // single quotes (types.rs:306 — `'<hex>'`), which broke
                // `CAST(uuid AS text)` for the python clients (got
                // literal `'<uuid>'` instead of the bare hex form).
                // Match psycopg / pgvector behaviour: emit the canonical
                // hyphenated 36-char hex form, no quotes.
                Ok(Value::String(Self::cast_text_repr(value)))
            }
            // Fixed-length CHAR(n): coerce to text, then blank-pad to the
            // declared length per PostgreSQL `bpchar` semantics. Without this
            // arm, inserting/loading into a CHAR(n) column failed with
            // "CAST to Char(n) not yet implemented" (e.g. Pagila language.name
            // CHARACTER(20)). Over-length values are left intact rather than
            // erroring, matching Nano's lenient migration philosophy.
            DataType::Char(n) => {
                let s = match value {
                    Value::Null => return Ok(Value::Null),
                    other => Self::cast_text_repr(other),
                };
                let want = *n;
                let have = s.chars().count();
                let padded = if have < want {
                    let mut p = s;
                    p.extend(std::iter::repeat(' ').take(want - have));
                    p
                } else {
                    s
                };
                Ok(Value::String(padded))
            }

            DataType::Vector(dimension) => {
                // Text `[..]` / `{..}`, a SQL array or a bound array parameter all
                // become the same f32 list; dimension 0 means "take the value's".
                let vec = match value {
                    Value::Vector(v) => v,
                    Value::String(s) => crate::types::parse_vector_text(&s).ok_or_else(|| {
                        Error::query_execution(format!(
                            "Invalid vector literal {s:?}: expected '[1,2,3]' or '{{1,2,3}}' with numeric elements"
                        ))
                    })?,
                    Value::Array(items) => items
                        .iter()
                        .map(Self::value_to_f32)
                        .collect::<Result<Vec<f32>>>()
                        .map_err(|_| Error::query_execution("Cannot cast array to VECTOR: elements must be numbers"))?,
                    other => {
                        return Err(Error::query_execution(format!(
                            "Cannot cast {:?} to VECTOR({})",
                            other, dimension
                        )))
                    }
                };
                if *dimension != 0 && vec.len() != *dimension {
                    return Err(Error::query_execution(format!(
                        "Vector dimension mismatch: got {}, expected {}",
                        vec.len(),
                        dimension
                    )));
                }
                Ok(Value::Vector(vec))
            }

            DataType::Json => match value {
                Value::Json(j) => Ok(Value::Json(j)),
                Value::String(s) => {
                    // Validate JSON string by parsing, then store original string
                    serde_json::from_str::<serde_json::Value>(&s)
                        .map(|_| Value::Json(s))
                        .map_err(|e| Error::query_execution(format!("Invalid JSON string: {}", e)))
                }
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to JSON", value))),
            },

            DataType::Jsonb => match value {
                Value::Json(j) => Ok(Value::Json(j)), // JSONB and JSON share same in-memory representation
                Value::String(s) => {
                    // Validate JSONB string by parsing, then store original string
                    serde_json::from_str::<serde_json::Value>(&s)
                        .map(|_| Value::Json(s))
                        .map_err(|e| Error::query_execution(format!("Invalid JSONB string: {}", e)))
                }
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to JSONB", value))),
            },

            // HDB-002: the FTS types. Storage is the same JSON token array
            // `to_tsvector(...)` produces — what changes versus the old
            // `Json` mapping is the TEXT input rule: PostgreSQL accepts
            // `'hello world'::tsvector` and the implicit text→tsvector
            // assignment, so a plain string is TOKENISED here instead of
            // being validated as JSON (which failed with "Invalid JSON
            // string" — the reported bug). See `fts_input_tokens` for the
            // two accepted spellings and the one deliberate divergence.
            DataType::TsVector | DataType::TsQuery => {
                let type_name = if matches!(target_type, DataType::TsVector) {
                    "TSVECTOR"
                } else {
                    "TSQUERY"
                };
                match value {
                    // Already canonical: `to_tsvector(...)`, a value read back
                    // from storage, or JSON the caller built itself. Kept
                    // verbatim — re-tokenising would destroy a hand-stemmed
                    // vector (the documented ingest-time stemming recipe).
                    Value::Json(j) => Ok(Value::Json(j)),
                    Value::String(s) if matches!(target_type, DataType::TsQuery) => {
                        crate::sql::fts_eval::cast_text_to_tsquery(&s)
                    }
                    Value::String(s) => Self::fts_tokens_to_value(&fts_input_tokens(&s)),
                    // An array of lexemes. A non-string element is an ERROR,
                    // not a skipped element: `ARRAY[1,2]` used to store `[]`
                    // and report success, which is silent data loss (PostgreSQL
                    // raises here too).
                    Value::Array(items) => {
                        let mut tokens: Vec<String> = Vec::with_capacity(items.len());
                        for item in &items {
                            match item {
                                Value::String(s) if s.is_empty() => {
                                    return Err(Error::query_execution(format!(
                                        "Cannot cast {:?} to {} (an empty lexeme is not allowed)",
                                        Value::Array(items.clone()),
                                        type_name
                                    )));
                                }
                                Value::String(s) => tokens.push(s.clone()),
                                other => {
                                    return Err(Error::query_execution(format!(
                                        "Cannot cast {:?} to {} (array element {:?} is not text)",
                                        items, type_name, other
                                    )))
                                }
                            }
                        }
                        Self::fts_tokens_to_value(&tokens)
                    }
                    Value::Null => Ok(Value::Null),
                    other => Err(Error::query_execution(format!(
                        "Cannot cast {:?} to {}",
                        other, type_name
                    ))),
                }
            }

            DataType::Numeric => match value {
                // Numeric to Numeric: validate and preserve
                Value::Numeric(n) => Ok(Value::Numeric(n)),
                // Integer to Numeric
                Value::Int2(i) => Ok(Value::Numeric(format!("{}", i))),
                Value::Int4(i) => Ok(Value::Numeric(format!("{}", i))),
                Value::Int8(i) => Ok(Value::Numeric(format!("{}", i))),
                // Float to Numeric: convert with precision loss warning (converted as string for precision).
                // Finite floats keep their per-type Display; NaN/±Infinity map to
                // the canonical PG tokens (not Rust's "inf"/"-inf").
                Value::Float4(f) => Ok(Value::Numeric(if f.is_finite() {
                    format!("{}", f)
                } else {
                    crate::sql::numeric_special::float_to_numeric_text(f64::from(f))
                })),
                Value::Float8(f) => Ok(Value::Numeric(if f.is_finite() {
                    format!("{}", f)
                } else {
                    crate::sql::numeric_special::float_to_numeric_text(f)
                })),
                // String to Numeric: parse and validate. Accepts the three PG
                // special tokens (NaN / [+/-]Inf[inity], case-insensitive) in
                // addition to finite decimals — without this the corpus
                // `INSERT ... VALUES (...,'NaN')` aborted the whole load txn.
                // Whitespace is trimmed (PG numeric-in skips it; Decimal::from_str
                // does not) inside `parse_numeric_text`.
                Value::String(s) => crate::sql::numeric_special::parse_numeric_text(&s)
                    .map(Value::Numeric)
                    .ok_or_else(|| {
                        Error::query_execution(format!("Cannot cast '{}' to NUMERIC: invalid numeric value", s))
                    }),
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to NUMERIC", value))),
            },

            DataType::Date => match value {
                Value::Date(d) => Ok(Value::Date(d)),
                Value::Timestamp(ts) => Ok(Value::Date(ts.date_naive())),
                Value::String(s) => parse_pg_date_literal(&s).map(Value::Date),
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to DATE", value))),
            },

            DataType::Time => match value {
                Value::Time(t) => Ok(Value::Time(t)),
                Value::Timestamp(ts) => Ok(Value::Time(ts.time())),
                Value::String(s) => parse_pg_time_literal(&s).map(Value::Time),
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to TIME", value))),
            },

            DataType::Timestamp | DataType::Timestamptz => {
                // GH#23: the two targets differ in ONE thing — what a literal's
                // zone offset means. `timestamptz` (advertised 1184, sent as
                // `…+00`) is an INSTANT: `'2026-01-01 10:00+02'` is 08:00 UTC.
                // `timestamp` keeps the written wall-clock and drops the zone
                // (PostgreSQL `::timestamp`). See `parse_timestamp_literal`.
                let honour_offset = matches!(target_type, DataType::Timestamptz);
                let type_name = if honour_offset { "TIMESTAMPTZ" } else { "TIMESTAMP" };
                match value {
                    Value::Timestamp(ts) => Ok(Value::Timestamp(ts)),
                    Value::Date(d) => {
                        // Convert date to timestamp at midnight UTC
                        let datetime = d
                            .and_hms_opt(0, 0, 0)
                            .ok_or_else(|| Error::query_execution("Invalid date for timestamp conversion"))?;
                        Ok(Value::Timestamp(chrono::DateTime::from_naive_utc_and_offset(
                            datetime, Utc,
                        )))
                    }
                    Value::String(s) => parse_timestamp_literal(&s, honour_offset)
                        .map(Value::Timestamp)
                        .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to {}: {}", s, type_name, e))),
                    _ => Err(Error::query_execution(format!(
                        "Cannot cast {:?} to {}",
                        value, type_name
                    ))),
                }
            }

            DataType::Interval => match value {
                Value::Interval(micros) => Ok(Value::Interval(micros)),
                Value::String(s) => crate::sql::Planner::parse_interval_text(&s).map(Value::Interval),
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to INTERVAL", value))),
            },

            DataType::Uuid => match value {
                Value::Uuid(u) => Ok(Value::Uuid(u)),
                Value::String(s) => uuid::Uuid::parse_str(&s)
                    .map(Value::Uuid)
                    .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to UUID: {}", s, e))),
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to UUID", value))),
            },

            DataType::Bytea => match value {
                Value::Bytes(b) => Ok(Value::Bytes(b)),
                Value::String(s) => {
                    // Support hex format: \x... or 0x...
                    let trimmed = s.trim();
                    if let Some(hex_str) = trimmed.strip_prefix("\\x").or_else(|| trimmed.strip_prefix("0x")) {
                        hex::decode(hex_str)
                            .map(Value::Bytes)
                            .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to BYTEA: {}", s, e)))
                    } else {
                        // Raw string as bytes
                        Ok(Value::Bytes(s.into_bytes()))
                    }
                }
                _ => Err(Error::query_execution(format!("Cannot cast {:?} to BYTEA", value))),
            },

            DataType::Array(inner_type) => match value {
                Value::Array(values) => values
                    .into_iter()
                    .map(|element| self.cast_value(element, inner_type))
                    .collect::<Result<Vec<_>>>()
                    .map(Value::Array),
                Value::String(s) => Self::parse_pg_array_text_literal(&s)?
                    .into_iter()
                    .map(|element| self.cast_value(element, inner_type))
                    .collect::<Result<Vec<_>>>()
                    .map(Value::Array),
                _ => Err(Error::query_execution(format!(
                    "Cannot cast {:?} to {:?}",
                    value, target_type
                ))),
            },
            other if other.is_pg_scalar_type() => crate::pg_scalar::cast_pg_scalar(&value, other)?.ok_or_else(|| {
                Error::sql_state("42846", format!("cannot cast type {} to {}", value.data_type(), other))
            }),
            other => Err(Error::query_execution(format!(
                "Cannot cast {:?} to {:?}",
                value, other
            ))),
        }
    }

    fn parse_pg_array_text_literal(input: &str) -> Result<Vec<Value>> {
        let trimmed = input.trim();
        if !(trimmed.starts_with('{') && trimmed.ends_with('}')) {
            return Err(Error::query_execution(format!(
                "Cannot cast '{}' to array: expected PostgreSQL array literal",
                input
            )));
        }
        let inner = &trimmed[1..trimmed.len() - 1];
        if inner.is_empty() {
            return Ok(Vec::new());
        }

        let mut values = Vec::new();
        let mut buf = String::new();
        let mut in_quotes = false;
        let mut escaped = false;
        let mut quoted = false;

        for ch in inner.chars() {
            if escaped {
                buf.push(ch);
                escaped = false;
                continue;
            }

            if in_quotes {
                match ch {
                    '\\' => escaped = true,
                    '"' => in_quotes = false,
                    _ => buf.push(ch),
                }
                continue;
            }

            match ch {
                '"' => {
                    in_quotes = true;
                    quoted = true;
                }
                ',' => {
                    values.push(Self::pg_array_element_to_value(&buf, quoted));
                    buf.clear();
                    quoted = false;
                }
                _ => buf.push(ch),
            }
        }

        if in_quotes || escaped {
            return Err(Error::query_execution(format!(
                "Cannot cast '{}' to array: unterminated quoted element",
                input
            )));
        }

        values.push(Self::pg_array_element_to_value(&buf, quoted));
        Ok(values)
    }

    fn pg_array_element_to_value(raw: &str, quoted: bool) -> Value {
        if quoted {
            Value::String(raw.to_string())
        } else {
            let value = raw.trim();
            if value.eq_ignore_ascii_case("NULL") {
                Value::Null
            } else {
                Value::String(value.to_string())
            }
        }
    }

    /// Array / JSONB subscript operator: `arr[n]` or `doc['k'][n]`
    /// Returns the nth element of an array (1-based indexing) or JSONB object/array value (0-based indexing).
    fn evaluate_array_subscript(&self, array: &Value, index: &Value) -> Result<Value> {
        match (array, index) {
            (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
            (Value::Array(arr), Value::Int2(idx)) => self.get_array_element(arr, i64::from(*idx)),
            (Value::Array(arr), Value::Int4(idx)) => self.get_array_element(arr, i64::from(*idx)),
            (Value::Array(arr), Value::Int8(idx)) => self.get_array_element(arr, *idx),
            (Value::Json(json_str), Value::String(key)) => {
                let parsed: serde_json::Value = serde_json::from_str(json_str)
                    .map_err(|e| Error::query_execution(format!("Invalid JSON value: {e}")))?;
                match parsed {
                    serde_json::Value::Object(map) => {
                        Ok(map.get(key).map_or(Value::Null, |v| Value::Json(v.to_string())))
                    }
                    _ => Ok(Value::Null),
                }
            }
            (Value::Json(json_str), Value::Int2(idx)) => Self::get_json_array_element(json_str, i64::from(*idx)),
            (Value::Json(json_str), Value::Int4(idx)) => Self::get_json_array_element(json_str, i64::from(*idx)),
            (Value::Json(json_str), Value::Int8(idx)) => Self::get_json_array_element(json_str, *idx),
            _ => Err(Error::query_execution(format!(
                "Array subscript requires array and integer index, got {:?}[{:?}]",
                array, index
            ))),
        }
    }

    /// Get element from JSONB array using 0-based index (negative counts from end, matching PostgreSQL).
    fn get_json_array_element(json_str: &str, idx: i64) -> Result<Value> {
        let parsed: serde_json::Value =
            serde_json::from_str(json_str).map_err(|e| Error::query_execution(format!("Invalid JSON value: {e}")))?;
        let serde_json::Value::Array(vec) = parsed else {
            return Ok(Value::Null);
        };
        let len = i128::try_from(vec.len()).unwrap_or(i128::MAX);
        let pos = if idx < 0 {
            len + i128::from(idx)
        } else {
            i128::from(idx)
        };
        if pos < 0 {
            return Ok(Value::Null);
        }
        Ok(usize::try_from(pos)
            .ok()
            .and_then(|u| vec.get(u))
            .map_or(Value::Null, |elem| Value::Json(elem.to_string())))
    }

    /// Get element from array using 1-based index (PostgreSQL style)
    fn get_array_element(&self, arr: &[Value], idx: i64) -> Result<Value> {
        // PostgreSQL uses 1-based indexing
        if idx < 1 {
            // Out of bounds, return NULL
            Ok(Value::Null)
        } else {
            let zero_based_idx = (idx - 1) as usize;
            Ok(arr.get(zero_based_idx).cloned().unwrap_or(Value::Null))
        }
    }

    /// Compare two values for equality (used by IN list evaluation)
    /// Handles type coercion for common numeric comparisons
    #[allow(clippy::float_cmp)]
    /// Parse a PostgreSQL array text literal (`{a,b,c}`, `{"x,y",NULL,z}`,
    /// `{}`) into a vector of element `Value`s. Elements are returned as
    /// `Value::String` (an unquoted, case-insensitive `NULL` becomes
    /// `Value::Null`); `values_equal` then coerces them to the compared
    /// column's type. Returns `None` if the string is not brace-delimited.
    ///
    /// Needed because text-protocol clients (psycopg) send a bound list
    /// parameter for `col = ANY($1)` as this text form rather than a decoded
    /// array. See NANO-DEFICIENCIES A1.
    pub(crate) fn parse_pg_text_array(s: &str) -> Option<Vec<Value>> {
        let inner = s.trim().strip_prefix('{')?.strip_suffix('}')?;
        let mut out = Vec::new();
        if inner.trim().is_empty() {
            return Some(out);
        }
        let mut chars = inner.chars().peekable();
        loop {
            while matches!(chars.peek(), Some(c) if c.is_whitespace()) {
                chars.next();
            }
            let mut elem = String::new();
            let quoted = chars.peek() == Some(&'"');
            if quoted {
                chars.next(); // opening quote
                while let Some(c) = chars.next() {
                    match c {
                        '\\' => {
                            if let Some(escaped) = chars.next() {
                                elem.push(escaped);
                            }
                        }
                        '"' => break,
                        _ => elem.push(c),
                    }
                }
                // discard any whitespace up to the delimiter
                while matches!(chars.peek(), Some(c) if *c != ',') {
                    chars.next();
                }
            } else {
                while let Some(&c) = chars.peek() {
                    if c == ',' {
                        break;
                    }
                    elem.push(c);
                    chars.next();
                }
                elem = elem.trim().to_string();
            }
            if !quoted && elem.eq_ignore_ascii_case("NULL") {
                out.push(Value::Null);
            } else {
                out.push(Value::String(elem));
            }
            match chars.next() {
                Some(',') => continue,
                _ => break,
            }
        }
        Some(out)
    }

    fn values_equal(&self, left: &Value, right: &Value) -> bool {
        // PG special-numeric equality: `NaN = NaN` is TRUE, `NaN = anything
        // else` is FALSE, ±Infinity equal only to the same infinity. Handled
        // up front (the finite arms below parse Decimal / f64 and would give
        // IEEE `NaN != NaN`). Fires only when a special Numeric participates.
        if let Some(ord) = crate::sql::numeric_special::special_operator_cmp(left, right) {
            return ord == std::cmp::Ordering::Equal;
        }
        if matches!(left, Value::PgScalar(_)) || matches!(right, Value::PgScalar(_)) {
            return crate::pg_scalar::cmp_pg_scalar_values(left, right)
                .is_ok_and(|ord| ord == std::cmp::Ordering::Equal);
        }
        match (left, right) {
            // Exact matches
            (Value::Int2(a), Value::Int2(b)) => a == b,
            (Value::Int4(a), Value::Int4(b)) => a == b,
            (Value::Int8(a), Value::Int8(b)) => a == b,
            (Value::Float4(a), Value::Float4(b)) => {
                cmp_pg_f64(f64::from(*a), f64::from(*b)) == std::cmp::Ordering::Equal
            }
            (Value::Float8(a), Value::Float8(b)) => cmp_pg_f64(*a, *b) == std::cmp::Ordering::Equal,
            (Value::String(a), Value::String(b)) => a == b,
            (Value::Bytes(a), Value::Bytes(b)) => a == b,
            (Value::Boolean(a), Value::Boolean(b)) => a == b,
            (Value::Numeric(a), Value::Numeric(b)) => {
                a == b
                    || matches!(
                        (a.parse::<Decimal>(), b.parse::<Decimal>()),
                        (Ok(da), Ok(db)) if da == db
                    )
            }
            (Value::Uuid(a), Value::Uuid(b)) => a == b,
            // String-to-UUID coercion for IN lists and equality
            (Value::Uuid(a), Value::String(b)) => uuid::Uuid::parse_str(b).is_ok_and(|b_uuid| *a == b_uuid),
            (Value::String(a), Value::Uuid(b)) => uuid::Uuid::parse_str(a).is_ok_and(|a_uuid| a_uuid == *b),
            (Value::Date(a), Value::Date(b)) => a == b,
            (Value::Time(a), Value::Time(b)) => a == b,
            (Value::Timestamp(a), Value::Timestamp(b)) => a == b,

            // Cross-type numeric comparisons (coerce to f64)
            (Value::Int2(a), Value::Int4(b)) => (*a as i32) == *b,
            (Value::Int4(a), Value::Int2(b)) => *a == (*b as i32),
            (Value::Int2(a), Value::Int8(b)) => (*a as i64) == *b,
            (Value::Int8(a), Value::Int2(b)) => *a == (*b as i64),
            (Value::Int4(a), Value::Int8(b)) => (*a as i64) == *b,
            (Value::Int8(a), Value::Int4(b)) => *a == (*b as i64),

            // Int to Float comparisons
            (Value::Int2(a), Value::Float4(b)) => (*a as f32) == *b,
            (Value::Float4(a), Value::Int2(b)) => *a == (*b as f32),
            (Value::Int4(a), Value::Float4(b)) => (*a as f32) == *b,
            (Value::Float4(a), Value::Int4(b)) => *a == (*b as f32),
            (Value::Int2(a), Value::Float8(b)) => (*a as f64) == *b,
            (Value::Float8(a), Value::Int2(b)) => *a == (*b as f64),
            (Value::Int4(a), Value::Float8(b)) => (*a as f64) == *b,
            (Value::Float8(a), Value::Int4(b)) => *a == (*b as f64),
            (Value::Int8(a), Value::Float4(b)) => (*a as f32) == *b,
            (Value::Float4(a), Value::Int8(b)) => *a == (*b as f32),
            (Value::Int8(a), Value::Float8(b)) => (*a as f64) == *b,
            (Value::Float8(a), Value::Int8(b)) => *a == (*b as f64),

            // Float to Float
            (Value::Float4(a), Value::Float8(b)) => cmp_pg_f64(f64::from(*a), *b) == std::cmp::Ordering::Equal,
            (Value::Float8(a), Value::Float4(b)) => cmp_pg_f64(*a, f64::from(*b)) == std::cmp::Ordering::Equal,

            // Numeric (DECIMAL) cross-type comparisons — Numeric stores decimal as String
            (Value::Numeric(a), Value::Float8(b)) => {
                a.parse::<f64>().is_ok_and(|a| cmp_pg_f64(a, *b) == std::cmp::Ordering::Equal)
            }
            (Value::Float8(a), Value::Numeric(b)) => {
                b.parse::<f64>().is_ok_and(|b| cmp_pg_f64(*a, b) == std::cmp::Ordering::Equal)
            }
            (Value::Numeric(a), Value::Float4(b)) => a
                .parse::<f64>()
                .is_ok_and(|a| cmp_pg_f64(a, f64::from(*b)) == std::cmp::Ordering::Equal),
            (Value::Float4(a), Value::Numeric(b)) => b
                .parse::<f64>()
                .is_ok_and(|b| cmp_pg_f64(f64::from(*a), b) == std::cmp::Ordering::Equal),
            (Value::Numeric(a), Value::Int2(b)) => a.parse::<Decimal>().is_ok_and(|a| a == Decimal::from(*b)),
            (Value::Int2(a), Value::Numeric(b)) => b.parse::<Decimal>().is_ok_and(|b| Decimal::from(*a) == b),
            (Value::Numeric(a), Value::Int4(b)) => a.parse::<Decimal>().is_ok_and(|a| a == Decimal::from(*b)),
            (Value::Int4(a), Value::Numeric(b)) => b.parse::<Decimal>().is_ok_and(|b| Decimal::from(*a) == b),
            (Value::Numeric(a), Value::Int8(b)) => a.parse::<Decimal>().is_ok_and(|a| a == Decimal::from(*b)),
            (Value::Int8(a), Value::Numeric(b)) => b.parse::<Decimal>().is_ok_and(|b| Decimal::from(*a) == b),

            // String↔Int coercion (MySQL sends WHERE id IN ('9') via $wpdb->prepare)
            (Value::String(s), Value::Int8(n)) | (Value::Int8(n), Value::String(s)) => {
                s.parse::<i64>().is_ok_and(|parsed| parsed == *n)
            }
            (Value::String(s), Value::Int4(n)) | (Value::Int4(n), Value::String(s)) => {
                s.parse::<i32>().is_ok_and(|parsed| parsed == *n)
            }
            (Value::String(s), Value::Int2(n)) | (Value::Int2(n), Value::String(s)) => {
                s.parse::<i16>().is_ok_and(|parsed| parsed == *n)
            }
            // String↔Float coercion
            (Value::String(s), Value::Float8(n)) | (Value::Float8(n), Value::String(s)) => s
                .parse::<f64>()
                .is_ok_and(|parsed| (parsed.is_nan() && n.is_nan()) || (parsed - *n).abs() < f64::EPSILON),
            (Value::String(s), Value::Float4(n)) | (Value::Float4(n), Value::String(s)) => s
                .parse::<f32>()
                .is_ok_and(|parsed| (parsed.is_nan() && n.is_nan()) || (parsed - *n).abs() < f32::EPSILON),
            // String↔Bool coercion
            (Value::String(s), Value::Boolean(b)) | (Value::Boolean(b), Value::String(s)) => {
                crate::bool_text::read(s) == Some(*b)
            }

            // Null comparisons (SQL: NULL = anything is false, not NULL)
            (Value::Null, _) | (_, Value::Null) => false,

            // Default: not equal
            _ => false,
        }
    }

    /// Array concatenation operator: arr1 || arr2
    /// Concatenates two arrays into a single array
    fn array_concat_op(&self, left: &Value, right: &Value) -> Result<Value> {
        match (left, right) {
            (Value::Array(left_arr), Value::Array(right_arr)) => {
                // Concatenate arrays
                let mut result = left_arr.clone();
                result.extend(right_arr.clone());
                Ok(Value::Array(result))
            }
            (Value::Array(left_arr), right_val) => {
                // Single value concatenation: arr || value
                let mut result = left_arr.clone();
                result.push(right_val.clone());
                Ok(Value::Array(result))
            }
            (left_val, Value::Array(right_arr)) => {
                // Single value concatenation: value || arr
                let mut result = vec![left_val.clone()];
                result.extend(right_arr.clone());
                Ok(Value::Array(result))
            }
            (Value::Null, right) => Ok(right.clone()),
            (left, Value::Null) => Ok(left.clone()),
            _ => Err(Error::query_execution(format!(
                "Array concatenation requires arrays or array-compatible types, got {:?} || {:?}",
                left, right
            ))),
        }
    }

    /// String concatenation operator: ||
    /// Per SQL standard: if either operand is NULL, the result is NULL.
    /// Non-string types are cast to their string representation (PostgreSQL behavior).
    /// If either operand is an array, delegates to array concatenation instead.
    fn string_concat_op(&self, left: &Value, right: &Value) -> Result<Value> {
        // If either operand is an array, delegate to array concatenation
        if matches!(left, Value::Array(_)) || matches!(right, Value::Array(_)) {
            return self.array_concat_op(left, right);
        }
        // SQL standard: NULL || anything = NULL
        if matches!(left, Value::Null) || matches!(right, Value::Null) {
            return Ok(Value::Null);
        }
        let left_str = Self::value_to_concat_string(left);
        let right_str = Self::value_to_concat_string(right);
        Ok(Value::String(format!("{}{}", left_str, right_str)))
    }

    /// Convert a Value to its string representation for concatenation.
    /// Unlike Display, this returns the raw value without quoting.
    fn value_to_concat_string(value: &Value) -> String {
        match value {
            Value::Null => String::new(),
            Value::Boolean(b) => b.to_string(),
            Value::Int2(i) => i.to_string(),
            Value::Int4(i) => i.to_string(),
            Value::Int8(i) => i.to_string(),
            Value::Float4(f) => f.to_string(),
            Value::Float8(f) => f.to_string(),
            Value::Numeric(n) => n.clone(),
            Value::String(s) => s.clone(),
            Value::Bytes(b) => format!("\\x{}", hex::encode(b)),
            Value::Uuid(u) => u.to_string(),
            Value::Timestamp(ts) => ts.to_rfc3339(),
            Value::Date(d) => d.format("%Y-%m-%d").to_string(),
            Value::Time(t) => t.format("%H:%M:%S%.f").to_string(),
            Value::Interval(micros) => {
                let total_secs = micros / 1_000_000;
                let days = total_secs / 86400;
                let hours = (total_secs % 86400) / 3600;
                let mins = (total_secs % 3600) / 60;
                let secs = total_secs % 60;
                if days > 0 {
                    format!("{} days {:02}:{:02}:{:02}", days, hours, mins, secs)
                } else {
                    format!("{:02}:{:02}:{:02}", hours, mins, secs)
                }
            }
            Value::Json(j) => j.clone(),
            Value::Array(arr) => {
                let elems: Vec<String> = arr.iter().map(|v| Self::value_to_concat_string(v)).collect();
                format!("{{{}}}", elems.join(","))
            }
            Value::Vector(vec) => format!("[{}]", vec.iter().map(|v| v.to_string()).collect::<Vec<_>>().join(",")),
            Value::DictRef { dict_id } => format!("<dict:{}>", dict_id),
            Value::CasRef { hash } => format!("<cas:{}>", hex::encode(&hash[..8])),
            Value::ColumnarRef => "<columnar>".to_string(),
            Value::PgScalar(s) => s.0.to_pg_text(),
        }
    }

    /// LIKE pattern matching operator
    /// Supports SQL LIKE patterns: % (any sequence), _ (single char)
    fn like_op(&self, left: &Value, right: &Value, negated: bool) -> Result<Value> {
        Self::like_values(left, right, Some('\\'), false, negated, "LIKE")
    }

    /// v01.7: `LIKE` / `ILIKE` through the shared linear matcher
    /// (`crate::sql::like_match`): no regex per row, `%` spans newlines, and
    /// `escape` is the escape character (`None`: escaping disabled).
    fn like_values(
        left: &Value,
        right: &Value,
        escape: Option<char>,
        case_insensitive: bool,
        negated: bool,
        what: &str,
    ) -> Result<Value> {
        if matches!(left, Value::Null) || matches!(right, Value::Null) {
            return Ok(Value::Null);
        }
        let text = match left {
            Value::String(s) => s.as_str(),
            _ => {
                return Err(Error::query_execution(format!(
                    "{what} requires string operand, got {:?}",
                    left
                )))
            }
        };
        let pattern = match right {
            Value::String(s) => s.as_str(),
            _ => {
                return Err(Error::query_execution(format!(
                    "{what} pattern must be a string, got {:?}",
                    right
                )))
            }
        };
        let result = crate::sql::like_match::like_match(text, pattern, escape, case_insensitive)
            .ok_or_else(|| Error::query_execution(crate::sql::like_match::LIKE_PATTERN_ENDS_WITH_ESCAPE))?;
        Ok(Value::Boolean(result != negated))
    }

    /// ILIKE pattern matching operator (case-insensitive LIKE)
    fn ilike_op(&self, left: &Value, right: &Value, negated: bool) -> Result<Value> {
        Self::like_values(left, right, Some('\\'), true, negated, "ILIKE")
    }

    /// v01.7: internal lowering target of `LIKE` / `ILIKE … ESCAPE 'x'`
    /// (`like_escape(text, pattern, escape, case_insensitive)`), emitted by the
    /// planner only when an ESCAPE clause is written. `''` disables escaping;
    /// more than one character is an error (22025). The negated form is the
    /// planner's `NOT` around the call.
    fn like_escape_fn(&self, args: &[Value]) -> Result<Value> {
        let (text, pattern, escape, ci) = match args {
            [text, pattern, escape, Value::Boolean(ci)] => (text, pattern, escape, *ci),
            _ => {
                return Err(Error::query_execution(
                    "like_escape requires 4 arguments (text, pattern, escape, case_insensitive)",
                ))
            }
        };
        let escape = match escape {
            Value::Null => return Ok(Value::Null),
            Value::String(s) => {
                let mut it = s.chars();
                match (it.next(), it.next()) {
                    (None, _) => None,
                    (Some(c), None) => Some(c),
                    (Some(_), Some(_)) => {
                        return Err(Error::query_execution(format!(
                            "{}: ESCAPE must be exactly one character",
                            crate::sql::like_match::INVALID_ESCAPE_STRING
                        )))
                    }
                }
            }
            other => {
                return Err(Error::query_execution(format!(
                    "LIKE ESCAPE must be a string, got {:?}",
                    other
                )))
            }
        };
        Self::like_values(text, pattern, escape, ci, false, if ci { "ILIKE" } else { "LIKE" })
    }

    /// Regular expression matching operator (POSIX ~, ~*, !~, !~*)
    fn regex_op(&self, left: &Value, right: &Value, negated: bool, case_insensitive: bool) -> Result<Value> {
        // Handle NULL values
        if matches!(left, Value::Null) || matches!(right, Value::Null) {
            return Ok(Value::Null);
        }

        // Get string values
        let text = match left {
            Value::String(s) => s.as_str(),
            _ => {
                return Err(Error::query_execution(format!(
                    "Regex match requires string operand, got {:?}",
                    left
                )))
            }
        };

        let pattern = match right {
            Value::String(s) => s.as_str(),
            _ => {
                return Err(Error::query_execution(format!(
                    "Regex pattern must be a string, got {:?}",
                    right
                )))
            }
        };

        // Build regex with optional case-insensitivity
        let regex_pattern = if case_insensitive {
            format!("(?i){}", pattern)
        } else {
            pattern.to_string()
        };

        let result = match cached_regex(&regex_pattern) {
            Ok(re) => re.is_match(text),
            Err(e) => {
                return Err(Error::query_execution(format!(
                    "Invalid regex pattern '{}': {}",
                    pattern, e
                )))
            }
        };

        Ok(Value::Boolean(if negated { !result } else { result }))
    }

    /// SQL SIMILAR TO pattern matching
    /// SIMILAR TO uses SQL regex syntax: % -> .*, _ -> ., | for alternation
    fn similar_to_op(&self, left: &Value, right: &Value, negated: bool) -> Result<Value> {
        // Handle NULL values
        if matches!(left, Value::Null) || matches!(right, Value::Null) {
            return Ok(Value::Null);
        }

        // Get string values
        let text = match left {
            Value::String(s) => s.as_str(),
            _ => {
                return Err(Error::query_execution(format!(
                    "SIMILAR TO requires string operand, got {:?}",
                    left
                )))
            }
        };

        let pattern = match right {
            Value::String(s) => s.as_str(),
            _ => {
                return Err(Error::query_execution(format!(
                    "SIMILAR TO pattern must be a string, got {:?}",
                    right
                )))
            }
        };

        // Convert SQL SIMILAR TO pattern to regex. The bare-operator form
        // uses PostgreSQL's default escape character (backslash).
        let regex_pattern = self.similar_to_pattern_to_regex(pattern, Some('\\'));

        let result = match cached_regex(&regex_pattern) {
            Ok(re) => re.is_match(text),
            Err(e) => {
                return Err(Error::query_execution(format!(
                    "Invalid SIMILAR TO pattern '{}': {}",
                    pattern, e
                )))
            }
        };

        Ok(Value::Boolean(if negated { !result } else { result }))
    }

    /// Internal lowering target for `expr SIMILAR TO pattern ESCAPE 'x'`.
    ///
    /// NOT a user-facing SQL function: the planner emits a
    /// `similar_to_escape(text, pattern, escape_str)` scalar call ONLY when an
    /// ESCAPE clause is written. The common no-ESCAPE case stays on the
    /// zero-risk `BinaryOperator::SimilarTo` fast path (`similar_to_op`). If a
    /// user happens to call `similar_to_escape('a','b','c')` directly it simply
    /// works, which is acceptable.
    ///
    /// The raw SQL ESCAPE string maps to the internal escape trigger as:
    ///   `""`    -> escaping disabled (`None`)
    ///   `"x"`   -> that single character
    ///   len > 1 -> query-execution error (PostgreSQL: escape must be one char)
    ///
    /// NULL text or NULL pattern yields SQL NULL, mirroring `similar_to_op`.
    /// The `negated` form is handled by the planner wrapping this call in a
    /// `NOT` unary expr (which correctly propagates NULL as NULL).
    fn similar_to_escape_fn(&self, args: &[Value]) -> Result<Value> {
        let text = match args.first() {
            Some(Value::String(s)) => s.as_str(),
            Some(Value::Null) => return Ok(Value::Null),
            Some(other) => {
                return Err(Error::query_execution(format!(
                    "SIMILAR TO requires string operand, got {:?}",
                    other
                )))
            }
            None => {
                return Err(Error::query_execution(
                    "similar_to_escape requires 3 arguments (text, pattern, escape)",
                ))
            }
        };

        let pattern = match args.get(1) {
            Some(Value::String(s)) => s.as_str(),
            Some(Value::Null) => return Ok(Value::Null),
            Some(other) => {
                return Err(Error::query_execution(format!(
                    "SIMILAR TO pattern must be a string, got {:?}",
                    other
                )))
            }
            None => {
                return Err(Error::query_execution(
                    "similar_to_escape requires 3 arguments (text, pattern, escape)",
                ))
            }
        };

        let escape: Option<char> = match args.get(2) {
            Some(Value::String(s)) => {
                let mut it = s.chars();
                match (it.next(), it.next()) {
                    (None, _) => None,            // empty string -> escaping disabled
                    (Some(ch), None) => Some(ch), // single char -> escape trigger
                    (Some(_), Some(_)) => {
                        return Err(Error::query_execution(
                            "invalid escape string: SIMILAR TO ESCAPE must be exactly one character",
                        ))
                    }
                }
            }
            Some(Value::Null) => return Ok(Value::Null),
            _ => {
                return Err(Error::query_execution(
                    "similar_to_escape escape argument must be a string",
                ))
            }
        };

        let regex_pattern = self.similar_to_pattern_to_regex(pattern, escape);
        let result = match cached_regex(&regex_pattern) {
            Ok(re) => re.is_match(text),
            Err(e) => {
                return Err(Error::query_execution(format!(
                    "Invalid SIMILAR TO pattern '{}': {}",
                    pattern, e
                )))
            }
        };
        Ok(Value::Boolean(result))
    }

    /// Convert a SQL SIMILAR TO pattern to an equivalent anchored regex.
    ///
    /// `escape` is the escape trigger character: PG's default is backslash
    /// (`Some('\\')`); a custom `ESCAPE 'x'` clause passes `Some('x')`; `None`
    /// disables escaping entirely (`ESCAPE ''`).
    ///
    /// Translation rules (PostgreSQL SIMILAR TO semantics):
    ///   - `%` -> `.*`, `_` -> `.`
    ///   - `| ( ) * + ? { }` pass through as genuine regex metacharacters
    ///     (`* + ? {m,n}` are real quantifiers, alternation/grouping bind)
    ///   - `. ^ $` have NO special meaning in SIMILAR TO -> emitted as literals
    ///   - `[...]` character classes copied through verbatim
    ///   - the escape char triggers a literal emission of the following char
    ///   - a bare backslash that is NOT the active escape char is an ordinary
    ///     literal character (regex-escaped)
    fn similar_to_pattern_to_regex(&self, pattern: &str, escape: Option<char>) -> String {
        let mut regex = String::with_capacity(pattern.len() * 2 + 8);
        // Bug A fix: wrap the whole translated body in a non-capturing group so
        // the `^`…`$` anchors bind the ENTIRE pattern. Without the group a
        // top-level alternation like `abc|xyz` would anchor as
        // `(^abc)|(xyz$)`, matching any string that merely STARTS with `abc`
        // or ENDS with `xyz`. `^(?:abc|xyz)$` is the correct full-match form
        // (and the group is harmless when there is no alternation).
        regex.push_str("^(?:");

        let mut chars = pattern.chars();
        while let Some(c) = chars.next() {
            // Escape trigger fires first (when escaping is enabled): the next
            // char is emitted as a literal, regex-escaped if it is a regex
            // metacharacter.
            if Some(c) == escape {
                if let Some(next) = chars.next() {
                    if "^$.*+?{}[]|()\\".contains(next) {
                        regex.push('\\');
                    }
                    regex.push(next);
                }
                continue;
            }
            match c {
                // SQL wildcards
                '%' => regex.push_str(".*"),
                '_' => regex.push('.'),
                // Bug B fix: `* + ? { }` are genuine quantifiers in SIMILAR TO
                // (as are `|` alternation and `( )` grouping) — pass them
                // through UNESCAPED so the regex engine treats them as
                // metacharacters.
                '|' | '(' | ')' | '*' | '+' | '?' | '{' | '}' => regex.push(c),
                // Character class — copy through to the closing ']'.
                '[' => {
                    regex.push('[');
                    for inner in chars.by_ref() {
                        regex.push(inner);
                        if inner == ']' {
                            break;
                        }
                    }
                }
                // `. ^ $` are ordinary literals in SIMILAR TO (no anchor / any
                // meaning) — escape them into literal regex chars.
                '^' | '$' | '.' => {
                    regex.push('\\');
                    regex.push(c);
                }
                // A bare backslash that is NOT the active escape char (custom
                // ESCAPE, or escaping disabled) is an ordinary literal.
                '\\' => regex.push_str("\\\\"),
                // Regular character
                _ => regex.push(c),
            }
        }

        regex.push_str(")$"); // close the non-capturing group and anchor at end
        regex
    }

    /// Modulo operator
    fn arithmetic_modulo(&self, left: &Value, right: &Value) -> Result<Value> {
        // SQL standard: NULL % anything = NULL
        if matches!(left, Value::Null) || matches!(right, Value::Null) {
            return Ok(Value::Null);
        }
        match (left, right) {
            (Value::Int2(_) | Value::Int4(_) | Value::Int8(_), Value::Int2(_) | Value::Int4(_) | Value::Int8(_)) => {
                let wide = |value: &Value| match value {
                    Value::Int2(i) => i64::from(*i),
                    Value::Int4(i) => i64::from(*i),
                    Value::Int8(i) => *i,
                    _ => 0,
                };
                let (dividend, divisor) = (wide(left), wide(right));
                if divisor == 0 {
                    return Err(Error::query_execution("Division by zero"));
                }
                // The smallest BIGINT has no opposite; the rest of dividing it by -1 is 0.
                let rest = dividend.checked_rem(divisor).unwrap_or(0);
                // In the wider of the two types; what is left over fits either.
                let narrow = |_| Error::internal("the rest of a division is larger than its divisor");
                match (left, right) {
                    (Value::Int8(_), _) | (_, Value::Int8(_)) => Ok(Value::Int8(rest)),
                    (Value::Int4(_), _) | (_, Value::Int4(_)) => i32::try_from(rest).map(Value::Int4).map_err(narrow),
                    _ => i16::try_from(rest).map(Value::Int2).map_err(narrow),
                }
            }
            (Value::String(a), Value::String(b)) => Ok(Value::Boolean(crate::sql::extensions::trigram_match(a, b))),
            _ => Err(Error::query_execution(format!(
                "Modulo requires integer operands, got {:?} % {:?}",
                left, right
            ))),
        }
    }

    // ========== String Functions ==========

    /// UPPER(string) - convert to uppercase
    /// `json_valid(text) -> bool` — true iff the argument parses as well-formed
    /// JSON. NULL-propagating (NULL in -> NULL out): this is the lowering target
    /// for the SQL:2016 / Oracle `<expr> IS [NOT] JSON` predicate (BUG H), and a
    /// CHECK constraint treats a NULL result as satisfied, so a NULL value is
    /// neither accepted nor rejected on its own — matching `IS JSON` semantics
    /// and never spuriously failing a NULL row during a migrate.
    fn func_json_valid(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("json_valid requires exactly one argument"));
        };
        let valid = match arg {
            Value::Null => return Ok(Value::Null),
            Value::Json(s) | Value::String(s) => serde_json::from_str::<serde_json::Value>(s).is_ok(),
            // Any other concrete (non-text) value is not JSON text.
            _ => false,
        };
        Ok(Value::Boolean(valid))
    }

    fn func_upper(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("UPPER requires exactly one argument"));
        };
        match arg {
            Value::Null => Ok(Value::Null),
            Value::String(s) => Ok(Value::String(s.to_uppercase())),
            _ => Err(Error::query_execution("UPPER requires a string argument")),
        }
    }

    /// LOWER(string) - convert to lowercase
    fn func_lower(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("LOWER requires exactly one argument"));
        };
        match arg {
            Value::Null => Ok(Value::Null),
            Value::String(s) => Ok(Value::String(s.to_lowercase())),
            _ => Err(Error::query_execution("LOWER requires a string argument")),
        }
    }

    /// LENGTH(string) - get string length in characters
    fn func_length(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("LENGTH requires exactly one argument"));
        };
        match arg {
            Value::Null => Ok(Value::Null),
            Value::String(s) => Ok(Value::Int4(s.chars().count() as i32)),
            Value::Bytes(b) => Ok(Value::Int4(b.len() as i32)),
            _ => Err(Error::query_execution("LENGTH requires a string argument")),
        }
    }

    /// SUBSTR(string, start [, length]) - extract substring (1-based indexing)
    fn func_substr(&self, args: &[Value]) -> Result<Value> {
        if args.len() < 2 || args.len() > 3 {
            return Err(Error::query_execution("SUBSTR requires 2 or 3 arguments"));
        }

        let arg0 = args
            .get(0)
            .ok_or_else(|| Error::query_execution("SUBSTR: missing string"))?;
        let arg1 = args
            .get(1)
            .ok_or_else(|| Error::query_execution("SUBSTR: missing start"))?;

        let s = match arg0 {
            Value::Null => return Ok(Value::Null),
            Value::String(s) => s,
            _ => return Err(Error::query_execution("SUBSTR first argument must be a string")),
        };

        let start = match arg1 {
            Value::Int2(n) => *n as i64,
            Value::Int4(n) => *n as i64,
            Value::Int8(n) => *n,
            _ => return Err(Error::query_execution("SUBSTR start must be an integer")),
        };

        // SQL uses 1-based indexing
        let start_idx = if start < 1 { 0 } else { (start - 1) as usize };
        let chars: Vec<char> = s.chars().collect();

        let result = if let Some(arg2) = args.get(2) {
            let length = match arg2 {
                Value::Int2(n) => *n as usize,
                Value::Int4(n) => *n as usize,
                Value::Int8(n) => *n as usize,
                _ => return Err(Error::query_execution("SUBSTR length must be an integer")),
            };
            chars.iter().skip(start_idx).take(length).collect::<String>()
        } else {
            chars.iter().skip(start_idx).collect::<String>()
        };

        Ok(Value::String(result))
    }

    /// TRIM([LEADING|TRAILING|BOTH] [characters] FROM string) or TRIM(string [, characters])
    fn func_trim(&self, args: &[Value], mode: Option<&str>) -> Result<Value> {
        if args.is_empty() || args.len() > 2 {
            return Err(Error::query_execution("TRIM requires 1 or 2 arguments"));
        }

        let first = args
            .first()
            .ok_or_else(|| Error::query_execution("TRIM requires at least 1 argument"))?;

        let s = match first {
            Value::Null => return Ok(Value::Null),
            Value::String(s) => s.as_str(),
            _ => return Err(Error::query_execution("TRIM argument must be a string")),
        };

        let chars_to_trim: &[char] = if let Some(second) = args.get(1) {
            match second {
                Value::String(chars) => &chars.chars().collect::<Vec<_>>(),
                _ => &[' '],
            }
        } else {
            &[' ']
        };

        let result = match mode {
            Some("left") => s.trim_start_matches(chars_to_trim),
            Some("right") => s.trim_end_matches(chars_to_trim),
            _ => s.trim_matches(chars_to_trim),
        };

        Ok(Value::String(result.to_string()))
    }

    /// CONCAT(str1, str2, ...) - concatenate strings
    fn func_concat(&self, args: &[Value]) -> Result<Value> {
        let mut result = String::new();
        for arg in args {
            match arg {
                Value::Null => {} // NULL is treated as empty string in CONCAT
                Value::String(s) => result.push_str(s),
                other => result.push_str(&other.to_string()),
            }
        }
        Ok(Value::String(result))
    }

    /// CONCAT_WS(separator, str1, str2, ...) - concatenate with separator
    fn func_concat_ws(&self, args: &[Value]) -> Result<Value> {
        let (first, rest) = args
            .split_first()
            .ok_or_else(|| Error::query_execution("CONCAT_WS requires at least one argument"))?;

        let sep = match first {
            Value::Null => return Ok(Value::Null),
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };

        let parts: Vec<String> = rest
            .iter()
            .filter_map(|arg| match arg {
                Value::Null => None,
                Value::String(s) => Some(s.clone()),
                other => Some(other.to_string()),
            })
            .collect();

        Ok(Value::String(parts.join(&sep)))
    }

    /// LEFT(string, n) - get first n characters
    fn func_left(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("LEFT requires exactly 2 arguments"));
        };
        let s = match a {
            Value::Null => return Ok(Value::Null),
            Value::String(s) => s,
            _ => return Err(Error::query_execution("LEFT first argument must be a string")),
        };
        let n = match b {
            Value::Int2(n) => *n as usize,
            Value::Int4(n) => *n as usize,
            Value::Int8(n) => *n as usize,
            _ => return Err(Error::query_execution("LEFT second argument must be an integer")),
        };
        Ok(Value::String(s.chars().take(n).collect()))
    }

    /// RIGHT(string, n) - get last n characters
    fn func_right(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("RIGHT requires exactly 2 arguments"));
        };
        let s = match a {
            Value::Null => return Ok(Value::Null),
            Value::String(s) => s,
            _ => return Err(Error::query_execution("RIGHT first argument must be a string")),
        };
        let n = match b {
            Value::Int2(n) => *n as usize,
            Value::Int4(n) => *n as usize,
            Value::Int8(n) => *n as usize,
            _ => return Err(Error::query_execution("RIGHT second argument must be an integer")),
        };
        let chars: Vec<char> = s.chars().collect();
        let skip = chars.len().saturating_sub(n);
        Ok(Value::String(chars.into_iter().skip(skip).collect()))
    }

    /// REPEAT(string, n) - repeat string n times
    fn func_repeat(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("REPEAT requires exactly 2 arguments"));
        };
        let s = match a {
            Value::Null => return Ok(Value::Null),
            Value::String(s) => s,
            _ => return Err(Error::query_execution("REPEAT first argument must be a string")),
        };
        // Clamp negative length to 0 (PostgreSQL returns an empty string). A
        // negative int cast `as usize` would become ~1.8e19 and str::repeat would
        // panic on capacity overflow, dropping the client connection (corpus
        // strings seq 475, CONN_LOST).
        let n = match b {
            Value::Int2(n) => usize::try_from(*n).unwrap_or(0),
            Value::Int4(n) => usize::try_from(*n).unwrap_or(0),
            Value::Int8(n) => usize::try_from(*n).unwrap_or(0),
            _ => return Err(Error::query_execution("REPEAT second argument must be an integer")),
        };
        // Guard an absurd positive result size (str::repeat panics on capacity
        // overflow); PostgreSQL rejects fields above ~1GB with this same error.
        if s.len().checked_mul(n).is_none_or(|total| total > MAX_STRING_LEN) {
            return Err(Error::query_execution("requested length too large"));
        }
        Ok(Value::String(s.repeat(n)))
    }

    /// REPLACE(string, from, to) - replace all occurrences
    fn func_replace(&self, args: &[Value]) -> Result<Value> {
        let [a, b, c] = args else {
            return Err(Error::query_execution("REPLACE requires exactly 3 arguments"));
        };
        let s = match a {
            Value::Null => return Ok(Value::Null),
            Value::String(s) => s,
            _ => return Err(Error::query_execution("REPLACE first argument must be a string")),
        };
        let from = match b {
            Value::String(s) => s,
            _ => return Err(Error::query_execution("REPLACE second argument must be a string")),
        };
        let to = match c {
            Value::String(s) => s,
            _ => return Err(Error::query_execution("REPLACE third argument must be a string")),
        };
        Ok(Value::String(s.replace(from.as_str(), to.as_str())))
    }

    /// REVERSE(string) - reverse string
    fn func_reverse(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("REVERSE requires exactly one argument"));
        };
        match arg {
            Value::Null => Ok(Value::Null),
            Value::String(s) => Ok(Value::String(s.chars().rev().collect())),
            _ => Err(Error::query_execution("REVERSE requires a string argument")),
        }
    }

    /// POSITION(substring IN string) or STRPOS(string, substring) - find position (1-based)
    fn func_position(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("POSITION/STRPOS requires exactly 2 arguments"));
        };
        let (haystack, needle) = match (a, b) {
            (Value::Null, _) | (_, Value::Null) => return Ok(Value::Null),
            (Value::String(h), Value::String(n)) => (h, n),
            _ => return Err(Error::query_execution("POSITION/STRPOS requires string arguments")),
        };
        match haystack.find(needle.as_str()) {
            Some(pos) => Ok(Value::Int4((pos + 1) as i32)), // 1-based
            None => Ok(Value::Int4(0)),
        }
    }

    /// SPLIT_PART(string, delimiter, field) - split string and get nth part (1-based)
    fn func_split_part(&self, args: &[Value]) -> Result<Value> {
        let [str_arg, delim_arg, field_arg] = args else {
            return Err(Error::query_execution("SPLIT_PART requires exactly 3 arguments"));
        };
        let s = match str_arg {
            Value::Null => return Ok(Value::Null),
            Value::String(s) => s,
            _ => return Err(Error::query_execution("SPLIT_PART first argument must be a string")),
        };
        let delim = match delim_arg {
            Value::String(s) => s,
            _ => return Err(Error::query_execution("SPLIT_PART second argument must be a string")),
        };
        let field = match field_arg {
            Value::Int2(n) => *n as usize,
            Value::Int4(n) => *n as usize,
            Value::Int8(n) => *n as usize,
            _ => return Err(Error::query_execution("SPLIT_PART third argument must be an integer")),
        };
        if field == 0 {
            return Err(Error::query_execution("SPLIT_PART field number must be >= 1"));
        }
        let parts: Vec<&str> = s.split(delim.as_str()).collect();
        match parts.get(field - 1) {
            Some(part) => Ok(Value::String(part.to_string())),
            None => Ok(Value::String(String::new())),
        }
    }

    /// INITCAP(string) - capitalize first letter of each word
    fn func_initcap(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("INITCAP requires exactly one argument"));
        };
        match arg {
            Value::Null => Ok(Value::Null),
            Value::String(s) => {
                let mut result = String::with_capacity(s.len());
                let mut capitalize_next = true;
                for c in s.chars() {
                    if c.is_whitespace() || !c.is_alphanumeric() {
                        result.push(c);
                        capitalize_next = true;
                    } else if capitalize_next {
                        result.extend(c.to_uppercase());
                        capitalize_next = false;
                    } else {
                        result.extend(c.to_lowercase());
                    }
                }
                Ok(Value::String(result))
            }
            _ => Err(Error::query_execution("INITCAP requires a string argument")),
        }
    }

    /// LPAD(string, length [, fill]) - left-pad string to length
    fn func_lpad(&self, args: &[Value]) -> Result<Value> {
        if args.len() < 2 || args.len() > 3 {
            return Err(Error::query_execution("LPAD requires 2 or 3 arguments"));
        }
        let arg0 = args
            .get(0)
            .ok_or_else(|| Error::query_execution("LPAD: missing string"))?;
        let arg1 = args
            .get(1)
            .ok_or_else(|| Error::query_execution("LPAD: missing length"))?;

        let s = match arg0 {
            Value::Null => return Ok(Value::Null),
            Value::String(s) => s,
            _ => return Err(Error::query_execution("LPAD first argument must be a string")),
        };
        // Clamp negative length to 0 (PostgreSQL returns an empty string). A
        // negative int cast `as usize` would become ~1.8e19 and the subsequent
        // String::with_capacity / extend would panic on capacity overflow,
        // dropping the client connection (corpus strings seq 458, CONN_LOST).
        let length = match arg1 {
            Value::Int2(n) => usize::try_from(*n).unwrap_or(0),
            Value::Int4(n) => usize::try_from(*n).unwrap_or(0),
            Value::Int8(n) => usize::try_from(*n).unwrap_or(0),
            _ => return Err(Error::query_execution("LPAD second argument must be an integer")),
        };
        if length > MAX_STRING_LEN {
            return Err(Error::query_execution("requested length too large"));
        }
        let fill = if let Some(arg2) = args.get(2) {
            match arg2 {
                Value::String(f) => f.clone(),
                _ => " ".to_string(),
            }
        } else {
            " ".to_string()
        };

        let char_count = s.chars().count();
        if char_count >= length {
            return Ok(Value::String(s.chars().take(length).collect()));
        }

        let pad_len = length - char_count;
        let fill_chars: Vec<char> = fill.chars().collect();
        let mut result = String::with_capacity(length);
        if !fill_chars.is_empty() {
            result.extend(fill_chars.iter().cycle().take(pad_len));
        }
        result.push_str(s);
        Ok(Value::String(result))
    }

    /// RPAD(string, length [, fill]) - right-pad string to length
    fn func_rpad(&self, args: &[Value]) -> Result<Value> {
        if args.len() < 2 || args.len() > 3 {
            return Err(Error::query_execution("RPAD requires 2 or 3 arguments"));
        }
        let arg0 = args
            .get(0)
            .ok_or_else(|| Error::query_execution("RPAD: missing string"))?;
        let arg1 = args
            .get(1)
            .ok_or_else(|| Error::query_execution("RPAD: missing length"))?;

        let s = match arg0 {
            Value::Null => return Ok(Value::Null),
            Value::String(s) => s,
            _ => return Err(Error::query_execution("RPAD first argument must be a string")),
        };
        // Clamp negative length to 0 (PostgreSQL returns an empty string). A
        // negative int cast `as usize` would become ~1.8e19 and the subsequent
        // extend would panic on capacity overflow, dropping the client
        // connection (corpus strings seq 463, CONN_LOST).
        let length = match arg1 {
            Value::Int2(n) => usize::try_from(*n).unwrap_or(0),
            Value::Int4(n) => usize::try_from(*n).unwrap_or(0),
            Value::Int8(n) => usize::try_from(*n).unwrap_or(0),
            _ => return Err(Error::query_execution("RPAD second argument must be an integer")),
        };
        if length > MAX_STRING_LEN {
            return Err(Error::query_execution("requested length too large"));
        }
        let fill = if let Some(arg2) = args.get(2) {
            match arg2 {
                Value::String(f) => f.clone(),
                _ => " ".to_string(),
            }
        } else {
            " ".to_string()
        };

        let char_count = s.chars().count();
        if char_count >= length {
            return Ok(Value::String(s.chars().take(length).collect()));
        }

        let pad_len = length - char_count;
        let fill_chars: Vec<char> = fill.chars().collect();
        let mut result = s.clone();
        if !fill_chars.is_empty() {
            result.extend(fill_chars.iter().cycle().take(pad_len));
        }
        Ok(Value::String(result))
    }

    // ========== Math Functions ==========

    /// Helper to extract a float from a Value
    fn value_to_f64(&self, val: &Value) -> Result<f64> {
        match val {
            Value::Int2(n) => Ok(*n as f64),
            Value::Int4(n) => Ok(*n as f64),
            Value::Int8(n) => Ok(*n as f64),
            Value::Float4(f) => Ok(*f as f64),
            Value::Float8(f) => Ok(*f),
            Value::Numeric(s) => s
                .parse::<f64>()
                .map_err(|_| Error::query_execution("Invalid numeric value")),
            _ => Err(Error::query_execution("Expected numeric value")),
        }
    }

    /// ABS(x) - absolute value
    fn func_abs(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("ABS requires exactly one argument"));
        };
        match arg {
            Value::Null => Ok(Value::Null),
            // checked_abs: abs() of the type minimum (e.g. i64::MIN) overflows.
            // With overflow-checks=true (forced by .cargo/config.toml) the plain
            // `.abs()` panics and drops the client connection; PostgreSQL instead
            // returns an out-of-range error. Return that error rather than panic.
            Value::Int2(n) => n
                .checked_abs()
                .map(Value::Int2)
                .ok_or_else(|| Error::query_execution("smallint out of range")),
            Value::Int4(n) => n
                .checked_abs()
                .map(Value::Int4)
                .ok_or_else(|| Error::query_execution("integer out of range")),
            Value::Int8(n) => n
                .checked_abs()
                .map(Value::Int8)
                .ok_or_else(|| Error::query_execution("bigint out of range")),
            Value::Float4(f) => Ok(Value::Float4(f.abs())),
            Value::Float8(f) => Ok(Value::Float8(f.abs())),
            Value::Numeric(s) => {
                if let Some(sp) = crate::sql::numeric_special::special_of(s) {
                    // |NaN| = NaN, |±Infinity| = +Infinity
                    Ok(sp.abs().to_value())
                } else if let Ok(d) = s.parse::<Decimal>() {
                    Ok(Value::Numeric(d.abs().to_string()))
                } else {
                    Err(Error::query_execution("Invalid numeric value"))
                }
            }
            _ => Err(Error::query_execution("ABS requires a numeric argument")),
        }
    }

    /// ROUND(x [, precision]) - round to precision decimal places
    fn func_round(&self, args: &[Value]) -> Result<Value> {
        if args.is_empty() || args.len() > 2 {
            return Err(Error::query_execution("ROUND requires 1 or 2 arguments"));
        }
        let first = args
            .first()
            .ok_or_else(|| Error::query_execution("ROUND requires at least 1 argument"))?;
        if matches!(first, Value::Null) {
            return Ok(Value::Null);
        }

        let precision = if let Some(second) = args.get(1) {
            match second {
                Value::Int2(n) => *n as i32,
                Value::Int4(n) => *n,
                Value::Int8(n) => *n as i32,
                _ => 0,
            }
        } else {
            0
        };

        match first {
            Value::Int2(n) => Ok(Value::Int2(*n)),
            Value::Int4(n) => Ok(Value::Int4(*n)),
            Value::Int8(n) => Ok(Value::Int8(*n)),
            Value::Float4(f) => {
                let factor = 10_f32.powi(precision);
                Ok(Value::Float4((f * factor).round() / factor))
            }
            Value::Float8(f) => {
                let factor = 10_f64.powi(precision);
                Ok(Value::Float8((f * factor).round() / factor))
            }
            Value::Numeric(s) => {
                if let Some(sp) = crate::sql::numeric_special::special_of(s) {
                    // ROUND(NaN)=NaN, ROUND(±Infinity)=±Infinity
                    Ok(sp.to_value())
                } else if let Ok(d) = s.parse::<Decimal>() {
                    Ok(Value::Numeric(scale_numeric_decimal(d, precision, true).to_string()))
                } else {
                    Err(Error::query_execution("Invalid numeric value"))
                }
            }
            _ => Err(Error::query_execution("ROUND requires a numeric argument")),
        }
    }

    /// CEIL(x) - smallest integer >= x
    fn func_ceil(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("CEIL requires exactly one argument"));
        };
        match arg {
            Value::Null => Ok(Value::Null),
            Value::Int2(n) => Ok(Value::Int2(*n)),
            Value::Int4(n) => Ok(Value::Int4(*n)),
            Value::Int8(n) => Ok(Value::Int8(*n)),
            Value::Float4(f) => Ok(Value::Float8((*f as f64).ceil())),
            Value::Float8(f) => Ok(Value::Float8(f.ceil())),
            Value::Numeric(s) => {
                if let Some(sp) = crate::sql::numeric_special::special_of(s) {
                    // CEIL(NaN)=NaN, CEIL(±Infinity)=±Infinity
                    Ok(sp.to_value())
                } else if let Ok(d) = s.parse::<Decimal>() {
                    Ok(Value::Numeric(d.ceil().to_string()))
                } else {
                    Err(Error::query_execution("Invalid numeric value"))
                }
            }
            _ => Err(Error::query_execution("CEIL requires a numeric argument")),
        }
    }

    /// FLOOR(x) - largest integer <= x
    fn func_floor(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("FLOOR requires exactly one argument"));
        };
        match arg {
            Value::Null => Ok(Value::Null),
            Value::Int2(n) => Ok(Value::Int2(*n)),
            Value::Int4(n) => Ok(Value::Int4(*n)),
            Value::Int8(n) => Ok(Value::Int8(*n)),
            Value::Float4(f) => Ok(Value::Float8((*f as f64).floor())),
            Value::Float8(f) => Ok(Value::Float8(f.floor())),
            Value::Numeric(s) => {
                if let Some(sp) = crate::sql::numeric_special::special_of(s) {
                    // FLOOR(NaN)=NaN, FLOOR(±Infinity)=±Infinity
                    Ok(sp.to_value())
                } else if let Ok(d) = s.parse::<Decimal>() {
                    Ok(Value::Numeric(d.floor().to_string()))
                } else {
                    Err(Error::query_execution("Invalid numeric value"))
                }
            }
            _ => Err(Error::query_execution("FLOOR requires a numeric argument")),
        }
    }

    /// TRUNC(x [, precision]) - truncate toward zero
    fn func_trunc(&self, args: &[Value]) -> Result<Value> {
        if args.is_empty() || args.len() > 2 {
            return Err(Error::query_execution("TRUNC requires 1 or 2 arguments"));
        }
        let first = args
            .first()
            .ok_or_else(|| Error::query_execution("TRUNC requires at least 1 argument"))?;
        if matches!(first, Value::Null) {
            return Ok(Value::Null);
        }

        let precision = if let Some(second) = args.get(1) {
            match second {
                Value::Int2(n) => *n as i32,
                Value::Int4(n) => *n,
                Value::Int8(n) => *n as i32,
                _ => 0,
            }
        } else {
            0
        };

        match first {
            Value::Int2(n) => Ok(Value::Int2(*n)),
            Value::Int4(n) => Ok(Value::Int4(*n)),
            Value::Int8(n) => Ok(Value::Int8(*n)),
            Value::Float4(f) => {
                let factor = 10_f32.powi(precision);
                Ok(Value::Float4((f * factor).trunc() / factor))
            }
            Value::Float8(f) => {
                let factor = 10_f64.powi(precision);
                Ok(Value::Float8((f * factor).trunc() / factor))
            }
            Value::Numeric(s) => {
                if let Some(sp) = crate::sql::numeric_special::special_of(s) {
                    // TRUNC(NaN)=NaN, TRUNC(±Infinity)=±Infinity
                    Ok(sp.to_value())
                } else if let Ok(d) = s.parse::<Decimal>() {
                    Ok(Value::Numeric(scale_numeric_decimal(d, precision, false).to_string()))
                } else {
                    Err(Error::query_execution("Invalid numeric value"))
                }
            }
            _ => Err(Error::query_execution("TRUNC requires a numeric argument")),
        }
    }

    /// SQRT(x) - square root
    fn func_sqrt(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("SQRT requires exactly one argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let x = self.value_to_f64(arg)?;
        if x < 0.0 {
            return Err(Error::query_execution("SQRT of negative number"));
        }
        Ok(Value::Float8(x.sqrt()))
    }

    /// POWER(x, y) - x raised to power y
    fn func_power(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("POWER requires exactly 2 arguments"));
        };
        if matches!(a, Value::Null) || matches!(b, Value::Null) {
            return Ok(Value::Null);
        }
        let x = self.value_to_f64(a)?;
        let y = self.value_to_f64(b)?;
        Ok(Value::Float8(x.powf(y)))
    }

    /// MOD(x, y) - modulo (same as x % y)
    fn func_mod(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("MOD requires exactly 2 arguments"));
        };
        self.arithmetic_modulo(a, b)
    }

    /// SIGN(x) - returns -1, 0, or 1
    fn func_sign(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("SIGN requires exactly one argument"));
        };
        match arg {
            Value::Null => Ok(Value::Null),
            Value::Int2(n) => Ok(Value::Int4(n.signum() as i32)),
            Value::Int4(n) => Ok(Value::Int4(n.signum())),
            Value::Int8(n) => Ok(Value::Int4(n.signum() as i32)),
            Value::Float4(f) => {
                if f.is_nan() {
                    Ok(Value::Float8(f64::NAN))
                } else if *f > 0.0 {
                    Ok(Value::Int4(1))
                } else if *f < 0.0 {
                    Ok(Value::Int4(-1))
                } else {
                    Ok(Value::Int4(0))
                }
            }
            Value::Float8(f) => {
                if f.is_nan() {
                    Ok(Value::Float8(f64::NAN))
                } else if *f > 0.0 {
                    Ok(Value::Int4(1))
                } else if *f < 0.0 {
                    Ok(Value::Int4(-1))
                } else {
                    Ok(Value::Int4(0))
                }
            }
            _ => Err(Error::query_execution("SIGN requires a numeric argument")),
        }
    }

    /// GREATEST(val1, val2, ...) - returns the largest value
    fn func_greatest(&self, args: &[Value]) -> Result<Value> {
        let (first, rest) = args
            .split_first()
            .ok_or_else(|| Error::query_execution("GREATEST requires at least one argument"))?;
        let mut result = first;
        for arg in rest {
            if matches!(arg, Value::Null) {
                continue;
            }
            if matches!(result, Value::Null) {
                result = arg;
                continue;
            }
            if self.compare_values_internal(arg, result)?.is_gt() {
                result = arg;
            }
        }
        Ok(result.clone())
    }

    /// LEAST(val1, val2, ...) - returns the smallest value
    fn func_least(&self, args: &[Value]) -> Result<Value> {
        let (first, rest) = args
            .split_first()
            .ok_or_else(|| Error::query_execution("LEAST requires at least one argument"))?;
        let mut result = first;
        for arg in rest {
            if matches!(arg, Value::Null) {
                continue;
            }
            if matches!(result, Value::Null) {
                result = arg;
                continue;
            }
            if self.compare_values_internal(arg, result)?.is_lt() {
                result = arg;
            }
        }
        Ok(result.clone())
    }

    /// Helper for comparing values (returns Ordering)
    fn compare_values_internal(&self, left: &Value, right: &Value) -> Result<std::cmp::Ordering> {
        use std::cmp::Ordering;
        // PG special-numeric ranking (NaN greatest; -Inf < finite < +Inf < NaN),
        // handled up front — mirroring `values_equal` — before the finite arms
        // below, which parse a NaN/±Infinity token as Decimal and would error.
        // This backs GREATEST/LEAST, which per PG return 'NaN' as greatest and
        // keep a finite value over an Infinity. Fires only when a special
        // `Value::Numeric` participates and both sides are numeric-comparable;
        // otherwise the finite ordering below is unchanged (in particular finite
        // NUMERIC keeps exact Decimal order, not lexicographic).
        if let Some(ord) = crate::sql::numeric_special::special_operator_cmp(left, right) {
            return Ok(ord);
        }
        match (left, right) {
            (Value::Int2(a), Value::Int2(b)) => Ok(a.cmp(b)),
            (Value::Int4(a), Value::Int4(b)) => Ok(a.cmp(b)),
            (Value::Int8(a), Value::Int8(b)) => Ok(a.cmp(b)),
            (Value::Float4(a), Value::Float4(b)) => Ok(cmp_pg_f64(f64::from(*a), f64::from(*b))),
            (Value::Float8(a), Value::Float8(b)) => Ok(cmp_pg_f64(*a, *b)),
            (Value::String(a), Value::String(b)) => Ok(a.cmp(b)),
            // Any special operand was already ranked by the guard above, so both
            // payloads here are finite: keep exact numeric Decimal ordering.
            (Value::Numeric(a), Value::Numeric(b)) => match (a.parse::<Decimal>(), b.parse::<Decimal>()) {
                (Ok(a_dec), Ok(b_dec)) => Ok(a_dec.cmp(&b_dec)),
                _ => Err(Error::query_execution(format!(
                    "Cannot compare invalid NUMERIC values '{}' and '{}'",
                    a, b
                ))),
            },

            // Cross-type integer comparisons
            (Value::Int2(a), Value::Int4(b)) => Ok((*a as i32).cmp(b)),
            (Value::Int4(a), Value::Int2(b)) => Ok(a.cmp(&(*b as i32))),
            (Value::Int2(a), Value::Int8(b)) => Ok((*a as i64).cmp(b)),
            (Value::Int8(a), Value::Int2(b)) => Ok(a.cmp(&(*b as i64))),
            (Value::Int4(a), Value::Int8(b)) => Ok((*a as i64).cmp(b)),
            (Value::Int8(a), Value::Int4(b)) => Ok(a.cmp(&(*b as i64))),

            // Int to Float comparisons
            (Value::Int4(a), Value::Float8(b)) => Ok(cmp_pg_f64(f64::from(*a), *b)),
            (Value::Float8(a), Value::Int4(b)) => Ok(cmp_pg_f64(*a, f64::from(*b))),
            (Value::Int8(a), Value::Float8(b)) => Ok(cmp_pg_f64(*a as f64, *b)),
            (Value::Float8(a), Value::Int8(b)) => Ok(cmp_pg_f64(*a, *b as f64)),
            (Value::Float4(a), Value::Float8(b)) => Ok(cmp_pg_f64(f64::from(*a), *b)),
            (Value::Float8(a), Value::Float4(b)) => Ok(cmp_pg_f64(*a, f64::from(*b))),

            // Numeric (DECIMAL) cross-type comparisons — Numeric stores decimal as String
            (Value::Numeric(a), Value::Float8(b)) => {
                let af = a
                    .parse::<f64>()
                    .map_err(|_| Error::query_execution(format!("Invalid NUMERIC value '{}' in comparison", a)))?;
                Ok(cmp_pg_f64(af, *b))
            }
            (Value::Float8(a), Value::Numeric(b)) => {
                let bf = b
                    .parse::<f64>()
                    .map_err(|_| Error::query_execution(format!("Invalid NUMERIC value '{}' in comparison", b)))?;
                Ok(cmp_pg_f64(*a, bf))
            }
            (Value::Numeric(a), Value::Float4(b)) => {
                let af = a
                    .parse::<f64>()
                    .map_err(|_| Error::query_execution(format!("Invalid NUMERIC value '{}' in comparison", a)))?;
                Ok(cmp_pg_f64(af, f64::from(*b)))
            }
            (Value::Float4(a), Value::Numeric(b)) => {
                let bf = b
                    .parse::<f64>()
                    .map_err(|_| Error::query_execution(format!("Invalid NUMERIC value '{}' in comparison", b)))?;
                Ok(cmp_pg_f64(f64::from(*a), bf))
            }
            (Value::Numeric(a), Value::Int4(b)) => {
                let ad = a
                    .parse::<Decimal>()
                    .map_err(|_| Error::query_execution(format!("Invalid NUMERIC value '{}' in comparison", a)))?;
                Ok(ad.cmp(&Decimal::from(*b)))
            }
            (Value::Int4(a), Value::Numeric(b)) => {
                let bd = b
                    .parse::<Decimal>()
                    .map_err(|_| Error::query_execution(format!("Invalid NUMERIC value '{}' in comparison", b)))?;
                Ok(Decimal::from(*a).cmp(&bd))
            }
            (Value::Numeric(a), Value::Int8(b)) => {
                let ad = a
                    .parse::<Decimal>()
                    .map_err(|_| Error::query_execution(format!("Invalid NUMERIC value '{}' in comparison", a)))?;
                Ok(ad.cmp(&Decimal::from(*b)))
            }
            (Value::Int8(a), Value::Numeric(b)) => {
                let bd = b
                    .parse::<Decimal>()
                    .map_err(|_| Error::query_execution(format!("Invalid NUMERIC value '{}' in comparison", b)))?;
                Ok(Decimal::from(*a).cmp(&bd))
            }
            (Value::Numeric(a), Value::Int2(b)) => {
                let ad = a
                    .parse::<Decimal>()
                    .map_err(|_| Error::query_execution(format!("Invalid NUMERIC value '{}' in comparison", a)))?;
                Ok(ad.cmp(&Decimal::from(*b)))
            }
            (Value::Int2(a), Value::Numeric(b)) => {
                let bd = b
                    .parse::<Decimal>()
                    .map_err(|_| Error::query_execution(format!("Invalid NUMERIC value '{}' in comparison", b)))?;
                Ok(Decimal::from(*a).cmp(&bd))
            }

            _ => Ok(Ordering::Equal),
        }
    }

    /// RANDOM() - a value in [0, 1), a new one on every call
    fn func_random(&self, args: &[Value]) -> Result<Value> {
        if !args.is_empty() {
            return Err(Error::query_execution("RANDOM takes no arguments"));
        }
        Ok(Value::Float8(rand::random::<f64>()))
    }

    /// EXP(x) - e raised to power x
    fn func_exp(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("EXP requires exactly one argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let x = self.value_to_f64(arg)?;
        Ok(Value::Float8(x.exp()))
    }

    /// LN(x) or LOG(x) - natural logarithm
    fn func_ln(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("LN requires exactly one argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let x = self.value_to_f64(arg)?;
        if x <= 0.0 {
            return Err(Error::query_execution("LN of non-positive number"));
        }
        Ok(Value::Float8(x.ln()))
    }

    /// LOG10(x) - base-10 logarithm
    fn func_log10(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("LOG10 requires exactly one argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let x = self.value_to_f64(arg)?;
        if x <= 0.0 {
            return Err(Error::query_execution("LOG10 of non-positive number"));
        }
        Ok(Value::Float8(x.log10()))
    }

    /// SIN(x) - sine (x in radians)
    fn func_sin(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("SIN requires exactly one argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let x = self.value_to_f64(arg)?;
        Ok(Value::Float8(x.sin()))
    }

    /// COS(x) - cosine (x in radians)
    fn func_cos(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("COS requires exactly one argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let x = self.value_to_f64(arg)?;
        Ok(Value::Float8(x.cos()))
    }

    /// TAN(x) - tangent (x in radians)
    fn func_tan(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("TAN requires exactly one argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let x = self.value_to_f64(arg)?;
        Ok(Value::Float8(x.tan()))
    }

    /// ASIN(x) - arcsine (result in radians)
    fn func_asin(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("ASIN requires exactly one argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let x = self.value_to_f64(arg)?;
        if x < -1.0 || x > 1.0 {
            return Err(Error::query_execution("ASIN argument out of range [-1, 1]"));
        }
        Ok(Value::Float8(x.asin()))
    }

    /// ACOS(x) - arccosine (result in radians)
    fn func_acos(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("ACOS requires exactly one argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let x = self.value_to_f64(arg)?;
        if x < -1.0 || x > 1.0 {
            return Err(Error::query_execution("ACOS argument out of range [-1, 1]"));
        }
        Ok(Value::Float8(x.acos()))
    }

    /// ATAN(x) - arctangent (result in radians)
    fn func_atan(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("ATAN requires exactly one argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let x = self.value_to_f64(arg)?;
        Ok(Value::Float8(x.atan()))
    }

    /// ATAN2(y, x) - arctangent of y/x
    fn func_atan2(&self, args: &[Value]) -> Result<Value> {
        let [a, b] = args else {
            return Err(Error::query_execution("ATAN2 requires exactly 2 arguments"));
        };
        if matches!(a, Value::Null) || matches!(b, Value::Null) {
            return Ok(Value::Null);
        }
        let y = self.value_to_f64(a)?;
        let x = self.value_to_f64(b)?;
        Ok(Value::Float8(y.atan2(x)))
    }

    /// DEGREES(x) - convert radians to degrees
    fn func_degrees(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("DEGREES requires exactly one argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let x = self.value_to_f64(arg)?;
        Ok(Value::Float8(x.to_degrees()))
    }

    /// RADIANS(x) - convert degrees to radians
    fn func_radians(&self, args: &[Value]) -> Result<Value> {
        let [arg] = args else {
            return Err(Error::query_execution("RADIANS requires exactly one argument"));
        };
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        let x = self.value_to_f64(arg)?;
        Ok(Value::Float8(x.to_radians()))
    }
}

fn parse_regclass_ident(raw: &str) -> (Option<String>, String) {
    let trimmed = raw.trim();
    if let Some((left, right)) = trimmed.split_once('.') {
        (
            Some(left.trim().trim_matches('"').to_string()),
            right.trim().trim_matches('"').to_string(),
        )
    } else {
        (None, trimmed.trim_matches('"').to_string())
    }
}

/// Resolve a `regclass` input (relation name or numeric OID) to its PostgreSQL
/// `pg_class.oid` integer identifier. Used by `to_regclass(...)` (`strict = false`)
/// and OID comparisons involving `::regclass` / `::pg_catalog.regclass` (`strict = true`).
fn eval_regclass_oid(arg: Option<&Value>, strict: bool) -> Result<Value> {
    let raw_name = match arg {
        None | Some(Value::Null) => return Ok(Value::Null),
        Some(Value::Int2(i)) => return Ok(Value::Int4(i32::from(*i))),
        Some(Value::Int4(i)) => return Ok(Value::Int4(*i)),
        Some(Value::Int8(i)) => {
            let oid = i32::try_from(*i)
                .map_err(|_| Error::query_execution(format!("OID {i} out of int4 range for regclass")))?;
            return Ok(Value::Int4(oid));
        }
        Some(Value::String(s)) => s.trim(),
        Some(other) => {
            return Err(Error::query_execution(format!(
                "cannot resolve value of type {:?} as regclass",
                other
            )));
        }
    };
    if let Ok(oid) = raw_name.parse::<i32>() {
        return Ok(Value::Int4(oid));
    }
    let (schema, rel) = parse_regclass_ident(raw_name);
    if !rel.is_empty() {
        if let Some(engine) = crate::sql::sequences::current_engine().or_else(crate::sql::sequences::persist_handle) {
            let oids = crate::sql::dict::oid::DictOids::load(&engine, crate::sql::dict::oid::OidScope::Relations)?;
            let found = if let Some(sc) = schema.as_deref().filter(|s| !s.eq_ignore_ascii_case("public")) {
                let qualified = format!("{sc}.{rel}");
                oids.table(&qualified).or_else(|| oids.view(sc, &rel))
            } else {
                oids.table(&rel)
                    .or_else(|| oids.view(schema.as_deref().unwrap_or("public"), &rel))
                    .or_else(|| {
                        let idx = oids.index_named(&rel);
                        (idx != 0).then_some(idx)
                    })
                    .or_else(|| {
                        crate::sql::phase3::system_views::sorted_vector_indexes(&engine)
                            .into_iter()
                            .find(|m| m.name.eq_ignore_ascii_case(&rel))
                            .and_then(|m| oids.vector_index(&m.table_name, &m.name))
                    })
                    .or_else(|| oids.get(crate::sql::dict::oid::OidClass::Sequence, &rel.to_lowercase()))
            };
            if let Some(oid) = found {
                return Ok(Value::Int4(oid));
            }
        }
    }
    if strict {
        Err(Error::query_execution(format!(
            "relation \"{raw_name}\" does not exist"
        )))
    } else {
        Ok(Value::Null)
    }
}

/// KanttBan #23 phase 2.4: PG type-name → OID lookup. Mirrors the
/// `regtype_label_to_oid` in src/sql/planner.rs (different surface,
/// same table) — kept in sync by convention. Unknown names produce
/// OID 0 which `format_pg_type_oid` then renders as "???".
pub(crate) fn regtype_label_to_oid_str(label: &str) -> i32 {
    match label.to_lowercase().as_str() {
        "bool" | "boolean" => 16,
        "bytea" => 17,
        "int2" | "smallint" => 21,
        "int" | "int4" | "integer" => 23,
        "int8" | "bigint" => 20,
        "text" => 25,
        "json" => 114,
        "float4" | "real" => 700,
        "float8" | "double precision" => 701,
        "bpchar" | "character" => 1042,
        "varchar" | "character varying" => 1043,
        "date" => 1082,
        "time" | "time without time zone" => 1083,
        "timestamp" | "timestamp without time zone" => 1114,
        "timestamptz" | "timestamp with time zone" => 1184,
        "interval" => 1186,
        "numeric" | "decimal" => 1700,
        "uuid" => 2950,
        "jsonb" => 3802,
        _ => 0,
    }
}

/// Map a PG type OID to the textual form `pg_catalog.format_type`
/// produces. Mirrors `PgCatalog::pg_format_type` (via `datatype_to_oid`)
/// in reverse — the same OID assignments live in
/// `src/protocol/postgres/catalog.rs`. Unknown OIDs return "???" so
/// the calling SQL doesn't error.
fn format_pg_type_oid(oid: Option<i32>) -> String {
    match oid {
        Some(16) => "boolean".into(),
        Some(17) => "bytea".into(),
        Some(20) => "bigint".into(),
        Some(21) => "smallint".into(),
        Some(23) => "integer".into(),
        Some(25) => "text".into(),
        Some(114) => "json".into(),
        Some(700) => "real".into(),
        Some(701) => "double precision".into(),
        Some(1042) => "character".into(),
        Some(1043) => "character varying".into(),
        Some(1082) => "date".into(),
        Some(1083) => "time without time zone".into(),
        Some(1114) => "timestamp without time zone".into(),
        Some(1184) => "timestamp with time zone".into(),
        Some(1186) => "interval".into(),
        Some(1700) => "numeric".into(),
        Some(2277) => "anyarray".into(),
        Some(2950) => "uuid".into(),
        // HDB-002: the FTS types carry PostgreSQL's real OIDs, and `vector`
        // its own private one (16385) — see `BUILTIN_TYPES`.
        Some(3614) => "tsvector".into(),
        Some(3615) => "tsquery".into(),
        Some(3802) => "jsonb".into(),
        Some(16385) => "vector".into(),
        Some(other) => format!("oid#{other}"),
        None => "???".into(),
    }
}

/// Standalone recursive helper for JSON path setting (avoids clippy::only_used_in_recursion)
fn jsonb_set_recursive_impl(
    current: &mut serde_json::Value,
    path: &[String],
    index: usize,
    value: &serde_json::Value,
    create_missing: bool,
) -> Result<()> {
    let key = match path.get(index) {
        Some(k) => k,
        None => return Ok(()),
    };
    let is_last = index == path.len() - 1;

    // Check if key is a number (array index)
    if let Ok(arr_idx) = key.parse::<usize>() {
        // Handle array index
        if !current.is_array() && create_missing {
            *current = serde_json::json!([]);
        }

        if let Some(arr) = current.as_array_mut() {
            // Extend array if necessary
            while arr.len() <= arr_idx {
                arr.push(serde_json::json!(null));
            }

            if is_last {
                if let Some(elem) = arr.get_mut(arr_idx) {
                    *elem = value.clone();
                }
            } else {
                if arr.get(arr_idx).is_some_and(|v| v.is_null()) && create_missing {
                    if let Some(elem) = arr.get_mut(arr_idx) {
                        *elem = serde_json::json!({});
                    }
                }
                if let Some(elem) = arr.get_mut(arr_idx) {
                    jsonb_set_recursive_impl(elem, path, index + 1, value, create_missing)?;
                }
            }
        }
    } else {
        // Handle object key
        if !current.is_object() && create_missing {
            *current = serde_json::json!({});
        }

        if let Some(obj) = current.as_object_mut() {
            if is_last {
                obj.insert(key.clone(), value.clone());
            } else {
                if !obj.contains_key(key) && create_missing {
                    obj.insert(key.clone(), serde_json::json!({}));
                }
                if let Some(next) = obj.get_mut(key) {
                    jsonb_set_recursive_impl(next, path, index + 1, value, create_missing)?;
                }
            }
        }
    }

    Ok(())
}

/// Standalone recursive helper for JSON path deletion (avoids clippy::only_used_in_recursion)
fn jsonb_delete_recursive_impl(current: &mut serde_json::Value, path: &[String], index: usize) -> Result<()> {
    let key = match path.get(index) {
        Some(k) => k,
        None => return Ok(()),
    };
    let is_last = index == path.len() - 1;

    if let Ok(arr_idx) = key.parse::<usize>() {
        // Array index
        if let Some(arr) = current.as_array_mut() {
            if is_last {
                if arr_idx < arr.len() {
                    arr.remove(arr_idx);
                }
            } else if let Some(elem) = arr.get_mut(arr_idx) {
                jsonb_delete_recursive_impl(elem, path, index + 1)?;
            }
        }
    } else {
        // Object key
        if let Some(obj) = current.as_object_mut() {
            if is_last {
                obj.remove(key);
            } else if let Some(next) = obj.get_mut(key) {
                jsonb_delete_recursive_impl(next, path, index + 1)?;
            }
        }
    }

    Ok(())
}

/// Describe an operand in user-facing terms for operator type errors.
///
/// Never renders the Rust `{:?}` form of a `Value` — an error a user reads
/// should name a SQL type, not `String("{\"k\": 1}")`.
fn describe_operand(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        other => match pg_type_name_of_value(other) {
            Some(name) => format!("a value of type {name}"),
            None => "an internal storage placeholder".to_string(),
        },
    }
}

/// Resolve one operand of a PostgreSQL JSON operator to parsed JSON.
///
/// PostgreSQL types a bare, uncast string literal as `unknown` and then
/// resolves it against the operator's signature, so in `payload @> '{"a":1}'`
/// the literal becomes `jsonb`. Nano's evaluator only ever sees a runtime
/// [`Value`], so the equivalent rule is applied here: a `Value::Json` is used
/// as-is, and a `Value::String` — an uncast literal, a bound text parameter,
/// or a TEXT column that holds JSON — is parsed as JSON. Any other type is a
/// real error.
///
/// Returns `Ok(None)` for SQL NULL so each operator can apply its own NULL
/// rule (they differ: `@>` treats a NULL right side as contained, `?` treats a
/// NULL left side as false).
///
/// `op` is the SQL spelling (`@>`, `->`, `?|`, …) and `side` is `"left"` or
/// `"right"`; both appear verbatim in the error text.
fn json_operand(value: &Value, op: &str, side: &str) -> Result<Option<serde_json::Value>> {
    let text: &str = match value {
        Value::Json(j) => j.as_str(),
        Value::String(s) => s.as_str(),
        Value::Null => return Ok(None),
        other => {
            return Err(Error::query_execution(format!(
                "operator {op} needs a JSON value on its {side} side, but got {}; \
                 add an explicit cast such as `expr::jsonb`",
                describe_operand(other)
            )))
        }
    };

    serde_json::from_str(text).map(Some).map_err(|e| {
        Error::query_execution(format!(
            "operator {op}: the {side} operand is not valid JSON ({e}). \
             An uncast text literal is read as JSON here, so it must be well-formed \
             (for example '{{\"key\": \"value\"}}'); cast with `::text` if you meant plain text",
        ))
    })
}

/// Render an extracted JSON value the way every `…_text` JSON surface does
/// (`->>`, `#>>`, `jsonb_extract_path_text`): a JSON *string* yields its
/// unquoted contents, and everything else yields its JSON text. The
/// unwrap-the-string difference is the entire point of the text-returning
/// variants, so it lives in exactly one place.
fn json_value_as_text(value: &serde_json::Value) -> Value {
    match value {
        serde_json::Value::String(s) => Value::String(s.clone()),
        other => Value::String(other.to_string()),
    }
}

/// Resolve one array subscript, honouring PostgreSQL's negative-from-the-end
/// convention. Returns `None` when the node is not an array or the subscript
/// is out of range — both are "no such path", i.e. SQL NULL.
fn json_array_element(node: &serde_json::Value, idx: i64) -> Option<serde_json::Value> {
    let arr = node.as_array()?;
    let resolved: i64 = if idx < 0 {
        // `-1` is the last element. An index further from the end than the
        // array is long stays out of range rather than wrapping.
        (arr.len() as i64).checked_add(idx).filter(|i| *i >= 0)?
    } else {
        idx
    };
    arr.get(resolved as usize).cloned()
}

/// THE one JSON path traversal.
///
/// Used by `jsonb_extract_path` / `json_extract_path` (and their `_text`
/// variants) through `Evaluator::jsonb_extract_path_value`, and by the `#>` /
/// `#>>` operators through `Evaluator::json_path_get_op`. The operators
/// delegate here rather than carrying their own copy, because a second
/// traversal is a second set of semantics waiting to diverge.
///
/// Path element rules, matching PostgreSQL:
///
/// * A **text** element addresses an object key. When the current node is an
///   *array* instead, the element is re-read as a decimal subscript — `#>`
///   takes `text[]`, so `'{items,0}'` presents the index as the STRING `"0"`
///   and would otherwise miss every array element. Object lookup is tried
///   first, so a document with a literal `"0"` key still resolves by key.
/// * An **integer** element (the function form, where callers can pass a real
///   `Value::Int*`) addresses an array subscript directly.
/// * A **NULL** element makes the whole extraction NULL — `jsonb_extract_path`
///   is STRICT in PostgreSQL and a NULL member of a `text[]` path behaves the
///   same way.
///
/// `Ok(None)` is "path absent" → SQL NULL, never an error; PostgreSQL does not
/// raise for a path that does not exist. `Err` is reserved for a path element
/// that is not a text key or an integer subscript at all.
fn json_path_extract(root: serde_json::Value, path: &[Value]) -> Result<Option<serde_json::Value>> {
    let mut current = root;
    for elem in path {
        let next = match elem {
            Value::String(key) => {
                if let Some(obj) = current.as_object() {
                    obj.get(key.as_str()).cloned()
                } else if current.is_array() {
                    match key.parse::<i64>() {
                        Ok(idx) => json_array_element(&current, idx),
                        // A non-numeric key against an array is simply absent.
                        Err(_) => None,
                    }
                } else {
                    None
                }
            }
            Value::Int2(idx) => json_array_element(&current, i64::from(*idx)),
            Value::Int4(idx) => json_array_element(&current, i64::from(*idx)),
            Value::Int8(idx) => json_array_element(&current, *idx),
            Value::Null => return Ok(None),
            other => {
                return Err(Error::query_execution(format!(
                    "a JSON path element must be a text key or an integer subscript, but got {}",
                    describe_operand(other)
                )))
            }
        };
        match next {
            Some(found) => current = found,
            None => return Ok(None),
        }
    }
    Ok(Some(current))
}

/// HDB-002: PostgreSQL's `tsvector` / `tsquery` INPUT rule, as a token list.
///
/// Two spellings arrive on the input side and both are accepted:
///
/// * The **quoted-lexeme form** — `'hello' 'world'`, optionally with
///   `:1,2` / `:3A` position-and-weight suffixes. This is what PostgreSQL's
///   `tsvectorout` PRINTS, so a value round-trips through a dump, a `psql`
///   copy-paste or a client that read the column back. Each lexeme is taken
///   VERBATIM (case and content preserved, `''` un-escaped to a single `'`);
///   the position suffix is parsed and DISCARDED, because Nano's
///   representation carries no positions (docs/compatibility/fts.md).
/// * **Anything else** — plain text, normalised through
///   [`crate::search::tokenizer::tokenize`]: the same lower-casing,
///   Unicode-word tokenisation `to_tsvector` applies.
///
/// That second rule is a DELIBERATE divergence from PostgreSQL, whose
/// `::tsvector` input does not normalise at all (`'Fox'::tsvector` keeps
/// `Fox`, and `@@ to_tsquery('fox')` then finds nothing). Nano normalises so
/// that the implicit text→tsvector assignment applications rely on keeps
/// matching `to_tsquery`, which is the whole point of accepting it.
///
/// `&`, `|`, `!`, `<->` and parentheses need no special case for `tsquery`:
/// the tokenizer keeps only segments with an alphanumeric character, so the
/// boolean operators fall out as separators — exactly what `to_tsquery`
/// already does today.
pub(crate) fn fts_input_tokens(text: &str) -> Vec<String> {
    match parse_quoted_lexemes(text) {
        Some(lexemes) => lexemes,
        None => crate::search::tokenizer::tokenize(text),
    }
}

/// Parse the PostgreSQL `tsvector` output spelling — a whitespace-separated
/// run of single-quoted lexemes, each optionally followed by `:<positions>`.
///
/// Returns `None` (→ the caller tokenises as plain text) unless the WHOLE
/// input is that form: a leading `'`, every quote balanced, and nothing but
/// whitespace and position suffixes between lexemes. Partial matches are
/// rejected on purpose — `"it's fine"` is prose, not a lexeme list.
fn parse_quoted_lexemes(input: &str) -> Option<Vec<String>> {
    let trimmed = input.trim();
    if !trimmed.starts_with('\'') {
        return None;
    }
    let mut lexemes: Vec<String> = Vec::new();
    let mut chars = trimmed.chars().peekable();
    loop {
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        match chars.peek() {
            None => break,
            // A lexeme always opens with a quote; anything else means this is
            // ordinary text that merely happened to start with one.
            Some('\'') => {
                chars.next();
            }
            Some(_) => return None,
        }
        let mut lexeme = String::new();
        loop {
            match chars.next() {
                // Unterminated quote → not the lexeme form.
                None => return None,
                Some('\'') => {
                    // `''` inside a lexeme is one literal quote.
                    if chars.peek() == Some(&'\'') {
                        chars.next();
                        lexeme.push('\'');
                    } else {
                        break;
                    }
                }
                // `\x` inside a lexeme is the literal character `x` — the
                // escape PostgreSQL's `tsvectorout` writes for `\` and `'`.
                Some('\\') => match chars.next() {
                    Some(escaped) => lexeme.push(escaped),
                    None => return None,
                },
                Some(c) => lexeme.push(c),
            }
        }
        // `:1,2` / `:3A` — positions and weights. Parsed so they do not leak
        // into the token, then dropped: Nano stores no positions.
        if chars.peek() == Some(&':') {
            chars.next();
            while chars
                .peek()
                .is_some_and(|c| c.is_ascii_alphanumeric() || *c == ',' || *c == '*')
            {
                chars.next();
            }
        }
        if !lexeme.is_empty() {
            lexemes.push(lexeme);
        }
    }
    if lexemes.is_empty() {
        None
    } else {
        Some(lexemes)
    }
}

/// HDB-002: render a stored `tsvector` / `tsquery` the way PostgreSQL's
/// `tsvectorout` does — `'hello' 'world'` — rather than as the JSON token
/// array Nano stores it as.
///
/// Used by the PG wire text encoders for a column whose DECLARED type is
/// `TsVector` / `TsQuery`; every other surface (embedded API, REST, dumps)
/// still sees the JSON form, which is what it has always seen.
pub(crate) fn fts_value_to_pg_text(value: &Value) -> String {
    if let Some(rendered) = crate::sql::fts_eval::render_pg_text(value) {
        return rendered;
    }
    Evaluator::fts_decode_tokens(value)
        .iter()
        // PostgreSQL's `tsvectorout` escapes a backslash as `\\` and a quote as
        // `''`; the parser below undoes both, so a value copied out of psql (or
        // out of Nano) goes back in unchanged.
        .map(|t| format!("'{}'", t.replace('\\', "\\\\").replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(" ")
}

/// PostgreSQL type name for a declared [`DataType`] — what `pg_typeof` and
/// `format_type` render (`integer`, not `INT4`).
///
/// The same spellings appear in `format_pg_type_oid` above, which renders them
/// from an OID instead of a `DataType`. They are not merged because the
/// `DataType -> OID` direction lives in `src/protocol/postgres/catalog.rs`
/// (`datatype_to_oid`); routing through it would pull the protocol layer into
/// expression evaluation. Consolidating all three into one table is filed as a
/// follow-up.
pub(crate) fn pg_type_name_of_datatype(data_type: &DataType) -> String {
    match data_type {
        DataType::Boolean => "boolean".to_string(),
        DataType::Int2 => "smallint".to_string(),
        DataType::Int4 => "integer".to_string(),
        DataType::Int8 => "bigint".to_string(),
        DataType::Float4 => "real".to_string(),
        DataType::Float8 => "double precision".to_string(),
        DataType::Numeric => "numeric".to_string(),
        DataType::Varchar(_) => "character varying".to_string(),
        DataType::Text => "text".to_string(),
        DataType::Char(_) => "character".to_string(),
        DataType::Bytea => "bytea".to_string(),
        DataType::Date => "date".to_string(),
        DataType::Time => "time without time zone".to_string(),
        DataType::Timestamp => "timestamp without time zone".to_string(),
        DataType::Timestamptz => "timestamp with time zone".to_string(),
        DataType::Interval => "interval".to_string(),
        DataType::Uuid => "uuid".to_string(),
        DataType::Json => "json".to_string(),
        DataType::Jsonb => "jsonb".to_string(),
        DataType::Array(inner) => format!("{}[]", pg_type_name_of_datatype(inner)),
        // pgvector spells the type simply `vector`; the dimension is a typmod.
        DataType::Vector(_) => "vector".to_string(),
        DataType::TsVector => "tsvector".to_string(),
        DataType::TsQuery => "tsquery".to_string(),
        dt => dt.to_string().to_ascii_lowercase(),
    }
}

/// PostgreSQL type name inferred from a runtime [`Value`].
///
/// This is the fallback used by `pg_typeof` when the expression's declared
/// type is not recoverable (see `Evaluator::pg_typeof_name`). It is necessarily
/// approximate, because several declared types share one runtime
/// representation:
///
/// * `Value::String` backs `text`, `varchar(n)` and `char(n)` → reported as `text`
/// * `Value::Json` backs both `json` and `jsonb` → reported as `jsonb`
/// * `Value::Timestamp` backs `timestamp` and `timestamptz` → reported as
///   `timestamp without time zone`
/// * `Value::Null` carries no type at all → reported as `text`, which matches
///   PostgreSQL's `SELECT pg_typeof(NULL)` (an `unknown` literal resolves to
///   `text`). A NULL *column* value does NOT come through here: the declared
///   type wins.
///
/// The internal storage placeholders (`DictRef`, `CasRef`, `ColumnarRef`) are
/// encodings, not SQL types, and carry no type of their own — they yield
/// `None` so callers can refuse rather than invent a name. They cannot occur
/// for an ordinary column reference, whose declared type is resolved first.
pub(crate) fn pg_type_name_of_value(value: &Value) -> Option<String> {
    let name = match value {
        Value::Null => "text".to_string(),
        Value::Boolean(_) => "boolean".to_string(),
        Value::Int2(_) => "smallint".to_string(),
        Value::Int4(_) => "integer".to_string(),
        Value::Int8(_) => "bigint".to_string(),
        Value::Float4(_) => "real".to_string(),
        Value::Float8(_) => "double precision".to_string(),
        Value::Numeric(_) => "numeric".to_string(),
        Value::String(_) => "text".to_string(),
        Value::Bytes(_) => "bytea".to_string(),
        Value::Uuid(_) => "uuid".to_string(),
        Value::Timestamp(_) => "timestamp without time zone".to_string(),
        Value::Date(_) => "date".to_string(),
        Value::Time(_) => "time without time zone".to_string(),
        Value::Interval(_) => "interval".to_string(),
        Value::Json(_) => "jsonb".to_string(),
        Value::Array(elems) => {
            // Element type from the first non-NULL element; an empty or
            // all-NULL array has no inferable element type, so use text[].
            let elem = elems
                .iter()
                .find(|v| !matches!(v, Value::Null))
                .and_then(pg_type_name_of_value)
                .unwrap_or_else(|| "text".to_string());
            format!("{elem}[]")
        }
        Value::Vector(_) => "vector".to_string(),
        Value::PgScalar(s) => s.0.data_type().to_string().to_ascii_lowercase(),
        Value::DictRef { .. } | Value::CasRef { .. } | Value::ColumnarRef => return None,
    };
    Some(name)
}

/// Check if left JSON contains right JSON (recursive containment check)
fn json_contains(left: &serde_json::Value, right: &serde_json::Value) -> bool {
    use serde_json::Value as JV;

    match (left, right) {
        // Exact match
        (l, r) if l == r => true,

        // Object containment: all key-value pairs in right must be in left
        (JV::Object(left_obj), JV::Object(right_obj)) => right_obj.iter().all(|(key, right_val)| {
            left_obj
                .get(key)
                .is_some_and(|left_val| json_contains(left_val, right_val))
        }),

        // Array containment: all elements in right must be in left
        (JV::Array(left_arr), JV::Array(right_arr)) => right_arr
            .iter()
            .all(|right_elem| left_arr.iter().any(|left_elem| json_contains(left_elem, right_elem))),

        // Otherwise, no containment
        _ => false,
    }
}

/// SQLite-compatible `json_extract(doc, path1, ...)` supporting `$`, `$.key`, `$.a.b[0]`, and `$[idx]`.
fn sqlite_json_extract(args: &[Value]) -> Result<Value> {
    if args.len() < 2 {
        return Err(Error::query_execution(format!(
            "json_extract() requires at least 2 arguments, got {}",
            args.len()
        )));
    }
    let Some(doc_val) = args.first() else {
        return Ok(Value::Null);
    };
    let doc: serde_json::Value = match doc_val {
        Value::Null => return Ok(Value::Null),
        Value::Json(s) | Value::String(s) => match serde_json::from_str(s) {
            Ok(v) => v,
            Err(_) => return Ok(Value::Null),
        },
        other => serde_json::Value::from(other),
    };
    if args.len() == 2 {
        let Some(path_val) = args.get(1) else {
            return Ok(Value::Null);
        };
        let path_str = match path_val {
            Value::Null => return Ok(Value::Null),
            Value::String(s) => s.as_str(),
            _ => return Ok(Value::Null),
        };
        return Ok(sqlite_walk_json_path(&doc, path_str)
            .map(serde_to_sql_value)
            .unwrap_or(Value::Null));
    }
    let mut results = Vec::with_capacity(args.len() - 1);
    for path_val in args.iter().skip(1) {
        let found = match path_val {
            Value::String(s) => sqlite_walk_json_path(&doc, s)
                .cloned()
                .unwrap_or(serde_json::Value::Null),
            _ => serde_json::Value::Null,
        };
        results.push(found);
    }
    Ok(Value::Json(serde_json::Value::Array(results).to_string()))
}

fn sqlite_walk_json_path<'a>(mut cur: &'a serde_json::Value, path: &str) -> Option<&'a serde_json::Value> {
    let rest = path.strip_prefix('$')?;
    let bytes = rest.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let &b = bytes.get(i)?;
        if b == b'.' {
            i += 1;
            let key = if bytes.get(i) == Some(&b'"') {
                i += 1;
                let start = i;
                while i < bytes.len() && bytes.get(i) != Some(&b'"') {
                    i += 1;
                }
                let k = rest.get(start..i)?;
                i = (i + 1).min(bytes.len());
                k
            } else {
                let start = i;
                while i < bytes.len() && bytes.get(i) != Some(&b'.') && bytes.get(i) != Some(&b'[') {
                    i += 1;
                }
                rest.get(start..i)?
            };
            cur = cur.as_object()?.get(key)?;
        } else if b == b'[' {
            i += 1;
            let start = i;
            while i < bytes.len() && bytes.get(i) != Some(&b']') {
                i += 1;
            }
            let idx: usize = rest.get(start..i)?.trim().parse().ok()?;
            if bytes.get(i) != Some(&b']') {
                return None;
            }
            i += 1;
            cur = cur.as_array()?.get(idx)?;
        } else {
            return None;
        }
    }
    Some(cur)
}

fn serde_to_sql_value(v: &serde_json::Value) -> Value {
    match v {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Boolean(*b),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(Value::Int8)
            .or_else(|| n.as_f64().map(Value::Float8))
            .unwrap_or(Value::Null),
        serde_json::Value::String(s) => Value::String(s.clone()),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => Value::Json(v.to_string()),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::sql::BinaryOperator;
    use crate::{Column, DataType};

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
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
                name: "age".to_string(),
                data_type: DataType::Int4,
                nullable: true,
                primary_key: false,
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
        ]))
    }

    #[test]
    fn times_are_compared() {
        let at = |text: &str| Value::Time(text.parse().unwrap());
        let less = |a: &str, b: &str| Evaluator::compare_values(&at(a), &at(b), |order| order.is_lt()).unwrap();
        assert_eq!(less("10:00:00", "10:30:00"), Value::Boolean(true));
        assert_eq!(less("10:30:00", "10:30:00"), Value::Boolean(false));
        assert_eq!(less("23:59:59.999999", "00:00:00"), Value::Boolean(false));
    }

    #[test]
    fn test_literal_evaluation() {
        let schema = test_schema();
        let evaluator = Evaluator::new(schema);
        let tuple = Tuple::new(vec![
            Value::Int4(1),
            Value::Int4(30),
            Value::String("Alice".to_string()),
        ]);

        let expr = LogicalExpr::Literal(Value::Int4(42));
        let result = evaluator
            .evaluate(&expr, &tuple)
            .expect("Failed to evaluate literal expression");
        assert_eq!(result, Value::Int4(42));
    }

    #[test]
    fn cast_to_char_pads_to_declared_length() {
        // Regression: inserting/loading into a CHAR(n) column previously failed
        // with "CAST to Char(n) not yet implemented" (Pagila language.name
        // CHARACTER(20)). The value coerces to text and blank-pads to n.
        let evaluator = Evaluator::new(test_schema());
        let v = evaluator
            .cast_value(Value::String("English".to_string()), &crate::DataType::Char(20))
            .expect("cast to Char(20) should succeed");
        match v {
            Value::String(s) => {
                assert_eq!(s.chars().count(), 20, "CHAR(20) must blank-pad to 20");
                assert_eq!(s, format!("English{}", " ".repeat(13)));
            }
            other => panic!("expected Value::String, got {:?}", other),
        }
        // Already-padded (source bpchar) values are preserved unchanged.
        assert_eq!(
            evaluator
                .cast_value(Value::String("x".repeat(20)), &crate::DataType::Char(20))
                .unwrap(),
            Value::String("x".repeat(20))
        );
        // NULL stays NULL.
        assert_eq!(
            evaluator.cast_value(Value::Null, &crate::DataType::Char(20)).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn test_column_evaluation() {
        let schema = test_schema();
        let evaluator = Evaluator::new(schema);
        let tuple = Tuple::new(vec![
            Value::Int4(1),
            Value::Int4(30),
            Value::String("Alice".to_string()),
        ]);

        let expr = LogicalExpr::Column {
            table: None,
            name: "age".to_string(),
        };
        let result = evaluator
            .evaluate(&expr, &tuple)
            .expect("Failed to evaluate column expression");
        assert_eq!(result, Value::Int4(30));
    }

    #[test]
    fn test_comparison_operators() {
        let schema = test_schema();
        let evaluator = Evaluator::new(schema);
        let tuple = Tuple::new(vec![
            Value::Int4(1),
            Value::Int4(30),
            Value::String("Alice".to_string()),
        ]);

        // age = 30
        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "age".to_string(),
            }),
            op: BinaryOperator::Eq,
            right: Box::new(LogicalExpr::Literal(Value::Int4(30))),
        };
        let result = evaluator
            .evaluate(&expr, &tuple)
            .expect("Failed to evaluate comparison expression");
        assert_eq!(result, Value::Boolean(true));

        // age > 25
        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "age".to_string(),
            }),
            op: BinaryOperator::Gt,
            right: Box::new(LogicalExpr::Literal(Value::Int4(25))),
        };
        let result = evaluator
            .evaluate(&expr, &tuple)
            .expect("Failed to evaluate comparison expression");
        assert_eq!(result, Value::Boolean(true));
    }

    #[test]
    fn test_arithmetic_operators() {
        let schema = test_schema();
        let evaluator = Evaluator::new(schema);
        let tuple = Tuple::new(vec![
            Value::Int4(1),
            Value::Int4(30),
            Value::String("Alice".to_string()),
        ]);

        // age + 10
        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "age".to_string(),
            }),
            op: BinaryOperator::Plus,
            right: Box::new(LogicalExpr::Literal(Value::Int4(10))),
        };
        let result = evaluator
            .evaluate(&expr, &tuple)
            .expect("Failed to evaluate arithmetic expression");
        assert_eq!(result, Value::Int4(40));
    }

    #[test]
    fn test_uuid_comparison_with_string() {
        let uuid_val = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();

        // UUID schema with uuid PK column
        let schema = Arc::new(Schema::new(vec![
            Column {
                name: "id".to_string(),
                data_type: DataType::Uuid,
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
        ]));

        let evaluator = Evaluator::new(schema);
        let tuple = Tuple::new(vec![Value::Uuid(uuid_val), Value::String("Alice".to_string())]);

        // UUID column = UUID string literal (the common case: WHERE id = '550e...')
        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "id".to_string(),
            }),
            op: BinaryOperator::Eq,
            right: Box::new(LogicalExpr::Literal(Value::String(
                "550e8400-e29b-41d4-a716-446655440000".to_string(),
            ))),
        };
        let result = evaluator
            .evaluate(&expr, &tuple)
            .expect("UUID = String comparison should work");
        assert_eq!(result, Value::Boolean(true));

        // Non-matching UUID
        let expr_neq = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "id".to_string(),
            }),
            op: BinaryOperator::Eq,
            right: Box::new(LogicalExpr::Literal(Value::String(
                "00000000-0000-0000-0000-000000000000".to_string(),
            ))),
        };
        let result_neq = evaluator
            .evaluate(&expr_neq, &tuple)
            .expect("UUID = String comparison should work");
        assert_eq!(result_neq, Value::Boolean(false));

        // UUID = UUID direct comparison
        let expr_uuid = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "id".to_string(),
            }),
            op: BinaryOperator::Eq,
            right: Box::new(LogicalExpr::Literal(Value::Uuid(uuid_val))),
        };
        let result_uuid = evaluator
            .evaluate(&expr_uuid, &tuple)
            .expect("UUID = UUID comparison should work");
        assert_eq!(result_uuid, Value::Boolean(true));
    }

    #[test]
    fn test_uuid_cast() {
        let schema = test_schema();
        let evaluator = Evaluator::new(schema);
        let uuid_str = "550e8400-e29b-41d4-a716-446655440000";

        // String to UUID cast
        let result = evaluator
            .cast_value(Value::String(uuid_str.to_string()), &DataType::Uuid)
            .expect("String to UUID cast should work");
        assert!(matches!(result, Value::Uuid(_)));

        // UUID to UUID cast (identity)
        let uuid_val = uuid::Uuid::parse_str(uuid_str).unwrap();
        let result2 = evaluator
            .cast_value(Value::Uuid(uuid_val), &DataType::Uuid)
            .expect("UUID to UUID cast should work");
        assert_eq!(result2, Value::Uuid(uuid_val));

        // Invalid UUID string
        let result3 = evaluator.cast_value(Value::String("not-a-uuid".to_string()), &DataType::Uuid);
        assert!(result3.is_err());
    }

    #[test]
    fn test_timestamptz_offset_cast_drops_zone() {
        // a2h BUG C: Postgres `timestamptz` text (space separator + trailing
        // offset) must cast to TIMESTAMP by accepting the offset and dropping
        // the zone (keeping the written wall-clock), so the literal/cast path
        // agrees with bulk COPY. These previously failed with "trailing input".
        let evaluator = Evaluator::new(test_schema());
        for s in [
            "2026-06-28 05:52:42.692688+00",
            "2026-06-28 05:52:42+00",
            "2026-06-28 05:52:42.692688+05:30",
            "2026-06-28 05:52:42-08",
        ] {
            let v = evaluator
                .cast_value(Value::String(s.to_string()), &DataType::Timestamp)
                .unwrap_or_else(|e| panic!("cast of `{s}` should succeed: {e}"));
            assert!(matches!(v, Value::Timestamp(_)), "`{s}` -> {v:?}");
        }

        // Zone is DROPPED (wall-clock kept), not converted to UTC: an
        // offset-bearing value equals the same wall-clock with no offset.
        let with_off = evaluator
            .cast_value(
                Value::String("2026-06-28 05:52:42.692688+05:30".to_string()),
                &DataType::Timestamp,
            )
            .unwrap();
        let no_off = evaluator
            .cast_value(
                Value::String("2026-06-28 05:52:42.692688".to_string()),
                &DataType::Timestamp,
            )
            .unwrap();
        assert_eq!(
            with_off, no_off,
            "offset must be dropped, wall-clock kept (not UTC-converted)"
        );

        // Offset-less forms still parse (no regression).
        assert!(evaluator
            .cast_value(Value::String("2026-06-28 05:52:42".to_string()), &DataType::Timestamp)
            .is_ok());
    }

    // =====================================================================
    // GH#17 — JSON operators accept an uncast (unknown-typed) string literal
    //
    // `@>` / `<@` / `->` / `->>` are covered end-to-end in
    // tests/json_operator_unknown_literal.rs. The three key-existence
    // operators (`?`, `?|`, `?&`) cannot be reached through SQL today —
    // `sqlite_compat::rewrite_question_placeholders` rewrites every bare `?`
    // into `$N` before the parser sees it — so their operator semantics are
    // asserted here, directly against the evaluator.
    // =====================================================================

    fn json_evaluator() -> Evaluator {
        Evaluator::new(test_schema())
    }

    fn expect_bool(v: Value) -> bool {
        match v {
            Value::Boolean(b) => b,
            other => panic!("expected a boolean, got {other:?}"),
        }
    }

    #[test]
    fn json_contains_accepts_uncast_string_operands() {
        let ev = json_evaluator();
        let doc = Value::Json(r#"{"user_id":"alice","kind":"login"}"#.to_string());
        let literal = Value::String(r#"{"user_id":"alice"}"#.to_string());

        // The GH#17 shape: jsonb @> <uncast literal>.
        assert!(expect_bool(
            ev.evaluate_binary_op(&doc, &BinaryOperator::JsonContains, &literal)
                .unwrap()
        ));
        // <@ is the same code path with operands swapped.
        assert!(expect_bool(
            ev.evaluate_binary_op(&literal, &BinaryOperator::JsonContainedBy, &doc)
                .unwrap()
        ));
        // Both operands uncast.
        let both = ev
            .evaluate_binary_op(
                &Value::String(r#"{"a":1,"b":2}"#.to_string()),
                &BinaryOperator::JsonContains,
                &Value::String(r#"{"a":1}"#.to_string()),
            )
            .unwrap();
        assert!(expect_bool(both));
    }

    #[test]
    fn json_contains_keeps_array_containment_separate() {
        let ev = json_evaluator();
        let left = Value::Array(vec![Value::Int4(1), Value::Int4(2), Value::Int4(3)]);
        let right = Value::Array(vec![Value::Int4(2)]);
        assert!(expect_bool(
            ev.evaluate_binary_op(&left, &BinaryOperator::JsonContains, &right)
                .unwrap()
        ));
        let missing = Value::Array(vec![Value::Int4(9)]);
        assert!(!expect_bool(
            ev.evaluate_binary_op(&left, &BinaryOperator::JsonContains, &missing)
                .unwrap()
        ));
        assert!(expect_bool(
            ev.evaluate_binary_op(&right, &BinaryOperator::JsonContainedBy, &left)
                .unwrap()
        ));
    }

    #[test]
    fn json_exists_operators_accept_uncast_json_operand() {
        let ev = json_evaluator();
        // Left operand is an uncast TEXT value holding JSON, which every one of
        // these rejected before GH#17.
        let doc = Value::String(r#"{"a":1,"b":2}"#.to_string());

        // `?`
        assert!(expect_bool(
            ev.evaluate_binary_op(&doc, &BinaryOperator::JsonExists, &Value::String("a".to_string()))
                .unwrap()
        ));
        assert!(!expect_bool(
            ev.evaluate_binary_op(&doc, &BinaryOperator::JsonExists, &Value::String("z".to_string()))
                .unwrap()
        ));

        // `?|` — any key present.
        let any_keys = Value::Array(vec![Value::String("z".to_string()), Value::String("b".to_string())]);
        assert!(expect_bool(
            ev.evaluate_binary_op(&doc, &BinaryOperator::JsonExistsAny, &any_keys)
                .unwrap()
        ));
        // `?|` also accepts the uncast PostgreSQL text[] literal form.
        assert!(expect_bool(
            ev.evaluate_binary_op(
                &doc,
                &BinaryOperator::JsonExistsAny,
                &Value::String("{z,b}".to_string())
            )
            .unwrap()
        ));

        // `?&` — all keys present.
        let all_keys = Value::Array(vec![Value::String("a".to_string()), Value::String("b".to_string())]);
        assert!(expect_bool(
            ev.evaluate_binary_op(&doc, &BinaryOperator::JsonExistsAll, &all_keys)
                .unwrap()
        ));
        assert!(!expect_bool(
            ev.evaluate_binary_op(
                &doc,
                &BinaryOperator::JsonExistsAll,
                &Value::Array(vec![Value::String("a".to_string()), Value::String("z".to_string())])
            )
            .unwrap()
        ));
        assert!(expect_bool(
            ev.evaluate_binary_op(
                &doc,
                &BinaryOperator::JsonExistsAll,
                &Value::String("{a,b}".to_string())
            )
            .unwrap()
        ));
    }

    #[test]
    fn json_operator_errors_are_user_facing() {
        let ev = json_evaluator();
        let doc = Value::Json(r#"{"a":1}"#.to_string());

        for (op, operand) in [
            (BinaryOperator::JsonContains, Value::Int4(42)),
            (BinaryOperator::JsonExists, Value::Boolean(true)),
        ] {
            let err = ev
                .evaluate_binary_op(&doc, &op, &operand)
                .expect_err("a non-JSON operand must be rejected")
                .to_string();
            assert!(!err.contains("Int4("), "leaked Debug form: {err}");
            assert!(!err.contains("Boolean("), "leaked Debug form: {err}");
            assert!(err.contains("operator"), "should name the operator: {err}");
        }

        // Malformed JSON text names the real problem.
        let err = ev
            .evaluate_binary_op(
                &doc,
                &BinaryOperator::JsonContains,
                &Value::String("not json".to_string()),
            )
            .expect_err("malformed JSON must be rejected")
            .to_string();
        assert!(!err.contains("String(\""), "leaked Debug form: {err}");
        assert!(err.contains("not valid JSON"), "should say what is wrong: {err}");
    }

    // =====================================================================
    // GH#18 — pg_typeof()
    // =====================================================================

    #[test]
    fn pg_typeof_datatype_names_match_postgresql() {
        assert_eq!(pg_type_name_of_datatype(&DataType::Int4), "integer");
        assert_eq!(pg_type_name_of_datatype(&DataType::Int8), "bigint");
        assert_eq!(pg_type_name_of_datatype(&DataType::Int2), "smallint");
        assert_eq!(pg_type_name_of_datatype(&DataType::Text), "text");
        assert_eq!(
            pg_type_name_of_datatype(&DataType::Varchar(Some(10))),
            "character varying"
        );
        assert_eq!(pg_type_name_of_datatype(&DataType::Uuid), "uuid");
        assert_eq!(pg_type_name_of_datatype(&DataType::Jsonb), "jsonb");
        assert_eq!(pg_type_name_of_datatype(&DataType::Json), "json");
        assert_eq!(
            pg_type_name_of_datatype(&DataType::Timestamp),
            "timestamp without time zone"
        );
        assert_eq!(
            pg_type_name_of_datatype(&DataType::Timestamptz),
            "timestamp with time zone"
        );
        assert_eq!(pg_type_name_of_datatype(&DataType::Float8), "double precision");
        assert_eq!(
            pg_type_name_of_datatype(&DataType::Array(Box::new(DataType::Int4))),
            "integer[]"
        );
        assert_eq!(pg_type_name_of_datatype(&DataType::Vector(3)), "vector");
    }

    #[test]
    fn pg_typeof_value_fallback_names() {
        assert_eq!(pg_type_name_of_value(&Value::Int4(1)).as_deref(), Some("integer"));
        assert_eq!(
            pg_type_name_of_value(&Value::String("x".to_string())).as_deref(),
            Some("text")
        );
        // A bare NULL is `unknown` in PostgreSQL and resolves to text.
        assert_eq!(pg_type_name_of_value(&Value::Null).as_deref(), Some("text"));
        assert_eq!(
            pg_type_name_of_value(&Value::Json("{}".to_string())).as_deref(),
            Some("jsonb")
        );
        assert_eq!(
            pg_type_name_of_value(&Value::Array(vec![Value::Int8(1)])).as_deref(),
            Some("bigint[]")
        );
        // Internal storage placeholders have no SQL type at all.
        assert_eq!(pg_type_name_of_value(&Value::ColumnarRef), None);
    }

    #[test]
    fn pg_typeof_prefers_the_declared_column_type_over_the_value() {
        // test_schema() is (id INT4 NOT NULL, age INT4, name TEXT).
        let ev = json_evaluator();
        let tuple = Tuple::new(vec![Value::Int4(1), Value::Null, Value::Null]);

        // Declared type wins even when the row value is NULL — PostgreSQL's rule.
        let expr = LogicalExpr::Column {
            table: None,
            name: "name".to_string(),
        };
        assert_eq!(ev.pg_typeof_name(&expr, &Value::Null).unwrap(), "text");

        let bound = ev.bind(LogicalExpr::Column {
            table: None,
            name: "age".to_string(),
        });
        assert!(
            matches!(bound, LogicalExpr::BoundColumn { .. }),
            "bind() should have resolved the column"
        );
        assert_eq!(ev.pg_typeof_name(&bound, &Value::Null).unwrap(), "integer");

        // An explicit cast states the type outright.
        let cast = LogicalExpr::Cast {
            expr: Box::new(LogicalExpr::Literal(Value::Null)),
            data_type: DataType::Uuid,
        };
        assert_eq!(ev.pg_typeof_name(&cast, &Value::Null).unwrap(), "uuid");

        // A shape with no declared type falls back to the runtime value.
        let literal = LogicalExpr::Literal(Value::Int8(7));
        assert_eq!(ev.pg_typeof_name(&literal, &Value::Int8(7)).unwrap(), "bigint");

        // Bare NULL literal -> text (PostgreSQL's unknown -> text resolution).
        let null_literal = LogicalExpr::Literal(Value::Null);
        assert_eq!(ev.pg_typeof_name(&null_literal, &Value::Null).unwrap(), "text");

        // Keep `tuple` meaningful: the same column evaluates to NULL.
        assert_eq!(ev.evaluate(&expr, &tuple).unwrap(), Value::Null);
    }

    /// GH#23: `timestamptz` honours a literal's zone offset (the instant),
    /// `timestamp` keeps the written wall-clock (the offset is dropped), and
    /// an offset-less literal is UTC under both.
    #[test]
    fn timestamptz_cast_honours_the_offset_and_timestamp_drops_it() {
        let ev = Evaluator::new(Arc::new(Schema::new(vec![])));
        let at = |s: &str| {
            chrono::DateTime::parse_from_rfc3339(s)
                .expect("rfc3339")
                .with_timezone(&Utc)
        };
        for literal in [
            "2026-01-01 10:00:00+02",
            "2026-01-01 10:00:00+02:00",
            "2026-01-01T10:00:00+02:00",
            "2026-01-01 10:00:00.000000+02",
        ] {
            let tz = ev
                .cast_value(Value::String(literal.into()), &DataType::Timestamptz)
                .unwrap_or_else(|e| panic!("{literal}: {e}"));
            assert_eq!(
                tz,
                Value::Timestamp(at("2026-01-01T08:00:00Z")),
                "timestamptz `{literal}` is the instant 08:00 UTC"
            );
            let naive = ev
                .cast_value(Value::String(literal.into()), &DataType::Timestamp)
                .unwrap_or_else(|e| panic!("{literal}: {e}"));
            assert_eq!(
                naive,
                Value::Timestamp(at("2026-01-01T10:00:00Z")),
                "timestamp `{literal}` keeps the written wall-clock"
            );
        }
        // A negative offset moves the other way.
        assert_eq!(
            ev.cast_value(
                Value::String("2026-03-01 10:00:00-05:00".into()),
                &DataType::Timestamptz
            )
            .unwrap(),
            Value::Timestamp(at("2026-03-01T15:00:00Z"))
        );
        // No offset: UTC, unchanged, under both targets.
        for target in [DataType::Timestamptz, DataType::Timestamp] {
            assert_eq!(
                ev.cast_value(Value::String("2026-01-01 10:00:00".into()), &target)
                    .unwrap(),
                Value::Timestamp(at("2026-01-01T10:00:00Z")),
                "{target:?}"
            );
            assert_eq!(
                ev.cast_value(Value::String("2026-01-01".into()), &target).unwrap(),
                Value::Timestamp(at("2026-01-01T00:00:00Z")),
                "{target:?}"
            );
        }
        // The refusal names the target the caller asked for.
        let err = ev
            .cast_value(Value::String("not a time".into()), &DataType::Timestamptz)
            .unwrap_err();
        assert!(err.to_string().contains("TIMESTAMPTZ"), "{err}");
    }

    #[test]
    fn jsonb_subscripting_pg_semantics() {
        use crate::Column;
        let schema = Arc::new(Schema::new(vec![
            Column::new("doc", DataType::Jsonb),
            Column::new("plain", DataType::Json),
        ]));
        let ev = Evaluator::new(schema);
        let tuple = Tuple::new(vec![
            Value::Json(r#"{"a":[10,20,30],"n":null,"s":"hi"}"#.to_string()),
            Value::Json(r#"{"a":1}"#.to_string()),
        ]);

        // doc['a'][0] and doc['a'][-1]
        let doc_col = LogicalExpr::Column {
            table: None,
            name: "doc".to_string(),
        };
        let doc_a = LogicalExpr::ArraySubscript {
            array: Box::new(doc_col.clone()),
            index: Box::new(LogicalExpr::Literal(Value::String("a".to_string()))),
        };
        let doc_a_0 = LogicalExpr::ArraySubscript {
            array: Box::new(doc_a.clone()),
            index: Box::new(LogicalExpr::Literal(Value::Int4(0))),
        };
        assert_eq!(ev.evaluate(&doc_a_0, &tuple).unwrap(), Value::Json("10".to_string()));

        let doc_a_neg1 = LogicalExpr::ArraySubscript {
            array: Box::new(doc_a.clone()),
            index: Box::new(LogicalExpr::Literal(Value::Int4(-1))),
        };
        assert_eq!(ev.evaluate(&doc_a_neg1, &tuple).unwrap(), Value::Json("30".to_string()));

        let doc_a_oob = LogicalExpr::ArraySubscript {
            array: Box::new(doc_a),
            index: Box::new(LogicalExpr::Literal(Value::Int4(-99))),
        };
        assert_eq!(ev.evaluate(&doc_a_oob, &tuple).unwrap(), Value::Null);

        // JSON null value -> Value::Json("null") (not SQL NULL)
        let doc_n = LogicalExpr::ArraySubscript {
            array: Box::new(doc_col.clone()),
            index: Box::new(LogicalExpr::Literal(Value::String("n".to_string()))),
        };
        assert_eq!(ev.evaluate(&doc_n, &tuple).unwrap(), Value::Json("null".to_string()));

        // Missing key & scalar subscript -> SQL NULL
        let doc_missing = LogicalExpr::ArraySubscript {
            array: Box::new(doc_col.clone()),
            index: Box::new(LogicalExpr::Literal(Value::String("missing".to_string()))),
        };
        assert_eq!(ev.evaluate(&doc_missing, &tuple).unwrap(), Value::Null);
        let scalar_sub = LogicalExpr::ArraySubscript {
            array: Box::new(LogicalExpr::ArraySubscript {
                array: Box::new(doc_col),
                index: Box::new(LogicalExpr::Literal(Value::String("s".to_string()))),
            }),
            index: Box::new(LogicalExpr::Literal(Value::Int4(0))),
        };
        assert_eq!(ev.evaluate(&scalar_sub, &tuple).unwrap(), Value::Null);

        // Plain json column rejects subscripting
        let plain_sub = LogicalExpr::ArraySubscript {
            array: Box::new(LogicalExpr::Column {
                table: None,
                name: "plain".to_string(),
            }),
            index: Box::new(LogicalExpr::Literal(Value::String("a".to_string()))),
        };
        let err = ev.evaluate(&plain_sub, &tuple).unwrap_err();
        assert!(err
            .to_string()
            .contains("cannot subscript type json because it is not subscriptable"));
    }

    #[test]
    fn pg_float_nan_ordering_and_equality() {
        use std::cmp::Ordering;

        assert_eq!(cmp_pg_f64(-0.0, 0.0), Ordering::Equal);
        assert_eq!(cmp_pg_f64(0.0, -0.0), Ordering::Equal);
        assert_eq!(cmp_pg_f64(f64::NAN, f64::NAN), Ordering::Equal);
        assert_eq!(cmp_pg_f64(-f64::NAN, f64::NAN), Ordering::Equal);
        assert_eq!(cmp_pg_f64(f64::NAN, f64::INFINITY), Ordering::Greater);
        assert_eq!(cmp_pg_f64(f64::INFINITY, f64::NAN), Ordering::Less);
        assert_eq!(cmp_pg_f64(f64::NAN, 5.0), Ordering::Greater);
        assert_eq!(cmp_pg_f64(f64::NEG_INFINITY, f64::NAN), Ordering::Less);
        assert_eq!(cmp_pg_f64(f64::NEG_INFINITY, -1e300), Ordering::Less);
        assert_eq!(cmp_pg_f64(f64::INFINITY, 1e300), Ordering::Greater);

        let schema = Arc::new(Schema::new(vec![]));
        let ev = Evaluator::new(schema);

        // compare_values: NaN == NaN, NaN > +Inf > finite, -0.0 == +0.0
        let eq = |a: &Value, b: &Value| {
            Evaluator::compare_values(a, b, |o| o == Ordering::Equal).unwrap() == Value::Boolean(true)
        };
        let gt = |a: &Value, b: &Value| {
            Evaluator::compare_values(a, b, |o| o == Ordering::Greater).unwrap() == Value::Boolean(true)
        };
        let lt = |a: &Value, b: &Value| {
            Evaluator::compare_values(a, b, |o| o == Ordering::Less).unwrap() == Value::Boolean(true)
        };

        for (nan_val, inf_val, fin_val, neg_zero, pos_zero) in [
            (
                Value::Float8(f64::NAN),
                Value::Float8(f64::INFINITY),
                Value::Float8(5.0),
                Value::Float8(-0.0),
                Value::Float8(0.0),
            ),
            (
                Value::Float4(f32::NAN),
                Value::Float4(f32::INFINITY),
                Value::Float4(5.0),
                Value::Float4(-0.0),
                Value::Float4(0.0),
            ),
        ] {
            assert!(eq(&nan_val, &nan_val));
            assert!(!eq(&nan_val, &fin_val));
            assert!(!eq(&nan_val, &inf_val));
            assert!(gt(&nan_val, &inf_val));
            assert!(gt(&nan_val, &fin_val));
            assert!(lt(&fin_val, &nan_val));
            assert!(lt(&inf_val, &nan_val));
            assert!(eq(&neg_zero, &pos_zero));
        }

        // Cross-type: Float4 <-> Float8, Int8 <-> Float8, Numeric <-> Float8, String <-> Float8
        assert!(eq(&Value::Float4(f32::NAN), &Value::Float8(f64::NAN)));
        assert!(gt(&Value::Float8(f64::NAN), &Value::Int8(i64::MAX)));
        assert!(gt(&Value::Float8(f64::NAN), &Value::Numeric("123.45".into())));
        assert!(lt(&Value::Numeric("123.45".into()), &Value::Float8(f64::NAN)));
        assert!(eq(&Value::String("NaN".into()), &Value::Float8(f64::NAN)));
        assert!(gt(&Value::Float4(f32::NAN), &Value::String("5.0".into())));

        // values_equal (IN, CASE, IS DISTINCT FROM)
        assert!(ev.values_equal(&Value::Float8(f64::NAN), &Value::Float8(f64::NAN)));
        assert!(ev.values_equal(&Value::Float4(f32::NAN), &Value::Float4(f32::NAN)));
        assert!(ev.values_equal(&Value::Float4(f32::NAN), &Value::Float8(f64::NAN)));
        assert!(ev.values_equal(&Value::Float8(-0.0), &Value::Float8(0.0)));
        assert!(!ev.values_equal(&Value::Float8(f64::NAN), &Value::Float8(5.0)));
        assert!(ev.values_equal(&Value::String("NaN".into()), &Value::Float8(f64::NAN)));
        assert!(ev.values_equal(&Value::String("NaN".into()), &Value::Float4(f32::NAN)));

        // compare_values_internal (GREATEST / LEAST)
        assert_eq!(
            ev.compare_values_internal(&Value::Float8(f64::NAN), &Value::Float8(f64::INFINITY))
                .unwrap(),
            Ordering::Greater
        );
        assert_eq!(
            ev.compare_values_internal(&Value::Float8(f64::NAN), &Value::Float8(f64::NAN))
                .unwrap(),
            Ordering::Equal
        );
        assert_eq!(
            ev.compare_values_internal(&Value::Float8(-0.0), &Value::Float8(0.0))
                .unwrap(),
            Ordering::Equal
        );
    }

    #[test]
    fn any_text_array_numeric_and_boolean_equality() {
        let schema = Arc::new(Schema::new(vec![
            Column::new("k", DataType::Numeric),
            Column::new("flag", DataType::Boolean),
        ]));
        let ev = Evaluator::new(schema);
        let tuple = Tuple::new(vec![Value::Numeric("2.5".to_string()), Value::Boolean(true)]);
        let mk_any = |col: &str, text_arr: &str| LogicalExpr::InList {
            expr: Box::new(LogicalExpr::Column {
                table: None,
                name: col.to_string(),
            }),
            list: vec![LogicalExpr::ScalarFunction {
                fun: ANY_ARRAY_MARKER_FUNCTION.to_string(),
                args: vec![LogicalExpr::Literal(Value::String(text_arr.to_string()))],
            }],
            negated: false,
        };

        assert_eq!(ev.evaluate(&mk_any("k", "{2.5}"), &tuple).ok(), Some(Value::Boolean(true)));
        assert_eq!(ev.evaluate(&mk_any("k", "{2.50}"), &tuple).ok(), Some(Value::Boolean(true)));
        assert_eq!(ev.evaluate(&mk_any("k", "{3.5,bad}"), &tuple).ok(), Some(Value::Boolean(false)));
        assert_eq!(ev.evaluate(&mk_any("flag", "{t}"), &tuple).ok(), Some(Value::Boolean(true)));
        assert_eq!(ev.evaluate(&mk_any("flag", "{f}"), &tuple).ok(), Some(Value::Boolean(false)));
    }
}
