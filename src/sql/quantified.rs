//! Quantified comparisons (`ANY` / `ALL` over subqueries, arrays, `LIKE` / `ILIKE`,
//! and row constructors).

use crate::sql::{BinaryOperator, Evaluator, LogicalExpr, LogicalPlan};
use crate::{Error, Result, Tuple, Value};

/// Marker wrapping the LHS of `<op> ANY/ALL(subquery)` inside `LogicalExpr::InSubquery`
/// so all subplan walkers, RLS rewriters, and correlation binders handle it uniformly.
pub(crate) const QUANTIFIED_SUBQUERY_LHS: &str = "__hdb_quantified_subquery_lhs";

/// Mode string indicating packed subquery rows (`Vec<Value>`, where row-constructor
/// targets are `Value::Array` per row).
pub(crate) const QUANTIFIED_SUBQUERY_ROWS_MODE: &str = "subquery_rows";

/// Lower `left op ANY/ALL (subquery)` (or row constructor `= ANY(subquery)`).
pub(crate) fn wrap_subquery_quantified(
    op_symbol: &str,
    all: bool,
    left: LogicalExpr,
    subquery: LogicalPlan,
) -> LogicalExpr {
    let wrapped_left = LogicalExpr::ScalarFunction {
        fun: QUANTIFIED_SUBQUERY_LHS.to_string(),
        args: vec![
            LogicalExpr::Literal(Value::String(op_symbol.to_string())),
            LogicalExpr::Literal(Value::Boolean(all)),
            left,
        ],
    };
    LogicalExpr::InSubquery {
        expr: Box::new(wrapped_left),
        subquery: Box::new(subquery),
        negated: false,
    }
}

/// If `expr` is `QUANTIFIED_SUBQUERY_LHS(op, all, real_left)`, unpack `(op, all, real_left)`.
pub(crate) fn unpack_subquery_lhs(expr: &LogicalExpr) -> Option<(&str, bool, &LogicalExpr)> {
    let LogicalExpr::ScalarFunction { fun, args } = expr else {
        return None;
    };
    if fun != QUANTIFIED_SUBQUERY_LHS {
        return None;
    }
    let [LogicalExpr::Literal(Value::String(op)), LogicalExpr::Literal(Value::Boolean(all)), real_left] =
        args.as_slice()
    else {
        return None;
    };
    Some((op.as_str(), *all, real_left))
}

/// Pack materialized subquery rows into a single `QUANTIFIED_MARKER_FUNCTION` call.
pub(crate) fn pack_materialized_subquery_quantified(
    marker_fn: &str,
    op: &str,
    all: bool,
    materialized_left: LogicalExpr,
    rows: Vec<Tuple>,
) -> LogicalExpr {
    let is_row_ctor = matches!(materialized_left, LogicalExpr::Tuple { .. });
    let packed: Vec<Value> = rows
        .into_iter()
        .map(|t| {
            if is_row_ctor || t.values.len() > 1 {
                Value::Array(t.values)
            } else {
                t.values.into_iter().next().unwrap_or(Value::Null)
            }
        })
        .collect();
    LogicalExpr::ScalarFunction {
        fun: marker_fn.to_string(),
        args: vec![
            LogicalExpr::Literal(Value::String(op.to_string())),
            LogicalExpr::Literal(Value::Boolean(all)),
            materialized_left,
            LogicalExpr::Literal(Value::String(QUANTIFIED_SUBQUERY_ROWS_MODE.to_string())),
            LogicalExpr::Literal(Value::Array(packed)),
        ],
    }
}

/// Evaluate `QUANTIFIED_MARKER_FUNCTION(op, all, left_expr, mode, rest...)`,
/// supporting both scalar LHS and `LogicalExpr::Tuple` row-constructor LHS.
pub(crate) fn evaluate_quantified_call(evaluator: &Evaluator, args: &[LogicalExpr], tuple: &Tuple) -> Result<Value> {
    let malformed = || Error::query_execution("malformed ANY/ALL marker");
    let [op_expr, all_expr, left_expr, mode_expr, rest_exprs @ ..] = args else {
        return Err(malformed());
    };
    let Value::String(op_str) = evaluator.evaluate(op_expr, tuple)? else {
        return Err(malformed());
    };
    let Value::Boolean(all) = evaluator.evaluate(all_expr, tuple)? else {
        return Err(malformed());
    };
    let Value::String(mode) = evaluator.evaluate(mode_expr, tuple)? else {
        return Err(malformed());
    };

    let op = match op_str.as_str() {
        "=" => BinaryOperator::Eq,
        "<>" => BinaryOperator::NotEq,
        "<" => BinaryOperator::Lt,
        "<=" => BinaryOperator::LtEq,
        ">" => BinaryOperator::Gt,
        ">=" => BinaryOperator::GtEq,
        "LIKE" => BinaryOperator::Like,
        "NOT LIKE" => BinaryOperator::NotLike,
        "ILIKE" => BinaryOperator::ILike,
        "NOT ILIKE" => BinaryOperator::NotILike,
        _ => return Err(malformed()),
    };

    let mut rest_vals = Vec::with_capacity(rest_exprs.len());
    for e in rest_exprs {
        rest_vals.push(evaluator.evaluate(e, tuple)?);
    }

    let owned_elements: Vec<Value>;
    let elements: &[Value] = match mode.as_str() {
        "list" => &rest_vals,
        "array" | QUANTIFIED_SUBQUERY_ROWS_MODE => match rest_vals.first() {
            Some(Value::Null) => return Ok(Value::Null),
            Some(Value::Array(values)) => values,
            Some(Value::String(text)) => {
                owned_elements = Evaluator::parse_pg_text_array(text)
                    .ok_or_else(|| Error::query_execution(format!("malformed array literal: \"{text}\"")))?;
                &owned_elements
            }
            Some(other) => {
                return Err(Error::query_execution(format!(
                    "ANY/ALL expects an array expression, got {other:?}"
                )));
            }
            None => return Err(malformed()),
        },
        _ => return Err(malformed()),
    };

    if elements.is_empty() {
        return Ok(Value::Boolean(all));
    }

    // Row-constructor LHS: `(a, b, ...) <op> ANY/ALL (elements)`
    if let LogicalExpr::Tuple { items } = left_expr {
        let mut lhs_vals = Vec::with_capacity(items.len());
        for item in items {
            lhs_vals.push(evaluator.evaluate(item, tuple)?);
        }
        return evaluate_row_quantified(evaluator, &lhs_vals, &op, all, elements);
    }

    let left = evaluator.evaluate(left_expr, tuple)?;
    if matches!(left, Value::Null) {
        return Ok(Value::Null);
    }
    let left_type = left.data_type();
    let mut saw_null = false;
    for element in elements {
        let element = match element {
            Value::String(_) if !matches!(left, Value::String(_)) => evaluator
                .cast_value(element.clone(), &left_type)
                .unwrap_or_else(|_| element.clone()),
            other => other.clone(),
        };
        match evaluator.evaluate_binary_op(&left, &op, &element)? {
            Value::Boolean(true) if !all => return Ok(Value::Boolean(true)),
            Value::Boolean(false) if all => return Ok(Value::Boolean(false)),
            Value::Boolean(_) => {}
            Value::Null => saw_null = true,
            other => {
                return Err(Error::query_execution(format!(
                    "ANY/ALL comparison did not yield a boolean: {other:?}"
                )));
            }
        }
    }
    if saw_null {
        Ok(Value::Null)
    } else {
        Ok(Value::Boolean(all))
    }
}

fn evaluate_row_quantified(
    evaluator: &Evaluator,
    lhs: &[Value],
    op: &BinaryOperator,
    all: bool,
    elements: &[Value],
) -> Result<Value> {
    let mut saw_null = false;
    for elem in elements {
        let rhs: &[Value] = match elem {
            Value::Array(vals) => vals.as_slice(),
            Value::Null => {
                saw_null = true;
                continue;
            }
            other => std::slice::from_ref(other),
        };
        if rhs.len() != lhs.len() {
            return Err(Error::query_execution(format!(
                "subquery must return {} columns, got {}",
                lhs.len(),
                rhs.len()
            )));
        }
        match compare_row_values(evaluator, lhs, op, rhs)? {
            Value::Boolean(true) if !all => return Ok(Value::Boolean(true)),
            Value::Boolean(false) if all => return Ok(Value::Boolean(false)),
            Value::Boolean(_) => {}
            Value::Null => saw_null = true,
            other => {
                return Err(Error::query_execution(format!(
                    "ANY/ALL comparison did not yield a boolean: {other:?}"
                )));
            }
        }
    }
    if saw_null {
        Ok(Value::Null)
    } else {
        Ok(Value::Boolean(all))
    }
}

/// PostgreSQL three-valued row-constructor comparison: `(a1, a2) <op> (b1, b2)`.
fn compare_row_values(evaluator: &Evaluator, lhs: &[Value], op: &BinaryOperator, rhs: &[Value]) -> Result<Value> {
    let is_eq = matches!(op, BinaryOperator::Eq);
    let is_neq = matches!(op, BinaryOperator::NotEq);
    let is_ord = matches!(
        op,
        BinaryOperator::Lt | BinaryOperator::LtEq | BinaryOperator::Gt | BinaryOperator::GtEq
    );
    if !is_eq && !is_neq && !is_ord {
        return Err(Error::query_execution(format!(
            "operator {op:?} is not supported on row constructors"
        )));
    }

    if is_eq || is_neq {
        let mut saw_null = false;
        for (l, r) in lhs.iter().zip(rhs.iter()) {
            match evaluator.evaluate_binary_op(l, &BinaryOperator::Eq, r)? {
                Value::Boolean(true) => {}
                Value::Boolean(false) => return Ok(Value::Boolean(is_neq)),
                Value::Null => saw_null = true,
                other => {
                    return Err(Error::query_execution(format!(
                        "row comparison yielded non-boolean: {other:?}"
                    )));
                }
            }
        }
        return if saw_null {
            Ok(Value::Null)
        } else {
            Ok(Value::Boolean(is_eq))
        };
    }

    // Ordering (<, <=, >, >=)
    let strict_op = match op {
        BinaryOperator::Lt | BinaryOperator::LtEq => BinaryOperator::Lt,
        _ => BinaryOperator::Gt,
    };
    let inclusive = matches!(op, BinaryOperator::LtEq | BinaryOperator::GtEq);
    for (l, r) in lhs.iter().zip(rhs.iter()) {
        match evaluator.evaluate_binary_op(l, &BinaryOperator::Eq, r)? {
            Value::Boolean(true) => continue,
            Value::Boolean(false) => {
                return evaluator.evaluate_binary_op(l, &strict_op, r);
            }
            Value::Null => return Ok(Value::Null),
            other => {
                return Err(Error::query_execution(format!(
                    "row comparison yielded non-boolean: {other:?}"
                )));
            }
        }
    }
    Ok(Value::Boolean(inclusive))
}

/// Token-aware fallback rewrite for `[NOT] [I]LIKE ALL (<rhs>)` (which sqlparser 0.53
/// does not parse into an AST node), turning `<lhs> [NOT] [I]LIKE ALL (<rhs>)`
/// into `(NOT (<lhs> [inverted-NOT] [I]LIKE ANY (<rhs>)))`.
pub(crate) fn rewrite_like_all(sql: &str) -> Option<String> {
    let tokens = tokenize_sql(sql);
    if tokens.is_empty() {
        return None;
    }
    // Find first `[NOT] (LIKE|ILIKE) ALL (`
    let mut found: Option<(usize, usize, bool, bool, usize, usize)> = None;
    for i in 0..tokens.len() {
        let Some(tok) = tokens.get(i) else { continue };
        if !tok.is_word("LIKE") && !tok.is_word("ILIKE") {
            continue;
        }
        let is_ilike = tok.is_word("ILIKE");
        let Some(next) = tokens.get(i + 1) else { continue };
        let Some(after_all) = tokens.get(i + 2) else { continue };
        if !next.is_word("ALL") || !after_all.is_punct("(") {
            continue;
        }
        let negated = i > 0 && tokens.get(i - 1).is_some_and(|t| t.is_word("NOT"));
        let op_start_idx = if negated { i - 1 } else { i };
        let Some(rhs_end_idx) = find_matching_paren(&tokens, i + 2) else {
            continue;
        };
        let lhs_start_idx = find_lhs_start(&tokens, op_start_idx)?;
        found = Some((lhs_start_idx, op_start_idx, negated, is_ilike, i + 2, rhs_end_idx));
        break;
    }

    let (lhs_start_idx, op_start_idx, negated, is_ilike, rhs_open_idx, rhs_close_idx) = found?;
    let lhs_start_byte = tokens.get(lhs_start_idx)?.start;
    let lhs_end_byte = tokens.get(op_start_idx.saturating_sub(1))?.end;
    let rhs_start_byte = tokens.get(rhs_open_idx)?.start;
    let mut rhs_end_byte = tokens.get(rhs_close_idx)?.end;

    // Optional `ESCAPE '...'` immediately after `(...)`
    let mut escape_suffix = "";
    if let (Some(esc_kw), Some(esc_lit)) = (tokens.get(rhs_close_idx + 1), tokens.get(rhs_close_idx + 2)) {
        if esc_kw.is_word("ESCAPE") {
            escape_suffix = sql.get(rhs_end_byte..esc_lit.end).unwrap_or("");
            rhs_end_byte = esc_lit.end;
        }
    }

    let lhs_sql = sql.get(lhs_start_byte..lhs_end_byte)?;
    let rhs_sql = sql.get(rhs_start_byte..tokens.get(rhs_close_idx)?.end)?;
    let inner_not = if negated { "" } else { "NOT " };
    let kw = if is_ilike { "ILIKE" } else { "LIKE" };

    let mut out = String::with_capacity(sql.len() + 24);
    out.push_str(sql.get(..lhs_start_byte)?);
    out.push_str("(NOT (");
    out.push_str(lhs_sql);
    out.push(' ');
    out.push_str(inner_not);
    out.push_str(kw);
    out.push_str(" ANY ");
    out.push_str(rhs_sql);
    out.push_str(escape_suffix);
    out.push_str("))");
    out.push_str(sql.get(rhs_end_byte..)?);

    // Handle multiple occurrences recursively if present.
    Some(rewrite_like_all(&out).unwrap_or(out))
}

#[derive(Clone, Copy)]
struct Tok<'a> {
    text: &'a str,
    start: usize,
    end: usize,
    is_word_tok: bool,
}

impl Tok<'_> {
    fn is_word(self, kw: &str) -> bool {
        self.is_word_tok && self.text.eq_ignore_ascii_case(kw)
    }
    fn is_punct(self, p: &str) -> bool {
        !self.is_word_tok && self.text == p
    }
}

fn tokenize_sql(sql: &str) -> Vec<Tok<'_>> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let Some(&b) = bytes.get(i) else { break };
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Single-quoted string
        if b == b'\'' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes.get(i) == Some(&b'\'') {
                    i += 1;
                    if bytes.get(i) == Some(&b'\'') {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            if let Some(text) = sql.get(start..i) {
                out.push(Tok {
                    text,
                    start,
                    end: i,
                    is_word_tok: false,
                });
            }
            continue;
        }
        // Double-quoted identifier
        if b == b'"' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes.get(i) == Some(&b'"') {
                    i += 1;
                    if bytes.get(i) == Some(&b'"') {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            if let Some(text) = sql.get(start..i) {
                out.push(Tok {
                    text,
                    start,
                    end: i,
                    is_word_tok: false,
                });
            }
            continue;
        }
        if b.is_ascii_alphanumeric() || b == b'_' || b == b'$' {
            let start = i;
            i += 1;
            while bytes
                .get(i)
                .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_' || *c == b'$')
            {
                i += 1;
            }
            if let Some(text) = sql.get(start..i) {
                out.push(Tok {
                    text,
                    start,
                    end: i,
                    is_word_tok: true,
                });
            }
            continue;
        }
        // Two-char punctuation
        let two = sql.get(i..i + 2);
        if matches!(two, Some("::" | "<>" | "!=" | "<=" | ">=" | "||" | "=>")) {
            if let Some(text) = two {
                out.push(Tok {
                    text,
                    start: i,
                    end: i + 2,
                    is_word_tok: false,
                });
            }
            i += 2;
            continue;
        }
        let ch_len = sql.get(i..).and_then(|s| s.chars().next()).map_or(1, char::len_utf8);
        if let Some(text) = sql.get(i..i + ch_len) {
            out.push(Tok {
                text,
                start: i,
                end: i + ch_len,
                is_word_tok: false,
            });
        }
        i += ch_len;
    }
    out
}

fn find_matching_paren(tokens: &[Tok<'_>], open_idx: usize) -> Option<usize> {
    let mut depth = 0i32;
    for (idx, tok) in tokens.iter().enumerate().skip(open_idx) {
        if tok.is_punct("(") {
            depth += 1;
        } else if tok.is_punct(")") {
            depth -= 1;
            if depth == 0 {
                return Some(idx);
            }
        }
    }
    None
}

fn find_lhs_start(tokens: &[Tok<'_>], op_start_idx: usize) -> Option<usize> {
    if op_start_idx == 0 {
        return None;
    }
    let mut paren = 0i32;
    let mut bracket = 0i32;
    let mut j = op_start_idx;
    while j > 0 {
        j -= 1;
        let tok = tokens.get(j)?;
        if tok.is_punct(")") {
            paren += 1;
            continue;
        }
        if tok.is_punct("(") {
            if paren == 0 {
                return Some(j + 1);
            }
            paren -= 1;
            continue;
        }
        if tok.is_punct("]") {
            bracket += 1;
            continue;
        }
        if tok.is_punct("[") {
            if bracket == 0 {
                return Some(j + 1);
            }
            bracket -= 1;
            continue;
        }
        if paren > 0 || bracket > 0 {
            continue;
        }
        if matches!(tok.text, "," | ";" | "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=") {
            return Some(j + 1);
        }
        if tok.is_word_tok
            && matches!(
                tok.text.to_ascii_uppercase().as_str(),
                "WHERE"
                    | "AND"
                    | "OR"
                    | "NOT"
                    | "ON"
                    | "HAVING"
                    | "WHEN"
                    | "THEN"
                    | "ELSE"
                    | "CASE"
                    | "SELECT"
                    | "SET"
                    | "RETURNING"
            )
        {
            return Some(j + 1);
        }
    }
    Some(0)
}
