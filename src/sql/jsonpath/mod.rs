#![forbid(unsafe_code)]
//! Pure-Rust SQL/JSON Path (RFC 9535 / SQL:2023) extension helpers.
//!
//! Complements `crate::sql::json_sql_std` with:
//! - Eager syntax validation for PostgreSQL `jsonpath` literals (`::jsonpath`, `pg_input_is_valid`)
//! - `.keyvalue()` object decomposition
//! - `like_regex "pattern" [flag "imsxq"]` filter matching (pure-Rust `regex::RegexBuilder`)
//! - SQL/JSON path arithmetic (`+`, `-`, `*`, `/`, `%`, unary `+`/`-`)

use regex::RegexBuilder;
use serde_json::Value as JsonValue;

use crate::{Error, Result};

/// Validate a SQL/JSON path literal (`jsonpath` type input).
pub fn validate_jsonpath_syntax(path: &str) -> Result<()> {
    crate::sql::json_sql_std::check_json_path_syntax(path).map_err(|e| {
        Error::sql_state("42601", format!("invalid input syntax for type jsonpath: {e}"))
    })
}

/// Apply `.keyvalue()` over current sequence items.
pub(crate) fn apply_keyvalue_step(items: &[JsonValue], strict: bool) -> Result<Vec<JsonValue>> {
    let mut out = Vec::new();
    let mut obj_id: i64 = 0;

    for item in items {
        match item {
            JsonValue::Object(map) => {
                for (k, v) in map {
                    out.push(serde_json::json!({
                        "key": k,
                        "value": v,
                        "id": obj_id,
                    }));
                }
                obj_id += 1;
            }
            JsonValue::Array(arr) if !strict => {
                for elem in arr {
                    if let JsonValue::Object(map) = elem {
                        for (k, v) in map {
                            out.push(serde_json::json!({
                                "key": k,
                                "value": v,
                                "id": obj_id,
                            }));
                        }
                        obj_id += 1;
                    }
                }
            }
            _ if strict => {
                return Err(Error::sql_state(
                    "2203A",
                    "JSON path .keyvalue() can only be called on an object in strict mode",
                ));
            }
            _ => {}
        }
    }

    Ok(out)
}

/// Compile a `like_regex` pattern and optional PostgreSQL flag string (`i`, `m`, `s`, `x`, `q`).
pub(crate) fn compile_like_regex(pattern: &str, flags: &str) -> Result<regex::Regex> {
    let mut case_insensitive = false;
    let mut multi_line = false;
    let mut dot_matches_new_line = false;
    let mut ignore_whitespace = false;
    let mut literal_quote = false;

    for ch in flags.chars() {
        match ch {
            'i' => case_insensitive = true,
            'm' => multi_line = true,
            's' => dot_matches_new_line = true,
            'x' => ignore_whitespace = true,
            'q' => literal_quote = true,
            other => {
                return Err(Error::sql_state(
                    "22023",
                    format!("invalid regular expression option flag in jsonpath: '{other}'"),
                ));
            }
        }
    }

    let effective_pat = if literal_quote {
        regex::escape(pattern)
    } else {
        pattern.to_string()
    };

    RegexBuilder::new(&effective_pat)
        .case_insensitive(case_insensitive)
        .multi_line(multi_line)
        .dot_matches_new_line(dot_matches_new_line)
        .ignore_whitespace(ignore_whitespace)
        .build()
        .map_err(|e| Error::sql_state("2201B", format!("invalid regular expression in jsonpath: {e}")))
}

/// Evaluate `like_regex` over a sequence of JSON values using SQL/JSON three-valued logic.
pub(crate) fn eval_like_regex(lseq: &[JsonValue], pattern: &str, flags: &str) -> Result<Option<bool>> {
    let re = compile_like_regex(pattern, flags)?;
    let mut saw_non_string = false;
    for val in lseq {
        if let Some(s) = val.as_str() {
            if re.is_match(s) {
                return Ok(Some(true));
            }
        } else {
            saw_non_string = true;
        }
    }
    if saw_non_string {
        Ok(None)
    } else {
        Ok(Some(false))
    }
}

/// Binary arithmetic operation in SQL/JSON path expressions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JsonPathArithOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

/// Unary arithmetic operation in SQL/JSON path expressions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JsonPathUnaryOp {
    Plus,
    Minus,
}

/// Apply unary `+` / `-` to a JSON path sequence.
pub(crate) fn eval_unary_arith(items: &[JsonValue], op: JsonPathUnaryOp) -> Result<Vec<JsonValue>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let Some(num) = item.as_number() else {
            return Err(Error::sql_state(
                "2203B",
                "JSON path unary arithmetic operand must be a number",
            ));
        };
        match op {
            JsonPathUnaryOp::Plus => out.push(JsonValue::Number(num.clone())),
            JsonPathUnaryOp::Minus => {
                if let Some(i) = num.as_i64() {
                    if let Some(neg) = i.checked_neg() {
                        out.push(serde_json::json!(neg));
                    } else {
                        out.push(serde_json::json!(-(i as f64)));
                    }
                } else if let Some(f) = num.as_f64() {
                    out.push(serde_json::json!(-f));
                } else {
                    return Err(Error::sql_state("22003", "JSON path numeric overflow"));
                }
            }
        }
    }
    Ok(out)
}

/// Apply binary `+`, `-`, `*`, `/`, `%` across JSON path sequences.
pub(crate) fn eval_binary_arith(
    left: &[JsonValue],
    right: &[JsonValue],
    op: JsonPathArithOp,
) -> Result<Vec<JsonValue>> {
    if left.is_empty() || right.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(left.len().saturating_mul(right.len()));
    for lv in left {
        let Some(ln) = lv.as_number() else {
            return Err(Error::sql_state(
                "2203B",
                "left operand of JSON path binary arithmetic must be a number",
            ));
        };
        for rv in right {
            let Some(rn) = rv.as_number() else {
                return Err(Error::sql_state(
                    "2203B",
                    "right operand of JSON path binary arithmetic must be a number",
                ));
            };
            out.push(apply_num_op(ln, rn, op)?);
        }
    }
    Ok(out)
}

fn apply_num_op(
    ln: &serde_json::Number,
    rn: &serde_json::Number,
    op: JsonPathArithOp,
) -> Result<JsonValue> {
    if let (Some(a), Some(b)) = (ln.as_i64(), rn.as_i64()) {
        match op {
            JsonPathArithOp::Add => {
                if let Some(v) = a.checked_add(b) {
                    return Ok(serde_json::json!(v));
                }
            }
            JsonPathArithOp::Sub => {
                if let Some(v) = a.checked_sub(b) {
                    return Ok(serde_json::json!(v));
                }
            }
            JsonPathArithOp::Mul => {
                if let Some(v) = a.checked_mul(b) {
                    return Ok(serde_json::json!(v));
                }
            }
            JsonPathArithOp::Div => {
                if b == 0 {
                    return Err(Error::sql_state("22012", "division by zero in JSON path"));
                }
                if a % b == 0 {
                    if let Some(v) = a.checked_div(b) {
                        return Ok(serde_json::json!(v));
                    }
                }
            }
            JsonPathArithOp::Mod => {
                if b == 0 {
                    return Err(Error::sql_state("22012", "division by zero in JSON path"));
                }
                if let Some(v) = a.checked_rem(b) {
                    return Ok(serde_json::json!(v));
                }
            }
        }
    }

    let af = ln
        .as_f64()
        .ok_or_else(|| Error::sql_state("22003", "JSON path number out of f64 range"))?;
    let bf = rn
        .as_f64()
        .ok_or_else(|| Error::sql_state("22003", "JSON path number out of f64 range"))?;

    let res = match op {
        JsonPathArithOp::Add => af + bf,
        JsonPathArithOp::Sub => af - bf,
        JsonPathArithOp::Mul => af * bf,
        JsonPathArithOp::Div => {
            if bf == 0.0 {
                return Err(Error::sql_state("22012", "division by zero in JSON path"));
            }
            af / bf
        }
        JsonPathArithOp::Mod => {
            if bf == 0.0 {
                return Err(Error::sql_state("22012", "division by zero in JSON path"));
            }
            af % bf
        }
    };
    if !res.is_finite() {
        return Err(Error::sql_state("22003", "JSON path numeric result is non-finite"));
    }
    Ok(serde_json::json!(res))
}
