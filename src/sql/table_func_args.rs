//! Named and positional argument resolution for table-valued functions.

use crate::{Error, Result};
use sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, FunctionArgOperator};

/// Resolves positional and named (`=>` / `:=`) arguments for supported
/// table-valued functions, rejecting unknown, duplicate, or out-of-order names.
pub fn resolve_table_function_args<F>(
    function_name: &str,
    raw_args: &[FunctionArg],
    mut lower_expr: F,
) -> Result<Vec<crate::sql::LogicalExpr>>
where
    F: FnMut(&Expr) -> Result<crate::sql::LogicalExpr>,
{
    let has_named = raw_args.iter().any(|arg| !matches!(arg, FunctionArg::Unnamed(_)));

    // Preserve multi-argument positional `unnest` and `__hdb_json_table` when no named args are used.
    if matches!(function_name, "unnest" | "__hdb_json_table" | "json_table") && !has_named {
        let mut out = Vec::with_capacity(raw_args.len());
        for arg in raw_args {
            out.push(lower_unnamed_arg(arg, &mut lower_expr)?);
        }
        return Ok(out);
    }

    let spec = schema_for(function_name).ok_or_else(|| {
        Error::query_execution(format!(
            "Named arguments are not supported for table function '{}'",
            function_name
        ))
    })?;

    if !has_named {
        let mut out = Vec::with_capacity(raw_args.len());
        for arg in raw_args {
            out.push(lower_unnamed_arg(arg, &mut lower_expr)?);
        }
        return Ok(out);
    }

    let mut slots: Vec<Option<crate::sql::LogicalExpr>> = vec![None; spec.slots.len()];
    let mut seen_named = false;
    let mut pos_idx = 0usize;

    for arg in raw_args {
        match arg {
            FunctionArg::Unnamed(arg_expr) => {
                if seen_named {
                    return Err(Error::query_execution(format!(
                        "{function_name}(): positional argument cannot follow named argument"
                    )));
                }
                if pos_idx >= spec.slots.len() {
                    return Err(Error::query_execution(format!(
                        "{function_name}() accepts at most {} arguments",
                        spec.slots.len()
                    )));
                }
                let expr = lower_arg_expr(arg_expr, &mut lower_expr)?;
                if let Some(slot) = slots.get_mut(pos_idx) {
                    *slot = Some(expr);
                }
                pos_idx += 1;
            }
            FunctionArg::Named {
                name,
                arg: arg_expr,
                operator,
            } => {
                seen_named = true;
                validate_operator(function_name, operator)?;
                let param_name = name.value.to_ascii_lowercase();
                let idx = find_slot(function_name, spec.slots, &param_name)?;
                if slots.get(idx).is_some_and(Option::is_some) {
                    return Err(Error::query_execution(format!(
                        "{function_name}(): argument \"{param_name}\" specified more than once"
                    )));
                }
                let expr = lower_arg_expr(arg_expr, &mut lower_expr)?;
                if let Some(slot) = slots.get_mut(idx) {
                    *slot = Some(expr);
                }
            }
            FunctionArg::ExprNamed {
                name,
                arg: arg_expr,
                operator,
            } => {
                seen_named = true;
                validate_operator(function_name, operator)?;
                let param_name = match name {
                    Expr::Identifier(ident) => ident.value.to_ascii_lowercase(),
                    other => {
                        return Err(Error::query_execution(format!(
                            "{function_name}(): invalid named argument '{other}'"
                        )));
                    }
                };
                let idx = find_slot(function_name, spec.slots, &param_name)?;
                if slots.get(idx).is_some_and(Option::is_some) {
                    return Err(Error::query_execution(format!(
                        "{function_name}(): argument \"{param_name}\" specified more than once"
                    )));
                }
                let expr = lower_arg_expr(arg_expr, &mut lower_expr)?;
                if let Some(slot) = slots.get_mut(idx) {
                    *slot = Some(expr);
                }
            }
        }
    }

    for i in 0..spec.required {
        if slots.get(i).is_none_or(Option::is_none) {
            let expected = spec
                .slots
                .get(i)
                .and_then(|names| names.first().copied())
                .unwrap_or("arg");
            return Err(Error::query_execution(format!(
                "{function_name}(): missing required argument \"{expected}\""
            )));
        }
    }

    // Collect filled prefix; reject gaps in optional trailing arguments.
    let mut out = Vec::new();
    let mut saw_none = false;
    for (i, slot) in slots.into_iter().enumerate() {
        match slot {
            Some(expr) => {
                if saw_none {
                    let missing = spec
                        .slots
                        .get(i.saturating_sub(1))
                        .and_then(|names| names.first().copied())
                        .unwrap_or("arg");
                    return Err(Error::query_execution(format!(
                        "{function_name}(): missing argument \"{missing}\" before optional argument"
                    )));
                }
                out.push(expr);
            }
            None => saw_none = true,
        }
    }
    Ok(out)
}

struct TableFuncSpec {
    slots: &'static [&'static [&'static str]],
    required: usize,
}

fn schema_for(function_name: &str) -> Option<TableFuncSpec> {
    match function_name {
        "generate_series" => Some(TableFuncSpec {
            slots: &[&["start"], &["stop", "finish"], &["step"]],
            required: 2,
        }),
        "unnest" => Some(TableFuncSpec {
            slots: &[&["array", "arr"]],
            required: 1,
        }),
        "pg_listening_channels" => Some(TableFuncSpec {
            slots: &[],
            required: 0,
        }),
        "hdb_branch_diff" | "pg_compare_branches" => Some(TableFuncSpec {
            slots: &[&["source"], &["target"], &["table"]],
            required: 2,
        }),
        "hdb_branch_diff_summary" | "hdb_branch_schema_diff" | "hdb_branch_conflicts" => Some(TableFuncSpec {
            slots: &[&["source"], &["target"]],
            required: 2,
        }),
        "hdb_branch_patch" => Some(TableFuncSpec {
            slots: &[&["source"], &["target"], &["table"]],
            required: 2,
        }),
        "hdb_branch_status" => Some(TableFuncSpec {
            slots: &[&["branch"]],
            required: 0,
        }),
        "json_each" | "json_each_text" | "jsonb_each" | "jsonb_each_text" => Some(TableFuncSpec {
            slots: &[&["from_json"]],
            required: 1,
        }),
        "jsonb_path_query" => Some(TableFuncSpec {
            slots: &[&["target"], &["path"], &["vars"], &["silent"]],
            required: 2,
        }),
        "pg_input_error_info" => Some(TableFuncSpec {
            slots: &[&["str", "source", "input"], &["type_name", "type"]],
            required: 2,
        }),
        "pg_partition_tree" => Some(TableFuncSpec {
            slots: &[&["relid"]],
            required: 1,
        }),
        "pg_partition_ancestors" => Some(TableFuncSpec {
            slots: &[&["relid"]],
            required: 1,
        }),
        "hdb_hybrid_search" => Some(TableFuncSpec {
            slots: &[
                &["table", "table_name"],
                &["text_col", "text_column"],
                &["vec_col", "vector_col", "vector_column"],
                &["query"],
                &["k", "limit"],
            ],
            required: 5,
        }),
        "hdb_graph_neighbors" => Some(TableFuncSpec {
            slots: &[&["node_id", "node"], &["direction"], &["edge_kinds", "edge_type"]],
            required: 1,
        }),
        "hdb_graph_traverse" => Some(TableFuncSpec {
            slots: &[
                &["start_id", "start", "node_id"],
                &["max_depth", "max_hops", "hops", "depth"],
                &["edge_kinds", "edge_type"],
                &["direction"],
            ],
            required: 1,
        }),
        "hdb_graph_path" => Some(TableFuncSpec {
            slots: &[
                &["start_id", "src_id", "src", "source"],
                &["target_id", "dst_id", "dst", "target"],
                &["edge_kinds", "edge_type"],
                &["direction"],
            ],
            required: 2,
        }),
        "heliosdb_recommend_indexes" | "recommend_indexes" => Some(TableFuncSpec {
            slots: &[&["table_name", "table", "target"]],
            required: 0,
        }),
        _ => None,
    }
}

fn find_slot(function_name: &str, slots: &[&[&str]], param: &str) -> Result<usize> {
    slots
        .iter()
        .position(|aliases| aliases.contains(&param))
        .ok_or_else(|| {
            Error::query_execution(format!(
                "unknown parameter name \"{param}\" for function {function_name}()"
            ))
        })
}

fn validate_operator(function_name: &str, op: &FunctionArgOperator) -> Result<()> {
    match op {
        FunctionArgOperator::RightArrow | FunctionArgOperator::Assignment => Ok(()),
        other => Err(Error::query_execution(format!(
            "{function_name}(): unsupported named argument operator '{other}'"
        ))),
    }
}

fn lower_unnamed_arg<F>(arg: &FunctionArg, lower_expr: &mut F) -> Result<crate::sql::LogicalExpr>
where
    F: FnMut(&Expr) -> Result<crate::sql::LogicalExpr>,
{
    match arg {
        FunctionArg::Unnamed(arg_expr) => lower_arg_expr(arg_expr, lower_expr),
        _ => Err(Error::query_execution(
            "Named arguments are not supported in this context",
        )),
    }
}

fn lower_arg_expr<F>(arg_expr: &FunctionArgExpr, lower_expr: &mut F) -> Result<crate::sql::LogicalExpr>
where
    F: FnMut(&Expr) -> Result<crate::sql::LogicalExpr>,
{
    match arg_expr {
        FunctionArgExpr::Expr(e) => lower_expr(e),
        _ => Err(Error::query_execution(
            "Unsupported function argument type in table function",
        )),
    }
}

/// Token-aware fallback rewrite converting `<ident> := <expr>` named-argument
/// syntax inside parenthesized call lists into `<ident> => <expr>`, which
/// `sqlparser`'s PostgreSQL dialect accepts natively.
pub fn rewrite_colon_assign_named_args(sql: &str) -> Option<String> {
    if !sql.contains(":=") {
        return strip_unnest_named_prefix(sql);
    }
    let bytes = sql.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut prev_is_ident = false;
    let mut changed = false;

    while let Some(&b) = bytes.get(i) {
        match b {
            b'\'' => {
                let escapes = i >= 1
                    && matches!(bytes.get(i - 1), Some(b'e' | b'E'))
                    && (i < 2
                        || !bytes
                            .get(i - 2)
                            .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_'));
                let start = i;
                i += 1;
                while let Some(&c) = bytes.get(i) {
                    if escapes && c == b'\\' {
                        i += 2;
                    } else if c == b'\'' && bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else if c == b'\'' {
                        i += 1;
                        break;
                    } else {
                        i += 1;
                    }
                }
                out.extend_from_slice(bytes.get(start..i.min(bytes.len())).unwrap_or_default());
                prev_is_ident = false;
            }
            b'"' => {
                let start = i;
                i += 1;
                while let Some(&c) = bytes.get(i) {
                    if c == b'"' && bytes.get(i + 1) == Some(&b'"') {
                        i += 2;
                    } else if c == b'"' {
                        i += 1;
                        break;
                    } else {
                        i += 1;
                    }
                }
                out.extend_from_slice(bytes.get(start..i.min(bytes.len())).unwrap_or_default());
                prev_is_ident = true;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                let start = i;
                while let Some(&c) = bytes.get(i) {
                    i += 1;
                    if c == b'\n' {
                        break;
                    }
                }
                out.extend_from_slice(bytes.get(start..i).unwrap_or_default());
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                let start = i;
                i += 2;
                let mut comment_depth = 1usize;
                while comment_depth > 0 && i < bytes.len() {
                    if bytes.get(i) == Some(&b'/') && bytes.get(i + 1) == Some(&b'*') {
                        comment_depth += 1;
                        i += 2;
                    } else if bytes.get(i) == Some(&b'*') && bytes.get(i + 1) == Some(&b'/') {
                        comment_depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                out.extend_from_slice(bytes.get(start..i.min(bytes.len())).unwrap_or_default());
            }
            b'$' if bytes
                .get(i + 1)
                .is_some_and(|c| *c == b'$' || c.is_ascii_alphabetic() || *c == b'_') =>
            {
                let start = i;
                let mut j = i + 1;
                while bytes.get(j).is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_') {
                    j += 1;
                }
                if bytes.get(j) == Some(&b'$') {
                    let tag = bytes.get(start..=j).unwrap_or_default();
                    let mut end = j + 1;
                    while end < bytes.len() {
                        if bytes.get(end..).is_some_and(|rest| rest.starts_with(tag)) {
                            end += tag.len();
                            break;
                        }
                        end += 1;
                    }
                    out.extend_from_slice(bytes.get(start..end.min(bytes.len())).unwrap_or_default());
                    i = end.min(bytes.len());
                    prev_is_ident = false;
                    continue;
                }
                out.push(b);
                i += 1;
                prev_is_ident = false;
            }
            b'(' => {
                depth += 1;
                out.push(b);
                i += 1;
                prev_is_ident = false;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                out.push(b);
                i += 1;
                prev_is_ident = false;
            }
            b':' if depth > 0 && prev_is_ident && bytes.get(i + 1) == Some(&b'=') => {
                out.extend_from_slice(b"=>");
                i += 2;
                changed = true;
                prev_is_ident = false;
            }
            c if c.is_ascii_whitespace() => {
                out.push(c);
                i += 1;
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let start = i;
                while bytes
                    .get(i)
                    .is_some_and(|ch| ch.is_ascii_alphanumeric() || *ch == b'_' || *ch == b'$')
                {
                    i += 1;
                }
                out.extend_from_slice(bytes.get(start..i).unwrap_or_default());
                prev_is_ident = true;
            }
            other => {
                out.push(other);
                i += 1;
                prev_is_ident = false;
            }
        }
    }

    if changed {
        let mut s = String::from_utf8(out).ok()?;
        if let Some(stripped) = strip_unnest_named_prefix(&s) {
            s = stripped;
        }
        Some(s)
    } else {
        strip_unnest_named_prefix(sql)
    }
}

/// `sqlparser`'s PostgreSQL dialect intercepts `UNNEST(...)` with a dedicated
/// keyword parser that does not accept named `array => ...` / `arr => ...`
/// arguments. Strip those two valid parameter labels inside `unnest(...)` on
/// the fallback parse path while leaving unknown parameter names rejected.
fn strip_unnest_named_prefix(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    let mut changed = false;

    while let Some(&b) = bytes.get(i) {
        if matches!(b, b'\'' | b'"') {
            let quote = b;
            let start = i;
            i += 1;
            while let Some(&c) = bytes.get(i) {
                if c == quote && bytes.get(i + 1) == Some(&quote) {
                    i += 2;
                } else if c == quote {
                    i += 1;
                    break;
                } else {
                    i += 1;
                }
            }
            out.extend_from_slice(bytes.get(start..i.min(bytes.len())).unwrap_or_default());
            continue;
        }
        if (b.is_ascii_alphabetic() || b == b'_')
            && (i == 0
                || !bytes
                    .get(i - 1)
                    .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_'))
            && bytes.get(i..i + 6).is_some_and(|s| s.eq_ignore_ascii_case(b"unnest"))
            && !bytes
                .get(i + 6)
                .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_')
        {
            out.extend_from_slice(bytes.get(i..i + 6).unwrap_or_default());
            i += 6;
            while bytes.get(i).is_some_and(u8::is_ascii_whitespace) {
                if let Some(&ws) = bytes.get(i) {
                    out.push(ws);
                }
                i += 1;
            }
            if bytes.get(i) == Some(&b'(') {
                out.push(b'(');
                i += 1;
                let mut k = i;
                while bytes.get(k).is_some_and(u8::is_ascii_whitespace) {
                    k += 1;
                }
                let matched_len = if bytes.get(k..k + 5).is_some_and(|s| s.eq_ignore_ascii_case(b"array")) {
                    Some(5usize)
                } else if bytes.get(k..k + 3).is_some_and(|s| s.eq_ignore_ascii_case(b"arr")) {
                    Some(3usize)
                } else {
                    None
                };
                if let Some(plen) = matched_len {
                    let after_param = k + plen;
                    if !bytes
                        .get(after_param)
                        .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_')
                    {
                        let mut m = after_param;
                        while bytes.get(m).is_some_and(u8::is_ascii_whitespace) {
                            m += 1;
                        }
                        if bytes.get(m..m + 2).is_some_and(|op| op == b"=>" || op == b":=") {
                            m += 2;
                            while bytes.get(m).is_some_and(u8::is_ascii_whitespace) {
                                m += 1;
                            }
                            i = m;
                            changed = true;
                            continue;
                        }
                    }
                }
            }
            continue;
        }
        out.push(b);
        i += 1;
    }

    if changed {
        String::from_utf8(out).ok()
    } else {
        None
    }
}
