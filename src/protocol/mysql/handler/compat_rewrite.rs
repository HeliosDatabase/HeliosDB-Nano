//! MySQL query/DDL compatibility helpers kept local to `protocol::mysql`:
//!
//! - Declared column case registry (`SELECT *`, `SHOW COLUMNS`, `DESCRIBE`)
//! - `SQL_CALC_FOUND_ROWS` detection & count query construction
//! - `LAST_INSERT_ID(expr)` extraction
//! - `ONLY_FULL_GROUP_BY` validation (`1055`) & `ANY_VALUE(...)` rewrite
//! - `SELECT DISTINCT ... ORDER BY` non-selected column rewrite
//! - `UPDATE` changed-rows rewrite (`CLIENT_FOUND_ROWS` unset)

use parking_lot::RwLock;
use sqlparser::ast::{
    AlterTableOperation, BinaryOperator, Distinct, Expr, Function, FunctionArg, FunctionArgExpr,
    FunctionArgumentList, FunctionArguments, GroupByExpr, Ident, ObjectName, ObjectType, Select, SelectItem,
    SetExpr, Statement, TableFactor, With,
};
use sqlparser::dialect::{MySqlDialect, PostgreSqlDialect};
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::OnceLock;

/// Prefix for hidden `ORDER BY` projection columns stripped before wire send.
pub(super) const HIDDEN_ORDER_PREFIX: &str = "__hdb_ob_";

type CaseRegistry = RwLock<HashMap<(u64, String), Vec<(String, String)>>>;

static DECLARED_COLUMN_CASE: OnceLock<CaseRegistry> = OnceLock::new();

fn case_registry() -> &'static CaseRegistry {
    DECLARED_COLUMN_CASE.get_or_init(|| RwLock::new(HashMap::new()))
}

fn normalize_table_key(name: &ObjectName, schema_prefix: Option<&str>) -> String {
    let parts: Vec<String> = name.0.iter().map(|i| i.value.to_ascii_lowercase()).collect();
    if parts.len() == 1 {
        if let (Some(cs), Some(only)) = (schema_prefix, parts.first()) {
            return format!("{}.{only}", cs.to_ascii_lowercase());
        }
    }
    parts.join(".")
}

/// Record declared mixed-case column names from `CREATE TABLE`, `ALTER TABLE`,
/// or `DROP TABLE` so `SELECT *`, `SHOW COLUMNS`, `DESCRIBE`, and `SHOW CREATE TABLE`
/// preserve the original casing declared by the MySQL client.
pub(super) fn record_table_column_case_from_ddl(instance_id: u64, schema_prefix: Option<&str>, sql: &str) {
    let stmts = match crate::sql::parser::parse_sql_checked(&PostgreSqlDialect {}, sql) {
        Ok(s) => s,
        Err(e) if e.raised_sqlstate() == Some("54001") => return,
        Err(_) => match crate::sql::parser::parse_sql_checked(&MySqlDialect {}, sql) {
            Ok(s) => s,
            Err(_) => return,
        },
    };
    let mut reg = case_registry().write();
    for stmt in stmts {
        match stmt {
            Statement::CreateTable(ct) => {
                let key = normalize_table_key(&ct.name, schema_prefix);
                let cols: Vec<(String, String)> = ct
                    .columns
                    .iter()
                    .map(|c| (c.name.value.to_ascii_lowercase(), c.name.value.clone()))
                    .collect();
                reg.insert((instance_id, key), cols);
            }
            Statement::AlterTable { name, operations, .. } => {
                let key = normalize_table_key(&name, schema_prefix);
                let entry = reg.entry((instance_id, key)).or_default();
                for op in operations {
                    match op {
                        AlterTableOperation::AddColumn { column_def, .. } => {
                            let lower = column_def.name.value.to_ascii_lowercase();
                            if !entry.iter().any(|(l, _)| l == &lower) {
                                entry.push((lower, column_def.name.value));
                            }
                        }
                        AlterTableOperation::DropColumn { column_name, .. } => {
                            let lower = column_name.value.to_ascii_lowercase();
                            entry.retain(|(l, _)| l != &lower);
                        }
                        AlterTableOperation::RenameColumn {
                            old_column_name,
                            new_column_name,
                        } => {
                            let old_lower = old_column_name.value.to_ascii_lowercase();
                            let new_lower = new_column_name.value.to_ascii_lowercase();
                            if let Some(slot) = entry.iter_mut().find(|(l, _)| l == &old_lower) {
                                *slot = (new_lower, new_column_name.value);
                            } else {
                                entry.push((new_lower, new_column_name.value));
                            }
                        }
                        _ => {}
                    }
                }
            }
            Statement::Drop {
                names,
                object_type: ObjectType::Table,
                ..
            } => {
                for name in names {
                    let key = normalize_table_key(&name, schema_prefix);
                    reg.remove(&(instance_id, key));
                }
            }
            _ => {}
        }
    }
}

/// Look up the client-declared mixed-case name for `(table, col_name)` if known.
pub(super) fn declared_column_name(instance_id: u64, table: &str, col_name: &str) -> Option<String> {
    let reg = case_registry().read();
    let table_lower = table.to_ascii_lowercase();
    let col_lower = col_name.to_ascii_lowercase();
    if let Some(cols) = reg.get(&(instance_id, table_lower.clone())) {
        if let Some((_, declared)) = cols.iter().find(|(l, _)| l == &col_lower) {
            return Some(declared.clone());
        }
    }
    if let Some((_, bare)) = table_lower.rsplit_once('.') {
        if let Some(cols) = reg.get(&(instance_id, bare.to_string())) {
            if let Some((_, declared)) = cols.iter().find(|(l, _)| l == &col_lower) {
                return Some(declared.clone());
            }
        }
    }
    None
}

/// Detect whether the statement carried `SQL_CALC_FOUND_ROWS` at the outermost
/// query level (including parenthesized queries like `(SELECT SQL_CALC_FOUND_ROWS ...) UNION ALL ...`
/// and optional `WITH` CTEs, while ignoring nested scalar subqueries).
pub(super) fn has_sql_calc_found_rows(raw_sql: &str) -> bool {
    let view = super::super::translator::code_view(raw_sql);
    if super::session::view_has_top_level_word(&view, "SQL_CALC_FOUND_ROWS") {
        return true;
    }
    outermost_parenthesized_has_sql_calc_found_rows(&view)
}

fn next_view_word(s: &str) -> Option<(&str, &str)> {
    let trimmed = s.trim_start();
    let first = trimmed.chars().next()?;
    if !(first.is_ascii_alphanumeric() || first == '_') {
        return None;
    }
    let len = trimmed
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(trimmed.len());
    Some((&trimmed[..len], &trimmed[len..]))
}

fn skip_balanced_parens(s: &str) -> Option<&str> {
    let trimmed = s.trim_start();
    if !trimmed.starts_with('(') {
        return None;
    }
    let mut depth = 0usize;
    for (idx, ch) in trimmed.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(&trimmed[idx + 1..]);
                }
            }
            _ => {}
        }
    }
    None
}

fn outermost_parenthesized_has_sql_calc_found_rows(view: &str) -> bool {
    let mut rest = view.trim_start();
    if let Some((kw, after_with)) = next_view_word(rest) {
        if kw == "WITH" {
            rest = after_with.trim_start();
            if let Some((rec, after_rec)) = next_view_word(rest) {
                if rec == "RECURSIVE" {
                    rest = after_rec.trim_start();
                }
            }
            loop {
                // CTE name (word or blanked quoted ident)
                if let Some((_, after_name)) = next_view_word(rest) {
                    rest = after_name.trim_start();
                } else if rest.starts_with('"') || rest.starts_with('`') {
                    let q = rest.chars().next().unwrap_or('"');
                    if let Some(end) = rest.get(1..).and_then(|t| t.find(q)) {
                        rest = rest[end + 2..].trim_start();
                    } else {
                        return false;
                    }
                } else {
                    return false;
                }
                if rest.starts_with('(') {
                    let Some(after_cols) = skip_balanced_parens(rest) else {
                        return false;
                    };
                    rest = after_cols.trim_start();
                }
                let Some((as_kw, after_as)) = next_view_word(rest) else {
                    return false;
                };
                if as_kw != "AS" {
                    return false;
                }
                rest = after_as.trim_start();
                if let Some((m1, after_m1)) = next_view_word(rest) {
                    if m1 == "MATERIALIZED" {
                        rest = after_m1.trim_start();
                    } else if m1 == "NOT" {
                        if let Some((m2, after_m2)) = next_view_word(after_m1) {
                            if m2 == "MATERIALIZED" {
                                rest = after_m2.trim_start();
                            }
                        }
                    }
                }
                let Some(after_cte_body) = skip_balanced_parens(rest) else {
                    return false;
                };
                rest = after_cte_body.trim_start();
                if let Some(after_comma) = rest.strip_prefix(',') {
                    rest = after_comma.trim_start();
                } else {
                    break;
                }
            }
        }
    }
    rest = rest.trim_start_matches(|c: char| c.is_whitespace() || c == '(');
    let Some((first_kw, after_select)) = next_view_word(rest) else {
        return false;
    };
    if first_kw != "SELECT" {
        return false;
    }
    let Some((second_kw, _)) = next_view_word(after_select) else {
        return false;
    };
    second_kw == "SQL_CALC_FOUND_ROWS"
}

/// Match `SELECT LAST_INSERT_ID(<expr>) [[AS] alias]` with a non-empty `<expr>`.
pub(super) fn try_extract_last_insert_id_arg(sql: &str, view: &str) -> Option<(String, String)> {
    let trimmed_view = view.trim_start();
    if !trimmed_view.starts_with("SELECT") {
        return None;
    }
    let after_select_ws = trimmed_view.get("SELECT".len()..)?;
    if !after_select_ws.chars().next().is_some_and(char::is_whitespace) {
        return None;
    }
    let leading_ws = view.len() - trimmed_view.len();
    let rest_view = after_select_ws.trim_start();
    let call_offset = leading_ws + "SELECT".len() + (after_select_ws.len() - rest_view.len());
    if !rest_view.starts_with("LAST_INSERT_ID") {
        return None;
    }
    let after_name = rest_view.get("LAST_INSERT_ID".len()..)?;
    let ws_before_paren = after_name.len() - after_name.trim_start().len();
    let paren_slice = after_name.trim_start();
    if !paren_slice.starts_with('(') {
        return None;
    }
    let open_pos = call_offset + "LAST_INSERT_ID".len() + ws_before_paren;
    let mut depth = 0usize;
    let mut close_pos = None;
    for (rel, ch) in view.get(open_pos..)?.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    close_pos = Some(open_pos + rel);
                    break;
                }
            }
            _ => {}
        }
    }
    let close_pos = close_pos?;
    let inner_sql = sql.get(open_pos + 1..close_pos)?.trim();
    if inner_sql.is_empty() {
        return None;
    }
    let tail_view = view.get(close_pos + 1..)?.trim().trim_end_matches(';').trim();
    let tail_sql = sql.get(close_pos + 1..)?.trim().trim_end_matches(';').trim();
    let alias = if tail_view.is_empty() {
        format!("LAST_INSERT_ID({inner_sql})")
    } else {
        let mut vt = tail_view.split_whitespace();
        let mut st = tail_sql.split_whitespace();
        let mut v = vt.next()?;
        let a = if v == "AS" {
            v = vt.next()?;
            st.next()?;
            st.next()?
        } else {
            st.next()?
        };
        if vt.next().is_some() {
            return None;
        }
        const CLAUSES: [&str; 12] = [
            "FROM", "WHERE", "LIMIT", "UNION", "ORDER", "GROUP", "HAVING", "INTO", "FOR", "LOCK", "PROCEDURE", "WINDOW",
        ];
        let quoted = v.len() >= 2 && matches!(v.as_bytes().first(), Some(b'"' | b'`' | b'\''));
        let word = v.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$'));
        if !(quoted || word) || (word && CLAUSES.contains(&v)) {
            return None;
        }
        let clean = a.trim_matches(|c| c == '"' || c == '`' || c == '\'');
        if clean.is_empty() {
            return None;
        }
        clean.to_string()
    };
    Some((inner_sql.to_string(), alias))
}

#[derive(Debug)]
pub(super) struct PreparedSelectPlan {
    pub(super) sql: String,
    pub(super) count_sql: Option<String>,
    pub(super) distinct_dedupe_len: Option<usize>,
    pub(super) saved_limit: Option<Expr>,
    pub(super) saved_offset: Option<Expr>,
    pub(super) strip_ob_cols: usize,
    pub(super) has_wildcards: bool,
    pub(super) from_tables: Vec<String>,
}

impl PreparedSelectPlan {
    fn passthrough(sql: &str) -> Self {
        Self {
            sql: sql.to_string(),
            count_sql: None,
            distinct_dedupe_len: None,
            saved_limit: None,
            saved_offset: None,
            strip_ob_cols: 0,
            has_wildcards: false,
            from_tables: Vec::new(),
        }
    }
}

fn is_aggregate_function_name(name: &ObjectName) -> bool {
    let last = name.0.last().map(|i| i.value.to_ascii_uppercase()).unwrap_or_default();
    matches!(
        last.as_str(),
        "COUNT"
            | "SUM"
            | "AVG"
            | "MIN"
            | "MAX"
            | "ANY_VALUE"
            | "STRING_AGG"
            | "GROUP_CONCAT"
            | "ARRAY_AGG"
            | "JSON_AGG"
            | "BOOL_AND"
            | "BOOL_OR"
            | "EVERY"
    )
}

fn expr_has_outer_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Function(f) => {
            if is_aggregate_function_name(&f.name) && f.over.is_none() {
                return true;
            }
            if let FunctionArguments::List(list) = &f.args {
                for arg in &list.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))
                    | FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(inner),
                        ..
                    } = arg
                    {
                        if expr_has_outer_aggregate(inner) {
                            return true;
                        }
                    }
                }
            }
            false
        }
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => false,
        Expr::BinaryOp { left, right, .. } => {
            expr_has_outer_aggregate(left) || expr_has_outer_aggregate(right)
        }
        Expr::UnaryOp { expr: inner, .. }
        | Expr::Nested(inner)
        | Expr::Cast { expr: inner, .. }
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner) => expr_has_outer_aggregate(inner),
        Expr::IsDistinctFrom(l, r) | Expr::IsNotDistinctFrom(l, r) => {
            expr_has_outer_aggregate(l) || expr_has_outer_aggregate(r)
        }
        Expr::InList { expr: inner, list, .. } => {
            expr_has_outer_aggregate(inner) || list.iter().any(expr_has_outer_aggregate)
        }
        Expr::Between { expr: inner, low, high, .. } => {
            expr_has_outer_aggregate(inner) || expr_has_outer_aggregate(low) || expr_has_outer_aggregate(high)
        }
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            operand.as_deref().is_some_and(expr_has_outer_aggregate)
                || conditions.iter().any(expr_has_outer_aggregate)
                || results.iter().any(expr_has_outer_aggregate)
                || else_result.as_deref().is_some_and(expr_has_outer_aggregate)
        }
        Expr::Like { expr: l, pattern: r, .. } | Expr::ILike { expr: l, pattern: r, .. } => {
            expr_has_outer_aggregate(l) || expr_has_outer_aggregate(r)
        }
        Expr::Tuple(items) => items.iter().any(expr_has_outer_aggregate),
        _ => false,
    }
}

fn expr_contains_aggregate(expr: &Expr) -> bool {
    let mut found = false;
    let _ = sqlparser::ast::visit_expressions(expr, |sub| {
        if let Expr::Function(f) = sub {
            if is_aggregate_function_name(&f.name) && f.over.is_none() {
                found = true;
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    });
    found
}

fn unwrap_nested(mut expr: &Expr) -> &Expr {
    while let Expr::Nested(inner) = expr {
        expr = inner.as_ref();
    }
    expr
}

fn expr_norm_key(expr: &Expr) -> String {
    match unwrap_nested(expr) {
        Expr::Identifier(id) => id.value.to_ascii_lowercase(),
        Expr::CompoundIdentifier(parts) => parts
            .iter()
            .map(|p| p.value.to_ascii_lowercase())
            .collect::<Vec<_>>()
            .join("."),
        other => other.to_string().to_ascii_lowercase(),
    }
}

fn matches_group_key(expr: &Expr, group_keys: &[Expr]) -> bool {
    let key = expr_norm_key(expr);
    if group_keys.iter().any(|g| expr_norm_key(g) == key) {
        return true;
    }
    // If the group key is qualified (e.g. `t.a`) and expr is bare (`a`), or vice versa.
    if matches!(
        unwrap_nested(expr),
        Expr::Identifier(_) | Expr::CompoundIdentifier(_)
    ) {
        let bare = key.rsplit('.').next().unwrap_or(&key);
        return group_keys.iter().any(|g| {
            if !matches!(unwrap_nested(g), Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                return false;
            }
            let gk = expr_norm_key(g);
            let gbare = gk.rsplit('.').next().unwrap_or(&gk);
            (key.contains('.') != gk.contains('.')) && bare == gbare
        });
    }
    false
}

fn make_any_value(expr: Expr) -> Expr {
    Expr::Function(Function {
        name: ObjectName(vec![Ident::new("ANY_VALUE")]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))],
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

fn derived_col_alias(expr: &Expr) -> Ident {
    match unwrap_nested(expr) {
        Expr::Identifier(id) => id.clone(),
        Expr::CompoundIdentifier(parts) => parts
            .last()
            .cloned()
            .unwrap_or_else(|| Ident::new("column")),
        other => Ident::with_quote('"', other.to_string()),
    }
}

/// Find the first column reference inside `expr` that is NOT inside an
/// aggregate function, NOT inside a subquery, and NOT in `group_keys`.
fn find_non_grouped_col(expr: &Expr, group_keys: &[Expr], alias_names: &HashSet<String>) -> Option<String> {
    if matches_group_key(expr, group_keys) {
        return None;
    }
    match expr {
        Expr::Identifier(id) => {
            if alias_names.contains(&id.value.to_ascii_lowercase()) || matches_group_key(expr, group_keys) {
                None
            } else {
                Some(id.value.clone())
            }
        }
        Expr::CompoundIdentifier(_) => {
            if matches_group_key(expr, group_keys) {
                None
            } else {
                Some(expr.to_string())
            }
        }
        Expr::Function(f) if is_aggregate_function_name(&f.name) || f.over.is_some() => None,
        Expr::Function(f) => {
            if let FunctionArguments::List(list) = &f.args {
                for arg in &list.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))
                    | FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(inner),
                        ..
                    } = arg
                    {
                        if let Some(found) = find_non_grouped_col(inner, group_keys, alias_names) {
                            return Some(found);
                        }
                    }
                }
            }
            None
        }
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => None,
        _ => {
            if matches_group_key(expr, group_keys) {
                return None;
            }
            let mut found = None;
            let _ = sqlparser::ast::visit_expressions(expr, |sub| {
                if std::ptr::eq(sub, expr) {
                    return ControlFlow::Continue(());
                }
                if let Some(col) = find_non_grouped_col(sub, group_keys, alias_names) {
                    found = Some(col);
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            });
            found
        }
    }
}

/// Rewrite non-grouped column references inside `expr` to `ANY_VALUE(col)`.
fn wrap_non_grouped_with_any_value(expr: &mut Expr, group_keys: &[Expr]) {
    if matches_group_key(expr, group_keys) {
        return;
    }
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
            let inner = expr.clone();
            *expr = make_any_value(inner);
        }
        Expr::Function(f) if is_aggregate_function_name(&f.name) || f.over.is_some() => {}
        Expr::Function(f) => {
            if let FunctionArguments::List(list) = &mut f.args {
                for arg in &mut list.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))
                    | FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(inner),
                        ..
                    } = arg
                    {
                        wrap_non_grouped_with_any_value(inner, group_keys);
                    }
                }
            }
        }
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => {}
        Expr::BinaryOp { left, right, .. } => {
            wrap_non_grouped_with_any_value(left, group_keys);
            wrap_non_grouped_with_any_value(right, group_keys);
        }
        Expr::UnaryOp { expr: inner, .. }
        | Expr::Nested(inner)
        | Expr::Cast { expr: inner, .. }
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner) => {
            wrap_non_grouped_with_any_value(inner, group_keys);
        }
        Expr::IsDistinctFrom(l, r) | Expr::IsNotDistinctFrom(l, r) => {
            wrap_non_grouped_with_any_value(l, group_keys);
            wrap_non_grouped_with_any_value(r, group_keys);
        }
        Expr::InList { expr: inner, list, .. } => {
            wrap_non_grouped_with_any_value(inner, group_keys);
            for item in list {
                wrap_non_grouped_with_any_value(item, group_keys);
            }
        }
        Expr::Between { expr: inner, low, high, .. } => {
            wrap_non_grouped_with_any_value(inner, group_keys);
            wrap_non_grouped_with_any_value(low, group_keys);
            wrap_non_grouped_with_any_value(high, group_keys);
        }
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            if let Some(op) = operand {
                wrap_non_grouped_with_any_value(op, group_keys);
            }
            for c in conditions {
                wrap_non_grouped_with_any_value(c, group_keys);
            }
            for r in results {
                wrap_non_grouped_with_any_value(r, group_keys);
            }
            if let Some(el) = else_result {
                wrap_non_grouped_with_any_value(el, group_keys);
            }
        }
        Expr::Like { expr: l, pattern: r, .. } | Expr::ILike { expr: l, pattern: r, .. } => {
            wrap_non_grouped_with_any_value(l, group_keys);
            wrap_non_grouped_with_any_value(r, group_keys);
        }
        Expr::Tuple(items) => {
            for item in items {
                wrap_non_grouped_with_any_value(item, group_keys);
            }
        }
        _ => {}
    }
}

struct FromCol {
    name: String,
    primary_key: bool,
    not_null_unique: bool,
}

struct FromEntry {
    qualifier: Option<String>,
    match_names: Vec<String>,
    cols: Vec<FromCol>,
    pk_cols: Vec<String>,
    unique_not_null_sets: Vec<Vec<String>>,
    schema_known: bool,
    table_missing_in_catalog: bool,
}

fn make_ident(name: &str) -> Ident {
    let plain = !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !name.as_bytes().first().is_some_and(u8::is_ascii_digit);
    if plain {
        Ident::new(name)
    } else {
        Ident::with_quote('"', name)
    }
}

fn extract_query_output_cols(query: &sqlparser::ast::Query) -> Option<Vec<String>> {
    fn from_set_expr(set_expr: &SetExpr) -> Option<Vec<String>> {
        match set_expr {
            SetExpr::Select(sel) => {
                let mut cols = Vec::with_capacity(sel.projection.len());
                for item in &sel.projection {
                    match item {
                        SelectItem::ExprWithAlias { alias, .. } => cols.push(alias.value.clone()),
                        SelectItem::UnnamedExpr(Expr::Identifier(id)) => cols.push(id.value.clone()),
                        SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
                            cols.push(parts.last()?.value.clone());
                        }
                        _ => return None,
                    }
                }
                (!cols.is_empty()).then_some(cols)
            }
            SetExpr::Query(inner) => extract_query_output_cols(inner),
            SetExpr::SetOperation { left, .. } => from_set_expr(left),
            _ => None,
        }
    }
    from_set_expr(&query.body)
}

fn resolve_from_entries(
    select: &Select,
    with: Option<&With>,
    catalog: Option<&crate::storage::Catalog<'_>>,
    schema_prefix: Option<&str>,
) -> Vec<FromEntry> {
    let mut cte_cols: HashMap<String, Vec<String>> = HashMap::new();
    if let Some(w) = with {
        for cte in &w.cte_tables {
            let name = cte.alias.name.value.to_ascii_lowercase();
            let cols = if !cte.alias.columns.is_empty() {
                Some(cte.alias.columns.iter().map(|c| c.name.value.clone()).collect())
            } else {
                extract_query_output_cols(&cte.query)
            };
            if let Some(cols) = cols {
                cte_cols.insert(name, cols);
            }
        }
    }

    let mut entries = Vec::new();
    for twj in &select.from {
        let factors = std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation));
        for factor in factors {
            match factor {
                TableFactor::Table { name, alias, .. } => {
                    let bare_raw = name.0.last().map(|i| i.value.clone()).unwrap_or_default();
                    let bare_lower = bare_raw.to_ascii_lowercase();
                    let tkey = normalize_table_key(name, schema_prefix);
                    let qualifier = alias
                        .as_ref()
                        .map(|a| a.name.value.clone())
                        .or_else(|| (!bare_raw.is_empty()).then_some(bare_raw.clone()));
                    let mut match_names = Vec::new();
                    if let Some(al) = alias {
                        match_names.push(al.name.value.to_ascii_lowercase());
                    } else {
                        if !bare_lower.is_empty() {
                            match_names.push(bare_lower.clone());
                        }
                        if !tkey.is_empty() && tkey != bare_lower {
                            match_names.push(tkey.clone());
                        }
                    }

                    if name.0.len() == 1 {
                        if let Some(cols) = cte_cols.get(&bare_lower) {
                            entries.push(FromEntry {
                                qualifier,
                                match_names,
                                cols: cols
                                    .iter()
                                    .map(|c| FromCol {
                                        name: c.clone(),
                                        primary_key: false,
                                        not_null_unique: false,
                                    })
                                    .collect(),
                                pk_cols: Vec::new(),
                                unique_not_null_sets: Vec::new(),
                                schema_known: true,
                                table_missing_in_catalog: false,
                            });
                            continue;
                        }
                    }

                    if let Some(cat) = catalog {
                        let isolated_non_public = name.0.len() == 1
                            && schema_prefix.is_some_and(|sp| !sp.eq_ignore_ascii_case("public"));
                        let (resolved_key, schema_opt) = match cat.get_table_schema(&tkey) {
                            Ok(s) => (tkey.clone(), Some(s)),
                            Err(_) if !isolated_non_public => match cat.get_table_schema(&bare_lower) {
                                Ok(s) => (bare_lower.clone(), Some(s)),
                                Err(_) => (tkey.clone(), None),
                            },
                            Err(_) => (tkey.clone(), None),
                        };

                        if let Some(schema) = schema_opt {
                            let mut pk_cols = Vec::new();
                            let mut unique_not_null_sets = Vec::new();
                            let mut cols = Vec::with_capacity(schema.columns.len());
                            for c in &schema.columns {
                                let not_null_unique = !c.nullable && c.unique;
                                if c.primary_key {
                                    pk_cols.push(c.name.to_ascii_lowercase());
                                }
                                if not_null_unique {
                                    unique_not_null_sets.push(vec![c.name.to_ascii_lowercase()]);
                                }
                                cols.push(FromCol {
                                    name: c.name.clone(),
                                    primary_key: c.primary_key,
                                    not_null_unique,
                                });
                            }
                            if let Ok(constraints) = cat.load_table_constraints(&resolved_key) {
                                for uc in &constraints.unique_constraints {
                                    if uc.columns.is_empty() {
                                        continue;
                                    }
                                    let all_not_null = uc.columns.iter().all(|col_name| {
                                        schema
                                            .columns
                                            .iter()
                                            .find(|sc| sc.name.eq_ignore_ascii_case(col_name))
                                            .is_some_and(|sc| !sc.nullable)
                                    });
                                    if all_not_null {
                                        let set: Vec<String> =
                                            uc.columns.iter().map(|s| s.to_ascii_lowercase()).collect();
                                        if uc.is_primary_key && pk_cols.is_empty() {
                                            pk_cols = set.clone();
                                        }
                                        unique_not_null_sets.push(set);
                                    }
                                }
                            }
                            entries.push(FromEntry {
                                qualifier,
                                match_names,
                                cols,
                                pk_cols,
                                unique_not_null_sets,
                                schema_known: true,
                                table_missing_in_catalog: false,
                            });
                            continue;
                        }

                        // Check regular views (`view_catalog`), respecting active-schema isolation.
                        let view_opt = cat
                            .storage()
                            .view_catalog()
                            .get_view(&tkey)
                            .ok()
                            .or_else(|| {
                                if !isolated_non_public {
                                    cat.storage().view_catalog().get_view(&bare_lower).ok()
                                } else {
                                    None
                                }
                            });
                        if let Some(view_meta) = view_opt {
                            let cols = view_meta
                                .schema
                                .columns
                                .iter()
                                .map(|c| FromCol {
                                    name: c.name.clone(),
                                    primary_key: false,
                                    not_null_unique: false,
                                })
                                .collect();
                            entries.push(FromEntry {
                                qualifier,
                                match_names,
                                cols,
                                pk_cols: Vec::new(),
                                unique_not_null_sets: Vec::new(),
                                schema_known: true,
                                table_missing_in_catalog: false,
                            });
                            continue;
                        }

                        entries.push(FromEntry {
                            qualifier,
                            match_names,
                            cols: Vec::new(),
                            pk_cols: Vec::new(),
                            unique_not_null_sets: Vec::new(),
                            schema_known: false,
                            table_missing_in_catalog: true,
                        });
                    } else {
                        entries.push(FromEntry {
                            qualifier,
                            match_names,
                            cols: Vec::new(),
                            pk_cols: Vec::new(),
                            unique_not_null_sets: Vec::new(),
                            schema_known: false,
                            table_missing_in_catalog: false,
                        });
                    }
                }
                TableFactor::Derived { subquery, alias, .. } => {
                    let qualifier = alias.as_ref().map(|a| a.name.value.clone());
                    let match_names = alias
                        .as_ref()
                        .map(|a| vec![a.name.value.to_ascii_lowercase()])
                        .unwrap_or_default();
                    let col_names = alias.as_ref().and_then(|al| {
                        if !al.columns.is_empty() {
                            Some(al.columns.iter().map(|c| c.name.value.clone()).collect())
                        } else {
                            extract_query_output_cols(subquery)
                        }
                    });
                    if let Some(names) = col_names {
                        entries.push(FromEntry {
                            qualifier,
                            match_names,
                            cols: names
                                .into_iter()
                                .map(|name| FromCol {
                                    name,
                                    primary_key: false,
                                    not_null_unique: false,
                                })
                                .collect(),
                            pk_cols: Vec::new(),
                            unique_not_null_sets: Vec::new(),
                            schema_known: true,
                            table_missing_in_catalog: false,
                        });
                    } else {
                        entries.push(FromEntry {
                            qualifier,
                            match_names,
                            cols: Vec::new(),
                            pk_cols: Vec::new(),
                            unique_not_null_sets: Vec::new(),
                            schema_known: false,
                            table_missing_in_catalog: false,
                        });
                    }
                }
                _ => {
                    entries.push(FromEntry {
                        qualifier: None,
                        match_names: Vec::new(),
                        cols: Vec::new(),
                        pk_cols: Vec::new(),
                        unique_not_null_sets: Vec::new(),
                        schema_known: false,
                        table_missing_in_catalog: false,
                    });
                }
            }
        }
    }
    entries
}

fn build_select_alias_exprs(projection: &[SelectItem]) -> HashMap<String, Option<Expr>> {
    let mut map: HashMap<String, Option<Expr>> = HashMap::new();
    for item in projection {
        if let SelectItem::ExprWithAlias { expr, alias } = item {
            let key = alias.value.to_ascii_lowercase();
            match map.get(&key) {
                None => {
                    map.insert(key, Some(expr.clone()));
                }
                Some(_) => {
                    map.insert(key, None);
                }
            }
        }
    }
    // If an unaliased projection column shares a name with an `ExprWithAlias`
    // whose expression is not that same column, treat the alias as ambiguous.
    for item in projection {
        let bare = match item {
            SelectItem::UnnamedExpr(Expr::Identifier(id)) => Some(id.value.to_ascii_lowercase()),
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
                parts.last().map(|p| p.value.to_ascii_lowercase())
            }
            _ => None,
        };
        if let Some(name) = bare {
            if let Some(Some(existing)) = map.get(&name) {
                let same_col = match unwrap_nested(existing) {
                    Expr::Identifier(id) => id.value.eq_ignore_ascii_case(&name),
                    Expr::CompoundIdentifier(parts) => parts
                        .last()
                        .is_some_and(|p| p.value.eq_ignore_ascii_case(&name)),
                    _ => false,
                };
                if !same_col {
                    map.insert(name, None);
                }
            }
        }
    }
    map
}

fn is_atomic_expr(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::Value(_)
            | Expr::Function(_)
            | Expr::Nested(_)
    )
}

fn substitute_select_aliases_in_expr(expr: &mut Expr, alias_map: &HashMap<String, Option<Expr>>) {
    if alias_map.is_empty() {
        return;
    }
    match expr {
        Expr::Identifier(id) => {
            if let Some(Some(repl)) = alias_map.get(&id.value.to_ascii_lowercase()) {
                *expr = if is_atomic_expr(repl) {
                    repl.clone()
                } else {
                    Expr::Nested(Box::new(repl.clone()))
                };
            }
        }
        Expr::Function(f) if is_aggregate_function_name(&f.name) || f.over.is_some() => {}
        Expr::Function(f) => {
            if let FunctionArguments::List(list) = &mut f.args {
                for arg in &mut list.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))
                    | FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(inner),
                        ..
                    } = arg
                    {
                        substitute_select_aliases_in_expr(inner, alias_map);
                    }
                }
            }
        }
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => {}
        Expr::BinaryOp { left, right, .. } => {
            substitute_select_aliases_in_expr(left, alias_map);
            substitute_select_aliases_in_expr(right, alias_map);
        }
        Expr::UnaryOp { expr: inner, .. }
        | Expr::Nested(inner)
        | Expr::Cast { expr: inner, .. }
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner) => {
            substitute_select_aliases_in_expr(inner, alias_map);
        }
        Expr::IsDistinctFrom(l, r) | Expr::IsNotDistinctFrom(l, r) => {
            substitute_select_aliases_in_expr(l, alias_map);
            substitute_select_aliases_in_expr(r, alias_map);
        }
        Expr::InList { expr: inner, list, .. } => {
            substitute_select_aliases_in_expr(inner, alias_map);
            for item in list {
                substitute_select_aliases_in_expr(item, alias_map);
            }
        }
        Expr::Between { expr: inner, low, high, .. } => {
            substitute_select_aliases_in_expr(inner, alias_map);
            substitute_select_aliases_in_expr(low, alias_map);
            substitute_select_aliases_in_expr(high, alias_map);
        }
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            if let Some(op) = operand {
                substitute_select_aliases_in_expr(op, alias_map);
            }
            for c in conditions {
                substitute_select_aliases_in_expr(c, alias_map);
            }
            for r in results {
                substitute_select_aliases_in_expr(r, alias_map);
            }
            if let Some(el) = else_result {
                substitute_select_aliases_in_expr(el, alias_map);
            }
        }
        Expr::Like { expr: l, pattern: r, .. } | Expr::ILike { expr: l, pattern: r, .. } => {
            substitute_select_aliases_in_expr(l, alias_map);
            substitute_select_aliases_in_expr(r, alias_map);
        }
        Expr::Tuple(items) => {
            for item in items {
                substitute_select_aliases_in_expr(item, alias_map);
            }
        }
        _ => {}
    }
}

fn entry_has_gb_col(entry: &FromEntry, col_lower: &str, all_entries: &[FromEntry], group_keys: &[Expr]) -> bool {
    let bare_matches_unique = all_entries.len() == 1
        || all_entries
            .iter()
            .filter(|e| e.cols.iter().any(|c| c.name.eq_ignore_ascii_case(col_lower)))
            .count()
            == 1;
    group_keys.iter().any(|g| match unwrap_nested(g) {
        Expr::Identifier(id) => bare_matches_unique && id.value.eq_ignore_ascii_case(col_lower),
        Expr::CompoundIdentifier(parts) => {
            let [.., qualifier, col_part] = parts.as_slice() else {
                return false;
            };
            if !col_part.value.eq_ignore_ascii_case(col_lower) {
                return false;
            }
            let q = qualifier.value.to_ascii_lowercase();
            entry.match_names.iter().any(|m| m == &q)
        }
        _ => false,
    })
}

fn compute_fd_covered_entries(from_entries: &[FromEntry], group_keys: &[Expr]) -> Vec<bool> {
    if group_keys.is_empty() {
        return vec![false; from_entries.len()];
    }
    from_entries
        .iter()
        .map(|entry| {
            if !entry.schema_known {
                return false;
            }
            let pk_ok = !entry.pk_cols.is_empty()
                && entry
                    .pk_cols
                    .iter()
                    .all(|pk| entry_has_gb_col(entry, pk, from_entries, group_keys));
            if pk_ok {
                return true;
            }
            entry.unique_not_null_sets.iter().any(|uset| {
                !uset.is_empty()
                    && uset
                        .iter()
                        .all(|uc| entry_has_gb_col(entry, uc, from_entries, group_keys))
            })
        })
        .collect()
}

fn is_fd_covered_col(expr: &Expr, from_entries: &[FromEntry], fd_covered: &[bool]) -> bool {
    match unwrap_nested(expr) {
        Expr::Identifier(id) => {
            let mut matched = from_entries
                .iter()
                .enumerate()
                .filter(|(_, e)| e.schema_known && e.cols.iter().any(|c| c.name.eq_ignore_ascii_case(&id.value)));
            let Some((first_idx, _)) = matched.next() else {
                return false;
            };
            matched.next().is_none() && fd_covered.get(first_idx).copied().unwrap_or(false)
        }
        Expr::CompoundIdentifier(parts) => {
            let [.., qualifier, col_part] = parts.as_slice() else {
                return false;
            };
            let q = qualifier.value.to_ascii_lowercase();
            from_entries
                .iter()
                .enumerate()
                .find(|(_, e)| {
                    e.schema_known
                        && e.match_names.iter().any(|m| m == &q)
                        && e.cols.iter().any(|c| c.name.eq_ignore_ascii_case(&col_part.value))
                })
                .is_some_and(|(idx, _)| fd_covered.get(idx).copied().unwrap_or(false))
        }
        _ => false,
    }
}

fn find_non_grouped_col_with_fd(
    expr: &Expr,
    group_keys: &[Expr],
    alias_names: &HashSet<String>,
    from_entries: &[FromEntry],
    fd_covered: &[bool],
) -> Option<String> {
    if matches_group_key(expr, group_keys) {
        return None;
    }
    match expr {
        Expr::Identifier(id) => {
            if alias_names.contains(&id.value.to_ascii_lowercase())
                || matches_group_key(expr, group_keys)
                || is_fd_covered_col(expr, from_entries, fd_covered)
            {
                None
            } else {
                Some(id.value.clone())
            }
        }
        Expr::CompoundIdentifier(_) => {
            if matches_group_key(expr, group_keys) || is_fd_covered_col(expr, from_entries, fd_covered) {
                None
            } else {
                Some(expr.to_string())
            }
        }
        Expr::Function(f) if is_aggregate_function_name(&f.name) || f.over.is_some() => None,
        Expr::Function(f) => {
            if let FunctionArguments::List(list) = &f.args {
                for arg in &list.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))
                    | FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(inner),
                        ..
                    } = arg
                    {
                        if let Some(found) =
                            find_non_grouped_col_with_fd(inner, group_keys, alias_names, from_entries, fd_covered)
                        {
                            return Some(found);
                        }
                    }
                }
            }
            None
        }
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => None,
        _ => {
            if matches_group_key(expr, group_keys) {
                return None;
            }
            let mut found = None;
            let _ = sqlparser::ast::visit_expressions(expr, |sub| {
                if std::ptr::eq(sub, expr) {
                    return ControlFlow::Continue(());
                }
                if let Some(col) =
                    find_non_grouped_col_with_fd(sub, group_keys, alias_names, from_entries, fd_covered)
                {
                    found = Some(col);
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            });
            found
        }
    }
}

/// Rewrite column and group-key references inside `HAVING` to `ANY_VALUE(...)`
/// so Nano's `AggregateOperator` (whose output schema is `[group_N, agg_N]`)
/// can evaluate both grouped expressions (`HAVING grp = 'g1'`) and
/// non-grouped columns under `sql_mode = ''` (`HAVING sort_k + 1 > 15`).
fn wrap_having_with_any_value(expr: &mut Expr, group_keys: &[Expr]) {
    if matches_group_key(expr, group_keys) && !expr_contains_aggregate(expr) {
        let inner = expr.clone();
        *expr = make_any_value(inner);
        return;
    }
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
            let inner = expr.clone();
            *expr = make_any_value(inner);
        }
        Expr::Function(f) if is_aggregate_function_name(&f.name) || f.over.is_some() => {}
        Expr::Function(f) => {
            if let FunctionArguments::List(list) = &mut f.args {
                for arg in &mut list.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))
                    | FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(inner),
                        ..
                    } = arg
                    {
                        wrap_having_with_any_value(inner, group_keys);
                    }
                }
            }
        }
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => {}
        Expr::BinaryOp { left, right, .. } => {
            wrap_having_with_any_value(left, group_keys);
            wrap_having_with_any_value(right, group_keys);
        }
        Expr::UnaryOp { expr: inner, .. }
        | Expr::Nested(inner)
        | Expr::Cast { expr: inner, .. }
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner) => {
            wrap_having_with_any_value(inner, group_keys);
        }
        Expr::IsDistinctFrom(l, r) | Expr::IsNotDistinctFrom(l, r) => {
            wrap_having_with_any_value(l, group_keys);
            wrap_having_with_any_value(r, group_keys);
        }
        Expr::InList { expr: inner, list, .. } => {
            wrap_having_with_any_value(inner, group_keys);
            for item in list {
                wrap_having_with_any_value(item, group_keys);
            }
        }
        Expr::Between { expr: inner, low, high, .. } => {
            wrap_having_with_any_value(inner, group_keys);
            wrap_having_with_any_value(low, group_keys);
            wrap_having_with_any_value(high, group_keys);
        }
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            if let Some(op) = operand {
                wrap_having_with_any_value(op, group_keys);
            }
            for c in conditions {
                wrap_having_with_any_value(c, group_keys);
            }
            for r in results {
                wrap_having_with_any_value(r, group_keys);
            }
            if let Some(el) = else_result {
                wrap_having_with_any_value(el, group_keys);
            }
        }
        Expr::Like { expr: l, pattern: r, .. } | Expr::ILike { expr: l, pattern: r, .. } => {
            wrap_having_with_any_value(l, group_keys);
            wrap_having_with_any_value(r, group_keys);
        }
        Expr::Tuple(items) => {
            for item in items {
                wrap_having_with_any_value(item, group_keys);
            }
        }
        _ => {}
    }
}

/// Inspect and rewrite a translated SELECT statement for MySQL parity:
/// - `ONLY_FULL_GROUP_BY` validation (`1055`) or `ANY_VALUE(...)` rewrite
/// - `DISTINCT ... ORDER BY` non-selected col rewrite
/// - `SQL_CALC_FOUND_ROWS` companion `COUNT(*)` query
pub(super) fn prepare_select_for_mysql(
    sql: &str,
    only_full_group_by: bool,
    calc_found_rows: bool,
    has_session_limit: bool,
    catalog: Option<&crate::storage::Catalog<'_>>,
    schema_prefix: Option<&str>,
) -> std::result::Result<PreparedSelectPlan, (u16, &'static str, String)> {
    let mut stmts = match crate::sql::parser::parse_sql_checked(&PostgreSqlDialect {}, sql) {
        Ok(s) => s,
        Err(e) if e.raised_sqlstate() == Some("54001") => {
            return Err((1105, "HY000", e.to_string()));
        }
        Err(_) => return Ok(PreparedSelectPlan::passthrough(sql)),
    };
    let [Statement::Query(ref mut query)] = stmts.as_mut_slice() else {
        return Ok(PreparedSelectPlan::passthrough(sql));
    };
    // Unwrap redundant outer parentheses (e.g. `(SELECT ... LIMIT 2)`) when the
    // outer Query adds no LIMIT/OFFSET/ORDER BY of its own so SQL_CALC_FOUND_ROWS
    // and ONLY_FULL_GROUP_BY see the inner query's clauses.
    while query.limit.is_none()
        && query.offset.is_none()
        && query.order_by.is_none()
        && matches!(&*query.body, SetExpr::Query(_))
    {
        let outer_with = query.with.take();
        let SetExpr::Query(mut inner) = std::mem::replace(
            &mut *query.body,
            SetExpr::Values(sqlparser::ast::Values {
                explicit_row: false,
                rows: Vec::new(),
            }),
        ) else {
            break;
        };
        if inner.with.is_none() {
            inner.with = outer_with;
        }
        *query = inner;
    }
    let SetExpr::Select(ref mut select) = *query.body else {
        let count_sql = if calc_found_rows
            && matches!(
                &*query.body,
                SetExpr::SetOperation { .. } | SetExpr::Query(_) | SetExpr::Values(_)
            )
            && (query.limit.is_some() || query.offset.is_some() || has_session_limit)
        {
            let mut count_q = query.clone();
            count_q.limit = None;
            count_q.offset = None;
            Some(format!("SELECT COUNT(*) FROM ({count_q}) AS _hdb_fr"))
        } else {
            None
        };
        return Ok(PreparedSelectPlan {
            sql: sql.to_string(),
            count_sql,
            distinct_dedupe_len: None,
            saved_limit: None,
            saved_offset: None,
            strip_ob_cols: 0,
            has_wildcards: false,
            from_tables: Vec::new(),
        });
    };

    let has_wildcards = select
        .projection
        .iter()
        .any(|item| matches!(item, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)));
    let mut from_tables = Vec::new();
    if has_wildcards {
        for twj in &select.from {
            let factors = std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation));
            for f in factors {
                if let TableFactor::Table { name, .. } = f {
                    from_tables.push(normalize_table_key(name, schema_prefix));
                    if let Some(bare) = name.0.last() {
                        let b = bare.value.to_ascii_lowercase();
                        if !from_tables.contains(&b) {
                            from_tables.push(b);
                        }
                    }
                }
            }
        }
    }

    let mut strip_ob_cols = 0usize;
    let mut distinct_dedupe_len = None;
    let mut saved_limit = None;
    let mut saved_offset = None;

    // 1. GROUP BY / implicit-aggregate handling (`ONLY_FULL_GROUP_BY`)
    if let GroupByExpr::Expressions(ref gb_exprs, _) = select.group_by {
        let has_implicit_agg = gb_exprs.is_empty()
            && (select.projection.iter().any(|item| match item {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => expr_has_outer_aggregate(e),
                _ => false,
            }) || select.having.as_ref().is_some_and(expr_has_outer_aggregate)
                || query
                    .order_by
                    .as_ref()
                    .is_some_and(|ob| ob.exprs.iter().any(|o| expr_has_outer_aggregate(&o.expr))));
        if !gb_exprs.is_empty() || has_implicit_agg {
            // 1a. Resolve FROM entries (respecting active-schema isolation) and expand wildcards.
            let from_entries = resolve_from_entries(select, query.with.as_ref(), catalog, schema_prefix);
            let any_missing = from_entries.iter().any(|e| e.table_missing_in_catalog);
            let mut has_unexpanded_wildcard = false;
            if !any_missing {
                let mut expanded_proj = Vec::with_capacity(select.projection.len());
                for item in std::mem::take(&mut select.projection) {
                    match item {
                        SelectItem::Wildcard(_) => {
                            if !from_entries.is_empty()
                                && from_entries.iter().all(|e| e.schema_known && !e.cols.is_empty())
                            {
                                for entry in &from_entries {
                                    for col in &entry.cols {
                                        let expr = match &entry.qualifier {
                                            Some(q) => Expr::CompoundIdentifier(vec![
                                                make_ident(q),
                                                make_ident(&col.name),
                                            ]),
                                            None => Expr::Identifier(make_ident(&col.name)),
                                        };
                                        expanded_proj.push(SelectItem::UnnamedExpr(expr));
                                    }
                                }
                            } else {
                                has_unexpanded_wildcard = true;
                                expanded_proj.push(item);
                            }
                        }
                        SelectItem::QualifiedWildcard(ref obj, _) => {
                            let target_q = obj.0.last().map(|i| i.value.to_ascii_lowercase()).unwrap_or_default();
                            let target_full = normalize_table_key(obj, schema_prefix);
                            let matched = from_entries.iter().find(|e| {
                                e.match_names
                                    .iter()
                                    .any(|m| m == &target_q || m == &target_full)
                            });
                            if let Some(entry) = matched.filter(|e| e.schema_known && !e.cols.is_empty()) {
                                let q_ident = obj.0.last().cloned().unwrap_or_else(|| make_ident(&target_q));
                                for col in &entry.cols {
                                    expanded_proj.push(SelectItem::UnnamedExpr(Expr::CompoundIdentifier(vec![
                                        q_ident.clone(),
                                        make_ident(&col.name),
                                    ])));
                                }
                            } else {
                                has_unexpanded_wildcard = true;
                                expanded_proj.push(item);
                            }
                        }
                        other => expanded_proj.push(other),
                    }
                }
                select.projection = expanded_proj;
            }

            let is_known_from_col_strict = |col: &str| -> bool {
                let lower = col.to_ascii_lowercase();
                from_entries
                    .iter()
                    .any(|e| e.schema_known && e.cols.iter().any(|c| c.name.eq_ignore_ascii_case(&lower)))
            };

            // 1b. Resolve ordinals and aliases in GROUP BY (FROM columns win over SELECT aliases).
            let mut resolved_gb: Vec<Expr> = Vec::with_capacity(gb_exprs.len());
            for g in gb_exprs {
                if let Expr::Value(sqlparser::ast::Value::Number(n, _)) = g {
                    if let Ok(ord) = n.parse::<usize>() {
                        if ord >= 1 && ord <= select.projection.len() {
                            if let Some(item) = select.projection.get(ord - 1) {
                                match item {
                                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                                        resolved_gb.push(e.clone());
                                        continue;
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
                if let Expr::Identifier(id) = g {
                    if !is_known_from_col_strict(&id.value) {
                        if let Some(proj_expr) = select.projection.iter().find_map(|item| match item {
                            SelectItem::ExprWithAlias { expr, alias } if alias.value.eq_ignore_ascii_case(&id.value) => {
                                Some(expr.clone())
                            }
                            _ => None,
                        }) {
                            resolved_gb.push(proj_expr);
                            continue;
                        }
                    }
                }
                resolved_gb.push(g.clone());
            }

            // 1c. Substitute unambiguous SELECT projection aliases in HAVING before validation/wrapping.
            let select_alias_exprs = build_select_alias_exprs(&select.projection);
            if let Some(ref mut having) = select.having {
                substitute_select_aliases_in_expr(having, &select_alias_exprs);
            }

            // 1d. Compute functional dependency coverage (PK or NOT NULL UNIQUE).
            let fd_covered = compute_fd_covered_entries(&from_entries, &resolved_gb);

            let select_aliases: HashSet<String> = select
                .projection
                .iter()
                .filter_map(|item| match item {
                    SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.to_ascii_lowercase()),
                    SelectItem::UnnamedExpr(Expr::Identifier(id)) => Some(id.value.to_ascii_lowercase()),
                    SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
                        parts.last().map(|p| p.value.to_ascii_lowercase())
                    }
                    _ => None,
                })
                .collect();

            if only_full_group_by {
                // Verify column exists on FROM tables before blaming ONLY_FULL_GROUP_BY
                // (unknown columns must still fail as 1054 / 42S22; missing tables as 1146).
                let all_known = !from_entries.is_empty() && from_entries.iter().all(|e| e.schema_known);
                let mut known_cols = HashSet::new();
                for entry in &from_entries {
                    for c in &entry.cols {
                        known_cols.insert(c.name.to_ascii_lowercase());
                    }
                }
                let is_known_from_col = |col_ref: &str| -> bool {
                    if any_missing {
                        return false;
                    }
                    if !all_known {
                        return true;
                    }
                    let bare = col_ref.rsplit('.').next().unwrap_or(col_ref).to_ascii_lowercase();
                    known_cols.contains(&bare)
                };

                if has_unexpanded_wildcard && resolved_gb.is_empty() && !any_missing {
                    return Err((
                        1055,
                        "42000",
                        "Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column '*' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by".to_string(),
                    ));
                }

                let empty_aliases = HashSet::new();
                for (idx, item) in select.projection.iter_mut().enumerate() {
                    let expr_opt = match item {
                        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
                        _ => None,
                    };
                    if let Some(e) = expr_opt {
                        if let Some(bad_col) =
                            find_non_grouped_col_with_fd(e, &resolved_gb, &empty_aliases, &from_entries, &fd_covered)
                        {
                            if is_known_from_col(&bad_col) {
                                return Err((
                                    1055,
                                    "42000",
                                    format!(
                                        "Expression #{} of SELECT list is not in GROUP BY clause and contains nonaggregated column '{}' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by",
                                        idx + 1,
                                        bad_col
                                    ),
                                ));
                            }
                        }
                    }
                    // Wrap FD-covered non-grouped columns in ANY_VALUE(...) so Nano's AggregateOperator projects them.
                    match item {
                        SelectItem::UnnamedExpr(e) => {
                            if find_non_grouped_col(e, &resolved_gb, &empty_aliases).is_some()
                                && find_non_grouped_col_with_fd(e, &resolved_gb, &empty_aliases, &from_entries, &fd_covered)
                                    .is_none()
                            {
                                let alias = derived_col_alias(e);
                                let mut wrapped = e.clone();
                                wrap_non_grouped_with_any_value(&mut wrapped, &resolved_gb);
                                *item = SelectItem::ExprWithAlias { expr: wrapped, alias };
                            }
                        }
                        SelectItem::ExprWithAlias { expr: e, .. } => {
                            if find_non_grouped_col(e, &resolved_gb, &empty_aliases).is_some()
                                && find_non_grouped_col_with_fd(e, &resolved_gb, &empty_aliases, &from_entries, &fd_covered)
                                    .is_none()
                            {
                                wrap_non_grouped_with_any_value(e, &resolved_gb);
                            }
                        }
                        _ => {}
                    }
                }
                if let Some(ref mut having) = select.having {
                    if let Some(bad_col) =
                        find_non_grouped_col_with_fd(having, &resolved_gb, &empty_aliases, &from_entries, &fd_covered)
                    {
                        if is_known_from_col(&bad_col) {
                            return Err((
                                1055,
                                "42000",
                                format!(
                                    "Expression #1 of HAVING clause is not in GROUP BY clause and contains nonaggregated column '{}' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by",
                                    bad_col
                                ),
                            ));
                        }
                    }
                    wrap_having_with_any_value(having, &resolved_gb);
                }
                if let Some(ref mut ob) = query.order_by {
                    let mut ob_adds = Vec::new();
                    for (idx, ob_expr) in ob.exprs.iter_mut().enumerate() {
                        if matches!(ob_expr.expr, Expr::Value(sqlparser::ast::Value::Number(_, _))) {
                            continue;
                        }
                        if let Some(bad_col) = find_non_grouped_col_with_fd(
                            &ob_expr.expr,
                            &resolved_gb,
                            &select_aliases,
                            &from_entries,
                            &fd_covered,
                        ) {
                            if is_known_from_col(&bad_col) {
                                return Err((
                                    1055,
                                    "42000",
                                    format!(
                                        "Expression #{} of ORDER BY clause is not in GROUP BY clause and contains nonaggregated column '{}' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by",
                                        idx + 1,
                                        bad_col
                                    ),
                                ));
                            }
                        }
                        if expr_contains_aggregate(&ob_expr.expr)
                            || find_non_grouped_col(&ob_expr.expr, &resolved_gb, &select_aliases).is_some()
                        {
                            let mut wrapped = ob_expr.expr.clone();
                            wrap_non_grouped_with_any_value(&mut wrapped, &resolved_gb);
                            let hidden_name = format!("{HIDDEN_ORDER_PREFIX}{strip_ob_cols}");
                            strip_ob_cols += 1;
                            ob_adds.push(SelectItem::ExprWithAlias {
                                expr: wrapped,
                                alias: Ident::new(hidden_name.clone()),
                            });
                            ob_expr.expr = Expr::Identifier(Ident::new(hidden_name));
                        }
                    }
                    select.projection.extend(ob_adds);
                }
            } else {
                // `ONLY_FULL_GROUP_BY` is unset: wrap non-grouped column refs in ANY_VALUE(...)
                for item in &mut select.projection {
                    match item {
                        SelectItem::UnnamedExpr(e) => {
                            if find_non_grouped_col(e, &resolved_gb, &HashSet::new()).is_some() {
                                let alias = derived_col_alias(e);
                                let mut wrapped = e.clone();
                                wrap_non_grouped_with_any_value(&mut wrapped, &resolved_gb);
                                *item = SelectItem::ExprWithAlias { expr: wrapped, alias };
                            }
                        }
                        SelectItem::ExprWithAlias { expr: e, .. } => {
                            if find_non_grouped_col(e, &resolved_gb, &HashSet::new()).is_some() {
                                wrap_non_grouped_with_any_value(e, &resolved_gb);
                            }
                        }
                        _ => {}
                    }
                }
                if let Some(ref mut having) = select.having {
                    wrap_having_with_any_value(having, &resolved_gb);
                }
                if let Some(ref mut ob) = query.order_by {
                    let mut ob_adds = Vec::new();
                    for ob_expr in &mut ob.exprs {
                        if matches!(ob_expr.expr, Expr::Value(sqlparser::ast::Value::Number(_, _))) {
                            continue;
                        }
                        if find_non_grouped_col(&ob_expr.expr, &resolved_gb, &select_aliases).is_some()
                            || expr_contains_aggregate(&ob_expr.expr)
                        {
                            let mut wrapped = ob_expr.expr.clone();
                            wrap_non_grouped_with_any_value(&mut wrapped, &resolved_gb);
                            let hidden_name = format!("{HIDDEN_ORDER_PREFIX}{strip_ob_cols}");
                            strip_ob_cols += 1;
                            ob_adds.push(SelectItem::ExprWithAlias {
                                expr: wrapped,
                                alias: Ident::new(hidden_name.clone()),
                            });
                            ob_expr.expr = Expr::Identifier(Ident::new(hidden_name));
                        }
                    }
                    select.projection.extend(ob_adds);
                }
            }
        }
    }

    // 2. `SELECT DISTINCT ... ORDER BY` non-selected column
    if matches!(select.distinct, Some(Distinct::Distinct)) && !has_wildcards {
        if let Some(ref mut ob) = query.order_by {
            let proj_aliases: HashSet<String> = select
                .projection
                .iter()
                .filter_map(|item| match item {
                    SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.to_ascii_lowercase()),
                    SelectItem::UnnamedExpr(Expr::Identifier(id)) => Some(id.value.to_ascii_lowercase()),
                    SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
                        parts.last().map(|p| p.value.to_ascii_lowercase())
                    }
                    _ => None,
                })
                .collect();
            let proj_exprs: Vec<String> = select
                .projection
                .iter()
                .filter_map(|item| match item {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(expr_norm_key(e)),
                    _ => None,
                })
                .collect();

            let needs_distinct_rewrite = ob.exprs.iter().any(|ob_expr| {
                if matches!(ob_expr.expr, Expr::Value(sqlparser::ast::Value::Number(_, _))) {
                    return false;
                }
                let key = expr_norm_key(&ob_expr.expr);
                let in_aliases = match &ob_expr.expr {
                    Expr::Identifier(id) => proj_aliases.contains(&id.value.to_ascii_lowercase()),
                    _ => false,
                };
                let in_exprs = proj_exprs.iter().any(|pe| pe == &key);
                !in_aliases && !in_exprs
            });

            if needs_distinct_rewrite {
                let orig_proj_len = select.projection.len();
                select.distinct = None;
                let mut ob_adds = Vec::new();
                for ob_expr in &mut ob.exprs {
                    if matches!(ob_expr.expr, Expr::Value(sqlparser::ast::Value::Number(_, _))) {
                        continue;
                    }
                    let key = expr_norm_key(&ob_expr.expr);
                    let in_aliases = match &ob_expr.expr {
                        Expr::Identifier(id) => proj_aliases.contains(&id.value.to_ascii_lowercase()),
                        _ => false,
                    };
                    let in_exprs = proj_exprs.iter().any(|pe| pe == &key);
                    if !in_aliases && !in_exprs {
                        let hidden_name = format!("{HIDDEN_ORDER_PREFIX}{strip_ob_cols}");
                        strip_ob_cols += 1;
                        ob_adds.push(SelectItem::ExprWithAlias {
                            expr: ob_expr.expr.clone(),
                            alias: Ident::new(hidden_name.clone()),
                        });
                        ob_expr.expr = Expr::Identifier(Ident::new(hidden_name));
                    }
                }
                select.projection.extend(ob_adds);
                saved_limit = query.limit.take();
                saved_offset = query.offset.take().map(|o| o.value);
                distinct_dedupe_len = Some(orig_proj_len);
            }
        }
    }

    // 3. `SQL_CALC_FOUND_ROWS` companion count query (when not handled by distinct post-slice)
    let count_sql = if calc_found_rows
        && distinct_dedupe_len.is_none()
        && (query.limit.is_some() || query.offset.is_some() || has_session_limit)
    {
        let mut count_q = query.clone();
        count_q.limit = None;
        count_q.offset = None;
        Some(format!("SELECT COUNT(*) FROM ({count_q}) AS _hdb_fr"))
    } else {
        None
    };

    Ok(PreparedSelectPlan {
        sql: query.to_string(),
        count_sql,
        distinct_dedupe_len,
        saved_limit,
        saved_offset,
        strip_ob_cols,
        has_wildcards,
        from_tables,
    })
}

pub(super) enum UpdateChangedPlan {
    RewrittenSql(String),
    SnapshotByPk {
        table_name: String,
        table_alias: Option<String>,
        joins_sql: Option<String>,
        from_sql: Option<String>,
        selection: Option<Expr>,
    },
    ZeroRows,
}

/// Rewrite single-table `UPDATE` for `!CLIENT_FOUND_ROWS` so `affected_rows`
/// counts **changed** rows rather than matched rows.
pub(super) fn plan_update_changed_rows(
    stmt: &str,
    has_triggers: bool,
    schema_prefix: Option<&str>,
) -> Option<UpdateChangedPlan> {
    if !super::starts_with_icase(stmt.trim_start(), "UPDATE") {
        return None;
    }
    let mut stmts = crate::sql::parser::parse_sql_checked(&PostgreSqlDialect {}, stmt).ok()?;
    let [Statement::Update {
        ref table,
        ref assignments,
        ref from,
        ref mut selection,
        ref returning,
        ..
    }] = stmts.as_mut_slice()
    else {
        return None;
    };
    if returning.is_some() {
        return None;
    }
    if assignments.is_empty() {
        return Some(UpdateChangedPlan::ZeroRows);
    }
    let TableFactor::Table { ref name, ref alias, .. } = table.relation else {
        return None;
    };
    let table_name = normalize_table_key(name, schema_prefix);

    let mut assigned_cols = Vec::new();
    let mut has_complex = has_triggers || from.is_some() || !table.joins.is_empty();
    let mut col_pairs: Vec<(Expr, Expr)> = Vec::new();

    for a in assignments {
        let col_ident = match &a.target {
            sqlparser::ast::AssignmentTarget::ColumnName(obj) => obj.0.last().cloned()?,
            sqlparser::ast::AssignmentTarget::Tuple(_) => {
                has_complex = true;
                break;
            }
        };
        let col_lower = col_ident.value.to_ascii_lowercase();
        // Check if value references any previously assigned column (self-dependency)
        if !has_complex && !assigned_cols.is_empty() {
            let _ = sqlparser::ast::visit_expressions(&a.value, |sub| {
                match sub {
                    Expr::Identifier(id) if assigned_cols.contains(&id.value.to_ascii_lowercase()) => {
                        has_complex = true;
                        ControlFlow::Break(())
                    }
                    Expr::CompoundIdentifier(parts)
                        if parts
                            .last()
                            .is_some_and(|p| assigned_cols.contains(&p.value.to_ascii_lowercase())) =>
                    {
                        has_complex = true;
                        ControlFlow::Break(())
                    }
                    _ => ControlFlow::Continue(()),
                }
            });
        }
        assigned_cols.push(col_lower);
        let lhs = match alias {
            Some(al) => Expr::CompoundIdentifier(vec![al.name.clone(), col_ident]),
            None => Expr::Identifier(col_ident),
        };
        col_pairs.push((lhs, a.value.clone()));
    }

    if has_complex {
        let table_alias = alias.as_ref().map(|a| a.name.value.clone());
        let joins_sql = (!table.joins.is_empty()).then(|| {
            table
                .joins
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" ")
        });
        let from_sql = from.as_ref().map(ToString::to_string);
        return Some(UpdateChangedPlan::SnapshotByPk {
            table_name,
            table_alias,
            joins_sql,
            from_sql,
            selection: selection.clone(),
        });
    }

    let mut iter = col_pairs.into_iter().map(|(lhs, rhs)| {
        Expr::Nested(Box::new(Expr::IsDistinctFrom(
            Box::new(lhs),
            Box::new(Expr::Nested(Box::new(rhs))),
        )))
    });
    let first = iter.next()?;
    let distinct_pred = iter.fold(first, |acc, next| Expr::BinaryOp {
        left: Box::new(acc),
        op: BinaryOperator::Or,
        right: Box::new(next),
    });

    let new_sel = match selection.take() {
        Some(prev) => Expr::BinaryOp {
            left: Box::new(Expr::Nested(Box::new(prev))),
            op: BinaryOperator::And,
            right: Box::new(Expr::Nested(Box::new(distinct_pred))),
        },
        None => distinct_pred,
    };
    *selection = Some(new_sel);
    stmts.first().map(|s| UpdateChangedPlan::RewrittenSql(s.to_string()))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn declared_column_case_tracks_create_alter_drop() {
        let id = 999_001u64;
        record_table_column_case_from_ddl(
            id,
            None,
            "CREATE TABLE wp_case_unit (ID BIGINT, comment_ID INT, post_Title TEXT)",
        );
        assert_eq!(declared_column_name(id, "wp_case_unit", "id").as_deref(), Some("ID"));
        assert_eq!(
            declared_column_name(id, "wp_case_unit", "comment_id").as_deref(),
            Some("comment_ID")
        );

        record_table_column_case_from_ddl(id, None, "ALTER TABLE wp_case_unit ADD COLUMN extraMeta INT");
        assert_eq!(
            declared_column_name(id, "wp_case_unit", "extrameta").as_deref(),
            Some("extraMeta")
        );

        record_table_column_case_from_ddl(id, None, "DROP TABLE wp_case_unit");
        assert_eq!(declared_column_name(id, "wp_case_unit", "id"), None);
    }

    #[test]
    fn last_insert_id_arg_extraction() {
        let sql = "SELECT LAST_INSERT_ID(40 + 2) AS lid;";
        let view = super::super::super::translator::code_view(sql);
        assert_eq!(
            try_extract_last_insert_id_arg(sql, &view),
            Some(("40 + 2".to_string(), "lid".to_string()))
        );
        let bare = "SELECT LAST_INSERT_ID()";
        let bare_view = super::super::super::translator::code_view(bare);
        assert_eq!(try_extract_last_insert_id_arg(bare, &bare_view), None);
    }

    #[test]
    fn only_full_group_by_and_distinct_order_by_rewrites() {
        let sql = "SELECT grp, note FROM items GROUP BY grp ORDER BY sort_key";
        let err = prepare_select_for_mysql(sql, true, false, false, None, None).unwrap_err();
        assert_eq!(err.0, 1055);

        let plan = prepare_select_for_mysql(sql, false, false, false, None, None).unwrap();
        assert!(plan.sql.contains("ANY_VALUE(note) AS note"), "{}", plan.sql);
        assert_eq!(plan.strip_ob_cols, 1);
        assert!(plan.sql.contains("__hdb_ob_0"), "{}", plan.sql);

        let dsql = "SELECT DISTINCT grp FROM items ORDER BY sort_key LIMIT 2 OFFSET 1";
        let dplan = prepare_select_for_mysql(dsql, false, true, false, None, None).unwrap();
        assert_eq!(dplan.distinct_dedupe_len, Some(1));
        assert_eq!(dplan.strip_ob_cols, 1);
        assert!(dplan.saved_limit.is_some());
        assert!(dplan.saved_offset.is_some());

        let fn_gb = "SELECT YEAR(post_date), MONTH(post_date), COUNT(*) FROM wp_posts GROUP BY YEAR(post_date), MONTH(post_date)";
        assert!(prepare_select_for_mysql(fn_gb, true, false, false, None, None).is_ok());

        // Parenthesized SQL_CALC_FOUND_ROWS detection & LIMIT unwrapping
        assert!(has_sql_calc_found_rows("(SELECT SQL_CALC_FOUND_ROWS id FROM u_fr) UNION ALL (SELECT id FROM u_fr) LIMIT 2"));
        assert!(has_sql_calc_found_rows("(SELECT SQL_CALC_FOUND_ROWS id FROM u_fr LIMIT 2)"));
        assert!(has_sql_calc_found_rows("WITH c AS (SELECT 1) (SELECT SQL_CALC_FOUND_ROWS id FROM u_fr LIMIT 2)"));
        assert!(!has_sql_calc_found_rows("SELECT id, (SELECT SQL_CALC_FOUND_ROWS id FROM u_fr LIMIT 1) FROM u_fr LIMIT 1"));

        let paren_plan = prepare_select_for_mysql("(SELECT id FROM u_fr LIMIT 2)", false, true, false, None, None).unwrap();
        assert!(paren_plan.count_sql.as_deref().is_some_and(|c| !c.contains("LIMIT")), "{paren_plan:?}");

        // HAVING alias substitution and ANY_VALUE wrapping for grouped keys & non-grouped cols
        let h_ok = prepare_select_for_mysql(
            "SELECT grp AS g, COUNT(*) FROM items GROUP BY g HAVING g = 'g1'",
            true,
            false,
            false,
            None,
            None,
        )
        .unwrap();
        assert!(h_ok.sql.contains("ANY_VALUE(grp) = 'g1'"), "{}", h_ok.sql);

        let h_nonstrict = prepare_select_for_mysql(
            "SELECT grp, sort_k + 1 AS s1 FROM items GROUP BY grp HAVING s1 > 15",
            false,
            false,
            false,
            None,
            None,
        )
        .unwrap();
        assert!(h_nonstrict.sql.contains("ANY_VALUE(sort_k)"), "{}", h_nonstrict.sql);
    }

    #[test]
    fn update_changed_rows_rewrite_adds_is_distinct_from() {
        match plan_update_changed_rows("UPDATE items SET val = $1, name = $2 WHERE id = $3", false, None).unwrap() {
            UpdateChangedPlan::RewrittenSql(sql) => {
                assert!(sql.contains("IS DISTINCT FROM"), "{sql}");
                assert!(sql.contains("WHERE (id = $3) AND"), "{sql}");
            }
            _ => panic!("expected RewrittenSql"),
        }
        assert!(matches!(
            plan_update_changed_rows("UPDATE items SET val = $1 WHERE id = $2", true, None),
            Some(UpdateChangedPlan::SnapshotByPk { .. })
        ));

        let deep_select = format!("SELECT 1{}", " + (1)".repeat(2000));
        let err = prepare_select_for_mysql(&deep_select, false, false, false, None, None).unwrap_err();
        assert_eq!(err.0, 1105);
        assert_eq!(err.1, "HY000");

        let deep_update = format!("UPDATE items SET val = 1{}", " + (1)".repeat(2000));
        assert!(plan_update_changed_rows(&deep_update, false, None).is_none());
    }

    #[test]
    fn deep_mysql_expressions_survive_2mib_stack_with_1105_hy000() {
        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let parens_32 = format!("SELECT {}1{}", "(".repeat(32), ")".repeat(32));
                assert!(prepare_select_for_mysql(&parens_32, false, false, false, None, None).is_ok());

                for payload in [
                    format!("SELECT 1{}", " + t.on".repeat(50_000)),
                    format!("SELECT ARRAY[1]{}", "[1]".repeat(50_000)),
                    format!("SELECT 1{}", " IN (1)".repeat(50_000)),
                    format!("SELECT 'a'{}", " LIKE 'a'".repeat(50_000)),
                    format!("SELECT true{}", " IS TRUE".repeat(50_000)),
                    format!("SELECT 1{}", " XOR 1".repeat(200_000)),
                    format!("SELECT 'a'{}", " REGEXP 'a'".repeat(200_000)),
                    format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(50_000)),
                ] {
                    let err = prepare_select_for_mysql(&payload, false, false, false, None, None).unwrap_err();
                    assert_eq!(err.0, 1105);
                    assert_eq!(err.1, "HY000");
                }
            })
            .expect("spawn 2MiB mysql test thread");
        handle.join().expect("2MiB mysql thread completed without stack overflow");
    }
}
