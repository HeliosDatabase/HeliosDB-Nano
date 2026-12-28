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
    FunctionArgumentList, FunctionArguments, GroupByExpr, Ident, ObjectName, ObjectType, SelectItem,
    SetExpr, Statement, TableFactor,
};
use sqlparser::dialect::{MySqlDialect, PostgreSqlDialect};
use sqlparser::parser::Parser;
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
    let stmts = match Parser::parse_sql(&PostgreSqlDialect {}, sql) {
        Ok(s) => s,
        Err(_) => match Parser::parse_sql(&MySqlDialect {}, sql) {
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

/// Detect whether the statement carried `SQL_CALC_FOUND_ROWS` at top-level
/// before `translator::translate` stripped it.
pub(super) fn has_sql_calc_found_rows(raw_sql: &str) -> bool {
    let view = super::super::translator::code_view(raw_sql);
    super::session::view_has_top_level_word(&view, "SQL_CALC_FOUND_ROWS")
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
    let Ok(mut stmts) = Parser::parse_sql(&PostgreSqlDialect {}, sql) else {
        return Ok(PreparedSelectPlan::passthrough(sql));
    };
    let [Statement::Query(ref mut query)] = stmts.as_mut_slice() else {
        return Ok(PreparedSelectPlan::passthrough(sql));
    };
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
            // Resolve ordinals and projection aliases in GROUP BY.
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
                resolved_gb.push(g.clone());
            }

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
                // (unknown columns must still fail as 1054 / 42S22).
                let from_cols: Option<HashSet<String>> = catalog.map(|cat| {
                    let mut cols = HashSet::new();
                    for twj in &select.from {
                        let factors = std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation));
                        for f in factors {
                            if let TableFactor::Table { name, .. } = f {
                                let tkey = normalize_table_key(name, schema_prefix);
                                if let Ok(schema) = cat.get_table_schema(&tkey).or_else(|_| {
                                    let bare = name.0.last().map(|i| i.value.to_ascii_lowercase()).unwrap_or_default();
                                    cat.get_table_schema(&bare)
                                }) {
                                    for c in &schema.columns {
                                        cols.insert(c.name.to_ascii_lowercase());
                                    }
                                }
                            }
                        }
                    }
                    cols
                });
                let is_known_from_col = |col_ref: &str| -> bool {
                    let bare = col_ref.rsplit('.').next().unwrap_or(col_ref).to_ascii_lowercase();
                    from_cols
                        .as_ref()
                        .is_none_or(|set| set.is_empty() || set.contains(&bare))
                };

                let empty_aliases = HashSet::new();
                for (idx, item) in select.projection.iter().enumerate() {
                    let expr_opt = match item {
                        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
                        _ => None,
                    };
                    if let Some(e) = expr_opt {
                        if let Some(bad_col) = find_non_grouped_col(e, &resolved_gb, &empty_aliases) {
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
                }
                if let Some(ref having) = select.having {
                    if let Some(bad_col) = find_non_grouped_col(having, &resolved_gb, &empty_aliases) {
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
                }
                if let Some(ref mut ob) = query.order_by {
                    let mut ob_adds = Vec::new();
                    for (idx, ob_expr) in ob.exprs.iter_mut().enumerate() {
                        if matches!(ob_expr.expr, Expr::Value(sqlparser::ast::Value::Number(_, _))) {
                            continue;
                        }
                        if let Some(bad_col) = find_non_grouped_col(&ob_expr.expr, &resolved_gb, &select_aliases) {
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
                        if expr_contains_aggregate(&ob_expr.expr) {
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
                    wrap_non_grouped_with_any_value(having, &resolved_gb);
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
    let mut stmts = Parser::parse_sql(&PostgreSqlDialect {}, stmt).ok()?;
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
    }
}
