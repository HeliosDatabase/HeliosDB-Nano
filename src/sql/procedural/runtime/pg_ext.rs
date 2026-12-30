//! PL/pgSQL the PostgreSQL way: variables written as bare names and bound as
//! parameters, `FOUND` and the row count, records, `RAISE`, and `EXCEPTION`
//! blocks.
//!
//! Bare names. Before a statement or an expression of a routine goes to the
//! engine, every identifier in an expression position that names a variable
//! in scope is replaced by a parameter (`$1`, `$2`, …) and the variable's
//! value is bound to it. The value never becomes part of the statement text.
//! A name that is both a variable and a column of a table the statement reads
//! is ambiguous (SQLSTATE 42702), as in PostgreSQL — except in a statement
//! that also uses the older `$name` spelling, where a bare name stays the
//! column it always was. `label.name` and `routine.name` always mean the
//! variable, `record.field` the field of a record variable.

use super::{ExecutionContext, ProceduralExecutor, Variable};
use crate::sql::procedural::ast::{ExceptionCondition, ExceptionHandler, PlExpr, RaiseLevel};
use crate::sql::procedural::conditions::{condition_sqlstate, sqlstate_matches};
use crate::sql::procedural::host_channel;
use crate::sql::sql_scan::{self, TokKind};
use crate::{Error, Result, Value};
use sqlparser::ast::{self, Expr};
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

/// The prefix of the savepoints an `EXCEPTION` block works under. The engine
/// running a routine's statements answers these three statement texts itself.
pub const BLOCK_SAVEPOINT_PREFIX: &str = "__hdb_plpgsql_block_";

/// What a statement run through the host did.
pub(super) struct SqlOutcome {
    pub rows: Vec<Vec<Value>>,
    /// The names of the returned columns, when the host reported them.
    pub columns: Vec<String>,
    pub row_count: u64,
}

/// A row held by a record variable.
#[derive(Debug, Clone)]
pub(super) struct Record {
    columns: Vec<String>,
    values: Vec<Value>,
}

/// Optional object-diagnostic fields carried across `RAISE ... USING` into
/// `GET STACKED DIAGNOSTICS`.
#[derive(Debug, Clone, Default)]
pub(super) struct RaisedExtra {
    column: Option<String>,
    constraint: Option<String>,
    datatype: Option<String>,
    table: Option<String>,
    schema: Option<String>,
}

/// The error an `EXCEPTION` handler is handling.
#[derive(Debug, Clone)]
pub(super) struct Caught {
    sqlstate: String,
    message: String,
    detail: Option<String>,
    hint: Option<String>,
    extra: RaisedExtra,
}

/// The state this module keeps in an [`ExecutionContext`].
#[derive(Default)]
pub struct PgState {
    /// The routine's name, for `routine.variable`.
    pub routine_name: Option<String>,
    labels: Vec<String>,
    row_count: u64,
    /// Statements that may have changed data, counted.
    writes: u64,
    records: HashMap<String, Record>,
    rowtype_columns: HashMap<String, Vec<String>>,
    handling: Vec<Caught>,
    last_raised_extra: Option<RaisedExtra>,
    table_columns: HashMap<String, Vec<String>>,
    savepoints: u64,
    /// Active MySQL `(continue_handlers, not_found_watched)` frames, innermost last.
    continue_frames: Vec<(Vec<ExceptionHandler>, bool)>,
    /// The routine's cursor variables.
    pub(super) cursors: super::cursor_vars::CursorVars,
    /// Last SQL statement text sent to host (for `GET STACKED DIAGNOSTICS`).
    pub(super) last_sql: Option<String>,
    /// Composite array variables/parameters: declared name -> element composite type name.
    pub(super) composite_array_types: HashMap<String, String>,
    /// Declared rowtype/composite variable type names: declared name -> type/table name.
    rowtype_type_names: HashMap<String, String>,
}

fn unsupported(message: impl Into<String>) -> Error {
    Error::sql_state("0A000", message)
}

/// A value as `RAISE` and string contexts show it.
fn value_text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => "<NULL>".to_string(),
        other => other.to_string(),
    }
}

/// The SQLSTATE an error reaches a client with.
pub(super) fn sqlstate_of(error: &Error) -> String {
    crate::protocol::postgres::handler::sqlstate_for_error(error).to_string()
}

/// The declared spelling of the variable an unquoted `name` means.
pub(super) fn declared_name(ctx: &ExecutionContext<'_>, name: &str) -> Option<String> {
    ctx.scope.find(name, false).map(|(declared, _)| declared.to_string())
}

/// `FOUND` exists from the start of a routine and is false until a statement sets it.
pub(super) fn begin_routine(ctx: &mut ExecutionContext<'_>) {
    if ctx.scope.find("found", true).is_none() {
        let _ = ctx.scope.declare(
            "found".to_string(),
            Variable {
                value: Value::Boolean(false),
                data_type: Some(crate::DataType::Boolean),
                is_constant: false,
                not_null: false,
            },
        );
    }
    if let Some((ev, tag)) = crate::event_triggers::current_event_context() {
        for (name, val) in [("tg_event", ev), ("tg_tag", tag)] {
            if ctx.scope.find(name, true).is_none() {
                let _ = ctx.scope.declare(
                    name.to_string(),
                    Variable {
                        value: Value::String(val),
                        data_type: Some(crate::DataType::Text),
                        is_constant: false,
                        not_null: false,
                    },
                );
            }
        }
    }
}

pub(super) fn set_found(ctx: &mut ExecutionContext<'_>, found: bool) {
    if let Some(name) = declared_name(ctx, "found") {
        let _ = ctx.scope.set(&name, Value::Boolean(found));
    }
}

pub(super) fn set_row_count(ctx: &mut ExecutionContext<'_>, count: u64) {
    ctx.pg.row_count = count;
}

pub(super) fn row_count(ctx: &ExecutionContext<'_>) -> Value {
    Value::Int8(i64::try_from(ctx.pg.row_count).unwrap_or(i64::MAX))
}

pub(super) fn enter_label(ctx: &mut ExecutionContext<'_>, label: Option<&str>) -> bool {
    match label {
        Some(label) => {
            ctx.pg.labels.push(label.to_ascii_lowercase());
            true
        }
        None => false,
    }
}

pub(super) fn leave_label(ctx: &mut ExecutionContext<'_>, entered: bool) {
    if entered {
        ctx.pg.labels.pop();
    }
}

/// Clear any dynamic or rowtype record state when a non-rowtype variable is declared.
pub(super) fn clear_declared_record(ctx: &mut ExecutionContext<'_>, name: &str) {
    ctx.pg.rowtype_columns.remove(name);
    ctx.pg.rowtype_type_names.remove(name);
    ctx.pg.composite_array_types.remove(name);
    ctx.pg.records.remove(name);
}

/// A variable was given a plain/NULL value: dynamic `RECORD` variables drop their row,
/// whereas declared `%ROWTYPE` / composite variables retain their fixed column order
/// with every field reset to `NULL` (PostgreSQL semantics for `r := NULL;`).
pub(super) fn forget_record(ctx: &mut ExecutionContext<'_>, name: &str) {
    if let Some(cols) = ctx.pg.rowtype_columns.get(name).cloned() {
        let values = vec![Value::Null; cols.len()];
        ctx.pg
            .records
            .insert(name.to_string(), Record { columns: cols, values });
    } else {
        ctx.pg.records.remove(name);
    }
}

/// Pre-populate a `table%ROWTYPE` (or composite type) variable with `table`'s columns initialized to NULL.
pub(super) fn init_rowtype(ctx: &mut ExecutionContext<'_>, name: &str, table: &str) {
    let cols = table_columns(ctx, table);
    if !cols.is_empty() {
        let values = vec![Value::Null; cols.len()];
        ctx.pg.rowtype_columns.insert(name.to_string(), cols.clone());
        ctx.pg.rowtype_type_names.insert(name.to_string(), table.to_string());
        ctx.pg
            .records
            .insert(name.to_string(), Record { columns: cols, values });
    }
}

pub(super) fn init_composite_array(ctx: &mut ExecutionContext<'_>, name: &str, elem_type: &str) {
    ctx.pg
        .composite_array_types
        .insert(name.to_string(), elem_type.to_string());
}

pub(super) fn assign_rowtype_or_forget(ctx: &mut ExecutionContext<'_>, declared: &str, value: &Value) {
    let Some(cols) = ctx.pg.rowtype_columns.get(declared).cloned() else {
        ctx.pg.records.remove(declared);
        return;
    };
    let raw = match value {
        Value::Null => {
            let values = vec![Value::Null; cols.len()];
            ctx.pg
                .records
                .insert(declared.to_string(), Record { columns: cols, values });
            return;
        }
        Value::String(s) => s.as_str(),
        _ => {
            forget_record(ctx, declared);
            return;
        }
    };
    let mut values = crate::sql::functions::parse_composite_row(raw, cols.len());
    if let Some(type_name) = ctx.pg.rowtype_type_names.get(declared) {
        if let Some(engine) = crate::sql::sequences::current_engine() {
            if let Some(typed_cols) =
                crate::sql::procedural::srf::resolve_composite_or_relation_columns(&engine, type_name)
            {
                for (slot, (_, dt)) in values.iter_mut().zip(typed_cols.iter()) {
                    if !matches!(slot, Value::Null) && *dt != crate::DataType::Text {
                        if let Ok(casted) = ctx.evaluator.cast_value(slot.clone(), dt) {
                            *slot = casted;
                        }
                    }
                }
            }
        }
    }
    ctx.pg
        .records
        .insert(declared.to_string(), Record { columns: cols, values });
}

/// Look up the declared SQL `DataType` of `table.column` for `%TYPE` declarations.
pub(super) fn resolve_copied_type(
    ctx: &mut ExecutionContext<'_>,
    table: &str,
    column: &str,
) -> Option<crate::DataType> {
    if !table.is_empty() {
        if let Some(engine) = crate::sql::sequences::current_engine() {
            if let Some(cols) = crate::sql::procedural::srf::resolve_composite_or_relation_columns(&engine, table) {
                if let Some((_, dt)) = cols.into_iter().find(|(n, _)| n.eq_ignore_ascii_case(column)) {
                    return Some(dt);
                }
            }
        }
    }
    let bare = table.rsplit('.').next().unwrap_or(table);
    let sql = format!(
        "SELECT data_type FROM information_schema.columns WHERE table_name = '{}' AND column_name = '{}'",
        bare.to_lowercase().replace('\'', "''"),
        column.to_lowercase().replace('\'', "''"),
    );
    host_channel::clear();
    let rows = (ctx.sql_executor)(&sql).unwrap_or_default();
    host_channel::clear();
    let dt_str = rows.into_iter().next().and_then(|r| match r.into_iter().next() {
        Some(Value::String(s)) => Some(s),
        _ => None,
    })?;
    crate::sql::Planner::parse_data_type_string(&dt_str).ok()
}

/// True when any `RECORD` or `%ROWTYPE` variable currently holds a row.
pub(super) fn has_records(ctx: &ExecutionContext<'_>) -> bool {
    !ctx.pg.records.is_empty()
}

/// True when `declared` holds a multi-column `RECORD` or `%ROWTYPE` row.
pub(super) fn is_record(ctx: &ExecutionContext<'_>, declared: &str) -> bool {
    ctx.pg.records.contains_key(declared)
}

/// Return the field values of a record variable, if `name` holds a record.
pub(super) fn record_values(ctx: &ExecutionContext<'_>, name: &str) -> Option<Vec<Value>> {
    let (declared, _) = ctx.scope.find(name, false)?;
    ctx.pg.records.get(declared).map(|r| r.values.clone())
}

/// Assign `value` to `rec_name.field_name` on a `RECORD` or `%ROWTYPE` variable.
pub(super) fn set_record_field(
    ctx: &mut ExecutionContext<'_>,
    rec_name: &str,
    field_name: &str,
    value: Value,
) -> Result<()> {
    let declared = declared_name(ctx, rec_name)
        .ok_or_else(|| Error::sql_state("42703", format!("record variable \"{rec_name}\" is not declared")))?;
    let is_untyped = ctx
        .scope
        .find(&declared, true)
        .is_some_and(|(_, var)| var.data_type.is_none());
    if !is_untyped && !ctx.pg.records.contains_key(&declared) {
        return Err(Error::sql_state(
            "42809",
            format!("\"{rec_name}\" is not a composite or record variable"),
        ));
    }
    let rec = ctx.pg.records.entry(declared.clone()).or_insert_with(|| Record {
        columns: Vec::new(),
        values: Vec::new(),
    });
    let idx = match rec.columns.iter().position(|c| c.eq_ignore_ascii_case(field_name)) {
        Some(i) => {
            if let Some(slot) = rec.values.get_mut(i) {
                *slot = value.clone();
            }
            i
        }
        None => {
            if ctx.pg.rowtype_columns.contains_key(&declared) {
                return Err(Error::sql_state(
                    "42703",
                    format!("record \"{rec_name}\" has no field \"{field_name}\""),
                ));
            }
            rec.columns.push(field_name.to_lowercase());
            rec.values.push(value.clone());
            rec.values.len().saturating_sub(1)
        }
    };
    if idx == 0 {
        ctx.scope.set(&declared, value)?;
    }
    Ok(())
}

/// Push active MySQL `CONTINUE HANDLER` / `NOT FOUND` rules for a block.
pub(super) fn enter_continue_frame(
    ctx: &mut ExecutionContext<'_>,
    handlers: &[ExceptionHandler],
    not_found_watched: bool,
) -> bool {
    if handlers.is_empty() && !not_found_watched {
        return false;
    }
    ctx.pg.continue_frames.push((handlers.to_vec(), not_found_watched));
    true
}

/// Pop active MySQL `CONTINUE HANDLER` / `NOT FOUND` rules on block exit.
pub(super) fn leave_continue_frame(ctx: &mut ExecutionContext<'_>, entered: bool) {
    if entered {
        ctx.pg.continue_frames.pop();
    }
}

/// Check if an active MySQL handler watches `NOT FOUND` (`02000`), running a matching
/// `CONTINUE HANDLER` inline or raising `02000` for an enclosing `EXIT HANDLER`.
pub(super) fn notify_not_found(ctx: &mut ExecutionContext<'_>) -> Result<()> {
    let watched = ctx.pg.continue_frames.iter().any(|(_, nf)| *nf);
    if !watched {
        return Ok(());
    }
    let nf_err = Error::sql_state("02000", "No data - zero rows fetched, selected, or processed");
    if let Some(body) = find_continue_handler_body(ctx, &nf_err) {
        return ProceduralExecutor::execute_statements(&body, ctx);
    }
    Err(nf_err)
}

/// True when any active MySQL `CONTINUE HANDLER` watches SQL errors (other than `NOT FOUND` alone).
pub(super) fn has_error_continue_handlers(ctx: &ExecutionContext<'_>) -> bool {
    ctx.pg.continue_frames.iter().any(|(handlers, _)| {
        handlers.iter().any(|h| {
            h.conditions.iter().any(|c| match c {
                ExceptionCondition::Named(n) => !n.eq_ignore_ascii_case("not_found"),
                ExceptionCondition::SqlState(s) => !s.eq_ignore_ascii_case("02000"),
                ExceptionCondition::Others => true,
            })
        })
    })
}

/// Find the innermost active `CONTINUE HANDLER` body matching `error`.
pub(super) fn find_continue_handler_body(
    ctx: &ExecutionContext<'_>,
    error: &Error,
) -> Option<Vec<crate::sql::procedural::ProceduralStatement>> {
    for (handlers, _) in ctx.pg.continue_frames.iter().rev() {
        if let Some(h) = matching_handler_with_not_found(handlers, error) {
            return Some(h.body.clone());
        }
    }
    None
}

/// Hand one statement text to the host with `params` bound to its `$n`.
pub(super) fn run_host(ctx: &mut ExecutionContext<'_>, sql: &str, params: Vec<Value>) -> Result<SqlOutcome> {
    host_channel::clear();
    let bound = !params.is_empty();
    if bound {
        host_channel::offer_params(params);
    }
    ctx.pg.last_sql = Some(sql.to_string());
    let result = (ctx.sql_executor)(sql);
    let untaken = host_channel::params_pending();
    let report = host_channel::take_report();
    let call_outs = host_channel::take_call_outs();
    host_channel::clear();
    let rows = result?;
    if !call_outs.is_empty() {
        apply_call_out_writebacks(ctx, sql, &call_outs)?;
    }
    if bound && untaken {
        return Err(unsupported(
            "this execution path cannot bind a routine's variables to its statements; \
             write them with the `$` sigil here",
        ));
    }
    let (row_count, columns) = match report {
        Some(report) => (report.row_count, report.columns),
        None => (rows.len() as u64, Vec::new()),
    };
    Ok(SqlOutcome {
        rows,
        columns,
        row_count,
    })
}

fn apply_call_out_writebacks(
    ctx: &mut ExecutionContext<'_>,
    original_sql: &str,
    call_outs: &[(usize, Value)],
) -> Result<()> {
    let toks = sql_scan::tokens(original_sql);
    let Some(open_idx) = toks.iter().position(|t| t.depth == 0 && t.is_punct(original_sql, '(')) else {
        return Ok(());
    };
    let close_idx = toks
        .iter()
        .enumerate()
        .skip(open_idx + 1)
        .find(|(_, t)| t.depth == 0 && t.is_punct(original_sql, ')'))
        .map(|(i, _)| i)
        .unwrap_or(toks.len());
    let inner = toks.get(open_idx + 1..close_idx).unwrap_or(&[]);
    let mut arg_slices: Vec<&[sql_scan::Tok]> = Vec::new();
    let mut from = 0usize;
    for (i, t) in inner.iter().enumerate() {
        if t.depth == 1 && t.is_punct(original_sql, ',') {
            arg_slices.push(inner.get(from..i).unwrap_or(&[]));
            from = i + 1;
        }
    }
    if from <= inner.len() && !inner.is_empty() {
        arg_slices.push(inner.get(from..).unwrap_or(&[]));
    }
    for (param_idx, val) in call_outs {
        let Some([single]) = arg_slices.get(*param_idx).copied() else {
            continue;
        };
        let cand_name = match single.kind {
            TokKind::Word => Some((single.text(original_sql).trim_start_matches('$').to_lowercase(), false)),
            TokKind::Quoted => Some((sql_scan::ident_value(single, original_sql), true)),
            _ => None,
        };
        if let Some((lookup, quoted)) = cand_name {
            if let Some((declared, var)) = ctx.scope.find(&lookup, quoted) {
                let declared_owned = declared.to_string();
                let target_dt = var.data_type.clone();
                let casted = match (val, target_dt.as_ref()) {
                    (Value::Null, _) | (_, None) => val.clone(),
                    (v, Some(dt)) => ctx.evaluator.cast_value(v.clone(), dt)?,
                };
                ctx.scope.set(&declared_owned, casted)?;
            }
        }
    }
    Ok(())
}

/// Does the statement read only (as far as its first word says)?
fn reads_only(sql: &str) -> bool {
    let toks = sql_scan::tokens(sql);
    toks.first()
        .is_some_and(|t| t.is_word(sql, "SELECT") || t.is_word(sql, "VALUES") || t.is_word(sql, "TABLE"))
}

const WCO_SENTINEL: &str = "\"__hdb_wco_cursor\" = '__hdb_wco_cursor'";

fn mask_where_current_of(ctx: &ExecutionContext<'_>, sql: &str) -> Option<(String, String)> {
    let trimmed = sql.trim_start();
    let &first = trimmed.as_bytes().first()?;
    if !matches!(first, b'U' | b'u' | b'D' | b'd')
        || trimmed.len() < 18
        || !trimmed
            .as_bytes()
            .windows(7)
            .any(|w| w.eq_ignore_ascii_case(b"current"))
    {
        return None;
    }
    let toks = sql_scan::tokens(sql);
    let mut depth = 0i32;
    let mut i = 0usize;
    while i + 3 < toks.len() {
        if toks[i].is_punct(sql, '(') {
            depth += 1;
        } else if toks[i].is_punct(sql, ')') {
            depth = depth.saturating_sub(1);
        } else if depth == 0
            && toks[i].is_word(sql, "WHERE")
            && toks[i + 1].is_word(sql, "CURRENT")
            && toks[i + 2].is_word(sql, "OF")
        {
            if matches!(toks[i + 3].kind, TokKind::Word | TokKind::Quoted) {
                let cur_ident = sql_scan::ident_value(&toks[i + 3], sql);
                let portal = super::cursor_vars::open_portal_if_known(ctx, &cur_ident).unwrap_or(cur_ident);
                let quoted_portal = format!("\"{}\"", portal.replace('"', "\"\""));
                let masked = format!(
                    "{}{}{}",
                    &sql[..toks[i + 1].start],
                    WCO_SENTINEL,
                    &sql[toks[i + 3].end..]
                );
                return Some((masked, quoted_portal));
            }
        }
        i += 1;
    }
    None
}

/// A statement of the routine as it goes to the engine: `$name` the older
/// way, then bare names as parameters. The text and the values of its `$n`.
pub(super) fn bind_statement(ctx: &mut ExecutionContext<'_>, sql: &str) -> Result<(String, Vec<Value>)> {
    let interpolated = ctx.interpolate(sql);
    let uses_sigil = interpolated != sql;
    if let Some((masked, quoted_portal)) = mask_where_current_of(ctx, &interpolated) {
        let (mut bound_sql, params) = bind_bare_names(ctx, &masked, uses_sigil)?;
        let replacement = format!("CURRENT OF {quoted_portal}");
        bound_sql = bound_sql.replacen(WCO_SENTINEL, &replacement, 1);
        return Ok((bound_sql, params));
    }
    bind_bare_names(ctx, &interpolated, uses_sigil)
}

/// Run a statement of the routine: `$name` the older way, then bare names
/// bound as parameters.
pub(super) fn run_sql(ctx: &mut ExecutionContext<'_>, sql: &str) -> Result<SqlOutcome> {
    let (text, params) = bind_statement(ctx, sql)?;
    if !reads_only(&text) {
        ctx.pg.writes += 1;
    }
    let is_call = crate::starts_with_icase(sql.trim_start(), "CALL");
    host_channel::clear();
    let bound = !params.is_empty();
    if bound {
        host_channel::offer_params(params);
    }
    ctx.pg.last_sql = Some(text.clone());
    let result = (ctx.sql_executor)(&text);
    let untaken = host_channel::params_pending();
    let report = host_channel::take_report();
    let call_outs = host_channel::take_call_outs();
    host_channel::clear();
    let rows = result?;
    if is_call {
        if !call_outs.is_empty() {
            apply_call_out_writebacks(ctx, sql, &call_outs)?;
        }
        ctx.scope.refresh_mysql_user_vars();
    }
    if bound && untaken {
        return Err(unsupported(
            "this execution path cannot bind a routine's variables to its statements; \
             write them with the `$` sigil here",
        ));
    }
    let (row_count, columns) = match report {
        Some(report) => (report.row_count, report.columns),
        None => (rows.len() as u64, Vec::new()),
    };
    Ok(SqlOutcome {
        rows,
        columns,
        row_count,
    })
}

/// Run a computed command (`EXECUTE`) with its USING values. Nothing of the
/// routine is substituted into it: its `$n` are the USING values only.
pub(super) fn run_dynamic(ctx: &mut ExecutionContext<'_>, sql: &str, params: Vec<Value>) -> Result<SqlOutcome> {
    ctx.pg.writes += 1;
    run_host(ctx, sql, params)
}

/// The column names of a table, view, or composite type the statement names,
/// cached per routine call.
fn table_columns(ctx: &mut ExecutionContext<'_>, table: &str) -> Vec<String> {
    if let Some(known) = ctx.pg.table_columns.get(table) {
        return known.clone();
    }
    if let Some(engine) = crate::sql::sequences::current_engine() {
        if let Some(cols) = crate::sql::procedural::srf::resolve_composite_or_relation_columns(&engine, table) {
            if !cols.is_empty() {
                let names: Vec<String> = cols.into_iter().map(|(n, _)| n.to_lowercase()).collect();
                ctx.pg.table_columns.insert(table.to_string(), names.clone());
                return names;
            }
        }
    }
    let bare = table.rsplit('.').next().unwrap_or(table);
    let sql = format!(
        "SELECT column_name FROM information_schema.columns WHERE table_name = '{}'",
        bare.replace('\'', "''")
    );
    host_channel::clear();
    let rows = (ctx.sql_executor)(&sql).unwrap_or_default();
    host_channel::clear();
    let columns: Vec<String> = rows
        .into_iter()
        .filter_map(|row| match row.into_iter().next() {
            Some(Value::String(name)) => Some(name.to_lowercase()),
            _ => None,
        })
        .collect();
    // A view is not in `information_schema.columns`: its columns are those of
    // the statement that reads it.
    let columns = if columns.is_empty() {
        host_channel::clear();
        let probe = format!("SELECT * FROM \"{}\" LIMIT 0", bare.replace('"', "\"\""));
        let probed = (ctx.sql_executor)(&probe)
            .ok()
            .and_then(|_| host_channel::take_report());
        host_channel::clear();
        probed
            .map(|report| report.columns.into_iter().map(|c| c.to_lowercase()).collect())
            .unwrap_or_default()
    } else {
        columns
    };
    ctx.pg.table_columns.insert(table.to_string(), columns.clone());
    columns
}

fn ident_name(ident: &ast::Ident) -> (String, bool) {
    match ident.quote_style {
        Some(_) => (ident.value.clone(), true),
        None => (ident.value.to_lowercase(), false),
    }
}

/// What the statement's own names are: its relations, their aliases, and the
/// aliases of its select lists.
#[derive(Default)]
struct StatementNames {
    relations: Vec<String>,
    qualifiers: HashSet<String>,
    select_aliases: HashSet<String>,
    has_placeholder: bool,
}

impl StatementNames {
    fn note_set_expr(&mut self, body: &ast::SetExpr) {
        let mut stack = vec![body];
        while let Some(cur) = stack.pop() {
            match cur {
                ast::SetExpr::Select(select) => {
                    for item in &select.projection {
                        if let ast::SelectItem::ExprWithAlias { alias, .. } = item {
                            self.select_aliases.insert(ident_name(alias).0);
                        }
                    }
                }
                ast::SetExpr::SetOperation { left, right, .. } => {
                    stack.push(right);
                    stack.push(left);
                }
                _ => {}
            }
        }
    }
}

impl ast::Visitor for StatementNames {
    type Break = ();

    fn pre_visit_relation(&mut self, relation: &ast::ObjectName) -> ControlFlow<()> {
        if let Some(last) = relation.0.last() {
            let name = ident_name(last).0;
            self.qualifiers.insert(name.clone());
            self.relations.push(name);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &ast::TableFactor) -> ControlFlow<()> {
        let alias = match factor {
            ast::TableFactor::Table { alias, .. } | ast::TableFactor::Derived { alias, .. } => alias.as_ref(),
            _ => None,
        };
        if let Some(alias) = alias {
            self.qualifiers.insert(ident_name(&alias.name).0);
            for column in &alias.columns {
                self.select_aliases.insert(ident_name(&column.name).0);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<()> {
        self.note_set_expr(&query.body);
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                self.qualifiers.insert(ident_name(&cte.alias.name).0);
                for column in &cte.alias.columns {
                    self.select_aliases.insert(ident_name(&column.name).0);
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if matches!(expr, Expr::Value(ast::Value::Placeholder(_))) {
            self.has_placeholder = true;
        }
        ControlFlow::Continue(())
    }
}

/// The target of an `INSERT INTO target …` whose source cannot see the
/// target's columns (no `ON CONFLICT`, no `RETURNING`).
fn insert_target_out_of_scope(sql: &str) -> Option<String> {
    let toks = sql_scan::tokens(sql);
    if !toks.first()?.is_word(sql, "INSERT") || !toks.get(1)?.is_word(sql, "INTO") {
        return None;
    }
    if toks
        .iter()
        .any(|t| t.depth == 0 && (t.is_word(sql, "RETURNING") || t.is_word(sql, "CONFLICT")))
    {
        return None;
    }
    let mut name = toks.get(2)?;
    let mut at = 3;
    while toks.get(at).is_some_and(|t| t.is_punct(sql, '.')) {
        name = toks.get(at + 1)?;
        at += 2;
    }
    matches!(name.kind, TokKind::Word | TokKind::Quoted).then(|| sql_scan::ident_value(name, sql))
}

/// Stands for the table in [`BodyStatement::parse`]'s query of the clauses.
const CLAUSES_TABLE: &str = "helios_limited_rows";

/// A statement of a routine as the SQL parser reads it.
struct BodyStatement {
    /// The statement. An `UPDATE` with `ORDER BY` or `LIMIT`, which the parser
    /// has no grammar for, is two: the `UPDATE` without the clauses, and a
    /// query of [`CLAUSES_TABLE`] with them.
    parts: Vec<ast::Statement>,
}

impl BodyStatement {
    fn parse(sql: &str) -> Option<Self> {
        let one = |sql: &str| -> Option<ast::Statement> {
            // `SELECT FROM t` is not in the parser's grammar.
            let text = sql_scan::fill_empty_projection(sql);
            let mut statements = crate::sql::stmt_depth::parse_sql(&crate::sql::pg_dialect::PgDialect, &text).ok()?;
            let statement = statements.pop()?;
            statements.is_empty().then_some(statement)
        };
        if let Some(statement) = one(sql) {
            return Some(Self { parts: vec![statement] });
        }
        let (body, clauses) = crate::limited_dml::update_and_clauses(sql)?;
        let clauses = format!("SELECT * FROM {CLAUSES_TABLE} {clauses}");
        Some(Self {
            parts: vec![one(body)?, one(&clauses)?],
        })
    }

    fn names(&self) -> StatementNames {
        use ast::Visit;
        let mut names = StatementNames::default();
        let _ = self.parts.visit(&mut names);
        if self.parts.len() > 1 {
            names.relations.retain(|name| name != CLAUSES_TABLE);
            names.qualifiers.remove(CLAUSES_TABLE);
        }
        names
    }

    fn text(&self) -> String {
        let mut texts = self.parts.iter().map(ToString::to_string);
        let mut out = texts.next().unwrap_or_default();
        for clauses in texts {
            let head = format!("SELECT * FROM {CLAUSES_TABLE}");
            out.push_str(clauses.strip_prefix(&head).unwrap_or(&clauses));
        }
        out
    }
}

/// Replace the variables a statement names by parameters. Returns the text to
/// run and the values of its `$1…`; the text is returned unchanged when it
/// names no variable.
fn bind_bare_names(ctx: &mut ExecutionContext<'_>, sql: &str, column_first: bool) -> Result<(String, Vec<Value>)> {
    let unchanged = || Ok((sql.to_string(), Vec::new()));
    // The common case, decided without parsing: no word of the statement is a
    // variable, a label or the routine's name.
    let toks = sql_scan::tokens(sql);
    let names_something = toks.iter().any(|tok| match tok.kind {
        TokKind::Word => {
            let word = tok.text(sql).to_lowercase();
            ctx.scope.find(&word, false).is_some()
                || ctx
                    .pg
                    .composite_array_types
                    .keys()
                    .any(|k| k.eq_ignore_ascii_case(&word))
                || ctx.pg.labels.contains(&word)
                || ctx.pg.routine_name.as_deref() == Some(word.as_str())
        }
        TokKind::Quoted => ctx.scope.find(&sql_scan::ident_value(tok, sql), true).is_some(),
        _ => false,
    });
    if !names_something {
        return unchanged();
    }
    if crate::sql::parser::check_sql_lexical_depth(sql).is_err() {
        return unchanged();
    }
    let Some(mut statement) = BodyStatement::parse(sql) else {
        // Not this parser's grammar: the engine reads it as written.
        return unchanged();
    };
    if crate::sql::parser::check_statements_expr_depth(&statement.parts).is_err() {
        return unchanged();
    }

    let names = statement.names();
    if names.has_placeholder {
        // The statement has parameters of its own; theirs and ours cannot be told apart.
        return unchanged();
    }
    let mut columns: HashSet<String> = names.select_aliases.clone();
    let hidden_target = insert_target_out_of_scope(sql);
    for relation in &names.relations {
        let seen = names.relations.iter().filter(|r| *r == relation).count();
        if hidden_target.as_deref() == Some(relation.as_str()) && seen == 1 {
            continue;
        }
        columns.extend(table_columns(ctx, relation));
    }

    let mut params: Vec<Value> = Vec::new();
    let mut slots: HashMap<String, usize> = HashMap::new();
    let mut slot_composite_elem: HashMap<String, String> = HashMap::new();
    let mut problem: Option<Error> = None;
    let mut bind = |key: String, value: Value, params: &mut Vec<Value>| -> Expr {
        let slot = *slots.entry(key).or_insert_with(|| {
            params.push(value);
            params.len()
        });
        Expr::Value(ast::Value::Placeholder(format!("${slot}")))
    };
    let _ = ast::visit_expressions_mut(&mut statement.parts, |expr: &mut Expr| {
        if problem.is_some() {
            return ControlFlow::<()>::Continue(());
        }
        if let Expr::CompositeAccess { expr: inner, .. } = expr {
            let inner_unwrapped = {
                let mut cur = inner.as_ref();
                while let Expr::Nested(n) = cur {
                    cur = n.as_ref();
                }
                cur
            };
            if let Expr::Subscript { expr: arr_expr, .. } = inner_unwrapped {
                let elem_type = match arr_expr.as_ref() {
                    Expr::Value(ast::Value::Placeholder(ph)) => slot_composite_elem.get(ph).cloned(),
                    Expr::Identifier(arr_ident) => {
                        let (aname, aquoted) = ident_name(arr_ident);
                        ctx.scope
                            .find(&aname, aquoted)
                            .and_then(|(declared, _)| ctx.pg.composite_array_types.get(declared).cloned())
                    }
                    _ => None,
                };
                if let Some(elem_type) = elem_type {
                    let idents: Vec<ast::Ident> = elem_type
                        .split('.')
                        .map(|p| ast::Ident::new(p.trim_matches('"')))
                        .collect();
                    let cast = Expr::Cast {
                        kind: ast::CastKind::DoubleColon,
                        expr: Box::new((**inner).clone()),
                        data_type: ast::DataType::Custom(ast::ObjectName(idents), Vec::new()),
                        format: None,
                    };
                    *inner = Box::new(Expr::Nested(Box::new(cast)));
                }
            }
        }
        let replacement = match expr {
            Expr::Identifier(ident) => {
                let (name, quoted) = ident_name(ident);
                if !quoted && name.eq_ignore_ascii_case("tg_argv") {
                    None
                } else {
                    match ctx.scope.find(&name, quoted) {
                        None => None,
                        Some((declared, variable)) => {
                            if columns.contains(&name.to_lowercase()) {
                                if !column_first {
                                    problem = Some(Error::Raised {
                                        sqlstate: "42702".to_string(),
                                        message: format!("column reference \"{name}\" is ambiguous"),
                                        detail: Some(
                                            "It could refer to either a PL/pgSQL variable or a table column."
                                                .to_string(),
                                        ),
                                        hint: Some(
                                            "Qualify the column with its table, or the variable with its block label \
                                             or the routine's name."
                                                .to_string(),
                                        ),
                                    });
                                }
                                None
                            } else if let Some(rec) = ctx.pg.records.get(declared) {
                                if rec.columns.len() == 1 && !ctx.pg.rowtype_columns.contains_key(declared) {
                                    Some(bind(declared.to_string(), variable.value.clone(), &mut params))
                                } else {
                                    let formatted = if rec.columns.is_empty() {
                                        Value::Null
                                    } else {
                                        crate::sql::functions::format_composite_row(&rec.values, rec.columns.len())
                                    };
                                    Some(bind(format!("__recval_{declared}"), formatted, &mut params))
                                }
                            } else {
                                let comp_elem = ctx.pg.composite_array_types.get(declared).cloned();
                                let ph_expr = bind(declared.to_string(), variable.value.clone(), &mut params);
                                if let (Some(elem_type), Expr::Value(ast::Value::Placeholder(ref ph))) =
                                    (comp_elem, &ph_expr)
                                {
                                    slot_composite_elem.insert(ph.clone(), elem_type);
                                }
                                Some(ph_expr)
                            }
                        }
                    }
                }
            }
            Expr::CompoundIdentifier(parts) => match parts.as_slice() {
                [first, second] => {
                    let (qualifier, quoted) = ident_name(first);
                    let (member, member_quoted) = ident_name(second);
                    let is_scope_name = !quoted
                        && (ctx.pg.labels.contains(&qualifier)
                            || ctx.pg.routine_name.as_deref().map(str::to_lowercase).as_deref()
                                == Some(qualifier.as_str()));
                    if is_scope_name && !names.qualifiers.contains(&qualifier) {
                        match ctx.scope.find(&member, member_quoted) {
                            Some((declared, variable)) => {
                                Some(bind(declared.to_string(), variable.value.clone(), &mut params))
                            }
                            None => {
                                problem = Some(Error::sql_state(
                                    "42703",
                                    format!("\"{qualifier}.{member}\" is not a known variable"),
                                ));
                                None
                            }
                        }
                    } else {
                        let record = ctx
                            .scope
                            .find(&qualifier, quoted)
                            .and_then(|(declared, _)| ctx.pg.records.get(declared).map(|r| (declared, r)));
                        match record {
                            Some(_) if names.qualifiers.contains(&qualifier) => {
                                problem = Some(Error::sql_state(
                                    "42702",
                                    format!("\"{qualifier}\" is both a record variable and a table of the statement"),
                                ));
                                None
                            }
                            Some((declared, record)) => {
                                let field = record
                                    .columns
                                    .iter()
                                    .position(|c| c.eq_ignore_ascii_case(&member))
                                    .and_then(|i| record.values.get(i));
                                match field {
                                    Some(value) => {
                                        Some(bind(format!("{declared}\u{0}{member}"), value.clone(), &mut params))
                                    }
                                    None => {
                                        problem = Some(Error::sql_state(
                                            "42703",
                                            format!("record \"{qualifier}\" has no field \"{member}\""),
                                        ));
                                        None
                                    }
                                }
                            }
                            None => None,
                        }
                    }
                }
                _ => None,
            },
            _ => None,
        };
        if let Some(replacement) = replacement {
            *expr = replacement;
        }
        ControlFlow::Continue(())
    });
    if let Some(problem) = problem {
        return Err(problem);
    }
    if params.is_empty() {
        return unchanged();
    }
    let rendered = statement.text();
    // `routine_body` binds `$1…` on queries (`SELECT`, `WITH`) and DML (`INSERT`,
    // `UPDATE`, `DELETE`) only; for `CALL` or `SET` statements we splice the
    // escaped SQL literals directly so `CALL inner_proc(local_var)` and
    // `SET @uvar = local_var` execute cleanly.
    let head = rendered.trim_start();
    if !(crate::starts_with_icase(head, "SELECT")
        || crate::starts_with_icase(head, "WITH")
        || crate::starts_with_icase(head, "INSERT")
        || crate::starts_with_icase(head, "UPDATE")
        || crate::starts_with_icase(head, "DELETE"))
    {
        use crate::sql::interpolate::{interpolate_sql_placeholders, value_to_sql_literal, Placeholder};
        let spliced = interpolate_sql_placeholders(&rendered, |ph| match ph {
            Placeholder::Positional(n) => n.checked_sub(1).and_then(|i| params.get(i)).map(value_to_sql_literal),
            Placeholder::Named(_) => None,
        });
        return Ok((spliced, Vec::new()));
    }
    Ok((rendered, params))
}

/// Put the first row of a result into the INTO targets.
pub(super) fn assign_into(
    ctx: &mut ExecutionContext<'_>,
    targets: &[String],
    outcome: SqlOutcome,
    strict: bool,
) -> Result<bool> {
    if strict {
        match outcome.rows.len() {
            0 => return Err(Error::sql_state("P0002", "query returned no rows")),
            1 => {}
            _ => return Err(Error::sql_state("P0003", "query returned more than one row")),
        }
    }
    let SqlOutcome { rows, columns, .. } = outcome;
    let row = rows.into_iter().next();
    let found = row.is_some();
    if targets.is_empty() {
        return Ok(found);
    }
    let mut names = Vec::with_capacity(targets.len());
    for target in targets {
        names.push(
            declared_name(ctx, target)
                .ok_or_else(|| Error::sql_state("42601", format!("\"{target}\" is not a known variable")))?,
        );
    }
    let width = row.as_ref().map_or(columns.len(), Vec::len);
    // One untyped or declared %ROWTYPE / composite target takes the whole row.
    if let [only] = names.as_slice() {
        if let Some(fixed_cols) = ctx.pg.rowtype_columns.get(only).cloned() {
            let mut vals = row.unwrap_or_default();
            vals.resize(fixed_cols.len(), Value::Null);
            let first = vals.first().cloned().unwrap_or(Value::Null);
            ctx.pg.records.insert(
                only.clone(),
                Record {
                    columns: fixed_cols,
                    values: vals,
                },
            );
            ctx.scope.set(only, first)?;
            return Ok(found);
        }
        let untyped = ctx.scope.find(only, true).is_some_and(|(_, v)| v.data_type.is_none());
        if untyped && (width > 1 || !columns.is_empty()) {
            let values = row.unwrap_or_else(|| vec![Value::Null; width]);
            let first = values.first().cloned().unwrap_or(Value::Null);
            if columns.len() == values.len() {
                ctx.pg.records.insert(only.clone(), Record { columns, values });
            } else {
                ctx.pg.records.remove(only);
            }
            ctx.scope.set(only, first)?;
            return Ok(found);
        }
    }
    let mut values = row.unwrap_or_default().into_iter();
    for name in &names {
        let value = values.next().unwrap_or(Value::Null);
        let declared = ctx.scope.find(name, true).and_then(|(_, v)| v.data_type.clone());
        let value = ProceduralExecutor::cast_to_declared(ctx, value, declared.as_ref(), name)?;
        forget_record(ctx, name);
        ctx.scope.set(name, value)?;
    }
    Ok(found)
}

/// Give a loop variable the current row of its query.
pub(super) fn set_loop_row(
    ctx: &mut ExecutionContext<'_>,
    variable: &str,
    columns: &[String],
    row: Vec<Value>,
    typed: Option<&crate::DataType>,
) -> Result<()> {
    let first = row.first().cloned().unwrap_or(Value::Null);
    let first = ProceduralExecutor::cast_to_declared(ctx, first, typed, variable)?;
    if let Some(fixed_cols) = ctx.pg.rowtype_columns.get(variable).cloned() {
        let mut vals = row;
        vals.resize(fixed_cols.len(), Value::Null);
        ctx.pg.records.insert(
            variable.to_string(),
            Record {
                columns: fixed_cols,
                values: vals,
            },
        );
    } else if typed.is_none() && columns.len() == row.len() && !columns.is_empty() {
        ctx.pg.records.insert(
            variable.to_string(),
            Record {
                columns: columns.to_vec(),
                values: row,
            },
        );
    } else {
        forget_record(ctx, variable);
    }
    ctx.scope.set(variable, first)
}

/// `RAISE`.
pub(super) fn raise(
    ctx: &mut ExecutionContext<'_>,
    level: RaiseLevel,
    condition: Option<&str>,
    format: Option<&str>,
    args: &[PlExpr],
    options: &[(String, PlExpr)],
) -> Result<()> {
    if condition.is_none() && format.is_none() && options.is_empty() {
        // A bare RAISE: the error being handled, again.
        return match ctx.pg.handling.last().cloned() {
            Some(caught) => {
                ctx.pg.last_raised_extra = Some(caught.extra);
                Err(Error::Raised {
                    sqlstate: caught.sqlstate,
                    message: caught.message,
                    detail: caught.detail,
                    hint: caught.hint,
                })
            }
            None => Err(Error::sql_state(
                "0Z002",
                "RAISE without parameters cannot be used outside an exception handler",
            )),
        };
    }
    let mut message = match format {
        Some(format) => {
            let mut values = Vec::with_capacity(args.len());
            for arg in args {
                values.push(ProceduralExecutor::eval_expr(arg, ctx, "RAISE argument")?);
            }
            let mut values = values.iter();
            let mut out = String::with_capacity(format.len());
            let mut chars = format.chars().peekable();
            while let Some(c) = chars.next() {
                if c != '%' {
                    out.push(c);
                } else if chars.peek() == Some(&'%') {
                    chars.next();
                    out.push('%');
                } else {
                    match values.next() {
                        Some(value) => out.push_str(&value_text(value)),
                        None => return Err(Error::sql_state("42601", "too few parameters specified for RAISE")),
                    }
                }
            }
            if values.next().is_some() {
                return Err(Error::sql_state("42601", "too many parameters specified for RAISE"));
            }
            Some(out)
        }
        None => None,
    };
    let mut sqlstate = condition.map(str::to_string);
    let mut detail = None;
    let mut hint = None;
    let mut extra = RaisedExtra::default();
    for (name, expr) in options {
        let value = ProceduralExecutor::eval_expr(expr, ctx, "RAISE option")?;
        if matches!(value, Value::Null) {
            return Err(Error::sql_state(
                "22004",
                format!("RAISE statement option {name} cannot be null"),
            ));
        }
        let text = value_text(&value);
        match name.as_str() {
            "MESSAGE" => message = Some(text),
            "DETAIL" => detail = Some(text),
            "HINT" => hint = Some(text),
            "COLUMN" => extra.column = Some(text),
            "CONSTRAINT" => extra.constraint = Some(text),
            "DATATYPE" => extra.datatype = Some(text),
            "TABLE" => extra.table = Some(text),
            "SCHEMA" => extra.schema = Some(text),
            _ => {
                let code = match condition_sqlstate(&text.to_ascii_lowercase()) {
                    Some(code) => code.to_string(),
                    None if text.len() == 5 && text.bytes().all(|b| b.is_ascii_digit() || b.is_ascii_uppercase()) => {
                        text
                    }
                    None => {
                        return Err(Error::sql_state(
                            "42704",
                            format!("unrecognized exception condition \"{text}\""),
                        ))
                    }
                };
                sqlstate = Some(code);
            }
        }
    }
    let is_exception = matches!(level, RaiseLevel::Exception);
    let sqlstate = sqlstate.unwrap_or_else(|| {
        match level {
            RaiseLevel::Exception => "P0001",
            RaiseLevel::Warning => "01000",
            _ => "00000",
        }
        .to_string()
    });
    let message = message.unwrap_or_else(|| sqlstate.clone());
    if is_exception {
        ctx.pg.last_raised_extra = Some(extra);
        return Err(Error::Raised {
            sqlstate,
            message,
            detail,
            hint,
        });
    }
    let severity = match level {
        RaiseLevel::Warning => "WARNING",
        RaiseLevel::Notice => "NOTICE",
        RaiseLevel::Info => "INFO",
        RaiseLevel::Log => "LOG",
        RaiseLevel::Debug | RaiseLevel::Exception => "DEBUG",
    };
    tracing::debug!("RAISE {severity}: {message}");
    // WARNING, NOTICE and INFO reach the client; LOG and DEBUG stay in the server log.
    if matches!(level, RaiseLevel::Warning | RaiseLevel::Notice | RaiseLevel::Info) {
        if let Some(session) = crate::session_scoped_state_tls() {
            session.push_notice(crate::SessionNotice {
                severity: severity.to_string(),
                code: sqlstate,
                message,
            });
        }
    }
    Ok(())
}

/// The handler that takes `error`, if one does.
pub(super) fn matching_handler<'h>(handlers: &'h [ExceptionHandler], error: &Error) -> Option<&'h ExceptionHandler> {
    matching_handler_with_not_found(handlers, error)
}

fn matching_handler_with_not_found<'h>(
    handlers: &'h [ExceptionHandler],
    error: &Error,
) -> Option<&'h ExceptionHandler> {
    let sqlstate = match error {
        Error::Raised { sqlstate, .. } => sqlstate.clone(),
        _ => sqlstate_of(error),
    };
    handlers.iter().find(|handler| {
        handler.conditions.iter().any(|condition| match condition {
            // A cancelled query and a failed assertion are not for OTHERS.
            // MySQL SQLEXCEPTION (`OTHERS` when `02000` is separate) does not catch `02000`.
            ExceptionCondition::Others => !matches!(sqlstate.as_str(), "57014" | "P0004" | "02000"),
            ExceptionCondition::SqlState(code) => sqlstate_matches(code, &sqlstate),
            ExceptionCondition::Named(name) => {
                let lower = name.to_ascii_lowercase();
                if lower == "not_found" {
                    sqlstate_matches("02000", &sqlstate) || sqlstate_matches("P0002", &sqlstate)
                } else {
                    condition_sqlstate(&lower).is_some_and(|code| sqlstate_matches(code, &sqlstate))
                }
            }
        })
    })
}

/// Execute `GET [CURRENT | STACKED] DIAGNOSTICS`.
pub(super) fn exec_get_diagnostics(
    ctx: &mut ExecutionContext<'_>,
    stacked: bool,
    items: &[(String, String)],
) -> Result<()> {
    if stacked {
        let caught = ctx.pg.handling.last().cloned().ok_or_else(|| {
            Error::sql_state(
                "0Z002",
                "GET STACKED DIAGNOSTICS cannot be used outside an exception handler",
            )
        })?;
        let routine_ctx = ctx.pg.routine_name.clone().map_or_else(
            || "PL/pgSQL inline code block".to_string(),
            |n| format!("PL/pgSQL function {n}()"),
        );
        for (target, item) in items {
            let text = match item.as_str() {
                "RETURNED_SQLSTATE" => caught.sqlstate.clone(),
                "MESSAGE_TEXT" => caught.message.clone(),
                "PG_EXCEPTION_DETAIL" => caught.detail.clone().unwrap_or_default(),
                "PG_EXCEPTION_HINT" => caught.hint.clone().unwrap_or_default(),
                "PG_EXCEPTION_CONTEXT" => routine_ctx.clone(),
                "COLUMN_NAME" => caught.extra.column.clone().unwrap_or_default(),
                "CONSTRAINT_NAME" => caught.extra.constraint.clone().unwrap_or_default(),
                "PG_DATATYPE_NAME" | "DATATYPE_NAME" => caught.extra.datatype.clone().unwrap_or_default(),
                "TABLE_NAME" => caught.extra.table.clone().unwrap_or_default(),
                "SCHEMA_NAME" => caught.extra.schema.clone().unwrap_or_default(),
                _ => String::new(),
            };
            let target_decl = declared_name(ctx, target)
                .ok_or_else(|| Error::sql_state("42601", format!("\"{target}\" is not a known variable")))?;
            let dt = ctx
                .scope
                .find(&target_decl, true)
                .and_then(|(_, v)| v.data_type.clone());
            let val = ProceduralExecutor::cast_to_declared(ctx, Value::String(text), dt.as_ref(), &target_decl)?;
            forget_record(ctx, &target_decl);
            ctx.scope.set(&target_decl, val)?;
        }
        return Ok(());
    }
    let routine_ctx = ctx.pg.routine_name.clone().map_or_else(
        || "PL/pgSQL inline code block".to_string(),
        |n| format!("PL/pgSQL function {n}()"),
    );
    for (target, item) in items {
        let raw_val = match item.as_str() {
            "ROW_COUNT" => row_count(ctx),
            _ => Value::String(routine_ctx.clone()),
        };
        let target_decl = declared_name(ctx, target)
            .ok_or_else(|| Error::sql_state("42601", format!("\"{target}\" is not a known variable")))?;
        let dt = ctx
            .scope
            .find(&target_decl, true)
            .and_then(|(_, v)| v.data_type.clone());
        let val = ProceduralExecutor::cast_to_declared(ctx, raw_val, dt.as_ref(), &target_decl)?;
        forget_record(ctx, &target_decl);
        ctx.scope.set(&target_decl, val)?;
    }
    Ok(())
}

/// Where a block with an `EXCEPTION` clause started.
pub(super) struct BlockMark {
    savepoint: Option<String>,
    writes: u64,
}

/// Mark the start of a block that has handlers.
pub(super) fn mark_block(ctx: &mut ExecutionContext<'_>) -> BlockMark {
    ctx.pg.savepoints += 1;
    let name = format!("{BLOCK_SAVEPOINT_PREFIX}{}", ctx.pg.savepoints);
    host_channel::clear();
    let made = (ctx.sql_executor)(&format!("SAVEPOINT {name}")).is_ok();
    host_channel::clear();
    BlockMark {
        savepoint: made.then_some(name),
        writes: ctx.pg.writes,
    }
}

/// The block ended without an error a handler took.
pub(super) fn release_block(ctx: &mut ExecutionContext<'_>, mark: BlockMark) {
    if let Some(name) = mark.savepoint {
        host_channel::clear();
        let _ = (ctx.sql_executor)(&format!("RELEASE SAVEPOINT {name}"));
        host_channel::clear();
    }
}

/// A handler takes the error: undo what the block did, then run the handler
/// with `SQLSTATE` and `SQLERRM` set.
pub(super) fn run_handler(
    ctx: &mut ExecutionContext<'_>,
    mark: BlockMark,
    handler: &ExceptionHandler,
    error: &Error,
) -> Result<()> {
    let undone = match &mark.savepoint {
        Some(name) => {
            host_channel::clear();
            let rolled_back = (ctx.sql_executor)(&format!("ROLLBACK TO SAVEPOINT {name}")).is_ok();
            let _ = (ctx.sql_executor)(&format!("RELEASE SAVEPOINT {name}"));
            host_channel::clear();
            rolled_back
        }
        None => false,
    };
    if !undone && ctx.pg.writes > mark.writes {
        return Err(Error::Raised {
            sqlstate: "0A000".to_string(),
            message: format!(
                "an EXCEPTION block cannot undo its statements on this execution path, so its handler was not run \
                 (the error was: {error})"
            ),
            detail: None,
            hint: Some("Call the routine inside a transaction, or with CALL.".to_string()),
        });
    }
    let (mut detail, hint) = match error {
        Error::Raised { detail, hint, .. } => (detail.clone(), hint.clone()),
        _ => (None, None),
    };
    let sqlstate = sqlstate_of(error);
    let message = error.to_string();
    let extra = match ctx.pg.last_raised_extra.take() {
        Some(extra) => extra,
        None => {
            let fields = crate::protocol::postgres::handler::extract_structured_error_fields(
                &sqlstate,
                &message,
                ctx.pg.last_sql.as_deref(),
                "public",
            );
            if detail.is_none() {
                detail = fields.detail;
            }
            RaisedExtra {
                column: fields.column_name,
                constraint: fields.constraint_name,
                datatype: infer_error_datatype(&sqlstate, &message, ctx.pg.last_sql.as_deref()),
                table: fields.table_name,
                schema: fields.schema_name,
            }
        }
    };
    let caught = Caught {
        sqlstate,
        message,
        detail,
        hint,
        extra,
    };
    ctx.push_scope();
    for (name, value) in [("sqlstate", &caught.sqlstate), ("sqlerrm", &caught.message)] {
        let _ = ctx.scope.declare(
            name.to_string(),
            Variable {
                value: Value::String(value.clone()),
                data_type: Some(crate::DataType::Text),
                is_constant: false,
                not_null: false,
            },
        );
    }
    ctx.pg.handling.push(caught);
    let result = ProceduralExecutor::execute_statements(&handler.body, ctx);
    ctx.pg.handling.pop();
    ctx.pop_scope();
    result
}

fn infer_error_datatype(sqlstate: &str, message: &str, sql: Option<&str>) -> Option<String> {
    if !matches!(sqlstate, "22P02" | "22003" | "42804" | "22001") {
        return None;
    }
    let lower = message.to_ascii_lowercase();
    for needle in ["for type ", "to type ", "of type ", "type "] {
        if let Some(pos) = lower.find(needle) {
            let rest = &lower[pos + needle.len()..];
            let token: String = rest
                .trim_start_matches(|c: char| c == '"' || c == '\'' || c.is_whitespace())
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '.')
                .collect();
            if !token.is_empty() {
                return Some(token);
            }
        }
    }
    for kw in [
        "integer",
        "bigint",
        "smallint",
        "numeric",
        "boolean",
        "date",
        "timestamp",
        "uuid",
    ] {
        if lower.contains(kw) {
            return Some(kw.to_string());
        }
    }
    if let Some(raw_sql) = sql {
        if let Some(idx) = raw_sql.rfind("::") {
            let token: String = raw_sql[idx + 2..]
                .trim_start()
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '.')
                .collect();
            if !token.is_empty() {
                return Some(token.to_ascii_lowercase());
            }
        }
    }
    None
}
