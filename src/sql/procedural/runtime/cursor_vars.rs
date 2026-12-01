//! Cursor variables of a routine: `c CURSOR [(arguments)] FOR query`,
//! `c refcursor`, `OPEN`, `FETCH … INTO`, `MOVE`, `CLOSE`, and
//! `FOR r IN c LOOP`.
//!
//! A cursor a routine opens is a cursor of the session running it, opened
//! with the same statements a client would send (`DECLARE … CURSOR`, `FETCH`,
//! `MOVE`, `CLOSE`), so it has the session's limits and is listed in
//! `pg_cursors` under the variable's name while it is open. The variables its
//! query names are bound as parameters when it is opened. A cursor the
//! routine leaves open is closed when the routine ends.

use super::pg_ext::{self, SqlOutcome};
use super::{ExecutionContext, ProceduralExecutor, Variable};
use crate::sql::procedural::ast::{CursorDeclaration, FetchDirection, PlExpr};
use crate::sql::sql_scan::{self, TokKind};
use crate::{Error, Result, Value};
use std::collections::HashMap;

/// The cursor state of one routine call.
#[derive(Default)]
pub struct CursorVars {
    /// Bound cursor variables by their declared name.
    bound: HashMap<String, CursorDeclaration>,
    /// The session cursors this call opened and has not closed.
    open: Vec<String>,
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn not_a_variable(name: &str) -> Error {
    Error::sql_state("42601", format!("\"{name}\" is not a known variable"))
}

/// A bound cursor variable was declared.
pub(super) fn declare(ctx: &mut ExecutionContext<'_>, name: &str, declaration: &CursorDeclaration) {
    ctx.pg.cursors.bound.insert(name.to_string(), declaration.clone());
}

/// The session cursor an open cursor variable names.
fn portal_of(ctx: &ExecutionContext<'_>, name: &str) -> Result<String> {
    match ctx.scope.find(name, false) {
        None => Err(not_a_variable(name)),
        Some((
            _,
            Variable {
                value: Value::String(portal),
                ..
            },
        )) => Ok(portal.clone()),
        Some(_) => Err(Error::sql_state("22004", format!("cursor variable \"{name}\" is null"))),
    }
}

/// `OPEN cursor [(arguments)]`, `OPEN cursor FOR query`, or `OPEN cursor FOR EXECUTE expr [USING ...]`.
pub(super) fn open(
    ctx: &mut ExecutionContext<'_>,
    name: &str,
    query: Option<&str>,
    dynamic_query: Option<&PlExpr>,
    arguments: &[PlExpr],
) -> Result<()> {
    let declared = pg_ext::declared_name(ctx, name).ok_or_else(|| not_a_variable(name))?;
    let bound = ctx.pg.cursors.bound.get(&declared).cloned();
    if let Some(dyn_expr) = dynamic_query {
        if bound.is_some() {
            return Err(Error::sql_state(
                "42601",
                format!("cursor variable \"{name}\" was declared with its query: open it without FOR"),
            ));
        }
        let cmd = match ProceduralExecutor::eval_expr(dyn_expr, ctx, "OPEN … FOR EXECUTE")? {
            Value::String(s) => s,
            Value::Null => {
                return Err(Error::sql_state(
                    "22004",
                    "query string argument of OPEN … FOR EXECUTE is null",
                ))
            }
            other => {
                return Err(Error::sql_state(
                    "42804",
                    format!("OPEN … FOR EXECUTE command must be text, got {}", other.data_type()),
                ))
            }
        };
        let mut params = Vec::with_capacity(arguments.len());
        for arg in arguments {
            params.push(ProceduralExecutor::eval_expr(arg, ctx, "OPEN … FOR EXECUTE USING")?);
        }
        let portal = match ctx.scope.find(&declared, true) {
            Some((
                _,
                Variable {
                    value: Value::String(given),
                    ..
                },
            )) if !given.is_empty() => given.clone(),
            _ => declared.clone(),
        };
        pg_ext::run_host(
            ctx,
            &format!("DECLARE {} SCROLL CURSOR FOR {cmd}", quoted(&portal)),
            params,
        )?;
        ctx.pg.cursors.open.push(portal.clone());
        return ctx.scope.set(&declared, Value::String(portal));
    }
    let mut argument_values = Vec::new();
    let (query, argument_names) = match (query, bound) {
        (Some(query), None) => (query.to_string(), Vec::new()),
        (Some(_), Some(_)) => {
            return Err(Error::sql_state(
                "42601",
                format!("cursor variable \"{name}\" was declared with its query: open it without FOR"),
            ))
        }
        (None, None) => {
            return Err(Error::sql_state(
                "42601",
                format!("cursor variable \"{name}\" has no query: write OPEN {name} FOR query"),
            ))
        }
        (None, Some(declaration)) => {
            if arguments.len() != declaration.arguments.len() {
                return Err(Error::sql_state(
                    "42601",
                    format!(
                        "cursor \"{name}\" takes {} argument(s), {} given",
                        declaration.arguments.len(),
                        arguments.len()
                    ),
                ));
            }
            for argument in arguments {
                argument_values.push(ProceduralExecutor::eval_expr(argument, ctx, "cursor argument")?);
            }
            (declaration.query, declaration.arguments)
        }
    };
    // The portal is named by the variable's value when it has one (a
    // refcursor that was given a name), else by the variable.
    let portal = match ctx.scope.find(&declared, true) {
        Some((
            _,
            Variable {
                value: Value::String(given),
                ..
            },
        )) if !given.is_empty() => given.clone(),
        _ => declared.clone(),
    };
    // The cursor's arguments are variables of its query, and of nothing else.
    ctx.push_scope();
    let bound_query = (|| {
        for (argument, value) in argument_names.iter().zip(argument_values) {
            ctx.scope.declare(
                argument.clone(),
                Variable {
                    value,
                    data_type: None,
                    is_constant: false,
                    not_null: false,
                },
            )?;
        }
        pg_ext::bind_statement(ctx, &query)
    })();
    ctx.pop_scope();
    let (text, params) = bound_query?;
    pg_ext::run_host(
        ctx,
        &format!("DECLARE {} SCROLL CURSOR FOR {text}", quoted(&portal)),
        params,
    )?;
    ctx.pg.cursors.open.push(portal.clone());
    ctx.scope.set(&declared, Value::String(portal))
}

/// `FETCH [direction FROM] cursor INTO targets` and `MOVE [direction FROM]
/// cursor`: one row, and `FOUND` says whether there was one.
pub(super) fn fetch(
    ctx: &mut ExecutionContext<'_>,
    name: &str,
    direction: FetchDirection,
    targets: &[String],
    move_only: bool,
) -> Result<()> {
    let portal = portal_of(ctx, name)?;
    let direction = match direction {
        FetchDirection::Next => "NEXT".to_string(),
        FetchDirection::Prior => "PRIOR".to_string(),
        FetchDirection::First => "FIRST".to_string(),
        FetchDirection::Last => "LAST".to_string(),
        FetchDirection::Absolute(n) => format!("ABSOLUTE {n}"),
        FetchDirection::Relative(n) => format!("RELATIVE {n}"),
        FetchDirection::All => "ALL".to_string(),
        FetchDirection::Forward(None) => "FORWARD".to_string(),
        FetchDirection::Forward(Some(n)) => format!("FORWARD {n}"),
        FetchDirection::ForwardAll => "FORWARD ALL".to_string(),
        FetchDirection::Backward(None) => "BACKWARD".to_string(),
        FetchDirection::Backward(Some(n)) => format!("BACKWARD {n}"),
        FetchDirection::BackwardAll => "BACKWARD ALL".to_string(),
    };
    let verb = if move_only { "MOVE" } else { "FETCH" };
    let outcome = pg_ext::run_host(ctx, &format!("{verb} {direction} FROM {}", quoted(&portal)), Vec::new())?;
    let found = outcome.row_count > 0;
    pg_ext::set_row_count(ctx, outcome.row_count);
    if !move_only {
        pg_ext::assign_into(ctx, targets, outcome, false)?;
    }
    pg_ext::set_found(ctx, found);
    if !found && !move_only {
        pg_ext::notify_not_found(ctx)?;
    }
    Ok(())
}

/// `CLOSE cursor`.
pub(super) fn close(ctx: &mut ExecutionContext<'_>, name: &str) -> Result<()> {
    let portal = portal_of(ctx, name)?;
    pg_ext::run_host(ctx, &format!("CLOSE {}", quoted(&portal)), Vec::new())?;
    ctx.pg.cursors.open.retain(|open| *open != portal);
    Ok(())
}

/// The routine ended: close what it left open, except a `refcursor` portal returned to the caller.
pub(super) fn close_all(ctx: &mut ExecutionContext<'_>) {
    let keep = if ctx.keep_returned_cursor {
        match &ctx.return_value {
            Some(Value::String(portal)) => Some(portal.clone()),
            _ => None,
        }
    } else {
        None
    };
    for portal in std::mem::take(&mut ctx.pg.cursors.open) {
        if keep.as_deref() == Some(portal.as_str()) {
            continue;
        }
        let _ = pg_ext::run_host(ctx, &format!("CLOSE {}", quoted(&portal)), Vec::new());
    }
}

/// `FOR r IN cursor [(arguments)] LOOP`: the rows of a bound cursor variable,
/// which is opened, read to its end and closed. `None` when `source` is not a
/// bound cursor variable (it is a query, then).
pub(super) fn loop_rows(ctx: &mut ExecutionContext<'_>, source: &str) -> Result<Option<SqlOutcome>> {
    let toks = sql_scan::tokens(source);
    let Some(first) = toks.first() else {
        return Ok(None);
    };
    if !matches!(first.kind, TokKind::Word | TokKind::Quoted) {
        return Ok(None);
    }
    let name = sql_scan::ident_value(first, source);
    let Some(declared) = pg_ext::declared_name(ctx, &name) else {
        return Ok(None);
    };
    if !ctx.pg.cursors.bound.contains_key(&declared) {
        return Ok(None);
    }
    let mut arguments = Vec::new();
    match toks.get(1..).unwrap_or(&[]) {
        [] => {}
        [open_tok, inner @ .., close_tok] if open_tok.is_punct(source, '(') && close_tok.is_punct(source, ')') => {
            let mut from = inner.first().map_or(close_tok.start, |t| t.start);
            for tok in inner.iter().chain(std::iter::once(close_tok)) {
                let ends = (tok.depth == 1 && tok.is_punct(source, ',')) || tok.start == close_tok.start;
                if ends {
                    let text = source.get(from..tok.start).unwrap_or("").trim();
                    if !text.is_empty() {
                        arguments.push(PlExpr::new(text));
                    }
                    from = tok.end;
                }
            }
        }
        _ => {
            return Err(Error::sql_state(
                "42601",
                format!("FOR … IN {name}: a cursor variable, optionally with its arguments, is expected"),
            ))
        }
    }
    open(ctx, &declared, None, None, &arguments)?;
    let portal = portal_of(ctx, &declared)?;
    let rows = pg_ext::run_host(ctx, &format!("FETCH ALL FROM {}", quoted(&portal)), Vec::new());
    let closed = close(ctx, &declared);
    let rows = rows?;
    closed?;
    Ok(Some(rows))
}
