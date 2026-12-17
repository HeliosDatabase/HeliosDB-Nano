//! What a routine's interpreter and the engine running its statements tell
//! each other beside the statement text.
//!
//! The interpreter hands each embedded statement to its host as text. Two
//! things do not fit in text: the values of the routine variables the
//! statement names (they are bound as `$1`, `$2`, …, never written into the
//! text), and what the statement did (how many rows, and the names of the
//! columns it returned). Both travel here, on the thread that runs the
//! statement, for exactly one statement at a time.

use crate::Value;
use std::cell::RefCell;
use std::collections::HashMap;

/// What the host says a statement did.
#[derive(Debug, Clone, Default)]
pub struct StatementReport {
    /// Rows returned, or rows changed.
    pub row_count: u64,
    /// The names of the returned columns; empty when the host does not know.
    pub columns: Vec<String>,
}

thread_local! {
    static PARAMS: RefCell<Option<Vec<Value>>> = const { RefCell::new(None) };
    static REPORT: RefCell<Option<StatementReport>> = const { RefCell::new(None) };
    static CALL_OUTS: RefCell<Vec<(usize, Value)>> = const { RefCell::new(Vec::new()) };
    static CALL_RESULT_SETS: RefCell<Option<Vec<(Vec<String>, Vec<Vec<Value>>)>>> = const { RefCell::new(None) };
    static MYSQL_USER_VARS: RefCell<Option<HashMap<String, Value>>> = const { RefCell::new(None) };
}

/// Interpreter: nothing is pending for the statement about to run.
pub fn clear() {
    PARAMS.with(|p| *p.borrow_mut() = None);
    REPORT.with(|r| *r.borrow_mut() = None);
    CALL_OUTS.with(|c| c.borrow_mut().clear());
}

/// Interpreter: the values of `$1…` of the statement about to run.
pub fn offer_params(params: Vec<Value>) {
    PARAMS.with(|p| *p.borrow_mut() = Some(params));
}

/// Were parameters offered that no host took?
pub fn params_pending() -> bool {
    PARAMS.with(|p| p.borrow().is_some())
}

/// Host: the parameters of the statement it is about to run (none: empty).
/// Taking them is what tells the interpreter they were bound.
pub fn take_params() -> Vec<Value> {
    PARAMS.with(|p| p.borrow_mut().take()).unwrap_or_default()
}

/// Host: what the statement did.
pub fn report(row_count: u64, columns: Vec<String>) {
    REPORT.with(|r| *r.borrow_mut() = Some(StatementReport { row_count, columns }));
}

/// Interpreter: the host's report on the statement that just ran, if it made one.
pub fn take_report() -> Option<StatementReport> {
    REPORT.with(|r| r.borrow_mut().take())
}

/// Host: record `(param_index, final_value)` pairs produced by a `CALL` statement's
/// `OUT` / `INOUT` parameters so an enclosing PL/pgSQL block can write them back.
pub fn report_call_outs(outs: Vec<(usize, Value)>) {
    CALL_OUTS.with(|c| *c.borrow_mut() = outs);
}

/// Interpreter: drain any `OUT` / `INOUT` values produced by a `CALL` statement.
pub fn take_call_outs() -> Vec<(usize, Value)> {
    CALL_OUTS.with(|c| std::mem::take(&mut *c.borrow_mut()))
}

/// RAII guard clearing MySQL procedure-call channels on drop (including early errors).
pub struct CallResultCaptureGuard;

impl Drop for CallResultCaptureGuard {
    fn drop(&mut self) {
        CALL_RESULT_SETS.with(|c| *c.borrow_mut() = None);
        MYSQL_USER_VARS.with(|m| *m.borrow_mut() = None);
    }
}

/// Enable capturing unbound `SELECT` result sets during a MySQL wire `CALL`.
pub fn enable_call_result_sets() -> CallResultCaptureGuard {
    CALL_RESULT_SETS.with(|c| *c.borrow_mut() = Some(Vec::new()));
    CallResultCaptureGuard
}

/// True when the active wire handler requested unbound `SELECT` result-set capture.
pub fn call_result_sets_enabled() -> bool {
    CALL_RESULT_SETS.with(|c| c.borrow().is_some())
}

/// Record one result set produced by an unbound `SELECT` inside a MySQL `CALL`.
pub fn push_call_result_set(columns: Vec<String>, rows: Vec<Vec<Value>>) {
    CALL_RESULT_SETS.with(|c| {
        if let Some(sets) = c.borrow_mut().as_mut() {
            sets.push((columns, rows));
        }
    });
}

/// Drain captured result sets produced during a MySQL `CALL`.
pub fn take_call_result_sets() -> Vec<(Vec<String>, Vec<Vec<Value>>)> {
    CALL_RESULT_SETS.with(|c| c.borrow_mut().take().unwrap_or_default())
}

/// Seed the active thread with MySQL session `@user_vars` before executing `CALL`.
pub fn seed_mysql_user_vars(vars: HashMap<String, Value>) {
    MYSQL_USER_VARS.with(|m| *m.borrow_mut() = Some(vars));
}

/// Read a seeded MySQL `@user_var` (case-insensitive, `NULL` if unset).
pub fn get_mysql_user_var(name: &str) -> Value {
    let lower = name.to_ascii_lowercase();
    MYSQL_USER_VARS.with(|m| {
        m.borrow()
            .as_ref()
            .and_then(|map| map.get(&lower))
            .cloned()
            .unwrap_or(Value::Null)
    })
}

/// Update a MySQL `@user_var` on the active thread during `CALL`.
pub fn set_mysql_user_var(name: &str, value: Value) {
    let lower = name.to_ascii_lowercase();
    MYSQL_USER_VARS.with(|m| {
        if let Some(map) = m.borrow_mut().as_mut() {
            map.insert(lower, value);
        }
    });
}

/// Drain MySQL `@user_vars` after `CALL` finishes so the wire session persists updates.
pub fn drain_mysql_user_vars() -> HashMap<String, Value> {
    MYSQL_USER_VARS.with(|m| m.borrow_mut().take().unwrap_or_default())
}
