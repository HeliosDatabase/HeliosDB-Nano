#![forbid(unsafe_code)]
//! Per-session PL/pgSQL and trigger execution tracer (`plpgsql.trace`).
//!
//! When inactive (`plpgsql.trace = 'off'`, default), [`mode`] returns `0` after
//! a single thread-local + atomic load so OLTP and untraced workloads pay zero
//! allocations or formatting cost. When set to `'calls'` (`1`) or `'all'` (`2`),
//! [`TraceSpanGuard`] and [`emit_stmt`] push hierarchical `[TRACE d=<depth>]`
//! notices onto the active session's [`SessionScopedState`], which protocol
//! handlers stream to clients as `NoticeResponse` frames.

use crate::sql::trigger_exec::TriggerReturn;
use crate::{Schema, SessionNotice, Value};
use std::cell::Cell;
use std::time::Instant;

thread_local! {
    static TRACE_DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// Active session trace level (`0` = off, `1` = calls, `2` = all/statements).
#[inline]
pub fn mode() -> u8 {
    crate::session_scoped_state_tls().map_or(0, |s| s.plpgsql_trace_mode())
}

/// True when routine and trigger entry/exit tracing is enabled (`'calls'` or `'all'`).
#[inline]
pub fn calls_enabled() -> bool {
    mode() >= 1
}

/// True when statement-level PL/pgSQL tracing is enabled (`'all'`).
#[inline]
pub fn statements_enabled() -> bool {
    mode() >= 2
}

fn push_trace_line(depth: usize, indent_extra: usize, msg: &str) {
    let Some(scoped) = crate::session_scoped_state_tls() else {
        return;
    };
    if scoped.plpgsql_trace_mode() == 0 {
        return;
    }
    let spaces = depth.saturating_sub(1).saturating_mul(2).saturating_add(indent_extra);
    let indent = " ".repeat(spaces.min(32));
    scoped.push_notice(SessionNotice {
        severity: "NOTICE".to_string(),
        code: "00000".to_string(),
        message: format!("[TRACE d={depth}] {indent}{msg}"),
    });
}

/// Emit a statement-level trace event inside the current active span (`mode >= 2`).
pub fn emit_stmt(build_msg: impl FnOnce() -> String) {
    if !statements_enabled() {
        return;
    }
    let depth = TRACE_DEPTH.with(Cell::get).max(1);
    push_trace_line(depth, 2, &build_msg());
}

/// RAII trace span for one routine (`FUNCTION`, `PROCEDURE`, `DO` block) or trigger firing.
pub struct TraceSpanGuard {
    depth: usize,
    started_at: Instant,
    active: bool,
}

impl TraceSpanGuard {
    /// Enter a new trace span if `plpgsql.trace` is enabled, emitting the entry line.
    pub fn enter(build_entry: impl FnOnce() -> String) -> Option<Self> {
        if !calls_enabled() {
            return None;
        }
        let depth = TRACE_DEPTH.with(|cell| {
            let next = cell.get().saturating_add(1);
            cell.set(next);
            next
        });
        push_trace_line(depth, 0, &build_entry());
        Some(Self {
            depth,
            started_at: Instant::now(),
            active: true,
        })
    }

    /// Close the trace span and emit the exit/error summary with elapsed microseconds.
    pub fn finish(mut self, build_exit: impl FnOnce(u128) -> String) {
        if self.active {
            self.active = false;
            let elapsed_us = self.started_at.elapsed().as_micros();
            push_trace_line(self.depth, 0, &build_exit(elapsed_us));
            TRACE_DEPTH.with(|cell| cell.set(self.depth.saturating_sub(1)));
        }
    }
}

impl Drop for TraceSpanGuard {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            TRACE_DEPTH.with(|cell| cell.set(self.depth.saturating_sub(1)));
        }
    }
}

/// Collapse whitespace and truncate a text snippet for single-line trace output.
pub fn preview_text(text: &str, max_chars: usize) -> String {
    let mut out = String::with_capacity(max_chars.min(text.len()) + 4);
    let mut prev_ws = false;
    let mut count = 0usize;
    let mut truncated = false;
    for ch in text.trim().chars() {
        let mapped = if ch.is_whitespace() { ' ' } else { ch };
        if mapped == ' ' && prev_ws {
            continue;
        }
        prev_ws = mapped == ' ';
        if count >= max_chars {
            truncated = true;
            break;
        }
        out.push(mapped);
        count += 1;
    }
    if truncated {
        out.push_str("...");
    }
    out
}

/// Render one runtime `Value` concisely for trace notices.
pub fn preview_value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::String(s) => format!("'{}'", preview_text(s, 36)),
        other => preview_text(&other.to_string(), 48),
    }
}

/// Render positional call arguments concisely (up to 8 shown inline, noting remainder).
pub fn preview_args(args: &[Value]) -> String {
    const MAX_SHOWN: usize = 8;
    let mut parts: Vec<String> = args.iter().take(MAX_SHOWN).map(preview_value).collect();
    if args.len() > MAX_SHOWN {
        parts.push(format!("... (+{} more)", args.len() - MAX_SHOWN));
    }
    parts.join(", ")
}

/// Summarize a [`TriggerReturn`] along with the column names modified via `NEW.<col> := ...`.
pub fn summarize_trigger_return(ret: &TriggerReturn, schema: &Schema) -> String {
    match ret {
        TriggerReturn::Null => "RETURN NULL".to_string(),
        TriggerReturn::Old => "RETURN OLD".to_string(),
        TriggerReturn::New(_, assigned) => {
            let modified: Vec<&str> = schema
                .columns
                .iter()
                .zip(assigned.iter())
                .filter_map(|(col, &is_set)| is_set.then_some(col.name.as_str()))
                .collect();
            format!("RETURN NEW (modified_cols=[{}])", modified.join(", "))
        }
    }
}
