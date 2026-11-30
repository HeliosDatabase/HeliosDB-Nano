//! Unified rustyline helper (`Completer` + `Hinter` + `Highlighter` + `Validator`)
//! shared by both in-process and attached REPL shells.

pub mod catalog;
pub mod context;
pub mod highlight;

use std::borrow::Cow;
use std::sync::{Arc, Mutex};

use rustyline::completion::{Completer, Pair};
use rustyline::highlight::Highlighter;
use rustyline::hint::Hinter;
use rustyline::validate::Validator;
use rustyline::{Context, Helper, Result as RustyResult};

pub use catalog::{ColumnEntry, CompletionCatalog};

/// Shared mutable editor context updated between prompts (open multi-line buffer,
/// `pipe_syntax` toggle, and live [`CompletionCatalog`]).
#[derive(Debug, Default)]
pub struct SharedEditorState {
    pub catalog: CompletionCatalog,
    pub open_prefix: String,
    pub pipe_mode: bool,
}

impl SharedEditorState {
    pub fn new(pipe_mode: bool) -> Self {
        Self {
            catalog: CompletionCatalog::new(),
            open_prefix: String::new(),
            pipe_mode,
        }
    }
}

/// Rustyline helper wired with context-aware SQL + Pipe-SQL completion,
/// inline ghost hints, and ANSI syntax highlighting.
#[derive(Clone)]
pub struct ReplEditorHelper {
    pub state: Arc<Mutex<SharedEditorState>>,
}

impl ReplEditorHelper {
    pub fn new(pipe_mode: bool) -> (Self, Arc<Mutex<SharedEditorState>>) {
        let state = Arc::new(Mutex::new(SharedEditorState::new(pipe_mode)));
        (
            Self {
                state: Arc::clone(&state),
            },
            state,
        )
    }
}

impl Helper for ReplEditorHelper {}
impl Validator for ReplEditorHelper {}

impl Completer for ReplEditorHelper {
    type Candidate = Pair;

    fn complete(&self, line: &str, pos: usize, _ctx: &Context<'_>) -> RustyResult<(usize, Vec<Pair>)> {
        let Ok(guard) = self.state.lock() else {
            return Ok((pos, Vec::new()));
        };
        Ok(context::complete_in_context(
            &guard.catalog,
            &guard.open_prefix,
            line,
            pos,
            guard.pipe_mode,
        ))
    }
}

impl Hinter for ReplEditorHelper {
    type Hint = String;

    fn hint(&self, line: &str, pos: usize, ctx: &Context<'_>) -> Option<String> {
        let guard = self.state.lock().ok()?;
        highlight::compute_ghost_hint(&guard.catalog, &guard.open_prefix, line, pos, ctx, guard.pipe_mode)
    }
}

impl Highlighter for ReplEditorHelper {
    fn highlight<'l>(&self, line: &'l str, _pos: usize) -> Cow<'l, str> {
        highlight::highlight_sql_line(line)
    }

    fn highlight_hint<'h>(&self, hint: &'h str) -> Cow<'h, str> {
        highlight::highlight_ghost_hint(hint)
    }

    fn highlight_char(&self, _line: &str, _pos: usize, _forced: bool) -> bool {
        true
    }
}
