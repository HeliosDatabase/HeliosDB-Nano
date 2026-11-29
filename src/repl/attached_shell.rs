//! The interactive shell attached to a running server.
//!
//! The same statement scanner, display settings and completer as the
//! in-process shell ([`super::ReplShell`]); statements run through an
//! [`AttachedSession`]. Ctrl-C while a statement runs sends a CancelRequest
//! to the server; at the prompt it clears the open statement. Backslash
//! commands other than `\q`, `\conninfo`, `\timing` and the display commands
//! are refused with one line (see [`super::session::attached_refusal`]).

use super::completer::SqlCompleter;
use super::display::{self, DisplaySettings, Terminal};
use super::formatter;
use super::lexer::StatementScanner;
use super::session::{attached_refusal, AttachedSession, ShellSession};
use super::{MetaCommand, ReplConfig};
use crate::{Error, Result, StatementOutcome};
use colored::Colorize;
use rustyline::error::ReadlineError;
use rustyline::highlight::Highlighter;
use rustyline::hint::Hinter;
use rustyline::history::FileHistory;
use rustyline::validate::Validator;
use rustyline::{Editor, Helper};
use std::io::IsTerminal;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Set by the SIGINT handler while a statement runs.
static INTERRUPTED: AtomicBool = AtomicBool::new(false);

extern "C" fn on_sigint(_signal: libc::c_int) {
    INTERRUPTED.store(true, Ordering::SeqCst);
}

struct AttachedHelper {
    completer: SqlCompleter,
}

impl Helper for AttachedHelper {}
impl Validator for AttachedHelper {}
impl Highlighter for AttachedHelper {}
impl Hinter for AttachedHelper {
    type Hint = String;
}

impl rustyline::completion::Completer for AttachedHelper {
    type Candidate = rustyline::completion::Pair;

    fn complete(
        &self,
        line: &str,
        pos: usize,
        ctx: &rustyline::Context<'_>,
    ) -> rustyline::Result<(usize, Vec<Self::Candidate>)> {
        rustyline::completion::Completer::complete(&self.completer, line, pos, ctx)
    }
}

/// The interactive shell on `session`. `quiet`: no banner and no farewell.
pub fn run_attached_shell(session: &AttachedSession, config: &ReplConfig, quiet: bool) -> Result<()> {
    let mut completer = SqlCompleter::new();
    completer.set_table_names(table_names(session));
    let mut editor: Editor<AttachedHelper, FileHistory> =
        Editor::new().map_err(|e| Error::Generic(format!("Failed to create editor: {e}")))?;
    editor.set_helper(Some(AttachedHelper { completer }));
    let interactive = std::io::stdin().is_terminal();
    if interactive {
        if let Some(history_path) = &config.history_path {
            let _ = editor.load_history(history_path);
        }
    }
    let mut display = DisplaySettings::from_config(config);
    let mut show_timing = config.show_timing;

    if !quiet {
        println!();
        println!("{}", session.banner().bold());
        println!(
            "Commands: {} connection | {} timing | {} quit",
            "\\conninfo".cyan(),
            "\\timing".cyan(),
            "\\q".cyan()
        );
        println!();
    }

    // SAFETY: the handler only stores to an atomic, which is async-signal-safe.
    let previous = unsafe { libc::signal(libc::SIGINT, on_sigint as *const () as libc::sighandler_t) };

    let mut scanner = StatementScanner::new();
    loop {
        let prompt = if scanner.is_open() {
            format!("       {} ", scanner.continuation_prompt())
                .yellow()
                .to_string()
        } else {
            let marker = match session.transaction_status() {
                b'T' => "*",
                b'E' => "!",
                _ => "",
            };
            format!("{} {}{}> ", "heliosdb".green().bold(), session.role().cyan(), marker)
        };
        match editor.readline(&prompt) {
            Ok(line) => {
                let trimmed = line.trim();
                if !scanner.is_open() {
                    if trimmed.is_empty() {
                        continue;
                    }
                    if trimmed.starts_with('\\') {
                        scanner.reset();
                        if interactive {
                            let _ = editor.add_history_entry(&line);
                        }
                        match MetaCommand::parse(trimmed) {
                            Some(MetaCommand::Quit) => break,
                            Some(MetaCommand::ConnInfo) => print!("{}", session.conninfo()),
                            Some(MetaCommand::ToggleTiming) => {
                                show_timing = !show_timing;
                                println!("Timing is {}.", if show_timing { "on" } else { "off" });
                            }
                            Some(MetaCommand::SetTiming(on)) => {
                                show_timing = on;
                                println!("Timing is {}.", if show_timing { "on" } else { "off" });
                            }
                            Some(command) if apply_display_command(&mut display, &command) => {}
                            Some(_) => eprintln!(
                                "{}",
                                formatter::format_error(&attached_refusal(
                                    trimmed.split_whitespace().next().unwrap_or(trimmed)
                                ))
                            ),
                            None => eprintln!(
                                "{}",
                                formatter::format_error(&format!(
                                    "Unknown meta command: {trimmed}. Type \\h for help."
                                ))
                            ),
                        }
                        continue;
                    }
                }
                let completed = scanner.feed(&format!("{line}\n"));
                if !scanner.is_open() {
                    scanner.reset();
                }
                let ran_ddl = run_all(session, &completed, &display, show_timing, interactive, &mut editor);
                if ran_ddl {
                    if let Some(helper) = editor.helper_mut() {
                        helper.completer.set_table_names(table_names(session));
                    }
                }
            }
            Err(ReadlineError::Interrupted) => {
                if scanner.is_open() {
                    println!("^C");
                    scanner.reset();
                } else {
                    println!("Use \\q or Ctrl-D to exit");
                }
            }
            Err(ReadlineError::Eof) => {
                if let Some(open) = scanner.open_construct() {
                    eprintln!(
                        "{}",
                        formatter::format_error(&format!(
                            "unterminated {open} at end of input; the statement was not run"
                        ))
                    );
                } else {
                    let last = scanner.finish();
                    run_all(session, &last, &display, show_timing, interactive, &mut editor);
                }
                if !quiet {
                    println!("Goodbye!");
                }
                break;
            }
            Err(err) => {
                eprintln!("{}", formatter::format_error(&format!("Error: {err}")));
                break;
            }
        }
    }

    // SAFETY: restores the disposition saved above.
    unsafe {
        libc::signal(libc::SIGINT, previous);
    }
    if interactive {
        if let Some(history_path) = &config.history_path {
            let _ = editor.save_history(history_path);
        }
    }
    Ok(())
}

/// `\x`, `\pset`, `\t`, `\a`: change how rows are drawn (as the in-process
/// shell does). Returns whether `command` was one of them.
fn apply_display_command(display: &mut DisplaySettings, command: &MetaCommand) -> bool {
    let outcome = match command {
        MetaCommand::Expanded(value) => display::parse_expanded(value.as_deref(), display.expanded).map(|mode| {
            display.expanded = mode;
            display.touched = true;
            format!("Expanded display is {}.", display::expanded_name(mode))
        }),
        MetaCommand::Pset { option, value } => display.pset(option, value.as_deref()),
        MetaCommand::TuplesOnly(state) => {
            let value = state.map(|on| if on { "on" } else { "off" });
            display.pset("tuples_only", value)
        }
        MetaCommand::Aligned => display.pset("aligned", None),
        _ => return false,
    };
    match outcome {
        Ok(message) => println!("{message}"),
        Err(message) => eprintln!("{}", formatter::format_error(&message)),
    }
    true
}

/// Run `statements` in order; returns whether one of them was DDL (the table
/// names completion offers are then read again).
fn run_all(
    session: &AttachedSession,
    statements: &[String],
    display: &DisplaySettings,
    show_timing: bool,
    interactive: bool,
    editor: &mut Editor<AttachedHelper, FileHistory>,
) -> bool {
    let mut ddl = false;
    for statement in statements {
        let sql = crate::protocol::postgres::handler::pg_skip_leading_comments(statement).trim();
        if sql.is_empty() {
            continue;
        }
        if interactive {
            let _ = editor.add_history_entry(sql);
        }
        let head = sql.split_whitespace().next().unwrap_or("").to_ascii_uppercase();
        ddl |= matches!(head.as_str(), "CREATE" | "DROP" | "ALTER");
        run_one(session, sql, display, show_timing);
    }
    ddl
}

/// Run one statement; a SIGINT while it runs cancels it on the server.
fn run_one(session: &AttachedSession, sql: &str, display: &DisplaySettings, show_timing: bool) {
    INTERRUPTED.store(false, Ordering::SeqCst);
    let done = AtomicBool::new(false);
    let start = Instant::now();
    let (outcome, elapsed) = std::thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            while !done.load(Ordering::SeqCst) {
                if INTERRUPTED.swap(false, Ordering::SeqCst) {
                    session.cancel();
                }
                std::thread::park_timeout(Duration::from_millis(50));
            }
        });
        let outcome = session.run_statement(sql);
        // Measured before the watcher is joined: the round trip only.
        let elapsed = start.elapsed();
        done.store(true, Ordering::SeqCst);
        // Wake the watcher so the scope's join does not wait out its sleep.
        watcher.thread().unpark();
        (outcome, elapsed)
    });
    match outcome {
        Ok(StatementOutcome::Rows { columns, rows }) => {
            let terminal = Terminal::detect();
            let rendered = display::render(display, &columns, &rows, terminal);
            println!();
            display::print_paged(&rendered.text, display, terminal);
        }
        Ok(StatementOutcome::Affected(affected)) => {
            println!("{}", super::runner::affected_message(sql, affected).green());
        }
        Err(e) => {
            eprintln!("{}", formatter::format_error(&e.to_string()));
            return;
        }
    }
    if show_timing {
        // Measured here: the round trip, server time included.
        println!("{}", formatter::format_timing(elapsed.as_secs_f64()));
    }
}

/// The tables of the server's current schema, for completion (none when the
/// query fails).
fn table_names(session: &AttachedSession) -> Vec<String> {
    match session.run_statement(
        "SELECT table_name FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog', 'information_schema')",
    ) {
        Ok(StatementOutcome::Rows { rows, .. }) => rows
            .iter()
            .filter_map(|row| match row.values.first() {
                Some(crate::Value::String(name)) => Some(name.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}
