//! The interactive shell attached to a running server.
//!
//! Shares the statement scanner, display settings, Pipe SQL (`|>`), context-aware
//! completion, syntax highlighter, ghost hinter, and dictionary-SQL-backed
//! developer commands with [`super::ReplShell`]; statements run over
//! [`AttachedSession`]. In-process-only commands (`\stats`, `\dump`, …) are
//! refused cleanly with [`super::session::attached_refusal`].

use std::collections::BTreeMap;
use std::io::IsTerminal;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use colored::Colorize;
use rustyline::error::ReadlineError;
use rustyline::history::FileHistory;
use rustyline::Editor;

use super::completion::{ReplEditorHelper, SharedEditorState};
use super::dev_commands::{self, DevCommandOutcome};
use super::display::{self, DisplaySettings, Terminal};
use super::formatter;
use super::lexer::StatementScanner;
use super::pipe_syntax::desugar_if_pipe;
use super::session::{attached_refusal, AttachedSession, ShellSession};
use super::{MetaCommand, ReplConfig};
use crate::{Error, Result, StatementOutcome};

/// Set by the SIGINT handler while a statement runs.
static INTERRUPTED: AtomicBool = AtomicBool::new(false);

extern "C" fn on_sigint(_signal: libc::c_int) {
    INTERRUPTED.store(true, Ordering::SeqCst);
}

/// The interactive shell on `session`. `quiet`: no banner and no farewell.
pub fn run_attached_shell(session: &AttachedSession, config: &ReplConfig, quiet: bool) -> Result<()> {
    let mut pipe_mode = config.pipe_syntax;
    let mut pipe_echo = config.pipe_echo;
    let (helper, editor_state) = ReplEditorHelper::new(pipe_mode);
    if let Ok(mut guard) = editor_state.lock() {
        guard.catalog.refresh_from_session(session, true);
    }

    let mut editor: Editor<ReplEditorHelper, FileHistory> =
        Editor::new().map_err(|e| Error::Generic(format!("Failed to create editor: {e}")))?;
    editor.set_helper(Some(helper));
    let interactive = std::io::stdin().is_terminal();
    if interactive {
        if let Some(history_path) = &config.history_path {
            let _ = editor.load_history(history_path);
        }
    }
    let mut display = DisplaySettings::from_config(config);
    let mut show_timing = config.show_timing;
    let mut vars: BTreeMap<String, String> = BTreeMap::new();

    if !quiet {
        println!();
        println!("{}", session.banner().bold());
        println!(
            "Commands: {} connection | {} tables | {} pipe SQL | {} timing | {} quit",
            "\\conninfo".cyan(),
            "\\d".cyan(),
            "\\pipe".cyan(),
            "\\timing".cyan(),
            "\\q".cyan()
        );
        println!();
    }

    // SAFETY: the handler only stores to an atomic, which is async-signal-safe.
    let previous = unsafe { libc::signal(libc::SIGINT, on_sigint as *const () as libc::sighandler_t) };

    let mut scanner = StatementScanner::new();
    loop {
        if let Ok(mut guard) = editor_state.lock() {
            guard.open_prefix = scanner.open_text().to_string();
            guard.pipe_mode = pipe_mode;
        }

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
            let pipe_tag = if pipe_mode { "|pipe" } else { "" };
            format!(
                "{} {}{}{}> ",
                "heliosdb".green().bold(),
                session.role().cyan(),
                pipe_tag.cyan(),
                marker
            )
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
                        if handle_attached_meta(
                            session,
                            trimmed,
                            &mut display,
                            &mut show_timing,
                            &mut pipe_mode,
                            &mut pipe_echo,
                            &mut vars,
                            &editor_state,
                            interactive,
                        ) {
                            break;
                        }
                        continue;
                    }
                }
                let completed = scanner.feed(&format!("{line}\n"));
                if !scanner.is_open() {
                    scanner.reset();
                }
                let ran_ddl = run_all(
                    session,
                    &completed,
                    &display,
                    show_timing,
                    pipe_mode,
                    pipe_echo,
                    &vars,
                    &editor_state,
                    interactive,
                    &mut editor,
                );
                if ran_ddl {
                    if let Ok(mut guard) = editor_state.lock() {
                        guard.catalog.refresh_from_session(session, true);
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
                    run_all(
                        session,
                        &last,
                        &display,
                        show_timing,
                        pipe_mode,
                        pipe_echo,
                        &vars,
                        &editor_state,
                        interactive,
                        &mut editor,
                    );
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

#[allow(clippy::too_many_arguments)]
fn handle_attached_meta(
    session: &AttachedSession,
    trimmed: &str,
    display: &mut DisplaySettings,
    show_timing: &mut bool,
    pipe_mode: &mut bool,
    pipe_echo: &mut bool,
    vars: &mut BTreeMap<String, String>,
    editor_state: &Arc<Mutex<SharedEditorState>>,
    interactive: bool,
) -> bool {
    let Some(command) = MetaCommand::parse(trimmed) else {
        eprintln!(
            "{}",
            formatter::format_error(&format!("Unknown meta command: {trimmed}. Type \\h for help."))
        );
        return false;
    };

    match &command {
        MetaCommand::Quit => return true,
        MetaCommand::ConnInfo => {
            print!("{}", session.conninfo());
            return false;
        }
        MetaCommand::ToggleTiming => {
            *show_timing = !*show_timing;
            println!("Timing is {}.", if *show_timing { "on" } else { "off" });
            return false;
        }
        MetaCommand::SetTiming(on) => {
            *show_timing = *on;
            println!("Timing is {}.", if *show_timing { "on" } else { "off" });
            return false;
        }
        _ if apply_display_command(display, &command) => return false,
        _ => {}
    }
    let mut stdout = std::io::stdout();
    match super::commands::apply_variable_command(vars, &command, &mut stdout) {
        Ok(true) => return false,
        Ok(false) => {}
        Err(msg) => {
            eprintln!("{}", formatter::format_error(&msg));
            return false;
        }
    }

    let col_lookup =
        |rel: &str| -> Option<Vec<String>> { editor_state.lock().ok().and_then(|g| g.catalog.column_names_of(rel)) };
    let mut stdout = std::io::stdout();
    let res = match &command {
        MetaCommand::Pipe(arg) => dev_commands::execute_pipe_meta_with_session(
            Some(session),
            arg.as_deref(),
            *pipe_mode,
            *pipe_echo,
            Some(&col_lookup),
            &mut stdout,
        ),
        MetaCommand::Import { path, table } => {
            let r = dev_commands::execute_import(session, path, table.as_deref(), &mut stdout)
                .map(|()| DevCommandOutcome::Handled);
            if r.is_ok() {
                if let Ok(mut guard) = editor_state.lock() {
                    guard.catalog.refresh_from_session(session, true);
                }
            }
            r
        }
        MetaCommand::Export { source, path, format } => dev_commands::execute_export(
            session,
            source,
            path,
            format.as_deref(),
            *pipe_mode,
            Some(&col_lookup),
            &mut stdout,
        )
        .map(|()| DevCommandOutcome::Handled),
        MetaCommand::Diff { source, target, table } => {
            dev_commands::execute_diff(session, source, target.as_deref(), table.as_deref(), &mut stdout)
                .map(|()| DevCommandOutcome::Handled)
        }
        MetaCommand::Bench { iterations, query } => {
            dev_commands::execute_bench(session, *iterations, query, *pipe_mode, Some(&col_lookup), &mut stdout)
                .map(|()| DevCommandOutcome::Handled)
        }
        MetaCommand::Watch { seconds, query } => dev_commands::execute_watch(
            session,
            *seconds,
            query,
            *pipe_mode,
            Some(&col_lookup),
            display,
            interactive,
            Some(&INTERRUPTED),
            &mut stdout,
        )
        .map(|()| DevCommandOutcome::Handled),
        _ => dev_commands::try_execute_attached_dictionary_meta(
            session,
            &command,
            *pipe_mode,
            Some(&col_lookup),
            &mut stdout,
        ),
    };

    match res {
        Ok(DevCommandOutcome::SetPipeMode(next)) => {
            *pipe_mode = next;
        }
        Ok(DevCommandOutcome::SetPipeEcho(next)) => {
            *pipe_echo = next;
        }
        Ok(DevCommandOutcome::Handled) => {}
        Ok(DevCommandOutcome::NotHandled) => {
            eprintln!(
                "{}",
                formatter::format_error(&attached_refusal(trimmed.split_whitespace().next().unwrap_or(trimmed)))
            );
        }
        Err(e) => eprintln!("{}", formatter::format_error(&e.to_string())),
    }
    false
}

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

#[allow(clippy::too_many_arguments)]
fn run_all(
    session: &AttachedSession,
    statements: &[String],
    display: &DisplaySettings,
    show_timing: bool,
    pipe_mode: bool,
    pipe_echo: bool,
    vars: &BTreeMap<String, String>,
    editor_state: &Arc<Mutex<SharedEditorState>>,
    interactive: bool,
    editor: &mut Editor<ReplEditorHelper, FileHistory>,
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
        let expanded = super::commands::expand_variables(sql, vars);
        let col_lookup = |rel: &str| -> Option<Vec<String>> {
            editor_state.lock().ok().and_then(|g| g.catalog.column_names_of(rel))
        };
        let effective = match desugar_if_pipe(&expanded, pipe_mode, Some(&col_lookup)) {
            Ok(s) => {
                if pipe_echo && matches!(&s, std::borrow::Cow::Owned(_)) {
                    println!("-- SQL: {s};");
                }
                s
            }
            Err(msg) => {
                eprintln!("{}", formatter::format_error(&msg));
                continue;
            }
        };
        let head = effective.split_whitespace().next().unwrap_or("").to_ascii_uppercase();
        ddl |= matches!(head.as_str(), "CREATE" | "DROP" | "ALTER" | "USE");
        run_one(session, &effective, display, show_timing);
    }
    ddl
}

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
        let elapsed = start.elapsed();
        done.store(true, Ordering::SeqCst);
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
        println!("{}", formatter::format_timing(elapsed.as_secs_f64()));
    }
}
