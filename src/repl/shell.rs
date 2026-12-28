//! REPL shell implementation

use std::collections::BTreeMap;
use std::io::IsTerminal;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use colored::Colorize;
use rustyline::error::ReadlineError;
use rustyline::history::FileHistory;
use rustyline::Editor;

use super::completion::{ReplEditorHelper, SharedEditorState};
use super::display::{self, DisplaySettings, Terminal};
use super::formatter;
use super::lexer::StatementScanner;
use super::pipe_syntax::desugar_if_pipe;
use super::{commands::MetaCommandResult, MetaCommand, ReplConfig};
use crate::{EmbeddedDatabase, Error, Result, StatementOutcome};

/// Interactive REPL shell backed by an [`EmbeddedDatabase`].
pub struct ReplShell {
    db: EmbeddedDatabase,
    config: ReplConfig,
    editor: Editor<ReplEditorHelper, FileHistory>,
    editor_state: Arc<Mutex<SharedEditorState>>,
    show_timing: bool,
    show_lsn: bool,
    /// Print no banner and no farewell (`repl -q`).
    quiet: bool,
    /// `\x`, `\pset`, `\t`, `\a`: how rows are drawn.
    display: DisplaySettings,
    /// Client-side variables set via `\set` and expanded via `:name`.
    vars: BTreeMap<String, String>,
}

impl ReplShell {
    /// Get a reference to the database (used by `--dump-on-shutdown`).
    pub fn db(&self) -> &EmbeddedDatabase {
        &self.db
    }

    /// Create a new REPL shell with context-aware SQL + Pipe-SQL completion,
    /// ghost hints, and syntax highlighting.
    pub fn new(db: EmbeddedDatabase, config: ReplConfig) -> Result<Self> {
        let (helper, editor_state) = ReplEditorHelper::new(config.pipe_syntax);
        if let Ok(mut guard) = editor_state.lock() {
            guard.catalog.refresh_from_session(&db, true);
        }

        let mut editor = Editor::new().map_err(|e| Error::Generic(format!("Failed to create editor: {}", e)))?;
        editor.set_helper(Some(helper));

        if let Some(history_path) = &config.history_path {
            let _ = editor.load_history(history_path);
        }

        let show_timing = config.show_timing;
        let display = DisplaySettings::from_config(&config);

        Ok(Self {
            db,
            config,
            editor,
            editor_state,
            show_timing,
            show_lsn: false,
            quiet: false,
            display,
            vars: BTreeMap::new(),
        })
    }

    /// Print no banner and no farewell.
    pub fn set_quiet(&mut self, quiet: bool) {
        self.quiet = quiet;
    }

    /// Run the REPL loop.
    pub fn run(&mut self) -> Result<()> {
        if !self.quiet {
            self.print_banner();
        }

        let mut scanner = StatementScanner::new();
        let interactive = std::io::stdin().is_terminal();

        loop {
            if let Ok(mut guard) = self.editor_state.lock() {
                guard.open_prefix = scanner.open_text().to_string();
                guard.pipe_mode = self.config.pipe_syntax;
            }

            let prompt = if !scanner.is_open() {
                let branch = self.db.current_branch();
                let badge = if self.config.pipe_syntax {
                    format!("[{}|pipe]", branch)
                } else {
                    format!("[{}]", branch)
                };
                format!("{} {} ", "heliosdb".green().bold(), badge.cyan()) + ">"
            } else {
                format!("       {} ", scanner.continuation_prompt())
                    .yellow()
                    .to_string()
            };

            match self.editor.readline(&prompt) {
                Ok(line) => {
                    let trimmed = line.trim();

                    if !scanner.is_open() {
                        if trimmed.is_empty() {
                            continue;
                        }

                        if trimmed.starts_with('\\') {
                            scanner.reset();
                            if interactive {
                                let _ = self.editor.add_history_entry(&line);
                            }
                            if self.run_meta_command(trimmed) {
                                break;
                            }
                            continue;
                        }
                    }

                    let completed = scanner.feed(&format!("{line}\n"));
                    if !scanner.is_open() {
                        scanner.reset();
                    }
                    if !completed.is_empty() {
                        self.run_statements(&completed, interactive);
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
                        self.run_statements(&last, interactive);
                    }
                    if !self.quiet {
                        println!("Goodbye!");
                    }
                    break;
                }
                Err(err) => {
                    eprintln!("{}", formatter::format_error(&format!("Error: {}", err)));
                    break;
                }
            }
        }

        if interactive {
            if let Some(history_path) = &self.config.history_path {
                let _ = self.editor.save_history(history_path);
            }
        }

        Ok(())
    }

    fn refresh_completion_catalog(&self, force: bool) {
        if let Ok(mut guard) = self.editor_state.lock() {
            guard.catalog.refresh_from_session(&self.db, force);
        }
    }

    fn run_statements(&mut self, statements: &[String], interactive: bool) {
        for statement in statements {
            let sql = crate::protocol::postgres::handler::pg_skip_leading_comments(statement).trim();
            if sql.is_empty() {
                continue;
            }
            if interactive {
                let _ = self.editor.add_history_entry(sql);
            }
            self.execute_sql(sql);
        }
        self.refresh_completion_catalog(false);
    }

    fn apply_display_command(&mut self, command: &MetaCommand) -> bool {
        let outcome = match command {
            MetaCommand::Expanded(value) => {
                display::parse_expanded(value.as_deref(), self.display.expanded).map(|mode| {
                    self.display.expanded = mode;
                    self.display.touched = true;
                    format!("Expanded display is {}.", display::expanded_name(mode))
                })
            }
            MetaCommand::Pset { option, value } => self.display.pset(option, value.as_deref()),
            MetaCommand::TuplesOnly(state) => {
                let value = state.map(|on| if on { "on" } else { "off" });
                self.display.pset("tuples_only", value)
            }
            MetaCommand::Aligned => self.display.pset("aligned", None),
            _ => return false,
        };
        match outcome {
            Ok(message) => println!("{message}"),
            Err(message) => eprintln!("{}", formatter::format_error(&message)),
        }
        true
    }

    fn run_meta_command(&mut self, trimmed: &str) -> bool {
        let Some(meta_cmd) = MetaCommand::parse(trimmed) else {
            eprintln!(
                "{}",
                formatter::format_error(&format!("Unknown meta command: {}. Type \\h for help.", trimmed))
            );
            return false;
        };
        if self.apply_display_command(&meta_cmd) {
            return false;
        }
        let mut stdout = std::io::stdout();
        match super::commands::apply_variable_command(&mut self.vars, &meta_cmd, &mut stdout) {
            Ok(true) => return false,
            Ok(false) => {}
            Err(msg) => {
                eprintln!("{}", formatter::format_error(&msg));
                return false;
            }
        }
        match meta_cmd.execute(&self.db, self.show_timing, Some(&self.config)) {
            Ok(MetaCommandResult::Quit) => {
                if !self.quiet {
                    println!("Goodbye!");
                }
                return true;
            }
            Ok(MetaCommandResult::ToggleTiming(new_state)) => {
                self.show_timing = new_state;
            }
            Ok(MetaCommandResult::SwitchBranch(branch_name)) => {
                if branch_name != "main" {
                    println!(
                        "{}",
                        format!("Switched to branch '{}' with data isolation enabled.", branch_name).green()
                    );
                    println!("{}", "  Data changes on this branch are isolated from main.".dimmed());
                }
                self.refresh_completion_catalog(true);
            }
            Ok(MetaCommandResult::ToggleLsn(_)) => {
                self.show_lsn = !self.show_lsn;
                println!(
                    "LSN display is {}",
                    if self.show_lsn { "on".green() } else { "off".red() }
                );
            }
            Ok(MetaCommandResult::SetPipeMode(next)) => {
                self.config.pipe_syntax = next;
                if let Ok(mut guard) = self.editor_state.lock() {
                    guard.pipe_mode = next;
                }
            }
            Ok(MetaCommandResult::SetPipeEcho(next)) => {
                self.config.pipe_echo = next;
            }
            Ok(MetaCommandResult::ConfigReloaded(new_config)) => {
                self.show_timing = new_config.show_timing;
                self.display = DisplaySettings::from_config(&new_config);
                self.config = new_config;
                if let Ok(mut guard) = self.editor_state.lock() {
                    guard.pipe_mode = self.config.pipe_syntax;
                }
            }
            Ok(MetaCommandResult::Continue) => {
                self.refresh_completion_catalog(false);
            }
            Err(e) => {
                eprintln!("{}", formatter::format_error(&e.to_string()));
                if e.is_retryable() {
                    eprintln!("retryable: yes");
                }
            }
        }
        false
    }

    fn execute_sql(&mut self, sql: &str) {
        let expanded = super::commands::expand_variables(sql, &self.vars);
        let sql = expanded.as_str();
        if sql.trim().is_empty() {
            return;
        }

        let start = Instant::now();

        if crate::sql::Parser::is_use_branch(sql) {
            let bound = crate::sql::Parser::parse_use_branch_sql(sql)
                .and_then(|branch_name| self.db.switch_branch(&branch_name).map(|_| branch_name));
            match bound {
                Ok(branch_name) => {
                    println!("{}", format!("Switched to branch: {}", branch_name).green());
                    if branch_name != "main" {
                        println!("{}", "  Data isolation enabled for this branch.".dimmed());
                    }
                    if self.show_timing {
                        println!("{}", formatter::format_timing(start.elapsed().as_secs_f64()));
                    }
                    self.refresh_completion_catalog(true);
                    return;
                }
                Err(e) => {
                    eprintln!("{}", formatter::format_error(&e.to_string()));
                    return;
                }
            }
        }

        let col_lookup = |rel: &str| -> Option<Vec<String>> {
            let _scope = self.db.embedded_catalog_scope();
            self.db
                .storage
                .catalog()
                .get_table_schema(rel)
                .ok()
                .map(|s| s.columns.iter().map(|c| c.name.clone()).collect())
        };
        let effective_sql = match desugar_if_pipe(sql, self.config.pipe_syntax, Some(&col_lookup)) {
            Ok(s) => {
                if self.config.pipe_echo && matches!(&s, std::borrow::Cow::Owned(_)) {
                    println!("-- SQL: {s};");
                }
                s
            }
            Err(msg) => {
                eprintln!("{}", formatter::format_error(&msg));
                return;
            }
        };

        match self.db.run_statement(&effective_sql) {
            Ok(StatementOutcome::Rows { columns, rows }) => {
                let duration = start.elapsed();
                let terminal = Terminal::detect();
                let rendered = display::render(&self.display, &columns, &rows, terminal);
                println!();
                display::print_paged(&rendered.text, &self.display, terminal);
                if self.show_timing {
                    println!("{}", formatter::format_timing(duration.as_secs_f64()));
                }
                if self.show_lsn {
                    if let Some(lsn) = self.db.current_lsn() {
                        println!("{}", format!("LSN: {}", lsn).dimmed());
                    }
                }
            }
            Ok(StatementOutcome::Affected(affected)) => {
                let duration = start.elapsed();
                let message = super::runner::affected_message(&effective_sql, affected);

                println!("{}", message.green());
                if self.show_timing {
                    println!("{}", formatter::format_timing(duration.as_secs_f64()));
                }
                if self.show_lsn {
                    if let Some(lsn) = self.db.current_lsn() {
                        println!("{}", format!("LSN: {}", lsn).dimmed());
                    }
                }
            }
            Err(e) => {
                eprintln!("{}", formatter::format_error(&e.to_string()));
                if e.is_retryable() {
                    eprintln!("retryable: yes");
                }
            }
        }
    }

    fn print_banner(&self) {
        println!();
        println!("╔═══════════════════════════════════════════════════════════════╗");
        println!(
            "║  {} {}{}",
            "HeliosDB Nano".bold().cyan(),
            format!("v{}", env!("CARGO_PKG_VERSION")).bold().green(),
            "                                    ║"
        );
        println!(
            "║  {}  ║",
            "PostgreSQL-compatible database with enterprise features".dimmed()
        );
        println!("╚═══════════════════════════════════════════════════════════════╝");
        println!();

        println!("{}", "Key Features:".bold());
        println!("  {} PostgreSQL & MySQL wire protocol compatible", "•".cyan());
        println!(
            "  {} Pipe SQL (`|>`, FROM-first) with column+type autocomplete",
            "•".cyan()
        );
        println!("  {} Multi-tenancy with Row-Level Security (RLS)", "•".cyan());
        println!("  {} Copy-on-write branching & time-travel queries", "•".cyan());
        println!("  {} Vector HNSW search & Encryption at rest (AES-256-GCM)", "•".cyan());
        println!();

        println!(
            "Mode: {} (in-process{}){}",
            "REPL".bold().yellow(),
            if self.config.pipe_syntax { ", Pipe SQL on" } else { "" },
            if !self.config.pipe_syntax {
                format!(" — tip: type {} for FROM-first Pipe SQL", "\\pipe on".cyan())
            } else {
                String::new()
            }
        );
        println!();

        println!(
            "Commands: {} help | {} tables | {} pipe SQL | {} import | {} quit",
            "\\h".cyan(),
            "\\d".cyan(),
            "\\pipe".cyan(),
            "\\import".cyan(),
            "\\q".cyan()
        );
        println!();
    }
}
