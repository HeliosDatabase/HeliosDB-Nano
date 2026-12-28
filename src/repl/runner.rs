//! Script and pipe mode: `repl -c SQL`, `repl -f FILE`.
//!
//! The statements of the commands and files run in order through
//! [`crate::EmbeddedDatabase::run_statement`], so rows and affected counts are decided
//! once, by the engine. Results go to stdout through the writer of the chosen
//! format, errors to stderr, and the exit code says how it went:
//!
//! * `0` every statement ran;
//! * `1` usage or a fatal error (a file that cannot be read);
//! * `2` the database could not be opened (decided by the caller);
//! * `3` a statement failed.
//!
//! Nothing here reads or writes a history file or prints a banner.

use super::formatter;
use super::session::ShellSession;
use super::writers::{writer_for, ResultWriter, WriterOptions};
use super::OutputFormat;
use crate::protocol::postgres::handler::{pg_skip_leading_comments, pg_split_sql_respecting_quotes};
use crate::StatementOutcome;
use std::collections::BTreeMap;
use std::io::{self, Read, Write};

/// Every statement ran.
pub const EXIT_OK: i32 = 0;
/// Usage, or a fatal error such as a file that cannot be read.
pub const EXIT_FATAL: i32 = 1;
/// The database could not be opened.
pub const EXIT_OPEN: i32 = 2;
/// A statement failed.
pub const EXIT_STATEMENT: i32 = 3;

/// What to run and how to print it.
#[derive(Debug, Clone)]
pub struct BatchOptions {
    /// `-c` strings, run first, in order.
    pub commands: Vec<String>,
    /// `-f` files, run after the commands, in order; `-` is standard input.
    pub files: Vec<String>,
    /// How rows are written.
    pub format: OutputFormat,
    /// The text a NULL is written as; `None` is the format's own.
    pub null: Option<String>,
    /// No header row and no row-count footer.
    pub tuples_only: bool,
    /// One transaction around everything: `BEGIN` first, `COMMIT` last,
    /// `ROLLBACK` at the first failure. DDL is not transactional in Nano, and a
    /// `CALL` or a user-defined function inside an explicit transaction is
    /// refused, so the rollback is complete only for data changes.
    pub single_transaction: bool,
    /// Stop at the first failing statement (otherwise run on and exit 3 at the end).
    pub on_error_stop: bool,
    /// Enable Pipe SQL (`|>`, `FROM` comes first) desugaring in script/command mode.
    pub pipe_syntax: bool,
}

impl Default for BatchOptions {
    fn default() -> Self {
        Self {
            commands: Vec::new(),
            files: Vec::new(),
            format: OutputFormat::Table,
            null: None,
            tuples_only: false,
            single_transaction: false,
            on_error_stop: true,
            pipe_syntax: false,
        }
    }
}

/// How a statement is reported when it fails.
fn report_error(
    err: &mut dyn Write,
    format: OutputFormat,
    number: usize,
    sql: &str,
    message: &str,
    retryable: bool,
) -> io::Result<()> {
    if matches!(format, OutputFormat::Json | OutputFormat::Jsonl) {
        let object = if retryable {
            serde_json::json!({
                "error": message,
                "statement": number,
                "sql": sql,
                "retryable": true,
            })
        } else {
            serde_json::json!({
                "error": message,
                "statement": number,
                "sql": sql,
            })
        };
        writeln!(err, "{object}")
    } else {
        writeln!(err, "{}", formatter::format_error(message))?;
        if retryable {
            writeln!(err, "retryable: yes")?;
        }
        Ok(())
    }
}

/// What the shell prints for a statement that returned no rows.
pub(crate) fn affected_message(sql: &str, affected: u64) -> String {
    let upper = sql.trim().to_uppercase();
    if upper.starts_with("CREATE") || upper.starts_with("DROP") {
        "Query OK".to_string()
    } else {
        format!("Query OK, {affected} row(s) affected")
    }
}

/// One piece of a script: a SQL statement or a backslash command line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ScriptItem {
    /// A SQL statement (without its terminator).
    Sql(String),
    /// A backslash command, whole line.
    Meta(String),
}

/// Split a script into SQL statements and backslash command lines. A line whose
/// first non-blank character is a backslash is a command when no SQL statement
/// is open; otherwise it belongs to the statement being typed.
pub(crate) fn split_script(text: &str) -> Vec<ScriptItem> {
    fn flush(buffer: &mut String, items: &mut Vec<ScriptItem>) {
        if !buffer.trim().is_empty() {
            items.extend(
                pg_split_sql_respecting_quotes(buffer)
                    .into_iter()
                    .map(|s| ScriptItem::Sql(s.trim().to_string())),
            );
        }
        buffer.clear();
    }
    let mut items = Vec::new();
    let mut buffer = String::new();
    // The line terminators are kept as written: a string literal that spans
    // lines keeps its `\r\n`.
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim();
        // Only a backslash line asks whether a statement is open, so a long
        // SQL-only file is not re-scanned once per line.
        if trimmed.starts_with('\\') && !statement_open(&buffer) {
            flush(&mut buffer, &mut items);
            items.push(ScriptItem::Meta(trimmed.to_string()));
        } else {
            buffer.push_str(line);
            if !line.ends_with('\n') {
                buffer.push('\n');
            }
        }
    }
    flush(&mut buffer, &mut items);
    items
}

/// Whether `buffer` ends inside a statement: text after its last `;`, or an
/// open quote, dollar quote or block comment. A probe appended on a line of its
/// own is a statement of its own exactly when nothing is open; comments after
/// the last `;` do not open one.
fn statement_open(buffer: &str) -> bool {
    const PROBE: &str = "\u{1}";
    let probed = format!("{buffer}\n{PROBE}");
    match pg_split_sql_respecting_quotes(&probed).last() {
        Some(last) => pg_skip_leading_comments(last).trim() != PROBE,
        None => true,
    }
}

/// Run one backslash command of a script. `Ok(true)` means quit.
///
/// In an attached session only `\q` and `\conninfo` run; every other command
/// reads the process's own database and is refused with one line.
fn run_meta(
    session: &dyn ShellSession,
    line: &str,
    pipe_mode: &mut bool,
    pipe_echo: &mut bool,
    vars: &mut BTreeMap<String, String>,
    out: &mut dyn Write,
) -> Result<bool, String> {
    let Some(command) = super::MetaCommand::parse(line) else {
        return Err(format!("Unknown meta command: {line}. Type \\h for help."));
    };
    if super::commands::apply_variable_command(vars, &command, out)? {
        return Ok(false);
    }
    let col_lookup_owned = super::completion::CompletionCatalog::new();
    let mut catalog = col_lookup_owned;
    if matches!(
        command,
        super::MetaCommand::Pipe(_)
            | super::MetaCommand::Export { .. }
            | super::MetaCommand::Bench { .. }
            | super::MetaCommand::Watch { .. }
    ) {
        catalog.refresh_from_session(session, true);
    }
    let col_lookup = |rel: &str| catalog.column_names_of(rel);

    match &command {
        super::MetaCommand::Pipe(arg) => {
            match super::dev_commands::execute_pipe_meta_with_session(
                Some(session),
                arg.as_deref(),
                *pipe_mode,
                *pipe_echo,
                Some(&col_lookup),
                out,
            )
            .map_err(|e| e.to_string())?
            {
                super::dev_commands::DevCommandOutcome::SetPipeMode(next) => {
                    *pipe_mode = next;
                    return Ok(false);
                }
                super::dev_commands::DevCommandOutcome::SetPipeEcho(next) => {
                    *pipe_echo = next;
                    return Ok(false);
                }
                _ => return Ok(false),
            }
        }
        super::MetaCommand::Import { path, table } => {
            super::dev_commands::execute_import(session, path, table.as_deref(), out).map_err(|e| e.to_string())?;
            return Ok(false);
        }
        super::MetaCommand::Export { source, path, format } => {
            super::dev_commands::execute_export(
                session,
                source,
                path,
                format.as_deref(),
                *pipe_mode,
                Some(&col_lookup),
                out,
            )
            .map_err(|e| e.to_string())?;
            return Ok(false);
        }
        super::MetaCommand::Diff { source, target, table } => {
            super::dev_commands::execute_diff(session, source, target.as_deref(), table.as_deref(), out)
                .map_err(|e| e.to_string())?;
            return Ok(false);
        }
        super::MetaCommand::Bench { iterations, query } => {
            super::dev_commands::execute_bench(session, *iterations, query, *pipe_mode, Some(&col_lookup), out)
                .map_err(|e| e.to_string())?;
            return Ok(false);
        }
        super::MetaCommand::Watch { seconds, query } => {
            super::dev_commands::execute_watch(
                session,
                *seconds,
                query,
                *pipe_mode,
                Some(&col_lookup),
                &super::display::DisplaySettings::default(),
                false,
                None,
                out,
            )
            .map_err(|e| e.to_string())?;
            return Ok(false);
        }
        super::MetaCommand::RecommendIndexes(_) => {
            super::dev_commands::try_execute_attached_dictionary_meta(
                session,
                &command,
                *pipe_mode,
                Some(&col_lookup),
                out,
            )
            .map_err(|e| e.to_string())?;
            return Ok(false);
        }
        _ => {}
    }

    let Some(db) = session.embedded() else {
        return match &command {
            super::MetaCommand::Quit => Ok(true),
            super::MetaCommand::ConnInfo => {
                let _ = write!(out, "{}", session.conninfo());
                Ok(false)
            }
            _ => match super::dev_commands::try_execute_attached_dictionary_meta(
                session,
                &command,
                *pipe_mode,
                Some(&col_lookup),
                out,
            ) {
                Ok(super::dev_commands::DevCommandOutcome::Handled) => Ok(false),
                Ok(_) => Err(super::session::attached_refusal(
                    line.split_whitespace().next().unwrap_or(line),
                )),
                Err(e) => Err(e.to_string()),
            },
        };
    };
    let mut cfg = super::ReplConfig {
        pipe_syntax: *pipe_mode,
        pipe_echo: *pipe_echo,
        ..super::ReplConfig::default()
    };
    match command.execute(db, false, Some(&cfg)) {
        Ok(super::commands::MetaCommandResult::Quit) => Ok(true),
        Ok(super::commands::MetaCommandResult::SetPipeMode(next)) => {
            *pipe_mode = next;
            cfg.pipe_syntax = next;
            Ok(false)
        }
        Ok(super::commands::MetaCommandResult::SetPipeEcho(next)) => {
            *pipe_echo = next;
            cfg.pipe_echo = next;
            Ok(false)
        }
        Ok(_) => Ok(false),
        Err(error) => Err(error.to_string()),
    }
}

/// Run the statements of `options` against `db`; returns the exit code.
///
/// `stdin` is read only when a file is `-`.
pub fn run_batch(
    db: &dyn ShellSession,
    options: &BatchOptions,
    stdin: &mut dyn Read,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> i32 {
    // Read everything first: an unreadable file is a usage error, and nothing runs.
    let mut texts: Vec<String> = options.commands.clone();
    for file in &options.files {
        let mut text = String::new();
        let read = if file == "-" {
            stdin.read_to_string(&mut text).map(|_| ())
        } else {
            std::fs::read_to_string(file).map(|content| text = content)
        };
        if let Err(error) = read {
            let _ = writeln!(
                err,
                "{}",
                formatter::format_error(&format!(
                    "cannot read {}: {error}",
                    if file == "-" { "standard input" } else { file }
                ))
            );
            return EXIT_FATAL;
        }
        texts.push(text);
    }
    let statements: Vec<ScriptItem> = texts.iter().flat_map(|text| split_script(text)).collect();

    let mut writer: Box<dyn ResultWriter> = writer_for(
        options.format,
        WriterOptions {
            null: options.null.clone(),
            tuples_only: options.tuples_only,
        },
    );
    let mut failed = false;
    let mut pipe_mode = options.pipe_syntax;
    let mut pipe_echo = false;
    let mut vars: BTreeMap<String, String> = BTreeMap::new();

    let mut run = |sql: &str,
                   pipe_on: bool,
                   pipe_echo_on: bool,
                   number: usize,
                   out: &mut dyn Write,
                   err: &mut dyn Write|
     -> io::Result<bool> {
        let mut catalog = super::completion::CompletionCatalog::new();
        if pipe_on && super::pipe_syntax::looks_like_pipe_query(sql) {
            catalog.refresh_from_session(db, true);
        }
        let col_lookup = |rel: &str| catalog.column_names_of(rel);
        let effective = match super::pipe_syntax::desugar_if_pipe(sql, pipe_on, Some(&col_lookup)) {
            Ok(s) => {
                if pipe_echo_on && matches!(&s, std::borrow::Cow::Owned(_)) {
                    let _ = writeln!(out, "-- SQL: {s};");
                }
                s
            }
            Err(msg) => {
                report_error(err, options.format, number, sql, &msg, false)?;
                return Ok(false);
            }
        };
        match db.run_statement(&effective) {
            Ok(StatementOutcome::Rows { columns, rows }) => {
                writer.write_rows(out, &columns, &rows)?;
                Ok(true)
            }
            Ok(StatementOutcome::Affected(affected)) => {
                if options.format == OutputFormat::Table {
                    writeln!(out, "{}", affected_message(&effective, affected))?;
                }
                Ok(true)
            }
            Err(error) => {
                report_error(
                    err,
                    options.format,
                    number,
                    sql,
                    &error.to_string(),
                    error.is_retryable(),
                )?;
                Ok(false)
            }
        }
    };

    let outcome = (|| -> io::Result<()> {
        if options.single_transaction {
            if !run("BEGIN", false, false, 0, out, err)? {
                failed = true;
                return Ok(());
            }
        }
        for (index, item) in statements.iter().enumerate() {
            let sql = match item {
                ScriptItem::Sql(statement) => pg_skip_leading_comments(statement).trim(),
                ScriptItem::Meta(line) => {
                    out.flush()?;
                    match run_meta(db, line, &mut pipe_mode, &mut pipe_echo, &mut vars, out) {
                        Ok(true) => break,
                        Ok(false) => {}
                        Err(message) => {
                            report_error(err, options.format, index + 1, line, &message, false)?;
                            failed = true;
                            if options.single_transaction {
                                let _ = run("ROLLBACK", false, false, 0, out, err)?;
                                return Ok(());
                            }
                            if options.on_error_stop {
                                return Ok(());
                            }
                        }
                    }
                    continue;
                }
            };
            if sql.is_empty() {
                continue;
            }
            let expanded = super::commands::expand_variables(sql, &vars);
            if !run(&expanded, pipe_mode, pipe_echo, index + 1, out, err)? {
                failed = true;
                if options.single_transaction {
                    // Rolled back whatever the on-error setting: a half-applied script is not wanted.
                    let _ = run("ROLLBACK", false, false, 0, out, err)?;
                    return Ok(());
                }
                if options.on_error_stop {
                    return Ok(());
                }
            }
        }
        if options.single_transaction && !failed && !run("COMMIT", false, false, statements.len() + 1, out, err)? {
            failed = true;
        }
        Ok(())
    })();

    match outcome {
        Ok(()) => {}
        // The reader went away (`| head`): not a failure of the script.
        Err(error) if error.kind() == io::ErrorKind::BrokenPipe => return EXIT_OK,
        Err(error) => {
            let _ = writeln!(
                err,
                "{}",
                formatter::format_error(&format!("cannot write the output: {error}"))
            );
            return EXIT_FATAL;
        }
    }
    let _ = out.flush();
    if failed {
        EXIT_STATEMENT
    } else {
        EXIT_OK
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

    use super::*;
    use crate::EmbeddedDatabase;

    fn run(options: &BatchOptions) -> (i32, String, String) {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = run_batch(&db, options, &mut io::empty(), &mut out, &mut err);
        (code, String::from_utf8(out).unwrap(), String::from_utf8(err).unwrap())
    }

    fn commands(commands: &[&str], format: OutputFormat) -> BatchOptions {
        BatchOptions {
            commands: commands.iter().map(|c| (*c).to_string()).collect(),
            format,
            ..BatchOptions::default()
        }
    }

    #[test]
    fn a_script_mixes_commands_and_statements() {
        let items = split_script("CREATE TABLE t (a INT);\n\\dt\nSELECT 1\n;\n  \\q\n");
        assert_eq!(
            items,
            vec![
                ScriptItem::Sql("CREATE TABLE t (a INT)".into()),
                ScriptItem::Meta("\\dt".into()),
                ScriptItem::Sql("SELECT 1".into()),
                ScriptItem::Meta("\\q".into()),
            ]
        );
    }

    #[test]
    fn a_backslash_line_inside_an_open_statement_is_sql() {
        // A comment after a complete statement does not open one.
        let items = split_script("SELECT 1;\n-- note\n\\dt\n");
        assert_eq!(
            items,
            vec![ScriptItem::Sql("SELECT 1".into()), ScriptItem::Meta("\\dt".into())]
        );
        // Inside a string literal the line is text of the literal.
        let items = split_script("SELECT 'a\n\\dt\nb';\n");
        assert_eq!(items, vec![ScriptItem::Sql("SELECT 'a\n\\dt\nb'".into())]);
        // Inside an unfinished statement too.
        assert!(statement_open("SELECT 1\n"));
        assert!(!statement_open(""));
        assert!(!statement_open("SELECT 1;\n/* done */\n"));
        assert!(statement_open("SELECT 1; /* open\n"));
    }

    #[test]
    fn a_backslash_command_runs_and_an_unknown_one_exits_3() {
        let (code, _, err) = run(&commands(&["CREATE TABLE t (a INT); \n\\dt"], OutputFormat::Csv));
        assert_eq!((code, err.as_str()), (0, ""));
        let (code, _, err) = run(&commands(&["\\nosuchcommand"], OutputFormat::Csv));
        assert_eq!(code, EXIT_STATEMENT);
        assert!(err.contains("Unknown meta command"), "{err}");
    }

    #[test]
    fn a_typed_json_row() {
        let (code, out, err) = run(&commands(&["SELECT 1 AS a"], OutputFormat::Json));
        assert_eq!((code, out.as_str(), err.as_str()), (0, "[{\"a\":1}]\n", ""));
    }

    #[test]
    fn a_failing_statement_exits_3_and_prints_nothing_on_stdout() {
        let (code, out, err) = run(&commands(&["SELEC 1"], OutputFormat::Table));
        assert_eq!(code, EXIT_STATEMENT);
        assert_eq!(out, "");
        assert!(err.starts_with("ERROR:"), "{err}");
    }

    #[test]
    fn json_errors_are_one_object_each() {
        let (code, _, err) = run(&commands(&["SELEC 1"], OutputFormat::Json));
        assert_eq!(code, EXIT_STATEMENT);
        let object: serde_json::Value = serde_json::from_str(err.trim()).unwrap();
        assert_eq!(object["statement"], 1);
        assert_eq!(object["sql"], "SELEC 1");
        assert!(object["error"].as_str().unwrap().contains("parse"));
    }

    #[test]
    fn on_error_stop_stops_and_off_continues() {
        let mut options = commands(&["SELEC 1; SELECT 2 AS two;"], OutputFormat::Csv);
        let (code, out, _) = run(&options);
        assert_eq!((code, out.as_str()), (EXIT_STATEMENT, ""));
        options.on_error_stop = false;
        let (code, out, _) = run(&options);
        assert_eq!((code, out.as_str()), (EXIT_STATEMENT, "two\n2\n"));
    }

    #[test]
    fn single_transaction_rolls_back_data_changes() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();
        let options = BatchOptions {
            commands: vec![
                "INSERT INTO t VALUES (1);".into(),
                "INSERT INTO t VALUES (2);".into(),
                "INSERT INTO t VALUES (2);".into(),
                "INSERT INTO t VALUES (3);".into(),
            ],
            format: OutputFormat::Csv,
            single_transaction: true,
            ..BatchOptions::default()
        };
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = run_batch(&db, &options, &mut io::empty(), &mut out, &mut err);
        assert_eq!(code, EXIT_STATEMENT);
        let (rows, _) = db.query_with_columns("SELECT id FROM t").unwrap();
        assert!(rows.is_empty(), "{rows:?}");
    }

    #[test]
    fn a_file_that_cannot_be_read_is_a_usage_error() {
        let options = BatchOptions {
            files: vec!["/nonexistent/script.sql".into()],
            ..BatchOptions::default()
        };
        let (code, out, err) = run(&options);
        assert_eq!((code, out.as_str()), (EXIT_FATAL, ""));
        assert!(err.contains("cannot read /nonexistent/script.sql"), "{err}");
    }

    #[test]
    fn standard_input_is_a_file_named_dash() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        let options = BatchOptions {
            files: vec!["-".into()],
            format: OutputFormat::Csv,
            ..BatchOptions::default()
        };
        let mut input: &[u8] = b"SELECT 1 AS a;\nSELECT 2 AS b";
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = run_batch(&db, &options, &mut input, &mut out, &mut err);
        assert_eq!(code, 0);
        assert_eq!(String::from_utf8(out).unwrap(), "a\n1\nb\n2\n");
    }

    #[test]
    fn affected_counts_print_only_in_the_table_format() {
        let (_, out, _) = run(&commands(
            &["CREATE TABLE t (id INT); INSERT INTO t VALUES (1);"],
            OutputFormat::Table,
        ));
        assert_eq!(out, "Query OK\nQuery OK, 1 row(s) affected\n");
        let (_, out, _) = run(&commands(
            &["CREATE TABLE t (id INT); INSERT INTO t VALUES (1);"],
            OutputFormat::Csv,
        ));
        assert_eq!(out, "");
    }

    #[test]
    fn set_and_unset_expand_variables_in_batch_scripts() {
        let (code, out, err) = run(&commands(
            &[
                "CREATE TABLE items (id INT PRIMARY KEY, label TEXT);\n\
                 \\set id 7\n\
                 \\set label \"O'Brien\"\n\
                 \\set tbl items\n\
                 INSERT INTO :\"tbl\" VALUES (:id, :'label');\n\
                 SELECT id::int AS id, label, ':id' AS literal FROM :\"tbl\";\n\
                 \\set\n\
                 \\unset label\n\
                 SELECT :id AS kept, ':label' AS lit;\n",
            ],
            OutputFormat::Csv,
        ));
        assert_eq!(code, EXIT_OK, "stderr: {err}");
        assert!(out.contains("id,label,literal\n7,O'Brien,:id\n"), "stdout:\n{out}");
        assert!(out.contains("id = '7'"), "stdout:\n{out}");
        assert!(out.contains("kept,lit\n7,:label\n"), "stdout:\n{out}");
    }
}
