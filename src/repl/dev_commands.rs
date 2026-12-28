//! Developer-first rapid prototyping commands and dictionary-backed introspection
//! running polymorphically over [`ShellSession`] (both in-process and attached).

use std::fmt::Write as _;
use std::fs::File;
use std::io::BufWriter;
use std::path::Path;
use std::time::{Duration, Instant};

use colored::Colorize;

use super::display::{self, DisplaySettings, Terminal};
use super::formatter;
use super::pipe_syntax::{desugar_if_pipe, desugar_pipe_query, ColumnLookup};
use super::session::ShellSession;
use super::writers::{writer_for, WriterOptions};
use super::OutputFormat;
use crate::{Column, DataType, Error, Result, Schema, StatementOutcome, Tuple, Value};

/// Outcome of a session-polymorphic developer / dictionary command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DevCommandOutcome {
    /// Handled; optional printed text (already written to `out` when run in batch/shell).
    Handled,
    /// Updated `pipe_syntax` mode (`\pipe [on|off]`).
    SetPipeMode(bool),
    /// Updated `pipe_echo` mode (`\pipe echo [on|off]`).
    SetPipeEcho(bool),
    /// Not a `dev_commands`-handled variant; caller falls back to `EmbeddedDatabase` path.
    NotHandled,
}

/// Extract execution fast-path badges from `EXPLAIN` output lines.
pub fn fast_path_badges(explain_text: &str) -> Vec<&'static str> {
    let lower = explain_text.to_ascii_lowercase();
    let mut badges = Vec::new();
    if lower.contains("pk point lookup") || lower.contains("primary key point") || lower.contains("point lookup") {
        badges.push("[PK Point Lookup]");
    }
    if lower.contains("ordered index") || lower.contains("index-ordered top-k") || lower.contains("no sort") {
        badges.push("[Ordered Index Top-K]");
    }
    if lower.contains("art index") || lower.contains("index range scan") || lower.contains("index scan") {
        badges.push("[ART Index Scan]");
    }
    if lower.contains("hnsw") || lower.contains("vector index") || lower.contains("vector knn") {
        badges.push("[HNSW Vector kNN]");
    }
    if lower.contains("partition") && (lower.contains("prun") || lower.contains("scanned")) {
        badges.push("[Partition Pruned]");
    }
    if lower.contains("hash join") || lower.contains("hashjoin") {
        badges.push("[Hash Join]");
    }
    if lower.contains("merge join") || lower.contains("mergejoin") {
        badges.push("[Merge Join]");
    }
    if badges.is_empty() && (lower.contains("seq scan") || lower.contains("scan:") || lower.contains("tablescan")) {
        badges.push("[Seq Scan]");
    }
    badges
}

/// Format fast-path badges into a single header line.
pub fn render_fast_path_banner(explain_text: &str) -> Option<String> {
    let badges = fast_path_badges(explain_text);
    if badges.is_empty() {
        return None;
    }
    let colored_badges: Vec<String> = badges
        .into_iter()
        .map(|b| {
            if b == "[Seq Scan]" {
                b.yellow().bold().to_string()
            } else {
                b.green().bold().to_string()
            }
        })
        .collect();
    Some(format!("Fast Paths: {}", colored_badges.join(" ")))
}

/// Execute `\pipe [on|off|sql <query>|echo [on|off|<query>]|explain [analyze] <query>]`.
pub fn execute_pipe_meta(
    arg: Option<&str>,
    current_pipe_mode: bool,
    col_lookup: Option<ColumnLookup<'_>>,
    out: &mut dyn std::io::Write,
) -> Result<DevCommandOutcome> {
    execute_pipe_meta_with_session(None, arg, current_pipe_mode, false, col_lookup, out)
}

/// Session-aware variant of [`execute_pipe_meta`] supporting `\pipe explain [analyze] <query>`
/// and `\pipe echo [on|off|<query>]`.
pub fn execute_pipe_meta_with_session(
    session: Option<&dyn ShellSession>,
    arg: Option<&str>,
    current_pipe_mode: bool,
    current_pipe_echo: bool,
    col_lookup: Option<ColumnLookup<'_>>,
    out: &mut dyn std::io::Write,
) -> Result<DevCommandOutcome> {
    let trimmed = arg.unwrap_or("").trim();
    if trimmed.is_empty() {
        let next = !current_pipe_mode;
        let _ = writeln!(
            out,
            "Pipe SQL syntax (`|>`, FROM-first) is {}.",
            if next { "on" } else { "off" }
        );
        return Ok(DevCommandOutcome::SetPipeMode(next));
    }
    let lower = trimmed.to_ascii_lowercase();
    match lower.as_str() {
        "on" | "true" | "1" => {
            let _ = writeln!(out, "Pipe SQL syntax (`|>`, FROM-first) is on.");
            return Ok(DevCommandOutcome::SetPipeMode(true));
        }
        "off" | "false" | "0" => {
            let _ = writeln!(out, "Pipe SQL syntax (`|>`, FROM-first) is off.");
            return Ok(DevCommandOutcome::SetPipeMode(false));
        }
        "echo" => {
            let next = !current_pipe_echo;
            let _ = writeln!(out, "Pipe SQL echo is {}.", if next { "on" } else { "off" });
            return Ok(DevCommandOutcome::SetPipeEcho(next));
        }
        _ => {}
    }

    if let Some(rest_raw) = trimmed.strip_prefix("sql ").or_else(|| trimmed.strip_prefix("SQL ")) {
        let desugared = desugar_pipe_query(rest_raw.trim(), col_lookup).map_err(Error::sql_parse)?;
        let _ = writeln!(out, "{desugared};");
        return Ok(DevCommandOutcome::Handled);
    }

    if lower.starts_with("echo ") {
        let rest = trimmed.get(5..).unwrap_or("").trim();
        match rest.to_ascii_lowercase().as_str() {
            "on" | "true" | "1" => {
                let _ = writeln!(out, "Pipe SQL echo is on.");
                return Ok(DevCommandOutcome::SetPipeEcho(true));
            }
            "off" | "false" | "0" => {
                let _ = writeln!(out, "Pipe SQL echo is off.");
                return Ok(DevCommandOutcome::SetPipeEcho(false));
            }
            _ => {
                let desugared = desugar_pipe_query(rest, col_lookup).map_err(Error::sql_parse)?;
                let _ = writeln!(out, "-- SQL: {desugared};");
                return Ok(DevCommandOutcome::Handled);
            }
        }
    }

    if lower.starts_with("explain ") {
        let mut rest = trimmed.get(8..).unwrap_or("").trim();
        let mut analyze = false;
        let rest_lower = rest.to_ascii_lowercase();
        if rest_lower.starts_with("analyze ") {
            analyze = true;
            rest = rest.get(8..).unwrap_or("").trim();
        }
        let desugared = desugar_pipe_query(rest, col_lookup).map_err(Error::sql_parse)?;
        let _ = writeln!(out, "-- SQL: {desugared};");
        let prefix = if analyze { "EXPLAIN ANALYZE" } else { "EXPLAIN" };
        let explain_sql = format!("{prefix} {desugared}");
        if let Some(sess) = session {
            if let StatementOutcome::Rows { rows, .. } = sess.run_statement(&explain_sql)? {
                let mut text = String::new();
                for row in &rows {
                    if let Some(Value::String(line)) = row.values.first() {
                        let _ = writeln!(text, "{line}");
                    }
                }
                if let Some(banner) = render_fast_path_banner(&text) {
                    let _ = writeln!(out, "{banner}");
                }
                let _ = write!(out, "{text}");
            }
        } else {
            let _ = writeln!(out, "{explain_sql};");
        }
        return Ok(DevCommandOutcome::Handled);
    }

    Err(Error::query_execution(format!(
        "expected `\\pipe [on|off|sql <pipe_query>|echo [on|off|<pipe_query>]|explain [analyze] <pipe_query>]`, got `{trimmed}`"
    )))
}

/// Import `.csv`, `.tsv`, `.jsonl`/`.ndjson`, `.json`, or `.sql` into `session`
/// with automatic table schema inference when the target table does not exist.
pub fn execute_import(
    session: &dyn ShellSession,
    path_str: &str,
    target_table: Option<&str>,
    out: &mut dyn std::io::Write,
) -> Result<()> {
    let path = Path::new(path_str);
    if !path.exists() {
        return Err(Error::storage(format!(
            "import file does not exist: {}",
            path.display()
        )));
    }
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();

    if is_sqlite_import(path, &ext) {
        return import_sqlite_via_cli(session, path, target_table, out);
    }

    if ext == "sql" {
        let script = std::fs::read_to_string(path)
            .map_err(|e| Error::storage(format!("cannot read {}: {e}", path.display())))?;
        let stmts = crate::protocol::postgres::handler::pg_split_sql_respecting_quotes(&script);
        let mut count = 0usize;
        for stmt in stmts {
            let clean = crate::protocol::postgres::handler::pg_skip_leading_comments(&stmt).trim();
            if clean.is_empty() {
                continue;
            }
            session.run_statement(clean)?;
            count += 1;
        }
        let _ = writeln!(out, "Imported {} SQL statement(s) from {}.", count, path.display());
        return Ok(());
    }

    let table = match target_table {
        Some(t) if !t.trim().is_empty() => t.trim().to_string(),
        _ => sanitize_table_stem(path),
    };

    let content =
        std::fs::read_to_string(path).map_err(|e| Error::storage(format!("cannot read {}: {e}", path.display())))?;

    let (headers, rows) = match ext.as_str() {
        "tsv" => parse_delimited(&content, b'\t')?,
        "json" => parse_json_array(&content)?,
        "jsonl" | "ndjson" => parse_jsonl(&content)?,
        _ => parse_delimited(&content, b',')?,
    };

    if headers.is_empty() {
        return Err(Error::query_execution(format!(
            "cannot infer columns from empty file {}",
            path.display()
        )));
    }

    let inserted = load_inferred_table(session, &table, &headers, &rows)?;
    let _ = writeln!(
        out,
        "Imported {} row(s) into {} ({} column(s)).",
        inserted,
        table,
        headers.len()
    );
    Ok(())
}

fn load_inferred_table(
    session: &dyn ShellSession,
    table: &str,
    headers: &[String],
    rows: &[Vec<Option<String>>],
) -> Result<usize> {
    let col_types = infer_column_types(headers, rows);
    let quoted_table = quote_ident(table);
    let col_defs: Vec<String> = headers
        .iter()
        .zip(col_types.iter())
        .map(|(h, ty)| format!("{} {}", quote_ident(h), ty.sql_name()))
        .collect();
    let create_sql = format!("CREATE TABLE IF NOT EXISTS {quoted_table} ({})", col_defs.join(", "));
    session.run_statement(&create_sql)?;

    let quoted_cols: Vec<String> = headers.iter().map(|h| quote_ident(h)).collect();
    let col_list = quoted_cols.join(", ");
    let mut inserted = 0usize;

    for batch in rows.chunks(200) {
        let mut values_sql = Vec::with_capacity(batch.len());
        for row in batch {
            let mut cells = Vec::with_capacity(headers.len());
            for (idx, ty) in col_types.iter().enumerate() {
                let raw = row.get(idx).and_then(Option::as_deref);
                cells.push(format_inferred_literal(raw, *ty));
            }
            values_sql.push(format!("({})", cells.join(", ")));
        }
        let insert_sql = format!(
            "INSERT INTO {quoted_table} ({col_list}) VALUES {}",
            values_sql.join(", ")
        );
        session.run_statement(&insert_sql)?;
        inserted += batch.len();
    }
    Ok(inserted)
}

fn is_sqlite_import(path: &Path, ext: &str) -> bool {
    use std::io::Read;
    if matches!(ext, "sqlite" | "sqlite3" | "db") {
        return true;
    }
    let Ok(mut file) = File::open(path) else {
        return false;
    };
    let mut header = [0_u8; 16];
    file.read_exact(&mut header).is_ok() && header == *b"SQLite format 3\0"
}

fn sqlite_type_to_sql(declared: &str) -> &'static str {
    let upper = declared.trim().to_ascii_uppercase();
    if upper.contains("INT") {
        "BIGINT"
    } else if upper.contains("BOOL") {
        "BOOLEAN"
    } else if upper.contains("REAL") || upper.contains("FLOA") || upper.contains("DOUB") {
        "DOUBLE PRECISION"
    } else if upper.contains("JSON") {
        "JSONB"
    } else {
        "TEXT"
    }
}

fn import_sqlite_via_cli(
    session: &dyn ShellSession,
    path: &Path,
    target_table: Option<&str>,
    out: &mut dyn std::io::Write,
) -> Result<()> {
    let list_out = std::process::Command::new("sqlite3")
        .arg(path)
        .arg("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name;")
        .output()
        .map_err(|e| Error::config(format!("cannot run `sqlite3` to inspect {}: {e}", path.display())))?;
    if !list_out.status.success() {
        let stderr = String::from_utf8_lossy(&list_out.stderr);
        return Err(Error::storage(format!(
            "sqlite3 failed inspecting {}: {}",
            path.display(),
            stderr.trim()
        )));
    }
    let tables: Vec<String> = String::from_utf8_lossy(&list_out.stdout)
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    if tables.is_empty() {
        return Err(Error::query_execution(format!(
            "no user tables found in SQLite database {}",
            path.display()
        )));
    }

    let targets: Vec<(String, String)> = match target_table.map(str::trim).filter(|s| !s.is_empty()) {
        Some(dst) if tables.len() == 1 => {
            let Some(src) = tables.first().cloned() else {
                return Err(Error::query_execution("SQLite table list unexpectedly empty"));
            };
            vec![(src, dst.to_string())]
        }
        Some(want) => {
            let Some(matched) = tables.iter().find(|t| t.eq_ignore_ascii_case(want)).cloned() else {
                return Err(Error::query_execution(format!(
                    "table `{want}` not found in SQLite database {}",
                    path.display()
                )));
            };
            vec![(matched, want.to_string())]
        }
        None => tables.into_iter().map(|t| (t.clone(), t)).collect(),
    };

    let mut total_rows = 0usize;
    let table_count = targets.len();
    for (src, dst) in targets {
        let escaped_src = src.replace('"', "\"\"");
        let dump_out = std::process::Command::new("sqlite3")
            .arg("-header")
            .arg("-csv")
            .arg(path)
            .arg(format!("SELECT * FROM \"{escaped_src}\";"))
            .output()
            .map_err(|e| Error::storage(format!("sqlite3 dump failed for `{src}`: {e}")))?;
        if !dump_out.status.success() {
            let stderr = String::from_utf8_lossy(&dump_out.stderr);
            return Err(Error::storage(format!(
                "sqlite3 failed reading `{src}`: {}",
                stderr.trim()
            )));
        }
        let csv_text = String::from_utf8_lossy(&dump_out.stdout);
        if csv_text.trim().is_empty() {
            let pragma_out = std::process::Command::new("sqlite3")
                .arg("-csv")
                .arg(path)
                .arg(format!("PRAGMA table_info(\"{escaped_src}\");"))
                .output()
                .map_err(|e| Error::storage(format!("sqlite3 schema check failed for `{src}`: {e}")))?;
            let pragma_text = String::from_utf8_lossy(&pragma_out.stdout);
            let cols: Vec<String> = split_delimited_records(&pragma_text, b',')
                .into_iter()
                .filter_map(|rec| {
                    let name = rec.get(1)?.trim();
                    if name.is_empty() {
                        return None;
                    }
                    let sql_ty = sqlite_type_to_sql(rec.get(2).map(String::as_str).unwrap_or(""));
                    Some(format!("{} {sql_ty}", quote_ident(name)))
                })
                .collect();
            if !cols.is_empty() {
                let create_sql = format!("CREATE TABLE IF NOT EXISTS {} ({})", quote_ident(&dst), cols.join(", "));
                session.run_statement(&create_sql)?;
            }
            continue;
        }
        let (headers, rows) = parse_delimited(&csv_text, b',')?;
        if !headers.is_empty() {
            total_rows += load_inferred_table(session, &dst, &headers, &rows)?;
        }
    }

    let _ = writeln!(
        out,
        "Imported {total_rows} row(s) across {table_count} table(s) from {}.",
        path.display()
    );
    Ok(())
}

fn resolve_current_branch(session: &dyn ShellSession) -> String {
    if let Some(db) = session.embedded() {
        return db.current_branch();
    }
    if let Ok(StatementOutcome::Rows { rows, .. }) =
        session.run_statement("SELECT current_setting('heliosdb.branch', true)")
    {
        if let Some(Value::String(branch)) = rows.first().and_then(|r| r.values.first()) {
            if !branch.trim().is_empty() {
                return branch.clone();
            }
        }
    }
    "main".to_string()
}

/// Export a table or SQL / Pipe-SQL query to `path_str`, inferring format from
/// `explicit_format` or file extension (`.csv`, `.tsv`, `.json`, `.jsonl`, `.md`).
pub fn execute_export(
    session: &dyn ShellSession,
    source: &str,
    path_str: &str,
    explicit_format: Option<&str>,
    pipe_mode: bool,
    col_lookup: Option<ColumnLookup<'_>>,
    out: &mut dyn std::io::Write,
) -> Result<()> {
    let trimmed = source.trim().trim_matches(|c| c == '(' || c == ')').trim();
    if trimmed.is_empty() {
        return Err(Error::query_execution("export requires a table name or query"));
    }

    let sql = if is_single_identifier(trimmed) {
        format!("SELECT * FROM {}", quote_ident(trimmed))
    } else {
        desugar_if_pipe(trimmed, pipe_mode || trimmed.contains("|>"), col_lookup)
            .map_err(Error::sql_parse)?
            .into_owned()
    };

    let (columns, rows) = match session.run_statement(&sql)? {
        StatementOutcome::Rows { columns, rows } => (columns, rows),
        StatementOutcome::Affected(_) => {
            return Err(Error::query_execution(
                "export source did not return rows (pass a table name or SELECT / FROM |> query)",
            ));
        }
    };

    let path = Path::new(path_str);
    let format = match explicit_format {
        Some(f) => display::parse_format(f).map_err(Error::query_execution)?,
        None => match path
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("tsv") => OutputFormat::Tsv,
            Some("json") => OutputFormat::Json,
            Some("jsonl" | "ndjson") => OutputFormat::Jsonl,
            Some("md" | "markdown") => OutputFormat::Markdown,
            Some("box") => OutputFormat::Box,
            _ => OutputFormat::Csv,
        },
    };

    let file = File::create(path).map_err(|e| Error::storage(format!("cannot create {}: {e}", path.display())))?;
    let mut buf = BufWriter::new(file);
    let mut writer = writer_for(
        format,
        WriterOptions {
            null: None,
            tuples_only: false,
        },
    );
    writer
        .write_rows(&mut buf, &columns, &rows)
        .map_err(|e| Error::storage(format!("cannot write {}: {e}", path.display())))?;

    let _ = writeln!(out, "Exported {} row(s) to {}.", rows.len(), path.display());
    Ok(())
}

/// Execute `\diff [source] [target] [table]` over `ShellSession` via `hdb_branch_diff`.
pub fn execute_diff(
    session: &dyn ShellSession,
    source: &str,
    target: Option<&str>,
    table: Option<&str>,
    out: &mut dyn std::io::Write,
) -> Result<()> {
    let resolved_source = if source.trim().is_empty() {
        resolve_current_branch(session)
    } else {
        source.trim().to_string()
    };
    let dst = target.unwrap_or("main");
    let src_lit = sql_lit(&resolved_source);
    let dst_lit = sql_lit(dst);
    let sql = match table {
        Some(tbl) => format!(
            "SELECT table_name, change_kind, pk_text FROM hdb_branch_diff({src_lit}, {dst_lit}, {})",
            sql_lit(tbl)
        ),
        None => {
            format!("SELECT table_name, inserted, updated, deleted FROM hdb_branch_diff_summary({src_lit}, {dst_lit})")
        }
    };
    print_session_query(
        session,
        &format!("Branch diff ({resolved_source} vs {dst}):"),
        &sql,
        "No differences.",
        out,
    )
}

/// Execute `\bench [iterations] <sql_or_pipe>` over `ShellSession`.
pub fn execute_bench(
    session: &dyn ShellSession,
    iterations: usize,
    raw_query: &str,
    pipe_mode: bool,
    col_lookup: Option<ColumnLookup<'_>>,
    out: &mut dyn std::io::Write,
) -> Result<()> {
    let runs = iterations.clamp(1, 10_000);
    let sql =
        desugar_if_pipe(raw_query, pipe_mode || raw_query.contains("|>"), col_lookup).map_err(Error::sql_parse)?;

    // Warmup pass (also validates statement before timing loop).
    let warmup_rows = match session.run_statement(&sql)? {
        StatementOutcome::Rows { rows, .. } => rows.len(),
        StatementOutcome::Affected(n) => usize::try_from(n).unwrap_or(0),
    };

    let mut samples: Vec<Duration> = Vec::with_capacity(runs);
    for _ in 0..runs {
        let t0 = Instant::now();
        let _ = session.run_statement(&sql)?;
        samples.push(t0.elapsed());
    }
    samples.sort_unstable();

    let min = samples.first().copied().unwrap_or(Duration::ZERO);
    let max = samples.last().copied().unwrap_or(Duration::ZERO);
    let p50 = samples.get(samples.len() / 2).copied().unwrap_or(min);
    let p95_idx = (samples.len().saturating_mul(95) / 100).min(samples.len().saturating_sub(1));
    let p95 = samples.get(p95_idx).copied().unwrap_or(max);
    let p99_idx = (samples.len().saturating_mul(99) / 100).min(samples.len().saturating_sub(1));
    let p99 = samples.get(p99_idx).copied().unwrap_or(max);
    let total_secs: f64 = samples.iter().map(Duration::as_secs_f64).sum();
    let qps = if total_secs > 0.0 {
        (runs as f64) / total_secs
    } else {
        0.0
    };

    let _ = writeln!(
        out,
        "Benchmark ({runs} runs, {warmup_rows} row(s)): min {:.3} ms | p50 {:.3} ms | p95 {:.3} ms | p99 {:.3} ms | max {:.3} ms | {:.1} qps",
        min.as_secs_f64() * 1000.0,
        p50.as_secs_f64() * 1000.0,
        p95.as_secs_f64() * 1000.0,
        p99.as_secs_f64() * 1000.0,
        max.as_secs_f64() * 1000.0,
        qps
    );
    Ok(())
}

/// Execute `\watch [seconds] <sql_or_pipe>`. Runs a single pass when `!interactive`
/// (scripts, `-c`, pipes, tests) so automated runs never block indefinitely.
pub fn execute_watch(
    session: &dyn ShellSession,
    interval_secs: u64,
    raw_query: &str,
    pipe_mode: bool,
    col_lookup: Option<ColumnLookup<'_>>,
    display_settings: &DisplaySettings,
    interactive: bool,
    interrupted: Option<&std::sync::atomic::AtomicBool>,
    out: &mut dyn std::io::Write,
) -> Result<()> {
    let secs = interval_secs.max(1);
    let sql =
        desugar_if_pipe(raw_query, pipe_mode || raw_query.contains("|>"), col_lookup).map_err(Error::sql_parse)?;

    loop {
        let start = Instant::now();
        match session.run_statement(&sql)? {
            StatementOutcome::Rows { columns, rows } => {
                let rendered = display::render(display_settings, &columns, &rows, Terminal::detect());
                let _ = writeln!(
                    out,
                    "Every {secs}s: {sql}  ({:.2} ms)",
                    start.elapsed().as_secs_f64() * 1000.0
                );
                let _ = write!(out, "{}", rendered.text);
            }
            StatementOutcome::Affected(n) => {
                let _ = writeln!(out, "Every {secs}s: {n} row(s) affected");
            }
        }
        let _ = out.flush();

        if !interactive {
            break;
        }
        let ticks = secs.saturating_mul(10);
        for _ in 0..ticks {
            if interrupted.is_some_and(|flag| flag.swap(false, std::sync::atomic::Ordering::SeqCst)) {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    Ok(())
}

/// Execute dictionary-backed meta-commands on an attached [`ShellSession`]
/// (`\d`, `\dt`, `\dS`, `\indexes`, `\branches`, `\snapshots`, `\replication`, `\explain`).
pub fn try_execute_attached_dictionary_meta(
    session: &dyn ShellSession,
    cmd: &super::MetaCommand,
    pipe_mode: bool,
    col_lookup: Option<ColumnLookup<'_>>,
    out: &mut dyn std::io::Write,
) -> Result<DevCommandOutcome> {
    use super::MetaCommand as M;
    match cmd {
        M::ListTables | M::ListTablesDetailed => {
            print_session_query(
                session,
                "Tables:",
                "SELECT schema_name, table_name, kind, column_count FROM hdb_tables WHERE NOT is_internal ORDER BY schema_name, table_name",
                "No tables found.",
                out,
            )?;
            Ok(DevCommandOutcome::Handled)
        }
        M::DescribeTable(name) => {
            let bare = name.trim_matches('"');
            let lit = sql_lit(bare);
            print_session_query(
                session,
                &format!("Table \"{bare}\":"),
                &format!(
                    "SELECT column_name, data_type, is_nullable, column_default \
                     FROM hdb_columns WHERE table_name = {lit} ORDER BY ordinal_position"
                ),
                &format!("Relation \"{bare}\" has no columns or does not exist."),
                out,
            )?;
            Ok(DevCommandOutcome::Handled)
        }
        M::ListSystemViews => {
            print_session_query(
                session,
                "Dictionary Views:",
                "SELECT name, kind, family, description FROM hdb_dictionary ORDER BY name",
                "No dictionary views found.",
                out,
            )?;
            Ok(DevCommandOutcome::Handled)
        }
        M::ShowIndexes(table) => {
            let sql = format!(
                "SELECT index_name, table_name, method, is_unique, is_primary, definition FROM hdb_indexes WHERE table_name = {} ORDER BY index_name",
                sql_lit(table)
            );
            print_session_query(session, "Indexes:", &sql, "No indexes found.", out)?;
            Ok(DevCommandOutcome::Handled)
        }
        M::RecommendIndexes(table) => {
            let sql = match table {
                Some(t) => format!(
                    "SELECT table_name, columns, index_type, roi_score, create_statement, reason FROM heliosdb_recommend_indexes({}) ORDER BY roi_score DESC",
                    sql_lit(t)
                ),
                None => "SELECT table_name, columns, index_type, roi_score, create_statement, reason FROM heliosdb_recommend_indexes() ORDER BY roi_score DESC".to_string(),
            };
            print_session_query(session, "Index Recommendations:", &sql, "No index recommendations.", out)?;
            Ok(DevCommandOutcome::Handled)
        }
        M::ListBranches => {
            print_session_query(
                session,
                "Database Branches:",
                "SELECT branch_name, parent_branch, state, commit_count FROM hdb_branches ORDER BY branch_name",
                "No branches found.",
                out,
            )?;
            Ok(DevCommandOutcome::Handled)
        }
        M::BranchDiff { source, target, table } => {
            execute_diff(session, source, Some(target.as_str()), table.as_deref(), out)?;
            Ok(DevCommandOutcome::Handled)
        }
        M::ExplainQueryWithOptions { query, options } => {
            let desugared =
                desugar_if_pipe(query, pipe_mode || query.contains("|>"), col_lookup).map_err(Error::sql_parse)?;
            let prefix = if options.analyze { "EXPLAIN ANALYZE" } else { "EXPLAIN" };
            let explain_sql = format!("{prefix} {desugared}");
            if let StatementOutcome::Rows { rows, .. } = session.run_statement(&explain_sql)? {
                let mut text = String::new();
                for row in &rows {
                    if let Some(Value::String(line)) = row.values.first() {
                        let _ = writeln!(text, "{line}");
                    }
                }
                if let Some(banner) = render_fast_path_banner(&text) {
                    let _ = writeln!(out, "{banner}");
                }
                let _ = write!(out, "{text}");
            }
            Ok(DevCommandOutcome::Handled)
        }
        M::ReplicationStatus => {
            print_session_query(
                session,
                "Replication Status:",
                "SELECT role, state, ready, cursor, primary_cursor, lag_bytes, epoch, sync_mode, reason FROM heliosdb_standby_status",
                "No replication status available.",
                out,
            )?;
            Ok(DevCommandOutcome::Handled)
        }
        M::Admin(words) => {
            execute_attached_admin(session, words, out)?;
            Ok(DevCommandOutcome::Handled)
        }
        M::ChangePassword(user) => {
            let target_user = super::commands::resolve_password_target_user(session, user.as_deref());
            let Some(password) = super::commands::read_new_password(&target_user) else {
                return Err(Error::Generic(format!(
                    "\\password requires an interactive terminal to change password for '{target_user}'"
                )));
            };
            session.run_statement(&super::commands::build_alter_role_password_sql(
                &target_user,
                &password,
            ))?;
            let _ = writeln!(out, "Password of '{target_user}' changed.");
            Ok(DevCommandOutcome::Handled)
        }
        _ => Ok(DevCommandOutcome::NotHandled),
    }
}

fn execute_attached_admin(session: &dyn ShellSession, words: &[String], out: &mut dyn std::io::Write) -> Result<()> {
    use crate::admin::commands;
    use std::io::IsTerminal;
    let yes = words.iter().any(|w| w == "--yes" || w == "-y");
    let filtered: Vec<&String> = words.iter().filter(|w| *w != "--yes" && *w != "-y").collect();
    let found = match (filtered.first(), filtered.get(1)) {
        (Some(group), Some(verb)) => commands::find(group, verb),
        _ => None,
    };
    let Some(cmd) = found else {
        if !filtered.is_empty() {
            let joined = filtered.iter().map(|w| w.as_str()).collect::<Vec<_>>().join(" ");
            let _ = writeln!(out, "\\admin: no command {joined}");
        }
        let _ = writeln!(out, "Administrative commands (\\admin <group> <verb> [args] [--yes]):");
        for c in commands::COMMANDS {
            let args: String = c
                .args
                .iter()
                .map(|a| {
                    if a.default.is_some() {
                        format!(" [<{}>]", a.name)
                    } else {
                        format!(" <{}>", a.name)
                    }
                })
                .collect();
            let _ = writeln!(out, "  {:<44} {}", format!("{} {}{args}", c.group, c.verb), c.summary);
        }
        return Ok(());
    };
    let values: Vec<Option<String>> = (0..cmd.args.len())
        .map(|i| filtered.get(i + 2).map(|w| (*w).clone()))
        .collect();
    let sql = cmd
        .render(&values)
        .map_err(|why| Error::sql_parse(format!("\\admin {} {}: {why}", cmd.group, cmd.verb)))?;
    if cmd.destructive && !yes {
        if !std::io::stdin().is_terminal() {
            return Err(Error::config(format!("{sql}: add --yes to confirm")));
        }
        let _ = write!(out, "{sql} -- continue? [y/N] ");
        let _ = out.flush();
        let mut answer = String::new();
        if std::io::stdin().read_line(&mut answer).is_err() || !matches!(answer.trim(), "y" | "Y" | "yes") {
            let _ = writeln!(out, "Cancelled.");
            return Ok(());
        }
    }
    match session.run_statement(&sql)? {
        StatementOutcome::Rows { columns, rows } => {
            if rows.is_empty() {
                let _ = writeln!(out, "(no rows)");
            } else {
                let schema = Schema::new(columns.into_iter().map(|c| Column::new(c, DataType::Text)).collect());
                let _ = writeln!(out, "{}", formatter::format_results(&rows, &schema));
            }
            Ok(())
        }
        StatementOutcome::Affected(n) => {
            let _ = writeln!(out, "OK ({n})");
            Ok(())
        }
    }
}

fn print_session_query(
    session: &dyn ShellSession,
    title: &str,
    sql: &str,
    empty_msg: &str,
    out: &mut dyn std::io::Write,
) -> Result<()> {
    match session.run_statement(sql)? {
        StatementOutcome::Rows { columns, rows } => {
            let _ = writeln!(out, "\n{}", title.bold());
            if rows.is_empty() {
                let _ = writeln!(out, "{}\n", empty_msg.dimmed());
                return Ok(());
            }
            let schema = Schema::new(columns.into_iter().map(|c| Column::new(c, DataType::Text)).collect());
            let _ = writeln!(out, "{}\n", formatter::format_results(&rows, &schema));
            Ok(())
        }
        StatementOutcome::Affected(_) => Ok(()),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InferredType {
    Bool,
    BigInt,
    Float,
    Jsonb,
    Text,
}

impl InferredType {
    fn sql_name(self) -> &'static str {
        match self {
            Self::Bool => "BOOLEAN",
            Self::BigInt => "BIGINT",
            Self::Float => "DOUBLE PRECISION",
            Self::Jsonb => "JSONB",
            Self::Text => "TEXT",
        }
    }

    fn merge(self, other: Self) -> Self {
        if self == other {
            return self;
        }
        match (self, other) {
            (Self::BigInt, Self::Float) | (Self::Float, Self::BigInt) => Self::Float,
            _ => Self::Text,
        }
    }
}

fn classify_cell(raw: &str) -> InferredType {
    let t = raw.trim();
    if t.eq_ignore_ascii_case("true") || t.eq_ignore_ascii_case("false") {
        return InferredType::Bool;
    }
    if t.parse::<i64>().is_ok() {
        return InferredType::BigInt;
    }
    if t.parse::<f64>().is_ok_and(f64::is_finite) {
        return InferredType::Float;
    }
    if (t.starts_with('{') && t.ends_with('}')) || (t.starts_with('[') && t.ends_with(']')) {
        if serde_json::from_str::<serde_json::Value>(t).is_ok() {
            return InferredType::Jsonb;
        }
    }
    InferredType::Text
}

fn infer_column_types(headers: &[String], rows: &[Vec<Option<String>>]) -> Vec<InferredType> {
    let mut out = Vec::with_capacity(headers.len());
    for col_idx in 0..headers.len() {
        let mut acc: Option<InferredType> = None;
        for row in rows.iter().take(500) {
            if let Some(Some(cell)) = row.get(col_idx) {
                let trimmed = cell.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let ty = classify_cell(trimmed);
                acc = Some(match acc {
                    None => ty,
                    Some(prev) => prev.merge(ty),
                });
            }
        }
        out.push(acc.unwrap_or(InferredType::Text));
    }
    out
}

fn format_inferred_literal(cell: Option<&str>, ty: InferredType) -> String {
    let Some(raw) = cell else {
        return "NULL".to_string();
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() && ty != InferredType::Text {
        return "NULL".to_string();
    }
    match ty {
        InferredType::Bool if trimmed.eq_ignore_ascii_case("true") => "TRUE".to_string(),
        InferredType::Bool if trimmed.eq_ignore_ascii_case("false") => "FALSE".to_string(),
        InferredType::BigInt if trimmed.parse::<i64>().is_ok() => trimmed.to_string(),
        InferredType::Float if trimmed.parse::<f64>().is_ok_and(f64::is_finite) => trimmed.to_string(),
        InferredType::Jsonb => format!("{}::jsonb", sql_lit(trimmed)),
        _ => sql_lit(raw),
    }
}

fn parse_delimited(content: &str, delim: u8) -> Result<(Vec<String>, Vec<Vec<Option<String>>>)> {
    let mut records = split_delimited_records(content, delim);
    if records.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let header_raw = records.remove(0);
    let headers: Vec<String> = header_raw
        .into_iter()
        .enumerate()
        .map(|(i, h)| {
            let clean = h.trim();
            if clean.is_empty() {
                format!("col_{}", i + 1)
            } else {
                clean.to_string()
            }
        })
        .collect();
    let rows: Vec<Vec<Option<String>>> = records
        .into_iter()
        .filter(|r| !(r.len() == 1 && r.first().is_some_and(|s| s.trim().is_empty())))
        .map(|r| {
            r.into_iter()
                .map(|c| if c.is_empty() { None } else { Some(c) })
                .collect()
        })
        .collect();
    Ok((headers, rows))
}

fn split_delimited_records(content: &str, delim: u8) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    let mut cur_row = Vec::new();
    let mut cur_cell = String::new();
    let mut in_quotes = false;
    let bytes = content.as_bytes();
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        if in_quotes {
            if b == b'"' {
                if bytes.get(i + 1) == Some(&b'"') {
                    cur_cell.push('"');
                    i += 2;
                    continue;
                }
                in_quotes = false;
                i += 1;
                continue;
            }
            if let Some(ch) = content.get(i..).and_then(|s| s.chars().next()) {
                cur_cell.push(ch);
                i += ch.len_utf8();
            } else {
                break;
            }
            continue;
        }
        if b == b'"' && cur_cell.is_empty() {
            in_quotes = true;
            i += 1;
            continue;
        }
        if b == delim {
            cur_row.push(std::mem::take(&mut cur_cell));
            i += 1;
            continue;
        }
        if b == b'\r' {
            i += 1;
            continue;
        }
        if b == b'\n' {
            cur_row.push(std::mem::take(&mut cur_cell));
            rows.push(std::mem::take(&mut cur_row));
            i += 1;
            continue;
        }
        if let Some(ch) = content.get(i..).and_then(|s| s.chars().next()) {
            cur_cell.push(ch);
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    if !cur_cell.is_empty() || !cur_row.is_empty() {
        cur_row.push(cur_cell);
        rows.push(cur_row);
    }
    rows
}

fn parse_json_array(content: &str) -> Result<(Vec<String>, Vec<Vec<Option<String>>>)> {
    let val: serde_json::Value =
        serde_json::from_str(content).map_err(|e| Error::query_execution(format!("invalid JSON import: {e}")))?;
    let Some(arr) = val.as_array() else {
        return Err(Error::query_execution(
            "JSON import expects a top-level array of objects",
        ));
    };
    json_objects_to_table(arr)
}

fn parse_jsonl(content: &str) -> Result<(Vec<String>, Vec<Vec<Option<String>>>)> {
    let mut objs = Vec::new();
    for (idx, line) in content.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let val: serde_json::Value = serde_json::from_str(trimmed)
            .map_err(|e| Error::query_execution(format!("invalid JSONL on line {}: {e}", idx + 1)))?;
        objs.push(val);
    }
    json_objects_to_table(&objs)
}

fn json_objects_to_table(items: &[serde_json::Value]) -> Result<(Vec<String>, Vec<Vec<Option<String>>>)> {
    let mut headers: Vec<String> = Vec::new();
    for item in items {
        let Some(obj) = item.as_object() else {
            return Err(Error::query_execution("JSON import items must be JSON objects"));
        };
        for key in obj.keys() {
            if !headers.iter().any(|h| h == key) {
                headers.push(key.clone());
            }
        }
    }
    let mut rows = Vec::with_capacity(items.len());
    for item in items {
        let Some(obj) = item.as_object() else { continue };
        let mut row = Vec::with_capacity(headers.len());
        for h in &headers {
            let cell = match obj.get(h) {
                None | Some(serde_json::Value::Null) => None,
                Some(serde_json::Value::String(s)) => Some(s.clone()),
                Some(other) => Some(other.to_string()),
            };
            row.push(cell);
        }
        rows.push(row);
    }
    Ok((headers, rows))
}

fn sanitize_table_stem(path: &Path) -> String {
    let raw = path.file_stem().and_then(|s| s.to_str()).unwrap_or("imported_data");
    let mut out = String::new();
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches('_');
    if trimmed.is_empty() {
        "imported_data".to_string()
    } else if trimmed.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        format!("t_{trimmed}")
    } else {
        trimmed.to_string()
    }
}

fn is_single_identifier(s: &str) -> bool {
    !s.is_empty()
        && !s.contains(char::is_whitespace)
        && !s.contains(';')
        && !s.contains('|')
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '"'))
}

fn quote_ident(name: &str) -> String {
    let parts: Vec<&str> = name.split('.').collect();
    parts
        .into_iter()
        .map(|p| {
            let bare = p.trim_matches('"');
            format!("\"{}\"", bare.replace('"', "\"\""))
        })
        .collect::<Vec<_>>()
        .join(".")
}

fn sql_lit(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

#[allow(dead_code)]
fn _keep_tuple_import(_: &Tuple) {}
