//! Meta command parsing and execution
//!
//! PostgreSQL-style meta commands like \d, \dt, \q, etc.

use super::formatter;
use super::help_manager::HelpManager;
use crate::sql::explain_options::{ExplainFormatOption, ExplainOptions};
use crate::sql::explain_storage::{format_storage_features_text, StorageFeatureCollector};
use crate::sql::{
    explain::{ExplainFormat, ExplainMode, ExplainPlanner},
    Parser, Planner,
};
use crate::{Column, DataType, EmbeddedDatabase, Error, Result, Schema};
use colored::Colorize;
use std::path::PathBuf;
use std::sync::Arc;

/// Run a SQL query and pretty-print the result table. Used by the
/// data-listing meta-commands (`\branches`, `\snapshots`, `\dmv`,
/// `\compression`) that previously stubbed out as hint text.
fn print_query_table(db: &EmbeddedDatabase, title: &str, sql: &str, empty_msg: &str) -> Result<()> {
    let (rows, cols) = db.query_with_columns(sql)?;
    println!("\n{}", title.bold());
    if rows.is_empty() {
        println!("{}", empty_msg.dimmed());
        println!();
        return Ok(());
    }
    let schema = Schema::new(cols.into_iter().map(|name| Column::new(name, DataType::Text)).collect());
    println!("{}", formatter::format_results(&rows, &schema));
    println!();
    Ok(())
}

/// `text` as an SQL string literal: single-quoted, embedded quotes doubled.
fn sql_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The words after `\branch`: `diff <source> <target> [<table>]` or
/// `merge <source> <target> [--dry-run] [--strategy <s>]`.
fn parse_branch_command(args: &[String]) -> Option<MetaCommand> {
    const USAGE: &str = "Usage: \\branch diff <source> <target> [<table>]\n       \\branch merge <source> <target> [--dry-run] [--strategy fail|source_wins|target_wins]";
    let usage = || {
        eprintln!("{USAGE}");
        None
    };
    let (Some(verb), Some(source), Some(target)) = (args.first(), args.get(1), args.get(2)) else {
        return usage();
    };
    let rest = args.get(3..).unwrap_or_default();
    match verb.as_str() {
        "diff" if rest.len() <= 1 => Some(MetaCommand::BranchDiff {
            source: source.clone(),
            target: target.clone(),
            table: rest.first().cloned(),
        }),
        "merge" => {
            let mut dry_run = false;
            let mut strategy = None;
            let mut words = rest.iter();
            while let Some(word) = words.next() {
                if word == "--dry-run" {
                    dry_run = true;
                } else if word == "--strategy" {
                    strategy = Some(words.next()?.clone());
                } else if let Some(value) = word.strip_prefix("--strategy=") {
                    strategy = Some(value.to_string());
                } else {
                    return usage();
                }
            }
            Some(MetaCommand::BranchMerge {
                source: source.clone(),
                target: target.clone(),
                dry_run,
                strategy,
            })
        }
        _ => usage(),
    }
}

/// What a role made in the shell is and is not.
const ROLE_NOTICE: &str = "A role made here is a catalog record, not a login: it cannot connect, and no privilege is\nenforced from it. The accounts a server accepts come from the server's own authentication settings.";

/// `name` as an SQL identifier: double-quoted, with embedded quotes doubled.
fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// `text` as an SQL string literal: single-quoted, with embedded quotes doubled.
fn quote_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Read a line from the terminal without echoing it (unix: the terminal's
/// echo is switched off while the line is read). `None` when standard input
/// is not a terminal or cannot be read.
fn read_hidden_line(prompt: &str) -> Option<String> {
    use std::io::{IsTerminal, Write};
    let stdin = std::io::stdin();
    if !stdin.is_terminal() {
        return None;
    }
    eprint!("{prompt}");
    let _ = std::io::stderr().flush();
    let mut line = String::new();
    let echo_off = EchoOff::new(&stdin);
    let read = stdin.read_line(&mut line);
    drop(echo_off);
    eprintln!();
    read.ok()?;
    Some(line.trim_end_matches(['\r', '\n']).to_string())
}

/// The terminal's echo, switched off while this lives and restored when it
/// is dropped (unix). Where the terminal settings cannot be read or changed,
/// or off unix, it changes nothing.
struct EchoOff {
    #[cfg(unix)]
    saved: Option<(std::os::fd::RawFd, libc::termios)>,
}

impl EchoOff {
    #[cfg(unix)]
    fn new(stdin: &std::io::Stdin) -> Self {
        use std::os::fd::AsRawFd;
        let fd = stdin.as_raw_fd();
        let mut current = std::mem::MaybeUninit::<libc::termios>::uninit();
        // SAFETY: `tcgetattr` writes a whole `termios` through the pointer
        // when it succeeds; the value is read only after it returned 0.
        if unsafe { libc::tcgetattr(fd, current.as_mut_ptr()) } != 0 {
            return Self { saved: None };
        }
        // SAFETY: initialised by the successful `tcgetattr` above.
        let saved = unsafe { current.assume_init() };
        let mut quiet = saved;
        quiet.c_lflag &= !libc::ECHO;
        // SAFETY: `fd` is this process's standard input and `quiet` a valid
        // `termios` read from it.
        if unsafe { libc::tcsetattr(fd, libc::TCSANOW, &quiet) } != 0 {
            return Self { saved: None };
        }
        Self {
            saved: Some((fd, saved)),
        }
    }

    #[cfg(not(unix))]
    fn new(_stdin: &std::io::Stdin) -> Self {
        Self {}
    }
}

#[cfg(unix)]
impl Drop for EchoOff {
    fn drop(&mut self) {
        if let Some((fd, saved)) = self.saved.take() {
            // SAFETY: restores the settings `tcgetattr` read from the same fd.
            unsafe { libc::tcsetattr(fd, libc::TCSANOW, &saved) };
        }
    }
}

/// The new password for `\password <user>`: asked twice on the terminal,
/// never echoed. `None` (and a message) when there is no terminal, the two
/// entries differ or the password is empty.
fn read_new_password(user: &str) -> Option<String> {
    let Some(first) = read_hidden_line(&format!("Enter new password for \"{user}\": ")) else {
        eprintln!("\\password needs a terminal to read the password from");
        return None;
    };
    let second = read_hidden_line("Enter it again: ")?;
    if first != second {
        eprintln!("Passwords didn't match.");
        return None;
    }
    if first.is_empty() {
        eprintln!("An empty password is not set.");
        return None;
    }
    Some(first)
}

/// `\admin <group> <verb> [args] [--yes]`: the administrative command of
/// [`crate::admin::commands`] at `group verb`, run as its SQL statement on
/// this shell's database. Without words, or with words that name no
/// command, it lists the commands.
fn run_admin_command(db: &EmbeddedDatabase, words: &[String]) -> Result<()> {
    use crate::admin::commands;
    use std::io::{IsTerminal, Write};
    let yes = words.iter().any(|w| w == "--yes" || w == "-y");
    let words: Vec<&String> = words.iter().filter(|w| *w != "--yes" && *w != "-y").collect();
    let found = match (words.first(), words.get(1)) {
        (Some(group), Some(verb)) => commands::find(group, verb),
        _ => None,
    };
    let Some(cmd) = found else {
        if !words.is_empty() {
            println!(
                "{}",
                format!(
                    "\\admin: no command {}",
                    words.iter().map(|w| w.as_str()).collect::<Vec<_>>().join(" ")
                )
                .yellow()
            );
        }
        println!(
            "{}",
            "Administrative commands (\\admin <group> <verb> [args] [--yes]):".bold()
        );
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
            println!(
                "  {:<44} {}",
                format!("{} {}{args}", c.group, c.verb),
                c.summary.dimmed()
            );
        }
        return Ok(());
    };
    let values: Vec<Option<String>> = (0..cmd.args.len())
        .map(|i| words.get(i + 2).map(|w| (*w).clone()))
        .collect();
    let sql = match cmd.render(&values) {
        Ok(sql) => sql,
        Err(why) => {
            println!("{}", format!("\\admin {} {}: {why}", cmd.group, cmd.verb).red());
            return Ok(());
        }
    };
    if cmd.destructive && !yes {
        if !std::io::stdin().is_terminal() {
            println!("{}", format!("{sql}: add --yes to confirm").yellow());
            return Ok(());
        }
        print!("{sql} -- continue? [y/N] ");
        let _ = std::io::stdout().flush();
        let mut answer = String::new();
        if std::io::stdin().read_line(&mut answer).is_err() || !matches!(answer.trim(), "y" | "Y" | "yes") {
            println!("{}", "Cancelled.".dimmed());
            return Ok(());
        }
    }
    match db.run_statement(&sql)? {
        crate::StatementOutcome::Rows { columns, rows } => {
            if rows.is_empty() {
                println!("{}", "(no rows)".dimmed());
            } else {
                let schema = Schema::new(
                    columns
                        .into_iter()
                        .map(|name| Column::new(name, DataType::Text))
                        .collect(),
                );
                println!("{}", formatter::format_results(&rows, &schema));
            }
        }
        crate::StatementOutcome::Affected(_) => println!("{}", "OK".green()),
    }
    Ok(())
}

/// Meta command types
#[derive(Debug, Clone, PartialEq)]
pub enum MetaCommand {
    /// \q or \exit - Quit REPL
    Quit,
    /// \h or \help - Show help
    Help,
    /// \h `<category>` - Show help for specific category
    HelpCategory(String),
    /// \d - List all tables
    ListTables,
    /// \d `<table>` - Describe table schema
    DescribeTable(String),
    /// \dt - List tables with details
    ListTablesDetailed,
    /// \dS - List system views (dictionary tables)
    ListSystemViews,
    /// \dS `<view>` - Describe system view schema
    DescribeSystemView(String),
    /// \timing - Toggle timing display
    ToggleTiming,
    /// \timing on|off - Set timing display
    SetTiming(bool),
    /// \show lsn - Toggle LSN/transaction number display
    ShowLsn,
    /// \show branch - Show current branch ID
    ShowBranch,

    // v2.0 Feature Commands
    /// \branches - List database branches
    ListBranches,
    /// \use `<branch>` - Switch to database branch
    UseBranch(String),
    /// \branch diff `<source>` `<target>` [`<table>`] - What a branch changed
    BranchDiff {
        /// The branch whose changes are listed.
        source: String,
        /// The branch they are compared with.
        target: String,
        /// Only this table.
        table: Option<String>,
    },
    /// \branch merge `<source>` `<target>` [--dry-run] [--strategy `<s>`]
    BranchMerge {
        /// The branch merged.
        source: String,
        /// The branch merged into.
        target: String,
        /// Report only, change nothing.
        dry_run: bool,
        /// `fail`, `source_wins` or `target_wins`; the default when `None`.
        strategy: Option<String>,
    },
    /// \snapshots - List time-travel snapshots
    ListSnapshots,
    /// \dmv - List materialized views
    ListMaterializedViews,
    /// \dmv `<view>` - Describe materialized view
    DescribeMaterializedView(String),
    /// \compression - Show compression statistics
    ShowCompression,
    /// \compression `<table>` - Show compression stats for table
    ShowCompressionTable(String),

    // v2.1 Feature Commands
    /// \set `<var>` `<value>` - REPL variables are not supported; says so
    SetVariable(String, String),
    /// \set - REPL variables are not supported; says so
    ShowVariables,
    /// \conninfo - Show what this shell is connected to
    ConnInfo,
    /// \x [on|off|auto] - Expanded output
    Expanded(Option<String>),
    /// \pset `<option>` [`<value>`] - Display setting
    Pset {
        /// The option (`format`, `null`, `border`, `maxrows`, `maxwidth`, `pager`, ...)
        option: String,
        /// Its value; none toggles an on/off option and clears `null`
        value: Option<String>,
    },
    /// \t [on|off] - Tuples only
    TuplesOnly(Option<bool>),
    /// \a - Toggle aligned and unaligned output
    Aligned,
    /// \user list - List users
    UserList,
    /// \user add `<name>` - Add user
    UserAdd(String),
    /// \user remove `<name>` - Remove user
    UserRemove(String),
    /// \password `<user>` - Change user password
    ChangePassword(String),
    /// \config - Show current configuration
    ShowConfig,
    /// \config reload - Reload configuration from file
    ConfigReload,
    /// \indexes `<table>` - Show index recommendations
    ShowIndexes(String),
    /// \stats - Show database statistics
    ShowStats,

    // v2.6 AI Feature Commands
    /// \ai templates - List AI schema templates
    AiTemplates,
    /// \ai template `<name>` - Show template details
    AiTemplateDetails(String),
    /// \ai infer `<format>` - Infer schema from clipboard/stdin
    AiInferSchema(String),
    /// \ai generate `<description>` - Generate schema from description
    AiGenerateSchema(String),
    /// \ai optimize `<table>` - AI-powered optimization
    AiOptimize(String),
    /// \ai models - List available AI models
    AiModels,
    /// \ai embed `<text>` - Create embedding for text
    AiEmbed(String),
    /// \ai compare-schema `<schema1>` `<schema2>` - Compare two schemas
    AiCompareSchema { schema1: String, schema2: String },

    // Agent Session Commands
    /// \sessions - List agent sessions
    ListSessions,
    /// \session-new `<name>` - Create new session
    SessionNew(String),
    /// \session `<id>` - Show session details
    SessionDetails(String),
    /// \session-delete `<id>` - Delete session
    SessionDelete(String),
    /// \chat `<id>` - Interactive chat with session
    ChatSession(String),
    /// \session-clear `<id>` - Clear session messages
    SessionClear(String),
    /// \session fork `<id>` `<name>` - Fork agent session
    SessionFork { id: String, name: String },
    /// \session context `<id>` - Show session context
    SessionContext(String),
    /// \session memory `<id>` `<query>` - Search session memory
    SessionMemory { id: String, query: String },
    /// \session summarize `<id>` - Summarize session
    SessionSummarize(String),

    // Vector Management Commands
    /// \vectors - List vector stores
    ListVectors,
    /// \vector `<name>` - Show vector store details
    VectorDetails(String),
    /// \vector create `<name>` `<dims>` `[metric]` - Create vector store
    VectorCreate {
        name: String,
        dimensions: u32,
        metric: Option<String>,
    },
    /// \vector delete `<name>` - Delete vector store
    VectorDelete(String),
    /// \vector stats `<name>` - Show vector statistics
    VectorStats(String),

    // Document Management Commands
    /// \collections - List document collections
    ListCollections,
    /// \collection `<name>` - Show collection details
    CollectionDetails(String),
    /// \docs `<collection>` - List documents in collection
    ListDocumentsInCollection(String),
    /// \doc `<collection>` `<id>` - Get document details
    DocumentDetails { collection: String, id: String },
    /// \search-docs `<query>` - Search documents
    SearchDocuments(String),
    /// \doc chunks `<collection>` `<id>` - Show document chunks
    DocumentChunks { collection: String, id: String },
    /// \doc rechunk `<collection>` `<id>` `<size>` - Re-chunk document
    DocumentRechunk {
        collection: String,
        id: String,
        chunk_size: usize,
    },
    /// \rag `<collection>` `<query>` `[k]` - RAG search
    RagSearch {
        collection: String,
        query: String,
        k: usize,
    },

    // Performance & Utility Commands
    /// \explain `[options]` `<query>` - Show query execution plan with options
    /// Options: analyze, verbose, storage, ai, why_not, indexes, stats, format json|yaml|tree
    ExplainQueryWithOptions { query: String, options: ExplainOptions },
    /// \profile `<query>` - Profile query execution
    ProfileQuery(String),
    /// \telemetry - Show database telemetry
    Telemetry,

    // Database Export Commands
    /// \dump [file] - Dump database to SQL file
    Dump(Option<PathBuf>),

    // v3.2 Multi-Tenancy Commands
    /// \tenants - List all tenants
    TenantList,
    /// \tenant create `<name>` `[plan]` `[isolation]` - Create tenant with plan and isolation mode
    TenantCreate {
        name: String,
        plan: Option<String>,
        isolation: Option<String>,
    },
    /// \tenant use `<name|id>` - Set current tenant context
    TenantUse(String),
    /// \tenant info `<name|id>` - Show tenant details
    TenantInfo(String),
    /// \tenant quota [name|id] - Show quota usage for tenant
    TenantQuota(Option<String>),
    /// \tenant plans - List available plans
    TenantPlansList,
    /// \tenant plan info `<plan>` - Show plan details
    TenantPlanInfo(String),
    /// \tenant plan create `<name>` `<tier>` `<storage_mb>` `<conn>` `<qps>` - Create plan (ID auto-generated)
    TenantPlanCreate {
        name: String,
        tier_id: u32,
        storage_mb: u64,
        max_connections: usize,
        max_qps: usize,
    },
    /// \tenant usage `[name]` - Show real-time usage statistics
    TenantUsage(Option<String>),
    /// \tenant plan edit `<id>` `<field>` `<value>` - Edit plan field
    TenantPlanEdit {
        plan_id: String,
        field: String,
        value: String,
    },
    /// \tenant plan enable `<id>` - Enable plan
    TenantPlanEnable(String),
    /// \tenant plan disable `<id>` - Disable plan
    TenantPlanDisable(String),
    /// \tenant plan delete `<id>` - Delete plan (downgrades tenants)
    TenantPlanDelete(String),
    /// \tenant plan `<name|id>` `<plan>` - Change tenant plan
    TenantPlan { tenant: String, plan: String },
    /// \tenant delete `<name|id>` - Delete tenant
    TenantDelete(String),
    /// \tenant current - Show current tenant context
    TenantCurrent,
    /// \tenant clear - Clear current tenant context
    TenantClearContext,

    // v3.2 RLS Policy Commands
    /// \tenant rls create `<table>` `<policy>` `<expr>` `<cmd>` - Create RLS policy
    TenantRlsCreate {
        table: String,
        policy: String,
        expression: String,
        command: String,
    },
    /// \tenant rls list `<table>` - List RLS policies for table
    TenantRlsList(String),
    /// \tenant rls delete `<table>` `<policy>` - Delete RLS policy
    TenantRlsDelete { table: String, policy: String },

    // v3.2 CDC Commands
    /// \tenant cdc show `[limit]` - Show CDC events
    TenantCdcShow(Option<usize>),
    /// \tenant cdc export `<file>` - Export CDC events to file
    TenantCdcExport(String),

    // v3.2 Migration Commands
    /// \tenant migrate to `<target>` - Initiate tenant migration
    TenantMigrateTo(String),
    /// \tenant migrate status `[tenant]` - Show migration status
    TenantMigrateStatus(Option<String>),

    // v3.2 Custom Quota Commands
    /// \tenant quota set `<tenant>` `<storage>` `<connections>` `<qps>` - Set custom quotas
    TenantQuotaSet {
        tenant: String,
        storage_mb: u64,
        max_connections: usize,
        max_qps: u64,
    },

    // v3.4 Information Commands
    /// \version - Show HeliosDB version information
    Version,
    /// \status - Show database status
    Status,
    /// \settings - Show current REPL settings
    Settings,

    // v3.4 Storage Maintenance Commands
    /// \vacuum `[table]` - Manual compaction (optional: specific table)
    Vacuum(Option<String>),

    // v3.5 Replication Commands
    /// \replication - Show replication status
    ReplicationStatus,

    /// \admin `<group> <verb> [args] [--yes]` - an administrative command of
    /// `admin::commands`, run as its SQL statement
    Admin(Vec<String>),

    /// \pipe `[on|off|sql <query>]` - toggle Pipe SQL (`|>`, FROM-first) or preview desugared SQL
    Pipe(Option<String>),
    /// \import `<file> [into <table>]` - auto-infer schema and load CSV/TSV/JSON/JSONL/SQL
    Import { path: String, table: Option<String> },
    /// \export `<table_or_query> <file> [format]` - export rows to CSV/TSV/JSON/JSONL/Markdown
    Export {
        source: String,
        path: String,
        format: Option<String>,
    },
    /// \diff `<source> [target] [table]` - shorthand branch diff summary or row delta
    Diff {
        source: String,
        target: Option<String>,
        table: Option<String>,
    },
    /// \bench `[iterations] <query>` - micro-benchmark query latency (min/p50/p95/max/qps)
    Bench { iterations: usize, query: String },
    /// \watch `[seconds] <query>` - run query repeatedly at an interval
    Watch { seconds: u64, query: String },
}

impl MetaCommand {
    /// Parse a meta command from input
    pub fn parse(input: &str) -> Option<Self> {
        let trimmed = input.trim();

        if !trimmed.starts_with('\\') {
            return None;
        }

        let rest = trimmed.get(1..).unwrap_or("");
        let parts: Vec<&str> = rest.split_whitespace().collect();
        if parts.is_empty() {
            return None;
        }
        // The commands that take names and settings read their arguments
        // quote-aware (`\d "My Table"`, `\pset null '(null)'`); the ones that take
        // free text or SQL keep the words as typed.
        let quoted = || match super::registry::split_args(rest) {
            Ok(args) => Some(args),
            Err(message) => {
                eprintln!("{message}");
                None
            }
        };

        match parts.first().copied() {
            // Basic commands
            Some("q" | "quit" | "exit") => Some(MetaCommand::Quit),
            Some("h" | "help" | "?") => {
                if parts.len() > 1 {
                    // \h <category> - Help for specific category
                    Some(MetaCommand::HelpCategory(
                        parts.get(1).copied().unwrap_or("").to_string(),
                    ))
                } else {
                    Some(MetaCommand::Help)
                }
            }
            Some("d") => {
                let args = quoted()?;
                match args.get(1) {
                    Some(table) => Some(MetaCommand::DescribeTable(table.clone())),
                    None => Some(MetaCommand::ListTables),
                }
            }
            Some("dt") => Some(MetaCommand::ListTablesDetailed),
            Some("dS") => {
                let args = quoted()?;
                match args.get(1) {
                    Some(view) => Some(MetaCommand::DescribeSystemView(view.clone())),
                    None => Some(MetaCommand::ListSystemViews),
                }
            }
            Some("timing") => match parts.get(1).copied() {
                None => Some(MetaCommand::ToggleTiming),
                Some(arg) if arg.eq_ignore_ascii_case("on") => Some(MetaCommand::SetTiming(true)),
                Some(arg) if arg.eq_ignore_ascii_case("off") => Some(MetaCommand::SetTiming(false)),
                Some(_) => {
                    eprintln!("Usage: \\timing [on|off]");
                    None
                }
            },

            // v3.4 Information Commands
            Some("version") => Some(MetaCommand::Version),
            Some("status") => Some(MetaCommand::Status),
            Some("settings") => Some(MetaCommand::Settings),

            // v3.4 Storage Maintenance
            Some("vacuum") => {
                if parts.len() > 1 {
                    Some(MetaCommand::Vacuum(Some(
                        parts.get(1).copied().unwrap_or("").to_string(),
                    )))
                } else {
                    Some(MetaCommand::Vacuum(None))
                }
            }

            // v3.5 Replication
            Some("replication" | "repl") => Some(MetaCommand::ReplicationStatus),

            Some("show") => {
                if parts.len() > 1 {
                    match parts.get(1).copied() {
                        Some("lsn") => Some(MetaCommand::ShowLsn),
                        Some("branch") => Some(MetaCommand::ShowBranch),
                        _ => {
                            eprintln!(
                                "Unknown show command: {}. Try \\show lsn or \\show branch",
                                parts.get(1).copied().unwrap_or("")
                            );
                            None
                        }
                    }
                } else {
                    eprintln!("Usage: \\show <command> (lsn, branch)");
                    None
                }
            }
            Some("lsn") => Some(MetaCommand::ShowLsn), // Keep for backward compatibility

            // v2.0 Feature commands
            Some("branches") => Some(MetaCommand::ListBranches),
            Some("branch") => {
                let args = quoted()?;
                parse_branch_command(args.get(1..).unwrap_or_default())
            }
            Some("use" | "switch") => {
                let args = quoted()?;
                if let Some(branch) = args.get(1) {
                    Some(MetaCommand::UseBranch(branch.clone()))
                } else {
                    eprintln!("Usage: \\use <branch_name>");
                    None
                }
            }
            Some("snapshots") => Some(MetaCommand::ListSnapshots),
            Some("admin") => Some(MetaCommand::Admin(quoted()?.into_iter().skip(1).collect())),
            Some("ha") => {
                let mut args: Vec<String> = quoted()?.into_iter().skip(1).collect();
                if args.is_empty() {
                    args.push("status".to_string());
                }
                args.insert(0, "ha".to_string());
                Some(MetaCommand::Admin(args))
            }
            Some("shard") => {
                let mut args: Vec<String> = quoted()?.into_iter().skip(1).collect();
                if args.is_empty() {
                    args.push("identity".to_string());
                }
                args.insert(0, "shard".to_string());
                Some(MetaCommand::Admin(args))
            }

            Some("pipe") => {
                let tail = rest
                    .get("pipe".len()..)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                Some(MetaCommand::Pipe(tail))
            }

            Some("import") => {
                let args = quoted()?;
                let Some(path) = args.get(1).cloned() else {
                    eprintln!("Usage: \\import <file> [into <table>]");
                    return None;
                };
                let table = match args.get(2).map(String::as_str) {
                    None => None,
                    Some(kw) if kw.eq_ignore_ascii_case("into") => match args.get(3).cloned() {
                        Some(tbl) if args.len() == 4 => Some(tbl),
                        _ => {
                            eprintln!("Usage: \\import <file> [into <table>]");
                            return None;
                        }
                    },
                    Some(tbl) if args.len() == 3 => Some(tbl.to_string()),
                    _ => {
                        eprintln!("Usage: \\import <file> [into <table>]");
                        return None;
                    }
                };
                Some(MetaCommand::Import { path, table })
            }

            Some("export") => {
                let args = quoted()?;
                if args.len() < 3 || args.len() > 4 {
                    eprintln!("Usage: \\export <table_or_quoted_query> <file> [csv|tsv|json|jsonl|md]");
                    return None;
                }
                let source = args.get(1).cloned().unwrap_or_default();
                let path = args.get(2).cloned().unwrap_or_default();
                let format = args.get(3).cloned();
                Some(MetaCommand::Export { source, path, format })
            }

            Some("diff") => {
                let args = quoted()?;
                if args.len() < 2 || args.len() > 4 {
                    eprintln!("Usage: \\diff <source_branch> [target_branch] [table]");
                    return None;
                }
                let source = args.get(1).cloned().unwrap_or_default();
                let target = args.get(2).cloned();
                let table = args.get(3).cloned();
                Some(MetaCommand::Diff { source, target, table })
            }

            Some("bench") => {
                let after = rest.get("bench".len()..).unwrap_or("").trim();
                if after.is_empty() {
                    eprintln!("Usage: \\bench [iterations] <query>");
                    return None;
                }
                let mut words = after.splitn(2, char::is_whitespace);
                let first = words.next().unwrap_or("");
                let remainder = words.next().map(str::trim).unwrap_or("");
                if let Ok(iters) = first.parse::<usize>() {
                    if remainder.is_empty() {
                        eprintln!("Usage: \\bench [iterations] <query>");
                        return None;
                    }
                    Some(MetaCommand::Bench {
                        iterations: iters,
                        query: remainder.trim_end_matches(';').trim().to_string(),
                    })
                } else {
                    Some(MetaCommand::Bench {
                        iterations: 10,
                        query: after.trim_end_matches(';').trim().to_string(),
                    })
                }
            }

            Some("watch") => {
                let after = rest.get("watch".len()..).unwrap_or("").trim();
                if after.is_empty() {
                    eprintln!("Usage: \\watch [seconds] <query>");
                    return None;
                }
                let mut words = after.splitn(2, char::is_whitespace);
                let first = words.next().unwrap_or("");
                let remainder = words.next().map(str::trim).unwrap_or("");
                if let Ok(secs) = first.parse::<u64>() {
                    if remainder.is_empty() {
                        eprintln!("Usage: \\watch [seconds] <query>");
                        return None;
                    }
                    Some(MetaCommand::Watch {
                        seconds: secs,
                        query: remainder.trim_end_matches(';').trim().to_string(),
                    })
                } else {
                    Some(MetaCommand::Watch {
                        seconds: 2,
                        query: after.trim_end_matches(';').trim().to_string(),
                    })
                }
            }
            Some("dmv") => {
                if parts.len() > 1 {
                    Some(MetaCommand::DescribeMaterializedView(
                        parts.get(1).copied().unwrap_or("").to_string(),
                    ))
                } else {
                    Some(MetaCommand::ListMaterializedViews)
                }
            }
            Some("compression") => {
                if parts.len() > 1 {
                    Some(MetaCommand::ShowCompressionTable(
                        parts.get(1).copied().unwrap_or("").to_string(),
                    ))
                } else {
                    Some(MetaCommand::ShowCompression)
                }
            }

            // v2.1 Feature commands
            Some("set") => {
                if parts.len() > 2 {
                    let value = parts.get(2..).map_or(String::new(), |s| s.join(" "));
                    Some(MetaCommand::SetVariable(
                        parts.get(1).copied().unwrap_or("").to_string(),
                        value,
                    ))
                } else {
                    Some(MetaCommand::ShowVariables)
                }
            }
            Some("conninfo") => Some(MetaCommand::ConnInfo),

            // Display settings
            Some("x") => {
                let args = quoted()?;
                Some(MetaCommand::Expanded(args.get(1).cloned()))
            }
            Some("pset") => {
                let args = quoted()?;
                let option = args.get(1)?.clone();
                Some(MetaCommand::Pset {
                    option,
                    value: args.get(2).cloned(),
                })
            }
            Some("t") => match parts.get(1).copied() {
                None => Some(MetaCommand::TuplesOnly(None)),
                Some(arg) if arg.eq_ignore_ascii_case("on") => Some(MetaCommand::TuplesOnly(Some(true))),
                Some(arg) if arg.eq_ignore_ascii_case("off") => Some(MetaCommand::TuplesOnly(Some(false))),
                Some(_) => {
                    eprintln!("Usage: \\t [on|off]");
                    None
                }
            },
            Some("a") => Some(MetaCommand::Aligned),
            Some("user") => {
                if parts.len() > 1 {
                    match parts.get(1).copied() {
                        Some("list") => Some(MetaCommand::UserList),
                        Some("add") => {
                            if parts.len() > 2 {
                                Some(MetaCommand::UserAdd(parts.get(2).copied().unwrap_or("").to_string()))
                            } else {
                                None
                            }
                        }
                        Some("remove") => {
                            if parts.len() > 2 {
                                Some(MetaCommand::UserRemove(parts.get(2).copied().unwrap_or("").to_string()))
                            } else {
                                None
                            }
                        }
                        _ => None,
                    }
                } else {
                    Some(MetaCommand::UserList)
                }
            }
            Some("password") => {
                if parts.len() > 1 {
                    Some(MetaCommand::ChangePassword(
                        parts.get(1).copied().unwrap_or("").to_string(),
                    ))
                } else {
                    None
                }
            }
            Some("config") => {
                if parts.len() > 1 && parts.get(1).copied() == Some("reload") {
                    Some(MetaCommand::ConfigReload)
                } else {
                    Some(MetaCommand::ShowConfig)
                }
            }
            Some("indexes") => {
                if parts.len() > 1 {
                    Some(MetaCommand::ShowIndexes(
                        parts.get(1).copied().unwrap_or("").to_string(),
                    ))
                } else {
                    None
                }
            }
            Some("stats") => Some(MetaCommand::ShowStats),

            // v2.6 AI Feature commands
            Some("ai") => {
                if parts.len() > 1 {
                    match parts.get(1).copied() {
                        Some("templates") => Some(MetaCommand::AiTemplates),
                        Some("template") => {
                            if parts.len() > 2 {
                                Some(MetaCommand::AiTemplateDetails(
                                    parts.get(2).copied().unwrap_or("").to_string(),
                                ))
                            } else {
                                eprintln!("Usage: \\ai template <name>");
                                None
                            }
                        }
                        Some("infer") => {
                            let format = if parts.len() > 2 {
                                parts.get(2).copied().unwrap_or("json")
                            } else {
                                "json"
                            };
                            Some(MetaCommand::AiInferSchema(format.to_string()))
                        }
                        Some("generate") => {
                            if parts.len() > 2 {
                                let desc = parts.get(2..).map_or(String::new(), |s| s.join(" "));
                                Some(MetaCommand::AiGenerateSchema(desc))
                            } else {
                                eprintln!("Usage: \\ai generate <description>");
                                None
                            }
                        }
                        Some("optimize") => {
                            if parts.len() > 2 {
                                Some(MetaCommand::AiOptimize(parts.get(2).copied().unwrap_or("").to_string()))
                            } else {
                                eprintln!("Usage: \\ai optimize <table>");
                                None
                            }
                        }
                        Some("models") => Some(MetaCommand::AiModels),
                        Some("embed") => {
                            if parts.len() > 2 {
                                let text = parts.get(2..).map_or(String::new(), |s| s.join(" "));
                                Some(MetaCommand::AiEmbed(text))
                            } else {
                                eprintln!("Usage: \\ai embed <text>");
                                None
                            }
                        }
                        Some("compare-schema") => {
                            if parts.len() >= 4 {
                                Some(MetaCommand::AiCompareSchema {
                                    schema1: parts.get(2).copied().unwrap_or("").to_string(),
                                    schema2: parts.get(3).copied().unwrap_or("").to_string(),
                                })
                            } else {
                                eprintln!("Usage: \\ai compare-schema <schema1> <schema2>");
                                None
                            }
                        }
                        _ => {
                            eprintln!("Unknown AI command. Try: \\ai templates, \\ai template <name>, \\ai infer, \\ai generate, \\ai optimize, \\ai models, \\ai embed, \\ai compare-schema");
                            None
                        }
                    }
                } else {
                    eprintln!("AI Commands: templates, template <name>, infer [format], generate <desc>, optimize <table>, models, embed <text>, compare-schema <s1> <s2>");
                    None
                }
            }

            // Agent Session Commands
            Some("sessions") => Some(MetaCommand::ListSessions),
            Some("session-new") => {
                if parts.len() > 1 {
                    Some(MetaCommand::SessionNew(parts.get(1).copied().unwrap_or("").to_string()))
                } else {
                    eprintln!("Usage: \\session-new <name>");
                    None
                }
            }
            Some("session") => {
                if parts.len() > 1 {
                    match parts.get(1).copied() {
                        Some("fork") => {
                            if parts.len() >= 4 {
                                Some(MetaCommand::SessionFork {
                                    id: parts.get(2).copied().unwrap_or("").to_string(),
                                    name: parts.get(3..).map_or(String::new(), |s| s.join(" ")),
                                })
                            } else {
                                eprintln!("Usage: \\session fork <id> <new_name>");
                                None
                            }
                        }
                        Some("context") => {
                            if parts.len() >= 3 {
                                Some(MetaCommand::SessionContext(
                                    parts.get(2).copied().unwrap_or("").to_string(),
                                ))
                            } else {
                                eprintln!("Usage: \\session context <id>");
                                None
                            }
                        }
                        Some("memory") => {
                            if parts.len() >= 4 {
                                Some(MetaCommand::SessionMemory {
                                    id: parts.get(2).copied().unwrap_or("").to_string(),
                                    query: parts.get(3..).map_or(String::new(), |s| s.join(" ")),
                                })
                            } else {
                                eprintln!("Usage: \\session memory <id> <query>");
                                None
                            }
                        }
                        Some("summarize") => {
                            if parts.len() >= 3 {
                                Some(MetaCommand::SessionSummarize(
                                    parts.get(2).copied().unwrap_or("").to_string(),
                                ))
                            } else {
                                eprintln!("Usage: \\session summarize <id>");
                                None
                            }
                        }
                        _ => {
                            // Default: treat as session ID for details
                            Some(MetaCommand::SessionDetails(
                                parts.get(1).copied().unwrap_or("").to_string(),
                            ))
                        }
                    }
                } else {
                    eprintln!("Usage: \\session <id> | \\session fork|context|memory|summarize <args>");
                    None
                }
            }
            Some("session-delete") => {
                if parts.len() > 1 {
                    Some(MetaCommand::SessionDelete(
                        parts.get(1).copied().unwrap_or("").to_string(),
                    ))
                } else {
                    eprintln!("Usage: \\session-delete <id>");
                    None
                }
            }
            Some("chat") => {
                if parts.len() > 1 {
                    Some(MetaCommand::ChatSession(
                        parts.get(1).copied().unwrap_or("").to_string(),
                    ))
                } else {
                    eprintln!("Usage: \\chat <session_id>");
                    None
                }
            }
            Some("session-clear") => {
                if parts.len() > 1 {
                    Some(MetaCommand::SessionClear(
                        parts.get(1).copied().unwrap_or("").to_string(),
                    ))
                } else {
                    eprintln!("Usage: \\session-clear <id>");
                    None
                }
            }

            // Vector Management Commands
            Some("vectors") => Some(MetaCommand::ListVectors),
            Some("vector") => {
                if parts.len() > 1 {
                    match parts.get(1).copied() {
                        Some("create") => {
                            if parts.len() >= 4 {
                                let name = parts.get(2).copied().unwrap_or("").to_string();
                                let dims = parts.get(3).and_then(|s| s.parse::<u32>().ok()).unwrap_or(384);
                                let metric = parts.get(4).map(|s| s.to_string());
                                Some(MetaCommand::VectorCreate {
                                    name,
                                    dimensions: dims,
                                    metric,
                                })
                            } else {
                                eprintln!("Usage: \\vector create <name> <dimensions> [metric]");
                                eprintln!("  metrics: cosine, l2, inner_product");
                                eprintln!("  Example: \\vector create embeddings 384 cosine");
                                None
                            }
                        }
                        Some("delete") => {
                            if parts.len() > 2 {
                                Some(MetaCommand::VectorDelete(
                                    parts.get(2).copied().unwrap_or("").to_string(),
                                ))
                            } else {
                                eprintln!("Usage: \\vector delete <name>");
                                None
                            }
                        }
                        Some("stats") => {
                            if parts.len() > 2 {
                                Some(MetaCommand::VectorStats(
                                    parts.get(2).copied().unwrap_or("").to_string(),
                                ))
                            } else {
                                eprintln!("Usage: \\vector stats <name>");
                                None
                            }
                        }
                        _ => {
                            // Default to showing details for the store name
                            Some(MetaCommand::VectorDetails(
                                parts.get(1).copied().unwrap_or("").to_string(),
                            ))
                        }
                    }
                } else {
                    eprintln!("Usage: \\vector <name> | \\vector create|delete|stats <name>");
                    None
                }
            }

            // Document Management Commands
            Some("collections") => Some(MetaCommand::ListCollections),
            Some("collection") => {
                if parts.len() > 1 {
                    Some(MetaCommand::CollectionDetails(
                        parts.get(1).copied().unwrap_or("").to_string(),
                    ))
                } else {
                    eprintln!("Usage: \\collection <name>");
                    None
                }
            }
            Some("docs") => {
                if parts.len() > 1 {
                    Some(MetaCommand::ListDocumentsInCollection(
                        parts.get(1).copied().unwrap_or("").to_string(),
                    ))
                } else {
                    eprintln!("Usage: \\docs <collection>");
                    None
                }
            }
            Some("doc") => {
                if parts.len() > 1 {
                    match parts.get(1).copied() {
                        Some("chunks") => {
                            if parts.len() >= 4 {
                                Some(MetaCommand::DocumentChunks {
                                    collection: parts.get(2).copied().unwrap_or("").to_string(),
                                    id: parts.get(3).copied().unwrap_or("").to_string(),
                                })
                            } else {
                                eprintln!("Usage: \\doc chunks <collection> <id>");
                                None
                            }
                        }
                        Some("rechunk") => {
                            if parts.len() >= 5 {
                                let chunk_size = parts.get(4).and_then(|s| s.parse::<usize>().ok()).unwrap_or(512);
                                Some(MetaCommand::DocumentRechunk {
                                    collection: parts.get(2).copied().unwrap_or("").to_string(),
                                    id: parts.get(3).copied().unwrap_or("").to_string(),
                                    chunk_size,
                                })
                            } else {
                                eprintln!("Usage: \\doc rechunk <collection> <id> <chunk_size>");
                                None
                            }
                        }
                        _ => {
                            // Default: treat as \doc <collection> <id>
                            if parts.len() >= 3 {
                                Some(MetaCommand::DocumentDetails {
                                    collection: parts.get(1).copied().unwrap_or("").to_string(),
                                    id: parts.get(2).copied().unwrap_or("").to_string(),
                                })
                            } else {
                                eprintln!("Usage: \\doc <collection> <id> | \\doc chunks|rechunk <args>");
                                None
                            }
                        }
                    }
                } else {
                    eprintln!("Usage: \\doc <collection> <id> | \\doc chunks|rechunk <args>");
                    None
                }
            }
            Some("rag") => {
                if parts.len() >= 3 {
                    let k = parts.get(3).and_then(|s| s.parse::<usize>().ok()).unwrap_or(5);
                    Some(MetaCommand::RagSearch {
                        collection: parts.get(1).copied().unwrap_or("").to_string(),
                        query: parts.get(2..).map_or(String::new(), |s| {
                            s.iter()
                                .filter(|s| s.parse::<usize>().is_err())
                                .cloned()
                                .collect::<Vec<_>>()
                                .join(" ")
                        }),
                        k,
                    })
                } else {
                    eprintln!("Usage: \\rag <collection> <query> [k]");
                    eprintln!("  Example: \\rag docs \"what is vector search\" 10");
                    None
                }
            }
            Some("search-docs") => {
                if parts.len() > 1 {
                    let query = parts.get(1..).map_or(String::new(), |s| s.join(" "));
                    Some(MetaCommand::SearchDocuments(query))
                } else {
                    eprintln!("Usage: \\search-docs <query>");
                    None
                }
            }

            // Performance & Utility Commands
            Some("explain") => {
                if parts.len() > 1 {
                    // Parse options: \explain [analyze] [verbose] [storage] [ai] [why_not] [indexes] [stats] [format json|yaml|tree] <query>
                    let mut options = ExplainOptions::default();
                    let mut idx = 1;

                    while idx < parts.len() {
                        let part_lower = parts.get(idx).map_or(String::new(), |s| s.to_lowercase());
                        match part_lower.as_str() {
                            "analyze" => {
                                options.analyze = true;
                                idx += 1;
                            }
                            "verbose" => {
                                options.verbose = true;
                                idx += 1;
                            }
                            "storage" => {
                                options.storage = true;
                                idx += 1;
                            }
                            "ai" => {
                                options.ai = true;
                                idx += 1;
                            }
                            "why_not" | "whynot" => {
                                options.why_not = true;
                                idx += 1;
                            }
                            "indexes" => {
                                options.indexes = true;
                                idx += 1;
                            }
                            "stats" | "statistics" => {
                                options.statistics = true;
                                idx += 1;
                            }
                            "costs" => {
                                options.costs = true;
                                idx += 1;
                            }
                            "buffers" => {
                                options.buffers = true;
                                idx += 1;
                            }
                            "timing" => {
                                options.timing = true;
                                idx += 1;
                            }
                            "summary" => {
                                options.summary = true;
                                idx += 1;
                            }
                            "format" => {
                                if idx + 1 < parts.len() {
                                    options.format =
                                        match parts.get(idx + 1).map_or(String::new(), |s| s.to_lowercase()).as_str() {
                                            "json" => ExplainFormatOption::Json,
                                            "yaml" => ExplainFormatOption::Yaml,
                                            "tree" => ExplainFormatOption::Tree,
                                            "text" => ExplainFormatOption::Text,
                                            _ => ExplainFormatOption::Text,
                                        };
                                    idx += 2;
                                } else {
                                    idx += 1;
                                }
                            }
                            // Any non-option word starts the SQL query
                            _ => break,
                        }
                    }

                    if idx < parts.len() {
                        let query = parts.get(idx..).map_or(String::new(), |s| s.join(" "));
                        Some(MetaCommand::ExplainQueryWithOptions { query, options })
                    } else {
                        Self::print_explain_usage();
                        None
                    }
                } else {
                    Self::print_explain_usage();
                    None
                }
            }
            Some("profile") => {
                if parts.len() > 1 {
                    let query = parts.get(1..).map_or(String::new(), |s| s.join(" "));
                    Some(MetaCommand::ProfileQuery(query))
                } else {
                    eprintln!("Usage: \\profile <SQL query>");
                    eprintln!("  Example: \\profile SELECT * FROM users");
                    None
                }
            }
            Some("telemetry") => Some(MetaCommand::Telemetry),

            Some("dump") => {
                let file = if parts.len() > 1 {
                    Some(std::path::PathBuf::from(parts.get(1).copied().unwrap_or("")))
                } else {
                    None
                };
                Some(MetaCommand::Dump(file))
            }

            // v3.2 Multi-Tenancy Commands
            Some("tenants") => Some(MetaCommand::TenantList),
            Some("tenant") => {
                if parts.len() > 1 {
                    match parts.get(1).copied() {
                        Some("list") => Some(MetaCommand::TenantList),
                        Some("create") => {
                            if parts.len() > 2 {
                                let name = parts.get(2).copied().unwrap_or("").to_string();
                                let plan = parts.get(3).map(|s| s.to_string());
                                let isolation = parts.get(4).map(|s| s.to_string());
                                Some(MetaCommand::TenantCreate { name, plan, isolation })
                            } else {
                                eprintln!("{}", "Usage: \\tenant create <name> [plan] [isolation]".bold());
                                eprintln!();
                                eprintln!("{}", "Arguments:".bold());
                                eprintln!("  {}      Tenant name (required)", "<name>".cyan());
                                eprintln!("  {}      Plan tier (optional, default: free)", "[plan]".cyan());
                                eprintln!("  {} Isolation mode (optional, default: shared)", "[isolation]".cyan());
                                eprintln!();
                                eprintln!("{}", "Plans:".bold());
                                eprintln!("  {}     - 100 MB, 5 connections, 10 QPS", "free".green());
                                eprintln!("  {}  - 1 GB, 20 connections, 100 QPS", "starter".green());
                                eprintln!("  {}      - 10 GB, 100 connections, 1000 QPS", "pro".green());
                                eprintln!("  {} - 100 GB, 1000 connections, 10000 QPS", "enterprise".green());
                                eprintln!("  {} - Unlimited resources", "unlimited".green());
                                eprintln!();
                                eprintln!("{}", "Isolation Modes:".bold());
                                eprintln!(
                                    "  {} (or {}) - SharedSchema with RLS (default)",
                                    "shared".yellow(),
                                    "rls".yellow()
                                );
                                eprintln!("  {}        - Schema per tenant", "schema".yellow());
                                eprintln!(
                                    "  {} (or {})  - Database per tenant",
                                    "database".yellow(),
                                    "db".yellow()
                                );
                                eprintln!();
                                eprintln!("{}", "Examples:".bold());
                                eprintln!("  {} - Free plan, shared isolation", "\\tenant create AcmeCorp".cyan());
                                eprintln!("  {} - Starter plan", "\\tenant create AcmeCorp starter".cyan());
                                eprintln!(
                                    "  {} - Pro plan, schema isolation",
                                    "\\tenant create AcmeCorp pro schema".cyan()
                                );
                                eprintln!(
                                    "  {} - Enterprise, database isolation",
                                    "\\tenant create AcmeCorp enterprise db".cyan()
                                );
                                None
                            }
                        }
                        Some("use") => {
                            if parts.len() > 2 {
                                Some(MetaCommand::TenantUse(parts.get(2).copied().unwrap_or("").to_string()))
                            } else {
                                eprintln!("Usage: \\tenant use <name|id>");
                                None
                            }
                        }
                        Some("info") => {
                            if parts.len() > 2 {
                                Some(MetaCommand::TenantInfo(parts.get(2).copied().unwrap_or("").to_string()))
                            } else {
                                eprintln!("Usage: \\tenant info <name|id>");
                                None
                            }
                        }
                        Some("quota") => {
                            // Check for 'set' subcommand
                            if parts.len() > 2 && parts.get(2).copied() == Some("set") {
                                // \tenant quota set <tenant> <storage_mb> <connections> <qps>
                                if parts.len() >= 7 {
                                    let tenant = parts.get(3).copied().unwrap_or("").to_string();
                                    let storage_mb = parts.get(4).and_then(|s| s.parse::<u64>().ok()).unwrap_or(1024);
                                    let max_connections =
                                        parts.get(5).and_then(|s| s.parse::<usize>().ok()).unwrap_or(10);
                                    let max_qps = parts.get(6).and_then(|s| s.parse::<u64>().ok()).unwrap_or(1000);

                                    Some(MetaCommand::TenantQuotaSet {
                                        tenant,
                                        storage_mb,
                                        max_connections,
                                        max_qps,
                                    })
                                } else {
                                    eprintln!("Usage: \\tenant quota set <tenant> <storage_mb> <connections> <qps>");
                                    eprintln!("  Example: \\tenant quota set acme-corp 5000 25 10000");
                                    None
                                }
                            } else {
                                // \tenant quota [tenant]
                                let tenant_ref = parts.get(2).map(|s| s.to_string());
                                Some(MetaCommand::TenantQuota(tenant_ref))
                            }
                        }
                        Some("usage") => {
                            // \tenant usage [tenant]
                            let tenant_ref = parts.get(2).map(|s| s.to_string());
                            Some(MetaCommand::TenantUsage(tenant_ref))
                        }
                        Some("plans") => {
                            // \tenant plans - list available plans
                            Some(MetaCommand::TenantPlansList)
                        }
                        Some("plan") => {
                            if parts.len() > 2 {
                                match parts.get(2).copied() {
                                    Some("info") => {
                                        // \tenant plan info <plan>
                                        if parts.len() > 3 {
                                            Some(MetaCommand::TenantPlanInfo(
                                                parts.get(3).copied().unwrap_or("").to_string(),
                                            ))
                                        } else {
                                            eprintln!("Usage: \\tenant plan info <plan>");
                                            None
                                        }
                                    }
                                    Some("create") => {
                                        // \tenant plan create <name> <tier> <storage_mb> <conn> <qps>
                                        if parts.len() >= 8 {
                                            let name = parts.get(3).copied().unwrap_or("").to_string();
                                            let tier_id =
                                                parts.get(4).and_then(|s| s.parse::<u32>().ok()).unwrap_or(100);
                                            let storage_mb =
                                                parts.get(5).and_then(|s| s.parse::<u64>().ok()).unwrap_or(100);
                                            let max_connections =
                                                parts.get(6).and_then(|s| s.parse::<usize>().ok()).unwrap_or(5);
                                            let max_qps =
                                                parts.get(7).and_then(|s| s.parse::<usize>().ok()).unwrap_or(10);
                                            Some(MetaCommand::TenantPlanCreate {
                                                name,
                                                tier_id,
                                                storage_mb,
                                                max_connections,
                                                max_qps,
                                            })
                                        } else {
                                            eprintln!(
                                                "Usage: \\tenant plan create <name> <tier> <storage_mb> <conn> <qps>"
                                            );
                                            eprintln!("  Example: \\tenant plan create Basic 150 500 10 50");
                                            eprintln!("  Plan ID is auto-generated from name (lowercase, no spaces)");
                                            None
                                        }
                                    }
                                    Some("edit") => {
                                        // \tenant plan edit <id> <field> <value>
                                        if parts.len() >= 6 {
                                            Some(MetaCommand::TenantPlanEdit {
                                                plan_id: parts.get(3).copied().unwrap_or("").to_string(),
                                                field: parts.get(4).copied().unwrap_or("").to_string(),
                                                value: parts.get(5..).map_or(String::new(), |s| s.join(" ")),
                                            })
                                        } else {
                                            eprintln!("Usage: \\tenant plan edit <id> <field> <value>");
                                            eprintln!("  Fields: name, description, tier, storage, connections, qps");
                                            eprintln!("  Example: \\tenant plan edit starter tier 250");
                                            None
                                        }
                                    }
                                    Some("enable") => {
                                        // \tenant plan enable <id>
                                        if parts.len() > 3 {
                                            Some(MetaCommand::TenantPlanEnable(
                                                parts.get(3).copied().unwrap_or("").to_string(),
                                            ))
                                        } else {
                                            eprintln!("Usage: \\tenant plan enable <plan_id>");
                                            None
                                        }
                                    }
                                    Some("disable") => {
                                        // \tenant plan disable <id>
                                        if parts.len() > 3 {
                                            Some(MetaCommand::TenantPlanDisable(
                                                parts.get(3).copied().unwrap_or("").to_string(),
                                            ))
                                        } else {
                                            eprintln!("Usage: \\tenant plan disable <plan_id>");
                                            None
                                        }
                                    }
                                    Some("delete") => {
                                        // \tenant plan delete <id>
                                        if parts.len() > 3 {
                                            Some(MetaCommand::TenantPlanDelete(
                                                parts.get(3).copied().unwrap_or("").to_string(),
                                            ))
                                        } else {
                                            eprintln!("Usage: \\tenant plan delete <plan_id>");
                                            eprintln!("  Note: Tenants on this plan will be downgraded");
                                            None
                                        }
                                    }
                                    _ => {
                                        // \tenant plan <tenant> <plan> - assign tenant to plan
                                        if parts.len() > 3 {
                                            Some(MetaCommand::TenantPlan {
                                                tenant: parts.get(2).copied().unwrap_or("").to_string(),
                                                plan: parts.get(3).copied().unwrap_or("").to_string(),
                                            })
                                        } else {
                                            Self::print_plan_help();
                                            None
                                        }
                                    }
                                }
                            } else {
                                Self::print_plan_help();
                                None
                            }
                        }
                        Some("delete") => {
                            if parts.len() > 2 {
                                Some(MetaCommand::TenantDelete(
                                    parts.get(2).copied().unwrap_or("").to_string(),
                                ))
                            } else {
                                eprintln!("Usage: \\tenant delete <name|id>");
                                None
                            }
                        }
                        Some("rls") => {
                            // \tenant rls <subcommand>
                            if parts.len() > 2 {
                                match parts.get(2).copied() {
                                    Some("create") => {
                                        // \tenant rls create <table> <policy> <expr> <cmd>
                                        if parts.len() >= 7 {
                                            let table = parts.get(3).copied().unwrap_or("").to_string();
                                            let policy = parts.get(4).copied().unwrap_or("").to_string();
                                            let expression = parts.get(5).copied().unwrap_or("").to_string();
                                            let command = parts.get(6).copied().unwrap_or("").to_string();

                                            Some(MetaCommand::TenantRlsCreate {
                                                table,
                                                policy,
                                                expression,
                                                command,
                                            })
                                        } else {
                                            eprintln!(
                                                "Usage: \\tenant rls create <table> <policy> <expression> <command>"
                                            );
                                            eprintln!("  Commands: ALL, SELECT, INSERT, UPDATE, DELETE");
                                            eprintln!("  Example: \\tenant rls create customers tenant_filter \"tenant_id=current_tenant()\" ALL");
                                            None
                                        }
                                    }
                                    Some("list") => {
                                        // \tenant rls list <table>
                                        if parts.len() >= 4 {
                                            Some(MetaCommand::TenantRlsList(
                                                parts.get(3).copied().unwrap_or("").to_string(),
                                            ))
                                        } else {
                                            eprintln!("Usage: \\tenant rls list <table>");
                                            None
                                        }
                                    }
                                    Some("delete") => {
                                        // \tenant rls delete <table> <policy>
                                        if parts.len() >= 5 {
                                            Some(MetaCommand::TenantRlsDelete {
                                                table: parts.get(3).copied().unwrap_or("").to_string(),
                                                policy: parts.get(4).copied().unwrap_or("").to_string(),
                                            })
                                        } else {
                                            eprintln!("Usage: \\tenant rls delete <table> <policy>");
                                            None
                                        }
                                    }
                                    _ => {
                                        eprintln!("Unknown rls subcommand: {}", parts.get(2).copied().unwrap_or(""));
                                        eprintln!("Available: create, list, delete");
                                        None
                                    }
                                }
                            } else {
                                eprintln!("Usage: \\tenant rls <create|list|delete>");
                                None
                            }
                        }
                        Some("cdc") => {
                            // \tenant cdc <subcommand>
                            if parts.len() > 2 {
                                match parts.get(2).copied() {
                                    Some("show") => {
                                        let limit = parts.get(3).and_then(|s| s.parse::<usize>().ok());
                                        Some(MetaCommand::TenantCdcShow(limit))
                                    }
                                    Some("export") => {
                                        if parts.len() >= 4 {
                                            Some(MetaCommand::TenantCdcExport(
                                                parts.get(3).copied().unwrap_or("").to_string(),
                                            ))
                                        } else {
                                            eprintln!("Usage: \\tenant cdc export <file>");
                                            None
                                        }
                                    }
                                    _ => {
                                        eprintln!("Unknown cdc subcommand: {}", parts.get(2).copied().unwrap_or(""));
                                        eprintln!("Available: show, export");
                                        None
                                    }
                                }
                            } else {
                                // Default to show with limit 10
                                Some(MetaCommand::TenantCdcShow(Some(10)))
                            }
                        }
                        Some("migrate") => {
                            // \tenant migrate <subcommand>
                            if parts.len() > 2 {
                                match parts.get(2).copied() {
                                    Some("to") => {
                                        if parts.len() >= 4 {
                                            Some(MetaCommand::TenantMigrateTo(
                                                parts.get(3).copied().unwrap_or("").to_string(),
                                            ))
                                        } else {
                                            eprintln!("Usage: \\tenant migrate to <target>");
                                            None
                                        }
                                    }
                                    Some("status") => {
                                        let tenant = parts.get(3).map(|s| s.to_string());
                                        Some(MetaCommand::TenantMigrateStatus(tenant))
                                    }
                                    _ => {
                                        eprintln!(
                                            "Unknown migrate subcommand: {}",
                                            parts.get(2).copied().unwrap_or("")
                                        );
                                        eprintln!("Available: to, status");
                                        None
                                    }
                                }
                            } else {
                                eprintln!("Usage: \\tenant migrate <to|status>");
                                None
                            }
                        }
                        Some("current") => Some(MetaCommand::TenantCurrent),
                        Some("clear") => Some(MetaCommand::TenantClearContext),
                        _ => {
                            // Treat as shorthand for \tenant info <name>
                            Some(MetaCommand::TenantInfo(parts.get(1).copied().unwrap_or("").to_string()))
                        }
                    }
                } else {
                    // No subcommand - show list
                    Some(MetaCommand::TenantList)
                }
            }

            _ => None,
        }
    }

    /// Execute the meta command
    ///
    /// # Arguments
    ///
    /// * `db` - Reference to the database
    /// * `show_timing` - Whether timing is currently enabled
    /// * `config` - Optional reference to the current REPL config (for reload support)
    pub fn execute(
        &self,
        db: &EmbeddedDatabase,
        show_timing: bool,
        config: Option<&super::ReplConfig>,
    ) -> Result<MetaCommandResult> {
        // sprinter 6bc4a4040eb7 (phase B3): the meta-commands read the catalog
        // directly (`db.storage.catalog()`), outside every engine funnel — so
        // publish the REPL handle's session (and its branch) first, and `\d` /
        // `\dt` describe the branch the REPL is on (`\use`), not main.
        let _catalog_scope = db.embedded_catalog_scope();
        match self {
            MetaCommand::Quit => Ok(MetaCommandResult::Quit),

            MetaCommand::Help => {
                HelpManager::print_help_main();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::HelpCategory(category) => {
                HelpManager::print_help_category(&category);
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ListTables => {
                let catalog = db.storage.catalog();
                let tables = catalog.list_tables()?;

                if tables.is_empty() {
                    println!("{}", "No tables found.".dimmed());
                } else {
                    println!("\n{}", "Tables:".bold());
                    for table in tables {
                        println!("  {}", table.cyan());
                    }
                    println!();
                }

                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::DescribeTable(table_name) => {
                let catalog = db.storage.catalog();

                // Check if table exists
                if !catalog.table_exists(table_name)? {
                    return Err(Error::query_execution(format!("Table '{}' does not exist", table_name)));
                }

                let schema = catalog.get_table_schema(table_name)?;

                println!("\n{}: {}", "Table".bold(), table_name.cyan());
                println!("{}", "─".repeat(50));
                println!(
                    "{:<20} {:<15} {:<10} {}",
                    "Column".bold(),
                    "Type".bold(),
                    "Nullable".bold(),
                    "Primary Key".bold()
                );
                println!("{}", "─".repeat(50));

                for column in &schema.columns {
                    println!(
                        "{:<20} {:<15} {:<10} {}",
                        column.name.green(),
                        format!("{:?}", column.data_type).yellow(),
                        if column.nullable { "YES" } else { "NO" },
                        if column.primary_key { "YES" } else { "" }
                    );
                }
                println!();

                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ListTablesDetailed => {
                let catalog = db.storage.catalog();
                let tables = catalog.list_tables()?;

                if tables.is_empty() {
                    println!("{}", "No tables found.".dimmed());
                } else {
                    println!("\n{}", "Tables:".bold());
                    println!("{}", "─".repeat(60));
                    println!("{:<30} {}", "Name".bold(), "Columns".bold());
                    println!("{}", "─".repeat(60));

                    for table in tables {
                        let schema = catalog.get_table_schema(&table)?;
                        println!("{:<30} {}", table.cyan(), schema.columns.len());
                    }
                    println!();
                }

                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ToggleTiming => {
                let new_state = !show_timing;
                println!("Timing is {}", if new_state { "on".green() } else { "off".red() });
                Ok(MetaCommandResult::ToggleTiming(new_state))
            }

            MetaCommand::SetTiming(new_state) => {
                println!("Timing is {}", if *new_state { "on".green() } else { "off".red() });
                Ok(MetaCommandResult::ToggleTiming(*new_state))
            }

            MetaCommand::ShowLsn => {
                // The shell holds the state: it flips it and says which it is now.
                Ok(MetaCommandResult::ToggleLsn(true))
            }

            MetaCommand::ShowBranch => {
                // sprinter 6bc4a4040eb7 (B1): THIS REPL session's branch.
                let current = db.current_branch();
                let branch = (current != "main").then_some(current);
                if let Some(branch_name) = branch {
                    // Try to get the branch ID
                    if let Some(branch_manager) = db.storage.branch_manager() {
                        match branch_manager.get_branch_by_name(&branch_name) {
                            Ok(metadata) => {
                                println!(
                                    "{}",
                                    format!("Branch: {} (ID: {})", branch_name.cyan(), metadata.branch_id).bold()
                                );
                            }
                            Err(_) => {
                                println!("{}", format!("Branch: {} (ID: unknown)", branch_name.cyan()).bold());
                            }
                        }
                    } else {
                        println!("{}", format!("Branch: {}", branch_name.cyan()).bold());
                    }
                } else {
                    println!("{}", "Branch: main (ID: 0)".bold());
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ListSystemViews => {
                use crate::sql::phase3::SystemViewRegistry;

                let registry = SystemViewRegistry::new();
                let views = registry.list_views();

                if views.is_empty() {
                    println!("{}", "No system views found.".dimmed());
                } else {
                    println!("\n{}", "System Views:".bold());
                    println!("{}", "─".repeat(70));

                    for view in views {
                        if let Some(schema) = registry.get_schema(view) {
                            let description = match view {
                                "pg_database_branches" => "Lists all database branches with metadata",
                                "pg_mv_staleness" => "Shows staleness info for materialized views",
                                "pg_vector_index_stats" => "Vector index statistics (PQ compression)",
                                _ => "System view",
                            };
                            println!("  {} - {}", view.cyan(), description.dimmed());
                        }
                    }
                    println!();
                    println!("{}", "Use \\dS <view_name> to see schema details".dimmed());
                    println!("{}", "Example: \\dS pg_database_branches".dimmed());
                    println!();
                }

                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::DescribeSystemView(view_name) => {
                use crate::sql::phase3::SystemViewRegistry;

                let registry = SystemViewRegistry::new();

                let schema = registry.get_schema(&view_name).ok_or_else(|| {
                    Error::query_execution(format!(
                        "System view '{}' does not exist. Use \\dS to list available views.",
                        view_name
                    ))
                })?;

                println!("\n{}: {}", "System View".bold(), view_name.cyan());
                println!("{}", "─".repeat(70));
                println!(
                    "{:<25} {:<15} {:<10}",
                    "Column".bold(),
                    "Type".bold(),
                    "Nullable".bold()
                );
                println!("{}", "─".repeat(70));

                for column in &schema.columns {
                    println!(
                        "{:<25} {:<15} {:<10}",
                        column.name.green(),
                        format!("{:?}", column.data_type).yellow(),
                        if column.nullable { "YES" } else { "NO" }
                    );
                }

                println!();
                println!("{}", "Usage:".bold());
                println!("  SELECT * FROM {}();", view_name.cyan());
                println!();

                Ok(MetaCommandResult::Continue)
            }

            // v2.0 Feature commands
            MetaCommand::ListBranches => {
                print_query_table(
                    db,
                    "Database Branches:",
                    "SELECT * FROM pg_database_branches()",
                    "(no branches)",
                )?;
                println!("{}", "Switch branches with: \\use <branch_name>".dimmed());
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::BranchDiff { source, target, table } => {
                let mut arguments = vec![sql_literal(source), sql_literal(target)];
                if let Some(table) = table {
                    arguments.push(sql_literal(table));
                }
                let arguments = arguments.join(", ");
                print_query_table(
                    db,
                    &format!("Changes of {source} against {target}:"),
                    &format!(
                        "SELECT * FROM hdb_branch_diff_summary({}, {})",
                        sql_literal(source),
                        sql_literal(target)
                    ),
                    "(no changes)",
                )?;
                print_query_table(
                    db,
                    "Rows:",
                    &format!(
                        "SELECT table_name, row_key, change, conflict, base_row, source_row, target_row, note \
                         FROM hdb_branch_diff({arguments})"
                    ),
                    "(no changed rows)",
                )?;
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::BranchMerge {
                source,
                target,
                dry_run,
                strategy,
            } => {
                let mut options = Vec::new();
                if let Some(strategy) = strategy {
                    options.push(format!("strategy = {}", sql_literal(strategy)));
                }
                if *dry_run {
                    options.push("dry_run = true".to_string());
                }
                let sql = if options.is_empty() {
                    format!("MERGE BRANCH {source} INTO {target}")
                } else {
                    format!("MERGE BRANCH {source} INTO {target} WITH ({})", options.join(", "))
                };
                if *dry_run {
                    print_query_table(
                        db,
                        &format!("What merging {source} into {target} would do (nothing written):"),
                        &sql,
                        "(nothing to merge)",
                    )?;
                } else {
                    db.execute(&sql)?;
                    println!("Merged {} into {}", source.cyan(), target.cyan());
                    println!();
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::UseBranch(branch_name) => {
                // sprinter 6bc4a4040eb7 (B1): bind THIS REPL's session through
                // the one resolver. An unknown, dropped or merged branch is
                // refused here — the old check accepted any registered name,
                // a dropped one included, and the shell then switched the
                // engine-wide branch.
                if let Err(e) = db.switch_branch(branch_name) {
                    println!("{}: {}", "Error".red(), e);
                    println!("{}", "Create it first with: CREATE BRANCH <name> FROM main".dimmed());
                    println!();
                    println!("{}", "Existing branches:".bold());
                    if let Ok(branches) = db.storage.list_branches() {
                        for b in branches {
                            println!("  - {}", b.name.cyan());
                        }
                    }
                    return Ok(MetaCommandResult::Continue);
                }
                println!("Switching to branch: {}", branch_name.cyan());
                Ok(MetaCommandResult::SwitchBranch(branch_name.clone()))
            }

            MetaCommand::ListSnapshots => {
                // There is no `pg_snapshots` system view (the registry that
                // declared one was never reachable from SQL and is deleted);
                // read directly from the storage time-travel API.
                let snapshots = db.storage.snapshot_manager().list_snapshots().unwrap_or_default();
                println!("\n{}", "Time-Travel Snapshots:".bold());
                if snapshots.is_empty() {
                    println!("{}", "(no snapshots)".dimmed());
                } else {
                    let schema = Schema::new(vec![
                        Column::new("timestamp", DataType::Int8),
                        Column::new("transaction_id", DataType::Int8),
                        Column::new("scn", DataType::Int8),
                        Column::new("wall_clock", DataType::Text),
                        Column::new("active_txns", DataType::Int8),
                        Column::new("gc_eligible", DataType::Boolean),
                    ]);
                    let rows: Vec<crate::Tuple> = snapshots
                        .iter()
                        .map(|s| {
                            crate::Tuple::new(vec![
                                crate::Value::Int8(s.timestamp as i64),
                                crate::Value::Int8(s.transaction_id as i64),
                                crate::Value::Int8(s.scn as i64),
                                crate::Value::String(s.wall_clock_rfc3339()),
                                crate::Value::Int8(s.active_transactions as i64),
                                crate::Value::Boolean(s.gc_eligible),
                            ])
                        })
                        .collect();
                    println!("{}", formatter::format_results(&rows, &schema));
                }
                // Only the snapshots kept in memory are listed; say so when
                // there are older ones `AS OF` still reaches.
                if db.storage.snapshot_manager().has_snapshots_beyond_memory() {
                    println!(
                        "{}",
                        "Only the newest snapshots, the ones kept in memory, are listed; AS OF also reaches \
                         the older ones inside storage.version_retention."
                            .dimmed()
                    );
                }
                println!(
                    "{}",
                    "Time-travel: SELECT * FROM <t> AS OF TIMESTAMP '...' | AS OF TRANSACTION <tx>".dimmed()
                );
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ListMaterializedViews => {
                print_query_table(
                    db,
                    "Materialized Views:",
                    "SELECT * FROM pg_mv_staleness()",
                    "(no materialized views)",
                )?;
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::DescribeMaterializedView(view_name) => {
                // Quote the view name into a string literal for the SQL
                // query. Single quotes inside the name are doubled per
                // SQL-92 escaping rules; this keeps the meta-command
                // safe against `\dmv x' OR '1'='1`-style input.
                let escaped = view_name.replace('\'', "''");
                let sql = format!("SELECT * FROM pg_mv_staleness() WHERE view_name = '{escaped}'");
                print_query_table(
                    db,
                    &format!("Materialized View: {view_name}"),
                    &sql,
                    "(view not found or not refreshed)",
                )?;
                println!(
                    "{}",
                    format!("Refresh with: REFRESH MATERIALIZED VIEW {view_name};").dimmed()
                );
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ShowCompression => {
                // `pg_vector_index_stats()` is the phase3 system view
                // exposed through the embedded planner; the PG-wire-only
                // `pg_compression_stats` view isn't reachable here.
                print_query_table(
                    db,
                    "Compression / Vector-Index Statistics:",
                    "SELECT * FROM pg_vector_index_stats()",
                    "(no vector indexes — table compression is set per-table via ALTER TABLE)",
                )?;
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ShowCompressionTable(table_name) => {
                println!("\n{}: {}", "Compression Statistics".bold(), table_name.cyan());
                println!("{}", "─".repeat(70));
                println!("{}", "Set compression:".dimmed());
                println!(
                    "  {}",
                    format!("ALTER TABLE {} SET COMPRESSION zstd;", table_name).cyan()
                );
                println!();
                Ok(MetaCommandResult::Continue)
            }

            // v2.1 Feature commands
            MetaCommand::SetVariable(name, _) => {
                println!(
                    "{}",
                    format!("\\set: shell variables are not supported, so '{name}' was not stored.").yellow()
                );
                println!("{}", "Use the SQL statement for a session setting:".dimmed());
                println!("  {}", format!("SET {name} = ...;").cyan());
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ShowVariables => {
                println!(
                    "{}",
                    "\\set: shell variables are not supported. Session settings are shown with SQL:".yellow()
                );
                println!("  {}", "SHOW ALL;".cyan());
                println!("  {}", "SHOW statement_timeout;".cyan());
                Ok(MetaCommandResult::Continue)
            }

            // The shell applies these to its own settings before it gets here.
            MetaCommand::Expanded(_) | MetaCommand::Pset { .. } | MetaCommand::TuplesOnly(_) | MetaCommand::Aligned => {
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ConnInfo => {
                println!("{}", super::status::render_conninfo(db));
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::UserList => {
                print_query_table(
                    db,
                    "Roles:",
                    "SELECT rolname, rolsuper, rolcanlogin FROM pg_roles",
                    "(no roles)",
                )?;
                println!("{}", ROLE_NOTICE.dimmed());
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::UserAdd(name) => {
                db.execute(&format!("CREATE ROLE {}", quote_identifier(name)))?;
                println!("{}", format!("Role '{name}' created.").green());
                println!("{}", ROLE_NOTICE.yellow());
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::UserRemove(name) => {
                db.execute(&format!("DROP ROLE {}", quote_identifier(name)))?;
                println!("{}", format!("Role '{name}' dropped.").green());
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::Admin(words) => {
                run_admin_command(db, words)?;
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::Pipe(arg) => {
                let cur_pipe = config.is_some_and(|c| c.pipe_syntax);
                let col_lookup = |rel: &str| -> Option<Vec<String>> {
                    db.storage
                        .catalog()
                        .get_table_schema(rel)
                        .ok()
                        .map(|s| s.columns.iter().map(|c| c.name.clone()).collect())
                };
                let mut stdout = std::io::stdout();
                match super::dev_commands::execute_pipe_meta(arg.as_deref(), cur_pipe, Some(&col_lookup), &mut stdout)?
                {
                    super::dev_commands::DevCommandOutcome::SetPipeMode(next) => {
                        Ok(MetaCommandResult::SetPipeMode(next))
                    }
                    _ => Ok(MetaCommandResult::Continue),
                }
            }

            MetaCommand::Import { path, table } => {
                let mut stdout = std::io::stdout();
                super::dev_commands::execute_import(db, path, table.as_deref(), &mut stdout)?;
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::Export { source, path, format } => {
                let pipe_mode = config.is_some_and(|c| c.pipe_syntax);
                let col_lookup = |rel: &str| -> Option<Vec<String>> {
                    db.storage
                        .catalog()
                        .get_table_schema(rel)
                        .ok()
                        .map(|s| s.columns.iter().map(|c| c.name.clone()).collect())
                };
                let mut stdout = std::io::stdout();
                super::dev_commands::execute_export(
                    db,
                    source,
                    path,
                    format.as_deref(),
                    pipe_mode,
                    Some(&col_lookup),
                    &mut stdout,
                )?;
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::Diff { source, target, table } => {
                let mut stdout = std::io::stdout();
                super::dev_commands::execute_diff(db, source, target.as_deref(), table.as_deref(), &mut stdout)?;
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::Bench { iterations, query } => {
                let pipe_mode = config.is_some_and(|c| c.pipe_syntax);
                let col_lookup = |rel: &str| -> Option<Vec<String>> {
                    db.storage
                        .catalog()
                        .get_table_schema(rel)
                        .ok()
                        .map(|s| s.columns.iter().map(|c| c.name.clone()).collect())
                };
                let mut stdout = std::io::stdout();
                super::dev_commands::execute_bench(db, *iterations, query, pipe_mode, Some(&col_lookup), &mut stdout)?;
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::Watch { seconds, query } => {
                use std::io::IsTerminal;
                let pipe_mode = config.is_some_and(|c| c.pipe_syntax);
                let col_lookup = |rel: &str| -> Option<Vec<String>> {
                    db.storage
                        .catalog()
                        .get_table_schema(rel)
                        .ok()
                        .map(|s| s.columns.iter().map(|c| c.name.clone()).collect())
                };
                let display_settings = config
                    .map(super::display::DisplaySettings::from_config)
                    .unwrap_or_default();
                let interactive = std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
                let mut stdout = std::io::stdout();
                super::dev_commands::execute_watch(
                    db,
                    *seconds,
                    query,
                    pipe_mode,
                    Some(&col_lookup),
                    &display_settings,
                    interactive,
                    None,
                    &mut stdout,
                )?;
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ChangePassword(user) => {
                let Some(password) = read_new_password(user) else {
                    println!("{}", format!("\\password: nothing changed for '{user}'.").yellow());
                    return Ok(MetaCommandResult::Continue);
                };
                db.execute(&format!(
                    "ALTER ROLE {} WITH PASSWORD {}",
                    quote_identifier(user),
                    quote_literal(&password)
                ))?;
                println!("{}", format!("Password of '{user}' changed.").green());
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ShowConfig => {
                println!("{}", super::status::render_config(db, config));
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ConfigReload => {
                // Try to reload configuration from file
                match config {
                    Some(cfg) => match cfg.reload() {
                        Ok(new_config) => {
                            println!("{}", "Configuration reloaded successfully!".green());
                            println!();
                            println!("{}", "Updated settings:".bold());
                            println!(
                                "  Timing:         {}",
                                if new_config.show_timing {
                                    "enabled".green()
                                } else {
                                    "disabled".yellow()
                                }
                            );
                            println!("  Output format:  {:?}", new_config.output_format);
                            println!("  Show row count: {}", new_config.show_row_count);
                            println!("  Auto-commit:    {}", new_config.auto_commit);
                            println!("  Null display:   \"{}\"", new_config.null_display);
                            println!("  Max col width:  {}", new_config.max_column_width);
                            if let Some(path) = &new_config.config_path {
                                println!("  Config file:    {}", path.display());
                            }
                            println!();
                            Ok(MetaCommandResult::ConfigReloaded(new_config))
                        }
                        Err(e) => {
                            println!("{}", format!("Failed to reload configuration: {}", e).red());
                            if cfg.config_path.is_none() {
                                println!("{}", "No configuration file path set.".yellow());
                                println!(
                                    "{}",
                                    "Start REPL with: heliosdb-nano repl --config config.toml".dimmed()
                                );
                            }
                            Ok(MetaCommandResult::Continue)
                        }
                    },
                    None => {
                        println!("{}", "Configuration context not available.".yellow());
                        println!(
                            "{}",
                            "Restart REPL with: heliosdb-nano repl --config config.toml".dimmed()
                        );
                        Ok(MetaCommandResult::Continue)
                    }
                }
            }

            MetaCommand::ShowIndexes(table_name) => {
                // Walk the in-memory ART manager filtered to this
                // table — no embedded-path system view exposes per-table
                // index metadata.
                let art = db.storage.art_indexes();
                let all = art.list_indexes();
                let filtered: Vec<_> = all.into_iter().filter(|(_, t, _, _)| t == table_name).collect();
                println!("\n{}: {}", "Indexes on".bold(), table_name.cyan());
                if filtered.is_empty() {
                    println!(
                        "{}",
                        "(no user-defined indexes — the implicit PK index is not listed)".dimmed()
                    );
                } else {
                    let schema = Schema::new(vec![
                        Column::new("index_name", DataType::Text),
                        Column::new("type", DataType::Text),
                        Column::new("columns", DataType::Text),
                    ]);
                    let rows: Vec<crate::Tuple> = filtered
                        .into_iter()
                        .map(|(name, _table, idx_type, cols)| {
                            crate::Tuple::new(vec![
                                crate::Value::String(name),
                                crate::Value::String(format!("{:?}", idx_type)),
                                crate::Value::String(cols.join(", ")),
                            ])
                        })
                        .collect();
                    println!("{}", formatter::format_results(&rows, &schema));
                }
                println!(
                    "{}",
                    format!("Recommendations: SELECT * FROM recommend_indexes('{table_name}');").dimmed()
                );
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ShowStats => {
                println!("\n{}", "Database Statistics:".bold());
                println!("{}", "─".repeat(70));

                let catalog = db.storage.catalog();
                if let Ok(tables) = catalog.list_tables() {
                    println!("  Tables: {}", tables.len().to_string().cyan());
                }
                print_query_table(db, "Branches:", "SELECT * FROM pg_database_branches()", "(no branches)")?;
                print_query_table(
                    db,
                    "Materialized view staleness:",
                    "SELECT * FROM pg_mv_staleness()",
                    "(no materialized views)",
                )?;
                print_query_table(
                    db,
                    "Vector indexes:",
                    "SELECT * FROM pg_vector_index_stats()",
                    "(no vector indexes)",
                )?;
                println!();
                Ok(MetaCommandResult::Continue)
            }

            // v2.6 AI Feature commands
            MetaCommand::AiTemplates => {
                println!("\n{}", "AI Schema Templates:".bold());
                println!("{}", "═".repeat(70));

                let templates = vec![
                    ("ecommerce", "E-commerce store with products, orders, and customers"),
                    ("blog", "Blog with posts, comments, tags, and authors"),
                    ("saas", "Multi-tenant SaaS with users, organizations, subscriptions"),
                    ("analytics", "Event tracking and analytics schema"),
                    ("iot", "IoT device data with time-series measurements"),
                    ("social", "Social network with profiles, posts, follows, likes"),
                    ("inventory", "Inventory management with products, warehouses, stock"),
                    ("crm", "CRM with contacts, deals, activities, pipelines"),
                    (
                        "rag",
                        "RAG (Retrieval-Augmented Generation) schema with documents, chunks, embeddings",
                    ),
                    ("agents", "AI agent memory with sessions, messages, tools, context"),
                    ("vector-store", "Vector database schema with indexes and metadata"),
                    ("chatbot", "Chatbot with conversations, intents, responses"),
                ];

                println!("\n{}", "Available Templates:".bold());
                println!("{}", "─".repeat(70));
                for (name, desc) in templates {
                    println!("  {} - {}", name.cyan(), desc.dimmed());
                }
                println!();
                println!("{}", "Usage:".dimmed());
                println!("  {} - Show template DDL", "\\ai template <name>".cyan());
                println!(
                    "  {} - Apply template",
                    "SELECT * FROM apply_template('<name>');".cyan()
                );
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::AiTemplateDetails(name) => {
                println!("\n{}: {}", "Template".bold(), name.cyan());
                println!("{}", "═".repeat(70));

                let ddl = match name.as_str() {
                    "ecommerce" => {
                        r#"
-- E-commerce Schema Template
CREATE TABLE customers (
    id SERIAL PRIMARY KEY,
    email TEXT UNIQUE NOT NULL,
    name TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE products (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT,
    price DECIMAL(10,2) NOT NULL,
    inventory INT DEFAULT 0,
    embedding VECTOR(384)  -- For semantic search
);

CREATE TABLE orders (
    id SERIAL PRIMARY KEY,
    customer_id INT REFERENCES customers(id),
    status TEXT DEFAULT 'pending',
    total DECIMAL(10,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE order_items (
    id SERIAL PRIMARY KEY,
    order_id INT REFERENCES orders(id),
    product_id INT REFERENCES products(id),
    quantity INT NOT NULL,
    price DECIMAL(10,2) NOT NULL
);

CREATE INDEX idx_products_embedding ON products USING hnsw(embedding);
"#
                    }
                    "blog" => {
                        r#"
-- Blog Schema Template
CREATE TABLE authors (
    id SERIAL PRIMARY KEY,
    username TEXT UNIQUE NOT NULL,
    email TEXT UNIQUE NOT NULL,
    bio TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE posts (
    id SERIAL PRIMARY KEY,
    author_id INT REFERENCES authors(id),
    title TEXT NOT NULL,
    slug TEXT UNIQUE NOT NULL,
    content TEXT NOT NULL,
    embedding VECTOR(384),  -- For semantic search
    published_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE tags (
    id SERIAL PRIMARY KEY,
    name TEXT UNIQUE NOT NULL,
    slug TEXT UNIQUE NOT NULL
);

CREATE TABLE post_tags (
    post_id INT REFERENCES posts(id),
    tag_id INT REFERENCES tags(id),
    PRIMARY KEY (post_id, tag_id)
);

CREATE TABLE comments (
    id SERIAL PRIMARY KEY,
    post_id INT REFERENCES posts(id),
    author_name TEXT NOT NULL,
    content TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_posts_embedding ON posts USING hnsw(embedding);
"#
                    }
                    "rag" => {
                        r#"
-- RAG (Retrieval-Augmented Generation) Schema Template
CREATE TABLE documents (
    id SERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    content TEXT NOT NULL,
    metadata JSONB DEFAULT '{}',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE chunks (
    id SERIAL PRIMARY KEY,
    document_id INT REFERENCES documents(id),
    content TEXT NOT NULL,
    chunk_index INT NOT NULL,
    start_offset INT,
    end_offset INT,
    embedding VECTOR(1536) NOT NULL,
    metadata JSONB DEFAULT '{}'
);

CREATE TABLE conversations (
    id SERIAL PRIMARY KEY,
    session_id TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE messages (
    id SERIAL PRIMARY KEY,
    conversation_id INT REFERENCES conversations(id),
    role TEXT NOT NULL,
    content TEXT NOT NULL,
    sources JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_chunks_embedding ON chunks USING hnsw(embedding);
CREATE INDEX idx_chunks_document ON chunks(document_id);
CREATE INDEX idx_messages_conversation ON messages(conversation_id);
"#
                    }
                    "agents" => {
                        r#"
-- AI Agent Memory Schema Template
CREATE TABLE sessions (
    id TEXT PRIMARY KEY,
    metadata JSONB DEFAULT '{}',
    token_limit INT,
    summarization TEXT DEFAULT 'rolling',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE messages (
    id SERIAL PRIMARY KEY,
    session_id TEXT REFERENCES sessions(id),
    role TEXT NOT NULL,
    content TEXT NOT NULL,
    name TEXT,
    function_call JSONB,
    tool_calls JSONB,
    embedding VECTOR(1536),
    metadata JSONB DEFAULT '{}',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE summaries (
    id SERIAL PRIMARY KEY,
    session_id TEXT REFERENCES sessions(id),
    content TEXT NOT NULL,
    token_count INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE tools (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT,
    parameters JSONB NOT NULL,
    enabled BOOLEAN DEFAULT true
);

CREATE INDEX idx_messages_session ON messages(session_id);
CREATE INDEX idx_messages_embedding ON messages USING hnsw(embedding);
"#
                    }
                    "vector-store" => {
                        r#"
-- Vector Store Schema Template
CREATE TABLE vector_stores (
    id SERIAL PRIMARY KEY,
    name TEXT UNIQUE NOT NULL,
    dimensions INT NOT NULL,
    metric TEXT DEFAULT 'cosine',
    index_type TEXT DEFAULT 'hnsw',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE vectors (
    id TEXT PRIMARY KEY,
    store_id INT REFERENCES vector_stores(id),
    values VECTOR(1536) NOT NULL,
    metadata JSONB DEFAULT '{}',
    namespace TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE namespaces (
    id SERIAL PRIMARY KEY,
    store_id INT REFERENCES vector_stores(id),
    name TEXT NOT NULL,
    description TEXT,
    UNIQUE(store_id, name)
);

CREATE INDEX idx_vectors_store ON vectors(store_id);
CREATE INDEX idx_vectors_namespace ON vectors(namespace);
CREATE INDEX idx_vectors_values ON vectors USING hnsw(values);
"#
                    }
                    _ => {
                        println!("{}", format!("Template '{}' not found.", name).yellow());
                        println!("{}", "Use \\ai templates to list available templates.".dimmed());
                        return Ok(MetaCommandResult::Continue);
                    }
                };

                println!("{}", ddl.green());
                println!();
                println!("{}", "To apply this template:".dimmed());
                println!("  Copy the DDL above and execute, or use:");
                println!("  {}", format!("SELECT * FROM apply_template('{}');", name).cyan());
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::AiInferSchema(format) => {
                println!("\n{}", "Schema Inference:".bold());
                println!("{}", "─".repeat(60));
                println!("Format: {}", format.cyan());
                println!();

                // For REPL, we provide sample inference with placeholder data
                // In practice, users would provide data via SQL or API
                println!("{}", "Inferring schema from sample data...".dimmed());

                // Create sample data for demonstration
                let sample_data = vec![vec![
                    crate::Value::String("example".to_string()),
                    crate::Value::Int4(42),
                    crate::Value::Boolean(true),
                ]];

                match db.batch_infer_schema(sample_data) {
                    Ok(schema) => {
                        println!("\n{}", "Inferred Schema:".green().bold());
                        println!("{}", "─".repeat(50));
                        println!("{:<20} {:<15} {}", "Column".bold(), "Type".bold(), "Nullable".bold());
                        println!("{}", "─".repeat(50));
                        for col in &schema.columns {
                            println!(
                                "{:<20} {:<15} {}",
                                col.name.cyan(),
                                format!("{:?}", col.data_type).yellow(),
                                if col.nullable { "YES" } else { "NO" }
                            );
                        }
                        println!();
                        println!("{}", "To use with your data:".dimmed());
                        println!("  1. Load data into a table");
                        println!("  2. Use {} to optimize", "\\ai optimize <table>".cyan());
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::AiGenerateSchema(description) => {
                println!("\n{}", "AI Schema Generation:".bold());
                println!("{}", "─".repeat(60));
                println!("Description: {}", description.cyan());
                println!();

                // Use the generate_schema API
                match db.generate_schema(&description) {
                    Ok(ddl) => {
                        println!("{}", "Generated Schema:".green().bold());
                        println!();
                        println!("{}", ddl.green());
                        println!();
                        println!("{}", "To apply this schema:".dimmed());
                        println!("  Copy the DDL above and execute it, or save to a file.");
                    }
                    Err(e) => {
                        // If generation fails (e.g., no LLM configured), show templates instead
                        println!(
                            "{}: {}",
                            "Note".yellow(),
                            "Schema generation requires LLM configuration"
                        );
                        println!("  {}", format!("{}", e).dimmed());
                        println!();
                        println!("{}", "Try using a template instead:".dimmed());
                        println!("  {} - List available templates", "\\ai templates".cyan());
                        println!("  {} - Show template DDL", "\\ai template <name>".cyan());
                        println!();

                        // Suggest matching template based on description
                        let desc_lower = description.to_lowercase();
                        let suggested = if desc_lower.contains("ecommerce")
                            || desc_lower.contains("shop")
                            || desc_lower.contains("store")
                        {
                            "ecommerce"
                        } else if desc_lower.contains("blog")
                            || desc_lower.contains("post")
                            || desc_lower.contains("article")
                        {
                            "blog"
                        } else if desc_lower.contains("rag")
                            || desc_lower.contains("document")
                            || desc_lower.contains("search")
                        {
                            "rag"
                        } else if desc_lower.contains("agent")
                            || desc_lower.contains("chat")
                            || desc_lower.contains("session")
                        {
                            "agents"
                        } else if desc_lower.contains("vector") || desc_lower.contains("embedding") {
                            "vector-store"
                        } else if desc_lower.contains("saas")
                            || desc_lower.contains("tenant")
                            || desc_lower.contains("subscription")
                        {
                            "saas"
                        } else {
                            "ecommerce"
                        };
                        println!("{}: {}", "Suggested template".green(), suggested.cyan());
                        println!("  {}", format!("\\ai template {}", suggested).cyan());
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::AiOptimize(table_name) => {
                println!("\n{}: {}", "AI Optimization Analysis".bold(), table_name.cyan());
                println!("{}", "═".repeat(60));

                // Check if table exists
                let catalog = db.storage.catalog();
                match catalog.get_table_schema(&table_name) {
                    Ok(schema) => {
                        println!("\n{}", "Current Schema:".bold());
                        println!("{}", "─".repeat(50));
                        for col in &schema.columns {
                            println!(
                                "  {} {} {}",
                                col.name.cyan(),
                                format!("{:?}", col.data_type).yellow(),
                                if col.primary_key { "(PK)".green() } else { "".into() }
                            );
                        }

                        println!("\n{}", "Optimization Recommendations:".bold());
                        println!("{}", "─".repeat(50));

                        // Check for missing indexes on common patterns
                        let mut recommendations = Vec::new();

                        for col in &schema.columns {
                            let col_lower = col.name.to_lowercase();

                            // Suggest indexes for common patterns
                            if col_lower.contains("id") && !col.primary_key {
                                recommendations.push(format!("Consider index on '{}' (foreign key pattern)", col.name));
                            }
                            if col_lower.contains("email") || col_lower.contains("username") {
                                recommendations.push(format!("Consider unique index on '{}' (lookup field)", col.name));
                            }
                            if col_lower.contains("created")
                                || col_lower.contains("updated")
                                || col_lower.contains("date")
                            {
                                recommendations.push(format!("Consider index on '{}' (time-based queries)", col.name));
                            }
                            if col_lower.contains("status")
                                || col_lower.contains("type")
                                || col_lower.contains("category")
                            {
                                recommendations.push(format!("Consider index on '{}' (filter field)", col.name));
                            }
                            // Vector column recommendations
                            if format!("{:?}", col.data_type).contains("Vector") {
                                recommendations.push(format!(
                                    "Add HNSW index on '{}' for vector search:\n    CREATE INDEX idx_{}_vec ON {} USING hnsw({});",
                                    col.name, col.name, table_name, col.name
                                ));
                            }
                        }

                        if recommendations.is_empty() {
                            println!("  {}", "No immediate optimizations identified.".green());
                            println!("  {}", "Table schema looks well-designed.".dimmed());
                        } else {
                            for (i, rec) in recommendations.iter().enumerate() {
                                println!("  {}. {}", (i + 1).to_string().cyan(), rec);
                            }
                        }

                        // General tips
                        println!("\n{}", "General Tips:".bold());
                        println!("  • Use {} to analyze query patterns", "EXPLAIN ANALYZE".cyan());
                        println!(
                            "  • Enable compression for large tables: {}",
                            format!("ALTER TABLE {} SET COMPRESSION zstd;", table_name).cyan()
                        );
                        println!("  • Consider materialized views for complex aggregations");
                        println!();
                    }
                    Err(e) => {
                        println!("{}: Table '{}' not found", "Error".red(), table_name);
                        println!("  {}", format!("{}", e).dimmed());
                        println!();
                        println!("{}", "Available tables:".dimmed());
                        if let Ok(tables) = catalog.list_tables() {
                            for t in tables.iter().take(10) {
                                println!("  {}", t.cyan());
                            }
                        }
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::AiModels => {
                println!("\n{}", "Available AI Models:".bold());
                println!("{}", "─".repeat(60));

                match db.list_chat_models() {
                    Ok(models) => {
                        if models.is_empty() {
                            println!("{}", "No AI models configured.".dimmed());
                            println!();
                            println!("{}", "To configure AI models, add to config.toml:".dimmed());
                            println!("  [ai]");
                            println!("  provider = \"openai\"");
                            println!("  api_key = \"sk-...\"");
                        } else {
                            println!("{:<30} {}", "Model".bold(), "Info".bold());
                            println!("{}", "─".repeat(60));
                            for model in models {
                                let name = model.get("name").and_then(|v| v.as_str()).unwrap_or("unknown");
                                let provider = model.get("provider").and_then(|v| v.as_str()).unwrap_or("");
                                println!("{:<30} {}", name.cyan(), provider.dimmed());
                            }
                        }
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::AiEmbed(text) => {
                println!("\n{}", "Generating Embedding:".bold());
                println!("{}", "─".repeat(60));
                println!("{}: \"{}\"", "Text".dimmed(), text);
                println!();

                match db.create_embeddings(vec![text.clone()]) {
                    Ok(embeddings) => {
                        if let Some(embedding) = embeddings.first() {
                            println!("{}: {} dimensions", "Embedding".green(), embedding.len());
                            println!();
                            println!("{}", "First 10 values:".dimmed());
                            let preview: Vec<String> = embedding.iter().take(10).map(|v| format!("{:.4}", v)).collect();
                            println!("  [{}...]", preview.join(", "));
                            println!();
                            println!("{}", "Use in SQL:".dimmed());
                            println!(
                                "  INSERT INTO docs (text, embedding) VALUES ('{}', '[{}]');",
                                text.chars().take(20).collect::<String>(),
                                embedding
                                    .iter()
                                    .map(|v| format!("{:.6}", v))
                                    .collect::<Vec<_>>()
                                    .join(",")
                            );
                        }
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                        println!();
                        println!("{}", "Note: Embedding generation requires AI configuration.".dimmed());
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::AiCompareSchema { schema1, schema2 } => {
                println!("\n{}", "Schema Comparison:".bold());
                println!("{}", "─".repeat(60));
                println!("Schema 1: {}", schema1.cyan());
                println!("Schema 2: {}", schema2.cyan());
                println!();

                let catalog = db.storage.catalog();

                // Get both schemas
                let s1 = catalog.get_table_schema(&schema1);
                let s2 = catalog.get_table_schema(&schema2);

                match (s1, s2) {
                    (Ok(schema1_obj), Ok(schema2_obj)) => {
                        match db.compare_schemas(&schema1_obj, &schema2_obj) {
                            Ok(diff) => {
                                println!(
                                    "{}",
                                    serde_json::to_string_pretty(&diff).unwrap_or_else(|_| format!("{:?}", diff))
                                );
                            }
                            Err(e) => {
                                // Manual comparison if API fails
                                println!("{}", "Comparison:".bold());
                                println!();

                                let cols1: std::collections::HashSet<_> =
                                    schema1_obj.columns.iter().map(|c| &c.name).collect();
                                let cols2: std::collections::HashSet<_> =
                                    schema2_obj.columns.iter().map(|c| &c.name).collect();

                                let only_in_1: Vec<_> = cols1.difference(&cols2).collect();
                                let only_in_2: Vec<_> = cols2.difference(&cols1).collect();
                                let common: Vec<_> = cols1.intersection(&cols2).collect();

                                if !only_in_1.is_empty() {
                                    println!("{} (only in {}):", "Removed".red(), schema1);
                                    for col in only_in_1 {
                                        println!("  - {}", col);
                                    }
                                }
                                if !only_in_2.is_empty() {
                                    println!("{} (only in {}):", "Added".green(), schema2);
                                    for col in only_in_2 {
                                        println!("  + {}", col);
                                    }
                                }
                                println!("{}: {} columns", "Common".dimmed(), common.len());
                                println!();
                                println!("{}: {}", "Note".dimmed(), e);
                            }
                        }
                    }
                    (Err(e1), _) => {
                        println!("{}: Schema '{}' not found - {}", "Error".red(), schema1, e1);
                    }
                    (_, Err(e2)) => {
                        println!("{}: Schema '{}' not found - {}", "Error".red(), schema2, e2);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            // Agent Session Commands
            MetaCommand::ListSessions => {
                println!("\n{}", "Agent Sessions:".bold());
                println!("{}", "─".repeat(70));

                match db.list_agent_sessions() {
                    Ok(sessions) => {
                        if sessions.is_empty() {
                            println!("{}", "No sessions found.".dimmed());
                        } else {
                            println!("{:<36} {:<20} {}", "ID".bold(), "Name".bold(), "Created".bold());
                            println!("{}", "─".repeat(70));
                            for session in sessions {
                                println!(
                                    "{:<36} {:<20} {}",
                                    session.id.cyan(),
                                    session.name,
                                    session.created_at.dimmed()
                                );
                            }
                        }
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::SessionNew(name) => {
                match db.create_agent_session(&name) {
                    Ok(session) => {
                        println!("{}: {}", "Session created".green(), session.id.cyan());
                        println!("  Name: {}", name);
                        println!("\n{}", "Start chatting:".dimmed());
                        println!("  {}", format!("\\chat {}", session.id).cyan());
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::SessionDetails(id) => {
                match db.get_agent_session(&id) {
                    Ok(session) => {
                        println!("\n{}: {}", "Session".bold(), id.cyan());
                        println!("{}", "─".repeat(50));
                        println!(
                            "  Name: {}",
                            if session.name.is_empty() {
                                "(unnamed)"
                            } else {
                                &session.name
                            }
                        );
                        println!("  Created: {}", session.created_at);

                        // Show message count
                        match db.get_agent_messages(&id) {
                            Ok(messages) => {
                                println!("  Messages: {}", messages.len());
                            }
                            Err(_) => {
                                println!("  Messages: unknown");
                            }
                        }
                        println!();
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::SessionDelete(id) => {
                match db.delete_agent_session(&id) {
                    Ok(()) => {
                        println!("{}: {}", "Session deleted".green(), id.cyan());
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ChatSession(id) => {
                println!("\n{}: {}", "Chat Session".bold(), id.cyan());
                println!("{}", "─".repeat(50));
                println!("{}", "Interactive chat mode".yellow());
                println!("{}", "Type messages to chat. Use Ctrl-C to exit.".dimmed());
                println!();

                // Show existing messages
                match db.get_agent_messages(&id) {
                    Ok(messages) => {
                        if !messages.is_empty() {
                            println!("{}", "Previous messages:".dimmed());
                            for msg in messages.iter().rev().take(5).rev() {
                                let role = &msg.role;
                                let content = &msg.content;
                                match role.as_str() {
                                    "user" => println!("  {}: {}", "You".green(), content),
                                    "assistant" => println!("  {}: {}", "AI".blue(), content),
                                    _ => println!("  {}: {}", role, content),
                                }
                            }
                            println!();
                        }
                    }
                    Err(_) => {}
                }

                println!("{}", "Note: Full interactive chat requires async runtime.".dimmed());
                println!("{}", "Use SQL or REST API for full chat functionality.".dimmed());
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::SessionClear(id) => {
                match db.clear_agent_messages(&id) {
                    Ok(()) => {
                        println!("{}: {}", "Session cleared".green(), id.cyan());
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::SessionFork { id, name } => {
                println!("\n{}: {} -> {}", "Forking Session".bold(), id.cyan(), name.green());
                println!("{}", "─".repeat(50));

                match db.fork_agent_session(&id, &name) {
                    Ok(new_session) => {
                        println!("{}: {}", "New session created".green(), new_session.id.cyan());
                        println!("  Name: {}", name);
                        println!("  Forked from: {}", id);
                        println!();
                        println!("{}", "Start chatting:".dimmed());
                        println!("  {}", format!("\\chat {}", new_session.id).cyan());
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::SessionContext(id) => {
                println!("\n{}: {}", "Session Context".bold(), id.cyan());
                println!("{}", "─".repeat(50));

                match db.get_agent_context(&id) {
                    Ok(context) => {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&context).unwrap_or_else(|_| format!("{:?}", context))
                        );
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::SessionMemory { id, query } => {
                println!("\n{}: {}", "Session Memory Search".bold(), id.cyan());
                println!("{}: {}", "Query".dimmed(), query);
                println!("{}", "─".repeat(50));

                match db.search_agent_memory(&id, &query) {
                    Ok(results) => {
                        if results.is_empty() {
                            println!("{}", "No matching messages found.".dimmed());
                        } else {
                            println!("{:<8} {:<15} {}", "Score".bold(), "Role".bold(), "Content".bold());
                            println!("{}", "─".repeat(70));
                            for (msg, score) in results.iter().take(10) {
                                let preview: String = msg.content.chars().take(50).collect();
                                println!("{:<8.4} {:<15} {}", score, msg.role.cyan(), preview.dimmed());
                            }
                        }
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::SessionSummarize(id) => {
                println!("\n{}: {}", "Session Summary".bold(), id.cyan());
                println!("{}", "─".repeat(50));

                match db.summarize_agent_memory(&id) {
                    Ok(summary) => {
                        println!("{}", summary);
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            // Vector Management Commands
            MetaCommand::ListVectors => {
                println!("\n{}", "Vector Stores:".bold());
                println!("{}", "─".repeat(70));

                match db.list_vector_stores() {
                    Ok(stores) => {
                        if stores.is_empty() {
                            println!("{}", "No vector stores found.".dimmed());
                            println!();
                            println!("{}", "Create one:".dimmed());
                            println!("  {}", "\\vector create mystore 384 cosine".cyan());
                        } else {
                            println!(
                                "{:<20} {:<12} {:<15} {}",
                                "Name".bold(),
                                "Dimensions".bold(),
                                "Metric".bold(),
                                "Vectors".bold()
                            );
                            println!("{}", "─".repeat(70));
                            for store in stores {
                                println!(
                                    "{:<20} {:<12} {:<15} {}",
                                    store.name.cyan(),
                                    store.dimensions,
                                    store.metric,
                                    store.vector_count
                                );
                            }
                        }
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::VectorDetails(name) => {
                match db.get_vector_store(&name) {
                    Ok(store) => {
                        println!("\n{}: {}", "Vector Store".bold(), name.cyan());
                        println!("{}", "─".repeat(50));
                        println!("  Dimensions: {}", store.dimensions);
                        println!("  Metric: {}", store.metric);
                        println!("  Vectors: {}", store.vector_count);
                        println!("  Index Type: {}", store.index_type);
                        println!();
                        println!("{}", "Operations:".dimmed());
                        println!("  {} - Show statistics", format!("\\vector stats {}", name).cyan());
                        println!("  {} - Delete store", format!("\\vector delete {}", name).cyan());
                        println!();
                    }
                    Err(e) => {
                        println!("{}: Vector store '{}' not found", "Error".red(), name);
                        println!("{}", format!("  {}", e).dimmed());
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::VectorCreate {
                name,
                dimensions,
                metric,
            } => {
                let metric_str = metric.as_deref().unwrap_or("cosine");
                println!(
                    "Creating vector store: {} ({} dims, {} metric)",
                    name.cyan(),
                    dimensions,
                    metric_str
                );

                match db.create_vector_store(&name, *dimensions) {
                    Ok(store) => {
                        println!("{}: Vector store '{}' created", "Success".green(), name.cyan());
                        println!("  Dimensions: {}", store.dimensions);
                        println!();
                        println!("{}", "Next steps:".dimmed());
                        println!("  {} - Insert vectors via SQL", "INSERT INTO...".cyan());
                        println!("  {} - View store", format!("\\vector {}", name).cyan());
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::VectorDelete(name) => {
                match db.delete_vector_store(&name) {
                    Ok(()) => {
                        println!("{}: Vector store '{}' deleted", "Success".green(), name.cyan());
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::VectorStats(name) => {
                println!("\n{}: {}", "Vector Store Statistics".bold(), name.cyan());
                println!("{}", "─".repeat(50));

                match db.get_vector_store(&name) {
                    Ok(store) => {
                        println!("  Dimensions: {}", store.dimensions);
                        println!("  Total Vectors: {}", store.vector_count);
                        println!("  Index Type: {}", store.index_type);
                        println!("  Metric: {}", store.metric);
                        println!();
                        println!("{}", "Index Configuration:".bold());
                        println!("  HNSW M: 16");
                        println!("  HNSW ef_construction: 200");
                        println!();
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            // Document Management Commands
            MetaCommand::ListCollections => {
                println!("\n{}", "Document Collections:".bold());
                println!("{}", "─".repeat(60));

                match db.list_collections() {
                    Ok(collections) => {
                        if collections.is_empty() {
                            println!("{}", "No collections found.".dimmed());
                            println!();
                            println!("{}", "Create one:".dimmed());
                            println!(
                                "  {}",
                                "SQL: CREATE TABLE docs (id TEXT, content TEXT, embedding VECTOR(384));".cyan()
                            );
                        } else {
                            println!("{:<30} {}", "Name".bold(), "Documents".bold());
                            println!("{}", "─".repeat(60));
                            for name in collections {
                                // Try to get document count
                                let count = db.list_documents(&name).map(|docs| docs.len()).unwrap_or(0);
                                println!("{:<30} {}", name.cyan(), count);
                            }
                        }
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::CollectionDetails(name) => {
                println!("\n{}: {}", "Collection".bold(), name.cyan());
                println!("{}", "─".repeat(50));

                match db.list_documents(&name) {
                    Ok(docs) => {
                        println!("  Documents: {}", docs.len());
                        println!();
                        println!("{}", "Operations:".dimmed());
                        println!("  {} - List documents", format!("\\docs {}", name).cyan());
                        println!("  {} - Search collection", "\\search-docs <query>".cyan());
                    }
                    Err(e) => {
                        println!("{}: Collection '{}' not found", "Error".red(), name);
                        println!("{}", format!("  {}", e).dimmed());
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ListDocumentsInCollection(collection) => {
                println!("\n{}: {}", "Documents in".bold(), collection.cyan());
                println!("{}", "─".repeat(70));

                match db.list_documents(&collection) {
                    Ok(docs) => {
                        if docs.is_empty() {
                            println!("{}", "No documents found.".dimmed());
                        } else {
                            println!("{:<36} {:<15} {}", "ID".bold(), "Size".bold(), "Preview".bold());
                            println!("{}", "─".repeat(70));
                            for doc in docs.iter().take(20) {
                                let id = &doc.id;
                                let size = doc.size;
                                let preview: String = doc.content.chars().take(30).collect();
                                println!(
                                    "{:<36} {:<15} {}",
                                    id.cyan(),
                                    format!("{} bytes", size),
                                    preview.dimmed()
                                );
                            }
                            if docs.len() > 20 {
                                println!("{}", format!("... and {} more", docs.len() - 20).dimmed());
                            }
                        }
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::DocumentDetails { collection, id } => {
                println!("\n{}: {}", "Document".bold(), id.cyan());
                println!("{}", "─".repeat(60));

                match db.get_document(&collection, &id) {
                    Ok(doc) => {
                        println!("  Collection: {}", collection);
                        println!("  ID: {}", id.cyan());
                        println!("  Created: {}", doc.created_at);
                        println!("  Updated: {}", doc.updated_at);
                        println!();
                        println!("{}", "Content Preview:".bold());
                        let preview: String = doc.content.chars().take(500).collect();
                        println!("{}", preview.dimmed());
                        if doc.content.len() > 500 {
                            println!("{}", format!("... ({} more chars)", doc.content.len() - 500).dimmed());
                        }
                        println!();
                        if let Some(metadata) = &doc.metadata {
                            println!("{}", "Metadata:".bold());
                            println!("  {}", metadata);
                        }
                        if !doc.chunks.is_empty() {
                            println!();
                            println!("{}: {}", "Chunks".bold(), doc.chunks.len());
                        }
                    }
                    Err(e) => {
                        println!("{}: Document '{}' not found in '{}'", "Error".red(), id, collection);
                        println!("{}", format!("  {}", e).dimmed());
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::SearchDocuments(query) => {
                println!("\n{}: \"{}\"", "Searching".bold(), query.cyan());
                println!("{}", "─".repeat(60));

                // Search across all collections
                match db.list_collections() {
                    Ok(collections) => {
                        let mut total_results = 0;
                        for collection in collections {
                            match db.search_documents(&collection, &query) {
                                Ok(results) => {
                                    if !results.is_empty() {
                                        println!("\n{}: {}", "Collection".bold(), collection.cyan());
                                        for doc in results.iter().take(5) {
                                            let id = &doc.id;
                                            let preview: String = doc.content.chars().take(100).collect();
                                            println!("  {} - {}", id.cyan(), preview.dimmed());
                                            total_results += 1;
                                        }
                                        if results.len() > 5 {
                                            println!("  {}", format!("... and {} more", results.len() - 5).dimmed());
                                        }
                                    }
                                }
                                Err(_) => {}
                            }
                        }
                        if total_results == 0 {
                            println!("{}", "No results found.".dimmed());
                        }
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::DocumentChunks { collection, id } => {
                println!("\n{}: {}/{}", "Document Chunks".bold(), collection.cyan(), id.cyan());
                println!("{}", "─".repeat(60));

                match db.get_document_chunks(&collection, &id) {
                    Ok(chunks) => {
                        if chunks.is_empty() {
                            println!("{}", "No chunks found.".dimmed());
                        } else {
                            println!("{:<8} {:<60}", "Score".bold(), "Content Preview".bold());
                            println!("{}", "─".repeat(70));
                            for (i, (content, score)) in chunks.iter().enumerate() {
                                let preview: String = content.chars().take(55).collect();
                                println!("{:<8.4} {:<60}", score, format!("{}...", preview).dimmed());
                                if i >= 19 {
                                    println!("{}", format!("... and {} more chunks", chunks.len() - 20).dimmed());
                                    break;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::DocumentRechunk {
                collection,
                id,
                chunk_size,
            } => {
                println!(
                    "\n{}: {}/{}",
                    "Re-chunking Document".bold(),
                    collection.cyan(),
                    id.cyan()
                );
                println!("{}: {} characters", "Chunk size".dimmed(), chunk_size);
                println!("{}", "─".repeat(60));

                match db.rechunk_document(&collection, &id, *chunk_size) {
                    Ok(new_chunks) => {
                        println!("{}: {} chunks created", "Success".green(), new_chunks.len());
                        println!();
                        println!("{}", "Preview of first 3 chunks:".dimmed());
                        for (i, chunk) in new_chunks.iter().take(3).enumerate() {
                            let preview: String = chunk.chars().take(80).collect();
                            println!("  {}: {}...", i + 1, preview.dimmed());
                        }
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::RagSearch { collection, query, k } => {
                println!("\n{}: {}", "RAG Search".bold(), collection.cyan());
                println!("{}: \"{}\" (k={})", "Query".dimmed(), query, k);
                println!("{}", "─".repeat(70));

                match db.rag_search(&collection, &query, *k) {
                    Ok(results) => {
                        if results.is_empty() {
                            println!("{}", "No results found.".dimmed());
                        } else {
                            println!("{:<8} {:<25} {}", "Score".bold(), "Document".bold(), "Context".bold());
                            println!("{}", "─".repeat(70));
                            for (doc, score, context) in results.iter().take(*k) {
                                let context_preview: String = context.chars().take(35).collect();
                                println!("{:<8.4} {:<25} {}", score, doc.id.cyan(), context_preview.dimmed());
                            }
                        }
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            // Performance & Utility Commands
            MetaCommand::ExplainQueryWithOptions { query, options } => {
                // Use real ExplainPlanner with full options support
                Self::execute_explain_with_options(db, query, options)?;
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ProfileQuery(query) => {
                println!("\n{}", "Query Profile:".bold());
                println!("{}", "─".repeat(70));
                println!("{}: {}", "Query".dimmed(), query.cyan());
                println!();

                // Time the query execution
                let start = std::time::Instant::now();
                match db.query(&query, &[]) {
                    Ok(results) => {
                        let elapsed = start.elapsed();
                        let row_count = results.len();

                        println!("{}", "Execution Metrics:".bold());
                        println!("  Rows returned: {}", row_count.to_string().cyan());
                        println!(
                            "  Total time: {}",
                            format!("{:.3}ms", elapsed.as_secs_f64() * 1000.0).green()
                        );
                        println!(
                            "  Time per row: {}",
                            if row_count > 0 {
                                format!("{:.3}µs", (elapsed.as_secs_f64() * 1_000_000.0) / row_count as f64)
                            } else {
                                "N/A".to_string()
                            }
                            .dimmed()
                        );
                        println!();

                        // Memory estimate (rough)
                        let mem_estimate = row_count * 100; // Rough estimate bytes per row
                        println!("{}", "Resource Usage:".bold());
                        println!("  Memory (est.): {} bytes", mem_estimate);
                        println!();

                        // Show sample results
                        if !results.is_empty() {
                            println!("{}", "Sample Results (first 3 rows):".bold());
                            for (i, row) in results.iter().take(3).enumerate() {
                                let row_str: String = row
                                    .values
                                    .iter()
                                    .take(5)
                                    .map(|v| format!("{:?}", v))
                                    .collect::<Vec<_>>()
                                    .join(", ");
                                println!("  [{}] {}", i + 1, row_str.dimmed());
                            }
                            if results.len() > 3 {
                                println!("  {}", format!("... and {} more rows", results.len() - 3).dimmed());
                            }
                        }
                    }
                    Err(e) => {
                        let elapsed = start.elapsed();
                        println!(
                            "{}: Query failed after {:.3}ms",
                            "Error".red(),
                            elapsed.as_secs_f64() * 1000.0
                        );
                        println!("  {}", format!("{}", e).dimmed());
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::Telemetry => {
                println!("{}", super::status::render_telemetry(db));
                Ok(MetaCommandResult::Continue)
            }

            // HDB-005: ONE dump implementation. This arm used to hand-roll a
            // second one that wrote unquoted identifiers, printed the COLUMN
            // TYPE with `{:?}` (`Varchar(Some(50))`) and emitted
            // `-- Row data would go here` in place of every row — a file that
            // could not be restored and did not even contain the data. It now
            // calls the library exporter, so the REPL and `dump_sql` can never
            // drift again. User-facing messages are unchanged in shape.
            MetaCommand::Dump(output_path) => {
                let output_file = output_path
                    .as_ref()
                    .cloned()
                    .unwrap_or_else(|| std::path::PathBuf::from("dump.sql"));

                println!("\n{}", "Database Dump:".bold());
                println!("{}", "─".repeat(70));
                println!("Output: {}", output_file.display().to_string().cyan());
                println!();

                match db.dump_sql(&output_file) {
                    Ok(metadata) => {
                        if metadata.table_count == 0 {
                            println!("{}", "No tables to dump.".yellow());
                        }
                        println!("{}: Dump completed successfully", "Success".green());
                        println!("  Tables: {}", metadata.table_count.to_string().cyan());
                        println!("  Rows: {}", metadata.total_rows.to_string().cyan());
                        println!("  Bytes: {}", metadata.uncompressed_size.to_string().cyan());
                        println!("  Output file: {}", output_file.display().to_string().green());
                        println!();
                        println!(
                            "{}",
                            "Restore into an EMPTY database with EmbeddedDatabase::execute_sql_script.".dimmed()
                        );
                        println!();
                        Ok(MetaCommandResult::Continue)
                    }
                    Err(e) => {
                        println!("{}: Failed to write dump file", "Error".red());
                        println!("  {}", format!("{}", e).dimmed());
                        println!();
                        Err(e)
                    }
                }
            }

            // v3.2 Multi-Tenancy Commands
            MetaCommand::TenantList => {
                println!("\n{}", "Tenants:".bold());
                println!("{}", "─".repeat(90));
                println!(
                    "{:<38} {:<20} {:<15} {}",
                    "ID".bold(),
                    "Name".bold(),
                    "Isolation".bold(),
                    "Plan".bold()
                );
                println!("{}", "─".repeat(90));

                let tenants = db.tenant_manager.list_tenants();
                if tenants.is_empty() {
                    println!("{}", "No tenants found.".dimmed());
                    println!();
                    println!("{}", "Create a tenant:".dimmed());
                    println!("  {}", "\\tenant create <name> [plan] [isolation]".cyan());
                    println!("  {}", "Plans: free, starter, pro, enterprise, unlimited".dimmed());
                    println!("  {}", "Isolation: shared (default), schema, database".dimmed());
                } else {
                    for tenant in tenants {
                        let isolation_str = match tenant.isolation_mode {
                            crate::tenant::IsolationMode::SharedSchema => "SharedSchema",
                            crate::tenant::IsolationMode::DatabasePerTenant => "DBPerTenant",
                            crate::tenant::IsolationMode::SchemaPerTenant => "SchemaPerTenant",
                        };
                        // Determine plan from limits
                        let plan = Self::limits_to_plan(&tenant.limits);
                        println!(
                            "{:<38} {:<20} {:<15} {}",
                            tenant.id.to_string().cyan(),
                            tenant.name,
                            isolation_str.yellow(),
                            plan.green()
                        );
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantCreate { name, plan, isolation } => {
                println!("\n{}", "Creating Tenant:".bold());
                println!("{}", "─".repeat(60));

                let plan_name = plan.as_deref().unwrap_or("free");

                // Parse isolation mode
                let (isolation_mode, isolation_desc) = match isolation.as_deref().unwrap_or("shared") {
                    "shared" | "rls" => (crate::tenant::IsolationMode::SharedSchema, "SharedSchema (RLS)"),
                    "schema" => (crate::tenant::IsolationMode::SchemaPerTenant, "SchemaPerTenant"),
                    "database" | "db" => (crate::tenant::IsolationMode::DatabasePerTenant, "DatabasePerTenant"),
                    other => {
                        println!(
                            "{}: Unknown isolation mode '{}', using SharedSchema",
                            "Warning".yellow(),
                            other
                        );
                        println!("  Valid modes: shared, schema, database");
                        (crate::tenant::IsolationMode::SharedSchema, "SharedSchema (RLS)")
                    }
                };

                // Create tenant with specified plan and isolation mode
                let tenant = db
                    .tenant_manager
                    .register_tenant_with_plan(name.clone(), isolation_mode, plan_name);

                println!("{}: Tenant '{}' created", "Success".green(), name.cyan());
                println!("  ID: {}", tenant.id.to_string().cyan());
                println!("  Plan: {}", tenant.plan_id.green());
                println!("  Isolation: {}", isolation_desc.yellow());
                println!();
                println!("{}", "Resource Limits:".bold());
                println!("  Storage: {}", Self::format_storage(tenant.limits.max_storage_bytes));
                println!("  Connections: {}", tenant.limits.max_connections);
                println!("  QPS: {}", tenant.limits.max_qps);
                println!();
                println!("{}", "Set as current tenant:".dimmed());
                println!("  {}", format!("\\tenant use {}", name).cyan());
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantUse(tenant_ref) => {
                let tenants = db.tenant_manager.list_tenants();

                // Find tenant by name or ID
                let tenant = tenants.iter().find(|t| {
                    t.name.eq_ignore_ascii_case(&tenant_ref) || t.id.to_string().starts_with(tenant_ref.as_str())
                });

                match tenant {
                    Some(t) => {
                        // sprinter d03de7fc3b22: `\tenant use` keeps writing the
                        // PROCESS-GLOBAL `TenantManager::current_context`, and
                        // every `\tenant`/`\rls` reader below keeps reading it
                        // — deliberately, and it is the reason the resolver
                        // ([`EmbeddedDatabase::effective_tenant_context`]) has a
                        // fallback layer at all.
                        //
                        // The REPL is a session-LESS caller: it drives the
                        // embedded `execute()` / `query()` funnels, which have no
                        // `SessionId` and no database name, so there is no
                        // per-connection slot for it to write and nothing to
                        // resolve a binding from. The global IS this caller's
                        // session. Routing these reads through the resolver would
                        // also be actively wrong for the STATUS commands: they
                        // must report what `\tenant use` set, not what some
                        // statement's thread happens to have installed.
                        //
                        // A wire connection now shadows this rather than sharing
                        // it, which is the whole point — one REPL's `\tenant use`
                        // can no longer re-tenant every connection in the process.
                        let context = crate::tenant::TenantContext {
                            tenant_id: t.id,
                            user_id: "repl_user".to_string(),
                            roles: vec!["admin".to_string()],
                            isolation_mode: t.isolation_mode,
                        };
                        db.tenant_manager.set_current_context(context);

                        println!("{}: Now using tenant '{}'", "Success".green(), t.name.cyan());
                        println!("  ID: {}", t.id.to_string().dimmed());
                        println!(
                            "  RLS: {}",
                            if t.rls_enabled {
                                "enabled".green()
                            } else {
                                "disabled".yellow()
                            }
                        );
                        println!();
                    }
                    None => {
                        println!("{}: Tenant '{}' not found", "Error".red(), tenant_ref);
                        println!();
                        println!("{}", "List tenants:".dimmed());
                        println!("  {}", "\\tenants".cyan());
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantInfo(tenant_ref) => {
                let tenants = db.tenant_manager.list_tenants();

                // Find tenant by name or ID
                let tenant = tenants.iter().find(|t| {
                    t.name.eq_ignore_ascii_case(&tenant_ref) || t.id.to_string().starts_with(tenant_ref.as_str())
                });

                match tenant {
                    Some(t) => {
                        println!("\n{}: {}", "Tenant".bold(), t.name.cyan());
                        println!("{}", "═".repeat(60));

                        println!("\n{}", "Identification:".bold());
                        println!("  ID: {}", t.id.to_string().cyan());
                        println!("  Name: {}", t.name);
                        println!("  Created: {}", t.created_at.dimmed());

                        println!("\n{}", "Isolation:".bold());
                        let isolation_str = match t.isolation_mode {
                            crate::tenant::IsolationMode::SharedSchema => "SharedSchema (RLS-based)",
                            crate::tenant::IsolationMode::DatabasePerTenant => "Database per Tenant",
                            crate::tenant::IsolationMode::SchemaPerTenant => "Schema per Tenant",
                        };
                        println!("  Mode: {}", isolation_str.yellow());
                        println!(
                            "  RLS Enabled: {}",
                            if t.rls_enabled { "Yes".green() } else { "No".red() }
                        );

                        let plan = Self::limits_to_plan(&t.limits);
                        println!("\n{}", "Plan & Limits:".bold());
                        println!("  Plan: {}", plan.green());
                        println!("  Max Storage: {} MB", t.limits.max_storage_bytes / 1024 / 1024);
                        println!("  Max Connections: {}", t.limits.max_connections);
                        println!("  Max QPS: {}", t.limits.max_qps);

                        // Show quota usage if available
                        if let Some(quota) = db.tenant_manager.get_quota_tracking(t.id) {
                            println!("\n{}", "Current Usage:".bold());
                            let storage_pct =
                                (quota.storage_bytes_used as f64 / t.limits.max_storage_bytes as f64) * 100.0;
                            println!(
                                "  Storage: {} MB / {} MB ({:.1}%)",
                                quota.storage_bytes_used / 1024 / 1024,
                                t.limits.max_storage_bytes / 1024 / 1024,
                                storage_pct
                            );
                            println!(
                                "  Active Connections: {} / {}",
                                quota.active_connections, t.limits.max_connections
                            );
                            println!(
                                "  Queries (window): {} / {}",
                                quota.queries_this_window, t.limits.max_qps
                            );
                            println!("  Window Reset: {}", quota.window_reset_at.dimmed());
                        }

                        println!();
                    }
                    None => {
                        println!("{}: Tenant '{}' not found", "Error".red(), tenant_ref);
                        println!();
                        println!("{}", "List tenants:".dimmed());
                        println!("  {}", "\\tenants".cyan());
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantQuota(tenant_ref) => {
                let tenants = db.tenant_manager.list_tenants();

                // If no tenant specified, use current context
                let tenant = if let Some(ref tr) = tenant_ref {
                    tenants
                        .iter()
                        .find(|t| t.name.eq_ignore_ascii_case(tr) || t.id.to_string().starts_with(tr))
                } else if let Some(ctx) = db.tenant_manager.get_current_context() {
                    tenants.iter().find(|t| t.id == ctx.tenant_id)
                } else {
                    None
                };

                match tenant {
                    Some(t) => {
                        println!("\n{}: {}", "Quota Usage".bold(), t.name.cyan());
                        println!("{}", "═".repeat(60));

                        if let Some(quota) = db.tenant_manager.get_quota_tracking(t.id) {
                            // Storage bar
                            let storage_pct =
                                (quota.storage_bytes_used as f64 / t.limits.max_storage_bytes as f64) * 100.0;
                            let storage_bar = Self::progress_bar(storage_pct, 30);
                            println!("\n{}", "Storage:".bold());
                            println!("  {} {:.1}%", storage_bar, storage_pct);
                            println!(
                                "  {} MB / {} MB",
                                quota.storage_bytes_used / 1024 / 1024,
                                t.limits.max_storage_bytes / 1024 / 1024
                            );

                            // Connections bar
                            let conn_pct = (quota.active_connections as f64 / t.limits.max_connections as f64) * 100.0;
                            let conn_bar = Self::progress_bar(conn_pct, 30);
                            println!("\n{}", "Connections:".bold());
                            println!("  {} {:.1}%", conn_bar, conn_pct);
                            println!("  {} / {}", quota.active_connections, t.limits.max_connections);

                            // QPS bar
                            let qps_pct = (quota.queries_this_window as f64 / t.limits.max_qps as f64) * 100.0;
                            let qps_bar = Self::progress_bar(qps_pct, 30);
                            println!("\n{}", "Queries Per Second:".bold());
                            println!("  {} {:.1}%", qps_bar, qps_pct);
                            println!("  {} / {}", quota.queries_this_window, t.limits.max_qps);
                            println!("  Window resets: {}", quota.window_reset_at.dimmed());

                            println!();
                        } else {
                            println!("{}", "No quota tracking data available.".dimmed());
                        }
                    }
                    None => {
                        if tenant_ref.is_some() {
                            println!("{}: Tenant not found", "Error".red());
                        } else {
                            println!("{}: No tenant context set", "Error".red());
                            println!("{}", "Use: \\tenant use <name> or \\tenant quota <name>".dimmed());
                        }
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantUsage(tenant_ref) => {
                let tenants = db.tenant_manager.list_tenants();

                // If no tenant specified, use current context or show all
                let target_tenants: Vec<_> = if let Some(ref tr) = tenant_ref {
                    tenants
                        .iter()
                        .filter(|t| t.name.eq_ignore_ascii_case(tr) || t.id.to_string().starts_with(tr))
                        .collect()
                } else if let Some(ctx) = db.tenant_manager.get_current_context() {
                    tenants.iter().filter(|t| t.id == ctx.tenant_id).collect()
                } else {
                    // Show all tenants
                    tenants.iter().collect()
                };

                if target_tenants.is_empty() {
                    if tenant_ref.is_some() {
                        println!("{}: Tenant not found", "Error".red());
                    } else {
                        println!("{}: No tenants registered", "Info".yellow());
                    }
                    return Ok(MetaCommandResult::Continue);
                }

                println!();
                println!("{}", "Real-Time Tenant Usage Statistics".bold());
                println!("{}", "═".repeat(80));

                for tenant in &target_tenants {
                    let plan = db.tenant_manager.plan_manager.get_plan(&tenant.plan_id);
                    let plan_name = plan.as_ref().map(|p| p.name.as_str()).unwrap_or("unknown");

                    println!();
                    println!(
                        "{} {} ({})",
                        "Tenant:".bold(),
                        tenant.name.cyan(),
                        tenant.plan_id.dimmed()
                    );
                    println!("  Plan: {} | Mode: {:?}", plan_name.green(), tenant.isolation_mode);

                    if let Some(quota) = db.tenant_manager.get_quota_tracking(tenant.id) {
                        // Storage
                        let storage_pct = if tenant.limits.max_storage_bytes == u64::MAX {
                            0.0
                        } else {
                            (quota.storage_bytes_used as f64 / tenant.limits.max_storage_bytes as f64) * 100.0
                        };
                        let storage_bar = Self::progress_bar(storage_pct, 20);
                        let storage_used = Self::format_storage(quota.storage_bytes_used);
                        let storage_limit = Self::format_storage(tenant.limits.max_storage_bytes);

                        println!();
                        println!("  {} {} {:.1}%", "Storage:".bold(), storage_bar, storage_pct);
                        println!("    Used: {} / {}", storage_used.cyan(), storage_limit);

                        // Connections
                        let conn_pct = if tenant.limits.max_connections == usize::MAX {
                            0.0
                        } else {
                            (quota.active_connections as f64 / tenant.limits.max_connections as f64) * 100.0
                        };
                        let conn_bar = Self::progress_bar(conn_pct, 20);
                        let conn_limit = if tenant.limits.max_connections == usize::MAX {
                            "∞".to_string()
                        } else {
                            tenant.limits.max_connections.to_string()
                        };

                        println!();
                        println!("  {} {} {:.1}%", "Connections:".bold(), conn_bar, conn_pct);
                        println!(
                            "    Current: {} / {}  |  HWM: {}  |  Avg: {:.1}",
                            quota.active_connections.to_string().cyan(),
                            conn_limit,
                            quota.connections_hwm.to_string().yellow(),
                            quota.avg_connections()
                        );

                        // QPS
                        let qps_pct = if tenant.limits.max_qps == usize::MAX {
                            0.0
                        } else {
                            (quota.queries_this_window as f64 / tenant.limits.max_qps as f64) * 100.0
                        };
                        let qps_bar = Self::progress_bar(qps_pct, 20);
                        let qps_limit = if tenant.limits.max_qps == usize::MAX {
                            "∞".to_string()
                        } else {
                            tenant.limits.max_qps.to_string()
                        };

                        println!();
                        println!("  {} {} {:.1}%", "QPS:".bold(), qps_bar, qps_pct);
                        println!(
                            "    Current: {} / {}  |  HWM: {}  |  Avg: {:.1}",
                            quota.queries_this_window.to_string().cyan(),
                            qps_limit,
                            quota.qps_hwm.to_string().yellow(),
                            quota.avg_qps()
                        );
                        println!("    Total queries: {}", quota.total_queries);

                        // Uptime info
                        println!();
                        println!("  {} {}", "Started:".dimmed(), quota.started_at.dimmed());
                        if quota.total_seconds > 0 {
                            let hours = quota.total_seconds / 3600;
                            let mins = (quota.total_seconds % 3600) / 60;
                            let secs = quota.total_seconds % 60;
                            println!("  {} {}h {}m {}s", "Uptime:".dimmed(), hours, mins, secs);
                        }
                    } else {
                        println!("  {}", "No usage data available.".dimmed());
                    }

                    println!("  {}", "─".repeat(76));
                }

                println!();
                println!("{}", "Legend:".dimmed());
                println!("  {} - Current value at this moment", "Current".cyan());
                println!("  {} - High-water mark (maximum observed)", "HWM".yellow());
                println!("  {} - Average since tracking started", "Avg");
                println!();

                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantPlansList => {
                let plans = db.tenant_manager.plan_manager.list_plans();

                println!("{}", "Available Multi-Tenancy Plans".bold());
                println!();
                println!("╔══════════════╦═══════╦═════════╦══════════════╦═════════════╦════════════╗");
                println!(
                    "║ {:^12} ║ {:^5} ║ {:^7} ║ {:^12} ║ {:^11} ║ {:^10} ║",
                    "Plan ID", "Tier", "Status", "Storage", "Connections", "QPS"
                );
                println!("╠══════════════╬═══════╬═════════╬══════════════╬═════════════╬════════════╣");

                for plan in &plans {
                    let storage = Self::format_storage(plan.limits.max_storage_bytes);
                    let conn = if plan.limits.max_connections == usize::MAX {
                        "∞".to_string()
                    } else {
                        plan.limits.max_connections.to_string()
                    };
                    let qps = if plan.limits.max_qps == usize::MAX {
                        "∞".to_string()
                    } else {
                        plan.limits.max_qps.to_string()
                    };

                    let status = if plan.is_default {
                        "default".green().bold().to_string()
                    } else if plan.enabled {
                        "enabled".green().to_string()
                    } else {
                        "disabled".red().to_string()
                    };

                    let tier_str = if plan.tier_id == u32::MAX {
                        "∞".to_string()
                    } else {
                        plan.tier_id.to_string()
                    };

                    println!(
                        "║ {:^12} ║ {:^5} ║ {:^7} ║ {:>12} ║ {:>11} ║ {:>10} ║",
                        plan.id.cyan(),
                        tier_str,
                        status,
                        storage,
                        conn,
                        qps
                    );
                }
                println!("╚══════════════╩═══════╩═════════╩══════════════╩═════════════╩════════════╝");
                println!();
                println!("{}", "Plan Management:".bold());
                println!("  {} - View plan details", "\\tenant plan info <id>".cyan());
                println!(
                    "  {} - Create new plan (ID auto-generated)",
                    "\\tenant plan create <name> <tier> <storage_mb> <conn> <qps>".cyan()
                );
                println!("  {} - Edit plan", "\\tenant plan edit <id> <field> <value>".cyan());
                println!(
                    "  {} / {} - Toggle plan",
                    "\\tenant plan enable <id>".cyan(),
                    "disable <id>".cyan()
                );
                println!(
                    "  {} - Delete plan (tenants downgraded)",
                    "\\tenant plan delete <id>".cyan()
                );
                println!("  {} - Real-time usage statistics", "\\tenant usage [name]".cyan());
                println!();

                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantPlanInfo(plan_name) => {
                let plan_id = plan_name.to_lowercase();

                match db.tenant_manager.plan_manager.get_plan(&plan_id) {
                    Some(plan) => {
                        let storage = Self::format_storage(plan.limits.max_storage_bytes);
                        let conn = if plan.limits.max_connections == usize::MAX {
                            "Unlimited".to_string()
                        } else {
                            plan.limits.max_connections.to_string()
                        };
                        let qps = if plan.limits.max_qps == usize::MAX {
                            "Unlimited".to_string()
                        } else {
                            plan.limits.max_qps.to_string()
                        };

                        let status = if plan.is_default {
                            "Default (cannot be deleted)".green().bold().to_string()
                        } else if plan.enabled {
                            "Enabled".green().to_string()
                        } else {
                            "Disabled".red().to_string()
                        };

                        let tier_str = if plan.tier_id == u32::MAX {
                            "∞ (highest)".to_string()
                        } else {
                            plan.tier_id.to_string()
                        };

                        // Count tenants on this plan
                        let tenant_count = db.tenant_manager.get_tenants_by_plan(&plan.id).len();

                        println!();
                        println!("{} {} ({})", "Plan:".bold(), plan.name.cyan(), plan.id.dimmed());
                        println!("{} {}", "Description:".bold(), plan.description);
                        println!("{} {}", "Tier ID:".bold(), tier_str);
                        println!("{} {}", "Status:".bold(), status);
                        println!("{} {}", "Tenants:".bold(), tenant_count);
                        println!();
                        println!("{}", "Resource Limits:".bold());
                        println!("  Storage:     {}", storage.cyan());
                        println!("  Connections: {}", conn.cyan());
                        println!("  QPS:         {}", qps.cyan());
                        println!();
                        println!("{}", "Features:".bold());
                        println!(
                            "  {} RLS Policies: {}",
                            "•".green(),
                            if plan.features.rls_enabled {
                                "Yes".green()
                            } else {
                                "No".dimmed()
                            }
                        );
                        println!(
                            "  {} CDC Events: {}",
                            "•".green(),
                            if plan.features.cdc_enabled {
                                "Yes".green()
                            } else {
                                "No".dimmed()
                            }
                        );
                        println!(
                            "  {} Migrations: {}",
                            "•".green(),
                            if plan.features.migrations_enabled {
                                "Yes".green()
                            } else {
                                "No".dimmed()
                            }
                        );
                        println!(
                            "  {} Custom Quotas: {}",
                            "•".green(),
                            if plan.features.custom_quotas_enabled {
                                "Yes".green()
                            } else {
                                "No".dimmed()
                            }
                        );
                        println!(
                            "  {} All Isolation Modes: {}",
                            "•".green(),
                            if plan.features.all_isolation_modes {
                                "Yes".green()
                            } else {
                                "No".dimmed()
                            }
                        );
                        println!();

                        if !plan.is_default {
                            println!("{}", "Commands:".dimmed());
                            println!(
                                "  {} - Assign tenant to this plan",
                                format!("\\tenant plan <tenant> {}", plan.id).cyan()
                            );
                            if plan.enabled {
                                println!(
                                    "  {} - Disable this plan",
                                    format!("\\tenant plan disable {}", plan.id).cyan()
                                );
                            } else {
                                println!(
                                    "  {} - Enable this plan",
                                    format!("\\tenant plan enable {}", plan.id).cyan()
                                );
                            }
                            println!();
                        }
                    }
                    None => {
                        println!("{}: Plan '{}' not found", "Error".red(), plan_name);
                        println!("{}", "List plans: \\tenant plans".dimmed());
                    }
                }

                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantPlanCreate {
                ref name,
                ref tier_id,
                ref storage_mb,
                ref max_connections,
                ref max_qps,
            } => {
                // Auto-generate ID from name: lowercase, replace spaces with hyphens
                let id = name.to_lowercase().replace([' ', '_'], "-");

                let plan = crate::tenant::Plan::new(
                    &id,
                    name.clone(),
                    format!("Custom plan: {}", name),
                    *tier_id,
                    crate::tenant::ResourceLimits {
                        max_storage_bytes: *storage_mb * 1024 * 1024,
                        max_connections: *max_connections,
                        max_qps: *max_qps,
                    },
                );

                match db.tenant_manager.plan_manager.create_plan(plan) {
                    Ok(()) => {
                        println!(
                            "{}: Plan '{}' created (ID: {})",
                            "Success".green(),
                            name.cyan(),
                            id.dimmed()
                        );
                        println!("  Tier: {}", tier_id);
                        println!("  Storage: {}", Self::format_storage(*storage_mb * 1024 * 1024));
                        println!("  Connections: {}", max_connections);
                        println!("  QPS: {}", max_qps);
                        println!();
                        println!("{}", "View details:".dimmed());
                        println!("  {}", format!("\\tenant plan info {}", id).cyan());
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantPlanEdit { plan_id, field, value } => {
                let mut updates = crate::tenant::PlanUpdate::default();

                match field.to_lowercase().as_str() {
                    "name" => updates.name = Some(value.clone()),
                    "description" | "desc" => updates.description = Some(value.clone()),
                    "tier" | "tier_id" => match value.parse::<u32>() {
                        Ok(t) => updates.tier_id = Some(t),
                        Err(_) => {
                            println!("{}: Invalid tier ID '{}'", "Error".red(), value);
                            return Ok(MetaCommandResult::Continue);
                        }
                    },
                    "storage" | "storage_mb" => match value.parse::<u64>() {
                        Ok(mb) => {
                            let current = db.tenant_manager.plan_manager.get_plan(&plan_id);
                            if let Some(p) = current {
                                updates.limits = Some(crate::tenant::ResourceLimits {
                                    max_storage_bytes: mb * 1024 * 1024,
                                    ..p.limits
                                });
                            }
                        }
                        Err(_) => {
                            println!("{}: Invalid storage value '{}'", "Error".red(), value);
                            return Ok(MetaCommandResult::Continue);
                        }
                    },
                    "connections" | "conn" => match value.parse::<usize>() {
                        Ok(c) => {
                            let current = db.tenant_manager.plan_manager.get_plan(&plan_id);
                            if let Some(p) = current {
                                updates.limits = Some(crate::tenant::ResourceLimits {
                                    max_connections: c,
                                    ..p.limits
                                });
                            }
                        }
                        Err(_) => {
                            println!("{}: Invalid connections value '{}'", "Error".red(), value);
                            return Ok(MetaCommandResult::Continue);
                        }
                    },
                    "qps" => match value.parse::<usize>() {
                        Ok(q) => {
                            let current = db.tenant_manager.plan_manager.get_plan(&plan_id);
                            if let Some(p) = current {
                                updates.limits = Some(crate::tenant::ResourceLimits { max_qps: q, ..p.limits });
                            }
                        }
                        Err(_) => {
                            println!("{}: Invalid QPS value '{}'", "Error".red(), value);
                            return Ok(MetaCommandResult::Continue);
                        }
                    },
                    _ => {
                        println!(
                            "{}: Unknown field '{}'. Valid: name, description, tier, storage, connections, qps",
                            "Error".red(),
                            field
                        );
                        return Ok(MetaCommandResult::Continue);
                    }
                }

                match db.tenant_manager.plan_manager.update_plan(&plan_id, updates) {
                    Ok(plan) => {
                        println!("{}: Plan '{}' updated", "Success".green(), plan_id.cyan());
                        println!("  {} = {}", field, value);
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantPlanEnable(plan_id) => {
                match db.tenant_manager.plan_manager.enable_plan(&plan_id) {
                    Ok(()) => {
                        println!("{}: Plan '{}' enabled", "Success".green(), plan_id.cyan());
                        println!("{}", "New tenants can now be assigned to this plan.".dimmed());
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantPlanDisable(plan_id) => {
                // Check how many tenants are on this plan
                let tenant_count = db.tenant_manager.get_tenants_by_plan(&plan_id).len();

                match db.tenant_manager.plan_manager.disable_plan(&plan_id) {
                    Ok(()) => {
                        println!("{}: Plan '{}' disabled", "Success".green(), plan_id.cyan());
                        if tenant_count > 0 {
                            println!(
                                "{}",
                                format!("  {} existing tenant(s) will keep this plan.", tenant_count).yellow()
                            );
                        }
                        println!("{}", "New tenants cannot be assigned to this plan.".dimmed());
                    }
                    Err(e) => {
                        println!("{}: {}", "Error".red(), e);
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantPlanDelete(plan_id) => {
                // Check how many tenants will be affected
                let affected_tenants = db.tenant_manager.get_tenants_by_plan(&plan_id);

                if affected_tenants.is_empty() {
                    // No tenants, just delete
                    match db.tenant_manager.plan_manager.delete_plan(&plan_id) {
                        Ok((deleted, _)) => {
                            println!("{}: Plan '{}' deleted", "Success".green(), deleted.name.cyan());
                        }
                        Err(e) => {
                            println!("{}: {}", "Error".red(), e);
                        }
                    }
                } else {
                    // Has tenants, delete and downgrade
                    match db.tenant_manager.delete_plan_and_downgrade(&plan_id) {
                        Ok((deleted, fallback_id, downgraded)) => {
                            println!("{}: Plan '{}' deleted", "Success".green(), deleted.name.cyan());
                            println!();
                            println!(
                                "{} {} tenant(s) downgraded to '{}':",
                                "Warning:".yellow(),
                                downgraded.len(),
                                fallback_id.cyan()
                            );
                            for tenant_id in &downgraded {
                                if let Some(t) = db.tenant_manager.get_tenant(*tenant_id) {
                                    println!("  • {} ({})", t.name, tenant_id.to_string().dimmed());
                                }
                            }
                        }
                        Err(e) => {
                            println!("{}: {}", "Error".red(), e);
                        }
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantPlan { tenant, plan } => {
                let tenants = db.tenant_manager.list_tenants();

                // Find tenant by name or ID
                let tenant_obj = tenants
                    .iter()
                    .find(|t| t.name.eq_ignore_ascii_case(&tenant) || t.id.to_string().starts_with(tenant.as_str()));

                match tenant_obj {
                    Some(t) => {
                        let old_plan_id = t.plan_id.clone();

                        match db.tenant_manager.change_tenant_plan(t.id, &plan) {
                            Ok(updated) => {
                                println!("{}: Plan updated for '{}'", "Success".green(), t.name.cyan());
                                println!("  {} → {}", old_plan_id.yellow(), plan.green());
                                println!();
                                println!("{}", "New Limits:".bold());
                                println!("  Storage: {}", Self::format_storage(updated.limits.max_storage_bytes));
                                println!("  Connections: {}", updated.limits.max_connections);
                                println!("  QPS: {}", updated.limits.max_qps);
                                println!();
                            }
                            Err(e) => {
                                println!("{}: {}", "Error".red(), e);
                            }
                        }
                    }
                    None => {
                        println!("{}: Tenant '{}' not found", "Error".red(), tenant);
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantDelete(tenant_ref) => {
                let tenants = db.tenant_manager.list_tenants();

                // Find tenant by name or ID
                let tenant = tenants.iter().find(|t| {
                    t.name.eq_ignore_ascii_case(&tenant_ref) || t.id.to_string().starts_with(tenant_ref.as_str())
                });

                match tenant {
                    Some(t) => {
                        // Check if this is the current tenant
                        if let Some(ctx) = db.tenant_manager.get_current_context() {
                            if ctx.tenant_id == t.id {
                                println!("{}: Cannot delete current tenant", "Error".red());
                                println!("{}", "Use \\tenant clear first to remove context".dimmed());
                                return Ok(MetaCommandResult::Continue);
                            }
                        }

                        let tenant_id = t.id;
                        let tenant_name = t.name.clone();

                        // Actually delete the tenant
                        match db.tenant_manager.delete_tenant(tenant_id) {
                            Ok(()) => {
                                println!("{}: Tenant '{}' deleted", "Success".green(), tenant_name.cyan());
                                println!("  ID: {}", tenant_id.to_string().dimmed());
                                println!();
                                println!(
                                    "{}",
                                    "Tenant removed from registry, quota tracking, and CDC logs.".dimmed()
                                );
                                println!("{}", "Note: Table data persists until explicitly dropped.".dimmed());
                            }
                            Err(e) => {
                                println!("{}: Failed to delete tenant: {}", "Error".red(), e);
                            }
                        }
                    }
                    None => {
                        println!("{}: Tenant '{}' not found", "Error".red(), tenant_ref);
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantCurrent => {
                match db.tenant_manager.get_current_context() {
                    Some(ctx) => {
                        let tenants = db.tenant_manager.list_tenants();
                        let tenant = tenants.iter().find(|t| t.id == ctx.tenant_id);

                        println!("\n{}", "Current Tenant Context:".bold());
                        println!("{}", "─".repeat(50));

                        if let Some(t) = tenant {
                            println!("  Tenant: {}", t.name.cyan());
                            println!("  ID: {}", ctx.tenant_id.to_string().dimmed());
                            let plan = Self::limits_to_plan(&t.limits);
                            println!("  Plan: {}", plan.green());
                        } else {
                            println!("  Tenant ID: {}", ctx.tenant_id.to_string().cyan());
                        }

                        println!("  User: {}", ctx.user_id);
                        println!("  Roles: {}", ctx.roles.join(", ").dimmed());
                        let isolation_str = match ctx.isolation_mode {
                            crate::tenant::IsolationMode::SharedSchema => "SharedSchema",
                            crate::tenant::IsolationMode::DatabasePerTenant => "DBPerTenant",
                            crate::tenant::IsolationMode::SchemaPerTenant => "SchemaPerTenant",
                        };
                        println!("  Isolation: {}", isolation_str.yellow());
                        println!();
                    }
                    None => {
                        println!("{}", "No tenant context set.".dimmed());
                        println!();
                        println!("{}", "Set a tenant:".dimmed());
                        println!("  {}", "\\tenant use <name>".cyan());
                        println!();
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantClearContext => {
                // Clear context using the new clear_current_context method
                db.tenant_manager.clear_current_context();
                println!("{}: Tenant context cleared", "Success".green());
                println!("{}", "RLS restrictions are now inactive.".dimmed());
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantRlsCreate {
                table,
                policy,
                expression,
                command,
            } => {
                println!("\n{}", "Creating RLS Policy:".bold());
                println!("{}", "─".repeat(60));

                // Parse command string to RLSCommand enum
                let rls_cmd = match command.to_uppercase().as_str() {
                    "ALL" => crate::tenant::RLSCommand::All,
                    "SELECT" => crate::tenant::RLSCommand::Select,
                    "INSERT" => crate::tenant::RLSCommand::Insert,
                    "UPDATE" => crate::tenant::RLSCommand::Update,
                    "DELETE" => crate::tenant::RLSCommand::Delete,
                    _ => {
                        println!("{}: Invalid command '{}'", "Error".red(), command);
                        println!("Valid commands: ALL, SELECT, INSERT, UPDATE, DELETE");
                        return Ok(MetaCommandResult::Continue);
                    }
                };

                // Create RLS policy
                db.tenant_manager.create_rls_policy(
                    table.clone(),
                    policy.clone(),
                    expression.clone(), // condition (same as using_expr for now)
                    rls_cmd,
                    expression.clone(),       // using_expr
                    Some(expression.clone()), // with_check_expr (same as using for simplicity)
                );

                println!(
                    "{}: RLS policy '{}' created for table '{}'",
                    "Success".green(),
                    policy.cyan(),
                    table.cyan()
                );
                println!("  Expression: {}", expression.yellow());
                println!("  Commands: {}", command.to_uppercase().green());
                println!();
                println!(
                    "{}",
                    "Note: Policy will be enforced on all matching operations.".dimmed()
                );
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantRlsList(table) => {
                println!("\n{}: {}", "RLS Policies".bold(), table.cyan());
                println!("{}", "═".repeat(80));

                let policies = db.tenant_manager.get_rls_policies(&table);

                if policies.is_empty() {
                    println!("{}", "No RLS policies found for this table.".dimmed());
                    println!();
                    println!("{}", "Create a policy:".dimmed());
                    println!(
                        "  {}",
                        format!("\\tenant rls create {} <policy> <expression> <command>", table).cyan()
                    );
                } else {
                    println!(
                        "\n{:<20} {:<10} {}",
                        "Policy Name".bold(),
                        "Commands".bold(),
                        "Expression".bold()
                    );
                    println!("{}", "─".repeat(80));

                    for policy in policies {
                        let cmd_str = match policy.cmd {
                            crate::tenant::RLSCommand::All => "ALL",
                            crate::tenant::RLSCommand::Select => "SELECT",
                            crate::tenant::RLSCommand::Insert => "INSERT",
                            crate::tenant::RLSCommand::Update => "UPDATE",
                            crate::tenant::RLSCommand::Delete => "DELETE",
                        };

                        println!(
                            "{:<20} {:<10} {}",
                            policy.name.cyan(),
                            cmd_str.green(),
                            policy.using_expr.yellow()
                        );
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantRlsDelete { table, policy } => {
                println!("\n{}", "Deleting RLS Policy:".bold());
                println!("{}", "─".repeat(60));

                match db.tenant_manager.delete_rls_policy(table, policy) {
                    Ok(true) => println!(
                        "{}: Policy '{}' deleted from table '{}'",
                        "Success".green(),
                        policy.cyan(),
                        table.cyan()
                    ),
                    Ok(false) => {
                        println!("{}: Policy '{}' not found in table '{}'", "Error".red(), policy, table);
                    }
                    Err(e) => println!("{}: Policy '{}' was not deleted: {}", "Error".red(), policy, e),
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantCdcShow(limit) => {
                println!("\n{}", "CDC Events:".bold());
                println!("{}", "═".repeat(100));

                let Some(ctx) = db.tenant_manager.get_current_context() else {
                    println!("{}: No tenant context set", "Error".red());
                    println!("{}", "Use: \\tenant use <name>".dimmed());
                    println!();
                    return Ok(MetaCommandResult::Continue);
                };

                let tenant_id = ctx.tenant_id;
                let cdc_log = db.tenant_manager.get_cdc_log(tenant_id);

                if let Some(log) = cdc_log {
                    let events = &log.changes;
                    if events.is_empty() {
                        println!("{}", "No CDC events recorded for this tenant.".dimmed());
                    } else {
                        let display_limit = limit.unwrap_or(10).min(events.len());
                        let start = events.len().saturating_sub(display_limit);
                        let events_to_show = events.get(start..).unwrap_or(&[]);

                        println!(
                            "\n{:<20} {:<10} {:<30} {}",
                            "Timestamp".bold(),
                            "Type".bold(),
                            "Table".bold(),
                            "Row ID".bold()
                        );
                        println!("{}", "─".repeat(100));

                        for event in events_to_show {
                            let event_type = match event.change_type {
                                crate::tenant::ChangeType::Insert => "INSERT".green(),
                                crate::tenant::ChangeType::Update => "UPDATE".yellow(),
                                crate::tenant::ChangeType::Delete => "DELETE".red(),
                            };

                            println!(
                                "{:<20} {:<10} {:<30} {}",
                                event.timestamp.to_string().dimmed(),
                                event_type.to_string(),
                                event.table_name.cyan(),
                                event.row_key
                            );
                        }

                        println!();
                        println!("Showing {} of {} total events", display_limit, events.len());
                    }
                } else {
                    println!("{}", "No CDC log found for this tenant.".dimmed());
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantCdcExport(filename) => {
                println!("\n{}", "Exporting CDC Events:".bold());
                println!("{}", "─".repeat(60));

                let Some(ctx) = db.tenant_manager.get_current_context() else {
                    println!("{}: No tenant context set", "Error".red());
                    println!("{}", "Use: \\tenant use <name>".dimmed());
                    println!();
                    return Ok(MetaCommandResult::Continue);
                };

                let tenant_id = ctx.tenant_id;
                let cdc_log = db.tenant_manager.get_cdc_log(tenant_id);

                // Serialize to JSON
                let events = cdc_log.map(|log| log.changes).unwrap_or_default();
                match serde_json::to_string_pretty(&events) {
                    Ok(json_data) => {
                        let filename_display = filename.cyan();
                        match std::fs::write(filename, json_data) {
                            Ok(()) => {
                                println!(
                                    "{}: Exported {} events to '{}'",
                                    "Success".green(),
                                    events.len(),
                                    filename_display
                                );
                                println!();
                            }
                            Err(e) => {
                                println!("{}: Failed to write file - {}", "Error".red(), e);
                                println!();
                            }
                        }
                    }
                    Err(e) => {
                        println!("{}: Failed to serialize events - {}", "Error".red(), e);
                        println!();
                    }
                }
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantMigrateTo(target) => {
                println!("\n{}", "Initiating Tenant Migration:".bold());
                println!("{}", "═".repeat(60));

                let Some(ctx) = db.tenant_manager.get_current_context() else {
                    println!("{}: No tenant context set", "Error".red());
                    println!("{}", "Use: \\tenant use <name>".dimmed());
                    println!();
                    return Ok(MetaCommandResult::Continue);
                };

                let tenant_id = ctx.tenant_id;
                let tenant = db.tenant_manager.get_tenant(tenant_id);

                if let Some(t) = tenant {
                    // Find target tenant by name
                    let tenants = db.tenant_manager.list_tenants();
                    let target_tenant = tenants.iter().find(|tenant| {
                        tenant.name.eq_ignore_ascii_case(&target) || tenant.id.to_string().starts_with(target.as_str())
                    });

                    match target_tenant {
                        Some(target_t) => {
                            println!("Migrating tenant: {}", t.name.cyan());
                            println!(
                                "Target: {} ({})",
                                target_t.name.cyan(),
                                target_t.id.to_string().dimmed()
                            );
                            println!();

                            match db.tenant_manager.start_migration(tenant_id, target_t.id) {
                                Ok(()) => {
                                    println!("{}: Migration initiated", "Success".green());
                                    println!();
                                    println!("{}", "Migration Status:".bold());
                                    println!("  State: {}", "Pending".yellow());
                                    println!("  Target: {}", target_t.name.cyan());
                                    println!();
                                    println!("{}", "Check status: \\tenant migrate status".dimmed());
                                }
                                Err(e) => {
                                    println!("{}: Migration failed - {}", "Error".red(), e);
                                }
                            }
                        }
                        None => {
                            println!("{}: Target tenant '{}' not found", "Error".red(), target);
                        }
                    }
                } else {
                    println!("{}: Tenant not found", "Error".red());
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantMigrateStatus(tenant_ref) => {
                println!("\n{}", "Migration Status:".bold());
                println!("{}", "═".repeat(60));

                let tenant_id = if let Some(ref tr) = tenant_ref {
                    // Find tenant by name or ID
                    let tenants = db.tenant_manager.list_tenants();
                    tenants
                        .iter()
                        .find(|t| t.name.eq_ignore_ascii_case(tr) || t.id.to_string().starts_with(tr))
                        .map(|t| t.id)
                } else if let Some(ctx) = db.tenant_manager.get_current_context() {
                    Some(ctx.tenant_id)
                } else {
                    None
                };

                if let Some(tid) = tenant_id {
                    let tenant = db.tenant_manager.get_tenant(tid);
                    if let Some(t) = tenant {
                        println!("Tenant: {}", t.name.cyan());
                        println!();

                        // Get all active migrations for this tenant
                        let migrations = db.tenant_manager.get_active_migrations(tid);
                        if migrations.is_empty() {
                            println!("{}", "No active migrations for this tenant.".dimmed());
                        } else {
                            for status in migrations {
                                let target_tenant = db.tenant_manager.get_tenant(status.target_tenant_id);
                                let target_name = target_tenant
                                    .map(|t| t.name)
                                    .unwrap_or_else(|| status.target_tenant_id.to_string());

                                let state_str = match status.migration_state {
                                    crate::tenant::MigrationState::Pending => "Pending".yellow(),
                                    crate::tenant::MigrationState::Snapshotting => "Snapshotting".cyan(),
                                    crate::tenant::MigrationState::Replicating => "Replicating".cyan(),
                                    crate::tenant::MigrationState::Verifying => "Verifying".cyan(),
                                    crate::tenant::MigrationState::Completed => "Completed".green(),
                                    crate::tenant::MigrationState::Failed(ref msg) => format!("Failed: {}", msg).red(),
                                    crate::tenant::MigrationState::Paused => "Paused".yellow(),
                                };

                                println!("{}: {}", "State".bold(), state_str);
                                println!("{}: {}", "Target".bold(), target_name.cyan());
                                println!(
                                    "{}: {} / {}",
                                    "Progress".bold(),
                                    status.changes_replicated,
                                    status.total_changes
                                );
                                println!("{}: {}", "Started".bold(), status.started_at.dimmed());
                                if let Some(ref completed) = status.completed_at {
                                    println!("{}: {}", "Completed".bold(), completed.dimmed());
                                }
                                println!();
                            }
                        }
                    } else {
                        println!("{}: Tenant not found", "Error".red());
                    }
                } else {
                    println!("{}: No tenant specified and no context set", "Error".red());
                    println!(
                        "{}",
                        "Use: \\tenant migrate status <tenant> or \\tenant use <tenant>".dimmed()
                    );
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::TenantQuotaSet {
                tenant,
                storage_mb,
                max_connections,
                max_qps,
            } => {
                println!("\n{}", "Setting Custom Quotas:".bold());
                println!("{}", "─".repeat(60));

                let tenants = db.tenant_manager.list_tenants();
                let tenant_obj = tenants
                    .iter()
                    .find(|t| t.name.eq_ignore_ascii_case(&tenant) || t.id.to_string().starts_with(tenant.as_str()));

                match tenant_obj {
                    Some(t) => {
                        let limits = crate::tenant::ResourceLimits {
                            max_storage_bytes: *storage_mb * 1024 * 1024,
                            max_connections: *max_connections,
                            max_qps: *max_qps as usize,
                        };

                        match db.tenant_manager.update_resource_limits(t.id, limits.clone()) {
                            Ok(()) => {
                                println!("{}: Custom quotas set for '{}'", "Success".green(), t.name.cyan());
                                println!();
                                println!("{}", "New Limits:".bold());
                                println!("  Storage: {} MB", storage_mb);
                                println!("  Connections: {}", max_connections);
                                println!("  QPS: {}", max_qps);
                                println!();
                                println!(
                                    "{}",
                                    "Note: This sets a custom plan. Use \\tenant plan to revert to standard plans."
                                        .dimmed()
                                );
                            }
                            Err(e) => {
                                println!("{}: Failed to set quotas - {}", "Error".red(), e);
                            }
                        }
                    }
                    None => {
                        println!("{}: Tenant '{}' not found", "Error".red(), tenant);
                        println!();
                        println!("{}", "List tenants: \\tenants".dimmed());
                    }
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            // v3.4 Information Commands
            MetaCommand::Version => {
                println!("\n{}", "HeliosDB Nano Version Information".bold());
                println!("{}", "═".repeat(50));
                println!("{}: {}", "Version".cyan(), env!("CARGO_PKG_VERSION"));
                println!("{}: {}", "Edition".cyan(), "2021");
                println!("{}: {}", "Target".cyan(), std::env::consts::ARCH);
                println!("{}: {}", "OS".cyan(), std::env::consts::OS);
                println!();
                // v07.6: the same table `SELECT * FROM heliosdb_features` serves.
                println!("{}", "Features:".bold());
                for feature in crate::sql::features::features() {
                    let mark = if feature.compiled {
                        "✓".green()
                    } else {
                        "✗".dimmed()
                    };
                    println!("  {} {} — {}", mark, feature.name, feature.source);
                }
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::Status => {
                println!("{}", super::status::render_status(db));
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::Settings => {
                println!("\n{}", "REPL Settings".bold());
                println!("{}", "═".repeat(50));

                println!("\n{}", "Display:".cyan());
                println!("  Timing: {}", if show_timing { "ON".green() } else { "OFF".yellow() });

                if let Some(cfg) = config {
                    println!("  Row count: {}", if cfg.show_row_count { "ON" } else { "OFF" });
                    println!("  Output format: {:?}", cfg.output_format);
                    println!("  Null display: '{}'", cfg.null_display);
                    println!("  Max column width: {}", cfg.max_column_width);
                    println!("\n{}", "Transaction:".cyan());
                    println!("  Auto-commit: {}", if cfg.auto_commit { "ON" } else { "OFF" });
                    println!("\n{}", "History:".cyan());
                    println!("  Max entries: {}", cfg.max_history);
                }

                println!("\n{}", "Session:".cyan());
                let branch = db.current_branch();
                println!("  Branch: {}", branch.cyan());

                println!("\n{}", "Tips:".dimmed());
                println!("  {} - Toggle timing display", "\\timing".cyan());
                println!("  {} - Set variables", "\\set <var> <value>".cyan());
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::Vacuum(table_name) => {
                use std::time::Instant;

                println!(
                    "\n{}",
                    "╔═══════════════════════════════════════════════════════════════╗".yellow()
                );
                println!(
                    "{}",
                    "║                    VACUUM OPERATION                           ║".yellow()
                );
                println!(
                    "{}",
                    "╚═══════════════════════════════════════════════════════════════╝".yellow()
                );

                println!(
                    "\n{}: HeliosDB uses automatic compaction with zstd compression.",
                    "Note".cyan().bold()
                );
                println!("Manual vacuum is typically {} unless you have:", "not required".green());
                println!("  • Performed bulk deletions and want to immediately reclaim space");
                println!("  • Need to optimize storage before a backup");
                println!();

                let start = Instant::now();

                match table_name {
                    Some(table) => {
                        // Check if table exists
                        let catalog = db.storage.catalog();
                        if !catalog.table_exists(table)? {
                            println!("{}: Table '{}' does not exist", "Error".red(), table);
                            return Ok(MetaCommandResult::Continue);
                        }

                        println!("{} table '{}'...", "Vacuuming".bold(), table.cyan());

                        // Get size before
                        let size_before = db.storage.get_approximate_size();

                        // Perform vacuum on table
                        db.storage.vacuum_table(table)?;

                        let size_after = db.storage.get_approximate_size();
                        let elapsed = start.elapsed();

                        println!("\n{}", "Vacuum Complete:".green().bold());
                        println!("  Table: {}", table.cyan());
                        println!("  Time: {:.2?}", elapsed);
                        println!("  Size before: {} bytes", size_before);
                        println!("  Size after: {} bytes", size_after);
                        if size_before > size_after {
                            println!("  Space reclaimed: {} bytes", size_before - size_after);
                        }
                    }
                    None => {
                        println!("{} entire database...", "Vacuuming".bold());

                        // Get size before
                        let size_before = db.storage.get_approximate_size();

                        // Perform full vacuum
                        db.storage.vacuum()?;

                        let size_after = db.storage.get_approximate_size();
                        let elapsed = start.elapsed();

                        println!("\n{}", "Vacuum Complete:".green().bold());
                        println!("  Time: {:.2?}", elapsed);
                        println!("  Size before: {} bytes", size_before);
                        println!("  Size after: {} bytes", size_after);
                        if size_before > size_after {
                            println!("  Space reclaimed: {} bytes", size_before - size_after);
                        }
                    }
                }

                println!(
                    "\n{}",
                    "Note: Auto-compaction will continue in the background.".dimmed()
                );
                println!();
                Ok(MetaCommandResult::Continue)
            }

            MetaCommand::ReplicationStatus => {
                println!("{}", super::status::render_replication(db));
                Ok(MetaCommandResult::Continue)
            }
        }
    }

    /// Convert plan name to resource limits
    fn plan_to_limits(plan: &str) -> crate::tenant::ResourceLimits {
        match plan.to_lowercase().as_str() {
            "free" => crate::tenant::ResourceLimits {
                max_storage_bytes: 100 * 1024 * 1024, // 100 MB
                max_connections: 5,
                max_qps: 10,
            },
            "starter" => crate::tenant::ResourceLimits {
                max_storage_bytes: 1024 * 1024 * 1024, // 1 GB
                max_connections: 20,
                max_qps: 100,
            },
            "pro" => crate::tenant::ResourceLimits {
                max_storage_bytes: 10 * 1024 * 1024 * 1024, // 10 GB
                max_connections: 100,
                max_qps: 1000,
            },
            "enterprise" => crate::tenant::ResourceLimits {
                max_storage_bytes: 100 * 1024 * 1024 * 1024, // 100 GB (unlimited in practice)
                max_connections: 1000,
                max_qps: 10000,
            },
            _ => {
                eprintln!("{}: Unknown plan '{}', using 'free'", "Warning".yellow(), plan);
                crate::tenant::ResourceLimits {
                    max_storage_bytes: 100 * 1024 * 1024,
                    max_connections: 5,
                    max_qps: 10,
                }
            }
        }
    }

    /// Convert resource limits to plan name (best guess)
    fn limits_to_plan(limits: &crate::tenant::ResourceLimits) -> &'static str {
        let storage_mb = limits.max_storage_bytes / 1024 / 1024;
        let conns = limits.max_connections;

        if storage_mb <= 100 && conns <= 5 {
            "free"
        } else if storage_mb <= 1024 && conns <= 20 {
            "starter"
        } else if storage_mb <= 10 * 1024 && conns <= 100 {
            "pro"
        } else {
            "enterprise"
        }
    }

    /// Execute EXPLAIN or EXPLAIN ANALYZE command
    ///
    /// # Arguments
    /// * `db` - Database connection
    /// * `query` - SQL query to explain
    /// * `analyze` - Whether to actually execute the query (EXPLAIN ANALYZE)
    fn execute_explain(db: &EmbeddedDatabase, query: &str, analyze: bool) -> Result<()> {
        use std::time::Instant;

        let mode_name = if analyze { "EXPLAIN ANALYZE" } else { "EXPLAIN" };

        let col_lookup = |rel: &str| -> Option<Vec<String>> {
            db.storage
                .catalog()
                .get_table_schema(rel)
                .ok()
                .map(|s| s.columns.iter().map(|c| c.name.clone()).collect())
        };
        let desugared_cow = match super::pipe_syntax::desugar_if_pipe(query, true, Some(&col_lookup)) {
            Ok(sql) => sql,
            Err(msg) => {
                println!("{}: {msg}", "Error".red());
                return Ok(());
            }
        };
        let query: &str = desugared_cow.as_ref();

        println!("\n{}", format!("Query Execution Plan ({}):", mode_name).bold());
        println!("{}", "=".repeat(80));
        println!("{}: {}", "Query".dimmed(), query.cyan());
        println!();

        // 1. Parse the SQL query
        let parser = Parser::new();
        let statement = match parser.parse_one(query) {
            Ok(stmt) => stmt,
            Err(e) => {
                println!("{}: Failed to parse query", "Error".red());
                println!("  {}", e);
                return Ok(());
            }
        };

        // 2. Convert to logical plan using the catalog
        let catalog = db.storage.catalog();
        let planner = Planner::with_catalog(&catalog);
        let plan = match planner.statement_to_plan(statement) {
            Ok(p) => p,
            Err(e) => {
                println!("{}: Failed to create execution plan", "Error".red());
                println!("  {}", e);
                return Ok(());
            }
        };

        // 3. Create ExplainPlanner with storage access for statistics
        let storage_arc = Arc::clone(&db.storage);
        let mode = if analyze {
            ExplainMode::Analyze
        } else {
            ExplainMode::Standard
        };
        let explain_planner = ExplainPlanner::new(mode, ExplainFormat::Text).with_storage(storage_arc);

        // 4. Generate execution plan explanation
        let explain_start = Instant::now();
        match explain_planner.explain(&plan) {
            Ok(output) => {
                let planning_time = explain_start.elapsed();

                // Print formatted output
                let formatted = explain_planner.format_output(&output);
                print!("{}", formatted);

                // If ANALYZE mode, execute the query and show actual stats
                if analyze {
                    println!("{}", "-".repeat(80));
                    println!("{}", "ACTUAL EXECUTION STATISTICS".bold());
                    println!("{}", "-".repeat(80));

                    let exec_start = Instant::now();
                    match db.query(query, &[]) {
                        Ok(results) => {
                            let exec_time = exec_start.elapsed();
                            let row_count = results.len();

                            println!();
                            println!("{}", "Execution Results:".bold());
                            println!("  {} {}", "Actual rows returned:".green(), row_count.to_string().cyan());
                            println!(
                                "  {} {:.3}ms",
                                "Actual execution time:".green(),
                                exec_time.as_secs_f64() * 1000.0
                            );
                            println!(
                                "  {} {:.3}ms",
                                "Planning time:".dimmed(),
                                planning_time.as_secs_f64() * 1000.0
                            );
                            println!(
                                "  {} {:.3}ms",
                                "Total time:".green(),
                                (exec_time + planning_time).as_secs_f64() * 1000.0
                            );

                            // Show comparison with estimates
                            println!();
                            println!("{}", "Estimate Accuracy:".bold());
                            let estimated_rows = output.total_rows;
                            if estimated_rows > 0 {
                                let accuracy = if row_count > 0 {
                                    (1.0 - ((estimated_rows as f64 - row_count as f64).abs() / row_count as f64)
                                        .min(1.0))
                                        * 100.0
                                } else {
                                    0.0
                                };
                                println!(
                                    "  Estimated rows: {} vs Actual rows: {} ({:.1}% accuracy)",
                                    estimated_rows, row_count, accuracy
                                );
                            }

                            // Memory estimate
                            let mem_estimate = row_count * 100; // rough estimate
                            println!();
                            println!("{}", "Resource Usage (estimated):".bold());
                            println!("  Memory: ~{} bytes", mem_estimate);
                            if row_count > 0 {
                                println!(
                                    "  Time per row: {:.3}us",
                                    (exec_time.as_secs_f64() * 1_000_000.0) / row_count as f64
                                );
                            }

                            // Show storage layer info
                            Self::print_storage_layer_info(db, query);
                        }
                        Err(e) => {
                            let exec_time = exec_start.elapsed();
                            println!();
                            println!(
                                "{}: Query execution failed after {:.3}ms",
                                "Error".red(),
                                exec_time.as_secs_f64() * 1000.0
                            );
                            println!("  {}", e);
                        }
                    }
                } else {
                    // For non-ANALYZE, still show storage layer capabilities
                    println!("{}", "-".repeat(80));
                    Self::print_storage_layer_info(db, query);
                }

                println!();
            }
            Err(e) => {
                println!("{}: Failed to generate explain output", "Error".red());
                println!("  {}", e);
            }
        }

        Ok(())
    }

    /// Print usage help for \explain command
    fn print_explain_usage() {
        eprintln!("{}", "Usage: \\explain [options] <SQL query>".bold());
        eprintln!();
        eprintln!("{}", "PostgreSQL-compatible options:".cyan());
        eprintln!("  analyze    - Execute the query and show actual statistics");
        eprintln!("  verbose    - Show additional detail");
        eprintln!("  costs      - Show cost estimates (default: true)");
        eprintln!("  buffers    - Show buffer usage (with ANALYZE)");
        eprintln!("  timing     - Show timing information (with ANALYZE)");
        eprintln!("  summary    - Show summary at end");
        eprintln!("  format <f> - Output format: text, json, yaml, tree");
        eprintln!();
        eprintln!("{}", "HeliosDB extensions:".cyan());
        eprintln!("  storage    - Show storage layer details (bloom filters, zone maps, compression)");
        eprintln!("  ai         - Enable AI-powered explanations");
        eprintln!("  why_not    - Show why optimizations weren't applied");
        eprintln!("  indexes    - Show index analysis");
        eprintln!("  stats      - Show table/column statistics");
        eprintln!();
        eprintln!("{}", "Examples:".cyan());
        eprintln!("  \\explain SELECT * FROM users");
        eprintln!("  \\explain analyze SELECT * FROM users WHERE id = 1");
        eprintln!("  \\explain verbose format json SELECT * FROM users");
        eprintln!("  \\explain storage SELECT * FROM orders");
        eprintln!("  \\explain analyze storage why_not SELECT * FROM orders WHERE amount > 100");
    }

    /// Execute EXPLAIN with full options support
    ///
    /// Uses ExplainPlanner with all HeliosDB extensions including storage features,
    /// AI explanations, Why-Not analysis, and multiple output formats.
    fn execute_explain_with_options(db: &EmbeddedDatabase, query: &str, options: &ExplainOptions) -> Result<()> {
        use std::time::Instant;

        // Build mode description
        let mut mode_parts = vec!["EXPLAIN"];
        if options.analyze {
            mode_parts.push("ANALYZE");
        }
        if options.verbose {
            mode_parts.push("VERBOSE");
        }
        if options.storage {
            mode_parts.push("STORAGE");
        }
        if options.ai {
            mode_parts.push("AI");
        }
        if options.why_not {
            mode_parts.push("WHY_NOT");
        }
        if options.format != ExplainFormatOption::Text {
            mode_parts.push(match options.format {
                ExplainFormatOption::Json => "FORMAT JSON",
                ExplainFormatOption::Yaml => "FORMAT YAML",
                ExplainFormatOption::Tree => "FORMAT TREE",
                ExplainFormatOption::Text => "FORMAT TEXT",
            });
        }
        let mode_name = mode_parts.join(" ");

        let col_lookup = |rel: &str| -> Option<Vec<String>> {
            db.storage
                .catalog()
                .get_table_schema(rel)
                .ok()
                .map(|s| s.columns.iter().map(|c| c.name.clone()).collect())
        };
        let desugared_cow = match super::pipe_syntax::desugar_if_pipe(query, true, Some(&col_lookup)) {
            Ok(sql) => sql,
            Err(msg) => {
                println!("{}: {msg}", "Error".red());
                return Ok(());
            }
        };
        let query: &str = desugared_cow.as_ref();

        println!("\n{}", format!("Query Execution Plan ({}):", mode_name).bold());
        println!("{}", "=".repeat(80));
        println!("{}: {}", "Query".dimmed(), query.cyan());
        println!();

        // 1. Parse the SQL query
        let parser = Parser::new();
        let statement = match parser.parse_one(query) {
            Ok(stmt) => stmt,
            Err(e) => {
                println!("{}: Failed to parse query", "Error".red());
                println!("  {}", e);
                return Ok(());
            }
        };

        // 2. Convert to logical plan using the catalog
        let catalog = db.storage.catalog();
        let planner = Planner::with_catalog(&catalog);
        let plan = match planner.statement_to_plan(statement) {
            Ok(p) => p,
            Err(e) => {
                println!("{}: Failed to create execution plan", "Error".red());
                println!("  {}", e);
                return Ok(());
            }
        };

        // 3. Create ExplainPlanner with appropriate mode and format
        let storage_arc = Arc::clone(&db.storage);
        let mode = options.to_explain_mode();
        let format = options.to_explain_format();

        let explain_planner = ExplainPlanner::new(mode, format).with_storage(storage_arc.clone());

        // 4. Generate execution plan explanation
        let explain_start = Instant::now();
        match explain_planner.explain(&plan) {
            Ok(mut output) => {
                let planning_time = explain_start.elapsed();

                // 5. Collect storage features if requested
                let storage_features = if options.storage {
                    match StorageFeatureCollector::collect(Some(&storage_arc), &plan) {
                        Ok(features) => features,
                        Err(e) => {
                            println!("{}: Failed to collect storage features: {}", "Warning".yellow(), e);
                            Vec::new()
                        }
                    }
                } else {
                    Vec::new()
                };

                // 6. If ANALYZE mode, execute the query and capture actual stats
                if options.analyze {
                    let exec_start = Instant::now();
                    match db.query(query, &[]) {
                        Ok(results) => {
                            let exec_time = exec_start.elapsed();
                            output.actual_rows = Some(results.len());
                            output.actual_time_ms = Some(exec_time.as_secs_f64() * 1000.0);
                        }
                        Err(e) => {
                            let exec_time = exec_start.elapsed();
                            output.actual_time_ms = Some(exec_time.as_secs_f64() * 1000.0);
                            output.execution_error = Some(format!("{}", e));
                        }
                    }
                }

                // 7. Format and print output based on format option
                match options.format {
                    ExplainFormatOption::Json => {
                        // JSON output
                        let json_output = Self::format_explain_json(&output, &storage_features, options);
                        println!("{}", json_output);
                    }
                    ExplainFormatOption::Yaml => {
                        // YAML output
                        let yaml_output = Self::format_explain_yaml(&output, &storage_features, options);
                        println!("{}", yaml_output);
                    }
                    ExplainFormatOption::Text | ExplainFormatOption::Tree => {
                        // Text/Tree output - use ExplainPlanner's format_output
                        let formatted = explain_planner.format_output(&output);
                        let mut combined_explain = formatted.clone();
                        if let Ok(rows) = db.query(&format!("EXPLAIN {query}"), &[]) {
                            for row in rows {
                                if let Some(crate::Value::String(s)) = row.values.first() {
                                    combined_explain.push('\n');
                                    combined_explain.push_str(s);
                                }
                            }
                        }
                        if let Some(banner) = super::dev_commands::render_fast_path_banner(&combined_explain) {
                            println!("{banner}");
                        }
                        print!("{}", formatted);

                        // Print execution results if ANALYZE
                        if options.analyze {
                            Self::print_analyze_results(&output, planning_time);
                        }

                        // Print storage features if requested
                        if options.storage && !storage_features.is_empty() {
                            let storage_text = format_storage_features_text(&storage_features);
                            print!("{}", storage_text);
                        }

                        // Print summary if requested
                        if options.summary {
                            Self::print_explain_summary(&output, options);
                        }

                        // Print storage layer info for non-ANALYZE mode
                        if !options.analyze && !options.storage {
                            println!("{}", "-".repeat(80));
                            Self::print_storage_layer_info(db, query);
                        }
                    }
                }

                println!();
            }
            Err(e) => {
                println!("{}: Failed to generate explain output", "Error".red());
                println!("  {}", e);
            }
        }

        Ok(())
    }

    /// Format EXPLAIN output as JSON
    fn format_explain_json(
        output: &crate::sql::explain::ExplainOutput,
        storage_features: &[crate::sql::explain_storage::StorageFeatureReport],
        options: &ExplainOptions,
    ) -> String {
        use serde_json::json;

        let mut result = serde_json::to_value(output).unwrap_or(json!({}));

        // Add storage features if present
        if options.storage && !storage_features.is_empty() {
            if let serde_json::Value::Object(ref mut map) = result {
                map.insert(
                    "storage_features".to_string(),
                    serde_json::to_value(storage_features).unwrap_or(json!([])),
                );
            }
        }

        // Add options summary
        if let serde_json::Value::Object(ref mut map) = result {
            map.insert(
                "options".to_string(),
                json!({
                    "analyze": options.analyze,
                    "verbose": options.verbose,
                    "format": format!("{:?}", options.format),
                    "costs": options.costs,
                    "storage": options.storage,
                    "ai": options.ai,
                    "why_not": options.why_not,
                    "indexes": options.indexes,
                    "statistics": options.statistics,
                }),
            );
        }

        serde_json::to_string_pretty(&result).unwrap_or_else(|_| "{}".to_string())
    }

    /// Format EXPLAIN output as YAML
    fn format_explain_yaml(
        output: &crate::sql::explain::ExplainOutput,
        storage_features: &[crate::sql::explain_storage::StorageFeatureReport],
        options: &ExplainOptions,
    ) -> String {
        let mut yaml_parts = Vec::new();

        // Main explain output
        if let Ok(yaml) = serde_yaml::to_string(output) {
            yaml_parts.push(yaml);
        }

        // Storage features
        if options.storage && !storage_features.is_empty() {
            yaml_parts.push("\n# Storage Features".to_string());
            if let Ok(yaml) = serde_yaml::to_string(storage_features) {
                yaml_parts.push(yaml);
            }
        }

        yaml_parts.join("\n")
    }

    /// Print ANALYZE execution results
    fn print_analyze_results(output: &crate::sql::explain::ExplainOutput, planning_time: std::time::Duration) {
        println!("{}", "-".repeat(80));
        println!("{}", "ACTUAL EXECUTION STATISTICS".bold());
        println!("{}", "-".repeat(80));

        if let Some(error) = &output.execution_error {
            println!("{}: {}", "Execution Error".red(), error);
        }

        if let Some(time_ms) = output.actual_time_ms {
            println!("  {} {:.3}ms", "Actual execution time:".green(), time_ms);
        }

        if let Some(rows) = output.actual_rows {
            println!("  {} {}", "Actual rows returned:".green(), rows.to_string().cyan());
        }

        println!(
            "  {} {:.3}ms",
            "Planning time:".dimmed(),
            planning_time.as_secs_f64() * 1000.0
        );

        // Show comparison with estimates
        if let Some(actual_rows) = output.actual_rows {
            let estimated_rows = output.total_rows;
            if estimated_rows > 0 {
                let accuracy = if actual_rows > 0 {
                    (1.0 - ((estimated_rows as f64 - actual_rows as f64).abs() / actual_rows as f64).min(1.0)) * 100.0
                } else {
                    0.0
                };
                println!();
                println!("{}", "Estimate Accuracy:".bold());
                println!(
                    "  Estimated rows: {} vs Actual rows: {} ({:.1}% accuracy)",
                    estimated_rows, actual_rows, accuracy
                );
            }
        }
    }

    /// Print EXPLAIN summary
    fn print_explain_summary(output: &crate::sql::explain::ExplainOutput, options: &ExplainOptions) {
        println!();
        println!("{}", "═".repeat(80));
        println!("{:^80}", "SUMMARY");
        println!("{}", "═".repeat(80));
        println!();

        // Comparison of estimates vs actuals
        if options.analyze {
            if let (Some(actual_rows), Some(actual_time)) = (output.actual_rows, output.actual_time_ms) {
                let row_accuracy = if output.total_rows > 0 {
                    (actual_rows as f64 / output.total_rows as f64) * 100.0
                } else {
                    100.0
                };

                println!("  Estimate Accuracy:");
                println!(
                    "    Rows: {} actual vs {} estimated ({:.1}%)",
                    actual_rows, output.total_rows, row_accuracy
                );
                println!("    Time: {:.3} ms", actual_time);
            }
        }

        // Warnings
        if !output.warnings.is_empty() {
            println!();
            println!("  {}", "Warnings:".yellow());
            for warning in &output.warnings {
                println!("    - {}", warning);
            }
        }

        // Suggestions
        if !output.suggestions.is_empty() {
            println!();
            println!("  {}", "Suggestions:".cyan());
            for suggestion in &output.suggestions {
                println!("    - {}", suggestion);
            }
        }
    }

    /// Print storage layer information relevant to the query
    fn print_storage_layer_info(db: &EmbeddedDatabase, query: &str) {
        let query_upper = query.to_uppercase();

        // Extract table name if present
        let table_name = if let Some(from_idx) = query_upper.find("FROM") {
            let after_from = &query[from_idx + 5..];
            after_from
                .split_whitespace()
                .next()
                .map(|s| s.trim_end_matches([',', ';']))
        } else {
            None
        };

        println!();
        println!("{}", "Storage Layer Capabilities:".bold());

        // Show predicate pushdown capabilities
        println!(
            "  {}: {}",
            "Predicate Pushdown".cyan(),
            if query_upper.contains("WHERE") {
                "Active".green()
            } else {
                "Not applicable".dimmed()
            }
        );

        // Check for bloom filters and zone maps
        let has_equality = query_upper.contains(" = ");
        let has_range = query_upper.contains(" > ")
            || query_upper.contains(" < ")
            || query_upper.contains(" >= ")
            || query_upper.contains(" <= ")
            || query_upper.contains(" BETWEEN ");

        if has_equality {
            println!(
                "  {}: {}",
                "Bloom Filter".cyan(),
                "Eligible for equality predicates".green()
            );
        }
        if has_range {
            println!("  {}: {}", "Zone Maps".cyan(), "Eligible for range predicates".green());
        }

        // SIMD filtering
        println!("  {}: {}", "SIMD Filtering".cyan(), "Enabled".green());

        // Check for LIMIT clause for early termination
        if query_upper.contains("LIMIT") {
            println!("  {}: {}", "Early Termination".cyan(), "Active (LIMIT clause)".green());
        }

        // Check for projection pushdown (SELECT specific columns vs *)
        let has_star = query_upper.contains("SELECT *") || query_upper.contains("SELECT  *");
        println!(
            "  {}: {}",
            "Projection Pushdown".cyan(),
            if has_star {
                "Not used (SELECT *)".yellow()
            } else {
                "Active (column pruning)".green()
            }
        );

        // Show compression info if we have a table name
        if let Some(tname) = table_name {
            println!();
            println!("{}: {}", "Table".bold(), tname.cyan());

            // Try to get table statistics
            let catalog = db.storage.catalog();
            if let Ok(Some(stats)) = catalog.get_table_statistics(tname) {
                println!("  Row count: {}", stats.row_count);
                println!("  Avg row size: {} bytes", stats.avg_row_size);
                println!("  Total size: {} bytes", stats.total_size);
            }

            // Note: Custom compression was removed in favor of RocksDB's built-in LZ4 compression.
            // Compression statistics are not available separately - compression is automatic.
        }

        // Index usage info
        println!();
        println!("{}", "Index Analysis:".bold());
        if let Some(tname) = table_name {
            // Check if there are vector indexes on the table
            let mut found_indexes = false;

            // Look for vector indexes using the vector index manager
            let vector_indexes = db.storage.vector_indexes();
            let all_metadata = vector_indexes.list_all_metadata();
            for idx in all_metadata.iter().filter(|i| i.table_name == tname) {
                found_indexes = true;
                let idx_type_str = match &idx.index_type {
                    crate::storage::VectorIndexType::Standard(_) => "HNSW",
                    crate::storage::VectorIndexType::Quantized(_) => "Quantized HNSW",
                    crate::storage::VectorIndexType::Persistent(cfg) => {
                        if cfg.pq_enabled {
                            "Persistent Quantized HNSW"
                        } else {
                            "Persistent HNSW"
                        }
                    }
                };
                println!(
                    "  Vector Index: {} on {}.{} ({})",
                    idx.name.cyan(),
                    idx.table_name,
                    idx.column_name,
                    idx_type_str
                );
            }

            if !found_indexes {
                println!("  {}", "No indexes found on this table".dimmed());
                if query_upper.contains("WHERE") {
                    println!(
                        "  {}",
                        "Suggestion: Consider adding an index on filtered columns".yellow()
                    );
                }
            }
        } else {
            println!("  {}", "N/A (no table reference)".dimmed());
        }

        // Join strategy info
        if query_upper.contains("JOIN") {
            println!();
            println!("{}", "Join Strategy:".bold());
            if query_upper.contains("INNER JOIN") || query_upper.contains("JOIN") {
                println!(
                    "  Strategy: {} (build on smaller table, probe larger)",
                    "Hash Join".cyan()
                );
            }
            if query_upper.contains("LEFT JOIN") || query_upper.contains("LEFT OUTER JOIN") {
                println!("  Strategy: {} with build on right table", "Hash Join".cyan());
            }
            if query_upper.contains("RIGHT JOIN") || query_upper.contains("RIGHT OUTER JOIN") {
                println!("  Strategy: {} with build on left table", "Hash Join".cyan());
            }
            println!("  {}", "Note: Merge Join available if inputs are pre-sorted".dimmed());
        }
    }

    /// Format storage bytes into human-readable string
    fn format_storage(bytes: u64) -> String {
        if bytes == u64::MAX {
            "Unlimited".to_string()
        } else if bytes >= 1024 * 1024 * 1024 * 1024 {
            format!("{} TB", bytes / 1024 / 1024 / 1024 / 1024)
        } else if bytes >= 1024 * 1024 * 1024 {
            format!("{} GB", bytes / 1024 / 1024 / 1024)
        } else if bytes >= 1024 * 1024 {
            format!("{} MB", bytes / 1024 / 1024)
        } else if bytes >= 1024 {
            format!("{} KB", bytes / 1024)
        } else {
            format!("{} B", bytes)
        }
    }

    /// Print plan command help
    fn print_plan_help() {
        eprintln!("{}", "Plan Commands:".bold());
        eprintln!("  {} - List all plans", "\\tenant plans".cyan());
        eprintln!("  {} - Show plan details", "\\tenant plan info <id>".cyan());
        eprintln!(
            "  {} - Create plan (ID auto-generated)",
            "\\tenant plan create <name> <tier> <storage_mb> <conn> <qps>".cyan()
        );
        eprintln!("  {} - Edit plan", "\\tenant plan edit <id> <field> <value>".cyan());
        eprintln!("  {} - Enable plan", "\\tenant plan enable <id>".cyan());
        eprintln!("  {} - Disable plan", "\\tenant plan disable <id>".cyan());
        eprintln!("  {} - Delete plan", "\\tenant plan delete <id>".cyan());
        eprintln!(
            "  {} - Assign tenant to plan",
            "\\tenant plan <tenant> <plan_id>".cyan()
        );
        eprintln!("  {} - Real-time usage with HWM/Avg", "\\tenant usage [name]".cyan());
    }

    /// Create ASCII progress bar
    fn progress_bar(percentage: f64, width: usize) -> String {
        let filled = ((percentage / 100.0) * width as f64).round() as usize;
        let filled = filled.min(width);
        let empty = width - filled;

        let bar_char = if percentage > 90.0 {
            "█".red()
        } else if percentage > 70.0 {
            "█".yellow()
        } else {
            "█".green()
        };

        format!(
            "[{}{}]",
            bar_char.to_string().repeat(filled),
            "░".dimmed().to_string().repeat(empty)
        )
    }
}

/// Result of executing a meta command
#[derive(Debug)]
pub enum MetaCommandResult {
    /// Continue REPL
    Continue,
    /// Quit REPL
    Quit,
    /// Toggle timing (new state)
    ToggleTiming(bool),
    /// Switch to branch (branch name)
    SwitchBranch(String),
    /// Toggle LSN display (new state)
    ToggleLsn(bool),
    /// Toggle Pipe SQL (`|>`, FROM-first) mode
    SetPipeMode(bool),
    /// Configuration was reloaded (new config)
    ConfigReloaded(super::ReplConfig),
}
