//! The server's audit log: one process-wide [`ChainWriter`] the listeners
//! append to when `[audit] enabled = true`.
//!
//! A server installs it at start ([`install`]) and may replace or remove it
//! while running (a configuration reload calls [`install`] again, or
//! [`uninstall`]). Nothing is recorded while no sink is installed, so an
//! embedded handle and the tests that do not ask for it pay one atomic load.
//!
//! What is recorded, and when:
//!
//! * `connection`: a login that succeeded (listener and authentication
//!   method), one that failed (with the reason), a disconnect, `SET ROLE`.
//! * `admin`: every decision of the administrator rule
//!   ([`crate::admin::refusal_message`]): granted or refused (42501). It is
//!   written, and fsynced, before the statement runs; with
//!   `on_error = "refuse"` a failed write refuses the statement.
//! * `[audit] tables` narrows `write` and `read` records only; `[audit]
//!   roles` narrows every class.
//! * `ddl`, `role`, `write`, `read`: one record per statement after it ran,
//!   with its outcome ("ok" or the SQLSTATE) and the rows it affected. For
//!   the synchronous classes (ddl, role) the log is checked writable before
//!   the statement runs ([`preflight`]): with `on_error = "refuse"` a log
//!   that cannot be written refuses the statement; the record itself is
//!   fsynced before the session reads its next statement.

use super::chain::{AuditEntry, ChainWriter, EventClass, OnError};
use super::AuditConfig;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

/// The installed log and the filters the writer does not apply itself.
pub struct AuditSink {
    writer: ChainWriter,
    dir: PathBuf,
    node: String,
    roles: Vec<String>,
    tables: Vec<String>,
    on_error: OnError,
    log_ai_content: bool,
}

static INSTALLED: AtomicBool = AtomicBool::new(false);
static SINK: RwLock<Option<Arc<AuditSink>>> = RwLock::new(None);
/// Records written and failures since the process started (across
/// reinstalls): what `/metrics` reports.
static WRITTEN: AtomicU64 = AtomicU64::new(0);
static FAILURES: AtomicU64 = AtomicU64::new(0);

/// Install (or replace) the log from `cfg`; with `enabled = false` remove it.
/// Returns whether a log is installed afterwards. An error leaves the
/// previous sink in place.
pub fn install(cfg: &AuditConfig, data_dir: Option<&Path>, node: &str) -> io::Result<bool> {
    if !cfg.enabled {
        uninstall();
        return Ok(false);
    }
    let Some(chain) = cfg.chain_config(data_dir) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "[audit] enabled = true needs [audit] log_path when the server has no data directory",
        ));
    };
    let mut slot = SINK.write().map_err(|_| io::Error::other("audit sink lock poisoned"))?;
    if let Some(old) = slot.as_ref() {
        let _ = old.writer.flush();
    }
    let dir = chain.dir.clone();
    let on_error = chain.on_error;
    let writer = ChainWriter::open(chain)?;
    let sink = Arc::new(AuditSink {
        writer,
        dir,
        node: node.to_string(),
        roles: cfg.roles.clone(),
        tables: cfg.tables.iter().map(|t| t.to_ascii_lowercase()).collect(),
        on_error,
        log_ai_content: cfg.log_ai_content,
    });
    *slot = Some(sink);
    INSTALLED.store(true, Ordering::Release);
    Ok(true)
}

/// Remove the installed log (flushing it first).
pub fn uninstall() {
    if let Ok(mut slot) = SINK.write() {
        if let Some(old) = slot.take() {
            let _ = old.writer.flush();
        }
        INSTALLED.store(false, Ordering::Release);
    }
}

/// The installed log, if any.
pub fn active() -> Option<Arc<AuditSink>> {
    if !INSTALLED.load(Ordering::Acquire) {
        return None;
    }
    SINK.read().ok().and_then(|slot| slot.clone())
}

/// The segment directory of the installed log.
pub fn active_dir() -> Option<PathBuf> {
    active().map(|s| s.dir.clone())
}

/// (records written, write failures) since the process started.
pub fn counters() -> (u64, u64) {
    (WRITTEN.load(Ordering::Relaxed), FAILURES.load(Ordering::Relaxed))
}

/// Who a record is about.
#[derive(Debug, Clone, Default)]
pub struct Context {
    /// Session (backend) id.
    pub session: u64,
    /// Role of the session.
    pub role: String,
    /// Client address.
    pub client: String,
    /// Database name.
    pub database: String,
    /// Branch name.
    pub branch: String,
}

/// `sql` with its comments (`-- …`, `/* … */`, nested) replaced by a space,
/// so that a keyword is read as a keyword wherever a comment sits
/// (`DROP/**/TABLE t`). Quoted text is left as it is.
fn strip_comments(sql: &str) -> std::borrow::Cow<'_, str> {
    if !sql.contains("--") && !sql.contains("/*") {
        return std::borrow::Cow::Borrowed(sql);
    }
    let chars: Vec<char> = sql.chars().collect();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    while let Some(&c) = chars.get(i) {
        match c {
            '\'' | '"' => {
                out.push(c);
                i += 1;
                while let Some(&n) = chars.get(i) {
                    out.push(n);
                    i += 1;
                    if n == c {
                        if chars.get(i) == Some(&c) {
                            out.push(c);
                            i += 1;
                        } else {
                            break;
                        }
                    }
                }
            }
            '-' if chars.get(i + 1) == Some(&'-') => {
                while chars.get(i).is_some_and(|n| *n != '\n') {
                    i += 1;
                }
                out.push(' ');
            }
            '/' if chars.get(i + 1) == Some(&'*') => {
                let mut depth = 0_usize;
                loop {
                    match (chars.get(i), chars.get(i + 1)) {
                        (Some('/'), Some('*')) => {
                            depth += 1;
                            i += 2;
                        }
                        (Some('*'), Some('/')) => {
                            depth = depth.saturating_sub(1);
                            i += 2;
                            if depth == 0 {
                                break;
                            }
                        }
                        (Some(_), _) => i += 1,
                        (None, _) => break,
                    }
                }
                out.push(' ');
            }
            _ => {
                out.push(c);
                i += 1;
            }
        }
    }
    std::borrow::Cow::Owned(out)
}

/// The class of `sql` when the installed log records statements of that
/// class; `None` when no log is installed, the statement is one the log never
/// records, or its class is not in `[audit] events`. This is what a listener
/// asks before it does any work for a record.
pub fn recorded_class(sql: &str) -> Option<EventClass> {
    let sink = active()?;
    classify(sql).filter(|class| sink.writer.wants(Some(*class)))
}

/// The class of `sql` for the audit log; `None` for statements the log
/// never records (transaction control, `SET` of a parameter, empty).
pub fn classify(sql: &str) -> Option<EventClass> {
    let sql = strip_comments(sql);
    let mut words = sql
        .split(|c: char| c.is_whitespace() || c == '(' || c == ';')
        .filter(|w| !w.is_empty())
        .map(str::to_ascii_uppercase);
    let first = words.next()?;
    match first.as_str() {
        "GRANT" | "REVOKE" | "REASSIGN" => Some(EventClass::Role),
        "CREATE" | "ALTER" | "DROP" => {
            // The object word, past the modifiers PostgreSQL allows before it
            // (`CREATE OR REPLACE`, `DROP … IF EXISTS` comes after it).
            let object = words
                .find(|w| {
                    !matches!(
                        w.as_str(),
                        "OR" | "REPLACE" | "UNIQUE" | "TEMP" | "TEMPORARY" | "GLOBAL" | "LOCAL" | "UNLOGGED"
                    )
                })
                .unwrap_or_default();
            match object.as_str() {
                // `ALTER DEFAULT PRIVILEGES`, `DROP OWNED BY`.
                "ROLE" | "USER" | "GROUP" | "POLICY" | "DEFAULT" | "OWNED" => Some(EventClass::Role),
                "SYSTEM" => Some(EventClass::Admin),
                _ => Some(EventClass::Ddl),
            }
        }
        "TRUNCATE" | "COMMENT" | "RENAME" | "REINDEX" => Some(EventClass::Ddl),
        "BACKUP" | "RESTORE" | "SWITCHOVER" | "KILL" | "VACUUM" | "CHECKPOINT" => Some(EventClass::Admin),
        "SET" | "RESET" => {
            let second = words.next().unwrap_or_default();
            let third = words.next().unwrap_or_default();
            match second.as_str() {
                "ROLE" => Some(EventClass::Connection),
                "PASSWORD" => Some(EventClass::Role),
                "SESSION" if third == "AUTHORIZATION" => Some(EventClass::Connection),
                _ => None,
            }
        }
        "USE" => {
            let second = words.next().unwrap_or_default();
            (second == "BRANCH").then_some(EventClass::Connection)
        }
        "MERGE" => {
            let second = words.next().unwrap_or_default();
            if matches!(second.as_str(), "BRANCH" | "DATABASE") {
                Some(EventClass::Ddl)
            } else {
                Some(EventClass::Write)
            }
        }
        // `CALL`, `DO` and a SQL-level `EXECUTE` run statements this function
        // does not see: they are recorded as writes, never passed over.
        "INSERT" | "UPDATE" | "DELETE" | "COPY" | "UPSERT" | "REPLACE" | "CALL" | "DO" | "EXECUTE" => {
            Some(EventClass::Write)
        }
        "SELECT" | "WITH" | "VALUES" | "TABLE" | "SHOW" | "EXPLAIN" => Some(EventClass::Read),
        _ => None,
    }
}

/// Table-like names a statement mentions: the word after FROM, JOIN, INTO,
/// UPDATE, TABLE, ON and the object word of CREATE/ALTER/DROP. Lower-cased,
/// quotes and schema qualifiers kept as written.
pub fn objects(sql: &str) -> Vec<String> {
    const BEFORE: [&str; 9] = [
        "FROM", "JOIN", "INTO", "UPDATE", "TABLE", "ON", "VIEW", "INDEX", "EXISTS",
    ];
    let sql = strip_comments(sql);
    let words: Vec<&str> = sql
        .split(|c: char| c.is_whitespace() || c == '(' || c == ')' || c == ',' || c == ';')
        .filter(|w| !w.is_empty())
        .collect();
    let mut out: Vec<String> = Vec::new();
    for pair in words.windows(2) {
        let [kw, name] = pair else {
            continue;
        };
        let (kw, name) = (kw.to_ascii_uppercase(), *name);
        if !BEFORE.contains(&kw.as_str()) {
            continue;
        }
        let upper = name.to_ascii_uppercase();
        if matches!(
            upper.as_str(),
            "IF" | "NOT" | "EXISTS" | "ONLY" | "SELECT" | "CONCURRENTLY"
        ) {
            continue;
        }
        let name = name.trim_matches('"').to_ascii_lowercase();
        if !name.is_empty() && !out.contains(&name) {
            out.push(name);
        }
    }
    out
}

impl AuditSink {
    fn selected(&self, ctx: &Context, objects: &[String], class: EventClass) -> bool {
        if !self.roles.is_empty() && !self.roles.iter().any(|r| r == &ctx.role) {
            return false;
        }
        // `[audit] tables` narrows the data statements only: a schema, role
        // or administrator statement is recorded whatever it names.
        if matches!(class, EventClass::Write | EventClass::Read) && !self.tables.is_empty() {
            let bare = |o: &String| o.rsplit('.').next().unwrap_or(o).to_string();
            return objects
                .iter()
                .any(|o| self.tables.contains(o) || self.tables.contains(&bare(o)));
        }
        true
    }

    fn append(&self, entry: AuditEntry) -> io::Result<()> {
        let before = self.writer.failures();
        let result = self.writer.append(entry);
        if self.writer.failures() != before {
            FAILURES.fetch_add(1, Ordering::Relaxed);
        } else if result.is_ok() {
            WRITTEN.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    fn entry(&self, ctx: &Context, class: EventClass) -> AuditEntry {
        AuditEntry {
            node: self.node.clone(),
            session: ctx.session,
            role: ctx.role.clone(),
            client: ctx.client.clone(),
            database: ctx.database.clone(),
            branch: ctx.branch.clone(),
            class: Some(class),
            ..AuditEntry::default()
        }
    }
}

/// With `on_error = "refuse"`, whether a statement of `class` may run: the
/// log of a synchronous class must be writable. `Ok` when no log is
/// installed, the class is not synchronous or not recorded.
pub fn preflight(class: Option<EventClass>) -> io::Result<()> {
    let (Some(sink), Some(class)) = (active(), class) else {
        return Ok(());
    };
    if !class.is_synchronous() || sink.on_error != OnError::Refuse {
        return Ok(());
    }
    sink.writer.flush().map_err(|e| {
        FAILURES.fetch_add(1, Ordering::Relaxed);
        io::Error::other(format!("audit log is not writable, statement refused: {e}"))
    })
}

/// Record one statement after it ran. `outcome` is "ok" or the SQLSTATE.
/// The error (only with `on_error = "refuse"`) is the caller's to report.
pub fn record_statement(ctx: &Context, sql: &str, outcome: &str, rows: u64) -> io::Result<()> {
    let Some(sink) = active() else {
        return Ok(());
    };
    let Some(class) = classify(sql).filter(|class| sink.writer.wants(Some(*class))) else {
        return Ok(());
    };
    let objects = objects(sql);
    if !sink.selected(ctx, &objects, class) {
        return Ok(());
    }
    let mut entry = sink.entry(ctx, class);
    entry.statement = sql.trim().to_string();
    entry.objects = objects;
    entry.outcome = outcome.to_string();
    entry.rows = rows;
    sink.append(entry)
}

/// Record a connection event: `event` is "connect", "disconnect" or
/// "login failed"; `detail` carries the listener and authentication method
/// or the failure reason; `outcome` is "ok" or the SQLSTATE.
pub fn record_connection(ctx: &Context, event: &str, detail: &str, outcome: &str) -> io::Result<()> {
    let Some(sink) = active() else {
        return Ok(());
    };
    if !sink.writer.wants(Some(EventClass::Connection)) || !sink.selected(ctx, &[], EventClass::Connection) {
        return Ok(());
    }
    let mut entry = sink.entry(ctx, EventClass::Connection);
    entry.statement = if detail.is_empty() {
        event.to_string()
    } else {
        format!("{event}: {detail}")
    };
    entry.outcome = outcome.to_string();
    sink.append(entry)
}

/// Record a decision of the administrator rule (before the statement runs).
pub fn record_admin(ctx: &Context, action: &str, refused: bool) -> io::Result<()> {
    let Some(sink) = active() else {
        return Ok(());
    };
    if !sink.writer.wants(Some(EventClass::Admin)) || !sink.selected(ctx, &[], EventClass::Admin) {
        return Ok(());
    }
    let mut entry = sink.entry(ctx, EventClass::Admin);
    entry.statement = action.to_string();
    entry.outcome = if refused { "42501" } else { "ok" }.to_string();
    sink.append(entry)
}

/// Record one AI model invocation (`provider`, `model`, `role`, token counts).
/// Prompt and model output are omitted unless `[audit] log_ai_content = true`.
#[allow(clippy::too_many_arguments)]
pub fn record_ai_call(
    ctx: &Context,
    op: &str,
    provider: &str,
    model: &str,
    prompt_tokens: u64,
    completion_tokens: u64,
    content: Option<(&str, &str)>,
    outcome: &str,
) -> io::Result<()> {
    let Some(sink) = active() else {
        return Ok(());
    };
    if !sink.selected(ctx, &[], EventClass::Ai) {
        return Ok(());
    }
    let mut entry = sink.entry(ctx, EventClass::Ai);
    entry.objects = vec![provider.to_string(), model.to_string()];
    entry.rows = prompt_tokens.saturating_add(completion_tokens);
    entry.outcome = outcome.to_string();
    entry.statement = match content.filter(|_| sink.log_ai_content) {
        Some((prompt, output)) => format!(
            "ai.{op} provider={provider} model={model} prompt_tokens={prompt_tokens} completion_tokens={completion_tokens} prompt={prompt:?} output={output:?}"
        ),
        None => format!(
            "ai.{op} provider={provider} model={model} prompt_tokens={prompt_tokens} completion_tokens={completion_tokens}"
        ),
    };
    sink.append(entry)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn classes() {
        assert_eq!(classify("create table t (a int)"), Some(EventClass::Ddl));
        assert_eq!(classify("CREATE ROLE r"), Some(EventClass::Role));
        assert_eq!(classify("create or replace policy p on t"), Some(EventClass::Role));
        assert_eq!(classify("GRANT SELECT ON t TO r"), Some(EventClass::Role));
        assert_eq!(classify("SET ROLE r"), Some(EventClass::Connection));
        assert_eq!(classify("set search_path = x"), None);
        assert_eq!(classify("insert into t values (1)"), Some(EventClass::Write));
        assert_eq!(classify("select 1"), Some(EventClass::Read));
        assert_eq!(classify("BEGIN"), None);
        assert_eq!(classify("CREATE UNIQUE INDEX i ON t (a)"), Some(EventClass::Ddl));
        assert_eq!(classify("SET SESSION AUTHORIZATION r"), Some(EventClass::Connection));
        // A comment does not hide a statement or its class.
        assert_eq!(classify("DROP/**/TABLE t"), Some(EventClass::Ddl));
        assert_eq!(classify("create /* x */ role r -- y"), Some(EventClass::Role));
        assert_eq!(
            classify("/* a /* nested */ b */ GRANT ALL ON t TO r"),
            Some(EventClass::Role)
        );
        assert_eq!(classify("select '--' , 1"), Some(EventClass::Read));
        assert_eq!(
            classify("ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO r"),
            Some(EventClass::Role)
        );
        assert_eq!(classify("CALL p()"), Some(EventClass::Write));
        assert_eq!(classify("EXECUTE stmt(1)"), Some(EventClass::Write));
    }

    #[test]
    fn object_names() {
        assert_eq!(objects("select * from T join u on T.a = u.a"), vec!["t", "u", "t.a"]);
        assert_eq!(objects("DROP TABLE IF EXISTS s.x"), vec!["s.x"]);
        assert_eq!(objects("insert into \"Orders\"(a) values (1)"), vec!["orders"]);
        assert_eq!(objects("select * from /* c */ t -- from u"), vec!["t"]);
    }
}
