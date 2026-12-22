//! The principal of an MCP server: every tool call runs as one database role,
//! inside a dedicated database `SessionId` and the limits of its MCP session.
//!
//! An MCP server instance is bound to a role (`mcp serve --role <name>` on
//! stdio, a bearer token mapped to a role on the HTTP mount). Each tool call
//! is admitted against the session's and role's caps (call count, concurrency,
//! sliding-window rate limit), bound to its database `SessionId` and pinned
//! role ([`crate::privileges::request::pin_account`]), and executed through
//! `execute_for_session` / `query_for_session` so grants, row-level security,
//! `row_security`, statement timeouts, and read-only transactions apply
//! identically to wire clients.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;

use super::governed::{self, Caps, GovError, StatementPolicy};
use super::rate_limit::{self, RoleCallPermit, RoleLimitRefusal, SlidingWindowLimiter};
use super::session_branch::{self, SessionBranchInfo};
use super::tools::ToolOutcome;
use crate::session::{IsolationLevel, SessionId};
use crate::{EmbeddedDatabase, Error, Tuple, Value};

/// Per-session call and concurrency limits of an MCP session.
#[derive(Debug, Clone, Copy, Default)]
pub struct SessionLimits {
    /// Maximum tool calls over the session's life.
    pub max_calls: Option<u64>,
    /// Maximum tool calls running at once.
    pub max_concurrent: Option<usize>,
}

/// Quotas governing per-session isolated branches (`session_open` / `auto`).
#[derive(Debug, Clone, Copy, Default)]
pub struct BranchQuotas {
    /// Maximum live non-expired `_mcp_*` branches for one role (`None` = unlimited).
    pub max_branches_per_role: Option<usize>,
    /// Maximum storage bytes allowed in a session branch before merge (`None` = unlimited).
    pub max_branch_bytes: Option<u64>,
    /// Default expiry TTL in milliseconds for newly opened session branches.
    pub session_branch_ttl_ms: Option<u64>,
}

/// Programmatic MCP server governance configuration (extends `[mcp]` TOML config).
#[derive(Debug, Clone, Default)]
pub struct McpServerConfig {
    pub role: Option<String>,
    pub allow_superuser: bool,
    pub allow_batches: bool,
    pub caps: Caps,
    pub limits: SessionLimits,
    pub statement_timeout_ms: Option<u64>,
    pub rate_limit_per_minute: Option<u32>,
    pub branch_quotas: BranchQuotas,
    pub auto_session_branch: bool,
    pub proposal_by_default: bool,
    pub tokens: Vec<crate::config::McpTokenConfig>,
    pub roles: BTreeMap<String, crate::config::McpRoleConfig>,
}

impl McpServerConfig {
    /// Build from `[mcp]` TOML configuration.
    #[must_use]
    pub fn from_mcp_config(cfg: &crate::config::McpConfig) -> Self {
        let defaults = Caps::default();
        Self {
            role: None,
            allow_superuser: cfg.allow_superuser,
            allow_batches: cfg.allow_batches,
            caps: Caps {
                max_rows: cfg.max_rows.unwrap_or(defaults.max_rows),
                max_bytes: cfg.max_bytes.unwrap_or(defaults.max_bytes),
            },
            limits: SessionLimits {
                max_calls: cfg.max_calls,
                max_concurrent: cfg.max_concurrent,
            },
            statement_timeout_ms: cfg.statement_timeout_ms,
            rate_limit_per_minute: cfg.rate_limit_per_minute,
            branch_quotas: BranchQuotas {
                max_branches_per_role: cfg.max_branches_per_role.or(Some(16)),
                max_branch_bytes: cfg.max_branch_bytes,
                session_branch_ttl_ms: cfg.session_branch_ttl_ms,
            },
            auto_session_branch: cfg.auto_session_branch,
            proposal_by_default: cfg.proposal_by_default,
            tokens: cfg.tokens.clone(),
            roles: cfg.roles.clone(),
        }
    }
}

/// One MCP session: who it runs as, its database `SessionId` per engine, what
/// it may do, its rate/timeout/branch limits, and its counters.
#[derive(Debug)]
pub struct McpSession {
    id: String,
    role: Option<Arc<str>>,
    allow_superuser: bool,
    policy: StatementPolicy,
    caps: Caps,
    limits: SessionLimits,
    statement_timeout_ms: Option<u64>,
    rate_limiter: Option<SlidingWindowLimiter>,
    branch_quotas: BranchQuotas,
    auto_session_branch: bool,
    proposal_by_default: bool,
    db_sessions: Mutex<BTreeMap<u64, SessionId>>,
    active_branch: Mutex<Option<SessionBranchInfo>>,
    calls: AtomicU64,
    running: AtomicUsize,
    refused: AtomicU64,
}

/// Why a role cannot serve MCP.
fn role_refusal(message: String) -> GovError {
    GovError {
        code: "role_refused",
        sqlstate: "28000",
        message,
    }
}

/// Check that `role` may run an MCP server: a role in the catalog, with
/// LOGIN, and not a superuser unless `allow_superuser`.
///
/// # Errors
/// A refusal naming the reason; meant for the operator (server start), not
/// for an agent.
pub fn check_role(db: &EmbeddedDatabase, role: &str, allow_superuser: bool) -> Result<(), GovError> {
    if role.is_empty() {
        return Err(role_refusal("MCP needs a role: none was given".into()));
    }
    if crate::storage::is_reserved_role_name(role) {
        return Err(role_refusal(format!(
            "role \"{role}\" is reserved and cannot serve MCP"
        )));
    }
    let snapshot = crate::privileges::catalog::snapshot(&db.storage)
        .map_err(|e| role_refusal(format!("the role catalog cannot be read: {e}")))?;
    let Some(record) = snapshot.role(role) else {
        return Err(role_refusal(format!("role \"{role}\" does not exist")));
    };
    if !record.rolcanlogin {
        return Err(role_refusal(format!("role \"{role}\" does not have LOGIN")));
    }
    if record.rolsuper && !allow_superuser {
        return Err(role_refusal(format!(
            "role \"{role}\" is a superuser; set [mcp] allow_superuser = true to serve MCP as it"
        )));
    }
    Ok(())
}

impl McpSession {
    /// A session of `role`. `None` is the legacy unbound session (the
    /// embedded API): it runs as the caller's own identity.
    #[must_use]
    pub fn new(role: Option<&str>) -> Self {
        Self {
            id: uuid::Uuid::new_v4().simple().to_string(),
            role: role.filter(|r| !r.is_empty()).map(Arc::from),
            allow_superuser: false,
            policy: StatementPolicy::allow_all(),
            caps: Caps::default(),
            limits: SessionLimits::default(),
            statement_timeout_ms: None,
            rate_limiter: None,
            branch_quotas: BranchQuotas {
                max_branches_per_role: Some(16),
                max_branch_bytes: None,
                session_branch_ttl_ms: None,
            },
            auto_session_branch: false,
            proposal_by_default: false,
            db_sessions: Mutex::new(BTreeMap::new()),
            active_branch: Mutex::new(None),
            calls: AtomicU64::new(0),
            running: AtomicUsize::new(0),
            refused: AtomicU64::new(0),
        }
    }

    #[must_use]
    pub fn with_allow_superuser(mut self, allow: bool) -> Self {
        self.allow_superuser = allow;
        self
    }

    #[must_use]
    pub fn with_policy(mut self, policy: StatementPolicy) -> Self {
        self.policy = policy;
        self
    }

    #[must_use]
    pub fn with_caps(mut self, caps: Caps) -> Self {
        self.caps = caps;
        self
    }

    #[must_use]
    pub fn with_limits(mut self, limits: SessionLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Cap per-statement execution time in milliseconds on this session's `SessionId`.
    #[must_use]
    pub fn with_statement_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.statement_timeout_ms = Some(timeout_ms);
        self
    }

    /// Sliding-window rate limit (`max_calls` per 60-second sliding window).
    #[must_use]
    pub fn with_rate_limit_per_minute(mut self, rpm: u32) -> Self {
        self.rate_limiter = Some(SlidingWindowLimiter::per_minute(rpm));
        self
    }

    /// Sliding-window rate limit with an explicit window duration.
    #[must_use]
    pub fn with_rate_limit(mut self, max_calls: u32, window: Duration) -> Self {
        self.rate_limiter = Some(SlidingWindowLimiter::new(max_calls, window));
        self
    }

    /// Configure per-role live branch count and byte quotas for `session_open`.
    #[must_use]
    pub fn with_branch_quotas(mut self, quotas: BranchQuotas) -> Self {
        self.branch_quotas = quotas;
        self
    }

    /// Maximum live session branches allowed for this session's role.
    #[must_use]
    pub fn with_max_branches_per_role(mut self, max_branches: usize) -> Self {
        self.branch_quotas.max_branches_per_role = Some(max_branches);
        self
    }

    /// Automatically open an isolated `_mcp_*` branch on first database tool call.
    #[must_use]
    pub fn with_auto_session_branch(mut self, auto: bool) -> Self {
        self.auto_session_branch = auto;
        self
    }

    #[must_use]
    pub fn with_proposal_by_default(mut self, enabled: bool) -> Self {
        self.proposal_by_default = enabled;
        self
    }

    /// The session id (also the correlation scope of its calls).
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The role the session runs as, if bound.
    #[must_use]
    pub fn role(&self) -> Option<&str> {
        self.role.as_deref()
    }

    #[must_use]
    pub fn policy(&self) -> &StatementPolicy {
        &self.policy
    }

    #[must_use]
    pub fn caps(&self) -> Caps {
        self.caps
    }

    #[must_use]
    pub fn limits(&self) -> SessionLimits {
        self.limits
    }

    #[must_use]
    pub fn branch_quotas(&self) -> BranchQuotas {
        self.branch_quotas
    }

    #[must_use]
    pub fn auto_session_branch(&self) -> bool {
        self.auto_session_branch
    }

    #[must_use]
    pub fn proposal_by_default(&self) -> bool {
        self.proposal_by_default
    }

    /// Currently open governed session branch, if any.
    #[must_use]
    pub fn active_branch_info(&self) -> Option<SessionBranchInfo> {
        match self.active_branch.lock() {
            Ok(g) => g.clone(),
            Err(p) => p.into_inner().clone(),
        }
    }

    /// Bind this MCP session (and its underlying database `SessionId`) to `info`.
    ///
    /// # Errors
    /// Returns an engine error if binding the database session to `info.branch` fails.
    pub fn set_active_branch(&self, db: &EmbeddedDatabase, info: SessionBranchInfo) -> crate::Result<()> {
        let sid = self.ensure_db_session(db)?;
        if let Ok(lock) = db.session_manager.get_session(sid) {
            let scoped = Arc::clone(&lock.read().scoped);
            db.storage.bind_session_branch(&scoped, &info.branch)?;
            scoped.set_application_name(&format!("mcp:{}:branch={}", self.id, info.branch));
        }
        let mut slot = match self.active_branch.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        *slot = Some(info);
        Ok(())
    }

    /// Clear this MCP session's active branch and return its database session to `main`.
    pub fn clear_active_branch(&self, db: Option<&EmbeddedDatabase>) {
        let prev = {
            let mut slot = match self.active_branch.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            slot.take()
        };
        if let (Some(d), Some(info)) = (db, prev) {
            if let Ok(sid) = self.ensure_db_session(d) {
                if let Ok(lock) = d.session_manager.get_session(sid) {
                    let scoped = Arc::clone(&lock.read().scoped);
                    let _ = d.storage.bind_session_branch(&scoped, &info.parent);
                    scoped.set_application_name(&format!("mcp:{}", self.id));
                }
            }
        }
    }

    /// Destroy any bound database `SessionId` on `db`.
    pub fn close_on_db(&self, db: &EmbeddedDatabase) {
        self.clear_active_branch(Some(db));
        let removed = {
            let mut map = match self.db_sessions.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            map.remove(&db.storage.instance_id())
        };
        if let Some(sid) = removed {
            let _ = db.destroy_session(sid);
        }
    }

    /// Ensure this `McpSession` has a live `SessionId` registered in `db.session_manager`,
    /// with `login_identity` = role and configured `statement_timeout` enforced.
    ///
    /// # Errors
    /// Returns an engine error if creating the session fails.
    pub fn ensure_db_session(&self, db: &EmbeddedDatabase) -> crate::Result<SessionId> {
        let db_id = db.storage.instance_id();
        let existing = {
            let map = match self.db_sessions.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            map.get(&db_id).copied()
        };
        let sid = match existing {
            Some(sid)
                if db.session_manager.get_session(sid).is_ok()
                    && !crate::session::scoped::is_session_terminated_id(db_id, sid.0) =>
            {
                sid
            }
            _ => {
                let user = self.role.as_deref().unwrap_or("heliosdb");
                let created = db.create_session(user, IsolationLevel::ReadCommitted)?;
                if let Some(role) = self.role.as_deref() {
                    db.set_session_login_user(created, Some(role.to_string()))?;
                }
                let _ = db.set_session_surface_override(created, "mcp", "token");
                let _ = db.set_session_database_name(created, "heliosdb");
                let app = match self.active_branch_info() {
                    Some(info) => format!("mcp:{}:branch={}", self.id, info.branch),
                    None => format!("mcp:{}", self.id),
                };
                let _ = db.set_session_application_name(created, &app);
                if let Some(info) = self.active_branch_info() {
                    if let Ok(lock) = db.session_manager.get_session(created) {
                        let scoped = Arc::clone(&lock.read().scoped);
                        let _ = db.storage.bind_session_branch(&scoped, &info.branch);
                    }
                }
                let mut map = match self.db_sessions.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                map.insert(db_id, created);
                created
            }
        };

        if let Some(limit_ms) = self.statement_timeout_ms {
            if let Ok(lock) = db.session_manager.get_session(sid) {
                let scoped = Arc::clone(&lock.read().scoped);
                let needs_clamp = match scoped.statement_timeout_ms() {
                    None | Some(0) => true,
                    Some(cur) => cur > limit_ms,
                };
                if needs_clamp {
                    scoped.set_guc("statement_timeout", crate::sql::SettingValue::Duration(limit_ms));
                }
            }
        }
        Ok(sid)
    }

    /// Execute parameterized query on an explicit `branch` as this session's principal.
    ///
    /// # Errors
    /// Returns an engine error if query execution or branch binding fails.
    pub fn query_params_on_branch(
        &self,
        db: &EmbeddedDatabase,
        branch: &str,
        sql: &str,
        params: &[Value],
    ) -> crate::Result<Vec<Tuple>> {
        let primary_sid = self.ensure_db_session(db)?;
        let active_branch = self
            .active_branch_info()
            .map(|b| b.branch)
            .unwrap_or_else(|| "main".to_string());

        enforce_autocommit_read_only(db, primary_sid, sql)?;

        if branch == active_branch {
            return execute_or_query_for_session(db, primary_sid, sql, params);
        }

        // Isolated one-call session inheriting GUCs and identity so concurrent
        // calls on the same `McpSession` never race on branch switching.
        let user = self.role.as_deref().unwrap_or("heliosdb");
        let temp_sid = db.create_session(user, IsolationLevel::ReadCommitted)?;
        struct TempSessionGuard<'a> {
            db: &'a EmbeddedDatabase,
            sid: SessionId,
        }
        impl Drop for TempSessionGuard<'_> {
            fn drop(&mut self) {
                let _ = self.db.destroy_session(self.sid);
            }
        }
        let _cleanup = TempSessionGuard { db, sid: temp_sid };
        if let Some(role) = self.role.as_deref() {
            db.set_session_login_user(temp_sid, Some(role.to_string()))?;
        }
        if let (Ok(src_lock), Ok(dst_lock)) = (
            db.session_manager.get_session(primary_sid),
            db.session_manager.get_session(temp_sid),
        ) {
            let src_scoped = Arc::clone(&src_lock.read().scoped);
            let dst_scoped = Arc::clone(&dst_lock.read().scoped);
            dst_scoped.copy_gucs_from(&src_scoped);
            db.storage.bind_session_branch(&dst_scoped, branch)?;
        }
        execute_or_query_for_session(db, temp_sid, sql, params)
    }

    /// Execute parameterized statement on an explicit `branch` as this session's principal.
    ///
    /// # Errors
    /// Returns an engine error if execution or branch binding fails.
    pub fn execute_params_on_branch(
        &self,
        db: &EmbeddedDatabase,
        branch: &str,
        sql: &str,
        params: &[Value],
    ) -> crate::Result<u64> {
        let primary_sid = self.ensure_db_session(db)?;
        let active_branch = self
            .active_branch_info()
            .map(|b| b.branch)
            .unwrap_or_else(|| "main".to_string());

        enforce_autocommit_read_only(db, primary_sid, sql)?;

        if branch == active_branch {
            return if params.is_empty() {
                db.execute_for_session(primary_sid, sql)
            } else {
                db.execute_params_for_session(primary_sid, sql, params)
            };
        }

        let user = self.role.as_deref().unwrap_or("heliosdb");
        let temp_sid = db.create_session(user, IsolationLevel::ReadCommitted)?;
        struct TempSessionGuard<'a> {
            db: &'a EmbeddedDatabase,
            sid: SessionId,
        }
        impl Drop for TempSessionGuard<'_> {
            fn drop(&mut self) {
                let _ = self.db.destroy_session(self.sid);
            }
        }
        let _cleanup = TempSessionGuard { db, sid: temp_sid };
        if let Some(role) = self.role.as_deref() {
            db.set_session_login_user(temp_sid, Some(role.to_string()))?;
        }
        if let (Ok(src_lock), Ok(dst_lock)) = (
            db.session_manager.get_session(primary_sid),
            db.session_manager.get_session(temp_sid),
        ) {
            let src_scoped = Arc::clone(&src_lock.read().scoped);
            let dst_scoped = Arc::clone(&dst_lock.read().scoped);
            dst_scoped.copy_gucs_from(&src_scoped);
            db.storage.bind_session_branch(&dst_scoped, branch)?;
        }
        if params.is_empty() {
            db.execute_for_session(temp_sid, sql)
        } else {
            db.execute_params_for_session(temp_sid, sql, params)
        }
    }

    /// Counters: (calls admitted, calls running, calls refused).
    #[must_use]
    pub fn counters(&self) -> (u64, usize, u64) {
        (
            self.calls.load(Ordering::Relaxed),
            self.running.load(Ordering::Relaxed),
            self.refused.load(Ordering::Relaxed),
        )
    }

    fn refuse(&self, code: &'static str, sqlstate: &'static str, message: &str) -> ToolOutcome {
        self.refused.fetch_add(1, Ordering::Relaxed);
        governed::envelope(code, sqlstate, message, &format!("session {}: {message}", self.id))
    }

    fn refuse_rate_limit(&self, retry_after: Duration) -> ToolOutcome {
        self.refused.fetch_add(1, Ordering::Relaxed);
        let retry_ms = u64::try_from(retry_after.as_millis()).unwrap_or(u64::MAX).max(1);
        let retry_secs = retry_after.as_secs_f64();
        let msg = format!("rate limit exceeded; retry after {retry_ms} ms");
        governed::envelope_with_extra(
            "rate_limit",
            "53400",
            &msg,
            &format!("session {}: {msg}", self.id),
            json!({
                "retry_after_ms": retry_ms,
                "retry_after_secs": retry_secs,
            }),
        )
    }

    /// Admit one call of `tool`: the role is still fit to serve, the tool is
    /// one the session offers, and the call, concurrency, and sliding-window
    /// rate caps hold.
    ///
    /// # Errors
    /// The refusal envelope to return to the agent.
    pub fn admit(self: &Arc<Self>, db: Option<&EmbeddedDatabase>, tool: &str) -> Result<CallSlot, ToolOutcome> {
        let mut role_permit: Option<RoleCallPermit> = None;
        if let Some(role) = self.role.as_deref() {
            if !tool_is_governed_with_db(tool, db.is_some()) {
                return Err(self.refuse(
                    "tool_unavailable",
                    "0A000",
                    "this tool is not available to a role-bound MCP session",
                ));
            }
            if let Some(d) = db {
                if let Err(e) = check_role(d, role, self.allow_superuser) {
                    tracing::warn!(session = %self.id, role, reason = %e.message, "mcp role no longer serves");
                    return Err(self.refuse("role_refused", "28000", "the session's role may not run MCP tools"));
                }
                match rate_limit::acquire_role_slot(d.storage.instance_id(), role) {
                    Ok(permit) => role_permit = permit,
                    Err(RoleLimitRefusal::Concurrency) => {
                        return Err(self.refuse(
                            "concurrency_limit",
                            "53400",
                            "too many concurrent statements for this role; retry when one finishes",
                        ));
                    }
                    Err(RoleLimitRefusal::Rate { retry_after }) => {
                        return Err(self.refuse_rate_limit(retry_after));
                    }
                }
            }
        }

        if let Some(max) = self.limits.max_calls {
            if self.calls.load(Ordering::Relaxed) >= max {
                return Err(self.refuse("call_limit", "53400", "the session's call limit is reached"));
            }
        }

        let running = self.running.fetch_add(1, Ordering::AcqRel) + 1;
        if let Some(max) = self.limits.max_concurrent {
            if running > max {
                self.running.fetch_sub(1, Ordering::AcqRel);
                return Err(self.refuse(
                    "concurrency_limit",
                    "53400",
                    "too many calls of this session are running; retry when one finishes",
                ));
            }
        }

        if let Some(limiter) = &self.rate_limiter {
            if let Err(retry_after) = limiter.try_acquire() {
                self.running.fetch_sub(1, Ordering::AcqRel);
                return Err(self.refuse_rate_limit(retry_after));
            }
        }

        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(CallSlot {
            session: Arc::clone(self),
            _role_permit: role_permit,
        })
    }
}

fn enforce_autocommit_read_only(db: &EmbeddedDatabase, sid: SessionId, sql: &str) -> crate::Result<()> {
    if !db.session_has_open_transaction(sid) && db.session_default_transaction_read_only(sid).unwrap_or(false) {
        let class = governed::statement_class(sql);
        if matches!(class, "insert" | "update" | "delete" | "ddl" | "branch") {
            return Err(Error::sql_state(
                "25006",
                "cannot execute write statement in a read-only transaction",
            ));
        }
    }
    Ok(())
}

fn execute_or_query_for_session(
    db: &EmbeddedDatabase,
    sid: SessionId,
    sql: &str,
    params: &[Value],
) -> crate::Result<Vec<Tuple>> {
    let trimmed_upper = sql.trim_start().to_ascii_uppercase();
    let is_txn_or_set = trimmed_upper.starts_with("BEGIN")
        || trimmed_upper.starts_with("START TRANSACTION")
        || trimmed_upper.starts_with("COMMIT")
        || trimmed_upper == "END"
        || trimmed_upper.starts_with("END;")
        || trimmed_upper.starts_with("ROLLBACK")
        || trimmed_upper.starts_with("SAVEPOINT")
        || trimmed_upper.starts_with("RELEASE")
        || trimmed_upper.starts_with("SET ")
        || trimmed_upper.starts_with("RESET ")
        || trimmed_upper.starts_with("DISCARD ");

    if is_txn_or_set {
        if params.is_empty() {
            db.execute_for_session(sid, sql)?;
        } else {
            db.execute_params_for_session(sid, sql, params)?;
        }
        return Ok(Vec::new());
    }

    let class = governed::statement_class(sql);
    let has_returning = trimmed_upper.contains("RETURNING");
    if matches!(class, "insert" | "update" | "delete" | "ddl" | "branch") && !has_returning {
        if params.is_empty() {
            db.execute_for_session(sid, sql)?;
        } else {
            db.execute_params_for_session(sid, sql, params)?;
        }
        return Ok(Vec::new());
    }

    if params.is_empty() {
        let (rows, _) = db.query_with_schema_for_session(sid, sql)?;
        Ok(rows)
    } else {
        db.query_params_for_session(sid, sql, params)
    }
}

/// Tools offered when a database handle is present: all SQL-gated database tools,
/// the governed `session_*` branch tools, and the 6 SQL-backed durable RAG/graph tools.
/// Raw ungoverned `heliosdb_branch_*` tools remain refused for role-bound sessions
/// (agents use `session_open` / `session_diff` / `session_merge` / `session_close`).
#[must_use]
pub fn tool_is_governed(tool: &str) -> bool {
    matches!(
        tool,
        "heliosdb_query"
            | "heliosdb_schema"
            | "heliosdb_list_tables"
            | "heliosdb_create_table"
            | "heliosdb_insert"
            | "heliosdb_search"
            | "heliosdb_time_travel"
            | "session_open"
            | "session_diff"
            | "session_merge"
            | "session_close"
    )
}

#[must_use]
fn tool_is_governed_with_db(tool: &str, has_db: bool) -> bool {
    if tool_is_governed(tool) {
        return true;
    }
    has_db
        && matches!(
            tool,
            "heliosdb_bm25_index"
                | "heliosdb_hybrid_search"
                | "heliosdb_graph_add_edge"
                | "heliosdb_graph_traverse"
                | "heliosdb_graph_path"
                | "heliosdb_embed_and_store"
        )
}

/// Resolve the effective branch for a tool call: an explicit `branch` overrides;
/// otherwise the session's open governed branch is used, defaulting to `"main"`.
///
/// # Errors
/// Returns an engine error if `explicit` is invalid or `auto` branch creation fails.
pub fn resolve_branch(db: &EmbeddedDatabase, explicit: Option<&str>) -> crate::Result<String> {
    if let Some(b) = explicit {
        let validated = governed::branch_ident(b).map_err(|e| Error::query_execution(e.message))?;
        return Ok(validated);
    }
    if let Some(session) = current() {
        if let Some(info) = session.active_branch_info() {
            return Ok(info.branch);
        }
        if session.auto_session_branch() {
            #[cfg(feature = "oads")]
            if session.proposal_by_default() {
                let spec = crate::oads::core::spectx::BeginProposalSpec {
                    name: Some(format!("mcp_{}", session.id())),
                    parent: "main".to_string(),
                    ttl_secs: session
                        .branch_quotas()
                        .session_branch_ttl_ms
                        .map_or(3_600, |ms| ms.div_ceil(1_000)),
                    author: session.role().map(str::to_string),
                    reason: Some("mcp proposal_by_default".to_string()),
                    storage_mode: "ephemeral".to_string(),
                    inline_guards: Vec::new(),
                };
                let rec = crate::oads::spectx_provider::begin_proposal(
                    db,
                    &db.oads_runtime,
                    &spec,
                    false,
                )
                .map_err(Error::from)?;
                return Ok(rec.branch_name);
            }
            let outcome = session_branch::open_for_session(db, &session, json!({}));
            if outcome.is_error {
                let msg = outcome
                    .payload
                    .get("message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("failed to auto-open session branch");
                return Err(Error::query_execution(msg.to_string()));
            }
            if let Some(info) = session.active_branch_info() {
                return Ok(info.branch);
            }
        }
    }
    Ok("main".to_string())
}

/// Run a parameterized query in the active MCP session (via `SessionId`) if one
/// is bound on this thread, or via `with_request_branch_scope` when unbound.
///
/// # Errors
/// Propagates engine errors.
pub fn query_params_in_context(
    db: &EmbeddedDatabase,
    explicit_branch: Option<&str>,
    sql: &str,
    params: &[Value],
) -> crate::Result<Vec<Tuple>> {
    let branch = resolve_branch(db, explicit_branch)?;
    if let Some(session) = current() {
        if session.role().is_some() {
            return session.query_params_on_branch(db, &branch, sql, params);
        }
    }
    db.with_request_branch_scope(&branch, || {
        if params.is_empty() {
            db.query(sql, &[])
        } else {
            db.query_params(sql, params)
        }
    })
}

/// Run a non-parameterized SQL statement in the active MCP session if bound, or
/// via `with_request_branch_scope` when unbound.
///
/// # Errors
/// Propagates engine errors.
pub fn execute_sql_in_context(db: &EmbeddedDatabase, explicit_branch: Option<&str>, sql: &str) -> crate::Result<u64> {
    execute_params_in_context(db, explicit_branch, sql, &[])
}

/// Run a parameterized SQL write in the active MCP session if bound, or via
/// `with_request_branch_scope` when unbound.
///
/// # Errors
/// Propagates engine errors.
pub fn execute_params_in_context(
    db: &EmbeddedDatabase,
    explicit_branch: Option<&str>,
    sql: &str,
    params: &[Value],
) -> crate::Result<u64> {
    let branch = resolve_branch(db, explicit_branch)?;
    if let Some(session) = current() {
        if session.role().is_some() {
            return session.execute_params_on_branch(db, &branch, sql, params);
        }
    }
    db.with_request_branch_scope(&branch, || {
        if params.is_empty() {
            db.execute(sql)
        } else {
            db.execute_params(sql, params)
        }
    })
}

/// Effective branch for result-cache keying on this thread.
#[must_use]
pub fn current_effective_branch(explicit_arg: Option<&str>) -> String {
    if let Some(b) = explicit_arg {
        return b.to_string();
    }
    if let Some(session) = current() {
        if let Some(info) = session.active_branch_info() {
            return info.branch;
        }
    }
    "main".to_string()
}

/// Effective `row_security` boolean for result-cache keying on this thread.
#[must_use]
pub fn current_row_security(db: Option<&EmbeddedDatabase>) -> bool {
    if let (Some(d), Some(session)) = (db, current()) {
        if let Ok(map) = session.db_sessions.lock() {
            if let Some(&sid) = map.get(&d.storage.instance_id()) {
                if let Ok(lock) = d.session_manager.get_session(sid) {
                    if let Some(val) = lock.read().scoped.guc("row_security") {
                        if let Some(b) = val.as_bool() {
                            return b;
                        }
                    }
                }
            }
        }
    }
    crate::sql::params::row_security_enabled()
}

/// Record an MCP tool error with its `correlation_id` in the active audit sink.
pub fn record_mcp_audit_error(correlation_id: &str, sqlstate: &str, detail: &str) {
    if crate::audit::sink::active().is_none() {
        return;
    }
    let (role, branch) = match current() {
        Some(s) => (
            s.role().unwrap_or("mcp").to_string(),
            s.active_branch_info()
                .map(|b| b.branch)
                .unwrap_or_else(|| "main".to_string()),
        ),
        None => (
            crate::privileges::request::account()
                .map(|a| a.to_string())
                .unwrap_or_else(|| "mcp".to_string()),
            "main".to_string(),
        ),
    };
    let ctx = crate::audit::sink::Context {
        session: 0,
        role,
        client: "mcp".to_string(),
        database: "heliosdb".to_string(),
        branch,
    };
    let stmt = format!("/* mcp correlation_id={correlation_id} detail={detail} */ SELECT 0");
    let _ = crate::audit::sink::record_statement(&ctx, &stmt, sqlstate, 0);
}

/// Record a successful MCP tool call in the active audit sink.
pub fn record_mcp_audit_ok(tool: &str, args: &serde_json::Value) {
    if crate::audit::sink::active().is_none() {
        return;
    }
    let (role, branch) = match current() {
        Some(s) => (
            s.role().unwrap_or("mcp").to_string(),
            s.active_branch_info()
                .map(|b| b.branch)
                .unwrap_or_else(|| "main".to_string()),
        ),
        None => (
            crate::privileges::request::account()
                .map(|a| a.to_string())
                .unwrap_or_else(|| "mcp".to_string()),
            "main".to_string(),
        ),
    };
    let ctx = crate::audit::sink::Context {
        session: 0,
        role,
        client: "mcp".to_string(),
        database: "heliosdb".to_string(),
        branch,
    };
    let inner_sql = args.get("sql").and_then(|v| v.as_str()).unwrap_or("CALL mcp_tool()");
    let stmt = format!("/* mcp:{tool} */ {inner_sql}");
    let _ = crate::audit::sink::record_statement(&ctx, &stmt, "ok", 0);
}

/// One admitted call. Holds the session's and role's running-call counts until dropped.
#[derive(Debug)]
pub struct CallSlot {
    session: Arc<McpSession>,
    _role_permit: Option<RoleCallPermit>,
}

impl Drop for CallSlot {
    fn drop(&mut self) {
        self.session.running.fetch_sub(1, Ordering::AcqRel);
    }
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<McpSession>>> = const { RefCell::new(None) };
}

/// The session the calling thread runs a tool call of, if any.
#[must_use]
pub fn current() -> Option<Arc<McpSession>> {
    CURRENT.with(|slot| slot.borrow().clone())
}

/// True when the calling thread runs a call of a role-bound session.
#[must_use]
pub fn role_bound() -> bool {
    CURRENT.with(|slot| slot.borrow().as_ref().is_some_and(|s| s.role.is_some()))
}

/// The statement policy of the call running on this thread (allow-all outside
/// a session).
#[must_use]
pub fn current_policy() -> StatementPolicy {
    current().map_or_else(StatementPolicy::allow_all, |s| s.policy.clone())
}

/// The result caps of the call running on this thread.
#[must_use]
pub fn current_caps() -> Caps {
    current().map_or_else(Caps::default, |s| s.caps)
}

/// The thread binding of a call: the session and its role, installed on the
/// thread that runs the tool until dropped. Not `Send`.
pub struct ThreadBinding {
    previous: Option<Arc<McpSession>>,
    _role: Option<crate::privileges::request::PinnedGuard>,
    _not_send: std::marker::PhantomData<*const ()>,
}

impl Drop for ThreadBinding {
    fn drop(&mut self) {
        let previous = self.previous.take();
        CURRENT.with(|slot| *slot.borrow_mut() = previous);
    }
}

/// Install `session` (and pin its role) on this thread.
#[must_use]
pub fn bind(session: &Arc<McpSession>) -> ThreadBinding {
    let previous = CURRENT.with(|slot| slot.replace(Some(Arc::clone(session))));
    ThreadBinding {
        previous,
        _role: session.role.as_deref().map(crate::privileges::request::pin_account),
        _not_send: std::marker::PhantomData,
    }
}

impl CallSlot {
    /// Install the call's session and role on the calling thread.
    #[must_use]
    pub fn enter(&self) -> ThreadBinding {
        bind(&self.session)
    }
}

/// Run one tool call in `session`: admitted, bound to the role and its
/// database `SessionId`, dispatched, and audited.
pub fn call_tool_in_session(
    db: Option<&EmbeddedDatabase>,
    session: &Arc<McpSession>,
    name: &str,
    args: serde_json::Value,
) -> ToolOutcome {
    let slot = match session.admit(db, name) {
        Ok(slot) => slot,
        Err(refusal) => return refusal,
    };
    let _binding = slot.enter();
    if let Some(d) = db {
        if session.role().is_some() {
            if let Err(e) = session.ensure_db_session(d) {
                return governed::engine_error("session setup failed", &e);
            }
        }
    }
    let outcome = super::tools::call_tool(db, name, args.clone());
    if !outcome.is_error {
        record_mcp_audit_ok(name, &args);
    }
    outcome
}

/// Run one JSON-RPC request in `session`. A `tools/call` is admitted and runs
/// bound to the role; every other method is answered as before.
pub fn rpc_in_session(
    db: &EmbeddedDatabase,
    session: &Arc<McpSession>,
    req: super::rpc::RpcRequest,
) -> super::rpc::RpcResponse {
    if req.method != "tools/call" {
        if session.role.is_some() && req.method.starts_with("resources/") {
            return super::rpc::RpcResponse::error(
                req.id.unwrap_or(serde_json::Value::Null),
                -32001,
                "resources are not available to a role-bound MCP session; use the tools",
            );
        }
        let _binding = bind(session);
        return super::rpc::handle_rpc_with_db(db, req);
    }
    let name = req
        .params
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let args_preview = req.params.get("arguments").cloned().unwrap_or(serde_json::Value::Null);
    match session.admit(Some(db), &name) {
        Ok(slot) => {
            let _binding = slot.enter();
            if session.role().is_some() {
                if let Err(e) = session.ensure_db_session(db) {
                    let refusal = governed::engine_error("session setup failed", &e);
                    return super::rpc::RpcResponse::success(
                        req.id.unwrap_or(serde_json::Value::Null),
                        json!({
                            "isError": true,
                            "content": [ { "type": "text", "text": refusal.payload.to_string() } ]
                        }),
                    );
                }
            }
            let resp = super::rpc::handle_rpc_with_db(db, req);
            let is_err = resp
                .result
                .as_ref()
                .and_then(|r| r.get("isError"))
                .and_then(|b| b.as_bool())
                .unwrap_or(true);
            if !is_err {
                record_mcp_audit_ok(&name, &args_preview);
            }
            resp
        }
        Err(refusal) => super::rpc::RpcResponse::success(
            req.id.unwrap_or(serde_json::Value::Null),
            json!({
                "isError": true,
                "content": [ { "type": "text", "text": refusal.payload.to_string() } ]
            }),
        ),
    }
}

const STATEMENT_CLASSES: &[&str] = &["select", "insert", "update", "delete", "ddl", "branch"];

/// Build the session `role` serves MCP in, from `[mcp]`: the role is checked
/// (exists, LOGIN, superuser only when allowed), its `[mcp.role.<name>]`
/// statement classes and the caps are applied, and its `SessionId` is bound.
///
/// # Errors
/// A refusal for the operator: the role does not fit, or the policy names a
/// class that does not exist.
pub fn session_from_config(
    db: &EmbeddedDatabase,
    config: &crate::config::McpConfig,
    role: &str,
) -> Result<McpSession, GovError> {
    session_from_server_config(db, &McpServerConfig::from_mcp_config(config), role)
}

/// Build an `McpSession` from [`McpServerConfig`] and bind its database `SessionId`.
///
/// # Errors
/// Returns a [`GovError`] if `role` fails validation or policy configuration is invalid.
pub fn session_from_server_config(
    db: &EmbeddedDatabase,
    config: &McpServerConfig,
    role: &str,
) -> Result<McpSession, GovError> {
    check_role(db, role, config.allow_superuser)?;
    let mut policy = match config.roles.get(role).and_then(|r| r.allow.as_ref()) {
        Some(classes) => {
            let mut lowered = Vec::with_capacity(classes.len());
            for class in classes {
                let class = class.trim().to_ascii_lowercase();
                if !STATEMENT_CLASSES.contains(&class.as_str()) {
                    return Err(role_refusal(format!(
                        "[mcp.role.{role}] allow names an unknown statement class \"{class}\" (known: {})",
                        STATEMENT_CLASSES.join(", ")
                    )));
                }
                lowered.push(class);
            }
            StatementPolicy::with_classes(lowered)
        }
        None => StatementPolicy::allow_all(),
    };
    policy.allow_batches = config.allow_batches;
    let mut session = McpSession::new(Some(role))
        .with_allow_superuser(config.allow_superuser)
        .with_policy(policy)
        .with_caps(config.caps)
        .with_limits(config.limits)
        .with_branch_quotas(config.branch_quotas)
        .with_auto_session_branch(config.auto_session_branch)
        .with_proposal_by_default(config.proposal_by_default);
    if let Some(ms) = config.statement_timeout_ms {
        session = session.with_statement_timeout_ms(ms);
    }
    if let Some(rpm) = config.rate_limit_per_minute {
        session = session.with_rate_limit_per_minute(rpm);
    }
    let _ = session.ensure_db_session(db);
    Ok(session)
}

/// The HTTP mount's authenticator from `[[mcp.tokens]]`: each token file is
/// read (trimmed; an empty file is refused) and mapped to a session of its
/// role. `None` when no token is configured.
///
/// # Errors
/// A refusal for the operator: a token file cannot be read or is empty, two
/// entries share a token, or a role does not fit.
pub fn auth_from_config(
    db: &EmbeddedDatabase,
    config: &crate::config::McpConfig,
) -> Result<Option<super::auth::McpAuth>, GovError> {
    if config.enabled == Some(false) {
        return Err(role_refusal("[mcp] enabled = false".into()));
    }
    if let Err(e) = config.validate() {
        return Err(role_refusal(e.to_string()));
    }
    if config.tokens.is_empty() && config.role_tokens.is_empty() {
        return Ok(None);
    }
    let mut entries: Vec<super::auth::RoleToken> = Vec::with_capacity(config.tokens.len() + config.role_tokens.len());
    for entry in &config.tokens {
        let text = std::fs::read_to_string(&entry.token_file).map_err(|e| {
            role_refusal(format!(
                "[mcp] token_file {} cannot be read: {e}",
                entry.token_file.display()
            ))
        })?;
        let token = text.trim();
        if token.is_empty() {
            return Err(role_refusal(format!(
                "[mcp] token_file {} is empty",
                entry.token_file.display()
            )));
        }
        if entries.iter().any(|e| e.token.as_ref() == token) {
            return Err(role_refusal(
                "[mcp] two tokens are the same: a token maps to exactly one role".into(),
            ));
        }
        let session = session_from_config(db, config, &entry.role)?;
        entries.push(super::auth::RoleToken {
            token: Arc::from(token),
            session: Arc::new(session),
        });
    }
    for (role, raw_token) in &config.role_tokens {
        let token = raw_token.trim();
        if token.is_empty() {
            return Err(role_refusal(format!(
                "[mcp.role_tokens] token for role \"{role}\" is empty"
            )));
        }
        if entries.iter().any(|e| e.token.as_ref() == token) {
            return Err(role_refusal(
                "[mcp] two tokens are the same: a token maps to exactly one role".into(),
            ));
        }
        let session = session_from_config(db, config, role)?;
        entries.push(super::auth::RoleToken {
            token: Arc::from(token),
            session: Arc::new(session),
        });
    }
    Ok(Some(super::auth::McpAuth::RoleTokens(entries.into())))
}

static PROCESS_CONFIG: std::sync::OnceLock<crate::config::McpConfig> = std::sync::OnceLock::new();

/// Record the `[mcp]` section of the configuration the server started with
/// (once; a second call is ignored).
pub fn install_process_config(config: crate::config::McpConfig) {
    let _ = PROCESS_CONFIG.set(config);
}

/// The `[mcp]` section recorded at start (defaults when none was).
#[must_use]
pub fn process_config() -> crate::config::McpConfig {
    PROCESS_CONFIG.get().cloned().unwrap_or_default()
}

/// The state of the HTTP mount: with `[[mcp.tokens]]`, every request runs as
/// the role its token maps to and a token that maps to none is refused;
/// otherwise the single `--mcp-token` (or no authentication) as before.
///
/// # Errors
/// A sentence for the operator; the caller does not mount MCP then.
pub fn mount_state(
    db: Arc<EmbeddedDatabase>,
    legacy_token: Option<String>,
) -> Result<super::axum_routes::McpState, String> {
    let config = process_config();
    match auth_from_config(&db, &config) {
        Ok(Some(auth)) => {
            if legacy_token.is_some() {
                return Err(
                    "both --mcp-token and [[mcp.tokens]] are set: use [[mcp.tokens]], which maps \
                            each token to a role"
                        .into(),
                );
            }
            Ok(super::axum_routes::McpState::new(db).with_auth(auth))
        }
        Ok(None) => Ok(match legacy_token {
            Some(token) => {
                super::axum_routes::McpState::new(db).with_auth(super::auth::McpAuth::BearerToken(Arc::from(token)))
            }
            None => super::axum_routes::McpState::new(db),
        }),
        Err(e) => Err(format!("MCP cannot start: {}", e.message)),
    }
}

/// A streaming tool call started in a session: the progress receiver, the
/// handle of the worker, and the admitted slot (hold it until the handle
/// resolves).
pub type StreamingCall = (
    tokio::sync::mpsc::UnboundedReceiver<super::progress::ProgressEvent>,
    tokio::task::JoinHandle<ToolOutcome>,
    Option<CallSlot>,
);

/// Start a streaming tool call in `session` (`None`: the legacy unbound
/// path). The session and its role are bound only while the call is handed
/// to its worker thread, which takes them along.
///
/// # Errors
/// The refusal envelope when the session does not admit the call.
pub fn start_streaming(
    db: Arc<EmbeddedDatabase>,
    session: Option<&Arc<McpSession>>,
    name: String,
    args: serde_json::Value,
) -> Result<StreamingCall, ToolOutcome> {
    let Some(session) = session else {
        let (rx, handle) = super::streaming::call_tool_streaming(Some(db), name, args);
        return Ok((rx, handle, None));
    };
    let slot = session.admit(Some(db.as_ref()), &name)?;
    if session.role().is_some() {
        if let Err(e) = session.ensure_db_session(db.as_ref()) {
            return Err(governed::engine_error("session setup failed", &e));
        }
    }
    let (rx, handle) = {
        let _binding = slot.enter();
        super::streaming::call_tool_streaming(Some(db), name, args)
    };
    Ok((rx, handle, Some(slot)))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn concurrency_and_call_caps() {
        let s = Arc::new(McpSession::new(None).with_limits(SessionLimits {
            max_calls: Some(2),
            max_concurrent: Some(1),
        }));
        let a = s.admit(None, "heliosdb_query").unwrap();
        let busy = s.admit(None, "heliosdb_query").unwrap_err();
        assert_eq!(busy.payload["code"], "concurrency_limit");
        drop(a);
        let b = s.admit(None, "heliosdb_query").unwrap();
        drop(b);
        let over = s.admit(None, "heliosdb_query").unwrap_err();
        assert_eq!(over.payload["code"], "call_limit");
        assert_eq!(s.counters(), (2, 0, 2));
    }

    #[test]
    fn a_role_bound_session_offers_only_governed_tools() {
        let s = Arc::new(McpSession::new(Some("agent")));
        let r = s.admit(None, "heliosdb_bm25_index").unwrap_err();
        assert_eq!(r.payload["code"], "tool_unavailable");
        let r2 = s.admit(None, "heliosdb_branch_create").unwrap_err();
        assert_eq!(r2.payload["code"], "tool_unavailable");
        assert!(s.admit(None, "heliosdb_query").is_ok());
        assert!(s.admit(None, "session_open").is_ok());
    }

    #[test]
    fn binding_restores_on_drop() {
        let s = Arc::new(McpSession::new(Some("agent")));
        assert!(!role_bound());
        {
            let _b = bind(&s);
            assert!(role_bound());
            assert_eq!(crate::privileges::request::account().as_deref(), Some("agent"));
        }
        assert!(!role_bound());
        assert!(crate::privileges::request::account().is_none());
    }
}
