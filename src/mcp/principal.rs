//! The principal of an MCP server: every tool call runs as one database role,
//! inside the limits of its session.
//!
//! An MCP server instance is bound to a role (`mcp serve --role <name>` on
//! stdio, a bearer token mapped to a role on the HTTP mount). Each tool call
//! is admitted against the session's caps, then runs with the role pinned on
//! its thread ([`crate::privileges::request::pin_account`]): the statements
//! the tool issues are checked by the same gates as a wire client of that role
//! (grants, row-level security, `current_user`).
//!
//! A tool that does not run its work through SQL cannot be held to those
//! gates, so a role-bound session only offers the tools that do
//! ([`tool_is_governed`]).

use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use serde_json::json;

use super::governed::{self, Caps, GovError, StatementPolicy};
use super::tools::ToolOutcome;
use crate::EmbeddedDatabase;

/// Per-session limits of an MCP session (rows and bytes per call live in
/// [`Caps`]).
#[derive(Debug, Clone, Copy, Default)]
pub struct SessionLimits {
    /// Maximum tool calls over the session's life.
    pub max_calls: Option<u64>,
    /// Maximum tool calls running at once.
    pub max_concurrent: Option<usize>,
}

/// One MCP session: who it runs as, what it may do, and its counters.
#[derive(Debug)]
pub struct McpSession {
    id: String,
    role: Option<Arc<str>>,
    allow_superuser: bool,
    policy: StatementPolicy,
    caps: Caps,
    limits: SessionLimits,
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
    /// embedded API, a server started without a role): it runs as the
    /// caller's own identity, as before.
    #[must_use]
    pub fn new(role: Option<&str>) -> Self {
        Self {
            id: uuid::Uuid::new_v4().simple().to_string(),
            role: role.filter(|r| !r.is_empty()).map(Arc::from),
            allow_superuser: false,
            policy: StatementPolicy::allow_all(),
            caps: Caps::default(),
            limits: SessionLimits::default(),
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

    /// Admit one call of `tool`: the role is still fit to serve, the tool is
    /// one the session offers, and the call and concurrency caps hold.
    ///
    /// # Errors
    /// The refusal envelope to return to the agent.
    pub fn admit(self: &Arc<Self>, db: Option<&EmbeddedDatabase>, tool: &str) -> Result<CallSlot, ToolOutcome> {
        if let Some(role) = self.role.as_deref() {
            if !tool_is_governed(tool) {
                return Err(self.refuse(
                    "tool_unavailable",
                    "0A000",
                    "this tool is not available to a role-bound MCP session",
                ));
            }
            // Re-checked on every call: a role dropped, stripped of LOGIN or
            // made a superuser since the server started no longer serves. A
            // role that is gone must never fall back to the server's own
            // account.
            let fit = match db {
                Some(d) => check_role(d, role, self.allow_superuser),
                None => Ok(()),
            };
            if let Err(e) = fit {
                tracing::warn!(session = %self.id, role, reason = %e.message, "mcp role no longer serves");
                return Err(self.refuse("role_refused", "28000", "the session's role may not run MCP tools"));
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
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(CallSlot {
            session: Arc::clone(self),
        })
    }
}

/// The tools a role-bound session offers: each does its work through SQL
/// statements the gates check. Branch management, the schema and table
/// listings and the in-process tools (BM25, graph, embed-and-store) read or
/// write past the gates and are refused.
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
    )
}

/// One admitted call. Holds the session's running-call count until dropped;
/// it may cross threads (`Send`).
#[derive(Debug)]
pub struct CallSlot {
    session: Arc<McpSession>,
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

/// Run one tool call in `session`: admitted, bound to the role, dispatched.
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
    super::tools::call_tool(db, name, args)
}

/// Run one JSON-RPC request in `session`. A `tools/call` is admitted and runs
/// bound to the role; every other method is answered as before.
pub fn rpc_in_session(
    db: &EmbeddedDatabase,
    session: &Arc<McpSession>,
    req: super::rpc::RpcRequest,
) -> super::rpc::RpcResponse {
    if req.method != "tools/call" {
        // The resources read the catalog directly, past the gates.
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
    match session.admit(Some(db), &name) {
        Ok(slot) => {
            let _binding = slot.enter();
            super::rpc::handle_rpc_with_db(db, req)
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

#[cfg(test)]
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
        assert!(s.admit(None, "heliosdb_query").is_ok());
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
