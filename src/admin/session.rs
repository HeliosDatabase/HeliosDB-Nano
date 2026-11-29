//! The engine's side of a session's origin: where the wire handler
//! publishes it, and the superuser test the rule's callers share.

use super::SessionOrigin;
use crate::{EmbeddedDatabase, Result};

impl EmbeddedDatabase {
    /// Publish where session `session_id` came from and how it logged in
    /// (the wire handler, once authentication succeeded): what
    /// `pg_stat_activity` shows and what [`super::require_admin_for_statement`]
    /// reads for a statement of this session.
    pub fn set_session_origin(&self, session_id: crate::session::SessionId, origin: SessionOrigin) -> Result<()> {
        let session_lock = self.session_manager.get_session(session_id)?;
        let scoped = std::sync::Arc::clone(&session_lock.read().scoped);
        scoped.set_origin(origin);
        Ok(())
    }

    /// Run `SET NODE ALIAS …` as the statement it is, never as a session
    /// parameter named `node`. Not checked against the admin rule here: a
    /// listener's session is checked by its handler before this is called,
    /// and an embedded handle is not restricted.
    #[cfg(feature = "ha-tier1")]
    pub fn run_set_node_alias(&self, sql: &str) -> Result<()> {
        let (node_id, alias) = crate::sql::Parser::parse_set_node_alias_sql(sql.trim().trim_end_matches(';'))?;
        let plan = crate::sql::LogicalPlan::SetNodeAlias { node_id, alias };
        let mut executor = crate::sql::Executor::with_storage(&self.storage);
        executor.execute_with_schema(&plan).map(|_| ())
    }

    /// Whether `role` is a superuser now: a built-in superuser, or a role
    /// whose record says so. A role that cannot be read is not one.
    pub fn role_is_superuser(&self, role: &str) -> bool {
        super::is_builtin_superuser(role)
            || matches!(self.storage.catalog().get_role(role), Ok(Some(record)) if record.rolsuper)
    }
}
