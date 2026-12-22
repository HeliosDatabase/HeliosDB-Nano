//! `heliosdb-nano mcp serve --role <name>`: the stdio MCP server of a data
//! directory, running every tool call as one database role.
//!
//! There is no default role: the server does not start without one, nor for
//! a role that does not exist, cannot log in, or is a superuser (unless
//! `[mcp] allow_superuser = true`).

use std::path::Path;
use std::sync::Arc;

use crate::{Config, EmbeddedDatabase, Error, Result};

/// Open `data_dir` (with the configuration file at `config`, if any) and
/// serve MCP over stdin/stdout as `role` until stdin closes.
///
/// When `auto_branch` is true, every session automatically isolates writes on
/// an expiring `_mcp_<role>_<id>` branch (optionally capped to `branch_ttl_secs`).
///
/// # Errors
/// The database cannot be opened, or the role may not serve MCP.
pub async fn serve_stdio(
    data_dir: &Path,
    config: Option<&Path>,
    role: &str,
    auto_branch: bool,
    branch_ttl_secs: Option<u64>,
    proposal_by_default: bool,
) -> Result<()> {
    let (db, mut mcp) = match config {
        Some(path) => {
            let mut config = Config::from_file(path)?;
            config.storage.memory_only = false;
            config.storage.path = Some(data_dir.to_path_buf());
            let mcp = config.mcp.clone();
            (EmbeddedDatabase::with_config(config)?, mcp)
        }
        None => (EmbeddedDatabase::new(data_dir)?, crate::config::McpConfig::default()),
    };
    apply_cli_branch_overrides(&mut mcp, auto_branch, branch_ttl_secs, proposal_by_default);
    let session = super::principal::session_from_config(&db, &mcp, role)
        .map_err(|e| Error::config(format!("MCP cannot start: {}", e.message)))?;
    tracing::info!(
        role,
        session = session.id(),
        auto_branch = mcp.auto_session_branch,
        proposal_by_default = mcp.proposal_by_default,
        ttl_ms = ?mcp.session_branch_ttl_ms,
        "MCP stdio server bound to a role"
    );
    let mut server = super::server::McpServer::new(Arc::new(db)).with_session(session);
    server.run().await
}

/// Apply CLI `--auto-branch` / `--branch-ttl-secs` / `--proposal-by-default` overrides to `[mcp]` config.
pub fn apply_cli_branch_overrides(
    mcp: &mut crate::config::McpConfig,
    auto_branch: bool,
    branch_ttl_secs: Option<u64>,
    proposal_by_default: bool,
) {
    if auto_branch {
        mcp.auto_session_branch = true;
    }
    if proposal_by_default {
        mcp.proposal_by_default = true;
        mcp.auto_session_branch = true;
    }
    if let Some(secs) = branch_ttl_secs {
        mcp.session_branch_ttl_ms = Some(secs.saturating_mul(1_000));
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn cli_auto_branch_overrides_mcp_config() {
        let mut cfg = crate::config::McpConfig::default();
        assert!(!cfg.auto_session_branch);
        assert!(!cfg.proposal_by_default);
        apply_cli_branch_overrides(&mut cfg, true, Some(120), true);
        assert!(cfg.auto_session_branch);
        assert!(cfg.proposal_by_default);
        assert_eq!(cfg.session_branch_ttl_ms, Some(120_000));
    }
}
