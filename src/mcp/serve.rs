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
/// # Errors
/// The database cannot be opened, or the role may not serve MCP.
pub async fn serve_stdio(data_dir: &Path, config: Option<&Path>, role: &str) -> Result<()> {
    let (db, mcp) = match config {
        Some(path) => {
            let mut config = Config::from_file(path)?;
            config.storage.memory_only = false;
            config.storage.path = Some(data_dir.to_path_buf());
            let mcp = config.mcp.clone();
            (EmbeddedDatabase::with_config(config)?, mcp)
        }
        None => (EmbeddedDatabase::new(data_dir)?, crate::config::McpConfig::default()),
    };
    let session = super::principal::session_from_config(&db, &mcp, role)
        .map_err(|e| Error::config(format!("MCP cannot start: {}", e.message)))?;
    tracing::info!(role, session = session.id(), "MCP stdio server bound to a role");
    let mut server = super::server::McpServer::new(Arc::new(db)).with_session(session);
    server.run().await
}
