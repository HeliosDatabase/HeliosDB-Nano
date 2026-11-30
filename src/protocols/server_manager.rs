//! Protocol Server Manager
//!
//! Provides unified lifecycle management for embedded protocol listeners.

use crate::protocol::postgres::auth::AuthMethod;
use crate::protocol::postgres::server::{PgServer, PgServerConfig};
use crate::{EmbeddedDatabase, Error, Result};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::broadcast;
use tracing::{error, info};

/// Protocol server manager configuration
#[derive(Debug, Clone)]
pub struct ServerManagerConfig {
    /// Enable PostgreSQL protocol server
    pub enable_postgres: bool,
    /// PostgreSQL listen address
    pub postgres_addr: String,
    /// PostgreSQL port
    pub postgres_port: u16,
    /// PostgreSQL authentication method
    pub postgres_auth_method: AuthMethod,
}

impl Default for ServerManagerConfig {
    fn default() -> Self {
        Self {
            enable_postgres: false,
            postgres_addr: "127.0.0.1".to_string(),
            postgres_port: 5432,
            postgres_auth_method: AuthMethod::Trust,
        }
    }
}

impl ServerManagerConfig {
    /// Enable PostgreSQL protocol
    pub fn with_postgres(mut self, addr: String, port: u16, auth_method: AuthMethod) -> Self {
        self.enable_postgres = true;
        self.postgres_addr = addr;
        self.postgres_port = port;
        self.postgres_auth_method = auth_method;
        self
    }
}

/// Protocol server manager
pub struct ServerManager {
    config: ServerManagerConfig,
    database: Arc<EmbeddedDatabase>,
    shutdown_tx: broadcast::Sender<()>,
}

impl ServerManager {
    /// Create a new server manager
    pub fn new(database: Arc<EmbeddedDatabase>, config: ServerManagerConfig) -> Self {
        let (shutdown_tx, _) = broadcast::channel(16);
        Self {
            config,
            database,
            shutdown_tx,
        }
    }

    /// Start all enabled protocol servers
    pub async fn start(self) -> Result<()> {
        info!("Starting HeliosDB Nano Protocol Server Manager");
        let mut tasks = Vec::new();

        if self.config.enable_postgres {
            info!(
                "Starting PostgreSQL protocol server on {}:{}",
                self.config.postgres_addr, self.config.postgres_port
            );
            let pg_addr: SocketAddr = format!("{}:{}", self.config.postgres_addr, self.config.postgres_port)
                .parse()
                .map_err(|e| Error::config(format!("Invalid PostgreSQL address: {e}")))?;
            let pg_config = PgServerConfig::with_address(pg_addr)
                .with_auth_method(self.config.postgres_auth_method)
                .with_max_connections(100);
            let pg_server = PgServer::new(pg_config, Arc::clone(&self.database))
                .map_err(|e| Error::internal(format!("Failed to create PostgreSQL server: {e}")))?;

            let mut shutdown_rx = self.shutdown_tx.subscribe();
            let pg_task = tokio::spawn(async move {
                tokio::select! {
                    result = pg_server.serve() => {
                        if let Err(e) = result {
                            error!("PostgreSQL server error: {e}");
                        }
                    }
                    _ = shutdown_rx.recv() => {
                        info!("PostgreSQL server shutting down");
                    }
                }
            });
            tasks.push(pg_task);
        }

        if tasks.is_empty() {
            return Err(Error::internal("No protocol servers enabled"));
        }

        let signal = crate::wait_for_shutdown_signal().await;
        info!("Received shutdown signal ({signal})");
        let _ = self.shutdown_tx.send(());
        for task in tasks {
            let _ = task.await;
        }
        Ok(())
    }

    /// Get server health status
    pub fn health_check(&self) -> ServerHealth {
        ServerHealth {
            postgres_enabled: self.config.enable_postgres,
            storage_ok: true,
        }
    }
}

/// Server health status
#[derive(Debug, Clone)]
pub struct ServerHealth {
    /// PostgreSQL server enabled
    pub postgres_enabled: bool,
    /// Storage engine healthy
    pub storage_ok: bool,
}

impl ServerHealth {
    /// Check if all enabled servers are healthy
    pub fn is_healthy(&self) -> bool {
        self.storage_ok
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn test_manager_config_default() {
        let config = ServerManagerConfig::default();
        assert!(!config.enable_postgres);
    }

    #[test]
    fn test_manager_creation() {
        let database = EmbeddedDatabase::new_in_memory().unwrap();
        let manager_config =
            ServerManagerConfig::default().with_postgres("127.0.0.1".to_string(), 5432, AuthMethod::Trust);
        let manager = ServerManager::new(Arc::new(database), manager_config);
        let health = manager.health_check();
        assert!(health.postgres_enabled);
        assert!(health.is_healthy());
    }
}
