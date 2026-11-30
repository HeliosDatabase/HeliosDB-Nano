//! Online HA and replication operations (`ha-online`).
//!
//! Server processes (`heliosdb-nano start`) install a [`NodeOpsHost`] via
//! [`install`]. Statements executed over the PostgreSQL wire are answered by
//! the session handler (with admin-session verification); statements reaching
//! [`EmbeddedDatabase`] without an installed server host for that engine
//! instance are refused with SQLSTATE `55000` explaining that online HA
//! operations run on a server node.

pub mod membership;
pub mod operator_fence;
pub mod settings;
pub mod statement;

use crate::runtime_config::RuntimeConfig;
use crate::{Column, DataType, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};
use async_trait::async_trait;
use parking_lot::RwLock;
use statement::{OnlineHaStatement, TargetRole};
use std::sync::Arc;

/// One row of a `CHECK` / dry-run preflight result (`(check, ok, detail)`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckRow {
    pub check: &'static str,
    pub ok: bool,
    pub detail: String,
}

impl CheckRow {
    pub fn into_tuple(self) -> Tuple {
        Tuple::new(vec![
            Value::String(self.check.to_string()),
            Value::Boolean(self.ok),
            Value::String(self.detail),
        ])
    }
}

/// Schema for every `CHECK` statement (`check text, ok boolean, detail text`).
pub fn check_schema() -> Schema {
    Schema::new(vec![
        Column::new("check", DataType::Text),
        Column::new("ok", DataType::Boolean),
        Column::new("detail", DataType::Text),
    ])
}

/// Structured error returned by an online HA operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OnlineOpError {
    pub sqlstate: &'static str,
    pub message: String,
    pub hint: Option<String>,
}

impl OnlineOpError {
    pub fn not_implemented(what: &str) -> Self {
        Self {
            sqlstate: "55000",
            message: format!("{what} is not available on this node"),
            hint: None,
        }
    }

    pub fn into_engine_error(self) -> Error {
        match self.sqlstate {
            "42601" => Error::sql_parse(self.message),
            "22023" => Error::query_execution(self.message),
            _ => Error::Generic(format!("{}: {}", crate::error::HA_SERVER_ONLY, self.message)),
        }
    }
}

/// Server-side host callbacks installed by `heliosdb-nano start`.
#[async_trait]
pub trait NodeOpsHost: Send + Sync {
    /// Whether `instance_id` belongs to this server node (its active store or placeholder).
    fn serves_instance(&self, instance_id: u64) -> bool;

    /// The server's live `RuntimeConfig`, if persistent/configured.
    fn runtime_config(&self) -> Option<Arc<RuntimeConfig>>;

    /// Placeholder database to swap onto a session before releasing the store (`DEMOTE`, `SET PRIMARY`).
    fn placeholder_for_release(&self) -> Option<Arc<EmbeddedDatabase>> {
        None
    }

    async fn check_role(&self, _role: TargetRole) -> Vec<CheckRow> {
        vec![CheckRow {
            check: "role",
            ok: false,
            detail: "online role transition is not available on this host".to_string(),
        }]
    }

    async fn set_role(&self, _role: TargetRole) -> std::result::Result<(String, String), OnlineOpError> {
        Err(OnlineOpError::not_implemented("ALTER REPLICATION SET ROLE"))
    }

    async fn check_remove_standby(&self, _target: &str, _force: bool) -> Vec<CheckRow> {
        vec![CheckRow {
            check: "standby",
            ok: false,
            detail: "standby membership is not available on this host".to_string(),
        }]
    }

    async fn remove_standby(
        &self,
        _target: &str,
        _force: bool,
    ) -> std::result::Result<(String, String), OnlineOpError> {
        Err(OnlineOpError::not_implemented("ALTER REPLICATION REMOVE STANDBY"))
    }

    async fn check_refuse_standby(&self, _node_id: &str) -> Vec<CheckRow> {
        vec![CheckRow {
            check: "standby",
            ok: false,
            detail: "standby deny-list is not available on this host".to_string(),
        }]
    }

    async fn refuse_standby(&self, _node_id: &str) -> std::result::Result<(String, String), OnlineOpError> {
        Err(OnlineOpError::not_implemented("ALTER REPLICATION REFUSE STANDBY"))
    }

    async fn check_admit_standby(&self, _node_id: &str) -> Vec<CheckRow> {
        vec![CheckRow {
            check: "standby",
            ok: false,
            detail: "standby deny-list is not available on this host".to_string(),
        }]
    }

    async fn admit_standby(&self, _node_id: &str) -> std::result::Result<(String, String), OnlineOpError> {
        Err(OnlineOpError::not_implemented("ALTER REPLICATION ADMIT STANDBY"))
    }

    async fn check_set_primary(&self, _primary_host: &str) -> Vec<CheckRow> {
        vec![CheckRow {
            check: "standby",
            ok: false,
            detail: "online standby re-pointing is not available on this host".to_string(),
        }]
    }

    async fn set_primary(&self, _primary_host: &str) -> std::result::Result<(String, u64, String), OnlineOpError> {
        Err(OnlineOpError::not_implemented("ALTER REPLICATION SET PRIMARY"))
    }

    async fn check_fence(&self) -> Vec<CheckRow> {
        vec![CheckRow {
            check: "node",
            ok: false,
            detail: "operator fence is not available on this host".to_string(),
        }]
    }

    async fn fence_by_operator(&self) -> std::result::Result<(u64, u64, u64), OnlineOpError> {
        Err(OnlineOpError::not_implemented("FENCE"))
    }

    async fn check_unfence(&self, _force: bool) -> Vec<CheckRow> {
        vec![CheckRow {
            check: "node",
            ok: false,
            detail: "operator unfence is not available on this host".to_string(),
        }]
    }

    async fn unfence_by_operator(&self, _force: bool) -> std::result::Result<(u64, String), OnlineOpError> {
        Err(OnlineOpError::not_implemented("UNFENCE"))
    }

    async fn check_demote(&self, _primary_host: &str, _force: bool) -> Vec<CheckRow> {
        vec![CheckRow {
            check: "node",
            ok: false,
            detail: "online demotion is not available on this host".to_string(),
        }]
    }

    async fn demote_to(
        &self,
        _primary_host: &str,
        _force: bool,
    ) -> std::result::Result<(String, u64, u64, String), OnlineOpError> {
        Err(OnlineOpError::not_implemented("DEMOTE"))
    }

    async fn archive_list_json(&self) -> std::result::Result<String, OnlineOpError> {
        Err(OnlineOpError::not_implemented("SHOW ARCHIVE LIST"))
    }

    async fn archive_verify_json(&self, _deep: bool) -> std::result::Result<String, OnlineOpError> {
        Err(OnlineOpError::not_implemented("SHOW ARCHIVE VERIFY"))
    }

    async fn archive_gaps_json(&self, _from: Option<u64>) -> std::result::Result<String, OnlineOpError> {
        Err(OnlineOpError::not_implemented("SHOW ARCHIVE GAPS"))
    }

    async fn archive_prune_json(
        &self,
        _dry_run: bool,
        _recovery_window: Option<String>,
        _max_bytes: Option<String>,
        _disk_reserve: Option<String>,
    ) -> std::result::Result<String, OnlineOpError> {
        Err(OnlineOpError::not_implemented("ALTER REPLICATION PRUNE ARCHIVE"))
    }

    async fn standby_verify_json(
        &self,
        _against: Option<String>,
        _leaf_bytes: Option<u32>,
    ) -> std::result::Result<String, OnlineOpError> {
        Err(OnlineOpError::not_implemented("SHOW STANDBY VERIFY"))
    }
}

static HOST: RwLock<Option<Arc<dyn NodeOpsHost>>> = RwLock::new(None);

/// Install the server's [`NodeOpsHost`].
pub fn install(host: Arc<dyn NodeOpsHost>) {
    *HOST.write() = Some(host);
}

/// Clear the installed [`NodeOpsHost`] on server shutdown.
pub fn uninstall() {
    *HOST.write() = None;
}

/// Retrieve the installed [`NodeOpsHost`] if it serves `instance_id`.
pub fn host_for_instance(instance_id: u64) -> Option<Arc<dyn NodeOpsHost>> {
    HOST.read()
        .as_ref()
        .filter(|host| host.serves_instance(instance_id))
        .cloned()
}

/// Explanation returned when an online HA statement is invoked on an embedded
/// `EmbeddedDatabase` without a server host (SQLSTATE `55000`).
pub fn embedded_refusal(action: &str) -> Error {
    Error::Generic(format!(
        "{}: `{action}` runs on a server node (`heliosdb-nano start`); this database is opened in embedded mode",
        crate::error::HA_SERVER_ONLY
    ))
}

impl EmbeddedDatabase {
    fn check_online_ha_admin(&self, action: &str) -> Result<()> {
        crate::admin::require_admin_for_statement(
            action,
            |role| matches!(self.storage.catalog().get_role(role), Ok(Some(record)) if record.rolsuper),
        )
    }

    /// Engine-level interception for `execute` (`Ok(None)` when not an online HA statement).
    pub(crate) fn try_handle_online_ha_statement(&self, sql: &str) -> Result<Option<u64>> {
        let Some(parsed) = statement::parse(sql) else {
            return Ok(None);
        };
        let stmt = parsed.map_err(Error::sql_parse)?;
        let action = stmt.action_name();
        self.check_online_ha_admin(action)?;
        let Some(host) = host_for_instance(self.storage.instance_id()) else {
            return Err(embedded_refusal(action));
        };
        if self.global_txn_visible() {
            return Err(Error::transaction(format!(
                "{action} {}",
                crate::error::CANNOT_RUN_IN_TRANSACTION_BLOCK_MARKER
            )));
        }
        match stmt {
            OnlineHaStatement::SetSetting {
                check: false,
                key,
                value,
                force,
            } => {
                let rc = host.runtime_config().unwrap_or_else(|| Arc::clone(&self.runtime_config));
                settings::apply_set(&rc, &key, value.as_deref(), force).map_err(OnlineOpError::into_engine_error)?;
                Ok(Some(0))
            }
            OnlineHaStatement::SetSetting { check: true, .. } => Ok(Some(0)),
            _ => Err(Error::Generic(format!(
                "{}: `{action}` is answered by the server's PostgreSQL session (`heliosdb-nano ha` or psql over the admin socket)",
                crate::error::HA_SERVER_ONLY
            ))),
        }
    }

    /// Engine-level interception for `query` / `run_statement` (`Ok(None)` when not an online HA statement).
    pub(crate) fn try_handle_online_ha_query(&self, sql: &str) -> Result<Option<(Vec<Tuple>, Arc<Schema>)>> {
        let Some(parsed) = statement::parse(sql) else {
            return Ok(None);
        };
        let stmt = parsed.map_err(Error::sql_parse)?;
        let action = stmt.action_name();
        self.check_online_ha_admin(action)?;
        let Some(host) = host_for_instance(self.storage.instance_id()) else {
            return Err(embedded_refusal(action));
        };
        if self.global_txn_visible() {
            return Err(Error::transaction(format!(
                "{action} {}",
                crate::error::CANNOT_RUN_IN_TRANSACTION_BLOCK_MARKER
            )));
        }
        match stmt {
            OnlineHaStatement::SetSetting {
                check: true,
                key,
                value,
                force,
            } => {
                let rc = host.runtime_config().unwrap_or_else(|| Arc::clone(&self.runtime_config));
                let (rows, _) = settings::evaluate_set_checks(&rc, &key, value.as_deref(), force);
                let tuples = rows.into_iter().map(CheckRow::into_tuple).collect();
                Ok(Some((tuples, Arc::new(check_schema()))))
            }
            OnlineHaStatement::SetSetting {
                check: false,
                key,
                value,
                force,
            } => {
                let rc = host.runtime_config().unwrap_or_else(|| Arc::clone(&self.runtime_config));
                let (k, v, detail) = settings::apply_set(&rc, &key, value.as_deref(), force)
                    .map_err(OnlineOpError::into_engine_error)?;
                let schema = Arc::new(Schema::new(vec![
                    Column::new("parameter", DataType::Text),
                    Column::new("value", DataType::Text),
                    Column::new("detail", DataType::Text),
                ]));
                let row = Tuple::new(vec![Value::String(k), Value::String(v), Value::String(detail)]);
                Ok(Some((vec![row], schema)))
            }
            _ => Err(Error::Generic(format!(
                "{}: `{action}` is answered by the server's PostgreSQL session (`heliosdb-nano ha` or psql over the admin socket)",
                crate::error::HA_SERVER_ONLY
            ))),
        }
    }
}
