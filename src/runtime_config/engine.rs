//! The configuration statements on a database handle.

use super::statement::{is_select_pg_reload_conf, parse, ConfigStatement};
use super::{ReloadReport, RuntimeConfig};
use crate::{DataType, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};
use std::sync::Arc;

impl EmbeddedDatabase {
    /// The configuration layers of this handle (`ALTER SYSTEM`, reload).
    pub fn runtime_config(&self) -> &Arc<RuntimeConfig> {
        &self.runtime_config
    }

    /// Re-read the config file and `heliosdb.auto.conf` and apply the
    /// reloadable settings: what `SELECT pg_reload_conf()`, `RELOAD CONFIG`
    /// and SIGHUP do. Not restricted: the caller decides who may reload.
    ///
    /// # Errors
    ///
    /// A file that does not load or validate; then nothing changed.
    pub fn reload_config(&self) -> Result<ReloadReport> {
        self.runtime_config.reload()
    }

    /// Administrators only (`crate::admin`); an embedded handle passes.
    fn require_config_admin(&self, action: &str) -> Result<()> {
        crate::admin::require_admin_for_statement(action, |role| {
            matches!(self.storage.catalog().get_role(role), Ok(Some(record)) if record.rolsuper)
        })
    }

    /// Run one configuration statement.
    fn run_config_statement(&self, statement: ConfigStatement) -> Result<()> {
        match statement {
            ConfigStatement::AlterSystem { key, value } => {
                self.require_config_admin("ALTER SYSTEM")?;
                if self.in_transaction() {
                    return Err(Error::transaction("ALTER SYSTEM cannot run inside a transaction block"));
                }
                self.runtime_config.alter_system(&key, value.as_deref())
            }
            ConfigStatement::AlterSystemResetAll => {
                self.require_config_admin("ALTER SYSTEM")?;
                if self.in_transaction() {
                    return Err(Error::transaction("ALTER SYSTEM cannot run inside a transaction block"));
                }
                self.runtime_config.alter_system_reset_all()
            }
            ConfigStatement::Reload => {
                self.require_config_admin("RELOAD CONFIG")?;
                self.reload_config().map(|_| ())
            }
        }
    }

    /// The command-tag surface (`execute`): `ALTER SYSTEM …` and `RELOAD
    /// CONFIG`. `Ok(None)`: not a configuration statement.
    pub(crate) fn try_handle_config_statement(&self, sql: &str) -> Result<Option<u64>> {
        if is_select_pg_reload_conf(sql) {
            self.require_config_admin("pg_reload_conf")?;
            self.reload_config()?;
            return Ok(Some(1));
        }
        let Some(parsed) = parse(sql) else {
            return Ok(None);
        };
        let statement = parsed.map_err(Error::sql_parse)?;
        self.run_config_statement(statement)?;
        Ok(Some(0))
    }

    /// The result-set surface (`query`): the same statements, and `SELECT
    /// pg_reload_conf()` answering one boolean row as PostgreSQL does.
    pub(crate) fn try_handle_config_query(&self, sql: &str) -> Result<Option<(Vec<Tuple>, Arc<Schema>)>> {
        if is_select_pg_reload_conf(sql) {
            self.require_config_admin("pg_reload_conf")?;
            self.reload_config()?;
            let row = Tuple {
                values: vec![Value::Boolean(true)],
                row_id: None,
                branch_id: None,
            };
            return Ok(Some((vec![row], Self::typed_result_schema("pg_reload_conf", DataType::Boolean))));
        }
        let Some(parsed) = parse(sql) else {
            return Ok(None);
        };
        let statement = parsed.map_err(Error::sql_parse)?;
        self.run_config_statement(statement)?;
        Ok(Some((Vec::new(), Self::empty_result_schema())))
    }
}
