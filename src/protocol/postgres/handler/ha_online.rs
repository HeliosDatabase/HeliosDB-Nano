//! PostgreSQL wire execution of online HA and replication statements (`ha-online`).

use super::{PgConnectionHandler, TransactionStatus};
use crate::network::protocol::sqlstate;
use crate::replication::online_ops::{
    self, check_schema, settings,
    statement::{OnlineHaStatement, TargetRole},
    CheckRow, OnlineOpError,
};
use crate::{Column, DataType, Result, Schema, Tuple, Value};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub(crate) fn statement_result_schema(stmt: &OnlineHaStatement) -> Schema {
    match stmt {
        OnlineHaStatement::SetSetting { check: true, .. }
        | OnlineHaStatement::SetRole { check: true, .. }
        | OnlineHaStatement::RemoveStandby { check: true, .. }
        | OnlineHaStatement::RefuseStandby { check: true, .. }
        | OnlineHaStatement::AdmitStandby { check: true, .. }
        | OnlineHaStatement::SetPrimary { check: true, .. }
        | OnlineHaStatement::Fence { check: true }
        | OnlineHaStatement::Unfence { check: true, .. }
        | OnlineHaStatement::Demote { check: true, .. } => check_schema(),
        OnlineHaStatement::SetSetting { check: false, .. } => Schema::new(vec![
            Column::new("parameter", DataType::Text),
            Column::new("value", DataType::Text),
            Column::new("detail", DataType::Text),
        ]),
        OnlineHaStatement::SetRole { check: false, .. } => Schema::new(vec![
            Column::new("role", DataType::Text),
            Column::new("detail", DataType::Text),
        ]),
        OnlineHaStatement::RemoveStandby { check: false, .. }
        | OnlineHaStatement::RefuseStandby { check: false, .. }
        | OnlineHaStatement::AdmitStandby { check: false, .. } => Schema::new(vec![
            Column::new("node_id", DataType::Text),
            Column::new("detail", DataType::Text),
        ]),
        OnlineHaStatement::SetPrimary { check: false, .. } => Schema::new(vec![
            Column::new("primary_host", DataType::Text),
            Column::new("epoch", DataType::Int8),
            Column::new("detail", DataType::Text),
        ]),
        OnlineHaStatement::Fence { check: false } => Schema::new(vec![
            Column::new("epoch", DataType::Int8),
            Column::new("final_sequence", DataType::Int8),
            Column::new("fenced_at", DataType::Int8),
        ]),
        OnlineHaStatement::Unfence { check: false, .. } => Schema::new(vec![
            Column::new("epoch", DataType::Int8),
            Column::new("detail", DataType::Text),
        ]),
        OnlineHaStatement::Demote { check: false, .. } => Schema::new(vec![
            Column::new("primary_host", DataType::Text),
            Column::new("epoch", DataType::Int8),
            Column::new("final_sequence", DataType::Int8),
            Column::new("this_node", DataType::Text),
        ]),
        OnlineHaStatement::ShowArchiveList
        | OnlineHaStatement::ShowArchiveVerify { .. }
        | OnlineHaStatement::ShowArchiveGaps { .. }
        | OnlineHaStatement::PruneArchive { .. }
        | OnlineHaStatement::ShowStandbyVerify { .. } => Schema::new(vec![Column::new("payload", DataType::Text)]),
    }
}

impl<S> PgConnectionHandler<S>
where
    S: AsyncReadExt + AsyncWriteExt + Unpin,
{
    pub(crate) async fn answer_online_ha(
        &mut self,
        parsed: std::result::Result<OnlineHaStatement, String>,
        extended: Option<&[i16]>,
    ) -> Result<()> {
        if self.transaction_status == TransactionStatus::Failed {
            return if extended.is_some() {
                self.send_extended_failed_transaction_error().await
            } else {
                self.send_failed_transaction_error().await
            };
        }

        let stmt = match parsed {
            Ok(stmt) => stmt,
            Err(syntax) => {
                return self
                    .send_online_ha_error(extended, sqlstate::SYNTAX_ERROR, &syntax, None)
                    .await;
            }
        };

        let action = stmt.action_name();
        if let Some(denied) = self.admin_denial(action) {
            return self
                .send_online_ha_error(extended, sqlstate::INSUFFICIENT_PRIVILEGE, &denied, None)
                .await;
        }

        if !stmt.is_read_only_inspection()
            && (self.transaction_status != TransactionStatus::Idle || self.implicit_transaction)
        {
            let msg = format!("{action} cannot run inside a transaction block");
            return self
                .send_online_ha_error(extended, sqlstate::ACTIVE_SQL_TRANSACTION, &msg, None)
                .await;
        }

        let Some(host) = online_ops::host_for_instance(self.database.storage.instance_id()) else {
            let msg = format!(
                "{}: `{action}` runs on a server node (`heliosdb-nano start`); this database is opened in embedded mode",
                crate::error::HA_SERVER_ONLY
            );
            return self
                .send_online_ha_error(extended, sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE, &msg, None)
                .await;
        };

        let schema = statement_result_schema(&stmt);
        match self.execute_online_ha_statement(&host, stmt).await {
            Ok(rows) => match extended {
                None => {
                    self.send_query_result(&schema, &rows).await?;
                    self.send_ready_for_query().await
                }
                Some(formats) => {
                    let plan = crate::protocol::postgres::codec::wire_plan(&schema, formats);
                    let tag = format!("SELECT {}", rows.len());
                    self.send_data_rows_with_formats(&rows, &plan).await?;
                    self.send_command_complete(&tag).await?;
                    self.flush().await
                }
            },
            Err(err) => {
                self.send_online_ha_error(extended, err.sqlstate, &err.message, err.hint)
                    .await
            }
        }
    }

    async fn send_online_ha_error(
        &mut self,
        extended: Option<&[i16]>,
        code: &str,
        message: &str,
        hint: Option<String>,
    ) -> Result<()> {
        if extended.is_some() {
            self.mark_transaction_failed_after_error();
            self.suppress_ready_for_query = false;
            self.awaiting_sync_after_error = true;
            self.send_error_message("ERROR", code, message, None, hint).await?;
            self.flush().await
        } else {
            self.send_error("ERROR", code, message, None, hint).await
        }
    }

    async fn execute_online_ha_statement(
        &mut self,
        host: &Arc<dyn online_ops::NodeOpsHost>,
        stmt: OnlineHaStatement,
    ) -> std::result::Result<Vec<Tuple>, OnlineOpError> {
        match stmt {
            OnlineHaStatement::SetSetting {
                check: true,
                key,
                value,
                force,
            } => {
                let rc = host
                    .runtime_config()
                    .unwrap_or_else(|| Arc::clone(&self.database.runtime_config));
                let (rows, _) = settings::evaluate_set_checks(&rc, &key, value.as_deref(), force);
                Ok(rows.into_iter().map(CheckRow::into_tuple).collect())
            }
            OnlineHaStatement::SetSetting {
                check: false,
                key,
                value,
                force,
            } => {
                let rc = host
                    .runtime_config()
                    .unwrap_or_else(|| Arc::clone(&self.database.runtime_config));
                let val_owned = value.clone();
                let (k, v, detail) =
                    tokio::task::spawn_blocking(move || settings::apply_set(&rc, &key, val_owned.as_deref(), force))
                        .await
                        .map_err(|e| OnlineOpError {
                            sqlstate: "55000",
                            message: format!("settings worker failed: {e}"),
                            hint: None,
                        })??;
                Ok(vec![Tuple::new(vec![
                    Value::String(k),
                    Value::String(v),
                    Value::String(detail),
                ])])
            }
            OnlineHaStatement::SetRole { check: true, role } => {
                let rows = host.check_role(role).await;
                Ok(rows.into_iter().map(CheckRow::into_tuple).collect())
            }
            OnlineHaStatement::SetRole { check: false, role } => {
                let (role_str, detail) = host.set_role(role).await?;
                if role == TargetRole::Standalone {
                    // Nothing terminates existing read/write sessions when closing replication port.
                }
                Ok(vec![Tuple::new(vec![Value::String(role_str), Value::String(detail)])])
            }
            OnlineHaStatement::RemoveStandby {
                check: true,
                target,
                force,
            } => {
                let rows = host.check_remove_standby(&target, force).await;
                Ok(rows.into_iter().map(CheckRow::into_tuple).collect())
            }
            OnlineHaStatement::RemoveStandby {
                check: false,
                target,
                force,
            } => {
                let (id, detail) = host.remove_standby(&target, force).await?;
                Ok(vec![Tuple::new(vec![Value::String(id), Value::String(detail)])])
            }
            OnlineHaStatement::RefuseStandby { check: true, node_id } => {
                let rows = host.check_refuse_standby(&node_id).await;
                Ok(rows.into_iter().map(CheckRow::into_tuple).collect())
            }
            OnlineHaStatement::RefuseStandby { check: false, node_id } => {
                let (id, detail) = host.refuse_standby(&node_id).await?;
                Ok(vec![Tuple::new(vec![Value::String(id), Value::String(detail)])])
            }
            OnlineHaStatement::AdmitStandby { check: true, node_id } => {
                let rows = host.check_admit_standby(&node_id).await;
                Ok(rows.into_iter().map(CheckRow::into_tuple).collect())
            }
            OnlineHaStatement::AdmitStandby { check: false, node_id } => {
                let (id, detail) = host.admit_standby(&node_id).await?;
                Ok(vec![Tuple::new(vec![Value::String(id), Value::String(detail)])])
            }
            OnlineHaStatement::SetPrimary {
                check: true,
                primary_host,
            } => {
                let rows = host.check_set_primary(&primary_host).await;
                Ok(rows.into_iter().map(CheckRow::into_tuple).collect())
            }
            OnlineHaStatement::SetPrimary {
                check: false,
                primary_host,
            } => {
                // Run preflight before releasing this session's store so a refusal leaves the session intact.
                let checks = host.check_set_primary(&primary_host).await;
                if let Some(failed) = checks.iter().find(|row| !row.ok) {
                    return Err(OnlineOpError {
                        sqlstate: "55000",
                        message: failed.detail.clone(),
                        hint: None,
                    });
                }
                if let Some(ticket) = &self.session_ticket {
                    ticket.set_exempt(true);
                }
                if let Some(placeholder) = host.placeholder_for_release() {
                    self.release_database_for_promotion(placeholder);
                }
                let result = host.set_primary(&primary_host).await;
                if let Some(ticket) = &self.session_ticket {
                    ticket.set_exempt(false);
                }
                self.owe_termination(format!(
                    "terminating connection: standby re-pointed to primary {primary_host}; reconnect"
                ));
                let (endpoint, epoch, detail) = result?;
                Ok(vec![Tuple::new(vec![
                    Value::String(endpoint),
                    Value::Int8(i64::try_from(epoch).unwrap_or(i64::MAX)),
                    Value::String(detail),
                ])])
            }
            OnlineHaStatement::Fence { check: true } => {
                let rows = host.check_fence().await;
                Ok(rows.into_iter().map(CheckRow::into_tuple).collect())
            }
            OnlineHaStatement::Fence { check: false } => {
                // Exempt the FENCE caller's admin session from pushed termination
                // and mark it admitted after fence so it stays alive read-only.
                let was_admitted = self.admitted_after_fence;
                self.admitted_after_fence = true;
                if let Some(ticket) = &self.session_ticket {
                    ticket.set_exempt(true);
                }
                let outcome = host.fence_by_operator().await;
                if let Some(ticket) = &self.session_ticket {
                    ticket.set_exempt(false);
                }
                if outcome.is_err() && !crate::standby_posture::is_fenced() {
                    self.admitted_after_fence = was_admitted;
                }
                let (epoch, final_seq, fenced_at) = outcome?;
                Ok(vec![Tuple::new(vec![
                    Value::Int8(i64::try_from(epoch).unwrap_or(i64::MAX)),
                    Value::Int8(i64::try_from(final_seq).unwrap_or(i64::MAX)),
                    Value::Int8(i64::try_from(fenced_at).unwrap_or(i64::MAX)),
                ])])
            }
            OnlineHaStatement::Unfence { check: true, force } => {
                let rows = host.check_unfence(force).await;
                Ok(rows.into_iter().map(CheckRow::into_tuple).collect())
            }
            OnlineHaStatement::Unfence { check: false, force } => {
                let (epoch, detail) = host.unfence_by_operator(force).await?;
                Ok(vec![Tuple::new(vec![
                    Value::Int8(i64::try_from(epoch).unwrap_or(i64::MAX)),
                    Value::String(detail),
                ])])
            }
            OnlineHaStatement::Demote {
                check: true,
                primary_host,
                force,
            } => {
                let rows = host.check_demote(&primary_host, force).await;
                Ok(rows.into_iter().map(CheckRow::into_tuple).collect())
            }
            OnlineHaStatement::Demote {
                check: false,
                primary_host,
                force,
            } => {
                let checks = host.check_demote(&primary_host, force).await;
                if let Some(failed) = checks.iter().find(|row| !row.ok) {
                    return Err(OnlineOpError {
                        sqlstate: "55000",
                        message: failed.detail.clone(),
                        hint: None,
                    });
                }
                if let Some(ticket) = &self.session_ticket {
                    ticket.set_exempt(true);
                }
                if let Some(placeholder) = host.placeholder_for_release() {
                    self.release_database_for_promotion(placeholder);
                }
                let result = host.demote_to(&primary_host, force).await;
                let term_msg = match &result {
                    Ok((host_ep, ep, _, _)) => format!(
                        "terminating connection: this node was demoted into a standby of {host_ep} (epoch {ep}); reconnect"
                    ),
                    Err(_) => {
                        "terminating connection: the demotion did not complete (its error says what to run); reconnect"
                            .to_string()
                    }
                };
                self.owe_termination(term_msg);
                let (host_ep, epoch, final_seq, this_node) = result?;
                Ok(vec![Tuple::new(vec![
                    Value::String(host_ep),
                    Value::Int8(i64::try_from(epoch).unwrap_or(i64::MAX)),
                    Value::Int8(i64::try_from(final_seq).unwrap_or(i64::MAX)),
                    Value::String(this_node),
                ])])
            }
            OnlineHaStatement::ShowArchiveList => {
                let payload = host.archive_list_json().await?;
                Ok(vec![Tuple::new(vec![Value::String(payload)])])
            }
            OnlineHaStatement::ShowArchiveVerify { deep } => {
                let payload = host.archive_verify_json(deep).await?;
                Ok(vec![Tuple::new(vec![Value::String(payload)])])
            }
            OnlineHaStatement::ShowArchiveGaps { from } => {
                let payload = host.archive_gaps_json(from).await?;
                Ok(vec![Tuple::new(vec![Value::String(payload)])])
            }
            OnlineHaStatement::PruneArchive {
                dry_run,
                recovery_window,
                max_bytes,
                disk_reserve,
            } => {
                let payload = host
                    .archive_prune_json(dry_run, recovery_window, max_bytes, disk_reserve)
                    .await?;
                Ok(vec![Tuple::new(vec![Value::String(payload)])])
            }
            OnlineHaStatement::ShowStandbyVerify { against, leaf_bytes } => {
                let payload = host.standby_verify_json(against, leaf_bytes).await?;
                Ok(vec![Tuple::new(vec![Value::String(payload)])])
            }
        }
    }
}
