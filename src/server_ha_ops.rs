//! Server-side [`NodeOpsHost`] implementation for `heliosdb-nano start`.

use crate::NodeSwitchover;
use heliosdb_nano::replication::fence::SharedArchive;
use heliosdb_nano::replication::ha_state::{ha_state, HARole};
use heliosdb_nano::replication::history::read_primary_history;
use heliosdb_nano::replication::online_ops::operator_fence::{
    evaluate_fence_checks, evaluate_unfence_checks, execute_operator_fence, execute_operator_unfence,
};
use heliosdb_nano::replication::online_ops::{CheckRow, NodeOpsHost, OnlineOpError};
use heliosdb_nano::replication::promote::switchover::{self, DemotionHost, DemotionPlan};
use heliosdb_nano::runtime_config::RuntimeConfig;
use heliosdb_nano::EmbeddedDatabase;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::watch;
use uuid::Uuid;

pub(crate) struct ServerNodeOps {
    pub(crate) serving_db: watch::Receiver<Arc<EmbeddedDatabase>>,
    pub(crate) placeholder: Option<Arc<EmbeddedDatabase>>,
    pub(crate) runtime_config: Option<Arc<RuntimeConfig>>,
    pub(crate) data_dir: Option<PathBuf>,
    pub(crate) switchover: Option<Arc<NodeSwitchover>>,
    pub(crate) active_archive: Arc<parking_lot::Mutex<Option<SharedArchive>>>,
}

impl ServerNodeOps {
    fn pair_uses_tls(switchover: &NodeSwitchover) -> bool {
        switchover.ha.replication_tls.primary_tls == Some(true)
            || heliosdb_nano::standby_posture::node_block().is_some_and(|b| b.tls)
    }

    async fn evaluate_demote(
        &self,
        primary_host: &str,
        force: bool,
    ) -> (Vec<CheckRow>, Option<(Arc<NodeSwitchover>, DemotionPlan, String)>) {
        let mut rows = Vec::new();
        let target = primary_host.trim();
        if target.is_empty() {
            rows.push(CheckRow {
                check: "target_primary",
                ok: false,
                detail: "target primary endpoint must not be empty".to_string(),
            });
            return (rows, None);
        }

        let role = ha_state().get_role();
        let current_db = Arc::clone(&self.serving_db.borrow());
        if role == HARole::Standby || current_db.storage.is_physical_standby() {
            rows.push(CheckRow {
                check: "role",
                ok: false,
                detail: "this node is already a physical standby; use ALTER REPLICATION SET PRIMARY '<host:port>' to re-point it".to_string(),
            });
            return (rows, None);
        }
        rows.push(CheckRow {
            check: "role",
            ok: true,
            detail: format!("node role is {}", role.as_str()),
        });
        drop(current_db);

        let Some(ref switchover) = self.switchover else {
            rows.push(CheckRow {
                check: "switchover_host",
                ok: false,
                detail: "in-process demotion is not configured on this server".to_string(),
            });
            return (rows, None);
        };
        if let Some(ref reason) = switchover.blocked {
            rows.push(CheckRow {
                check: "switchover_host",
                ok: false,
                detail: reason.clone(),
            });
            return (rows, None);
        }
        let Some(store) = switchover.store.lock().clone() else {
            rows.push(CheckRow {
                check: "switchover_host",
                ok: false,
                detail: "this node currently holds no primary store to demote".to_string(),
            });
            return (rows, None);
        };
        let our_epoch = store.storage.replication_epoch();
        let final_seq = store.storage.db().latest_sequence_number();
        let already_fenced = store.storage.write_gate().is_fenced();
        drop(store);
        rows.push(CheckRow {
            check: "switchover_host",
            ok: true,
            detail: format!(
                "in-process demotion host ready (epoch {our_epoch}, {})",
                if already_fenced {
                    "already fenced"
                } else {
                    "active; will fence before rewind"
                }
            ),
        });

        let history = match read_primary_history(&switchover.data_dir) {
            Ok(Some(h)) => h,
            Ok(None) => {
                rows.push(CheckRow {
                    check: "history",
                    ok: false,
                    detail: format!(
                        "{} carries no primary dataset history; rebuild with `heliosdb-nano recover --from-primary --replace --data-dir {} --primary-host {target}`",
                        switchover.data_dir.display(),
                        switchover.data_dir.display()
                    ),
                });
                return (rows, None);
            }
            Err(err) => {
                rows.push(CheckRow {
                    check: "history",
                    ok: false,
                    detail: format!("cannot read primary dataset history: {err}"),
                });
                return (rows, None);
            }
        };
        rows.push(CheckRow {
            check: "history",
            ok: true,
            detail: format!("dataset history {history}"),
        });

        if !already_fenced && !force {
            let connected = ha_state().standby_count();
            if connected > 0 {
                rows.push(CheckRow {
                    check: "attached_standbys",
                    ok: false,
                    detail: format!(
                        "{connected} standby(s) are still streaming from this active primary; FENCE first, re-point them, or pass DEMOTE ... FORCE"
                    ),
                });
                return (rows, None);
            }
        }

        match <NodeSwitchover as DemotionHost>::rewind_check(switchover.as_ref()).await {
            Ok(detail) => rows.push(CheckRow {
                check: "rewind_census",
                ok: true,
                detail,
            }),
            Err(err) => {
                rows.push(CheckRow {
                    check: "rewind_census",
                    ok: false,
                    detail: err,
                });
                return (rows, None);
            }
        }

        let pair_tls = Self::pair_uses_tls(switchover);
        match <NodeSwitchover as DemotionHost>::follow_plan(switchover.as_ref(), target, pair_tls) {
            Ok(plan_desc) => rows.push(CheckRow {
                check: "transport",
                ok: true,
                detail: format!("will follow {target} {plan_desc}"),
            }),
            Err(err) => {
                rows.push(CheckRow {
                    check: "transport",
                    ok: false,
                    detail: err,
                });
                return (rows, None);
            }
        }

        let (target_epoch, fenceable) = match switchover.probe_demote_target(target, history, pair_tls).await {
            Ok(res) => res,
            Err(err) => {
                rows.push(CheckRow {
                    check: "target_primary",
                    ok: false,
                    detail: format!("cannot verify target primary {target} for dataset {history}: {err}"),
                });
                return (rows, None);
            }
        };
        if !fenceable {
            rows.push(CheckRow {
                check: "target_primary",
                ok: false,
                detail: format!(
                    "target {target} is not serving as a primary (cannot demote into a standby of a non-primary)"
                ),
            });
            return (rows, None);
        }
        if target_epoch <= our_epoch {
            rows.push(CheckRow {
                check: "epoch",
                ok: false,
                detail: format!(
                    "target primary {target} serves epoch {target_epoch}, which is not newer than this node's epoch {our_epoch}; promote a standby to a newer epoch before demoting this primary"
                ),
            });
            return (rows, None);
        }
        rows.push(CheckRow {
            check: "target_primary",
            ok: true,
            detail: format!("verified primary {target} serving dataset {history} at newer epoch {target_epoch}"),
        });

        let this_node = ha_state()
            .get_config()
            .map_or_else(|| Uuid::nil().to_string(), |n| n.node_id.to_string());
        let plan = DemotionPlan {
            switchover: Uuid::new_v4(),
            history,
            from_epoch: our_epoch,
            to_epoch: target_epoch,
            final_sequence: final_seq,
            follow: target.to_string(),
            pair_tls,
        };
        (rows, Some((Arc::clone(switchover), plan, this_node)))
    }
}

#[async_trait::async_trait]
impl NodeOpsHost for ServerNodeOps {
    fn serves_instance(&self, instance_id: u64) -> bool {
        if self.serving_db.borrow().storage.instance_id() == instance_id {
            return true;
        }
        self.placeholder
            .as_ref()
            .is_some_and(|p| p.storage.instance_id() == instance_id)
    }

    fn runtime_config(&self) -> Option<Arc<RuntimeConfig>> {
        self.runtime_config.clone()
    }

    fn placeholder_for_release(&self) -> Option<Arc<EmbeddedDatabase>> {
        self.placeholder.clone()
    }

    async fn check_fence(&self) -> Vec<CheckRow> {
        let db = Arc::clone(&self.serving_db.borrow());
        let dir = self.data_dir.clone();
        tokio::task::spawn_blocking(move || evaluate_fence_checks(&db.storage, dir.as_deref()))
            .await
            .unwrap_or_else(|e| {
                vec![CheckRow {
                    check: "fence",
                    ok: false,
                    detail: format!("fence preflight worker failed: {e}"),
                }]
            })
    }

    async fn fence_by_operator(&self) -> std::result::Result<(u64, u64, u64), OnlineOpError> {
        let Some(dir) = self.data_dir.clone() else {
            return Err(OnlineOpError {
                sqlstate: "55000",
                message: "FENCE requires a persistent data directory (not in-memory)".to_string(),
                hint: None,
            });
        };
        let db = Arc::clone(&self.serving_db.borrow());
        let archive = self.active_archive.lock().clone();
        tokio::task::spawn_blocking(move || execute_operator_fence(&db.storage, &dir, archive.as_ref()))
            .await
            .map_err(|e| OnlineOpError {
                sqlstate: "55000",
                message: format!("operator fence worker failed: {e}"),
                hint: None,
            })?
    }

    async fn check_unfence(&self, force: bool) -> Vec<CheckRow> {
        let db = Arc::clone(&self.serving_db.borrow());
        let dir = self.data_dir.clone();
        tokio::task::spawn_blocking(move || evaluate_unfence_checks(&db.storage, dir.as_deref(), force).0)
            .await
            .unwrap_or_else(|e| {
                vec![CheckRow {
                    check: "unfence",
                    ok: false,
                    detail: format!("unfence preflight worker failed: {e}"),
                }]
            })
    }

    async fn unfence_by_operator(&self, force: bool) -> std::result::Result<(u64, String), OnlineOpError> {
        let Some(dir) = self.data_dir.clone() else {
            return Err(OnlineOpError {
                sqlstate: "55000",
                message: "UNFENCE requires a persistent data directory (not in-memory)".to_string(),
                hint: None,
            });
        };
        let db = Arc::clone(&self.serving_db.borrow());
        tokio::task::spawn_blocking(move || execute_operator_unfence(&db.storage, &dir, force))
            .await
            .map_err(|e| OnlineOpError {
                sqlstate: "55000",
                message: format!("operator unfence worker failed: {e}"),
                hint: None,
            })?
    }

    async fn check_demote(&self, primary_host: &str, force: bool) -> Vec<CheckRow> {
        self.evaluate_demote(primary_host, force).await.0
    }

    async fn demote_to(
        &self,
        primary_host: &str,
        force: bool,
    ) -> std::result::Result<(String, u64, u64, String), OnlineOpError> {
        let (rows, maybe_plan) = self.evaluate_demote(primary_host, force).await;
        let Some((switchover, mut plan, this_node)) = maybe_plan else {
            let reason = rows
                .into_iter()
                .find(|r| !r.ok)
                .map_or_else(|| "DEMOTE preflight failed".to_string(), |r| r.detail);
            return Err(OnlineOpError {
                sqlstate: "55000",
                message: reason,
                hint: None,
            });
        };

        // Ensure the store is durably fenced on disk before releasing it for in-place rewind.
        // Drop our Arc<EmbeddedDatabase> clone before calling `switchover.demote` so refcount reaches 1.
        {
            let maybe_store = switchover.store.lock().clone();
            if let Some(store) = maybe_store {
                if !store.storage.write_gate().is_fenced() {
                    let dir = switchover.data_dir.clone();
                    let archive = self.active_archive.lock().clone();
                    let (_, final_seq, _) = tokio::task::spawn_blocking(move || {
                        execute_operator_fence(&store.storage, &dir, archive.as_ref())
                    })
                    .await
                    .map_err(|e| OnlineOpError {
                        sqlstate: "55000",
                        message: format!("pre-demote fence worker failed: {e}"),
                        hint: None,
                    })??;
                    plan.final_sequence = final_seq;
                } else {
                    plan.final_sequence = store.storage.db().latest_sequence_number();
                }
            }
        }

        let target_epoch = plan.to_epoch;
        let final_seq = plan.final_sequence;
        let follow = plan.follow.clone();
        <NodeSwitchover as DemotionHost>::demote(switchover.as_ref(), plan)
            .await
            .map_err(|err| OnlineOpError {
                sqlstate: "55000",
                message: err.0,
                hint: None,
            })?;
        switchover::uninstall();
        Ok((follow, target_epoch, final_seq, this_node))
    }
}
