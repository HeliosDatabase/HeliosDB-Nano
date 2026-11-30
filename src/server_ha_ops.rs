//! Server-side [`NodeOpsHost`] implementation for `heliosdb-nano start`.

use crate::NodeSwitchover;
use heliosdb_nano::replication::fence::SharedArchive;
use heliosdb_nano::replication::ha_state::{ha_state, HARole};
use heliosdb_nano::replication::history::read_primary_history;
use heliosdb_nano::replication::online_ops::membership::{
    evaluate_admit_standby, evaluate_refuse_standby, evaluate_remove_standby, execute_admit_standby,
    execute_refuse_standby, execute_remove_standby,
};
use heliosdb_nano::replication::online_ops::operator_fence::{
    evaluate_fence_checks, evaluate_unfence_checks, execute_operator_fence, execute_operator_unfence,
};
use heliosdb_nano::replication::online_ops::statement::TargetRole;
use heliosdb_nano::replication::online_ops::{CheckRow, NodeOpsHost, OnlineOpError};
use heliosdb_nano::replication::promote::switchover::{self, DemotionHost, DemotionPlan};
use heliosdb_nano::runtime_config::RuntimeConfig;
use heliosdb_nano::EmbeddedDatabase;
use std::net::SocketAddr;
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
    pub(crate) pg_addr: SocketAddr,
    pub(crate) tls_cert: Option<PathBuf>,
    pub(crate) tls_key: Option<PathBuf>,
}

impl ServerNodeOps {
    fn pair_uses_tls(switchover: &NodeSwitchover) -> bool {
        switchover.ha.replication_tls.primary_tls == Some(true)
            || heliosdb_nano::standby_posture::node_block().is_some_and(|b| b.tls)
    }

    async fn evaluate_set_primary(
        &self,
        primary_host: &str,
    ) -> (Vec<CheckRow>, Option<(Arc<NodeSwitchover>, Uuid, u64, bool)>) {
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
        if role != HARole::Standby {
            rows.push(CheckRow {
                check: "role",
                ok: false,
                detail: format!(
                    "ALTER REPLICATION SET PRIMARY runs on a physical standby; this node's role is {} (use DEMOTE TO '<host:port>' on a primary)",
                    role.as_str()
                ),
            });
            return (rows, None);
        }
        rows.push(CheckRow {
            check: "role",
            ok: true,
            detail: "node role is standby".to_string(),
        });

        let Some(ref switchover) = self.switchover else {
            rows.push(CheckRow {
                check: "standby_runtime",
                ok: false,
                detail: "online standby re-pointing is not available on an archive-only or in-memory standby"
                    .to_string(),
            });
            return (rows, None);
        };
        rows.push(CheckRow {
            check: "standby_runtime",
            ok: true,
            detail: "physical standby supervisor ready".to_string(),
        });

        let standby_epoch = {
            let db = Arc::clone(&self.serving_db.borrow());
            if db.storage.is_physical_standby() {
                db.storage.replication_epoch()
            } else {
                heliosdb_nano::standby_posture::standby().map_or(1, |h| h.snapshot().epoch)
            }
        };

        match switchover.probe_repoint_target(target, standby_epoch).await {
            Ok((history, target_epoch, pair_tls)) => {
                rows.push(CheckRow {
                    check: "target_primary",
                    ok: true,
                    detail: format!(
                        "verified target {target} serving dataset {history} at epoch {target_epoch} (standby epoch {standby_epoch})"
                    ),
                });
                (rows, Some((Arc::clone(switchover), history, target_epoch, pair_tls)))
            }
            Err(err) => {
                rows.push(CheckRow {
                    check: "target_primary",
                    ok: false,
                    detail: err,
                });
                (rows, None)
            }
        }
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

    async fn check_role(&self, target: TargetRole) -> Vec<CheckRow> {
        let current = ha_state().get_role();
        let is_standby_store = self.serving_db.borrow().storage.is_physical_standby();
        if current == HARole::Standby || is_standby_store {
            return vec![CheckRow {
                check: "role",
                ok: false,
                detail: "this node is a physical standby; use `SELECT pg_promote(true, 60)` to promote it".to_string(),
            }];
        }
        let Some(ref switchover) = self.switchover else {
            return vec![CheckRow {
                check: "persistence",
                ok: false,
                detail: "online role transitions require a persistent server data directory".to_string(),
            }];
        };

        match target {
            TargetRole::Primary => {
                if current == HARole::Primary {
                    return vec![CheckRow {
                        check: "role",
                        ok: true,
                        detail: "already serving as primary (idempotent)".to_string(),
                    }];
                }
                let (mut rows, bound) = switchover
                    .evaluate_role_primary(
                        self.runtime_config.as_deref(),
                        self.pg_addr,
                        self.tls_cert.as_ref(),
                        self.tls_key.as_ref(),
                        false,
                    )
                    .await;
                drop(bound);
                rows.insert(
                    0,
                    CheckRow {
                        check: "role",
                        ok: true,
                        detail: "transitioning standalone -> primary".to_string(),
                    },
                );
                rows
            }
            TargetRole::Standalone => {
                if current == HARole::Standalone {
                    return vec![CheckRow {
                        check: "role",
                        ok: true,
                        detail: "already running in standalone mode (idempotent)".to_string(),
                    }];
                }
                let standbys = ha_state().standby_count();
                if standbys > 0 {
                    return vec![
                        CheckRow {
                            check: "role",
                            ok: true,
                            detail: "node role is primary".to_string(),
                        },
                        CheckRow {
                            check: "attached_standbys",
                            ok: false,
                            detail: format!(
                                "refusing SET ROLE STANDALONE: {standbys} standby(s) are still registered; stop or REMOVE STANDBY them first"
                            ),
                        },
                    ];
                }
                vec![
                    CheckRow {
                        check: "role",
                        ok: true,
                        detail: "transitioning primary -> standalone".to_string(),
                    },
                    CheckRow {
                        check: "attached_standbys",
                        ok: true,
                        detail: "0 standbys attached".to_string(),
                    },
                ]
            }
        }
    }

    async fn set_role(&self, target: TargetRole) -> std::result::Result<(String, String), OnlineOpError> {
        let current = ha_state().get_role();
        let is_standby_store = self.serving_db.borrow().storage.is_physical_standby();
        if current == HARole::Standby || is_standby_store {
            return Err(OnlineOpError {
                sqlstate: "55000",
                message: "this node is a physical standby; use `SELECT pg_promote(true, 60)` to promote it".to_string(),
                hint: None,
            });
        }
        let Some(ref switchover) = self.switchover else {
            return Err(OnlineOpError {
                sqlstate: "55000",
                message: "online role transitions require a persistent server data directory".to_string(),
                hint: None,
            });
        };

        match target {
            TargetRole::Primary => {
                if current == HARole::Primary {
                    return Ok((
                        "primary".to_string(),
                        "already serving as primary (idempotent)".to_string(),
                    ));
                }
                let (rows, prepared) = switchover
                    .evaluate_role_primary(
                        self.runtime_config.as_deref(),
                        self.pg_addr,
                        self.tls_cert.as_ref(),
                        self.tls_key.as_ref(),
                        true,
                    )
                    .await;
                let Some((ha, tls, bound)) = prepared else {
                    let msg = rows
                        .into_iter()
                        .find(|r| !r.ok)
                        .map_or_else(|| "SET ROLE PRIMARY preflight failed".to_string(), |r| r.detail);
                    return Err(OnlineOpError {
                        sqlstate: "55000",
                        message: msg,
                        hint: None,
                    });
                };
                switchover
                    .execute_set_role_primary(ha, tls, bound)
                    .await
                    .map_err(|message| OnlineOpError {
                        sqlstate: "55000",
                        message,
                        hint: None,
                    })
            }
            TargetRole::Standalone => {
                if current == HARole::Standalone {
                    return Ok((
                        "standalone".to_string(),
                        "already running in standalone mode (idempotent)".to_string(),
                    ));
                }
                let standbys = ha_state().standby_count();
                if standbys > 0 {
                    return Err(OnlineOpError {
                        sqlstate: "55000",
                        message: format!(
                            "refusing SET ROLE STANDALONE: {standbys} standby(s) are still registered; stop or REMOVE STANDBY them first"
                        ),
                        hint: None,
                    });
                }
                switchover
                    .execute_set_role_standalone()
                    .await
                    .map_err(|message| OnlineOpError {
                        sqlstate: "55000",
                        message,
                        hint: None,
                    })
            }
        }
    }

    async fn check_remove_standby(&self, target: &str, force: bool) -> Vec<CheckRow> {
        evaluate_remove_standby(target, force).0
    }

    async fn remove_standby(&self, target: &str, force: bool) -> std::result::Result<(String, String), OnlineOpError> {
        let dir = self.data_dir.clone();
        let target = target.to_string();
        tokio::task::spawn_blocking(move || execute_remove_standby(dir.as_deref(), &target, force))
            .await
            .map_err(|e| OnlineOpError {
                sqlstate: "55000",
                message: format!("remove standby worker failed: {e}"),
                hint: None,
            })?
    }

    async fn check_refuse_standby(&self, target: &str) -> Vec<CheckRow> {
        evaluate_refuse_standby(self.data_dir.as_deref(), target).0
    }

    async fn refuse_standby(&self, target: &str) -> std::result::Result<(String, String), OnlineOpError> {
        let dir = self.data_dir.clone();
        let target = target.to_string();
        tokio::task::spawn_blocking(move || execute_refuse_standby(dir.as_deref(), &target))
            .await
            .map_err(|e| OnlineOpError {
                sqlstate: "55000",
                message: format!("refuse standby worker failed: {e}"),
                hint: None,
            })?
    }

    async fn check_admit_standby(&self, target: &str) -> Vec<CheckRow> {
        evaluate_admit_standby(self.data_dir.as_deref(), target).0
    }

    async fn admit_standby(&self, target: &str) -> std::result::Result<(String, String), OnlineOpError> {
        let dir = self.data_dir.clone();
        let target = target.to_string();
        tokio::task::spawn_blocking(move || execute_admit_standby(dir.as_deref(), &target))
            .await
            .map_err(|e| OnlineOpError {
                sqlstate: "55000",
                message: format!("admit standby worker failed: {e}"),
                hint: None,
            })?
    }

    async fn check_set_primary(&self, primary_host: &str) -> Vec<CheckRow> {
        self.evaluate_set_primary(primary_host).await.0
    }

    async fn set_primary(&self, primary_host: &str) -> std::result::Result<(String, u64, String), OnlineOpError> {
        let target = primary_host.trim().to_string();
        let (rows, checked) = self.evaluate_set_primary(&target).await;
        let Some((switchover, history, _target_epoch, pair_tls)) = checked else {
            let msg = rows
                .into_iter()
                .find(|r| !r.ok)
                .map_or_else(|| "SET PRIMARY preflight failed".to_string(), |r| r.detail);
            return Err(OnlineOpError {
                sqlstate: "55000",
                message: msg,
                hint: None,
            });
        };
        switchover
            .execute_repoint(&target, history, pair_tls)
            .await
            .map_err(|message| OnlineOpError {
                sqlstate: "55000",
                message,
                hint: None,
            })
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
