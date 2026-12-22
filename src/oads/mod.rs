#![forbid(unsafe_code)]
//! OADS v0.1 runtime (`OADS-001` SpecTX + `OADS-002` BranchGym).

pub mod core;
pub mod guard_eval;
pub mod gym_provider;
pub mod proposal_store;
pub mod signer;
pub mod spectx_provider;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use dashmap::DashMap;

use self::core::error::OadsError;
use self::core::spectx::SpecTxStmt;
use self::proposal_store::ProposalStore;
use self::signer::DprSigner;
use crate::{EmbeddedDatabase, Result, Tuple, Value};

/// Shared per-engine OADS runtime stored on `EmbeddedDatabase`.
/// Non-OADS hot paths touch only `AtomicUsize::load(Relaxed)`.
pub struct OadsRuntime {
    pub proposal_store: Arc<ProposalStore>,
    pub signer: Arc<DprSigner>,
    pub gym: Arc<gym_provider::BranchGymCoordinator>,
    pub promote_lock: parking_lot::Mutex<()>,
    session_proposals: DashMap<i32, String>,
    active_proposal_sessions: AtomicUsize,
}

impl Default for OadsRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl OadsRuntime {
    #[must_use]
    pub fn new() -> Self {
        Self {
            proposal_store: Arc::new(ProposalStore::new()),
            signer: Arc::new(DprSigner::from_env_or_generate()),
            gym: Arc::new(gym_provider::BranchGymCoordinator::new()),
            promote_lock: parking_lot::Mutex::new(()),
            session_proposals: DashMap::new(),
            active_proposal_sessions: AtomicUsize::new(0),
        }
    }

    pub fn load_from_storage(&self, storage: &crate::storage::StorageEngine) -> Result<()> {
        self.proposal_store.load_from_storage(storage)
    }

    #[inline]
    pub fn has_active_proposals(&self) -> bool {
        self.proposal_store.has_active_proposals()
    }

    #[inline]
    pub fn has_active_proposal_sessions(&self) -> bool {
        self.active_proposal_sessions.load(Ordering::Relaxed) > 0
    }

    pub fn active_proposal_for_pid(&self, pid: i32) -> Option<String> {
        if !self.has_active_proposal_sessions() {
            return None;
        }
        self.session_proposals.get(&pid).map(|v| v.clone())
    }

    pub fn bind_caller_proposal(
        &self,
        db: &EmbeddedDatabase,
        proposal_name: &str,
        branch_name: &str,
    ) -> std::result::Result<(), OadsError> {
        db.storage
            .bind_current_session_branch_for_oads(branch_name)
            .map_err(|e| OadsError::Internal(format!("bind proposal branch failed: {e}")))?;
        let pid = current_backend_pid_or_zero();
        if self
            .session_proposals
            .insert(pid, proposal_name.to_string())
            .is_none()
        {
            self.active_proposal_sessions
                .fetch_add(1, Ordering::Release);
        }
        Ok(())
    }

    pub fn unbind_caller_proposal_to_main(&self, db: &EmbeddedDatabase, proposal_name: &str) {
        let pid = current_backend_pid_or_zero();
        let matches = self
            .session_proposals
            .get(&pid)
            .is_some_and(|v| v.as_str() == proposal_name);
        if matches && self.session_proposals.remove(&pid).is_some() {
            #[allow(deprecated)] // `try_update` needs Rust 1.95; the MSRV is 1.88
            let _ = self
                .active_proposal_sessions
                .fetch_update(Ordering::Release, Ordering::Relaxed, |n| {
                    Some(n.saturating_sub(1))
                });
            let _ = db.storage.bind_current_session_branch_for_oads("main");
        }
    }

    /// Check active proposal fast-fail rules for `DROP` / `TRUNCATE` inside a proposal branch.
    pub fn record_and_check_proposal_ddl(
        &self,
        db: &EmbeddedDatabase,
        sql: &str,
    ) -> std::result::Result<(), OadsError> {
        if !self.has_active_proposals() {
            return Ok(());
        }
        let Some(active_branch) = db.storage.active_branch() else {
            return Ok(());
        };
        let Some(mut rec) = self.proposal_store.get_by_branch(&active_branch.name) else {
            return Ok(());
        };
        let guards = self.proposal_store.list_guards();
        let (is_drop, is_truncate) = guard_eval::fast_fail_ddl_in_proposal(&guards, sql)?;
        if is_drop || is_truncate {
            if is_drop {
                rec.ddl_drop_count = rec.ddl_drop_count.saturating_add(1);
            }
            if is_truncate {
                rec.has_truncate = true;
            }
            let _ = self.proposal_store.upsert_proposal(&db.storage, rec);
        }
        Ok(())
    }
}

/// Zero-allocation prefix check for OADS control verbs (`SpecTX` + `BranchGym`) so
/// `branch_statement_gate` never takes an outer `BranchHold` on a branch that the
/// statement is about to promote, drop, or switch away from.
#[must_use]
pub(crate) fn is_oads_sql_prefix(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    let Some(&first) = trimmed.as_bytes().first() else {
        return false;
    };
    if !matches!(
        first.to_ascii_uppercase(),
        b'B' | b'C' | b'D' | b'S' | b'P' | b'A' | b'R' | b'F'
    ) {
        return false;
    }
    let mut words = trimmed.split_ascii_whitespace();
    let (Some(w0), Some(w1)) = (words.next(), words.next()) else {
        return false;
    };
    (w0.eq_ignore_ascii_case("BEGIN") && w1.eq_ignore_ascii_case("PROPOSAL"))
        || (w0.eq_ignore_ascii_case("CREATE") && w1.eq_ignore_ascii_case("GUARD"))
        || (w0.eq_ignore_ascii_case("CREATE")
            && w1.eq_ignore_ascii_case("OR")
            && words.next().is_some_and(|w| w.eq_ignore_ascii_case("REPLACE"))
            && words.next().is_some_and(|w| w.eq_ignore_ascii_case("GUARD")))
        || (w0.eq_ignore_ascii_case("DROP")
            && (w1.eq_ignore_ascii_case("GUARD") || w1.eq_ignore_ascii_case("PROPOSAL")))
        || (w0.eq_ignore_ascii_case("SHOW")
            && (w1.eq_ignore_ascii_case("GUARDS")
                || w1.eq_ignore_ascii_case("PROPOSALS")
                || (w1.eq_ignore_ascii_case("GYM")
                    && words.next().is_some_and(|w| w.eq_ignore_ascii_case("BATCHES")))))
        || (w0.eq_ignore_ascii_case("DIFF") && w1.eq_ignore_ascii_case("PROPOSAL"))
        || (w0.eq_ignore_ascii_case("PROVE") && w1.eq_ignore_ascii_case("PROPOSAL"))
        || ((w0.eq_ignore_ascii_case("PROMOTE") || w0.eq_ignore_ascii_case("COMMIT"))
            && w1.eq_ignore_ascii_case("PROPOSAL"))
        || ((w0.eq_ignore_ascii_case("ABORT") || w0.eq_ignore_ascii_case("ROLLBACK"))
            && w1.eq_ignore_ascii_case("PROPOSAL"))
        || (w0.eq_ignore_ascii_case("REVERT") && w1.eq_ignore_ascii_case("PROPOSAL"))
        || (w0.eq_ignore_ascii_case("RACE")
            && (w1.eq_ignore_ascii_case("PROPOSALS")
                || (w1.bytes().all(|b| b.is_ascii_digit())
                    && words.next().is_some_and(|w| w.eq_ignore_ascii_case("PROPOSALS")))))
        || ((w0.eq_ignore_ascii_case("FORK") || w0.eq_ignore_ascii_case("DESTROY"))
            && w1.eq_ignore_ascii_case("GYM")
            && words.next().is_some_and(|w| w.eq_ignore_ascii_case("BATCH")))
}

fn current_backend_pid_or_zero() -> i32 {
    crate::session_scoped_state_tls()
        .map(|s| s.backend_pid())
        .unwrap_or(0)
}

fn require_superuser_for_oads(
    db: &EmbeddedDatabase,
    action: &str,
) -> std::result::Result<(), OadsError> {
    let principal = crate::privileges::access::current_principal(&db.storage);
    let is_super = crate::privileges::catalog::snapshot(&db.storage)
        .map_err(|e| OadsError::Internal(e.to_string()))?
        .is_superuser(&principal);
    if !is_super {
        return Err(OadsError::PermissionDenied(format!(
            "only superuser may {action}"
        )));
    }
    Ok(())
}

/// Execute a parsed `GymStmt` returning `(columns, rows)`.
pub fn execute_gym_stmt(
    db: &EmbeddedDatabase,
    stmt: &self::core::branchgym::GymStmt,
) -> Result<(Vec<String>, Vec<Tuple>)> {
    use self::core::branchgym::{ForkBatchRequest, GymStmt};
    match stmt {
        GymStmt::ForkBatch {
            batch_id,
            count,
            parent,
            max_delta_bytes,
            ttl_secs,
        } => {
            let resp = db.oads_runtime.gym.fork_batch(
                db,
                &ForkBatchRequest {
                    batch_id: Some(batch_id.clone()),
                    parent: parent.clone(),
                    count: *count,
                    ttl_ms: if *ttl_secs > 0 {
                        Some(ttl_secs.saturating_mul(1_000))
                    } else {
                        None
                    },
                    max_delta_bytes: *max_delta_bytes,
                },
            )?;
            Ok((
                vec![
                    "batch_id".into(),
                    "parent".into(),
                    "count".into(),
                    "elapsed_ms".into(),
                ],
                vec![Tuple {
                    values: vec![
                        Value::String(resp.batch_id),
                        Value::String(resp.parent),
                        Value::Int8(resp.branches.len() as i64),
                        Value::Float8(resp.elapsed_ms),
                    ],
                    row_id: None,
                    branch_id: None,
                }],
            ))
        }
        GymStmt::DestroyBatch { batch_id } => {
            let dropped = db.oads_runtime.gym.destroy_batch(db, batch_id)?;
            Ok((
                vec!["batch_id".into(), "dropped_branches".into()],
                vec![Tuple {
                    values: vec![Value::String(batch_id.clone()), Value::Int8(dropped as i64)],
                    row_id: None,
                    branch_id: None,
                }],
            ))
        }
        GymStmt::ShowBatches => {
            let rows = db
                .oads_runtime
                .gym
                .list_batches()
                .into_iter()
                .map(|b| Tuple {
                    values: vec![
                        Value::String(b.batch_id),
                        Value::String(b.parent),
                        Value::Int8(b.branches.len() as i64),
                        b.max_delta_bytes
                            .map(|m| Value::Int8(m as i64))
                            .unwrap_or(Value::Null),
                    ],
                    row_id: None,
                    branch_id: None,
                })
                .collect();
            Ok((
                vec![
                    "batch_id".into(),
                    "parent".into(),
                    "count".into(),
                    "max_delta_bytes".into(),
                ],
                rows,
            ))
        }
    }
}

/// Execute a parsed `SpecTxStmt` returning `(columns, rows)`.
pub fn execute_spectx_stmt(
    db: &EmbeddedDatabase,
    stmt: &SpecTxStmt,
) -> Result<(Vec<String>, Vec<Tuple>)> {
    let rt = &db.oads_runtime;
    match stmt {
        SpecTxStmt::BeginProposal(spec) => {
            let rec = spectx_provider::begin_proposal(db, rt, spec, true)?;
            Ok((
                vec![
                    "proposal_id".into(),
                    "name".into(),
                    "branch".into(),
                    "parent".into(),
                    "state".into(),
                ],
                vec![Tuple {
                    values: vec![
                        Value::String(rec.proposal_id),
                        Value::String(rec.name),
                        Value::String(rec.branch_name),
                        Value::String(rec.parent_branch),
                        Value::String(format!("{:?}", rec.state).to_ascii_lowercase()),
                    ],
                    row_id: None,
                    branch_id: None,
                }],
            ))
        }
        SpecTxStmt::CreateGuard(spec) => {
            require_superuser_for_oads(db, "manage SpecTX guards")?;
            rt.proposal_store.put_guard(&db.storage, spec.clone())?;
            Ok((
                vec!["guard".into(), "status".into()],
                vec![Tuple {
                    values: vec![Value::String(spec.name.clone()), Value::String("created".into())],
                    row_id: None,
                    branch_id: None,
                }],
            ))
        }
        SpecTxStmt::DropGuard { name, if_exists } => {
            require_superuser_for_oads(db, "manage SpecTX guards")?;
            rt.proposal_store
                .drop_guard(&db.storage, name, *if_exists)?;
            Ok((vec![], vec![]))
        }
        SpecTxStmt::ShowGuards => {
            let cols = vec![
                "name".into(),
                "target_table".into(),
                "kind".into(),
                "severity".into(),
                "timeout_ms".into(),
            ];
            let rows = rt
                .proposal_store
                .list_guards()
                .into_iter()
                .map(|g| Tuple {
                    values: vec![
                        Value::String(g.name),
                        g.target_table.map(Value::String).unwrap_or(Value::Null),
                        Value::String(serde_json::to_string(&g.kind).unwrap_or_default()),
                        Value::String(format!("{:?}", g.severity).to_ascii_lowercase()),
                        Value::Int8(g.timeout_ms as i64),
                    ],
                    row_id: None,
                    branch_id: None,
                })
                .collect();
            Ok((cols, rows))
        }
        SpecTxStmt::ShowProposals => {
            let cols = vec![
                "proposal_id".into(),
                "name".into(),
                "branch".into(),
                "state".into(),
                "author".into(),
                "dpr_digest".into(),
            ];
            let rows = rt
                .proposal_store
                .list_proposals()
                .into_iter()
                .map(|p| Tuple {
                    values: vec![
                        Value::String(p.proposal_id),
                        Value::String(p.name),
                        Value::String(p.branch_name),
                        Value::String(format!("{:?}", p.state).to_ascii_lowercase()),
                        Value::String(p.author),
                        p.dpr_digest.map(Value::String).unwrap_or(Value::Null),
                    ],
                    row_id: None,
                    branch_id: None,
                })
                .collect();
            Ok((cols, rows))
        }
        SpecTxStmt::DiffProposal { name } => {
            let rec = spectx_provider::require_proposal(rt, name)?;
            let schema = db
                .storage
                .compare_branch_schemas(&rec.branch_name, &rec.parent_branch)
                .unwrap_or_default();
            let patches = db
                .storage
                .generate_branch_patch(&rec.branch_name, &rec.parent_branch, None)?;
            let conflicts = db
                .storage
                .branch_conflicts(&rec.branch_name, &rec.parent_branch)?;
            let cols = vec![
                "proposal".into(),
                "schema_changes".into(),
                "row_changes".into(),
                "conflicts".into(),
                "patch_json".into(),
            ];
            let patch_json = serde_json::json!({
                "schema": schema,
                "rows": patches,
                "conflicts": conflicts,
            })
            .to_string();
            Ok((
                cols,
                vec![Tuple {
                    values: vec![
                        Value::String(rec.name),
                        Value::Int8(schema.len() as i64),
                        Value::Int8(patches.len() as i64),
                        Value::Int8(conflicts.len() as i64),
                        Value::String(patch_json),
                    ],
                    row_id: None,
                    branch_id: None,
                }],
            ))
        }
        SpecTxStmt::ProveProposal { name, sign_mode } => {
            let manifest = spectx_provider::prove_proposal(db, rt, name, *sign_mode)?;
            let json = serde_json::to_string(&manifest)
                .map_err(|e| crate::Error::internal(format!("serialize manifest: {e}")))?;
            Ok((
                vec![
                    "proposal".into(),
                    "manifest_sha256".into(),
                    "signature_alg".into(),
                    "all_passed".into(),
                    "manifest_json".into(),
                ],
                vec![Tuple {
                    values: vec![
                        Value::String(manifest.proposal_name),
                        manifest
                            .manifest_sha256
                            .map(Value::String)
                            .unwrap_or(Value::Null),
                        Value::String(manifest.signature_alg),
                        Value::Boolean(manifest.all_block_guards_passed),
                        Value::String(json),
                    ],
                    row_id: None,
                    branch_id: None,
                }],
            ))
        }
        SpecTxStmt::PromoteProposal {
            name,
            require_proof,
            expected_sha256,
            with_rebase,
            approval_token,
        } => {
            let rec = spectx_provider::promote_proposal(
                db,
                rt,
                name,
                *require_proof,
                expected_sha256.as_deref(),
                *with_rebase,
                approval_token.as_deref(),
            )?;
            Ok((
                vec!["proposal".into(), "state".into(), "promoted_scn".into()],
                vec![Tuple {
                    values: vec![
                        Value::String(rec.name),
                        Value::String("promoted".into()),
                        rec.promoted_scn
                            .map(|s| Value::Int8(s as i64))
                            .unwrap_or(Value::Null),
                    ],
                    row_id: None,
                    branch_id: None,
                }],
            ))
        }
        SpecTxStmt::AbortProposal { name, if_exists } => {
            spectx_provider::abort_proposal(db, rt, name, *if_exists)?;
            Ok((vec![], vec![]))
        }
        SpecTxStmt::RevertProposal {
            name,
            approval_token,
        } => {
            let rec = spectx_provider::revert_proposal(db, rt, name, approval_token.as_deref())?;
            Ok((
                vec!["proposal".into(), "state".into()],
                vec![Tuple {
                    values: vec![Value::String(rec.name), Value::String("reverted".into())],
                    row_id: None,
                    branch_id: None,
                }],
            ))
        }
        SpecTxStmt::RaceProposals {
            proposals,
            score_expr,
            descending,
            timeout_ms,
            discard_losers,
            promote_winner,
        } => {
            let res = spectx_provider::race_proposals(
                db,
                rt,
                proposals,
                score_expr,
                *descending,
                *timeout_ms,
                *discard_losers,
                *promote_winner,
            )?;
            let json = serde_json::to_string(&res).unwrap_or_default();
            Ok((
                vec!["winner".into(), "promoted".into(), "result_json".into()],
                vec![Tuple {
                    values: vec![
                        res.winner.map(Value::String).unwrap_or(Value::Null),
                        Value::Boolean(res.promoted),
                        Value::String(json),
                    ],
                    row_id: None,
                    branch_id: None,
                }],
            ))
        }
    }
}
