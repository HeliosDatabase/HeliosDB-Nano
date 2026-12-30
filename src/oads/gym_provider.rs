#![forbid(unsafe_code)]
//! `OADS-002` BranchGym coordinator: snapshot capture, vectorized `EPHEMERAL` fork pools,
//! sub-ms `RESET BRANCH`, parallel `step_batch` with `[BG001]` isolation, and read-only
//! `verify_batch` with GRPO advantage normalization.

use std::time::Instant;

use dashmap::DashMap;

use super::core::branchgym::{
    compute_grpo_advantages, CaptureSnapshotRequest, CaptureSnapshotResponse, ForkBatchRequest, ForkBatchResponse,
    GymBatchRecord, ResetBranchRequest, ResetBranchResponse, RewardOutcome, StepBatchRequest, StepBatchResponse,
    StepOutcome, VerifyBatchRequest, VerifyBatchResponse,
};
use super::core::canonical::sha256_hex;
use super::core::error::{sqlstate_for_message, OadsError};
use super::proposal_store::current_unix_ms;
use crate::api::models::data::value_to_json;
use crate::session::IsolationLevel;
use crate::storage::{branch_diff, BRANCH_STORAGE_MODE};
use crate::{EmbeddedDatabase, Value};

const SNAP_PREFIX: &str = "gym:snap:";
const MAX_PARALLEL_WORKERS: usize = 16;

pub struct BranchGymCoordinator {
    batches: DashMap<String, GymBatchRecord>,
}

impl Default for BranchGymCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl BranchGymCoordinator {
    #[must_use]
    pub fn new() -> Self {
        Self {
            batches: DashMap::new(),
        }
    }

    pub fn capture_snapshot(
        &self,
        db: &EmbeddedDatabase,
        req: &CaptureSnapshotRequest,
    ) -> Result<CaptureSnapshotResponse, OadsError> {
        let name = req.name.trim();
        if name.is_empty() {
            return Err(OadsError::InvalidSyntax("snapshot name cannot be empty".into()));
        }
        if req.branch != "main" && db.storage.resolve_active_branch(&req.branch).is_err() {
            return Err(OadsError::SnapshotNotFound(format!(
                "branch '{}' is not active",
                req.branch
            )));
        }
        let scn = db.storage.snapshot_manager().current_transaction_id().saturating_sub(1);
        let resp = CaptureSnapshotResponse {
            name: name.to_string(),
            branch: req.branch.clone(),
            scn,
            captured_at_ms: current_unix_ms(),
        };
        let key = format!("{SNAP_PREFIX}{name}");
        let encoded =
            serde_json::to_vec(&resp).map_err(|e| OadsError::Internal(format!("serialize gym snapshot: {e}")))?;
        db.storage
            .put_raw_kv(key.as_bytes(), &encoded)
            .map_err(|e| OadsError::Internal(e.to_string()))?;
        Ok(resp)
    }

    pub fn fork_batch(&self, db: &EmbeddedDatabase, req: &ForkBatchRequest) -> Result<ForkBatchResponse, OadsError> {
        if req.count == 0 {
            return Err(OadsError::InvalidSyntax("count must be >= 1".into()));
        }
        let count_u32 =
            u32::try_from(req.count).map_err(|_| OadsError::InvalidSyntax("count exceeds u32::MAX".into()))?;
        let batch_id = req.batch_id.clone().unwrap_or_else(|| {
            let id = uuid::Uuid::new_v4().simple().to_string();
            let short: String = id.chars().take(10).collect();
            format!("gym_{short}")
        });
        let (resolved_parent, pin_scn) =
            if req.parent != "main" && db.storage.resolve_active_branch(&req.parent).is_err() {
                let key = format!("{SNAP_PREFIX}{}", req.parent);
                match db.storage.get_raw_kv(key.as_bytes()) {
                    Ok(Some(bytes)) => {
                        let snap: CaptureSnapshotResponse = serde_json::from_slice(&bytes)
                            .map_err(|e| OadsError::Internal(format!("decode gym snapshot '{}': {e}", req.parent)))?;
                        (snap.branch, Some(snap.scn))
                    }
                    _ => {
                        return Err(OadsError::SnapshotNotFound(format!(
                            "branch or gym snapshot '{}' not found",
                            req.parent
                        )));
                    }
                }
            } else {
                (req.parent.clone(), None)
            };
        if db.storage.is_ghost_branch(&resolved_parent) {
            return Err(OadsError::MaskPolicyError(format!(
                "[GB001] ghost branch '{resolved_parent}' cannot be cloned into BranchGym"
            )));
        }
        let start = Instant::now();
        let created = db
            .storage
            .fork_ephemeral_batch(
                &resolved_parent,
                &batch_id,
                count_u32,
                req.ttl_ms,
                pin_scn,
                req.max_delta_bytes,
            )
            .map_err(|e| OadsError::Internal(format!("fork_ephemeral_batch failed: {e}")))?;
        let elapsed_ms = start.elapsed().as_secs_f64() * 1_000.0;
        let branches: Vec<String> = created.into_iter().map(|m| m.name).collect();
        let now_ms = current_unix_ms();
        let expires_at_ms = req.ttl_ms.map(|ttl| now_ms.saturating_add(ttl));

        self.batches.insert(
            batch_id.clone(),
            GymBatchRecord {
                batch_id: batch_id.clone(),
                parent: resolved_parent.clone(),
                branches: branches.clone(),
                created_at_ms: now_ms,
                expires_at_ms,
                max_delta_bytes: req.max_delta_bytes,
            },
        );
        Ok(ForkBatchResponse {
            batch_id,
            parent: resolved_parent,
            branches,
            elapsed_ms,
            max_delta_bytes: req.max_delta_bytes,
        })
    }

    fn validate_gym_branch(&self, db: &EmbeddedDatabase, branch: &str) -> Result<(), OadsError> {
        let trimmed = branch.trim();
        if trimmed.is_empty() || trimmed == "main" {
            return Err(OadsError::PermissionDenied(
                "[BG001] BranchGym cannot target 'main'".into(),
            ));
        }
        let owned = self
            .batches
            .iter()
            .any(|b| b.branches.iter().any(|name| name == trimmed));
        if !owned {
            return Err(OadsError::PermissionDenied(format!(
                "[BG001] branch '{trimmed}' is not an active BranchGym-owned rollout branch"
            )));
        }
        let meta = db.storage.get_branch(trimmed).map_err(|_| {
            OadsError::PermissionDenied(format!("[BG001] branch '{trimmed}' is not active"))
        })?;
        let is_ephemeral = meta
            .options
            .metadata
            .get(BRANCH_STORAGE_MODE)
            .is_some_and(|m| m.eq_ignore_ascii_case("ephemeral"));
        if !is_ephemeral || meta.state != crate::storage::BranchState::Active {
            return Err(OadsError::PermissionDenied(format!(
                "[BG001] branch '{trimmed}' is not an active EPHEMERAL BranchGym branch"
            )));
        }
        Ok(())
    }

    pub fn reset_branch(
        &self,
        db: &EmbeddedDatabase,
        req: &ResetBranchRequest,
    ) -> Result<ResetBranchResponse, OadsError> {
        self.validate_gym_branch(db, &req.branch)?;
        let start = Instant::now();
        db.storage
            .reset_branch(&req.branch, req.keep_snapshot)
            .map_err(|e| OadsError::Internal(format!("reset_branch failed: {e}")))?;
        let elapsed_us = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
        Ok(ResetBranchResponse {
            branch: req.branch.clone(),
            keep_snapshot: req.keep_snapshot,
            elapsed_us,
        })
    }

    pub fn step_batch(&self, db: &EmbeddedDatabase, req: &StepBatchRequest) -> Result<StepBatchResponse, OadsError> {
        let start = Instant::now();
        if req.steps.is_empty() {
            return Ok(StepBatchResponse {
                outcomes: Vec::new(),
                elapsed_ms: 0.0,
            });
        }
        for item in &req.steps {
            self.validate_gym_branch(db, &item.branch)?;
            validate_gym_step_sql(&item.sql)?;
        }
        let chunk_size = req.steps.len().div_ceil(MAX_PARALLEL_WORKERS.min(req.steps.len()));
        // The rows of a request's app user hold on the worker threads as well.
        let user = &crate::privileges::request::token_user();
        let mut outcomes: Vec<StepOutcome> = std::thread::scope(|scope| {
            let handles: Vec<_> = req
                .steps
                .chunks(chunk_size.max(1))
                .map(|chunk| {
                    scope.spawn(move || {
                        let _user = crate::privileges::request::act_for(user.clone());
                        chunk
                            .iter()
                            .map(|item| run_single_step(db, &item.branch, &item.sql, req.step_timeout_ms))
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            handles.into_iter().flat_map(|h| h.join().unwrap_or_default()).collect()
        });
        // Preserve deterministic order matching req.steps (chunks preserve order).
        outcomes.shrink_to_fit();
        Ok(StepBatchResponse {
            outcomes,
            elapsed_ms: start.elapsed().as_secs_f64() * 1_000.0,
        })
    }

    pub fn verify_batch(
        &self,
        db: &EmbeddedDatabase,
        req: &VerifyBatchRequest,
    ) -> Result<VerifyBatchResponse, OadsError> {
        let start = Instant::now();
        let trimmed = req.verifier_sql.trim_start();
        let is_read_sql = crate::starts_with_icase(trimmed, "SELECT")
            || crate::starts_with_icase(trimmed, "WITH")
            || crate::starts_with_icase(trimmed, "SHOW");
        if !is_read_sql || has_multiple_statements(&req.verifier_sql)? {
            return Err(OadsError::InvalidSyntax(
                "verify_batch verifier_sql must be a single read-only query (SELECT/WITH/SHOW)".into(),
            ));
        }
        for branch in &req.branches {
            self.validate_gym_branch(db, branch)?;
        }
        if req.branches.is_empty() {
            return Ok(VerifyBatchResponse {
                outcomes: Vec::new(),
                mean_reward: 0.0,
                std_reward: 0.0,
                elapsed_ms: 0.0,
            });
        }

        let chunk_size = req
            .branches
            .len()
            .div_ceil(MAX_PARALLEL_WORKERS.min(req.branches.len()));
        let user = &crate::privileges::request::token_user();
        let mut outcomes: Vec<RewardOutcome> = std::thread::scope(|scope| {
            let handles: Vec<_> = req
                .branches
                .chunks(chunk_size.max(1))
                .map(|chunk| {
                    scope.spawn(move || {
                        let _user = crate::privileges::request::act_for(user.clone());
                        chunk
                            .iter()
                            .map(|branch| run_single_verify(db, branch, req))
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            handles.into_iter().flat_map(|h| h.join().unwrap_or_default()).collect()
        });

        let rewards: Vec<f64> = outcomes.iter().map(|o| o.reward).collect();
        let advantages = compute_grpo_advantages(&rewards);
        let n = rewards.len() as f64;
        let mean_reward = if n > 0.0 {
            rewards.iter().copied().sum::<f64>() / n
        } else {
            0.0
        };
        let var = if n > 0.0 {
            rewards
                .iter()
                .map(|r| {
                    let d = *r - mean_reward;
                    d * d
                })
                .sum::<f64>()
                / n
        } else {
            0.0
        };
        let std_reward = var.sqrt();
        for (out, adv) in outcomes.iter_mut().zip(advantages.into_iter()) {
            out.advantage = adv;
        }

        Ok(VerifyBatchResponse {
            outcomes,
            mean_reward,
            std_reward,
            elapsed_ms: start.elapsed().as_secs_f64() * 1_000.0,
        })
    }

    pub fn destroy_batch(&self, db: &EmbeddedDatabase, batch_id: &str) -> Result<usize, OadsError> {
        let Some((_, rec)) = self.batches.remove(batch_id) else {
            return Err(OadsError::ProposalNotFound(format!("gym batch '{batch_id}' not found")));
        };
        let mut dropped = 0usize;
        for b in &rec.branches {
            if db.storage.drop_branch(b, true).is_ok() {
                dropped = dropped.saturating_add(1);
            }
        }
        Ok(dropped)
    }

    pub fn list_batches(&self) -> Vec<GymBatchRecord> {
        let mut out: Vec<GymBatchRecord> = self.batches.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| {
            a.created_at_ms
                .cmp(&b.created_at_ms)
                .then_with(|| a.batch_id.cmp(&b.batch_id))
        });
        out
    }

    pub fn sweep_expired_batches(&self, db: &EmbeddedDatabase) -> usize {
        let now_ms = current_unix_ms();
        let expired: Vec<String> = self
            .batches
            .iter()
            .filter(|e| e.value().expires_at_ms.is_some_and(|exp| exp <= now_ms))
            .map(|e| e.key().clone())
            .collect();
        let mut count = 0usize;
        for id in expired {
            if self.destroy_batch(db, &id).is_ok() {
                count = count.saturating_add(1);
            }
        }
        count
    }
}

fn tokenize_significant(sql: &str) -> Result<Vec<sqlparser::tokenizer::Token>, OadsError> {
    let dialect = sqlparser::dialect::PostgreSqlDialect {};
    let tokens = sqlparser::tokenizer::Tokenizer::new(&dialect, sql)
        .with_unescape(false)
        .tokenize()
        .map_err(|e| OadsError::InvalidSyntax(format!("SQL tokenization error: {e}")))?;
    Ok(tokens
        .into_iter()
        .filter(|t| !matches!(t, sqlparser::tokenizer::Token::Whitespace(_)))
        .collect())
}

fn has_multiple_statements(sql: &str) -> Result<bool, OadsError> {
    let toks = tokenize_significant(sql)?;
    if let Some(semi) = toks.iter().position(|t| matches!(t, sqlparser::tokenizer::Token::SemiColon)) {
        Ok(semi + 1 < toks.len())
    } else {
        Ok(false)
    }
}

fn validate_gym_step_sql(sql: &str) -> Result<(), OadsError> {
    if super::is_oads_sql_prefix(sql) {
        return Err(OadsError::PermissionDenied(
            "[BG001] BranchGym step SQL cannot invoke OADS control statements".into(),
        ));
    }
    let toks = tokenize_significant(sql)?;
    if toks.is_empty() {
        return Err(OadsError::InvalidSyntax("BranchGym step SQL cannot be empty".into()));
    }
    if let Some(semi) = toks.iter().position(|t| matches!(t, sqlparser::tokenizer::Token::SemiColon)) {
        if semi + 1 < toks.len() {
            return Err(OadsError::PermissionDenied(
                "[BG001] BranchGym step SQL must be a single statement".into(),
            ));
        }
    }
    let words: Vec<String> = toks
        .iter()
        .filter_map(|t| match t {
            sqlparser::tokenizer::Token::Word(w) => Some(w.value.to_ascii_uppercase()),
            _ => None,
        })
        .collect();
    if let Some(first) = words.first().map(String::as_str) {
        match first {
            "USE" if words.get(1).map(String::as_str) == Some("BRANCH") => {
                return Err(OadsError::PermissionDenied(
                    "[BG001] BranchGym step SQL cannot execute USE BRANCH".into(),
                ));
            }
            "CREATE" | "ALTER" | "DROP" | "MERGE" => {
                if words.iter().any(|w| matches!(w.as_str(), "BRANCH" | "ROLE" | "USER" | "SYSTEM")) {
                    return Err(OadsError::PermissionDenied(
                        "[BG001] BranchGym step SQL cannot execute branch/role/system DDL".into(),
                    ));
                }
            }
            "SET" | "RESET" => {
                if words.iter().any(|w| w == "BRANCH" || w == "ALL" || w == "ROLE") {
                    return Err(OadsError::PermissionDenied(
                        "[BG001] BranchGym step SQL cannot switch session branch or role".into(),
                    ));
                }
            }
            "GRANT" | "REVOKE" | "COPY" | "CHECKPOINT" | "VACUUM" => {
                return Err(OadsError::PermissionDenied(format!(
                    "[BG001] BranchGym step SQL cannot execute {first}"
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

struct SessionDrop<'a> {
    db: &'a EmbeddedDatabase,
    sid: crate::session::SessionId,
}

impl Drop for SessionDrop<'_> {
    fn drop(&mut self) {
        let _ = self.db.destroy_session(self.sid);
    }
}

fn run_single_step(db: &EmbeddedDatabase, branch: &str, sql: &str, timeout_ms: u64) -> StepOutcome {
    let start = Instant::now();
    if let Err(e) = super::util::ensure_sql_no_private_tables(db, branch, sql, false) {
        return StepOutcome {
            branch: branch.to_string(),
            ok: false,
            affected_rows: 0,
            rows: Vec::new(),
            sqlstate: Some("42501".to_string()),
            error: Some(e.to_string()),
            elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
        };
    }
    let sid = match db.create_session("heliosdb", IsolationLevel::ReadCommitted) {
        Ok(s) => s,
        Err(e) => {
            let msg = e.to_string();
            return StepOutcome {
                branch: branch.to_string(),
                ok: false,
                affected_rows: 0,
                rows: Vec::new(),
                sqlstate: sqlstate_for_message(&msg).map(str::to_string),
                error: Some(msg),
                elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            };
        }
    };
    let _drop = SessionDrop { db, sid };
    if let Ok(lock) = db.session_manager.get_session(sid) {
        let scoped = std::sync::Arc::clone(&lock.read().scoped);
        if let Err(e) = db.storage.bind_session_branch(&scoped, branch) {
            let msg = e.to_string();
            return StepOutcome {
                branch: branch.to_string(),
                ok: false,
                affected_rows: 0,
                rows: Vec::new(),
                sqlstate: sqlstate_for_message(&msg).map(str::to_string),
                error: Some(msg),
                elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            };
        }
        if timeout_ms > 0 {
            scoped.set_guc("statement_timeout", crate::sql::SettingValue::Duration(timeout_ms));
        }
    }

    let trimmed = sql.trim_start();
    let is_read = crate::starts_with_icase(trimmed, "SELECT")
        || crate::starts_with_icase(trimmed, "WITH")
        || crate::starts_with_icase(trimmed, "SHOW");
    if is_read {
        match db.query_with_columns_for_session(sid, sql) {
            Ok((tuples, _)) => {
                let rows = tuples
                    .iter()
                    .map(|t| t.values.iter().map(value_to_json).collect())
                    .collect();
                StepOutcome {
                    branch: branch.to_string(),
                    ok: true,
                    affected_rows: 0,
                    rows,
                    error: None,
                    sqlstate: None,
                    elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
                }
            }
            Err(e) => {
                let msg = e.to_string();
                StepOutcome {
                    branch: branch.to_string(),
                    ok: false,
                    affected_rows: 0,
                    rows: Vec::new(),
                    sqlstate: sqlstate_for_message(&msg).map(str::to_string),
                    error: Some(msg),
                    elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
                }
            }
        }
    } else {
        match db.execute_for_session(sid, sql) {
            Ok(affected) => StepOutcome {
                branch: branch.to_string(),
                ok: true,
                affected_rows: affected,
                rows: Vec::new(),
                error: None,
                sqlstate: None,
                elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            },
            Err(e) => {
                let msg = e.to_string();
                StepOutcome {
                    branch: branch.to_string(),
                    ok: false,
                    affected_rows: 0,
                    rows: Vec::new(),
                    sqlstate: sqlstate_for_message(&msg).map(str::to_string),
                    error: Some(msg),
                    elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
                }
            }
        }
    }
}

fn run_single_verify(db: &EmbeddedDatabase, branch: &str, req: &VerifyBatchRequest) -> RewardOutcome {
    let start = Instant::now();
    if let Err(e) = super::util::ensure_sql_no_private_tables(db, branch, &req.verifier_sql, true) {
        return RewardOutcome {
            branch: branch.to_string(),
            ok: false,
            reward: 0.0,
            advantage: 0.0,
            diff_hash: None,
            error: Some(e.to_string()),
            elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
        };
    }
    let sid = match db.create_session("heliosdb", IsolationLevel::ReadCommitted) {
        Ok(s) => s,
        Err(e) => {
            return RewardOutcome {
                branch: branch.to_string(),
                ok: false,
                reward: 0.0,
                advantage: 0.0,
                diff_hash: None,
                error: Some(e.to_string()),
                elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            };
        }
    };
    let _drop = SessionDrop { db, sid };
    if let Ok(lock) = db.session_manager.get_session(sid) {
        let scoped = std::sync::Arc::clone(&lock.read().scoped);
        if let Err(e) = db.storage.bind_session_branch(&scoped, branch) {
            return RewardOutcome {
                branch: branch.to_string(),
                ok: false,
                reward: 0.0,
                advantage: 0.0,
                diff_hash: None,
                error: Some(e.to_string()),
                elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            };
        }
        scoped.set_guc("default_transaction_read_only", crate::sql::SettingValue::Boolean(true));
        if req.timeout_ms > 0 {
            scoped.set_guc("statement_timeout", crate::sql::SettingValue::Duration(req.timeout_ms));
        }
    }

    let (rows, _) = match db.query_with_columns_for_session(sid, &req.verifier_sql) {
        Ok(r) => r,
        Err(e) => {
            return RewardOutcome {
                branch: branch.to_string(),
                ok: false,
                reward: 0.0,
                advantage: 0.0,
                diff_hash: None,
                error: Some(e.to_string()),
                elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            };
        }
    };

    let reward = rows
        .first()
        .and_then(|t| t.values.first())
        .and_then(value_to_f64)
        .unwrap_or(0.0);

    let diff_hash = if req.include_diff_hash {
        db.storage
            .compare_branches(branch, &req.base_branch, None)
            .ok()
            .map(|cmp| {
                let mut entries: Vec<String> = Vec::new();
                for tbl in &cmp.tables {
                    if crate::api::internal_tables::is_hidden_table(&tbl.table) {
                        continue;
                    }
                    for row in &tbl.rows {
                        let ref_img = row.source.as_ref().or(row.target.as_ref()).or(row.base.as_ref());
                        let pk = ref_img
                            .and_then(|img| branch_diff::primary_key_json(&tbl.schema, img))
                            .unwrap_or_else(|| format!("{{\"row_id\":{}}}", row.row_id));
                        let after = row
                            .source
                            .as_ref()
                            .map(|img| branch_diff::row_json(&tbl.schema, img))
                            .unwrap_or_else(|| "TOMBSTONE".to_string());
                        entries.push(format!("{}:{}:{}:{after}", tbl.table, row.kind.as_str(), pk));
                    }
                }
                entries.sort_unstable();
                sha256_hex(entries.join("\n").as_bytes())
            })
    } else {
        None
    };

    RewardOutcome {
        branch: branch.to_string(),
        ok: true,
        reward,
        advantage: 0.0,
        diff_hash,
        error: None,
        elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
    }
}

fn value_to_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Boolean(b) => Some(if *b { 1.0 } else { 0.0 }),
        Value::Int2(n) => Some(f64::from(*n)),
        Value::Int4(n) => Some(f64::from(*n)),
        Value::Int8(n) => Some(*n as f64),
        Value::Float4(f) => Some(f64::from(*f)),
        Value::Float8(f) => Some(*f),
        Value::Numeric(s) | Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}
