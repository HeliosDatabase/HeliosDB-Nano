#![forbid(unsafe_code)]
//! `OADS-001` SpecTX engine coordinator: lifecycle, signing, TOCTOU-safe rebase, race, revert.

use std::collections::BTreeSet;
use std::time::Instant;

use super::core::canonical::{pk_merkle_root, sha256_hex};
use super::core::error::OadsError;
use super::core::spectx::{
    parse_inline_guard, BeginProposalSpec, DataPrManifest, GuardSeverity, GuardSpec, InverseRowFingerprint,
    ProposalRecord, ProposalState, RaceCandidateScore, RaceResult, SignMode,
};
use super::core::traits::OadsReceiptSigner;
use super::guard_eval::evaluate_guards;
use super::proposal_store::current_unix_ms;
use super::OadsRuntime;
use crate::session::IsolationLevel;
use crate::storage::branch_diff::{self, BranchChangeKind};
use crate::storage::dump::sql_text::quote_table_name;
use crate::storage::{BranchOptions, BranchStorageMode, BRANCH_EXPIRES_AT_UNIX_MS, BRANCH_STORAGE_MODE};
use crate::{EmbeddedDatabase, Value};

/// Resolve registered guards plus any inline guards attached to `rec`.
pub(crate) fn resolve_proposal_guards(
    runtime: &OadsRuntime,
    rec: &ProposalRecord,
) -> std::result::Result<Vec<GuardSpec>, OadsError> {
    let mut guards = runtime.proposal_store.list_guards();
    for (idx, raw) in rec.inline_guards.iter().enumerate() {
        let trimmed = raw.trim();
        if guards.iter().any(|g| g.name.eq_ignore_ascii_case(trimmed)) {
            continue;
        }
        let parsed = parse_inline_guard(trimmed, &format!("inline_{}_{}", rec.name, idx))?;
        guards.push(parsed);
    }
    Ok(guards)
}

/// Create a new proposal backed by an isolated `EPHEMERAL` (or requested mode) branch.
pub fn begin_proposal(
    db: &EmbeddedDatabase,
    runtime: &OadsRuntime,
    spec: &BeginProposalSpec,
    bind_caller_session: bool,
) -> std::result::Result<ProposalRecord, OadsError> {
    let _ = runtime.proposal_store.sweep_expired_proposals(db);
    let proposal_id = format!("prop_{}", uuid::Uuid::new_v4().simple());
    let short_id: String = proposal_id.chars().take(13).collect();
    let name = spec.name.clone().unwrap_or_else(|| short_id.clone());

    if let Some(existing) = runtime.proposal_store.get_by_id_or_name(&name) {
        if matches!(existing.state, ProposalState::Open | ProposalState::Proved) {
            return Err(OadsError::InvalidSyntax(format!(
                "active proposal '{name}' already exists"
            )));
        }
    }

    // Validate inline guards upfront so malformed guards fail closed before creating a branch.
    let registered_guards = runtime.proposal_store.list_guards();
    for (idx, raw) in spec.inline_guards.iter().enumerate() {
        let trimmed = raw.trim();
        if !registered_guards.iter().any(|g| g.name.eq_ignore_ascii_case(trimmed)) {
            let _ = parse_inline_guard(trimmed, &format!("inline_{name}_{idx}"))?;
        }
    }

    let branch_name = format!("spx_{short_id}");
    let mode = BranchStorageMode::parse(&spec.storage_mode).unwrap_or(BranchStorageMode::Ephemeral);
    let mut metadata = std::collections::HashMap::new();
    metadata.insert(BRANCH_STORAGE_MODE.to_string(), mode.as_str().to_string());
    let now_ms = current_unix_ms();
    let expires_at_ms = if spec.ttl_secs > 0 {
        let ttl_ms = spec.ttl_secs.saturating_mul(1_000);
        let exp = now_ms.saturating_add(ttl_ms);
        metadata.insert(BRANCH_EXPIRES_AT_UNIX_MS.to_string(), exp.to_string());
        Some(exp)
    } else {
        None
    };
    let opts = BranchOptions {
        replication_factor: None,
        region: None,
        metadata,
        git_link: None,
    };

    db.storage
        .create_branch(&branch_name, Some(&spec.parent), opts)
        .map_err(|e| OadsError::Internal(format!("create proposal branch failed: {e}")))?;

    let base_scn = db.storage.snapshot_manager().current_transaction_id().saturating_sub(1);
    let author = spec.author.clone().unwrap_or_else(|| current_actor_name(db));

    let rec = ProposalRecord {
        proposal_id,
        name: name.clone(),
        branch_name: branch_name.clone(),
        parent_branch: spec.parent.clone(),
        storage_mode: mode.as_str().to_string(),
        state: ProposalState::Open,
        base_scn,
        proved_head_scn: None,
        promoted_scn: None,
        created_at_ms: now_ms,
        expires_at_ms,
        author,
        reason: spec.reason.clone(),
        inline_guards: spec.inline_guards.clone(),
        has_truncate: false,
        ddl_drop_count: 0,
        dpr_digest: None,
        proved_fingerprint: None,
        last_manifest: None,
        inverse_patch: Vec::new(),
        forward_ddl: Vec::new(),
    };

    runtime
        .proposal_store
        .upsert_proposal(&db.storage, rec.clone())
        .map_err(|e| OadsError::Internal(e.to_string()))?;

    if bind_caller_session {
        runtime.bind_caller_proposal(db, &name, &branch_name)?;
    }

    let _ = runtime.proposal_store.append_audit(
        &db.storage,
        "begin_proposal",
        &rec.proposal_id,
        &rec.name,
        &rec.author,
        None,
    );
    Ok(rec)
}

/// Evaluate guards, compute PK Merkle root, and sign the `.dpr.json` manifest.
pub fn prove_proposal(
    db: &EmbeddedDatabase,
    runtime: &OadsRuntime,
    name_or_id: &str,
    sign_mode: SignMode,
) -> std::result::Result<DataPrManifest, OadsError> {
    let mut rec = require_proposal(runtime, name_or_id)?;
    if !matches!(rec.state, ProposalState::Open | ProposalState::Proved) {
        return Err(OadsError::ProofInvalid(format!(
            "proposal '{}' is in state {:?} and cannot be proved",
            rec.name, rec.state
        )));
    }

    let guards = resolve_proposal_guards(runtime, &rec)?;
    let verdicts = evaluate_guards(db, &rec, &guards, None, true)?;
    let all_block_passed = verdicts.iter().all(|v| v.passed || v.severity == GuardSeverity::Warn);

    let comparison = db
        .storage
        .compare_branches(&rec.branch_name, &rec.parent_branch, None)
        .map_err(|e| OadsError::Internal(format!("compare_branches failed: {e}")))?;
    let mut schema_changes = db
        .storage
        .compare_branch_schemas(&rec.branch_name, &rec.parent_branch)
        .unwrap_or_default();
    schema_changes.retain(|ch| {
        let target = if ch.object_type == "COLUMN" {
            ch.object_name
                .rsplit_once('.')
                .map_or(ch.object_name.as_str(), |(t, _)| t)
        } else {
            ch.object_name.as_str()
        };
        !crate::api::internal_tables::is_hidden_table(target)
    });

    let mut inserted = 0u64;
    let mut updated = 0u64;
    let mut deleted = 0u64;
    let mut tables = BTreeSet::new();
    let mut leaves = Vec::new();
    for tbl in &comparison.tables {
        if crate::api::internal_tables::is_hidden_table(&tbl.table) {
            continue;
        }
        tables.insert(tbl.table.clone());
        for row in &tbl.rows {
            match row.kind {
                BranchChangeKind::Insert => inserted = inserted.saturating_add(1),
                BranchChangeKind::Update => updated = updated.saturating_add(1),
                BranchChangeKind::Delete => deleted = deleted.saturating_add(1),
            }
            let ref_img = row.source.as_ref().or(row.target.as_ref()).or(row.base.as_ref());
            if let Some(img) = ref_img {
                let pk_json = branch_diff::primary_key_json(&tbl.schema, img)
                    .unwrap_or_else(|| format!("{{\"row_id\":{}}}", row.row_id));
                let row_digest = match row.source.as_ref() {
                    Some(src) => sha256_hex(branch_diff::row_json(&tbl.schema, src).as_bytes()),
                    None => sha256_hex(b"TOMBSTONE"),
                };
                leaves.push((tbl.table.clone(), pk_json, row_digest));
            }
        }
    }
    for ch in &schema_changes {
        tables.insert(ch.object_name.clone());
    }

    let pk_root = pk_merkle_root(&leaves);
    let schema_json = serde_json::to_string(&schema_changes).unwrap_or_default();
    let commits = branch_commit_count(db, &rec.branch_name);
    let fingerprint = compute_state_fingerprint(&pk_root, &schema_json, commits);

    let head_scn = db.storage.snapshot_manager().current_transaction_id().saturating_sub(1);
    let mut manifest = DataPrManifest {
        spec_version: "0.1".to_string(),
        proposal_id: rec.proposal_id.clone(),
        proposal_name: rec.name.clone(),
        branch_name: rec.branch_name.clone(),
        parent_branch: rec.parent_branch.clone(),
        base_scn: rec.base_scn,
        head_scn,
        author: rec.author.clone(),
        reason: rec.reason.clone(),
        rows_inserted: inserted,
        rows_updated: updated,
        rows_deleted: deleted,
        schema_changes: schema_changes.len() as u64,
        affected_tables: tables.into_iter().collect(),
        pk_merkle_root: pk_root,
        guard_verdicts: verdicts,
        all_block_guards_passed: all_block_passed,
        created_at_rfc3339: chrono::Utc::now().to_rfc3339(),
        signature_alg: "ed25519".to_string(),
        public_key_hex: None,
        signature_hex: None,
        manifest_sha256: None,
        digest: None,
    };

    runtime.signer.sign_manifest(&mut manifest, sign_mode)?;

    rec.proved_head_scn = Some(head_scn);
    rec.dpr_digest = manifest.manifest_sha256.clone();
    rec.proved_fingerprint = Some(fingerprint);
    rec.last_manifest = Some(manifest.clone());
    rec.state = ProposalState::Proved;
    runtime
        .proposal_store
        .upsert_proposal(&db.storage, rec.clone())
        .map_err(|e| OadsError::Internal(e.to_string()))?;

    let _ = runtime.proposal_store.append_audit(
        &db.storage,
        "prove_proposal",
        &rec.proposal_id,
        &rec.name,
        &current_actor_name(db),
        rec.dpr_digest.as_deref(),
    );

    if !all_block_passed {
        let failed: Vec<String> = manifest
            .guard_verdicts
            .iter()
            .filter(|v| !v.passed && v.severity == GuardSeverity::Block)
            .map(|v| format!("{} ({})", v.guard_name, v.observed))
            .collect();
        return Err(OadsError::GuardViolation(format!(
            "proposal '{}' failed BLOCK guard(s): {}",
            rec.name,
            failed.join(", ")
        )));
    }
    Ok(manifest)
}

/// Promote a proposal atomically onto its parent branch (`main`) with serialized 3-way conflict
/// checking and in-transaction post-rebase `BLOCK` guard re-evaluation (blocks TOCTOU write skew).
pub fn promote_proposal(
    db: &EmbeddedDatabase,
    runtime: &OadsRuntime,
    name_or_id: &str,
    require_proof: bool,
    expected_sha256: Option<&str>,
    _with_rebase: bool,
    approval_token: Option<&str>,
) -> std::result::Result<ProposalRecord, OadsError> {
    let mut rec = require_proposal(runtime, name_or_id)?;
    if !matches!(rec.state, ProposalState::Open | ProposalState::Proved) {
        return Err(OadsError::ProofInvalid(format!(
            "proposal '{}' is in state {:?} and cannot be promoted",
            rec.name, rec.state
        )));
    }

    // Privilege gate: superuser OR valid detached approval token over manifest_sha256.
    require_promote_or_revert_auth(db, runtime, &rec, approval_token)?;

    // Proof & anti-swap gate.
    if require_proof {
        if rec.state != ProposalState::Proved {
            return Err(OadsError::ProofInvalid(format!(
                "proposal '{}' must be proved before promotion",
                rec.name
            )));
        }
        let Some(ref digest) = rec.dpr_digest else {
            return Err(OadsError::ProofInvalid(format!(
                "proposal '{}' has no recorded manifest digest",
                rec.name
            )));
        };
        if let Some(expected) = expected_sha256 {
            if !expected.eq_ignore_ascii_case(digest) {
                return Err(OadsError::ProofInvalid(format!(
                    "manifest digest mismatch (expected {expected}, got {digest})"
                )));
            }
        }
        let Some(ref proved_fp) = rec.proved_fingerprint else {
            return Err(OadsError::ProofInvalid(format!(
                "proposal '{}' has no recorded branch state fingerprint",
                rec.name
            )));
        };
        let current_fp = branch_state_fingerprint(db, &rec)?;
        if current_fp != *proved_fp {
            return Err(OadsError::ProofInvalid(format!(
                "proposal '{}' was modified after PROVE (branch state fingerprint changed)",
                rec.name
            )));
        }
    }

    // Serialize all promotions onto the target branch to prevent TOCTOU write skew.
    let _guard = runtime.promote_lock.lock();

    // Re-check 3-way conflicts against current target state.
    let conflicts = db
        .storage
        .branch_conflicts(&rec.branch_name, &rec.parent_branch)
        .map_err(|e| OadsError::Internal(format!("branch_conflicts failed: {e}")))?;
    if !conflicts.is_empty() {
        let summary: Vec<String> = conflicts
            .iter()
            .take(5)
            .map(|c| format!("{}[{}]", c.table_name, c.primary_key_json))
            .collect();
        return Err(OadsError::MergeConflict(format!(
            "proposal '{}' conflicts with '{}' on: {}",
            rec.name,
            rec.parent_branch,
            summary.join(", ")
        )));
    }

    let comparison = db
        .storage
        .compare_branches(&rec.branch_name, &rec.parent_branch, None)
        .map_err(|e| OadsError::Internal(format!("compare_branches failed: {e}")))?;
    let schema_changes = db
        .storage
        .compare_branch_schemas(&rec.branch_name, &rec.parent_branch)
        .unwrap_or_default();
    let patch_entries = db
        .storage
        .generate_branch_patch(&rec.branch_name, &rec.parent_branch, None)
        .map_err(|e| OadsError::Internal(format!("generate_branch_patch failed: {e}")))?;

    // Check non-SQL-query guards (NO_DDL_DROP, NO_TRUNCATE, MAX_ROWS_AFFECTED, MAX_DELETE_RATIO) first
    // before mutating, and collect all guards (including inline_guards) for post-apply in-txn verification.
    let guards = resolve_proposal_guards(runtime, &rec)?;

    // Capture inverse fingerprints for conflict-checked REVERT PROPOSAL.
    let mut inverse_patch = Vec::with_capacity(patch_entries.len());
    for tbl in &comparison.tables {
        for row in &tbl.rows {
            let ref_img = row.source.as_ref().or(row.target.as_ref()).or(row.base.as_ref());
            let Some(img) = ref_img else { continue };
            let pk_where = branch_diff::pk_where_clause(&tbl.schema, img)
                .ok()
                .flatten()
                .unwrap_or_default();
            let matching_entry = patch_entries.iter().find(|p| {
                p.table == tbl.table
                    && p.primary_key_json == branch_diff::primary_key_json(&tbl.schema, img).unwrap_or_default()
            });
            if let Some(entry) = matching_entry {
                let expected_post_json = row.source.as_ref().map(|t| branch_diff::row_json(&tbl.schema, t));
                inverse_patch.push(InverseRowFingerprint {
                    table: tbl.table.clone(),
                    pk_where_sql: pk_where,
                    expected_post_json,
                    inverse_sql: entry.inverse_sql.clone(),
                });
            }
        }
    }

    // Temporarily override STATEMENT_BRANCH TLS to parent_branch (`main`) for the atomic apply + check txn.
    let result: std::result::Result<(), OadsError> = (|| {
        let _branch_switch = ScopedBranchSwitch::enter(db, &rec.parent_branch)?;
        let tx = db
            .begin_transaction_with(IsolationLevel::RepeatableRead)
            .map_err(|e| OadsError::Internal(format!("begin promote txn failed: {e}")))?;

        // Apply schema changes first, then DML patch entries in deterministic order.
        for ch in &schema_changes {
            if let Err(e) = tx.execute(&ch.ddl_sql) {
                let _ = tx.rollback();
                return Err(OadsError::Internal(format!("apply DDL '{}' failed: {e}", ch.ddl_sql)));
            }
        }
        for entry in &patch_entries {
            if let Err(e) = tx.execute(&entry.forward_sql) {
                let _ = tx.rollback();
                return Err(OadsError::Internal(format!(
                    "apply DML '{}' failed: {e}",
                    entry.forward_sql
                )));
            }
        }

        // Post-rebase TOCTOU-free guard re-evaluation INSIDE the uncommitted transaction!
        let verdicts = match evaluate_guards(db, &rec, &guards, Some(&tx), true) {
            Ok(v) => v,
            Err(e) => {
                let _ = tx.rollback();
                return Err(e);
            }
        };
        let failed_block: Vec<String> = verdicts
            .iter()
            .filter(|v| !v.passed && v.severity == GuardSeverity::Block)
            .map(|v| format!("{} ({})", v.guard_name, v.observed))
            .collect();
        if !failed_block.is_empty() {
            let _ = tx.rollback();
            return Err(OadsError::GuardViolation(format!(
                "post-rebase guard violation on proposal '{}': {}",
                rec.name,
                failed_block.join(", ")
            )));
        }

        tx.commit()
            .map_err(|e| OadsError::Internal(format!("commit promote txn failed: {e}")))?;
        Ok(())
    })();

    result?;

    let promoted_scn = db.storage.snapshot_manager().current_transaction_id().saturating_sub(1);
    rec.promoted_scn = Some(promoted_scn);
    rec.inverse_patch = inverse_patch;
    rec.forward_ddl = schema_changes.into_iter().map(|c| c.ddl_sql).collect();
    rec.state = ProposalState::Promoted;

    runtime.unbind_caller_proposal_to_main(db, &rec.name);
    let _ = db.storage.drop_branch(&rec.branch_name, true);
    runtime
        .proposal_store
        .upsert_proposal(&db.storage, rec.clone())
        .map_err(|e| OadsError::Internal(e.to_string()))?;
    let _ = runtime.proposal_store.append_audit(
        &db.storage,
        "promote_proposal",
        &rec.proposal_id,
        &rec.name,
        &current_actor_name(db),
        rec.dpr_digest.as_deref(),
    );
    Ok(rec)
}

/// Revert an open/proved proposal (drops branch) or a promoted proposal (post-image conflict check
/// -> atomic inverse patch application).
pub fn revert_proposal(
    db: &EmbeddedDatabase,
    runtime: &OadsRuntime,
    name_or_id: &str,
    approval_token: Option<&str>,
) -> std::result::Result<ProposalRecord, OadsError> {
    let mut rec = require_proposal(runtime, name_or_id)?;
    require_promote_or_revert_auth(db, runtime, &rec, approval_token)?;

    match rec.state {
        ProposalState::Open | ProposalState::Proved => {
            runtime.unbind_caller_proposal_to_main(db, &rec.name);
            let _ = db.storage.drop_branch(&rec.branch_name, true);
            rec.state = ProposalState::Reverted;
            runtime
                .proposal_store
                .upsert_proposal(&db.storage, rec.clone())
                .map_err(|e| OadsError::Internal(e.to_string()))?;
            let _ = runtime.proposal_store.append_audit(
                &db.storage,
                "revert_proposal",
                &rec.proposal_id,
                &rec.name,
                &current_actor_name(db),
                rec.dpr_digest.as_deref(),
            );
            Ok(rec)
        }
        ProposalState::Promoted => {
            let _guard = runtime.promote_lock.lock();
            let _branch_switch = ScopedBranchSwitch::enter(db, &rec.parent_branch)?;
            let tx = db
                .begin_transaction_with(IsolationLevel::RepeatableRead)
                .map_err(|e| OadsError::Internal(format!("begin revert txn failed: {e}")))?;

            // Precondition check: every touched row must still equal its promoted post-image.
            let catalog = db.storage.catalog();
            for fp in &rec.inverse_patch {
                if fp.pk_where_sql.is_empty() {
                    continue;
                }
                let qtbl = quote_table_name(&fp.table);
                let check_sql = format!("SELECT * FROM {qtbl} WHERE {}", fp.pk_where_sql);
                let rows = match tx.query(&check_sql, &[]) {
                    Ok(r) => r,
                    Err(e) => {
                        let _ = tx.rollback();
                        return Err(OadsError::Internal(format!("revert check failed: {e}")));
                    }
                };
                let schema = catalog
                    .get_table_schema(&fp.table)
                    .map_err(|e| OadsError::Internal(e.to_string()))?;
                let actual_json = rows.first().map(|t| branch_diff::row_json(&schema, t));
                if actual_json != fp.expected_post_json {
                    let _ = tx.rollback();
                    return Err(OadsError::MergeConflict(format!(
                        "cannot REVERT proposal '{}': row on '{}' ({}) diverged after promote",
                        rec.name, fp.table, fp.pk_where_sql
                    )));
                }
            }

            // Apply compensating inverse SQL in reverse order inside the same transaction.
            for fp in rec.inverse_patch.iter().rev() {
                if let Err(e) = tx.execute(&fp.inverse_sql) {
                    let _ = tx.rollback();
                    return Err(OadsError::Internal(format!(
                        "revert SQL '{}' failed: {e}",
                        fp.inverse_sql
                    )));
                }
            }
            tx.commit()
                .map_err(|e| OadsError::Internal(format!("commit revert txn failed: {e}")))?;

            rec.state = ProposalState::Reverted;
            runtime
                .proposal_store
                .upsert_proposal(&db.storage, rec.clone())
                .map_err(|e| OadsError::Internal(e.to_string()))?;
            let _ = runtime.proposal_store.append_audit(
                &db.storage,
                "revert_proposal",
                &rec.proposal_id,
                &rec.name,
                &current_actor_name(db),
                rec.dpr_digest.as_deref(),
            );
            Ok(rec)
        }
        other => Err(OadsError::ProofInvalid(format!(
            "proposal '{}' in state {other:?} cannot be reverted",
            rec.name
        ))),
    }
}

pub fn abort_proposal(
    db: &EmbeddedDatabase,
    runtime: &OadsRuntime,
    name_or_id: &str,
    if_exists: bool,
) -> std::result::Result<(), OadsError> {
    let Some(mut rec) = runtime.proposal_store.get_by_id_or_name(name_or_id) else {
        if if_exists {
            return Ok(());
        }
        return Err(OadsError::ProposalNotFound(name_or_id.to_string()));
    };
    if matches!(rec.state, ProposalState::Open | ProposalState::Proved) {
        runtime.unbind_caller_proposal_to_main(db, &rec.name);
        let _ = db.storage.drop_branch(&rec.branch_name, true);
        rec.state = ProposalState::Aborted;
        runtime
            .proposal_store
            .upsert_proposal(&db.storage, rec.clone())
            .map_err(|e| OadsError::Internal(e.to_string()))?;
        let _ = runtime.proposal_store.append_audit(
            &db.storage,
            "abort_proposal",
            &rec.proposal_id,
            &rec.name,
            &current_actor_name(db),
            rec.dpr_digest.as_deref(),
        );
    }
    Ok(())
}

/// Score candidate proposals in parallel under registered guards; optionally promote winner
/// and discard losing branches.
pub fn race_proposals(
    db: &EmbeddedDatabase,
    runtime: &OadsRuntime,
    proposals: &[String],
    score_expr: &str,
    descending: bool,
    timeout_ms: u64,
    discard_losers: bool,
    promote_winner: bool,
) -> std::result::Result<RaceResult, OadsError> {
    if proposals.is_empty() {
        return Err(OadsError::InvalidSyntax("RACE requires at least one proposal".into()));
    }
    let score_sql = if crate::starts_with_icase(score_expr.trim_start(), "SELECT") {
        score_expr.to_string()
    } else {
        format!("SELECT ({score_expr})")
    };

    // The rows of a request's app user hold on the worker threads as well.
    let user = &crate::privileges::request::token_user();
    let mut candidates: Vec<RaceCandidateScore> = std::thread::scope(|scope| {
        let handles: Vec<_> = proposals
            .iter()
            .map(|name| {
                let name = name.clone();
                let score_sql = &score_sql;
                scope.spawn(move || {
                    let _user = crate::privileges::request::act_for(user.clone());
                    evaluate_race_candidate(db, runtime, &name, score_sql, timeout_ms)
                })
            })
            .collect();
        handles.into_iter().filter_map(|h| h.join().ok()).collect()
    });

    candidates.sort_by(|a, b| match (a.passed, b.passed) {
        (true, false) => std::cmp::Ordering::Less,
        (false, true) => std::cmp::Ordering::Greater,
        _ => {
            let sa = a
                .score
                .unwrap_or(if descending { f64::NEG_INFINITY } else { f64::INFINITY });
            let sb = b
                .score
                .unwrap_or(if descending { f64::NEG_INFINITY } else { f64::INFINITY });
            let cmp = if descending {
                sb.partial_cmp(&sa)
            } else {
                sa.partial_cmp(&sb)
            };
            cmp.unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.proposal.cmp(&b.proposal))
        }
    });

    let winner = candidates
        .iter()
        .find(|c| c.passed && c.score.is_some())
        .map(|c| c.proposal.clone());

    let mut promoted = false;
    if promote_winner {
        if let Some(ref w) = winner {
            promote_proposal(db, runtime, w, false, None, true, None)?;
            promoted = true;
        }
    }

    let mut discarded = Vec::new();
    if discard_losers {
        for cand in &candidates {
            if winner.as_deref() == Some(cand.proposal.as_str()) {
                continue;
            }
            if abort_proposal(db, runtime, &cand.proposal, true).is_ok() {
                discarded.push(cand.proposal.clone());
            }
        }
    }

    Ok(RaceResult {
        winner,
        promoted,
        discarded,
        candidates,
    })
}

fn evaluate_race_candidate(
    db: &EmbeddedDatabase,
    runtime: &OadsRuntime,
    name: &str,
    score_sql: &str,
    timeout_ms: u64,
) -> RaceCandidateScore {
    let start = Instant::now();
    let Some(rec) = runtime.proposal_store.get_by_id_or_name(name) else {
        return RaceCandidateScore {
            proposal: name.to_string(),
            passed: false,
            score: None,
            error: Some(format!("[SX004] proposal '{name}' not found")),
            elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
        };
    };
    let guards = match resolve_proposal_guards(runtime, &rec) {
        Ok(g) => g,
        Err(e) => {
            return RaceCandidateScore {
                proposal: name.to_string(),
                passed: false,
                score: None,
                error: Some(e.to_string()),
                elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            };
        }
    };
    let verdicts = match evaluate_guards(db, &rec, &guards, None, false) {
        Ok(v) => v,
        Err(e) => {
            return RaceCandidateScore {
                proposal: name.to_string(),
                passed: false,
                score: None,
                error: Some(e.to_string()),
                elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            };
        }
    };
    let block_ok = verdicts.iter().all(|v| v.passed || v.severity == GuardSeverity::Warn);
    if !block_ok {
        return RaceCandidateScore {
            proposal: name.to_string(),
            passed: false,
            score: None,
            error: Some("[SX001] guard violation".into()),
            elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
        };
    }

    if let Err(e) = super::util::ensure_sql_no_private_tables(db, &rec.branch_name, score_sql, true) {
        return RaceCandidateScore {
            proposal: name.to_string(),
            passed: false,
            score: None,
            error: Some(e.to_string()),
            elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
        };
    }

    match db.query_on_branch_with_timeout(&rec.branch_name, score_sql, timeout_ms) {
        Ok(rows) => {
            let score = rows.first().and_then(|r| r.values.first()).and_then(value_to_f64);
            RaceCandidateScore {
                proposal: name.to_string(),
                passed: score.is_some(),
                score,
                error: if score.is_none() {
                    Some("SCORE BY query did not return a numeric value".into())
                } else {
                    None
                },
                elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            }
        }
        Err(e) => RaceCandidateScore {
            proposal: name.to_string(),
            passed: false,
            score: None,
            error: Some(e.to_string()),
            elapsed_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
        },
    }
}

pub fn require_proposal(runtime: &OadsRuntime, name_or_id: &str) -> std::result::Result<ProposalRecord, OadsError> {
    runtime
        .proposal_store
        .get_by_id_or_name(name_or_id)
        .ok_or_else(|| OadsError::ProposalNotFound(name_or_id.to_string()))
}

fn require_promote_or_revert_auth(
    db: &EmbeddedDatabase,
    runtime: &OadsRuntime,
    rec: &ProposalRecord,
    approval_token: Option<&str>,
) -> std::result::Result<(), OadsError> {
    let principal = crate::privileges::access::current_principal(&db.storage);
    let is_super = crate::privileges::catalog::snapshot(&db.storage)
        .map_err(|e| OadsError::Internal(e.to_string()))?
        .is_superuser(&principal);
    if is_super {
        return Ok(());
    }
    if let (Some(token), Some(digest)) = (approval_token, rec.dpr_digest.as_deref()) {
        if runtime.signer.verify_approval_token(digest, token) {
            return Ok(());
        }
    }
    Err(OadsError::PermissionDenied(format!(
        "PROMOTE/REVERT proposal '{}' requires superuser or valid detached approval token",
        rec.name
    )))
}

fn current_actor_name(db: &EmbeddedDatabase) -> String {
    match crate::privileges::access::current_principal(&db.storage) {
        crate::privileges::Principal::Role { name, .. } => name.to_string(),
        crate::privileges::Principal::Anonymous => "anonymous".to_string(),
        crate::privileges::Principal::Unrestricted => "superuser".to_string(),
    }
}

fn value_to_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Int2(n) => Some(f64::from(*n)),
        Value::Int4(n) => Some(f64::from(*n)),
        Value::Int8(n) => Some(*n as f64),
        Value::Float4(f) => Some(f64::from(*f)),
        Value::Float8(f) => Some(*f),
        Value::Numeric(s) | Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

fn branch_commit_count(db: &EmbeddedDatabase, branch_name: &str) -> u64 {
    db.storage
        .get_branch(branch_name)
        .ok()
        .and_then(|meta| {
            let key = format!("{}{}", crate::storage::BRANCH_CNT_PREFIX, meta.branch_id);
            db.storage.get_raw_kv(key.as_bytes()).ok().flatten().and_then(|b| {
                let arr: [u8; 8] = b.as_slice().try_into().ok()?;
                Some(u64::from_le_bytes(arr))
            })
        })
        .unwrap_or(0)
}

fn compute_state_fingerprint(pk_root: &str, schema_json: &str, commits: u64) -> String {
    let payload = format!("{pk_root}|{schema_json}|{commits}");
    sha256_hex(payload.as_bytes())
}

fn branch_state_fingerprint(db: &EmbeddedDatabase, rec: &ProposalRecord) -> std::result::Result<String, OadsError> {
    let comparison = db
        .storage
        .compare_branches(&rec.branch_name, &rec.parent_branch, None)
        .map_err(|e| OadsError::Internal(format!("compare_branches failed: {e}")))?;
    let schema_changes = db
        .storage
        .compare_branch_schemas(&rec.branch_name, &rec.parent_branch)
        .unwrap_or_default();
    let mut leaves = Vec::new();
    for tbl in &comparison.tables {
        for row in &tbl.rows {
            let ref_img = row.source.as_ref().or(row.target.as_ref()).or(row.base.as_ref());
            if let Some(img) = ref_img {
                let pk_json = branch_diff::primary_key_json(&tbl.schema, img)
                    .unwrap_or_else(|| format!("{{\"row_id\":{}}}", row.row_id));
                let row_digest = match row.source.as_ref() {
                    Some(src) => sha256_hex(branch_diff::row_json(&tbl.schema, src).as_bytes()),
                    None => sha256_hex(b"TOMBSTONE"),
                };
                leaves.push((tbl.table.clone(), pk_json, row_digest));
            }
        }
    }
    let pk_root = pk_merkle_root(&leaves);
    let schema_json = serde_json::to_string(&schema_changes).unwrap_or_default();
    let commits = branch_commit_count(db, &rec.branch_name);
    Ok(compute_state_fingerprint(&pk_root, &schema_json, commits))
}

struct ScopedBranchSwitch {
    _scope: crate::BranchStatementScope,
}

impl ScopedBranchSwitch {
    fn enter(db: &EmbeddedDatabase, target: &str) -> std::result::Result<Self, OadsError> {
        let scope = db
            .oads_branch_override(target)
            .map_err(|e| OadsError::Internal(format!("switch to branch '{target}' failed: {e}")))?;
        Ok(Self { _scope: scope })
    }
}
