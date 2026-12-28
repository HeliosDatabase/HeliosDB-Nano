#![forbid(unsafe_code)]
//! HTTP handlers for `OADS-001` SpecTX (`/v1/proposals/*` and `/v1/spectx/*`).

use std::collections::HashMap;
use std::time::Instant;

use axum::{
    extract::{Path, State},
    http::HeaderMap,
    Json,
};
use serde::{Deserialize, Serialize};

use crate::api::internal_tables::{
    check_sql_reads_no_private_tables, check_typed_sql_fragment, is_hidden_table, view_reads_private_table,
    FragmentKind,
};
use crate::api::models::{data::value_to_json, ApiError, ExecuteRequest, ExecuteResponse, QueryRequest, QueryResponse};
use crate::api::server::AppState;
use crate::oads::core::spectx::{
    BeginProposalSpec, DataPrManifest, GuardKind, GuardSpec, ProposalRecord, RaceResult, SignMode,
};
use crate::oads::core::traits::OadsReceiptSigner;
use crate::oads::spectx_provider;
use crate::rls::withheld_from_app_user;
use crate::session::IsolationLevel;
use crate::{Error, SessionScopedStateGuard};

#[derive(Debug, Clone, Deserialize)]
pub struct BeginProposalBody {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default = "default_main")]
    pub parent: String,
    #[serde(default = "default_ttl")]
    pub ttl_secs: u64,
    #[serde(default)]
    pub author: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default = "default_mode")]
    pub storage_mode: String,
    #[serde(default)]
    pub guards: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct ProveBody {
    #[serde(default)]
    pub sign_mode: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct PromoteBody {
    #[serde(default)]
    pub require_proof: bool,
    #[serde(default)]
    pub expected_sha256: Option<String>,
    #[serde(default = "default_true")]
    pub with_rebase: bool,
    #[serde(default)]
    pub approval_token: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct RevertBody {
    #[serde(default)]
    pub approval_token: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RaceBody {
    pub proposals: Vec<String>,
    pub score_expr: String,
    #[serde(default = "default_true")]
    pub descending: bool,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub discard_losers: bool,
    #[serde(default)]
    pub promote_winner: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct VerifyManifestResponse {
    pub valid: bool,
}

fn default_main() -> String {
    "main".to_string()
}

fn default_ttl() -> u64 {
    3_600
}

fn default_mode() -> String {
    "ephemeral".to_string()
}

fn default_true() -> bool {
    true
}

fn default_timeout_ms() -> u64 {
    30_000
}

fn extract_role(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-helios-role")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn with_http_role_scope<T, F>(
    state: &AppState,
    headers: &HeaderMap,
    branch_override: Option<&str>,
    f: F,
) -> Result<T, ApiError>
where
    F: FnOnce(Option<crate::session::SessionId>) -> crate::Result<T>,
{
    let role = if state.auth_bridge.is_none() {
        extract_role(headers)
    } else {
        None
    };
    if let Some(ref r) = role {
        let is_reserved_super = r.eq_ignore_ascii_case("heliosdb")
            || r.eq_ignore_ascii_case("postgres")
            || crate::privileges::catalog::snapshot(&state.db.storage)
                .map(|cat| {
                    cat.is_superuser(&crate::privileges::Principal::Role {
                        name: std::sync::Arc::from(r.as_str()),
                        operator: false,
                    })
                })
                .unwrap_or(true);
        if is_reserved_super {
            return Err(ApiError::forbidden(
                "cannot assume superuser role via x-helios-role",
            ));
        }
    }
    let sid_opt = if let Some(ref r) = role {
        let sid = state
            .db
            .create_session(r, IsolationLevel::ReadCommitted)
            .map_err(ApiError::from)?;
        let _ = state.db.set_session_login_user(sid, Some(r.clone()));
        if let (Some(branch), Ok(lock)) = (branch_override, state.db.session_manager.get_session(sid)) {
            let scoped = std::sync::Arc::clone(&lock.read().scoped);
            state
                .db
                .storage
                .bind_session_branch(&scoped, branch)
                .map_err(ApiError::from)?;
        }
        Some(sid)
    } else {
        None
    };

    struct DropGuard<'a> {
        state: &'a AppState,
        sid: Option<crate::session::SessionId>,
    }
    impl Drop for DropGuard<'_> {
        fn drop(&mut self) {
            if let Some(sid) = self.sid {
                let _ = self.state.db.destroy_session(sid);
            }
        }
    }
    let _drop = DropGuard { state, sid: sid_opt };

    let scoped_arc = match sid_opt {
        Some(sid) => state
            .db
            .session_manager
            .get_session(sid)
            .ok()
            .map(|l| std::sync::Arc::clone(&l.read().scoped))
            .unwrap_or_else(|| std::sync::Arc::clone(&state.db.embedded_scoped)),
        None => std::sync::Arc::clone(&state.db.embedded_scoped),
    };
    let _guard = SessionScopedStateGuard::install_if_absent(&scoped_arc);
    let _pin = role.as_deref().map(crate::privileges::request::pin_account);
    f(sid_opt).map_err(ApiError::from)
}

pub async fn begin_proposal(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<BeginProposalBody>,
) -> Result<Json<ProposalRecord>, ApiError> {
    let spec = BeginProposalSpec {
        name: body.name,
        parent: body.parent,
        ttl_secs: body.ttl_secs,
        author: body.author,
        reason: body.reason,
        storage_mode: body.storage_mode,
        inline_guards: body.guards,
    };
    let rec = with_http_role_scope(&state, &headers, None, |_| {
        spectx_provider::begin_proposal(&state.db, &state.db.oads_runtime, &spec, false).map_err(Error::from)
    })?;
    Ok(Json(rec))
}

pub async fn list_proposals(State(state): State<AppState>) -> Json<Vec<ProposalRecord>> {
    Json(state.db.oads_runtime.proposal_store.list_proposals())
}

pub async fn get_proposal(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ProposalRecord>, ApiError> {
    let rec =
        spectx_provider::require_proposal(&state.db.oads_runtime, &id).map_err(|e| ApiError::from(Error::from(e)))?;
    Ok(Json(rec))
}

pub async fn execute_in_proposal(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<ExecuteRequest>,
) -> Result<Json<ExecuteResponse>, ApiError> {
    let rec =
        spectx_provider::require_proposal(&state.db.oads_runtime, &id).map_err(|e| ApiError::from(Error::from(e)))?;
    state
        .db
        .with_request_branch_scope(&rec.branch_name, || {
            check_sql_reads_no_private_tables(&state.db, &req.sql, false)
        })
        .map_err(ApiError::from)?;
    let start = Instant::now();
    let affected_rows = with_http_role_scope(&state, &headers, Some(&rec.branch_name), |sid_opt| {
        if let Some(sid) = sid_opt {
            state.db.execute_for_session(sid, &req.sql)
        } else {
            let sid = state.db.create_session("heliosdb", IsolationLevel::ReadCommitted)?;
            if let Ok(lock) = state.db.session_manager.get_session(sid) {
                let scoped = std::sync::Arc::clone(&lock.read().scoped);
                state.db.storage.bind_session_branch(&scoped, &rec.branch_name)?;
            }
            let res = state.db.execute_for_session(sid, &req.sql);
            let _ = state.db.destroy_session(sid);
            res
        }
    })?;
    let statement_type = req
        .sql
        .split_ascii_whitespace()
        .next()
        .unwrap_or("SQL")
        .to_ascii_uppercase();
    Ok(Json(ExecuteResponse {
        statement_type,
        affected_rows,
        execution_time_ms: u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX),
        message: Some(format!("Executed on proposal '{}'", rec.name)),
    }))
}

pub async fn query_in_proposal(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<QueryRequest>,
) -> Result<Json<QueryResponse>, ApiError> {
    let rec =
        spectx_provider::require_proposal(&state.db.oads_runtime, &id).map_err(|e| ApiError::from(Error::from(e)))?;
    state
        .db
        .with_request_branch_scope(&rec.branch_name, || {
            check_sql_reads_no_private_tables(&state.db, &req.sql, true)
        })
        .map_err(ApiError::from)?;
    let start = Instant::now();
    let (tuples, cols) = with_http_role_scope(&state, &headers, Some(&rec.branch_name), |sid_opt| {
        if let Some(sid) = sid_opt {
            state.db.query_with_columns_for_session(sid, &req.sql)
        } else {
            let sid = state.db.create_session("heliosdb", IsolationLevel::ReadCommitted)?;
            if let Ok(lock) = state.db.session_manager.get_session(sid) {
                let scoped = std::sync::Arc::clone(&lock.read().scoped);
                state.db.storage.bind_session_branch(&scoped, &rec.branch_name)?;
            }
            let res = state.db.query_with_columns_for_session(sid, &req.sql);
            let _ = state.db.destroy_session(sid);
            res
        }
    })?;
    let mut rows = Vec::with_capacity(tuples.len());
    for tup in &tuples {
        let mut map = HashMap::with_capacity(cols.len());
        for (idx, col) in cols.iter().enumerate() {
            let val = tup
                .values
                .get(idx)
                .map(value_to_json)
                .unwrap_or(serde_json::Value::Null);
            map.insert(col.clone(), val);
        }
        rows.push(map);
    }
    let row_count = rows.len();
    let column_types = vec!["text".to_string(); cols.len()];
    Ok(Json(QueryResponse {
        columns: cols,
        column_types,
        rows,
        row_count,
        execution_time_ms: u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX),
    }))
}

pub async fn diff_proposal(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let rec =
        spectx_provider::require_proposal(&state.db.oads_runtime, &id).map_err(|e| ApiError::from(Error::from(e)))?;
    let mut schema = state
        .db
        .storage
        .compare_branch_schemas(&rec.branch_name, &rec.parent_branch)
        .unwrap_or_default();
    schema.retain(|change| !is_hidden_table(&change.object_name));
    let mut rows = state
        .db
        .storage
        .generate_branch_patch(&rec.branch_name, &rec.parent_branch, None)
        .map_err(ApiError::from)?;
    rows.retain(|entry| !is_hidden_table(&entry.table) && !withheld_from_app_user(&state.db.storage, &entry.table));
    let mut conflicts = state
        .db
        .storage
        .branch_conflicts(&rec.branch_name, &rec.parent_branch)
        .map_err(ApiError::from)?;
    conflicts.retain(|conflict| {
        !is_hidden_table(&conflict.table_name) && !withheld_from_app_user(&state.db.storage, &conflict.table_name)
    });
    Ok(Json(serde_json::json!({
        "proposal_id": rec.proposal_id,
        "name": rec.name,
        "branch": rec.branch_name,
        "parent": rec.parent_branch,
        "schema_changes": schema,
        "row_patches": rows,
        "conflicts": conflicts,
    })))
}

pub async fn prove_proposal(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Option<Json<ProveBody>>,
) -> Result<Json<DataPrManifest>, ApiError> {
    let sign_mode = match body.and_then(|b| b.0.sign_mode).as_deref() {
        Some("none") | Some("sha256") => SignMode::None,
        _ => SignMode::Ed25519,
    };
    let manifest = with_http_role_scope(&state, &headers, None, |_| {
        spectx_provider::prove_proposal(&state.db, &state.db.oads_runtime, &id, sign_mode).map_err(Error::from)
    })?;
    Ok(Json(manifest))
}

pub async fn promote_proposal(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Option<Json<PromoteBody>>,
) -> Result<Json<ProposalRecord>, ApiError> {
    let opts = body.map(|b| b.0).unwrap_or_default();
    let rec = with_http_role_scope(&state, &headers, None, |_| {
        spectx_provider::promote_proposal(
            &state.db,
            &state.db.oads_runtime,
            &id,
            opts.require_proof,
            opts.expected_sha256.as_deref(),
            opts.with_rebase,
            opts.approval_token.as_deref(),
        )
        .map_err(Error::from)
    })?;
    Ok(Json(rec))
}

pub async fn abort_proposal(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, ApiError> {
    with_http_role_scope(&state, &headers, None, |_| {
        spectx_provider::abort_proposal(&state.db, &state.db.oads_runtime, &id, false).map_err(Error::from)
    })?;
    Ok(Json(serde_json::json!({ "status": "aborted", "id": id })))
}

pub async fn revert_proposal(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Option<Json<RevertBody>>,
) -> Result<Json<ProposalRecord>, ApiError> {
    let token = body.and_then(|b| b.0.approval_token);
    let rec = with_http_role_scope(&state, &headers, None, |_| {
        spectx_provider::revert_proposal(&state.db, &state.db.oads_runtime, &id, token.as_deref()).map_err(Error::from)
    })?;
    Ok(Json(rec))
}

pub async fn race_proposals(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<RaceBody>,
) -> Result<Json<RaceResult>, ApiError> {
    let res = with_http_role_scope(&state, &headers, None, |_| {
        spectx_provider::race_proposals(
            &state.db,
            &state.db.oads_runtime,
            &body.proposals,
            &body.score_expr,
            body.descending,
            body.timeout_ms,
            body.discard_losers,
            body.promote_winner,
        )
        .map_err(Error::from)
    })?;
    Ok(Json(res))
}

pub async fn create_guard(
    State(state): State<AppState>,
    Json(spec): Json<GuardSpec>,
) -> Result<Json<GuardSpec>, ApiError> {
    if let Some(ref tbl) = spec.target_table {
        if is_hidden_table(tbl) || view_reads_private_table(&state.db, tbl) {
            return Err(ApiError::forbidden("guard cannot target internal or private relation"));
        }
    }
    match &spec.kind {
        GuardKind::Check { table, expr_sql } => {
            if is_hidden_table(table) || view_reads_private_table(&state.db, table) {
                return Err(ApiError::forbidden("guard cannot target internal or private relation"));
            }
            check_typed_sql_fragment(&state.db, expr_sql, FragmentKind::Filter).map_err(ApiError::from)?;
        }
        GuardKind::AssertInvariant { query_sql, .. } => {
            check_sql_reads_no_private_tables(&state.db, query_sql, true).map_err(ApiError::from)?;
        }
        GuardKind::MaxRowsAffected { table: Some(t), .. } | GuardKind::MaxDeleteRatio { table: t, .. } => {
            if is_hidden_table(t) || view_reads_private_table(&state.db, t) {
                return Err(ApiError::forbidden("guard cannot target internal or private relation"));
            }
        }
        GuardKind::NoDdlDrop | GuardKind::NoTruncate | GuardKind::MaxRowsAffected { table: None, .. } => {}
    }
    state
        .db
        .oads_runtime
        .proposal_store
        .put_guard(&state.db.storage, spec.clone())
        .map_err(|e| ApiError::from(Error::from(e)))?;
    Ok(Json(spec))
}

pub async fn list_guards(State(state): State<AppState>) -> Json<Vec<GuardSpec>> {
    Json(state.db.oads_runtime.proposal_store.list_guards())
}

pub async fn delete_guard(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .proposal_store
        .drop_guard(&state.db.storage, &name, false)
        .map_err(|e| ApiError::from(Error::from(e)))?;
    Ok(Json(serde_json::json!({ "status": "deleted", "name": name })))
}

pub async fn verify_manifest(
    State(state): State<AppState>,
    Json(manifest): Json<DataPrManifest>,
) -> Result<Json<VerifyManifestResponse>, ApiError> {
    let valid = state
        .db
        .oads_runtime
        .signer
        .verify_manifest(&manifest)
        .map_err(|e| ApiError::from(Error::from(e)))?;
    Ok(Json(VerifyManifestResponse { valid }))
}
