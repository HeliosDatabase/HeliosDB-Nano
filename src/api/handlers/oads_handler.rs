#![forbid(unsafe_code)]
//! HTTP handlers for the OADS catalog and Wave 1–3 endpoints (`/v1/oads/*`, etc.).

use axum::{
    extract::{Path, State},
    Json,
};

use crate::api::models::ApiError;
use crate::api::server::AppState;
use crate::Error;

pub async fn get_standards() -> Json<serde_json::Value> {
    Json(crate::oads::catalog::standards_payload())
}

// ---------------------------------------------------------------------------
// OADS-003 TrustTags
// ---------------------------------------------------------------------------

pub async fn tt_create_policy(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::trusttags::CreatePolicyRequest>,
) -> Result<Json<crate::oads::trusttags::TaintPolicyRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .trusttags
        .create_policy(&state.db.storage, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn tt_list_policies(State(state): State<AppState>) -> Json<Vec<crate::oads::trusttags::TaintPolicyRecord>> {
    Json(state.db.oads_runtime.trusttags.list_policies())
}

pub async fn tt_check(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::trusttags::CheckTaintRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .trusttags
        .check_access(&req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn tt_envelope(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::trusttags::EnvelopeRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .trusttags
        .handle_envelope(&state.db.oads_runtime.signer, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-004 CtxQL
// ---------------------------------------------------------------------------

pub async fn ctxql_compile(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::ctxql::ContextCompileRequest>,
) -> Result<Json<crate::oads::ctxql::CompiledContext>, ApiError> {
    crate::oads::ctxql::compile_context(&state.db, &req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-005 OCB (.mind)
// ---------------------------------------------------------------------------

pub async fn ocb_export(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::ocb::ExportMindRequest>,
) -> Result<Json<crate::oads::ocb::MindCapsuleRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .ocb
        .export_mind(&state.db, &req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn ocb_hibernate(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::ocb::MindNameRequest>,
) -> Result<Json<crate::oads::ocb::MindCapsuleRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .ocb
        .hibernate(&state.db, &req.name)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn ocb_wake(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::ocb::MindNameRequest>,
) -> Result<Json<crate::oads::ocb::MindCapsuleRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .ocb
        .wake(&state.db, &req.name)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn ocb_get(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<crate::oads::ocb::MindCapsuleRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .ocb
        .get(&name)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-006 PolySpec
// ---------------------------------------------------------------------------

pub async fn polyspec_validate(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::polyspec::PolySpecRequest>,
) -> Result<Json<crate::oads::polyspec::PolySpecStackRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .polyspec
        .validate_and_save(&state.db.storage, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn polyspec_list(State(state): State<AppState>) -> Json<Vec<crate::oads::polyspec::PolySpecStackRecord>> {
    Json(state.db.oads_runtime.polyspec.list())
}

// ---------------------------------------------------------------------------
// OADS-007 ToolDDL
// ---------------------------------------------------------------------------

pub async fn toolddl_create(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave2::CreateToolRequest>,
) -> Result<Json<crate::oads::wave2::AgentToolRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .toolddl
        .create_tool(&state.db.storage, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn toolddl_list(State(state): State<AppState>) -> Json<Vec<crate::oads::wave2::AgentToolRecord>> {
    Json(state.db.oads_runtime.toolddl.list())
}

pub async fn toolddl_delete(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .toolddl
        .delete_tool(&state.db.storage, &name)
        .map(|deleted| Json(serde_json::json!({ "name": name, "deleted": deleted })))
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn toolddl_invoke(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Json(req): Json<crate::oads::wave2::InvokeToolRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .toolddl
        .invoke(&state.db, &name, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-008 LiveBind
// ---------------------------------------------------------------------------

pub async fn livebind_create(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave2::CreateLiveBindingRequest>,
) -> Result<Json<crate::oads::wave2::LiveBindingRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .livebind
        .create(&state.db, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn livebind_list(State(state): State<AppState>) -> Json<Vec<crate::oads::wave2::LiveBindingRecord>> {
    Json(state.db.oads_runtime.livebind.list())
}

pub async fn livebind_poll(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .livebind
        .poll(&state.db, &name)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-009 GhostBranch
// ---------------------------------------------------------------------------

pub async fn ghost_create(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave2::CreateGhostBranchRequest>,
) -> Result<Json<crate::oads::wave2::GhostBranchRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .ghostbranch
        .create(&state.db, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn ghost_list(State(state): State<AppState>) -> Json<Vec<crate::oads::wave2::GhostBranchRecord>> {
    Json(state.db.oads_runtime.ghostbranch.list())
}

pub async fn ghost_query(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Json(req): Json<crate::oads::wave2::GhostQueryRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .ghostbranch
        .query(&state.db, &name, &req.sql)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-010 AgentWASM
// ---------------------------------------------------------------------------

pub async fn wasm_register(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave2::RegisterWasmRequest>,
) -> Result<Json<crate::oads::wave2::WasmFunctionRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .agentwasm
        .register(&state.db.storage, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn wasm_list(State(state): State<AppState>) -> Json<Vec<crate::oads::wave2::WasmFunctionRecord>> {
    Json(state.db.oads_runtime.agentwasm.list())
}

#[derive(Debug, Clone, serde::Deserialize, Default)]
pub struct ExecWasmRequest {
    #[serde(default)]
    pub entry: Option<String>,
    #[serde(default)]
    pub args: Vec<i32>,
}

pub async fn wasm_exec(
    State(state): State<AppState>,
    Path(name): Path<String>,
    body: axum::body::Bytes,
) -> Result<Json<serde_json::Value>, ApiError> {
    let req: ExecWasmRequest = if body.is_empty() {
        ExecWasmRequest::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| ApiError::bad_request(format!("invalid wasm exec body: {e}")))?
    };
    state
        .db
        .oads_runtime
        .agentwasm
        .exec(&state.db.storage, &name, req.entry.as_deref(), &req.args)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-011 SemCacheWire
// ---------------------------------------------------------------------------

pub async fn semcache_put(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave2::SemCachePutRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .semcache
        .put(&state.db, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn semcache_get(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave2::SemCacheGetRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .semcache
        .get(&state.db, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn semcache_invalidate(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave2::SemCacheInvalidateRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .semcache
        .invalidate(&state.db.storage, &req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-012 ContractSQL
// ---------------------------------------------------------------------------

pub async fn contract_create(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave2::SchemaContractRecord>,
) -> Result<Json<crate::oads::wave2::SchemaContractRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .contractsql
        .put_contract(&state.db.storage, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn contract_list(State(state): State<AppState>) -> Json<Vec<crate::oads::wave2::SchemaContractRecord>> {
    Json(state.db.oads_runtime.contractsql.list())
}

pub async fn contract_validate(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave2::ValidateDdlRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .contractsql
        .validate_ddl(&state.db, &req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-013 DataLease
// ---------------------------------------------------------------------------

pub async fn lease_create(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave2::CreateLeaseRequest>,
) -> Result<Json<crate::oads::wave2::DataLeaseRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .datalease
        .create(&state.db.storage, &state.db.oads_runtime.signer, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn lease_list(State(state): State<AppState>) -> Json<Vec<crate::oads::wave2::DataLeaseRecord>> {
    Json(state.db.oads_runtime.datalease.list())
}

pub async fn lease_check(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave2::CheckLeaseRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .datalease
        .check(&req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn lease_revoke(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<crate::oads::wave2::DataLeaseRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .datalease
        .revoke(&state.db.storage, &id)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-014 AWP
// ---------------------------------------------------------------------------

pub async fn awp_create_world(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave3::CreateWorldRequest>,
) -> Result<Json<crate::oads::wave3::AgentWorldRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .awp
        .create_world(&state.db, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn awp_list_worlds(State(state): State<AppState>) -> Json<Vec<crate::oads::wave3::AgentWorldRecord>> {
    Json(state.db.oads_runtime.awp.list_worlds())
}

pub async fn awp_join_world(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<crate::oads::wave3::JoinWorldRequest>,
) -> Result<Json<crate::oads::wave3::AgentWorldRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .awp
        .join_world(&state.db.storage, &id, &req.agent_id)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn awp_blackboard_post(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<crate::oads::wave3::BlackboardPostRequest>,
) -> Result<Json<crate::oads::wave3::AgentWorldRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .awp
        .post_blackboard(&state.db.storage, &id, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-015 KVSQL
// ---------------------------------------------------------------------------

pub async fn kvsql_put(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave3::PutKvBlockRequest>,
) -> Result<Json<crate::oads::wave3::KvBlockMeta>, ApiError> {
    state
        .db
        .oads_runtime
        .kvsql
        .put_block(&state.db.storage, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn kvsql_get(
    State(state): State<AppState>,
    Path((namespace, prefix_hash, layer_index)): Path<(String, String, u32)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .kvsql
        .get_block(&state.db.storage, &namespace, &prefix_hash, layer_index)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn kvsql_delete(
    State(state): State<AppState>,
    Path((namespace, prefix_hash, layer_index)): Path<(String, String, u32)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .kvsql
        .delete_block(&state.db.storage, &namespace, &prefix_hash, layer_index)
        .map(|deleted| Json(serde_json::json!({ "deleted": deleted })))
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-016 CausalTrace
// ---------------------------------------------------------------------------

pub async fn trace_record(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave3::RecordTraceRequest>,
) -> Result<Json<crate::oads::wave3::CausalReceiptRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .causaltrace
        .record(&state.db, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn trace_list(State(state): State<AppState>) -> Json<Vec<crate::oads::wave3::CausalReceiptRecord>> {
    Json(state.db.oads_runtime.causaltrace.list())
}

pub async fn trace_get(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<crate::oads::wave3::CausalReceiptRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .causaltrace
        .get(&id)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-017 BudgetSQL
// ---------------------------------------------------------------------------

pub async fn budget_evaluate(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave3::BudgetEvaluateRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    crate::oads::wave3::evaluate_budget(&state.db, &req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-018 SemanticSQL
// ---------------------------------------------------------------------------

pub async fn semconst_create(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave3::SemanticConstraintRecord>,
) -> Result<Json<crate::oads::wave3::SemanticConstraintRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .semanticsql
        .put_constraint(&state.db.storage, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn semconst_list(State(state): State<AppState>) -> Json<Vec<crate::oads::wave3::SemanticConstraintRecord>> {
    Json(state.db.oads_runtime.semanticsql.list())
}

pub async fn semconst_check(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave3::SemanticCheckRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .semanticsql
        .check(&req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

// ---------------------------------------------------------------------------
// OADS-019 MeshSync
// ---------------------------------------------------------------------------

pub async fn mesh_post_delta(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave3::BlindDeltaRecord>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .meshsync
        .accept_delta(&state.db.storage, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn mesh_list_deltas(State(state): State<AppState>) -> Json<Vec<crate::oads::wave3::BlindDeltaRecord>> {
    Json(state.db.oads_runtime.meshsync.list())
}

// ---------------------------------------------------------------------------
// OADS-020 ShadowCut
// ---------------------------------------------------------------------------

pub async fn shadow_create(
    State(state): State<AppState>,
    Json(req): Json<crate::oads::wave3::CreateShadowCutRequest>,
) -> Result<Json<crate::oads::wave3::ShadowCutRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .shadowcut
        .create(&state.db, req)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn shadow_list(State(state): State<AppState>) -> Json<Vec<crate::oads::wave3::ShadowCutRecord>> {
    Json(state.db.oads_runtime.shadowcut.list())
}

pub async fn shadow_compare(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<crate::oads::wave3::ShadowCompareRequest>,
) -> Result<Json<crate::oads::wave3::ShadowCutRecord>, ApiError> {
    state
        .db
        .oads_runtime
        .shadowcut
        .compare(&state.db, &id, &req.sql)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}

pub async fn shadow_promote(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .db
        .oads_runtime
        .shadowcut
        .promote(&state.db.storage, &id)
        .map(Json)
        .map_err(|e| ApiError::from(Error::from(e)))
}
