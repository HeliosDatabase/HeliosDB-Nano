#![forbid(unsafe_code)]
//! HTTP handlers for `OADS-002` BranchGym (`/v1/gym/*`).

use axum::{
    extract::{Path, State},
    Json,
};

use crate::api::models::ApiError;
use crate::api::server::AppState;
use crate::oads::core::branchgym::{
    CaptureSnapshotRequest, CaptureSnapshotResponse, DestroyBatchRequest, ForkBatchRequest, ForkBatchResponse,
    ResetBranchRequest, ResetBranchResponse, StepBatchRequest, StepBatchResponse, VerifyBatchRequest,
    VerifyBatchResponse,
};
use crate::Error;

pub async fn capture_snapshot(
    State(state): State<AppState>,
    Json(req): Json<CaptureSnapshotRequest>,
) -> Result<Json<CaptureSnapshotResponse>, ApiError> {
    let resp = state
        .db
        .oads_runtime
        .gym
        .capture_snapshot(&state.db, &req)
        .map_err(|e| ApiError::from(Error::from(e)))?;
    Ok(Json(resp))
}

pub async fn fork_batch(
    State(state): State<AppState>,
    Json(req): Json<ForkBatchRequest>,
) -> Result<Json<ForkBatchResponse>, ApiError> {
    let resp = state
        .db
        .oads_runtime
        .gym
        .fork_batch(&state.db, &req)
        .map_err(|e| ApiError::from(Error::from(e)))?;
    Ok(Json(resp))
}

pub async fn reset_branch(
    State(state): State<AppState>,
    Json(req): Json<ResetBranchRequest>,
) -> Result<Json<ResetBranchResponse>, ApiError> {
    let resp = state
        .db
        .oads_runtime
        .gym
        .reset_branch(&state.db, &req)
        .map_err(|e| ApiError::from(Error::from(e)))?;
    Ok(Json(resp))
}

pub async fn step_batch(
    State(state): State<AppState>,
    Json(req): Json<StepBatchRequest>,
) -> Result<Json<StepBatchResponse>, ApiError> {
    let resp = state
        .db
        .oads_runtime
        .gym
        .step_batch(&state.db, &req)
        .map_err(|e| ApiError::from(Error::from(e)))?;
    Ok(Json(resp))
}

pub async fn verify_batch(
    State(state): State<AppState>,
    Json(req): Json<VerifyBatchRequest>,
) -> Result<Json<VerifyBatchResponse>, ApiError> {
    let resp = state
        .db
        .oads_runtime
        .gym
        .verify_batch(&state.db, &req)
        .map_err(|e| ApiError::from(Error::from(e)))?;
    Ok(Json(resp))
}

pub async fn destroy_batch(
    State(state): State<AppState>,
    Path(batch_id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let dropped = state
        .db
        .oads_runtime
        .gym
        .destroy_batch(&state.db, &batch_id)
        .map_err(|e| ApiError::from(Error::from(e)))?;
    Ok(Json(serde_json::json!({
        "batch_id": batch_id,
        "dropped_branches": dropped,
    })))
}

pub async fn destroy_batch_post(
    State(state): State<AppState>,
    Json(req): Json<DestroyBatchRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let dropped = state
        .db
        .oads_runtime
        .gym
        .destroy_batch(&state.db, &req.batch_id)
        .map_err(|e| ApiError::from(Error::from(e)))?;
    Ok(Json(serde_json::json!({
        "batch_id": req.batch_id,
        "dropped_branches": dropped,
    })))
}
