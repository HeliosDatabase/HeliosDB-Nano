//! Branch operation handlers
//!
//! Implements HTTP request handlers for branch CRUD operations.

use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use tracing::{error, info, warn};

use crate::api::{
    internal_tables::is_hidden_table,
    models::{
        ApiError, BranchListResponse, BranchResponse, CreateBranchRequest, MergeBranchRequest, MergeBranchResponse,
    },
    server::AppState,
};
use crate::rls::withheld_from_app_user;
use crate::storage::BranchOptions;

/// List all branches
///
/// GET /v1/branches
///
/// Returns a list of all active branches in the database.
///
/// # Response
///
/// - 200 OK: Returns BranchListResponse with all branches
/// - 500 Internal Server Error: Database error
/// - 501 Not Implemented: Branching not enabled
pub async fn list_branches(State(state): State<AppState>) -> Result<Json<BranchListResponse>, ApiError> {
    info!("Listing all branches");

    // Access the branch manager from storage
    let branch_manager = state.db.storage.branch_manager().ok_or_else(|| {
        ApiError::new(
            axum::http::StatusCode::NOT_IMPLEMENTED,
            "BranchingNotEnabled",
            "Database branching is not enabled for this instance",
        )
    })?;

    let branches = branch_manager.list_branches().map_err(|e| {
        error!("Failed to list branches: {}", e);
        ApiError::from(e)
    })?;

    let response = BranchListResponse {
        total: branches.len(),
        branches: branches.into_iter().map(BranchResponse::from).collect(),
    };

    info!("Found {} branches", response.total);

    Ok(Json(response))
}

/// Create a new branch
///
/// POST /v1/branches
///
/// Creates a new database branch with the specified configuration.
///
/// # Request Body
///
/// - name: Branch name (required)
/// - parent: Parent branch name (optional, defaults to "main")
/// - snapshot_id: Snapshot to branch from (optional, defaults to current)
/// - options: Branch options (optional)
///
/// # Response
///
/// - 201 Created: Returns BranchResponse with created branch details
/// - 400 Bad Request: Invalid request
/// - 409 Conflict: Branch already exists
/// - 500 Internal Server Error: Database error
/// - 501 Not Implemented: Branching not enabled
pub async fn create_branch(
    State(state): State<AppState>,
    Json(request): Json<CreateBranchRequest>,
) -> Result<(StatusCode, Json<BranchResponse>), ApiError> {
    info!("Creating branch: {}", request.name);

    // Validate branch name
    if request.name.is_empty() {
        warn!("Invalid branch name: empty");
        return Err(ApiError::bad_request("Branch name cannot be empty"));
    }

    // Access the branch manager from storage
    let branch_manager = state.db.storage.branch_manager().ok_or_else(|| {
        ApiError::new(
            axum::http::StatusCode::NOT_IMPLEMENTED,
            "BranchingNotEnabled",
            "Database branching is not enabled for this instance",
        )
    })?;

    // Sprinter 6bc4a4040eb7 (B4): a snapshot asked for is an anchor, materialized
    // from version history; none is a fork of now.
    let snapshot_id = request.snapshot_id;

    // Convert options
    let options = request.options.map(BranchOptions::from).unwrap_or_default();

    // Create the branch — off the async worker (sprinter ccebc95977f1,
    // `runtime_offload`): it copies branch state synchronously.
    let created = crate::runtime_offload::offload_statement(|| {
        // Through the engine (sprinter 6bc4a4040eb7, B3 fix pass): the branch's
        // fork record of table incarnations is born in its creation batch.
        state
            .db
            .storage
            .create_branch_at_snapshot(&request.name, request.parent.as_deref(), snapshot_id, options)
    });
    let branch_id = created.map_err(|e| {
        error!("Failed to create branch '{}': {}", request.name, e);
        ApiError::from(e)
    })?;

    info!("Branch '{}' created with ID: {}", request.name, branch_id);

    // Get the created branch metadata
    let metadata = branch_manager.get_branch_by_name(&request.name).map_err(|e| {
        error!("Failed to retrieve created branch: {}", e);
        ApiError::from(e)
    })?;

    Ok((StatusCode::CREATED, Json(BranchResponse::from(metadata))))
}

/// Get branch details
///
/// GET /v1/branches/:name
///
/// Retrieves detailed information about a specific branch.
///
/// # Path Parameters
///
/// - name: Branch name
///
/// # Response
///
/// - 200 OK: Returns BranchResponse with branch details
/// - 404 Not Found: Branch does not exist
/// - 500 Internal Server Error: Database error
/// - 501 Not Implemented: Branching not enabled
pub async fn get_branch(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<BranchResponse>, ApiError> {
    info!("Getting branch: {}", name);

    // Access the branch manager from storage
    let branch_manager = state.db.storage.branch_manager().ok_or_else(|| {
        ApiError::new(
            axum::http::StatusCode::NOT_IMPLEMENTED,
            "BranchingNotEnabled",
            "Database branching is not enabled for this instance",
        )
    })?;

    let metadata = branch_manager.get_branch_by_name(&name).map_err(|e| {
        warn!("Branch '{}' not found: {}", name, e);
        ApiError::from(e)
    })?;

    info!("Found branch '{}'", name);

    Ok(Json(BranchResponse::from(metadata)))
}

/// Delete a branch
///
/// DELETE /v1/branches/:name
///
/// Deletes a branch. The branch must not have any child branches.
/// Cannot delete the main branch.
///
/// # Path Parameters
///
/// - name: Branch name
///
/// # Query Parameters
///
/// - if_exists: If true, don't error if branch doesn't exist (optional)
///
/// # Response
///
/// - 204 No Content: Branch deleted successfully
/// - 400 Bad Request: Cannot delete main branch or branch has children
/// - 404 Not Found: Branch does not exist (unless if_exists=true)
/// - 500 Internal Server Error: Database error
/// - 501 Not Implemented: Branching not enabled
pub async fn delete_branch(State(state): State<AppState>, Path(name): Path<String>) -> Result<StatusCode, ApiError> {
    info!("Deleting branch: {}", name);

    // Access the branch manager from storage
    let branch_manager = state.db.storage.branch_manager().ok_or_else(|| {
        ApiError::new(
            axum::http::StatusCode::NOT_IMPLEMENTED,
            "BranchingNotEnabled",
            "Database branching is not enabled for this instance",
        )
    })?;

    // Drop the branch (if_exists = false for strict error handling), off the
    // async worker (sprinter ccebc95977f1, `runtime_offload`).
    let dropped = crate::runtime_offload::offload_statement(|| branch_manager.drop_branch(&name, false));
    dropped.map_err(|e| {
        error!("Failed to delete branch '{}': {}", name, e);
        ApiError::from(e)
    })?;

    info!("Branch '{}' deleted successfully", name);

    Ok(StatusCode::NO_CONTENT)
}

/// Merge branches
///
/// POST /v1/branches/:name/merge
///
/// Merges the source branch (specified in path) into the target branch
/// (specified in request body).
///
/// # Path Parameters
///
/// - name: Source branch name to merge from
///
/// # Request Body
///
/// - target: Target branch name to merge into
/// - strategy: `auto` (default: refuse rows both sides changed when the fork
///   point is known, else the source wins), `manual` (refuse rows both sides
///   changed), `theirs` (the source wins them) or `ours` (the target keeps
///   them): `MERGE BRANCH … WITH (strategy = …)`.
///
/// # Response
///
/// - 200 OK: Merge completed, returns MergeBranchResponse
/// - 422 Unprocessable Entity: Branches are not in valid state for merge
/// - an error naming the conflicting rows when the strategy refuses them
/// - 404 Not Found: Source or target branch not found
/// - 500 Internal Server Error: Database error
/// - 501 Not Implemented: Branching not enabled
pub async fn merge_branch(
    State(state): State<AppState>,
    Path(source_name): Path<String>,
    Json(request): Json<MergeBranchRequest>,
) -> Result<Json<MergeBranchResponse>, ApiError> {
    info!("Merging branch '{}' into '{}'", source_name, request.target);

    // Access the branch manager from storage
    if state.db.storage.branch_manager().is_none() {
        return Err(ApiError::new(
            axum::http::StatusCode::NOT_IMPLEMENTED,
            "BranchingNotEnabled",
            "Database branching is not enabled for this instance",
        ));
    }

    // sprinter 6bc4a4040eb7 (B1 second fix pass): the engine's MERGE — the one
    // `MERGE BRANCH` runs — which copies the source's TABLE rows into the
    // target (this route used to call `BranchManager::merge_branch`, whose keys
    // SQL never writes). The strategy is the SQL one: `auto` refuses rows both
    // sides changed when the fork point is known (else the source wins),
    // `manual` = `fail` (refuses them), `theirs` = `source_wins`, `ours` =
    // `target_wins` (see `storage::branch_diff`).
    let strategy: crate::storage::MergeStrategy = request.strategy.into();
    // Off the async worker (sprinter ccebc95977f1, `runtime_offload`): the merge
    // moves every changed row synchronously.
    let merged = crate::runtime_offload::offload_statement(|| {
        state.db.merge_branch_into_with(&source_name, &request.target, strategy)
    });
    let merge_result = merged.map_err(|e| {
        error!("Failed to merge '{}' into '{}': {}", source_name, request.target, e);
        ApiError::from(e)
    })?;

    let message = if merge_result.completed {
        if merge_result.conflicts.is_empty() {
            // Conflicts are looked for only when the fork point is known
            // (into main, from a branch of main, with time travel on): say
            // which, rather than claim "no conflicts" nothing checked.
            let known = state
                .db
                .storage
                .compare_branches(&source_name, &request.target, Some(""))
                .map(|comparison| comparison.three_way)
                .unwrap_or(false);
            if known {
                format!(
                    "merged {} keys from '{}' into '{}'; strategy {:?}",
                    merge_result.merged_keys, source_name, request.target, request.strategy
                )
            } else {
                format!(
                    "merged {} keys from '{}' into '{}'; conflicts are not detected for this pair",
                    merge_result.merged_keys, source_name, request.target
                )
            }
        } else {
            format!(
                "Successfully merged {} keys from '{}' into '{}' with {} conflicts resolved",
                merge_result.merged_keys,
                source_name,
                request.target,
                merge_result.conflicts.len()
            )
        }
    } else {
        format!(
            "Merge from '{}' into '{}' failed due to {} conflicts (manual strategy requires conflict resolution)",
            source_name,
            request.target,
            merge_result.conflicts.len()
        )
    };

    info!("{}", message);

    Ok(Json(MergeBranchResponse {
        merge_timestamp: merge_result.merge_timestamp,
        merged_keys: merge_result.merged_keys,
        conflicts: merge_result.conflicts.into_iter().map(|c| c.into()).collect(),
        completed: merge_result.completed,
        message,
    }))
}

/// What a branch changed, against a target
///
/// GET /v1/branches/:name/diff?target=main[&table=t]
///
/// The rows of `hdb_branch_diff(name, target [, table])` and the counts of
/// `hdb_branch_diff_summary`, as JSON (`sql::branch_diff_functions::diff_json`).
/// `target` defaults to `main`.
///
/// # Response
///
/// - 200 OK: `{source, target, conflicts_known, conflicts, summary, rows}`
/// - 404 Not Found: Source or target branch not found
/// - 501 Not Implemented: Branching not enabled
pub async fn diff_branch(
    State(state): State<AppState>,
    Path(source_name): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if state.db.storage.branch_manager().is_none() {
        return Err(ApiError::new(
            axum::http::StatusCode::NOT_IMPLEMENTED,
            "BranchingNotEnabled",
            "Database branching is not enabled for this instance",
        ));
    }
    let target = params.get("target").map_or("main", String::as_str).to_string();
    let table = params.get("table").cloned();
    if state.db.storage.is_ghost_branch(&source_name) || state.db.storage.is_ghost_branch(&target) {
        let mut err = ApiError::forbidden(format!(
            "[GB001] ghost branch '{source_name}' cannot be read via unmasked diff endpoint"
        ));
        err.code = Some("GB001".to_string());
        return Err(err);
    }
    let compared = crate::runtime_offload::offload_statement(|| {
        state
            .db
            .storage
            .compare_branches(&source_name, &target, table.as_deref())
    });
    let mut comparison = compared.map_err(|e| {
        warn!("Failed to diff '{}' against '{}': {}", source_name, target, e);
        ApiError::from(e)
    })?;
    comparison
        .tables
        .retain(|diff| !is_hidden_table(&diff.table) && !withheld_from_app_user(&state.db.storage, &diff.table));
    Ok(Json(crate::sql::branch_diff_functions::diff_json(&comparison)))
}

#[derive(Debug, Default, serde::Deserialize)]
pub struct ResetBranchRequest {
    #[serde(default)]
    pub keep_snapshot: bool,
}

/// Reset an active branch's overlay deltas in `O(delta)` time (`POST /v1/branches/:name/reset`).
pub async fn reset_branch(
    State(state): State<AppState>,
    Path(name): Path<String>,
    body: Option<Json<ResetBranchRequest>>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let keep_snapshot = body.is_some_and(|b| b.keep_snapshot);
    let started = std::time::Instant::now();
    let meta = crate::runtime_offload::offload_statement(|| state.db.storage.reset_branch(&name, keep_snapshot))
        .map_err(ApiError::from)?;
    let reset_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
    Ok(Json(serde_json::json!({
        "branch": meta.name,
        "branch_id": meta.branch_id,
        "base_scn": meta.created_from_snapshot,
        "keep_snapshot": keep_snapshot,
        "reset_us": reset_us,
    })))
}

/// List non-frozen DDL changes on a branch (`GET /v1/branches/:name/schema-diff?target=main`).
pub async fn schema_diff_branch(
    State(state): State<AppState>,
    Path(source_name): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let target = params.get("target").map_or("main", String::as_str).to_string();
    if state.db.storage.is_ghost_branch(&source_name) || state.db.storage.is_ghost_branch(&target) {
        let mut err = ApiError::forbidden(format!(
            "[GB001] ghost branch '{source_name}' cannot be read via unmasked schema-diff endpoint"
        ));
        err.code = Some("GB001".to_string());
        return Err(err);
    }
    let mut changes =
        crate::runtime_offload::offload_statement(|| state.db.storage.compare_branch_schemas(&source_name, &target))
            .map_err(ApiError::from)?;
    changes.retain(|change| {
        let target = if change.object_type == "COLUMN" {
            change
                .object_name
                .rsplit_once('.')
                .map_or(change.object_name.as_str(), |(tbl, _)| tbl)
        } else {
            change.object_name.as_str()
        };
        !is_hidden_table(target)
    });
    Ok(Json(serde_json::json!({
        "source": source_name,
        "target": target,
        "ddl_changes": changes,
    })))
}

/// Generate deterministic forward & inverse SQL/JSON patch (`GET /v1/branches/:name/patch?target=main[&table=t]`).
pub async fn patch_branch(
    State(state): State<AppState>,
    Path(source_name): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let target = params.get("target").map_or("main", String::as_str).to_string();
    if state.db.storage.is_ghost_branch(&source_name) || state.db.storage.is_ghost_branch(&target) {
        let mut err = ApiError::forbidden(format!(
            "[GB001] ghost branch '{source_name}' cannot be read via unmasked patch endpoint"
        ));
        err.code = Some("GB001".to_string());
        return Err(err);
    }
    let table = params.get("table").cloned();
    let mut entries = crate::runtime_offload::offload_statement(|| {
        state
            .db
            .storage
            .generate_branch_patch(&source_name, &target, table.as_deref())
    })
    .map_err(ApiError::from)?;
    entries.retain(|entry| !is_hidden_table(&entry.table) && !withheld_from_app_user(&state.db.storage, &entry.table));
    Ok(Json(serde_json::json!({
        "source": source_name,
        "target": target,
        "entries": entries,
    })))
}

/// List 3-way merge conflict rows (`GET /v1/branches/:name/conflicts?target=main`).
pub async fn conflicts_branch(
    State(state): State<AppState>,
    Path(source_name): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let target = params.get("target").map_or("main", String::as_str).to_string();
    if state.db.storage.is_ghost_branch(&source_name) || state.db.storage.is_ghost_branch(&target) {
        let mut err = ApiError::forbidden(format!(
            "[GB001] ghost branch '{source_name}' cannot be read via unmasked conflicts endpoint"
        ));
        err.code = Some("GB001".to_string());
        return Err(err);
    }
    let mut conflicts =
        crate::runtime_offload::offload_statement(|| state.db.storage.branch_conflicts(&source_name, &target))
            .map_err(ApiError::from)?;
    conflicts.retain(|conflict| {
        !is_hidden_table(&conflict.table_name) && !withheld_from_app_user(&state.db.storage, &conflict.table_name)
    });
    Ok(Json(serde_json::json!({
        "source": source_name,
        "target": target,
        "conflict_count": conflicts.len(),
        "conflicts": conflicts,
    })))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::api::models::branch::MergeStrategyDto;
    use crate::EmbeddedDatabase;
    use std::sync::Arc;

    fn create_test_state() -> AppState {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        let query_registry = Arc::new(crate::compute::QueryRegistry::new());
        AppState {
            db,
            query_registry,
            auth_bridge: None,
            oauth_registry: None,
            change_notifier: None,
        }
    }

    #[tokio::test]
    async fn test_list_branches() {
        let state = create_test_state();

        let result = list_branches(State(state)).await;
        assert!(result.is_ok());

        let response = result.unwrap();
        // Should have at least the main branch
        assert!(response.0.total >= 1);
    }

    #[tokio::test]
    async fn test_create_branch() {
        let state = create_test_state();

        let request = CreateBranchRequest {
            name: "test-branch".to_string(),
            parent: Some("main".to_string()),
            snapshot_id: None,
            options: None,
        };

        let result = create_branch(State(state), Json(request)).await;
        assert!(result.is_ok());

        let (status, response) = result.unwrap();
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(response.0.name, "test-branch");
    }

    #[tokio::test]
    async fn test_create_branch_empty_name() {
        let state = create_test_state();

        let request = CreateBranchRequest {
            name: "".to_string(),
            parent: None,
            snapshot_id: None,
            options: None,
        };

        let result = create_branch(State(state), Json(request)).await;
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_get_branch() {
        let state = create_test_state();

        // Get the main branch
        let result = get_branch(State(state), Path("main".to_string())).await;
        assert!(result.is_ok());

        let response = result.unwrap();
        assert_eq!(response.0.name, "main");
    }

    #[tokio::test]
    async fn test_get_branch_not_found() {
        let state = create_test_state();

        let result = get_branch(State(state), Path("nonexistent".to_string())).await;
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert_eq!(err.status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_delete_branch() {
        let state = create_test_state();

        // Create a branch first
        let request = CreateBranchRequest {
            name: "temp-branch".to_string(),
            parent: Some("main".to_string()),
            snapshot_id: None,
            options: None,
        };
        let _ = create_branch(State(state.clone()), Json(request)).await.unwrap();

        // Delete it
        let result = delete_branch(State(state), Path("temp-branch".to_string())).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_delete_main_branch() {
        let state = create_test_state();

        let result = delete_branch(State(state), Path("main".to_string())).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_merge_branch() {
        let state = create_test_state();

        // Create a branch to merge
        let create_req = CreateBranchRequest {
            name: "feature".to_string(),
            parent: Some("main".to_string()),
            snapshot_id: None,
            options: None,
        };
        let _ = create_branch(State(state.clone()), Json(create_req)).await.unwrap();

        // Merge it back
        let merge_req = MergeBranchRequest {
            target: "main".to_string(),
            strategy: MergeStrategyDto::Auto,
        };

        let result = merge_branch(State(state), Path("feature".to_string()), Json(merge_req)).await;
        assert!(result.is_ok());

        let response = result.unwrap();
        assert!(response.0.completed);
    }
}
