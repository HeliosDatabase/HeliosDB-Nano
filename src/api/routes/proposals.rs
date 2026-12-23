#![forbid(unsafe_code)]
//! Route definitions for `OADS-001` SpecTX (`/v1/proposals/*` and `/v1/spectx/*`).

use axum::{
    routing::{delete, get, post},
    Router,
};

use crate::api::{handlers::proposal_handler, server::AppState};

pub fn proposals_routes() -> Router<AppState> {
    Router::new()
        .route("/", post(proposal_handler::begin_proposal))
        .route("/", get(proposal_handler::list_proposals))
        .route("/race", post(proposal_handler::race_proposals))
        .route("/:id", get(proposal_handler::get_proposal))
        .route("/:id/execute", post(proposal_handler::execute_in_proposal))
        .route("/:id/query", post(proposal_handler::query_in_proposal))
        .route("/:id/diff", get(proposal_handler::diff_proposal))
        .route("/:id/prove", post(proposal_handler::prove_proposal))
        .route("/:id/promote", post(proposal_handler::promote_proposal))
        .route("/:id/abort", post(proposal_handler::abort_proposal))
        .route("/:id/revert", post(proposal_handler::revert_proposal))
}

pub fn spectx_routes() -> Router<AppState> {
    Router::new()
        .nest("/proposals", proposals_routes())
        .route("/guards", post(proposal_handler::create_guard))
        .route("/guards", get(proposal_handler::list_guards))
        .route("/guards/:name", delete(proposal_handler::delete_guard))
        .route("/verify", post(proposal_handler::verify_manifest))
}
