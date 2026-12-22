#![forbid(unsafe_code)]
//! Route definitions for `OADS-002` BranchGym (`/v1/gym/*`).

use axum::{
    routing::{delete, post},
    Router,
};

use crate::api::{handlers::gym_handler, server::AppState};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/capture", post(gym_handler::capture_snapshot))
        .route("/snapshots", post(gym_handler::capture_snapshot))
        .route("/snapshots/capture", post(gym_handler::capture_snapshot))
        .route("/fork", post(gym_handler::fork_batch))
        .route("/fork_batch", post(gym_handler::fork_batch))
        .route("/destroy", post(gym_handler::destroy_batch_post))
        .route("/reset", post(gym_handler::reset_branch))
        .route("/step", post(gym_handler::step_batch))
        .route("/step_batch", post(gym_handler::step_batch))
        .route("/reward", post(gym_handler::verify_batch))
        .route("/verify_batch", post(gym_handler::verify_batch))
        .route("/batches/:batch_id", delete(gym_handler::destroy_batch))
}
