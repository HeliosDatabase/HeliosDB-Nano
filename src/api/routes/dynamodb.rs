//! DynamoDB-compatible HTTP JSON route definitions (`POST /`, `POST /dynamodb`, `POST /dynamodb/v1`).

#![forbid(unsafe_code)]

use axum::{routing::post, Router};

use crate::api::handlers::dynamodb_handler;
use crate::api::server::AppState;

/// Mount DynamoDB `X-Amz-Target: DynamoDB_20120810.*` dispatch routes.
///
/// Note: only binds `POST /`, leaving `GET /` free for the daemon health check.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/", post(dynamodb_handler::dispatch))
        .route("/dynamodb", post(dynamodb_handler::dispatch))
        .route("/dynamodb/v1", post(dynamodb_handler::dispatch))
}
