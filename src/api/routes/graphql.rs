//! GraphQL `/graphql/v1` route definitions.

#![forbid(unsafe_code)]

use axum::{routing::get, Router};

use crate::api::handlers::graphql_handler;
use crate::api::server::AppState;

/// Mount `/graphql/v1` (`GET` read-only queries and `POST` queries/mutations).
pub fn routes() -> Router<AppState> {
    Router::new().route(
        "/v1",
        get(graphql_handler::graphql_get).post(graphql_handler::graphql_post),
    )
}
