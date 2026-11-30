//! Hrana / libSQL v2 HTTP SQL pipeline routes (`/v2` and `/v2/pipeline`).

use axum::{
    routing::{get, post},
    Router,
};

use crate::api::{handlers::hrana_handler, server::AppState};

/// Create Hrana v2 pipeline routes.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/", get(hrana_handler::server_info))
        .route("/pipeline", post(hrana_handler::execute_pipeline))
}
