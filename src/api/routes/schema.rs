//! Schema inference, validation, and comparison API routes.

use axum::{routing::post, Router};

use crate::api::handlers::schema_handler;
use crate::api::server::AppState;

/// Create schema routes (`/v1/schema/*`).
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/infer", post(schema_handler::infer_schema))
        .route("/infer/batch", post(schema_handler::batch_infer_schema))
        .route("/compare", post(schema_handler::compare_schemas))
        .route("/validate", post(schema_handler::validate_schema))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EmbeddedDatabase;
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use std::sync::Arc;
    use tower::ServiceExt;

    // Updated from schema_compare_answers_501: /schema/compare now performs a real SQL AST diff.
    #[tokio::test]
    #[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
    async fn schema_compare_diffs_two_ddls() {
        let state = AppState {
            db: Arc::new(EmbeddedDatabase::new_in_memory().unwrap()),
            query_registry: Arc::new(crate::compute::QueryRegistry::new()),
            auth_bridge: None,
            oauth_registry: None,
            change_notifier: None,
        };
        let router: axum::Router<()> = routes().with_state(state);
        let response = router
            .oneshot(
                HttpRequest::builder()
                    .method("POST")
                    .uri("/compare")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"source":"CREATE TABLE a (x INT)","target":"CREATE TABLE b (y TEXT)"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1 << 20).await.unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["is_compatible"], serde_json::json!(false));
        assert_eq!(parsed["changes"].as_array().unwrap().len(), 2);
    }
}
