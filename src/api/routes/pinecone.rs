//! Pinecone-compatible HTTP route definitions.

#![forbid(unsafe_code)]

use axum::{
    routing::{get, post},
    Router,
};

use crate::api::handlers::pinecone_handler;
use crate::api::server::AppState;

/// Mount control-plane, data-plane, and fail-closed `501` Pinecone routes.
pub fn routes() -> Router<AppState> {
    Router::new()
        // Control plane
        .route("/indexes", get(pinecone_handler::list_indexes).post(pinecone_handler::create_index))
        .route(
            "/indexes/:index_name",
            get(pinecone_handler::describe_index)
                .patch(pinecone_handler::configure_index)
                .delete(pinecone_handler::delete_index),
        )
        // Data plane (path-scoped)
        .route("/indexes/:index_name/vectors/upsert", post(pinecone_handler::upsert_by_path))
        .route("/indexes/:index_name/query", post(pinecone_handler::query_by_path))
        .route("/indexes/:index_name/vectors/fetch", get(pinecone_handler::fetch_by_path))
        .route("/indexes/:index_name/vectors/update", post(pinecone_handler::update_by_path))
        .route("/indexes/:index_name/vectors/delete", post(pinecone_handler::delete_by_path))
        .route("/indexes/:index_name/vectors/list", get(pinecone_handler::list_vectors_by_path))
        .route(
            "/indexes/:index_name/describe_index_stats",
            post(pinecone_handler::stats_by_path).get(pinecone_handler::stats_by_path),
        )
        // Data plane (root host aliases resolved via X-Pinecone-Index / ?index= / sole index)
        .route("/vectors/upsert", post(pinecone_handler::upsert_root))
        .route("/query", post(pinecone_handler::query_root))
        .route("/vectors/fetch", get(pinecone_handler::fetch_root))
        .route("/vectors/update", post(pinecone_handler::update_root))
        .route("/vectors/delete", post(pinecone_handler::delete_root))
        .route("/vectors/list", get(pinecone_handler::list_vectors_root))
        .route(
            "/describe_index_stats",
            post(pinecone_handler::stats_root).get(pinecone_handler::stats_root),
        )
        // Fail-closed 501 endpoints for unsupported Pinecone features
        .route("/collections", get(pinecone_handler::not_implemented).post(pinecone_handler::not_implemented))
        .route(
            "/collections/*rest",
            get(pinecone_handler::not_implemented)
                .post(pinecone_handler::not_implemented)
                .delete(pinecone_handler::not_implemented),
        )
        .route("/bulk/imports", get(pinecone_handler::not_implemented).post(pinecone_handler::not_implemented))
        .route(
            "/bulk/imports/*rest",
            get(pinecone_handler::not_implemented)
                .post(pinecone_handler::not_implemented)
                .delete(pinecone_handler::not_implemented),
        )
        .route("/assistants", get(pinecone_handler::not_implemented).post(pinecone_handler::not_implemented))
        .route(
            "/assistants/*rest",
            get(pinecone_handler::not_implemented)
                .post(pinecone_handler::not_implemented)
                .patch(pinecone_handler::not_implemented)
                .delete(pinecone_handler::not_implemented),
        )
}
