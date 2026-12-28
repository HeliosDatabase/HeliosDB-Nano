//! Route definitions for REST API

pub mod agents;
pub mod branches;
pub mod cancellation;
pub mod chat;
pub mod data;
pub mod documents;
pub mod dynamodb;
pub mod graphql;
#[cfg(feature = "oads")]
pub mod gym;
pub mod hrana;
#[cfg(feature = "oads")]
pub mod oads;
pub mod pinecone;
#[cfg(feature = "oads")]
pub mod proposals;
pub mod query;
pub mod rest;
pub mod schema;
pub mod vectors;
pub mod webhooks;

use crate::api::handlers::{branch_handler, query_handler};
use crate::api::openapi;
use crate::api::server::AppState;
use axum::{routing::post, Router};

/// Create v1 API routes
pub fn v1_routes() -> Router<AppState> {
    let databases_router = Router::new()
        .route("/:name/query", post(query_handler::execute_database_query))
        .route("/:name/execute", post(query_handler::execute_database_statement));

    let router = Router::new()
        // Core database routes
        .route(
            "/branches/",
            axum::routing::get(branch_handler::list_branches).post(branch_handler::create_branch),
        )
        .nest("/branches", branches::routes())
        .nest("/branches", query::routes())
        .nest("/databases", databases_router)
        .nest("/branches", data::routes())
        // Query management and cancellation
        .nest("/queries", cancellation::routes())
        // AI-native routes
        .nest("/vectors", vectors::routes())
        .nest("/agents", agents::routes())
        .route(
            "/documents/",
            axum::routing::get(crate::api::handlers::document_handler::list_documents)
                .post(crate::api::handlers::document_handler::create_document),
        )
        .nest("/documents", documents::routes())
        .nest("/chat", chat::routes())
        .nest("/schema", schema::routes())
        // Git integration webhooks
        .nest("/webhooks", webhooks::routes())
        // OpenAPI documentation (public, no auth)
        .merge(openapi::routes());
    #[cfg(feature = "oads")]
    let router = oads::mount_v1(
        router
            .nest("/gym", gym::routes())
            .nest("/proposals", proposals::proposals_routes())
            .nest("/spectx", proposals::spectx_routes()),
    );
    router
}
