//! REST API module for HeliosDB-Nano
//!
//! Provides HTTP REST API endpoints for database operations.

pub mod app_store;
pub mod auth_bridge;
pub mod caller;
pub mod change_notifier;
pub mod dynamodb_expr;
pub mod graphql_parser;
pub mod graphql_schema;
pub mod handlers;
pub mod http_auth;
pub(crate) mod internal_tables;
pub mod jwt;
pub mod metrics;
pub mod middleware;
pub mod models;
pub mod oauth;
pub mod openapi;
pub mod postgrest;
pub mod protocol_common;
pub mod rest_executor;
pub mod routes;
pub mod server;

// Re-exports for convenience
pub use http_auth::{
    attach_http_auth, attach_http_auth_with_node_status, attach_http_auth_with_replication, http_bind_safety_check,
    http_require_tls_check, resolve_http_listen, HttpAuthPolicy, HttpAuthRejection, HttpRateLimits, IdentityStatus,
    NodeIdentityReport, ReplicationReport, ReplicationStatus, FAILURE_WINDOW, HTTP_DEFAULT_LISTEN, MAX_FAILURES,
    MAX_IN_FLIGHT_VERIFICATIONS, MAX_TRACKED_PEERS,
};
pub use middleware::{AuthMiddleware, RateLimitConfig, RateLimitMiddleware, UserContext};
pub use models::error::ApiError;
pub use openapi::OPENAPI_YAML;
pub use server::{ApiServer, EPHEMERAL_JWT_WARNING_PREFIX};
