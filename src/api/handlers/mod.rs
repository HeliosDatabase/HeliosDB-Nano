//! Handler implementations for API endpoints

pub mod agent_handler;
pub mod auth_handler;
pub mod branch_handler;
pub mod cancellation_handler;
pub mod chat_handler;
pub mod data_handler;
mod data_trigger_route;
pub mod document_handler;
pub mod dynamodb_handler;
pub mod graphql_handler;
#[cfg(feature = "oads")]
pub mod gym_handler;
pub mod hrana_handler;
#[cfg(feature = "oads")]
pub mod oads_handler;
pub mod oauth_handler;
pub mod pinecone_handler;
#[cfg(feature = "oads")]
pub mod proposal_handler;
pub mod query_handler;
pub mod rest_handler;
pub mod schema_handler;
pub mod vector_handler;
pub mod ws_handler;
