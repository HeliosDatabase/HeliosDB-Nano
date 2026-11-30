//! AI configuration, runtime model calls, RAG, and semantic search for HeliosDB-Nano.

pub mod config;
pub mod providers;
pub mod rag;
pub mod runtime;
pub mod semantic;

pub use config::{AiConfig, ProviderConfig, ProviderKind};
pub use providers::{LlmProvider, LlmProviderConfig, LlmResponse};
pub use rag::{RagConfig, RagPipeline, RagResponse};
pub use runtime::{AiChatMessage, AiChatOptions, AiChatResult, AiRuntime, ConfiguredModelInfo};
pub use semantic::{SemanticSearch, SemanticSearchConfig};
