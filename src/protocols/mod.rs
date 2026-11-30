//! Protocol integration layer
//!
//! Provides storage, query execution, pub/sub, and server manager adapters for
//! HeliosDB Nano protocol handlers.

pub mod adapters;
pub mod server_manager;

pub use adapters::{
    ConnectionPool, LiteQueryExecutorAdapter, LiteStorageAdapter, PoolConfig, PubSubAdapter, PubSubManager,
    QueryExecutorAdapter, StorageAdapter,
};
pub use server_manager::{ServerHealth, ServerManager, ServerManagerConfig};
