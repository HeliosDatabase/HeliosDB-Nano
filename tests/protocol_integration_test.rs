//! Protocol Integration Tests

#![cfg(feature = "internal-tests")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use heliosdb_nano::protocol::postgres::auth::AuthMethod;
use heliosdb_nano::protocols::{ServerManager, ServerManagerConfig};
use heliosdb_nano::{storage::StorageEngine, Config, EmbeddedDatabase};
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_server_manager_creation() {
    let config = Config::in_memory();
    let database = Arc::new(EmbeddedDatabase::with_config(config).unwrap());
    let server_config = ServerManagerConfig::default().with_postgres("127.0.0.1".to_string(), 0, AuthMethod::Trust);
    let manager = ServerManager::new(database, server_config);
    let health = manager.health_check();
    assert!(health.postgres_enabled);
    assert!(health.is_healthy());
}

#[test]
fn test_protocol_module_exports() {
    use heliosdb_nano::protocols::{
        ConnectionPool, LiteQueryExecutorAdapter, LiteStorageAdapter, PoolConfig, PubSubAdapter, PubSubManager,
        QueryExecutorAdapter, ServerHealth, ServerManager, ServerManagerConfig, StorageAdapter,
    };

    let _: Option<Box<dyn StorageAdapter>> = None;
    let _: Option<Box<dyn QueryExecutorAdapter>> = None;
    let _: Option<Box<dyn PubSubAdapter>> = None;
    let _ = (
        std::marker::PhantomData::<ConnectionPool>,
        std::marker::PhantomData::<LiteQueryExecutorAdapter>,
        std::marker::PhantomData::<LiteStorageAdapter>,
        std::marker::PhantomData::<PoolConfig>,
        std::marker::PhantomData::<PubSubManager>,
        std::marker::PhantomData::<ServerHealth>,
        std::marker::PhantomData::<ServerManager>,
        std::marker::PhantomData::<ServerManagerConfig>,
    );
}

#[test]
fn test_storage_adapter_integration() {
    use heliosdb_nano::protocols::{LiteStorageAdapter, StorageAdapter};

    let config = Config::in_memory();
    let engine = Arc::new(StorageEngine::open_in_memory(&config).unwrap());
    let adapter = LiteStorageAdapter::new(engine);

    adapter.put(b"test_key", b"test_value").unwrap();
    let value = adapter.get(b"test_key").unwrap();
    assert_eq!(value, Some(b"test_value".to_vec()));

    adapter.delete(b"test_key").unwrap();
    let value = adapter.get(b"test_key").unwrap();
    assert_eq!(value, None);
}

#[test]
fn test_query_executor_adapter_integration() {
    use heliosdb_nano::protocols::{LiteQueryExecutorAdapter, QueryExecutorAdapter};

    let config = Config::in_memory();
    let engine = Arc::new(StorageEngine::open_in_memory(&config).unwrap());
    let adapter = LiteQueryExecutorAdapter::new(engine);

    assert!(adapter
        .execute_query("CREATE TABLE test_table (id INT, name TEXT)")
        .is_ok());
    assert!(adapter
        .execute_query("INSERT INTO test_table (id, name) VALUES (1, 'Alice')")
        .is_ok());
    let rows = adapter.execute_query("SELECT * FROM test_table").unwrap();
    assert_eq!(rows.rows.len(), 1);
}

#[test]
fn test_connection_pool_integration() {
    use heliosdb_nano::protocols::{ConnectionPool, PoolConfig};

    let pool_config = PoolConfig {
        min_size: 2,
        max_size: 10,
        connection_timeout: Duration::from_secs(5),
        db_path: None,
        db_config: Config::in_memory(),
    };

    let pool = ConnectionPool::new(pool_config).unwrap();
    assert!(pool.get().is_ok());
    assert!(pool.stats().total_connections >= 1);
}
