//! Durable shard-key and table-class catalog (`meta:shardkey:`, `meta:shardclass:`,
//! `meta:shardrefver:`) and per-engine generation-stamped cache.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use parking_lot::RwLock;
use rocksdb::{WriteBatch, WriteOptions};
use serde::{Deserialize, Serialize};

use super::{partition_catalog, DdlBatch, StorageEngine};
use crate::shard::hash::hash_name;
use crate::storage::internal_relations::is_internal_relation;
use crate::{DataType, Error, Result};

const RECORD_VERSION: u8 = 1;
const MAX_CACHED_ENGINES: usize = 64;

/// Durable shard-key declaration stored at `meta:shardkey:{table}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardKeyRecord {
    pub columns: Vec<String>,
    pub hash: String,
}

impl ShardKeyRecord {
    pub fn new(columns: Vec<String>) -> Self {
        Self {
            columns,
            hash: hash_name().to_string(),
        }
    }
}

/// Durable non-sharded table class stored at `meta:shardclass:{table}` (Design B).
/// Absent defaults to `Reference` for ordinary user tables on a sharded node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoredShardClass {
    Reference,
    Local,
}

/// Durable content-version tracking for a reference table (`meta:shardrefver:{table}`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceVersionRecord {
    pub content_version: u64,
    pub last_write_position: u64,
}

/// Resolved in-memory shard-key metadata for a table or leaf partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardKeyInfo {
    /// Root table where `SHARD KEY` is declared (`table` itself unless partitioned child).
    pub root: String,
    /// Declared shard-key column names in key order.
    pub columns: Vec<String>,
    /// Column indices in THIS table's `Schema` (handles partitions with reordered columns).
    pub key_indices: Vec<usize>,
    /// Declared `DataType` of each shard-key column.
    pub key_types: Vec<DataType>,
    /// Canonical hash function name (`"partition_hash_v1"`).
    pub hash: String,
}

/// Effective table sharding class (Design B).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableShardClass {
    Sharded(Arc<ShardKeyInfo>),
    Reference,
    Local,
}

impl TableShardClass {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Sharded(_) => "sharded",
            Self::Reference => "reference",
            Self::Local => "local",
        }
    }
}

pub fn shard_key_record_key(table: &str) -> Vec<u8> {
    format!("meta:shardkey:{table}").into_bytes()
}

pub fn shard_class_record_key(table: &str) -> Vec<u8> {
    format!("meta:shardclass:{table}").into_bytes()
}

pub fn shard_refver_record_key(table: &str) -> Vec<u8> {
    format!("meta:shardrefver:{table}").into_bytes()
}

/// All per-table sidecar keys owned by `shard_catalog` (for `DROP TABLE` and `RENAME TABLE`).
pub fn record_keys_of(table: &str) -> [Vec<u8>; 3] {
    [
        shard_key_record_key(table),
        shard_class_record_key(table),
        shard_refver_record_key(table),
    ]
}

fn encode<T: Serialize>(value: &T, what: &str) -> Result<Vec<u8>> {
    let mut out = vec![RECORD_VERSION];
    let body = bincode::serialize(value).map_err(|e| Error::storage(format!("shard {what} record serialize: {e}")))?;
    out.extend_from_slice(&body);
    Ok(out)
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8], what: &str, table: &str) -> Result<T> {
    match bytes.split_first() {
        Some((&RECORD_VERSION, body)) => bincode::deserialize(body)
            .map_err(|e| Error::storage(format!("shard {what} record of \"{table}\" decode failed: {e}"))),
        Some((v, _)) => Err(Error::storage(format!(
            "shard {what} record of \"{table}\" has unsupported version {v}"
        ))),
        None => Err(Error::storage(format!("shard {what} record of \"{table}\" is empty"))),
    }
}

#[derive(Default)]
struct EngineShardCatalogCache {
    generation: u64,
    keys: HashMap<String, Option<Arc<ShardKeyInfo>>>,
    classes: HashMap<String, TableShardClass>,
}

fn caches() -> &'static RwLock<HashMap<u64, EngineShardCatalogCache>> {
    static CACHES: OnceLock<RwLock<HashMap<u64, EngineShardCatalogCache>>> = OnceLock::new();
    CACHES.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Evict cached shard-catalog entries for `engine`.
pub fn forget(engine: &StorageEngine) {
    caches().write().remove(&engine.instance_id());
}

fn publish_on_commit(ddl: &mut DdlBatch<'_>) {
    ddl.on_commit_engine(|engine| {
        engine.bump_schema_generation();
        forget(engine);
    });
}

/// Read raw `ShardKeyRecord` for `table` (does not chase partition parents).
pub fn key_record(engine: &StorageEngine, table: &str) -> Result<Option<ShardKeyRecord>> {
    match engine.get(&shard_key_record_key(table))? {
        Some(bytes) => decode(&bytes, "key", table).map(Some),
        None => Ok(None),
    }
}

/// Read raw `StoredShardClass` for `table` (does not chase partition parents).
pub fn class_record(engine: &StorageEngine, table: &str) -> Result<Option<StoredShardClass>> {
    match engine.get(&shard_class_record_key(table))? {
        Some(bytes) => decode(&bytes, "class", table).map(Some),
        None => Ok(None),
    }
}

/// Read `ReferenceVersionRecord` for `table` (defaults to version 0).
pub fn reference_version(engine: &StorageEngine, table: &str) -> Result<ReferenceVersionRecord> {
    reference_version_from_db(engine.db().as_ref(), table)
}

/// Read `ReferenceVersionRecord` directly from raw RocksDB (defaults to version 0).
pub fn reference_version_from_db(db: &rocksdb::DB, table: &str) -> Result<ReferenceVersionRecord> {
    match db
        .get(&shard_refver_record_key(table))
        .map_err(|e| Error::storage(format!("shard refver read failed: {e}")))?
    {
        Some(bytes) => decode(&bytes, "refver", table),
        None => Ok(ReferenceVersionRecord::default()),
    }
}

/// Encode `(key, value)` for `meta:shardrefver:{table}` so a commit batch can stage it atomically.
pub fn encode_reference_version_kv(table: &str, rec: &ReferenceVersionRecord) -> Result<(Vec<u8>, Vec<u8>)> {
    Ok((shard_refver_record_key(table), encode(rec, "refver")?))
}

/// Increment `content_version` of reference table `table` after a broadcast write.
pub fn bump_reference_version(engine: &StorageEngine, table: &str) -> Result<ReferenceVersionRecord> {
    let prev = reference_version(engine, table)?;
    let next = ReferenceVersionRecord {
        content_version: prev.content_version.saturating_add(1),
        last_write_position: crate::standby_posture::current_sequence(Some(engine)).saturating_add(1),
    };
    let encoded = encode(&next, "refver")?;
    let mut batch = WriteBatch::default();
    batch.put(shard_refver_record_key(table), &encoded);
    let opts = WriteOptions::default();
    engine.write_gate().write(engine.db().as_ref(), batch, Some(&opts))?;
    Ok(next)
}

/// Resolve ultimate partitioned root of `table` (or `table` itself if not a partition).
pub fn root_table_of(engine: &StorageEngine, table: &str) -> Result<String> {
    let mut current = table.to_string();
    for _ in 0..16 {
        match partition_catalog::parent_of(engine, &current)? {
            Some(parent) => current = parent,
            None => break,
        }
    }
    Ok(current)
}

/// Stage a `ShardKeyRecord` into `ddl` (clearing any explicit `StoredShardClass`).
pub fn stage_key_record(table: &str, record: &ShardKeyRecord, ddl: &mut DdlBatch<'_>) -> Result<()> {
    ddl.put(shard_key_record_key(table), &encode(record, "key")?)?;
    ddl.delete(shard_class_record_key(table));
    publish_on_commit(ddl);
    Ok(())
}

/// Stage deletion of a `ShardKeyRecord` into `ddl`.
pub fn stage_drop_key_record(table: &str, ddl: &mut DdlBatch<'_>) {
    ddl.delete(shard_key_record_key(table));
    publish_on_commit(ddl);
}

/// Stage a `StoredShardClass` (`Reference` or `Local`) into `ddl`.
pub fn stage_class_record(table: &str, class: StoredShardClass, ddl: &mut DdlBatch<'_>) -> Result<()> {
    ddl.delete(shard_key_record_key(table));
    match class {
        StoredShardClass::Reference => {
            ddl.delete(shard_class_record_key(table));
        }
        StoredShardClass::Local => {
            ddl.put(shard_class_record_key(table), &encode(&class, "class")?)?;
        }
    }
    publish_on_commit(ddl);
    Ok(())
}

/// Resolved `ShardKeyInfo` for `table` (inheriting from partitioned root if `table` is a partition).
pub fn shard_key_info(engine: &StorageEngine, table: &str) -> Result<Option<Arc<ShardKeyInfo>>> {
    if is_internal_relation(table).is_some() || crate::sql::temp_tables::is_temp_key(table) {
        return Ok(None);
    }
    let generation = engine.schema_generation();
    {
        let guard = caches().read();
        if let Some(cache) = guard.get(&engine.instance_id()) {
            if cache.generation == generation {
                if let Some(hit) = cache.keys.get(table) {
                    return Ok(hit.clone());
                }
            }
        }
    }
    let loaded = load_shard_key_info(engine, table)?.map(Arc::new);
    if engine.schema_generation() == generation {
        let mut guard = caches().write();
        let id = engine.instance_id();
        if guard.len() >= MAX_CACHED_ENGINES && !guard.contains_key(&id) {
            guard.clear();
        }
        let cache = guard.entry(id).or_default();
        if cache.generation != generation {
            cache.generation = generation;
            cache.keys.clear();
            cache.classes.clear();
        }
        cache.keys.insert(table.to_string(), loaded.clone());
    }
    Ok(loaded)
}

fn load_shard_key_info(engine: &StorageEngine, table: &str) -> Result<Option<ShardKeyInfo>> {
    let root = root_table_of(engine, table)?;
    let Some(record) = key_record(engine, &root)? else {
        return Ok(None);
    };
    let schema = engine.catalog().get_table_schema(table)?;
    let mut key_indices = Vec::with_capacity(record.columns.len());
    let mut key_types = Vec::with_capacity(record.columns.len());
    for col_name in &record.columns {
        let (idx, col) = schema
            .columns
            .iter()
            .enumerate()
            .find(|(_, c)| c.name.eq_ignore_ascii_case(col_name))
            .ok_or_else(|| {
                Error::storage(format!(
                    "shard key column \"{col_name}\" of \"{root}\" is missing from table \"{table}\""
                ))
            })?;
        key_indices.push(idx);
        key_types.push(col.data_type.clone());
    }
    Ok(Some(ShardKeyInfo {
        root,
        columns: record.columns,
        key_indices,
        key_types,
        hash: record.hash,
    }))
}

/// Resolve the effective `TableShardClass` (`Sharded`, `Reference`, or `Local`) of `table`.
pub fn table_shard_class(engine: &StorageEngine, table: &str) -> Result<TableShardClass> {
    if is_internal_relation(table).is_some() || crate::sql::temp_tables::is_temp_key(table) {
        return Ok(TableShardClass::Local);
    }
    let generation = engine.schema_generation();
    {
        let guard = caches().read();
        if let Some(cache) = guard.get(&engine.instance_id()) {
            if cache.generation == generation {
                if let Some(hit) = cache.classes.get(table) {
                    return Ok(hit.clone());
                }
            }
        }
    }
    let resolved = if let Some(info) = shard_key_info(engine, table)? {
        TableShardClass::Sharded(info)
    } else {
        let root = root_table_of(engine, table)?;
        match class_record(engine, &root)? {
            Some(StoredShardClass::Local) => TableShardClass::Local,
            _ => TableShardClass::Reference,
        }
    };
    if engine.schema_generation() == generation {
        let mut guard = caches().write();
        let id = engine.instance_id();
        if guard.len() >= MAX_CACHED_ENGINES && !guard.contains_key(&id) {
            guard.clear();
        }
        let cache = guard.entry(id).or_default();
        if cache.generation != generation {
            cache.generation = generation;
            cache.keys.clear();
            cache.classes.clear();
        }
        cache.classes.insert(table.to_string(), resolved.clone());
    }
    Ok(resolved)
}

/// True when any user table in `engine` has a `SHARD KEY` and currently holds at least one row.
pub fn any_sharded_table_has_rows(engine: &StorageEngine) -> Result<bool> {
    for table in engine.catalog().list_tables()? {
        if is_internal_relation(&table).is_some() || crate::sql::temp_tables::is_temp_key(&table) {
            continue;
        }
        if shard_key_info(engine, &table)?.is_some() {
            let prefix = format!("data:{table}:").into_bytes();
            let db_ref = engine.db();
            let mut iter = db_ref.prefix_iterator(&prefix);
            if let Some(Ok((k, _))) = iter.next() {
                if k.starts_with(&prefix) {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}
