//! The durable partition catalog and its per-engine cache.
//!
//! Four record families, all in the catalog keyspace and all staged into the
//! DDL batch of the statement that changes them, so a partitioned table and
//! its partitions appear, change and disappear in one write group:
//!
//! ```text
//! meta:partkey:<parent>    -> [version][bincode PartitionKeyRecord]   strategy, key columns
//! meta:partbound:<child>   -> [version][bincode String]               the bound, as SQL text
//! meta:partchild:<parent>  -> bincode Vec<String>                     the partitions of a parent
//! meta:partparent:<child>  -> bincode String                          the parent of a partition
//! ```
//!
//! The last two exist since the schema-only releases; a parent with a child
//! list and no `partkey` record is such an older table (see
//! [`schema_only_parents`]). The bound is stored as text and typed against the
//! parent's key columns when it is read, so the record does not depend on how
//! values are encoded in memory.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use super::{DdlBatch, StorageEngine};
use crate::sql::partition::{parse_bound, PartitionBound, PartitionKey};
use crate::{DataType, Error, Result};

const RECORD_VERSION: u8 = 1;

/// The durable description of a partitioned table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionKeyRecord {
    /// Strategy and key columns.
    pub key: PartitionKey,
    /// The table holds rows of its own that were stored before it was
    /// partitioned and have not been moved into partitions yet.
    pub unrouted_rows: bool,
}

/// One partition of a partitioned table.
#[derive(Debug, Clone, PartialEq)]
pub struct Partition {
    /// Catalog key of the partition's table.
    pub name: String,
    /// Its typed bound.
    pub bound: PartitionBound,
}

/// A partitioned table as statements see it.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionedTable {
    /// Catalog key of the table.
    pub name: String,
    /// Strategy and key columns.
    pub key: PartitionKey,
    /// Data type of each key column.
    pub key_types: Vec<DataType>,
    /// Position of each key column in the table's schema.
    pub key_indices: Vec<usize>,
    /// The table still holds rows of its own (see [`PartitionKeyRecord`]).
    pub unrouted_rows: bool,
    /// Its partitions, in the order they were added.
    pub partitions: Vec<Partition>,
}

impl PartitionedTable {
    /// The partition named `name`.
    pub fn partition(&self, name: &str) -> Option<&Partition> {
        self.partitions.iter().find(|p| p.name == name)
    }
}

fn key_record_key(parent: &str) -> Vec<u8> {
    format!("meta:partkey:{parent}").into_bytes()
}

fn bound_record_key(child: &str) -> Vec<u8> {
    format!("meta:partbound:{child}").into_bytes()
}

fn children_key(parent: &str) -> Vec<u8> {
    format!("meta:partchild:{parent}").into_bytes()
}

fn parent_key(child: &str) -> Vec<u8> {
    format!("meta:partparent:{child}").into_bytes()
}

fn encode<T: Serialize>(value: &T, what: &str) -> Result<Vec<u8>> {
    let mut out = vec![RECORD_VERSION];
    out.extend(bincode::serialize(value).map_err(|e| Error::storage(format!("partition {what} record: {e}")))?);
    Ok(out)
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8], what: &str, table: &str) -> Result<T> {
    match bytes.split_first() {
        Some((&RECORD_VERSION, body)) => bincode::deserialize(body)
            .map_err(|e| Error::storage(format!("partition {what} record of \"{table}\" does not decode: {e}"))),
        Some((version, _)) => Err(Error::storage(format!(
            "partition {what} record of \"{table}\" has version {version}, which this build does not read"
        ))),
        None => Err(Error::storage(format!(
            "partition {what} record of \"{table}\" is empty"
        ))),
    }
}

#[derive(Default)]
struct EngineCache {
    generation: u64,
    tables: HashMap<String, Option<Arc<PartitionedTable>>>,
    parents: HashMap<String, Option<String>>,
}

/// The number of engines whose partition catalogs are cached at once.
const MAX_CACHED_ENGINES: usize = 64;

fn caches() -> &'static RwLock<HashMap<u64, EngineCache>> {
    static CACHES: OnceLock<RwLock<HashMap<u64, EngineCache>>> = OnceLock::new();
    CACHES.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Forget what is cached for `engine` (its catalog changed in a way the schema
/// generation does not show, or the engine is going away).
pub fn forget(engine: &StorageEngine) {
    caches().write().remove(&engine.instance_id());
}

/// `None`: nothing cached; `Some(None)`: cached as "not one".
#[allow(clippy::option_option)]
fn cached<T: Clone>(
    engine: &StorageEngine,
    name: &str,
    pick: impl Fn(&EngineCache) -> &HashMap<String, Option<T>>,
) -> Option<Option<T>> {
    let guard = caches().read();
    let cache = guard.get(&engine.instance_id())?;
    if cache.generation != engine.schema_generation() {
        return None;
    }
    pick(cache).get(name).cloned()
}

fn store<T>(
    engine: &StorageEngine,
    generation: u64,
    name: &str,
    value: Option<T>,
    pick: impl Fn(&mut EngineCache) -> &mut HashMap<String, Option<T>>,
) {
    // A read that began before a schema change is not kept.
    if engine.schema_generation() != generation {
        return;
    }
    let mut guard = caches().write();
    // An entry is kept per open engine and nothing removes it when an engine
    // closes. A process that opens many databases one after another (tests,
    // a library host) would keep them all: past a bound, start again. This is
    // a cache, so dropping the entries of live engines only costs reloads.
    let id = engine.instance_id();
    if guard.len() >= MAX_CACHED_ENGINES && !guard.contains_key(&id) {
        guard.clear();
    }
    let cache = guard.entry(id).or_default();
    if cache.generation != generation {
        cache.generation = generation;
        cache.tables.clear();
        cache.parents.clear();
    }
    pick(cache).insert(name.to_string(), value);
}

/// The partitioned table stored under `name`, or `None` when `name` is not a
/// partitioned table.
pub fn partitioned_table(engine: &StorageEngine, name: &str) -> Result<Option<Arc<PartitionedTable>>> {
    if let Some(hit) = cached(engine, name, |c| &c.tables) {
        return Ok(hit);
    }
    let generation = engine.schema_generation();
    let loaded = load_partitioned_table(engine, name)?.map(Arc::new);
    store(engine, generation, name, loaded.clone(), |c| &mut c.tables);
    Ok(loaded)
}

/// The partitioned table `child` is a partition of (with a bound), or `None`.
pub fn parent_of(engine: &StorageEngine, child: &str) -> Result<Option<String>> {
    if let Some(hit) = cached(engine, child, |c| &c.parents) {
        return Ok(hit);
    }
    let generation = engine.schema_generation();
    let loaded = load_parent(engine, child)?;
    store(engine, generation, child, loaded.clone(), |c| &mut c.parents);
    Ok(loaded)
}

fn load_parent(engine: &StorageEngine, child: &str) -> Result<Option<String>> {
    if engine.get(&bound_record_key(child))?.is_none() {
        return Ok(None);
    }
    match engine.get(&parent_key(child))? {
        Some(bytes) => bincode::deserialize::<String>(&bytes)
            .map(Some)
            .map_err(|e| Error::storage(format!("partition-parent record of \"{child}\" does not decode: {e}"))),
        None => Ok(None),
    }
}

/// The key record of `name`, read from the store.
pub fn key_record(engine: &StorageEngine, name: &str) -> Result<Option<PartitionKeyRecord>> {
    match engine.get(&key_record_key(name))? {
        Some(bytes) => decode(&bytes, "key", name).map(Some),
        None => Ok(None),
    }
}

/// The bound text of partition `child`, read from the store.
pub fn bound_text(engine: &StorageEngine, child: &str) -> Result<Option<String>> {
    match engine.get(&bound_record_key(child))? {
        Some(bytes) => decode(&bytes, "bound", child).map(Some),
        None => Ok(None),
    }
}

fn child_list(engine: &StorageEngine, parent: &str) -> Result<Vec<String>> {
    match engine.get(&children_key(parent))? {
        Some(bytes) => bincode::deserialize(&bytes)
            .map_err(|e| Error::storage(format!("partition-child record of \"{parent}\" does not decode: {e}"))),
        None => Ok(Vec::new()),
    }
}

fn load_partitioned_table(engine: &StorageEngine, name: &str) -> Result<Option<PartitionedTable>> {
    let Some(record) = key_record(engine, name)? else {
        return Ok(None);
    };
    let schema = engine.catalog().get_table_schema(name)?;
    let mut key_types = Vec::with_capacity(record.key.columns.len());
    let mut key_indices = Vec::with_capacity(record.key.columns.len());
    for column in &record.key.columns {
        let (index, col) = schema
            .columns
            .iter()
            .enumerate()
            .find(|(_, c)| c.name.eq_ignore_ascii_case(column))
            .ok_or_else(|| {
                Error::storage(format!(
                    "partition key column \"{column}\" of \"{name}\" is not a column of the table"
                ))
            })?;
        key_types.push(col.data_type.clone());
        key_indices.push(index);
    }
    let mut partitions = Vec::new();
    for child in child_list(engine, name)? {
        // A child linked by an older release has no bound: it is not a partition
        // of this table for routing or reads.
        let Some(text) = bound_text(engine, &child)? else {
            continue;
        };
        let bound = parse_bound(&text, &record.key, &key_types)?;
        partitions.push(Partition { name: child, bound });
    }
    Ok(Some(PartitionedTable {
        name: name.to_string(),
        key: record.key,
        key_types,
        key_indices,
        unrouted_rows: record.unrouted_rows,
        partitions,
    }))
}

/// Stage the key record of a partitioned table.
pub fn stage_key_record(parent: &str, record: &PartitionKeyRecord, ddl: &mut DdlBatch<'_>) -> Result<()> {
    ddl.put(key_record_key(parent), &encode(record, "key")?)?;
    publish_on_commit(ddl);
    Ok(())
}

/// Stage `child` as a partition of `parent` with the bound `bound_sql`
/// (canonical SQL text): the bound record and both link records.
pub fn stage_partition(parent: &str, child: &str, bound_sql: &str, ddl: &mut DdlBatch<'_>) -> Result<()> {
    let engine = ddl.engine();
    let mut children = child_list(engine, parent)?;
    if !children.iter().any(|c| c == child) {
        children.push(child.to_string());
    }
    let list = bincode::serialize(&children).map_err(|e| Error::storage(format!("partition-child record: {e}")))?;
    ddl.put(children_key(parent), &list)?;
    let link = bincode::serialize(parent).map_err(|e| Error::storage(format!("partition-parent record: {e}")))?;
    ddl.put(parent_key(child), &link)?;
    ddl.put(bound_record_key(child), &encode(&bound_sql.to_string(), "bound")?)?;
    publish_on_commit(ddl);
    Ok(())
}

/// Stage the removal of `child` from `parent`'s partitions: the table stays.
/// `Ok(false)` when it is not linked to `parent`.
pub fn stage_detach(parent: &str, child: &str, ddl: &mut DdlBatch<'_>) -> Result<bool> {
    let engine = ddl.engine();
    let mut children = child_list(engine, parent)?;
    let before = children.len();
    children.retain(|c| c != child);
    if children.len() == before {
        return Ok(false);
    }
    if children.is_empty() {
        ddl.delete(children_key(parent));
    } else {
        let list = bincode::serialize(&children).map_err(|e| Error::storage(format!("partition-child record: {e}")))?;
        ddl.put(children_key(parent), &list)?;
    }
    ddl.delete(parent_key(child));
    ddl.delete(bound_record_key(child));
    publish_on_commit(ddl);
    Ok(true)
}

/// The key and bound records of `table`, for a drop: both go with the table.
pub fn record_keys_of(table: &str) -> [Vec<u8>; 2] {
    [key_record_key(table), bound_record_key(table)]
}

fn publish_on_commit(ddl: &mut DdlBatch<'_>) {
    let engine = ddl.engine();
    ddl.on_commit(move || {
        engine.bump_schema_generation();
        forget(engine);
    });
}

/// Every partitioned table of the database (main's catalog).
pub fn partitioned_tables(engine: &StorageEngine) -> Result<Vec<Arc<PartitionedTable>>> {
    let mut out = Vec::new();
    for name in engine.catalog().list_tables()? {
        if let Some(table) = partitioned_table(engine, &name)? {
            out.push(table);
        }
    }
    Ok(out)
}

/// Tables that an older, schema-only release linked partitions to: they have
/// a child list and no key record. They are ordinary tables holding their own
/// rows until `ALTER TABLE … PARTITION BY` declares their key.
pub fn schema_only_parents(engine: &StorageEngine) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for name in engine.catalog().list_tables()? {
        if engine.get(&children_key(&name))?.is_some() && engine.get(&key_record_key(&name))?.is_none() {
            out.push(name);
        }
    }
    Ok(out)
}

/// Partitioned tables that still hold rows of their own.
pub fn tables_with_unrouted_rows(engine: &StorageEngine) -> Result<Vec<String>> {
    Ok(partitioned_tables(engine)?
        .into_iter()
        .filter(|t| t.unrouted_rows)
        .map(|t| t.name.clone())
        .collect())
}

/// The partitions of `name` at every level that hold rows (a partition that
/// is itself partitioned is replaced by its own leaves), in order.
pub fn leaves(engine: &StorageEngine, name: &str) -> Result<Vec<String>> {
    let mut out = Vec::new();
    collect_leaves(engine, name, 0, &mut out)?;
    Ok(out)
}

fn collect_leaves(engine: &StorageEngine, name: &str, depth: usize, out: &mut Vec<String>) -> Result<()> {
    if depth > 64 {
        return Err(Error::internal("partition hierarchy is deeper than 64 levels"));
    }
    match partitioned_table(engine, name)? {
        Some(table) => {
            if table.unrouted_rows && depth > 0 {
                out.push(table.name.clone());
            }
            for partition in &table.partitions {
                collect_leaves(engine, &partition.name, depth + 1, out)?;
            }
        }
        None => out.push(name.to_string()),
    }
    Ok(())
}

/// The key columns of every partitioned table above `child` (its parent, the
/// parent's parent, …) plus those of `parent_key`, deduplicated: what the bound
/// constraint of a partition of `parent` has to see.
pub fn ancestor_key_columns(engine: &StorageEngine, parent: &str, parent_key: &PartitionKey) -> Result<Vec<String>> {
    let mut columns: Vec<String> = parent_key.columns.clone();
    let mut current = parent.to_string();
    for _ in 0..64 {
        let Some(above) = parent_of(engine, &current)? else {
            break;
        };
        if let Some(table) = partitioned_table(engine, &above)? {
            for column in &table.key.columns {
                if !columns.iter().any(|c| c.eq_ignore_ascii_case(column)) {
                    columns.push(column.clone());
                }
            }
        }
        current = above;
    }
    Ok(columns)
}
