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

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

thread_local! {
    static CURRENT_READ_SNAPSHOT_TS: Cell<Option<u64>> = const { Cell::new(None) };
}

/// Scoped reader snapshot timestamp consulted when deciding whether a
/// `detach_pending` partition is still visible to a parent table scan.
pub struct ReadSnapshotScope {
    prev: Option<u64>,
}

impl ReadSnapshotScope {
    /// Enter a reader snapshot scope, restoring the prior timestamp on drop.
    pub fn enter(snapshot_ts: Option<u64>) -> Self {
        let prev = CURRENT_READ_SNAPSHOT_TS.with(|c| c.replace(snapshot_ts));
        Self { prev }
    }
}

impl Drop for ReadSnapshotScope {
    fn drop(&mut self) {
        CURRENT_READ_SNAPSHOT_TS.with(|c| c.set(self.prev));
    }
}

/// Active reader snapshot timestamp for the current thread, if any.
#[inline]
pub fn current_read_snapshot_ts() -> Option<u64> {
    CURRENT_READ_SNAPSHOT_TS.with(Cell::get)
}

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use super::{DdlBatch, StorageEngine};
use crate::sql::collation::CollationSpec;
use crate::sql::logical_plan::LogicalExpr;
use crate::sql::partition::{parse_bound, route_with, PartitionBound, PartitionHashMode, PartitionKey, PartitionStrategy};
use crate::{DataType, Error, Result};

const RECORD_VERSION_V1: u8 = 1;
const RECORD_VERSION_V2: u8 = 2;

/// Legacy V1 on-disk partition key (preserved for backward decoding).
#[derive(Debug, Clone, Deserialize)]
struct PartitionKeyV1 {
    strategy: PartitionStrategy,
    columns: Vec<String>,
}

/// Legacy V1 on-disk key record (decodes as `HeliosV1`, plain columns).
#[derive(Debug, Clone, Deserialize)]
struct PartitionKeyRecordV1 {
    key: PartitionKeyV1,
    unrouted_rows: bool,
}

/// The durable description of a partitioned table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionKeyRecord {
    /// Strategy, plain/expression elements, collations, and opclasses.
    pub key: PartitionKey,
    /// The table holds rows of its own that were stored before it was
    /// partitioned and have not been moved into partitions yet.
    pub unrouted_rows: bool,
    /// Hash algorithm for `HASH` partitions (V1 records always decode as `HeliosV1`).
    #[serde(default)]
    pub hash_mode: PartitionHashMode,
}

/// One partition of a partitioned table.
#[derive(Debug, Clone, PartialEq)]
pub struct Partition {
    /// Catalog key of the partition's table.
    pub name: String,
    /// Its typed bound.
    pub bound: PartitionBound,
    /// True during Phase 1/1b of `DETACH PARTITION … CONCURRENTLY` before `FINALIZE`.
    pub detach_pending: bool,
    /// Snapshot commit timestamp at which Phase 1a marked this partition pending detach.
    pub detach_commit_ts: Option<u64>,
}

/// A partitioned table as statements see it.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionedTable {
    /// Catalog key of the table.
    pub name: String,
    /// Strategy and key elements.
    pub key: PartitionKey,
    /// Hash algorithm persisted with this table (`HeliosV1` or `Postgres`).
    pub hash_mode: PartitionHashMode,
    /// True when every key element is a plain column (bypasses `Evaluator`).
    pub is_all_plain_cols: bool,
    /// Decoded `LogicalExpr` per element (`None` for plain columns).
    pub key_exprs: Vec<Option<LogicalExpr>>,
    /// Resolved collation spec per element (`None` = default byte-order).
    pub key_collations: Vec<Option<CollationSpec>>,
    /// Data type of each key element.
    pub key_types: Vec<DataType>,
    /// Position of each plain key column in the table's schema (`None` for expression slots).
    pub key_indices: Vec<Option<usize>>,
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

    /// Route a write key to an active (non-`detach_pending`) partition.
    /// If the matching partition is `detach_pending`, returns `None` so writes
    /// fail with 23514 instead of entering the pending partition or `DEFAULT`.
    pub fn route_active_write(&self, key: &[crate::sql::partition::KeyDatum]) -> Option<usize> {
        let idx = route_with(
            self.partitions.iter().map(|p| &p.bound),
            key,
            &self.key_types,
            self.hash_mode,
            &self.key_collations,
        )?;
        if self.partitions.get(idx).is_some_and(|p| p.detach_pending) {
            return None;
        }
        Some(idx)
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

fn index_parent_key(child_index: &str) -> Vec<u8> {
    format!("meta:partidx:{child_index}").into_bytes()
}

fn trigger_parent_key(child_table: &str, trigger_name: &str) -> Vec<u8> {
    format!("meta:parttrig:{child_table}:{trigger_name}").into_bytes()
}

fn fk_parent_key(child_table: &str, fk_name: &str) -> Vec<u8> {
    format!("meta:partfk:{child_table}:{fk_name}").into_bytes()
}

fn detach_pending_key(child: &str) -> Vec<u8> {
    format!("meta:partdetach:{child}").into_bytes()
}

fn encode<T: Serialize>(value: &T, what: &str) -> Result<Vec<u8>> {
    let mut out = vec![RECORD_VERSION_V1];
    out.extend(bincode::serialize(value).map_err(|e| Error::storage(format!("partition {what} record: {e}")))?);
    Ok(out)
}

fn encode_key_record(record: &PartitionKeyRecord) -> Result<Vec<u8>> {
    let mut out = vec![RECORD_VERSION_V2];
    out.extend(bincode::serialize(record).map_err(|e| Error::storage(format!("partition key record: {e}")))?);
    Ok(out)
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8], what: &str, table: &str) -> Result<T> {
    match bytes.split_first() {
        Some((&RECORD_VERSION_V1, body)) => bincode::deserialize(body)
            .map_err(|e| Error::storage(format!("partition {what} record of \"{table}\" does not decode: {e}"))),
        Some((version, _)) => Err(Error::storage(format!(
            "partition {what} record of \"{table}\" has version {version}, which this build does not read"
        ))),
        None => Err(Error::storage(format!(
            "partition {what} record of \"{table}\" is empty"
        ))),
    }
}

fn decode_key_record(bytes: &[u8], table: &str) -> Result<PartitionKeyRecord> {
    match bytes.split_first() {
        Some((&RECORD_VERSION_V1, body)) => {
            let v1: PartitionKeyRecordV1 = bincode::deserialize(body)
                .map_err(|e| Error::storage(format!("partition key v1 record of \"{table}\" does not decode: {e}")))?;
            Ok(PartitionKeyRecord {
                key: PartitionKey {
                    strategy: v1.key.strategy,
                    columns: v1.key.columns,
                    elems: Vec::new(),
                },
                unrouted_rows: v1.unrouted_rows,
                hash_mode: PartitionHashMode::HeliosV1,
            })
        }
        Some((&RECORD_VERSION_V2, body)) => bincode::deserialize(body)
            .map_err(|e| Error::storage(format!("partition key v2 record of \"{table}\" does not decode: {e}"))),
        Some((version, _)) => Err(Error::storage(format!(
            "partition key record of \"{table}\" has version {version}, which this build does not read"
        ))),
        None => Err(Error::storage(format!(
            "partition key record of \"{table}\" is empty"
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
    if crate::storage::ddl_journal::current().is_some() {
        return None;
    }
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
    if crate::storage::ddl_journal::current().is_some() {
        return;
    }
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
    if !engine.has_partitions() && crate::storage::ddl_journal::current().is_none() {
        return Ok(None);
    }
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
    if !engine.has_partitions() && crate::storage::ddl_journal::current().is_none() {
        return Ok(None);
    }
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
    if !engine.has_partitions() && crate::storage::ddl_journal::current().is_none() {
        return Ok(None);
    }
    match engine.get(&key_record_key(name))? {
        Some(bytes) => decode_key_record(&bytes, name).map(Some),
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
    let elems = record.key.effective_elems();
    let is_all_plain_cols = record.key.is_all_plain_cols();
    let mut key_types = Vec::with_capacity(elems.len());
    let mut key_indices = Vec::with_capacity(elems.len());
    let mut key_exprs = Vec::with_capacity(elems.len());
    let mut key_collations = Vec::with_capacity(elems.len());
    for elem in &elems {
        let coll = if elem.is_pattern_binary_opclass() {
            Some(CollationSpec::default())
        } else if let Some(coll_name) = &elem.collation {
            Some(crate::sql::collation::resolve_collation_spec(coll_name)?)
        } else {
            None
        };
        key_collations.push(coll);
        if let Some(column) = &elem.column {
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
            key_indices.push(Some(index));
            key_exprs.push(None);
        } else {
            let json = elem.expr_json.as_deref().ok_or_else(|| {
                Error::storage(format!(
                    "partition key expression of \"{name}\" is missing serialized AST"
                ))
            })?;
            let expr: LogicalExpr = serde_json::from_str(json).map_err(|e| {
                Error::storage(format!(
                    "partition key expression of \"{name}\" does not decode: {e}"
                ))
            })?;
            use crate::sql::type_inference::TypeInference;
            let ty = expr.infer_type(&schema)?;
            key_types.push(ty);
            key_indices.push(None);
            key_exprs.push(Some(expr));
        }
    }
    let mut partitions = Vec::new();
    for child in child_list(engine, name)? {
        let Some(text) = bound_text(engine, &child)? else {
            continue;
        };
        let bound = parse_bound(&text, &record.key, &key_types)?;
        let detach_commit_ts = detach_pending_ts(engine, &child)?;
        partitions.push(Partition {
            name: child,
            bound,
            detach_pending: detach_commit_ts.is_some(),
            detach_commit_ts,
        });
    }
    Ok(Some(PartitionedTable {
        name: name.to_string(),
        key: record.key,
        hash_mode: record.hash_mode,
        is_all_plain_cols,
        key_exprs,
        key_collations,
        key_types,
        key_indices,
        unrouted_rows: record.unrouted_rows,
        partitions,
    }))
}

/// Stage the key record of a partitioned table.
pub fn stage_key_record(parent: &str, record: &PartitionKeyRecord, ddl: &mut DdlBatch<'_>) -> Result<()> {
    ddl.put(key_record_key(parent), &encode_key_record(record)?)?;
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

/// Stage the link from a partition's index to the parent table's index.
/// Stored out-of-band so `PersistedIndexDefinition` stays wire-compatible.
pub fn stage_index_parent(child_index: &str, parent_index: &str, ddl: &mut DdlBatch<'_>) -> Result<()> {
    let bytes =
        bincode::serialize(parent_index).map_err(|e| Error::storage(format!("partition-index parent record: {e}")))?;
    ddl.put(index_parent_key(child_index), &bytes)?;
    publish_on_commit(ddl);
    Ok(())
}

/// Stage deleting a partition-index parent link.
pub fn stage_index_parent_delete(child_index: &str, ddl: &mut DdlBatch<'_>) {
    ddl.delete(index_parent_key(child_index));
    publish_on_commit(ddl);
}

/// Parent index name of `child_index`, if it was inherited from a partitioned table index.
pub fn index_parent(engine: &StorageEngine, child_index: &str) -> Result<Option<String>> {
    match engine.get(&index_parent_key(child_index))? {
        Some(bytes) => bincode::deserialize::<String>(&bytes)
            .map(Some)
            .map_err(|e| Error::storage(format!("partition-index parent record of \"{child_index}\" does not decode: {e}"))),
        None => Ok(None),
    }
}

/// All `(child_index_name, parent_index_name)` links persisted in `engine` (overlaying active DDL journal).
pub fn all_index_parents(engine: &StorageEngine) -> Result<Vec<(String, String)>> {
    let mut out = Vec::new();
    for child_index in engine.keys_with_prefix_suffixes("meta:partidx:") {
        if let Some(bytes) = engine.get(&index_parent_key(&child_index))? {
            if let Ok(parent_index) = bincode::deserialize::<String>(&bytes) {
                out.push((child_index, parent_index));
            }
        }
    }
    Ok(out)
}

/// Every child index name linked to `parent_index`.
pub fn child_indexes_of_parent_index(engine: &StorageEngine, parent_index: &str) -> Result<Vec<String>> {
    Ok(all_index_parents(engine)?
        .into_iter()
        .filter_map(|(child, parent)| (parent == parent_index).then_some(child))
        .collect())
}

/// Stage the link from a partition's inherited row trigger to its parent table trigger.
/// Stored out-of-band so `TriggerDefinition` stays bincode-positional.
pub fn stage_trigger_parent(
    child_table: &str,
    trigger_name: &str,
    parent_table: &str,
    parent_trigger_name: &str,
    ddl: &mut DdlBatch<'_>,
) -> Result<()> {
    let bytes = bincode::serialize(&(parent_table, parent_trigger_name))
        .map_err(|e| Error::storage(format!("partition-trigger parent record: {e}")))?;
    ddl.put(trigger_parent_key(child_table, trigger_name), &bytes)?;
    publish_on_commit(ddl);
    Ok(())
}

/// Stage deleting a partition-trigger parent link.
pub fn stage_trigger_parent_delete(child_table: &str, trigger_name: &str, ddl: &mut DdlBatch<'_>) {
    ddl.delete(trigger_parent_key(child_table, trigger_name));
    publish_on_commit(ddl);
}

/// `(parent_table, parent_trigger_name)` for an inherited trigger on `child_table`, if any.
pub fn trigger_parent(
    engine: &StorageEngine,
    child_table: &str,
    trigger_name: &str,
) -> Result<Option<(String, String)>> {
    match engine.get(&trigger_parent_key(child_table, trigger_name))? {
        Some(bytes) => bincode::deserialize::<(String, String)>(&bytes)
            .map(Some)
            .map_err(|e| {
                Error::storage(format!(
                    "partition-trigger parent record of \"{child_table}.{trigger_name}\" does not decode: {e}"
                ))
            }),
        None => Ok(None),
    }
}

/// All `(child_table, trigger_name, parent_table, parent_trigger_name)` links persisted in `engine` (overlaying active DDL journal).
pub fn all_trigger_parents(engine: &StorageEngine) -> Result<Vec<(String, String, String, String)>> {
    let mut out = Vec::new();
    for rest in engine.keys_with_prefix_suffixes("meta:parttrig:") {
        let Some((child_table, trigger_name)) = rest.split_once(':') else {
            continue;
        };
        if let Some(bytes) = engine.get(&trigger_parent_key(child_table, trigger_name))? {
            if let Ok((parent_table, parent_trigger_name)) = bincode::deserialize::<(String, String)>(&bytes) {
                out.push((
                    child_table.to_string(),
                    trigger_name.to_string(),
                    parent_table,
                    parent_trigger_name,
                ));
            }
        }
    }
    Ok(out)
}

/// Every `(child_table, trigger_name)` inherited from `(parent_table, parent_trigger_name)`.
pub fn child_triggers_of(
    engine: &StorageEngine,
    parent_table: &str,
    parent_trigger_name: &str,
) -> Result<Vec<(String, String)>> {
    Ok(all_trigger_parents(engine)?
        .into_iter()
        .filter_map(|(ct, tn, pt, pn)| {
            (pt == parent_table && pn == parent_trigger_name).then_some((ct, tn))
        })
        .collect())
}

/// All `(child_table, trigger_name)` inherited on `child_table` (from any parent table matching `parent_table`).
pub fn triggers_on_child_from_parent(
    engine: &StorageEngine,
    child_table: &str,
    parent_table: &str,
) -> Result<Vec<(String, String)>> {
    Ok(all_trigger_parents(engine)?
        .into_iter()
        .filter_map(|(ct, tn, pt, _pn)| (ct == child_table && pt == parent_table).then_some((ct, tn)))
        .collect())
}

/// Stage the link from a partition's inherited foreign key to its parent table's FK.
/// Stored out-of-band so `ForeignKeyConstraint` stays bincode-compatible.
pub fn stage_fk_parent(
    child_table: &str,
    fk_name: &str,
    parent_table: &str,
    parent_fk_name: &str,
    ddl: &mut DdlBatch<'_>,
) -> Result<()> {
    let bytes = bincode::serialize(&(parent_table, parent_fk_name))
        .map_err(|e| Error::storage(format!("partition-fk parent record: {e}")))?;
    ddl.put(fk_parent_key(child_table, fk_name), &bytes)?;
    publish_on_commit(ddl);
    Ok(())
}

/// Stage deleting a partition-FK parent link (e.g. on `DETACH PARTITION` or parent `DROP CONSTRAINT`).
pub fn stage_fk_parent_delete(child_table: &str, fk_name: &str, ddl: &mut DdlBatch<'_>) {
    ddl.delete(fk_parent_key(child_table, fk_name));
    publish_on_commit(ddl);
}

/// `(parent_table, parent_fk_name)` for an inherited FK on `child_table`, if any.
pub fn fk_parent(engine: &StorageEngine, child_table: &str, fk_name: &str) -> Result<Option<(String, String)>> {
    match engine.get(&fk_parent_key(child_table, fk_name))? {
        Some(bytes) => bincode::deserialize::<(String, String)>(&bytes)
            .map(Some)
            .map_err(|e| {
                Error::storage(format!(
                    "partition-fk parent record of \"{child_table}.{fk_name}\" does not decode: {e}"
                ))
            }),
        None => Ok(None),
    }
}

/// All `(child_fk_name, parent_table, parent_fk_name)` links persisted for `child_table`.
pub fn all_fk_parents_for_table(engine: &StorageEngine, child_table: &str) -> Result<Vec<(String, String, String)>> {
    let prefix = format!("meta:partfk:{child_table}:");
    let mut out = Vec::new();
    for fk_name in engine.keys_with_prefix_suffixes(&prefix) {
        if let Some(bytes) = engine.get(&fk_parent_key(child_table, &fk_name))? {
            if let Ok((parent_table, parent_fk_name)) = bincode::deserialize::<(String, String)>(&bytes) {
                out.push((fk_name, parent_table, parent_fk_name));
            }
        }
    }
    Ok(out)
}

/// Snapshot commit timestamp at which `child` entered `DETACH PARTITION … CONCURRENTLY`, or `None`.
pub fn detach_pending_ts(engine: &StorageEngine, child: &str) -> Result<Option<u64>> {
    match engine.get(&detach_pending_key(child))? {
        Some(bytes) => bincode::deserialize::<u64>(&bytes)
            .map(Some)
            .map_err(|e| Error::storage(format!("partition-detach record of \"{child}\" does not decode: {e}"))),
        None => Ok(None),
    }
}

/// Stage marking `child` as pending concurrent detach at `commit_ts`.
pub fn stage_detach_pending(child: &str, commit_ts: u64, ddl: &mut DdlBatch<'_>) -> Result<()> {
    let bytes = bincode::serialize(&commit_ts)
        .map_err(|e| Error::storage(format!("partition-detach record: {e}")))?;
    ddl.put(detach_pending_key(child), &bytes)?;
    publish_on_commit(ddl);
    Ok(())
}

/// Stage clearing the `detach_pending` marker for `child`.
pub fn stage_detach_pending_clear(child: &str, ddl: &mut DdlBatch<'_>) {
    ddl.delete(detach_pending_key(child));
    publish_on_commit(ddl);
}

fn publish_on_commit(ddl: &mut DdlBatch<'_>) {
    ddl.on_commit_engine(|engine| {
        engine.mark_has_partitions();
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
    collect_leaves(engine, name, 0, None, &mut out)?;
    Ok(out)
}

/// Like [`leaves`], but excludes `detach_pending` partitions unless the reader's
/// `snapshot_ts` is `<= detach_commit_ts` (PG 2-phase `DETACH CONCURRENTLY`).
pub fn leaves_visible(engine: &StorageEngine, name: &str, reader_snapshot_ts: Option<u64>) -> Result<Vec<String>> {
    let mut out = Vec::new();
    collect_leaves(engine, name, 0, Some(reader_snapshot_ts), &mut out)?;
    Ok(out)
}

#[allow(clippy::option_option)]
fn collect_leaves(
    engine: &StorageEngine,
    name: &str,
    depth: usize,
    filter_detach: Option<Option<u64>>,
    out: &mut Vec<String>,
) -> Result<()> {
    if depth > 64 {
        return Err(Error::internal("partition hierarchy is deeper than 64 levels"));
    }
    match partitioned_table(engine, name)? {
        Some(table) => {
            if table.unrouted_rows && depth > 0 {
                out.push(table.name.clone());
            }
            for partition in &table.partitions {
                if let Some(reader_ts) = filter_detach {
                    if partition.detach_pending {
                        let visible = reader_ts
                            .is_some_and(|ts| partition.detach_commit_ts.is_none_or(|cts| ts <= cts));
                        if !visible {
                            continue;
                        }
                    }
                }
                collect_leaves(engine, &partition.name, depth + 1, filter_detach, out)?;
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
    let mut columns: Vec<String> = parent_key.referenced_columns();
    let mut current = parent.to_string();
    for _ in 0..64 {
        let Some(above) = parent_of(engine, &current)? else {
            break;
        };
        if let Some(table) = partitioned_table(engine, &above)? {
            for column in table.key.referenced_columns() {
                if !columns.iter().any(|c| c.eq_ignore_ascii_case(&column)) {
                    columns.push(column);
                }
            }
        }
        current = above;
    }
    Ok(columns)
}
