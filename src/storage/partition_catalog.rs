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

use std::borrow::Cow;
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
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
use rocksdb::WriteBatch;
use serde::{Deserialize, Serialize};

use super::branch_catalog::BranchTableResolution;
use super::{DdlBatch, StorageEngine};
use crate::sql::collation::CollationSpec;
use crate::sql::logical_plan::LogicalExpr;
use crate::sql::partition::{
    parse_bound, route_with, CommunityPartitionSpec, CurveSpec, KeyDatum, PartitionAutoSpec, PartitionBound,
    PartitionHashMode, PartitionKey, PartitionLifecyclePolicy, PartitionStrategy, PartitionTierState,
    ReferencePartitionSpec, VectorPartitionSpec,
};
use crate::sql::partition_transform::KeyTransform;
use crate::storage::partition_community::{self, CommunityHead};
use crate::storage::partition_curve::{CurveKind, CurveLayout, CurveNode, CurveZones};
use crate::storage::partition_vector::VectorCentroidTable;
use crate::{DataType, Error, Result, Value};

const CENTROID_KIND_VECTOR: u8 = 1;
const CENTROID_KIND_CURVE: u8 = 2;

const RECORD_VERSION_V1: u8 = 1;
const RECORD_VERSION_V2: u8 = 2;
const RECORD_VERSION_V3: u8 = 3;
const RECORD_VERSION_V4: u8 = 4;
const RECORD_VERSION_V5: u8 = 5;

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

/// Legacy V2 on-disk key record (decodes with `auto_spec: None`).
#[derive(Debug, Clone, Deserialize)]
struct PartitionKeyRecordV2 {
    key: PartitionKey,
    unrouted_rows: bool,
    hash_mode: PartitionHashMode,
}

/// Legacy V3 on-disk key record (decodes with vector/reference/curve/community specs = `None`).
#[derive(Debug, Clone, Deserialize)]
struct PartitionKeyRecordV3 {
    key: PartitionKey,
    unrouted_rows: bool,
    hash_mode: PartitionHashMode,
    auto_spec: Option<PartitionAutoSpec>,
}

/// Legacy V4 on-disk key record (decodes with curve/community specs = `None`).
#[derive(Debug, Clone, Deserialize)]
struct PartitionKeyRecordV4 {
    key: PartitionKey,
    unrouted_rows: bool,
    hash_mode: PartitionHashMode,
    auto_spec: Option<PartitionAutoSpec>,
    vector_spec: Option<VectorPartitionSpec>,
    vector_subpartition: Option<VectorPartitionSpec>,
    reference_spec: Option<ReferencePartitionSpec>,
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
    /// Automatic partition materialization rule (`AUTO LIST` / `INTERVAL`).
    #[serde(default)]
    pub auto_spec: Option<PartitionAutoSpec>,
    /// `PARTITION BY VECTOR` spec (Wave P7 Gap P).
    #[serde(default)]
    pub vector_spec: Option<VectorPartitionSpec>,
    /// `SUBPARTITION BY VECTOR` spec propagated to each created child (Wave P7 Gap P).
    #[serde(default)]
    pub vector_subpartition: Option<VectorPartitionSpec>,
    /// Resolved `PARTITION BY REFERENCE` spec (Wave P7 Gap Q).
    #[serde(default)]
    pub reference_spec: Option<ReferencePartitionSpec>,
    /// `PARTITION BY HILBERT` / `ZORDER` spec (Wave P8 Gap R).
    #[serde(default)]
    pub curve_spec: Option<CurveSpec>,
    /// `PARTITION BY COMMUNITY` spec (Wave P8 Gap S).
    #[serde(default)]
    pub community_spec: Option<CommunityPartitionSpec>,
}

impl PartitionKeyRecord {
    /// Engine creates and manages child partitions.
    pub fn makes_its_partitions(&self) -> bool {
        self.key.strategy.makes_its_partitions()
    }

    /// Engine moves rows between partitions itself.
    pub fn moves_rows_itself(&self) -> bool {
        self.key.strategy.moves_rows_itself()
    }

    /// Stored bound is a pure predicate over the row key.
    pub fn bound_tells(&self) -> bool {
        self.key.strategy.bound_tells()
    }
}

/// Cached space-filling curve layout paired with lazily computed 256-bit zone bitmaps.
#[derive(Debug)]
pub struct CachedCurveLayout {
    pub layout: CurveLayout,
    zones: OnceLock<CurveZones>,
}

impl Clone for CachedCurveLayout {
    fn clone(&self) -> Self {
        Self {
            layout: self.layout.clone(),
            zones: OnceLock::new(),
        }
    }
}

impl PartialEq for CachedCurveLayout {
    fn eq(&self, other: &Self) -> bool {
        self.layout == other.layout
    }
}

impl std::ops::Deref for CachedCurveLayout {
    type Target = CurveLayout;

    fn deref(&self) -> &Self::Target {
        &self.layout
    }
}

impl CachedCurveLayout {
    pub fn new(layout: CurveLayout) -> Self {
        Self {
            layout,
            zones: OnceLock::new(),
        }
    }

    pub fn zones(&self) -> &CurveZones {
        self.zones.get_or_init(|| self.layout.zones())
    }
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
    /// The hidden transform that an element is (`None` for a column or another
    /// expression). Empty for a key of plain columns.
    pub key_transforms: Vec<Option<KeyTransform>>,
    /// With a key of transforms and columns: the columns they are over
    /// ([`PartitionKey::placing_columns`]).
    pub placing: Option<Vec<String>>,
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
    /// Automatic partition creation rule (`AUTO LIST` / `INTERVAL`), if configured.
    pub auto_spec: Option<PartitionAutoSpec>,
    /// `PARTITION BY VECTOR` spec, if configured.
    pub vector_spec: Option<VectorPartitionSpec>,
    /// `SUBPARTITION BY VECTOR` spec propagated to children, if configured.
    pub vector_subpartition: Option<VectorPartitionSpec>,
    /// Resolved `PARTITION BY REFERENCE` spec, if configured.
    pub reference_spec: Option<ReferencePartitionSpec>,
    /// `PARTITION BY HILBERT` / `ZORDER` spec, if configured.
    pub curve_spec: Option<CurveSpec>,
    /// `PARTITION BY COMMUNITY` spec, if configured.
    pub community_spec: Option<CommunityPartitionSpec>,
    /// With `vector_spec`: which cluster a vector belongs to, over the clusters
    /// that have a partition.
    pub centroids: Option<Arc<VectorCentroidTable>>,
    /// With `curve_spec`: durable space-filling curve layout + lazy zone bitmaps (`meta:partcentroids:<table>`).
    pub curve_layout: Option<Arc<CachedCurveLayout>>,
    /// With `community_spec`: durable community placement map head (`meta:partcomm:<table>`).
    pub community: Option<Arc<CommunityHead>>,
    /// A `PARTITION BY REFERENCE` table takes its placement from this one.
    pub referenced: bool,
    /// One does or did, and so this table may have a unique key without its partition
    /// key: the columns that table references. It stays a key until it is dropped.
    pub has_reference_key: bool,
}

impl PartitionedTable {
    /// Engine creates and manages child partitions.
    pub fn makes_its_partitions(&self) -> bool {
        self.key.strategy.makes_its_partitions()
    }

    /// Engine moves rows between partitions itself.
    pub fn moves_rows_itself(&self) -> bool {
        self.key.strategy.moves_rows_itself()
    }

    /// Stored bound is a pure predicate over the row key.
    pub fn bound_tells(&self) -> bool {
        self.key.strategy.bound_tells()
    }

    /// The columns that decide a row's partition when a unique key of the table need not
    /// contain them: its partitions then share the key. `None` for a table whose
    /// partition key every unique key contains, as in PostgreSQL.
    pub fn placed_by(&self) -> Option<&[String]> {
        match self.key.strategy {
            PartitionStrategy::Vector => self
                .vector_spec
                .as_ref()
                .map(|spec| std::slice::from_ref(&spec.column)),
            PartitionStrategy::Reference => self
                .reference_spec
                .as_ref()
                .map(|spec| spec.fk_columns.as_slice()),
            PartitionStrategy::Hilbert | PartitionStrategy::Zorder | PartitionStrategy::Community => {
                Some(&self.key.columns)
            }
            PartitionStrategy::Range | PartitionStrategy::List | PartitionStrategy::Hash => {
                // Keep placing before has_reference_key: transform tables with a REFERENCE child
                // store `[""]` in `key.columns` and real raw columns in `placing`.
                if self.placing.is_some() {
                    self.placing.as_deref()
                } else if self.has_reference_key {
                    Some(&self.key.columns)
                } else {
                    None
                }
            }
        }
    }

    /// Can two partitions hold rows with the same unique key over `columns`, so that
    /// each of them has to be asked for it?
    pub fn shares_key(&self, columns: &[String]) -> bool {
        if self.moves_rows_itself() {
            return true;
        }
        self.placed_by().is_some_and(|placed_by| {
            (!self.is_all_plain_cols && self.placing.is_none())
                || !placed_by
                    .iter()
                    .all(|c| columns.iter().any(|key| key.eq_ignore_ascii_case(c)))
        })
    }

    /// Is a unique key over `columns` one that only a table `PARTITION BY REFERENCE` can
    /// have given this RANGE, LIST or HASH table?
    pub fn key_came_with_a_reference(&self, columns: &[String]) -> bool {
        self.bound_tells() && self.placing.is_none() && self.shares_key(columns)
    }

    /// Where among the partitions of this table, one `PARTITION BY REFERENCE`, the mirror
    /// of the partition `leaf` is.
    pub fn mirror_of(&self, leaf: &str) -> Option<usize> {
        self.partitions.iter().position(
            |p| matches!(&p.bound, PartitionBound::Reference { parent_partition } if parent_partition == leaf),
        )
    }

    /// The partition that holds the cluster `cluster`.
    pub fn cluster_partition(&self, cluster: u32) -> Option<&Partition> {
        self.partitions
            .iter()
            .find(|p| matches!(p.bound, PartitionBound::VectorCluster { cluster_id } if cluster_id == cluster))
    }

    /// The ids of the clusters that have a partition, ascending.
    pub fn cluster_ids(&self) -> Vec<u32> {
        let mut ids: Vec<u32> = self
            .partitions
            .iter()
            .filter_map(|p| match p.bound {
                PartitionBound::VectorCluster { cluster_id } => Some(cluster_id),
                _ => None,
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// The partition that a row with `vector` in the clustered column belongs to.
    /// The lowest cluster takes the rows whose vector says nothing: NULL, or any
    /// while the table is not trained.
    pub fn partition_of_vector(&self, vector: Option<&[f32]>) -> Option<&Partition> {
        let trained = match (&self.vector_spec, &self.centroids, vector) {
            (Some(spec), Some(centroids), Some(vector)) => centroids.route(spec.metric, vector),
            _ => None,
        };
        match trained {
            Some(cluster) => self.cluster_partition(cluster),
            None => self.cluster_partition(*self.cluster_ids().first()?),
        }
    }

    /// The partition that a row with curve key `key` belongs to.
    pub fn partition_of_curve(&self, key: &[KeyDatum]) -> Option<&Partition> {
        let cid = self
            .curve_layout
            .as_ref()
            .and_then(|cached| cached.layout.route(key))
            .or_else(|| self.cluster_ids().first().copied())?;
        self.cluster_partition(cid)
    }

    /// The key of a row. `value_of` gives its value of a column, `None` when it does not
    /// know it; `expression` evaluates an element that is neither a column nor a transform.
    pub fn key_of<'v>(
        &self,
        value_of: impl Fn(&str) -> Option<Cow<'v, Value>>,
        mut expression: impl FnMut(&LogicalExpr) -> Result<Value>,
    ) -> Result<Vec<KeyDatum>> {
        let known = |column: &str| {
            value_of(column).ok_or_else(|| {
                Error::query_execution(format!(
                    "the value of column \"{column}\" is missing, by which \"{}\" is partitioned",
                    self.name.rsplit('.').next().unwrap_or(&self.name)
                ))
            })
        };
        let mut key = Vec::with_capacity(self.key_types.len());
        for (slot, data_type) in self.key_types.iter().enumerate() {
            if let Some(Some(transform)) = self.key_transforms.get(slot) {
                let raw = KeyDatum::from_value(known(&transform.column)?.as_ref(), &transform.raw_type)?;
                key.push(transform.apply(&raw));
                continue;
            }
            key.push(match (self.key_exprs.get(slot), self.key.columns.get(slot)) {
                (Some(Some(expr)), _) => KeyDatum::from_value(&expression(expr)?, data_type)?,
                (_, Some(column)) => KeyDatum::from_value(known(column)?.as_ref(), data_type)?,
                _ => {
                    return Err(Error::internal(
                        "a partition key element without a column or an expression",
                    ))
                }
            });
        }
        Ok(key)
    }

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

fn lifecycle_key(parent: &str) -> Vec<u8> {
    format!("meta:partlife:{parent}").into_bytes()
}

fn tier_key(child: &str) -> Vec<u8> {
    format!("meta:parttier:{child}").into_bytes()
}

fn centroids_key(parent: &str) -> Vec<u8> {
    format!("meta:partcentroids:{parent}").into_bytes()
}

fn ref_children_key(parent: &str) -> Vec<u8> {
    format!("meta:partref:{parent}").into_bytes()
}

fn community_head_key(parent: &str) -> Vec<u8> {
    format!("meta:partcomm:{parent}").into_bytes()
}

fn partedges_key(edges: &str) -> Vec<u8> {
    format!("meta:partedges:{edges}").into_bytes()
}

fn branch_partkey_key(level: u64, parent: &str) -> Vec<u8> {
    format!("bmeta:{level}:partkey:{parent}").into_bytes()
}

fn branch_partbound_key(level: u64, child: &str) -> Vec<u8> {
    format!("bmeta:{level}:partbound:{child}").into_bytes()
}

fn branch_partparent_key(level: u64, child: &str) -> Vec<u8> {
    format!("bmeta:{level}:partparent:{child}").into_bytes()
}

fn branch_partchild_key(level: u64, parent: &str) -> Vec<u8> {
    format!("bmeta:{level}:partchild:{parent}").into_bytes()
}

fn branch_partbase_key(level: u64, parent: &str) -> Vec<u8> {
    format!("bmeta:{level}:partbase:{parent}").into_bytes()
}

fn encode_opt_key_record(record: Option<&PartitionKeyRecord>) -> Result<Vec<u8>> {
    let mut out = vec![RECORD_VERSION_V5];
    out.extend(bincode::serialize(&record).map_err(|e| Error::storage(format!("branch partition key record: {e}")))?);
    Ok(out)
}

fn decode_opt_key_record(bytes: &[u8], table: &str) -> Result<Option<PartitionKeyRecord>> {
    match bytes.split_first() {
        Some((&RECORD_VERSION_V2, body)) => {
            let v2: Option<PartitionKeyRecordV2> = bincode::deserialize(body).map_err(|e| {
                Error::storage(format!(
                    "branch partition key v2 record of \"{table}\" does not decode: {e}"
                ))
            })?;
            Ok(v2.map(|r| PartitionKeyRecord {
                key: r.key,
                unrouted_rows: r.unrouted_rows,
                hash_mode: r.hash_mode,
                auto_spec: None,
                vector_spec: None,
                vector_subpartition: None,
                reference_spec: None,
                curve_spec: None,
                community_spec: None,
            }))
        }
        Some((&RECORD_VERSION_V3, body)) => {
            let v3: Option<PartitionKeyRecordV3> = bincode::deserialize(body).map_err(|e| {
                Error::storage(format!(
                    "branch partition key v3 record of \"{table}\" does not decode: {e}"
                ))
            })?;
            Ok(v3.map(|r| PartitionKeyRecord {
                key: r.key,
                unrouted_rows: r.unrouted_rows,
                hash_mode: r.hash_mode,
                auto_spec: r.auto_spec,
                vector_spec: None,
                vector_subpartition: None,
                reference_spec: None,
                curve_spec: None,
                community_spec: None,
            }))
        }
        Some((&RECORD_VERSION_V4, body)) => {
            let v4: Option<PartitionKeyRecordV4> = bincode::deserialize(body).map_err(|e| {
                Error::storage(format!(
                    "branch partition key v4 record of \"{table}\" does not decode: {e}"
                ))
            })?;
            Ok(v4.map(|r| PartitionKeyRecord {
                key: r.key,
                unrouted_rows: r.unrouted_rows,
                hash_mode: r.hash_mode,
                auto_spec: r.auto_spec,
                vector_spec: r.vector_spec,
                vector_subpartition: r.vector_subpartition,
                reference_spec: r.reference_spec,
                curve_spec: None,
                community_spec: None,
            }))
        }
        Some((&RECORD_VERSION_V5, body)) => bincode::deserialize(body).map_err(|e| {
            Error::storage(format!(
                "branch partition key v5 record of \"{table}\" does not decode: {e}"
            ))
        }),
        Some((version, _)) => Err(Error::storage(format!(
            "branch partition key record of \"{table}\" has version {version}, which this build does not read"
        ))),
        None => Err(Error::storage(format!(
            "branch partition key record of \"{table}\" is empty"
        ))),
    }
}

fn encode_opt_bound(bound: Option<&str>) -> Result<Vec<u8>> {
    let mut out = vec![RECORD_VERSION_V1];
    out.extend(bincode::serialize(&bound).map_err(|e| Error::storage(format!("branch partition bound record: {e}")))?);
    Ok(out)
}

fn decode_opt_bound(bytes: &[u8], child: &str) -> Result<Option<String>> {
    match bytes.split_first() {
        Some((&RECORD_VERSION_V1, body)) => bincode::deserialize(body).map_err(|e| {
            Error::storage(format!(
                "branch partition bound record of \"{child}\" does not decode: {e}"
            ))
        }),
        Some((version, _)) => Err(Error::storage(format!(
            "branch partition bound record of \"{child}\" has version {version}, which this build does not read"
        ))),
        None => Err(Error::storage(format!(
            "branch partition bound record of \"{child}\" is empty"
        ))),
    }
}

fn encode<T: Serialize>(value: &T, what: &str) -> Result<Vec<u8>> {
    let mut out = vec![RECORD_VERSION_V1];
    out.extend(bincode::serialize(value).map_err(|e| Error::storage(format!("partition {what} record: {e}")))?);
    Ok(out)
}

fn encode_key_record(record: &PartitionKeyRecord) -> Result<Vec<u8>> {
    let mut out = vec![RECORD_VERSION_V5];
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
                auto_spec: None,
                vector_spec: None,
                vector_subpartition: None,
                reference_spec: None,
                curve_spec: None,
                community_spec: None,
            })
        }
        Some((&RECORD_VERSION_V2, body)) => {
            let v2: PartitionKeyRecordV2 = bincode::deserialize(body)
                .map_err(|e| Error::storage(format!("partition key v2 record of \"{table}\" does not decode: {e}")))?;
            Ok(PartitionKeyRecord {
                key: v2.key,
                unrouted_rows: v2.unrouted_rows,
                hash_mode: v2.hash_mode,
                auto_spec: None,
                vector_spec: None,
                vector_subpartition: None,
                reference_spec: None,
                curve_spec: None,
                community_spec: None,
            })
        }
        Some((&RECORD_VERSION_V3, body)) => {
            let v3: PartitionKeyRecordV3 = bincode::deserialize(body)
                .map_err(|e| Error::storage(format!("partition key v3 record of \"{table}\" does not decode: {e}")))?;
            Ok(PartitionKeyRecord {
                key: v3.key,
                unrouted_rows: v3.unrouted_rows,
                hash_mode: v3.hash_mode,
                auto_spec: v3.auto_spec,
                vector_spec: None,
                vector_subpartition: None,
                reference_spec: None,
                curve_spec: None,
                community_spec: None,
            })
        }
        Some((&RECORD_VERSION_V4, body)) => {
            let v4: PartitionKeyRecordV4 = bincode::deserialize(body)
                .map_err(|e| Error::storage(format!("partition key v4 record of \"{table}\" does not decode: {e}")))?;
            Ok(PartitionKeyRecord {
                key: v4.key,
                unrouted_rows: v4.unrouted_rows,
                hash_mode: v4.hash_mode,
                auto_spec: v4.auto_spec,
                vector_spec: v4.vector_spec,
                vector_subpartition: v4.vector_subpartition,
                reference_spec: v4.reference_spec,
                curve_spec: None,
                community_spec: None,
            })
        }
        Some((&RECORD_VERSION_V5, body)) => bincode::deserialize(body)
            .map_err(|e| Error::storage(format!("partition key v5 record of \"{table}\" does not decode: {e}"))),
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
    branch_tables: HashMap<(u64, String), Option<Arc<PartitionedTable>>>,
    branch_parents: HashMap<(u64, String), Option<String>>,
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
    pick_main: impl Fn(&EngineCache) -> &HashMap<String, Option<T>>,
    pick_branch: impl Fn(&EngineCache) -> &HashMap<(u64, String), Option<T>>,
) -> Option<Option<T>> {
    if crate::storage::ddl_journal::current().is_some() {
        return None;
    }
    let branch_id = if engine.is_branch_active() {
        Some(engine.active_branch()?.branch_id)
    } else {
        None
    };
    if branch_id.is_none() && engine.layout_epochs().in_flight(name) {
        return None;
    }
    let guard = caches().read();
    let cache = guard.get(&engine.instance_id())?;
    if cache.generation != engine.schema_generation() {
        return None;
    }
    match branch_id {
        None => pick_main(cache).get(name).cloned(),
        Some(bid) => pick_branch(cache).get(&(bid, name.to_string())).cloned(),
    }
}

fn store<T>(
    engine: &StorageEngine,
    generation: u64,
    name: &str,
    value: Option<T>,
    pick_main: impl Fn(&mut EngineCache) -> &mut HashMap<String, Option<T>>,
    pick_branch: impl Fn(&mut EngineCache) -> &mut HashMap<(u64, String), Option<T>>,
) {
    if crate::storage::ddl_journal::current().is_some() {
        return;
    }
    // A read that began before a schema change is not kept.
    if engine.schema_generation() != generation {
        return;
    }
    let branch_id = if engine.is_branch_active() {
        let Some(binding) = engine.active_branch() else {
            return;
        };
        Some(binding.branch_id)
    } else {
        None
    };
    if branch_id.is_none() && engine.layout_epochs().in_flight(name) {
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
        cache.branch_tables.clear();
        cache.branch_parents.clear();
    }
    match branch_id {
        None => {
            pick_main(cache).insert(name.to_string(), value);
        }
        Some(bid) => {
            pick_branch(cache).insert((bid, name.to_string()), value);
        }
    }
}

/// First index in `chain` whose `part*` records may apply to `table`:
/// - `None`: table is dropped in `chain`.
/// - `Some(idx)`: table was created at `chain[idx]` (do not inherit older incarnation's partition metadata).
/// - `Some(0)`: walk all of `chain` and then fall back to `main`.
fn table_chain_floor(engine: &StorageEngine, chain: &[u64], table: &str) -> Result<Option<usize>> {
    match engine.resolve_branch_table(chain, table)? {
        BranchTableResolution::Dropped { .. } => Ok(None),
        BranchTableResolution::Defined { index, record, .. } if record.created => Ok(Some(index)),
        _ => Ok(Some(0)),
    }
}

/// Can this session see a partitioned table? One atomic load once there is one. The
/// transaction that creates the first sees it before
/// [`StorageEngine::has_partitions`] says so.
pub(crate) fn can_see_any(engine: &StorageEngine) -> bool {
    engine.has_partitions() || super::ddl_journal::current().is_some()
}

/// The partitioned table stored under `name`, or `None` when `name` is not a
/// partitioned table.
pub fn partitioned_table(engine: &StorageEngine, name: &str) -> Result<Option<Arc<PartitionedTable>>> {
    if !can_see_any(engine) {
        return Ok(None);
    }
    if !engine.is_branch_active() {
        super::layout_epochs::note_table(engine.layout_epochs(), name);
    }
    if let Some(hit) = cached(engine, name, |c| &c.tables, |c| &c.branch_tables) {
        return Ok(hit);
    }
    let generation = engine.schema_generation();
    let loaded = load_partitioned_table(engine, name)?.map(Arc::new);
    store(
        engine,
        generation,
        name,
        loaded.clone(),
        |c| &mut c.tables,
        |c| &mut c.branch_tables,
    );
    Ok(loaded)
}

/// Explicit chain-aware partitioned table reader (used by branch catalog and `MERGE BRANCH`).
pub fn partitioned_table_for_chain(
    engine: &StorageEngine,
    chain: &[u64],
    name: &str,
) -> Result<Option<PartitionedTable>> {
    if !engine.has_partitions() {
        return Ok(None);
    }
    if chain.is_empty() {
        return load_partitioned_table_main(engine, name);
    }
    let Some(record) = key_record_for_chain(engine, chain, name)? else {
        return Ok(None);
    };
    let Some((def, _)) = engine.chain_table_definition(chain, name)? else {
        return Ok(None);
    };
    let children = child_list_for_chain(engine, chain, name)?;
    assemble_partitioned_table(engine, Some(chain), name, record, &def.schema, children).map(Some)
}

/// The partitioned table `child` is a partition of (with a bound), or `None`.
pub fn parent_of(engine: &StorageEngine, child: &str) -> Result<Option<String>> {
    if !can_see_any(engine) {
        return Ok(None);
    }
    if let Some(hit) = cached(engine, child, |c| &c.parents, |c| &c.branch_parents) {
        return Ok(hit);
    }
    let generation = engine.schema_generation();
    let loaded = load_parent(engine, child)?;
    store(
        engine,
        generation,
        child,
        loaded.clone(),
        |c| &mut c.parents,
        |c| &mut c.branch_parents,
    );
    Ok(loaded)
}

/// The tables `name` is a partition of, the nearest first.
pub fn tables_above(engine: &StorageEngine, name: &str) -> Result<Vec<String>> {
    let mut above: Vec<String> = Vec::new();
    while let Some(parent) = parent_of(engine, above.last().map_or(name, String::as_str))? {
        if above.len() >= 64 {
            break;
        }
        above.push(parent);
    }
    Ok(above)
}

fn load_parent(engine: &StorageEngine, child: &str) -> Result<Option<String>> {
    if let Some(chain) = engine.session_branch_chain() {
        return parent_of_for_chain(engine, &chain, child);
    }
    load_parent_main(engine, child)
}

fn load_parent_main(engine: &StorageEngine, child: &str) -> Result<Option<String>> {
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

/// Explicit chain-aware parent lookup for `child`.
pub fn parent_of_for_chain(engine: &StorageEngine, chain: &[u64], child: &str) -> Result<Option<String>> {
    if !engine.has_partitions() {
        return Ok(None);
    }
    if chain.is_empty() {
        return load_parent_main(engine, child);
    }
    let Some(floor) = table_chain_floor(engine, chain, child)? else {
        return Ok(None);
    };
    if bound_text_for_chain(engine, chain, child)?.is_none() {
        return Ok(None);
    }
    for &level in chain.get(floor..).unwrap_or_default().iter().rev() {
        if let Some(bytes) = engine.get(&branch_partparent_key(level, child))? {
            let parent: Option<String> = bincode::deserialize(&bytes).map_err(|e| {
                Error::storage(format!(
                    "branch partition-parent record of \"{child}\" does not decode: {e}"
                ))
            })?;
            return match parent {
                Some(p) if table_chain_floor(engine, chain, &p)?.is_some() => Ok(Some(p)),
                _ => Ok(None),
            };
        }
    }
    if floor == 0 {
        let Some(p) = load_parent_main(engine, child)? else {
            return Ok(None);
        };
        if table_chain_floor(engine, chain, &p)?.is_some() {
            return Ok(Some(p));
        }
    }
    Ok(None)
}

/// The key record of `name`, read from the store (branch-aware when a branch session is active).
pub fn key_record(engine: &StorageEngine, name: &str) -> Result<Option<PartitionKeyRecord>> {
    if !can_see_any(engine) {
        return Ok(None);
    }
    if let Some(chain) = engine.session_branch_chain() {
        return key_record_for_chain(engine, &chain, name);
    }
    key_record_main(engine, name)
}

fn key_record_main(engine: &StorageEngine, name: &str) -> Result<Option<PartitionKeyRecord>> {
    match engine.get(&key_record_key(name))? {
        Some(bytes) => decode_key_record(&bytes, name).map(Some),
        None => Ok(None),
    }
}

/// Explicit chain-aware key record lookup.
pub fn key_record_for_chain(
    engine: &StorageEngine,
    chain: &[u64],
    name: &str,
) -> Result<Option<PartitionKeyRecord>> {
    if !engine.has_partitions() {
        return Ok(None);
    }
    if chain.is_empty() {
        return key_record_main(engine, name);
    }
    let Some(floor) = table_chain_floor(engine, chain, name)? else {
        return Ok(None);
    };
    for &level in chain.get(floor..).unwrap_or_default().iter().rev() {
        if let Some(bytes) = engine.get(&branch_partkey_key(level, name))? {
            return decode_opt_key_record(&bytes, name);
        }
    }
    if floor == 0 {
        key_record_main(engine, name)
    } else {
        Ok(None)
    }
}

/// The bound text of partition `child`, read from the store (branch-aware when active).
pub fn bound_text(engine: &StorageEngine, child: &str) -> Result<Option<String>> {
    if let Some(chain) = engine.session_branch_chain() {
        return bound_text_for_chain(engine, &chain, child);
    }
    bound_text_main(engine, child)
}

fn bound_text_main(engine: &StorageEngine, child: &str) -> Result<Option<String>> {
    match engine.get(&bound_record_key(child))? {
        Some(bytes) => decode(&bytes, "bound", child).map(Some),
        None => Ok(None),
    }
}

/// Explicit chain-aware bound text lookup.
pub fn bound_text_for_chain(engine: &StorageEngine, chain: &[u64], child: &str) -> Result<Option<String>> {
    if !engine.has_partitions() {
        return Ok(None);
    }
    if chain.is_empty() {
        return bound_text_main(engine, child);
    }
    let Some(floor) = table_chain_floor(engine, chain, child)? else {
        return Ok(None);
    };
    for &level in chain.get(floor..).unwrap_or_default().iter().rev() {
        if let Some(bytes) = engine.get(&branch_partbound_key(level, child))? {
            return decode_opt_bound(&bytes, child);
        }
    }
    if floor == 0 {
        bound_text_main(engine, child)
    } else {
        Ok(None)
    }
}

fn child_list(engine: &StorageEngine, parent: &str) -> Result<Vec<String>> {
    if let Some(chain) = engine.session_branch_chain() {
        return child_list_for_chain(engine, &chain, parent);
    }
    child_list_main(engine, parent)
}

/// Active child list of `parent` for the current session (main or active branch).
pub fn child_list_active(engine: &StorageEngine, parent: &str) -> Result<Vec<String>> {
    if !can_see_any(engine) {
        return Ok(Vec::new());
    }
    child_list(engine, parent)
}

fn child_list_main(engine: &StorageEngine, parent: &str) -> Result<Vec<String>> {
    match engine.get(&children_key(parent))? {
        Some(bytes) => bincode::deserialize(&bytes)
            .map_err(|e| Error::storage(format!("partition-child record of \"{parent}\" does not decode: {e}"))),
        None => Ok(Vec::new()),
    }
}

/// Explicit chain-aware child list lookup, filtering out children dropped on `chain`.
pub fn child_list_for_chain(engine: &StorageEngine, chain: &[u64], parent: &str) -> Result<Vec<String>> {
    if !engine.has_partitions() {
        return Ok(Vec::new());
    }
    if chain.is_empty() {
        return child_list_main(engine, parent);
    }
    let Some(floor) = table_chain_floor(engine, chain, parent)? else {
        return Ok(Vec::new());
    };
    let raw = 'find: {
        for &level in chain.get(floor..).unwrap_or_default().iter().rev() {
            if let Some(bytes) = engine.get(&branch_partchild_key(level, parent))? {
                let list: Vec<String> = bincode::deserialize(&bytes).map_err(|e| {
                    Error::storage(format!(
                        "branch partition-child record of \"{parent}\" does not decode: {e}"
                    ))
                })?;
                break 'find list;
            }
        }
        if floor == 0 {
            child_list_main(engine, parent)?
        } else {
            Vec::new()
        }
    };
    let mut alive = Vec::with_capacity(raw.len());
    for child in raw {
        if table_chain_floor(engine, chain, &child)?.is_some() {
            alive.push(child);
        }
    }
    Ok(alive)
}

fn fnv1a_feed(hash: &mut u64, bytes: &[u8]) {
    for &b in bytes {
        *hash ^= u64::from(b);
        *hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
}

/// Deterministic FNV-1a fingerprint of `parent`'s effective partition topology on `chain`.
pub fn partition_topology_fingerprint(engine: &StorageEngine, chain: &[u64], parent: &str) -> Result<u64> {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let key_opt = key_record_for_chain(engine, chain, parent)?;
    let key_bytes = bincode::serialize(&key_opt)
        .map_err(|e| Error::storage(format!("partition topology hash key: {e}")))?;
    fnv1a_feed(&mut hash, &(key_bytes.len() as u64).to_le_bytes());
    fnv1a_feed(&mut hash, &key_bytes);
    let mut children = child_list_for_chain(engine, chain, parent)?;
    children.sort();
    for child in children {
        let bound_opt = bound_text_for_chain(engine, chain, &child)?;
        let cb = child.as_bytes();
        fnv1a_feed(&mut hash, &(cb.len() as u64).to_le_bytes());
        fnv1a_feed(&mut hash, cb);
        match bound_opt {
            Some(b) => {
                fnv1a_feed(&mut hash, &[1]);
                let bb = b.as_bytes();
                fnv1a_feed(&mut hash, &(bb.len() as u64).to_le_bytes());
                fnv1a_feed(&mut hash, bb);
            }
            None => fnv1a_feed(&mut hash, &[0]),
        }
    }
    Ok(hash)
}

fn load_partitioned_table(engine: &StorageEngine, name: &str) -> Result<Option<PartitionedTable>> {
    if let Some(chain) = engine.session_branch_chain() {
        return partitioned_table_for_chain(engine, &chain, name);
    }
    load_partitioned_table_main(engine, name)
}

fn load_partitioned_table_main(engine: &StorageEngine, name: &str) -> Result<Option<PartitionedTable>> {
    let Some(record) = key_record_main(engine, name)? else {
        return Ok(None);
    };
    let schema = engine.catalog().main_table_schema(name)?;
    let children = child_list_main(engine, name)?;
    assemble_partitioned_table(engine, None, name, record, &schema, children).map(Some)
}

fn assemble_partitioned_table(
    engine: &StorageEngine,
    chain: Option<&[u64]>,
    name: &str,
    record: PartitionKeyRecord,
    schema: &crate::Schema,
    children: Vec<String>,
) -> Result<PartitionedTable> {
    let elems = record.key.effective_elems();
    let is_all_plain_cols = record.key.is_all_plain_cols();
    let mut key_types = Vec::with_capacity(elems.len());
    let mut key_indices = Vec::with_capacity(elems.len());
    let mut key_exprs = Vec::with_capacity(elems.len());
    let mut key_transforms = Vec::new();
    let mut key_collations = Vec::with_capacity(elems.len());
    if record.key.strategy != PartitionStrategy::Reference {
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
                if record.key.strategy == PartitionStrategy::Vector && !matches!(col.data_type, DataType::Vector(_)) {
                    return Err(Error::sql_state(
                        "42P17",
                        format!("PARTITION BY VECTOR column \"{column}\" of \"{name}\" must have type VECTOR"),
                    ));
                }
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
                    Error::storage(format!("partition key expression of \"{name}\" does not decode: {e}"))
                })?;
                use crate::sql::type_inference::TypeInference;
                let ty = expr.infer_type(schema)?;
                key_types.push(ty);
                key_indices.push(None);
                key_transforms.resize(key_exprs.len(), None);
                key_transforms.push(KeyTransform::of(&expr, schema));
                key_exprs.push(Some(expr));
            }
        }
    }
    let mut partitions = Vec::new();
    for child in children {
        let text_opt = match chain {
            Some(c) => bound_text_for_chain(engine, c, &child)?,
            None => bound_text_main(engine, &child)?,
        };
        let Some(text) = text_opt else {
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
    let centroids = match record.key.strategy {
        PartitionStrategy::Vector => {
            let ids: Vec<u32> = partitions
                .iter()
                .filter_map(|p| match p.bound {
                    PartitionBound::VectorCluster { cluster_id } => Some(cluster_id),
                    _ => None,
                })
                .collect();
            let mut centroids = vector_centroids(engine, name)?.retain(&|cluster| ids.contains(&cluster));
            let after_the_last = ids.iter().max().map_or(0, |id| id.saturating_add(1));
            centroids.next_cluster_id = centroids.next_cluster_id.max(after_the_last);
            Some(Arc::new(centroids))
        }
        _ => None,
    };
    let curve_layout = match record.key.strategy {
        PartitionStrategy::Hilbert | PartitionStrategy::Zorder => {
            let ids: Vec<u32> = partitions
                .iter()
                .filter_map(|p| match p.bound {
                    PartitionBound::VectorCluster { cluster_id } => Some(cluster_id),
                    _ => None,
                })
                .collect();
            let kind = CurveKind::from_strategy(record.key.strategy).unwrap_or(CurveKind::Hilbert);
            let dims = u8::try_from(record.key.columns.len()).unwrap_or(2);
            let mut layout = match curve_layout(engine, name)? {
                Some(l) => l.retain(&|cluster| ids.contains(&cluster)),
                None => CurveLayout::initial(kind, dims),
            };
            if layout.nodes.is_empty() {
                if let Some(&first_id) = ids.first() {
                    layout.root = 0;
                    layout.nodes.push(CurveNode::Cluster(first_id));
                }
            }
            let after_the_last = ids.iter().max().map_or(0, |id| id.saturating_add(1));
            layout.state.next_cluster_id = layout.state.next_cluster_id.max(after_the_last);
            Some(Arc::new(CachedCurveLayout::new(layout)))
        }
        _ => None,
    };
    let community = match record.key.strategy {
        PartitionStrategy::Community => Some(Arc::new(community_head_uncached(engine, name)?)),
        _ => None,
    };
    let placing = if is_all_plain_cols {
        None
    } else {
        record.key.placing_columns()
    };
    Ok(PartitionedTable {
        centroids,
        curve_layout,
        community,
        referenced: !reference_children(engine, name)?.is_empty(),
        has_reference_key: engine.get(&ref_children_key(name))?.is_some(),
        name: name.to_string(),
        key: record.key,
        hash_mode: record.hash_mode,
        is_all_plain_cols,
        placing,
        key_transforms,
        key_exprs,
        key_collations,
        key_types,
        key_indices,
        unrouted_rows: record.unrouted_rows,
        partitions,
        auto_spec: record.auto_spec,
        vector_spec: record.vector_spec,
        vector_subpartition: record.vector_subpartition,
        reference_spec: record.reference_spec,
        curve_spec: record.curve_spec,
        community_spec: record.community_spec,
    })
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

/// The key, bound, lifecycle, tier, vector centroid, reference, community head, and edge-ref records of `table`.
pub fn record_keys_of(table: &str) -> [Vec<u8>; 8] {
    [
        key_record_key(table),
        bound_record_key(table),
        lifecycle_key(table),
        tier_key(table),
        centroids_key(table),
        ref_children_key(table),
        community_head_key(table),
        partedges_key(table),
    ]
}

/// Read `meta:partcomm:<parent>` directly from the store/journal, bypassing `EngineCache`.
pub fn community_head_uncached(engine: &StorageEngine, parent: &str) -> Result<CommunityHead> {
    match engine.get(&community_head_key(parent))? {
        Some(bytes) => partition_community::decode_head(&bytes, parent),
        None => Ok(CommunityHead::default()),
    }
}

/// Stage setting `meta:partcomm:<parent>`.
pub fn stage_community_head(parent: &str, head: &CommunityHead, ddl: &mut DdlBatch<'_>) -> Result<()> {
    ddl.put(community_head_key(parent), &partition_community::encode_head(head)?)?;
    publish_on_commit(ddl);
    Ok(())
}

/// All `PARTITION BY COMMUNITY` tables whose spec names `edges` (excluding self-edges).
pub fn community_edge_users(engine: &StorageEngine, edges: &str) -> Result<Vec<String>> {
    if !can_see_any(engine) {
        return Ok(Vec::new());
    }
    match engine.get(&partedges_key(edges))? {
        Some(bytes) => decode(&bytes, "community_edge_users", edges),
        None => Ok(Vec::new()),
    }
}

/// Register `table` as a `PARTITION BY COMMUNITY` consumer of `edges` (`edges == table` is a no-op).
pub fn stage_community_edges_ref(edges: &str, table: &str, ddl: &mut DdlBatch<'_>) -> Result<()> {
    if edges == table {
        return Ok(());
    }
    let mut users = community_edge_users(ddl.engine(), edges)?;
    if !users.iter().any(|u| u == table) {
        users.push(table.to_string());
        ddl.put(partedges_key(edges), &encode(&users, "community_edge_users")?)?;
        publish_on_commit(ddl);
    }
    Ok(())
}

/// Compute the updated `meta:partedges:<edges>` record when `table` (and `dropping`) is dropped.
/// Returns `Some((edges_table, key, value, delete_when_empty))`.
pub(super) fn community_edges_without(
    engine: &StorageEngine,
    table: &str,
    dropping: &[String],
) -> Result<Option<(String, Vec<u8>, Vec<u8>, bool)>> {
    if !can_see_any(engine) {
        return Ok(None);
    }
    let Some(spec) = key_record(engine, table)?.and_then(|record| record.community_spec) else {
        return Ok(None);
    };
    if spec.edges == table {
        return Ok(None);
    }
    let mut users = community_edge_users(engine, &spec.edges)?;
    users.retain(|u| u != table && !dropping.contains(u));
    let delete = users.is_empty();
    let key = partedges_key(&spec.edges);
    let val = encode(&users, "community_edge_users")?;
    Ok(Some((spec.edges, key, val, delete)))
}

/// The stored centroids of a `PARTITION BY VECTOR` table: none until it is
/// trained. Statements read them from [`PartitionedTable::centroids`].
pub fn vector_centroids(engine: &StorageEngine, parent: &str) -> Result<VectorCentroidTable> {
    match engine.get(&centroids_key(parent))? {
        Some(bytes) => decode(&bytes, "centroids", parent),
        None => Ok(VectorCentroidTable::default()),
    }
}

/// Is the partitioned table `name` there for everybody, not only for the transaction
/// that creates it?
pub(crate) fn is_committed(engine: &StorageEngine, name: &str) -> Result<bool> {
    Ok(engine.get_committed_bypass_journal(&key_record_key(name))?.is_some())
}

/// The table at the top of the hierarchy `name` is in: itself when it is no partition.
pub(crate) fn top_of(engine: &StorageEngine, name: &str) -> Result<String> {
    let mut top = name.to_string();
    for _ in 0..64 {
        match parent_of(engine, &top)? {
            Some(parent) => top = parent,
            None => break,
        }
    }
    Ok(top)
}

/// Stage setting or clearing `meta:partcentroids:<parent>` (`VECTOR`, byte `1`).
pub fn stage_vector_centroids(parent: &str, table: Option<&VectorCentroidTable>, ddl: &mut DdlBatch<'_>) -> Result<()> {
    match table {
        Some(t) => ddl.put(centroids_key(parent), &encode(t, "centroids")?)?,
        None => ddl.delete(centroids_key(parent)),
    }
    publish_on_commit(ddl);
    Ok(())
}

/// The stored curve layout of a `PARTITION BY HILBERT` / `ZORDER` table (`meta:partcentroids:<parent>`, byte `2`).
pub fn curve_layout(engine: &StorageEngine, parent: &str) -> Result<Option<CurveLayout>> {
    match engine.get(&centroids_key(parent))? {
        Some(bytes) => match bytes.split_first() {
            Some((&CENTROID_KIND_CURVE, body)) => bincode::deserialize(body)
                .map(Some)
                .map_err(|e| Error::storage(format!("partition curve record of \"{parent}\" does not decode: {e}"))),
            Some((version, _)) => Err(Error::storage(format!(
                "partition curve record of \"{parent}\" has version {version}, which this build does not read"
            ))),
            None => Err(Error::storage(format!(
                "partition curve record of \"{parent}\" is empty"
            ))),
        },
        None => Ok(None),
    }
}

/// Stage setting or clearing `meta:partcentroids:<parent>` (`HILBERT` / `ZORDER`, byte `2`).
pub fn stage_curve_layout(parent: &str, layout: Option<&CurveLayout>, ddl: &mut DdlBatch<'_>) -> Result<()> {
    match layout {
        Some(l) => {
            let mut out = vec![CENTROID_KIND_CURVE];
            out.extend(bincode::serialize(l).map_err(|e| Error::storage(format!("partition curve record: {e}")))?);
            ddl.put(centroids_key(parent), &out)?;
        }
        None => ddl.delete(centroids_key(parent)),
    }
    publish_on_commit(ddl);
    Ok(())
}

/// The records of other tables that name `old`, with `new` in its place: those of the
/// tables partitioned by reference to it, or to a table it is a partition of, and the list
/// that has it as such a table.
pub(super) fn records_naming(engine: &StorageEngine, old: &str, new: &str) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut records = Vec::new();
    if !can_see_any(engine) {
        return Ok(records);
    }
    let mut above = Some(old.to_string());
    for _ in 0..64 {
        let Some(name) = above else {
            break;
        };
        for child in reference_children(engine, &name)? {
            let Some(table) = partitioned_table(engine, &child)? else {
                continue;
            };
            if let Some(mirror) = table.mirror_of(old).and_then(|at| table.partitions.get(at)) {
                let bound = PartitionBound::Reference {
                    parent_partition: new.to_string(),
                };
                records.push((bound_record_key(&mirror.name), encode(&bound.to_sql(), "bound")?));
            }
            if name == old {
                if let Some(mut record) = key_record(engine, &child)? {
                    if let Some(spec) = &mut record.reference_spec {
                        spec.parent_table = new.to_string();
                    }
                    records.push((key_record_key(&child), encode_key_record(&record)?));
                }
            }
        }
        above = parent_of(engine, &name)?;
    }
    let follows = key_record(engine, old)?.and_then(|record| record.reference_spec);
    if let Some(spec) = follows {
        let mut children = reference_children(engine, &spec.parent_table)?;
        children
            .iter_mut()
            .filter(|child| *child == old)
            .for_each(|child| *child = new.to_string());
        records.push((
            ref_children_key(&spec.parent_table),
            encode(&children, "reference_children")?,
        ));
    }
    for user in community_edge_users(engine, old)? {
        if let Some(mut record) = key_record(engine, &user)? {
            if let Some(spec) = &mut record.community_spec {
                spec.edges = new.to_string();
            }
            records.push((key_record_key(&user), encode_key_record(&record)?));
        }
    }
    if let Some(mut record) = key_record(engine, old)? {
        if let Some(spec) = &mut record.community_spec {
            if spec.edges == old {
                spec.edges = new.to_string();
                records.push((key_record_key(new), encode_key_record(&record)?));
            } else {
                let mut users = community_edge_users(engine, &spec.edges)?;
                users
                    .iter_mut()
                    .filter(|u| *u == old)
                    .for_each(|u| *u = new.to_string());
                records.push((
                    partedges_key(&spec.edges),
                    encode(&users, "community_edge_users")?,
                ));
            }
        }
    }
    Ok(records)
}

/// The kinds of record about `table`'s own partitioning that a dump carries as they are
/// stored, with the key of each.
fn dumped_record_keys(table: &str) -> [(&'static str, Vec<u8>); 4] {
    [
        ("key", key_record_key(table)),
        ("lifecycle", lifecycle_key(table)),
        ("centroids", centroids_key(table)),
        ("community", community_head_key(table)),
    ]
}

/// What a dump carries of partitioned table `table` for [`stage_dumped_record`].
pub fn dumped_records(engine: &StorageEngine, table: &str) -> Result<Vec<(String, Vec<u8>)>> {
    let mut records = Vec::new();
    for (kind, key) in dumped_record_keys(table) {
        if let Some(value) = engine.get(&key)? {
            records.push((kind.to_string(), value));
        }
    }
    Ok(records)
}

/// Stage a record that [`dumped_records`] gave for `table`. A record this build cannot
/// read is refused: the table would be unusable.
pub fn stage_dumped_record(table: &str, kind: &str, value: &[u8], ddl: &mut DdlBatch<'_>) -> Result<()> {
    let Some((_, key)) = dumped_record_keys(table).into_iter().find(|(known, _)| *known == kind) else {
        return Err(Error::storage(format!(
            "the dump has a partitioning record \"{kind}\" of \"{table}\", which this build does not know"
        )));
    };
    match kind {
        "key" => decode_key_record(value, table).map(drop)?,
        "centroids" => match value.first() {
            Some(&CENTROID_KIND_CURVE) => {
                let body = value.get(1..).unwrap_or_default();
                let _: CurveLayout = bincode::deserialize(body).map_err(|e| {
                    Error::storage(format!("partition curve record of \"{table}\" does not decode: {e}"))
                })?;
            }
            Some(&CENTROID_KIND_VECTOR) => {
                decode::<VectorCentroidTable>(value, "centroids", table).map(drop)?;
            }
            Some(&version) => {
                return Err(Error::storage(format!(
                    "partition centroids record of \"{table}\" has version {version}, which this build does not read"
                )));
            }
            None => {
                return Err(Error::storage(format!(
                    "partition centroids record of \"{table}\" is empty"
                )));
            }
        },
        "community" => partition_community::decode_head(value, table).map(drop)?,
        _ => {}
    }
    ddl.put(key, value)?;
    publish_on_commit(ddl);
    Ok(())
}

/// How `table` is declared to be partitioned, for a dump in SQL. `None`: it is not, or
/// `postgres` is to run the statement and has no such partitioning.
pub fn declaration(engine: &StorageEngine, table: &str, postgres: bool) -> Result<Option<PartitionDeclaration>> {
    let Some(record) = key_record(engine, table)? else {
        return Ok(None);
    };
    let mut declaration = PartitionDeclaration::default();
    if postgres && !record.bound_tells() {
        return Ok(None);
    }
    match record.key.strategy {
        PartitionStrategy::Vector => {
            if let Some(spec) = &record.vector_spec {
                declaration.clause = format!("PARTITION BY VECTOR {}", spec.to_sql());
            }
        }
        PartitionStrategy::Reference => {
            if let Some(spec) = &record.reference_spec {
                let name = spec.fk_name.replace('"', "\"\"");
                declaration.clause = format!("PARTITION BY REFERENCE (\"{name}\")");
                declaration.foreign_key = Some(spec.fk_name.clone());
            }
        }
        PartitionStrategy::Community => {
            if let Some(spec) = &record.community_spec {
                declaration.clause = format!("PARTITION BY COMMUNITY {}", spec.to_sql());
                declaration.edges_table = Some(spec.edges.clone());
            }
        }
        PartitionStrategy::Hilbert | PartitionStrategy::Zorder => {
            let spec = record.curve_spec.clone().unwrap_or_default();
            declaration.clause = format!("PARTITION BY {} {}", record.key.to_sql(), spec.to_sql());
        }
        PartitionStrategy::Range | PartitionStrategy::List | PartitionStrategy::Hash => {
            if postgres {
                let schema = engine.catalog().get_table_schema(table)?;
                let Some(key) = record.key.to_postgres_sql(&schema) else {
                    return Ok(None);
                };
                // PostgreSQL has no unique key on a table partitioned by an expression.
                if !record.key.is_all_plain_cols() && engine.art_indexes().has_unique_index(table) {
                    return Ok(None);
                }
                declaration.clause = format!("PARTITION BY {key}");
            } else {
                declaration.clause = format!("PARTITION BY {}", record.key.to_sql());
            }
        }
    }
    if postgres {
        return Ok(Some(declaration));
    }
    match &record.auto_spec {
        Some(PartitionAutoSpec::AutoList) => declaration.clause.push_str(" AUTOMATIC"),
        Some(PartitionAutoSpec::Interval { step }) => {
            declaration.clause.push_str(&format!(" INTERVAL ({})", step.to_sql()));
        }
        None => {}
    }
    if let Some(spec) = &record.vector_subpartition {
        declaration
            .clause
            .push_str(&format!(" SUBPARTITION BY VECTOR {}", spec.to_sql()));
    }
    if let Some(policy) = lifecycle_policy(engine, table)? {
        declaration
            .clause
            .push_str(&format!(" LIFECYCLE ({})", policy.to_sql()));
    }
    if record.key.strategy == PartitionStrategy::Hash {
        declaration.hash_mode = Some(record.hash_mode);
    }
    Ok(Some(declaration))
}

/// See [`declaration`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartitionDeclaration {
    /// `PARTITION BY …`, with all that follows it.
    pub clause: String,
    /// The hash functions a HASH table was created with.
    pub hash_mode: Option<PartitionHashMode>,
    /// The foreign key of `PARTITION BY REFERENCE`, which `CREATE TABLE` must contain.
    pub foreign_key: Option<String>,
    /// The edges table of `PARTITION BY COMMUNITY`, which must precede this table in SQL dumps.
    pub edges_table: Option<String>,
}

/// Read all `REFERENCE`-partitioned child tables registered on `parent`.
pub fn reference_children(engine: &StorageEngine, parent: &str) -> Result<Vec<String>> {
    if !can_see_any(engine) {
        return Ok(Vec::new());
    }
    match engine.get(&ref_children_key(parent))? {
        Some(bytes) => decode(&bytes, "reference_children", parent),
        None => Ok(Vec::new()),
    }
}

/// The partitions of REFERENCE tables that mirror the partition `name`: only they hold
/// rows that reference rows of it.
pub fn mirrors_of(engine: &StorageEngine, name: &str) -> Result<Vec<String>> {
    let mut mirrors = Vec::new();
    let mut above = Some(name.to_string());
    for _ in 0..64 {
        let Some(table) = above else {
            break;
        };
        for child in reference_children(engine, &table)? {
            if let Some(child) = partitioned_table(engine, &child)? {
                mirrors.extend(
                    child
                        .mirror_of(name)
                        .and_then(|at| Some(child.partitions.get(at)?.name.clone())),
                );
            }
        }
        above = parent_of(engine, &table)?;
    }
    Ok(mirrors)
}

/// Stage `child` as a table that is `PARTITION BY REFERENCE` to `parent`.
pub fn stage_reference_child(parent: &str, child: &str, ddl: &mut DdlBatch<'_>) -> Result<()> {
    let mut children = reference_children(ddl.engine(), parent)?;
    if !children.iter().any(|c| c == child) {
        children.push(child.to_string());
        ddl.put(ref_children_key(parent), &encode(&children, "reference_children")?)?;
        publish_on_commit(ddl);
    }
    Ok(())
}

/// What is left of the list `child` is in when it is dropped with the other tables of
/// `dropping`, as `(parent, key, value)`: `None` when it is not `PARTITION BY REFERENCE`.
/// The list stays when it is empty ([`PartitionedTable::has_reference_key`]).
pub(super) fn reference_children_without(
    engine: &StorageEngine,
    child: &str,
    dropping: &[String],
) -> Result<Option<(String, Vec<u8>, Vec<u8>)>> {
    if !can_see_any(engine) {
        return Ok(None);
    }
    let Some(spec) = key_record(engine, child)?.and_then(|record| record.reference_spec) else {
        return Ok(None);
    };
    let mut children = reference_children(engine, &spec.parent_table)?;
    children.retain(|c| c != child && !dropping.contains(c));
    let key = ref_children_key(&spec.parent_table);
    Ok(Some((spec.parent_table, key, encode(&children, "reference_children")?)))
}

/// Read the durable lifecycle policy of a partitioned parent table, if any.
pub fn lifecycle_policy(engine: &StorageEngine, parent: &str) -> Result<Option<PartitionLifecyclePolicy>> {
    if !can_see_any(engine) {
        return Ok(None);
    }
    match engine.get(&lifecycle_key(parent))? {
        Some(bytes) => decode(&bytes, "lifecycle", parent).map(Some),
        None => Ok(None),
    }
}

/// Stage setting or deleting a parent table's lifecycle policy.
pub fn stage_lifecycle_policy(
    parent: &str,
    policy: Option<&PartitionLifecyclePolicy>,
    ddl: &mut DdlBatch<'_>,
) -> Result<()> {
    match policy {
        Some(p) => ddl.put(lifecycle_key(parent), &encode(p, "lifecycle")?)?,
        None => ddl.delete(lifecycle_key(parent)),
    }
    publish_on_commit(ddl);
    Ok(())
}

/// All `(parent_table, policy)` pairs registered with `meta:partlife:`.
pub fn all_lifecycle_parents(engine: &StorageEngine) -> Result<Vec<(String, PartitionLifecyclePolicy)>> {
    let mut out = Vec::new();
    if !engine.has_partitions() {
        return Ok(out);
    }
    for parent in engine.keys_with_prefix_suffixes("meta:partlife:") {
        if let Some(policy) = lifecycle_policy(engine, &parent)? {
            out.push((parent, policy));
        }
    }
    Ok(out)
}

/// Read the persisted lifecycle tier state for partition `child`, if any.
pub fn partition_tier(engine: &StorageEngine, child: &str) -> Result<Option<PartitionTierState>> {
    if !can_see_any(engine) {
        return Ok(None);
    }
    match engine.get(&tier_key(child))? {
        Some(bytes) => decode(&bytes, "tier", child).map(Some),
        None => Ok(None),
    }
}

/// Stage setting or deleting a partition's tier state.
pub fn stage_partition_tier(
    child: &str,
    state: Option<&PartitionTierState>,
    ddl: &mut DdlBatch<'_>,
) -> Result<()> {
    match state {
        Some(s) => ddl.put(tier_key(child), &encode(s, "tier")?)?,
        None => ddl.delete(tier_key(child)),
    }
    publish_on_commit(ddl);
    Ok(())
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

/// Stage a branch-scoped partition key record (`None` = tombstone).
pub fn stage_branch_partkey(
    engine: &StorageEngine,
    level: u64,
    parent: &str,
    record: Option<&PartitionKeyRecord>,
    batch: &mut WriteBatch,
) -> Result<()> {
    let raw = encode_opt_key_record(record)?;
    let sealed = super::tde::seal(engine.key_manager_ref(), &raw)?;
    batch.put(branch_partkey_key(level, parent), sealed.as_ref());
    Ok(())
}

/// Stage a branch-scoped partition bound record (`None` = detached/dropped tombstone).
pub fn stage_branch_partbound(
    engine: &StorageEngine,
    level: u64,
    child: &str,
    bound_sql: Option<&str>,
    batch: &mut WriteBatch,
) -> Result<()> {
    let raw = encode_opt_bound(bound_sql)?;
    let sealed = super::tde::seal(engine.key_manager_ref(), &raw)?;
    batch.put(branch_partbound_key(level, child), sealed.as_ref());
    Ok(())
}

/// Stage a branch-scoped child->parent link (`None` = detached/dropped tombstone).
pub fn stage_branch_partparent(
    engine: &StorageEngine,
    level: u64,
    child: &str,
    parent: Option<&str>,
    batch: &mut WriteBatch,
) -> Result<()> {
    let raw =
        bincode::serialize(&parent).map_err(|e| Error::storage(format!("branch partition-parent record: {e}")))?;
    let sealed = super::tde::seal(engine.key_manager_ref(), &raw)?;
    batch.put(branch_partparent_key(level, child), sealed.as_ref());
    Ok(())
}

/// Stage a branch-scoped full child list for `parent` (shadows ancestors).
pub fn stage_branch_partchild(
    engine: &StorageEngine,
    level: u64,
    parent: &str,
    children: &[String],
    batch: &mut WriteBatch,
) -> Result<()> {
    let raw =
        bincode::serialize(children).map_err(|e| Error::storage(format!("branch partition-child record: {e}")))?;
    let sealed = super::tde::seal(engine.key_manager_ref(), &raw)?;
    batch.put(branch_partchild_key(level, parent), sealed.as_ref());
    Ok(())
}

/// Record the parent-chain topology fingerprint of `parent` once, on `level`'s
/// first mutation of an inherited partitioned table. Skipped when `parent` was
/// created on `level` itself or when a base fingerprint is already stored.
pub fn stage_branch_partbase_if_absent(
    engine: &StorageEngine,
    level: u64,
    parent: &str,
    parent_chain: &[u64],
    batch: &mut WriteBatch,
) -> Result<()> {
    if engine
        .branch_table_record(level, parent)?
        .is_some_and(|r| r.created)
    {
        return Ok(());
    }
    if engine.get(&branch_partbase_key(level, parent))?.is_some() {
        return Ok(());
    }
    if table_chain_floor(engine, parent_chain, parent)?.is_none() {
        return Ok(());
    }
    let fp = partition_topology_fingerprint(engine, parent_chain, parent)?;
    let raw = bincode::serialize(&fp).map_err(|e| Error::storage(format!("branch partition-base record: {e}")))?;
    let sealed = super::tde::seal(engine.key_manager_ref(), &raw)?;
    batch.put(branch_partbase_key(level, parent), sealed.as_ref());
    Ok(())
}

/// Stage an explicit base fingerprint (used when replaying branch-to-branch merges).
pub fn stage_branch_partbase_value(
    engine: &StorageEngine,
    level: u64,
    parent: &str,
    fingerprint: u64,
    batch: &mut WriteBatch,
) -> Result<()> {
    let raw =
        bincode::serialize(&fingerprint).map_err(|e| Error::storage(format!("branch partition-base record: {e}")))?;
    let sealed = super::tde::seal(engine.key_manager_ref(), &raw)?;
    batch.put(branch_partbase_key(level, parent), sealed.as_ref());
    Ok(())
}

/// Notify engine/caches after committing branch partition metadata.
pub fn publish_branch_partition(engine: &StorageEngine, level: u64) {
    if let Some(mgr) = engine.branch_manager() {
        mgr.record_branch_commit(level);
    }
    engine.mark_has_partitions();
    engine.bump_schema_generation();
    forget(engine);
}

/// Atomically commit a `WriteBatch` of branch partition metadata through the write gate.
pub fn commit_branch_partition_batch(engine: &StorageEngine, level: u64, batch: WriteBatch) -> Result<()> {
    engine.write_batch_through_gate(batch)?;
    publish_branch_partition(engine, level);
    Ok(())
}

/// All branch-scoped partition metadata written on a single branch level.
#[derive(Debug, Clone, Default)]
pub struct BranchPartitionOverlay {
    /// `parent -> Some(key_record)` or `None` tombstone.
    pub partkeys: BTreeMap<String, Option<PartitionKeyRecord>>,
    /// `child -> Some(bound_sql)` or `None` tombstone.
    pub partbounds: BTreeMap<String, Option<String>>,
    /// `child -> Some(parent)` or `None` tombstone.
    pub partparents: BTreeMap<String, Option<String>>,
    /// `parent -> full effective child list`.
    pub partchildren: BTreeMap<String, Vec<String>>,
    /// `parent -> base topology fingerprint on parent chain before first branch mutation`.
    pub partbases: BTreeMap<String, u64>,
}

impl BranchPartitionOverlay {
    /// True when this branch made no partition metadata changes.
    pub fn is_empty(&self) -> bool {
        self.partkeys.is_empty()
            && self.partbounds.is_empty()
            && self.partparents.is_empty()
            && self.partchildren.is_empty()
            && self.partbases.is_empty()
    }

    /// All table names (parents and children) referenced by this overlay.
    pub fn touched_tables(&self) -> Vec<String> {
        let mut out: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        out.extend(self.partkeys.keys().cloned());
        out.extend(self.partbounds.keys().cloned());
        out.extend(self.partparents.keys().cloned());
        for p in self.partparents.values().flatten() {
            out.insert(p.clone());
        }
        for (p, children) in &self.partchildren {
            out.insert(p.clone());
            out.extend(children.iter().cloned());
        }
        out.extend(self.partbases.keys().cloned());
        out.into_iter().collect()
    }
}

/// Load all `bmeta:{level}:part*` entries for `level`.
pub fn load_branch_partition_overlay(engine: &StorageEngine, level: u64) -> Result<BranchPartitionOverlay> {
    let mut overlay = BranchPartitionOverlay::default();
    if !engine.has_partitions() {
        return Ok(overlay);
    }
    for (name, bytes) in engine.meta_blobs_with_prefix(&format!("bmeta:{level}:partkey:"))? {
        overlay.partkeys.insert(name.clone(), decode_opt_key_record(&bytes, &name)?);
    }
    for (name, bytes) in engine.meta_blobs_with_prefix(&format!("bmeta:{level}:partbound:"))? {
        overlay.partbounds.insert(name.clone(), decode_opt_bound(&bytes, &name)?);
    }
    for (name, bytes) in engine.meta_blobs_with_prefix(&format!("bmeta:{level}:partparent:"))? {
        let parent: Option<String> = bincode::deserialize(&bytes).map_err(|e| {
            Error::storage(format!(
                "branch partition-parent record of \"{name}\" does not decode: {e}"
            ))
        })?;
        overlay.partparents.insert(name, parent);
    }
    for (name, bytes) in engine.meta_blobs_with_prefix(&format!("bmeta:{level}:partchild:"))? {
        let children: Vec<String> = bincode::deserialize(&bytes).map_err(|e| {
            Error::storage(format!(
                "branch partition-child record of \"{name}\" does not decode: {e}"
            ))
        })?;
        overlay.partchildren.insert(name, children);
    }
    for (name, bytes) in engine.meta_blobs_with_prefix(&format!("bmeta:{level}:partbase:"))? {
        let fp: u64 = bincode::deserialize(&bytes).map_err(|e| {
            Error::storage(format!(
                "branch partition-base record of \"{name}\" does not decode: {e}"
            ))
        })?;
        overlay.partbases.insert(name, fp);
    }
    Ok(overlay)
}

/// Apply `main`-side deletion of a parent table's `meta:partkey:` and `meta:partchild:` records.
pub fn stage_main_key_record_delete(parent: &str, ddl: &mut DdlBatch<'_>) {
    ddl.delete(key_record_key(parent));
    ddl.delete(children_key(parent));
    publish_on_commit(ddl);
}

/// Apply `main`-side deletion of a child table's `meta:partparent:` and `meta:partbound:` records.
pub fn stage_main_child_links_delete(child: &str, ddl: &mut DdlBatch<'_>) {
    ddl.delete(parent_key(child));
    ddl.delete(bound_record_key(child));
    publish_on_commit(ddl);
}

/// Apply `main`-side replacement of a parent table's `meta:partchild:` list.
pub fn stage_main_child_list(parent: &str, children: &[String], ddl: &mut DdlBatch<'_>) -> Result<()> {
    if children.is_empty() {
        ddl.delete(children_key(parent));
    } else {
        let bytes =
            bincode::serialize(children).map_err(|e| Error::storage(format!("partition-child record: {e}")))?;
        ddl.put(children_key(parent), &bytes)?;
    }
    publish_on_commit(ddl);
    Ok(())
}

/// Apply `main`-side child link and bound record (used by `MERGE BRANCH` replay).
pub fn stage_main_child_link_and_bound(
    parent: &str,
    child: &str,
    bound_sql: &str,
    ddl: &mut DdlBatch<'_>,
) -> Result<()> {
    let link = bincode::serialize(parent).map_err(|e| Error::storage(format!("partition-parent record: {e}")))?;
    ddl.put(parent_key(child), &link)?;
    ddl.put(bound_record_key(child), &encode(&bound_sql.to_string(), "bound")?)?;
    publish_on_commit(ddl);
    Ok(())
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

/// The partitions of `name` at every level, those with partitions of their own included.
pub fn tables_below(engine: &StorageEngine, name: &str) -> Result<Vec<String>> {
    let mut below = Vec::new();
    let mut next = vec![name.to_string()];
    while let Some(table) = next.pop() {
        if let Some(partitioned) = partitioned_table(engine, &table)? {
            for partition in &partitioned.partitions {
                below.push(partition.name.clone());
                next.push(partition.name.clone());
            }
        }
    }
    Ok(below)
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
    let mut columns: Vec<String> = if parent_key.strategy == PartitionStrategy::Reference {
        Vec::new()
    } else {
        parent_key.referenced_columns()
    };
    let mut current = parent.to_string();
    for _ in 0..64 {
        let Some(above) = parent_of(engine, &current)? else {
            break;
        };
        if let Some(table) = partitioned_table(engine, &above)? {
            if table.key.strategy != PartitionStrategy::Reference {
                for column in table.key.referenced_columns() {
                    if !columns.iter().any(|c| c.eq_ignore_ascii_case(&column)) {
                        columns.push(column);
                    }
                }
            }
        }
        current = above;
    }
    Ok(columns)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::sql::partition::{IntervalStep, PartitionKeyElem, VectorMetric};

    #[test]
    fn key_record_golden_v1_through_v5_and_strategy_discriminants() {
        const GOLDEN_V1: &[u8] = &[
            0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x74, 0x73, 0x00,
        ];
        const GOLDEN_V2: &[u8] = &[
            0x02, 0x02, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x6b, 0x01, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x6b, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00,
            0x00,
        ];
        const GOLDEN_OPT_V2: &[u8] = &[
            0x02, 0x01, 0x02, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x6b, 0x01,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x6b, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x00,
            0x00, 0x00,
        ];
        const GOLDEN_V3: &[u8] = &[
            0x03, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x74, 0x73, 0x01,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x74, 0x73, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x80, 0x51, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        const GOLDEN_OPT_V3: &[u8] = &[
            0x03, 0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x74, 0x73,
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x74, 0x73, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x80, 0x51, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        const GOLDEN_V4: &[u8] = &[
            0x04, 0x03, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x65, 0x6d, 0x62,
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x03, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x65, 0x6d, 0x62, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x03, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x65, 0x6d, 0x62, 0x01, 0x00, 0x00, 0x00, 0x04, 0x00,
            0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x01, 0xe8, 0x03, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x01, 0x00, 0x00,
        ];
        const GOLDEN_OPT_V4: &[u8] = &[
            0x04, 0x01, 0x03, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x65, 0x6d,
            0x62, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x03, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x65, 0x6d, 0x62, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x03, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x65, 0x6d, 0x62, 0x01, 0x00, 0x00, 0x00, 0x04,
            0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x01, 0xe8, 0x03, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00,
        ];
        const GOLDEN_V5_RANGE: &[u8] = &[
            0x05, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x74, 0x73, 0x01,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x74, 0x73, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        const GOLDEN_V5_HILBERT: &[u8] = &[
            0x05, 0x05, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x61, 0x01, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x62, 0x02, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x61, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x62, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x01, 0xa0, 0x86, 0x01, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00,
        ];
        const GOLDEN_V5_ZORDER: &[u8] = &[
            0x05, 0x06, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x61, 0x01, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x62, 0x02, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x61, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x62, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x01, 0x50, 0xc3, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00,
        ];
        const GOLDEN_V5_COMMUNITY: &[u8] = &[
            0x05, 0x07, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x65, 0x6e, 0x74,
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x03, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x65, 0x6e, 0x74, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x03,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x65, 0x6e, 0x74, 0x08, 0x00,
            0x00, 0x00, 0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x65, 0x64,
            0x67, 0x65, 0x73, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x73,
            0x72, 0x63, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x64, 0x73,
            0x74, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x77,
        ];

        assert_eq!(decode_key_record(GOLDEN_V1, "t").unwrap().key.strategy, PartitionStrategy::Range);
        let expected_v2 = PartitionKeyRecord {
            key: PartitionKey {
                strategy: PartitionStrategy::Hash,
                columns: vec!["k".to_string()],
                elems: vec![PartitionKeyElem::plain("k")],
            },
            unrouted_rows: true,
            hash_mode: PartitionHashMode::Postgres,
            auto_spec: None,
            vector_spec: None,
            vector_subpartition: None,
            reference_spec: None,
            curve_spec: None,
            community_spec: None,
        };
        assert_eq!(decode_key_record(GOLDEN_V2, "t").unwrap(), expected_v2);
        assert_eq!(decode_opt_key_record(GOLDEN_OPT_V2, "t").unwrap(), Some(expected_v2));

        let expected_v3 = PartitionKeyRecord {
            key: PartitionKey {
                strategy: PartitionStrategy::Range,
                columns: vec!["ts".to_string()],
                elems: vec![PartitionKeyElem::plain("ts")],
            },
            unrouted_rows: false,
            hash_mode: PartitionHashMode::HeliosV1,
            auto_spec: Some(PartitionAutoSpec::Interval {
                step: IntervalStep::Seconds(86_400),
            }),
            vector_spec: None,
            vector_subpartition: None,
            reference_spec: None,
            curve_spec: None,
            community_spec: None,
        };
        assert_eq!(decode_key_record(GOLDEN_V3, "t").unwrap(), expected_v3);
        assert_eq!(decode_opt_key_record(GOLDEN_OPT_V3, "t").unwrap(), Some(expected_v3));

        let expected_v4 = PartitionKeyRecord {
            key: PartitionKey {
                strategy: PartitionStrategy::Vector,
                columns: vec!["emb".to_string()],
                elems: vec![PartitionKeyElem::plain("emb")],
            },
            unrouted_rows: false,
            hash_mode: PartitionHashMode::HeliosV1,
            auto_spec: None,
            vector_spec: Some(VectorPartitionSpec {
                column: "emb".to_string(),
                metric: VectorMetric::L2,
                clusters: 4,
                nprobe_default: 2,
                auto_split_rows: Some(1_000),
                boundary_replication: 1,
            }),
            vector_subpartition: None,
            reference_spec: None,
            curve_spec: None,
            community_spec: None,
        };
        assert_eq!(decode_key_record(GOLDEN_V4, "t").unwrap(), expected_v4);
        assert_eq!(decode_opt_key_record(GOLDEN_OPT_V4, "t").unwrap(), Some(expected_v4));
        assert_eq!(decode_opt_key_record(&[4, 0], "t").unwrap(), None);
        assert_eq!(decode_opt_key_record(&[5, 0], "t").unwrap(), None);

        let v5_range = PartitionKeyRecord {
            key: PartitionKey {
                strategy: PartitionStrategy::Range,
                columns: vec!["ts".to_string()],
                elems: vec![PartitionKeyElem::plain("ts")],
            },
            unrouted_rows: false,
            hash_mode: PartitionHashMode::HeliosV1,
            auto_spec: None,
            vector_spec: None,
            vector_subpartition: None,
            reference_spec: None,
            curve_spec: None,
            community_spec: None,
        };
        let v5_hilbert = PartitionKeyRecord {
            key: PartitionKey {
                strategy: PartitionStrategy::Hilbert,
                columns: vec!["a".to_string(), "b".to_string()],
                elems: vec![PartitionKeyElem::plain("a"), PartitionKeyElem::plain("b")],
            },
            unrouted_rows: false,
            hash_mode: PartitionHashMode::HeliosV1,
            auto_spec: None,
            vector_spec: None,
            vector_subpartition: None,
            reference_spec: None,
            curve_spec: Some(CurveSpec {
                auto_split_rows: 100_000,
            }),
            community_spec: None,
        };
        let v5_zorder = PartitionKeyRecord {
            key: PartitionKey {
                strategy: PartitionStrategy::Zorder,
                columns: vec!["a".to_string(), "b".to_string()],
                elems: vec![PartitionKeyElem::plain("a"), PartitionKeyElem::plain("b")],
            },
            unrouted_rows: false,
            hash_mode: PartitionHashMode::HeliosV1,
            auto_spec: None,
            vector_spec: None,
            vector_subpartition: None,
            reference_spec: None,
            curve_spec: Some(CurveSpec {
                auto_split_rows: 50_000,
            }),
            community_spec: None,
        };
        let v5_community = PartitionKeyRecord {
            key: PartitionKey {
                strategy: PartitionStrategy::Community,
                columns: vec!["ent".to_string()],
                elems: vec![PartitionKeyElem::plain("ent")],
            },
            unrouted_rows: false,
            hash_mode: PartitionHashMode::HeliosV1,
            auto_spec: None,
            vector_spec: None,
            vector_subpartition: None,
            reference_spec: None,
            curve_spec: None,
            community_spec: Some(CommunityPartitionSpec {
                column: "ent".to_string(),
                partitions: 8,
                edges: "edges".to_string(),
                from: "src".to_string(),
                to: "dst".to_string(),
                weight: Some("w".to_string()),
            }),
        };

        for (rec, golden) in [
            (&v5_range, GOLDEN_V5_RANGE),
            (&v5_hilbert, GOLDEN_V5_HILBERT),
            (&v5_zorder, GOLDEN_V5_ZORDER),
            (&v5_community, GOLDEN_V5_COMMUNITY),
        ] {
            let enc = encode_key_record(rec).unwrap();
            assert_eq!(enc.as_slice(), golden);
            assert_eq!(&decode_key_record(&enc, "t").unwrap(), rec);
            let opt_enc = encode_opt_key_record(Some(rec)).unwrap();
            assert_eq!(decode_opt_key_record(&opt_enc, "t").unwrap(), Some(rec.clone()));
        }
    }

    #[test]
    fn r1_shares_key_and_placed_by_truth_table() {
        let make_table = |strategy: PartitionStrategy,
                          cols: Vec<&str>,
                          is_all_plain_cols: bool,
                          placing: Option<Vec<&str>>,
                          has_reference_key: bool| {
            PartitionedTable {
                name: "t".to_string(),
                key: PartitionKey {
                    strategy,
                    columns: cols.iter().map(|s| (*s).to_string()).collect(),
                    elems: cols.iter().map(|s| PartitionKeyElem::plain(*s)).collect(),
                },
                hash_mode: PartitionHashMode::HeliosV1,
                is_all_plain_cols,
                key_exprs: Vec::new(),
                key_transforms: Vec::new(),
                placing: placing.map(|v| v.into_iter().map(str::to_string).collect()),
                key_collations: Vec::new(),
                key_types: Vec::new(),
                key_indices: Vec::new(),
                unrouted_rows: false,
                partitions: Vec::new(),
                auto_spec: None,
                vector_spec: (strategy == PartitionStrategy::Vector).then(|| VectorPartitionSpec {
                    column: "emb".to_string(),
                    metric: VectorMetric::L2,
                    clusters: 4,
                    nprobe_default: 2,
                    auto_split_rows: None,
                    boundary_replication: 0,
                }),
                vector_subpartition: None,
                reference_spec: (strategy == PartitionStrategy::Reference).then(|| ReferencePartitionSpec {
                    fk_name: "fk_p".to_string(),
                    parent_table: "p".to_string(),
                    fk_columns: vec!["pid".to_string()],
                    ref_columns: vec!["id".to_string()],
                }),
                curve_spec: None,
                community_spec: None,
                centroids: None,
                curve_layout: None,
                community: None,
                referenced: false,
                has_reference_key,
            }
        };

        let s = |xs: &[&str]| xs.iter().map(|x| (*x).to_string()).collect::<Vec<_>>();

        // Plain Range without reference child
        let plain = make_table(PartitionStrategy::Range, vec!["ts"], true, None, false);
        assert_eq!(plain.placed_by(), None);
        assert!(!plain.shares_key(&s(&["id"])));
        assert!(!plain.key_came_with_a_reference(&s(&["id"])));

        // Plain Range with reference child
        let ref_parent = make_table(PartitionStrategy::Range, vec!["ts"], true, None, true);
        assert_eq!(ref_parent.placed_by(), Some(s(&["ts"]).as_slice()));
        assert!(ref_parent.shares_key(&s(&["id"])));
        assert!(ref_parent.key_came_with_a_reference(&s(&["id"])));
        assert!(!ref_parent.shares_key(&s(&["ts", "id"])));

        // Part A transform with reference child: placing takes precedence over key.columns
        let xform = make_table(PartitionStrategy::Range, vec![""], false, Some(vec!["ts"]), true);
        assert_eq!(xform.placed_by(), Some(s(&["ts"]).as_slice()));
        assert!(xform.shares_key(&s(&["id"])));
        assert!(!xform.shares_key(&s(&["ts", "id"])));
        assert!(!xform.key_came_with_a_reference(&s(&["id"])));

        // R-1: moves_rows_itself() kinds ALWAYS share keys, even when key contains all placing cols
        for (strategy, cols) in [
            (PartitionStrategy::Vector, vec!["emb"]),
            (PartitionStrategy::Hilbert, vec!["tenant", "ts"]),
            (PartitionStrategy::Zorder, vec!["tenant", "ts"]),
            (PartitionStrategy::Community, vec!["ent"]),
        ] {
            let tbl = make_table(strategy, cols.clone(), true, None, false);
            assert!(tbl.moves_rows_itself());
            assert!(tbl.shares_key(&s(&["id"])));
            assert!(tbl.shares_key(&s(&cols)));
            assert!(!tbl.key_came_with_a_reference(&s(&["id"])));
        }

        // Reference child: shares_key only when unique key omits fk_columns
        let ref_child = make_table(PartitionStrategy::Reference, vec!["fk_p"], true, None, false);
        assert!(!ref_child.moves_rows_itself());
        assert!(ref_child.shares_key(&s(&["id"])));
        assert!(!ref_child.shares_key(&s(&["pid", "id"])));
        assert!(!ref_child.key_came_with_a_reference(&s(&["id"])));
    }

    #[test]
    fn curve_layout_byte2_round_trip() {
        let engine = StorageEngine::open_in_memory(&crate::Config::in_memory()).unwrap();
        let mut layout = CurveLayout::initial(CurveKind::Hilbert, 2);
        layout.split_cluster_by_value(
            0,
            0,
            crate::storage::partition_curve::Cut {
                value: KeyDatum::Numeric(rust_decimal::Decimal::new(125, 2)),
                after: false,
            },
            1,
            true,
        );
        let mut ddl = DdlBatch::new(&engine);
        stage_curve_layout("public.t", Some(&layout), &mut ddl).unwrap();
        ddl.commit().unwrap().wait_replicated();

        let loaded = curve_layout(&engine, "public.t").unwrap().unwrap();
        assert_eq!(loaded, layout);

        let raw = engine.get(&centroids_key("public.t")).unwrap().unwrap();
        assert_eq!(raw.first(), Some(&CENTROID_KIND_CURVE));
        let mut ddl2 = DdlBatch::new(&engine);
        stage_dumped_record("public.t2", "centroids", &raw, &mut ddl2).unwrap();
        ddl2.commit().unwrap().wait_replicated();
        assert_eq!(curve_layout(&engine, "public.t2").unwrap().unwrap(), layout);
    }
}
