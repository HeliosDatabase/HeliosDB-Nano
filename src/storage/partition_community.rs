//! Storage layer for `PARTITION BY COMMUNITY`: durable placement heads,
//! external hash-to-partition maps, pruning, active-rebalance registry, and
//! orphan map garbage collection.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;
use rocksdb::ReadOptions;
use serde::{Deserialize, Serialize};

use super::partition_catalog::{self as catalog, PartitionedTable};
use super::{ddl_journal, DdlBatch, StorageEngine};
use crate::sql::partition::{partition_hash, KeyDatum, KeyPoints, PartitionBound};
use crate::{Error, Result};

/// RocksDB key prefix for external community placement map entries:
/// `partmap:<map_id_16hex>:<entity_hash_16hex> -> u32 LE`.
pub const PARTMAP_PREFIX: &[u8] = b"partmap:";

const RECORD_VERSION_V1: u8 = 1;
const MAP_WRITE_BATCH_SIZE: usize = 10_000;
const ORPHAN_DELETE_BATCH_SIZE: usize = 10_000;
const TICK_MASK: usize = 1023;

type FailpointFn = Arc<dyn Fn(&str) -> Result<()> + Send + Sync>;

struct FailpointRegistry {
    global: Option<FailpointFn>,
    scoped: Vec<(u64, FailpointFn)>,
}

static FAILPOINT_ACTIVE: AtomicBool = AtomicBool::new(false);
static FAILPOINT_REGISTRY: Mutex<FailpointRegistry> = Mutex::new(FailpointRegistry {
    global: None,
    scoped: Vec::new(),
});

/// Install or clear an in-process diagnostic hook invoked at `REBALANCE` / `settle_placement` stages.
#[doc(hidden)]
pub fn set_test_failpoint(hook: Option<Arc<dyn Fn(&str) -> Result<()> + Send + Sync>>) {
    let mut reg = FAILPOINT_REGISTRY.lock();
    reg.global = hook;
    FAILPOINT_ACTIVE.store(reg.global.is_some() || !reg.scoped.is_empty(), Ordering::Release);
}

/// Install or clear a diagnostic hook scoped to one [`StorageEngine::instance_id`].
#[doc(hidden)]
pub fn set_test_failpoint_for(
    instance_id: u64,
    hook: Option<Arc<dyn Fn(&str) -> Result<()> + Send + Sync>>,
) {
    let mut reg = FAILPOINT_REGISTRY.lock();
    reg.scoped.retain(|(id, _)| *id != instance_id);
    if let Some(f) = hook {
        reg.scoped.push((instance_id, f));
    }
    FAILPOINT_ACTIVE.store(reg.global.is_some() || !reg.scoped.is_empty(), Ordering::Release);
}

/// Invoke any active diagnostic failpoint for `instance_id` (`1` atomic load on the hot path).
#[inline]
pub(crate) fn hit_failpoint_for(instance_id: u64, stage: &str) -> Result<()> {
    if !FAILPOINT_ACTIVE.load(Ordering::Acquire) {
        return Ok(());
    }
    let (scoped, global) = {
        let reg = FAILPOINT_REGISTRY.lock();
        let scoped = reg
            .scoped
            .iter()
            .find(|(id, _)| *id == instance_id)
            .map(|(_, f)| Arc::clone(f));
        let global = reg.global.clone();
        (scoped, global)
    };
    if let Some(f) = scoped {
        f(stage)?;
    }
    if let Some(f) = global {
        f(stage)?;
    }
    Ok(())
}

/// Summary statistics of the last completed (or no-op) `REBALANCE PARTITIONS` run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CommunityRun {
    /// `"LEIDEN"` or `"LABEL_PROPAGATION"`.
    pub algorithm: String,
    /// Completion timestamp in Unix microseconds.
    pub finished_at: i64,
    /// Distinct graph nodes clustered.
    pub nodes: u64,
    /// Deduplicated undirected edges clustered.
    pub edges: u64,
    /// Final connected communities before packing.
    pub communities: u32,
    /// Modularity of the clustered graph.
    pub modularity: f64,
    /// Edge-weight cut share before packing (`0.0..=1.0`).
    pub cut_before: f64,
    /// Edge-weight cut share after packing (`0.0..=1.0`).
    pub cut_after: f64,
    /// Total rows relocated by this run.
    pub rows_moved: u64,
}

/// Durable placement head stored at `meta:partcomm:<table>`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CommunityHead {
    /// Monotonically incremented on every publish or stray arrival.
    pub version: u64,
    /// Active `partmap:` id (`0` = no map, hash homes only).
    pub map: u64,
    /// Prior map id while `unsettled` is non-empty (`Some(0)` if prior was hash-placed; `None` when settled).
    pub prev_map: Option<u64>,
    /// Partition count used by `prev_map` (handles `S-29` `PARTITIONS m` resize).
    pub prev_partitions: u32,
    /// Sorted partition ids that may currently hold rows belonging elsewhere.
    pub unsettled: Vec<u32>,
    /// Subset of `unsettled` not bounded by `prev_map` (merge/restore/interrupted double-rebalance).
    pub strays: Vec<u32>,
    /// Engine timestamp recorded after a partition leaves `unsettled`.
    pub settled_at: u64,
    /// Stored `partmap:` entry count per partition (`len == partitions`).
    pub entities: Vec<u64>,
    /// Statistics of the latest `REBALANCE PARTITIONS` run.
    pub last: Option<CommunityRun>,
}

impl CommunityHead {
    /// True when no partition holds unsettled rows.
    pub fn is_settled(&self) -> bool {
        self.unsettled.is_empty()
    }

    /// Default hash-home partition id for `hash` over `partitions`.
    #[inline]
    pub fn hash_home(hash: u64, partitions: u32) -> u32 {
        (hash % u64::from(partitions.max(1))) as u32
    }

    /// Lookup `hash` inside `map_id`, falling back to `hash_home(hash, partitions)`.
    pub fn home_in(engine: &StorageEngine, map_id: u64, hash: u64, partitions: u32) -> Result<u32> {
        let fallback = Self::hash_home(hash, partitions);
        if map_id == 0 {
            return Ok(fallback);
        }
        match map_lookup(engine, map_id, hash)? {
            Some(p) if p < partitions => Ok(p),
            _ => Ok(fallback),
        }
    }

    /// Home partition id of `hash` under the active map.
    pub fn home(&self, engine: &StorageEngine, hash: u64, partitions: u32) -> Result<u32> {
        Self::home_in(engine, self.map, hash, partitions)
    }

    /// Home partition id of `hash` under `prev_map` (`None` when `prev_map` is `None`).
    pub fn prev_home(&self, engine: &StorageEngine, hash: u64, partitions: u32) -> Result<Option<u32>> {
        let Some(pm) = self.prev_map else {
            return Ok(None);
        };
        let prev_n = if self.prev_partitions > 0 {
            self.prev_partitions
        } else {
            partitions
        };
        Self::home_in(engine, pm, hash, prev_n).map(Some)
    }

    /// Mark `ids` as unsettled strays (used by `MERGE BRANCH` and binary restore).
    pub fn mark_strays(&mut self, ids: &[u32]) {
        self.version = self.version.saturating_add(1);
        for &id in ids {
            if !self.unsettled.contains(&id) {
                self.unsettled.push(id);
            }
            if !self.strays.contains(&id) {
                self.strays.push(id);
            }
        }
        self.unsettled.sort_unstable();
        self.strays.sort_unstable();
    }

    /// Transition `head` to `new_map` for a `REBALANCE` Phase 5 publish.
    pub fn publish_map(
        &mut self,
        new_map: u64,
        old_partitions: u32,
        new_partitions: u32,
        entities: Vec<u64>,
        run: CommunityRun,
    ) {
        if !self.unsettled.is_empty() && self.prev_map.is_some() {
            for &id in &self.unsettled {
                if !self.strays.contains(&id) {
                    self.strays.push(id);
                }
            }
            self.strays.sort_unstable();
        } else if self.unsettled.is_empty() {
            self.strays.clear();
        }
        self.prev_map = Some(self.map);
        self.prev_partitions = old_partitions;
        self.map = new_map;
        self.version = self.version.saturating_add(1);
        self.unsettled = (0..old_partitions.max(new_partitions)).collect();
        self.entities = entities;
        self.last = Some(run);
    }

    /// Remove cleaned partition ids from `unsettled` and `strays` and advance `settled_at`.
    pub fn mark_clean(&mut self, clean: &[u32], settled_at: u64) {
        self.unsettled.retain(|id| !clean.contains(id));
        self.strays.retain(|id| !clean.contains(id));
        self.settled_at = self.settled_at.max(settled_at);
        if self.unsettled.is_empty() {
            self.prev_map = None;
            self.prev_partitions = 0;
            self.strays.clear();
        }
    }
}

/// Serialize a [`CommunityHead`] with its version tag.
pub fn encode_head(head: &CommunityHead) -> Result<Vec<u8>> {
    let mut out = vec![RECORD_VERSION_V1];
    out.extend(
        bincode::serialize(head)
            .map_err(|e| Error::storage(format!("community head record does not encode: {e}")))?,
    );
    Ok(out)
}

/// Decode a [`CommunityHead`] from a version-tagged blob.
pub fn decode_head(bytes: &[u8], table: &str) -> Result<CommunityHead> {
    match bytes.split_first() {
        Some((&RECORD_VERSION_V1, body)) => bincode::deserialize(body).map_err(|e| {
            Error::storage(format!(
                "community head record of \"{table}\" does not decode: {e}"
            ))
        }),
        Some((version, _)) => Err(Error::storage(format!(
            "community head record of \"{table}\" has version {version}, which this build does not read"
        ))),
        None => Err(Error::storage(format!(
            "community head record of \"{table}\" is empty"
        ))),
    }
}

/// Progress snapshot for an active `REBALANCE PARTITIONS` command (shown in `hdb_community_rebalance`).
#[derive(Debug, Clone)]
pub struct ActiveRebalanceInfo {
    pub phase: &'static str,
    pub algorithm: String,
    pub edges_read: u64,
    pub rows_moved: u64,
    pub nodes: u64,
    pub edges: u64,
}

/// Per-engine in-memory registry for active `REBALANCE` runs, active map writers (`S-11`),
/// and cancelled runs (`S-10`).
#[derive(Default)]
pub struct CommunityRebalanceRegistry {
    active: Mutex<HashMap<String, ActiveRebalanceInfo>>,
    writing_maps: Mutex<HashSet<u64>>,
    cancelled: Mutex<HashSet<String>>,
}

/// RAII guard removing `map_id` from `writing_maps` on drop (`S-11`).
pub struct MapWriteGuard<'a> {
    registry: &'a CommunityRebalanceRegistry,
    map_id: u64,
}

impl Drop for MapWriteGuard<'_> {
    fn drop(&mut self) {
        self.registry.writing_maps.lock().remove(&self.map_id);
    }
}

/// RAII guard removing `table` from `active` on drop.
pub struct ActiveRebalanceGuard<'a> {
    registry: &'a CommunityRebalanceRegistry,
    table: String,
}

impl Drop for ActiveRebalanceGuard<'_> {
    fn drop(&mut self) {
        self.registry.active.lock().remove(&self.table);
    }
}

impl CommunityRebalanceRegistry {
    /// Allocate a fresh non-zero map id under the `writing_maps` lock (`S-11`).
    pub fn allocate_map_id(&self, engine: &StorageEngine) -> (u64, MapWriteGuard<'_>) {
        let mut writing = self.writing_maps.lock();
        let mut id = engine.next_timestamp().max(1);
        while writing.contains(&id) {
            id = engine.next_timestamp().max(1);
        }
        writing.insert(id);
        (
            id,
            MapWriteGuard {
                registry: self,
                map_id: id,
            },
        )
    }

    /// Snapshot of map ids currently being written by any REBALANCE or restore.
    pub fn writing_maps_snapshot(&self) -> HashSet<u64> {
        self.writing_maps.lock().clone()
    }

    /// Register an active REBALANCE on `table`, refusing concurrent runs with `55006`.
    pub fn begin_rebalance(&self, table: &str, algorithm: &str) -> Result<ActiveRebalanceGuard<'_>> {
        let mut active = self.active.lock();
        if active.contains_key(table) {
            return Err(Error::sql_state(
                "55006",
                format!(
                    "REBALANCE PARTITIONS is already running on \"{}\"",
                    table.rsplit('.').next().unwrap_or(table)
                ),
            ));
        }
        active.insert(
            table.to_string(),
            ActiveRebalanceInfo {
                phase: "reading",
                algorithm: algorithm.to_string(),
                edges_read: 0,
                rows_moved: 0,
                nodes: 0,
                edges: 0,
            },
        );
        self.cancelled.lock().remove(table);
        Ok(ActiveRebalanceGuard {
            registry: self,
            table: table.to_string(),
        })
    }

    /// Update fields of the active REBALANCE status for `table`.
    pub fn update(&self, table: &str, f: impl FnOnce(&mut ActiveRebalanceInfo)) {
        if let Some(info) = self.active.lock().get_mut(table) {
            f(info);
        }
    }

    /// Current active status of `table`, if running.
    pub fn active_snapshot(&self, table: &str) -> Option<ActiveRebalanceInfo> {
        self.active.lock().get(table).cloned()
    }

    /// True if `REBALANCE PARTITIONS` is currently active on `table`.
    pub fn is_active(&self, table: &str) -> bool {
        self.active.lock().contains_key(table)
    }

    /// Record that `REBALANCE` on `table` was cancelled/timed out (`S-10`).
    pub fn mark_cancelled(&self, table: &str) {
        self.cancelled.lock().insert(table.to_string());
    }

    /// Clear cancelled flag for `table`.
    pub fn clear_cancelled(&self, table: &str) {
        self.cancelled.lock().remove(table);
    }

    /// True when the latest `REBALANCE` on `table` was cancelled/timed out (`S-10`).
    pub fn is_cancelled(&self, table: &str) -> bool {
        self.cancelled.lock().contains(table)
    }
}

/// Key for one external map entry: `partmap:<map_id_16hex>:<hash_16hex>`.
pub fn map_entry_key(map_id: u64, hash: u64) -> Vec<u8> {
    format!("partmap:{map_id:016x}:{hash:016x}").into_bytes()
}

/// Prefix matching every entry of `map_id`.
pub fn map_prefix(map_id: u64) -> Vec<u8> {
    format!("partmap:{map_id:016x}:").into_bytes()
}

/// Parse `partmap:<map_id_16hex>:<hash_16hex>` into `(map_id, hash)`.
pub fn parse_map_key(key: &[u8]) -> Option<(u64, u64)> {
    let text = std::str::from_utf8(key).ok()?;
    let rest = text.strip_prefix("partmap:")?;
    let (map_hex, hash_hex) = rest.split_once(':')?;
    if map_hex.len() != 16 || hash_hex.len() != 16 {
        return None;
    }
    let map_id = u64::from_str_radix(map_hex, 16).ok()?;
    let hash = u64::from_str_radix(hash_hex, 16).ok()?;
    Some((map_id, hash))
}

fn decode_u32_le(bytes: &[u8]) -> Result<u32> {
    let arr: [u8; 4] = bytes
        .try_into()
        .map_err(|_| Error::storage("invalid community map entry length"))?;
    Ok(u32::from_le_bytes(arr))
}

/// Point lookup of `hash` inside `map_id`.
pub fn map_lookup(engine: &StorageEngine, map_id: u64, hash: u64) -> Result<Option<u32>> {
    if map_id == 0 {
        return Ok(None);
    }
    let key = map_entry_key(map_id, hash);
    engine.get_committed_pinned_with(&key, decode_u32_le)
}

/// Persist `entries` (sorted by `hash`) under `map_id` in `10,000`-key batches inside
/// `ddl_journal::unbound()`, storing only entries where `home != hash_home(hash, partitions)`.
/// Returns stored entry counts per partition `0..partitions`.
pub fn write_map(
    engine: &StorageEngine,
    map_id: u64,
    entries: &[(u64, u32)],
    partitions: u32,
    mut tick: impl FnMut() -> Result<()>,
) -> Result<Vec<u64>> {
    let n = partitions.max(1) as usize;
    let mut entities = vec![0_u64; n];
    let _unbound = ddl_journal::unbound();
    let mut batch = DdlBatch::new(engine);
    let mut in_batch = 0_usize;

    for (idx, &(hash, home)) in entries.iter().enumerate() {
        if (idx & TICK_MASK) == 0 {
            tick()?;
        }
        if home >= partitions || home == CommunityHead::hash_home(hash, partitions) {
            continue;
        }
        if let Some(slot) = entities.get_mut(home as usize) {
            *slot = slot.saturating_add(1);
        }
        batch.put(map_entry_key(map_id, hash), &home.to_le_bytes())?;
        in_batch += 1;
        if in_batch >= MAP_WRITE_BATCH_SIZE {
            batch.commit()?.wait_replicated();
            tick()?;
            batch = DdlBatch::new(engine);
            in_batch = 0;
        }
    }
    if in_batch > 0 {
        batch.commit()?.wait_replicated();
    }
    Ok(entities)
}

/// Scan all stored `(hash, home)` entries of `map_id` (used by binary dump).
pub fn scan_map(engine: &StorageEngine, map_id: u64) -> Result<Vec<(u64, u32)>> {
    if map_id == 0 {
        return Ok(Vec::new());
    }
    let prefix = map_prefix(map_id);
    let mut options = ReadOptions::default();
    options.set_total_order_seek(true);
    let mut iter = engine.db.raw_iterator_opt(options);
    iter.seek(&prefix);
    let mut out = Vec::new();
    while let (Some(key), Some(val)) = (iter.key(), iter.value()) {
        if !key.starts_with(&prefix) {
            break;
        }
        if let Some((_, hash)) = parse_map_key(key) {
            let decoded = engine.decode_stored_ref(key, val)?;
            let home = decode_u32_le(decoded.as_ref())?;
            out.push((hash, home));
        }
        iter.next();
    }
    iter.status()
        .map_err(|e| Error::storage(format!("community map scan failed: {e}")))?;
    Ok(out)
}

/// Stream-compare stored map `map_id` against `proposed` (sorted ascending by `hash`)
/// without materializing the old map in memory.
pub fn map_equals(
    engine: &StorageEngine,
    map_id: u64,
    proposed: &[(u64, u32)],
    partitions: u32,
) -> Result<bool> {
    let mut prop_iter = proposed
        .iter()
        .copied()
        .filter(|&(hash, home)| home < partitions && home != CommunityHead::hash_home(hash, partitions));
    if map_id == 0 {
        return Ok(prop_iter.next().is_none());
    }
    let prefix = map_prefix(map_id);
    let mut options = ReadOptions::default();
    options.set_total_order_seek(true);
    let mut iter = engine.db.raw_iterator_opt(options);
    iter.seek(&prefix);
    while let (Some(key), Some(val)) = (iter.key(), iter.value()) {
        if !key.starts_with(&prefix) {
            break;
        }
        let Some((_, hash)) = parse_map_key(key) else {
            iter.next();
            continue;
        };
        let decoded = engine.decode_stored_ref(key, val)?;
        let home = decode_u32_le(decoded.as_ref())?;
        if prop_iter.next() != Some((hash, home)) {
            return Ok(false);
        }
        iter.next();
    }
    iter.status()
        .map_err(|e| Error::storage(format!("community map compare failed: {e}")))?;
    Ok(prop_iter.next().is_none())
}

/// Resolve the home partition id of `datum` under `head`.
pub fn home_of_datum(
    engine: &StorageEngine,
    head: &CommunityHead,
    datum: &KeyDatum,
    partitions: u32,
) -> Result<u32> {
    let hash = partition_hash(std::slice::from_ref(datum));
    head.home(engine, hash, partitions)
}

fn mark_partition_id(
    table: &PartitionedTable,
    target_id: u32,
    kept: &mut [bool],
    kept_count: &mut usize,
) {
    let pos = table.partitions.iter().position(
        |p| matches!(p.bound, PartitionBound::Community { id } if id == target_id),
    );
    if let Some(idx) = pos {
        if let Some(slot) = kept.get_mut(idx) {
            if !*slot {
                *slot = true;
                *kept_count += 1;
            }
        }
    }
}

/// Which partitions of `table` (`PARTITION BY COMMUNITY`) may hold rows matching `points` (`S-3`, `RS-9`, `S-24`).
pub fn keep(
    engine: &StorageEngine,
    table: &PartitionedTable,
    points: &KeyPoints,
    snapshot_ts: Option<u64>,
) -> Result<Vec<bool>> {
    let n = table.partitions.len();
    if n == 0 {
        return Ok(Vec::new());
    }
    let datums = match points {
        KeyPoints::Nothing => return Ok(vec![false; n]),
        KeyPoints::All => return Ok(vec![true; n]),
        KeyPoints::Points(pts) => {
            if pts.is_empty() {
                return Ok(vec![false; n]);
            }
            pts
        }
    };
    if engine.is_branch_active() {
        return Ok(vec![true; n]);
    }
    let part_count = table
        .community_spec
        .as_ref()
        .map_or(n as u32, |s| s.partitions.max(1));

    let mut head_owned: Option<CommunityHead> = None;
    for round in 0..3 {
        let head = match round {
            0 => match table.community.as_deref() {
                Some(h) => h,
                None => return Ok(vec![true; n]),
            },
            _ => match head_owned.as_ref() {
                Some(h) => h,
                None => return Ok(vec![true; n]),
            },
        };
        if snapshot_ts.is_some_and(|ts| ts < head.settled_at) {
            return Ok(vec![true; n]);
        }

        let mut kept = vec![false; n];
        let mut kept_count = 0_usize;

        for &id in &head.strays {
            mark_partition_id(table, id, &mut kept, &mut kept_count);
            if kept_count == n {
                return Ok(kept);
            }
        }

        for datum in datums {
            let h = partition_hash(std::slice::from_ref(datum));
            let p1 = head.home(engine, h, part_count)?;
            mark_partition_id(table, p1, &mut kept, &mut kept_count);
            if kept_count == n {
                return Ok(kept);
            }
            if let Some(p2) = head.prev_home(engine, h, part_count)? {
                mark_partition_id(table, p2, &mut kept, &mut kept_count);
                if kept_count == n {
                    return Ok(kept);
                }
            }
        }

        let fresh = catalog::community_head_uncached(engine, &table.name)?;
        if (fresh.version, fresh.map) == (head.version, head.map) {
            return Ok(kept);
        }
        head_owned = Some(fresh);
    }

    Ok(vec![true; n])
}

fn collect_live_community_maps(engine: &StorageEngine) -> Result<HashSet<u64>> {
    let mut live = HashSet::new();
    for (table, bytes) in engine.meta_blobs_with_prefix("meta:partcomm:")? {
        if let Ok(head) = decode_head(&bytes, &table) {
            if head.map != 0 {
                live.insert(head.map);
            }
            if let Some(pm) = head.prev_map.filter(|&pm| pm != 0) {
                live.insert(pm);
            }
        }
    }
    Ok(live)
}

/// Delete orphaned `partmap:` entries not referenced by any `CommunityHead` or active writer (`S-11`).
pub fn community_drop_orphans(engine: &StorageEngine) -> Result<u64> {
    if engine.is_physical_standby() {
        return Ok(0);
    }
    {
        let mut opts = ReadOptions::default();
        opts.set_total_order_seek(true);
        let mut probe = engine.db.raw_iterator_opt(opts);
        probe.seek(PARTMAP_PREFIX);
        if !probe.key().is_some_and(|k| k.starts_with(PARTMAP_PREFIX)) {
            probe
                .status()
                .map_err(|e| Error::storage(format!("orphan map probe failed: {e}")))?;
            return Ok(0);
        }
    }

    let ceiling = engine.next_timestamp();
    let active = engine.community_rebalance().writing_maps_snapshot();
    let live = collect_live_community_maps(engine)?;
    let _unbound = ddl_journal::unbound();

    let mut deleted = 0_u64;
    let mut seek_from = PARTMAP_PREFIX.to_vec();

    loop {
        let mut to_delete: Vec<Vec<u8>> = Vec::new();
        let mut next_seek: Option<Vec<u8>> = None;

        {
            let mut opts = ReadOptions::default();
            opts.set_total_order_seek(true);
            let mut iter = engine.db.raw_iterator_opt(opts);
            iter.seek(&seek_from);

            while let Some(key) = iter.key() {
                if !key.starts_with(PARTMAP_PREFIX) {
                    break;
                }
                let Some((map_id, _)) = parse_map_key(key) else {
                    iter.next();
                    continue;
                };
                if map_id >= ceiling || active.contains(&map_id) || live.contains(&map_id) {
                    if let Some(next_id) = map_id.checked_add(1) {
                        iter.seek(map_prefix(next_id));
                        continue;
                    }
                    break;
                }
                to_delete.push(key.to_vec());
                if to_delete.len() >= ORPHAN_DELETE_BATCH_SIZE {
                    iter.next();
                    next_seek = iter.key().filter(|k| k.starts_with(PARTMAP_PREFIX)).map(<[u8]>::to_vec);
                    break;
                }
                iter.next();
            }
            iter.status()
                .map_err(|e| Error::storage(format!("orphan map scan failed: {e}")))?;
        }

        if to_delete.is_empty() {
            break;
        }
        let mut batch = DdlBatch::new(engine);
        for k in &to_delete {
            batch.delete(k.clone());
        }
        batch.commit()?.wait_replicated();
        deleted = deleted.saturating_add(to_delete.len() as u64);
        match next_seek {
            Some(ns) => seek_from = ns,
            None => break,
        }
    }

    Ok(deleted)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use crate::EmbeddedDatabase;

    #[test]
    fn community_head_round_trip_and_state_transitions() {
        let mut head = CommunityHead {
            version: 1,
            map: 0,
            prev_map: None,
            prev_partitions: 0,
            unsettled: Vec::new(),
            strays: Vec::new(),
            settled_at: 0,
            entities: vec![0; 4],
            last: None,
        };
        let run = CommunityRun {
            algorithm: "LEIDEN".to_string(),
            finished_at: 1_700_000_000_000_000,
            nodes: 100,
            edges: 400,
            communities: 8,
            modularity: 0.75,
            cut_before: 0.8,
            cut_after: 0.1,
            rows_moved: 42,
        };
        head.publish_map(1001, 4, 4, vec![10, 20, 30, 40], run);
        assert_eq!(head.version, 2);
        assert_eq!(head.prev_map, Some(0));
        assert_eq!(head.prev_partitions, 4);
        assert_eq!(head.unsettled, vec![0, 1, 2, 3]);
        assert_eq!(head.strays, Vec::<u32>::new());

        head.mark_clean(&[0, 1], 500);
        assert_eq!(head.unsettled, vec![2, 3]);
        assert_eq!(head.prev_map, Some(0));

        head.mark_clean(&[2, 3], 600);
        assert!(head.is_settled());
        assert_eq!(head.prev_map, None);
        assert_eq!(head.settled_at, 600);

        let encoded = encode_head(&head).unwrap();
        let decoded = decode_head(&encoded, "t").unwrap();
        assert_eq!(head, decoded);
    }

    #[test]
    fn map_write_lookup_equals_and_s11_orphan_gc() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        let engine = &db.storage;

        let (map1, guard1) = engine.community_rebalance().allocate_map_id(engine);
        let entries = vec![(1_u64, 3_u32), (2_u64, 0_u32), (3_u64, 1_u32)];
        // hash_home(1, 4) = 1 != 3 -> stored
        // hash_home(2, 4) = 2 != 0 -> stored
        // hash_home(3, 4) = 3 != 1 -> stored
        let counts = write_map(engine, map1, &entries, 4, || Ok(())).unwrap();
        assert_eq!(counts, vec![1, 1, 0, 1]);
        assert_eq!(map_lookup(engine, map1, 1).unwrap(), Some(3));
        assert_eq!(map_lookup(engine, map1, 999).unwrap(), None);
        assert!(map_equals(engine, map1, &entries, 4).unwrap());

        // S-11: while guard1 is alive, orphan GC must NOT delete map1 even though no head names it.
        assert_eq!(community_drop_orphans(engine).unwrap(), 0);
        assert_eq!(map_lookup(engine, map1, 1).unwrap(), Some(3));

        // Once guard1 drops without a head naming map1, orphan GC deletes it.
        drop(guard1);
        assert_eq!(community_drop_orphans(engine).unwrap(), 3);
        assert_eq!(map_lookup(engine, map1, 1).unwrap(), None);
    }
}
