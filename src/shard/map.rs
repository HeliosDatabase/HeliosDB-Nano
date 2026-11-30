//! Durable 16,384-slot shard ownership map (`shard:map`), fast lock-free-style
//! read view, atomic install sequence, and post-restore confirmation.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::RwLock;
use rocksdb::{WriteBatch, WriteOptions};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::errors::{shard_slot_refused, SlotRefusalReason};
use super::hash::SLOT_COUNT;
use crate::storage::StorageEngine;
use crate::{Error, Result};

/// Fixed RocksDB key storing the replicated shard ownership map (`KeyClass::ShardState`).
pub const SHARD_MAP_KEY: &[u8] = b"shard:map";

const RECORD_VERSION_BYTE: u8 = 1;

/// One of the six ownership states of a hash slot (`0..16384`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum SlotState {
    Absent = 0,
    Owned = 1,
    Importing = 2,
    Exporting = 3,
    Handover = 4,
    Retained = 5,
}

impl SlotState {
    #[inline]
    pub const fn from_u8(code: u8) -> Self {
        match code {
            1 => Self::Owned,
            2 => Self::Importing,
            3 => Self::Exporting,
            4 => Self::Handover,
            5 => Self::Retained,
            _ => Self::Absent,
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Absent => "absent",
            Self::Owned => "owned",
            Self::Importing => "importing",
            Self::Exporting => "exporting",
            Self::Handover => "handover",
            Self::Retained => "retained",
        }
    }

    /// True when keyed reads are served by this node (`owned`, `exporting`, `handover`).
    #[inline]
    pub const fn is_served(self) -> bool {
        matches!(self, Self::Owned | Self::Exporting | Self::Handover)
    }

    /// True when normal client writes are accepted (`owned`, `exporting`).
    #[inline]
    pub const fn is_writable(self) -> bool {
        matches!(self, Self::Owned | Self::Exporting)
    }

    /// True when rows of this slot may sit in local storage while hidden from unkeyed scans.
    #[inline]
    pub const fn may_hold_hidden_rows(self) -> bool {
        matches!(self, Self::Importing | Self::Retained)
    }

    /// Refusal reason when a read or write is rejected in this state.
    #[inline]
    pub const fn refusal_reason(self) -> SlotRefusalReason {
        match self {
            Self::Handover => SlotRefusalReason::Handover,
            Self::Importing => SlotRefusalReason::Importing,
            _ => SlotRefusalReason::NotOwned,
        }
    }
}

/// Contiguous inclusive slot range `[first..=last]` in [`ShardMap`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotRange {
    pub first: u16,
    pub last: u16,
    pub state: SlotState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_shard_id: Option<String>,
    #[serde(default)]
    pub since_position: u64,
    #[serde(default)]
    pub since_time: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub move_id: Option<Uuid>,
}

impl SlotRange {
    #[inline]
    pub const fn slot_count(&self) -> u32 {
        (self.last as u32).saturating_sub(self.first as u32) + 1
    }
}

/// Durable JSON payload stored at `shard:map`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardMap {
    pub format: u32,
    pub slot_count: u16,
    pub version: u64,
    pub confirmed: bool,
    pub ranges: Vec<SlotRange>,
    #[serde(default)]
    pub set_at: i64,
    #[serde(default)]
    pub set_by: String,
    #[serde(default)]
    pub epoch_at_set: u64,
}

impl Default for ShardMap {
    fn default() -> Self {
        Self {
            format: 1,
            slot_count: SLOT_COUNT,
            version: 0,
            confirmed: true,
            ranges: Vec::new(),
            set_at: 0,
            set_by: String::new(),
            epoch_at_set: 1,
        }
    }
}

impl ShardMap {
    /// Normalize `ranges` by sorting and merging adjacent entries that have identical
    /// `state`, `owner_shard_id`, and `move_id`. Validates `0 <= first <= last < 16384`
    /// and disjointness.
    pub fn normalize_and_validate(&mut self) -> Result<()> {
        if self.format != 1 || self.slot_count != SLOT_COUNT {
            return Err(Error::sql_state(
                "22023",
                format!(
                    "invalid shard map header (format={}, slot_count={})",
                    self.format, self.slot_count
                ),
            ));
        }
        self.ranges.sort_by_key(|r| (r.first, r.last));
        let mut merged: Vec<SlotRange> = Vec::with_capacity(self.ranges.len());
        for range in self.ranges.drain(..) {
            if range.first > range.last || range.last >= SLOT_COUNT {
                return Err(Error::sql_state(
                    "22023",
                    format!(
                        "slot range ({}, {}) is invalid; expected 0 <= first <= last <= 16383",
                        range.first, range.last
                    ),
                ));
            }
            if matches!(range.state, SlotState::Absent) {
                // Absent slots are implicit unless carrying an owner redirect hint.
                if range.owner_shard_id.as_deref().unwrap_or("").is_empty() {
                    continue;
                }
            }
            if let Some(prev) = merged.last_mut() {
                if range.first <= prev.last {
                    return Err(Error::sql_state(
                        "22023",
                        format!(
                            "overlapping slot ranges ({}, {}) and ({}, {})",
                            prev.first, prev.last, range.first, range.last
                        ),
                    ));
                }
                if prev.last.saturating_add(1) == range.first
                    && prev.state == range.state
                    && prev.owner_shard_id == range.owner_shard_id
                    && prev.move_id == range.move_id
                    && prev.since_position == range.since_position
                    && prev.since_time == range.since_time
                {
                    prev.last = range.last;
                    continue;
                }
            }
            merged.push(range);
        }
        self.ranges = merged;
        Ok(())
    }

    /// Expand this map into full 16,384-slot covering ranges (inserting `Absent` gaps)
    /// for `hdb_shards`.
    pub fn covering_ranges(&self) -> Vec<SlotRange> {
        let mut out = Vec::new();
        let mut cursor: u32 = 0;
        for r in &self.ranges {
            if (r.first as u32) > cursor {
                out.push(SlotRange {
                    first: cursor as u16,
                    last: r.first.saturating_sub(1),
                    state: SlotState::Absent,
                    owner_shard_id: None,
                    since_position: 0,
                    since_time: 0,
                    move_id: None,
                });
            }
            out.push(r.clone());
            cursor = (r.last as u32) + 1;
        }
        if cursor < u32::from(SLOT_COUNT) {
            out.push(SlotRange {
                first: cursor as u16,
                last: SLOT_COUNT - 1,
                state: SlotState::Absent,
                owner_shard_id: None,
                since_position: 0,
                since_time: 0,
                move_id: None,
            });
        }
        out
    }

    /// Encode to `[version_byte = 1][JSON]` for `shard:map`.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let json =
            serde_json::to_vec(self).map_err(|e| Error::storage(format!("shard map serialize error: {e}")))?;
        let mut out = Vec::with_capacity(1 + json.len());
        out.push(RECORD_VERSION_BYTE);
        out.extend_from_slice(&json);
        Ok(out)
    }

    /// Decode `[version_byte = 1][JSON]` from `shard:map`.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let Some((&ver, body)) = bytes.split_first() else {
            return Err(Error::storage("shard map record is empty"));
        };
        if ver != RECORD_VERSION_BYTE {
            return Err(Error::storage(format!(
                "unsupported shard map record version {ver}"
            )));
        }
        let mut map: Self =
            serde_json::from_slice(body).map_err(|e| Error::storage(format!("shard map decode error: {e}")))?;
        map.normalize_and_validate()?;
        Ok(map)
    }
}

/// Fast immutable in-memory projection of [`ShardMap`].
#[derive(Debug)]
pub struct ShardMapView {
    pub version: u64,
    pub generation: u64,
    pub confirmed: bool,
    /// Heap-allocated 16,384-byte lookup table (`SlotState as u8`), never placed on the stack.
    pub states: Box<[u8]>,
    pub foreign_rows_possible: bool,
    pub any_exporting_or_handover: bool,
    pub ranges: Vec<SlotRange>,
    pub raw_map: ShardMap,
}

impl ShardMapView {
    /// Build an unset (`version = 0`) view.
    pub fn unset() -> Self {
        Self::from_map(ShardMap::default(), 0)
    }

    /// Materialize a view from `map` and `generation`.
    pub fn from_map(map: ShardMap, generation: u64) -> Self {
        let mut states = vec![SlotState::Absent as u8; usize::from(SLOT_COUNT)].into_boxed_slice();
        let mut foreign_rows_possible = false;
        let mut any_exporting_or_handover = false;
        for r in &map.ranges {
            let code = r.state as u8;
            if r.state.may_hold_hidden_rows() {
                foreign_rows_possible = true;
            }
            if matches!(r.state, SlotState::Exporting | SlotState::Handover) {
                any_exporting_or_handover = true;
            }
            let start = usize::from(r.first);
            let end = usize::from(r.last);
            if let Some(slice) = states.get_mut(start..=end) {
                slice.fill(code);
            }
        }
        let ranges = map.ranges.clone();
        Self {
            version: map.version,
            generation,
            confirmed: map.confirmed,
            states,
            foreign_rows_possible,
            any_exporting_or_handover,
            ranges,
            raw_map: map,
        }
    }

    /// O(1) slot state lookup (`0..16384`).
    #[inline]
    pub fn slot_state(&self, slot: u16) -> SlotState {
        self.states
            .get(usize::from(slot))
            .copied()
            .map_or(SlotState::Absent, SlotState::from_u8)
    }

    /// Range entry covering `slot`, if explicitly listed.
    pub fn range_for_slot(&self, slot: u16) -> Option<&SlotRange> {
        let idx = self
            .ranges
            .binary_search_by(|r| {
                if slot < r.first {
                    std::cmp::Ordering::Greater
                } else if slot > r.last {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .ok()?;
        self.ranges.get(idx)
    }

    /// Known peer `owner_shard_id` for `slot`, if recorded in the map.
    pub fn owner_hint(&self, slot: u16) -> Option<&str> {
        self.range_for_slot(slot)
            .and_then(|r| r.owner_shard_id.as_deref())
            .filter(|s| !s.is_empty())
    }

    /// Check whether `slot` is writable by normal DML on a sharded node.
    #[inline]
    pub fn check_slot_writable(&self, table: Option<&str>, slot: u16) -> Result<()> {
        if self.version == 0 {
            return Err(shard_slot_refused(
                table,
                slot,
                0,
                SlotRefusalReason::MapUnset,
                None,
            ));
        }
        if !self.confirmed {
            return Err(shard_slot_refused(
                table,
                slot,
                self.version,
                SlotRefusalReason::MapUnconfirmed,
                None,
            ));
        }
        let state = self.slot_state(slot);
        if state.is_writable() {
            Ok(())
        } else {
            Err(shard_slot_refused(
                table,
                slot,
                self.version,
                state.refusal_reason(),
                self.owner_hint(slot),
            ))
        }
    }

    /// Check whether `slot` is served for a keyed read on a sharded node.
    #[inline]
    pub fn check_slot_served(&self, table: Option<&str>, slot: u16) -> Result<()> {
        if self.version == 0 {
            return Err(shard_slot_refused(
                table,
                slot,
                0,
                SlotRefusalReason::MapUnset,
                None,
            ));
        }
        if !self.confirmed {
            return Err(shard_slot_refused(
                table,
                slot,
                self.version,
                SlotRefusalReason::MapUnconfirmed,
                None,
            ));
        }
        let state = self.slot_state(slot);
        if state.is_served() {
            Ok(())
        } else {
            Err(shard_slot_refused(
                table,
                slot,
                self.version,
                state.refusal_reason(),
                self.owner_hint(slot),
            ))
        }
    }

    /// True when any slot is currently in `importing`, `exporting`, or `handover`.
    pub fn has_active_move_slots(&self) -> bool {
        self.ranges.iter().any(|r| {
            matches!(
                r.state,
                SlotState::Importing | SlotState::Exporting | SlotState::Handover
            )
        })
    }

    /// True when any slot is `owned`, `exporting`, `handover`, `importing`, or `retained`.
    pub fn has_any_non_absent_slots(&self) -> bool {
        self.ranges.iter().any(|r| r.state != SlotState::Absent)
    }
}

/// Holder of the current `Arc<ShardMapView>` and its exclusive/shared `map_lock`.
pub struct ShardMapHolder {
    /// Shared by writers from commit re-check through `WriteGate::write`; exclusive during `install`.
    pub map_lock: RwLock<()>,
    view: RwLock<Arc<ShardMapView>>,
    next_generation: AtomicU64,
}

impl Default for ShardMapHolder {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardMapHolder {
    pub fn new() -> Self {
        Self {
            map_lock: RwLock::new(()),
            view: RwLock::new(Arc::new(ShardMapView::unset())),
            next_generation: AtomicU64::new(1),
        }
    }

    /// Clone the current immutable `Arc<ShardMapView>`.
    #[inline]
    pub fn load(&self) -> Arc<ShardMapView> {
        Arc::clone(&self.view.read())
    }

    /// Swap in `map`, bumping the in-memory generation counter.
    pub fn publish(&self, map: ShardMap) -> Arc<ShardMapView> {
        let gen = self.next_generation.fetch_add(1, Ordering::AcqRel);
        let next = Arc::new(ShardMapView::from_map(map, gen));
        *self.view.write() = Arc::clone(&next);
        next
    }
}

/// Read `shard:map` directly from a RocksDB handle (`None` when never set).
pub fn read_map_from_db(db: &rocksdb::DB) -> Result<Option<ShardMap>> {
    match db
        .get(SHARD_MAP_KEY)
        .map_err(|e| Error::storage(format!("shard map read failed: {e}")))?
    {
        Some(bytes) => ShardMap::decode(&bytes).map(Some),
        None => Ok(None),
    }
}

/// Atomically install `new_map` (and optional extra batch operations, such as a move record)
/// following Section 7.3:
/// 1. Exclusive `map_lock` (drains in-flight commits checked under the old generation)
/// 2. Sync WAL write via `WriteGate::write`
/// 3. Publish `ShardMapView` + update `IdentityCell` atomics
/// 4. Release `map_lock`
/// 5. Wait for standby replication ack per `sync_mode`.
pub fn install_map_with_extra(
    engine: &StorageEngine,
    mut new_map: ShardMap,
    extra_puts: &[(Vec<u8>, Vec<u8>)],
    extra_deletes: &[Vec<u8>],
) -> Result<Arc<ShardMapView>> {
    new_map.normalize_and_validate()?;
    let encoded = new_map.encode()?;

    let shard_state = engine.shard_state();
    let exclusive_guard = shard_state.map.map_lock.write();

    let mut batch = WriteBatch::default();
    batch.put(SHARD_MAP_KEY, &encoded);
    for (k, v) in extra_puts {
        batch.put(k, v);
    }
    for k in extra_deletes {
        batch.delete(k);
    }

    let mut opts = WriteOptions::default();
    if !engine.is_in_memory() {
        opts.set_sync(true);
    }
    engine.write_gate().write(engine.db().as_ref(), batch, Some(&opts))?;
    let barrier = crate::storage::replication_wait::barrier(engine.db().as_ref());

    let published = shard_state.publish_map(engine, new_map);
    drop(exclusive_guard);

    crate::storage::replication_wait::wait(barrier);
    Ok(published)
}

/// Install `new_map` with no companion move keys.
pub fn install_map(engine: &StorageEngine, new_map: ShardMap) -> Result<Arc<ShardMapView>> {
    install_map_with_extra(engine, new_map, &[], &[])
}

/// Mark a raw RocksDB store's `shard:map` unconfirmed before an engine opens over it
/// (used by offline physical backup restoration).
pub fn mark_unconfirmed_db(db: &rocksdb::DB) -> Result<()> {
    let Some(mut map) = read_map_from_db(db)? else {
        return Ok(());
    };
    if map.version == 0 || !map.confirmed {
        return Ok(());
    }
    map.confirmed = false;
    let encoded = map.encode()?;
    let mut opts = WriteOptions::default();
    opts.set_sync(true);
    db.put_opt(SHARD_MAP_KEY, &encoded, &opts)
        .map_err(|e| Error::storage(format!("mark shard map unconfirmed failed: {e}")))?;
    Ok(())
}

/// Mark a restored database's shard map unconfirmed (`confirmed = false`),
/// refusing reads and writes on sharded tables with `HD001` (`reason=map_unconfirmed`)
/// until `ALTER SHARD MAP CONFIRM` or a new `ALTER SHARD MAP SET VERSION`.
pub fn mark_unconfirmed(engine: &StorageEngine) -> Result<()> {
    let current = engine.shard_state().map.load();
    if current.version == 0 || !current.confirmed {
        return Ok(());
    }
    let mut updated = current.raw_map.clone();
    updated.confirmed = false;
    install_map(engine, updated)?;
    Ok(())
}
