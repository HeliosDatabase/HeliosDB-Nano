//! `ShardGuard` write enforcement (`HD001` / `HD003`), commit-time map re-check
//! under shared `map_lock`, `ImportOrDropPermit`, and the `WriteGate` batch verifier.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::RwLockReadGuard;
use rocksdb::{WriteBatch, WriteBatchIterator};

use super::errors::reference_write_refused;
use super::hash::{datum_for_column, slot_of};
use super::identity::ShardEngineState;
use super::map::ShardMapView;
use super::pins::{allow_foreign_slots_enabled, reference_broadcast_enabled};
use super::plan::extract_keyed_slots_from_expr;
use crate::sql::logical_plan::LogicalExpr;
use crate::sql::partition::KeyDatum;
use crate::storage::shard_catalog::{self, ReferenceVersionRecord, ShardKeyInfo, TableShardClass};
use crate::storage::{StorageEngine, Transaction};
use crate::{Error, Result, Schema, Tuple, Value};

thread_local! {
    static IMPORT_OR_DROP_PERMIT_DEPTH: Cell<u32> = const { Cell::new(0) };
    static PINNED_CHECKED_SHARD_GEN: Cell<Option<u64>> = const { Cell::new(None) };
}

/// RAII thread-local pin recording the shard-map generation validated before a
/// single-row fast write entered [`WriteGate`], without holding `map_lock.read()`
/// across combiner queue waits.
pub(crate) struct CheckedShardGenerationGuard {
    prev: Option<u64>,
}

impl Drop for CheckedShardGenerationGuard {
    fn drop(&mut self) {
        PINNED_CHECKED_SHARD_GEN.with(|cell| cell.set(self.prev));
    }
}

#[inline]
pub(crate) fn pin_checked_generation(generation: u64) -> CheckedShardGenerationGuard {
    let prev = PINNED_CHECKED_SHARD_GEN.with(|cell| cell.replace(Some(generation)));
    CheckedShardGenerationGuard { prev }
}

#[inline]
pub(crate) fn pinned_checked_generation() -> Option<u64> {
    PINNED_CHECKED_SHARD_GEN.with(Cell::get)
}

#[inline]
pub(crate) fn suspend_checked_generation() -> CheckedShardGenerationGuard {
    let prev = PINNED_CHECKED_SHARD_GEN.with(|cell| cell.replace(None));
    CheckedShardGenerationGuard { prev }
}

static SHARD_GUARD_CONSTRUCTIONS: AtomicU64 = AtomicU64::new(0);

/// Number of non-trivial `ShardGuard` constructions since the last reset (test/diagnostic counter).
pub fn guard_constructions() -> u64 {
    SHARD_GUARD_CONSTRUCTIONS.load(Ordering::Relaxed)
}

/// Reset the `ShardGuard` construction counter.
pub fn reset_guard_constructions() {
    SHARD_GUARD_CONSTRUCTIONS.store(0, Ordering::Relaxed);
}

/// RAII thread-local permit allowing the `NSHRD001` import applier and `DROP SHARD RANGE`
/// background job to write hidden foreign slots without triggering `ShardGuard`, the
/// `WriteGate` verifier, or serializable read-set conflicts.
pub struct ImportOrDropPermit {
    _private: (),
}

impl ImportOrDropPermit {
    pub fn enter() -> Self {
        IMPORT_OR_DROP_PERMIT_DEPTH.with(|d| d.set(d.get().saturating_add(1)));
        Self { _private: () }
    }
}

impl Drop for ImportOrDropPermit {
    fn drop(&mut self) {
        IMPORT_OR_DROP_PERMIT_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
    }
}

/// True when the calling thread holds an active [`ImportOrDropPermit`].
#[inline]
pub fn is_import_or_drop_permit_active() -> bool {
    IMPORT_OR_DROP_PERMIT_DEPTH.with(|d| d.get() > 0)
}

/// Decision for an existing row encountered during `UPDATE` or `DELETE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExistingRowVerdict {
    /// Row is in a writable slot; proceed with mutation/deletion.
    Proceed,
    /// Row sits in a hidden `importing` or `retained` slot during an unkeyed scan; skip it.
    SkipHidden,
}

/// Compact per-transaction record of written shard slots and reference tables.
/// Keeps up to 64 distinct slots in a sorted inline vector and promotes to a 2 KiB
/// heap bitmap (`256 * u64 = 16,384 bits`) past 64 entries.
#[derive(Debug, Clone)]
pub struct NotedShardWrites {
    pub first_generation: u64,
    pub sample_table: Option<String>,
    slots_small: Vec<u16>,
    slots_bitmap: Option<Box<[u64]>>,
    pub reference_tables: BTreeSet<String>,
}

impl NotedShardWrites {
    pub fn new(generation: u64) -> Self {
        Self {
            first_generation: generation,
            sample_table: None,
            slots_small: Vec::new(),
            slots_bitmap: None,
            reference_tables: BTreeSet::new(),
        }
    }

    pub fn note_slot(&mut self, generation: u64, table: &str, slot: u16) {
        if self.first_generation == 0 {
            self.first_generation = generation;
        }
        if self.sample_table.is_none() {
            self.sample_table = Some(table.to_string());
        }
        if let Some(ref mut bitmap) = self.slots_bitmap {
            let word = usize::from(slot >> 6);
            let bit = slot & 63;
            if let Some(cell) = bitmap.get_mut(word) {
                *cell |= 1u64 << bit;
            }
            return;
        }
        if let Err(pos) = self.slots_small.binary_search(&slot) {
            if self.slots_small.len() < 64 {
                self.slots_small.insert(pos, slot);
            } else {
                let mut bm = vec![0u64; 256].into_boxed_slice();
                for &existing in &self.slots_small {
                    let w = usize::from(existing >> 6);
                    let b = existing & 63;
                    if let Some(cell) = bm.get_mut(w) {
                        *cell |= 1u64 << b;
                    }
                }
                let w = usize::from(slot >> 6);
                let b = slot & 63;
                if let Some(cell) = bm.get_mut(w) {
                    *cell |= 1u64 << b;
                }
                self.slots_small.clear();
                self.slots_bitmap = Some(bm);
            }
        }
    }

    pub fn note_reference_table(&mut self, root_table: &str) {
        self.reference_tables.insert(root_table.to_string());
    }

    pub fn has_slots(&self) -> bool {
        !self.slots_small.is_empty() || self.slots_bitmap.is_some()
    }

    pub fn check_all_writable(&self, view: &ShardMapView) -> Result<()> {
        let tbl = self.sample_table.as_deref();
        if let Some(ref bm) = self.slots_bitmap {
            for (word_idx, &bits) in bm.iter().enumerate() {
                if bits == 0 {
                    continue;
                }
                let mut rem = bits;
                while rem != 0 {
                    let tz = rem.trailing_zeros() as u16;
                    let slot = (word_idx as u16) * 64 + tz;
                    view.check_slot_writable(tbl, slot)?;
                    rem &= rem - 1;
                }
            }
        } else {
            for &slot in &self.slots_small {
                view.check_slot_writable(tbl, slot)?;
            }
        }
        Ok(())
    }
}

/// Compute the canonical 14-bit shard slot (`0..16384`) of `tuple` using `info`.
pub fn slot_for_tuple(info: &ShardKeyInfo, tuple: &Tuple) -> Result<u16> {
    let mut datums = Vec::with_capacity(info.key_indices.len());
    for (&col_idx, col_type) in info.key_indices.iter().zip(&info.key_types) {
        let val = tuple.values.get(col_idx).unwrap_or(&Value::Null);
        datums.push(datum_for_column(val, col_type)?);
    }
    Ok(slot_of(&datums))
}

/// Compute the canonical 14-bit shard slot from column values ordered by `info.columns`.
pub fn slot_for_key_values(info: &ShardKeyInfo, values: &[Value]) -> Result<u16> {
    if values.len() != info.key_types.len() {
        return Err(Error::sql_state(
            "22023",
            format!(
                "shard key of \"{}\" has {} column(s), got {}",
                info.root,
                info.key_types.len(),
                values.len()
            ),
        ));
    }
    let mut datums: Vec<KeyDatum> = Vec::with_capacity(values.len());
    for (val, col_type) in values.iter().zip(&info.key_types) {
        datums.push(datum_for_column(val, col_type)?);
    }
    Ok(slot_of(&datums))
}

/// Resolve the canonical 14-bit shard slot when every shard-key column in `info`
/// appears among `pk_pairs` (`(schema_col_idx, &Value)`). Returns `None` if any
/// shard-key column is absent from `pk_pairs` so the caller declines to the planner.
pub fn slot_from_pk_pairs(info: &ShardKeyInfo, pk_pairs: &[(usize, &Value)]) -> Option<Result<u16>> {
    let mut datums: Vec<KeyDatum> = Vec::with_capacity(info.key_indices.len());
    for (&col_idx, col_type) in info.key_indices.iter().zip(&info.key_types) {
        let &(_, val) = pk_pairs.iter().find(|&&(idx, _)| idx == col_idx)?;
        match datum_for_column(val, col_type) {
            Ok(d) => datums.push(d),
            Err(e) => return Some(Err(e)),
        }
    }
    Some(Ok(slot_of(&datums)))
}

/// Per-statement write enforcement guard for sharded and reference tables.
#[derive(Debug, Clone)]
pub enum ShardGuard {
    Sharded {
        reported_table: String,
        info: Arc<ShardKeyInfo>,
        map_view: Arc<ShardMapView>,
        allow_foreign: bool,
    },
    Reference {
        root_table: String,
    },
}

impl ShardGuard {
    /// Construct a `ShardGuard` for a write targeting `table` on `engine`.
    /// Returns `Ok(None)` in one atomic load when `engine` is unsharded, when an
    /// [`ImportOrDropPermit`] is active, or when `table` is `SHARD LOCAL`.
    #[inline]
    pub fn for_write(engine: &StorageEngine, table: &str) -> Result<Option<Self>> {
        let st = engine.shard_state();
        if !st.is_sharded_node() || is_import_or_drop_permit_active() {
            return Ok(None);
        }
        Self::for_write_slow(engine, table)
    }

    #[inline(never)]
    fn for_write_slow(engine: &StorageEngine, table: &str) -> Result<Option<Self>> {
        SHARD_GUARD_CONSTRUCTIONS.fetch_add(1, Ordering::Relaxed);
        engine.shard_state().guard_constructions.fetch_add(1, Ordering::Relaxed);
        match shard_catalog::table_shard_class(engine, table)? {
            TableShardClass::Local => Ok(None),
            TableShardClass::Reference => {
                let root = shard_catalog::root_table_of(engine, table)?;
                if !reference_broadcast_enabled() {
                    let ver = shard_catalog::reference_version(engine, &root)?.content_version;
                    return Err(reference_write_refused(&root, ver));
                }
                Ok(Some(Self::Reference { root_table: root }))
            }
            TableShardClass::Sharded(info) => {
                let reported_table = info.root.clone();
                let map_view = engine.shard_state().map.load();
                Ok(Some(Self::Sharded {
                    reported_table,
                    info,
                    map_view,
                    allow_foreign: allow_foreign_slots_enabled(),
                }))
            }
        }
    }

    /// Check an inserted row (`INSERT`, `COPY FROM`, `MERGE`, restore) and note its slot on `txn`.
    pub fn check_insert(&self, tuple: &Tuple, txn: Option<&Transaction>) -> Result<()> {
        match self {
            Self::Reference { root_table } => {
                if let Some(t) = txn {
                    t.note_shard_reference_table(root_table);
                }
                Ok(())
            }
            Self::Sharded {
                reported_table,
                info,
                map_view,
                ..
            } => {
                let slot = slot_for_tuple(info, tuple)?;
                map_view.check_slot_writable(Some(reported_table), slot)?;
                if let Some(t) = txn {
                    t.note_shard_slot(map_view.generation, reported_table, slot);
                }
                Ok(())
            }
        }
    }

    /// Check a pre-scan `WHERE` predicate of an `UPDATE` or `DELETE`: when the `WHERE` clause
    /// fixes every shard-key column to constants/parameters/`IN` lists, verify that every
    /// named slot is writable BEFORE scanning (so `DELETE FROM t WHERE k = <foreign>` answers
    /// `HD001` even when no row is stored locally).
    pub fn check_dml_selection(
        &self,
        schema: &Schema,
        selection: Option<&LogicalExpr>,
        params: &[Value],
    ) -> Result<()> {
        let Self::Sharded {
            reported_table,
            info,
            map_view,
            ..
        } = self
        else {
            return Ok(());
        };
        if map_view.version == 0 || !map_view.confirmed {
            map_view.check_slot_writable(Some(reported_table), 0)?;
        }
        let Some(pred) = selection else {
            return Ok(());
        };
        if let Some(slots) = extract_keyed_slots_from_expr(pred, schema, info, params)? {
            for slot in slots {
                map_view.check_slot_writable(Some(reported_table), slot)?;
            }
        }
        Ok(())
    }

    /// Check an existing row matched by `UPDATE` or `DELETE` before modifying or deleting it.
    pub fn check_existing_for_write(&self, old_tuple: &Tuple, txn: Option<&Transaction>) -> Result<ExistingRowVerdict> {
        match self {
            Self::Reference { root_table } => {
                if let Some(t) = txn {
                    t.note_shard_reference_table(root_table);
                }
                Ok(ExistingRowVerdict::Proceed)
            }
            Self::Sharded {
                reported_table,
                info,
                map_view,
                allow_foreign,
            } => {
                let slot = slot_for_tuple(info, old_tuple)?;
                if map_view.version == 0 || !map_view.confirmed {
                    map_view.check_slot_writable(Some(reported_table), slot)?;
                }
                let state = map_view.slot_state(slot);
                if state.may_hold_hidden_rows() && !*allow_foreign {
                    return Ok(ExistingRowVerdict::SkipHidden);
                }
                map_view.check_slot_writable(Some(reported_table), slot)?;
                if let Some(t) = txn {
                    t.note_shard_slot(map_view.generation, reported_table, slot);
                }
                Ok(ExistingRowVerdict::Proceed)
            }
        }
    }

    /// Check the post-update image of an `UPDATE` (enforces Section 8.6 when the shard key moves).
    pub fn check_update(&self, _old_tuple: &Tuple, new_tuple: &Tuple, txn: Option<&Transaction>) -> Result<()> {
        match self {
            Self::Reference { root_table } => {
                if let Some(t) = txn {
                    t.note_shard_reference_table(root_table);
                }
                Ok(())
            }
            Self::Sharded {
                reported_table,
                info,
                map_view,
                ..
            } => {
                let new_slot = slot_for_tuple(info, new_tuple)?;
                map_view.check_slot_writable(Some(reported_table), new_slot)?;
                if let Some(t) = txn {
                    t.note_shard_slot(map_view.generation, reported_table, new_slot);
                }
                Ok(())
            }
        }
    }

    /// Record a direct non-transactional reference-table write (`COPY` fast batch, autocommit `TRUNCATE`).
    pub fn finish_direct_write(&self, engine: &StorageEngine) -> Result<()> {
        if let Self::Reference { root_table } = self {
            bump_reference_version_direct(engine, root_table)?;
        }
        Ok(())
    }
}

/// Check `TRUNCATE` on `table` (Section 8.8 + Design B reference tables).
pub fn check_truncate(engine: &StorageEngine, table: &str, txn: Option<&Transaction>) -> Result<()> {
    let st = engine.shard_state();
    if !st.is_sharded_node() || is_import_or_drop_permit_active() {
        return Ok(());
    }
    match shard_catalog::table_shard_class(engine, table)? {
        TableShardClass::Local => Ok(()),
        TableShardClass::Reference => {
            let root = shard_catalog::root_table_of(engine, table)?;
            if !reference_broadcast_enabled() {
                let ver = shard_catalog::reference_version(engine, &root)?.content_version;
                return Err(reference_write_refused(&root, ver));
            }
            match txn {
                Some(t) => t.note_shard_reference_table(&root),
                None => bump_reference_version_direct(engine, &root)?,
            }
            Ok(())
        }
        TableShardClass::Sharded(info) => {
            let map_view = st.map.load();
            if map_view.has_active_move_slots() {
                return Err(Error::sql_state(
                    "55006",
                    format!(
                        "cannot TRUNCATE sharded table \"{}\" while a shard range move is active",
                        info.root
                    ),
                ));
            }
            if map_view.version == 0 || !map_view.confirmed {
                map_view.check_slot_writable(Some(&info.root), 0)?;
            }
            if map_view.foreign_rows_possible {
                return Err(Error::sql_state(
                    "55006",
                    format!(
                        "cannot TRUNCATE sharded table \"{}\" while retained foreign rows are present; \
                         run DROP SHARD RANGE first",
                        info.root
                    ),
                ));
            }
            Ok(())
        }
    }
}

/// Refuse `CREATE` / `ALTER` / `DROP` / partition `ATTACH` / `DETACH` on a sharded table
/// while a move is active on this node (Section 8.8, SQLSTATE `55006`).
pub fn refuse_ddl_during_active_move(engine: &StorageEngine, table: &str) -> Result<()> {
    let st = engine.shard_state();
    if !st.is_sharded_node() {
        return Ok(());
    }
    if !st.map.load().has_active_move_slots() {
        return Ok(());
    }
    if matches!(
        shard_catalog::table_shard_class(engine, table)?,
        TableShardClass::Sharded(_)
    ) {
        return Err(Error::sql_state(
            "55006",
            format!("cannot alter or drop sharded table \"{table}\" while a shard range move is active"),
        ));
    }
    Ok(())
}

/// Refuse `CREATE TABLE ... SHARD KEY (...)` while a move is active on this node (`55006`).
pub fn refuse_new_sharded_table_during_active_move(engine: &StorageEngine) -> Result<()> {
    let st = engine.shard_state();
    if st.is_sharded_node() && st.map.load().has_active_move_slots() {
        return Err(Error::sql_state(
            "55006",
            "cannot create a sharded table while a shard range move is active",
        ));
    }
    Ok(())
}

/// Commit-time re-check (Section 8.5): acquires shared `map_lock`, re-verifies all slots
/// written by `txn` if `ShardMapView::generation` moved since the transaction's first check,
/// stages any reference-table `content_version` increments into `batch`, and returns the
/// shared `map_lock` guard to be held across `WriteGate::write`.
pub fn before_commit<'a>(
    db: &rocksdb::DB,
    shard_state: Option<&'a ShardEngineState>,
    noted: Option<&NotedShardWrites>,
    batch: &mut WriteBatch,
) -> Result<Option<RwLockReadGuard<'a, ()>>> {
    let (Some(st), Some(noted)) = (shard_state, noted) else {
        return Ok(None);
    };
    if !st.is_sharded_node() || is_import_or_drop_permit_active() {
        return Ok(None);
    }
    let guard = st.map.map_lock.read();
    if noted.has_slots() {
        let view = st.map.load();
        if view.version == 0 || !view.confirmed || view.generation != noted.first_generation {
            noted.check_all_writable(&view)?;
        }
    }
    if !noted.reference_tables.is_empty() {
        let next_pos = db.latest_sequence_number().saturating_add(1);
        for root_table in &noted.reference_tables {
            let prev = shard_catalog::reference_version_from_db(db, root_table)?;
            let updated = ReferenceVersionRecord {
                content_version: prev.content_version.saturating_add(1),
                last_write_position: next_pos,
            };
            let (k, v) = shard_catalog::encode_reference_version_kv(root_table, &updated)?;
            batch.put(&k, &v);
        }
    }
    Ok(Some(guard))
}

/// Bump `meta:shardrefver:{root_table}` directly in a single synced write batch (used by
/// direct non-transactional broadcast paths such as `COPY` fast batch or autocommit `TRUNCATE`).
pub fn bump_reference_version_direct(engine: &StorageEngine, root_table: &str) -> Result<()> {
    let _ = shard_catalog::bump_reference_version(engine, root_table)?;
    Ok(())
}

/// `WriteGate` batch verifier (`shard.verify_write_groups`): decodes every `data:{table}:{row}`
/// `Put` in `batch` belonging to a sharded table and fails with `XX000` (`"shard guard bypassed"`)
/// if its slot is not writable and no [`ImportOrDropPermit`] is active.
pub fn verify_write_batch(engine: &StorageEngine, batch: &WriteBatch) -> Result<()> {
    let st = engine.shard_state();
    if !st.is_sharded_node() || !st.verify_write_groups.load(Ordering::Relaxed) || is_import_or_drop_permit_active() {
        return Ok(());
    }
    verify_write_batch_slots(engine, batch)
}

/// Unconditional slot ownership verifier for sharded write batches: decodes
/// every `data:{table}:{row}` `Put` in `batch` belonging to a sharded table and
/// fails with `XX000` (`"shard guard bypassed"`) if its slot is not writable
/// and no [`ImportOrDropPermit`] is active.
pub(crate) fn verify_write_batch_slots(engine: &StorageEngine, batch: &WriteBatch) -> Result<()> {
    let st = engine.shard_state();
    if !st.is_sharded_node() || is_import_or_drop_permit_active() {
        return Ok(());
    }
    struct PutCollector(Vec<(Box<[u8]>, Box<[u8]>)>);
    impl WriteBatchIterator for PutCollector {
        fn put(&mut self, key: Box<[u8]>, value: Box<[u8]>) {
            if key.starts_with(b"data:") {
                self.0.push((key, value));
            }
        }
        fn delete(&mut self, _key: Box<[u8]>) {}
    }

    let mut collector = PutCollector(Vec::new());
    batch.iterate(&mut collector);
    if collector.0.is_empty() {
        return Ok(());
    }

    let map_view = st.map.load();
    for (key, raw_val) in collector.0 {
        let Some(table) = parse_main_data_table(&key) else {
            continue;
        };
        let Ok(TableShardClass::Sharded(info)) = shard_catalog::table_shard_class(engine, table) else {
            continue;
        };
        let Ok(schema) = engine.catalog().get_table_schema(table) else {
            continue;
        };
        let Ok(values) =
            engine.decode_rowstore_key_columns_for_shard(&raw_val, &info.key_indices, schema.columns.len(), table)
        else {
            continue;
        };
        let slot = slot_for_key_values(&info, &values)?;
        if map_view.version == 0 || !map_view.confirmed || !map_view.slot_state(slot).is_writable() {
            return Err(Error::sql_state(
                "XX000",
                format!(
                    "shard guard bypassed: write group attempted to store slot {slot} of sharded table \"{table}\" \
                     in state {}",
                    map_view.slot_state(slot).as_str()
                ),
            ));
        }
    }
    Ok(())
}

fn parse_main_data_table(key: &[u8]) -> Option<&str> {
    let rest = key.strip_prefix(b"data:")?;
    let s = std::str::from_utf8(rest).ok()?;
    let pos = s.rfind(':')?;
    let table = s.get(..pos)?;
    let row_part = s.get(pos + 1..)?;
    if table.is_empty() || row_part.is_empty() || !row_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(table)
}
