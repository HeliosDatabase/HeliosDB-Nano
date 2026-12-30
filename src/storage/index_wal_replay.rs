//! WAL-tail inspection and crash-incremental index snapshot recovery (`N-L02`).
//!
//! Reads `SnapshotMarkerV2` headers from `idxsnapv:` / `vecsnapv:`, verifies
//! header and payload CRC32C checksums, collects post-checkpoint `WriteBatch`es
//! from either `DirectRedoLgwr` (`redo_lgwr`) or RocksDB's native WAL
//! (`DB::get_updates_since`), and derives per-table `touched_rows` + fallback
//! decisions for `Catalog::rebuild_all_indexes` and `rebuild_vector_indexes`.

use std::collections::{HashMap, HashSet};

use rocksdb::{IteratorMode, ReadOptions, WriteBatch, WriteBatchIterator, DB};
use tracing::warn;

use crate::crypto::KeyManager;

use super::engine::StorageEngine;
use super::index_snapshot::{self as snap, ArtTableSnapshot, SnapshotMarkerV2, VectorGraphSidecar};
use super::redo_lgwr::RedoTailRecovery;

/// Minimum non-zero `checkpoint_redo_seq` across all valid v2 snapshot markers
/// currently in `db`. Run before `DirectRedoLgwr::open_and_recover_with_tail_since`
/// so redo recovery retains raw `WriteBatch`es back to that floor.
pub(crate) fn min_checkpoint_redo_seq_from_db(db: &DB, key_manager: Option<&KeyManager>) -> Option<u64> {
    let mut min_seq: Option<u64> = None;
    for prefix in [
        snap::ART_SNAPSHOT_MARKER_PREFIX.as_bytes(),
        snap::VEC_SNAPSHOT_MARKER_PREFIX.as_bytes(),
    ] {
        let mut opts = ReadOptions::default();
        opts.set_total_order_seek(true);
        let iter = db.iterator_opt(IteratorMode::From(prefix, rocksdb::Direction::Forward), opts);
        for item in iter {
            let Ok((key, val)) = item else { break };
            if !key.starts_with(prefix) {
                break;
            }
            let Ok(plain) = super::tde::open(key_manager, &val) else {
                continue;
            };
            let Some(marker) = SnapshotMarkerV2::decode(&plain) else {
                continue;
            };
            if marker.checkpoint_redo_seq > 0 {
                min_seq = Some(min_seq.map_or(marker.checkpoint_redo_seq, |m| {
                    m.min(marker.checkpoint_redo_seq)
                }));
            }
        }
    }
    min_seq
}

/// Minimum `checkpoint_wal_seq` across all valid v2 snapshot markers in `db`.
pub(crate) fn min_checkpoint_wal_seq_from_db(db: &DB, key_manager: Option<&KeyManager>) -> Option<u64> {
    let mut min_seq: Option<u64> = None;
    for prefix in [
        snap::ART_SNAPSHOT_MARKER_PREFIX.as_bytes(),
        snap::VEC_SNAPSHOT_MARKER_PREFIX.as_bytes(),
    ] {
        let mut opts = ReadOptions::default();
        opts.set_total_order_seek(true);
        let iter = db.iterator_opt(IteratorMode::From(prefix, rocksdb::Direction::Forward), opts);
        for item in iter {
            let Ok((key, val)) = item else { break };
            if !key.starts_with(prefix) {
                break;
            }
            let Ok(plain) = super::tde::open(key_manager, &val) else {
                continue;
            };
            let Some(marker) = SnapshotMarkerV2::decode(&plain) else {
                continue;
            };
            min_seq = Some(min_seq.map_or(marker.checkpoint_wal_seq, |m| {
                m.min(marker.checkpoint_wal_seq)
            }));
        }
    }
    min_seq
}

/// Load every ART snapshot whose v2 marker header CRC and blob CRC32C verify.
pub(crate) fn load_art_snapshots_with_markers(
    storage: &StorageEngine,
) -> HashMap<String, (ArtTableSnapshot, SnapshotMarkerV2)> {
    let mut out = HashMap::new();
    for table in storage.keys_with_prefix_suffixes(snap::ART_SNAPSHOT_MARKER_PREFIX) {
        let Ok(Some(marker_bytes)) = storage.get(&snap::art_snapshot_marker_key(&table)) else {
            continue;
        };
        let Some(marker) = SnapshotMarkerV2::decode(&marker_bytes) else {
            warn!(
                "ART snapshot marker for '{}' failed v2 header/CRC32C check — falling back to scan",
                table
            );
            continue;
        };
        if !marker.matches_art() {
            continue;
        }
        let Ok(Some(blob)) = storage.get(&snap::art_snapshot_key(&table)) else {
            continue;
        };
        if !marker.validate_blob(&blob) {
            warn!(
                "ART snapshot blob for '{}' failed CRC32C check — falling back to scan",
                table
            );
            continue;
        }
        let Ok(table_snap) = bincode::deserialize::<ArtTableSnapshot>(&blob) else {
            warn!(
                "ART snapshot for '{}' is unreadable — falling back to scan rebuild",
                table
            );
            continue;
        };
        if table_snap.format_version != snap::INDEX_SNAPSHOT_FORMAT_VERSION
            || table_snap.key_encoding_version != snap::ART_KEY_ENCODING_VERSION
        {
            continue;
        }
        out.insert(table, (table_snap, marker));
    }
    out
}

/// Load every HNSW vector sidecar whose v2 marker header CRC and blob CRC32C verify.
pub(crate) fn load_vector_sidecars_with_markers(
    storage: &StorageEngine,
) -> HashMap<String, (VectorGraphSidecar, SnapshotMarkerV2)> {
    let mut out = HashMap::new();
    if storage.is_encrypted() {
        return out;
    }
    for index in storage.keys_with_prefix_suffixes(snap::VEC_SNAPSHOT_MARKER_PREFIX) {
        let Ok(Some(marker_bytes)) = storage.get(&snap::vec_snapshot_marker_key(&index)) else {
            continue;
        };
        let Some(marker) = SnapshotMarkerV2::decode(&marker_bytes) else {
            warn!(
                "HNSW snapshot marker for '{}' failed v2 header/CRC32C check — falling back to rebuild",
                index
            );
            continue;
        };
        if !marker.matches_vector() {
            continue;
        }
        let Ok(Some(blob)) = storage.get(&snap::vec_snapshot_key(&index)) else {
            continue;
        };
        if !marker.validate_blob(&blob) {
            warn!(
                "HNSW sidecar blob for '{}' failed CRC32C check — falling back to rebuild",
                index
            );
            continue;
        }
        let Ok(sidecar) = bincode::deserialize::<VectorGraphSidecar>(&blob) else {
            warn!("HNSW sidecar for '{}' is unreadable — falling back to rebuild", index);
            continue;
        };
        out.insert(index, (sidecar, marker));
    }
    out
}

#[derive(Debug, Default)]
struct BatchOpsSummary {
    seq: u64,
    touched_rows: HashMap<String, HashSet<u64>>,
    max_row_id: HashMap<String, u64>,
    ddl_tables: HashSet<String>,
    global_full_rebuild: bool,
}

#[derive(Default)]
struct BatchInspector {
    touched_rows: HashMap<String, HashSet<u64>>,
    max_row_id: HashMap<String, u64>,
    ddl_tables: HashSet<String>,
    global_full_rebuild: bool,
}

impl BatchInspector {
    fn inspect_key(&mut self, key: &[u8]) {
        if let Some((table, row_id)) = parse_data_key(key) {
            self.touched_rows.entry(table.clone()).or_default().insert(row_id);
            let entry = self.max_row_id.entry(table).or_insert(row_id);
            if row_id > *entry {
                *entry = row_id;
            }
            return;
        }

        if key.starts_with(b"meta:index:") {
            self.global_full_rebuild = true;
            return;
        }

        for prefix in [
            b"meta:table:".as_slice(),
            b"table_constraints:".as_slice(),
            b"meta:attmissing:".as_slice(),
        ] {
            if let Some(rest) = key.strip_prefix(prefix) {
                if let Ok(table) = std::str::from_utf8(rest) {
                    if !table.is_empty() {
                        self.ddl_tables.insert(table.to_string());
                    }
                } else {
                    self.global_full_rebuild = true;
                }
                return;
            }
        }
    }
}

impl WriteBatchIterator for BatchInspector {
    fn put(&mut self, key: Box<[u8]>, _value: Box<[u8]>) {
        self.inspect_key(&key);
    }

    fn delete(&mut self, key: Box<[u8]>) {
        self.inspect_key(&key);
    }
}

fn parse_data_key(key: &[u8]) -> Option<(String, u64)> {
    let rest = key.strip_prefix(b"data:")?;
    let s = std::str::from_utf8(rest).ok()?;
    let (table, row_id_str) = s.rsplit_once(':')?;
    if table.is_empty() {
        return None;
    }
    let row_id = row_id_str.parse::<u64>().ok()?;
    Some((table.to_string(), row_id))
}

fn inspect_batch(seq: u64, batch: &WriteBatch) -> BatchOpsSummary {
    let mut inspector = BatchInspector::default();
    batch.iterate(&mut inspector);
    BatchOpsSummary {
        seq,
        touched_rows: inspector.touched_rows,
        max_row_id: inspector.max_row_id,
        ddl_tables: inspector.ddl_tables,
        global_full_rebuild: inspector.global_full_rebuild,
    }
}

/// Per-table WAL-tail plan derived at `rebuild_all_indexes` open.
#[derive(Debug, Default)]
pub(crate) struct WalTailPlan {
    pub redo_mode: bool,
    pub wal_gap: bool,
    batches: Vec<BatchOpsSummary>,
    /// Native RocksDB WAL batches collected when `DirectRedoLgwr` bypassed the
    /// redo ring for an oversized (`>16 MiB`) `WriteBatch` (`prepare_oversized_redo_wal`).
    native_batches: Vec<BatchOpsSummary>,
}

impl WalTailPlan {
    pub(crate) fn table_requires_full_scan(&self, table: &str, marker: &SnapshotMarkerV2) -> bool {
        if self.wal_gap {
            return true;
        }
        // Mode mismatch (e.g. checkpointed under DirectRedoLgwr, reopened without it or vice versa)
        if self.redo_mode != (marker.checkpoint_redo_seq != 0) {
            return true;
        }
        let floor = if self.redo_mode {
            marker.checkpoint_redo_seq
        } else {
            marker.checkpoint_wal_seq
        };
        for batch in &self.batches {
            if batch.seq <= floor {
                continue;
            }
            if batch.global_full_rebuild || batch.ddl_tables.contains(table) {
                return true;
            }
        }
        for batch in &self.native_batches {
            if batch.seq <= marker.checkpoint_wal_seq {
                continue;
            }
            if batch.global_full_rebuild || batch.ddl_tables.contains(table) {
                return true;
            }
        }
        false
    }

    pub(crate) fn touched_rows_for(&self, table: &str, marker: &SnapshotMarkerV2) -> (HashSet<u64>, Option<u64>) {
        let floor = if self.redo_mode {
            marker.checkpoint_redo_seq
        } else {
            marker.checkpoint_wal_seq
        };
        let mut rows = HashSet::new();
        let mut max_id: Option<u64> = None;
        for batch in &self.batches {
            if batch.seq <= floor {
                continue;
            }
            if let Some(table_rows) = batch.touched_rows.get(table) {
                rows.extend(table_rows.iter().copied());
            }
            if let Some(&m) = batch.max_row_id.get(table) {
                max_id = Some(max_id.map_or(m, |cur| cur.max(m)));
            }
        }
        for batch in &self.native_batches {
            if batch.seq <= marker.checkpoint_wal_seq {
                continue;
            }
            if let Some(table_rows) = batch.touched_rows.get(table) {
                rows.extend(table_rows.iter().copied());
            }
            if let Some(&m) = batch.max_row_id.get(table) {
                max_id = Some(max_id.map_or(m, |cur| cur.max(m)));
            }
        }
        (rows, max_id)
    }
}

/// Build the WAL-tail plan from either `DirectRedoLgwr` tail records or
/// RocksDB's native `.log` WAL (`DB::get_updates_since`).
pub(crate) fn build_wal_tail_plan(
    storage: &StorageEngine,
    art_snapshots: &HashMap<String, (ArtTableSnapshot, SnapshotMarkerV2)>,
    vector_sidecars: &HashMap<String, (VectorGraphSidecar, SnapshotMarkerV2)>,
) -> WalTailPlan {
    if art_snapshots.is_empty() && vector_sidecars.is_empty() {
        return WalTailPlan::default();
    }

    let min_wal_seq = art_snapshots
        .values()
        .map(|(_, m)| m.checkpoint_wal_seq)
        .chain(vector_sidecars.values().map(|(_, m)| m.checkpoint_wal_seq))
        .min()
        .unwrap_or(0);

    if let Some(RedoTailRecovery {
        batches,
        wal_gap,
        oversized_wal_seq,
        oversized_flushed_seq,
    }) = storage.take_replayed_redo_tail()
    {
        let mut plan = WalTailPlan {
            redo_mode: true,
            wal_gap,
            batches: Vec::with_capacity(batches.len()),
            native_batches: Vec::new(),
        };
        if !wal_gap {
            if oversized_flushed_seq > min_wal_seq {
                let _ = storage.take_pre_open_wal_tail();
                plan.wal_gap = true;
                return plan;
            }
            for (end_seq, raw) in batches {
                let wb = WriteBatch::from_data(&raw);
                plan.batches.push(inspect_batch(end_seq, &wb));
            }
            if oversized_wal_seq > min_wal_seq {
                let (native_batches, native_gap) = if let Some(pre_open) = storage.take_pre_open_wal_tail() {
                    (pre_open.native_batches, pre_open.wal_gap)
                } else {
                    collect_oversized_native_wal_batches(
                        &storage.db,
                        min_wal_seq,
                        oversized_wal_seq.saturating_sub(1),
                    )
                };
                if native_gap || !native_batches.iter().any(|b| b.seq >= oversized_wal_seq) {
                    plan.wal_gap = true;
                    plan.batches.clear();
                    return plan;
                }
                plan.native_batches = native_batches;
            } else {
                let _ = storage.take_pre_open_wal_tail();
            }
        } else {
            let _ = storage.take_pre_open_wal_tail();
        }
        return plan;
    }

    // DirectRedoLgwr is inactive: inspect RocksDB native WAL.
    if let Some(pre_open) = storage.take_pre_open_wal_tail() {
        return pre_open;
    }

    build_native_wal_tail_plan(&storage.db, min_wal_seq)
}

/// Collect native RocksDB `.log` WAL batches written after `min_wal_seq` when
/// `DirectRedoLgwr` is active (used for oversized `>16 MiB` batches that bypass
/// the redo ring via `prepare_oversized_redo_wal`, tolerating gaps from normal
/// `disable_wal(true)` redo batches).
pub(crate) fn collect_oversized_native_wal_tail_plan(
    db: &DB,
    min_wal_seq: u64,
    oversized_wal_seq: u64,
) -> WalTailPlan {
    if oversized_wal_seq <= min_wal_seq {
        return WalTailPlan {
            redo_mode: true,
            wal_gap: false,
            batches: Vec::new(),
            native_batches: Vec::new(),
        };
    }
    let (native_batches, wal_gap) =
        collect_oversized_native_wal_batches(db, min_wal_seq, oversized_wal_seq.saturating_sub(1));
    WalTailPlan {
        redo_mode: true,
        wal_gap,
        batches: Vec::new(),
        native_batches,
    }
}

fn collect_oversized_native_wal_batches(
    db: &DB,
    min_wal_seq: u64,
    since_seq: u64,
) -> (Vec<BatchOpsSummary>, bool) {
    let latest = db.latest_sequence_number();
    if latest <= min_wal_seq || latest <= since_seq {
        return (Vec::new(), false);
    }
    let mut out = Vec::new();
    match db.get_updates_since(since_seq) {
        Ok(mut updates) => {
            for item in updates.by_ref() {
                match item {
                    Ok((first, batch)) => {
                        if first > latest {
                            break;
                        }
                        if batch.is_empty() {
                            continue;
                        }
                        let len = batch.len() as u64;
                        let end_seq = first.saturating_add(len.saturating_sub(1));
                        if end_seq > min_wal_seq {
                            out.push(inspect_batch(end_seq, &batch));
                        }
                    }
                    Err(e) => {
                        warn!("RocksDB oversized native WAL iteration failed ({e}) — falling back to scan");
                        return (Vec::new(), true);
                    }
                }
            }
            if updates.status().is_err() {
                warn!("RocksDB oversized native WAL iterator ended with error — falling back to scan");
                return (Vec::new(), true);
            }
        }
        Err(e) => {
            warn!("RocksDB get_updates_since({since_seq}) failed ({e}) — falling back to scan");
            return (Vec::new(), true);
        }
    }
    (out, false)
}

/// Inspect RocksDB's native `.log` WAL starting after `min_wal_seq`.
pub(crate) fn build_native_wal_tail_plan(db: &DB, min_wal_seq: u64) -> WalTailPlan {
    let mut plan = WalTailPlan {
        redo_mode: false,
        wal_gap: false,
        batches: Vec::new(),
        native_batches: Vec::new(),
    };

    let latest = db.latest_sequence_number();
    if latest <= min_wal_seq {
        return plan;
    }

    let mut next = min_wal_seq + 1;
    match db.get_updates_since(min_wal_seq) {
        Ok(mut updates) => {
            for item in updates.by_ref() {
                match item {
                    Ok((first, batch)) => {
                        if first > latest {
                            break;
                        }
                        if batch.is_empty() {
                            continue;
                        }
                        if first != next {
                            plan.wal_gap = true;
                            plan.batches.clear();
                            return plan;
                        }
                        let len = batch.len() as u64;
                        let end_seq = first.saturating_add(len.saturating_sub(1));
                        plan.batches.push(inspect_batch(end_seq, &batch));
                        next = first.saturating_add(len);
                    }
                    Err(e) => {
                        warn!("RocksDB WAL tail iteration failed ({e}) — falling back to scan");
                        plan.wal_gap = true;
                        plan.batches.clear();
                        return plan;
                    }
                }
            }
            if updates.status().is_err() || next != latest + 1 {
                plan.wal_gap = true;
                plan.batches.clear();
            }
        }
        Err(e) => {
            warn!("RocksDB get_updates_since({min_wal_seq}) failed ({e}) — falling back to scan");
            plan.wal_gap = true;
        }
    }

    plan
}
