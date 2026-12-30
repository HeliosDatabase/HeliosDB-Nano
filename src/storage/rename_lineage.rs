//! Identity-tracking rename lineage (`meta:table_lineage:{incarnation}`) so `AS OF`
//! queries follow a table across `ALTER TABLE ... RENAME TO ...` without leaving
//! orphaned history keys under the vacated old name.

use std::collections::{HashMap, HashSet};

use rocksdb::{Direction, IteratorMode, ReadOptions, WriteBatch};
use serde::{Deserialize, Serialize};

use super::catalog_history;
use super::engine::StorageEngine;
use super::table_layout::TableLayout;
use super::tde;
use super::time_travel::{bounded_read_options, ImageSource};
use crate::{Error, Result, Schema, Tuple};

/// Prefix of per-incarnation rename lineage records in the default column family.
pub const TABLE_LINEAGE_PREFIX: &str = "meta:table_lineage:";

/// Max keys copied per write batch when archiving pre-rename MVCC history.
const ARCHIVE_CHUNK_KEYS: usize = 1024;

/// One historical name epoch of a renamed table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RenameLineageEpoch {
    /// Name the table carried during this epoch.
    pub from_name: String,
    /// Internal incarnation-scoped archive prefix (`__inc_{inc}_{renamed_at}`) holding
    /// the pre-rename `v:`, `v_idx:`, `vmeta:`, `cath:`, and `TableLayout` records.
    pub archive_table: String,
    /// Logical timestamp of the `RENAME TO` write group.
    pub renamed_at: u64,
    /// Highest row ID present in the table at `renamed_at`.
    pub highest_row: u64,
    /// Table schema at the moment of `renamed_at`.
    pub schema_at_rename: Schema,
}

/// Build the `meta:table_lineage:{incarnation}` key.
pub fn lineage_key(incarnation: u64) -> Vec<u8> {
    format!("{TABLE_LINEAGE_PREFIX}{incarnation}").into_bytes()
}

/// Build the archive table identifier for `(incarnation, renamed_at)`.
pub fn archive_table_name(incarnation: u64, renamed_at: u64) -> String {
    format!("__inc_{incarnation}_{renamed_at}")
}

/// Load the ordered list of rename epochs (`oldest` -> `newest`) for `incarnation`.
pub fn load_lineage(engine: &StorageEngine, incarnation: u64) -> Result<Vec<RenameLineageEpoch>> {
    let key = lineage_key(incarnation);
    let Some(bytes) = engine.get_committed_bypass_journal(&key)? else {
        return Ok(Vec::new());
    };
    bincode::deserialize(&bytes)
        .map_err(|e| Error::storage(format!("corrupt rename lineage for incarnation {incarnation}: {e}")))
}

/// Stage an appended `RenameLineageEpoch` into `batch`.
pub fn stage_append_lineage(
    engine: &StorageEngine,
    incarnation: u64,
    epoch: RenameLineageEpoch,
    batch: &mut WriteBatch,
) -> Result<()> {
    let mut epochs = load_lineage(engine, incarnation)?;
    epochs.push(epoch);
    let encoded =
        bincode::serialize(&epochs).map_err(|e| Error::storage(format!("failed to serialize rename lineage: {e}")))?;
    let sealed = tde::seal(engine.key_manager_ref(), &encoded)?;
    batch.put(lineage_key(incarnation), sealed.as_ref());
    Ok(())
}

/// A stored lineage with the epochs that ended at one of the times `from` ending at `to`.
pub(super) fn restamp(value: &[u8], from: &HashSet<u64>, to: u64) -> Result<Vec<u8>> {
    let mut epochs: Vec<RenameLineageEpoch> =
        bincode::deserialize(value).map_err(|e| Error::storage(format!("corrupt rename lineage: {e}")))?;
    for epoch in &mut epochs {
        if from.contains(&epoch.renamed_at) {
            epoch.renamed_at = to;
        }
    }
    bincode::serialize(&epochs).map_err(|e| Error::storage(format!("failed to serialize rename lineage: {e}")))
}

/// Stage pre-rename `cath:` catalog history and `TableLayout` from `old_name` under
/// `archive_table` inside `batch` BEFORE `old_name`'s layout is overwritten by the rename cut.
pub fn stage_catalog_and_layout_archive(
    engine: &StorageEngine,
    old_name: &str,
    archive_table: &str,
    renamed_at: u64,
    batch: &mut WriteBatch,
) -> Result<()> {
    if !engine.is_time_travel_enabled() {
        return Ok(());
    }
    let db = engine.db();
    // 1. Copy `meta:table_layout:{old_name}` (prior to the rename cut) to `meta:table_layout:{archive_table}`.
    let old_layout_key = TableLayout::key(old_name);
    if let Some(raw_layout) = db
        .get(&old_layout_key)
        .map_err(|e| Error::storage(format!("rename layout read failed: {e}")))?
    {
        batch.put(TableLayout::key(archive_table), &raw_layout);
    }

    // 2. Copy `cath:meta:table:{old_name}\x00*` -> `cath:meta:table:{archive_table}\x00*`.
    let old_meta_key = format!("meta:table:{old_name}").into_bytes();
    let new_meta_key = format!("meta:table:{archive_table}").into_bytes();
    let cath_prefix = catalog_history::build_cath_key_prefix(&old_meta_key);
    let iter = db.iterator_opt(
        IteratorMode::From(&cath_prefix, Direction::Forward),
        bounded_read_options(&cath_prefix),
    );
    for item in iter {
        let (raw_k, raw_v) = item.map_err(|e| Error::storage(format!("rename cath scan failed: {e}")))?;
        if !raw_k.starts_with(&cath_prefix) {
            break;
        }
        if let Some((_, ts)) = catalog_history::parse_cath_key(&raw_k) {
            if ts < renamed_at {
                let target_k = catalog_history::build_cath_key(&new_meta_key, ts);
                batch.put(&target_k, &raw_v);
            }
        }
    }

    // 3. Copy `cath:meta:attmissing:{old_name}:*` -> `cath:meta:attmissing:{archive_table}:*`.
    let old_att_prefix = format!("cath:meta:attmissing:{old_name}:");
    let att_iter = db.iterator_opt(
        IteratorMode::From(old_att_prefix.as_bytes(), Direction::Forward),
        bounded_read_options(old_att_prefix.as_bytes()),
    );
    for item in att_iter {
        let (raw_k, raw_v) = item.map_err(|e| Error::storage(format!("rename attmissing cath scan failed: {e}")))?;
        if !raw_k.starts_with(old_att_prefix.as_bytes()) {
            break;
        }
        if let Some((cat_key, ts)) = catalog_history::parse_cath_key(&raw_k) {
            if ts < renamed_at {
                let prefix_to_strip = format!("meta:attmissing:{old_name}:");
                if let Some(col_bytes) = cat_key.strip_prefix(prefix_to_strip.as_bytes()) {
                    let mut target_cat = format!("meta:attmissing:{archive_table}:").into_bytes();
                    target_cat.extend_from_slice(col_bytes);
                    let target_k = catalog_history::build_cath_key(&target_cat, ts);
                    batch.put(&target_k, &raw_v);
                }
            }
        }
    }

    Ok(())
}

/// Copy `v:{old_name}:*`, `v_idx:{old_name}:*`, and `vmeta:{old_name}:*` verbatim to
/// `archive_table` in bounded batches BEFORE `finish_history_purge(old_name)` deletes them.
pub fn archive_pre_rename_row_history(engine: &StorageEngine, old_name: &str, archive_table: &str) -> Result<()> {
    if !engine.is_time_travel_enabled() {
        return Ok(());
    }
    let _allowed = super::table_locks::allow_unlocked_row_writes("rename history archive");
    let db = engine.db();
    let gate = engine.write_gate();

    for family in ["v", "v_idx", "vmeta"] {
        let old_prefix = format!("{family}:{old_name}:");
        let new_prefix = format!("{family}:{archive_table}:");
        let iter = db.iterator_opt(
            IteratorMode::From(old_prefix.as_bytes(), Direction::Forward),
            bounded_read_options(old_prefix.as_bytes()),
        );
        let mut batch = WriteBatch::default();
        let mut count = 0usize;
        let mut loaded_vmeta: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();

        for item in iter {
            let (raw_k, raw_v) = item.map_err(|e| Error::storage(format!("rename {family} archive scan: {e}")))?;
            if !raw_k.starts_with(old_prefix.as_bytes()) {
                break;
            }
            let Some(tail) = raw_k.strip_prefix(old_prefix.as_bytes()) else {
                continue;
            };
            let mut target_k = Vec::with_capacity(new_prefix.len() + tail.len());
            target_k.extend_from_slice(new_prefix.as_bytes());
            target_k.extend_from_slice(tail);
            if family == "vmeta" {
                loaded_vmeta.push((target_k.clone(), raw_v.to_vec()));
            }
            batch.put(&target_k, &raw_v);
            count += 1;
            if count >= ARCHIVE_CHUNK_KEYS {
                let owned = std::mem::take(&mut batch);
                gate.write(db.as_ref(), owned, None)
                    .map_err(|e| Error::storage(format!("rename {family} archive write: {e}")))?;
                count = 0;
            }
        }
        if count > 0 {
            gate.write(db.as_ref(), batch, None)
                .map_err(|e| Error::storage(format!("rename {family} archive write: {e}")))?;
        }
        for (k, v) in loaded_vmeta {
            engine.snapshot_manager().ingest_copy_marker(&k, &v);
        }
    }
    Ok(())
}

/// Remove `meta:table_lineage:{incarnation}` and purge all archived epochs on `DROP TABLE`.
pub fn drop_lineage_and_archives(engine: &StorageEngine, incarnation: u64) -> Result<Vec<String>> {
    let epochs = load_lineage(engine, incarnation).unwrap_or_default();
    if epochs.is_empty() {
        return Ok(Vec::new());
    }
    let _ = engine.delete(&lineage_key(incarnation));
    Ok(epochs.into_iter().map(|e| e.archive_table).collect())
}

/// Find the epoch covering `as_of_ts` (`as_of_ts < epoch.renamed_at`), if `table_name` was renamed after `as_of_ts`.
pub fn find_epoch_for_as_of(
    engine: &StorageEngine,
    table_name: &str,
    as_of_ts: u64,
) -> Result<Option<(u64, usize, Vec<RenameLineageEpoch>)>> {
    let Some(incarnation) = engine.catalog().main_table_incarnation(table_name)? else {
        return Ok(None);
    };
    let epochs = load_lineage(engine, incarnation)?;
    if let Some(idx) = epochs.iter().position(|e| as_of_ts < e.renamed_at) {
        return Ok(Some((incarnation, idx, epochs)));
    }
    Ok(None)
}

/// Resolve historical `Schema` for `epoch` at `as_of_ts`; `None` before the table was made.
pub fn epoch_schema_as_of(
    engine: &StorageEngine,
    table_name_for_cols: &str,
    epoch: &RenameLineageEpoch,
    as_of_ts: u64,
) -> Result<Option<Schema>> {
    let archive_meta_key = format!("meta:table:{}", epoch.archive_table).into_bytes();
    let mut schema = match catalog_history::lookup_as_of(engine, &archive_meta_key, as_of_ts)? {
        Some(bytes) => bincode::deserialize::<Schema>(&bytes)
            .map_err(|e| Error::storage(format!("corrupt archived historical schema: {e}")))?,
        None => {
            // Check if table existed at all at `as_of_ts` via `old_name`'s `cath:` record:
            let orig_meta_key = format!("meta:table:{}", epoch.from_name).into_bytes();
            let prefix = catalog_history::build_cath_key_prefix(&orig_meta_key);
            let archive_cath_prefix = catalog_history::build_cath_key_prefix(&archive_meta_key);
            let has_any_archive_cath = engine
                .db()
                .iterator_opt(
                    IteratorMode::From(&archive_cath_prefix, Direction::Forward),
                    bounded_read_options(&archive_cath_prefix),
                )
                .next()
                .and_then(|r| r.ok())
                .is_some_and(|(k, _)| k.starts_with(&archive_cath_prefix));
            if has_any_archive_cath {
                // `lookup_as_of` returned `None` even though `cath:` entries exist:
                // `as_of_ts` predates `CREATE TABLE`!
                return Ok(None);
            }
            let _ = prefix;
            epoch.schema_at_rename.clone()
        }
    };
    for col in &mut schema.columns {
        col.source_table_name = Some(table_name_for_cols.to_string());
    }
    Ok(Some(schema))
}

/// Reconstruct all rows of `current_table` at `snapshot_ts` across one or more `RENAME TO` epochs.
pub fn scan_renamed_table_as_of(
    engine: &StorageEngine,
    current_table: &str,
    epoch_idx: usize,
    epochs: &[RenameLineageEpoch],
    snapshot_ts: u64,
) -> Result<Vec<Tuple>> {
    let Some(epoch) = epochs.get(epoch_idx) else {
        return Ok(Vec::new());
    };
    let hist_schema = epoch_schema_as_of(engine, current_table, epoch, snapshot_ts)?.ok_or_else(|| {
        Error::query_execution(format!(
            "Table '{current_table}' did not exist at snapshot {snapshot_ts}"
        ))
    })?;
    let target_width = hist_schema.columns.len();
    let missing = engine
        .catalog()
        .missing_values_as_of(&epoch.archive_table, snapshot_ts, &hist_schema)?;
    let archive_layout = engine.snapshot_manager().table_layout(&epoch.archive_table)?;

    // Gather candidate row IDs up to `epoch.highest_row` from:
    // - current `data:{current_table}:*`,
    // - `rows_deleted_after` on `current_table`, later epochs, and `epoch.archive_table`,
    // - `v_idx:{epoch.archive_table}:*`.
    let mut candidate_rows: HashSet<u64> = HashSet::new();
    let db = engine.db();
    let data_prefix = format!("data:{current_table}:");
    let mut read_opts = ReadOptions::default();
    read_opts.set_total_order_seek(true);
    for item in db.iterator_opt(
        IteratorMode::From(data_prefix.as_bytes(), Direction::Forward),
        read_opts,
    ) {
        let (k, _) = item.map_err(|e| Error::storage(format!("rename data scan: {e}")))?;
        if !k.starts_with(data_prefix.as_bytes()) {
            break;
        }
        if let Some(id_str) = k.get(data_prefix.len()..).and_then(|b| std::str::from_utf8(b).ok()) {
            if let Ok(id) = id_str.parse::<u64>() {
                if id <= epoch.highest_row {
                    candidate_rows.insert(id);
                }
            }
        }
    }

    for del_id in engine
        .snapshot_manager()
        .rows_deleted_after(current_table, snapshot_ts)?
    {
        if del_id <= epoch.highest_row {
            candidate_rows.insert(del_id);
        }
    }
    for later in epochs.iter().skip(epoch_idx) {
        for del_id in engine
            .snapshot_manager()
            .rows_deleted_after(&later.archive_table, snapshot_ts)?
        {
            if del_id <= epoch.highest_row {
                candidate_rows.insert(del_id);
            }
        }
    }

    let vidx_prefix = format!("v_idx:{}:", epoch.archive_table);
    for item in db.iterator_opt(
        IteratorMode::From(vidx_prefix.as_bytes(), Direction::Forward),
        bounded_read_options(vidx_prefix.as_bytes()),
    ) {
        let (k, _) = item.map_err(|e| Error::storage(format!("rename v_idx scan: {e}")))?;
        if !k.starts_with(vidx_prefix.as_bytes()) {
            break;
        }
        if let Some(rest) = k.get(vidx_prefix.len()..) {
            if let Some(colon) = rest.iter().position(|&b| b == b':') {
                if let Some(id) = rest
                    .get(..colon)
                    .and_then(|b| std::str::from_utf8(b).ok())
                    .and_then(|s| s.parse::<u64>().ok())
                {
                    if id <= epoch.highest_row {
                        candidate_rows.insert(id);
                    }
                }
            }
        }
    }

    let mut sorted_ids: Vec<u64> = candidate_rows.into_iter().collect();
    sorted_ids.sort_unstable();
    let mut baselines_cache: HashMap<u64, Option<Vec<u8>>> = HashMap::new();
    let mut out = Vec::with_capacity(sorted_ids.len());

    for row_id in sorted_ids {
        let Some((source, raw_tuple_bytes)) = resolve_row_in_epoch(
            engine,
            current_table,
            epoch_idx,
            epochs,
            row_id,
            snapshot_ts,
            &mut baselines_cache,
        )?
        else {
            continue;
        };
        let mut tuple: Tuple = super::row_format_v2::decode_row_auto(&raw_tuple_bytes)
            .map_err(|e| Error::storage(format!("failed to deserialize archived row {row_id}: {e}")))?;
        tuple.row_id = Some(row_id);
        if let (Some(layout), ImageSource::Version(written)) = (archive_layout.as_deref(), source) {
            let time = engine
                .snapshot_manager()
                .version_layout_time(&epoch.archive_table, row_id, written)?;
            layout.bring_forward_until(current_table, time, snapshot_ts, &mut tuple)?;
        }
        engine
            .snapshot_manager()
            .normalize_snapshot_tuple(&epoch.archive_table, row_id, source, &mut tuple)?;
        super::row_shape::shape_tuple(&mut tuple, target_width, missing.as_ref());
        out.push(tuple);
    }

    Ok(out)
}

fn resolve_row_in_epoch(
    engine: &StorageEngine,
    current_table: &str,
    epoch_idx: usize,
    epochs: &[RenameLineageEpoch],
    row_id: u64,
    snapshot_ts: u64,
    baselines_cache: &mut HashMap<u64, Option<Vec<u8>>>,
) -> Result<Option<(ImageSource, Vec<u8>)>> {
    let Some(epoch) = epochs.get(epoch_idx) else {
        return Ok(None);
    };
    if row_id > epoch.highest_row {
        return Ok(None);
    }
    let archive = &epoch.archive_table;
    let db = engine.db();

    // 1. Probe `v_idx:{archive}:{row_id}:` at or before `snapshot_ts`.
    let row_vidx_prefix = format!("v_idx:{archive}:{row_id}:");
    let seek_key = format!("{row_vidx_prefix}{:020}", u64::MAX - snapshot_ts);
    let mut iter = db.iterator_opt(
        IteratorMode::From(seek_key.as_bytes(), Direction::Forward),
        bounded_read_options(row_vidx_prefix.as_bytes()),
    );
    if let Some(item) = iter.next() {
        let (k, v) = item.map_err(|e| Error::storage(format!("archive v_idx seek: {e}")))?;
        if k.starts_with(row_vidx_prefix.as_bytes()) {
            if super::time_travel::is_delete_event(&v) {
                return Ok(None);
            }
            let Some(raw_be) = v.get(0..8).and_then(|b| <[u8; 8]>::try_from(b).ok()) else {
                return Ok(None);
            };
            let encoded_ts = u64::from_be_bytes(raw_be);
            let elided = (encoded_ts & (1u64 << 63)) != 0;
            let written_ts = encoded_ts & !(1u64 << 63);
            if !elided {
                let vkey = format!("v:{archive}:{row_id}:{written_ts}");
                if let Some(raw_val) = db
                    .get(vkey.as_bytes())
                    .map_err(|e| Error::storage(format!("archive v get: {e}")))?
                {
                    let opened = tde::open(engine.key_manager_ref(), &raw_val)?;
                    return Ok(Some((ImageSource::Version(written_ts), opened.into_owned())));
                }
            }
            // Elided latest pre-rename version: its image is the row's baseline at `epoch.renamed_at`.
            let base = baseline_at_rename(engine, current_table, epoch_idx, epochs, row_id, baselines_cache)?;
            return Ok(base.map(|b| (ImageSource::Version(written_ts), b)));
        }
    }

    // 2. Check if ANY `v_idx:{archive}:{row_id}:*` entry exists (meaning all are > `snapshot_ts`).
    let any_vidx = db
        .iterator_opt(
            IteratorMode::From(row_vidx_prefix.as_bytes(), Direction::Forward),
            bounded_read_options(row_vidx_prefix.as_bytes()),
        )
        .next()
        .and_then(|r| r.ok())
        .is_some_and(|(k, _)| k.starts_with(row_vidx_prefix.as_bytes()));
    if any_vidx {
        // Row was inserted after `snapshot_ts` (before rename).
        return Ok(None);
    }

    // 3. Check `vmeta:` COPY range markers on `archive`.
    if let Some(marker_ts) = engine.snapshot_manager().covering_vmeta_ts(archive, row_id) {
        if snapshot_ts < marker_ts {
            return Ok(None);
        }
    }

    // 4. Unversioned pre-rename row that existed at `snapshot_ts`: reconstruct baseline at `epoch.renamed_at`.
    let base = baseline_at_rename(engine, current_table, epoch_idx, epochs, row_id, baselines_cache)?;
    Ok(base.map(|b| (ImageSource::Current, b)))
}

fn baseline_at_rename(
    engine: &StorageEngine,
    current_table: &str,
    epoch_idx: usize,
    epochs: &[RenameLineageEpoch],
    row_id: u64,
    cache: &mut HashMap<u64, Option<Vec<u8>>>,
) -> Result<Option<Vec<u8>>> {
    if let Some(cached) = cache.get(&row_id) {
        return Ok(cached.clone());
    }
    let Some(epoch) = epochs.get(epoch_idx) else {
        return Ok(None);
    };
    let val = if epoch_idx + 1 < epochs.len() {
        resolve_row_in_epoch(
            engine,
            current_table,
            epoch_idx + 1,
            epochs,
            row_id,
            epoch.renamed_at,
            &mut HashMap::new(),
        )?
        .map(|(_, bytes)| bytes)
    } else {
        engine
            .snapshot_manager()
            .read_at_snapshot_sourced(current_table, row_id, epoch.renamed_at)?
            .map(|(_, bytes)| bytes)
    };
    cache.insert(row_id, val.clone());
    Ok(val)
}

/// Scan all versions of `table_name` in `[start_ts, end_ts]` across `meta:table_lineage:{inc}`
/// epochs and the current table name, bringing each version forward to today's schema layout.
pub fn scan_versions_between_tuples(
    engine: &StorageEngine,
    table_name: &str,
    start_ts: u64,
    end_ts: u64,
    target_width: usize,
) -> Result<Vec<Tuple>> {
    engine.check_table_readable(table_name)?;
    if super::ddl_journal::current_non_empty().is_some_and(|j| j.is_created_in_journal(table_name)) || end_ts < start_ts
    {
        return Ok(Vec::new());
    }

    let snapshot_mgr = engine.snapshot_manager();
    let epochs = if engine.versioned_snapshot_schema() {
        match engine.catalog().main_table_incarnation(table_name)? {
            Some(inc) => load_lineage(engine, inc)?,
            None => Vec::new(),
        }
    } else {
        Vec::new()
    };

    if epochs.is_empty() {
        let versions = snapshot_mgr.scan_versions_between(table_name, start_ts, end_ts)?;
        let mut tuples = Vec::with_capacity(versions.len());
        for (row_id, timestamp, value_bytes) in versions {
            match super::row_format_v2::decode_row_auto(&value_bytes) {
                Ok(mut tuple) => {
                    tuple.row_id = Some(row_id);
                    snapshot_mgr.bring_version_forward(
                        table_name,
                        row_id,
                        ImageSource::Version(timestamp),
                        &mut tuple,
                    )?;
                    engine.shape_version_row(table_name, target_width, &mut tuple)?;
                    tuples.push(tuple);
                }
                Err(e) => {
                    tracing::warn!(
                        "Failed to deserialize version at row_id={}, timestamp={}: {} (data len={})",
                        row_id,
                        timestamp,
                        e,
                        value_bytes.len()
                    );
                }
            }
        }
        return Ok(tuples);
    }

    let last_renamed_at = epochs.last().map_or(0, |e| e.renamed_at);
    let mut tagged_versions: Vec<(u64, u64, Option<usize>, Vec<u8>)> = Vec::new();
    for (idx, epoch) in epochs.iter().enumerate() {
        let epoch_start = idx
            .checked_sub(1)
            .and_then(|prev| epochs.get(prev))
            .map_or(0, |e| e.renamed_at);
        if start_ts < epoch.renamed_at && end_ts >= epoch_start {
            for (row_id, ts, bytes) in snapshot_mgr.scan_versions_between(&epoch.archive_table, start_ts, end_ts)? {
                tagged_versions.push((row_id, ts, Some(idx), bytes));
            }
        }
    }
    if end_ts >= last_renamed_at {
        for (row_id, ts, bytes) in snapshot_mgr.scan_versions_between(table_name, start_ts, end_ts)? {
            tagged_versions.push((row_id, ts, None, bytes));
        }
    }

    tagged_versions.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));

    let mut epoch_layouts: Vec<Option<std::sync::Arc<TableLayout>>> = Vec::with_capacity(epochs.len());
    for epoch in &epochs {
        epoch_layouts.push(snapshot_mgr.table_layout(&epoch.archive_table)?);
    }
    let current_layout = snapshot_mgr.table_layout(table_name)?;

    let mut tuples = Vec::with_capacity(tagged_versions.len());
    for (row_id, timestamp, epoch_idx_opt, value_bytes) in tagged_versions {
        match super::row_format_v2::decode_row_auto(&value_bytes) {
            Ok(mut tuple) => {
                tuple.row_id = Some(row_id);
                let source_table = epoch_idx_opt
                    .and_then(|idx| epochs.get(idx))
                    .map_or(table_name, |e| e.archive_table.as_str());
                let layout_time = snapshot_mgr.version_layout_time(source_table, row_id, timestamp)?;
                if let Some(start_epoch) = epoch_idx_opt {
                    if let Some(layout) = epoch_layouts.get(start_epoch).and_then(Option::as_deref) {
                        if layout.changed_since(timestamp) {
                            layout.bring_forward(table_name, layout_time, &mut tuple)?;
                        }
                    }
                    for later_idx in (start_epoch + 1)..epochs.len() {
                        let expected_cut = later_idx
                            .checked_sub(1)
                            .and_then(|prev| epochs.get(prev))
                            .map(|e| e.renamed_at);
                        if let Some(layout) = epoch_layouts.get(later_idx).and_then(Option::as_deref) {
                            if layout.changed_since(timestamp) {
                                layout.bring_forward_ignoring_cut(table_name, layout_time, expected_cut, &mut tuple)?;
                            }
                        }
                    }
                }
                if let Some(layout) = current_layout.as_deref() {
                    if layout.changed_since(timestamp) {
                        layout.bring_forward_ignoring_cut(
                            table_name,
                            layout_time,
                            Some(last_renamed_at),
                            &mut tuple,
                        )?;
                    }
                }
                snapshot_mgr.normalize_snapshot_tuple(
                    table_name,
                    row_id,
                    ImageSource::Version(timestamp),
                    &mut tuple,
                )?;
                engine.shape_version_row(table_name, target_width, &mut tuple)?;
                tuples.push(tuple);
            }
            Err(e) => {
                tracing::warn!(
                    "Failed to deserialize version at row_id={}, timestamp={}: {} (data len={})",
                    row_id,
                    timestamp,
                    e,
                    value_bytes.len()
                );
            }
        }
    }

    Ok(tuples)
}
