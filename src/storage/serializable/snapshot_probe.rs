//! `H1` (Stage B): exact snapshot-validated and statement-fresh index probes for
//! `REPEATABLE READ`, `SERIALIZABLE`, and `READ COMMITTED` own-write reads.
//!
//! Combines ART candidate row IDs with row IDs recorded in `WriteLog` strictly after
//! `snapshot_ts` (for pinned snapshots) or reads committed storage directly (for
//! statement-fresh `READ COMMITTED`), and merges the transaction's own staged writes
//! (honouring `StatementView`). Falls back to `None` (caller runs the full scan)
//! whenever exact reconstruction is unavailable or uncommitted index removals exist.

use std::collections::HashSet;

use crate::storage::table_locks::MAIN_LEVEL;
use crate::storage::{StorageEngine, Transaction};
use crate::{Result, Tuple};

use super::read_set::TableKey;

/// Maximum candidate rows resolved by a snapshot probe before falling back to a scan.
pub const MAX_SNAPSHOT_PROBE_CANDIDATES: usize = 2_048;

/// Reconstruct the exact set of tuples at `txn.snapshot_timestamp()` that could possibly
/// match an indexed predicate whose current ART lookup returned `art_row_ids`.
///
/// Returns `Ok(None)` when exact reconstruction is unavailable so the caller falls back
/// seamlessly to `txn_base_tuples`. Returned tuples still need the SQL filter re-applied
/// by the caller (since a candidate's `snapshot_ts` image may have had a different key).
pub fn probe_rows_at_snapshot(
    engine: &StorageEngine,
    txn: &Transaction,
    table_name: &str,
    art_row_ids: &[u64],
) -> Result<Option<Vec<Tuple>>> {
    if !engine.time_travel_enabled() || engine.is_branch_active() || txn.is_on_branch() {
        return Ok(None);
    }
    if art_row_ids.len() > MAX_SNAPSHOT_PROBE_CANDIDATES {
        return Ok(None);
    }
    // If any active transaction removed an index entry from this table without committing,
    // an ART lookup could miss a still-committed row at `snapshot_ts`.
    if engine.has_uncommitted_index_removals_for_table(table_name) {
        return Ok(None);
    }
    let ser_reg = engine.serializable_registry();
    let snapshot_ts = txn.snapshot_id();
    if !ser_reg.is_log_covering_snapshot(snapshot_ts) {
        return Ok(None);
    }

    let key = TableKey::new(MAIN_LEVEL, table_name);
    let Some(logged_since) =
        ser_reg
            .write_log()
            .rows_written_since_exact(&key, snapshot_ts, MAX_SNAPSHOT_PROBE_CANDIDATES)
    else {
        return Ok(None);
    };

    let mut candidate_ids: HashSet<u64> = HashSet::with_capacity(art_row_ids.len().saturating_add(logged_since.len()));
    candidate_ids.extend(art_row_ids.iter().copied());
    candidate_ids.extend(logged_since);
    if candidate_ids.len() > MAX_SNAPSHOT_PROBE_CANDIDATES {
        return Ok(None);
    }

    let view = txn.store_view();
    let mut base_tuples = Vec::with_capacity(candidate_ids.len());
    for row_id in candidate_ids {
        if txn.is_row_masked_by_ddl(table_name, row_id) {
            continue;
        }
        let row = match view.as_deref() {
            Some(view) => engine.read_row_in_view(table_name, row_id, view)?,
            None => engine.read_row_version(table_name, row_id, snapshot_ts)?,
        };
        if let Some(tuple) = row {
            base_tuples.push(tuple);
        }
    }

    merge_txn_writes_for_table(engine, txn, table_name, None, base_tuples)
}

/// Reconstruct the exact candidate tuples for a statement-fresh `READ COMMITTED`
/// transaction that has staged writes on `table_name`, combining current ART
/// candidate `art_row_ids` with `txn`'s staged write set and insert log.
///
/// Unlike `probe_rows_at_snapshot`, committed rows are fetched directly from
/// current row storage (`get_row_by_id`), so this works regardless of whether
/// `time_travel_enabled` is true or false. Returns `Ok(None)` when exact
/// reconstruction is unavailable (active branch, uncommitted DDL in `txn`,
/// uncommitted index removals on `table_name`, or candidate count above
/// `MAX_SNAPSHOT_PROBE_CANDIDATES`), letting the caller fall back to `txn_base_tuples`.
pub fn probe_rows_statement_fresh(
    engine: &StorageEngine,
    txn: &Transaction,
    table_name: &str,
    schema: &crate::Schema,
    art_row_ids: &[u64],
) -> Result<Option<Vec<Tuple>>> {
    if engine.is_branch_active() || txn.is_on_branch() {
        return Ok(None);
    }
    if txn.existing_ddl_journal().is_some_and(|j| !j.is_empty()) {
        return Ok(None);
    }
    if art_row_ids.len() > MAX_SNAPSHOT_PROBE_CANDIDATES {
        return Ok(None);
    }
    if engine.has_foreign_uncommitted_index_removals_for_table(table_name, txn) {
        return Ok(None);
    }

    let width = schema.columns.len();
    let mut base_tuples = Vec::with_capacity(art_row_ids.len());
    for &row_id in art_row_ids {
        if txn.is_row_masked_by_ddl(table_name, row_id) {
            continue;
        }
        // O(1) own-write overlay before reading committed storage:
        // avoids a RocksDB read + decompression when `txn` already wrote `row_id`.
        match txn.staged_row_state(table_name, row_id)? {
            Some(None) => continue,
            Some(Some(mut own_tuple)) => {
                if own_tuple.values.len() != width {
                    engine.shape_row(table_name, width, &mut own_tuple)?;
                }
                base_tuples.push(own_tuple);
            }
            None => {
                if let Some(tuple) = engine.get_row_by_id(table_name, row_id, schema)? {
                    base_tuples.push(tuple);
                }
            }
        }
    }

    // When `txn` has neither staged inserts nor moved/deleted any indexed keys on `table_name`,
    // `art_row_ids` already covers every possible candidate row and `staged_row_state` above
    // overlaid `txn`'s payload updates in O(1) — skip the O(|write_set|) scan!
    if !txn.has_staged_inserts_for_table(table_name) && !txn.has_own_index_removal_for_table(table_name) {
        return Ok(Some(base_tuples));
    }

    merge_txn_writes_for_table(engine, txn, table_name, Some(width), base_tuples)
}

fn merge_txn_writes_for_table(
    engine: &StorageEngine,
    txn: &Transaction,
    table_name: &str,
    col_count: Option<usize>,
    base_tuples: Vec<Tuple>,
) -> Result<Option<Vec<Tuple>>> {
    if !txn.has_writes_for_table(table_name) {
        return Ok(Some(base_tuples));
    }
    let resolved_cols = col_count.or_else(|| {
        engine
            .catalog()
            .get_table_schema(table_name)
            .ok()
            .map(|s| s.columns.len())
    });
    let shape = resolved_cols.and_then(|cols| engine.row_shape(table_name, cols).ok());
    let merged = match &shape {
        Some(sh) => txn.merge_with_write_set_shaped(table_name, base_tuples, sh)?,
        None => txn.merge_with_write_set(table_name, base_tuples)?,
    };
    Ok(Some(merged))
}
