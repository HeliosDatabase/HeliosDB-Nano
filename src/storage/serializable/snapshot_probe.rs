//! `H1` (Stage B): exact snapshot-validated index probes for `REPEATABLE READ` and `SERIALIZABLE`.
//!
//! Combines ART candidate row IDs with row IDs recorded in `WriteLog` strictly after
//! `snapshot_ts`, resolves each candidate at `snapshot_ts` via `read_row_version`, and
//! merges the transaction's own staged writes (honouring `StatementView`). Falls back to
//! `None` (caller runs the full snapshot scan) whenever the write log carries a `Coarse`,
//! `Schema`, or overflow entry, or when uncommitted index removals exist on the table.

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

    let mut base_tuples = Vec::with_capacity(candidate_ids.len());
    for row_id in candidate_ids {
        if txn.is_row_masked_by_ddl(table_name, row_id) {
            continue;
        }
        if let Some(tuple) = engine.read_row_version(table_name, row_id, snapshot_ts)? {
            base_tuples.push(tuple);
        }
    }

    if txn.has_writes_for_table(table_name) {
        let shape = engine
            .catalog()
            .get_table_schema(table_name)
            .ok()
            .and_then(|s| engine.row_shape(table_name, s.columns.len()).ok());
        let merged = match &shape {
            Some(sh) => txn.merge_with_write_set_shaped(table_name, base_tuples, sh)?,
            None => txn.merge_with_write_set(table_name, base_tuples)?,
        };
        Ok(Some(merged))
    } else {
        Ok(Some(base_tuples))
    }
}
