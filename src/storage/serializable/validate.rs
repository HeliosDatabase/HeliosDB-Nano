//! Backward commit-time validation (`Kung & Robinson 1981`) with converge-then-stamp (`H2`).

use std::ops::Bound;

use crate::error::SerializationKind;
use crate::storage::StorageEngine;
use crate::{Error, Result, Tuple};

use super::predicate::tuple_matches_bounds;
use super::read_set::{PredKind, TableKey, TableReads};
use super::write_log::WriteLogEntry;
use super::SerializableTxn;

/// Candidate row-image fetch budget in Phase `Pre` (outside the ordered commit window).
pub const PRE_FETCH_BUDGET: usize = 4_096;

/// Tight candidate row-image fetch budget in Phase `Delta` (`H2`: inside the commit window).
pub const DELTA_FETCH_BUDGET: usize = 32;

/// Maximum convergence passes in Phase `Pre` (`H2`).
pub const MAX_PRE_PASSES: usize = 3;

/// Stop iterating Phase `Pre` once a pass inspects fewer than this many new log entries (`H2`).
pub const PRE_CONVERGE_THRESHOLD: usize = 8;

/// Validation phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValidationPhase {
    Pre,
    Delta,
}

impl ValidationPhase {
    pub fn fetch_budget(self) -> usize {
        match self {
            Self::Pre => PRE_FETCH_BUDGET,
            Self::Delta => DELTA_FETCH_BUDGET,
        }
    }
}

/// Run `H2` converge-then-stamp pre-validation before allocating a commit timestamp.
pub fn pre_validate_converging(engine: &StorageEngine, ser: &SerializableTxn) -> Result<()> {
    if ser.is_read_only() {
        return Ok(());
    }
    for _ in 0..MAX_PRE_PASSES {
        let upto = engine.conflict_registry().applied_watermark_combined();
        let after = ser.validated_upto().max(ser.snapshot_ts());
        if upto <= after {
            ser.advance_validated_upto(after);
            break;
        }
        let inspected = validate_range(engine, ser, after, upto, ValidationPhase::Pre)?;
        ser.advance_validated_upto(upto);
        if inspected < PRE_CONVERGE_THRESHOLD {
            break;
        }
    }
    Ok(())
}

/// Run Phase `Delta` inside the ordered commit window for `commit_ts`.
pub fn delta_validate(
    engine: &StorageEngine,
    ser: &SerializableTxn,
    commit_ts: u64,
    owner_lock_id: Option<u64>,
) -> Result<()> {
    delta_validate_with_reader(
        Some(engine.table_locks()),
        ser,
        commit_ts,
        owner_lock_id,
        &|table, row_id, ts| engine.read_row_version(table, row_id, ts),
    )
}

/// Run Phase `Delta` using an arbitrary snapshot row-version reader (used directly inside
/// `Transaction::commit_with_timestamp_inner` when no `&StorageEngine` handle is held).
pub(crate) fn delta_validate_with_reader(
    table_locks: Option<&crate::storage::table_locks::TableLocks>,
    ser: &SerializableTxn,
    commit_ts: u64,
    owner_lock_id: Option<u64>,
    row_reader: &dyn Fn(&str, u64, u64) -> Result<Option<Tuple>>,
) -> Result<()> {
    if ser.is_read_only() {
        return Ok(());
    }
    let after = ser.validated_upto().max(ser.snapshot_ts());
    let upto = commit_ts.saturating_sub(1);
    let delta_start = std::time::Instant::now();
    validate_range_inner(
        table_locks,
        ser,
        after,
        upto,
        ValidationPhase::Delta,
        owner_lock_id,
        row_reader,
    )?;
    ser.registry()
        .stats()
        .validation_delta_micros
        .record(delta_start.elapsed().as_micros() as u64);
    Ok(())
}

/// Validate a transaction with an empty write set that performed non-snapshot reads
/// (e.g. a branch read or an `UPDATE`/`DELETE` matching 0 rows).
pub fn validate_non_writing(engine: &StorageEngine, ser: &SerializableTxn) -> Result<()> {
    if ser.is_read_only() || !ser.needs_validation_when_empty() {
        ser.registry()
            .stats()
            .serializable_commits_read_only
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Ok(());
    }
    let upper = engine.current_timestamp();
    let timeout = engine.table_locks().timeout();
    engine
        .conflict_registry()
        .wait_applied_at_or_below(upper, timeout)
        .map_err(|()| abort_conflict(ser, "order_wait_timeout", None, None))?;
    let after = ser.validated_upto().max(ser.snapshot_ts());
    validate_range(engine, ser, after, upper, ValidationPhase::Pre)?;
    ser.registry()
        .stats()
        .serializable_commits_validated
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    Ok(())
}

fn validate_range(
    engine: &StorageEngine,
    ser: &SerializableTxn,
    after: u64,
    upto: u64,
    phase: ValidationPhase,
) -> Result<usize> {
    validate_range_with_owner(engine, ser, after, upto, phase, None)
}

fn validate_range_with_owner(
    engine: &StorageEngine,
    ser: &SerializableTxn,
    after: u64,
    upto: u64,
    phase: ValidationPhase,
    owner_lock_id: Option<u64>,
) -> Result<usize> {
    validate_range_inner(
        Some(engine.table_locks()),
        ser,
        after,
        upto,
        phase,
        owner_lock_id,
        &|table, row_id, ts| engine.read_row_version(table, row_id, ts),
    )
}

fn validate_range_inner(
    table_locks: Option<&crate::storage::table_locks::TableLocks>,
    ser: &SerializableTxn,
    after: u64,
    upto: u64,
    phase: ValidationPhase,
    owner_lock_id: Option<u64>,
    row_reader: &dyn Fn(&str, u64, u64) -> Result<Option<Tuple>>,
) -> Result<usize> {
    let snapshot_ts = ser.snapshot_ts();
    let table_snapshots: Vec<(TableKey, TableReads)> = ser.clone_table_reads();
    if table_snapshots.is_empty() {
        return Ok(0);
    }

    let write_log = ser.registry().write_log();
    let budget = phase.fetch_budget();
    let mut total_entries_inspected = 0usize;
    let mut total_fetches = 0usize;

    for (key, reads) in &table_snapshots {
        // Exclusive DDL lock held or wanted by another owner on a table we read is an immediate conflict.
        if phase == ValidationPhase::Delta
            && table_locks.is_some_and(|tl| tl.has_foreign_exclusive_activity(key.level, &key.table, owner_lock_id))
        {
            return Err(abort_conflict(ser, "schema", Some(&key.table), None));
        }

        let mut candidates: Vec<(u64, u64)> = Vec::new();
        let scan_outcome: std::result::Result<usize, (&'static str, Option<u64>)> =
            write_log.with_table_log(key, |opt_log| {
                let Some(log) = opt_log else {
                    return Ok(0);
                };
                if reads.has_data_reads() && snapshot_ts < log.overflow_floor {
                    return Err(("write_log_overflow", None));
                }
                let mut entries_seen = 0usize;
                for (&ts, entry) in log.entries.range((Bound::Excluded(after), Bound::Unbounded)) {
                    entries_seen += 1;
                    match entry {
                        WriteLogEntry::Schema { owner } => {
                            if Some(*owner) != owner_lock_id && *owner != ser.txn_id() {
                                return Err(("schema", None));
                            }
                        }
                        WriteLogEntry::Coarse => {
                            if reads.has_data_reads() {
                                return Err(("rw_table", None));
                            }
                        }
                        WriteLogEntry::Rows(ids) => {
                            if ts <= upto && reads.has_data_reads() {
                                match reads {
                                    TableReads::Schema => {}
                                    TableReads::Whole => return Err(("rw_table", None)),
                                    TableReads::Preds { rows, .. } => {
                                        for &r in ids {
                                            if rows.contains(&r) {
                                                return Err(("rw_row", Some(r)));
                                            }
                                            candidates.push((r, ts));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(entries_seen)
            });

        match scan_outcome {
            Ok(seen) => {
                total_entries_inspected = total_entries_inspected.saturating_add(seen);
            }
            Err((reason, opt_row)) => {
                let row_desc = opt_row.map(|r| format!("row {r}"));
                return Err(abort_conflict(ser, reason, Some(&key.table), row_desc));
            }
        }

        if candidates.is_empty() {
            continue;
        }

        let TableReads::Preds { preds, all_exact, .. } = reads else {
            continue;
        };

        let need_old_image = !*all_exact || preds.iter().any(|p| p.kind == PredKind::Exists);

        for (row_id, write_ts) in candidates {
            total_fetches += 1;
            if total_fetches > budget {
                return Err(abort_conflict(
                    ser,
                    "validation_budget",
                    Some(&key.table),
                    Some(format!("row {row_id}")),
                ));
            }
            let new_img: Option<Tuple> = match row_reader(&key.table, row_id, write_ts) {
                Ok(t) => t,
                Err(_) => {
                    return Err(abort_conflict(
                        ser,
                        "schema",
                        Some(&key.table),
                        Some(format!("row {row_id}")),
                    ));
                }
            };
            let old_img: Option<Tuple> = if need_old_image {
                match row_reader(&key.table, row_id, snapshot_ts) {
                    Ok(t) => t,
                    Err(_) => {
                        return Err(abort_conflict(
                            ser,
                            "schema",
                            Some(&key.table),
                            Some(format!("row {row_id}")),
                        ));
                    }
                }
            } else {
                None
            };

            for pred in preds {
                let new_matches = new_img.as_ref().is_some_and(|t| tuple_matches_bounds(t, &pred.bounds));
                let old_matches = old_img.as_ref().is_some_and(|t| tuple_matches_bounds(t, &pred.bounds));
                let conflict = match pred.kind {
                    PredKind::Rows => new_matches || (!*all_exact && old_matches),
                    PredKind::Exists => old_matches != new_matches,
                };
                if conflict {
                    return Err(abort_conflict(
                        ser,
                        "rw_predicate",
                        Some(&key.table),
                        Some(format!("row {row_id}")),
                    ));
                }
            }
        }
    }

    if phase == ValidationPhase::Delta && total_fetches > 0 {
        ser.registry()
            .stats()
            .delta_image_fetch_passes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    Ok(total_entries_inspected)
}

fn abort_conflict(ser: &SerializableTxn, reason: &'static str, table: Option<&str>, key: Option<String>) -> Error {
    ser.registry().stats().note_failure(reason, table);
    Error::SerializationFailure {
        kind: SerializationKind::ReadWriteDependency,
        reason,
        table: table.map(ToString::to_string),
        key,
    }
}
