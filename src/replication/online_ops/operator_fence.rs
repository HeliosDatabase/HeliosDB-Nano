//! Reversible operator `FENCE` and `UNFENCE` (`NANO-OPERATOR-FENCE.json`).

use super::{CheckRow, OnlineOpError};
use crate::replication::archiver::ArchiveService;
use crate::replication::fence::{
    push_session_termination, read_fenced_record, read_operator_fence_record, OperatorFenceRecord, SharedArchive,
    ARCHIVE_SEAL_TIMEOUT, DRAIN_TIMEOUT, OPERATOR_FENCE_FILE,
};
use crate::replication::ha_state::{ha_state, HARole};
use crate::replication::history::{read_primary_history, remove_record_in, write_new_record_in, HistoryError};
use crate::standby_posture::{
    clear_operator_fence, fence_status, format_unix_secs, note_fence_incomplete, note_fenced, note_fencing,
    operator_fenced_write_message, FenceStatus,
};
use crate::storage::replication_records::RECORD_FORMAT;
use crate::storage::StorageEngine;
use std::collections::HashSet;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

fn unix_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// Preflight checks for `FENCE CHECK`.
pub fn evaluate_fence_checks(engine: &StorageEngine, data_dir: Option<&Path>) -> Vec<CheckRow> {
    let mut rows = Vec::new();
    let role = ha_state().get_role();
    if role == HARole::Standby || engine.is_physical_standby() {
        rows.push(CheckRow {
            check: "role",
            ok: false,
            detail: "FENCE runs on a primary or standalone server node; this node is a standby".to_string(),
        });
        return rows;
    }
    rows.push(CheckRow {
        check: "role",
        ok: true,
        detail: format!("node role is {}", role.as_str()),
    });

    let Some(dir) = data_dir else {
        rows.push(CheckRow {
            check: "persistence",
            ok: false,
            detail: "FENCE requires a persistent data directory (not in-memory)".to_string(),
        });
        return rows;
    };
    rows.push(CheckRow {
        check: "persistence",
        ok: true,
        detail: format!("durable record in {}", dir.join(OPERATOR_FENCE_FILE).display()),
    });

    match read_fenced_record(dir) {
        Ok(Some(rec)) => {
            rows.push(CheckRow {
                check: "superseded",
                ok: false,
                detail: format!(
                    "already superseded by epoch {} at {} (NANO-FENCED.json); run DEMOTE TO '<host:port>' instead",
                    rec.fenced_by_epoch,
                    format_unix_secs(rec.fenced_at)
                ),
            });
            return rows;
        }
        Err(err) => {
            rows.push(CheckRow {
                check: "superseded",
                ok: false,
                detail: err,
            });
            return rows;
        }
        Ok(None) => {
            rows.push(CheckRow {
                check: "superseded",
                ok: true,
                detail: "not superseded by a standby promotion".to_string(),
            });
        }
    }

    let epoch = engine.replication_epoch();
    let seq = engine.db().latest_sequence_number();
    rows.push(CheckRow {
        check: "epoch",
        ok: true,
        detail: format!("will fence at current epoch {epoch} (current sequence {seq}, epoch is not bumped)"),
    });
    rows
}

/// Execute operator `FENCE` on a blocking worker, returning `(epoch, final_sequence, fenced_at)`.
pub fn execute_operator_fence(
    engine: &StorageEngine,
    data_dir: &Path,
    archive: Option<&SharedArchive>,
) -> Result<(u64, u64, u64), OnlineOpError> {
    let role = ha_state().get_role();
    if role == HARole::Standby || engine.is_physical_standby() {
        return Err(OnlineOpError {
            sqlstate: "55000",
            message: "FENCE runs on a primary or standalone server node; this node is a physical standby".to_string(),
            hint: None,
        });
    }
    match read_fenced_record(data_dir) {
        Ok(Some(rec)) => {
            return Err(OnlineOpError {
                sqlstate: "55000",
                message: format!(
                    "this node was already fenced by a standby promotion at epoch {} (NANO-FENCED.json); run DEMOTE TO '<host:port>' instead",
                    rec.fenced_by_epoch
                ),
                hint: None,
            });
        }
        Err(err) => {
            return Err(OnlineOpError {
                sqlstate: "55000",
                message: err,
                hint: None,
            });
        }
        Ok(None) => {}
    }

    // Idempotent if already operator-fenced.
    match read_operator_fence_record(data_dir) {
        Ok(Some(existing)) => {
            engine
                .write_gate()
                .fence(operator_fenced_write_message(existing.epoch, existing.fenced_at));
            ha_state().set_read_only(true);
            note_fenced(FenceStatus {
                epoch: existing.epoch,
                by_epoch: existing.epoch,
                by_node: Uuid::nil(),
                at: existing.fenced_at,
                final_sequence: Some(existing.final_sequence),
                incomplete: None,
            });
            return Ok((existing.epoch, existing.final_sequence, existing.fenced_at));
        }
        Err(err) => {
            return Err(OnlineOpError {
                sqlstate: "55000",
                message: err,
                hint: None,
            });
        }
        Ok(None) => {}
    }

    let epoch = engine.replication_epoch();
    let history = read_primary_history(data_dir).ok().flatten();
    let attached_standbys: Vec<Uuid> = ha_state().get_standbys().into_iter().map(|s| s.node_id).collect();
    let at = unix_secs();

    engine.write_gate().fence(operator_fenced_write_message(epoch, at));
    ha_state().set_read_only(true);
    note_fencing(epoch, epoch, Uuid::nil(), at);
    push_session_termination(epoch, at);

    if !engine.write_gate().wait_for_writes(DRAIN_TIMEOUT) {
        let why = format!("in-flight write did not drain within {} s", DRAIN_TIMEOUT.as_secs());
        note_fence_incomplete(why.clone());
        return Err(OnlineOpError {
            sqlstate: "55000",
            message: format!("operator fence incomplete: {why}"),
            hint: None,
        });
    }
    if let Err(err) = engine.db().flush_wal(true) {
        let why = format!("WAL fsync after operator fence failed: {err}");
        note_fence_incomplete(why.clone());
        return Err(OnlineOpError {
            sqlstate: "55000",
            message: format!("operator fence incomplete: {why}"),
            hint: None,
        });
    }

    let final_sequence = engine.db().latest_sequence_number();
    let record = OperatorFenceRecord {
        format: RECORD_FORMAT,
        history,
        epoch,
        fenced_at: at,
        final_sequence,
        attached_standbys,
        reason: "operator FENCE".to_string(),
    };
    match write_new_record_in(data_dir, OPERATOR_FENCE_FILE, &record) {
        Ok(()) => {}
        Err(HistoryError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(err) => {
            let why = format!(
                "could not record {} ({err})",
                data_dir.join(OPERATOR_FENCE_FILE).display()
            );
            note_fence_incomplete(why.clone());
            return Err(OnlineOpError {
                sqlstate: "55000",
                message: format!("operator fence incomplete: {why}"),
                hint: None,
            });
        }
    }

    note_fenced(FenceStatus {
        epoch,
        by_epoch: epoch,
        by_node: Uuid::nil(),
        at,
        final_sequence: Some(final_sequence),
        incomplete: None,
    });
    engine.set_index_snapshots_on_close(false);
    engine.set_row_counter_flush_on_close(false);

    if let Some(slot) = archive {
        let sealer = slot.lock().as_ref().map(ArchiveService::sealer);
        if let Some(sealer) = sealer {
            if let Err(reason) = sealer.seal_through(final_sequence, ARCHIVE_SEAL_TIMEOUT) {
                tracing::warn!("archive seal during operator FENCE stopped early: {reason}");
            }
        }
    }

    tracing::warn!(
        "replication: operator FENCE completed at epoch {epoch}, final sequence {final_sequence}; writes refused, reads served"
    );
    Ok((epoch, final_sequence, at))
}

/// Preflight checks for `UNFENCE [CHECK] [FORCE]`.
pub fn evaluate_unfence_checks(
    engine: &StorageEngine,
    data_dir: Option<&Path>,
    force: bool,
) -> (Vec<CheckRow>, Result<(u64, String), OnlineOpError>) {
    let mut rows = Vec::new();
    let role = ha_state().get_role();
    if role == HARole::Standby || engine.is_physical_standby() {
        let msg = "UNFENCE runs on a primary or standalone server node; this node is a standby".to_string();
        rows.push(CheckRow {
            check: "role",
            ok: false,
            detail: msg.clone(),
        });
        return (
            rows,
            Err(OnlineOpError {
                sqlstate: "55000",
                message: msg,
                hint: None,
            }),
        );
    }
    rows.push(CheckRow {
        check: "role",
        ok: true,
        detail: format!("node role is {}", role.as_str()),
    });

    let Some(dir) = data_dir else {
        let msg = "UNFENCE requires a persistent data directory".to_string();
        rows.push(CheckRow {
            check: "persistence",
            ok: false,
            detail: msg.clone(),
        });
        return (
            rows,
            Err(OnlineOpError {
                sqlstate: "55000",
                message: msg,
                hint: None,
            }),
        );
    };

    // Never unfence a primary superseded by a higher-epoch promotion (even with FORCE).
    match read_fenced_record(dir) {
        Ok(Some(rec)) => {
            let msg = format!(
                "cannot UNFENCE: this primary was superseded by epoch {} (promotion {} in NANO-FENCED.json); \
                 run DEMOTE TO '<host:port>' or `heliosdb-nano recover --from-primary` instead",
                rec.fenced_by_epoch, rec.by_node
            );
            rows.push(CheckRow {
                check: "superseded",
                ok: false,
                detail: msg.clone(),
            });
            return (
                rows,
                Err(OnlineOpError {
                    sqlstate: "55000",
                    message: msg,
                    hint: None,
                }),
            );
        }
        Err(err) => {
            rows.push(CheckRow {
                check: "superseded",
                ok: false,
                detail: err.clone(),
            });
            return (
                rows,
                Err(OnlineOpError {
                    sqlstate: "55000",
                    message: err,
                    hint: None,
                }),
            );
        }
        Ok(None) => {}
    }
    if let Some(status) = fence_status() {
        if !status.is_operator_fence() {
            let msg = format!(
                "cannot UNFENCE: this primary was fenced by epoch {} (a standby promotion)",
                status.by_epoch
            );
            rows.push(CheckRow {
                check: "superseded",
                ok: false,
                detail: msg.clone(),
            });
            return (
                rows,
                Err(OnlineOpError {
                    sqlstate: "55000",
                    message: msg,
                    hint: None,
                }),
            );
        }
    }
    rows.push(CheckRow {
        check: "superseded",
        ok: true,
        detail: "no higher-epoch promotion fence recorded".to_string(),
    });

    let op_rec = match read_operator_fence_record(dir) {
        Ok(Some(rec)) => rec,
        Ok(None) => {
            let msg = "this node is not operator-fenced (no NANO-OPERATOR-FENCE.json)".to_string();
            rows.push(CheckRow {
                check: "operator_fence",
                ok: false,
                detail: msg.clone(),
            });
            return (
                rows,
                Err(OnlineOpError {
                    sqlstate: "55000",
                    message: msg,
                    hint: None,
                }),
            );
        }
        Err(err) => {
            rows.push(CheckRow {
                check: "operator_fence",
                ok: false,
                detail: err.clone(),
            });
            return (
                rows,
                Err(OnlineOpError {
                    sqlstate: "55000",
                    message: err,
                    hint: None,
                }),
            );
        }
    };
    let store_epoch = engine.replication_epoch();
    if op_rec.epoch != store_epoch {
        let msg = format!(
            "operator fence epoch {} does not match store epoch {store_epoch}",
            op_rec.epoch
        );
        rows.push(CheckRow {
            check: "epoch",
            ok: false,
            detail: msg.clone(),
        });
        return (
            rows,
            Err(OnlineOpError {
                sqlstate: "55000",
                message: msg,
                hint: None,
            }),
        );
    }
    rows.push(CheckRow {
        check: "epoch",
        ok: true,
        detail: format!("epoch {store_epoch} matches operator fence"),
    });

    let connected: HashSet<Uuid> = ha_state().get_standbys().into_iter().map(|s| s.node_id).collect();
    let missing: Vec<String> = op_rec
        .attached_standbys
        .iter()
        .filter(|id| !connected.contains(id))
        .map(Uuid::to_string)
        .collect();
    let detail = if missing.is_empty() {
        rows.push(CheckRow {
            check: "standbys",
            ok: true,
            detail: format!(
                "all {} standby(s) attached at fence time are accounted for",
                op_rec.attached_standbys.len()
            ),
        });
        format!("unfenced at epoch {store_epoch}; writes resumed")
    } else if force {
        let warn = format!(
            "FORCED with split-brain risk: standby(s) [{}] attached at fence time have not reconnected; \
             a standby not seen since the fence may have been promoted: two writable primaries are possible",
            missing.join(", ")
        );
        rows.push(CheckRow {
            check: "standbys",
            ok: true,
            detail: warn.clone(),
        });
        warn
    } else {
        let msg = format!(
            "refusing UNFENCE: standby(s) [{}] attached at fence time are not connected (one may have been promoted \
             offline or without fencing); wait for them to reconnect or run `UNFENCE FORCE` if you verified none was promoted",
            missing.join(", ")
        );
        rows.push(CheckRow {
            check: "standbys",
            ok: false,
            detail: msg.clone(),
        });
        return (
            rows,
            Err(OnlineOpError {
                sqlstate: "55000",
                message: msg,
                hint: Some("Wait for the standbys to reconnect, or use `UNFENCE FORCE`.".to_string()),
            }),
        );
    };

    (rows, Ok((store_epoch, detail)))
}

/// Execute operator `UNFENCE [FORCE]`.
pub fn execute_operator_unfence(
    engine: &StorageEngine,
    data_dir: &Path,
    force: bool,
) -> Result<(u64, String), OnlineOpError> {
    let (_rows, checked) = evaluate_unfence_checks(engine, Some(data_dir), force);
    let (epoch, detail) = checked?;
    if force && detail.contains("split-brain") {
        tracing::error!("replication: {detail}");
    }
    remove_record_in(data_dir, OPERATOR_FENCE_FILE).map_err(|e| OnlineOpError {
        sqlstate: "55000",
        message: format!("failed to remove {OPERATOR_FENCE_FILE}: {e}"),
        hint: None,
    })?;
    engine.write_gate().unfence();
    engine.set_index_snapshots_on_close(true);
    engine.set_row_counter_flush_on_close(true);
    let _ = clear_operator_fence();
    ha_state().set_read_only(false);
    tracing::warn!("replication: UNFENCE lifted operator fence at epoch {epoch}; writes resumed");
    Ok((epoch, detail))
}
