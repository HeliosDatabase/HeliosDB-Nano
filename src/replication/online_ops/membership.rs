//! Online standby membership controls (`REMOVE STANDBY`, `REFUSE STANDBY`, `ADMIT STANDBY`)
//! and persistent `<data_dir>.refused-standbys.json` deny-list.

use super::{CheckRow, OnlineOpError};
use crate::replication::fence::{read_operator_fence_record, OperatorFenceRecord, OPERATOR_FENCE_FILE};
use crate::replication::ha_state::{ha_state, HARole, StandbyState, SyncMode};
use crate::replication::role_override::{role_override_path, ROLE_OVERRIDE_SUFFIX};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use uuid::Uuid;

const REFUSED_SUFFIX: &str = "refused-standbys.json";
const MAX_REFUSED_FILE_BYTES: u64 = 256 * 1024;
const FORMAT_VERSION: u32 = 1;

#[derive(Debug, Serialize, Deserialize)]
struct RefusedStandbysFile {
    format: u32,
    refused: Vec<Uuid>,
}

/// Sibling path `<data_dir>.refused-standbys.json` beside `data_dir` (never inside `data_dir`).
pub fn refused_standbys_path(data_dir: &Path) -> Result<PathBuf, String> {
    let role_path = role_override_path(data_dir)?;
    let s = role_path.to_string_lossy();
    if let Some(prefix) = s.strip_suffix(ROLE_OVERRIDE_SUFFIX) {
        Ok(PathBuf::from(format!("{prefix}{REFUSED_SUFFIX}")))
    } else {
        Ok(role_path.with_extension(REFUSED_SUFFIX))
    }
}

/// Load the persistent standby deny-list beside `data_dir` (`Empty` if not present).
pub fn load_refused_standbys(data_dir: &Path) -> Result<HashSet<Uuid>, String> {
    let path = refused_standbys_path(data_dir)?;
    let meta = match std::fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(HashSet::new()),
        Err(e) => return Err(format!("cannot inspect {}: {e}", path.display())),
    };
    if !meta.is_file() || meta.len() > MAX_REFUSED_FILE_BYTES {
        return Err(format!(
            "{} is not a regular standby deny-list file (<= {MAX_REFUSED_FILE_BYTES} bytes)",
            path.display()
        ));
    }
    let raw = std::fs::read_to_string(&path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let parsed: RefusedStandbysFile =
        serde_json::from_str(&raw).map_err(|e| format!("invalid JSON in {}: {e}", path.display()))?;
    if parsed.format != FORMAT_VERSION {
        return Err(format!(
            "unsupported format {} in {} (expected {FORMAT_VERSION})",
            parsed.format,
            path.display()
        ));
    }
    Ok(parsed.refused.into_iter().collect())
}

/// Atomically write the standby deny-list beside `data_dir` (0600, fsynced).
pub fn save_refused_standbys(data_dir: &Path, ids: &HashSet<Uuid>) -> Result<PathBuf, String> {
    let path = refused_standbys_path(data_dir)?;
    let parent = path
        .parent()
        .ok_or_else(|| format!("{} has no parent directory", path.display()))?;
    std::fs::create_dir_all(parent).map_err(|e| format!("cannot create {}: {e}", parent.display()))?;

    let mut sorted: Vec<Uuid> = ids.iter().copied().collect();
    sorted.sort();
    let payload = RefusedStandbysFile {
        format: FORMAT_VERSION,
        refused: sorted,
    };
    let mut json = serde_json::to_vec_pretty(&payload).map_err(|e| format!("serialize refused list: {e}"))?;
    json.push(b'\n');

    let tmp_name = format!(
        ".{}.tmp.{}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or(REFUSED_SUFFIX),
        std::process::id()
    );
    let tmp_path = parent.join(tmp_name);
    let write_res = (|| -> std::io::Result<()> {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&tmp_path)?;
        f.write_all(&json)?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp_path, &path)?;
        if let Ok(dir_f) = std::fs::File::open(parent) {
            let _ = dir_f.sync_all();
        }
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(format!("cannot persist {}: {err}", path.display()));
    }
    Ok(path)
}

fn require_primary_role(verb: &str) -> Result<CheckRow, (CheckRow, OnlineOpError)> {
    let role = ha_state().get_role();
    if role != HARole::Primary {
        let msg = format!("{verb} runs on a primary node; this node's role is {}", role.as_str());
        let row = CheckRow {
            check: "role",
            ok: false,
            detail: msg.clone(),
        };
        return Err((
            row,
            OnlineOpError {
                sqlstate: "55000",
                message: msg,
                hint: None,
            },
        ));
    }
    Ok(CheckRow {
        check: "role",
        ok: true,
        detail: "node role is primary".to_string(),
    })
}

/// Evaluate `ALTER REPLICATION [CHECK] REMOVE STANDBY '<target>' [FORCE]`.
pub fn evaluate_remove_standby(target: &str, force: bool) -> (Vec<CheckRow>, Result<(Uuid, String), OnlineOpError>) {
    let mut rows = Vec::new();
    match require_primary_role("ALTER REPLICATION REMOVE STANDBY") {
        Ok(r) => rows.push(r),
        Err((r, e)) => {
            rows.push(r);
            return (rows, Err(e));
        }
    }

    let (node_id, info) = match ha_state().resolve_standby_target(target) {
        Ok(res) => res,
        Err(msg) => {
            rows.push(CheckRow {
                check: "standby",
                ok: false,
                detail: msg.clone(),
            });
            return (
                rows,
                Err(OnlineOpError {
                    sqlstate: "22023",
                    message: msg,
                    hint: None,
                }),
            );
        }
    };
    rows.push(CheckRow {
        check: "standby",
        ok: true,
        detail: match &info {
            Some(s) => format!("matched standby {node_id} at {} ({})", s.address, s.state.as_str()),
            None => format!("standby {node_id} (currently disconnected)"),
        },
    });

    let mut quorum_note = None;
    if let Some(cfg) = ha_state().get_config() {
        if matches!(cfg.sync_mode, SyncMode::Sync | SyncMode::SemiSync) {
            let eligible = ha_state().eligible_sync_standby_count();
            let removing_eligible = info.as_ref().is_some_and(|s| s.state == StandbyState::Streaming);
            let remaining = if removing_eligible {
                eligible.saturating_sub(1)
            } else {
                eligible
            };
            if remaining < cfg.min_acks {
                if force {
                    let warn = format!(
                        "FORCED: {remaining} streaming standby(s) remain below replication.min_acks = {} under sync_mode = '{}'",
                        cfg.min_acks,
                        cfg.sync_mode.as_str()
                    );
                    rows.push(CheckRow {
                        check: "quorum",
                        ok: true,
                        detail: warn.clone(),
                    });
                    quorum_note = Some(warn);
                } else {
                    let msg = format!(
                        "refusing REMOVE STANDBY '{node_id}': {remaining} streaming standby(s) would remain, below replication.min_acks = {} under sync_mode = '{}'; lower min_acks first or pass FORCE",
                        cfg.min_acks,
                        cfg.sync_mode.as_str()
                    );
                    rows.push(CheckRow {
                        check: "quorum",
                        ok: false,
                        detail: msg.clone(),
                    });
                    return (
                        rows,
                        Err(OnlineOpError {
                            sqlstate: "55000",
                            message: msg,
                            hint: Some(
                                "Lower `replication.min_acks` first, or re-run with `FORCE` to override.".to_string(),
                            ),
                        }),
                    );
                }
            } else {
                rows.push(CheckRow {
                    check: "quorum",
                    ok: true,
                    detail: format!(
                        "{remaining} streaming standby(s) remain (>= min_acks = {})",
                        cfg.min_acks
                    ),
                });
            }
        }
    }

    let detail = quorum_note.unwrap_or_else(|| {
        format!(
            "standby {node_id} disconnected and removed from registry (use REFUSE STANDBY '{node_id}' to block reconnects)"
        )
    });
    (rows, Ok((node_id, detail)))
}

/// Execute `ALTER REPLICATION REMOVE STANDBY '<target>' [FORCE]`.
pub fn execute_remove_standby(
    data_dir: Option<&Path>,
    target: &str,
    force: bool,
) -> Result<(String, String), OnlineOpError> {
    let (_rows, checked) = evaluate_remove_standby(target, force);
    let (node_id, detail) = checked?;
    let closed = ha_state().disconnect_standby_sessions(node_id);
    let forgotten = ha_state().forget_standby(node_id);

    // If operator-fenced, also prune the retired standby from NANO-OPERATOR-FENCE.json so UNFENCE accounts for it.
    if let Some(dir) = data_dir {
        if let Ok(Some(mut op_rec)) = read_operator_fence_record(dir) {
            let before = op_rec.attached_standbys.len();
            op_rec.attached_standbys.retain(|id| *id != node_id);
            if op_rec.attached_standbys.len() != before {
                rewrite_operator_fence_standbys(dir, &op_rec);
            }
        }
    }

    Ok((
        node_id.to_string(),
        format!("{detail} (closed {closed} session(s), registry_entry_removed={forgotten})"),
    ))
}

fn rewrite_operator_fence_standbys(dir: &Path, rec: &OperatorFenceRecord) {
    if let Ok(mut bytes) = serde_json::to_vec_pretty(rec) {
        bytes.push(b'\n');
        let target = dir.join(OPERATOR_FENCE_FILE);
        let tmp = dir.join(format!(".{OPERATOR_FENCE_FILE}.tmp.{}", std::process::id()));
        if std::fs::write(&tmp, &bytes).is_ok() {
            let _ = std::fs::rename(&tmp, &target);
        }
    }
}

/// Evaluate `ALTER REPLICATION [CHECK] REFUSE STANDBY '<target>'`.
pub fn evaluate_refuse_standby(data_dir: Option<&Path>, target: &str) -> (Vec<CheckRow>, Result<Uuid, OnlineOpError>) {
    let mut rows = Vec::new();
    match require_primary_role("ALTER REPLICATION REFUSE STANDBY") {
        Ok(r) => rows.push(r),
        Err((r, e)) => {
            rows.push(r);
            return (rows, Err(e));
        }
    }
    if data_dir.is_none() {
        let msg = "REFUSE STANDBY requires a persistent data directory".to_string();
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
    }
    let (node_id, _) = match ha_state().resolve_standby_target(target) {
        Ok(res) => res,
        Err(msg) => {
            rows.push(CheckRow {
                check: "standby",
                ok: false,
                detail: msg.clone(),
            });
            return (
                rows,
                Err(OnlineOpError {
                    sqlstate: "22023",
                    message: msg,
                    hint: None,
                }),
            );
        }
    };
    rows.push(CheckRow {
        check: "standby",
        ok: true,
        detail: format!("will refuse replication handshakes from standby {node_id}"),
    });
    (rows, Ok(node_id))
}

/// Execute `ALTER REPLICATION REFUSE STANDBY '<target>'`.
pub fn execute_refuse_standby(data_dir: Option<&Path>, target: &str) -> Result<(String, String), OnlineOpError> {
    let (_rows, checked) = evaluate_refuse_standby(data_dir, target);
    let node_id = checked?;
    let Some(dir) = data_dir else {
        return Err(OnlineOpError {
            sqlstate: "55000",
            message: "REFUSE STANDBY requires a persistent data directory".to_string(),
            hint: None,
        });
    };
    let mut current = ha_state().refused_standbys();
    current.insert(node_id);
    let saved_path = save_refused_standbys(dir, &current).map_err(|e| OnlineOpError {
        sqlstate: "55000",
        message: e,
        hint: None,
    })?;
    ha_state().refuse_standby_id(node_id);
    Ok((
        node_id.to_string(),
        format!("standby {node_id} added to deny-list ({})", saved_path.display()),
    ))
}

/// Evaluate `ALTER REPLICATION [CHECK] ADMIT STANDBY '<target>'`.
pub fn evaluate_admit_standby(data_dir: Option<&Path>, target: &str) -> (Vec<CheckRow>, Result<Uuid, OnlineOpError>) {
    let mut rows = Vec::new();
    match require_primary_role("ALTER REPLICATION ADMIT STANDBY") {
        Ok(r) => rows.push(r),
        Err((r, e)) => {
            rows.push(r);
            return (rows, Err(e));
        }
    }
    if data_dir.is_none() {
        let msg = "ADMIT STANDBY requires a persistent data directory".to_string();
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
    }
    let node_id = match Uuid::parse_str(target.trim()) {
        Ok(id) => id,
        Err(err) => {
            let msg = format!("invalid standby node UUID '{}': {err}", target.trim());
            rows.push(CheckRow {
                check: "standby",
                ok: false,
                detail: msg.clone(),
            });
            return (
                rows,
                Err(OnlineOpError {
                    sqlstate: "22023",
                    message: msg,
                    hint: None,
                }),
            );
        }
    };
    let was_refused = ha_state().is_standby_refused(node_id);
    rows.push(CheckRow {
        check: "standby",
        ok: true,
        detail: if was_refused {
            format!("standby {node_id} is currently on the deny-list and will be re-admitted")
        } else {
            format!("standby {node_id} is already permitted (idempotent)")
        },
    });
    (rows, Ok(node_id))
}

/// Execute `ALTER REPLICATION ADMIT STANDBY '<target>'`.
pub fn execute_admit_standby(data_dir: Option<&Path>, target: &str) -> Result<(String, String), OnlineOpError> {
    let (_rows, checked) = evaluate_admit_standby(data_dir, target);
    let node_id = checked?;
    let Some(dir) = data_dir else {
        return Err(OnlineOpError {
            sqlstate: "55000",
            message: "ADMIT STANDBY requires a persistent data directory".to_string(),
            hint: None,
        });
    };
    let mut current = ha_state().refused_standbys();
    let removed = current.remove(&node_id);
    let saved_path = save_refused_standbys(dir, &current).map_err(|e| OnlineOpError {
        sqlstate: "55000",
        message: e,
        hint: None,
    })?;
    ha_state().admit_standby_id(node_id);
    Ok((
        node_id.to_string(),
        format!(
            "standby {node_id} permitted ({}, was_refused={removed})",
            saved_path.display()
        ),
    ))
}
