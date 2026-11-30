//! Online replication settings (`ALTER REPLICATION [CHECK] SET <k> = <v> [FORCE]`
//! and `ALTER SYSTEM` + `pg_reload_conf()`).

use super::{CheckRow, OnlineOpError};
use crate::config::{Config, ReplicationConfig};
use crate::replication::ha_state::{ha_state, HARole, SyncMode, SyncTimeoutAction};
use crate::runtime_config::{KeySource, RuntimeConfig};
use std::time::Duration;

/// The six replication keys that can be changed online without a restart.
/// Kept sorted alphabetically.
pub const RELOADABLE_REPLICATION_KEYS: &[&str] = &[
    "replication.max_standby_lag",
    "replication.min_acks",
    "replication.on_unrecoverable",
    "replication.sync_mode",
    "replication.sync_timeout_action",
    "replication.sync_timeout_ms",
];

/// Normalize `<key>` (either `sync_mode` or `replication.sync_mode`) to its
/// canonical `replication.<leaf>` config path.
pub fn normalize_replication_key(raw: &str) -> Result<&'static str, OnlineOpError> {
    let lower = raw.trim().to_ascii_lowercase();
    let full = if lower.starts_with("replication.") {
        lower
    } else {
        format!("replication.{lower}")
    };
    RELOADABLE_REPLICATION_KEYS
        .iter()
        .copied()
        .find(|candidate| *candidate == full)
        .ok_or_else(|| OnlineOpError {
            sqlstate: "22023",
            message: format!(
                "unrecognized online replication parameter \"{raw}\" (supported: sync_mode, min_acks, \
                 sync_timeout_ms, sync_timeout_action, max_standby_lag, on_unrecoverable)"
            ),
            hint: None,
        })
}

/// CLI flag corresponding to a reloadable replication key, if `start` accepts one.
pub fn cli_flag_for_key(key: &str) -> &'static str {
    match key {
        "replication.sync_mode" => "--sync-mode",
        "replication.max_standby_lag" => "--max-standby-lag",
        "replication.on_unrecoverable" => "--on-unrecoverable",
        "replication.min_acks" => "--min-acks",
        "replication.sync_timeout_ms" => "--sync-timeout-ms",
        "replication.sync_timeout_action" => "--sync-timeout-action",
        _ => "--config",
    }
}

fn sync_tightness(mode: SyncMode) -> u8 {
    match mode {
        SyncMode::Async => 0,
        SyncMode::SemiSync => 1,
        SyncMode::Sync => 2,
    }
}

fn parse_sync_mode(raw: &str) -> Option<SyncMode> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "async" => Some(SyncMode::Async),
        "semi-sync" | "semisync" => Some(SyncMode::SemiSync),
        "sync" => Some(SyncMode::Sync),
        _ => None,
    }
}

fn parse_sync_timeout_action(raw: &str) -> Option<SyncTimeoutAction> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "warn" => Some(SyncTimeoutAction::Warn),
        "fail" => Some(SyncTimeoutAction::Fail),
        _ => None,
    }
}

/// Validate a proposed value for `key` against a copy of `current` config,
/// returning the resulting `ReplicationConfig` and human-readable value text.
fn preview_replication_change(
    current: &ReplicationConfig,
    key: &str,
    value: Option<&str>,
) -> Result<(ReplicationConfig, String), OnlineOpError> {
    let mut next = current.clone();
    let defaults = ReplicationConfig::default();
    match (key, value) {
        ("replication.sync_mode", None) => next.sync_mode = defaults.sync_mode,
        ("replication.sync_mode", Some(v)) => next.sync_mode = v.trim().to_ascii_lowercase(),
        ("replication.min_acks", None) => next.min_acks = defaults.min_acks,
        ("replication.min_acks", Some(v)) => {
            next.min_acks = v.trim().parse::<usize>().map_err(|_| OnlineOpError {
                sqlstate: "22023",
                message: format!("invalid value for parameter \"{key}\": \"{v}\""),
                hint: None,
            })?;
        }
        ("replication.sync_timeout_ms", None) => next.sync_timeout_ms = defaults.sync_timeout_ms,
        ("replication.sync_timeout_ms", Some(v)) => {
            next.sync_timeout_ms = v.trim().parse::<u64>().map_err(|_| OnlineOpError {
                sqlstate: "22023",
                message: format!("invalid value for parameter \"{key}\": \"{v}\""),
                hint: None,
            })?;
        }
        ("replication.sync_timeout_action", None) => next.sync_timeout_action = defaults.sync_timeout_action,
        ("replication.sync_timeout_action", Some(v)) => next.sync_timeout_action = v.trim().to_ascii_lowercase(),
        ("replication.max_standby_lag", None) => next.max_standby_lag = defaults.max_standby_lag,
        ("replication.max_standby_lag", Some(v)) => next.max_standby_lag = v.trim().to_string(),
        ("replication.on_unrecoverable", None) => next.on_unrecoverable = defaults.on_unrecoverable,
        ("replication.on_unrecoverable", Some(v)) => next.on_unrecoverable = v.trim().to_ascii_lowercase(),
        _ => {
            return Err(OnlineOpError {
                sqlstate: "22023",
                message: format!("unrecognized online replication parameter \"{key}\""),
                hint: None,
            })
        }
    }
    next.validate().map_err(|e| OnlineOpError {
        sqlstate: "22023",
        message: format!("invalid value for parameter \"{key}\": {e}"),
        hint: None,
    })?;
    let shown = match key {
        "replication.sync_mode" => next.sync_mode.clone(),
        "replication.min_acks" => next.min_acks.to_string(),
        "replication.sync_timeout_ms" => next.sync_timeout_ms.to_string(),
        "replication.sync_timeout_action" => next.sync_timeout_action.clone(),
        "replication.max_standby_lag" => next.max_standby_lag.clone(),
        "replication.on_unrecoverable" => next.on_unrecoverable.clone(),
        _ => String::new(),
    };
    Ok((next, shown))
}

/// Evaluate preflight checks for `ALTER REPLICATION [CHECK] SET`.
pub fn evaluate_set_checks(
    runtime_config: &RuntimeConfig,
    raw_key: &str,
    value: Option<&str>,
    force: bool,
) -> (Vec<CheckRow>, Result<(String, String, Option<String>), OnlineOpError>) {
    let mut rows = Vec::new();

    let key = match normalize_replication_key(raw_key) {
        Ok(k) => {
            rows.push(CheckRow {
                check: "parameter",
                ok: true,
                detail: format!("{k} is reloadable online"),
            });
            k
        }
        Err(err) => {
            rows.push(CheckRow {
                check: "parameter",
                ok: false,
                detail: err.message.clone(),
            });
            return (rows, Err(err));
        }
    };

    if runtime_config.auto_conf_path().is_none() {
        let msg = format!("{key} cannot be persisted: this node runs in-memory without heliosdb.auto.conf");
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
    rows.push(CheckRow {
        check: "persistence",
        ok: true,
        detail: "durable in heliosdb.auto.conf".to_string(),
    });

    if runtime_config.source_of(key) == KeySource::CommandLine {
        let flag = cli_flag_for_key(key);
        let msg = format!(
            "{key} was set on the command line ({flag}), which overrides heliosdb.auto.conf on reload and restart; \
             restart without {flag} to manage {key} online"
        );
        rows.push(CheckRow {
            check: "command_line",
            ok: false,
            detail: msg.clone(),
        });
        return (
            rows,
            Err(OnlineOpError {
                sqlstate: "55000",
                message: msg,
                hint: Some(format!("Remove {flag} from the server start command.")),
            }),
        );
    }
    rows.push(CheckRow {
        check: "command_line",
        ok: true,
        detail: "not pinned by a command-line flag".to_string(),
    });

    let live = runtime_config.live();
    let (next_repl, shown_val) = match preview_replication_change(&live.replication, key, value) {
        Ok(pair) => {
            rows.push(CheckRow {
                check: "value",
                ok: true,
                detail: format!("{key} = {shown_val}", shown_val = pair.1),
            });
            pair
        }
        Err(err) => {
            rows.push(CheckRow {
                check: "value",
                ok: false,
                detail: err.message.clone(),
            });
            return (rows, Err(err));
        }
    };

    let state = ha_state();
    let current_cfg = state.get_config().unwrap_or_default();
    let old_mode = current_cfg.sync_mode;
    let new_mode = parse_sync_mode(&next_repl.sync_mode).unwrap_or(SyncMode::Async);
    let old_min_acks = current_cfg.min_acks.max(1);
    let new_min_acks = next_repl.min_acks.max(1);

    let tightening_mode = sync_tightness(new_mode) > sync_tightness(old_mode);
    let raising_quorum = new_mode != SyncMode::Async && new_min_acks > old_min_acks;

    let mut force_warning = None;
    if (tightening_mode || raising_quorum) && current_cfg.role == HARole::Primary {
        let eligible = state.eligible_sync_standby_count();
        let serving = state.is_replication_serving();
        if !serving || eligible < new_min_acks {
            let risk = format!(
                "tightening replication to {} (min_acks = {}) while {} eligible standby(s) are connected{}: \
                 commits will wait {} ms (sync_timeout_ms) and then {} (sync_timeout_action = \"{}\")",
                new_mode.as_str(),
                new_min_acks,
                eligible,
                if serving {
                    ""
                } else {
                    " and no replication port is open"
                },
                next_repl.sync_timeout_ms,
                next_repl.sync_timeout_action,
                next_repl.sync_timeout_action,
            );
            if force {
                rows.push(CheckRow {
                    check: "quorum",
                    ok: true,
                    detail: format!("FORCE: {risk}"),
                });
                force_warning = Some(format!("FORCED with risk: {risk}"));
            } else {
                let msg = format!(
                    "refusing {}: {risk}; add FORCE (`ALTER REPLICATION SET {} = '{}' FORCE`) to apply anyway",
                    key, key, shown_val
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
                        hint: Some("Attach enough streaming standbys first, or repeat with FORCE.".to_string()),
                    }),
                );
            }
        } else {
            rows.push(CheckRow {
                check: "quorum",
                ok: true,
                detail: format!("{eligible} eligible standby(s) connected (>= min_acks {new_min_acks})"),
            });
        }
    } else {
        rows.push(CheckRow {
            check: "quorum",
            ok: true,
            detail: "no quorum tightening risk".to_string(),
        });
    }

    (rows, Ok((key.to_string(), shown_val, force_warning)))
}

/// Apply `ALTER REPLICATION SET <key> = <val> [FORCE]` on a running server's `RuntimeConfig`.
/// Returns `(canonical_key, effective_value, detail)`.
pub fn apply_set(
    runtime_config: &RuntimeConfig,
    raw_key: &str,
    value: Option<&str>,
    force: bool,
) -> Result<(String, String, String), OnlineOpError> {
    let (_rows, checked) = evaluate_set_checks(runtime_config, raw_key, value, force);
    let (key, shown_val, warning) = checked?;

    runtime_config.alter_system(&key, value).map_err(|e| OnlineOpError {
        sqlstate: "22023",
        message: e.to_string(),
        hint: None,
    })?;
    runtime_config.reload().map_err(|e| OnlineOpError {
        sqlstate: "55000",
        message: format!("reload after setting {key} failed: {e}"),
        hint: None,
    })?;

    let detail = match warning {
        Some(warn) => {
            tracing::warn!("replication online setting applied with FORCE: {warn}");
            warn
        }
        None => format!("{key} set to {shown_val} and persisted in heliosdb.auto.conf"),
    };
    Ok((key, shown_val, detail))
}

/// Push reloaded `[replication]` fields into the running server's `HAStateRegistry`
/// and `standby_posture` (called by `RuntimeConfig::reload` when `server_active` is set).
pub fn push_live_replication_config(config: &Config) {
    let repl = &config.replication;
    let sync_mode = parse_sync_mode(&repl.sync_mode).unwrap_or(SyncMode::Async);
    let timeout_action = parse_sync_timeout_action(&repl.sync_timeout_action).unwrap_or(SyncTimeoutAction::Warn);
    let sync_timeout = Duration::from_millis(repl.sync_timeout_ms);
    let max_lag = repl
        .max_standby_lag_duration()
        .unwrap_or_else(|_| Duration::from_secs(30));
    let exit_on_unrecoverable = repl
        .on_unrecoverable
        .trim()
        .eq_ignore_ascii_case(ReplicationConfig::ON_UNRECOVERABLE_EXIT);

    ha_state().update_online_settings(
        sync_mode,
        repl.min_acks.max(1),
        sync_timeout,
        timeout_action,
        max_lag,
        exit_on_unrecoverable,
    );
    crate::standby_posture::update_runtime_settings(sync_mode.as_str(), max_lag);
}
