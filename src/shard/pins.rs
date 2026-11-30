//! Session pin checks (`hdb.expected_shard_map_version`, `hdb.expected_authority_epoch`),
//! session-scoped shard flags (`hdb.allow_foreign_slots`, `hdb.reference_broadcast`),
//! and superuser authorization checks.

use std::sync::atomic::Ordering;

use super::errors::shard_pin_mismatch;
use super::identity::RoleCode;
use crate::privileges::gate::Gate;
use crate::session::scoped::SessionScopedState;
use crate::storage::StorageEngine;
use crate::{Error, Result};

/// Name of the session shard-map version pin GUC (`0` = unpinned).
pub const GUC_EXPECTED_SHARD_MAP_VERSION: &str = "hdb.expected_shard_map_version";

/// Name of the session authority-epoch pin GUC (`0` = unpinned).
pub const GUC_EXPECTED_AUTHORITY_EPOCH: &str = "hdb.expected_authority_epoch";

/// Name of the superuser foreign-slot visibility GUC (`off` by default).
pub const GUC_ALLOW_FOREIGN_SLOTS: &str = "hdb.allow_foreign_slots";

/// Name of the superuser reference-table broadcast GUC (`off` by default).
pub const GUC_REFERENCE_BROADCAST: &str = "hdb.reference_broadcast";

/// True when `hdb.allow_foreign_slots = on` on the active session.
#[inline]
pub fn allow_foreign_slots_enabled() -> bool {
    crate::session_scoped_state_tls().is_some_and(|s| s.allow_foreign_slots())
}

/// True when `hdb.reference_broadcast = on` on the active session.
#[inline]
pub fn reference_broadcast_enabled() -> bool {
    crate::session_scoped_state_tls().is_some_and(|s| s.reference_broadcast())
}

/// Require a superuser role when setting `hdb.allow_foreign_slots` or `hdb.reference_broadcast`.
pub fn check_superuser_for_shard_guc(engine: &StorageEngine, name: &str) -> Result<()> {
    if matches!(name, GUC_ALLOW_FOREIGN_SLOTS | GUC_REFERENCE_BROADCAST) {
        let is_super = Gate::current(engine)?.as_ref().is_none_or(Gate::is_superuser);
        if !is_super {
            return Err(Error::sql_state(
                "42501",
                format!("permission denied to set parameter \"{name}\""),
            ));
        }
    }
    Ok(())
}

/// True when `sql` is exempt from session pin refusal so a client can inspect or repair
/// its session (`SET`, `RESET`, `SHOW`, `DISCARD`, `ROLLBACK`, `ROLLBACK TO SAVEPOINT`, `ABORT`,
/// or `SELECT set_config(...)`). `COMMIT` / `END` is NOT exempt.
pub fn is_pin_exempt_sql(sql: &str) -> bool {
    let trimmed = strip_leading_sql_comments(sql).trim_start();
    if trimmed.is_empty() {
        return true;
    }
    let first_end = trimmed
        .find(|c: char| !c.is_ascii_alphabetic())
        .unwrap_or(trimmed.len());
    let Some(word) = trimmed.get(..first_end) else {
        return false;
    };
    if word.eq_ignore_ascii_case("SET")
        || word.eq_ignore_ascii_case("RESET")
        || word.eq_ignore_ascii_case("SHOW")
        || word.eq_ignore_ascii_case("DISCARD")
        || word.eq_ignore_ascii_case("ROLLBACK")
        || word.eq_ignore_ascii_case("ABORT")
    {
        return true;
    }
    if word.eq_ignore_ascii_case("SELECT") {
        let rest = trimmed.get(first_end..).unwrap_or("").trim_start();
        if let Some(after_fn) = strip_prefix_ascii_ci(rest, "set_config") {
            if after_fn.trim_start().starts_with('(') {
                return true;
            }
        }
        if let Some(after_fn) = strip_prefix_ascii_ci(rest, "pg_catalog.set_config") {
            if after_fn.trim_start().starts_with('(') {
                return true;
            }
        }
    }
    false
}

/// Check `scoped`'s session pins against `engine` before executing `sql`.
/// Unpinned sessions pay only two relaxed atomic loads.
#[inline]
pub fn check(scoped: &SessionScopedState, engine: &StorageEngine, sql: &str) -> Result<()> {
    let exp_map = scoped.expected_shard_map_version();
    let exp_epoch = scoped.expected_authority_epoch();
    if exp_map == 0 && exp_epoch == 0 {
        return Ok(());
    }
    if is_pin_exempt_sql(sql) {
        return Ok(());
    }
    check_pins_against_engine(exp_map, exp_epoch, engine)
}

/// Check `scoped`'s session pins unconditionally at `COMMIT`.
#[inline]
pub fn check_commit(scoped: &SessionScopedState, engine: &StorageEngine) -> Result<()> {
    let exp_map = scoped.expected_shard_map_version();
    let exp_epoch = scoped.expected_authority_epoch();
    if exp_map == 0 && exp_epoch == 0 {
        return Ok(());
    }
    check_pins_against_engine(exp_map, exp_epoch, engine)
}

fn check_pins_against_engine(exp_map: u64, exp_epoch: u64, engine: &StorageEngine) -> Result<()> {
    let st = engine.shard_state();
    st.refresh_if_stale(engine);
    let actual_map = st.shard_map_version.load(Ordering::Acquire);
    let actual_epoch = st.authority_epoch.load(Ordering::Acquire);
    if (exp_map != 0 && exp_map != actual_map) || (exp_epoch != 0 && exp_epoch != actual_epoch) {
        return Err(shard_pin_mismatch(
            (exp_map != 0).then_some(exp_map),
            (exp_epoch != 0).then_some(exp_epoch),
            actual_map,
            actual_epoch,
        ));
    }
    Ok(())
}

/// Read one of the 8 read-only `hdb_*` parameters from `engine` for `SHOW` / `pg_settings` /
/// `current_setting`.
pub fn read_only_param_value(engine: &StorageEngine, name: &str) -> Option<String> {
    let st = engine.shard_state();
    st.refresh_if_stale(engine);
    match name {
        "hdb_cluster_id" => Some(st.identity.read().cluster_id.clone()),
        "hdb_shard_id" => Some(st.identity.read().shard_id.clone()),
        "hdb_node_id" => Some(st.node_id.read().to_string()),
        "hdb_role" => Some(
            RoleCode::from_u8(st.role_code.load(Ordering::Acquire))
                .as_str()
                .to_string(),
        ),
        "hdb_authority_epoch" => Some(st.authority_epoch.load(Ordering::Acquire).to_string()),
        "hdb_writable" => Some(
            if st.writable.load(Ordering::Acquire) {
                "on"
            } else {
                "off"
            }
            .to_string(),
        ),
        "hdb_shard_map_version" => Some(st.shard_map_version.load(Ordering::Acquire).to_string()),
        "hdb_capabilities" => Some(super::identity::capabilities_for_engine(engine).join(",")),
        _ => None,
    }
}

/// Default fallback values for the 8 read-only `hdb_*` parameters when no engine is attached.
pub fn read_only_param_default(name: &str) -> Option<String> {
    match name {
        "hdb_cluster_id" | "hdb_shard_id" | "hdb_node_id" => Some(String::new()),
        "hdb_role" => Some("standalone".to_string()),
        "hdb_authority_epoch" => Some("1".to_string()),
        "hdb_writable" => Some("on".to_string()),
        "hdb_shard_map_version" => Some("0".to_string()),
        "hdb_capabilities" => Some(
            "pgwire3,partition_hash_v1,shard_ownership_v1,shard_pins_v1,causal_wait_v1,row_security,branches,time_travel,reference_broadcast_v1"
                .to_string(),
        ),
        _ => None,
    }
}

fn strip_prefix_ascii_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    let head = s.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then(|| s.get(prefix.len()..).unwrap_or(""))
}

pub(crate) fn strip_leading_sql_comments(sql: &str) -> &str {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while let Some(&b) = bytes.get(i) {
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if bytes.get(i..i + 2) == Some(b"--") {
            while bytes.get(i).is_some_and(|&c| c != b'\n') {
                i += 1;
            }
            continue;
        }
        if bytes.get(i..i + 2) == Some(b"/*") {
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes.get(i..i + 2) == Some(b"/*") {
                    depth += 1;
                    i += 2;
                } else if bytes.get(i..i + 2) == Some(b"*/") {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        break;
    }
    sql.get(i..).unwrap_or("")
}
