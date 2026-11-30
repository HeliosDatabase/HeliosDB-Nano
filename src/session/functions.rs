//! Session management, lock-introspection, and audit-verification SQL functions:
//! `pg_cancel_backend`, `pg_terminate_backend`, `pg_blocking_pids`, `pg_sleep`,
//! and scalar `hdb_audit_verify`.

use std::time::{Duration, Instant};

use crate::privileges::access::{current_principal, Principal};
use crate::privileges::gate::{self, Gate};
use crate::storage::StorageEngine;
use crate::{Error, Result, Value};

use super::role_limits::check_role_statement_timeout;
use super::scoped::{live_backend, ADMIN_SHUTDOWN_MESSAGE};

/// True if `name` (lowercased, `pg_catalog.` already stripped) is evaluated here.
pub fn is_session_function(name: &str) -> bool {
    matches!(
        name,
        "pg_cancel_backend" | "pg_terminate_backend" | "pg_blocking_pids" | "pg_sleep" | "hdb_audit_verify"
    )
}

fn value_to_i32(val: &Value, fn_name: &str) -> Result<Option<i32>> {
    match val {
        Value::Null => Ok(None),
        Value::Int2(v) => Ok(Some(i32::from(*v))),
        Value::Int4(v) => Ok(Some(*v)),
        Value::Int8(v) => i32::try_from(*v)
            .map(Some)
            .map_err(|_| Error::query_execution(format!("{fn_name}: integer out of range: {v}"))),
        Value::String(s) => s
            .trim()
            .parse::<i32>()
            .map(Some)
            .map_err(|_| Error::query_execution(format!("invalid input syntax for type integer: \"{s}\""))),
        other => Err(Error::query_execution(format!(
            "{fn_name}: expected integer argument, got {other:?}"
        ))),
    }
}

fn value_to_i64(val: &Value, fn_name: &str) -> Result<Option<i64>> {
    match val {
        Value::Null => Ok(None),
        Value::Int2(v) => Ok(Some(i64::from(*v))),
        Value::Int4(v) => Ok(Some(i64::from(*v))),
        Value::Int8(v) => Ok(Some(*v)),
        Value::String(s) => s
            .trim()
            .parse::<i64>()
            .map(Some)
            .map_err(|_| Error::query_execution(format!("invalid input syntax for type bigint: \"{s}\""))),
        other => Err(Error::query_execution(format!(
            "{fn_name}: expected bigint argument, got {other:?}"
        ))),
    }
}

/// True if the calling session/principal is a superuser on `storage`.
pub fn caller_is_superuser(storage: &StorageEngine) -> Result<bool> {
    let viewer = crate::session_scoped_state_tls();
    let viewer_user = viewer.as_ref().map(|s| s.username()).unwrap_or_default();
    let principal = current_principal(storage);
    match principal {
        Principal::Unrestricted => {
            if viewer_user.is_empty()
                || viewer_user.eq_ignore_ascii_case("postgres")
                || viewer_user.eq_ignore_ascii_case("helios")
            {
                return Ok(true);
            }
            if viewer
                .as_ref()
                .and_then(|s| s.origin())
                .is_some_and(|o| o.listener == crate::admin::Listener::Admin && o.peer_is_owner)
            {
                return Ok(true);
            }
            Ok(storage
                .catalog()
                .get_role(&viewer_user)?
                .is_some_and(|role| role.rolsuper))
        }
        Principal::Role { ref name, operator } => {
            if operator {
                return Ok(name.eq_ignore_ascii_case("postgres") || name.eq_ignore_ascii_case("helios"));
            }
            let gate = Gate::for_principal(storage, principal)?;
            Ok(gate.is_superuser())
        }
        Principal::Anonymous => Ok(false),
    }
}

/// Check whether the current session may signal (`pg_cancel_backend` / `pg_terminate_backend`)
/// a backend owned by `target_role`.
pub fn may_signal_backend(storage: &StorageEngine, target_pid: i32, target_role: &str) -> Result<bool> {
    let viewer = crate::session_scoped_state_tls();
    if viewer.as_ref().is_some_and(|s| s.backend_pid() == target_pid) {
        return Ok(true);
    }
    if caller_is_superuser(storage)? {
        return Ok(true);
    }
    let viewer_role = viewer.as_ref().map(|s| s.username()).unwrap_or_default();
    if !viewer_role.is_empty() && viewer_role.eq_ignore_ascii_case(target_role) {
        return Ok(true);
    }
    if let Principal::Role { .. } = current_principal(storage) {
        let gate = Gate::for_principal(storage, current_principal(storage))?;
        let norm_target = target_role.to_ascii_lowercase();
        if !norm_target.is_empty() && gate.identities().contains(&norm_target) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn current_audit_context(storage: &StorageEngine) -> crate::audit::sink::Context {
    let viewer = crate::session_scoped_state_tls();
    let session = viewer
        .as_ref()
        .and_then(|s| u64::try_from(s.backend_pid()).ok())
        .unwrap_or(0);
    let role = match current_principal(storage) {
        Principal::Role { name, .. } => name.to_string(),
        Principal::Unrestricted => viewer.as_ref().map(|s| s.username()).unwrap_or_default(),
        Principal::Anonymous => "anon".to_string(),
    };
    let client = viewer
        .as_ref()
        .and_then(|s| s.snapshot().client_addr)
        .unwrap_or_default();
    let database = viewer
        .as_ref()
        .map_or_else(|| "heliosdb".to_string(), |s| s.database_name());
    let branch = viewer.as_ref().map_or_else(|| "main".to_string(), |s| s.branch_name());
    crate::audit::sink::Context {
        session,
        role,
        client,
        database,
        branch,
    }
}

/// Evaluate one of the session / lock / audit scalar functions.
pub fn evaluate(name: &str, args: &[Value]) -> Result<Value> {
    match name {
        "pg_cancel_backend" => eval_cancel_backend(args),
        "pg_terminate_backend" => eval_terminate_backend(args),
        "pg_blocking_pids" => eval_blocking_pids(args),
        "pg_sleep" => eval_pg_sleep(args),
        "hdb_audit_verify" => eval_audit_verify_scalar(args),
        _ => Err(Error::query_execution(format!("Unknown function: {name}"))),
    }
}

fn eval_cancel_backend(args: &[Value]) -> Result<Value> {
    let [pid_arg] = args else {
        return Err(Error::query_execution("pg_cancel_backend takes 1 argument (pid)"));
    };
    let Some(pid) = value_to_i32(pid_arg, "pg_cancel_backend")? else {
        return Ok(Value::Null);
    };
    let Some(storage) = crate::sql::sequences::current_engine() else {
        return Ok(Value::Boolean(false));
    };
    let Some(target) = live_backend(storage.instance_id(), pid) else {
        return Ok(Value::Boolean(false));
    };
    let allowed = may_signal_backend(&storage, pid, &target.username())?;
    let ctx = current_audit_context(&storage);
    let action = format!("pg_cancel_backend({pid})");
    if let Err(io_err) = crate::audit::sink::record_admin(&ctx, &action, !allowed) {
        return Err(Error::io(format!("audit log write failed: {io_err}")));
    }
    if !allowed {
        return Err(gate::denied_to(
            "signal other backends: must be a superuser or have privileges of the role whose backend is being signaled",
        ));
    }
    target.request_cancel_now();
    Ok(Value::Boolean(true))
}

fn eval_terminate_backend(args: &[Value]) -> Result<Value> {
    if args.is_empty() || args.len() > 2 {
        return Err(Error::query_execution(
            "pg_terminate_backend takes 1 or 2 arguments (pid [, timeout])",
        ));
    }
    let Some(pid_arg) = args.first() else {
        return Ok(Value::Null);
    };
    let Some(pid) = value_to_i32(pid_arg, "pg_terminate_backend")? else {
        return Ok(Value::Null);
    };
    let timeout_ms: i64 = if let Some(t_arg) = args.get(1) {
        match value_to_i64(t_arg, "pg_terminate_backend")? {
            None => return Ok(Value::Null),
            Some(ms) if ms < 0 => {
                return Err(Error::query_execution(format!(
                    "invalid parameter value: timeout cannot be negative ({ms})"
                )));
            }
            Some(ms) => ms,
        }
    } else {
        0
    };
    let Some(storage) = crate::sql::sequences::current_engine() else {
        return Ok(Value::Boolean(false));
    };
    let engine_id = storage.instance_id();
    let Some(target) = live_backend(engine_id, pid) else {
        return Ok(Value::Boolean(false));
    };
    let allowed = may_signal_backend(&storage, pid, &target.username())?;
    let ctx = current_audit_context(&storage);
    let action = format!("pg_terminate_backend({pid})");
    if let Err(io_err) = crate::audit::sink::record_admin(&ctx, &action, !allowed) {
        return Err(Error::io(format!("audit log write failed: {io_err}")));
    }
    if !allowed {
        return Err(gate::denied_to(
            "signal other backends: must be a superuser or have privileges of the role whose backend is being signaled",
        ));
    }
    let self_pid = crate::session_scoped_state_tls().map(|s| s.backend_pid());
    target.request_terminate_now();
    drop(target);

    if timeout_ms > 0 && self_pid != Some(pid) {
        let deadline = Instant::now() + Duration::from_millis(u64::try_from(timeout_ms).unwrap_or(0));
        return crate::runtime_offload::off_worker(|| {
            while Instant::now() < deadline {
                if live_backend(engine_id, pid).is_none() {
                    return Ok(Value::Boolean(true));
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(Value::Boolean(live_backend(engine_id, pid).is_none()))
        });
    }
    Ok(Value::Boolean(true))
}

fn eval_blocking_pids(args: &[Value]) -> Result<Value> {
    let [pid_arg] = args else {
        return Err(Error::query_execution("pg_blocking_pids takes 1 argument (pid)"));
    };
    let Some(pid) = value_to_i32(pid_arg, "pg_blocking_pids")? else {
        return Ok(Value::Null);
    };
    let Some(storage) = crate::sql::sequences::current_engine() else {
        return Ok(Value::Array(Vec::new()));
    };
    let mut blockers = Vec::new();
    blockers.extend(storage.table_locks().blocking_pids_of(pid));
    blockers.extend(storage.row_locks().blocking_pids_of(pid));
    blockers.extend(crate::advisory_lock::manager().blocking_pids_of(storage.instance_id(), pid));
    blockers.retain(|&b| b > 0 && b != pid);
    blockers.sort_unstable();
    blockers.dedup();
    Ok(Value::Array(blockers.into_iter().map(Value::Int4).collect()))
}

fn eval_pg_sleep(args: &[Value]) -> Result<Value> {
    let [sec_arg] = args else {
        return Err(Error::query_execution("pg_sleep takes 1 argument (seconds)"));
    };
    let secs = match sec_arg {
        Value::Null => return Ok(Value::Null),
        Value::Float8(v) => *v,
        Value::Float4(v) => f64::from(*v),
        Value::Int2(v) => f64::from(*v),
        Value::Int4(v) => f64::from(*v),
        Value::Int8(v) => *v as f64,
        Value::Numeric(d) => d.to_string().parse::<f64>().unwrap_or(0.0),
        Value::String(s) => s
            .trim()
            .parse::<f64>()
            .map_err(|_| Error::query_execution(format!("invalid input syntax for type double precision: \"{s}\"")))?,
        other => {
            return Err(Error::query_execution(format!(
                "pg_sleep: expected numeric seconds, got {other:?}"
            )));
        }
    };
    if !secs.is_finite() || secs <= 0.0 {
        return Ok(Value::String(String::new()));
    }
    let total = Duration::from_secs_f64(secs.min(86_400.0));
    let started = crate::statement_started_tls().unwrap_or_else(Instant::now);
    let sleep_end = Instant::now() + total;
    let stmt_deadline = crate::session_statement_timeout_tls()
        .filter(|&ms| ms > 0)
        .and_then(|ms| started.checked_add(Duration::from_millis(ms)));
    let _wait = super::scoped::SessionScopedState::enter_current_wait("Timeout", "PgSleep");

    crate::runtime_offload::off_worker(|| loop {
        if let Some(scoped) = crate::session_scoped_state_tls() {
            if scoped.is_terminated() {
                let _ = crate::session_take_cancel_request();
                return Err(Error::query_execution(ADMIN_SHUTDOWN_MESSAGE));
            }
        }
        if crate::session_take_cancel_request() {
            return Err(Error::query_cancelled("canceling statement due to user request"));
        }
        check_role_statement_timeout()?;
        let now = Instant::now();
        if let Some(dl) = stmt_deadline {
            if now >= dl {
                return Err(Error::query_timeout("canceling statement due to statement timeout"));
            }
        }
        if now >= sleep_end {
            return Ok(Value::String(String::new()));
        }
        let mut slice = Duration::from_millis(10).min(sleep_end.saturating_duration_since(now));
        if let Some(dl) = stmt_deadline {
            slice = slice.min(dl.saturating_duration_since(now));
        }
        if let Some((role_dl, _)) = super::role_limits::active_role_timeout_deadline() {
            slice = slice.min(role_dl.saturating_duration_since(now));
        }
        if !slice.is_zero() {
            std::thread::sleep(slice);
        }
    })
}

/// Resolve the audit log directory for `storage` (`sink::active_dir()` first, else config / DB path).
pub fn resolve_audit_dir(storage: &StorageEngine) -> Option<std::path::PathBuf> {
    if let Some(active) = crate::audit::sink::active_dir() {
        return Some(active);
    }
    let cfg = storage.config();
    if let Some(ref explicit) = cfg.audit.log_path {
        return explicit.is_dir().then(|| explicit.clone());
    }
    if let Some(ref p) = cfg.storage.path {
        let dir = p.join("audit");
        if dir.is_dir() {
            return Some(dir);
        }
    }
    let db_path = storage.db.path();
    let direct = db_path.join("audit");
    if direct.is_dir() {
        return Some(direct);
    }
    db_path.parent().map(|p| p.join("audit")).filter(|dir| dir.is_dir())
}

fn eval_audit_verify_scalar(args: &[Value]) -> Result<Value> {
    if !args.is_empty() {
        return Err(Error::query_execution("hdb_audit_verify takes no arguments"));
    }
    let Some(storage) = crate::sql::sequences::current_engine() else {
        return Ok(Value::Boolean(true));
    };
    if !caller_is_superuser(&storage)? {
        return Err(gate::denied_to("run hdb_audit_verify: must be superuser"));
    }
    let Some(dir) = resolve_audit_dir(&storage) else {
        return Ok(Value::Boolean(true));
    };
    match crate::audit::chain::verify(&dir, None, None) {
        Ok(crate::audit::chain::VerifyReport::Ok { .. }) => Ok(Value::Boolean(true)),
        Ok(crate::audit::chain::VerifyReport::Broken { .. }) => Ok(Value::Boolean(false)),
        Err(e) => Err(Error::io(format!("hdb_audit_verify failed: {e}"))),
    }
}
