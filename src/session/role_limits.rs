//! Per-role connection and resource limits (`SQLSTATE 53400`).
//!
//! Enforces `CONNECTION LIMIT` (`CREATE ROLE` / `ALTER ROLE`) and
//! `ALTER ROLE <name> SET LIMITS (max_connections = ..., max_concurrent_queries = ...,
//! statement_timeout = ..., max_result_rows = ..., max_memory_bytes = ...,
//! statements_per_minute = ...)` across PostgreSQL wire, MySQL wire, HTTP, MCP,
//! and embedded sessions.

use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use crate::storage::{is_reserved_role_name, RoleRecord, StorageEngine};
use crate::{Error, Result, Tuple, Value};

/// Shared error marker mapped to `SQLSTATE 53400` (`configuration_limit_exceeded`).
pub const CONFIGURATION_LIMIT_EXCEEDED_MARKER: &str = "configuration limit exceeded:";

/// Persisted per-role resource limits stored alongside [`RoleRecord`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct RoleLimits {
    /// Maximum concurrent sessions for this role (`-1` = unlimited).
    pub max_connections: Option<i64>,
    /// Maximum concurrent statements executing as this role.
    pub max_concurrent_queries: Option<u32>,
    /// Maximum per-statement wall-clock duration in milliseconds (`0` = unlimited).
    pub statement_timeout_ms: Option<u64>,
    /// Maximum rows returned by any single query for this role.
    pub max_result_rows: Option<u64>,
    /// Maximum approximate result-set memory in bytes for any single query.
    pub max_memory_bytes: Option<u64>,
    /// Maximum statements started per 60-second sliding window.
    pub statements_per_minute: Option<u32>,
}

impl RoleLimits {
    /// True when no extended limits are configured on the role.
    pub fn is_default(&self) -> bool {
        self.max_connections.is_none()
            && self.max_concurrent_queries.is_none()
            && self.statement_timeout_ms.is_none()
            && self.max_result_rows.is_none()
            && self.max_memory_bytes.is_none()
            && self.statements_per_minute.is_none()
    }

    /// Effective connection limit combining `RoleRecord::rolconnlimit` and `SET LIMITS`.
    pub fn effective_connection_limit(&self, record: &RoleRecord) -> Option<i64> {
        if let Some(explicit) = self.max_connections {
            return (explicit >= 0).then_some(explicit);
        }
        if record.rolsuper {
            return None;
        }
        (record.rolconnlimit >= 0).then_some(record.rolconnlimit)
    }

    /// Apply a partial `SET LIMITS (...)` update onto these limits.
    pub fn apply_patch(&mut self, patch: &RoleLimitsPatch) {
        if let Some(v) = patch.max_connections {
            self.max_connections = v;
        }
        if let Some(v) = patch.max_concurrent_queries {
            self.max_concurrent_queries = v;
        }
        if let Some(v) = patch.statement_timeout_ms {
            self.statement_timeout_ms = v;
        }
        if let Some(v) = patch.max_result_rows {
            self.max_result_rows = v;
        }
        if let Some(v) = patch.max_memory_bytes {
            self.max_memory_bytes = v;
        }
        if let Some(v) = patch.statements_per_minute {
            self.statements_per_minute = v;
        }
    }
}

/// Partial update parsed from `ALTER ROLE <name> SET LIMITS (...)`.
/// Outer `Some(None)` clears an individual limit (`-1` / `0` / `DEFAULT`).
#[allow(clippy::option_option)] // Tri-state ALTER ROLE patch semantics: None = UNSET, Some(None) = RESET TO NULL, Some(Some(v)) = SET v.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct RoleLimitsPatch {
    pub max_connections: Option<Option<i64>>,
    pub max_concurrent_queries: Option<Option<u32>>,
    pub statement_timeout_ms: Option<Option<u64>>,
    pub max_result_rows: Option<Option<u64>>,
    pub max_memory_bytes: Option<Option<u64>>,
    pub statements_per_minute: Option<Option<u32>>,
}

struct CachedEngineRoles {
    generation: u64,
    has_any_query_limits: bool,
    roles: HashMap<String, (RoleRecord, RoleLimits)>,
}

thread_local! {
    static TLS_HAS_ROLE_QUERY_LIMITS: Cell<Option<(u64, u64, bool)>> = const { Cell::new(None) };
}

struct RoleRuntime {
    connect_gate: parking_lot::Mutex<()>,
    active_queries: AtomicU32,
    minute_window_ms: parking_lot::Mutex<VecDeque<u64>>,
}

impl Default for RoleRuntime {
    fn default() -> Self {
        Self {
            connect_gate: parking_lot::Mutex::new(()),
            active_queries: AtomicU32::new(0),
            minute_window_ms: parking_lot::Mutex::new(VecDeque::new()),
        }
    }
}

fn role_cache() -> &'static DashMap<u64, CachedEngineRoles> {
    static CACHE: OnceLock<DashMap<u64, CachedEngineRoles>> = OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

fn runtime_states() -> &'static DashMap<(u64, String), Arc<RoleRuntime>> {
    static STATES: OnceLock<DashMap<(u64, String), Arc<RoleRuntime>>> = OnceLock::new();
    STATES.get_or_init(DashMap::new)
}

fn runtime_for(engine: u64, role: &str) -> Arc<RoleRuntime> {
    let key = (engine, role.to_ascii_lowercase());
    if let Some(existing) = runtime_states().get(&key) {
        return Arc::clone(existing.value());
    }
    Arc::clone(runtime_states().entry(key).or_default().value())
}

/// Fast thread-local check whether ANY role on `storage` at the current schema generation
/// configures per-query resource limits (`max_concurrent_queries`, `statements_per_minute`,
/// `statement_timeout`, `max_result_rows`, `max_memory_bytes`).
#[inline]
pub fn engine_has_any_role_query_limits(storage: &StorageEngine) -> Result<bool> {
    let engine = storage.instance_id();
    let generation = storage.schema_generation();
    if let Some((eng, gen, has_any)) = TLS_HAS_ROLE_QUERY_LIMITS.with(Cell::get) {
        if eng == engine && gen == generation {
            return Ok(has_any);
        }
    }
    if let Some(entry) = role_cache().get(&engine) {
        if entry.generation == generation {
            let has_any = entry.has_any_query_limits;
            TLS_HAS_ROLE_QUERY_LIMITS.with(|c| c.set(Some((engine, generation, has_any))));
            return Ok(has_any);
        }
    }
    let listed = storage.catalog().list_roles_with_limits()?;
    let mut has_any = false;
    let mut map = HashMap::with_capacity(listed.len());
    for (rec, lim) in listed {
        if lim.max_concurrent_queries.is_some()
            || lim.statements_per_minute.is_some()
            || lim.statement_timeout_ms.is_some()
            || lim.max_result_rows.is_some()
            || lim.max_memory_bytes.is_some()
        {
            has_any = true;
        }
        map.insert(rec.name.to_ascii_lowercase(), (rec, lim));
    }
    role_cache().insert(
        engine,
        CachedEngineRoles {
            generation,
            has_any_query_limits: has_any,
            roles: map,
        },
    );
    TLS_HAS_ROLE_QUERY_LIMITS.with(|c| c.set(Some((engine, generation, has_any))));
    Ok(has_any)
}

fn lookup_role_limits(storage: &StorageEngine, role: &str) -> Result<Option<(RoleRecord, RoleLimits)>> {
    if role.is_empty() || is_reserved_role_name(role) {
        return Ok(None);
    }
    let engine = storage.instance_id();
    let generation = storage.schema_generation();
    let key = role.to_ascii_lowercase();
    if let Some(entry) = role_cache().get(&engine) {
        if entry.generation == generation {
            return Ok(entry.roles.get(&key).cloned());
        }
    }
    let listed = storage.catalog().list_roles_with_limits()?;
    let mut has_any = false;
    let mut map = HashMap::with_capacity(listed.len());
    for (rec, lim) in listed {
        if lim.max_concurrent_queries.is_some()
            || lim.statements_per_minute.is_some()
            || lim.statement_timeout_ms.is_some()
            || lim.max_result_rows.is_some()
            || lim.max_memory_bytes.is_some()
        {
            has_any = true;
        }
        map.insert(rec.name.to_ascii_lowercase(), (rec, lim));
    }
    let found = map.get(&key).cloned();
    role_cache().insert(
        engine,
        CachedEngineRoles {
            generation,
            has_any_query_limits: has_any,
            roles: map,
        },
    );
    TLS_HAS_ROLE_QUERY_LIMITS.with(|c| c.set(Some((engine, generation, has_any))));
    Ok(found)
}

/// Construct a standardized `53400` configuration-limit error.
pub fn limit_exceeded_error(detail: impl std::fmt::Display) -> Error {
    Error::query_execution(format!("{CONFIGURATION_LIMIT_EXCEEDED_MARKER} {detail}"))
}

/// True if `err` is a `53400` per-role resource or connection limit error.
pub fn is_limit_exceeded_error(err: &Error) -> bool {
    err.to_string().contains(CONFIGURATION_LIMIT_EXCEEDED_MARKER)
}

thread_local! {
    static ROLE_TIMEOUT_DEADLINE: Cell<Option<(Instant, u64)>> = const { Cell::new(None) };
}

/// Check if an active per-role `statement_timeout` deadline on the current thread has expired.
pub fn check_role_statement_timeout() -> Result<()> {
    let Some((deadline, ms)) = ROLE_TIMEOUT_DEADLINE.with(Cell::get) else {
        return Ok(());
    };
    if Instant::now() >= deadline {
        return Err(limit_exceeded_error(format!(
            "statement_timeout ({ms}ms) exceeded for current role"
        )));
    }
    Ok(())
}

/// Active role `statement_timeout` remaining duration on this thread, if any.
pub fn active_role_timeout_deadline() -> Option<(Instant, u64)> {
    ROLE_TIMEOUT_DEADLINE.with(Cell::get)
}

/// Serialize connection admission for `(engine, role)` and enforce `CONNECTION LIMIT` /
/// `max_connections` against live backends.
///
/// `register_fn` publishes the role onto the session while holding the per-role gate so
/// two concurrent logins can never both observe `count == limit - 1` and slip past.
pub fn admit_role_connection(
    storage: &StorageEngine,
    role: &str,
    self_pid: i32,
    register_fn: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let Some((record, limits)) = lookup_role_limits(storage, role)? else {
        return register_fn();
    };
    let Some(max_conns) = limits.effective_connection_limit(&record) else {
        return register_fn();
    };
    let engine = storage.instance_id();
    let rt = runtime_for(engine, &record.name);
    let _guard = rt.connect_gate.lock();
    let other_live = super::scoped::live_backends()
        .iter()
        .filter_map(|entry| entry.value().upgrade())
        .filter(|state| {
            state.engine_instance() == engine
                && state.backend_pid() != self_pid
                && !state.is_terminated()
                && state.username().eq_ignore_ascii_case(&record.name)
        })
        .count();
    let max_usize = usize::try_from(max_conns).unwrap_or(0);
    if other_live >= max_usize {
        return Err(limit_exceeded_error(format!(
            "too many connections for role \"{}\" (limit {max_conns})",
            record.name
        )));
    }
    register_fn()
}

/// Enforce connection limit for an already-created session (e.g. `create_session` / HTTP / MCP).
pub fn check_existing_session_connection_limit(storage: &StorageEngine, role: &str, self_pid: i32) -> Result<()> {
    admit_role_connection(storage, role, self_pid, || Ok(()))
}

/// RAII guard enforcing per-role `max_concurrent_queries`, `statements_per_minute`,
/// `statement_timeout`, `max_result_rows`, and `max_memory_bytes`.
pub struct RoleQueryGuard {
    role_name: String,
    runtime: Option<Arc<RoleRuntime>>,
    decrement_concurrent: bool,
    previous_deadline: Option<(Instant, u64)>,
    installed_deadline: bool,
    max_result_rows: Option<u64>,
    max_memory_bytes: Option<u64>,
}

impl Drop for RoleQueryGuard {
    fn drop(&mut self) {
        if self.installed_deadline {
            let prev = self.previous_deadline;
            ROLE_TIMEOUT_DEADLINE.with(|cell| cell.set(prev));
        }
        if self.decrement_concurrent {
            if let Some(rt) = &self.runtime {
                rt.active_queries.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Admit a single statement execution for `role` on `storage`.
/// Nested internal SQL calls on the same thread reuse the outer deadline and do not double-count.
pub fn admit_role_query(storage: &StorageEngine, role: &str, nested: bool) -> Result<Option<RoleQueryGuard>> {
    if nested || role.is_empty() || is_reserved_role_name(role) || !engine_has_any_role_query_limits(storage)? {
        return Ok(None);
    }
    let Some((record, limits)) = lookup_role_limits(storage, role)? else {
        return Ok(None);
    };
    if limits.max_concurrent_queries.is_none()
        && limits.statements_per_minute.is_none()
        && limits.statement_timeout_ms.is_none()
        && limits.max_result_rows.is_none()
        && limits.max_memory_bytes.is_none()
    {
        return Ok(None);
    }

    let engine = storage.instance_id();
    let rt = runtime_for(engine, &record.name);

    if let Some(rate_cap) = limits.statements_per_minute {
        let now_ms = now_epoch_ms();
        let cutoff = now_ms.saturating_sub(60_000);
        let mut win = rt.minute_window_ms.lock();
        while win.front().is_some_and(|&ts| ts <= cutoff) {
            win.pop_front();
        }
        if win.len() >= rate_cap as usize {
            return Err(limit_exceeded_error(format!(
                "statements_per_minute ({rate_cap}) exceeded for role \"{}\"",
                record.name
            )));
        }
        win.push_back(now_ms);
    }

    let mut decrement_concurrent = false;
    if let Some(max_conc) = limits.max_concurrent_queries {
        loop {
            let current = rt.active_queries.load(Ordering::Acquire);
            if current >= max_conc {
                return Err(limit_exceeded_error(format!(
                    "max_concurrent_queries ({max_conc}) exceeded for role \"{}\"",
                    record.name
                )));
            }
            if rt
                .active_queries
                .compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                decrement_concurrent = true;
                break;
            }
        }
    }

    let mut previous_deadline = None;
    let installed_deadline = if let Some(timeout_ms) = limits.statement_timeout_ms.filter(|&ms| ms > 0) {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        previous_deadline = ROLE_TIMEOUT_DEADLINE.with(|cell| cell.replace(Some((deadline, timeout_ms))));
        true
    } else {
        false
    };

    Ok(Some(RoleQueryGuard {
        role_name: record.name,
        runtime: Some(rt),
        decrement_concurrent,
        previous_deadline,
        installed_deadline,
        max_result_rows: limits.max_result_rows,
        max_memory_bytes: limits.max_memory_bytes,
    }))
}

fn approx_value_bytes(val: &Value) -> u64 {
    match val {
        Value::Null | Value::ColumnarRef => 1,
        Value::Boolean(_) => 1,
        Value::Int2(_) => 2,
        Value::Int4(_) | Value::Float4(_) | Value::Date(_) => 4,
        Value::Int8(_) | Value::Float8(_) | Value::Time(_) | Value::Timestamp(_) | Value::Interval(_) => 8,
        Value::Uuid(_) | Value::Numeric(_) | Value::DictRef { .. } => 16,
        Value::CasRef { .. } => 64,
        Value::String(s) | Value::Json(s) => 24 + s.len() as u64,
        Value::Bytes(b) => 24 + b.len() as u64,
        Value::Vector(v) => 24 + (v.len() as u64).saturating_mul(4),
        Value::PgScalar(s) => 32 + s.0.to_pg_text().len() as u64,
        Value::Array(items) => 24 + items.iter().map(approx_value_bytes).sum::<u64>(),
    }
}

impl RoleQueryGuard {
    /// Enforce `statement_timeout`, `max_result_rows`, and `max_memory_bytes` on a materialized result set.
    pub fn check_rows(&self, rows: &[Tuple]) -> Result<()> {
        check_role_statement_timeout()?;
        if let Some(max_rows) = self.max_result_rows {
            let count = rows.len() as u64;
            if count > max_rows {
                return Err(limit_exceeded_error(format!(
                    "max_result_rows ({max_rows}) exceeded for role \"{}\" (query produced {count} rows)",
                    self.role_name
                )));
            }
        }
        if let Some(max_bytes) = self.max_memory_bytes {
            let mut total: u64 = 0;
            for tuple in rows {
                total = total.saturating_add(24);
                for val in &tuple.values {
                    total = total.saturating_add(approx_value_bytes(val));
                }
                if total > max_bytes {
                    return Err(limit_exceeded_error(format!(
                        "max_memory_bytes ({max_bytes}) exceeded for role \"{}\"",
                        self.role_name
                    )));
                }
            }
        }
        Ok(())
    }
}

/// Active effective principal role name for the current thread/session.
pub fn effective_role_for_limits(storage: &StorageEngine, fallback_login: Option<&str>) -> String {
    match crate::privileges::access::current_principal(storage) {
        crate::privileges::Principal::Role { name, .. } => name.to_string(),
        crate::privileges::Principal::Unrestricted => fallback_login.unwrap_or_default().to_string(),
        crate::privileges::Principal::Anonymous => "anon".to_string(),
    }
}

/// Enforce `max_result_rows` and `max_memory_bytes` for `role` on a materialized result set.
pub fn enforce_role_result_rows(storage: &StorageEngine, role: &str, rows: &[Tuple]) -> Result<()> {
    check_role_statement_timeout()?;
    if role.is_empty() || is_reserved_role_name(role) || !engine_has_any_role_query_limits(storage)? {
        return Ok(());
    }
    let Some((record, limits)) = lookup_role_limits(storage, role)? else {
        return Ok(());
    };
    if limits.max_result_rows.is_none() && limits.max_memory_bytes.is_none() {
        return Ok(());
    }
    let guard = RoleQueryGuard {
        role_name: record.name,
        runtime: None,
        decrement_concurrent: false,
        previous_deadline: None,
        installed_deadline: false,
        max_result_rows: limits.max_result_rows,
        max_memory_bytes: limits.max_memory_bytes,
    };
    guard.check_rows(rows)
}
