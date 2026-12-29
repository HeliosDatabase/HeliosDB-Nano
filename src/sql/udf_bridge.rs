//! Process-scoped bridge that lets the session-less expression evaluator invoke
//! a user-defined function.
//!
//! # Why a process-scoped handle and not a constructor argument
//!
//! `Evaluator` is built at dozens of sites as `Evaluator::new(schema)` with no
//! database handle at all (the procedural runtime builds one from an EMPTY
//! schema, the constant folder builds one with no storage, every physical
//! operator builds one per plan node). Threading an `Arc<FunctionRegistry>` plus
//! a re-entrant SQL executor through all of them would touch every one of those
//! call sites and change a very hot constructor.
//!
//! This module follows the precedent the repo already set for exactly this
//! problem: [`crate::sql::sequences`]'s `install_persistence` / `persist_handle`
//! pair, which is how `nextval`/`setval` reach durable storage from inside the
//! same evaluator. A `Weak` is stored at DB open and upgraded only when the work
//! actually happens, so nothing is added to the per-statement hot path.
//!
//! # Hot-path contract (READ BEFORE MOVING THIS CALL)
//!
//! [`resolve_owned`] is consulted by the TERMINAL `_` arm of
//! `Evaluator::evaluate_scalar_function`, only after every built-in function
//! name has already failed to match (and by UDF default stability analysis).
//! A built-in call never touches this
//! module — no lock, no upgrade, no map lookup. Moving the lookup ahead of the
//! built-in dispatch would put a mutex + `Weak::upgrade` + `RwLock` read on the
//! single hottest expression path in the engine; the perf gate
//! (`benches/public/ci_perf_smoke.sh`) exists to catch that.
//!
//! # Ownership / no Arc cycle
//!
//! [`install`] stores a `Weak<UdfBridge>`. The single strong reference lives in
//! the `EmbeddedDatabase::udf_bridge` field of the database that installed it,
//! and `EmbeddedDatabase::clone_for_trigger` deliberately leaves that field
//! EMPTY on the clones it mints. That asymmetry is load-bearing: the bridge's
//! `exec` closure captures a `clone_for_trigger()` handle, so a clone that
//! carried the bridge would close the loop `Arc<UdfBridge> -> handle ->
//! Arc<UdfBridge>`, the strong count would never reach zero, `StorageEngine`'s
//! `Drop` would never run and the data dir would stay locked. This repo has
//! shipped precisely that bug once (the SIGTERM/Drop incident); do not "tidy"
//! the clone into copying every field.
//!
//! # Several databases in one process
//!
//! `sequences` used to keep a single last-open-wins slot; sprinter d15933f528b0
//! established that this was NOT fine there either (a live database's `setval`
//! landed in another database's store) and replaced it with one namespace per
//! `StorageEngine`, selected by a per-statement thread-local. It has never been
//! fine here: `cargo test` opens dozens of `EmbeddedDatabase`s concurrently in
//! one process, and a single slot would let database B's open silently steal
//! resolution from a query still running against database A — a flaky "Unknown
//! scalar function" for a function that plainly exists.
//!
//! A database-installed bridge records the engine's unique instance ID. SQL
//! dispatch uses the calling database already bound by `sequences::EngineScope`:
//! a healthy same-name routine belongs to that registry, and a quarantined
//! negative lookup must return Storage before another database/body or a once
//! subquery fallback can run. Registry ownership reuses the existing engine
//! scope; the borrowed caller transaction is propagated separately during
//! synchronous planning/evaluation. Built-in scalar dispatch remains unchanged.
//! Registry availability is checked only for a missing name.
//!
//! Public contextless `install`/`resolve` retain the legacy newest-live-name
//! resolution when no engine context is installed. A current engine without
//! an installed bridge has no user functions; it never borrows a foreign body.

use std::cell::Cell;
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::Mutex;

use super::functions::FunctionRegistry;
use crate::{Error, Result, Value};

/// Re-entrant SQL executor used to run a routine body.
///
/// Contract (identical to the closure `EmbeddedDatabase::execute_call_plan`
/// hands to `execute_procedure`): a `SELECT`/`WITH` statement returns its rows
/// as `Vec<Vec<Value>>`; anything else is executed for effect and returns an
/// empty row set.
pub type UdfSqlExecutor = Box<dyn Fn(&str) -> Result<Vec<Vec<Value>>> + Send + Sync>;

/// Everything the evaluator needs to run a user-defined function.
pub struct UdfBridge {
    /// The registry the calling database registered its functions into.
    pub registry: Arc<FunctionRegistry>,
    /// Re-entrant executor for the function body.
    pub exec: UdfSqlExecutor,
    /// Maximum nested UDF invocations on one thread. Sourced from
    /// `[session] udf_max_call_depth` (see `crate::config::SessionConfig`), NOT
    /// a hardcoded constant.
    pub max_call_depth: u32,
}

/// Every installed bridge, oldest first. `Weak`, so an entry never keeps a
/// database (and therefore a `StorageEngine`, and therefore a data-dir lock)
/// alive; dead entries are pruned on the next install.
struct InstalledBridge {
    engine: Option<u64>,
    bridge: Weak<UdfBridge>,
}

static BRIDGES: OnceLock<Mutex<Vec<InstalledBridge>>> = OnceLock::new();

fn bridges() -> &'static Mutex<Vec<InstalledBridge>> {
    BRIDGES.get_or_init(|| Mutex::new(Vec::new()))
}

/// Install a bridge for this process. Called once per `EmbeddedDatabase` open,
/// next to `sequences::install_persistence`. Takes `&Arc` and downgrades, so the
/// caller keeps the only strong reference.
pub fn install(bridge: &Arc<UdfBridge>) {
    install_owned(None, bridge);
}

/// Bind a managed database's bridge without changing public contextless APIs.
/// Only the stable ID is retained; this adds no engine/bridge ownership cycle.
pub(crate) fn install_on(engine: &crate::storage::StorageEngine, bridge: &Arc<UdfBridge>) {
    install_owned(Some(engine.instance_id()), bridge);
}

fn install_owned(engine: Option<u64>, bridge: &Arc<UdfBridge>) {
    let mut guard = bridges().lock();
    guard.retain(|entry| entry.bridge.strong_count() > 0);
    guard.push(InstalledBridge {
        engine,
        bridge: Arc::downgrade(bridge),
    });
}

/// The most recently installed live bridge whose registry defines `name`.
///
/// `None` means no open database in this process has such a function — the
/// caller then reports its ordinary "unknown function" error. This public
/// contextless API retains legacy lookup; SQL dispatch uses `resolve_owned`.
pub fn resolve(name: &str) -> Option<Arc<UdfBridge>> {
    resolve_contextless(&bridges().lock(), name)
}

fn resolve_contextless(installed: &[InstalledBridge], name: &str) -> Option<Arc<UdfBridge>> {
    for entry in installed.iter().rev() {
        if let Some(bridge) = entry.bridge.upgrade() {
            if bridge.registry.function_exists(name) {
                return Some(bridge);
            }
        }
    }
    None
}

/// Look up the bridge bound to a specific `StorageEngine` instance, if any.
pub(crate) fn bridge_for_engine(engine: &crate::storage::StorageEngine) -> Option<Arc<UdfBridge>> {
    let target = Some(engine.instance_id());
    let guard = bridges().lock();
    guard
        .iter()
        .rev()
        .filter(|entry| entry.engine == target)
        .find_map(|entry| entry.bridge.upgrade())
}

/// SQL invocation lookup. An installed calling owner is authoritative even
/// when its name is absent: never invoke a different database's routine body.
/// Only a missing engine context permits the legacy contextless lookup.
pub(crate) fn resolve_owned(name: &str) -> Result<Option<Arc<UdfBridge>>> {
    if let Some(engine) = super::sequences::current_engine_id() {
        let owned = {
            let guard = bridges().lock();
            guard
                .iter()
                .rev()
                .filter(|entry| entry.engine == Some(engine))
                .find_map(|entry| entry.bridge.upgrade())
        };
        if let Some(bridge) = owned {
            // Routine DDL retains this map's write guard through native IO.
            // Keep only its stable Arc while waiting, so unrelated databases'
            // managed UDF calls do not wait behind the global bridge mutex.
            let exists = bridge.registry.function_exists_checked(name)?;
            return Ok(exists.then_some(bridge));
        }
        // A SQL engine without an installed routine registry does not define
        // this function; its scope cannot borrow a different database's body.
        return Ok(None);
    }
    Ok(resolve(name))
}

thread_local! {
    /// Nested UDF invocations on THIS thread. A function body re-enters the
    /// planner and evaluator, so a self-recursive body would otherwise recurse
    /// until the thread's stack is exhausted (an abort, not an error).
    static CALL_DEPTH: Cell<u32> = const { Cell::new(0) };
    // The owned frame distinguishes an explicitly absent caller from a nested
    // storage-less evaluation. No reference is retained in this metadata.
    static CALLER_OWNER: Cell<Option<(u64, bool)>> = const { Cell::new(None) };
}

scoped_tls::scoped_thread_local!(static CALLER_TRANSACTION: crate::storage::Transaction);

struct CallerOwnerGuard(Option<(u64, bool)>);

impl Drop for CallerOwnerGuard {
    fn drop(&mut self) {
        CALLER_OWNER.with(|owner| owner.set(self.0));
    }
}

/// Run synchronous planning/evaluation with this execution's actual caller.
/// An explicit None masks even a same-engine outer caller. A storage-less
/// nested evaluator inherits by not introducing a new execution boundary.
pub(crate) fn with_caller_transaction<R>(
    engine_id: u64,
    txn: Option<&crate::storage::Transaction>,
    body: impl FnOnce() -> R,
) -> R {
    let previous = CALLER_OWNER.with(|owner| owner.get());
    // Ordinary autocommit execution has no borrowed caller to mask. Leave
    // its metadata untouched; nested explicit absence already masks the key.
    if txn.is_none() && !previous.is_some_and(|(_, borrowed)| borrowed) {
        return body();
    }
    CALLER_OWNER.with(|owner| owner.set(Some((engine_id, txn.is_some()))));
    let _owner = CallerOwnerGuard(previous);
    let _ddl_guard = txn
        .filter(|t| !t.is_statement_scoped())
        .map(|t| crate::storage::ddl_journal::bind(Arc::clone(t.ddl_journal())));
    match txn {
        Some(txn) => CALLER_TRANSACTION.set(txn, body),
        None => body(),
    }
}

/// Same as [`with_caller_transaction`], except it binds `txn`'s DDL journal only when
/// one has already been initialized and is non-empty, avoiding lazy `OnceLock` allocation
/// on pure PK `SELECT`/`UPDATE`/`INSERT` fast paths so `READ COMMITTED` session transactions
/// remain zero-allocation recyclable.
pub(crate) fn with_caller_transaction_existing_ddl<R>(
    engine_id: u64,
    txn: Option<&crate::storage::Transaction>,
    body: impl FnOnce() -> R,
) -> R {
    let previous = CALLER_OWNER.with(|owner| owner.get());
    if txn.is_none() && !previous.is_some_and(|(_, borrowed)| borrowed) {
        return body();
    }
    CALLER_OWNER.with(|owner| owner.set(Some((engine_id, txn.is_some()))));
    let _owner = CallerOwnerGuard(previous);
    let _ddl_guard = txn
        .filter(|t| !t.is_statement_scoped())
        .and_then(crate::storage::Transaction::existing_ddl_journal)
        .filter(|j| !j.is_empty())
        .cloned()
        .map(crate::storage::ddl_journal::bind);
    match txn {
        Some(txn) => CALLER_TRANSACTION.set(txn, body),
        None => body(),
    }
}

/// Borrow only within this synchronous call; the returned SQL values are owned.
pub(crate) fn with_matching_caller_transaction<R>(
    engine_id: u64,
    body: impl FnOnce(Option<&crate::storage::Transaction>) -> R,
) -> R {
    if CALLER_OWNER.with(|owner| owner.get()) == Some((engine_id, true)) && CALLER_TRANSACTION.is_set() {
        CALLER_TRANSACTION.with(|txn| body(Some(txn)))
    } else {
        body(None)
    }
}

/// Restores the depth counter on every exit path, including the `?` early
/// returns inside the interpreter and a panic unwinding through it.
struct DepthGuard;

impl Drop for DepthGuard {
    fn drop(&mut self) {
        CALL_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
    }
}

/// Current nesting depth. Test/diagnostic helper; the guard keeps it at 0
/// outside a UDF call.
pub fn current_call_depth() -> u32 {
    CALL_DEPTH.with(|d| d.get())
}

/// Invoke user-defined function `name` with already-evaluated `args`.
///
/// This is the production caller `FunctionRegistry::execute_function` never had:
/// the interpreter itself (`LANGUAGE sql` bodies via `execute_sql_function`,
/// `LANGUAGE plpgsql` bodies via `execute_plpgsql_function`) is unchanged and is
/// NOT reimplemented here.
///
/// Errors are always loud: an unknown name, a bad argument count, an
/// unsupported language, a body statement that fails, or the depth limit below
/// all surface to the caller.
pub fn call_scalar(bridge: &UdfBridge, name: &str, args: &[Value]) -> Result<Value> {
    let depth = CALL_DEPTH.with(|d| d.get());
    if depth >= bridge.max_call_depth {
        return Err(Error::sql_state(
            "54001",
            format!(
                "Function '{}' was NOT executed: UDF call depth limit ({}) exceeded (recursive \
                 function?). Raise `[session] udf_max_call_depth` in config.toml if the nesting is \
                 legitimate.",
                name, bridge.max_call_depth
            ),
        ));
    }
    CALL_DEPTH.with(|d| d.set(depth.saturating_add(1)));
    let _guard = DepthGuard;

    let meta_info = bridge
        .registry
        .resolve_function_for_args(name, args)
        .ok()
        .flatten()
        .or_else(|| bridge.registry.get_function_with_meta(name));
    let needs_stmt_txn = meta_info.as_ref().is_some_and(|(func, _)| {
        func.language.eq_ignore_ascii_case("plpgsql")
            && super::routine_cache::parsed_block(&func.body)
                .is_ok_and(|b| super::procedural::meta::block_needs_statement_txn(&b))
    });
    let meta = meta_info.map(|(_, m)| m).unwrap_or_default();

    run_under_routine_scope(name, &meta, needs_stmt_txn, || {
        bridge.registry.execute_function(name, args, |sql| (bridge.exec)(sql))
    })
}

/// Invoke a set-returning or composite-OUT user-defined function `name` with `args`.
pub fn call_set(
    bridge: &UdfBridge,
    name: &str,
    args: &[Value],
    expected_cols: Option<&[(String, crate::DataType)]>,
) -> Result<Vec<Vec<Value>>> {
    let depth = CALL_DEPTH.with(|d| d.get());
    if depth >= bridge.max_call_depth {
        return Err(Error::sql_state(
            "54001",
            format!(
                "Function '{}' was NOT executed: UDF call depth limit ({}) exceeded (recursive \
                 function?). Raise `[session] udf_max_call_depth` in config.toml if the nesting is \
                 legitimate.",
                name, bridge.max_call_depth
            ),
        ));
    }
    CALL_DEPTH.with(|d| d.set(depth.saturating_add(1)));
    let _guard = DepthGuard;

    let meta_info = bridge
        .registry
        .resolve_function_for_args(name, args)
        .ok()
        .flatten()
        .or_else(|| bridge.registry.get_function_with_meta(name));
    let needs_stmt_txn = meta_info.as_ref().is_some_and(|(func, _)| {
        func.language.eq_ignore_ascii_case("plpgsql")
            && super::routine_cache::parsed_block(&func.body)
                .is_ok_and(|b| super::procedural::meta::block_needs_statement_txn(&b))
    });
    let meta = meta_info.map(|(_, m)| m).unwrap_or_default();

    run_under_routine_scope(name, &meta, needs_stmt_txn, || {
        bridge
            .registry
            .execute_set_function(name, args, expected_cols, |sql| (bridge.exec)(sql))
    })
}

/// Apply `SECURITY DEFINER`, routine `SET search_path`, and an autocommit
/// statement-scoped transaction (when needed for `EXCEPTION` savepoints or DML)
/// around a routine invocation, restoring all session state on exit.
pub(crate) fn run_under_routine_scope<R>(
    routine_name: &str,
    meta: &super::procedural::meta::RoutineMeta,
    needs_stmt_txn: bool,
    body: impl FnOnce() -> Result<R>,
) -> Result<R> {
    let _user_code = crate::user_code::UserCode::starts();
    let engine = super::sequences::current_engine();

    // 1. SECURITY DEFINER role switch (restored on Drop even on error/unwind).
    struct RoleRestoreGuard {
        scoped: std::sync::Arc<crate::session::scoped::SessionScopedState>,
        prev_role: Option<std::sync::Arc<str>>,
        /// The rows are the owner's as well, not those of a request's token.
        _own_rights: crate::privileges::request::OwnRights,
    }
    impl Drop for RoleRestoreGuard {
        fn drop(&mut self) {
            self.scoped.access().set_role(self.prev_role.as_deref());
        }
    }

    let _role_guard = if meta.security_definer {
        if let (Some(eng), Some(scoped)) = (engine.as_ref(), crate::session_scoped_state_tls()) {
            let owners = crate::privileges::catalog::snapshot(eng)?;
            let owner = owners
                .owner_of(
                    crate::privileges::catalog::FUNCTION,
                    &crate::privileges::gate::routine_key(routine_name),
                )
                .to_string();
            let prev_role = scoped.access().role();
            scoped.access().set_role(Some(&owner));
            Some(RoleRestoreGuard {
                scoped,
                prev_role,
                _own_rights: crate::privileges::request::with_own_rights(),
            })
        } else {
            None
        }
    } else {
        None
    };

    // 2. Routine-level `SET search_path = ...` override (restored on Drop).
    let run_with_tx = || -> Result<R> {
        if needs_stmt_txn {
            if let Some(eng) = engine.as_ref() {
                let has_caller = with_matching_caller_transaction(eng.instance_id(), |t| t.is_some());
                if !has_caller {
                    let _statement_locks = eng.table_locks().statement_scope();
                    let stmt_txn = eng.begin_autocommit_transaction()?;
                    let res = with_caller_transaction(eng.instance_id(), Some(&stmt_txn), body);
                    match res {
                        Ok(val) => {
                            stmt_txn.commit()?;
                            return Ok(val);
                        }
                        Err(err) => {
                            let _ = stmt_txn.rollback();
                            return Err(err);
                        }
                    }
                }
            }
        }
        body()
    };

    if let Some(sp) = meta.search_path.as_deref() {
        crate::with_routine_search_path(sp, run_with_tx)
    } else {
        run_with_tx()
    }
}

/// Enter/restore `CALL_DEPTH` for a `CALL` procedure invocation (`54001` on overflow).
pub(crate) fn with_procedure_depth<R>(proc_name: &str, max_depth: u32, body: impl FnOnce() -> Result<R>) -> Result<R> {
    let depth = CALL_DEPTH.with(|d| d.get());
    if depth >= max_depth {
        return Err(Error::sql_state(
            "54001",
            format!(
                "Procedure '{}' was NOT executed: routine call depth limit ({}) exceeded (recursive \
                 procedure?). Raise `[session] udf_max_call_depth` in config.toml if the nesting is \
                 legitimate.",
                proc_name, max_depth
            ),
        ));
    }
    CALL_DEPTH.with(|d| d.set(depth.saturating_add(1)));
    let _guard = DepthGuard;
    body()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::sql::functions::StoredFunction;
    use crate::sql::logical_plan::{FunctionParam, ParamMode};
    use crate::DataType;

    fn double_fn() -> StoredFunction {
        StoredFunction {
            name: "ub_double".to_string(),
            or_replace: false,
            params: vec![FunctionParam {
                name: "x".to_string(),
                data_type: DataType::Int4,
                mode: ParamMode::In,
                default: None,
            }],
            return_type: Some(DataType::Int4),
            body: "SELECT $1 * 2".to_string(),
            language: "sql".to_string(),
            volatility: None,
            created_at: 0,
        }
    }

    #[test]
    fn call_scalar_runs_the_body_and_restores_depth() {
        let registry = Arc::new(FunctionRegistry::new());
        registry.register_function(double_fn()).unwrap();
        let bridge = UdfBridge {
            registry,
            exec: Box::new(|sql: &str| {
                assert!(sql.contains("21"), "argument must be interpolated: {sql}");
                Ok(vec![vec![Value::Int4(42)]])
            }),
            max_call_depth: 4,
        };

        assert_eq!(current_call_depth(), 0);
        let out = call_scalar(&bridge, "ub_double", &[Value::Int4(21)]).unwrap();
        assert_eq!(out, Value::Int4(42));
        assert_eq!(current_call_depth(), 0, "the guard must restore the depth");
    }

    #[test]
    fn depth_limit_is_enforced_and_names_the_limit() {
        let registry = Arc::new(FunctionRegistry::new());
        registry.register_function(double_fn()).unwrap();
        let body_runs = Arc::new(Mutex::new(0_u32));
        let seen = Arc::clone(&body_runs);
        let bridge = UdfBridge {
            registry,
            exec: Box::new(move |_sql: &str| {
                *seen.lock() += 1;
                Ok(vec![vec![Value::Int4(1)]])
            }),
            max_call_depth: 2,
        };

        // Simulate being two frames deep already: the next call must be refused.
        CALL_DEPTH.with(|d| d.set(2));
        let err = call_scalar(&bridge, "ub_double", &[Value::Int4(1)]).unwrap_err();
        CALL_DEPTH.with(|d| d.set(0));
        let msg = err.to_string();
        assert!(msg.contains("depth limit (2)"), "message must name the limit: {msg}");
        assert!(msg.contains("ub_double"), "message must name the function: {msg}");
        assert_eq!(*body_runs.lock(), 0, "the body must not have run");
    }

    #[test]
    fn resolve_skips_bridges_that_do_not_define_the_name() {
        // Two live bridges: only the OLDER one defines `ub_double`. Resolution
        // must find it rather than stopping at the newest bridge — that is what
        // keeps parallel tests (each opening its own database) from stealing each
        // other's function resolution.
        let with_fn = Arc::new(FunctionRegistry::new());
        with_fn.register_function(double_fn()).unwrap();
        let first = Arc::new(UdfBridge {
            registry: with_fn,
            exec: Box::new(|_sql: &str| Ok(vec![vec![Value::Int4(1)]])),
            max_call_depth: 4,
        });
        let second = Arc::new(UdfBridge {
            registry: Arc::new(FunctionRegistry::new()),
            exec: Box::new(|_sql: &str| Ok(vec![])),
            max_call_depth: 4,
        });
        install(&first);
        install(&second);

        let found = resolve("ub_double").expect("the older bridge defines it");
        assert!(found.registry.function_exists("ub_double"));
        assert!(resolve("ub_defined_nowhere").is_none());

        // `found` is itself a strong reference — it must go before the bridge can
        // die, which is exactly the ownership rule the database relies on.
        drop(found);
        drop(second);
        drop(first);
        // Dropped bridges must never be resolvable again.
        assert!(resolve("ub_double").is_none());
    }

    #[test]
    fn unknown_function_is_loud() {
        let bridge = UdfBridge {
            registry: Arc::new(FunctionRegistry::new()),
            exec: Box::new(|_sql: &str| Ok(vec![])),
            max_call_depth: 4,
        };
        let err = call_scalar(&bridge, "ub_missing", &[]).unwrap_err().to_string();
        assert!(err.contains("does not exist"), "got: {err}");
    }
}

#[cfg(test)]
#[path = "routine_uninstalled_owner_tests.rs"]
mod routine_uninstalled_owner_tests;

#[cfg(test)]
#[path = "routine_caller_transaction_scope_tests.rs"]
mod routine_caller_transaction_scope_tests;
