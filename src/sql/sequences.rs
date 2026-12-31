//! Per-database runtime for `CREATE SEQUENCE` / `nextval` / `currval` /
//! `setval`, backed by durable catalog records.
//!
//! # Durability model (v3.60.0)
//!
//! Each sequence has two durable records in the catalog (see
//! [`crate::storage::catalog`]):
//! * `meta:sequence:<name>` — the [`PersistedSequence`] config (start,
//!   increment, min, max, cache, cycle, owner). Written on CREATE/ALTER/DROP
//!   by the executor (which holds storage); rides the normal post-statement
//!   durability barrier.
//! * `meta:seqstate:<name>` — the [`PersistedSeqState`] high-water mark. This
//!   is the tiny, hot record that is fsynced *explicitly* (via
//!   [`StorageEngine::flush_sequence_state`]) before any value in a reserved
//!   block is served.
//!
//! At runtime each sequence has a lock-free [`SeqRuntime`] (per-sequence
//! `Arc`, so different sequences never contend). `nextval` serves values with
//! an atomic CAS inside a durable window `[next ..= block_end]`; only when the
//! window is exhausted does it take the per-sequence refill mutex, reserve a
//! fresh block, fsync the new high-water mark, and *then* publish the window.
//!
//! ## THE NO-DUPLICATE INVARIANT
//!
//! A value `V` is returned by `nextval` ONLY AFTER a durable high-water mark
//! `H >= V` (`PersistedSeqState.last_reserved`) has been fsynced to disk. The
//! refill path persists+fsyncs the new block's `last_reserved` BEFORE
//! publishing `block_end`/`next` to the lock-free atomics (a `Release` store
//! gated behind the in-critical-section fsync, read with `Acquire`), so no
//! value within a block is observable until its backing fsync has completed.
//! On crash+restart the runtime resumes strictly PAST `last_reserved`, so
//! every value the prior process could have served is `<= last_reserved` and
//! is never produced again. The unused tail of an in-flight cache block
//! becomes a gap — which is CORRECT and identical to PostgreSQL/Oracle
//! cached-sequence semantics.
//!
//! Corollaries: `setval` fsyncs before returning; `currval` never advances
//! durable state; a CYCLE wrap point is itself fsynced as the new
//! `last_reserved` before the wrapped value is served. The invariant holds
//! under concurrency (publication is a `Release` gated behind the fsync) and
//! across processes (the refill critical section re-reads durable state and
//! takes the max, so two processes over one data dir never reserve
//! overlapping ranges).
//!
//! ## The store belongs to ONE DATABASE (sprinter d15933f528b0 / 064a59d8fb7c)
//!
//! Through v4.39.0 both halves of this module's state were single
//! process-globals: one `Weak<StorageEngine>` slot that every
//! `EmbeddedDatabase` open UNCONDITIONALLY overwrote, and one runtime map keyed
//! by bare sequence name. With more than one database in a process that meant
//!
//! * a live database's `setval`/`nextval` refill flushed its durable high-water
//!   into a DIFFERENT database's store; or, once that other database had been
//!   dropped, the `Weak` failed to upgrade and a perfectly healthy database
//!   answered `setval requires storage context`; and
//! * `CREATE SEQUENCE s START WITH 500` in database B could be answered by
//!   database A's `s` (or auto-vivified at 1 in A, which is where the "START
//!   WITH returned 1" report came from — the clause was always parsed and
//!   persisted correctly).
//!
//! Both are gone. Every runtime map and every persistence handle now hangs off
//! [`SeqNamespace`], one per `StorageEngine`, and is reached THROUGH the engine
//! that owns it — never through "whoever opened last".
//!
//! ## `currval` is SESSION-scoped, this store is not (sprinter 7903b7111cb4)
//!
//! "Per-database" above describes the STORE — a durability and scalability
//! decision. It does NOT describe `currval`'s observable semantics, and for a
//! while it wrongly did: [`try_currval`] read the shared runtime, so connection
//! A's `nextval` answered connection B's `currval` (a client recovering the id
//! it had just inserted could be handed another tenant's id, silently) and a
//! sequence this session had never advanced answered `0` instead of raising.
//!
//! `currval`'s per-session value now lives on
//! `crate::session::scoped::SessionScopedState`, written by the same
//! `nextval()` evaluator arm that records `lastval()`, and an undefined
//! `currval` raises SQLSTATE 55000 with PostgreSQL's wording. [`try_currval`] /
//! [`currval`] below remain as the DATABASE-wide primitive — they are what the
//! module's own unit tests exercise (no session exists there) and they never
//! answer a SQL `currval()` call any more.
//!
//! ## PostgreSQL 18 parity (sprinter 0a67a0637345)
//! * `nextval('x')` and `setval('x', ...)` on an unknown sequence error with
//!   `relation "x" does not exist` (SQLSTATE `42P01`) instead of
//!   auto-vivifying a default sequence.
//! * `CREATE SEQUENCE x` without `IF NOT EXISTS` on an existing sequence
//!   errors with `relation "x" already exists` (SQLSTATE `42P07`);
//!   `IF NOT EXISTS` is honoured as a no-op and `ALTER SEQUENCE ... RESTART WITH`
//!   is the way to re-seed.
//!
//! ## Memory-only / storage-absent fallback
//! When NO database exists in this process (pure in-memory expression
//! evaluation), registered sequences run volatile: state lives only in the
//! in-process atomics and no fsync is attempted. Unregistered names still
//! error with `relation "x" does not exist`.
//! That is the ONLY path to the volatile branch — a registered database always
//! resolves a namespace with a live engine, so opening a database can never
//! silently turn its sequences volatile.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::Mutex;

use crate::storage::StorageEngine;
use crate::storage::{PersistedSeqState, PersistedSequence};
use crate::{Error, Result};

/// Live runtime state for one sequence. Config fields are an immutable
/// snapshot of the persisted definition; the hot fields are atomics so the
/// common `nextval` path is lock-free.
struct SeqRuntime {
    increment: i64,
    min_value: i64,
    max_value: i64,
    /// Reservation block size (>= 1). A perf hint only — never lets a served
    /// value exceed the bound (see `clamp_block_end`).
    cache: i64,
    cycle: bool,
    /// The start value the *first ever* `nextval` returns when `is_called`
    /// is false (CREATE / `setval(., false)` / RESTART).
    start: i64,
    /// The exact value the first `nextval` serves while `is_called` is still
    /// false. For a fresh CREATE this equals `start`; for `RESTART WITH n` and
    /// `setval(., false)` it is `n` (which may differ from `start`). The refill
    /// path serves this (after fsyncing it durable) instead of `start` so the
    /// not-yet-called target is honoured even when it is below `start`.
    not_called_target: i64,

    /// Next value to hand out (lock-free fast-path CAS target).
    next: AtomicI64,
    /// Inclusive last value reservable from the current durable block. When
    /// `next` steps past this, a refill is required.
    block_end: AtomicI64,
    /// Whether any value has been served (drives `currval` and the
    /// is_called/start distinction).
    is_called: AtomicBool,
    /// The exact value most recently RETURNED by `nextval` in THIS process
    /// session, or `i64::MIN` (sentinel) if none has been served yet this
    /// session. Unlike `next - increment` this is exact even right after a
    /// refill, and unlike the durable high-water (`last_reserved`, the block
    /// END) it is the value actually handed out — so `pg_sequences.last_value`
    /// can report it faithfully (PostgreSQL reports the last value obtained, not
    /// the reserved block end). It is NOT durable: after a reopen with no
    /// nextval this session it stays at the sentinel and introspection falls
    /// back to the conservative durable high-water.
    last_served: AtomicI64,
    /// Serializes ONLY the durable refill, never the lock-free serve.
    refill: Mutex<()>,
    /// True when this runtime has no durable backing (memory-only / no
    /// persistence handle): refill extends the window in-memory and never
    /// fsyncs.
    volatile: bool,
    /// RAM-only refusal marker for an unresolved DDL outcome. Kept in the
    /// existing namespace map, so healthy calls need no new lock/atomic/key.
    unavailable: Option<String>,
}

// ============================================================
// PER-DATABASE SEQUENCE NAMESPACES (sprinter d15933f528b0 / 064a59d8fb7c)
// ============================================================

/// Identity of the database that owns a sequence namespace:
/// [`StorageEngine::instance_id`], minted once per engine construction and
/// NEVER reused.
///
/// This was originally the address of the `StorageEngine` allocation, which was
/// defensible — [`namespaces`] holds a `Weak` for every id it records, and a
/// live `Weak` keeps the allocation alive, so a recorded address could not be
/// handed to a second engine. But that is a property you have to re-derive
/// every time you read the code, and it stops holding the moment anything
/// stores an id without retaining the matching `Weak`. A never-reused counter
/// is correct by construction instead, and it is the identifier the rest of the
/// engine now uses for exactly this purpose (see `StorageEngine::instance_id`,
/// added under the same sweep for the MCP result cache and the code-graph AST
/// index registry). One primitive, one rule, no ABA argument to maintain.
type EngineId = u64;

const MUTATION_OWNER_STRIPES: usize = 64;

/// One database's sequence world: the handle to the engine that owns it, and
/// that database's OWN `name -> Arc<SeqRuntime>` map.
struct SeqNamespace {
    /// Upgradeable handle to the owning engine. `None` ONLY for the engine-less
    /// namespace ([`volatile_namespace`]), which serves pure in-memory
    /// evaluation in a process with no database at all.
    handle: Option<Weak<StorageEngine>>,
    /// `name -> Arc<SeqRuntime>` for THIS database. Locked only briefly to
    /// fetch (or lazily build) the `Arc`; all hot work runs on the `Arc`'s
    /// atomics, so distinct sequences never contend. An inner `HashMap` under
    /// one `parking_lot::Mutex` is used rather than a new `DashMap` dependency.
    store: Mutex<HashMap<String, Arc<SeqRuntime>>>,
    mutation_owners: [Mutex<()>; MUTATION_OWNER_STRIPES],
}

impl SeqNamespace {
    fn new(engine: &Arc<StorageEngine>) -> Self {
        SeqNamespace {
            handle: Some(Arc::downgrade(engine)),
            store: Mutex::new(HashMap::new()),
            mutation_owners: std::array::from_fn(|_| Mutex::new(())),
        }
    }

    // Only cold definition/load/reservation paths use these fixed stripes.
    // Cached nextval performs no owner lookup or additional atomic operation.
    fn mutation_owner_stripe(name: &str) -> usize {
        let hash = name.bytes().fold(0xcbf29ce484222325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3)
        });
        (hash as usize) % MUTATION_OWNER_STRIPES
    }

    #[allow(clippy::indexing_slicing)] // Modulo the fixed nonzero array length.
    fn mutation_owner(&self, name: &str) -> &Mutex<()> {
        &self.mutation_owners[Self::mutation_owner_stripe(name)]
    }

    fn runtime_is_current(&self, name: &str, runtime: &Arc<SeqRuntime>) -> Result<bool> {
        let entries = self.store.lock();
        match entries.get(name) {
            Some(current) => {
                current.check_available()?;
                Ok(Arc::ptr_eq(current, runtime))
            }
            None => Ok(false),
        }
    }

    /// The owning engine, or `None` when this namespace is engine-less. That
    /// `None` is exactly the "run volatile" signal every caller below reads.
    fn engine(&self) -> Option<Arc<StorageEngine>> {
        self.handle.as_ref().and_then(|w| w.upgrade())
    }

    /// Cheaper than [`Self::engine`] for the registry scan: no refcount traffic.
    fn is_live(&self) -> bool {
        self.handle.as_ref().is_some_and(|w| w.strong_count() > 0)
    }
}

/// Every database that has installed a persistence handle in this process,
/// OLDEST FIRST. A `Vec`, not a map: it holds exactly one entry in every
/// production configuration, it is scanned newest-first, and that ordering IS
/// the documented fallback policy (see [`namespace_for_id`]).
static NAMESPACES: OnceLock<Mutex<Vec<(EngineId, Arc<SeqNamespace>)>>> = OnceLock::new();

/// The engine-less namespace. Reached only when NO database is registered in
/// this process, which is the single route to the `volatile` runtime branch.
static VOLATILE_NS: OnceLock<Arc<SeqNamespace>> = OnceLock::new();

thread_local! {
    /// The sequence namespace of the database whose statement is running on
    /// THIS thread, installed for the statement's duration by [`EngineScope`].
    ///
    /// `nextval`/`currval`/`setval` are evaluated deep inside `sql::evaluator`,
    /// which is storage-less AND session-less by design (71 `Evaluator`
    /// construction sites, several of them — `sql::functions`,
    /// `tenant::expression` — with no engine anywhere in reach), so the only
    /// thing that can tell it WHICH database it is serving is a per-statement
    /// thread-local: the same mechanism `current_user`, the `search_path`
    /// override and the advisory-lock owner already use. That the `nextval`
    /// evaluator arm ALREADY writes `lastval()`/`currval()` into the
    /// thread-local `SESSION_SCOPED_STATE` is the standing proof that this
    /// evaluation happens on the statement's own thread.
    /// The [`EngineId`] is carried alongside the namespace purely so
    /// [`EngineScope::enter`] can recognise "already this database" with an
    /// integer compare: every statement installs the scope TWICE (the embedded
    /// funnel, then `Executor::execute` nested inside it), and the second one
    /// must not pay a registry lock. `0` is the engine-less namespace — never a
    /// real engine address.
    static CURRENT_ENGINE_ID: Cell<Option<EngineId>> = const { Cell::new(None) };
    static LAST_ENGINE_NS: RefCell<Option<(EngineId, Arc<SeqNamespace>)>> = const { RefCell::new(None) };
}

fn namespaces() -> &'static Mutex<Vec<(EngineId, Arc<SeqNamespace>)>> {
    NAMESPACES.get_or_init(|| Mutex::new(Vec::new()))
}

fn volatile_namespace() -> Arc<SeqNamespace> {
    Arc::clone(VOLATILE_NS.get_or_init(|| {
        Arc::new(SeqNamespace {
            handle: None,
            store: Mutex::new(HashMap::new()),
            mutation_owners: std::array::from_fn(|_| Mutex::new(())),
        })
    }))
}

/// Resolve the namespace for an engine address.
///
/// `Some(addr)` — from [`EngineScope`], or from a caller holding the engine
/// outright — selects exactly that database's namespace. The fallback, NEWEST
/// LIVE registered database, is what direct-API callers with no executor around
/// them get: `install_persistence(&engine)` immediately followed by
/// `try_nextval(name)` is the "last open wins" contract the durability suites
/// are written against, and it is what the pre-namespace code did for everyone.
/// From SQL it is reachable only if a statement somehow ran without an
/// [`EngineScope`]; with two live databases that is the one residual ambiguity
/// this item could not remove without an engine handle inside `Evaluator`.
fn namespace_for_id(id: Option<EngineId>) -> Arc<SeqNamespace> {
    let guard = namespaces().lock();
    if let Some(id) = id {
        if let Some((_, ns)) = guard.iter().rev().find(|(k, ns)| *k == id && ns.is_live()) {
            return Arc::clone(ns);
        }
    }
    if let Some((_, ns)) = guard.iter().rev().find(|(_, ns)| ns.is_live()) {
        return Arc::clone(ns);
    }
    drop(guard);
    volatile_namespace()
}

/// The namespace every entry point below works against: the one [`EngineScope`]
/// installed for this statement, else the registry fallback. Reading the
/// thread-local costs a `Cell` load and a thread-local [`LAST_ENGINE_NS`] hit
/// and does NOT take the registry lock or modify shared atomic refcounts unless
/// sequence operations actually execute.
fn namespace() -> Arc<SeqNamespace> {
    match CURRENT_ENGINE_ID.with(Cell::get) {
        None => namespace_for_id(None),
        Some(0) => volatile_namespace(),
        Some(id) => {
            if let Some(hit) = LAST_ENGINE_NS.with(|c| match c.borrow().as_ref() {
                Some((k, ns)) if *k == id && ns.is_live() => Some(Arc::clone(ns)),
                _ => None,
            }) {
                return hit;
            }
            let ns = namespace_for_id(Some(id));
            if ns.is_live() {
                LAST_ENGINE_NS.with(|c| *c.borrow_mut() = Some((id, Arc::clone(&ns))));
            }
            ns
        }
    }
}

/// The database whose statement runs on this thread, when an [`EngineScope`]
/// is installed — and only then: unlike [`namespace`] there is no "newest live
/// database" fallback, because a caller asking WHICH database it serves must
/// not be handed another one. Spec P1.3: what `pg_current_wal_lsn()` and the
/// other standby probes in the storage-less evaluator read their physical
/// sequence from.
pub(crate) fn current_engine() -> Option<Arc<StorageEngine>> {
    let id = CURRENT_ENGINE_ID.with(Cell::get).filter(|&id| id != 0)?;
    if let Some(eng) = LAST_ENGINE_NS.with(|c| match c.borrow().as_ref() {
        Some((k, ns)) if *k == id => ns.engine(),
        _ => None,
    }) {
        return Some(eng);
    }
    let guard = namespaces().lock();
    guard
        .iter()
        .rev()
        .find(|(k, _)| *k == id)
        .and_then(|(_, ns)| ns.engine())
}

/// The actual storage engine identity bound by EngineScope, independently of
/// the legacy sequence namespace fallback for an unregistered raw engine.
/// The engine-less test namespace (ID zero) carries no SQL storage owner.
pub(crate) fn current_engine_id() -> Option<u64> {
    CURRENT_ENGINE_ID.with(|scope| scope.get().filter(|&id| id != 0))
}

/// The namespace owned by `engine`, for callers that hold the engine outright
/// (the CREATE/ALTER/DROP SEQUENCE executor arms, [`warm_load`]) and therefore
/// need not depend on an [`EngineScope`] being installed at all.
fn namespace_of(engine: &StorageEngine) -> Arc<SeqNamespace> {
    let id = engine.instance_id();
    if let Some(hit) = LAST_ENGINE_NS.with(|c| match c.borrow().as_ref() {
        Some((k, ns)) if *k == id && ns.is_live() => Some(Arc::clone(ns)),
        _ => None,
    }) {
        return hit;
    }
    let guard = namespaces().lock();
    if let Some((_, ns)) = guard.iter().rev().find(|(k, ns)| *k == id && ns.is_live()) {
        let cloned = Arc::clone(ns);
        drop(guard);
        LAST_ENGINE_NS.with(|c| *c.borrow_mut() = Some((id, Arc::clone(&cloned))));
        return cloned;
    }
    if let Some((_, ns)) = guard.iter().rev().find(|(_, ns)| ns.is_live()) {
        return Arc::clone(ns);
    }
    drop(guard);
    volatile_namespace()
}

/// Publishes "the statement on this thread is running against THIS database"
/// for the guard's lifetime, restoring the previous value on `Drop` — including
/// on an unwinding panic, and including the nested case, where a SQL UDF or
/// trigger body re-enters `Executor::execute` on the same thread, possibly
/// against a DIFFERENT database (`udf_bridge::resolve` can hand back another
/// open database's bridge). Hence save-and-restore rather than
/// install-if-absent: the inner database must win for its own duration, and
/// only for that.
///
/// The `PhantomData<*const ()>` makes "never held across an `.await`" structural
/// rather than a comment, exactly as `SessionScopedStateGuard` in `crate::lib`
/// does: the guard is not `Send`, so no `async fn` can carry one across a yield
/// point and leave one database's namespace published on a worker thread it has
/// since migrated off.
pub struct EngineScope(Option<EngineId>, PhantomData<*const ()>);

impl EngineScope {
    /// Enter `engine`'s sequence namespace for the duration of the returned
    /// guard using a thread-local `EngineId` so non-sequence statements never
    /// touch shared `Arc` refcounts.
    pub fn enter(engine: &StorageEngine) -> Self {
        let prev = CURRENT_ENGINE_ID.with(|c| c.replace(Some(engine.instance_id())));
        EngineScope(prev, PhantomData)
    }

    /// Enter the engine-less (volatile) namespace. Test-only: it is what makes
    /// this module's own unit tests deterministic in a lib-test binary where
    /// OTHER tests have live `EmbeddedDatabase`s registered — without it they
    /// would resolve the newest such database and try to persist into it.
    #[cfg(test)]
    fn volatile() -> Self {
        EngineScope(CURRENT_ENGINE_ID.with(|c| c.replace(Some(0))), PhantomData)
    }
}

impl Drop for EngineScope {
    fn drop(&mut self) {
        CURRENT_ENGINE_ID.with(|c| c.set(self.0));
    }
}

/// Register `engine`'s sequence namespace. Called once per `EmbeddedDatabase`
/// open, right after `rebuild_all_indexes`. Takes `&Arc` and downgrades, so
/// the caller's subsequent move of the `Arc` into `Self` is unaffected, and
/// the `Weak` never keeps the engine alive.
///
/// sprinter d15933f528b0: this used to be `*PERSIST.lock() = Some(weak)` — an
/// UNCONDITIONAL overwrite, so the most recently constructed database won a
/// single process-wide slot and every older database's `nextval`/`setval`
/// resolved to it. It now APPENDS, and re-installing an engine that is already
/// registered is a no-op, so a second database can never displace the first.
pub fn install_persistence(engine: &Arc<StorageEngine>) {
    let id = engine.instance_id();
    let mut guard = namespaces().lock();
    // Drop namespaces whose database is gone, so a long-lived process does not
    // accumulate one entry per database it has ever opened. With an id that is
    // never reused (see [`EngineId`]) this prune is pure housekeeping — it is
    // not load-bearing for correctness the way it had to be when the key was an
    // allocation address that could be recycled.
    guard.retain(|(_, ns)| ns.is_live());
    if guard.iter().any(|(k, _)| *k == id) {
        return;
    }
    guard.push((id, Arc::new(SeqNamespace::new(engine))));
}

/// The storage engine backing the sequences of the database whose statement is
/// running on this thread. `None` means pure in-memory evaluation with no
/// database in the process — callers fall back to volatile mode.
pub fn persist_handle() -> Option<Arc<StorageEngine>> {
    namespace().engine()
}

/// Evict a sequence's cached runtime so the next `nextval` rebuilds it from
/// the (freshly written) durable definition + state. Called by the executor
/// after CREATE / ALTER (incl. RESTART) / DROP, which is what makes RESTART
/// discard any in-flight cached block.
pub fn invalidate_cache(name: &str) {
    namespace().store.lock().remove(name);
}

/// [`invalidate_cache`] for a caller that holds the owning engine, so the
/// eviction lands on that database's namespace whether or not an
/// [`EngineScope`] is installed. The DDL executor arms use this: they have
/// `storage` in hand at the point they evict.
pub fn invalidate_cache_on(engine: &StorageEngine, name: &str) {
    namespace_of(engine).store.lock().remove(name);
}

/// Remove `name` from `engine`'s runtime cache AND exhaust the evicted runtime's
/// block (`next` parked past `block_end`) with a monotonic CAS loop so any
/// concurrent lock-free fast-path `nextval` already holding that `Arc` is forced
/// into the refill path, observes `!runtime_is_current`, and reloads the newly
/// persisted durable state.
pub(crate) fn exhaust_and_invalidate_cache_on(engine: &StorageEngine, name: &str) {
    let evicted = namespace_of(engine).store.lock().remove(name);
    let Some(rt) = evicted else {
        return;
    };
    if rt.increment == 0 {
        return;
    }
    // Safe because the caller holds `mutation_owner` and `rt` has already been
    // removed from `ns.store`, so no thread can ever refill `rt` (`runtime_is_current`
    // returns `false` before `block_end` is read). Flipping `block_end` to the empty
    // sentinel closes `end == i64::MAX` / `i64::MIN` so even an in-flight lock-free
    // fast-path thread holding `Arc<SeqRuntime>` observes `!in_block` and reloads.
    let (empty_end, parked) = if rt.increment > 0 {
        (i64::MIN, i64::MAX)
    } else {
        (i64::MAX, i64::MIN)
    };
    rt.block_end.store(empty_end, Ordering::Release);
    loop {
        let cur = rt.next.load(Ordering::Acquire);
        if cur == parked {
            break;
        }
        if rt
            .next
            .compare_exchange(cur, parked, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            break;
        }
    }
}

/// Advance the live cached runtime's `next` pointer monotonically past
/// `merged_extreme` without ever touching or lowering durable `last_reserved`.
/// Caller holds the sequence's `mutation_owner` stripe so no refill can race.
pub(crate) fn advance_live_runtime_past_on(engine: &StorageEngine, name: &str, merged_extreme: i64) {
    let rt = {
        let ns = namespace_of(engine);
        let guard = ns.store.lock();
        guard.get(name).cloned()
    };
    let Some(rt) = rt else {
        return;
    };
    if rt.increment == 0 {
        return;
    }
    let step = rt.increment as i128;
    loop {
        let cur = rt.next.load(Ordering::Acquire);
        let end = rt.block_end.load(Ordering::Acquire);
        if !rt.in_block(cur, end) {
            break;
        }
        if step > 0 {
            if cur > merged_extreme {
                break;
            }
            let diff = merged_extreme as i128 - cur as i128;
            let k = diff / step + 1;
            let target_i128 = cur as i128 + k * step;
            let target = if target_i128 > end as i128 {
                if end == i64::MAX {
                    exhaust_and_invalidate_cache_on(engine, name);
                    return;
                }
                end + 1
            } else {
                target_i128 as i64
            };
            if rt
                .next
                .compare_exchange(cur, target, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                let served = (target_i128 - step).clamp(i64::MIN as i128, i64::MAX as i128) as i64;
                rt.last_served.fetch_max(served, Ordering::Relaxed);
                break;
            }
        } else {
            if cur < merged_extreme {
                break;
            }
            let abs_step = -step;
            let diff = cur as i128 - merged_extreme as i128;
            let k = diff / abs_step + 1;
            let target_i128 = cur as i128 - k * abs_step;
            let target = if target_i128 < end as i128 {
                if end == i64::MIN {
                    exhaust_and_invalidate_cache_on(engine, name);
                    return;
                }
                end - 1
            } else {
                target_i128 as i64
            };
            if rt
                .next
                .compare_exchange(cur, target, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                let served = (target_i128 + abs_step).clamp(i64::MIN as i128, i64::MAX as i128) as i64;
                let mut prev = rt.last_served.load(Ordering::Relaxed);
                while prev == i64::MIN || served < prev {
                    match rt
                        .last_served
                        .compare_exchange_weak(prev, served, Ordering::Relaxed, Ordering::Relaxed)
                    {
                        Ok(_) => break,
                        Err(actual) => prev = actual,
                    }
                }
                break;
            }
        }
    }
}

/// [`with_sequence_ddl_owner`] for a set of sequence names: acquires every
/// distinct `mutation_owner` stripe in ascending index order so concurrent
/// `nextval`/`setval` refills cannot race between a persisted-state read and
/// its atomic commit + cache invalidation (and two names sharing a stripe never
/// self-deadlock).
///
/// Passes a `release` closure so the caller can drop all held stripe guards
/// immediately after cache invalidation inside `commit_with_timestamp_settled`'s
/// `settle` callback — before waiting on a synchronous standby.
#[allow(clippy::indexing_slicing)] // Stripes are modulo MUTATION_OWNER_STRIPES.
pub(crate) fn with_sequence_mutation_owners<T>(
    engine: &StorageEngine,
    names: &std::collections::BTreeSet<String>,
    change: impl FnOnce(&mut dyn FnMut()) -> Result<T>,
) -> Result<T> {
    if names.is_empty() {
        let mut noop = || {};
        return change(&mut noop);
    }
    let ns = namespace_of(engine);
    let stripes: std::collections::BTreeSet<usize> = names
        .iter()
        .map(|name| SeqNamespace::mutation_owner_stripe(name))
        .collect();
    let mut guards = Vec::with_capacity(stripes.len());
    for stripe in stripes {
        guards.push(ns.mutation_owners[stripe].lock());
    }
    let mut release = || {
        guards.clear();
    };
    let outcome = change(&mut release);
    release();
    outcome
}

/// Keep the managed definition's owner through planning, its native group
/// and cache callbacks. Return the DdlWrite token and wait for replication
/// only AFTER this closure's guard has released.
pub(crate) fn with_sequence_ddl_owner<T>(
    engine: &StorageEngine,
    name: &str,
    change: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let ns = namespace_of(engine);
    let _owner = ns.mutation_owner(name).lock();
    change()
}

/// Retire only this database/name after an unreadable DDL witness. The
/// placeholder never serves/reserves values and writes no durable repair.
pub(crate) fn quarantine_cache_on(engine: &StorageEngine, name: &str, reason: &str) -> Error {
    let message =
        format!("sequence '{name}' is unavailable after an unresolved DDL outcome: {reason}; reopen to reconcile");
    let mut marker = SeqRuntime::from_persisted(&PersistedSequence::default_named(name), None, true);
    marker.unavailable = Some(message.clone());
    namespace_of(engine)
        .store
        .lock()
        .insert(name.to_string(), Arc::new(marker));
    Error::storage(message)
}

#[cfg(feature = "internal-tests")]
thread_local! {
    static NEXT_AFTER_COLD_RUNTIME_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

/// Pause the real cold factory after its definition/state reads, before map
/// publication. The hook is installed on the thread doing that cold load.
#[cfg(feature = "internal-tests")]
#[doc(hidden)]
pub fn debug_next_after_cold_runtime_read(hook: impl FnOnce() + 'static) {
    NEXT_AFTER_COLD_RUNTIME_READ.with(|next| *next.borrow_mut() = Some(Box::new(hook)));
}

/// Exercise the same factory used by nextval, without reserving/serving a
/// number. This isolates cache resurrection from an in-flight value's refill.
#[cfg(feature = "internal-tests")]
#[doc(hidden)]
pub fn debug_load_runtime_on(engine: &StorageEngine, name: &str) -> Result<()> {
    runtime_for(&namespace_of(engine), name).map(|_| ())
}

#[cfg(feature = "internal-tests")]
fn run_after_cold_runtime_read() {
    if let Some(hook) = NEXT_AFTER_COLD_RUNTIME_READ.with(|next| next.borrow_mut().take()) {
        hook();
    }
}

#[cfg(feature = "internal-tests")]
thread_local! {
    static NEXT_BEFORE_REFILL_OWNER: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static NEXT_BEFORE_SETVAL_OWNER: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static NEXT_BEFORE_DDL_OWNER: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

/// Pause after the old runtime was captured and its cached window exhausted,
/// before acquiring the mutation owner/refill lock.
#[cfg(feature = "internal-tests")]
#[doc(hidden)]
pub fn debug_next_before_refill_owner(hook: impl FnOnce() + 'static) {
    NEXT_BEFORE_REFILL_OWNER.with(|next| *next.borrow_mut() = Some(Box::new(hook)));
}

/// Pause after setval captures its runtime, before owner/bounds validation.
#[cfg(feature = "internal-tests")]
#[doc(hidden)]
pub fn debug_next_before_setval_owner(hook: impl FnOnce() + 'static) {
    NEXT_BEFORE_SETVAL_OWNER.with(|next| *next.borrow_mut() = Some(Box::new(hook)));
}

/// Observe a managed definition writer before its mutation owner/read cut.
#[cfg(feature = "internal-tests")]
#[doc(hidden)]
pub fn debug_next_before_ddl_owner(hook: impl FnOnce() + 'static) {
    NEXT_BEFORE_DDL_OWNER.with(|next| *next.borrow_mut() = Some(Box::new(hook)));
}

#[cfg(feature = "internal-tests")]
fn run_before_refill_owner() {
    if let Some(hook) = NEXT_BEFORE_REFILL_OWNER.with(|next| next.borrow_mut().take()) {
        hook();
    }
}
#[cfg(feature = "internal-tests")]
fn run_before_setval_owner() {
    if let Some(hook) = NEXT_BEFORE_SETVAL_OWNER.with(|next| next.borrow_mut().take()) {
        hook();
    }
}
#[cfg(feature = "internal-tests")]
pub(crate) fn run_before_ddl_owner() {
    if let Some(hook) = NEXT_BEFORE_DDL_OWNER.with(|next| next.borrow_mut().take()) {
        hook();
    }
}

/// Eagerly load every persisted sequence into `engine`'s runtime map. Optional —
/// `nextval` lazy-loads on demand, so this is NOT required for correctness and
/// is NOT wired into the startup hot path. Provided for callers (tests /
/// future warm-start) that want the map prepopulated.
pub fn warm_load(engine: &StorageEngine) -> Result<()> {
    let defs = engine.catalog().list_sequences()?;
    let ns = namespace_of(engine);
    for listed in defs {
        let _owner = ns.mutation_owner(&listed.name).lock();
        crate::serial_columns::settle_position(engine, &listed.name)?;
        let mut guard = ns.store.lock();
        if let Some(current) = guard.get(&listed.name) {
            current.check_available()?;
        }
        let Some(def) = engine.catalog().get_sequence(&listed.name)? else {
            continue;
        };
        let st = engine.catalog().get_sequence_state(&def.name)?;
        let rt = SeqRuntime::from_persisted(&def, st, false);
        guard.insert(def.name.clone(), Arc::new(rt));
    }
    Ok(())
}

impl SeqRuntime {
    fn check_available(&self) -> Result<()> {
        match &self.unavailable {
            Some(reason) => Err(Error::storage(reason.clone())),
            None => Ok(()),
        }
    }

    /// Seed state for a sequence that has a definition but no persisted state
    /// yet (just created): nothing served, resume point == start.
    fn seed_state(def: &PersistedSequence) -> PersistedSeqState {
        PersistedSeqState {
            last_reserved: def.start_value,
            is_called: false,
        }
    }

    /// Build a runtime from a durable definition + (optional) durable state.
    ///
    /// Restart-init choice: `block_end = last_reserved` forces the FIRST
    /// post-restart `nextval` into the refill path, which reserves a FRESH
    /// durable block strictly past `last_reserved`. This is the simplest
    /// correct resume (gaps allowed) and upholds the no-duplicate invariant.
    fn from_persisted(def: &PersistedSequence, state: Option<PersistedSeqState>, volatile: bool) -> Self {
        let st = state.unwrap_or_else(|| Self::seed_state(def));
        let increment = def.increment_by;

        // The runtime is ALWAYS built with an EMPTY initial window, so the very
        // first `nextval` (for either is_called state) is forced into the
        // durable refill path — which fsyncs the block high-water BEFORE serving
        // any value. This is what upholds the NO-DUPLICATE invariant even for
        // the FIRST value of a freshly-created (or RESTARTed) sequence with any
        // cache size: without it, a CACHE=1 seed window `[start ..= start]`
        // would let the fast path serve `start` with no fsync, and a reopen
        // would serve `start` again (a duplicate).
        //
        // We park `next`/`block_end` so that `in_block(next, block_end)` is
        // false:
        //   * is_called: `block_end = last_reserved`, `next` parked just OUTSIDE
        //     (past the high-water) — the refill reserves a fresh block strictly
        //     past `last_reserved`, so we resume without ever re-serving a
        //     reserved value.
        //   * not called: `block_end` parked just BEFORE the not-called target
        //     (`last_reserved`), so the window is empty; the refill's
        //     `!base_called` branch serves `last_reserved` itself (== `start`
        //     for a fresh CREATE; == `n` for RESTART WITH n / setval(., false))
        //     after fsyncing it durable.
        let (next, block_end) = if st.is_called {
            let parked = if increment > 0 {
                st.last_reserved.saturating_add(1)
            } else {
                st.last_reserved.saturating_sub(1)
            };
            (parked, st.last_reserved)
        } else {
            // Empty window: block_end one step "behind" the target so the target
            // is out-of-block and the first call refills.
            let empty_end = if increment > 0 {
                st.last_reserved.saturating_sub(1)
            } else {
                st.last_reserved.saturating_add(1)
            };
            (st.last_reserved, empty_end)
        };

        SeqRuntime {
            increment,
            min_value: def.min_value,
            max_value: def.max_value,
            cache: def.cache.max(1),
            cycle: def.cycle,
            start: def.start_value,
            // For the not-called case the refill serves the durable not-called
            // target, which we stash here so RESTART WITH n / setval(., false)
            // (where the target differs from `start`) serve `n`, not `start`.
            not_called_target: st.last_reserved,
            next: AtomicI64::new(next),
            block_end: AtomicI64::new(block_end),
            is_called: AtomicBool::new(st.is_called),
            // No value served in THIS session yet (even if durably is_called):
            // the sentinel makes `peek_last_served` decline so introspection
            // falls back to the durable high-water until this process serves one.
            last_served: AtomicI64::new(i64::MIN),
            refill: Mutex::new(()),
            volatile,
            unavailable: None,
        }
    }

    /// Is `cur` still inside the currently reserved durable window?
    #[inline]
    fn in_block(&self, cur: i64, end: i64) -> bool {
        if self.increment > 0 {
            cur <= end
        } else {
            cur >= end
        }
    }
}

/// One arithmetic step with full bound + overflow handling.
///
/// Ascending (`incr > 0`): `cur + incr`; on `checked_add` overflow or
/// `n > max` -> if `cycle` returns `min`, else `Err` with the PG message.
/// Descending mirrors (`n < min` -> cycle to `max` or `Err`).
pub(crate) fn checked_step(name: &str, cur: i64, incr: i64, min: i64, max: i64, cycle: bool) -> Result<i64> {
    match cur.checked_add(incr) {
        Some(n) if incr > 0 && n <= max => Ok(n),
        Some(n) if incr < 0 && n >= min => Ok(n),
        // incr == 0 is impossible for a valid sequence, but treat as no-move
        // rather than panicking.
        Some(n) if incr == 0 => Ok(n),
        _ => {
            if cycle {
                Ok(if incr > 0 { min } else { max })
            } else if incr > 0 {
                Err(Error::query_execution(format!(
                    "nextval: reached maximum value of sequence \"{}\" ({})",
                    name, max
                )))
            } else {
                Err(Error::query_execution(format!(
                    "nextval: reached minimum value of sequence \"{}\" ({})",
                    name, min
                )))
            }
        }
    }
}

/// Inclusive last value reservable for a block starting at `first`, covering
/// up to `cache` values, clamped into `[min, max]` via an `i128` intermediate
/// so CACHE can never push the durable high-water (or any served value) past
/// the bound.
fn clamp_block_end(first: i64, incr: i64, cache: i64, min: i64, max: i64) -> i64 {
    let span = (incr as i128) * ((cache.max(1) - 1) as i128);
    let raw = first as i128 + span;
    let clamped = raw.clamp(min as i128, max as i128);
    clamped as i64
}

/// Fetch (or lazily build) the runtime `Arc` for `name` IN `ns`.
///
/// Lazy-load order:
/// 1. present in this database's map -> clone the `Arc`.
/// 2. this database's engine + persisted def -> build from def + durable state.
/// 3. missing def (or unregistered name in an engine-less namespace) ->
///    strict PG 18 error `relation "{name}" does not exist` (SQLSTATE `42P01`).
/// Resolve an exact-or-schema-qualified sequence name to its canonical key in `ns`.
///
/// Sequences created via `CREATE SEQUENCE s.foo` strip non-`information_schema`
/// prefixes (`normalize_nontable_name`), so `nextval('u1.alerts_id_seq')` must
/// locate `"alerts_id_seq"` rather than auto-vivifying a separate `"u1.alerts_id_seq"`.
fn resolve_sequence_key<'a>(ns: &SeqNamespace, name: &'a str) -> std::borrow::Cow<'a, str> {
    if !name.contains('.') {
        return std::borrow::Cow::Borrowed(name);
    }
    if ns.store.lock().contains_key(name) {
        return std::borrow::Cow::Borrowed(name);
    }
    if let Some(engine) = ns.engine() {
        if matches!(engine.catalog().sequence_exists(name), Ok(true)) {
            return std::borrow::Cow::Borrowed(name);
        }
    }
    let normalized = crate::sql::Planner::normalize_dotted_name(name);
    if let Some((schema, bare)) = normalized.split_once('.') {
        if schema != "information_schema" {
            return std::borrow::Cow::Owned(bare.to_string());
        }
    }
    std::borrow::Cow::Owned(normalized)
}

fn runtime_for(ns: &SeqNamespace, name: &str) -> Result<Arc<SeqRuntime>> {
    {
        let guard = ns.store.lock();
        if let Some(rt) = guard.get(name) {
            rt.check_available()?;
            return Ok(Arc::clone(rt));
        }
    }
    // A cache miss releases the map before waiting for a mutation owner.
    let _owner = ns.mutation_owner(name).lock();
    // The sequence of a column of an earlier version finds its place when it is first
    // used: not under the lock of the map, which every sequence shares.
    if let Some(engine) = ns.engine() {
        crate::serial_columns::settle_position(&engine, name)?;
    }
    let mut guard = ns.store.lock();
    if let Some(rt) = guard.get(name) {
        rt.check_available()?;
        return Ok(Arc::clone(rt));
    }

    // The cold definition/state read and map publication share one owner.
    // Otherwise DDL can evict between those steps and a late decoder can
    // resurrect the pre-DDL runtime. A known runtime retains its original
    // brief map lookup above; no new lock/atomic is added to cached nextval.
    // The missing-name path already serialized its raw catalog seed under
    // this same lock. save_sequence/save_sequence_state are raw setters, not
    // staged CREATE callbacks, so they never re-enter this namespace.
    let rt = match ns.engine() {
        Some(engine) => match engine.catalog().get_sequence(name)? {
            Some(def) => {
                let st = engine.catalog().get_sequence_state(name)?;
                #[cfg(feature = "internal-tests")]
                run_after_cold_runtime_read();
                Arc::new(SeqRuntime::from_persisted(&def, st, false))
            }
            None => {
                // Strict PostgreSQL 18 semantics (sprinter 0a67a0637345):
                // never auto-vivify an unknown sequence on nextval/setval.
                return Err(Error::query_execution(format!("relation \"{name}\" does not exist")));
            }
        },
        None => {
            // Registered volatile sequences live in `ns.store` and return early
            // above; an unregistered name does not exist.
            return Err(Error::query_execution(format!("relation \"{name}\" does not exist")));
        }
    };

    let entry = guard.entry(name.to_string()).or_insert_with(|| Arc::clone(&rt));
    entry.check_available()?;
    Ok(Arc::clone(entry))
}

/// Persist + fsync the high-water mark for `name`, upholding the no-duplicate
/// invariant. Volatile runtimes (memory-only / no handle) skip persistence.
fn persist_high_water(ns: &SeqNamespace, rt: &SeqRuntime, name: &str, last_reserved: i64) -> Result<()> {
    if rt.volatile {
        return Ok(());
    }
    // sprinter d15933f528b0: `ns` is THIS database's namespace, so the
    // high-water can no longer be fsynced into another database's store — nor
    // can a healthy database fail here because some OTHER database (the one
    // that happened to win the old single global slot) has since been dropped.
    let engine = ns
        .engine()
        .ok_or_else(|| Error::query_execution("nextval requires storage context"))?;
    engine.flush_sequence_state(
        name,
        PersistedSeqState {
            last_reserved,
            is_called: true,
        },
    )
}

// ============================================================
// Richer, fallible entry points (used by the executor / later evaluator
// wiring). The legacy free functions below delegate to these.
// ============================================================

/// `nextval(name)` honouring min/max/increment/cycle/overflow and durable
/// cached-block reservation. Returns `Err` on NO-CYCLE overflow / out-of-range
/// (with the PostgreSQL message) and consumes/advances no value in that case.
pub fn try_nextval(name: &str) -> Result<i64> {
    let ns = namespace();
    try_nextval_in(&ns, name)
}

/// [`try_nextval`] against an explicit namespace. Split out so the refill
/// retry below re-enters the SAME database rather than re-resolving the
/// thread-local (which a nested guard could have moved out from under it).
fn try_nextval_in(ns: &SeqNamespace, name: &str) -> Result<i64> {
    let resolved = resolve_sequence_key(ns, name);
    let name = resolved.as_ref();
    // Spec R5.6 (decision 2(f)): a value handed out is not handed back, so a statement
    // that took one is refused for a concurrent schema change, never retried.
    crate::storage::layout_epochs::note_side_effect("a sequence value was taken");
    if let Some(value) = next_staged_value(ns, name)? {
        return Ok(value);
    }
    loop {
        let rt = runtime_for(ns, name)?;

        // ---- FAST PATH: lock-free CAS within the reserved durable window ----
        //
        // Every `cur` in `[next ..= block_end]` is guaranteed in-range (the refill
        // clamps `block_end` into `[min, max]`), so serving `cur` is always valid.
        // The ONLY job here is to advance the pointer past `cur`; the bound / cycle
        // / overflow decision belongs solely to the refill path (which re-derives
        // the next value from the durable high-water). So we advance with a plain
        // `checked_add`, and if that would overflow we publish a sentinel that is
        // definitively OUTSIDE the block, which simply forces the next call to
        // refill. We must never let a step-ahead failure abort a call that is
        // returning an already-reserved `cur`.
        loop {
            let cur = rt.next.load(Ordering::Acquire);
            let end = rt.block_end.load(Ordering::Acquire);
            if !rt.in_block(cur, end) {
                break; // window exhausted -> refill
            }
            let stepped = match cur.checked_add(rt.increment) {
                Some(n) => n,
                // Overflow: park the pointer just past the block so the next call
                // refills. `end` itself is in-block, so `end (+/-) 1` is out.
                None => {
                    if rt.increment > 0 {
                        end.saturating_add(1)
                    } else {
                        end.saturating_sub(1)
                    }
                }
            };
            if rt
                .next
                .compare_exchange(cur, stepped, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                rt.is_called.store(true, Ordering::Relaxed);
                // Record the exact value handed out so `pg_sequences.last_value`
                // reports the served value (not the reserved block end). A racing
                // store from another thread serving a higher value is fine — under
                // concurrency last_value is inherently "the most recent server",
                // matching PG's non-transactional sequence semantics.
                rt.last_served.store(cur, Ordering::Relaxed);
                // `cur` is within `[min, max]` (durable, clamped block), invariant holds.
                return Ok(cur);
            }
            // Lost the race; retry.
        }

        // ---- REFILL: serialized per-sequence; ~1/cache of calls ----
        #[cfg(feature = "internal-tests")]
        run_before_refill_owner();
        let _owner = ns.mutation_owner(name).lock();
        let _g = rt.refill.lock();
        if !ns.runtime_is_current(name, &rt)? {
            continue;
        }

        // Re-check: another thread may have refilled while we waited.
        {
            let cur = rt.next.load(Ordering::Acquire);
            let end = rt.block_end.load(Ordering::Acquire);
            if rt.in_block(cur, end) {
                continue;
            }
        }

        // Cross-process safety (D8): re-read the durable high-water INSIDE the
        // lock and take the max with our in-memory view, so two processes over one
        // data dir never reserve overlapping ranges.
        let in_mem_high = rt.block_end.load(Ordering::Acquire);
        let in_mem_called = rt.is_called.load(Ordering::Acquire);
        // Re-read the durable record (if any). `durable` is None when this runtime
        // is volatile OR no durable state record exists yet (a just-created sequence
        // whose seed state was not separately written, or the storage-absent path).
        let durable: Option<PersistedSeqState> = if rt.volatile {
            None
        } else {
            match ns.engine() {
                Some(engine) => engine.catalog().get_sequence_state(name)?,
                None => None,
            }
        };
        let durable_called = durable.map(|d| d.is_called).unwrap_or(false);
        let base_called = durable_called || in_mem_called;

        // First value of the new block.
        //
        // Cross-instance/cross-process note: within ONE process all refills for a
        // sequence serialize through this `rt.refill` mutex (one namespace hands
        // every caller of the same database the SAME `Arc<SeqRuntime>`), so
        // the in-memory `is_called` flag is authoritative and two in-process
        // refillers can NEVER both take the `!base_called` arm — the first sets
        // `is_called=true` while holding the lock, so the second re-reads it as
        // called and steps. The residual unprotected case is two distinct OS
        // processes over one data dir (separate RocksDB handles, no shared CAS);
        // there the durable record is the only rendezvous, so we re-read it here and
        // reconcile via max() in BOTH arms — including the not-called arm, which the
        // previous code skipped (a TOCTOU that let two processes both serve the very
        // first value). True cross-OS-process atomicity for the first value is a
        // documented architectural limitation (see the module + test-file headers).
        let first = if !base_called {
            // Not-yet-called: serve the not-called TARGET itself (this is the FIRST
            // value the sequence ever yields). For a fresh CREATE this is `start`;
            // for RESTART WITH n / setval(., false) it is `n`. Prefer a durable
            // not-called record (authoritative — e.g. a RESTART that persisted a new
            // target), else the runtime's `not_called_target` (set from the durable
            // state at build time). NEVER use `block_end`, which is the empty-window
            // sentinel (target ∓ 1) for a not-yet-called runtime.
            match durable {
                Some(d) if !d.is_called => d.last_reserved,
                _ => rt.not_called_target,
            }
        } else {
            // Already called somewhere: step strictly past the highest value any
            // party (this process's in-mem block, or a durable record written by a
            // peer process / a prior setval) could have reserved.
            let durable_high = durable.map(|d| d.last_reserved).unwrap_or(in_mem_high);
            let high = std::cmp::max(durable_high, in_mem_high);
            checked_step(name, high, rt.increment, rt.min_value, rt.max_value, rt.cycle)?
        };

        // Reserve up to `cache` values, clamped to the bound.
        let last = clamp_block_end(first, rt.increment, rt.cache, rt.min_value, rt.max_value);

        // *** DURABILITY BARRIER — persist+fsync the high-water BEFORE publishing
        //     the window. After this returns, `first` is durably reserved. ***
        persist_high_water(ns, &rt, name, last)?;

        // `first` is consumed by THIS call; the next value to hand out is the plain
        // step past `first`. We must NOT apply bound/cycle logic here (that belongs
        // to the next refill). If `last == first` (e.g. cache == 1) the stepped
        // value lands outside the one-element block and the next call refills —
        // exactly what we want. On overflow, park just past the block.
        let next_after = match first.checked_add(rt.increment) {
            Some(n) => n,
            None => {
                if rt.increment > 0 {
                    last.saturating_add(1)
                } else {
                    last.saturating_sub(1)
                }
            }
        };

        // *** PUBLICATION ORDER IS LOAD-BEARING (no-duplicate under concurrency) ***
        //
        // Store `next` (advanced past `first`) FIRST, then widen `block_end`. The
        // window `[next ..= block_end]` only becomes serveable to a lock-free
        // fast-path thread once `block_end` has been widened — and by then `next`
        // already points at `next_after` (strictly past `first`). So no fast-path
        // thread can ever observe `next == first` together with the widened
        // `block_end` and re-hand-out `first` (which this refilling thread is about
        // to return).
        //
        // The reverse order (widen block_end first) has a fatal window: between the
        // two Release stores, `block_end` is the NEW (wider) end while `next` still
        // holds its OLD value — and that OLD value equals THIS block's `first`
        // (for an exhausted ascending block the last fast-path CAS set next = b+inc
        // == checked_step(b) == first; for a fresh/not-called runtime old next ==
        // the target == first). A concurrent fast-path thread reading OLD `next`
        // (== first) and NEW `block_end` would pass `in_block`, CAS-advance, and
        // return `first` — a duplicate of the value this refiller also returns.
        // Release/Acquire on two independent atomics does NOT couple the two loads,
        // so memory ordering alone cannot save the reverse order; only the store
        // ORDER does.
        //
        // While `next` is published but `block_end` is not yet widened, a fast-path
        // thread sees `next == next_after` (out of the OLD block) and harmlessly
        // takes the refill path, where it blocks on `rt.refill` until we release it
        // and then re-checks the now-widened window. No value is lost or duplicated.
        rt.next.store(next_after, Ordering::Release);
        rt.is_called.store(true, Ordering::Relaxed);
        // Record the served value for faithful `pg_sequences.last_value` (the value
        // handed out, not the block end `last`).
        rt.last_served.store(first, Ordering::Relaxed);
        rt.block_end.store(last, Ordering::Release);
        drop(_g);

        return Ok(first);
    }
}

/// The next value of a sequence the running transaction created or restarted: only
/// this transaction sees it so far, and its state is still the transaction's to
/// write. `None`: any other sequence.
fn next_staged_value(ns: &SeqNamespace, name: &str) -> Result<Option<i64>> {
    if crate::storage::ddl_journal::current_non_empty().is_none() {
        return Ok(None);
    }
    let Some(engine) = ns.engine() else {
        return Ok(None);
    };
    let Some(def) = engine.catalog().get_sequence(name)? else {
        return Ok(None);
    };
    let moved = crate::storage::Catalog::change_staged_sequence_state(name, |state| {
        let next = if state.is_called {
            checked_step(
                name,
                state.last_reserved,
                def.increment_by,
                def.min_value,
                def.max_value,
                def.cycle,
            )?
        } else {
            state.last_reserved
        };
        Ok(PersistedSeqState {
            last_reserved: next,
            is_called: true,
        })
    })?;
    Ok(moved.map(|state| state.last_reserved))
}

/// `setval` of a sequence the running transaction created or restarted (see
/// [`next_staged_value`]). `false`: any other sequence.
fn set_staged_value(ns: &SeqNamespace, name: &str, value: i64, is_called: bool) -> Result<bool> {
    if crate::storage::ddl_journal::current_non_empty().is_none() {
        return Ok(false);
    }
    let Some(engine) = ns.engine() else {
        return Ok(false);
    };
    let Some(def) = engine.catalog().get_sequence(name)? else {
        return Ok(false);
    };
    let moved = crate::storage::Catalog::change_staged_sequence_state(name, |_| {
        check_setval_bounds(name, value, def.min_value, def.max_value)?;
        Ok(PersistedSeqState {
            last_reserved: value,
            is_called,
        })
    })?;
    Ok(moved.is_some())
}

fn check_setval_bounds(name: &str, value: i64, min: i64, max: i64) -> Result<()> {
    if value < min || value > max {
        return Err(Error::query_execution(format!(
            "setval: value {value} is out of bounds for sequence \"{name}\" (min {min}, max {max})"
        )));
    }
    Ok(())
}

/// DATABASE-wide "last value served for `name`", or 0 if never served.
///
/// sprinter 7903b7111cb4: this is NOT what SQL `currval('s')` evaluates to any
/// more — that is session state (see the module docs and
/// `crate::session::scoped::SessionScopedState::currval`). This function survives
/// as the in-process primitive the module's own unit tests use, where no session
/// backend exists.
///
/// Never advances durable state and never creates a sequence: a `currval` on a
/// name with no live runtime returns 0 without touching the catalog. Missing
/// sequences on `nextval` / `setval` error with SQLSTATE `42P01`.
pub fn try_currval(name: &str) -> Result<i64> {
    let ns = namespace();
    let resolved = resolve_sequence_key(&ns, name);
    let name = resolved.as_ref();
    // Peek THIS database's map without building/persisting anything.
    let rt = match ns.store.lock().get(name).cloned() {
        Some(rt) => rt,
        None => return Ok(0),
    };
    rt.check_available()?;
    if !rt.is_called.load(Ordering::Acquire) {
        return Ok(0);
    }
    // Prefer the exact value served THIS session (set on every nextval return):
    // it is correct even right after a refill and at the overflow-sentinel edge,
    // where `next - increment` would be off. Only when nothing has been served
    // this session (durably is_called but no nextval since reopen) do we fall
    // back to `next - increment`, the best in-memory estimate.
    let v = rt.last_served.load(Ordering::Relaxed);
    if v != i64::MIN {
        return Ok(v);
    }
    let next = rt.next.load(Ordering::Acquire);
    let last = next.checked_sub(rt.increment).unwrap_or(next);
    Ok(last)
}

/// The exact value most recently RETURNED by `nextval` for `name` in THIS
/// process session, if any. Returns `None` when no runtime is cached for the
/// name OR no value has been served this session (e.g. right after a reopen
/// before the first `nextval`). NEVER auto-vivifies and does NO I/O — it only
/// peeks the in-memory runtime map — so it is safe to call from read-only
/// introspection (`pg_sequences.last_value`).
///
/// Introspection uses this to report PostgreSQL-faithful `last_value` (the
/// value actually handed out) and falls back to the durable high-water (the
/// reserved block END) only when this returns `None`. That fallback can
/// overstate by up to `cache - 1` for a sequence advanced in a PRIOR session,
/// which is the documented cached-sequence gap behavior; within the live
/// session the reported value is exact.
pub fn peek_last_served(name: &str) -> Option<i64> {
    peek_in(&namespace(), name)
}

/// [`peek_last_served`] for a caller that holds the owning engine. The
/// `pg_sequences` view uses this: it already has `storage`, and reporting
/// another database's counter as this one's `last_value` is exactly the class of
/// leak sprinter d15933f528b0 exists to close.
pub fn peek_last_served_on(engine: &StorageEngine, name: &str) -> Option<i64> {
    peek_in(&namespace_of(engine), name)
}

fn peek_in(ns: &SeqNamespace, name: &str) -> Option<i64> {
    let guard = ns.store.lock();
    let rt = guard.get(name)?;
    if rt.unavailable.is_some() {
        return None;
    }
    let v = rt.last_served.load(Ordering::Relaxed);
    if v == i64::MIN {
        None
    } else {
        Some(v)
    }
}

/// What the name given to `nextval` / `setval` stands for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SequenceTarget {
    /// A sequence of its own, under this stored name.
    Named(String),
    /// The generator of a SERIAL / IDENTITY primary key: its table's row
    /// counter. `pg_get_serial_sequence` names it `public.<table>_<column>_seq`,
    /// and no sequence object stands behind that name.
    Serial { table: String },
}

/// Resolutions of [`resolve_target`], by engine and name, valid for the schema
/// generation they were made under.
static TARGETS: std::sync::LazyLock<dashmap::DashMap<(u64, String), (u64, SequenceTarget)>> =
    std::sync::LazyLock::new(dashmap::DashMap::new);

/// Largest value a serial generator is moved to: the bound explicit keys are
/// held to when they raise it (`note_explicit_identity_pk`).
const SERIAL_GENERATOR_MAX: i64 = 1 << 40;

/// Resolve the name given to `nextval` / `setval` (GitHub #51).
///
/// The name of a serial column's sequence, with or without `public.`, is the
/// column's generator. It used to be taken as a new sequence of that literal
/// name, created on the spot: `setval('public.jobs_id_seq', 30)` answered 30,
/// moved an object nothing reads, and the next generated id was the old one. A
/// store on which that was done keeps the stray sequence; the name no longer
/// reaches it. A name that carries a schema and is no sequence under that
/// spelling is the sequence of the bare name, which is how `CREATE SEQUENCE`
/// stores it.
pub(crate) fn resolve_target(raw: &str) -> Result<SequenceTarget> {
    let Some(engine) = persist_handle() else {
        return Ok(SequenceTarget::Named(raw.to_string()));
    };
    // A transaction that changed the schema sees tables no one else does.
    if crate::storage::ddl_journal::current_non_empty().is_some() {
        return resolve_target_uncached(&engine, raw);
    }
    let generation = engine.schema_generation();
    let key = (engine.instance_id(), raw.to_string());
    if let Some(known) = TARGETS.get(&key) {
        if known.0 == generation {
            return Ok(known.1.clone());
        }
    }
    let target = resolve_target_uncached(&engine, raw)?;
    if TARGETS.len() > 4096 {
        TARGETS.clear();
    }
    TARGETS.insert(key, (generation, target.clone()));
    Ok(target)
}

fn resolve_target_uncached(engine: &StorageEngine, raw: &str) -> Result<SequenceTarget> {
    let catalog = engine.catalog();
    let trimmed = raw.trim();
    let (schema, bare) = match trimmed.rsplit_once('.') {
        Some((schema, bare)) => (Some(schema.trim_matches('"')), bare.trim_matches('"')),
        None => (None, trimmed.trim_matches('"')),
    };
    let schema =
        schema.filter(|schema| !schema.eq_ignore_ascii_case("public") && !schema.eq_ignore_ascii_case("pg_catalog"));
    if let Some(stem) = bare.strip_suffix("_seq") {
        for (at, _) in stem.match_indices('_') {
            let (Some(table), Some(column)) = (stem.get(..at), stem.get(at + 1..)) else {
                continue;
            };
            if table.is_empty() || column.is_empty() {
                continue;
            }
            let table = schema.map_or_else(|| table.to_string(), |schema| format!("{schema}.{table}"));
            if !catalog.is_identity_column(&table, column).unwrap_or(false) {
                continue;
            }
            let Ok(table_schema) = catalog.get_table_schema(&table) else {
                continue;
            };
            // The row counter numbers one column at most; the name is not its when
            // another table's column has a sequence that is called so.
            let numbered = crate::serial_columns::row_counter_column(&table_schema)
                .is_some_and(|known| known.name.eq_ignore_ascii_case(column));
            if numbered {
                let taken = catalog
                    .get_sequence(bare)?
                    .and_then(|sequence| sequence.owned_by_table)
                    .is_some_and(|owner| owner != table);
                if !taken {
                    return Ok(SequenceTarget::Serial { table });
                }
                continue;
            }
            // A sequence of its own: under the name it was given, when that is not
            // the one asked for.
            let own = table_schema
                .columns
                .iter()
                .find(|known| known.name.eq_ignore_ascii_case(column))
                .map(|known| crate::serial_columns::own_sequence(&catalog, &table, known))
                .transpose()?
                .flatten();
            if let Some(own) = own {
                if schema.is_some() || catalog.get_sequence(bare)?.is_none() {
                    return Ok(SequenceTarget::Named(own.name));
                }
            }
        }
    }
    if bare != trimmed && catalog.get_sequence(trimmed)?.is_none() && catalog.get_sequence(bare)?.is_some() {
        return Ok(SequenceTarget::Named(bare.to_string()));
    }
    Ok(SequenceTarget::Named(raw.to_string()))
}

/// Does `name` stand for the row counter of a table?
pub(crate) fn names_row_counter(engine: &StorageEngine, name: &str) -> Result<bool> {
    Ok(matches!(
        resolve_target_uncached(engine, name)?,
        SequenceTarget::Serial { .. }
    ))
}

/// `setval` on a serial column's generator: the next generated key is
/// `value + 1` (`value` itself when `is_called` is false). Persisted before it
/// returns. The generator only moves up, because a generated key comes from the
/// row's id and a lower one may belong to a stored row: a `value` below its
/// position leaves it where it is.
pub(crate) fn set_serial_generator(table: &str, value: i64, is_called: bool) -> Result<i64> {
    crate::storage::layout_epochs::note_side_effect("a sequence was set");
    let engine = persist_handle().ok_or_else(|| Error::query_execution("setval() needs a database"))?;
    if engine.is_branch_active() {
        return Err(Error::query_execution(
            "setval() on a serial column's sequence is not supported on a branch",
        ));
    }
    let position = if is_called { value } else { value.saturating_sub(1) };
    if !(0..=SERIAL_GENERATOR_MAX).contains(&position) || value < 1 {
        return Err(Error::query_execution(format!(
            "setval: value {value} is out of bounds for the sequence of a serial column (1..{SERIAL_GENERATOR_MAX})"
        )));
    }
    engine.set_identity_position(table, u64::try_from(position).unwrap_or(0))?;
    Ok(value)
}

/// `nextval` on a serial column's generator: the key the next row would get.
pub(crate) fn next_serial_value(table: &str) -> Result<i64> {
    crate::storage::layout_epochs::note_side_effect("a sequence advanced");
    let engine = persist_handle().ok_or_else(|| Error::query_execution("nextval() needs a database"))?;
    if engine.is_branch_active() {
        return Err(Error::query_execution(
            "nextval() on a serial column's sequence is not supported on a branch",
        ));
    }
    let row_id = engine.next_row_id(table)?;
    i64::try_from(engine.generated_identity(table, row_id)?)
        .map_err(|_| Error::query_execution("nextval: the serial generator is out of range"))
}

/// `setval(name, value, is_called)` — durable. Validates `value` is within
/// `[min, max]` (else `Err`), updates the runtime, forces the window to refill
/// on the next `nextval`, and fsyncs the new high-water so it survives restart
/// (pg_dump emits setval at restore).
pub fn try_setval(name: &str, value: i64, is_called: bool) -> Result<i64> {
    // Spec R5.6: as `try_nextval_in`.
    crate::storage::layout_epochs::note_side_effect("a sequence was set");
    let ns = namespace();
    let resolved = resolve_sequence_key(&ns, name);
    let name = resolved.as_ref();
    if set_staged_value(&ns, name, value, is_called)? {
        return Ok(value);
    }
    loop {
        let rt = runtime_for(&ns, name)?;
        #[cfg(feature = "internal-tests")]
        run_before_setval_owner();
        let _owner = ns.mutation_owner(name).lock();
        let _g = rt.refill.lock();
        if !ns.runtime_is_current(name, &rt)? {
            continue;
        }
        check_setval_bounds(name, value, rt.min_value, rt.max_value)?;

        // Durably persist FIRST (skipped for volatile runtimes), so the new
        // high-water is on disk before any in-memory window change is observable.
        if !rt.volatile {
            // sprinter d15933f528b0: resolved from THIS statement's database. The
            // observed flake — `setval requires storage context` raised on a
            // perfectly healthy database — was this `ok_or_else` firing because a
            // DIFFERENT, since-dropped database had overwritten the one global slot.
            let engine = ns
                .engine()
                .ok_or_else(|| Error::query_execution("setval requires storage context"))?;
            // Spec R5.6: this is the nontransactional effect of setval, just as a
            // nextval refill is. It must not mark the SELECT's row result as durably
            // validated: a layout change after this write still refuses those rows.
            let desired = PersistedSeqState {
                last_reserved: value,
                is_called,
            };
            let key = format!("meta:seqstate:{name}").into_bytes();
            let before = engine.get(&key)?;
            let after = crate::storage::Catalog::encode_sequence_state(&desired)?;
            let attempt = crate::storage::write_outcome::WriteAttempt::default();
            let written = crate::storage::layout_epochs::outside_statement(|| {
                engine.flush_sequence_state_observed(name, desired, &attempt)
            });
            if let Err(error) = written {
                if attempt.outcome() != crate::storage::write_outcome::WriteOutcome::NotWritten {
                    match engine.get(&key) {
                        Ok(actual) if actual.as_deref() == Some(after.as_slice()) => {
                            // Known actual state, including metadata-identical
                            // setval. Discard any old called/window fields.
                            ns.store.lock().remove(name);
                        }
                        Ok(actual) if actual == before => {
                            // Distinct exact BEFORE proves the old cached
                            // reservation is still authoritative.
                        }
                        actual => {
                            let reason = match actual {
                                Ok(_) => "setval state is neither its BEFORE nor AFTER frame".to_string(),
                                Err(read_error) => format!("Cannot read setval outcome: {read_error}"),
                            };
                            quarantine_cache_on(&engine, name, &reason);
                        }
                    }
                }
                // Never replace the original native/fsync cause with a proof
                // error, and never repair durable state on this error path.
                return Err(error);
            }
            // Drop the cached runtime so the next nextval/currval rebuilds it from
            // the freshly-fsynced durable state via `from_persisted` (which parks an
            // EMPTY initial window). This guarantees the next `nextval` re-enters
            // the durable refill barrier rather than serving `value` from a stale
            // in-memory window — preserving the no-duplicate invariant across a
            // crash right after `setval` (pg_dump restore emits setval).
            drop(_g);
            // Evict from the SAME namespace we just persisted into — never
            // `invalidate_cache`, which would re-resolve the thread-local.
            ns.store.lock().remove(name);
            return Ok(value);
        }

        // Volatile (memory-only / no persistence handle): mutate the in-memory
        // window directly. No durability requirement (no WAL, no crash recovery),
        // so it is fine to serve from the in-memory window without a refill.
        if is_called {
            // `value` already produced; collapse the window so the next nextval
            // steps past `value` via the in-memory refill.
            let nxt = checked_step(name, value, rt.increment, rt.min_value, rt.max_value, true).unwrap_or(value);
            rt.block_end.store(value, Ordering::Release);
            rt.next.store(nxt, Ordering::Release);
        } else {
            // `value` not yet produced -> the next nextval returns exactly `value`.
            // A single-element window `[value ..= value]` serves it from the fast
            // path; the call after that refills and steps past.
            rt.block_end.store(value, Ordering::Release);
            rt.next.store(value, Ordering::Release);
        }
        rt.is_called.store(is_called, Ordering::Release);
        drop(_g);
        return Ok(value);
    }
}

/// Build the runtime for a freshly-created/altered sequence directly from its
/// definition + (optional) state, replacing any cached runtime. The executor
/// calls this after persisting the definition so the next `nextval` reflects
/// it without a catalog round-trip. (Equivalent to `invalidate_cache` followed
/// by a lazy load, but avoids the extra read.)
pub fn install_runtime(def: &PersistedSequence, state: Option<PersistedSeqState>) {
    install_runtime_in(&namespace(), def, state);
}

/// [`install_runtime`] against an explicit namespace.
fn install_runtime_in(ns: &SeqNamespace, def: &PersistedSequence, state: Option<PersistedSeqState>) {
    let rt = Arc::new(SeqRuntime::from_persisted(def, state, ns.engine().is_none()));
    ns.store.lock().insert(def.name.clone(), rt);
}

// ============================================================
// Legacy free-function API — preserved EXACTLY so the session-less,
// storage-less evaluator (evaluator.rs) keeps compiling unchanged. These
// delegate to the durable, fallible entry points above.
// ============================================================

/// Register a new sequence, honouring `START WITH` / `INCREMENT BY`.
///
/// Storage-less convenience path (kept for the evaluator and unit tests). When
/// a persistence handle is installed it ALSO persists a durable definition so
/// the sequence is discoverable; otherwise it builds a volatile runtime.
/// `start` defaults to 1 and `increment` to 1 when omitted, reproducing the
/// historical `nextval` -> 1, 2, 3 … behaviour.
pub fn create_sequence(name: &str, if_not_exists: bool, start: Option<i64>, increment: Option<i64>) {
    let increment = match increment.unwrap_or(1) {
        0 => 1,
        n => n,
    };
    let start = start.unwrap_or(1);
    // One resolution for the whole function: every probe and every write below
    // must land on the SAME database (sprinter d15933f528b0).
    let ns = namespace();
    let _owner = ns.mutation_owner(name).lock();

    if if_not_exists {
        // Honour IF NOT EXISTS: if a runtime or durable def already exists,
        // leave it untouched.
        if ns.store.lock().contains_key(name) {
            return;
        }
        if let Some(engine) = ns.engine() {
            if engine.catalog().sequence_exists(name).unwrap_or(false) {
                return;
            }
        }
    }

    // Build a bigint definition with ascending defaults, overlaying the two
    // historical knobs. Bounds follow the type defaults unless start sits
    // below the default min (then widen min to start so start is in-range).
    let (mut min_value, max_value) = if increment > 0 {
        (1, PersistedSequence::BIGINT_MAX)
    } else {
        (PersistedSequence::BIGINT_MIN, -1)
    };
    if increment > 0 && start < min_value {
        min_value = start;
    }
    let def = PersistedSequence {
        name: name.to_string(),
        data_type: "bigint".to_string(),
        start_value: start,
        increment_by: increment,
        min_value,
        max_value,
        cache: 1,
        cycle: false,
        owned_by_table: None,
        owned_by_column: None,
    };

    if let Some(engine) = ns.engine() {
        // Best-effort durable persist; ignore errors here to preserve the
        // infallible legacy signature (the executor path surfaces errors).
        let _ = engine.catalog().save_sequence(&def);
        let _ = engine
            .catalog()
            .save_sequence_state(name, &SeqRuntime::seed_state(&def));
    }
    install_runtime_in(&ns, &def, None);
}

/// `nextval(name)` — infallible legacy wrapper. On a NO-CYCLE overflow /
/// out-of-range it returns the boundary value (best-effort) instead of
/// erroring, since the historical evaluator call site expects an `i64`. The
/// fallible [`try_nextval`] carries the real error for the executor and the
/// later evaluator wiring (SEQ-5).
pub fn nextval(name: &str) -> i64 {
    let ns = namespace();
    match try_nextval_in(&ns, name) {
        Ok(v) => v,
        Err(_) => {
            // Best-effort sentinel: the bound the sequence was trying to pass.
            // Reading the runtime is cheap and avoids a panic.
            match runtime_for(&ns, name) {
                Ok(rt) => {
                    if rt.increment >= 0 {
                        rt.max_value
                    } else {
                        rt.min_value
                    }
                }
                Err(_) => 0,
            }
        }
    }
}

/// Infallible wrapper over [`try_currval`] — the DATABASE-wide primitive, not
/// SQL `currval()` (sprinter 7903b7111cb4; see the module docs).
pub fn currval(name: &str) -> i64 {
    try_currval(name).unwrap_or(0)
}

/// `setval(name, value[, is_called])` — infallible legacy wrapper. Always
/// returns `value` (like PG). Out-of-range / storage errors are swallowed to
/// preserve the historical signature; [`try_setval`] surfaces them.
pub fn setval(name: &str, value: i64, is_called: bool) -> i64 {
    let _ = try_setval(name, value, is_called);
    value
}

#[cfg(test)]
mod tests {
    use super::*;

    // These tests run against the ENGINE-LESS namespace, so the runtime is
    // volatile (in-memory). That exercises the full arithmetic / cache / cycle
    // / overflow logic without touching disk. Durable reopen behaviour is
    // covered by the integration suite (SEQ-1's reopen test).
    //
    // sprinter d15933f528b0: each test opens `EngineScope::volatile()` FIRST.
    // The header used to claim volatility followed from "no persistence handle
    // installed", which was only true until some other test in this lib-test
    // binary opened an `EmbeddedDatabase` — after that these tests silently
    // resolved that database and tried to persist into it. Pinning the scope
    // makes the documented intent actually hold, whatever else the binary runs.

    #[test]
    fn default_sequence_starts_at_one() {
        let _ns = EngineScope::volatile();
        create_sequence("seq_default", false, None, None);
        assert_eq!(nextval("seq_default"), 1);
        assert_eq!(nextval("seq_default"), 2);
        assert_eq!(currval("seq_default"), 2);
    }

    #[test]
    fn honors_start_and_increment() {
        let _ns = EngineScope::volatile();
        create_sequence("seq_si", false, Some(100), Some(10));
        assert_eq!(nextval("seq_si"), 100);
        assert_eq!(nextval("seq_si"), 110);
        assert_eq!(nextval("seq_si"), 120);
    }

    #[test]
    fn setval_preserves_increment() {
        let _ns = EngineScope::volatile();
        create_sequence("seq_sv", false, Some(1), Some(5));
        assert_eq!(nextval("seq_sv"), 1);
        // Two-arg form == is_called=true: next nextval is value + increment.
        setval("seq_sv", 50, true);
        assert_eq!(nextval("seq_sv"), 55);
    }

    #[test]
    fn setval_is_called_false_makes_next_nextval_equal_value() {
        let _ns = EngineScope::volatile();
        create_sequence("seq_sv_false", false, Some(1), Some(5));
        assert_eq!(nextval("seq_sv_false"), 1);
        // is_called=false: the next nextval returns exactly `value`.
        setval("seq_sv_false", 300, false);
        assert_eq!(nextval("seq_sv_false"), 300);
        // and then resumes stepping by the increment.
        assert_eq!(nextval("seq_sv_false"), 305);
    }

    #[test]
    fn unknown_sequence_errors_instead_of_auto_vivifying() {
        let _ns = EngineScope::volatile();
        let next_err = try_nextval("seq_never_created_xyz").unwrap_err();
        assert!(
            next_err
                .to_string()
                .contains("relation \"seq_never_created_xyz\" does not exist"),
            "unexpected nextval error: {next_err}"
        );
        let set_err = try_setval("seq_never_created_xyz", 10, true).unwrap_err();
        assert!(
            set_err
                .to_string()
                .contains("relation \"seq_never_created_xyz\" does not exist"),
            "unexpected setval error: {set_err}"
        );
    }

    #[test]
    fn cache_serves_contiguous_values_in_one_window() {
        let _ns = EngineScope::volatile();
        // CACHE > 1: the volatile window serves several values before refill.
        let def = PersistedSequence {
            name: "seq_cache".into(),
            data_type: "bigint".into(),
            start_value: 1,
            increment_by: 1,
            min_value: 1,
            max_value: PersistedSequence::BIGINT_MAX,
            cache: 8,
            cycle: false,
            owned_by_table: None,
            owned_by_column: None,
        };
        install_runtime(&def, None);
        for expected in 1..=20 {
            assert_eq!(try_nextval("seq_cache").unwrap(), expected);
        }
    }

    #[test]
    fn ascending_maxvalue_no_cycle_errors() {
        let _ns = EngineScope::volatile();
        let def = PersistedSequence {
            name: "seq_maxnc".into(),
            data_type: "bigint".into(),
            start_value: 1,
            increment_by: 1,
            min_value: 1,
            max_value: 3,
            cache: 1,
            cycle: false,
            owned_by_table: None,
            owned_by_column: None,
        };
        install_runtime(&def, None);
        assert_eq!(try_nextval("seq_maxnc").unwrap(), 1);
        assert_eq!(try_nextval("seq_maxnc").unwrap(), 2);
        assert_eq!(try_nextval("seq_maxnc").unwrap(), 3);
        let err = try_nextval("seq_maxnc").unwrap_err();
        assert!(err.to_string().contains("reached maximum value"), "{}", err);
    }

    #[test]
    fn ascending_maxvalue_cycle_wraps_to_min() {
        let _ns = EngineScope::volatile();
        let def = PersistedSequence {
            name: "seq_maxcy".into(),
            data_type: "bigint".into(),
            start_value: 1,
            increment_by: 1,
            min_value: 1,
            max_value: 3,
            cache: 1,
            cycle: true,
            owned_by_table: None,
            owned_by_column: None,
        };
        install_runtime(&def, None);
        assert_eq!(try_nextval("seq_maxcy").unwrap(), 1);
        assert_eq!(try_nextval("seq_maxcy").unwrap(), 2);
        assert_eq!(try_nextval("seq_maxcy").unwrap(), 3);
        // Wraps back to min.
        assert_eq!(try_nextval("seq_maxcy").unwrap(), 1);
    }

    #[test]
    fn descending_minvalue_no_cycle_errors() {
        let _ns = EngineScope::volatile();
        let def = PersistedSequence {
            name: "seq_desc".into(),
            data_type: "bigint".into(),
            start_value: -1,
            increment_by: -1,
            min_value: -3,
            max_value: -1,
            cache: 1,
            cycle: false,
            owned_by_table: None,
            owned_by_column: None,
        };
        install_runtime(&def, None);
        assert_eq!(try_nextval("seq_desc").unwrap(), -1);
        assert_eq!(try_nextval("seq_desc").unwrap(), -2);
        assert_eq!(try_nextval("seq_desc").unwrap(), -3);
        let err = try_nextval("seq_desc").unwrap_err();
        assert!(err.to_string().contains("reached minimum value"), "{}", err);
    }

    #[test]
    fn overflow_near_i64_max_errors_not_panics() {
        let _ns = EngineScope::volatile();
        let def = PersistedSequence {
            name: "seq_ovf".into(),
            data_type: "bigint".into(),
            start_value: i64::MAX - 1,
            increment_by: 10,
            min_value: 1,
            max_value: PersistedSequence::BIGINT_MAX,
            cache: 1,
            cycle: false,
            owned_by_table: None,
            owned_by_column: None,
        };
        install_runtime(&def, None);
        // First value is the start (is_called=false), which is i64::MAX - 1.
        assert_eq!(try_nextval("seq_ovf").unwrap(), i64::MAX - 1);
        // Next would overflow / exceed max -> Err, no panic.
        let err = try_nextval("seq_ovf").unwrap_err();
        assert!(err.to_string().contains("reached maximum value"), "{}", err);
    }

    #[test]
    fn setval_out_of_bounds_errors() {
        let _ns = EngineScope::volatile();
        let def = PersistedSequence {
            name: "seq_svb".into(),
            data_type: "bigint".into(),
            start_value: 1,
            increment_by: 1,
            min_value: 1,
            max_value: 100,
            cache: 1,
            cycle: false,
            owned_by_table: None,
            owned_by_column: None,
        };
        install_runtime(&def, None);
        assert!(try_setval("seq_svb", 999, true).is_err());
        assert_eq!(try_setval("seq_svb", 50, true).unwrap(), 50);
    }

    #[test]
    fn cache_never_exceeds_max_bound() {
        let _ns = EngineScope::volatile();
        // CACHE wide enough to overshoot the bound; the last block must clamp.
        let def = PersistedSequence {
            name: "seq_clamp".into(),
            data_type: "bigint".into(),
            start_value: 1,
            increment_by: 1,
            min_value: 1,
            max_value: 5,
            cache: 100,
            cycle: false,
            owned_by_table: None,
            owned_by_column: None,
        };
        install_runtime(&def, None);
        for expected in 1..=5 {
            assert_eq!(try_nextval("seq_clamp").unwrap(), expected);
        }
        // Sixth must error (no value > 5 ever served), not return a clamped dup.
        assert!(try_nextval("seq_clamp")
            .unwrap_err()
            .to_string()
            .contains("reached maximum value"));
    }

    #[test]
    fn clamp_block_end_stays_in_range() {
        let _ns = EngineScope::volatile();
        // Pure-function check on the i128 clamp.
        assert_eq!(clamp_block_end(1, 1, 100, 1, 5), 5);
        assert_eq!(clamp_block_end(1, 1, 8, 1, i64::MAX), 8);
        assert_eq!(clamp_block_end(-1, -1, 100, -5, -1), -5);
        // No overflow near i64::MAX.
        assert_eq!(clamp_block_end(i64::MAX - 1, 10, 1000, 1, i64::MAX), i64::MAX);
    }
}
