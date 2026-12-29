//! Triggers on the engine side: which fire, when, on which transaction, and
//! what becomes of the row their function returns.
//!
//! How a statement fires triggers:
//!
//! * Every statement of both executor families runs inside
//!   [`EmbeddedDatabase::with_trigger_statement`]. It opens a frame for the
//!   statement on the executing thread.
//! * A DML arm asks once for its table's [`TriggerGate`]
//!   ([`EmbeddedDatabase::trigger_statement`]). For a table without an
//!   enabled trigger for that event the answer is `None` (one atomic load
//!   when the database has no trigger that runs a function) and the arm does
//!   nothing more. Otherwise the BEFORE STATEMENT triggers fire there.
//! * Per row the arm calls [`EmbeddedDatabase::trigger_before_row`] (the
//!   function may change the row or skip it) and, once the row is staged,
//!   [`TriggerGate::after_row`], which queues the row.
//! * When the arm has finished, the frame fires the queued AFTER ROW
//!   triggers and then the AFTER STATEMENT triggers, as PostgreSQL does, on
//!   the statement's transaction and before it commits. A statement on a
//!   partitioned table fires them when all its partitions are done
//!   ([`AfterRowsWait`]).
//!
//! A trigger function's SQL runs on the firing transaction through the same
//! entry point a procedure body uses, so its writes commit or roll back with
//! the statement that fired it, pass the same gates as any statement, and
//! fire the triggers of the tables they write to (nesting is bounded, see
//! [`crate::sql::trigger_exec::MAX_TRIGGER_NESTING`]).
//!
//! A write route that reaches a table with a trigger for its event without a
//! frame or without a transaction cannot fire it and is refused (0A000)
//! instead of writing past the trigger.

use crate::sql::logical_plan::{TransitionTable, TriggerEvent, TriggerFor, TriggerTiming, TriggerType};
use crate::sql::procedural::ProceduralBlock;
use crate::sql::trigger_exec::{
    self, InlineTriggerBody, NestingGuard, TriggerCall, TriggerExecInfo, TriggerOp, TriggerReturn,
    INLINE_TRIGGER_FUNCTION, RECORD_NOT_ASSIGNED_MARKER, TRIGGER_FUNCTION_MISSING_MARKER, TRIGGER_ROUTE_MARKER,
    TRIGGER_UNSUPPORTED_MARKER, WHEN_CANNOT_REFERENCE,
};
use crate::sql::trigger_syntax::{decode_drop_function, plain_or_quoted, TriggerTarget, ANY_TABLE};
use crate::sql::triggers::{FiringTrigger, TableTriggers, TriggerDefinition, TriggerRowContext};
use crate::user_code::{CellSetAside, SetAside};
use crate::{storage, EmbeddedDatabase, Error, Result, Schema, SessionNotice, Tuple, Value};
use parking_lot::RwLock;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, OnceLock};

/// Marks the refusal to drop a function a trigger runs (SQLSTATE 2BP01).
pub const TRIGGER_DEPENDS_MARKER: &str = "cannot be dropped because some objects depend on it";

struct GateInner {
    table: String,
    schema: Arc<Schema>,
    op: TriggerOp,
    /// The columns an UPDATE assigns (for `UPDATE OF`).
    updated: Vec<String>,
    set: Arc<TableTriggers>,
    /// True when opened for a partitioned parent's statement-level triggers only.
    statement_only: bool,
}

/// A table's triggers for one statement.
pub struct TriggerGate {
    inner: Arc<GateInner>,
    /// A BEFORE ROW trigger fires for this statement.
    pub(crate) before_row: bool,
    /// An AFTER ROW trigger fires for this statement.
    pub(crate) after_row: bool,
}

struct AfterRow {
    gate: Arc<GateInner>,
    old: Option<Tuple>,
    new: Option<Tuple>,
}

#[derive(Default)]
struct Frame {
    /// The database had a trigger that runs a function when the statement began.
    armed: bool,
    after_rows: Vec<AfterRow>,
    after_statements: Vec<Arc<GateInner>>,
}

thread_local! {
    static FRAMES: RefCell<Vec<Frame>> = const { RefCell::new(Vec::new()) };
    static TRANSITION_TABLES_ACTIVE: Cell<bool> = const { Cell::new(false) };
    static ACTIVE_TRANSITION_TABLES: RefCell<Vec<(String, Arc<Schema>, Vec<Tuple>)>> = const { RefCell::new(Vec::new()) };
    /// Active parent statement-trigger gate during partitioned-table DML fan-out.
    static PARTITION_STATEMENT_GATE: RefCell<Option<Arc<GateInner>>> = const { RefCell::new(None) };
    /// True while a child partition INSERT runs after parent BEFORE INSERT triggers already fired pre-routing.
    static SUPPRESS_CHILD_BEFORE_INSERT: Cell<bool> = const { Cell::new(false) };
    /// See [`AfterRowsWait`].
    static AFTER_ROWS_WAIT: Cell<bool> = const { Cell::new(false) };
}

/// While it lives, a statement runs as several ones, on the partitions of its table: they
/// leave their AFTER triggers to it, and none fires before all rows are where they belong.
#[must_use]
pub struct AfterRowsWait(bool);

impl AfterRowsWait {
    pub(crate) fn begin() -> Self {
        Self(AFTER_ROWS_WAIT.replace(true))
    }
}

impl Drop for AfterRowsWait {
    fn drop(&mut self) {
        AFTER_ROWS_WAIT.set(self.0);
    }
}

/// Hand what `frame` still has to fire to the statement around it, if that waits for it
/// ([`AfterRowsWait`]). `None`: done.
fn left_to_the_statement_above(mut frame: Frame) -> Option<Frame> {
    if !AFTER_ROWS_WAIT.get() {
        return Some(frame);
    }
    FRAMES.with(|frames| {
        let mut frames = frames.borrow_mut();
        let Some(above) = frames.last_mut() else {
            return Some(frame);
        };
        above.after_rows.append(&mut frame.after_rows);
        above.after_statements.append(&mut frame.after_statements);
        None
    })
}

/// What a statement on a partitioned table tells the statements on its partitions
/// ([`crate::user_code`]).
pub struct SetAsideForUserCode {
    _gate: SetAside<Option<Arc<GateInner>>>,
    _before_insert: CellSetAside<bool>,
    _after_rows: CellSetAside<bool>,
}

/// While it lives, what the engine changes is not part of the running statement on a
/// partitioned table: a foreign key acts, and its rows are in no transition table.
#[must_use]
pub struct NotOfTheStatement(SetAside<Option<Arc<GateInner>>>);

impl NotOfTheStatement {
    pub(crate) fn begins() -> Self {
        Self(SetAside::of(&PARTITION_STATEMENT_GATE))
    }
}

pub fn set_aside_for_user_code() -> SetAsideForUserCode {
    SetAsideForUserCode {
        _gate: SetAside::of(&PARTITION_STATEMENT_GATE),
        _before_insert: CellSetAside::of(&SUPPRESS_CHILD_BEFORE_INSERT),
        _after_rows: CellSetAside::of(&AFTER_ROWS_WAIT),
    }
}

pub(crate) struct PartitionStatementGateGuard(Option<Arc<GateInner>>);

impl Drop for PartitionStatementGateGuard {
    fn drop(&mut self) {
        let prev = self.0.take();
        PARTITION_STATEMENT_GATE.with(|g| *g.borrow_mut() = prev);
    }
}

pub(crate) struct SuppressChildBeforeInsertGuard(bool);

impl SuppressChildBeforeInsertGuard {
    /// Without `suppress` it stays as it is.
    pub(crate) fn enter(suppress: bool) -> Self {
        Self(SUPPRESS_CHILD_BEFORE_INSERT.with(|f| f.replace(suppress || f.get())))
    }
}

impl Drop for SuppressChildBeforeInsertGuard {
    fn drop(&mut self) {
        SUPPRESS_CHILD_BEFORE_INSERT.with(|f| f.set(self.0));
    }
}

/// Global fast-path count of queued deferred constraint triggers and active
/// `SET CONSTRAINTS` trigger timing overrides across all engines.
static DEFERRED_CONSTRAINT_TRIGGER_COUNT: AtomicUsize = AtomicUsize::new(0);
static DEFERRED_CONSTRAINT_STATES: OnceLock<RwLock<HashMap<(u64, i32), TxnConstraintTriggerState>>> = OnceLock::new();

fn deferred_states() -> &'static RwLock<HashMap<(u64, i32), TxnConstraintTriggerState>> {
    DEFERRED_CONSTRAINT_STATES.get_or_init(|| RwLock::new(HashMap::new()))
}

#[derive(Clone)]
struct PendingConstraintTrigger {
    trigger: FiringTrigger,
    gate: Arc<GateInner>,
    old: Option<Tuple>,
    new: Option<Tuple>,
}

#[derive(Default)]
struct TxnConstraintTriggerState {
    txn_id: u64,
    all_override: Option<bool>,
    named_overrides: HashMap<String, bool>,
    pending: Vec<PendingConstraintTrigger>,
}

fn recompute_deferred_constraint_count(map: &HashMap<(u64, i32), TxnConstraintTriggerState>) {
    let total: usize = map
        .values()
        .map(|s| s.pending.len() + s.named_overrides.len() + usize::from(s.all_override.is_some()))
        .sum();
    DEFERRED_CONSTRAINT_TRIGGER_COUNT.store(total, AtomicOrdering::Release);
}

#[inline]
pub(crate) fn has_pending_or_overridden_constraint_triggers() -> bool {
    DEFERRED_CONSTRAINT_TRIGGER_COUNT.load(AtomicOrdering::Acquire) != 0
}

#[inline]
pub(crate) fn transition_tables_active() -> bool {
    TRANSITION_TABLES_ACTIVE.with(Cell::get)
}

pub(crate) fn active_transition_tables() -> Vec<(String, Arc<Schema>, Vec<Tuple>)> {
    if !transition_tables_active() {
        return Vec::new();
    }
    ACTIVE_TRANSITION_TABLES.with(|tables| tables.borrow().clone())
}

struct TransitionTableGuard {
    prev_active: bool,
    prev_tables: Vec<(String, Arc<Schema>, Vec<Tuple>)>,
}

impl TransitionTableGuard {
    fn enter(tables: Vec<(String, Arc<Schema>, Vec<Tuple>)>) -> Self {
        let prev_active = TRANSITION_TABLES_ACTIVE.with(|a| a.replace(!tables.is_empty()));
        let prev_tables = ACTIVE_TRANSITION_TABLES.with(|t| std::mem::replace(&mut *t.borrow_mut(), tables));
        Self {
            prev_active,
            prev_tables,
        }
    }
}

impl Drop for TransitionTableGuard {
    fn drop(&mut self) {
        let tables = std::mem::take(&mut self.prev_tables);
        ACTIVE_TRANSITION_TABLES.with(|t| *t.borrow_mut() = tables);
        TRANSITION_TABLES_ACTIVE.with(|a| a.set(self.prev_active));
    }
}

pub(crate) fn clear_deferred_constraint_triggers_for_current_session(engine_id: u64) {
    if !has_pending_or_overridden_constraint_triggers() {
        return;
    }
    let pid = crate::session_backend_pid_tls();
    let mut guard = deferred_states().write();
    if guard.remove(&(engine_id, pid)).is_some() {
        recompute_deferred_constraint_count(&guard);
    }
}

pub(crate) fn unregister_deferred_engine(engine_id: u64) {
    let Some(map) = DEFERRED_CONSTRAINT_STATES.get() else {
        return;
    };
    let mut guard = map.write();
    let before = guard.len();
    guard.retain(|(eid, _), _| *eid != engine_id);
    if guard.len() != before {
        recompute_deferred_constraint_count(&guard);
    }
}

pub(crate) fn apply_set_constraints_for_triggers(
    db: &EmbeddedDatabase,
    txn: Option<&storage::Transaction>,
    names: &[String],
    deferred: bool,
) -> Result<usize> {
    let engine_id = db.storage.instance_id();
    let pid = crate::session_backend_pid_tls();
    let key = (engine_id, pid);

    let to_fire: Vec<PendingConstraintTrigger> = if names.is_empty() {
        let Some(txn) = txn else {
            return Ok(1);
        };
        let txn_id = txn.transaction_id();
        let mut guard = deferred_states().write();
        let state = guard.entry(key).or_default();
        if state.txn_id != txn_id {
            *state = TxnConstraintTriggerState {
                txn_id,
                ..TxnConstraintTriggerState::default()
            };
        }
        state.all_override = Some(deferred);
        state.named_overrides.clear();
        let drained = if !deferred {
            std::mem::take(&mut state.pending)
        } else {
            Vec::new()
        };
        recompute_deferred_constraint_count(&guard);
        drained
    } else {
        let all_triggers = db.trigger_registry.list_all_triggers()?;
        let mut matched_names = Vec::new();
        for name in names {
            let norm = name.trim().to_ascii_lowercase();
            let matching: Vec<&TriggerDefinition> = all_triggers
                .iter()
                .filter(|t| {
                    t.enabled
                        && t.is_constraint_trigger()
                        && (t.name.eq_ignore_ascii_case(&norm)
                            || t.from_constraint
                                .as_deref()
                                .is_some_and(|c| c.eq_ignore_ascii_case(&norm)))
                })
                .collect();
            if matching.is_empty() {
                continue;
            }
            for trig in &matching {
                if !trig.is_deferrable() {
                    return Err(Error::sql_state(
                        "42809",
                        format!("constraint trigger \"{}\" is not deferrable", trig.name),
                    ));
                }
                matched_names.push(trig.name.to_ascii_lowercase());
            }
        }
        if matched_names.is_empty() {
            return Ok(0);
        }
        let Some(txn) = txn else {
            return Ok(matched_names.len());
        };
        let txn_id = txn.transaction_id();
        let mut guard = deferred_states().write();
        let state = guard.entry(key).or_default();
        if state.txn_id != txn_id {
            *state = TxnConstraintTriggerState {
                txn_id,
                ..TxnConstraintTriggerState::default()
            };
        }
        for m in &matched_names {
            state.named_overrides.insert(m.clone(), deferred);
        }
        let drained = if !deferred && !state.pending.is_empty() {
            let mut fire_now = Vec::new();
            let mut keep = Vec::new();
            for item in state.pending.drain(..) {
                let trig_name = item.trigger.definition.name.to_ascii_lowercase();
                if matched_names.iter().any(|m| m == &trig_name) {
                    fire_now.push(item);
                } else {
                    keep.push(item);
                }
            }
            state.pending = keep;
            fire_now
        } else {
            Vec::new()
        };
        recompute_deferred_constraint_count(&guard);
        let matched_count = matched_names.len();
        drop(guard);
        for item in drained {
            if EmbeddedDatabase::trigger_when(&item.trigger, &item.gate, item.old.as_ref(), item.new.as_ref())? {
                db.fire_trigger(&item.trigger, &item.gate, item.old.as_ref(), item.new.as_ref(), txn)?;
            }
        }
        return Ok(matched_count);
    };

    if let Some(txn) = txn {
        for item in to_fire {
            if EmbeddedDatabase::trigger_when(&item.trigger, &item.gate, item.old.as_ref(), item.new.as_ref())? {
                db.fire_trigger(&item.trigger, &item.gate, item.old.as_ref(), item.new.as_ref(), txn)?;
            }
        }
    }
    Ok(1)
}

pub(crate) fn fire_deferred_constraint_triggers_at_commit(
    db: &EmbeddedDatabase,
    txn: &storage::Transaction,
) -> Result<()> {
    if !has_pending_or_overridden_constraint_triggers() {
        return Ok(());
    }
    let engine_id = db.storage.instance_id();
    let pid = crate::session_backend_pid_tls();
    let key = (engine_id, pid);
    let txn_id = txn.transaction_id();
    loop {
        let batch = {
            let mut guard = deferred_states().write();
            let Some(state) = guard.get_mut(&key) else {
                return Ok(());
            };
            if state.txn_id != txn_id || state.pending.is_empty() {
                guard.remove(&key);
                recompute_deferred_constraint_count(&guard);
                return Ok(());
            }
            let drained = std::mem::take(&mut state.pending);
            if state.all_override.is_none() && state.named_overrides.is_empty() {
                guard.remove(&key);
            }
            recompute_deferred_constraint_count(&guard);
            drained
        };
        for item in batch {
            if EmbeddedDatabase::trigger_when(&item.trigger, &item.gate, item.old.as_ref(), item.new.as_ref())? {
                db.fire_trigger(&item.trigger, &item.gate, item.old.as_ref(), item.new.as_ref(), txn)?;
            }
        }
    }
}

/// Pops the statement's frame if the statement unwinds.
struct FrameGuard {
    live: bool,
}

impl FrameGuard {
    fn open(armed: bool) -> Self {
        FRAMES.with(|frames| {
            frames.borrow_mut().push(Frame {
                armed,
                ..Frame::default()
            });
        });
        Self { live: true }
    }

    fn close(mut self) -> Option<Frame> {
        self.live = false;
        FRAMES.with(|frames| frames.borrow_mut().pop())
    }
}

impl Drop for FrameGuard {
    fn drop(&mut self) {
        if self.live {
            FRAMES.with(|frames| {
                frames.borrow_mut().pop();
            });
        }
    }
}

impl TriggerGate {
    /// Queue a staged row for the statement's AFTER ROW triggers.
    pub(crate) fn after_row(&self, old: Option<&Tuple>, new: Option<&Tuple>) {
        if !self.after_row {
            return;
        }
        FRAMES.with(|frames| {
            let mut frames = frames.borrow_mut();
            if self.inner.statement_only {
                if let Some(parent_frame) = frames
                    .iter_mut()
                    .rev()
                    .find(|f| f.after_statements.iter().any(|g| Arc::ptr_eq(g, &self.inner)))
                {
                    parent_frame.after_rows.push(AfterRow {
                        gate: Arc::clone(&self.inner),
                        old: old.cloned(),
                        new: new.cloned(),
                    });
                }
                return;
            }
            if let Some(frame) = frames.last_mut() {
                frame.after_rows.push(AfterRow {
                    gate: Arc::clone(&self.inner),
                    old: old.cloned(),
                    new: new.cloned(),
                });
            }
            // Mirror transition rows into the enclosing frame that owns the parent statement-trigger gate.
            if let Some(parent_gate) = PARTITION_STATEMENT_GATE.with(|g| g.borrow().clone()) {
                if !Arc::ptr_eq(&parent_gate, &self.inner) {
                    if let Some(parent_frame) = frames
                        .iter_mut()
                        .rev()
                        .find(|f| f.after_statements.iter().any(|g| Arc::ptr_eq(g, &parent_gate)))
                    {
                        parent_frame.after_rows.push(AfterRow {
                            gate: parent_gate,
                            old: old.cloned(),
                            new: new.cloned(),
                        });
                    }
                }
            }
        });
    }
}

fn fires(definition: &TriggerDefinition, op: TriggerOp, updated: &[String]) -> bool {
    definition.events.iter().any(|event| match (event, op) {
        (TriggerEvent::Insert, TriggerOp::Insert)
        | (TriggerEvent::Delete, TriggerOp::Delete)
        | (TriggerEvent::Truncate, TriggerOp::Truncate)
        | (TriggerEvent::Update(None), TriggerOp::Update) => true,
        (TriggerEvent::Update(Some(columns)), TriggerOp::Update) => columns
            .iter()
            .any(|c| updated.iter().any(|u| u.eq_ignore_ascii_case(c))),
        _ => false,
    })
}

fn fires_before_row(set: &TableTriggers, op: TriggerOp) -> bool {
    set.triggers.iter().any(|trigger| {
        trigger.definition.timing == TriggerTiming::Before
            && trigger.definition.for_each == TriggerFor::Row
            && fires(&trigger.definition, op, &[])
    })
}

fn route_error(table: &str, why: &str) -> Error {
    Error::query_execution(format!(
        "this write route {TRIGGER_ROUTE_MARKER} \"{table}\" ({why}); the statement was refused and nothing was \
         written. Write the rows with INSERT, UPDATE or DELETE, or disable the triggers first (ALTER TABLE {table} \
         DISABLE TRIGGER ALL)"
    ))
}

/// Refuse a write of a route that holds only the storage engine (no database
/// handle, so no trigger machinery) into a table that has an enabled trigger
/// for `op`: the catalog's records decide. Such a route never fires a trigger.
pub fn refuse_storage_route_past_triggers(
    storage: &storage::StorageEngine,
    table: &str,
    op: TriggerOp,
    route: &str,
) -> Result<()> {
    let catalog = storage.catalog();
    for (recorded_table, trigger, _) in catalog.load_all_trigger_exec()? {
        if recorded_table != table {
            continue;
        }
        if let Some(definition) = catalog.load_trigger(&recorded_table, &trigger)? {
            let any_update =
                op == TriggerOp::Update && definition.events.iter().any(|e| matches!(e, TriggerEvent::Update(_)));
            if definition.enabled && (fires(&definition, op, &[]) || any_update) {
                return Err(route_error(table, route));
            }
        }
    }
    Ok(())
}

/// Parsed trigger function bodies, by body text (a pure function of it).
fn block_for(body: &str) -> Result<Arc<ProceduralBlock>> {
    static BLOCKS: std::sync::OnceLock<parking_lot::Mutex<HashMap<String, Arc<ProceduralBlock>>>> =
        std::sync::OnceLock::new();
    let blocks = BLOCKS.get_or_init(|| parking_lot::Mutex::new(HashMap::new()));
    if let Some(hit) = blocks.lock().get(body) {
        return Ok(Arc::clone(hit));
    }
    let block = Arc::new(trigger_exec::prepare_block(body)?);
    let mut guard = blocks.lock();
    if guard.len() >= 512 {
        guard.clear();
    }
    guard.insert(body.to_string(), Arc::clone(&block));
    Ok(block)
}

impl EmbeddedDatabase {
    /// Run one statement with a trigger frame: after `run` succeeded, fire the
    /// AFTER ROW triggers it queued and the AFTER STATEMENT triggers it
    /// announced, on `txn`.
    pub(crate) fn with_trigger_statement<T>(
        &self,
        txn: Option<&storage::Transaction>,
        run: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let guard = FrameGuard::open(self.trigger_registry.has_exec_triggers());
        let result = run();
        let frame = guard.close();
        let out = result?;
        let Some(frame) = frame else { return Ok(out) };
        if frame.after_rows.is_empty() && frame.after_statements.is_empty() {
            return Ok(out);
        }
        let Some(frame) = left_to_the_statement_above(frame) else {
            return Ok(out);
        };
        // A session-less statement inside an embedded BEGIN ran its arm on the
        // global transaction; the triggers run on it too.
        let global_guard = match txn {
            None if !crate::GLOBAL_TXN_LOCK_HELD.with(|held| held.get()) => self.lock_owned_global_txn(),
            _ => None,
        };
        let txn = txn.or_else(|| global_guard.as_ref().and_then(|guard| guard.as_ref()));
        let Some(txn) = txn else {
            let table = frame
                .after_rows
                .first()
                .map(|row| row.gate.table.clone())
                .or_else(|| frame.after_statements.first().map(|gate| gate.table.clone()))
                .unwrap_or_default();
            return Err(route_error(&table, "the statement has no transaction to run them in"));
        };
        for row in &frame.after_rows {
            if row.gate.statement_only {
                continue;
            }
            for trigger in &row.gate.set.triggers {
                let definition = &trigger.definition;
                if definition.timing != TriggerTiming::After
                    || definition.for_each != TriggerFor::Row
                    || !fires(definition, row.gate.op, &row.gate.updated)
                {
                    continue;
                }
                if definition.trigger_type == TriggerType::Constraint
                    && self.is_constraint_trigger_deferred(definition, txn.transaction_id())
                {
                    self.queue_deferred_constraint_trigger(
                        trigger,
                        &row.gate,
                        &row.old,
                        &row.new,
                        txn.transaction_id(),
                    );
                    continue;
                }
                if !Self::trigger_when(trigger, &row.gate, row.old.as_ref(), row.new.as_ref())? {
                    continue;
                }
                self.fire_trigger(trigger, &row.gate, row.old.as_ref(), row.new.as_ref(), txn)?;
            }
        }
        for gate in &frame.after_statements {
            for trigger in &gate.set.triggers {
                let definition = &trigger.definition;
                if definition.timing == TriggerTiming::After
                    && definition.for_each == TriggerFor::Statement
                    && fires(definition, gate.op, &gate.updated)
                {
                    if definition.referencing.is_empty() {
                        self.fire_trigger(trigger, gate, None, None, txn)?;
                    } else {
                        let mut bindings = Vec::with_capacity(definition.referencing.len());
                        for tt in &definition.referencing {
                            match tt {
                                TransitionTable::OldTable { alias } => {
                                    let tuples: Vec<Tuple> = frame
                                        .after_rows
                                        .iter()
                                        .filter(|r| Arc::ptr_eq(&r.gate, gate))
                                        .filter_map(|r| r.old.clone())
                                        .collect();
                                    bindings.push((alias.to_ascii_lowercase(), Arc::clone(&gate.schema), tuples));
                                }
                                TransitionTable::NewTable { alias } => {
                                    let tuples: Vec<Tuple> = frame
                                        .after_rows
                                        .iter()
                                        .filter(|r| Arc::ptr_eq(&r.gate, gate))
                                        .filter_map(|r| r.new.clone())
                                        .collect();
                                    bindings.push((alias.to_ascii_lowercase(), Arc::clone(&gate.schema), tuples));
                                }
                            }
                        }
                        let _tt_guard = TransitionTableGuard::enter(bindings);
                        self.fire_trigger(trigger, gate, None, None, txn)?;
                    }
                }
            }
        }
        Ok(out)
    }

    /// The triggers of `table` for one statement of kind `op`; fires its
    /// BEFORE STATEMENT triggers. `None`: no enabled trigger of the table
    /// fires for this statement.
    /// Open statement-level trigger guard for a partitioned parent DML fan-out.
    /// Fires parent `BEFORE STATEMENT` triggers once, records transition rows
    /// across all child partitions, and fires parent `AFTER STATEMENT` once.
    pub(crate) fn open_partition_statement_gate(
        &self,
        parent_table: &str,
        op: TriggerOp,
        updated: &[String],
        schema: &Schema,
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<PartitionStatementGateGuard>> {
        let Some(set) = self.trigger_registry.firing_triggers(parent_table) else {
            return Ok(None);
        };
        let mut before_stmt = false;
        let mut after_stmt = false;
        for trigger in &set.triggers {
            let def = &trigger.definition;
            if def.for_each == TriggerFor::Statement && fires(def, op, updated) {
                match def.timing {
                    TriggerTiming::Before => before_stmt = true,
                    TriggerTiming::After => after_stmt = true,
                    _ => {}
                }
            }
        }
        if !(before_stmt || after_stmt) {
            return Ok(None);
        }
        let framed = FRAMES.with(|frames| frames.borrow().last().map(|f| f.armed));
        let (Some(true), Some(txn)) = (framed, txn) else {
            return Ok(None);
        };
        let inner = Arc::new(GateInner {
            table: parent_table.to_string(),
            schema: Arc::new(schema.clone()),
            op,
            updated: updated.to_vec(),
            set,
            statement_only: true,
        });
        if before_stmt {
            for trigger in &inner.set.triggers {
                let def = &trigger.definition;
                if def.timing == TriggerTiming::Before
                    && def.for_each == TriggerFor::Statement
                    && fires(def, op, updated)
                {
                    self.fire_trigger(trigger, &inner, None, None, txn)?;
                }
            }
        }
        if after_stmt {
            FRAMES.with(|frames| {
                if let Some(frame) = frames.borrow_mut().last_mut() {
                    frame.after_statements.push(Arc::clone(&inner));
                }
            });
        }
        let prev = PARTITION_STATEMENT_GATE.with(|g| g.replace(Some(inner)));
        Ok(Some(PartitionStatementGateGuard(prev)))
    }

    /// Fire a partitioned parent's `BEFORE INSERT FOR EACH ROW` triggers before routing.
    /// Returns `Ok(None)` if no such trigger exists; `Ok(Some(true))` to proceed (with `row` mutated);
    /// `Ok(Some(false))` if a trigger returned `NULL` (skip row).
    pub(crate) fn fire_partition_before_insert_row(
        &self,
        parent_table: &str,
        schema: &Schema,
        row: &mut Tuple,
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<bool>> {
        let Some(gate) = self.before_row_gate(parent_table, schema, TriggerOp::Insert) else {
            return Ok(None);
        };
        let Some(txn) = txn else {
            return Err(route_error(parent_table, "the statement has no transaction to run them in"));
        };
        let keep = self.trigger_before_row(&gate, None, Some(row), txn)?;
        Ok(Some(keep))
    }

    /// Does a BEFORE ROW trigger of `table` fire for `op` (not an UPDATE, which may be `OF`
    /// some columns)?
    pub(crate) fn table_fires_before_row(&self, table: &str, op: TriggerOp) -> bool {
        self.trigger_registry
            .firing_triggers(table)
            .is_some_and(|set| fires_before_row(&set, op))
    }

    /// Those triggers, for [`Self::trigger_before_row`] and nothing else: the rows are not
    /// changed by a statement on `table` itself. `None`: there are none.
    pub(crate) fn before_row_gate(&self, table: &str, schema: &Schema, op: TriggerOp) -> Option<TriggerGate> {
        let set = self.trigger_registry.firing_triggers(table)?;
        if !fires_before_row(&set, op) {
            return None;
        }
        Some(TriggerGate {
            inner: Arc::new(GateInner {
                table: table.to_string(),
                schema: Arc::new(schema.clone()),
                op,
                updated: Vec::new(),
                set,
                statement_only: false,
            }),
            before_row: true,
            after_row: false,
        })
    }

    /// Clone a single row trigger `(parent_table, trigger_name)` onto `child_table`
    /// and record its `meta:parttrig:<child>:name` link in the active DDL journal/batch.
    pub(crate) fn clone_row_trigger_to_partition(
        &self,
        parent_table: &str,
        trigger_name: &str,
        child_table: &str,
    ) -> Result<()> {
        let Some(parent_def) = self.trigger_registry.get_trigger(parent_table, trigger_name)? else {
            return Ok(());
        };
        if parent_def.for_each != TriggerFor::Row {
            return Ok(());
        }
        if self.trigger_registry.get_trigger(child_table, trigger_name)?.is_some() {
            return Ok(());
        }
        let mut child_def = parent_def.clone();
        child_def.table_name = child_table.to_string();
        let exec_info = self.trigger_registry.exec_info(parent_table, trigger_name);
        let recipe = self.storage.catalog().load_trigger_row_mutation(parent_table, trigger_name)?;
        let registry = Arc::clone(&self.trigger_registry);
        let mut ddl = storage::DdlBatch::new(&self.storage);
        registry.register_trigger(child_def.clone())?;
        if let Some(info) = &exec_info {
            registry.register_exec(child_table, trigger_name, (**info).clone());
        }
        if let Some(r) = &recipe {
            registry.register_row_mutation(child_table, trigger_name, r.clone());
        }
        {
            let undo = Arc::clone(&registry);
            let ct = child_table.to_string();
            let tn = trigger_name.to_string();
            ddl.on_abort_engine(move |_| {
                let _ = undo.drop_trigger(&ct, &tn);
                undo.drop_row_mutation(&ct, &tn);
            });
        }
        self.storage.catalog().stage_trigger(&child_def, recipe.as_ref(), &mut ddl)?;
        if let Some(info) = &exec_info {
            storage::Catalog::stage_trigger_exec(child_table, trigger_name, info, &mut ddl)?;
        }
        crate::storage::partition_catalog::stage_trigger_parent(
            child_table,
            trigger_name,
            parent_table,
            trigger_name,
            &mut ddl,
        )?;
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// Clone all `FOR EACH ROW` triggers of `parent_table` (and ancestors) onto `child_table`.
    pub(crate) fn inherit_row_triggers_to_partition(&self, parent_table: &str, child_table: &str) -> Result<()> {
        for def in self.trigger_registry.get_triggers_for_table(parent_table)? {
            if def.for_each == TriggerFor::Row {
                self.clone_row_trigger_to_partition(parent_table, &def.name, child_table)?;
            }
        }
        Ok(())
    }

    /// Remove every inherited row trigger on `child_table` linked to `parent_table`.
    pub(crate) fn detach_inherited_triggers_from_partition(&self, parent_table: &str, child_table: &str) -> Result<()> {
        let links = crate::storage::partition_catalog::triggers_on_child_from_parent(
            &self.storage,
            child_table,
            parent_table,
        )?;
        for (ct, tn) in links {
            self.drop_single_inherited_trigger(&ct, &tn)?;
        }
        Ok(())
    }

    /// Drop one trigger `(table, trigger_name)` and its `meta:parttrig:` link inside the active DDL batch/journal.
    pub(crate) fn drop_single_inherited_trigger(&self, table: &str, trigger_name: &str) -> Result<()> {
        let existing = self.trigger_registry.get_trigger(table, trigger_name)?;
        let existing_exec = self.trigger_registry.exec_info(table, trigger_name);
        let existing_recipe = self.storage.catalog().load_trigger_row_mutation(table, trigger_name)?;
        let mut ddl = storage::DdlBatch::new(&self.storage);
        storage::Catalog::stage_trigger_drop(table, trigger_name, &mut ddl);
        crate::storage::partition_catalog::stage_trigger_parent_delete(table, trigger_name, &mut ddl);
        let registry = Arc::clone(&self.trigger_registry);
        let ct_c = table.to_string();
        let tn_c = trigger_name.to_string();
        if ddl.is_journalled() {
            let _ = registry.drop_trigger(table, trigger_name);
            registry.drop_row_mutation(table, trigger_name);
            ddl.on_abort_engine(move |_| {
                if let Some(old) = existing {
                    let _ = registry.register_trigger(old);
                }
                if let Some(exec) = existing_exec {
                    registry.register_exec(&ct_c, &tn_c, (*exec).clone());
                }
                if let Some(recipe) = existing_recipe {
                    registry.register_row_mutation(&ct_c, &tn_c, recipe);
                }
            });
        } else {
            ddl.on_commit_engine(move |_| {
                let _ = registry.drop_trigger(&ct_c, &tn_c);
                registry.drop_row_mutation(&ct_c, &tn_c);
            });
        }
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    pub(crate) fn trigger_statement(
        &self,
        table: &str,
        op: TriggerOp,
        updated: &[String],
        schema: &Schema,
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<TriggerGate>> {
        let parent_stmt_active = PARTITION_STATEMENT_GATE.with(|g| g.borrow().is_some());
        let Some(set) = self.trigger_registry.firing_triggers(table) else {
            if let Some(parent_gate) = PARTITION_STATEMENT_GATE.with(|g| g.borrow().clone()) {
                return Ok(Some(TriggerGate {
                    inner: parent_gate,
                    before_row: false,
                    after_row: true,
                }));
            }
            return Ok(None);
        };
        let mut before_row = false;
        let mut after_row = false;
        let mut before_statement = false;
        let mut after_statement = false;
        for trigger in &set.triggers {
            let definition = &trigger.definition;
            if !fires(definition, op, updated) {
                continue;
            }
            match (&definition.timing, &definition.for_each) {
                (TriggerTiming::Before, TriggerFor::Row) => before_row = true,
                (TriggerTiming::After, TriggerFor::Row) => after_row = true,
                (TriggerTiming::Before, TriggerFor::Statement) if !parent_stmt_active => before_statement = true,
                (TriggerTiming::After, TriggerFor::Statement) if !parent_stmt_active => {
                    after_statement = true;
                    if !definition.referencing.is_empty() {
                        after_row = true;
                    }
                }
                _ => {}
            }
        }
        if parent_stmt_active {
            // Child row triggers still run; ensure after_row captures rows for parent transition tables.
            after_row = true;
        }
        if !(before_row || after_row || before_statement || after_statement) {
            return Ok(None);
        }
        // A statement that began before the database had any trigger does not
        // fire one created while it ran.
        let framed = FRAMES.with(|frames| frames.borrow().last().map(|frame| frame.armed));
        match framed {
            Some(true) => {}
            Some(false) => return Ok(None),
            None => return Err(route_error(table, "it does not run as a statement")),
        }
        let Some(txn) = txn else {
            return Err(route_error(table, "the statement has no transaction to run them in"));
        };
        let inner = Arc::new(GateInner {
            table: table.to_string(),
            schema: Arc::new(schema.clone()),
            op,
            updated: updated.to_vec(),
            set,
            statement_only: false,
        });
        if before_statement {
            for trigger in &inner.set.triggers {
                let definition = &trigger.definition;
                if definition.timing == TriggerTiming::Before
                    && definition.for_each == TriggerFor::Statement
                    && fires(definition, op, updated)
                {
                    self.fire_trigger(trigger, &inner, None, None, txn)?;
                }
            }
        }
        if after_statement {
            FRAMES.with(|frames| {
                if let Some(frame) = frames.borrow_mut().last_mut() {
                    frame.after_statements.push(Arc::clone(&inner));
                }
            });
        }
        Ok(Some(TriggerGate {
            inner,
            before_row,
            after_row,
        }))
    }

    /// Queue an inserted row for the AFTER INSERT row triggers, as it was
    /// stored: with the key the write filled in.
    pub(crate) fn trigger_after_insert(
        &self,
        gate: Option<&TriggerGate>,
        table: &str,
        schema: &Schema,
        tuple: &Tuple,
        row_id: u64,
    ) -> Result<()> {
        let Some(gate) = gate.filter(|g| g.after_row) else {
            return Ok(());
        };
        let mut stored = tuple.clone();
        for (value, column) in stored.values.iter_mut().zip(&schema.columns) {
            if column.primary_key && matches!(value, Value::Null) {
                *value = crate::pk_autofill_value(&self.storage, table, &schema.columns, column, row_id)?;
            }
        }
        stored.row_id = Some(row_id);
        gate.after_row(None, Some(&stored));
        Ok(())
    }

    /// [`Self::trigger_after_insert`] for rows staged as a chunk: `pending`
    /// holds them in the order of `ids`.
    pub(crate) fn trigger_after_insert_chunk(
        &self,
        gate: Option<&TriggerGate>,
        table: &str,
        schema: &Schema,
        pending: &mut Vec<Tuple>,
        ids: &[u64],
    ) -> Result<()> {
        for (tuple, row_id) in pending.drain(..).zip(ids) {
            self.trigger_after_insert(gate, table, schema, &tuple, *row_id)?;
        }
        Ok(())
    }

    /// Fire the row triggers of a child table for one row a foreign-key
    /// action deletes (`new` is `None`) or updates. `false`: a BEFORE trigger
    /// returned NULL and the action leaves this row alone, as in PostgreSQL.
    /// The child's statement-level triggers are not fired by an action.
    pub(crate) fn trigger_fk_child_row(
        &self,
        txn: &storage::Transaction,
        table: &str,
        schema: &Schema,
        fk_columns: &[String],
        old: &Tuple,
        new: Option<&mut Tuple>,
    ) -> Result<bool> {
        let Some(set) = self.trigger_registry.firing_triggers(table) else {
            return Ok(true);
        };
        let (op, updated) = if new.is_some() {
            (TriggerOp::Update, fk_columns.to_vec())
        } else {
            (TriggerOp::Delete, Vec::new())
        };
        let row_trigger = |timing: TriggerTiming| {
            set.triggers.iter().any(|t| {
                t.definition.timing == timing
                    && t.definition.for_each == TriggerFor::Row
                    && fires(&t.definition, op, &updated)
            })
        };
        let gate = TriggerGate {
            before_row: row_trigger(TriggerTiming::Before),
            after_row: row_trigger(TriggerTiming::After),
            inner: Arc::new(GateInner {
                table: table.to_string(),
                schema: Arc::new(schema.clone()),
                op,
                updated,
                set,
                statement_only: false,
            }),
        };
        if !(gate.before_row || gate.after_row) {
            return Ok(true);
        }
        if FRAMES.with(|frames| frames.borrow().is_empty()) {
            return Err(route_error(table, "a foreign-key action outside a statement"));
        }
        match new {
            Some(new) => {
                if !self.trigger_before_row(&gate, Some(old), Some(&mut *new), txn)? {
                    return Ok(false);
                }
                gate.after_row(Some(old), Some(new));
            }
            None => {
                if !self.trigger_before_row(&gate, Some(old), None, txn)? {
                    return Ok(false);
                }
                gate.after_row(Some(old), None);
            }
        }
        Ok(true)
    }

    /// Does `table` have an enabled trigger that runs a function? One atomic
    /// load when the database has none.
    #[inline]
    pub(crate) fn table_fires_triggers(&self, table: &str) -> bool {
        self.trigger_registry.firing_triggers(table).is_some()
    }

    /// Refuse a write route that cannot fire `table`'s triggers for `op`.
    pub(crate) fn refuse_route_past_triggers(&self, table: &str, op: TriggerOp, route: &str) -> Result<()> {
        let Some(set) = self.trigger_registry.firing_triggers(table) else {
            return Ok(());
        };
        let any_update = |definition: &TriggerDefinition| {
            op == TriggerOp::Update && definition.events.iter().any(|e| matches!(e, TriggerEvent::Update(_)))
        };
        if set
            .triggers
            .iter()
            .any(|t| fires(&t.definition, op, &[]) || any_update(&t.definition))
        {
            return Err(route_error(table, route));
        }
        Ok(())
    }

    /// Fire the BEFORE ROW triggers for one row. `new` is the row about to be
    /// written (INSERT, UPDATE) and takes what the functions return; `false`
    /// means a function returned NULL and the row is skipped.
    pub(crate) fn trigger_before_row(
        &self,
        gate: &TriggerGate,
        old: Option<&Tuple>,
        mut new: Option<&mut Tuple>,
        txn: &storage::Transaction,
    ) -> Result<bool> {
        if !gate.before_row {
            return Ok(true);
        }
        if gate.inner.op == TriggerOp::Insert && SUPPRESS_CHILD_BEFORE_INSERT.with(Cell::get) {
            return Ok(true);
        }
        let inner = &gate.inner;
        for trigger in &inner.set.triggers {
            let definition = &trigger.definition;
            if definition.timing != TriggerTiming::Before
                || definition.for_each != TriggerFor::Row
                || !fires(definition, inner.op, &inner.updated)
                || !Self::trigger_when(trigger, inner, old, new.as_deref())?
            {
                continue;
            }
            match self.fire_trigger(trigger, inner, old, new.as_deref(), txn)? {
                TriggerReturn::Null => return Ok(false),
                TriggerReturn::New(mut values, assigned) => {
                    let Some(row) = new.as_deref_mut() else {
                        continue;
                    };
                    let evaluator = crate::sql::Evaluator::new(Arc::new(Schema { columns: vec![] }));
                    for ((value, column), assigned) in values.iter_mut().zip(&inner.schema.columns).zip(&assigned) {
                        if *assigned && !matches!(value, Value::Null) {
                            *value = evaluator.cast_value(std::mem::replace(value, Value::Null), &column.data_type)?;
                        }
                    }
                    row.values = values;
                }
                TriggerReturn::Old => match (inner.op, old, new.as_deref_mut()) {
                    (TriggerOp::Update, Some(old), Some(row)) => row.values = old.values.clone(),
                    (TriggerOp::Delete, _, _) => {}
                    _ => {
                        return Err(Error::query_execution(format!(
                            "record \"old\" {RECORD_NOT_ASSIGNED_MARKER}: trigger \"{}\" returned OLD for an INSERT",
                            definition.name
                        )))
                    }
                },
            }
        }
        // A stored generated column follows the row the BEFORE UPDATE triggers
        // left (PostgreSQL computes it after them). The UPDATE plan assigned it
        // from the SET list; the INSERT arms recompute it themselves after this
        // call.
        if inner.op == TriggerOp::Update {
            if let Some(row) = new.as_deref_mut() {
                crate::generated_columns::recompute_row(&inner.schema, row)?;
            }
        }
        Ok(true)
    }

    fn trigger_when(
        trigger: &FiringTrigger,
        gate: &GateInner,
        old: Option<&Tuple>,
        new: Option<&Tuple>,
    ) -> Result<bool> {
        let Some(condition) = &trigger.definition.when_condition else {
            return Ok(true);
        };
        let context = match (old, new) {
            (Some(old), Some(new)) => TriggerRowContext::for_update(old.clone(), new.clone()),
            (None, Some(new)) => TriggerRowContext::for_insert(new.clone()),
            (Some(old), None) => TriggerRowContext::for_delete(old.clone()),
            (None, None) => return Ok(true),
        };
        context
            .evaluate_when_condition(condition, Arc::clone(&gate.schema))
            .map_err(|e| {
                Error::query_execution(format!(
                    "the WHEN condition of trigger \"{}\" failed: {e}",
                    trigger.definition.name
                ))
            })
    }

    /// Run one trigger's function for one firing, on `txn`.
    fn fire_trigger(
        &self,
        trigger: &FiringTrigger,
        gate: &GateInner,
        old: Option<&Tuple>,
        new: Option<&Tuple>,
        txn: &storage::Transaction,
    ) -> Result<TriggerReturn> {
        let definition = &trigger.definition;
        let _nesting = NestingGuard::enter(&definition.name)?;
        let block = self.trigger_block(&trigger.exec, &definition.name)?;
        let (table_schema, table_name) = crate::sql::Planner::split_schema_key(&gate.table);
        let row_level = definition.for_each == TriggerFor::Row;
        let when_str = match definition.timing {
            TriggerTiming::Before => "BEFORE",
            TriggerTiming::After => "AFTER",
            TriggerTiming::InsteadOf => "INSTEAD OF",
        };
        let level_str = if row_level { "ROW" } else { "STATEMENT" };
        let fn_target = trigger.exec.function.as_deref().unwrap_or("<inline>");
        let span = crate::sql::procedural::trace::TraceSpanGuard::enter(|| {
            format!(
                "-> FIRE TRIGGER {} ({} {} FOR EACH {} ON {}) -> {}()",
                definition.name,
                when_str,
                gate.op.as_str(),
                level_str,
                gate.table,
                fn_target
            )
        });
        let call = TriggerCall {
            trigger_name: &definition.name,
            table_name: &table_name,
            table_schema: &table_schema,
            op: gate.op,
            when: when_str,
            level: level_str,
            args: &trigger.exec.args,
            schema: &gate.schema,
            new: new.filter(|_| row_level).map(|t| t.values.clone()),
            old: old.filter(|_| row_level).map(|t| t.values.clone()),
            implicit_return: trigger.exec.inline.is_some(),
        };
        // Inside an embedded BEGIN the caller (the text entry point, a params
        // arm, or the statement frame) holds the global transaction slot while
        // the function runs: its statements run on `txn` and must not go for
        // the slot again.
        let _slot_held = self.global_txn_visible().then(crate::GlobalTxnLockMarker::set);
        let _forbid_txn = crate::sql::procedural::runtime::forbid_txn_control();
        // Spec R5.6: a trigger function may run anything a procedure body may.
        storage::layout_epochs::note_side_effect("a trigger function ran");
        let mut run_sql = |sql: &str| self.execute_routine_body_in_transaction(sql, txn);
        let mut notice = |level: &str, message: &str| {
            match level {
                "WARNING" => tracing::warn!("[RAISE WARNING] {}", message),
                "DEBUG" | "LOG" => tracing::debug!("[RAISE {}] {}", level, message),
                _ => tracing::info!("[RAISE {}] {}", level, message),
            }
            if matches!(level, "WARNING" | "NOTICE" | "INFO") {
                if let Some(state) = crate::session_scoped_state_tls() {
                    state.push_notice(SessionNotice {
                        severity: level.to_string(),
                        code: if level == "WARNING" { "01000" } else { "00000" }.to_string(),
                        message: message.to_string(),
                    });
                }
            }
        };
        let _user_code = crate::user_code::UserCode::starts();
        let res = trigger_exec::run_trigger_function(
            &block,
            call,
            self.function_registry.procedural_limits(),
            &mut run_sql,
            &mut notice,
        )
        .map_err(|e| match e {
            Error::QueryExecution(message) if !message.contains("trigger \"") => Error::QueryExecution(format!(
                "{message} (trigger \"{}\" on table \"{}\")",
                definition.name, gate.table
            )),
            other => other,
        });
        if let Some(s) = span {
            s.finish(|us| match &res {
                Ok(ret) => format!(
                    "<- EXIT TRIGGER {} => {} ({us} us)",
                    definition.name,
                    crate::sql::procedural::trace::summarize_trigger_return(ret, &gate.schema)
                ),
                Err(err) => format!("!! ERROR TRIGGER {}: {err} ({us} us)", definition.name),
            });
        }
        res
    }

    /// The parsed body a trigger runs: its inline body, or its function's as
    /// that function is defined now (so a replaced function takes effect and
    /// a dropped one is reported).
    fn trigger_block(&self, exec: &TriggerExecInfo, trigger: &str) -> Result<Arc<ProceduralBlock>> {
        if let Some(inline) = &exec.inline {
            return block_for(&inline.block);
        }
        let Some(name) = exec.function.as_deref() else {
            return Err(Error::query_execution(format!(
                "trigger \"{trigger}\" has no function recorded; re-create it"
            )));
        };
        let Some(function) = self.function_registry.get_function(name) else {
            self.function_registry.function_exists_checked(name)?;
            return Err(Error::query_execution(format!(
                "function {name}{TRIGGER_FUNCTION_MISSING_MARKER} (trigger \"{trigger}\" runs it)"
            )));
        };
        Self::require_trigger_language(&function.language, name)?;
        block_for(&function.body)
    }

    fn require_trigger_language(language: &str, function: &str) -> Result<()> {
        if language.eq_ignore_ascii_case("plpgsql") {
            return Ok(());
        }
        Err(Error::query_execution(format!(
            "function {function}() is written in LANGUAGE {language}; a trigger function in a language other \
             than plpgsql: this {TRIGGER_UNSUPPORTED_MARKER}"
        )))
    }

    // ------------------------------------------------------------------ DDL

    /// `CREATE [OR REPLACE] TRIGGER` for a statement that went through
    /// `trigger_syntax::preprocess` (every statement the parser sees does).
    fn is_constraint_trigger_deferred(&self, definition: &TriggerDefinition, txn_id: u64) -> bool {
        if !definition.is_deferrable() {
            return false;
        }
        if !has_pending_or_overridden_constraint_triggers() {
            return definition.is_initially_deferred();
        }
        let key = (self.storage.instance_id(), crate::session_backend_pid_tls());
        let guard = deferred_states().read();
        if let Some(state) = guard.get(&key) {
            if state.txn_id == txn_id {
                return state
                    .named_overrides
                    .get(&definition.name.to_ascii_lowercase())
                    .copied()
                    .or(state.all_override)
                    .unwrap_or(definition.is_initially_deferred());
            }
        }
        definition.is_initially_deferred()
    }

    fn queue_deferred_constraint_trigger(
        &self,
        trigger: &FiringTrigger,
        gate: &Arc<GateInner>,
        old: &Option<Tuple>,
        new: &Option<Tuple>,
        txn_id: u64,
    ) {
        let key = (self.storage.instance_id(), crate::session_backend_pid_tls());
        let mut guard = deferred_states().write();
        let state = guard.entry(key).or_default();
        if state.txn_id != txn_id {
            *state = TxnConstraintTriggerState {
                txn_id,
                ..TxnConstraintTriggerState::default()
            };
        }
        state.pending.push(PendingConstraintTrigger {
            trigger: trigger.clone(),
            gate: Arc::clone(gate),
            old: old.clone(),
            new: new.clone(),
        });
        recompute_deferred_constraint_count(&guard);
    }

    pub(crate) fn resolve_table_or_view_schema(&self, target_name: &str) -> Result<(String, Schema, bool)> {
        let catalog = self.storage.catalog();
        if let Ok(schema) = catalog.get_table_schema(target_name) {
            return Ok((target_name.to_string(), schema, false));
        }
        let view_catalog = self.storage.view_catalog();
        if let Ok(view) = view_catalog.get_view(target_name) {
            return Ok((target_name.to_string(), view.schema, true));
        }
        if let Some((_, bare)) = target_name.rsplit_once('.') {
            if let Ok(view) = view_catalog.get_view(bare) {
                return Ok((bare.to_string(), view.schema, true));
            }
        }
        let schema = catalog.get_table_schema(target_name)?;
        Ok((target_name.to_string(), schema, false))
    }

    pub(crate) fn execute_view_instead_of_dml(
        &self,
        plan: &crate::sql::LogicalPlan,
        params: &[Value],
        txn: &storage::Transaction,
    ) -> Result<(u64, Option<(Arc<Schema>, Vec<Tuple>)>)> {
        use crate::sql::logical_plan::LogicalPlan;

        let (raw_target, op, updated) = match plan {
            LogicalPlan::Insert { table_name, .. } | LogicalPlan::InsertSelect { table_name, .. } => {
                (table_name.as_str(), TriggerOp::Insert, Vec::new())
            }
            LogicalPlan::Update {
                table_name,
                assignments,
                ..
            } => (
                table_name.as_str(),
                TriggerOp::Update,
                assignments.iter().map(|(c, _)| c.clone()).collect(),
            ),
            LogicalPlan::Delete { table_name, .. } => (table_name.as_str(), TriggerOp::Delete, Vec::new()),
            other => {
                return Err(Error::internal(format!(
                    "execute_view_instead_of_dml called with non-DML plan: {other:?}"
                )));
            }
        };

        let (view_key, view_schema, is_view) = self.resolve_table_or_view_schema(raw_target)?;
        if !is_view {
            return Err(Error::internal(format!(
                "execute_view_instead_of_dml called on base table \"{view_key}\""
            )));
        }

        let op_verb = match op {
            TriggerOp::Insert => "insert into",
            TriggerOp::Update => "update",
            TriggerOp::Delete => "delete from",
            TriggerOp::Truncate => "truncate",
        };
        let set = self
            .trigger_registry
            .firing_triggers(&view_key)
            .filter(|s| {
                s.triggers.iter().any(|t| {
                    t.definition.timing == TriggerTiming::InsteadOf
                        && t.definition.for_each == TriggerFor::Row
                        && fires(&t.definition, op, &updated)
                })
            })
            .ok_or_else(|| Error::sql_state("55000", format!("cannot {op_verb} view \"{view_key}\"")))?;

        let returning_items = match plan {
            LogicalPlan::Insert { returning, .. }
            | LogicalPlan::InsertSelect { returning, .. }
            | LogicalPlan::Update { returning, .. }
            | LogicalPlan::Delete { returning, .. } => returning,
            _ => unreachable!(),
        };
        let returning_proj = returning_items
            .as_ref()
            .map(|items| crate::sql::returning::ReturningProjection::bind_with_parameters(&view_schema, items, params))
            .transpose()?;

        let framed = FRAMES.with(|frames| frames.borrow().last().map(|f| f.armed));
        let _frame_guard = match framed {
            Some(true) => None,
            _ => Some(FrameGuard::open(true)),
        };

        let inner = Arc::new(GateInner {
            table: view_key.clone(),
            schema: Arc::new(view_schema.clone()),
            op,
            updated: updated.clone(),
            set: Arc::clone(&set),
            statement_only: false,
        });

        for trigger in &set.triggers {
            let d = &trigger.definition;
            if d.timing == TriggerTiming::Before && d.for_each == TriggerFor::Statement && fires(d, op, &updated) {
                self.fire_trigger(trigger, &inner, None, None, txn)?;
            }
        }

        let coerce_row = |mut vals: Vec<Value>| -> Vec<Value> {
            for (idx, col) in view_schema.columns.iter().enumerate() {
                if let Some(slot) = vals.get_mut(idx) {
                    if !matches!(slot, Value::Null) {
                        if let Some(coerced) =
                            crate::sql::executor::coerce_literal_to_column_type(slot.clone(), &col.data_type)
                        {
                            *slot = coerced;
                        }
                    }
                }
            }
            vals
        };

        let mut candidates: Vec<(Option<Tuple>, Option<Tuple>)> = Vec::new();
        match plan {
            LogicalPlan::Insert { columns, values, .. } => {
                let eval =
                    crate::sql::Evaluator::with_parameters(Arc::new(Schema { columns: Vec::new() }), params.to_vec());
                let empty = Tuple::new(Vec::new());
                let target_indices: Vec<usize> = match columns {
                    Some(cols) => cols
                        .iter()
                        .map(|c| {
                            view_schema.get_column_index(c).ok_or_else(|| {
                                Error::sql_state(
                                    "42703",
                                    format!("column \"{c}\" of relation \"{view_key}\" does not exist"),
                                )
                            })
                        })
                        .collect::<Result<Vec<_>>>()?,
                    None => (0..view_schema.columns.len()).collect(),
                };
                for expr_row in values {
                    let mut row_vals = vec![Value::Null; view_schema.columns.len()];
                    for (pos, expr) in expr_row.iter().enumerate() {
                        let Some(&col_idx) = target_indices.get(pos) else {
                            return Err(Error::sql_state(
                                "42601",
                                "INSERT has more expressions than target columns",
                            ));
                        };
                        let val = if matches!(expr, crate::sql::LogicalExpr::DefaultValue) {
                            Value::Null
                        } else {
                            eval.evaluate(expr, &empty)?
                        };
                        row_vals[col_idx] = val;
                    }
                    candidates.push((None, Some(Tuple::new(coerce_row(row_vals)))));
                }
            }
            LogicalPlan::InsertSelect { columns, source, .. } => {
                let source_rows = crate::sql::Executor::with_storage(&self.storage)
                    .with_transaction(txn)
                    .with_parameters(params.to_vec())
                    .execute(source)?;
                let target_indices: Vec<usize> = match columns {
                    Some(cols) => cols
                        .iter()
                        .map(|c| {
                            view_schema.get_column_index(c).ok_or_else(|| {
                                Error::sql_state(
                                    "42703",
                                    format!("column \"{c}\" of relation \"{view_key}\" does not exist"),
                                )
                            })
                        })
                        .collect::<Result<Vec<_>>>()?,
                    None => (0..view_schema.columns.len()).collect(),
                };
                for src in source_rows {
                    let mut row_vals = vec![Value::Null; view_schema.columns.len()];
                    for (pos, val) in src.values.into_iter().enumerate() {
                        if let Some(&col_idx) = target_indices.get(pos) {
                            row_vals[col_idx] = val;
                        }
                    }
                    candidates.push((None, Some(Tuple::new(coerce_row(row_vals)))));
                }
            }
            LogicalPlan::Update {
                assignments, selection, ..
            } => {
                let scan_sql = format!("SELECT * FROM \"{}\"", view_key.replace('"', "\"\""));
                let stmt = crate::sql::Parser::new().parse_one(&scan_sql)?;
                let view_plan = crate::sql::Planner::with_catalog(&self.storage.catalog())
                    .with_sql(scan_sql)
                    .statement_to_plan_unchecked(stmt)?;
                let view_rows = crate::sql::Executor::with_storage(&self.storage)
                    .with_transaction(txn)
                    .execute(&view_plan)?;
                let eval_schema = Arc::new(view_schema.clone().with_source_table_name(&view_key));
                let eval = crate::sql::Evaluator::with_parameters(eval_schema, params.to_vec());
                let col_indices: Vec<(usize, &crate::sql::LogicalExpr)> = assignments
                    .iter()
                    .map(|(col_name, expr)| {
                        let bare = col_name.rsplit('.').next().unwrap_or(col_name);
                        let idx = view_schema.get_column_index(bare).ok_or_else(|| {
                            Error::sql_state(
                                "42703",
                                format!("column \"{col_name}\" of relation \"{view_key}\" does not exist"),
                            )
                        })?;
                        Ok((idx, expr))
                    })
                    .collect::<Result<Vec<_>>>()?;
                for old_tuple in view_rows {
                    if let Some(pred) = selection {
                        if !matches!(eval.evaluate(pred, &old_tuple)?, Value::Boolean(true)) {
                            continue;
                        }
                    }
                    let mut new_vals = old_tuple.values.clone();
                    for &(col_idx, expr) in &col_indices {
                        let val = if matches!(expr, crate::sql::LogicalExpr::DefaultValue) {
                            Value::Null
                        } else {
                            eval.evaluate(expr, &old_tuple)?
                        };
                        new_vals[col_idx] = val;
                    }
                    candidates.push((Some(old_tuple), Some(Tuple::new(coerce_row(new_vals)))));
                }
            }
            LogicalPlan::Delete { selection, .. } => {
                let scan_sql = format!("SELECT * FROM \"{}\"", view_key.replace('"', "\"\""));
                let stmt = crate::sql::Parser::new().parse_one(&scan_sql)?;
                let view_plan = crate::sql::Planner::with_catalog(&self.storage.catalog())
                    .with_sql(scan_sql)
                    .statement_to_plan_unchecked(stmt)?;
                let view_rows = crate::sql::Executor::with_storage(&self.storage)
                    .with_transaction(txn)
                    .execute(&view_plan)?;
                let eval_schema = Arc::new(view_schema.clone().with_source_table_name(&view_key));
                let eval = crate::sql::Evaluator::with_parameters(eval_schema, params.to_vec());
                for old_tuple in view_rows {
                    if let Some(pred) = selection {
                        if !matches!(eval.evaluate(pred, &old_tuple)?, Value::Boolean(true)) {
                            continue;
                        }
                    }
                    candidates.push((Some(old_tuple), None));
                }
            }
            _ => unreachable!(),
        }

        let mut affected: u64 = 0;
        let mut projected_rows: Vec<Tuple> = Vec::new();
        for (old_opt, mut new_opt) in candidates {
            let mut proceed = true;
            for trigger in &set.triggers {
                let d = &trigger.definition;
                if d.timing != TriggerTiming::InsteadOf || d.for_each != TriggerFor::Row || !fires(d, op, &updated) {
                    continue;
                }
                match self.fire_trigger(trigger, &inner, old_opt.as_ref(), new_opt.as_ref(), txn)? {
                    TriggerReturn::Null => {
                        proceed = false;
                        break;
                    }
                    TriggerReturn::New(mut values, _) => {
                        if let Some(row) = new_opt.as_mut() {
                            values.truncate(inner.schema.columns.len());
                            while values.len() < inner.schema.columns.len() {
                                values.push(Value::Null);
                            }
                            row.values = values;
                        }
                    }
                    TriggerReturn::Old => {
                        if op == TriggerOp::Update {
                            if let (Some(old), Some(row)) = (&old_opt, new_opt.as_mut()) {
                                row.values = old.values.clone();
                            }
                        }
                    }
                }
            }
            if !proceed {
                continue;
            }
            affected += 1;
            if let Some(ref proj) = returning_proj {
                let src_tuple = new_opt
                    .as_ref()
                    .or(old_opt.as_ref())
                    .ok_or_else(|| Error::internal("missing RETURNING tuple on view INSTEAD OF DML"))?;
                projected_rows.push(proj.project(src_tuple)?);
            }
        }

        for trigger in &set.triggers {
            let d = &trigger.definition;
            if d.timing == TriggerTiming::After && d.for_each == TriggerFor::Statement && fires(d, op, &updated) {
                self.fire_trigger(trigger, &inner, None, None, txn)?;
            }
        }

        Ok((
            affected,
            returning_proj.map(|proj| (Arc::new(proj.schema()), projected_rows)),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_trigger_with_target(
        &self,
        name: &str,
        table_name: &str,
        timing: &TriggerTiming,
        events: &[TriggerEvent],
        for_each: &TriggerFor,
        when_condition: &Option<Box<crate::sql::LogicalExpr>>,
        referencing: &[crate::sql::logical_plan::TransitionTable],
        characteristics: &crate::sql::TriggerCharacteristics,
        trigger_type: &TriggerType,
        from_constraint: &Option<String>,
        target: TriggerTarget,
    ) -> Result<u64> {
        let (canonical_table, schema, is_view) = self.resolve_table_or_view_schema(table_name)?;
        let table_name = canonical_table.as_str();

        if characteristics.initially_deferred && !characteristics.deferrable {
            return Err(Error::sql_state(
                "42601",
                format!("CREATE TRIGGER \"{name}\": trigger cannot be NOT DEFERRABLE and INITIALLY DEFERRED"),
            ));
        }
        if (characteristics.deferrable || characteristics.initially_deferred)
            && !matches!(trigger_type, TriggerType::Constraint)
        {
            return Err(Error::sql_state(
                "42601",
                format!("CREATE TRIGGER \"{name}\": non-constraint trigger cannot be DEFERRABLE"),
            ));
        }
        if matches!(timing, TriggerTiming::InsteadOf) {
            if !is_view {
                return Err(Error::sql_state(
                    "42809",
                    format!("\"{table_name}\" is a table — cannot have INSTEAD OF triggers"),
                ));
            }
            if !matches!(for_each, TriggerFor::Row) {
                return Err(Error::sql_state(
                    "42P17",
                    format!("INSTEAD OF trigger \"{name}\" must be FOR EACH ROW"),
                ));
            }
            if when_condition.is_some() {
                return Err(Error::sql_state(
                    "42P17",
                    format!("INSTEAD OF trigger \"{name}\" cannot have a WHEN condition"),
                ));
            }
            if !referencing.is_empty() {
                return Err(Error::sql_state(
                    "42P17",
                    format!("INSTEAD OF trigger \"{name}\" cannot have transition tables"),
                ));
            }
            if matches!(trigger_type, TriggerType::Constraint) {
                return Err(Error::sql_state(
                    "42P17",
                    format!("CONSTRAINT trigger \"{name}\" cannot be INSTEAD OF"),
                ));
            }
            if events.iter().any(|e| matches!(e, TriggerEvent::Truncate)) {
                return Err(Error::sql_state(
                    "42P17",
                    format!("views cannot have TRUNCATE triggers"),
                ));
            }
        } else if is_view {
            if matches!(for_each, TriggerFor::Row) {
                return Err(Error::sql_state(
                    "42809",
                    format!("\"{table_name}\" is a view — BEFORE/AFTER FOR EACH ROW triggers are not allowed on views"),
                ));
            }
            if !referencing.is_empty() {
                return Err(Error::sql_state(
                    "42P17",
                    format!("triggers on views cannot have transition tables"),
                ));
            }
            if matches!(trigger_type, TriggerType::Constraint) {
                return Err(Error::sql_state(
                    "42809",
                    format!("\"{table_name}\" is a view — constraint triggers are only valid on tables"),
                ));
            }
            if events.iter().any(|e| matches!(e, TriggerEvent::Truncate)) {
                return Err(Error::sql_state(
                    "42P17",
                    format!("views cannot have TRUNCATE triggers"),
                ));
            }
        }
        if matches!(trigger_type, TriggerType::Constraint) {
            if !matches!(timing, TriggerTiming::After) || !matches!(for_each, TriggerFor::Row) {
                return Err(Error::sql_state(
                    "42P17",
                    format!("CONSTRAINT trigger \"{name}\" must be AFTER ... FOR EACH ROW"),
                ));
            }
            if !referencing.is_empty() {
                return Err(Error::sql_state(
                    "42P17",
                    format!("CONSTRAINT trigger \"{name}\" cannot have transition tables"),
                ));
            }
        }
        if !referencing.is_empty() {
            if !matches!(timing, TriggerTiming::After) || !matches!(for_each, TriggerFor::Statement) {
                return Err(Error::sql_state(
                    "42P17",
                    format!("REFERENCING transition tables are only valid for AFTER ... FOR EACH STATEMENT triggers"),
                ));
            }
            if events.iter().any(|e| matches!(e, TriggerEvent::Truncate)) {
                return Err(Error::sql_state(
                    "42P17",
                    format!("TRUNCATE triggers cannot have transition tables"),
                ));
            }
        }
        if let Some(condition) = when_condition {
            if matches!(for_each, TriggerFor::Statement) {
                let text = format!("{condition:?}");
                if text.contains("NEW") || text.contains("OLD") || text.contains("Column") {
                    return Err(Error::query_execution(format!(
                        "CREATE TRIGGER \"{name}\": a WHEN condition that reads the row on a statement-level trigger: this {TRIGGER_UNSUPPORTED_MARKER}, and a trigger that would never fire is not created"
                    )));
                }
            }
        }
        if let Some(condition) = when_condition {
            // PostgreSQL (42P17): a WHEN condition cannot reference a row the
            // trigger's events do not have.
            let text = format!("{condition:?}").to_ascii_lowercase();
            let reads = |record: &str| text.contains(&format!("table: some(\"{record}\")"));
            if events.iter().any(|e| matches!(e, TriggerEvent::Delete)) && reads("new") {
                return Err(Error::query_execution(format!(
                    "CREATE TRIGGER \"{name}\": {WHEN_CANNOT_REFERENCE} NEW values: a DELETE trigger has no NEW row"
                )));
            }
            if events.iter().any(|e| matches!(e, TriggerEvent::Insert)) && reads("old") {
                return Err(Error::query_execution(format!(
                    "CREATE TRIGGER \"{name}\": {WHEN_CANNOT_REFERENCE} OLD values: an INSERT trigger has no OLD row"
                )));
            }
        }
        for event in events {
            if let TriggerEvent::Update(Some(columns)) = event {
                for column in columns {
                    if !schema.columns.iter().any(|c| c.name.eq_ignore_ascii_case(column)) {
                        return Err(Error::query_execution(format!(
                            "column \"{column}\" of relation \"{table_name}\" does not exist"
                        )));
                    }
                }
            }
        }

        let when_source = target.when.clone().filter(|_| when_condition.is_some());
        let info = if target.function == INLINE_TRIGGER_FUNCTION {
            let mut args = target.args.into_iter();
            let (Some(dialect), Some(source), Some(block)) = (args.next(), args.next(), args.next()) else {
                return Err(Error::internal("inline trigger body is incomplete"));
            };
            trigger_exec::prepare_block(&block)?;
            TriggerExecInfo {
                function: None,
                args: Vec::new(),
                inline: Some(InlineTriggerBody { dialect, source, block }),
                when_source,
            }
        } else {
            let function = target.function.to_lowercase();
            if !self.function_registry.function_exists_checked(&function)? {
                return Err(Error::query_execution(format!(
                    "function {function}{TRIGGER_FUNCTION_MISSING_MARKER}"
                )));
            }
            if let Some(stored) = self.function_registry.get_function(&function) {
                Self::require_trigger_language(&stored.language, &function)?;
                trigger_exec::prepare_block(&stored.body)?;
            }
            TriggerExecInfo {
                function: Some(function),
                args: target.args,
                inline: None,
                when_source,
            }
        };

        storage::ddl_journal::refuse_rows_of_renamed(table_name)?;
        let (existing, existing_exec) = (
            self.trigger_registry.get_trigger(table_name, name)?,
            self.trigger_registry.exec_info(table_name, name),
        );
        if existing.is_some() {
            if target.if_not_exists {
                return Ok(0);
            }
            if !target.or_replace {
                return Err(Error::query_execution(format!(
                    "Trigger '{}' already exists on table '{}'",
                    name, table_name
                )));
            }
        }

        let definition = TriggerDefinition {
            name: name.to_string(),
            table_name: table_name.to_string(),
            timing: timing.clone(),
            events: events.to_vec(),
            for_each: for_each.clone(),
            when_condition: when_condition.clone(),
            body: Vec::new(),
            enabled: true,
            created_at: Self::routine_created_at_millis(),
            referencing: referencing.to_vec(),
            characteristics: characteristics.clone(),
            trigger_type: trigger_type.clone(),
            from_constraint: from_constraint.clone(),
        };

        let registry = std::sync::Arc::clone(&self.trigger_registry);
        let mut ddl = storage::DdlBatch::new(&self.storage);
        let had_existing = existing.is_some();
        if had_existing {
            // OR REPLACE: the old trigger (and a rewrite recipe an older build
            // left for it) goes in the same write group the new one arrives in.
            storage::Catalog::stage_trigger_drop(table_name, name, &mut ddl);
        }
        if !ddl.is_journalled() {
            if had_existing {
                registry.drop_trigger(table_name, name)?;
                registry.drop_row_mutation(table_name, name);
            }
            registry.register_trigger(definition.clone())?;
            registry.register_exec(table_name, name, info.clone());
            let table = table_name.to_string();
            let trigger = name.to_string();
            let undo_registry = std::sync::Arc::clone(&registry);
            ddl.on_abort_engine(move |_| {
                let _ = undo_registry.drop_trigger(&table, &trigger);
                if let Some(old) = existing {
                    let _ = undo_registry.register_trigger(old);
                    if let Some(exec) = existing_exec {
                        undo_registry.register_exec(&table, &trigger, (*exec).clone());
                    }
                }
            });
        }
        self.storage.catalog().stage_trigger(&definition, None, &mut ddl)?;
        storage::Catalog::stage_trigger_exec(table_name, name, &info, &mut ddl)?;
        ddl.commit()?.wait_replicated();
        Ok(0)
    }

    /// The table `DROP TRIGGER name` (no `ON`) means: `Ok(None)` when no
    /// table has the trigger and IF EXISTS was given.
    #[allow(clippy::option_option)] // outer: a table was found; inner: the statement's own `ON table`
    pub(crate) fn trigger_drop_table(
        &self,
        name: &str,
        table: &Option<String>,
        if_exists: bool,
    ) -> Result<Option<Option<String>>> {
        match table {
            Some(given) if given == ANY_TABLE || given.ends_with(&format!(".{ANY_TABLE}")) => {
                let mut tables: Vec<String> = self
                    .trigger_registry
                    .list_all_triggers()?
                    .into_iter()
                    .filter(|t| t.name == name)
                    .map(|t| t.table_name)
                    .collect();
                tables.sort();
                match (tables.len(), tables.pop()) {
                    (1, Some(table)) => Ok(Some(Some(table))),
                    (0, _) if if_exists => Ok(None),
                    (0, _) => Err(Error::query_execution(format!("Trigger '{name}' does not exist"))),
                    _ => Err(Error::query_execution(format!(
                        "trigger name \"{name}\" is used on more than one table; name the table: DROP TRIGGER {name} \
                         ON <table>"
                    ))),
                }
            }
            other => Ok(Some(other.clone())),
        }
    }

    /// The triggers that run `function`, as `(table, trigger)`.
    fn triggers_running(&self, function: &str) -> Vec<(String, String)> {
        let function = function.to_lowercase();
        let mut found: Vec<(String, String)> = self
            .trigger_registry
            .list_exec()
            .into_iter()
            .filter(|(_, _, info)| info.function.as_deref() == Some(function.as_str()))
            .map(|(table, trigger, _)| (table, trigger))
            .collect();
        found.sort();
        found
    }

    /// `DROP FUNCTION`: a function a trigger runs is not dropped (2BP01)
    /// unless CASCADE was given, which drops those triggers first. Returns
    /// the function's name as written.
    pub(crate) fn admit_drop_function(&self, planned_name: &str) -> Result<String> {
        let (name, cascade) = decode_drop_function(planned_name);
        if !self.trigger_registry.has_exec_triggers() {
            return Ok(name);
        }
        let dependents = self.triggers_running(&name);
        if dependents.is_empty() {
            return Ok(name);
        }
        if !cascade {
            let list: Vec<String> = dependents
                .iter()
                .map(|(table, trigger)| format!("trigger \"{trigger}\" on table \"{table}\""))
                .collect();
            return Err(Error::query_execution(format!(
                "function {name}() {TRIGGER_DEPENDS_MARKER}: {} runs it. Drop the trigger first, or use DROP \
                 FUNCTION {name} CASCADE to drop it too",
                list.join(", ")
            )));
        }
        storage::ddl_journal::run_atomic_ddl(&self.storage, || {
            for (table, trigger) in dependents {
                if self.trigger_registry.get_trigger(&table, &trigger)?.is_some() {
                    self.execute_drop_trigger_plan(&trigger, &Some(table), true)?;
                }
            }
            Ok(())
        })?;
        Ok(name)
    }

    /// `ALTER TABLE … ENABLE | DISABLE TRIGGER` and `ALTER TRIGGER … RENAME`.
    pub(crate) fn execute_trigger_admin(&self, args: &[crate::sql::LogicalExpr]) -> Result<u64> {
        let text = |index: usize| -> String {
            match args.get(index) {
                Some(crate::sql::LogicalExpr::Literal(Value::String(s))) => s.clone(),
                _ => String::new(),
            }
        };
        let (action, given_table, name, to) = (text(0), text(1), text(2), text(3));
        let (table, _, _) = self
            .resolve_table_or_view_schema(&given_table)
            .map_err(|_| Error::query_execution(format!("relation \"{given_table}\" does not exist")))?;
        let registry = &self.trigger_registry;
        let catalog = self.storage.catalog();
        let missing =
            |name: &str| Error::query_execution(format!("trigger \"{name}\" for table \"{table}\" does not exist"));
        match action.as_str() {
            "enable" | "disable" => {
                let enabled = action == "enable";
                let targets: Vec<TriggerDefinition> = if name == "*" {
                    registry.get_triggers_for_table(&table)?
                } else {
                    vec![registry.get_trigger(&table, &name)?.ok_or_else(|| missing(&name))?]
                };
                let mut ddl = storage::DdlBatch::new(&self.storage);
                let mut changed = Vec::new();
                for mut definition in targets {
                    if definition.enabled == enabled {
                        continue;
                    }
                    definition.enabled = enabled;
                    catalog.stage_trigger(&definition, None, &mut ddl)?;
                    changed.push(definition);
                }
                if changed.is_empty() {
                    return Ok(0);
                }
                if !ddl.is_journalled() {
                    let commit_registry = std::sync::Arc::clone(&self.trigger_registry);
                    ddl.on_commit_engine(move |_| {
                        for definition in changed {
                            let _ = commit_registry.replace_trigger(definition);
                        }
                    });
                }
                ddl.commit()?.wait_replicated();
                Ok(0)
            }
            "rename" => {
                let mut definition = registry.get_trigger(&table, &name)?.ok_or_else(|| missing(&name))?;
                if registry.get_trigger(&table, &to)?.is_some() {
                    return Err(Error::query_execution(format!(
                        "Trigger '{}' already exists on table '{}'",
                        to, table
                    )));
                }
                let exec = registry.exec_info(&table, &name);
                let recipe = catalog.load_trigger_row_mutation(&table, &name)?;
                definition.name = to.clone();
                let mut ddl = storage::DdlBatch::new(&self.storage);
                storage::Catalog::stage_trigger_drop(&table, &name, &mut ddl);
                catalog.stage_trigger(&definition, recipe.as_ref(), &mut ddl)?;
                if let Some(exec) = &exec {
                    storage::Catalog::stage_trigger_exec(&table, &to, exec, &mut ddl)?;
                }
                if !ddl.is_journalled() {
                    let table_for_commit = table.clone();
                    let commit_registry = std::sync::Arc::clone(&self.trigger_registry);
                    ddl.on_commit_engine(move |_| {
                        let _ = commit_registry.drop_trigger(&table_for_commit, &name);
                        commit_registry.drop_row_mutation(&table_for_commit, &name);
                        let _ = commit_registry.register_trigger(definition);
                        if let Some(exec) = exec {
                            commit_registry.register_exec(&table_for_commit, &to, (*exec).clone());
                        }
                        if let Some(recipe) = recipe {
                            commit_registry.register_row_mutation(&table_for_commit, &to, recipe);
                        }
                    });
                }
                ddl.commit()?.wait_replicated();
                Ok(0)
            }
            other => Err(Error::internal(format!(
                "unknown trigger administration action '{other}'"
            ))),
        }
    }

    // ------------------------------------------------------------- loading

    /// Load what each trigger runs, after the definitions are registered, and
    /// name the triggers an older build created without that record.
    pub(crate) fn load_trigger_exec_records(&self) {
        let registry = &self.trigger_registry;
        match self.storage.catalog().load_all_trigger_exec() {
            Ok(records) => {
                for (table, trigger, info) in records {
                    if matches!(registry.get_trigger(&table, &trigger), Ok(Some(_))) {
                        self.reread_when_condition(&table, &trigger, &info);
                        registry.register_exec(&table, &trigger, info);
                    }
                }
            }
            Err(e) => tracing::warn!("failed to restore what the triggers run: {}", e),
        }
        let converted = self.convert_legacy_triggers();
        if !converted.is_empty() {
            let list: Vec<String> = converted
                .iter()
                .map(|(table, trigger, function)| format!("{trigger} on {table} (runs {function}())"))
                .collect();
            tracing::warn!(
                "{} trigger(s) created by an older build were converted: the row rewrite each one stored is what \
                 exactly one function of this database does, and the trigger now runs that function: {}",
                converted.len(),
                list.join("; ")
            );
        }
        let legacy = self.legacy_triggers();
        if !legacy.is_empty() {
            let list: Vec<String> = legacy
                .iter()
                .map(|(table, trigger, recipe)| {
                    format!(
                        "{trigger} on {table} ({})",
                        if *recipe {
                            "keeps its BEFORE INSERT row rewrite"
                        } else {
                            "does not fire"
                        }
                    )
                })
                .collect();
            tracing::warn!(
                "{} trigger(s) were created by an older build that did not record the function they run: {}. They \
                 behave exactly as before the upgrade. Re-create each one (CREATE OR REPLACE TRIGGER … EXECUTE \
                 FUNCTION …) to make it run its function",
                legacy.len(),
                list.join("; ")
            );
        }
    }

    /// A trigger's definition holds its `WHEN` condition as it was understood
    /// when the trigger was created. Versions before 5.5.1 read
    /// `a IS DISTINCT FROM b AND c` as `a IS DISTINCT FROM (b AND c)`: such a
    /// condition is read again from its text. The stored definition stays.
    fn reread_when_condition(&self, table: &str, name: &str, info: &TriggerExecInfo) {
        let Some(text) = info
            .when_source
            .as_deref()
            .filter(|text| crate::sql::pg_dialect::reads_anew(text))
        else {
            return;
        };
        let registry = &self.trigger_registry;
        if !matches!(registry.get_trigger(table, name), Ok(Some(definition)) if definition.when_condition.is_some()) {
            return;
        }
        let catalog = self.storage.catalog();
        let condition = crate::sql::Planner::with_catalog(&catalog).parse_scalar_expr_sql(text);
        match condition {
            Ok(condition) => registry.set_when_condition(table, name, condition),
            Err(e) => tracing::warn!(
                "the WHEN condition of trigger '{}' on '{}' could not be read again ({}): IS DISTINCT FROM in it \
                 still takes in the AND or OR that follows. Drop the trigger and create it again",
                name,
                table,
                e
            ),
        }
    }

    /// Convert the triggers of an older build whose function can be
    /// identified; returns them as `(table, trigger, function)`.
    ///
    /// An older build stored, for a BEFORE INSERT row trigger, the row rewrite
    /// it had compiled from the function, and not the function's name. Such a
    /// trigger is converted when exactly one function of the database compiles
    /// to that same rewrite today: the trigger then does what it did, by
    /// running the function. Not converted, and left exactly as it was: a
    /// trigger whose function was replaced or dropped since (no function gives
    /// its rewrite), one whose rewrite two functions give, one with further
    /// events or a WHEN condition (the stored rewrite never covered those), and
    /// every trigger on a physical standby (it follows its primary).
    fn convert_legacy_triggers(&self) -> Vec<(String, String, String)> {
        let registry = &self.trigger_registry;
        if self.storage.is_physical_standby() || !registry.has_any_row_mutation() {
            return Vec::new();
        }
        let catalog = self.storage.catalog();
        let mut converted = Vec::new();
        let mut definitions = registry.list_all_triggers().unwrap_or_default();
        definitions.sort_by(|a, b| (&a.table_name, &a.name).cmp(&(&b.table_name, &b.name)));
        for definition in definitions {
            let (table, name) = (&definition.table_name, &definition.name);
            if registry.exec_info(table, name).is_some()
                || definition.timing != TriggerTiming::Before
                || definition.for_each != TriggerFor::Row
                || !matches!(definition.events.as_slice(), [TriggerEvent::Insert])
                || definition.when_condition.is_some()
                || !definition.enabled
            {
                continue;
            }
            let Ok(Some(recipe)) = catalog.load_trigger_row_mutation(table, name) else {
                continue;
            };
            let Some(function) = self.function_of_recipe(&definition, &recipe) else {
                continue;
            };
            let info = TriggerExecInfo {
                function: Some(function.clone()),
                args: Vec::new(),
                inline: None,
                when_source: None,
            };
            let mut ddl = storage::DdlBatch::new(&self.storage);
            if let Err(e) = storage::Catalog::stage_trigger_exec(table, name, &info, &mut ddl) {
                tracing::warn!("trigger '{}' on '{}' was not converted: {}", name, table, e);
                continue;
            }
            match ddl.commit() {
                Ok(write) => {
                    write.wait_replicated();
                    registry.drop_row_mutation(table, name);
                    registry.register_exec(table, name, info);
                    converted.push((table.clone(), name.clone(), function));
                }
                // A database that cannot be written (opened read-only) keeps the trigger as it is.
                Err(e) => tracing::debug!("trigger '{}' on '{}' was not converted: {}", name, table, e),
            }
        }
        converted
    }

    /// The one function whose body compiles to `recipe`, if there is exactly one.
    fn function_of_recipe(
        &self,
        definition: &TriggerDefinition,
        recipe: &crate::sql::triggers::TriggerRowMutation,
    ) -> Option<String> {
        let image = |assignments: &[(String, crate::sql::LogicalExpr)], returns_null: bool| {
            serde_json::to_string(&(assignments, returns_null)).ok()
        };
        let wanted = image(&recipe.assignments, recipe.returns_null)?;
        let mut names = self.function_registry.list_functions();
        names.sort();
        let mut found: Option<String> = None;
        for name in names {
            let Some(function) = self.function_registry.get_function(&name) else {
                continue;
            };
            if !function.language.eq_ignore_ascii_case("plpgsql")
                || !function.params.is_empty()
                || trigger_exec::prepare_block(&function.body).is_err()
            {
                continue;
            }
            let Some(candidate) = self.build_trigger_row_mutation(&name, &definition.events) else {
                continue;
            };
            if image(&candidate.assignments, candidate.returns_null).as_deref() == Some(wanted.as_str()) {
                if found.is_some() {
                    return None;
                }
                found = Some(name.to_lowercase());
            }
        }
        found
    }

    // ---------------------------------------------------------------- dumps

    /// The statements that recreate the triggers and the functions they run
    /// (functions first), and one line for each trigger a dump cannot carry.
    pub(crate) fn trigger_dump(&self) -> Result<(Vec<crate::storage::dump::TriggerDump>, Vec<String>)> {
        use crate::storage::dump::sql_text::quote_table_name;
        use crate::storage::dump::TriggerDump;

        let registry = &self.trigger_registry;
        let mut definitions = registry.list_all_triggers()?;
        definitions.sort_by(|a, b| (&a.table_name, &a.name).cmp(&(&b.table_name, &b.name)));
        let mut not_carried = Vec::new();
        let mut functions: std::collections::BTreeMap<String, std::result::Result<String, String>> =
            std::collections::BTreeMap::new();
        let mut triggers = Vec::new();
        let mut disabled = Vec::new();
        for definition in &definitions {
            let (table, name) = (&definition.table_name, &definition.name);
            let Some(exec) = registry.exec_info(table, name) else {
                not_carried.push(format!(
                    "trigger {name} on {table}: created by an older build that did not record its function; \
                     re-create it after the restore"
                ));
                continue;
            };
            if let Some(function) = &exec.function {
                let ddl = functions
                    .entry(function.clone())
                    .or_insert_with(|| self.trigger_function_ddl(function));
                if let Err(reason) = ddl {
                    not_carried.push(format!("trigger {name} on {table}: {reason}"));
                    continue;
                }
            }
            match Self::trigger_ddl(definition, &exec) {
                Ok(statement) => triggers.push(TriggerDump {
                    statement,
                    inline_body: exec.inline.is_some(),
                    trigger: Some((table.clone(), name.clone())),
                }),
                Err(reason) => {
                    not_carried.push(format!("trigger {name} on {table}: {reason}"));
                    continue;
                }
            }
            if !definition.enabled {
                disabled.push(TriggerDump {
                    statement: format!(
                        "ALTER TABLE {} DISABLE TRIGGER {}",
                        quote_table_name(table),
                        plain_or_quoted(name)
                    ),
                    inline_body: exec.inline.is_some(),
                    trigger: Some((table.clone(), name.clone())),
                });
            }
        }
        let mut statements: Vec<TriggerDump> = functions
            .into_values()
            .filter_map(std::result::Result::ok)
            .map(|statement| TriggerDump {
                statement,
                inline_body: false,
                trigger: None,
            })
            .collect();
        statements.extend(triggers);
        // Once every trigger is there: that of a partition may come with one of the table
        // above it, whose statement is further down.
        statements.extend(disabled);
        Ok((statements, not_carried))
    }

    /// `CREATE OR REPLACE FUNCTION f() RETURNS TRIGGER …` for a function a
    /// trigger runs, or why a dump cannot carry it.
    fn trigger_function_ddl(&self, function: &str) -> std::result::Result<String, String> {
        let Some(stored) = self.function_registry.get_function(function) else {
            return Err(format!("its function {function}() does not exist"));
        };
        if !stored.params.is_empty() {
            return Err(format!("its function {function}() is declared with parameters"));
        }
        if !stored.language.eq_ignore_ascii_case("plpgsql") {
            return Err(format!(
                "its function {function}() is written in LANGUAGE {}",
                stored.language
            ));
        }
        let mut tag = "$$".to_string();
        let mut n = 0usize;
        while stored.body.contains(&tag) {
            n += 1;
            tag = format!("$trigger_fn{n}$");
        }
        // CREATE FUNCTION keeps the quotes of a quoted name as part of the name,
        // so only a plain name reads back as the function the trigger records.
        if plain_or_quoted(function) != function {
            return Err(format!(
                "the name of its function \"{function}\" is not a plain lower-case identifier"
            ));
        }
        Ok(format!(
            "CREATE OR REPLACE FUNCTION {function}() RETURNS TRIGGER AS {tag}{}{tag} LANGUAGE plpgsql",
            stored.body
        ))
    }

    /// `CREATE TRIGGER …` as this build reads it back, or why a dump cannot
    /// carry the trigger.
    fn trigger_ddl(definition: &TriggerDefinition, exec: &TriggerExecInfo) -> std::result::Result<String, String> {
        use crate::storage::dump::sql_text::{quote_ident, quote_table_name};
        let timing = match definition.timing {
            TriggerTiming::Before => "BEFORE",
            TriggerTiming::After => "AFTER",
            TriggerTiming::InsteadOf => return Err("INSTEAD OF triggers are not carried".to_string()),
        };
        let events: Vec<String> = definition
            .events
            .iter()
            .map(|event| match event {
                TriggerEvent::Insert => "INSERT".to_string(),
                TriggerEvent::Delete => "DELETE".to_string(),
                TriggerEvent::Truncate => "TRUNCATE".to_string(),
                TriggerEvent::Update(None) => "UPDATE".to_string(),
                TriggerEvent::Update(Some(columns)) => format!(
                    "UPDATE OF {}",
                    columns.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", ")
                ),
            })
            .collect();
        let mut out = format!(
            "CREATE TRIGGER {} {timing} {} ON {} FOR EACH {}",
            plain_or_quoted(&definition.name),
            events.join(" OR "),
            quote_table_name(&definition.table_name),
            if definition.for_each == TriggerFor::Row {
                "ROW"
            } else {
                "STATEMENT"
            }
        );
        if definition.when_condition.is_some() {
            let Some(when) = &exec.when_source else {
                return Err("its WHEN condition was not recorded as text".to_string());
            };
            out.push_str(" WHEN (");
            out.push_str(when);
            out.push(')');
        }
        match (&exec.inline, &exec.function) {
            (Some(inline), _) => {
                out.push(' ');
                out.push_str(inline.source.trim().trim_end_matches(';').trim_end());
            }
            (None, Some(function)) => {
                let args: Vec<String> = exec
                    .args
                    .iter()
                    .map(|arg| format!("'{}'", arg.replace('\'', "''")))
                    .collect();
                out.push_str(" EXECUTE FUNCTION ");
                out.push_str(&plain_or_quoted(function));
                out.push('(');
                out.push_str(&args.join(", "));
                out.push(')');
            }
            (None, None) => return Err("what it runs was not recorded".to_string()),
        }
        Ok(out)
    }

    /// Triggers without a record of what they run, as `(table, trigger, has a
    /// rewrite recipe)`.
    pub(crate) fn legacy_triggers(&self) -> Vec<(String, String, bool)> {
        let registry = &self.trigger_registry;
        let mut out: Vec<(String, String, bool)> = registry
            .list_all_triggers()
            .unwrap_or_default()
            .into_iter()
            .filter(|t| registry.exec_info(&t.table_name, &t.name).is_none())
            .map(|t| {
                let recipe = self
                    .storage
                    .catalog()
                    .load_trigger_row_mutation(&t.table_name, &t.name)
                    .ok()
                    .flatten()
                    .is_some();
                (t.table_name, t.name, recipe)
            })
            .collect();
        out.sort();
        out
    }

    /// Reload what one trigger runs from the store (a physical standby after
    /// its applier changed the record).
    #[cfg_attr(not(feature = "ha-tier1"), allow(dead_code))]
    pub(crate) fn reload_trigger_exec(&self, table: &str, name: &str) {
        let registry = &self.trigger_registry;
        if !matches!(registry.get_trigger(table, name), Ok(Some(_))) {
            registry.drop_exec(table, name);
            return;
        }
        match self.storage.catalog().load_trigger_exec(table, name) {
            Ok(Some(info)) => {
                self.reread_when_condition(table, name, &info);
                registry.register_exec(table, name, info);
            }
            Ok(None) => registry.drop_exec(table, name),
            Err(e) => {
                tracing::warn!(
                    "physical standby: what trigger '{}.{}' runs could not be reloaded: {}",
                    table,
                    name,
                    e
                );
                registry.drop_exec(table, name);
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn copy_rows(specs: &[&[&str]]) -> Vec<Vec<Option<String>>> {
        specs
            .iter()
            .map(|row| row.iter().map(|field| Some((*field).to_string())).collect())
            .collect()
    }

    /// The performance guard: a table without a trigger keeps its fast paths
    /// and asks nothing of the trigger machinery, also while another table of
    /// the same database has a trigger.
    #[test]
    fn a_table_without_a_trigger_keeps_its_fast_path() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE plain (id INT PRIMARY KEY, note TEXT)")
            .unwrap();
        db.execute("CREATE TABLE watched (id INT PRIMARY KEY, note TEXT)")
            .unwrap();
        let schema = db.storage.catalog().get_table_schema("plain").unwrap();

        // No trigger anywhere: one atomic load answers, and the bulk path is taken.
        assert!(!db.trigger_registry.has_exec_triggers());
        assert!(!db.table_fires_triggers("plain"));
        let rows = copy_rows(&[&["1", "a"], &["2", "b"]]);
        assert_eq!(db.copy_bulk_insert("plain", &[], &rows).expect("fast path").unwrap(), 2);

        db.execute("CREATE FUNCTION stamp() RETURNS TRIGGER AS $$ BEGIN NEW.note := 'seen'; RETURN NEW; END $$ LANGUAGE plpgsql")
            .unwrap();
        db.execute("CREATE TRIGGER watched_stamp BEFORE INSERT ON watched FOR EACH ROW EXECUTE FUNCTION stamp()")
            .unwrap();

        // The other table has a trigger now; this one still has none.
        assert!(db.trigger_registry.has_exec_triggers());
        assert!(!db.table_fires_triggers("plain"));
        assert!(db.table_fires_triggers("watched"));
        let gate = db
            .with_trigger_statement(None, || {
                db.trigger_statement("plain", TriggerOp::Insert, &[], &schema, None)
            })
            .unwrap();
        assert!(
            gate.is_none(),
            "no gate, so no per-row work, for a table without a trigger"
        );
        let rows = copy_rows(&[&["3", "c"]]);
        assert_eq!(
            db.copy_bulk_insert("plain", &[], &rows)
                .expect("still the fast path")
                .unwrap(),
            1
        );

        // The table with a trigger leaves the bulk path, which cannot fire it:
        // the caller then writes the rows as INSERT statements, which do.
        let rows = copy_rows(&[&["1", "a"]]);
        assert!(db.copy_bulk_insert("watched", &[], &rows).is_none());
        db.execute("INSERT INTO watched VALUES (1, 'a')").unwrap();
        let stored = db.query("SELECT note FROM watched", &[]).unwrap();
        assert_eq!(stored[0].values[0], Value::String("seen".to_string()));

        // Disabled, the trigger costs the table nothing again.
        db.execute("ALTER TABLE watched DISABLE TRIGGER ALL").unwrap();
        assert!(!db.table_fires_triggers("watched"));
    }

    /// The storage-level query adapter writes rows without a database handle:
    /// it is refused for a table with an enabled insert trigger, and only then.
    #[test]
    fn the_storage_level_adapter_does_not_write_past_a_trigger() {
        use crate::protocols::{LiteQueryExecutorAdapter, QueryExecutorAdapter};
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        for sql in [
            "CREATE TABLE plain (id INT PRIMARY KEY, note TEXT)",
            "CREATE TABLE watched (id INT PRIMARY KEY, note TEXT)",
            "CREATE TABLE deleted_only (id INT PRIMARY KEY, note TEXT)",
            "CREATE FUNCTION stamp() RETURNS TRIGGER AS $$ BEGIN RETURN NEW; END $$ LANGUAGE plpgsql",
            "CREATE FUNCTION gone() RETURNS TRIGGER AS $$ BEGIN RETURN OLD; END $$ LANGUAGE plpgsql",
            "CREATE TRIGGER watched_stamp BEFORE INSERT ON watched FOR EACH ROW EXECUTE FUNCTION stamp()",
            "CREATE TRIGGER deleted_only_gone BEFORE DELETE ON deleted_only FOR EACH ROW EXECUTE FUNCTION gone()",
        ] {
            db.execute(sql).unwrap();
        }
        let adapter = LiteQueryExecutorAdapter::new(Arc::clone(&db.storage));
        adapter.execute_query("INSERT INTO plain VALUES (1, 'a')").unwrap();
        adapter
            .execute_query("INSERT INTO deleted_only VALUES (1, 'a')")
            .unwrap();
        let err = adapter
            .execute_query("INSERT INTO watched VALUES (1, 'a')")
            .expect_err("refused")
            .to_string();
        assert!(err.contains(TRIGGER_ROUTE_MARKER), "{err}");
        assert_eq!(trigger_exec::sqlstate_for_message(&err), Some("0A000"));
        let err = adapter
            .execute_query("INSERT INTO watched SELECT id, note FROM plain")
            .expect_err("refused")
            .to_string();
        assert!(err.contains(TRIGGER_ROUTE_MARKER), "{err}");
        assert_eq!(db.query("SELECT * FROM watched", &[]).unwrap().len(), 0);

        // Disabled, the trigger no longer stands in the way.
        db.execute("ALTER TABLE watched DISABLE TRIGGER ALL").unwrap();
        adapter.execute_query("INSERT INTO watched VALUES (1, 'a')").unwrap();
        assert_eq!(db.query("SELECT * FROM watched", &[]).unwrap().len(), 1);
    }

    /// A write route with no statement around it does not write past a trigger.
    #[test]
    fn a_route_without_a_statement_is_refused_for_a_table_with_a_trigger() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE watched (id INT PRIMARY KEY, note TEXT)")
            .unwrap();
        db.execute("CREATE FUNCTION stamp() RETURNS TRIGGER AS $$ BEGIN RETURN NEW; END $$ LANGUAGE plpgsql")
            .unwrap();
        db.execute("CREATE TRIGGER watched_stamp AFTER INSERT ON watched FOR EACH ROW EXECUTE FUNCTION stamp()")
            .unwrap();
        let schema = db.storage.catalog().get_table_schema("watched").unwrap();
        let err = db
            .trigger_statement("watched", TriggerOp::Insert, &[], &schema, None)
            .err()
            .expect("no frame")
            .to_string();
        assert!(err.contains(TRIGGER_ROUTE_MARKER), "{err}");
        assert_eq!(trigger_exec::sqlstate_for_message(&err), Some("0A000"));
        assert!(db
            .refuse_route_past_triggers("watched", TriggerOp::Insert, "a test route")
            .is_err());
        assert!(db
            .refuse_route_past_triggers("watched", TriggerOp::Delete, "a test route")
            .is_ok());
    }

    /// A trigger as a build before the function record created it: a
    /// definition, and for the BEFORE INSERT row form a rewrite recipe.
    fn create_legacy_trigger(db: &EmbeddedDatabase, name: &str, timing: TriggerTiming, function: &str) {
        db.execute_create_trigger_plan(
            name,
            "old_t",
            &timing,
            &[TriggerEvent::Insert],
            &TriggerFor::Row,
            &None,
            &[],
            false,
            &[],
            &crate::sql::TriggerCharacteristics::default(),
            &TriggerType::default(),
            &None,
            &Some(function.to_string()),
        )
        .unwrap();
    }

    fn notes(db: &EmbeddedDatabase) -> Vec<Value> {
        db.query("SELECT note FROM old_t ORDER BY id", &[])
            .unwrap()
            .into_iter()
            .filter_map(|row| row.values.into_iter().next())
            .collect()
    }

    /// Triggers created before the upgrade: one whose function can be
    /// identified is converted and runs it; the others behave exactly as
    /// before, also after a restart, are listed, and run their function once
    /// re-created.
    #[test]
    fn triggers_from_an_older_build_are_converted_or_keep_their_behaviour() {
        let dir = std::env::temp_dir().join(format!(
            "nano_trigger_legacy_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        {
            let db = EmbeddedDatabase::new(&dir).unwrap();
            db.execute("CREATE TABLE old_t (id INT PRIMARY KEY, note TEXT)")
                .unwrap();
            db.execute("CREATE TABLE old_log (line TEXT)").unwrap();
            db.execute("CREATE FUNCTION old_stamp() RETURNS TRIGGER AS $$ BEGIN NEW.note = 'recipe'; RETURN NEW; END $$ LANGUAGE plpgsql")
                .unwrap();
            db.execute("CREATE FUNCTION old_audit() RETURNS TRIGGER AS $$ BEGIN INSERT INTO old_log VALUES ('fired'); RETURN NEW; END $$ LANGUAGE plpgsql")
                .unwrap();
            create_legacy_trigger(&db, "old_before", TriggerTiming::Before, "old_stamp");
            create_legacy_trigger(&db, "old_after", TriggerTiming::After, "old_audit");
            assert_eq!(
                db.legacy_triggers(),
                vec![
                    ("old_t".to_string(), "old_after".to_string(), false),
                    ("old_t".to_string(), "old_before".to_string(), true),
                ]
            );
            // The older build compiled the rewrite once: replacing the function
            // afterwards did not change the trigger, and no function gives the
            // stored rewrite any more.
            db.execute("CREATE OR REPLACE FUNCTION old_stamp() RETURNS TRIGGER AS $$ BEGIN NEW.note = 'function'; RETURN NEW; END $$ LANGUAGE plpgsql")
                .unwrap();
        }
        {
            // Not identifiable: both triggers stay exactly as they were.
            let db = EmbeddedDatabase::new(&dir).unwrap();
            assert_eq!(db.legacy_triggers().len(), 2, "still listed after the restart");
            db.execute("INSERT INTO old_t VALUES (1, 'x')").unwrap();
            db.execute_params("INSERT INTO old_t VALUES (2, 'x')", &[]).unwrap();
            assert_eq!(
                notes(&db),
                vec![Value::String("recipe".into()), Value::String("recipe".into())],
                "the row rewrite still applies on both families"
            );
            assert!(
                db.query("SELECT * FROM old_log", &[]).unwrap().is_empty(),
                "the AFTER trigger did not fire before the upgrade and does not fire now"
            );
            // Two functions that give the stored rewrite: still not identified.
            db.execute("CREATE OR REPLACE FUNCTION old_stamp() RETURNS TRIGGER AS $$ BEGIN NEW.note = 'recipe'; RETURN NEW; END $$ LANGUAGE plpgsql")
                .unwrap();
            db.execute("CREATE FUNCTION old_twin() RETURNS TRIGGER AS $$ BEGIN NEW.note = 'recipe'; RETURN NEW; END $$ LANGUAGE plpgsql")
                .unwrap();
        }
        {
            let db = EmbeddedDatabase::new(&dir).unwrap();
            assert_eq!(db.legacy_triggers().len(), 2, "two candidate functions: not converted");
            db.execute("DROP FUNCTION old_twin").unwrap();
        }
        // Exactly one function gives the stored rewrite: the trigger is
        // converted, durably, and runs that function from now on.
        let db = EmbeddedDatabase::new(&dir).unwrap();
        assert_eq!(
            db.legacy_triggers(),
            vec![("old_t".to_string(), "old_after".to_string(), false)]
        );
        assert_eq!(
            db.trigger_registry
                .exec_info("old_t", "old_before")
                .and_then(|info| info.function.clone()),
            Some("old_stamp".to_string())
        );
        db.execute("INSERT INTO old_t VALUES (3, 'x')").unwrap();
        assert_eq!(notes(&db).last(), Some(&Value::String("recipe".into())));
        db.execute("CREATE OR REPLACE FUNCTION old_stamp() RETURNS TRIGGER AS $$ BEGIN NEW.note = 'function'; RETURN NEW; END $$ LANGUAGE plpgsql")
            .unwrap();
        db.execute("INSERT INTO old_t VALUES (4, 'x')").unwrap();
        assert_eq!(notes(&db).last(), Some(&Value::String("function".into())));
        let err = db.execute("DROP FUNCTION old_stamp").unwrap_err().to_string();
        assert!(err.contains(TRIGGER_DEPENDS_MARKER), "{err}");
        drop(db);

        let db = EmbeddedDatabase::new(&dir).unwrap();
        assert!(db.trigger_registry.exec_info("old_t", "old_before").is_some());
        assert!(!db.trigger_registry.has_any_row_mutation(), "the recipe is gone");
        // The trigger that cannot be converted runs its function once re-created.
        db.execute(
            "CREATE OR REPLACE TRIGGER old_after AFTER INSERT ON old_t FOR EACH ROW EXECUTE FUNCTION old_audit()",
        )
        .unwrap();
        assert_eq!(db.legacy_triggers().len(), 0);
        db.execute("INSERT INTO old_t VALUES (5, 'x')").unwrap();
        assert_eq!(notes(&db).last(), Some(&Value::String("function".into())));
        assert_eq!(db.query("SELECT * FROM old_log", &[]).unwrap().len(), 1);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A trigger created before `IS DISTINCT FROM` ended at `AND` holds the
    /// condition as it was read then; an open reads it again from its text.
    #[test]
    fn a_stored_when_condition_with_is_distinct_from_is_read_again() {
        let dir = tempfile::TempDir::new().unwrap();
        let logged = |db: &EmbeddedDatabase| db.query("SELECT id FROM seen", &[]).unwrap().len();
        {
            let db = EmbeddedDatabase::new(dir.path()).unwrap();
            for sql in [
                "CREATE TABLE acct (id INT PRIMARY KEY, tenant INT, active BOOLEAN, note TEXT)",
                "CREATE TABLE seen (id INT)",
                "INSERT INTO acct VALUES (1, 1, true, ''), (2, 2, true, '')",
                "CREATE FUNCTION log_seen() RETURNS TRIGGER LANGUAGE plpgsql AS \
                 $$ BEGIN INSERT INTO seen VALUES (NEW.id); RETURN NEW; END $$",
                "CREATE TRIGGER acct_active AFTER UPDATE ON acct FOR EACH ROW \
                 WHEN (OLD.active IS DISTINCT FROM NEW.active AND NEW.tenant = 1) EXECUTE FUNCTION log_seen()",
            ] {
                db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            }
            // What 5.5.0 stored for it.
            let catalog = db.storage.catalog();
            let mut definition = db.trigger_registry.get_trigger("acct", "acct_active").unwrap().unwrap();
            let misread = crate::sql::Planner::with_catalog(&catalog)
                .parse_scalar_expr_sql("OLD.active IS DISTINCT FROM (NEW.active AND NEW.tenant = 1)")
                .unwrap();
            definition.when_condition = Some(Box::new(misread));
            catalog.save_trigger(&definition).unwrap();
        }
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        db.execute("UPDATE acct SET note = 'x' WHERE id = 2").unwrap();
        assert_eq!(logged(&db), 0, "active is the same and the tenant is another");
        db.execute("UPDATE acct SET active = false").unwrap();
        assert_eq!(logged(&db), 1, "tenant 1 only");
    }

    #[test]
    fn update_of_fires_only_for_its_columns() {
        let definition = TriggerDefinition::new(
            "g".to_string(),
            "t".to_string(),
            TriggerTiming::Before,
            vec![TriggerEvent::Update(Some(vec!["a".to_string()])), TriggerEvent::Delete],
            TriggerFor::Row,
            None,
            vec![],
            vec![],
        );
        assert!(fires(&definition, TriggerOp::Update, &["A".to_string()]));
        assert!(!fires(&definition, TriggerOp::Update, &["b".to_string()]));
        assert!(fires(&definition, TriggerOp::Delete, &[]));
        assert!(!fires(&definition, TriggerOp::Insert, &[]));
    }
}
