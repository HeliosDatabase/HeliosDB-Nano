//! Per-transaction DDL journal (`designs/ddl-txn.md` §4).
//!
//! Stages catalog mutations (`meta:*`, `table_constraints:`, `trigger:`, `__view_metadata__`,
//! `bmeta:`, `counter:` of newly created tables), deferred at-commit generators (dropped-table
//! row purges, timestamped layout/shape records), logical-WAL entries, and `on_commit` /
//! `on_abort` publication callbacks inside an open transaction.
//!
//! Concurrent sessions reading RocksDB never block and never observe uncommitted catalog
//! entries; statements inside the owning transaction read the committed catalog overlaid
//! with this journal (`Catalog::read` / `Catalog::scan`).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;
use rocksdb::WriteBatch;

use super::catalog_history;
use super::engine::StorageEngine;
use super::keyspace::{classify, KeyClass};
use super::tde;
use super::wal::WalOperation;
use crate::{Error, Result};

/// Process-wide count of transactions holding a non-empty [`DdlJournal`].
///
/// Guards thread-local journal lookups so ordinary OLTP transactions with zero DDL pay a
/// single relaxed atomic load.
static NON_EMPTY_JOURNALS: AtomicUsize = AtomicUsize::new(0);
static PRIVATE_ART_TABLES: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static BOUND_JOURNAL: RefCell<Option<Arc<DdlJournal>>> = const { RefCell::new(None) };
}

/// Logical state staged for a single catalog key in a [`DdlJournal`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StagedCatalogOp {
    /// Decrypted logical catalog bytes to be sealed and written at commit.
    Put(Vec<u8>),
    /// Key deleted by this transaction.
    Deleted,
}

/// Deferred generator invoked during `Transaction` commit prepare once `commit_ts` is known.
pub type AtCommitGenerator = Box<dyn FnOnce(&StorageEngine, u64, &mut WriteBatch) -> Result<()> + Send + 'static>;

/// Engine-parameterized publication or undo callback captured from a journalled [`super::DdlBatch`].
pub type EngineCallback = Box<dyn FnOnce(&StorageEngine) + Send + 'static>;

/// Post-write settlement callback captured from a journalled [`super::DdlBatch`].
pub type SettleCallback = Box<dyn FnOnce(bool) + Send + 'static>;

/// One schema statement's staged record inside a [`DdlJournal`].
pub struct StatementRecord {
    pub catalog_ops: Vec<(Vec<u8>, StagedCatalogOp)>,
    pub at_commit: Vec<AtCommitGenerator>,
    pub wal_ops: Vec<WalOperation>,
    pub on_commit: Vec<EngineCallback>,
    pub on_abort: Vec<EngineCallback>,
    pub after_write: Vec<SettleCallback>,
    pub affected_tables: BTreeSet<String>,
    /// Optional row-id mask `(table, max_hidden_row_id)` set by `DROP TABLE` in a transaction.
    pub row_mask: Option<(String, u64)>,
    /// Indexes retired for this transaction by `DROP INDEX` / `DROP TABLE`.
    pub retired_indexes: Vec<String>,
    /// Sequence state `(seq_name, next_val)` seeded or restarted by this statement.
    pub sequence_seed: Option<(String, i64)>,
    /// Bytes of rewritten/staged row work charged against the transaction's DDL rewrite cap.
    pub rewrite_bytes: usize,
}

impl Default for StatementRecord {
    fn default() -> Self {
        Self {
            catalog_ops: Vec::new(),
            at_commit: Vec::new(),
            wal_ops: Vec::new(),
            on_commit: Vec::new(),
            on_abort: Vec::new(),
            after_write: Vec::new(),
            affected_tables: BTreeSet::new(),
            row_mask: None,
            retired_indexes: Vec::new(),
            sequence_seed: None,
            rewrite_bytes: 0,
        }
    }
}

struct JournalInner {
    statements: Vec<StatementRecord>,
    overlay: BTreeMap<Vec<u8>, StagedCatalogOp>,
    /// Committed plaintext bytes observed before the first mutation of each key.
    base_witnesses: HashMap<Vec<u8>, Option<Vec<u8>>>,
    touched_tables: HashSet<String>,
    row_masks: HashMap<String, u64>,
    private_art_tables: HashMap<String, String>,
    retired_indexes: HashSet<String>,
    private_sequences: HashMap<String, i64>,
    total_rewrite_bytes: usize,
    /// Table/object locks held until the end of the transaction (never released on `ROLLBACK TO`).
    held_guards: Vec<Box<dyn Send + 'static>>,
    counted_non_empty: bool,
    counted_private_art: bool,
    settled: bool,
}

impl Default for JournalInner {
    fn default() -> Self {
        Self {
            statements: Vec::new(),
            overlay: BTreeMap::new(),
            base_witnesses: HashMap::new(),
            touched_tables: HashSet::new(),
            row_masks: HashMap::new(),
            private_art_tables: HashMap::new(),
            retired_indexes: HashSet::new(),
            private_sequences: HashMap::new(),
            total_rewrite_bytes: 0,
            held_guards: Vec::new(),
            counted_non_empty: false,
            counted_private_art: false,
            settled: false,
        }
    }
}

impl JournalInner {
    fn update_non_empty_counter(&mut self) {
        let should_count = !self.statements.is_empty() && !self.settled;
        if should_count && !self.counted_non_empty {
            NON_EMPTY_JOURNALS.fetch_add(1, Ordering::Relaxed);
            self.counted_non_empty = true;
        } else if !should_count && self.counted_non_empty {
            NON_EMPTY_JOURNALS.fetch_sub(1, Ordering::Relaxed);
            self.counted_non_empty = false;
        }
        let should_count_art = !self.private_art_tables.is_empty() && !self.settled;
        if should_count_art && !self.counted_private_art {
            PRIVATE_ART_TABLES.fetch_add(1, Ordering::Relaxed);
            self.counted_private_art = true;
        } else if !should_count_art && self.counted_private_art {
            PRIVATE_ART_TABLES.fetch_sub(1, Ordering::Relaxed);
            self.counted_private_art = false;
        }
    }

    fn rebuild_derived(&mut self, txn_id: u64) {
        self.overlay.clear();
        self.touched_tables.clear();
        self.row_masks.clear();
        self.private_art_tables.clear();
        self.retired_indexes.clear();
        self.private_sequences.clear();
        self.total_rewrite_bytes = 0;

        for stmt in &self.statements {
            for (k, op) in &stmt.catalog_ops {
                self.overlay.insert(k.clone(), op.clone());
                if let Some(tbl) = table_touched_by_catalog_key(k) {
                    self.touched_tables.insert(tbl);
                }
            }
            for tbl in &stmt.affected_tables {
                self.touched_tables.insert(tbl.clone());
            }
            if let Some((tbl, max_row)) = &stmt.row_mask {
                let entry = self.row_masks.entry(tbl.clone()).or_insert(0);
                if *max_row > *entry {
                    *entry = *max_row;
                }
                self.private_art_tables.remove(tbl);
            }
            for (k, op) in &stmt.catalog_ops {
                if let Some(rest) = k.strip_prefix(b"meta:table:") {
                    if let Ok(tbl) = std::str::from_utf8(rest) {
                        if matches!(op, StagedCatalogOp::Put(_)) && self.row_masks.contains_key(tbl) {
                            self.private_art_tables
                                .insert(tbl.to_string(), format!("{tbl}\x01{txn_id}"));
                        }
                    }
                }
            }
            for idx in &stmt.retired_indexes {
                self.retired_indexes.insert(idx.clone());
            }
            if let Some((seq, next_val)) = &stmt.sequence_seed {
                self.private_sequences.insert(seq.clone(), *next_val);
            }
            self.total_rewrite_bytes = self.total_rewrite_bytes.saturating_add(stmt.rewrite_bytes);
        }
        self.update_non_empty_counter();
    }
}

impl Drop for JournalInner {
    fn drop(&mut self) {
        if self.counted_non_empty {
            NON_EMPTY_JOURNALS.fetch_sub(1, Ordering::Relaxed);
            self.counted_non_empty = false;
        }
        if self.counted_private_art {
            PRIVATE_ART_TABLES.fetch_sub(1, Ordering::Relaxed);
            self.counted_private_art = false;
        }
    }
}

/// Per-transaction DDL journal.
pub struct DdlJournal {
    txn_id: u64,
    /// Set for the journal of [`run_atomic_ddl`]: the timestamp its group commits at,
    /// taken by the first statement that needs it ([`group_timestamp`]).
    group: Option<std::sync::OnceLock<u64>>,
    inner: Mutex<JournalInner>,
}

impl DdlJournal {
    pub fn new(txn_id: u64) -> Self {
        Self {
            txn_id,
            group: None,
            inner: Mutex::new(JournalInner::default()),
        }
    }

    /// The journal of a group of statements that commits on its own.
    fn of_group() -> Self {
        Self {
            group: Some(std::sync::OnceLock::new()),
            ..Self::new(0)
        }
    }

    fn group_timestamp(&self, engine: &StorageEngine) -> Option<u64> {
        let group = self.group.as_ref()?;
        Some(*group.get_or_init(|| engine.next_commit_timestamp(false)))
    }

    #[inline]
    pub fn txn_id(&self) -> u64 {
        self.txn_id
    }

    /// Number of committed DDL statements currently recorded in this journal (used by `SAVEPOINT`).
    pub fn statement_count(&self) -> usize {
        self.inner.lock().statements.len()
    }

    /// True if at least one schema statement has been staged into this journal.
    pub fn is_empty(&self) -> bool {
        self.inner.lock().statements.is_empty()
    }

    /// Total rewrite bytes accumulated across schema statements in this transaction.
    pub fn total_rewrite_bytes(&self) -> usize {
        self.inner.lock().total_rewrite_bytes
    }

    /// Retain a lock guard (`DeclaredWriteGuard`, object lock, etc.) until the transaction ends.
    pub fn hold_guard<G: Send + 'static>(&self, guard: G) {
        self.inner.lock().held_guards.push(Box::new(guard));
    }

    /// Record a completed [`StatementRecord`] into the journal, capturing base witnesses from
    /// committed storage for any catalog key touched for the first time.
    pub fn record_statement(&self, engine: &StorageEngine, record: StatementRecord) -> Result<()> {
        let mut inner = self.inner.lock();
        for (key, op) in &record.catalog_ops {
            if !inner.base_witnesses.contains_key(key) {
                let committed = engine.get_committed_bypass_journal(key)?;
                inner.base_witnesses.insert(key.clone(), committed);
            }
            inner.overlay.insert(key.clone(), op.clone());
            if let Some(tbl) = table_touched_by_catalog_key(key) {
                inner.touched_tables.insert(tbl);
            }
        }
        for tbl in &record.affected_tables {
            inner.touched_tables.insert(tbl.clone());
        }
        if let Some((tbl, max_row)) = &record.row_mask {
            let entry = inner.row_masks.entry(tbl.clone()).or_insert(0);
            if *max_row > *entry {
                *entry = *max_row;
            }
        }
        for idx in &record.retired_indexes {
            inner.retired_indexes.insert(idx.clone());
        }
        if let Some((seq, next_val)) = &record.sequence_seed {
            inner.private_sequences.insert(seq.clone(), *next_val);
        }
        inner.total_rewrite_bytes = inner.total_rewrite_bytes.saturating_add(record.rewrite_bytes);
        inner.statements.push(record);
        inner.update_non_empty_counter();
        Ok(())
    }

    /// Read a single key through the journal overlay (`Some(Put)` / `Some(Deleted)` / `None`).
    pub fn read_overlay(&self, key: &[u8]) -> Option<StagedCatalogOp> {
        self.inner.lock().overlay.get(key).cloned()
    }

    /// Collect all overlay entries whose key starts with `prefix`.
    pub fn scan_overlay_prefix(&self, prefix: &[u8]) -> Vec<(Vec<u8>, StagedCatalogOp)> {
        let inner = self.inner.lock();
        let mut out = Vec::new();
        for (k, v) in inner.overlay.range(prefix.to_vec()..) {
            if !k.starts_with(prefix) {
                break;
            }
            out.push((k.clone(), v.clone()));
        }
        out
    }

    /// Whether `table` has uncommitted catalog mutations in this journal.
    pub fn touched_table(&self, table: &str) -> bool {
        self.inner.lock().touched_tables.contains(table)
    }

    /// Snapshot of all table names touched by DDL in this journal.
    pub fn touched_tables_snapshot(&self) -> Vec<String> {
        self.inner.lock().touched_tables.iter().cloned().collect()
    }

    /// Register a transaction-private ART table namespace for a recreated table (`DROP TABLE t; CREATE TABLE t`).
    pub fn register_private_art_table(&self, table: &str) -> String {
        let private_name = format!("{table}\x01{}", self.txn_id);
        let mut inner = self.inner.lock();
        inner.private_art_tables.insert(table.to_string(), private_name.clone());
        inner.update_non_empty_counter();
        private_name
    }

    /// Resolve `table` to its transaction-private ART namespace if recreated in this journal.
    pub fn private_art_table(&self, table: &str) -> Option<String> {
        self.inner.lock().private_art_tables.get(table).cloned()
    }

    /// Maximum store row-id hidden by a prior `DROP TABLE` in this transaction, if any.
    pub fn hidden_row_ceiling(&self, table: &str) -> Option<u64> {
        self.inner.lock().row_masks.get(table).copied()
    }

    /// Snapshot of all `(table, hidden_row_ceiling)` masks active in this journal.
    pub fn row_masks_snapshot(&self) -> HashMap<String, u64> {
        self.inner.lock().row_masks.clone()
    }

    /// Whether `index_name` was dropped in this transaction and must be ignored by it.
    pub fn is_index_retired(&self, index_name: &str) -> bool {
        self.inner.lock().retired_indexes.contains(index_name)
    }

    /// Allocate the next value from a sequence created or restarted inside this transaction.
    pub fn next_private_sequence_value(&self, seq_name: &str, increment_by: i64) -> Option<i64> {
        let mut inner = self.inner.lock();
        let state = inner.private_sequences.get_mut(seq_name)?;
        let current = *state;
        *state = current.saturating_add(increment_by);
        Some(current)
    }

    /// Roll back statements recorded after `savepoint_mark`, running their `on_abort` callbacks
    /// in reverse order while keeping acquired table/object locks (`Q8`).
    pub fn rollback_to_savepoint(&self, engine: &StorageEngine, savepoint_mark: usize) {
        let popped = {
            let mut inner = self.inner.lock();
            if savepoint_mark >= inner.statements.len() {
                return;
            }
            let tail = inner.statements.split_off(savepoint_mark);
            inner.rebuild_derived(self.txn_id);
            tail
        };

        for mut stmt in popped.into_iter().rev() {
            for settle in std::mem::take(&mut stmt.after_write) {
                settle(false);
            }
            for undo in stmt.on_abort.into_iter().rev() {
                undo(engine);
            }
        }
    }

    /// Validate that every catalog key in `base_witnesses` still holds the same committed
    /// bytes in storage (`40001` serialization backstop, §4.3 step 1).
    pub fn validate(&self, engine: &StorageEngine) -> Result<()> {
        let inner = self.inner.lock();
        for (key, expected) in &inner.base_witnesses {
            let current = engine.get_committed_bypass_journal(key)?;
            if &current != expected {
                let obj = String::from_utf8_lossy(key).into_owned();
                return Err(Error::SerializationFailure {
                    kind: crate::error::SerializationKind::ConcurrentUpdate,
                    reason: "concurrent_ddl_catalog_change",
                    table: table_touched_by_catalog_key(key),
                    key: Some(obj),
                });
            }
        }
        Ok(())
    }

    /// Stage all deferred generators, final overlay keys, private sequence states, and
    /// `cath:` catalog-history records into `batch` ahead of the transaction's row writes,
    /// returning the ordered schema `WalOperation` entries (§4.3 step 2).
    pub fn prepare_commit(
        &self,
        engine: &StorageEngine,
        commit_ts: u64,
        batch: &mut WriteBatch,
    ) -> Result<Vec<WalOperation>> {
        let mut inner = self.inner.lock();
        let mut wal_ops = Vec::new();
        let mut generators = Vec::new();
        for stmt in &mut inner.statements {
            generators.append(&mut stmt.at_commit);
            wal_ops.extend(stmt.wal_ops.iter().cloned());
        }

        // Run at-commit generators in statement order (e.g. dropped-table data deletes, layout cuts).
        let overlay_snapshot = inner.overlay.clone();
        let base_snapshot = inner.base_witnesses.clone();
        let private_seqs = inner.private_sequences.clone();
        drop(inner);

        for gen in generators {
            gen(engine, commit_ts, batch)?;
        }

        // Stage final catalog overlay keys and `cath:` history records.
        for (key, op) in &overlay_snapshot {
            let prev = base_snapshot.get(key).cloned().flatten();
            match op {
                StagedCatalogOp::Put(plain) => {
                    let sealed = tde::seal(engine.key_manager_ref(), plain)?;
                    batch.put(key, sealed.as_ref());
                    catalog_history::stage_history_record(engine, batch, key, prev, Some(plain.clone()), commit_ts)?;
                }
                StagedCatalogOp::Deleted => {
                    batch.delete(key);
                    catalog_history::stage_history_record(engine, batch, key, prev, None, commit_ts)?;
                }
            }
        }

        // Persist final high-water state for any private sequences used inside the transaction.
        for (seq_name, next_val) in private_seqs {
            let seq_def_key = format!("meta:sequence:{seq_name}").into_bytes();
            let seq_still_exists = match overlay_snapshot.get(&seq_def_key) {
                Some(StagedCatalogOp::Put(_)) => true,
                Some(StagedCatalogOp::Deleted) => false,
                None => engine.get_committed_bypass_journal(&seq_def_key)?.is_some(),
            };
            if seq_still_exists {
                let state_key = format!("meta:seqstate:{seq_name}").into_bytes();
                let state = super::catalog::PersistedSeqState {
                    last_reserved: next_val,
                    is_called: true,
                };
                let encoded = super::catalog::Catalog::encode_sequence_state(&state)?;
                let sealed = tde::seal(engine.key_manager_ref(), &encoded)?;
                batch.put(&state_key, sealed.as_ref());
            }
        }

        Ok(wal_ops)
    }

    /// Settle in-memory caches and index structures after the commit batch write completes (§4.3 step 4).
    pub fn settle_commit(&self, engine: &StorageEngine, written_ok: bool) {
        let (statements, guards) = {
            let mut inner = self.inner.lock();
            if inner.settled {
                return;
            }
            inner.settled = true;
            inner.update_non_empty_counter();
            let stmts = std::mem::take(&mut inner.statements);
            let guards = std::mem::take(&mut inner.held_guards);
            (stmts, guards)
        };

        if statements.is_empty() {
            drop(guards);
            return;
        }

        let _pub_scope = super::layout_epochs::PublicationScope::enter();
        if written_ok {
            for stmt in statements {
                for settle in stmt.after_write {
                    settle(true);
                }
                for publish in stmt.on_commit {
                    publish(engine);
                }
            }
            engine.bump_schema_generation();
        } else {
            for stmt in statements.into_iter().rev() {
                for settle in stmt.after_write {
                    settle(false);
                }
                for undo in stmt.on_abort.into_iter().rev() {
                    undo(engine);
                }
            }
        }
        drop(_pub_scope);
        drop(guards);
    }

    /// Abort the journal on `ROLLBACK` or transaction drop (§4.4).
    pub fn abort(&self, engine: &StorageEngine) {
        self.settle_commit(engine, false);
    }
}

/// RAII scope binding a [`DdlJournal`] onto the current thread.
pub struct JournalBindGuard {
    previous: Option<Arc<DdlJournal>>,
    _not_send: PhantomData<*const ()>,
}

impl Drop for JournalBindGuard {
    fn drop(&mut self) {
        let prev = self.previous.take();
        BOUND_JOURNAL.with(|slot| {
            *slot.borrow_mut() = prev;
        });
    }
}

/// Bind `journal` as the active DDL journal on the current thread until the returned guard drops.
#[must_use]
pub fn bind(journal: Arc<DdlJournal>) -> JournalBindGuard {
    let previous = BOUND_JOURNAL.with(|slot| slot.borrow_mut().replace(journal));
    JournalBindGuard {
        previous,
        _not_send: PhantomData,
    }
}

/// No journal is bound on this thread until the returned guard drops: what runs meanwhile
/// commits its schema changes itself, whatever becomes of the transaction it runs in.
#[must_use]
pub(crate) fn unbound() -> JournalBindGuard {
    JournalBindGuard {
        previous: BOUND_JOURNAL.with(|slot| slot.borrow_mut().take()),
        _not_send: PhantomData,
    }
}

/// Return the [`DdlJournal`] currently bound to this thread, if any (used by `DdlBatch::commit`).
#[inline]
pub fn current() -> Option<Arc<DdlJournal>> {
    BOUND_JOURNAL.with(|slot| slot.borrow().clone())
}

/// Does this thread run a group of schema changes that commits on its own
/// ([`run_atomic_ddl`])? Its statements are over before it commits.
pub(crate) fn in_group() -> bool {
    BOUND_JOURNAL.with(|slot| slot.borrow().as_ref().is_some_and(|journal| journal.group.is_some()))
}

/// Fast-path lookup for `ArtIndexManager`: returns `Cow::Owned(private_table)` only when a
/// `DROP TABLE t; CREATE TABLE t` transaction is active on this thread.
#[inline]
pub fn resolve_private_art_table(table: &str) -> std::borrow::Cow<'_, str> {
    if PRIVATE_ART_TABLES.load(Ordering::Relaxed) == 0 || table.contains('\x01') {
        return std::borrow::Cow::Borrowed(table);
    }
    match BOUND_JOURNAL.with(|slot| slot.borrow().as_ref().and_then(|j| j.private_art_table(table))) {
        Some(priv_name) => std::borrow::Cow::Owned(priv_name),
        None => std::borrow::Cow::Borrowed(table),
    }
}

/// Fast-path accessor for catalog/cache readers: returns `Some` only when this thread has a
/// bound journal that actually contains staged DDL statements.
#[inline]
pub fn current_non_empty() -> Option<Arc<DdlJournal>> {
    if NON_EMPTY_JOURNALS.load(Ordering::Relaxed) == 0 {
        return None;
    }
    BOUND_JOURNAL.with(|slot| slot.borrow().as_ref().filter(|j| !j.is_empty()).cloned())
}

/// Execute a composite schema statement (`CREATE SCHEMA <elements>`, `DROP SCHEMA`,
/// `CREATE ROLE`, multi-target `GRANT` / `REVOKE`) as one atomic catalog write group when
/// running in autocommit, or as an all-or-nothing sub-unit inside an already-bound
/// transaction [`DdlJournal`].
///
/// The group has one timestamp: a statement that rewrites rows gives their new
/// images the time ([`group_timestamp`]) that the records of the change get, so a
/// read of a past time (`AS OF`, a branch) finds each image under the columns it
/// was written with.
pub fn run_atomic_ddl<T>(engine: &StorageEngine, f: impl FnOnce() -> Result<T>) -> Result<T> {
    if let Some(existing) = current() {
        let mark = existing.statement_count();
        match f() {
            Ok(val) => Ok(val),
            Err(err) => {
                existing.rollback_to_savepoint(engine, mark);
                Err(err)
            }
        }
    } else {
        // What `f` checked must still hold when the group commits, though `f` ends before:
        // the tables it locks stay locked until then ([`in_group`]), and no branch of main
        // starts in between.
        let fork_fence = engine.enter_main_statement_of_unnamed_tables()?;
        let locks = engine.table_locks().statement_scope();
        let journal = Arc::new(DdlJournal::of_group());
        let bind_guard = bind(Arc::clone(&journal));
        let res = f();
        drop(bind_guard);
        match res {
            Err(err) => {
                journal.abort(engine);
                Err(err)
            }
            Ok(val) => {
                if journal.is_empty() {
                    journal.settle_commit(engine, true);
                    return Ok(val);
                }
                if let Err(err) = journal.validate(engine) {
                    journal.abort(engine);
                    return Err(err);
                }
                let mut batch = WriteBatch::default();
                let commit_ts = journal
                    .group_timestamp(engine)
                    .unwrap_or_else(|| engine.next_commit_timestamp(false));
                let staged = journal
                    .prepare_commit(engine, commit_ts, &mut batch)
                    .and_then(|ops| Ok((ops, engine.stage_ddl_group_snapshot(&mut batch, commit_ts)?)));
                let (wal_ops, snapshot) = match staged {
                    Ok(staged) => staged,
                    Err(err) => {
                        journal.abort(engine);
                        return Err(err);
                    }
                };
                match engine.write_ddl_batch_ops(wal_ops, batch) {
                    Ok(written) => {
                        if let Some(snapshot) = snapshot {
                            engine.snapshot_manager().publish_staged_snapshot(snapshot);
                        }
                        journal.settle_commit(engine, true);
                        // Finish any deferred history-purge intents committed in this group.
                        let _ = engine.catalog().finish_pending_history_purges();
                        drop(locks);
                        drop(fork_fence);
                        written.wait_replicated();
                        Ok(val)
                    }
                    Err(err) => {
                        journal.settle_commit(engine, false);
                        Err(err)
                    }
                }
            }
        }
    }
}

/// The timestamp for the row images a statement stages itself: that of the group it
/// runs in ([`run_atomic_ddl`]). `None` outside one: a statement on its own takes its
/// own, and a transaction stamps its rows when it commits.
pub fn group_timestamp(engine: &StorageEngine) -> Option<u64> {
    current()?.group_timestamp(engine)
}

/// Whether `class` is a catalog-metadata key class allowed in a journalled `DdlBatch`.
pub fn is_catalog_key_class(class: KeyClass) -> bool {
    matches!(
        class,
        KeyClass::MetaTable
            | KeyClass::MetaTableIncarnation
            | KeyClass::MetaAttMissing
            | KeyClass::MetaTableShape
            | KeyClass::MetaTableLayout
            | KeyClass::MetaHistoryPurge
            | KeyClass::MetaIndex
            | KeyClass::MetaSchema
            | KeyClass::MetaDatabase
            | KeyClass::MetaEnumType
            | KeyClass::MetaExtension
            | KeyClass::MetaUserType
            | KeyClass::MetaDomain
            | KeyClass::MetaRule
            | KeyClass::MetaStatObj
            | KeyClass::MetaPublication
            | KeyClass::MetaCollation
            | KeyClass::MetaInherits
            | KeyClass::MetaTableOptions
            | KeyClass::MetaIdentity
            | KeyClass::MetaColumnOptions
            | KeyClass::MetaComment
            | KeyClass::MetaPartition
            | KeyClass::MetaShardKey
            | KeyClass::MetaSequence
            | KeyClass::MetaSeqState
            | KeyClass::MetaMv
            | KeyClass::MetaRole
            | KeyClass::MetaAcl
            | KeyClass::MetaRowSecurity
            | KeyClass::MetaTenant
            | KeyClass::MetaFunction
            | KeyClass::MetaProcedure
            | KeyClass::MetaColStorage
            | KeyClass::TableConstraints
            | KeyClass::Trigger
            | KeyClass::TriggerRowMut
            | KeyClass::Statistics
            | KeyClass::Compression
            | KeyClass::ViewMeta
            | KeyClass::Counter
            | KeyClass::BranchMeta
            | KeyClass::CatalogHistory
            | KeyClass::MetaDdlPending
    )
}

/// Extract the table name affected by a catalog key, if it is table-scoped.
pub fn table_touched_by_catalog_key(key: &[u8]) -> Option<String> {
    let classified = classify(key);
    if let Some(tbl) = classified.table {
        return Some(tbl.to_string());
    }
    let s = std::str::from_utf8(key).ok()?;
    for prefix in [
        "meta:table:",
        "meta:table_incarnation:",
        "meta:table_shape:",
        "meta:table_layout:",
        "meta:history_purge:",
        "meta:identity:",
        "meta:attoptions:",
        "meta:table_options:",
        "meta:inherits:",
        "meta:partkey:",
        "meta:partbound:",
        "meta:partchild:",
        "meta:partparent:",
        "meta:partdetach:",
        "meta:partlife:",
        "meta:parttier:",
        "meta:partcentroids:",
        "meta:partref:",
        "meta:partcomm:",
        "meta:partedges:",
        "meta:shardkey:",
        "meta:shardclass:",
        "table_constraints:",
        "statistics:table:",
        "counter:",
    ] {
        if let Some(rest) = s.strip_prefix(prefix) {
            if !rest.is_empty() {
                return Some(rest.to_string());
            }
        }
    }
    if let Some(rest) = s.strip_prefix("meta:parttrig:") {
        if let Some((tbl, _)) = rest.split_once(':') {
            if !tbl.is_empty() {
                return Some(tbl.to_string());
            }
        }
    }
    if let Some(rest) = s.strip_prefix("meta:partfk:") {
        if let Some((tbl, _)) = rest.split_once(':') {
            if !tbl.is_empty() {
                return Some(tbl.to_string());
            }
        }
    }
    if let Some(rest) = s.strip_prefix("meta:rule:") {
        if let Some((tbl, _)) = rest.split_once(':') {
            if !tbl.is_empty() {
                return Some(tbl.to_string());
            }
        }
    }
    if let Some(rest) = s.strip_prefix("meta:attmissing:") {
        if let Some((tbl, _)) = rest.rsplit_once(':') {
            if !tbl.is_empty() {
                return Some(tbl.to_string());
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::table_touched_by_catalog_key;

    #[test]
    fn table_touched_by_catalog_key_covers_partition_prefixes() {
        for key in [
            b"meta:partkey:orders".as_slice(),
            b"meta:partbound:orders",
            b"meta:partchild:orders",
            b"meta:partparent:orders",
            b"meta:partdetach:orders",
            b"meta:partlife:orders",
            b"meta:parttier:orders",
            b"meta:partcentroids:orders",
            b"meta:partref:orders",
            b"meta:parttrig:orders:tr_ins",
            b"meta:partfk:orders:fk_cust",
        ] {
            assert_eq!(
                table_touched_by_catalog_key(key).as_deref(),
                Some("orders"),
                "key={}",
                String::from_utf8_lossy(key)
            );
        }
        // Index-keyed prefix and empty table suffixes must not fabricate a table name.
        assert_eq!(table_touched_by_catalog_key(b"meta:partidx:idx_orders_p0"), None);
        assert_eq!(table_touched_by_catalog_key(b"meta:partcentroids:"), None);
        assert_eq!(table_touched_by_catalog_key(b"meta:partref:"), None);
        assert_eq!(table_touched_by_catalog_key(b"meta:parttrig::tr"), None);
        assert_eq!(table_touched_by_catalog_key(b"meta:partfk::fk"), None);
    }
}
