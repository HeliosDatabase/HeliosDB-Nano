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
use super::table_moves::{self, AfterCommit, SideDataGuards, TableChange, TableMoves};
use super::tde;
use super::wal::WalOperation;
use crate::{Error, Result};

/// Process-wide count of transactions holding a non-empty [`DdlJournal`].
///
/// Guards thread-local journal lookups so ordinary OLTP transactions with zero DDL pay a
/// single relaxed atomic load.
static NON_EMPTY_JOURNALS: AtomicUsize = AtomicUsize::new(0);
static PRIVATE_ART_TABLES: AtomicUsize = AtomicUsize::new(0);
static VECTOR_INDEX_DDL_JOURNALS: AtomicUsize = AtomicUsize::new(0);
static TRIGGER_OVERLAY_JOURNALS: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static BOUND_JOURNAL: RefCell<Option<Arc<DdlJournal>>> = const { RefCell::new(None) };
    static SETTLING_RETIRED_INDEXES: RefCell<Option<HashSet<String>>> = const { RefCell::new(None) };
}

struct SettlingRetiredGuard {
    previous: Option<HashSet<String>>,
}

impl SettlingRetiredGuard {
    fn bind(retired: HashSet<String>) -> Self {
        let previous = SETTLING_RETIRED_INDEXES.with(|slot| slot.borrow_mut().replace(retired));
        Self { previous }
    }
}

impl Drop for SettlingRetiredGuard {
    fn drop(&mut self) {
        let prev = self.previous.take();
        SETTLING_RETIRED_INDEXES.with(|slot| {
            *slot.borrow_mut() = prev;
        });
    }
}

pub(crate) fn is_settling_retired(name: &str) -> bool {
    SETTLING_RETIRED_INDEXES.with(|slot| slot.borrow().as_ref().is_some_and(|set| set.contains(name)))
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
    /// Tables this statement created, dropped or renamed, in order.
    pub table_changes: Vec<TableChange>,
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
            table_changes: Vec::new(),
            retired_indexes: Vec::new(),
            sequence_seed: None,
            rewrite_bytes: 0,
        }
    }
}

/// Uncommitted trigger catalog overlay derived deterministically from `StatementRecord::catalog_ops`.
#[derive(Debug, Clone, Default)]
pub struct TriggerOverlay {
    pub defs: HashMap<(String, String), Option<crate::sql::TriggerDefinition>>,
    pub execs: HashMap<(String, String), Option<Arc<crate::sql::trigger_exec::TriggerExecInfo>>>,
    pub row_mutations: HashMap<(String, String), Option<crate::sql::triggers::TriggerRowMutation>>,
}

impl TriggerOverlay {
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.defs.is_empty() && self.execs.is_empty() && self.row_mutations.is_empty()
    }

    #[inline]
    pub fn touches_table(&self, table: &str) -> bool {
        self.defs.keys().any(|(t, _)| t == table)
            || self.execs.keys().any(|(t, _)| t == table)
            || self.row_mutations.keys().any(|(t, _)| t == table)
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
    /// How many private names were given out: a name may be created again.
    private_names: usize,
    table_moves: TableMoves,
    after_commit: AfterCommit,
    /// Names left by a commit's renames, whose history is not purged yet.
    vacated: Vec<String>,
    retired_indexes: HashSet<String>,
    vector_index_owners: HashMap<String, (String, String)>,
    trigger_overlay: TriggerOverlay,
    committed_trigger_pairs: HashMap<Vec<u8>, (String, String)>,
    trigger_key_pairs: HashMap<Vec<u8>, (String, String)>,
    private_sequences: HashMap<String, i64>,
    total_rewrite_bytes: usize,
    revision: u64,
    /// Table/object locks held until the end of the transaction (never released on `ROLLBACK TO`).
    held_guards: Vec<Box<dyn Send + 'static>>,
    counted_non_empty: bool,
    counted_private_art: bool,
    counted_vector_ddl: bool,
    counted_trigger_overlay: bool,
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
            private_names: 0,
            table_moves: TableMoves::default(),
            after_commit: AfterCommit::default(),
            vacated: Vec::new(),
            retired_indexes: HashSet::new(),
            vector_index_owners: HashMap::new(),
            trigger_overlay: TriggerOverlay::default(),
            committed_trigger_pairs: HashMap::new(),
            trigger_key_pairs: HashMap::new(),
            private_sequences: HashMap::new(),
            total_rewrite_bytes: 0,
            revision: 0,
            held_guards: Vec::new(),
            counted_non_empty: false,
            counted_private_art: false,
            counted_vector_ddl: false,
            counted_trigger_overlay: false,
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
        let should_count_vector =
            (!self.vector_index_owners.is_empty() || !self.retired_indexes.is_empty()) && !self.settled;
        if should_count_vector && !self.counted_vector_ddl {
            VECTOR_INDEX_DDL_JOURNALS.fetch_add(1, Ordering::Relaxed);
            self.counted_vector_ddl = true;
        } else if !should_count_vector && self.counted_vector_ddl {
            VECTOR_INDEX_DDL_JOURNALS.fetch_sub(1, Ordering::Relaxed);
            self.counted_vector_ddl = false;
        }
        let should_count_triggers = !self.trigger_overlay.is_empty() && !self.settled;
        if should_count_triggers && !self.counted_trigger_overlay {
            TRIGGER_OVERLAY_JOURNALS.fetch_add(1, Ordering::Relaxed);
            self.counted_trigger_overlay = true;
        } else if !should_count_triggers && self.counted_trigger_overlay {
            TRIGGER_OVERLAY_JOURNALS.fetch_sub(1, Ordering::Relaxed);
            self.counted_trigger_overlay = false;
        }
    }

    fn resolve_trigger_key_pair(&self, suffix: &[u8]) -> Option<(String, String)> {
        if let Some(pair) = self.trigger_key_pairs.get(suffix) {
            return Some(pair.clone());
        }
        if let Some(pair) = self.committed_trigger_pairs.get(suffix) {
            return Some(pair.clone());
        }
        let trig_key = [b"trigger:", suffix].concat();
        if let Some(def) = self
            .base_witnesses
            .get(&trig_key)
            .and_then(|o| o.as_deref())
            .and_then(super::catalog::Catalog::decode_trigger_definition_bytes)
        {
            return Some((def.table_name, def.name));
        }
        std::str::from_utf8(suffix)
            .ok()
            .and_then(|s| s.rsplit_once(':'))
            .filter(|(t, n)| !t.is_empty() && !n.is_empty())
            .map(|(t, n)| (t.to_string(), n.to_string()))
    }

    fn prepopulate_trigger_key_pairs(&mut self, ops: &[(Vec<u8>, StagedCatalogOp)]) {
        for (key, op) in ops {
            if let (Some(suffix), StagedCatalogOp::Put(plain)) = (key.strip_prefix(b"trigger:"), op) {
                if let Some(def) = super::catalog::Catalog::decode_trigger_definition_bytes(plain) {
                    self.trigger_key_pairs
                        .insert(suffix.to_vec(), (def.table_name, def.name));
                }
            }
        }
    }

    fn apply_catalog_op(&mut self, key: &[u8], op: &StagedCatalogOp) {
        self.overlay.insert(key.to_vec(), op.clone());
        if let Some(tbl) = table_touched_by_catalog_key(key) {
            self.touched_tables.insert(tbl);
        }
        if let Some(index_name) = key
            .strip_prefix(b"meta:index:")
            .and_then(|s| std::str::from_utf8(s).ok())
        {
            match op {
                StagedCatalogOp::Put(plain) => {
                    if let Some(def) = super::catalog::Catalog::decode_persisted_index_definition(index_name, plain) {
                        if super::catalog::index_family(def.index_type.as_deref())
                            == Some(super::catalog::IndexFamily::Vector)
                        {
                            self.vector_index_owners
                                .insert(index_name.to_string(), (def.table_name, def.column_name));
                        }
                    }
                }
                StagedCatalogOp::Deleted => {
                    self.vector_index_owners.remove(index_name);
                }
            }
        } else if let Some(suffix) = key.strip_prefix(b"trigger:") {
            match op {
                StagedCatalogOp::Put(plain) => {
                    if let Some(def) = super::catalog::Catalog::decode_trigger_definition_bytes(plain) {
                        self.trigger_key_pairs
                            .insert(suffix.to_vec(), (def.table_name.clone(), def.name.clone()));
                        self.trigger_overlay
                            .defs
                            .insert((def.table_name.clone(), def.name.clone()), Some(def));
                    }
                }
                StagedCatalogOp::Deleted => {
                    if let Some((table, trig)) = self.resolve_trigger_key_pair(suffix) {
                        self.trigger_overlay.defs.insert((table, trig), None);
                    }
                }
            }
        } else if let Some(suffix) = key.strip_prefix(b"trigger_rowmut:") {
            if let Some(k) = self.resolve_trigger_key_pair(suffix) {
                match op {
                    StagedCatalogOp::Put(plain) => {
                        if super::catalog::Catalog::is_trigger_exec_bytes(plain) {
                            if let Some(info) = super::catalog::Catalog::decode_trigger_exec_bytes(plain) {
                                self.trigger_overlay.execs.insert(k.clone(), Some(Arc::new(info)));
                                self.trigger_overlay.row_mutations.insert(k, None);
                            }
                        } else if let Some(mutation) = super::catalog::Catalog::decode_trigger_row_mutation_bytes(plain)
                        {
                            self.trigger_overlay.row_mutations.insert(k.clone(), Some(mutation));
                            self.trigger_overlay.execs.insert(k, None);
                        }
                    }
                    StagedCatalogOp::Deleted => {
                        self.trigger_overlay.execs.insert(k.clone(), None);
                        self.trigger_overlay.row_mutations.insert(k, None);
                    }
                }
            }
        }
    }

    fn apply_table_change(&mut self, change: &TableChange) {
        match change {
            TableChange::Created { table, art, .. } => {
                if art != table {
                    self.private_art_tables.insert(table.clone(), art.clone());
                }
                self.table_moves.apply(change);
            }
            TableChange::Dropped { table } => {
                self.private_art_tables.remove(table);
                self.table_moves.apply(change);
            }
            TableChange::Renamed(rename) => {
                let leaves_its_store_name = self.table_moves.created_art(&rename.from).is_none()
                    && self.table_moves.counter(&rename.from).is_none();
                self.table_moves.apply(change);
                self.private_art_tables.remove(&rename.from);
                if leaves_its_store_name {
                    // As after a DROP: a table created under the name sees no row of
                    // this one, and numbers its own above them.
                    let mask = self.row_masks.entry(rename.from.clone()).or_insert(0);
                    *mask = (*mask).max(rename.counter);
                }
                if self.table_moves.is_home(&rename.to) {
                    self.row_masks.remove(&rename.to);
                    self.private_art_tables.remove(&rename.to);
                } else {
                    self.private_art_tables.insert(rename.to.clone(), rename.art.clone());
                }
            }
        }
    }

    fn rebuild_derived(&mut self) {
        self.overlay.clear();
        self.touched_tables.clear();
        self.row_masks.clear();
        self.private_art_tables.clear();
        self.table_moves = TableMoves::default();
        self.retired_indexes.clear();
        self.vector_index_owners.clear();
        self.trigger_overlay = TriggerOverlay::default();
        self.trigger_key_pairs.clear();
        self.private_sequences.clear();
        self.total_rewrite_bytes = 0;

        let statements = std::mem::take(&mut self.statements);
        for stmt in &statements {
            self.prepopulate_trigger_key_pairs(&stmt.catalog_ops);
            for (k, op) in &stmt.catalog_ops {
                self.apply_catalog_op(k, op);
            }
            for tbl in &stmt.affected_tables {
                self.touched_tables.insert(tbl.clone());
            }
            if let Some((tbl, max_row)) = &stmt.row_mask {
                let entry = self.row_masks.entry(tbl.clone()).or_insert(0);
                if *max_row > *entry {
                    *entry = *max_row;
                }
            }
            for change in &stmt.table_changes {
                self.apply_table_change(change);
            }
            for idx in &stmt.retired_indexes {
                self.retired_indexes.insert(idx.clone());
            }
            if let Some((seq, next_val)) = &stmt.sequence_seed {
                self.private_sequences.insert(seq.clone(), *next_val);
            }
            self.total_rewrite_bytes = self.total_rewrite_bytes.saturating_add(stmt.rewrite_bytes);
        }
        self.statements = statements;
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
        if self.counted_vector_ddl {
            VECTOR_INDEX_DDL_JOURNALS.fetch_sub(1, Ordering::Relaxed);
            self.counted_vector_ddl = false;
        }
        if self.counted_trigger_overlay {
            TRIGGER_OVERLAY_JOURNALS.fetch_sub(1, Ordering::Relaxed);
            self.counted_trigger_overlay = false;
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

    /// Monotonic revision bumped on every DDL statement record or savepoint rollback.
    pub fn revision(&self) -> u64 {
        self.inner.lock().revision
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
        let mut new_witnesses = Vec::new();
        for (key, _) in &record.catalog_ops {
            if !inner.base_witnesses.contains_key(key)
                && !new_witnesses.iter().any(|(k, _): &(Vec<u8>, Option<Vec<u8>>)| k == key)
            {
                let committed = engine.get_committed_bypass_journal(key)?;
                new_witnesses.push((key.clone(), committed));
            }
        }
        for (key, committed) in new_witnesses {
            if let (Some(suffix), Some(bytes)) = (key.strip_prefix(b"trigger:"), committed.as_deref()) {
                if let Some(def) = super::catalog::Catalog::decode_trigger_definition_bytes(bytes) {
                    inner
                        .committed_trigger_pairs
                        .insert(suffix.to_vec(), (def.table_name, def.name));
                }
            }
            inner.base_witnesses.insert(key, committed);
        }
        inner.prepopulate_trigger_key_pairs(&record.catalog_ops);
        let mut missing_rowmut_triggers = Vec::new();
        for (key, _) in &record.catalog_ops {
            if let Some(suffix) = key.strip_prefix(b"trigger_rowmut:") {
                if !inner.committed_trigger_pairs.contains_key(suffix)
                    && !inner.trigger_key_pairs.contains_key(suffix)
                    && !missing_rowmut_triggers.iter().any(|s: &Vec<u8>| s.as_slice() == suffix)
                {
                    missing_rowmut_triggers.push(suffix.to_vec());
                }
            }
        }
        for suffix in missing_rowmut_triggers {
            let trig_key = [b"trigger:", suffix.as_slice()].concat();
            if let Some(bytes) = engine.get_committed_bypass_journal(&trig_key)? {
                if let Some(def) = super::catalog::Catalog::decode_trigger_definition_bytes(&bytes) {
                    inner.committed_trigger_pairs.insert(suffix, (def.table_name, def.name));
                }
            }
        }
        for (key, op) in &record.catalog_ops {
            inner.apply_catalog_op(key, op);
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
        for change in &record.table_changes {
            inner.apply_table_change(change);
        }
        for idx in &record.retired_indexes {
            inner.retired_indexes.insert(idx.clone());
        }
        if let Some((seq, next_val)) = &record.sequence_seed {
            inner.private_sequences.insert(seq.clone(), *next_val);
        }
        inner.total_rewrite_bytes = inner.total_rewrite_bytes.saturating_add(record.rewrite_bytes);
        inner.statements.push(record);
        inner.revision = inner.revision.wrapping_add(1);
        inner.update_non_empty_counter();
        Ok(())
    }

    /// Read a single key through the journal overlay (`Some(Put)` / `Some(Deleted)` / `None`).
    pub fn read_overlay(&self, key: &[u8]) -> Option<StagedCatalogOp> {
        self.inner.lock().overlay.get(key).cloned()
    }

    /// Change the value this transaction staged for `key`, in place: `change` gets the
    /// staged bytes and gives the new ones. The change belongs to the statement that
    /// staged the key, so a `ROLLBACK TO` a later savepoint keeps it. `None`: the
    /// transaction has not staged the key.
    pub(crate) fn change_staged<T>(
        &self,
        key: &[u8],
        change: impl FnOnce(&[u8]) -> Result<(Vec<u8>, T)>,
    ) -> Result<Option<T>> {
        let mut inner = self.inner.lock();
        let Some(StagedCatalogOp::Put(staged)) = inner.overlay.get(key) else {
            return Ok(None);
        };
        let (changed, answer) = change(staged)?;
        inner
            .overlay
            .insert(key.to_vec(), StagedCatalogOp::Put(changed.clone()));
        let recorded = inner
            .statements
            .iter_mut()
            .rev()
            .flat_map(|statement| statement.catalog_ops.iter_mut().rev())
            .find(|(staged_key, _)| staged_key.as_slice() == key);
        if let Some((_, op)) = recorded {
            *op = StagedCatalogOp::Put(changed);
        }
        Ok(Some(answer))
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

    /// A name no other table's indexes are registered under, for `table` until the commit.
    pub fn private_art_name(&self, table: &str) -> String {
        let mut inner = self.inner.lock();
        inner.private_names += 1;
        format!("{table}\x01{}.{}", self.txn_id, inner.private_names)
    }

    /// Register a transaction-private ART table namespace for a recreated table (`DROP TABLE t; CREATE TABLE t`).
    pub fn register_private_art_table(&self, table: &str) -> String {
        let private_name = self.private_art_name(table);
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

    /// Which stored table has which name in this transaction.
    pub fn table_moves(&self) -> TableMoves {
        self.inner.lock().table_moves.clone()
    }

    /// The rows of a table renamed in this transaction are still stored under its old
    /// name: refuse to read or write them under the new one (0A000).
    pub fn refuse_rows_of_renamed(&self, table: &str) -> Result<()> {
        let inner = self.inner.lock();
        if !inner.settled && inner.table_moves.refuses_rows(table) {
            return Err(Error::rows_of_renamed_table(table));
        }
        Ok(())
    }

    /// Check both [`Self::refuse_rows_of_renamed`] and [`Self::hidden_row_ceiling`] under a single lock.
    pub fn check_readable_and_hidden_row_ceiling(&self, table: &str) -> Result<Option<u64>> {
        let inner = self.inner.lock();
        if !inner.settled && inner.table_moves.refuses_rows(table) {
            return Err(Error::rows_of_renamed_table(table));
        }
        Ok(inner.row_masks.get(table).copied())
    }

    /// Was `table` created (or recreated) in this unsettled DDL journal?
    pub fn is_created_in_journal(&self, table: &str) -> bool {
        let inner = self.inner.lock();
        !inner.settled && inner.table_moves.is_created(table)
    }

    /// Has a statement of this transaction staged changes of `table`'s dictionaries or
    /// columnar side data?
    pub fn side_data_changed(&self, table: &str) -> bool {
        let inner = self.inner.lock();
        table_moves::staged_side_data(&inner.overlay, &inner.table_moves, table)
    }

    /// Whether `index_name` was dropped in this transaction and must be ignored by it.
    pub fn is_index_retired(&self, index_name: &str) -> bool {
        self.inner.lock().retired_indexes.contains(index_name)
    }

    /// Snapshot of `(retired_indexes, vector_index_owners)` staged in this journal,
    /// or `None` if no vector-index DDL is staged or the journal is already settled.
    pub(crate) fn vector_index_overrides(&self) -> Option<(HashSet<String>, HashMap<String, (String, String)>)> {
        let inner = self.inner.lock();
        if inner.settled || (inner.retired_indexes.is_empty() && inner.vector_index_owners.is_empty()) {
            return None;
        }
        Some((inner.retired_indexes.clone(), inner.vector_index_owners.clone()))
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
            inner.revision = inner.revision.wrapping_add(1);
            inner.rebuild_derived();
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
    /// returning the ordered schema `WalOperation` entries (§4.3 step 2), and the guards to
    /// keep until the batch is written.
    pub fn prepare_commit<'e>(
        &self,
        engine: &'e StorageEngine,
        commit_ts: u64,
        batch: &mut WriteBatch,
    ) -> Result<(Vec<WalOperation>, SideDataGuards<'e>)> {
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
        let moves = inner.table_moves.clone();
        drop(inner);

        for gen in generators {
            gen(engine, commit_ts, batch)?;
        }

        // The renamed tables' rows leave their old names before what the statements staged
        // (a table created on such a name) and take the new ones after it (a table of that
        // name dropped before).
        let mut after_commit = AfterCommit::default();
        let removed = table_moves::stage_removals(engine, &moves, &overlay_snapshot, batch, &mut after_commit);
        let vacated = after_commit.vacated().to_vec();
        // Kept before the error is looked at: a refused commit takes the archives back.
        self.inner.lock().after_commit = after_commit;
        let guards = removed?;

        // Stage final catalog overlay keys and `cath:` history records.
        for (key, op) in &overlay_snapshot {
            let prev = base_snapshot.get(key).cloned().flatten();
            match op {
                StagedCatalogOp::Put(staged) => {
                    let restamped = table_moves::at_commit_time(&moves, key, staged, commit_ts)?;
                    let plain = restamped.as_ref().unwrap_or(staged);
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
        table_moves::stage_arrivals(engine, &moves, &vacated, batch)?;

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

        Ok((wal_ops, guards))
    }

    /// Settle in-memory caches and index structures after the commit batch write completes (§4.3 step 4).
    pub fn settle_commit(&self, engine: &StorageEngine, written_ok: bool) {
        let (statements, guards, moves, after_commit, retired_indexes, trigger_overlay) = {
            let mut inner = self.inner.lock();
            if inner.settled {
                return;
            }
            let trigger_overlay = std::mem::take(&mut inner.trigger_overlay);
            inner.settled = true;
            inner.update_non_empty_counter();
            // The publications below name the tables and indexes as the commit leaves them.
            inner.private_art_tables.clear();
            let stmts = std::mem::take(&mut inner.statements);
            let guards = std::mem::take(&mut inner.held_guards);
            let moves = std::mem::take(&mut inner.table_moves);
            let retired = std::mem::take(&mut inner.retired_indexes);
            (
                stmts,
                guards,
                moves,
                std::mem::take(&mut inner.after_commit),
                retired,
                trigger_overlay,
            )
        };

        if statements.is_empty() {
            drop(guards);
            return;
        }

        let _pub_scope = super::layout_epochs::PublicationScope::enter();
        if written_ok {
            let _settling_retired = (!retired_indexes.is_empty()).then(|| SettlingRetiredGuard::bind(retired_indexes));
            for stmt in statements {
                for settle in stmt.after_write {
                    settle(true);
                }
                for publish in stmt.on_commit {
                    publish(engine);
                }
            }
            drop(_settling_retired);
            let vacated = table_moves::publish(engine, &moves, after_commit);
            self.inner.lock().vacated = vacated;
            engine.apply_committed_trigger_overlay(&trigger_overlay);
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
            table_moves::discard(engine, after_commit);
        }
        drop(_pub_scope);
        drop(guards);
    }

    /// Purge the version history of the names the commit's renames left, as
    /// `Catalog::finish_history_purge` does after a rename in autocommit. After the
    /// publication: no reader waits for it.
    pub fn purge_vacated_names(&self, engine: &StorageEngine) {
        let vacated = std::mem::take(&mut self.inner.lock().vacated);
        for name in vacated {
            engine.catalog().finish_history_purge(&name);
        }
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

/// Has this thread's transaction renamed a table? What is listed from the store alone,
/// for every session, then does not hold for it.
pub fn renames_tables() -> bool {
    PRIVATE_ART_TABLES.load(Ordering::Relaxed) != 0
        && current().is_some_and(|journal| journal.inner.lock().table_moves.renames_anything())
}

/// True if a pre-existing table named `table` was renamed away in this thread's active
/// transaction (and has not moved back), so `trigger_registry` still holds the old table's
/// live triggers under `table` until `COMMIT`.
#[inline]
pub fn vacated_by_rename(table: &str) -> bool {
    NON_EMPTY_JOURNALS.load(Ordering::Relaxed) != 0
        && current_non_empty().is_some_and(|journal| journal.table_moves().vacated_by_rename(table))
}

/// The name the indexes of `table` are registered under for this thread's transaction,
/// which may have renamed or created it. For an ALTER that changes the registry itself:
/// a reader asks [`resolve_private_art_table`].
pub fn registered_art_table(table: &str) -> String {
    current_non_empty().map_or_else(
        || table.to_string(),
        |journal| journal.table_moves().registered_art(table).to_string(),
    )
}

/// Resolve the ART table key for unique-index lookups (`unique_index_names`).
///
/// Unlike [`resolve_private_art_table`] (which maps renamed pre-existing tables
/// to an empty private key so pre-commit query planners skip unmoved indexes),
/// `unique_key_covers` and `ON CONFLICT` / `UNIQUE` checks for a renamed
/// pre-existing table must still see the indexes stored under its original
/// name, while a newly created/recreated table under that name stays isolated
/// in its private namespace.
#[inline]
pub fn resolve_unique_art_table(table: &str) -> std::borrow::Cow<'_, str> {
    if (PRIVATE_ART_TABLES.load(Ordering::Relaxed) == 0 && NON_EMPTY_JOURNALS.load(Ordering::Relaxed) == 0)
        || table.contains('\x01')
    {
        return std::borrow::Cow::Borrowed(table);
    }
    match BOUND_JOURNAL.with(|slot| {
        slot.borrow().as_ref().and_then(|j| {
            let inner = j.inner.lock();
            if inner.settled {
                return None;
            }
            if let Some(stored) = inner.table_moves.stored_table_name(table) {
                return Some(stored.to_string());
            }
            inner.private_art_tables.get(table).cloned()
        })
    }) {
        Some(name) => std::borrow::Cow::Owned(name),
        None => std::borrow::Cow::Borrowed(table),
    }
}

/// Logical `(ref_table, min_uid, max_uid)` ranges matching `fk_info.ref_table`
/// for `table` in the current transaction (handles renames and `RENAME+CREATE`).
pub fn fk_ref_targets(table: &str) -> Vec<(String, u64, u64)> {
    current_non_empty().map_or_else(
        || vec![(table.to_string(), 0, u64::MAX)],
        |journal| journal.inner.lock().table_moves.fk_ref_targets(table),
    )
}

/// Refuse to read or write rows of `table` if this thread's transaction renamed it
/// ([`DdlJournal::refuse_rows_of_renamed`]). One relaxed load when no transaction has a
/// table under a private name, which every renamed one has.
#[inline]
pub fn refuse_rows_of_renamed(table: &str) -> Result<()> {
    if PRIVATE_ART_TABLES.load(Ordering::Relaxed) == 0 {
        return Ok(());
    }
    match current() {
        Some(journal) => journal.refuse_rows_of_renamed(table),
        None => Ok(()),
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

/// Fast-path accessor for `VectorIndexManager`: returns `(retired_indexes, vector_index_owners)`
/// when the current thread has a bound `DdlJournal` with staged vector-index DDL or index retirements.
#[inline]
pub(crate) fn active_vector_index_overrides() -> Option<(HashSet<String>, HashMap<String, (String, String)>)> {
    if VECTOR_INDEX_DDL_JOURNALS.load(Ordering::Relaxed) == 0 {
        return None;
    }
    BOUND_JOURNAL.with(|slot| slot.borrow().as_ref().and_then(|j| j.vector_index_overrides()))
}

#[inline]
pub fn has_trigger_overlay() -> bool {
    TRIGGER_OVERLAY_JOURNALS.load(Ordering::Relaxed) != 0
}

#[inline]
pub fn current_trigger_overlay() -> Option<TriggerOverlay> {
    if TRIGGER_OVERLAY_JOURNALS.load(Ordering::Relaxed) == 0 {
        return None;
    }
    BOUND_JOURNAL.with(|slot| {
        slot.borrow().as_ref().and_then(|j| {
            let inner = j.inner.lock();
            if inner.settled || inner.trigger_overlay.is_empty() {
                None
            } else {
                Some(inner.trigger_overlay.clone())
            }
        })
    })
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
                    .and_then(|(ops, side_data)| {
                        Ok((ops, side_data, engine.stage_ddl_group_snapshot(&mut batch, commit_ts)?))
                    });
                let (wal_ops, side_data, snapshot) = match staged {
                    Ok(staged) => staged,
                    Err(err) => {
                        journal.abort(engine);
                        return Err(err);
                    }
                };
                // Spec R5.6: the layout changes of the write end after the publication.
                let publication = super::layout_epochs::PublicationScope::enter();
                let written = engine.write_ddl_batch_ops(wal_ops, batch);
                drop(side_data);
                match written {
                    Ok(written) => {
                        if let Some(snapshot) = snapshot {
                            engine.snapshot_manager().publish_staged_snapshot(snapshot);
                        }
                        journal.settle_commit(engine, true);
                        drop(publication);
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
        "meta:history_retention:",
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
    if let Some(rest) = s.strip_prefix("meta:acl:table:") {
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

    use super::*;
    use crate::sql::logical_plan::{TriggerEvent, TriggerFor, TriggerTiming};
    use crate::sql::trigger_exec::TriggerExecInfo;
    use crate::sql::triggers::TriggerDefinition;
    use crate::storage::catalog::Catalog;
    use crate::Config;

    #[test]
    fn trigger_overlay_resolves_colons_in_trigger_and_table_names() {
        let config = Config::in_memory();
        let engine = StorageEngine::open_in_memory(&config).expect("open");
        let catalog = Catalog::new(&engine);

        for (tbl, trig) in [("t", "a:b"), ("s:t", "x:y:z")] {
            let journal = Arc::new(DdlJournal::new(1));
            let _bind = bind(Arc::clone(&journal));

            let def = TriggerDefinition::new(
                trig.to_string(),
                tbl.to_string(),
                TriggerTiming::Before,
                vec![TriggerEvent::Insert],
                TriggerFor::Row,
                None,
                Vec::new(),
                Vec::new(),
            );
            let exec = TriggerExecInfo {
                function: Some("fn_c".to_string()),
                args: Vec::new(),
                inline: None,
                when_source: None,
            };
            let mut ddl = super::super::DdlBatch::new(&engine);
            catalog.stage_trigger(&def, None, &mut ddl).unwrap();
            Catalog::stage_trigger_exec(tbl, trig, &exec, &mut ddl).unwrap();
            let _ = ddl.commit().unwrap();

            let ov = current_trigger_overlay().unwrap();
            assert!(ov.defs.get(&(tbl.to_string(), trig.to_string())).unwrap().is_some());
            assert!(ov.execs.get(&(tbl.to_string(), trig.to_string())).unwrap().is_some());

            // Also verify reverse catalog_ops order (`trigger_rowmut:` before `trigger:`) on a fresh journal.
            let def_bytes = engine
                .get(&format!("trigger:{tbl}:{trig}").into_bytes())
                .unwrap()
                .unwrap();
            let exec_bytes = engine
                .get(&format!("trigger_rowmut:{tbl}:{trig}").into_bytes())
                .unwrap()
                .unwrap();

            let mut drop_ddl = super::super::DdlBatch::new(&engine);
            Catalog::stage_trigger_drop(tbl, trig, &mut drop_ddl);
            let _ = drop_ddl.commit().unwrap();

            let ov_after = current_trigger_overlay().unwrap();
            assert!(ov_after
                .defs
                .get(&(tbl.to_string(), trig.to_string()))
                .unwrap()
                .is_none());
            assert!(ov_after
                .execs
                .get(&(tbl.to_string(), trig.to_string()))
                .unwrap()
                .is_none());

            let rev_journal = DdlJournal::new(2);
            let mut rec = StatementRecord::default();
            rec.catalog_ops = vec![
                (
                    format!("trigger_rowmut:{tbl}:{trig}").into_bytes(),
                    StagedCatalogOp::Put(exec_bytes),
                ),
                (
                    format!("trigger:{tbl}:{trig}").into_bytes(),
                    StagedCatalogOp::Put(def_bytes),
                ),
            ];
            rev_journal.record_statement(&engine, rec).unwrap();
            let rev_ov = rev_journal.inner.lock().trigger_overlay.clone();
            assert!(rev_ov.defs.get(&(tbl.to_string(), trig.to_string())).unwrap().is_some());
            assert!(rev_ov
                .execs
                .get(&(tbl.to_string(), trig.to_string()))
                .unwrap()
                .is_some());
        }
    }
}
