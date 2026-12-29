//! sprinter 6bc4a4040eb7 (phase B4): a branch is a fork. Copy-on-write at the
//! parent's write.
//!
//! Plan `docs/plans/BRANCH_ISOLATION.md` D5, spec
//! `docs/plans/specs/B4_branch_fork_point.md`. Branch reads stay what B2 defined:
//! main's current rows with each level's overlay applied, nearest level winning.
//! What makes that a fork is the WRITE side: before a level `P` (main, or a
//! branch) changes a row a live child `C` of `P` sees, what `C` sees goes into
//! `C`'s own overlay, marked as a copy (`bfrz:`) so MERGE never takes it for a
//! change.
//!
//! # Where it runs
//!
//! Every write of a store passes through its `WriteGate`, and every component
//! that holds the raw `Arc<DB>` shares one gate. With no live child the gate
//! pays one atomic load ([`super::write_gate`]). With one, a batch goes through
//! `WriteGate::write_frozen`, on the writer's own thread:
//!
//! 1. [`BranchFreeze::row_touches`] walks the batch's keys. `data:{t}:{r}` is a
//!    row of main, `bdata:{P}:{t}:{r}` and `bdel:{P}:{t}:{r}` a row of `P`; a
//!    level no live branch depends on is ignored. Other keys (indexes, versions,
//!    counters, sequences, catalog) cost a prefix comparison. No row key: the
//!    batch is applied with nothing taken.
//! 2. The registry is taken shared, for the rest of the write.
//! 3. [`BranchFreeze::stage`] takes the batch's locks, and for each row and each
//!    live child decides whether the child still reads the row from `P`, reads
//!    `P`'s pre-image, and adds the child's keys to the batch.
//! 4. The batch is applied, the children's write generations move.
//!
//! So the frozen copy and `P`'s change are one write group in the ordinary case,
//! and a standby receives them together; its applier treats them like any other
//! bytes (`KeyClass::BranchData`, `BranchDel`, `BranchFrozen`), and a standby
//! never runs this: nothing installs a hook on a store that does not accept
//! writes. A promoted standby opens as a primary, and the registry is rebuilt
//! from the branch registry at that open.
//!
//! # What a row's copy is
//!
//! `P`'s view of the row read before the batch is applied, decoded for the key it
//! came from and sealed for the key it goes to, never copied as stored bytes. A
//! reference into side storage (a dictionary code, a content hash, a columnar
//! slot) is resolved to its value: an overlay holds logical rows. `P` sees nothing
//! there: a tombstone, also marked. A row the child already holds an entry for, on
//! its own level or on a merged level between it and `P`, is the child's, and is
//! left alone; so is a table the child, or such a level, defines isolated or
//! dropped: it never reads `P`'s rows.
//!
//! A statement that writes one row twice in one batch gets one copy: the rows of a
//! batch are deduplicated first. A transaction on `P` staged before a fork and
//! committed after it reads its pre-image at commit, through here: that is the
//! state at the fork, or the child already holds a copy from an earlier commit.
//! A rollback writes nothing, so nothing happens.
//!
//! A copy does not change what any level sees, so the keys the hook writes do not
//! go through the hook: a child of the child reads the same row through it either
//! way.
//!
//! # Serialization: the row stripes and the table locks
//!
//! Between "the child has no entry" and the write, a concurrent write of the
//! child's own row would be overwritten by the copy. And two writers of a parent's
//! row must not both read a pre-image. So a row's check and its write happen under
//! one of [`ROW_STRIPES`] mutexes, picked by table and row, whatever the level:
//! `P`'s writer and `C`'s writer of a row meet there, and two writers of one row
//! on two levels of a chain are ordered. Stripes are taken in ascending order.
//!
//! A batch of more than [`BIG_BATCH_ROWS`] rows would want most of the stripes, and
//! stall the writers of every table. So it takes none: it excludes the writers of its
//! own tables instead, with a per-table lock small batches take shared and it takes
//! exclusively. [`TABLE_LOCKS`] locks, picked by a hash of the table's name, so two
//! tables share one by chance alone. No level matters to them, as none does to a
//! stripe. A store with no live child reaches none of this.
//!
//! # Lock order
//!
//! Outermost first, taken in this order and only this order:
//!
//! 1. a schema statement's place in the fork fence
//!    ([`BranchFreeze::enter_schema_statement`], a count, not held as a lock). Entered
//!    before anything below. A thread whose transaction already holds a writer lock
//!    does not wait for a fork that is waiting for the running statements (it enters,
//!    and the fork waits for it too), only for a fork that is registering, which waits
//!    for no writer lock: so a fork never waits, through a statement in the fence, for
//!    a lock held by a thread that waits for the fork. Every wait here has a lock
//!    wait's budget (`lock_timeout`, `statement_timeout`, cancel);
//! 2. statement-long: a branch's drain section (`BranchDrains`), then the writer locks
//!    of spec R5.1 (`storage::table_locks`, per level and table, sorted within a
//!    level). A parent branch's schema statement takes a child's after its own
//!    (`StorageEngine::freeze_table_into_children`), and a merge the target's, then
//!    the source's, then the target's other children's: parent before child, always,
//!    and a branch's statement takes no lock of another level; then spec R5.4's row
//!    write locks of main's rows (`storage::row_locks`), taken after the statement's
//!    table locks, in any order between rows (a cycle of waiters is refused, 40P01), and
//!    never waited for while holding anything below;
//! 3. a definition stripe ([`BranchFreeze::lock_definition`]), for a frozen record;
//! 4. the registry, shared, for the rest of the write;
//! 5. the hook's table locks of the batch, in ascending index, shared or exclusive;
//! 6. the row stripes of the batch, in ascending index, a small batch only;
//! 7. a dictionary's read lock for a reference, and RocksDB.
//!
//! Nothing that waits for a table lock or a stripe holds anything the holder needs:
//! the holder of 5 and 6 takes nothing further but 7, and no write nests inside
//! another. Every writer lock of 2 is taken before 3: no thread waits for one while
//! it holds a stripe, the registry or a hook lock. A new branch takes the registry
//! exclusively for an instant, which is exactly the drain the creation needs (see
//! `StorageEngine::create_branch_at_snapshot`): it holds no lock of 2 to 6 while it
//! waits, only the fence, which no writer of rows asks for.
//!
//! R5.1's detector looks at the writer's own keys, before the hook adds the
//! children's copies: those are the parent statement's, under its writer lock on the
//! parent's table, and ordered against the child's own writers by 5 and 6. A
//! statement of the child cannot hold the parent's lock. Copies written apart from
//! the writer's batch (chunks, a side write's) go through no detector.
//!
//! # A big batch
//!
//! One write group may not grow without bound: `DROP TABLE` of a large table is one
//! batch of a delete per row, and a transaction can stage many rows. A batch of more
//! than [`FREEZE_CHUNK_ROWS`] rows (or that is already large, or whose copies are)
//! is frozen BEFORE it is applied, in writes of their own of at most
//! [`FREEZE_CHUNK_ROWS`] rows and [`FREEZE_CHUNK_BYTES`] bytes. Its table locks are
//! taken once and held through all of those writes and the batch's own: one let go
//! early would let a parent's writer of one of its rows decide "the child has no
//! entry" and land its copy after the batch, over the child's own write. So the writers
//! of those tables wait for it, and writers of other tables do not. Readers stay
//! consistent at every boundary because a copy equals what the child already sees. A crash between chunks
//! leaves copies, which nothing mistakes for a change, and the parent's batch
//! unapplied. So memory is the batch plus one chunk, whatever the table's size, and
//! the hook never grows a batch that is near the write-group limit: a merge's or a
//! materialization's last batch keeps what it was validated against.
//!
//! # What a reader must do
//!
//! A reader of a level reads main FIRST and the overlay AFTER: if it saw a parent's
//! new row, the copy of the old one is already there. A cached overlay cannot do
//! that, so `BranchFreeze::mark_in_flight` says a level's table has a copy on the
//! way, and `BranchView::committed_overlay` then loads from storage. A cached copy
//! is invalidated by the write generation the hook moves after the write.
//!
//! # Definitions
//!
//! Rows are frozen here. A table's DEFINITION is frozen on the way into a statement,
//! because the gate is too late for it: `DROP TABLE` has torn its ART registration
//! down by the time its batch gets here, and a definition's unique rules live there.
//! It does not need the statement's batch either: the copy equals what the child
//! sees, so a statement that then fails, or a crash, leaves it true.
//!
//! * Main changing a table (`StorageEngine::freeze_definitions_for_children`, from
//!   the catalog funnels): each live child that reads the table through main gets a
//!   marked record of the definition, not isolated: main stays what it reads the rows
//!   from, and the rows main rewrites or drops are frozen here as they go. A table main
//!   is creating gets a marked tombstone.
//! * A branch changing a table (`StorageEngine::freeze_table_into_children`, from its
//!   schema statements): every such change makes that branch's table isolated or
//!   dropped, so from then on it reads nothing from above, and a child could no longer
//!   read its unchanged rows through it. So the child first takes all of them
//!   (`BranchView::materialize`, in chunks, marked) and an isolated, marked record. It
//!   then depends on nothing above itself for that table.
//!
//! A marked record is what MERGE skips, like a marked row. What a batch only copies
//! (it marks the rows it writes) changes no level's view, so it freezes nothing for the
//! level's own children: this is also why a child's materialization does not cascade.
//!
//! A schema statement on main is wholly before a fork of main or wholly after it, so a
//! child's definition and rows always come from the same side of it. A statement that
//! rewrites rows and changes the definition in several writes could otherwise straddle
//! the registration: it froze no definition, for it saw no child, and the child then
//! took copies of the old rows and read the new definition. So the statement enters
//! [`BranchFreeze::enter_schema_statement`] before it looks for children, and the
//! creation of a branch of main holds new ones out and waits for the running ones
//! ([`BranchFreeze::hold_schema_statements`]) across the registration. One that ran
//! finished before the child existed; one that starts afterwards finds it. A new one
//! whose transaction holds writer locks is let in while the creation still waits for
//! the running ones (it is one more to wait for), never once it registers.
//!
//! # The fork record, and a branch from before all this
//!
//! A branch created by an earlier release has no fork record and nothing frozen. The
//! hook treats it like any other from the first open on, so it reads what its parent
//! held then, and is a fork from there on. MERGE still refuses it for any table it
//! changed rows of: nothing says what they were written for.

use super::branch_catalog::{
    branch_table_key, known_incarnation, BranchTableDefinition, BranchTableRecord, BranchTableState,
};
use super::branch_view::{self, branch_frozen_key, branch_row_key, branch_tombstone_key, BranchView};
use super::catalog::TableShapeChange;
use super::content_addr::ContentAddressedStore;
use super::dictionary::DictionaryManager;
use super::write_gate::WriteGate;
use super::{tde, BranchManager, Catalog, ColumnarStore, StorageEngine, BRANCH_DRAIN_TIMEOUT};
use crate::crypto::KeyManager;
use crate::{Error, Result, Schema, Tuple, Value};
use dashmap::DashMap;
use parking_lot::{Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use rocksdb::{WriteBatch, WriteBatchIterator, DB};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Upper bound on cached catalog `(level, table)` records on [`BranchFreeze`].
const RECORD_CACHE_MAX_ENTRIES: usize = 8_192;
/// 256 rows (`4 * 64` bits) per compact bitset page (32 bytes per page).
const ROW_BITSET_PAGE_SHIFT: u32 = 8;
const ROW_BITSET_PAGE_WORDS: usize = 4;
/// Upper bound on bitset pages cached per `(level, table)`.
const MAX_ROW_BITSET_PAGES: usize = 65_536;

/// Bounded per-`(level, table)` positive membership tracker for committed `bdata:`/`bdel:` rows.
#[derive(Default)]
struct CompactRowBitset {
    pages: HashMap<u64, [u64; ROW_BITSET_PAGE_WORDS]>,
}

impl CompactRowBitset {
    #[inline]
    fn contains(&self, row: u64) -> bool {
        let page = row >> ROW_BITSET_PAGE_SHIFT;
        let Some(words) = self.pages.get(&page) else {
            return false;
        };
        let offset = (row as usize) & 255;
        let word_idx = offset >> 6;
        let bit = 1u64 << (offset & 63);
        words.get(word_idx).is_some_and(|w| (*w & bit) != 0)
    }

    #[inline]
    fn insert(&mut self, row: u64) {
        let page = row >> ROW_BITSET_PAGE_SHIFT;
        if !self.pages.contains_key(&page) && self.pages.len() >= MAX_ROW_BITSET_PAGES {
            // Eviction stays sound: missing a bit only falls back to RocksDB `get_pinned`.
            self.pages.clear();
        }
        let offset = (row as usize) & 255;
        let word_idx = offset >> 6;
        let bit = 1u64 << (offset & 63);
        let words = self.pages.entry(page).or_insert([0u64; ROW_BITSET_PAGE_WORDS]);
        if let Some(slot) = words.get_mut(word_idx) {
            *slot |= bit;
        }
    }
}

/// Main's id in the branch registry (`BranchRegistry::new`). `data:` keys are its
/// rows; it has no `bdata:` level of its own.
pub const MAIN_LEVEL: u64 = 1;

/// How many row stripes. A batch of more rows than this takes most of them.
const ROW_STRIPES: usize = 256;

/// How many definition stripes.
const DEFINITION_STRIPES: usize = 64;

/// How many per-table locks; see "Serialization" in the module docs.
const TABLE_LOCKS: usize = 1024;

/// A batch of more rows than this excludes the writers of its tables, and takes no
/// row stripes.
const BIG_BATCH_ROWS: usize = 64;

/// The most rows frozen in one write.
const FREEZE_CHUNK_ROWS: usize = 10_000;

/// The most bytes of copies in one write of their own.
const FREEZE_CHUNK_BYTES: usize = 64 * 1024 * 1024;

/// A batch this large gets its copies in writes of their own: it may be a merge's
/// table or a materialization's last batch, validated against the write-group limit.
const INLINE_BATCH_LIMIT: usize = 64 * 1024 * 1024;

/// The most bytes of copies added to the batch they freeze for.
const INLINE_COPIES_LIMIT: usize = 16 * 1024 * 1024;

/// A level as the hook knows it. Merged levels stay while a live branch reads
/// through them (B3: M4, M5).
#[derive(Debug, Clone, Copy)]
struct Node {
    parent: u64,
    /// Written to, and read as a branch: Active, or merged with an intent (an
    /// `ABORT` puts it back, so it must not have moved).
    live: bool,
    /// Zero-Hook MVCC child of `MAIN_LEVEL`: parent writes do not freeze rows for it.
    mvcc_no_freeze: bool,
    /// `AS OF` fork timestamp on `main` while this root branch (or its descendants) read via MVCC.
    mvcc_fork_ts: Option<u64>,
}

/// A live branch that reads through a level.
#[derive(Debug, Clone)]
pub struct LiveChild {
    /// The branch.
    pub(crate) id: u64,
    /// The levels between the parent and it, it last: merged ones, whose overlays
    /// it still reads.
    pub(crate) path: Vec<u64>,
}

/// Which levels exist, as of the last create, drop or merge.
#[derive(Debug, Default)]
pub struct Registry {
    nodes: HashMap<u64, Node>,
    all_children: HashMap<u64, Arc<[LiveChild]>>,
    row_freeze_children: HashMap<u64, Arc<[LiveChild]>>,
    chains: HashMap<u64, Arc<[u64]>>,
}

impl Registry {
    fn recompute(&mut self) {
        // A merged level with no live branch under it is gone from here.
        loop {
            let parents: HashSet<u64> = self.nodes.values().map(|node| node.parent).collect();
            let before = self.nodes.len();
            self.nodes.retain(|id, node| node.live || parents.contains(id));
            if self.nodes.len() == before {
                break;
            }
        }
        let mut children: HashMap<u64, Vec<LiveChild>> = HashMap::new();
        let mut chains: HashMap<u64, Arc<[u64]>> = HashMap::new();
        for (&id, node) in &self.nodes {
            let mut chain = vec![id];
            let mut cursor = node.parent;
            let mut hops = 0usize;
            while let Some(parent) = self.nodes.get(&cursor) {
                chain.push(cursor);
                cursor = parent.parent;
                hops += 1;
                if hops > self.nodes.len() {
                    break;
                }
            }
            chain.reverse();
            chains.insert(id, Arc::from(chain));
            if !node.live {
                continue;
            }
            let mut path = vec![id];
            let mut parent = node.parent;
            let mut hops = 0usize;
            while let Some(level) = self.nodes.get(&parent).filter(|level| !level.live) {
                path.insert(0, parent);
                parent = level.parent;
                hops += 1;
                if hops > self.nodes.len() {
                    break;
                }
            }
            children.entry(parent).or_default().push(LiveChild { id, path });
        }
        let mut row_freeze_children = HashMap::new();
        for (&parent, kids) in &children {
            let filtered: Vec<LiveChild> = if parent == MAIN_LEVEL {
                kids.iter()
                    .filter(|kid| {
                        let root_id = kid
                            .path
                            .iter()
                            .copied()
                            .find(|&lvl| lvl != MAIN_LEVEL)
                            .unwrap_or(kid.id);
                        !self.nodes.get(&root_id).is_some_and(|n| n.mvcc_no_freeze)
                    })
                    .cloned()
                    .collect()
            } else {
                kids.clone()
            };
            if !filtered.is_empty() {
                row_freeze_children.insert(parent, Arc::from(filtered));
            }
        }
        self.all_children = children.into_iter().map(|(id, kids)| (id, Arc::from(kids))).collect();
        self.row_freeze_children = row_freeze_children;
        self.chains = chains;
    }

    fn any_live(&self) -> bool {
        self.nodes.values().any(|node| node.live)
    }

    fn needs_row_freeze(&self) -> bool {
        !self.row_freeze_children.is_empty()
    }

    /// All live branches reading through `level` (for DDL definition freezing & cleanup).
    pub(crate) fn children_of(&self, level: u64) -> Option<&Arc<[LiveChild]>> {
        self.all_children.get(&level)
    }

    /// Live branches requiring eager row copy-on-parent-write when `level` mutates rows.
    pub(crate) fn row_freeze_children_of(&self, level: u64) -> Option<&Arc<[LiveChild]>> {
        self.row_freeze_children.get(&level)
    }

    /// `level`'s chain, oldest first, ending with it; main is not in it.
    pub(crate) fn chain_of(&self, level: u64) -> Option<&Arc<[u64]>> {
        self.chains.get(&level)
    }

    pub(crate) fn mvcc_fork_ts(&self, level: u64) -> Option<u64> {
        self.nodes.get(&level).and_then(|node| node.mvcc_fork_ts)
    }

    fn knows(&self, level: u64) -> bool {
        level == MAIN_LEVEL || self.nodes.contains_key(&level)
    }
}

/// What a batch does to rows, by (level, table).
#[derive(Debug, Default)]
pub struct RowTouches {
    groups: BTreeMap<(u64, String), TableTouches>,
}

#[derive(Debug, Default)]
struct TableTouches {
    rows: BTreeSet<u64>,
    /// Rows this batch marks as copies (`bfrz:` puts). They do not change what the
    /// level sees: see [`BranchFreeze::stage`].
    copies: BTreeSet<u64>,
    /// Committed `bdata:`/`bdel:` puts to record into `known_rows` once applied.
    row_puts: BTreeSet<u64>,
}

impl RowTouches {
    pub(crate) fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// One row of main.
    fn main_row(table: &str, row: u64) -> Self {
        let mut touches = Self::default();
        touches
            .groups
            .entry((MAIN_LEVEL, table.to_string()))
            .or_default()
            .rows
            .insert(row);
        touches
    }
}

struct TouchCollector(RowTouches);

impl TouchCollector {
    fn note(&mut self, key: &[u8], put: bool) {
        // One or two byte comparisons for a key that is not a row's.
        let first = key.first().copied();
        if first == Some(b'd') {
            if let Some(rest) = key.strip_prefix(b"data:".as_slice()) {
                if let Some((table, row)) = table_and_row(rest) {
                    self.touch(MAIN_LEVEL, table, row, false);
                }
            }
            return;
        }
        if first != Some(b'b') {
            return;
        }
        let (rest, frozen) = if let Some(rest) = key.strip_prefix(b"bdata:".as_slice()) {
            (rest, false)
        } else if let Some(rest) = key.strip_prefix(b"bdel:".as_slice()) {
            (rest, false)
        } else if let Some(rest) = key.strip_prefix(b"bfrz:".as_slice()) {
            (rest, true)
        } else {
            return;
        };
        let Some((level, rest)) = level_and_rest(rest) else {
            return;
        };
        let Some((table, row)) = table_and_row(rest) else {
            return;
        };
        if frozen {
            if put {
                self.0
                    .groups
                    .entry((level, table.to_string()))
                    .or_default()
                    .copies
                    .insert(row);
            }
            return;
        }
        self.touch(level, table, row, put);
    }

    fn touch(&mut self, level: u64, table: &str, row: u64, put_branch_entry: bool) {
        if crate::sql::temp_tables::is_temp_key(table) {
            return;
        }
        let group = self.0.groups.entry((level, table.to_string())).or_default();
        group.rows.insert(row);
        if put_branch_entry {
            group.row_puts.insert(row);
        }
    }
}

impl WriteBatchIterator for TouchCollector {
    fn put(&mut self, key: Box<[u8]>, _value: Box<[u8]>) {
        self.note(&key, true);
    }

    fn delete(&mut self, key: Box<[u8]>) {
        self.note(&key, false);
    }
}

/// `{table}:{row}`. A table's name may hold a ':'; a row id is the digits after the
/// last one.
fn table_and_row(rest: &[u8]) -> Option<(&str, u64)> {
    let text = std::str::from_utf8(rest).ok()?;
    let (table, row) = text.rsplit_once(':')?;
    if table.is_empty() || row.is_empty() || !row.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Some((table, row.parse().ok()?))
}

/// `{level}:{rest}` with a decimal level. Anything else is not this format (the
/// binary keys of the `BranchTransaction` API, which no SQL path writes).
pub fn level_and_rest(rest: &[u8]) -> Option<(u64, &[u8])> {
    let colon = rest.iter().position(|byte| *byte == b':')?;
    let digits = rest.get(..colon)?;
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let level = std::str::from_utf8(digits).ok()?.parse().ok()?;
    Some((level, rest.get(colon + 1..)?))
}

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn row_stripe(table_hash: u64, row: u64) -> usize {
    let mixed = (table_hash ^ row).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (mixed >> 56) as usize % ROW_STRIPES
}

fn table_lock(table_hash: u64) -> usize {
    (table_hash % TABLE_LOCKS as u64) as usize
}

/// See the module docs. One per engine that accepts writes.
pub struct BranchFreeze {
    engine_id: u64,
    key_manager: Option<Arc<KeyManager>>,
    dictionaries: Arc<DictionaryManager>,
    snapshots: Option<std::sync::Weak<super::time_travel::SnapshotManager>>,
    schema_generation: Arc<AtomicU64>,
    active: Arc<AtomicBool>,
    any_live: AtomicBool,
    registry: RwLock<Registry>,
    /// One creation at a time, through its drain.
    creating: Mutex<()>,
    /// Main's schema statements against a fork of main: see "Definitions" in the
    /// module docs.
    schema_statements: Mutex<SchemaStatements>,
    schema_statements_changed: Condvar,
    table_locks: Vec<RwLock<()>>,
    stripes: Vec<Mutex<()>>,
    definition_stripes: Vec<Mutex<()>>,
    /// (level, table) with a copy on its way; see the module docs.
    in_flight: DashMap<(u64, String), usize>,
    in_flight_total: AtomicUsize,
    /// Generation-stamped catalog state cache per `(level, table)`.
    record_cache: DashMap<(u64, String), (u64, Option<Arc<BranchTableRecord>>)>,
    /// Bounded positive membership tracker of committed `bdata:`/`bdel:` rows per `(level, table)`.
    known_rows: DashMap<(u64, String), RwLock<CompactRowBitset>>,
}

/// See [`BranchFreeze::schema_statements`].
#[derive(Debug, Default)]
struct SchemaStatements {
    /// Running on main now.
    running: usize,
    /// A branch of main waits for the running ones: new ones wait too, but a
    /// statement whose transaction holds writer locks, which a running one may be
    /// waiting for (see [`BranchFreeze::enter_schema_statement`]).
    held: bool,
    /// None is running and the branch registers: every new one waits. The
    /// registration waits for writes in the gate, never for a writer lock.
    closed: bool,
}

/// New schema statements on main wait while this lives, and none is running.
#[must_use]
pub struct SchemaStatementsHeld<'f> {
    freeze: &'f BranchFreeze,
}

impl Drop for SchemaStatementsHeld<'_> {
    fn drop(&mut self) {
        let mut statements = self.freeze.schema_statements.lock();
        statements.held = false;
        statements.closed = false;
        drop(statements);
        self.freeze.schema_statements_changed.notify_all();
    }
}

impl std::fmt::Debug for BranchFreeze {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BranchFreeze")
            .field("engine_id", &self.engine_id)
            .field("active", &self.active.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl BranchFreeze {
    /// A hook with no levels. `active` is the gate's flag.
    pub(crate) fn new(
        engine_id: u64,
        key_manager: Option<Arc<KeyManager>>,
        dictionaries: Arc<DictionaryManager>,
        snapshots: Option<std::sync::Weak<super::time_travel::SnapshotManager>>,
        schema_generation: Arc<AtomicU64>,
        active: Arc<AtomicBool>,
    ) -> Self {
        Self {
            engine_id,
            key_manager,
            dictionaries,
            snapshots,
            schema_generation,
            active,
            any_live: AtomicBool::new(false),
            registry: RwLock::new(Registry::default()),
            creating: Mutex::new(()),
            schema_statements: Mutex::new(SchemaStatements::default()),
            schema_statements_changed: Condvar::new(),
            table_locks: (0..TABLE_LOCKS).map(|_| RwLock::new(())).collect(),
            stripes: (0..ROW_STRIPES).map(|_| Mutex::new(())).collect(),
            definition_stripes: (0..DEFINITION_STRIPES).map(|_| Mutex::new(())).collect(),
            in_flight: DashMap::new(),
            in_flight_total: AtomicUsize::new(0),
            record_cache: DashMap::new(),
            known_rows: DashMap::new(),
        }
    }

    /// The engine this hook belongs to.
    pub(crate) fn engine_id(&self) -> u64 {
        self.engine_id
    }

    fn sync_flags(&self, registry: &Registry) -> bool {
        self.any_live.store(registry.any_live(), Ordering::SeqCst);
        self.active.swap(registry.needs_row_freeze(), Ordering::SeqCst)
    }

    pub(crate) fn has_any_live(&self) -> bool {
        self.any_live.load(Ordering::SeqCst)
    }

    pub(crate) fn root_mvcc_fork_ts(&self, root_id: u64) -> Option<u64> {
        self.registry.read().mvcc_fork_ts(root_id)
    }

    pub(crate) fn mvcc_roots_below(&self, horizon: u64) -> Vec<(u64, u64)> {
        let registry = self.registry.read();
        registry
            .nodes
            .iter()
            .filter_map(|(&id, node)| {
                node.mvcc_fork_ts
                    .filter(|&fork_ts| fork_ts < horizon)
                    .map(|fork_ts| (id, fork_ts))
            })
            .collect()
    }

    /// Enable eager copy-on-parent-write for `root_id` while keeping `mvcc_fork_ts` intact
    /// until background materialization finishes. Returns prior `active` flag state.
    pub(crate) fn enable_eager_freeze_for_mvcc_root(&self, root_id: u64) -> bool {
        let mut registry = self.registry.write();
        if let Some(node) = registry.nodes.get_mut(&root_id) {
            node.mvcc_no_freeze = false;
        }
        registry.recompute();
        self.sync_flags(&registry)
    }

    /// Finish transitioning `root_id` out of MVCC fork-point reads once all diffs are materialized.
    pub(crate) fn clear_mvcc_fork_ts(&self, root_id: u64) {
        let mut registry = self.registry.write();
        if let Some(node) = registry.nodes.get_mut(&root_id) {
            node.mvcc_fork_ts = None;
            node.mvcc_no_freeze = false;
        }
        registry.recompute();
        self.sync_flags(&registry);
    }

    /// Keep `root_id` in lineage with zero `main` write-freeze hooks once fully detached or expired.
    pub(crate) fn mark_detached_no_freeze(&self, root_id: u64) {
        let mut registry = self.registry.write();
        if let Some(node) = registry.nodes.get_mut(&root_id) {
            if node.parent == MAIN_LEVEL {
                node.mvcc_fork_ts = None;
                node.mvcc_no_freeze = true;
            }
        }
        registry.recompute();
        self.sync_flags(&registry);
    }

    #[inline]
    fn known_row_present(&self, level: u64, table: &str, row: u64) -> bool {
        let key = (level, table.to_string());
        self.known_rows
            .get(&key)
            .is_some_and(|bitset| bitset.read().contains(row))
    }

    pub(crate) fn note_row_present(&self, level: u64, table: &str, row: u64) {
        let key = (level, table.to_string());
        if let Some(bitset) = self.known_rows.get(&key) {
            bitset.write().insert(row);
            return;
        }
        let bitset = self
            .known_rows
            .entry(key)
            .or_insert_with(|| RwLock::new(CompactRowBitset::default()));
        bitset.write().insert(row);
    }

    pub(crate) fn note_rows_present(&self, level: u64, table: &str, rows: impl IntoIterator<Item = u64>) {
        let mut iter = rows.into_iter().peekable();
        if iter.peek().is_none() {
            return;
        }
        let key = (level, table.to_string());
        let bitset = self
            .known_rows
            .entry(key)
            .or_insert_with(|| RwLock::new(CompactRowBitset::default()));
        let mut guard = bitset.write();
        for row in iter {
            guard.insert(row);
        }
    }

    fn note_rows_present_batch(&self, entries: &[(u64, String, u64)]) {
        if entries.is_empty() {
            return;
        }
        for (level, table, row) in entries {
            self.note_row_present(*level, table, *row);
        }
    }

    pub(crate) fn invalidate_record_cache(&self, level: u64, table: &str) {
        self.record_cache.remove(&(level, table.to_string()));
    }

    pub(crate) fn forget_table_rows(&self, level: u64, table: &str) {
        let key = (level, table.to_string());
        self.known_rows.remove(&key);
        self.record_cache.remove(&key);
    }

    pub(crate) fn forget_level(&self, level: u64) {
        self.known_rows.retain(|(cached_level, _), _| *cached_level != level);
        self.record_cache.retain(|(cached_level, _), _| *cached_level != level);
    }

    // ---- the registry ----

    /// Rebuild from the branch registry, at open: `(id, parent, live)`.
    #[allow(dead_code)]
    pub(crate) fn rebuild(&self, levels: impl IntoIterator<Item = (u64, u64, bool)>) {
        self.rebuild_with_mvcc_detached(
            levels
                .into_iter()
                .map(|(id, parent, live)| (id, parent, live, None, false)),
        );
    }

    /// Rebuild from the branch registry, at open: `(id, parent, live, mvcc_fork_ts)`.
    #[allow(dead_code)]
    pub(crate) fn rebuild_with_mvcc(&self, levels: impl IntoIterator<Item = (u64, u64, bool, Option<u64>)>) {
        self.rebuild_with_mvcc_detached(
            levels
                .into_iter()
                .map(|(id, parent, live, mvcc_fork_ts)| (id, parent, live, mvcc_fork_ts, false)),
        );
    }

    /// Rebuild from the branch registry, at open: `(id, parent, live, mvcc_fork_ts, detached_no_freeze)`.
    pub(crate) fn rebuild_with_mvcc_detached(
        &self,
        levels: impl IntoIterator<Item = (u64, u64, bool, Option<u64>, bool)>,
    ) {
        let mut registry = self.registry.write();
        registry.nodes = levels
            .into_iter()
            .map(|(id, parent, live, mvcc_fork_ts, detached_no_freeze)| {
                (
                    id,
                    Node {
                        parent,
                        live,
                        mvcc_no_freeze: (mvcc_fork_ts.is_some() || detached_no_freeze) && parent == MAIN_LEVEL,
                        mvcc_fork_ts: mvcc_fork_ts.filter(|_| parent == MAIN_LEVEL),
                    },
                )
            })
            .collect();
        registry.recompute();
        self.sync_flags(&registry);
        self.known_rows.clear();
        self.record_cache.clear();
    }

    /// One creation at a time: `register` and the drain that follows it.
    pub(crate) fn creation_lock(&self, timeout: Duration) -> Option<MutexGuard<'_, ()>> {
        self.creating.try_lock_for(timeout)
    }

    /// Register a branch that requires eager row copy-on-parent-write.
    pub(crate) fn register(&self, id: u64, parent: u64, timeout: Duration) -> Option<bool> {
        self.register_with_mvcc(id, parent, None, timeout)
    }

    /// A branch is being created: from when this returns, every write of its
    /// parent freezes for it (unless `mvcc_fork_ts` is `Some(_)` and `parent == MAIN_LEVEL`),
    /// and no write that read the registry without it is still running.
    /// Returns whether `active` was already up: if it was not and `active` is now set,
    /// the caller waits for unhooked writes (`WriteGate::wait_for_unhooked_writes`). `None`: timed out.
    pub(crate) fn register_with_mvcc(
        &self,
        id: u64,
        parent: u64,
        mvcc_fork_ts: Option<u64>,
        timeout: Duration,
    ) -> Option<bool> {
        let mut registry = self.registry.try_write_for(timeout)?;
        let mvcc = mvcc_fork_ts.filter(|_| parent == MAIN_LEVEL);
        registry.nodes.insert(
            id,
            Node {
                parent,
                live: true,
                mvcc_no_freeze: mvcc.is_some(),
                mvcc_fork_ts: mvcc,
            },
        );
        registry.recompute();
        Some(self.sync_flags(&registry))
    }

    /// A branch published without a drain (a manager with no engine in front of
    /// it): writes freeze for it from now on. A no-op for one already registered.
    pub(crate) fn note_published(&self, id: u64, parent: u64) {
        let mut registry = self.registry.write();
        if registry.nodes.contains_key(&id) {
            return;
        }
        registry.nodes.insert(
            id,
            Node {
                parent,
                live: true,
                mvcc_no_freeze: false,
                mvcc_fork_ts: None,
            },
        );
        registry.recompute();
        self.sync_flags(&registry);
    }

    /// A branch is gone. When this returns, no write that could still freeze into
    /// it is running: its keys can be deleted.
    pub(crate) fn remove(&self, id: u64) {
        let mut registry = self.registry.write();
        registry.nodes.remove(&id);
        registry.recompute();
        self.sync_flags(&registry);
        self.forget_level(id);
    }

    /// A merge of `id` finished. It stays in its live descendants' chains, read and
    /// never written; with none it is gone. As [`Self::remove`] for what is running.
    pub(crate) fn retire(&self, id: u64) {
        let mut registry = self.registry.write();
        if let Some(node) = registry.nodes.get_mut(&id) {
            node.live = false;
        }
        registry.recompute();
        self.sync_flags(&registry);
    }

    /// The chain of every live branch: the levels it reads through, oldest first, its
    /// own last.
    pub(crate) fn live_chains(&self) -> Vec<Vec<u64>> {
        let registry = self.registry.read();
        let mut chains: Vec<Vec<u64>> = registry
            .nodes
            .iter()
            .filter(|(_, node)| node.live)
            .filter_map(|(id, _)| registry.chain_of(*id).map(|chain| chain.to_vec()))
            .collect();
        chains.sort_unstable();
        chains
    }

    /// All live branches that read through `level`, and `level`'s own chain.
    pub(crate) fn children_and_chain(&self, level: u64) -> (Vec<LiveChild>, Vec<u64>) {
        let registry = self.registry.read();
        let children = registry
            .children_of(level)
            .map(|kids| kids.to_vec())
            .unwrap_or_default();
        let chain = registry.chain_of(level).map(|chain| chain.to_vec()).unwrap_or_default();
        (children, chain)
    }

    /// Live branches requiring eager row freeze from `level`.
    pub(crate) fn row_freeze_children(&self, level: u64) -> Vec<LiveChild> {
        let registry = self.registry.read();
        registry
            .row_freeze_children_of(level)
            .map(|kids| kids.to_vec())
            .unwrap_or_default()
    }

    /// The registry, shared, for one write. See the module docs.
    pub(crate) fn registry_for_write(&self) -> RwLockReadGuard<'_, Registry> {
        self.registry.read()
    }

    /// Wait for the writes that hold the registry, for at most `timeout`.
    pub(crate) fn wait_for_writers(&self, timeout: Duration) -> bool {
        self.registry.try_write_for(timeout).is_some()
    }

    /// Serialize a level's change of a table's definition with a parent's freeze
    /// of it: the check that the level has no record of its own and the write of
    /// the copy are one step. These stripes are not the rows': a definition's
    /// write may carry rows, which take theirs under this.
    pub(crate) fn lock_definition(&self, table: &str) -> MutexGuard<'_, ()> {
        let index = fnv1a(table.as_bytes()) as usize % DEFINITION_STRIPES;
        match self.definition_stripes.get(index) {
            Some(stripe) => stripe.lock(),
            // The index is reduced by the length just above.
            None => self.creating.lock(),
        }
    }

    // ---- main's schema statements and a fork of main ----

    /// A schema statement on main starts: it waits while a branch of main registers,
    /// at most `timeout`. Call before looking for children. False: the time ran out,
    /// and it did not enter.
    ///
    /// `holds_locks`: its transaction holds writer locks already (its own earlier DDL,
    /// or a write). It does not wait for a branch that is still waiting for the running
    /// statements: one of them may be waiting for those locks, and it would wait for the
    /// branch, the branch for that statement, and that statement for it. It runs, and
    /// the branch waits for it as for the others. It waits only while the branch
    /// registers, which waits for no writer lock.
    pub(crate) fn enter_schema_statement(&self, timeout: Duration, holds_locks: bool) -> bool {
        let deadline = Instant::now() + timeout;
        let mut statements = self.schema_statements.lock();
        while statements.closed || (statements.held && !holds_locks) {
            if self
                .schema_statements_changed
                .wait_until(&mut statements, deadline)
                .timed_out()
            {
                return false;
            }
        }
        statements.running += 1;
        true
    }

    /// A statement [`Self::enter_schema_statement`] let in is finished.
    pub(crate) fn leave_schema_statement(&self) {
        let mut statements = self.schema_statements.lock();
        statements.running = statements.running.saturating_sub(1);
        drop(statements);
        self.schema_statements_changed.notify_all();
    }

    /// A branch of main is about to register: keep new schema statements out, and
    /// wait for the running ones. `None`: the time ran out, and nothing is held.
    pub(crate) fn hold_schema_statements(&self, timeout: Duration) -> Option<SchemaStatementsHeld<'_>> {
        let deadline = Instant::now() + timeout;
        let mut statements = self.schema_statements.lock();
        while statements.held {
            if self
                .schema_statements_changed
                .wait_until(&mut statements, deadline)
                .timed_out()
            {
                return None;
            }
        }
        statements.held = true;
        while statements.running > 0 {
            if self
                .schema_statements_changed
                .wait_until(&mut statements, deadline)
                .timed_out()
                && statements.running > 0
            {
                statements.held = false;
                drop(statements);
                self.schema_statements_changed.notify_all();
                return None;
            }
        }
        // From here nobody enters, a statement holding locks included: none is
        // running, and none may start until the registration is over.
        statements.closed = true;
        Some(SchemaStatementsHeld { freeze: self })
    }

    /// For the tests: is a branch of main waiting for, or holding out, the schema
    /// statements?
    pub(crate) fn fork_fence_held(&self) -> bool {
        self.schema_statements.lock().held
    }

    // ---- what a reader asks ----

    /// Is a copy on its way into `table` on one of `levels`? One relaxed load when
    /// nothing is.
    pub(crate) fn in_flight(&self, levels: &[u64], table: &str) -> bool {
        if self.in_flight_total.load(Ordering::SeqCst) == 0 {
            return false;
        }
        levels
            .iter()
            .any(|level| self.in_flight.contains_key(&(*level, table.to_string())))
    }

    fn mark_in_flight(&self, level: u64, table: &str) {
        self.in_flight_total.fetch_add(1, Ordering::SeqCst);
        *self.in_flight.entry((level, table.to_string())).or_insert(0) += 1;
    }

    fn unmark_in_flight(&self, level: u64, table: &str) {
        if let dashmap::mapref::entry::Entry::Occupied(mut entry) = self.in_flight.entry((level, table.to_string())) {
            let remaining = entry.get().saturating_sub(1);
            if remaining == 0 {
                entry.remove();
            } else {
                *entry.get_mut() = remaining;
            }
        }
        self.in_flight_total.fetch_sub(1, Ordering::SeqCst);
    }

    // ---- one write ----

    /// What `batch` does to rows. Nothing at all for a batch of other keys.
    pub(crate) fn row_touches(batch: &WriteBatch) -> RowTouches {
        let mut collector = TouchCollector(RowTouches::default());
        batch.iterate(&mut collector);
        collector.0
    }

    /// Freeze for `touches`, before `batch` is applied. See the module docs. The
    /// returned work holds the batch's locks and what readers were told; it is
    /// dropped after the batch was applied. On an error the batch must not be applied,
    /// and nothing a child sees has changed.
    pub(crate) fn stage<'f>(
        &'f self,
        registry: &Registry,
        db: &DB,
        touches: &RowTouches,
        batch: &mut WriteBatch,
        flush: &mut dyn FnMut(WriteBatch) -> Result<()>,
    ) -> Result<FreezeWork<'f>> {
        let mut work = FreezeWork {
            freeze: self,
            marked: HashSet::new(),
            shared_tables: Vec::new(),
            alone_tables: Vec::new(),
            stripes: Vec::new(),
            inline_present: Vec::new(),
            side_present: Vec::new(),
        };
        for ((level, table), rows) in &touches.groups {
            if *level != MAIN_LEVEL && registry.knows(*level) {
                for &row in &rows.row_puts {
                    work.inline_present.push((*level, table.clone(), row));
                }
            }
        }
        // (group, table hash, row, copy), only levels something depends on.
        let groups: Vec<(&(u64, String), &TableTouches, u64)> = touches
            .groups
            .iter()
            .filter(|((level, _), rows)| registry.knows(*level) && !rows.rows.is_empty())
            .map(|(group, rows)| (group, rows, fnv1a(group.1.as_bytes())))
            .collect();
        let mut flat: Vec<(usize, u64)> = Vec::new();
        for (index, (_, rows, _)) in groups.iter().enumerate() {
            flat.extend(rows.rows.iter().map(|row| (index, *row)));
        }
        let inline = flat.len() <= FREEZE_CHUNK_ROWS && batch.size_in_bytes() <= INLINE_BATCH_LIMIT;
        let mut context = FreezeContext::new(self, db, registry);
        let mut side = WriteBatch::default();
        let mut inline_bytes = 0usize;
        // Once, in ascending order, for the whole batch: "Lock order" in the module docs.
        let big = flat.len() > BIG_BATCH_ROWS;
        let tables: BTreeSet<usize> = groups.iter().map(|group| table_lock(group.2)).collect();
        for lock in tables.iter().filter_map(|index| self.table_locks.get(*index)) {
            if big {
                work.alone_tables.push(lock.write());
            } else {
                work.shared_tables.push(lock.read());
            }
        }
        if !big {
            let wanted: BTreeSet<usize> = flat
                .iter()
                .filter_map(|(index, row)| groups.get(*index).map(|group| row_stripe(group.2, *row)))
                .collect();
            work.stripes = wanted
                .iter()
                .filter_map(|index| self.stripes.get(*index))
                .map(|stripe| stripe.lock())
                .collect();
        }
        for chunk in flat.chunks(FREEZE_CHUNK_ROWS) {
            for (index, row) in chunk {
                let Some(((level, table), rows, _)) = groups.get(*index) else {
                    continue;
                };
                if rows.copies.contains(row) {
                    continue;
                }
                let is_inline_target = inline && inline_bytes < INLINE_COPIES_LIMIT;
                let target: &mut WriteBatch = if is_inline_target { &mut *batch } else { &mut side };
                let before = target.size_in_bytes();
                context.freeze_row(&mut work, *level, table, *row, target, is_inline_target)?;
                if inline {
                    inline_bytes = inline_bytes.saturating_add(target.size_in_bytes().saturating_sub(before));
                }
                if side.size_in_bytes() >= FREEZE_CHUNK_BYTES {
                    flush(std::mem::take(&mut side))?;
                    self.note_rows_present_batch(&work.side_present);
                    work.side_present.clear();
                }
            }
            if !side.is_empty() {
                flush(std::mem::take(&mut side))?;
                self.note_rows_present_batch(&work.side_present);
                work.side_present.clear();
            }
        }
        Ok(work)
    }
}

/// A batch's freeze, until the batch was applied. See [`BranchFreeze::stage`].
pub struct FreezeWork<'f> {
    freeze: &'f BranchFreeze,
    marked: HashSet<(u64, String)>,
    shared_tables: Vec<RwLockReadGuard<'f, ()>>,
    alone_tables: Vec<RwLockWriteGuard<'f, ()>>,
    stripes: Vec<MutexGuard<'f, ()>>,
    inline_present: Vec<(u64, String, u64)>,
    side_present: Vec<(u64, String, u64)>,
}

impl FreezeWork<'_> {
    pub(crate) fn finish(mut self, applied_ok: bool) {
        if !self.side_present.is_empty() {
            self.freeze.note_rows_present_batch(&self.side_present);
            self.side_present.clear();
        }
        if applied_ok && !self.inline_present.is_empty() {
            self.freeze.note_rows_present_batch(&self.inline_present);
        }
        self.inline_present.clear();
    }
}

impl Drop for FreezeWork<'_> {
    fn drop(&mut self) {
        for (level, table) in self.marked.drain() {
            // In this order: whoever finds the mark gone finds the generation moved.
            branch_view::bump_write_generation(self.freeze.engine_id, level, &table);
            self.freeze.unmark_in_flight(level, &table);
        }
        self.stripes.clear();
        self.shared_tables.clear();
        self.alone_tables.clear();
    }
}

/// A level's rows as a reader of it sees them, by what its chain says of a table.
#[derive(Clone)]
struct ViewScope {
    /// The chain position rows are read from; the chain's length for none.
    first_level: usize,
    include_main: bool,
    /// The defining record of an isolated table: what its key index covers.
    isolated: Option<Arc<BranchTableRecord>>,
}

/// What one batch has read, so a table costs its records once.
struct FreezeContext<'a> {
    freeze: &'a BranchFreeze,
    db: &'a DB,
    registry: &'a Registry,
    records: HashMap<(u64, String), Option<Arc<BranchTableRecord>>>,
    scopes: HashMap<(u64, String), ViewScope>,
    main_schemas: HashMap<String, Arc<Schema>>,
}

impl<'a> FreezeContext<'a> {
    fn new(freeze: &'a BranchFreeze, db: &'a DB, registry: &'a Registry) -> Self {
        Self {
            freeze,
            db,
            registry,
            records: HashMap::new(),
            scopes: HashMap::new(),
            main_schemas: HashMap::new(),
        }
    }

    fn key_manager(&self) -> Option<&KeyManager> {
        self.freeze.key_manager.as_deref()
    }

    fn present(&self, key: &[u8]) -> Result<bool> {
        Ok(self
            .db
            .get_pinned(key)
            .map_err(|e| Error::storage(format!("Get failed: {e}")))?
            .is_some())
    }

    fn record(&mut self, level: u64, table: &str) -> Result<Option<Arc<BranchTableRecord>>> {
        let cache_key = (level, table.to_string());
        if let Some(record) = self.records.get(&cache_key) {
            return Ok(record.clone());
        }
        let gen = self.freeze.schema_generation.load(Ordering::Acquire);
        if let Some(entry) = self.freeze.record_cache.get(&cache_key) {
            if entry.0 == gen {
                let record = entry.1.clone();
                self.records.insert(cache_key, record.clone());
                return Ok(record);
            }
        }
        let key = branch_table_key(level, table);
        let raw = self
            .db
            .get(&key)
            .map_err(|e| Error::storage(format!("Get failed: {e}")))?;
        let record = match raw {
            Some(raw) => {
                let plain = tde::open_ref(self.key_manager(), &key, &raw)?;
                Some(Arc::new(BranchTableRecord::decode(table, &plain)?))
            }
            None => None,
        };
        if self.freeze.schema_generation.load(Ordering::Acquire) == gen {
            if self.freeze.record_cache.len() >= RECORD_CACHE_MAX_ENTRIES {
                self.freeze.record_cache.clear();
            }
            self.freeze
                .record_cache
                .insert(cache_key.clone(), (gen, record.clone()));
        }
        self.records.insert(cache_key, record.clone());
        Ok(record)
    }

    /// Does some level of `path` own `table`: an isolated definition, or a drop? It
    /// then reads nothing of the table from above, so there is nothing to freeze.
    fn path_hides_table(&mut self, path: &[u64], table: &str) -> Result<bool> {
        for level in path {
            if let Some(record) = self.record(*level, table)? {
                if record.isolated || matches!(record.state, BranchTableState::Dropped) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Does some level of `path` hold an entry for the row? Then the branch at its
    /// end reads it from there.
    fn path_holds_row(&self, path: &[u64], table: &str, row: u64) -> Result<bool> {
        for level in path {
            if self.freeze.known_row_present(*level, table, row) {
                return Ok(true);
            }
            if self.present(&branch_tombstone_key(*level, table, row))?
                || self.present(&branch_row_key(*level, table, row))?
            {
                self.freeze.note_row_present(*level, table, row);
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// `BranchView::scope`, of `level`, for rows: what a statement on it reads.
    fn view_scope(&mut self, level: u64, table: &str) -> Result<ViewScope> {
        let cache_key = (level, table.to_string());
        if let Some(scope) = self.scopes.get(&cache_key) {
            return Ok(scope.clone());
        }
        let chain: Arc<[u64]> = match self.registry.chain_of(level) {
            Some(chain) => Arc::clone(chain),
            None => Arc::from(Vec::new()),
        };
        let mut scope = ViewScope {
            first_level: 0,
            include_main: true,
            isolated: None,
        };
        for (index, chain_level) in chain.iter().enumerate().rev() {
            let Some(record) = self.record(*chain_level, table)? else {
                continue;
            };
            if matches!(record.state, BranchTableState::Dropped) {
                scope.first_level = chain.len();
                scope.include_main = false;
            } else if record.isolated {
                scope.first_level = index;
                scope.include_main = false;
                scope.isolated = Some(record);
            }
            break;
        }
        self.scopes.insert(cache_key, scope.clone());
        Ok(scope)
    }

    fn main_row_at_fork(&mut self, root_level: u64, table: &str, row: u64, fork_ts: u64) -> Result<Option<Vec<u8>>> {
        let fork_schema = self
            .record(root_level, table)?
            .and_then(|rec| rec.definition().map(|d| d.schema.clone()));
        let Some(snapshots) = self.freeze.snapshots.as_ref().and_then(std::sync::Weak::upgrade) else {
            return Err(Error::storage(
                "SnapshotManager unavailable for MVCC branch pre-image lookup",
            ));
        };
        let Some(mut tuple) =
            snapshots.read_row_tuple_at_snapshot_until(table, row, fork_ts, fork_ts, fork_schema.as_ref())?
        else {
            return Ok(None);
        };
        tuple.row_id = None;
        tuple.branch_id = None;
        bincode::serialize(&tuple)
            .map(Some)
            .map_err(|e| Error::storage(format!("Failed to serialize tuple: {e}")))
    }

    /// `level`'s view of the row before the batch, as logical row bytes.
    fn parent_view(&mut self, level: u64, table: &str, row: u64, scope: &ViewScope) -> Result<Option<Vec<u8>>> {
        if level != MAIN_LEVEL {
            let chain: Arc<[u64]> = match self.registry.chain_of(level) {
                Some(chain) => Arc::clone(chain),
                None => Arc::from(Vec::new()),
            };
            let levels = chain.get(scope.first_level..).unwrap_or(&[]);
            for chain_level in levels.iter().rev() {
                if self.present(&branch_tombstone_key(*chain_level, table, row))? {
                    return Ok(None);
                }
                let key = branch_row_key(*chain_level, table, row);
                let raw = self
                    .db
                    .get(&key)
                    .map_err(|e| Error::storage(format!("Get failed: {e}")))?;
                if let Some(raw) = raw {
                    return Ok(Some(tde::open_ref(self.key_manager(), &key, &raw)?.into_owned()));
                }
            }
            if !scope.include_main {
                return Ok(None);
            }
            if let Some((root, fork_ts)) = chain
                .iter()
                .copied()
                .find(|&lvl| lvl != MAIN_LEVEL)
                .and_then(|root| self.registry.mvcc_fork_ts(root).map(|ts| (root, ts)))
            {
                return self.main_row_at_fork(root, table, row, fork_ts);
            }
        }
        self.main_row(table, row)
    }

    /// Main's row, with its references into side storage resolved: an overlay holds
    /// logical rows.
    fn main_row(&mut self, table: &str, row: u64) -> Result<Option<Vec<u8>>> {
        let key = format!("data:{table}:{row}").into_bytes();
        let raw = self
            .db
            .get(&key)
            .map_err(|e| Error::storage(format!("Get failed: {e}")))?;
        let Some(raw) = raw else {
            return Ok(None);
        };
        let plain = tde::open_ref(self.key_manager(), &key, &raw)?.into_owned();
        let mut tuple: Tuple =
            bincode::deserialize(&plain).map_err(|e| Error::storage(format!("Failed to deserialize tuple: {e}")))?;
        if !tuple.values.iter().any(is_storage_reference) {
            return Ok(Some(plain));
        }
        let schema = self.schema_for_references(table)?;
        resolve_tuple_references(self.db, &self.freeze.dictionaries, table, row, &schema, &mut tuple)?;
        Ok(Some(bincode::serialize(&tuple).map_err(|e| {
            Error::storage(format!("Failed to serialize tuple: {e}"))
        })?))
    }

    /// The columns a row's references are resolved by: the catalog's record, as it
    /// is before this batch.
    fn schema_for_references(&mut self, table: &str) -> Result<Arc<Schema>> {
        if let Some(schema) = self.main_schemas.get(table) {
            return Ok(Arc::clone(schema));
        }
        let schema = load_schema_for_references(self.db, self.key_manager(), table)?;
        self.main_schemas.insert(table.to_string(), Arc::clone(&schema));
        Ok(schema)
    }

    /// One row of `level`, for each live branch that reads it through `level`.
    fn freeze_row(
        &mut self,
        work: &mut FreezeWork<'_>,
        level: u64,
        table: &str,
        row: u64,
        target: &mut WriteBatch,
        inline_target: bool,
    ) -> Result<()> {
        let Some(children) = self.registry.row_freeze_children_of(level).map(Arc::clone) else {
            return Ok(());
        };
        let mut scope: Option<ViewScope> = None;
        let mut parent_pre_image: Option<Option<Vec<u8>>> = None;
        let mut mvcc_pre_images: HashMap<(u64, u64), Option<Vec<u8>>> = HashMap::new();
        for child in children.iter() {
            if self.path_hides_table(&child.path, table)? || self.path_holds_row(&child.path, table, row)? {
                continue;
            }
            if scope.is_none() {
                scope = Some(self.view_scope(level, table)?);
            }
            let Some(view) = scope.clone() else {
                continue;
            };
            let pre: Option<Vec<u8>> = if level == MAIN_LEVEL {
                if let Some((root, fork_ts)) = child
                    .path
                    .iter()
                    .copied()
                    .find(|&lvl| lvl != MAIN_LEVEL)
                    .and_then(|root| self.registry.mvcc_fork_ts(root).map(|ts| (root, ts)))
                {
                    if let Some(cached) = mvcc_pre_images.get(&(root, fork_ts)) {
                        cached.clone()
                    } else {
                        let loaded = self.main_row_at_fork(root, table, row, fork_ts)?;
                        mvcc_pre_images.insert((root, fork_ts), loaded.clone());
                        loaded
                    }
                } else {
                    if parent_pre_image.is_none() {
                        parent_pre_image = Some(self.parent_view(level, table, row, &view)?);
                    }
                    parent_pre_image.clone().flatten()
                }
            } else {
                if parent_pre_image.is_none() {
                    parent_pre_image = Some(self.parent_view(level, table, row, &view)?);
                }
                parent_pre_image.clone().flatten()
            };
            if work.marked.insert((child.id, table.to_string())) {
                self.freeze.mark_in_flight(child.id, table);
            }
            stage_copy(self.key_manager(), target, child.id, table, row, pre.as_deref(), &view)?;
            let present = if inline_target {
                &mut work.inline_present
            } else {
                &mut work.side_present
            };
            present.push((child.id, table.to_string(), row));
        }
        Ok(())
    }
}

fn load_schema_for_references(db: &DB, key_manager: Option<&KeyManager>, table: &str) -> Result<Arc<Schema>> {
    let key = format!("meta:table:{table}").into_bytes();
    let raw = db
        .get(&key)
        .map_err(|e| Error::storage(format!("Get failed: {e}")))?
        .ok_or_else(|| {
            Error::storage(format!(
                "a row of table '{table}' holds a reference into side storage, and the table has no definition"
            ))
        })?;
    let plain = tde::open_ref(key_manager, &key, &raw)?;
    let schema: Schema =
        bincode::deserialize(&plain).map_err(|e| Error::storage(format!("Failed to deserialize schema: {e}")))?;
    Ok(Arc::new(schema))
}

fn resolve_tuple_references(
    db: &DB,
    dictionaries: &DictionaryManager,
    table: &str,
    row: u64,
    schema: &Schema,
    tuple: &mut Tuple,
) -> Result<()> {
    for (position, column) in schema.columns.iter().enumerate() {
        let Some(value) = tuple.values.get(position) else {
            break;
        };
        let resolved = match value {
            Value::DictRef { dict_id } => {
                Some(Value::String(dictionaries.decode(db, table, &column.name, *dict_id)?))
            }
            Value::CasRef { hash } => Some(ContentAddressedStore::resolve(db, hash, &column.data_type)?),
            Value::ColumnarRef => ColumnarStore::get(db, table, &column.name, row)?,
            _ => None,
        };
        if let (Some(resolved), Some(slot)) = (resolved, tuple.values.get_mut(position)) {
            *slot = resolved;
        }
    }
    Ok(())
}

/// A reference into side storage, which only a main row can hold.
fn is_storage_reference(value: &Value) -> bool {
    matches!(value, Value::DictRef { .. } | Value::CasRef { .. } | Value::ColumnarRef)
}

/// The keys of one frozen row of `level`: the image or the tombstone, the marker,
/// and, for a table some level defines isolated, the key index a probe of it needs.
fn stage_copy(
    key_manager: Option<&KeyManager>,
    target: &mut WriteBatch,
    level: u64,
    table: &str,
    row: u64,
    image: Option<&[u8]>,
    scope: &ViewScope,
) -> Result<()> {
    match image {
        Some(plain) => {
            let key = branch_row_key(level, table, row);
            let sealed = tde::seal_row_value(key_manager, &key, plain)?;
            target.put(&key, sealed.as_ref());
            if let Some(definition) = scope.isolated.as_ref().and_then(|record| record.definition()) {
                let sets = branch_view::key_index_sets(definition);
                if !sets.is_empty() {
                    let tuple: Tuple = bincode::deserialize(plain)
                        .map_err(|e| Error::storage(format!("Failed to deserialize tuple: {e}")))?;
                    for set in &sets {
                        if let Some(encoded) = branch_view::encode_positions(&tuple, &set.positions) {
                            target.put(branch_view::key_index_key(level, table, set, &encoded, row), b"");
                        }
                    }
                }
            }
        }
        None => target.put(branch_tombstone_key(level, table, row), b""),
    }
    target.put(branch_frozen_key(level, table, row), b"");
    Ok(())
}

// ---------------------------------------------------------------------------
// What the engine asks of it
// ---------------------------------------------------------------------------

/// A level's copy of a definition: `None`, a tombstone: the table was not visible
/// there. Its `parent_*` are the copied definition's: when the level later changes
/// the table itself, MERGE compares them with the target, which has moved.
fn frozen_record(definition: Option<(BranchTableDefinition, u64)>, isolated: bool) -> BranchTableRecord {
    match definition {
        Some((definition, fingerprint)) => BranchTableRecord {
            parent_fingerprint: Some(fingerprint),
            parent_incarnation: known_incarnation(definition.incarnation),
            state: BranchTableState::Defined(definition),
            isolated,
            frozen: true,
            created: false,
            added_columns: Vec::new(),
        },
        None => BranchTableRecord {
            state: BranchTableState::Dropped,
            isolated: true,
            frozen: true,
            parent_fingerprint: None,
            parent_incarnation: None,
            created: false,
            added_columns: Vec::new(),
        },
    }
}

impl StorageEngine {
    /// Build this engine's hook from the branch registry and hand it to the gate
    /// and the manager. `None` when branching is unavailable.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn install_branch_freeze(
        engine_id: u64,
        gate: &WriteGate,
        key_manager: Option<&Arc<KeyManager>>,
        dictionaries: &Arc<DictionaryManager>,
        manager: &RwLock<Option<Arc<BranchManager>>>,
        snapshots: &Arc<super::time_travel::SnapshotManager>,
        schema_generation: &Arc<AtomicU64>,
        time_travel_enabled: bool,
    ) -> Result<Option<Arc<BranchFreeze>>> {
        let guard = manager.read();
        let Some(manager) = guard.as_ref() else {
            return Ok(None);
        };
        let freeze = Arc::new(BranchFreeze::new(
            engine_id,
            key_manager.cloned(),
            Arc::clone(dictionaries),
            Some(Arc::downgrade(snapshots)),
            Arc::clone(schema_generation),
            gate.freeze_flag(),
        ));
        freeze.rebuild_with_mvcc_detached(manager.levels_for_freeze(time_travel_enabled)?);
        manager.install_freeze(Arc::clone(&freeze));
        gate.install_freeze(Arc::clone(&freeze));
        Ok(Some(freeze))
    }

    /// Whether a statement on a level can race a parent's write: a reader takes main
    /// first and then asks the levels (the module docs). On a standby the applier's
    /// groups do the same to it. One atomic load on a store with no branch.
    pub(crate) fn branch_reads_may_race(&self) -> bool {
        self.branch_freeze().is_some_and(|freeze| freeze.has_any_live()) || self.is_physical_standby()
    }

    /// Sprinter 6bc4a4040eb7 (B4), merged-tree review M12: raise the clock past every
    /// table's recorded change of shape (`meta:table_shape:`). A shape record's time is
    /// a timestamp no snapshot record or version carries, and the clock is seeded from
    /// those at an open: after a crash in a `RENAME`'s purge (nothing written after the
    /// rename's batch), the reopened or promoted node's clock started below it, and an
    /// anchor taken after the rename was refused as from before it. At every open, and
    /// on a standby as the records arrive. A record that does not decode is skipped: it
    /// refuses anchors when read, which is the safe side.
    pub(crate) fn raise_timestamp_past_shape_records(&self) {
        let prefix: &[u8] = b"meta:table_shape:";
        let records = self.db.iterator_opt(
            rocksdb::IteratorMode::From(prefix, rocksdb::Direction::Forward),
            super::time_travel::bounded_read_options(prefix),
        );
        for item in records {
            let Ok((key, raw)) = item else {
                break;
            };
            if !key.starts_with(prefix) {
                break;
            }
            let change = self
                .decode_stored_ref(&key, &raw)
                .ok()
                .and_then(|plain| bincode::deserialize::<TableShapeChange>(&plain).ok());
            if let Some(change) = change {
                self.raise_timestamp(change.changed_at);
            }
        }
    }

    /// For the tests' handshakes: is a branch of main waiting for, or holding out,
    /// main's schema statements (the fork fence)?
    #[doc(hidden)]
    pub fn debug_fork_fence_held(&self) -> bool {
        self.branch_freeze().is_some_and(|freeze| freeze.fork_fence_held())
    }

    /// Is a copy of `table` on its way into one of `levels`?
    pub(crate) fn branch_freeze_in_flight(&self, levels: &[u64], table: &str) -> bool {
        self.branch_freeze()
            .is_some_and(|freeze| freeze.in_flight(levels, table))
    }

    /// A row of main is about to change in a way its `data:` key does not show yet: a
    /// columnar slot is rewritten before the row. Freeze it now, in a write of its own.
    pub(crate) fn freeze_row_before_side_write(&self, table: &str, row: u64) -> Result<()> {
        let Some(freeze) = self.write_gate().active_freeze() else {
            return Ok(());
        };
        let touches = RowTouches::main_row(table, row);
        let gate = self.write_gate();
        let registry = freeze.registry_for_write();
        let mut copies = WriteBatch::default();
        let mut flush = |chunk: WriteBatch| gate.write_without_freeze(&self.db, chunk, None);
        let work = freeze.stage(&registry, &self.db, &touches, &mut copies, &mut flush)?;
        let applied = if copies.is_empty() {
            Ok(())
        } else {
            gate.write_without_freeze(&self.db, copies, None)
        };
        work.finish(applied.is_ok());
        applied
    }

    /// Sprinter 6bc4a4040eb7 (B4) with spec R5.2: how many live branches of main take a
    /// copy of each row of `table` that main rewrites, from the rewrite's own write
    /// (`WriteGate::write_frozen`): the ones that read the table through main. An upper
    /// bound: a child already holding a row takes no copy of it. A rewrite's cap counts
    /// them (`StorageEngine::stage_added_column_rows`).
    pub(crate) fn branches_copying_main_rows(&self, table: &str) -> Result<u64> {
        let Some(freeze) = self.branch_freeze() else {
            return Ok(0);
        };
        let children = freeze.row_freeze_children(MAIN_LEVEL);
        let mut copying = 0u64;
        'children: for child in &children {
            for level in &child.path {
                let hides = self
                    .branch_table_record(*level, table)?
                    .is_some_and(|record| record.isolated || matches!(record.state, BranchTableState::Dropped));
                if hides {
                    continue 'children;
                }
            }
            copying = copying.saturating_add(1);
        }
        Ok(copying)
    }

    /// Main's definition of `table` as a copy takes it. During the log's replay at
    /// open main's index registry is not built yet, so the rules come from what the
    /// catalog records.
    fn main_definition_for_freeze(&self, table: &str) -> Result<Option<(BranchTableDefinition, u64)>> {
        let Some((mut definition, fingerprint)) = self.main_table_definition(table)? else {
            return Ok(None);
        };
        if !self.in_open_recovery() {
            return Ok(Some((definition, fingerprint)));
        }
        definition.unique_rules =
            super::branch_catalog::derive_unique_rules(table, &definition.schema, &definition.constraints);
        let fingerprint = super::branch_catalog::definition_fingerprint(
            &definition.schema,
            &definition.constraints,
            &definition.unique_rules,
        )?;
        Ok(Some((definition, fingerprint)))
    }

    /// Does some level of `path` hold a record of `table`? Read from the store: this
    /// is the check a parent's copy turns on.
    fn path_holds_record(&self, path: &[u64], table: &str) -> Result<bool> {
        for level in path {
            let present = self
                .db
                .get_pinned(branch_table_key(*level, table))
                .map_err(|e| Error::storage(format!("Get failed: {e}")))?
                .is_some();
            if present {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Write `record` as the copy `child` keeps of `table`, unless it (or a merged
    /// level on its way) has a record by now. With it, in its batch, `missing`: main's
    /// missing values for the table (spec R5.2), by column name, which the child's
    /// narrow rows read from then on (`BranchView::row_shape`). Main's own may move or
    /// go: a `DROP COLUMN` shifts their positions, a `RENAME TO` or `DROP TABLE` takes
    /// them away, and the rows the child still reads are the ones from before.
    fn write_frozen_record(
        &self,
        freeze: &BranchFreeze,
        child: &LiveChild,
        table: &str,
        record: &BranchTableRecord,
        missing: &[(String, Value)],
    ) -> Result<()> {
        {
            let _definition = freeze.lock_definition(table);
            if self.path_holds_record(&child.path, table)? {
                return Ok(());
            }
            let value = record.encode()?;
            let sealed = tde::seal(self.key_manager_ref(), &value)?;
            let mut batch = WriteBatch::default();
            batch.put(branch_table_key(child.id, table), sealed.as_ref());
            let missing_key = super::branch_catalog::branch_missing_values_key(child.id, table);
            if missing.is_empty() {
                batch.delete(&missing_key);
            } else {
                let encoded = bincode::serialize(missing)
                    .map_err(|e| Error::storage(format!("Failed to serialize missing values: {e}")))?;
                batch.put(&missing_key, tde::seal(self.key_manager_ref(), &encoded)?.as_ref());
            }
            // Spec R5.3: a write of its own inside a schema statement on main, by
            // design (see `freeze_definitions_for_children`): the copy is what the
            // child already reads through main, so it changes nothing any reader sees,
            // and a statement that fails or a crash after it leaves it true.
            let _side = super::ddl_batch::allow_side_write("a branch's frozen copy of the definition it reads");
            self.write_batch_through_gate(batch)?;
        }
        self.after_branch_catalog_write(child.id, table)
    }

    /// Sprinter 6bc4a4040eb7 (B4): a schema statement on MAIN is about to change
    /// `tables`. Each live branch that reads them through main keeps the definition
    /// it sees (or a tombstone, for a table it does not see). Main stays what it reads
    /// the rows from: the ones main rewrites or drops are frozen as main's writes
    /// reach the gate.
    ///
    /// Not in the gate, and not in the DDL's batch: main's index registry, which
    /// holds a definition's unique rules, is already torn down when a `DROP TABLE`'s
    /// batch gets there. Not needing the batch is what makes that possible: the copy
    /// equals what the branch sees, so a DDL that fails or a crash afterwards leaves
    /// it true.
    ///
    /// The caller entered [`BranchFreeze::enter_schema_statement`] first
    /// (`enter_main_statement`, `enter_main_ddl`) and a new branch of main holds
    /// statements out across its registration, so either this sees the branch, or the
    /// statement finished before the branch existed.
    pub(crate) fn freeze_definitions_for_children(&self, tables: &[&str]) -> Result<()> {
        let Some(freeze) = self.branch_freeze() else {
            return Ok(());
        };
        let (children, _) = freeze.children_and_chain(MAIN_LEVEL);
        for table in tables {
            if crate::sql::temp_tables::is_temp_key(table) {
                continue;
            }
            let mut record: Option<(BranchTableRecord, Vec<(String, Value)>)> = None;
            for child in &children {
                if self.path_holds_record(&child.path, table)? {
                    continue;
                }
                let (copy, missing) = match &record {
                    Some(taken) => taken.clone(),
                    None => {
                        let definition = self.main_definition_for_freeze(table)?;
                        // Spec R5.2: what main's narrow rows of the table read, now,
                        // before the statement changes it; sorted, so every child's
                        // copy is the same bytes.
                        let mut missing: Vec<(String, Value)> = if definition.is_some() {
                            self.stored_missing_values(table)?.into_iter().collect()
                        } else {
                            Vec::new()
                        };
                        missing.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                        (frozen_record(definition, false), missing)
                    }
                };
                self.write_frozen_record(freeze, child, table, &copy, &missing)?;
                record = Some((copy, missing));
            }
        }
        Ok(())
    }

    /// Sprinter 6bc4a4040eb7 (B4): level `level`, a branch, is about to change the
    /// definition of `table`, and from then on it reads none of the table from above
    /// (a `DROP TABLE` or an `ADD COLUMN` make it isolated). Each live branch that
    /// reads the table through it first becomes self-contained for it: every row it
    /// sees goes into its own overlay, marked as a copy, in chunks (`materialize`),
    /// and then the definition, marked too and isolated, so it reads neither `level`
    /// nor anything above it. O(rows it sees), in bounded memory. A crash on the way
    /// leaves marked copies and no record, which is what it read before. One the
    /// table is not visible on gets a tombstone: `level` is creating it.
    ///
    /// The child is held alone for that (its own running statements finish first, and
    /// one of them holding staged writes of the table refuses this 55006), like a
    /// schema statement of its own. Its children read through it and see the same.
    pub(crate) fn freeze_table_into_children(&self, level: u64, table: &str) -> Result<()> {
        let Some(freeze) = self.branch_freeze() else {
            return Ok(());
        };
        let (children, chain) = freeze.children_and_chain(level);
        for child in &children {
            if self.path_holds_record(&child.path, table)? {
                continue;
            }
            let Some(definition) = self.chain_table_definition(&chain, table)? else {
                self.write_frozen_record(freeze, child, table, &frozen_record(None, true), &[])?;
                continue;
            };
            let manager = self
                .branch_manager()
                .ok_or_else(|| Error::storage("BranchManager not initialized"))?;
            let name = manager
                .get_branch_name(child.id)
                .unwrap_or_else(|| child.id.to_string());
            let _alone = self.branch_drains().exclusive(child.id, &name, BRANCH_DRAIN_TIMEOUT)?;
            if branch_view::pending_writers(self.instance_id(), child.id, table) > 0 {
                return Err(Error::branch_table_busy(table, &name));
            }
            // Spec R5.1: the child's writer lock on the table too, in the order a schema
            // statement of the child's takes it (`branch_ddl_preflight`): its rows are
            // rewritten here. What is left to wait for is a transaction of the child that
            // holds the table with nothing staged.
            let _child_lock = self.lock_tables_exclusive(child.id, &[table], "a parent branch's schema statement")?;
            // It may have defined the table while this waited.
            if self.path_holds_record(&child.path, table)? {
                continue;
            }
            let schema = definition.0.schema.clone();
            let record = frozen_record(Some(definition), true);
            let (_, child_chain) = freeze.children_and_chain(child.id);
            let view = BranchView::for_chain(self, name, child_chain)?;
            view.materialize_with(table, &schema, &record, &|| Ok(Vec::new()))?;
        }
        Ok(())
    }

    /// Sprinter 6bc4a4040eb7 (B4): `level` is a branch being created from main with an
    /// anchor in the past, and every later write of main freezes for it already.
    /// Write the difference between the anchor and now into its overlay, table by
    /// table, marked as copies: a row whose value at the anchor differs from its
    /// current one gets the anchor's; a row created since, a tombstone; a row deleted
    /// since (it has a delete event) the anchor's value. A row deleted before delete
    /// events existed has none, and stays deleted before any anchor.
    ///
    /// A table's definition is its current one, as `AS OF` queries are shaped. That
    /// needs the row as it was to be readable under that definition, and a version
    /// written before a `DROP COLUMN`, `RENAME COLUMN`, `RENAME TO`, `SET STORAGE` or
    /// the `REFRESH` of a materialized view is not (`TableShapeChange`): so an anchor
    /// before one is refused, for the whole store, and past one a row whose version at
    /// the anchor is older than it, and which has changed since, is too. One that has
    /// not changed since is what it is now. No record exists for such a statement of an
    /// earlier release: it reads as it always did.
    ///
    /// Spec R5.5: a table with a layout record (`storage::table_layout`, written with
    /// every such change since) is read by it instead, the rule `AS OF` on main reads
    /// by, so the two give the same answer for the same time: a version older than a
    /// `DROP COLUMN` is taken across it (the anchor reads each value under its own
    /// column), a `RENAME COLUMN` moves no position, and only a cut refuses (a rename
    /// of the table or a refresh that swapped its rows; past a rename, a row it
    /// moved that has no version at the anchor and changed since). Representation
    /// changes preserve logical versions. An actual legacy physical version is
    /// refused by the snapshot read, without using mutable current sidecars.
    ///
    /// Memory: one chunk of copies ([`branch_view::materialize_chunk_rows`] rows or
    /// [`branch_view::MATERIALIZE_CHUNK_BYTES`] bytes), plus the ids of the deleted
    /// rows of the table in hand. The branch does not exist until its creation batch,
    /// so a crash on the way leaves keys of an id nothing names and no session can
    /// bind, which the next open reclaims.
    pub(crate) fn materialize_branch_anchor(&self, level: u64, name: &str, anchor: u64) -> Result<()> {
        // Spec R5.1: rows of a level no session can bind until its creation batch, so
        // no statement of it holds, or can take, a lock on its tables.
        let _unlocked = super::table_locks::allow_unlocked_row_writes("a branch's anchor, before it exists");
        let snapshots = self.snapshot_manager();
        let catalog = Catalog::new(self);
        let mut tables = Vec::new();
        for table in catalog.list_main_tables()? {
            if crate::sql::temp_tables::is_temp_key(&table) {
                continue;
            }
            let layout = catalog.durable_table_layout(&table)?;
            let shape = match &layout {
                Some(layout) => {
                    if let Some(cause) = layout.first_cut_after(anchor) {
                        return Err(Error::branch_anchor_before_shape_change(
                            name,
                            &super::table_layout::describe_cut(cause, &table),
                        ));
                    }
                    None
                }
                None => catalog.main_table_shape_change(&table)?,
            };
            if let Some(change) = shape.as_ref().filter(|change| anchor < change.changed_at) {
                return Err(Error::branch_anchor_before_shape_change(name, &change.describe(&table)));
            }
            tables.push((table, shape, layout));
        }
        let mut chunk = AnchorChunk::default();
        for (table, shape, layout) in tables {
            let at = AnchorTable {
                level,
                name,
                table: &table,
                anchor,
                shape: shape.as_ref(),
                layout: layout.as_ref(),
            };
            let deleted = snapshots.rows_with_delete_event(&table)?;
            let prefix = format!("data:{table}:");
            let rows = self.db.iterator_opt(
                rocksdb::IteratorMode::From(prefix.as_bytes(), rocksdb::Direction::Forward),
                super::time_travel::bounded_read_options(prefix.as_bytes()),
            );
            for item in rows {
                let (key, raw) = item.map_err(|e| Error::storage(format!("Iterator error: {e}")))?;
                if !key.starts_with(prefix.as_bytes()) {
                    break;
                }
                let Some(row) = StorageEngine::parse_row_id_after_prefix(&key, prefix.len()) else {
                    continue;
                };
                let current = tde::open_ref(self.key_manager_ref(), &key, &raw)?;
                self.stage_anchor_row(&at, row, Some(current.as_ref()), &mut chunk)?;
            }
            for row in deleted {
                if self
                    .db
                    .get_pinned(StorageEngine::build_data_key(&table, row))
                    .map_err(|e| Error::storage(format!("Get failed: {e}")))?
                    .is_none()
                {
                    self.stage_anchor_row(&at, row, None, &mut chunk)?;
                }
            }
        }
        self.flush_anchor_chunk(&mut chunk)
    }

    /// Can row `row`'s version at the anchor be read under the table's definition now?
    /// `false`: it is older than the table's last change of shape, and the row has not
    /// changed since the anchor, so the row now is what it was. An error: it has.
    fn anchor_version_is_current_shape(&self, at: &AnchorTable<'_>, row: u64) -> Result<bool> {
        let Some(shape) = at.shape else {
            return Ok(true);
        };
        let (at_or_before, changed_since) = self.snapshot_manager().row_events_around(at.table, row, at.anchor)?;
        let unreadable = match at_or_before {
            // Written for another shape. A delete has no image to read. Spec R5.2's
            // pre-image of a rewrite is the row as the rewrite found it: at the anchor
            // only when the rewrite came after it, so after the shape change too (an
            // anchor before that is refused above), and its shape is the current one.
            Some((version, is_delete)) => {
                !is_delete && version != super::time_travel::REWRITE_PRE_IMAGE_TS && version < shape.changed_at
            }
            // Nothing at the anchor under this name, and something since: a row
            // created since, or one a rename left its history behind for. Its id tells.
            None => changed_since && shape.renamed_through_row.is_some_and(|through| row <= through),
        };
        if !unreadable {
            return Ok(true);
        }
        if changed_since {
            return Err(Error::branch_anchor_before_shape_change(
                at.name,
                &shape.describe(at.table),
            ));
        }
        Ok(false)
    }

    /// Spec R5.5: row `row`'s image at the anchor in today's layout, by the table's
    /// layout record, as `AS OF` on main reads it (`StorageEngine::scan_table_at_snapshot`):
    /// a version older than a `DROP COLUMN` taken across it, refused at a cut, and a row
    /// a rename moved here that has no version at the anchor and changed since refused
    /// (`SnapshotManager::history_lost_at`, `AS OF`'s question, asked before the read).
    fn anchor_image_in_layout(
        &self,
        at: &AnchorTable<'_>,
        layout: &super::table_layout::TableLayout,
        row: u64,
    ) -> Result<Option<Vec<u8>>> {
        let snapshots = self.snapshot_manager();
        let refuse = |cause| {
            Error::branch_anchor_before_shape_change(at.name, &super::table_layout::describe_cut(cause, at.table))
        };
        if let Some(cause) = snapshots.history_lost_at(layout, at.table, row, at.anchor)? {
            return Err(refuse(cause));
        }
        match snapshots.read_at_snapshot_sourced(at.table, row, at.anchor)? {
            Some((super::time_travel::ImageSource::Version(written), image)) if layout.changed_since(written) => {
                let mut tuple: Tuple = bincode::deserialize(&image)
                    .map_err(|e| Error::storage(format!("Failed to deserialize a row version: {e}")))?;
                let time = snapshots.version_layout_time(at.table, row, written)?;
                if let Some(cause) = layout.try_bring_forward(time, &mut tuple) {
                    return Err(refuse(cause));
                }
                snapshots.normalize_snapshot_tuple(
                    at.table,
                    row,
                    super::time_travel::ImageSource::Version(written),
                    &mut tuple,
                )?;
                bincode::serialize(&tuple)
                    .map(Some)
                    .map_err(|e| Error::storage(format!("Failed to serialize a row version: {e}")))
            }
            Some((source, image)) => {
                let mut tuple: Tuple = bincode::deserialize(&image)
                    .map_err(|e| Error::storage(format!("Failed to deserialize a row version: {e}")))?;
                if !snapshots.normalize_snapshot_tuple(at.table, row, source, &mut tuple)? {
                    return Ok(Some(image));
                }
                bincode::serialize(&tuple)
                    .map(Some)
                    .map_err(|e| Error::storage(format!("Failed to serialize a logical anchor row: {e}")))
            }
            None => Ok(None),
        }
    }

    fn stage_anchor_row(
        &self,
        at: &AnchorTable<'_>,
        row: u64,
        current: Option<&[u8]>,
        chunk: &mut AnchorChunk,
    ) -> Result<()> {
        let (level, table) = (at.level, at.table);
        let at_anchor = match at.layout {
            Some(layout) => self.anchor_image_in_layout(at, layout, row)?,
            None => {
                if !self.anchor_version_is_current_shape(at, row)? {
                    return Ok(());
                }
                match self
                    .snapshot_manager()
                    .read_at_snapshot_sourced(table, row, at.anchor)?
                {
                    Some((source, image)) => {
                        let mut tuple: Tuple = bincode::deserialize(&image)
                            .map_err(|e| Error::storage(format!("Failed to deserialize an anchor row: {e}")))?;
                        if self
                            .snapshot_manager()
                            .normalize_snapshot_tuple(table, row, source, &mut tuple)?
                        {
                            Some(bincode::serialize(&tuple).map_err(|e| {
                                Error::storage(format!("Failed to serialize a logical anchor row: {e}"))
                            })?)
                        } else {
                            Some(image)
                        }
                    }
                    None => None,
                }
            }
        };
        let row_key = branch_row_key(level, table, row);
        let tombstone_key = branch_tombstone_key(level, table, row);
        // In this order. A main write after the read of `current` froze `current`,
        // which is the anchor's value if they are equal. One before it may have frozen
        // a value that is neither, and only the level's entry tells.
        let same = at_anchor.as_deref() == current;
        if same {
            let held = self
                .db
                .get_pinned(&row_key)
                .map_err(|e| Error::storage(format!("Get failed: {e}")))?
                .is_some()
                || self
                    .db
                    .get_pinned(&tombstone_key)
                    .map_err(|e| Error::storage(format!("Get failed: {e}")))?
                    .is_some();
            if !held {
                return Ok(());
            }
        }
        match at_anchor {
            Some(plain) => {
                let sealed = tde::seal_row_value(self.key_manager_ref(), &row_key, &plain)?;
                chunk.batch.put(&row_key, sealed.as_ref());
                chunk.batch.delete(&tombstone_key);
            }
            None => {
                chunk.batch.delete(&row_key);
                chunk.batch.put(&tombstone_key, b"");
            }
        }
        chunk.batch.put(branch_frozen_key(level, table, row), b"");
        chunk.rows += 1;
        if chunk.rows >= branch_view::materialize_chunk_rows()
            || chunk.batch.size_in_bytes() >= branch_view::MATERIALIZE_CHUNK_BYTES
        {
            self.flush_anchor_chunk(chunk)?;
            self.merge_failpoint_tick(super::branch_catalog::MergeFailSite::Materialize)?;
        }
        Ok(())
    }

    fn flush_anchor_chunk(&self, chunk: &mut AnchorChunk) -> Result<()> {
        if chunk.rows == 0 {
            return Ok(());
        }
        chunk.rows = 0;
        self.write_batch_through_gate(std::mem::take(&mut chunk.batch))
    }

    /// Transition one MVCC root branch into eager copy-on-parent-write overlays across inherited tables.
    pub(crate) fn transition_mvcc_root_to_eager(
        &self,
        freeze: &BranchFreeze,
        manager: &super::branch::BranchManager,
        root_id: u64,
        fork_ts: u64,
    ) -> Result<()> {
        let tables: Vec<String> = Catalog::new(self)
            .list_main_tables()?
            .into_iter()
            .filter(|t| !crate::sql::temp_tables::is_temp_key(t))
            .collect();
        let _side = super::ddl_batch::allow_side_write(
            "materializing MVCC branch fork-point rows before history horizon or mode transition",
        );
        let _unlocked = super::table_locks::allow_unlocked_row_writes(
            "materializing MVCC branch fork-point rows under BranchFreeze table lock",
        );

        let deadline = Instant::now() + BRANCH_DRAIN_TIMEOUT;
        let was_active = freeze.enable_eager_freeze_for_mvcc_root(root_id);
        if !was_active && !self.write_gate().wait_for_unhooked_writes(deadline) {
            let name = manager.get_branch_name(root_id).unwrap_or_else(|| root_id.to_string());
            return Err(Error::branch_create_busy(&name, "main"));
        }
        for table in &tables {
            self.materialize_mvcc_table_for_root(freeze, root_id, fork_ts, table)?;
        }
        manager.clear_branch_mvcc_fork_ts(root_id)?;
        freeze.clear_mvcc_fork_ts(root_id);
        Ok(())
    }

    /// Lazy transition helper: materialize Zero-Hook MVCC root branches before VersionGc
    /// advances `LOW_WATERMARK_KEY` (`only_table = None`), or isolate just `only_table`
    /// when `main` runs `DROP TABLE` / `RENAME TABLE` (`only_table = Some(table)`).
    pub(crate) fn materialize_mvcc_branches_up_to(&self, horizon: u64, only_table: Option<&str>) -> Result<()> {
        if !self.engine_may_write() || !self.write_gate().is_open() {
            return Ok(());
        }
        let Some(freeze) = self.branch_freeze() else {
            return Ok(());
        };
        let mut roots = freeze.mvcc_roots_below(horizon);
        if roots.is_empty() {
            return Ok(());
        }
        let Some(manager) = self.branch_manager() else {
            return Ok(());
        };
        roots.sort_by_key(|&(root_id, fork_ts)| (fork_ts, root_id));

        if let Some(table) = only_table {
            for (root_id, _fork_ts) in roots {
                let meta = match manager.get_branch_by_id(root_id) {
                    Ok(m) if m.state == super::branch::BranchState::Active => m,
                    _ => continue,
                };
                if meta.is_ephemeral_horizon_expired() || meta.is_expired_at(chrono::Utc::now().timestamp_millis()) {
                    continue;
                }
                if let Some(existing) = self.branch_table_record(root_id, table)? {
                    if existing.isolated || matches!(existing.state, BranchTableState::Dropped) {
                        continue;
                    }
                }
                let in_fork = self.branch_fork_record(root_id)?.is_none_or(|f| f.contains_key(table));
                if !in_fork {
                    let record = frozen_record(None, true);
                    self.put_branch_table_record(root_id, table, &record, Default::default(), false)?;
                } else {
                    let _ = self.hydrate_single_branch_table(root_id, table, true, None)?;
                }
            }
            return Ok(());
        }

        for (root_id, fork_ts) in roots {
            if let Ok(meta) = manager.get_branch_by_id(root_id) {
                if meta.storage_mode() == super::branch::BranchStorageMode::Ephemeral {
                    manager.update_branch_metadata_entries(
                        root_id,
                        &[
                            (super::branch::BRANCH_EPHEMERAL_EXPIRED_HORIZON, Some("1".to_string())),
                            (super::branch::BRANCH_MVCC_FORK_TS, None),
                        ],
                    )?;
                    freeze.mark_detached_no_freeze(root_id);
                    manager.note_branch_left_active();
                    continue;
                }
            }
            self.transition_mvcc_root_to_eager(freeze, &manager, root_id, fork_ts)?;
        }
        Ok(())
    }

    fn materialize_mvcc_table_for_root(
        &self,
        freeze: &BranchFreeze,
        root_id: u64,
        fork_ts: u64,
        table: &str,
    ) -> Result<()> {
        let fork_record = self.branch_table_record(root_id, table)?;
        let hides = fork_record
            .as_ref()
            .is_some_and(|record| record.isolated || matches!(record.state, BranchTableState::Dropped));
        if hides {
            return Ok(());
        }
        let fork_schema = fork_record
            .as_ref()
            .and_then(|record| record.definition().map(|d| d.schema.clone()));

        let tlock_idx = table_lock(fnv1a(table.as_bytes()));
        let _tlock = freeze.table_locks.get(tlock_idx).map(|lock| lock.write());

        let scope = ViewScope {
            first_level: 0,
            include_main: true,
            isolated: None,
        };
        let snapshots = self.snapshot_manager();
        let mut schema: Option<Arc<Schema>> = None;
        let mut chunk_batch = WriteBatch::default();
        let mut staged_rows: Vec<u64> = Vec::new();
        let mut marked_in_flight = false;

        let flush_chunk = |batch: &mut WriteBatch, rows: &mut Vec<u64>| -> Result<()> {
            if batch.is_empty() {
                return Ok(());
            }
            self.write_gate()
                .write_without_freeze(&self.db, std::mem::take(batch), None)?;
            freeze.note_rows_present(root_id, table, rows.drain(..));
            Ok(())
        };

        let row_already_held = |row: u64| -> Result<bool> {
            if freeze.known_row_present(root_id, table, row) {
                return Ok(true);
            }
            let held = self
                .db
                .get_pinned(branch_row_key(root_id, table, row))
                .map_err(|e| Error::storage(format!("Get failed: {e}")))?
                .is_some()
                || self
                    .db
                    .get_pinned(branch_tombstone_key(root_id, table, row))
                    .map_err(|e| Error::storage(format!("Get failed: {e}")))?
                    .is_some();
            if held {
                freeze.note_row_present(root_id, table, row);
            }
            Ok(held)
        };

        let stage_diff = |batch: &mut WriteBatch,
                          rows: &mut Vec<u64>,
                          marked: &mut bool,
                          row: u64,
                          at_fork: Option<&Tuple>|
         -> Result<()> {
            if !*marked {
                freeze.mark_in_flight(root_id, table);
                *marked = true;
            }
            let image = match at_fork {
                Some(tuple) => {
                    let mut owned = tuple.clone();
                    owned.row_id = None;
                    owned.branch_id = None;
                    Some(
                        bincode::serialize(&owned)
                            .map_err(|e| Error::storage(format!("Failed to serialize tuple: {e}")))?,
                    )
                }
                None => None,
            };
            stage_copy(
                self.key_manager_ref(),
                batch,
                root_id,
                table,
                row,
                image.as_deref(),
                &scope,
            )?;
            rows.push(row);
            if rows.len() >= branch_view::materialize_chunk_rows()
                || batch.size_in_bytes() >= branch_view::MATERIALIZE_CHUNK_BYTES
            {
                flush_chunk(batch, rows)?;
            }
            Ok(())
        };

        let result: Result<()> = (|| {
            let prefix = format!("data:{table}:");
            let iter = self.db.iterator_opt(
                rocksdb::IteratorMode::From(prefix.as_bytes(), rocksdb::Direction::Forward),
                super::time_travel::bounded_read_options(prefix.as_bytes()),
            );
            for item in iter {
                let (key, raw) = item.map_err(|e| Error::storage(format!("Iterator error: {e}")))?;
                if !key.starts_with(prefix.as_bytes()) {
                    break;
                }
                let Some(row) = StorageEngine::parse_row_id_after_prefix(&key, prefix.len()) else {
                    continue;
                };
                if row_already_held(row)? {
                    continue;
                }
                let plain = tde::open_ref(self.key_manager_ref(), &key, &raw)?;
                let mut current_tuple: Tuple = bincode::deserialize(&plain)
                    .map_err(|e| Error::storage(format!("Failed to deserialize tuple: {e}")))?;
                if current_tuple.values.iter().any(is_storage_reference) {
                    let loaded = match &schema {
                        Some(cached) => Arc::clone(cached),
                        None => {
                            let s = load_schema_for_references(&self.db, self.key_manager_ref(), table)?;
                            schema = Some(Arc::clone(&s));
                            s
                        }
                    };
                    resolve_tuple_references(&self.db, &freeze.dictionaries, table, row, &loaded, &mut current_tuple)?;
                }
                let at_fork =
                    snapshots.read_row_tuple_at_snapshot_until(table, row, fork_ts, fork_ts, fork_schema.as_ref())?;
                if at_fork
                    .as_ref()
                    .is_some_and(|fork_tuple| fork_tuple.values == current_tuple.values)
                {
                    continue;
                }
                stage_diff(
                    &mut chunk_batch,
                    &mut staged_rows,
                    &mut marked_in_flight,
                    row,
                    at_fork.as_ref(),
                )?;
            }

            let deleted_after = snapshots.rows_deleted_after(table, fork_ts)?;
            for row in deleted_after {
                if self
                    .db
                    .get_pinned(StorageEngine::build_data_key(table, row))
                    .map_err(|e| Error::storage(format!("Get failed: {e}")))?
                    .is_some()
                {
                    continue;
                }
                if row_already_held(row)? {
                    continue;
                }
                if let Some(at_fork) =
                    snapshots.read_row_tuple_at_snapshot_until(table, row, fork_ts, fork_ts, fork_schema.as_ref())?
                {
                    stage_diff(
                        &mut chunk_batch,
                        &mut staged_rows,
                        &mut marked_in_flight,
                        row,
                        Some(&at_fork),
                    )?;
                }
            }

            flush_chunk(&mut chunk_batch, &mut staged_rows)?;
            Ok(())
        })();

        if marked_in_flight {
            branch_view::bump_write_generation(freeze.engine_id(), root_id, table);
            freeze.unmark_in_flight(root_id, table);
        }
        result
    }

    /// A merge of `id` finished. Nothing can bind it, and nothing is left to finish
    /// it: its keys go, unless a live branch still reads through it, and then they go
    /// when the last of those does.
    pub(crate) fn retire_merged_branch(&self, id: u64) {
        if let Some(freeze) = self.branch_freeze() {
            freeze.retire(id);
        }
        if let Some(manager) = self.branch_manager() {
            manager.reclaim_merged_chain(Some(id));
        }
    }

    /// At a writable open, after `finish_pending_branch_merges`: finish the reclaim
    /// of every level that is gone. It never fails the open: what is left is retried
    /// at the next one. Returns the keys it deleted.
    pub fn reclaim_dead_branches(&self) -> u64 {
        if !self.engine_may_write() || !self.write_gate().is_open() {
            return 0;
        }
        let Some(manager) = self.branch_manager() else {
            return 0;
        };
        match manager.reclaim_dead_levels() {
            Ok(deleted) => {
                if deleted > 0 {
                    tracing::info!("Reclaimed {} keys of branches that are gone", deleted);
                }
                deleted
            }
            Err(e) => {
                tracing::warn!("Could not finish the reclaim of dropped branches: {}", e);
                0
            }
        }
    }
}

/// One table of a branch's anchor being written.
struct AnchorTable<'a> {
    level: u64,
    /// The branch's name, for a refusal.
    name: &'a str,
    table: &'a str,
    anchor: u64,
    shape: Option<&'a TableShapeChange>,
    /// Spec R5.5: the table's layout record; with one, `shape` is not asked.
    layout: Option<&'a super::table_layout::TableLayout>,
}

/// The batch of a branch's anchor being written.
#[derive(Default)]
struct AnchorChunk {
    batch: WriteBatch,
    rows: usize,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn freeze() -> BranchFreeze {
        BranchFreeze::new(
            u64::MAX,
            None,
            Arc::new(DictionaryManager::new()),
            None,
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicBool::new(false)),
        )
    }

    #[test]
    fn a_batchs_row_keys_are_told_apart_and_deduplicated() {
        let mut batch = WriteBatch::default();
        batch.put(b"data:t:7", b"x");
        batch.delete(b"bdata:12:t:7");
        batch.put(b"bdel:12:t:7", b"");
        batch.put(b"bdata:12:a:b:9", b"x");
        batch.put(b"v:t:7:42", b"x");
        batch.put(b"meta:table:t", b"x");
        batch.put(b"bmeta:12:table:t", b"x");
        batch.put(b"bkey:12:74:70:ab:7", b"");
        batch.delete(b"bdata:\x00\x00\x00\x00\x00\x00\x00\x01:t");
        let touches = BranchFreeze::row_touches(&batch);
        let found: Vec<(u64, String, Vec<u64>)> = touches
            .groups
            .iter()
            .map(|((level, table), rows)| (*level, table.clone(), rows.rows.iter().copied().collect()))
            .collect();
        assert_eq!(
            found,
            vec![
                (MAIN_LEVEL, "t".to_string(), vec![7]),
                (12, "a:b".to_string(), vec![9]),
                (12, "t".to_string(), vec![7]),
            ]
        );
    }

    #[test]
    fn a_marked_row_of_a_batch_is_a_copy() {
        let mut batch = WriteBatch::default();
        batch.put(b"bdata:3:t:1", b"x");
        batch.put(b"bfrz:3:t:1", b"");
        batch.put(b"bdata:3:t:2", b"x");
        batch.delete(b"bfrz:3:t:2");
        let touches = BranchFreeze::row_touches(&batch);
        let group = touches.groups.get(&(3, "t".to_string())).unwrap();
        assert!(group.copies.contains(&1));
        assert!(!group.copies.contains(&2), "clearing a marker is not a copy");
        assert_eq!(group.rows.len(), 2);
    }

    /// Exact decimal ids: 1 is not 12, and a binary key is no level at all.
    #[test]
    fn a_level_is_its_decimal_id() {
        let level = |text: &str| {
            level_and_rest(text.as_bytes()).map(|(id, rest)| (id, String::from_utf8_lossy(rest).into_owned()))
        };
        let row = |text: &str| table_and_row(text.as_bytes()).map(|(table, id)| (table.to_string(), id));
        assert_eq!(level("12:t:1"), Some((12, "t:1".to_string())));
        assert_eq!(level("1:t:1"), Some((1, "t:1".to_string())));
        assert_eq!(level("\u{0}\u{0}:t"), None);
        assert_eq!(level(":t"), None);
        assert_eq!(row("t:x"), None);
        assert_eq!(row("a:b:3"), Some(("a:b".to_string(), 3)));
    }

    fn stage_rows_of(freeze: &BranchFreeze, db: &DB, table: &str, rows: u64) -> bool {
        let mut batch = WriteBatch::default();
        for row in 1..=rows {
            batch.put(format!("data:{table}:{row}"), b"x");
        }
        let touches = BranchFreeze::row_touches(&batch);
        let registry = freeze.registry_for_write();
        let mut flush = |_: WriteBatch| -> Result<()> { Ok(()) };
        let work = freeze.stage(&registry, db, &touches, &mut batch, &mut flush).unwrap();
        // While a batch holds its locks: can a one-row writer of another table run?
        // Its table's lock, shared, and its row's stripe.
        let other = table_lock(fnv1a(b"another_table"));
        let free = freeze.table_locks[other].try_read().is_some()
            && freeze.stripes.iter().all(|stripe| stripe.try_lock().is_some());
        // And what does this batch exclude of its own table?
        let own = table_lock(fnv1a(table.as_bytes()));
        let alone = freeze.table_locks[own].try_read().is_none();
        let shared = freeze.table_locks[own].try_write().is_none();
        assert!(shared, "a writer of the table is excluded either way from going alone");
        drop(work);
        assert!(freeze.table_locks[own].try_write().is_some(), "released");
        assert_eq!(alone, rows > BIG_BATCH_ROWS as u64, "{rows} rows");
        free
    }

    /// The review's N4: a big batch excludes its own tables, and a writer of another
    /// table goes on. Before, it held every row stripe it touched: nearly all of them.
    #[test]
    fn a_big_batch_excludes_the_writers_of_its_own_tables_only() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let freeze = freeze();
        freeze.rebuild([(2, MAIN_LEVEL, true)]);
        assert!(
            stage_rows_of(&freeze, &db, "big", 5_000),
            "a writer of another table waited for a big batch"
        );
        assert!(
            !stage_rows_of(&freeze, &db, "small", 3),
            "a small batch holds the stripes of its rows"
        );
    }

    /// A running statement keeps a fork out; a fork registering keeps new ones out.
    #[test]
    fn a_schema_statement_and_a_fork_of_main_take_turns() {
        let freeze = freeze();
        let short = Duration::from_millis(5);
        assert!(freeze.enter_schema_statement(short, false));
        assert!(
            freeze.enter_schema_statement(short, false),
            "statements do not exclude each other"
        );
        assert!(freeze.hold_schema_statements(short).is_none(), "two are running");
        // It gave up, and holds nothing.
        assert!(freeze.enter_schema_statement(short, false));
        freeze.leave_schema_statement();
        freeze.leave_schema_statement();
        freeze.leave_schema_statement();
        let held = freeze.hold_schema_statements(short).expect("none is running");
        assert!(!freeze.enter_schema_statement(short, false), "held out");
        assert!(
            !freeze.enter_schema_statement(short, true),
            "a registering fork holds out a statement holding locks too"
        );
        assert!(freeze.hold_schema_statements(short).is_none(), "one at a time");
        drop(held);
        assert!(freeze.enter_schema_statement(short, false));
        freeze.leave_schema_statement();
    }

    /// The review's M1: a fork waiting for a running statement holds out a statement
    /// with no locks, and lets in one whose transaction holds writer locks (the running
    /// one may be waiting for them); it then waits for that one too.
    #[test]
    fn a_fork_waiting_for_statements_lets_in_one_that_holds_locks() {
        let freeze = freeze();
        let short = Duration::from_millis(5);
        assert!(freeze.enter_schema_statement(short, false), "the running one");
        std::thread::scope(|scope| {
            let fork = scope.spawn(|| freeze.hold_schema_statements(Duration::from_secs(60)).is_some());
            let deadline = Instant::now() + Duration::from_secs(60);
            while !freeze.fork_fence_held() {
                assert!(Instant::now() < deadline, "the fork never waited");
                std::thread::yield_now();
            }
            assert!(!freeze.enter_schema_statement(short, false), "held out");
            assert!(freeze.enter_schema_statement(short, true), "let in");
            freeze.leave_schema_statement();
            assert!(!fork.is_finished(), "the first one still runs");
            freeze.leave_schema_statement();
            assert!(fork.join().unwrap_or(false), "then the fork goes through");
        });
        assert!(freeze.enter_schema_statement(short, false), "and lets go");
        freeze.leave_schema_statement();
    }

    /// main → b → c with c merged and d under it: d is a child of b through c, and
    /// c is gone from the registry when d is, b's other child unaffected.
    #[test]
    fn the_registry_walks_through_merged_levels() {
        let freeze = freeze();
        freeze.rebuild([(2, MAIN_LEVEL, true), (3, 2, false), (4, 3, true), (5, 2, true)]);
        let (of_b, _) = freeze.children_and_chain(2);
        let mut ids: Vec<(u64, Vec<u64>)> = of_b.iter().map(|kid| (kid.id, kid.path.clone())).collect();
        ids.sort();
        assert_eq!(ids, vec![(4, vec![3, 4]), (5, vec![5])]);
        let (of_main, _) = freeze.children_and_chain(MAIN_LEVEL);
        assert_eq!(of_main.len(), 1);
        assert_eq!(of_main[0].id, 2);
        let (_, chain) = freeze.children_and_chain(4);
        assert_eq!(chain, vec![2, 3, 4]);
        assert!(freeze.registry.read().chain_of(3).is_some(), "d reads through it");
        freeze.remove(4);
        let registry = freeze.registry.read();
        assert!(registry.chain_of(3).is_none(), "merged, and nothing reads through it");
        assert!(registry.knows(5));
    }

    #[test]
    fn the_flag_follows_the_live_levels() {
        let freeze = freeze();
        assert_eq!(freeze.register(2, MAIN_LEVEL, Duration::from_secs(1)), Some(false));
        assert!(freeze.active.load(Ordering::SeqCst));
        assert_eq!(freeze.register(3, 2, Duration::from_secs(1)), Some(true));
        freeze.remove(3);
        assert!(freeze.active.load(Ordering::SeqCst));
        freeze.retire(2);
        assert!(
            !freeze.active.load(Ordering::SeqCst),
            "a merged branch is written by nobody"
        );
    }

    #[test]
    fn a_reader_is_told_about_a_copy_on_its_way() {
        let freeze = freeze();
        assert!(!freeze.in_flight(&[2, 3], "t"));
        freeze.mark_in_flight(3, "t");
        assert!(freeze.in_flight(&[2, 3], "t"));
        assert!(!freeze.in_flight(&[2], "t"));
        assert!(!freeze.in_flight(&[3], "u"));
        freeze.unmark_in_flight(3, "t");
        assert!(!freeze.in_flight(&[2, 3], "t"));
    }
}
