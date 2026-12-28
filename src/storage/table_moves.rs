//! `ALTER TABLE … RENAME TO` and `SET SCHEMA` inside a transaction.
//!
//! The catalog records of a renamed table are staged in the transaction's
//! [`DdlJournal`](super::ddl_journal::DdlJournal) and compose there: a second rename reads
//! what the first one staged. What is keyed by the table's name and read from the store
//! itself does not: its rows, its version history, its dictionaries and its columnar side
//! data. A statement that moved those would read them under a name they are not stored
//! under yet (three names in a ring, there and back), and a `ROLLBACK` could not bring
//! back what it had already taken away. So a statement only records which stored table has
//! which name now, and the commit moves each of them once, from the name it is stored under
//! to its last one, in the transaction's own write group.
//!
//! Until then the rows of a renamed table are under another name than the one the
//! transaction knows it by, so reading or writing them there is refused
//! ([`TableMoves::refuses_rows`]).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use rocksdb::{Direction, IteratorMode, WriteBatch, DB};

use super::catalog::{index_family, Catalog, IndexFamily};
use super::ddl_batch::DdlBatch;
use super::ddl_journal::{DdlJournal, StagedCatalogOp};
use super::engine::StorageEngine;
use super::table_layout::{TableLayout, TABLE_LAYOUT_PREFIX};
use crate::{Error, Result};

/// The side data keyed `{family}:{table}:…`, by table and column name.
const SIDE_FAMILIES: [&str; 5] = ["dict", "col", "colz", "colzm", "colp"];

/// What a schema statement did to the names of the transaction's tables.
#[derive(Debug, Clone)]
pub enum TableChange {
    /// `art` is the name its indexes are registered under until the commit.
    Created {
        table: String,
        art: String,
        fk_uid_start: u64,
    },
    Dropped {
        table: String,
    },
    Renamed(StagedRename),
}

#[derive(Debug, Clone)]
pub struct StagedRename {
    pub from: String,
    pub to: String,
    /// The table's row-id counter, which nothing moves until the transaction ends.
    pub counter: u64,
    /// The first rename of a table of the store: its history ends here.
    pub leaves_store_name: bool,
    /// The name the indexes of a table this transaction created are under.
    created_art: Option<String>,
    /// Where the history goes (`rename_lineage`); one archive a table and transaction.
    pub archive: Option<String>,
    /// The timestamp in the records the statement staged; the commit's replaces it.
    pub at: u64,
    /// The name `to` resolves its indexes under until the commit.
    pub art: String,
    /// A table this transaction created keeps something under its old name until the
    /// commit that a write would have to maintain (a vector index, a trigger).
    pub rows_refused: bool,
    /// Monotonic FK-info UID captured at rename preparation time so `publish_rename`
    /// only updates `fk_info.ref_table` for FKs created before this rename.
    pub fk_ref_cutoff: u64,
}

impl StagedRename {
    /// Before a rename stages anything, under its lock on both names.
    pub fn prepare(engine: &StorageEngine, journal: &DdlJournal, from: &str, to: &str) -> Result<Self> {
        if journal.side_data_changed(from) {
            return Err(Error::ddl_over_staged_rows("ALTER TABLE … RENAME TO", from));
        }
        let moves = journal.table_moves();
        let created_art = moves.created_art(from).map(str::to_string);
        let earlier = moves.counter(from);
        let (counter, rows_refused) = if created_art.is_some() {
            // It has no rows, or the rename would have been refused; above them it takes
            // the ids of the table that had the name.
            let counter = journal.hidden_row_ceiling(to).unwrap_or(0);
            if counter > 0 {
                engine.ensure_row_counter_at_least(to, counter);
            }
            let maintained_by_name = engine
                .catalog()
                .table_index_definitions(from)?
                .iter()
                .any(|(_, definition)| index_family(definition.index_type.as_deref()) != Some(IndexFamily::Art))
                || !engine.meta_blobs_with_prefix(&format!("trigger:{from}:"))?.is_empty();
            (counter, maintained_by_name)
        } else {
            (
                earlier.unwrap_or_else(|| engine.current_row_counter_high_water(from)),
                false,
            )
        };
        Ok(Self {
            from: from.to_string(),
            to: to.to_string(),
            counter,
            leaves_store_name: created_art.is_none() && earlier.is_none(),
            created_art,
            archive: None,
            at: 0,
            art: journal.private_art_name(to),
            rows_refused,
            fk_ref_cutoff: engine.art_indexes().current_fk_uid(),
        })
    }

    /// The name the table's indexes are registered under when this rename is published.
    pub fn published_art(&self) -> &str {
        if self.created_art.is_some() {
            &self.art
        } else {
            &self.from
        }
    }

    /// The indexes of a table this transaction created follow at once: nobody else reads
    /// them. Those of a table of the store do not, or other sessions would miss them.
    pub fn move_created_indexes(&self, preserved: &HashSet<String>, ddl: &mut DdlBatch<'_>) -> Result<()> {
        let Some(before) = self.created_art.clone() else {
            return Ok(());
        };
        let indexes = ddl.engine().art_indexes();
        indexes
            .rename_table_indexes(&before, &self.art, preserved)
            .map_err(|e| Error::storage(format!("RENAME TABLE: could not move its indexes: {e}")))?;
        let (now, preserved) = (self.art.clone(), preserved.clone());
        ddl.on_abort_engine(move |engine| {
            if let Err(e) = engine.art_indexes().rename_table_indexes(&now, &before, &preserved) {
                tracing::warn!("undoing a rename: could not move the indexes back: {e}");
            }
            // Rows written since are gone with it, and the table had none before.
            engine.art_indexes().clear_table_indexes(&before);
        });
        Ok(())
    }
}

/// A table of the store that this transaction renamed.
#[derive(Debug, Clone)]
struct Moved {
    /// Its name now; `None` once dropped.
    now: Option<String>,
    counter: u64,
    archive: Option<String>,
    ref_segments: Vec<(String, u64, u64)>,
    current_start_uid: u64,
}

#[derive(Debug, Clone)]
struct Created {
    art: String,
    rows_refused: bool,
    ref_segments: Vec<(String, u64, u64)>,
    current_start_uid: u64,
}

/// Which stored table has which name, in one transaction.
#[derive(Debug, Clone, Default)]
pub struct TableMoves {
    /// Keyed by the name the table is stored under.
    moved: BTreeMap<String, Moved>,
    /// Tables the transaction created, by the name they have now.
    created: HashMap<String, Created>,
    staged_at: HashSet<u64>,
}

impl TableMoves {
    pub fn apply(&mut self, change: &TableChange) {
        match change {
            TableChange::Created {
                table,
                art,
                fk_uid_start,
            } => {
                self.created.insert(
                    table.clone(),
                    Created {
                        art: art.clone(),
                        rows_refused: false,
                        ref_segments: Vec::new(),
                        current_start_uid: fk_uid_start.saturating_add(1),
                    },
                );
            }
            TableChange::Dropped { table } => {
                if let Some(moved) = self.moved_now(table) {
                    moved.now = None;
                } else {
                    self.created.remove(table);
                }
            }
            TableChange::Renamed(rename) => {
                self.staged_at.insert(rename.at);
                if let Some(moved) = self.moved_now(&rename.from) {
                    let prev_name = moved
                        .now
                        .replace(rename.to.clone())
                        .unwrap_or_else(|| rename.from.clone());
                    let prev_start = moved.current_start_uid;
                    moved.ref_segments.push((prev_name, prev_start, rename.fk_ref_cutoff));
                    moved.current_start_uid = rename.fk_ref_cutoff.saturating_add(1);
                } else if let Some(mut created) = self.created.remove(&rename.from) {
                    let prev_start = created.current_start_uid;
                    created
                        .ref_segments
                        .push((rename.from.clone(), prev_start, rename.fk_ref_cutoff));
                    self.created.insert(
                        rename.to.clone(),
                        Created {
                            art: rename.art.clone(),
                            rows_refused: created.rows_refused || rename.rows_refused,
                            ref_segments: created.ref_segments,
                            current_start_uid: rename.fk_ref_cutoff.saturating_add(1),
                        },
                    );
                } else {
                    self.moved.insert(
                        rename.from.clone(),
                        Moved {
                            now: Some(rename.to.clone()),
                            counter: rename.counter,
                            archive: rename.archive.clone(),
                            ref_segments: vec![(rename.from.clone(), 0, rename.fk_ref_cutoff)],
                            current_start_uid: rename.fk_ref_cutoff.saturating_add(1),
                        },
                    );
                }
            }
        }
    }

    fn moved_now(&mut self, table: &str) -> Option<&mut Moved> {
        self.moved
            .values_mut()
            .find(|moved| moved.now.as_deref() == Some(table))
    }

    fn stored_as(&self, table: &str) -> Option<(&str, &Moved)> {
        self.moved
            .iter()
            .find(|(_, moved)| moved.now.as_deref() == Some(table))
            .map(|(stored, moved)| (stored.as_str(), moved))
    }

    /// The name `table`'s indexes are registered under, for one this transaction created.
    pub fn created_art(&self, table: &str) -> Option<&str> {
        self.created.get(table).map(|created| created.art.as_str())
    }

    /// The name `table`'s indexes are registered under now.
    pub fn registered_art<'n>(&'n self, table: &'n str) -> &'n str {
        self.stored_as(table)
            .map(|(stored, _)| stored)
            .or_else(|| self.created_art(table))
            .unwrap_or(table)
    }

    /// The counter of a table renamed earlier in the transaction.
    pub fn counter(&self, table: &str) -> Option<u64> {
        self.stored_as(table).map(|(_, moved)| moved.counter)
    }

    pub fn archive(&self, table: &str) -> Option<&str> {
        self.stored_as(table).and_then(|(_, moved)| moved.archive.as_deref())
    }

    /// Is `table` a table of the store under the very name it is stored under, after
    /// renames away and back?
    pub fn is_home(&self, table: &str) -> bool {
        self.stored_as(table).is_some_and(|(stored, _)| stored == table)
    }

    /// Are the rows of `table` out of reach until the commit?
    pub fn refuses_rows(&self, table: &str) -> bool {
        match self.stored_as(table) {
            Some((stored, _)) => stored != table,
            None => self.created.get(table).is_some_and(|created| created.rows_refused),
        }
    }

    /// Was `table` created (or recreated) in this transaction?
    pub fn is_created(&self, table: &str) -> bool {
        self.created.contains_key(table)
    }

    pub fn renames_anything(&self) -> bool {
        !self.staged_at.is_empty()
    }

    /// True if a pre-existing table named `table` was renamed away in this transaction
    /// (and has not moved back), so `trigger_registry` still holds its live triggers under
    /// `table` until `COMMIT`.
    pub fn vacated_by_rename(&self, table: &str) -> bool {
        self.moved
            .get(table)
            .is_some_and(|moved| moved.now.as_deref() != Some(table))
    }

    pub(crate) fn stored_table_name(&self, table: &str) -> Option<&str> {
        self.stored_as(table).map(|(stored, _)| stored)
    }

    pub fn fk_ref_targets(&self, table: &str) -> Vec<(String, u64, u64)> {
        if let Some((_, moved)) = self.stored_as(table) {
            let mut out = moved.ref_segments.clone();
            out.push((table.to_string(), moved.current_start_uid, u64::MAX));
            return out;
        }
        if let Some(created) = self.created.get(table) {
            let mut out = created.ref_segments.clone();
            out.push((table.to_string(), created.current_start_uid, u64::MAX));
            return out;
        }
        vec![(table.to_string(), 0, u64::MAX)]
    }
}

/// The archives commits are filling now. Their `meta:history_purge:` records say they may
/// go, and another session's schema statement finishes every purge it finds recorded.
static FILLING: std::sync::LazyLock<parking_lot::Mutex<HashSet<String>>> =
    std::sync::LazyLock::new(|| parking_lot::Mutex::new(HashSet::new()));

/// Is a commit filling `archive`, so that a purge must leave it alone?
pub fn is_archive_in_use(archive: &str) -> bool {
    FILLING.lock().contains(archive)
}

/// An entry of [`FILLING`], until it drops.
#[derive(Debug)]
struct ArchiveClaim(String);

impl ArchiveClaim {
    fn new(archive: &str) -> Self {
        FILLING.lock().insert(archive.to_string());
        Self(archive.to_string())
    }
}

impl Drop for ArchiveClaim {
    fn drop(&mut self) {
        FILLING.lock().remove(&self.0);
    }
}

/// What the commit's write leaves to be done once it is made ([`publish`]), or refused
/// ([`discard`]).
#[derive(Debug, Default)]
pub struct AfterCommit {
    /// `vmeta:` keys the write deleted.
    copy_markers: Vec<Vec<u8>>,
    /// Names whose history went with the write.
    cleared: Vec<String>,
    /// Names no table has any more, whose history is purged after the commit.
    vacated: Vec<String>,
    archives: Vec<ArchiveClaim>,
}

impl AfterCommit {
    pub fn vacated(&self) -> &[String] {
        &self.vacated
    }
}

/// Kept from the reads of the side data until the write that moves it is made: neither a
/// flush nor a backfill may put any of it back under the old name.
#[derive(Default)]
pub struct SideDataGuards<'e> {
    /// The commit's own columnar writes need this lock as well, and it is not reentrant.
    pub columnar: Option<parking_lot::MutexGuard<'static, ()>>,
    _dictionaries: Option<parking_lot::ReentrantMutexGuard<'e, ()>>,
}

/// Every key `{family}:{table}:{number}…` of `numbers` numbers. A key of another shape is
/// another table's, whose name goes on past a `:` (an older store may hold one).
fn for_each_key(
    db: &DB,
    family: &str,
    table: &str,
    numbers: usize,
    mut visit: impl FnMut(&[u8], &[u8], &[u8]) -> Result<()>,
) -> Result<()> {
    let prefix = format!("{family}:{table}:");
    let rows = db.iterator_opt(
        IteratorMode::From(prefix.as_bytes(), Direction::Forward),
        super::time_travel::bounded_read_options(prefix.as_bytes()),
    );
    for item in rows {
        let (key, value) = item.map_err(|e| Error::storage(format!("Iterator error: {e}")))?;
        let Some(rest) = key.strip_prefix(prefix.as_bytes()) else {
            break;
        };
        let mut parts = 0usize;
        let shaped = rest.split(|byte| *byte == b':').all(|part| {
            parts += 1;
            !part.is_empty() && part.iter().all(u8::is_ascii_digit)
        });
        if shaped && parts == numbers {
            visit(&key, rest, &value)?;
        }
    }
    Ok(())
}

/// Every key under `{family}:{table}:`.
fn for_each_side_key(
    db: &DB,
    family: &str,
    table: &str,
    mut visit: impl FnMut(&[u8], &[u8], &[u8]) -> Result<()>,
) -> Result<()> {
    let prefix = format!("{family}:{table}:");
    let mut options = rocksdb::ReadOptions::default();
    options.set_total_order_seek(true);
    for item in db.iterator_opt(IteratorMode::From(prefix.as_bytes(), Direction::Forward), options) {
        let (key, value) = item.map_err(|e| Error::storage(format!("Iterator error: {e}")))?;
        let Some(rest) = key.strip_prefix(prefix.as_bytes()) else {
            break;
        };
        visit(&key, rest, &value)?;
    }
    Ok(())
}

/// Before the staged catalog records: take everything read by name off the names it is
/// stored under, and copy the history a rename keeps to its archive. The copies are writes
/// of their own, under a name nothing refers to before the commit: `meta:history_purge:` is
/// there first and the commit deletes it, so a commit that never comes leaves them to the
/// next purge.
pub fn stage_removals<'e>(
    engine: &'e StorageEngine,
    moves: &TableMoves,
    overlay: &BTreeMap<Vec<u8>, StagedCatalogOp>,
    batch: &mut WriteBatch,
    after: &mut AfterCommit,
) -> Result<SideDataGuards<'e>> {
    let mut guards = SideDataGuards::default();
    if moves.moved.is_empty() {
        return Ok(guards);
    }
    let catalog = engine.catalog();
    let db = engine.db();

    let mut side_data = false;
    for stored in moves.moved.keys() {
        let schema = engine.get_committed_bypass_journal(&Catalog::table_metadata_key(stored))?;
        if let Some(schema) = schema.and_then(|bytes| bincode::deserialize::<crate::Schema>(&bytes).ok()) {
            side_data |= super::engine::schema_uses_column_storage(&schema);
        }
    }
    if side_data {
        let dictionaries = engine.dictionary_manager();
        guards._dictionaries = Some(dictionaries.writer_lock());
        // What moves is the stored form, so what is only in memory is written first.
        dictionaries.flush(&db, engine.write_gate())?;
        guards.columnar = Some(super::columnar::stats_write_lock());
    }

    for (stored, moved) in &moves.moved {
        let Some(archive) = moved.archive.as_ref().filter(|_| moved.now.is_some()) else {
            continue;
        };
        if catalog.has_table_version_history(stored)? {
            after.archives.push(ArchiveClaim::new(archive));
            catalog.begin_history_archive(archive)?;
            super::rename_lineage::archive_pre_rename_row_history(engine, stored, archive)?;
            batch.delete(Catalog::history_purge_key(archive));
        }
    }

    for stored in moves.moved.keys() {
        for_each_key(&db, "data", stored, 1, |key, _, _| {
            batch.delete(key);
            Ok(())
        })?;
        for family in SIDE_FAMILIES {
            for_each_side_key(&db, family, stored, |key, _, _| {
                batch.delete(key);
                Ok(())
            })?;
        }
        batch.delete(presence_marker(stored));
    }

    let mut names: BTreeSet<&String> = moves.moved.keys().collect();
    names.extend(moves.moved.values().filter_map(|moved| moved.now.as_ref()));
    for name in names {
        let key = Catalog::table_metadata_key(name);
        let has_table = match overlay.get(&key) {
            Some(StagedCatalogOp::Put(_)) => true,
            Some(StagedCatalogOp::Deleted) => false,
            None => engine.get_committed_bypass_journal(&key)?.is_some(),
        };
        if !has_table {
            after.vacated.push(name.clone());
            continue;
        }
        // A table takes the name with this commit, and what is under it is not its own.
        for family in ["v_idx", "vmeta", "v"] {
            for_each_key(&db, family, name, 2, |key, _, _| {
                batch.delete(key);
                if family == "vmeta" {
                    after.copy_markers.push(key.to_vec());
                }
                Ok(())
            })?;
        }
        batch.delete(Catalog::history_purge_key(name));
        after.cleared.push(name.clone());
    }
    Ok(guards)
}

/// After the staged catalog records: put each renamed table's rows and side data under the
/// name it has now, as they are stored (raw bytes, sealed or not).
pub fn stage_arrivals(
    engine: &StorageEngine,
    moves: &TableMoves,
    vacated: &[String],
    batch: &mut WriteBatch,
) -> Result<()> {
    if moves.moved.is_empty() {
        return Ok(());
    }
    let db = engine.db();
    for (stored, moved) in &moves.moved {
        let Some(now) = &moved.now else {
            continue;
        };
        let mut arrive = |family: &str, rest: &[u8], value: &[u8]| {
            let mut key = format!("{family}:{now}:").into_bytes();
            key.extend_from_slice(rest);
            batch.put(key, value);
            Ok(())
        };
        for_each_key(&db, "data", stored, 1, |_, rest, value| arrive("data", rest, value))?;
        for family in SIDE_FAMILIES {
            for_each_side_key(&db, family, stored, |_, rest, value| arrive(family, rest, value))?;
        }
        let marker = db
            .get(presence_marker(stored))
            .map_err(|e| Error::storage(format!("Columnar presence marker load failed: {e}")))?;
        if let Some(marker) = marker {
            batch.put(presence_marker(now), marker);
        }
        engine.write_gate().refuse_oversized(batch)?;
    }
    for name in vacated {
        engine.catalog().stage_history_purge_intent(name, batch)?;
    }
    Ok(())
}

/// Has the transaction staged a change of `table`'s dictionaries or columnar side data?
/// The commit moves what the store has. Under the name of a table that is stored under
/// another, or that the transaction created, a delete is the drop of an earlier table.
pub fn staged_side_data(overlay: &BTreeMap<Vec<u8>, StagedCatalogOp>, moves: &TableMoves, table: &str) -> bool {
    let of_this_name = moves.stored_as(table).is_none_or(|(stored, _)| stored == table);
    let created = moves.created.contains_key(table);
    let counts = |op: &StagedCatalogOp| matches!(op, StagedCatalogOp::Put(_)) || (of_this_name && !created);
    overlay.get(&presence_marker(table)).is_some_and(counts)
        || SIDE_FAMILIES.iter().any(|family| {
            let prefix = format!("{family}:{table}:").into_bytes();
            overlay
                .range(prefix.clone()..)
                .take_while(|(key, _)| key.starts_with(&prefix))
                .any(|(_, op)| counts(op))
        })
}

fn presence_marker(table: &str) -> Vec<u8> {
    super::ColumnarStore::presence_marker_key(table)
}

/// The value to write for a staged record: the renames' own timestamps are the statements',
/// and between a statement and the commit the names still are what they were.
pub fn at_commit_time(moves: &TableMoves, key: &[u8], value: &[u8], commit_ts: u64) -> Result<Option<Vec<u8>>> {
    if !moves.renames_anything() {
        return Ok(None);
    }
    if let Some(table) = key.strip_prefix(TABLE_LAYOUT_PREFIX.as_bytes()) {
        let mut layout = TableLayout::decode(&String::from_utf8_lossy(table), value)?;
        layout.restamp_cuts(&moves.staged_at, commit_ts);
        return layout.encode().map(Some);
    }
    if key.starts_with(super::rename_lineage::TABLE_LINEAGE_PREFIX.as_bytes()) {
        return super::rename_lineage::restamp(value, &moves.staged_at, commit_ts).map(Some);
    }
    if key.starts_with(b"meta:table_shape:") {
        return super::catalog::restamp_shape_change(value, &moves.staged_at, commit_ts).map(Some);
    }
    Ok(None)
}

/// The commit is in the store: what the engine keeps by table name and no statement's own
/// publication moves. Runs after those, before the names are readable again. Returns the
/// names whose history is still to be purged, which can take long and needs no reader kept
/// out.
pub fn publish(engine: &StorageEngine, moves: &TableMoves, after: AfterCommit) -> Vec<String> {
    let dictionaries = engine.dictionary_manager();
    let mut names: BTreeSet<&str> = moves.moved.keys().map(String::as_str).collect();
    // A table back under its own name kept its counter there, and may have numbered rows.
    let away = || {
        moves
            .moved
            .iter()
            .filter(|(stored, moved)| moved.now.as_ref() != Some(*stored))
    };
    for (stored, _) in away() {
        if !moves.created.contains_key(stored) {
            engine.set_row_counter(stored, None);
        }
    }
    for (_, moved) in away() {
        if let Some(now) = &moved.now {
            engine.set_row_counter(now, Some(moved.counter));
        }
        names.extend(moved.now.as_deref());
    }
    for name in names {
        dictionaries.forget_table(name);
        engine.snapshot_manager().invalidate_cached_versions(name);
        engine.row_cache().invalidate_table(name);
    }
    for key in &after.copy_markers {
        engine.snapshot_manager().forget_copy_marker(key);
    }
    for name in &after.cleared {
        engine.snapshot_manager().invalidate_cached_versions(name);
    }
    after.vacated
}

/// The commit was not written: the copies of the history go again. One whose outcome is
/// not known keeps them if it was, as its `meta:history_purge:` record is then gone.
pub fn discard(engine: &StorageEngine, after: AfterCommit) {
    for claim in after.archives {
        let archive = claim.0.clone();
        drop(claim);
        engine.catalog().finish_history_purge(&archive);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn rename(from: &str, to: &str, counter: u64) -> TableChange {
        TableChange::Renamed(StagedRename {
            from: from.to_string(),
            to: to.to_string(),
            counter,
            leaves_store_name: true,
            created_art: None,
            archive: Some(format!("archive_of_{from}")),
            at: counter,
            art: format!("{to}\x01"),
            rows_refused: false,
            fk_ref_cutoff: u64::MAX,
        })
    }

    fn after(changes: &[TableChange]) -> TableMoves {
        let mut moves = TableMoves::default();
        for change in changes {
            moves.apply(change);
        }
        moves
    }

    fn places(moves: &TableMoves) -> Vec<(&str, Option<&str>)> {
        moves
            .moved
            .iter()
            .map(|(stored, moved)| (stored.as_str(), moved.now.as_deref()))
            .collect()
    }

    #[test]
    fn a_swap_and_a_ring_know_where_each_table_is_stored() {
        let swap = after(&[rename("live", "old", 8), rename("fresh", "live", 12)]);
        assert_eq!(places(&swap), [("fresh", Some("live")), ("live", Some("old"))]);
        assert_eq!((swap.counter("live"), swap.counter("old")), (Some(12), Some(8)));
        assert!(swap.refuses_rows("live") && swap.refuses_rows("old") && !swap.refuses_rows("fresh"));

        let ring = after(&[
            rename("a", "t", 1),
            rename("b", "a", 2),
            rename("c", "b", 3),
            rename("t", "c", 9),
        ]);
        assert_eq!(places(&ring), [("a", Some("c")), ("b", Some("a")), ("c", Some("b"))]);
        assert_eq!(ring.counter("c"), Some(1), "the counter it had when it left its name");
    }

    #[test]
    fn a_table_that_came_back_is_readable_and_still_moves_its_history() {
        let moves = after(&[rename("a", "b", 5), rename("b", "a", 6)]);
        assert!(moves.is_home("a") && !moves.refuses_rows("a"));
        assert_eq!(moves.archive("a"), Some("archive_of_a"));
    }

    #[test]
    fn a_drop_and_a_new_table_on_a_freed_name_are_told_apart() {
        let created = TableChange::Created {
            table: "live".to_string(),
            art: "live\x01".to_string(),
            fk_uid_start: 0,
        };
        let dropped = |table: &str| TableChange::Dropped {
            table: table.to_string(),
        };
        let mut moves = after(&[rename("live", "old", 8), created]);
        assert!(
            !moves.refuses_rows("live"),
            "a new table, whose rows are the transaction's own"
        );
        moves.apply(&dropped("old"));
        assert_eq!(places(&moves), [("live", None)]);
        assert!(moves.created_art("live").is_some());
        moves.apply(&dropped("live"));
        assert!(moves.created_art("live").is_none());
        assert_eq!(places(&moves), [("live", None)], "the first table's rows still go");
    }

    #[test]
    fn a_created_table_is_no_move_and_keeps_its_refusal() {
        let mut moves = after(&[TableChange::Created {
            table: "c".to_string(),
            art: "c".to_string(),
            fk_uid_start: 0,
        }]);
        moves.apply(&rename("c", "d", 0));
        assert!(moves.moved.is_empty() && !moves.refuses_rows("d"));
        assert_eq!(moves.created_art("d"), Some("d\x01"));
        moves.apply(&TableChange::Renamed(StagedRename {
            from: "d".to_string(),
            to: "e".to_string(),
            counter: 0,
            leaves_store_name: false,
            created_art: Some("d\x01".to_string()),
            archive: None,
            at: 3,
            art: "e\x01".to_string(),
            rows_refused: true,
            fk_ref_cutoff: u64::MAX,
        }));
        moves.apply(&rename("e", "f", 0));
        assert!(moves.refuses_rows("f"));
    }
}
