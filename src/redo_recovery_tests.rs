//! What the direct redo log promises, checked on whole databases: an acknowledged commit
//! survives a crash whatever the checkpoint is doing, a refused statement changes nothing,
//! and a log that cannot give its records back stops the open instead of losing them.
//!
//! A crash is a copy of the data directory taken while the engine is open: nothing is
//! flushed, and what only the memtables hold is gone. The hooks of the log hold a
//! checkpoint or a commit at the critical point, so no test depends on timing.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use crate::storage::redo_lgwr::RedoTestHooks;
use crate::{Config, EmbeddedDatabase, Value};
use parking_lot::{Condvar, Mutex};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;
use tempfile::TempDir;

const SECTOR: usize = 4096;
const BLOCK_HEADER: usize = 24;

fn durable(path: &Path) -> Config {
    let mut config = Config::default();
    config.storage.path = Some(path.to_path_buf());
    config.storage.memory_only = false;
    config.storage.wal_enabled = true;
    config.storage.durable_commit = true;
    config.storage.version_gc_interval_secs = Some(0);
    config
}

/// The same directory as `repl`, `dump`, `restore`, `start --profile fast` and an embedding
/// program open it: without the direct redo log.
fn plain(path: &Path) -> Config {
    let mut config = durable(path);
    config.storage.durable_commit = false;
    config
}

fn open(path: &Path) -> EmbeddedDatabase {
    EmbeddedDatabase::with_config(durable(path)).unwrap()
}

fn hooks(db: &EmbeddedDatabase) -> &RedoTestHooks {
    db.storage
        .direct_redo()
        .expect("a durable database writes through the redo log")
        .test_hooks()
}

/// The data directory as a crash at this moment would leave it.
fn crash(path: &Path) -> TempDir {
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy(&entry.path(), &target);
            } else if entry.file_type().unwrap().is_file() {
                std::fs::copy(entry.path(), &target).unwrap();
            }
        }
    }
    let crashed = tempfile::tempdir().unwrap();
    copy(path, crashed.path());
    crashed
}

/// The database as it comes back after a crash at this moment.
struct AfterCrash {
    db: EmbeddedDatabase,
    _dir: TempDir,
}

impl std::ops::Deref for AfterCrash {
    type Target = EmbeddedDatabase;
    fn deref(&self) -> &EmbeddedDatabase {
        &self.db
    }
}

fn after_crash(path: &Path) -> AfterCrash {
    let dir = crash(path);
    AfterCrash {
        db: open(dir.path()),
        _dir: dir,
    }
}

fn ints(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|row| match row.values[0] {
            Value::Int4(v) => i64::from(v),
            Value::Int8(v) => v,
            ref other => panic!("{sql}: {other:?}"),
        })
        .collect()
}

fn count(db: &EmbeddedDatabase, table: &str) -> i64 {
    ints(db, &format!("SELECT COUNT(*) FROM {table}"))[0]
}

/// A place where a hook stops the thread that reaches it until the test lets it go.
#[derive(Default)]
struct Stop {
    arrived: Mutex<u64>,
    open: Mutex<bool>,
    changed: Condvar,
}

impl Stop {
    fn wait_here(&self) {
        *self.arrived.lock() += 1;
        let mut open = self.open.lock();
        while !*open {
            self.changed.wait(&mut open);
        }
    }

    fn wait_for_arrival(&self) {
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while *self.arrived.lock() == 0 {
            assert!(std::time::Instant::now() < deadline, "nobody reached the hook");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn release(&self) {
        *self.open.lock() = true;
        self.changed.notify_all();
    }
}

/// Holds every checkpoint before its flush, and lets them go when the test ends or fails.
struct HeldCheckpoints<'a> {
    hooks: &'a RedoTestHooks,
    stop: Arc<Stop>,
}

impl<'a> HeldCheckpoints<'a> {
    fn new(db: &'a EmbeddedDatabase) -> Self {
        let stop = Arc::new(Stop::default());
        let hooks = hooks(db);
        let at = Arc::clone(&stop);
        hooks.set_before_flush(Some(Arc::new(move || {
            at.wait_here();
            Ok(())
        })));
        Self { hooks, stop }
    }
}

impl Drop for HeldCheckpoints<'_> {
    fn drop(&mut self) {
        self.hooks.set_before_flush(None);
        self.stop.release();
    }
}

/// The redo files of a closed or copied directory, byte by byte.
struct RawLog {
    dir: PathBuf,
    blocks_per_segment: u64,
    start: u64,
}

impl RawLog {
    fn open(data_dir: &Path) -> Self {
        let dir = data_dir.join("redo");
        let meta = std::fs::read(dir.join("redo.meta")).unwrap();
        let word = |at: usize| u64::from_le_bytes(meta[at..at + 8].try_into().unwrap());
        let newest = if word(8) > word(SECTOR + 8) { 0 } else { SECTOR };
        Self {
            dir,
            blocks_per_segment: word(newest + 40) / SECTOR as u64,
            start: word(newest + 24),
        }
    }

    fn blocks(&self) -> u64 {
        self.blocks_per_segment * 4
    }

    fn at(&self, block: u64) -> (PathBuf, usize) {
        let place = block % self.blocks();
        let file = self.dir.join(format!("redo_{}.seg", place / self.blocks_per_segment));
        (file, (place % self.blocks_per_segment) as usize * SECTOR)
    }

    fn read(&self, block: u64) -> Option<Vec<u8>> {
        let (file, at) = self.at(block);
        std::fs::read(file).ok()?.get(at..at + SECTOR).map(<[u8]>::to_vec)
    }

    fn write(&self, block: u64, bytes: &[u8]) {
        use std::os::unix::fs::FileExt;
        let (file, at) = self.at(block);
        let file = std::fs::OpenOptions::new().write(true).open(file).unwrap();
        file.write_all_at(bytes, at as u64).unwrap();
    }

    /// The number a valid block carries.
    fn number(&self, block: u64) -> Option<u64> {
        let raw = self.read(block)?;
        let len = usize::from(u16::from_le_bytes(raw[20..22].try_into().unwrap()));
        let valid = raw[..4] == 0x4844_524C_u32.to_le_bytes()
            && len > 0
            && len <= SECTOR - BLOCK_HEADER
            && crc32fast::hash(&raw[8..BLOCK_HEADER + len]).to_le_bytes() == raw[4..8];
        valid.then(|| u64::from_le_bytes(raw[8..16].try_into().unwrap()))
    }

    /// The first block after the log.
    fn end(&self) -> u64 {
        (self.start..).find(|&block| self.number(block) != Some(block)).unwrap()
    }

    fn wipe(&self, block: u64) {
        self.write(block, &[0; SECTOR]);
    }

    /// What a later lap leaves in the place of `block`.
    fn overwrite_from_next_lap(&self, block: u64) {
        let mut raw = self.read(block).unwrap();
        raw[8..16].copy_from_slice(&(block + self.blocks()).to_le_bytes());
        let len = usize::from(u16::from_le_bytes(raw[20..22].try_into().unwrap()));
        let crc = crc32fast::hash(&raw[8..BLOCK_HEADER + len]);
        raw[4..8].copy_from_slice(&crc.to_le_bytes());
        self.write(block, &raw);
    }
}

/// Every file of a directory with its contents, to prove that nothing changed.
fn image(path: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    fn collect(path: &Path, into: &mut Vec<(PathBuf, Vec<u8>)>) {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap().path();
            if entry.is_dir() {
                collect(&entry, into);
            } else {
                into.push((entry.clone(), std::fs::read(&entry).unwrap()));
            }
        }
    }
    let mut files = Vec::new();
    collect(path, &mut files);
    files.sort();
    files
}

/// A crashed directory with ten acknowledged commits after its last checkpoint, each in a
/// write of its own.
fn crashed_with_ten_rows() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.execute("CREATE TABLE kept (id INT PRIMARY KEY, body TEXT)").unwrap();
    db.execute("INSERT INTO kept VALUES (0, 'checkpointed')").unwrap();
    db.storage.flush().unwrap();
    for id in 1..=10 {
        db.execute(&format!("INSERT INTO kept VALUES ({id}, 'row')")).unwrap();
    }
    crash(dir.path())
}

fn refusal(config: Config) -> String {
    match EmbeddedDatabase::with_config(config) {
        Ok(db) => panic!("the database opened, with {} rows", count(&db, "kept")),
        Err(error) => error.to_string(),
    }
}

fn assert_refused_unchanged(data_dir: &Path, reason: &str) {
    let before = image(data_dir);
    for config in [durable(data_dir), plain(data_dir)] {
        let error = refusal(config);
        assert!(error.contains("redo log"), "{error}");
        assert!(error.contains(reason), "expected '{reason}' in: {error}");
        assert!(error.contains("Nothing was changed"), "{error}");
        assert!(error.contains("--accept-redo-loss"), "{error}");
    }
    assert!(
        image(data_dir) == before,
        "a refused open must not change the directory"
    );
}

// ---- The log never overwrites what a crash would replay --------------------------------

#[test]
fn acknowledged_rows_survive_a_crash_while_no_checkpoint_can_finish() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, body TEXT)").unwrap();
    db.storage.flush().unwrap();
    hooks(&db).set_patience(Duration::from_millis(300));
    let held = HeldCheckpoints::new(&db);
    // Far more than the log holds.
    let body = Value::String("x".repeat(600_000));
    let mut acknowledged = Vec::new();
    let mut refused = None;
    for id in 0..40_i32 {
        match db.execute_params("INSERT INTO t VALUES ($1, $2)", &[Value::Int4(id), body.clone()]) {
            Ok(_) => acknowledged.push(i64::from(id)),
            Err(error) => {
                refused = Some(error);
                break;
            }
        }
    }
    let crashed = crash(dir.path());
    drop(held);

    let after = open(crashed.path());
    assert_eq!(ints(&after, "SELECT id FROM t ORDER BY id"), acknowledged);
    assert!(acknowledged.len() >= 2, "{acknowledged:?}");
    let refused = refused.expect("a log that no checkpoint can shorten refuses a commit");
    assert!(refused.to_string().contains("redo log is full"), "{refused}");
    assert_eq!(
        crate::protocol::postgres::handler::sqlstate_for_error(&refused),
        "53000",
        "{refused}"
    );

    // Once the checkpoint gets through, the same statement works.
    db.execute_params("INSERT INTO t VALUES ($1, $2)", &[Value::Int4(1_000), body])
        .unwrap();
    acknowledged.push(1_000);
    assert_eq!(ints(&db, "SELECT id FROM t ORDER BY id"), acknowledged);
}

#[test]
fn commits_that_arrive_together_do_not_overrun_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(open(dir.path()));
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, body TEXT)").unwrap();
    db.storage.flush().unwrap();
    hooks(&db).set_patience(Duration::from_millis(300));
    let held = HeldCheckpoints::new(&db);
    let body = "x".repeat(900_000);
    // Each of them fits when it looks; together they are far more than the log holds.
    let start = Arc::new(std::sync::Barrier::new(16));
    let writers: Vec<_> = (0..16_i32)
        .map(|id| {
            let (db, start, body) = (Arc::clone(&db), Arc::clone(&start), body.clone());
            std::thread::spawn(move || {
                start.wait();
                db.execute_params("INSERT INTO t VALUES ($1, $2)", &[Value::Int4(id), Value::String(body)])
                    .is_ok()
                    .then_some(i64::from(id))
            })
        })
        .collect();
    let mut acknowledged: Vec<i64> = writers.into_iter().filter_map(|w| w.join().unwrap()).collect();
    acknowledged.sort_unstable();
    let crashed = crash(dir.path());
    drop(held);
    let after = open(crashed.path());
    assert_eq!(ints(&after, "SELECT id FROM t ORDER BY id"), acknowledged);
}

// ---- A refused statement leaves no half state ------------------------------------------

/// Tables, columns, indexes and rows, as SQL shows them.
fn visible(db: &EmbeddedDatabase) -> Vec<String> {
    let mut out = Vec::new();
    let mut tables = Vec::new();
    for sql in [
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name",
        "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'public' \
         ORDER BY table_name, ordinal_position",
        "SELECT tablename, indexname FROM pg_indexes WHERE schemaname = 'public' ORDER BY indexname",
    ] {
        for row in db.query(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}")) {
            if row.values.len() == 1 {
                if let Value::String(name) = &row.values[0] {
                    tables.push(name.clone());
                }
            }
            out.push(format!("{:?}", row.values));
        }
    }
    for table in tables {
        let mut rows: Vec<String> = match db.query(&format!("SELECT * FROM {table}"), &[]) {
            Ok(rows) => rows
                .into_iter()
                .map(|row| format!("{table}: {:?}", row.values))
                .collect(),
            Err(error) => vec![format!("{table}: {error}")],
        };
        rows.sort();
        out.extend(rows);
    }
    out
}

/// Runs `statement` with its first record refused, then its second, and so on, until it
/// needs no more. After every refusal the database is what it was and the statement's
/// tables still take writes.
fn refuse_every_record_of(setup: &[&str], statement: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, body TEXT)").unwrap();
    db.execute("INSERT INTO t VALUES (1, 'one'), (2, 'two'), (3, 'three')")
        .unwrap();
    for sql in setup {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let before = visible(&db);
    let run = || -> crate::Result<()> {
        for sql in statement {
            if let Err(error) = db.execute(sql) {
                if statement.len() > 1 && *sql != "COMMIT" {
                    let _ = db.execute("ROLLBACK");
                }
                return Err(error);
            }
        }
        Ok(())
    };
    for nth in 1..64 {
        hooks(&db).refuse_nth_record(nth);
        let outcome = run();
        let used = !hooks(&db).refusal_is_pending();
        hooks(&db).refuse_nth_record(0);
        match outcome {
            Err(error) => {
                assert!(used, "{statement:?} failed without a refusal: {error}");
                assert!(
                    error.to_string().contains("redo log is full"),
                    "{statement:?}, record {nth}: {error}"
                );
                assert_eq!(
                    crate::protocol::postgres::handler::sqlstate_for_error(&error),
                    "53000",
                    "{statement:?}, record {nth}: {error}"
                );
                assert_eq!(visible(&db), before, "{statement:?}, record {nth}: {error}");
                for probe in [
                    "INSERT INTO t (id, body) VALUES (900, 'probe')",
                    "DELETE FROM t WHERE id = 900",
                ] {
                    db.execute(probe)
                        .unwrap_or_else(|e| panic!("{statement:?}, record {nth}, then {probe}: {e}"));
                }
            }
            Ok(()) => {
                assert_ne!(visible(&db), before, "{statement:?} did nothing");
                let after = visible(&db);
                let crashed = crash(dir.path());
                assert_eq!(visible(&open(crashed.path())), after, "{statement:?} after a crash");
                assert!(nth > 1, "{statement:?} wrote no record");
                return;
            }
        }
    }
    panic!("{statement:?} was refused 63 times");
}

#[test]
fn a_refused_row_change_changes_nothing() {
    refuse_every_record_of(&[], &["INSERT INTO t VALUES (4, 'four')"]);
    refuse_every_record_of(&[], &["INSERT INTO t VALUES (4, 'four'), (5, 'five')"]);
    refuse_every_record_of(&[], &["UPDATE t SET body = 'changed' WHERE id = 2"]);
    refuse_every_record_of(&[], &["UPDATE t SET body = 'changed'"]);
    refuse_every_record_of(&[], &["DELETE FROM t WHERE id = 2"]);
    refuse_every_record_of(&[], &["DELETE FROM t"]);
    refuse_every_record_of(
        &["CREATE TABLE u (id INT PRIMARY KEY, body TEXT)"],
        &[
            "BEGIN",
            "INSERT INTO t VALUES (4, 'four')",
            "UPDATE t SET body = 'changed' WHERE id = 1",
            "DELETE FROM t WHERE id = 2",
            "INSERT INTO u VALUES (1, 'other table')",
            "COMMIT",
        ],
    );
}

#[test]
fn a_refused_schema_change_changes_nothing() {
    refuse_every_record_of(&[], &["CREATE TABLE n (id INT PRIMARY KEY, v TEXT)"]);
    refuse_every_record_of(&[], &["CREATE INDEX t_body ON t (body)"]);
    refuse_every_record_of(&["CREATE INDEX t_body ON t (body)"], &["DROP INDEX t_body"]);
    refuse_every_record_of(&[], &["ALTER TABLE t ADD COLUMN extra INT DEFAULT 5"]);
    refuse_every_record_of(
        &["ALTER TABLE t ADD COLUMN extra INT DEFAULT 5"],
        &["ALTER TABLE t DROP COLUMN extra"],
    );
    refuse_every_record_of(
        &["ALTER TABLE t ADD COLUMN extra INT DEFAULT 5"],
        &["ALTER TABLE t RENAME COLUMN extra TO other"],
    );
}

#[test]
fn a_refused_table_change_changes_nothing() {
    refuse_every_record_of(
        &[
            "CREATE TABLE d (id INT PRIMARY KEY, body TEXT)",
            "INSERT INTO d VALUES (1, 'a'), (2, 'b')",
        ],
        &["DROP TABLE d"],
    );
    refuse_every_record_of(
        &[
            "CREATE TABLE d (id INT PRIMARY KEY, body TEXT)",
            "INSERT INTO d VALUES (1, 'a'), (2, 'b')",
        ],
        &["TRUNCATE d"],
    );
    refuse_every_record_of(
        &[
            "CREATE TABLE d (id INT PRIMARY KEY, body TEXT)",
            "INSERT INTO d VALUES (1, 'a'), (2, 'b')",
        ],
        &["ALTER TABLE d RENAME TO e"],
    );
}

// ---- A checkpoint never passes a commit whose rows are not applied yet ------------------

#[test]
fn a_commit_between_its_record_and_its_rows_survives_a_checkpoint_beside_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(open(dir.path()));
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, body TEXT)").unwrap();
    db.execute("INSERT INTO t VALUES (1, 'before')").unwrap();
    db.storage.flush().unwrap();

    let stop = Arc::new(Stop::default());
    let (at, first) = (Arc::clone(&stop), AtomicBool::new(true));
    hooks(&db).set_after_stage(Some(Arc::new(move || {
        if first.swap(false, Ordering::SeqCst) {
            at.wait_here();
        }
        Ok(())
    })));
    let committing = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || db.execute("INSERT INTO t VALUES (2, 'in flight')").map(drop))
    };
    stop.wait_for_arrival();
    let (done, finished) = mpsc::channel();
    let checkpoint = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            let result = db.storage.flush();
            let _ = done.send(());
            result
        })
    };
    // It may wait for the commit or go on beside it; both are fine if the row survives.
    let _ = finished.recv_timeout(Duration::from_millis(500));
    stop.release();
    committing.join().unwrap().unwrap();
    checkpoint.join().unwrap().unwrap();
    hooks(&db).set_after_stage(None);

    let after = after_crash(dir.path());
    assert_eq!(ints(&after, "SELECT id FROM t ORDER BY id"), [1, 2]);
}

// ---- The end of the log is not the same as a log that is broken -------------------------

#[test]
fn a_log_whose_start_was_overwritten_refuses_to_open() {
    let crashed = crashed_with_ten_rows();
    let log = RawLog::open(crashed.path());
    assert!(log.end() >= log.start + 10, "each commit is a write of its own");
    log.overwrite_from_next_lap(log.start);
    assert_refused_unchanged(crashed.path(), "overwritten");
}

#[test]
fn a_gap_before_later_writes_refuses_to_open() {
    for lost in [0, 4] {
        let crashed = crashed_with_ten_rows();
        let log = RawLog::open(crashed.path());
        log.wipe(log.start + lost);
        assert_refused_unchanged(crashed.path(), "missing or damaged");
    }
}

#[test]
fn an_accepted_loss_opens_with_what_can_be_replayed() {
    let crashed = crashed_with_ten_rows();
    let log = RawLog::open(crashed.path());
    log.wipe(log.start + 4);
    let mut config = durable(crashed.path());
    config.storage.accept_redo_loss = true;
    let kept = {
        let db = EmbeddedDatabase::with_config(config).unwrap();
        let kept = ints(&db, "SELECT id FROM kept ORDER BY id");
        assert_eq!(kept, (0..kept.len() as i64).collect::<Vec<_>>());
        assert!((1..11).contains(&kept.len()), "{kept:?}");
        db.execute("INSERT INTO kept VALUES (50, 'after')").unwrap();
        kept
    };
    let db = after_crash(crashed.path());
    assert_eq!(count(&db, "kept"), kept.len() as i64 + 1);
}

#[test]
fn a_log_without_its_superblock_refuses_to_open() {
    let crashed = crashed_with_ten_rows();
    let meta = crashed.path().join("redo/redo.meta");
    std::fs::write(&meta, vec![0_u8; 2 * SECTOR]).unwrap();
    assert_refused_unchanged(crashed.path(), "redo.meta");
    std::fs::remove_file(&meta).unwrap();
    assert_refused_unchanged(crashed.path(), "redo.meta");
}

#[test]
fn a_log_without_the_segment_it_starts_in_refuses_to_open() {
    let crashed = crashed_with_ten_rows();
    let log = RawLog::open(crashed.path());
    let (segment, _) = log.at(log.start);
    std::fs::remove_file(segment).unwrap();
    assert_refused_unchanged(crashed.path(), "missing");
}

#[test]
fn an_accepted_loss_recovers_missing_segment_and_missing_superblock() {
    // 1. Missing non-start segment (`redo_2.seg`) is refused unchanged, then recovered when accepted.
    {
        let crashed = crashed_with_ten_rows();
        let log = RawLog::open(crashed.path());
        let (start_seg, _) = log.at(log.start);
        let missing_seg_name = if start_seg.file_name().is_some_and(|n| n == "redo_2.seg") {
            "redo_3.seg"
        } else {
            "redo_2.seg"
        };
        let missing_seg = crashed.path().join("redo").join(missing_seg_name);
        std::fs::remove_file(&missing_seg).unwrap();
        assert_refused_unchanged(crashed.path(), &format!("{missing_seg_name} is missing"));

        let mut config = durable(crashed.path());
        config.storage.accept_redo_loss = true;
        {
            let db = EmbeddedDatabase::with_config(config).unwrap();
            assert!(missing_seg.exists(), "recovery recreates {missing_seg_name}");
            db.execute("INSERT INTO kept VALUES (60, 'after-missing-seg')")
                .unwrap();
        }
        let reopened = after_crash(crashed.path());
        assert_eq!(ints(&reopened, "SELECT id FROM kept WHERE id = 60"), [60]);
    }

    // 2. Zeroed and deleted `redo.meta` are refused unchanged, then recovered when accepted.
    for delete_meta in [false, true] {
        let crashed = crashed_with_ten_rows();
        let meta = crashed.path().join("redo/redo.meta");
        if delete_meta {
            std::fs::remove_file(&meta).unwrap();
        } else {
            std::fs::write(&meta, vec![0_u8; 2 * SECTOR]).unwrap();
        }
        assert_refused_unchanged(crashed.path(), "redo.meta");

        let mut config = durable(crashed.path());
        config.storage.accept_redo_loss = true;
        {
            let db = EmbeddedDatabase::with_config(config).unwrap();
            db.execute("INSERT INTO kept VALUES (61, 'after-missing-meta')")
                .unwrap();
        }
        let reopened = after_crash(crashed.path());
        assert_eq!(ints(&reopened, "SELECT id FROM kept WHERE id = 61"), [61]);
    }
}

#[test]
fn a_torn_or_missing_last_write_is_the_end_of_the_log() {
    for torn in [false, true] {
        let crashed = crashed_with_ten_rows();
        let log = RawLog::open(crashed.path());
        let last = log.end() - 1;
        if torn {
            let mut half = log.read(last).unwrap();
            half[SECTOR / 2..].fill(0xAA);
            half[60] ^= 0xFF;
            log.write(last, &half);
        } else {
            log.wipe(last);
        }
        let db = open(crashed.path());
        assert_eq!(
            ints(&db, "SELECT id FROM kept ORDER BY id"),
            (0..=9).collect::<Vec<_>>()
        );
        // What is written now survives the next crash, whatever the torn write left behind.
        db.execute("INSERT INTO kept VALUES (20, 'new')").unwrap();
        let again = after_crash(crashed.path());
        assert_eq!(count(&again, "kept"), 11);
    }
}

// ---- Every way to open a database replays its log or refuses ----------------------------

#[test]
fn an_open_without_the_direct_redo_log_replays_it_and_later_writes_stay() {
    let crashed = crashed_with_ten_rows();
    {
        let db = EmbeddedDatabase::with_config(plain(crashed.path())).unwrap();
        assert_eq!(count(&db, "kept"), 11, "the log is replayed, not ignored");
        db.execute("UPDATE kept SET body = 'edited' WHERE id = 5").unwrap();
        db.execute("DELETE FROM kept WHERE id = 6").unwrap();
        db.execute("INSERT INTO kept VALUES (30, 'plain')").unwrap();
    }
    let db = open(crashed.path());
    assert_eq!(count(&db, "kept"), 11);
    let edited = db.query("SELECT body FROM kept WHERE id = 5", &[]).unwrap();
    assert_eq!(edited[0].values[0], Value::String("edited".into()));
    assert_eq!(ints(&db, "SELECT id FROM kept WHERE id = 6"), Vec::<i64>::new());
    assert_eq!(ints(&db, "SELECT id FROM kept WHERE id = 30"), [30]);
}

#[test]
fn a_read_only_open_refuses_a_log_it_cannot_replay() {
    let crashed = crashed_with_ten_rows();
    let before = image(crashed.path());
    match EmbeddedDatabase::open_read_only(crashed.path()) {
        Ok(db) => panic!("opened read-only with {} of 11 rows", count(&db, "kept")),
        Err(error) => assert!(error.to_string().contains("redo log"), "{error}"),
    }
    assert!(
        image(crashed.path()) == before,
        "a refused open must not change the directory"
    );
    drop(open(crashed.path()));
    let db = EmbeddedDatabase::open_read_only(crashed.path()).unwrap();
    assert_eq!(count(&db, "kept"), 11);
}

#[test]
fn a_readonly_open_refuses_a_damaged_log_unchanged() {
    let crashed = crashed_with_ten_rows();
    let log = RawLog::open(crashed.path());
    log.wipe(log.start + 4);
    let before = image(crashed.path());
    match EmbeddedDatabase::open_read_only(crashed.path()) {
        Ok(db) => panic!("opened read-only on damaged log with {} rows", count(&db, "kept")),
        Err(error) => {
            let msg = error.to_string();
            assert!(msg.contains("redo log"), "{msg}");
            assert!(msg.contains("Nothing was changed"), "{msg}");
        }
    }
    assert!(
        image(crashed.path()) == before,
        "a refused read-only open must not change the directory"
    );
}

// ---- A bulk load is not hidden by older records -----------------------------------------

const BULK_ROWS: i64 = crate::storage::sst_bulk_copy::SST_BULK_COPY_MIN_ROWS as i64;

fn bulk_copy(db: &EmbeddedDatabase, table: &str) {
    let rows: Vec<Vec<Option<String>>> = (1..=BULK_ROWS)
        .map(|id| vec![Some(id.to_string()), Some(format!("bulk {id}"))])
        .collect();
    let columns = ["id".to_string(), "body".to_string()];
    let copied = db
        .copy_bulk_insert(table, &columns, &rows)
        .expect("the bulk path takes this table")
        .unwrap();
    assert_eq!(copied as i64, BULK_ROWS);
}

fn bulk_table_after(prepare: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.execute("CREATE TABLE b (id SERIAL PRIMARY KEY, body TEXT)").unwrap();
    db.execute("INSERT INTO b (body) SELECT 'old' FROM generate_series(1, 500)")
        .unwrap();
    db.storage.flush().unwrap();
    for sql in prepare {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    bulk_copy(&db, "b");
    assert_eq!(count(&db, "b"), BULK_ROWS);
    let after = after_crash(dir.path());
    assert_eq!(count(&after, "b"), BULK_ROWS, "after {prepare:?}, COPY and a crash");
    assert_eq!(
        ints(&after, "SELECT id FROM b WHERE body = 'bulk 7'"),
        [7],
        "after {prepare:?}, COPY and a crash"
    );
}

#[test]
fn a_bulk_copy_after_restart_identity_survives_a_crash() {
    bulk_table_after(&["TRUNCATE b RESTART IDENTITY"]);
}

#[test]
fn a_bulk_copy_into_a_name_that_was_renamed_away_survives_a_crash() {
    bulk_table_after(&[
        "ALTER TABLE b RENAME TO b_old",
        "CREATE TABLE b (id SERIAL PRIMARY KEY, body TEXT)",
    ]);
}

#[test]
fn a_bulk_copy_into_an_emptied_or_recreated_table_survives_a_crash() {
    bulk_table_after(&["TRUNCATE b"]);
    bulk_table_after(&["DELETE FROM b"]);
    bulk_table_after(&["DROP TABLE b", "CREATE TABLE b (id SERIAL PRIMARY KEY, body TEXT)"]);
}

// ---- A commit that is too large for the log keeps its place in the order -----------------

#[test]
fn a_commit_that_bypasses_the_log_recovers_in_the_order_it_was_made() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(open(dir.path()));
    let key = b"meta:redo_order_probe";
    let write_small = {
        let db = Arc::downgrade(&db);
        move || {
            let db = db.upgrade().unwrap();
            db.storage
                .write_gate()
                .put(&db.storage.db(), key, b"small", None)
                .unwrap();
        }
    };
    let small = Arc::new(Mutex::new(None));
    let started = Arc::clone(&small);
    hooks(&db).set_before_native_write(Some(Arc::new(move || {
        // A commit from another session, exactly between the checkpoint that precedes the
        // large write and the write itself. It may wait for the large one or go first.
        let (done, finished) = mpsc::channel();
        let write_small = write_small.clone();
        *started.lock() = Some(std::thread::spawn(move || {
            write_small();
            let _ = done.send(());
        }));
        let _ = finished.recv_timeout(Duration::from_millis(500));
        Ok(())
    })));
    let mut batch = rocksdb::WriteBatch::default();
    batch.put(key, b"large");
    batch.put(b"meta:redo_order_filler", vec![7_u8; 3 * 1024 * 1024]);
    db.storage.write_gate().write(&db.storage.db(), batch, None).unwrap();
    hooks(&db).set_before_native_write(None);
    let small = small.lock().take().expect("the large write bypassed the log");
    small.join().unwrap();

    db.storage.direct_redo().unwrap().sync_latest().unwrap();
    let live = db.storage.db().get(key).unwrap();
    let after = after_crash(dir.path());
    assert_eq!(
        after.storage.db().get(key).unwrap(),
        live,
        "the order of the two writes"
    );
}
