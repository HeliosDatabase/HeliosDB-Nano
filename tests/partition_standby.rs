//! A physical standby follows partitioned tables live: the partition key and
//! bound records its primary writes are keys the standby's applier knows (no
//! unknown key, no full re-derivation), and the standby reads through the
//! partitioned table what the primary does, as partitions are added, written
//! and detached.
//!
//! The harness is the minimum of `tests/physical_standby_embedded.rs`: a
//! primary, a standby staged from its checkpoint, served by an
//! `EmbeddedDatabase`, fed the primary's batches by a `PhysicalApplier`.
#![cfg(all(feature = "ha-tier1", target_os = "linux"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::cast_possible_wrap,
    clippy::cast_possible_truncation,
    clippy::too_many_lines,
    clippy::similar_names,
    clippy::items_after_statements,
    clippy::option_if_let_else
)]

use heliosdb_nano::replication::checkpoint_transfer::{
    OnlineCheckpointExport, PhysicalStage, ReceiverStaging, TransferLimits,
};
use heliosdb_nano::replication::history::load_or_create_primary_history;
use heliosdb_nano::replication::physical::{poll_source, Durability, FlushMemo, PhysicalBatch, MAX_BATCH_BYTES};
use heliosdb_nano::replication::physical_applier::{DerivedStateListener, PhysicalApplier};
use heliosdb_nano::session::{IsolationLevel, SessionId};
use heliosdb_nano::storage::dump::DatabaseInterface;
use heliosdb_nano::storage::{debug_next_commit_stamped, StorageEngine, WriteGate};
use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use rocksdb::{WriteBatch, DB};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, PoisonError, RwLock};
use std::time::Duration;
use uuid::Uuid;

/// The commit hook is of the process: the test that arms it runs alone.
static COMMITS: RwLock<()> = RwLock::new(());

fn primary_config(path: &Path) -> Config {
    let mut config = Config::default();
    config.storage.path = Some(path.to_path_buf());
    config.storage.memory_only = false;
    config.replication.physical.enabled = true;
    config
}

fn stage(source: &DB, history: Uuid, root: &Path, config: &Config) -> PhysicalStage {
    let limits = TransferLimits::default();
    let export = OnlineCheckpointExport::create(source, history, root, limits).unwrap();
    let mut receiver = ReceiverStaging::begin(
        &root.join("standby"),
        &export.manifest_bytes().unwrap(),
        history,
        limits,
    )
    .unwrap();
    for (index, file) in export.manifest().files.iter().enumerate() {
        let mut offset = 0;
        while offset < file.size {
            let bytes = export.read_chunk(index as u32, offset, 64 * 1024).unwrap();
            receiver.append_chunk(index as u32, offset, &bytes).unwrap();
            offset += bytes.len() as u64;
        }
    }
    receiver.finish_download(config).unwrap().open(config).unwrap()
}

/// Fields drop in declaration order: the applier (which holds the database as
/// its listener), the database, the engine, the stage that owns their `RocksDB`
/// handle, the primary, and the directory last.
struct Standby {
    applier: PhysicalApplier,
    database: Arc<EmbeddedDatabase>,
    _engine: Arc<StorageEngine>,
    _stage: PhysicalStage,
    raw: Arc<DB>,
    primary: EmbeddedDatabase,
    history: Uuid,
    _root: tempfile::TempDir,
    /// A guard of [`COMMITS`].
    _commits: Box<dyn std::any::Any>,
}

impl Standby {
    fn new(setup: &[&str]) -> Self {
        let commits = COMMITS.read().unwrap_or_else(PoisonError::into_inner);
        Self::with(setup, Box::new(commits))
    }

    /// While no other test commits.
    fn alone(setup: &[&str]) -> Self {
        let commits = COMMITS.write().unwrap_or_else(PoisonError::into_inner);
        Self::with(setup, Box::new(commits))
    }

    fn with(setup: &[&str], commits: Box<dyn std::any::Any>) -> Self {
        let root = tempfile::tempdir().unwrap();
        let config = primary_config(&root.path().join("primary"));
        let primary = EmbeddedDatabase::with_config(config.clone()).unwrap();
        for sql in setup {
            primary
                .execute(sql)
                .unwrap_or_else(|e| panic!("primary setup `{sql}`: {e}"));
        }
        let raw = primary.storage.db();
        let history = load_or_create_primary_history(raw.path()).unwrap();
        let stage = stage(&raw, history, root.path(), &config);
        let path = stage.staging_path().to_path_buf();
        let engine = Arc::new(
            StorageEngine::open_physical_standby(
                &path,
                &primary_config(&path),
                Arc::clone(stage.writer()),
                WriteGate::closed("physical standby"),
            )
            .unwrap(),
        );
        let database = Arc::new(
            EmbeddedDatabase::with_physical_standby(primary_config(&path), Arc::clone(&engine))
                .unwrap_or_else(|e| panic!("with_physical_standby: {e}")),
        );
        let listener: Arc<dyn DerivedStateListener> = database.clone();
        let applier = PhysicalApplier::new(Arc::clone(&engine), Arc::clone(stage.writer()), listener).unwrap();
        Self {
            applier,
            database,
            _engine: engine,
            _stage: stage,
            raw,
            primary,
            history,
            _root: root,
            _commits: commits,
        }
    }

    fn run(&self, statements: &[&str]) {
        for sql in statements {
            self.primary
                .execute(sql)
                .unwrap_or_else(|e| panic!("primary `{sql}`: {e}"));
        }
    }

    /// The next write groups of the primary.
    fn poll(&self) -> Vec<PhysicalBatch> {
        let after = self.applier.writer().cursor().source_sequence();
        poll_source(&self.raw, self.history, after, MAX_BATCH_BYTES, &FlushMemo::new())
            .unwrap()
            .batches
    }

    /// Apply everything the primary has.
    fn sync(&self) {
        loop {
            let batches = self.poll();
            if batches.is_empty() {
                return;
            }
            for batch in &batches {
                self.applier.apply(batch).unwrap();
            }
        }
    }

    /// Apply everything the primary has, one write group at a time. After each, a REPEATABLE
    /// READ transaction starts on the standby: it reads what a plain statement reads then,
    /// and at the end, everything applied, still the same.
    fn sync_with_a_snapshot_per_group(&self, queries: &[&str]) {
        let db = &self.database;
        let read = |session: Option<SessionId>| -> Vec<Vec<Vec<Value>>> {
            let answer = |sql: &&str| match session {
                Some(session) => db.query_in_session(session, sql, &[]),
                None => db.query(sql, &[]),
            };
            let rows = |sql: &&str| answer(sql).unwrap_or_else(|e| panic!("standby `{sql}`: {e}"));
            let values = |sql| rows(sql).into_iter().map(|t| t.values).collect();
            queries.iter().map(values).collect()
        };
        let mut held = Vec::new();
        let mut hold = |group: usize| {
            let session = db.create_session("reader", IsolationLevel::RepeatableRead).unwrap();
            db.begin_transaction_for_session(session).unwrap();
            let now = read(None);
            assert_eq!(read(Some(session)), now, "a new snapshot, write group {group}");
            held.push((session, now));
        };
        hold(0);
        let mut groups = 0;
        loop {
            let batches = self.poll();
            if batches.is_empty() {
                break;
            }
            for batch in &batches {
                self.applier.apply(batch).unwrap();
                groups += 1;
                hold(groups);
            }
        }
        // What the primary says about its past does not depend on who holds a snapshot here.
        if self.primary.storage.catalog().table_exists("p").unwrap_or(false) {
            for snapshot in self.primary.storage.snapshot_manager().list_snapshots().unwrap() {
                let then = |db: &EmbeddedDatabase| {
                    let rows = db.storage.scan_table_at_snapshot("p", snapshot.timestamp).unwrap();
                    let mut rows: Vec<String> = rows.iter().map(|t| format!("{:?}", t.values)).collect();
                    rows.sort();
                    rows
                };
                assert_eq!(then(db), then(&self.primary), "AS OF {}", snapshot.timestamp);
            }
        }
        for (group, (session, first)) in held.into_iter().enumerate() {
            assert_eq!(
                read(Some(session)),
                first,
                "the snapshot after write group {group} of {groups}"
            );
            db.commit_transaction_for_session(session).unwrap();
            db.destroy_session(session).unwrap();
        }
    }

    /// Two transactions of the primary whose write groups arrive in the other order than
    /// their commit timestamps: `later` commits as a whole between the timestamp of
    /// `earlier` and its write.
    fn commit_crossed(&self, earlier: &str, later: &str) {
        let primary = &self.primary;
        let open = |sql: &str| {
            let session = primary.create_session("writer", IsolationLevel::ReadCommitted).unwrap();
            primary.begin_transaction_for_session(session).unwrap();
            primary.execute_in_session(session, sql).unwrap();
            session
        };
        let (first, second) = (open(earlier), open(later));
        let (stamped, is_stamped) = mpsc::channel::<()>();
        let (written, is_written) = mpsc::channel::<()>();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                is_stamped.recv().unwrap();
                primary.commit_transaction_for_session(second).unwrap();
                written.send(()).unwrap();
            });
            debug_next_commit_stamped(move |_, _| {
                stamped.send(()).unwrap();
                is_written
                    .recv_timeout(Duration::from_secs(20))
                    .expect("the later commit waits for the earlier one");
            });
            primary.commit_transaction_for_session(first).unwrap();
        });
    }

    /// The answer of `sql` on the primary and on the standby; they must agree.
    fn both(&self, sql: &str) -> Vec<Vec<Value>> {
        let on_primary: Vec<Vec<Value>> = self
            .primary
            .query(sql, &[])
            .unwrap_or_else(|e| panic!("primary `{sql}`: {e}"))
            .into_iter()
            .map(|t| t.values)
            .collect();
        let on_standby: Vec<Vec<Value>> = self
            .database
            .query(sql, &[])
            .unwrap_or_else(|e| panic!("standby `{sql}`: {e}"))
            .into_iter()
            .map(|t| t.values)
            .collect();
        assert_eq!(on_standby, on_primary, "the standby disagrees on `{sql}`");
        on_standby
    }
}

fn int(v: &Value) -> i64 {
    match v {
        Value::Int2(i) => i64::from(*i),
        Value::Int4(i) => i64::from(*i),
        Value::Int8(i) => *i,
        other => panic!("not an integer: {other:?}"),
    }
}

#[test]
fn a_standby_follows_partitioned_tables_as_they_change() {
    let standby = Standby::new(&[
        "CREATE TABLE m (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)",
        "CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)",
        "INSERT INTO m VALUES (1, 'a'), (2, 'b')",
    ]);
    standby.sync();
    assert_eq!(standby.both("SELECT count(*) FROM m").len(), 1);

    // DDL and routed rows applied live
    standby.run(&[
        "CREATE TABLE m_2 PARTITION OF m FOR VALUES FROM (10) TO (20)",
        "CREATE TABLE h (k INT NOT NULL) PARTITION BY HASH (k)",
        "CREATE TABLE h_0 PARTITION OF h FOR VALUES WITH (MODULUS 2, REMAINDER 0)",
        "CREATE TABLE h_1 PARTITION OF h FOR VALUES WITH (MODULUS 2, REMAINDER 1)",
        "INSERT INTO m VALUES (11, 'c'), (12, 'd')",
        "INSERT INTO h VALUES (1), (2), (3), (4)",
    ]);
    standby.sync();
    let stats = standby.applier.stats();
    assert_eq!(
        stats.unknown_keys, 0,
        "the partition records are keys the standby does not know: {stats:?}"
    );
    assert!(!stats.derived_state_suspect, "{stats:?}");
    assert_eq!(stats.full_rebuilds, 0, "{stats:?}");

    let ids: Vec<i64> = standby
        .both("SELECT id FROM m ORDER BY id")
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    assert_eq!(ids, vec![1, 2, 11, 12]);
    assert_eq!(int(&standby.both("SELECT count(*) FROM m_2")[0][0]), 2);
    assert_eq!(int(&standby.both("SELECT count(*) FROM h")[0][0]), 4);
    standby.both("SELECT count(*) FROM h_0");
    standby.both("SELECT v FROM m WHERE id = 11");
    let kinds = standby.both(
        "SELECT relname, relkind, relispartition FROM pg_class WHERE relname IN ('m', 'm_1', 'm_2') ORDER BY relname",
    );
    assert_eq!(
        kinds,
        vec![
            vec![
                Value::String("m".into()),
                Value::String("p".into()),
                Value::Boolean(false)
            ],
            vec![
                Value::String("m_1".into()),
                Value::String("r".into()),
                Value::Boolean(true)
            ],
            vec![
                Value::String("m_2".into()),
                Value::String("r".into()),
                Value::Boolean(true)
            ],
        ]
    );
    standby.both("SELECT count(*) FROM pg_inherits");

    // a detached partition stops being read through the table on the standby too
    standby.run(&["ALTER TABLE m DETACH PARTITION m_1"]);
    standby.sync();
    let ids: Vec<i64> = standby
        .both("SELECT id FROM m ORDER BY id")
        .iter()
        .map(|r| int(&r[0]))
        .collect();
    assert_eq!(ids, vec![11, 12]);
    assert_eq!(int(&standby.both("SELECT count(*) FROM m_1")[0][0]), 2);
    assert_eq!(standby.applier.stats().unknown_keys, 0);
}

/// The standby may be older than the first partitioned table of the primary.
#[test]
fn a_standby_reads_partitioned_tables_created_after_it() {
    let standby = Standby::new(&["CREATE TABLE plain (id INT)", "INSERT INTO plain VALUES (1)"]);
    standby.sync();
    standby.both("SELECT * FROM plain");
    standby.run(&[
        "CREATE TABLE m (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)",
        "CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)",
        "INSERT INTO m VALUES (1, 'a'), (2, 'b')",
    ]);
    standby.sync();
    assert_eq!(int(&standby.both("SELECT count(*) FROM m")[0][0]), 2);
    assert_eq!(standby.both("SELECT v FROM m WHERE id = 2").len(), 1);
}

/// Queries on the standby read the partitions one after the other: a row that moves between
/// two of them meanwhile is still read once.
#[test]
fn a_standby_reads_every_row_once_while_rows_move() {
    let standby = Standby::new(&[
        "CREATE TABLE m (k INT NOT NULL, id INT NOT NULL) PARTITION BY LIST (k)",
        "CREATE TABLE m_0 PARTITION OF m FOR VALUES IN (0)",
        "CREATE TABLE m_1 PARTITION OF m FOR VALUES IN (1)",
        "CREATE TABLE m_2 PARTITION OF m FOR VALUES IN (2)",
    ]);
    let rows: Vec<String> = (0..900).map(|id| format!("({}, {id})", id % 3)).collect();
    standby.run(&[&format!("INSERT INTO m VALUES {}", rows.join(", "))]);
    standby.sync();
    let done = Arc::new(AtomicBool::new(false));
    let reader = {
        let (database, done) = (Arc::clone(&standby.database), Arc::clone(&done));
        std::thread::spawn(move || {
            let mut reads = 0_i64;
            while !done.load(Ordering::Acquire) {
                // Another text each time: no answer from a cache.
                let sql = format!("SELECT id FROM m WHERE id > -1 - {reads}");
                let rows = database.query(&sql, &[]).unwrap();
                let ids: std::collections::BTreeSet<i64> = rows.iter().map(|r| int(&r.values[0])).collect();
                assert_eq!((rows.len(), ids.len()), (900, 900), "read {reads}");
                reads += 1;
            }
            reads
        })
    };
    for round in 0..24 {
        let (from, to) = if round % 2 == 0 { (0, 2) } else { (2, 0) };
        standby.run(&[&format!(
            "UPDATE m SET k = {to} WHERE k = {from} AND id % 3 = 0 AND id < 300"
        )]);
        standby.sync();
        if reader.is_finished() {
            break;
        }
    }
    done.store(true, Ordering::Release);
    assert!(reader.join().unwrap() > 10);
    standby.both("SELECT k, count(*) FROM m GROUP BY k ORDER BY k");
}

/// Transactions of the standby do not make its clock run ahead of its primary's commits: a
/// later commit is not part of a snapshot taken before it arrived.
#[test]
fn a_repeatable_read_transaction_on_a_standby_does_not_see_later_commits() {
    let standby = Standby::new(&["CREATE TABLE p (id INT, v INT)", "INSERT INTO p VALUES (1, 5), (2, 15)"]);
    standby.sync();
    let db = &standby.database;
    let begin = |level| {
        let session = db.create_session("reader", level).unwrap();
        db.begin_transaction_for_session(session).unwrap();
        session
    };
    let value = |session| {
        int(&db
            .query_in_session(session, "SELECT v FROM p WHERE id = 1", &[])
            .unwrap()[0]
            .values[0])
    };
    for level in [IsolationLevel::ReadCommitted, IsolationLevel::RepeatableRead] {
        for _ in 0..100 {
            let session = begin(level);
            value(session);
            db.commit_transaction_for_session(session).unwrap();
            db.destroy_session(session).unwrap();
        }
    }
    let (kept, fresh) = (
        begin(IsolationLevel::RepeatableRead),
        begin(IsolationLevel::ReadCommitted),
    );
    #[allow(deprecated)]
    let handle = db.begin_transaction().unwrap();
    let dump = db.open_dump_snapshot().unwrap();
    let dumped = || db.scan_table_at_dump_snapshot("p", dump.as_ref()).unwrap();
    let before = dumped();
    assert_eq!((value(kept), value(fresh)), (5, 5));
    standby.run(&["UPDATE p SET v = v + 1 WHERE id = 1"]);
    standby.sync();
    assert_eq!((value(kept), value(fresh)), (5, 6));
    assert_eq!(
        int(&handle.query("SELECT v FROM p WHERE id = 1", &[]).unwrap()[0].values[0]),
        5
    );
    assert_eq!(dumped(), before);
    standby.both("SELECT * FROM p ORDER BY id");
}

/// Every state between two write groups of the primary can be a snapshot of the standby.
#[test]
fn a_snapshot_on_a_standby_is_the_state_after_a_write_group_and_stays_it() {
    let standby = Standby::new(&[
        "CREATE TABLE p (id INT PRIMARY KEY, v INT)",
        "INSERT INTO p VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
        "CREATE TABLE m (k INT NOT NULL, id INT NOT NULL) PARTITION BY LIST (k)",
        "CREATE TABLE m_0 PARTITION OF m FOR VALUES IN (0)",
        "CREATE TABLE m_1 PARTITION OF m FOR VALUES IN (1)",
        "INSERT INTO m VALUES (0, 1), (0, 2), (1, 3)",
    ]);
    standby.sync();
    let queries = [
        "SELECT id, v FROM p ORDER BY id",
        "SELECT v FROM p WHERE id = 1",
        "SELECT v FROM p WHERE id = 2",
        "SELECT v FROM p WHERE id = 3",
        "SELECT v FROM p WHERE id = 9",
        "SELECT count(*) FROM p",
        "SELECT k, id FROM m ORDER BY id",
    ];
    standby.run(&[
        "UPDATE p SET v = 11 WHERE id = 1",
        "UPDATE p SET id = 9 WHERE id = 3",
        "DELETE FROM p WHERE id = 2",
        "INSERT INTO p VALUES (2, 21), (5, 50)",
        "UPDATE m SET k = 1 WHERE id = 1",
        "BEGIN",
        "UPDATE m SET k = 0 WHERE id = 3",
        "UPDATE p SET v = v + 1",
        "COMMIT",
        "INSERT INTO p SELECT g, g FROM generate_series(100, 400) g",
        "UPDATE p SET v = 0 WHERE id = 100",
        "DELETE FROM p WHERE id = 101",
    ]);
    standby.sync_with_a_snapshot_per_group(&queries);
    standby.both("SELECT id, v FROM p ORDER BY id");
}

/// The write groups of two commits can arrive in the other order than their timestamps.
#[test]
fn a_snapshot_on_a_standby_leaves_out_an_older_commit_that_arrives_after_it() {
    let standby = Standby::alone(&[
        "CREATE TABLE p (id INT PRIMARY KEY, v INT)",
        "INSERT INTO p VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
        "CREATE TABLE m (k INT NOT NULL, id INT NOT NULL) PARTITION BY LIST (k)",
        "CREATE TABLE m_0 PARTITION OF m FOR VALUES IN (0)",
        "CREATE TABLE m_1 PARTITION OF m FOR VALUES IN (1)",
        "INSERT INTO m VALUES (0, 1), (0, 2), (1, 3)",
    ]);
    standby.sync();
    let queries = [
        "SELECT id, v FROM p ORDER BY id",
        "SELECT v FROM p WHERE id = 1",
        "SELECT v FROM p WHERE id = 2",
        "SELECT v FROM p WHERE id = 7",
        "SELECT count(*) FROM p",
        "SELECT k, id FROM m ORDER BY id",
    ];
    for (earlier, later) in [
        ("UPDATE p SET v = 11 WHERE id = 1", "UPDATE p SET v = 21 WHERE id = 2"),
        ("DELETE FROM p WHERE id = 1", "UPDATE p SET v = 22 WHERE id = 2"),
        ("INSERT INTO p VALUES (7, 70)", "DELETE FROM p WHERE id = 3"),
        ("UPDATE p SET id = 1 WHERE id = 7", "INSERT INTO p VALUES (8, 80)"),
        ("UPDATE m SET k = 1 WHERE id = 1", "UPDATE m SET k = 1 WHERE id = 2"),
        (
            "INSERT INTO p SELECT g, g FROM generate_series(100, 300) g",
            "UPDATE p SET v = 41 WHERE id = 4",
        ),
        ("UPDATE p SET v = 1 WHERE id = 100", "UPDATE p SET v = 1 WHERE id = 200"),
    ] {
        standby.commit_crossed(earlier, later);
        standby.sync_with_a_snapshot_per_group(&queries);
        standby.both("SELECT id, v FROM p ORDER BY id");
        standby.both("SELECT k, id FROM m ORDER BY id");
    }
}

/// One statement can write its rows in several groups, all with its one timestamp.
#[test]
fn a_snapshot_on_a_standby_leaves_out_the_rest_of_a_statement_that_arrives_after_it() {
    let standby = Standby::new(&[
        "CREATE TABLE p (id INT, v INT)",
        "INSERT INTO p VALUES (1, 10), (2, 20), (3, 30)",
    ]);
    standby.sync();
    let raw = &standby.raw;
    let image = raw.get("data:p:3").unwrap().expect("the third row");
    let at = standby.primary.storage.next_commit_timestamp(false);
    for row in [1, 2] {
        let mut group = WriteBatch::default();
        group.put(format!("data:p:{row}"), &image);
        group.put(format!("v:p:{row}:{at}"), &image);
        group.put(format!("v_idx:p:{row}:{:020}", u64::MAX - at), at.to_be_bytes());
        raw.write(group).unwrap();
    }
    standby.sync_with_a_snapshot_per_group(&["SELECT id, v FROM p ORDER BY id"]);
    assert_eq!(
        standby
            .database
            .query("SELECT id FROM p WHERE id = 3", &[])
            .unwrap()
            .len(),
        3
    );
}

/// Several sessions of the primary move rows in transactions while the standby is read.
#[test]
fn a_standby_reads_every_row_once_while_transactions_move_rows() {
    const ROWS: i64 = 120;
    let standby = Standby::new(&[
        "CREATE TABLE m (id INT NOT NULL, v INT NOT NULL) PARTITION BY RANGE (v)",
        "CREATE TABLE m_0 PARTITION OF m FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (10) TO (20)",
        "CREATE TABLE m_2 PARTITION OF m FOR VALUES FROM (20) TO (30)",
        "CREATE TABLE c (n INT)",
        "INSERT INTO c VALUES (0)",
    ]);
    let rows: Vec<String> = (0..ROWS).map(|id| format!("({id}, {})", id % 30)).collect();
    standby.run(&[&format!("INSERT INTO m VALUES {}", rows.join(", "))]);
    standby.sync();
    let done = AtomicBool::new(false);
    let (primary, database) = (&standby.primary, &standby.database);
    let read_all = |session: Option<SessionId>, turn: i64, what: &str| {
        // Another text each time: no answer from a cache.
        let sql = format!("SELECT id FROM m WHERE id > -1 - {turn}");
        let rows = match session {
            Some(session) => database.query_in_session(session, &sql, &[]),
            None => database.query(&sql, &[]),
        };
        let ids: Vec<i64> = rows.unwrap().iter().map(|r| int(&r.values[0])).collect();
        let distinct: std::collections::BTreeSet<i64> = ids.iter().copied().collect();
        assert_eq!((ids.len() as i64, distinct.len() as i64), (ROWS, ROWS), "{what}");
    };
    let counter = |session: Option<SessionId>| {
        let rows = match session {
            Some(session) => database.query_in_session(session, "SELECT n FROM c", &[]),
            None => database.query("SELECT n FROM c", &[]),
        };
        int(&rows.unwrap()[0].values[0])
    };
    let begin = |level| {
        let session = database.create_session("reader", level).unwrap();
        database.begin_transaction_for_session(session).unwrap();
        session
    };
    let end = |session| {
        database.commit_transaction_for_session(session).unwrap();
        database.destroy_session(session).unwrap();
    };
    struct Done<'a>(&'a AtomicBool);
    impl Drop for Done<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    std::thread::scope(|scope| {
        for mover in 0..2_i64 {
            let done = &done;
            scope.spawn(move || {
                let mut step = mover;
                while !done.load(Ordering::Acquire) {
                    // One session per transaction, each on rows of its own.
                    let session = primary.create_session("mover", IsolationLevel::ReadCommitted).unwrap();
                    primary.begin_transaction_for_session(session).unwrap();
                    let (id, v) = (step * 7 % (ROWS / 2) * 2 + mover, step * 11 % 30);
                    for sql in [
                        format!("UPDATE m SET v = {v} WHERE id = {id}"),
                        "UPDATE c SET n = n + 1".to_string(),
                    ] {
                        primary.execute_in_session(session, &sql).unwrap();
                        if mover == 1 {
                            break;
                        }
                    }
                    primary.commit_transaction_for_session(session).unwrap();
                    primary.destroy_session(session).unwrap();
                    step += 1;
                }
            });
        }
        let readers: Vec<_> = (0..3)
            .map(|reader| {
                let done = &done;
                scope.spawn(move || {
                    let _done = Done(done);
                    for turn in 0..60 {
                        match reader {
                            0 => read_all(None, turn, "a plain statement"),
                            1 => {
                                let session = begin(IsolationLevel::ReadCommitted);
                                read_all(Some(session), turn, "READ COMMITTED");
                                end(session);
                            }
                            _ => {
                                let before = counter(None);
                                let session = begin(IsolationLevel::RepeatableRead);
                                let first = counter(Some(session));
                                read_all(Some(session), turn, "REPEATABLE READ");
                                read_all(Some(session), turn + 60, "REPEATABLE READ, again");
                                assert_eq!(counter(Some(session)), first, "the snapshot changed");
                                end(session);
                                assert!(
                                    before <= first,
                                    "a snapshot from before what was read: {before}, {first}"
                                );
                                assert!(first <= counter(None));
                            }
                        }
                        if done.load(Ordering::Acquire) {
                            return;
                        }
                    }
                })
            })
            .collect();
        while readers.iter().any(|reader| !reader.is_finished()) {
            let batches = standby.poll();
            if batches.is_empty() {
                std::thread::sleep(Duration::from_millis(1));
            } else {
                standby.applier.apply_run(&batches, Durability::Deferred).unwrap();
            }
        }
    });
    standby.sync();
    assert_eq!(standby.both("SELECT id, v FROM m ORDER BY id").len(), ROWS as usize);
}

/// What a primary changes of a table itself reaches an older snapshot too: its rows are
/// still there, in the columns the table has now.
#[test]
fn a_snapshot_on_a_standby_outlives_changes_of_its_tables() {
    let standby = Standby::new(&[
        "CREATE TABLE p (id INT PRIMARY KEY, gone TEXT, v INT)",
        "INSERT INTO p VALUES (1, 'a', 10), (2, 'b', 20)",
        "CREATE TABLE cut (id INT)",
        "INSERT INTO cut VALUES (1), (2), (3)",
        "CREATE TABLE new_kind (id INT)",
        "INSERT INTO new_kind VALUES (1)",
        "CREATE TABLE side (id INT, v INT STORAGE COLUMNAR, w TEXT STORAGE DICTIONARY)",
        "INSERT INTO side VALUES (1, 10, 'x'), (2, 20, 'y')",
    ]);
    standby.sync();
    let db = &standby.database;
    let session = db.create_session("reader", IsolationLevel::RepeatableRead).unwrap();
    db.begin_transaction_for_session(session).unwrap();
    let read = |sql: &str| -> Vec<Vec<Value>> {
        let rows = db
            .query_in_session(session, sql, &[])
            .unwrap_or_else(|e| panic!("`{sql}`: {e}"));
        rows.into_iter().map(|row| row.values).collect()
    };
    let ints = |sql: &str| -> Vec<i64> { read(sql).iter().flatten().map(int).collect() };
    let side = read("SELECT * FROM side ORDER BY id");
    assert_eq!(side.len(), 2);
    standby.run(&[
        "UPDATE p SET v = 11 WHERE id = 1",
        "ALTER TABLE p DROP COLUMN gone",
        "ALTER TABLE p ADD COLUMN w INT DEFAULT 7",
        "DELETE FROM p WHERE id = 2",
        "TRUNCATE cut",
        "DROP TABLE new_kind",
        "CREATE TABLE new_kind (id TEXT, more INT)",
        "INSERT INTO new_kind VALUES ('one', 1)",
        "UPDATE side SET v = 11, w = 'z' WHERE id = 1",
        "DELETE FROM side WHERE id = 2",
    ]);
    standby.sync();
    assert_eq!(ints("SELECT id, v, w FROM p ORDER BY id"), [1, 10, 7, 2, 20, 7]);
    assert_eq!(ints("SELECT v FROM p WHERE id = 2"), [20]);
    assert_eq!(ints("SELECT id FROM cut ORDER BY id"), [1, 2, 3]);
    assert_eq!(read("SELECT * FROM new_kind"), Vec::<Vec<Value>>::new());
    assert_eq!(read("SELECT * FROM side ORDER BY id"), side);
    db.commit_transaction_for_session(session).unwrap();
    assert_eq!(ints("SELECT v FROM p"), [11]);
    assert_eq!(read("SELECT id FROM cut"), Vec::<Vec<Value>>::new());
    for table in ["p", "new_kind", "side"] {
        standby.both(&format!("SELECT * FROM {table}"));
    }
}

/// Community placement (`meta:partcomm:`, `partmap:`) replicates to a physical standby,
/// and `REBALANCE PARTITIONS` splits without aborting live `REPEATABLE READ` snapshots (`RS-9`).
#[test]
fn community_rebalance_on_standby_with_live_snapshots() {
    let standby = Standby::new(&[
        "CREATE TABLE edges (from_node INT NOT NULL, to_node INT NOT NULL)",
        "INSERT INTO edges VALUES (1,2),(2,3),(3,1),(10,11),(11,12),(12,10),\
         (20,21),(21,22),(22,20),(30,31),(31,32),(32,30)",
        "CREATE TABLE entities (id INT PRIMARY KEY, label TEXT) \
         PARTITION BY COMMUNITY (id USING edges PARTITIONS 4)",
        "INSERT INTO entities VALUES (1,'a'),(2,'a'),(3,'a'),(10,'b'),(11,'b'),\
         (12,'b'),(20,'c'),(21,'c'),(22,'c'),(30,'d'),(31,'d'),(32,'d')",
    ]);
    standby.sync();
    standby.both("SELECT id, label FROM entities ORDER BY id");
    standby.both("SELECT id FROM entities WHERE id = 11");

    standby.run(&[
        "ALTER TABLE entities REBALANCE PARTITIONS USING LEIDEN",
        "INSERT INTO entities VALUES (4, 'a_new'), (40, 'e')",
    ]);
    standby.sync_with_a_snapshot_per_group(&[
        "SELECT count(*) FROM entities",
        "SELECT id, label FROM entities WHERE id = 11",
        "SELECT id FROM entities WHERE id IN (1, 10, 20, 30) ORDER BY id",
    ]);
    standby.both("SELECT id, label FROM entities ORDER BY id");
    standby.both("SELECT id FROM entities WHERE id = 11");
    standby.both("SELECT id FROM entities WHERE id IN (1, 2, 3, 4, 40) ORDER BY id");
}
