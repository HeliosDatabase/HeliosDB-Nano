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
    clippy::many_single_char_names
)]

use heliosdb_nano::replication::checkpoint_transfer::{
    OnlineCheckpointExport, PhysicalStage, ReceiverStaging, TransferLimits,
};
use heliosdb_nano::replication::history::load_or_create_primary_history;
use heliosdb_nano::replication::physical::{poll_source, FlushMemo, MAX_BATCH_BYTES};
use heliosdb_nano::replication::physical_applier::{DerivedStateListener, PhysicalApplier};
use heliosdb_nano::storage::{StorageEngine, WriteGate};
use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use rocksdb::DB;
use std::path::Path;
use std::sync::Arc;
use uuid::Uuid;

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
/// its listener), the database, the engine, the stage that owns their RocksDB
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
}

impl Standby {
    fn new(setup: &[&str]) -> Self {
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
        }
    }

    fn run(&self, statements: &[&str]) {
        for sql in statements {
            self.primary
                .execute(sql)
                .unwrap_or_else(|e| panic!("primary `{sql}`: {e}"));
        }
    }

    /// Apply everything the primary has.
    fn sync(&self) {
        loop {
            let after = self.applier.writer().cursor().source_sequence();
            let poll = poll_source(&self.raw, self.history, after, MAX_BATCH_BYTES, &FlushMemo::new()).unwrap();
            if poll.batches.is_empty() {
                return;
            }
            for batch in &poll.batches {
                self.applier.apply(batch).unwrap();
            }
        }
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
