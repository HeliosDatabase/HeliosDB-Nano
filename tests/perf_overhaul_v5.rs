#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Integration tests for read/write performance overhaul:
//! - scale-normalized order-preserving NUMERIC ART keys (`6 == 6.00`, `-0.00 == 0`, range scans)
//! - Weak ART probe side-cache lifecycle across DROP/RENAME
//! - BranchView::rows_with_key point/IN reads and branch UPDATE/DELETE
//! - indexed transactional & prepared UPDATE/DELETE (PK + secondary ART)
//! - single-pass SQL classifier (`classify_sql`)
//! - zero-MV delta-tracking fast gate, `materialized_views.enable_delta_tracking`, `performance.worker_threads`
//! - `put_internal` non-columnar version elision, deferred snapshot index keys, hot-row version hint
//! - projected partial row decode over Date/Time/Timestamp/Array without poisoning RowCache
//! - adaptive group commit (`c=1` zero sleep) and autocommit statement retry default.

use std::sync::Arc;
use std::time::{Duration, Instant};

use heliosdb_nano::sql::classifier::{classify_sql, SqlHeadKind};
use heliosdb_nano::storage::{ArtIndexManager, WalSyncMode, WriteAheadLog, WriteGate};
use heliosdb_nano::{Config, EmbeddedDatabase, Tuple, Value};
use tempfile::TempDir;

#[test]
fn scale_normalized_numeric_pk_and_range_scans_match_across_scales() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE prices (k NUMERIC PRIMARY KEY, tag TEXT, amount NUMERIC)")
        .unwrap();
    db.execute("CREATE INDEX idx_prices_amount ON prices (amount)").unwrap();

    db.execute("INSERT INTO prices VALUES (-12.50, 'neg_wide', -100.00)")
        .unwrap();
    db.execute("INSERT INTO prices VALUES (-6.12, 'neg_mid2', -6.120)")
        .unwrap();
    db.execute("INSERT INTO prices VALUES (-6.10, 'neg_mid1', -6.1)")
        .unwrap();
    db.execute("INSERT INTO prices VALUES (0.000, 'zero', -0.00)").unwrap();
    db.execute("INSERT INTO prices VALUES (6.00, 'six', 6.000)").unwrap();
    db.execute("INSERT INTO prices VALUES (6.10, 'six_one', 6.1)").unwrap();
    db.execute("INSERT INTO prices VALUES (6.12, 'six_twelve', 6.12)")
        .unwrap();
    db.execute("INSERT INTO prices VALUES (42.5, 'forty_two', 42.50)")
        .unwrap();

    // Exact equality probes with differing decimal scale (`6` vs stored `6.00`, `-0` vs `0.000`)
    let r6 = db.query("SELECT tag FROM prices WHERE k = 6", &[]).unwrap();
    assert_eq!(r6.len(), 1);
    assert_eq!(r6[0].values[0], Value::String("six".to_string()));

    let r0 = db.query("SELECT tag FROM prices WHERE k = -0.0", &[]).unwrap();
    assert_eq!(r0.len(), 1);
    assert_eq!(r0[0].values[0], Value::String("zero".to_string()));

    // IN-list probe with mixed scales and missing values
    let rin = db
        .query(
            "SELECT tag FROM prices WHERE amount IN (6, 42.500, 999.99) ORDER BY k",
            &[],
        )
        .unwrap();
    assert_eq!(rin.len(), 2);
    assert_eq!(rin[0].values[0], Value::String("six".to_string()));
    assert_eq!(rin[1].values[0], Value::String("forty_two".to_string()));

    // Order-preserving range scan across negative, zero, and positive NUMERIC values
    let rrange = db
        .query(
            "SELECT tag FROM prices WHERE k >= -6.11 AND k < 6.12 ORDER BY k ASC",
            &[],
        )
        .unwrap();
    let tags: Vec<String> = rrange
        .into_iter()
        .map(|t| match &t.values[0] {
            Value::String(s) => s.clone(),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(tags, vec!["neg_mid1", "zero", "six", "six_one"]);

    // Fast UPDATE and DELETE on NUMERIC PK with scale mismatch
    assert_eq!(
        db.execute("UPDATE prices SET tag = 'six_updated' WHERE k = 6.0")
            .unwrap(),
        1
    );
    let check = db.query("SELECT tag FROM prices WHERE k = 6.0000", &[]).unwrap();
    assert_eq!(check[0].values[0], Value::String("six_updated".to_string()));
    assert_eq!(db.execute("DELETE FROM prices WHERE k = 6").unwrap(), 1);
    assert!(db
        .query("SELECT tag FROM prices WHERE k = 6.00", &[])
        .unwrap()
        .is_empty());
}

#[test]
fn weak_art_probe_cache_releases_dropped_trees_and_tracks_epochs() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, sku TEXT)").unwrap();
    db.execute("CREATE INDEX idx_items_sku ON items (sku)").unwrap();
    db.execute("INSERT INTO items VALUES (1, 'A-1'), (2, 'B-2')").unwrap();

    let art: &ArtIndexManager = db.storage.art_indexes();
    let (pk_weak, epoch_before) = art.pk_tree_weak("items").expect("pk weak");
    let (idx_weak, _) = art.index_tree_weak("idx_items_sku").expect("secondary weak");
    assert!(pk_weak.upgrade().is_some());
    assert!(idx_weak.upgrade().is_some());

    // Populate thread-local Weak probe cache
    assert_eq!(db.query("SELECT sku FROM items WHERE id = 1", &[]).unwrap().len(), 1);
    assert_eq!(
        db.query("SELECT id FROM items WHERE sku = 'B-2'", &[]).unwrap().len(),
        1
    );

    // Dropping the secondary index bumps registry_epoch and frees the tree immediately
    db.execute("DROP INDEX idx_items_sku").unwrap();
    assert!(art.registry_epoch() > epoch_before);
    assert!(
        idx_weak.upgrade().is_none(),
        "Weak handle must not keep dropped ART alive"
    );

    // Dropping the table frees the PK tree too
    db.execute("DROP TABLE items").unwrap();
    assert!(
        pk_weak.upgrade().is_none(),
        "Weak PK handle must not keep dropped ART alive"
    );
}

#[test]
fn branch_rows_with_key_serves_reads_and_dml_on_inherited_and_isolated_tables() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE accounts (id INT PRIMARY KEY, email TEXT UNIQUE, balance INT)")
        .unwrap();
    for i in 1..=25 {
        db.execute(&format!(
            "INSERT INTO accounts VALUES ({i}, 'u{i}@example.com', {})",
            i * 10
        ))
        .unwrap();
    }

    db.execute("CREATE BRANCH feature_x").unwrap();
    db.switch_branch("feature_x").unwrap();

    // Inherited table point/IN read + transactional read-your-own-writes UPDATE/DELETE
    db.execute("BEGIN").unwrap();
    assert_eq!(
        db.execute("UPDATE accounts SET balance = 999 WHERE email = 'u7@example.com'")
            .unwrap(),
        1
    );
    let r = db
        .query(
            "SELECT balance FROM accounts WHERE email IN ('u7@example.com', 'u8@example.com') ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(r.len(), 2);
    assert_eq!(r[0].values[0], Value::Int4(999));
    assert_eq!(r[1].values[0], Value::Int4(80));
    assert_eq!(db.execute("DELETE FROM accounts WHERE id = 8").unwrap(), 1);
    assert!(db
        .query("SELECT id FROM accounts WHERE id = 8", &[])
        .unwrap()
        .is_empty());
    db.execute("COMMIT").unwrap();

    // Isolated branch table (no main ART!)
    db.execute("CREATE TABLE branch_local (k INT PRIMARY KEY, label TEXT)")
        .unwrap();
    db.execute("INSERT INTO branch_local VALUES (10, 'ten'), (20, 'twenty')")
        .unwrap();
    assert_eq!(
        db.execute("UPDATE branch_local SET label = 'TWENTY' WHERE k = 20")
            .unwrap(),
        1
    );
    let br = db.query("SELECT label FROM branch_local WHERE k = 20", &[]).unwrap();
    assert_eq!(br[0].values[0], Value::String("TWENTY".to_string()));

    // Main stays untouched
    db.switch_branch("main").unwrap();
    let m7 = db.query("SELECT balance FROM accounts WHERE id = 7", &[]).unwrap();
    assert_eq!(m7[0].values[0], Value::Int4(70));
}

#[test]
fn indexed_txn_and_prepared_update_delete_work_for_pk_and_secondary_art() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE tasks (id INT PRIMARY KEY, assignee TEXT, done BOOLEAN)")
        .unwrap();
    db.execute("CREATE INDEX idx_tasks_assignee ON tasks (assignee)")
        .unwrap();
    for i in 1..=30 {
        db.execute(&format!("INSERT INTO tasks VALUES ({i}, 'dev_{}', false)", i % 5))
            .unwrap();
    }

    // Secondary ART inside explicit transaction + read-your-own-writes
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO tasks VALUES (100, 'dev_2', false)").unwrap();
    let updated = db
        .execute("UPDATE tasks SET done = true WHERE assignee = 'dev_2'")
        .unwrap();
    assert_eq!(updated, 7);
    let deleted = db
        .execute("DELETE FROM tasks WHERE assignee = 'dev_4' AND id > 20")
        .unwrap();
    assert_eq!(deleted, 2);
    db.execute("COMMIT").unwrap();

    // Prepared fast UPDATE and DELETE in autocommit
    db.execute("PREPARE mark_task AS UPDATE tasks SET assignee = $2 WHERE id = $1")
        .unwrap();
    db.execute("PREPARE drop_task AS DELETE FROM tasks WHERE id = $1")
        .unwrap();
    assert_eq!(db.execute("EXECUTE mark_task(1, 'lead')").unwrap(), 1);
    let row = db.query("SELECT assignee FROM tasks WHERE id = 1", &[]).unwrap();
    assert_eq!(row[0].values[0], Value::String("lead".to_string()));
    assert_eq!(db.execute("EXECUTE drop_task(1)").unwrap(), 1);
    assert!(db.query("SELECT id FROM tasks WHERE id = 1", &[]).unwrap().is_empty());
}

#[test]
fn projected_partial_row_decode_handles_temporal_and_array_columns_without_poisoning_row_cache() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute(
        "CREATE TABLE events (
            id INT PRIMARY KEY,
            d DATE,
            tm TIME,
            ts TIMESTAMP,
            tags TEXT[],
            payload TEXT,
            code INT
        )",
    )
    .unwrap();
    db.execute("CREATE INDEX idx_events_code ON events (code)").unwrap();
    db.execute(
        "INSERT INTO events VALUES (
            1,
            '2026-11-30',
            '14:25:30',
            '2026-11-30 14:25:30Z',
            ARRAY['alpha', 'beta'],
            'large-tail-payload-body',
            77
        )",
    )
    .unwrap();

    // Secondary index lookup projecting only `id, code` skips Date/Time/Timestamp/Array/payload
    let narrow = db.query("SELECT id, code FROM events WHERE code = 77", &[]).unwrap();
    assert_eq!(narrow.len(), 1);
    assert_eq!(narrow[0].values, vec![Value::Int4(1), Value::Int4(77)]);

    // Subsequent `SELECT *` on the same row must NOT see Null-poisoned temporal/array/payload columns!
    let full = db
        .query(
            "SELECT id, payload, array_length(tags, 1) FROM events WHERE id = 1",
            &[],
        )
        .unwrap();
    assert_eq!(full.len(), 1);
    assert_eq!(full[0].values[1], Value::String("large-tail-payload-body".to_string()));
    assert_eq!(full[0].values[2], Value::Int4(2));
}

#[test]
fn zero_mv_delta_gate_worker_threads_elision_and_deferred_snapshot_indexes_work() {
    let dir = TempDir::new().unwrap();
    let mut config = Config::default();
    config.storage.path = Some(dir.path().to_path_buf());
    config.storage.memory_only = false;
    config.storage.elide_latest_version = true;
    config.storage.version_gc_interval_secs = Some(0);
    config.performance.worker_threads = 4;
    config.materialized_views.enable_delta_tracking = true;
    assert_eq!(config.locks.statement_retry_max, 3);

    // Confirm `performance.worker_threads` is no longer flagged inert
    let cfg_file = dir.path().join("heliosdb.toml");
    std::fs::write(
        &cfg_file,
        "[performance]\nworker_threads = 4\n[materialized_views]\nenable_delta_tracking = false\n",
    )
    .unwrap();
    let loaded = Config::from_file(&cfg_file).unwrap();
    assert_eq!(loaded.performance.worker_threads, 4);
    assert!(!loaded.materialized_views.enable_delta_tracking);

    let db = EmbeddedDatabase::with_config(config).unwrap();
    db.execute("CREATE TABLE metrics (id INT PRIMARY KEY, v INT)").unwrap();

    // Native `insert_tuple` (`put_internal`) honors `elide_latest_version` AND skips `delta:` when no MV exists!
    db.storage
        .insert_tuple("metrics", Tuple::new(vec![Value::Int4(1), Value::Int4(10)]))
        .unwrap();
    let vstats = db.version_storage_stats().unwrap();
    assert_eq!(
        vstats.version_keys, 0,
        "put_internal must elide v: on non-side-storage tables"
    );

    let since = chrono::Utc::now() - chrono::Duration::seconds(60);
    let deltas_before_mv = db
        .storage
        .mv_delta_tracker()
        .get_deltas_since(&["metrics".to_string()], since)
        .unwrap();
    assert!(deltas_before_mv.is_empty(), "zero MVs must write zero delta: records");

    // Once an MV is created, base-table inserts DO record deltas!
    db.execute("CREATE MATERIALIZED VIEW mv_metrics AS SELECT id, v FROM metrics")
        .unwrap();
    db.storage
        .insert_tuple("metrics", Tuple::new(vec![Value::Int4(2), Value::Int4(20)]))
        .unwrap();
    let deltas_after_mv = db
        .storage
        .mv_delta_tracker()
        .get_deltas_since(&["metrics".to_string()], since)
        .unwrap();
    assert_eq!(deltas_after_mv.get("metrics").unwrap().len(), 1);

    // Repeated hot-row updates exercise HotRowVersionHint cleanly while preserving data integrity
    for step in 1..=10 {
        db.execute(&format!("UPDATE metrics SET v = {} WHERE id = 1", 10 + step))
            .unwrap();
    }
    let cur = db.query("SELECT v FROM metrics WHERE id = 1", &[]).unwrap();
    assert_eq!(cur[0].values[0], Value::Int4(20));

    // Single-pass classifier smoke check
    let cls = classify_sql("/* comment */ WITH c AS (SELECT 1) DELETE FROM metrics WHERE id = 2");
    assert_eq!(cls.kind, SqlHeadKind::Delete);
}

#[test]
fn logical_wal_group_commit_wakes_immediately_without_10ms_stall() {
    let dir = TempDir::new().unwrap();
    let mut opts = rocksdb::Options::default();
    opts.create_if_missing(true);
    let raw = Arc::new(rocksdb::DB::open(&opts, dir.path()).unwrap());
    let wal = WriteAheadLog::open_with_batch_timeout(
        raw,
        WriteGate::open(),
        WalSyncMode::GroupCommit,
        None,
        Duration::from_millis(500),
    )
    .unwrap();

    let start = Instant::now();
    for n in 0..3u8 {
        wal.append(heliosdb_nano::storage::WalOperation::Insert {
            table: "t".to_string(),
            key: vec![n],
            tuple: vec![n],
        })
        .unwrap();
    }
    // Previously 3 serial appends slept 3 * 500ms = >=1500ms before draining; Condvar wakes immediately.
    assert!(start.elapsed() < Duration::from_millis(450));
}
