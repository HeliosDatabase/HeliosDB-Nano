#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::storage::index_snapshot::{art_snapshot_key, art_snapshot_marker_key};
use heliosdb_nano::storage::ArtIndexManager;
use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use tempfile::TempDir;

fn index_row_count(db: &EmbeddedDatabase, index_name: &str, value: Value) -> usize {
    let key = ArtIndexManager::encode_key(&[value]);
    db.storage.art_indexes().index_get_all(index_name, &key).len()
}

fn count_rows(db: &EmbeddedDatabase, sql: &str) -> i64 {
    let rows = db.query(sql, &[]).unwrap();
    match rows[0].values.first() {
        Some(Value::Int8(n)) => *n,
        Some(Value::Int4(n)) => i64::from(*n),
        other => panic!("expected integer count, got {other:?}"),
    }
}

#[test]
fn n_l02_incremental_crash_recovery_art_and_hnsw() {
    let temp = TempDir::new().unwrap();

    {
        let mut cfg = Config::default();
        cfg.storage.memory_only = false;
        cfg.storage.path = Some(temp.path().to_path_buf());
        cfg.storage.flush_on_close = false;
        let db = EmbeddedDatabase::with_config(cfg).unwrap();
        db.execute("CREATE TABLE items (id INT PRIMARY KEY, tag TEXT, emb VECTOR(4))")
            .unwrap();
        db.execute("CREATE INDEX idx_items_tag ON items(tag)").unwrap();
        db.execute("CREATE INDEX idx_items_emb ON items USING hnsw (emb)")
            .unwrap();
        for i in 0..80_i16 {
            let v = f32::from(i) * 0.5;
            db.execute(&format!(
                "INSERT INTO items VALUES ({i}, 'tag_{}', '[{v}, {}, {}, 1.0]')",
                i % 5,
                v + 1.0,
                v * 0.5
            ))
            .unwrap();
        }

        let ckpt = db.storage.persist_index_snapshots().unwrap();
        assert!(ckpt.persisted);
        assert_eq!(ckpt.art_tables, 1);
        assert_eq!(ckpt.vector_graphs, 1);

        // Post-checkpoint insert, update, and delete before simulated crash.
        db.execute("INSERT INTO items VALUES (1000, 'post_new', '[90.0, 91.0, 45.0, 1.0]')")
            .unwrap();
        db.execute("UPDATE items SET tag = 'post_upd', emb = '[120.0, 121.0, 60.0, 1.0]' WHERE id = 5")
            .unwrap();
        db.execute("DELETE FROM items WHERE id = 6").unwrap();

        db.storage.set_index_snapshots_on_close(false);
    }

    let db = EmbeddedDatabase::new(temp.path()).unwrap();
    let report = db.storage.last_index_open_report().unwrap();
    assert_eq!(report.tables_from_snapshot, 1, "ART must load from v2 snapshot: {report:?}");
    assert_eq!(report.tables_scanned, 0, "ART must not full-scan: {report:?}");
    assert_eq!(report.vector_reloaded, 1, "HNSW must reload from sidecar: {report:?}");
    assert_eq!(report.vector_rebuilt, 0, "HNSW must not full-rebuild: {report:?}");

    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM items"), 80);
    assert_eq!(index_row_count(&db, "idx_items_tag", Value::String("post_new".into())), 1);
    assert_eq!(index_row_count(&db, "idx_items_tag", Value::String("post_upd".into())), 1);
    // Row 5 was originally tag_0 and row 6 was tag_1; after update/delete check exact counts.
    assert_eq!(index_row_count(&db, "idx_items_tag", Value::String("tag_0".into())), 15);
    assert_eq!(index_row_count(&db, "idx_items_tag", Value::String("tag_1".into())), 15);

    // Post-checkpoint vector insert/update/delete reflected in HNSW search.
    let knn_new = db
        .query("SELECT id FROM items ORDER BY emb <-> '[90.0, 91.0, 45.0, 1.0]' LIMIT 1", &[])
        .unwrap();
    assert_eq!(knn_new[0].values[0], Value::Int4(1000));

    let knn_upd = db
        .query("SELECT id FROM items ORDER BY emb <-> '[120.0, 121.0, 60.0, 1.0]' LIMIT 1", &[])
        .unwrap();
    assert_eq!(knn_upd[0].values[0], Value::Int4(5));
}

#[test]
fn n_l02_corrupt_crc_or_marker_falls_back_to_full_scan() {
    let temp = TempDir::new().unwrap();

    {
        let db = EmbeddedDatabase::new(temp.path()).unwrap();
        db.execute("CREATE TABLE t_crc (id INT PRIMARY KEY, k TEXT)")
            .unwrap();
        db.execute("CREATE INDEX idx_t_crc_k ON t_crc(k)").unwrap();
        for i in 0..20 {
            db.execute(&format!("INSERT INTO t_crc VALUES ({i}, 'v{}')", i % 4))
                .unwrap();
        }
        let ckpt = db.storage.persist_index_snapshots().unwrap();
        assert!(ckpt.persisted);

        // Corrupt one byte of the snapshot blob without updating marker's blob_crc32c.
        let snap_key = art_snapshot_key("t_crc");
        let mut blob = db.storage.get(&snap_key).unwrap().unwrap();
        blob[0] ^= 0xFF;
        db.storage.put(&snap_key, &blob).unwrap();

        db.storage.set_index_snapshots_on_close(false);
    }

    let db = EmbeddedDatabase::new(temp.path()).unwrap();
    let report = db.storage.last_index_open_report().unwrap();
    assert_eq!(report.tables_from_snapshot, 0, "corrupt blob CRC32C must reject snapshot");
    assert_eq!(report.tables_scanned, 1, "corrupt blob must trigger full scan rebuild");
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM t_crc"), 20);
    assert_eq!(index_row_count(&db, "idx_t_crc_k", Value::String("v0".into())), 5);

    // Also test corrupt marker header CRC32C.
    db.storage.persist_index_snapshots().unwrap();
    let marker_key = art_snapshot_marker_key("t_crc");
    let mut marker_bytes = db.storage.get(&marker_key).unwrap().unwrap();
    marker_bytes[15] ^= 0xAA;
    db.storage.put(&marker_key, &marker_bytes).unwrap();
    db.storage.set_index_snapshots_on_close(false);
    drop(db);

    let db2 = EmbeddedDatabase::new(temp.path()).unwrap();
    let report2 = db2.storage.last_index_open_report().unwrap();
    assert_eq!(report2.tables_from_snapshot, 0, "corrupt marker CRC32C must reject snapshot");
    assert_eq!(report2.tables_scanned, 1);
}

#[test]
fn n_l02_wal_gap_falls_back_to_full_scan() {
    let temp = TempDir::new().unwrap();

    // Exercise RocksDB WAL mode (`direct_redo_lgwr = Some(false)`) and purge the WAL.
    let mut cfg = Config::default();
    cfg.storage.direct_redo_lgwr = Some(false);
    {
        let engine = heliosdb_nano::storage::StorageEngine::open(temp.path(), &cfg).unwrap();
        let catalog = heliosdb_nano::storage::Catalog::new(&engine);
        let schema = heliosdb_nano::Schema::new(vec![
            heliosdb_nano::Column::new("t_gap_id", heliosdb_nano::DataType::Int4).primary_key(),
            heliosdb_nano::Column::new("val", heliosdb_nano::DataType::Text),
        ]);
        catalog.create_table("t_gap", schema).unwrap();
        for i in 0..10 {
            engine
                .insert_tuple(
                    "t_gap",
                    heliosdb_nano::Tuple::new(vec![Value::Int4(i), Value::String(format!("v{i}"))]),
                )
                .unwrap();
        }
        engine.persist_index_snapshots().unwrap();
        // Write another row and flush RocksDB + purge WAL files to induce a WAL gap.
        engine
            .insert_tuple(
                "t_gap",
                heliosdb_nano::Tuple::new(vec![Value::Int4(99), Value::String("v99".into())]),
            )
            .unwrap();
        engine.flush().unwrap();
        drop(engine);

        for entry in std::fs::read_dir(temp.path()).unwrap().flatten() {
            let p = entry.path();
            if p.extension().and_then(|e| e.to_str()) == Some("log") {
                let _ = std::fs::remove_file(p);
            }
        }
    }

    let engine = heliosdb_nano::storage::StorageEngine::open(temp.path(), &cfg).unwrap();
    let catalog = heliosdb_nano::storage::Catalog::new(&engine);
    catalog.rebuild_all_indexes().unwrap();
    let report = engine.last_index_open_report().unwrap();
    assert_eq!(report.tables_from_snapshot, 0, "WAL gap must fall back to full scan: {report:?}");
    assert_eq!(report.tables_scanned, 1);
    assert!(report.wal_gap_fallbacks >= 1, "report must record WAL gap fallback: {report:?}");
}

const CRASH_CHILD_ENV: &str = "HELIOS_N_L02_OVERSIZED_CRASH_CHILD_DIR";

#[test]
fn n_l02_direct_redo_oversized_native_wal_recovery() {
    // Child process simulates a real crash (`std::process::exit(0)` skips Drop/`~DBImpl()`,
    // so RocksDB does not run `FlushReason::kShutDown` for `disable_wal` redo writes and
    // leaves both the redo segments and the oversized native `.log` WAL intact on disk).
    if let Ok(child_dir) = std::env::var(CRASH_CHILD_ENV) {
        let mut cfg = Config::default();
        cfg.storage.memory_only = false;
        cfg.storage.path = Some(std::path::PathBuf::from(&child_dir));
        cfg.storage.direct_redo_lgwr = Some(true);
        cfg.storage.durable_commit = true;
        cfg.storage.flush_on_close = false;

        let db = EmbeddedDatabase::with_config(cfg).unwrap();
        db.execute("CREATE TABLE t_over (id INT PRIMARY KEY, tag TEXT, payload TEXT)")
            .unwrap();
        db.execute("CREATE INDEX idx_t_over_tag ON t_over(tag)").unwrap();
        for i in 0..5_i32 {
            db.execute(&format!("INSERT INTO t_over VALUES ({i}, 'seed_{i}', 'small')"))
                .unwrap();
        }
        let ckpt = db.storage.persist_index_snapshots().unwrap();
        assert!(ckpt.persisted);

        db.execute("INSERT INTO t_over VALUES (100, 'pre_oversized', 'small')")
            .unwrap();

        let schema = db.storage.catalog().get_table_schema("t_over").unwrap();
        let big_payload = "x".repeat(100 * 1024);
        let mut prepared = Vec::with_capacity(200);
        for id in 1000..1200_i32 {
            let row_id = db.storage.next_row_id("t_over").unwrap();
            let tag = if id == 1100 {
                "oversized_needle".to_string()
            } else {
                format!("over_{id}")
            };
            prepared.push((
                row_id,
                heliosdb_nano::Tuple::new(vec![
                    Value::Int4(id),
                    Value::String(tag),
                    Value::String(big_payload.clone()),
                ]),
            ));
        }
        db.storage
            .insert_prepared_tuples_fast_batch("t_over", prepared, &schema)
            .unwrap();

        db.execute("INSERT INTO t_over VALUES (9999, 'post_oversized', 'small')")
            .unwrap();
        std::process::exit(0);
    }

    let temp = TempDir::new().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("n_l02_direct_redo_oversized_native_wal_recovery")
        .env(CRASH_CHILD_ENV, temp.path())
        .status()
        .unwrap();
    assert!(status.success(), "crash child failed: {status:?}");

    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(temp.path().to_path_buf());
    cfg.storage.direct_redo_lgwr = Some(true);
    cfg.storage.durable_commit = true;
    cfg.storage.flush_on_close = false;

    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    let report = db.storage.last_index_open_report().unwrap();
    assert_eq!(report.tables_from_snapshot, 1, "expected snapshot reload: {report:?}");
    assert_eq!(report.wal_gap_fallbacks, 0, "expected zero WAL gap fallbacks: {report:?}");
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM t_over"), 207);

    let needle = db
        .query("SELECT id FROM t_over WHERE tag = 'oversized_needle'", &[])
        .unwrap();
    assert_eq!(needle.len(), 1);
    assert_eq!(needle[0].values[0], Value::Int4(1100));
    assert_eq!(
        index_row_count(&db, "idx_t_over_tag", Value::String("oversized_needle".into())),
        1
    );
    assert_eq!(
        index_row_count(&db, "idx_t_over_tag", Value::String("pre_oversized".into())),
        1
    );
    assert_eq!(
        index_row_count(&db, "idx_t_over_tag", Value::String("post_oversized".into())),
        1
    );
}

#[test]
fn n_l02_direct_redo_oversized_after_flush_falls_back_safely() {
    let temp = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(temp.path().to_path_buf());
    cfg.storage.direct_redo_lgwr = Some(true);
    cfg.storage.durable_commit = true;
    cfg.storage.flush_on_close = false;

    {
        let db = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
        db.execute("CREATE TABLE t_over (id INT PRIMARY KEY, tag TEXT, payload TEXT)")
            .unwrap();
        db.execute("CREATE INDEX idx_t_over_tag ON t_over(tag)").unwrap();
        for i in 0..5_i32 {
            db.execute(&format!("INSERT INTO t_over VALUES ({i}, 'seed_{i}', 'small')"))
                .unwrap();
        }
        let ckpt = db.storage.persist_index_snapshots().unwrap();
        assert!(ckpt.persisted);

        let schema = db.storage.catalog().get_table_schema("t_over").unwrap();
        let big_payload = "x".repeat(100 * 1024);
        let mut prepared = Vec::with_capacity(200);
        for id in 1000..1200_i32 {
            let row_id = db.storage.next_row_id("t_over").unwrap();
            let tag = if id == 1100 {
                "oversized_needle".to_string()
            } else {
                format!("over_{id}")
            };
            prepared.push((
                row_id,
                heliosdb_nano::Tuple::new(vec![
                    Value::Int4(id),
                    Value::String(tag),
                    Value::String(big_payload.clone()),
                ]),
            ));
        }
        db.storage
            .insert_prepared_tuples_fast_batch("t_over", prepared, &schema)
            .unwrap();

        db.storage.flush().unwrap();
        db.storage.set_index_snapshots_on_close(false);
    }

    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    let report = db.storage.last_index_open_report().unwrap();
    assert!(
        report.wal_gap_fallbacks >= 1,
        "flushed oversized native WAL must fall back safely: {report:?}"
    );
    assert_eq!(report.tables_scanned, 1);
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM t_over"), 205);
    assert_eq!(
        index_row_count(&db, "idx_t_over_tag", Value::String("oversized_needle".into())),
        1
    );
}

#[test]
fn n_l02_table_constraints_ddl_selectively_rebuilds_touched_table() {
    let temp = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(temp.path().to_path_buf());
    cfg.storage.flush_on_close = false;
    cfg.storage.direct_redo_lgwr = Some(false);

    {
        let db = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
        db.execute("CREATE TABLE tc_a (id INT PRIMARY KEY, v INT)").unwrap();
        db.execute("CREATE TABLE tc_b (id INT PRIMARY KEY, v INT)").unwrap();
        db.execute("INSERT INTO tc_a VALUES (1, 10), (2, 20)").unwrap();
        db.execute("INSERT INTO tc_b VALUES (1, 10), (2, 20)").unwrap();
        let ckpt = db.storage.persist_index_snapshots().unwrap();
        assert!(ckpt.persisted);

        db.execute("ALTER TABLE tc_a ADD CONSTRAINT uq_tc_a_v UNIQUE (v)")
            .unwrap();
        db.execute("INSERT INTO tc_a VALUES (3, 30)").unwrap();
        db.execute("INSERT INTO tc_b VALUES (3, 30)").unwrap();
        db.storage.set_index_snapshots_on_close(false);
    }

    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    let report = db.storage.last_index_open_report().unwrap();
    assert_eq!(report.wal_gap_fallbacks, 0, "unexpected WAL gap fallback: {report:?}");
    assert_eq!(report.tables_from_snapshot, 1, "tc_b should load from snapshot: {report:?}");
    assert_eq!(report.tables_scanned, 1, "tc_a should selectively rebuild: {report:?}");
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM tc_a"), 3);
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM tc_b"), 3);
    assert!(
        db.execute("INSERT INTO tc_a VALUES (4, 30)").is_err(),
        "UNIQUE constraint on tc_a(v) must reject duplicate after recovery"
    );
}

const PURE_SQL_CRASH_ENV: &str = "HELIOS_N_L02_PURE_SQL_CRASH_DIR";

#[test]
fn n_l02_direct_redo_pure_sql_crash_without_flush() {
    if let Ok(child_dir) = std::env::var(PURE_SQL_CRASH_ENV) {
        let mut cfg = Config::default();
        cfg.storage.memory_only = false;
        cfg.storage.path = Some(std::path::PathBuf::from(&child_dir));
        cfg.storage.direct_redo_lgwr = Some(true);
        cfg.storage.durable_commit = true;
        cfg.storage.flush_on_close = false;

        let db = EmbeddedDatabase::with_config(cfg).unwrap();
        db.execute("CREATE TABLE t_sql (id INT PRIMARY KEY, tag TEXT)")
            .unwrap();
        db.execute("CREATE INDEX idx_t_sql_tag ON t_sql(tag)").unwrap();
        for i in 0..5_i32 {
            db.execute(&format!("INSERT INTO t_sql VALUES ({i}, 'seed_{i}')"))
                .unwrap();
        }
        let ckpt = db.storage.persist_index_snapshots().unwrap();
        assert!(ckpt.persisted);

        db.execute("INSERT INTO t_sql VALUES (10, 'post_new')").unwrap();
        db.execute("UPDATE t_sql SET tag = 'post_upd' WHERE id = 1")
            .unwrap();
        db.execute("DELETE FROM t_sql WHERE id = 2").unwrap();
        std::process::exit(0);
    }

    let temp = TempDir::new().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("n_l02_direct_redo_pure_sql_crash_without_flush")
        .env(PURE_SQL_CRASH_ENV, temp.path())
        .status()
        .unwrap();
    assert!(status.success(), "crash child failed: {status:?}");

    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(temp.path().to_path_buf());
    cfg.storage.direct_redo_lgwr = Some(true);
    cfg.storage.durable_commit = true;
    cfg.storage.flush_on_close = false;

    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    let report = db.storage.last_index_open_report().unwrap();
    assert_eq!(report.tables_from_snapshot, 1, "expected snapshot reload: {report:?}");
    assert_eq!(report.tables_scanned, 0, "expected incremental tail replay: {report:?}");
    assert_eq!(report.wal_gap_fallbacks, 0, "unexpected WAL gap fallback: {report:?}");
    assert!(
        report.wal_tail_rows_replayed >= 2,
        "expected >=2 live tail rows replayed: {report:?}"
    );
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM t_sql"), 5);
    assert_eq!(index_row_count(&db, "idx_t_sql_tag", Value::String("post_new".into())), 1);
    assert_eq!(index_row_count(&db, "idx_t_sql_tag", Value::String("post_upd".into())), 1);
    assert_eq!(index_row_count(&db, "idx_t_sql_tag", Value::String("seed_1".into())), 0);
    assert_eq!(index_row_count(&db, "idx_t_sql_tag", Value::String("seed_2".into())), 0);
}

const FAST_BATCH_CRASH_ENV: &str = "HELIOS_N_L02_FAST_BATCH_CRASH_DIR";

#[test]
fn n_l02_direct_redo_fast_batch_without_flush() {
    if let Ok(child_dir) = std::env::var(FAST_BATCH_CRASH_ENV) {
        let mut cfg = Config::default();
        cfg.storage.memory_only = false;
        cfg.storage.path = Some(std::path::PathBuf::from(&child_dir));
        cfg.storage.direct_redo_lgwr = Some(true);
        cfg.storage.durable_commit = true;
        cfg.storage.flush_on_close = false;
        cfg.storage.time_travel_enabled = true;

        let db = EmbeddedDatabase::with_config(cfg).unwrap();
        db.execute("CREATE TABLE t_vm (id INT PRIMARY KEY, tag TEXT)")
            .unwrap();
        db.execute("CREATE INDEX idx_t_vm_tag ON t_vm(tag)").unwrap();
        for i in 0..5_i32 {
            db.execute(&format!("INSERT INTO t_vm VALUES ({i}, 'seed_{i}')"))
                .unwrap();
        }
        let ckpt = db.storage.persist_index_snapshots().unwrap();
        assert!(ckpt.persisted);

        let schema = db.storage.catalog().get_table_schema("t_vm").unwrap();
        let mut prepared = Vec::with_capacity(50);
        for id in 100..150_i32 {
            let row_id = db.storage.next_row_id("t_vm").unwrap();
            prepared.push((
                row_id,
                heliosdb_nano::Tuple::new(vec![Value::Int4(id), Value::String(format!("batch_{id}"))]),
            ));
        }
        db.storage
            .insert_prepared_tuples_fast_batch("t_vm", prepared, &schema)
            .unwrap();
        db.execute("INSERT INTO t_vm VALUES (999, 'sync_marker')")
            .unwrap();
        std::process::exit(0);
    }

    let temp = TempDir::new().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("n_l02_direct_redo_fast_batch_without_flush")
        .env(FAST_BATCH_CRASH_ENV, temp.path())
        .status()
        .unwrap();
    assert!(status.success(), "crash child failed: {status:?}");

    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(temp.path().to_path_buf());
    cfg.storage.direct_redo_lgwr = Some(true);
    cfg.storage.durable_commit = true;
    cfg.storage.flush_on_close = false;
    cfg.storage.time_travel_enabled = true;

    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    let report = db.storage.last_index_open_report().unwrap();
    assert_eq!(report.tables_from_snapshot, 1, "expected snapshot reload: {report:?}");
    assert_eq!(report.tables_scanned, 0, "expected incremental tail replay: {report:?}");
    assert_eq!(report.wal_gap_fallbacks, 0, "unexpected WAL gap fallback: {report:?}");
    assert!(
        report.wal_tail_rows_replayed >= 51,
        "expected >=51 tail rows replayed: {report:?}"
    );
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM t_vm"), 56);
    assert_eq!(index_row_count(&db, "idx_t_vm_tag", Value::String("batch_125".into())), 1);
    assert_eq!(
        index_row_count(&db, "idx_t_vm_tag", Value::String("sync_marker".into())),
        1
    );
}

const VECSNAP_CRASH_ENV: &str = "HELIOS_N_L02_VECSNAP_CRASH_DIR";

#[test]
fn n_l02_direct_redo_vecsnapv_crash_without_flush() {
    if let Ok(child_dir) = std::env::var(VECSNAP_CRASH_ENV) {
        let mut cfg = Config::default();
        cfg.storage.memory_only = false;
        cfg.storage.path = Some(std::path::PathBuf::from(&child_dir));
        cfg.storage.direct_redo_lgwr = Some(true);
        cfg.storage.durable_commit = true;
        cfg.storage.flush_on_close = false;

        let db = EmbeddedDatabase::with_config(cfg).unwrap();
        db.execute("CREATE TABLE t_vec (id INT PRIMARY KEY, tag TEXT, emb VECTOR(4))")
            .unwrap();
        db.execute("CREATE INDEX idx_t_vec_tag ON t_vec(tag)").unwrap();
        db.execute("CREATE INDEX idx_t_vec_emb ON t_vec USING hnsw (emb)")
            .unwrap();
        for i in 0..30_i16 {
            let v = f32::from(i) * 0.5;
            db.execute(&format!(
                "INSERT INTO t_vec VALUES ({i}, 'tag_{}', '[{v}, {}, {}, 1.0]')",
                i % 5,
                v + 1.0,
                v * 0.5
            ))
            .unwrap();
        }
        let ckpt = db.storage.persist_index_snapshots().unwrap();
        assert!(ckpt.persisted);
        assert_eq!(ckpt.vector_graphs, 1);

        db.execute("INSERT INTO t_vec VALUES (1000, 'post_new', '[90.0, 91.0, 45.0, 1.0]')")
            .unwrap();
        db.execute("UPDATE t_vec SET tag = 'post_upd', emb = '[120.0, 121.0, 60.0, 1.0]' WHERE id = 5")
            .unwrap();
        db.execute("DELETE FROM t_vec WHERE id = 6").unwrap();
        std::process::exit(0);
    }

    let temp = TempDir::new().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("n_l02_direct_redo_vecsnapv_crash_without_flush")
        .env(VECSNAP_CRASH_ENV, temp.path())
        .status()
        .unwrap();
    assert!(status.success(), "crash child failed: {status:?}");

    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(temp.path().to_path_buf());
    cfg.storage.direct_redo_lgwr = Some(true);
    cfg.storage.durable_commit = true;
    cfg.storage.flush_on_close = false;

    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    let report = db.storage.last_index_open_report().unwrap();
    assert_eq!(report.tables_from_snapshot, 1, "expected ART snapshot reload: {report:?}");
    assert_eq!(report.tables_scanned, 0, "expected zero ART full scans: {report:?}");
    assert_eq!(report.vector_reloaded, 1, "expected HNSW sidecar reload: {report:?}");
    assert_eq!(report.vector_rebuilt, 0, "expected zero HNSW rebuilds: {report:?}");
    assert_eq!(report.wal_gap_fallbacks, 0, "unexpected WAL gap fallback: {report:?}");
    assert!(
        report.wal_tail_rows_replayed >= 2,
        "expected >=2 live tail rows replayed: {report:?}"
    );
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM t_vec"), 30);

    let knn_new = db
        .query("SELECT id FROM t_vec ORDER BY emb <-> '[90.0, 91.0, 45.0, 1.0]' LIMIT 1", &[])
        .unwrap();
    assert_eq!(knn_new[0].values[0], Value::Int4(1000));

    let knn_upd = db
        .query("SELECT id FROM t_vec ORDER BY emb <-> '[120.0, 121.0, 60.0, 1.0]' LIMIT 1", &[])
        .unwrap();
    assert_eq!(knn_upd[0].values[0], Value::Int4(5));

    let near_deleted = db
        .query("SELECT id FROM t_vec ORDER BY emb <-> '[3.0, 4.0, 1.5, 1.0]' LIMIT 5", &[])
        .unwrap();
    assert!(
        !near_deleted.iter().any(|r| r.values[0] == Value::Int4(6)),
        "deleted id=6 must not appear in HNSW search results"
    );
}

const SST_BULK_CRASH_ENV: &str = "HELIOS_N_L02_SST_BULK_CRASH_DIR";

#[test]
fn n_l02_direct_redo_sst_bulk_copy_crash_recovery() {
    if let Ok(child_dir) = std::env::var(SST_BULK_CRASH_ENV) {
        let mut cfg = Config::default();
        cfg.storage.memory_only = false;
        cfg.storage.path = Some(std::path::PathBuf::from(&child_dir));
        cfg.storage.direct_redo_lgwr = Some(true);
        cfg.storage.durable_commit = true;
        cfg.storage.flush_on_close = false;

        let db = EmbeddedDatabase::with_config(cfg).unwrap();
        db.execute("CREATE TABLE t_sst (id INT PRIMARY KEY, tag TEXT)")
            .unwrap();
        db.execute("CREATE INDEX idx_t_sst_tag ON t_sst(tag)").unwrap();
        db.execute("CREATE TABLE t_clean (id INT PRIMARY KEY, tag TEXT)")
            .unwrap();
        for i in 0..5_i32 {
            db.execute(&format!("INSERT INTO t_sst VALUES ({i}, 'seed_{i}')"))
                .unwrap();
            db.execute(&format!("INSERT INTO t_clean VALUES ({i}, 'clean_{i}')"))
                .unwrap();
        }
        let ckpt = db.storage.persist_index_snapshots().unwrap();
        assert!(ckpt.persisted);

        let schema = db.storage.catalog().get_table_schema("t_sst").unwrap();
        let mut prepared = Vec::with_capacity(16_384);
        for id in 1000..17_384_i32 {
            let row_id = db.storage.next_row_id_volatile("t_sst");
            prepared.push((
                row_id,
                heliosdb_nano::Tuple::new(vec![Value::Int4(id), Value::String(format!("sst_{id}"))]),
            ));
        }
        db.storage
            .insert_prepared_tuples_fast_batch("t_sst", prepared, &schema)
            .unwrap();
        std::process::exit(0);
    }

    let temp = TempDir::new().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("n_l02_direct_redo_sst_bulk_copy_crash_recovery")
        .env(SST_BULK_CRASH_ENV, temp.path())
        .status()
        .unwrap();
    assert!(status.success(), "crash child failed: {status:?}");

    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(temp.path().to_path_buf());
    cfg.storage.direct_redo_lgwr = Some(true);
    cfg.storage.durable_commit = true;
    cfg.storage.flush_on_close = false;

    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    let report = db.storage.last_index_open_report().unwrap();
    assert_eq!(report.wal_gap_fallbacks, 0, "unexpected WAL gap fallback: {report:?}");
    assert_eq!(report.tables_from_snapshot, 1, "t_clean must stay on snapshot: {report:?}");
    assert_eq!(report.tables_scanned, 1, "t_sst must selectively rebuild: {report:?}");
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM t_sst"), 16_389);
    let hit = db.query("SELECT id FROM t_sst WHERE id = 1000", &[]).unwrap();
    assert_eq!(hit.len(), 1);
    assert_eq!(hit[0].values[0], Value::Int4(1000));
    assert_eq!(index_row_count(&db, "idx_t_sst_tag", Value::String("sst_1000".into())), 1);
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM t_clean"), 5);
}

const ALTER_UNIQUE_CRASH_ENV: &str = "HELIOS_N_L02_ALTER_UNIQUE_CRASH_DIR";

#[test]
fn n_l02_direct_redo_alter_table_add_unique_crash_recovery() {
    if let Ok(child_dir) = std::env::var(ALTER_UNIQUE_CRASH_ENV) {
        let mut cfg = Config::default();
        cfg.storage.memory_only = false;
        cfg.storage.path = Some(std::path::PathBuf::from(&child_dir));
        cfg.storage.direct_redo_lgwr = Some(true);
        cfg.storage.durable_commit = true;
        cfg.storage.flush_on_close = false;

        let db = EmbeddedDatabase::with_config(cfg).unwrap();
        db.execute("CREATE TABLE tc_a (id INT PRIMARY KEY, v INT)").unwrap();
        db.execute("CREATE TABLE tc_b (id INT PRIMARY KEY, v INT)").unwrap();
        db.execute("INSERT INTO tc_a VALUES (1, 10), (2, 20)").unwrap();
        db.execute("INSERT INTO tc_b VALUES (1, 10), (2, 20)").unwrap();
        let ckpt = db.storage.persist_index_snapshots().unwrap();
        assert!(ckpt.persisted);

        db.execute("ALTER TABLE tc_a ADD CONSTRAINT uq_tc_a_v UNIQUE (v)")
            .unwrap();
        db.execute("INSERT INTO tc_a VALUES (3, 30)").unwrap();
        db.execute("INSERT INTO tc_b VALUES (3, 30)").unwrap();
        std::process::exit(0);
    }

    let temp = TempDir::new().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("n_l02_direct_redo_alter_table_add_unique_crash_recovery")
        .env(ALTER_UNIQUE_CRASH_ENV, temp.path())
        .status()
        .unwrap();
    assert!(status.success(), "crash child failed: {status:?}");

    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(temp.path().to_path_buf());
    cfg.storage.direct_redo_lgwr = Some(true);
    cfg.storage.durable_commit = true;
    cfg.storage.flush_on_close = false;

    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    let report = db.storage.last_index_open_report().unwrap();
    assert_eq!(report.wal_gap_fallbacks, 0, "unexpected WAL gap fallback: {report:?}");
    assert_eq!(report.tables_from_snapshot, 1, "tc_b should load from snapshot: {report:?}");
    assert_eq!(report.tables_scanned, 1, "tc_a should selectively rebuild: {report:?}");
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM tc_a"), 3);
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM tc_b"), 3);
    assert!(
        db.execute("INSERT INTO tc_a VALUES (4, 30)").is_err(),
        "UNIQUE constraint on tc_a(v) must reject duplicate after recovery"
    );
}
