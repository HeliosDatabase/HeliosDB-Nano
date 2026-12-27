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
