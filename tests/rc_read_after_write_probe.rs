//! Regression tests for `O(1)` statement-fresh `READ COMMITTED` Read-after-Write index probing.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use std::time::Instant;

use heliosdb_nano::config::Config;
use heliosdb_nano::session::SessionId;
use heliosdb_nano::{EmbeddedDatabase, Value};

fn seed_table(db: &EmbeddedDatabase, rows: i64) {
    db.execute("CREATE TABLE raw_t (aid INT PRIMARY KEY, k INT, abalance INT)")
        .unwrap();
    db.execute("CREATE INDEX idx_raw_k ON raw_t (k)").unwrap();
    db.execute(&format!(
        "INSERT INTO raw_t SELECT g, g * 10, g FROM generate_series(1, {rows}) g"
    ))
    .unwrap();
}

fn value_as_i64(value: &Value, context: &str) -> i64 {
    match value {
        Value::Int4(v) => i64::from(*v),
        Value::Int8(v) => *v,
        other => panic!("expected integer for `{context}`, got {other:?}"),
    }
}

fn read_single_int(db: &EmbeddedDatabase, s: SessionId, sql: &str) -> i64 {
    let (rows, _) = db.query_with_columns_for_session(s, sql).unwrap();
    assert_eq!(rows.len(), 1, "expected 1 row for `{sql}`, got {}", rows.len());
    value_as_i64(&rows[0].values[0], sql)
}

#[test]
fn rc_read_after_write_point_in_and_range_use_index_probe() {
    for time_travel in [true, false] {
        let mut cfg = Config::in_memory();
        cfg.storage.time_travel_enabled = time_travel;
        let db = EmbeddedDatabase::with_config(cfg).unwrap();
        let row_count = 25_000;
        seed_table(&db, row_count);

        let s = db.create_wire_session("u").unwrap();
        let start = Instant::now();
        for i in 1..=200 {
            let aid = ((i * 73) % row_count) + 1;
            let next_val = aid + 1_000_000 + i;
            db.execute_for_session(s, "BEGIN").unwrap();
            db.execute_for_session(s, &format!("UPDATE raw_t SET abalance = {next_val} WHERE aid = {aid}"))
                .unwrap();

            // Point lookup on PK
            let got_pt = read_single_int(&db, s, &format!("SELECT abalance FROM raw_t WHERE aid = {aid}"));
            assert_eq!(got_pt, next_val);

            // IN-list lookup on secondary index
            let k_val = aid * 10;
            let got_in = read_single_int(
                &db,
                s,
                &format!(
                    "SELECT abalance FROM raw_t WHERE k IN ({k_val}, {})",
                    k_val + 999_999_999
                ),
            );
            assert_eq!(got_in, next_val);

            // Range lookup on PK
            let got_rng = read_single_int(
                &db,
                s,
                &format!("SELECT abalance FROM raw_t WHERE aid BETWEEN {aid} AND {aid}"),
            );
            assert_eq!(got_rng, next_val);
            db.execute_for_session(s, "COMMIT").unwrap();
        }
        let elapsed = start.elapsed();
        assert!(
            elapsed.as_secs_f64() < 4.0,
            "200 RC Read-after-Write rounds (time_travel={time_travel}) took {:?}; expected <4s (O(1) probe)",
            elapsed
        );
        db.destroy_session(s).unwrap();
    }
}

#[test]
fn rc_read_after_write_insert_delete_and_indexed_key_update_preserve_exactness() {
    let mut cfg = Config::in_memory();
    cfg.storage.time_travel_enabled = true;
    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    seed_table(&db, 500);

    let s = db.create_wire_session("u").unwrap();

    // Uncommitted INSERT visible to self, invisible on ROLLBACK
    db.execute_for_session(s, "BEGIN").unwrap();
    db.execute_for_session(s, "INSERT INTO raw_t VALUES (9999, 99990, 4242)")
        .unwrap();
    assert_eq!(
        read_single_int(&db, s, "SELECT abalance FROM raw_t WHERE aid = 9999"),
        4242
    );
    db.execute_for_session(s, "ROLLBACK").unwrap();
    let (after_rb, _) = db
        .query_with_columns_for_session(s, "SELECT abalance FROM raw_t WHERE aid = 9999")
        .unwrap();
    assert!(after_rb.is_empty());

    // Uncommitted indexed-key UPDATE and DELETE trigger safe index-removal fallback
    db.execute_for_session(s, "BEGIN").unwrap();
    db.execute_for_session(s, "UPDATE raw_t SET k = 888888 WHERE aid = 10")
        .unwrap();
    assert_eq!(read_single_int(&db, s, "SELECT aid FROM raw_t WHERE k = 888888"), 10);
    let (old_k_rows, _) = db
        .query_with_columns_for_session(s, "SELECT aid FROM raw_t WHERE k = 100")
        .unwrap();
    assert!(old_k_rows.is_empty());

    db.execute_for_session(s, "DELETE FROM raw_t WHERE aid = 20").unwrap();
    let (deleted_rows, _) = db
        .query_with_columns_for_session(s, "SELECT abalance FROM raw_t WHERE aid = 20")
        .unwrap();
    assert!(deleted_rows.is_empty());
    db.execute_for_session(s, "ROLLBACK").unwrap();

    // Rolled-back key update and delete must leave original values intact
    assert_eq!(read_single_int(&db, s, "SELECT aid FROM raw_t WHERE k = 100"), 10);
    assert_eq!(read_single_int(&db, s, "SELECT abalance FROM raw_t WHERE aid = 20"), 20);

    db.destroy_session(s).unwrap();
}

#[test]
fn non_session_global_slot_txn_keeps_snapshot_isolation() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    seed_table(&db, 100);

    // Embedded global-slot transaction (`session_id() == None`) pins its snapshot at BEGIN.
    db.begin().unwrap();
    assert_eq!(
        value_as_i64(
            &db.query("SELECT abalance FROM raw_t WHERE aid = 5", &[]).unwrap()[0].values[0],
            "global-slot initial read"
        ),
        5
    );

    // Another session commits a change after the global-slot BEGIN.
    let s = db.create_wire_session("writer").unwrap();
    db.execute_for_session(s, "UPDATE raw_t SET abalance = 7777 WHERE aid = 5")
        .unwrap();
    db.destroy_session(s).unwrap();

    // Global-slot txn still sees its snapshot value `5`, not `7777`.
    assert_eq!(
        value_as_i64(
            &db.query("SELECT abalance FROM raw_t WHERE aid = 5", &[]).unwrap()[0].values[0],
            "global-slot snapshot read"
        ),
        5
    );
    db.rollback().unwrap();
}
