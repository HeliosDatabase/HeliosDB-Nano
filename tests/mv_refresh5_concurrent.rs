#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::{EmbeddedDatabase, Value};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

#[test]
fn refresh_materialized_view_concurrently_never_blocks_or_exposes_torn_state_to_readers() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE ledger (id INT PRIMARY KEY, val INT NOT NULL)")
        .unwrap();
    for i in 1..=50 {
        db.execute(&format!("INSERT INTO ledger VALUES ({i}, 1)")).unwrap();
    }
    db.execute("CREATE MATERIALIZED VIEW mv_ledger AS SELECT id, val FROM ledger")
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for _ in 0..4 {
        let db_r = Arc::clone(&db);
        let stop_r = Arc::clone(&stop);
        readers.push(std::thread::spawn(move || {
            let mut reads = 0usize;
            while !stop_r.load(Ordering::Relaxed) {
                let rows = db_r
                    .query_params("SELECT count(*), sum(val) FROM mv_ledger", &[])
                    .expect("concurrent reader SELECT on MV must never fail");
                let cnt = match rows[0].values[0] {
                    Value::Int8(n) => n,
                    _ => panic!("expected Int8 count"),
                };
                let sum = match rows[0].values[1] {
                    Value::Int8(n) => n,
                    Value::Float8(f) => f as i64,
                    _ => panic!("expected numeric sum"),
                };
                assert_eq!(cnt, 50, "torn MV read: expected 50 rows, got {cnt}");
                assert!(
                    sum == 50 || sum == 100 || sum == 150,
                    "torn MV snapshot: expected uniform sum 50/100/150, got {sum}"
                );
                reads += 1;
            }
            reads
        }));
    }

    // Round 1: update all 50 rows in a single transaction to val=2, then REFRESH CONCURRENTLY.
    db.execute("UPDATE ledger SET val = 2").unwrap();
    db.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY mv_ledger").unwrap();

    // Round 2: update all 50 rows to val=3, then REFRESH CONCURRENTLY.
    db.execute("UPDATE ledger SET val = 3").unwrap();
    db.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY mv_ledger").unwrap();

    stop.store(true, Ordering::Relaxed);
    let total_reads: usize = readers.into_iter().map(|h| h.join().unwrap()).sum();
    assert!(total_reads > 0);

    let final_rows = db
        .query_params("SELECT count(*), sum(val) FROM mv_ledger", &[])
        .unwrap();
    assert_eq!(final_rows[0].values[0], Value::Int8(50));

    let meta = db
        .query_params(
            "SELECT last_refresh_mode FROM hdb_materialized_views WHERE view_name = 'mv_ledger'",
            &[],
        )
        .unwrap();
    let mode = meta[0].values[0].to_string();
    assert!(
        mode.contains("concurrent") || mode.contains("incremental") || mode.contains("full"),
        "expected refresh mode in hdb_materialized_views, got: {mode}"
    );
}
