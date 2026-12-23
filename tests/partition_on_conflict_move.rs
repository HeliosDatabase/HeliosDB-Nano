//! Wave P2 (Gap D): ON CONFLICT DO UPDATE moving a row across partitions.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use heliosdb_nano::{EmbeddedDatabase, Value};

fn rows_i4(db: &EmbeddedDatabase, sql: &str) -> Vec<(i64, i64)> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|r| {
            let a = match r.values[0] {
                Value::Int2(i) => i64::from(i),
                Value::Int4(i) => i64::from(i),
                Value::Int8(i) => i,
                ref other => panic!("expected int, got {other:?}"),
            };
            let b = match r.values[1] {
                Value::Int2(i) => i64::from(i),
                Value::Int4(i) => i64::from(i),
                Value::Int8(i) => i,
                ref other => panic!("expected int, got {other:?}"),
            };
            (a, b)
        })
        .collect()
}

#[test]
fn on_conflict_do_update_moves_row_across_partitions() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT NOT NULL, k INT NOT NULL, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)")
        .unwrap();
    db.execute("CREATE TABLE t_1 PARTITION OF t FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE t_2 PARTITION OF t FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 5)").unwrap();

    // Conflict on (1, 5) in t_1, DO UPDATE changes k from 5 -> 15 (moves row to t_2).
    let n = db
        .execute("INSERT INTO t VALUES (1, 5) ON CONFLICT (id, k) DO UPDATE SET k = 15")
        .unwrap();
    assert_eq!(n, 1);
    assert!(rows_i4(&db, "SELECT id, k FROM t_1").is_empty());
    assert_eq!(rows_i4(&db, "SELECT id, k FROM t_2"), vec![(1, 15)]);
    assert_eq!(rows_i4(&db, "SELECT id, k FROM t ORDER BY id"), vec![(1, 15)]);
}

#[test]
fn on_conflict_do_update_move_respects_where_and_destination_constraints() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT NOT NULL, k INT NOT NULL, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)")
        .unwrap();
    db.execute("CREATE TABLE t_1 PARTITION OF t FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE t_2 PARTITION OF t FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 5), (1, 15)").unwrap();

    // DO UPDATE WHERE false skips the move cleanly.
    db.execute("INSERT INTO t VALUES (1, 5) ON CONFLICT (id, k) DO UPDATE SET k = 15 WHERE false")
        .unwrap();
    assert_eq!(rows_i4(&db, "SELECT id, k FROM t_1"), vec![(1, 5)]);

    // Moving to an out-of-range key fails with partition constraint violation (23514) and rolls back.
    let err = db
        .execute("INSERT INTO t VALUES (1, 5) ON CONFLICT (id, k) DO UPDATE SET k = 99")
        .unwrap_err()
        .to_string();
    assert!(err.contains("partition") || err.contains("no partition"), "{err}");
    assert_eq!(rows_i4(&db, "SELECT id, k FROM t_1"), vec![(1, 5)]);

    // Moving onto an existing row (1, 15) in t_2 fails with unique violation (no second ON CONFLICT) and rolls back!
    assert!(db
        .execute("INSERT INTO t VALUES (1, 5) ON CONFLICT (id, k) DO UPDATE SET k = 15")
        .is_err());
    assert_eq!(rows_i4(&db, "SELECT id, k FROM t_1"), vec![(1, 5)]);
    assert_eq!(rows_i4(&db, "SELECT id, k FROM t_2"), vec![(1, 15)]);

    // Direct write to child partition still refuses moving out of partition bound!
    assert!(db
        .execute("INSERT INTO t_1 VALUES (1, 5) ON CONFLICT (id, k) DO UPDATE SET k = 16")
        .is_err());
    assert_eq!(rows_i4(&db, "SELECT id, k FROM t_1"), vec![(1, 5)]);
}

#[test]
fn on_conflict_do_update_move_with_params_and_returning() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT NOT NULL, k INT NOT NULL, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)")
        .unwrap();
    db.execute("CREATE TABLE t_1 PARTITION OF t FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE t_2 PARTITION OF t FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (2, 3)").unwrap();

    let returned = db
        .query_params(
            "INSERT INTO t VALUES ($1, $2) ON CONFLICT (id, k) DO UPDATE SET k = $3 RETURNING id, k",
            &[Value::Int4(2), Value::Int4(3), Value::Int4(12)],
        )
        .unwrap();
    assert_eq!(returned.len(), 1);
    assert_eq!(returned[0].values[0], Value::Int4(2));
    assert_eq!(returned[0].values[1], Value::Int4(12));
    assert!(rows_i4(&db, "SELECT id, k FROM t_1").is_empty());
    assert_eq!(rows_i4(&db, "SELECT id, k FROM t_2"), vec![(2, 12)]);
}
