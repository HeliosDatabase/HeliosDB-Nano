//! Wave P1 (Gap C): UPDATE ONLY, DELETE FROM ONLY, ONLY (t), ONLY t *.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use heliosdb_nano::{EmbeddedDatabase, Value};

fn ints(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|r| match r.values[0] {
            Value::Int2(i) => i64::from(i),
            Value::Int4(i) => i64::from(i),
            Value::Int8(i) => i,
            ref other => panic!("expected int, got {other:?}"),
        })
        .collect()
}

#[test]
fn update_and_delete_only_on_standard_partitioned_table_affect_zero_rows() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE m (id INT NOT NULL, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("INSERT INTO m VALUES (1, 10), (2, 20)").unwrap();

    assert_eq!(db.execute("UPDATE ONLY m SET v = 99").unwrap(), 0);
    assert_eq!(db.execute("UPDATE ONLY (m) SET v = 99").unwrap(), 0);
    assert_eq!(db.execute("DELETE FROM ONLY m").unwrap(), 0);
    assert_eq!(db.execute("DELETE FROM ONLY (m)").unwrap(), 0);
    assert_eq!(ints(&db, "SELECT v FROM m ORDER BY id"), vec![10, 20]);
    assert_eq!(ints(&db, "SELECT count(*) FROM ONLY (m)"), vec![0]);
    assert_eq!(ints(&db, "SELECT count(*) FROM ONLY m *"), vec![0]);
}

#[test]
fn update_and_delete_only_on_converted_table_touch_only_own_rows() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE old (id INT NOT NULL, v INT)").unwrap();
    db.execute("INSERT INTO old VALUES (1, 10), (11, 20)").unwrap();
    db.execute("ALTER TABLE old PARTITION BY RANGE (id)").unwrap();
    db.execute("CREATE TABLE old_1 PARTITION OF old FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("INSERT INTO old VALUES (2, 30)").unwrap();

    // Update only unrouted parent rows (1 and 11); partition row (2, 30) stays untouched.
    assert_eq!(db.execute("UPDATE ONLY old SET v = v + 1").unwrap(), 2);
    assert_eq!(ints(&db, "SELECT v FROM old_1"), vec![30]);
    assert_eq!(ints(&db, "SELECT v FROM ONLY old ORDER BY id"), vec![11, 21]);

    assert_eq!(db.execute("DELETE FROM ONLY old WHERE id = 11").unwrap(), 1);
    assert_eq!(ints(&db, "SELECT id FROM ONLY old ORDER BY id"), vec![1]);
    assert_eq!(ints(&db, "SELECT id FROM old_1 ORDER BY id"), vec![2]);
}
