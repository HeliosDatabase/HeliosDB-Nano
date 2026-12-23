//! Wave P1 (Gap H): Atomic multi-partition DDL (autocommit and explicit txns).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use heliosdb_nano::{EmbeddedDatabase, Value};

fn indexes(db: &EmbeddedDatabase, table: &str) -> Vec<String> {
    let mut names: Vec<String> = db
        .storage
        .catalog()
        .list_index_definitions()
        .unwrap()
        .into_iter()
        .filter(|(_, d)| d.table_name == table)
        .map(|(n, _)| n)
        .collect();
    names.sort();
    names
}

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
fn unique_index_failure_on_later_partition_rolls_back_earlier_partitions() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT NOT NULL, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE t_1 PARTITION OF t FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE t_2 PARTITION OF t FOR VALUES FROM (10) TO (20)")
        .unwrap();
    // t_1 is valid for UNIQUE (id, v); t_2 has a duplicate (11, 5)
    db.execute("INSERT INTO t VALUES (1, 5), (2, 6), (11, 5), (11, 5)")
        .unwrap();

    assert!(db.execute("CREATE UNIQUE INDEX t_id_v_u ON t (id, v)").is_err());

    for tbl in ["t", "t_1", "t_2"] {
        assert!(
            indexes(&db, tbl).is_empty(),
            "expected rollback with zero indexes on {tbl}, got {:?}",
            indexes(&db, tbl)
        );
    }
}

#[test]
fn attach_partition_failure_rolls_back_inherited_indexes() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT NOT NULL, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE t_1 PARTITION OF t FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE UNIQUE INDEX t_id_v_u ON t (id, v)").unwrap();

    db.execute("CREATE TABLE loose (id INT NOT NULL, v INT)").unwrap();
    db.execute("INSERT INTO loose VALUES (11, 7), (11, 7)").unwrap();
    assert!(db
        .execute("ALTER TABLE t ATTACH PARTITION loose FOR VALUES FROM (10) TO (20)")
        .is_err());

    assert!(
        indexes(&db, "loose").is_empty(),
        "failed ATTACH leaked inherited index onto loose: {:?}",
        indexes(&db, "loose")
    );
}

#[test]
fn alter_table_constraint_failure_rolls_back_all_partitions() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT NOT NULL, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE t_1 PARTITION OF t FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE t_2 PARTITION OF t FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 10), (11, -5)").unwrap();

    assert!(db
        .execute("ALTER TABLE t ADD CONSTRAINT t_v_pos CHECK (v > 0)")
        .is_err());

    // Inserting negative v into t_1 must still succeed because t_1's CHECK rolled back too.
    db.execute("INSERT INTO t_1 VALUES (2, -1)").unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM t_1"), vec![2]);
}

#[test]
fn explicit_transaction_sees_uncommitted_partitioned_parent() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let sess = db
        .create_session("part_txn", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.execute_for_session(sess, "BEGIN").unwrap();
    db.execute_for_session(
        sess,
        "CREATE TABLE txp (id INT NOT NULL, v INT) PARTITION BY RANGE (id)",
    )
    .unwrap();
    db.execute_for_session(
        sess,
        "CREATE TABLE txp_1 PARTITION OF txp FOR VALUES FROM (0) TO (10)",
    )
    .unwrap();
    db.execute_for_session(sess, "COMMIT").unwrap();

    db.execute("INSERT INTO txp VALUES (3, 42)").unwrap();
    assert_eq!(ints(&db, "SELECT v FROM txp_1"), vec![42]);
}
