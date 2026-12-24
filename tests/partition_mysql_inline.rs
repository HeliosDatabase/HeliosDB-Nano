//! Wave P4 (Gap B): MySQL-style inline partition syntax (`VALUES LESS THAN`,
//! `RANGE COLUMNS`, `VALUES IN`, `HASH/KEY PARTITIONS N`, `SUBPARTITION BY HASH ... SUBPARTITIONS M`,
//! duplicate name error 42P07, and `ALTER TABLE ... PARTITION BY ... (PARTITION ...)` redistribute).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::{EmbeddedDatabase, Value};

fn int(v: &Value) -> i64 {
    match v {
        Value::Int2(i) => i64::from(*i),
        Value::Int4(i) => i64::from(*i),
        Value::Int8(i) => *i,
        other => panic!("not an integer: {other:?}"),
    }
}

fn ints(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| int(&r.values[0]))
        .collect()
}

#[test]
fn mysql_inline_range_columns_list_hash_key_and_subpartitions() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // RANGE with LESS THAN and MAXVALUE
    db.execute(
        "CREATE TABLE mr (id INT NOT NULL, v TEXT) \
         PARTITION BY RANGE (id) \
         (PARTITION p0 VALUES LESS THAN (10), \
          PARTITION p1 VALUES LESS THAN (20), \
          PARTITION pmax VALUES LESS THAN MAXVALUE)",
    )
    .unwrap();
    db.execute("INSERT INTO mr VALUES (-5, 'neg'), (5, 'a'), (15, 'b'), (99, 'c')")
        .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM p0 ORDER BY id"), vec![-5, 5]);
    assert_eq!(ints(&db, "SELECT id FROM p1 ORDER BY id"), vec![15]);
    assert_eq!(ints(&db, "SELECT id FROM pmax ORDER BY id"), vec![99]);

    // RANGE COLUMNS (a, b)
    db.execute(
        "CREATE TABLE mrc (a INT NOT NULL, b INT NOT NULL) \
         PARTITION BY RANGE COLUMNS (a, b) \
         (PARTITION rc0 VALUES LESS THAN (10, 0), \
          PARTITION rc1 VALUES LESS THAN (MAXVALUE, MAXVALUE))",
    )
    .unwrap();
    db.execute("INSERT INTO mrc VALUES (5, 99), (10, 5)").unwrap();
    assert_eq!(ints(&db, "SELECT a FROM rc0"), vec![5]);
    assert_eq!(ints(&db, "SELECT a FROM rc1"), vec![10]);

    // LIST VALUES IN
    db.execute(
        "CREATE TABLE ml (id INT NOT NULL, region TEXT NOT NULL) \
         PARTITION BY LIST (region) \
         (PARTITION p_us VALUES IN ('us', 'ca'), \
          PARTITION p_eu VALUES IN ('de', 'fr'))",
    )
    .unwrap();
    db.execute("INSERT INTO ml VALUES (1, 'us'), (2, 'ca'), (3, 'de'), (4, 'fr')")
        .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM p_us ORDER BY id"), vec![1, 2]);
    assert_eq!(ints(&db, "SELECT id FROM p_eu ORDER BY id"), vec![3, 4]);

    // HASH PARTITIONS 4 and KEY PARTITIONS 3
    db.execute("CREATE TABLE mh (id INT NOT NULL) PARTITION BY HASH (id) PARTITIONS 4")
        .unwrap();
    db.execute("INSERT INTO mh VALUES (1), (2), (3), (4), (5), (6), (7), (8)")
        .unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM mh"), vec![8]);
    assert_eq!(
        ints(
            &db,
            "SELECT count(*) FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhparent WHERE c.relname = 'mh'"
        ),
        vec![4]
    );

    db.execute("CREATE TABLE mk (id INT NOT NULL) PARTITION BY KEY (id) PARTITIONS 3")
        .unwrap();
    db.execute("INSERT INTO mk VALUES (10), (20), (30)").unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM mk"), vec![3]);
    assert_eq!(
        ints(
            &db,
            "SELECT count(*) FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhparent WHERE c.relname = 'mk'"
        ),
        vec![3]
    );

    // RANGE with SUBPARTITION BY HASH ... SUBPARTITIONS 2
    db.execute(
        "CREATE TABLE ms (id INT NOT NULL, sub_id INT NOT NULL) \
         PARTITION BY RANGE (id) \
         SUBPARTITION BY HASH (sub_id) SUBPARTITIONS 2 \
         (PARTITION sp_lo VALUES LESS THAN (10), \
          PARTITION sp_hi VALUES LESS THAN MAXVALUE)",
    )
    .unwrap();
    db.execute("INSERT INTO ms VALUES (1, 10), (2, 11), (20, 12), (21, 13)")
        .unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM sp_lo"), vec![2]);
    assert_eq!(ints(&db, "SELECT count(*) FROM sp_hi"), vec![2]);
    assert_eq!(ints(&db, "SELECT count(*) FROM sp_lo_sp0") [0] + ints(&db, "SELECT count(*) FROM sp_lo_sp1")[0], 2);
}

#[test]
fn mysql_inline_duplicate_name_refused_and_alter_redistributes() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let err = db
        .execute(
            "CREATE TABLE dup (id INT NOT NULL) PARTITION BY RANGE (id) \
             (PARTITION p_dup VALUES LESS THAN (10), PARTITION p_dup VALUES LESS THAN (20))",
        )
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("already exists"),
        "expected 42P07 duplicate partition name, got: {err}"
    );

    // ALTER TABLE t PARTITION BY ... (PARTITION ...) atomically creates partitions and redistributes rows.
    db.execute("CREATE TABLE existing (id INT NOT NULL, v TEXT)")
        .unwrap();
    db.execute("INSERT INTO existing VALUES (2, 'a'), (12, 'b'), (25, 'c')")
        .unwrap();
    db.execute(
        "ALTER TABLE existing PARTITION BY RANGE (id) \
         (PARTITION ex_0 VALUES LESS THAN (10), \
          PARTITION ex_1 VALUES LESS THAN (20), \
          PARTITION ex_max VALUES LESS THAN MAXVALUE)",
    )
    .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM ex_0"), vec![2]);
    assert_eq!(ints(&db, "SELECT id FROM ex_1"), vec![12]);
    assert_eq!(ints(&db, "SELECT id FROM ex_max"), vec![25]);
    assert_eq!(ints(&db, "SELECT id FROM existing ORDER BY id"), vec![2, 12, 25]);
}
