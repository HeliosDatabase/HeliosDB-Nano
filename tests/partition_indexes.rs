//! Indexes declared on a partitioned table: every partition gets the index,
//! partitions created or attached later get it too, a unique index must
//! include the partition key and is enforced in each partition, and dropping
//! the index drops the partitions' copies.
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

/// The names of the indexes `pg_indexes` lists for `table`, sorted.
fn indexes(db: &EmbeddedDatabase, table: &str) -> Vec<String> {
    let mut names: Vec<String> = db
        .query(
            &format!("SELECT indexname FROM pg_indexes WHERE tablename = '{table}'"),
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| match &r.values[0] {
            Value::String(s) => s.clone(),
            other => panic!("not a name: {other:?}"),
        })
        .collect();
    names.sort();
    names
}

fn range_table(db: &EmbeddedDatabase) {
    db.execute("CREATE TABLE m (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE m_2 PARTITION OF m FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO m VALUES (1, 'a'), (2, 'b'), (11, 'b'), (12, 'c')")
        .unwrap();
}

#[test]
fn an_index_on_the_partitioned_table_is_on_every_partition_and_on_later_ones() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    range_table(&db);
    db.execute("CREATE INDEX m_v ON m (v)").unwrap();
    assert_eq!(indexes(&db, "m"), vec!["m_v".to_string()]);
    assert_eq!(indexes(&db, "m_1"), vec!["m_1_m_v".to_string()]);
    assert_eq!(indexes(&db, "m_2"), vec!["m_2_m_v".to_string()]);
    // reads through the table and straight from a partition answer as before
    assert_eq!(ints(&db, "SELECT id FROM m WHERE v = 'b' ORDER BY id"), vec![2, 11]);
    assert_eq!(ints(&db, "SELECT id FROM m_2 WHERE v = 'b'"), vec![11]);
    // IF NOT EXISTS on an index that is there changes nothing; without it, an error
    db.execute("CREATE INDEX IF NOT EXISTS m_v ON m (v)").unwrap();
    assert!(db.execute("CREATE INDEX m_v ON m (v)").is_err());
    assert_eq!(indexes(&db, "m_1"), vec!["m_1_m_v".to_string()]);

    // a partition created later has the index
    db.execute("CREATE TABLE m_3 PARTITION OF m FOR VALUES FROM (20) TO (30)")
        .unwrap();
    assert_eq!(indexes(&db, "m_3"), vec!["m_3_m_v".to_string()]);
    db.execute("INSERT INTO m VALUES (21, 'b')").unwrap();
    assert_eq!(
        ints(&db, "SELECT id FROM m WHERE v = 'b' ORDER BY id"),
        vec![2, 11, 21]
    );

    // an attached table gets it too, and keeps it when it is detached
    db.execute("CREATE TABLE loose (id INT NOT NULL, v TEXT)").unwrap();
    db.execute("INSERT INTO loose VALUES (31, 'b')").unwrap();
    db.execute("ALTER TABLE m ATTACH PARTITION loose FOR VALUES FROM (30) TO (40)")
        .unwrap();
    assert_eq!(indexes(&db, "loose"), vec!["loose_m_v".to_string()]);
    assert_eq!(
        ints(&db, "SELECT id FROM m WHERE v = 'b' ORDER BY id"),
        vec![2, 11, 21, 31]
    );
    db.execute("ALTER TABLE m DETACH PARTITION loose").unwrap();
    assert_eq!(indexes(&db, "loose"), vec!["loose_m_v".to_string()]);

    // dropping the index drops the partitions' copies
    db.execute("DROP INDEX m_v").unwrap();
    for table in ["m", "m_1", "m_2", "m_3"] {
        assert!(indexes(&db, table).is_empty(), "{table}: {:?}", indexes(&db, table));
    }
    assert_eq!(indexes(&db, "loose"), vec!["loose_m_v".to_string()]);
    assert_eq!(ints(&db, "SELECT id FROM m WHERE v = 'b' ORDER BY id"), vec![2, 11, 21]);
}

#[test]
fn a_unique_index_must_include_the_partition_key_and_each_partition_enforces_it() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    range_table(&db);
    let err = db.execute("CREATE UNIQUE INDEX m_v_u ON m (v)").unwrap_err().to_string();
    assert!(
        err.contains("partitioning feature not supported") && err.contains("must include all partitioning columns"),
        "{err}"
    );
    for table in ["m", "m_1", "m_2"] {
        assert!(indexes(&db, table).is_empty(), "{table}: {:?}", indexes(&db, table));
    }

    db.execute("CREATE UNIQUE INDEX m_id_u ON m (id)").unwrap();
    assert_eq!(indexes(&db, "m_1"), vec!["m_1_m_id_u".to_string()]);
    assert!(db.execute("INSERT INTO m VALUES (1, 'dup')").is_err());
    assert!(db.execute("INSERT INTO m_2 VALUES (11, 'dup')").is_err());
    db.execute("INSERT INTO m VALUES (3, 'new')").unwrap();
    // a later partition enforces it too
    db.execute("CREATE TABLE m_3 PARTITION OF m FOR VALUES FROM (20) TO (30)")
        .unwrap();
    db.execute("INSERT INTO m VALUES (21, 'x')").unwrap();
    assert!(db.execute("INSERT INTO m VALUES (21, 'y')").is_err());
    assert_eq!(ints(&db, "SELECT count(*) FROM m"), vec![6]);

    // a table whose rows break the unique index is not attached
    db.execute("CREATE TABLE twice (id INT NOT NULL, v TEXT)").unwrap();
    db.execute("INSERT INTO twice VALUES (31, 'a'), (31, 'b')").unwrap();
    assert!(db
        .execute("ALTER TABLE m ATTACH PARTITION twice FOR VALUES FROM (30) TO (40)")
        .is_err());
    assert_eq!(ints(&db, "SELECT count(*) FROM m"), vec![6]);
    assert_eq!(ints(&db, "SELECT count(*) FROM twice"), vec![2]);
    let rows = db
        .query("SELECT relispartition FROM pg_class WHERE relname = 'twice'", &[])
        .unwrap();
    assert_eq!(rows[0].values[0], Value::Boolean(false));
}

#[test]
fn indexes_reach_partitions_of_partitions() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    range_table(&db);
    db.execute("CREATE INDEX m_v ON m (v)").unwrap();
    db.execute("CREATE TABLE s PARTITION OF m FOR VALUES FROM (40) TO (60) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE s_1 PARTITION OF s FOR VALUES FROM (40) TO (50)")
        .unwrap();
    assert_eq!(indexes(&db, "s"), vec!["s_m_v".to_string()]);
    assert_eq!(indexes(&db, "s_1"), vec!["s_1_s_m_v".to_string()]);
    // an index declared after the hierarchy exists goes down every level
    db.execute("CREATE INDEX m_id ON m (id)").unwrap();
    assert_eq!(indexes(&db, "s"), vec!["s_m_id".to_string(), "s_m_v".to_string()]);
    assert_eq!(
        indexes(&db, "s_1"),
        vec!["s_1_s_m_id".to_string(), "s_1_s_m_v".to_string()]
    );
    db.execute("INSERT INTO m VALUES (41, 'deep')").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m WHERE v = 'deep'"), vec![41]);
    db.execute("DROP INDEX m_v").unwrap();
    assert_eq!(indexes(&db, "s"), vec!["s_m_id".to_string()]);
    assert_eq!(indexes(&db, "s_1"), vec!["s_1_s_m_id".to_string()]);
}

#[test]
fn the_indexes_of_a_partitioned_table_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        range_table(&db);
        db.execute("CREATE UNIQUE INDEX m_id_u ON m (id)").unwrap();
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(indexes(&db, "m_1"), vec!["m_1_m_id_u".to_string()]);
    assert!(db.execute("INSERT INTO m VALUES (1, 'dup')").is_err());
    db.execute("CREATE TABLE m_3 PARTITION OF m FOR VALUES FROM (20) TO (30)")
        .unwrap();
    assert_eq!(indexes(&db, "m_3"), vec!["m_3_m_id_u".to_string()]);
}

#[test]
fn a_dump_restores_the_indexes_of_a_partitioned_table_in_both_formats() {
    let src = EmbeddedDatabase::new_in_memory().unwrap();
    src.execute("CREATE TABLE ev (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    // one partition whose index copy sorts before the table's index, one after
    src.execute("CREATE TABLE aa_first PARTITION OF ev FOR VALUES FROM (0) TO (10)")
        .unwrap();
    src.execute("CREATE TABLE zz_last PARTITION OF ev FOR VALUES FROM (10) TO (20)")
        .unwrap();
    src.execute("INSERT INTO ev VALUES (1, 'a'), (11, 'b')").unwrap();
    src.execute("CREATE UNIQUE INDEX ev_id_u ON ev (id)").unwrap();
    src.execute("CREATE INDEX ev_v ON ev (v)").unwrap();
    let check = |db: &EmbeddedDatabase, how: &str| {
        assert_eq!(
            indexes(db, "ev"),
            vec!["ev_id_u".to_string(), "ev_v".to_string()],
            "{how}"
        );
        assert_eq!(
            indexes(db, "aa_first"),
            vec!["aa_first_ev_id_u".to_string(), "aa_first_ev_v".to_string()],
            "{how}"
        );
        assert_eq!(
            indexes(db, "zz_last"),
            vec!["zz_last_ev_id_u".to_string(), "zz_last_ev_v".to_string()],
            "{how}"
        );
        assert_eq!(ints(db, "SELECT id FROM ev ORDER BY id"), vec![1, 11], "{how}");
        assert!(db.execute("INSERT INTO ev VALUES (11, 'dup')").is_err(), "{how}");
        db.execute("INSERT INTO ev VALUES (12, 'c')").unwrap();
        assert_eq!(ints(db, "SELECT id FROM zz_last ORDER BY id"), vec![11, 12], "{how}");
    };
    let dir = tempfile::tempdir().unwrap();

    let sql_path = dir.path().join("dump.sql");
    src.dump_sql(&sql_path).unwrap();
    let script = std::fs::read_to_string(&sql_path).unwrap();
    let from_sql = EmbeddedDatabase::new_in_memory().unwrap();
    from_sql
        .execute_sql_script(&script)
        .unwrap_or_else(|e| panic!("sql restore failed: {e}\n----\n{script}"));
    check(&from_sql, "sql dump");

    let bin_path = dir.path().join("dump.heliodump");
    src.dump_full(&bin_path).unwrap();
    let mut from_binary = EmbeddedDatabase::new_in_memory().unwrap();
    from_binary.restore_from_dump(&bin_path).unwrap();
    check(&from_binary, "binary dump");
}
