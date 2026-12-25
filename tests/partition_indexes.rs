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

/// The names of the indexes defined on `table`, sorted (`pg_indexes` does not
/// list the unique ones under their own names).
fn indexes(db: &EmbeddedDatabase, table: &str) -> Vec<String> {
    let mut names: Vec<String> = db
        .storage
        .catalog()
        .list_index_definitions()
        .unwrap()
        .into_iter()
        .filter(|(_, definition)| definition.table_name == table)
        .map(|(name, _)| name)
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
    assert_eq!(ints(&db, "SELECT id FROM m WHERE v = 'b' ORDER BY id"), vec![2, 11, 21]);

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
    let err = db
        .execute("CREATE UNIQUE INDEX m_v_u ON m (v)")
        .unwrap_err()
        .to_string();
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

fn through_an_sql_dump(src: &EmbeddedDatabase) -> EmbeddedDatabase {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dump.sql");
    src.dump_sql(&path).unwrap();
    let script = std::fs::read_to_string(&path).unwrap();
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute_sql_script(&script)
        .unwrap_or_else(|e| panic!("{e}\n----\n{script}"));
    db
}

/// An index of the partition's own that has the name the copy would get is not the copy.
#[test]
fn a_copy_whose_name_is_taken_gets_another() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    range_table(&db);
    let run = |sql: &str| db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    run("CREATE INDEX m_1_ux ON m_1 (v)");
    // Another partition has the name, and one that is still to come gets it.
    run("CREATE INDEX m_2_ux ON m_1 (v)");
    run("CREATE INDEX m_3_ux ON m_1 (v)");
    run("CREATE UNIQUE INDEX ux ON m (id)");
    assert_eq!(indexes(&db, "m_1"), ["m_1_ux", "m_1_ux1", "m_2_ux", "m_3_ux"]);
    assert_eq!(indexes(&db, "m_2"), ["m_2_ux1"]);
    run("CREATE TABLE m_3 PARTITION OF m FOR VALUES FROM (20) TO (30)");
    assert_eq!(indexes(&db, "m_3"), ["m_3_ux1"]);
    run("CREATE TABLE m_4 (id INT NOT NULL, v TEXT)");
    run("CREATE INDEX m_4_ux ON m_4 (v)");
    run("ALTER TABLE m ATTACH PARTITION m_4 FOR VALUES FROM (30) TO (40)");
    assert_eq!(indexes(&db, "m_4"), ["m_4_ux", "m_4_ux1"]);
    run("INSERT INTO m VALUES (21, 'c'), (31, 'd')");
    for id in [1, 11, 21, 31] {
        let sql = format!("INSERT INTO m VALUES ({id}, 'again')");
        assert!(db.execute(&sql).is_err(), "{sql}");
    }
    // The partitions' own indexes stay when the table's goes.
    run("DROP INDEX ux");
    assert_eq!(indexes(&db, "m_1"), ["m_1_ux", "m_2_ux", "m_3_ux"]);
    assert_eq!(indexes(&db, "m_4"), ["m_4_ux"]);
    assert!(indexes(&db, "m_2").is_empty() && indexes(&db, "m_3").is_empty());
}

/// A foreign key has an index under its own name, a key one that is made up.
#[test]
fn a_copy_does_not_take_the_name_of_a_constraint() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    range_table(&db);
    for sql in [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "INSERT INTO p VALUES (1), (2)",
        "ALTER TABLE m_1 ADD CONSTRAINT m_1_ux FOREIGN KEY (id) REFERENCES p (id)",
        "ALTER TABLE m_2 ADD CONSTRAINT m_2_v_key UNIQUE (v)",
        "CREATE INDEX ux ON m (v)",
        "CREATE INDEX v_key ON m (v, id)",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(indexes(&db, "m_1"), ["m_1_ux1", "m_1_v_key"]);
    assert_eq!(indexes(&db, "m_2"), ["m_2_ux", "m_2_v_key1"]);
    let loaded = through_an_sql_dump(&db);
    assert_eq!(indexes(&loaded, "m_1").len(), 2);
    assert_eq!(indexes(&loaded, "m_2"), ["m_2_ux", "m_2_v_key1"]);
    for db in [&db, &loaded] {
        assert!(
            db.execute("INSERT INTO m VALUES (3, 'x')").is_err(),
            "the foreign key holds"
        );
        assert!(db.execute("INSERT INTO m VALUES (13, 'b')").is_err(), "the key holds");
        assert_eq!(ints(db, "SELECT id FROM m WHERE v = 'b' ORDER BY id"), vec![2, 11]);
        db.execute("DROP INDEX ux").unwrap();
        db.execute("DROP INDEX v_key").unwrap();
        assert!(indexes(db, "m_1").is_empty() && indexes(db, "m_2").is_empty());
    }
}

#[test]
fn an_sql_dump_keeps_an_index_whose_copy_was_renamed() {
    let src = EmbeddedDatabase::new_in_memory().unwrap();
    range_table(&src);
    for sql in [
        "CREATE UNIQUE INDEX ux ON m (id)",
        "ALTER INDEX m_1_ux RENAME TO keep_me",
        "CREATE INDEX m_1_ux ON m_1 (v)",
        // The name of a copy in the other partition, and on a table that is none.
        "CREATE INDEX nx ON m (v)",
        "ALTER INDEX m_2_nx RENAME TO other",
        "CREATE INDEX m_2_nx ON m_1 (v, id)",
        "CREATE TABLE zz (v TEXT)",
        "ALTER INDEX m_1_nx RENAME TO another",
        "CREATE INDEX m_1_nx ON zz (v)",
    ] {
        src.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let db = through_an_sql_dump(&src);
    assert_eq!(indexes(&db, "m"), ["nx", "ux"]);
    assert_eq!(indexes(&db, "m_1"), ["m_1_nx1", "m_1_ux", "m_1_ux1", "m_2_nx"]);
    assert_eq!(indexes(&db, "m_2"), ["m_2_nx1", "m_2_ux"]);
    assert_eq!(indexes(&db, "zz"), ["m_1_nx"]);
    assert!(db.execute("INSERT INTO m VALUES (1, 'again')").is_err());
    assert_eq!(ints(&db, "SELECT id FROM m WHERE v = 'b' ORDER BY id"), vec![2, 11]);
}

/// An index is the copy of one of the table only when it is made the same way.
#[test]
fn another_index_does_not_pass_for_the_copy() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE m (a INT, k INT) PARTITION BY RANGE (k)",
        "CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)",
        "CREATE UNIQUE INDEX ux ON m (a, k)",
        "CREATE UNIQUE INDEX p_u ON m_1 (a)",
        "CREATE INDEX ix ON m (a)",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let e = db
        .execute("ALTER INDEX ux ATTACH PARTITION p_u")
        .unwrap_err()
        .to_string();
    assert!(e.contains("not compatible"), "{e}");
    for sql in [
        "CREATE UNIQUE INDEX m_1_ix ON m_1 (a)",
        "CREATE INDEX m_1_ix ON m_1 (a) WHERE k > 5",
    ] {
        assert!(
            db.execute(sql).unwrap_err().to_string().contains("already exists"),
            "{sql}"
        );
    }
    // One way to build an index, said in two ways.
    for sql in [
        "CREATE TABLE v (k INT, e VECTOR(3)) PARTITION BY RANGE (k)",
        "CREATE TABLE v_1 PARTITION OF v FOR VALUES FROM (0) TO (10)",
        "CREATE INDEX v_e ON v USING hnsw (e)",
        "CREATE INDEX mine ON v_1 USING hnsw (e vector_l2_ops)",
        "ALTER INDEX v_e ATTACH PARTITION mine",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // Statements of older dumps name the copy as it is.
    db.execute("CREATE INDEX m_1_ix ON m_1 USING btree (a)").unwrap();
    let copy = through_an_sql_dump(&db);
    assert_eq!(indexes(&copy, "m_1"), indexes(&db, "m_1"));
    copy.execute("INSERT INTO m VALUES (1, 1)").unwrap();
    assert!(copy.execute("INSERT INTO m VALUES (1, 2)").is_err());
}
