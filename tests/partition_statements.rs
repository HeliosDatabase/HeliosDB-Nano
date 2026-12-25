//! Statement shapes over a partitioned table beyond the plain ones: each
//! either gives the right answer or fails with an error. After every one of
//! them the table itself holds no row and no partition holds a row outside
//! its bound.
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

fn texts(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| match &r.values[0] {
            Value::String(s) => s.clone(),
            Value::Null => "NULL".to_string(),
            other => panic!("not text: {other:?}"),
        })
        .collect()
}

/// `m`: ids 0..10 in `m_1`, 10..20 in `m_2`, with rows 1, 2, 11, 12.
fn table() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE m (id INT NOT NULL, v TEXT, PRIMARY KEY (id)) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE m_2 PARTITION OF m FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO m VALUES (1, 'a'), (2, 'b'), (11, 'c'), (12, 'd')")
        .unwrap();
    db.execute("CREATE TABLE src (id INT, v TEXT)").unwrap();
    db.execute("INSERT INTO src VALUES (2, 's2'), (12, 's12'), (5, 's5'), (15, 's15')")
        .unwrap();
    db
}

/// The rows of `m` are in the partition their id belongs to, and nowhere else.
fn placed(db: &EmbeddedDatabase, what: &str) {
    assert_eq!(
        ints(db, "SELECT count(*) FROM ONLY m"),
        vec![0],
        "{what}: a row in the table itself"
    );
    assert_eq!(
        ints(db, "SELECT count(*) FROM m_1 WHERE id < 0 OR id >= 10"),
        vec![0],
        "{what}: m_1 holds a row outside its bound"
    );
    assert_eq!(
        ints(db, "SELECT count(*) FROM m_2 WHERE id < 10 OR id >= 20"),
        vec![0],
        "{what}: m_2 holds a row outside its bound"
    );
    let through = ints(db, "SELECT id FROM m ORDER BY id");
    let mut direct = ints(db, "SELECT id FROM m_1");
    direct.extend(ints(db, "SELECT id FROM m_2"));
    direct.sort_unstable();
    assert_eq!(through, direct, "{what}: the table and its partitions disagree");
}

#[test]
fn updates_and_deletes_with_other_tables_and_subqueries() {
    let db = table();
    db.execute("UPDATE m SET v = 'sub' WHERE id IN (SELECT id FROM src)")
        .unwrap();
    assert_eq!(texts(&db, "SELECT v FROM m ORDER BY id"), vec!["a", "sub", "c", "sub"]);
    placed(&db, "UPDATE … IN (subquery)");

    db.execute("UPDATE m AS t SET v = 'alias' WHERE t.id = 11").unwrap();
    assert_eq!(texts(&db, "SELECT v FROM m WHERE id = 11"), vec!["alias"]);
    db.execute("UPDATE public.m SET v = 'qualified' WHERE id = 1").unwrap();
    assert_eq!(texts(&db, "SELECT v FROM m_1 WHERE id = 1"), vec!["qualified"]);

    // UPDATE … FROM and DELETE … USING: right, or refused
    match db.execute("UPDATE m SET v = src.v FROM src WHERE m.id = src.id") {
        Ok(_) => assert_eq!(
            texts(&db, "SELECT v FROM m ORDER BY id"),
            vec!["qualified", "s2", "alias", "s12"]
        ),
        Err(_) => assert_eq!(
            texts(&db, "SELECT v FROM m ORDER BY id"),
            vec!["qualified", "sub", "alias", "sub"]
        ),
    }
    placed(&db, "UPDATE … FROM");
    match db.execute("DELETE FROM m USING src WHERE m.id = src.id") {
        Ok(_) => assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id"), vec![1, 11]),
        Err(_) => assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id"), vec![1, 2, 11, 12]),
    }
    placed(&db, "DELETE … USING");

    db.execute("DELETE FROM m WHERE id IN (SELECT id FROM src WHERE id > 100) OR id = 11")
        .unwrap();
    assert!(!ints(&db, "SELECT id FROM m").contains(&11));
    placed(&db, "DELETE … OR");

    let (n, rows) = db
        .execute_returning("UPDATE m SET v = 'ret' WHERE id = 1 RETURNING id, v")
        .unwrap();
    assert_eq!((n, rows.len(), int(&rows[0].values[0])), (1, 1, 1));
    let (n, rows) = db.execute_returning("DELETE FROM m WHERE id = 1 RETURNING id").unwrap();
    assert_eq!((n, rows.len()), (1, 1));
    assert!(!ints(&db, "SELECT id FROM m").contains(&1));
    placed(&db, "RETURNING");
}

#[test]
fn inserts_in_their_other_spellings() {
    let db = table();
    // the table as its own source
    db.execute("INSERT INTO m SELECT id + 5, v FROM m WHERE id < 10")
        .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id"), vec![1, 2, 6, 7, 11, 12]);
    placed(&db, "INSERT … SELECT from the table itself");

    // a source that crosses the partitions, with a row no partition accepts
    let err = db
        .execute("INSERT INTO m SELECT id + 8, v FROM m")
        .unwrap_err()
        .to_string();
    assert!(err.contains("no partition of relation"), "{err}");
    assert_eq!(ints(&db, "SELECT count(*) FROM m"), vec![6]);
    placed(&db, "INSERT … SELECT refused");

    db.execute("INSERT INTO m (id, v) VALUES (11, 'again') ON CONFLICT DO NOTHING")
        .unwrap();
    assert_eq!(texts(&db, "SELECT v FROM m WHERE id = 11"), vec!["c"]);
    assert!(db.execute("INSERT INTO m VALUES (11, 'dup')").is_err());
    placed(&db, "ON CONFLICT DO NOTHING");

    // spellings of "insert or replace": right, or refused
    for (sql, id, replaced) in [
        ("INSERT OR REPLACE INTO m (id, v) VALUES (12, 'r1')", 12, "r1"),
        ("REPLACE INTO m (id, v) VALUES (2, 'r2')", 2, "r2"),
        ("INSERT OR IGNORE INTO m (id, v) VALUES (1, 'ignored')", 1, "a"),
    ] {
        let before = texts(&db, &format!("SELECT v FROM m WHERE id = {id}"));
        match db.execute(sql) {
            Ok(_) => assert_eq!(
                texts(&db, &format!("SELECT v FROM m WHERE id = {id}")),
                vec![replaced],
                "{sql}"
            ),
            Err(_) => assert_eq!(texts(&db, &format!("SELECT v FROM m WHERE id = {id}")), before, "{sql}"),
        }
        assert_eq!(ints(&db, "SELECT count(*) FROM m"), vec![6], "{sql}");
        placed(&db, sql);
    }

    // MERGE would not see the rows of the partitions.
    let e = db
        .execute(
            "MERGE INTO m USING src ON m.id = src.id WHEN MATCHED THEN UPDATE SET v = src.v \
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)",
        )
        .unwrap_err();
    assert!(e.to_string().contains("MERGE INTO partitioned table"), "{e}");
    assert_eq!(ints(&db, "SELECT count(*) FROM m"), vec![6]);
    placed(&db, "MERGE");
}

#[test]
fn a_transaction_takes_back_what_went_through_the_table() {
    let db = table();
    db.execute("BEGIN").unwrap();
    db.execute("UPDATE m SET id = id + 12 WHERE id = 1").unwrap();
    db.execute("DELETE FROM m WHERE id = 12").unwrap();
    db.execute("INSERT INTO m VALUES (3, 'x'), (14, 'x')").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id"), vec![2, 3, 11, 13, 14]);
    db.execute("ROLLBACK").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id"), vec![1, 2, 11, 12]);
    placed(&db, "ROLLBACK");

    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO m VALUES (4, 'kept')").unwrap();
    db.execute("SAVEPOINT s").unwrap();
    db.execute("INSERT INTO m VALUES (5, 'gone'), (15, 'gone')").unwrap();
    db.execute("UPDATE m SET id = 16 WHERE id = 2").unwrap();
    db.execute("ROLLBACK TO SAVEPOINT s").unwrap();
    db.execute("COMMIT").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id"), vec![1, 2, 4, 11, 12]);
    placed(&db, "ROLLBACK TO SAVEPOINT");

    // an update of the key onto a key that exists, inside a transaction
    db.execute("BEGIN").unwrap();
    assert!(db.execute("UPDATE m SET id = 11 WHERE id = 1").is_err());
    db.execute("ROLLBACK").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id"), vec![1, 2, 4, 11, 12]);
    placed(&db, "a refused key update");
}

#[test]
fn reads_in_their_other_shapes() {
    let db = table();
    assert_eq!(
        db.query_params("SELECT v FROM m WHERE id = $1", &[Value::Int4(12)])
            .unwrap()
            .len(),
        1
    );
    assert_eq!(ints(&db, "SELECT a.id FROM m a WHERE a.id = 2"), vec![2]);
    assert_eq!(
        ints(&db, "SELECT a.id FROM m a JOIN m b ON a.id + 10 = b.id ORDER BY a.id"),
        vec![1, 2]
    );
    assert_eq!(
        ints(&db, "SELECT m.id FROM m JOIN src ON m.id = src.id ORDER BY m.id"),
        vec![2, 12]
    );
    assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id DESC LIMIT 2"), vec![12, 11]);
    assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id LIMIT 2 OFFSET 1"), vec![2, 11]);
    assert_eq!(ints(&db, "SELECT count(*) FROM m WHERE v > 'a'"), vec![3]);
    assert_eq!(ints(&db, "SELECT max(id) FROM m"), vec![12]);
    assert_eq!(ints(&db, "SELECT min(id) FROM m WHERE id >= 10"), vec![11]);
    assert_eq!(ints(&db, "SELECT count(DISTINCT id / 10) FROM m"), vec![2]);
    assert_eq!(
        ints(&db, "SELECT id / 10 AS bucket FROM m GROUP BY id / 10 ORDER BY bucket"),
        vec![0, 1]
    );
    assert_eq!(
        ints(&db, "SELECT id FROM m WHERE id = 1 OR id = 12 ORDER BY id"),
        vec![1, 12]
    );
    assert_eq!(
        ints(&db, "SELECT id FROM m WHERE NOT (id < 10) ORDER BY id"),
        vec![11, 12]
    );
    assert_eq!(ints(&db, "SELECT id FROM m WHERE id <> 11 ORDER BY id"), vec![1, 2, 12]);
    assert_eq!(ints(&db, "SELECT id FROM m WHERE id + 0 = 11"), vec![11]);
    assert_eq!(ints(&db, "SELECT id FROM m WHERE 11 = id"), vec![11]);
    assert_eq!(ints(&db, "SELECT id FROM m WHERE 10 > id ORDER BY id"), vec![1, 2]);
    assert_eq!(
        ints(&db, "SELECT id FROM m WHERE id IN (SELECT id FROM src) ORDER BY id"),
        vec![2, 12]
    );
    assert_eq!(
        ints(
            &db,
            "SELECT id FROM m WHERE EXISTS (SELECT 1 FROM src WHERE src.id = m.id) ORDER BY id"
        ),
        vec![2, 12]
    );
    assert_eq!(
        ints(
            &db,
            "SELECT x.id FROM m x WHERE NOT EXISTS (SELECT 1 FROM src WHERE src.id = x.id) ORDER BY 1"
        ),
        vec![1, 11]
    );
    assert_eq!(
        ints(
            &db,
            "SELECT id FROM m WHERE (SELECT count(*) FROM src WHERE src.id = m.id) > 0 ORDER BY id"
        ),
        vec![2, 12]
    );
    // the same over a derived table of ordinary tables, which is how the
    // partitioned table is read
    assert_eq!(
        ints(
            &db,
            "SELECT id FROM (SELECT id, v FROM m_1 UNION ALL SELECT id, v FROM m_2) q \
             WHERE EXISTS (SELECT 1 FROM src WHERE src.id = q.id) ORDER BY id"
        ),
        vec![2, 12]
    );
    assert_eq!(
        ints(
            &db,
            "WITH c AS (SELECT id FROM m WHERE id > 1) SELECT id FROM c ORDER BY id"
        ),
        vec![2, 11, 12]
    );
    assert_eq!(
        ints(&db, "SELECT id FROM (SELECT id, v FROM m) q WHERE id < 10 ORDER BY id"),
        vec![1, 2]
    );
    assert_eq!(
        ints(&db, "SELECT id FROM m UNION ALL SELECT id FROM src ORDER BY 1").len(),
        8
    );
    assert_eq!(
        ints(&db, "SELECT id FROM src WHERE id NOT IN (SELECT id FROM m) ORDER BY id"),
        vec![5, 15]
    );

    // a view and a copy of the table keep up with its partitions
    db.execute("CREATE VIEW mv AS SELECT id FROM m WHERE id >= 10").unwrap();
    db.execute("CREATE TABLE m_3 PARTITION OF m FOR VALUES FROM (20) TO (30)")
        .unwrap();
    db.execute("INSERT INTO m VALUES (25, 'late')").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM mv ORDER BY id"), vec![11, 12, 25]);
    db.execute("CREATE TABLE copy AS SELECT * FROM m").unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM copy"), vec![5]);
    db.execute("DROP TABLE m_2").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id"), vec![1, 2, 25]);
    assert_eq!(ints(&db, "SELECT id FROM mv ORDER BY id"), vec![25]);
}

#[test]
fn a_key_from_a_default_and_a_null_key() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE d (k INT DEFAULT 15, v TEXT) PARTITION BY RANGE (k)")
        .unwrap();
    db.execute("CREATE TABLE d_1 PARTITION OF d FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE d_2 PARTITION OF d FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO d (v) VALUES ('from the default')").unwrap();
    db.execute("INSERT INTO d VALUES (DEFAULT, 'spelled')").unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM d_2"), vec![2]);
    assert_eq!(ints(&db, "SELECT count(*) FROM d_1"), vec![0]);
    // a NULL key has no range partition
    let err = db.execute("INSERT INTO d VALUES (NULL, 'n')").unwrap_err().to_string();
    assert!(err.contains("no partition of relation"), "{err}");
    db.execute("CREATE TABLE d_rest PARTITION OF d DEFAULT").unwrap();
    db.execute("INSERT INTO d VALUES (NULL, 'n')").unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM d_rest"), vec![1]);
    assert_eq!(ints(&db, "SELECT count(*) FROM d WHERE k IS NULL"), vec![1]);
    assert_eq!(ints(&db, "SELECT count(*) FROM d"), vec![3]);
}

/// An upsert may give a row a key of another partition at any level.
#[test]
fn an_upsert_moves_a_row_from_any_level() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE two (id INT NOT NULL, region TEXT NOT NULL, code INT, v TEXT, PRIMARY KEY (id, region)) \
         PARTITION BY LIST (region)",
        "CREATE TABLE two_eu PARTITION OF two FOR VALUES IN ('eu') PARTITION BY RANGE (id)",
        "CREATE TABLE two_eu_1 PARTITION OF two_eu FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE two_eu_2 PARTITION OF two_eu FOR VALUES FROM (10) TO (20)",
        "CREATE TABLE two_us PARTITION OF two FOR VALUES IN ('us')",
        "INSERT INTO two VALUES (1, 'eu', NULL, 'a'), (2, 'us', NULL, 'b'), (3, 'eu', NULL, 'c')",
        // Out of the partition of a partition, into one, and within its parent.
        "INSERT INTO two VALUES (1, 'eu', NULL, 'x') ON CONFLICT (id, region) DO UPDATE SET region = 'us', v = 'a2'",
        "INSERT INTO two VALUES (2, 'us', NULL, 'x') ON CONFLICT (id, region) DO UPDATE SET region = 'eu', v = 'b2'",
        "INSERT INTO two VALUES (3, 'eu', NULL, 'x') ON CONFLICT (id, region) DO UPDATE SET id = 13, v = 'c2'",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for (table, ids) in [
        ("two_eu_1", vec![2]),
        ("two_eu_2", vec![13]),
        ("two_us", vec![1]),
        ("two", vec![1, 2, 13]),
    ] {
        assert_eq!(
            ints(&db, &format!("SELECT id FROM {table} ORDER BY id")),
            ids,
            "{table}"
        );
    }
    assert_eq!(texts(&db, "SELECT v FROM two ORDER BY id"), vec!["a2", "b2", "c2"]);
    // By the name of the lower table, the row may not leave that.
    let e = db
        .execute("INSERT INTO two_eu VALUES (2, 'eu', NULL, 'x') ON CONFLICT (id, region) DO UPDATE SET region = 'us'")
        .unwrap_err();
    assert!(e.to_string().contains("partition"), "{e}");
}

/// `ALTER CONSTRAINT` of a foreign key of the table reaches the partitions at every level.
#[test]
fn a_foreign_key_is_switched_off_in_all_partitions() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "INSERT INTO p VALUES (1)",
        "CREATE TABLE c (k INT NOT NULL, p INT, CONSTRAINT c_p FOREIGN KEY (p) REFERENCES p(id)) PARTITION BY RANGE (k)",
        "CREATE TABLE c_1 PARTITION OF c FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE c_2 PARTITION OF c FOR VALUES FROM (10) TO (30) PARTITION BY RANGE (k)",
        "CREATE TABLE c_2a PARTITION OF c_2 FOR VALUES FROM (10) TO (20)",
        "INSERT INTO c VALUES (1, 1), (11, 1)",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let orphans = ["INSERT INTO c VALUES (2, 7)", "INSERT INTO c VALUES (12, 7)"];
    let refused = |sql: &str| {
        let e = db.execute(sql).expect_err(sql).to_string().to_lowercase();
        assert!(e.contains("foreign key"), "{sql}: {e}");
    };
    for sql in &orphans {
        refused(sql);
    }
    db.execute("ALTER TABLE c ALTER CONSTRAINT c_p NOT ENFORCED").unwrap();
    for sql in orphans {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    db.execute("DELETE FROM c WHERE p = 7").unwrap();
    db.execute("ALTER TABLE c ALTER CONSTRAINT c_p ENFORCED").unwrap();
    for sql in &orphans {
        refused(sql);
    }
    assert_eq!(ints(&db, "SELECT k FROM c ORDER BY k"), vec![1, 11]);
}

/// The key of a row is made of what its columns hold, not of what the statement says.
#[test]
fn a_key_expression_places_the_values_the_columns_hold() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE s (id INT, n SMALLINT, note TEXT DEFAULT 'none') PARTITION BY LIST ((n % 3))",
        "CREATE TABLE s_0 PARTITION OF s FOR VALUES IN (0)",
        "CREATE TABLE s_1 PARTITION OF s FOR VALUES IN (1)",
        "CREATE TABLE s_2 PARTITION OF s FOR VALUES IN (2)",
        "INSERT INTO s VALUES (1, '5', 'text'), (2, 2.0, 'fraction'), (3, 1 + 3, 'sum')",
        "INSERT INTO s (n, id) SELECT '7', 4",
        "CREATE TABLE c (id INT, code VARCHAR(10)) PARTITION BY LIST (lower(code))",
        "CREATE TABLE c_7 PARTITION OF c FOR VALUES IN ('7')",
        "INSERT INTO c VALUES (1, 7)",
        "CREATE TABLE r (id INT, n INT DEFAULT floor(random() * 100)) PARTITION BY LIST ((n % 2))",
        "CREATE TABLE r_0 PARTITION OF r FOR VALUES IN (0)",
        "CREATE TABLE r_1 PARTITION OF r FOR VALUES IN (1)",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(ints(&db, "SELECT id FROM s WHERE n % 3 = 2 ORDER BY id"), [1, 2]);
    assert_eq!(ints(&db, "SELECT id FROM s WHERE n % 3 = 1 ORDER BY id"), [3, 4]);
    assert_eq!(texts(&db, "SELECT note FROM s WHERE id = 4"), ["none"]);
    assert_eq!(ints(&db, "SELECT id FROM c WHERE lower(code) = '7'"), [1]);
    // a default that gives another value each time is asked once per row
    for id in 0..40 {
        db.execute(&format!("INSERT INTO r (id) VALUES ({id})")).unwrap();
    }
    for rest in 0..2 {
        let strays = format!("SELECT count(*) FROM r_{rest} WHERE n % 2 <> {rest}");
        assert_eq!(ints(&db, &strays), [0]);
    }
}

/// A column that places rows keeps its name and type, whichever level it places them at.
#[test]
fn a_column_that_places_rows_does_not_change() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE t (id INT, v INT, w INT, x INT) PARTITION BY RANGE (id)",
        "CREATE TABLE t_1 PARTITION OF t FOR VALUES FROM (0) TO (10) PARTITION BY RANGE ((v + 0))",
        "CREATE TABLE t_1_1 PARTITION OF t_1 FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE t_2 PARTITION OF t FOR VALUES FROM (10) TO (20)",
        "INSERT INTO t VALUES (1, 5, 5, 5), (11, 5, 5, 5)",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for (sql, why) in [
        (
            "ALTER TABLE t ALTER COLUMN id TYPE TEXT",
            "part of the partition key of relation \"t\"",
        ),
        (
            "ALTER TABLE t ALTER COLUMN v TYPE TEXT",
            "part of the partition key of relation \"t_1\"",
        ),
        ("ALTER TABLE t DROP COLUMN v", "which \"t_1\" is partitioned by"),
        ("ALTER TABLE t RENAME COLUMN v TO vv", "which \"t_1\" is partitioned by"),
        ("ALTER TABLE t_2 ALTER COLUMN w TYPE TEXT", "inherited column \"w\""),
    ] {
        let error = db.execute(sql).unwrap_err().to_string();
        assert!(error.contains(why), "{sql}: {error}");
    }
    db.execute("ALTER TABLE t ALTER COLUMN w TYPE TEXT").unwrap();
    db.execute("ALTER TABLE t DROP COLUMN x").unwrap();
    assert_eq!(
        ints(&db, "SELECT id FROM t WHERE v = 5 AND w = '5' ORDER BY id"),
        [1, 11]
    );
}

#[test]
fn a_key_is_set_to_its_default() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE t (id INT, k INT DEFAULT 15, v INT) PARTITION BY RANGE (k)",
        "CREATE TABLE t_1 PARTITION OF t FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE t_2 PARTITION OF t FOR VALUES FROM (10) TO (20)",
        "INSERT INTO t VALUES (1, 5, 0), (2, 12, 0)",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(db.execute("UPDATE t SET k = DEFAULT, v = 1").unwrap(), 2);
    assert_eq!(
        ints(&db, "SELECT id FROM t_2 WHERE k = 15 AND v = 1 ORDER BY id"),
        [1, 2]
    );
    assert_eq!(ints(&db, "SELECT count(*) FROM t_1"), [0]);
}
