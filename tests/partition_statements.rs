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

    // MERGE: right, or refused
    match db.execute(
        "MERGE INTO m USING src ON m.id = src.id WHEN MATCHED THEN UPDATE SET v = src.v WHEN NOT MATCHED THEN INSERT \
         (id, v) VALUES (src.id, src.v)",
    ) {
        Ok(_) => {
            assert_eq!(
                ints(&db, "SELECT id FROM m ORDER BY id"),
                vec![1, 2, 5, 6, 7, 11, 12, 15]
            );
            assert_eq!(
                texts(&db, "SELECT v FROM m WHERE id IN (5, 15) ORDER BY id"),
                vec!["s5", "s15"]
            );
            assert_eq!(texts(&db, "SELECT v FROM m WHERE id = 12"), vec!["s12"]);
        }
        Err(_) => assert_eq!(ints(&db, "SELECT count(*) FROM m"), vec![6]),
    }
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
