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

fn database(statements: &[&str]) -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in statements {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    db
}

/// How a client runs the statements of one transaction.
#[derive(Clone, Copy, Debug)]
enum Client {
    Embedded,
    EmbeddedParams,
    Session,
    SessionParams,
    Routine,
}

const CLIENTS: [Client; 5] = [
    Client::Embedded,
    Client::EmbeddedParams,
    Client::Session,
    Client::SessionParams,
    Client::Routine,
];

/// All of `statements` in one transaction, which the first error ends.
fn transaction(db: &EmbeddedDatabase, client: Client, statements: &[&str]) -> heliosdb_nano::Result<()> {
    if matches!(client, Client::Routine) {
        let body = statements.join("; ");
        return db.execute(&format!("DO $$ BEGIN {body}; END $$")).map(|_| ());
    }
    let s = db
        .create_session("one", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    let run = |sql: &str| match client {
        Client::Embedded | Client::Routine => db.execute(sql),
        Client::EmbeddedParams => db.execute_params(sql, &[]),
        Client::Session => db.execute_for_session(s, sql),
        Client::SessionParams => db.execute_params_for_session(s, sql, &[]),
    };
    let control = |sql: &str| match client {
        Client::Embedded | Client::EmbeddedParams | Client::Routine => db.execute(sql),
        Client::Session | Client::SessionParams => db.execute_for_session(s, sql),
    };
    control("BEGIN")?;
    for sql in statements {
        if let Err(e) = run(sql) {
            if sql.contains("TACH PARTITION") {
                assert!(
                    run("SELECT 1").is_err(),
                    "{client:?}: the transaction went on after {sql}"
                );
            }
            control("ROLLBACK")?;
            return Err(e);
        }
    }
    control("COMMIT").map(|_| ())
}

#[test]
fn a_table_filled_and_attached_in_one_transaction_is_in_the_index() {
    for client in CLIENTS {
        let db = database(&[
            "CREATE TABLE t (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id)",
            "CREATE INDEX t_v ON t(v)",
            "CREATE TABLE t_b (id INT PRIMARY KEY, v INT)",
            "INSERT INTO t_b VALUES (15, 1), (16, 1016), (17, 1017)",
        ]);
        transaction(
            &db,
            client,
            &[
                "UPDATE t_b SET v = 1015 WHERE id = 15",
                "DELETE FROM t_b WHERE id = 17",
                "INSERT INTO t_b VALUES (18, 1018)",
                "ALTER TABLE t ATTACH PARTITION t_b FOR VALUES FROM (10) TO (20)",
            ],
        )
        .unwrap_or_else(|e| panic!("{client:?}: {e}"));
        assert_eq!(ints(&db, "SELECT count(*) FROM t"), vec![3], "{client:?}");
        for (id, v) in [(15, 1015), (16, 1016), (18, 1018)] {
            let found = ints(&db, &format!("SELECT id FROM t WHERE v = {v}"));
            assert_eq!(found, vec![id], "{client:?}");
        }
        for gone in [1, 1017] {
            let found = ints(&db, &format!("SELECT id FROM t WHERE v = {gone}"));
            assert_eq!(found, Vec::<i64>::new(), "{client:?}");
        }
        assert_eq!(
            db.execute("UPDATE t SET v = 0 WHERE v = 1018").unwrap(),
            1,
            "{client:?}"
        );
    }
}

#[test]
fn partition_statements_check_the_rows_of_their_own_transaction() {
    let setup = [
        "CREATE TABLE r (id INT PRIMARY KEY)",
        "INSERT INTO r VALUES (1)",
        "CREATE TABLE t (id INT PRIMARY KEY, r INT REFERENCES r(id)) PARTITION BY RANGE (id)",
        "CREATE TABLE t_a PARTITION OF t FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE t_d PARTITION OF t DEFAULT",
        "CREATE TABLE t_b (id INT PRIMARY KEY, r INT)",
        "CREATE TABLE q (id INT, t INT REFERENCES t(id))",
        "INSERT INTO t VALUES (1, 1)",
    ];
    let attach = "ALTER TABLE t ATTACH PARTITION t_b FOR VALUES FROM (10) TO (20)";
    let create = "CREATE TABLE t_c PARTITION OF t FOR VALUES FROM (10) TO (20)";
    let detach = "ALTER TABLE t DETACH PARTITION t_a";
    for client in CLIENTS {
        for (before, change, why) in [
            (
                "INSERT INTO t_b VALUES (15, 1), (99, 1)",
                attach,
                "partition constraint",
            ),
            ("INSERT INTO t_b VALUES (15, 77)", attach, "foreign key"),
            ("INSERT INTO t VALUES (12, 1)", attach, "partition constraint"),
            ("INSERT INTO t VALUES (12, 1)", create, "partition constraint"),
            ("INSERT INTO q VALUES (1, 1)", detach, "foreign key"),
        ] {
            let db = database(&setup);
            let e = transaction(&db, client, &[before, change])
                .expect_err(change)
                .to_string();
            assert!(e.contains(why), "{client:?}: {before}; {change}: {e}");
        }
        // A row that the transaction took away is in nobody's way.
        for (committed, before, change) in [
            ("INSERT INTO t_b VALUES (99, 1)", "DELETE FROM t_b", attach),
            ("INSERT INTO t VALUES (12, 1)", "DELETE FROM t WHERE id = 12", create),
            ("INSERT INTO q VALUES (1, 1)", "DELETE FROM q", detach),
        ] {
            let db = database(&setup);
            db.execute(committed).unwrap();
            transaction(&db, client, &[before, change])
                .unwrap_or_else(|e| panic!("{client:?}: {before}; {change}: {e}"));
        }
    }
}

#[test]
fn a_key_that_places_rows_is_checked_over_the_rows_of_the_transaction() {
    let db = database(&["CREATE TABLE d (id INT, tenant TEXT, PRIMARY KEY (id, tenant)) PARTITION BY LIST (tenant) AUTOMATIC"]);
    let e = transaction(
        &db,
        Client::Session,
        &[
            "INSERT INTO d VALUES (5, 'a'), (5, 'b')",
            "CREATE TABLE c (id INT, d INT NOT NULL, CONSTRAINT c_d FOREIGN KEY (d) REFERENCES d(id)) \
             PARTITION BY REFERENCE (c_d)",
        ],
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("cannot identify one row"), "{e}");
}

#[test]
fn detach_in_steps_is_refused_in_a_transaction_and_a_routine() {
    for client in CLIENTS {
        let db = database(&[
            "CREATE TABLE t (id INT) PARTITION BY RANGE (id)",
            "CREATE TABLE t_a PARTITION OF t FOR VALUES FROM (0) TO (10)",
        ]);
        let detach = "ALTER TABLE t DETACH PARTITION t_a CONCURRENTLY";
        let e = transaction(&db, client, &[detach]).unwrap_err().to_string();
        assert!(e.contains("transaction block"), "{client:?}: {e}");
        // Alone it runs, by either way to send it.
        db.execute_params(detach, &[]).unwrap();
    }
}

#[test]
fn rows_do_not_move_into_partitions_past_those_of_the_transaction() {
    let db = database(&[
        "CREATE TABLE t (id INT)",
        "INSERT INTO t VALUES (1), (2)",
        "ALTER TABLE t PARTITION BY RANGE (id)",
        "CREATE TABLE t_a PARTITION OF t FOR VALUES FROM (0) TO (10)",
    ]);
    for client in [Client::Embedded, Client::Session] {
        let statements = ["DELETE FROM t WHERE id = 1", "ALTER TABLE t REDISTRIBUTE"];
        let e = transaction(&db, client, &statements).unwrap_err().to_string();
        assert!(e.contains("REDISTRIBUTE"), "{client:?}: {e}");
        assert_eq!(ints(&db, "SELECT id FROM t ORDER BY id"), vec![1, 2], "{client:?}");
    }
    assert_eq!(db.execute("ALTER TABLE t REDISTRIBUTE").unwrap(), 2);
    assert_eq!(ints(&db, "SELECT id FROM t_a ORDER BY id"), vec![1, 2]);
}

/// The partitions and the rows in them go or stay together with the transaction.
#[test]
fn rows_that_moved_into_partitions_come_back_when_the_transaction_ends() {
    let by_steps = [
        "ALTER TABLE t PARTITION BY RANGE (id)",
        "CREATE TABLE t_a PARTITION OF t FOR VALUES FROM (0) TO (10)",
        "ALTER TABLE t REDISTRIBUTE",
    ];
    let at_once = ["ALTER TABLE t PARTITION BY RANGE (id) (PARTITION t_a VALUES LESS THAN (10))"];
    for client in [Client::Embedded, Client::Session] {
        for change in [by_steps.as_slice(), at_once.as_slice()] {
            let db = database(&["CREATE TABLE t (id INT)", "INSERT INTO t VALUES (1), (2)"]);
            let and_fail: Vec<&str> = change
                .iter()
                .copied()
                .chain(["INSERT INTO nowhere VALUES (1)"])
                .collect();
            transaction(&db, client, &and_fail).unwrap_err();
            let ids = |table: &str| ints(&db, &format!("SELECT id FROM {table} ORDER BY id"));
            assert_eq!(ids("t"), vec![1, 2], "{client:?}: {change:?}");
            transaction(&db, client, change).unwrap_or_else(|e| panic!("{client:?}: {change:?}: {e}"));
            assert_eq!(ids("t"), vec![1, 2], "{client:?}: {change:?}");
            assert_eq!(ids("t_a"), vec![1, 2], "{client:?}: {change:?}");
        }
    }
}

/// A row that came after the transaction's snapshot would stay behind, where nobody looks.
#[test]
fn rows_do_not_move_into_partitions_past_newer_ones() {
    let db = database(&["CREATE TABLE t (id INT)", "INSERT INTO t VALUES (1)"]);
    let s = db
        .create_session("one", heliosdb_nano::session::IsolationLevel::RepeatableRead)
        .unwrap();
    db.execute_for_session(s, "BEGIN").unwrap();
    db.query_with_columns_for_session(s, "SELECT id FROM t").unwrap();
    for sql in [
        "INSERT INTO t VALUES (2)",
        "ALTER TABLE t PARTITION BY RANGE (id)",
        "CREATE TABLE t_a PARTITION OF t FOR VALUES FROM (0) TO (10)",
    ] {
        db.execute(sql).unwrap();
    }
    // Refused, or all of them moved.
    let done = db.execute_for_session(s, "ALTER TABLE t REDISTRIBUTE");
    db.execute_for_session(s, if done.is_ok() { "COMMIT" } else { "ROLLBACK" })
        .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM t ORDER BY id"), vec![1, 2], "{done:?}");
}

#[test]
fn partitions_are_attached_and_detached_by_a_query_in_a_transaction() {
    let db = database(&[
        "CREATE TABLE t (id INT) PARTITION BY RANGE (id)",
        "CREATE TABLE t_a PARTITION OF t FOR VALUES FROM (0) TO (10)",
        "INSERT INTO t VALUES (1)",
    ]);
    let s = db
        .create_session("one", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    for (change, left) in [
        ("ALTER TABLE t DETACH PARTITION t_a", 0),
        ("ALTER TABLE t ATTACH PARTITION t_a FOR VALUES FROM (0) TO (10)", 1),
    ] {
        db.execute_for_session(s, "BEGIN").unwrap();
        assert_eq!(db.query_in_session(s, change, &[]).unwrap().len(), 0, "{change}");
        db.execute_for_session(s, "COMMIT").unwrap();
        assert_eq!(ints(&db, "SELECT count(*) FROM t"), vec![left], "{change}");
    }
}

/// A statement that may not run in a transaction ends it, whichever refuses it.
#[test]
fn a_refused_statement_ends_the_transaction_of_a_session() {
    for refused in ["VACUUM", "ALTER SYSTEM SET work_mem = '8MB'"] {
        let db = database(&["CREATE TABLE t (id INT)"]);
        let s = db
            .create_session("one", heliosdb_nano::session::IsolationLevel::ReadCommitted)
            .unwrap();
        db.execute_for_session(s, "BEGIN").unwrap();
        db.execute_for_session(s, "INSERT INTO t VALUES (1)").unwrap();
        db.execute_for_session(s, refused).unwrap_err();
        assert!(db.execute_for_session(s, "INSERT INTO t VALUES (2)").is_err(), "{refused}");
        let _ = db.execute_for_session(s, "COMMIT");
        assert_eq!(ints(&db, "SELECT count(*) FROM t"), vec![0], "{refused}");
    }
}
