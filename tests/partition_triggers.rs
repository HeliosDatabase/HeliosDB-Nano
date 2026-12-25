//! Wave P2 (Gap G): Triggers declared on a partitioned parent (statement triggers
//! with transition tables, cascading row triggers, BEFORE INSERT key mutation
//! before routing, cross-partition UPDATE trigger semantics, detach/drop 2BP01).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::{EmbeddedDatabase, Value};

fn log_entries(db: &EmbeddedDatabase) -> Vec<String> {
    db.query("SELECT msg FROM trig_log ORDER BY seq", &[])
        .unwrap()
        .into_iter()
        .map(|r| match &r.values[0] {
            Value::String(s) => s.clone(),
            other => panic!("expected text, got {other:?}"),
        })
        .collect()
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
fn parent_statement_trigger_fires_once_and_sees_all_partition_rows() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE trig_log (seq INT PRIMARY KEY, msg TEXT)")
        .unwrap();
    db.execute("CREATE SEQUENCE log_seq START 1").unwrap();
    db.execute("CREATE TABLE p (id INT NOT NULL, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE p_1 PARTITION OF p FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE p_2 PARTITION OF p FOR VALUES FROM (10) TO (20)")
        .unwrap();

    db.execute(
        "CREATE FUNCTION log_stmt() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         DECLARE n INT; \
         BEGIN \
           SELECT COUNT(*) INTO n FROM new_rows; \
           INSERT INTO trig_log VALUES (nextval('log_seq'), 'stmt:' || n::TEXT); \
           RETURN NULL; \
         END; $$",
    )
    .unwrap();
    db.execute(
        "CREATE TRIGGER p_after_stmt AFTER INSERT ON p \
         REFERENCING NEW TABLE AS new_rows \
         FOR EACH STATEMENT EXECUTE FUNCTION log_stmt()",
    )
    .unwrap();

    // Multi-partition INSERT fires parent statement trigger ONCE with all 3 rows.
    db.execute("INSERT INTO p VALUES (1, 10), (2, 20), (15, 30)")
        .unwrap();
    assert_eq!(log_entries(&db), vec!["stmt:3"]);

    // Direct insert into child partition does NOT fire parent statement trigger.
    db.execute("INSERT INTO p_1 VALUES (3, 40)").unwrap();
    assert_eq!(log_entries(&db), vec!["stmt:3"]);
}

#[test]
fn parent_row_trigger_cascades_mutates_before_routing_detaches_and_protects_drop() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE trig_log (seq INT PRIMARY KEY, msg TEXT)")
        .unwrap();
    db.execute("CREATE SEQUENCE log_seq START 1").unwrap();
    db.execute("CREATE TABLE p (id INT NOT NULL, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE p_1 PARTITION OF p FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE p_2 PARTITION OF p FOR VALUES FROM (10) TO (20)")
        .unwrap();

    // BEFORE INSERT rewrites id += 10 -> row inserted with id=2 must route into p_2 (id=12)!
    db.execute(
        "CREATE FUNCTION bump_key() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         BEGIN \
           IF NEW.id < 10 THEN \
             NEW.id := NEW.id + 10; \
           END IF; \
           RETURN NEW; \
         END; $$",
    )
    .unwrap();
    db.execute(
        "CREATE TRIGGER p_bi BEFORE INSERT ON p \
         FOR EACH ROW EXECUTE FUNCTION bump_key()",
    )
    .unwrap();

    db.execute("INSERT INTO p VALUES (2, 100)").unwrap();
    assert!(ints(&db, "SELECT id FROM p_1").is_empty());
    assert_eq!(ints(&db, "SELECT id FROM p_2"), vec![12]);

    // Direct DROP of inherited trigger on child must fail with 2BP01 message shape.
    let err = db.execute("DROP TRIGGER p_bi ON p_1").unwrap_err().to_string();
    assert!(
        err.contains("cannot drop trigger") && err.contains("because trigger") && err.contains("requires it"),
        "{err}"
    );

    // New partition created later inherits row trigger.
    db.execute("CREATE TABLE p_3 PARTITION OF p FOR VALUES FROM (20) TO (30)")
        .unwrap();
    assert!(heliosdb_nano::storage::partition_catalog::trigger_parent(&db.storage, "p_3", "p_bi")
        .unwrap()
        .is_some());

    // DETACH removes inherited trigger from detached child.
    db.execute("ALTER TABLE p DETACH PARTITION p_1").unwrap();
    assert!(heliosdb_nano::storage::partition_catalog::trigger_parent(&db.storage, "p_1", "p_bi")
        .unwrap()
        .is_none());

    // Dropping trigger on parent cascades to remaining children.
    db.execute("DROP TRIGGER p_bi ON p").unwrap();
    assert!(heliosdb_nano::storage::partition_catalog::child_triggers_of(&db.storage, "p", "p_bi")
        .unwrap()
        .is_empty());
}

fn run_all(db: &EmbeddedDatabase, statements: &[&str]) {
    for sql in statements {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

fn text_of(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        value => value.to_string(),
    }
}

fn all(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.iter()
        .map(|row| {
            let values: Vec<String> = row.values.iter().map(text_of).collect();
            values.join(",")
        })
        .collect()
}

/// Its triggers see an UPDATE, wherever the row goes; the row they give decides where.
#[test]
fn an_update_of_the_key_fires_the_triggers_of_an_update() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE t (id INT, r TEXT, changed TEXT) PARTITION BY LIST (r)",
            "CREATE TABLE ta PARTITION OF t FOR VALUES IN ('a', 'a2')",
            "CREATE TABLE tb PARTITION OF t FOR VALUES IN ('b') PARTITION BY RANGE (id)",
            "CREATE TABLE tb_1 PARTITION OF tb FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE tb_2 PARTITION OF tb FOR VALUES FROM (10) TO (20)",
            "INSERT INTO t VALUES (1, 'a', 'never'), (2, 'a', 'never')",
            "CREATE TABLE seen (n SERIAL, what TEXT)",
            "CREATE FUNCTION stamp() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO seen (what) VALUES (TG_WHEN || ' ' || TG_OP); \
             IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; \
             IF TG_OP = 'UPDATE' AND TG_WHEN = 'BEFORE' THEN NEW.changed := 'yes'; END IF; RETURN NEW; END $$",
            "CREATE TRIGGER before_all BEFORE INSERT OR UPDATE OR DELETE ON t FOR EACH ROW EXECUTE FUNCTION stamp()",
            "CREATE TRIGGER after_all AFTER INSERT OR UPDATE OR DELETE ON t FOR EACH ROW EXECUTE FUNCTION stamp()",
        ],
    );
    let seen = || {
        let seen = all(&db, "SELECT what FROM seen ORDER BY n");
        db.execute("DELETE FROM seen").unwrap();
        seen
    };
    let moved = [
        "BEFORE UPDATE",
        "BEFORE DELETE",
        "AFTER DELETE",
        "BEFORE INSERT",
        "AFTER INSERT",
    ];
    let stayed = ["BEFORE UPDATE", "AFTER UPDATE"];
    let same_events = |mut a: Vec<String>, b: &[&str], sql: &str| {
        assert_eq!(a.first().map(String::as_str), b.first().copied(), "{sql}");
        let mut b = b.to_vec();
        a.sort_unstable();
        b.sort_unstable();
        assert_eq!(a, b, "{sql}");
    };
    for (sql, events, row) in [
        ("UPDATE t SET r = 'a2' WHERE id = 1", &stayed[..], "1,a2,yes"),
        ("UPDATE t SET r = 'b' WHERE id = 1", &moved[..], "1,b,yes"),
        ("UPDATE t SET r = 'b', id = 3 WHERE id = 1", &stayed[..], "3,b,yes"),
        // From one partition of a partition to the next.
        ("UPDATE t SET id = 13 WHERE id = 3", &moved[..], "13,b,yes"),
        ("UPDATE t SET id = 1, r = 'a' WHERE id = 13", &moved[..], "1,a,yes"),
    ] {
        db.execute("UPDATE t SET changed = 'no'").unwrap();
        seen();
        assert_eq!(db.execute(sql).unwrap(), 1, "{sql}");
        same_events(seen(), events, sql);
        assert_eq!(all(&db, "SELECT * FROM t WHERE id <> 2"), vec![row], "{sql}");
    }
    assert_eq!(all(&db, "SELECT count(*) FROM t"), vec!["2"]);
}

/// The UPDATE does not name the key, which its trigger changes.
#[test]
fn a_trigger_moves_the_row() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE t (id INT, r TEXT, v INT) PARTITION BY LIST (r)",
            "CREATE TABLE ta PARTITION OF t FOR VALUES IN ('a')",
            "CREATE TABLE tb PARTITION OF t FOR VALUES IN ('b')",
            "INSERT INTO t VALUES (1, 'a', 0), (2, 'a', 0), (3, 'b', 0)",
            "CREATE FUNCTION place() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF NEW.v > 5 THEN NEW.r := 'b'; END IF; RETURN NEW; END $$",
            "CREATE TRIGGER places BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION place()",
        ],
    );
    assert_eq!(db.execute("UPDATE t SET v = v + 1").unwrap(), 3);
    assert_eq!(all(&db, "SELECT id FROM ta ORDER BY id"), vec!["1", "2"]);
    assert_eq!(db.execute("UPDATE t SET v = 7 WHERE id <> 2").unwrap(), 2);
    assert_eq!(all(&db, "SELECT id, v FROM ta"), vec!["2,1"]);
    assert_eq!(all(&db, "SELECT id, v FROM tb ORDER BY id"), vec!["1,7", "3,7"]);
    let rows = db
        .query("UPDATE t SET v = 8 WHERE id = 2 RETURNING id, r, v", &[])
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values[1], Value::String("b".into()));
    // Refused as a whole when there is no partition for it.
    run_all(
        &db,
        &[
            "ALTER TABLE t DETACH PARTITION tb",
            "INSERT INTO t VALUES (4, 'a', 0), (5, 'a', 0)",
        ],
    );
    assert!(db.execute("UPDATE t SET v = id + 1").is_err());
    assert_eq!(all(&db, "SELECT id, v FROM t ORDER BY id"), vec!["4,0", "5,0"]);
}

/// The partition `a_first` sorts before its table: its copy of the trigger is there only
/// after the statement for the table.
#[test]
fn an_sql_dump_keeps_a_trigger_disabled_in_a_partition_that_sorts_first() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE orders (id INT NOT NULL, y INT NOT NULL, note TEXT) PARTITION BY RANGE (y)",
            "CREATE TABLE a_first PARTITION OF orders FOR VALUES FROM (2023) TO (2024)",
            "CREATE TABLE z_last PARTITION OF orders FOR VALUES FROM (2024) TO (2025)",
            "CREATE FUNCTION mark() RETURNS TRIGGER LANGUAGE plpgsql AS \
             $$ BEGIN NEW.note := 'trigger'; RETURN NEW; END $$",
            "CREATE TRIGGER ot BEFORE INSERT ON orders FOR EACH ROW EXECUTE FUNCTION mark()",
            "ALTER TABLE a_first DISABLE TRIGGER ot",
        ],
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("d.sql");
    db.dump_sql(&path).unwrap();
    let script = std::fs::read_to_string(&path).unwrap();
    let loaded = EmbeddedDatabase::new_in_memory().unwrap();
    loaded
        .execute_sql_script(&script)
        .unwrap_or_else(|e| panic!("{e}\n----\n{script}"));
    for db in [&db, &loaded] {
        run_all(
            db,
            &[
                "INSERT INTO a_first VALUES (1, 2023, 'plain')",
                "INSERT INTO z_last VALUES (2, 2024, 'plain')",
            ],
        );
        assert_eq!(all(db, "SELECT note FROM a_first"), ["plain"]);
        assert_eq!(all(db, "SELECT note FROM z_last"), ["trigger"]);
    }
}

/// `b` with rows 1, 2 and 3 in one partition, and a BEFORE DELETE trigger that does `body`.
fn guarded_against_delete(body: &str) -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let function = format!("CREATE FUNCTION b_guard() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN {body} END $$");
    run_all(
        &db,
        &[
            "CREATE TABLE b (id INT PRIMARY KEY, v TEXT) PARTITION BY RANGE (id)",
            "CREATE TABLE b1 PARTITION OF b FOR VALUES FROM (0) TO (100)",
            "CREATE TABLE b2 PARTITION OF b FOR VALUES FROM (100) TO (200)",
            "INSERT INTO b VALUES (1, 'a'), (2, 'b'), (3, 'c')",
            &function,
            "CREATE TRIGGER b_guard BEFORE DELETE ON b FOR EACH ROW EXECUTE FUNCTION b_guard()",
        ],
    );
    db
}

/// No row leaves its partition here, so no DELETE trigger has a say.
#[test]
fn a_delete_trigger_does_not_keep_an_update_from_a_row_that_stays() {
    for body in ["RETURN NULL;", "RAISE EXCEPTION 'never deleted';"] {
        let db = guarded_against_delete(body);
        let updated = db.execute("UPDATE b SET id = id - 1");
        assert_eq!(
            all(&db, "SELECT id, v FROM b ORDER BY v"),
            ["0,a", "1,b", "2,c"],
            "{body} {updated:?}"
        );
        assert_eq!(updated.unwrap(), 3, "{body}");
    }
}

/// With `id + 1` PostgreSQL refuses the statement; all or nothing is right here too.
#[test]
fn a_delete_trigger_does_not_leave_an_update_half_done() {
    let db = guarded_against_delete("RETURN NULL;");
    let updated = db.execute("UPDATE b SET id = id + 1");
    let now = all(&db, "SELECT id, v FROM b ORDER BY v");
    match updated {
        Ok(count) => assert_eq!((count, now), (3, vec!["2,a".into(), "3,b".into(), "4,c".into()])),
        Err(_) => assert_eq!(now, ["1,a", "2,b", "3,c"]),
    }
}

/// An AFTER UPDATE trigger changes a row of the statement that is about to leave.
#[test]
fn what_a_trigger_does_to_a_row_that_leaves_is_not_lost() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE y (id INT, k INT, n INT, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)",
            "CREATE TABLE y1 PARTITION OF y FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE y2 PARTITION OF y FOR VALUES FROM (10) TO (20)",
            "INSERT INTO y VALUES (1, 1, 0), (2, 2, 0), (9, 8, 0)",
            "CREATE FUNCTION y_count() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF NEW.id < 9 THEN UPDATE y SET n = n + 1 WHERE id = 9; END IF; RETURN NULL; END $$",
            "CREATE TRIGGER y_count AFTER UPDATE ON y FOR EACH ROW EXECUTE FUNCTION y_count()",
            "UPDATE y SET k = k + 3",
        ],
    );
    assert_eq!(all(&db, "SELECT * FROM y ORDER BY id"), ["1,4,0", "2,5,0", "9,11,2"]);
}

/// The row has been found to leave when the trigger changes it. PostgreSQL has moved it by
/// then; here the statement is refused, and nothing is lost.
#[test]
fn a_before_trigger_that_changes_a_row_that_leaves_is_refused() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE y (id INT, k INT, n INT, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)",
            "CREATE TABLE y1 PARTITION OF y FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE y2 PARTITION OF y FOR VALUES FROM (10) TO (20)",
            "INSERT INTO y VALUES (9, 8, 0), (15, 11, 0)",
            "CREATE FUNCTION y_count() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF NEW.id = 15 THEN UPDATE y SET n = n + 1 WHERE id = 9; END IF; RETURN NEW; END $$",
            "CREATE TRIGGER y_count BEFORE UPDATE ON y FOR EACH ROW EXECUTE FUNCTION y_count()",
        ],
    );
    let e = db.execute("UPDATE y SET k = k + 3").unwrap_err().to_string();
    assert!(e.contains("already modified"), "{e}");
    assert_eq!(all(&db, "SELECT * FROM y ORDER BY id"), ["9,8,0", "15,11,0"]);
}

/// Each AFTER ROW trigger sees all rows as the statement leaves them, and a row that only
/// takes the key of another one is updated: once, and not deleted.
#[test]
fn after_row_triggers_fire_when_all_partitions_are_done() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE x (id INT, k INT, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)",
            "CREATE TABLE x1 PARTITION OF x FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE x2 PARTITION OF x FOR VALUES FROM (10) TO (20)",
            "INSERT INTO x VALUES (1, 1), (2, 2), (3, 11), (4, 12)",
            "CREATE TABLE seen (n SERIAL, what TEXT)",
            "CREATE FUNCTION see() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen (what) \
             SELECT TG_OP || ' ' || count(*) || ' ' || sum(k) FROM x; RETURN NULL; END $$",
            "CREATE TRIGGER sees AFTER INSERT OR UPDATE OR DELETE ON x FOR EACH ROW EXECUTE FUNCTION see()",
        ],
    );
    let seen = |sql: &str, count: u64| {
        assert_eq!(db.execute(sql).unwrap(), count, "{sql}");
        let mut seen = all(&db, "SELECT what FROM seen");
        db.execute("DELETE FROM seen").unwrap();
        seen.sort_unstable();
        seen
    };
    assert_eq!(seen("UPDATE x SET k = k + 1", 4), ["UPDATE 4 30"; 4]);
    assert_eq!(
        seen("UPDATE x SET k = CASE id WHEN 1 THEN 15 ELSE k + 3 END", 4),
        [
            "DELETE 4 52",
            "INSERT 4 52",
            "UPDATE 4 52",
            "UPDATE 4 52",
            "UPDATE 4 52"
        ]
    );
    assert_eq!(seen("INSERT INTO x VALUES (5, 0), (6, 10)", 2), ["INSERT 6 62"; 2]);
    assert_eq!(seen("DELETE FROM x WHERE id > 3", 3), ["DELETE 3 36"; 3]);
    run_all(
        &db,
        &[
            "DELETE FROM x",
            "INSERT INTO x VALUES (1, 1), (1, 2), (1, 3)",
            "DELETE FROM seen",
        ],
    );
    assert_eq!(seen("UPDATE x SET k = k - 1", 3), ["UPDATE 3 3"; 3]);
}

/// `y` in `y1` = [0, 10) and `y2` = [10, 20) of `k`, with a trigger `event` that does `body`
/// for the row with id 8.
fn changed_by_a_trigger(event: &str, rows: &str, body: &str) -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let row = if event.contains("DELETE") { "OLD" } else { "NEW" };
    run_all(
        &db,
        &[
            "CREATE TABLE y (id INT, k INT, n INT, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)",
            "CREATE TABLE y1 PARTITION OF y FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE y2 PARTITION OF y FOR VALUES FROM (10) TO (20)",
            &format!("INSERT INTO y VALUES {rows}"),
            &format!(
                "CREATE FUNCTION y_change() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                 IF {row}.id = 8 THEN {body} END IF; RETURN {row}; END $$"
            ),
            &format!("CREATE TRIGGER y_change {event} FOR EACH ROW EXECUTE FUNCTION y_change()"),
        ],
    );
    db
}

/// A row that leaves makes a trigger change another row of the statement, which would be
/// stored as it was found before that.
#[test]
fn a_delete_or_insert_trigger_that_changes_a_row_of_the_statement_is_refused() {
    let leaves = ("(8, 8, 0), (9, 9, 0)", "UPDATE y SET k = k + 5", 9);
    // The rows with id 1 stay; the first one waits for the key of the second.
    let waits = (
        "(1, 3, 0), (1, 4, 0), (8, 8, 0)",
        "UPDATE y SET k = CASE id WHEN 8 THEN 15 ELSE k + 1 END",
        3,
    );
    for event in [
        "BEFORE DELETE ON y",
        "BEFORE INSERT ON y",
        "BEFORE DELETE ON y1",
        "BEFORE INSERT ON y2",
    ] {
        for (rows, update, k) in [leaves, waits] {
            let db = changed_by_a_trigger(event, rows, &format!("UPDATE y SET n = n + 1 WHERE k = {k};"));
            let before = all(&db, "SELECT * FROM y ORDER BY id, k");
            let e = db.execute(update).expect_err(event).to_string();
            assert!(e.contains("already modified"), "{event}: {e}");
            assert_eq!(all(&db, "SELECT * FROM y ORDER BY id, k"), before, "{event}");
        }
    }
    // Any other row may be changed.
    for event in ["BEFORE DELETE ON y", "BEFORE INSERT ON y"] {
        let db = changed_by_a_trigger(event, "(8, 8, 0), (3, 3, 0)", "UPDATE y SET n = n + 1 WHERE id = 3;");
        assert_eq!(db.execute("UPDATE y SET k = 15 WHERE id = 8").unwrap(), 1, "{event}");
        assert_eq!(all(&db, "SELECT * FROM y ORDER BY id"), ["3,3,1", "8,15,0"], "{event}");
    }
}

/// They fire once, on all levels, with and without foreign keys.
#[test]
fn insert_triggers_change_or_drop_a_row_that_moves() {
    for key in ["", ", FOREIGN KEY (m) REFERENCES r (id)"] {
        for on in ["v", "v2"] {
            let db = EmbeddedDatabase::new_in_memory().unwrap();
            run_all(
                &db,
                &[
                    "CREATE TABLE r (id INT PRIMARY KEY)",
                    "INSERT INTO r VALUES (7)",
                    &format!("CREATE TABLE v (id INT, k INT, n INT, m INT{key}) PARTITION BY RANGE (k)"),
                    "CREATE TABLE v1 PARTITION OF v FOR VALUES FROM (0) TO (10)",
                    "CREATE TABLE v2 PARTITION OF v FOR VALUES FROM (10) TO (30) PARTITION BY RANGE (k)",
                    "CREATE TABLE v2a PARTITION OF v2 FOR VALUES FROM (10) TO (20)",
                    "CREATE TABLE v2b PARTITION OF v2 FOR VALUES FROM (20) TO (30)",
                    "INSERT INTO v VALUES (1, 1, 0, 7), (2, 2, 0, 7), (3, 3, 0, 7)",
                    "CREATE FUNCTION more() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                     IF NEW.id = 2 THEN RETURN NULL; END IF; NEW.n := NEW.n + 1; RETURN NEW; END $$",
                    &format!("CREATE TRIGGER more BEFORE INSERT ON {on} FOR EACH ROW EXECUTE FUNCTION more()"),
                ],
            );
            let returned = db.query("UPDATE v SET k = k + 18 RETURNING n", &[]).unwrap();
            assert_eq!(returned.len(), 2, "{on} {key}");
            assert!(returned.iter().all(|row| text_of(&row.values[0]) == "1"), "{on} {key}");
            assert_eq!(
                all(&db, "SELECT * FROM v ORDER BY id"),
                ["1,19,1,7", "3,21,1,7"],
                "{on} {key}"
            );
        }
    }
}

/// As in PostgreSQL: the partition has been chosen when its own trigger fires.
#[test]
fn a_trigger_of_the_partition_does_not_send_a_moved_row_elsewhere() {
    let db = changed_by_a_trigger("BEFORE INSERT ON y2", "(8, 8, 0)", "NEW.k := 1;");
    assert!(db.execute("UPDATE y SET k = 15").is_err());
    assert_eq!(all(&db, "SELECT * FROM y1"), ["8,8,0"]);
}

/// The rows that a foreign key takes along are not among those a statement trigger of the
/// table is shown, however many partitions the statement runs on.
#[test]
fn rows_of_a_cascade_are_not_in_the_old_table() {
    for ids in ["id = 1", "id IN (1, 11)"] {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        run_all(
            &db,
            &[
                "CREATE TABLE seen (n INT)",
                "CREATE TABLE p (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id)",
                "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)",
                "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)",
                "CREATE TABLE c (cid INT PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE CASCADE)",
                "INSERT INTO p VALUES (1, 1)",
                "INSERT INTO c VALUES (1, 1), (2, 1), (3, 1)",
                "CREATE FUNCTION nothing() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
                "CREATE FUNCTION counts() RETURNS trigger LANGUAGE plpgsql AS \
                 $$ BEGIN INSERT INTO seen SELECT count(*) FROM o; RETURN NULL; END $$",
                "CREATE TRIGGER c_row AFTER DELETE ON c FOR EACH ROW EXECUTE FUNCTION nothing()",
                "CREATE TRIGGER p_all AFTER DELETE ON p REFERENCING OLD TABLE AS o FOR EACH STATEMENT EXECUTE FUNCTION counts()",
            ],
        );
        db.execute(&format!("DELETE FROM p WHERE {ids}")).unwrap();
        assert_eq!(ints(&db, "SELECT n FROM seen"), vec![1], "{ids}");
        assert_eq!(ints(&db, "SELECT count(*) FROM c"), vec![0], "{ids}");
    }
}
