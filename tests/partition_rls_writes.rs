//! Wave P2 (Gap E): Row-level security write policies through a partitioned parent.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use heliosdb_nano::session::{IsolationLevel, SessionId};
use heliosdb_nano::{EmbeddedDatabase, Value};

fn ints(db: &EmbeddedDatabase, sess: SessionId, sql: &str) -> Vec<i64> {
    db.query_params_for_session(sess, sql, &[])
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
fn rls_write_policies_on_partitioned_parent_enforce_insert_update_delete_and_ignore_child_policies() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE app_user LOGIN").unwrap();
    db.execute("CREATE TABLE items (id INT NOT NULL, tenant TEXT NOT NULL, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE items_1 PARTITION OF items FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE items_2 PARTITION OF items FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON items, items_1, items_2 TO app_user")
        .unwrap();

    // Parent policies allow only tenant = 'a'.
    db.execute("ALTER TABLE items ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY p_sel ON items FOR SELECT USING (tenant = 'a')")
        .unwrap();
    db.execute("CREATE POLICY p_ins ON items FOR INSERT WITH CHECK (tenant = 'a')")
        .unwrap();
    db.execute("CREATE POLICY p_upd ON items FOR UPDATE USING (tenant = 'a') WITH CHECK (tenant = 'a')")
        .unwrap();
    db.execute("CREATE POLICY p_del ON items FOR DELETE USING (tenant = 'a')")
        .unwrap();

    // Child has a restrictive policy that must be IGNORED when writing through parent.
    db.execute("ALTER TABLE items_1 ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY c_deny ON items_1 FOR ALL USING (false) WITH CHECK (false)")
        .unwrap();

    // Seed both tenants as owner (bypasses RLS).
    db.execute("INSERT INTO items VALUES (1, 'a', 10), (2, 'b', 20), (11, 'a', 30)")
        .unwrap();

    let sess = db.create_session("rls_part", IsolationLevel::ReadCommitted).unwrap();
    db.execute_for_session(sess, "SET ROLE app_user").unwrap();

    // INSERT allowed tenant succeeds through parent (ignoring child's deny policy).
    db.execute_for_session(sess, "INSERT INTO items VALUES (3, 'a', 40)")
        .unwrap();
    // INSERT disallowed tenant fails with RLS violation.
    let err = db
        .execute_for_session(sess, "INSERT INTO items VALUES (4, 'b', 50)")
        .unwrap_err()
        .to_string();
    assert!(err.contains("row-level security"), "{err}");

    // UPDATE filters invisible rows silently; moving allowed row across partitions succeeds!
    assert_eq!(
        db.execute_for_session(sess, "UPDATE items SET id = 12, v = 99 WHERE id IN (1, 2)")
            .unwrap(),
        1
    );
    // Moving allowed row to disallowed tenant fails WITH CHECK and leaves row intact in items_1/items_2.
    let err = db
        .execute_for_session(sess, "UPDATE items SET tenant = 'b' WHERE id = 3")
        .unwrap_err()
        .to_string();
    assert!(err.contains("row-level security"), "{err}");
    assert_eq!(ints(&db, sess, "SELECT id FROM items ORDER BY id"), vec![3, 11, 12]);

    // DELETE removes only tenant 'a' rows.
    assert_eq!(
        db.execute_for_session(sess, "DELETE FROM items WHERE id IN (2, 3)")
            .unwrap(),
        1
    );
    let _ = sess;

    // Tenant 'b' row (id = 2) was untouched!
    let all = db
        .query("SELECT id FROM items ORDER BY id", &[])
        .unwrap()
        .into_iter()
        .map(|r| match r.values[0] {
            Value::Int4(i) => i,
            _ => panic!(),
        })
        .collect::<Vec<_>>();
    assert_eq!(all, vec![2, 11, 12]);
}

/// The policies of the table a statement names hold in partitions of partitions.
#[test]
fn policies_reach_the_partitions_of_partitions() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE ROLE app_user LOGIN",
        "CREATE TABLE items (id INT NOT NULL, region TEXT NOT NULL, tenant TEXT NOT NULL, v INT) \
         PARTITION BY LIST (region)",
        "CREATE TABLE items_eu PARTITION OF items FOR VALUES IN ('eu') PARTITION BY RANGE (id)",
        "CREATE TABLE items_eu_1 PARTITION OF items_eu FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE items_eu_2 PARTITION OF items_eu FOR VALUES FROM (10) TO (20)",
        "CREATE TABLE items_us PARTITION OF items FOR VALUES IN ('us')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON items, items_eu, items_eu_1, items_eu_2, items_us TO app_user",
        "ALTER TABLE items ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON items USING (tenant = 'a') WITH CHECK (tenant = 'a')",
        // Of no interest to a statement on items.
        "ALTER TABLE items_eu ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY nobody ON items_eu USING (false) WITH CHECK (false)",
        "INSERT INTO items VALUES (1, 'eu', 'a', 1), (2, 'eu', 'b', 2), (11, 'eu', 'a', 3), (12, 'eu', 'b', 4), \
         (3, 'us', 'a', 5), (4, 'us', 'b', 6)",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let sess = db.create_session("levels", IsolationLevel::ReadCommitted).unwrap();
    db.execute_for_session(sess, "SET ROLE app_user").unwrap();
    let run = |sql: &str| db.execute_for_session(sess, sql);
    let refused = |sql: &str| {
        let e = run(sql).expect_err(sql).to_string();
        assert!(e.contains("row-level security"), "{sql}: {e}");
    };
    assert_eq!(ints(&db, sess, "SELECT id FROM items ORDER BY id"), vec![1, 3, 11]);
    assert_eq!(run("INSERT INTO items VALUES (5, 'eu', 'a', 7)").unwrap(), 1);
    refused("INSERT INTO items VALUES (6, 'eu', 'b', 8)");
    refused("INSERT INTO items VALUES (6, 'us', 'b', 8)");
    assert_eq!(run("UPDATE items SET v = v + 100").unwrap(), 4);
    refused("UPDATE items SET tenant = 'b' WHERE id = 5");
    // From one partition to another, at both levels.
    assert_eq!(run("UPDATE items SET id = id + 13 WHERE id IN (5, 2)").unwrap(), 1);
    assert_eq!(run("UPDATE items SET region = 'us' WHERE id IN (11, 12)").unwrap(), 1);
    refused("UPDATE items SET region = 'us', tenant = 'b' WHERE id = 1");
    assert_eq!(run("DELETE FROM items WHERE id IN (1, 2, 4, 12)").unwrap(), 1);
    assert_eq!(ints(&db, sess, "SELECT id FROM items ORDER BY id"), vec![3, 11, 18]);

    // The rows of others are where and what they were.
    let others: Vec<Value> = db
        .query("SELECT id FROM items WHERE tenant = 'b' AND v < 100 ORDER BY id", &[])
        .unwrap()
        .into_iter()
        .map(|row| row.values[0].clone())
        .collect();
    assert_eq!(others, vec![Value::Int4(2), Value::Int4(4), Value::Int4(12)]);
}

// ---------------------------------------------------------------------
// What the engine does for a user has the rights of that user, or of the owner
// ---------------------------------------------------------------------

/// A database with the roles alice and bob, who may create tables, and a session of each.
fn with_users() -> (EmbeddedDatabase, SessionId, SessionId) {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for role in ["alice", "bob"] {
        db.execute(&format!("CREATE ROLE {role} LOGIN")).unwrap();
        db.execute(&format!("GRANT CREATE ON SCHEMA public TO {role}")).unwrap();
    }
    let session = |role: &str| {
        let session = db.create_session(role, IsolationLevel::ReadCommitted).unwrap();
        db.execute_for_session(session, &format!("SET ROLE {role}")).unwrap();
        session
    };
    let (alice, bob) = (session("alice"), session("bob"));
    (db, alice, bob)
}

fn run_as(db: &EmbeddedDatabase, session: SessionId, statements: &[&str]) {
    for sql in statements {
        db.execute_for_session(session, sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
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

#[test]
fn a_rule_that_a_cascade_reaches_has_no_rights_of_its_own() {
    let (db, alice, _) = with_users();
    run_all(&db, &["CREATE TABLE secret (x INT)", "INSERT INTO secret VALUES (42)"]);
    run_as(
        &db,
        alice,
        &[
            "CREATE TABLE mine (x INT)",
            "CREATE TABLE pa (id INT PRIMARY KEY)",
            "CREATE TABLE kid (id INT REFERENCES pa(id) ON UPDATE CASCADE) PARTITION BY RANGE (id)",
            "CREATE TABLE kid1 PARTITION OF kid FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE kid2 PARTITION OF kid FOR VALUES FROM (10) TO (20)",
            "INSERT INTO pa VALUES (1)",
            "INSERT INTO kid VALUES (1)",
            "CREATE RULE r AS ON INSERT TO kid2 DO ALSO INSERT INTO mine SELECT x FROM secret",
            "CREATE RULE s AS ON INSERT TO kid1 DO ALSO DELETE FROM secret",
        ],
    );
    // Whether the rule is applied or not, it does nothing alice may not do.
    for id in [11, 1] {
        let _ = db.execute_for_session(alice, &format!("UPDATE pa SET id = {id}"));
    }
    assert_eq!(ints(&db, alice, "SELECT count(*) FROM mine"), vec![0]);
    assert_eq!(all(&db, "SELECT x FROM secret"), vec!["42"]);
    assert_eq!(all(&db, "SELECT pa.id - kid.id FROM pa, kid"), vec!["0"]);
}

#[test]
fn rules_of_a_partition_are_for_statements_that_name_it() {
    let (db, alice, _) = with_users();
    run_all(
        &db,
        &[
            "CREATE TABLE o (id INT, who TEXT)",
            "INSERT INTO o VALUES (1, 'alice'), (2, 'bob')",
            "ALTER TABLE o ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY po ON o USING (who = current_user)",
            "GRANT ALL ON o TO alice",
        ],
    );
    run_as(
        &db,
        alice,
        &[
            "CREATE TABLE t (id INT, r TEXT) PARTITION BY LIST (r)",
            "CREATE TABLE ta PARTITION OF t FOR VALUES IN ('a')",
            "CREATE TABLE tb PARTITION OF t FOR VALUES IN ('b')",
            "CREATE RULE r1 AS ON INSERT TO ta DO ALSO DELETE FROM o",
            "CREATE RULE r2 AS ON INSERT TO tb DO ALSO INSERT INTO o VALUES (9, 'bob')",
        ],
    );
    let e = db.execute_for_session(alice, "INSERT INTO tb VALUES (1, 'b')");
    assert!(e.unwrap_err().to_string().contains("row-level security"));
    run_as(
        &db,
        alice,
        &["INSERT INTO t VALUES (1, 'b')", "INSERT INTO t VALUES (2, 'a')"],
    );
    assert_eq!(all(&db, "SELECT id FROM o ORDER BY id"), vec!["1", "2"]);

    // Nor does one keep a row from arriving that comes from another partition.
    run_as(
        &db,
        alice,
        &[
            "CREATE RULE r3 AS ON INSERT TO tb DO INSTEAD NOTHING",
            "UPDATE t SET r = 'b' WHERE id = 2",
        ],
    );
    assert_eq!(all(&db, "SELECT id, r FROM t ORDER BY id"), vec!["1,b", "2,b"]);
}

#[test]
fn what_the_engine_creates_belongs_to_the_owner() {
    let (db, alice, bob) = with_users();
    // Below a partition that is itself made by an INSERT.
    run_as(
        &db,
        alice,
        &[
            "CREATE TABLE tv (t INT, v VECTOR(2)) PARTITION BY LIST (t) AUTOMATIC \
             SUBPARTITION BY VECTOR (v USING l2, CLUSTERS 2)",
            "INSERT INTO tv VALUES (1, '[1,2]')",
            // Written the way of MySQL.
            "CREATE TABLE m (id INT PRIMARY KEY, r TEXT) PARTITION BY HASH (id) PARTITIONS 2",
            "INSERT INTO m VALUES (1, 'a'), (2, 'b')",
            "CREATE TABLE ms (id INT, y INT) PARTITION BY RANGE (y) SUBPARTITION BY HASH (id) SUBPARTITIONS 2 \
             (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN MAXVALUE)",
            "INSERT INTO ms VALUES (1, 1), (2, 50)",
            "TRUNCATE m",
        ],
    );
    let names = "SELECT c.relname FROM pg_partition_tree('$t') t JOIN pg_class c ON c.oid = t.relid ORDER BY 1";
    for (table, members) in [("tv", 4), ("m", 3), ("ms", 7)] {
        let members_now = all(&db, &names.replace("$t", table));
        assert_eq!(members_now.len(), members, "{members_now:?}");
        for name in members_now {
            let right = |role: &str| {
                all(
                    &db,
                    &format!("SELECT has_table_privilege('{role}', '{name}', 'TRUNCATE')"),
                )
            };
            assert_eq!(
                (right("alice"), right("bob")),
                (vec!["true".into()], vec!["false".into()]),
                "{name}"
            );
        }
    }

    // An owner who may not create tables himself, and one whose table others follow.
    run_all(
        &db,
        &[
            "CREATE ROLE carol LOGIN",
            "CREATE TABLE al (id INT, k TEXT) PARTITION BY LIST (k) AUTOMATIC",
            "ALTER TABLE al OWNER TO carol",
        ],
    );
    let carol = db.create_session("carol", IsolationLevel::ReadCommitted).unwrap();
    run_as(&db, carol, &["SET ROLE carol", "INSERT INTO al VALUES (1, 'x')"]);
    run_as(
        &db,
        alice,
        &[
            "CREATE TABLE d (id INT PRIMARY KEY, r TEXT) PARTITION BY RANGE (id)",
            "CREATE TABLE da PARTITION OF d FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE db PARTITION OF d FOR VALUES FROM (10) TO (20)",
            "GRANT REFERENCES, SELECT ON d TO bob",
            // So that no key of its own is needed.
            "INSERT INTO d VALUES (1, 'a')",
        ],
    );
    run_as(
        &db,
        bob,
        &[
            "CREATE TABLE ch (k INT PRIMARY KEY, id INT NOT NULL, CONSTRAINT fk FOREIGN KEY (id) REFERENCES d(id)) \
             PARTITION BY REFERENCE (fk)",
            "INSERT INTO ch VALUES (1, 1)",
        ],
    );
    run_as(&db, alice, &["ALTER TABLE d DETACH PARTITION db"]);
    assert_eq!(all(&db, &names.replace("$t", "ch")).len(), 2);
    assert!(db.execute_for_session(alice, "DROP TABLE ch").is_err());
}

#[test]
fn an_index_is_renamed_and_attached_by_its_owner() {
    let (db, alice, bob) = with_users();
    run_as(
        &db,
        alice,
        &[
            "CREATE TABLE pp (id INT, k TEXT) PARTITION BY RANGE (id)",
            "CREATE TABLE pp1 PARTITION OF pp FOR VALUES FROM (0) TO (10)",
            "CREATE INDEX ppi ON pp (k)",
            "CREATE TABLE pl (id INT, k TEXT)",
            "CREATE INDEX pli ON pl (k)",
        ],
    );
    for sql in [
        "ALTER INDEX ppi RENAME TO x1",
        "ALTER INDEX pli RENAME TO x2",
        "ALTER INDEX ppi ATTACH PARTITION pp1_ppi",
    ] {
        let e = db.execute_for_session(bob, sql).expect_err(sql).to_string();
        assert!(e.contains("must be owner"), "{sql}: {e}");
    }
    run_as(
        &db,
        alice,
        &["ALTER INDEX ppi RENAME TO x1", "ALTER INDEX pli RENAME TO x2"],
    );
}

#[test]
fn a_moved_row_is_judged_as_an_update() {
    let (db, alice, _) = with_users();
    run_all(
        &db,
        &[
            "CREATE TABLE t (id INT NOT NULL, region TEXT NOT NULL, tenant TEXT, PRIMARY KEY (id, region)) \
             PARTITION BY LIST (region)",
            "CREATE TABLE ta PARTITION OF t FOR VALUES IN ('a')",
            "CREATE TABLE tb PARTITION OF t FOR VALUES IN ('b')",
            "INSERT INTO t VALUES (1, 'a', 'alice'), (2, 'a', 'alice')",
            "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY s ON t FOR SELECT USING (true)",
            "CREATE POLICY u ON t FOR UPDATE USING (tenant = 'alice') WITH CHECK (tenant <> 'carol')",
            "CREATE POLICY i ON t FOR INSERT WITH CHECK (region = 'a')",
            "GRANT ALL ON t, ta, tb TO alice",
        ],
    );
    let upsert = "INSERT INTO t VALUES (1, 'a', 'x') ON CONFLICT (id, region) DO UPDATE SET region = 'b'";
    let e = db.execute_for_session(alice, &format!("{upsert}, tenant = 'carol'"));
    assert!(e.unwrap_err().to_string().contains("row-level security"));
    run_as(&db, alice, &[upsert, "UPDATE t SET region = 'b' WHERE id = 2"]);
    assert_eq!(all(&db, "SELECT id, region FROM t ORDER BY id"), vec!["1,b", "2,b"]);
}
