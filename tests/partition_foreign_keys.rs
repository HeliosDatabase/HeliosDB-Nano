//! Wave P3 (Gap F): Foreign keys declared on and referencing partitioned tables,
//! inheritance/lifecycle across CREATE/ATTACH/ADD/DROP/DETACH, cross-partition move
//! FK invariant (UPDATE & ON CONFLICT DO UPDATE), ON UPDATE CASCADE moving a
//! partitioned child, TRUNCATE RESTRICT/CASCADE, and DETACH inbound FK checks.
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

fn count(db: &EmbeddedDatabase, table: &str) -> i64 {
    ints(db, &format!("SELECT count(*) FROM {table}"))[0]
}

#[test]
fn outbound_fk_inherited_attached_added_dropped_and_detached() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE orgs (org_id INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO orgs VALUES (1), (2)").unwrap();

    db.execute(
        "CREATE TABLE docs (id INT NOT NULL, org_id INT, \
         CONSTRAINT docs_org_fk FOREIGN KEY (org_id) REFERENCES orgs (org_id)) \
         PARTITION BY RANGE (id)",
    )
    .unwrap();
    db.execute("CREATE TABLE docs_1 PARTITION OF docs FOR VALUES FROM (0) TO (10)")
        .unwrap();

    // Inherited FK enforced on child inserts through parent and directly.
    db.execute("INSERT INTO docs VALUES (1, 1), (2, NULL)").unwrap();
    let err = db.execute("INSERT INTO docs VALUES (3, 999)").unwrap_err().to_string();
    assert!(
        err.to_lowercase().contains("foreign key"),
        "expected FK violation, got: {err}"
    );
    let err = db.execute("INSERT INTO docs_1 VALUES (4, 999)").unwrap_err().to_string();
    assert!(
        err.to_lowercase().contains("foreign key"),
        "expected direct child FK violation, got: {err}"
    );

    // Dropping an inherited FK directly on a partition is refused (42809).
    let err = db
        .execute("ALTER TABLE docs_1 DROP CONSTRAINT docs_org_fk")
        .unwrap_err()
        .to_string();
    assert_eq!(
        heliosdb_nano::sql::partition::sqlstate_for_message(&err),
        Some("42809"),
        "expected 42809, got: {err}"
    );

    // ATTACH with violating rows fails.
    db.execute("CREATE TABLE docs_bad (id INT NOT NULL, org_id INT)")
        .unwrap();
    db.execute("INSERT INTO docs_bad VALUES (11, 777)").unwrap();
    let err = db
        .execute("ALTER TABLE docs ATTACH PARTITION docs_bad FOR VALUES FROM (10) TO (20)")
        .unwrap_err()
        .to_string();
    assert!(
        err.to_lowercase().contains("foreign key"),
        "expected ATTACH FK violation, got: {err}"
    );

    // ATTACH with valid rows + standalone FK keeps standalone FK and inherits parent FK.
    db.execute("CREATE TABLE teams (tid INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO teams VALUES (10)").unwrap();
    db.execute(
        "CREATE TABLE docs_2 (id INT NOT NULL, org_id INT, \
         CONSTRAINT docs_2_standalone FOREIGN KEY (org_id) REFERENCES orgs (org_id))",
    )
    .unwrap();
    db.execute("INSERT INTO docs_2 VALUES (12, 2)").unwrap();
    db.execute("ALTER TABLE docs ATTACH PARTITION docs_2 FOR VALUES FROM (10) TO (20)")
        .unwrap();
    assert_eq!(count(&db, "docs"), 3);

    // Add second FK on parent (validating existing rows, failing first if bad, then succeeding).
    db.execute("CREATE TABLE extra_ref (eid INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO extra_ref VALUES (1)").unwrap();
    let err = db
        .execute(
            "ALTER TABLE docs ADD CONSTRAINT docs_extra_fk \
             FOREIGN KEY (org_id) REFERENCES extra_ref (eid)",
        )
        .unwrap_err()
        .to_string();
    assert!(
        err.to_lowercase().contains("foreign key"),
        "expected ADD CONSTRAINT FK violation on existing org_id=2, got: {err}"
    );
    db.execute("INSERT INTO extra_ref VALUES (2)").unwrap();
    db.execute(
        "ALTER TABLE docs ADD CONSTRAINT docs_extra_fk \
         FOREIGN KEY (org_id) REFERENCES extra_ref (eid)",
    )
    .unwrap();
    let err = db.execute("INSERT INTO extra_ref VALUES (3)").err();
    assert!(err.is_none());
    db.execute("DELETE FROM extra_ref WHERE eid = 3").unwrap();
    let err = db.execute("DELETE FROM extra_ref WHERE eid = 1").unwrap_err().to_string();
    assert!(
        err.to_lowercase().contains("foreign key"),
        "expected RESTRICT on extra_ref delete, got: {err}"
    );

    // Parent DROP CONSTRAINT cascades to partitions; DETACH leaves child FKs as standalone.
    db.execute("ALTER TABLE docs DROP CONSTRAINT docs_extra_fk").unwrap();
    db.execute("DELETE FROM extra_ref WHERE eid = 1").unwrap();
    db.execute("ALTER TABLE docs DETACH PARTITION docs_1").unwrap();
    let err = db.execute("INSERT INTO docs_1 VALUES (5, 888)").unwrap_err().to_string();
    assert!(
        err.to_lowercase().contains("foreign key"),
        "detached partition should keep standalone FK, got: {err}"
    );
    // Once detached, dropping that FK directly on docs_1 is allowed.
    db.execute("ALTER TABLE docs_1 DROP CONSTRAINT docs_org_fk").unwrap();
    db.execute("INSERT INTO docs_1 VALUES (5, 888)").unwrap();
}

#[test]
fn inbound_fk_referencing_single_and_multilevel_partitioned_table() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute(
        "CREATE TABLE p (id INT NOT NULL, grp INT NOT NULL, PRIMARY KEY (id, grp)) \
         PARTITION BY RANGE (id)",
    )
    .unwrap();
    db.execute("CREATE TABLE p_1 PARTITION OF p FOR VALUES FROM (0) TO (10) PARTITION BY LIST (grp)")
        .unwrap();
    db.execute("CREATE TABLE p_1_a PARTITION OF p_1 FOR VALUES IN (1)")
        .unwrap();
    db.execute("CREATE TABLE p_1_b PARTITION OF p_1 FOR VALUES IN (2)")
        .unwrap();
    db.execute("CREATE TABLE p_2 PARTITION OF p FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute(
        "CREATE TABLE refs (rid INT PRIMARY KEY, pid INT, pgrp INT, \
         FOREIGN KEY (pid, pgrp) REFERENCES p (id, grp) ON DELETE RESTRICT)",
    )
    .unwrap();
    db.execute(
        "CREATE TABLE casc (cid INT PRIMARY KEY, pid INT, pgrp INT, \
         FOREIGN KEY (pid, pgrp) REFERENCES p (id, grp) ON DELETE CASCADE)",
    )
    .unwrap();

    db.execute("INSERT INTO p VALUES (1, 1), (2, 2), (11, 1)").unwrap();
    db.execute("INSERT INTO refs VALUES (100, 1, 1)").unwrap();
    db.execute("INSERT INTO casc VALUES (200, 2, 2), (201, 11, 1)").unwrap();

    let err = db.execute("INSERT INTO refs VALUES (101, 99, 1)").unwrap_err().to_string();
    assert!(
        err.to_lowercase().contains("foreign key"),
        "expected missing partitioned parent FK violation, got: {err}"
    );

    // Deleting referenced row via parent or directly via leaf is refused.
    let err = db.execute("DELETE FROM p WHERE id = 1").unwrap_err().to_string();
    assert!(
        err.to_lowercase().contains("foreign key"),
        "expected RESTRICT deleting p(1), got: {err}"
    );
    let err = db.execute("DELETE FROM p_1_a WHERE id = 1").unwrap_err().to_string();
    assert!(
        err.to_lowercase().contains("foreign key"),
        "expected RESTRICT deleting leaf p_1_a(1), got: {err}"
    );

    // Deleting row referenced by ON DELETE CASCADE child removes child rows.
    db.execute("DELETE FROM p WHERE id = 2").unwrap();
    assert_eq!(ints(&db, "SELECT cid FROM casc ORDER BY cid"), vec![201]);
    db.execute("DELETE FROM p_2 WHERE id = 11").unwrap();
    assert_eq!(count(&db, "casc"), 0);
}

#[test]
fn inbound_fk_composite_key_and_set_null() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute(
        "CREATE TABLE cp (tenant INT NOT NULL, id INT NOT NULL, v TEXT, PRIMARY KEY (tenant, id)) \
         PARTITION BY RANGE (tenant)",
    )
    .unwrap();
    db.execute("CREATE TABLE cp_1 PARTITION OF cp FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE cp_2 PARTITION OF cp FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute(
        "CREATE TABLE cc (cid INT PRIMARY KEY, tenant INT, pid INT, \
         FOREIGN KEY (tenant, pid) REFERENCES cp (tenant, id) ON DELETE SET NULL)",
    )
    .unwrap();
    db.execute("INSERT INTO cp VALUES (1, 10, 'a'), (12, 20, 'b')").unwrap();
    db.execute("INSERT INTO cc VALUES (1, 1, 10), (2, 12, 20)").unwrap();
    let err = db.execute("INSERT INTO cc VALUES (3, 1, 99)").unwrap_err().to_string();
    assert!(err.to_lowercase().contains("foreign key"), "{err}");

    db.execute("DELETE FROM cp WHERE tenant = 12 AND id = 20").unwrap();
    let row = db
        .query("SELECT tenant, pid FROM cc WHERE cid = 2", &[])
        .unwrap();
    assert_eq!(row[0].values, vec![Value::Null, Value::Null]);
}

#[test]
fn cross_partition_update_and_upsert_do_not_trigger_on_delete_cascade() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute(
        "CREATE TABLE p (id INT NOT NULL, grp INT NOT NULL, PRIMARY KEY (id, grp)) \
         PARTITION BY RANGE (grp)",
    )
    .unwrap();
    db.execute("CREATE TABLE p_low PARTITION OF p FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE p_high PARTITION OF p FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute(
        "CREATE TABLE child_del (cid INT PRIMARY KEY, pid INT NOT NULL, pgrp INT NOT NULL, \
         FOREIGN KEY (pid, pgrp) REFERENCES p (id, grp) ON DELETE CASCADE ON UPDATE CASCADE)",
    )
    .unwrap();
    db.execute("INSERT INTO p VALUES (1, 5)").unwrap();
    db.execute("INSERT INTO child_del VALUES (10, 1, 5)").unwrap();

    // Moving p(1,5) -> p(1,15) (p_low -> p_high) MUST NOT fire ON DELETE CASCADE;
    // ON UPDATE CASCADE updates child_del.pgrp to 15 and keeps cid=10 alive.
    db.execute("UPDATE p SET grp = 15 WHERE id = 1").unwrap();
    assert_eq!(count(&db, "p_low"), 0);
    assert_eq!(count(&db, "p_high"), 1);
    assert_eq!(ints(&db, "SELECT cid FROM child_del"), vec![10]);
    assert_eq!(ints(&db, "SELECT pgrp FROM child_del WHERE cid = 10"), vec![15]);

    // Same for ON CONFLICT DO UPDATE moving across partitions (using an id-keyed parent
    // where PK == partition key so ON CONFLICT (id) arbitrates cleanly).
    db.execute("CREATE TABLE pu (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE pu_low PARTITION OF pu FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE pu_high PARTITION OF pu FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute(
        "CREATE TABLE pu_ch (cid INT PRIMARY KEY, pid INT NOT NULL, \
         FOREIGN KEY (pid) REFERENCES pu (id) ON DELETE CASCADE ON UPDATE CASCADE)",
    )
    .unwrap();
    db.execute("INSERT INTO pu VALUES (15, 1)").unwrap();
    db.execute("INSERT INTO pu_ch VALUES (20, 15)").unwrap();
    db.execute(
        "INSERT INTO pu (id, v) VALUES (15, 2) ON CONFLICT (id) DO UPDATE SET id = 3, v = 2",
    )
    .unwrap();
    assert_eq!(count(&db, "pu_low"), 1);
    assert_eq!(count(&db, "pu_high"), 0);
    assert_eq!(ints(&db, "SELECT pid FROM pu_ch WHERE cid = 20"), vec![3]);
}

#[test]
fn cross_partition_update_runs_on_update_cascade_and_moves_partitioned_child() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE p (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE p_1 PARTITION OF p FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE p_2 PARTITION OF p FOR VALUES FROM (10) TO (20)")
        .unwrap();

    db.execute(
        "CREATE TABLE ch (cid INT NOT NULL, pid INT NOT NULL, PRIMARY KEY (cid, pid), \
         FOREIGN KEY (pid) REFERENCES p (id) ON UPDATE CASCADE ON DELETE CASCADE) \
         PARTITION BY RANGE (pid)",
    )
    .unwrap();
    db.execute("CREATE TABLE ch_1 PARTITION OF ch FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE ch_2 PARTITION OF ch FOR VALUES FROM (10) TO (20)")
        .unwrap();

    db.execute("INSERT INTO p VALUES (1, 100)").unwrap();
    db.execute("INSERT INTO ch VALUES (50, 1)").unwrap();

    // Update parent PK across partitions: child row stays alive and moves ch_1 -> ch_2.
    db.execute("UPDATE p SET id = 15 WHERE id = 1").unwrap();
    assert_eq!(count(&db, "p_1"), 0);
    assert_eq!(count(&db, "p_2"), 1);
    assert_eq!(count(&db, "ch_1"), 0);
    assert_eq!(count(&db, "ch_2"), 1);
    assert_eq!(ints(&db, "SELECT pid FROM ch WHERE cid = 50"), vec![15]);
}

#[test]
fn cross_partition_update_enforces_on_update_restrict() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE p (id INT PRIMARY KEY) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE p_1 PARTITION OF p FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE p_2 PARTITION OF p FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute(
        "CREATE TABLE ch (cid INT PRIMARY KEY, pid INT NOT NULL, \
         FOREIGN KEY (pid) REFERENCES p (id) ON UPDATE RESTRICT)",
    )
    .unwrap();
    db.execute("INSERT INTO p VALUES (1)").unwrap();
    db.execute("INSERT INTO ch VALUES (10, 1)").unwrap();

    let err = db.execute("UPDATE p SET id = 12 WHERE id = 1").unwrap_err().to_string();
    assert!(
        err.to_lowercase().contains("foreign key"),
        "expected ON UPDATE RESTRICT on cross-partition move, got: {err}"
    );
    assert_eq!(ints(&db, "SELECT id FROM p"), vec![1]);
}

#[test]
fn self_referencing_partitioned_table_and_truncate_and_detach_fk_guard() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute(
        "CREATE TABLE nodes (id INT PRIMARY KEY, parent_id INT, \
         FOREIGN KEY (parent_id) REFERENCES nodes (id)) \
         PARTITION BY RANGE (id)",
    )
    .unwrap();
    db.execute("CREATE TABLE nodes_1 PARTITION OF nodes FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE nodes_2 PARTITION OF nodes FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO nodes VALUES (1, NULL), (12, 1)").unwrap();

    let err = db.execute("INSERT INTO nodes VALUES (13, 99)").unwrap_err().to_string();
    assert!(err.to_lowercase().contains("foreign key"), "{err}");

    // DETACH nodes_1 is refused while nodes_2(12) references nodes_1(1).
    let err = db
        .execute("ALTER TABLE nodes DETACH PARTITION nodes_1")
        .unwrap_err()
        .to_string();
    assert!(
        err.to_lowercase().contains("foreign key"),
        "expected detach refusal due to inbound FK, got: {err}"
    );

    // Non-partitioned external referrer blocks plain TRUNCATE, succeeds with CASCADE.
    db.execute("CREATE TABLE tags (tid INT PRIMARY KEY, nid INT REFERENCES nodes (id))")
        .unwrap();
    db.execute("INSERT INTO tags VALUES (1, 1)").unwrap();
    let err = db.execute("TRUNCATE nodes").unwrap_err().to_string();
    assert!(
        err.to_lowercase().contains("foreign key"),
        "expected TRUNCATE RESTRICT refusal, got: {err}"
    );
    db.execute("TRUNCATE nodes CASCADE").unwrap();
    assert_eq!(count(&db, "nodes"), 0);
    assert_eq!(count(&db, "tags"), 0);

    // Self-referencing partitioned table with no external referrer truncates cleanly.
    db.execute("DROP TABLE tags").unwrap();
    db.execute("INSERT INTO nodes VALUES (2, NULL), (14, 2)").unwrap();
    db.execute("TRUNCATE nodes").unwrap();
    assert_eq!(count(&db, "nodes"), 0);
}

#[test]
fn a_branch_merges_children_of_a_partitioned_parent() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE orders (id INT PRIMARY KEY, note TEXT) PARTITION BY RANGE (id)",
        "CREATE TABLE orders_1 PARTITION OF orders FOR VALUES FROM (0) TO (100)",
        "CREATE TABLE orders_2 PARTITION OF orders FOR VALUES FROM (100) TO (200)",
        "CREATE TABLE lines (id INT PRIMARY KEY, order_id INT REFERENCES orders(id))",
        "INSERT INTO orders VALUES (1, 'a'), (101, 'b'), (102, 'c')",
        "INSERT INTO lines VALUES (1, 1), (2, 101)",
        "CREATE BRANCH work",
        "USE BRANCH work",
        "INSERT INTO orders VALUES (103, 'new')",
        "INSERT INTO lines VALUES (3, 102), (4, 103), (5, NULL)",
        "UPDATE lines SET order_id = 101 WHERE id = 1",
        "DELETE FROM orders WHERE id = 1",
        "USE BRANCH main",
        "MERGE BRANCH work INTO main",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(ints(&db, "SELECT id FROM orders ORDER BY id"), vec![101, 102, 103]);
    assert_eq!(
        ints(&db, "SELECT id FROM lines WHERE order_id > 0 ORDER BY id"),
        vec![1, 2, 3, 4]
    );

    // A parent that main deleted meanwhile, and one that the branch deletes while main adds a child.
    for (branch, on_branch, on_main) in [
        (
            "gone",
            "INSERT INTO lines VALUES (9, 103)",
            "DELETE FROM lines WHERE id = 4; DELETE FROM orders WHERE id = 103",
        ),
        (
            "needed",
            "DELETE FROM lines WHERE id = 3; DELETE FROM orders WHERE id = 102",
            "INSERT INTO lines VALUES (8, 102)",
        ),
    ] {
        db.execute(&format!("CREATE BRANCH {branch}")).unwrap();
        db.execute(&format!("USE BRANCH {branch}")).unwrap();
        for sql in on_branch.split("; ") {
            db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        db.execute("USE BRANCH main").unwrap();
        for sql in on_main.split("; ") {
            db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        let before = (
            ints(&db, "SELECT id FROM orders ORDER BY id"),
            ints(&db, "SELECT id FROM lines ORDER BY id"),
        );
        let e = db
            .execute(&format!("MERGE BRANCH {branch} INTO main"))
            .unwrap_err()
            .to_string();
        assert!(e.to_lowercase().contains("foreign key"), "{branch}: {e}");
        let after = (
            ints(&db, "SELECT id FROM orders ORDER BY id"),
            ints(&db, "SELECT id FROM lines ORDER BY id"),
        );
        assert_eq!(before, after, "{branch}: a refused merge changes nothing");
    }
}

#[test]
fn a_key_of_the_parent_is_altered_there() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE d (id INT PRIMARY KEY) PARTITION BY RANGE (id)",
        "CREATE TABLE da PARTITION OF d FOR VALUES FROM (0) TO (10)",
        "INSERT INTO d VALUES (2)",
        "CREATE TABLE ch (k INT PRIMARY KEY, id INT NOT NULL, CONSTRAINT fkc FOREIGN KEY (id) REFERENCES d(id)) \
         PARTITION BY REFERENCE (fkc)",
        "INSERT INTO ch VALUES (1, 2)",
        "CREATE TABLE o (k INT, id INT, CONSTRAINT fko FOREIGN KEY (id) REFERENCES d(id)) PARTITION BY RANGE (k)",
        "CREATE TABLE o_1 PARTITION OF o FOR VALUES FROM (0) TO (10)",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for sql in [
        "ALTER TABLE ch_ref_da ALTER CONSTRAINT fkc NOT ENFORCED",
        "ALTER TABLE o_1 ALTER CONSTRAINT fko NOT ENFORCED",
    ] {
        let e = db.execute(sql).expect_err(sql).to_string();
        assert!(e.contains("Alter the constraint there"), "{sql}: {e}");
    }
    assert!(db.execute("DELETE FROM d WHERE id = 2").is_err());
    db.execute("ALTER TABLE o ALTER CONSTRAINT fko NOT ENFORCED").unwrap();
    db.execute("INSERT INTO o VALUES (1, 99)").unwrap();
}

/// What an SQL dump does: the rows are there before the foreign key is.
#[test]
fn a_foreign_key_of_two_columns_to_a_partitioned_table_is_added_to_rows() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let run = |sql: &str| db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let refused = |sql: &str| {
        let e = db.execute(sql).expect_err(sql).to_string();
        assert!(e.contains("violat"), "{sql}: {e}");
    };
    for sql in [
        "CREATE TABLE ev (id INT, d INT, PRIMARY KEY (id, d)) PARTITION BY RANGE (d)",
        "CREATE TABLE ev_a PARTITION OF ev FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE ev_b PARTITION OF ev FOR VALUES FROM (10) TO (20) PARTITION BY LIST (d)",
        "CREATE TABLE ev_b1 PARTITION OF ev_b FOR VALUES IN (11)",
        "INSERT INTO ev VALUES (1, 1), (2, 11)",
        // BIGINT refers to INT.
        "CREATE TABLE line (n INT PRIMARY KEY, eid BIGINT, ed BIGINT)",
        "INSERT INTO line VALUES (1, 1, 1), (2, 2, 11), (3, NULL, 7)",
        "ALTER TABLE line ADD CONSTRAINT lf FOREIGN KEY (eid, ed) REFERENCES ev (id, d)",
    ] {
        run(sql);
    }
    refused("INSERT INTO line VALUES (4, 9, 9)");
    // A row without its key is still found.
    run("CREATE TABLE lost (eid INT, ed INT)");
    run("INSERT INTO lost VALUES (1, 1), (1, 11)");
    refused("ALTER TABLE lost ADD CONSTRAINT xf FOREIGN KEY (eid, ed) REFERENCES ev (id, d)");
    // A partitioned table that refers to itself.
    for sql in [
        "CREATE TABLE tree (id INT, d INT, up INT, upd INT, PRIMARY KEY (id, d)) PARTITION BY RANGE (d)",
        "CREATE TABLE tree_a PARTITION OF tree FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE tree_b PARTITION OF tree FOR VALUES FROM (10) TO (20)",
        "INSERT INTO tree VALUES (1, 1, NULL, NULL), (2, 11, 1, 1), (3, 1, 2, 11), (4, 1, 3, 1)",
        "ALTER TABLE tree ADD CONSTRAINT tf FOREIGN KEY (up, upd) REFERENCES tree (id, d)",
    ] {
        run(sql);
    }
    refused("INSERT INTO tree VALUES (5, 1, 9, 9)");

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("d.sql");
    db.dump_sql(&path).unwrap();
    let script = std::fs::read_to_string(&path).unwrap();
    let loaded = EmbeddedDatabase::new_in_memory().unwrap();
    loaded
        .execute_sql_script(&script)
        .unwrap_or_else(|e| panic!("{e}\n----\n{script}"));
    assert_eq!((count(&loaded, "line"), count(&loaded, "tree")), (3, 4));
    for sql in [
        "INSERT INTO line VALUES (4, 9, 9)",
        "INSERT INTO tree VALUES (5, 1, 9, 9)",
    ] {
        assert!(loaded.execute(sql).is_err(), "{sql}");
    }
}

// ---- what holds once the whole statement is done ----

fn run_all(db: &EmbeddedDatabase, statements: &[&str]) {
    for sql in statements {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// Every value of the answer as text, one string for each row.
fn rows(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|row| {
            let cells: Vec<String> = row
                .values
                .iter()
                .map(|value| match value {
                    Value::Null => "-".to_string(),
                    Value::Int2(i) => i.to_string(),
                    Value::Int4(i) => i.to_string(),
                    Value::Int8(i) => i.to_string(),
                    Value::String(s) => s.clone(),
                    other => format!("{other:?}"),
                })
                .collect();
            cells.join(" ")
        })
        .collect()
}

/// `e` by RANGE (k) in [0, 10), [10, 20), [20, 30), whose rows point to rows of `e`.
fn self_referencing(on_update: &str) -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let create = format!(
        "CREATE TABLE e (id INT, k INT, m INT, mk INT, PRIMARY KEY (id, k), \
         FOREIGN KEY (m, mk) REFERENCES e (id, k) {on_update}) PARTITION BY RANGE (k)"
    );
    run_all(
        &db,
        &[
            &create,
            "CREATE TABLE e1 PARTITION OF e FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE e2 PARTITION OF e FOR VALUES FROM (10) TO (20)",
            "CREATE TABLE e3 PARTITION OF e FOR VALUES FROM (20) TO (30)",
        ],
    );
    db
}

/// The parent stays in its partition and the child leaves it.
#[test]
fn a_self_reference_that_holds_after_the_statement_is_accepted() {
    let db = self_referencing("");
    run_all(
        &db,
        &["INSERT INTO e VALUES (1, 1, NULL, NULL), (2, 7, 1, 1), (3, 8, 2, 7)"],
    );
    assert_eq!(db.execute("UPDATE e SET k = k + 5, mk = mk + 5").unwrap(), 3);
    assert_eq!(
        rows(&db, "SELECT * FROM e ORDER BY id"),
        ["1 6 - -", "2 12 1 6", "3 13 2 12"]
    );
}

/// The parent leaves its partition and the child stays.
#[test]
fn a_child_that_stays_may_follow_a_parent_that_leaves() {
    let db = self_referencing("");
    run_all(&db, &["INSERT INTO e VALUES (1, 8, NULL, NULL), (2, 1, 1, 8)"]);
    assert_eq!(db.execute("UPDATE e SET k = k + 5, mk = mk + 5").unwrap(), 2);
    assert_eq!(rows(&db, "SELECT * FROM e ORDER BY id"), ["1 13 - -", "2 6 1 13"]);
}

/// The key a child points to goes from one row to another in the same statement.
#[test]
fn a_referenced_key_may_pass_to_another_row() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE p (id INT, k INT, v TEXT, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)",
            "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)",
            "INSERT INTO p VALUES (5, 1, 'a'), (5, 12, 'b')",
            "CREATE TABLE c (id INT, k INT, FOREIGN KEY (id, k) REFERENCES p (id, k))",
            "INSERT INTO c VALUES (5, 1)",
        ],
    );
    assert_eq!(
        db.execute("UPDATE p SET k = CASE k WHEN 1 THEN 2 ELSE 1 END").unwrap(),
        2
    );
    assert_eq!(rows(&db, "SELECT v, k FROM p ORDER BY v"), ["a 2", "b 1"]);
}

/// ON UPDATE CASCADE changes a row that the same statement moves to another partition: on
/// `main`, in a transaction, on a branch.
#[test]
fn a_cascade_reaches_a_row_that_leaves() {
    for (before, after) in [
        (&[][..], &[][..]),
        (&["BEGIN"][..], &["COMMIT"][..]),
        (&["CREATE BRANCH dev AS OF NOW", "USE BRANCH dev"][..], &[][..]),
    ] {
        let db = self_referencing("ON UPDATE CASCADE");
        run_all(&db, &["INSERT INTO e VALUES (1, 1, NULL, NULL), (2, 7, 1, 1)"]);
        run_all(&db, before);
        assert_eq!(db.execute("UPDATE e SET k = k + 5").unwrap(), 2, "{before:?}");
        run_all(&db, after);
        assert_eq!(
            rows(&db, "SELECT * FROM e ORDER BY id"),
            ["1 6 - -", "2 12 1 6"],
            "{before:?}"
        );
    }
    let db = self_referencing("ON UPDATE CASCADE");
    run_all(&db, &["INSERT INTO e VALUES (1, 1, NULL, NULL), (2, 7, 1, 1)"]);
    let (count, returned) = db
        .execute_params_returning("UPDATE e SET k = k + $1 RETURNING id, k + $1", &[Value::Int4(5)])
        .unwrap();
    assert_eq!((count, sums(&returned)), (2, vec![1 + 11, 2 + 17]));
    assert_eq!(rows(&db, "SELECT * FROM e ORDER BY id"), ["1 6 - -", "2 12 1 6"]);
}

/// The sum of the integers of each row, in order.
fn sums(returned: &[heliosdb_nano::Tuple]) -> Vec<i64> {
    let int = |value: &Value| match value {
        Value::Int4(i) => i64::from(*i),
        Value::Int8(i) => *i,
        other => panic!("not an integer: {other:?}"),
    };
    let mut sums: Vec<i64> = returned.iter().map(|row| row.values.iter().map(int).sum()).collect();
    sums.sort_unstable();
    sums
}

/// A parameter in RETURNING has its value for a row that changes its partition too.
#[test]
fn returning_has_the_parameters_for_a_row_that_leaves() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE w (id INT, k INT) PARTITION BY RANGE (k)",
            "CREATE TABLE w1 PARTITION OF w FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE w2 PARTITION OF w FOR VALUES FROM (10) TO (20)",
            "INSERT INTO w VALUES (100, 1), (200, 7)",
        ],
    );
    let (count, returned) = db
        .execute_params_returning("UPDATE w SET k = k + $1 RETURNING id, k + $1", &[Value::Int4(5)])
        .unwrap();
    assert_eq!((count, sums(&returned)), (2, vec![111, 217]));
}

/// The user asks for no row back, so storing the row elsewhere reads no column for them.
#[test]
fn a_row_moves_without_the_right_to_read_all_columns() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE p (id INT, k INT, secret TEXT, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)",
            "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)",
            "INSERT INTO p VALUES (1, 1, 'x')",
            "CREATE TABLE c (id INT, k INT, FOREIGN KEY (id, k) REFERENCES p (id, k) ON UPDATE CASCADE)",
            "INSERT INTO c VALUES (1, 1)",
            "CREATE ROLE clerk",
        ],
    );
    for table in ["p", "p1", "p2"] {
        run_all(
            &db,
            &[
                &format!("GRANT INSERT, UPDATE, DELETE ON {table} TO clerk"),
                &format!("GRANT SELECT (id, k) ON {table} TO clerk"),
            ],
        );
    }
    let clerk = db
        .create_session("clerk", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.execute_for_session(clerk, "SET ROLE clerk").unwrap();
    let moved = db.execute_for_session(clerk, "UPDATE p SET k = 15 WHERE id = 1");
    assert_eq!(moved.unwrap(), 1);
    assert_eq!(rows(&db, "SELECT id, k, secret FROM p2"), ["1 15 x"]);
    assert_eq!(rows(&db, "SELECT * FROM c"), ["1 15"]);
}

/// The parent is in a partition of a partition, and goes to another one of the same.
#[test]
fn a_cascade_waits_for_the_partitions_of_all_levels() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE e (id INT, k INT, m INT, mk INT, PRIMARY KEY (id, k), \
             FOREIGN KEY (m, mk) REFERENCES e (id, k) ON UPDATE CASCADE) PARTITION BY RANGE (k)",
            "CREATE TABLE ea PARTITION OF e FOR VALUES FROM (0) TO (20) PARTITION BY RANGE (k)",
            "CREATE TABLE ea1 PARTITION OF ea FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE ea2 PARTITION OF ea FOR VALUES FROM (10) TO (20)",
            "CREATE TABLE eb PARTITION OF e FOR VALUES FROM (20) TO (40)",
            "INSERT INTO e VALUES (1, 8, NULL, NULL), (2, 1, 1, 8), (3, 17, 1, 8), (4, 21, 3, 17)",
        ],
    );
    assert_eq!(db.execute("UPDATE e SET k = k + 5").unwrap(), 4);
    assert_eq!(
        rows(&db, "SELECT * FROM e ORDER BY id"),
        ["1 13 - -", "2 6 1 13", "3 22 1 13", "4 26 3 22"]
    );
}

/// The same, where another row takes the old key: without the cascade the row points to it.
#[test]
fn a_row_that_leaves_keeps_pointing_to_the_same_row() {
    let db = self_referencing("ON UPDATE CASCADE");
    run_all(
        &db,
        &[
            "INSERT INTO e VALUES (1, 1, NULL, NULL), (1, 3, NULL, NULL)",
            "INSERT INTO e VALUES (2, 8, 1, 1), (3, 9, 1, 1)",
            "UPDATE e SET k = CASE WHEN id = 2 THEN 15 WHEN id = 3 THEN 9 WHEN k = 1 THEN 2 ELSE 1 END",
        ],
    );
    assert_eq!(
        rows(&db, "SELECT * FROM e ORDER BY id, k"),
        ["1 1 - -", "1 2 - -", "2 15 1 2", "3 9 1 2"]
    );
}

/// The foreign key names the partition, and the referenced rows stay in it.
#[test]
fn a_foreign_key_to_one_partition_follows_a_key_taken_over_there() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE q (id INT, k INT, v TEXT, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)",
            "CREATE TABLE q1 PARTITION OF q FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE q2 PARTITION OF q FOR VALUES FROM (10) TO (20)",
            "INSERT INTO q VALUES (1, 1, 'a'), (1, 2, 'b'), (1, 3, 'c')",
            "CREATE TABLE c (c INT PRIMARY KEY, id INT, k INT, \
             FOREIGN KEY (id, k) REFERENCES q1 (id, k) ON UPDATE CASCADE)",
            "INSERT INTO c VALUES (1, 1, 1), (2, 1, 2), (3, 1, 3)",
        ],
    );
    let pairs = "SELECT q.v, c.c FROM q JOIN c ON q.id = c.id AND q.k = c.k ORDER BY c.c";
    for (change, now) in [("4 - k", ["a 3", "b 2", "c 1"]), ("k - 1", ["a 2", "b 1", "c 0"])] {
        assert_eq!(
            db.execute(&format!("UPDATE q SET k = {change}")).unwrap(),
            3,
            "{change}"
        );
        assert_eq!(rows(&db, "SELECT v, k FROM q ORDER BY v"), now, "{change}");
        assert_eq!(rows(&db, pairs), ["a 1", "b 2", "c 3"], "{change}");
    }
}
