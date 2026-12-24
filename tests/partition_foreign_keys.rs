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
