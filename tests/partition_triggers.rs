//! Wave P2 (Gap G): Triggers declared on a partitioned parent (statement triggers
//! with transition tables, cascading row triggers, BEFORE INSERT key mutation
//! before routing, cross-partition UPDATE trigger semantics, detach/drop 2BP01).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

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
