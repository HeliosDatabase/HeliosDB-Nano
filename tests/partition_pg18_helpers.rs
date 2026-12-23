//! Wave P1 (Gap M): pg_partition_tree, pg_partition_root,
//! pg_partition_ancestors, pg_get_partition_constraintdef, and ALTER COLUMN cascade.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use heliosdb_nano::{EmbeddedDatabase, Value};

#[test]
fn pg18_partition_helper_functions_report_hierarchy_and_constraints() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE p (a INT NOT NULL, b INT NOT NULL, v TEXT) PARTITION BY RANGE (a)")
        .unwrap();
    db.execute("CREATE TABLE p_1 PARTITION OF p FOR VALUES FROM (0) TO (10) PARTITION BY LIST (b)")
        .unwrap();
    db.execute("CREATE TABLE p_1_a PARTITION OF p_1 FOR VALUES IN (1, 2)")
        .unwrap();

    let root_row = db
        .query("SELECT pg_partition_root('p_1_a'), pg_partition_root('p')", &[])
        .unwrap();
    assert_eq!(root_row[0].values[0], root_row[0].values[1]);

    let tree = db
        .query(
            "SELECT c.relname, t.isleaf, t.level FROM pg_partition_tree('p') t \
             JOIN pg_class c ON c.oid = t.relid ORDER BY t.level, c.relname",
            &[],
        )
        .unwrap();
    assert_eq!(tree.len(), 3);
    assert_eq!(tree[0].values, vec![Value::String("p".into()), Value::Boolean(false), Value::Int4(0)]);
    assert_eq!(tree[1].values, vec![Value::String("p_1".into()), Value::Boolean(false), Value::Int4(1)]);
    assert_eq!(tree[2].values, vec![Value::String("p_1_a".into()), Value::Boolean(true), Value::Int4(2)]);

    let anc = db
        .query(
            "SELECT c.relname FROM pg_partition_ancestors('p_1_a') a \
             JOIN pg_class c ON c.oid = a.relid",
            &[],
        )
        .unwrap();
    let names: Vec<String> = anc
        .into_iter()
        .map(|r| match &r.values[0] {
            Value::String(s) => s.clone(),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(names, vec!["p_1_a", "p_1", "p"]);

    let cdef = db
        .query("SELECT pg_get_partition_constraintdef('p_1_a')", &[])
        .unwrap();
    let text = match &cdef[0].values[0] {
        Value::String(s) => s.clone(),
        other => panic!("expected constraint text, got {other:?}"),
    };
    assert!(text.contains("FROM (0) TO (10)") && text.contains("IN (1, 2)"), "{text}");
}

#[test]
fn alter_column_default_cascades_to_partitions() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE p (id INT NOT NULL, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE p_1 PARTITION OF p FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("ALTER TABLE p ALTER COLUMN v SET DEFAULT 77").unwrap();

    db.execute("INSERT INTO p_1 (id) VALUES (1)").unwrap();
    let rows = db.query("SELECT v FROM p_1 WHERE id = 1", &[]).unwrap();
    assert_eq!(rows[0].values[0], Value::Int4(77));
}
