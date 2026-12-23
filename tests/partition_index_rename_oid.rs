//! Wave P1 (Gap I): Parent-link tracked partition indexes surviving renames,
//! direct-drop refusal (2BP01), ALTER INDEX RENAME / ATTACH PARTITION, and
//! pg_class relkind='I' / pg_inherits index hierarchy.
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

#[test]
fn partition_index_survives_partition_rename_and_drops_with_parent() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE m (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE INDEX m_v ON m (v)").unwrap();
    assert_eq!(indexes(&db, "m_1"), vec!["m_1_m_v".to_string()]);

    // Rename partition m_1 -> m_first; index keeps its link to parent m_v.
    db.execute("ALTER TABLE m_1 RENAME TO m_first").unwrap();
    assert_eq!(indexes(&db, "m_first"), vec!["m_1_m_v".to_string()]);

    // Direct drop of inherited partition index must fail (2BP01 message shape).
    let err = db.execute("DROP INDEX m_1_m_v").unwrap_err().to_string();
    assert!(
        err.contains("cannot drop index") && err.contains("because index") && err.contains("requires it"),
        "unexpected error: {err}"
    );

    // Dropping parent index cascades to m_first's index even after the rename!
    db.execute("DROP INDEX m_v").unwrap();
    assert!(indexes(&db, "m").is_empty());
    assert!(indexes(&db, "m_first").is_empty());
}

#[test]
fn alter_index_rename_and_attach_partition_and_detach() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE m (id INT NOT NULL, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE INDEX m_v ON m (v)").unwrap();

    // Rename parent index -> child link updates atomically so DROP INDEX drops child.
    db.execute("ALTER INDEX m_v RENAME TO m_val_idx").unwrap();
    assert_eq!(indexes(&db, "m"), vec!["m_val_idx".to_string()]);
    assert_eq!(
        heliosdb_nano::storage::partition_catalog::index_parent(&db.storage, "m_1_m_v").unwrap(),
        Some("m_val_idx".to_string())
    );

    // Detaching clears the parent link; child index becomes droppable standalone.
    db.execute("ALTER TABLE m DETACH PARTITION m_1").unwrap();
    assert_eq!(
        heliosdb_nano::storage::partition_catalog::index_parent(&db.storage, "m_1_m_v").unwrap(),
        None
    );

    // Re-attach table (inherits m_val_idx as m_1_m_val_idx while keeping standalone m_1_m_v).
    db.execute("ALTER TABLE m ATTACH PARTITION m_1 FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("DROP INDEX m_val_idx").unwrap();
    assert!(indexes(&db, "m").is_empty());
    assert_eq!(indexes(&db, "m_1"), vec!["m_1_m_v".to_string()]);

    db.execute("CREATE INDEX standalone_v ON m_1 (v)").unwrap();
    db.execute("CREATE INDEX m_v2 ON m (v)").unwrap();
    db.execute("ALTER INDEX m_v2 ATTACH PARTITION standalone_v").unwrap();
    assert_eq!(
        heliosdb_nano::storage::partition_catalog::index_parent(&db.storage, "standalone_v").unwrap(),
        Some("m_v2".to_string())
    );
    db.execute("DROP INDEX m_v2").unwrap();
    assert_eq!(indexes(&db, "m_1"), vec!["m_1_m_v".to_string()]);
}

#[test]
fn pg_class_reports_relkind_i_and_pg_inherits_lists_indexes() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE m (id INT NOT NULL, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE INDEX m_v ON m (v)").unwrap();

    let rows = db
        .query(
            "SELECT relname, relkind, relispartition FROM pg_class WHERE relname IN ('m_v', 'm_1_m_v') ORDER BY relname",
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 2);
    // m_1_m_v -> 'i', relispartition = true
    assert_eq!(rows[0].values[0], Value::String("m_1_m_v".into()));
    assert_eq!(rows[0].values[1], Value::String("i".into()));
    assert_eq!(rows[0].values[2], Value::Boolean(true));
    // m_v -> 'I', relispartition = false
    assert_eq!(rows[1].values[0], Value::String("m_v".into()));
    assert_eq!(rows[1].values[1], Value::String("I".into()));
    assert_eq!(rows[1].values[2], Value::Boolean(false));

    let inherits = db
        .query(
            "SELECT c.relname, p.relname FROM pg_inherits i \
             JOIN pg_class c ON c.oid = i.inhrelid \
             JOIN pg_class p ON p.oid = i.inhparent \
             WHERE c.relname = 'm_1_m_v'",
            &[],
        )
        .unwrap();
    assert_eq!(inherits.len(), 1);
    assert_eq!(inherits[0].values[0], Value::String("m_1_m_v".into()));
    assert_eq!(inherits[0].values[1], Value::String("m_v".into()));
}
