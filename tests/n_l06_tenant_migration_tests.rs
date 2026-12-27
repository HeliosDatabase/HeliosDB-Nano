#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::tenant::{IsolationMode, MigrationState};
use heliosdb_nano::{EmbeddedDatabase, Value};
use tempfile::TempDir;

#[test]
fn n_l06_live_schema_per_tenant_migration_copies_verifies_and_persists() {
    let temp = TempDir::new().unwrap();
    let src_id;
    let tgt_id;

    {
        let db = EmbeddedDatabase::new(temp.path()).unwrap();
        let src = db
            .tenant_manager
            .register_tenant("alpha".to_string(), IsolationMode::SchemaPerTenant);
        let tgt = db
            .tenant_manager
            .register_tenant("beta".to_string(), IsolationMode::SchemaPerTenant);
        src_id = src.id;
        tgt_id = tgt.id;

        db.execute("CREATE SCHEMA IF NOT EXISTS alpha").unwrap();
        db.execute("CREATE TABLE alpha.accounts (id INT PRIMARY KEY, name TEXT, balance INT)")
            .unwrap();
        db.execute("INSERT INTO alpha.accounts VALUES (1, 'Alice', 500), (2, 'Bob', 900)")
            .unwrap();

        db.tenant_manager
            .start_migration(src_id, tgt_id)
            .expect("live migration must succeed");

        let status = db
            .tenant_manager
            .get_migration_status(src_id, tgt_id)
            .expect("migration status recorded");
        assert_eq!(status.migration_state, MigrationState::Completed);
        assert_eq!(status.changes_replicated, 2);
        assert!(status.source_checksum.is_some());
        assert_eq!(status.source_checksum, status.target_checksum);
        assert!(db
            .tenant_manager
            .verify_migration_consistency(src_id, tgt_id)
            .unwrap());

        let rows = db
            .query("SELECT id, name, balance FROM beta.accounts ORDER BY id", &[])
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0].values,
            vec![Value::Int4(1), Value::String("Alice".into()), Value::Int4(500)]
        );
        assert_eq!(
            rows[1].values,
            vec![Value::Int4(2), Value::String("Bob".into()), Value::Int4(900)]
        );
    }

    // Reopen: completed migration record and target data survive restart.
    let db = EmbeddedDatabase::new(temp.path()).unwrap();
    let status = db
        .tenant_manager
        .get_migration_status(src_id, tgt_id)
        .expect("persisted migration status");
    assert_eq!(status.migration_state, MigrationState::Completed);
    assert_eq!(status.source_checksum, status.target_checksum);
    let rows = db
        .query("SELECT COUNT(*) FROM beta.accounts", &[])
        .unwrap();
    assert_eq!(rows[0].values[0], Value::Int8(2));
}

#[test]
fn n_l06_shared_schema_to_schema_per_tenant_migration_filters_source_rows() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let src = db
        .tenant_manager
        .register_tenant("shared_src".to_string(), IsolationMode::SharedSchema);
    let other = db
        .tenant_manager
        .register_tenant("shared_other".to_string(), IsolationMode::SharedSchema);
    let tgt = db
        .tenant_manager
        .register_tenant("isolated_tgt".to_string(), IsolationMode::SchemaPerTenant);

    db.execute("CREATE TABLE events (id INT PRIMARY KEY, tenant_id TEXT, payload TEXT)")
        .unwrap();
    db.execute(&format!(
        "INSERT INTO events VALUES (1, '{}', 'mine_1'), (2, '{}', 'not_mine'), (3, '{}', 'mine_2')",
        src.id, other.id, src.id
    ))
    .unwrap();

    db.tenant_manager.start_migration(src.id, tgt.id).unwrap();
    let status = db.tenant_manager.get_migration_status(src.id, tgt.id).unwrap();
    assert_eq!(status.migration_state, MigrationState::Completed);
    assert_eq!(status.changes_replicated, 2);

    let rows = db
        .query("SELECT id, payload FROM isolated_tgt.events ORDER BY id", &[])
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].values[1], Value::String("mine_1".into()));
    assert_eq!(rows[1].values[1], Value::String("mine_2".into()));
}
