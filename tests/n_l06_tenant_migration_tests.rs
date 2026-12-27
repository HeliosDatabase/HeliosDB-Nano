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

#[test]
fn n_l06_pause_reopen_resume_numeric_cursor_and_paused_window_cdc() {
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
        db.execute("CREATE TABLE alpha.items (id INT PRIMARY KEY, v INT)")
            .unwrap();
        let values: String = (1..=150)
            .map(|i| format!("({i}, {})", i * 10))
            .collect::<Vec<_>>()
            .join(", ");
        db.execute(&format!("INSERT INTO alpha.items VALUES {values}"))
            .unwrap();

        let tm = std::sync::Arc::clone(&db.tenant_manager);
        let pauser = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while std::time::Instant::now() < deadline {
                if let Some(st) = tm.get_migration_status(src_id, tgt_id) {
                    if st.changes_replicated >= 10 {
                        let _ = tm.pause_migration(src_id, tgt_id);
                        return true;
                    }
                }
                std::thread::yield_now();
            }
            false
        });

        db.tenant_manager
            .start_migration(src_id, tgt_id)
            .expect("paused start_migration returns Ok(())");
        let paused_in_time = pauser.join().unwrap();
        if paused_in_time {
            let st = db.tenant_manager.get_migration_status(src_id, tgt_id).unwrap();
            assert_eq!(st.migration_state, MigrationState::Paused);
            assert!(st.changes_replicated >= 10 && st.changes_replicated < 150);
        } else {
            // If all 150 rows finished before pauser woke up, force-pause a fresh 25-row target
            // isn't needed; re-check completed vs paused below.
            db.tenant_manager.pause_migration(src_id, tgt_id).unwrap();
        }

        // Mutate already-snapshotted row (id=1) AND insert new row (id=151) while Paused.
        db.execute("UPDATE alpha.items SET v = 999 WHERE id = 1").unwrap();
        db.execute("INSERT INTO alpha.items VALUES (151, 1510)").unwrap();
    }

    // Reopen across restart and resume_migration.
    let db = EmbeddedDatabase::new(temp.path()).unwrap();
    let before_resume = db.tenant_manager.get_migration_status(src_id, tgt_id).unwrap();
    assert_eq!(before_resume.migration_state, MigrationState::Paused);

    db.tenant_manager
        .resume_migration(src_id, tgt_id)
        .expect("resume_migration must complete cleanly across restart");

    let status = db.tenant_manager.get_migration_status(src_id, tgt_id).unwrap();
    assert_eq!(status.migration_state, MigrationState::Completed);
    assert!(db
        .tenant_manager
        .verify_migration_consistency(src_id, tgt_id)
        .unwrap());

    let cnt = db.query("SELECT COUNT(*), SUM(v) FROM beta.items", &[]).unwrap();
    let expected = db.query("SELECT COUNT(*), SUM(v) FROM alpha.items", &[]).unwrap();
    assert_eq!(cnt[0].values, expected[0].values);
    assert_eq!(cnt[0].values[0], Value::Int8(151));

    let row1 = db.query("SELECT v FROM beta.items WHERE id = 1", &[]).unwrap();
    assert_eq!(row1[0].values[0], Value::Int4(999));
    let row151 = db.query("SELECT v FROM beta.items WHERE id = 151", &[]).unwrap();
    assert_eq!(row151[0].values[0], Value::Int4(1510));
}

#[test]
fn n_l06_shared_schema_to_preexisting_schema_per_tenant_without_tenant_id() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let src = db
        .tenant_manager
        .register_tenant("shared_src".to_string(), IsolationMode::SharedSchema);
    let other = db
        .tenant_manager
        .register_tenant("shared_other".to_string(), IsolationMode::SharedSchema);
    let tgt = db
        .tenant_manager
        .register_tenant("iso_tgt".to_string(), IsolationMode::SchemaPerTenant);

    db.execute("CREATE TABLE events (id INT PRIMARY KEY, tenant_id TEXT, payload TEXT)")
        .unwrap();
    db.execute("CREATE SCHEMA IF NOT EXISTS iso_tgt").unwrap();
    // Pre-existing target table intentionally omits `tenant_id` column.
    db.execute("CREATE TABLE iso_tgt.events (id INT PRIMARY KEY, payload TEXT)")
        .unwrap();

    db.execute(&format!(
        "INSERT INTO events VALUES (1, '{}', 'mine_1'), (2, '{}', 'not_mine'), (3, '{}', 'mine_2')",
        src.id, other.id, src.id
    ))
    .unwrap();

    db.tenant_manager
        .start_migration(src.id, tgt.id)
        .expect("preexisting target without tenant_id must migrate cleanly");
    let status = db.tenant_manager.get_migration_status(src.id, tgt.id).unwrap();
    assert_eq!(status.migration_state, MigrationState::Completed);
    assert!(db
        .tenant_manager
        .verify_migration_consistency(src.id, tgt.id)
        .unwrap());

    let rows = db
        .query("SELECT id, payload FROM iso_tgt.events ORDER BY id", &[])
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].values, vec![Value::Int4(1), Value::String("mine_1".into())]);
    assert_eq!(rows[1].values, vec![Value::Int4(3), Value::String("mine_2".into())]);
}

#[test]
fn n_l06_schema_per_tenant_to_shared_schema_phase2_update_and_concurrent_cutover() {
    let temp = TempDir::new().unwrap();
    let db = std::sync::Arc::new(EmbeddedDatabase::new(temp.path()).unwrap());
    let src = db
        .tenant_manager
        .register_tenant("iso_src".to_string(), IsolationMode::SchemaPerTenant);
    let tgt = db
        .tenant_manager
        .register_tenant("shared_tgt".to_string(), IsolationMode::SharedSchema);

    db.execute("CREATE SCHEMA IF NOT EXISTS iso_src").unwrap();
    db.execute("CREATE TABLE iso_src.accounts (id INT PRIMARY KEY, label TEXT)")
        .unwrap();
    let values: String = (1..=120)
        .map(|i| format!("({i}, 'init_{i}')"))
        .collect::<Vec<_>>()
        .join(", ");
    db.execute(&format!("INSERT INTO iso_src.accounts VALUES {values}"))
        .unwrap();

    // Concurrent DML thread issues UPDATE/INSERT/DELETE while migration runs.
    let writer_db = std::sync::Arc::clone(&db);
    let writer = std::thread::spawn(move || {
        let _ = writer_db.execute("UPDATE iso_src.accounts SET label = 'updated_1' WHERE id = 1");
        let _ = writer_db.execute("INSERT INTO iso_src.accounts VALUES (121, 'new_121')");
        let _ = writer_db.execute("DELETE FROM iso_src.accounts WHERE id = 2");
    });

    db.tenant_manager
        .start_migration(src.id, tgt.id)
        .expect("SchemaPerTenant -> SharedSchema migration must succeed");
    writer.join().unwrap();

    let status = db.tenant_manager.get_migration_status(src.id, tgt.id).unwrap();
    assert_eq!(status.migration_state, MigrationState::Completed);
    assert!(db
        .tenant_manager
        .verify_migration_consistency(src.id, tgt.id)
        .unwrap());

    let src_rows = db
        .query("SELECT id, label FROM iso_src.accounts ORDER BY id", &[])
        .unwrap();
    let tgt_rows = db
        .query(
            &format!(
                "SELECT id, label FROM accounts WHERE tenant_id = '{}' ORDER BY id",
                tgt.id
            ),
            &[],
        )
        .unwrap();
    assert_eq!(src_rows.len(), tgt_rows.len());
    for (s, t) in src_rows.iter().zip(tgt_rows.iter()) {
        assert_eq!(s.values, t.values);
    }
}

#[test]
fn n_l06_concurrent_writes_on_non_pk_table_and_fenced_cutover_consistency() {
    let temp = TempDir::new().unwrap();
    let db = std::sync::Arc::new(EmbeddedDatabase::new(temp.path()).unwrap());
    let src = db
        .tenant_manager
        .register_tenant("src_npk".to_string(), IsolationMode::SchemaPerTenant);
    let tgt = db
        .tenant_manager
        .register_tenant("tgt_npk".to_string(), IsolationMode::SchemaPerTenant);

    db.execute("CREATE SCHEMA IF NOT EXISTS src_npk").unwrap();
    db.execute("CREATE TABLE src_npk.ledger (id INT, note TEXT)")
        .unwrap();
    let values: String = (1..=1000)
        .map(|i| format!("({i}, 'r_{i}')"))
        .collect::<Vec<_>>()
        .join(", ");
    db.execute(&format!("INSERT INTO src_npk.ledger VALUES {values}"))
        .unwrap();

    let writer_db = std::sync::Arc::clone(&db);
    let src_id = src.id;
    let tgt_id = tgt.id;
    let writer = std::thread::spawn(move || {
        // Wait for migration to enter Snapshotting so concurrent writes overlap Phase 1/2.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if let Some(st) = writer_db.tenant_manager.get_migration_status(src_id, tgt_id) {
                if st.migration_state != MigrationState::Pending {
                    break;
                }
            }
            std::thread::yield_now();
        }
        for i in 1001..=1025 {
            if let Some(st) = writer_db.tenant_manager.get_migration_status(src_id, tgt_id) {
                if matches!(
                    st.migration_state,
                    MigrationState::Verifying | MigrationState::Completed
                ) {
                    break;
                }
            }
            if let Err(err) = writer_db.execute(&format!("INSERT INTO src_npk.ledger VALUES ({i}, 'c_{i}')")) {
                assert!(
                    err.to_string().contains("write-fenced"),
                    "unexpected concurrent write error: {err}"
                );
            }
        }
    });

    db.tenant_manager
        .start_migration(src.id, tgt.id)
        .expect("concurrent non-PK migration with fenced cutover must pass verification");
    writer.join().unwrap();

    let status = db.tenant_manager.get_migration_status(src.id, tgt.id).unwrap();
    assert_eq!(status.migration_state, MigrationState::Completed);
    assert!(db
        .tenant_manager
        .verify_migration_consistency(src.id, tgt.id)
        .unwrap());

    let src_agg = db
        .query("SELECT COUNT(*), SUM(id) FROM src_npk.ledger", &[])
        .unwrap();
    let tgt_agg = db
        .query("SELECT COUNT(*), SUM(id) FROM tgt_npk.ledger", &[])
        .unwrap();
    assert_eq!(src_agg[0].values, tgt_agg[0].values);
    assert!(
        matches!(src_agg[0].values[0], Value::Int8(n) if n >= 1000),
        "expected >= 1000 rows, got {:?}",
        src_agg[0].values
    );
}
