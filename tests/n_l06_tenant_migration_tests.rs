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
        for chunk_start in (1..=1500).step_by(500) {
            let values: String = (chunk_start..(chunk_start + 500))
                .map(|i| format!("({i}, {})", i * 10))
                .collect::<Vec<_>>()
                .join(", ");
            db.execute(&format!("INSERT INTO alpha.items VALUES {values}"))
                .unwrap();
        }

        let tm = std::sync::Arc::clone(&db.tenant_manager);
        let ready = std::sync::Arc::new(std::sync::Barrier::new(2));
        let ready_pauser = std::sync::Arc::clone(&ready);
        let pauser = std::thread::spawn(move || {
            ready_pauser.wait();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while std::time::Instant::now() < deadline {
                if let Some(st) = tm.get_migration_status(src_id, tgt_id) {
                    if st.changes_replicated >= 10 && st.migration_state == MigrationState::Snapshotting {
                        let _ = tm.pause_migration(src_id, tgt_id);
                        return true;
                    }
                    if matches!(st.migration_state, MigrationState::Completed | MigrationState::Failed(_)) {
                        return false;
                    }
                }
                std::thread::yield_now();
            }
            false
        });

        ready.wait();
        db.tenant_manager
            .start_migration(src_id, tgt_id)
            .expect("paused start_migration returns Ok(())");
        let paused_in_time = pauser.join().unwrap();
        assert!(paused_in_time, "pauser must interrupt Snapshotting before completion");
        let st = db.tenant_manager.get_migration_status(src_id, tgt_id).unwrap();
        assert_eq!(st.migration_state, MigrationState::Paused);
        assert!(
            st.changes_replicated >= 10 && st.changes_replicated < 1500,
            "expected mid-snapshot pause, got {}",
            st.changes_replicated
        );

        // Mutate already-snapshotted row (id=1) AND insert new row (id=1501) while Paused.
        db.execute("UPDATE alpha.items SET v = 999 WHERE id = 1").unwrap();
        db.execute("INSERT INTO alpha.items VALUES (1501, 15010)").unwrap();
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
    assert_eq!(cnt[0].values[0], Value::Int8(1501));

    let row1 = db.query("SELECT v FROM beta.items WHERE id = 1", &[]).unwrap();
    assert_eq!(row1[0].values[0], Value::Int4(999));
    let row1501 = db.query("SELECT v FROM beta.items WHERE id = 1501", &[]).unwrap();
    assert_eq!(row1501[0].values[0], Value::Int4(15010));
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

fn exercise_phase2_account_dml(db: &EmbeddedDatabase) {
    // Exercise literal UPDATE, INSERT, literal pk_only_delete, param pk_only_delete,
    // and explicit-txn parameterized arithmetic UPDATE (escrow combiner CDC path).
    db.execute("UPDATE iso_src.accounts SET label = 'updated_1' WHERE id = 1")
        .unwrap();
    db.execute("INSERT INTO iso_src.accounts VALUES (1501, 'new_1501', 15010)")
        .unwrap();
    db.execute("DELETE FROM iso_src.accounts WHERE id = 2")
        .unwrap();
    db.execute_params(
        "DELETE FROM iso_src.accounts WHERE id = $1",
        &[Value::Int4(3)],
    )
    .unwrap();
    db.execute("BEGIN").unwrap();
    db.execute_params(
        "UPDATE iso_src.accounts SET balance = balance + $1 WHERE id = $2",
        &[Value::Int4(50), Value::Int4(4)],
    )
    .unwrap();
    db.execute("COMMIT").unwrap();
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
    db.execute("CREATE TABLE iso_src.accounts (id INT PRIMARY KEY, label TEXT, balance INT)")
        .unwrap();
    for chunk_start in (1..=1500).step_by(500) {
        let values: String = (chunk_start..(chunk_start + 500))
            .map(|i| format!("({i}, 'init_{i}', {})", i * 10))
            .collect::<Vec<_>>()
            .join(", ");
        db.execute(&format!("INSERT INTO iso_src.accounts VALUES {values}"))
            .unwrap();
    }

    // Deterministically pause mid-snapshot, run every fast/in-txn DML shape during Phase 2,
    // then resume through cutover + SHA-256 verification.
    let tm = std::sync::Arc::clone(&db.tenant_manager);
    let src_id = src.id;
    let tgt_id = tgt.id;
    let ready = std::sync::Arc::new(std::sync::Barrier::new(2));
    let ready_pauser = std::sync::Arc::clone(&ready);
    let pauser = std::thread::spawn(move || {
        ready_pauser.wait();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::time::Instant::now() < deadline {
            if let Some(st) = tm.get_migration_status(src_id, tgt_id) {
                if st.changes_replicated >= 10 && st.migration_state == MigrationState::Snapshotting {
                    let _ = tm.pause_migration(src_id, tgt_id);
                    return true;
                }
                if matches!(st.migration_state, MigrationState::Completed | MigrationState::Failed(_)) {
                    return false;
                }
            }
            std::thread::yield_now();
        }
        false
    });

    ready.wait();
    db.tenant_manager
        .start_migration(src.id, tgt.id)
        .expect("paused SchemaPerTenant -> SharedSchema migration must return Ok(())");
    let paused_in_time = pauser.join().unwrap();
    assert!(paused_in_time, "pauser must interrupt Snapshotting before completion");
    let paused_st = db.tenant_manager.get_migration_status(src.id, tgt.id).unwrap();
    assert_eq!(paused_st.migration_state, MigrationState::Paused);
    assert!(paused_st.changes_replicated >= 10 && paused_st.changes_replicated < 1500);

    exercise_phase2_account_dml(&db);

    db.tenant_manager
        .resume_migration(src.id, tgt.id)
        .expect("resumed SchemaPerTenant -> SharedSchema migration must succeed");

    let status = db.tenant_manager.get_migration_status(src.id, tgt.id).unwrap();
    assert_eq!(status.migration_state, MigrationState::Completed);
    assert!(db
        .tenant_manager
        .verify_migration_consistency(src.id, tgt.id)
        .unwrap());

    let src_rows = db
        .query("SELECT id, label, balance FROM iso_src.accounts ORDER BY id", &[])
        .unwrap();
    let tgt_rows = db
        .query(
            &format!(
                "SELECT id, label, balance FROM accounts WHERE tenant_id = '{}' ORDER BY id",
                tgt.id
            ),
            &[],
        )
        .unwrap();
    assert_eq!(src_rows.len(), 1499);
    assert_eq!(src_rows.len(), tgt_rows.len());
    for (s, t) in src_rows.iter().zip(tgt_rows.iter()) {
        assert_eq!(s.values, t.values);
    }
    let row4 = db
        .query(
            &format!(
                "SELECT balance FROM accounts WHERE tenant_id = '{}' AND id = 4",
                tgt.id
            ),
            &[],
        )
        .unwrap();
    assert_eq!(row4[0].values[0], Value::Int4(90));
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
    for chunk_start in (1..=1500).step_by(500) {
        let values: String = (chunk_start..(chunk_start + 500))
            .map(|i| format!("({i}, 'r_{i}')"))
            .collect::<Vec<_>>()
            .join(", ");
        db.execute(&format!("INSERT INTO src_npk.ledger VALUES {values}"))
            .unwrap();
    }

    let writer_db = std::sync::Arc::clone(&db);
    let src_id = src.id;
    let tgt_id = tgt.id;
    let ready = std::sync::Arc::new(std::sync::Barrier::new(2));
    let ready_writer = std::sync::Arc::clone(&ready);
    let writer = std::thread::spawn(move || {
        ready_writer.wait();
        // Wait for migration to enter Snapshotting so concurrent writes overlap Phase 1/2.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if let Some(st) = writer_db.tenant_manager.get_migration_status(src_id, tgt_id) {
                if st.migration_state == MigrationState::Snapshotting && st.changes_replicated >= 10 {
                    break;
                }
                if matches!(
                    st.migration_state,
                    MigrationState::Verifying | MigrationState::Completed | MigrationState::Failed(_)
                ) {
                    return;
                }
            }
            std::thread::yield_now();
        }
        for i in 1501..=1525 {
            if let Some(st) = writer_db.tenant_manager.get_migration_status(src_id, tgt_id) {
                if matches!(
                    st.migration_state,
                    MigrationState::Verifying | MigrationState::Completed | MigrationState::Failed(_)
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

    ready.wait();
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
        matches!(src_agg[0].values[0], Value::Int8(n) if n >= 1500),
        "expected >= 1500 rows, got {:?}",
        src_agg[0].values
    );
}

fn seed_paused_uncontextualized_events(
    db: &EmbeddedDatabase,
    src_id: heliosdb_nano::tenant::TenantId,
    other_id: heliosdb_nano::tenant::TenantId,
) {
    db.execute("CREATE TABLE events (id INT PRIMARY KEY, tenant_id TEXT, payload TEXT, amount INT)")
        .unwrap();
    for chunk_start in (1..=1500).step_by(500) {
        let values: String = (chunk_start..(chunk_start + 500))
            .map(|i| format!("({i}, '{src_id}', 'init_{i}', {})", i * 10))
            .collect::<Vec<_>>()
            .join(", ");
        db.execute(&format!("INSERT INTO events VALUES {values}"))
            .unwrap();
    }
    let other_values: String = (2001..=2050)
        .map(|i| format!("({i}, '{other_id}', 'other_{i}', {})", i * 10))
        .collect::<Vec<_>>()
        .join(", ");
    db.execute(&format!("INSERT INTO events VALUES {other_values}"))
        .unwrap();
}

fn run_paused_uncontextualized_phase2_dml(
    db: &EmbeddedDatabase,
    src_id: heliosdb_nano::tenant::TenantId,
    other_id: heliosdb_nano::tenant::TenantId,
) {
    // Uncontextualized Phase 2 DML across fast, parameterized, escrow, and rollback paths.
    db.execute("UPDATE events SET payload = 'upd_1' WHERE id = 1")
        .unwrap();
    db.execute("UPDATE events SET payload = 'upd_1499' WHERE id = 1499")
        .unwrap();
    db.execute(&format!(
        "INSERT INTO events VALUES (1501, '{src_id}', 'new_1501', 15010)"
    ))
    .unwrap();
    db.execute("DELETE FROM events WHERE id = 2").unwrap();
    db.execute_params("DELETE FROM events WHERE id = $1", &[Value::Int4(3)])
        .unwrap();
    db.execute("BEGIN").unwrap();
    db.execute_params(
        "UPDATE events SET amount = amount + $1 WHERE id = $2",
        &[Value::Int4(50), Value::Int4(4)],
    )
    .unwrap();
    db.execute("COMMIT").unwrap();

    db.execute("BEGIN").unwrap();
    db.execute(&format!(
        "INSERT INTO events VALUES (1502, '{src_id}', 'rolled_back', 0)"
    ))
    .unwrap();
    db.execute("ROLLBACK").unwrap();

    // Non-migrating `other` tenant DML must produce zero CDC events.
    db.execute(&format!(
        "INSERT INTO events VALUES (2051, '{other_id}', 'other_new', 20510)"
    ))
    .unwrap();
    db.execute("UPDATE events SET payload = 'other_upd' WHERE id = 2001")
        .unwrap();
    db.execute("DELETE FROM events WHERE id = 2002").unwrap();
    assert!(
        db.tenant_manager
            .get_cdc_log(other_id)
            .is_none_or(|l| l.changes.is_empty()),
        "non-migrating shared tenant must not emit CDC events"
    );

    // Cross-tenant moves while Paused: src -> other (disappears) and other -> src (appears).
    db.execute(&format!("UPDATE events SET tenant_id = '{other_id}' WHERE id = 5"))
        .unwrap();
    db.execute(&format!("UPDATE events SET tenant_id = '{src_id}' WHERE id = 2003"))
        .unwrap();
}

#[test]
fn n_l06_shared_schema_to_schema_per_tenant_paused_uncontextualized_dml_and_cutover_fence() {
    let temp = TempDir::new().unwrap();
    let src_id;
    let other_id;
    let tgt_id;

    {
        let db = std::sync::Arc::new(EmbeddedDatabase::new(temp.path()).unwrap());
        let src = db
            .tenant_manager
            .register_tenant("shared_2b_src".to_string(), IsolationMode::SharedSchema);
        let other = db
            .tenant_manager
            .register_tenant("shared_2b_other".to_string(), IsolationMode::SharedSchema);
        let tgt = db
            .tenant_manager
            .register_tenant("iso_tgt_2b".to_string(), IsolationMode::SchemaPerTenant);
        src_id = src.id;
        other_id = other.id;
        tgt_id = tgt.id;

        seed_paused_uncontextualized_events(&db, src_id, other_id);
        // Clear any TenantContext so all Phase 2 DML runs uncontextualized.
        db.tenant_manager.clear_current_context();

        let tm = std::sync::Arc::clone(&db.tenant_manager);
        let ready = std::sync::Arc::new(std::sync::Barrier::new(2));
        let ready_pauser = std::sync::Arc::clone(&ready);
        let pauser = std::thread::spawn(move || {
            ready_pauser.wait();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while std::time::Instant::now() < deadline {
                if let Some(st) = tm.get_migration_status(src_id, tgt_id) {
                    if st.changes_replicated >= 10 && st.migration_state == MigrationState::Snapshotting {
                        let _ = tm.pause_migration(src_id, tgt_id);
                        return true;
                    }
                    if matches!(st.migration_state, MigrationState::Completed | MigrationState::Failed(_)) {
                        return false;
                    }
                }
                std::thread::yield_now();
            }
            false
        });

        ready.wait();
        db.tenant_manager
            .start_migration(src_id, tgt_id)
            .expect("paused SharedSchema -> SchemaPerTenant migration must return Ok(())");
        let paused_in_time = pauser.join().unwrap();
        assert!(paused_in_time, "pauser must interrupt Snapshotting before completion");
        let paused_st = db.tenant_manager.get_migration_status(src_id, tgt_id).unwrap();
        assert_eq!(paused_st.migration_state, MigrationState::Paused);
        assert!(paused_st.changes_replicated >= 10 && paused_st.changes_replicated < 1500);

        run_paused_uncontextualized_phase2_dml(&db, src_id, other_id);
    }

    let db = EmbeddedDatabase::new(temp.path()).unwrap();
    let before_resume = db.tenant_manager.get_migration_status(src_id, tgt_id).unwrap();
    assert_eq!(before_resume.migration_state, MigrationState::Paused);

    db.tenant_manager
        .resume_migration(src_id, tgt_id)
        .expect("resumed SharedSchema -> SchemaPerTenant migration must succeed");
    let status = db.tenant_manager.get_migration_status(src_id, tgt_id).unwrap();
    assert_eq!(status.migration_state, MigrationState::Completed);
    assert!(db
        .tenant_manager
        .verify_migration_consistency(src_id, tgt_id)
        .unwrap());

    let src_rows = db
        .query(
            &format!(
                "SELECT id, payload, amount FROM events WHERE tenant_id = '{src_id}' ORDER BY id"
            ),
            &[],
        )
        .unwrap();
    let tgt_rows = db
        .query("SELECT id, payload, amount FROM iso_tgt_2b.events ORDER BY id", &[])
        .unwrap();
    assert_eq!(src_rows.len(), tgt_rows.len());
    for (s, t) in src_rows.iter().zip(tgt_rows.iter()) {
        assert_eq!(s.values, t.values);
    }
    let moved_out = db
        .query("SELECT id FROM iso_tgt_2b.events WHERE id = 5", &[])
        .unwrap();
    assert!(moved_out.is_empty(), "row moved out of src must disappear from target");
    let moved_in = db
        .query("SELECT id FROM iso_tgt_2b.events WHERE id = 2003", &[])
        .unwrap();
    assert_eq!(moved_in.len(), 1, "row moved into src must appear in target");
    assert!(
        db.tenant_manager
            .get_cdc_log(other_id)
            .is_none_or(|l| l.changes.is_empty()),
        "non-migrating shared tenant must remain free of CDC events"
    );
}

#[test]
fn n_l06_shared_schema_concurrent_uncontextualized_writes_and_fenced_cutover() {
    let temp = TempDir::new().unwrap();
    let db = std::sync::Arc::new(EmbeddedDatabase::new(temp.path()).unwrap());
    let src = db
        .tenant_manager
        .register_tenant("shared_conc_src".to_string(), IsolationMode::SharedSchema);
    let tgt = db
        .tenant_manager
        .register_tenant("iso_tgt_conc".to_string(), IsolationMode::SchemaPerTenant);
    let src_id = src.id;
    let tgt_id = tgt.id;

    db.execute("CREATE TABLE events (id INT PRIMARY KEY, tenant_id TEXT, note TEXT)")
        .unwrap();
    for chunk_start in (1..=1500).step_by(500) {
        let values: String = (chunk_start..(chunk_start + 500))
            .map(|i| format!("({i}, '{src_id}', 'r_{i}')"))
            .collect::<Vec<_>>()
            .join(", ");
        db.execute(&format!("INSERT INTO events VALUES {values}"))
            .unwrap();
    }
    db.tenant_manager.clear_current_context();

    let writer_db = std::sync::Arc::clone(&db);
    let ready = std::sync::Arc::new(std::sync::Barrier::new(2));
    let ready_writer = std::sync::Arc::clone(&ready);
    let writer = std::thread::spawn(move || {
        ready_writer.wait();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if let Some(st) = writer_db.tenant_manager.get_migration_status(src_id, tgt_id) {
                if st.migration_state == MigrationState::Snapshotting && st.changes_replicated >= 10 {
                    break;
                }
                if matches!(
                    st.migration_state,
                    MigrationState::Verifying | MigrationState::Completed | MigrationState::Failed(_)
                ) {
                    return;
                }
            }
            std::thread::yield_now();
        }
        for i in 1501..=1525 {
            if let Some(st) = writer_db.tenant_manager.get_migration_status(src_id, tgt_id) {
                if matches!(
                    st.migration_state,
                    MigrationState::Verifying | MigrationState::Completed | MigrationState::Failed(_)
                ) {
                    break;
                }
            }
            if let Err(err) = writer_db.execute(&format!(
                "INSERT INTO events VALUES ({i}, '{src_id}', 'c_{i}')"
            )) {
                assert!(
                    err.to_string().contains("write-fenced"),
                    "unexpected concurrent insert error: {err}"
                );
            }
            let upd_id = i - 1500;
            if let Err(err) = writer_db.execute(&format!(
                "UPDATE events SET note = 'u_{upd_id}' WHERE id = {upd_id}"
            )) {
                assert!(
                    err.to_string().contains("write-fenced"),
                    "unexpected concurrent update error: {err}"
                );
            }
        }
    });

    ready.wait();
    db.tenant_manager
        .start_migration(src_id, tgt_id)
        .expect("concurrent SharedSchema migration with fenced cutover must pass verification");
    writer.join().unwrap();

    let status = db.tenant_manager.get_migration_status(src_id, tgt_id).unwrap();
    assert_eq!(status.migration_state, MigrationState::Completed);
    assert!(db
        .tenant_manager
        .verify_migration_consistency(src_id, tgt_id)
        .unwrap());

    let src_agg = db
        .query(
            &format!("SELECT COUNT(*), SUM(id) FROM events WHERE tenant_id = '{src_id}'"),
            &[],
        )
        .unwrap();
    let tgt_agg = db
        .query("SELECT COUNT(*), SUM(id) FROM iso_tgt_conc.events", &[])
        .unwrap();
    assert_eq!(src_agg[0].values, tgt_agg[0].values);
}

#[test]
fn n_l06_schema_per_tenant_to_shared_schema_reordered_tenant_id_first_concurrent_dml() {
    let temp = TempDir::new().unwrap();
    let db = std::sync::Arc::new(EmbeddedDatabase::new(temp.path()).unwrap());
    let src = db
        .tenant_manager
        .register_tenant("iso_src_2c".to_string(), IsolationMode::SchemaPerTenant);
    let tgt = db
        .tenant_manager
        .register_tenant("shared_tgt_2c".to_string(), IsolationMode::SharedSchema);
    let src_id = src.id;
    let tgt_id = tgt.id;

    db.execute("CREATE SCHEMA IF NOT EXISTS iso_src_2c").unwrap();
    db.execute("CREATE TABLE iso_src_2c.accounts (id INT PRIMARY KEY, label TEXT, balance INT)")
        .unwrap();
    // Pre-create SharedSchema target with `tenant_id` at index 0 and reordered columns.
    db.execute("CREATE TABLE accounts (tenant_id TEXT, balance INT, id INT PRIMARY KEY, label TEXT)")
        .unwrap();

    for chunk_start in (1..=1500).step_by(500) {
        let values: String = (chunk_start..(chunk_start + 500))
            .map(|i| format!("({i}, 'init_{i}', {})", i * 10))
            .collect::<Vec<_>>()
            .join(", ");
        db.execute(&format!("INSERT INTO iso_src_2c.accounts VALUES {values}"))
            .unwrap();
    }

    let writer_db = std::sync::Arc::clone(&db);
    let ready = std::sync::Arc::new(std::sync::Barrier::new(2));
    let ready_writer = std::sync::Arc::clone(&ready);
    let writer = std::thread::spawn(move || {
        ready_writer.wait();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if let Some(st) = writer_db.tenant_manager.get_migration_status(src_id, tgt_id) {
                if st.migration_state == MigrationState::Snapshotting && st.changes_replicated >= 10 {
                    break;
                }
                if matches!(
                    st.migration_state,
                    MigrationState::Verifying | MigrationState::Completed | MigrationState::Failed(_)
                ) {
                    return;
                }
            }
            std::thread::yield_now();
        }
        for i in 1501..=1520 {
            if let Err(err) = writer_db.execute(&format!(
                "INSERT INTO iso_src_2c.accounts VALUES ({i}, 'conc_{i}', {})",
                i * 10
            )) {
                assert!(
                    err.to_string().contains("write-fenced"),
                    "unexpected concurrent insert error: {err}"
                );
            }
        }
        for i in 1..=10 {
            if let Err(err) = writer_db.execute(&format!(
                "UPDATE iso_src_2c.accounts SET label = 'upd_{i}', balance = {} WHERE id = {i}",
                i * 100
            )) {
                assert!(
                    err.to_string().contains("write-fenced"),
                    "unexpected concurrent update error: {err}"
                );
            }
        }
        for i in 20..=25 {
            if let Err(err) = writer_db.execute(&format!("DELETE FROM iso_src_2c.accounts WHERE id = {i}")) {
                assert!(
                    err.to_string().contains("write-fenced"),
                    "unexpected concurrent delete error: {err}"
                );
            }
        }
    });

    ready.wait();
    db.tenant_manager
        .start_migration(src_id, tgt_id)
        .expect("SchemaPerTenant -> pre-existing reordered SharedSchema must complete cleanly");
    writer.join().unwrap();

    let status = db.tenant_manager.get_migration_status(src_id, tgt_id).unwrap();
    assert_eq!(status.migration_state, MigrationState::Completed);
    assert!(db
        .tenant_manager
        .verify_migration_consistency(src_id, tgt_id)
        .unwrap());

    let src_rows = db
        .query("SELECT id, label, balance FROM iso_src_2c.accounts ORDER BY id", &[])
        .unwrap();
    let tgt_rows = db
        .query(
            &format!(
                "SELECT id, label, balance FROM accounts WHERE tenant_id = '{tgt_id}' ORDER BY id"
            ),
            &[],
        )
        .unwrap();
    assert_eq!(src_rows.len(), tgt_rows.len());
    for (s, t) in src_rows.iter().zip(tgt_rows.iter()) {
        assert_eq!(s.values, t.values);
    }
}
