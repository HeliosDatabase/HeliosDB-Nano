#![allow(clippy::unwrap_used, clippy::expect_used)]
//! 5.0 GA History Reserved Disk Budget, Compaction, & Rename-Following `AS OF` suite:
//! - Reserved history budget (`storage.history_reserved_bytes`, `storage.history_reserved_volume_percent`,
//!   `storage.history_warn_fill_ratio`), early warning, round-robin oldest-snapshot purge,
//!   `COMPACT HISTORY`, `SHOW history_horizon`, `hdb_table_stats`, and horizon error
//! - Per-table `ALTER TABLE ... SET (history_retention = ...)`
//! - `SELECT ... AS OF` across single and chained `ALTER TABLE ... RENAME TO ...`

use heliosdb_nano::storage::version_gc::version_storage_stats;
use heliosdb_nano::{Config, EmbeddedDatabase, Value};

#[test]
fn reserved_history_budget_warns_compacts_purges_round_robin_and_persists_horizon() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("budget_db");

    let horizon_before_restart = {
        let mut config = Config::default();
        config.storage.memory_only = false;
        config.storage.path = Some(db_path.clone());
        config.storage.history_reserved_bytes = Some(4_096);
        config.storage.history_reserved_volume_percent = Some(50.0);
        config.storage.history_warn_fill_ratio = 0.25;

        let db = EmbeddedDatabase::with_config(config).unwrap();
        db.execute("CREATE TABLE alpha (id INT PRIMARY KEY, payload TEXT)")
            .unwrap();
        db.execute("CREATE TABLE beta (id INT PRIMARY KEY, payload TEXT)")
            .unwrap();
        db.execute("INSERT INTO alpha VALUES (1, 'init_a')").unwrap();
        db.execute("INSERT INTO beta VALUES (1, 'init_b')").unwrap();

        let very_old_scn = db.storage.current_timestamp();

        // Generate multiple version snapshots on both tables so history exceeds 4 KiB budget.
        for round in 1..=25 {
            let blob = format!("round_{round}_{}", "Z".repeat(180));
            db.execute("BEGIN").unwrap();
            db.execute(&format!("UPDATE alpha SET payload = '{blob}' WHERE id = 1"))
                .unwrap();
            db.execute(&format!("UPDATE beta SET payload = '{blob}' WHERE id = 1"))
                .unwrap();
            db.execute("COMMIT").unwrap();
        }

        let before = version_storage_stats(&db.storage.db()).unwrap();
        assert!(before.approx_bytes > 4_096, "history exceeded budget before cycle");

        let purge = db.storage.version_gc().enforce_reserved_budget().unwrap();
        assert!(purge.warned_fill, "early fill warning should trigger");
        assert!(purge.versions_purged > 0, "oldest versions should be purged");
        assert!(purge.new_horizon.unwrap_or(0) > very_old_scn);

        // Writes NEVER fail because history was full:
        db.execute("UPDATE alpha SET payload = 'still_writable' WHERE id = 1")
            .unwrap();

        // On-demand `COMPACT HISTORY` and `SHOW history_horizon` and `hdb_table_stats`:
        db.execute("COMPACT HISTORY alpha").unwrap();
        db.execute("COMPACT HISTORY").unwrap();

        let show_rows = db.query("SHOW history_horizon", &[]).unwrap();
        let reported_horizon: u64 = match &show_rows[0].values[0] {
            Value::String(s) => s.parse().unwrap(),
            other => panic!("unexpected SHOW history_horizon value: {other:?}"),
        };
        assert!(reported_horizon > very_old_scn);

        let tstats = db
            .query(
                "SELECT table_name, history_horizon FROM hdb_table_stats ORDER BY table_name",
                &[],
            )
            .unwrap();
        assert_eq!(tstats.len(), 2);

        // `AS OF` before the purged horizon returns a clear error naming the horizon!
        let err = db
            .query(&format!("SELECT payload FROM alpha AS OF SCN {very_old_scn}"), &[])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(&reported_horizon.to_string())
                || err.to_ascii_lowercase().contains("horizon")
                || err.to_ascii_lowercase().contains("watermark")
                || err.to_ascii_lowercase().contains("garbage"),
            "AS OF before horizon must report horizon clearly: {err}"
        );

        // Per-table `history_retention` override:
        db.execute("ALTER TABLE alpha SET (history_retention = '1s')").unwrap();
        assert_eq!(
            db.storage.version_gc().get_table_history_retention("alpha").unwrap(),
            Some(1)
        );
        db.execute("ALTER TABLE alpha RESET (history_retention)").unwrap();
        assert_eq!(
            db.storage.version_gc().get_table_history_retention("alpha").unwrap(),
            None
        );

        reported_horizon
    };

    // Reopen with default config — persisted budget AND horizon survive restart!
    let reopened = EmbeddedDatabase::new(&db_path).unwrap();
    assert_eq!(reopened.storage.version_gc().reserved_budget_bytes(), Some(4_096));
    assert_eq!(reopened.storage.version_gc().history_horizon(), horizon_before_restart);
}

#[test]
fn as_of_follows_table_identity_across_single_and_chained_renames() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE ledger_v1 (id INT PRIMARY KEY, amount INT)")
        .unwrap();
    db.execute("INSERT INTO ledger_v1 VALUES (1, 100), (2, 200)").unwrap();
    let scn_v1_initial = db.storage.snapshot_manager().current_scn().saturating_sub(1);

    db.execute("BEGIN").unwrap();
    db.execute("UPDATE ledger_v1 SET amount = 150 WHERE id = 1").unwrap();
    db.execute("COMMIT").unwrap();
    let scn_v1_updated = db.storage.snapshot_manager().current_scn().saturating_sub(1);

    // First rename: ledger_v1 -> ledger_v2
    db.execute("ALTER TABLE ledger_v1 RENAME TO ledger_v2").unwrap();
    // Create an unrelated table reusing the vacated name `ledger_v1`!
    db.execute("CREATE TABLE ledger_v1 (id INT PRIMARY KEY, note TEXT)")
        .unwrap();
    db.execute("INSERT INTO ledger_v1 VALUES (1, 'unrelated')").unwrap();

    db.execute("BEGIN").unwrap();
    db.execute("UPDATE ledger_v2 SET amount = 999 WHERE id = 2").unwrap();
    db.execute("COMMIT").unwrap();
    let scn_v2_updated = db.storage.snapshot_manager().current_scn().saturating_sub(1);

    // Second rename: ledger_v2 -> ledger_current
    db.execute("ALTER TABLE ledger_v2 RENAME TO ledger_current").unwrap();

    // Query `ledger_current` AS OF all three past points in time!
    let at_initial = db
        .query(
            &format!("SELECT id, amount FROM ledger_current AS OF SCN {scn_v1_initial} ORDER BY id"),
            &[],
        )
        .unwrap();
    assert_eq!(at_initial.len(), 2);
    assert_eq!(at_initial[0].values[1], Value::Int4(100));
    assert_eq!(at_initial[1].values[1], Value::Int4(200));

    let at_v1_upd = db
        .query(
            &format!("SELECT id, amount FROM ledger_current AS OF SCN {scn_v1_updated} ORDER BY id"),
            &[],
        )
        .unwrap();
    assert_eq!(at_v1_upd[0].values[1], Value::Int4(150));
    assert_eq!(at_v1_upd[1].values[1], Value::Int4(200));

    let at_v2_upd = db
        .query(
            &format!("SELECT id, amount FROM ledger_current AS OF SCN {scn_v2_updated} ORDER BY id"),
            &[],
        )
        .unwrap();
    assert_eq!(at_v2_upd[0].values[1], Value::Int4(150));
    assert_eq!(at_v2_upd[1].values[1], Value::Int4(999));
}
