#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! End-to-end integration tests for the 5 database branching storage modes
//! (`SOFT`, `HARD`, `EAGER`, `ADAPTIVE`, `EPHEMERAL`), session GUC & config
//! controls, online `ALTER BRANCH`, per-table `DROP TABLE` isolation on `main`,
//! and live ad-hoc + durable HWM storage telemetry.

use heliosdb_nano::{Config, EmbeddedDatabase, Error, Tuple, Value};
use std::time::{Duration, Instant};

fn get_string(row: &Tuple, col: usize) -> String {
    match row.values.get(col) {
        Some(Value::String(s)) => s.clone(),
        other => panic!("expected string at column {col}, got {other:?} in {row:?}"),
    }
}

fn get_i64(row: &Tuple, col: usize) -> i64 {
    match row.values.get(col) {
        Some(Value::Int8(v)) => *v,
        Some(Value::Int4(v)) => i64::from(*v),
        Some(Value::Int2(v)) => i64::from(*v),
        other => panic!("expected integer at column {col}, got {other:?} in {row:?}"),
    }
}

fn opt_i64(row: &Tuple, col: usize) -> Option<i64> {
    match row.values.get(col) {
        Some(Value::Null) | None => None,
        Some(Value::Int8(v)) => Some(*v),
        Some(Value::Int4(v)) => Some(i64::from(*v)),
        Some(Value::Int2(v)) => Some(i64::from(*v)),
        other => panic!("expected nullable integer at column {col}, got {other:?}"),
    }
}

fn sqlstate_of(err: &Error) -> Option<&str> {
    match err {
        Error::Raised { sqlstate, .. } => Some(sqlstate.as_str()),
        _ => None,
    }
}

fn hdb_branch_row(db: &EmbeddedDatabase, name: &str) -> Tuple {
    let rows = db
        .query_params(
            "SELECT * FROM hdb_branches WHERE branch_name = $1",
            &[Value::String(name.to_string())],
        )
        .expect("query hdb_branches");
    rows.into_iter()
        .next()
        .unwrap_or_else(|| panic!("branch '{name}' missing from hdb_branches"))
}

fn seed_two_tables(db: &EmbeddedDatabase, rows_each: i64) {
    db.execute("CREATE TABLE t_survive (id INT PRIMARY KEY, v TEXT)")
        .unwrap();
    db.execute("CREATE TABLE t_drop (id INT PRIMARY KEY, v TEXT)")
        .unwrap();
    for id in 1..=rows_each {
        db.execute(&format!(
            "INSERT INTO t_survive (id, v) VALUES ({id}, 'init_{id}')"
        ))
        .unwrap();
        db.execute(&format!(
            "INSERT INTO t_drop (id, v) VALUES ({id}, 'drop_{id}')"
        ))
        .unwrap();
    }
}

#[test]
fn verbs_with_options_and_alter_set_work_and_validate() {
    let mut config = Config::in_memory();
    config.storage.branch_mode = "soft".to_string();
    config.storage.branch_hydrate_threshold_rows = 3;
    config.storage.branch_detach_rate_limit_mb_sec = 0;
    config.storage.branch_hwm_interval_secs = 1;
    config.storage.branch_ephemeral_default_ttl = "30m".to_string();
    let db = EmbeddedDatabase::with_config(config).unwrap();

    seed_two_tables(&db, 4);

    db.execute("CREATE SOFT BRANCH b_soft FROM main").unwrap();
    db.execute("CREATE HARD DATABASE BRANCH b_hard FROM main WITH (detach_wait = true)")
        .unwrap();
    db.execute("CREATE EAGER BRANCH b_eager FROM main").unwrap();
    db.execute("CREATE ADAPTIVE BRANCH b_adap FROM main WITH (hydrate_threshold_rows = 12)")
        .unwrap();
    db.execute("CREATE EPHEMERAL BRANCH b_eph FROM main").unwrap();

    // Conflicting verb vs WITH (mode = ...) must fail with 22023.
    let err = db
        .execute("CREATE HARD BRANCH bad_conflict FROM main WITH (mode = 'soft')")
        .unwrap_err();
    assert_eq!(sqlstate_of(&err), Some("22023"), "unexpected err: {err}");

    // Matching alias in WITH must succeed.
    db.execute("CREATE HARD BRANCH b_hard_alias FROM main WITH (mode = 'detached', detach_wait = true)")
        .unwrap();

    // Inspect hdb_branches column count (18) and modes.
    let (all_rows, cols) = db.query_with_columns("SELECT * FROM hdb_branches").unwrap();
    assert_eq!(cols.len(), 18, "hdb_branches columns: {cols:?}");
    assert!(all_rows.len() >= 6);

    assert_eq!(get_string(&hdb_branch_row(&db, "main"), 12), "base");
    assert_eq!(get_string(&hdb_branch_row(&db, "b_soft"), 12), "soft");
    assert_eq!(get_string(&hdb_branch_row(&db, "b_hard"), 12), "hard");
    assert_eq!(get_string(&hdb_branch_row(&db, "b_hard"), 13), "detached");
    assert_eq!(get_string(&hdb_branch_row(&db, "b_hard_alias"), 12), "hard");
    assert_eq!(get_string(&hdb_branch_row(&db, "b_hard_alias"), 13), "detached");
    assert_eq!(get_string(&hdb_branch_row(&db, "b_eager"), 12), "eager");
    assert_eq!(get_string(&hdb_branch_row(&db, "b_eager"), 13), "dedup_cow");
    assert_eq!(get_string(&hdb_branch_row(&db, "b_adap"), 12), "adaptive");
    assert_eq!(get_string(&hdb_branch_row(&db, "b_eph"), 12), "ephemeral");

    // Ephemeral branch automatically received an expires_at deadline.
    let eph_row = hdb_branch_row(&db, "b_eph");
    assert!(
        !matches!(eph_row.values.get(5), Some(Value::Null) | None),
        "ephemeral branch must have automatic expires_at: {eph_row:?}"
    );

    // ALTER BRANCH ... SET updates dynamic options and label/expires_at.
    db.execute(
        "ALTER DATABASE BRANCH b_adap SET (hydrate_threshold_rows = 16, detach_rate_limit_mb_sec = 128, expires_in = '2h', label = 'tuned')",
    )
    .unwrap();
    let tuned = hdb_branch_row(&db, "b_adap");
    assert_eq!(get_string(&tuned, 6), "tuned");
    assert!(!matches!(tuned.values.get(5), Some(Value::Null) | None));
}

#[test]
fn session_guc_and_time_travel_off_fallback() {
    let mut config = Config::in_memory();
    config.storage.branch_mode = "adaptive".to_string();
    let db = EmbeddedDatabase::with_config(config).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();

    let rows = db.query("SHOW branch_mode", &[]).unwrap();
    assert_eq!(get_string(&rows[0], 0), "adaptive");

    db.execute("SET branch_mode = 'mvcc'").unwrap();
    assert_eq!(
        get_string(&db.query("SHOW branch_mode", &[]).unwrap()[0], 0),
        "soft"
    );

    db.execute("SET branch_mode = 'detached'").unwrap();
    assert_eq!(
        get_string(&db.query("SHOW branch_mode", &[]).unwrap()[0], 0),
        "hard"
    );

    db.execute("SET heliosdb.branch_mode = 'eager'").unwrap();
    db.execute("CREATE BRANCH guc_eager FROM main").unwrap();
    assert_eq!(get_string(&hdb_branch_row(&db, "guc_eager"), 12), "eager");

    let err = db.execute("SET branch_mode = 'bogus_mode'").unwrap_err();
    assert_eq!(sqlstate_of(&err), Some("22023"), "unexpected err: {err}");

    db.execute("RESET branch_mode").unwrap();
    assert_eq!(
        get_string(&db.query("SHOW branch_mode", &[]).unwrap()[0], 0),
        "adaptive"
    );

    // When time_travel_enabled = false, MVCC modes auto-fall back to eager.
    let mut no_tt = Config::in_memory();
    no_tt.storage.time_travel_enabled = false;
    no_tt.storage.branch_mode = "soft".to_string();
    let db_no_tt = EmbeddedDatabase::with_config(no_tt).unwrap();
    db_no_tt.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();

    assert_eq!(
        get_string(&db_no_tt.query("SHOW branch_mode", &[]).unwrap()[0], 0),
        "eager"
    );
    db_no_tt
        .execute("CREATE SOFT BRANCH b_soft_fallback FROM main")
        .unwrap();
    db_no_tt
        .execute("CREATE ADAPTIVE BRANCH b_adap_fallback FROM main")
        .unwrap();
    db_no_tt.execute("CREATE BRANCH b_default_fallback FROM main").unwrap();
    for name in ["b_soft_fallback", "b_adap_fallback", "b_default_fallback"] {
        let row = hdb_branch_row(&db_no_tt, name);
        assert_eq!(get_string(&row, 12), "eager");
        assert_eq!(get_string(&row, 13), "dedup_cow");
    }
}

#[test]
fn hard_detach_survives_main_drop_supports_diff_and_three_way_merge_and_alter_detach() {
    let mut config = Config::in_memory();
    config.storage.branch_detach_rate_limit_mb_sec = 0;
    let db = EmbeddedDatabase::with_config(config).unwrap();
    seed_two_tables(&db, 5);

    db.execute("CREATE HARD DATABASE BRANCH hard_b FROM main WITH (detach_wait = true)")
        .unwrap();

    // Verify SHOW BRANCHES (11 columns) + hdb_branches telemetry.
    let (show_rows, show_cols) = db.query_with_columns("SHOW BRANCHES").unwrap();
    assert_eq!(show_cols.len(), 11, "SHOW BRANCHES columns: {show_cols:?}");
    let show_hard = show_rows
        .iter()
        .find(|r| get_string(r, 0) == "hard_b")
        .expect("hard_b in SHOW BRANCHES");
    assert_eq!(get_string(show_hard, 5), "hard");
    assert_eq!(get_string(show_hard, 6), "detached");
    assert!(get_i64(show_hard, 7) > 0, "live_bytes should be > 0");
    assert!(get_i64(show_hard, 9) >= get_i64(show_hard, 7), "hwm >= live");

    let hdb_hard = hdb_branch_row(&db, "hard_b");
    let frozen = opt_i64(&hdb_hard, 16).expect("frozen_bytes");
    assert!(frozen > 0, "hard branch must materialize frozen_bytes");
    assert!(get_i64(&hdb_hard, 14) >= frozen);

    // Partial -> full ALTER BRANCH ... DETACH workflow on a SOFT branch.
    db.execute("CREATE SOFT BRANCH partial_b FROM main").unwrap();
    db.execute("ALTER DATABASE BRANCH partial_b DETACH TABLE t_survive WAIT")
        .unwrap();
    let p_status = get_string(&hdb_branch_row(&db, "partial_b"), 13);
    assert!(
        p_status.starts_with("dedup_hydrated(1/"),
        "expected partial hydration status, got {p_status}"
    );
    db.execute("ALTER BRANCH partial_b DETACH WAIT").unwrap();
    let f_row = hdb_branch_row(&db, "partial_b");
    assert_eq!(get_string(&f_row, 12), "hard");
    assert_eq!(get_string(&f_row, 13), "detached");

    // Drop a table on main AND mutate id=1 on main: detached hard_b keeps t_drop untouched.
    db.execute("DROP TABLE t_drop").unwrap();
    db.execute("UPDATE t_survive SET v = 'main_1' WHERE id = 1")
        .unwrap();

    let drop_count = db
        .with_request_branch_scope("hard_b", || {
            let cnt = db.query("SELECT COUNT(*) FROM t_drop", &[])?;
            db.execute("UPDATE t_survive SET v = 'hard_2' WHERE id = 2")?;
            Ok(get_i64(&cnt[0], 0))
        })
        .unwrap();
    assert_eq!(drop_count, 5, "detached branch keeps dropped table rows");

    // Diff must include only the row hard_b actually modified (id = 2), NOT frozen baseline rows.
    let diff = db
        .query("SELECT * FROM hdb_branch_diff('hard_b', 'main')", &[])
        .unwrap();
    let t_survive_diffs: Vec<_> = diff
        .iter()
        .filter(|r| get_string(r, 0) == "t_survive")
        .collect();
    assert_eq!(
        t_survive_diffs.len(),
        1,
        "only id=2 should appear in t_survive diff: {t_survive_diffs:?}"
    );

    // 3-way merge of surviving changes succeeds (wait: drop conflict would occur if t_drop changed; here hard_b did not mutate t_drop!).
    // Re-check exact behavior: if hard_b did NOT mutate t_drop, MERGE BRANCH merges t_survive changes cleanly.
    db.execute("MERGE BRANCH hard_b INTO main").unwrap();
    assert_eq!(
        get_string(
            &db.query("SELECT v FROM t_survive WHERE id = 1", &[]).unwrap()[0],
            0
        ),
        "main_1"
    );
    assert_eq!(
        get_string(
            &db.query("SELECT v FROM t_survive WHERE id = 2", &[]).unwrap()[0],
            0
        ),
        "hard_2"
    );

    // Verify conflict detection & strategy='source_wins' on a HARD branch too.
    db.execute("CREATE HARD BRANCH hard_c FROM main WITH (detach_wait = true)")
        .unwrap();
    db.execute("UPDATE t_survive SET v = 'main_3' WHERE id = 3")
        .unwrap();
    db.with_request_branch_scope("hard_c", || {
        db.execute("UPDATE t_survive SET v = 'hard_3' WHERE id = 3")
    })
    .unwrap();
    assert!(
        db.execute("MERGE BRANCH hard_c INTO main").is_err(),
        "conflicting HARD branch merge must refuse under default fail strategy"
    );
    db.execute("MERGE BRANCH hard_c INTO main WITH (strategy = 'source_wins')")
        .unwrap();
    assert_eq!(
        get_string(
            &db.query("SELECT v FROM t_survive WHERE id = 3", &[]).unwrap()[0],
            0
        ),
        "hard_3"
    );
}

#[test]
fn adaptive_mode_hydrates_only_hot_table_in_background_upon_scan() {
    let mut config = Config::in_memory();
    config.storage.branch_hydrate_threshold_rows = 3;
    config.storage.branch_detach_rate_limit_mb_sec = 0;
    let db = EmbeddedDatabase::with_config(config).unwrap();

    db.execute("CREATE TABLE t_hot (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db.execute("CREATE TABLE t_cold (id INT PRIMARY KEY, v INT)")
        .unwrap();
    for i in 1..=10 {
        db.execute(&format!("INSERT INTO t_hot VALUES ({i}, 10)"))
            .unwrap();
        db.execute(&format!("INSERT INTO t_cold VALUES ({i}, 20)"))
            .unwrap();
    }

    db.execute("CREATE ADAPTIVE BRANCH adap_b FROM main WITH (hydrate_threshold_rows = 3)")
        .unwrap();

    let init_row = hdb_branch_row(&db, "adap_b");
    assert_eq!(get_string(&init_row, 13), "dedup_mvcc");
    assert_eq!(opt_i64(&init_row, 16), Some(0));

    // Mutate >= 4 rows on main (transactional update writes complete version history).
    db.execute("BEGIN").unwrap();
    db.execute("UPDATE t_hot SET v = 99 WHERE id <= 4").unwrap();
    db.execute("COMMIT").unwrap();

    // First scan on adap_b reads pre-update values and triggers background hydration of t_hot only.
    let hot_sum = db
        .with_request_branch_scope("adap_b", || {
            let r = db.query("SELECT SUM(v) FROM t_hot", &[])?;
            Ok(get_i64(&r[0], 0))
        })
        .unwrap();
    assert_eq!(hot_sum, 100);

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let row = hdb_branch_row(&db, "adap_b");
        let status = get_string(&row, 13);
        let frozen = opt_i64(&row, 16).unwrap_or(0);
        if status == "dedup_hydrated(1/2)" && frozen > 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for adaptive hydration; last row={row:?}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    // Verify both hydrated t_hot and untouched t_cold still reflect fork state.
    let (hot2, cold2) = db
        .with_request_branch_scope("adap_b", || {
            let h = get_i64(&db.query("SELECT SUM(v) FROM t_hot", &[])?[0], 0);
            let c = get_i64(&db.query("SELECT SUM(v) FROM t_cold", &[])?[0], 0);
            Ok((h, c))
        })
        .unwrap();
    assert_eq!(hot2, 100);
    assert_eq!(cold2, 200);
}

#[test]
fn ephemeral_mode_fails_closed_without_rescue_when_version_gc_advances() {
    let mut config = Config::in_memory();
    config.storage.version_retention = Some("1s".to_string());
    config.storage.version_gc_interval_secs = Some(0);
    config.storage.branch_ephemeral_default_ttl = "30m".to_string();
    let db = EmbeddedDatabase::with_config(config).unwrap();

    db.execute("CREATE TABLE t_gc (id INT PRIMARY KEY, val INT)")
        .unwrap();
    for id in 1..=5 {
        db.execute(&format!("INSERT INTO t_gc VALUES ({id}, 0)"))
            .unwrap();
    }

    db.execute("CREATE EPHEMERAL BRANCH eph_b FROM main").unwrap();
    db.execute("CREATE SOFT BRANCH soft_b FROM main").unwrap();

    db.execute("BEGIN").unwrap();
    db.execute("UPDATE t_gc SET val = val + 1").unwrap();
    db.execute("COMMIT").unwrap();

    std::thread::sleep(Duration::from_millis(2200));
    db.execute("INSERT INTO t_gc VALUES (100, 0)").unwrap();
    std::thread::sleep(Duration::from_millis(1200));

    db.vacuum_versions().unwrap();

    // SOFT branch must be rescued by lazy delta materialization and keep reading fork rows.
    let soft_rows = db
        .with_request_branch_scope("soft_b", || db.query("SELECT val FROM t_gc ORDER BY id", &[]))
        .unwrap();
    assert_eq!(soft_rows.len(), 5);
    assert!(soft_rows.iter().all(|r| get_i64(r, 0) == 0));

    // EPHEMERAL branch must NOT rescue-copy bytes and must fail closed with SQLSTATE 55000.
    let eph_row = hdb_branch_row(&db, "eph_b");
    assert_eq!(get_string(&eph_row, 13), "expired_gc");
    assert_eq!(
        opt_i64(&eph_row, 15),
        Some(0),
        "ephemeral delta_bytes must stay 0"
    );
    assert_eq!(
        opt_i64(&eph_row, 16),
        Some(0),
        "ephemeral frozen_bytes must stay 0 (zero VersionGc rescue)"
    );

    let err = db.execute("USE BRANCH eph_b").unwrap_err();
    assert_eq!(
        sqlstate_of(&err),
        Some("55000"),
        "expected SQLSTATE 55000 on expired ephemeral branch, got: {err}"
    );
}

#[test]
fn per_table_drop_on_main_isolates_only_dropped_table_on_soft_branch() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    seed_two_tables(&db, 4);

    db.execute("CREATE SOFT BRANCH keep_mvcc FROM main").unwrap();
    db.execute("DROP TABLE t_drop").unwrap();

    let row = hdb_branch_row(&db, "keep_mvcc");
    assert_eq!(
        get_string(&row, 13),
        "dedup_hydrated(1/2)",
        "DROP TABLE t_drop on main should isolate only 1/2 tables: {row:?}"
    );

    let (keep_cnt, drop_cnt) = db
        .with_request_branch_scope("keep_mvcc", || {
            let k = get_i64(&db.query("SELECT COUNT(*) FROM t_survive", &[])?[0], 0);
            let d = get_i64(&db.query("SELECT COUNT(*) FROM t_drop", &[])?[0], 0);
            Ok((k, d))
        })
        .unwrap();
    assert_eq!(keep_cnt, 4);
    assert_eq!(drop_cnt, 4);
}

#[test]
fn live_storage_stats_and_durable_hwm_survive_shrink_restart_and_merge() {
    let dir = tempfile::tempdir().unwrap();
    let payload = "x".repeat(1024);

    {
        let mut config = Config::default();
        config.storage.path = Some(dir.path().to_path_buf());
        config.storage.memory_only = false;
        config.storage.branch_hwm_interval_secs = 1;
        let db = EmbeddedDatabase::with_config(config).unwrap();

        db.execute("CREATE TABLE t_stat (id INT PRIMARY KEY, payload TEXT)")
            .unwrap();
        db.execute("CREATE SOFT BRANCH stat_b FROM main").unwrap();

        db.execute("USE BRANCH stat_b").unwrap();
        db.execute("BEGIN").unwrap();
        for id in 1..=50 {
            db.execute(&format!(
                "INSERT INTO t_stat (id, payload) VALUES ({id}, '{payload}')"
            ))
            .unwrap();
        }
        db.execute("COMMIT").unwrap();
        db.execute("USE BRANCH main").unwrap();

        let stat_row = hdb_branch_row(&db, "stat_b");
        let live_peak = get_i64(&stat_row, 14);
        let delta_peak = opt_i64(&stat_row, 15).expect("delta_bytes");
        let hwm_peak = get_i64(&stat_row, 17);
        assert!(live_peak > 40_000, "live_peak={live_peak}");
        assert!(delta_peak > 40_000, "delta_peak={delta_peak}");
        assert!(hwm_peak >= live_peak, "hwm={hwm_peak} < live={live_peak}");

        // pg_branch_stats() preserves 6 columns with NULL for main and positive counts for stat_b.
        let pg_stats = db.query("SELECT * FROM pg_branch_stats()", &[]).unwrap();
        let main_stat = pg_stats
            .iter()
            .find(|r| get_string(r, 0) == "main")
            .unwrap();
        assert_eq!(main_stat.values[1], Value::Null);
        assert_eq!(main_stat.values[2], Value::Null);
        assert_eq!(main_stat.values[3], Value::Null);

        let b_stat = pg_stats
            .iter()
            .find(|r| get_string(r, 0) == "stat_b")
            .unwrap();
        assert_eq!(b_stat.values.len(), 6);
        assert!(get_i64(b_stat, 1) >= 50, "modified_keys={b_stat:?}");
        assert!(get_i64(b_stat, 2) > 40_000, "storage_bytes={b_stat:?}");
        assert!(get_i64(b_stat, 3) >= 1, "commit_count={b_stat:?}");

        // Delete inserted rows on stat_b: live shrinks, HWM stays at peak.
        db.with_request_branch_scope("stat_b", || {
            db.execute("BEGIN")?;
            db.execute("DELETE FROM t_stat")?;
            db.execute("COMMIT")
        })
        .unwrap();

        let after_del = hdb_branch_row(&db, "stat_b");
        let live_after_del = get_i64(&after_del, 14);
        let hwm_after_del = get_i64(&after_del, 17);
        assert!(
            live_after_del < live_peak,
            "expected live_after_del ({live_after_del}) < live_peak ({live_peak})"
        );
        assert!(
            hwm_after_del >= live_peak,
            "expected hwm_after_del ({hwm_after_del}) >= live_peak ({live_peak})"
        );

        db.close().unwrap();
    }

    // Reopen from disk: verify HWM survived restart, then MERGE and confirm reclaimed + HWM preserved.
    let mut reopen_cfg = Config::default();
    reopen_cfg.storage.path = Some(dir.path().to_path_buf());
    reopen_cfg.storage.memory_only = false;
    reopen_cfg.storage.branch_hwm_interval_secs = 1;
    let db = EmbeddedDatabase::with_config(reopen_cfg).unwrap();

    let reopened = hdb_branch_row(&db, "stat_b");
    let hwm_reopened = get_i64(&reopened, 17);
    assert!(
        hwm_reopened >= 40_000,
        "durable hwm_bytes lost across restart: {reopened:?}"
    );

    db.execute("MERGE BRANCH stat_b INTO main").unwrap();
    let merged = hdb_branch_row(&db, "stat_b");
    assert!(
        get_string(&merged, 4).contains("Merged"),
        "expected Merged state: {merged:?}"
    );
    assert_eq!(get_string(&merged, 13), "reclaimed");
    assert_eq!(get_i64(&merged, 14), 0, "live_bytes after merge should be 0");
    assert!(
        get_i64(&merged, 17) >= 40_000,
        "hwm_bytes must be preserved after merge reclaim: {merged:?}"
    );

    db.close().unwrap();
}
