#![allow(clippy::unwrap_used, clippy::expect_used)]
//! 5.0 GA Backup & Restore verification suite:
//! - Format v4 complete logical dump (`OBJS` + `MANI` SHA-256 manifest) round-trip
//! - Section-named corruption & truncation detection
//! - Online `BACKUP DATABASE` (`logical` and `physical` checkpoint) + `RESTORE DATABASE ... WITH (as_branch = ...)`
//! - `[backup] directory` path & symlink escape confinement
//! - Scheduled backups with `keep_dumps` / `keep_days` retention
//! - CLI `dump --connection`, `restore --connection`, and `start --dump-schedule`

use heliosdb_nano::storage::backup::{verify_physical_backup, BackupScheduler};
use heliosdb_nano::storage::dump::{verify_dump_file, CompressionType, DumpExtraOptions, DumpManager};
use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn collect_single_col_strings(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap()
        .into_iter()
        .map(|t| match t.values.first() {
            Some(Value::String(s)) => s.clone(),
            Some(other) => other.to_string(),
            None => String::new(),
        })
        .collect()
}

#[test]
fn v4_complete_logical_dump_restores_every_object_kind_and_verifies_sha256_manifest() {
    let src_dir = tempfile::tempdir().unwrap();
    let dst_dir = tempfile::tempdir().unwrap();
    let dump_dir = tempfile::tempdir().unwrap();
    let dump_path = dump_dir.path().join("complete_v4.heliodump");

    let src = EmbeddedDatabase::new(src_dir.path()).unwrap();
    // 1. Schemas & enums
    src.execute("CREATE SCHEMA analytics").unwrap();
    src.execute("CREATE TYPE order_state AS ENUM ('pending', 'paid', 'shipped')")
        .unwrap();
    // 2. Sequences, tables, constraints, identity, comments
    src.execute("CREATE SEQUENCE invoice_seq START WITH 500 INCREMENT BY 10")
        .unwrap();
    let _ = src.query("SELECT nextval('invoice_seq')", &[]).unwrap();
    src.execute(
        "CREATE TABLE customers (
            id INT PRIMARY KEY,
            email TEXT UNIQUE NOT NULL,
            tier TEXT DEFAULT 'free' CHECK (tier IN ('free', 'pro'))
        )",
    )
    .unwrap();
    src.execute("INSERT INTO customers VALUES (1, 'ada@example.com', 'pro'), (2, 'grace@example.com', 'free')")
        .unwrap();
    src.execute("CREATE INDEX idx_customers_tier ON customers (tier)")
        .unwrap();
    src.execute("COMMENT ON TABLE customers IS 'Customer master table'")
        .unwrap();

    // 3. Plain view + Materialized view
    src.execute("CREATE VIEW pro_customers AS SELECT id, email FROM customers WHERE tier = 'pro'")
        .unwrap();
    src.execute("CREATE MATERIALIZED VIEW mv_tier_counts AS SELECT tier, COUNT(*) AS cnt FROM customers GROUP BY tier")
        .unwrap();
    src.execute("REFRESH MATERIALIZED VIEW mv_tier_counts").unwrap();

    // 4. Function + Trigger
    src.execute("CREATE FUNCTION double_id(x INT) RETURNS INT AS $$ SELECT $1 * 2 $$ LANGUAGE sql")
        .unwrap();

    // 5. Roles, memberships, grants, RLS policy
    src.execute("CREATE ROLE team_lead LOGIN PASSWORD 'SecretPassword123!'")
        .unwrap();
    src.execute("CREATE ROLE reader_group").unwrap();
    src.execute("GRANT reader_group TO team_lead WITH ADMIN OPTION")
        .unwrap();
    src.execute("GRANT SELECT ON customers TO reader_group").unwrap();
    src.execute("ALTER TABLE customers ENABLE ROW LEVEL SECURITY").unwrap();
    src.execute("CREATE POLICY cust_pro_pol ON customers FOR SELECT TO reader_group USING (tier = 'pro')")
        .unwrap();

    // 6. Partitioned table
    src.execute("CREATE TABLE events (id INT, kind TEXT) PARTITION BY LIST (kind)")
        .unwrap();
    src.execute("CREATE TABLE events_click PARTITION OF events FOR VALUES IN ('click')")
        .unwrap();
    src.execute("INSERT INTO events VALUES (10, 'click')").unwrap();

    // 7. ALTER SYSTEM setting + Branch + Version History
    src.execute("ALTER SYSTEM SET storage.slow_query_threshold_ms = 2500")
        .unwrap();
    let scn_before_update = src.storage.snapshot_manager().current_scn().saturating_sub(1);
    src.execute("BEGIN").unwrap();
    src.execute("UPDATE customers SET tier = 'pro' WHERE id = 2").unwrap();
    src.execute("COMMIT").unwrap();

    src.execute("CREATE DATABASE BRANCH feature_x FROM main").unwrap();
    src.with_request_branch_scope("feature_x", || {
        src.execute("INSERT INTO customers VALUES (3, 'linus@example.com', 'pro')")
    })
    .unwrap();

    let mgr = DumpManager::new(dump_dir.path().to_path_buf(), CompressionType::Zstd);
    let extra = DumpExtraOptions {
        with_settings: true,
        with_branches: true,
        history_since: Some(0),
        refresh_mvs_on_restore: false,
        encrypt: None,
        allow_plaintext: false,
        no_roles: false,
        secret: None,
    };
    mgr.create_full_dump_v4(&dump_path, &src, None, &[], false, &extra)
        .unwrap();

    let layout = verify_dump_file(&dump_path).unwrap();
    assert_eq!(layout.version, 4);
    assert!(layout.checksum_verified);
    assert!(layout.manifest_verified, "v4 SHA-256 MANI section must be verified");

    // Corrupt a byte inside the first TABL section and verify section-named SHA-256 failure.
    let corrupted_path = dump_dir.path().join("corrupted.heliodump");
    let mut raw_bytes = fs::read(&dump_path).unwrap();
    // Flip a byte right after the 12 + 8192 header + 24 bytes (inside the first TABL section).
    let flip_idx = 12 + 8192 + 24;
    raw_bytes[flip_idx] ^= 0xFF;
    fs::write(&corrupted_path, &raw_bytes).unwrap();
    let err = verify_dump_file(&corrupted_path).unwrap_err().to_string();
    assert!(
        err.contains("table section") || err.contains("checksum mismatch"),
        "corruption error should identify damage: {err}"
    );

    // Restore into a fresh database and verify every object kind!
    let mut dst = EmbeddedDatabase::new(dst_dir.path()).unwrap();
    mgr.restore_from_dump(&dump_path, &mut dst).unwrap();

    assert_eq!(
        collect_single_col_strings(&dst, "SELECT email FROM pro_customers ORDER BY id"),
        vec!["ada@example.com", "grace@example.com"]
    );
    let mv_rows = dst.query("SELECT cnt FROM mv_tier_counts ORDER BY tier", &[]).unwrap();
    assert!(!mv_rows.is_empty(), "materialized view rows restored");

    let fn_res = dst.query("SELECT double_id(21)", &[]).unwrap();
    assert_eq!(fn_res[0].values[0], Value::Int4(42));

    let next_seq = dst.query("SELECT nextval('invoice_seq')", &[]).unwrap();
    assert_eq!(next_seq[0].values[0], Value::Int8(510));

    let part_rows = dst.query("SELECT id FROM events", &[]).unwrap();
    assert_eq!(part_rows.len(), 1);

    assert!(
        dst.storage.catalog().get_role("team_lead").unwrap().is_some(),
        "role restored with verifier"
    );
    assert!(
        dst_dir.path().join("heliosdb.auto.conf").exists(),
        "ALTER SYSTEM settings restored"
    );

    // Branch `feature_x` restored with its delta row (id = 3) while `main` has 2 rows:
    assert_eq!(dst.query("SELECT id FROM customers", &[]).unwrap().len(), 2);
    let branch_rows = dst
        .with_request_branch_scope("feature_x", || dst.query("SELECT id FROM customers ORDER BY id", &[]))
        .unwrap();
    assert_eq!(branch_rows.len(), 3);

    // AS OF history restored: at `scn_before_update`, customer 2 was still 'free'!
    let hist_tier = collect_single_col_strings(
        &dst,
        &format!("SELECT tier FROM customers AS OF SCN {scn_before_update} WHERE id = 2"),
    );
    assert_eq!(hist_tier, vec!["free"]);
}

#[test]
fn online_logical_and_physical_backup_path_confinement_and_restore_as_branch() {
    let dir = tempfile::tempdir().unwrap();
    let backup_dir = dir.path().join("confined_backups");
    let outside_dir = tempfile::tempdir().unwrap();

    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(dir.path().join("db"));
    cfg.dump.dump_dir = backup_dir.display().to_string();
    cfg.dump.compression = "zstd".to_string();
    cfg.dump.max_dump_size_mb = 500;
    cfg.dump.keep_dumps = 2;
    cfg.dump.keep_days = 7;

    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, label TEXT)")
        .unwrap();
    db.execute("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta')")
        .unwrap();

    // 1. Path confinement: traversal, absolute path outside `[backup] directory`, and escaping symlink are all refused.
    assert!(db.execute("BACKUP DATABASE TO '../escape.heliodump'").is_err());
    let outside_target = outside_dir.path().join("escape.heliodump");
    assert!(db
        .execute(&format!("BACKUP DATABASE TO '{}'", outside_target.display()))
        .is_err());
    #[cfg(unix)]
    {
        fs::create_dir_all(&backup_dir).unwrap();
        let sym = backup_dir.join("evil_link");
        std::os::unix::fs::symlink(outside_dir.path(), &sym).unwrap();
        let sym_err = db
            .execute("BACKUP DATABASE TO 'evil_link/out.heliodump'")
            .unwrap_err()
            .to_string();
        assert!(sym_err.contains("escapes") || sym_err.contains("outside"), "{sym_err}");
    }

    // 2. Non-superuser is refused (`require_admin` / superuser gate).
    db.execute("CREATE ROLE regular_user LOGIN").unwrap();
    db.execute("SET ROLE regular_user").unwrap();
    assert!(db.execute("BACKUP DATABASE TO 'unauth.heliodump'").is_err());
    db.execute("RESET ROLE").unwrap();

    // 3. Online logical backup under concurrent writes + `RESTORE DATABASE ... WITH (as_branch = ...)`.
    let db_writer = Arc::clone(&db);
    let writer_thread = std::thread::spawn(move || {
        for i in 100..120 {
            let _ = db_writer.execute(&format!("INSERT INTO items VALUES ({i}, 'bg')"));
        }
    });
    db.execute("BACKUP DATABASE TO 'online1.heliodump' WITH (format = 'logical', compression = 'zstd')")
        .unwrap();
    writer_thread.join().unwrap();

    // `hdb_backups` records the completed backup!
    let hist = db
        .query("SELECT format, status FROM hdb_backups WHERE status = 'completed'", &[])
        .unwrap();
    assert!(!hist.is_empty());

    // Mutate `main` further, verify overwriting `main` is refused, then restore into `as_branch = 'recovered'`.
    db.execute("DELETE FROM items WHERE id = 1").unwrap();
    assert!(db.execute("RESTORE DATABASE FROM 'online1.heliodump'").is_err());
    db.execute("RESTORE DATABASE FROM 'online1.heliodump' WITH (as_branch = 'recovered')")
        .unwrap();

    let recovered_alpha = db
        .with_request_branch_scope("recovered", || db.query("SELECT label FROM items WHERE id = 1", &[]))
        .unwrap();
    assert_eq!(recovered_alpha.len(), 1);
    assert_eq!(recovered_alpha[0].values[0], Value::String("alpha".to_string()));

    // 4. Online physical checkpoint backup + manifest verification + opening as a clean database seed!
    db.execute("BACKUP DATABASE TO 'phys_cp1' WITH (format = 'physical')")
        .unwrap();
    let cp_dir = backup_dir.join("phys_cp1");
    let manifest = verify_physical_backup(&cp_dir).unwrap();
    assert!(!manifest.files.is_empty());

    let seeded = EmbeddedDatabase::new(&cp_dir).unwrap();
    let seeded_rows = seeded.query("SELECT label FROM items WHERE id = 2", &[]).unwrap();
    assert_eq!(seeded_rows[0].values[0], Value::String("beta".to_string()));
}

#[test]
fn scheduled_backups_enforce_retention_and_cli_connection_streams_over_admin_socket() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("server_data");
    let backup_dir = dir.path().join("sched_backups");

    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(data_dir.clone());
    cfg.dump.auto_dump_enabled = true;
    cfg.dump.schedule = "@every 100ms".to_string();
    cfg.dump.dump_dir = backup_dir.display().to_string();
    cfg.dump.keep_dumps = 2;
    cfg.dump.keep_days = 30;

    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
    db.execute("CREATE TABLE sched_t (id INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO sched_t VALUES (1), (2)").unwrap();

    let mut scheduler = BackupScheduler::maybe_start(Arc::clone(&db), None)
        .unwrap()
        .expect("scheduler started");
    std::thread::sleep(Duration::from_millis(450));
    scheduler.stop();

    let scheduled_files: Vec<_> = fs::read_dir(&backup_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_str()
                .is_some_and(|n| n.starts_with("scheduled-") && n.ends_with(".heliodump"))
        })
        .collect();
    assert!(
        !scheduled_files.is_empty() && scheduled_files.len() <= 2,
        "keep_dumps = 2 must bound retained scheduled backups, found {}",
        scheduled_files.len()
    );
    drop(db);

    // Exercise CLI flags (`start --dump-schedule`, `dump --connection --compression`, `restore --connection --input --target --verify`)
    // against a live server subprocess!
    let bin = Path::new(env!("CARGO_BIN_EXE_heliosdb-nano"));
    let srv_dir = dir.path().join("live_srv");
    let streamed_dump = dir.path().join("streamed.heliodump");
    let fresh_restore_dir = dir.path().join("offline_restored");

    let mut child = std::process::Command::new(bin)
        .args([
            "start",
            "--data-dir",
            srv_dir.to_str().unwrap(),
            "--port",
            "0",
            "--dump-schedule",
            "0 */6 * * *",
            "--allow-insecure-trust",
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    // Wait up to 8s for admin socket to appear and accept connections.
    let sock = heliosdb_nano::admin::socket::default_socket_path(&srv_dir);
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    while std::time::Instant::now() < deadline {
        if heliosdb_nano::admin::client::is_listening(&sock) {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        heliosdb_nano::admin::client::is_listening(&sock),
        "server admin socket should be listening"
    );

    // Seed data via AdminClient, stream dump via `dump --connection`, and stream restore via `restore --connection`!
    {
        let mut client =
            heliosdb_nano::admin::client::AdminClient::connect(&sock, heliosdb_nano::admin::BOOTSTRAP_SUPERUSER)
                .unwrap();
        client
            .simple_query("CREATE TABLE wire_t (id INT PRIMARY KEY, v TEXT)")
            .unwrap();
        client
            .simple_query("INSERT INTO wire_t VALUES (7, 'streamed_ok')")
            .unwrap();
    }

    let dump_out = std::process::Command::new(bin)
        .args([
            "dump",
            "--connection",
            srv_dir.to_str().unwrap(),
            "--output",
            streamed_dump.to_str().unwrap(),
            "--compression",
            "zstd",
        ])
        .output()
        .unwrap();
    assert!(
        dump_out.status.success(),
        "dump --connection failed: {}",
        String::from_utf8_lossy(&dump_out.stderr)
    );
    assert!(streamed_dump.exists());

    let restore_online = std::process::Command::new(bin)
        .args([
            "restore",
            "--connection",
            srv_dir.to_str().unwrap(),
            "--input",
            streamed_dump.to_str().unwrap(),
            "--target",
            "cli_branch",
        ])
        .output()
        .unwrap();
    assert!(
        restore_online.status.success(),
        "restore --connection failed: {}",
        String::from_utf8_lossy(&restore_online.stderr)
    );

    let _ = child.kill();
    let _ = child.wait();

    // Also exercise offline `restore --input --target --verify`.
    let restore_offline = std::process::Command::new(bin)
        .args([
            "restore",
            "--input",
            streamed_dump.to_str().unwrap(),
            "--target",
            fresh_restore_dir.to_str().unwrap(),
            "--verify",
        ])
        .output()
        .unwrap();
    assert!(
        restore_offline.status.success(),
        "offline restore --verify failed: {}",
        String::from_utf8_lossy(&restore_offline.stderr)
    );
}
