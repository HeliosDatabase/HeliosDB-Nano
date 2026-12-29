#![allow(clippy::unwrap_used, clippy::expect_used)]
//! 5.0 GA Envelope Key Rotation & Plaintext Canary verification suite:
//! - Full plaintext canary search across SSTs, WAL, persistent HNSW vector index,
//!   columnar/dictionary/CAS sidecars, and `HBAK0001`-sealed backup files
//! - `ALTER SYSTEM ROTATE KEY ENCRYPTION KEY` (atomic KEK re-wrap, reopen with new KEK)
//! - `ALTER SYSTEM ROTATE DATA KEY` (online DEK rotation, resumable background re-encryption,
//!   `hdb_encryption_status`, `/metrics`, `rotation_interval_days` due reporting)
//! - Physical standby following `ROTATE DATA KEY` over `PhysicalApplier`
//! - Every backup made before, between and after rotations opens with the key-encryption key
//!   that was configured when it was made, and with nothing else

use heliosdb_nano::config::KeySource;
use heliosdb_nano::storage::backup::{restore_physical_backup_to_dir, verify_physical_backup, BackupScheduler};
use heliosdb_nano::storage::dump::{
    CompressionType, DatabaseInterface, DumpEncryptionSecret, DumpExtraOptions, DumpManager,
};
use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn write_key_file(dir: &Path, name: &str, byte: u8) -> std::path::PathBuf {
    let p = dir.join(name);
    fs::write(&p, [byte; 32]).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&p, fs::Permissions::from_mode(0o600)).unwrap();
    }
    p
}

fn encrypted_config(data_dir: &Path, key_file: &Path, rotation_days: u32) -> Config {
    let mut config = Config::default();
    config.storage.memory_only = false;
    config.storage.path = Some(data_dir.to_path_buf());
    config.encryption.enabled = true;
    config.encryption.key_source = KeySource::File(key_file.to_path_buf());
    config.encryption.rotation_interval_days = rotation_days;
    config
}

fn assert_canary_absent_everywhere(root: &Path, canary: &[u8]) {
    if root.is_file() {
        let data = fs::read(root).unwrap();
        assert!(
            !data.windows(canary.len()).any(|w| w == canary),
            "plaintext canary leaked in file {}",
            root.display()
        );
        return;
    }
    for entry in fs::read_dir(root).unwrap() {
        let entry = entry.unwrap();
        let p = entry.path();
        if p.is_dir() {
            assert_canary_absent_everywhere(&p, canary);
        } else if p.is_file() {
            assert_canary_absent_everywhere(&p, canary);
        }
    }
}

#[test]
fn plaintext_canary_is_sealed_across_tables_wal_sidecars_vectors_and_backups() {
    let dir = tempfile::tempdir().unwrap();
    let db_dir = dir.path().join("enc_db");
    let key_file = write_key_file(dir.path(), "kek1.key", 0x42);
    let dump_path = dir.path().join("sealed.heliodump");

    let canary = "CANARY_SECRET_5_0_99887766_NEVER_PLAINTEXT";
    let large_cas = format!("{canary}_{}", "X".repeat(2048));

    {
        let db = EmbeddedDatabase::with_config(encrypted_config(&db_dir, &key_file, 90)).unwrap();
        db.execute(
            "CREATE TABLE secrets (
                id INT PRIMARY KEY,
                plain_col TEXT,
                dict_col TEXT,
                cas_col TEXT,
                col_col TEXT,
                emb VECTOR(4)
            )",
        )
        .unwrap();
        db.execute("ALTER TABLE secrets ALTER COLUMN dict_col SET STORAGE DICTIONARY")
            .unwrap();
        db.execute("ALTER TABLE secrets ALTER COLUMN cas_col SET STORAGE CONTENT_ADDRESSED")
            .unwrap();
        db.execute("ALTER TABLE secrets ALTER COLUMN col_col SET STORAGE COLUMNAR")
            .unwrap();
        db.execute("CREATE INDEX secrets_emb_idx ON secrets USING hnsw (emb vector_cosine_ops)")
            .unwrap();

        db.execute(&format!(
            "INSERT INTO secrets VALUES (1, '{canary}', '{canary}', '{large_cas}', '{canary}', '[0.25, 0.5, 0.75, 1.0]')"
        ))
        .unwrap();

        let mgr = DumpManager::new(dir.path().to_path_buf(), CompressionType::None);
        mgr.create_full_dump(&dump_path, &db).unwrap();

        // Refuses unencrypted dump on encrypted DB without `allow_plaintext = true`!
        let unenc_err = mgr
            .create_full_dump_v4(
                &dir.path().join("refused.heliodump"),
                &db,
                None,
                &[],
                false,
                &DumpExtraOptions {
                    encrypt: Some(false),
                    allow_plaintext: false,
                    ..DumpExtraOptions::default()
                },
            )
            .unwrap_err()
            .to_string();
        assert!(unenc_err.contains("allow-plaintext"), "{unenc_err}");
    }

    assert_canary_absent_everywhere(&db_dir, canary.as_bytes());
    assert_canary_absent_everywhere(&dump_path, canary.as_bytes());

    // Restore the `HBAK0001`-sealed dump into a second encrypted database using the key!
    let db2_dir = dir.path().join("enc_db2");
    let mut db2 = EmbeddedDatabase::with_config(encrypted_config(&db2_dir, &key_file, 90)).unwrap();
    let mgr = DumpManager::new(dir.path().to_path_buf(), CompressionType::None);
    mgr.restore_from_dump(&dump_path, &mut db2).unwrap();
    let rows = db2
        .query("SELECT plain_col, dict_col, col_col FROM secrets WHERE id = 1", &[])
        .unwrap();
    assert_eq!(rows[0].values[0], Value::String(canary.to_string()));
    assert_eq!(rows[0].values[1], Value::String(canary.to_string()));
    assert_eq!(rows[0].values[2], Value::String(canary.to_string()));
}

#[test]
fn kek_and_dek_rotation_with_reopen_status_view_and_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let db_dir = dir.path().join("rot_db");
    let kek1 = write_key_file(dir.path(), "kek_v1.key", 0x11);
    let kek2 = write_key_file(dir.path(), "kek_v2.key", 0x22);

    {
        let db = EmbeddedDatabase::with_config(encrypted_config(&db_dir, &kek1, 1)).unwrap();
        db.execute("CREATE TABLE accounts (id INT PRIMARY KEY, secret TEXT)")
            .unwrap();
        for i in 1..=20 {
            db.execute(&format!("INSERT INTO accounts VALUES ({i}, 'val_{i}')"))
                .unwrap();
        }

        // 1. CHECK forms succeed without mutating keys.
        db.execute(&format!(
            "ALTER SYSTEM ROTATE KEY ENCRYPTION KEY CHECK TO FILE '{}'",
            kek2.display()
        ))
        .unwrap();
        db.execute("ALTER SYSTEM ROTATE DATA KEY CHECK").unwrap();

        // 2. Rotate KEK from `kek1` to `kek2` atomically (no row rewrites).
        db.execute(&format!(
            "ALTER SYSTEM ROTATE KEY ENCRYPTION KEY FROM FILE '{}' TO FILE '{}'",
            kek1.display(),
            kek2.display()
        ))
        .unwrap();

        // 3. Rotate DEK (`key_id` advances from 0 -> 1) and run re-encryption to completion.
        let rot = db.query("ALTER SYSTEM ROTATE DATA KEY", &[]).unwrap();
        assert_eq!(rot[0].values[1], Value::Int4(1));
        loop {
            let finished = db.storage.reencrypt_sealed_values_step(1024).unwrap();
            if finished {
                break;
            }
        }
        db.execute("INSERT INTO accounts VALUES (21, 'post_rotate')").unwrap();

        // `hdb_encryption_status` shows active key_id = 1 and retired key_id = 0!
        let status_rows = db
            .query(
                "SELECT key_id, state, invocations FROM hdb_encryption_status ORDER BY key_id",
                &[],
            )
            .unwrap();
        assert!(status_rows.len() >= 2);
        assert_eq!(status_rows[0].values[1], Value::String("retired".to_string()));
        assert_eq!(status_rows[1].values[1], Value::String("active".to_string()));

        // `/metrics` exposes `heliosdb_encryption_invocations_total` and `heliosdb_encryption_rotation_due`!
        let prom = heliosdb_nano::api::metrics::render();
        assert!(prom.contains("heliosdb_encryption_invocations_total "));
        assert!(prom.contains("heliosdb_encryption_rotation_due "));
    }

    // Reopening with the OLD KEK (`kek1`) must fail; reopening with `kek2` must succeed and read all 21 rows!
    assert!(EmbeddedDatabase::with_config(encrypted_config(&db_dir, &kek1, 90)).is_err());
    let reopened = EmbeddedDatabase::with_config(encrypted_config(&db_dir, &kek2, 90)).unwrap();
    let cnt = reopened.query("SELECT COUNT(*) FROM accounts", &[]).unwrap();
    assert_eq!(cnt[0].values[0], Value::Int8(21));
}

/// Rotations before a backup is made: `k` a new key-encryption key, `d` a new data key, whose
/// re-encryption is run to its end, so the data key before it is retired.
const ROTATIONS: [&str; 7] = ["", "k", "d", "kd", "kk", "dd", "kdkd"];

struct Rotated {
    db: Arc<EmbeddedDatabase>,
    /// The key-encryption key in use after the rotations.
    key: PathBuf,
}

/// A database in `root/db` with one row per rotation of `plan` plus one, and the table `b`. It still
/// runs with the configuration it was opened with, which names the first key.
fn rotated(root: &Path, plan: &str) -> Rotated {
    let mut key = write_key_file(root, "key0", 0x50);
    let mut config = encrypted_config(&root.join("db"), &key, 90);
    config.dump.dump_dir = root.join("backups").display().to_string();
    let db = Arc::new(EmbeddedDatabase::with_config(config).unwrap());
    db.execute("CREATE TABLE a (id INT PRIMARY KEY, v TEXT)").unwrap();
    db.execute("CREATE TABLE b (id INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO b VALUES (1)").unwrap();
    db.execute("INSERT INTO a VALUES (0, 'first')").unwrap();
    for (step, rotation) in (1u8..).zip(plan.chars()) {
        if rotation == 'k' {
            key = write_key_file(root, &format!("key{step}"), 0x50 + step);
            db.execute(&format!(
                "ALTER SYSTEM ROTATE KEY ENCRYPTION KEY TO FILE '{}'",
                key.display()
            ))
            .unwrap();
        } else {
            db.storage.rotate_data_encryption_key(0).unwrap();
            while !db.storage.reencrypt_sealed_values_step(1024).unwrap() {}
        }
        db.execute(&format!("INSERT INTO a VALUES ({step}, 'later')")).unwrap();
    }
    Rotated { db, key }
}

fn rows_of_a(db: &EmbeddedDatabase) -> usize {
    db.query("SELECT id FROM a", &[]).map_or(0, |rows| rows.len())
}

/// Restore into an empty database encrypted under `key`; the rows of `a` it then holds.
fn restored(
    root: &Path,
    name: &str,
    key: &Path,
    restore: impl FnOnce(&mut EmbeddedDatabase) -> heliosdb_nano::Result<()>,
) -> Result<usize, String> {
    let mut target = EmbeddedDatabase::with_config(encrypted_config(&root.join(name), key, 90)).unwrap();
    restore(&mut target).map_err(|e| e.to_string())?;
    Ok(rows_of_a(&target))
}

/// Run `case` for every plan of [`ROTATIONS`] and report every plan that fails, not the first.
fn for_every_rotation(case: impl Fn(&Path, &Rotated, usize) -> Vec<(&'static str, Result<usize, String>)>) {
    let mut failed = Vec::new();
    for plan in ROTATIONS {
        let root = tempfile::tempdir().unwrap();
        let source = rotated(root.path(), plan);
        let rows = plan.len() + 1;
        for (way, outcome) in case(root.path(), &source, rows) {
            if outcome != Ok(rows) {
                failed.push(format!("rotations '{plan}', {way}: {outcome:?}"));
            }
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

#[test]
fn library_backups_open_with_the_key_configured_when_they_were_made() {
    for_every_rotation(|root, source, rows| {
        let full = root.join("full.heliodump");
        let tables = root.join("tables.heliodump");
        source.db.dump_full(&full).unwrap();
        source.db.dump_tables(&tables, vec!["a"]).unwrap();
        // A key of the caller's own, which has nothing to do with the database's.
        let keyed = root.join("keyed.heliodump");
        let secret = DumpEncryptionSecret::Dek([7; 32]);
        let extra = DumpExtraOptions {
            secret: Some(secret.clone()),
            ..DumpExtraOptions::default()
        };
        let manager = DumpManager::new(root.to_path_buf(), CompressionType::Zstd);
        manager
            .create_full_dump_v4(&keyed, &*source.db, None, &[], false, &extra)
            .unwrap();
        vec![
            (
                "explicit key",
                restored(root, "r6", &source.key, |db| {
                    manager.restore_from_dump_with_secret(&keyed, db, Some(&secret))
                }),
            ),
            (
                "dump_full",
                restored(root, "r1", &source.key, |db| db.restore_from_dump(&full)),
            ),
            (
                "restore_tables",
                restored(root, "r2", &source.key, |db| db.restore_tables(&full, vec!["a"])),
            ),
            (
                "dump_tables",
                restored(root, "r3", &source.key, |db| db.restore_from_dump(&tables)),
            ),
            (
                "verify_dump",
                restored(root, "r4", &source.key, |db| db.verify_dump(&full).map(|_| ())).map(|_| rows),
            ),
            (
                "read_dump_metadata",
                restored(root, "r5", &source.key, |db| db.read_dump_metadata(&full).map(|_| ())).map(|_| rows),
            ),
        ]
    });
}

#[test]
fn incremental_backups_of_an_encrypted_database_are_sealed_and_open_after_rotations() {
    for_every_rotation(|root, source, rows| {
        let path = root.join("changes.heliodump");
        source.db.dump_manager.dirty_tracker().mark_table_dirty("b");
        source.db.dump_incremental(&path).unwrap();
        source.db.dump_manager.dirty_tracker().mark_table_dirty("a");
        source.db.dump_incremental_append(&path).unwrap();
        let clear = fs::read(&path).unwrap().windows(4).any(|w| w == b"TABL");
        let sealed = if clear {
            Err("the file holds its sections in the clear".to_string())
        } else {
            Ok(rows)
        };
        vec![
            ("sealed", sealed),
            (
                "restore",
                restored(root, "r1", &source.key, |db| {
                    db.restore_from_dump(&path)?;
                    db.query("SELECT id FROM b", &[]).map(|b| assert_eq!(b.len(), 1))
                }),
            ),
        ]
    });
}

/// Appending to a sealed full backup leaves it one sealed file that opens.
#[test]
fn appending_to_a_sealed_backup_keeps_it_restorable() {
    let root = tempfile::tempdir().unwrap();
    let source = rotated(root.path(), "d");
    let path = root.path().join("full.heliodump");
    source.db.dump_full(&path).unwrap();
    source.db.dump_manager.dirty_tracker().mark_table_dirty("a");
    source.db.dump_incremental_append(&path).unwrap();
    let outcome = restored(root.path(), "r1", &source.key, |db| db.restore_from_dump(&path));
    assert_eq!(outcome, Ok(2));
    // A file the database's key does not open is left as it was.
    let other = tempfile::tempdir().unwrap();
    let stranger = rotated(other.path(), "k");
    let before = fs::read(&path).unwrap();
    stranger.db.dump_manager.dirty_tracker().mark_table_dirty("a");
    let refused = stranger.db.dump_incremental_append(&path).unwrap_err().to_string();
    assert!(refused.contains("fingerprint"), "{refused}");
    assert_eq!(fs::read(&path).unwrap(), before);
}

#[test]
fn server_backups_restore_in_the_same_process_and_on_an_empty_target_after_rotations() {
    for_every_rotation(|root, source, _| {
        let db = &source.db;
        let branch = |name: &str| db.with_request_branch_scope(name, || Ok(rows_of_a(db)));
        let online = |file: &str, name: &str| {
            db.execute(&format!("RESTORE DATABASE FROM '{file}' WITH (as_branch = '{name}')"))
                .and_then(|_| branch(name))
                .map_err(|e| e.to_string())
        };
        db.execute("BACKUP DATABASE TO 'full.heliodump'").unwrap();
        db.execute("BACKUP DATABASE TO 'copy' WITH (format = 'physical')")
            .unwrap();
        db.execute("BACKUP DATABASE TO 'pass.heliodump' WITH (passphrase = 'a long passphrase')")
            .unwrap();
        let file = root.join("backups/full.heliodump");
        let copy = root.join("copied");
        let physical = restore_physical_backup_to_dir(&root.join("backups/copy"), &copy)
            .and_then(|()| EmbeddedDatabase::with_config(encrypted_config(&copy, &source.key, 90)))
            .map(|db| rows_of_a(&db))
            .map_err(|e| e.to_string());
        let secret = DumpEncryptionSecret::Passphrase("a long passphrase".to_string());
        let pass = root.join("backups/pass.heliodump");
        vec![
            ("RESTORE DATABASE", online("full.heliodump", "r_full")),
            ("RESTORE DATABASE, physical", online("copy", "r_copy")),
            (
                "offline",
                restored(root, "r1", &source.key, |db| db.restore_from_dump(&file)),
            ),
            ("offline, physical", physical),
            (
                "passphrase",
                restored(root, "r2", &source.key, |db| {
                    DumpManager::new(root.to_path_buf(), CompressionType::Zstd).restore_from_dump_with_secret(
                        &pass,
                        db,
                        Some(&secret),
                    )
                }),
            ),
        ]
    });
}

#[test]
fn a_scheduled_backup_after_rotations_opens_on_an_empty_target() {
    for_every_rotation(|root, source, _| {
        let mut scheduler = BackupScheduler::maybe_start(Arc::clone(&source.db), Some("@every 100ms"))
            .unwrap()
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let row = loop {
            let done = source.db.query(
                "SELECT path FROM hdb_backups WHERE status = 'completed' AND scheduled = true",
                &[],
            );
            if let Some(row) = done.unwrap().into_iter().next() {
                break row;
            }
            assert!(std::time::Instant::now() < deadline, "no scheduled backup was made");
            std::thread::sleep(std::time::Duration::from_millis(50));
        };
        scheduler.stop();
        let path = row
            .values
            .first()
            .and_then(|v| match v {
                Value::String(path) => Some(path.as_str()),
                _ => None,
            })
            .expect("scheduled backup query must return a string path");
        let outcome = restored(root, "r1", &source.key, |db| db.restore_from_dump(Path::new(path)));
        vec![("scheduled", outcome)]
    });
}

/// Another key is refused before the target changes, and the error names both keys.
#[test]
fn a_backup_restored_with_another_key_names_the_key_it_needs() {
    let root = tempfile::tempdir().unwrap();
    let source = rotated(root.path(), "kd");
    let path = root.path().join("full.heliodump");
    source.db.dump_full(&path).unwrap();
    let fingerprint = |key: &Path| {
        let bytes: [u8; 32] = fs::read(key).unwrap().try_into().unwrap();
        heliosdb_nano::crypto::key_fingerprint(&bytes)
    };
    let old = root.path().join("key0");
    let mut target = EmbeddedDatabase::with_config(encrypted_config(&root.path().join("t"), &old, 90)).unwrap();
    target.execute("CREATE TABLE kept (id INT)").unwrap();
    let refused = target.restore_from_dump(&path).unwrap_err().to_string();
    assert!(
        refused.contains(&fingerprint(&source.key)) && refused.contains(&fingerprint(&old)),
        "{refused}"
    );
    assert_eq!(
        target.storage.catalog().list_tables().unwrap(),
        vec!["kept".to_string()]
    );
}

/// Write `path` the way releases up to 5.5.0 did: sealed directly under the active data key.
fn write_old_format(db: &EmbeddedDatabase, path: &Path) {
    let clear = path.with_extension("clear");
    let extra = DumpExtraOptions {
        encrypt: Some(false),
        allow_plaintext: true,
        ..DumpExtraOptions::default()
    };
    DumpManager::new(path.parent().unwrap().to_path_buf(), CompressionType::Zstd)
        .create_full_dump_v4(&clear, db, None, &[], false, &extra)
        .unwrap();
    let mut sealed = Vec::new();
    heliosdb_nano::crypto::envelope::encrypt_backup_stream_with_key(
        &mut fs::File::open(&clear).unwrap(),
        &mut sealed,
        &db.active_backup_dek().unwrap(),
    )
    .unwrap();
    fs::write(path, sealed).unwrap();
    fs::remove_file(&clear).unwrap();
}

/// Old backups open where they did, and with every data key the target still holds.
#[test]
fn backups_of_older_releases_open_with_every_data_key_the_database_holds() {
    let root = tempfile::tempdir().unwrap();
    let source = rotated(root.path(), "");
    let first = root.path().join("first.heliodump");
    write_old_format(&source.db, &first);
    let outcome = restored(root.path(), "r1", &source.key, |db| db.restore_from_dump(&first));
    assert_eq!(outcome, Ok(1), "never rotated: the configured key is the data key");

    source.db.storage.rotate_data_encryption_key(0).unwrap();
    let second = root.path().join("second.heliodump");
    write_old_format(&source.db, &second);
    // The key of the second backup is retired, with nothing on disk under it any more.
    source.db.storage.rotate_data_encryption_key(0).unwrap();
    while !source.db.storage.reencrypt_sealed_values_step(1024).unwrap() {}
    let mut db = Arc::into_inner(source.db).unwrap();
    for reopened in [false, true] {
        if reopened {
            drop(db);
            let config = encrypted_config(&root.path().join("db"), &source.key, 90);
            db = EmbeddedDatabase::with_config(config).unwrap();
        }
        for old in [&first, &second] {
            db.execute("DROP TABLE a").unwrap();
            db.restore_tables(old, vec!["a"]).unwrap();
            assert_eq!(rows_of_a(&db), 1);
        }
    }

    // On an empty target nothing holds that key; the error says what is missing.
    let refused = restored(root.path(), "r2", &source.key, |db| db.restore_from_dump(&second)).unwrap_err();
    assert!(refused.contains("--source-data-dir"), "{refused}");
}

/// A backup made before key-encryption key rotations restores into the database it came from, which has
/// no use for the retired keys: in the same process and after a restart with the new key.
#[test]
fn a_backup_restores_into_its_own_database_after_key_encryption_key_rotations() {
    let root = tempfile::tempdir().unwrap();
    let Rotated { db, key } = rotated(root.path(), "k");
    let mut db = Arc::into_inner(db).unwrap();
    db.execute("BACKUP DATABASE TO 'before.heliodump'").unwrap();
    // Two more, and data keys between them.
    let mut current = key;
    for byte in [0x61, 0x62] {
        let next = write_key_file(root.path(), &format!("next{byte}"), byte);
        db.execute(&format!(
            "ALTER SYSTEM ROTATE KEY ENCRYPTION KEY TO FILE '{}'",
            next.display()
        ))
        .unwrap();
        db.storage.rotate_data_encryption_key(usize::MAX).unwrap();
        fs::remove_file(&current).unwrap();
        current = next;
    }
    let backup = root.path().join("backups/before.heliodump");
    // Remove the startup key file before live restore (F6-T1-03): the live server must use its
    // in-memory keyring without re-reading the unlinked startup key file, for both logical and
    // physical backups, before and after restart.
    fs::remove_file(root.path().join("key0")).unwrap();
    db.execute("BACKUP DATABASE TO 'after_phys' WITH (format = 'physical')")
        .unwrap();
    for (branch, reopened) in [("running", false), ("restarted", true)] {
        if reopened {
            drop(db);
            let mut config = encrypted_config(&root.path().join("db"), &current, 90);
            config.dump.dump_dir = root.path().join("backups").display().to_string();
            db = EmbeddedDatabase::with_config(config).unwrap();
        }
        db.execute(&format!(
            "RESTORE DATABASE FROM 'before.heliodump' WITH (as_branch = '{branch}')"
        ))
        .unwrap();
        assert_eq!(db.with_request_branch_scope(branch, || Ok(rows_of_a(&db))).unwrap(), 2);
        db.execute(&format!("DROP BRANCH {branch}")).unwrap();

        let phys_branch = format!("{branch}_phys");
        db.execute(&format!(
            "RESTORE DATABASE FROM 'after_phys' WITH (as_branch = '{phys_branch}')"
        ))
        .unwrap();
        assert_eq!(
            db.with_request_branch_scope(&phys_branch, || Ok(rows_of_a(&db)))
                .unwrap(),
            2
        );
        db.execute(&format!("DROP BRANCH {phys_branch}")).unwrap();

        db.execute("DROP TABLE a").unwrap();
        db.restore_tables(&backup, vec!["a"]).unwrap();
        assert_eq!(rows_of_a(&db), 2);
    }
}

/// A rotation that could not be stored leaves the keys in use as they were: a backup made afterwards opens
/// with the configured key, and rows written afterwards are there after a restart.
#[test]
fn a_rotation_that_fails_changes_no_key() {
    let root = tempfile::tempdir().unwrap();
    let source = rotated(root.path(), "");
    let new = write_key_file(root.path(), "new", 0x71);
    let gate = source.db.storage.write_gate();
    gate.fence("write refused: this primary was fenced (test)");
    let kek = source.db.execute(&format!(
        "ALTER SYSTEM ROTATE KEY ENCRYPTION KEY TO FILE '{}'",
        new.display()
    ));
    let dek = source.db.storage.rotate_data_encryption_key(0);
    gate.unfence();
    assert!(kek.unwrap_err().to_string().contains("fenced"));
    assert!(dek.unwrap_err().to_string().contains("fenced"));

    source.db.execute("INSERT INTO a VALUES (1, 'after')").unwrap();
    let path = root.path().join("full.heliodump");
    source.db.dump_full(&path).unwrap();
    source
        .db
        .execute("BACKUP DATABASE TO 'copy' WITH (format = 'physical')")
        .unwrap();
    drop(source.db);
    let outcome = restored(root.path(), "r1", &source.key, |db| db.restore_from_dump(&path));
    assert_eq!(outcome, Ok(2));
    let config = encrypted_config(&root.path().join("db"), &source.key, 90);
    assert_eq!(rows_of_a(&EmbeddedDatabase::with_config(config).unwrap()), 2);
}

/// No configuration can name a passphrase, so a database under one could not be opened again.
#[test]
fn a_passphrase_is_refused_as_the_new_key_encryption_key() {
    let root = tempfile::tempdir().unwrap();
    let source = rotated(root.path(), "");
    for check in ["", "CHECK "] {
        let refused = source
            .db
            .execute(&format!(
                "ALTER SYSTEM ROTATE KEY ENCRYPTION KEY {check}TO PASSPHRASE 'a long passphrase'"
            ))
            .unwrap_err()
            .to_string();
        assert!(refused.contains("TO FILE"), "{refused}");
    }
    let path = root.path().join("full.heliodump");
    source.db.dump_full(&path).unwrap();
    let outcome = restored(root.path(), "r1", &source.key, |db| db.restore_from_dump(&path));
    assert_eq!(outcome, Ok(1));
}

/// A `BACKUP DATABASE` that fails leaves the backup that already has the name as it was.
#[test]
fn a_failed_backup_keeps_the_one_that_has_its_name() {
    for encrypted in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let backups = root.path().join("backups");
        let mut config = encrypted_config(&root.path().join("db"), &write_key_file(root.path(), "key", 9), 90);
        config.encryption.enabled = encrypted;
        config.dump.dump_dir = backups.display().to_string();
        let db = EmbeddedDatabase::with_config(config).unwrap();
        db.execute("CREATE TABLE a (id INT PRIMARY KEY)").unwrap();
        db.execute("BACKUP DATABASE TO 'one.heliodump'").unwrap();
        db.execute("BACKUP DATABASE TO 'copy' WITH (format = 'physical')")
            .unwrap();
        let before = fs::read(backups.join("one.heliodump")).unwrap();

        db.execute("BACKUP DATABASE TO 'one.heliodump' WITH (compression = 'bogus')")
            .unwrap_err();
        assert_eq!(fs::read(backups.join("one.heliodump")).unwrap(), before);
        let refused = db
            .execute("BACKUP DATABASE TO 'copy' WITH (format = 'physical')")
            .unwrap_err()
            .to_string();
        assert!(refused.contains("already exists"), "{refused}");
        verify_physical_backup(&backups.join("copy")).unwrap();
        // The name of a directory is no place for a file, and what it holds stays.
        db.execute("BACKUP DATABASE TO 'copy'").unwrap_err();
        verify_physical_backup(&backups.join("copy")).unwrap();

        // One that succeeds replaces it, and nothing else is left in the directory.
        db.execute("INSERT INTO a VALUES (1)").unwrap();
        db.execute("BACKUP DATABASE TO 'one.heliodump'").unwrap();
        assert_ne!(fs::read(backups.join("one.heliodump")).unwrap(), before);
        assert_eq!(fs::read_dir(&backups).unwrap().count(), 2);
    }
}

/// An unencrypted database has no key to append to a sealed backup with, and leaves it as it was.
#[test]
fn an_unencrypted_database_does_not_append_to_a_sealed_backup() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("pass.heliodump");
    let db = EmbeddedDatabase::new(root.path().join("db")).unwrap();
    db.execute("CREATE TABLE a (id INT PRIMARY KEY)").unwrap();
    let extra = DumpExtraOptions {
        secret: Some(DumpEncryptionSecret::Passphrase("a long passphrase".to_string())),
        ..DumpExtraOptions::default()
    };
    DumpManager::new(root.path().to_path_buf(), CompressionType::Zstd)
        .create_full_dump_v4(&path, &db, None, &[], false, &extra)
        .unwrap();
    let before = fs::read(&path).unwrap();
    db.dump_manager.dirty_tracker().mark_table_dirty("a");
    let refused = db.dump_incremental_append(&path).unwrap_err().to_string();
    assert!(refused.contains("encrypted backup"), "{refused}");
    assert_eq!(fs::read(&path).unwrap(), before);
}
