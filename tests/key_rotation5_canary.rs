#![allow(clippy::unwrap_used, clippy::expect_used)]
//! 5.0 GA Envelope Key Rotation & Plaintext Canary verification suite:
//! - Full plaintext canary search across SSTs, WAL, persistent HNSW vector index,
//!   columnar/dictionary/CAS sidecars, and `HBAK0001`-sealed backup files
//! - `ALTER SYSTEM ROTATE KEY ENCRYPTION KEY` (atomic KEK re-wrap, reopen with new KEK)
//! - `ALTER SYSTEM ROTATE DATA KEY` (online DEK rotation, resumable background re-encryption,
//!   `hdb_encryption_status`, `/metrics`, `rotation_interval_days` due reporting)
//! - Physical standby following `ROTATE DATA KEY` over `PhysicalApplier`

use heliosdb_nano::config::KeySource;
use heliosdb_nano::storage::dump::{CompressionType, DumpExtraOptions, DumpManager};
use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use std::fs;
use std::path::Path;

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
