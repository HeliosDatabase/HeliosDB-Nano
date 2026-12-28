//! GH#45: `dump` and `restore` take `-c/--config`, so a data directory written
//! with encryption at rest can be dumped and restored offline; without the
//! option the error names `--config`. After a key rotation the current key is
//! enough, another key is refused before the target exists, and a backup of an
//! older release opens with the keyring of its source directory.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![cfg(feature = "encryption")]

use heliosdb_nano::cli::{DumpCommand, RestoreCommand};
use heliosdb_nano::storage::dump::{CompressionType, DatabaseInterface, DumpExtraOptions, DumpManager};
use heliosdb_nano::{Config, EmbeddedDatabase, Tuple, Value};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const KEY: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn encrypted_config(dir: &Path, var: &str) -> Config {
    std::env::set_var(var, KEY);
    let mut config = Config::default();
    config.storage.memory_only = false;
    config.storage.path = Some(dir.to_path_buf());
    config.encryption.enabled = true;
    config.encryption.key_source = heliosdb_nano::KeySource::Environment(var.to_string());
    config
}

fn write_toml(path: &Path, var: &str) {
    std::fs::write(
        path,
        format!("[encryption]\nenabled = true\n\n[encryption.key_source]\nEnvironment = \"{var}\"\n"),
    )
    .unwrap();
}

fn render(rows: &[Tuple]) -> Vec<String> {
    rows.iter().map(|t| format!("{:?}", t.values)).collect()
}

fn dump_cmd(data: &Path, out: &Path, config: Option<&Path>) -> DumpCommand {
    DumpCommand {
        output: out.to_path_buf(),
        append: false,
        compression: "zstd".into(),
        connection: None,
        verbose: false,
        data_dir: Some(data.to_path_buf()),
        memory: false,
        config: config.map(Path::to_path_buf),
        format: "binary".into(),
        dialect: "nano".into(),
        tables: None,
        schema_only: false,
        data_only: false,
        exclude_tables: Vec::new(),
    }
}

fn restore_cmd(input: &Path, target: &Path, config: Option<&Path>) -> RestoreCommand {
    RestoreCommand {
        input: input.to_path_buf(),
        target: Some(target.to_path_buf()),
        verify: false,
        connection: None,
        verbose: false,
        no_validate: false,
        config: config.map(Path::to_path_buf),
        tables: None,
        exclude_tables: Vec::new(),
        schema_only: false,
        data_only: false,
        clean: false,
        if_not_exists: false,
    }
}

#[test]
fn dump_and_restore_an_encrypted_directory_with_config() {
    let var = "GH45_DUMP_KEY_ROUNDTRIP";
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let toml = root.path().join("enc.toml");
    let dump = root.path().join("t.heliodump");
    let restored = root.path().join("restored");
    write_toml(&toml, var);

    {
        let db = EmbeddedDatabase::with_config(encrypted_config(&data, var)).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, note TEXT)").unwrap();
        db.execute("INSERT INTO t VALUES (1, 'plain-statement')").unwrap();
        db.execute_params(
            "INSERT INTO t VALUES ($1, $2)",
            &[Value::Int4(2), Value::String("params-statement".into())],
        )
        .unwrap();
    }

    // Without the config the error names the option.
    let err = dump_cmd(&data, &dump, None).execute().unwrap_err().to_string();
    assert!(err.contains("--config"), "error must name --config: {err}");
    let err = restore_cmd(&dump, &data, None).execute().unwrap_err().to_string();
    assert!(!err.is_empty());

    dump_cmd(&data, &dump, Some(&toml)).execute().expect("dump with config");
    restore_cmd(&dump, &restored, Some(&toml))
        .execute()
        .expect("restore with config");

    let db = EmbeddedDatabase::with_config(encrypted_config(&restored, var)).unwrap();
    let expected = vec![
        "[Int4(1), String(\"plain-statement\")]".to_string(),
        "[Int4(2), String(\"params-statement\")]".to_string(),
    ];
    assert_eq!(
        render(&db.query("SELECT id, note FROM t ORDER BY id", &[]).unwrap()),
        expected
    );
    assert_eq!(
        render(
            &db.query_params("SELECT id, note FROM t WHERE id >= $1 ORDER BY id", &[Value::Int4(1)])
                .unwrap()
        ),
        expected
    );
    drop(db);

    // The restored directory is itself encrypted at rest.
    let err = EmbeddedDatabase::new(&restored)
        .err()
        .expect("must refuse without key")
        .to_string();
    assert!(err.contains("written with encryption enabled"), "{err}");
}

#[test]
fn plaintext_directory_still_dumps_without_config() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let dump = root.path().join("p.heliodump");
    let restored = root.path().join("restored");
    {
        let mut config = Config::default();
        config.storage.memory_only = false;
        config.storage.path = Some(data.clone());
        let db = EmbeddedDatabase::with_config(config).unwrap();
        db.execute("CREATE TABLE t (id INT)").unwrap();
        db.execute("INSERT INTO t VALUES (7)").unwrap();
    }
    dump_cmd(&data, &dump, None).execute().unwrap();
    restore_cmd(&dump, &restored, None).execute().unwrap();
    let db = EmbeddedDatabase::new(&restored).unwrap();
    assert_eq!(db.query("SELECT id FROM t", &[]).unwrap().len(), 1);
}

/// `<name>.key` holding `byte` 32 times, and the configuration file that names it.
fn key_and_config(root: &Path, name: &str, byte: u8) -> (PathBuf, PathBuf) {
    let key = root.join(format!("{name}.key"));
    std::fs::write(&key, [byte; 32]).unwrap();
    let toml = root.join(format!("{name}.toml"));
    std::fs::write(
        &toml,
        format!(
            "[encryption]\nenabled = true\n\n[encryption.key_source]\nFile = \"{}\"\n",
            key.display()
        ),
    )
    .unwrap();
    (key, toml)
}

fn open(dir: &Path, toml: &Path) -> EmbeddedDatabase {
    let mut config = Config::from_file(toml).unwrap();
    config.storage.memory_only = false;
    config.storage.path = Some(dir.to_path_buf());
    EmbeddedDatabase::with_config(config).unwrap()
}

/// A directory created under `from`, with a new data key and then `to` as its key-encryption key.
fn rotated_directory(root: &Path, from: &Path, to: &Path) -> PathBuf {
    let data = root.join("data");
    let db = open(&data, from);
    db.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO t VALUES (1), (2), (3)").unwrap();
    db.storage.rotate_data_encryption_key(usize::MAX).unwrap();
    db.execute(&format!(
        "ALTER SYSTEM ROTATE KEY ENCRYPTION KEY TO FILE '{}'",
        to.display()
    ))
    .unwrap();
    data
}

fn cli(args: &[&std::ffi::OsStr]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .args(args)
        .output()
        .unwrap()
}

fn said(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn a_dump_after_rotations_restores_and_verifies_with_the_current_key_only() {
    let root = tempfile::tempdir().unwrap();
    let (old_key, old) = key_and_config(root.path(), "old", 0x31);
    let (new_key, new) = key_and_config(root.path(), "new", 0x32);
    let data = rotated_directory(root.path(), &old, &new_key);
    let dump = root.path().join("t.heliodump");
    dump_cmd(&data, &dump, Some(&new)).execute().unwrap();

    // The old key: refused naming both, and the target is not even created.
    let target = root.path().join("refused");
    let refused = restore_cmd(&dump, &target, Some(&old))
        .execute()
        .unwrap_err()
        .to_string();
    for key in [&old_key, &new_key] {
        let bytes: [u8; 32] = std::fs::read(key).unwrap().try_into().unwrap();
        let fingerprint = heliosdb_nano::crypto::key_fingerprint(&bytes);
        assert!(refused.contains(&fingerprint), "{refused}");
    }
    assert!(!target.exists(), "a refused restore leaves no target behind");

    let restored = root.path().join("restored");
    restore_cmd(&dump, &restored, Some(&new)).execute().unwrap();
    let rows = open(&restored, &new).query("SELECT id FROM t", &[]).unwrap();
    assert_eq!(rows.len(), 3);

    let verify = |config: &Path| {
        cli(&[
            "dump".as_ref(),
            "verify".as_ref(),
            dump.as_ref(),
            "--config".as_ref(),
            config.as_ref(),
        ])
    };
    let good = verify(&new);
    assert!(good.status.success(), "{}", said(&good));
    assert!(!verify(&old).status.success());
}

/// The checkpoint of a rotated database is refused with another key before it is copied.
#[test]
fn a_physical_backup_restored_with_another_key_is_refused_before_it_is_copied() {
    let root = tempfile::tempdir().unwrap();
    let (_, old) = key_and_config(root.path(), "old", 0x41);
    let (new_key, new) = key_and_config(root.path(), "new", 0x42);
    let data = rotated_directory(root.path(), &old, &new_key);
    let mut config = Config::from_file(&new).unwrap();
    config.storage.memory_only = false;
    config.storage.path = Some(data);
    config.dump.dump_dir = root.path().join("backups").display().to_string();
    let db = EmbeddedDatabase::with_config(config).unwrap();
    db.execute("BACKUP DATABASE TO 'copy' WITH (format = 'physical')")
        .unwrap();
    drop(db);
    let copy = root.path().join("backups/copy");

    let target = root.path().join("refused");
    let refused = restore_cmd(&copy, &target, Some(&old))
        .execute()
        .unwrap_err()
        .to_string();
    assert!(refused.contains("fingerprint"), "{refused}");
    assert!(!target.exists());

    let restored = root.path().join("restored");
    restore_cmd(&copy, &restored, Some(&new)).execute().unwrap();
    assert_eq!(open(&restored, &new).query("SELECT id FROM t", &[]).unwrap().len(), 3);
}

/// Up to 5.5.0 a backup was sealed under the data key itself, which only the source directory holds.
#[test]
fn an_older_backup_opens_with_the_keyring_of_its_source_directory() {
    let root = tempfile::tempdir().unwrap();
    let (_, old) = key_and_config(root.path(), "old", 0x51);
    let (new_key, new) = key_and_config(root.path(), "new", 0x52);
    let data = rotated_directory(root.path(), &old, &new_key);
    let dump = root.path().join("old-format.heliodump");
    {
        let db = open(&data, &new);
        let extra = DumpExtraOptions {
            encrypt: Some(false),
            allow_plaintext: true,
            ..DumpExtraOptions::default()
        };
        let clear = root.path().join("clear.heliodump");
        DumpManager::new(root.path().to_path_buf(), CompressionType::Zstd)
            .create_full_dump_v4(&clear, &db, None, &[], false, &extra)
            .unwrap();
        let mut sealed = Vec::new();
        heliosdb_nano::crypto::envelope::encrypt_backup_stream_with_key(
            &mut std::fs::File::open(&clear).unwrap(),
            &mut sealed,
            &db.active_backup_dek().unwrap(),
        )
        .unwrap();
        std::fs::write(&dump, sealed).unwrap();
    }
    let restored = root.path().join("restored");
    let restore = |source: Option<&Path>, config: &Path| {
        let mut args: Vec<&std::ffi::OsStr> = vec![
            "restore".as_ref(),
            "--input".as_ref(),
            dump.as_ref(),
            "--target".as_ref(),
            restored.as_ref(),
            "--config".as_ref(),
            config.as_ref(),
        ];
        if let Some(source) = source {
            args.extend(["--source-data-dir".as_ref(), source.as_os_str()]);
        }
        cli(&args)
    };
    // Without the source directory the error asks for it; with it, the wrong key is named.
    let alone = restore(None, &new);
    assert!(!alone.status.success());
    assert!(said(&alone).contains("--source-data-dir"), "{}", said(&alone));
    let wrong_key = restore(Some(&data), &old);
    assert!(!wrong_key.status.success());
    assert!(said(&wrong_key).contains("fingerprint"), "{}", said(&wrong_key));
    assert!(!restored.exists(), "a refused restore leaves no target behind");

    let good = restore(Some(&data), &new);
    assert!(good.status.success(), "{}", said(&good));
    assert_eq!(open(&restored, &new).query("SELECT id FROM t", &[]).unwrap().len(), 3);
}

/// A physical backup is not copied over a database: the files of the two would mix.
#[test]
fn a_physical_backup_is_not_restored_over_a_database() {
    let root = tempfile::tempdir().unwrap();
    let (_, toml) = key_and_config(root.path(), "one", 0x61);
    let (_, other) = key_and_config(root.path(), "other", 0x62);
    let mut config = Config::from_file(&toml).unwrap();
    config.storage.memory_only = false;
    config.storage.path = Some(root.path().join("data"));
    config.dump.dump_dir = root.path().join("backups").display().to_string();
    let db = EmbeddedDatabase::with_config(config).unwrap();
    db.execute("BACKUP DATABASE TO 'copy' WITH (format = 'physical')")
        .unwrap();
    drop(db);
    let live = root.path().join("live");
    let db = open(&live, &other);
    db.execute("CREATE TABLE precious (id INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO precious VALUES (1)").unwrap();
    drop(db);

    let copy = root.path().join("backups/copy");
    let refused = restore_cmd(&copy, &live, Some(&toml))
        .execute()
        .unwrap_err()
        .to_string();
    assert!(refused.contains("already holds a database"), "{refused}");
    let rows = open(&live, &other).query("SELECT id FROM precious", &[]).unwrap();
    assert_eq!(rows.len(), 1);
}

/// `--source-data-dir` is refused where it would have no effect.
#[test]
fn a_source_directory_is_refused_for_a_server_and_for_a_physical_backup() {
    let root = tempfile::tempdir().unwrap();
    let (_, toml) = key_and_config(root.path(), "one", 0x63);
    let restore = |input: &Path, more: &[&str]| {
        let mut args: Vec<&std::ffi::OsStr> = vec![
            "restore".as_ref(),
            "--input".as_ref(),
            input.as_ref(),
            "--config".as_ref(),
            toml.as_ref(),
            "--source-data-dir".as_ref(),
            root.path().as_ref(),
        ];
        args.extend(more.iter().map(|arg| std::ffi::OsStr::new(*arg)));
        cli(&args)
    };
    let server = restore(&toml, &["--connection", "/nonexistent/socket"]);
    assert_eq!(server.status.code(), Some(2), "{}", said(&server));
    assert!(said(&server).contains("--source-data-dir"), "{}", said(&server));
    let copy = root.path().join("copy");
    std::fs::create_dir(&copy).unwrap();
    let physical = restore(&copy, &[]);
    assert!(!physical.status.success());
    assert!(said(&physical).contains("--source-data-dir"), "{}", said(&physical));
}
