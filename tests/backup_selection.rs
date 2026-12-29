//! Backup: which part of a dump is written and restored (`--tables`,
//! `--exclude-table`, `--schema-only`, `--data-only`), and a restore that meets
//! tables the target already holds (refused, `--clean`, `--if-not-exists`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::storage::{DumpOptions, RestoreExisting, RestoreOptions, RestoreReport};
use heliosdb_nano::{EmbeddedDatabase, Result, Value};
use std::path::{Path, PathBuf};
use tempfile::TempDir;

fn rows(db: &EmbeddedDatabase, table: &str) -> Option<usize> {
    db.query(&format!("SELECT * FROM {table}"), &[]).ok().map(|r| r.len())
}

fn three_tables(dir: &Path) -> (EmbeddedDatabase, PathBuf) {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for t in ["a", "b", "c"] {
        db.execute(&format!("CREATE TABLE {t} (id INT PRIMARY KEY, v INT)"))
            .unwrap();
        db.execute(&format!("INSERT INTO {t} VALUES (1, 100), (2, 200)"))
            .unwrap();
    }
    let path = dir.join("three.heliodump");
    db.dump_full(&path).unwrap();
    (db, path)
}

fn restore(db: &mut EmbeddedDatabase, options: RestoreOptions) -> Result<RestoreReport> {
    let manager = db.dump_manager.clone();
    manager.restore(&options, db)
}

fn options(path: &Path) -> RestoreOptions {
    RestoreOptions {
        input_path: path.to_path_buf(),
        ..RestoreOptions::default()
    }
}

#[test]
fn dump_tables_writes_only_the_named_tables() {
    let dir = TempDir::new().unwrap();
    let (src, _) = three_tables(dir.path());
    let path = dir.path().join("part.heliodump");
    src.dump_tables(&path, vec!["a", "c"]).unwrap();
    let mut held = src.verify_dump(&path).unwrap();
    held.sort();
    assert_eq!(held, vec!["a".to_string(), "c".to_string()]);

    let err = src
        .dump_tables(&dir.path().join("bad.heliodump"), vec!["nope"])
        .unwrap_err()
        .to_string();
    assert!(err.contains("nope"), "{err}");
}

#[test]
fn a_binary_dump_leaves_out_the_excluded_tables() {
    let dir = TempDir::new().unwrap();
    let (src, _) = three_tables(dir.path());
    let path = dir.path().join("ex.heliodump");
    let opts = DumpOptions {
        output_path: path.clone(),
        exclude_tables: vec!["b".to_string()],
        ..DumpOptions::default()
    };
    src.dump_manager.dump(&opts, &src).unwrap();
    let mut held = src.verify_dump(&path).unwrap();
    held.sort();
    assert_eq!(held, vec!["a".to_string(), "c".to_string()]);
}

#[test]
fn a_schema_only_binary_dump_restores_empty_tables() {
    let dir = TempDir::new().unwrap();
    let (src, _) = three_tables(dir.path());
    let path = dir.path().join("schema.heliodump");
    let mut opts = DumpOptions {
        output_path: path.clone(),
        ..DumpOptions::default()
    };
    opts.sql.schema_only = true;
    src.dump_manager.dump(&opts, &src).unwrap();

    let mut target = EmbeddedDatabase::new_in_memory().unwrap();
    target.restore_from_dump(&path).unwrap();
    for t in ["a", "b", "c"] {
        assert_eq!(rows(&target, t), Some(0), "{t}");
    }
    // The primary key came with the definition.
    target.execute("INSERT INTO a VALUES (1, 1)").unwrap();
    assert!(target.execute("INSERT INTO a VALUES (1, 2)").is_err());
}

#[test]
fn restore_excludes_tables_and_refuses_unknown_names() {
    let dir = TempDir::new().unwrap();
    let (_src, path) = three_tables(dir.path());

    let mut target = EmbeddedDatabase::new_in_memory().unwrap();
    let report = restore(
        &mut target,
        RestoreOptions {
            exclude_tables: vec!["b".to_string()],
            ..options(&path)
        },
    )
    .unwrap();
    assert_eq!(report.tables_restored, 2);
    assert_eq!(rows(&target, "a"), Some(2));
    assert_eq!(rows(&target, "b"), None);
    assert_eq!(rows(&target, "c"), Some(2));

    let mut other = EmbeddedDatabase::new_in_memory().unwrap();
    let err = restore(
        &mut other,
        RestoreOptions {
            exclude_tables: vec!["zz".to_string()],
            ..options(&path)
        },
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("zz"), "{err}");
    assert_eq!(rows(&other, "a"), None, "nothing is written after a refusal");
}

#[test]
fn schema_only_restore_creates_tables_without_rows() {
    let dir = TempDir::new().unwrap();
    let (_src, path) = three_tables(dir.path());
    let mut target = EmbeddedDatabase::new_in_memory().unwrap();
    let report = restore(
        &mut target,
        RestoreOptions {
            schema_only: true,
            ..options(&path)
        },
    )
    .unwrap();
    assert_eq!(report.rows_restored, 0);
    for t in ["a", "b", "c"] {
        assert_eq!(rows(&target, t), Some(0), "{t}");
    }
}

#[test]
fn data_only_restore_loads_rows_into_existing_tables() {
    let dir = TempDir::new().unwrap();
    let (_src, path) = three_tables(dir.path());
    let mut target = EmbeddedDatabase::new_in_memory().unwrap();
    restore(
        &mut target,
        RestoreOptions {
            schema_only: true,
            ..options(&path)
        },
    )
    .unwrap();
    let report = restore(
        &mut target,
        RestoreOptions {
            data_only: true,
            ..options(&path)
        },
    )
    .unwrap();
    assert_eq!(report.rows_restored, 6);
    for t in ["a", "b", "c"] {
        assert_eq!(rows(&target, t), Some(2), "{t}");
    }

    // Without the tables in the target it is refused, naming them.
    let mut empty = EmbeddedDatabase::new_in_memory().unwrap();
    let err = restore(
        &mut empty,
        RestoreOptions {
            data_only: true,
            ..options(&path)
        },
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("data-only"), "{err}");
}

/// The rows bring their numbers: the column's sequence, which was there and unused,
/// goes on above them.
#[test]
fn data_only_restore_moves_the_sequences_above_the_rows() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("lines.heliodump");
    let table = "CREATE TABLE lines (k TEXT PRIMARY KEY, n SERIAL)";
    let source = EmbeddedDatabase::new_in_memory().unwrap();
    source.execute(table).unwrap();
    source.execute("INSERT INTO lines (k) VALUES ('a'), ('b')").unwrap();
    source.dump_full(&path).unwrap();

    let mut target = EmbeddedDatabase::new_in_memory().unwrap();
    target.execute(table).unwrap();
    restore(
        &mut target,
        RestoreOptions {
            data_only: true,
            ..options(&path)
        },
    )
    .unwrap();
    target.execute("INSERT INTO lines (k) VALUES ('c')").unwrap();
    let numbers = target.query("SELECT n FROM lines ORDER BY k", &[]).unwrap();
    let numbers: Vec<Value> = numbers.into_iter().map(|row| row.values[0].clone()).collect();
    assert_eq!(numbers, vec![Value::Int4(1), Value::Int4(2), Value::Int4(3)]);
}

#[test]
fn a_restore_over_existing_tables_is_refused_before_anything_is_written() {
    let dir = TempDir::new().unwrap();
    let (_src, path) = three_tables(dir.path());
    let mut target = EmbeddedDatabase::new_in_memory().unwrap();
    target.execute("CREATE TABLE b (id INT PRIMARY KEY, w TEXT)").unwrap();
    target.execute("INSERT INTO b VALUES (9, 'mine')").unwrap();

    let err = restore(&mut target, options(&path)).unwrap_err().to_string();
    assert!(err.contains("--clean") && err.contains('b'), "{err}");
    assert_eq!(rows(&target, "a"), None, "a was written before the refusal");
    assert_eq!(rows(&target, "b"), Some(1));
}

#[test]
fn clean_drops_and_recreates_the_tables_the_dump_holds() {
    let dir = TempDir::new().unwrap();
    let (_src, path) = three_tables(dir.path());
    let mut target = EmbeddedDatabase::new_in_memory().unwrap();
    target.execute("CREATE TABLE b (id INT PRIMARY KEY, w TEXT)").unwrap();
    target.execute("INSERT INTO b VALUES (9, 'mine')").unwrap();
    target.execute("CREATE TABLE keep_me (id INT)").unwrap();

    restore(
        &mut target,
        RestoreOptions {
            existing: RestoreExisting::Clean,
            ..options(&path)
        },
    )
    .unwrap();
    assert_eq!(rows(&target, "b"), Some(2));
    assert_eq!(target.query("SELECT v FROM b WHERE id = 1", &[]).unwrap().len(), 1);
    assert_eq!(
        rows(&target, "keep_me"),
        Some(0),
        "a table outside the dump is left alone"
    );
}

#[test]
fn if_not_exists_keeps_the_existing_tables_and_reports_them() {
    let dir = TempDir::new().unwrap();
    let (_src, path) = three_tables(dir.path());
    let mut target = EmbeddedDatabase::new_in_memory().unwrap();
    target.execute("CREATE TABLE b (id INT PRIMARY KEY, w TEXT)").unwrap();
    target.execute("INSERT INTO b VALUES (9, 'mine')").unwrap();

    let report = restore(
        &mut target,
        RestoreOptions {
            existing: RestoreExisting::IfNotExists,
            ..options(&path)
        },
    )
    .unwrap();
    assert_eq!(report.tables_restored, 2);
    assert_eq!(rows(&target, "a"), Some(2));
    assert_eq!(rows(&target, "b"), Some(1), "the existing b is kept as it was");
    assert!(
        report.validation_warnings.iter().any(|w| w.contains("\"b\"")),
        "{:?}",
        report.validation_warnings
    );
}
