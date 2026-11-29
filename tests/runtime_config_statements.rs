#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

//! `ALTER SYSTEM`, `RELOAD CONFIG` and `SELECT pg_reload_conf()` on an
//! embedded handle.

use heliosdb_nano::runtime_config::{auto_conf_path, KeySource};
use heliosdb_nano::{EmbeddedDatabase, Value};

#[test]
fn alter_system_persists_and_reload_applies_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    db.execute("ALTER SYSTEM SET storage.slow_query_threshold_ms = 5")
        .unwrap();
    let text = std::fs::read_to_string(auto_conf_path(dir.path())).unwrap();
    assert!(text.contains("slow_query_threshold_ms = 5"), "{text}");
    // Not in effect before the reload.
    assert_eq!(db.runtime_config().slow_query_threshold_ms(), Some(1000));

    let rows = db.query("SELECT pg_reload_conf()", &[]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values[0], Value::Boolean(true));
    assert_eq!(db.runtime_config().slow_query_threshold_ms(), Some(5));
    assert_eq!(
        db.runtime_config().source_of("storage.slow_query_threshold_ms"),
        KeySource::AlterSystem
    );

    db.execute("ALTER SYSTEM RESET storage.slow_query_threshold_ms")
        .unwrap();
    db.execute("RELOAD CONFIG").unwrap();
    assert_eq!(db.runtime_config().slow_query_threshold_ms(), Some(1000));
}

#[test]
fn alter_system_refuses_unknown_names_and_bad_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    let unknown = db.execute("ALTER SYSTEM SET storage.no_such_key = 1").unwrap_err();
    assert!(
        unknown.to_string().contains("unrecognized configuration parameter"),
        "{unknown}"
    );
    let bad = db
        .execute("ALTER SYSTEM SET storage.statement_timeout_ms = 'soon'")
        .unwrap_err();
    assert!(bad.to_string().contains("invalid value"), "{bad}");
    assert!(!auto_conf_path(dir.path()).exists());
}

#[test]
fn a_restart_only_key_is_reported_pending() {
    let dir = tempfile::tempdir().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    db.execute("ALTER SYSTEM SET server.max_connections = 50").unwrap();
    let report = db.reload_config().unwrap();
    assert_eq!(report.pending_restart, vec!["server.max_connections".to_string()]);
    assert!(db.runtime_config().pending_restart("server.max_connections"));
}

#[test]
fn reload_applies_the_default_statement_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(db.runtime_config().default_statement_timeout_ms(), None);
    db.execute("ALTER SYSTEM SET performance.query_timeout_secs = 3")
        .unwrap();
    db.execute("RELOAD CONFIG").unwrap();
    assert_eq!(db.runtime_config().default_statement_timeout_ms(), Some(3000));
}

#[test]
fn alter_system_is_refused_in_memory() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let error = db
        .execute("ALTER SYSTEM SET storage.statement_timeout_ms = 5")
        .unwrap_err();
    assert!(error.to_string().contains("in-memory"), "{error}");
}
