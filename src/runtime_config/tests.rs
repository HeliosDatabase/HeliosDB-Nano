#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use super::statement::{is_select_pg_reload_conf, parse, ConfigStatement};
use super::*;

fn persistent_config(dir: &Path) -> Config {
    let mut config = Config::default();
    config.storage.memory_only = false;
    config.storage.path = Some(dir.to_path_buf());
    config
}

#[test]
fn reloadable_keys_are_sorted() {
    for pair in RELOADABLE_KEYS.windows(2) {
        assert!(pair[0] < pair[1]);
    }
    assert_eq!(key_context("storage.statement_timeout_ms"), ParamContext::Sighup);
    assert_eq!(key_context("server.port"), ParamContext::Postmaster);
}

#[test]
fn statements_parse() {
    assert_eq!(
        parse("ALTER SYSTEM SET storage.statement_timeout_ms = 500;")
            .unwrap()
            .unwrap(),
        ConfigStatement::AlterSystem {
            key: "storage.statement_timeout_ms".into(),
            value: Some("500".into())
        }
    );
    assert_eq!(
        parse("alter system set \"server.max_connections\" to 7")
            .unwrap()
            .unwrap(),
        ConfigStatement::AlterSystem {
            key: "server.max_connections".into(),
            value: Some("7".into())
        }
    );
    assert_eq!(
        parse("ALTER SYSTEM SET storage.statement_timeout_ms = DEFAULT")
            .unwrap()
            .unwrap(),
        ConfigStatement::AlterSystem {
            key: "storage.statement_timeout_ms".into(),
            value: None
        }
    );
    assert_eq!(
        parse("ALTER SYSTEM RESET ALL").unwrap().unwrap(),
        ConfigStatement::AlterSystemResetAll
    );
    assert_eq!(parse("RELOAD CONFIG").unwrap().unwrap(), ConfigStatement::Reload);
    assert!(parse("ALTER SYSTEM frobnicate").unwrap().is_err());
    assert!(parse("ALTER TABLE t ADD COLUMN c INT").is_none());
    assert!(parse("SELECT 1").is_none());
    assert!(is_select_pg_reload_conf("select pg_reload_conf( ) ;"));
    assert!(is_select_pg_reload_conf("SELECT pg_catalog.pg_reload_conf()"));
    assert!(!is_select_pg_reload_conf("SELECT pg_reload_conf(), 1"));
}

#[test]
fn values_have_their_natural_type_first() {
    assert_eq!(value_candidates("500")[0], toml::Value::Integer(500));
    assert_eq!(value_candidates("on")[0], toml::Value::Boolean(true));
    assert_eq!(value_candidates("'it''s'")[0], toml::Value::String("it's".into()));
    assert_eq!(value_candidates("'42'")[1], toml::Value::Integer(42));
}

#[test]
fn paths_set_remove_and_flatten() {
    let mut table = toml::Table::new();
    set_path(&mut table, "replication.physical.cascade", toml::Value::Boolean(true)).unwrap();
    set_path(&mut table, "server.port", toml::Value::Integer(5433)).unwrap();
    let flat = flatten(&table);
    assert_eq!(flat.len(), 2);
    assert!(flat.contains_key("replication.physical.cascade"));
    assert!(remove_path(&mut table, "replication.physical.cascade"));
    assert!(!table.contains_key("replication"), "empty sections are pruned");
    assert!(!remove_path(&mut table, "server.nope"));
}

#[test]
fn alter_system_writes_validates_and_reload_applies() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = RuntimeConfig::shared(&persistent_config(dir.path()));
    runtime.attach_config_file(None).unwrap();

    // Unknown key and bad value are refused, and nothing is written.
    let unknown = runtime.alter_system("storage.no_such_key", Some("1")).unwrap_err();
    assert!(
        unknown.to_string().contains("unrecognized configuration parameter"),
        "{unknown}"
    );
    let bad = runtime
        .alter_system("storage.statement_timeout_ms", Some("'soon'"))
        .unwrap_err();
    assert!(bad.to_string().contains("invalid value"), "{bad}");
    assert!(!auto_conf_path(dir.path()).exists());

    // A reloadable key: written, not live until the reload.
    runtime
        .alter_system("storage.statement_timeout_ms", Some("250"))
        .unwrap();
    assert_eq!(runtime.live().storage.statement_timeout_ms, None);
    let text = std::fs::read_to_string(auto_conf_path(dir.path())).unwrap();
    assert!(text.contains("statement_timeout_ms = 250"), "{text}");

    // A restart-only key: reported pending.
    runtime.alter_system("server.max_connections", Some("50")).unwrap();
    let report = runtime.reload().unwrap();
    assert_eq!(runtime.live().storage.statement_timeout_ms, Some(250));
    assert_eq!(report.applied.len(), 1, "{report:?}");
    assert_eq!(report.pending_restart, vec!["server.max_connections".to_string()]);
    assert!(runtime.pending_restart("server.max_connections"));
    assert_eq!(
        runtime.live().server.max_connections,
        Config::default().server.max_connections
    );
    assert_eq!(
        runtime.source_of("storage.statement_timeout_ms"),
        KeySource::AlterSystem
    );
    assert_eq!(runtime.source_of("server.port"), KeySource::Default);

    // RESET ALL removes the file; the next reload goes back to the default.
    runtime.alter_system_reset_all().unwrap();
    assert!(!auto_conf_path(dir.path()).exists());
    runtime.reload().unwrap();
    assert_eq!(runtime.live().storage.statement_timeout_ms, None);
    assert!(!runtime.pending_restart("server.max_connections"));
}

#[test]
fn a_bad_config_file_changes_nothing_on_reload() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("heliosdb.toml");
    std::fs::write(&file, "[storage]\nstatement_timeout_ms = 100\n").unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let mut config = Config::from_file(&file).unwrap();
    config.storage.memory_only = false;
    config.storage.path = Some(data.clone());
    let runtime = RuntimeConfig::shared(&config);
    runtime.attach_config_file(Some(file.clone())).unwrap();
    assert_eq!(runtime.source_of("storage.statement_timeout_ms"), KeySource::ConfigFile);

    std::fs::write(
        &file,
        "[storage]\nstatement_timeout_ms = 200\nslow_query_threshold_ms = \"x\"\n",
    )
    .unwrap();
    let error = runtime.reload().unwrap_err().to_string();
    assert!(error.contains("slow_query_threshold_ms"), "{error}");
    assert_eq!(runtime.live().storage.statement_timeout_ms, Some(100));

    std::fs::write(&file, "[storage]\nstatement_timeout_ms = 200\n").unwrap();
    runtime.reload().unwrap();
    assert_eq!(runtime.live().storage.statement_timeout_ms, Some(200));
}

#[test]
fn command_line_wins_over_auto_conf_after_reload() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = persistent_config(dir.path());
    // What a command-line flag would have set over the files.
    config.storage.statement_timeout_ms = Some(777);
    let runtime = RuntimeConfig::shared(&config);
    runtime.attach_config_file(None).unwrap();
    assert_eq!(
        runtime.source_of("storage.statement_timeout_ms"),
        KeySource::CommandLine
    );
    runtime.alter_system("storage.statement_timeout_ms", Some("5")).unwrap();
    runtime.reload().unwrap();
    assert_eq!(runtime.live().storage.statement_timeout_ms, Some(777));
}

#[test]
fn startup_text_lays_auto_conf_over_the_file() {
    let mut auto = toml::Table::new();
    set_path(&mut auto, "storage.statement_timeout_ms", toml::Value::Integer(9)).unwrap();
    let text = compose_startup_text(Some("[storage]\nstatement_timeout_ms = 1\n"), &auto, None).unwrap();
    let config = Config::from_toml_str(&text).unwrap();
    assert_eq!(config.storage.statement_timeout_ms, Some(9));
}

#[test]
fn secrets_are_not_shown() {
    assert!(is_secret("api.jwt_secret"));
    assert!(is_secret("authentication.jwt_secret"));
    assert!(!is_secret("server.tls_key_path"));
}
