#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::config::{Config, ConfigWarningKind};

#[test]
fn oracle_port_is_an_unknown_key_now() {
    let (_, warnings) = Config::load_report("[server]\noracle_port = 1521\n").unwrap();
    assert_eq!(warnings.len(), 1, "{warnings:#?}");
    assert_eq!(warnings[0].kind, ConfigWarningKind::UnknownKey);
    assert!(Config::from_toml_str_with("[server]\noracle_port = 1521\n", true).is_err());
}

#[test]
fn query_timeout_secs_is_a_live_key() {
    let (config, warnings) = Config::load_report(
        r#"[server]
listen_addr = "127.0.0.1"
[performance]
query_timeout_secs = 7
"#,
    )
    .unwrap();
    assert!(warnings.is_empty(), "{warnings:#?}");
    assert_eq!(config.server.listen_addr, "127.0.0.1");
    assert_eq!(config.performance.query_timeout_secs, Some(7));
    assert_eq!(Config::default().performance.query_timeout_secs, None);
}
