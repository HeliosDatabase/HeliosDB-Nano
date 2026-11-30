#![cfg(all(feature = "ha-tier1", target_os = "linux"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Privilege gates (`42501` over non-admin TCP, `55000` on embedded `EmbeddedDatabase`)
//! and 3-surface HA command table (`heliosdb-nano ha <verb>`, REPL `\ha` / `\replication`, SQL).

#[path = "support/physical_pair.rs"]
mod physical_pair;

use heliosdb_nano::EmbeddedDatabase;
use physical_pair::*;
use std::process::Command;

const NO_ARCHIVE: &str = "[replication.archive]\nenabled = false\n";

const ALL_STATEMENTS: &[&str] = &[
    "ALTER REPLICATION SET sync_mode = 'async'",
    "ALTER REPLICATION CHECK SET sync_mode = 'sync'",
    "ALTER REPLICATION SET ROLE PRIMARY",
    "ALTER REPLICATION SET ROLE STANDALONE",
    "ALTER REPLICATION REMOVE STANDBY 'node-1'",
    "ALTER REPLICATION REFUSE STANDBY 'node-1'",
    "ALTER REPLICATION ADMIT STANDBY 'node-1'",
    "ALTER REPLICATION SET PRIMARY '127.0.0.1:5433'",
    "FENCE",
    "UNFENCE",
    "DEMOTE TO '127.0.0.1:5433'",
];

#[test]
fn embedded_database_refuses_all_online_ha_statements_with_explanation() {
    let dir = tempfile::tempdir().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    for sql in ALL_STATEMENTS {
        let err_exec = db.execute(sql).expect_err(&format!("execute must refuse {sql}"));
        assert!(
            err_exec.to_string().contains("server node") || err_exec.to_string().contains("embedded"),
            "unexpected execute error for {sql}: {err_exec}"
        );
        let err_query = db.query(sql, &[]).expect_err(&format!("query must refuse {sql}"));
        assert!(
            err_query.to_string().contains("server node") || err_query.to_string().contains("embedded"),
            "unexpected query error for {sql}: {err_query}"
        );
        let err_params = db
            .execute_params(sql, &[])
            .expect_err(&format!("execute_params must refuse {sql}"));
        assert!(
            err_params.to_string().contains("server node") || err_params.to_string().contains("embedded"),
            "unexpected execute_params error for {sql}: {err_params}"
        );
        let err_qparams = db
            .query_params(sql, &[])
            .expect_err(&format!("query_params must refuse {sql}"));
        assert!(
            err_qparams.to_string().contains("server node") || err_qparams.to_string().contains("embedded"),
            "unexpected query_params error for {sql}: {err_qparams}"
        );
    }
}

#[tokio::test]
async fn tcp_42501_cli_ha_verbs_and_attached_repl_work_end_to_end() {
    let p = pair();
    let p_data = p.dir.path().join("primary");
    let mut primary = Daemon::spawn(p.dir.path(), "p1", &p_data, &p.token, &p.primary_args, Some(NO_ARCHIVE));
    let _admin_p = connect_admin(&p_data).await;
    let tcp_p = connect_watched(p.pg_p).await.0;

    // 1. Every online HA statement over plain TCP under trust is refused 42501.
    for sql in ALL_STATEMENTS {
        let err = tcp_p
            .simple_query(sql)
            .await
            .expect_err(&format!("plain TCP must refuse {sql}"));
        assert_eq!(sqlstate(&err), "42501", "expected 42501 for {sql}: {}", message(&err));
    }

    let p_dir_s = p_data.display().to_string();

    // 2. CLI `heliosdb-nano ha <verb>` against running server!
    for args in [
        vec!["ha", "status", "-d", &p_dir_s],
        vec!["ha", "standbys", "-d", &p_dir_s],
        vec!["ha", "fence-check", "-d", &p_dir_s],
        vec!["ha", "fence", "-d", &p_dir_s, "--yes"],
        vec!["ha", "unfence", "-d", &p_dir_s, "--yes"],
        vec!["ha", "settings-set", "sync_mode", "async", "-d", &p_dir_s, "--yes"],
    ] {
        let out = tokio::task::spawn_blocking({
            let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
            move || {
                Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
                    .args(&args)
                    .output()
                    .unwrap()
            }
        })
        .await
        .unwrap();
        assert!(
            out.status.success(),
            "CLI {:?} failed: stdout={} stderr={}",
            args,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // 3. Attached REPL `\ha` and `\replication` over admin socket!
    let repl_out = tokio::task::spawn_blocking({
        let p_dir_s = p_dir_s.clone();
        move || {
            Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
                .args(["repl", "-d", &p_dir_s, "-c", "\\replication", "-c", "\\ha status"])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        repl_out.status.success(),
        "attached repl failed: stdout={} stderr={}",
        String::from_utf8_lossy(&repl_out.stdout),
        String::from_utf8_lossy(&repl_out.stderr)
    );

    primary.stop();
}
