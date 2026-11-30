#![cfg(all(feature = "ha-tier1", target_os = "linux"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Live running-node CLI tools (`promote`, `archive list|verify|gaps|prune`,
//! `standby verify`, and `recover` live-node explanation).

#[path = "support/physical_pair.rs"]
mod physical_pair;

use physical_pair::*;
use std::process::{Command, Output};
use std::time::{Duration, Instant};

const ARCHIVE_FAST: &str = "[replication.archive]\nenabled = true\nsegment_max_secs = 1\n";

fn run_cli(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .args(args)
        .env("RUST_LOG", "warn")
        .output()
        .unwrap()
}

fn promotable_standby_args(pg: u16, primary_repl: u16, http: u16, repl: u16) -> Vec<String> {
    let mut args = standby_args(pg, primary_repl, http);
    args.extend(["--replication-port".to_string(), repl.to_string()]);
    args
}

#[tokio::test]
async fn cli_tools_route_through_running_node_and_resume_cleanly() {
    let p = pair();
    let p_data = p.dir.path().join("primary");
    let s_data = p.dir.path().join("standby");
    let repl_s = free_port();
    let s_args = promotable_standby_args(p.pg_s, p.repl_p, p.http_s, repl_s);

    let mut primary = Daemon::spawn(
        p.dir.path(),
        "p1",
        &p_data,
        &p.token,
        &p.primary_args,
        Some(ARCHIVE_FAST),
    );
    let admin_p = connect_admin(&p_data).await;
    admin_p
        .simple_query("CREATE TABLE items (id INT PRIMARY KEY, v TEXT)")
        .await
        .unwrap();
    for i in 1..=5 {
        admin_p
            .simple_query(&format!("INSERT INTO items VALUES ({i}, 'row-{i}')"))
            .await
            .unwrap();
    }

    let mut standby = Daemon::spawn(p.dir.path(), "s1", &s_data, &p.token, &s_args, Some(ARCHIVE_FAST));
    let admin_s = connect_admin(&s_data).await;

    // Wait for standby catchup and at least one sealed archive segment on primary.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let count = value(&admin_s, "SELECT count(*)::text FROM items").await;
        let segs = value(&admin_p, "SELECT count(*)::text FROM heliosdb_archived_wal").await;
        if count.as_deref() == Some("5") && segs.as_deref().is_some_and(|n| n != "0") {
            break;
        }
        assert!(Instant::now() < deadline, "standby or archive did not catch up");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let p_dir_s = p_data.display().to_string();
    let s_dir_s = s_data.display().to_string();
    let tok_s = p.token.display().to_string();
    let p_repl_ep = format!("127.0.0.1:{}", p.repl_p);

    // 1. archive list, verify, gaps, and prune against RUNNING primary!
    let list_out = tokio::task::spawn_blocking({
        let p_dir_s = p_dir_s.clone();
        move || run_cli(&["archive", "list", "--data-dir", &p_dir_s, "--json"])
    })
    .await
    .unwrap();
    assert!(
        list_out.status.success(),
        "archive list failed: {}",
        String::from_utf8_lossy(&list_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&list_out.stdout).contains("\"state\""),
        "archive list json output: {}",
        String::from_utf8_lossy(&list_out.stdout)
    );

    let verify_out = tokio::task::spawn_blocking({
        let p_dir_s = p_dir_s.clone();
        move || run_cli(&["archive", "verify", "--data-dir", &p_dir_s])
    })
    .await
    .unwrap();
    assert!(
        verify_out.status.success(),
        "archive verify failed: {}",
        String::from_utf8_lossy(&verify_out.stderr)
    );

    let gaps_out = tokio::task::spawn_blocking({
        let p_dir_s = p_dir_s.clone();
        move || run_cli(&["archive", "gaps", "--data-dir", &p_dir_s])
    })
    .await
    .unwrap();
    assert!(
        gaps_out.status.success(),
        "archive gaps failed: {}",
        String::from_utf8_lossy(&gaps_out.stderr)
    );

    // Previously `archive prune` against a running node failed because the archiver holds the lock!
    let prune_dry = tokio::task::spawn_blocking({
        let p_dir_s = p_dir_s.clone();
        move || run_cli(&["archive", "prune", "--data-dir", &p_dir_s, "--dry-run"])
    })
    .await
    .unwrap();
    assert!(
        prune_dry.status.success(),
        "archive prune --dry-run against running primary must succeed via admin socket: {}",
        String::from_utf8_lossy(&prune_dry.stderr)
    );

    let prune_real = tokio::task::spawn_blocking({
        let p_dir_s = p_dir_s.clone();
        move || run_cli(&["archive", "prune", "--data-dir", &p_dir_s, "--recovery-window", "1h"])
    })
    .await
    .unwrap();
    assert!(
        prune_real.status.success(),
        "archive prune (real, lock-holding) against running primary must succeed via admin socket: {}",
        String::from_utf8_lossy(&prune_real.stderr)
    );

    // 2. standby verify against RUNNING standby (pauses apply, verifies, resumes)!
    let sv_out = tokio::task::spawn_blocking({
        let s_dir_s = s_dir_s.clone();
        let p_repl_ep = p_repl_ep.clone();
        let tok_s = tok_s.clone();
        move || {
            run_cli(&[
                "standby",
                "verify",
                "--data-dir",
                &s_dir_s,
                "--against",
                &p_repl_ep,
                "--replication-token-file",
                &tok_s,
                "--json",
            ])
        }
    })
    .await
    .unwrap();
    assert!(
        sv_out.status.success(),
        "live standby verify failed: stdout={} stderr={}",
        String::from_utf8_lossy(&sv_out.stdout),
        String::from_utf8_lossy(&sv_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&sv_out.stdout).contains("\"result\":\"identical\"")
            || String::from_utf8_lossy(&sv_out.stdout).contains("\"result\": \"identical\""),
        "expected result=identical: {}",
        String::from_utf8_lossy(&sv_out.stdout)
    );

    // Prove apply resumed cleanly after live standby verify!
    admin_p
        .simple_query("INSERT INTO items VALUES (6, 'after-verify')")
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if value(&admin_s, "SELECT count(*)::text FROM items").await.as_deref() == Some("6") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "standby did not resume applying after standby verify"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // 3. recover stays offline and prints a clear explanation when the node is running!
    let rec_out = tokio::task::spawn_blocking({
        let s_dir_s = s_dir_s.clone();
        let p_repl_ep = p_repl_ep.clone();
        let tok_s = tok_s.clone();
        move || {
            run_cli(&[
                "recover",
                "--from-primary",
                "--data-dir",
                &s_dir_s,
                "--primary-host",
                &p_repl_ep,
                "--replication-token-file",
                &tok_s,
                "--then",
                "stop",
            ])
        }
    })
    .await
    .unwrap();
    assert!(!rec_out.status.success(), "recover must refuse a running node");
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&rec_out.stdout),
        String::from_utf8_lossy(&rec_out.stderr)
    );
    assert!(
        combined.to_ascii_lowercase().contains("offline") || combined.to_ascii_lowercase().contains("stop"),
        "recover must explain it is offline: {combined}"
    );

    // 4. promote on a running standby routes through SELECT pg_promote(...) over admin socket!
    drop(admin_s);
    let prom_out = tokio::task::spawn_blocking({
        let s_dir_s = s_dir_s.clone();
        move || run_cli(&["promote", "--data-dir", &s_dir_s])
    })
    .await
    .unwrap();
    assert!(
        prom_out.status.success(),
        "live promote failed: stdout={} stderr={}",
        String::from_utf8_lossy(&prom_out.stdout),
        String::from_utf8_lossy(&prom_out.stderr)
    );
    let prom_text = format!(
        "{}{}",
        String::from_utf8_lossy(&prom_out.stdout),
        String::from_utf8_lossy(&prom_out.stderr)
    );
    assert!(
        prom_text.contains("pg_promote") || prom_text.to_ascii_lowercase().contains("online"),
        "promote should report online path: {prom_text}"
    );

    let admin_s2 = connect_admin(&s_data).await;
    assert_eq!(
        value(&admin_s2, "SELECT pg_is_in_recovery()").await.as_deref(),
        Some("f")
    );
    admin_s2
        .simple_query("INSERT INTO items VALUES (7, 'on-promoted-standby')")
        .await
        .expect("write on promoted standby");

    drop(admin_s2);
    drop(admin_p);
    standby.stop();
    primary.stop();
}
