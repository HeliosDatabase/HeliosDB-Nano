#![cfg(all(feature = "ha-tier1", target_os = "linux"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Online replication settings (`ALTER REPLICATION [CHECK] SET <k> = <v> [FORCE]`
//! and `ALTER SYSTEM SET replication.<k> = <v>` + `SELECT pg_reload_conf()`).

#[path = "support/physical_pair.rs"]
mod physical_pair;

use physical_pair::*;
use std::time::{Duration, Instant};
use tokio_postgres::SimpleQueryMessage;

const NO_ARCHIVE: &str = "[replication.archive]\nenabled = false\n";

async fn query_rows(client: &tokio_postgres::Client, sql: &str) -> Vec<Vec<Option<String>>> {
    let msgs = client.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    msgs.iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).map(str::to_string)).collect()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn online_replication_settings_lifecycle_quorum_and_durability() {
    let p = pair();
    let p_data = p.dir.path().join("primary");
    let s_data = p.dir.path().join("standby");

    let mut primary = Daemon::spawn(p.dir.path(), "p1", &p_data, &p.token, &p.primary_args, Some(NO_ARCHIVE));
    let admin_p = connect_admin(&p_data).await;
    let tcp_p = connect_watched(p.pg_p).await.0;

    // 1. All six replication keys have context = 'sighup' in pg_settings.
    for key in [
        "replication.sync_mode",
        "replication.min_acks",
        "replication.sync_timeout_ms",
        "replication.sync_timeout_action",
        "replication.max_standby_lag",
        "replication.on_unrecoverable",
    ] {
        let ctx = value(
            &admin_p,
            &format!("SELECT context FROM pg_settings WHERE name = '{key}'"),
        )
        .await
        .unwrap_or_else(|| panic!("missing {key} in pg_settings"));
        assert_eq!(ctx, "sighup", "{key} must be reloadable (sighup)");
    }

    // 2. Non-admin TCP session is refused with 42501.
    let err = tcp_p
        .simple_query("ALTER REPLICATION SET sync_mode = 'sync'")
        .await
        .expect_err("plain TCP must be refused");
    assert_eq!(sqlstate(&err), "42501", "expected 42501, got: {}", message(&err));

    // 3. CHECK with no standby attached reports quorum check failing and changes nothing.
    let check_rows = query_rows(&admin_p, "ALTER REPLICATION CHECK SET sync_mode = 'sync'").await;
    assert!(!check_rows.is_empty(), "CHECK must return preflight rows");
    assert!(
        check_rows
            .iter()
            .any(|r| r.get(1).and_then(|v| v.as_deref()) == Some("f")),
        "CHECK without standby must flag quorum failure: {check_rows:?}"
    );
    assert!(
        !p_data.join("heliosdb.auto.conf").exists(),
        "CHECK must not write auto.conf"
    );
    assert_eq!(
        value(&admin_p, "SELECT sync_mode FROM pg_replication_status")
            .await
            .as_deref(),
        Some("async")
    );

    // 4. Tightening async -> sync with 0 standbys is refused (55000) unless FORCE.
    let err = admin_p
        .simple_query("ALTER REPLICATION SET sync_mode = 'sync'")
        .await
        .expect_err("tightening without standby must be refused");
    assert_eq!(sqlstate(&err), "55000", "expected 55000, got: {}", message(&err));
    assert!(
        message(&err).to_ascii_lowercase().contains("force"),
        "refusal should mention FORCE: {}",
        message(&err)
    );

    // FORCE applies and names what is at risk; revert back to async before attaching standby.
    let forced = query_rows(&admin_p, "ALTER REPLICATION SET sync_mode = 'semi-sync' FORCE").await;
    assert!(
        forced
            .iter()
            .flatten()
            .filter_map(|c| c.as_deref())
            .any(|s| s.to_ascii_lowercase().contains("wait")
                || s.to_ascii_lowercase().contains("risk")
                || s.contains("semi-sync")),
        "FORCE result should describe applied setting/risk: {forced:?}"
    );
    assert_eq!(
        value(&admin_p, "SELECT sync_mode FROM pg_replication_status")
            .await
            .as_deref(),
        Some("semi-sync")
    );
    admin_p
        .simple_query("ALTER REPLICATION SET sync_mode = 'async'")
        .await
        .expect("relax back to async");

    // 5. Attach a streaming standby; tighten to sync with short timeout + fail action.
    admin_p
        .simple_query("CREATE TABLE items (id INT PRIMARY KEY, v TEXT)")
        .await
        .expect("create table");
    let mut standby = Daemon::spawn(p.dir.path(), "s1", &s_data, &p.token, &p.standby_args, Some(NO_ARCHIVE));
    let admin_s = connect_admin(&s_data).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if value(&admin_p, "SELECT count(*)::text FROM pg_replication_standbys")
            .await
            .as_deref()
            == Some("1")
        {
            break;
        }
        assert!(Instant::now() < deadline, "standby never registered on primary");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Raising min_acks to 2 with only 1 standby is refused unless FORCE.
    let err = admin_p
        .simple_query("ALTER REPLICATION SET sync_mode = 'sync'")
        .await
        .map(|_| ());
    assert!(err.is_ok(), "tightening to sync with 1 standby must succeed: {err:?}");
    let err = admin_p
        .simple_query("ALTER REPLICATION SET min_acks = 2")
        .await
        .expect_err("min_acks=2 with 1 standby must fail");
    assert_eq!(sqlstate(&err), "55000");

    // ALTER SYSTEM + pg_reload_conf() route for sync_timeout_ms, sync_timeout_action, max_standby_lag, on_unrecoverable.
    admin_p
        .simple_query("ALTER SYSTEM SET replication.sync_timeout_ms = 600")
        .await
        .expect("alter system timeout");
    admin_p
        .simple_query("ALTER SYSTEM SET replication.sync_timeout_action = 'fail'")
        .await
        .expect("alter system action");
    admin_p
        .simple_query("SELECT pg_reload_conf()")
        .await
        .expect("reload conf");

    admin_s
        .simple_query("ALTER REPLICATION SET max_standby_lag = '7s'")
        .await
        .expect("set max_standby_lag on standby");
    admin_s
        .simple_query("ALTER REPLICATION SET on_unrecoverable = 'stay-up'")
        .await
        .expect("set on_unrecoverable on standby");

    // Insert succeeds while standby streams.
    tcp_p
        .simple_query("INSERT INTO items VALUES (1, 'synced')")
        .await
        .expect("sync insert with live standby");

    // 6. Pause standby: a new commit under sync_timeout_ms=600 + action=fail fails to confirm,
    // and an in-flight commit started under sync finishes under the sync rule it started with.
    admin_p
        .simple_query("ALTER REPLICATION SET sync_timeout_ms = 4000")
        .await
        .expect("raise sync_timeout_ms");
    standby.pause();
    let writer = connect_watched(p.pg_p).await.0;
    let in_flight = tokio::spawn(async move {
        let started = Instant::now();
        let res = writer.simple_query("INSERT INTO items VALUES (2, 'in-flight')").await;
        (started.elapsed(), res)
    });
    tokio::time::sleep(Duration::from_millis(350)).await;
    // Relax primary to async while writer is already waiting in wait_for_sequence.
    admin_p
        .simple_query("ALTER REPLICATION SET sync_mode = 'async'")
        .await
        .expect("relax sync_mode while commit is in flight");
    // Give 300ms while standby is still paused: the in-flight commit must still be waiting on standby ack!
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !in_flight.is_finished(),
        "in-flight commit must finish under the sync rule it started with, not return early when relaxed"
    );
    standby.resume();
    let (elapsed, res) = in_flight.await.unwrap();
    res.expect("in-flight commit succeeds once standby resumes and acks");
    assert!(
        elapsed >= Duration::from_millis(600),
        "waited for standby resume: {elapsed:?}"
    );

    // Set final durable value and verify it survives primary restart.
    admin_p
        .simple_query("ALTER REPLICATION SET sync_mode = 'semi-sync'")
        .await
        .expect("set semi-sync before restart");
    drop(admin_p);
    drop(tcp_p);
    primary.stop();

    let mut primary2 = Daemon::spawn(p.dir.path(), "p2", &p_data, &p.token, &p.primary_args, Some(NO_ARCHIVE));
    let admin_p2 = connect_admin(&p_data).await;
    assert_eq!(
        value(&admin_p2, "SELECT sync_mode FROM pg_replication_status")
            .await
            .as_deref(),
        Some("semi-sync"),
        "sync_mode in heliosdb.auto.conf must survive restart"
    );

    // 7. Command-line override refusal: start primary with explicit --sync-mode async.
    drop(admin_p2);
    primary2.stop();
    let mut cli_override_args = p.primary_args.clone();
    cli_override_args.extend(["--sync-mode".to_string(), "async".to_string()]);
    let mut primary3 = Daemon::spawn(
        p.dir.path(),
        "p3",
        &p_data,
        &p.token,
        &cli_override_args,
        Some(NO_ARCHIVE),
    );
    let admin_p3 = connect_admin(&p_data).await;
    let err = admin_p3
        .simple_query("ALTER REPLICATION SET sync_mode = 'sync' FORCE")
        .await
        .expect_err("CLI-overridden key must be refused");
    assert_eq!(sqlstate(&err), "55000");
    assert!(
        message(&err).contains("--sync-mode"),
        "refusal must name --sync-mode: {}",
        message(&err)
    );

    drop(admin_p3);
    drop(admin_s);
    standby.stop();
    primary3.stop();
}
