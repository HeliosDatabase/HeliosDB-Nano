#![cfg(all(feature = "ha-tier1", target_os = "linux"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Online standby re-pointing (`ALTER REPLICATION [CHECK] SET PRIMARY '<host:port>'`).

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

fn promotable_standby_args(pg: u16, primary_repl: u16, http: u16, repl: u16) -> Vec<String> {
    let mut args = standby_args(pg, primary_repl, http);
    args.extend(["--replication-port".to_string(), repl.to_string()]);
    args
}

#[tokio::test]
async fn online_repoint_standby_after_sibling_promotion_and_refuse_diverged() {
    let p = pair();
    let p_data = p.dir.path().join("primary_p");
    let sa_data = p.dir.path().join("standby_a");
    let sb_data = p.dir.path().join("standby_b");
    let u_data = p.dir.path().join("unrelated_primary");

    let repl_a = free_port();
    let sa_args = promotable_standby_args(p.pg_s, p.repl_p, p.http_s, repl_a);
    let (pg_b, http_b) = (free_port(), free_port());
    let sb_args = standby_args(pg_b, p.repl_p, http_b);

    let (pg_u, repl_u, http_u) = (free_port(), free_port(), free_port());
    let u_args = primary_args(pg_u, repl_u, http_u);

    let mut primary_p = Daemon::spawn(p.dir.path(), "p1", &p_data, &p.token, &p.primary_args, Some(NO_ARCHIVE));
    let mut primary_u = Daemon::spawn(p.dir.path(), "u1", &u_data, &p.token, &u_args, Some(NO_ARCHIVE));
    let admin_p = connect_admin(&p_data).await;
    admin_p
        .simple_query("CREATE TABLE events (id INT PRIMARY KEY, msg TEXT)")
        .await
        .unwrap();
    admin_p
        .simple_query("INSERT INTO events VALUES (1, 'from-p')")
        .await
        .unwrap();

    let mut standby_a = Daemon::spawn(p.dir.path(), "sa1", &sa_data, &p.token, &sa_args, Some(NO_ARCHIVE));
    let mut standby_b = Daemon::spawn(p.dir.path(), "sb1", &sb_data, &p.token, &sb_args, Some(NO_ARCHIVE));
    let admin_a = connect_admin(&sa_data).await;
    let admin_b = connect_admin(&sb_data).await;
    let tcp_b = connect_watched(pg_b).await.0;

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if value(&admin_a, "SELECT count(*)::text FROM events").await.as_deref() == Some("1")
            && value(&admin_b, "SELECT count(*)::text FROM events").await.as_deref() == Some("1")
        {
            break;
        }
        assert!(Instant::now() < deadline, "standbys did not catch up");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // 1. Non-admin TCP on guarded standby B is refused 42501.
    let err = tcp_b
        .simple_query(&format!("ALTER REPLICATION SET PRIMARY '127.0.0.1:{repl_a}'"))
        .await
        .expect_err("non-admin repoint refused");
    assert_eq!(sqlstate(&err), "42501");

    // 2. Re-pointing B to unrelated primary U (different dataset history) is refused and names recover --from-primary.
    let bad_chk = query_rows(
        &admin_b,
        &format!("ALTER REPLICATION CHECK SET PRIMARY '127.0.0.1:{repl_u}'"),
    )
    .await;
    assert!(
        bad_chk.iter().any(|r| r.get(1).and_then(|v| v.as_deref()) == Some("f")),
        "unrelated history CHECK must fail: {bad_chk:?}"
    );
    let div_err = admin_b
        .simple_query(&format!("ALTER REPLICATION SET PRIMARY '127.0.0.1:{repl_u}'"))
        .await
        .expect_err("diverged/different history must be refused");
    assert_eq!(sqlstate(&div_err), "55000");
    assert!(
        message(&div_err).contains("recover --from-primary"),
        "refusal must name recover --from-primary: {}",
        message(&div_err)
    );

    // 3. Promote standby A online (fences P at epoch 2).
    assert_eq!(
        value(&admin_a, "SELECT pg_promote(true, 30)").await.as_deref(),
        Some("t")
    );
    drop(admin_a);
    let admin_a = connect_admin(&sa_data).await;
    admin_a
        .simple_query("INSERT INTO events VALUES (2, 'from-promoted-a')")
        .await
        .expect("write on promoted A");

    // 4. CHECK then SET PRIMARY on standby B pointing to A!
    let ok_chk = query_rows(
        &admin_b,
        &format!("ALTER REPLICATION CHECK SET PRIMARY '127.0.0.1:{repl_a}'"),
    )
    .await;
    assert!(
        ok_chk.iter().all(|r| r.get(1).and_then(|v| v.as_deref()) == Some("t")),
        "repoint CHECK to promoted A must pass: {ok_chk:?}"
    );
    let repointed = query_rows(&admin_b, &format!("ALTER REPLICATION SET PRIMARY '127.0.0.1:{repl_a}'")).await;
    assert_eq!(repointed[0][0].as_deref(), Some(format!("127.0.0.1:{repl_a}").as_str()));
    drop(admin_b);

    // Reconnect to B and verify row 2 + row 3 stream from A!
    let admin_b2 = connect_admin(&sb_data).await;
    admin_a
        .simple_query("INSERT INTO events VALUES (3, 'live-after-repoint')")
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if value(&admin_b2, "SELECT count(*)::text FROM events").await.as_deref() == Some("3") {
            break;
        }
        assert!(Instant::now() < deadline, "re-pointed standby B did not stream from A");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // 5. Restart B without --replication-role / --primary-host: RoleOverride keeps B following A!
    drop(admin_b2);
    drop(tcp_b);
    standby_b.stop();
    let restart_b_args = vec![
        "--port".to_string(),
        pg_b.to_string(),
        "--http-port".to_string(),
        http_b.to_string(),
    ];
    let mut standby_b2 = Daemon::spawn(
        p.dir.path(),
        "sb2",
        &sb_data,
        &p.token,
        &restart_b_args,
        Some(NO_ARCHIVE),
    );
    let admin_b3 = connect_admin(&sb_data).await;
    admin_a
        .simple_query("INSERT INTO events VALUES (4, 'after-b-restart')")
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if value(&admin_b3, "SELECT count(*)::text FROM events").await.as_deref() == Some("4") {
            break;
        }
        assert!(Instant::now() < deadline, "restarted B did not keep following A");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    drop(admin_b3);
    drop(admin_a);
    drop(admin_p);
    standby_b2.stop();
    standby_a.stop();
    primary_u.stop();
    primary_p.stop();
}
