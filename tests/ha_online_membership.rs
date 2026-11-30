#![cfg(all(feature = "ha-tier1", target_os = "linux"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Online standby membership (`REMOVE STANDBY`, `REFUSE STANDBY`, `ADMIT STANDBY`,
//! and attaching a newly bootstrapped standby to a running primary without primary restart).

#[path = "support/physical_pair.rs"]
mod physical_pair;

use physical_pair::*;
use std::time::{Duration, Instant};
use tokio_postgres::SimpleQueryMessage;

const NO_ARCHIVE: &str = "[replication.archive]\nenabled = false\n";
const NODE_A: &str = "11111111-1111-4111-8111-111111111111";
const NODE_B: &str = "22222222-2222-4222-8222-222222222222";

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
async fn standby_membership_remove_refuse_admit_and_quorum() {
    let p = pair();
    let p_data = p.dir.path().join("primary");
    let sa_data = p.dir.path().join("standby_a");
    let sb_data = p.dir.path().join("standby_b");

    let mut primary = Daemon::spawn(p.dir.path(), "p1", &p_data, &p.token, &p.primary_args, Some(NO_ARCHIVE));
    let admin_p = connect_admin(&p_data).await;
    let tcp_p = connect_watched(p.pg_p).await.0;
    admin_p
        .simple_query("CREATE TABLE members (id INT PRIMARY KEY, name TEXT)")
        .await
        .expect("create table");

    // Attach standby A and standby B (proving new standbys attach with zero primary restart).
    let mut sa_args = standby_args(p.pg_s, p.repl_p, p.http_s);
    sa_args.extend(["--node-id".to_string(), NODE_A.to_string()]);
    let (pg_b, http_b) = (free_port(), free_port());
    let mut sb_args = standby_args(pg_b, p.repl_p, http_b);
    sb_args.extend(["--node-id".to_string(), NODE_B.to_string()]);

    let mut standby_a = Daemon::spawn(p.dir.path(), "sa1", &sa_data, &p.token, &sa_args, Some(NO_ARCHIVE));
    let mut standby_b = Daemon::spawn(p.dir.path(), "sb1", &sb_data, &p.token, &sb_args, Some(NO_ARCHIVE));

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if value(
            &admin_p,
            "SELECT count(*)::text FROM pg_replication_standbys WHERE state = 'streaming'",
        )
        .await
        .as_deref()
            == Some("2")
        {
            break;
        }
        assert!(Instant::now() < deadline, "both standbys did not enter streaming state");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Non-admin TCP refused 42501.
    assert_eq!(
        sqlstate(
            &tcp_p
                .simple_query(&format!("ALTER REPLICATION REMOVE STANDBY '{NODE_A}'"))
                .await
                .unwrap_err()
        ),
        "42501"
    );
    assert_eq!(
        sqlstate(
            &tcp_p
                .simple_query(&format!("ALTER REPLICATION REFUSE STANDBY '{NODE_A}'"))
                .await
                .unwrap_err()
        ),
        "42501"
    );
    assert_eq!(
        sqlstate(
            &tcp_p
                .simple_query(&format!("ALTER REPLICATION ADMIT STANDBY '{NODE_A}'"))
                .await
                .unwrap_err()
        ),
        "42501"
    );

    // Tighten to sync with min_acks = 2; removing NODE_A drops below min_acks unless FORCE.
    admin_p
        .simple_query("ALTER REPLICATION SET sync_mode = 'sync'")
        .await
        .unwrap();
    admin_p
        .simple_query("ALTER REPLICATION SET min_acks = 2")
        .await
        .unwrap();

    let chk = query_rows(&admin_p, &format!("ALTER REPLICATION CHECK REMOVE STANDBY '{NODE_A}'")).await;
    assert!(
        chk.iter().any(|r| r.get(1).and_then(|v| v.as_deref()) == Some("f")),
        "CHECK must flag quorum loss: {chk:?}"
    );
    let err = admin_p
        .simple_query(&format!("ALTER REPLICATION REMOVE STANDBY '{NODE_A}'"))
        .await
        .expect_err("REMOVE dropping below min_acks must be refused");
    assert_eq!(sqlstate(&err), "55000");

    // Stop standby A first, REFUSE it so it cannot reconnect, and REMOVE with FORCE!
    standby_a.stop();
    let ref_rows = query_rows(&admin_p, &format!("ALTER REPLICATION REFUSE STANDBY '{NODE_A}'")).await;
    assert_eq!(ref_rows[0][0].as_deref(), Some(NODE_A));

    let rem_rows = query_rows(&admin_p, &format!("ALTER REPLICATION REMOVE STANDBY '{NODE_A}' FORCE")).await;
    assert_eq!(rem_rows[0][0].as_deref(), Some(NODE_A));

    // pg_replication_standbys immediately forgets NODE_A (only NODE_B left).
    let listed = query_rows(&admin_p, "SELECT node_id FROM pg_replication_standbys").await;
    assert_eq!(listed.len(), 1, "expected only NODE_B left, got {listed:?}");
    assert_eq!(listed[0][0].as_deref(), Some(NODE_B));

    // Relax min_acks back to 1 and restart primary: REFUSE list survives primary restart!
    admin_p
        .simple_query("ALTER REPLICATION SET min_acks = 1")
        .await
        .unwrap();
    drop(admin_p);
    drop(tcp_p);
    primary.stop();

    let mut primary = Daemon::spawn(p.dir.path(), "p2", &p_data, &p.token, &p.primary_args, Some(NO_ARCHIVE));
    let admin_p = connect_admin(&p_data).await;

    // Restart standby A: primary still refuses NODE_A across restart!
    let mut standby_a = Daemon::spawn(p.dir.path(), "sa2", &sa_data, &p.token, &sa_args, Some(NO_ARCHIVE));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let listed_after = query_rows(&admin_p, "SELECT node_id FROM pg_replication_standbys").await;
    assert!(
        !listed_after.iter().any(|r| r[0].as_deref() == Some(NODE_A)),
        "refused standby A must not be admitted after primary restart: {listed_after:?}"
    );
    standby_a.stop();

    // ADMIT STANDBY re-allows NODE_A; restarting standby A lets it stream again!
    admin_p
        .simple_query(&format!("ALTER REPLICATION ADMIT STANDBY '{NODE_A}'"))
        .await
        .expect("ADMIT STANDBY");
    let mut standby_a = Daemon::spawn(p.dir.path(), "sa3", &sa_data, &p.token, &sa_args, Some(NO_ARCHIVE));
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let rows = query_rows(&admin_p, "SELECT node_id FROM pg_replication_standbys").await;
        if rows.iter().any(|r| r[0].as_deref() == Some(NODE_A)) {
            break;
        }
        assert!(Instant::now() < deadline, "re-admitted standby A did not connect");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    drop(admin_p);
    standby_a.stop();
    standby_b.stop();
    primary.stop();
}
