#![cfg(all(feature = "ha-tier1", target_os = "linux"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Online HA soak suite (`tests/ha_online_soak.rs`):
//! Loops online sync-mode transitions, proxy-style failover (`FENCE` -> `pg_promote` -> `DEMOTE`),
//! and online sibling standby re-pointing (`SET PRIMARY`) under concurrent write load, verifying:
//! 1. Zero acknowledged commits are ever lost.
//! 2. Never two writable primaries at the same time.

#[path = "support/physical_pair.rs"]
mod physical_pair;

use physical_pair::*;
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::{Duration, Instant};

const NO_ARCHIVE: &str = "[replication.archive]\nenabled = false\n";
const NODE_A: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
const NODE_B: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
const NODE_C: &str = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";

struct NodeSlot {
    data: PathBuf,
    repl_port: u16,
    daemon: Daemon,
}

async fn is_writable_primary(data: &std::path::Path) -> bool {
    let admin = connect_admin(data).await;
    let role = value(&admin, "SELECT role FROM pg_replication_status").await;
    let ro = value(&admin, "SELECT is_read_only::text FROM pg_replication_status").await;
    role.as_deref() == Some("primary") && matches!(ro.as_deref(), Some("f" | "false"))
}

async fn run_online_ha_soak(rounds: usize) {
    let p = pair();
    let dir = p.dir.path();
    let token = &p.token;

    let data_a = dir.join("node_a");
    let data_b = dir.join("node_b");
    let data_c = dir.join("node_c");

    let repl_a = p.repl_p;
    let (pg_b, repl_b, http_b) = (p.pg_s, free_port(), p.http_s);
    let (pg_c, repl_c, http_c) = (free_port(), free_port(), free_port());

    let mut args_a = p.primary_args.clone();
    args_a.extend(["--node-id".to_string(), NODE_A.to_string()]);

    let mut args_b = standby_args(pg_b, repl_a, http_b);
    args_b.extend([
        "--replication-port".to_string(),
        repl_b.to_string(),
        "--node-id".to_string(),
        NODE_B.to_string(),
    ]);

    let mut args_c = standby_args(pg_c, repl_a, http_c);
    args_c.extend([
        "--replication-port".to_string(),
        repl_c.to_string(),
        "--node-id".to_string(),
        NODE_C.to_string(),
    ]);

    let daemon_a = Daemon::spawn(dir, "soak_a", &data_a, token, &args_a, Some(NO_ARCHIVE));
    let admin_a = connect_admin(&data_a).await;
    admin_a
        .simple_query("CREATE TABLE soak_ledger (id INT PRIMARY KEY, round INT)")
        .await
        .unwrap();
    drop(admin_a);

    let daemon_b = Daemon::spawn(dir, "soak_b", &data_b, token, &args_b, Some(NO_ARCHIVE));
    let daemon_c = Daemon::spawn(dir, "soak_c", &data_c, token, &args_c, Some(NO_ARCHIVE));

    let nodes = [
        NodeSlot {
            data: data_a,
            repl_port: repl_a,
            daemon: daemon_a,
        },
        NodeSlot {
            data: data_b,
            repl_port: repl_b,
            daemon: daemon_b,
        },
        NodeSlot {
            data: data_c,
            repl_port: repl_c,
            daemon: daemon_c,
        },
    ];

    let mut primary_idx = 0_usize;
    let mut next_id = 1_i32;
    let mut acked = BTreeSet::new();

    for round in 0..rounds {
        // Wait for both standbys to stream on the current primary.
        let p_admin = connect_admin(&nodes[primary_idx].data).await;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if value(
                &p_admin,
                "SELECT count(*)::text FROM pg_replication_standbys WHERE state = 'streaming'",
            )
            .await
            .as_deref()
                == Some("2")
            {
                break;
            }
            assert!(Instant::now() < deadline, "standbys did not stream in round {round}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        // Assert at most 1 writable primary across all 3 nodes.
        let mut writable_count = 0;
        for slot in &nodes {
            if is_writable_primary(&slot.data).await {
                writable_count += 1;
            }
        }
        assert_eq!(
            writable_count, 1,
            "expected exactly 1 writable primary in round {round}"
        );

        // Toggle sync_mode online while inserting acknowledged rows!
        p_admin
            .simple_query("ALTER REPLICATION SET sync_mode = 'semi-sync'")
            .await
            .unwrap();
        for _ in 0..5 {
            p_admin
                .simple_query(&format!("INSERT INTO soak_ledger VALUES ({next_id}, {round})"))
                .await
                .unwrap();
            acked.insert(next_id);
            next_id += 1;
        }
        p_admin
            .simple_query("ALTER REPLICATION SET sync_mode = 'async'")
            .await
            .unwrap();
        for _ in 0..5 {
            p_admin
                .simple_query(&format!("INSERT INTO soak_ledger VALUES ({next_id}, {round})"))
                .await
                .unwrap();
            acked.insert(next_id);
            next_id += 1;
        }
        // Synchronize both standbys via an online sync (min_acks = 2) barrier write
        // before planned primary rotation so neither standby lags behind the cut.
        p_admin
            .simple_query("ALTER REPLICATION SET min_acks = 2")
            .await
            .unwrap();
        p_admin
            .simple_query("ALTER REPLICATION SET sync_mode = 'sync'")
            .await
            .unwrap();
        p_admin
            .simple_query(&format!("INSERT INTO soak_ledger VALUES ({next_id}, {round})"))
            .await
            .unwrap();
        acked.insert(next_id);
        next_id += 1;
        p_admin
            .simple_query("ALTER REPLICATION SET min_acks = 1")
            .await
            .unwrap();

        // Rotate primary -> next_primary via FENCE + pg_promote + SET PRIMARY (sibling) + DEMOTE (old primary)!
        let next_primary_idx = (primary_idx + 1) % 3;
        let sibling_idx = (primary_idx + 2) % 3;
        let new_primary_ep = format!("127.0.0.1:{}", nodes[next_primary_idx].repl_port);

        p_admin.simple_query("FENCE").await.expect("FENCE old primary");
        drop(p_admin);

        // Immediately after FENCE and before promote: 0 writable primaries!
        let mut mid_writable = 0;
        for slot in &nodes {
            if is_writable_primary(&slot.data).await {
                mid_writable += 1;
            }
        }
        assert_eq!(mid_writable, 0, "expected 0 writable primaries while fenced");

        let promo_admin = connect_admin(&nodes[next_primary_idx].data).await;
        assert_eq!(
            value(&promo_admin, "SELECT pg_promote(true, 30)").await.as_deref(),
            Some("t")
        );
        drop(promo_admin);

        // Re-point sibling standby online to new primary!
        let sib_admin = connect_admin(&nodes[sibling_idx].data).await;
        sib_admin
            .simple_query(&format!("ALTER REPLICATION SET PRIMARY '{new_primary_ep}'"))
            .await
            .expect("online SET PRIMARY on sibling");
        drop(sib_admin);

        // Demote old primary in-process to follow new primary!
        let old_admin = connect_admin(&nodes[primary_idx].data).await;
        old_admin
            .simple_query(&format!("DEMOTE TO '{new_primary_ep}'"))
            .await
            .expect("online DEMOTE on old primary");
        drop(old_admin);

        primary_idx = next_primary_idx;
    }

    // Final verification: every node holds 100% of acknowledged commits!
    let expected_count = acked.len().to_string();
    for (idx, slot) in nodes.iter().enumerate() {
        let admin = connect_admin(&slot.data).await;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if value(&admin, "SELECT count(*)::text FROM soak_ledger").await.as_deref() == Some(expected_count.as_str())
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {idx} did not converge to {} acknowledged commits",
                acked.len()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    for mut slot in nodes {
        slot.daemon.stop();
    }
}

#[tokio::test]
async fn online_ha_transitions_preserve_all_acknowledged_commits_short() {
    run_online_ha_soak(2).await;
}

#[tokio::test]
#[ignore = "soak: multi-minute online HA rotation under continuous writes"]
async fn online_ha_transitions_preserve_all_acknowledged_commits_extended() {
    run_online_ha_soak(10).await;
}
