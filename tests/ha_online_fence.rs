#![cfg(all(feature = "ha-tier1", target_os = "linux"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! On-demand `FENCE`, `UNFENCE`, and `DEMOTE` (`tests/ha_online_fence.rs`),
//! including standalone fencing and the HeliosProxy failover sequence
//! (`FENCE` old primary -> `pg_promote(true, N)` standby -> `DEMOTE` old primary).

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
    args.extend([
        "--replication-port".to_string(),
        repl.to_string(),
        "--node-id".to_string(),
        "44444444-4444-4444-8444-444444444444".to_string(),
    ]);
    args
}

#[tokio::test]
async fn standalone_fence_and_unfence_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let token = token_file(dir.path(), "replication.token", 0x31);
    let data = dir.path().join("standalone");
    let (pg, http) = (free_port(), free_port());
    let args = vec![
        "--port".to_string(),
        pg.to_string(),
        "--http-port".to_string(),
        http.to_string(),
    ];

    let mut node = Daemon::spawn(dir.path(), "sa", &data, &token, &args, Some(NO_ARCHIVE));
    let admin = connect_admin(&data).await;
    let tcp = connect_watched(pg).await.0;

    admin
        .simple_query("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT)")
        .await
        .expect("create table");
    admin
        .simple_query("INSERT INTO notes VALUES (1, 'before')")
        .await
        .expect("insert before fence");

    // Non-admin TCP refused 42501.
    let err = tcp.simple_query("FENCE").await.expect_err("TCP fence refused");
    assert_eq!(sqlstate(&err), "42501");

    // FENCE CHECK changes nothing.
    let chk = query_rows(&admin, "FENCE CHECK").await;
    assert!(
        chk.iter().all(|r| r.get(1).and_then(|v| v.as_deref()) == Some("t")),
        "{chk:?}"
    );
    assert!(!data.join("NANO-OPERATOR-FENCE.json").exists());

    // FENCE closes WriteGate, keeps caller session alive read-only, does NOT bump epoch (1).
    let fenced = query_rows(&admin, "FENCE").await;
    assert_eq!(fenced.len(), 1);
    assert_eq!(fenced[0][0].as_deref(), Some("1"), "operator FENCE must not bump epoch");
    assert!(data.join("NANO-OPERATOR-FENCE.json").exists());

    // Caller session stays alive read-only!
    assert_eq!(
        value(&admin, "SELECT body FROM notes WHERE id = 1").await.as_deref(),
        Some("before")
    );
    let write_err = admin
        .simple_query("INSERT INTO notes VALUES (2, 'blocked')")
        .await
        .expect_err("writes refused while fenced");
    assert_eq!(sqlstate(&write_err), "25006");
    assert!(message(&write_err).contains("write refused: this primary was fenced"));

    let ready_err = admin
        .simple_query("SELECT heliosdb_require_ready()")
        .await
        .expect_err("not ready while fenced");
    assert_eq!(sqlstate(&ready_err), "55000");

    // UNFENCE restores writes.
    let unfenced = query_rows(&admin, "UNFENCE").await;
    assert_eq!(unfenced[0][0].as_deref(), Some("1"));
    assert!(!data.join("NANO-OPERATOR-FENCE.json").exists());
    admin
        .simple_query("INSERT INTO notes VALUES (2, 'after')")
        .await
        .expect("writes succeed after UNFENCE");

    drop(admin);
    node.stop();
}

#[tokio::test]
async fn primary_fence_restart_unfence_proxy_promote_and_demote() {
    let p = pair();
    let p_data = p.dir.path().join("primary");
    let s_data = p.dir.path().join("standby");
    let repl_s = free_port();
    let s_args = promotable_standby_args(p.pg_s, p.repl_p, p.http_s, repl_s);

    let mut primary = Daemon::spawn(p.dir.path(), "p1", &p_data, &p.token, &p.primary_args, Some(NO_ARCHIVE));
    let admin_p = connect_admin(&p_data).await;
    admin_p
        .simple_query("CREATE TABLE ledger (id INT PRIMARY KEY, v TEXT)")
        .await
        .expect("create ledger");
    admin_p
        .simple_query("INSERT INTO ledger VALUES (1, 'one')")
        .await
        .expect("seed ledger");

    let mut standby = Daemon::spawn(p.dir.path(), "s1", &s_data, &p.token, &s_args, Some(NO_ARCHIVE));
    let admin_s = connect_admin(&s_data).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if value(&admin_s, "SELECT count(*)::text FROM ledger").await.as_deref() == Some("1")
            && value(&admin_p, "SELECT count(*)::text FROM pg_replication_standbys")
                .await
                .as_deref()
                == Some("1")
        {
            break;
        }
        assert!(Instant::now() < deadline, "standby did not catch up");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // DEMOTE to standby (which is not a newer-epoch primary) is refused.
    let bad_demote = admin_p
        .simple_query(&format!("DEMOTE TO '127.0.0.1:{repl_s}'"))
        .await
        .expect_err("cannot demote to non-primary");
    assert_eq!(sqlstate(&bad_demote), "55000");

    // Pre-fence TCP session will be terminated on FENCE.
    let (_pre_tcp, pre_conn) = connect_watched(p.pg_p).await;

    // 1. Operator FENCE on primary.
    let fenced = query_rows(&admin_p, "FENCE").await;
    assert_eq!(fenced[0][0].as_deref(), Some("1"));
    assert!(p_data.join("NANO-OPERATOR-FENCE.json").exists());
    let ended = connection_end(pre_conn, Duration::from_secs(10)).await;
    assert!(ended.is_err(), "pre-fence TCP session must be terminated");

    // Caller admin session stays alive read-only; writes fail 25006; ready fails 55000.
    assert_eq!(
        value(&admin_p, "SELECT count(*)::text FROM ledger").await.as_deref(),
        Some("1")
    );
    let ro = value(&admin_p, "SELECT is_read_only::text FROM pg_replication_status")
        .await
        .unwrap();
    assert!(ro == "t" || ro == "true", "is_read_only must be true: {ro}");

    // 2. Restart primary: stays fenced from NANO-OPERATOR-FENCE.json!
    drop(admin_p);
    primary.stop();
    let mut primary = Daemon::spawn(p.dir.path(), "p2", &p_data, &p.token, &p.primary_args, Some(NO_ARCHIVE));
    let admin_p = connect_admin(&p_data).await;
    let err = admin_p
        .simple_query("INSERT INTO ledger VALUES (2, 'still-fenced')")
        .await
        .expect_err("restart must keep operator fence");
    assert_eq!(sqlstate(&err), "25006");

    // Stop standby: UNFENCE without FORCE is refused because standby attached at fence time is missing!
    drop(admin_s);
    standby.stop();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if value(&admin_p, "SELECT count(*)::text FROM pg_replication_standbys")
            .await
            .as_deref()
            == Some("0")
        {
            break;
        }
        if Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let unfence_err = admin_p
        .simple_query("UNFENCE")
        .await
        .expect_err("UNFENCE with missing standby must be refused");
    assert_eq!(sqlstate(&unfence_err), "55000");

    // Restart standby so it reconnects at epoch 1 -> plain UNFENCE now succeeds!
    let mut standby = Daemon::spawn(p.dir.path(), "s2", &s_data, &p.token, &s_args, Some(NO_ARCHIVE));
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if value(&admin_p, "SELECT count(*)::text FROM pg_replication_standbys")
            .await
            .as_deref()
            == Some("1")
        {
            break;
        }
        assert!(Instant::now() < deadline, "standby did not reconnect");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    admin_p
        .simple_query("UNFENCE")
        .await
        .expect("UNFENCE succeeds once standby is accounted for");
    admin_p
        .simple_query("INSERT INTO ledger VALUES (2, 'two')")
        .await
        .expect("write after UNFENCE");

    // Wait for standby to apply row 2.
    let admin_s = connect_admin(&s_data).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if value(&admin_s, "SELECT count(*)::text FROM ledger").await.as_deref() == Some("2") {
            break;
        }
        assert!(Instant::now() < deadline, "standby did not apply row 2");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // 3. HeliosProxy failover order: FENCE old primary P, THEN pg_promote(true, 30) on standby S!
    admin_p
        .simple_query("FENCE")
        .await
        .expect("operator FENCE before promote");
    assert_eq!(
        value(&admin_s, "SELECT pg_promote(true, 30)").await.as_deref(),
        Some("t"),
        "pg_promote on standby must succeed cleanly over an operator-fenced primary"
    );
    drop(admin_s);

    // Reconnect to newly promoted primary S (epoch 2) and write row 3.
    let admin_s = connect_admin(&s_data).await;
    assert_eq!(
        value(&admin_s, "SELECT pg_is_in_recovery()").await.as_deref(),
        Some("f")
    );
    admin_s
        .simple_query("INSERT INTO ledger VALUES (3, 'from-new-primary')")
        .await
        .expect("write on promoted S");

    // UNFENCE (even FORCE) on P is now refused because P carries NANO-FENCED.json (superseded by epoch 2)!
    assert!(p_data.join("NANO-FENCED.json").exists());
    let admin_p2 = connect_admin(&p_data).await;
    let sup_err = admin_p2
        .simple_query("UNFENCE FORCE")
        .await
        .expect_err("UNFENCE FORCE must be refused on superseded primary");
    assert_eq!(sqlstate(&sup_err), "55000");

    // 4. DEMOTE CHECK and DEMOTE TO promoted S on P!
    let d_chk = query_rows(&admin_p2, &format!("DEMOTE CHECK TO '127.0.0.1:{repl_s}'")).await;
    assert!(
        d_chk.iter().all(|r| r.get(1).and_then(|v| v.as_deref()) == Some("t")),
        "DEMOTE CHECK must pass: {d_chk:?}"
    );
    let demoted = query_rows(&admin_p2, &format!("DEMOTE TO '127.0.0.1:{repl_s}'")).await;
    assert_eq!(demoted[0][1].as_deref(), Some("2"), "demoted to epoch 2: {demoted:?}");
    drop(admin_p2);

    // P now serves as streaming standby of S and receives row 3 + row 4!
    admin_s
        .simple_query("INSERT INTO ledger VALUES (4, 'streamed-after-demote')")
        .await
        .expect("write row 4 on S");
    let admin_p3 = connect_admin(&p_data).await;
    assert_eq!(
        value(&admin_p3, "SELECT pg_is_in_recovery()").await.as_deref(),
        Some("t")
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if value(&admin_p3, "SELECT count(*)::text FROM ledger").await.as_deref() == Some("4") {
            break;
        }
        assert!(Instant::now() < deadline, "demoted P did not stream row 4 from S");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Restart P without --replication-role/--primary-host: RoleOverride keeps P following S!
    drop(admin_p3);
    primary.stop();
    let restart_args = vec![
        "--port".to_string(),
        p.pg_p.to_string(),
        "--http-port".to_string(),
        p.http_p.to_string(),
    ];
    let mut primary_restarted = Daemon::spawn(p.dir.path(), "p3", &p_data, &p.token, &restart_args, Some(NO_ARCHIVE));
    let admin_p4 = connect_admin(&p_data).await;
    assert_eq!(
        value(&admin_p4, "SELECT pg_is_in_recovery()").await.as_deref(),
        Some("t")
    );
    admin_s
        .simple_query("INSERT INTO ledger VALUES (5, 'after-p-restart')")
        .await
        .expect("write row 5 on S");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if value(&admin_p4, "SELECT count(*)::text FROM ledger").await.as_deref() == Some("5") {
            break;
        }
        assert!(Instant::now() < deadline, "restarted demoted P did not stream row 5");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    drop(admin_p4);
    drop(admin_s);
    primary_restarted.stop();
    standby.stop();
}
