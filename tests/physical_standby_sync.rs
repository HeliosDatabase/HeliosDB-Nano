//! Spec P2.1 §2, §4: synchronous replication on the PHYSICAL sequence, over
//! the one replication connection (`docs/plans/specs/P2_1_single_connection_control_plane.md`).
//!
//! Real managed daemons, real wire (`tests/support/physical_pair.rs`):
//!
//! * `sync`: a commit on the primary waits until its standby has APPLIED the
//!   commit's physical sequence. With the standby stopped (SIGSTOP — its
//!   socket stays open, it just never acknowledges) an INSERT blocks, and it
//!   returns once the standby runs again (SIGCONT);
//! * `semi-sync` with `min_acks = 2` and one standby: under
//!   `sync_timeout_action = "warn"` the commit returns after the timeout with
//!   a WARN; under `"fail"` the client gets the "synchronous replication not
//!   confirmed" error — and the row is durable on the primary all the same;
//! * 15 s of heartbeat-only traffic never moves the primary's recorded
//!   sequences back, and the primary's `/health` lists the standby with
//!   applied/durable positions that advance with the primary.
//!
//! Red on the base of this change (fa533dbc): commits waited on the native v3
//! channel's LOGICAL acknowledgement, sent before apply, so a sync INSERT
//! returned at once with the standby stopped; `min_acks` and
//! `sync_timeout_action` did not exist (the timeout only warned); the native
//! heartbeat reset the recorded position to 0 every few seconds; and a
//! primary's `/health` listed no standby.

#![cfg(all(feature = "ha-tier1", target_os = "linux"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

#[path = "support/physical_pair.rs"]
mod physical_pair;

use physical_pair::*;
use std::time::{Duration, Instant};

const NOT_CONFIRMED: &str = "synchronous replication not confirmed";

/// Start the pair, standby first in line: a sync primary waits for its
/// standby from its first commit, so the standby must stream before the test
/// writes anything.
async fn start(pair: &Pair, primary_config: &str) -> (Daemon, Daemon) {
    let primary = Daemon::spawn(
        pair.dir.path(),
        "primary",
        &pair.dir.path().join("primary"),
        &pair.token,
        &pair.primary_args,
        Some(primary_config),
    );
    let standby = Daemon::spawn(
        pair.dir.path(),
        "standby",
        &pair.dir.path().join("standby"),
        &pair.token,
        &pair.standby_args,
        None,
    );
    wait_http(pair.http_s, "/ready", 200, Duration::from_secs(90), &standby).await;
    (primary, standby)
}

/// The primary lists its standby as a streaming one that counts toward
/// `min_acks`, durable at least at the primary's current sequence.
async fn wait_following(pair: &Pair, primary: &Daemon, writer: &tokio_postgres::Client) -> serde_json::Value {
    let at = primary_sequence(writer).await;
    let listed = wait_listed(pair.http_p, at, Duration::from_secs(60), primary).await;
    assert_eq!(listed["state"], "streaming", "{listed}");
    assert_eq!(listed["counts_for_sync"], true, "{listed}");
    assert_eq!(listed["pg_port"], pair.pg_s, "{listed}");
    listed
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sync_commit_blocks_while_the_standby_is_paused_and_returns_when_it_resumes() {
    let p = pair();
    let (primary, standby) = start(&p, "[replication]\nsync_mode = \"sync\"\nsync_timeout_ms = 60000\n").await;
    let writer = connect(p.pg_p).await;
    wait_following(&p, &primary, &writer).await;
    let started = Instant::now();
    writer
        .batch_execute("CREATE TABLE t (id INT PRIMARY KEY)")
        .await
        .unwrap();
    writer.batch_execute("INSERT INTO t VALUES (1)").await.unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "a running standby acknowledges promptly: {:?}",
        started.elapsed()
    );
    assert_eq!(settle(p.pg_s, &[1], Duration::from_secs(30)).await, Ok(vec![1]));

    // The standby stops: its session stays open, but nothing is acknowledged.
    standby.pause();
    let blocked = connect(p.pg_p).await;
    let insert = tokio::spawn(async move {
        let started = Instant::now();
        let outcome = blocked.batch_execute("INSERT INTO t VALUES (2)").await;
        (outcome.map_err(|e| e.to_string()), started.elapsed())
    });
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(
        !insert.is_finished(),
        "a sync INSERT returned while its standby could not have applied it; primary log: {}",
        primary.tail(12)
    );
    // The primary has the row already: the commit is local and durable, only
    // its acknowledgement is outstanding.
    assert_eq!(ids(&writer).await, Ok(vec![1, 2]));

    standby.resume();
    let (outcome, elapsed) = tokio::time::timeout(Duration::from_secs(40), insert)
        .await
        .expect("the INSERT returns once the standby runs again")
        .unwrap();
    assert_eq!(outcome, Ok(()), "primary log: {}", primary.tail(12));
    assert!(elapsed >= Duration::from_secs(4), "{elapsed:?}");
    assert_eq!(settle(p.pg_s, &[1, 2], Duration::from_secs(30)).await, Ok(vec![1, 2]));
    assert!(
        !primary.log().contains(NOT_CONFIRMED),
        "nothing timed out: {}",
        primary.tail(12)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn semi_sync_with_min_acks_two_and_one_standby_warns_or_fails_but_the_commit_stands() {
    let p = pair();
    let warn = "[replication]\nsync_mode = \"semi-sync\"\nmin_acks = 2\nsync_timeout_ms = 1500\n\
                sync_timeout_action = \"warn\"\n";
    let (mut primary, _standby) = start(&p, warn).await;
    let writer = connect(p.pg_p).await;
    wait_following(&p, &primary, &writer).await;

    // `warn`: one standby can never make two acknowledgements. A commit
    // returns after the timeout, with a WARN, and the primary then commits
    // asynchronously instead of paying the timeout on every commit — so the
    // commit that pays it may be the primary's own first write (its HTTP
    // auth schema), not this client's; the WARN is what proves the wait.
    writer
        .batch_execute("CREATE TABLE t (id INT PRIMARY KEY)")
        .await
        .unwrap();
    writer.batch_execute("INSERT INTO t VALUES (1)").await.unwrap();
    assert_eq!(ids(&writer).await, Ok(vec![1]), "warn commits");
    let log = primary.log();
    assert!(
        log.contains(NOT_CONFIRMED)
            && log.contains("of 2 required standbys acknowledged")
            && log.contains("sync_timeout_action = \"warn\""),
        "the shortfall is logged: {}",
        primary.tail(12)
    );
    assert_eq!(settle(p.pg_s, &[1], Duration::from_secs(30)).await, Ok(vec![1]));
    drop(writer);
    primary.stop();

    // `fail`: the client is told — and the commit is durable on the primary,
    // like PostgreSQL's cancelled synchronous commit.
    let fail = "[replication]\nsync_mode = \"semi-sync\"\nmin_acks = 2\nsync_timeout_ms = 1500\n\
                sync_timeout_action = \"fail\"\n";
    let mysql_port = free_port();
    let mut primary_args = p.primary_args.clone();
    primary_args.push("--mysql".to_string());
    primary_args.push("--mysql-listen".to_string());
    primary_args.push(format!("127.0.0.1:{mysql_port}"));
    let primary = Daemon::spawn(
        p.dir.path(),
        "primary-fail",
        &p.dir.path().join("primary"),
        &p.token,
        &primary_args,
        Some(fail),
    );
    let writer = connect(p.pg_p).await;
    wait_following(&p, &primary, &writer).await;
    let refused = writer.batch_execute("INSERT INTO t VALUES (2)").await.unwrap_err();
    assert!(
        message(&refused).contains(NOT_CONFIRMED) && message(&refused).contains("durable on this primary"),
        "{refused}"
    );
    let reader = connect(p.pg_p).await;
    assert_eq!(ids(&reader).await, Ok(vec![1, 2]), "the commit stands on the primary");
    assert_eq!(settle(p.pg_s, &[1, 2], Duration::from_secs(30)).await, Ok(vec![1, 2]));
    // `fail` never degrades: the next short commit fails too.
    assert!(reader.batch_execute("INSERT INTO t VALUES (3)").await.is_err());

    // Verify EVERY PG simple, PG extended/prepared, COPY, BEGIN..COMMIT, and MySQL wire path
    // reports `NOT_CONFIRMED` while keeping the local commit on the primary.
    let assert_not_confirmed = |label: &str, err: tokio_postgres::Error| {
        let msg = message(&err);
        assert!(
            msg.contains(NOT_CONFIRMED),
            "{label}: expected `{NOT_CONFIRMED}`, got `{msg}`"
        );
    };
    assert_not_confirmed(
        "pg simple UPDATE",
        reader
            .batch_execute("UPDATE t SET id = 4 WHERE id = 3")
            .await
            .unwrap_err(),
    );
    assert_not_confirmed(
        "pg simple DELETE",
        reader.batch_execute("DELETE FROM t WHERE id = 4").await.unwrap_err(),
    );
    assert_not_confirmed(
        "pg simple BEGIN..INSERT..COMMIT",
        reader
            .batch_execute("BEGIN; INSERT INTO t VALUES (5); COMMIT;")
            .await
            .unwrap_err(),
    );
    assert_eq!(ids(&reader).await, Ok(vec![1, 2, 5]));

    // PG extended/prepared INSERT, UPDATE, DELETE.
    let prep_ins = reader.prepare("INSERT INTO t VALUES ($1)").await.unwrap();
    assert_not_confirmed(
        "pg extended INSERT",
        reader.execute(&prep_ins, &[&6i32]).await.unwrap_err(),
    );
    let prep_upd = reader.prepare("UPDATE t SET id = $1 WHERE id = $2").await.unwrap();
    assert_not_confirmed(
        "pg extended UPDATE",
        reader.execute(&prep_upd, &[&7i32, &6i32]).await.unwrap_err(),
    );
    let prep_del = reader.prepare("DELETE FROM t WHERE id = $1").await.unwrap();
    assert_not_confirmed(
        "pg extended DELETE",
        reader.execute(&prep_del, &[&7i32]).await.unwrap_err(),
    );
    assert_eq!(ids(&reader).await, Ok(vec![1, 2, 5]));

    // PG COPY FROM STDIN.
    {
        use futures::SinkExt;
        let sink = reader.copy_in("COPY t (id) FROM STDIN").await.unwrap();
        futures::pin_mut!(sink);
        sink.send(bytes::Bytes::from_static(b"8\n")).await.unwrap();
        assert_not_confirmed("pg COPY FROM STDIN", sink.finish().await.unwrap_err());
        assert_eq!(ids(&reader).await, Ok(vec![1, 2, 5, 8]));
    }

    // MySQL wire INSERT (trust mode).
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut tcp = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::net::TcpStream::connect(("127.0.0.1", mysql_port)),
        )
        .await
        .expect("mysql connect timeout")
        .expect("mysql connect");
        // Read server initial handshake packet.
        let mut hdr = [0u8; 4];
        tcp.read_exact(&mut hdr).await.unwrap();
        let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
        let mut greet = vec![0u8; len];
        tcp.read_exact(&mut greet).await.unwrap();
        // Send minimal CLIENT_PROTOCOL_41 handshake response for user `root` (trust auth, no password).
        let caps: u32 = 0x0000_0200 | 0x0000_8000 | 0x0000_2000;
        let mut resp = Vec::with_capacity(64);
        resp.extend_from_slice(&caps.to_le_bytes());
        resp.extend_from_slice(&(1u32 << 24).to_le_bytes());
        resp.push(45); // utf8mb4
        resp.extend_from_slice(&[0u8; 23]);
        resp.extend_from_slice(b"root\0");
        resp.push(0); // empty auth response
        let mut pkt = Vec::with_capacity(4 + resp.len());
        pkt.extend_from_slice(&(resp.len() as u32).to_le_bytes()[..3]);
        pkt.push(1);
        pkt.extend_from_slice(&resp);
        tcp.write_all(&pkt).await.unwrap();
        // Read OK packet.
        tcp.read_exact(&mut hdr).await.unwrap();
        let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
        let mut ok_pkt = vec![0u8; len];
        tcp.read_exact(&mut ok_pkt).await.unwrap();
        assert_eq!(ok_pkt[0], 0x00, "mysql handshake ok: {ok_pkt:?}");
        // Send COM_QUERY: INSERT INTO t VALUES (9).
        let sql = b"INSERT INTO t VALUES (9)";
        let qlen = (1 + sql.len()) as u32;
        let mut qpkt = Vec::with_capacity(5 + sql.len());
        qpkt.extend_from_slice(&qlen.to_le_bytes()[..3]);
        qpkt.push(0);
        qpkt.push(0x03); // COM_QUERY
        qpkt.extend_from_slice(sql);
        tcp.write_all(&qpkt).await.unwrap();
        // Read ERR packet (0xFF).
        tcp.read_exact(&mut hdr).await.unwrap();
        let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
        let mut err_pkt = vec![0u8; len];
        tcp.read_exact(&mut err_pkt).await.unwrap();
        assert_eq!(err_pkt[0], 0xFF, "mysql INSERT must return ERR packet: {err_pkt:?}");
        let err_msg = String::from_utf8_lossy(&err_pkt[9..]);
        assert!(
            err_msg.contains(NOT_CONFIRMED),
            "mysql INSERT expected `{NOT_CONFIRMED}`, got `{err_msg}`"
        );
        assert_eq!(ids(&reader).await, Ok(vec![1, 2, 5, 8, 9]));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn heartbeats_never_regress_the_recorded_sequences_and_health_lists_the_standby() {
    let p = pair();
    let (primary, _standby) = start(&p, "[replication]\nsync_mode = \"async\"\n").await;
    let writer = connect(p.pg_p).await;
    writer
        .batch_execute("CREATE TABLE t (id INT PRIMARY KEY)")
        .await
        .unwrap();
    writer.batch_execute("INSERT INTO t VALUES (1), (2)").await.unwrap();
    let first = wait_following(&p, &primary, &writer).await;
    let node = first["node_id"].as_str().unwrap().to_string();
    for field in ["applied", "durable"] {
        lsn(first[field].as_str().unwrap());
    }
    assert!(first["lag_bytes"].is_u64() && first["last_seen"].is_i64(), "{first}");

    // 15 s in which the standby only heartbeats (an idle primary) — save one
    // row in the middle, so the positions must also ADVANCE.
    let mut seen = (
        first["applied_sequence"].as_u64().unwrap(),
        first["durable_sequence"].as_u64().unwrap(),
        first["last_seen"].as_i64().unwrap(),
    );
    let initial = seen;
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut wrote = false;
    while Instant::now() < deadline {
        if !wrote && deadline - Instant::now() < Duration::from_millis(7_500) {
            writer.batch_execute("INSERT INTO t VALUES (3)").await.unwrap();
            wrote = true;
        }
        let listed = listed_standbys(p.http_p).await;
        let standby = listed
            .iter()
            .find(|standby| standby["node_id"] == node.as_str())
            .unwrap_or_else(|| panic!("the standby left the registry: {listed:?}"));
        let now = (
            standby["applied_sequence"].as_u64().unwrap(),
            standby["durable_sequence"].as_u64().unwrap(),
            standby["last_seen"].as_i64().unwrap(),
        );
        assert!(
            now.0 >= seen.0 && now.1 >= seen.1 && now.2 >= seen.2,
            "a recorded position moved back: {seen:?} -> {now:?}"
        );
        assert!(now.1 <= now.0, "durable above applied: {now:?}");
        seen = now;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let target = primary_sequence(&writer).await;
    let last = wait_listed(p.http_p, target, Duration::from_secs(30), &primary).await;
    assert!(
        last["applied_sequence"].as_u64().unwrap() > initial.0,
        "the standby's position advanced with the primary: {initial:?} -> {last}"
    );
    assert!(
        last["last_seen"].as_i64().unwrap() > initial.2,
        "heartbeats refresh last_seen: {initial:?} -> {last}"
    );
    assert_eq!(
        settle(p.pg_s, &[1, 2, 3], Duration::from_secs(30)).await,
        Ok(vec![1, 2, 3])
    );
}

/// Fix 5 safety: `MERGE BRANCH` must release sequence `mutation_owner` stripes
/// inside `WriteOutcome::Applied` BEFORE waiting for a synchronous standby ACK.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_branch_releases_sequence_stripes_before_sync_standby_wait() {
    let p = pair();
    let (primary, standby) = start(&p, "[replication]\nsync_mode = \"sync\"\nsync_timeout_ms = 60000\n").await;
    let writer = connect(p.pg_p).await;
    wait_following(&p, &primary, &writer).await;
    writer
        .batch_execute(
            "CREATE TABLE ms_t (k TEXT PRIMARY KEY, s SERIAL);
             INSERT INTO ms_t (k) VALUES ('m1');
             CREATE SEQUENCE other_seq START 1 CACHE 1;",
        )
        .await
        .unwrap();
    writer.batch_execute("CREATE BRANCH b_ms").await.unwrap();
    writer.batch_execute("USE BRANCH b_ms").await.unwrap();
    writer
        .batch_execute("INSERT INTO ms_t VALUES ('b1', 50)")
        .await
        .unwrap();
    writer.batch_execute("USE BRANCH main").await.unwrap();

    // Pause standby so MERGE BRANCH blocks waiting for synchronous replication ACK.
    standby.pause();
    let merge_client = connect(p.pg_p).await;
    let merge_task = tokio::spawn(async move { merge_client.batch_execute("MERGE BRANCH b_ms INTO main").await });
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !merge_task.is_finished(),
        "MERGE BRANCH should be waiting for paused standby"
    );

    // While MERGE BRANCH waits on the standby, both the merged table's sequence AND
    // another sequence must answer `nextval()` promptly (stripes already released).
    let caller = connect(p.pg_p).await;
    let t0 = Instant::now();
    let r1 = tokio::time::timeout(
        Duration::from_secs(5),
        caller.simple_query("SELECT nextval('ms_t_s_seq')"),
    )
    .await
    .expect("ms_t_s_seq nextval blocked while MERGE BRANCH waited for paused standby")
    .unwrap();
    let r2 = tokio::time::timeout(
        Duration::from_secs(5),
        caller.simple_query("SELECT nextval('other_seq')"),
    )
    .await
    .expect("other_seq nextval blocked while MERGE BRANCH waited for paused standby")
    .unwrap();
    assert!(t0.elapsed() < Duration::from_secs(5));
    let val_of = |msgs: Vec<tokio_postgres::SimpleQueryMessage>| -> i64 {
        msgs.into_iter()
            .find_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0)?.parse().ok(),
                _ => None,
            })
            .unwrap()
    };
    assert!(val_of(r1) >= 51, "merged sequence must already be advanced past 50");
    assert_eq!(val_of(r2), 1);

    standby.resume();
    tokio::time::timeout(Duration::from_secs(30), merge_task)
        .await
        .expect("MERGE BRANCH did not finish after standby resumed")
        .unwrap()
        .unwrap();
}
