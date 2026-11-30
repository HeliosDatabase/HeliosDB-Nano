#![cfg(all(feature = "ha-tier1", target_os = "linux"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Online standalone <-> primary transitions (`ALTER REPLICATION [CHECK] SET ROLE PRIMARY | STANDALONE`).

#[path = "support/physical_pair.rs"]
mod physical_pair;

use physical_pair::*;
use std::process::{Command, Stdio};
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
async fn online_standalone_to_primary_and_back_with_durability() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Standalone node WITHOUT token file: SET ROLE PRIMARY is refused cleanly, nothing changed.
    let no_tok_data = dir.path().join("no_token_node");
    let (pg0, repl0, http0) = (free_port(), free_port(), free_port());
    let mut child = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .args([
            "start",
            "--data-dir",
            &no_tok_data.display().to_string(),
            "--port",
            &pg0.to_string(),
            "--replication-port",
            &repl0.to_string(),
            "--http-port",
            &http0.to_string(),
            "--auth",
            "trust",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let admin0 = connect_admin(&no_tok_data).await;
    let chk0 = query_rows(&admin0, "ALTER REPLICATION CHECK SET ROLE PRIMARY").await;
    assert!(
        chk0.iter().any(|r| r.get(1).and_then(|v| v.as_deref()) == Some("f")),
        "missing token CHECK must fail: {chk0:?}"
    );
    let err0 = admin0
        .simple_query("ALTER REPLICATION SET ROLE PRIMARY")
        .await
        .expect_err("missing token must refuse SET ROLE PRIMARY");
    assert_eq!(sqlstate(&err0), "55000");
    assert_eq!(
        value(&admin0, "SELECT role FROM pg_replication_status")
            .await
            .as_deref(),
        Some("standalone")
    );
    drop(admin0);
    let _ = child.kill();
    let _ = child.wait();

    // 2. Standalone node WITH token file -> SET ROLE PRIMARY -> attach standby -> restart -> SET ROLE STANDALONE.
    let token = token_file(dir.path(), "replication.token", 0x55);
    let p_data = dir.path().join("node_p");
    let s_data = dir.path().join("node_s");
    let (pg_p, repl_p, http_p, pg_s, http_s) = (free_port(), free_port(), free_port(), free_port(), free_port());
    let sa_args = vec![
        "--port".to_string(),
        pg_p.to_string(),
        "--replication-port".to_string(),
        repl_p.to_string(),
        "--http-port".to_string(),
        http_p.to_string(),
    ];

    let mut node_p = Daemon::spawn(dir.path(), "p1", &p_data, &token, &sa_args, Some(NO_ARCHIVE));
    let admin_p = connect_admin(&p_data).await;
    let tcp_p = connect_watched(pg_p).await.0;

    assert_eq!(
        value(&admin_p, "SELECT role FROM pg_replication_status")
            .await
            .as_deref(),
        Some("standalone")
    );
    assert_eq!(
        sqlstate(
            &tcp_p
                .simple_query("ALTER REPLICATION SET ROLE PRIMARY")
                .await
                .unwrap_err()
        ),
        "42501"
    );

    admin_p
        .simple_query("CREATE TABLE docs (id INT PRIMARY KEY, title TEXT)")
        .await
        .unwrap();
    admin_p
        .simple_query("INSERT INTO docs VALUES (1, 'written-while-standalone')")
        .await
        .unwrap();

    let chk = query_rows(&admin_p, "ALTER REPLICATION CHECK SET ROLE PRIMARY").await;
    assert!(
        chk.iter().all(|r| r.get(1).and_then(|v| v.as_deref()) == Some("t")),
        "SET ROLE PRIMARY CHECK must pass: {chk:?}"
    );
    let res = query_rows(&admin_p, "ALTER REPLICATION SET ROLE PRIMARY").await;
    assert_eq!(res[0][0].as_deref(), Some("primary"));
    assert_eq!(
        value(&admin_p, "SELECT role FROM pg_replication_status")
            .await
            .as_deref(),
        Some("primary")
    );

    // Bootstrap and stream to a standby with zero primary restart!
    let sb_args = standby_args(pg_s, repl_p, http_s);
    let mut node_s = Daemon::spawn(dir.path(), "s1", &s_data, &token, &sb_args, Some(NO_ARCHIVE));
    let admin_s = connect_admin(&s_data).await;
    admin_p
        .simple_query("INSERT INTO docs VALUES (2, 'streamed-live')")
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if value(&admin_s, "SELECT count(*)::text FROM docs").await.as_deref() == Some("2") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "standby did not stream from online-enabled primary"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // SET ROLE STANDALONE while standby is attached is refused!
    let attached_err = admin_p
        .simple_query("ALTER REPLICATION SET ROLE STANDALONE")
        .await
        .expect_err("SET ROLE STANDALONE must refuse while standby attached");
    assert_eq!(sqlstate(&attached_err), "55000");

    // Restart node_p without --replication-role: RoleOverride::primary keeps it primary!
    drop(admin_p);
    drop(tcp_p);
    node_p.stop();
    let mut node_p = Daemon::spawn(dir.path(), "p2", &p_data, &token, &sa_args, Some(NO_ARCHIVE));
    let admin_p = connect_admin(&p_data).await;
    assert_eq!(
        value(&admin_p, "SELECT role FROM pg_replication_status")
            .await
            .as_deref(),
        Some("primary")
    );

    // Stop standby, REMOVE STANDBY, then SET ROLE STANDALONE!
    let standby_id = value(&admin_p, "SELECT node_id FROM pg_replication_standbys LIMIT 1").await;
    drop(admin_s);
    node_s.stop();
    if let Some(sid) = standby_id {
        let _ = admin_p
            .simple_query(&format!("ALTER REPLICATION REMOVE STANDBY '{sid}' FORCE"))
            .await;
    }
    let deadline = Instant::now() + Duration::from_secs(10);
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

    let back = query_rows(&admin_p, "ALTER REPLICATION SET ROLE STANDALONE").await;
    assert_eq!(back[0][0].as_deref(), Some("standalone"));
    assert_eq!(
        value(&admin_p, "SELECT role FROM pg_replication_status")
            .await
            .as_deref(),
        Some("standalone")
    );

    // Restart node_p with config saying role = "primary": RoleOverride::standalone keeps it standalone!
    drop(admin_p);
    node_p.stop();
    let primary_cfg = "[replication]\nrole = \"primary\"\n[replication.archive]\nenabled = false\n";
    let mut node_p = Daemon::spawn(dir.path(), "p3", &p_data, &token, &sa_args, Some(primary_cfg));
    let admin_p = connect_admin(&p_data).await;
    assert_eq!(
        value(&admin_p, "SELECT role FROM pg_replication_status")
            .await
            .as_deref(),
        Some("standalone"),
        "RoleOverride::standalone must override config file role = primary on restart"
    );

    drop(admin_p);
    node_p.stop();
}
