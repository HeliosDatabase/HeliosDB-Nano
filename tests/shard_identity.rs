//! Integration tests for node, shard, and cluster identity (`NANO-NODE.json`,
//! `shard:identity`), CLI `init --cluster-id [--shard-id]`, `ALTER SYSTEM SET
//! CLUSTER ID | SHARD ID`, `hdb_wait_for_position`, `/ready` & `/health` HTTP
//! `identity` payloads, and physical checkpoint/backup restoration rules.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use std::process::Command;
use std::sync::Arc;

use axum::{body::Body, http::Request, routing::get, Json, Router};
use heliosdb_nano::api::{
    attach_http_auth_with_node_status, HttpAuthPolicy, IdentityStatus, NodeIdentityReport,
};
use heliosdb_nano::shard::identity::{
    identity_json_from_snapshot, read_node_identity_file, NODE_IDENTITY_FILE,
};
use heliosdb_nano::storage::backup::{
    execute_online_backup, restore_physical_backup_to_dir, OnlineBackupOptions,
};
use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use tower::ServiceExt;

#[test]
fn cli_init_cluster_and_shard_id_creates_0600_node_file_and_persists() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("node1");
    let cluster_uuid = "5b1e4a00-1111-4222-8333-444455556666";

    let status = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .args([
            "init",
            data_dir.to_str().unwrap(),
            "--cluster-id",
            cluster_uuid,
            "--shard-id",
            "shard-0",
        ])
        .status()
        .unwrap();
    assert!(status.success(), "heliosdb-nano init must succeed");

    let node_file = data_dir.join(NODE_IDENTITY_FILE);
    assert!(node_file.is_file(), "NANO-NODE.json must exist");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&node_file).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "NANO-NODE.json must be mode 0600");
    }

    let first_node_id = read_node_identity_file(&data_dir).unwrap().unwrap();

    // Re-running init --cluster-id on an initialized directory must fail without overwriting.
    let status2 = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .args([
            "init",
            data_dir.to_str().unwrap(),
            "--cluster-id",
            "99999999-1111-4222-8333-444455556666",
        ])
        .status()
        .unwrap();
    assert!(!status2.success(), "re-init with --cluster-id must refuse");

    // Reopen and verify persisted identity.
    let db = EmbeddedDatabase::new(&data_dir).unwrap();
    let snap = db.shard_identity_snapshot();
    assert_eq!(snap.node_id, first_node_id.to_string());
    assert_eq!(snap.cluster_id, cluster_uuid);
    assert_eq!(snap.shard_id, "shard-0");
    // Sharded node with map version 0 reports writable = false until map is installed.
    assert!(!snap.writable);
    assert_eq!(snap.shard_map_version, 0);

    // Once initialized with `--cluster-id`, `ALTER SYSTEM SET CLUSTER ID` is refused (`55000`).
    let err = db
        .execute("ALTER SYSTEM SET CLUSTER ID = '11111111-2222-4333-8444-555566667777'")
        .unwrap_err();
    assert_eq!(err.raised_sqlstate(), Some("55000"));
    db.close().unwrap();
}

#[test]
fn generated_cluster_id_allows_one_time_join_and_shard_id_lifecycle() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("unclustered");
    let db = EmbeddedDatabase::new(&data_dir).unwrap();

    let initial = db.shard_identity_snapshot();
    assert!(!initial.cluster_id.is_empty());
    assert_eq!(initial.shard_id, "");
    assert!(initial.writable, "unsharded standalone node is writable");

    // Inside a transaction block, shard admin statements fail with 25001.
    db.execute("BEGIN").unwrap();
    let tx_err = db
        .execute("ALTER SYSTEM SET CLUSTER ID = '22222222-3333-4444-8555-666677778888'")
        .unwrap_err();
    assert!(
        tx_err.to_string().contains("transaction") || tx_err.raised_sqlstate() == Some("25001"),
        "expected transaction-block refusal, got {tx_err:?}"
    );
    db.execute("ROLLBACK").unwrap();

    // Nil UUID is refused with 22023.
    let nil_err = db
        .execute("ALTER SYSTEM SET CLUSTER ID = '00000000-0000-0000-0000-000000000000'")
        .unwrap_err();
    assert_eq!(nil_err.raised_sqlstate(), Some("22023"));

    // One-time join succeeds on generated unsharded node.
    let target_cid = "22222222-3333-4444-8555-666677778888";
    db.execute(&format!("ALTER SYSTEM SET CLUSTER ID = '{target_cid}'"))
        .unwrap();
    assert_eq!(db.shard_identity_snapshot().cluster_id, target_cid);

    // Second join attempt is refused with 55000.
    let dup_err = db
        .execute("ALTER SYSTEM SET CLUSTER ID '33333333-4444-4555-8666-777788889999'")
        .unwrap_err();
    assert_eq!(dup_err.raised_sqlstate(), Some("55000"));

    // Set shard id -> becomes sharded; map version 0 -> writable = false.
    db.execute("ALTER SYSTEM SET SHARD ID = 's1'").unwrap();
    let s1 = db.shard_identity_snapshot();
    assert_eq!(s1.shard_id, "s1");
    assert!(!s1.writable);

    // Install map version 1 owning slots 0..=8191 -> writable = true!
    db.execute("ALTER SHARD MAP SET VERSION 1 OWNED ((0, 8191))")
        .unwrap();
    let s1_mapped = db.shard_identity_snapshot();
    assert!(s1_mapped.writable);
    assert_eq!(s1_mapped.shard_map_version, 1);

    // Resetting shard_id while slots are owned/retained is refused with 55000!
    let reset_err = db.execute("ALTER SYSTEM RESET SHARD ID").unwrap_err();
    assert_eq!(reset_err.raised_sqlstate(), Some("55000"));
    db.close().unwrap();

    // Fresh sharded node with no map can reset shard_id cleanly.
    let dir2 = tempfile::tempdir().unwrap();
    let db2 = EmbeddedDatabase::new(dir2.path().join("fresh")).unwrap();
    db2.execute("ALTER SYSTEM SET SHARD ID 'temp_shard'").unwrap();
    assert_eq!(db2.shard_identity_snapshot().shard_id, "temp_shard");
    db2.execute("ALTER SYSTEM RESET SHARD ID").unwrap();
    assert_eq!(db2.shard_identity_snapshot().shard_id, "");
    assert!(db2.shard_identity_snapshot().writable);
    db2.close().unwrap();
}

#[test]
fn config_toml_shard_section_and_startup_mismatch_checks() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("cfg_node");
    let token_path = dir.path().join("move.token");
    std::fs::write(&token_path, "0123456789abcdef0123456789abcdef\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    let toml_text = format!(
        r#"
[shard]
cluster_id = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
shard_id = "shard-a"
node_id = "11111111-2222-4333-8444-555555555555"
move_listen = "127.0.0.1:0"
move_token_file = "{}"
move_tls_enabled = false
move_tls_cert_path = ""
move_tls_key_path = ""
move_tls_ca_path = ""
allow_insecure_remote = true
max_concurrent_moves = 1
drop_retention_secs = 300
move_batch_rows = 500
move_copy_rate = 10485760
verify_write_groups = true
rebalancer_enabled = false
rebalance_interval_secs = 30
rebalance_imbalance_percent = 15
rebalance_max_batch_slots = 256
rebalance_metric = "slots"

[[shard.peers]]
shard_id = "shard-b"
pg_addr = "127.0.0.1:15432"
move_addr = "127.0.0.1:17432"
"#,
        token_path.display()
    );

    let mut cfg: Config = toml::from_str(&toml_text).unwrap();
    cfg.shard.move_tls_cert_path = None;
    cfg.shard.move_tls_key_path = None;
    cfg.shard.move_tls_ca_path = None;
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(data_dir.clone());

    let db = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
    let snap = db.shard_identity_snapshot();
    assert_eq!(snap.cluster_id, "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee");
    assert_eq!(snap.shard_id, "shard-a");
    assert_eq!(snap.node_id, "11111111-2222-4333-8444-555555555555");
    assert!(snap.capabilities.contains(&"range_export_v1".to_string()));
    assert!(snap.capabilities.contains(&"reference_broadcast_v1".to_string()));
    db.close().unwrap();

    // Reopening with a conflicting cluster_id, shard_id, or node_id must fail at startup!
    let mut bad_cluster = cfg.clone();
    bad_cluster.shard.cluster_id = Some("ffffffff-bbbb-4ccc-8ddd-eeeeeeeeeeee".to_string());
    assert!(EmbeddedDatabase::with_config(bad_cluster).is_err());

    let mut bad_shard = cfg.clone();
    bad_shard.shard.shard_id = Some("shard-other".to_string());
    assert!(EmbeddedDatabase::with_config(bad_shard).is_err());

    let mut bad_node = cfg;
    bad_node.shard.node_id = Some("99999999-2222-4333-8444-555555555555".to_string());
    assert!(EmbeddedDatabase::with_config(bad_node).is_err());
}

#[test]
fn wait_for_position_and_physical_backup_restore_marks_map_unconfirmed() {
    let dir = tempfile::tempdir().unwrap();
    let src_dir = dir.path().join("src_node");
    let backup_dir = dir.path().join("backups");
    std::fs::create_dir_all(&backup_dir).unwrap();

    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(src_dir.clone());
    cfg.dump.dump_dir = backup_dir.display().to_string();

    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    db.execute("ALTER SYSTEM SET SHARD ID = 's0'").unwrap();
    db.execute("ALTER SHARD MAP SET VERSION 3 OWNED ALL").unwrap();
    db.execute("CREATE TABLE t (id BIGINT PRIMARY KEY) SHARD KEY (id)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (10), (20)").unwrap();

    let snap_before = db.shard_identity_snapshot();
    assert!(snap_before.writable);
    assert!(snap_before.map_confirmed);

    // Current position is already reached -> returns true immediately.
    let rows = db
        .query(
            &format!(
                "SELECT hdb_wait_for_position('{}', 50)",
                snap_before.commit_position
            ),
            &[],
        )
        .unwrap();
    assert_eq!(rows[0].values[0], Value::Boolean(true));

    // Far-future LSN times out cleanly and returns false.
    let rows_timeout = db
        .query("SELECT hdb_wait_for_position('FFFF/FFFFFFFF', 15)", &[])
        .unwrap();
    assert_eq!(rows_timeout[0].values[0], Value::Boolean(false));

    // Take a physical checkpoint backup and restore it into a DIFFERENT directory.
    let rec = execute_online_backup(
        &db,
        "phys1",
        &OnlineBackupOptions {
            format: "physical".to_string(),
            ..Default::default()
        },
    )
    .unwrap();
    let src_node_id = snap_before.node_id.clone();
    db.close().unwrap();

    let restored_dir = dir.path().join("restored_node");
    restore_physical_backup_to_dir(std::path::Path::new(&rec.path), &restored_dir).unwrap();
    assert!(
        !restored_dir.join(NODE_IDENTITY_FILE).exists(),
        "physical restore must never copy source NANO-NODE.json"
    );

    let restored_db = EmbeddedDatabase::new(&restored_dir).unwrap();
    let snap_restored = restored_db.shard_identity_snapshot();
    assert_ne!(
        snap_restored.node_id, src_node_id,
        "restored node must mint its own node_id"
    );
    assert_eq!(snap_restored.shard_map_version, 3);
    assert!(
        !snap_restored.map_confirmed,
        "restored shard map must open unconfirmed"
    );
    assert!(
        !snap_restored.writable,
        "unconfirmed shard map must report writable = false"
    );

    // `ALTER SHARD MAP CONFIRM VERSION 3` re-confirms and restores writability!
    restored_db
        .execute("ALTER SHARD MAP CONFIRM VERSION 3")
        .unwrap();
    let snap_confirmed = restored_db.shard_identity_snapshot();
    assert!(snap_confirmed.map_confirmed);
    assert!(snap_confirmed.writable);
    restored_db.close().unwrap();
}

#[tokio::test]
async fn http_ready_and_health_expose_identity_without_auth() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("ALTER SYSTEM SET SHARD ID = 'http-s0'").unwrap();

    let db_for_status = Arc::clone(&db);
    let identity_status: IdentityStatus = Arc::new(move || {
        let snap = db_for_status.shard_identity_snapshot();
        Some(NodeIdentityReport {
            identity: identity_json_from_snapshot(&snap),
            sync_state: snap.sync_state,
            min_acks: snap.min_acks,
        })
    });

    async fn dummy() -> Json<serde_json::Value> {
        Json(serde_json::json!({"ok": true}))
    }
    let policy = Arc::new(HttpAuthPolicy::from_wire(Some("s3cr3t".to_string()), None, true));
    let app = attach_http_auth_with_node_status(
        Router::new().route("/api/private", get(dummy)),
        policy,
        None,
        Some(identity_status),
    );

    // `/ready` answers 200 without credentials even when auth is required, reporting writable=false before map is set.
    let resp = app
        .clone()
        .oneshot(Request::builder().uri("/ready").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), axum::http::StatusCode::OK);
    let body_bytes = axum::body::to_bytes(resp.into_body(), 64 * 1024).await.unwrap();
    let ready_json: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(ready_json["ready"], true);
    assert_eq!(ready_json["identity"]["shard_id"], "http-s0");
    assert_eq!(ready_json["identity"]["role"], "standalone");
    assert_eq!(ready_json["identity"]["writable"], false);
    assert_eq!(ready_json["identity"]["shard_map_version"], 0);

    // Install map -> `/health` and `/ready` immediately reflect writable=true and shard_map_version=7.
    db.execute("ALTER SHARD MAP SET VERSION 7 OWNED ALL").unwrap();
    let resp_h = app
        .oneshot(Request::builder().uri("/health").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp_h.status(), axum::http::StatusCode::OK);
    let h_bytes = axum::body::to_bytes(resp_h.into_body(), 64 * 1024).await.unwrap();
    let health_json: serde_json::Value = serde_json::from_slice(&h_bytes).unwrap();
    assert_eq!(health_json["status"], "ok");
    assert_eq!(health_json["identity"]["writable"], true);
    assert_eq!(health_json["identity"]["shard_map_version"], 7);
}
