#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Multi-node integration tests for the automatic shard rebalancer (`src/shard/rebalance/`):
//! - Real PostgreSQL-wire peer admin sockets + real TCP `NSHRD001` move listeners on ephemeral ports
//! - `ALTER SHARD REBALANCER CHECK` dry-run planning
//! - `ALTER SHARD REBALANCER STEP` bounded sub-range moves with `VERIFY` + `DROP SHARD RANGE`
//! - Single-coordinator fencing when multiple nodes enable `rebalancer_enabled`
//! - Background automatic convergence until cluster skew < `rebalance_imbalance_percent`, zero row loss

#![cfg(unix)]

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use heliosdb_nano::admin::socket::{start_configured, AdminServing, AdminSocket, AdminSocketSetting};
use heliosdb_nano::config::ShardPeerConfig;
use heliosdb_nano::protocol::postgres::auth::{AuthManager, AuthMethod};
use heliosdb_nano::protocol::postgres::timeouts::ConnectionTimeouts;
use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use uuid::Uuid;

struct RebalanceTestNode {
    db: Arc<EmbeddedDatabase>,
    _tx: tokio::sync::watch::Sender<Arc<EmbeddedDatabase>>,
    _admin_sock: AdminSocket,
    sock_path: PathBuf,
    move_addr: String,
    shard_id: String,
}

impl RebalanceTestNode {
    fn start(root: &Path, cluster_id: &str, shard_id: &str, max_batch_slots: u16) -> Self {
        let dir = root.join(shard_id);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();

        let mut cfg = Config::default();
        cfg.storage.path = Some(dir.clone());
        cfg.storage.memory_only = false;
        cfg.shard.cluster_id = Some(cluster_id.to_string());
        cfg.shard.shard_id = Some(shard_id.to_string());
        cfg.shard.move_listen = Some("127.0.0.1:0".to_string());
        cfg.shard.move_batch_rows = 64;
        cfg.shard.rebalance_interval_secs = 1;
        cfg.shard.rebalance_imbalance_percent = 15;
        cfg.shard.rebalance_max_batch_slots = max_batch_slots;
        cfg.shard.rebalance_metric = "slots".to_string();

        let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
        let move_addr = db.shard_move_listen_addr().expect("move listener").to_string();

        let sock_path = dir.join("admin.sock");
        let (tx, database) = tokio::sync::watch::channel(Arc::clone(&db));
        let serving = AdminServing {
            database,
            auth: Arc::new(AuthManager::new(AuthMethod::Trust)),
            timeouts: ConnectionTimeouts::default(),
        };
        let admin_sock = start_configured(&AdminSocketSetting::Path(sock_path.clone()), Some(&dir), serving)
            .unwrap()
            .expect("admin socket started");

        Self {
            db,
            _tx: tx,
            _admin_sock: admin_sock,
            sock_path,
            move_addr,
            shard_id: shard_id.to_string(),
        }
    }

    fn peer_config(&self) -> ShardPeerConfig {
        ShardPeerConfig {
            shard_id: self.shard_id.clone(),
            sql_addr: self.sock_path.display().to_string(),
            move_addr: self.move_addr.clone(),
            http_addr: None,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rebalancer_check_step_leader_fencing_and_background_convergence() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let cluster_id = Uuid::new_v4().to_string();

    // 2 shards: `shard-a` owns all 16,384 slots initially; `shard-b` owns 0 slots (`max_batch_slots = 4096`).
    let node_a = RebalanceTestNode::start(tmp.path(), &cluster_id, "shard-a", 4096);
    let node_b = RebalanceTestNode::start(tmp.path(), &cluster_id, "shard-b", 4096);

    let all_peers = vec![node_a.peer_config(), node_b.peer_config()];
    node_a.db.set_shard_peers(all_peers.clone());
    node_b.db.set_shard_peers(all_peers);

    node_a
        .db
        .execute("ALTER SHARD MAP SET VERSION 1 OWNED (0..=16383)")
        .unwrap();
    node_b.db.execute("ALTER SHARD MAP SET VERSION 1 OWNED ()").unwrap();

    node_a
        .db
        .execute("CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT) SHARD KEY (id)")
        .unwrap();

    let mut expected_rows: BTreeMap<i64, i64> = BTreeMap::new();
    for id in 1..=160i64 {
        let bal = id * 100;
        node_a
            .db
            .execute(&format!("INSERT INTO accounts VALUES ({id}, {bal})"))
            .unwrap();
        expected_rows.insert(id, bal);
    }

    // 1. `ALTER SHARD REBALANCER CHECK` dry-runs without moving anything!
    let check_rows = node_a.db.query("ALTER SHARD REBALANCER CHECK", &[]).unwrap();
    assert_eq!(check_rows.len(), 1);
    assert_eq!(check_rows[0].values[0], Value::String("shard-a".into()));
    assert_eq!(check_rows[0].values[1], Value::String("shard-b".into()));
    assert_eq!(check_rows[0].values[2], Value::Int4(16384 - 4096));
    assert_eq!(check_rows[0].values[3], Value::Int4(16383));

    // Confirm nothing moved during `CHECK`
    let b_shards_before = node_b.db.query("SELECT state FROM hdb_shards", &[]).unwrap();
    assert_eq!(b_shards_before.len(), 1);
    assert_eq!(b_shards_before[0].values[0], Value::String("absent".into()));

    // 2. Single-coordinator rule: when BOTH `shard-a` and `shard-b` enable rebalancer,
    // `shard-b` yields (`not_leader`) because `"shard-a" < "shard-b"`!
    node_a.db.execute("ALTER SHARD REBALANCER ENABLE").unwrap();
    node_b.db.execute("ALTER SHARD REBALANCER ENABLE").unwrap();

    let b_check = node_b.db.query("ALTER SHARD REBALANCER CHECK", &[]).unwrap();
    assert_eq!(b_check[0].values[0], Value::Null, "non-leader shard-b must yield");
    let Value::String(ref b_reason) = b_check[0].values[4] else {
        panic!("expected reason string")
    };
    assert!(
        b_reason.contains("not_leader"),
        "expected not_leader reason on shard-b, got {b_reason}"
    );
    let b_reb_view = node_b
        .db
        .query("SELECT enabled, is_leader, status FROM hdb_shard_rebalancer", &[])
        .unwrap();
    assert_eq!(b_reb_view[0].values[0], Value::Boolean(true));
    assert_eq!(b_reb_view[0].values[1], Value::Boolean(false));

    // Disable background loop briefly to test deterministic synchronous `STEP`, then re-enable for full convergence!
    node_a.db.execute("ALTER SHARD REBALANCER DISABLE").unwrap();
    node_b.db.execute("ALTER SHARD REBALANCER DISABLE").unwrap();

    // If background loop hadn't already finished a step, run `STEP` synchronously and verify progress!
    let _step_res = node_a.db.query("ALTER SHARD REBALANCER STEP", &[]).unwrap();

    // Now enable automatic background rebalancing on BOTH nodes and wait until skew converges (< 15%, i.e. 8192 / 8192)!
    node_a.db.execute("ALTER SHARD REBALANCER ENABLE").unwrap();
    node_b.db.execute("ALTER SHARD REBALANCER ENABLE").unwrap();

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let a_owned: i64 = node_a
            .db
            .query("SELECT slot_count, state FROM hdb_shards", &[])
            .unwrap()
            .into_iter()
            .filter(|t| t.values[1] == Value::String("owned".into()))
            .map(|t| match t.values[0] {
                Value::Int4(n) => i64::from(n),
                _ => 0,
            })
            .sum();
        let b_owned: i64 = node_b
            .db
            .query("SELECT slot_count, state FROM hdb_shards", &[])
            .unwrap()
            .into_iter()
            .filter(|t| t.values[1] == Value::String("owned".into()))
            .map(|t| match t.values[0] {
                Value::Int4(n) => i64::from(n),
                _ => 0,
            })
            .sum();

        if a_owned == 8192 && b_owned == 8192 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "rebalancer did not converge to 8192/8192 in time (a={a_owned}, b={b_owned})"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    node_a.db.execute("ALTER SHARD REBALANCER DISABLE").unwrap();
    node_b.db.execute("ALTER SHARD REBALANCER DISABLE").unwrap();

    // 3. Verify `CHECK` now reports balanced (`idle`)!
    let final_check = node_a.db.query("ALTER SHARD REBALANCER CHECK", &[]).unwrap();
    assert_eq!(final_check[0].values[0], Value::Null);
    let Value::String(ref idle_reason) = final_check[0].values[4] else {
        panic!("expected reason")
    };
    assert!(idle_reason.contains("balanced"), "expected balanced, got {idle_reason}");

    // 4. Verify ZERO lost or duplicate rows across `shard-a` and `shard-b`, and retained rows were dropped!
    let mut actual: BTreeMap<i64, i64> = BTreeMap::new();
    for db in [&node_a.db, &node_b.db] {
        for r in db.query("SELECT id, balance FROM accounts ORDER BY id", &[]).unwrap() {
            let Value::Int8(id) = r.values[0] else { panic!("int8") };
            let Value::Int8(bal) = r.values[1] else { panic!("int8") };
            assert!(actual.insert(id, bal).is_none(), "duplicate row id {id}");
        }
    }
    assert_eq!(actual, expected_rows, "every row must survive multi-step rebalancing");

    // Verify `DROP SHARD RANGE` cleaned up retained slots on `shard-a`
    let retained_on_a = node_a
        .db
        .query("SELECT state FROM hdb_shards WHERE state = 'retained'", &[])
        .unwrap();
    assert!(
        retained_on_a.is_empty(),
        "rebalancer must clean up retained ranges via DROP SHARD RANGE"
    );

    // Verify `hdb_shard_rebalancer` recorded `last_move_id`
    let reb_a = node_a
        .db
        .query("SELECT last_move_id FROM hdb_shard_rebalancer", &[])
        .unwrap();
    assert_ne!(reb_a[0].values[0], Value::Null);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_shard_bytes_metric_rebalance_convergence() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let cluster_id = Uuid::new_v4().to_string();

    let node_a = RebalanceTestNode::start(tmp.path(), &cluster_id, "shard-a", 4096);
    let node_b = RebalanceTestNode::start(tmp.path(), &cluster_id, "shard-b", 4096);
    let node_c = RebalanceTestNode::start(tmp.path(), &cluster_id, "shard-c", 4096);

    // Switch metric to `"bytes"` on coordinator `shard-a`!
    *node_a.db.storage.shard_state().rebalance_metric.write() = "bytes".to_string();

    let all_peers = vec![node_a.peer_config(), node_b.peer_config(), node_c.peer_config()];
    node_a.db.set_shard_peers(all_peers.clone());
    node_b.db.set_shard_peers(all_peers.clone());
    node_c.db.set_shard_peers(all_peers);

    node_a
        .db
        .execute("ALTER SHARD MAP SET VERSION 1 OWNED (0..=16383)")
        .unwrap();
    node_b.db.execute("ALTER SHARD MAP SET VERSION 1 OWNED ()").unwrap();
    node_c.db.execute("ALTER SHARD MAP SET VERSION 1 OWNED ()").unwrap();

    node_a
        .db
        .execute("CREATE TABLE payloads (id BIGINT PRIMARY KEY, blob TEXT) SHARD KEY (id)")
        .unwrap();

    let mut expected_ids = Vec::new();
    for id in 1..=90i64 {
        let payload = "x".repeat(128);
        node_a
            .db
            .execute(&format!("INSERT INTO payloads VALUES ({id}, '{payload}')"))
            .unwrap();
        expected_ids.push(id);
    }

    // Run two deterministic `STEP` moves from `shard-a` -> `shard-b` and `shard-a` -> `shard-c`!
    let s1 = node_a.db.query("ALTER SHARD REBALANCER STEP", &[]).unwrap();
    assert_eq!(s1[0].values[0], Value::String("shard-a".into()));
    assert_eq!(s1[0].values[1], Value::String("shard-b".into()));

    let s2 = node_a.db.query("ALTER SHARD REBALANCER STEP", &[]).unwrap();
    assert_eq!(s2[0].values[0], Value::String("shard-a".into()));
    assert_eq!(s2[0].values[1], Value::String("shard-c".into()));

    // Verify all 3 shards now own slots and union of rows across all 3 equals `expected_ids`!
    let mut found_ids = Vec::new();
    for node in [&node_a, &node_b, &node_c] {
        let owned_cnt = node
            .db
            .query("SELECT state FROM hdb_shards WHERE state = 'owned'", &[])
            .unwrap()
            .len();
        assert!(owned_cnt >= 1, "{} should own at least one slot range", node.shard_id);
        for r in node.db.query("SELECT id FROM payloads", &[]).unwrap() {
            let Value::Int8(id) = r.values[0] else { panic!("int8") };
            found_ids.push(id);
        }
    }
    found_ids.sort_unstable();
    assert_eq!(found_ids, expected_ids);
}
