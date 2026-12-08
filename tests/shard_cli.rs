#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! End-to-end integration test for `heliosdb-nano shard` cluster CLI:
//! - `shard init --shards 2 --base-port 0` with ephemeral port allocation
//! - `shard table` with out-of-order composite PRIMARY KEY `(tenant_id, order_id)`
//!   auto-detected in declared `pg_index.indkey` order and synced across peers
//! - Slot-routed inserts (120 rows), `shard add` (2 -> 3 online rebalance),
//!   `shard remove` `--yes` guard + (3 -> 2 online drain), `shard status`, `shard down`

use heliosdb_nano::shard::hash::slot_of;
use heliosdb_nano::sql::partition::KeyDatum;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use tokio_postgres::NoTls;

fn bin() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"));
    cmd.env_remove("HELIOSDB_NANO_READY_FILE");
    cmd.env_remove("HELIOSDB_PASSWORD");
    cmd
}

struct ClusterGuard {
    dir: PathBuf,
}

impl Drop for ClusterGuard {
    fn drop(&mut self) {
        let _ = bin()
            .args(["shard", "down", "--dir"])
            .arg(&self.dir)
            .arg("--force")
            .output();
    }
}

fn run_shard(dir: &Path, args: &[&str]) -> Output {
    bin()
        .arg("shard")
        .args(args)
        .arg("--dir")
        .arg(dir)
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

fn run_shard_json(dir: &Path, args: &[&str]) -> Vec<BTreeMap<String, String>> {
    let out = bin()
        .arg("shard")
        .args(args)
        .arg("--dir")
        .arg(dir)
        .args(["--format", "json"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "shard {:?} failed (code {:?}):\nstdout: {}\nstderr: {}",
        args,
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    parse_json_rows(&out.stdout)
}

fn parse_json_rows(stdout: &[u8]) -> Vec<BTreeMap<String, String>> {
    let val: serde_json::Value = serde_json::from_slice(stdout)
        .unwrap_or_else(|e| panic!("invalid JSON from CLI ({e}): {}", String::from_utf8_lossy(stdout)));
    let array = if let Some(arr) = val.as_array() {
        arr.clone()
    } else if let Some(arr) = val.get("rows").and_then(|v| v.as_array()) {
        arr.clone()
    } else {
        panic!("unexpected JSON shape from format_rows: {val}");
    };
    array
        .into_iter()
        .map(|row| {
            let obj = row.as_object().expect("row must be JSON object");
            obj.iter()
                .map(|(k, v)| {
                    let s = match v {
                        serde_json::Value::String(s) => s.clone(),
                        serde_json::Value::Null => String::new(),
                        other => other.to_string(),
                    };
                    (k.clone(), s)
                })
                .collect()
        })
        .collect()
}

async fn pg_connect(sql_addr: &str) -> tokio_postgres::Client {
    let (host, port_str) = sql_addr.split_once(':').expect("host:port sql_addr");
    let port: u16 = port_str.parse().unwrap();
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(host)
        .port(port)
        .user("postgres")
        .dbname("postgres")
        .ssl_mode(tokio_postgres::config::SslMode::Disable);
    let (client, connection) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

async fn refresh_routing(clients: &HashMap<String, tokio_postgres::Client>) -> HashMap<String, Vec<(u16, u16)>> {
    let mut owned = HashMap::new();
    for (shard_id, client) in clients {
        let rows = client
            .query(
                "SELECT first_slot, last_slot FROM hdb_shards WHERE state = 'owned' ORDER BY first_slot",
                &[],
            )
            .await
            .unwrap();
        let ranges = rows
            .into_iter()
            .map(|r| {
                let lo: i32 = r.get(0);
                let hi: i32 = r.get(1);
                (lo as u16, hi as u16)
            })
            .collect();
        owned.insert(shard_id.clone(), ranges);
    }
    owned
}

fn owner_of(slot: u16, owned: &HashMap<String, Vec<(u16, u16)>>) -> String {
    for (shard_id, ranges) in owned {
        if ranges.iter().any(|&(lo, hi)| (lo..=hi).contains(&slot)) {
            return shard_id.clone();
        }
    }
    panic!("no shard owns slot {slot}: {owned:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shard_cli_end_to_end_init_table_add_remove_down() {
    let tmp = tempfile::Builder::new()
        .prefix(".scli_")
        .tempdir_in("/home/admin")
        .unwrap();
    let cluster_dir = tmp.path().join("c");
    let _guard = ClusterGuard {
        dir: cluster_dir.clone(),
    };

    // 1. Initialize a 2-shard cluster on free ephemeral ports.
    let init_rows = run_shard_json(&cluster_dir, &["init", "--shards", "2", "--base-port", "0"]);
    assert_eq!(init_rows.len(), 2, "expected 2 shards: {init_rows:?}");
    let total_init_slots: i64 = init_rows.iter().map(|r| r["owned_slots"].parse::<i64>().unwrap()).sum();
    assert_eq!(total_init_slots, 16_384);
    for r in &init_rows {
        assert_eq!(r["state"], "up");
        assert_eq!(r["owned_slots"].parse::<i64>().unwrap(), 8_192);
    }

    let mut clients: HashMap<String, tokio_postgres::Client> = HashMap::new();
    for r in &init_rows {
        clients.insert(r["shard_id"].clone(), pg_connect(&r["sql_addr"]).await);
    }

    // 2. Create a table with an out-of-order composite PK `(tenant_id, order_id)` on shard-1.
    clients["shard-1"]
        .batch_execute(
            "CREATE TABLE orders (\
                order_id BIGINT NOT NULL, \
                tenant_id TEXT NOT NULL, \
                amount BIGINT NOT NULL, \
                PRIMARY KEY (tenant_id, order_id)\
             )",
        )
        .await
        .unwrap();

    // Register without `--key`: must auto-detect `(tenant_id, order_id)` in pg_index.indkey order.
    let table_rows = run_shard_json(&cluster_dir, &["table", "orders"]);
    assert_eq!(table_rows.len(), 2, "{table_rows:?}");
    for (sid, client) in &clients {
        let sk_rows = client
            .query(
                "SELECT ordinal, column_name FROM hdb_shard_keys WHERE table_name = 'orders' ORDER BY ordinal",
                &[],
            )
            .await
            .unwrap();
        let cols: Vec<(i32, String)> = sk_rows.into_iter().map(|r| (r.get(0), r.get(1))).collect();
        assert_eq!(
            cols,
            vec![(1, "tenant_id".to_string()), (2, "order_id".to_string())],
            "unexpected shard key on {sid}: {cols:?}"
        );
    }

    // 3. Insert 120 slot-routed rows across both shards.
    let owned_2 = refresh_routing(&clients).await;
    let mut expected: BTreeMap<(String, i64), i64> = BTreeMap::new();
    for i in 1..=120_i64 {
        let tenant = format!("t_{}", i % 13);
        let amount = i * 17 + 3;
        let slot = slot_of(&[KeyDatum::Text(tenant.clone()), KeyDatum::Int(i)]);
        let owner = owner_of(slot, &owned_2);
        clients[&owner]
            .execute(
                "INSERT INTO orders (order_id, tenant_id, amount) VALUES ($1, $2, $3)",
                &[&i, &tenant, &amount],
            )
            .await
            .unwrap();
        expected.insert((tenant, i), amount);
    }
    let expected_sum: i64 = expected.values().sum();

    // 4. Scale out 2 -> 3 shards online with automatic rebalance.
    let add_rows = run_shard_json(&cluster_dir, &["add"]);
    assert_eq!(add_rows.len(), 3, "{add_rows:?}");
    let total_add_slots: i64 = add_rows.iter().map(|r| r["owned_slots"].parse::<i64>().unwrap()).sum();
    assert_eq!(total_add_slots, 16_384);
    for r in &add_rows {
        assert_eq!(r["state"], "up");
        let slots = r["owned_slots"].parse::<i64>().unwrap();
        assert!(
            (5461..=5462).contains(&slots),
            "expected balanced 3-shard slot count, got {slots} for {:?}",
            r
        );
    }

    clients.insert(
        add_rows.iter().find(|r| r["shard_id"] == "shard-3").unwrap()["shard_id"].clone(),
        pg_connect(&add_rows.iter().find(|r| r["shard_id"] == "shard-3").unwrap()["sql_addr"]).await,
    );
    let owned_3 = refresh_routing(&clients).await;
    let mut observed_3: BTreeMap<(String, i64), i64> = BTreeMap::new();
    for (sid, client) in &clients {
        let rows = client
            .query("SELECT tenant_id, order_id, amount FROM orders", &[])
            .await
            .unwrap();
        for row in rows {
            let t: String = row.get(0);
            let oid: i64 = row.get(1);
            let amt: i64 = row.get(2);
            let slot = slot_of(&[KeyDatum::Text(t.clone()), KeyDatum::Int(oid)]);
            assert_eq!(
                &owner_of(slot, &owned_3),
                sid,
                "row ({t}, {oid}) returned from non-owner {sid}"
            );
            assert!(
                observed_3.insert((t, oid), amt).is_none(),
                "duplicate row after shard add"
            );
        }
    }
    assert_eq!(observed_3, expected);
    assert_eq!(observed_3.values().sum::<i64>(), expected_sum);

    // 5. `shard remove` without `--yes` must refuse cleanly without touching shard-2.
    let refused = run_shard(&cluster_dir, &["remove", "shard-2"]);
    assert!(!refused.status.success());
    let still_three = run_shard_json(&cluster_dir, &["status"]);
    assert_eq!(still_three.len(), 3);

    // 6. Scale in 3 -> 2 shards (`shard remove shard-2 --yes`) with zero data loss.
    let rem_rows = run_shard_json(&cluster_dir, &["remove", "shard-2", "--yes"]);
    assert_eq!(rem_rows.len(), 2, "{rem_rows:?}");
    let total_rem_slots: i64 = rem_rows.iter().map(|r| r["owned_slots"].parse::<i64>().unwrap()).sum();
    assert_eq!(total_rem_slots, 16_384);
    for r in &rem_rows {
        assert_eq!(r["state"], "up");
        assert_eq!(r["owned_slots"].parse::<i64>().unwrap(), 8_192);
    }

    clients.remove("shard-2");
    let owned_after_rem = refresh_routing(&clients).await;
    let mut observed_after_rem: BTreeMap<(String, i64), i64> = BTreeMap::new();
    for (sid, client) in &clients {
        let rows = client
            .query("SELECT tenant_id, order_id, amount FROM orders", &[])
            .await
            .unwrap();
        for row in rows {
            let t: String = row.get(0);
            let oid: i64 = row.get(1);
            let amt: i64 = row.get(2);
            let slot = slot_of(&[KeyDatum::Text(t.clone()), KeyDatum::Int(oid)]);
            assert_eq!(
                &owner_of(slot, &owned_after_rem),
                sid,
                "row ({t}, {oid}) returned from non-owner {sid} after remove"
            );
            assert!(
                observed_after_rem.insert((t, oid), amt).is_none(),
                "duplicate row after shard remove"
            );
        }
    }
    assert_eq!(observed_after_rem, expected);
    assert_eq!(observed_after_rem.values().sum::<i64>(), expected_sum);

    // 7. Clean shutdown via `shard down`.
    let down_out = run_shard(&cluster_dir, &["down"]);
    assert!(
        down_out.status.success(),
        "shard down failed: {}",
        String::from_utf8_lossy(&down_out.stderr)
    );
    let after_down = run_shard_json(&cluster_dir, &["status"]);
    for r in &after_down {
        assert_eq!(r["state"], "down");
    }
}

#[test]
fn init_installs_declarative_owned_range_and_map_version() {
    use heliosdb_nano::shard::map::SlotState;

    let tmp = tempfile::tempdir().unwrap();
    let missing_shard = bin()
        .arg("init")
        .arg(tmp.path().join("bad-no-shard"))
        .args(["--owned-range", "0-5461"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        !missing_shard.status.success(),
        "--owned-range without --shard-id must fail"
    );

    let data_dir = tmp.path().join("shard-a-data");
    let ok = bin()
        .arg("init")
        .arg(&data_dir)
        .args(["--shard-id", "shard-a", "--owned-range", "0-5461", "--map-version", "1"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        ok.status.success(),
        "init --owned-range failed: {}",
        String::from_utf8_lossy(&ok.stderr)
    );

    let mut cfg = heliosdb_nano::Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(data_dir);
    let db = heliosdb_nano::EmbeddedDatabase::with_config(cfg).unwrap();
    let view = db.storage.shard_state().map.load();
    assert_eq!(view.version, 1);
    assert!(view.confirmed);
    assert_eq!(view.slot_state(0), SlotState::Owned);
    assert_eq!(view.slot_state(5461), SlotState::Owned);
    assert_eq!(view.slot_state(5462), SlotState::Absent);
    assert_eq!(view.owner_hint(0), Some("shard-a"));
    db.close().unwrap();
}
