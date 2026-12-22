#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

//! Sprint 0 verification tests:
//! - `N-L08`: `RESET [DATABASE] BRANCH [<name>] [KEEP SNAPSHOT]`, `hdb_branch_status`,
//!   and `fork_ephemeral_batch`
//! - `N-L09`: `hdb_branch_schema_diff(source, target)`
//! - `N-L10`: `hdb_branch_patch(source, target [, table])` (forward & inverse SQL replay)
//! - `N-L12`: `hdb_branch_conflicts(source, target)`
//! - Wave-0 MCP `--auto-branch` config override wiring

use heliosdb_nano::{Config, EmbeddedDatabase, Value};

fn open_tt_db() -> EmbeddedDatabase {
    let mut cfg = Config::default();
    cfg.storage.memory_only = true;
    cfg.storage.path = None;
    cfg.storage.time_travel_enabled = true;
    EmbeddedDatabase::with_config(cfg).unwrap()
}

fn scalar_i64(db: &EmbeddedDatabase, sql: &str) -> i64 {
    let rows = db.query(sql, &[]).unwrap();
    match rows[0].values[0] {
        Value::Int8(n) => n,
        Value::Int4(n) => i64::from(n),
        ref other => panic!("expected int from `{sql}`, got {other:?}"),
    }
}

#[test]
fn nl08_reset_branch_keep_snapshot_and_status() {
    let db = open_tt_db();
    db.execute("CREATE TABLE accounts (id INT PRIMARY KEY, balance INT, name TEXT)")
        .unwrap();
    db.execute("INSERT INTO accounts VALUES (1, 100, 'alice'), (2, 200, 'bob')")
        .unwrap();
    db.execute("CREATE EPHEMERAL BRANCH rl_env AS OF NOW").unwrap();
    db.execute("USE BRANCH rl_env").unwrap();

    // Mutate data and DDL on the branch
    db.execute("INSERT INTO accounts VALUES (3, 300, 'carol')").unwrap();
    db.execute("UPDATE accounts SET balance = 999 WHERE id = 1").unwrap();
    db.execute("DELETE FROM accounts WHERE id = 2").unwrap();
    db.execute("CREATE TABLE scratch (id INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO scratch VALUES (1)").unwrap();
    assert_eq!(scalar_i64(&db, "SELECT count(*) FROM accounts"), 2);
    assert_eq!(scalar_i64(&db, "SELECT count(*) FROM scratch"), 1);

    // Concurrently change main after the branch forked
    db.execute("USE BRANCH main").unwrap();
    db.execute("INSERT INTO accounts VALUES (4, 400, 'dave')").unwrap();

    // RESET BRANCH ... KEEP SNAPSHOT wipes overlay deltas while keeping original snapshot pinned
    let before_scn = db.storage.get_branch("rl_env").unwrap().created_from_snapshot;
    db.execute("RESET BRANCH rl_env KEEP SNAPSHOT").unwrap();
    let after_meta = db.storage.get_branch("rl_env").unwrap();
    assert_eq!(after_meta.created_from_snapshot, before_scn);

    db.execute("USE BRANCH rl_env").unwrap();
    assert_eq!(
        scalar_i64(&db, "SELECT count(*) FROM accounts"),
        2,
        "must see pre-fork 2 rows, not 3 or main's 4"
    );
    assert_eq!(scalar_i64(&db, "SELECT balance FROM accounts WHERE id = 1"), 100);
    assert_eq!(scalar_i64(&db, "SELECT balance FROM accounts WHERE id = 2"), 200);
    assert!(
        db.query("SELECT * FROM scratch", &[]).is_err(),
        "branch DDL table must be wiped on RESET"
    );

    // hdb_branch_status reports live_delta_bytes = 0 after reset
    let status = db
        .query(
            "SELECT name, storage_mode, base_scn, live_delta_bytes FROM hdb_branch_status('rl_env')",
            &[],
        )
        .unwrap();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].values[0], Value::String("rl_env".to_string()));
    assert_eq!(status[0].values[1], Value::String("ephemeral".to_string()));
    assert_eq!(status[0].values[3], Value::Int8(0));

    // Implicit RESET BRANCH (uses active session branch) + cannot RESET main
    db.execute("INSERT INTO accounts VALUES (5, 500, 'eve')").unwrap();
    db.execute("RESET BRANCH KEEP SNAPSHOT").unwrap();
    assert_eq!(scalar_i64(&db, "SELECT count(*) FROM accounts"), 2);
    db.execute("USE BRANCH main").unwrap();
    assert!(db.execute("RESET BRANCH main").is_err(), "cannot RESET main");
    assert!(db.execute("RESET BRANCH").is_err(), "cannot RESET when bound to main");

    // RESET without KEEP SNAPSHOT refreshes to main's current rows
    db.execute("RESET BRANCH rl_env").unwrap();
    db.execute("USE BRANCH rl_env").unwrap();
    assert_eq!(
        scalar_i64(&db, "SELECT count(*) FROM accounts"),
        3,
        "refreshed reset should see dave"
    );
}

#[test]
fn nl08_fork_ephemeral_batch_creates_isolated_pool() {
    let db = open_tt_db();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    let batch = db
        .storage
        .fork_ephemeral_batch("main", "pool", 16, Some(60_000), None, Some(1024 * 1024))
        .unwrap();
    assert_eq!(batch.len(), 16);
    assert_eq!(batch[0].name, "pool_0");
    assert_eq!(batch[15].name, "pool_15");
    assert_eq!(batch[0].max_delta_bytes(), Some(1024 * 1024));

    db.execute("USE BRANCH pool_0").unwrap();
    db.execute("UPDATE t SET v = 999 WHERE id = 1").unwrap();
    db.execute("USE BRANCH pool_1").unwrap();
    assert_eq!(scalar_i64(&db, "SELECT v FROM t WHERE id = 1"), 10);
    db.execute("USE BRANCH main").unwrap();
    assert_eq!(scalar_i64(&db, "SELECT v FROM t WHERE id = 1"), 10);
}

#[test]
fn nl09_nl10_nl12_schema_diff_patch_and_conflicts() {
    let db = open_tt_db();
    db.execute("CREATE TABLE orders (id INT PRIMARY KEY, status TEXT, amount INT)")
        .unwrap();
    db.execute("INSERT INTO orders VALUES (1, 'open', 100), (2, 'open', 200)")
        .unwrap();
    db.execute("CREATE TABLE old_tmp (id INT PRIMARY KEY)").unwrap();
    db.execute("CREATE BRANCH b1 AS OF NOW").unwrap();

    // Branch changes: DDL + DML
    db.execute("USE BRANCH b1").unwrap();
    db.execute("CREATE TABLE audit_new (id INT PRIMARY KEY, note TEXT)")
        .unwrap();
    db.execute("DROP TABLE old_tmp").unwrap();
    db.execute("ALTER TABLE orders ADD COLUMN tag TEXT").unwrap();
    db.execute("INSERT INTO orders (id, status, amount, tag) VALUES (3, 'new', 300, 't3')")
        .unwrap();
    db.execute("UPDATE orders SET status = 'paid' WHERE id = 1").unwrap();
    db.execute("DELETE FROM orders WHERE id = 2").unwrap();

    // Concurrent conflicting write on main
    db.execute("USE BRANCH main").unwrap();
    db.execute("UPDATE orders SET status = 'cancelled' WHERE id = 1")
        .unwrap();

    // N-L09 schema diff
    let schema_rows = db
        .query(
            "SELECT object_type, object_name, change_kind, ddl_sql FROM hdb_branch_schema_diff('b1', 'main')",
            &[],
        )
        .unwrap();
    let as_str = |v: &Value| match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    let summary: Vec<(String, String, String)> = schema_rows
        .iter()
        .map(|r| (as_str(&r.values[0]), as_str(&r.values[1]), as_str(&r.values[2])))
        .collect();
    assert!(
        summary.contains(&("TABLE".into(), "audit_new".into(), "ADD".into())),
        "{summary:?}"
    );
    assert!(
        summary.contains(&("TABLE".into(), "old_tmp".into(), "DROP".into())),
        "{summary:?}"
    );
    assert!(
        summary.contains(&("COLUMN".into(), "orders.tag".into(), "ADD".into())),
        "{summary:?}"
    );

    // N-L12 structured conflict rows
    let conflict_rows = db
        .query(
            "SELECT table_name, primary_key_json, conflict_columns FROM hdb_branch_conflicts('b1', 'main')",
            &[],
        )
        .unwrap();
    assert_eq!(conflict_rows.len(), 1, "{conflict_rows:?}");
    assert_eq!(conflict_rows[0].values[0], Value::String("orders".into()));
    let cols = conflict_rows[0].values[2].to_string();
    assert!(cols.contains("status"), "expected status in conflict_columns: {cols}");

    // N-L10 deterministic patch forward & inverse SQL round-trip on a clean branch
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, label TEXT, qty INT)")
        .unwrap();
    db.execute("INSERT INTO items VALUES (1, 'a', 10), (2, 'b', 20)")
        .unwrap();
    db.execute("CREATE BRANCH b2 AS OF NOW").unwrap();
    db.execute("USE BRANCH b2").unwrap();
    db.execute("INSERT INTO items VALUES (3, 'c', 30)").unwrap();
    db.execute("UPDATE items SET label = 'a2', qty = 15 WHERE id = 1")
        .unwrap();
    db.execute("DELETE FROM items WHERE id = 2").unwrap();
    db.execute("USE BRANCH main").unwrap();

    let patch = db.storage.generate_branch_patch("b2", "main", Some("items")).unwrap();
    assert_eq!(patch.len(), 3, "{patch:?}");
    let patch_rows = db
        .query(
            "SELECT op, forward_sql, inverse_sql FROM hdb_branch_patch('b2', 'main', 'items')",
            &[],
        )
        .unwrap();
    assert_eq!(patch_rows.len(), 3);

    // Replay forward SQL on main -> matches b2
    for entry in &patch {
        db.execute(&entry.forward_sql).unwrap();
    }
    assert_eq!(scalar_i64(&db, "SELECT count(*) FROM items"), 2);
    assert_eq!(scalar_i64(&db, "SELECT qty FROM items WHERE id = 1"), 15);
    assert_eq!(scalar_i64(&db, "SELECT qty FROM items WHERE id = 3"), 30);

    // Replay inverse SQL in reverse order -> restores original main
    for entry in patch.iter().rev() {
        db.execute(&entry.inverse_sql).unwrap();
    }
    assert_eq!(scalar_i64(&db, "SELECT count(*) FROM items"), 2);
    assert_eq!(scalar_i64(&db, "SELECT qty FROM items WHERE id = 1"), 10);
    assert_eq!(scalar_i64(&db, "SELECT qty FROM items WHERE id = 2"), 20);
}

#[test]
fn mcp_cli_auto_branch_override_wires_ttl() {
    let mut cfg = heliosdb_nano::config::McpConfig::default();
    heliosdb_nano::mcp::serve::apply_cli_branch_overrides(&mut cfg, true, Some(300), true);
    assert!(cfg.auto_session_branch);
    assert!(cfg.proposal_by_default);
    assert_eq!(cfg.session_branch_ttl_ms, Some(300_000));
}
