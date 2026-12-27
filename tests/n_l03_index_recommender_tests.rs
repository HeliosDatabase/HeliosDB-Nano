#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Value};

fn seed_orders_db() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().expect("in-memory db");
    db.execute(
        "CREATE TABLE orders (
            id INT PRIMARY KEY,
            customer_id INT,
            status TEXT,
            total DOUBLE PRECISION,
            created_at BIGINT
        )",
    )
    .expect("create orders");
    for i in 1..=200 {
        db.execute(&format!(
            "INSERT INTO orders VALUES ({i}, {}, '{}', {}.5, {})",
            i % 25,
            if i % 3 == 0 { "paid" } else { "pending" },
            (i * 7) % 500,
            1_700_000_000 + i
        ))
        .expect("insert order");
    }
    db.execute("ANALYZE orders").expect("analyze orders");
    db
}

#[test]
fn workload_collector_powers_srf_and_filters_existing_and_pk_indexes() {
    let db = seed_orders_db();
    let collector = db.storage.index_workload();
    assert!(!collector.is_enabled(), "collector disabled by default (0ns overhead)");
    collector.set_sample_every(1);
    collector.set_enabled(true);

    // Run repeated queries hitting PK (id), non-indexed (customer_id), and range (created_at).
    for _ in 0..4 {
        let _ = db
            .query("SELECT id FROM orders WHERE id = 10", &[])
            .expect("pk query");
        let _ = db
            .query("SELECT id FROM orders WHERE customer_id = 7", &[])
            .expect("customer_id eq query");
        let _ = db
            .query("SELECT id FROM orders WHERE created_at >= 1700000100", &[])
            .expect("created_at range query");
    }

    // Both heliosdb_recommend_indexes() and recommend_indexes() work as table functions.
    let srf_rows = db
        .query(
            "SELECT table_name, columns, index_type, roi_score, create_statement FROM heliosdb_recommend_indexes() ORDER BY roi_score DESC",
            &[],
        )
        .expect("heliosdb_recommend_indexes SRF");
    assert!(!srf_rows.is_empty(), "expected workload recommendations");

    let rec_cols: Vec<String> = srf_rows
        .iter()
        .filter_map(|t| match (&t.values[0], &t.values[1]) {
            (Value::String(tbl), Value::String(cols)) if tbl == "orders" => Some(cols.clone()),
            _ => None,
        })
        .collect();
    assert!(
        rec_cols.iter().any(|c| c == "customer_id"),
        "expected customer_id recommendation, got {rec_cols:?}"
    );
    assert!(
        !rec_cols.iter().any(|c| c == "id"),
        "PK column `id` must be filtered out, got {rec_cols:?}"
    );

    // Generated CREATE INDEX DDL must be Nano-valid (execute cleanly).
    let ddl = match &srf_rows[0].values[4] {
        Value::String(s) => s.clone(),
        other => panic!("expected create_statement text, got {other:?}"),
    };
    assert!(
        !ddl.to_ascii_uppercase().contains("USING BRIN"),
        "Nano DDL must not emit USING BRIN: {ddl}"
    );
    db.execute(&ddl).expect("generated CREATE INDEX must execute in Nano");

    // Once customer_id is indexed, re-running recommend_indexes('orders') drops customer_id.
    let after_rows = db
        .query("SELECT columns FROM recommend_indexes('orders')", &[])
        .expect("recommend_indexes('orders')");
    let after_cols: Vec<String> = after_rows
        .iter()
        .map(|t| t.values[0].to_string())
        .collect();
    assert!(
        !after_cols.iter().any(|c| c == "customer_id"),
        "existing index on customer_id must be suppressed, got {after_cols:?}"
    );
}

#[test]
fn scalar_json_compat_and_gate_privilege_enforcement() {
    let db = seed_orders_db();

    // Scalar JSON compatibility entrypoint for single SQL string.
    let rows = db
        .query(
            "SELECT heliosdb_recommend_indexes('SELECT id FROM orders WHERE status = ''paid''')",
            &[],
        )
        .expect("scalar heliosdb_recommend_indexes(sql)");
    assert_eq!(rows.len(), 1);
    let json_val: serde_json::Value = match &rows[0].values[0] {
        Value::Json(s) | Value::String(s) => serde_json::from_str(s).expect("valid json"),
        other => panic!("expected json value, got {other:?}"),
    };
    let recs = json_val.as_array().expect("recommendations array");
    assert!(
        recs.iter()
            .any(|r| r["table"] == "orders" && r["columns"] == serde_json::json!(["status"])),
        "expected status recommendation in scalar JSON, got {json_val}"
    );

    // Gate privilege enforcement on non-privileged roles.
    db.storage.index_workload().set_enabled(true);
    db.storage.index_workload().set_sample_every(1);
    let _ = db
        .query("SELECT id FROM orders WHERE customer_id = 3", &[])
        .expect("seed workload");

    db.execute("CREATE ROLE app_alice LOGIN").expect("create role alice");
    db.execute("CREATE ROLE app_bob LOGIN").expect("create role bob");
    db.execute("GRANT SELECT ON orders TO app_alice")
        .expect("grant select to alice");

    let bob_sid = db
        .create_session("app_bob", IsolationLevel::ReadCommitted)
        .expect("bob session");
    let bob_err = db
        .query_params_for_session(bob_sid, "SELECT * FROM recommend_indexes('orders')", &[])
        .unwrap_err();
    assert!(
        bob_err.to_string().to_ascii_lowercase().contains("permission denied"),
        "expected permission denied for bob, got: {bob_err}"
    );

    // Unfiltered SRF silently skips unauthorized tables for bob.
    let bob_all = db
        .query_params_for_session(bob_sid, "SELECT table_name FROM heliosdb_recommend_indexes()", &[])
        .expect("unfiltered SRF filters unauthorized tables");
    assert!(
        !bob_all
            .iter()
            .any(|r| matches!(&r.values[0], Value::String(t) if t == "orders")),
        "unauthorized table `orders` must not leak to bob"
    );

    let alice_sid = db
        .create_session("app_alice", IsolationLevel::ReadCommitted)
        .expect("alice session");
    let alice_rows = db
        .query_params_for_session(alice_sid, "SELECT columns FROM recommend_indexes('orders')", &[])
        .expect("alice has SELECT on orders");
    assert!(
        !alice_rows.is_empty(),
        "alice with SELECT grant should see orders recommendations"
    );

    // Explicit SQL string on catalog table must enforce Gate SELECT privileges.
    let bob_sql_err = db
        .query_params_for_session(
            bob_sid,
            "SELECT heliosdb_recommend_indexes('SELECT id FROM orders WHERE status = ''paid''')",
            &[],
        )
        .unwrap_err();
    assert!(
        bob_sql_err.to_string().to_ascii_lowercase().contains("permission denied"),
        "expected permission denied for bob on explicit SQL, got: {bob_sql_err}"
    );
    let bob_srf_sql_err = db
        .query_params_for_session(
            bob_sid,
            "SELECT * FROM heliosdb_recommend_indexes('SELECT id FROM orders WHERE status = ''paid''')",
            &[],
        )
        .unwrap_err();
    assert!(
        bob_srf_sql_err
            .to_string()
            .to_ascii_lowercase()
            .contains("permission denied"),
        "expected permission denied for bob on explicit SQL SRF, got: {bob_srf_sql_err}"
    );

    let alice_sql_ok = db
        .query_params_for_session(
            alice_sid,
            "SELECT heliosdb_recommend_indexes('SELECT id FROM orders WHERE status = ''paid''')",
            &[],
        )
        .expect("alice has SELECT on orders for explicit SQL");
    assert_eq!(alice_sql_ok.len(), 1);

    // Catalog-less synthetic table fallback continues working for non-existent tables.
    let bob_synthetic = db
        .query_params_for_session(
            bob_sid,
            "SELECT heliosdb_recommend_indexes('SELECT id FROM virtual_uncreated_tbl WHERE col_x = 1')",
            &[],
        )
        .expect("catalog-less synthetic table fallback remains available");
    assert_eq!(bob_synthetic.len(), 1);
}

#[test]
fn non_tty_repl_recommend_command_executes_cleanly() {
    use heliosdb_nano::repl::{MetaCommand, MetaCommandResult};

    let db = seed_orders_db();
    db.storage.index_workload().set_sample_every(1);
    db.storage.index_workload().set_enabled(true);
    let _ = db
        .query("SELECT id FROM orders WHERE customer_id = 7", &[])
        .expect("seed workload");

    let cmd_all = MetaCommand::parse("\\recommend").expect("parse \\recommend");
    assert_eq!(cmd_all, MetaCommand::RecommendIndexes(None));
    assert!(matches!(
        cmd_all.execute(&db, false, None).expect("execute \\recommend"),
        MetaCommandResult::Continue
    ));

    let cmd_tbl = MetaCommand::parse("\\recommend orders").expect("parse \\recommend orders");
    assert_eq!(cmd_tbl, MetaCommand::RecommendIndexes(Some("orders".to_string())));
    assert!(matches!(
        cmd_tbl
            .execute(&db, false, None)
            .expect("execute \\recommend orders"),
        MetaCommandResult::Continue
    ));
}
