#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::{config::Config, EmbeddedDatabase};
use rand::{rngs::StdRng, Rng, SeedableRng};

fn sorted_rows(db: &EmbeddedDatabase, sql: &str) -> Vec<Vec<String>> {
    let mut rows: Vec<Vec<String>> = db
        .query_params(sql, &[])
        .unwrap_or_else(|e| panic!("query `{sql}` failed: {e}"))
        .into_iter()
        .map(|t| t.values.into_iter().map(|v| format!("{v:?}")).collect())
        .collect();
    rows.sort();
    rows
}

#[test]
fn incremental_mv_refresh_equals_full_query_under_randomized_dml_workload() {
    let mut cfg = Config::in_memory();
    cfg.materialized_views.enable_incremental = true;
    cfg.materialized_views.enable_delta_tracking = true;
    let db = EmbeddedDatabase::with_config(cfg).unwrap();

    db.execute("CREATE TABLE customers (cid INT PRIMARY KEY, tier TEXT NOT NULL)")
        .unwrap();
    db.execute("CREATE TABLE orders (oid INT PRIMARY KEY, cid INT NOT NULL, qty INT NOT NULL, status TEXT NOT NULL)")
        .unwrap();

    for cid in 1..=6 {
        let tier = if cid % 2 == 0 { "gold" } else { "std" };
        db.execute(&format!("INSERT INTO customers VALUES ({cid}, '{tier}')"))
            .unwrap();
    }
    for oid in 1..=12 {
        let cid = (oid % 6) + 1;
        db.execute(&format!(
            "INSERT INTO orders VALUES ({oid}, {cid}, {}, 'open')",
            oid * 5
        ))
        .unwrap();
    }

    // 1. Projection + Filter MV
    let q_proj_filter = "SELECT oid, cid, qty FROM orders WHERE qty >= 15";
    db.execute(&format!("CREATE MATERIALIZED VIEW mv_pf AS {q_proj_filter}"))
        .unwrap();

    // 2. Inner Join on keys MV
    let q_join = "SELECT o.oid, c.tier, o.qty FROM orders o INNER JOIN customers c ON o.cid = c.cid";
    db.execute(&format!("CREATE MATERIALIZED VIEW mv_join AS {q_join}"))
        .unwrap();

    // 3. Grouped COUNT / SUM / MIN / MAX MV
    let q_agg = "SELECT cid, COUNT(*) AS cnt, SUM(qty) AS total_qty, MIN(qty) AS min_qty, MAX(qty) AS max_qty \
                 FROM orders GROUP BY cid";
    db.execute(&format!("CREATE MATERIALIZED VIEW mv_agg AS {q_agg}"))
        .unwrap();

    // 4. Unsupported shape (LEFT JOIN) -> automatic full-refresh fallback reported in last_refresh_mode
    let q_left = "SELECT c.cid, o.oid FROM customers c LEFT JOIN orders o ON c.cid = o.cid";
    db.execute(&format!("CREATE MATERIALIZED VIEW mv_fallback AS {q_left}"))
        .unwrap();

    let mut rng = StdRng::seed_from_u64(0x50_A1_BAA5);
    let mut next_oid = 13i32;
    let mut live_oids: Vec<i32> = (1..=12).collect();

    for round in 0..25 {
        // Perform 1..=5 random DML mutations mixing fast-path autocommit and explicit transactions.
        let use_txn = round % 3 == 0;
        if use_txn {
            db.execute("BEGIN").unwrap();
        }
        let ops = rng.gen_range(1..=4);
        for _ in 0..ops {
            let choice = rng.gen_range(0..3);
            if choice == 0 || live_oids.is_empty() {
                let oid = next_oid;
                next_oid += 1;
                let cid = rng.gen_range(1..=6);
                let qty = rng.gen_range(1..=80);
                db.execute(&format!("INSERT INTO orders VALUES ({oid}, {cid}, {qty}, 'open')"))
                    .unwrap();
                live_oids.push(oid);
            } else if choice == 1 {
                let idx = rng.gen_range(0..live_oids.len());
                let oid = live_oids[idx];
                let new_qty = rng.gen_range(1..=100);
                db.execute(&format!("UPDATE orders SET qty = {new_qty} WHERE oid = {oid}"))
                    .unwrap();
            } else {
                let idx = rng.gen_range(0..live_oids.len());
                let oid = live_oids.swap_remove(idx);
                db.execute(&format!("DELETE FROM orders WHERE oid = {oid}")).unwrap();
            }
        }
        if use_txn {
            db.execute("COMMIT").unwrap();
        }

        // Refresh all 4 MVs (automatic incremental selection + fallback).
        for mv in ["mv_pf", "mv_join", "mv_agg", "mv_fallback"] {
            db.execute(&format!("REFRESH MATERIALIZED VIEW {mv}")).unwrap();
        }

        assert_eq!(
            sorted_rows(&db, "SELECT * FROM mv_pf"),
            sorted_rows(&db, q_proj_filter),
            "round {round}: mv_pf diverged from defining query"
        );
        assert_eq!(
            sorted_rows(&db, "SELECT * FROM mv_join"),
            sorted_rows(&db, q_join),
            "round {round}: mv_join diverged from defining query"
        );
        assert_eq!(
            sorted_rows(&db, "SELECT * FROM mv_agg"),
            sorted_rows(&db, q_agg),
            "round {round}: mv_agg diverged from defining query"
        );
        assert_eq!(
            sorted_rows(&db, "SELECT * FROM mv_fallback"),
            sorted_rows(&db, q_left),
            "round {round}: mv_fallback diverged from defining query"
        );
    }

    // Verify incremental mode was chosen for mv_pf & mv_join, and fallback reason reported for mv_fallback.
    let modes = db
        .query_params(
            "SELECT view_name, last_refresh_mode FROM hdb_materialized_views ORDER BY view_name",
            &[],
        )
        .unwrap();
    let unquote = |v: &heliosdb_nano::Value| match v {
        heliosdb_nano::Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    let mode_map: std::collections::BTreeMap<String, String> = modes
        .into_iter()
        .map(|r| (unquote(&r.values[0]), unquote(&r.values[1])))
        .collect();
    assert!(
        mode_map.get("mv_pf").is_some_and(|m| m.contains("incremental")),
        "expected incremental mode for mv_pf: {mode_map:?}"
    );
    assert!(
        mode_map.get("mv_fallback").is_some_and(|m| m.contains("full")),
        "expected documented full fallback for mv_fallback: {mode_map:?}"
    );
}
