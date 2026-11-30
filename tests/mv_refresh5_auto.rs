#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::{config::Config, storage::AutoRefreshConfig, EmbeddedDatabase, Value};
use std::time::{Duration, Instant};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_refresh_updates_mv_and_populates_hdb_materialized_views_telemetry() {
    let mut cfg = Config::in_memory();
    cfg.materialized_views.auto_refresh_default = true;
    cfg.materialized_views.enable_scheduler = true;
    cfg.materialized_views.enable_incremental = true;
    cfg.materialized_views.refresh_check_interval_secs = 1;
    cfg.materialized_views.default_max_cpu_percent = 95;
    cfg.materialized_views.delta_retention_hours = 24;

    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    db.execute("CREATE TABLE sales_auto (id INT PRIMARY KEY, amount INT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO sales_auto VALUES (1, 10), (2, 20)").unwrap();
    db.execute(
        "CREATE MATERIALIZED VIEW mv_sales_auto WITH (auto_refresh = true) AS \
         SELECT id, amount FROM sales_auto",
    )
    .unwrap();

    // Start auto-refresh with 1s interval and 1s staleness threshold.
    let worker_cfg = AutoRefreshConfig::default()
        .with_enabled(true)
        .with_interval_seconds(1)
        .with_staleness_threshold(1)
        .with_max_cpu_percent(95.0);
    db.start_auto_refresh(Some(worker_cfg)).await.unwrap();

    // Mutate base table via fast-path INSERT and wait for auto-refresh to pick it up.
    db.execute("INSERT INTO sales_auto VALUES (3, 30)").unwrap();

    let deadline = Instant::now() + Duration::from_secs(8);
    let mut refreshed = false;
    while Instant::now() < deadline {
        let rows = db.query_params("SELECT count(*) FROM mv_sales_auto", &[]).unwrap();
        if rows[0].values[0] == Value::Int8(3) {
            refreshed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    db.stop_auto_refresh().await.unwrap();
    assert!(refreshed, "auto_refresh did not refresh mv_sales_auto within timeout");

    // Verify extended telemetry columns in hdb_materialized_views!
    let (rows, cols) = db
        .query_with_columns(
            "SELECT view_name, last_refreshed_at, last_refresh_duration_ms, staleness_seconds, \
                    next_refresh_at, last_error, last_refresh_mode \
             FROM hdb_materialized_views WHERE view_name = 'mv_sales_auto'",
        )
        .unwrap();
    assert_eq!(cols.len(), 7);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values[0], Value::String("mv_sales_auto".into()));
    assert_ne!(rows[0].values[1], Value::Null, "last_refreshed_at must be set");
    assert_ne!(
        rows[0].values[2],
        Value::Null,
        "last_refresh_duration_ms must be recorded"
    );
    assert_eq!(rows[0].values[5], Value::Null, "last_error should be NULL on success");
    assert_ne!(rows[0].values[6], Value::Null, "last_refresh_mode must be recorded");
}
