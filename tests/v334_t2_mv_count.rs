//! Regression coverage for checklist item T2.
//!
//! `COUNT(*)` over a materialized view must count rows from the MV backing
//! table, just like row reads and `SUM(1)` do.

use heliosdb_nano::{EmbeddedDatabase, Result, Tuple, Value};
use std::time::Instant;

fn scalar_i64(rows: &[Tuple]) -> i64 {
    assert_eq!(rows.len(), 1, "expected a single aggregate row");
    match rows[0].values.first() {
        Some(Value::Int2(value)) => i64::from(*value),
        Some(Value::Int4(value)) => i64::from(*value),
        Some(Value::Int8(value)) => *value,
        Some(Value::Float4(value)) => *value as i64,
        Some(Value::Float8(value)) => *value as i64,
        other => panic!("expected numeric scalar value, got {other:?}"),
    }
}

fn seed_orders_mv(db: &EmbeddedDatabase) -> Result<()> {
    db.execute("CREATE TABLE t2_orders (id INT PRIMARY KEY, status TEXT, amount INT)")?;
    db.execute(
        "INSERT INTO t2_orders VALUES \
         (1, 'paid', 100), \
         (2, 'paid', 200), \
         (3, 'draft', 50), \
         (4, 'paid', 300)",
    )?;
    db.execute(
        "CREATE MATERIALIZED VIEW t2_paid_orders AS \
         SELECT id, amount FROM t2_orders WHERE status = 'paid'",
    )?;
    Ok(())
}

#[test]
fn t2_count_star_over_materialized_view_matches_sum_one_and_rows() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    seed_orders_mv(&db)?;

    let rows = db.query("SELECT id, amount FROM t2_paid_orders ORDER BY id", &[])?;
    let sum_one = db.query("SELECT SUM(1) FROM t2_paid_orders", &[])?;
    let count_star = db.query("SELECT COUNT(*) FROM t2_paid_orders", &[])?;
    let count_id = db.query("SELECT COUNT(id) FROM t2_paid_orders", &[])?;
    let filtered_sum = db.query("SELECT SUM(1) FROM t2_paid_orders WHERE amount >= 200", &[])?;
    let filtered_count = db.query("SELECT COUNT(*) FROM t2_paid_orders WHERE amount >= 200", &[])?;
    let filtered_pk_range_count = db.query("SELECT COUNT(*) FROM t2_paid_orders WHERE id >= 2", &[])?;
    let filtered_pk_point_count = db.query("SELECT COUNT(*) FROM t2_paid_orders WHERE id = 2", &[])?;

    assert_eq!(rows.len(), 3, "direct MV row read should see three paid orders");
    assert_eq!(scalar_i64(&sum_one), 3, "SUM(1) should scan the same three MV rows");
    assert_eq!(
        scalar_i64(&count_star),
        3,
        "COUNT(*) over an MV must count the backing __mv_ table rows"
    );
    assert_eq!(
        scalar_i64(&count_id),
        3,
        "COUNT(pk) over an MV should use the same backing table count"
    );
    assert_eq!(scalar_i64(&filtered_sum), 2);
    assert_eq!(
        scalar_i64(&filtered_count),
        2,
        "filtered COUNT(*) over an MV should stay on the scan path"
    );
    assert_eq!(
        scalar_i64(&filtered_pk_range_count),
        2,
        "filtered COUNT(*) over an MV key range should count backing rows"
    );
    assert_eq!(
        scalar_i64(&filtered_pk_point_count),
        1,
        "filtered COUNT(*) over an MV key point should count backing rows"
    );
    Ok(())
}

#[test]
fn t2_count_star_over_materialized_view_after_refresh() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    seed_orders_mv(&db)?;

    db.execute("INSERT INTO t2_orders VALUES (5, 'paid', 400), (6, 'draft', 60)")?;
    db.execute("REFRESH MATERIALIZED VIEW t2_paid_orders")?;

    let rows = db.query("SELECT id FROM t2_paid_orders ORDER BY id", &[])?;
    let sum_one = db.query("SELECT SUM(1) FROM t2_paid_orders", &[])?;
    let count_star = db.query("SELECT COUNT(*) FROM t2_paid_orders", &[])?;

    assert_eq!(rows.len(), 4, "refreshed MV should include the new paid order");
    assert_eq!(scalar_i64(&sum_one), 4);
    assert_eq!(scalar_i64(&count_star), 4);
    Ok(())
}

#[test]
fn t2_count_star_materialized_view_stress() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE t2_events (id INT PRIMARY KEY, kind TEXT)")?;
    for id in 0..100 {
        let kind = if id % 2 == 0 { "keep" } else { "skip" };
        db.execute_params(
            "INSERT INTO t2_events VALUES ($1, $2)",
            &[Value::Int4(id), Value::String(kind.to_string())],
        )?;
    }
    db.execute(
        "CREATE MATERIALIZED VIEW t2_kept_events AS \
         SELECT id FROM t2_events WHERE kind = 'keep'",
    )?;

    let started = Instant::now();
    let count_star = db.query("SELECT COUNT(*) FROM t2_kept_events", &[])?;
    let elapsed = started.elapsed();
    let sum_one = db.query("SELECT SUM(1) FROM t2_kept_events", &[])?;

    assert_eq!(scalar_i64(&sum_one), 50);
    assert_eq!(scalar_i64(&count_star), 50);
    eprintln!("T2 stress: COUNT(*) over 50-row materialized view completed in {elapsed:?}");

    Ok(())
}

fn col_ints(rows: &[Tuple]) -> Result<Vec<i64>> {
    rows.iter()
        .map(|row| match row.values.first() {
            Some(Value::Int4(v)) => Ok(i64::from(*v)),
            Some(Value::Int8(v)) => Ok(*v),
            other => Err(heliosdb_nano::Error::query_execution(format!(
                "expected integer, got {other:?}"
            ))),
        })
        .collect()
}

#[test]
fn mv_limit_offset_alias_projection_autocommit_txn_and_as_of() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE mv_base (id INT PRIMARY KEY, v INT)")?;
    db.execute("INSERT INTO mv_base VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60)")?;
    db.execute("CREATE MATERIALIZED VIEW mv_src AS SELECT id, v FROM mv_base")?;

    // Autocommit (`rows_of_now` fast path must stamp `actual_schema` for `m.id` / `m.*`).
    let mut alias_ids = col_ints(&db.query("SELECT m.id FROM mv_src AS m LIMIT 3 OFFSET 2", &[])?)?;
    alias_ids.sort_unstable();
    let star_rows = db.query("SELECT m.* FROM mv_src AS m LIMIT 3 OFFSET 2", &[])?;
    assert_eq!(alias_ids.len(), 3);
    assert_eq!(star_rows.len(), 3);

    // Anchor before refresh so `AS OF TIMESTAMP` exercises `first_rows_of_view`.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let anchor = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
    std::thread::sleep(std::time::Duration::from_millis(1100));

    db.execute("INSERT INTO mv_base VALUES (7, 70), (8, 80)")?;
    db.execute("REFRESH MATERIALIZED VIEW mv_src")?;

    // READ COMMITTED transaction (`first_rows_of_view` txn branch).
    db.execute("BEGIN ISOLATION LEVEL READ COMMITTED")?;
    let txn_ids = col_ints(&db.query("SELECT m.id FROM mv_src AS m LIMIT 3 OFFSET 2", &[])?)?;
    let txn_star = db.query("SELECT m.* FROM mv_src AS m LIMIT 3 OFFSET 2", &[])?;
    assert_eq!(txn_ids.len(), 3);
    assert_eq!(txn_star.len(), 3);
    db.execute("COMMIT")?;

    // Historical `AS OF TIMESTAMP` must see the pre-refresh 6 rows (max id <= 6).
    let as_of_ids = col_ints(&db.query(
        &format!("SELECT m.id FROM mv_src AS m AS OF TIMESTAMP '{anchor}' LIMIT 3 OFFSET 2"),
        &[],
    )?)?;
    let as_of_star = db.query(
        &format!("SELECT m.* FROM mv_src AS m AS OF TIMESTAMP '{anchor}' LIMIT 3 OFFSET 2"),
        &[],
    )?;
    assert_eq!(as_of_ids.len(), 3);
    assert_eq!(as_of_star.len(), 3);
    assert!(
        as_of_ids.iter().all(|id| *id <= 6),
        "historical AS OF saw post-refresh row: {as_of_ids:?}"
    );

    // `AS OF NOW` sees the refreshed MV.
    let now_ids = col_ints(&db.query("SELECT m.id FROM mv_src AS m AS OF NOW LIMIT 8 OFFSET 0", &[])?)?;
    assert_eq!(now_ids.len(), 8);

    Ok(())
}

#[test]
fn mv_pk_cardinality_and_pk_range_count_fast_paths() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    seed_orders_mv(&db)?;

    // `COUNT(id)` with predicate -> `try_count_pk_cardinality` using `&count_table_name`.
    let count_id_pred = db.query("SELECT COUNT(id) FROM t2_paid_orders WHERE id >= 2", &[])?;
    assert_eq!(scalar_i64(&count_id_pred), 2);

    // `COUNT(DISTINCT id)` with predicate -> `try_count_pk_cardinality`.
    let count_distinct_pred = db.query("SELECT COUNT(DISTINCT id) FROM t2_paid_orders WHERE id >= 2", &[])?;
    assert_eq!(scalar_i64(&count_distinct_pred), 2);

    // `COUNT(*)` with `BETWEEN` on PK -> `try_count_star_pk_cardinality` / `try_count_star_pk_range`.
    let count_between = db.query("SELECT COUNT(*) FROM t2_paid_orders WHERE id BETWEEN 2 AND 4", &[])?;
    assert_eq!(scalar_i64(&count_between), 2);

    // Ensure uncommitted write on base table does not pollute MV PK counts, and
    // uncommitted write on MV after refresh is respected cleanly.
    db.execute("BEGIN")?;
    db.execute("INSERT INTO t2_orders VALUES (10, 'paid', 900)")?;
    assert_eq!(
        scalar_i64(&db.query("SELECT COUNT(id) FROM t2_paid_orders WHERE id >= 2", &[])?),
        2
    );
    assert_eq!(
        scalar_i64(&db.query("SELECT COUNT(*) FROM t2_paid_orders WHERE id BETWEEN 2 AND 10", &[])?),
        2
    );
    db.execute("ROLLBACK")?;

    Ok(())
}
