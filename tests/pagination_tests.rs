//! Pagination regression suite — covers the four Markon acceptance
//! criteria plus keyset and top-K optimisation paths.
//!
//! See `FEATURE_REQUEST_pagination.md` for context.

use heliosdb_nano::{EmbeddedDatabase, Result, Value};

/// Seed `count` rows of a two-column table used by most tests below.
fn seed(db: &EmbeddedDatabase, count: usize) -> Result<()> {
    db.execute("CREATE TABLE t (id SERIAL PRIMARY KEY, created_at INT, name TEXT)")?;
    for i in 0..count {
        db.execute(&format!(
            "INSERT INTO t (created_at, name) VALUES ({}, 'r{}')",
            1_000 + i,
            i
        ))?;
    }
    Ok(())
}

// ---------------------------------------------------------------------
// Acceptance criterion 1: basic LIMIT/OFFSET on an empty table returns 0
// rows without blowing up. The failure mode this guards against is the
// psycopg `_row_as_tuple_getter NotImplementedError` which was rooted in
// Describe sending NoData when LIMIT contained a $N placeholder.
// ---------------------------------------------------------------------
#[test]
fn empty_table_limit_offset_returns_no_rows() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE t (id SERIAL PRIMARY KEY, name TEXT)")?;
    let rows = db.query("SELECT * FROM t LIMIT 10 OFFSET 0", &[])?;
    assert!(rows.is_empty());
    // And a second page on the empty table
    let rows = db.query("SELECT * FROM t LIMIT 10 OFFSET 100", &[])?;
    assert!(rows.is_empty());
    Ok(())
}

// ---------------------------------------------------------------------
// Acceptance criterion 2: LIMIT/OFFSET round-trips with parameter binding.
// The planner used to reject Expr::Value(Placeholder(_)) from expr_to_usize
// which made psycopg's Parse-time schema derivation fail and crashed
// SQLAlchemy row decoders. This test exercises the planner directly.
// ---------------------------------------------------------------------
#[test]
fn planner_accepts_limit_offset_placeholders() -> Result<()> {
    // The planner must succeed on a query with $N in LIMIT/OFFSET even
    // without parameter values — parameters are substituted at execute
    // time by substitute_parameters().
    use heliosdb_nano::sql::planner::Planner;
    use heliosdb_nano::sql::Parser;

    let parser = Parser::new();
    let ast = parser.parse_one("SELECT * FROM t LIMIT $1 OFFSET $2")?;
    let planner = Planner::new();
    let plan = planner.statement_to_plan(ast);
    assert!(
        plan.is_ok(),
        "planner should accept placeholders in LIMIT/OFFSET: {:?}",
        plan.err()
    );
    Ok(())
}

// ---------------------------------------------------------------------
// Acceptance criterion 3: ORDER BY + LIMIT + OFFSET returns deterministic
// rows. Exercises the TopK fast path (Limit over Sort).
// ---------------------------------------------------------------------
#[test]
fn order_by_limit_offset_is_deterministic() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    seed(&db, 100)?;

    // Newest-first page 1 (offset 0): expect ids 100, 99, 98, 97, 96
    let rows = db.query("SELECT id FROM t ORDER BY id DESC LIMIT 5 OFFSET 0", &[])?;
    let ids: Vec<i64> = rows
        .iter()
        .map(|t| match t.values[0] {
            Value::Int8(n) => n,
            Value::Int4(n) => n as i64,
            _ => -1,
        })
        .collect();
    assert_eq!(ids, vec![100, 99, 98, 97, 96]);

    // Page 3 (offset 10, limit 5): expect ids 90..86 descending
    let rows = db.query("SELECT id FROM t ORDER BY id DESC LIMIT 5 OFFSET 10", &[])?;
    let ids: Vec<i64> = rows
        .iter()
        .map(|t| match t.values[0] {
            Value::Int8(n) => n,
            Value::Int4(n) => n as i64,
            _ => -1,
        })
        .collect();
    assert_eq!(ids, vec![90, 89, 88, 87, 86]);

    // Last-partial page: offset 95, limit 10 expects 5 rows (ids 5..1)
    let rows = db.query("SELECT id FROM t ORDER BY id DESC LIMIT 10 OFFSET 95", &[])?;
    assert_eq!(rows.len(), 5);
    Ok(())
}

#[test]
fn columnar_order_by_limit_is_deterministic() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE metrics (id INT PRIMARY KEY, age INT STORAGE COLUMNAR, balance INT STORAGE COLUMNAR)")?;
    for i in 0..20 {
        db.execute(&format!(
            "INSERT INTO metrics (id, age, balance) VALUES ({i}, {}, {})",
            20 + i,
            (i * 17) % 97
        ))?;
    }

    let rows = db.query("SELECT age, balance FROM metrics ORDER BY balance DESC LIMIT 4", &[])?;
    let values: Vec<(i64, i64)> = rows
        .iter()
        .map(|tuple| {
            let age = value_as_i64(&tuple.values[0]);
            let balance = value_as_i64(&tuple.values[1]);
            (age, balance)
        })
        .collect();

    assert_eq!(values, vec![(37, 95), (31, 90), (25, 85), (36, 78)]);
    Ok(())
}

#[test]
fn system_view_order_by_limit_uses_registry_rows() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    let rows = db.query("SELECT nspname FROM pg_namespace ORDER BY nspname LIMIT 1", &[])?;
    assert_eq!(rows.len(), 1);
    assert!(matches!(rows[0].values.first(), Some(Value::String(_))));
    Ok(())
}

fn value_as_i64(value: &Value) -> i64 {
    match value {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        other => panic!("unexpected integer value: {:?}", other),
    }
}

// ---------------------------------------------------------------------
// Acceptance criterion 4: LEFT OUTER JOIN + LIMIT + OFFSET composes.
// ---------------------------------------------------------------------
#[test]
fn left_join_limit_offset_composes() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE companies (id SERIAL PRIMARY KEY, name TEXT)")?;
    db.execute("CREATE TABLE leads (id SERIAL PRIMARY KEY, company_id INT, label TEXT)")?;
    db.execute("INSERT INTO companies (name) VALUES ('acme'), ('globex'), ('initech')")?;
    for i in 0..20 {
        db.execute(&format!(
            "INSERT INTO leads (company_id, label) VALUES ({}, 'l{}')",
            (i % 3) + 1,
            i
        ))?;
    }

    let rows = db.query(
        "SELECT leads.id, companies.name \
         FROM leads LEFT OUTER JOIN companies ON leads.company_id = companies.id \
         ORDER BY leads.id \
         LIMIT 5 OFFSET 0",
        &[],
    )?;
    assert_eq!(rows.len(), 5);

    let rows_page2 = db.query(
        "SELECT leads.id, companies.name \
         FROM leads LEFT OUTER JOIN companies ON leads.company_id = companies.id \
         ORDER BY leads.id \
         LIMIT 5 OFFSET 5",
        &[],
    )?;
    assert_eq!(rows_page2.len(), 5);
    Ok(())
}

// ---------------------------------------------------------------------
// Acceptance criterion 5: keyset pagination via row-constructor comparison.
// WHERE (created_at, id) < (1020, 25) ORDER BY created_at DESC, id DESC LIMIT 5
// ---------------------------------------------------------------------
#[test]
fn keyset_tuple_comparison_works() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    seed(&db, 30)?;

    let page1 = db.query(
        "SELECT id, created_at FROM t \
         WHERE (created_at, id) < (1020, 25) \
         ORDER BY created_at DESC, id DESC \
         LIMIT 5",
        &[],
    )?;
    assert_eq!(page1.len(), 5, "first page should be full");
    // Extract id column for the first row
    let first_id = match page1[0].values[0] {
        Value::Int8(n) => n,
        Value::Int4(n) => n as i64,
        _ => panic!("unexpected type"),
    };
    // seeded data: id=i+1, created_at=1000+i. Row with (created_at, id) just
    // below (1020, 25) in (created_at, id) tuple order is (1020, 21) — i=20.
    assert_eq!(first_id, 21);

    // Single-column keyset: WHERE id < 10 ORDER BY id DESC LIMIT 3
    let single = db.query("SELECT id FROM t WHERE id < 10 ORDER BY id DESC LIMIT 3", &[])?;
    let ids: Vec<i64> = single
        .iter()
        .map(|t| match t.values[0] {
            Value::Int8(n) => n,
            Value::Int4(n) => n as i64,
            _ => -1,
        })
        .collect();
    assert_eq!(ids, vec![9, 8, 7]);
    Ok(())
}

// ---------------------------------------------------------------------
// Acceptance criterion 6: row-constructor equality.
// (a, b) = (x, y) is shorthand for a = x AND b = y.
// ---------------------------------------------------------------------
#[test]
fn row_constructor_equality_and_inequality() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    seed(&db, 5)?;
    // Should match exactly one row: id=3, created_at=1002
    let rows = db.query("SELECT id FROM t WHERE (id, created_at) = (3, 1002)", &[])?;
    assert_eq!(rows.len(), 1);

    // Should match zero rows: mismatched tuple
    let rows = db.query("SELECT id FROM t WHERE (id, created_at) = (3, 9999)", &[])?;
    assert_eq!(rows.len(), 0);

    // NotEq behaves as the negation of eq: 4 rows out of 5 differ from (3, 1002)
    let rows = db.query("SELECT id FROM t WHERE (id, created_at) <> (3, 1002)", &[])?;
    assert_eq!(rows.len(), 4);
    Ok(())
}

// ---------------------------------------------------------------------
// Storage-level offset pushdown (scan_table_with_offset_limit): large
// offsets should be handled without visibly degrading behavior. This
// doesn't benchmark; it just confirms correctness for an OFFSET beyond
// the row count and right at the boundary.
// ---------------------------------------------------------------------
#[test]
fn large_offset_is_bounded_and_correct() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    seed(&db, 100)?;

    // Offset beyond row count → empty.
    let rows = db.query("SELECT id FROM t LIMIT 5 OFFSET 200", &[])?;
    assert!(rows.is_empty());

    // Offset at exactly the last row → exactly one row.
    let rows = db.query("SELECT id FROM t ORDER BY id LIMIT 5 OFFSET 99", &[])?;
    assert_eq!(rows.len(), 1);

    // Offset straddling the end → correct partial result.
    let rows = db.query("SELECT id FROM t ORDER BY id LIMIT 10 OFFSET 95", &[])?;
    assert_eq!(rows.len(), 5);
    Ok(())
}

/// LIMIT and OFFSET say how many rows are wanted, not how many there are: a
/// number far above the table answers with the table on every path that keeps
/// rows for a LIMIT (plain scan, top-N on a column, an expression or an index,
/// aggregates, inside a transaction).
#[test]
fn a_limit_far_above_the_table_answers_with_the_rows_there_are() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    seed(&db, 40)?;
    db.execute("CREATE INDEX t_created ON t (created_at)")?;
    db.execute("CREATE TABLE wide (id INT PRIMARY KEY, a INT STORAGE COLUMNAR, b INT STORAGE COLUMNAR)")?;
    db.execute("INSERT INTO wide SELECT g, g % 7, g FROM generate_series(1, 40) g")?;

    for limit in ["3000000000000", "9223372036854775807"] {
        for from in [
            "FROM t",
            "FROM t ORDER BY id",
            "FROM t ORDER BY created_at",
            "FROM t ORDER BY created_at DESC, id",
            "FROM t ORDER BY name",
            "FROM t ORDER BY created_at % 7, id",
            "FROM t WHERE id > 0 ORDER BY created_at",
            "FROM t WHERE id BETWEEN 1 AND 40 ORDER BY created_at",
            "FROM wide",
            "FROM wide ORDER BY a",
            "FROM wide ORDER BY a, b DESC",
        ] {
            let sql = format!("SELECT id {from} LIMIT {limit}");
            assert_eq!(db.query(&sql, &[])?.len(), 40, "{sql}");
            let sql = format!("SELECT id {from} LIMIT {limit} OFFSET 30");
            assert_eq!(db.query(&sql, &[])?.len(), 10, "{sql}");
            let sql = format!("SELECT * {from} LIMIT $1 OFFSET $2");
            let rows = db.query_params(&sql, &[Value::Int8(i64::MAX), Value::Int8(39)])?;
            assert_eq!(rows.len(), 1, "{sql}");
        }
    }
    assert!(db
        .query("SELECT id FROM t ORDER BY name LIMIT 5 OFFSET 9223372036854775807", &[])?
        .is_empty());

    db.execute("BEGIN")?;
    db.execute("DELETE FROM t WHERE id > 35")?;
    let rows = db.query("SELECT id FROM t ORDER BY name LIMIT 3000000000000", &[])?;
    assert_eq!(rows.len(), 35);
    db.execute("ROLLBACK")?;
    Ok(())
}

/// The LIMIT of a DISTINCT query counts the rows DISTINCT leaves, and an OFFSET
/// without LIMIT skips those rows only.
#[test]
fn limit_and_offset_count_the_rows_distinct_leaves() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE d (id INT PRIMARY KEY, a INT)")?;
    db.execute("INSERT INTO d SELECT g, g / 10 FROM generate_series(1, 100) g")?;
    for (sql, rows) in [
        ("SELECT DISTINCT a FROM d LIMIT 5", 5),
        ("SELECT DISTINCT a FROM d LIMIT 5 OFFSET 8", 3),
        ("SELECT DISTINCT a FROM d OFFSET 3", 8),
        ("SELECT DISTINCT ON (a) id, a FROM d LIMIT 5", 5),
        ("SELECT id FROM d OFFSET 97", 3),
    ] {
        assert_eq!(db.query(sql, &[])?.len(), rows, "{sql}");
        assert_eq!(db.query_params(sql, &[])?.len(), rows, "{sql} with parameters");
    }
    Ok(())
}

/// The same for the nearest-neighbour search of a vector index.
#[test]
fn a_vector_search_with_a_limit_far_above_the_index_answers_with_its_rows() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE v (id INT PRIMARY KEY, e VECTOR(3))")?;
    for chunk in (0..600).collect::<Vec<i32>>().chunks(100) {
        let rows: Vec<String> = chunk.iter().map(|i| format!("({i}, '[{i}, 1, 0]')")).collect();
        db.execute(&format!("INSERT INTO v VALUES {}", rows.join(", ")))?;
    }
    db.execute("CREATE INDEX v_e ON v USING hnsw (e vector_l2_ops)")?;
    for sql in [
        "SELECT id FROM v ORDER BY e <-> '[0, 1, 0]' LIMIT 3000000000000",
        "SELECT id FROM v WHERE id >= 0 ORDER BY e <-> '[0, 1, 0]' LIMIT 3000000000000",
    ] {
        let rows = db.query(sql, &[])?;
        assert_eq!(rows.len(), 600, "{sql}");
        assert_eq!(
            rows.first().and_then(|r| r.values.first()),
            Some(&Value::Int4(0)),
            "{sql}"
        );
    }
    Ok(())
}
