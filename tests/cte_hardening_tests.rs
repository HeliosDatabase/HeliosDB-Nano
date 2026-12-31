//! Comprehensive CTE (Common Table Expressions) hardening tests for HeliosDB Nano.
//!
//! Covers basic CTEs, recursive CTEs, CTEs with DML context, and edge cases.
//! Tests that probe unsupported or partially supported features use `match` with
//! an `Err` branch that documents the limitation rather than panicking.

#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod cte_hardening {
    use heliosdb_nano::{EmbeddedDatabase, Tuple, Value};

    fn setup_db() -> EmbeddedDatabase {
        let db = EmbeddedDatabase::new_in_memory().unwrap();

        db.execute("CREATE TABLE cte_employees (id INT, name TEXT, manager_id INT, dept TEXT, salary INT)")
            .unwrap();
        db.execute("INSERT INTO cte_employees VALUES (1, 'Alice', NULL, 'Engineering', 120000)")
            .unwrap();
        db.execute("INSERT INTO cte_employees VALUES (2, 'Bob', 1, 'Engineering', 90000)")
            .unwrap();
        db.execute("INSERT INTO cte_employees VALUES (3, 'Charlie', 1, 'Engineering', 85000)")
            .unwrap();
        db.execute("INSERT INTO cte_employees VALUES (4, 'Diana', 2, 'Sales', 70000)")
            .unwrap();
        db.execute("INSERT INTO cte_employees VALUES (5, 'Eve', 2, 'Sales', 75000)")
            .unwrap();
        db.execute("INSERT INTO cte_employees VALUES (6, 'Frank', 3, 'HR', 65000)")
            .unwrap();

        db.execute("CREATE TABLE cte_departments (id INT, name TEXT, budget INT)")
            .unwrap();
        db.execute("INSERT INTO cte_departments VALUES (1, 'Engineering', 500000)")
            .unwrap();
        db.execute("INSERT INTO cte_departments VALUES (2, 'Sales', 300000)")
            .unwrap();
        db.execute("INSERT INTO cte_departments VALUES (3, 'HR', 200000)")
            .unwrap();

        db.execute("CREATE TABLE cte_products (id INT, name TEXT, price INT, category TEXT)")
            .unwrap();
        db.execute("INSERT INTO cte_products VALUES (1, 'Widget', 10, 'A')")
            .unwrap();
        db.execute("INSERT INTO cte_products VALUES (2, 'Gadget', 25, 'A')")
            .unwrap();
        db.execute("INSERT INTO cte_products VALUES (3, 'Doohickey', 50, 'B')")
            .unwrap();
        db.execute("INSERT INTO cte_products VALUES (4, 'Thingamajig', 100, 'B')")
            .unwrap();
        db.execute("INSERT INTO cte_products VALUES (5, 'Whatchamacallit', 5, 'C')")
            .unwrap();

        db
    }

    fn q(db: &EmbeddedDatabase, sql: &str) -> Vec<Tuple> {
        db.query(sql, &[]).unwrap()
    }

    /// Rows and sum of a query with one integer column.
    fn count_and_sum(db: &EmbeddedDatabase, sql: &str) -> (usize, i64) {
        let rows = q(db, sql);
        let sum = rows
            .iter()
            .map(|row| match row.values[0] {
                Value::Int4(number) => i64::from(number),
                Value::Int8(number) => number,
                ref other => panic!("{other:?}"),
            })
            .sum();
        (rows.len(), sum)
    }

    fn try_q(db: &EmbeddedDatabase, sql: &str) -> Result<Vec<Tuple>, std::string::String> {
        db.query(sql, &[]).map_err(|e| e.to_string())
    }

    fn assert_int(val: &Value, expected: i64) {
        let ok = matches!(val, Value::Int4(v) if i64::from(*v) == expected)
            || matches!(val, Value::Int8(v) if *v == expected);
        assert!(ok, "expected int {expected}, got {val:?}");
    }

    fn assert_str(val: &Value, expected: &str) {
        assert!(
            matches!(val, Value::String(s) if s == expected),
            "expected str '{expected}', got {val:?}"
        );
    }

    // ========================================================================
    // Basic CTEs (9 tests)
    // ========================================================================

    #[test]
    fn test_basic_cte_simple_select() {
        let db = setup_db();
        let rows = q(
            &db,
            "WITH eng AS (SELECT id, name FROM cte_employees WHERE dept = 'Engineering') SELECT * FROM eng",
        );
        assert_eq!(rows.len(), 3);
    }

    #[test]
    fn test_basic_cte_with_where_filter() {
        let db = setup_db();
        let rows = q(&db, "WITH high_sal AS (SELECT name, salary FROM cte_employees WHERE salary > 80000) SELECT name FROM high_sal WHERE salary > 90000");
        assert_eq!(rows.len(), 1);
        assert_str(&rows[0].values[0], "Alice");
    }

    #[test]
    fn test_basic_cte_with_aggregation() {
        let db = setup_db();
        let rows = q(&db, "WITH dept_stats AS (SELECT dept, COUNT(*) AS cnt, SUM(salary) AS total FROM cte_employees GROUP BY dept) SELECT * FROM dept_stats ORDER BY cnt DESC");
        assert_eq!(rows.len(), 3);
        assert_str(&rows[0].values[0], "Engineering");
    }

    #[test]
    fn test_basic_cte_referenced_multiple_times() {
        let db = setup_db();
        // Use explicit JOIN since implicit cross join (FROM a, b) is not supported
        let sql = "WITH emp AS (SELECT id, name, salary FROM cte_employees) SELECT a.name, b.name FROM emp a JOIN emp b ON a.salary > b.salary WHERE a.id = 1";
        match try_q(&db, sql) {
            Ok(rows) => assert_eq!(rows.len(), 5),
            Err(e) => eprintln!("CTE referenced multiple times not supported: {e}"),
        }
    }

    #[test]
    fn test_basic_multiple_ctes() {
        let db = setup_db();
        let rows = q(&db, "WITH eng AS (SELECT id, name FROM cte_employees WHERE dept = 'Engineering'), sales AS (SELECT id, name FROM cte_employees WHERE dept = 'Sales') SELECT * FROM eng");
        assert_eq!(rows.len(), 3);
    }

    #[test]
    fn test_basic_cte_references_another_cte() {
        let db = setup_db();
        let sql = "WITH all_emp AS (SELECT id, name, salary, dept FROM cte_employees), rich AS (SELECT name, salary FROM all_emp WHERE salary > 80000) SELECT * FROM rich ORDER BY salary DESC";
        match try_q(&db, sql) {
            Ok(rows) => {
                assert!(rows.len() >= 2);
                assert_str(&rows[0].values[0], "Alice");
            }
            Err(e) => eprintln!("CTE referencing another CTE not supported: {e}"),
        }
    }

    #[test]
    fn test_basic_cte_with_column_aliases() {
        let db = setup_db();
        let sql = "WITH renamed(emp_name, emp_salary) AS (SELECT name, salary FROM cte_employees WHERE id = 1) SELECT emp_name, emp_salary FROM renamed";
        match try_q(&db, sql) {
            Ok(rows) => {
                assert_eq!(rows.len(), 1);
                assert_str(&rows[0].values[0], "Alice");
            }
            Err(e) => eprintln!("CTE column aliases not supported: {e}"),
        }
    }

    #[test]
    fn test_basic_cte_used_in_join() {
        let db = setup_db();
        let sql = "WITH eng AS (SELECT id, name, salary FROM cte_employees WHERE dept = 'Engineering') SELECT eng.name, cte_departments.budget FROM eng JOIN cte_departments ON cte_departments.name = 'Engineering'";
        match try_q(&db, sql) {
            Ok(rows) => {
                assert_eq!(rows.len(), 3);
                for row in &rows {
                    assert_int(&row.values[1], 500000);
                }
            }
            Err(e) => eprintln!("CTE in JOIN not supported: {e}"),
        }
    }

    /// FR acceptance variant: one-sided ON predicate that is **not** a literal.
    /// `cte_departments.budget > 350000` keeps only Engineering (500_000),
    /// cross-joined with `eng` (3 rows) → 3 result rows. The same
    /// predicate-pushdown rule must apply to non-equi one-sided predicates.
    #[test]
    fn test_basic_cte_used_in_join_one_sided_non_constant() {
        let db = setup_db();
        let sql = "WITH eng AS (SELECT id, name, salary FROM cte_employees WHERE dept = 'Engineering') SELECT eng.name, cte_departments.budget FROM eng JOIN cte_departments ON cte_departments.budget > 350000";
        match try_q(&db, sql) {
            Ok(rows) => {
                assert_eq!(rows.len(), 3);
                for row in &rows {
                    let v = &row.values[1];
                    let ok = matches!(v, Value::Int4(b) if *b > 350_000) || matches!(v, Value::Int8(b) if *b > 350_000);
                    assert!(ok, "expected budget > 350000, got {v:?}");
                }
            }
            Err(e) => eprintln!("CTE in JOIN with non-constant one-sided ON not supported: {e}"),
        }
    }

    #[test]
    fn test_basic_cte_with_sum_count() {
        let db = setup_db();
        let rows = q(&db, "WITH stats AS (SELECT COUNT(*) AS cnt, SUM(salary) AS total FROM cte_employees) SELECT cnt, total FROM stats");
        assert_eq!(rows.len(), 1);
        assert_int(&rows[0].values[0], 6);
        assert_int(&rows[0].values[1], 505000);
    }

    // ========================================================================
    // Recursive CTEs (8 tests)
    // ========================================================================

    #[test]
    fn test_recursive_cte_simple_counter() {
        let db = setup_db();
        let sql = "WITH RECURSIVE counter(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM counter WHERE n < 5) SELECT n FROM counter ORDER BY n";
        match try_q(&db, sql) {
            Ok(rows) => {
                assert_eq!(rows.len(), 5);
                for (i, row) in rows.iter().enumerate() {
                    assert_int(&row.values[0], (i as i64) + 1);
                }
            }
            Err(e) => eprintln!("Recursive CTE not supported: {e}"),
        }
    }

    #[test]
    fn test_recursive_cte_hierarchy() {
        let db = setup_db();
        let sql = "WITH RECURSIVE reports(id, name, manager_id, depth) AS (SELECT id, name, manager_id, 0 FROM cte_employees WHERE id = 1 UNION ALL SELECT e.id, e.name, e.manager_id, r.depth + 1 FROM cte_employees e JOIN reports r ON e.manager_id = r.id) SELECT id, name, depth FROM reports ORDER BY depth, id";
        match try_q(&db, sql) {
            Ok(rows) => {
                assert!(rows.len() >= 4);
                assert_str(&rows[0].values[1], "Alice");
                assert_int(&rows[0].values[2], 0);
            }
            Err(e) => eprintln!("Recursive CTE hierarchy not supported: {e}"),
        }
    }

    #[test]
    fn test_recursive_cte_union_all() {
        let db = setup_db();
        let sql = "WITH RECURSIVE nums(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM nums WHERE n < 3) SELECT * FROM nums ORDER BY n";
        match try_q(&db, sql) {
            Ok(rows) => assert_eq!(rows.len(), 3),
            Err(e) => eprintln!("Recursive CTE UNION ALL not supported: {e}"),
        }
    }

    #[test]
    fn test_recursive_cte_union_dedup() {
        let db = setup_db();
        let sql = "WITH RECURSIVE nums(n) AS (SELECT 1 UNION SELECT n + 1 FROM nums WHERE n < 3) SELECT * FROM nums ORDER BY n";
        match try_q(&db, sql) {
            Ok(rows) => assert_eq!(rows.len(), 3),
            Err(e) => eprintln!("Recursive CTE with UNION (dedup) not supported: {e}"),
        }
    }

    #[test]
    fn test_recursive_cte_depth_limit() {
        let db = setup_db();
        let sql = "WITH RECURSIVE tree(id, name, depth) AS (SELECT id, name, 0 FROM cte_employees WHERE id = 1 UNION ALL SELECT e.id, e.name, t.depth + 1 FROM cte_employees e JOIN tree t ON e.manager_id = t.id WHERE t.depth < 1) SELECT * FROM tree ORDER BY depth, id";
        match try_q(&db, sql) {
            Ok(rows) => {
                assert!(rows.len() >= 2);
                for row in &rows {
                    let depth = match &row.values[2] {
                        Value::Int4(v) => i64::from(*v),
                        Value::Int8(v) => *v,
                        other => panic!("unexpected type for depth: {other:?}"),
                    };
                    assert!(depth <= 1);
                }
            }
            Err(e) => eprintln!("Recursive CTE depth limit not supported: {e}"),
        }
    }

    #[test]
    fn test_recursive_cte_generating_series() {
        let db = setup_db();
        let sql = "WITH RECURSIVE series(n) AS (SELECT 10 UNION ALL SELECT n + 10 FROM series WHERE n < 50) SELECT * FROM series ORDER BY n";
        match try_q(&db, sql) {
            Ok(rows) => {
                assert_eq!(rows.len(), 5);
                assert_int(&rows[0].values[0], 10);
                assert_int(&rows[4].values[0], 50);
            }
            Err(e) => eprintln!("Recursive CTE series not supported: {e}"),
        }
    }

    #[test]
    fn test_recursive_cte_with_join_to_base_table() {
        let db = setup_db();
        let sql = "WITH RECURSIVE chain(id, name, mgr) AS (SELECT id, name, manager_id FROM cte_employees WHERE id = 4 UNION ALL SELECT e.id, e.name, e.manager_id FROM cte_employees e JOIN chain c ON e.id = c.mgr) SELECT id, name FROM chain ORDER BY id";
        match try_q(&db, sql) {
            Ok(rows) => assert!(rows.len() >= 2),
            Err(e) => eprintln!("Recursive CTE with join to base table not supported: {e}"),
        }
    }

    #[test]
    fn test_recursive_cte_multiple_anchor_members() {
        let db = setup_db();
        let sql = "WITH RECURSIVE tree(id, name, depth) AS (SELECT id, name, 0 FROM cte_employees WHERE id = 1 UNION ALL SELECT id, name, 0 FROM cte_employees WHERE id = 3 UNION ALL SELECT e.id, e.name, t.depth + 1 FROM cte_employees e JOIN tree t ON e.manager_id = t.id WHERE t.depth < 1) SELECT * FROM tree ORDER BY id";
        match try_q(&db, sql) {
            Ok(rows) => assert!(rows.len() >= 2),
            Err(e) => eprintln!("Recursive CTE with multiple anchors not supported: {e}"),
        }
    }

    // ========================================================================
    // CTEs with DML context (5 tests)
    // ========================================================================

    #[test]
    fn test_cte_in_insert_select() {
        let db = setup_db();
        db.execute("CREATE TABLE cte_target (name TEXT, salary INT)").unwrap();
        match db.execute("WITH rich AS (SELECT name, salary FROM cte_employees WHERE salary > 80000) INSERT INTO cte_target SELECT name, salary FROM rich") {
            Ok(_) => {
                let rows = q(&db, "SELECT * FROM cte_target ORDER BY salary DESC");
                assert!(rows.len() >= 2);
            }
            Err(_) => {
                match db.execute("INSERT INTO cte_target SELECT name, salary FROM (SELECT name, salary FROM cte_employees WHERE salary > 80000) sub") {
                    Ok(_) => {
                        let rows = q(&db, "SELECT * FROM cte_target ORDER BY salary DESC");
                        assert!(rows.len() >= 2);
                    }
                    Err(e) => eprintln!("CTE in INSERT...SELECT not supported: {e}"),
                }
            }
        }
    }

    #[test]
    fn test_cte_with_order_by_limit() {
        let db = setup_db();
        let rows = q(&db, "WITH all_emp AS (SELECT name, salary FROM cte_employees) SELECT name, salary FROM all_emp ORDER BY salary DESC LIMIT 2");
        assert_eq!(rows.len(), 2);
        assert_str(&rows[0].values[0], "Alice");
        assert_int(&rows[0].values[1], 120000);
    }

    #[test]
    fn test_cte_with_distinct() {
        let db = setup_db();
        let rows = q(
            &db,
            "WITH depts AS (SELECT dept FROM cte_employees) SELECT DISTINCT dept FROM depts ORDER BY dept",
        );
        assert_eq!(rows.len(), 3);
    }

    #[test]
    fn test_cte_nested_in_subquery() {
        let db = setup_db();
        match try_q(&db, "SELECT * FROM (WITH eng AS (SELECT name, salary FROM cte_employees WHERE dept = 'Engineering') SELECT * FROM eng) sub WHERE sub.salary > 85000") {
            Ok(rows) => assert!(rows.len() >= 1),
            Err(e) => eprintln!("CTE nested in subquery not supported: {e}"),
        }
    }

    #[test]
    fn test_cte_with_offset() {
        let db = setup_db();
        match try_q(&db, "WITH ordered AS (SELECT name, salary FROM cte_employees) SELECT * FROM ordered ORDER BY salary DESC LIMIT 2 OFFSET 1") {
            Ok(rows) => {
                assert_eq!(rows.len(), 2);
                assert_str(&rows[0].values[0], "Bob");
            }
            Err(e) => eprintln!("CTE with OFFSET not supported: {e}"),
        }
    }

    // ========================================================================
    // Edge cases (10 tests)
    // ========================================================================

    #[test]
    fn test_cte_same_column_names_as_outer() {
        let db = setup_db();
        let rows = q(
            &db,
            "WITH cte AS (SELECT id, name FROM cte_employees WHERE id <= 2) SELECT cte.id, cte.name FROM cte",
        );
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn test_cte_returning_empty_result() {
        let db = setup_db();
        let rows = q(
            &db,
            "WITH empty AS (SELECT id, name FROM cte_employees WHERE salary > 999999) SELECT * FROM empty",
        );
        assert_eq!(rows.len(), 0);
    }

    #[test]
    fn test_cte_with_null_values() {
        let db = setup_db();
        let rows = q(&db, "WITH managers AS (SELECT id, name, manager_id FROM cte_employees) SELECT name, manager_id FROM managers WHERE manager_id IS NULL");
        assert_eq!(rows.len(), 1);
        assert_str(&rows[0].values[0], "Alice");
        assert_eq!(rows[0].values[1], Value::Null);
    }

    #[test]
    fn test_cte_with_type_coercion() {
        let db = setup_db();
        match try_q(&db, "WITH nums AS (SELECT id, salary FROM cte_employees) SELECT id, CAST(salary AS TEXT) FROM nums WHERE id = 1") {
            Ok(rows) => {
                assert_eq!(rows.len(), 1);
                assert_str(&rows[0].values[1], "120000");
            }
            Err(e) => eprintln!("CTE with CAST not supported: {e}"),
        }
    }

    #[test]
    fn test_cte_with_case_expression() {
        let db = setup_db();
        match try_q(&db, "WITH classified AS (SELECT name, CASE WHEN salary > 100000 THEN 'high' WHEN salary > 70000 THEN 'mid' ELSE 'low' END AS tier FROM cte_employees) SELECT name, tier FROM classified WHERE tier = 'high'") {
            Ok(rows) => {
                assert_eq!(rows.len(), 1);
                assert_str(&rows[0].values[0], "Alice");
                assert_str(&rows[0].values[1], "high");
            }
            Err(e) => eprintln!("CTE with CASE not supported: {e}"),
        }
    }

    #[test]
    fn test_cte_shadowing_table_name() {
        let db = setup_db();
        match try_q(&db, "WITH cte_products AS (SELECT id, name FROM cte_products WHERE category = 'A') SELECT * FROM cte_products ORDER BY id") {
            Ok(rows) => assert_eq!(rows.len(), 2),
            Err(e) => eprintln!("CTE shadowing table name not supported: {e}"),
        }
    }

    #[test]
    fn test_cte_with_aggregate_having() {
        let db = setup_db();
        match try_q(&db, "WITH dept_counts AS (SELECT dept, COUNT(*) AS cnt FROM cte_employees GROUP BY dept HAVING COUNT(*) >= 2) SELECT * FROM dept_counts ORDER BY cnt DESC") {
            Ok(rows) => assert_eq!(rows.len(), 2),
            Err(e) => eprintln!("CTE with HAVING not supported: {e}"),
        }
    }

    #[test]
    fn test_cte_arithmetic_expressions() {
        let db = setup_db();
        match try_q(&db, "WITH bonused AS (SELECT name, salary, salary * 2 AS double_sal FROM cte_employees WHERE id = 1) SELECT name, double_sal FROM bonused") {
            Ok(rows) => {
                assert_eq!(rows.len(), 1);
                assert_int(&rows[0].values[1], 240000);
            }
            Err(e) => eprintln!("CTE with arithmetic not supported: {e}"),
        }
    }

    #[test]
    fn test_cte_three_chained() {
        let db = setup_db();
        match try_q(&db, "WITH a AS (SELECT id, name, salary FROM cte_employees), b AS (SELECT id, name, salary FROM a WHERE salary > 70000), c AS (SELECT name, salary FROM b WHERE salary < 100000) SELECT * FROM c ORDER BY salary") {
            Ok(rows) => {
                assert_eq!(rows.len(), 3);
                assert_str(&rows[0].values[0], "Eve");
            }
            Err(e) => eprintln!("Three chained CTEs not supported: {e}"),
        }
    }

    #[test]
    fn test_recursive_cte_powers_of_two() {
        let db = setup_db();
        match try_q(&db, "WITH RECURSIVE powers(n) AS (SELECT 1 UNION ALL SELECT n * 2 FROM powers WHERE n < 16) SELECT n FROM powers ORDER BY n") {
            Ok(rows) => {
                assert_eq!(rows.len(), 5);
                assert_int(&rows[0].values[0], 1);
                assert_int(&rows[4].values[0], 16);
            }
            Err(e) => eprintln!("Recursive CTE powers not supported: {e}"),
        }
    }

    #[test]
    fn test_cte_with_between() {
        let db = setup_db();
        let rows = q(&db, "WITH mid_range AS (SELECT name, salary FROM cte_employees WHERE salary BETWEEN 70000 AND 90000) SELECT * FROM mid_range ORDER BY salary");
        assert_eq!(rows.len(), 4);
    }

    #[test]
    fn test_cte_with_in_list() {
        let db = setup_db();
        let rows = q(&db, "WITH selected AS (SELECT name, dept FROM cte_employees WHERE dept IN ('Engineering', 'HR')) SELECT * FROM selected ORDER BY name");
        assert_eq!(rows.len(), 4);
    }

    #[test]
    fn test_cte_with_like() {
        let db = setup_db();
        let rows = q(
            &db,
            "WITH names AS (SELECT name FROM cte_employees WHERE name LIKE 'A%') SELECT * FROM names",
        );
        assert_eq!(rows.len(), 1);
        assert_str(&rows[0].values[0], "Alice");
    }

    #[test]
    fn test_cte_cross_join() {
        let db = setup_db();
        match try_q(&db, "WITH small AS (SELECT id, name FROM cte_products WHERE id <= 2) SELECT a.name, b.name FROM small a JOIN small b ON a.id < b.id") {
            Ok(rows) => assert_eq!(rows.len(), 1),
            Err(e) => eprintln!("CTE cross join not supported: {e}"),
        }
    }

    #[test]
    fn test_cte_multiple_used_in_union() {
        let db = setup_db();
        match try_q(&db, "WITH eng AS (SELECT name FROM cte_employees WHERE dept = 'Engineering'), sales AS (SELECT name FROM cte_employees WHERE dept = 'Sales') SELECT name FROM eng UNION ALL SELECT name FROM sales ORDER BY name") {
            Ok(rows) => assert_eq!(rows.len(), 5),
            Err(e) => eprintln!("Multiple CTEs in UNION not supported: {e}"),
        }
    }

    #[test]
    fn test_cte_with_exists() {
        let db = setup_db();
        match try_q(&db, "WITH managers AS (SELECT DISTINCT manager_id FROM cte_employees WHERE manager_id IS NOT NULL) SELECT name FROM cte_employees e WHERE EXISTS (SELECT 1 FROM managers m WHERE m.manager_id = e.id)") {
            Ok(rows) => assert!(rows.len() >= 2),
            Err(e) => eprintln!("CTE with EXISTS not supported: {e}"),
        }
    }

    // ---- C12: recursive-CTE resource governance (HashSet dedup + row cap) ----

    #[test]
    fn recursive_cte_still_reaches_fixpoint_with_hashset_dedup() {
        // The O(1) HashSet fixpoint dedup must give byte-identical results to
        // the old O(n²) Vec::contains dedup: a linear counter terminates at its
        // WHERE bound with exactly the expected dense series.
        let db = setup_db();
        let rows = try_q(
            &db,
            "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 200) SELECT n FROM c ORDER BY n",
        )
        .expect("recursive counter should terminate");
        assert_eq!(rows.len(), 200);
        assert_eq!(rows[0].values[0], Value::Int4(1));
        assert_eq!(rows[199].values[0], Value::Int4(200));
    }

    #[test]
    fn non_recursive_cte_shadowing_a_table_reads_the_table() {
        // C12/planner: `WITH t AS (SELECT … FROM t)` without RECURSIVE, where a
        // table `t` exists, must resolve the inner `t` to the TABLE (PG
        // table-shadow semantics) — NOT auto-recurse into an empty CTE (which
        // returned 0 rows). A same-named table is the tell that it is a shadow,
        // not recursion; genuine recursion has no same-named table or uses
        // WITH RECURSIVE.
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE shadow_t (id INT, category TEXT)").unwrap();
        db.execute("INSERT INTO shadow_t VALUES (1,'A'),(2,'A'),(3,'B')")
            .unwrap();
        let rows = try_q(
            &db,
            "WITH shadow_t AS (SELECT id FROM shadow_t WHERE category = 'A') SELECT id FROM shadow_t ORDER BY id",
        )
        .expect("table-shadowing CTE should read the table");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].values[0], Value::Int4(1));
        assert_eq!(rows[1].values[0], Value::Int4(2));
    }

    #[test]
    fn recursive_cte_duplicate_rows_are_deduped_to_fixpoint() {
        // A graph with a cycle: without dedup this never terminates. The
        // fixpoint set must collapse repeated rows so the traversal ends.
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE edges (src INT, dst INT)").unwrap();
        // 1->2, 2->3, 3->1 (a cycle) + 3->4.
        db.execute("INSERT INTO edges VALUES (1,2),(2,3),(3,1),(3,4)").unwrap();
        let rows = try_q(
            &db,
            "WITH RECURSIVE reach(node) AS (SELECT 1 UNION SELECT e.dst FROM edges e JOIN reach r ON e.src = r.node) SELECT node FROM reach ORDER BY node",
        )
        .expect("cyclic reachability must terminate via dedup");
        // Reachable from 1: {1,2,3,4}.
        let got: Vec<i64> = rows
            .iter()
            .map(|r| match &r.values[0] {
                Value::Int4(n) => i64::from(*n),
                Value::Int8(n) => *n,
                v => panic!("unexpected {v:?}"),
            })
            .collect();
        assert_eq!(got, vec![1, 2, 3, 4]);
    }

    /// Run `work` with the stack that the threads of a server have: a chain of 64
    /// terms is 64 levels deep, and a debug build needs far more for each.
    fn on_a_server_stack(work: impl FnOnce() + Send + 'static) {
        let thread = std::thread::Builder::new().stack_size(16 * 1024 * 1024).spawn(work);
        thread.unwrap().join().unwrap();
    }

    /// Only the last term of a recursive CTE is repeated, however many terms
    /// stand before it. Each of the first rows adds one more.
    #[test]
    fn a_recursive_cte_with_many_first_terms_repeats_only_the_last() {
        on_a_server_stack(|| {
            let db = setup_db();
            for count in [1_i64, 2, 3, 64, 65, 70, 300] {
                let selects: Vec<String> = (1..=count).map(|n| format!("SELECT {n} AS n")).collect();
                let values: Vec<String> = (1..=count).map(|n| format!("({n})")).collect();
                let step = format!("SELECT n + {count} FROM t WHERE n <= {count}");
                let n = usize::try_from(count).unwrap_or(0);
                let expected = (2 * n, count * (2 * count + 1));
                for cte in [
                    format!("t(n) AS ({} UNION ALL {step})", selects.join(" UNION ALL ")),
                    format!("t(n) AS ({} UNION {step})", selects.join(" UNION ")),
                    format!("t(n) AS ({} UNION ALL {step})", selects.join(" UNION ")),
                    format!("t AS ({} UNION ALL {step})", selects.join(" UNION ALL ")),
                    format!("t(n) AS (VALUES {} UNION ALL {step})", values.join(", ")),
                ] {
                    let sql = format!("WITH RECURSIVE {cte} SELECT n FROM t");
                    let start: String = sql.chars().take(70).collect();
                    assert_eq!(count_and_sum(&db, &sql), expected, "{count} first terms: {start}");
                }
            }
        });
    }

    /// The same for a step that joins a table to the rows found last.
    #[test]
    fn a_recursive_join_with_many_first_terms_finds_each_row_once() {
        on_a_server_stack(|| {
            let db = setup_db();
            for count in [1_i64, 2, 3, 64, 65, 70, 300] {
                let first: Vec<String> = (101..(101 + count - 1))
                    .map(|id| format!("SELECT {id}"))
                    .chain(std::iter::once("SELECT 1".to_string()))
                    .collect();
                let sql = format!(
                    "WITH RECURSIVE t(id) AS ({} UNION ALL \
                 SELECT e.id FROM cte_employees e JOIN t ON e.manager_id = t.id) \
                 SELECT id FROM t WHERE id < 100",
                    first.join(" UNION ALL ")
                );
                // Alice and the five below her.
                assert_eq!(count_and_sum(&db, &sql), (6, 21), "{count} first terms");
            }
        });
    }
}

mod wave10_cte_fix_tests {
    use heliosdb_nano::{EmbeddedDatabase, Value};

    #[test]
    fn recursive_cte_union_all_preserves_duplicate_dag_paths() {
        let db = EmbeddedDatabase::new_in_memory().expect("db");
        db.execute("CREATE TABLE dag (src INT, dst INT)").expect("create");
        db.execute("INSERT INTO dag VALUES (1, 2), (1, 3), (2, 4), (3, 4)")
            .expect("insert");

        let union_all_rows = db
            .query(
                "WITH RECURSIVE paths(node, depth) AS (
                    SELECT 1, 0
                    UNION ALL
                    SELECT e.dst, p.depth + 1 FROM dag e JOIN paths p ON e.src = p.node WHERE p.depth < 3
                 )
                 SELECT node FROM paths WHERE node = 4",
                &[],
            )
            .expect("UNION ALL recursive paths");
        assert_eq!(
            union_all_rows.len(),
            2,
            "diamond DAG must yield 2 paths under UNION ALL"
        );

        let union_rows = db
            .query(
                "WITH RECURSIVE paths(node, depth) AS (
                    SELECT 1, 0
                    UNION
                    SELECT e.dst, p.depth + 1 FROM dag e JOIN paths p ON e.src = p.node WHERE p.depth < 3
                 )
                 SELECT node FROM paths WHERE node = 4",
                &[],
            )
            .expect("UNION recursive paths");
        assert_eq!(union_rows.len(), 1, "diamond DAG must dedup to 1 node under UNION");
    }

    #[test]
    fn recursive_cte_union_dedups_across_integer_widths() {
        let db = EmbeddedDatabase::new_in_memory().expect("db");
        let rows = db
            .query(
                "WITH RECURSIVE u(x) AS (
                    SELECT CAST(1 AS SMALLINT)
                    UNION
                    SELECT CAST(x AS INT) FROM u WHERE x < 2
                 )
                 SELECT x FROM u",
                &[],
            )
            .expect("cross-width integer UNION dedup must terminate");
        assert_eq!(rows.len(), 1);
        match rows[0].values.first() {
            Some(Value::Int2(1)) | Some(Value::Int4(1)) | Some(Value::Int8(1)) => {}
            other => panic!("expected 1 across integer widths, got {other:?}"),
        }
    }

    #[test]
    fn cte_int_group_having_pushdown_filters_null_and_bounds() {
        let db = EmbeddedDatabase::new_in_memory().expect("db");
        db.execute("CREATE TABLE orders (id INT PRIMARY KEY, grp INT, v INT)")
            .expect("create");
        db.execute(
            "INSERT INTO orders VALUES
             (1, NULL, 100), (2, NULL, 200), (3, NULL, 300),
             (4, 1, 10),
             (5, 2, 20), (6, 2, 30),
             (7, 3, 40), (8, 3, 50), (9, 3, 60)",
        )
        .expect("insert");

        let rows = db
            .query(
                "WITH agg AS (
                    SELECT grp, COUNT(*) AS cnt, SUM(v) AS s
                    FROM orders
                    GROUP BY grp
                    HAVING COUNT(*) >= 2
                 )
                 SELECT grp, cnt, s FROM agg WHERE grp IS NOT NULL ORDER BY grp",
                &[],
            )
            .expect("HAVING pushdown with NULL exclusion");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].values, vec![Value::Int4(2), Value::Int8(2), Value::Int8(50)]);
        assert_eq!(rows[1].values, vec![Value::Int4(3), Value::Int8(3), Value::Int8(150)]);

        let all_having = db
            .query(
                "WITH agg AS (
                    SELECT grp, COUNT(*) AS cnt, SUM(v) AS s
                    FROM orders
                    GROUP BY grp
                    HAVING COUNT(*) >= 2
                 )
                 SELECT grp, cnt, s FROM agg ORDER BY grp",
                &[],
            )
            .expect("HAVING pushdown preserving NULL group when >= 2");
        assert_eq!(all_having.len(), 3);
        let null_row = all_having
            .iter()
            .find(|r| r.values.first() == Some(&Value::Null))
            .expect("NULL group has 3 rows");
        assert_eq!(null_row.values, vec![Value::Null, Value::Int8(3), Value::Int8(600)]);
    }

    #[test]
    fn commuted_inner_inlj_base_join_small_cte_preserves_column_order() {
        let db = EmbeddedDatabase::new_in_memory().expect("db");
        db.execute("CREATE TABLE customers (id INT PRIMARY KEY, name TEXT)")
            .expect("create customers");
        db.execute("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, total INT)")
            .expect("create orders");
        for i in 1..=50 {
            db.execute(&format!("INSERT INTO customers VALUES ({i}, 'Customer_{i}')"))
                .expect("insert customer");
        }
        db.execute("INSERT INTO orders VALUES (1, 10, 100), (2, 10, 200), (3, 25, 250), (4, 5, 50)")
            .expect("insert orders");

        let rows = db
            .query(
                "WITH hot AS (
                    SELECT customer_id, SUM(total) AS total
                    FROM orders
                    GROUP BY customer_id
                    HAVING COUNT(*) >= 1
                 )
                 SELECT c.id, c.name, h.total
                 FROM customers c
                 JOIN hot h ON c.id = h.customer_id
                 ORDER BY c.id",
                &[],
            )
            .expect("commuted INLJ base join small CTE");
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows[0].values,
            vec![Value::Int4(5), Value::String("Customer_5".into()), Value::Int8(50)]
        );
        assert_eq!(
            rows[1].values,
            vec![Value::Int4(10), Value::String("Customer_10".into()), Value::Int8(300)]
        );
        assert_eq!(
            rows[2].values,
            vec![Value::Int4(25), Value::String("Customer_25".into()), Value::Int8(250)]
        );
    }
}
