//! Resource Exhaustion Security Tests
//!
//! Tests to verify that the database handles resource-intensive operations
//! gracefully and doesn't allow denial-of-service attacks.

use heliosdb_nano::EmbeddedDatabase;

#[test]
fn test_large_query_result_set() {
    // Test handling of large result sets
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE test_table (id INT, value TEXT)")
        .expect("Failed to create table");

    // Insert 10,000 rows
    for i in 0..10_000 {
        db.execute(&format!(
            "INSERT INTO test_table (id, value) VALUES ({}, 'value_{}')",
            i, i
        ))
        .expect("Failed to insert row");
    }

    // Query all rows - should complete without crashing
    let start = std::time::Instant::now();
    let result = db.query("SELECT * FROM test_table", &[]);
    let elapsed = start.elapsed();

    assert!(result.is_ok(), "Large query should complete successfully");
    let results = result.expect("Failed to execute large query");
    assert_eq!(results.len(), 10_000, "Should return all 10,000 rows");

    // Should complete in reasonable time (< 5 seconds)
    assert!(
        elapsed.as_secs() < 5,
        "Large query took too long: {:?}",
        elapsed
    );

    println!(
        "Large query completed in {:?} ({} rows)",
        elapsed,
        results.len()
    );
}

#[test]
fn test_deeply_nested_query() {
    // Test handling of deeply nested queries
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE test_table (id INT, value TEXT)")
        .expect("Failed to create table");

    db.execute("INSERT INTO test_table (id, value) VALUES (1, 'test')")
        .expect("Failed to insert data");

    // Deeply nested parentheses (stack exhaustion attempt)
    let mut nested_query = String::from("SELECT * FROM test_table WHERE id = (");
    for _ in 0..100 {
        nested_query.push_str("(");
    }
    nested_query.push_str("1");
    for _ in 0..101 {
        nested_query.push_str(")");
    }

    let result = db.query(&nested_query, &[]);

    // Should either succeed with correct result or fail gracefully
    match result {
        Ok(results) => {
            println!("Deeply nested query succeeded with {} results", results.len());
        }
        Err(e) => {
            println!("Deeply nested query rejected: {}", e);
        }
    }

    // Database should still be responsive
    let verify = db.query("SELECT * FROM test_table", &[]);
    assert!(verify.is_ok(), "Database should still be responsive after nested query");
}

#[test]
fn test_very_long_string_insertion() {
    // Test handling of very long strings
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE test_table (id INT, value TEXT)")
        .expect("Failed to create table");

    // Create a very long string (1 MB)
    let long_string = "A".repeat(1_000_000);

    // Attempt to insert
    let result = db.execute(&format!(
        "INSERT INTO test_table (id, value) VALUES (1, '{}')",
        long_string
    ));

    // Should either succeed or fail gracefully (not crash)
    match result {
        Ok(_) => {
            println!("Long string insertion succeeded");
            // Verify database is still responsive
            let verify = db.query("SELECT * FROM test_table", &[]);
            assert!(verify.is_ok(), "Database should be responsive after long string");
        }
        Err(e) => {
            println!("Long string insertion rejected: {}", e);
        }
    }
}

#[test]
fn test_cartesian_product_query() {
    // Test handling of cartesian products (can cause memory exhaustion)
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE table1 (id INT, value TEXT)")
        .expect("Failed to create table1");
    db.execute("CREATE TABLE table2 (id INT, value TEXT)")
        .expect("Failed to create table2");

    // Insert 100 rows in each table
    for i in 0..100 {
        db.execute(&format!(
            "INSERT INTO table1 (id, value) VALUES ({}, 'value_{}')",
            i, i
        ))
        .expect("Failed to insert into table1");
        db.execute(&format!(
            "INSERT INTO table2 (id, value) VALUES ({}, 'value_{}')",
            i, i
        ))
        .expect("Failed to insert into table2");
    }

    // Cartesian product (100 x 100 = 10,000 rows)
    let start = std::time::Instant::now();
    let result = db.query("SELECT * FROM table1, table2", &[]);
    let elapsed = start.elapsed();

    match result {
        Ok(results) => {
            println!("Cartesian product returned {} rows in {:?}", results.len(), elapsed);
            assert_eq!(results.len(), 10_000, "Should return 10,000 rows (100 x 100)");
        }
        Err(e) => {
            println!("Cartesian product query rejected: {}", e);
        }
    }

    // Database should still be responsive
    let verify = db.query("SELECT * FROM table1 LIMIT 1", &[]);
    assert!(verify.is_ok(), "Database should be responsive after cartesian product");
}

#[test]
fn test_multiple_joins_query() {
    // Test handling of multiple joins
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    // Create multiple tables
    for i in 1..=5 {
        db.execute(&format!(
            "CREATE TABLE table{} (id INT, value TEXT)",
            i
        ))
        .expect(&format!("Failed to create table{}", i));

        db.execute(&format!(
            "INSERT INTO table{} (id, value) VALUES (1, 'value_1')",
            i
        ))
        .expect(&format!("Failed to insert into table{}", i));
    }

    // Query with multiple joins
    let query = "SELECT * FROM table1 \
                 INNER JOIN table2 ON table1.id = table2.id \
                 INNER JOIN table3 ON table2.id = table3.id \
                 INNER JOIN table4 ON table3.id = table4.id \
                 INNER JOIN table5 ON table4.id = table5.id";

    let start = std::time::Instant::now();
    let result = db.query(query, &[]);
    let elapsed = start.elapsed();

    match result {
        Ok(results) => {
            println!("Multiple joins query completed in {:?} with {} results", elapsed, results.len());
        }
        Err(e) => {
            println!("Multiple joins query rejected: {}", e);
        }
    }

    // Should complete in reasonable time
    assert!(elapsed.as_secs() < 2, "Multiple joins took too long: {:?}", elapsed);
}

#[test]
fn test_complex_aggregate_query() {
    // Test handling of complex aggregate queries
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE sales (id INT, product TEXT, amount INT, region TEXT)")
        .expect("Failed to create table");

    // Insert test data
    for i in 0..1_000 {
        db.execute(&format!(
            "INSERT INTO sales (id, product, amount, region) VALUES ({}, 'product_{}', {}, 'region_{}')",
            i, i % 10, i * 10, i % 5
        ))
        .expect("Failed to insert data");
    }

    // Complex aggregate query
    let query = "SELECT product, region, COUNT(*) as count, SUM(amount) as total, AVG(amount) as avg \
                 FROM sales \
                 GROUP BY product, region \
                 ORDER BY total DESC";

    let start = std::time::Instant::now();
    let result = db.query(query, &[]);
    let elapsed = start.elapsed();

    match result {
        Ok(results) => {
            println!("Complex aggregate query completed in {:?} with {} results", elapsed, results.len());
        }
        Err(e) => {
            println!("Complex aggregate query rejected: {}", e);
        }
    }

    assert!(elapsed.as_secs() < 3, "Complex aggregate took too long: {:?}", elapsed);
}

#[test]
fn test_rapid_connection_creation() {
    // Test handling of rapid database creation (connection pooling test)
    let mut databases = Vec::new();

    for i in 0..10 {
        let db = EmbeddedDatabase::new_in_memory()
            .expect(&format!("Failed to create database {}", i));

        db.execute("CREATE TABLE test (id INT)")
            .expect("Failed to create table");

        databases.push(db);
    }

    // All databases should be functional
    for (i, db) in databases.iter().enumerate() {
        let result = db.execute(&format!("INSERT INTO test (id) VALUES ({})", i));
        assert!(result.is_ok(), "Database {} should be functional", i);
    }

    println!("Created and used {} databases successfully", databases.len());
}

#[test]
fn test_concurrent_query_stress() {
    use std::sync::Arc;
    use std::thread;

    // Test concurrent query execution (stress test)
    let db = Arc::new(
        EmbeddedDatabase::new_in_memory()
            .expect("Failed to create in-memory database")
    );

    db.execute("CREATE TABLE test_table (id INT, value TEXT)")
        .expect("Failed to create table");

    // Insert initial data
    for i in 0..100 {
        db.execute(&format!(
            "INSERT INTO test_table (id, value) VALUES ({}, 'value_{}')",
            i, i
        ))
        .expect("Failed to insert data");
    }

    let mut handles = vec![];

    // Spawn multiple threads to query concurrently
    for thread_id in 0..5 {
        let db_clone = Arc::clone(&db);
        let handle = thread::spawn(move || {
            for i in 0..20 {
                let result = db_clone.query(
                    &format!("SELECT * FROM test_table WHERE id = {}", i),
                    &[],
                );

                if let Err(e) = result {
                    eprintln!("Thread {} query {} failed: {}", thread_id, i, e);
                    return Err(e);
                }
            }
            Ok(())
        });
        handles.push(handle);
    }

    // Wait for all threads to complete
    for (i, handle) in handles.into_iter().enumerate() {
        handle
            .join()
            .expect(&format!("Thread {} panicked", i))
            .expect(&format!("Thread {} had errors", i));
    }

    println!("Concurrent stress test completed successfully");
}

#[test]
fn test_memory_limit_insert() {
    // Test that excessive insertions don't cause unbounded memory growth
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE test_table (id INT, value TEXT)")
        .expect("Failed to create table");

    // Insert many rows and check memory doesn't explode
    let start_memory = get_memory_usage_mb();

    for i in 0..5_000 {
        db.execute(&format!(
            "INSERT INTO test_table (id, value) VALUES ({}, 'value_{}')",
            i, i
        ))
        .expect("Failed to insert row");
    }

    let end_memory = get_memory_usage_mb();

    #[cfg(target_os = "linux")]
    {
        let start_mb = start_memory.expect("Linux /proc/self/status VmRSS should be readable");
        let end_mb = end_memory.expect("Linux /proc/self/status VmRSS should be readable");
        assert!(
            start_mb > 0.0 && end_mb > 0.0,
            "Expected positive RSS measurements on Linux, got start={start_mb} MB, end={end_mb} MB"
        );
        let memory_increase = end_mb - start_mb;

        println!(
            "Memory usage: start={start_mb:.2} MB, end={end_mb:.2} MB, increase={memory_increase:.2} MB"
        );

        // Memory increase should be reasonable (< 500 MB for 5000 rows)
        assert!(
            memory_increase < 500.0,
            "Memory usage increased too much: {memory_increase:.2} MB"
        );
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = (start_memory, end_memory);
    }
}

#[test]
fn test_division_by_zero_protection() {
    // Test division by zero protection
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE test_table (id INT, value INT)")
        .expect("Failed to create table");

    db.execute("INSERT INTO test_table (id, value) VALUES (1, 0)")
        .expect("Failed to insert data");

    // Attempt division by zero
    let result = db.query("SELECT id / value FROM test_table", &[]);

    // Should either return error or handle gracefully (not crash)
    match result {
        Ok(_) => println!("Division by zero handled gracefully"),
        Err(e) => println!("Division by zero rejected: {}", e),
    }

    // Database should still be responsive
    let verify = db.query("SELECT * FROM test_table", &[]);
    assert!(verify.is_ok(), "Database should be responsive after division by zero");
}

// Helper function to get resident process memory usage (RSS) in MiB on Linux.
#[cfg(target_os = "linux")]
fn get_memory_usage_mb() -> Option<f64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: f64 = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kb / 1024.0);
        }
    }
    None
}

#[cfg(not(target_os = "linux"))]
fn get_memory_usage_mb() -> Option<f64> {
    None
}

#[test]
fn p3_t3_05_and_f16_t2_04_deep_expressions_survive_2mib_stack() {
    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let mut cfg = heliosdb_nano::Config::in_memory();
            cfg.storage.cache_size = 64 * 1024 * 1024;
            cfg.storage.rocksdb_write_buffer_size = Some(16 * 1024 * 1024);
            cfg.performance.result_cache_max_bytes = 0;
            let db = EmbeddedDatabase::with_config(cfg).expect("open edge-like in-memory db");

            let deep_tsq = format!("SELECT to_tsquery('english', '{}a{}')", "(".repeat(2000), ")".repeat(2000));
            let tsq_res = db.query(&deep_tsq, &[]);
            assert!(tsq_res.is_ok(), "2000-paren to_tsquery must succeed: {tsq_res:?}");

            for depth in [600usize, 5000usize] {
                let err = db
                    .query(&format!("SELECT 1{}", " + 1".repeat(depth)), &[])
                    .expect_err("deep arithmetic must reject 54001");
                assert_eq!(err.raised_sqlstate(), Some("54001"), "depth {depth}: {err}");
            }
            assert_eq!(db.query("SELECT 1", &[]).expect("db responsive").len(), 1);

            for payload in [
                format!("SELECT 1{}", " + (1)".repeat(200_000)),
                format!("SELECT coalesce(1,1){}", " + coalesce(1,1)".repeat(50_000)),
                format!("SELECT 1{}", " + CASE WHEN 1=1 THEN 1 ELSE 0 END".repeat(50_000)),
                format!("SELECT {}1{}", "(".repeat(300), ")".repeat(300)),
            ] {
                let err = db.query(&payload, &[]).expect_err("deep expr must return 54001");
                assert_eq!(err.raised_sqlstate(), Some("54001"), "unexpected error: {err}");
            }

            db.execute("CREATE TABLE merge_tgt (id INT PRIMARY KEY, v INT)").expect("merge_tgt");
            db.execute("CREATE TABLE merge_src (id INT PRIMARY KEY, v INT)").expect("merge_src");
            let deep_merge = format!(
                "MERGE INTO merge_tgt t USING merge_src s ON t.id = s.id AND (1{}) > 0 \
                 WHEN MATCHED THEN UPDATE SET v = s.v \
                 WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
                " + (1)".repeat(2000)
            );
            let merge_err = db.execute(&deep_merge).expect_err("deep MERGE must reject");
            assert_eq!(merge_err.raised_sqlstate(), Some("54001"), "unexpected MERGE error: {merge_err}");
        })
        .expect("spawn 2MiB test thread");
    handle.join().expect("2MiB thread must not overflow stack");
}

#[test]
fn p3_t3_05_adversarial_operators_and_joins_reject_54001_on_2mib_stack() {
    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let db = EmbeddedDatabase::new_in_memory().expect("open in-memory db");
            db.execute("CREATE TABLE t (a INT, \"on\" INT, \"from\" INT, \"set\" INT)").expect("t");
            db.execute("CREATE TABLE dos_t (id INT PRIMARY KEY)").expect("dos_t");
            for payload in [
                format!("SELECT 1{}", " + t.on".repeat(200_000)),
                format!("SELECT 1{}", " + t.from".repeat(200_000)),
                format!("SELECT 1{}", " + t.set".repeat(200_000)),
                format!("SELECT 1{}", " + t . on".repeat(50_000)),
                format!("SELECT 1{}", " + on".repeat(50_000)),
                format!("SELECT 1.{} + (", " + 1.".repeat(200_000)),
                format!("SELECT 1.{} UNION ALL SELECT (", " UNION ALL SELECT 1.".repeat(150_000)),
                format!("SELECT ARRAY[1]{}", "[1]".repeat(200_000)),
                format!("SELECT '{{}}'{}", " ? 'a'".repeat(200_000)),
                format!("SELECT 1{}", " IN (1)".repeat(200_000)),
                format!("SELECT 'a'{}", " LIKE 'a'".repeat(200_000)),
                format!("SELECT true{}", " IS TRUE".repeat(200_000)),
                format!("SELECT 1{}", " IS NULL".repeat(200_000)),
                format!("SELECT TIMESTAMP '2025-01-01 00:00:00'{}", " AT TIME ZONE 'UTC'".repeat(200_000)),
                format!("SELECT 1{}", " XOR 1".repeat(200_000)),
                format!("SELECT 'a'{}", " REGEXP 'a'".repeat(200_000)),
                format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(150_000)),
                format!("SELECT 1{}", " EXCEPT SELECT 1".repeat(50_000)),
                format!("SELECT 1{}", " INTERSECT SELECT 1".repeat(50_000)),
                format!("SELECT {} '1'", "INTERVAL ".repeat(200_000)),
                format!("SELECT 1::int{}", "[]".repeat(200_000)),
                format!("SELECT 1{} + (", " + t.on".repeat(200_000)),
                format!("SELECT 1 FROM dos_t{}", " CROSS JOIN dos_t".repeat(2_000)),
                format!("SELECT 1 FROM dos_t{}", ", dos_t".repeat(2_000)),
                format!("SELECT 1 FROM dos_t{}", " NATURAL JOIN dos_t".repeat(2_000)),
            ] {
                let err = db.query(&payload, &[]).expect_err("deep query payload must reject");
                assert_eq!(err.raised_sqlstate(), Some("54001"), "unexpected error: {err}");
            }
            for ddl in [
                format!("CREATE TABLE tc3 (a INT DEFAULT 1{})", " + t.on".repeat(50_000)),
                format!("CREATE TABLE tc3_chk (a INT CHECK (1{} > 0))", " + t.on".repeat(200_000)),
                format!("ALTER TABLE t ADD CONSTRAINT chk CHECK (1{} > 0)", " + 1".repeat(300)),
                format!("CREATE INDEX idx_deep_t ON t ((a{}))", " + 1".repeat(300)),
                format!("DO $$ {} NULL; {} $$", "BEGIN ".repeat(500), "END; ".repeat(500)),
                format!(
                    "CREATE FUNCTION fn_deep() RETURNS VOID LANGUAGE sql AS $$ CREATE TABLE fd (a INT DEFAULT 1{}) $$",
                    " + 1".repeat(500)
                ),
            ] {
                let err = db.execute(&ddl).expect_err("deep DDL/DO payload must reject");
                assert_eq!(err.raised_sqlstate(), Some("54001"), "unexpected DDL error: {err}");
            }
        })
        .expect("spawn 2MiB adversarial thread");
    handle.join().expect("2MiB adversarial thread must not overflow stack");
}

#[test]
fn p3_t3_05_positive_controls_survive_2mib_stack() {
    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let db = EmbeddedDatabase::new_in_memory().expect("open in-memory db");
            db.execute("CREATE TABLE t (a INT, \"on\" INT, \"from\" INT, \"set\" INT)").expect("t");
            db.execute("CREATE TABLE u (id INT, b INT)").expect("u");
            db.execute("INSERT INTO t (a, \"on\", \"from\", \"set\") VALUES (1, 10, 20, 30)").expect("seed t");
            db.execute("INSERT INTO u (id, b) VALUES (1, 99)").expect("seed u");
            db.execute("CREATE TABLE t_ins (a INT, b INT)").expect("t_ins");

            let arr_1500 = (1..=1500).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
            assert_eq!(db.query(&format!("SELECT ARRAY[{arr_1500}]"), &[]).expect("P1").len(), 1);
            assert_eq!(db.query(&format!("SELECT 1 WHERE 1 IN ({arr_1500})"), &[]).expect("P2").len(), 1);
            let in_20k = (1..=20_000).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
            assert_eq!(db.query(&format!("SELECT 1 WHERE 1 IN ({in_20k})"), &[]).expect("P2b").len(), 1);

            let cols_200 = (1..=200).map(|i| format!("a + {i}")).collect::<Vec<_>>().join(", ");
            assert_eq!(db.query(&format!("SELECT {cols_200} FROM t"), &[]).expect("P4").len(), 1);
            let rows_300 = vec!["(1, 2)"; 300].join(", ");
            assert_eq!(db.execute(&format!("INSERT INTO t_ins VALUES {rows_300}")).expect("P5"), 300);

            assert_eq!(db.query(&format!("SELECT {}1{}", "(".repeat(32), ")".repeat(32)), &[]).expect("P6").len(), 1);
            assert_eq!(db.query("SELECT t.on, t.from, t.set FROM t", &[]).expect("P7").len(), 1);
            assert_eq!(db.query("SELECT t.*, u.* FROM t, u", &[]).expect("P7b").len(), 1);
            assert_eq!(db.query("SELECT t.*, u.* FROM t JOIN u ON t.a = u.id", &[]).expect("P7c").len(), 1);
            let mut join_10 = String::from("SELECT t.a FROM t");
            for i in 1..=10 {
                use std::fmt::Write;
                let _ = write!(join_10, " JOIN u u{i} ON t.a = u{i}.id");
            }
            assert_eq!(db.query(&join_10, &[]).expect("join10").len(), 1);
            assert_eq!(db.query("SELECT 1 WHERE 1 BETWEEN 0 AND 2", &[]).expect("P8").len(), 1);
            assert_eq!(db.query(&format!("SELECT E'foo\\'{}'", " + (1)".repeat(2000)), &[]).expect("P9").len(), 1);
            assert_eq!(db.query(&format!("SELECT '{}'", " + t.on".repeat(50_000)), &[]).expect("P10").len(), 1);
            assert_eq!(db.query(&format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(20)), &[]).expect("UNION20").len(), 21);
        })
        .expect("spawn 2MiB positive-control thread");
    handle.join().expect("2MiB positive-control thread must not overflow stack");
}

fn assert_2mib_dos_t_54001(queries: Vec<String>) {
    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            let db = EmbeddedDatabase::new_in_memory().expect("open in-memory db");
            db.execute("CREATE TABLE dos_t (id INT PRIMARY KEY)").expect("dos_t");
            for sql in queries {
                let err = db.query(&sql, &[]).expect_err("deep dos_t query must reject 54001");
                assert_eq!(err.raised_sqlstate(), Some("54001"), "unexpected error: {err}");
            }
            assert_eq!(db.query("SELECT 1", &[]).expect("db alive").len(), 1);
        })
        .expect("spawn 2MiB dos_t thread");
    handle.join().expect("2MiB dos_t thread must not overflow stack");
}

#[test]
fn p3_t3_05_existing_table_join_chains_reject_54001_on_2mib_stack() {
    use std::fmt::Write;
    let derived_200 = format!("(SELECT 1 FROM dos_t{})", ", dos_t".repeat(200));
    let mut derived_10 = format!("SELECT 1 FROM {derived_200} AS s0");
    for i in 1..=9 {
        let _ = write!(derived_10, ", {derived_200} AS s{i}");
    }
    assert_2mib_dos_t_54001(vec![
        format!("SELECT 1 FROM dos_t{}", " CROSS JOIN dos_t".repeat(65)),
        format!("SELECT 1 FROM dos_t{}", ", dos_t".repeat(65)),
        format!("SELECT 1 FROM dos_t{}", " CROSS JOIN dos_t".repeat(200)),
        format!("SELECT 1 FROM dos_t{}", " CROSS JOIN dos_t".repeat(255)),
        format!("SELECT 1 FROM dos_t{}", ", dos_t".repeat(200)),
        format!("SELECT 1 FROM dos_t{}", ", dos_t".repeat(255)),
        format!("SELECT 1 FROM dos_t{}", " NATURAL JOIN dos_t".repeat(255)),
        format!(
            "WITH j AS (SELECT 1 FROM dos_t{}) SELECT 1 FROM j{}",
            ", dos_t".repeat(200),
            ", j".repeat(200)
        ),
        derived_10,
    ]);
}

#[test]
fn p3_t3_05_existing_table_set_ops_reject_54001_on_2mib_stack() {
    assert_2mib_dos_t_54001(vec![
        format!("SELECT id FROM dos_t{}", " UNION ALL SELECT id FROM dos_t".repeat(65)),
        format!("SELECT id FROM dos_t{}", " UNION ALL SELECT id FROM dos_t".repeat(200)),
        format!("SELECT id FROM dos_t{}", " UNION ALL SELECT id FROM dos_t".repeat(255)),
        format!("SELECT id FROM dos_t{}", " EXCEPT SELECT id FROM dos_t".repeat(200)),
        format!("SELECT id FROM dos_t{}", " INTERSECT SELECT id FROM dos_t".repeat(200)),
    ]);
}

#[test]
fn p3_t3_05_within_cap_joins_unions_and_values_execute_on_2mib_stack() {
    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let db = EmbeddedDatabase::new_in_memory().expect("open in-memory db");
            db.execute("CREATE TABLE dos_t (id INT PRIMARY KEY)").expect("dos_t");
            for sql in [
                format!("SELECT 1 FROM dos_t{}", " CROSS JOIN dos_t".repeat(32)),
                format!("SELECT 1 FROM dos_t{}", ", dos_t".repeat(32)),
                format!("SELECT 1 FROM dos_t{}", " NATURAL JOIN dos_t".repeat(32)),
                format!("SELECT id FROM dos_t{}", " UNION ALL SELECT id FROM dos_t".repeat(32)),
                format!("SELECT 1 FROM dos_t{}", " CROSS JOIN dos_t".repeat(63)),
                format!("SELECT 1 FROM dos_t{}", ", dos_t".repeat(63)),
                format!("SELECT 1 FROM dos_t{}", " NATURAL JOIN dos_t".repeat(63)),
                format!("SELECT id FROM dos_t{}", " UNION ALL SELECT id FROM dos_t".repeat(64)),
                format!(
                    "WITH j AS (SELECT 1 FROM dos_t{}) SELECT 1 FROM j{}",
                    ", dos_t".repeat(16),
                    ", j".repeat(16)
                ),
            ] {
                let rows = db.query(&sql, &[]).expect("within-cap query must succeed on 2MiB stack");
                assert_eq!(rows.len(), 0, "empty dos_t query must return 0 rows");
            }
            let values_500 = (1..=500).map(|i| format!("({i})")).collect::<Vec<_>>().join(", ");
            let rows = db
                .query(&format!("SELECT * FROM (VALUES {values_500}) AS v"), &[])
                .expect("VALUES x 500 must succeed via balanced tree");
            assert_eq!(rows.len(), 500);
        })
        .expect("spawn 2MiB within-cap thread");
    handle.join().expect("2MiB within-cap thread must not overflow stack");
}

#[test]
fn p3_t3_05_deep_logical_and_physical_plans_drop_safely_on_2mib_stack() {
    use heliosdb_nano::optimizer::planner::PhysicalPlan;
    use heliosdb_nano::sql::{iterative_drop_logical_plan, JoinType, LogicalPlan, SafeLogicalPlan};
    use heliosdb_nano::{Column, DataType, Schema};
    use std::sync::Arc;

    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let schema = Arc::new(Schema::new(vec![Column::new("id", DataType::Int4)]));
            let scan = || LogicalPlan::Scan {
                table_name: "dos_t".to_string(),
                alias: None,
                schema: Arc::clone(&schema),
                projection: None,
                as_of: None,
            };
            let mut join_plan = scan();
            for _ in 0..2_000 {
                join_plan = LogicalPlan::Join {
                    left: Box::new(join_plan),
                    right: Box::new(scan()),
                    join_type: JoinType::Cross,
                    on: None,
                    lateral: false,
                };
            }
            drop(SafeLogicalPlan::new(join_plan));

            let mut union_plan = scan();
            for _ in 0..2_000 {
                union_plan = LogicalPlan::Union {
                    left: Box::new(union_plan),
                    right: Box::new(scan()),
                    all: true,
                };
            }
            iterative_drop_logical_plan(&mut union_plan);

            let pscan = || PhysicalPlan::TableScan {
                table_name: "dos_t".to_string(),
                schema: Arc::clone(&schema),
                projection: None,
                as_of: None,
            };
            let mut pjoin = pscan();
            for _ in 0..2_000 {
                pjoin = PhysicalPlan::HashJoin {
                    left: Box::new(pjoin),
                    right: Box::new(pscan()),
                    join_type: JoinType::Cross,
                    on: None,
                };
            }
            drop(pjoin);
        })
        .expect("spawn 2MiB plan-drop thread");
    handle.join().expect("2MiB plan-drop thread must not overflow stack");
}

#[test]
fn p3_t3_05_as_of_timestamp_expr_drops_safely_on_2mib_stack() {
    use heliosdb_nano::optimizer::planner::PhysicalPlan;
    use heliosdb_nano::sql::logical_plan::{AsOfClause, UnaryOperator};
    use heliosdb_nano::sql::{LogicalExpr, LogicalPlan, SafeLogicalPlan};
    use heliosdb_nano::{Column, DataType, Schema, Value};
    use std::sync::Arc;

    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let deep_as_of = || {
                let mut expr = LogicalExpr::Literal(Value::Int4(1));
                for _ in 0..2_000 {
                    expr = LogicalExpr::UnaryExpr {
                        op: UnaryOperator::Plus,
                        expr: Box::new(expr),
                    };
                }
                AsOfClause::TimestampExpr(Box::new(expr))
            };
            let schema = Arc::new(Schema::new(vec![Column::new("id", DataType::Int4)]));
            drop(SafeLogicalPlan::new(LogicalPlan::Scan {
                table_name: "dos_t".to_string(),
                alias: None,
                schema: Arc::clone(&schema),
                projection: None,
                as_of: Some(deep_as_of()),
            }));
            drop(SafeLogicalPlan::new(LogicalPlan::FilteredScan {
                table_name: "dos_t".to_string(),
                alias: None,
                schema: Arc::clone(&schema),
                projection: None,
                predicate: None,
                as_of: Some(deep_as_of()),
            }));
            drop(SafeLogicalPlan::new(LogicalPlan::CreateBranch {
                branch_name: "b".to_string(),
                if_not_exists: true,
                parent: None,
                as_of: deep_as_of(),
                options: Vec::new(),
            }));
            drop(PhysicalPlan::Limit {
                input: Box::new(PhysicalPlan::TableScan {
                    table_name: "dos_t".to_string(),
                    schema,
                    projection: None,
                    as_of: Some(deep_as_of()),
                }),
                limit: 1,
                offset: 0,
            });
        })
        .expect("spawn 2MiB as_of drop thread");
    handle.join().expect("2MiB as_of drop thread must not overflow stack");
}
