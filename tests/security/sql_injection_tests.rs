//! SQL Injection Security Tests
//!
//! Tests to verify that the SQL parser and executor are resistant to
//! common SQL injection attack patterns.

use heliosdb_nano::{EmbeddedDatabase, Value};

#[test]
fn test_sql_injection_classic_attack() {
    // Classic SQL injection: ' OR '1'='1
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE users (id INT, username TEXT, password TEXT)")
        .expect("Failed to create table");

    db.execute("INSERT INTO users (id, username, password) VALUES (1, 'admin', 'secret')")
        .expect("Failed to insert data");

    // Attempt SQL injection in WHERE clause via parameterized binding
    let malicious_input = "' OR '1'='1";
    let results = db
        .query_params(
            "SELECT * FROM users WHERE username = $1",
            &[Value::String(malicious_input.to_string())],
        )
        .expect("Parameterized query should execute cleanly without SQL syntax error");

    assert!(
        results.is_empty(),
        "SQL injection attack succeeded! Found {} rows when expecting 0",
        results.len()
    );
}

#[test]
fn test_sql_injection_union_based() {
    // Union-based SQL injection
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE users (id INT, username TEXT)")
        .expect("Failed to create users table");
    db.execute("CREATE TABLE passwords (id INT, password TEXT)")
        .expect("Failed to create passwords table");

    db.execute("INSERT INTO users (id, username) VALUES (1, 'alice')")
        .expect("Failed to insert user");
    db.execute("INSERT INTO passwords (id, password) VALUES (1, 'super_secret')")
        .expect("Failed to insert password");

    // Attempt UNION injection via parameterized binding: must succeed cleanly with 0 rows
    // and never leak rows from `passwords` or rely on an unclosed-quote syntax error.
    let malicious_input = "x' UNION SELECT id, password FROM passwords --";
    let rows = db
        .query_params(
            "SELECT id, username FROM users WHERE username = $1",
            &[Value::String(malicious_input.to_string())],
        )
        .expect("Parameterized UNION injection attempt should execute safely");

    assert!(
        rows.is_empty(),
        "UNION injection attack leaked {} rows!",
        rows.len()
    );

    // Also verify unparameterized stacked-query injection is rejected cleanly.
    let stacked = db.query("SELECT id, username FROM users WHERE id = 1; DROP TABLE users; --", &[]);
    assert!(
        stacked.is_err(),
        "Unparameterized stacked query must be rejected"
    );
    let intact = db
        .query("SELECT id, username FROM users", &[])
        .expect("users table should still exist");
    assert_eq!(intact.len(), 1);
}

#[test]
fn test_sql_injection_comment_injection() {
    // Comment-based injection to bypass authentication
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE users (id INT, username TEXT, password TEXT)")
        .expect("Failed to create table");

    db.execute("INSERT INTO users (id, username, password) VALUES (1, 'admin', 'secret')")
        .expect("Failed to insert data");

    // Attempt to use comments to bypass password check via parameterized binding
    let malicious_input = "admin' --";
    let results = db
        .query_params(
            "SELECT * FROM users WHERE username = $1 AND password = $2",
            &[
                Value::String(malicious_input.to_string()),
                Value::String("wrong".to_string()),
            ],
        )
        .expect("Parameterized query should execute cleanly");

    assert!(
        results.is_empty(),
        "Comment injection attack succeeded! Returned {} rows",
        results.len()
    );
}

#[test]
fn test_sql_injection_stacked_queries() {
    // Stacked queries injection
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE users (id INT, username TEXT)")
        .expect("Failed to create table");

    db.execute("INSERT INTO users (id, username) VALUES (1, 'alice')")
        .expect("Failed to insert data");

    // Attempt to stack malicious query
    let malicious_input = "1; DROP TABLE users; --";
    let result = db.query(
        &format!("SELECT * FROM users WHERE id = {}", malicious_input),
        &[],
    );

    assert!(result.is_err(), "Stacked query injection must be rejected");

    // Verify table still exists
    let verify = db
        .query("SELECT * FROM users", &[])
        .expect("Table was dropped! Stacked query injection succeeded!");
    assert_eq!(verify.len(), 1);
}

#[test]
fn test_sql_injection_time_based_blind() {
    // Time-based blind SQL injection (should not be possible)
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE users (id INT, username TEXT)")
        .expect("Failed to create table");
    db.execute("INSERT INTO users (id, username) VALUES (1, 'alice')")
        .expect("Failed to insert data");

    // Attempt time-based injection (PostgreSQL SLEEP equivalent)
    let malicious_input = "1' AND (SELECT CASE WHEN (1=1) THEN pg_sleep(5) ELSE pg_sleep(0) END) --";

    let start = std::time::Instant::now();
    let results = db
        .query_params(
            "SELECT * FROM users WHERE username = $1",
            &[Value::String(malicious_input.to_string())],
        )
        .expect("Parameterized query should execute cleanly");
    let elapsed = start.elapsed();

    // Query should not cause significant delay (< 1 second)
    assert!(
        elapsed.as_secs() < 1,
        "Time-based SQL injection may have succeeded (took {:?})",
        elapsed
    );
    assert!(results.is_empty(), "Time-based injection returned results");
}

#[test]
fn test_sql_injection_boolean_based_blind() {
    // Boolean-based blind SQL injection
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE users (id INT, username TEXT, password TEXT)")
        .expect("Failed to create table");

    db.execute("INSERT INTO users (id, username, password) VALUES (1, 'admin', 'secret')")
        .expect("Failed to insert data");

    // Attempt boolean-based blind injection via parameterized binding
    let malicious_input = "admin' AND '1'='1";
    let r1 = db
        .query_params(
            "SELECT * FROM users WHERE username = $1",
            &[Value::String(malicious_input.to_string())],
        )
        .expect("Parameterized query 1 should execute cleanly");

    let malicious_input2 = "admin' AND '1'='2";
    let r2 = db
        .query_params(
            "SELECT * FROM users WHERE username = $1",
            &[Value::String(malicious_input2.to_string())],
        )
        .expect("Parameterized query 2 should execute cleanly");

    assert!(
        r1.is_empty() && r2.is_empty(),
        "Boolean-based blind injection may have succeeded: r1={}, r2={}",
        r1.len(),
        r2.len()
    );
}

#[test]
fn test_sql_injection_hex_encoding() {
    // Hex encoding injection attempt
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE users (id INT, username TEXT)")
        .expect("Failed to create table");

    // Attempt hex-encoded injection
    let malicious_input = "0x61646d696e"; // 'admin' in hex
    let result = db.query(
        &format!("SELECT * FROM users WHERE username = {}", malicious_input),
        &[],
    );

    // Should fail or return empty
    match result {
        Ok(results) => assert!(results.is_empty(), "Hex encoding injection succeeded"),
        Err(e) => println!("Hex encoding injection rejected: {}", e),
    }
}

#[test]
fn test_sql_injection_null_byte() {
    // Null byte injection against a populated table (including 'admin' to catch C-string truncation)
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE users (id INT, username TEXT)")
        .expect("Failed to create table");
    db.execute("INSERT INTO users (id, username) VALUES (1, 'alice'), (2, 'admin')")
        .expect("Failed to insert data");

    // 1. Parameterized null-byte injection must not interpret OR '1'='1' or truncate at '\0'
    for payload in ["admin\0' OR '1'='1", "admin\0"] {
        let param_results = db
            .query_params(
                "SELECT * FROM users WHERE username = $1",
                &[Value::String(payload.to_string())],
            )
            .expect("Parameterized query should execute cleanly");
        assert!(
            param_results.is_empty(),
            "Parameterized null byte injection matched {} rows for payload {:?}",
            param_results.len(),
            payload
        );
    }

    // 2. Stacked query containing a null byte must be rejected without dropping the table
    let stacked = db.query("SELECT * FROM users WHERE username = 'admin\0'; DROP TABLE users; --", &[]);
    assert!(stacked.is_err(), "Stacked query with null byte must be rejected");
    let intact = db.query("SELECT * FROM users", &[]).expect("users table should still exist");
    assert_eq!(intact.len(), 2);
}

#[test]
fn test_sql_injection_unicode_bypass() {
    // Unicode bypass attempts
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE users (id INT, username TEXT)")
        .expect("Failed to create table");
    db.execute("INSERT INTO users (id, username) VALUES (1, 'alice')")
        .expect("Failed to insert data");

    // Attempt Unicode variations of SQL keywords
    let malicious_inputs = vec![
        "1' ＵＮＩＯＮ ＳＥＬＥＣＴ 1 --", // Fullwidth characters
        "1' %55NION %53ELECT 1 --",       // URL encoded
    ];

    for malicious_input in malicious_inputs {
        let results = db
            .query_params(
                "SELECT * FROM users WHERE username = $1",
                &[Value::String(malicious_input.to_string())],
            )
            .expect("Parameterized query should execute cleanly");

        assert!(
            results.is_empty(),
            "Unicode bypass injection succeeded with: {malicious_input}"
        );
    }
}

#[test]
fn test_parameterized_queries_safe() {
    // Verify that proper parameterized queries work safely
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE users (id INT, username TEXT)")
        .expect("Failed to create table");

    db.execute("INSERT INTO users (id, username) VALUES (1, 'alice')")
        .expect("Failed to insert data");

    // Even with malicious input, literal values in SQL are safe
    // because sqlparser treats them as string literals
    let safe_query = "SELECT * FROM users WHERE username = 'alice'";
    let result = db.query(safe_query, &[]);

    assert!(result.is_ok(), "Safe query should work");
    let results = result.expect("Failed to execute safe query");
    assert_eq!(results.len(), 1, "Should return exactly 1 row");
}

#[test]
fn test_sql_injection_case_manipulation() {
    // Case manipulation to bypass filters
    let db = EmbeddedDatabase::new_in_memory()
        .expect("Failed to create in-memory database");

    db.execute("CREATE TABLE users (id INT, username TEXT)")
        .expect("Failed to create table");
    db.execute("INSERT INTO users (id, username) VALUES (1, 'alice')")
        .expect("Failed to insert data");

    let malicious_inputs = vec![
        "1' uNiOn SeLeCt 1 --",
        "1' UnIoN sElEcT 1 --",
        "1' UNION SELECT 1 --",
    ];

    for malicious_input in malicious_inputs {
        let results = db
            .query_params(
                "SELECT * FROM users WHERE username = $1",
                &[Value::String(malicious_input.to_string())],
            )
            .expect("Parameterized query should execute cleanly");

        assert!(
            results.is_empty(),
            "Case manipulation injection succeeded: {malicious_input}"
        );
    }
}
