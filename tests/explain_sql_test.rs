//! Tests for SQL EXPLAIN and EXPLAIN ANALYZE statements

use heliosdb_nano::EmbeddedDatabase;

#[test]
fn test_explain_simple_select() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // Create a test table
    db.execute("CREATE TABLE users (id INT4, name TEXT)").unwrap();
    db.execute("INSERT INTO users VALUES (1, 'Alice'), (2, 'Bob')").unwrap();

    // Test EXPLAIN
    let result = db.query("EXPLAIN SELECT * FROM users", &[]).unwrap();

    // Should return rows with the query plan
    assert!(!result.is_empty(), "EXPLAIN should return plan rows");

    // Check that it contains expected output
    let plan_text: String = result
        .iter()
        .map(|row| match &row.values[0] {
            heliosdb_nano::Value::String(s) => s.clone(),
            _ => String::new(),
        })
        .collect::<Vec<_>>()
        .join("\n");

    println!("EXPLAIN output:\n{}", plan_text);
    assert!(plan_text.contains("Scan"), "Plan should contain Scan operator");
}

#[test]
fn test_explain_analyze_select() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // Create a test table
    db.execute("CREATE TABLE products (id INT4, name TEXT, price FLOAT8)")
        .unwrap();
    db.execute("INSERT INTO products VALUES (1, 'Widget', 9.99), (2, 'Gadget', 19.99)")
        .unwrap();

    // Test EXPLAIN ANALYZE
    let result = db
        .query("EXPLAIN ANALYZE SELECT * FROM products WHERE price > 10", &[])
        .unwrap();

    // Should return rows with the query plan and statistics
    assert!(!result.is_empty(), "EXPLAIN ANALYZE should return plan rows");

    // Check that it contains expected output
    let plan_text: String = result
        .iter()
        .map(|row| match &row.values[0] {
            heliosdb_nano::Value::String(s) => s.clone(),
            _ => String::new(),
        })
        .collect::<Vec<_>>()
        .join("\n");

    println!("EXPLAIN ANALYZE output:\n{}", plan_text);

    // EXPLAIN ANALYZE should execute the query and show stats
    assert!(
        plan_text.contains("EXPLAIN ANALYZE") || plan_text.contains("Execution"),
        "Plan should indicate ANALYZE mode"
    );
}

#[test]
fn test_explain_insert() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // Create a test table
    db.execute("CREATE TABLE logs (id INT4, message TEXT)").unwrap();

    // Test EXPLAIN for INSERT
    let result = db.query("EXPLAIN INSERT INTO logs VALUES (1, 'test')", &[]).unwrap();

    // Should return rows with the query plan
    assert!(!result.is_empty(), "EXPLAIN should return plan rows for INSERT");

    // Check that it contains expected output
    let plan_text: String = result
        .iter()
        .map(|row| match &row.values[0] {
            heliosdb_nano::Value::String(s) => s.clone(),
            _ => String::new(),
        })
        .collect::<Vec<_>>()
        .join("\n");

    println!("EXPLAIN INSERT output:\n{}", plan_text);
    assert!(plan_text.contains("Insert"), "Plan should contain Insert operator");
}

#[test]
fn test_explain_with_filter() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    db.execute("CREATE TABLE orders (id INT4, customer_id INT4, total FLOAT8)")
        .unwrap();
    db.execute("INSERT INTO orders VALUES (1, 100, 50.0), (2, 101, 75.0), (3, 100, 25.0)")
        .unwrap();

    // Test EXPLAIN for filtered SELECT
    let result = db
        .query("EXPLAIN SELECT * FROM orders WHERE customer_id = 100", &[])
        .unwrap();

    assert!(!result.is_empty(), "EXPLAIN should return plan rows");

    let plan_text: String = result
        .iter()
        .map(|row| match &row.values[0] {
            heliosdb_nano::Value::String(s) => s.clone(),
            _ => String::new(),
        })
        .collect::<Vec<_>>()
        .join("\n");

    println!("EXPLAIN with filter:\n{}", plan_text);

    // Should show either Filter or predicate info
    assert!(
        plan_text.contains("Filter") || plan_text.contains("predicate") || plan_text.contains("Scan"),
        "Plan should contain filtering information"
    );
}

/// Run `work` with the stack that the threads of a server have.
fn on_a_server_stack(work: impl FnOnce() + Send + 'static) {
    let thread = std::thread::Builder::new().stack_size(16 * 1024 * 1024).spawn(work);
    thread.unwrap().join().unwrap();
}

/// The estimate of a join is a tenth of the product of both sides. With ten
/// relations it no longer fits a machine word, and EXPLAIN failed.
#[test]
fn test_explain_join_of_many_relations() {
    on_a_server_stack(|| {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE users (id INT4, name TEXT)").unwrap();
        let relations: Vec<String> = (0..12).map(|number| format!("users AS u{number}")).collect();
        let sql = format!("EXPLAIN SELECT count(*) FROM {}", relations.join(", "));
        let plan = db.query(&sql, &[]).unwrap();
        let joins = plan
            .iter()
            .filter(|row| matches!(&row.values[0], heliosdb_nano::Value::String(line) if line.contains("→") && line.contains("Join")))
            .count();
        assert_eq!(joins, 11, "{plan:?}");
    });
}

/// EXPLAIN of a deep statement shows it or refuses it (54001), in every format,
/// and the next statement is answered.
#[test]
fn test_explain_of_a_deep_statement() {
    on_a_server_stack(|| {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        for count in [100, 1_000, 10_000] {
            let deep = format!("SELECT 1{}", " EXCEPT SELECT 2".repeat(count));
            for format in ["TEXT", "JSON", "YAML"] {
                match db.query(&format!("EXPLAIN (FORMAT {format}) {deep}"), &[]) {
                    Ok(plan) => assert!(!plan.is_empty(), "{format} {count}"),
                    Err(error) => {
                        assert!(count > 100, "{format} {count}: {error}");
                        assert_eq!(error.raised_sqlstate(), Some("54001"), "{format} {count}: {error}");
                    }
                }
            }
        }
        assert_eq!(db.query("SELECT 1", &[]).unwrap().len(), 1);
    });
}
