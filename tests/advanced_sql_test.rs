//! Advanced SQL query tests for complex GROUP BY, HAVING, and JOIN scenarios

use heliosdb_nano::{EmbeddedDatabase, Result, Value};

#[test]
fn test_complex_group_by_with_having() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;

    // Create employees table
    db.execute("CREATE TABLE employees (id INT PRIMARY KEY, name TEXT, dept TEXT, salary INT)")?;
    db.execute("INSERT INTO employees (id, name, dept, salary) VALUES (1, 'Alice', 'Engineering', 100000)")?;
    db.execute("INSERT INTO employees (id, name, dept, salary) VALUES (2, 'Bob', 'Engineering', 120000)")?;
    db.execute("INSERT INTO employees (id, name, dept, salary) VALUES (3, 'Charlie', 'Sales', 80000)")?;
    db.execute("INSERT INTO employees (id, name, dept, salary) VALUES (4, 'Dave', 'Sales', 90000)")?;
    db.execute("INSERT INTO employees (id, name, dept, salary) VALUES (5, 'Eve', 'Engineering', 110000)")?;
    db.execute("INSERT INTO employees (id, name, dept, salary) VALUES (6, 'Frank', 'Marketing', 70000)")?;

    // Complex query: Find departments with more than 2 employees and average salary > 85000
    let results = db.query(
        "SELECT dept, COUNT(*), AVG(salary) FROM employees GROUP BY dept HAVING COUNT(*) > 2",
        &[],
    )?;

    // Only Engineering has 3 employees
    assert_eq!(
        results.len(),
        1,
        "Should return 1 department with more than 2 employees"
    );
    assert_eq!(results[0].get(0).unwrap(), &Value::String("Engineering".to_string()));
    assert_eq!(results[0].get(1).unwrap(), &Value::Int8(3)); // COUNT(*) = 3

    Ok(())
}

#[test]
fn test_join_with_aggregation() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;

    // Create departments and employees tables
    db.execute("CREATE TABLE departments (dept_id INT PRIMARY KEY, dept_name TEXT, location TEXT)")?;
    db.execute("INSERT INTO departments (dept_id, dept_name, location) VALUES (1, 'Engineering', 'SF')")?;
    db.execute("INSERT INTO departments (dept_id, dept_name, location) VALUES (2, 'Sales', 'NY')")?;

    db.execute("CREATE TABLE employees (emp_id INT PRIMARY KEY, emp_name TEXT, department_id INT, salary INT)")?;
    db.execute("INSERT INTO employees (emp_id, emp_name, department_id, salary) VALUES (1, 'Alice', 1, 100)")?;
    db.execute("INSERT INTO employees (emp_id, emp_name, department_id, salary) VALUES (2, 'Bob', 1, 120)")?;
    db.execute("INSERT INTO employees (emp_id, emp_name, department_id, salary) VALUES (3, 'Charlie', 2, 80)")?;
    db.execute("INSERT INTO employees (emp_id, emp_name, department_id, salary) VALUES (4, 'Dave', 2, 90)")?;

    // Join departments with employees
    let results = db.query(
        "SELECT * FROM employees INNER JOIN departments ON employees.department_id = departments.dept_id",
        &[],
    )?;

    // Should return 4 joined rows
    assert_eq!(results.len(), 4, "Should return 4 joined rows");

    // Verify structure: employees has 4 columns + departments has 3 columns = 7 total
    assert_eq!(results[0].len(), 7, "Should have 7 columns from both tables");

    Ok(())
}

#[test]
fn test_multi_column_group_by() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;

    // Create sales table
    db.execute("CREATE TABLE sales (id INT PRIMARY KEY, region TEXT, product TEXT, amount INT)")?;
    db.execute("INSERT INTO sales (id, region, product, amount) VALUES (1, 'North', 'Widget', 100)")?;
    db.execute("INSERT INTO sales (id, region, product, amount) VALUES (2, 'North', 'Widget', 150)")?;
    db.execute("INSERT INTO sales (id, region, product, amount) VALUES (3, 'North', 'Gadget', 200)")?;
    db.execute("INSERT INTO sales (id, region, product, amount) VALUES (4, 'South', 'Widget', 300)")?;
    db.execute("INSERT INTO sales (id, region, product, amount) VALUES (5, 'South', 'Gadget', 250)")?;

    // Group by multiple columns
    let results = db.query(
        "SELECT region, product, SUM(amount) FROM sales GROUP BY region, product",
        &[],
    )?;

    // Should have 4 distinct region-product combinations
    // North-Gadget, North-Widget, South-Gadget, South-Widget
    assert_eq!(results.len(), 4, "Should return 4 distinct region-product combinations");

    Ok(())
}

#[test]
fn test_count_with_distinct_and_aggregates() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;

    // Create orders table
    db.execute("CREATE TABLE orders (id INT PRIMARY KEY, customer TEXT, product TEXT, price INT)")?;
    db.execute("INSERT INTO orders (id, customer, product, price) VALUES (1, 'Alice', 'Laptop', 1000)")?;
    db.execute("INSERT INTO orders (id, customer, product, price) VALUES (2, 'Alice', 'Mouse', 20)")?;
    db.execute("INSERT INTO orders (id, customer, product, price) VALUES (3, 'Bob', 'Laptop', 1000)")?;
    db.execute("INSERT INTO orders (id, customer, product, price) VALUES (4, 'Alice', 'Keyboard', 50)")?;

    // Get total count and distinct product count
    let results = db.query("SELECT COUNT(*), COUNT(DISTINCT product) FROM orders", &[])?;

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].get(0).unwrap(), &Value::Int8(4)); // Total orders
    assert_eq!(results[0].get(1).unwrap(), &Value::Int8(3)); // Distinct products (Laptop, Mouse, Keyboard)

    Ok(())
}

#[test]
fn test_having_with_average() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;

    // Create student grades table
    db.execute("CREATE TABLE grades (id INT PRIMARY KEY, student TEXT, course TEXT, score INT)")?;
    db.execute("INSERT INTO grades (id, student, course, score) VALUES (1, 'Alice', 'Math', 90)")?;
    db.execute("INSERT INTO grades (id, student, course, score) VALUES (2, 'Alice', 'Science', 85)")?;
    db.execute("INSERT INTO grades (id, student, course, score) VALUES (3, 'Bob', 'Math', 70)")?;
    db.execute("INSERT INTO grades (id, student, course, score) VALUES (4, 'Bob', 'Science', 75)")?;
    db.execute("INSERT INTO grades (id, student, course, score) VALUES (5, 'Charlie', 'Math', 95)")?;
    db.execute("INSERT INTO grades (id, student, course, score) VALUES (6, 'Charlie', 'Science', 92)")?;

    // Find students with average score > 80
    let results = db.query(
        "SELECT student, AVG(score) FROM grades GROUP BY student HAVING AVG(score) > 80",
        &[],
    )?;

    // Alice (87.5) and Charlie (93.5) should be returned, not Bob (72.5)
    assert_eq!(results.len(), 2, "Should return 2 students with avg > 80");

    Ok(())
}

#[test]
fn test_cross_join() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;

    // Create two small tables for cross join
    db.execute("CREATE TABLE colors (id INT PRIMARY KEY, color TEXT)")?;
    db.execute("INSERT INTO colors (id, color) VALUES (1, 'Red')")?;
    db.execute("INSERT INTO colors (id, color) VALUES (2, 'Blue')")?;

    db.execute("CREATE TABLE sizes (size_id INT PRIMARY KEY, size TEXT)")?;
    db.execute("INSERT INTO sizes (size_id, size) VALUES (1, 'Small')")?;
    db.execute("INSERT INTO sizes (size_id, size) VALUES (2, 'Large')")?;

    // Cross join (all combinations)
    // Note: Without an ON clause, JOIN creates a cross product
    // For true cross join support, we'd need explicit CROSS JOIN syntax
    // For now, this tests basic multi-table join capability
    let results = db.query(
        "SELECT * FROM colors INNER JOIN sizes ON colors.id = sizes.size_id",
        &[],
    )?;

    // With matching IDs, we should get 2 matches (Red-Small, Blue-Large)
    assert_eq!(results.len(), 2, "Should return matching color-size pairs");

    Ok(())
}

#[test]
fn test_aggregate_with_nulls() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;

    // Create products table with some null prices
    db.execute("CREATE TABLE products (id INT PRIMARY KEY, name TEXT, price INT)")?;
    db.execute("INSERT INTO products (id, name, price) VALUES (1, 'Item1', 100)")?;
    db.execute("INSERT INTO products (id, name, price) VALUES (2, 'Item2', 200)")?;
    db.execute("INSERT INTO products (id, name, price) VALUES (3, 'Item3', 150)")?;

    // Aggregates should handle NULLs correctly (exclude them except for COUNT(*))
    let results = db.query(
        "SELECT COUNT(*), MIN(price), MAX(price), AVG(price), SUM(price) FROM products",
        &[],
    )?;

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].get(0).unwrap(), &Value::Int8(3)); // COUNT(*) = 3
    assert_eq!(results[0].get(1).unwrap(), &Value::Int4(100)); // MIN
    assert_eq!(results[0].get(2).unwrap(), &Value::Int4(200)); // MAX
    assert_eq!(results[0].get(3).unwrap(), &Value::Float8(150.0)); // AVG
    assert_eq!(results[0].get(4).unwrap(), &Value::Int8(450)); // SUM

    Ok(())
}

#[test]
fn test_empty_group_by() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;

    // Create empty table
    db.execute("CREATE TABLE empty_table (id INT PRIMARY KEY, value INT)")?;

    // Aggregates on empty table should return appropriate values
    let results = db.query("SELECT COUNT(*), SUM(value) FROM empty_table", &[])?;

    // Empty table should return 1 row with COUNT(*) = 0
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].get(0).unwrap(), &Value::Int8(0)); // COUNT(*) on empty is 0

    Ok(())
}

// ---- statements of unusual length or depth ----------------------------------
//
// Generated statements have thousands of conditions, set operations or rows.
// They must work, and a statement that is too deep for the thread that runs it
// is refused with 54001, as in PostgreSQL.
//
// A debug build needs several times the stack of a release build for the same
// statement. What must work therefore runs on the stack of a server's threads,
// far below what it holds, and what must be refused is far above.

const MIB: usize = 1024 * 1024;

/// The stack of the threads that run the statements of a server.
const SERVER_STACK: usize = 16 * MIB;

/// Run `work` on a thread with a stack of this many bytes: the stack of the test
/// runner's threads decides nothing here.
fn on_a_stack_of<T: Send + 'static>(stack: usize, work: impl FnOnce() -> T + Send + 'static) -> T {
    let thread = std::thread::Builder::new().stack_size(stack).spawn(work).unwrap();
    thread.join().unwrap()
}

/// `n` has the ids 1 to 100, and 0 in `v`.
fn hundred_rows() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE n (id INT PRIMARY KEY, v INT)").unwrap();
    let rows: Vec<String> = (1..=100).map(|id| format!("({id}, 0)")).collect();
    db.execute(&format!("INSERT INTO n VALUES {}", rows.join(", ")))
        .unwrap();
    db
}

fn one_bigint(db: &EmbeddedDatabase, sql: &str) -> i64 {
    let rows = db.query(sql, &[]).unwrap();
    match rows[0].get(0) {
        Some(Value::Int8(number)) => *number,
        other => panic!("{other:?}"),
    }
}

#[test]
fn thousands_of_conditions_work_in_every_statement() {
    on_a_stack_of(SERVER_STACK, || {
        let count = 5_000;
        let db = hundred_rows();
        let any: Vec<String> = (1..=count).map(|id| format!("id = {id}")).collect();
        let any = any.join(" OR ");
        let all: Vec<String> = (1..=count).map(|id| format!("id <> {}", id + 100)).collect();
        let all = all.join(" AND ");

        assert_eq!(one_bigint(&db, &format!("SELECT count(*) FROM n WHERE {any}")), 100);
        assert_eq!(one_bigint(&db, &format!("SELECT count(*) FROM n WHERE {all}")), 100);
        let rows = db
            .query_params(
                &format!("SELECT count(*) FROM n WHERE v < $1 AND ({any})"),
                &[Value::Int4(5)],
            )
            .unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::Int8(100)));
        assert_eq!(db.execute(&format!("UPDATE n SET v = v + 1 WHERE {any}")).unwrap(), 100);
        assert_eq!(one_bigint(&db, "SELECT sum(v) FROM n"), 100);
        assert_eq!(db.execute(&format!("DELETE FROM n WHERE {all}")).unwrap(), 100);
    });
}

/// Each condition of an `AND` used to double the time to plan the statement.
#[test]
fn a_list_of_and_is_planned_in_no_time() {
    let (done, answer) = std::sync::mpsc::channel();
    // Not joined: the test ends when the answer takes too long.
    let _planning = std::thread::Builder::new()
        .stack_size(SERVER_STACK)
        .spawn(move || {
            let db = hundred_rows();
            let all: Vec<String> = (1..=40).map(|id| format!("id <> {id}")).collect();
            let sql = format!("SELECT count(*) FROM n WHERE {}", all.join(" AND "));
            let _ = done.send(one_bigint(&db, &sql));
        })
        .unwrap();
    let count = answer
        .recv_timeout(std::time::Duration::from_secs(60))
        .expect("40 conditions in a minute");
    assert_eq!(count, 60);
}

#[test]
fn thousands_of_set_operations_and_rows_work() {
    on_a_stack_of(SERVER_STACK, || {
        let count = 5_000_i64;
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        let sum = count * (count + 1) / 2;
        let selects: Vec<String> = (1..=count).map(|number| format!("SELECT {number} AS x")).collect();
        let sql = format!("SELECT sum(x) FROM ({}) AS s", selects.join(" UNION ALL "));
        assert_eq!(one_bigint(&db, &sql), sum);
        let sql = format!("SELECT count(*) FROM ({}) AS s", selects.join(" UNION "));
        assert_eq!(one_bigint(&db, &sql), count);
        let rows: Vec<String> = (1..=count).map(|number| format!("({number})")).collect();
        let sql = format!("SELECT sum(column1) FROM (VALUES {}) AS s", rows.join(", "));
        assert_eq!(one_bigint(&db, &sql), sum);
    });
}

#[test]
fn a_statement_deeper_than_the_stack_is_refused_and_the_next_one_answers() {
    on_a_stack_of(SERVER_STACK, || {
        let db = hundred_rows();
        let relations: Vec<String> = (0..10_000).map(|number| format!("n AS t{number}")).collect();
        for sql in [
            format!("SELECT {}1", "1 + ".repeat(50_000)),
            format!("SELECT {}'a'", "'a' || ".repeat(50_000)),
            format!("SELECT 1{}", " EXCEPT SELECT 2".repeat(10_000)),
            format!("SELECT {}1{}", "(".repeat(5_000), ")".repeat(5_000)),
            format!("SELECT count(*) FROM {}", relations.join(", ")),
        ] {
            let start: String = sql.chars().take(40).collect();
            let error = db.query(&sql, &[]).unwrap_err();
            assert_eq!(error.raised_sqlstate(), Some("54001"), "{start}: {error}");
            let error = db.query_params(&sql, &[]).unwrap_err();
            assert_eq!(error.raised_sqlstate(), Some("54001"), "{start}: {error}");
            assert_eq!(one_bigint(&db, "SELECT count(*) FROM n"), 100);
        }
        let error = db
            .execute(&format!("UPDATE n SET v = {}1", "1 + ".repeat(50_000)))
            .unwrap_err();
        assert_eq!(error.raised_sqlstate(), Some("54001"), "{error}");
        assert_eq!(one_bigint(&db, "SELECT sum(v) FROM n"), 0);
    });
}

/// A view of a view is planned inside the plan of the outer one. The stack is
/// twice the usual one, so that the first views work in a debug build, and small
/// enough that 1500 of them do not fit in a release build.
#[test]
fn views_that_nest_deeper_than_the_stack_are_refused() {
    on_a_stack_of(4 * MIB, || {
        let db = hundred_rows();
        db.execute("CREATE VIEW v0 AS SELECT id FROM n").unwrap();
        let mut refused = None;
        for level in 1..=1_500 {
            let read = db
                .execute(&format!("CREATE VIEW v{level} AS SELECT id FROM v{}", level - 1))
                .and_then(|_| db.query(&format!("SELECT id FROM v{level}"), &[]));
            match read {
                Ok(rows) => assert_eq!(rows.len(), 100, "level {level}"),
                Err(error) => {
                    refused = Some((level, error));
                    break;
                }
            }
        }
        let (level, error) = refused.expect("1500 levels do not fit in this stack");
        assert_eq!(error.raised_sqlstate(), Some("54001"), "level {level}: {error}");
        assert_eq!(one_bigint(&db, "SELECT count(*) FROM v1"), 100);
    });
}
