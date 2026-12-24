//! The MySQL error numbers of partitioning statements: a MySQL-style partition
//! list is refused as "not supported yet", a row without a partition and a row
//! outside its partition's bound have MySQL's own numbers.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use super::handler::map_error_code;
use super::translator::translate;
use crate::EmbeddedDatabase;

fn code(db: &EmbeddedDatabase, sql: &str) -> (u16, &'static str) {
    let message = db.execute(&translate(sql)).expect_err(sql).to_string();
    map_error_code(&message)
}

#[test]
fn a_mysql_style_partition_list_creates_partitions_and_routes() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for (sql, tbl, ins, check) in [
        (
            "CREATE TABLE my_r (d INT) PARTITION BY RANGE (d) (PARTITION my_r_p0 VALUES LESS THAN (10), PARTITION my_r_p1 VALUES LESS THAN MAXVALUE)",
            "my_r",
            "INSERT INTO my_r VALUES (5), (20)",
            "SELECT d FROM my_r_p0",
        ),
        (
            "CREATE TABLE my_h (d INT) PARTITION BY HASH (d) PARTITIONS 4",
            "my_h",
            "INSERT INTO my_h VALUES (1), (2), (3), (4)",
            "SELECT d FROM my_h",
        ),
        (
            "CREATE TABLE my_l (d INT) PARTITION BY LIST (d) (PARTITION my_l_p0 VALUES IN (1, 2))",
            "my_l",
            "INSERT INTO my_l VALUES (1), (2)",
            "SELECT d FROM my_l_p0",
        ),
    ] {
        db.execute(&translate(sql)).expect(sql);
        db.execute(&translate(ins)).expect(ins);
        assert!(!db.query(&translate(check), &[]).unwrap().is_empty(), "{tbl}: {check}");
    }
}

#[test]
fn rows_without_a_partition_and_outside_a_bound_have_mysql_numbers() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE m (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE plain (id INT)").unwrap();
    // ER_NO_PARTITION_FOR_GIVEN_VALUE
    assert_eq!(code(&db, "INSERT INTO m VALUES (50, 'x')"), (1526, "HY000"));
    // ER_CHECK_CONSTRAINT_VIOLATED
    assert_eq!(code(&db, "INSERT INTO m_1 VALUES (50, 'x')"), (3819, "HY000"));
    // ER_PARTITION_MGMT_ON_NONPARTITIONED
    assert_eq!(
        code(&db, "CREATE TABLE p_1 PARTITION OF plain FOR VALUES FROM (0) TO (1)"),
        (1505, "HY000")
    );
    // ER_NOT_SUPPORTED_YET
    assert_eq!(code(&db, "CREATE UNIQUE INDEX m_v ON m (v)"), (1235, "0A000"));
}
