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
    // Overlapping partition bounds (42P17) -> ER_PARTITION_WRONG_VALUES_ERROR
    assert_eq!(
        code(&db, "CREATE TABLE m_ov PARTITION OF m FOR VALUES FROM (5) TO (15)"),
        (1480, "HY000")
    );
}

#[test]
fn partition_and_community_errors_do_not_degrade_to_unknown() {
    use super::handler::{map_error_code, map_error_code_with_sqlstate};

    assert_eq!(
        map_error_code("another placement command is already running on \"t\""),
        (1205, "55006")
    );
    assert_eq!(
        map_error_code("REBALANCE PARTITIONS is already running on \"t\""),
        (1205, "55006")
    );
    assert_eq!(
        map_error_code("column \"missing_col\" of relation \"nodes\" does not exist"),
        (1054, "42S22")
    );
    assert_eq!(
        map_error_code("PARTITIONS must be between 2 and 1024"),
        (1210, "HY000")
    );
    assert_eq!(
        map_error_code(
            "edge weight column \"w\" of \"edges\" must be numeric, got Text"
        ),
        (1064, "42000")
    );
    assert_eq!(
        map_error_code(
            "graph clustering memory estimate (100 bytes) exceeds helios.rebalance_memory_mb (16 MB)"
        ),
        (1041, "HY000")
    );
    assert_eq!(
        map_error_code_with_sqlstate("custom budget error", Some("53200")),
        (1041, "HY000")
    );
    assert_eq!(
        map_error_code_with_sqlstate(
            &crate::sql::partition::object_not_in_prerequisite_state("unsettled").to_string(),
            Some("55000")
        ),
        (1105, "55000")
    );
}
