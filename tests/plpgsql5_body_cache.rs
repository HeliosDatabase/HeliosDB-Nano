#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! A PL/pgSQL routine body is parsed once and reused by later calls; a
//! replaced or dropped routine, or a changed table, is seen by the next call.
//!
//! Function names are unique per test: user functions resolve process-wide.

use heliosdb_nano::{EmbeddedDatabase, Value};

fn db() -> EmbeddedDatabase {
    EmbeddedDatabase::new_in_memory().expect("in-memory db")
}

fn int(db: &EmbeddedDatabase, sql: &str) -> i64 {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    assert_eq!(rows.len(), 1, "`{sql}`");
    match &rows[0].values[0] {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        Value::Numeric(s) => s.parse().unwrap(),
        other => panic!("`{sql}`: expected an integer, got {other:?}"),
    }
}

#[test]
fn repeated_calls_do_not_parse_the_body_again() {
    let d = db();
    d.execute(
        "CREATE FUNCTION bc_inc(x INTEGER) RETURNS INTEGER AS $$ \
         BEGIN IF $1 > 0 THEN RETURN $1 + 1; END IF; RETURN 0; END $$ LANGUAGE plpgsql",
    )
    .unwrap();
    assert_eq!(int(&d, "SELECT bc_inc(1)"), 2);
    let (_, parses_before) = heliosdb_nano::sql::routine_cache::stats();
    for i in 1..=200 {
        assert_eq!(int(&d, &format!("SELECT bc_inc({i})")), i + 1);
    }
    let (_, parses_after) = heliosdb_nano::sql::routine_cache::stats();
    // Other tests of this file may parse their own bodies meanwhile, but far
    // fewer than once per call of this loop.
    assert!(
        parses_after - parses_before < 50,
        "the body was parsed again per call: {} parses for 200 calls",
        parses_after - parses_before
    );
}

#[test]
fn create_or_replace_is_seen_by_the_next_call() {
    let d = db();
    d.execute("CREATE FUNCTION bc_ver() RETURNS INTEGER AS $$ BEGIN RETURN 1; END $$ LANGUAGE plpgsql")
        .unwrap();
    assert_eq!(int(&d, "SELECT bc_ver()"), 1);
    d.execute("CREATE OR REPLACE FUNCTION bc_ver() RETURNS INTEGER AS $$ BEGIN RETURN 2; END $$ LANGUAGE plpgsql")
        .unwrap();
    assert_eq!(int(&d, "SELECT bc_ver()"), 2);
}

#[test]
fn a_dropped_function_is_not_called_from_the_cache() {
    let d = db();
    d.execute("CREATE FUNCTION bc_gone() RETURNS INTEGER AS $$ BEGIN RETURN 7; END $$ LANGUAGE plpgsql")
        .unwrap();
    assert_eq!(int(&d, "SELECT bc_gone()"), 7);
    d.execute("DROP FUNCTION bc_gone").unwrap();
    assert!(d.query("SELECT bc_gone()", &[]).is_err());
}

#[test]
fn a_procedure_replaced_runs_its_new_body() {
    let d = db();
    d.execute("CREATE TABLE bc_log (n INTEGER)").unwrap();
    d.execute("CREATE PROCEDURE bc_p() LANGUAGE plpgsql AS $$ BEGIN INSERT INTO bc_log VALUES (1); END $$")
        .unwrap();
    d.execute("CALL bc_p()").unwrap();
    d.execute("CREATE OR REPLACE PROCEDURE bc_p() LANGUAGE plpgsql AS $$ BEGIN INSERT INTO bc_log VALUES (2); END $$")
        .unwrap();
    d.execute("CALL bc_p()").unwrap();
    assert_eq!(int(&d, "SELECT SUM(n) FROM bc_log"), 3);
}

#[test]
fn a_table_dropped_after_a_call_gives_a_clear_error_and_its_return_is_seen() {
    let d = db();
    d.execute("CREATE TABLE bc_t (n INTEGER)").unwrap();
    d.execute("INSERT INTO bc_t VALUES (5)").unwrap();
    d.execute(
        "CREATE FUNCTION bc_sum() RETURNS INTEGER AS $$ \
         DECLARE s INTEGER; BEGIN SELECT SUM(n) INTO s FROM bc_t; RETURN $s; END $$ LANGUAGE plpgsql",
    )
    .unwrap();
    assert_eq!(int(&d, "SELECT bc_sum()"), 5);
    d.execute("DROP TABLE bc_t").unwrap();
    let e = d.query("SELECT bc_sum()", &[]).expect_err("table is gone").to_string();
    assert!(e.contains("bc_t"), "the error names the missing table: {e}");
    d.execute("CREATE TABLE bc_t (n INTEGER)").unwrap();
    d.execute("INSERT INTO bc_t VALUES (9)").unwrap();
    assert_eq!(int(&d, "SELECT bc_sum()"), 9);
}
