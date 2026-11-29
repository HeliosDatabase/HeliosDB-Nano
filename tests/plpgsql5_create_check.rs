#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Routine bodies are validated when the routine is created.

use heliosdb_nano::EmbeddedDatabase;

fn db() -> EmbeddedDatabase {
    EmbeddedDatabase::new_in_memory().expect("in-memory db")
}

fn err(db: &EmbeddedDatabase, sql: &str) -> String {
    db.execute(sql).expect_err(sql).to_string()
}

#[test]
fn sql_body_syntax_error_refused_at_create() {
    let d = db();
    let e = err(
        &d,
        "CREATE PROCEDURE pc_bad() LANGUAGE sql AS $$ INSERTT INTO t VALUES (9) $$",
    );
    assert!(e.contains("pc_bad") && e.contains("syntax error"), "{e}");
    // The routine was not registered.
    assert!(d.execute("CALL pc_bad()").is_err());
}

#[test]
fn sql_function_with_placeholders_is_accepted() {
    let d = db();
    d.execute("CREATE FUNCTION pc_ok(x int) RETURNS int AS $$ SELECT $1 + $x $$ LANGUAGE sql")
        .unwrap();
}

#[test]
fn unknown_language_refused_at_create() {
    let d = db();
    let e = err(
        &d,
        "CREATE FUNCTION pc_pl(x int) RETURNS int AS $$ SELECT 1 $$ LANGUAGE plperl",
    );
    assert!(e.contains("language \"plperl\" does not exist"), "{e}");
}

#[test]
fn plpgsql_body_syntax_error_refused_at_create() {
    let d = db();
    let e = err(
        &d,
        "CREATE PROCEDURE pc_pg() LANGUAGE plpgsql AS $$ BEGIN IF THEN END; $$",
    );
    assert!(e.contains("pc_pg"), "{e}");
}

#[test]
fn plpgsql_function_with_unsupported_construct_refused_at_create() {
    let d = db();
    let e = err(
        &d,
        "CREATE FUNCTION pc_rq() RETURNS int AS $$ BEGIN RETURN QUERY SELECT 1; END; $$ LANGUAGE plpgsql",
    );
    assert!(e.contains("pc_rq") && e.contains("RETURN QUERY"), "{e}");
    // The function was not registered.
    assert!(d.execute("SELECT pc_rq()").is_err());
}

#[test]
fn valid_plpgsql_function_still_created() {
    let d = db();
    d.execute("CREATE FUNCTION pc_v(x int) RETURNS int AS $$ BEGIN RETURN $x + 1; END; $$ LANGUAGE plpgsql")
        .unwrap();
}

#[test]
fn check_function_bodies_off_skips_the_body_check() {
    let d = db();
    assert_eq!(show(&d, "SHOW check_function_bodies"), "on");
    d.execute("SET check_function_bodies = off").unwrap();
    assert_eq!(show(&d, "SHOW check_function_bodies"), "off");
    // Accepted: the body is checked by its first call instead.
    d.execute("CREATE PROCEDURE pc_off() LANGUAGE sql AS $$ INSERTT INTO t VALUES (9) $$")
        .unwrap();
    assert!(d.execute("CALL pc_off()").is_err());
    // The language is still checked, as in PostgreSQL.
    let e = err(
        &d,
        "CREATE FUNCTION pc_off_pl(x int) RETURNS int AS $$ SELECT 1 $$ LANGUAGE plperl",
    );
    assert!(e.contains("language \"plperl\" does not exist"), "{e}");
    d.execute("RESET check_function_bodies").unwrap();
    let e = err(
        &d,
        "CREATE PROCEDURE pc_on_again() LANGUAGE sql AS $$ INSERTT INTO t VALUES (9) $$",
    );
    assert!(e.contains("syntax error"), "{e}");
}

#[test]
fn check_function_bodies_takes_a_boolean() {
    let d = db();
    let e = err(&d, "SET check_function_bodies = maybe");
    assert!(e.contains("requires a Boolean value"), "{e}");
    d.execute_params("SET check_function_bodies = false", &[]).unwrap();
}

fn show(d: &EmbeddedDatabase, sql: &str) -> String {
    let rows = d.query(sql, &[]).unwrap();
    match &rows[0].values[0] {
        heliosdb_nano::Value::String(s) => s.clone(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_procedure_returning_a_value_is_refused_at_create() {
    let d = db();
    let e = err(
        &d,
        "CREATE PROCEDURE pc_ret() LANGUAGE plpgsql AS $$ BEGIN IF 1 = 1 THEN RETURN 5; END IF; END $$",
    );
    assert!(e.contains("RETURN cannot have a parameter in a procedure"), "{e}");
    // A bare RETURN leaves a procedure.
    d.execute("CREATE PROCEDURE pc_ret_ok() LANGUAGE plpgsql AS $$ BEGIN RETURN; END $$")
        .unwrap();
    d.execute("CALL pc_ret_ok()").unwrap();
}

#[test]
fn the_sql_standard_return_body_is_refused_at_create_with_the_rewrite() {
    let d = db();
    let e = err(&d, "CREATE FUNCTION pc_rx(x INTEGER) RETURNS INTEGER RETURN x * 2");
    assert!(e.contains("AS $$ SELECT <expression> $$"), "{e}");
}
