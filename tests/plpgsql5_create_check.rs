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
