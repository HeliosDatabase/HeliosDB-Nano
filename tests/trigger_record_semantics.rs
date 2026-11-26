#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! The records of a trigger function as PostgreSQL defines them: what
//! `RETURN NEW` means where the event has no NEW row, NEW and OLD reading as
//! NULL where the event does not have them, and date and time fields that keep
//! their type inside the function. Every case runs through both statement
//! families (`execute` and `execute_params`).

use heliosdb_nano::{EmbeddedDatabase, Value};

#[derive(Clone, Copy, Debug)]
enum Family {
    Text,
    Params,
}

const FAMILIES: [Family; 2] = [Family::Text, Family::Params];

fn run(db: &EmbeddedDatabase, family: Family, sql: &str) -> heliosdb_nano::Result<u64> {
    match family {
        Family::Text => db.execute(sql),
        Family::Params => db.execute_params(sql, &[]),
    }
}

fn ok(db: &EmbeddedDatabase, family: Family, sql: &str) -> u64 {
    run(db, family, sql).unwrap_or_else(|e| panic!("{family:?}: `{sql}` failed: {e}"))
}

fn text(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::String(s) => s.clone(),
        other => format!("{other}"),
    }
}

fn rows(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .iter()
        .map(|row| row.values.iter().map(text).collect::<Vec<_>>().join("|"))
        .collect()
}

fn db_with_tables() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().expect("in-memory db");
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, qty INT, tag TEXT)")
        .unwrap();
    db.execute("CREATE TABLE log (seq SERIAL PRIMARY KEY, line TEXT)")
        .unwrap();
    db
}

fn function(db: &EmbeddedDatabase, name: &str, body: &str) {
    db.execute(&format!(
        "CREATE OR REPLACE FUNCTION {name}() RETURNS TRIGGER AS $$ {body} $$ LANGUAGE plpgsql"
    ))
    .unwrap_or_else(|e| panic!("CREATE FUNCTION {name}: {e}"));
}

fn log_lines(db: &EmbeddedDatabase) -> Vec<String> {
    rows(db, "SELECT line FROM log ORDER BY seq")
}

// ---------------------------------------------------------------------------
// RETURN NEW where the event has no NEW row
// ---------------------------------------------------------------------------

/// In a BEFORE DELETE trigger NEW is NULL, so `RETURN NEW` returns NULL and
/// the row is skipped, as in PostgreSQL.
#[test]
fn a_before_delete_trigger_that_returns_new_skips_the_row() {
    for family in FAMILIES {
        let db = db_with_tables();
        function(
            &db,
            "keep_rows",
            "BEGIN INSERT INTO log (line) VALUES ('before delete ' || OLD.id); RETURN NEW; END",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER items_keep BEFORE DELETE ON items FOR EACH ROW EXECUTE FUNCTION keep_rows()",
        );
        ok(&db, family, "INSERT INTO items VALUES (1, 10, 'a'), (2, 20, 'b')");
        assert_eq!(ok(&db, family, "DELETE FROM items WHERE id = 1"), 0, "{family:?}");
        assert_eq!(rows(&db, "SELECT count(*) FROM items"), vec!["2"], "{family:?}");
        assert_eq!(log_lines(&db), vec!["before delete 1"], "{family:?}");
    }
}

/// A BEFORE or AFTER trigger of a TRUNCATE has no row at all: `RETURN NEW`
/// does not fail the statement.
#[test]
fn a_truncate_trigger_that_returns_new_lets_the_truncate_run() {
    for family in FAMILIES {
        let db = db_with_tables();
        function(
            &db,
            "note_truncate",
            "BEGIN INSERT INTO log (line) VALUES (TG_WHEN || ' ' || TG_OP); RETURN NEW; END",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER items_before_trunc BEFORE TRUNCATE ON items FOR EACH STATEMENT \
             EXECUTE FUNCTION note_truncate()",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER items_after_trunc AFTER TRUNCATE ON items FOR EACH STATEMENT \
             EXECUTE FUNCTION note_truncate()",
        );
        ok(&db, family, "INSERT INTO items VALUES (1, 10, 'a')");
        ok(&db, family, "TRUNCATE items");
        assert_eq!(rows(&db, "SELECT count(*) FROM items"), vec!["0"], "{family:?}");
        assert_eq!(log_lines(&db), vec!["BEFORE TRUNCATE", "AFTER TRUNCATE"], "{family:?}");
    }
}

// ---------------------------------------------------------------------------
// NEW and OLD where the event does not have them read as NULL
// ---------------------------------------------------------------------------

/// A DELETE has OLD and no NEW; the function can test both.
#[test]
fn new_reads_as_null_in_a_delete_trigger() {
    for family in FAMILIES {
        let db = db_with_tables();
        function(
            &db,
            "look",
            "BEGIN \
               IF NEW.qty IS NULL THEN INSERT INTO log (line) VALUES ('new is null'); END IF; \
               IF OLD.qty IS NOT NULL THEN INSERT INTO log (line) VALUES ('old ' || OLD.qty); END IF; \
               RETURN OLD; \
             END",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER items_look BEFORE DELETE ON items FOR EACH ROW EXECUTE FUNCTION look()",
        );
        ok(&db, family, "INSERT INTO items VALUES (1, 10, 'a')");
        ok(&db, family, "DELETE FROM items WHERE id = 1");
        assert_eq!(log_lines(&db), vec!["new is null", "old 10"], "{family:?}");
        assert!(rows(&db, "SELECT id FROM items").is_empty(), "{family:?}");
    }
}

/// A statement-level trigger has neither row.
#[test]
fn both_records_read_as_null_in_a_statement_level_trigger() {
    for family in FAMILIES {
        let db = db_with_tables();
        function(
            &db,
            "look_stmt",
            "BEGIN \
               IF NEW.id IS NULL AND OLD.id IS NULL THEN INSERT INTO log (line) VALUES ('no rows'); END IF; \
               RETURN NULL; \
             END",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER items_stmt AFTER INSERT ON items FOR EACH STATEMENT EXECUTE FUNCTION look_stmt()",
        );
        ok(&db, family, "INSERT INTO items VALUES (1, 10, 'a')");
        assert_eq!(log_lines(&db), vec!["no rows"], "{family:?}");
    }
}

/// One function for INSERT and UPDATE that reads OLD behind a `TG_OP` test
/// and also bare: on INSERT OLD is NULL and the INSERT succeeds.
#[test]
fn one_function_for_insert_and_update_reads_old_on_both() {
    for family in FAMILIES {
        let db = db_with_tables();
        function(
            &db,
            "shared",
            "BEGIN \
               INSERT INTO log (line) VALUES (TG_OP || ' old=' || COALESCE(OLD.qty::text, 'none')); \
               RETURN NEW; \
             END",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER items_shared BEFORE INSERT OR UPDATE ON items FOR EACH ROW EXECUTE FUNCTION shared()",
        );
        ok(&db, family, "INSERT INTO items VALUES (1, 10, 'a')");
        ok(&db, family, "UPDATE items SET qty = 11 WHERE id = 1");
        assert_eq!(log_lines(&db), vec!["INSERT old=none", "UPDATE old=10"], "{family:?}");
    }
}
