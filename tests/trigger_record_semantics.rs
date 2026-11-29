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

// ---------------------------------------------------------------------------
// Date and time fields keep their type inside the function
// ---------------------------------------------------------------------------

/// `NEW.created + INTERVAL '1 day'` is timestamp arithmetic, not text.
#[test]
fn timestamp_fields_take_part_in_interval_arithmetic() {
    for family in FAMILIES {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE ev (id INT PRIMARY KEY, created TIMESTAMP, due TIMESTAMP)")
            .unwrap();
        function(
            &db,
            "set_due",
            "BEGIN NEW.due := NEW.created + INTERVAL '1 day'; RETURN NEW; END",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER ev_due BEFORE INSERT OR UPDATE ON ev FOR EACH ROW EXECUTE FUNCTION set_due()",
        );
        ok(
            &db,
            family,
            "INSERT INTO ev (id, created) VALUES (1, '2026-01-01 10:00:00')",
        );
        ok(
            &db,
            family,
            "UPDATE ev SET created = '2026-03-01 08:30:00' WHERE id = 1",
        );
        assert_eq!(
            rows(&db, "SELECT due = TIMESTAMP '2026-03-02 08:30:00' FROM ev"),
            vec!["true"],
            "{family:?}: {:?}",
            rows(&db, "SELECT due FROM ev")
        );
    }
}

/// Comparisons of date, timestamp and timestamptz fields with typed
/// values and with now(), the text of a time field, and OLD against NEW on an UPDATE.
#[test]
fn date_and_time_fields_compare_as_dates_and_times() {
    for family in FAMILIES {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE ev (id INT PRIMARY KEY, day DATE, at TIME, created TIMESTAMP, seen TIMESTAMPTZ)")
            .unwrap();
        db.execute("CREATE TABLE log (seq SERIAL PRIMARY KEY, line TEXT)")
            .unwrap();
        function(
            &db,
            "compare",
            "BEGIN \
               IF NEW.day > DATE '2025-12-31' THEN INSERT INTO log (line) VALUES ('day after'); END IF; \
               INSERT INTO log (line) VALUES ('time ' || NEW.at::text); \
               IF NEW.created < now() THEN INSERT INTO log (line) VALUES ('created in the past'); END IF; \
               IF NEW.seen > TIMESTAMPTZ '2025-01-01 00:00:00+00' THEN \
                 INSERT INTO log (line) VALUES ('seen after'); END IF; \
               IF TG_OP = 'UPDATE' AND NEW.created > OLD.created THEN \
                 INSERT INTO log (line) VALUES ('created moved later'); END IF; \
               RETURN NEW; \
             END",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER ev_compare BEFORE INSERT OR UPDATE ON ev FOR EACH ROW EXECUTE FUNCTION compare()",
        );
        ok(
            &db,
            family,
            "INSERT INTO ev VALUES (1, '2026-01-02', '09:30:00', '2026-01-01 10:00:00', '2026-01-01 10:00:00+00')",
        );
        let lines = log_lines(&db);
        assert_eq!(lines.len(), 4, "{family:?}: {lines:?}");
        assert_eq!(lines[0], "day after", "{family:?}");
        assert!(lines[1].starts_with("time 09:30:00"), "{family:?}: {lines:?}");
        assert_eq!(lines[2], "created in the past", "{family:?}");
        assert_eq!(lines[3], "seen after", "{family:?}");
        ok(
            &db,
            family,
            "UPDATE ev SET created = '2026-02-01 10:00:00' WHERE id = 1",
        );
        assert_eq!(
            log_lines(&db).last().map(String::as_str),
            Some("created moved later"),
            "{family:?}: {:?}",
            log_lines(&db)
        );
    }
}

// ---------------------------------------------------------------------------
// A WHEN condition cannot read a row the trigger's events do not have
// ---------------------------------------------------------------------------

#[test]
fn a_when_condition_that_reads_a_missing_row_is_refused_at_create() {
    let db = db_with_tables();
    function(&db, "audit", "BEGIN RETURN NULL; END");
    let delete_new = db
        .execute(
            "CREATE TRIGGER t_del BEFORE DELETE ON items FOR EACH ROW WHEN (NEW.qty > 0) \
             EXECUTE FUNCTION audit()",
        )
        .unwrap_err()
        .to_string();
    assert!(delete_new.contains("cannot reference NEW"), "{delete_new}");
    let insert_old = db
        .execute(
            "CREATE TRIGGER t_ins BEFORE INSERT ON items FOR EACH ROW WHEN (OLD.qty > 0) \
             EXECUTE FUNCTION audit()",
        )
        .unwrap_err()
        .to_string();
    assert!(insert_old.contains("cannot reference OLD"), "{insert_old}");
    // Nothing was created.
    assert_eq!(rows(&db, "SELECT count(*) FROM pg_catalog.pg_trigger"), vec!["0"]);
}

#[test]
fn a_when_condition_on_rows_the_events_have_is_accepted_and_fires() {
    for family in FAMILIES {
        let db = db_with_tables();
        function(
            &db,
            "note",
            "BEGIN INSERT INTO log (line) VALUES (TG_NAME || ' ' || TG_OP); RETURN NEW; END",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER t_changed AFTER UPDATE ON items FOR EACH ROW WHEN (OLD.qty IS DISTINCT FROM NEW.qty) \
             EXECUTE FUNCTION note()",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER t_positive BEFORE INSERT OR UPDATE ON items FOR EACH ROW WHEN (NEW.qty > 0) \
             EXECUTE FUNCTION note()",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER t_gone AFTER DELETE ON items FOR EACH ROW WHEN (OLD.qty > 5) EXECUTE FUNCTION note()",
        );
        ok(&db, family, "INSERT INTO items VALUES (1, 10, 'a')");
        ok(&db, family, "UPDATE items SET qty = 10, tag = 'b' WHERE id = 1");
        ok(&db, family, "UPDATE items SET qty = 11 WHERE id = 1");
        ok(&db, family, "DELETE FROM items WHERE id = 1");
        assert_eq!(
            log_lines(&db),
            vec![
                "t_positive INSERT",
                "t_positive UPDATE",
                "t_positive UPDATE",
                "t_changed UPDATE",
                "t_gone DELETE"
            ],
            "{family:?}"
        );
    }
}
