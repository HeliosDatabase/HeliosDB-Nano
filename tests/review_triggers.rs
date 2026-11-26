#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Review cases for trigger execution: the record semantics of PostgreSQL
//! (NEW and OLD read as NULL where the event has no such row, the return
//! value of an AFTER or statement-level trigger is ignored), the fast paths
//! whose cached plans predate a trigger, a BEFORE UPDATE trigger that changes
//! an indexed column the statement does not assign, and a failing trigger
//! inside an explicit transaction.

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
// Record semantics (brief item 2: "the return value of an AFTER trigger is
// ignored"; PostgreSQL 11+: NEW is NULL for DELETE and statement-level
// triggers, OLD is NULL for INSERT).
// ---------------------------------------------------------------------------

/// REVIEW: fails, see report. The common audit shape `AFTER INSERT OR UPDATE
/// OR DELETE … RETURN NEW` makes every DELETE fail ("record new is not
/// assigned yet"), although the return value of an AFTER trigger is ignored.
#[test]
fn an_after_trigger_that_returns_new_does_not_fail_a_delete() {
    for family in FAMILIES {
        let db = db_with_tables();
        function(
            &db,
            "audit_all",
            "BEGIN INSERT INTO log (line) VALUES (TG_OP); RETURN NEW; END",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER items_audit AFTER INSERT OR UPDATE OR DELETE ON items FOR EACH ROW \
             EXECUTE FUNCTION audit_all()",
        );
        ok(&db, family, "INSERT INTO items VALUES (1, 10, 'a')");
        ok(&db, family, "UPDATE items SET qty = 11 WHERE id = 1");
        ok(&db, family, "DELETE FROM items WHERE id = 1");
        assert!(rows(&db, "SELECT id FROM items").is_empty(), "{family:?}");
        assert_eq!(log_lines(&db), vec!["INSERT", "UPDATE", "DELETE"], "{family:?}");
    }
}

/// REVIEW: fails, see report. A statement-level trigger's return value is
/// ignored; `RETURN NEW` there returns NULL in PostgreSQL.
#[test]
fn a_statement_level_trigger_that_returns_new_does_not_fail_the_statement() {
    for family in FAMILIES {
        let db = db_with_tables();
        function(
            &db,
            "stmt_note",
            "BEGIN INSERT INTO log (line) VALUES ('stmt ' || TG_OP); RETURN NEW; END",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER items_stmt AFTER INSERT ON items FOR EACH STATEMENT EXECUTE FUNCTION stmt_note()",
        );
        ok(&db, family, "INSERT INTO items VALUES (1, 10, 'a'), (2, 20, 'b')");
        assert_eq!(log_lines(&db), vec!["stmt INSERT"], "{family:?}");
        assert_eq!(rows(&db, "SELECT count(*) FROM items"), vec!["2"], "{family:?}");
    }
}

/// REVIEW: fails, see report. One function for INSERT OR UPDATE that reads
/// OLD in a condition guarded by TG_OP: OLD is NULL on INSERT in PostgreSQL,
/// so the INSERT succeeds there.
#[test]
fn old_reads_as_null_in_an_insert_trigger_condition() {
    for family in FAMILIES {
        let db = db_with_tables();
        function(
            &db,
            "track",
            "BEGIN \
               IF TG_OP = 'UPDATE' AND OLD.qty IS DISTINCT FROM NEW.qty THEN \
                 INSERT INTO log (line) VALUES ('qty changed'); \
               END IF; \
               INSERT INTO log (line) VALUES (TG_OP); \
               RETURN NEW; \
             END",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER items_track BEFORE INSERT OR UPDATE ON items FOR EACH ROW EXECUTE FUNCTION track()",
        );
        ok(&db, family, "INSERT INTO items VALUES (1, 10, 'a')");
        ok(&db, family, "UPDATE items SET qty = 11 WHERE id = 1");
        assert_eq!(log_lines(&db), vec!["INSERT", "qty changed", "UPDATE"], "{family:?}");
    }
}

// ---------------------------------------------------------------------------
// Fast paths whose cached specs or plans were built before the trigger.
// ---------------------------------------------------------------------------

#[test]
fn statements_cached_before_the_trigger_existed_fire_it_afterwards() {
    let db = db_with_tables();
    let insert = "INSERT INTO items VALUES ($1, $2, 'p')";
    let update = "UPDATE items SET qty = $1 WHERE id = $2";
    let delete = "DELETE FROM items WHERE id = $1";
    // Warm every parameterized fast path (twice: some keep a hot spec).
    for id in [1, 2] {
        db.execute_params(insert, &[Value::Int4(id), Value::Int4(id * 10)])
            .unwrap();
        db.execute(&format!("INSERT INTO items VALUES ({}, 0, 'l')", id + 100))
            .unwrap();
    }
    for _ in 0..2 {
        db.execute_params(update, &[Value::Int4(5), Value::Int4(1)]).unwrap();
        db.execute_params(delete, &[Value::Int4(999)]).unwrap();
    }

    function(
        &db,
        "audit",
        "BEGIN \
           IF TG_OP = 'DELETE' THEN INSERT INTO log (line) VALUES ('D ' || OLD.id); RETURN OLD; END IF; \
           INSERT INTO log (line) VALUES (substr(TG_OP, 1, 1) || ' ' || NEW.id); RETURN NEW; \
         END",
    );
    db.execute(
        "CREATE TRIGGER items_audit AFTER INSERT OR UPDATE OR DELETE ON items FOR EACH ROW EXECUTE FUNCTION audit()",
    )
    .unwrap();

    db.execute_params(insert, &[Value::Int4(3), Value::Int4(30)]).unwrap();
    db.execute("INSERT INTO items VALUES (103, 0, 'l')").unwrap();
    db.execute_params(update, &[Value::Int4(6), Value::Int4(1)]).unwrap();
    db.execute_params(delete, &[Value::Int4(2)]).unwrap();
    // Inside an explicit transaction (the in-transaction parameterized insert path).
    db.execute("BEGIN").unwrap();
    db.execute_params(insert, &[Value::Int4(4), Value::Int4(40)]).unwrap();
    db.execute("INSERT INTO items VALUES (104, 0, 'l')").unwrap();
    db.execute("COMMIT").unwrap();
    // A schema-qualified literal insert.
    db.execute("INSERT INTO public.items VALUES (105, 0, 'q')").unwrap();

    assert_eq!(
        log_lines(&db),
        vec!["I 3", "I 103", "U 1", "D 2", "I 4", "I 104", "I 105"]
    );
}

// ---------------------------------------------------------------------------
// A BEFORE UPDATE trigger that changes a column the statement does not assign.
// ---------------------------------------------------------------------------

#[test]
fn a_before_update_change_to_an_unassigned_indexed_column_is_stored_indexed_and_returned() {
    for family in FAMILIES {
        let db = db_with_tables();
        db.execute("CREATE INDEX items_tag ON items (tag)").unwrap();
        db.execute("INSERT INTO items VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')")
            .unwrap();
        function(&db, "retag", "BEGIN NEW.tag := 'touched-' || NEW.id; RETURN NEW; END");
        ok(
            &db,
            family,
            "CREATE TRIGGER items_retag BEFORE UPDATE ON items FOR EACH ROW EXECUTE FUNCTION retag()",
        );
        let returned = match family {
            Family::Text => db
                .query("UPDATE items SET qty = qty + 1 WHERE id = 1 RETURNING tag", &[])
                .unwrap(),
            Family::Params => db
                .query_params(
                    "UPDATE items SET qty = qty + 1 WHERE id = $1 RETURNING tag",
                    &[Value::Int4(1)],
                )
                .unwrap(),
        };
        let returned: Vec<String> = returned.iter().map(|r| text(&r.values[0])).collect();
        assert_eq!(
            returned,
            vec!["touched-1"],
            "{family:?}: RETURNING shows the trigger's change"
        );
        assert_eq!(
            rows(&db, "SELECT id, qty, tag FROM items WHERE id = 1"),
            vec!["1|2|touched-1"],
            "{family:?}"
        );
        assert_eq!(
            rows(&db, "SELECT id FROM items WHERE tag = 'touched-1'"),
            vec!["1"],
            "{family:?}: the index finds the new value"
        );
        assert!(
            rows(&db, "SELECT id FROM items WHERE tag = 'a'").is_empty(),
            "{family:?}: the index forgot the old value"
        );
        // Several rows in one statement, through the general path.
        ok(&db, family, "UPDATE items SET qty = 0 WHERE id >= 2");
        assert_eq!(
            rows(&db, "SELECT id FROM items WHERE tag = 'touched-3'"),
            vec!["3"],
            "{family:?}"
        );
        assert!(
            rows(&db, "SELECT id FROM items WHERE tag = 'b'").is_empty(),
            "{family:?}"
        );
    }
}

#[test]
fn a_before_update_change_into_a_unique_duplicate_is_refused() {
    for family in FAMILIES {
        let db = db_with_tables();
        db.execute("CREATE UNIQUE INDEX items_tag_u ON items (tag)").unwrap();
        db.execute("INSERT INTO items VALUES (1, 1, 'a'), (2, 2, 'b')").unwrap();
        function(&db, "same_tag", "BEGIN NEW.tag := 'a'; RETURN NEW; END");
        ok(
            &db,
            family,
            "CREATE TRIGGER items_same BEFORE UPDATE ON items FOR EACH ROW EXECUTE FUNCTION same_tag()",
        );
        let err = run(&db, family, "UPDATE items SET qty = 5 WHERE id = 2");
        assert!(err.is_err(), "{family:?}: the trigger's value collides with row 1");
        assert_eq!(
            rows(&db, "SELECT id, qty, tag FROM items ORDER BY id"),
            vec!["1|1|a", "2|2|b"],
            "{family:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// A failing trigger inside an explicit transaction.
// ---------------------------------------------------------------------------

#[test]
fn a_trigger_error_inside_begin_leaves_nothing_of_the_failed_statement_after_commit() {
    for family in FAMILIES {
        let db = db_with_tables();
        function(
            &db,
            "guard",
            "BEGIN INSERT INTO log (line) VALUES ('saw ' || NEW.id); \
               IF NEW.qty < 0 THEN RAISE EXCEPTION 'negative %', NEW.id; END IF; RETURN NEW; END",
        );
        ok(
            &db,
            family,
            "CREATE TRIGGER items_guard BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION guard()",
        );
        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO items VALUES (1, 1, 'a')");
        assert!(run(&db, family, "INSERT INTO items VALUES (2, 2, 'b'), (3, -1, 'c')").is_err());
        let _ = run(&db, family, "COMMIT");
        let _ = run(&db, family, "ROLLBACK");
        let items = rows(&db, "SELECT id FROM items ORDER BY id");
        let log = log_lines(&db);
        assert!(!items.contains(&"2".to_string()), "{family:?}: {items:?}");
        assert!(
            !log.iter().any(|l| l == "saw 2" || l == "saw 3"),
            "{family:?}: the failed statement's trigger writes are gone: {log:?}"
        );
        // Whatever the block did, the table and its audit agree.
        assert_eq!(items.len(), log.len(), "{family:?}: {items:?} vs {log:?}");
    }
}

// ---------------------------------------------------------------------------
// Smaller checks.
// ---------------------------------------------------------------------------

#[test]
fn query_with_returning_fires_the_triggers() {
    let db = db_with_tables();
    db.execute("INSERT INTO items VALUES (1, 1, 'a')").unwrap();
    function(&db, "double", "BEGIN NEW.qty := NEW.qty * 2; RETURN NEW; END");
    db.execute("CREATE TRIGGER items_double BEFORE INSERT OR UPDATE ON items FOR EACH ROW EXECUTE FUNCTION double()")
        .unwrap();
    let r = db
        .query("UPDATE items SET qty = 5 WHERE id = 1 RETURNING qty", &[])
        .unwrap();
    assert_eq!(text(&r[0].values[0]), "10");
    let r = db
        .query_params(
            "INSERT INTO items VALUES ($1, $2, 'x') RETURNING qty",
            &[Value::Int4(2), Value::Int4(7)],
        )
        .unwrap();
    assert_eq!(text(&r[0].values[0]), "14");
}

/// REVIEW: fails, see report. NEW.<timestamp> is substituted as an untyped text
/// literal, so `NEW.created + INTERVAL '1 day'` fails ("Cannot add String … and Interval").
#[test]
fn a_before_trigger_does_timestamp_arithmetic_on_new() {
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
            "CREATE TRIGGER ev_due BEFORE INSERT ON ev FOR EACH ROW EXECUTE FUNCTION set_due()",
        );
        ok(
            &db,
            family,
            "INSERT INTO ev (id, created) VALUES (1, '2026-01-01 10:00:00')",
        );
        assert_eq!(
            rows(&db, "SELECT due = TIMESTAMP '2026-01-02 10:00:00' FROM ev"),
            vec!["true"],
            "{family:?}: {:?}",
            rows(&db, "SELECT due FROM ev")
        );
    }
}

#[test]
fn disable_trigger_user_stops_and_enable_restarts_every_trigger() {
    let db = db_with_tables();
    function(
        &db,
        "audit",
        "BEGIN INSERT INTO log (line) VALUES (TG_NAME); RETURN NEW; END",
    );
    db.execute("CREATE TRIGGER t1 AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION audit()")
        .unwrap();
    db.execute("CREATE TRIGGER t2 AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION audit()")
        .unwrap();
    db.execute("ALTER TABLE items DISABLE TRIGGER USER").unwrap();
    db.execute("INSERT INTO items VALUES (1, 1, 'a')").unwrap();
    assert!(log_lines(&db).is_empty());
    db.execute("ALTER TABLE items ENABLE TRIGGER USER").unwrap();
    db.execute("INSERT INTO items VALUES (2, 1, 'a')").unwrap();
    assert_eq!(log_lines(&db), vec!["t1", "t2"]);
}

/// REVIEW: fails, see report. Accepted at CREATE; PostgreSQL refuses it (42P17).
#[test]
fn a_delete_trigger_whose_when_reads_new_is_refused_at_create() {
    let db = db_with_tables();
    function(
        &db,
        "audit",
        "BEGIN INSERT INTO log (line) VALUES ('d'); RETURN OLD; END",
    );
    let created = db.execute(
        "CREATE TRIGGER items_del BEFORE DELETE ON items FOR EACH ROW WHEN (NEW.qty > 0) EXECUTE FUNCTION audit()",
    );
    assert!(
        created.is_err(),
        "PostgreSQL: a DELETE trigger's WHEN condition cannot reference NEW values"
    );
}

#[test]
fn pg_trigger_answers_under_its_schema_qualified_name() {
    let db = db_with_tables();
    function(&db, "audit", "BEGIN RETURN NEW; END");
    db.execute("CREATE TRIGGER t1 BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION audit()")
        .unwrap();
    assert_eq!(rows(&db, "SELECT tgname FROM pg_catalog.pg_trigger"), vec!["t1"]);
}
