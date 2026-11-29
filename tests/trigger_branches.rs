#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Triggers and branches. Trigger definitions are kept for the whole
//! database, as functions are: a trigger created on main fires for a write on
//! a branch. What the trigger function writes stays on the branch the firing
//! statement ran on.

use heliosdb_nano::{EmbeddedDatabase, Value};

fn rows(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .iter()
        .map(|row| {
            row.values
                .iter()
                .map(|value| match value {
                    Value::Null => "NULL".to_string(),
                    Value::String(s) => s.clone(),
                    other => format!("{other}"),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

fn db_with_audit() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().expect("in-memory db");
    for sql in [
        "CREATE TABLE items (id INT PRIMARY KEY, note TEXT)",
        "CREATE TABLE log (line TEXT)",
        "CREATE FUNCTION audit() RETURNS TRIGGER AS $$ BEGIN \
           IF TG_OP = 'DELETE' THEN INSERT INTO log VALUES ('D ' || OLD.id); RETURN OLD; END IF; \
           INSERT INTO log VALUES (TG_OP || ' ' || NEW.id); RETURN NEW; END $$ LANGUAGE plpgsql",
        "CREATE FUNCTION stamp() RETURNS TRIGGER AS $$ BEGIN NEW.note := 'stamped'; RETURN NEW; END $$ LANGUAGE \
         plpgsql",
        "CREATE TRIGGER items_stamp BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION stamp()",
        "CREATE TRIGGER items_audit AFTER INSERT OR UPDATE OR DELETE ON items FOR EACH ROW EXECUTE FUNCTION audit()",
        "INSERT INTO items VALUES (1, 'x')",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    }
    db
}

#[test]
fn a_write_on_a_branch_fires_the_triggers_and_their_writes_stay_on_the_branch() {
    let db = db_with_audit();
    db.execute("CREATE BRANCH dev").unwrap();
    db.execute("USE BRANCH dev").unwrap();
    db.execute("INSERT INTO items VALUES (2, 'x')").unwrap();
    db.execute_params("UPDATE items SET note = 'u' WHERE id = 1", &[])
        .unwrap();
    db.execute("DELETE FROM items WHERE id = 1").unwrap();
    assert_eq!(rows(&db, "SELECT id, note FROM items ORDER BY id"), vec!["2|stamped"]);
    assert_eq!(
        rows(&db, "SELECT line FROM log ORDER BY line"),
        vec!["D 1", "INSERT 1", "INSERT 2", "UPDATE 1"],
        "on the branch: main's line and the three the branch's writes added"
    );

    db.execute("USE BRANCH main").unwrap();
    assert_eq!(rows(&db, "SELECT id, note FROM items ORDER BY id"), vec!["1|stamped"]);
    assert_eq!(
        rows(&db, "SELECT line FROM log ORDER BY line"),
        vec!["INSERT 1"],
        "main has none of what the branch's triggers wrote"
    );
}

#[test]
fn a_trigger_exception_on_a_branch_leaves_the_branch_and_main_unchanged() {
    let db = db_with_audit();
    db.execute(
        "CREATE FUNCTION refuse() RETURNS TRIGGER AS $$ BEGIN \
           IF NEW.id > 100 THEN RAISE EXCEPTION 'id % is too large', NEW.id; END IF; RETURN NEW; END $$ LANGUAGE plpgsql",
    )
    .unwrap();
    db.execute("CREATE TRIGGER z_refuse AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION refuse()")
        .unwrap();
    db.execute("CREATE BRANCH dev").unwrap();
    db.execute("USE BRANCH dev").unwrap();
    let err = db
        .execute("INSERT INTO items VALUES (3, 'x'), (101, 'x')")
        .unwrap_err()
        .to_string();
    assert!(err.contains("id 101 is too large"), "{err}");
    assert_eq!(rows(&db, "SELECT id FROM items ORDER BY id"), vec!["1"]);
    assert_eq!(rows(&db, "SELECT line FROM log ORDER BY line"), vec!["INSERT 1"]);
    db.execute("USE BRANCH main").unwrap();
    assert_eq!(rows(&db, "SELECT id FROM items ORDER BY id"), vec!["1"]);
    assert_eq!(rows(&db, "SELECT line FROM log ORDER BY line"), vec!["INSERT 1"]);
}
