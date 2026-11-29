#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Trigger DDL and the privilege gate: the forms that are planned under a
//! placeholder name (`ALTER TABLE … ENABLE | DISABLE TRIGGER`, `ALTER TRIGGER
//! … RENAME`, `DROP TRIGGER name` without `ON`, `DROP FUNCTION … CASCADE`)
//! ask for the owner of the table or function they name, as in PostgreSQL.

use heliosdb_nano::session::{IsolationLevel, SessionId};
use heliosdb_nano::{EmbeddedDatabase, Error, Value};

fn login(db: &EmbeddedDatabase, role: &str) -> SessionId {
    db.create_session(role, IsolationLevel::ReadCommitted).unwrap()
}

fn as_role(db: &EmbeddedDatabase, session: SessionId, sql: &str) -> Result<u64, Error> {
    db.execute_for_session(session, sql)
}

fn ok(db: &EmbeddedDatabase, session: SessionId, sql: &str) {
    as_role(db, session, sql).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
}

fn refused(db: &EmbeddedDatabase, session: SessionId, sql: &str) {
    match as_role(db, session, sql) {
        Ok(n) => panic!("`{sql}` must be refused to a role that does not own the object, returned {n}"),
        Err(error) => {
            let text = error.to_string();
            assert!(
                text.contains("must be owner of"),
                "`{sql}`: expected an ownership refusal, got: {text}"
            );
        }
    }
}

fn enabled(db: &EmbeddedDatabase, trigger: &str) -> Vec<String> {
    db.query(
        &format!("SELECT tgenabled FROM pg_trigger WHERE tgname = '{trigger}'"),
        &[],
    )
    .unwrap()
    .iter()
    .map(|row| match row.values.first() {
        Some(Value::String(s)) => s.clone(),
        other => format!("{other:?}"),
    })
    .collect()
}

/// `maker` owns table `made`, function `stamp` and trigger `made_stamp`;
/// `other` may write the table but owns nothing.
fn setup() -> (EmbeddedDatabase, SessionId, SessionId) {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE maker LOGIN").unwrap();
    db.execute("CREATE ROLE other LOGIN").unwrap();
    db.execute("GRANT CREATE ON SCHEMA public TO maker").unwrap();
    let maker = login(&db, "maker");
    let other = login(&db, "other");
    ok(&db, maker, "CREATE TABLE made (id INT PRIMARY KEY, note TEXT)");
    ok(
        &db,
        maker,
        "CREATE FUNCTION stamp() RETURNS TRIGGER AS $$ BEGIN NEW.note := 'stamped'; RETURN NEW; END $$ LANGUAGE plpgsql",
    );
    ok(
        &db,
        maker,
        "CREATE TRIGGER made_stamp BEFORE INSERT ON made FOR EACH ROW EXECUTE FUNCTION stamp()",
    );
    ok(&db, maker, "GRANT SELECT, INSERT ON made TO other");
    (db, maker, other)
}

#[test]
fn enabling_and_disabling_a_trigger_needs_the_tables_owner() {
    let (db, maker, other) = setup();
    refused(&db, other, "ALTER TABLE made DISABLE TRIGGER made_stamp");
    refused(&db, other, "ALTER TABLE made DISABLE TRIGGER ALL");
    assert_eq!(enabled(&db, "made_stamp"), vec!["O"]);
    ok(&db, maker, "ALTER TABLE made DISABLE TRIGGER made_stamp");
    assert_eq!(enabled(&db, "made_stamp"), vec!["D"]);
    refused(&db, other, "ALTER TABLE made ENABLE TRIGGER made_stamp");
    ok(&db, maker, "ALTER TABLE made ENABLE TRIGGER ALL");
    assert_eq!(enabled(&db, "made_stamp"), vec!["O"]);
}

#[test]
fn renaming_a_trigger_needs_the_tables_owner() {
    let (db, maker, other) = setup();
    refused(&db, other, "ALTER TRIGGER made_stamp ON made RENAME TO hijacked");
    assert_eq!(enabled(&db, "made_stamp").len(), 1);
    ok(&db, maker, "ALTER TRIGGER made_stamp ON made RENAME TO made_note");
    assert_eq!(enabled(&db, "made_note").len(), 1);
}

#[test]
fn dropping_a_trigger_without_on_needs_the_tables_owner() {
    let (db, maker, other) = setup();
    refused(&db, other, "DROP TRIGGER made_stamp");
    refused(&db, other, "DROP TRIGGER made_stamp ON made");
    assert_eq!(enabled(&db, "made_stamp").len(), 1);
    ok(&db, maker, "DROP TRIGGER made_stamp");
    assert!(enabled(&db, "made_stamp").is_empty());
}

#[test]
fn dropping_a_trigger_function_with_cascade_needs_the_functions_owner() {
    let (db, maker, other) = setup();
    refused(&db, other, "DROP FUNCTION stamp() CASCADE");
    refused(&db, other, "DROP FUNCTION stamp CASCADE");
    assert_eq!(enabled(&db, "made_stamp").len(), 1);
    ok(&db, maker, "DROP FUNCTION stamp() CASCADE");
    assert!(enabled(&db, "made_stamp").is_empty());
}

#[test]
fn the_trigger_still_runs_for_a_role_that_may_only_write() {
    let (db, _maker, other) = setup();
    ok(&db, other, "INSERT INTO made (id, note) VALUES (1, 'plain')");
    let notes: Vec<String> = db
        .query("SELECT note FROM made", &[])
        .unwrap()
        .iter()
        .map(|row| format!("{:?}", row.values.first()))
        .collect();
    assert_eq!(notes.len(), 1);
    assert!(notes[0].contains("stamped"), "{notes:?}");
}
