//! A `SELECT * … WHERE pk = $1` prepared before row-level security changed:
//! the primary-key fast path decides at EXECUTE whether a policy applies.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::session::{IsolationLevel, SessionId};
use heliosdb_nano::{EmbeddedDatabase, Value};

fn int(v: &Value) -> i64 {
    match v {
        Value::Int2(v) => i64::from(*v),
        Value::Int4(v) => i64::from(*v),
        Value::Int8(v) => *v,
        other => panic!("not an integer: {other:?}"),
    }
}

/// `EXECUTE` through both statement families, which must agree.
fn execute(db: &EmbeddedDatabase, s: SessionId, sql: &str) -> Result<Vec<i64>, String> {
    let text = db
        .query_with_columns_for_session(s, sql)
        .map(|(rows, _)| rows.iter().map(|r| int(&r.values[0])).collect::<Vec<_>>())
        .map_err(|e| e.to_string());
    let params = db
        .query_params_for_session(s, sql, &[])
        .map(|rows| rows.iter().map(|r| int(&r.values[0])).collect::<Vec<_>>())
        .map_err(|e| e.to_string());
    match (&text, &params) {
        (Ok(a), Ok(b)) => assert_eq!(a, b, "the two statement families disagree on `{sql}`"),
        (Err(_), Err(_)) => {}
        _ => panic!("`{sql}`: text {text:?}, params {params:?}"),
    }
    text
}

fn db() -> (EmbeddedDatabase, SessionId) {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE alice LOGIN").unwrap();
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT)")
        .unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON docs TO alice")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (1, 'alice'), (2, 'bob')").unwrap();
    let alice = db.create_session("alice", IsolationLevel::ReadCommitted).unwrap();
    db.query_with_columns_for_session(alice, "PREPARE by_id AS SELECT * FROM docs WHERE id = $1")
        .unwrap();
    assert_eq!(execute(&db, alice, "EXECUTE by_id(2)").unwrap(), vec![2]);
    (db, alice)
}

#[test]
fn a_policy_and_the_switch_added_after_prepare_apply_at_execute() {
    let (db, alice) = db();
    // The switch alone: default deny.
    db.execute("ALTER TABLE docs ENABLE ROW LEVEL SECURITY").unwrap();
    assert_eq!(execute(&db, alice, "EXECUTE by_id(1)").unwrap(), Vec::<i64>::new());
    db.execute("CREATE POLICY own ON docs USING (owner = current_user)")
        .unwrap();
    assert_eq!(execute(&db, alice, "EXECUTE by_id(2)").unwrap(), Vec::<i64>::new());
    assert_eq!(execute(&db, alice, "EXECUTE by_id(1)").unwrap(), vec![1]);
    // Switched off again: every row, as before.
    db.execute("ALTER TABLE docs DISABLE ROW LEVEL SECURITY").unwrap();
    assert_eq!(execute(&db, alice, "EXECUTE by_id(2)").unwrap(), vec![2]);
}

#[test]
fn row_security_off_refuses_a_prepared_statement_a_policy_now_filters() {
    let (db, alice) = db();
    db.execute("ALTER TABLE docs ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY own ON docs USING (owner = current_user)")
        .unwrap();
    db.execute_for_session(alice, "SET row_security = off").unwrap();
    let e = execute(&db, alice, "EXECUTE by_id(2)").unwrap_err();
    assert!(e.contains("row-level security"), "{e}");
}
