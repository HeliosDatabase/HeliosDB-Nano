//! The row checks of writes: a policy subquery that refers to the row being
//! written, the row an `INSERT … RETURNING` hands back, and an upsert that
//! lands on a row the role cannot see.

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

fn session(db: &EmbeddedDatabase, user: &str) -> SessionId {
    db.create_session(user, IsolationLevel::ReadCommitted).unwrap()
}

/// The ids a session sees, through both statement families (which must agree).
fn ids(db: &EmbeddedDatabase, s: SessionId, sql: &str) -> Vec<i64> {
    let (rows, _) = db
        .query_with_columns_for_session(s, sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let text: Vec<i64> = rows.iter().map(|r| int(&r.values[0])).collect();
    let params: Vec<i64> = db
        .query_params_for_session(s, sql, &[])
        .unwrap_or_else(|e| panic!("{sql} (params): {e}"))
        .iter()
        .map(|r| int(&r.values[0]))
        .collect();
    assert_eq!(text, params, "the two statement families disagree on `{sql}`");
    text
}

fn all_ids(db: &EmbeddedDatabase) -> Vec<i64> {
    db.query("SELECT id FROM docs ORDER BY id", &[])
        .unwrap()
        .iter()
        .map(|r| int(&r.values[0]))
        .collect()
}

const VIOLATION: &str = "new row violates row-level security policy for table \"docs\"";
const SELECT: &str = "SELECT id FROM docs ORDER BY id";

/// docs: 1 alice/eng, 2 alice/ops, 3 bob/eng, 4 bob/ops. Row security is
/// enabled; no policy yet.
fn db() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for role in ["alice", "bob"] {
        db.execute(&format!("CREATE ROLE {role} LOGIN")).unwrap();
    }
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT, dept TEXT)")
        .unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON docs TO alice, bob")
        .unwrap();
    db.execute(
        "INSERT INTO docs VALUES (1, 'alice', 'eng'), (2, 'alice', 'ops'), (3, 'bob', 'eng'), (4, 'bob', 'ops')",
    )
    .unwrap();
    db.execute("ALTER TABLE docs ENABLE ROW LEVEL SECURITY").unwrap();
    db
}

/// A policy whose subquery refers to the row being checked is evaluated for
/// each row, on reads and on every write, through both statement families.
#[test]
fn a_policy_subquery_that_refers_to_the_row_is_evaluated_per_row() {
    let db = db();
    db.execute("CREATE TABLE members (member TEXT, dept TEXT)").unwrap();
    db.execute("GRANT SELECT ON members TO alice, bob").unwrap();
    db.execute("INSERT INTO members VALUES ('alice', 'ops'), ('bob', 'eng')")
        .unwrap();
    db.execute(
        "CREATE POLICY by_membership ON docs USING \
         (EXISTS (SELECT 1 FROM members m WHERE m.member = current_user AND m.dept = docs.dept))",
    )
    .unwrap();
    let alice = session(&db, "alice");
    let bob = session(&db, "bob");
    assert_eq!(ids(&db, alice, SELECT), vec![2, 4]);
    assert_eq!(ids(&db, bob, SELECT), vec![1, 3]);

    // UPDATE and DELETE reach only the visible rows.
    assert_eq!(
        db.execute_for_session(alice, "UPDATE docs SET owner = owner").unwrap(),
        2
    );
    assert_eq!(
        db.execute_params_for_session(bob, "UPDATE docs SET owner = owner WHERE id > $1", &[Value::Int4(0)])
            .unwrap(),
        2
    );

    // INSERT: the new row's own dept decides.
    let e = db
        .execute_for_session(alice, "INSERT INTO docs VALUES (50, 'alice', 'eng')")
        .expect_err("a row of a dept alice is not a member of")
        .to_string();
    assert!(e.contains(VIOLATION), "{e}");
    let e = db
        .execute_params_for_session(
            alice,
            "INSERT INTO docs VALUES ($1, 'alice', $2)",
            &[Value::Int4(50), Value::String("eng".into())],
        )
        .expect_err("a row of a dept alice is not a member of (params)")
        .to_string();
    assert!(e.contains(VIOLATION), "{e}");
    assert_eq!(
        db.execute_for_session(alice, "INSERT INTO docs VALUES (51, 'alice', 'ops')")
            .unwrap(),
        1
    );
    assert_eq!(
        db.execute_params_for_session(
            bob,
            "INSERT INTO docs VALUES ($1, 'bob', $2)",
            &[Value::Int4(52), Value::String("eng".into())],
        )
        .unwrap(),
        1
    );

    // UPDATE: the row after the assignment must pass as well.
    let sql = "UPDATE docs SET dept = 'eng' WHERE id = 2";
    let e = db.execute_for_session(alice, sql).expect_err(sql).to_string();
    assert!(e.contains(VIOLATION), "{e}");
    let e = db
        .execute_params_for_session(
            alice,
            "UPDATE docs SET dept = $1 WHERE id = 2",
            &[Value::String("eng".into())],
        )
        .expect_err(sql)
        .to_string();
    assert!(e.contains(VIOLATION), "{e} (params)");

    // DELETE: only the visible rows.
    assert_eq!(
        db.execute_for_session(alice, "DELETE FROM docs WHERE id > 50").unwrap(),
        1
    );
    assert_eq!(
        db.execute_params_for_session(bob, "DELETE FROM docs WHERE id > $1", &[Value::Int4(50)])
            .unwrap(),
        1
    );
    assert_eq!(all_ids(&db), vec![1, 2, 3, 4]);
    let dept = db.query("SELECT dept FROM docs WHERE id = 2", &[]).unwrap();
    assert_eq!(dept[0].values[0], Value::String("ops".into()));
}

/// An `INSERT … RETURNING` reads back the rows it wrote: a row the role could
/// not read is refused (PostgreSQL's rule), never returned. Without
/// `RETURNING` the same row is written.
#[test]
fn insert_returning_refuses_a_row_the_role_could_not_read() {
    let db = db();
    db.execute("CREATE POLICY read_own ON docs FOR SELECT USING (owner = current_user)")
        .unwrap();
    db.execute("CREATE POLICY add_any ON docs FOR INSERT WITH CHECK (true)")
        .unwrap();
    let alice = session(&db, "alice");

    assert_eq!(
        db.execute_for_session(alice, "INSERT INTO docs VALUES (10, 'bob', 'eng')")
            .unwrap(),
        1
    );
    let sql = "INSERT INTO docs VALUES (11, 'bob', 'eng') RETURNING id";
    let e = db.execute_returning_for_session(alice, sql).expect_err(sql).to_string();
    assert!(e.contains(VIOLATION), "{e}");
    let e = db
        .execute_params_returning_for_session(
            alice,
            "INSERT INTO docs VALUES ($1, 'bob', 'eng') RETURNING id",
            &[Value::Int4(12)],
        )
        .expect_err(sql)
        .to_string();
    assert!(e.contains(VIOLATION), "{e} (params)");
    let e = db
        .execute_returning_for_session(alice, "INSERT INTO docs SELECT 13, 'bob', 'eng' RETURNING id")
        .expect_err("INSERT … SELECT … RETURNING")
        .to_string();
    assert!(e.contains(VIOLATION), "{e} (INSERT … SELECT)");

    // A row the role can read comes back.
    let (count, rows) = db
        .execute_returning_for_session(alice, "INSERT INTO docs VALUES (14, 'alice', 'eng') RETURNING id")
        .unwrap();
    assert_eq!((count, int(&rows[0].values[0])), (1, 14));
    let (count, rows) = db
        .execute_params_returning_for_session(
            alice,
            "INSERT INTO docs VALUES ($1, 'alice', 'eng') RETURNING id",
            &[Value::Int4(15)],
        )
        .unwrap();
    assert_eq!((count, int(&rows[0].values[0])), (1, 15));
    assert_eq!(all_ids(&db), vec![1, 2, 3, 4, 10, 14, 15]);
}
