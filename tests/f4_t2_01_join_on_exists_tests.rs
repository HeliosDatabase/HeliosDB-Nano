#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::{EmbeddedDatabase, Value};

fn seed_db() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().expect("in-memory database");
    db.execute("CREATE TABLE ja (id INT PRIMARY KEY, k INT)")
        .expect("create ja");
    db.execute("CREATE TABLE jb (id INT PRIMARY KEY, k INT)")
        .expect("create jb");
    db.execute("CREATE TABLE jc (k INT, flag INT)")
        .expect("create jc");
    db.execute("INSERT INTO ja VALUES (1, 10), (2, 20)")
        .expect("seed ja");
    db.execute("INSERT INTO jb VALUES (1, 10), (2, 20)")
        .expect("seed jb");
    db.execute("INSERT INTO jc VALUES (10, 1)")
        .expect("seed jc");
    db
}

fn assert_refused_0a000(db: &EmbeddedDatabase, sql: &str) {
    for (params_mode, label) in [(false, "text"), (true, "params")] {
        let res = if params_mode {
            db.query_params(sql, &[])
        } else {
            db.query(sql, &[])
        };
        match res {
            Ok(rows) => panic!("[{label}] `{sql}` must not silently succeed, got {} rows", rows.len()),
            Err(err) => {
                let msg = err.to_string();
                assert!(
                    msg.contains("correlated subquery in JOIN ... ON is not supported"),
                    "[{label}] `{sql}` expected 0A000 correlated JOIN ... ON error, got: {msg}"
                );
                assert_eq!(
                    heliosdb_nano::protocol::postgres::handler::sqlstate_for_error(&err),
                    "0A000",
                    "[{label}] expected SQLSTATE 0A000"
                );
            }
        }
    }
}

#[test]
fn correlated_exists_and_not_exists_in_join_on_refused_with_0a000() {
    let db = seed_db();

    // Correlated EXISTS in INNER JOIN ... ON must never silently return 0 rows.
    assert_refused_0a000(
        &db,
        "SELECT ja.id, jb.id FROM ja JOIN jb ON ja.id = jb.id AND EXISTS (SELECT 1 FROM jc WHERE jc.k = ja.k)",
    );

    // Correlated NOT EXISTS in LEFT JOIN ... ON must never silently return true for all rows.
    assert_refused_0a000(
        &db,
        "SELECT ja.id, jb.id FROM ja LEFT JOIN jb ON ja.id = jb.id AND NOT EXISTS (SELECT 1 FROM jc WHERE jc.k = ja.k)",
    );

    // Real-name outer correlation with inner alias must also be refused with 0A000.
    assert_refused_0a000(
        &db,
        "SELECT jc.k, jb.id FROM jc JOIN jb ON jc.k = jb.k AND EXISTS (SELECT 1 FROM jc AS inner_jc WHERE inner_jc.k = jc.k)",
    );

    // Even when the inner table is empty, correlated EXISTS in JOIN ... ON must be refused.
    db.execute("DELETE FROM jc").expect("clear jc");
    assert_refused_0a000(
        &db,
        "SELECT ja.id, jb.id FROM ja LEFT JOIN jb ON ja.id = jb.id AND NOT EXISTS (SELECT 1 FROM jc WHERE jc.k = ja.k)",
    );
}

#[test]
fn uncorrelated_exists_in_join_on_and_correlated_where_still_work() {
    let db = seed_db();

    // Uncorrelated EXISTS in JOIN ... ON works as before.
    let rows = db
        .query(
            "SELECT ja.id, jb.id FROM ja JOIN jb ON ja.id = jb.id AND EXISTS (SELECT 1 FROM jc WHERE jc.flag = 1) ORDER BY ja.id",
            &[],
        )
        .expect("uncorrelated EXISTS in JOIN ... ON");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].values, vec![Value::Int4(1), Value::Int4(1)]);
    assert_eq!(rows[1].values, vec![Value::Int4(2), Value::Int4(2)]);

    // Uncorrelated NOT EXISTS with matching row in jc evaluates to false.
    let rows = db
        .query(
            "SELECT ja.id, jb.id FROM ja JOIN jb ON ja.id = jb.id AND NOT EXISTS (SELECT 1 FROM jc WHERE jc.flag = 1)",
            &[],
        )
        .expect("uncorrelated NOT EXISTS in JOIN ... ON");
    assert_eq!(rows.len(), 0);

    // Correlated EXISTS in WHERE continues to evaluate accurately per outer row.
    let rows = db
        .query(
            "SELECT ja.id FROM ja WHERE EXISTS (SELECT 1 FROM jc WHERE jc.k = ja.k)",
            &[],
        )
        .expect("correlated EXISTS in WHERE");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values, vec![Value::Int4(1)]);
}
