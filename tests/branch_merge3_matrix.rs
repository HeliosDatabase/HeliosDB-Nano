#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Branch diff against the fork point, and the three-way MERGE BRANCH strategies.

use heliosdb_nano::{EmbeddedDatabase, Tuple, Value};

fn text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => "NULL".to_string(),
        other => other.to_string(),
    }
}

fn main_state(db: &EmbeddedDatabase) -> Vec<(i64, String)> {
    let mut rows: Vec<(i64, String)> = db
        .query("SELECT id, v FROM t", &[])
        .unwrap()
        .iter()
        .map(|row| {
            let id = match &row.values[0] {
                Value::Int4(v) => i64::from(*v),
                Value::Int8(v) => *v,
                other => panic!("id {other:?}"),
            };
            (id, text(&row.values[1]))
        })
        .collect();
    rows.sort();
    rows
}

/// Every cell of the change matrix: on the branch b, and on main after the fork.
fn matrix() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").unwrap();
    db.execute("INSERT INTO t VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e'),(6,'f')")
        .unwrap();
    db.execute("CREATE BRANCH b AS OF NOW").unwrap();
    db.execute("USE BRANCH b").unwrap();
    db.execute("UPDATE t SET v = 'b1' WHERE id = 1").unwrap(); // target: none
    db.execute("UPDATE t SET v = 'same' WHERE id = 2").unwrap(); // target: same
    db.execute("UPDATE t SET v = 'b3' WHERE id = 3").unwrap(); // target: different
    db.execute("DELETE FROM t WHERE id = 4").unwrap(); // target: updated
    db.execute("UPDATE t SET v = 'b5' WHERE id = 5").unwrap(); // target: deleted
    db.execute("INSERT INTO t VALUES (10, 'new')").unwrap(); // target: none
    db.execute("USE BRANCH main").unwrap();
    db.execute("UPDATE t SET v = 'same' WHERE id = 2").unwrap();
    db.execute("UPDATE t SET v = 'm3' WHERE id = 3").unwrap();
    db.execute("UPDATE t SET v = 'm4' WHERE id = 4").unwrap();
    db.execute("DELETE FROM t WHERE id = 5").unwrap();
    db.execute("UPDATE t SET v = 'm6' WHERE id = 6").unwrap(); // only on the target
    db
}

/// (key, change, conflict) of each diff row.
fn diff_cells(rows: &[Tuple]) -> Vec<(String, String, String)> {
    let mut cells: Vec<(String, String, String)> = rows
        .iter()
        .map(|row| (text(&row.values[1]), text(&row.values[3]), text(&row.values[7])))
        .collect();
    cells.sort();
    cells
}

fn expected_cells() -> Vec<(String, String, String)> {
    let mut cells: Vec<(String, String, String)> = [
        ("(id)=(1)", "update", "false"),
        ("(id)=(10)", "insert", "false"),
        ("(id)=(2)", "update", "false"),
        ("(id)=(3)", "update", "true"),
        ("(id)=(4)", "delete", "true"),
        ("(id)=(5)", "update", "true"),
    ]
    .iter()
    .map(|(k, c, f)| ((*k).to_string(), (*c).to_string(), (*f).to_string()))
    .collect();
    cells.sort();
    cells
}

#[test]
fn diff_reports_every_cell_of_the_matrix_against_the_fork_point() {
    let db = matrix();
    let rows = db.query("SELECT * FROM hdb_branch_diff('b', 'main')", &[]).unwrap();
    assert_eq!(diff_cells(&rows), expected_cells());
    let row3 = rows.iter().find(|row| text(&row.values[1]) == "(id)=(3)").unwrap();
    assert_eq!(text(&row3.values[2]), r#"{"id":3}"#);
    assert_eq!(text(&row3.values[4]), r#"{"id":3,"v":"c"}"#);
    assert_eq!(text(&row3.values[5]), r#"{"id":3,"v":"b3"}"#);
    assert_eq!(text(&row3.values[6]), r#"{"id":3,"v":"m3"}"#);

    // The table argument, and the alias.
    let only = db
        .query("SELECT * FROM hdb_branch_diff('b', 'main', 't')", &[])
        .unwrap();
    assert_eq!(only.len(), 6);
    let alias = db.query("SELECT * FROM pg_compare_branches('b', 'main')", &[]).unwrap();
    assert_eq!(diff_cells(&alias), expected_cells());

    let summary = db
        .query("SELECT * FROM hdb_branch_diff_summary('b', 'main')", &[])
        .unwrap();
    assert_eq!(summary.len(), 1);
    assert_eq!(
        summary[0].values,
        vec![
            Value::String("t".into()),
            Value::Int8(1),
            Value::Int8(4),
            Value::Int8(1),
            Value::Int8(3)
        ]
    );
}

#[test]
fn diff_takes_parameters_and_refuses_an_unknown_branch() {
    let db = matrix();
    let rows = db
        .query_params(
            "SELECT * FROM hdb_branch_diff_summary($1, $2)",
            &[Value::String("b".into()), Value::String("main".into())],
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert!(db.query("SELECT * FROM hdb_branch_diff('nope', 'main')", &[]).is_err());
}

#[test]
fn default_merge_refuses_conflicts_and_changes_nothing() {
    let db = matrix();
    let before = main_state(&db);
    let err = db.execute("MERGE BRANCH b INTO main").unwrap_err().to_string();
    assert!(err.contains("3 conflicting row(s)"), "{err}");
    assert!(err.contains("dry_run"), "{err}");
    assert_eq!(main_state(&db), before);
    let err = db
        .execute("MERGE BRANCH b INTO main WITH (strategy = 'fail')")
        .unwrap_err()
        .to_string();
    assert!(err.contains("3 conflicting row(s)"), "{err}");
    assert_eq!(main_state(&db), before);
    // The branch is still active and still says the same.
    let rows = db.query("SELECT * FROM hdb_branch_diff('b', 'main')", &[]).unwrap();
    assert_eq!(diff_cells(&rows), expected_cells());
}

#[test]
fn dry_run_reports_the_diff_and_changes_nothing() {
    let db = matrix();
    let before = main_state(&db);
    let rows = db.query("MERGE BRANCH b INTO main WITH (dry_run = true)", &[]).unwrap();
    assert_eq!(diff_cells(&rows), expected_cells());
    db.execute("MERGE BRANCH b INTO main WITH (dry_run = true)").unwrap();
    assert_eq!(main_state(&db), before);
}

#[test]
fn target_wins_keeps_the_targets_rows_and_carries_the_rest() {
    let db = matrix();
    db.execute("MERGE BRANCH b INTO main WITH (strategy = 'target_wins')")
        .unwrap();
    let expected: Vec<(i64, String)> = vec![
        (1, "b1".into()),
        (2, "same".into()),
        (3, "m3".into()),
        (4, "m4".into()),
        (6, "m6".into()),
        (10, "new".into()),
    ];
    assert_eq!(main_state(&db), expected);
}

#[test]
fn source_wins_takes_the_branchs_rows() {
    let db = matrix();
    db.execute("MERGE BRANCH b INTO main WITH (strategy = 'source_wins')")
        .unwrap();
    let expected: Vec<(i64, String)> = vec![
        (1, "b1".into()),
        (2, "same".into()),
        (3, "b3".into()),
        (5, "b5".into()),
        (6, "m6".into()),
        (10, "new".into()),
    ];
    assert_eq!(main_state(&db), expected);
}

#[test]
fn a_merge_without_conflicts_still_merges_by_default() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").unwrap();
    db.execute("INSERT INTO t VALUES (1,'a'),(2,'b')").unwrap();
    db.execute("CREATE BRANCH b AS OF NOW").unwrap();
    db.execute("USE BRANCH b").unwrap();
    db.execute("UPDATE t SET v = 'b1' WHERE id = 1").unwrap();
    db.execute("USE BRANCH main").unwrap();
    db.execute("UPDATE t SET v = 'm2' WHERE id = 2").unwrap();
    db.execute("MERGE BRANCH b INTO main").unwrap();
    assert_eq!(main_state(&db), vec![(1, "b1".into()), (2, "m2".into())]);
}

#[test]
fn manual_strategy_is_refused_explicitly() {
    let db = matrix();
    let err = db
        .execute("MERGE BRANCH b INTO main WITH (strategy = 'manual')")
        .unwrap_err()
        .to_string();
    assert!(err.contains("not supported yet"), "{err}");
}

#[test]
fn composite_key_and_no_key_tables() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE c (a TEXT, b INT, v INT, PRIMARY KEY (a, b))")
        .unwrap();
    db.execute("CREATE TABLE n (v INT)").unwrap();
    db.execute("INSERT INTO c VALUES ('x', 1, 1)").unwrap();
    db.execute("INSERT INTO n VALUES (1)").unwrap();
    db.execute("CREATE BRANCH b AS OF NOW").unwrap();
    db.execute("USE BRANCH b").unwrap();
    db.execute("UPDATE c SET v = 2 WHERE a = 'x'").unwrap();
    db.execute("UPDATE n SET v = 2").unwrap();
    db.execute("USE BRANCH main").unwrap();
    let rows = db.query("SELECT * FROM hdb_branch_diff('b', 'main')", &[]).unwrap();
    assert_eq!(rows.len(), 2, "{rows:?}");
    let c = rows.iter().find(|row| text(&row.values[0]) == "c").unwrap();
    assert_eq!(text(&c.values[1]), '"(a, b)=('x', 1)");
    assert_eq!(c.values[8], Value::Null);
    let n = rows.iter().find(|row| text(&row.values[0]) == "n").unwrap();
    assert!(text(&n.values[1]).starts_with("row "), "{n:?}");
    assert!(text(&n.values[8]).contains("no primary key"), "{n:?}");
}
