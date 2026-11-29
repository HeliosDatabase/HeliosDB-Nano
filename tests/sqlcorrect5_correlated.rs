#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
//! v05.4, the neighbouring forms: a correlated subquery over the table of its
//! own outer query in every position. Expectations are PostgreSQL 18's answers,
//! worked out by hand from the documented semantics (the reference container
//! was not used): `acct` has groups 1 = {1,2}, 2 = {3,4,5}, 3 = {6}.

use heliosdb_nano::{EmbeddedDatabase, Tuple, Value};

fn db() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE acct (id INT PRIMARY KEY, grp INT, n INT)")
        .unwrap();
    db.execute("INSERT INTO acct VALUES (1,1,0),(2,1,0),(3,2,0),(4,2,0),(5,2,0),(6,3,0)")
        .unwrap();
    db
}

fn int(v: &Value) -> i64 {
    match v {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        other => panic!("not an integer: {other:?}"),
    }
}

fn rows(rows: Vec<Tuple>) -> Vec<Vec<i64>> {
    let mut out: Vec<Vec<i64>> = rows.iter().map(|r| r.values.iter().map(int).collect()).collect();
    out.sort();
    out
}

/// The text family and the bound-parameter family (`$1` is 0; the statement
/// adds `AND a.n = $1`, true on every row) must agree.
fn query_both(db: &EmbeddedDatabase, text: &str) -> Vec<Vec<i64>> {
    let plain_text = text.replace(" AND a.n = $1", "");
    assert!(!plain_text.contains('$'), "{plain_text}");
    let plain = rows(db.query(&plain_text, &[]).unwrap());
    if text.contains('$') {
        let bound = rows(db.query_params(text, &[Value::Int4(0)]).unwrap());
        assert_eq!(plain, bound, "text and params families differ for {text}");
    }
    plain
}

const PER_GROUP: [[i64; 2]; 6] = [[1, 2], [2, 2], [3, 3], [4, 3], [5, 3], [6, 1]];

fn per_group() -> Vec<Vec<i64>> {
    PER_GROUP.iter().map(|r| r.to_vec()).collect()
}

#[test]
fn select_list_scalar_both_families() {
    let db = db();
    let got = query_both(
        &db,
        "SELECT id, (SELECT COUNT(*) FROM acct AS a WHERE a.grp = acct.grp AND a.n = $1) FROM acct",
    );
    assert_eq!(got, per_group());
}

#[test]
fn select_list_scalar_with_where_on_the_outer_query() {
    let db = db();
    let got = query_both(
        &db,
        "SELECT id, (SELECT COUNT(*) FROM acct AS a WHERE a.grp = acct.grp AND a.n = $1) FROM acct WHERE id > 2",
    );
    assert_eq!(got, per_group().into_iter().filter(|r| r[0] > 2).collect::<Vec<_>>());
}

#[test]
fn three_levels_the_innermost_names_the_outermost_row() {
    let db = db();
    // Rows with another row of their group, and a row of their group with a
    // larger id: 1 (2), 3 (4, 5), 4 (5).
    let got = query_both(
        &db,
        "SELECT id FROM acct WHERE EXISTS (SELECT 1 FROM acct AS a WHERE a.grp = acct.grp AND a.id <> acct.id \
         AND EXISTS (SELECT 1 FROM acct AS b WHERE b.grp = a.grp AND b.id > acct.id) AND a.n = $1)",
    );
    assert_eq!(got, vec![vec![1], vec![3], vec![4]]);
}

#[test]
fn correlation_through_a_cte() {
    let db = db();
    let got = query_both(
        &db,
        "WITH c AS (SELECT id, grp, n FROM acct) \
         SELECT id, (SELECT COUNT(*) FROM c AS a WHERE a.grp = c.grp AND a.n = $1) FROM c",
    );
    assert_eq!(got, per_group());
}

#[test]
fn correlation_through_a_view() {
    let db = db();
    db.execute("CREATE VIEW v AS SELECT id, grp, n FROM acct").unwrap();
    let got = query_both(
        &db,
        "SELECT id, (SELECT COUNT(*) FROM v AS a WHERE a.grp = v.grp AND a.n = $1) FROM v",
    );
    assert_eq!(got, per_group());
}

#[test]
#[ignore = "5.0 package sql-correct, item 1 open: HAVING materialises its subqueries once (executor/mod.rs Aggregate having, materialize_subqueries), so a correlated subquery there reads acct.grp as the inner a.grp and keeps every group"]
fn correlation_in_having() {
    let db = db();
    // MAX(id) per group: 2, 5, 6.
    let got = query_both(
        &db,
        "SELECT grp FROM acct GROUP BY grp \
         HAVING (SELECT MAX(a.id) FROM acct AS a WHERE a.grp = acct.grp AND a.n = $1) > 4",
    );
    assert_eq!(got, vec![vec![2], vec![3]]);
}

#[test]
fn update_set_from_a_self_correlated_subquery() {
    let db = db();
    let count = db
        .execute("UPDATE acct SET n = (SELECT COUNT(*) FROM acct AS a WHERE a.grp = acct.grp)")
        .unwrap();
    assert_eq!(count, 6);
    assert_eq!(rows(db.query("SELECT id, n FROM acct", &[]).unwrap()), per_group());
}

#[test]
#[ignore = "5.0 package sql-correct, item 1 open: same known limit as tests/gh_issue_32.rs self_referencing_unaliased_target (an UNALIASED DML target named inside FROM acct AS a matches no row)"]
fn delete_where_exists_self_correlated() {
    let db = db();
    // A row with a larger id in its group goes: 1, 3, 4.
    let count = db
        .execute("DELETE FROM acct WHERE EXISTS (SELECT 1 FROM acct AS a WHERE a.grp = acct.grp AND a.id > acct.id)")
        .unwrap();
    assert_eq!(count, 3);
    assert_eq!(
        rows(db.query("SELECT id FROM acct", &[]).unwrap()),
        vec![vec![2], vec![5], vec![6]]
    );
}

#[test]
#[ignore = "5.0 package sql-correct, item 1 open: same known limit as tests/gh_issue_32.rs self_referencing_unaliased_target (an UNALIASED DML target named inside FROM acct AS a matches no row)"]
fn delete_where_exists_self_correlated_with_a_parameter() {
    let db = db();
    let count = db
        .execute_params(
            "DELETE FROM acct WHERE EXISTS (SELECT 1 FROM acct AS a WHERE a.grp = acct.grp AND a.id > acct.id AND a.n = $1)",
            &[Value::Int4(0)],
        )
        .unwrap();
    assert_eq!(count, 3);
    assert_eq!(
        rows(db.query("SELECT id FROM acct", &[]).unwrap()),
        vec![vec![2], vec![5], vec![6]]
    );
}

#[test]
fn limit_in_the_inner_query() {
    let db = db();
    let got = query_both(
        &db,
        "SELECT id, (SELECT a.id FROM acct AS a WHERE a.grp = acct.grp AND a.n = $1 ORDER BY a.id DESC LIMIT 1) FROM acct",
    );
    assert_eq!(
        got,
        vec![vec![1, 2], vec![2, 2], vec![3, 5], vec![4, 5], vec![5, 5], vec![6, 6]]
    );
}

#[test]
fn aggregate_next_to_the_outer_column() {
    let db = db();
    // MAX(id) of the row's group minus its own id.
    let got = query_both(
        &db,
        "SELECT id, (SELECT MAX(a.id) - acct.id FROM acct AS a WHERE a.grp = acct.grp AND a.n = $1) FROM acct",
    );
    assert_eq!(
        got,
        vec![vec![1, 1], vec![2, 0], vec![3, 2], vec![4, 1], vec![5, 0], vec![6, 0]]
    );
}

#[test]
fn select_list_scalar_under_order_by_limit() {
    let db = db();
    // `ORDER BY <primary key> LIMIT k` may be served by the ordered index
    // walk, which re-applies the select list after the scan.
    let got = query_both(
        &db,
        "SELECT id, (SELECT COUNT(*) FROM acct AS a WHERE a.grp = acct.grp AND a.n = $1) FROM acct ORDER BY id LIMIT 3",
    );
    assert_eq!(got, vec![vec![1, 2], vec![2, 2], vec![3, 3]]);
}

#[test]
fn a_subquery_over_the_same_view_names_its_own_rows() {
    let db = db();
    db.execute("CREATE VIEW v AS SELECT id, grp, n FROM acct").unwrap();
    // `v.id` inside the subquery is the subquery's own `v`, not the outer
    // row: the subquery is not correlated and answers 6 on every row.
    let got = rows(db.query("SELECT id, (SELECT MAX(v.id) FROM v) FROM v", &[]).unwrap());
    assert_eq!(got, (1..=6).map(|id| vec![id, 6]).collect::<Vec<_>>());
}
