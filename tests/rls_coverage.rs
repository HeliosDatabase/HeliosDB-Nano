//! Every way a statement can read a table is filtered: one case per plan
//! shape, each through the text family and the parameter family, as a role
//! that may see only its own rows.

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
        Value::Null => -1,
        other => panic!("not an integer: {other:?}"),
    }
}

fn session(db: &EmbeddedDatabase, user: &str) -> SessionId {
    db.create_session(user, IsolationLevel::ReadCommitted).unwrap()
}

/// First column of every row, through both statement families.
fn ids(db: &EmbeddedDatabase, s: SessionId, sql: &str) -> Vec<i64> {
    let (text_rows, _) = db
        .query_with_columns_for_session(s, sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let text: Vec<i64> = text_rows.iter().map(|r| int(&r.values[0])).collect();
    let params: Vec<i64> = db
        .query_params_for_session(s, sql, &[])
        .unwrap_or_else(|e| panic!("{sql} (params): {e}"))
        .iter()
        .map(|r| int(&r.values[0]))
        .collect();
    assert_eq!(text, params, "the two statement families disagree on `{sql}`");
    text
}

fn all(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| int(&r.values[0]))
        .collect()
}

/// docs: 1, 2 alice; 3, 4 bob; 5 carol. tags: one per doc, unprotected.
/// alice and bob see their own docs.
fn db() -> (EmbeddedDatabase, SessionId, SessionId) {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for role in ["alice", "bob"] {
        db.execute(&format!("CREATE ROLE {role} LOGIN")).unwrap();
    }
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT, dept TEXT, parent INT)")
        .unwrap();
    db.execute(
        "INSERT INTO docs VALUES (1, 'alice', 'eng', NULL), (2, 'alice', 'ops', 1), (3, 'bob', 'eng', 1), \
         (4, 'bob', 'ops', 3), (5, 'carol', 'eng', 2)",
    )
    .unwrap();
    db.execute("CREATE INDEX docs_dept ON docs (dept)").unwrap();
    db.execute("CREATE TABLE tags (doc_id INT PRIMARY KEY, tag TEXT)")
        .unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON docs, tags TO alice, bob")
        .unwrap();
    db.execute("GRANT CREATE ON SCHEMA public TO alice, bob")
        .unwrap();
    db.execute("INSERT INTO tags VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')")
        .unwrap();
    db.execute("ALTER TABLE docs ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY own ON docs USING (owner = current_user)")
        .unwrap();
    let alice = session(&db, "alice");
    let bob = session(&db, "bob");
    (db, alice, bob)
}

#[test]
fn scans_filters_projections_and_fast_paths() {
    let (db, alice, bob) = db();
    for (sql, expected) in [
        ("SELECT id FROM docs ORDER BY id", vec![1, 2]),
        ("SELECT * FROM docs ORDER BY id", vec![1, 2]),
        ("SELECT id FROM docs WHERE dept = 'eng' ORDER BY id", vec![1]),
        // A projection without the policy's column.
        ("SELECT id, dept FROM docs ORDER BY id", vec![1, 2]),
        // Primary-key point and range reads, the paths that skip the planner.
        ("SELECT id FROM docs WHERE id = 1", vec![1]),
        ("SELECT id FROM docs WHERE id = 3", vec![]),
        ("SELECT id FROM docs WHERE id IN (2, 3, 4)", vec![2]),
        ("SELECT id FROM docs WHERE id BETWEEN 2 AND 5 ORDER BY id", vec![2]),
        ("SELECT id FROM docs WHERE id > 1 ORDER BY id LIMIT 10", vec![2]),
        ("SELECT count(*) FROM docs", vec![2]),
        ("SELECT count(*) FROM docs WHERE dept = 'eng'", vec![1]),
        ("SELECT max(id) FROM docs", vec![2]),
        (
            "SELECT DISTINCT parent FROM docs WHERE parent IS NOT NULL ORDER BY 1",
            vec![1],
        ),
        ("SELECT count(*) FROM docs GROUP BY dept ORDER BY 1", vec![1, 1]),
        ("SELECT id FROM docs ORDER BY id DESC LIMIT 1", vec![2]),
        ("SELECT id FROM docs ORDER BY id OFFSET 1", vec![2]),
        ("SELECT row_number() OVER (ORDER BY id) FROM docs", vec![1, 2]),
    ] {
        assert_eq!(ids(&db, alice, sql), expected, "{sql}");
    }
    assert_eq!(ids(&db, bob, "SELECT id FROM docs WHERE id = 3"), vec![3]);
    assert_eq!(ids(&db, bob, "SELECT id FROM docs WHERE id = 1"), Vec::<i64>::new());
    assert_eq!(ids(&db, bob, "SELECT count(*) FROM docs"), vec![2]);
    // A bound parameter on the primary key.
    for (id, expected) in [(1, vec![1]), (3, vec![])] {
        let rows = db
            .query_params_for_session(alice, "SELECT id FROM docs WHERE id = $1", &[Value::Int4(id)])
            .unwrap();
        assert_eq!(rows.iter().map(|r| int(&r.values[0])).collect::<Vec<_>>(), expected);
    }
}

#[test]
fn joins() {
    let (db, alice, _) = db();
    for (sql, expected) in [
        (
            "SELECT d.id FROM docs d JOIN tags t ON t.doc_id = d.id ORDER BY d.id",
            vec![1, 2],
        ),
        (
            "SELECT t.doc_id FROM tags t JOIN docs d ON t.doc_id = d.id ORDER BY 1",
            vec![1, 2],
        ),
        // The outer side is unprotected: its rows stay, the protected side is NULL.
        (
            "SELECT count(d.id) FROM tags t LEFT JOIN docs d ON t.doc_id = d.id",
            vec![2],
        ),
        (
            "SELECT count(*) FROM tags t LEFT JOIN docs d ON t.doc_id = d.id",
            vec![5],
        ),
        // The table read twice: both reads are filtered.
        (
            "SELECT c.id FROM docs c JOIN docs p ON c.parent = p.id ORDER BY c.id",
            vec![2],
        ),
        ("SELECT count(*) FROM docs a, docs b", vec![4]),
        (
            "SELECT d.id FROM docs d, tags t WHERE t.doc_id = d.id AND t.tag > 'a' ORDER BY 1",
            vec![2],
        ),
    ] {
        assert_eq!(ids(&db, alice, sql), expected, "{sql}");
    }
}

#[test]
fn subqueries_in_every_clause() {
    let (db, alice, _) = db();
    for (sql, expected) in [
        (
            "SELECT doc_id FROM tags WHERE doc_id IN (SELECT id FROM docs) ORDER BY 1",
            vec![1, 2],
        ),
        (
            "SELECT doc_id FROM tags WHERE doc_id NOT IN (SELECT id FROM docs) ORDER BY 1",
            vec![3, 4, 5],
        ),
        (
            "SELECT doc_id FROM tags t WHERE EXISTS (SELECT 1 FROM docs d WHERE d.id = t.doc_id) ORDER BY 1",
            vec![1, 2],
        ),
        ("SELECT (SELECT count(*) FROM docs)", vec![2]),
        (
            "SELECT doc_id FROM tags WHERE doc_id = (SELECT max(id) FROM docs)",
            vec![2],
        ),
        ("SELECT s.id FROM (SELECT id FROM docs) AS s ORDER BY 1", vec![1, 2]),
        (
            "SELECT count(*) FROM (SELECT id FROM docs WHERE dept = 'eng') AS s",
            vec![1],
        ),
        // HAVING: the count is of the rows alice sees (2), and docs 3 is not hers.
        (
            "SELECT doc_id FROM tags GROUP BY doc_id HAVING max(doc_id) <= (SELECT count(*) FROM docs) ORDER BY 1",
            vec![1, 2],
        ),
        (
            "SELECT doc_id FROM tags GROUP BY doc_id HAVING EXISTS (SELECT 1 FROM docs WHERE id = 3) ORDER BY 1",
            vec![],
        ),
        (
            "SELECT CASE WHEN doc_id IN (SELECT id FROM docs) THEN 1 ELSE 0 END FROM tags ORDER BY doc_id",
            vec![1, 1, 0, 0, 0],
        ),
    ] {
        assert_eq!(ids(&db, alice, sql), expected, "{sql}");
    }
}

#[test]
fn common_table_expressions() {
    let (db, alice, _) = db();
    for (sql, expected) in [
        (
            "WITH mine AS (SELECT id FROM docs) SELECT id FROM mine ORDER BY id",
            vec![1, 2],
        ),
        (
            "WITH mine AS (SELECT id FROM docs), n AS (SELECT count(*) AS c FROM mine) SELECT c FROM n",
            vec![2],
        ),
        (
            "WITH RECURSIVE tree AS (SELECT id, parent FROM docs WHERE parent IS NULL \
             UNION ALL SELECT d.id, d.parent FROM docs d JOIN tree t ON d.parent = t.id) \
             SELECT id FROM tree ORDER BY id",
            vec![1, 2],
        ),
    ] {
        assert_eq!(ids(&db, alice, sql), expected, "{sql}");
    }
}

#[test]
fn set_operations() {
    let (db, alice, _) = db();
    for (sql, expected) in [
        (
            "SELECT id FROM docs UNION ALL SELECT id FROM docs ORDER BY 1",
            vec![1, 1, 2, 2],
        ),
        (
            "SELECT id FROM docs UNION SELECT doc_id FROM tags WHERE doc_id = 5 ORDER BY 1",
            vec![1, 2, 5],
        ),
        (
            "SELECT doc_id FROM tags INTERSECT SELECT id FROM docs ORDER BY 1",
            vec![1, 2],
        ),
        (
            "SELECT doc_id FROM tags EXCEPT SELECT id FROM docs ORDER BY 1",
            vec![3, 4, 5],
        ),
    ] {
        assert_eq!(ids(&db, alice, sql), expected, "{sql}");
    }
}

#[test]
fn insert_select_reads_only_visible_rows() {
    let (db, alice, bob) = db();
    db.execute("CREATE TABLE copy_text (id INT PRIMARY KEY)").unwrap();
    db.execute("CREATE TABLE copy_params (id INT PRIMARY KEY)").unwrap();
    db.execute("GRANT SELECT, INSERT ON copy_text, copy_params TO alice, bob")
        .unwrap();
    assert_eq!(
        db.execute_for_session(alice, "INSERT INTO copy_text SELECT id FROM docs")
            .unwrap(),
        2
    );
    assert_eq!(
        db.execute_params_for_session(bob, "INSERT INTO copy_params SELECT id FROM docs", &[])
            .unwrap(),
        2
    );
    assert_eq!(all(&db, "SELECT id FROM copy_text ORDER BY id"), vec![1, 2]);
    assert_eq!(all(&db, "SELECT id FROM copy_params ORDER BY id"), vec![3, 4]);
    // CREATE TABLE AS likewise.
    db.execute_for_session(alice, "CREATE TABLE snapshot_of_docs AS SELECT id FROM docs")
        .unwrap();
    assert_eq!(all(&db, "SELECT id FROM snapshot_of_docs ORDER BY id"), vec![1, 2]);
}

#[test]
fn update_and_delete_predicates_and_sources() {
    let (db, alice, bob) = db();
    // A subquery over the protected table in the WHERE clause of a write to
    // another table.
    assert_eq!(
        db.execute_for_session(
            alice,
            "UPDATE tags SET tag = 'mine' WHERE doc_id IN (SELECT id FROM docs)"
        )
        .unwrap(),
        2
    );
    assert_eq!(
        db.execute_params_for_session(bob, "DELETE FROM tags WHERE doc_id IN (SELECT id FROM docs)", &[])
            .unwrap(),
        2
    );
    assert_eq!(all(&db, "SELECT doc_id FROM tags ORDER BY 1"), vec![1, 2, 5]);
    // A subquery in SET.
    db.execute_for_session(
        alice,
        "UPDATE tags SET tag = (SELECT count(*)::text FROM docs) WHERE doc_id = 5",
    )
    .unwrap();
    let tag = db.query("SELECT tag FROM tags WHERE doc_id = 5", &[]).unwrap();
    assert_eq!(tag[0].values[0], Value::String("2".to_string()));
    // The target itself: a primary-key write to an invisible row changes nothing.
    assert_eq!(
        db.execute_for_session(alice, "UPDATE docs SET dept = 'x' WHERE id = 3")
            .unwrap(),
        0
    );
    assert_eq!(
        db.execute_params_for_session(alice, "UPDATE docs SET dept = 'x' WHERE id = $1", &[Value::Int4(3)])
            .unwrap(),
        0
    );
    assert_eq!(
        db.execute_for_session(alice, "DELETE FROM docs WHERE id = 3").unwrap(),
        0
    );
    assert_eq!(
        db.execute_params_for_session(alice, "DELETE FROM docs WHERE id = $1", &[Value::Int4(4)])
            .unwrap(),
        0
    );
    assert_eq!(
        db.execute_for_session(alice, "DELETE FROM docs WHERE id IN (2, 3, 4)")
            .unwrap(),
        1
    );
    assert_eq!(all(&db, "SELECT id FROM docs ORDER BY id"), vec![1, 3, 4, 5]);
    assert_eq!(all(&db, "SELECT id FROM docs WHERE dept = 'x'"), Vec::<i64>::new());
}

#[test]
fn returning_shows_only_rows_the_statement_could_touch() {
    let (db, alice, bob) = db();
    let (count, rows) = db
        .execute_returning_for_session(alice, "UPDATE docs SET dept = 'r' RETURNING id")
        .unwrap();
    assert_eq!(count, 2);
    let mut seen: Vec<i64> = rows.iter().map(|r| int(&r.values[0])).collect();
    seen.sort_unstable();
    assert_eq!(seen, vec![1, 2]);
    let (count, rows) = db
        .execute_params_returning_for_session(bob, "DELETE FROM docs WHERE id > $1 RETURNING id", &[Value::Int4(0)])
        .unwrap();
    assert_eq!(count, 2);
    let mut seen: Vec<i64> = rows.iter().map(|r| int(&r.values[0])).collect();
    seen.sort_unstable();
    assert_eq!(seen, vec![3, 4]);
    assert_eq!(all(&db, "SELECT id FROM docs ORDER BY id"), vec![1, 2, 5]);
}

#[test]
fn on_conflict_do_update_cannot_reach_an_invisible_row() {
    let (db, alice, _) = db();
    // Row 3 is bob's. alice's upsert onto it is an error, as in PostgreSQL
    // (it used to be skipped silently), and changes nothing.
    let sql = "INSERT INTO docs VALUES (3, 'alice', 'eng', NULL) ON CONFLICT (id) DO UPDATE SET owner = 'alice'";
    let e = db.execute_for_session(alice, sql).expect_err(sql).to_string();
    assert!(
        e.contains("violates row-level security policy (USING expression) for table \"docs\""),
        "{e}"
    );
    let owner = db.query("SELECT owner FROM docs WHERE id = 3", &[]).unwrap();
    assert_eq!(owner[0].values[0], Value::String("bob".to_string()));
    let sql = "INSERT INTO docs VALUES (4, 'alice', 'eng', NULL) ON CONFLICT (id) DO UPDATE SET owner = $1";
    let e = db
        .execute_params_for_session(alice, sql, &[Value::String("alice".into())])
        .expect_err(sql)
        .to_string();
    assert!(
        e.contains("violates row-level security policy (USING expression) for table \"docs\""),
        "{e} (params)"
    );
    let owner = db.query("SELECT owner FROM docs WHERE id = 4", &[]).unwrap();
    assert_eq!(owner[0].values[0], Value::String("bob".to_string()));
    // A row the role can see is updated.
    assert_eq!(
        db.execute_for_session(
            alice,
            "INSERT INTO docs VALUES (1, 'alice', 'eng', NULL) ON CONFLICT (id) DO UPDATE SET dept = 'up'"
        )
        .unwrap(),
        1
    );
}

#[test]
fn prepared_statements_are_filtered_when_they_run() {
    let (db, alice, bob) = db();
    db.execute_for_session(alice, "PREPARE by_id AS SELECT id FROM docs WHERE id = $1")
        .unwrap();
    let (rows, _) = db.query_with_columns_for_session(alice, "EXECUTE by_id(1)").unwrap();
    assert_eq!(rows.len(), 1);
    let (rows, _) = db.query_with_columns_for_session(alice, "EXECUTE by_id(3)").unwrap();
    assert_eq!(rows.len(), 0);
    db.execute_for_session(bob, "PREPARE by_id AS SELECT id FROM docs WHERE id = $1")
        .unwrap();
    let (rows, _) = db.query_with_columns_for_session(bob, "EXECUTE by_id(3)").unwrap();
    assert_eq!(rows.len(), 1);
    let (rows, _) = db.query_with_columns_for_session(bob, "EXECUTE by_id(1)").unwrap();
    assert_eq!(rows.len(), 0);
}

#[test]
fn a_read_inside_a_transaction_is_filtered() {
    let (db, alice, _) = db();
    db.begin_transaction_for_session(alice).unwrap();
    assert_eq!(ids(&db, alice, "SELECT id FROM docs ORDER BY id"), vec![1, 2]);
    assert_eq!(ids(&db, alice, "SELECT id FROM docs WHERE id = 3"), Vec::<i64>::new());
    db.execute_for_session(alice, "INSERT INTO docs VALUES (10, 'alice', 'eng', NULL)")
        .unwrap();
    assert_eq!(ids(&db, alice, "SELECT id FROM docs ORDER BY id"), vec![1, 2, 10]);
    db.commit_transaction_for_session(alice).unwrap();
    assert_eq!(ids(&db, alice, "SELECT count(*) FROM docs"), vec![3]);
}

#[test]
fn foreign_key_checks_are_not_subject_to_policies() {
    let (db, alice, _) = db();
    db.execute("CREATE TABLE refs (id INT PRIMARY KEY, doc_id INT REFERENCES docs(id))")
        .unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON refs TO alice, bob")
        .unwrap();
    // Row 3 exists but alice cannot see it: the reference is still valid …
    db.execute_for_session(alice, "INSERT INTO refs VALUES (1, 3)").unwrap();
    db.execute_params_for_session(alice, "INSERT INTO refs VALUES (2, 4)", &[])
        .unwrap();
    // … and a row that does not exist is still refused.
    assert!(db
        .execute_for_session(alice, "INSERT INTO refs VALUES (3, 99)")
        .is_err());
    // A referenced row cannot be deleted from under a reference, visible or not.
    db.execute_for_session(alice, "INSERT INTO refs VALUES (4, 1)").unwrap();
    assert!(db.execute_for_session(alice, "DELETE FROM docs WHERE id = 1").is_err());
}

#[test]
fn time_travel_reads_are_filtered() {
    let (db, alice, _) = db();
    // `AS OF TIMESTAMP` resolves to whole seconds: leave more than one second
    // on each side of the moment asked for.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let now = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S%.6f").to_string();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    db.execute("INSERT INTO docs VALUES (20, 'alice', 'eng', NULL), (21, 'bob', 'eng', NULL)")
        .unwrap();
    let sql = format!("SELECT id FROM docs AS OF TIMESTAMP '{now}' ORDER BY id");
    assert_eq!(ids(&db, alice, &sql), vec![1, 2]);
    assert_eq!(ids(&db, alice, "SELECT id FROM docs ORDER BY id"), vec![1, 2, 20]);
}

#[test]
fn a_branch_read_is_filtered() {
    let (db, alice, _) = db();
    db.execute("CREATE BRANCH scratch AS OF NOW").unwrap();
    db.execute_for_session(alice, "USE BRANCH scratch").unwrap();
    assert_eq!(ids(&db, alice, "SELECT id FROM docs ORDER BY id"), vec![1, 2]);
    assert_eq!(ids(&db, alice, "SELECT id FROM docs WHERE id = 3"), Vec::<i64>::new());
    assert_eq!(ids(&db, alice, "SELECT count(*) FROM docs"), vec![2]);
    // A write on the branch is checked like any other.
    let e = db
        .execute_for_session(alice, "INSERT INTO docs VALUES (30, 'bob', 'eng', NULL)")
        .unwrap_err()
        .to_string();
    assert!(e.contains("new row violates row-level security policy"), "{e}");
    assert_eq!(db.execute_for_session(alice, "UPDATE docs SET dept = 'b'").unwrap(), 2);
    db.execute_for_session(alice, "USE BRANCH main").unwrap();
}

#[test]
fn explain_does_not_show_unfiltered_rows() {
    let (db, alice, _) = db();
    let (rows, _) = db
        .query_with_columns_for_session(alice, "EXPLAIN ANALYZE SELECT id FROM docs")
        .unwrap();
    let text: String = rows.iter().map(|r| format!("{:?}\n", r.values)).collect();
    assert!(!text.contains("rows=5"), "{text}");
}

/// `UPDATE … FROM` and `DELETE … USING` name a second table. Whatever the
/// statement does with it, rows of the protected table that the role cannot
/// see never decide what is written.
#[test]
fn update_from_and_delete_using_never_act_on_invisible_rows() {
    let (db, alice, bob) = db();
    let before = db.query("SELECT doc_id, tag FROM tags ORDER BY doc_id", &[]).unwrap();
    // The protected table as the second table: only docs 1 and 2 may match.
    let _ = db.execute_for_session(
        alice,
        "UPDATE tags SET tag = d.owner FROM docs d WHERE d.id = tags.doc_id",
    );
    let _ = db.execute_params_for_session(
        bob,
        "UPDATE tags SET tag = d.dept FROM docs d WHERE d.id = tags.doc_id",
        &[],
    );
    let after = db.query("SELECT doc_id, tag FROM tags ORDER BY doc_id", &[]).unwrap();
    // Row 5 belongs to carol: neither role's statement may have touched its tag.
    assert_eq!(before[4].values, after[4].values, "a row matched an invisible doc");
    for (row, allowed) in after.iter().zip([
        vec!["a", "alice"],
        vec!["b", "alice"],
        vec!["c", "eng"],
        vec!["d", "ops"],
        vec!["e"],
    ]) {
        let Value::String(tag) = &row.values[1] else {
            panic!("tag is {:?}", row.values[1]);
        };
        assert!(allowed.contains(&tag.as_str()), "tag {tag} on {:?}", row.values[0]);
    }
    let _ = db.execute_for_session(alice, "DELETE FROM tags USING docs d WHERE d.id = tags.doc_id");
    let left = all(&db, "SELECT doc_id FROM tags ORDER BY doc_id");
    assert!([3, 4, 5].iter().all(|id| left.contains(id)), "{left:?}");
    // The protected table as the target: invisible rows are never written.
    let _ = db.execute_for_session(
        alice,
        "UPDATE docs SET dept = t.tag FROM tags t WHERE t.doc_id = docs.id",
    );
    let _ = db.execute_params_for_session(alice, "DELETE FROM docs USING tags t WHERE t.doc_id = docs.id", &[]);
    let rest = db
        .query("SELECT id, dept FROM docs WHERE id >= 3 ORDER BY id", &[])
        .unwrap();
    let depts: Vec<&Value> = rest.iter().map(|r| &r.values[1]).collect();
    assert_eq!(
        depts,
        [
            &Value::String("eng".to_string()),
            &Value::String("ops".to_string()),
            &Value::String("eng".to_string())
        ]
    );
}

/// A data-modifying common table expression is a write like any other.
#[test]
fn a_data_modifying_cte_cannot_reach_invisible_rows() {
    let (db, alice, _) = db();
    match db.query_with_columns_for_session(
        alice,
        "WITH gone AS (DELETE FROM docs RETURNING id) SELECT id FROM gone",
    ) {
        Ok((rows, _)) => {
            let ids: Vec<i64> = rows.iter().map(|r| int(&r.values[0])).collect();
            assert!(ids.iter().all(|id| [1, 2].contains(id)), "{ids:?}");
        }
        Err(e) => assert!(!e.to_string().is_empty()),
    }
    let _ = db.query_params_for_session(
        alice,
        "WITH changed AS (UPDATE docs SET dept = 'cte' RETURNING id) SELECT id FROM changed",
        &[],
    );
    let others = db
        .query("SELECT id, dept FROM docs WHERE id >= 3 ORDER BY id", &[])
        .unwrap();
    assert_eq!(others.len(), 3, "rows of other roles were deleted");
    assert!(
        others.iter().all(|r| r.values[1] != Value::String("cte".to_string())),
        "rows of other roles were updated"
    );
}

/// Derived tables, lateral joins and table expressions nested in each other.
#[test]
fn derived_tables_and_lateral_joins() {
    let (db, alice, _) = db();
    for (sql, expected) in [
        ("SELECT s.id FROM (SELECT id FROM docs) s ORDER BY s.id", vec![1, 2]),
        ("SELECT s.n FROM (SELECT count(*) AS n FROM docs) s", vec![2]),
        (
            "SELECT t.doc_id FROM tags t JOIN (SELECT id FROM docs WHERE dept = 'eng') s ON s.id = t.doc_id",
            vec![1],
        ),
        (
            "SELECT x.id FROM (SELECT y.id FROM (SELECT id FROM docs) y WHERE y.id > 1) x ORDER BY x.id",
            vec![2],
        ),
        (
            "SELECT l.n FROM tags t, LATERAL (SELECT count(*) AS n FROM docs) l WHERE t.doc_id = 1",
            vec![2],
        ),
    ] {
        assert_eq!(ids(&db, alice, sql), expected, "{sql}");
    }
    // A lateral subquery that refers to the outer row is not something the
    // engine runs today, for any role. If that changes, the rows must be the
    // filtered ones.
    let correlated =
        "SELECT t.doc_id FROM tags t, LATERAL (SELECT d.id FROM docs d WHERE d.id = t.doc_id) l ORDER BY 1";
    if let Ok((rows, _)) = db.query_with_columns_for_session(alice, correlated) {
        let seen: Vec<i64> = rows.iter().map(|r| int(&r.values[0])).collect();
        assert_eq!(seen, vec![1, 2], "{correlated}");
    }
    if let Ok(rows) = db.query_params_for_session(alice, correlated, &[]) {
        let seen: Vec<i64> = rows.iter().map(|r| int(&r.values[0])).collect();
        assert_eq!(seen, vec![1, 2], "{correlated} (params)");
    }
}
