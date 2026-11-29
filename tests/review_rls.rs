//! Review cases for row-level security: routes and shapes the package's own
//! suites do not exercise.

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

/// First column, sorted, through the text family.
fn text_ids(db: &EmbeddedDatabase, s: SessionId, sql: &str) -> Result<Vec<i64>, String> {
    let (rows, _) = db.query_with_columns_for_session(s, sql).map_err(|e| e.to_string())?;
    let mut ids: Vec<i64> = rows.iter().map(|r| int(&r.values[0])).collect();
    ids.sort_unstable();
    Ok(ids)
}

/// First column, sorted, through the parameter family.
fn param_ids(db: &EmbeddedDatabase, s: SessionId, sql: &str) -> Result<Vec<i64>, String> {
    let rows = db.query_params_for_session(s, sql, &[]).map_err(|e| e.to_string())?;
    let mut ids: Vec<i64> = rows.iter().map(|r| int(&r.values[0])).collect();
    ids.sort_unstable();
    Ok(ids)
}

fn all(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    let mut ids: Vec<i64> = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| int(&r.values[0]))
        .collect();
    ids.sort_unstable();
    ids
}

/// docs: 1, 2 alice; 3 bob, whose title is the text 'alice'; 4 carol.
fn db() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for role in ["alice", "bob"] {
        db.execute(&format!("CREATE ROLE {role} LOGIN")).unwrap();
    }
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT, title TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO docs VALUES (1, 'alice', 't1'), (2, 'alice', 't2'), (3, 'bob', 'alice'), (4, 'carol', 't4')",
    )
    .unwrap();
    db.execute("CREATE TABLE sink (id INT PRIMARY KEY, n BIGINT)").unwrap();
    // 5.0 privileges: a role reads a table only with a grant (row security filters what it reads).
    db.execute("GRANT ALL ON docs, sink TO PUBLIC").unwrap();
    db
}

fn protect(db: &EmbeddedDatabase) {
    db.execute("ALTER TABLE docs ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY own ON docs USING (owner = current_user)")
        .unwrap();
}

/// A `SELECT * … WHERE pk = $1` prepared before the table got its policy is
/// executed after it: the prepared primary-key fast path must not hand back a
/// row the policy hides.
///
/// REVIEW: failed before d4b77340 (the fast-select spec captured at PREPARE was
/// used at EXECUTE without asking row-level security again; alice got [3]).
#[test]
fn a_statement_prepared_before_the_policy_is_filtered_when_executed() {
    let db = db();
    let alice = session(&db, "alice");
    // Through the query surface (the one that keeps the fast-select spec).
    db.query_with_columns_for_session(alice, "PREPARE by_id AS SELECT * FROM docs WHERE id = $1")
        .unwrap();
    assert_eq!(text_ids(&db, alice, "EXECUTE by_id(3)").unwrap(), vec![3]);
    protect(&db);
    assert_eq!(
        text_ids(&db, alice, "EXECUTE by_id(3)").unwrap(),
        Vec::<i64>::new(),
        "text family: bob's row through a statement prepared before the policy"
    );
    assert_eq!(
        param_ids(&db, alice, "EXECUTE by_id(3)").unwrap(),
        Vec::<i64>::new(),
        "params family: bob's row through a statement prepared before the policy"
    );
    assert_eq!(text_ids(&db, alice, "EXECUTE by_id(1)").unwrap(), vec![1]);
}

/// The same statement prepared after the policy exists: the fast path is
/// declined at PREPARE (control for the case above).
#[test]
fn a_statement_prepared_after_the_policy_is_filtered() {
    let db = db();
    protect(&db);
    let alice = session(&db, "alice");
    db.query_with_columns_for_session(alice, "PREPARE by_id AS SELECT * FROM docs WHERE id = $1")
        .unwrap();
    assert_eq!(text_ids(&db, alice, "EXECUTE by_id(3)").unwrap(), Vec::<i64>::new());
    assert_eq!(text_ids(&db, alice, "EXECUTE by_id(1)").unwrap(), vec![1]);
}

/// `UNION ALL` matches columns by position, not by name. A branch that has
/// the policy column under its own name but in another position puts some
/// other column's values into the view's `owner` column, so filtering the
/// stored rows by `owner` is not filtering the base rows. The read must be
/// refused (42501) or return exactly the rows alice owns; it must never
/// return bob's row 3, whose title is the text 'alice'.
///
/// REVIEW: failed before 5b6ff943 (alice read [1, 3]: bob's row 3, not her row
/// 2). The read is now refused with 42501.
#[test]
fn a_union_all_whose_branches_put_the_column_in_different_positions_is_not_mis_filtered() {
    let db = db();
    protect(&db);
    db.execute(
        "CREATE MATERIALIZED VIEW mixed AS \
         SELECT id, title, owner FROM docs WHERE id < 2 \
         UNION ALL SELECT id, owner, title FROM docs WHERE id >= 2",
    )
    .unwrap();
    db.execute("GRANT SELECT ON mixed TO PUBLIC").unwrap();
    // Exempt reader: the stored rows, as defined.
    assert_eq!(all(&db, "SELECT id FROM mixed"), vec![1, 2, 3, 4]);
    let alice = session(&db, "alice");
    for (family, result) in [
        ("text", text_ids(&db, alice, "SELECT id FROM mixed")),
        ("params", param_ids(&db, alice, "SELECT id FROM mixed")),
    ] {
        match result {
            Ok(ids) => assert_eq!(ids, vec![1, 2], "{family}: alice reads `mixed`"),
            Err(e) => assert!(e.contains("row-level security"), "{family}: {e}"),
        }
    }
}

/// A subquery in `ON CONFLICT DO UPDATE SET` reads the protected table as the
/// writer: it counts alice's two documents, never all four. An explicit
/// refusal is acceptable; the unfiltered count is not.
#[test]
fn an_upsert_set_subquery_is_filtered() {
    let db = db();
    protect(&db);
    db.execute("INSERT INTO sink VALUES (1, 0)").unwrap();
    let alice = session(&db, "alice");
    let sql = "INSERT INTO sink VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET n = (SELECT count(*) FROM docs)";
    let text = db.execute_for_session(alice, sql);
    let after_text = all(&db, "SELECT n FROM sink WHERE id = 1");
    if text.is_ok() {
        assert_eq!(after_text, vec![2], "text family: DO UPDATE SET subquery");
    }
    db.execute("UPDATE sink SET n = 0 WHERE id = 1").unwrap();
    let params = db.execute_params_for_session(alice, sql, &[]);
    let after_params = all(&db, "SELECT n FROM sink WHERE id = 1");
    if params.is_ok() {
        assert_eq!(after_params, vec![2], "params family: DO UPDATE SET subquery");
    }
}

/// A subquery in `INSERT … VALUES` reads the protected table as the writer.
#[test]
fn an_insert_values_subquery_is_filtered_for_a_role() {
    let db = db();
    protect(&db);
    let alice = session(&db, "alice");
    if db
        .execute_for_session(alice, "INSERT INTO sink VALUES (10, (SELECT count(*) FROM docs))")
        .is_ok()
    {
        assert_eq!(all(&db, "SELECT n FROM sink WHERE id = 10"), vec![2]);
    }
    if db
        .execute_params_for_session(alice, "INSERT INTO sink VALUES (11, (SELECT count(*) FROM docs))", &[])
        .is_ok()
    {
        assert_eq!(all(&db, "SELECT n FROM sink WHERE id = 11"), vec![2]);
    }
}

/// A SQL function's body runs with the caller's rights (PostgreSQL's default,
/// SECURITY INVOKER): its read of the protected table is filtered.
#[test]
fn a_function_body_reads_with_the_callers_rights() {
    let db = db();
    protect(&db);
    db.execute("CREATE FUNCTION n_docs() RETURNS BIGINT AS $$ SELECT count(*) FROM docs $$ LANGUAGE sql")
        .unwrap();
    let alice = session(&db, "alice");
    for (family, result) in [
        ("text", text_ids(&db, alice, "SELECT n_docs()")),
        ("params", param_ids(&db, alice, "SELECT n_docs()")),
    ] {
        match result {
            Ok(n) => assert_eq!(n, vec![2], "{family}: n_docs() as alice"),
            Err(e) => assert!(!e.is_empty(), "{family}"),
        }
    }
}

/// BYPASSRLS granted and taken back with ALTER ROLE takes effect on the next
/// statement (the exemption is not remembered from before).
#[test]
fn bypassrls_follows_alter_role() {
    let db = db();
    protect(&db);
    let alice = session(&db, "alice");
    assert_eq!(text_ids(&db, alice, "SELECT id FROM docs").unwrap(), vec![1, 2]);
    db.execute("ALTER ROLE alice BYPASSRLS").unwrap();
    assert_eq!(text_ids(&db, alice, "SELECT id FROM docs").unwrap(), vec![1, 2, 3, 4]);
    db.execute("ALTER ROLE alice NOBYPASSRLS").unwrap();
    assert_eq!(text_ids(&db, alice, "SELECT id FROM docs").unwrap(), vec![1, 2]);
    assert_eq!(param_ids(&db, alice, "SELECT id FROM docs").unwrap(), vec![1, 2]);
}

/// Same statement text, first by an exempt reader, then by two roles, then by
/// the exempt reader again: no cache hands one identity another's rows.
#[test]
fn the_same_text_by_three_identities() {
    let db = db();
    protect(&db);
    let alice = session(&db, "alice");
    let bob = session(&db, "bob");
    let sql = "SELECT id FROM docs WHERE id > 0";
    for _ in 0..2 {
        assert_eq!(all(&db, sql), vec![1, 2, 3, 4]);
        assert_eq!(text_ids(&db, alice, sql).unwrap(), vec![1, 2]);
        assert_eq!(param_ids(&db, alice, sql).unwrap(), vec![1, 2]);
        assert_eq!(text_ids(&db, bob, sql).unwrap(), vec![3]);
        assert_eq!(param_ids(&db, bob, sql).unwrap(), vec![3]);
    }
    assert_eq!(all(&db, sql), vec![1, 2, 3, 4]);
}

/// A table dropped and created again under the same name starts with no
/// policy and no switch; a renamed table keeps both.
#[test]
fn policies_die_with_the_table_and_follow_a_rename() {
    let db = db();
    protect(&db);
    let alice = session(&db, "alice");
    db.execute("ALTER TABLE docs RENAME TO papers").unwrap();
    assert_eq!(text_ids(&db, alice, "SELECT id FROM papers").unwrap(), vec![1, 2]);
    db.execute("DROP TABLE papers").unwrap();
    db.execute("CREATE TABLE papers (id INT PRIMARY KEY, owner TEXT)")
        .unwrap();
    db.execute("GRANT ALL ON papers TO PUBLIC").unwrap();
    db.execute("INSERT INTO papers VALUES (1, 'alice'), (3, 'bob')")
        .unwrap();
    assert_eq!(text_ids(&db, alice, "SELECT id FROM papers").unwrap(), vec![1, 3]);
    let policies = db.query("SELECT policyname FROM pg_policies", &[]).unwrap();
    assert!(policies.is_empty(), "{policies:?}");
}

/// A view created `WITH (security_invoker = false)` by a role that policies
/// apply to shows that role's rows. After a dump and a restore it must not
/// show more: a restore that loses the view's owner and gives the view to the
/// restoring superuser widens it to every row.
///
/// REVIEW: failed before 3ecc53e6 (bob read [1, 2, 3, 4]).
#[test]
fn a_restored_owner_rights_view_does_not_show_more_rows() {
    let src = db();
    // Only curator has a policy: everyone else is denied by default.
    src.execute("ALTER TABLE docs ENABLE ROW LEVEL SECURITY").unwrap();
    src.execute("CREATE ROLE curator LOGIN").unwrap();
    src.execute("CREATE POLICY curated ON docs TO curator USING (id < 3)")
        .unwrap();
    src.execute("GRANT CREATE ON SCHEMA public TO curator").unwrap();
    let curator = session(&src, "curator");
    src.execute_for_session(
        curator,
        "CREATE VIEW curated_docs WITH (security_invoker = false) AS SELECT id FROM docs",
    )
    .unwrap();
    src.execute_for_session(curator, "GRANT SELECT ON curated_docs TO PUBLIC")
        .unwrap();
    let bob = session(&src, "bob");
    assert_eq!(text_ids(&src, bob, "SELECT id FROM docs").unwrap(), Vec::<i64>::new());
    assert_eq!(text_ids(&src, bob, "SELECT id FROM curated_docs").unwrap(), vec![1, 2]);

    let dir = tempfile::Builder::new()
        .prefix("review_rls")
        .tempdir_in(env!("CARGO_TARGET_TMPDIR"))
        .unwrap();
    let path = dir.path().join("dump.sql");
    src.dump_sql(&path).unwrap();
    let script = std::fs::read_to_string(&path).unwrap();
    let restored = EmbeddedDatabase::new_in_memory().unwrap();
    for role in ["alice", "bob", "curator"] {
        restored.execute(&format!("CREATE ROLE {role} LOGIN")).unwrap();
    }
    restored.execute_sql_script(&script).unwrap();
    // Whether or not the dump carries the grants, give them as the source had them.
    restored.execute("GRANT ALL ON docs, sink TO PUBLIC").unwrap();
    restored.execute("GRANT SELECT ON curated_docs TO PUBLIC").unwrap();
    let bob = session(&restored, "bob");
    assert_eq!(
        text_ids(&restored, bob, "SELECT id FROM curated_docs").unwrap(),
        vec![1, 2],
        "the restored view shows rows its owner could not read"
    );
}
