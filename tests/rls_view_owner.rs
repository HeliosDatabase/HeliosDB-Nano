//! `CREATE VIEW … WITH (security_invoker = false)`: the tables under the view
//! are read with the rights of the role that created it, whoever reads it.
//! Which policies apply, and whether any does, is decided for the owner; what
//! a policy's expression evaluates to (`current_user`) is still the reader's.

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

/// First column, sorted, through both statement families.
fn ids(db: &EmbeddedDatabase, s: SessionId, sql: &str) -> Vec<i64> {
    let (text_rows, _) = db
        .query_with_columns_for_session(s, sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut text: Vec<i64> = text_rows.iter().map(|r| int(&r.values[0])).collect();
    let mut params: Vec<i64> = db
        .query_params_for_session(s, sql, &[])
        .unwrap_or_else(|e| panic!("{sql} (params): {e}"))
        .iter()
        .map(|r| int(&r.values[0]))
        .collect();
    text.sort_unstable();
    params.sort_unstable();
    assert_eq!(text, params, "the two statement families disagree on `{sql}`");
    text
}

/// The same read through the handle with no login role.
fn embedded(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    let mut text: Vec<i64> = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| int(&r.values[0]))
        .collect();
    let mut params: Vec<i64> = db
        .query_params(sql, &[])
        .unwrap_or_else(|e| panic!("{sql} (params): {e}"))
        .iter()
        .map(|r| int(&r.values[0]))
        .collect();
    text.sort_unstable();
    params.sort_unstable();
    assert_eq!(text, params, "the two statement families disagree on `{sql}`");
    text
}

fn seed(db: &EmbeddedDatabase) {
    for role in ["alice", "bob", "curator"] {
        db.execute(&format!("CREATE ROLE {role} LOGIN")).unwrap();
    }
    db.execute("CREATE ROLE auditor BYPASSRLS LOGIN").unwrap();
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT, dept TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO docs VALUES (1, 'alice', 'eng'), (2, 'alice', 'ops'), (3, 'bob', 'eng'), \
         (4, 'bob', 'ops'), (5, 'carol', 'eng')",
    )
    .unwrap();
    db.execute("CREATE TABLE tags (doc_id INT PRIMARY KEY, tag TEXT)")
        .unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON docs, tags TO alice, bob, curator, auditor")
        .unwrap();
    db.execute("GRANT CREATE ON SCHEMA public TO alice, bob, curator")
        .unwrap();
    db.execute("INSERT INTO tags VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')")
        .unwrap();
    db.execute("ALTER TABLE docs ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY own ON docs TO alice, bob USING (owner = current_user)")
        .unwrap();
    db.execute("CREATE POLICY curated ON docs TO curator USING (dept = 'eng')")
        .unwrap();
}

/// docs: 1, 2 alice (eng, ops); 3, 4 bob (eng, ops); 5 carol (eng).
/// alice and bob see their own docs, curator sees the eng docs.
///
/// `every_doc` is owned by the bootstrap superuser (exempt), `eng_docs` by
/// curator (subject to `curated`); both are read with their owner's rights.
/// `my_docs` is an ordinary view.
fn db() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    seed(&db);
    views(&db);
    db
}

fn views(db: &EmbeddedDatabase) {
    db.execute("CREATE VIEW every_doc WITH (security_invoker = false) AS SELECT id, dept FROM docs")
        .unwrap();
    let curator = session(db, "curator");
    db.execute_for_session(
        curator,
        "CREATE VIEW eng_docs WITH (security_invoker = false) AS SELECT id FROM docs",
    )
    .unwrap();
    db.execute("CREATE VIEW my_docs AS SELECT id FROM docs").unwrap();
    db.execute("GRANT SELECT ON every_doc, eng_docs, my_docs TO alice, bob, curator, auditor")
        .unwrap();
}

#[test]
fn the_tables_under_the_view_are_read_as_the_views_owner() {
    let db = db();
    let alice = session(&db, "alice");
    let bob = session(&db, "bob");
    let curator = session(&db, "curator");
    let auditor = session(&db, "auditor");
    // The ordinary view and the table: the reader's rights.
    assert_eq!(ids(&db, alice, "SELECT id FROM my_docs"), vec![1, 2]);
    assert_eq!(ids(&db, alice, "SELECT id FROM docs"), vec![1, 2]);
    assert_eq!(ids(&db, curator, "SELECT id FROM docs"), vec![1, 3, 5]);
    // Owned by an exempt role: every row, for every reader.
    for reader in [alice, bob, curator, auditor] {
        assert_eq!(ids(&db, reader, "SELECT id FROM every_doc"), vec![1, 2, 3, 4, 5]);
    }
    assert_eq!(embedded(&db, "SELECT id FROM every_doc"), vec![1, 2, 3, 4, 5]);
    // Owned by a role that a policy applies to: that role's rows, for every
    // reader, including the readers who are exempt themselves.
    for reader in [alice, bob, curator, auditor] {
        assert_eq!(ids(&db, reader, "SELECT id FROM eng_docs"), vec![1, 3, 5]);
    }
    assert_eq!(embedded(&db, "SELECT id FROM eng_docs"), vec![1, 3, 5]);
}

#[test]
fn every_shape_of_read_goes_through_the_owner() {
    let db = db();
    let alice = session(&db, "alice");
    for (sql, expected) in [
        ("SELECT * FROM eng_docs", vec![1, 3, 5]),
        ("SELECT eng_docs.id FROM eng_docs", vec![1, 3, 5]),
        ("SELECT e.id FROM eng_docs e WHERE e.id > 1", vec![3, 5]),
        ("SELECT id FROM eng_docs WHERE id = 3", vec![3]),
        ("SELECT id FROM eng_docs WHERE id = 2", vec![]),
        ("SELECT count(*) FROM eng_docs", vec![3]),
        ("SELECT max(id) FROM every_doc WHERE dept = 'ops'", vec![4]),
        (
            "SELECT e.id FROM eng_docs e JOIN tags t ON t.doc_id = e.id",
            vec![1, 3, 5],
        ),
        (
            "SELECT doc_id FROM tags WHERE doc_id IN (SELECT id FROM eng_docs)",
            vec![1, 3, 5],
        ),
        (
            "SELECT doc_id FROM tags t WHERE EXISTS (SELECT 1 FROM eng_docs e WHERE e.id = t.doc_id)",
            vec![1, 3, 5],
        ),
        ("SELECT (SELECT count(*) FROM eng_docs)", vec![3]),
        ("WITH e AS (SELECT id FROM eng_docs) SELECT id FROM e", vec![1, 3, 5]),
        ("SELECT id FROM (SELECT id FROM eng_docs) s", vec![1, 3, 5]),
        // Outside the view the reader's own rights apply, in the same statement.
        ("SELECT id FROM eng_docs UNION SELECT id FROM docs", vec![1, 2, 3, 5]),
        ("SELECT d.id FROM docs d JOIN eng_docs e ON e.id = d.id", vec![1]),
        ("SELECT id FROM eng_docs EXCEPT SELECT id FROM docs", vec![3, 5]),
    ] {
        assert_eq!(ids(&db, alice, sql), expected, "{sql}");
    }
    // A bound parameter.
    let rows = db
        .query_params_for_session(alice, "SELECT id FROM eng_docs WHERE id = $1", &[Value::Int4(5)])
        .unwrap();
    assert_eq!(rows.len(), 1);
    let rows = db
        .query_params_for_session(alice, "SELECT id FROM eng_docs WHERE id = $1", &[Value::Int4(4)])
        .unwrap();
    assert_eq!(rows.len(), 0);
    // A prepared statement.
    db.execute_for_session(alice, "PREPARE eng AS SELECT id FROM eng_docs WHERE id >= $1")
        .unwrap();
    let (rows, _) = db.query_with_columns_for_session(alice, "EXECUTE eng(2)").unwrap();
    assert_eq!(rows.len(), 2);
    // As the source of a write.
    db.execute("CREATE TABLE copy_text (id INT PRIMARY KEY)").unwrap();
    db.execute("CREATE TABLE copy_params (id INT PRIMARY KEY)").unwrap();
    db.execute("GRANT INSERT ON copy_text, copy_params TO alice")
        .unwrap();
    assert_eq!(
        db.execute_for_session(alice, "INSERT INTO copy_text SELECT id FROM eng_docs")
            .unwrap(),
        3
    );
    assert_eq!(
        db.execute_params_for_session(alice, "INSERT INTO copy_params SELECT id FROM eng_docs", &[])
            .unwrap(),
        3
    );
    assert_eq!(embedded(&db, "SELECT id FROM copy_text"), vec![1, 3, 5]);
    assert_eq!(embedded(&db, "SELECT id FROM copy_params"), vec![1, 3, 5]);
    assert_eq!(
        db.execute_for_session(
            alice,
            "UPDATE tags SET tag = 'eng' WHERE doc_id IN (SELECT id FROM eng_docs)"
        )
        .unwrap(),
        3
    );
    assert_eq!(
        db.execute_params_for_session(alice, "DELETE FROM tags WHERE doc_id IN (SELECT id FROM eng_docs)", &[])
            .unwrap(),
        3
    );
    assert_eq!(embedded(&db, "SELECT doc_id FROM tags"), vec![2, 4]);
}

#[test]
fn the_policy_is_chosen_for_the_owner_and_evaluated_for_the_reader() {
    let db = db();
    let alice = session(&db, "alice");
    let bob = session(&db, "bob");
    // alice's view: the policies that apply to alice are `own`, and `own`
    // compares with the current user, who is the reader.
    db.execute_for_session(
        alice,
        "CREATE VIEW through_alice WITH (security_invoker = false) AS SELECT id FROM docs",
    )
    .unwrap();
    db.execute_for_session(alice, "GRANT SELECT ON through_alice TO bob, curator")
        .unwrap();
    assert_eq!(ids(&db, alice, "SELECT id FROM through_alice"), vec![1, 2]);
    assert_eq!(ids(&db, bob, "SELECT id FROM through_alice"), vec![3, 4]);
    // curator has no policy that reads the user: nothing changes with the reader.
    let curator = session(&db, "curator");
    assert_eq!(ids(&db, curator, "SELECT id FROM through_alice"), Vec::<i64>::new());
}

#[test]
fn the_owner_of_the_table_is_exempt_through_its_view_unless_the_table_is_forced() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE alice LOGIN").unwrap();
    db.execute("CREATE ROLE bob LOGIN").unwrap();
    db.execute("GRANT CREATE ON SCHEMA public TO alice, bob")
        .unwrap();
    let alice = session(&db, "alice");
    let bob = session(&db, "bob");
    db.execute_for_session(alice, "CREATE TABLE notes (id INT PRIMARY KEY, owner TEXT)")
        .unwrap();
    db.execute_for_session(alice, "GRANT SELECT ON notes TO bob").unwrap();
    db.execute_for_session(alice, "INSERT INTO notes VALUES (1, 'alice'), (2, 'bob'), (3, 'bob')")
        .unwrap();
    db.execute_for_session(alice, "ALTER TABLE notes ENABLE ROW LEVEL SECURITY")
        .unwrap();
    db.execute_for_session(alice, "CREATE POLICY own ON notes USING (owner = current_user)")
        .unwrap();
    db.execute_for_session(
        alice,
        "CREATE VIEW all_notes WITH (security_invoker = false) AS SELECT id FROM notes",
    )
    .unwrap();
    db.execute_for_session(alice, "GRANT SELECT ON all_notes TO bob")
        .unwrap();
    assert_eq!(ids(&db, bob, "SELECT id FROM notes"), vec![2, 3]);
    assert_eq!(ids(&db, bob, "SELECT id FROM all_notes"), vec![1, 2, 3]);
    db.execute_for_session(alice, "ALTER TABLE notes FORCE ROW LEVEL SECURITY")
        .unwrap();
    assert_eq!(ids(&db, bob, "SELECT id FROM all_notes"), vec![2, 3]);
    assert_eq!(ids(&db, alice, "SELECT id FROM all_notes"), vec![1]);
    db.execute_for_session(alice, "ALTER TABLE notes NO FORCE ROW LEVEL SECURITY")
        .unwrap();
    assert_eq!(ids(&db, bob, "SELECT id FROM all_notes"), vec![1, 2, 3]);
}

#[test]
fn views_over_views_use_the_rights_of_the_nearest_owner_rights_view() {
    let db = db();
    let alice = session(&db, "alice");
    let curator = session(&db, "curator");
    // An ordinary view under an owner-rights view is read as that owner.
    db.execute("CREATE VIEW plain_inner AS SELECT id, dept FROM docs")
        .unwrap();
    db.execute_for_session(
        curator,
        "CREATE VIEW over_plain WITH (security_invoker = false) AS SELECT id FROM plain_inner",
    )
    .unwrap();
    db.execute("GRANT SELECT ON plain_inner TO alice, curator").unwrap();
    db.execute_for_session(curator, "GRANT SELECT ON over_plain TO alice")
        .unwrap();
    assert_eq!(ids(&db, alice, "SELECT id FROM plain_inner"), vec![1, 2]);
    assert_eq!(ids(&db, alice, "SELECT id FROM over_plain"), vec![1, 3, 5]);
    // An owner-rights view under an ordinary view keeps its owner.
    db.execute("CREATE VIEW over_eng AS SELECT id FROM eng_docs WHERE id > 1")
        .unwrap();
    db.execute("GRANT SELECT ON over_eng TO alice").unwrap();
    assert_eq!(ids(&db, alice, "SELECT id FROM over_eng"), vec![3, 5]);
    // An owner-rights view under another one keeps its own owner too.
    db.execute("CREATE VIEW top WITH (security_invoker = false) AS SELECT id FROM eng_docs")
        .unwrap();
    db.execute("GRANT SELECT ON top TO alice").unwrap();
    assert_eq!(ids(&db, alice, "SELECT id FROM top"), vec![1, 3, 5]);
    db.execute_for_session(
        curator,
        "CREATE VIEW curators_all WITH (security_invoker = false) AS SELECT id FROM every_doc",
    )
    .unwrap();
    db.execute_for_session(curator, "GRANT SELECT ON curators_all TO alice")
        .unwrap();
    assert_eq!(ids(&db, alice, "SELECT id FROM curators_all"), vec![1, 2, 3, 4, 5]);
}

#[test]
fn replacing_or_recreating_the_view_without_the_option_gives_the_readers_rights_again() {
    let db = db();
    let alice = session(&db, "alice");
    let curator = session(&db, "curator");
    assert_eq!(ids(&db, alice, "SELECT id FROM eng_docs"), vec![1, 3, 5]);
    // A CREATE that fails because the view exists leaves it, and whose rights
    // it uses, as they were.
    assert!(db.execute("CREATE VIEW eng_docs AS SELECT id FROM docs").is_err());
    assert_eq!(ids(&db, alice, "SELECT id FROM eng_docs"), vec![1, 3, 5]);
    db.execute_for_session(curator, "CREATE OR REPLACE VIEW eng_docs AS SELECT id FROM docs")
        .unwrap();
    assert_eq!(ids(&db, alice, "SELECT id FROM eng_docs"), vec![1, 2]);
    db.execute_for_session(
        curator,
        "CREATE OR REPLACE VIEW eng_docs WITH (security_invoker = false) AS SELECT id FROM docs",
    )
    .unwrap();
    assert_eq!(ids(&db, alice, "SELECT id FROM eng_docs"), vec![1, 3, 5]);
    db.execute("CREATE OR REPLACE VIEW eng_docs WITH (security_invoker = true) AS SELECT id FROM docs")
        .unwrap();
    assert_eq!(ids(&db, alice, "SELECT id FROM eng_docs"), vec![1, 2]);
    // Dropped and created again under the same name.
    assert_eq!(ids(&db, alice, "SELECT id FROM every_doc"), vec![1, 2, 3, 4, 5]);
    db.execute("DROP VIEW every_doc").unwrap();
    db.execute("CREATE VIEW every_doc AS SELECT id, dept FROM docs")
        .unwrap();
    db.execute("GRANT SELECT ON every_doc TO alice, bob, curator, auditor")
        .unwrap();
    assert_eq!(ids(&db, alice, "SELECT id FROM every_doc"), vec![1, 2]);
}

#[test]
fn row_security_off_is_judged_for_the_owner() {
    let db = db();
    let alice = session(&db, "alice");
    db.execute_for_session(alice, "SET row_security = off").unwrap();
    // The owner is exempt: nothing would be filtered.
    assert_eq!(ids(&db, alice, "SELECT id FROM every_doc"), vec![1, 2, 3, 4, 5]);
    // The owner is subject to a policy: the read fails instead of filtering.
    for result in [
        db.query_with_columns_for_session(alice, "SELECT id FROM eng_docs")
            .map(|(rows, _)| rows.len()),
        db.query_params_for_session(alice, "SELECT id FROM eng_docs", &[])
            .map(|rows| rows.len()),
    ] {
        let e = result.unwrap_err().to_string();
        assert!(
            e.contains("query would be affected by row-level security policy for table \"docs\""),
            "{e}"
        );
    }
}

#[test]
fn a_materialized_view_over_an_owner_rights_view_is_refused() {
    let db = db();
    let outcome = db.execute("CREATE MATERIALIZED VIEW eng_stored AS SELECT id FROM eng_docs");
    match outcome {
        Err(e) => {
            let e = e.to_string();
            assert!(e.contains("is not supported with row-level security"), "{e}");
            assert!(db.query("SELECT id FROM eng_stored", &[]).is_err());
        }
        // Stored, then every read of it must be the owner's rows or an error,
        // never the five base rows.
        Ok(_) => {
            let alice = session(&db, "alice");
            match db.query_params_for_session(alice, "SELECT id FROM eng_stored", &[]) {
                Ok(rows) => assert!(rows.len() <= 3, "unfiltered rows through a materialized view"),
                Err(e) => assert!(e.to_string().contains("row-level security"), "{e}"),
            }
        }
    }
}

#[test]
fn the_owners_rights_survive_a_restart() {
    let dir = tempfile::Builder::new()
        .prefix("rls_view_owner")
        .tempdir_in(env!("CARGO_TARGET_TMPDIR"))
        .unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        seed(&db);
        views(&db);
        let alice = session(&db, "alice");
        assert_eq!(ids(&db, alice, "SELECT id FROM eng_docs"), vec![1, 3, 5]);
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    let alice = session(&db, "alice");
    assert_eq!(ids(&db, alice, "SELECT id FROM eng_docs"), vec![1, 3, 5]);
    assert_eq!(ids(&db, alice, "SELECT id FROM every_doc"), vec![1, 2, 3, 4, 5]);
    assert_eq!(ids(&db, alice, "SELECT id FROM my_docs"), vec![1, 2]);
    assert_eq!(embedded(&db, "SELECT id FROM eng_docs"), vec![1, 3, 5]);
}

#[test]
fn a_dump_carries_the_option() {
    let src = db();
    // Under the target directory (mode 0700, removed when the test ends).
    let dir = tempfile::Builder::new()
        .prefix("rls_view_owner")
        .tempdir_in(env!("CARGO_TARGET_TMPDIR"))
        .unwrap();

    let sql_path = dir.path().join("dump.sql");
    src.dump_sql(&sql_path).unwrap();
    let script = std::fs::read_to_string(&sql_path).unwrap();
    assert!(
        script.contains("CREATE OR REPLACE VIEW \"every_doc\" WITH (security_invoker = false) AS"),
        "{script}"
    );
    assert!(!script.contains("VIEW \"my_docs\" WITH"), "{script}");
    // The owner goes with the view, before the option, as pg_dump writes it.
    let owner_at = script.find("ALTER VIEW \"eng_docs\" OWNER TO \"curator\";");
    let option_at = script.find("CREATE OR REPLACE VIEW \"eng_docs\" WITH (security_invoker = false)");
    assert!(
        owner_at.is_some() && option_at.is_some() && owner_at < option_at,
        "{script}"
    );
    assert!(!script.contains("ALTER VIEW \"every_doc\" OWNER"), "{script}");
    let restored = EmbeddedDatabase::new_in_memory().unwrap();
    for role in ["alice", "bob", "curator", "auditor"] {
        restored.execute(&format!("CREATE ROLE {role} LOGIN")).unwrap();
    }
    restored
        .execute_sql_script(&script)
        .unwrap_or_else(|e| panic!("sql restore failed: {e}\n----\n{script}"));
    restored
        .execute("GRANT SELECT ON docs, every_doc, eng_docs, my_docs TO alice, bob, curator, auditor")
        .unwrap();
    let alice = session(&restored, "alice");
    // Each restored view keeps its owner: every_doc the bootstrap superuser,
    // eng_docs curator. (Before: the restoring role owned both, and eng_docs
    // showed alice every row.)
    assert_eq!(ids(&restored, alice, "SELECT id FROM every_doc"), vec![1, 2, 3, 4, 5]);
    assert_eq!(ids(&restored, alice, "SELECT id FROM eng_docs"), vec![1, 3, 5]);
    assert_eq!(ids(&restored, alice, "SELECT id FROM my_docs"), vec![1, 2]);

    let binary_path = dir.path().join("dump.heliodump");
    src.dump_full(&binary_path).unwrap();
    let mut restored = EmbeddedDatabase::new_in_memory().unwrap();
    for role in ["alice", "bob", "curator", "auditor"] {
        restored.execute(&format!("CREATE ROLE {role} LOGIN")).unwrap();
    }
    restored.restore_from_dump(&binary_path).unwrap();
    restored
        .execute("GRANT SELECT ON docs, every_doc, eng_docs, my_docs TO alice, bob, curator, auditor")
        .unwrap();
    let alice = session(&restored, "alice");
    assert_eq!(ids(&restored, alice, "SELECT id FROM every_doc"), vec![1, 2, 3, 4, 5]);
    assert_eq!(ids(&restored, alice, "SELECT id FROM eng_docs"), vec![1, 3, 5]);
    assert_eq!(ids(&restored, alice, "SELECT id FROM my_docs"), vec![1, 2]);
}

#[test]
fn a_database_without_such_a_view_is_not_affected() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    seed(&db);
    db.execute("CREATE VIEW my_docs AS SELECT id FROM docs").unwrap();
    db.execute("CREATE VIEW named WITH (security_invoker = true) AS SELECT id FROM docs")
        .unwrap();
    db.execute("GRANT SELECT ON my_docs, named TO alice, bob, curator, auditor")
        .unwrap();
    let alice = session(&db, "alice");
    assert_eq!(ids(&db, alice, "SELECT id FROM my_docs"), vec![1, 2]);
    assert_eq!(ids(&db, alice, "SELECT id FROM named"), vec![1, 2]);
    assert_eq!(embedded(&db, "SELECT id FROM named"), vec![1, 2, 3, 4, 5]);
    let e = db
        .execute("CREATE VIEW bad WITH (security_invoker = maybe) AS SELECT id FROM docs")
        .unwrap_err()
        .to_string();
    assert!(e.contains("security_invoker"), "{e}");
}
