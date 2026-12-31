//! The owner of a view read with its owner's rights: `ALTER VIEW … OWNER TO`,
//! who keeps it when the view is replaced, and a dump that carries it.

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

/// First column, sorted, through both statement families (which must agree).
fn ids(db: &EmbeddedDatabase, s: SessionId, sql: &str) -> Vec<i64> {
    let (rows, _) = db
        .query_with_columns_for_session(s, sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut text: Vec<i64> = rows.iter().map(|r| int(&r.values[0])).collect();
    let mut params: Vec<i64> = db
        .query_params_for_session(s, sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| int(&r.values[0]))
        .collect();
    text.sort_unstable();
    params.sort_unstable();
    assert_eq!(text, params, "the two statement families disagree on `{sql}`");
    text
}

/// docs 1..4; only curator has a policy (`id < 3`), everyone else is denied
/// by default. `shown` is read with its owner's rights and created by the
/// bootstrap superuser (every row); `plain` is an ordinary view.
fn db() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    roles(&db);
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT)")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (1, 'a'), (2, 'a'), (3, 'b'), (4, 'b')")
        .unwrap();
    db.execute("ALTER TABLE docs ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY curated ON docs TO curator USING (id < 3)")
        .unwrap();
    db.execute("CREATE VIEW shown WITH (security_invoker = false) AS SELECT id FROM docs")
        .unwrap();
    db.execute("GRANT SELECT ON shown TO bob").unwrap();
    db.execute("CREATE VIEW plain AS SELECT id FROM docs").unwrap();
    db.execute("GRANT SELECT ON docs, shown, plain TO bob, curator").unwrap();
    db
}

fn roles(db: &EmbeddedDatabase) {
    for role in ["bob", "curator"] {
        db.execute(&format!("CREATE ROLE {role} LOGIN")).unwrap();
    }
    db.execute("CREATE ROLE boss SUPERUSER LOGIN").unwrap();
}

#[test]
fn alter_view_owner_to_makes_the_view_read_with_the_new_owners_rights() {
    let db = db();
    let bob = session(&db, "bob");
    assert_eq!(ids(&db, bob, "SELECT id FROM shown"), vec![1, 2, 3, 4]);
    db.execute("ALTER VIEW shown OWNER TO curator").unwrap();
    assert_eq!(ids(&db, bob, "SELECT id FROM shown"), vec![1, 2]);
    // The ALTER TABLE spelling, which PostgreSQL accepts for a view, and a
    // superuser role that is not the bootstrap one.
    let boss = session(&db, "boss");
    db.execute_for_session(boss, "ALTER TABLE shown OWNER TO postgres")
        .unwrap();
    assert_eq!(ids(&db, bob, "SELECT id FROM shown"), vec![1, 2, 3, 4]);
    // An ordinary view keeps the reader's rights whoever owns it.
    db.execute("ALTER VIEW plain OWNER TO curator").unwrap();
    assert_eq!(ids(&db, bob, "SELECT id FROM plain"), Vec::<i64>::new());
}

#[test]
fn only_a_superuser_changes_the_owner_and_the_role_must_exist() {
    let db = db();
    let curator = session(&db, "curator");
    let e = db
        .execute_for_session(curator, "ALTER VIEW shown OWNER TO curator")
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("must be superuser to change the owner of view \"shown\"")
            || e.contains("must be owner of view shown"),
        "{e}"
    );
    let e = db.execute("ALTER VIEW shown OWNER TO nobody").unwrap_err().to_string();
    assert!(e.contains("role \"nobody\" does not exist"), "{e}");
    let e = db
        .execute("ALTER VIEW missing OWNER TO curator")
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("relation \"missing\" does not exist") || e.contains("Table 'missing' does not exist"),
        "{e}"
    );
    db.execute("ALTER TABLE docs OWNER TO curator").unwrap();
    db.execute("ALTER TABLE docs OWNER TO postgres").unwrap();
    // Nothing changed.
    let bob = session(&db, "bob");
    assert_eq!(ids(&db, bob, "SELECT id FROM shown"), vec![1, 2, 3, 4]);
}

#[test]
fn a_replaced_view_keeps_its_owner_unless_another_role_replaces_it() {
    let db = db();
    let bob = session(&db, "bob");
    db.execute("ALTER VIEW shown OWNER TO curator").unwrap();
    // A superuser replaces it: the owner stays, as in PostgreSQL.
    db.execute("CREATE OR REPLACE VIEW shown WITH (security_invoker = false) AS SELECT id FROM docs WHERE id > 1")
        .unwrap();
    assert_eq!(ids(&db, bob, "SELECT id FROM shown"), vec![2]);
    // Replaced with the reader's rights, and back: still curator's.
    db.execute("CREATE OR REPLACE VIEW shown AS SELECT id FROM docs")
        .unwrap();
    assert_eq!(ids(&db, bob, "SELECT id FROM shown"), Vec::<i64>::new());
    db.execute("CREATE OR REPLACE VIEW shown WITH (security_invoker = false) AS SELECT id FROM docs")
        .unwrap();
    assert_eq!(ids(&db, bob, "SELECT id FROM shown"), vec![1, 2]);
    // Another non-owner role cannot replace curator's view at all (stricter
    // than old PG-less behavior: refused with must be owner, view unchanged).
    let replace_err = db
        .execute_for_session(
            bob,
            "CREATE OR REPLACE VIEW shown WITH (security_invoker = false) AS SELECT id FROM docs",
        )
        .unwrap_err()
        .to_string();
    assert!(replace_err.contains("must be owner of view shown"), "{replace_err}");
    assert_eq!(ids(&db, bob, "SELECT id FROM shown"), vec![1, 2]);
    // Dropped and created again: a new view, the creator's.
    db.execute("ALTER VIEW shown OWNER TO curator").unwrap();
    db.execute("DROP VIEW shown").unwrap();
    db.execute("CREATE VIEW shown WITH (security_invoker = false) AS SELECT id FROM docs")
        .unwrap();
    db.execute("GRANT SELECT ON shown TO bob").unwrap();
    assert_eq!(ids(&db, bob, "SELECT id FROM shown"), vec![1, 2, 3, 4]);
}

#[test]
fn a_dump_restores_the_owner_and_a_restore_that_cannot_set_it_fails_narrow() {
    let src = db();
    src.execute("ALTER VIEW shown OWNER TO curator").unwrap();
    src.execute("ALTER VIEW plain OWNER TO curator").unwrap();
    let dir = tempfile::Builder::new()
        .prefix("rls_view_owner_change")
        .tempdir_in(env!("CARGO_TARGET_TMPDIR"))
        .unwrap();
    let path = dir.path().join("dump.sql");
    src.dump_sql(&path).unwrap();
    let script = std::fs::read_to_string(&path).unwrap();
    assert!(
        script.contains("ALTER VIEW \"plain\" OWNER TO \"curator\";"),
        "{script}"
    );
    assert!(!script.contains("VIEW \"plain\" WITH"), "{script}");

    // The same roles: the views read as they did.
    let restored = EmbeddedDatabase::new_in_memory().unwrap();
    roles(&restored);
    restored
        .execute_sql_script(&script)
        .unwrap_or_else(|e| panic!("restore failed: {e}\n----\n{script}"));
    restored
        .execute("GRANT SELECT ON docs, shown, plain TO bob, curator")
        .unwrap();
    let bob = session(&restored, "bob");
    assert_eq!(ids(&restored, bob, "SELECT id FROM shown"), vec![1, 2]);
    assert_eq!(ids(&restored, bob, "SELECT id FROM plain"), Vec::<i64>::new());

    // A role the target does not have: the owner cannot be set, the restore
    // fails, and the view it stopped at reads with the reader's rights, never
    // with the restoring superuser's (which would be every row).
    src.execute("CREATE ROLE lead LOGIN").unwrap();
    src.execute("ALTER VIEW shown OWNER TO lead").unwrap();
    src.dump_sql(&path).unwrap();
    let script = std::fs::read_to_string(&path).unwrap();
    let restored = EmbeddedDatabase::new_in_memory().unwrap();
    roles(&restored);
    let e = restored.execute_sql_script(&script).unwrap_err().to_string();
    assert!(e.contains("role \"lead\" does not exist"), "{e}");
    let bob = session(&restored, "bob");
    restored.execute("GRANT SELECT ON docs, shown TO bob, curator").unwrap();
    assert_eq!(ids(&restored, bob, "SELECT id FROM shown"), Vec::<i64>::new());

    // A binary dump, the same.
    let binary = dir.path().join("dump.heliodump");
    src.execute("ALTER VIEW shown OWNER TO curator").unwrap();
    src.dump_full(&binary).unwrap();
    let mut restored = EmbeddedDatabase::new_in_memory().unwrap();
    roles(&restored);
    restored.restore_from_dump(&binary).unwrap();
    restored
        .execute("GRANT SELECT ON docs, shown, plain TO bob, curator")
        .unwrap();
    let bob = session(&restored, "bob");
    assert_eq!(ids(&restored, bob, "SELECT id FROM shown"), vec![1, 2]);
    assert_eq!(ids(&restored, bob, "SELECT id FROM plain"), Vec::<i64>::new());
    src.execute("ALTER VIEW shown OWNER TO lead").unwrap();
    let binary = dir.path().join("dump2.heliodump");
    src.dump_full(&binary).unwrap();
    let mut restored = EmbeddedDatabase::new_in_memory().unwrap();
    roles(&restored);
    assert!(restored.restore_from_dump(&binary).is_err());
    let bob = session(&restored, "bob");
    restored.execute("GRANT SELECT ON docs, shown TO bob, curator").unwrap();
    assert_eq!(ids(&restored, bob, "SELECT id FROM shown"), Vec::<i64>::new());
}
