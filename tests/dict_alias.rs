#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
//! Catalog names of other databases as aliases of the `hdb_*` dictionary, on
//! the embedded route: the alias map, name resolution and the SQLite family.

use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Value};

fn s(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => "NULL".to_string(),
        other => other.to_string(),
    }
}

/// Rows of `sql`, required equal on both statement families.
fn rows(db: &EmbeddedDatabase, sql: &str) -> Vec<Vec<String>> {
    let (text_rows, text_cols) = db
        .query_with_columns(sql)
        .unwrap_or_else(|e| panic!("text family failed on `{sql}`: {e}"));
    let (param_rows, param_cols) = db
        .query_params_with_columns(sql, &[])
        .unwrap_or_else(|e| panic!("params family failed on `{sql}`: {e}"));
    let render = |rows: &[heliosdb_nano::Tuple]| -> Vec<Vec<String>> {
        rows.iter().map(|r| r.values.iter().map(s).collect()).collect()
    };
    assert_eq!(text_cols, param_cols, "columns differ between families for `{sql}`");
    let text = render(&text_rows);
    assert_eq!(text, render(&param_rows), "rows differ between families for `{sql}`");
    text
}

fn one(db: &EmbeddedDatabase, sql: &str) -> String {
    let r = rows(db, sql);
    assert_eq!(r.len(), 1, "`{sql}` must return one row, got {r:?}");
    r[0][0].clone()
}

fn db() -> EmbeddedDatabase {
    EmbeddedDatabase::new_in_memory().expect("in-memory database")
}

#[test]
fn every_alias_answers_and_is_listed_with_its_canonical_view() {
    let db = db();
    db.execute("CREATE TABLE da_t (id INT PRIMARY KEY, v TEXT)").unwrap();
    let aliases = rows(
        &db,
        "SELECT name, canonical, family FROM hdb_dictionary WHERE kind = 'alias' ORDER BY name",
    );
    assert!(aliases.len() >= 5, "aliases: {aliases:?}");
    for alias in &aliases {
        let (name, canonical) = (&alias[0], &alias[1]);
        assert_ne!(canonical, "NULL", "{name} names its canonical view");
        let quoted: Vec<String> = name.split('.').map(|part| format!("\"{part}\"")).collect();
        rows(&db, &format!("SELECT * FROM {}", quoted.join(".")));
        rows(&db, &format!("SELECT count(*) FROM {name}"));
    }
    assert_eq!(
        one(&db, "SELECT family FROM hdb_dictionary WHERE name = 'sqlite_schema'"),
        "sqlite"
    );
}

#[test]
fn names_resolve_quoted_in_any_case_and_qualified() {
    let db = db();
    db.execute("CREATE TABLE da_names (id INT)").unwrap();
    let expected = one(
        &db,
        "SELECT count(*) FROM information_schema.tables WHERE table_name = 'da_names'",
    );
    assert_eq!(expected, "1");
    for sql in [
        "SELECT count(*) FROM \"information_schema\".\"TABLES\" WHERE table_name = 'da_names'",
        "SELECT count(*) FROM INFORMATION_SCHEMA.TABLES WHERE table_name = 'da_names'",
        "SELECT count(*) FROM heliosdb.information_schema.tables WHERE table_name = 'da_names'",
    ] {
        assert_eq!(one(&db, sql), expected, "{sql}");
    }
    let class = one(&db, "SELECT count(*) FROM pg_class WHERE relname = 'da_names'");
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM heliosdb.pg_catalog.pg_class WHERE relname = 'da_names'"
        ),
        class
    );
    assert_eq!(
        one(&db, "SELECT count(*) FROM main.sqlite_master WHERE name = 'da_names'"),
        "1"
    );
}

#[test]
fn pg_catalog_qualifier_never_reaches_a_user_table() {
    let db = db();
    db.execute("CREATE TABLE users (id INT)").unwrap();
    db.execute("INSERT INTO users VALUES (1)").unwrap();
    assert_eq!(one(&db, "SELECT count(*) FROM users"), "1");
    let error = db
        .query("SELECT * FROM pg_catalog.users", &[])
        .expect_err("pg_catalog.users is not the user table users");
    assert!(error.to_string().contains("users"), "{error}");
    db.execute("CREATE VIEW users_view AS SELECT id FROM users").unwrap();
    assert_eq!(one(&db, "SELECT count(*) FROM users_view"), "1");
    db.query("SELECT * FROM pg_catalog.users_view", &[])
        .expect_err("pg_catalog.users_view is not the user view users_view");
}

#[test]
fn sqlite_master_lists_tables_indexes_and_views_with_runnable_sql() {
    let db = db();
    db.execute("CREATE TABLE da_parent (id INT PRIMARY KEY, name TEXT NOT NULL)")
        .unwrap();
    db.execute("CREATE INDEX da_parent_name ON da_parent (name)").unwrap();
    db.execute("CREATE VIEW da_view AS SELECT id FROM da_parent").unwrap();
    let objects = rows(
        &db,
        "SELECT type, name, tbl_name FROM sqlite_master WHERE name LIKE 'da\\_%' ORDER BY type, name",
    );
    assert_eq!(
        objects,
        vec![
            vec!["index", "da_parent_name", "da_parent"],
            vec!["table", "da_parent", "da_parent"],
            vec!["view", "da_view", "da_view"],
        ]
    );
    // sqlite_schema is the same relation under SQLite's newer name.
    assert_eq!(
        rows(&db, "SELECT type, name, sql FROM sqlite_schema ORDER BY type, name"),
        rows(&db, "SELECT type, name, sql FROM sqlite_master ORDER BY type, name")
    );
    // rootpage is stable from one read to the next.
    assert_eq!(
        one(&db, "SELECT rootpage FROM sqlite_master WHERE name = 'da_parent'"),
        one(&db, "SELECT rootpage FROM sqlite_master WHERE name = 'da_parent'")
    );
    // The sql text of every object recreates it in an empty database, in
    // dependency order (tables, then indexes and views).
    let ddl = rows(
        &db,
        "SELECT sql FROM sqlite_master WHERE name LIKE 'da\\_%' AND sql IS NOT NULL \
         ORDER BY CASE type WHEN 'table' THEN 0 ELSE 1 END, name",
    );
    let fresh = EmbeddedDatabase::new_in_memory().unwrap();
    for statement in &ddl {
        fresh
            .execute(&statement[0])
            .unwrap_or_else(|e| panic!("`{}` does not re-run: {e}", statement[0]));
    }
    assert_eq!(
        rows(
            &fresh,
            "SELECT type, name, tbl_name FROM sqlite_master WHERE name LIKE 'da\\_%' ORDER BY type, name"
        ),
        objects
    );
    // Nothing temporary here: sqlite_temp_master is empty.
    assert_eq!(one(&db, "SELECT count(*) FROM sqlite_temp_master"), "0");
}

#[test]
fn sqlite_master_joins_and_filters_like_a_table() {
    let db = db();
    db.execute("CREATE TABLE da_j (id INT)").unwrap();
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM sqlite_master m JOIN hdb_tables t ON t.table_name = m.name \
             WHERE m.type = 'table' AND m.name = 'da_j'"
        ),
        "1"
    );
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM hdb_tables WHERE table_name IN \
             (SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'da_j')"
        ),
        "1"
    );
}

/// A role reads an alias without a privilege on anything, and is shown the
/// objects of the relations it may see: not the creating statement of a table
/// it holds nothing on, nor that table's indexes.
#[test]
fn a_role_reads_sqlite_master_and_sees_only_its_relations() {
    let db = db();
    db.execute("CREATE ROLE da_app LOGIN").unwrap();
    db.execute("CREATE TABLE da_granted (id INT)").unwrap();
    db.execute("CREATE TABLE da_hidden (id INT, secret TEXT)").unwrap();
    db.execute("CREATE INDEX da_hidden_secret ON da_hidden (secret)")
        .unwrap();
    db.execute("GRANT SELECT ON da_granted TO da_app").unwrap();
    assert_eq!(
        rows(
            &db,
            "SELECT name FROM sqlite_master WHERE name LIKE 'da\\_%' ORDER BY name"
        ),
        vec![vec!["da_granted"], vec!["da_hidden"], vec!["da_hidden_secret"]]
    );
    let app = db.create_session("da_app", IsolationLevel::ReadCommitted).unwrap();
    for sql in [
        "SELECT name FROM sqlite_master WHERE name LIKE 'da\\_%' ORDER BY name",
        "SELECT object_name FROM hdb_schema_objects WHERE object_name LIKE 'da\\_%' ORDER BY object_name",
    ] {
        let (seen, _) = db
            .query_with_columns_for_session(app, sql)
            .unwrap_or_else(|e| panic!("`{sql}`: {e}"));
        let seen: Vec<String> = seen.iter().map(|r| s(&r.values[0])).collect();
        assert_eq!(seen, vec!["da_granted"], "`{sql}`");
    }
}
