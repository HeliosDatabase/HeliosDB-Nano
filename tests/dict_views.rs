#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
#![allow(clippy::assert_is_empty)]
//! The canonical `hdb_*` views on the embedded route.

use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{Column, DataType, EmbeddedDatabase, Schema, Value};

fn s(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => "NULL".to_string(),
        other => other.to_string(),
    }
}

/// Rows and column names of `sql`, required equal on both statement families.
fn both(db: &EmbeddedDatabase, sql: &str) -> (Vec<Vec<String>>, Vec<String>) {
    let (a, ac) = db.query_with_columns(sql).unwrap_or_else(|e| panic!("`{sql}`: {e}"));
    let (b, bc) = db
        .query_params_with_columns(sql, &[])
        .unwrap_or_else(|e| panic!("`{sql}` (params): {e}"));
    let render = |rows: &[heliosdb_nano::Tuple]| -> Vec<Vec<String>> {
        rows.iter().map(|r| r.values.iter().map(s).collect()).collect()
    };
    assert_eq!(ac, bc, "columns differ for `{sql}`");
    assert_eq!(render(&a), render(&b), "rows differ for `{sql}`");
    (render(&a), ac)
}

fn rows(db: &EmbeddedDatabase, sql: &str) -> Vec<Vec<String>> {
    both(db, sql).0
}

fn db() -> EmbeddedDatabase {
    EmbeddedDatabase::new_in_memory().expect("in-memory database")
}

fn hdb_views(db: &EmbeddedDatabase) -> Vec<String> {
    rows(
        db,
        "SELECT name FROM hdb_dictionary WHERE kind = 'view' AND name LIKE 'hdb_%' ORDER BY name",
    )
    .into_iter()
    .map(|r| r[0].clone())
    .collect()
}

#[test]
fn every_dictionary_view_is_listed_and_answers() {
    let db = db();
    let views = hdb_views(&db);
    for expected in [
        "hdb_databases",
        "hdb_schemas",
        "hdb_tables",
        "hdb_columns",
        "hdb_indexes",
        "hdb_index_columns",
        "hdb_constraints",
        "hdb_foreign_keys",
        "hdb_views",
        "hdb_materialized_views",
        "hdb_sequences",
        "hdb_routines",
        "hdb_routine_parameters",
        "hdb_triggers",
        "hdb_types",
        "hdb_branches",
        "hdb_sessions",
        "hdb_locks",
        "hdb_settings",
        "hdb_features",
        "hdb_roles",
        "hdb_privileges",
        "hdb_tenants",
        "hdb_policies",
        "hdb_replication_nodes",
        "hdb_replication_status",
        "hdb_vector_indexes",
        "hdb_storage_stats",
    ] {
        assert!(
            views.iter().any(|v| v == expected),
            "{expected} is not in hdb_dictionary: {views:?}"
        );
    }
    for view in &views {
        both(&db, &format!("SELECT * FROM {view}"));
        both(&db, &format!("SELECT * FROM hdb.{}", &view["hdb_".len()..]));
    }
}

#[test]
fn tables_columns_indexes_join() {
    let db = db();
    db.execute("CREATE TABLE dv_t (id INT PRIMARY KEY, name TEXT NOT NULL, note TEXT)")
        .unwrap();
    db.execute("CREATE INDEX dv_t_name ON dv_t (name)").unwrap();
    let t = rows(
        &db,
        "SELECT table_name, kind, is_internal, column_count FROM hdb_tables WHERE table_name = 'dv_t'",
    );
    assert_eq!(t, vec![vec!["dv_t", "table", "false", "3"]]);
    let c = rows(
        &db,
        "SELECT column_name, is_nullable FROM hdb_columns WHERE table_name = 'dv_t' ORDER BY ordinal_position",
    );
    assert_eq!(
        c,
        vec![vec!["id", "false"], vec!["name", "false"], vec!["note", "true"]]
    );
    let joined = rows(
        &db,
        "SELECT t.table_name, c.column_name, i.index_name FROM hdb_tables t \
         JOIN hdb_columns c ON c.schema_name = t.schema_name AND c.table_name = t.table_name \
         JOIN hdb_indexes i ON i.schema_name = t.schema_name AND i.table_name = t.table_name \
         WHERE t.table_name = 'dv_t' AND c.column_name = 'name' AND i.index_name = 'dv_t_name'",
    );
    assert_eq!(joined.len(), 1, "{joined:?}");
    let indexes = rows(
        &db,
        "SELECT index_name, method, is_unique, is_primary, key_count FROM hdb_indexes \
         WHERE table_name = 'dv_t' ORDER BY index_name",
    );
    assert_eq!(
        indexes,
        vec![
            vec!["dv_t_name", "btree", "false", "false", "1"],
            vec!["dv_t_pkey", "btree", "true", "true", "1"],
        ]
    );
    let keys = rows(
        &db,
        "SELECT i.index_name, k.ordinal_position, k.column_name, k.expression FROM hdb_indexes i \
         JOIN hdb_index_columns k ON k.schema_name = i.schema_name AND k.index_name = i.index_name \
         WHERE i.table_name = 'dv_t' ORDER BY i.index_name",
    );
    assert_eq!(
        keys,
        vec![
            vec!["dv_t_name", "1", "name", "NULL"],
            vec!["dv_t_pkey", "1", "id", "NULL"]
        ]
    );
}

#[test]
fn internal_tables_are_flagged_not_hidden() {
    let db = db();
    db.execute("CREATE TABLE dv_base (id INT)").unwrap();
    db.execute("CREATE MATERIALIZED VIEW dv_mv AS SELECT id FROM dv_base")
        .unwrap();
    let internal = rows(
        &db,
        "SELECT table_name FROM hdb_tables WHERE is_internal ORDER BY table_name",
    );
    assert!(
        internal
            .iter()
            .any(|r| r[0].starts_with("__mv_") || r[0].contains("dv_mv")),
        "{internal:?}"
    );
    let user = rows(
        &db,
        "SELECT count(*) FROM hdb_tables WHERE table_name = 'dv_base' AND NOT is_internal",
    );
    assert_eq!(user, vec![vec!["1"]]);
    let mv = rows(&db, "SELECT view_name FROM hdb_materialized_views");
    assert_eq!(mv, vec![vec!["dv_mv"]]);
}

#[test]
fn views_sequences_constraints_routines() {
    let db = db();
    db.execute("CREATE TABLE dv_p (id INT PRIMARY KEY)").unwrap();
    db.execute("CREATE TABLE dv_c (id INT PRIMARY KEY, p INT REFERENCES dv_p(id))")
        .unwrap();
    db.execute("CREATE VIEW dv_v AS SELECT id FROM dv_p").unwrap();
    db.execute("CREATE SEQUENCE dv_seq").unwrap();
    db.execute("CREATE FUNCTION dv_f(a INTEGER) RETURNS INTEGER AS $$ SELECT $1 $$ LANGUAGE sql")
        .unwrap();
    assert_eq!(
        rows(&db, "SELECT view_name FROM hdb_views WHERE view_name = 'dv_v'"),
        vec![vec!["dv_v"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT sequence_name FROM hdb_sequences WHERE sequence_name = 'dv_seq'"
        ),
        vec![vec!["dv_seq"]]
    );
    let routine = rows(
        &db,
        "SELECT routine_name, routine_kind, argument_count FROM hdb_routines WHERE routine_name = 'dv_f'",
    );
    assert_eq!(routine, vec![vec!["dv_f", "function", "1"]]);
    let pk = rows(
        &db,
        "SELECT constraint_type FROM hdb_constraints WHERE table_name = 'dv_p'",
    );
    assert!(pk.iter().any(|r| r[0] == "PRIMARY KEY"), "{pk:?}");
    assert!(!rows(&db, "SELECT * FROM hdb_foreign_keys").is_empty());
}

#[test]
fn routines_list_their_parameters() {
    let db = db();
    db.execute("CREATE FUNCTION dv_add(a INTEGER, b TEXT) RETURNS BIGINT AS $$ SELECT 1 $$ LANGUAGE sql")
        .unwrap();
    let routine = rows(
        &db,
        "SELECT schema_name, routine_kind, lower(language), return_type, argument_types, argument_count \
         FROM hdb_routines WHERE routine_name = 'dv_add'",
    );
    assert_eq!(
        routine,
        vec![vec!["public", "function", "sql", "INT8", "INT4, TEXT", "2"]]
    );
    let joined = rows(
        &db,
        "SELECT p.ordinal_position, p.parameter_name, p.parameter_mode, p.data_type, p.has_default \
         FROM hdb_routines r JOIN hdb_routine_parameters p ON p.routine_oid = r.oid \
         WHERE r.routine_name = 'dv_add' ORDER BY p.ordinal_position",
    );
    assert_eq!(
        joined,
        vec![
            vec!["1", "a", "IN", "INT4", "false"],
            vec!["2", "b", "IN", "TEXT", "false"]
        ]
    );
    // The identifier is the one pg_proc gives the routine.
    let same = rows(
        &db,
        "SELECT count(*) FROM hdb_routines r JOIN pg_proc p ON p.oid = r.oid WHERE r.routine_name = 'dv_add'",
    );
    assert_eq!(same, vec![vec!["1"]]);
}

#[test]
fn triggers_settings_and_roles() {
    let db = db();
    db.execute("CREATE TABLE dv_trg (id INT, status TEXT)").unwrap();
    db.execute(
        "CREATE FUNCTION dv_stamp() RETURNS TRIGGER AS $$ BEGIN NEW.status = 'x'; RETURN NEW; END $$ LANGUAGE plpgsql",
    )
    .unwrap();
    db.execute("CREATE TRIGGER dv_before BEFORE INSERT OR UPDATE ON dv_trg FOR EACH ROW EXECUTE FUNCTION dv_stamp()")
        .unwrap();
    let trigger = rows(
        &db,
        "SELECT schema_name, table_name, timing, events, for_each, is_enabled, created_at IS NOT NULL \
         FROM hdb_triggers WHERE trigger_name = 'dv_before'",
    );
    assert_eq!(
        trigger,
        vec![vec![
            "public",
            "dv_trg",
            "BEFORE",
            "INSERT OR UPDATE",
            "ROW",
            "true",
            "true"
        ]]
    );

    let setting = rows(
        &db,
        "SELECT count(*) FROM hdb_settings WHERE name = 'search_path' AND value IS NOT NULL",
    );
    assert_eq!(setting, vec![vec!["1"]]);

    db.execute("CREATE ROLE dv_role LOGIN").unwrap();
    let role = rows(
        &db,
        "SELECT role_name, has_login, is_superuser FROM hdb_roles WHERE role_name = 'dv_role'",
    );
    assert_eq!(role, vec![vec!["dv_role", "true", "false"]]);
}

/// A role sees the relations it owns or holds a privilege on; the others are
/// left out, as in PostgreSQL's `information_schema`.
#[test]
fn a_role_sees_only_the_relations_it_may_use() {
    let db = db();
    db.execute("CREATE ROLE dv_app LOGIN").unwrap();
    db.execute("CREATE TABLE dv_granted (id INT)").unwrap();
    db.execute("CREATE TABLE dv_hidden (id INT)").unwrap();
    db.execute("GRANT SELECT ON dv_granted TO dv_app").unwrap();
    // The administrator sees both.
    assert_eq!(
        rows(
            &db,
            "SELECT table_name FROM hdb_tables WHERE table_name LIKE 'dv_%' ORDER BY table_name"
        ),
        vec![vec!["dv_granted"], vec!["dv_hidden"]]
    );
    let app = db.create_session("dv_app", IsolationLevel::ReadCommitted).unwrap();
    for sql in [
        "SELECT table_name FROM hdb_tables WHERE table_name LIKE 'dv_%' ORDER BY table_name",
        "SELECT DISTINCT table_name FROM hdb_columns WHERE table_name LIKE 'dv_%' ORDER BY table_name",
    ] {
        let (seen, _) = db
            .query_with_columns_for_session(app, sql)
            .unwrap_or_else(|e| panic!("`{sql}`: {e}"));
        let seen: Vec<String> = seen.iter().map(|r| s(&r.values[0])).collect();
        assert_eq!(seen, vec!["dv_granted"], "`{sql}`");
    }
}

/// A role needs no privilege to read the dictionary, by a view's own name or
/// by an alias of it. A table of an earlier release that has the name of a
/// system view is a table: it is read only with a privilege on it.
#[test]
fn a_role_reads_the_dictionary_but_not_a_table_named_like_a_view() {
    let db = db();
    db.execute("CREATE ROLE dv_reader LOGIN").unwrap();
    let reader = db.create_session("dv_reader", IsolationLevel::ReadCommitted).unwrap();
    for sql in [
        "SELECT name FROM hdb_features",
        "SELECT name FROM heliosdb_features",
        "SELECT count(*) FROM heliosdb_features",
        "SELECT name FROM hdb.features",
    ] {
        let (seen, _) = db
            .query_with_columns_for_session(reader, sql)
            .unwrap_or_else(|e| panic!("`{sql}`: {e}"));
        assert!(!seen.is_empty(), "`{sql}`");
    }
    db.storage
        .catalog()
        .create_table("pg_inherits", Schema::new(vec![Column::new("id", DataType::Int4)]))
        .unwrap();
    db.execute("INSERT INTO pg_inherits VALUES (1)").unwrap();
    let refused = db.query_with_columns_for_session(reader, "SELECT id FROM pg_inherits");
    assert!(
        refused
            .as_ref()
            .is_err_and(|e| e.to_string().contains("permission denied")),
        "{refused:?}"
    );
    db.execute("GRANT SELECT ON pg_inherits TO dv_reader").unwrap();
    let (granted, _) = db
        .query_with_columns_for_session(reader, "SELECT id FROM pg_inherits")
        .unwrap();
    assert_eq!(granted.len(), 1);
}

#[test]
fn branches_follow_the_session_and_report_the_parent() {
    let db = db();
    db.execute("CREATE BRANCH dv_dev FROM main AS OF NOW").unwrap();
    let b = rows(
        &db,
        "SELECT branch_name, parent_branch FROM hdb_branches WHERE branch_name = 'dv_dev'",
    );
    assert_eq!(b, vec![vec!["dv_dev", "main"]]);
    // A table made on the branch is not on main.
    db.execute("USE BRANCH dv_dev").unwrap();
    db.execute("CREATE TABLE dv_on_branch (id INT)").unwrap();
    assert_eq!(
        rows(&db, "SELECT count(*) FROM hdb_tables WHERE table_name = 'dv_on_branch'"),
        vec![vec!["1"]]
    );
    db.execute("USE BRANCH main").unwrap();
    assert_eq!(
        rows(&db, "SELECT count(*) FROM hdb_tables WHERE table_name = 'dv_on_branch'"),
        vec![vec!["0"]]
    );
}

#[test]
fn unmeasured_values_are_null_not_zero() {
    let db = db();
    let r = rows(&db, "SELECT count(*) FROM hdb_branches WHERE size_bytes = 0");
    assert_eq!(r, vec![vec!["0"]]);
}

#[test]
fn limit_and_offset_over_dictionary_views_and_hdb_schema() {
    let db = db();
    let (all_rows, _) = both(&db, "SELECT name FROM hdb_dictionary ORDER BY name");
    assert!(all_rows.len() >= 3);
    let (limited, _) = both(&db, "SELECT name FROM hdb_dictionary LIMIT 2 OFFSET 1");
    assert_eq!(limited.len(), 2);
    let (hdb_limited, _) = both(&db, "SELECT * FROM hdb.features LIMIT 1");
    assert_eq!(hdb_limited.len(), 1);
}

/// The reference page is generated from the registry. Run with
/// `UPDATE_DICTIONARY_DOC=1` to rewrite it.
#[test]
fn reference_page_matches_the_registry() {
    let db = db();
    let mut page = String::from(
        "# The `hdb_*` dictionary\n\nGenerated from the registry by `tests/dict_views.rs`; do not edit by hand.\n\
         Conventions: `snake_case` names; the same thing has the same column name in every view \
         (`schema_name`, `table_name`, `column_name`, `index_name`, `role_name`, `branch_name`, `database_name`, \
         `created_at`, `owner`); booleans start with `is_` or `has_`; sizes are bytes in `*_bytes`; \
         an unmeasured value is NULL, never 0. `hdb.x` is another spelling of `hdb_x`.\n",
    );
    let described = rows(
        &db,
        "SELECT name, description FROM hdb_dictionary WHERE kind = 'view' AND name LIKE 'hdb_%' ORDER BY name",
    );
    for row in described {
        let (_, columns) = both(&db, &format!("SELECT * FROM {} LIMIT 0", row[0]));
        page.push_str(&format!(
            "\n## `{}`\n\n{}\n\nColumns: {}\n",
            row[0],
            row[1],
            columns.iter().map(|c| format!("`{c}`")).collect::<Vec<_>>().join(", ")
        ));
    }
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/reference/dictionary.md");
    if std::env::var("UPDATE_DICTIONARY_DOC").is_ok() {
        std::fs::write(&path, &page).unwrap();
    }
    let on_disk = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        on_disk, page,
        "docs/reference/dictionary.md is stale: run with UPDATE_DICTIONARY_DOC=1"
    );
}
