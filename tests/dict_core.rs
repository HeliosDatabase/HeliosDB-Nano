#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
#![allow(clippy::assert_is_empty)]
//! The foundation of the system dictionary, on the embedded route.
//!
//! Every read goes through both statement families (`query_with_columns` and
//! `query_params_with_columns`) and both must agree. The PostgreSQL wire is
//! covered by the in-module tests next to the protocol handler.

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
    let (text_rows, text_cols) = db
        .query_with_columns(sql)
        .unwrap_or_else(|e| panic!("text family failed on `{sql}`: {e}"));
    let (param_rows, param_cols) = db
        .query_params_with_columns(sql, &[])
        .unwrap_or_else(|e| panic!("params family failed on `{sql}`: {e}"));
    let render = |rows: &[heliosdb_nano::Tuple]| -> Vec<Vec<String>> {
        rows.iter().map(|r| r.values.iter().map(s).collect()).collect()
    };
    let text = render(&text_rows);
    assert_eq!(text_cols, param_cols, "columns differ between families for `{sql}`");
    assert_eq!(text, render(&param_rows), "rows differ between families for `{sql}`");
    (text, text_cols)
}

fn rows(db: &EmbeddedDatabase, sql: &str) -> Vec<Vec<String>> {
    both(db, sql).0
}

fn one(db: &EmbeddedDatabase, sql: &str) -> String {
    let r = rows(db, sql);
    assert_eq!(r.len(), 1, "`{sql}` must return one row, got {r:?}");
    r[0][0].clone()
}

/// The statement must be refused on both statement families; returns both messages.
fn refused(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    let text = db
        .execute(sql)
        .expect_err(&format!("`{sql}` must be refused (text family)"));
    let params = db
        .execute_params(sql, &[])
        .expect_err(&format!("`{sql}` must be refused (params family)"));
    vec![text.to_string(), params.to_string()]
}

fn db() -> EmbeddedDatabase {
    EmbeddedDatabase::new_in_memory().expect("in-memory database")
}

// ---------------------------------------------------------------------------
// Item 1: producers reach the routine registry
// ---------------------------------------------------------------------------

#[test]
fn pg_proc_lists_user_functions_and_procedures() {
    let db = db();
    db.execute("CREATE TABLE dc_audit (id INTEGER)").unwrap();
    db.execute("CREATE FUNCTION dc_add(a INTEGER, b TEXT) RETURNS INTEGER AS $$ SELECT $1 $$ LANGUAGE sql")
        .unwrap();
    db.execute("CREATE PROCEDURE dc_ins(p INTEGER) LANGUAGE sql AS $$INSERT INTO dc_audit VALUES ($p)$$")
        .unwrap();

    let got = rows(
        &db,
        "SELECT proname, prokind, prorettype, proargtypes, pronargs, prolang FROM pg_proc ORDER BY proname",
    );
    assert_eq!(
        got,
        vec![
            vec!["dc_add", "f", "23", "23 25", "2", "14"],
            vec!["dc_ins", "p", "2278", "23", "1", "14"],
        ],
        "pg_proc must list the function and the procedure with their types"
    );

    // The body is there, the schema joins, and the schema-qualified spelling agrees.
    assert!(one(&db, "SELECT prosrc FROM pg_proc WHERE proname = 'dc_add'").contains("SELECT $1"));
    assert_eq!(
        one(
            &db,
            "SELECT n.nspname FROM pg_catalog.pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace \
             WHERE p.proname = 'dc_ins'"
        ),
        "public"
    );
    let oid_before = one(&db, "SELECT oid FROM pg_proc WHERE proname = 'dc_ins'");

    db.execute("DROP FUNCTION dc_add").unwrap();
    assert_eq!(rows(&db, "SELECT proname FROM pg_proc"), vec![vec!["dc_ins"]]);
    assert_eq!(
        one(&db, "SELECT oid FROM pg_proc WHERE proname = 'dc_ins'"),
        oid_before,
        "a routine's oid does not move when another routine is dropped"
    );
}

#[test]
fn pg_proc_is_scoped_to_its_own_database() {
    let a = db();
    let b = db();
    a.execute("CREATE FUNCTION dc_only_a(x INTEGER) RETURNS INTEGER AS $$ SELECT $1 $$ LANGUAGE sql")
        .unwrap();
    assert_eq!(rows(&a, "SELECT proname FROM pg_proc"), vec![vec!["dc_only_a"]]);
    assert!(
        rows(&b, "SELECT proname FROM pg_proc").is_empty(),
        "another open database must not see this one's routines"
    );
}

// ---------------------------------------------------------------------------
// Item 2: one internal-object predicate
// ---------------------------------------------------------------------------

#[test]
fn a_user_table_named_mv_x_is_a_table() {
    let db = db();
    db.execute("CREATE TABLE mv_x (id INTEGER PRIMARY KEY, note TEXT)")
        .unwrap();
    assert_eq!(
        rows(&db, "SELECT type, name FROM sqlite_master WHERE name = 'mv_x'"),
        vec![vec!["table", "mv_x"]],
        "a user table whose name starts with mv_ is a table"
    );
    assert_eq!(
        one(
            &db,
            "SELECT table_type FROM information_schema.tables WHERE table_name = 'mv_x'"
        ),
        "BASE TABLE"
    );
    assert_eq!(one(&db, "SELECT relkind FROM pg_class WHERE relname = 'mv_x'"), "r");
    assert_eq!(one(&db, "SELECT count(*) FROM pg_tables WHERE tablename = 'mv_x'"), "1");
}

#[test]
fn a_materialized_view_data_table_is_internal() {
    let db = db();
    db.execute("CREATE TABLE dc_base (id INTEGER PRIMARY KEY, n INTEGER)")
        .unwrap();
    db.execute("INSERT INTO dc_base VALUES (1, 10), (2, 20)").unwrap();
    db.execute("CREATE MATERIALIZED VIEW dc_mv AS SELECT id, n FROM dc_base")
        .unwrap();

    for sql in [
        "SELECT count(*) FROM information_schema.tables WHERE table_name LIKE '\\_\\_mv\\_%'",
        "SELECT count(*) FROM pg_tables WHERE tablename LIKE '\\_\\_mv\\_%'",
        "SELECT count(*) FROM sqlite_master WHERE name LIKE '\\_\\_mv\\_%'",
        "SELECT count(*) FROM pg_class WHERE relname LIKE '\\_\\_mv\\_%'",
    ] {
        assert_eq!(
            one(&db, sql),
            "0",
            "the data table of a materialized view is internal: {sql}"
        );
    }
    assert_eq!(
        rows(&db, "SELECT type, name FROM sqlite_master WHERE name = 'dc_mv'"),
        vec![vec!["view", "dc_mv"]]
    );
    // pg_class shows the materialized view itself, and its columns join.
    assert_eq!(one(&db, "SELECT relkind FROM pg_class WHERE relname = 'dc_mv'"), "m");
    assert_eq!(
        rows(
            &db,
            "SELECT a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
             WHERE c.relname = 'dc_mv' AND a.attnum > 0 ORDER BY a.attnum"
        ),
        vec![vec!["id"], vec!["n"]]
    );
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_matviews WHERE matviewname = 'dc_mv'"),
        "1"
    );
    // The view still reads.
    assert_eq!(one(&db, "SELECT count(*) FROM dc_mv"), "2");
}

// ---------------------------------------------------------------------------
// Item 3: reserved names
// ---------------------------------------------------------------------------

#[test]
fn reserved_names_are_refused() {
    let db = db();
    db.execute("CREATE TABLE dc_ok (id INTEGER PRIMARY KEY)").unwrap();
    for sql in [
        "CREATE TABLE hdb_mine (id INTEGER)",
        "CREATE TABLE IF NOT EXISTS hdb_mine (id INTEGER)",
        "CREATE TABLE pg_class (id INTEGER)",
        "CREATE TABLE public.pg_settings (id INTEGER)",
        "CREATE TABLE app.hdb_mine (id INTEGER)",
        "CREATE TABLE hdb.mine (id INTEGER)",
        "CREATE TABLE information_schema.tables (id INTEGER)",
        "CREATE TABLE sqlite_master (id INTEGER)",
        "CREATE TABLE hdb_ctas AS SELECT 1 AS x",
        "CREATE VIEW hdb_v AS SELECT id FROM dc_ok",
        "CREATE VIEW pg_tables AS SELECT id FROM dc_ok",
        "CREATE MATERIALIZED VIEW hdb_mv AS SELECT id FROM dc_ok",
        "ALTER TABLE dc_ok RENAME TO hdb_renamed",
        "ALTER TABLE dc_ok RENAME TO pg_class",
    ] {
        for message in refused(&db, sql) {
            assert!(
                message.contains("is reserved for the system dictionary"),
                "`{sql}` must be refused as a reserved name, got: {message}"
            );
        }
    }
    // Nothing was created, and the table that was not renamed is still there.
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM information_schema.tables WHERE table_name LIKE 'hdb\\_%'"
        ),
        "0"
    );
    assert_eq!(one(&db, "SELECT count(*) FROM dc_ok"), "0");
    // pg_class is still the catalog.
    assert_eq!(one(&db, "SELECT relkind FROM pg_class WHERE relname = 'dc_ok'"), "r");

    // Names that only look similar stay free.
    db.execute("CREATE TABLE hdbx (id INTEGER)").unwrap();
    db.execute("CREATE TABLE my_hdb_t (id INTEGER)").unwrap();
    db.execute("CREATE TABLE pg_class_backup (id INTEGER)").unwrap();
    db.execute("CREATE VIEW dc_v AS SELECT id FROM dc_ok").unwrap();
    db.execute("ALTER TABLE hdbx RENAME TO hdbx2").unwrap();
}

/// A database made by an earlier release may hold a user table with the name
/// of a system view. It keeps reading its own table, also after a reopen.
#[test]
fn an_existing_user_table_with_the_name_of_a_system_view_wins() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![
        Column::new("id", DataType::Int4),
        Column::new("note", DataType::Text),
    ]);
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        // The catalog call is how such a table is made today: the statement is refused.
        db.storage.catalog().create_table("pg_inherits", schema).unwrap();
        db.execute("INSERT INTO pg_inherits VALUES (7, 'mine')").unwrap();
        assert_eq!(
            rows(&db, "SELECT id, note FROM pg_inherits"),
            vec![vec!["7", "mine"]],
            "the user table wins over the system view of the same name"
        );
        assert_eq!(one(&db, "SELECT count(*) FROM pg_inherits"), "1");
        assert_eq!(one(&db, "SELECT p.note FROM pg_inherits p WHERE p.id = 7"), "mine");
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(rows(&db, "SELECT id, note FROM pg_inherits"), vec![vec!["7", "mine"]]);
    // Once the table is gone the name is the system view again.
    db.execute("DROP TABLE pg_inherits").unwrap();
    assert!(rows(&db, "SELECT * FROM pg_inherits").is_empty());
    for message in refused(&db, "CREATE TABLE pg_inherits (id INTEGER)") {
        assert!(message.contains("is reserved for the system dictionary"), "{message}");
    }
}

/// Engine-owned `_hdb_code_*` / `_hdb_graph_*` tables are protected while the
/// feature that owns them is compiled into the binary.
#[test]
fn engine_tables_are_protected_while_their_feature_is_compiled_in() {
    let db = db();
    db.execute("CREATE TABLE IF NOT EXISTS _hdb_code_dc_probe (id INTEGER)")
        .unwrap();
    db.execute("CREATE TABLE IF NOT EXISTS _hdb_graph_dc_probe (id INTEGER)")
        .unwrap();
    for (feature_on, table) in [
        (cfg!(feature = "code-graph"), "_hdb_code_dc_probe"),
        (cfg!(feature = "graph-rag"), "_hdb_graph_dc_probe"),
    ] {
        let statements = [
            format!("ALTER TABLE {table} ADD COLUMN extra INTEGER"),
            format!("ALTER TABLE {table} RENAME TO dc_stolen"),
            format!("DROP TABLE {table}"),
        ];
        if feature_on {
            for sql in &statements {
                for message in refused(&db, sql) {
                    assert!(
                        message.contains("is owned by the engine"),
                        "`{sql}` must be refused, got: {message}"
                    );
                }
            }
            assert_eq!(one(&db, &format!("SELECT count(*) FROM {table}")), "0");
        } else {
            // Nothing owns the table in this binary: it is an ordinary table.
            db.execute(&statements[0]).unwrap();
            db.execute(&statements[2]).unwrap();
        }
    }
}

// ---------------------------------------------------------------------------
// Item 4: stable object identifiers
// ---------------------------------------------------------------------------

fn oid_snapshot(db: &EmbeddedDatabase) -> Vec<Vec<String>> {
    let mut out = rows(
        db,
        "SELECT relkind, relname, oid FROM pg_class WHERE relname IN \
         ('dc_parent', 'dc_child', 'dc_child_tag', 'dc_view', 'dc_seq') ORDER BY relkind, relname",
    );
    out.extend(rows(
        db,
        "SELECT k.contype, k.conname, k.oid FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid \
         WHERE c.relname = 'dc_child' ORDER BY k.contype, k.conname",
    ));
    out.extend(rows(
        db,
        "SELECT 'n', nspname, oid FROM pg_namespace WHERE nspname = 'dc_app'",
    ));
    out
}

#[test]
fn object_identifiers_are_stable_across_ddl_and_join() {
    let db = db();
    db.execute("CREATE SCHEMA dc_app").unwrap();
    db.execute("CREATE TABLE dc_parent (id INTEGER PRIMARY KEY, name TEXT UNIQUE)")
        .unwrap();
    db.execute(
        "CREATE TABLE dc_child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES dc_parent(id), tag TEXT, \
         CONSTRAINT dc_child_tag_ck CHECK (tag <> ''))",
    )
    .unwrap();
    db.execute("CREATE INDEX dc_child_tag ON dc_child (tag)").unwrap();
    db.execute("CREATE VIEW dc_view AS SELECT id FROM dc_child").unwrap();
    db.execute("CREATE SEQUENCE dc_seq").unwrap();

    let before = oid_snapshot(&db);
    assert!(
        before.len() >= 7,
        "tables, index, view, sequence, constraints and schema: {before:?}"
    );
    for row in &before {
        let oid: i64 = row[2].parse().unwrap();
        assert!(
            oid >= 16384,
            "{row:?}: an object identifier is above the built-in range"
        );
    }

    // Names that sort before, between and after the existing ones, and a drop.
    db.execute("CREATE TABLE aaa_dc_first (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.execute("CREATE TABLE dc_between (id INTEGER PRIMARY KEY, v TEXT UNIQUE)")
        .unwrap();
    db.execute("CREATE INDEX aaa_dc_idx ON dc_between (v)").unwrap();
    db.execute("CREATE VIEW aaa_dc_view AS SELECT id FROM dc_between")
        .unwrap();
    db.execute("CREATE SEQUENCE aaa_dc_seq").unwrap();
    db.execute("CREATE TABLE zzz_dc_last (id INTEGER PRIMARY KEY)").unwrap();
    db.execute("DROP TABLE aaa_dc_first").unwrap();
    assert_eq!(
        oid_snapshot(&db),
        before,
        "identifiers must not move when other objects come and go"
    );

    // The joins clients write.
    assert_eq!(
        rows(
            &db,
            "SELECT a.attname FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid \
             WHERE c.relname = 'dc_child' AND a.attnum > 0 ORDER BY a.attnum"
        ),
        vec![vec!["id"], vec!["parent_id"], vec!["tag"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT ic.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid \
             JOIN pg_class ic ON ic.oid = i.indexrelid WHERE c.relname = 'dc_child' AND ic.relname = 'dc_child_tag'"
        ),
        vec![vec!["dc_child_tag"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT p.relname FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid \
             JOIN pg_class p ON p.oid = k.confrelid WHERE c.relname = 'dc_child' AND k.contype = 'f'"
        ),
        vec![vec!["dc_parent"]]
    );
    // One identifier names one relation.
    let (total, distinct) = (
        one(&db, "SELECT count(*) FROM pg_class"),
        one(&db, "SELECT count(DISTINCT oid) FROM pg_class"),
    );
    assert_eq!(total, distinct, "pg_class.oid must be unique");
    let (total, distinct) = (
        one(&db, "SELECT count(*) FROM pg_constraint"),
        one(&db, "SELECT count(DISTINCT oid) FROM pg_constraint"),
    );
    assert_eq!(total, distinct, "pg_constraint.oid must be unique");
    // No relation identifier is also a type identifier.
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_class c JOIN pg_type t ON t.oid = c.oid"),
        "0",
        "a relation identifier must not collide with a type identifier"
    );
}

// ---------------------------------------------------------------------------
// Item 5: pg_tables has one shape
// ---------------------------------------------------------------------------

#[test]
fn pg_tables_has_the_postgresql_shape_and_real_values() {
    let db = db();
    db.execute("CREATE SCHEMA dc_s").unwrap();
    db.execute("CREATE TABLE dc_keyed (id INTEGER PRIMARY KEY)").unwrap();
    db.execute("CREATE TABLE dc_plain (v TEXT)").unwrap();
    db.execute("CREATE TABLE dc_s.dc_scoped (id INTEGER PRIMARY KEY)")
        .unwrap();
    let expected_columns = [
        "schemaname",
        "tablename",
        "tableowner",
        "tablespace",
        "hasindexes",
        "hasrules",
        "hastriggers",
        "rowsecurity",
    ];
    for sql in [
        "SELECT * FROM pg_tables",
        "SELECT * FROM pg_catalog.pg_tables WHERE schemaname = 'public'",
    ] {
        assert_eq!(both(&db, sql).1, expected_columns, "{sql}");
    }
    assert_eq!(
        rows(
            &db,
            "SELECT schemaname, tablename, hasindexes FROM pg_tables WHERE tablename LIKE 'dc\\_%' ORDER BY tablename"
        ),
        vec![
            vec!["public", "dc_keyed", "true"],
            vec!["public", "dc_plain", "false"],
            vec!["dc_s", "dc_scoped", "true"],
        ]
    );
}

// ---------------------------------------------------------------------------
// Item 6: the dictionary of the dictionary, and aliases
// ---------------------------------------------------------------------------

#[test]
fn hdb_dictionary_lists_every_system_view() {
    let db = db();
    assert_eq!(
        both(&db, "SELECT * FROM hdb_dictionary").1,
        ["name", "kind", "canonical", "family", "description"]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT name, kind, canonical, family FROM hdb_dictionary WHERE name IN \
             ('hdb_dictionary', 'hdb_features', 'heliosdb_features', 'pg_class', 'information_schema.tables', \
              'sqlite_master', 'heliosdb_config') ORDER BY name"
        ),
        vec![
            vec!["hdb_dictionary", "view", "NULL", "hdb"],
            vec!["hdb_features", "view", "NULL", "hdb"],
            vec!["heliosdb_config", "view", "NULL", "legacy"],
            vec!["heliosdb_features", "alias", "hdb_features", "legacy"],
            vec!["information_schema.tables", "view", "NULL", "information_schema"],
            vec!["pg_class", "view", "NULL", "postgresql"],
            vec!["sqlite_master", "alias", "hdb_schema_objects", "sqlite"],
        ]
    );
    let total: i64 = one(&db, "SELECT count(*) FROM hdb_dictionary").parse().unwrap();
    assert!(total >= 78, "every registered view is listed, got {total}");
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM hdb_dictionary WHERE description IS NULL OR description = ''"
        ),
        "0",
        "every entry is described"
    );
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM hdb_dictionary WHERE family NOT IN \
             ('hdb', 'postgresql', 'information_schema', 'sqlite', 'mysql', 'legacy')"
        ),
        "0"
    );
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM hdb_dictionary WHERE (kind = 'alias' AND canonical IS NULL) \
             OR (kind = 'view' AND canonical IS NOT NULL) OR kind NOT IN ('view', 'alias')"
        ),
        "0",
        "an alias names its canonical view and a view names none"
    );
    // The schema-qualified spelling.
    assert_eq!(one(&db, "SELECT count(*) FROM hdb.dictionary"), total.to_string());
}

#[test]
fn an_alias_is_a_projection_over_its_canonical_view() {
    let db = db();
    let (canonical, canonical_columns) = both(&db, "SELECT * FROM hdb_features ORDER BY name");
    let (alias, alias_columns) = both(&db, "SELECT * FROM heliosdb_features ORDER BY name");
    assert_eq!(canonical_columns, ["name", "compiled", "source"]);
    assert_eq!(alias_columns, canonical_columns);
    assert!(!canonical.is_empty());
    assert_eq!(alias, canonical, "the alias answers exactly as its canonical view");
    assert_eq!(rows(&db, "SELECT * FROM hdb.features ORDER BY name"), canonical);

    // Filterable, with and without a table alias.
    let first = canonical[0][0].clone();
    assert_eq!(
        rows(
            &db,
            &format!("SELECT name FROM heliosdb_features WHERE name = '{first}'")
        ),
        vec![vec![first.clone()]]
    );
    assert_eq!(
        rows(
            &db,
            &format!("SELECT f.name, f.compiled FROM heliosdb_features f WHERE f.name = '{first}'")
        ),
        vec![vec![first.clone(), canonical[0][1].clone()]]
    );
    assert_eq!(
        one(&db, "SELECT count(*) FROM heliosdb_features WHERE compiled"),
        one(&db, "SELECT count(*) FROM hdb_features WHERE compiled")
    );
    // Joinable, to its canonical view and to the dictionary.
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM heliosdb_features a JOIN hdb_features c ON c.name = a.name"
        ),
        canonical.len().to_string()
    );
    assert_eq!(
        one(
            &db,
            &format!(
                "SELECT d.canonical FROM hdb_dictionary d JOIN heliosdb_features f ON f.name <> d.name \
                 WHERE d.name = 'heliosdb_features' AND f.name = '{first}'"
            )
        ),
        "hdb_features"
    );
}

// ---------------------------------------------------------------------------
// Item 7: an empty answer is a decision, never a missing producer
// ---------------------------------------------------------------------------

#[test]
fn every_system_view_in_the_dictionary_answers() {
    let db = db();
    let names = rows(&db, "SELECT name FROM hdb_dictionary ORDER BY name");
    assert!(names.len() >= 78);
    for name in names {
        let name = &name[0];
        let sql = format!("SELECT * FROM {name}");
        for outcome in [
            db.query_with_columns(&sql).map(|_| ()),
            db.query_params_with_columns(&sql, &[]).map(|_| ()),
        ] {
            if let Err(e) = outcome {
                let message = e.to_string();
                assert!(
                    message.contains("pg_compare_branches takes two branch names"),
                    "`{sql}` must answer or refuse by design, got: {message}"
                );
            }
        }
    }
}
