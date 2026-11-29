#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
#![allow(clippy::assert_is_empty)]
//! Review cases for the system dictionary's foundation: the routes a reserved
//! name can still be reached by, tables of earlier releases that carry such a
//! name, object identifiers under a mixed catalog, and the PostgreSQL wire.

use heliosdb_nano::{
    protocol::postgres::server::{PgServer, PgServerConfig},
    Column, DataType, EmbeddedDatabase, Schema, Value,
};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio_postgres::{NoTls, SimpleQueryMessage};

const RESERVED: &str = "is reserved for the system dictionary";

fn s(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => "NULL".to_string(),
        other => other.to_string(),
    }
}

fn render(rows: &[heliosdb_nano::Tuple]) -> Vec<Vec<String>> {
    rows.iter().map(|r| r.values.iter().map(s).collect()).collect()
}

/// Rows of `sql`, required equal on both statement families.
fn rows(db: &EmbeddedDatabase, sql: &str) -> Vec<Vec<String>> {
    let (text, text_cols) = db
        .query_with_columns(sql)
        .unwrap_or_else(|e| panic!("text family failed on `{sql}`: {e}"));
    let (params, param_cols) = db
        .query_params_with_columns(sql, &[])
        .unwrap_or_else(|e| panic!("params family failed on `{sql}`: {e}"));
    assert_eq!(text_cols, param_cols, "columns differ between families for `{sql}`");
    assert_eq!(
        render(&text),
        render(&params),
        "rows differ between families for `{sql}`"
    );
    render(&text)
}

fn one(db: &EmbeddedDatabase, sql: &str) -> String {
    let r = rows(db, sql);
    assert_eq!(r.len(), 1, "`{sql}` must return one row, got {r:?}");
    r[0][0].clone()
}

fn column(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    rows(db, sql).into_iter().map(|mut r| r.remove(0)).collect()
}

fn db() -> EmbeddedDatabase {
    EmbeddedDatabase::new_in_memory().expect("in-memory database")
}

fn db_with(setup: &[&str]) -> EmbeddedDatabase {
    let db = db();
    for sql in setup {
        db.execute(sql).unwrap_or_else(|e| panic!("setup `{sql}`: {e}"));
    }
    db
}

fn legacy_schema() -> Schema {
    Schema::new(vec![
        Column::new("id", DataType::Int4),
        Column::new("note", DataType::Text),
    ])
}

/// One way of giving a relation a name. `template` has `{}` where the name
/// goes. The route is first tried with a free name: when that fails the
/// statement form is not supported at all and the case says so and stops.
/// When it works, the same statement with a reserved name must be refused as a
/// reserved name on both statement families.
fn reserved_on_route(setup: &[&str], template: &str, free: &str, reserved: &[&str]) -> bool {
    let probe = db_with(setup);
    let free_sql = template.replace("{}", free);
    if let Err(error) = probe.execute(&free_sql) {
        eprintln!("route not supported, skipped: `{free_sql}`: {error}");
        return false;
    }
    let probe_params = db_with(setup).execute_params(&free_sql, &[]).map(|_| ());
    for name in reserved {
        let sql = template.replace("{}", name);
        let text = db_with(setup).execute(&sql).map(|_| ()).map_err(|e| e.to_string());
        let params = db_with(setup)
            .execute_params(&sql, &[])
            .map(|_| ())
            .map_err(|e| e.to_string());
        for (family, outcome) in [("text", text), ("params", params)] {
            // A form one family cannot parse at all is refused there as a
            // syntax error, with any name.
            if family == "params" && probe_params.is_err() {
                assert!(outcome.is_err(), "`{sql}` was accepted on the params family");
                continue;
            }
            match outcome {
                Ok(()) => panic!("`{sql}` was accepted on the {family} family; a reserved name must be refused"),
                Err(message) => assert!(
                    message.contains(RESERVED),
                    "`{sql}` ({family} family) must be refused as a reserved name, got: {message}"
                ),
            }
        }
    }
    true
}

// ---------------------------------------------------------------------------
// Item 3: the other statements that name a new relation
// ---------------------------------------------------------------------------

#[test]
fn reserved_names_on_the_other_create_routes() {
    let base = ["CREATE TABLE rv_base (id INTEGER PRIMARY KEY, n INTEGER)"];
    let names = ["hdb_rv", "pg_class", "heliosdb_features", "sqlite_master"];
    let mut supported = 0;
    for template in [
        "SELECT id INTO {} FROM rv_base",
        "CREATE TABLE {} (LIKE rv_base)",
        "CREATE TEMPORARY TABLE {} (id INTEGER)",
        "CREATE TEMP TABLE {} AS SELECT id FROM rv_base",
        "CREATE OR REPLACE VIEW {} AS SELECT id FROM rv_base",
        "CREATE TABLE IF NOT EXISTS {} AS SELECT id FROM rv_base",
        "CREATE UNLOGGED TABLE {} (id INTEGER)",
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {} AS SELECT id FROM rv_base",
    ] {
        if reserved_on_route(&base, template, "rv_free", &names) {
            supported += 1;
        }
    }
    assert!(supported >= 4, "most of these statement forms exist: {supported}");

    // Spellings of the name.
    assert!(reserved_on_route(
        &base,
        "CREATE TABLE {} (id INTEGER)",
        "rv_free",
        &[
            "\"hdb_quoted\"",
            "HDB_UPPER",
            "Pg_Class",
            "public.hdb_q",
            "\"public\".\"pg_class\""
        ],
    ));
    // In a user schema.
    assert!(reserved_on_route(
        &["CREATE SCHEMA rv_s"],
        "CREATE TABLE rv_s.{} (id INTEGER)",
        "rv_free",
        &["hdb_rv", "pg_class", "heliosdb_features"],
    ));
    assert!(reserved_on_route(
        &["CREATE SCHEMA rv_s", "CREATE TABLE rv_base (id INTEGER)"],
        "CREATE VIEW rv_s.{} AS SELECT id FROM rv_base",
        "rv_free",
        &["hdb_rv", "pg_class"],
    ));
}

#[test]
fn reserved_names_on_the_other_rename_routes() {
    let base = [
        "CREATE TABLE rv_base (id INTEGER PRIMARY KEY)",
        "CREATE VIEW rv_view AS SELECT id FROM rv_base",
        "CREATE MATERIALIZED VIEW rv_mv AS SELECT id FROM rv_base",
    ];
    let names = ["hdb_rv", "pg_class", "heliosdb_features"];
    for template in [
        "ALTER TABLE rv_base RENAME TO {}",
        "ALTER TABLE IF EXISTS rv_base RENAME TO {}",
        "ALTER VIEW rv_view RENAME TO {}",
        "ALTER TABLE rv_view RENAME TO {}",
        "ALTER MATERIALIZED VIEW rv_mv RENAME TO {}",
        "RENAME TABLE rv_base TO {}",
    ] {
        reserved_on_route(&base, template, "rv_free", &names);
    }
}

/// A partition is a table: its name is checked like any other.
#[test]
fn a_partition_cannot_take_a_reserved_name() {
    reserved_on_route(
        &["CREATE TABLE rv_parent (id INTEGER, v TEXT) PARTITION BY RANGE (id)"],
        "CREATE TABLE {} PARTITION OF rv_parent FOR VALUES FROM (0) TO (100)",
        "rv_free",
        &["hdb_part", "pg_class"],
    );
}

/// `ALTER TABLE … SET SCHEMA` renames the table's storage key. Moving a table
/// called `schemata` into `information_schema` gives it the name of a system
/// view, and a user table of that name wins over the view.
#[test]
fn set_schema_cannot_give_a_table_the_name_of_a_system_view() {
    let db = db_with(&[
        "CREATE TABLE schemata (id INTEGER PRIMARY KEY)",
        "INSERT INTO schemata VALUES (1)",
    ]);
    let before = column(&db, "SELECT schema_name FROM information_schema.schemata ORDER BY 1");
    assert!(before.contains(&"public".to_string()), "{before:?}");

    let outcome = db.execute("ALTER TABLE schemata SET SCHEMA information_schema");
    // Whatever the statement answered, information_schema.schemata is still
    // the system view.
    let after = db
        .query_with_columns("SELECT * FROM information_schema.schemata")
        .map(|(_, columns)| columns);
    match outcome {
        Err(error) => assert!(
            error.to_string().contains(RESERVED),
            "the move must be refused as a reserved name, got: {error}"
        ),
        Ok(_) => panic!(
            "ALTER TABLE schemata SET SCHEMA information_schema was accepted; \
             information_schema.schemata now has the columns {after:?}"
        ),
    }
}

/// `hdb.<x>` is read as `hdb_<x>`. A table moved into a schema called `hdb`
/// must therefore either be refused or stay readable: it cannot be left under
/// a key no statement can name.
#[test]
fn a_table_cannot_be_stranded_in_a_schema_called_hdb() {
    let db = db_with(&[
        "CREATE TABLE rv_moved (id INTEGER PRIMARY KEY)",
        "INSERT INTO rv_moved VALUES (1), (2)",
    ]);
    if let Err(error) = db.execute("CREATE SCHEMA hdb") {
        assert!(error.to_string().contains(RESERVED), "{error}");
    }
    match db.execute("ALTER TABLE rv_moved SET SCHEMA hdb") {
        Err(_) => {
            // Refused: the table is where it was.
            assert_eq!(one(&db, "SELECT count(*) FROM rv_moved"), "2");
        }
        Ok(_) => {
            let read = db.query_with_columns("SELECT count(*) FROM hdb.rv_moved");
            let keys = db.storage.catalog().list_tables().unwrap();
            assert!(
                read.is_ok(),
                "the table was moved to schema hdb and can no longer be read: {:?}; catalog keys: {keys:?}",
                read.err().map(|e| e.to_string())
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Item 3: tables of an earlier release
// ---------------------------------------------------------------------------

/// A table an earlier release stored in a user schema called `hdb` keeps being
/// read after the upgrade.
#[test]
fn a_table_of_an_earlier_release_in_a_schema_called_hdb_is_still_read() {
    let db = db();
    db.storage
        .catalog()
        .create_table("hdb.rv_legacy", legacy_schema())
        .unwrap();
    let inserted = db.execute("INSERT INTO hdb.rv_legacy VALUES (1, 'kept')");
    let read = db.query_with_columns("SELECT note FROM hdb.rv_legacy");
    assert!(
        inserted.is_ok() && read.is_ok(),
        "hdb.rv_legacy exists in the catalog and cannot be used: insert {:?}, select {:?}",
        inserted.err().map(|e| e.to_string()),
        read.err().map(|e| e.to_string())
    );
    assert_eq!(render(&read.unwrap().0), vec![vec!["kept"]]);
}

/// A table of an earlier release whose name starts with `hdb_` is an ordinary
/// table: it reads, writes, alters, and can be renamed away or dropped.
#[test]
fn a_table_of_an_earlier_release_named_hdb_x_is_usable_and_can_leave_the_name() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        db.storage
            .catalog()
            .create_table("hdb_rv_old", legacy_schema())
            .unwrap();
        db.execute("INSERT INTO hdb_rv_old VALUES (1, 'a'), (2, 'b')").unwrap();
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(one(&db, "SELECT count(*) FROM hdb_rv_old"), "2");
    assert_eq!(one(&db, "SELECT note FROM hdb_rv_old WHERE id = 2"), "b");
    db.execute("UPDATE hdb_rv_old SET note = 'c' WHERE id = 1").unwrap();
    db.execute("DELETE FROM hdb_rv_old WHERE id = 2").unwrap();
    db.execute("ALTER TABLE hdb_rv_old ADD COLUMN extra INTEGER").unwrap();
    assert_eq!(
        rows(&db, "SELECT id, note, extra FROM hdb_rv_old"),
        vec![vec!["1", "c", "NULL"]]
    );
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM information_schema.tables WHERE table_name = 'hdb_rv_old'"
        ),
        "1"
    );
    // It can leave the reserved name, and cannot come back.
    db.execute("ALTER TABLE hdb_rv_old RENAME TO rv_old_renamed").unwrap();
    assert_eq!(one(&db, "SELECT note FROM rv_old_renamed"), "c");
    let back = db
        .execute("ALTER TABLE rv_old_renamed RENAME TO hdb_rv_old")
        .expect_err("the name is reserved");
    assert!(back.to_string().contains(RESERVED), "{back}");
    db.execute("DROP TABLE rv_old_renamed").unwrap();
}

/// A table of an earlier release with the name of a system view wins on every
/// statement, not only on SELECT, and can be renamed away.
#[test]
fn a_shadowing_table_is_written_joined_and_renamed_away() {
    let db = db_with(&["CREATE TABLE rv_other (id INTEGER PRIMARY KEY, label TEXT)"]);
    db.execute("INSERT INTO rv_other VALUES (1, 'one'), (2, 'two')")
        .unwrap();
    db.storage
        .catalog()
        .create_table("pg_settings", legacy_schema())
        .unwrap();
    db.execute("INSERT INTO pg_settings VALUES (1, 'x'), (2, 'y'), (3, 'z')")
        .unwrap();
    db.execute("UPDATE pg_settings SET note = 'changed' WHERE id = 2")
        .unwrap();
    db.execute("DELETE FROM pg_settings WHERE id = 3").unwrap();
    assert_eq!(
        rows(&db, "SELECT id, note FROM pg_settings ORDER BY id"),
        vec![vec!["1", "x"], vec!["2", "changed"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT o.label, p.note FROM rv_other o JOIN pg_settings p ON p.id = o.id WHERE p.id > 1"
        ),
        vec![vec!["two", "changed"]]
    );
    assert_eq!(
        render(
            &db.query_params("SELECT note FROM pg_settings WHERE id = $1", &[Value::Int4(1)])
                .unwrap()
        ),
        vec![vec!["x"]]
    );
    assert_eq!(one(&db, "SELECT count(*) FROM pg_catalog.pg_settings"), "2");
    // Renamed away, the name is the system view again.
    db.execute("ALTER TABLE pg_settings RENAME TO rv_settings_mine")
        .unwrap();
    assert_eq!(one(&db, "SELECT count(*) FROM rv_settings_mine"), "2");
    let (_, columns) = db.query_with_columns("SELECT * FROM pg_settings").unwrap();
    assert!(columns.contains(&"setting".to_string()), "{columns:?}");
}

/// The same for a table with the name of an alias.
#[test]
fn a_shadowing_table_with_the_name_of_an_alias_wins() {
    let db = db();
    db.storage
        .catalog()
        .create_table("heliosdb_features", legacy_schema())
        .unwrap();
    db.execute("INSERT INTO heliosdb_features VALUES (9, 'mine')").unwrap();
    assert_eq!(
        rows(&db, "SELECT id, note FROM heliosdb_features"),
        vec![vec!["9", "mine"]]
    );
    // The canonical view is untouched.
    let (_, columns) = db.query_with_columns("SELECT * FROM hdb_features").unwrap();
    assert_eq!(columns, vec!["name", "compiled", "source"]);
    db.execute("DROP TABLE heliosdb_features").unwrap();
    let (_, columns) = db.query_with_columns("SELECT * FROM heliosdb_features").unwrap();
    assert_eq!(columns, vec!["name", "compiled", "source"]);
}

// ---------------------------------------------------------------------------
// Item 4: object identifiers
// ---------------------------------------------------------------------------

fn mixed_catalog() -> EmbeddedDatabase {
    let db = db_with(&["CREATE SCHEMA rv_a", "CREATE SCHEMA rv_b"]);
    for i in 0..30 {
        db.execute(&format!(
            "CREATE TABLE rv_t{i} (id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER DEFAULT {i}, \
             CONSTRAINT rv_t{i}_n_check CHECK (n >= 0))"
        ))
        .unwrap();
        db.execute(&format!("CREATE INDEX rv_t{i}_n ON rv_t{i} (n)")).unwrap();
        db.execute(&format!("CREATE VIEW rv_v{i} AS SELECT id FROM rv_t{i}"))
            .unwrap();
        db.execute(&format!("CREATE SEQUENCE rv_seq{i}")).unwrap();
    }
    db.execute("CREATE TABLE rv_a.same (id INTEGER PRIMARY KEY)").unwrap();
    db.execute("CREATE TABLE rv_b.same (id INTEGER PRIMARY KEY)").unwrap();
    db.execute("CREATE TABLE same (id INTEGER PRIMARY KEY, a_id INTEGER REFERENCES rv_t0(id))")
        .unwrap();
    db.execute("CREATE TABLE rv_serial (id SERIAL PRIMARY KEY, v TEXT)")
        .unwrap();
    db.execute("CREATE MATERIALIZED VIEW rv_mat AS SELECT id, n FROM rv_t1")
        .unwrap();
    db.execute("CREATE FUNCTION rv_fn(x INTEGER) RETURNS INTEGER AS $$ SELECT $1 $$ LANGUAGE sql")
        .unwrap();
    db
}

#[test]
fn identifiers_are_unique_and_clear_of_the_built_in_ranges() {
    let db = mixed_catalog();
    let class: Vec<i64> = column(&db, "SELECT oid FROM pg_class")
        .iter()
        .map(|oid| oid.parse().unwrap())
        .collect();
    assert!(class.len() > 150, "{}", class.len());
    let distinct: HashSet<i64> = class.iter().copied().collect();
    assert_eq!(distinct.len(), class.len(), "pg_class.oid repeats");
    assert!(
        class.iter().all(|oid| *oid >= 16384),
        "an identifier in the built-in range"
    );

    let types: HashSet<i64> = column(&db, "SELECT oid FROM pg_type")
        .iter()
        .map(|oid| oid.parse().unwrap())
        .collect();
    assert!(distinct.is_disjoint(&types), "a relation has the identifier of a type");

    let namespaces: Vec<i64> = column(&db, "SELECT oid FROM pg_namespace")
        .iter()
        .map(|oid| oid.parse().unwrap())
        .collect();
    assert_eq!(
        namespaces.iter().copied().collect::<HashSet<_>>().len(),
        namespaces.len(),
        "pg_namespace.oid repeats"
    );

    let constraints: Vec<i64> = column(&db, "SELECT oid FROM pg_constraint")
        .iter()
        .map(|oid| oid.parse().unwrap())
        .collect();
    assert!(constraints.len() >= 60, "{}", constraints.len());
    assert_eq!(
        constraints.iter().copied().collect::<HashSet<_>>().len(),
        constraints.len(),
        "pg_constraint.oid repeats"
    );
    assert!(constraints.iter().all(|oid| *oid >= 16384));
}

#[test]
fn every_identifier_reference_resolves_in_pg_class() {
    let db = mixed_catalog();
    for (sql, what) in [
        (
            "SELECT count(*) FROM pg_attribute a LEFT JOIN pg_class c ON c.oid = a.attrelid WHERE c.oid IS NULL",
            "pg_attribute.attrelid",
        ),
        (
            "SELECT count(*) FROM pg_index i LEFT JOIN pg_class c ON c.oid = i.indrelid WHERE c.oid IS NULL",
            "pg_index.indrelid",
        ),
        (
            "SELECT count(*) FROM pg_index i LEFT JOIN pg_class c ON c.oid = i.indexrelid WHERE c.oid IS NULL",
            "pg_index.indexrelid",
        ),
        (
            "SELECT count(*) FROM pg_constraint k LEFT JOIN pg_class c ON c.oid = k.conrelid WHERE c.oid IS NULL",
            "pg_constraint.conrelid",
        ),
        (
            "SELECT count(*) FROM pg_attrdef d LEFT JOIN pg_class c ON c.oid = d.adrelid WHERE c.oid IS NULL",
            "pg_attrdef.adrelid",
        ),
        (
            "SELECT count(*) FROM pg_class c LEFT JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.oid IS NULL",
            "pg_class.relnamespace",
        ),
    ] {
        assert_eq!(one(&db, sql), "0", "{what} names an identifier pg_class does not have");
    }
    // The index side of an index row is an index, the table side a table.
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relkind <> 'i'"
        ),
        "0"
    );
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid WHERE c.relkind NOT IN ('r', 'm')"
        ),
        "0"
    );
    // The foreign key points at its target table.
    assert_eq!(
        column(
            &db,
            "SELECT c.relname FROM pg_constraint k JOIN pg_class c ON c.oid = k.confrelid WHERE k.contype = 'f'"
        ),
        vec!["rv_t0"]
    );
    // The three tables called `same` are three relations in three schemas.
    assert_eq!(
        rows(
            &db,
            "SELECT n.nspname, count(DISTINCT c.oid) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relname = 'same' AND c.relkind = 'r' GROUP BY n.nspname ORDER BY 1"
        ),
        vec![vec!["public", "1"], vec!["rv_a", "1"], vec!["rv_b", "1"]]
    );
    assert_eq!(
        one(
            &db,
            "SELECT count(DISTINCT oid) FROM pg_class WHERE relname = 'same' AND relkind = 'r'"
        ),
        "3"
    );
}

/// A materialized view is one row of `pg_class`, with its columns, before and
/// after a refresh.
#[test]
fn a_materialized_view_is_one_relation_with_one_identifier() {
    let db = mixed_catalog();
    let before = rows(&db, "SELECT oid, relkind FROM pg_class WHERE relname = 'rv_mat'");
    assert_eq!(before.len(), 1, "one row for the materialized view: {before:?}");
    assert_eq!(before[0][1], "m");
    assert_eq!(
        column(
            &db,
            "SELECT a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
             WHERE c.relname = 'rv_mat' AND a.attnum > 0 ORDER BY a.attnum"
        ),
        vec!["id", "n"]
    );
    db.execute("INSERT INTO rv_t1 VALUES (1, 'a', 5)").unwrap();
    db.execute("REFRESH MATERIALIZED VIEW rv_mat").unwrap();
    assert_eq!(
        rows(&db, "SELECT oid, relkind FROM pg_class WHERE relname = 'rv_mat'"),
        before
    );
    for sql in [
        "SELECT count(*) FROM information_schema.tables WHERE table_name LIKE '%\\_\\_mv\\_%'",
        "SELECT count(*) FROM pg_tables WHERE tablename LIKE '%\\_\\_mv\\_%'",
        "SELECT count(*) FROM pg_class WHERE relname LIKE '%\\_\\_mv\\_%'",
        "SELECT count(*) FROM sqlite_master WHERE name LIKE '%\\_\\_mv\\_%'",
    ] {
        assert_eq!(one(&db, sql), "0", "{sql}");
    }
}

fn identifier_snapshot(db: &EmbeddedDatabase) -> Vec<Vec<String>> {
    let mut all = rows(
        db,
        "SELECT 'class', c.relname, c.relkind, c.oid FROM pg_class c WHERE c.relname LIKE 'rv\\_%' OR c.relname = 'same'",
    );
    all.extend(rows(
        db,
        "SELECT 'constraint', conname, contype, oid FROM pg_constraint WHERE conname LIKE 'rv\\_%'",
    ));
    all.extend(rows(
        db,
        "SELECT 'namespace', nspname, '', oid FROM pg_namespace WHERE nspname LIKE 'rv\\_%'",
    ));
    all.extend(rows(db, "SELECT 'proc', proname, prokind, oid FROM pg_proc"));
    all.sort();
    all
}

/// Identifiers do not move when unrelated objects of every kind come and go,
/// when a session holds a temporary table, or when the database is reopened.
#[test]
fn identifiers_survive_unrelated_ddl_a_temporary_table_and_a_reopen() {
    let db = mixed_catalog();
    let before = identifier_snapshot(&db);
    assert!(before.len() > 200, "{}", before.len());

    for sql in [
        "CREATE TABLE aaa_rv_first (id INTEGER PRIMARY KEY, u TEXT UNIQUE)",
        "CREATE INDEX aaa_rv_first_u ON aaa_rv_first (u)",
        "CREATE VIEW aaa_rv_view AS SELECT id FROM aaa_rv_first",
        "CREATE SEQUENCE aaa_rv_seq",
        "CREATE SCHEMA aaa_rv_schema",
        "CREATE TABLE aaa_rv_schema.t (id INTEGER PRIMARY KEY)",
        "CREATE MATERIALIZED VIEW aaa_rv_mat AS SELECT id FROM aaa_rv_first",
        "CREATE FUNCTION aaa_rv_fn(x INTEGER) RETURNS INTEGER AS $$ SELECT $1 $$ LANGUAGE sql",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("`{sql}`: {e}"));
    }
    let with_more: Vec<Vec<String>> = identifier_snapshot(&db)
        .into_iter()
        .filter(|row| !row[1].starts_with("aaa_"))
        .collect();
    assert_eq!(
        with_more, before,
        "identifiers moved when unrelated objects were created"
    );

    if db.execute("CREATE TEMPORARY TABLE aaa_rv_temp (id INTEGER)").is_ok() {
        let with_temp: Vec<Vec<String>> = identifier_snapshot(&db)
            .into_iter()
            .filter(|row| !row[1].starts_with("aaa_"))
            .collect();
        assert_eq!(with_temp, before, "identifiers moved while a temporary table exists");
    }

    // On disk, across a reopen.
    let dir = tempfile::tempdir().unwrap();
    let first = {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        db.execute("CREATE TABLE rv_kept (id INTEGER PRIMARY KEY, u TEXT UNIQUE)")
            .unwrap();
        db.execute("CREATE INDEX rv_kept_u ON rv_kept (u)").unwrap();
        identifier_snapshot(&db)
    };
    assert!(first.len() >= 3, "{first:?}");
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(identifier_snapshot(&db), first, "identifiers changed across a reopen");
}

// ---------------------------------------------------------------------------
// Items 1, 6: the routine view and the alias under the parameter family
// ---------------------------------------------------------------------------

#[test]
fn pg_proc_and_the_alias_take_parameters_and_nest() {
    let db = db_with(&[
        "CREATE FUNCTION rv_one(x INTEGER) RETURNS INTEGER AS $$ SELECT $1 $$ LANGUAGE sql",
        "CREATE FUNCTION rv_two(x INTEGER, y TEXT) RETURNS TEXT AS $$ SELECT $2 $$ LANGUAGE sql",
    ]);
    let found = db
        .query_params(
            "SELECT proname, pronargs FROM pg_proc WHERE proname = $1",
            &[Value::String("rv_two".to_string())],
        )
        .unwrap();
    assert_eq!(render(&found), vec![vec!["rv_two", "2"]]);
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM pg_catalog.pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace"
        ),
        "2"
    );
    // A function created inside a transaction that rolls back is not a row.
    db.execute("BEGIN").unwrap();
    db.execute("CREATE FUNCTION rv_gone(x INTEGER) RETURNS INTEGER AS $$ SELECT $1 $$ LANGUAGE sql")
        .unwrap();
    db.execute("ROLLBACK").unwrap();
    let callable = db.query_with_columns("SELECT rv_gone(1)").is_ok();
    let listed = one(&db, "SELECT count(*) FROM pg_proc WHERE proname = 'rv_gone'") == "1";
    assert_eq!(
        listed, callable,
        "pg_proc must list exactly the routines that can be called"
    );

    // The alias: every spelling, nested, with a parameter.
    let canonical = rows(&db, "SELECT name, compiled, source FROM hdb_features ORDER BY name");
    assert!(!canonical.is_empty());
    for sql in [
        "SELECT * FROM heliosdb_features ORDER BY name",
        "SELECT name, compiled, source FROM public.heliosdb_features ORDER BY name",
        "SELECT heliosdb_features.name, heliosdb_features.compiled, heliosdb_features.source \
         FROM heliosdb_features ORDER BY heliosdb_features.name",
        "SELECT f.* FROM heliosdb_features AS f ORDER BY f.name",
        "SELECT * FROM (SELECT * FROM heliosdb_features) AS sub ORDER BY name",
        "WITH w AS (SELECT * FROM heliosdb_features) SELECT * FROM w ORDER BY name",
        "SELECT * FROM hdb.features ORDER BY name",
        "SELECT * FROM \"hdb\".\"features\" ORDER BY name",
    ] {
        assert_eq!(rows(&db, sql), canonical, "{sql}");
    }
    let first = canonical[0][0].clone();
    let by_param = db
        .query_params(
            "SELECT name FROM heliosdb_features WHERE name = $1",
            &[Value::String(first.clone())],
        )
        .unwrap();
    assert_eq!(render(&by_param), vec![vec![first]]);
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM heliosdb_features a WHERE a.name IN (SELECT name FROM hdb_features WHERE compiled)"
        ),
        one(&db, "SELECT count(*) FROM hdb_features WHERE compiled")
    );
}

#[test]
fn hdb_dictionary_is_consistent() {
    let db = db();
    let listed = rows(
        &db,
        "SELECT name, kind, canonical, family, description FROM hdb.dictionary",
    );
    let names: HashSet<&str> = listed.iter().map(|row| row[0].as_str()).collect();
    assert_eq!(names.len(), listed.len(), "a name is listed twice");
    for row in &listed {
        let (name, kind, canonical, family, description) = (&row[0], &row[1], &row[2], &row[3], &row[4]);
        assert!(kind == "view" || kind == "alias", "{row:?}");
        assert_eq!(kind == "alias", canonical != "NULL", "{row:?}");
        if canonical != "NULL" {
            assert!(names.contains(canonical.as_str()), "{name} reads an unlisted view");
        }
        assert!(
            ["hdb", "postgresql", "information_schema", "sqlite", "mysql", "legacy"].contains(&family.as_str()),
            "{row:?}"
        );
        assert_eq!(family == "hdb", name.starts_with("hdb_"), "{row:?}");
        assert_eq!(
            family == "information_schema",
            name.starts_with("information_schema."),
            "{row:?}"
        );
        assert!(!description.trim().is_empty(), "{row:?}");
        // Every listed name is reserved.
        let bare = name.rsplit('.').next().unwrap();
        if !name.contains('.') {
            let error = db
                .execute(&format!("CREATE TABLE \"{bare}\" (id INTEGER)"))
                .expect_err(name);
            assert!(error.to_string().contains(RESERVED), "{name}: {error}");
        }
    }
    assert!(names.contains("hdb_dictionary") && names.contains("hdb_features"));
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM hdb_dictionary WHERE name = $$heliosdb_features$$ AND kind = 'alias'"
        ),
        "1"
    );
}

// ---------------------------------------------------------------------------
// The PostgreSQL wire
// ---------------------------------------------------------------------------

async fn serve(db: Arc<EmbeddedDatabase>) -> tokio_postgres::Client {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(addr), db).expect("server");
    tokio::spawn(async move {
        if let Err(e) = server.serve().await {
            eprintln!("server: {e}");
        }
    });
    let conninfo = format!("host=127.0.0.1 port={} user=postgres dbname=postgres", addr.port());
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok((client, connection)) = tokio_postgres::connect(&conninfo, NoTls).await {
            tokio::spawn(async move {
                let _ = connection.await;
            });
            return client;
        }
    }
    panic!("the server did not accept a connection");
}

async fn simple_rows(client: &tokio_postgres::Client, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let messages = client.simple_query(sql).await.map_err(|e| {
        e.code()
            .map_or_else(|| e.to_string(), |code| format!("{} {e}", code.code()))
    })?;
    Ok(messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).unwrap_or("NULL").to_string())
                    .collect(),
            ),
            _ => None,
        })
        .collect())
}

/// The statement must fail with `state` on the simple and the extended protocol.
async fn wire_refused(client: &tokio_postgres::Client, sql: &str, state: &str) {
    let simple = client.simple_query(sql).await.err();
    let simple_state = simple
        .as_ref()
        .and_then(|e| e.code())
        .map(|code| code.code().to_string());
    assert_eq!(
        simple_state.as_deref(),
        Some(state),
        "simple protocol `{sql}`: {simple:?}"
    );
    let extended = client.execute(sql, &[]).await.err();
    let extended_state = extended
        .as_ref()
        .and_then(|e| e.code())
        .map(|code| code.code().to_string());
    assert_eq!(
        extended_state.as_deref(),
        Some(state),
        "extended protocol `{sql}`: {extended:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_reserved_names_on_the_other_routes_are_42939() {
    let db = Arc::new(db());
    let client = serve(Arc::clone(&db)).await;
    client
        .simple_query("CREATE TABLE rw_base (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();
    for sql in [
        "CREATE TABLE \"hdb_quoted\" (id INTEGER)",
        "CREATE TABLE HDB_UPPER (id INTEGER)",
        "CREATE TABLE IF NOT EXISTS heliosdb_features (id INTEGER)",
        "CREATE TEMPORARY TABLE hdb_temp (id INTEGER)",
        "SELECT id INTO hdb_into FROM rw_base",
        "CREATE OR REPLACE VIEW pg_class AS SELECT id FROM rw_base",
        "CREATE MATERIALIZED VIEW hdb_mat AS SELECT id FROM rw_base",
    ] {
        wire_refused(&client, sql, "42939").await;
    }
    // The connection still works and nothing was created.
    assert_eq!(
        simple_rows(
            &client,
            "SELECT count(*) FROM information_schema.tables WHERE table_name LIKE 'hdb%'"
        )
        .await
        .unwrap(),
        vec![vec!["0"]]
    );
}

/// A table of an earlier release with the name of a system view is read over
/// the wire as it is read by the embedded API.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_a_shadowing_table_wins() {
    let db = Arc::new(db());
    for name in ["pg_settings", "pg_tables", "pg_inherits"] {
        db.storage.catalog().create_table(name, legacy_schema()).unwrap();
        db.execute(&format!("INSERT INTO {name} VALUES (7, 'mine')")).unwrap();
        assert_eq!(
            rows(&db, &format!("SELECT id, note FROM {name}")),
            vec![vec!["7", "mine"]]
        );
    }
    let client = serve(Arc::clone(&db)).await;
    let mut wrong = Vec::new();
    for name in ["pg_settings", "pg_tables", "pg_inherits"] {
        let sql = format!("SELECT id, note FROM {name}");
        let simple = simple_rows(&client, &sql).await;
        if simple != Ok(vec![vec!["7".to_string(), "mine".to_string()]]) {
            wrong.push(format!("simple protocol `{sql}` answered {simple:?}"));
        }
        let extended = client.query(&sql, &[]).await.map(|found| {
            found
                .iter()
                .map(|row| (row.get::<_, i32>(0), row.get::<_, String>(1)))
                .collect::<Vec<_>>()
        });
        match extended {
            Ok(found) if found == vec![(7, "mine".to_string())] => {}
            other => wrong.push(format!("extended protocol `{sql}` answered {other:?}")),
        }
    }
    assert!(
        wrong.is_empty(),
        "the embedded API reads the user's table; the wire does not:\n{}",
        wrong.join("\n")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_prepared_statements_over_the_dictionary() {
    let db = Arc::new(db_with(&[
        "CREATE TABLE rw_keyed (id INTEGER PRIMARY KEY)",
        "CREATE FUNCTION rw_fn(x INTEGER) RETURNS INTEGER AS $$ SELECT $1 $$ LANGUAGE sql",
    ]));
    let client = serve(Arc::clone(&db)).await;

    // pg_tables: eight columns from Describe, with a parameter.
    let statement = client
        .prepare("SELECT * FROM pg_tables WHERE tablename = $1")
        .await
        .unwrap();
    let described: Vec<&str> = statement.columns().iter().map(|c| c.name()).collect();
    assert_eq!(
        described,
        [
            "schemaname",
            "tablename",
            "tableowner",
            "tablespace",
            "hasindexes",
            "hasrules",
            "hastriggers",
            "rowsecurity"
        ]
    );
    let found = client.query(&statement, &[&"rw_keyed"]).await.unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].get::<_, String>(0), "public");
    assert_eq!(found[0].get::<_, String>(1), "rw_keyed");
    assert!(found[0].get::<_, bool>(4));

    // pg_proc and the alias, with a parameter.
    let found = client
        .query("SELECT proname, prokind FROM pg_proc WHERE proname = $1", &[&"rw_fn"])
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].get::<_, String>(1), "f");
    let features = client
        .query("SELECT name FROM heliosdb_features ORDER BY name", &[])
        .await
        .unwrap();
    let first: String = features[0].get(0);
    let found = client
        .query(
            "SELECT name, compiled FROM heliosdb_features WHERE name = $1",
            &[&first],
        )
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    let found = client
        .query(
            "SELECT kind FROM hdb.dictionary WHERE name = $1",
            &[&"heliosdb_features"],
        )
        .await
        .unwrap();
    assert_eq!(found[0].get::<_, String>(0), "alias");

    // The identifier psql would look up joins on the wire as well.
    let joined = simple_rows(
        &client,
        "SELECT count(*) FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid \
         JOIN pg_index i ON i.indrelid = c.oid WHERE c.relname = 'rw_keyed' AND a.attname = 'id'",
    )
    .await
    .unwrap();
    assert_eq!(joined, vec![vec!["1"]]);
}

/// A derived table's alias qualifies the tested expression of `IN (SELECT ..)`.
#[test]
fn a_derived_table_alias_qualifies_an_in_subquery_operand() {
    let db = db_with(&[
        "CREATE TABLE rv_t (name TEXT, ok BOOLEAN)",
        "INSERT INTO rv_t VALUES ('a', true), ('b', false)",
    ]);
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM (SELECT name FROM rv_t) a WHERE a.name IN (SELECT name FROM rv_t WHERE ok)"
        ),
        "1"
    );
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM (SELECT name AS n FROM rv_t) a WHERE a.n NOT IN (SELECT name FROM rv_t WHERE ok)"
        ),
        "1"
    );
}

// ---------------------------------------------------------------------------
// Second review
// ---------------------------------------------------------------------------

/// A test directory under Cargo's target scratch area, mode 0700, removed on drop.
fn scratch_dir() -> tempfile::TempDir {
    tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap()
}

/// `pg_proc` reads routines persisted by an earlier open, follows
/// `CREATE OR REPLACE` and `DROP`, and keeps a routine's identifier across a
/// reopen.
#[test]
fn review2_pg_proc_survives_a_reopen_and_follows_replace_and_drop() {
    let dir = scratch_dir();
    let listing = "SELECT proname, prokind, pronargs, prolang, oid FROM pg_proc ORDER BY proname";
    let first = {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        for sql in [
            "CREATE TABLE rv2_audit (id INTEGER)",
            "CREATE FUNCTION rv2_sql(a INTEGER, b TEXT) RETURNS TEXT AS $$ SELECT $2 $$ LANGUAGE sql",
            "CREATE FUNCTION rv2_pl(x INTEGER) RETURNS INTEGER AS $$ BEGIN RETURN $1; END $$ LANGUAGE plpgsql",
            "CREATE PROCEDURE rv2_proc(p INTEGER) LANGUAGE sql AS $$INSERT INTO rv2_audit VALUES ($p)$$",
        ] {
            db.execute(sql).unwrap_or_else(|e| panic!("`{sql}`: {e}"));
        }
        let listed = rows(&db, listing);
        assert_eq!(
            listed.iter().map(|r| r[..4].to_vec()).collect::<Vec<_>>(),
            vec![
                vec!["rv2_pl", "f", "1", "13577"],
                vec!["rv2_proc", "p", "1", "14"],
                vec!["rv2_sql", "f", "2", "14"],
            ],
            "{listed:?}"
        );
        listed
    };
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(
        rows(&db, listing),
        first,
        "pg_proc after a reopen must list the persisted routines with the same identifiers"
    );

    db.execute(
        "CREATE OR REPLACE FUNCTION rv2_sql(a INTEGER, b TEXT) RETURNS TEXT AS $$ SELECT 'replaced' $$ LANGUAGE sql",
    )
    .unwrap();
    assert_eq!(
        column(&db, "SELECT prosrc FROM pg_proc WHERE proname = 'rv2_sql'").len(),
        1,
        "a replaced routine is one row"
    );
    assert!(one(&db, "SELECT prosrc FROM pg_proc WHERE proname = 'rv2_sql'").contains("replaced"));

    db.execute("DROP PROCEDURE rv2_proc").unwrap();
    assert_eq!(
        column(&db, "SELECT proname FROM pg_proc ORDER BY proname"),
        vec!["rv2_pl", "rv2_sql"]
    );
}

/// An alias reads its canonical dictionary view. A table an earlier release
/// created under the canonical view's name hides that view (the user table
/// wins), but it must not take over the alias, which is a different name that
/// has no table of its own: `heliosdb_features` must keep listing the
/// compiled features, not the user's rows.
#[test]
fn review2_an_alias_is_not_redirected_to_a_user_table_named_like_its_canonical_view() {
    let db = db();
    let features = column(&db, "SELECT name FROM heliosdb_features ORDER BY name");
    assert!(!features.is_empty());
    db.storage
        .catalog()
        .create_table(
            "hdb_features",
            Schema::new(vec![
                Column::new("name", DataType::Text),
                Column::new("compiled", DataType::Boolean),
                Column::new("source", DataType::Text),
            ]),
        )
        .unwrap();
    db.execute("INSERT INTO hdb_features VALUES ('rv2_not_a_feature', true, 'mine')")
        .unwrap();
    // The user's table wins under its own name.
    assert_eq!(column(&db, "SELECT name FROM hdb_features"), vec!["rv2_not_a_feature"]);
    // The alias still answers from the dictionary.
    assert_eq!(
        column(&db, "SELECT name FROM heliosdb_features ORDER BY name"),
        features,
        "heliosdb_features was redirected to the user table hdb_features"
    );
}

/// `CREATE TABLE IF NOT EXISTS` of a table an earlier release made under a
/// name that is now reserved is a no-op, as for any existing table: an
/// application that runs its schema script at every start keeps starting
/// after the upgrade. A name that does not exist yet is still refused.
#[test]
fn review2_create_if_not_exists_of_an_existing_legacy_table_is_a_no_op() {
    for family in ["text", "params"] {
        let db = db();
        db.storage
            .catalog()
            .create_table("hdb_rv2_sessions", legacy_schema())
            .unwrap();
        db.execute("INSERT INTO hdb_rv2_sessions VALUES (1, 'kept')").unwrap();
        let sql = "CREATE TABLE IF NOT EXISTS hdb_rv2_sessions (id INTEGER, note TEXT)";
        let outcome = match family {
            "text" => db.execute(sql).map(|_| ()),
            _ => db.execute_params(sql, &[]).map(|_| ()),
        };
        assert!(
            outcome.is_ok(),
            "{family} family: `{sql}` on an existing table must be a no-op, got {:?}",
            outcome.err().map(|e| e.to_string())
        );
        assert_eq!(one(&db, "SELECT note FROM hdb_rv2_sessions"), "kept");
        let fresh = db
            .execute("CREATE TABLE IF NOT EXISTS hdb_rv2_fresh (id INTEGER)")
            .expect_err("a new reserved name is refused");
        assert!(fresh.to_string().contains(RESERVED), "{fresh}");
    }
}

/// `hdb.<x>` names only dictionary views: an unknown one is an error, not an
/// empty answer; the spelling is case-insensitive when unquoted.
#[test]
fn review2_hdb_schema_spelling() {
    let db = db();
    assert_eq!(
        rows(&db, "SELECT name FROM HDB.DICTIONARY WHERE name = 'hdb_features'"),
        vec![vec!["hdb_features"]]
    );
    for sql in [
        "SELECT * FROM hdb.rv2_no_such_view",
        "SELECT * FROM hdb_rv2_no_such_view",
    ] {
        assert!(db.query_with_columns(sql).is_err(), "`{sql}` must be an error");
        assert!(
            db.query_params_with_columns(sql, &[]).is_err(),
            "`{sql}` must be an error"
        );
    }
}

/// Two tables whose names differ only in case are two relations, each with
/// its own columns in `pg_attribute`.
#[test]
fn review2_identifiers_of_tables_that_differ_only_in_case() {
    let db = db_with(&[
        "CREATE TABLE \"RvCase\" (upper_col INTEGER)",
        "CREATE TABLE rvcase (lower_col INTEGER)",
    ]);
    let got = rows(
        &db,
        "SELECT c.relname, a.attname FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid \
         WHERE lower(c.relname) = 'rvcase' AND a.attnum > 0 ORDER BY c.relname, a.attname",
    );
    assert_eq!(
        got,
        vec![vec!["RvCase", "upper_col"], vec!["rvcase", "lower_col"]],
        "{got:?}"
    );
}

/// An aggregate over an alias counts the canonical view's rows: the scan the
/// alias expands to has no physical table, so no storage fast path may answer
/// for it (an unknown table counts 0 rows there).
#[test]
fn review3_count_over_an_alias_counts_the_view() {
    let db = db();
    let canonical = one(&db, "SELECT count(*) FROM hdb_features");
    assert_ne!(canonical, "0", "hdb_features lists the build's features");
    assert_eq!(one(&db, "SELECT count(*) FROM heliosdb_features"), canonical);
    assert_eq!(one(&db, "SELECT count(name) FROM heliosdb_features"), canonical);
    assert_eq!(one(&db, "SELECT count(*) FROM hdb.features"), canonical);
}
