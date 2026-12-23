//! Table-level `ALTER TABLE` forms nothing here implements (`CLUSTER ON`,
//! `SET WITHOUT CLUSTER`, `SET ( … )`, `REPLICA IDENTITY`, `SET LOGGED`, …).
//!
//! Before: the SQL parser could not read them and the statement answered
//! SQLSTATE 42601 ("Expected: ADD, RENAME, … found: CLUSTER"), although
//! `pg_dump` and migration tools emit them. Now each answers 0A000 and names the
//! form; a statement that holds one changes nothing.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

mod ddl_forms_support;
use ddl_forms_support::*;

const SUPPORTED_PG_FORMS: &[&str] = &[
    "ALTER TABLE u CLUSTER ON u_v_idx",
    "ALTER TABLE u SET WITHOUT CLUSTER",
    "alter table u set without oids",
    "ALTER TABLE u SET (fillfactor = 70)",
    "ALTER TABLE u RESET (fillfactor)",
    "ALTER TABLE u REPLICA IDENTITY FULL",
    "ALTER TABLE u SET LOGGED",
    "ALTER TABLE IF EXISTS ONLY u SET UNLOGGED;",
    "ALTER TABLE u INHERIT parent",
    "ALTER TABLE u ADD COLUMN extra INT, SET LOGGED",
];

const UNSUPPORTED_FORMS: &[(&str, &str)] = &[
    ("ALTER TABLE u SET TABLESPACE fast", "SET TABLESPACE"),
    ("ALTER TABLE u SET ACCESS METHOD heap", "SET ACCESS METHOD"),
    ("ALTER TABLE u OF my_type", "OF"),
    ("ALTER TABLE u NOT OF", "NOT OF"),
    (
        "ALTER TABLE u ADD COLUMN nope INT, SET TABLESPACE fast",
        "SET TABLESPACE",
    ),
];

const SETUP: &[&str] = &[
    "CREATE TABLE parent (id INT PRIMARY KEY)",
    "CREATE TABLE u (id INT PRIMARY KEY, v TEXT)",
    "CREATE INDEX u_v_idx ON u (v)",
    "INSERT INTO u VALUES (1, 'a')",
];

#[test]
fn pg_table_forms_persist_and_unmodeled_forms_refuse_cleanly() {
    for family in FAMILIES {
        let db = setup(SETUP);
        for statement in SUPPORTED_PG_FORMS {
            ok(&db, family, statement);
        }
        // Check metadata persisted on catalog.
        let opts = db.storage.catalog().get_table_options("u").unwrap();
        assert_eq!(opts.replica_identity, 'f');
        assert_eq!(opts.persistence, 'p'); // SET LOGGED in last statement

        // Refused unmodeled forms must not partially apply earlier clauses.
        for (statement, form) in UNSUPPORTED_FORMS {
            let message = refused(&db, family, statement);
            assert!(message.contains(form), "{statement}: {message}");
            assert!(message.contains("not supported"), "{statement}: {message}");
            assert!(!message.contains("Expected"), "{statement}: {message}");
            assert!(!message.contains('{'), "{statement}: {message}");
        }
        assert_eq!(
            text_rows(
                &db,
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'u' ORDER BY 1"
            ),
            vec![vec!["extra"], vec!["id"], vec!["v"]]
        );
        ok(&db, family, "ALTER TABLE u ADD COLUMN extra2 INT");
        ok(&db, family, "ALTER TABLE u RENAME TO u2");
    }
}

#[test]
fn a_form_inside_a_string_is_not_a_form() {
    for family in FAMILIES {
        let db = setup(SETUP);
        ok(&db, family, "ALTER TABLE u ADD COLUMN note TEXT DEFAULT 'SET LOGGED'");
    }
}
