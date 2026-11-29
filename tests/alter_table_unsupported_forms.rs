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

const FORMS: &[(&str, &str)] = &[
    ("ALTER TABLE u CLUSTER ON u_v_idx", "CLUSTER ON"),
    ("ALTER TABLE u SET WITHOUT CLUSTER", "SET WITHOUT CLUSTER"),
    ("alter table u set without oids", "SET WITHOUT OIDS"),
    ("ALTER TABLE u SET (fillfactor = 70)", "SET ( … )"),
    ("ALTER TABLE u RESET (fillfactor)", "RESET ( … )"),
    ("ALTER TABLE u REPLICA IDENTITY FULL", "REPLICA IDENTITY"),
    ("ALTER TABLE u SET LOGGED", "SET LOGGED"),
    ("ALTER TABLE IF EXISTS ONLY u SET UNLOGGED;", "SET UNLOGGED"),
    ("ALTER TABLE u SET TABLESPACE fast", "SET TABLESPACE"),
    ("ALTER TABLE u INHERIT parent", "INHERIT"),
    ("ALTER TABLE u ADD COLUMN extra INT, SET LOGGED", "SET LOGGED"),
];

const SETUP: &[&str] = &[
    "CREATE TABLE u (id INT PRIMARY KEY, v TEXT)",
    "CREATE INDEX u_v_idx ON u (v)",
    "INSERT INTO u VALUES (1, 'a')",
];

#[test]
fn unsupported_table_forms_are_refused_by_name_and_change_nothing() {
    for family in FAMILIES {
        let db = setup(SETUP);
        for (statement, form) in FORMS {
            let message = refused(&db, family, statement);
            assert!(message.contains(form), "{statement}: {message}");
            assert!(message.contains("not supported"), "{statement}: {message}");
            assert!(!message.contains("Expected"), "{statement}: {message}");
            assert!(!message.contains('{'), "{statement}: {message}");
        }
        // The clause list that held a refused form was not applied in part.
        assert_eq!(
            text_rows(
                &db,
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'u' ORDER BY 1"
            ),
            vec![vec!["id"], vec!["v"]]
        );
        // Forms that work are unaffected.
        ok(&db, family, "ALTER TABLE u ADD COLUMN extra INT");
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
