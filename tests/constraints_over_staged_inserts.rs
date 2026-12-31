//! `ALTER TABLE … ADD CONSTRAINT … UNIQUE / CHECK / FOREIGN KEY` over rows the
//! same transaction inserted (a migration that seeds a table and then constrains
//! it), and `ADD … FOREIGN KEY` over the rows a table already holds.
//!
//! Before: refused ("… after writing it in the same transaction is not
//! supported", 0A000), because the constraint was validated and indexed over the
//! committed rows alone; and a foreign key was added without looking at any row.
//! Now the inserted rows are validated and indexed with the committed ones. A
//! staged UPDATE or DELETE, a savepoint, and the PRIMARY KEY / `ADD COLUMN …
//! UNIQUE` forms are refused as before.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

mod ddl_forms_support;
use ddl_forms_support::*;
use heliosdb_nano::EmbeddedDatabase;

const STAGED_ROWS_REFUSAL: &str = "after writing it in the same transaction is not supported";

fn seeded() -> EmbeddedDatabase {
    setup(&[
        "CREATE TABLE par (id INT PRIMARY KEY)",
        "CREATE TABLE s (id INT, v INT)",
        "INSERT INTO s VALUES (1, 1)",
    ])
}

fn is_duplicate(message: &str) -> bool {
    let lower = message.to_lowercase();
    lower.contains("duplicate") || lower.contains("unique")
}

#[test]
fn a_unique_constraint_over_inserted_rows_is_validated_and_indexed() {
    for family in FAMILIES {
        let db = seeded();
        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO s VALUES (2, 2), (3, 3)");
        ok(&db, family, "ALTER TABLE s ADD CONSTRAINT s_v_key UNIQUE (v)");
        // Enforced at once, over the inserted rows too.
        let message = refused(&db, family, "INSERT INTO s VALUES (4, 3)");
        assert!(is_duplicate(&message), "{family:?}: {message}");
        ok(&db, family, "ROLLBACK");

        // A fresh run that commits.
        let db = seeded();
        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO s VALUES (2, 2), (3, 3)");
        ok(&db, family, "ALTER TABLE s ADD CONSTRAINT s_v_key UNIQUE (v)");
        ok(&db, family, "INSERT INTO s VALUES (4, 4)");
        ok(&db, family, "COMMIT");
        for v in 1..=4 {
            assert_eq!(
                text_rows(&db, &format!("SELECT id FROM s WHERE v = {v}")),
                vec![vec![v.to_string()]],
                "{family:?}: a lookup by the key finds row {v}"
            );
        }
        for v in 1..=4 {
            let message = refused(&db, family, &format!("INSERT INTO s VALUES (9, {v})"));
            assert!(is_duplicate(&message), "{family:?}: {message}");
        }
        ok(&db, family, "INSERT INTO s VALUES (5, 5)");
    }
}

#[test]
fn a_duplicate_among_the_inserted_rows_or_against_a_committed_row_is_23505_and_nothing_is_written() {
    for family in FAMILIES {
        for staged in ["INSERT INTO s VALUES (2, 2), (3, 2)", "INSERT INTO s VALUES (2, 1)"] {
            let db = seeded();
            ok(&db, family, "BEGIN");
            ok(&db, family, staged);
            let message = refused(&db, family, "ALTER TABLE s ADD CONSTRAINT s_v_key UNIQUE (v)");
            assert!(is_duplicate(&message), "{family:?} {staged}: {message}");
            assert!(!message.contains(STAGED_ROWS_REFUSAL), "{family:?} {staged}: {message}");
            let _ = run(&db, family, "ROLLBACK");
            // No constraint was left behind: a duplicate is still accepted.
            ok(&db, family, "INSERT INTO s VALUES (7, 1)");
            assert_eq!(text_rows(&db, "SELECT count(*) FROM s WHERE v = 1"), vec![vec!["2"]]);
        }
    }
}

#[test]
fn after_a_rollback_the_constraint_holds_over_the_committed_rows() {
    for family in FAMILIES {
        let db = seeded();
        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO s VALUES (2, 2), (3, 3)");
        ok(&db, family, "ALTER TABLE s ADD CONSTRAINT s_v_key UNIQUE (v)");
        ok(&db, family, "ROLLBACK");
        // Transactional DDL: ROLLBACK removes the UNIQUE constraint as well as the rows.
        assert_eq!(text_rows(&db, "SELECT id, v FROM s ORDER BY id"), vec![vec!["1", "1"]]);
        ok(&db, family, "INSERT INTO s VALUES (2, 2)");
        ok(&db, family, "INSERT INTO s VALUES (3, 3)");
        ok(&db, family, "INSERT INTO s VALUES (4, 1)");
        assert_eq!(text_rows(&db, "SELECT count(*) FROM s WHERE v = 1"), vec![vec!["2"]]);
        // Re-adding UNIQUE after committed duplicates fails; non-overlapping table accepts it.
        ok(&db, family, "DELETE FROM s WHERE id = 4");
        ok(&db, family, "ALTER TABLE s ADD CONSTRAINT s_v_key UNIQUE (v)");
        let message = refused(&db, family, "INSERT INTO s VALUES (5, 2)");
        assert!(is_duplicate(&message), "{family:?}: {message}");
        assert_eq!(text_rows(&db, "SELECT id FROM s WHERE v = 2"), vec![vec!["2"]]);
    }
}

#[test]
fn a_check_constraint_over_inserted_rows_is_validated() {
    for family in FAMILIES {
        let db = seeded();
        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO s VALUES (2, 2)");
        ok(&db, family, "ALTER TABLE s ADD CONSTRAINT s_v_check CHECK (v > 0)");
        let message = refused(&db, family, "INSERT INTO s VALUES (3, -1)");
        assert!(message.to_lowercase().contains("check"), "{family:?}: {message}");
        let _ = run(&db, family, "ROLLBACK");

        // An inserted row that violates it: the constraint's own error, nothing kept.
        let db = seeded();
        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO s VALUES (2, -5)");
        let message = refused(&db, family, "ALTER TABLE s ADD CONSTRAINT s_v_check CHECK (v > 0)");
        assert!(message.contains("s_v_check"), "{family:?}: {message}");
        assert!(!message.contains(STAGED_ROWS_REFUSAL), "{family:?}: {message}");
        let _ = run(&db, family, "ROLLBACK");
        ok(&db, family, "INSERT INTO s VALUES (3, -1)");

        // And one that commits.
        let db = seeded();
        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO s VALUES (2, 2)");
        ok(
            &db,
            family,
            "ALTER TABLE s ADD CONSTRAINT s_v_check CHECK (v > 0), ADD CONSTRAINT s_v_key UNIQUE (v)",
        );
        ok(&db, family, "COMMIT");
        let message = refused(&db, family, "INSERT INTO s VALUES (3, 0)");
        assert!(message.to_lowercase().contains("check"), "{family:?}: {message}");
        let message = refused(&db, family, "INSERT INTO s VALUES (3, 2)");
        assert!(is_duplicate(&message), "{family:?}: {message}");
    }
}

#[test]
fn what_is_still_refused() {
    for family in FAMILIES {
        // A staged UPDATE or DELETE of the table.
        for staged in ["UPDATE s SET v = 5 WHERE id = 1", "DELETE FROM s WHERE id = 1"] {
            for statement in [
                "ALTER TABLE s ADD CONSTRAINT s_v_key UNIQUE (v)",
                "ALTER TABLE s ADD CONSTRAINT s_v_check CHECK (v > 0)",
            ] {
                let db = seeded();
                ok(&db, family, "BEGIN");
                ok(&db, family, staged);
                let message = refused(&db, family, statement);
                assert!(
                    message.contains(STAGED_ROWS_REFUSAL),
                    "{family:?} {staged}; {statement}: {message}"
                );
                let _ = run(&db, family, "ROLLBACK");
            }
        }
        // ADD CONSTRAINT PRIMARY KEY now succeeds over inserted rows (and enforces PK).
        {
            let db = seeded();
            ok(&db, family, "BEGIN");
            ok(&db, family, "INSERT INTO s VALUES (2, 2)");
            ok(&db, family, "ALTER TABLE s ADD CONSTRAINT s_pk PRIMARY KEY (id)");
            let dup = refused(&db, family, "INSERT INTO s VALUES (2, 9)");
            assert!(is_duplicate(&dup), "{family:?}: {dup}");
            let _ = run(&db, family, "ROLLBACK");
        }
        // The other constraint forms, over inserted rows.
        for statement in [
            "ALTER TABLE s ADD COLUMN u INT UNIQUE DEFAULT 5",
            "ALTER TABLE s ADD COLUMN c INT DEFAULT -1 CHECK (c > 0)",
        ] {
            let db = seeded();
            ok(&db, family, "BEGIN");
            ok(&db, family, "INSERT INTO s VALUES (2, 2)");
            let message = refused(&db, family, statement);
            assert!(
                message.contains(STAGED_ROWS_REFUSAL),
                "{family:?} {statement}: {message}"
            );
            let _ = run(&db, family, "ROLLBACK");
        }
        // Transactional DDL under a savepoint: ADD CONSTRAINT UNIQUE succeeds and rolls back
        // with the savepoint (leaving only the committed row after ROLLBACK).
        let db = seeded();
        ok(&db, family, "BEGIN");
        ok(&db, family, "SAVEPOINT before_rows");
        ok(&db, family, "INSERT INTO s VALUES (2, 2)");
        ok(&db, family, "ALTER TABLE s ADD CONSTRAINT s_v_key UNIQUE (v)");
        let dup = refused(&db, family, "INSERT INTO s VALUES (3, 2)");
        assert!(is_duplicate(&dup), "{family:?}: {dup}");
        ok(&db, family, "ROLLBACK TO SAVEPOINT before_rows");
        ok(&db, family, "ROLLBACK");
        assert_eq!(text_rows(&db, "SELECT id, v FROM s ORDER BY id"), vec![vec!["1", "1"]]);
    }
}

const ADD_FK: &str = "ALTER TABLE s ADD CONSTRAINT s_v_fkey FOREIGN KEY (v) REFERENCES par(id)";

fn is_foreign_key(message: &str) -> bool {
    message.to_lowercase().contains("foreign key constraint") && message.contains("s_v_fkey")
}

#[test]
fn a_foreign_key_is_validated_against_the_rows_the_table_holds() {
    for family in FAMILIES {
        // No transaction: a row whose key no referenced row has refuses the
        // statement, and no constraint is left behind.
        let db = seeded();
        let message = refused(&db, family, ADD_FK);
        assert!(is_foreign_key(&message), "{family:?}: {message}");
        ok(&db, family, "INSERT INTO s VALUES (5, 77)");

        // NULL in the referencing column is exempt; a satisfied row passes.
        let db = seeded();
        ok(&db, family, "INSERT INTO par VALUES (1)");
        ok(&db, family, "INSERT INTO s VALUES (2, NULL)");
        ok(&db, family, ADD_FK);
        let message = refused(&db, family, "INSERT INTO s VALUES (3, 9)");
        assert!(message.to_lowercase().contains("foreign key"), "{family:?}: {message}");
        ok(&db, family, "INSERT INTO s VALUES (3, 1)");

        // A referencing column of a wider integer type than the key it names.
        let db = setup(&[
            "CREATE TABLE par (id INT PRIMARY KEY)",
            "CREATE TABLE s (id INT, v BIGINT)",
            "INSERT INTO par VALUES (1)",
            "INSERT INTO s VALUES (1, 1)",
        ]);
        ok(&db, family, ADD_FK);

        // A two-column key.
        let db = setup(&[
            "CREATE TABLE par2 (a INT, b INT, PRIMARY KEY (a, b))",
            "CREATE TABLE c2 (id INT, a INT, b INT)",
            "INSERT INTO par2 VALUES (1, 1), (1, 2)",
            "INSERT INTO c2 VALUES (1, 1, 2), (2, 1, NULL)",
        ]);
        ok(
            &db,
            family,
            "ALTER TABLE c2 ADD CONSTRAINT c2_fk FOREIGN KEY (a, b) REFERENCES par2(a, b)",
        );
        ok(&db, family, "ALTER TABLE c2 DROP CONSTRAINT c2_fk");
        ok(&db, family, "INSERT INTO c2 VALUES (3, 2, 1)");
        let message = refused(
            &db,
            family,
            "ALTER TABLE c2 ADD CONSTRAINT c2_fk FOREIGN KEY (a, b) REFERENCES par2(a, b)",
        );
        assert!(message.contains("c2_fk"), "{family:?}: {message}");
    }
}

#[test]
fn a_foreign_key_of_a_table_to_itself_is_validated() {
    for family in FAMILIES {
        let db = setup(&[
            "CREATE TABLE node (id INT PRIMARY KEY, up INT)",
            "INSERT INTO node VALUES (1, NULL), (2, 1), (3, 7)",
        ]);
        let add = "ALTER TABLE node ADD CONSTRAINT node_up FOREIGN KEY (up) REFERENCES node(id)";
        let message = refused(&db, family, add);
        assert!(message.contains("node_up"), "{family:?}: {message}");
        ok(&db, family, "DELETE FROM node WHERE id = 3");
        ok(&db, family, add);
        let message = refused(&db, family, "INSERT INTO node VALUES (4, 9)");
        assert!(message.to_lowercase().contains("foreign key"), "{family:?}: {message}");
        ok(&db, family, "INSERT INTO node VALUES (4, 2)");
    }
}

#[test]
fn a_foreign_key_over_inserted_rows_is_validated() {
    for family in FAMILIES {
        // The inserted row is satisfied by a referenced row the transaction
        // inserted; the committed row by a committed one.
        let db = seeded();
        ok(&db, family, "INSERT INTO par VALUES (1)");
        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO par VALUES (2)");
        ok(&db, family, "INSERT INTO s VALUES (2, 2)");
        ok(&db, family, ADD_FK);
        let message = refused(&db, family, "INSERT INTO s VALUES (3, 9)");
        assert!(message.to_lowercase().contains("foreign key"), "{family:?}: {message}");
        let _ = run(&db, family, "ROLLBACK");

        let db = seeded();
        ok(&db, family, "INSERT INTO par VALUES (1)");
        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO par VALUES (2)");
        ok(&db, family, "INSERT INTO s VALUES (2, 2)");
        ok(&db, family, ADD_FK);
        ok(&db, family, "COMMIT");
        assert_eq!(
            text_rows(&db, "SELECT id, v FROM s ORDER BY id"),
            vec![vec!["1", "1"], vec!["2", "2"]]
        );
        let message = refused(&db, family, "INSERT INTO s VALUES (3, 9)");
        assert!(message.to_lowercase().contains("foreign key"), "{family:?}: {message}");
        let message = refused(&db, family, "DELETE FROM par WHERE id = 2");
        assert!(message.to_lowercase().contains("foreign key"), "{family:?}: {message}");

        // An inserted row no referenced row satisfies: 23503's message, nothing kept.
        let db = seeded();
        ok(&db, family, "INSERT INTO par VALUES (1)");
        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO s VALUES (2, 5)");
        let message = refused(&db, family, ADD_FK);
        assert!(is_foreign_key(&message), "{family:?}: {message}");
        assert!(!message.contains(STAGED_ROWS_REFUSAL), "{family:?}: {message}");
        let _ = run(&db, family, "ROLLBACK");
        ok(&db, family, "INSERT INTO s VALUES (3, 9)");
    }
}

/// The constraint stays when the transaction rolls back, so a committed row needs
/// a referenced row that is there whichever way the transaction ends.
#[test]
fn a_committed_row_needs_a_committed_referenced_row() {
    for family in FAMILIES {
        // The referenced row exists only in the transaction.
        let db = seeded();
        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO par VALUES (1)");
        let message = refused(&db, family, ADD_FK);
        assert!(is_foreign_key(&message), "{family:?}: {message}");
        let _ = run(&db, family, "ROLLBACK");
        // No constraint: a row with no referenced row is still accepted.
        ok(&db, family, "INSERT INTO s VALUES (3, 9)");

        // The same, with a row of the table inserted too.
        let db = seeded();
        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO par VALUES (1), (2)");
        ok(&db, family, "INSERT INTO s VALUES (2, 2)");
        let message = refused(&db, family, ADD_FK);
        assert!(is_foreign_key(&message), "{family:?}: {message}");
        let _ = run(&db, family, "ROLLBACK");

        // The transaction removed the committed referenced row.
        let db = seeded();
        ok(&db, family, "INSERT INTO par VALUES (1)");
        ok(&db, family, "BEGIN");
        ok(&db, family, "DELETE FROM par WHERE id = 1");
        let message = refused(&db, family, ADD_FK);
        assert!(is_foreign_key(&message), "{family:?}: {message}");
        let _ = run(&db, family, "ROLLBACK");
        assert_eq!(text_rows(&db, "SELECT id FROM par"), vec![vec!["1"]]);
    }
}

#[tokio::test]
async fn a_foreign_key_over_rows_that_break_it_is_23503_over_the_wire() {
    let server = serve(seeded()).await;
    let (client, task) = connect(&server).await;
    let (code, message) = wire_refused(&client, ADD_FK).await;
    assert_eq!(code, "23503", "{message}");
    wire_ok(&client, "INSERT INTO par VALUES (1)").await;
    wire_ok(&client, "BEGIN").await;
    wire_ok(&client, "INSERT INTO par VALUES (2)").await;
    wire_ok(&client, "INSERT INTO s VALUES (2, 2)").await;
    wire_ok(&client, ADD_FK).await;
    wire_ok(&client, "COMMIT").await;
    let (code, message) = wire_refused(&client, "INSERT INTO s VALUES (9, 9)").await;
    assert_eq!(code, "23503", "{message}");
    wire_ok(&client, "CREATE TABLE m2 (id INT, par_id INT)").await;
    wire_ok(&client, "BEGIN").await;
    wire_ok(&client, "INSERT INTO m2 VALUES (1, 404)").await;
    let (code, message) = wire_refused(
        &client,
        "ALTER TABLE m2 ADD CONSTRAINT m2_par FOREIGN KEY (par_id) REFERENCES par(id)",
    )
    .await;
    assert_eq!(code, "23503", "{message}");
    wire_ok(&client, "ROLLBACK").await;
    task.abort();
}

#[tokio::test]
async fn a_seed_then_constrain_migration_over_the_wire() {
    let server = serve(seeded()).await;
    let (client, task) = connect(&server).await;
    wire_ok(&client, "BEGIN").await;
    wire_ok(&client, "INSERT INTO s VALUES (2, 2), (3, 3)").await;
    wire_ok(&client, "ALTER TABLE s ADD CONSTRAINT s_v_key UNIQUE (v)").await;
    wire_ok(&client, "ALTER TABLE s ADD CONSTRAINT s_v_check CHECK (v > 0)").await;
    wire_ok(&client, "COMMIT").await;
    assert_eq!(
        wire_rows(&client, "SELECT id FROM s WHERE v = 3").await,
        vec![vec!["3"]]
    );
    let (code, message) = wire_refused(&client, "INSERT INTO s VALUES (9, 3)").await;
    assert_eq!(code, "23505", "{message}");
    let (code, message) = wire_refused(&client, "INSERT INTO s VALUES (9, -3)").await;
    assert_eq!(code, "23514", "{message}");

    // A migration whose rows break the constraint: the constraint's own code.
    wire_ok(&client, "CREATE TABLE m (id INT, code TEXT)").await;
    wire_ok(&client, "BEGIN").await;
    wire_ok(&client, "INSERT INTO m VALUES (1, 'a'), (2, 'a')").await;
    let (code, message) = wire_refused(&client, "ALTER TABLE m ADD CONSTRAINT m_code_key UNIQUE (code)").await;
    assert_eq!(code, "23505", "{message}");
    wire_ok(&client, "ROLLBACK").await;
    task.abort();
}
