//! Review cases for partial, composite and expression indexes: the routes and
//! inputs the package's own suites do not take. Each test compares what a read
//! through an index answers with what the rows themselves answer, or checks
//! that a UNIQUE rule holds on a write route other than plain INSERT/UPDATE.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

mod index_forms_common;

use std::sync::Arc;

use heliosdb_nano::EmbeddedDatabase;
use index_forms_common::*;

fn is_duplicate(err: &heliosdb_nano::Error) -> bool {
    let text = err.to_string().to_lowercase();
    text.contains("unique") || text.contains("duplicate")
}

/// A key part that is an expression and fails for one row (division by zero).
/// PostgreSQL refuses that row's INSERT. If the row is accepted here, a query
/// that does not evaluate the expression must still return it.
/// (Review finding B1: the row used to be stored without an index entry and a
/// read through the index on the leading column left it out; it is now refused.)
#[test]
fn a_row_whose_index_expression_fails_is_never_dropped_from_an_answer() {
    for params in FAMILIES {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        // Mixed key: a column, then an expression.
        must(&db, "CREATE TABLE t (id INT PRIMARY KEY, a INT, c INT)", params);
        must(&db, "CREATE INDEX t_mixed ON t (a, (10 / c))", params);
        must(&db, "INSERT INTO t VALUES (2, 1, 5)", params);
        let accepted = run(&db, "INSERT INTO t VALUES (1, 1, 0)", params).is_ok();
        if accepted {
            let via_index = id_set(&db, "SELECT id FROM t WHERE a = 1", params);
            let via_rows = id_set(&db, "SELECT id FROM t WHERE a + 0 = 1", params);
            assert_eq!(via_rows, vec![1, 2], "params={params}");
            assert_eq!(
                via_index,
                via_rows,
                "params={params}; plan: {}",
                plan(&db, "SELECT id FROM t WHERE a = 1", params)
            );
        }
    }
}

/// The same with a partial index whose key is an expression: a query that
/// implies the predicate is read through the whole index. (Review finding B1.)
#[test]
fn a_row_whose_partial_index_expression_fails_is_never_dropped_from_an_answer() {
    for params in FAMILIES {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        must(&db, "CREATE TABLE p (id INT PRIMARY KEY, b INT, c INT)", params);
        must(&db, "CREATE INDEX p_part ON p ((10 / c)) WHERE b > 0", params);
        must(&db, "INSERT INTO p VALUES (2, 6, 5)", params);
        let accepted = run(&db, "INSERT INTO p VALUES (1, 6, 0)", params).is_ok();
        if accepted {
            let via_index = id_set(&db, "SELECT id FROM p WHERE b > 5", params);
            let via_rows = id_set(&db, "SELECT id FROM p WHERE b + 0 > 5", params);
            assert_eq!(via_rows, vec![1, 2], "params={params}");
            assert_eq!(
                via_index,
                via_rows,
                "params={params}; plan: {}",
                plan(&db, "SELECT id FROM p WHERE b > 5", params)
            );
        }
    }
}

/// `INSERT … ON CONFLICT (id) DO UPDATE` that moves a row onto a key another
/// row holds in a partial or expression UNIQUE index is refused, as an UPDATE is.
#[test]
fn on_conflict_do_update_keeps_partial_and_expression_uniqueness() {
    for params in FAMILIES {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        must(&db, "CREATE TABLE acct (id INT PRIMARY KEY, email TEXT)", params);
        must(&db, "CREATE UNIQUE INDEX acct_ci ON acct (lower(email))", params);
        must(&db, "INSERT INTO acct VALUES (1, 'zed@x.io'), (2, 'amy@x.io')", params);
        let r = run(
            &db,
            "INSERT INTO acct VALUES (2, 'q') ON CONFLICT (id) DO UPDATE SET email = 'ZED@x.io'",
            params,
        );
        match r {
            Err(e) => assert!(is_duplicate(&e), "params={params}: {e}"),
            Ok(_) => panic!("params={params}: DO UPDATE moved a row onto a taken expression key"),
        }
        assert_eq!(
            id_set(&db, "SELECT id FROM acct WHERE lower(email) || '' = 'zed@x.io'", params),
            vec![1]
        );

        must(
            &db,
            "CREATE TABLE users (id INT PRIMARY KEY, email TEXT, deleted_at TEXT)",
            params,
        );
        must(
            &db,
            "CREATE UNIQUE INDEX users_live ON users (email) WHERE deleted_at IS NULL",
            params,
        );
        must(
            &db,
            "INSERT INTO users VALUES (1, 'a@x.io', NULL), (2, 'a@x.io', 'gone')",
            params,
        );
        let r = run(
            &db,
            "INSERT INTO users VALUES (2, 'q', NULL) ON CONFLICT (id) DO UPDATE SET deleted_at = NULL",
            params,
        );
        match r {
            Err(e) => assert!(is_duplicate(&e), "params={params}: {e}"),
            Ok(_) => panic!("params={params}: DO UPDATE revived a row onto a live key"),
        }
        assert_eq!(
            id_set(
                &db,
                "SELECT id FROM users WHERE email = 'a@x.io' AND coalesce(deleted_at, 'live') = 'live'",
                params
            ),
            vec![1]
        );
    }
}

/// A foreign key's `ON UPDATE CASCADE` rewrites child rows: an expression
/// index on the child follows, and an expression UNIQUE index on the child
/// refuses a cascade that makes two child rows share a key.
#[test]
fn a_cascaded_update_keeps_expression_indexes() {
    for params in FAMILIES {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        must(&db, "CREATE TABLE par (code TEXT PRIMARY KEY)", params);
        must(
            &db,
            "CREATE TABLE ch (id INT PRIMARY KEY, code TEXT REFERENCES par(code) ON UPDATE CASCADE)",
            params,
        );
        must(&db, "CREATE INDEX ch_lc ON ch (lower(code))", params);
        must(&db, "INSERT INTO par VALUES ('A'), ('C')", params);
        must(&db, "INSERT INTO ch VALUES (1, 'A'), (2, 'C')", params);
        must(&db, "UPDATE par SET code = 'B' WHERE code = 'A'", params);
        assert_eq!(
            id_set(&db, "SELECT id FROM ch WHERE lower(code) = 'b'", params),
            vec![1],
            "params={params}; plan: {}",
            plan(&db, "SELECT id FROM ch WHERE lower(code) = 'b'", params)
        );
        assert_eq!(
            id_set(&db, "SELECT id FROM ch WHERE lower(code) = 'a'", params),
            Vec::<i64>::new()
        );

        must(&db, "CREATE TABLE par2 (code TEXT PRIMARY KEY)", params);
        must(
            &db,
            "CREATE TABLE ch2 (id INT PRIMARY KEY, code TEXT REFERENCES par2(code) ON UPDATE CASCADE)",
            params,
        );
        must(&db, "CREATE UNIQUE INDEX ch2_lc ON ch2 (lower(code))", params);
        must(&db, "INSERT INTO par2 VALUES ('A'), ('b')", params);
        must(&db, "INSERT INTO ch2 VALUES (1, 'A'), (2, 'b')", params);
        let r = run(&db, "UPDATE par2 SET code = 'B' WHERE code = 'A'", params);
        match r {
            Err(e) => assert!(is_duplicate(&e), "params={params}: {e}"),
            Ok(_) => {
                let keys = id_set(&db, "SELECT id FROM ch2 WHERE lower(code) || '' = 'b'", params);
                panic!("params={params}: the cascade made two child rows share lower(code) = 'b': {keys:?}");
            }
        }
    }
}

/// On a branch a partial / expression UNIQUE index is judged at MERGE (the
/// documented limit). The merge must then refuse a duplicate, and the rows it
/// does move must be in the index.
#[test]
fn a_branch_merge_keeps_partial_and_expression_uniqueness() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE users (id INT PRIMARY KEY, email TEXT, deleted_at TEXT)")
        .unwrap();
    db.execute("CREATE UNIQUE INDEX users_live ON users (email) WHERE deleted_at IS NULL")
        .unwrap();
    db.execute("CREATE TABLE acct (id INT PRIMARY KEY, email TEXT)")
        .unwrap();
    db.execute("CREATE UNIQUE INDEX acct_ci ON acct (lower(email))")
        .unwrap();
    db.execute("INSERT INTO users VALUES (1, 'a@x.io', NULL)").unwrap();
    db.execute("INSERT INTO acct VALUES (1, 'zed@x.io')").unwrap();

    db.execute("CREATE BRANCH dev AS OF NOW").unwrap();
    db.execute("USE BRANCH dev").unwrap();
    // A row that breaks nothing, and rows that would duplicate a main key.
    db.execute("INSERT INTO users VALUES (5, 'ok@x.io', NULL)").unwrap();
    let dup_user = db.execute("INSERT INTO users VALUES (2, 'a@x.io', NULL)").is_ok();
    let dup_acct = db.execute("INSERT INTO acct VALUES (2, 'ZED@x.io')").is_ok();
    db.execute("USE BRANCH main").unwrap();
    let merged = db.execute("MERGE BRANCH dev INTO main");

    let live_a = id_set(
        &db,
        "SELECT id FROM users WHERE email = 'a@x.io' AND coalesce(deleted_at, 'live') = 'live'",
        false,
    );
    let zed = id_set(&db, "SELECT id FROM acct WHERE lower(email) || '' = 'zed@x.io'", false);
    assert!(
        live_a.len() <= 1,
        "merge {:?} (branch accepted dup: {dup_user}) left two live rows with one key of users_live: {live_a:?}",
        merged.as_ref().map_err(ToString::to_string)
    );
    assert!(
        zed.len() <= 1,
        "merge {:?} (branch accepted dup: {dup_acct}) left two rows with one key of acct_ci: {zed:?}",
        merged.as_ref().map_err(ToString::to_string)
    );
    // What the index reads equals what the rows say.
    let via_index = id_set(&db, "SELECT id FROM users WHERE deleted_at IS NULL", false);
    let via_rows = id_set(
        &db,
        "SELECT id FROM users WHERE coalesce(deleted_at, 'live') = 'live'",
        false,
    );
    assert_eq!(
        via_index,
        via_rows,
        "merge {:?}",
        merged.as_ref().map_err(ToString::to_string)
    );
}

/// Rows committed while a multi-column or partial `CREATE INDEX` runs are in
/// the index when it is revealed: a read through it answers what the rows say.
#[test]
fn create_index_under_concurrent_inserts_misses_no_row() {
    for round in 0..6 {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT NOT NULL, b INT NOT NULL, live BOOLEAN)")
            .unwrap();
        for id in 0..2000 {
            db.execute(&format!("INSERT INTO t VALUES ({id}, {}, {id}, true)", id % 7))
                .unwrap();
        }
        let writer = {
            let db = Arc::clone(&db);
            std::thread::spawn(move || {
                for id in 2000..2600 {
                    db.execute(&format!("INSERT INTO t VALUES ({id}, {}, {id}, true)", id % 7))
                        .unwrap();
                }
            })
        };
        let (index, partial) = if round % 2 == 0 {
            ("ix_ab", "CREATE INDEX ix_ab ON t (a, b)")
        } else {
            ("ix_live", "CREATE INDEX ix_live ON t (a, b) WHERE live")
        };
        db.execute(partial).unwrap();
        writer.join().unwrap();
        for a in 0..7 {
            let q = if round % 2 == 0 {
                format!("SELECT id FROM t WHERE a = {a} AND b >= 0")
            } else {
                format!("SELECT id FROM t WHERE live AND a = {a} AND b >= 0")
            };
            let via_index = id_set(&db, &q, false);
            let via_rows = id_set(
                &db,
                &format!("SELECT id FROM t WHERE a + 0 = {a} AND b + 0 >= 0"),
                false,
            );
            assert_eq!(
                via_index.len(),
                via_rows.len(),
                "round {round} ({index}), a = {a}; plan: {}",
                plan(&db, &q, false)
            );
        }
    }
}

/// A range on the middle column of a three-column key, text and integers,
/// with values that are prefixes of each other and negative numbers.
#[test]
fn a_range_on_a_middle_key_part_returns_every_row() {
    for params in FAMILIES {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        must(
            &db,
            "CREATE TABLE m (id INT PRIMARY KEY, a INT, b TEXT, c INT, n INT)",
            params,
        );
        must(&db, "CREATE INDEX m_abc ON m (a, b, c)", params);
        must(&db, "CREATE INDEX m_anc ON m (a, n, c)", params);
        must(
            &db,
            "INSERT INTO m VALUES (1, 1, 'm', 9, -5), (2, 1, 'ma', 1, -1), (3, 1, 'l', 5, 0), \
             (4, 1, '', 2, 5), (5, 1, NULL, 3, NULL), (6, 2, 'm', 1, -5), (7, 1, 'mz', -3, 6), \
             (8, 1, 'm', -2147483648, -2147483648), (9, 1, 'm', 2147483647, 2147483647)",
            params,
        );
        for tail in [
            "a = 1 AND b <= 'm'",
            "a = 1 AND b < 'm'",
            "a = 1 AND b >= 'm'",
            "a = 1 AND b > 'm'",
            "a = 1 AND b BETWEEN 'l' AND 'ma'",
            "a = 1 AND b = 'm' AND c <= 9",
            "a = 1 AND b = 'm' AND c > -2147483648",
            "a = 1 AND n <= -1",
            "a = 1 AND n >= -5 AND n < 6",
            "a = 1 AND n > -2147483648",
            "a = 1 AND n = 2147483647",
        ] {
            let via_index = id_set(&db, &format!("SELECT id FROM m WHERE {tail}"), params);
            let rows_tail = tail
                .replace("b ", "b || '' ")
                .replace("c ", "c + 0 ")
                .replace("n ", "n + 0 ")
                .replace("a = 1", "a + 0 = 1");
            let via_rows = id_set(&db, &format!("SELECT id FROM m WHERE {rows_tail}"), params);
            assert_eq!(
                via_index,
                via_rows,
                "params={params}: {tail}; plan: {}",
                plan(&db, &format!("SELECT id FROM m WHERE {tail}"), params)
            );
        }
        // ORDER BY the trailing column after equality on the leading ones.
        let ordered = ids(
            &db,
            "SELECT id FROM m WHERE a = 1 AND b = 'm' ORDER BY c LIMIT 2",
            params,
        );
        assert_eq!(ordered, vec![8, 1], "params={params}");
    }
}
