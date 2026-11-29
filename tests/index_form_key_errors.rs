//! A row a partial or expression index cannot key (its key expression or its
//! predicate raises, as `10 / c` does for `c = 0`) is refused by the write, as
//! PostgreSQL refuses it, on every INSERT and UPDATE route; nothing of the
//! statement is kept and the index keeps answering for every row. An index that
//! was still left without a row's entry (a row that reached the table another
//! way) is no longer read, so no answer leaves the row out.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

mod index_forms_common;

use std::collections::HashMap;
use std::sync::Arc;

use heliosdb_nano::{EmbeddedDatabase, Value};
use index_forms_common::*;

fn is_division_by_zero(err: &heliosdb_nano::Error) -> bool {
    err.to_string().to_lowercase().contains("division by zero")
}

/// `sql` is refused with the expression's own error.
fn refused(db: &EmbeddedDatabase, sql: &str, params: bool) {
    match run(db, sql, params) {
        Ok(n) => panic!("`{sql}` was accepted ({n} rows, params={params}); division by zero expected"),
        Err(e) => assert!(is_division_by_zero(&e), "`{sql}` (params={params}): {e}"),
    }
}

/// A table with a mixed key `(a, 10 / c)` and two good rows.
fn mixed(params: bool) -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    must(&db, "CREATE TABLE t (id INT PRIMARY KEY, a INT, c INT)", params);
    must(&db, "CREATE INDEX t_mixed ON t (a, (10 / c))", params);
    must(&db, "INSERT INTO t VALUES (2, 1, 5)", params);
    must(&db, "INSERT INTO t VALUES (3, 2, 2)", params);
    db
}

/// The rows of `t` with `a = 1`, read through the index, equal the rows
/// themselves, and the read is the index's.
fn index_answers(db: &EmbeddedDatabase, params: bool, expected: &[i64]) {
    let p = plan(db, "SELECT id FROM t WHERE a = 1", params);
    assert!(p.contains("Index Scan using t_mixed on t"), "params={params}: {p}");
    assert_eq!(
        id_set(db, "SELECT id FROM t WHERE a = 1", params),
        expected,
        "params={params}"
    );
    assert_eq!(
        id_set(db, "SELECT id FROM t WHERE a + 0 = 1", params),
        expected,
        "params={params}"
    );
}

#[test]
fn an_insert_whose_key_expression_raises_is_refused() {
    for params in FAMILIES {
        let db = mixed(params);
        refused(&db, "INSERT INTO t VALUES (1, 1, 0)", params);
        // A multi-row INSERT is refused whole.
        refused(&db, "INSERT INTO t VALUES (4, 1, 1), (5, 1, 0)", params);
        // Inside a transaction.
        must(&db, "BEGIN", params);
        must(&db, "INSERT INTO t VALUES (6, 1, 2)", params);
        refused(&db, "INSERT INTO t VALUES (7, 1, 0)", params);
        must(&db, "ROLLBACK", params);
        // INSERT … SELECT.
        refused(&db, "INSERT INTO t SELECT id + 100, a, 0 FROM t WHERE id = 2", params);
        assert_eq!(id_set(&db, "SELECT id FROM t", params), vec![2, 3], "params={params}");
        index_answers(&db, params, &[2]);
    }
}

#[test]
fn an_insert_whose_partial_index_expression_raises_is_refused() {
    for params in FAMILIES {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        must(&db, "CREATE TABLE p (id INT PRIMARY KEY, b INT, c INT)", params);
        must(&db, "CREATE INDEX p_part ON p ((10 / c)) WHERE b > 0", params);
        must(&db, "INSERT INTO p VALUES (2, 6, 5)", params);
        refused(&db, "INSERT INTO p VALUES (1, 6, 0)", params);
        // The key is computed only for a row the predicate admits, as in
        // PostgreSQL: this row has no entry and is stored.
        must(&db, "INSERT INTO p VALUES (3, -1, 0)", params);
        let p = plan(&db, "SELECT id FROM p WHERE b > 5", params);
        assert!(p.contains("Index Scan using p_part on p"), "params={params}: {p}");
        assert_eq!(id_set(&db, "SELECT id FROM p WHERE b > 5", params), vec![2]);
        assert_eq!(id_set(&db, "SELECT id FROM p", params), vec![2, 3]);
    }
}

#[test]
fn an_insert_whose_index_predicate_raises_is_refused() {
    for params in FAMILIES {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        must(&db, "CREATE TABLE q (id INT PRIMARY KEY, a INT, c INT)", params);
        must(&db, "CREATE INDEX q_pred ON q (a) WHERE 10 / c > 1", params);
        must(&db, "INSERT INTO q VALUES (2, 1, 5)", params);
        refused(&db, "INSERT INTO q VALUES (1, 1, 0)", params);
        assert_eq!(id_set(&db, "SELECT id FROM q", params), vec![2], "params={params}");
    }
}

#[test]
fn an_update_whose_new_key_raises_is_refused() {
    for params in FAMILIES {
        let db = mixed(params);
        refused(&db, "UPDATE t SET c = 0 WHERE id = 2", params);
        // An UPDATE of several rows is refused whole.
        refused(&db, "UPDATE t SET c = c - 2", params);
        // ON CONFLICT DO UPDATE.
        refused(
            &db,
            "INSERT INTO t VALUES (2, 1, 9) ON CONFLICT (id) DO UPDATE SET c = 0",
            params,
        );
        assert_eq!(
            rows(&db, "SELECT id, c FROM t ORDER BY id", params)
                .iter()
                .map(|r| (as_i64(&r[0]), as_i64(&r[1])))
                .collect::<Vec<_>>(),
            vec![(2, 5), (3, 2)],
            "params={params}"
        );
        index_answers(&db, params, &[2]);
    }
}

#[test]
fn a_unique_expression_index_refuses_a_row_it_cannot_key() {
    for params in FAMILIES {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        must(&db, "CREATE TABLE u (id INT PRIMARY KEY, c INT)", params);
        must(&db, "CREATE UNIQUE INDEX u_inv ON u ((10 / c))", params);
        must(&db, "INSERT INTO u VALUES (1, 5)", params);
        refused(&db, "INSERT INTO u VALUES (2, 0)", params);
        refused(&db, "INSERT INTO u VALUES (3, 0), (4, 0)", params);
        refused(&db, "UPDATE u SET c = 0 WHERE id = 1", params);
        assert_eq!(id_set(&db, "SELECT id FROM u", params), vec![1], "params={params}");
    }
}

/// An index that has to leave a row out (a maintenance path could not compute
/// its key) is taken out of reads: queries scan, and no answer loses a row.
#[test]
fn an_index_that_missed_a_row_is_not_read() {
    for params in FAMILIES {
        let db = mixed(params);
        index_answers(&db, params, &[2]);
        let art = db.storage.art_indexes();
        let form = art.index_form("t_mixed").expect("t_mixed is a form index");
        assert!(!form.is_incomplete());
        // The maintenance of a row whose key raises.
        let row: HashMap<String, Value> = [
            ("id".to_string(), Value::Int4(9)),
            ("a".to_string(), Value::Int4(1)),
            ("c".to_string(), Value::Int4(0)),
        ]
        .into_iter()
        .collect();
        art.on_insert("t", 9, &row).unwrap();
        assert!(form.is_incomplete());
        let p = plan(&db, "SELECT id FROM t WHERE a = 1", params);
        assert!(!p.contains("Index Scan using t_mixed"), "params={params}: {p}");
        assert_eq!(id_set(&db, "SELECT id FROM t WHERE a = 1", params), vec![2]);
        assert_eq!(
            ids(&db, "SELECT id FROM t ORDER BY a, id LIMIT 2", params),
            vec![2, 3],
            "params={params}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn over_the_postgresql_wire() {
    let db = Arc::new(mixed(false));
    let (conn, server) = serve(Arc::clone(&db)).await;
    let client = connect(&conn).await;
    for sql in ["INSERT INTO t VALUES (1, 1, 0)", "UPDATE t SET c = 0 WHERE id = 2"] {
        match client.simple_query(sql).await {
            Ok(_) => panic!("`{sql}` was accepted over the wire"),
            Err(e) => {
                let text = e.as_db_error().map(|d| d.message().to_lowercase()).unwrap_or_default();
                assert!(text.contains("division by zero"), "`{sql}`: {e:?}");
            }
        }
    }
    let got: Vec<String> = wire_rows(&client, "SELECT id FROM t WHERE a = 1")
        .await
        .into_iter()
        .map(|r| r[0].clone())
        .collect();
    assert_eq!(got, vec!["2".to_string()]);
    let p: Vec<String> = wire_rows(&client, "EXPLAIN SELECT id FROM t WHERE a = 1")
        .await
        .into_iter()
        .map(|r| r[0].clone())
        .collect();
    assert!(p.join("\n").contains("Index Scan using t_mixed on t"), "{p:?}");
    server.abort();
}
