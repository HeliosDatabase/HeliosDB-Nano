//! Statement-level snapshot visibility (`StatementView`) tests for DML, self-referencing
//! subqueries, indexed key updates, and row triggers.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Value};

#[test]
fn update_indexed_column_increment_sees_one_state_text_and_prepared() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, k INT)").unwrap();
    db.execute("CREATE INDEX idx_items_k ON items (k)").unwrap();
    for i in 1..=5 {
        db.execute(&format!("INSERT INTO items VALUES ({i}, {i})")).unwrap();
    }

    // Autocommit text
    let affected = db.execute("UPDATE items SET k = k + 1 WHERE k >= 1").unwrap();
    assert_eq!(affected, 5);
    let rows = db.query("SELECT k FROM items ORDER BY id", &[]).unwrap();
    let ks: Vec<i32> = rows
        .iter()
        .map(|r| match r.values[0] {
            Value::Int4(v) => v,
            ref other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(ks, vec![2, 3, 4, 5, 6]);

    // Inside explicit transaction, parameterized
    let s = db.create_session("u", IsolationLevel::Serializable).unwrap();
    db.begin_transaction_for_session(s).unwrap();
    db.execute_params_for_session(
        s,
        "UPDATE items SET k = k + $1 WHERE k >= $2",
        &[Value::Int4(1), Value::Int4(2)],
    )
    .unwrap();
    db.commit_transaction_for_session(s).unwrap();
    db.destroy_session(s).unwrap();

    let rows = db.query("SELECT k FROM items ORDER BY id", &[]).unwrap();
    let ks: Vec<i32> = rows
        .iter()
        .map(|r| match r.values[0] {
            Value::Int4(v) => v,
            ref other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(ks, vec![3, 4, 5, 6, 7]);
}

#[test]
fn insert_into_select_from_same_table_does_not_observe_own_rows() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO t VALUES (1, 10), (2, 20)").unwrap();

    // Autocommit
    let n = db.execute("INSERT INTO t SELECT id + 10, v * 2 FROM t").unwrap();
    assert_eq!(n, 2);

    // Explicit transaction with an earlier staged insert: the source SELECT must see
    // the earlier statement's staged row (id=3) and none of its own newly inserted rows.
    let s = db.create_session("u", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(s).unwrap();
    db.execute_for_session(s, "INSERT INTO t VALUES (3, 30)").unwrap();
    let n2 = db
        .execute_for_session(s, "INSERT INTO t SELECT id + 100, v FROM t")
        .unwrap();
    assert_eq!(n2, 5);
    db.commit_transaction_for_session(s).unwrap();
    db.destroy_session(s).unwrap();

    let rows = db.query("SELECT COUNT(*) FROM t", &[]).unwrap();
    assert_eq!(rows[0].values[0], Value::Int8(10));
}

#[test]
fn update_set_subquery_sees_earlier_statement_writes_not_own_partial_writes() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE acct (id INT PRIMARY KEY, bal INT)").unwrap();
    db.execute("INSERT INTO acct VALUES (1, 10), (2, 20)").unwrap();

    let s = db.create_session("u", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(s).unwrap();
    // Earlier statement stages row 3 (total sum = 60).
    db.execute_for_session(s, "INSERT INTO acct VALUES (3, 30)").unwrap();
    // Every row updated in this single statement must observe SUM(bal) = 60,
    // even as earlier rows in the loop change bal to 60.
    db.execute_for_session(s, "UPDATE acct SET bal = (SELECT SUM(bal) FROM acct)")
        .unwrap();
    db.commit_transaction_for_session(s).unwrap();
    db.destroy_session(s).unwrap();

    let rows = db.query("SELECT bal FROM acct ORDER BY id", &[]).unwrap();
    let bals: Vec<i32> = rows
        .iter()
        .map(|r| match r.values[0] {
            Value::Int4(v) => v,
            ref other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(bals, vec![60, 60, 60]);
}

#[test]
fn delete_with_self_referencing_subquery_sees_statement_start_state() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE scores (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("CREATE INDEX idx_scores_v ON scores (v)").unwrap();
    db.execute("INSERT INTO scores VALUES (1, 10), (2, 20), (3, 30)")
        .unwrap();

    let s = db.create_session("u", IsolationLevel::RepeatableRead).unwrap();
    db.begin_transaction_for_session(s).unwrap();
    db.execute_for_session(s, "INSERT INTO scores VALUES (4, 60)").unwrap();
    // Statement-start values are 10, 20, 30, 60 (avg = 30): rows 1 and 2 (< 30) are deleted.
    let deleted = db
        .execute_for_session(s, "DELETE FROM scores WHERE v < (SELECT AVG(v) FROM scores)")
        .unwrap();
    assert_eq!(deleted, 2);
    db.commit_transaction_for_session(s).unwrap();
    db.destroy_session(s).unwrap();

    let rows = db.query("SELECT id FROM scores ORDER BY id", &[]).unwrap();
    let ids: Vec<i32> = rows
        .iter()
        .map(|r| match r.values[0] {
            Value::Int4(v) => v,
            ref other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(ids, vec![3, 4]);
}

#[test]
fn before_row_trigger_mutation_does_not_leak_into_statement_query_subquery() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("CREATE TABLE log_tbl (id INT PRIMARY KEY, note INT)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)").unwrap();
    db.execute("INSERT INTO log_tbl VALUES (1, 10)").unwrap();

    db.execute(
        "CREATE FUNCTION bump_log_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO log_tbl VALUES (NEW.id + 100, 10);
             RETURN NEW;
         END;
         $$",
    )
    .unwrap();
    db.execute(
        "CREATE TRIGGER trg_bump BEFORE UPDATE ON t
         FOR EACH ROW EXECUTE FUNCTION bump_log_fn()",
    )
    .unwrap();

    let s = db.create_session("u", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(s).unwrap();
    // Without StatementView, row 1's BEFORE UPDATE trigger inserts into log_tbl,
    // causing row 2 and row 3's SET subquery `(SELECT COUNT(*) FROM log_tbl)` to see 2 and 3!
    // With StatementView, the query part of UPDATE sees COUNT(*) = 1 for all three rows,
    // while all 3 trigger inserts still commit into log_tbl.
    db.execute_for_session(s, "UPDATE t SET v = (SELECT COUNT(*) FROM log_tbl)")
        .unwrap();
    db.commit_transaction_for_session(s).unwrap();
    db.destroy_session(s).unwrap();

    let t_rows = db.query("SELECT v FROM t ORDER BY id", &[]).unwrap();
    for r in &t_rows {
        assert_eq!(r.values[0], Value::Int4(1));
    }
    let log_count = db.query("SELECT COUNT(*) FROM log_tbl", &[]).unwrap();
    assert_eq!(log_count[0].values[0], Value::Int8(4));
}
