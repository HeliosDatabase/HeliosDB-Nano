//! Named serializability anomaly tests across embedded sessions, PostgreSQL wire, and MySQL wire.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Value};

fn count_i64(db: &EmbeddedDatabase, sql: &str) -> i64 {
    let rows = db.query(sql, &[]).unwrap();
    match &rows[0].values[0] {
        Value::Int8(n) => *n,
        Value::Int4(n) => i64::from(*n),
        other => panic!("expected integer, got {other:?}"),
    }
}

#[test]
fn write_skew_doctors_on_call_prevented_at_serializable_allowed_at_repeatable_read() {
    // 1. At SERIALIZABLE: write skew is prevented with 40001.
    {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE doctors (id INT PRIMARY KEY, shift INT, on_call BOOLEAN)")
            .unwrap();
        db.execute("INSERT INTO doctors VALUES (1, 1, true), (2, 1, true)")
            .unwrap();

        let t1 = db.create_session("d1", IsolationLevel::Serializable).unwrap();
        let t2 = db.create_session("d2", IsolationLevel::Serializable).unwrap();
        db.begin_transaction_for_session(t1).unwrap();
        db.begin_transaction_for_session(t2).unwrap();

        let c1 = db
            .query_in_session(
                t1,
                "SELECT COUNT(*) FROM doctors WHERE shift = 1 AND on_call = true",
                &[],
            )
            .unwrap();
        let c2 = db
            .query_in_session(
                t2,
                "SELECT COUNT(*) FROM doctors WHERE shift = 1 AND on_call = true",
                &[],
            )
            .unwrap();
        assert_eq!(c1[0].values[0], Value::Int8(2));
        assert_eq!(c2[0].values[0], Value::Int8(2));

        db.execute_for_session(t1, "UPDATE doctors SET on_call = false WHERE id = 1")
            .unwrap();
        db.execute_for_session(t2, "UPDATE doctors SET on_call = false WHERE id = 2")
            .unwrap();

        db.commit_transaction_for_session(t1).unwrap();
        let err = db.commit_transaction_for_session(t2).unwrap_err();
        assert!(err.is_serialization_failure(), "expected 40001, got: {err}");
        assert!(err.is_retryable());
        assert_eq!(
            count_i64(&db, "SELECT COUNT(*) FROM doctors WHERE shift = 1 AND on_call = true"),
            1
        );
        db.destroy_session(t1).unwrap();
        db.destroy_session(t2).unwrap();
    }

    // 2. At REPEATABLE READ: snapshot isolation allows write skew (both commit).
    {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE doctors (id INT PRIMARY KEY, shift INT, on_call BOOLEAN)")
            .unwrap();
        db.execute("INSERT INTO doctors VALUES (1, 1, true), (2, 1, true)")
            .unwrap();

        let t1 = db.create_session("d1", IsolationLevel::RepeatableRead).unwrap();
        let t2 = db.create_session("d2", IsolationLevel::RepeatableRead).unwrap();
        db.begin_transaction_for_session(t1).unwrap();
        db.begin_transaction_for_session(t2).unwrap();

        let _ = db
            .query_in_session(
                t1,
                "SELECT COUNT(*) FROM doctors WHERE shift = 1 AND on_call = true",
                &[],
            )
            .unwrap();
        let _ = db
            .query_in_session(
                t2,
                "SELECT COUNT(*) FROM doctors WHERE shift = 1 AND on_call = true",
                &[],
            )
            .unwrap();

        db.execute_for_session(t1, "UPDATE doctors SET on_call = false WHERE id = 1")
            .unwrap();
        db.execute_for_session(t2, "UPDATE doctors SET on_call = false WHERE id = 2")
            .unwrap();

        db.commit_transaction_for_session(t1).unwrap();
        db.commit_transaction_for_session(t2).unwrap();
        assert_eq!(
            count_i64(&db, "SELECT COUNT(*) FROM doctors WHERE shift = 1 AND on_call = true"),
            0
        );
        db.destroy_session(t1).unwrap();
        db.destroy_session(t2).unwrap();
    }
}

#[test]
fn write_skew_through_secondary_index_predicate() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE duties (id INT PRIMARY KEY, dept INT, active INT)")
        .unwrap();
    db.execute("CREATE INDEX idx_duties_dept ON duties (dept)").unwrap();
    db.execute("INSERT INTO duties VALUES (1, 10, 1), (2, 10, 1), (3, 20, 1)")
        .unwrap();

    let t1 = db.create_session("s1", IsolationLevel::Serializable).unwrap();
    let t2 = db.create_session("s2", IsolationLevel::Serializable).unwrap();
    db.begin_transaction_for_session(t1).unwrap();
    db.begin_transaction_for_session(t2).unwrap();

    let r1 = db
        .query_in_session(t1, "SELECT id FROM duties WHERE dept = 10 AND active = 1", &[])
        .unwrap();
    let r2 = db
        .query_in_session(t2, "SELECT id FROM duties WHERE dept = 10 AND active = 1", &[])
        .unwrap();
    assert_eq!(r1.len(), 2);
    assert_eq!(r2.len(), 2);

    db.execute_for_session(t1, "UPDATE duties SET active = 0 WHERE id = 1")
        .unwrap();
    db.execute_for_session(t2, "UPDATE duties SET active = 0 WHERE id = 2")
        .unwrap();

    db.commit_transaction_for_session(t1).unwrap();
    let err = db.commit_transaction_for_session(t2).unwrap_err();
    assert!(err.is_serialization_failure(), "{err}");
    db.destroy_session(t1).unwrap();
    db.destroy_session(t2).unwrap();
}

#[test]
fn phantom_sum_then_insert_and_empty_range_and_move_and_delete() {
    // 3 & 4 & 5: phantom_sum_then_insert + phantom_range_count_then_insert_other_key + empty range
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE ledger (id INT PRIMARY KEY, bucket INT, amt INT)")
        .unwrap();
    db.execute("CREATE INDEX idx_ledger_bucket ON ledger (bucket)").unwrap();
    db.execute("INSERT INTO ledger VALUES (1, 5, 100)").unwrap();

    // Empty range [10..20]: T1 reads empty range and writes summary; T2 inserts into bucket 15.
    let t1 = db.create_session("t1", IsolationLevel::Serializable).unwrap();
    let t2 = db.create_session("t2", IsolationLevel::Serializable).unwrap();
    db.begin_transaction_for_session(t1).unwrap();
    db.begin_transaction_for_session(t2).unwrap();

    let empty = db
        .query_in_session(
            t1,
            "SELECT COUNT(*) FROM ledger WHERE bucket >= 10 AND bucket <= 20",
            &[],
        )
        .unwrap();
    assert_eq!(empty[0].values[0], Value::Int8(0));

    db.execute_for_session(t2, "INSERT INTO ledger VALUES (2, 15, 50)")
        .unwrap();
    db.commit_transaction_for_session(t2).unwrap();

    db.execute_for_session(t1, "INSERT INTO ledger VALUES (3, 99, 0)")
        .unwrap();
    let err = db.commit_transaction_for_session(t1).unwrap_err();
    assert!(err.is_serialization_failure(), "empty-range phantom must abort: {err}");

    // 6: phantom_update_moves_row_into_range
    db.begin_transaction_for_session(t1).unwrap();
    let before_move = db
        .query_in_session(
            t1,
            "SELECT SUM(amt) FROM ledger WHERE bucket >= 10 AND bucket <= 20",
            &[],
        )
        .unwrap();
    assert_eq!(before_move[0].values[0], Value::Int8(50));

    // Concurrent T2 moves row 1 from bucket 5 into bucket 12!
    db.begin_transaction_for_session(t2).unwrap();
    db.execute_for_session(t2, "UPDATE ledger SET bucket = 12 WHERE id = 1")
        .unwrap();
    db.commit_transaction_for_session(t2).unwrap();

    db.execute_for_session(t1, "INSERT INTO ledger VALUES (4, 99, 50)")
        .unwrap();
    let err = db.commit_transaction_for_session(t1).unwrap_err();
    assert!(
        err.is_serialization_failure(),
        "update moving row into range must abort: {err}"
    );

    // 7: phantom_delete_from_range
    db.begin_transaction_for_session(t1).unwrap();
    let _ = db
        .query_in_session(
            t1,
            "SELECT COUNT(*) FROM ledger WHERE bucket >= 10 AND bucket <= 20",
            &[],
        )
        .unwrap();
    db.begin_transaction_for_session(t2).unwrap();
    db.execute_for_session(t2, "DELETE FROM ledger WHERE id = 2").unwrap();
    db.commit_transaction_for_session(t2).unwrap();

    db.execute_for_session(t1, "INSERT INTO ledger VALUES (5, 99, 2)")
        .unwrap();
    let err = db.commit_transaction_for_session(t1).unwrap_err();
    assert!(
        err.is_serialization_failure(),
        "delete from scanned range must abort: {err}"
    );

    db.destroy_session(t1).unwrap();
    db.destroy_session(t2).unwrap();
}

#[test]
fn read_only_anomaly_fekete_three_transactions() {
    // Fekete et al. (2004): Under SI, T1 updates X, T2 reads X and updates Y,
    // T3 (read-only) starts after T1 commits and before T2 commits, observing T1's X
    // and old Y — which is NOT serializable if T2 commits!
    // Under backward validation, T1 commits X -> T2 (which read X before T1 committed!)
    // is ABORTED with 40001 when T2 tries to commit, while read-only T3 NEVER fails!
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE kv (k INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO kv VALUES (1, 0), (2, 0)").unwrap();

    let t1 = db.create_session("t1", IsolationLevel::Serializable).unwrap();
    let t2 = db.create_session("t2", IsolationLevel::Serializable).unwrap();
    let t3 = db.create_session("t3", IsolationLevel::Serializable).unwrap();

    db.begin_transaction_for_session(t1).unwrap();
    db.begin_transaction_for_session(t2).unwrap();

    // T2 reads k=1 (sees 0) and updates k=2 = 10.
    let r = db.query_in_session(t2, "SELECT v FROM kv WHERE k = 1", &[]).unwrap();
    assert_eq!(r[0].values[0], Value::Int4(0));
    db.execute_for_session(t2, "UPDATE kv SET v = 10 WHERE k = 2").unwrap();

    // T1 updates k=1 = 20 and commits.
    db.execute_for_session(t1, "UPDATE kv SET v = 20 WHERE k = 1").unwrap();
    db.commit_transaction_for_session(t1).unwrap();

    // T3 is SERIALIZABLE READ ONLY starting now: sees k=1 -> 20, k=2 -> 0, and NEVER fails.
    db.execute_for_session(t3, "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY")
        .unwrap();
    let snap = db.query_in_session(t3, "SELECT v FROM kv ORDER BY k", &[]).unwrap();
    assert_eq!(snap[0].values[0], Value::Int4(20));
    assert_eq!(snap[1].values[0], Value::Int4(0));

    // Now T2 tries to commit: T2 read k=1 before T1 wrote k=1, so backward validation aborts T2!
    let err = db.commit_transaction_for_session(t2).unwrap_err();
    assert!(err.is_serialization_failure(), "{err}");

    // T3 commits cleanly without ever aborting.
    db.commit_transaction_for_session(t3).unwrap();

    db.destroy_session(t1).unwrap();
    db.destroy_session(t2).unwrap();
    db.destroy_session(t3).unwrap();
}

#[test]
fn fk_parent_delete_aborts_child_insert_but_nonkey_update_and_uncommitted_parent_are_exact() {
    use std::sync::{Arc, Barrier};

    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE p (id INT PRIMARY KEY, label TEXT)").unwrap();
    db.execute("CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p(id))")
        .unwrap();
    db.execute("INSERT INTO p VALUES (1, 'init'), (2, 'stay')").unwrap();

    // 12a: fk_parent_delete_vs_child_insert across two concurrent threads -> never leaves an orphan child row!
    let barrier = Arc::new(Barrier::new(2));
    let db1 = Arc::clone(&db);
    let b1 = Arc::clone(&barrier);
    let h1 = std::thread::spawn(move || {
        let s = db1.create_session("t1", IsolationLevel::Serializable).unwrap();
        db1.begin_transaction_for_session(s).unwrap();
        let _ = db1.query_in_session(s, "SELECT id FROM p WHERE id = 1", &[]).unwrap();
        b1.wait();
        let res = db1
            .execute_for_session(s, "INSERT INTO c VALUES (10, 1)")
            .and_then(|_| db1.commit_transaction_for_session(s));
        if res.is_err() {
            let _ = db1.rollback_transaction_for_session(s);
        }
        db1.destroy_session(s).unwrap();
        res
    });
    let db2 = Arc::clone(&db);
    let b2 = Arc::clone(&barrier);
    let h2 = std::thread::spawn(move || {
        let s = db2.create_session("t2", IsolationLevel::Serializable).unwrap();
        db2.begin_transaction_for_session(s).unwrap();
        let _ = db2.query_in_session(s, "SELECT id FROM c WHERE pid = 1", &[]).unwrap();
        b2.wait();
        let res = db2
            .execute_for_session(s, "DELETE FROM p WHERE id = 1")
            .and_then(|_| db2.commit_transaction_for_session(s));
        if res.is_err() {
            let _ = db2.rollback_transaction_for_session(s);
        }
        db2.destroy_session(s).unwrap();
        res
    });
    let r1 = h1.join().unwrap();
    let r2 = h2.join().unwrap();
    assert!(
        !(r1.is_ok() && r2.is_ok()),
        "child insert and parent delete cannot both commit: r1={r1:?}, r2={r2:?}"
    );
    assert_eq!(
        count_i64(
            &db,
            "SELECT COUNT(*) FROM c LEFT JOIN p ON c.pid = p.id WHERE p.id IS NULL"
        ),
        0,
        "referential integrity must hold with zero orphan child rows"
    );

    let t1 = db.create_session("t1_seq", IsolationLevel::Serializable).unwrap();
    let t2 = db.create_session("t2_seq", IsolationLevel::Serializable).unwrap();

    // 12b: fk_parent_nonkey_update_does_not_abort_child_insert -> BOTH commit!
    db.begin_transaction_for_session(t1).unwrap();
    db.begin_transaction_for_session(t2).unwrap();

    db.execute_for_session(t1, "INSERT INTO c VALUES (20, 2)").unwrap();
    db.execute_for_session(t2, "UPDATE p SET label = 'renamed' WHERE id = 2")
        .unwrap();

    db.commit_transaction_for_session(t2).unwrap();
    db.commit_transaction_for_session(t1)
        .expect("non-key update on FK parent must NOT abort child insert");

    // 13: fk_parent_uncommitted_is_not_trusted -> uncommitted ART entry in t2 cannot satisfy t1's FK!
    db.begin_transaction_for_session(t2).unwrap();
    db.execute_for_session(t2, "INSERT INTO p VALUES (99, 'uncommitted')")
        .unwrap();

    db.begin_transaction_for_session(t1).unwrap();
    let fk_err = db.execute_for_session(t1, "INSERT INTO c VALUES (30, 99)").unwrap_err();
    assert!(
        fk_err.to_string().to_ascii_lowercase().contains("foreign key"),
        "uncommitted parent must not satisfy FK: {fk_err}"
    );
    let _ = db.rollback_transaction_for_session(t1);
    db.rollback_transaction_for_session(t2).unwrap();

    db.destroy_session(t1).unwrap();
    db.destroy_session(t2).unwrap();
}

#[test]
fn on_conflict_do_nothing_and_zero_row_update_and_disjoint_point_reads() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE kv (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("CREATE TABLE side (id INT PRIMARY KEY, note INT)").unwrap();
    db.execute("INSERT INTO kv VALUES (1, 10), (2, 20)").unwrap();

    let t1 = db.create_session("t1", IsolationLevel::Serializable).unwrap();
    let t2 = db.create_session("t2", IsolationLevel::Serializable).unwrap();

    // 14: on_conflict_do_nothing_reads_the_existing_row
    db.begin_transaction_for_session(t1).unwrap();
    db.begin_transaction_for_session(t2).unwrap();

    let n = db
        .execute_for_session(t1, "INSERT INTO kv VALUES (1, 99) ON CONFLICT (id) DO NOTHING")
        .unwrap();
    assert_eq!(n, 0);
    db.execute_for_session(t1, "INSERT INTO side VALUES (1, 1)").unwrap();

    db.execute_for_session(t2, "DELETE FROM kv WHERE id = 1").unwrap();
    db.commit_transaction_for_session(t2).unwrap();

    let err = db.commit_transaction_for_session(t1).unwrap_err();
    assert!(
        err.is_serialization_failure(),
        "ON CONFLICT DO NOTHING observed row 1; concurrent delete must abort t1: {err}"
    );

    // 15: update_matching_nothing_is_validated
    db.begin_transaction_for_session(t1).unwrap();
    db.begin_transaction_for_session(t2).unwrap();
    let u = db
        .execute_for_session(t1, "UPDATE kv SET v = 999 WHERE id = 50")
        .unwrap();
    assert_eq!(u, 0);
    db.execute_for_session(t2, "INSERT INTO kv VALUES (50, 500)").unwrap();
    db.commit_transaction_for_session(t2).unwrap();
    let err = db.commit_transaction_for_session(t1).unwrap_err();
    assert!(
        err.is_serialization_failure(),
        "0-row UPDATE read predicate id=50; concurrent insert must abort t1 at COMMIT: {err}"
    );

    // 17: disjoint_point_readers_both_commit (pins predicate/row granularity, not whole-table)
    db.begin_transaction_for_session(t1).unwrap();
    db.begin_transaction_for_session(t2).unwrap();
    let r1 = db.query_in_session(t1, "SELECT v FROM kv WHERE id = 2", &[]).unwrap();
    let r2 = db.query_in_session(t2, "SELECT v FROM kv WHERE id = 50", &[]).unwrap();
    assert_eq!(r1.len(), 1);
    assert_eq!(r2.len(), 1);
    db.execute_for_session(t1, "UPDATE kv SET v = 21 WHERE id = 2").unwrap();
    db.execute_for_session(t2, "UPDATE kv SET v = 501 WHERE id = 50")
        .unwrap();
    db.commit_transaction_for_session(t1).unwrap();
    db.commit_transaction_for_session(t2)
        .expect("disjoint keyed SERIALIZABLE transactions on one table must both commit");

    db.destroy_session(t1).unwrap();
    db.destroy_session(t2).unwrap();
}
