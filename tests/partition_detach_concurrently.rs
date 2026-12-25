//! Wave P3 (Gap J): Real 2-phase `ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY`
//! and `FINALIZE`, transaction-block refusal (25001), lock_timeout leaving
//! `inhdetachpending = true` in `pg_inherits`, snapshot-aware visibility, write
//! rejection (23514) without falling into DEFAULT, state-guard refusals (55000),
//! and inbound FK refusal (23503).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Value};

fn int(v: &Value) -> i64 {
    match v {
        Value::Int2(i) => i64::from(*i),
        Value::Int4(i) => i64::from(*i),
        Value::Int8(i) => *i,
        other => panic!("not an integer: {other:?}"),
    }
}

fn ints(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| int(&r.values[0]))
        .collect()
}

fn inhdetachpending_for(db: &EmbeddedDatabase, child: &str) -> bool {
    let rows = db
        .query(
            &format!(
                "SELECT i.inhdetachpending FROM pg_inherits i \
                 JOIN pg_class c ON c.oid = i.inhrelid \
                 WHERE c.relname = '{child}'"
            ),
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 1, "expected 1 pg_inherits row for {child}, got {}", rows.len());
    match rows[0].values[0] {
        Value::Boolean(b) => b,
        ref other => panic!("expected bool for inhdetachpending, got {other:?}"),
    }
}

#[test]
fn detach_concurrently_and_finalize_refused_in_txn_block() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE dp (id INT NOT NULL) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE dp_1 PARTITION OF dp FOR VALUES FROM (0) TO (10)")
        .unwrap();

    let sess = db.create_session("txn_block", IsolationLevel::ReadCommitted).unwrap();
    db.execute_for_session(sess, "BEGIN").unwrap();
    let err = db
        .execute_for_session(sess, "ALTER TABLE dp DETACH PARTITION dp_1 CONCURRENTLY")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("cannot run inside a transaction block") || err.contains("25001"),
        "expected 25001 refusal for CONCURRENTLY, got: {err}"
    );
    let err = db
        .execute_for_session(sess, "ALTER TABLE dp DETACH PARTITION dp_1 FINALIZE")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("cannot run inside a transaction block") || err.contains("25001"),
        "expected 25001 refusal for FINALIZE, got: {err}"
    );
    db.execute_for_session(sess, "ROLLBACK").unwrap();
}

#[test]
fn detach_concurrently_two_phase_visibility_timeout_and_finalize() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE ep (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE ep_1 PARTITION OF ep FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE ep_2 PARTITION OF ep FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("CREATE TABLE ep_def PARTITION OF ep DEFAULT").unwrap();
    db.execute("INSERT INTO ep VALUES (1, 'a'), (11, 'b'), (50, 'd')")
        .unwrap();

    // FINALIZE on a non-pending partition fails with 55000.
    let err = db
        .execute("ALTER TABLE ep DETACH PARTITION ep_1 FINALIZE")
        .unwrap_err()
        .to_string();
    assert_eq!(
        heliosdb_nano::sql::partition::sqlstate_for_message(&err),
        Some("55000"),
        "expected 55000 on non-pending FINALIZE, got: {err}"
    );

    // Open an older snapshot transaction on another session before Phase 1a.
    let old_sess = db.create_session("old_reader", IsolationLevel::RepeatableRead).unwrap();
    db.begin_transaction_for_session(old_sess).unwrap();
    let old_before: Vec<i64> = db
        .query_in_session(old_sess, "SELECT id FROM ep ORDER BY id", &[])
        .unwrap()
        .iter()
        .map(|r| int(&r.values[0]))
        .collect();
    assert_eq!(old_before, vec![1, 11, 50]);

    // Short lock_timeout makes Phase 1b time out cleanly leaving inhdetachpending = true.
    let det_sess = db.create_session("detacher", IsolationLevel::ReadCommitted).unwrap();
    db.execute_for_session(det_sess, "SET lock_timeout = '80ms'").unwrap();
    let err = db
        .execute_for_session(det_sess, "ALTER TABLE ep DETACH PARTITION ep_1 CONCURRENTLY")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("DETACH CONCURRENTLY") || err.contains("waited"),
        "expected lock timeout waiting on old snapshot, got: {err}"
    );
    assert!(inhdetachpending_for(&db, "ep_1"), "ep_1 must remain inhdetachpending = true");

    // Older snapshot STILL sees ep_1 through parent.
    let old_during: Vec<i64> = db
        .query_in_session(old_sess, "SELECT id FROM ep ORDER BY id", &[])
        .unwrap()
        .iter()
        .map(|r| int(&r.values[0]))
        .collect();
    assert_eq!(old_during, vec![1, 11, 50]);

    // A fresh query through parent skips ep_1; direct SELECT FROM ep_1 still works.
    assert_eq!(ints(&db, "SELECT id FROM ep ORDER BY id"), vec![11, 50]);
    assert_eq!(ints(&db, "SELECT id FROM ep_1 ORDER BY id"), vec![1]);

    // Inserts into ep matching ep_1's bound fail (23514) — never enter ep_1 or ep_def.
    let err = db.execute("INSERT INTO ep VALUES (5, 'nope')").unwrap_err().to_string();
    assert!(
        err.contains("no partition of relation") || err.contains("partition"),
        "expected 23514 no partition error while detach_pending, got: {err}"
    );
    assert_eq!(ints(&db, "SELECT id FROM ep_1 ORDER BY id"), vec![1]);
    assert_eq!(ints(&db, "SELECT id FROM ep_def ORDER BY id"), vec![50]);

    // Duplicate CONCURRENTLY, plain DETACH, and ATTACH of a detach_pending table fail (55000).
    for sql in [
        "ALTER TABLE ep DETACH PARTITION ep_1 CONCURRENTLY",
        "ALTER TABLE ep DETACH PARTITION ep_1",
    ] {
        let err = db.execute(sql).unwrap_err().to_string();
        assert_eq!(
            heliosdb_nano::sql::partition::sqlstate_for_message(&err),
            Some("55000"),
            "{sql}: expected 55000, got: {err}"
        );
    }
    db.execute("CREATE TABLE ep2 (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    let err = db
        .execute("ALTER TABLE ep2 ATTACH PARTITION ep_1 FOR VALUES FROM (0) TO (10)")
        .unwrap_err()
        .to_string();
    assert_eq!(
        heliosdb_nano::sql::partition::sqlstate_for_message(&err),
        Some("55000"),
        "expected 55000 attaching detach_pending table, got: {err}"
    );

    // Commit old snapshot; FINALIZE completes cleanly and preserves ep_1's rows.
    db.commit_transaction_for_session(old_sess).unwrap();
    db.execute("ALTER TABLE ep DETACH PARTITION ep_1 FINALIZE").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM ep ORDER BY id"), vec![11, 50]);
    assert_eq!(ints(&db, "SELECT id FROM ep_1 ORDER BY id"), vec![1]);
    let rows = db
        .query(
            "SELECT i.inhdetachpending FROM pg_inherits i \
             JOIN pg_class c ON c.oid = i.inhrelid \
             WHERE c.relname = 'ep_1'",
            &[],
        )
        .unwrap();
    assert!(rows.is_empty(), "detached ep_1 must no longer appear in pg_inherits");
}

#[test]
fn detach_concurrently_uncontended_and_inbound_fk_refusal() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE fp (id INT PRIMARY KEY) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE fp_1 PARTITION OF fp FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE fp_2 PARTITION OF fp FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("CREATE TABLE fref (rid INT PRIMARY KEY, pid INT REFERENCES fp (id))")
        .unwrap();
    db.execute("INSERT INTO fp VALUES (1), (11)").unwrap();
    db.execute("INSERT INTO fref VALUES (100, 1)").unwrap();

    // Uncontended CONCURRENTLY on unreferenced partition succeeds cleanly.
    db.execute("ALTER TABLE fp DETACH PARTITION fp_2 CONCURRENTLY").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM fp"), vec![1]);
    assert_eq!(ints(&db, "SELECT id FROM fp_2"), vec![11]);

    // Inbound FK referencing a row in fp_1 refuses DETACH CONCURRENTLY (23503).
    let err = db
        .execute("ALTER TABLE fp DETACH PARTITION fp_1 CONCURRENTLY")
        .unwrap_err()
        .to_string();
    assert!(
        err.to_lowercase().contains("foreign key"),
        "expected FK refusal on DETACH CONCURRENTLY, got: {err}"
    );
    assert_eq!(ints(&db, "SELECT id FROM fp"), vec![1]);
}

/// A new row cannot refer to one that is leaving, so that the end of the command finds none.
#[test]
fn what_is_pending_detach_is_not_referenced_any_more() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE p (id INT PRIMARY KEY, u INT NOT NULL) PARTITION BY RANGE (id)",
        "CREATE TABLE p_1 PARTITION OF p FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE p_2 PARTITION OF p FOR VALUES FROM (10) TO (20)",
        "CREATE TABLE q (id INT PRIMARY KEY, p INT REFERENCES p(id))",
        "INSERT INTO p VALUES (1, 1), (11, 11)",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let reader = db.create_session("reader", IsolationLevel::RepeatableRead).unwrap();
    db.begin_transaction_for_session(reader).unwrap();
    db.query_in_session(reader, "SELECT id FROM p", &[]).unwrap();
    let owner = db.create_session("owner", IsolationLevel::ReadCommitted).unwrap();
    db.execute_for_session(owner, "SET lock_timeout = '80ms'").unwrap();
    db.execute_for_session(owner, "ALTER TABLE p DETACH PARTITION p_1 CONCURRENTLY")
        .unwrap_err();
    assert!(inhdetachpending_for(&db, "p_1"));

    let e = db.execute("INSERT INTO q VALUES (1, 1)").unwrap_err().to_string();
    assert!(e.to_lowercase().contains("foreign key"), "{e}");
    db.execute("INSERT INTO q VALUES (2, 11)").unwrap();
    db.commit_transaction_for_session(reader).unwrap();
    db.execute("ALTER TABLE p DETACH PARTITION p_1 FINALIZE").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM p_1"), vec![1]);
}
