#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use heliosdb_nano::protocol::postgres::handler::sqlstate_for_error;
use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Value};
use tempfile::TempDir;

fn open_db() -> (TempDir, Arc<EmbeddedDatabase>) {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());
    (dir, db)
}

#[test]
fn for_update_blocks_concurrent_update_and_rechecks_under_read_committed() {
    let (_dir, db) = open_db();
    db.execute("CREATE TABLE jobs (id INT PRIMARY KEY, state TEXT NOT NULL, payload INT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO jobs VALUES (1, 'ready', 10), (2, 'ready', 20)")
        .unwrap();

    let s1 = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    db.execute_for_session(s1, "BEGIN").unwrap();
    let locked = db
        .query_params_for_session(s1, "SELECT id, payload FROM jobs WHERE id = 1 FOR UPDATE", &[])
        .unwrap();
    assert_eq!(locked.len(), 1);
    assert_eq!(locked[0].values, vec![Value::Int4(1), Value::Int4(10)]);

    // Concurrent session waiting on FOR UPDATE sees updated row under READ COMMITTED EvalPlanQual,
    // and skips row 2 if the predicate (`state = 'ready'`) becomes false before s1 commits.
    let db_w1 = Arc::clone(&db);
    let started_w1 = Arc::new(Barrier::new(2));
    let started_w1_clone = Arc::clone(&started_w1);
    let waiter_keep = thread::spawn(move || {
        let s2 = db_w1.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
        db_w1.execute_for_session(s2, "BEGIN").unwrap();
        started_w1_clone.wait();
        let rows = db_w1
            .query_params_for_session(
                s2,
                "SELECT id, payload FROM jobs WHERE id = 1 AND state = 'ready' FOR UPDATE",
                &[],
            )
            .unwrap();
        db_w1.execute_for_session(s2, "COMMIT").unwrap();
        rows
    });

    started_w1.wait();
    thread::sleep(Duration::from_millis(40));
    db.execute_for_session(s1, "UPDATE jobs SET payload = 99 WHERE id = 1")
        .unwrap();
    db.execute_for_session(s1, "COMMIT").unwrap();

    let epq_rows = waiter_keep.join().unwrap();
    assert_eq!(epq_rows.len(), 1);
    assert_eq!(epq_rows[0].values, vec![Value::Int4(1), Value::Int4(99)]);

    // Now falsify the predicate (`state = 'done'`) while a second reader waits on FOR UPDATE.
    db.execute_for_session(s1, "BEGIN").unwrap();
    let _ = db
        .query_params_for_session(s1, "SELECT id FROM jobs WHERE id = 2 FOR UPDATE", &[])
        .unwrap();

    let db_w2 = Arc::clone(&db);
    let started_w2 = Arc::new(Barrier::new(2));
    let started_w2_clone = Arc::clone(&started_w2);
    let waiter_skip = thread::spawn(move || {
        let s3 = db_w2.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
        db_w2.execute_for_session(s3, "BEGIN").unwrap();
        started_w2_clone.wait();
        let rows = db_w2
            .query_params_for_session(
                s3,
                "SELECT id, payload FROM jobs WHERE id = 2 AND state = 'ready' FOR UPDATE",
                &[],
            )
            .unwrap();
        db_w2.execute_for_session(s3, "COMMIT").unwrap();
        rows
    });

    started_w2.wait();
    thread::sleep(Duration::from_millis(40));
    db.execute_for_session(s1, "UPDATE jobs SET state = 'done' WHERE id = 2")
        .unwrap();
    db.execute_for_session(s1, "COMMIT").unwrap();

    let skipped_rows = waiter_skip.join().unwrap();
    assert!(
        skipped_rows.is_empty(),
        "EvalPlanQual must drop row when predicate becomes false"
    );
}

#[test]
fn repeatable_read_and_serializable_for_update_raise_40001_on_concurrent_change() {
    let (_dir, db) = open_db();
    db.execute("CREATE TABLE accounts (id INT PRIMARY KEY, bal INT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO accounts VALUES (1, 100), (2, 200)").unwrap();

    for iso in [IsolationLevel::RepeatableRead, IsolationLevel::Serializable] {
        let id = if iso == IsolationLevel::RepeatableRead { 1 } else { 2 };
        let s_snap = db.create_session("postgres", iso).unwrap();
        db.execute_for_session(s_snap, "BEGIN").unwrap();
        // Materialize snapshot before concurrent update commits.
        let _ = db
            .query_params_for_session(s_snap, "SELECT bal FROM accounts WHERE id = $1", &[Value::Int4(id)])
            .unwrap();

        let s_writer = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
        db.execute_for_session(s_writer, &format!("UPDATE accounts SET bal = bal + 50 WHERE id = {id}"))
            .unwrap();

        let err = db
            .query_params_for_session(
                s_snap,
                "SELECT bal FROM accounts WHERE id = $1 FOR UPDATE",
                &[Value::Int4(id)],
            )
            .expect_err("snapshot isolation FOR UPDATE must reject post-snapshot update");
        assert_eq!(sqlstate_for_error(&err), "40001");
        db.execute_for_session(s_snap, "ROLLBACK").unwrap();
    }
}

#[test]
fn for_share_coexists_with_shared_readers_blocks_writers_and_upgrades_sole_holder() {
    let (_dir, db) = open_db();
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (1, 'v1')").unwrap();

    let s1 = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    let s2 = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    let s3 = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();

    db.execute_for_session(s1, "BEGIN").unwrap();
    db.execute_for_session(s2, "BEGIN").unwrap();

    // Two concurrent FOR SHARE / FOR KEY SHARE locks coexist without blocking.
    let r1 = db
        .query_params_for_session(s1, "SELECT body FROM docs WHERE id = 1 FOR SHARE", &[])
        .unwrap();
    let r2 = db
        .query_params_for_session(s2, "SELECT body FROM docs WHERE id = 1 FOR KEY SHARE", &[])
        .unwrap();
    assert_eq!(r1.len(), 1);
    assert_eq!(r2.len(), 1);

    // FOR UPDATE NOWAIT from a third session fails immediately with 55P03 while shared locks are held.
    db.execute_for_session(s3, "BEGIN").unwrap();
    let err = db
        .query_params_for_session(s3, "SELECT body FROM docs WHERE id = 1 FOR UPDATE NOWAIT", &[])
        .expect_err("FOR UPDATE NOWAIT must fail while FOR SHARE is held");
    assert_eq!(sqlstate_for_error(&err), "55P03");
    db.execute_for_session(s3, "ROLLBACK").unwrap();

    // Release s2 so s1 becomes the sole FOR SHARE holder, then upgrade to exclusive via UPDATE!
    db.execute_for_session(s2, "COMMIT").unwrap();
    db.execute_for_session(s1, "UPDATE docs SET body = 'v2' WHERE id = 1")
        .unwrap();
    db.execute_for_session(s1, "COMMIT").unwrap();

    let check = db.query("SELECT body FROM docs WHERE id = 1", &[]).unwrap();
    assert_eq!(check[0].values, vec![Value::String("v2".to_string())]);
}

#[test]
fn for_update_nowait_and_skip_locked_worker_queue_hand_out_disjoint_rows() {
    let (_dir, db) = open_db();
    db.execute("CREATE TABLE queue (id INT PRIMARY KEY, task TEXT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO queue VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .unwrap();

    let w1 = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    let w2 = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    let w3 = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    let w4 = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();

    for w in [w1, w2, w3, w4] {
        db.execute_for_session(w, "BEGIN").unwrap();
    }

    let claim_sql = "SELECT id, task FROM queue ORDER BY id ASC LIMIT 1 FOR UPDATE SKIP LOCKED";
    let c1 = db.query_params_for_session(w1, claim_sql, &[]).unwrap();
    let c2 = db.query_params_for_session(w2, claim_sql, &[]).unwrap();
    let c3 = db.query_params_for_session(w3, claim_sql, &[]).unwrap();
    let c4 = db.query_params_for_session(w4, claim_sql, &[]).unwrap();

    assert_eq!(c1[0].values[0], Value::Int4(1));
    assert_eq!(c2[0].values[0], Value::Int4(2));
    assert_eq!(c3[0].values[0], Value::Int4(3));
    assert!(
        c4.is_empty(),
        "4th worker must receive 0 rows immediately via SKIP LOCKED"
    );

    // Direct NOWAIT against locked row 1 raises 55P03 immediately.
    let err = db
        .query_params_for_session(w4, "SELECT id FROM queue WHERE id = 1 FOR NO KEY UPDATE NOWAIT", &[])
        .expect_err("NOWAIT must fail immediately with 55P03");
    assert_eq!(sqlstate_for_error(&err), "55P03");

    for w in [w1, w2, w3, w4] {
        db.execute_for_session(w, "ROLLBACK").unwrap();
    }
}

#[test]
fn for_update_dialect_variants_and_invalid_construct_refusals() {
    let (_dir, db) = open_db();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, kind TEXT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO items VALUES (1, 'x'), (2, 'x')").unwrap();
    db.execute("CREATE VIEW items_v AS SELECT id, kind FROM items").unwrap();

    // Alias-targeted FOR UPDATE OF and MySQL LOCK IN SHARE MODE both work.
    let s = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    db.execute_for_session(s, "BEGIN").unwrap();
    let r_of = db
        .query_params_for_session(s, "SELECT i.id FROM items i WHERE i.id = 1 FOR UPDATE OF i", &[])
        .unwrap();
    assert_eq!(r_of.len(), 1);
    let r_mysql = db
        .query_params_for_session(s, "SELECT id FROM items WHERE id = 2 LOCK IN SHARE MODE", &[])
        .unwrap();
    assert_eq!(r_mysql.len(), 1);
    db.execute_for_session(s, "COMMIT").unwrap();

    // Read-only transaction refuses FOR UPDATE with 25006.
    let s_ro = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    db.execute_for_session(s_ro, "BEGIN READ ONLY").unwrap();
    let ro_err = db
        .query_params_for_session(s_ro, "SELECT id FROM items FOR UPDATE", &[])
        .expect_err("READ ONLY txn must refuse FOR UPDATE");
    assert_eq!(sqlstate_for_error(&ro_err), "25006");
    db.execute_for_session(s_ro, "ROLLBACK").unwrap();

    // GROUP BY, DISTINCT, and views refuse FOR UPDATE.
    assert!(db
        .query("SELECT kind, COUNT(*) FROM items GROUP BY kind FOR UPDATE", &[])
        .is_err());
    assert!(db.query("SELECT DISTINCT kind FROM items FOR UPDATE", &[]).is_err());
    assert!(db.query("SELECT id FROM items_v FOR UPDATE", &[]).is_err());
}
