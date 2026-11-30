//! Concurrent cross-session isolation (`P-private`) tests for transactional DDL:
//! uncommitted schema changes are visible inside the owning session's transaction and
//! invisible to concurrent sessions until `COMMIT`.

use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Value};

#[test]
fn uncommitted_ddl_is_private_to_owning_session_until_commit() {
    let db = EmbeddedDatabase::new_in_memory().expect("open in-memory db");
    db.execute("CREATE TABLE shared_items (id INT PRIMARY KEY, label TEXT)")
        .expect("create shared_items");
    db.execute("INSERT INTO shared_items VALUES (1, 'v1')")
        .expect("seed shared_items");

    let s1 = db
        .create_session("postgres", IsolationLevel::ReadCommitted)
        .expect("create s1");
    let s2 = db
        .create_session("postgres", IsolationLevel::ReadCommitted)
        .expect("create s2");

    db.begin_transaction_for_session(s1).expect("s1 BEGIN");
    db.execute_for_session(s1, "CREATE TABLE private_tbl (id INT PRIMARY KEY, secret TEXT)")
        .expect("s1 CREATE TABLE private_tbl");
    db.execute_for_session(s1, "INSERT INTO private_tbl VALUES (1, 'hidden')")
        .expect("s1 INSERT private_tbl");
    db.execute_for_session(s1, "ALTER TABLE shared_items ADD COLUMN pending_col INT DEFAULT 77")
        .expect("s1 ADD COLUMN pending_col");

    // Session 1 sees both `private_tbl` and `shared_items.pending_col`:
    let s1_priv = db
        .query_params_for_session(s1, "SELECT secret FROM private_tbl WHERE id = 1", &[])
        .expect("s1 reads private_tbl");
    assert_eq!(s1_priv[0].values, vec![Value::String("hidden".into())]);
    let s1_shared = db
        .query_params_for_session(s1, "SELECT id, label, pending_col FROM shared_items", &[])
        .expect("s1 reads pending_col");
    assert_eq!(
        s1_shared[0].values,
        vec![Value::Int4(1), Value::String("v1".into()), Value::Int4(77)]
    );

    // Session 2 concurrently sees NEITHER `private_tbl` NOR `pending_col`:
    assert!(
        db.query_params_for_session(s2, "SELECT * FROM private_tbl", &[])
            .is_err(),
        "s2 must not see uncommitted table private_tbl"
    );
    let s2_star = db
        .query_params_for_session(s2, "SELECT * FROM shared_items", &[])
        .expect("s2 reads committed shared_items without blocking");
    assert_eq!(
        s2_star[0].values,
        vec![Value::Int4(1), Value::String("v1".into())],
        "s2 must still see the 2-column committed schema before s1 commits"
    );

    // Once s1 commits, s2 immediately observes both `private_tbl` and `pending_col`:
    db.commit_transaction_for_session(s1).expect("s1 COMMIT");

    let s2_priv = db
        .query_params_for_session(s2, "SELECT secret FROM private_tbl WHERE id = 1", &[])
        .expect("s2 reads private_tbl after commit");
    assert_eq!(s2_priv[0].values, vec![Value::String("hidden".into())]);
    let s2_after = db
        .query_params_for_session(s2, "SELECT id, label, pending_col FROM shared_items", &[])
        .expect("s2 reads pending_col after commit");
    assert_eq!(
        s2_after[0].values,
        vec![Value::Int4(1), Value::String("v1".into()), Value::Int4(77)]
    );
}
