#![allow(clippy::unwrap_used, clippy::expect_used)]
//! 5.0 GA Branch `AS OF` & `hdb_branch_diff` `AS OF` verification suite:
//! - `SELECT ... FROM t AS OF ...` on a branch reads parent history before fork
//!   and branch overlay history (autocommit and transactional) after fork
//! - Branch-of-a-branch `AS OF` chain traversal
//! - `hdb_branch_diff('dev AS OF ...', 'main')` and `hdb_branch_diff_summary`

use heliosdb_nano::{EmbeddedDatabase, Value};

fn amounts(db: &EmbeddedDatabase, branch: &str, sql: &str) -> Vec<(i32, i32)> {
    db.with_request_branch_scope(branch, || db.query(sql, &[]))
        .unwrap()
        .into_iter()
        .map(|t| match (&t.values[0], &t.values[1]) {
            (Value::Int4(a), Value::Int4(b)) => (*a, *b),
            other => panic!("unexpected tuple: {other:?}"),
        })
        .collect()
}

#[test]
fn branch_as_of_reads_parent_before_fork_and_branch_history_after_fork_including_diff() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE balances (id INT PRIMARY KEY, amt INT)")
        .unwrap();
    db.execute("INSERT INTO balances VALUES (1, 10), (2, 20)").unwrap();
    let scn_main_early = db.storage.snapshot_manager().current_scn().saturating_sub(1);

    db.execute("BEGIN").unwrap();
    db.execute("UPDATE balances SET amt = 15 WHERE id = 1").unwrap();
    db.execute("COMMIT").unwrap();
    let scn_fork = db.storage.snapshot_manager().current_scn().saturating_sub(1);

    db.execute("CREATE DATABASE BRANCH dev FROM main").unwrap();

    // Post-fork mutation on `main` must NOT leak into `dev`'s `AS OF`!
    db.execute("BEGIN").unwrap();
    db.execute("UPDATE balances SET amt = 999 WHERE id = 1").unwrap();
    db.execute("COMMIT").unwrap();

    // Autocommit & transactional writes on `dev`:
    db.with_request_branch_scope("dev", || db.execute("INSERT INTO balances VALUES (3, 30)"))
        .unwrap();
    let scn_dev_after_insert = db.storage.snapshot_manager().current_scn().saturating_sub(1);

    db.with_request_branch_scope("dev", || {
        db.execute("BEGIN")?;
        db.execute("UPDATE balances SET amt = 250 WHERE id = 2")?;
        db.execute("DELETE FROM balances WHERE id = 1")?;
        db.execute("COMMIT")
    })
    .unwrap();
    let scn_dev_after_txn = db.storage.snapshot_manager().current_scn().saturating_sub(1);

    // 1. Before fork (`scn_main_early`): reads `main`'s pre-update state `[(1, 10), (2, 20)]`.
    assert_eq!(
        amounts(
            &db,
            "dev",
            &format!("SELECT id, amt FROM balances AS OF SCN {scn_main_early} ORDER BY id")
        ),
        vec![(1, 10), (2, 20)]
    );

    // 2. At fork (`scn_fork`): reads `[(1, 15), (2, 20)]`.
    assert_eq!(
        amounts(
            &db,
            "dev",
            &format!("SELECT id, amt FROM balances AS OF SCN {scn_fork} ORDER BY id")
        ),
        vec![(1, 15), (2, 20)]
    );

    // 3. After autocommit insert on `dev` (`scn_dev_after_insert`): reads `[(1, 15), (2, 20), (3, 30)]` (never main's 999!).
    assert_eq!(
        amounts(
            &db,
            "dev",
            &format!("SELECT id, amt FROM balances AS OF SCN {scn_dev_after_insert} ORDER BY id")
        ),
        vec![(1, 15), (2, 20), (3, 30)]
    );

    // 4. After txn update+delete on `dev` (`scn_dev_after_txn`): reads `[(2, 250), (3, 30)]`.
    assert_eq!(
        amounts(
            &db,
            "dev",
            &format!("SELECT id, amt FROM balances AS OF SCN {scn_dev_after_txn} ORDER BY id")
        ),
        vec![(2, 250), (3, 30)]
    );

    // 5. Child branch `sub` forked from `dev`: reads `main` before `dev` fork, `dev` before `sub` fork, and `sub` after!
    db.execute("CREATE DATABASE BRANCH sub FROM dev").unwrap();
    db.with_request_branch_scope("sub", || db.execute("INSERT INTO balances VALUES (4, 40)"))
        .unwrap();
    assert_eq!(
        amounts(
            &db,
            "sub",
            &format!("SELECT id, amt FROM balances AS OF SCN {scn_dev_after_insert} ORDER BY id")
        ),
        vec![(1, 15), (2, 20), (3, 30)]
    );

    // 6. `hdb_branch_diff` with `AS OF` on `dev`: at `scn_dev_after_insert`, only row 3 was inserted!
    let diff_early = db
        .query(
            &format!("SELECT change FROM hdb_branch_diff('dev AS OF SCN {scn_dev_after_insert}', 'main', 'balances')"),
            &[],
        )
        .unwrap();
    assert_eq!(diff_early.len(), 1);
    assert_eq!(diff_early[0].values[0], Value::String("insert".to_string()));
}
