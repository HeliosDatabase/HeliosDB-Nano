//! Transactional DDL rollback, savepoint rollback, re-creation (`DROP TABLE t; CREATE TABLE t`),
//! multi-statement batch rollback, and `SQLSTATE 25001` refusal tests.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::protocol::postgres::handler::sqlstate_for_error;
use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Value};
use tempfile::tempdir;

#[test]
fn ddl_and_dml_rollback_across_tables_indexes_views_routines_triggers_and_acls() {
    let dir = tempdir().expect("tempdir");
    let db = EmbeddedDatabase::new(dir.path()).expect("open db");

    db.execute("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT, balance INT)")
        .expect("create accounts");
    db.execute("CREATE UNIQUE INDEX idx_accounts_name ON accounts (name)")
        .expect("create unique index");
    db.execute("INSERT INTO accounts VALUES (1, 'alice', 100)")
        .expect("seed accounts");
    db.execute("CREATE TABLE doomed (id INT PRIMARY KEY, note TEXT)")
        .expect("create doomed");
    db.execute("INSERT INTO doomed VALUES (1, 'keep_me')")
        .expect("seed doomed");

    let s1 = db
        .create_session("postgres", IsolationLevel::ReadCommitted)
        .expect("create session");
    db.begin_transaction_for_session(s1).expect("BEGIN");

    // 1. CREATE TABLE + INSERT inside transaction
    db.execute_for_session(
        s1,
        "CREATE TABLE staged_orders (id INT PRIMARY KEY, acct_id INT, total INT)",
    )
    .expect("create staged_orders");
    db.execute_for_session(s1, "INSERT INTO staged_orders VALUES (10, 1, 50)")
        .expect("insert staged_orders");
    let own_rows = db
        .query_params_for_session(s1, "SELECT total FROM staged_orders WHERE id = 10", &[])
        .expect("read own staged table");
    assert_eq!(own_rows[0].values, vec![Value::Int4(50)]);

    // 2. ALTER TABLE ADD COLUMN + DROP COLUMN on committed table
    db.execute_for_session(s1, "ALTER TABLE accounts ADD COLUMN tier TEXT DEFAULT 'gold'")
        .expect("add tier");
    let altered = db
        .query_params_for_session(s1, "SELECT tier FROM accounts WHERE id = 1", &[])
        .expect("read added column");
    assert_eq!(altered[0].values, vec![Value::String("gold".into())]);
    db.execute_for_session(s1, "ALTER TABLE accounts DROP COLUMN balance")
        .expect("drop balance");

    // 3. DROP INDEX inside transaction -> retired for this txn (allows duplicate `'alice'`), restored on ROLLBACK!
    db.execute_for_session(s1, "DROP INDEX idx_accounts_name")
        .expect("drop unique index in txn");
    db.execute_for_session(
        s1,
        "INSERT INTO accounts (id, name, tier) VALUES (2, 'alice', 'silver')",
    )
    .expect("insert duplicate after retiring unique index");

    // 4. DROP TABLE `doomed` inside transaction -> invisible inside txn, restored on ROLLBACK!
    db.execute_for_session(s1, "DROP TABLE doomed").expect("drop doomed");
    db.execute_for_session(s1, "SAVEPOINT sp_probe_doomed")
        .expect("savepoint probe_doomed");
    assert!(
        db.query_params_for_session(s1, "SELECT * FROM doomed", &[]).is_err(),
        "dropped table must be invisible inside owning transaction"
    );
    db.execute_for_session(s1, "ROLLBACK TO SAVEPOINT sp_probe_doomed")
        .expect("restore txn state after expected error probe");

    // 5. CREATE VIEW, CREATE FUNCTION, CREATE TRIGGER (firing on DML!), CREATE SCHEMA, CREATE ROLE, GRANT
    db.execute_for_session(s1, "CREATE VIEW v_staged AS SELECT id, name FROM accounts")
        .expect("create view");
    assert_eq!(
        db.query_params_for_session(s1, "SELECT COUNT(*) FROM v_staged", &[])
            .expect("query view")[0]
            .values,
        vec![Value::Int8(2)]
    );
    db.execute_for_session(
        s1,
        "CREATE FUNCTION bump_fn(x INT) RETURNS INT LANGUAGE sql AS $$ SELECT $1 + 1 $$",
    )
    .expect("create function");
    assert_eq!(
        db.query_params_for_session(s1, "SELECT bump_fn(41)", &[])
            .expect("call function")[0]
            .values,
        vec![Value::Int4(42)]
    );
    db.execute_for_session(s1, "CREATE TABLE trig_log (msg TEXT)")
        .expect("create trig_log");
    db.execute_for_session(
        s1,
        "CREATE FUNCTION log_order_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         BEGIN INSERT INTO trig_log VALUES ('fired'); RETURN NEW; END; $$",
    )
    .expect("create trigger fn");
    db.execute_for_session(
        s1,
        "CREATE TRIGGER trg_orders AFTER INSERT ON staged_orders \
         FOR EACH ROW EXECUTE FUNCTION log_order_fn()",
    )
    .expect("create trigger");
    db.execute_for_session(s1, "INSERT INTO staged_orders VALUES (11, 1, 75)")
        .expect("insert triggers log");
    assert_eq!(
        db.query_params_for_session(s1, "SELECT COUNT(*) FROM trig_log", &[])
            .expect("count trig_log")[0]
            .values,
        vec![Value::Int8(1)]
    );
    db.execute_for_session(s1, "CREATE SCHEMA temp_ns")
        .expect("create schema");
    db.execute_for_session(s1, "CREATE ROLE temp_role LOGIN")
        .expect("create role");
    db.execute_for_session(s1, "GRANT SELECT ON accounts TO temp_role")
        .expect("grant");

    // ROLLBACK EVERYTHING!
    db.rollback_transaction_for_session(s1).expect("ROLLBACK");

    // Verify 100% clean restoration of pre-BEGIN state:
    assert!(!db
        .storage
        .catalog()
        .table_exists("staged_orders")
        .expect("no staged_orders"));
    assert!(!db.storage.catalog().table_exists("trig_log").expect("no trig_log"));
    assert!(!db.storage.view_catalog().view_exists("v_staged").expect("no v_staged"));
    assert!(!db.storage.catalog().schema_exists("temp_ns").expect("no temp_ns"));
    assert!(!db.storage.catalog().role_exists("temp_role").expect("no temp_role"));
    assert!(
        db.query("SELECT bump_fn(1)", &[]).is_err(),
        "rolled-back function must not exist"
    );

    // `doomed` and its row survived untouched:
    let doomed_rows = db.query("SELECT id, note FROM doomed", &[]).expect("doomed survived");
    assert_eq!(
        doomed_rows[0].values,
        vec![Value::Int4(1), Value::String("keep_me".into())]
    );

    // `accounts` still has `(id, name, balance)` = `(1, 'alice', 100)` and `idx_accounts_name` still enforces uniqueness!
    let acct_rows = db
        .query("SELECT id, name, balance FROM accounts", &[])
        .expect("accounts restored");
    assert_eq!(acct_rows.len(), 1);
    assert_eq!(
        acct_rows[0].values,
        vec![Value::Int4(1), Value::String("alice".into()), Value::Int4(100)]
    );
    let dup_err = db.execute("INSERT INTO accounts VALUES (3, 'alice', 200)");
    assert!(
        dup_err.is_err(),
        "idx_accounts_name must still enforce uniqueness after ROLLBACK"
    );
}

#[test]
fn drop_and_recreate_same_table_name_in_one_transaction_commits_and_rolls_back_cleanly() {
    let dir = tempdir().expect("tempdir");
    let db = EmbeddedDatabase::new(dir.path()).expect("open db");

    db.execute("CREATE TABLE items (id INT PRIMARY KEY, old_col TEXT)")
        .expect("create items");
    db.execute("INSERT INTO items VALUES (1, 'old_a'), (2, 'old_b')")
        .expect("seed items");

    // 1. DROP + CREATE + INSERT + ROLLBACK -> original table & rows intact!
    db.execute("BEGIN").expect("BEGIN");
    db.execute("DROP TABLE items").expect("drop items");
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, new_col INT)")
        .expect("recreate items");
    db.execute("INSERT INTO items VALUES (1, 999)")
        .expect("insert into recreated");
    let inside = db
        .query("SELECT id, new_col FROM items", &[])
        .expect("query recreated inside txn");
    assert_eq!(inside.len(), 1);
    assert_eq!(inside[0].values, vec![Value::Int4(1), Value::Int4(999)]);
    db.execute("ROLLBACK").expect("ROLLBACK");

    let restored = db
        .query("SELECT id, old_col FROM items ORDER BY id", &[])
        .expect("query restored items");
    assert_eq!(restored.len(), 2);
    assert_eq!(restored[0].values, vec![Value::Int4(1), Value::String("old_a".into())]);

    // 2. DROP + CREATE + INSERT + COMMIT -> new schema & rows replace old atomically and survive reopen!
    db.execute("BEGIN").expect("BEGIN 2");
    db.execute("DROP TABLE items").expect("drop items 2");
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, new_col INT)")
        .expect("recreate items 2");
    db.execute("INSERT INTO items VALUES (10, 42), (20, 84)")
        .expect("insert recreated 2");
    db.execute("COMMIT").expect("COMMIT 2");

    drop(db);
    let db = EmbeddedDatabase::new(dir.path()).expect("reopen db");
    let after = db
        .query("SELECT id, new_col FROM items ORDER BY id", &[])
        .expect("query after reopen");
    assert_eq!(after.len(), 2);
    assert_eq!(after[0].values, vec![Value::Int4(10), Value::Int4(42)]);
    assert_eq!(after[1].values, vec![Value::Int4(20), Value::Int4(84)]);
}

#[test]
fn savepoints_partial_rollback_ddl_and_dml_together_and_refuse_25001_statements() {
    let db = EmbeddedDatabase::new_in_memory().expect("open in-memory db");

    db.execute("BEGIN").expect("BEGIN");
    db.execute("CREATE TABLE t1 (id INT PRIMARY KEY, v TEXT)")
        .expect("create t1");
    db.execute("INSERT INTO t1 VALUES (1, 'base')").expect("insert base");
    db.execute("SAVEPOINT sp1").expect("sp1");

    db.execute("ALTER TABLE t1 ADD COLUMN extra INT DEFAULT 5")
        .expect("add extra");
    db.execute("CREATE TABLE t2 (id INT PRIMARY KEY)").expect("create t2");
    db.execute("INSERT INTO t1 (id, v, extra) VALUES (2, 'after_sp1', 9)")
        .expect("insert row 2");

    // Roll back to sp1 -> `t2`, `extra`, and row `2` disappear while `t1` and row `1` remain!
    db.execute("ROLLBACK TO SAVEPOINT sp1").expect("rollback to sp1");
    assert!(!db.storage.catalog().table_exists("t2").expect("t2 gone"));
    let rows = db.query("SELECT * FROM t1", &[]).expect("query t1");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values, vec![Value::Int4(1), Value::String("base".into())]);
    db.execute("COMMIT").expect("COMMIT");

    let committed = db.query("SELECT id, v FROM t1", &[]).expect("post-commit t1");
    assert_eq!(committed.len(), 1);

    // Non-transactional statements inside BEGIN must fail with SQLSTATE 25001.
    for forbidden in [
        "VACUUM",
        "CREATE DATABASE other_db",
        "CREATE BRANCH b1",
        "CREATE INDEX CONCURRENTLY idx_t1_v ON t1 (v)",
        "REINDEX INDEX CONCURRENTLY idx_t1_v",
        "REFRESH MATERIALIZED VIEW CONCURRENTLY mv1",
    ] {
        db.execute("BEGIN").expect("BEGIN for 25001 check");
        let err = db
            .execute(forbidden)
            .expect_err(&format!("expected 25001 for: {forbidden}"));
        let code = sqlstate_for_error(&err);
        assert_eq!(
            code, "25001",
            "expected SQLSTATE 25001 for {forbidden}, got {code} ({err})"
        );
        db.execute("ROLLBACK").expect("ROLLBACK after 25001");
    }
}

#[test]
fn transactional_drop_table_and_drop_trigger_savepoint_and_rollback_preserve_triggers() {
    let db = EmbeddedDatabase::new_in_memory().expect("open db");
    db.execute("CREATE TABLE tr_t (id INT PRIMARY KEY, tag TEXT)").unwrap();
    db.execute(
        "CREATE FUNCTION tr_old_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         BEGIN NEW.tag = 'old-trg'; RETURN NEW; END; $$",
    )
    .unwrap();
    db.execute(
        "CREATE FUNCTION tr_new_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         BEGIN NEW.tag = 'new-trg'; RETURN NEW; END; $$",
    )
    .unwrap();
    db.execute("CREATE TRIGGER tr_old BEFORE INSERT ON tr_t FOR EACH ROW EXECUTE FUNCTION tr_old_fn()")
        .unwrap();

    // 1. BEGIN; DROP TABLE tr_t; ROLLBACK; -> trigger still fires!
    db.execute("BEGIN").unwrap();
    db.execute("DROP TABLE tr_t").unwrap();
    db.execute("ROLLBACK").unwrap();
    db.execute("INSERT INTO tr_t VALUES (1, 'orig')").unwrap();
    assert_eq!(
        db.query("SELECT tag FROM tr_t WHERE id = 1", &[]).unwrap()[0].values[0],
        Value::String("old-trg".into())
    );

    // 2. BEGIN; SAVEPOINT sp; DROP TABLE tr_t; ROLLBACK TO SAVEPOINT sp; COMMIT; -> trigger still fires!
    db.execute("BEGIN").unwrap();
    db.execute("SAVEPOINT sp_drop").unwrap();
    db.execute("DROP TABLE tr_t").unwrap();
    db.execute("ROLLBACK TO SAVEPOINT sp_drop").unwrap();
    db.execute("COMMIT").unwrap();
    db.execute("INSERT INTO tr_t VALUES (2, 'orig')").unwrap();
    assert_eq!(
        db.query("SELECT tag FROM tr_t WHERE id = 2", &[]).unwrap()[0].values[0],
        Value::String("old-trg".into())
    );

    // 3. BEGIN; DROP TRIGGER tr_old ON tr_t; SAVEPOINT; ... ROLLBACK; -> trigger still fires!
    db.execute("BEGIN").unwrap();
    db.execute("DROP TRIGGER tr_old ON tr_t").unwrap();
    db.execute("INSERT INTO tr_t VALUES (3, 'no-trg')").unwrap();
    assert_eq!(
        db.query("SELECT tag FROM tr_t WHERE id = 3", &[]).unwrap()[0].values[0],
        Value::String("no-trg".into())
    );
    db.execute("ROLLBACK").unwrap();
    db.execute("INSERT INTO tr_t VALUES (4, 'orig')").unwrap();
    assert_eq!(
        db.query("SELECT tag FROM tr_t WHERE id = 4", &[]).unwrap()[0].values[0],
        Value::String("old-trg".into())
    );

    // 4. RENAME + CREATE + CREATE TRIGGER tr_new + SAVEPOINT + DROP TABLE tr_t + ROLLBACK TO SAVEPOINT + INSERT + COMMIT.
    db.execute("BEGIN").unwrap();
    db.execute("ALTER TABLE tr_t RENAME TO tr_t2").unwrap();
    db.execute("CREATE TABLE tr_t (id INT PRIMARY KEY, tag TEXT)").unwrap();
    db.execute("CREATE TRIGGER tr_new BEFORE INSERT ON tr_t FOR EACH ROW EXECUTE FUNCTION tr_new_fn()")
        .unwrap();
    db.execute("SAVEPOINT sp_vac").unwrap();
    db.execute("DROP TABLE tr_t").unwrap();
    db.execute("ROLLBACK TO SAVEPOINT sp_vac").unwrap();
    db.execute("INSERT INTO tr_t VALUES (10, 'orig')").unwrap();
    assert_eq!(
        db.query("SELECT tag FROM tr_t WHERE id = 10", &[]).unwrap()[0].values[0],
        Value::String("new-trg".into())
    );
    db.execute("COMMIT").unwrap();

    db.execute("INSERT INTO tr_t VALUES (11, 'orig')").unwrap();
    assert_eq!(
        db.query("SELECT tag FROM tr_t WHERE id = 11", &[]).unwrap()[0].values[0],
        Value::String("new-trg".into())
    );
    db.execute("INSERT INTO tr_t2 VALUES (12, 'orig')").unwrap();
    assert_eq!(
        db.query("SELECT tag FROM tr_t2 WHERE id = 12", &[]).unwrap()[0].values[0],
        Value::String("old-trg".into())
    );
}

#[test]
fn execute_params_for_session_in_txn_rename_then_insert_refuses_0a000() {
    let db = EmbeddedDatabase::new_in_memory().expect("open db");
    db.execute("CREATE TABLE ren_p (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO ren_p VALUES (1, 10)").unwrap();

    let sid = db.create_session("p", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_for_session(sid, "ALTER TABLE ren_p RENAME TO ren_p_new")
        .unwrap();
    let err = db
        .execute_params_for_session(
            sid,
            "INSERT INTO ren_p_new VALUES ($1, $2)",
            &[Value::Int4(2), Value::Int4(20)],
        )
        .expect_err("params INSERT into in-txn renamed table must be refused with 0A000");
    assert_eq!(sqlstate_for_error(&err), "0A000", "{err}");
    db.rollback_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    let rows = db.query("SELECT id, v FROM ren_p ORDER BY id", &[]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values, vec![Value::Int4(1), Value::Int4(10)]);
}
