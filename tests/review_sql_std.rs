#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Review cases for MERGE INTO, SQL cursors and PL/pgSQL bare names: inputs
//! the package's own tests do not reach.

use heliosdb_nano::{EmbeddedDatabase, Error, Value};

fn db() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().expect("in-memory database");
    db.execute("CREATE TABLE acct (id INT PRIMARY KEY, owner TEXT, balance INT)")
        .unwrap();
    db.execute("INSERT INTO acct VALUES (1, 'ann', 100), (2, 'bob', 50), (3, 'cy', 0)")
        .unwrap();
    db
}

fn int(v: &Value) -> i64 {
    match v {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        other => panic!("not an integer: {other:?}"),
    }
}

fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => "NULL".to_string(),
        other => int(other).to_string(),
    }
}

fn sqlstate(e: &Error) -> String {
    e.raised_sqlstate().unwrap_or("-").to_string()
}

fn sorted(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    let mut out: Vec<String> = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| r.values.iter().map(text).collect::<Vec<_>>().join(":"))
        .collect();
    out.sort();
    out
}

/// What a scalar function call answers: its value, or its error.
fn call(db: &EmbeddedDatabase, sql: &str) -> std::result::Result<i64, Error> {
    db.query(sql, &[]).map(|rows| int(&rows[0].values[0]))
}

// ---------------------------------------------------------------------------
// PL/pgSQL: a name that is a variable and a column of a relation the
// statement reads. PostgreSQL raises 42702; reading the variable instead of
// the column is a silent wrong answer.
// ---------------------------------------------------------------------------

/// `information_schema.columns` lists base tables only: the binder asks a
/// view for its columns by reading it (`LIMIT 0`).
#[test]
fn a_variable_named_like_a_view_column_is_not_taken_for_the_column() {
    let db = db();
    db.execute("CREATE VIEW acct_v AS SELECT id, balance FROM acct")
        .unwrap();
    db.execute(
        "CREATE FUNCTION view_total() RETURNS INT LANGUAGE plpgsql AS $$ \
         DECLARE balance INT := 1000; total INT; \
         BEGIN SELECT sum(balance) INTO total FROM acct_v; RETURN total; END $$",
    )
    .unwrap();
    match call(&db, "SELECT view_total()") {
        // PostgreSQL's answer.
        Err(e) => assert_eq!(sqlstate(&e), "42702", "{e}"),
        // Column-first would be 150; 3000 is the variable read three times.
        Ok(v) => assert_eq!(v, 150, "the variable replaced the view's column"),
    }
}

/// A CTE's column list (`WITH c(n) AS …`) is among the names the binder
/// treats as columns.
#[test]
fn a_variable_named_like_a_cte_column_is_not_taken_for_the_column() {
    let db = db();
    db.execute(
        "CREATE FUNCTION cte_total() RETURNS INT LANGUAGE plpgsql AS $$ \
         DECLARE n INT := 1000; total INT; \
         BEGIN WITH c(n) AS (SELECT balance FROM acct) SELECT sum(n) INTO total FROM c; RETURN total; END $$",
    )
    .unwrap();
    match call(&db, "SELECT cte_total()") {
        Err(e) => assert_eq!(sqlstate(&e), "42702", "{e}"),
        Ok(v) => assert_eq!(v, 150, "the variable replaced the CTE's column"),
    }
}

/// Control for the case above: the same body with a variable that names no
/// column. A `WITH … SELECT … INTO` fills its target (PostgreSQL).
#[test]
fn a_with_select_into_fills_its_target() {
    let db = db();
    db.execute(
        "CREATE FUNCTION cte_total_control() RETURNS INT LANGUAGE plpgsql AS $$ \
         DECLARE m INT := 1000; total INT; \
         BEGIN WITH c(n) AS (SELECT balance FROM acct) SELECT sum(n) INTO total FROM c; RETURN total; END $$",
    )
    .unwrap();
    let got = db.query("SELECT cte_total_control()", &[]).unwrap();
    let made_a_table = db.query("SELECT count(*) FROM total", &[]).is_ok();
    assert!(
        !made_a_table,
        "WITH … SELECT … INTO created a table named after the variable"
    );
    assert_ne!(
        got[0].values[0],
        Value::Null,
        "WITH … SELECT … INTO left its target unset"
    );
    assert_eq!(int(&got[0].values[0]), 150);
}

#[test]
fn a_variable_named_like_a_temp_table_column_is_not_taken_for_the_column() {
    let db = db();
    db.execute("CREATE TEMP TABLE scratch (qty INT)").unwrap();
    db.execute("INSERT INTO scratch VALUES (1), (2)").unwrap();
    db.execute(
        "CREATE FUNCTION temp_total() RETURNS INT LANGUAGE plpgsql AS $$ \
         DECLARE qty INT := 1000; total INT; \
         BEGIN SELECT sum(qty) INTO total FROM scratch; RETURN total; END $$",
    )
    .unwrap();
    match call(&db, "SELECT temp_total()") {
        Err(e) => assert_eq!(sqlstate(&e), "42702", "{e}"),
        Ok(v) => assert_eq!(v, 3, "the variable replaced the temp table's column"),
    }
}

/// The target of `UPDATE … SET` is a column, never a variable, also when a
/// variable has its name (PostgreSQL accepts this body).
#[test]
fn an_update_set_target_is_never_a_variable() {
    let db = db();
    db.execute(
        "CREATE PROCEDURE set_owner(k INT, who TEXT) LANGUAGE plpgsql AS $$ \
         DECLARE owner TEXT := 'ignored'; \
         BEGIN UPDATE acct SET owner = who WHERE acct.id = k; END $$",
    )
    .unwrap();
    db.execute("CALL set_owner(2, 'zed')").unwrap();
    assert_eq!(sorted(&db, "SELECT id, owner FROM acct"), ["1:ann", "2:zed", "3:cy"]);
}

// ---------------------------------------------------------------------------
// MERGE: each action is one UPDATE/DELETE of one row id; on a table without a
// primary key only the row gate keeps it to that row.
// ---------------------------------------------------------------------------

fn no_pk() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().expect("in-memory database");
    db.execute("CREATE TABLE t (id INT, val TEXT)").unwrap();
    db.execute("CREATE TABLE s (id INT, val TEXT)").unwrap();
    db.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")
        .unwrap();
    db.execute("INSERT INTO s VALUES (2, 'B'), (5, 'E')").unwrap();
    db
}

#[test]
fn a_merge_delete_without_a_primary_key_leaves_every_other_row() {
    let db = no_pk();
    let n = db
        .execute("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE")
        .unwrap();
    assert_eq!(n, 1);
    assert_eq!(sorted(&db, "SELECT id, val FROM t"), ["1:a", "3:c", "4:d"]);

    // Params family, inside a block.
    let db = no_pk();
    db.begin().unwrap();
    let n = db
        .execute_params(
            "MERGE INTO t USING s ON t.id = s.id AND s.val = $1 \
             WHEN MATCHED THEN UPDATE SET val = $2 \
             WHEN NOT MATCHED BY SOURCE AND t.id = 4 THEN DELETE",
            &[Value::String("B".into()), Value::String("x".into())],
        )
        .unwrap();
    assert_eq!(n, 2);
    db.commit().unwrap();
    assert_eq!(sorted(&db, "SELECT id, val FROM t"), ["1:a", "2:x", "3:c"]);
}

#[test]
fn a_merge_on_a_branch_without_a_primary_key_changes_one_row() {
    let db = no_pk();
    db.execute("CREATE BRANCH rb FROM main AS OF NOW").unwrap();
    db.execute("USE BRANCH rb").unwrap();
    let n = db
        .execute("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET val = s.val")
        .unwrap();
    assert_eq!(n, 1);
    assert_eq!(sorted(&db, "SELECT id, val FROM t"), ["1:a", "2:B", "3:c", "4:d"]);
    let n = db
        .execute("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE")
        .unwrap();
    assert_eq!(n, 1);
    assert_eq!(sorted(&db, "SELECT id, val FROM t"), ["1:a", "3:c", "4:d"]);
    db.execute("USE BRANCH main").unwrap();
    assert_eq!(sorted(&db, "SELECT id, val FROM t"), ["1:a", "2:b", "3:c", "4:d"]);
}

#[test]
fn a_merge_in_a_transaction_handle_is_undone_by_its_rollback() {
    let db = no_pk();
    let tx = db.begin_transaction().unwrap();
    let n = tx
        .execute(
            "MERGE INTO t USING s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET val = s.val \
             WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.val)",
        )
        .unwrap();
    assert_eq!(n, 2);
    tx.rollback().unwrap();
    assert_eq!(sorted(&db, "SELECT id, val FROM t"), ["1:a", "2:b", "3:c", "4:d"]);
}

/// SQL `PREPARE` of a MERGE: it runs as MERGE or is refused, never something else.
#[test]
fn a_prepared_merge_runs_as_merge_or_is_refused() {
    let db = no_pk();
    let prepared = db.execute(
        "PREPARE pm AS MERGE INTO t USING s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET val = s.val \
         WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.val)",
    );
    if prepared.is_err() {
        assert_eq!(sorted(&db, "SELECT id, val FROM t"), ["1:a", "2:b", "3:c", "4:d"]);
        return;
    }
    match db.execute("EXECUTE pm") {
        Ok(n) => {
            assert_eq!(n, 2);
            assert_eq!(
                sorted(&db, "SELECT id, val FROM t"),
                ["1:a", "2:B", "3:c", "4:d", "5:E"]
            );
        }
        Err(_) => assert_eq!(sorted(&db, "SELECT id, val FROM t"), ["1:a", "2:b", "3:c", "4:d"]),
    }
}

/// A MERGE's matching under a mixed-type ON: a numeric source key against an
/// integer target column falls back to row-by-row comparison.
#[test]
fn a_merge_key_of_another_numeric_family_still_matches() {
    let db = no_pk();
    let n = db
        .execute(
            "MERGE INTO t USING (SELECT 2.0 AS id, 'two' AS val) AS q ON t.id = q.id \
             WHEN MATCHED THEN UPDATE SET val = q.val \
             WHEN NOT MATCHED THEN INSERT VALUES (99, 'wrong')",
        )
        .unwrap();
    assert_eq!(n, 1);
    assert_eq!(sorted(&db, "SELECT id, val FROM t"), ["1:a", "2:two", "3:c", "4:d"]);
}

// ---------------------------------------------------------------------------
// Cursors.
// ---------------------------------------------------------------------------

/// A failed DECLARE in a block aborts the block (PostgreSQL), and a cursor of
/// that block is gone after its ROLLBACK.
#[test]
fn a_refused_declare_aborts_the_block_and_rollback_clears_it() {
    let db = db();
    db.begin().unwrap();
    db.execute("DECLARE c CURSOR FOR SELECT id FROM acct ORDER BY id")
        .unwrap();
    let err = db.execute("DECLARE c CURSOR FOR SELECT 1").unwrap_err();
    assert_eq!(sqlstate(&err), "42P03", "{err}");
    assert!(db.query("FETCH c", &[]).is_err(), "the block is aborted");
    db.rollback().unwrap();
    assert_eq!(db.open_cursor_count(), 0);
    assert_eq!(sqlstate(&db.query("FETCH c", &[]).unwrap_err()), "34000");
}

#[test]
fn merge_into_enforces_privileges_and_rls() {
    use heliosdb_nano::session::IsolationLevel;

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE alice LOGIN").unwrap();
    db.execute("CREATE ROLE bob LOGIN").unwrap();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, owner TEXT, qty INT)")
        .unwrap();
    db.execute("INSERT INTO items VALUES (1, 'alice', 10), (2, 'bob', 20)")
        .unwrap();

    let alice = db.create_session("alice", IsolationLevel::ReadCommitted).unwrap();

    // Without grants, MERGE is refused even when zero source rows match.
    let err = db
        .execute_for_session(
            alice,
            "MERGE INTO items USING (SELECT 1 AS id WHERE false) s ON items.id = s.id \
             WHEN MATCHED THEN DELETE",
        )
        .unwrap_err();
    assert!(err.to_string().contains("permission denied"), "{err}");

    db.execute("GRANT SELECT, INSERT, UPDATE ON items TO alice").unwrap();
    // DELETE action still refused without DELETE privilege.
    let err = db
        .execute_for_session(
            alice,
            "MERGE INTO items USING (SELECT 1 AS id WHERE false) s ON items.id = s.id \
             WHEN MATCHED THEN DELETE",
        )
        .unwrap_err();
    assert!(err.to_string().contains("permission denied"), "{err}");

    // Enable RLS: alice may only see and write her own rows.
    db.execute("ALTER TABLE items ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute(
        "CREATE POLICY own_items ON items FOR ALL TO alice USING (owner = 'alice') WITH CHECK (owner = 'alice')",
    )
    .unwrap();

    // Updating alice's own row succeeds; bob's row (id = 2) is invisible to alice.
    let n = db
        .execute_for_session(
            alice,
            "MERGE INTO items USING (SELECT 1 AS id, 99 AS qty) s ON items.id = s.id \
             WHEN MATCHED THEN UPDATE SET qty = s.qty",
        )
        .unwrap();
    assert_eq!(n, 1);

    // Inserting a row owned by bob violates WITH CHECK.
    let err = db
        .execute_for_session(
            alice,
            "MERGE INTO items USING (SELECT 3 AS id, 'bob' AS owner, 5 AS qty) s ON items.id = s.id \
             WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.owner, s.qty)",
        )
        .unwrap_err();
    assert!(err.to_string().contains("row-level security"), "{err}");
}

#[test]
fn cursor_fetch_refuses_after_set_role() {
    use heliosdb_nano::session::IsolationLevel;

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE lead LOGIN").unwrap();
    db.execute("CREATE ROLE deputy NOLOGIN").unwrap();
    db.execute("GRANT deputy TO lead").unwrap();
    db.execute("CREATE TABLE secret (id INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO secret VALUES (1)").unwrap();
    db.execute("GRANT SELECT ON secret TO lead").unwrap();

    let s = db.create_session("lead", IsolationLevel::ReadCommitted).unwrap();
    db.execute_for_session(s, "BEGIN").unwrap();
    db.execute_for_session(s, "DECLARE c CURSOR WITH HOLD FOR SELECT id FROM secret")
        .unwrap();
    db.execute_for_session(s, "COMMIT").unwrap();

    db.execute_for_session(s, "SET ROLE deputy").unwrap();
    let err = db.query_params_for_session(s, "FETCH c", &[]).unwrap_err();
    assert!(
        err.to_string().contains("cursor")
            || err.to_string().contains("permission")
            || err.to_string().contains("identity"),
        "{err}"
    );
}
