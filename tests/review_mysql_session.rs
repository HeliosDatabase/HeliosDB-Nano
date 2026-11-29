//! Review cases for the MySQL session work: `foreign_key_checks = 0` on every
//! statement kind a dump restore or a migration sends, `autocommit = 0` around
//! failed statements, batches and disconnects, user variables that carry a
//! backslash through an expression, `sql_select_limit` under a derived table,
//! and the fast login path after a role loses `LOGIN`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

mod mysql_wire_client;

use mysql_wire_client::*;
use std::sync::Arc;
use std::time::Duration;

const COM_STMT_PREPARE: u8 = 0x16;
const COM_STMT_EXECUTE: u8 = 0x17;
const MYSQL_TYPE_LONGLONG: u8 = 0x08;

fn in_trans(status: u16) -> bool {
    status & SERVER_STATUS_IN_TRANS != 0
}

async fn fk_tables(c: &mut Client<tokio::io::DuplexStream>, on_delete: &str) {
    c.ok("CREATE TABLE rv_parent (id INT PRIMARY KEY)").await;
    c.ok(&format!(
        "CREATE TABLE rv_child (id INT PRIMARY KEY, parent_id INT, \
         FOREIGN KEY (parent_id) REFERENCES rv_parent (id){on_delete})"
    ))
    .await;
    c.ok("INSERT INTO rv_parent VALUES (1)").await;
    c.ok("INSERT INTO rv_child VALUES (10, 1)").await;
}

/// Prepare `sql` and run it once with `params` bound as BIGINT; the first
/// answer packet.
async fn prepare_and_execute(c: &mut Client<tokio::io::DuplexStream>, sql: &str, params: &[i64]) -> Vec<u8> {
    let mut prepare = vec![COM_STMT_PREPARE];
    prepare.extend_from_slice(sql.as_bytes());
    c.write_packet(0, &prepare).await;
    let prepared = c.read_packet().await;
    assert_eq!(prepared[0], 0x00, "COM_STMT_PREPARE of `{sql}`: {prepared:?}");
    let statement_id = [prepared[1], prepared[2], prepared[3], prepared[4]];
    let num_columns = u16::from_le_bytes([prepared[5], prepared[6]]);
    let num_params = u16::from_le_bytes([prepared[7], prepared[8]]);
    assert_eq!(usize::from(num_params), params.len(), "parameters of `{sql}`");
    if num_params > 0 {
        for _ in 0..num_params {
            let _ = c.read_packet().await;
        }
        assert_eq!(c.read_packet().await[0], 0xFE, "EOF after the parameter definitions");
    }
    if num_columns > 0 {
        for _ in 0..num_columns {
            let _ = c.read_packet().await;
        }
        assert_eq!(c.read_packet().await[0], 0xFE, "EOF after the column definitions");
    }
    let mut execute = vec![COM_STMT_EXECUTE];
    execute.extend_from_slice(&statement_id);
    execute.push(0); // no cursor
    execute.extend_from_slice(&1u32.to_le_bytes());
    if !params.is_empty() {
        execute.extend_from_slice(&vec![0u8; params.len().div_ceil(8)]); // no NULLs
        execute.push(1); // types follow
        for _ in params {
            execute.push(MYSQL_TYPE_LONGLONG);
            execute.push(0);
        }
        for value in params {
            execute.extend_from_slice(&value.to_le_bytes());
        }
    }
    c.write_packet(0, &execute).await;
    c.read_packet().await
}

// ---------------------------------------------------------------------------
// foreign_key_checks = 0 beyond a plain INSERT
// ---------------------------------------------------------------------------

/// MySQL: with the checks off, a child row may be pointed at a parent that
/// does not exist.
// REVIEW: fails, see report (UPDATE still checks the foreign key, error 1452).
#[tokio::test]
async fn fk_off_update_of_a_child_to_a_missing_parent_is_accepted() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c, "").await;
    c.ok("SET foreign_key_checks = 0").await;
    let answer = c.query("UPDATE rv_child SET parent_id = 999 WHERE id = 10").await;
    assert!(answer.is_ok(), "UPDATE of the child with the checks off: {answer:?}");
    assert_eq!(c.scalar("SELECT parent_id FROM rv_child WHERE id = 10").await, "999");
}

/// MySQL: with the checks off, a referenced parent row may be deleted, and no
/// referential action runs (the child row stays).
#[tokio::test]
async fn fk_off_delete_of_a_referenced_parent_neither_refuses_nor_cascades() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c, " ON DELETE CASCADE").await;
    c.ok("SET foreign_key_checks = 0").await;
    let answer = c.query("DELETE FROM rv_parent WHERE id = 1").await;
    assert!(answer.is_ok(), "DELETE of the parent with the checks off: {answer:?}");
    assert_eq!(
        c.scalar("SELECT COUNT(*) FROM rv_child").await,
        "1",
        "no ON DELETE action runs while the checks are off"
    );
}

/// The RESTRICT form of the same: the delete is not refused.
#[tokio::test]
async fn fk_off_delete_of_a_restricted_parent_is_accepted() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c, "").await;
    c.ok("SET foreign_key_checks = 0").await;
    let answer = c.query("DELETE FROM rv_parent WHERE id = 1").await;
    assert!(
        answer.is_ok(),
        "DELETE of a referenced parent with the checks off: {answer:?}"
    );
}

/// `INSERT ... SELECT` of orphan rows: what a restore that copies tables does.
#[tokio::test]
async fn fk_off_insert_select_of_orphans_is_accepted() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c, "").await;
    c.ok("SET foreign_key_checks = 0").await;
    let answer = c.query("INSERT INTO rv_child SELECT 20, 777").await;
    assert!(answer.is_ok(), "INSERT ... SELECT with the checks off: {answer:?}");
}

/// mysqldump writes `DROP TABLE IF EXISTS` for every table, in name order,
/// with the checks off: a parent may be dropped before its child.
// REVIEW: fails, see report (refused with "cannot be dropped because some
// objects depend on it", and under error number 1452).
#[tokio::test]
async fn fk_off_drop_of_a_referenced_parent_table_is_accepted() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c, "").await;
    c.ok("SET foreign_key_checks = 0").await;
    let answer = c.query("DROP TABLE IF EXISTS rv_parent").await;
    assert!(
        answer.is_ok(),
        "DROP TABLE of a referenced parent with the checks off: {answer:?}"
    );
}

/// The binary protocol with a bound parameter (the params statement family).
#[tokio::test]
async fn fk_off_holds_for_a_prepared_insert_with_a_parameter() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c, "").await;
    let refused = prepare_and_execute(&mut c, "INSERT INTO rv_child VALUES (?, ?)", &[30, 555]).await;
    assert_eq!(
        refused[0], 0xFF,
        "checked by default on the binary protocol: {refused:?}"
    );
    c.ok("SET foreign_key_checks = 0").await;
    let accepted = prepare_and_execute(&mut c, "INSERT INTO rv_child VALUES (?, ?)", &[31, 556]).await;
    assert_eq!(
        accepted[0],
        0x00,
        "prepared INSERT with the checks off: {:?}",
        String::from_utf8_lossy(&accepted)
    );
}

// ---------------------------------------------------------------------------
// autocommit = 0
// ---------------------------------------------------------------------------

/// A failed statement does not end MySQL's transaction: the rows before and
/// after it are undone by the ROLLBACK, and the status flags keep saying so.
#[tokio::test]
async fn autocommit_off_survives_a_failed_statement_and_rollback_undoes_all() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    let mut other = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE rv_ac (id INT PRIMARY KEY)").await;
    c.ok("SET autocommit = 0").await;
    assert!(in_trans(c.ok("INSERT INTO rv_ac VALUES (1)").await));
    assert!(c.query("INSERT INTO rv_ac VALUES (1)").await.err_code().is_some());
    let status = c.ok("INSERT INTO rv_ac VALUES (3)").await;
    assert!(
        in_trans(status),
        "still in the transaction after the error: {status:#x}"
    );
    assert_eq!(other.scalar("SELECT COUNT(*) FROM rv_ac").await, "0");
    assert!(!in_trans(c.ok("ROLLBACK").await));
    assert_eq!(c.scalar("SELECT COUNT(*) FROM rv_ac").await, "0");
    assert_eq!(other.scalar("SELECT COUNT(*) FROM rv_ac").await, "0");
}

/// The implicit transaction ends with the connection: nothing is committed.
#[tokio::test]
async fn autocommit_off_uncommitted_rows_vanish_with_the_connection() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    let mut other = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE rv_gone (id INT PRIMARY KEY)").await;
    c.ok("SET autocommit = 0").await;
    c.ok("INSERT INTO rv_gone VALUES (1)").await;
    drop(c);
    let mut seen = String::new();
    for _ in 0..50 {
        seen = other.scalar("SELECT COUNT(*) FROM rv_gone").await;
        if seen == "0" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(seen, "0");
    // The table is not left locked by the dead session.
    assert_eq!(other.affected("INSERT INTO rv_gone VALUES (1)").await, 1);
}

/// `SET autocommit = 0` inside a batch takes effect for the rest of it.
#[tokio::test]
async fn autocommit_off_set_inside_a_batch_governs_the_batch() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS_MULTI).await;
    c.ok("CREATE TABLE rv_batch (id INT PRIMARY KEY)").await;
    let answers = c
        .query_all("SET autocommit = 0; INSERT INTO rv_batch VALUES (5); ROLLBACK")
        .await;
    assert_eq!(answers.len(), 3, "{answers:?}");
    assert!(answers.iter().all(Answer::is_ok), "{answers:?}");
    assert_eq!(c.scalar("SELECT COUNT(*) FROM rv_batch").await, "0");
}

/// After an explicit transaction ends, autocommit = 0 opens the next one; and
/// `SET autocommit = 1` commits what is open.
#[tokio::test]
async fn autocommit_off_reopens_after_commit_and_set_on_commits() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    let mut other = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE rv_re (id INT PRIMARY KEY)").await;
    c.ok("SET autocommit = 0").await;
    c.ok("START TRANSACTION").await;
    c.ok("INSERT INTO rv_re VALUES (1)").await;
    assert!(!in_trans(c.ok("COMMIT").await));
    assert!(in_trans(c.ok("INSERT INTO rv_re VALUES (2)").await));
    assert_eq!(other.scalar("SELECT COUNT(*) FROM rv_re").await, "1");
    let status = c.ok("SET autocommit = 1").await;
    assert!(!in_trans(status), "{status:#x}");
    assert_eq!(other.scalar("SELECT COUNT(*) FROM rv_re").await, "2");
}

// ---------------------------------------------------------------------------
// User variables carry their value through every route
// ---------------------------------------------------------------------------

/// A value with a backslash and a quote, read back directly, stored through
/// an INSERT, and carried through an expression in a later `SET`.
#[tokio::test]
async fn a_user_variable_keeps_backslashes_and_quotes_on_every_route() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE rv_uv (id INT PRIMARY KEY, v TEXT)").await;
    // `a\b` and `it's`.
    c.ok("SET @p = 'a\\\\b', @s = 'it''s'").await;
    assert_eq!(c.scalar("SELECT @p").await, "a\\b");
    assert_eq!(c.scalar("SELECT @s").await, "it's");
    c.ok("INSERT INTO rv_uv VALUES (1, @p), (2, @s)").await;
    assert_eq!(c.scalar("SELECT v FROM rv_uv WHERE id = 1").await, "a\\b");
    assert_eq!(c.scalar("SELECT v FROM rv_uv WHERE id = 2").await, "it's");
    c.ok("SET @q = CONCAT(@p, 'c')").await;
    assert_eq!(c.scalar("SELECT @q").await, "a\\bc");
    // `x\ny`: a backslash before a letter that IS a MySQL escape. A value
    // carried into an expression must not be read as `\n` (a line feed), in
    // a SET (the expression is translated) and in `:=` (it was already).
    c.ok("SET @n = 'x\\\\ny'").await;
    assert_eq!(c.scalar("SELECT @n").await, "x\\ny");
    c.ok("SET @m = CONCAT(@n, '')").await;
    assert_eq!(c.scalar("SELECT @m").await, "x\\ny");
    assert_eq!(c.scalar("SELECT @k := CONCAT(@n, '')").await, "x\\ny");
    assert_eq!(c.scalar("SELECT @k").await, "x\\ny");
}

// ---------------------------------------------------------------------------
// sql_select_limit
// ---------------------------------------------------------------------------

/// MySQL limits the rows of the outer SELECT; a LIMIT inside a derived table
/// is not the statement's own.
#[tokio::test]
async fn sql_select_limit_applies_to_a_select_whose_limit_is_inside_a_derived_table() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE rv_sl (id INT PRIMARY KEY)").await;
    c.ok("INSERT INTO rv_sl VALUES (1), (2), (3), (4), (5)").await;
    c.ok("SET sql_select_limit = 2").await;
    assert_eq!(c.rows("SELECT id FROM rv_sl ORDER BY id").await.len(), 2);
    assert_eq!(
        c.rows("SELECT id FROM rv_sl ORDER BY id LIMIT 4").await.len(),
        4,
        "the statement's own LIMIT wins"
    );
    // REVIEW: fails, see report. Any word LIMIT anywhere switches the
    // session limit off: 4 rows come back instead of 2.
    assert_eq!(
        c.rows("SELECT s.id FROM (SELECT id FROM rv_sl ORDER BY id LIMIT 4) AS s")
            .await
            .len(),
        2,
        "the outer SELECT has no LIMIT of its own"
    );
}

// ---------------------------------------------------------------------------
// The fast login path and LOGIN
// ---------------------------------------------------------------------------

/// A role that loses LOGIN (or whose VALID UNTIL passes) is not let in from
/// the cached scramble.
#[tokio::test]
async fn the_fast_path_ends_when_the_role_loses_login() {
    let db = test_db();
    let auth = scram_auth(&[("admin", "admin-secret")]);
    db.execute("CREATE ROLE rv_app LOGIN PASSWORD 'one'").unwrap();
    db.execute("CREATE ROLE rv_exp LOGIN PASSWORD 'two'").unwrap();
    for (user, password) in [("rv_app", "one"), ("rv_exp", "two")] {
        let mut c = open(&db, Some(Arc::clone(&auth)), true).await;
        assert_eq!(
            c.login_sha2(CAPS, user, password, FullAuth::Cleartext).await,
            Login::Accepted { fast: false }
        );
        let mut c = open(&db, Some(Arc::clone(&auth)), true).await;
        assert_eq!(
            c.login_sha2(CAPS, user, password, FullAuth::Cleartext).await,
            Login::Accepted { fast: true },
            "cached for {user}"
        );
    }
    db.execute("ALTER ROLE rv_app NOLOGIN").unwrap();
    db.execute("ALTER ROLE rv_exp VALID UNTIL '2001-01-01'").unwrap();
    for (user, password) in [("rv_app", "one"), ("rv_exp", "two")] {
        let mut c = open(&db, Some(Arc::clone(&auth)), true).await;
        let login = c.login_sha2(CAPS, user, password, FullAuth::Cleartext).await;
        assert!(
            matches!(login, Login::Refused { code: 1045, .. }),
            "{user} after losing LOGIN: {login:?}"
        );
    }
}

/// KILL from an unprivileged account cannot reach another account's session,
/// and an unknown id is 1094.
#[tokio::test]
async fn kill_needs_ownership_and_a_live_id() {
    let db = test_db();
    let auth = scram_auth(&[("admin", "admin-secret")]);
    db.execute("CREATE ROLE rv_a LOGIN PASSWORD 'pa'").unwrap();
    db.execute("CREATE ROLE rv_b LOGIN PASSWORD 'pb'").unwrap();
    let mut a = open(&db, Some(Arc::clone(&auth)), true).await;
    assert!(a.login_sha2(CAPS, "rv_a", "pa", FullAuth::Cleartext).await.accepted());
    let mut b = open(&db, Some(Arc::clone(&auth)), true).await;
    assert!(b.login_sha2(CAPS, "rv_b", "pb", FullAuth::Cleartext).await.accepted());
    let b_id = b.scalar("SELECT CONNECTION_ID()").await;
    assert_eq!(a.err(&format!("KILL QUERY {b_id}")).await.0, 1095);
    assert_eq!(a.err(&format!("KILL {b_id}")).await.0, 1095);
    assert_eq!(a.err("KILL 2147480000").await.0, 1094);
    assert_eq!(b.scalar("SELECT 1").await, "1", "b is untouched");
}
