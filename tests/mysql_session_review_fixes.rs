//! After the review of the MySQL session work: `foreign_key_checks = 0` holds
//! for UPDATE (text and prepared) and for DROP TABLE, other sessions stay
//! checked, and a refused DROP has MySQL's own error number.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

mod mysql_wire_client;

use mysql_wire_client::*;

const COM_STMT_PREPARE: u8 = 0x16;
const COM_STMT_EXECUTE: u8 = 0x17;
const MYSQL_TYPE_LONGLONG: u8 = 0x08;

type Conn = Client<tokio::io::DuplexStream>;

async fn fk_tables(c: &mut Conn) {
    c.ok("CREATE TABLE fx_parent (id INT PRIMARY KEY)").await;
    c.ok("CREATE TABLE fx_child (id INT PRIMARY KEY, parent_id INT, \
          FOREIGN KEY (parent_id) REFERENCES fx_parent (id))")
        .await;
    c.ok("INSERT INTO fx_parent VALUES (1), (2)").await;
    c.ok("INSERT INTO fx_child VALUES (10, 1)").await;
}

/// Prepare `sql`, run it once with `params` bound as BIGINT; the first answer packet.
async fn prepare_and_execute(c: &mut Conn, sql: &str, params: &[i64]) -> Vec<u8> {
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
        assert_eq!(c.read_packet().await[0], 0xFE);
    }
    if num_columns > 0 {
        for _ in 0..num_columns {
            let _ = c.read_packet().await;
        }
        assert_eq!(c.read_packet().await[0], 0xFE);
    }
    let mut execute = vec![COM_STMT_EXECUTE];
    execute.extend_from_slice(&statement_id);
    execute.push(0);
    execute.extend_from_slice(&1u32.to_le_bytes());
    if !params.is_empty() {
        execute.extend_from_slice(&vec![0u8; params.len().div_ceil(8)]);
        execute.push(1);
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
// foreign_key_checks = 0: UPDATE
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fk_off_update_of_a_child_is_accepted_and_only_for_this_session() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    let mut other = trust_session(&db, CAPS).await;
    fk_tables(&mut c).await;

    let (code, _) = c.err("UPDATE fx_child SET parent_id = 999 WHERE id = 10").await;
    assert_eq!(code, 1452, "checked by default");

    c.ok("SET foreign_key_checks = 0").await;
    c.ok("UPDATE fx_child SET parent_id = 999 WHERE id = 10").await;
    assert_eq!(c.scalar("SELECT parent_id FROM fx_child WHERE id = 10").await, "999");
    // Another session is held to the checks meanwhile.
    let (code, _) = other.err("UPDATE fx_child SET parent_id = 998 WHERE id = 10").await;
    assert_eq!(code, 1452, "the setting is this session's");

    // Turned back on, the session is checked again.
    c.ok("SET foreign_key_checks = 1").await;
    let (code, _) = c.err("UPDATE fx_child SET parent_id = 997 WHERE id = 10").await;
    assert_eq!(code, 1452, "checks back on");
}

#[tokio::test]
async fn fk_off_update_of_a_parent_key_neither_refuses_nor_cascades() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c).await;
    let _ = c.err("UPDATE fx_parent SET id = 50 WHERE id = 1").await;
    c.ok("SET foreign_key_checks = 0").await;
    c.ok("UPDATE fx_parent SET id = 50 WHERE id = 1").await;
    assert_eq!(c.scalar("SELECT parent_id FROM fx_child WHERE id = 10").await, "1");
}

#[tokio::test]
async fn fk_off_update_holds_for_a_prepared_update_with_parameters() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c).await;
    let refused = prepare_and_execute(&mut c, "UPDATE fx_child SET parent_id = ? WHERE id = ?", &[999, 10]).await;
    assert_eq!(refused[0], 0xFF, "checked by default: {refused:?}");
    c.ok("SET foreign_key_checks = 0").await;
    let accepted = prepare_and_execute(&mut c, "UPDATE fx_child SET parent_id = ? WHERE id = ?", &[999, 10]).await;
    assert_eq!(
        accepted[0],
        0x00,
        "prepared UPDATE with the checks off: {:?}",
        String::from_utf8_lossy(&accepted)
    );
    assert_eq!(c.scalar("SELECT parent_id FROM fx_child WHERE id = 10").await, "999");
}

#[tokio::test]
async fn fk_off_update_inside_a_transaction_commits() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c).await;
    c.ok("SET foreign_key_checks = 0").await;
    c.ok("SET autocommit = 0").await;
    c.ok("UPDATE fx_child SET parent_id = 999 WHERE id = 10").await;
    c.ok("COMMIT").await;
    let mut other = trust_session(&db, CAPS).await;
    assert_eq!(
        other.scalar("SELECT parent_id FROM fx_child WHERE id = 10").await,
        "999"
    );
}

// ---------------------------------------------------------------------------
// foreign_key_checks = 0: DROP TABLE
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_refused_drop_of_a_referenced_parent_is_error_3730() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c).await;
    let (code, message) = c.err("DROP TABLE fx_parent").await;
    assert_eq!(
        code, 3730,
        "ER_FK_CANNOT_DROP_PARENT, not the row-level 1452: {message}"
    );
    assert_eq!(
        c.scalar("SELECT COUNT(*) FROM fx_parent").await,
        "2",
        "nothing was dropped"
    );
}

#[tokio::test]
async fn fk_off_drop_of_a_referenced_parent_works_for_this_session_only() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    let mut other = trust_session(&db, CAPS).await;
    fk_tables(&mut c).await;
    c.ok("CREATE TABLE fx_other (id INT PRIMARY KEY)").await;
    c.ok("CREATE TABLE fx_other_child (id INT PRIMARY KEY, o INT, FOREIGN KEY (o) REFERENCES fx_other (id))")
        .await;

    c.ok("SET foreign_key_checks = 0").await;
    c.ok("DROP TABLE IF EXISTS fx_parent").await;
    let (code, _) = c.err("SELECT * FROM fx_parent").await;
    assert_eq!(code, 1146, "the parent is gone");
    // The child and its rows stay.
    assert_eq!(c.scalar("SELECT COUNT(*) FROM fx_child").await, "1");

    // Another session is still refused for a referenced table.
    let (code, _) = other.err("DROP TABLE fx_other").await;
    assert_eq!(code, 3730);

    // What a dump restore does next: the tables come back and rows load.
    c.ok("DROP TABLE IF EXISTS fx_child").await;
    c.ok("CREATE TABLE fx_parent (id INT PRIMARY KEY)").await;
    c.ok("CREATE TABLE fx_child (id INT PRIMARY KEY, parent_id INT, \
          FOREIGN KEY (parent_id) REFERENCES fx_parent (id))")
        .await;
    c.ok("INSERT INTO fx_child VALUES (1, 5)").await;
    c.ok("INSERT INTO fx_parent VALUES (5)").await;
    c.ok("SET foreign_key_checks = 1").await;
    let (code, _) = c.err("INSERT INTO fx_child VALUES (2, 6)").await;
    assert_eq!(code, 1452, "the recreated child is checked again");
}
