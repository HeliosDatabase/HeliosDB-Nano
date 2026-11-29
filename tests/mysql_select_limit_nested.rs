//! `sql_select_limit` reads only the LIMIT of the outermost SELECT: one inside
//! a derived table, a subquery or a CTE is not the statement's own. A
//! parenthesised query answers with rows.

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
// sql_select_limit
// ---------------------------------------------------------------------------

async fn limit_table(c: &mut Conn) {
    c.ok("CREATE TABLE sl_t (id INT PRIMARY KEY)").await;
    c.ok("INSERT INTO sl_t VALUES (1), (2), (3), (4), (5)").await;
    c.ok("SET sql_select_limit = 2").await;
}

#[tokio::test]
async fn sql_select_limit_ignores_a_limit_inside_parentheses() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    limit_table(&mut c).await;
    for sql in [
        "SELECT s.id FROM (SELECT id FROM sl_t ORDER BY id LIMIT 4) AS s",
        "SELECT id FROM sl_t WHERE id IN (SELECT id FROM sl_t ORDER BY id LIMIT 4) ORDER BY id",
        "SELECT id FROM sl_t WHERE id <= (SELECT id FROM sl_t ORDER BY id LIMIT 1 OFFSET 3) ORDER BY id",
        "WITH w AS (SELECT id FROM sl_t ORDER BY id LIMIT 4) SELECT id FROM w ORDER BY id",
        "(SELECT id FROM sl_t ORDER BY id LIMIT 3) UNION ALL (SELECT id FROM sl_t ORDER BY id LIMIT 3)",
    ] {
        assert_eq!(c.rows(sql).await.len(), 2, "the session limit applies to: {sql}");
    }
}

#[tokio::test]
async fn sql_select_limit_yields_to_the_outermost_limit() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    limit_table(&mut c).await;
    for (sql, rows) in [
        ("SELECT id FROM sl_t ORDER BY id LIMIT 4", 4),
        (
            "SELECT s.id FROM (SELECT id FROM sl_t ORDER BY id LIMIT 4) AS s ORDER BY s.id LIMIT 3",
            3,
        ),
        (
            "WITH w AS (SELECT id FROM sl_t) SELECT id FROM w ORDER BY id LIMIT 5",
            5,
        ),
        (
            "SELECT id FROM sl_t UNION ALL SELECT id FROM sl_t ORDER BY id LIMIT 4",
            4,
        ),
    ] {
        assert_eq!(c.rows(sql).await.len(), rows, "the statement's own LIMIT wins: {sql}");
    }
    // Limited without its own LIMIT, through a CTE.
    assert_eq!(
        c.rows("WITH w AS (SELECT id FROM sl_t) SELECT id FROM w ORDER BY id")
            .await
            .len(),
        2
    );
}

#[tokio::test]
async fn sql_select_limit_applies_to_a_prepared_select_with_a_derived_limit() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    limit_table(&mut c).await;
    let first = prepare_and_execute(
        &mut c,
        "SELECT s.id FROM (SELECT id FROM sl_t WHERE id > ? ORDER BY id LIMIT 4) AS s ORDER BY s.id",
        &[0],
    )
    .await;
    // The first packet of a result set is the column count; rows follow the
    // column definitions and an EOF. Count the row packets up to the last EOF.
    assert_eq!(first[0], 1, "one column");
    let _ = c.read_packet().await; // column definition
    let _ = c.read_packet().await; // EOF
    let mut rows = 0;
    loop {
        let packet = c.read_packet().await;
        if packet[0] == 0xFE && packet.len() < 9 {
            break;
        }
        rows += 1;
    }
    assert_eq!(rows, 2);
}
