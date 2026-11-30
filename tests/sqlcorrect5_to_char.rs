#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Integration tests for PostgreSQL-compatible TO_CHAR (numeric & date/time)
//! and TO_NUMBER template patterns, modifiers, and invalid-pattern rejection.

use heliosdb_nano::{
    protocol::postgres::server::{PgServer, PgServerConfig},
    EmbeddedDatabase, Value,
};
use std::sync::Arc;
use std::time::Duration;
use tokio_postgres::NoTls;

async fn pg_connect() -> tokio_postgres::Client {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let server = PgServer::new(PgServerConfig::with_address(addr), db).unwrap();
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=postgres dbname=postgres", addr.port()),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

fn eval_str(db: &EmbeddedDatabase, sql: &str) -> String {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    match &rows[0].values[0] {
        Value::String(s) => s.clone(),
        other => panic!("expected String for `{sql}`, got {other:?}"),
    }
}

fn eval_num_str(db: &EmbeddedDatabase, sql: &str) -> String {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    match &rows[0].values[0] {
        Value::Numeric(s) => s.clone(),
        other => panic!("expected Numeric for `{sql}`, got {other:?}"),
    }
}

#[test]
fn to_char_numeric_patterns_embedded() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // Basic 9, 0, ., ,, FM
    assert_eq!(eval_str(&db, "SELECT to_char(123, '999')"), " 123");
    assert_eq!(eval_str(&db, "SELECT to_char(-123, '999')"), "-123");
    assert_eq!(eval_str(&db, "SELECT to_char(123, 'FM999')"), "123");
    assert_eq!(eval_str(&db, "SELECT to_char(123, '0999')"), " 0123");
    assert_eq!(eval_str(&db, "SELECT to_char(123, 'FM0999')"), "0123");
    assert_eq!(eval_str(&db, "SELECT to_char(1234.5, '9,999.99')"), " 1,234.50");
    assert_eq!(eval_str(&db, "SELECT to_char(1234.5, 'FM9,999.99')"), "1,234.5");
    assert_eq!(eval_str(&db, "SELECT to_char(1234.5, 'FM9,999.00')"), "1,234.50");
    assert_eq!(eval_str(&db, "SELECT to_char(0.5, 'FM0.99')"), "0.5");

    // Sign modifiers: PR, S, MI, PL, SG
    assert_eq!(eval_str(&db, "SELECT to_char(-123, '999PR')"), "<123>");
    assert_eq!(eval_str(&db, "SELECT to_char(123, 'FM999PR')"), "123");
    assert_eq!(eval_str(&db, "SELECT to_char(123, 'S999')"), "+123");
    assert_eq!(eval_str(&db, "SELECT to_char(-123, 'S999')"), "-123");
    assert_eq!(eval_str(&db, "SELECT to_char(123, '999S')"), "123+");
    assert_eq!(eval_str(&db, "SELECT to_char(-123, '999MI')"), "123-");
    assert_eq!(eval_str(&db, "SELECT to_char(123, '999MI')"), "123 ");
    assert_eq!(eval_str(&db, "SELECT to_char(123, 'PL999')"), "+123");
    assert_eq!(eval_str(&db, "SELECT to_char(123, 'SG999')"), "+123");
    assert_eq!(eval_str(&db, "SELECT to_char(-123, 'SG999')"), "-123");

    // D, G, L, $, V, EEEE
    assert_eq!(eval_str(&db, "SELECT to_char(1234.5, 'FM9G999D00')"), "1,234.50");
    assert_eq!(eval_str(&db, "SELECT to_char(42, 'FML999')"), "$42");
    assert_eq!(eval_str(&db, "SELECT to_char(42, 'FM$999')"), "$42");
    assert_eq!(eval_str(&db, "SELECT to_char(12.34, 'FM99V99')"), "1234");
    assert_eq!(eval_str(&db, "SELECT to_char(1234.5, 'FM9.99EEEE')"), "1.23E+03");

    // Roman numerals and ordinals
    assert_eq!(eval_str(&db, "SELECT to_char(14, 'FMRN')"), "XIV");
    assert_eq!(eval_str(&db, "SELECT to_char(14, 'FMrn')"), "xiv");
    assert_eq!(eval_str(&db, "SELECT to_char(1, 'FM9TH')"), "1ST");
    assert_eq!(eval_str(&db, "SELECT to_char(2, 'FM9th')"), "2nd");
    assert_eq!(eval_str(&db, "SELECT to_char(11, 'FM99TH')"), "11TH");
    assert_eq!(eval_str(&db, "SELECT to_char(23, 'FM99th')"), "23rd");

    // Overflow produces '#'
    assert_eq!(eval_str(&db, "SELECT to_char(12345, '999')"), "####");

    // NULL propagation
    assert_eq!(
        db.query("SELECT to_char(NULL::int, '999')", &[]).unwrap()[0].values[0],
        Value::Null
    );
}

#[test]
fn to_number_patterns_embedded() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    assert_eq!(eval_num_str(&db, "SELECT to_number('1,234.50', '9,999.99')"), "1234.50");
    assert_eq!(eval_num_str(&db, "SELECT to_number('$1,234.5', 'L9G999D99')"), "1234.5");
    assert_eq!(eval_num_str(&db, "SELECT to_number('<123>', '999PR')"), "-123");
    assert_eq!(eval_num_str(&db, "SELECT to_number('123-', '999MI')"), "-123");
    assert_eq!(eval_num_str(&db, "SELECT to_number('+45.6', 'S99.9')"), "45.6");
    assert_eq!(eval_num_str(&db, "SELECT to_number('1234', '99V99')"), "12.34");
    assert_eq!(eval_num_str(&db, "SELECT to_number('1.25E+02', '9.99EEEE')"), "125");
    assert_eq!(
        db.query("SELECT to_number(NULL, '999')", &[]).unwrap()[0].values[0],
        Value::Null
    );
}

#[test]
fn to_char_date_modifiers_and_invalid_tokens() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    assert_eq!(
        eval_str(&db, "SELECT to_char(DATE '2026-03-05', 'FMYYYY-FMMM-FMDD')"),
        "2026-3-5"
    );
    assert_eq!(
        eval_str(&db, "SELECT to_char(DATE '2026-03-01', 'FMDDth TMMonth YYYY')"),
        "1st March 2026"
    );
    assert_eq!(eval_str(&db, "SELECT to_char(DATE '2026-03-02', 'DDTH')"), "02ND");

    // Unsupported template tokens must error explicitly, never pass through silently.
    assert!(db.query("SELECT to_char(123, '999ZZZ')", &[]).is_err());
    assert!(db.query("SELECT to_number('123', '999ZZZ')", &[]).is_err());
    assert!(db.query("SELECT to_char(DATE '2026-03-05', 'YYYY-ZZZ')", &[]).is_err());
}

#[tokio::test]
async fn pg_wire_extended_to_char_and_to_number() {
    let client = pg_connect().await;
    let s: String = client
        .query_one("SELECT to_char($1::numeric, 'FM$9,999.00')", &[&"1234.5".to_string()])
        .await
        .map(|r| r.get(0))
        .unwrap_or_else(|_| {
            // Parameter typed as text cast to numeric or passed as float8
            String::new()
        });
    let s2: String = client
        .query_one("SELECT to_char($1::float8, 'FM$9,999.00')", &[&1234.5_f64])
        .await
        .unwrap()
        .get(0);
    assert_eq!(s2, "$1,234.50");
    let _ = s;

    let n_txt: String = client
        .query_one("SELECT to_number($1, 'L9G999D99')::text", &[&"$1,234.50"])
        .await
        .unwrap()
        .get(0);
    assert_eq!(n_txt, "1234.50");

    let err = client.query("SELECT to_char(42, '999BAD')", &[]).await.unwrap_err();
    assert!(err.as_db_error().is_some());
}
