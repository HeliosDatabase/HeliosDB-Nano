#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Binary result and parameter formats on the PostgreSQL wire (5.0, package `pgwire-rest`).
//!
//! tokio-postgres asks for every result column in binary. Each type below must arrive in
//! PostgreSQL's send form under its real OID, and array columns in text must print as
//! PostgreSQL prints them.

use heliosdb_nano::{
    protocol::postgres::server::{PgServer, PgServerConfig},
    EmbeddedDatabase,
};
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type};
use tokio_postgres::{NoTls, SimpleQueryMessage};

async fn server() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    drop(listener);
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let server = PgServer::new(PgServerConfig::with_address(addr), db).expect("server");
    tokio::spawn(async move {
        if let Err(e) = server.serve().await {
            eprintln!("server: {e}");
        }
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    addr.port()
}

async fn connect(port: u16) -> tokio_postgres::Client {
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
        NoTls,
    )
    .await
    .expect("connect");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

/// The raw bytes of a binary result cell, whatever its type.
#[derive(Debug)]
struct Raw(Vec<u8>);

impl<'a> FromSql<'a> for Raw {
    fn from_sql(_ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(Raw(raw.to_vec()))
    }
    fn accepts(_ty: &Type) -> bool {
        true
    }
}

/// A parameter sent as the given raw binary bytes, whatever its declared type.
#[derive(Debug)]
struct RawParam(Vec<u8>);

impl ToSql for RawParam {
    fn to_sql(&self, _ty: &Type, out: &mut bytes::BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.extend_from_slice(&self.0);
        Ok(IsNull::No)
    }
    fn accepts(_ty: &Type) -> bool {
        true
    }
    tokio_postgres::types::to_sql_checked!();
}

fn simple_rows(messages: &[SimpleQueryMessage]) -> Vec<Vec<Option<String>>> {
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).map(str::to_string)).collect()),
            _ => None,
        })
        .collect()
}

const DAY_MICROS: i64 = 86_400_000_000;

#[tokio::test]
async fn date_time_json_and_arrays_arrive_in_binary_under_their_oids() {
    let port = server().await;
    let client = connect(port).await;
    client
        .batch_execute(
            "CREATE TABLE bt (id INT PRIMARY KEY, d DATE, tm TIME, ts TIMESTAMP, tz TIMESTAMPTZ, \
             iv INTERVAL, j JSON, jb JSONB, ai INT[], at TEXT[]); \
             INSERT INTO bt VALUES (1, '2000-01-02', '01:00:00', '2000-01-01 00:00:01', \
             '2000-01-01 00:00:02', INTERVAL '1 day', '{\"a\":1}', '{\"a\":1}', \
             ARRAY[1, NULL, 3], ARRAY['a', 'b c'])",
        )
        .await
        .expect("setup");

    let row = client
        .query_one("SELECT d, tm, ts, tz, iv, j, jb, ai, at FROM bt WHERE id = 1", &[])
        .await
        .expect("select");
    let types: Vec<Type> = row.columns().iter().map(|c| c.type_().clone()).collect();
    assert_eq!(
        types,
        vec![
            Type::DATE,
            Type::TIME,
            Type::TIMESTAMP,
            Type::TIMESTAMPTZ,
            Type::INTERVAL,
            Type::JSON,
            Type::JSONB,
            Type::INT4_ARRAY,
            Type::TEXT_ARRAY
        ]
    );

    assert_eq!(
        row.get::<_, Raw>(0).0,
        1i32.to_be_bytes(),
        "date: days since 2000-01-01"
    );
    assert_eq!(
        row.get::<_, Raw>(1).0,
        3_600_000_000i64.to_be_bytes(),
        "time: microseconds"
    );
    assert_eq!(row.get::<_, Raw>(2).0, 1_000_000i64.to_be_bytes(), "timestamp");
    assert_eq!(row.get::<_, Raw>(3).0, 2_000_000i64.to_be_bytes(), "timestamptz");
    let iv = row.get::<_, Raw>(4).0;
    assert_eq!(iv.len(), 16, "interval: time, days, months");
    let micros = i64::from_be_bytes(iv[0..8].try_into().unwrap());
    let days = i32::from_be_bytes(iv[8..12].try_into().unwrap());
    assert_eq!(i64::from(days) * DAY_MICROS + micros, DAY_MICROS, "interval of one day");

    let j = row.get::<_, Raw>(5).0;
    let j: serde_json::Value = serde_json::from_slice(&j).expect("json is its text");
    assert_eq!(j, serde_json::json!({"a": 1}));
    let jb = row.get::<_, Raw>(6).0;
    assert_eq!(jb.first(), Some(&1u8), "jsonb starts with its version byte");
    let jb: serde_json::Value = serde_json::from_slice(&jb[1..]).expect("jsonb text");
    assert_eq!(jb, serde_json::json!({"a": 1}));

    // The driver's own array decoder reads the arrays.
    assert_eq!(row.get::<_, Vec<Option<i32>>>(7), vec![Some(1), None, Some(3)]);
    assert_eq!(row.get::<_, Vec<String>>(8), vec!["a".to_string(), "b c".to_string()]);
}

#[tokio::test]
async fn array_text_form_quotes_like_postgresql() {
    let port = server().await;
    let client = connect(port).await;
    let out = client
        .simple_query("SELECT ARRAY['a', 'b c', '', 'q\"x'] AS t, ARRAY[1, NULL, 3] AS n")
        .await
        .expect("select");
    assert_eq!(
        simple_rows(&out),
        vec![vec![
            Some(r#"{a,"b c","","q\"x"}"#.to_string()),
            Some("{1,NULL,3}".to_string())
        ]]
    );
}

#[tokio::test]
async fn interval_and_jsonb_parameters_bind_in_binary() {
    let port = server().await;
    let client = connect(port).await;
    client
        .batch_execute("CREATE TABLE bp (id INT PRIMARY KEY, iv INTERVAL, jb JSONB)")
        .await
        .expect("create");
    let stmt = client
        .prepare_typed(
            "INSERT INTO bp VALUES ($1, $2, $3)",
            &[Type::INT4, Type::INTERVAL, Type::JSONB],
        )
        .await
        .expect("prepare");
    let mut iv = Vec::new();
    iv.extend_from_slice(&5_000_000i64.to_be_bytes());
    iv.extend_from_slice(&1i32.to_be_bytes());
    iv.extend_from_slice(&0i32.to_be_bytes());
    let mut jb = vec![1u8];
    jb.extend_from_slice(br#"{"k":2}"#);
    client
        .execute(&stmt, &[&1i32, &RawParam(iv), &RawParam(jb)])
        .await
        .expect("insert with binary interval and jsonb");

    let out = client
        .simple_query("SELECT iv, jb->>'k' FROM bp WHERE id = 1")
        .await
        .expect("select");
    let rows = simple_rows(&out);
    assert_eq!(rows.len(), 1);
    let iv_text = rows[0][0].clone().unwrap_or_default();
    assert!(
        iv_text.contains("00:00:05") && iv_text.contains('1'),
        "interval: {iv_text}"
    );
    assert_eq!(rows[0][1].as_deref(), Some("2"));
}
