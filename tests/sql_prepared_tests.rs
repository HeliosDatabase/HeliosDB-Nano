#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! SQL `PREPARE` / `EXECUTE` / `DEALLOCATE` as a client sees them on the
//! PostgreSQL wire (rows and command tags of `EXECUTE`, the tag `PREPARE`),
//! and `pg_prepared_statements` for SQL-level and protocol-level statements.

use heliosdb_nano::{
    protocol::postgres::server::{PgServer, PgServerConfig},
    EmbeddedDatabase, Value,
};
use std::io::{Read, Write};
use std::sync::Arc;
use std::time::Duration;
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

fn rows(messages: &[SimpleQueryMessage]) -> Vec<Vec<Option<String>>> {
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).map(str::to_string)).collect()),
            _ => None,
        })
        .collect()
}

fn column(messages: &[SimpleQueryMessage]) -> Vec<String> {
    rows(messages)
        .into_iter()
        .map(|row| row.into_iter().next().flatten().unwrap_or_else(|| "NULL".to_string()))
        .collect()
}

/// The command tags (or `ERROR <sqlstate>`) of one simple query, read off the wire.
fn command_tags(port: u16, sql: &str) -> Vec<String> {
    fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }
    fn read_message(stream: &mut std::net::TcpStream) -> (u8, Vec<u8>) {
        let mut head = [0u8; 5];
        stream.read_exact(&mut head).expect("header");
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        stream.read_exact(&mut body).expect("body");
        (head[0], body)
    }
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream.set_read_timeout(Some(Duration::from_secs(10))).expect("timeout");
    let mut startup = 196_608u32.to_be_bytes().to_vec();
    startup.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
    let mut packet = ((startup.len() + 4) as u32).to_be_bytes().to_vec();
    packet.extend_from_slice(&startup);
    stream.write_all(&packet).expect("startup");
    while read_message(&mut stream).0 != b'Z' {}
    let mut query = sql.as_bytes().to_vec();
    query.push(0);
    stream.write_all(&frame(b'Q', &query)).expect("query");
    let mut tags = Vec::new();
    loop {
        let (tag, body) = read_message(&mut stream);
        match tag {
            b'C' => tags.push(String::from_utf8_lossy(&body[..body.len() - 1]).into_owned()),
            b'E' => {
                let code = body
                    .split(|b| *b == 0)
                    .find(|field| field.first() == Some(&b'C'))
                    .map(|field| String::from_utf8_lossy(&field[1..]).into_owned())
                    .unwrap_or_default();
                tags.push(format!("ERROR {code}"));
            }
            b'Z' => return tags,
            _ => {}
        }
    }
}

#[tokio::test]
async fn execute_answers_as_the_prepared_statement_does() {
    let port = server().await;
    let client = connect(port).await;
    client
        .batch_execute("CREATE TABLE sp (id BIGINT PRIMARY KEY, v TEXT); INSERT INTO sp VALUES (1, 'a'), (2, 'b')")
        .await
        .unwrap();
    let tags = tokio::task::spawn_blocking(move || {
        command_tags(
            port,
            "PREPARE rd(bigint) AS SELECT v FROM sp WHERE id >= $1 ORDER BY id; \
             EXECUTE rd(1); \
             PREPARE ins(bigint, text) AS INSERT INTO sp VALUES ($1, $2); \
             EXECUTE ins(3, 'c'); \
             PREPARE upd(text) AS UPDATE sp SET v = $1 WHERE id > 1; \
             EXECUTE upd('z'); \
             PREPARE del AS DELETE FROM sp WHERE id = 3; \
             EXECUTE del; \
             PREPARE ret(bigint) AS INSERT INTO sp VALUES ($1, 'r') RETURNING id, v; \
             EXECUTE ret(9)",
        )
    })
    .await
    .unwrap();
    // One simple query is one transaction: the failing one is sent by itself.
    let gone =
        tokio::task::spawn_blocking(move || command_tags(port, "PREPARE x AS SELECT 1; DEALLOCATE x; EXECUTE x"))
            .await
            .unwrap();
    assert_eq!(gone, ["PREPARE", "DEALLOCATE", "ERROR 26000"]);
    assert_eq!(
        tags,
        [
            "PREPARE",
            "SELECT 2",
            "PREPARE",
            "INSERT 0 1",
            "PREPARE",
            "UPDATE 2",
            "PREPARE",
            "DELETE 1",
            "PREPARE",
            "INSERT 0 1",
        ]
    );
    // What the statements did is there.
    assert_eq!(
        rows(&client.simple_query("SELECT id, v FROM sp ORDER BY id").await.unwrap()),
        vec![
            vec![Some("1".to_string()), Some("a".to_string())],
            vec![Some("2".to_string()), Some("z".to_string())],
            vec![Some("9".to_string()), Some("r".to_string())],
        ]
    );
}

#[tokio::test]
async fn execute_returns_rows_with_their_columns_and_follows_the_transaction() {
    let port = server().await;
    let client = connect(port).await;
    client
        .batch_execute("CREATE TABLE sq (id BIGINT PRIMARY KEY, v TEXT); INSERT INTO sq VALUES (1, 'a'), (2, 'b')")
        .await
        .unwrap();
    client
        .batch_execute("PREPARE q(bigint) AS SELECT id, v AS label FROM sq WHERE id = $1")
        .await
        .unwrap();
    let answer = client.simple_query("EXECUTE q(2)").await.unwrap();
    let described: Vec<String> = answer
        .iter()
        .find_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(r.columns().iter().map(|c| c.name().to_string()).collect()),
            _ => None,
        })
        .unwrap();
    assert_eq!(described, ["id", "label"]);
    assert_eq!(rows(&answer), vec![vec![Some("2".to_string()), Some("b".to_string())]]);
    // No row: still a described, empty result.
    assert!(rows(&client.simple_query("EXECUTE q(7)").await.unwrap()).is_empty());

    // A write with RETURNING gives its rows; inside a block it follows the block.
    client
        .batch_execute("PREPARE w(bigint, text) AS INSERT INTO sq VALUES ($1, $2) RETURNING id")
        .await
        .unwrap();
    client.batch_execute("BEGIN").await.unwrap();
    assert_eq!(column(&client.simple_query("EXECUTE w(5, 'e')").await.unwrap()), ["5"]);
    assert_eq!(column(&client.simple_query("EXECUTE q(5)").await.unwrap()), ["5"]);
    client.batch_execute("ROLLBACK").await.unwrap();
    assert!(rows(&client.simple_query("EXECUTE q(5)").await.unwrap()).is_empty());

    // An unknown statement is PostgreSQL's error, and the session goes on.
    let err = client.simple_query("EXECUTE nope(1)").await.unwrap_err();
    assert_eq!(
        err.code().map(|c| c.code().to_string()).as_deref(),
        Some("26000"),
        "{err}"
    );
    assert_eq!(column(&client.simple_query("EXECUTE q(1)").await.unwrap()), ["1"]);
}

#[tokio::test]
async fn pg_prepared_statements_lists_sql_and_protocol_statements_of_the_session() {
    let port = server().await;
    let client = connect(port).await;
    let other = connect(port).await;
    client
        .batch_execute("CREATE TABLE sr (id BIGINT PRIMARY KEY, v TEXT)")
        .await
        .unwrap();
    client
        .batch_execute("PREPARE by_id(bigint) AS SELECT v FROM sr WHERE id = $1")
        .await
        .unwrap();
    let listed = rows(
        &client
            .simple_query("SELECT name, statement, parameter_types, from_sql FROM pg_prepared_statements")
            .await
            .unwrap(),
    );
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0][0].as_deref(), Some("by_id"));
    let statement = listed[0][1].clone().unwrap();
    assert!(
        statement.starts_with("PREPARE by_id") && statement.contains("FROM sr WHERE id = $1"),
        "{statement}"
    );
    assert_eq!(listed[0][2].as_deref(), Some("{bigint}"));
    assert_eq!(listed[0][3].as_deref(), Some("t"));

    // A statement prepared with the protocol's Parse message is listed too, with from_sql false.
    let protocol = client.prepare("SELECT v FROM sr WHERE id = $1").await.unwrap();
    let listed = rows(
        &client
            .simple_query("SELECT statement, from_sql FROM pg_prepared_statements ORDER BY from_sql")
            .await
            .unwrap(),
    );
    assert_eq!(listed.len(), 2, "{listed:?}");
    assert_eq!(listed[0][0].as_deref(), Some("SELECT v FROM sr WHERE id = $1"));
    assert_eq!(listed[0][1].as_deref(), Some("f"));

    // Another session sees none of them.
    assert!(rows(
        &other
            .simple_query("SELECT name FROM pg_prepared_statements")
            .await
            .unwrap()
    )
    .is_empty());

    // Closing the protocol statement and DEALLOCATE remove their rows.
    drop(protocol);
    client.batch_execute("DEALLOCATE by_id").await.unwrap();
    // The driver closes a dropped statement asynchronously: give it a moment.
    let mut left = usize::MAX;
    for _ in 0..40 {
        left = rows(
            &client
                .simple_query("SELECT name FROM pg_prepared_statements")
                .await
                .unwrap(),
        )
        .len();
        if left == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(left, 0);

    // DISCARD ALL empties the listing.
    client
        .batch_execute("PREPARE a AS SELECT 1; PREPARE b AS SELECT 2")
        .await
        .unwrap();
    assert_eq!(
        column(
            &client
                .simple_query("SELECT name FROM pg_prepared_statements ORDER BY name")
                .await
                .unwrap()
        ),
        ["a", "b"]
    );
    client.batch_execute("DISCARD ALL").await.unwrap();
    assert!(rows(
        &client
            .simple_query("SELECT name FROM pg_prepared_statements")
            .await
            .unwrap()
    )
    .is_empty());
}

#[test]
fn the_embedded_handle_lists_its_own_prepared_statements() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE se (id INT PRIMARY KEY, v TEXT)").unwrap();
    db.execute("INSERT INTO se VALUES (1, 'a')").unwrap();
    assert!(db
        .query("SELECT name FROM pg_prepared_statements", &[])
        .unwrap()
        .is_empty());
    db.execute("PREPARE one(int) AS SELECT v FROM se WHERE id = $1")
        .unwrap();
    let listed = db
        .query("SELECT name, from_sql FROM pg_prepared_statements", &[])
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert!(matches!(&listed[0].values[0], Value::String(name) if name == "one"));
    assert!(matches!(listed[0].values[1], Value::Boolean(true)));
    let got = db.query("EXECUTE one(1)", &[]).unwrap();
    assert!(matches!(&got[0].values[0], Value::String(v) if v == "a"));
    db.execute("DEALLOCATE one").unwrap();
    assert!(db
        .query("SELECT name FROM pg_prepared_statements", &[])
        .unwrap()
        .is_empty());
}
