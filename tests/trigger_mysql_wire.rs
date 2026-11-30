#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Triggers over the MySQL wire: `CREATE TRIGGER … FOR EACH ROW` with a
//! single-statement body and with a `BEGIN … END` body arrives as one
//! statement, the trigger fires for the writes of that connection, and
//! `SIGNAL` reaches the client as error 1644 with its SQLSTATE and message.

use heliosdb_nano::protocol::mysql::MySqlHandler;
use heliosdb_nano::protocol::postgres::timeouts::ConnectionTimeouts;
use heliosdb_nano::{EmbeddedDatabase, Value};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

const COM_QUERY: u8 = 0x03;
const CLIENT_PROTOCOL_41: u32 = 0x0000_0200;
const CLIENT_SECURE_CONNECTION: u32 = 0x0000_8000;
const CLIENT_MULTI_STATEMENTS: u32 = 0x0001_0000;

struct Client {
    stream: DuplexStream,
}

/// What a statement answered: OK, or (error code, SQLSTATE, message).
#[derive(Debug, PartialEq, Eq)]
enum Reply {
    Ok,
    Error(u16, String, String),
}

impl Client {
    async fn login(db: Arc<EmbeddedDatabase>) -> Self {
        let (client, server) = tokio::io::duplex(1 << 20);
        tokio::spawn(async move {
            let _ = MySqlHandler::handle_connection_with_timeouts(db, server, 1, ConnectionTimeouts::disabled()).await;
        });
        let mut this = Self { stream: client };
        let _greeting = this.read_packet().await;
        let mut p = Vec::new();
        p.extend_from_slice(&(CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_MULTI_STATEMENTS).to_le_bytes());
        p.extend_from_slice(&(1u32 << 24).to_le_bytes());
        p.push(45);
        p.extend_from_slice(&[0u8; 23]);
        p.extend_from_slice(b"root");
        p.push(0);
        p.push(0);
        this.write_packet(1, &p).await;
        let ok = this.read_packet().await;
        assert_eq!(ok[0], 0x00, "expected auth OK");
        this
    }

    async fn write_packet(&mut self, seq: u8, payload: &[u8]) {
        let len = payload.len();
        let header = [
            (len & 0xFF) as u8,
            ((len >> 8) & 0xFF) as u8,
            ((len >> 16) & 0xFF) as u8,
            seq,
        ];
        self.stream.write_all(&header).await.unwrap();
        self.stream.write_all(payload).await.unwrap();
        self.stream.flush().await.unwrap();
    }

    async fn read_packet(&mut self) -> Vec<u8> {
        let mut header = [0u8; 4];
        self.stream.read_exact(&mut header).await.unwrap();
        let len = (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
        let mut payload = vec![0u8; len];
        self.stream.read_exact(&mut payload).await.unwrap();
        payload
    }

    /// One statement that returns no rows.
    async fn run(&mut self, sql: &str) -> Reply {
        let mut p = vec![COM_QUERY];
        p.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &p).await;
        let first = self.read_packet().await;
        match first[0] {
            0x00 => Reply::Ok,
            0xFF => {
                let code = u16::from_le_bytes([first[1], first[2]]);
                let (state, message) = if first.get(3) == Some(&b'#') {
                    (
                        String::from_utf8_lossy(&first[4..9]).to_string(),
                        String::from_utf8_lossy(&first[9..]).to_string(),
                    )
                } else {
                    (String::new(), String::from_utf8_lossy(&first[3..]).to_string())
                };
                Reply::Error(code, state, message)
            }
            other => panic!("`{sql}`: unexpected first packet byte {other:#x}"),
        }
    }

    async fn ok(&mut self, sql: &str) {
        let reply = self.run(sql).await;
        assert_eq!(reply, Reply::Ok, "`{sql}`");
    }
}

fn rows(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .iter()
        .map(|row| {
            row.values
                .iter()
                .map(|value| match value {
                    Value::Null => "NULL".to_string(),
                    Value::String(s) => s.clone(),
                    other => format!("{other}"),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

#[tokio::test]
async fn mysql_triggers_created_and_fired_over_the_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let mut client = Client::login(Arc::clone(&db)).await;
    client
        .ok("CREATE TABLE stock (id INT PRIMARY KEY, qty INT, note VARCHAR(40))")
        .await;
    client.ok("CREATE TABLE stock_log (line VARCHAR(80))").await;

    // A single-statement body.
    client
        .ok("CREATE TRIGGER stock_note BEFORE INSERT ON stock FOR EACH ROW SET NEW.note = 'checked'")
        .await;
    // A BEGIN … END body: its semicolons do not end the statement.
    client
        .ok("CREATE TRIGGER stock_guard BEFORE UPDATE ON stock FOR EACH ROW BEGIN \
               IF NEW.qty < 0 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'stock cannot be negative'; END IF; \
               SET NEW.note = 'changed'; \
             END")
        .await;
    client
        .ok("CREATE TRIGGER stock_audit AFTER DELETE ON stock FOR EACH ROW \
             INSERT INTO stock_log VALUES (CONCAT('deleted ', OLD.id))")
        .await;

    client.ok("INSERT INTO stock (id, qty) VALUES (1, 5), (2, 7)").await;
    assert_eq!(
        rows(&db, "SELECT id, qty, note FROM stock ORDER BY id"),
        vec!["1|5|checked", "2|7|checked"]
    );

    client.ok("UPDATE stock SET qty = 6 WHERE id = 1").await;
    assert_eq!(rows(&db, "SELECT qty, note FROM stock WHERE id = 1"), vec!["6|changed"]);

    // SIGNAL: error 1644 (ER_SIGNAL_EXCEPTION) with the SQLSTATE and the text, and no row changed.
    match client.run("UPDATE stock SET qty = -1 WHERE id = 2").await {
        Reply::Error(code, state, message) => {
            assert_eq!((code, state.as_str()), (1644, "45000"), "{message}");
            assert!(message.contains("stock cannot be negative"), "{message}");
        }
        Reply::Ok => panic!("the SIGNAL did not fail the statement"),
    }
    assert_eq!(rows(&db, "SELECT qty, note FROM stock WHERE id = 2"), vec!["7|checked"]);

    client.ok("DELETE FROM stock WHERE id = 2").await;
    assert_eq!(rows(&db, "SELECT line FROM stock_log"), vec!["deleted 2"]);

    // Two statements in one packet, the first with an inline body.
    client.ok("DROP TRIGGER stock_note").await;
    client
        .ok(
            "CREATE TRIGGER stock_note BEFORE INSERT ON stock FOR EACH ROW BEGIN SET NEW.note = 'again'; END; \
             INSERT INTO stock (id, qty) VALUES (3, 1)",
        )
        .await;
    assert_eq!(rows(&db, "SELECT note FROM stock WHERE id = 3"), vec!["again"]);
}

#[tokio::test]
async fn an_unsupported_mysql_body_is_refused_at_create_with_its_construct_named() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let mut client = Client::login(Arc::clone(&db)).await;
    client.ok("CREATE TABLE stock (id INT PRIMARY KEY, qty INT)").await;
    match client
        .run("CREATE TRIGGER stock_uservar BEFORE INSERT ON stock FOR EACH ROW SET @last = NEW.id")
        .await
    {
        Reply::Error(code, state, message) => {
            assert_eq!((code, state.as_str()), (1235, "0A000"), "{message}");
            assert!(message.contains("SET of anything but NEW.<column>"), "{message}");
        }
        Reply::Ok => panic!("a trigger body writing a user variable was accepted"),
    }
    client.ok("INSERT INTO stock VALUES (1, 5)").await;
    assert_eq!(rows(&db, "SELECT qty FROM stock"), vec!["5"]);
}
