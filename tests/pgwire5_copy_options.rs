#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! `COPY … FROM STDIN` / `TO STDOUT` options on the PostgreSQL wire (5.0, package `pgwire-rest`).
//!
//! Every option is honoured or refused with an error that names it: `HEADER` skips / writes the
//! column-name line, `FREEZE` is accepted with a notice, a non-default `DELIMITER` and the
//! `FORCE_*` options are refused (0A000), an unknown option is a syntax error (42601).

use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::EmbeddedDatabase;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn serve(db: Arc<EmbeddedDatabase>) -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(addr), db).expect("server");
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    addr.port()
}

fn seeded() -> Arc<EmbeddedDatabase> {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)")
        .unwrap();
    db.execute("INSERT INTO items VALUES (1, 'a'), (2, 'b')").unwrap();
    Arc::new(db)
}

/// The outcome of one simple-protocol COPY: the lines sent to the client, the notices, and the
/// command tag or the SQLSTATE of the refusal.
#[derive(Debug, Default)]
struct Outcome {
    lines: Vec<String>,
    notices: Vec<String>,
    tag: Option<String>,
    error: Option<String>,
}

struct RawPg {
    stream: tokio::net::TcpStream,
}

impl RawPg {
    async fn connect(port: u16) -> Self {
        let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connect");
        let mut body = 196_608i32.to_be_bytes().to_vec();
        for part in ["user", "postgres", "database", "postgres"] {
            body.extend_from_slice(part.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut raw = Self { stream };
        let mut message = i32::try_from(body.len() + 4).unwrap().to_be_bytes().to_vec();
        message.extend_from_slice(&body);
        raw.stream.write_all(&message).await.unwrap();
        while raw.read().await.0 != b'Z' {}
        raw
    }

    async fn send(&mut self, tag: u8, payload: &[u8]) {
        let mut message = vec![tag];
        message.extend_from_slice(&i32::try_from(payload.len() + 4).unwrap().to_be_bytes());
        message.extend_from_slice(payload);
        self.stream.write_all(&message).await.unwrap();
    }

    async fn read(&mut self) -> (u8, Vec<u8>) {
        let frame = async {
            let mut header = [0u8; 5];
            self.stream.read_exact(&mut header).await.expect("frame header");
            let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
            let mut body = vec![0u8; usize::try_from(len).unwrap() - 4];
            self.stream.read_exact(&mut body).await.expect("frame body");
            (header[0], body)
        };
        tokio::time::timeout(Duration::from_secs(20), frame)
            .await
            .expect("the server did not answer")
    }

    fn field(body: &[u8], code: u8) -> String {
        body.split(|b| *b == 0)
            .find_map(|f| f.strip_prefix(&[code][..]))
            .map(|v| String::from_utf8_lossy(v).into_owned())
            .unwrap_or_default()
    }

    /// Run `sql`; if the server asks for data (`G`), send `data` and CopyDone.
    async fn copy(&mut self, sql: &str, data: &str) -> Outcome {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        self.send(b'Q', &payload).await;
        let mut out = Outcome::default();
        loop {
            let (tag, body) = self.read().await;
            match tag {
                b'G' => {
                    self.send(b'd', data.as_bytes()).await;
                    self.send(b'c', &[]).await;
                }
                b'd' => out
                    .lines
                    .push(String::from_utf8(body).unwrap().trim_end_matches('\n').to_string()),
                b'N' => out.notices.push(Self::field(&body, b'M')),
                b'C' => out.tag = Some(String::from_utf8_lossy(&body).trim_end_matches('\0').to_string()),
                b'E' => out.error = Some(Self::field(&body, b'C')),
                b'Z' => return out,
                _ => {}
            }
        }
    }
}

#[tokio::test]
async fn header_is_written_on_output_and_skipped_on_input() {
    let port = serve(seeded()).await;
    let mut pg = RawPg::connect(port).await;

    let out = pg.copy("COPY items TO STDOUT WITH (FORMAT csv, HEADER true)", "").await;
    assert_eq!(out.error, None, "{out:?}");
    assert_eq!(out.lines.first().map(String::as_str), Some("id,name"), "{out:?}");
    assert_eq!(out.lines.len(), 3, "{out:?}");

    let out = pg
        .copy("COPY items (id, name) FROM STDIN WITH CSV HEADER", "id,name\n3,c\n")
        .await;
    assert_eq!(out.error, None, "{out:?}");
    assert_eq!(
        out.tag.as_deref(),
        Some("COPY 1"),
        "the header line is not a row: {out:?}"
    );

    let out = pg.copy("COPY items TO STDOUT", "").await;
    assert_eq!(out.lines.len(), 3, "{out:?}");
    assert!(out.lines.iter().any(|l| l == "3\tc"), "{out:?}");
}

#[tokio::test]
async fn defaults_and_freeze_are_accepted() {
    let port = serve(seeded()).await;
    let mut pg = RawPg::connect(port).await;
    let out = pg
        .copy(
            "COPY items FROM STDIN (FORMAT text, DELIMITER E'\\t', NULL '\\N', ENCODING 'UTF8', FREEZE)",
            "4\td\n",
        )
        .await;
    assert_eq!(out.error, None, "{out:?}");
    assert_eq!(out.tag.as_deref(), Some("COPY 1"), "{out:?}");
    assert_eq!(out.notices.len(), 1, "FREEZE is accepted with a notice: {out:?}");
}

#[tokio::test]
async fn unsupported_and_unknown_options_are_refused() {
    let port = serve(seeded()).await;
    let mut pg = RawPg::connect(port).await;
    for (sql, code) in [
        ("COPY items TO STDOUT (FORMAT csv, DELIMITER ';')", "0A000"),
        ("COPY items FROM STDIN (FORMAT csv, FORCE_NULL (name))", "0A000"),
        ("COPY items FROM STDIN (ON_ERROR ignore)", "0A000"),
        ("COPY items TO STDOUT (FREEZE)", "0A000"),
        ("COPY items FROM STDIN (QUOTE '\"')", "0A000"),
        ("COPY items FROM STDIN (BOGUS 1)", "42601"),
        ("COPY items FROM STDIN (FORMAT binary, HEADER)", "42601"),
        ("COPY items FROM STDIN (FORMAT xml)", "22023"),
    ] {
        let out = pg.copy(sql, "9\tz\n").await;
        assert_eq!(out.error.as_deref(), Some(code), "{sql}: {out:?}");
        assert_eq!(out.tag, None, "{sql}: nothing ran");
    }
    // Nothing was inserted by the refused statements.
    let out = pg.copy("COPY items TO STDOUT", "").await;
    assert_eq!(out.lines.len(), 2, "{out:?}");
}

#[tokio::test]
async fn copy_numbers_serial_columns_and_stores_given_identities() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE numbered (v TEXT, n SERIAL, id INT GENERATED ALWAYS AS IDENTITY)")
        .unwrap();
    let port = serve(Arc::new(db)).await;
    let mut pg = RawPg::connect(port).await;
    let out = pg.copy("COPY numbered (v) FROM STDIN", "a\nb\n").await;
    assert_eq!(out.tag.as_deref(), Some("COPY 2"), "{out:?}");
    // COPY stores what it is given for a GENERATED ALWAYS column.
    let out = pg.copy("COPY numbered (v, id) FROM STDIN", "c\t40\n").await;
    assert_eq!(out.tag.as_deref(), Some("COPY 1"), "{out:?}");
    let mut out = pg.copy("COPY numbered TO STDOUT", "").await;
    out.lines.sort();
    assert_eq!(out.lines, ["a\t1\t1", "b\t2\t2", "c\t3\t40"]);
}
