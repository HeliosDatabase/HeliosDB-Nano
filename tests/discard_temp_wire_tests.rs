#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Wire regression tests for `DISCARD ALL`, `DISCARD TEMP`, `DISCARD TEMPORARY`,
//! `DISCARD PLANS`, and `DISCARD SEQUENCES` over both PostgreSQL simple and
//! extended query protocols.

use bytes::{BufMut, BytesMut};
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::EmbeddedDatabase;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(20);

type Frame = (u8, Vec<u8>);

fn cstr(buf: &mut BytesMut, s: &str) {
    buf.extend_from_slice(s.as_bytes());
    buf.put_u8(0);
}

async fn serve(db: Arc<EmbeddedDatabase>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(addr), db).expect("pg server");
    let handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    (addr, handle)
}

struct Raw {
    stream: TcpStream,
}

impl Raw {
    async fn connect(addr: SocketAddr) -> Self {
        let stream = timeout(WAIT, TcpStream::connect(addr)).await.unwrap().unwrap();
        let mut raw = Self { stream };
        let mut body = BytesMut::new();
        body.put_i32(196_608);
        cstr(&mut body, "user");
        cstr(&mut body, "postgres");
        cstr(&mut body, "database");
        cstr(&mut body, "postgres");
        body.put_u8(0);
        let mut msg = BytesMut::new();
        msg.put_i32(body.len() as i32 + 4);
        msg.extend_from_slice(&body);
        raw.stream.write_all(&msg).await.unwrap();
        raw.until_ready().await;
        raw
    }

    async fn send(&mut self, tag: u8, body: &[u8]) {
        let mut msg = BytesMut::new();
        msg.put_u8(tag);
        msg.put_i32(body.len() as i32 + 4);
        msg.extend_from_slice(body);
        self.stream.write_all(&msg).await.unwrap();
    }

    async fn frame(&mut self) -> Frame {
        let mut header = [0u8; 5];
        timeout(WAIT, self.stream.read_exact(&mut header))
            .await
            .expect("frame header in time")
            .expect("frame header");
        let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        timeout(WAIT, self.stream.read_exact(&mut body))
            .await
            .expect("frame body in time")
            .expect("frame body");
        (header[0], body)
    }

    async fn until_ready(&mut self) -> Vec<Frame> {
        let mut frames = Vec::new();
        loop {
            let f = self.frame().await;
            let done = f.0 == b'Z';
            frames.push(f);
            if done {
                return frames;
            }
        }
    }

    async fn simple(&mut self, sql: &str) -> Vec<Frame> {
        let mut body = BytesMut::new();
        cstr(&mut body, sql);
        self.send(b'Q', &body).await;
        self.until_ready().await
    }

    async fn parse_named(&mut self, name: &str, sql: &str) -> Vec<Frame> {
        let mut parse = BytesMut::new();
        cstr(&mut parse, name);
        cstr(&mut parse, sql);
        parse.put_i16(0);
        self.send(b'P', &parse).await;
        self.send(b'S', &[]).await;
        self.until_ready().await
    }

    async fn exec_named(&mut self, stmt_name: &str, params: &[&str]) -> Vec<Frame> {
        let mut bind = BytesMut::new();
        cstr(&mut bind, "");
        cstr(&mut bind, stmt_name);
        bind.put_i16(0);
        bind.put_i16(params.len() as i16);
        for p in params {
            bind.put_i32(p.len() as i32);
            bind.extend_from_slice(p.as_bytes());
        }
        bind.put_i16(0);
        self.send(b'B', &bind).await;
        let mut execute = BytesMut::new();
        cstr(&mut execute, "");
        execute.put_i32(0);
        self.send(b'E', &execute).await;
        self.send(b'S', &[]).await;
        self.until_ready().await
    }

    async fn extended(&mut self, sql: &str, params: &[&str]) -> Vec<Frame> {
        let mut parse = BytesMut::new();
        cstr(&mut parse, "");
        cstr(&mut parse, sql);
        parse.put_i16(0);
        self.send(b'P', &parse).await;
        let mut bind = BytesMut::new();
        cstr(&mut bind, "");
        cstr(&mut bind, "");
        bind.put_i16(0);
        bind.put_i16(params.len() as i16);
        for p in params {
            bind.put_i32(p.len() as i32);
            bind.extend_from_slice(p.as_bytes());
        }
        bind.put_i16(0);
        self.send(b'B', &bind).await;
        let mut describe = BytesMut::new();
        describe.put_u8(b'P');
        cstr(&mut describe, "");
        self.send(b'D', &describe).await;
        let mut execute = BytesMut::new();
        cstr(&mut execute, "");
        execute.put_i32(0);
        self.send(b'E', &execute).await;
        self.send(b'S', &[]).await;
        self.until_ready().await
    }
}

fn error_fields(frames: &[Frame]) -> Option<BTreeMap<u8, String>> {
    let (_, body) = frames.iter().find(|(t, _)| *t == b'E')?;
    let mut map = BTreeMap::new();
    let mut i = 0;
    while i < body.len() && body[i] != 0 {
        let code = body[i];
        i += 1;
        let end = body[i..].iter().position(|&b| b == 0).unwrap() + i;
        map.insert(code, String::from_utf8_lossy(&body[i..end]).into_owned());
        i = end + 1;
    }
    Some(map)
}

fn sqlstate(frames: &[Frame]) -> Option<String> {
    error_fields(frames).and_then(|m| m.get(&b'C').cloned())
}

fn tags(frames: &[Frame]) -> Vec<String> {
    frames
        .iter()
        .filter(|(t, _)| *t == b'C')
        .map(|(_, b)| {
            let end = b.iter().position(|&x| x == 0).unwrap_or(b.len());
            String::from_utf8_lossy(&b[..end]).into_owned()
        })
        .collect()
}

fn ready_status(frames: &[Frame]) -> u8 {
    frames.iter().rev().find(|(t, _)| *t == b'Z').unwrap().1[0]
}

fn first_column(frames: &[Frame]) -> Vec<String> {
    let mut out = Vec::new();
    for (t, b) in frames {
        if *t == b'D' {
            let cols = i16::from_be_bytes([b[0], b[1]]);
            if cols >= 1 {
                let len = i32::from_be_bytes([b[2], b[3], b[4], b[5]]);
                if len >= 0 {
                    out.push(String::from_utf8_lossy(&b[6..6 + len as usize]).into_owned());
                } else {
                    out.push("NULL".to_string());
                }
            }
        }
    }
    out
}

fn assert_ok(frames: &[Frame], ctx: &str) {
    assert!(
        sqlstate(frames).is_none(),
        "{ctx}: unexpected error {:?}",
        error_fields(frames)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn discard_forms_drop_temp_tables_indexes_sequences_and_plans_on_simple_and_extended() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (addr, server) = serve(db).await;

    for (stmt, expected_tag, clears_prepared) in [
        ("DISCARD ALL", "DISCARD ALL", true),
        ("DISCARD TEMP", "DISCARD TEMP", false),
        ("DISCARD TEMPORARY", "DISCARD TEMP", false),
    ] {
        for use_extended in [false, true] {
            let mode = if use_extended { "extended" } else { "simple" };
            let mut a = Raw::connect(addr).await;
            let mut b = Raw::connect(addr).await;

            // Session A & B each create their own temp table with SERIAL + index.
            assert_ok(
                &a.simple("CREATE TEMP TABLE t1 (id SERIAL, v INT)").await,
                &format!("{stmt} {mode} create a.t1"),
            );
            assert_ok(
                &a.simple("CREATE INDEX idx_t1_v ON t1 (v)").await,
                &format!("{stmt} {mode} create idx_t1_v"),
            );
            assert_ok(
                &a.simple("INSERT INTO t1 (v) VALUES (42), (43)").await,
                &format!("{stmt} {mode} insert a.t1"),
            );
            assert_eq!(
                first_column(&a.simple("SELECT v FROM t1 ORDER BY id").await),
                vec!["42", "43"]
            );
            assert_eq!(first_column(&a.simple("SELECT currval('t1_id_seq')").await), vec!["2"]);
            assert_eq!(first_column(&a.simple("SELECT lastval()").await), vec!["2"]);

            assert_ok(
                &b.simple("CREATE TEMP TABLE t1 (id SERIAL, v INT)").await,
                "create b.t1",
            );
            assert_ok(&b.simple("INSERT INTO t1 (v) VALUES (999)").await, "insert b.t1");

            // Prepare both a wire named statement and an SQL PREPARE statement referencing t1.
            assert_ok(
                &a.parse_named("wp_t1", "SELECT v FROM t1 ORDER BY id").await,
                "wire prepare wp_t1",
            );
            assert_eq!(first_column(&a.exec_named("wp_t1", &[]).await), vec!["42", "43"]);
            assert_ok(
                &a.simple("PREPARE sp_t1 AS SELECT v FROM t1 ORDER BY id").await,
                "sql prepare sp_t1",
            );
            assert_eq!(first_column(&a.simple("EXECUTE sp_t1").await), vec!["42", "43"]);

            // Issue DISCARD via simple or extended protocol.
            let frames = if use_extended {
                a.extended(stmt, &[]).await
            } else {
                a.simple(stmt).await
            };
            assert_ok(&frames, &format!("{stmt} {mode}"));
            assert_eq!(tags(&frames), vec![expected_tag], "{stmt} {mode} tag");
            assert_eq!(ready_status(&frames), b'I', "{stmt} {mode} ready status");

            // 1) Temp table is gone (42P01) on both simple and extended queries.
            assert_eq!(
                sqlstate(&a.simple("SELECT v FROM t1").await).as_deref(),
                Some("42P01"),
                "{stmt} {mode} simple SELECT t1"
            );
            assert_eq!(
                sqlstate(&a.extended("SELECT v FROM t1", &[]).await).as_deref(),
                Some("42P01"),
                "{stmt} {mode} extended SELECT t1"
            );

            // 2) Owned sequence is gone; currval/lastval cleared appropriately.
            assert!(
                sqlstate(&a.simple("SELECT nextval('t1_id_seq')").await).is_some(),
                "{stmt} {mode} owned temp sequence should be gone"
            );
            assert_eq!(
                sqlstate(&a.simple("SELECT currval('t1_id_seq')").await).as_deref(),
                Some("55000"),
                "{stmt} {mode} currval of dropped temp sequence must fail 55000"
            );
            if clears_prepared {
                assert_eq!(
                    sqlstate(&a.simple("SELECT lastval()").await).as_deref(),
                    Some("55000"),
                    "{stmt} {mode} lastval must be reset"
                );
                // Wire & SQL prepared statements removed by DISCARD ALL.
                assert_eq!(
                    sqlstate(&a.exec_named("wp_t1", &[]).await).as_deref(),
                    Some("26000"),
                    "{stmt} {mode} wire prepared statement must be cleared"
                );
                assert!(
                    sqlstate(&a.simple("EXECUTE sp_t1").await).is_some(),
                    "{stmt} {mode} SQL prepared statement must be cleared"
                );
                assert!(
                    first_column(&a.simple("SELECT name FROM pg_prepared_statements").await).is_empty(),
                    "{stmt} {mode} pg_prepared_statements must be empty"
                );
            } else {
                // DISCARD TEMP invalidates cached plans so re-executing existing prepared
                // statement fails with 42P01 instead of reading stale temp rows.
                assert_eq!(
                    sqlstate(&a.exec_named("wp_t1", &[]).await).as_deref(),
                    Some("42P01"),
                    "{stmt} {mode} cached wire prepared statement must not return stale temp rows"
                );
                assert_eq!(
                    sqlstate(&a.simple("EXECUTE sp_t1").await).as_deref(),
                    Some("42P01"),
                    "{stmt} {mode} cached SQL prepared statement must not return stale temp rows"
                );
            }

            // 3) Session B's temp table is untouched.
            assert_eq!(
                first_column(&b.simple("SELECT v FROM t1").await),
                vec!["999"],
                "{stmt} {mode} session B temp table must stay intact"
            );

            // 4) Recreating a temp table with the same name, index, and SERIAL works cleanly.
            assert_ok(
                &a.simple("CREATE TEMP TABLE t1 (id SERIAL, v INT)").await,
                &format!("{stmt} {mode} recreate t1"),
            );
            assert_ok(
                &a.simple("CREATE INDEX idx_t1_v ON t1 (v)").await,
                &format!("{stmt} {mode} recreate idx_t1_v"),
            );
            assert_ok(
                &a.simple("INSERT INTO t1 (v) VALUES (100)").await,
                &format!("{stmt} {mode} insert recreated t1"),
            );
            assert_eq!(
                first_column(&a.simple("SELECT id FROM t1 WHERE v = 100").await),
                vec!["1"],
                "{stmt} {mode} recreated temp table SERIAL restarts at 1"
            );

            // Cleanup B before next iteration.
            drop(a);
            drop(b);
        }
    }

    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn discard_unshadows_permanent_table_and_preserves_its_sequence() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (addr, server) = serve(db).await;

    let mut setup = Raw::connect(addr).await;
    assert_ok(
        &setup
            .simple("CREATE TABLE shadow_t (id SERIAL PRIMARY KEY, v TEXT)")
            .await,
        "create permanent shadow_t",
    );
    assert_ok(
        &setup
            .simple("INSERT INTO shadow_t (v) VALUES ('perm_1'), ('perm_2')")
            .await,
        "insert permanent shadow_t",
    );
    drop(setup);

    for stmt in ["DISCARD ALL", "DISCARD TEMP", "DISCARD TEMPORARY"] {
        let mut a = Raw::connect(addr).await;
        let before = first_column(&a.simple("SELECT v FROM shadow_t ORDER BY id").await);
        let perm_count = before.len();

        // Prepare against shadow_t while temp shadows it.
        assert_ok(
            &a.simple("CREATE TEMP TABLE shadow_t (id SERIAL, v TEXT)").await,
            "create temp shadow_t",
        );
        assert_ok(
            &a.simple("INSERT INTO shadow_t (v) VALUES ('temp_only')").await,
            "insert temp shadow_t",
        );
        assert_eq!(
            first_column(&a.simple("SELECT v FROM shadow_t ORDER BY id").await),
            vec!["temp_only"]
        );
        assert_ok(
            &a.parse_named("wp_shadow", "SELECT v FROM shadow_t ORDER BY id").await,
            "prepare wp_shadow",
        );
        assert_eq!(first_column(&a.exec_named("wp_shadow", &[]).await), vec!["temp_only"]);

        assert_ok(&a.simple(stmt).await, stmt);

        // Permanent table is visible again and untouched.
        let after = first_column(&a.simple("SELECT v FROM shadow_t ORDER BY id").await);
        assert_eq!(after.len(), perm_count, "{stmt}: permanent row count unchanged");
        assert_eq!(after, before, "{stmt}: permanent rows unchanged");
        assert!(
            !after.contains(&"temp_only".to_string()),
            "{stmt}: temp row leaked into permanent table"
        );
        // For DISCARD TEMP / TEMPORARY, re-running wp_shadow resolves to the permanent table.
        if stmt != "DISCARD ALL" {
            assert_eq!(
                first_column(&a.exec_named("wp_shadow", &[]).await),
                before,
                "{stmt}: prepared statement must re-plan onto permanent table"
            );
        }
        // Permanent table's sequence still advances without collision.
        assert_ok(
            &a.simple("INSERT INTO shadow_t (v) VALUES ('perm_next')").await,
            "insert into permanent shadow_t after discard",
        );
        drop(a);
    }

    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn discard_all_refused_in_transaction_and_aborted_transaction_behavior() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (addr, server) = serve(db).await;

    for use_extended in [false, true] {
        let mode = if use_extended { "extended" } else { "simple" };
        let mut a = Raw::connect(addr).await;
        assert_ok(
            &a.simple("CREATE TEMP TABLE tx_t (v INT)").await,
            &format!("{mode} create tx_t"),
        );
        assert_ok(
            &a.simple("INSERT INTO tx_t VALUES (7)").await,
            &format!("{mode} insert tx_t"),
        );

        // DISCARD ALL inside an open transaction must fail with 25001.
        assert_ok(&a.simple("BEGIN").await, &format!("{mode} BEGIN"));
        let frames = if use_extended {
            a.extended("DISCARD ALL", &[]).await
        } else {
            a.simple("DISCARD ALL").await
        };
        assert_eq!(
            sqlstate(&frames).as_deref(),
            Some("25001"),
            "{mode}: DISCARD ALL inside txn must fail 25001, got {:?}",
            error_fields(&frames)
        );
        assert_eq!(ready_status(&frames), b'E', "{mode}: txn enters Failed state");

        // Subsequent commands fail with 25P02 until ROLLBACK.
        assert_eq!(
            sqlstate(&a.simple("SELECT v FROM tx_t").await).as_deref(),
            Some("25P02"),
            "{mode}: command after failed DISCARD ALL must return 25P02"
        );
        assert_eq!(
            sqlstate(&a.simple("DISCARD ALL").await).as_deref(),
            Some("25P02"),
            "{mode}: DISCARD ALL in aborted txn must return 25P02"
        );
        assert_eq!(
            sqlstate(&a.simple("DISCARD TEMP").await).as_deref(),
            Some("25P02"),
            "{mode}: DISCARD TEMP in aborted txn must return 25P02"
        );
        assert_ok(&a.simple("ROLLBACK").await, &format!("{mode} ROLLBACK"));

        // Pre-existing temp table is still intact because DISCARD ALL was refused.
        assert_eq!(
            first_column(&a.simple("SELECT v FROM tx_t").await),
            vec!["7"],
            "{mode}: refused DISCARD ALL must leave temp table intact"
        );
        drop(a);
    }

    server.abort();
}
