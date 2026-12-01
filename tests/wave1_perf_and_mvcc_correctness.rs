#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Wave 1 verification suite:
//! - Fallback INSERT / INSERT..SELECT durability + LSN progression
//! - RESET ALL role preservation & result-cache epoch invariance vs DISCARD ALL
//! - Arithmetic parameter OID inference (+, -, *, UPDATE SET col = col + $1, excluding /)
//! - Concurrent MVCC RR conflict detection & RC non-blocking fast UPDATE/DELETE + snapshot isolation
//! - Reverse ART index Top-K (ASC/DESC, NULLS FIRST/LAST) + range+Top-K parity with unindexed table
//! - Parallel SIMD COUNT/SUM/AVG across >65,536 rows, narrow pre-ADD-COLUMN rows, and BIGINT overflow
//! - Projected PK fast-select across embedded, simple-query, and binary extended protocol paths

use bytes::{BufMut, BytesMut};
use heliosdb_nano::config::Config;
use heliosdb_nano::protocol::postgres::result_cache::wire_result_cache_stats;
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_postgres::{NoTls, SimpleQueryMessage};

const TIMEOUT: Duration = Duration::from_secs(15);

async fn serve_pg(db: Arc<EmbeddedDatabase>) -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local_addr");
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(addr), db).expect("PgServer");
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    addr.port()
}

async fn connect_pg(port: u16, user: &str) -> tokio_postgres::Client {
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user={user} dbname=postgres"),
        NoTls,
    )
    .await
    .expect("tokio_postgres connect");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

fn put_cstr(buf: &mut BytesMut, value: &str) {
    buf.extend_from_slice(value.as_bytes());
    buf.put_u8(0);
}

fn frontend_message(tag: u8, body: BytesMut) -> BytesMut {
    let mut msg = BytesMut::new();
    msg.put_u8(tag);
    msg.put_i32((body.len() + 4) as i32);
    msg.extend_from_slice(&body);
    msg
}

struct RawPg {
    stream: TcpStream,
}

impl RawPg {
    async fn connect(port: u16, user: &str) -> Self {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.expect("tcp connect");
        let mut body = BytesMut::new();
        body.put_i32(196_608);
        put_cstr(&mut body, "user");
        put_cstr(&mut body, user);
        put_cstr(&mut body, "database");
        put_cstr(&mut body, "postgres");
        body.put_u8(0);
        let mut pkt = BytesMut::new();
        pkt.put_i32((body.len() + 4) as i32);
        pkt.extend_from_slice(&body);
        timeout(TIMEOUT, stream.write_all(&pkt)).await.unwrap().unwrap();
        let mut raw = Self { stream };
        let _ = raw.collect_until_ready().await;
        raw
    }

    async fn read_frame(&mut self) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        timeout(TIMEOUT, self.stream.read_exact(&mut hdr))
            .await
            .unwrap()
            .unwrap();
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let body_len = len.saturating_sub(4);
        let mut body = vec![0u8; body_len];
        if body_len > 0 {
            timeout(TIMEOUT, self.stream.read_exact(&mut body))
                .await
                .unwrap()
                .unwrap();
        }
        (hdr[0], body)
    }

    async fn collect_until_ready(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut frames = Vec::new();
        loop {
            let f = self.read_frame().await;
            let done = f.0 == b'Z';
            frames.push(f);
            if done {
                break;
            }
        }
        frames
    }

    async fn simple_frames(&mut self, sql: &str) -> Vec<(u8, Vec<u8>)> {
        let mut body = BytesMut::new();
        put_cstr(&mut body, sql);
        let frame = frontend_message(b'Q', body);
        timeout(TIMEOUT, self.stream.write_all(&frame)).await.unwrap().unwrap();
        self.collect_until_ready().await
    }

    async fn parse_describe_oids(&mut self, name: &str, sql: &str) -> Vec<i32> {
        let mut p_body = BytesMut::new();
        put_cstr(&mut p_body, name);
        put_cstr(&mut p_body, sql);
        p_body.put_i16(0);

        let mut d_body = BytesMut::new();
        d_body.put_u8(b'S');
        put_cstr(&mut d_body, name);

        let mut out = BytesMut::new();
        out.extend_from_slice(&frontend_message(b'P', p_body));
        out.extend_from_slice(&frontend_message(b'D', d_body));
        out.extend_from_slice(&frontend_message(b'S', BytesMut::new()));
        timeout(TIMEOUT, self.stream.write_all(&out)).await.unwrap().unwrap();

        let frames = self.collect_until_ready().await;
        for (tag, body) in frames {
            if tag == b't' {
                let count = i16::from_be_bytes([body[0], body[1]]) as usize;
                return (0..count)
                    .map(|i| {
                        let at = 2 + i * 4;
                        i32::from_be_bytes([body[at], body[at + 1], body[at + 2], body[at + 3]])
                    })
                    .collect();
            }
        }
        panic!("missing ParameterDescription frame for `{sql}`");
    }
}

fn parse_param_status(body: &[u8]) -> (String, String) {
    let nul = body.iter().position(|&b| b == 0).unwrap();
    let k = String::from_utf8_lossy(&body[..nul]).into_owned();
    let rest = &body[nul + 1..];
    let nul2 = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
    let v = String::from_utf8_lossy(&rest[..nul2]).into_owned();
    (k, v)
}

#[test]
fn fallback_insert_and_insert_select_are_durable_and_advance_lsn() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.memory_only = false;
    cfg.storage.wal_enabled = true;
    cfg.storage.durable_commit = true;

    let db = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
    db.execute("CREATE TABLE src (id INT PRIMARY KEY, label TEXT DEFAULT 'def')")
        .unwrap();
    db.execute("CREATE TABLE dst (id INT PRIMARY KEY, label TEXT)").unwrap();

    let lsn0 = db.current_lsn().expect("WAL LSN enabled");
    db.execute("INSERT INTO src VALUES (1, DEFAULT), (2, 'explicit')")
        .unwrap();
    let lsn1 = db.current_lsn().unwrap();
    assert!(
        lsn1 > lsn0,
        "fallback multi-row DEFAULT INSERT must advance LSN ({lsn0} -> {lsn1})"
    );

    db.execute("INSERT INTO dst SELECT id, label FROM src").unwrap();
    let lsn2 = db.current_lsn().unwrap();
    assert!(lsn2 > lsn1, "INSERT..SELECT must advance LSN ({lsn1} -> {lsn2})");

    // Verify synchronous_commit = off also persists cleanly across clean reopen.
    let s = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    db.execute_for_session(s, "SET synchronous_commit = off").unwrap();
    db.execute_for_session(s, "INSERT INTO src VALUES (3, DEFAULT), (4, 'async_ok')")
        .unwrap();
    let lsn3 = db.current_lsn().unwrap();
    assert!(lsn3 > lsn2);
    db.destroy_session(s).unwrap();
    drop(db);

    let reopened = EmbeddedDatabase::with_config(cfg).unwrap();
    let src_rows = reopened.query("SELECT id, label FROM src ORDER BY id", &[]).unwrap();
    assert_eq!(src_rows.len(), 4);
    assert_eq!(src_rows[0].values, vec![Value::Int4(1), Value::String("def".into())]);
    assert_eq!(
        src_rows[3].values,
        vec![Value::Int4(4), Value::String("async_ok".into())]
    );

    let dst_rows = reopened.query("SELECT id, label FROM dst ORDER BY id", &[]).unwrap();
    assert_eq!(dst_rows.len(), 2);
    assert_eq!(
        dst_rows[1].values,
        vec![Value::Int4(2), Value::String("explicit".into())]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn reset_all_preserves_role_and_cache_while_discard_all_resets_role() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO t VALUES (1, 100)").unwrap();
    db.execute("CREATE ROLE app_user NOLOGIN").unwrap();
    db.execute("GRANT app_user TO postgres").unwrap();
    db.execute("CREATE ROLE alt_login LOGIN SUPERUSER").unwrap();
    db.execute("GRANT ALL ON t TO app_user").unwrap();

    let port = serve_pg(Arc::clone(&db)).await;
    let mut raw = RawPg::connect(port, "postgres").await;

    // Warm the wire result cache with a read before RESET ALL.
    let _ = raw.simple_frames("SELECT v FROM t").await;
    let stats_after_warm = wire_result_cache_stats();
    assert!(stats_after_warm.live_entries >= 1);

    // Switch role & session authorization, change DateStyle, then issue RESET ALL.
    let _ = raw.simple_frames("SET SESSION AUTHORIZATION alt_login").await;
    let _ = raw.simple_frames("SET ROLE app_user").await;
    let _ = raw.simple_frames("SET DateStyle = 'SQL, DMY'").await;

    let reset_frames = raw.simple_frames("RESET ALL").await;
    let reset_ps: HashMap<String, String> = reset_frames
        .iter()
        .filter(|(tag, _)| *tag == b'S')
        .map(|(_, body)| parse_param_status(body))
        .collect();
    assert_eq!(reset_ps.get("DateStyle").map(String::as_str), Some("ISO, MDY"));
    assert_eq!(reset_ps.get("application_name").map(String::as_str), Some(""));

    let stats_after_reset = wire_result_cache_stats();
    assert!(
        stats_after_reset.live_entries >= stats_after_warm.live_entries,
        "RESET ALL must not invalidate the global wire result cache (live_entries {} -> {})",
        stats_after_warm.live_entries,
        stats_after_reset.live_entries
    );

    // Another session with default settings reading the same query must still hit the warm cache.
    let mut raw2 = RawPg::connect(port, "postgres").await;
    let hits_before_read2 = wire_result_cache_stats().hits;
    let _ = raw2.simple_frames("SELECT v FROM t").await;
    let hits_after_read2 = wire_result_cache_stats().hits;
    assert!(
        hits_after_read2 > hits_before_read2,
        "cached read on second connection must still hit after peer RESET ALL"
    );

    // PG 18.4 semantics: RESET ALL keeps SET ROLE and SET SESSION AUTHORIZATION.
    let client = connect_pg(port, "postgres").await;
    let _ = client
        .simple_query("SET SESSION AUTHORIZATION alt_login; SET ROLE app_user;")
        .await
        .unwrap();
    let _ = client.simple_query("RESET ALL").await.unwrap();
    let row = client.simple_query("SELECT current_user, session_user").await.unwrap();
    let vals: Vec<_> = row
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some((r.get(0).unwrap().to_string(), r.get(1).unwrap().to_string())),
            _ => None,
        })
        .collect();
    assert_eq!(vals[0], ("app_user".to_string(), "alt_login".to_string()));

    // DISCARD ALL resets both roles and GUCs and emits ParameterStatus.
    let discard_frames = raw.simple_frames("DISCARD ALL").await;
    let discard_ps: HashMap<String, String> = discard_frames
        .iter()
        .filter(|(tag, _)| *tag == b'S')
        .map(|(_, body)| parse_param_status(body))
        .collect();
    assert_eq!(discard_ps.get("DateStyle").map(String::as_str), Some("ISO, MDY"));

    let _ = client.simple_query("DISCARD ALL").await.unwrap();
    let row2 = client.simple_query("SELECT current_user, session_user").await.unwrap();
    let vals2: Vec<_> = row2
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some((r.get(0).unwrap().to_string(), r.get(1).unwrap().to_string())),
            _ => None,
        })
        .collect();
    assert_eq!(vals2[0], ("postgres".to_string(), "postgres".to_string()));
}

#[tokio::test(flavor = "multi_thread")]
async fn param_infer_infers_safe_arithmetic_and_excludes_div() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, val INT, big BIGINT)")
        .unwrap();
    let port = serve_pg(Arc::clone(&db)).await;
    let mut raw = RawPg::connect(port, "postgres").await;

    assert_eq!(
        raw.parse_describe_oids("s_add", "SELECT $1 + val FROM items").await,
        vec![23]
    );
    assert_eq!(
        raw.parse_describe_oids("s_sub", "SELECT val - $1 FROM items").await,
        vec![23]
    );
    assert_eq!(
        raw.parse_describe_oids("s_mul", "SELECT $1 * big FROM items").await,
        vec![20]
    );
    assert_eq!(
        raw.parse_describe_oids("u_add", "UPDATE items SET val = val + $1 WHERE id = $2")
            .await,
        vec![23, 23]
    );
    assert_eq!(
        raw.parse_describe_oids("s_div", "SELECT $1 / val FROM items").await,
        vec![705]
    );
}

#[test]
fn concurrent_rr_detects_fast_update_conflict_and_rc_does_not_block() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE kv (id INT PRIMARY KEY, val INT)").unwrap();
    db.execute("INSERT INTO kv VALUES (1, 10), (2, 20), (3, 30)").unwrap();

    // Part A: REPEATABLE READ writer sees 40001 conflict after concurrent fast UPDATE.
    let rr_writer = db.create_session("u1", IsolationLevel::RepeatableRead).unwrap();
    db.begin_transaction_for_session(rr_writer).unwrap();
    let r = db
        .query_in_session(rr_writer, "SELECT val FROM kv WHERE id = 1", &[])
        .unwrap();
    assert_eq!(r[0].values[0], Value::Int4(10));

    // Concurrent autocommit fast UPDATE commits cleanly while RR writer is open.
    db.execute("UPDATE kv SET val = 99 WHERE id = 1").unwrap();

    let res = db
        .execute_for_session(rr_writer, "UPDATE kv SET val = 100 WHERE id = 1")
        .and_then(|_| db.commit_transaction_for_session(rr_writer));
    let err = res.expect_err("RR update/commit after concurrent fast UPDATE must fail 40001");
    assert!(
        err.is_serialization_failure() || err.to_string().to_lowercase().contains("concurrent"),
        "expected 40001 serialization failure, got: {err}"
    );
    let _ = db.rollback_transaction_for_session(rr_writer);
    assert_eq!(
        db.query("SELECT val FROM kv WHERE id = 1", &[]).unwrap()[0].values[0],
        Value::Int4(99),
        "aborted RR transaction must not overwrite fast UPDATE"
    );

    // Part B: Two open RC txns + one RR reader; fast UPDATE/DELETE run concurrently,
    // and RR reader still observes its original snapshot.
    let rc1 = db.create_session("rc1", IsolationLevel::ReadCommitted).unwrap();
    let rc2 = db.create_session("rc2", IsolationLevel::ReadCommitted).unwrap();
    let rr_reader = db.create_session("rr", IsolationLevel::RepeatableRead).unwrap();
    db.begin_transaction_for_session(rc1).unwrap();
    db.begin_transaction_for_session(rc2).unwrap();
    db.begin_transaction_for_session(rr_reader).unwrap();

    let _ = db
        .query_in_session(rc1, "SELECT val FROM kv WHERE id = 1", &[])
        .unwrap();
    let _ = db
        .query_in_session(rc2, "SELECT val FROM kv WHERE id = 2", &[])
        .unwrap();
    let before = db
        .query_in_session(rr_reader, "SELECT id, val FROM kv ORDER BY id", &[])
        .unwrap();
    assert_eq!(before.len(), 3);

    db.execute("UPDATE kv SET val = 222 WHERE id = 2").unwrap();
    db.execute("DELETE FROM kv WHERE id = 3").unwrap();

    let during_rr = db
        .query_in_session(rr_reader, "SELECT id, val FROM kv ORDER BY id", &[])
        .unwrap();
    assert_eq!(during_rr.len(), 3, "RR snapshot must still see id = 3");
    assert_eq!(
        during_rr[1].values[1],
        Value::Int4(20),
        "RR snapshot must still see val = 20"
    );
    assert_eq!(
        db.query("SELECT val FROM kv WHERE id = 2", &[]).unwrap()[0].values[0],
        Value::Int4(222)
    );
    assert!(db.query("SELECT val FROM kv WHERE id = 3", &[]).unwrap().is_empty());

    db.commit_transaction_for_session(rr_reader).unwrap();
    db.commit_transaction_for_session(rc1).unwrap();
    db.commit_transaction_for_session(rc2).unwrap();
}

#[test]
fn reverse_art_topk_and_range_topk_match_unindexed_table() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE idx_t (id INT PRIMARY KEY, score INT, tag TEXT)")
        .unwrap();
    db.execute("CREATE TABLE ref_t (id INT PRIMARY KEY, score INT, tag TEXT)")
        .unwrap();
    db.execute("CREATE INDEX idx_t_score ON idx_t(score)").unwrap();

    let rows: &[(i32, Option<i32>, &str)] = &[
        (1, None, "n1"),
        (2, Some(-10), "m10"),
        (3, Some(0), "z0"),
        (4, Some(0), "z1"),
        (5, Some(10), "p10"),
        (6, Some(25), "p25a"),
        (7, Some(25), "p25b"),
        (8, Some(40), "p40"),
        (9, Some(50), "p50"),
        (10, Some(75), "p75"),
        (11, None, "n2"),
        (12, Some(100), "p100"),
    ];
    for &(id, score, tag) in rows {
        let s_sql = score.map_or_else(|| "NULL".to_string(), |v| v.to_string());
        db.execute(&format!("INSERT INTO idx_t VALUES ({id}, {s_sql}, '{tag}')"))
            .unwrap();
        db.execute(&format!("INSERT INTO ref_t VALUES ({id}, {s_sql}, '{tag}')"))
            .unwrap();
    }

    let queries = [
        "SELECT score FROM {T} ORDER BY score DESC LIMIT 7",
        "SELECT score FROM {T} ORDER BY score DESC NULLS LAST LIMIT 7",
        "SELECT score FROM {T} ORDER BY score ASC LIMIT 7",
        "SELECT score FROM {T} ORDER BY score ASC NULLS FIRST LIMIT 7",
        "SELECT score FROM {T} WHERE score >= 10 AND score <= 50 ORDER BY score DESC LIMIT 5",
        "SELECT score FROM {T} WHERE score > -5 AND score < 50 ORDER BY score ASC LIMIT 5",
        "SELECT id, score, tag FROM {T} WHERE score >= 0 AND score <= 50 ORDER BY score DESC LIMIT 4",
    ];
    for template in queries {
        let q_idx = template.replace("{T}", "idx_t");
        let q_ref = template.replace("{T}", "ref_t");
        let got_idx = db.query(&q_idx, &[]).unwrap();
        let got_ref = db.query(&q_ref, &[]).unwrap();
        let vals_idx: Vec<_> = got_idx.iter().map(|t| t.values.clone()).collect();
        let vals_ref: Vec<_> = got_ref.iter().map(|t| t.values.clone()).collect();
        assert_eq!(vals_idx.len(), vals_ref.len(), "row count mismatch for `{q_idx}`");
        if q_idx.contains("SELECT score ") {
            assert_eq!(vals_idx, vals_ref, "ordered scores mismatch for `{q_idx}`");
        }
    }

    let explain = db
        .query(
            "EXPLAIN SELECT id, score FROM idx_t WHERE score >= 10 AND score <= 50 ORDER BY score DESC LIMIT 5",
            &[],
        )
        .unwrap();
    let explain_txt: String = explain
        .iter()
        .filter_map(|r| r.values.first().map(ToString::to_string))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        explain_txt.contains("Index") || explain_txt.contains("TopK") || explain_txt.contains("idx_t_score"),
        "expected index TopK plan in EXPLAIN, got:\n{explain_txt}"
    );
}

#[test]
fn m3_parallel_simd_aggregates_narrow_rows_and_overflow() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE big_nums (id BIGINT PRIMARY KEY, v INT)")
        .unwrap();

    let mut expected_count_all: i64 = 0;
    let mut expected_count_v: i64 = 0;
    let mut expected_sum: i128 = 0;
    let mut batch_sql = String::with_capacity(64 * 1024);

    // 68,000 narrow rows before ALTER TABLE ADD COLUMN.
    for chunk_start in (1..=68_000_i64).step_by(1000) {
        batch_sql.clear();
        batch_sql.push_str("INSERT INTO big_nums VALUES ");
        for id in chunk_start..(chunk_start + 1000) {
            if id > chunk_start {
                batch_sql.push(',');
            }
            if id % 10 == 0 {
                batch_sql.push_str(&format!("({id}, NULL)"));
            } else {
                let v = (id % 200) - 50;
                batch_sql.push_str(&format!("({id}, {v})"));
                expected_count_v += 1;
                expected_sum += i128::from(v);
            }
            expected_count_all += 1;
        }
        db.execute(&batch_sql).unwrap();
    }

    db.execute("ALTER TABLE big_nums ADD COLUMN extra INT DEFAULT 5")
        .unwrap();

    // 2,000 wide rows after ADD COLUMN (total 70,000 > 65,536 parallel threshold).
    for chunk_start in (68_001..=70_000_i64).step_by(1000) {
        batch_sql.clear();
        batch_sql.push_str("INSERT INTO big_nums VALUES ");
        for id in chunk_start..(chunk_start + 1000) {
            if id > chunk_start {
                batch_sql.push(',');
            }
            let v = (id % 50) + 1;
            batch_sql.push_str(&format!("({id}, {v}, 7)"));
            expected_count_all += 1;
            expected_count_v += 1;
            expected_sum += i128::from(v);
        }
        db.execute(&batch_sql).unwrap();
    }

    let rows = db
        .query("SELECT COUNT(*), COUNT(v), SUM(v), AVG(v) FROM big_nums", &[])
        .unwrap();
    assert_eq!(rows[0].values[0], Value::Int8(expected_count_all));
    assert_eq!(rows[0].values[1], Value::Int8(expected_count_v));
    match &rows[0].values[2] {
        Value::Int8(s) => assert_eq!(i128::from(*s), expected_sum),
        Value::Numeric(s) => assert_eq!(s, &expected_sum.to_string()),
        other => panic!("unexpected SUM(v) value: {other:?}"),
    }
    let avg_got = match &rows[0].values[3] {
        Value::Float8(f) => *f,
        Value::Numeric(s) => s.parse::<f64>().unwrap(),
        other => panic!("unexpected AVG(v) value: {other:?}"),
    };
    let expected_avg = (expected_sum as f64) / (expected_count_v as f64);
    assert!((avg_got - expected_avg).abs() < 1e-6);

    // INT4 SUM overflow promotion (> i32::MAX promoted to Int8) and BIGINT SUM overflow contract.
    db.execute("CREATE TABLE int4_ov (id INT PRIMARY KEY, x INT)").unwrap();
    let half_i32 = i32::MAX / 2;
    db.execute(&format!(
        "INSERT INTO int4_ov VALUES (1, {half_i32}), (2, {half_i32}), (3, {half_i32}), (4, {half_i32})"
    ))
    .unwrap();
    let i4_rows = db.query("SELECT SUM(x) FROM int4_ov", &[]).unwrap();
    assert_eq!(i4_rows[0].values[0], Value::Int8(i64::from(half_i32) * 4));

    db.execute("CREATE TABLE big_ov (id INT PRIMARY KEY, b BIGINT)")
        .unwrap();
    let half = i64::MAX / 2;
    db.execute(&format!(
        "INSERT INTO big_ov VALUES (1, {half}), (2, {half}), (3, {half}), (4, {half})"
    ))
    .unwrap();
    let ov_err = db.query("SELECT SUM(b) FROM big_ov", &[]).unwrap_err();
    assert!(
        ov_err.to_string().contains("BIGINT SUM"),
        "unexpected BIGINT overflow error: {ov_err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn projected_pk_fast_select_text_binary_and_cache_invalidation() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE pgbench_accounts (aid INT PRIMARY KEY, bid INT, abalance INT, filler TEXT)")
        .unwrap();
    db.execute("INSERT INTO pgbench_accounts VALUES (1, 1, 100, 'a'), (2, 1, 250, 'b'), (3, 2, -50, 'c')")
        .unwrap();

    // Embedded path (literal & params)
    let r1 = db
        .query("SELECT abalance FROM pgbench_accounts WHERE aid = 2", &[])
        .unwrap();
    assert_eq!(r1.len(), 1);
    assert_eq!(r1[0].values, vec![Value::Int4(250)]);

    let r2 = db
        .query_params(
            "SELECT aid, abalance FROM pgbench_accounts WHERE aid = $1",
            &[Value::Int4(3)],
        )
        .unwrap();
    assert_eq!(r2[0].values, vec![Value::Int4(3), Value::Int4(-50)]);

    // Wire extended protocol (binary int4 bind & result) and simple query
    let port = serve_pg(Arc::clone(&db)).await;
    let client = connect_pg(port, "postgres").await;

    let stmt = client
        .prepare("SELECT abalance FROM pgbench_accounts WHERE aid = $1")
        .await
        .unwrap();
    let row = client.query_one(&stmt, &[&2i32]).await.unwrap();
    assert_eq!(row.get::<_, i32>(0), 250);
    assert!(client.query_opt(&stmt, &[&999_999i32]).await.unwrap().is_none());

    // Update via fast UPDATE and verify immediate projected read invalidates stale RowCache entry.
    db.execute("UPDATE pgbench_accounts SET abalance = 777 WHERE aid = 2")
        .unwrap();
    let updated = client.query_one(&stmt, &[&2i32]).await.unwrap();
    assert_eq!(updated.get::<_, i32>(0), 777);

    // Simple query qualified column order + fallback checks
    let simple = client
        .simple_query("SELECT pgbench_accounts.abalance, aid FROM pgbench_accounts WHERE aid = 2")
        .await
        .unwrap();
    let simple_vals: Vec<_> = simple
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some((r.get(0).unwrap().to_string(), r.get(1).unwrap().to_string())),
            _ => None,
        })
        .collect();
    assert_eq!(simple_vals, vec![("777".to_string(), "2".to_string())]);
}
