#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Integration tests covering M5-L1 (`p3-storage-mem`) deliverables:
//! - D1 (`stor-13`, `stor-14`): in-memory `default` CF / `batched_multi_get_cf`,
//!   compression parity, fresh-vs-existing `elide_latest_version` behavior.
//! - D2 (`stor-8..11`): `MemoryBudget` tracking and `DROP`/`TRUNCATE` cache
//!   invalidation, plus streaming PG-wire `COPY FROM STDIN` (`> 32,768` rows)
//!   and atomic multi-batch rollback on error.
//! - D3 (`wire-12`): per-session `search_path` isolation and non-superuser / RLS
//!   fast-path enforcement on Simple & Extended PG wire protocols.
//! - D4 (`N-L17` Phase 1): `RowFormatV2` encoding, dual-read compatibility across
//!   reopen (`row_format_v2 = true` -> `false`), and magic prefix check.
//! - D5 (`F1-T1-04`): PG wire Simple & Extended `EXPLAIN ANALYZE`,
//!   `EXPLAIN (ANALYZE true)`, and `EXPLAIN SELECT 'ANALYZE'`.

use heliosdb_nano::config::CompressionType;
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::storage::row_format_v2::ROW_FORMAT_V2_MAGIC;
use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

const TIMEOUT: Duration = Duration::from_secs(20);

fn as_i64(v: &Value) -> i64 {
    match v {
        Value::Int2(x) => i64::from(*x),
        Value::Int4(x) => i64::from(*x),
        Value::Int8(x) => *x,
        other => panic!("expected integer Value, got {other:?}"),
    }
}

async fn serve_pg(db: Arc<EmbeddedDatabase>) -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local_addr");
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(addr), db).expect("PgServer::new");
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    addr
}

async fn connect_pg(addr: SocketAddr, user: &str) -> Client {
    let conn = format!("host=127.0.0.1 port={} user={user} dbname=postgres", addr.port());
    let (client, connection) = timeout(TIMEOUT, tokio_postgres::connect(&conn, NoTls))
        .await
        .expect("connect timeout")
        .expect("tokio_postgres connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

async fn simple_scalar(client: &Client, sql: &str) -> String {
    let msgs = timeout(TIMEOUT, client.simple_query(sql))
        .await
        .expect("simple_query timeout")
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    for msg in msgs {
        if let SimpleQueryMessage::Row(row) = msg {
            return row.get(0).unwrap_or_default().to_string();
        }
    }
    panic!("`{sql}` returned no row");
}

#[derive(Debug, Default)]
struct RawCopyOutcome {
    tag: Option<String>,
    error_code: Option<String>,
    error_message: Option<String>,
}

struct RawPg {
    stream: tokio::net::TcpStream,
}

impl RawPg {
    async fn connect(addr: SocketAddr) -> Self {
        let stream = timeout(TIMEOUT, tokio::net::TcpStream::connect(addr))
            .await
            .expect("tcp connect timeout")
            .expect("tcp connect");
        let mut pg = Self { stream };
        let mut payload = 196_608_i32.to_be_bytes().to_vec();
        payload.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
        let total_len = i32::try_from(4 + payload.len()).expect("startup payload fits i32");
        pg.stream.write_all(&total_len.to_be_bytes()).await.unwrap();
        pg.stream.write_all(&payload).await.unwrap();
        pg.stream.flush().await.unwrap();
        loop {
            let (tag, _body) = pg.read_frame().await;
            if tag == b'Z' {
                break;
            }
        }
        pg
    }

    async fn read_frame(&mut self) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        timeout(TIMEOUT, self.stream.read_exact(&mut hdr))
            .await
            .expect("frame header timeout")
            .expect("frame header");
        let tag = hdr[0];
        let len = usize::try_from(i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]))
            .expect("frame len non-negative");
        let body_len = len.saturating_sub(4);
        let mut body = vec![0u8; body_len];
        if body_len > 0 {
            timeout(TIMEOUT, self.stream.read_exact(&mut body))
                .await
                .expect("frame body timeout")
                .expect("frame body");
        }
        (tag, body)
    }

    async fn send_frame(&mut self, tag: u8, payload: &[u8]) {
        let len = i32::try_from(4 + payload.len()).expect("frame payload fits i32");
        self.stream.write_u8(tag).await.unwrap();
        self.stream.write_all(&len.to_be_bytes()).await.unwrap();
        if !payload.is_empty() {
            self.stream.write_all(payload).await.unwrap();
        }
    }

    fn parse_error(body: &[u8]) -> (Option<String>, Option<String>) {
        let mut code = None;
        let mut msg = None;
        let mut idx = 0usize;
        while idx < body.len() {
            let field = body[idx];
            idx += 1;
            if field == 0 {
                break;
            }
            let end = body[idx..].iter().position(|&b| b == 0).unwrap_or(0) + idx;
            let text = String::from_utf8_lossy(&body[idx..end]).into_owned();
            if field == b'C' {
                code = Some(text);
            } else if field == b'M' {
                msg = Some(text);
            }
            idx = end + 1;
        }
        (code, msg)
    }

    async fn copy_from_stdin_chunks(&mut self, sql: &str, chunks: &[&[u8]]) -> RawCopyOutcome {
        let mut q = sql.as_bytes().to_vec();
        q.push(0);
        self.send_frame(b'Q', &q).await;
        self.stream.flush().await.unwrap();

        let mut outcome = RawCopyOutcome::default();
        loop {
            let (tag, body) = self.read_frame().await;
            match tag {
                b'G' => {
                    for chunk in chunks {
                        self.send_frame(b'd', chunk).await;
                    }
                    self.send_frame(b'c', &[]).await;
                    self.stream.flush().await.unwrap();
                }
                b'C' => {
                    let s = String::from_utf8_lossy(&body).trim_end_matches('\0').to_string();
                    outcome.tag = Some(s);
                }
                b'E' => {
                    let (code, msg) = Self::parse_error(&body);
                    outcome.error_code = code;
                    outcome.error_message = msg;
                }
                b'Z' => break,
                _ => {}
            }
        }
        outcome
    }
}

// ---------------------------------------------------------------------------
// D1 (stor-13): in-memory default CF handle + batched reads + compression
// ---------------------------------------------------------------------------

#[test]
fn stor13_memory_mode_opens_default_cf_and_handles_batched_reads() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    assert!(
        db.storage
            .db()
            .cf_handle(rocksdb::DEFAULT_COLUMN_FAMILY_NAME)
            .is_some(),
        "in-memory store must expose default CF handle so batched_multi_get_cf runs"
    );

    db.execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)").unwrap();
    for i in 1..=100 {
        db.execute(&format!("INSERT INTO items VALUES ({i}, 'row-{i}')"))
            .unwrap();
    }

    let rows = db
        .query(
            "SELECT id, name FROM items WHERE id IN (1, 17, 42, 99, 999) ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(as_i64(&rows[0].values[0]), 1);
    assert_eq!(as_i64(&rows[1].values[0]), 17);
    assert_eq!(as_i64(&rows[2].values[0]), 42);
    assert_eq!(as_i64(&rows[3].values[0]), 99);
}

#[tokio::test(flavor = "multi_thread")]
async fn stor13_bulk_copy_respects_lz4_compression_and_filters() {
    let dir = TempDir::new().unwrap();
    let mut config = Config::default();
    config.storage.path = Some(dir.path().to_path_buf());
    config.storage.memory_only = false;
    config.storage.compression = CompressionType::Lz4;
    config.storage.version_gc_interval_secs = Some(0);

    let db = Arc::new(EmbeddedDatabase::with_config(config).unwrap());
    db.execute("CREATE TABLE bulk_lz4 (id INT PRIMARY KEY, payload TEXT)")
        .unwrap();

    let addr = serve_pg(Arc::clone(&db)).await;
    let mut pg = RawPg::connect(addr).await;

    let mut csv = String::with_capacity(512 * 1024);
    for i in 1..=17_000 {
        let _ = writeln!(csv, "{i}\tpayload-{i}");
    }
    let out = pg
        .copy_from_stdin_chunks("COPY bulk_lz4 FROM STDIN", &[csv.as_bytes()])
        .await;
    assert_eq!(out.error_code, None, "COPY failed: {out:?}");
    assert_eq!(out.tag.as_deref(), Some("COPY 17000"));

    let present = db
        .query("SELECT payload FROM bulk_lz4 WHERE id = 16500", &[])
        .unwrap();
    assert_eq!(present.len(), 1);
    assert_eq!(present[0].values[0], Value::String("payload-16500".to_string()));

    let missing = db
        .query("SELECT payload FROM bulk_lz4 WHERE id = 999999", &[])
        .unwrap();
    assert_eq!(missing.len(), 0);
}

// ---------------------------------------------------------------------------
// D1 (stor-14): fresh store defaults elision ON; legacy existing stores keep
// existing non-eliding behavior unless elide_latest_version_on_existing = true
// ---------------------------------------------------------------------------

#[test]
fn stor14_fresh_store_defaults_to_elision_and_preserves_legacy_existing_store() {
    // 1) Fresh store with Config::default() enables elide_latest_version = true.
    let fresh_dir = TempDir::new().unwrap();
    let mut fresh_cfg = Config::default();
    fresh_cfg.storage.path = Some(fresh_dir.path().to_path_buf());
    fresh_cfg.storage.memory_only = false;
    fresh_cfg.storage.version_gc_interval_secs = Some(0);
    assert!(
        fresh_cfg.storage.elide_latest_version,
        "StorageConfig::default() should default elide_latest_version to true"
    );
    let fresh_db = EmbeddedDatabase::with_config(fresh_cfg).unwrap();
    fresh_db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)").unwrap();
    for i in 1..=10 {
        fresh_db
            .execute(&format!("INSERT INTO t VALUES ({i}, {})", i * 10))
            .unwrap();
    }
    let fresh_stats = fresh_db.version_storage_stats().unwrap();
    assert_eq!(
        fresh_stats.version_keys, 0,
        "fresh store should elide latest version by default"
    );
    drop(fresh_db);

    // 2) Legacy existing store created with elide_latest_version = false lacks sentinel.
    let legacy_dir = TempDir::new().unwrap();
    {
        let mut cfg = Config::default();
        cfg.storage.path = Some(legacy_dir.path().to_path_buf());
        cfg.storage.memory_only = false;
        cfg.storage.elide_latest_version = false;
        cfg.storage.version_gc_interval_secs = Some(0);
        let db = EmbeddedDatabase::with_config(cfg).unwrap();
        db.execute("CREATE TABLE legacy_t (id INT PRIMARY KEY, v INT)").unwrap();
        db.execute("INSERT INTO legacy_t VALUES (1, 10)").unwrap();
        assert!(db.version_storage_stats().unwrap().version_keys >= 1);
    }

    // Reopen with Config::default() (`elide_latest_version = true`,
    // `elide_latest_version_on_existing = false`): legacy store stays non-eliding.
    let baseline_v_keys: u64;
    {
        let mut cfg = Config::default();
        cfg.storage.path = Some(legacy_dir.path().to_path_buf());
        cfg.storage.memory_only = false;
        cfg.storage.version_gc_interval_secs = Some(0);
        let db = EmbeddedDatabase::with_config(cfg).unwrap();
        let before = db.version_storage_stats().unwrap().version_keys;
        db.execute("INSERT INTO legacy_t VALUES (2, 20)").unwrap();
        let after = db.version_storage_stats().unwrap().version_keys;
        assert!(
            after > before,
            "existing store without sentinel must stay non-eliding by default (before={before}, after={after})"
        );
        baseline_v_keys = after;
    }

    // Reopen with explicit opt-in `elide_latest_version_on_existing = true`: new writes elide.
    {
        let mut cfg = Config::default();
        cfg.storage.path = Some(legacy_dir.path().to_path_buf());
        cfg.storage.memory_only = false;
        cfg.storage.elide_latest_version_on_existing = true;
        cfg.storage.version_gc_interval_secs = Some(0);
        let db = EmbeddedDatabase::with_config(cfg).unwrap();
        db.execute("INSERT INTO legacy_t VALUES (3, 30)").unwrap();
        let after_opt_in = db.version_storage_stats().unwrap().version_keys;
        assert_eq!(
            after_opt_in, baseline_v_keys,
            "elide_latest_version_on_existing=true must enable elision on existing stores"
        );
        let rows = db.query("SELECT id, v FROM legacy_t ORDER BY id", &[]).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(as_i64(&rows[0].values[1]), 10);
        assert_eq!(as_i64(&rows[1].values[1]), 20);
        assert_eq!(as_i64(&rows[2].values[1]), 30);
    }
}

// ---------------------------------------------------------------------------
// D2 (stor-8, stor-9, stor-11): MemoryBudget tracking & DDL cache invalidation
// ---------------------------------------------------------------------------

#[test]
fn stor8_stor9_stor11_memory_budget_tracks_usage_and_ddl_frees_caches() {
    let mut cfg = Config::in_memory();
    cfg.storage.cache_size = 16 * 1024 * 1024;
    cfg.storage.version_gc_interval_secs = Some(0);
    let db = EmbeddedDatabase::with_config(cfg).unwrap();

    let init_snap = db.storage.memory_budget_snapshot();
    assert_eq!(init_snap.total_budget_bytes, 16 * 1024 * 1024);
    assert!(init_snap.rocksdb_block_cache_budget_bytes > 0);
    assert!(init_snap.rocksdb_write_buffer_budget_bytes > 0);
    assert!(init_snap.row_cache_budget_bytes > 0);
    assert!(init_snap.escrow_cache_budget_bytes > 0);
    assert!(init_snap.smfi_slab_budget_bytes > 0);
    assert!(init_snap.conflict_budget_bytes > 0);

    db.execute("CREATE TABLE cached_t (id INT PRIMARY KEY, body TEXT)")
        .unwrap();
    for i in 1..=20 {
        db.execute(&format!("INSERT INTO cached_t VALUES ({i}, 'val-{i}')"))
            .unwrap();
    }
    for i in 1..=20 {
        let rows = db
            .query(&format!("SELECT * FROM cached_t WHERE id = {i}"), &[])
            .unwrap();
        assert_eq!(rows.len(), 1);
    }

    let stats_populated = db.storage.row_cache().stats();
    let snap_populated = db.storage.memory_budget_snapshot();
    assert!(
        stats_populated.current_entries > 0 || stats_populated.current_bytes > 0,
        "RowCache should track cached entries/bytes after PK lookups: {stats_populated:?}"
    );
    assert_eq!(
        snap_populated.row_cache_used_bytes as u64, stats_populated.current_bytes,
        "MemoryBudget row_cache_used_bytes should mirror RowCache current_bytes"
    );

    db.execute("TRUNCATE TABLE cached_t").unwrap();
    let stats_after_trunc = db.storage.row_cache().stats();
    let snap_after_trunc = db.storage.memory_budget_snapshot();
    assert_eq!(
        stats_after_trunc.current_bytes, 0,
        "TRUNCATE TABLE must release RowCache bytes immediately"
    );
    assert_eq!(snap_after_trunc.row_cache_used_bytes, 0);
    assert_eq!(snap_after_trunc.escrow_cache_used_bytes, 0);

    db.execute("INSERT INTO cached_t VALUES (1, 'repopulated')").unwrap();
    let _ = db.query("SELECT body FROM cached_t WHERE id = 1", &[]).unwrap();
    db.execute("DROP TABLE cached_t").unwrap();
    let stats_after_drop = db.storage.row_cache().stats();
    let snap_after_drop = db.storage.memory_budget_snapshot();
    assert_eq!(
        stats_after_drop.current_bytes, 0,
        "DROP TABLE must release RowCache bytes immediately"
    );
    assert_eq!(snap_after_drop.row_cache_used_bytes, 0);
    assert_eq!(snap_after_drop.escrow_cache_used_bytes, 0);
}

// ---------------------------------------------------------------------------
// D2 (stor-10): streaming PG wire COPY FROM STDIN (> 32,768 rows) + rollback
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn stor10_pgwire_copy_from_stdin_streams_multi_batch_and_rolls_back_on_error() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE stream_items (id INT PRIMARY KEY, note TEXT)")
        .unwrap();
    let addr = serve_pg(Arc::clone(&db)).await;
    let mut pg = RawPg::connect(addr).await;

    // Exceed STREAM_BATCH_ROWS (32,768) across multiple CopyData chunks with CSV HEADER.
    let mut chunk1 = String::from("id,note\n");
    for i in 1..=18_000 {
        let _ = writeln!(chunk1, "{i},row-{i}");
    }
    let mut chunk2 = String::new();
    for i in 18_001..=35_000 {
        let _ = writeln!(chunk2, "{i},row-{i}");
    }
    let ok = pg
        .copy_from_stdin_chunks(
            "COPY stream_items (id, note) FROM STDIN WITH CSV HEADER",
            &[chunk1.as_bytes(), chunk2.as_bytes()],
        )
        .await;
    assert_eq!(ok.error_code, None, "streaming COPY failed: {ok:?}");
    assert_eq!(ok.tag.as_deref(), Some("COPY 35000"));

    let cnt = db.query("SELECT COUNT(*) FROM stream_items", &[]).unwrap();
    assert_eq!(as_i64(&cnt[0].values[0]), 35_000);

    // Second COPY flushes batch 0 (33,000 valid rows) then hits PK violation in batch 1.
    // Must roll back the entire COPY (count remains 35,000).
    let mut bad_batch = String::new();
    for i in 100_001..=133_000 {
        let _ = writeln!(bad_batch, "{i},pending-{i}");
    }
    bad_batch.push_str("1,duplicate-pk\n");
    let fail = pg
        .copy_from_stdin_chunks(
            "COPY stream_items (id, note) FROM STDIN WITH CSV",
            &[bad_batch.as_bytes()],
        )
        .await;
    assert!(
        fail.error_code.is_some(),
        "duplicate PK in batch 1 must fail the COPY: {fail:?}"
    );
    assert_eq!(fail.tag, None);

    let cnt_after_fail = db.query("SELECT COUNT(*) FROM stream_items", &[]).unwrap();
    assert_eq!(
        as_i64(&cnt_after_fail[0].values[0]),
        35_000,
        "failed multi-batch COPY must leave zero partial rows from batch 0"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stor10_streaming_copy_sst_art_claim_rollback_and_multi_index() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE stream_pk (id INT PRIMARY KEY, note TEXT)")
        .unwrap();
    db.execute("CREATE TABLE stream_multi (id INT PRIMARY KEY, code TEXT UNIQUE, note TEXT)")
        .unwrap();
    let addr = serve_pg(Arc::clone(&db)).await;
    let mut pg = RawPg::connect(addr).await;

    // 1. Duplicate PK between Batch 0 (200_005) and Batch 1 (row 33_001).
    let mut cross_dup = String::new();
    for i in 200_001..=233_000 {
        let _ = writeln!(cross_dup, "{i},b0-{i}");
    }
    cross_dup.push_str("200005,cross-batch-dup\n");
    let fail = pg
        .copy_from_stdin_chunks("COPY stream_pk (id, note) FROM STDIN WITH CSV", &[cross_dup.as_bytes()])
        .await;
    assert_eq!(fail.error_code.as_deref(), Some("23505"), "expected 23505: {fail:?}");
    let cnt = db.query("SELECT COUNT(*) FROM stream_pk", &[]).unwrap();
    assert_eq!(as_i64(&cnt[0].values[0]), 0, "cross-batch dup must leave 0 rows");
    db.execute("INSERT INTO stream_pk VALUES (200005, 'reused')")
        .expect("Batch 0 claimed PK must be released on rollback");

    // 2. Explicit BEGIN; COPY (> 32,768 rows); ROLLBACK; releases all claimed PKs.
    let client = connect_pg(addr, "postgres").await;
    client.batch_execute("BEGIN").await.unwrap();
    let mut tx_copy = String::new();
    for i in 300_001..=335_000 {
        let _ = writeln!(tx_copy, "{i},tx-{i}");
    }
    let sink = client
        .copy_in("COPY stream_pk (id, note) FROM STDIN WITH CSV")
        .await
        .unwrap();
    futures::pin_mut!(sink);
    use futures::SinkExt as _;
    sink.as_mut()
        .send(bytes::Bytes::from(tx_copy))
        .await
        .unwrap();
    let copied = sink.finish().await.unwrap();
    assert_eq!(copied, 35_000);
    client.batch_execute("ROLLBACK").await.unwrap();
    let cnt_after_rb = db.query("SELECT COUNT(*) FROM stream_pk", &[]).unwrap();
    assert_eq!(as_i64(&cnt_after_rb[0].values[0]), 1);
    db.execute("INSERT INTO stream_pk VALUES (300001, 'reused-after-rb')")
        .expect("rolled-back explicit COPY PK must be reusable");

    // 3. Multi-index table (PRIMARY KEY + UNIQUE secondary index): > 32,768 rows succeeds,
    //    then cross-batch UNIQUE violation in Batch 1 rolls back both PK and UNIQUE keys.
    let mut multi_ok = String::new();
    for i in 1..=35_000 {
        let _ = writeln!(multi_ok, "{i},code-{i},ok-{i}");
    }
    let ok = pg
        .copy_from_stdin_chunks(
            "COPY stream_multi (id, code, note) FROM STDIN WITH CSV",
            &[multi_ok.as_bytes()],
        )
        .await;
    assert_eq!(ok.error_code, None, "multi-index streaming COPY failed: {ok:?}");
    assert_eq!(ok.tag.as_deref(), Some("COPY 35000"));
    let multi_cnt = db.query("SELECT COUNT(*) FROM stream_multi", &[]).unwrap();
    assert_eq!(as_i64(&multi_cnt[0].values[0]), 35_000);

    let mut multi_bad = String::new();
    for i in 100_001..=133_000 {
        let _ = writeln!(multi_bad, "{i},code-{i},pend-{i}");
    }
    multi_bad.push_str("199999,code-100005,dup-unique\n");
    let bad = pg
        .copy_from_stdin_chunks(
            "COPY stream_multi (id, code, note) FROM STDIN WITH CSV",
            &[multi_bad.as_bytes()],
        )
        .await;
    assert_eq!(bad.error_code.as_deref(), Some("23505"), "expected 23505 on UNIQUE: {bad:?}");
    let multi_cnt_after = db.query("SELECT COUNT(*) FROM stream_multi", &[]).unwrap();
    assert_eq!(as_i64(&multi_cnt_after[0].values[0]), 35_000);
    db.execute("INSERT INTO stream_multi VALUES (100005, 'code-100005', 'reused-both')")
        .expect("both PK and UNIQUE keys from failed Batch 0 must be released");
}

// ---------------------------------------------------------------------------
// D3 (wire-12): per-session search_path isolation & non-superuser/RLS fast path
// ---------------------------------------------------------------------------

fn setup_wire12_fixture() -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE SCHEMA app").unwrap();
    db.execute("CREATE TABLE public.items (id INT PRIMARY KEY, val INT)")
        .unwrap();
    db.execute("CREATE TABLE app.items (id INT PRIMARY KEY, val INT)")
        .unwrap();
    db.execute("INSERT INTO public.items VALUES (1, 100)").unwrap();
    db.execute("INSERT INTO app.items VALUES (1, 200)").unwrap();

    db.execute("CREATE ROLE worker LOGIN").unwrap();
    db.execute("GRANT USAGE ON SCHEMA public TO worker").unwrap();
    db.execute("GRANT USAGE ON SCHEMA app TO worker").unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE ON public.items TO worker")
        .unwrap();
    db.execute("GRANT SELECT ON app.items TO worker").unwrap();

    db.execute("CREATE TABLE public.rls_t (id INT PRIMARY KEY, owner_tag TEXT)")
        .unwrap();
    db.execute("INSERT INTO public.rls_t VALUES (1, 'ok'), (2, 'secret')")
        .unwrap();
    db.execute("ALTER TABLE public.rls_t ENABLE ROW LEVEL SECURITY")
        .unwrap();
    db.execute("CREATE POLICY allow_ok ON public.rls_t FOR SELECT USING (owner_tag = 'ok')")
        .unwrap();
    db.execute("GRANT SELECT ON public.rls_t TO worker").unwrap();
    db
}

async fn assert_wire12_search_path_isolation(client_a: &Client, client_b: &Client) {
    // Authenticated non-superuser runs SELECT 1 and PK lookups on Simple + Extended paths.
    assert_eq!(simple_scalar(client_a, "SELECT 1").await, "1");
    let stmt_one = timeout(TIMEOUT, client_a.prepare("SELECT 1"))
        .await
        .unwrap()
        .unwrap();
    let row_one = timeout(TIMEOUT, client_a.query_one(&stmt_one, &[]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_one.get::<_, i32>(0), 1);

    assert_eq!(
        simple_scalar(client_a, "SELECT val FROM items WHERE id = 1").await,
        "100"
    );
    let stmt_get = timeout(TIMEOUT, client_a.prepare("SELECT val FROM items WHERE id = $1"))
        .await
        .unwrap()
        .unwrap();
    let row_a_before = timeout(TIMEOUT, client_a.query_one(&stmt_get, &[&1_i32]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_a_before.get::<_, i32>(0), 100);

    // Session B sets search_path TO app; Session A must remain unaffected!
    timeout(TIMEOUT, client_b.simple_query("SET search_path TO app"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        simple_scalar(client_b, "SELECT val FROM items WHERE id = 1").await,
        "200"
    );
    assert_eq!(
        simple_scalar(client_a, "SELECT val FROM items WHERE id = 1").await,
        "100",
        "Session B search_path must not leak into Session A simple fast path"
    );
    let row_a_after = timeout(TIMEOUT, client_a.query_one(&stmt_get, &[&1_i32]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row_a_after.get::<_, i32>(0),
        100,
        "Session B search_path must not poison Session A extended fast path"
    );
}

async fn assert_wire12_dml_and_revoke(admin: &Client, client_a: &Client) {
    // Fast DML for granted non-superuser, then REVOKE enforcement -> 42501.
    timeout(
        TIMEOUT,
        client_a.execute("INSERT INTO items VALUES ($1, $2)", &[&2_i32, &300_i32]),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(
        TIMEOUT,
        client_a.execute("UPDATE items SET val = $1 WHERE id = $2", &[&301_i32, &2_i32]),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        simple_scalar(client_a, "SELECT val FROM items WHERE id = 2").await,
        "301"
    );

    timeout(
        TIMEOUT,
        admin.execute("REVOKE INSERT ON public.items FROM worker", &[]),
    )
    .await
    .unwrap()
    .unwrap();
    let denied = timeout(
        TIMEOUT,
        client_a.execute("INSERT INTO items VALUES ($1, $2)", &[&3_i32, &400_i32]),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        denied.as_db_error().map(|e| e.code().code()),
        Some("42501"),
        "revoking INSERT must immediately take effect on extended fast path"
    );
}

async fn assert_wire12_rls_not_bypassed(client_a: &Client) {
    // RLS must NOT be bypassed by PK fast select.
    let visible_rls = timeout(TIMEOUT, client_a.query("SELECT id FROM rls_t WHERE id = 1", &[]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(visible_rls.len(), 1);
    let hidden_rls = timeout(TIMEOUT, client_a.query("SELECT id FROM rls_t WHERE id = 2", &[]))
        .await
        .unwrap()
        .unwrap();
    assert!(
        hidden_rls.is_empty(),
        "RLS policy must filter row 2 even on PK lookup"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn wire12_per_session_search_path_isolation_and_non_superuser_fast_paths() {
    let db = setup_wire12_fixture();
    let addr = serve_pg(Arc::clone(&db)).await;
    let admin = connect_pg(addr, "postgres").await;
    let client_a = connect_pg(addr, "worker").await;
    let client_b = connect_pg(addr, "worker").await;

    assert_wire12_search_path_isolation(&client_a, &client_b).await;
    assert_wire12_dml_and_revoke(&admin, &client_a).await;
    assert_wire12_rls_not_bypassed(&client_a).await;
}

// ---------------------------------------------------------------------------
// D4 (N-L17 Phase 1): RowFormatV2 write + dual-read across reopen
// ---------------------------------------------------------------------------

#[test]
fn nl17_phase1_row_format_v2_roundtrip_and_dual_read_across_reopen() {
    let dir = TempDir::new().unwrap();
    {
        let mut cfg = Config::default();
        cfg.storage.path = Some(dir.path().to_path_buf());
        cfg.storage.memory_only = false;
        cfg.storage.row_format_v2 = true;
        cfg.storage.version_gc_interval_secs = Some(0);
        let db = EmbeddedDatabase::with_config(cfg).unwrap();

        db.execute("CREATE TABLE v2_t (id INT PRIMARY KEY, name TEXT, score FLOAT8, ok BOOLEAN)")
            .unwrap();
        db.execute("INSERT INTO v2_t VALUES (1, 'alpha', 3.5, true), (2, 'beta', NULL, false)")
            .unwrap();
        db.execute("UPDATE v2_t SET name = 'alpha-2' WHERE id = 1").unwrap();

        let rows = db
            .query("SELECT id, name, score, ok FROM v2_t ORDER BY id", &[])
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].values[1], Value::String("alpha-2".to_string()));
        assert_eq!(rows[1].values[2], Value::Null);
        assert_eq!(rows[1].values[3], Value::Boolean(false));

        let rocks = db.storage.db();
        let mut found_v2_magic = false;
        for item in rocks.iterator(rocksdb::IteratorMode::From(
            b"data:v2_t:",
            rocksdb::Direction::Forward,
        )) {
            let (k, v) = item.unwrap();
            if !k.starts_with(b"data:v2_t:") {
                break;
            }
            if v.starts_with(&ROW_FORMAT_V2_MAGIC) {
                found_v2_magic = true;
            }
        }
        assert!(
            found_v2_magic,
            "data: values written with row_format_v2=true must carry ROW_FORMAT_V2_MAGIC"
        );
    }

    // Reopen with row_format_v2 = false (default), insert a V1 row, and dual-read both V2 + V1.
    {
        let mut cfg = Config::default();
        cfg.storage.path = Some(dir.path().to_path_buf());
        cfg.storage.memory_only = false;
        cfg.storage.row_format_v2 = false;
        cfg.storage.version_gc_interval_secs = Some(0);
        let db = EmbeddedDatabase::with_config(cfg).unwrap();
        db.execute("INSERT INTO v2_t VALUES (3, 'gamma-v1', 9.25, true)")
            .unwrap();

        let rows = db
            .query("SELECT id, name, score, ok FROM v2_t ORDER BY id", &[])
            .unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].values[1], Value::String("alpha-2".to_string()));
        assert_eq!(rows[1].values[2], Value::Null);
        assert_eq!(rows[2].values[1], Value::String("gamma-v1".to_string()));
    }
}

// ---------------------------------------------------------------------------
// D5 (F1-T1-04): PG wire Simple & Extended Query EXPLAIN ANALYZE
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn f1_t1_04_pgwire_simple_and_extended_explain_analyze() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE explain_items (id INT PRIMARY KEY, label TEXT)")
        .unwrap();
    db.execute("INSERT INTO explain_items VALUES (1, 'one'), (2, 'two')")
        .unwrap();

    let addr = serve_pg(Arc::clone(&db)).await;
    let client = connect_pg(addr, "postgres").await;

    for sql in [
        "EXPLAIN SELECT * FROM explain_items WHERE id = 1",
        "EXPLAIN ANALYZE SELECT * FROM explain_items WHERE id = 1",
        "EXPLAIN (ANALYZE true) SELECT * FROM explain_items WHERE id = 1",
        "EXPLAIN SELECT 'ANALYZE'",
    ] {
        // Simple Query
        let simple_msgs = timeout(TIMEOUT, client.simple_query(sql))
            .await
            .expect("simple EXPLAIN timeout")
            .unwrap_or_else(|e| panic!("simple `{sql}` failed: {e}"));
        let simple_lines: Vec<String> = simple_msgs
            .iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => r.get(0).map(ToString::to_string),
                _ => None,
            })
            .collect();
        assert!(
            !simple_lines.is_empty(),
            "simple `{sql}` must return plan rows"
        );

        // Extended Query (Parse / Bind / Describe / Execute)
        let stmt = timeout(TIMEOUT, client.prepare(sql))
            .await
            .expect("prepare EXPLAIN timeout")
            .unwrap_or_else(|e| panic!("prepare `{sql}` failed: {e}"));
        let ext_rows = timeout(TIMEOUT, client.query(&stmt, &[]))
            .await
            .expect("execute EXPLAIN timeout")
            .unwrap_or_else(|e| panic!("extended `{sql}` failed: {e}"));
        assert!(
            !ext_rows.is_empty(),
            "extended `{sql}` must return plan rows"
        );
        let first_line: &str = ext_rows[0].get(0);
        assert!(
            !first_line.trim().is_empty(),
            "extended `{sql}` plan line must be non-empty"
        );
    }
}

// ---------------------------------------------------------------------------
// Iteration 2 Remediation Regression Tests
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn stor10_autocommit_unindexed_streaming_copy_preserves_trailing_batch() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE no_pk_t (id INT, note TEXT)").unwrap();
    let addr = serve_pg(Arc::clone(&db)).await;
    let mut pg = RawPg::connect(addr).await;

    // 32,768 (1 full SST batch with omitted rows_kv) + 100 (trailing < 16,384 batch) = 32,868 rows.
    let mut payload = String::new();
    for i in 1..=32_868 {
        let _ = writeln!(payload, "{i},row-{i}");
    }
    let ok = pg
        .copy_from_stdin_chunks("COPY no_pk_t (id, note) FROM STDIN WITH CSV", &[payload.as_bytes()])
        .await;
    assert_eq!(ok.error_code, None, "unindexed COPY failed: {ok:?}");
    assert_eq!(ok.tag.as_deref(), Some("COPY 32868"));

    let cnt = db.query("SELECT COUNT(*) FROM no_pk_t", &[]).unwrap();
    assert_eq!(
        as_i64(&cnt[0].values[0]),
        32_868,
        "autocommit streaming COPY must not drop prior PendingSstCopy batch on < 16384 trailing batch"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stor10_schema_qualified_multi_batch_copy_preserves_schema() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE SCHEMA copy_app").unwrap();
    db.execute("CREATE TABLE copy_app.items (id INT PRIMARY KEY, note TEXT)")
        .unwrap();
    let addr = serve_pg(Arc::clone(&db)).await;
    let mut pg = RawPg::connect(addr).await;

    let mut payload = String::new();
    for i in 1..=35_000 {
        let _ = writeln!(payload, "{i},item-{i}");
    }
    let ok = pg
        .copy_from_stdin_chunks(
            "COPY copy_app.items (id, note) FROM STDIN WITH CSV",
            &[payload.as_bytes()],
        )
        .await;
    assert_eq!(ok.error_code, None, "schema-qualified COPY failed: {ok:?}");
    assert_eq!(ok.tag.as_deref(), Some("COPY 35000"));

    let cnt = db.query("SELECT COUNT(*) FROM copy_app.items", &[]).unwrap();
    assert_eq!(as_i64(&cnt[0].values[0]), 35_000);
}

#[tokio::test(flavor = "multi_thread")]
async fn wire12_prepared_execute_enforces_revoke_immediately() {
    let db = setup_wire12_fixture();
    let addr = serve_pg(Arc::clone(&db)).await;
    let admin = connect_pg(addr, "postgres").await;
    let client = connect_pg(addr, "worker").await;

    // Also verify initial cache-miss in-txn PK SELECT obeys RLS.
    timeout(TIMEOUT, client.simple_query("BEGIN")).await.unwrap().unwrap();
    let rls_stmt = timeout(TIMEOUT, client.prepare("SELECT id FROM rls_t WHERE id = $1"))
        .await
        .unwrap()
        .unwrap();
    let hidden = timeout(TIMEOUT, client.query(&rls_stmt, &[&2_i32]))
        .await
        .unwrap()
        .unwrap();
    assert!(hidden.is_empty(), "in-txn cache-miss PK SELECT must not bypass RLS");
    timeout(TIMEOUT, client.simple_query("COMMIT")).await.unwrap().unwrap();

    // PREPARE -> EXECUTE fast path -> REVOKE -> EXECUTE must fail with 42501.
    timeout(
        TIMEOUT,
        client.simple_query("PREPARE p(INT) AS SELECT val FROM public.items WHERE id = $1"),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(simple_scalar(&client, "EXECUTE p(1)").await, "100");

    timeout(TIMEOUT, admin.execute("REVOKE SELECT ON public.items FROM worker", &[]))
        .await
        .unwrap()
        .unwrap();

    let err = timeout(TIMEOUT, client.simple_query("EXECUTE p(1)"))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        err.as_db_error().map(|e| e.code().code()),
        Some("42501"),
        "revoking SELECT must immediately reject EXECUTE p(1) on fast path"
    );
}

#[test]
fn nl17_phase1_row_format_v2_sql_paths_on_conflict_for_update_versions_between() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.memory_only = false;
    cfg.storage.row_format_v2 = true;
    cfg.storage.version_gc_interval_secs = Some(0);
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());

    db.execute("CREATE TABLE v2_sql (id INT PRIMARY KEY, name TEXT, qty INT)")
        .unwrap();
    db.execute("INSERT INTO v2_sql VALUES (1, 'v1', 10)").unwrap();
    let scn_before = db.storage.snapshot_manager().current_scn().saturating_sub(1);
    db.execute(
        "INSERT INTO v2_sql VALUES (1, 'v2', 20) ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, qty = EXCLUDED.qty",
    )
    .unwrap();
    let after_upsert = db.query("SELECT name, qty FROM v2_sql WHERE id = 1", &[]).unwrap();
    assert_eq!(after_upsert[0].values[0], Value::String("v2".to_string()));
    assert_eq!(as_i64(&after_upsert[0].values[1]), 20);

    let scn_after = db.storage.snapshot_manager().current_scn().saturating_sub(1);
    let versions = db
        .query(
            &format!("SELECT name, qty FROM v2_sql VERSIONS BETWEEN SCN {scn_before} AND SCN {scn_after} ORDER BY qty"),
            &[],
        )
        .unwrap();
    assert!(versions.len() >= 2, "VERSIONS BETWEEN must decode all V2 versions without dropping rows");

    // Trigger SELECT ... FOR UPDATE EPQ recheck against concurrent committed V2 update.
    let sid = db
        .create_session("v2_writer", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_for_session(sid, "UPDATE v2_sql SET name = 'v3', qty = 30 WHERE id = 1")
        .unwrap();
    let db_bg = Arc::clone(&db);
    let handle = std::thread::spawn(move || {
        db_bg
            .query("SELECT name, qty FROM v2_sql WHERE id = 1 FOR UPDATE", &[])
            .unwrap()
    });
    std::thread::sleep(Duration::from_millis(80));
    db.commit_transaction_for_session(sid).unwrap();
    let locked = handle.join().unwrap();
    assert_eq!(locked.len(), 1);
    assert_eq!(locked[0].values[0], Value::String("v3".to_string()));
    assert_eq!(as_i64(&locked[0].values[1]), 30);
}

#[test]
fn f15_t1_03_as_of_point_lookup_uses_index_and_stays_correct() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.memory_only = false;
    cfg.storage.time_travel_enabled = true;
    cfg.storage.version_gc_interval_secs = Some(0);
    let db = EmbeddedDatabase::with_config(cfg).unwrap();

    db.execute("CREATE TABLE asof_idx_t (id INT PRIMARY KEY, grp INT, payload TEXT, extra TEXT)")
        .unwrap();
    db.execute("BEGIN").unwrap();
    for i in 1..=2000 {
        db.execute(&format!(
            "INSERT INTO asof_idx_t VALUES ({i}, {}, 'p_{i}', 'e_{i}')",
            i % 10
        ))
        .unwrap();
    }
    db.execute("COMMIT").unwrap();

    std::thread::sleep(Duration::from_millis(1100));
    let snap_ts = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
    std::thread::sleep(Duration::from_millis(1100));

    // Mutate rows after snapshot: payload update, PK move, delete, insert.
    db.execute("UPDATE asof_idx_t SET payload = 'new_42' WHERE id = 42")
        .unwrap();
    db.execute("UPDATE asof_idx_t SET id = 9999 WHERE id = 100")
        .unwrap();
    db.execute("DELETE FROM asof_idx_t WHERE id = 200").unwrap();
    db.execute("INSERT INTO asof_idx_t VALUES (5000, 5, 'post', 'e_post')")
        .unwrap();

    let point = |id: i64| -> Option<String> {
        let rows = db
            .query(
                &format!("SELECT payload FROM asof_idx_t AS OF TIMESTAMP '{snap_ts}' WHERE id = {id}"),
                &[],
            )
            .unwrap();
        rows.first().map(|r| match &r.values[0] {
            Value::String(s) => s.clone(),
            other => panic!("expected string, got {other:?}"),
        })
    };

    assert_eq!(point(1).as_deref(), Some("p_1"));
    assert_eq!(point(42).as_deref(), Some("p_42"));
    assert_eq!(point(100).as_deref(), Some("p_100"));
    assert_eq!(point(9999), None);
    assert_eq!(point(200).as_deref(), Some("p_200"));
    assert_eq!(point(5000), None);

    // IN-list AS OF lookup
    let in_rows = db
        .query(
            &format!(
                "SELECT id, payload FROM asof_idx_t AS OF TIMESTAMP '{snap_ts}' WHERE id IN (1, 42, 100, 200, 5000, 9999) ORDER BY id"
            ),
            &[],
        )
        .unwrap();
    assert_eq!(in_rows.len(), 4);
    assert_eq!(as_i64(&in_rows[0].values[0]), 1);
    assert_eq!(as_i64(&in_rows[1].values[0]), 42);
    assert_eq!(as_i64(&in_rows[2].values[0]), 100);
    assert_eq!(as_i64(&in_rows[3].values[0]), 200);

    // Versioned schema evolution: DROP COLUMN after snapshot_ts still reads old column AS OF.
    db.execute("ALTER TABLE asof_idx_t DROP COLUMN extra").unwrap();
    let old_col = db
        .query(
            &format!("SELECT extra FROM asof_idx_t AS OF TIMESTAMP '{snap_ts}' WHERE id = 42"),
            &[],
        )
        .unwrap();
    assert_eq!(old_col.len(), 1);
    assert_eq!(old_col[0].values[0], Value::String("e_42".to_string()));

    // > 1024 modified rows triggers clean fallback scan while staying accurate.
    db.execute("UPDATE asof_idx_t SET payload = 'bulk' WHERE id <= 1150")
        .unwrap();
    assert_eq!(point(42).as_deref(), Some("p_42"));
    assert_eq!(point(200).as_deref(), Some("p_200"));
}

#[test]
fn f15_t1_03_as_of_range_scan_uses_index_and_streams_fallback() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.memory_only = false;
    cfg.storage.time_travel_enabled = true;
    cfg.storage.version_gc_interval_secs = Some(0);
    let db = EmbeddedDatabase::with_config(cfg).unwrap();

    db.execute("CREATE TABLE asof_rng_t (id INT PRIMARY KEY, grp INT, payload TEXT, extra TEXT)")
        .unwrap();
    db.execute("BEGIN").unwrap();
    for i in 1..=2000 {
        db.execute(&format!(
            "INSERT INTO asof_rng_t VALUES ({i}, {}, 'p_{i}', 'e_{i}')",
            i % 10
        ))
        .unwrap();
    }
    db.execute("COMMIT").unwrap();

    std::thread::sleep(Duration::from_millis(1100));
    let snap_ts = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
    std::thread::sleep(Duration::from_millis(1100));

    // Exercise every range-boundary mutation shape after snap_ts:
    // 1. In-range payload update (id = 42)
    db.execute("UPDATE asof_rng_t SET payload = 'new_42' WHERE id = 42")
        .unwrap();
    // 2. Moved-out-of-range PK update (45 -> 9999)
    db.execute("UPDATE asof_rng_t SET id = 9999 WHERE id = 45")
        .unwrap();
    // 3. Moved-into-range PK update (500 -> 45)
    db.execute("UPDATE asof_rng_t SET id = 45 WHERE id = 500")
        .unwrap();
    // 4. Deleted in range (id = 47)
    db.execute("DELETE FROM asof_rng_t WHERE id = 47").unwrap();
    // 5. Inserted into range after snap_ts (id = 48 was absent -> wait: 48 existed, so test < 15 with id = 0 and >= 1995 with id = 2005)
    db.execute("INSERT INTO asof_rng_t VALUES (0, 0, 'post_0', 'e_0'), (2005, 5, 'post_2005', 'e_2005')")
        .unwrap();

    let query_ids = |where_clause: &str| -> Vec<(i64, String)> {
        let rows = db
            .query(
                &format!("SELECT id, payload FROM asof_rng_t AS OF TIMESTAMP '{snap_ts}' WHERE {where_clause} ORDER BY id"),
                &[],
            )
            .unwrap();
        rows.into_iter()
            .map(|r| {
                let id = as_i64(&r.values[0]);
                let p = match &r.values[1] {
                    Value::String(s) => s.clone(),
                    other => panic!("expected string, got {other:?}"),
                };
                (id, p)
            })
            .collect()
    };

    // BETWEEN 40 AND 50
    let between_rows = query_ids("id BETWEEN 40 AND 50");
    let expected_between: Vec<(i64, String)> = (40..=50).map(|i| (i, format!("p_{i}"))).collect();
    assert_eq!(between_rows, expected_between);

    // >= 1995 (must exclude post-snapshot id = 2005)
    let ge_rows = query_ids("id >= 1995");
    let expected_ge: Vec<(i64, String)> = (1995..=2000).map(|i| (i, format!("p_{i}"))).collect();
    assert_eq!(ge_rows, expected_ge);

    // < 15 (must exclude post-snapshot id = 0)
    let lt_rows = query_ids("id < 15");
    let expected_lt: Vec<(i64, String)> = (1..=14).map(|i| (i, format!("p_{i}"))).collect();
    assert_eq!(lt_rows, expected_lt);

    // OR predicate (hits streaming Evaluator fallback path)
    let or_rows = query_ids("id = 42 OR id = 1999");
    assert_eq!(
        or_rows,
        vec![(42, "p_42".to_string()), (1999, "p_1999".to_string())]
    );

    // > 1024 modified rows triggers streaming scan_table_at_snapshot_filtered fallback while remaining exact.
    db.execute("UPDATE asof_rng_t SET payload = 'bulk' WHERE id BETWEEN 600 AND 1800")
        .unwrap();
    assert_eq!(query_ids("id BETWEEN 40 AND 50"), expected_between);
    assert_eq!(query_ids("id >= 1995"), expected_ge);
    assert_eq!(query_ids("id < 15"), expected_lt);
    assert_eq!(
        query_ids("id = 42 OR id = 1000"),
        vec![(42, "p_42".to_string()), (1000, "p_1000".to_string())]
    );

    // DROP COLUMN after snap_ts also routes cleanly through streaming fallback.
    db.execute("ALTER TABLE asof_rng_t DROP COLUMN extra").unwrap();
    let drop_col_rows = db
        .query(
            &format!(
                "SELECT id, extra FROM asof_rng_t AS OF TIMESTAMP '{snap_ts}' WHERE id BETWEEN 40 AND 42 ORDER BY id"
            ),
            &[],
        )
        .unwrap();
    assert_eq!(drop_col_rows.len(), 3);
    assert_eq!(drop_col_rows[2].values[1], Value::String("e_42".to_string()));
}

#[test]
fn f15_t2_04_edge_profile_write_buffer_flushes_promptly() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.memory_only = false;
    cfg.storage.cache_size = 64 * 1024 * 1024;
    cfg.storage.rocksdb_write_buffer_size = Some(16 * 1024 * 1024);
    cfg.storage.rocksdb_max_write_buffer_number = Some(2);
    cfg.storage.rocksdb_max_background_jobs = Some(2);
    cfg.storage.version_retention = Some("24h".to_string());
    cfg.storage.time_travel_enabled = true;
    cfg.storage.version_gc_interval_secs = Some(0);
    let db = EmbeddedDatabase::with_config(cfg).unwrap();

    db.execute("CREATE TABLE rr_diag (id INT PRIMARY KEY, pad TEXT)")
        .unwrap();
    for batch in 0..20 {
        let mut sql = String::from("INSERT INTO rr_diag VALUES ");
        for i in 0..1000 {
            if i > 0 {
                sql.push(',');
            }
            let _ = write!(sql, "({}, repeat('x', 1000))", batch * 1000 + i);
        }
        db.execute(&sql).unwrap();
    }

    for _ in 0..5 {
        db.execute("BEGIN ISOLATION LEVEL REPEATABLE READ").unwrap();
        db.execute("UPDATE rr_diag SET pad = repeat('y', 1000) WHERE id >= 0")
            .unwrap();
        db.execute("COMMIT").unwrap();
        let snap = db.storage.memory_budget_snapshot();
        assert!(
            snap.rocksdb_write_buffer_used_bytes <= snap.rocksdb_write_buffer_budget_bytes,
            "edge profile commit should flush oversized memtables promptly: {snap:?}"
        );
    }

    for c in 1..=50 {
        db.execute("BEGIN").unwrap();
        db.execute(&format!("UPDATE rr_diag SET pad = 'z' WHERE id = {}", c % 100))
            .unwrap();
        db.execute("COMMIT").unwrap();
    }
    let snap = db.storage.memory_budget_snapshot();
    let cr = db.storage.conflict_registry();
    assert_eq!(cr.tracked_keys(), 0);
    assert_eq!(cr.tracked_bytes(), 0);
    assert_eq!(snap.conflict_used_bytes, 0);
    assert!(
        snap.rocksdb_write_buffer_used_bytes <= snap.rocksdb_write_buffer_budget_bytes,
        "edge profile write buffer exceeded budget after small commits: {snap:?}"
    );
}
