#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

//! Cross-lane integration tests for M5-INT (Phase 3 Lanes 1–5 integration):
//! 1. RowFormatV2 (L1) x N-W03 Tenant CDC + N-L06 Live Migration + N-W06 GIN/ZoneMap + write_fast_row_change (L5).
//! 2. PG wire streaming COPY FROM STDIN (L1 stor-10) x Active N-W03 Tenant CDC (L5 needs_sst_commit_materialization).
//! 3. open_with_mode combining L1 MemoryBudget + RowFormatV2 + L5 DirectRedoLgwr crash recovery + F1-T1-04 + F1-T1-06 + F4-T2-01.

use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::storage::predicate_pushdown::{AnalyzedPredicate, PredicateOp};
use heliosdb_nano::storage::row_format_v2::ROW_FORMAT_V2_MAGIC;
use heliosdb_nano::storage::ArtIndexManager;
use heliosdb_nano::tenant::{CdcRetentionPolicy, ChangeType, IsolationMode, MigrationState, TenantContext};
use heliosdb_nano::{Config, EmbeddedDatabase, Tuple, Value};
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;
use tokio_postgres::{NoTls, SimpleQueryMessage};

const TIMEOUT: Duration = Duration::from_secs(20);

fn as_i64(v: &Value) -> i64 {
    match v {
        Value::Int2(x) => i64::from(*x),
        Value::Int4(x) => i64::from(*x),
        Value::Int8(x) => *x,
        other => panic!("expected integer Value, got {other:?}"),
    }
}

struct ChildGuard(Option<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut c) = self.0.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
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
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match tokio::net::TcpStream::connect(addr).await {
            Ok(stream) => {
                drop(stream);
                break;
            }
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            Err(e) => panic!("PgServer failed to become ready on {addr}: {e}"),
        }
    }
    addr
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

    async fn copy_from_stdin_chunks(
        &mut self,
        sql: &str,
        chunks: &[&[u8]],
        fail_msg: Option<&str>,
    ) -> RawCopyOutcome {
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
                    if let Some(err) = fail_msg {
                        let mut msg_bytes = err.as_bytes().to_vec();
                        msg_bytes.push(0);
                        self.send_frame(b'f', &msg_bytes).await;
                    } else {
                        self.send_frame(b'c', &[]).await;
                    }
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

#[test]
fn cross_lane_row_format_v2_tcdc_live_migration_gin_fast_dml() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.memory_only = false;
    cfg.storage.row_format_v2 = true;
    cfg.storage.version_gc_interval_secs = Some(0);
    let db = EmbeddedDatabase::with_config(cfg).unwrap();

    let src = db
        .tenant_manager
        .register_tenant("alpha".to_string(), IsolationMode::SchemaPerTenant);
    let tgt = db
        .tenant_manager
        .register_tenant("beta".to_string(), IsolationMode::SchemaPerTenant);
    db.tenant_manager.set_current_context(TenantContext {
        tenant_id: src.id,
        user_id: "integrator".to_string(),
        roles: Vec::new(),
        isolation_mode: IsolationMode::SchemaPerTenant,
    });

    db.execute("CREATE SCHEMA IF NOT EXISTS alpha").unwrap();
    db.execute("CREATE TABLE alpha.docs (id INT PRIMARY KEY, meta JSONB, score INT)")
        .unwrap();
    db.execute("CREATE INDEX idx_alpha_docs_meta_gin ON alpha.docs USING gin (meta)")
        .unwrap();

    // SQL INSERT / UPDATE / DELETE exercising RowFormatV2 + stage_txn_tcdc_events + apply_txn_commit_filter_updates.
    db.execute(
        "INSERT INTO alpha.docs VALUES \
         (1, '{\"role\":\"admin\",\"tier\":1}', 100), \
         (2, '{\"role\":\"user\",\"tier\":2}', 200), \
         (3, '{\"role\":\"admin\",\"tier\":3}', 300)",
    )
    .unwrap();
    db.execute("UPDATE alpha.docs SET meta = '{\"role\":\"admin\",\"tier\":20}', score = 250 WHERE id = 2")
        .unwrap();
    db.execute("DELETE FROM alpha.docs WHERE id = 3").unwrap();

    // Verify RowFormatV2 magic is actually written on disk for alpha.docs.
    let mut found_v2_magic = false;
    for item in db.storage.db().iterator(rocksdb::IteratorMode::From(
        b"data:alpha.docs:",
        rocksdb::Direction::Forward,
    )) {
        let (k, v) = item.unwrap();
        if !k.starts_with(b"data:alpha.docs:") {
            break;
        }
        if v.starts_with(&ROW_FORMAT_V2_MAGIC) {
            found_v2_magic = true;
            break;
        }
    }
    assert!(
        found_v2_magic,
        "alpha.docs rows must be encoded with ROW_FORMAT_V2_MAGIC"
    );

    // Exercise write_fast_row_change (both update_tuple_fast with V2 post_tuple decode AND delete_tuple_fast with post_tuple = None).
    let schema = db.storage.catalog().get_table_schema("alpha.docs").unwrap();
    let row_1_id = db
        .storage
        .art_indexes()
        .pk_index_lookup("alpha.docs", &ArtIndexManager::encode_key(&[Value::Int4(1)]))
        .expect("row 1 pk must exist in ART");
    let row_1_old = db
        .storage
        .get_row_by_pk_with_schema("alpha.docs", &Value::Int4(1), &schema)
        .unwrap()
        .expect("row 1 must exist");
    let row_1_new = Tuple::new(vec![
        Value::Int4(1),
        Value::String("{\"role\":\"admin\",\"fast\":true}".to_string()),
        Value::Int4(150),
    ]);
    db.storage
        .update_tuple_fast("alpha.docs", row_1_id, row_1_new, &row_1_old, &schema)
        .unwrap();

    let row_2_id = db
        .storage
        .art_indexes()
        .pk_index_lookup("alpha.docs", &ArtIndexManager::encode_key(&[Value::Int4(2)]))
        .expect("row 2 pk must exist in ART");
    let row_2_old = db
        .storage
        .get_row_by_pk_with_schema("alpha.docs", &Value::Int4(2), &schema)
        .unwrap()
        .expect("row 2 must exist");
    db.storage
        .delete_tuple_fast("alpha.docs", row_2_id, &row_2_old, &schema)
        .unwrap();

    // Verify N-W03 CDC log decoded RowFormatV2 payloads cleanly (no dropped events, and Delete has new_value == None).
    let log = db
        .tenant_manager
        .get_cdc_log(src.id)
        .expect("tenant CDC log must be populated");
    let inserts: Vec<_> = log
        .changes
        .iter()
        .filter(|e| e.table_name == "alpha.docs" && e.change_type == ChangeType::Insert)
        .collect();
    let updates: Vec<_> = log
        .changes
        .iter()
        .filter(|e| e.table_name == "alpha.docs" && e.change_type == ChangeType::Update)
        .collect();
    let deletes: Vec<_> = log
        .changes
        .iter()
        .filter(|e| e.table_name == "alpha.docs" && e.change_type == ChangeType::Delete)
        .collect();
    assert_eq!(inserts.len(), 3, "3 V2 inserts must produce 3 CDC insert events: {log:?}");
    assert_eq!(updates.len(), 2, "SQL + fast V2 updates must produce 2 CDC update events");
    assert_eq!(deletes.len(), 2, "SQL + fast V2 deletes must produce 2 CDC delete events");
    assert!(
        updates.iter().all(|e| e.new_values.is_some()),
        "V2 update CDC events must decode post_tuple via decode_row_auto"
    );
    assert!(
        deletes.iter().all(|e| e.new_values.is_none() && e.old_values.is_some()),
        "V2 delete CDC events (including write_fast_row_change delete) must emit post_tuple = None"
    );

    // Verify N-W06 GIN + zone-map pruning stay consistent with RowFormatV2 + fast DML.
    let hits_before = db.storage.gin_indexes().lookup_hits();
    let gin_rows = db
        .query(
            "SELECT id, score FROM alpha.docs WHERE meta @> '{\"role\":\"admin\"}' ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(gin_rows.len(), 1);
    assert_eq!(as_i64(&gin_rows[0].values[0]), 1);
    assert_eq!(as_i64(&gin_rows[0].values[1]), 150);
    assert!(
        db.storage.gin_indexes().lookup_hits() > hits_before,
        "GIN lookup must remain active after RowFormatV2 + fast DML"
    );

    db.storage.build_zone_maps_for_table("alpha.docs", 10).unwrap();
    let tuples = db.storage.scan_table_with_schema("alpha.docs", &schema).unwrap();
    let zm_pred = AnalyzedPredicate {
        column_name: "score".to_string(),
        column_index: 2,
        op: PredicateOp::Gt,
        value: Value::Int4(120),
        value2: None,
        value_list: Vec::new(),
        selectivity: 0.5,
        can_use_bloom: false,
        can_use_zone_map: true,
    };
    let pruned = db
        .storage
        .predicate_pushdown()
        .scan_with_pushdown("alpha.docs", tuples, &[zm_pred], &schema, None);
    assert_eq!(pruned.len(), 1);
    assert_eq!(as_i64(&pruned[0].values[0]), 1);

    // Verify N-L06 live migration + checksum parity on RowFormatV2 table.
    db.tenant_manager.clear_current_context();
    db.tenant_manager
        .start_migration(src.id, tgt.id)
        .expect("N-L06 live migration on RowFormatV2 table must succeed");
    let status = db
        .tenant_manager
        .get_migration_status(src.id, tgt.id)
        .expect("migration status recorded");
    assert_eq!(status.migration_state, MigrationState::Completed);
    assert!(status.source_checksum.is_some());
    assert_eq!(status.source_checksum, status.target_checksum);
    assert!(db
        .tenant_manager
        .verify_migration_consistency(src.id, tgt.id)
        .unwrap());

    let migrated = db
        .query("SELECT id, score FROM beta.docs ORDER BY id", &[])
        .unwrap();
    assert_eq!(migrated.len(), 1);
    assert_eq!(as_i64(&migrated[0].values[0]), 1);
    assert_eq!(as_i64(&migrated[0].values[1]), 150);
}

#[tokio::test(flavor = "multi_thread")]
async fn cross_lane_pgwire_streaming_copy_with_active_tenant_cdc() {
    // Use in-memory config (wal_enabled = false) with row_format_v2 = true so
    // Transaction::needs_sst_commit_materialization depends strictly on
    // `|| e.has_active_tenant_cdc()` to keep `rows_kv` and materialize `.sst` batches.
    let mut cfg = Config::in_memory();
    cfg.storage.row_format_v2 = true;
    cfg.storage.version_gc_interval_secs = Some(0);
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());

    let tenant = db
        .tenant_manager
        .register_tenant("copy_tenant".to_string(), IsolationMode::SharedSchema);
    db.tenant_manager.set_cdc_retention_policy(CdcRetentionPolicy {
        max_events_per_tenant: 100_000,
        max_bytes_per_tenant: 64 * 1024 * 1024,
        ttl_secs: None,
    });
    db.tenant_manager.set_current_context(TenantContext {
        tenant_id: tenant.id,
        user_id: "bulk_loader".to_string(),
        roles: Vec::new(),
        isolation_mode: IsolationMode::SharedSchema,
    });

    db.execute("CREATE TABLE copy_tcdc (id INT, tenant_id TEXT, note TEXT)")
        .unwrap();

    let addr = serve_pg(Arc::clone(&db)).await;
    let mut pg = RawPg::connect(addr).await;

    // 32,768 (1 full streaming SST batch) + 100 (< 16,384 trailing batch) = 32,868 rows.
    let mut ok_payload = String::new();
    for i in 1..=32_868 {
        let _ = writeln!(ok_payload, "{i},{},row-{i}", tenant.id);
    }
    let ok = pg
        .copy_from_stdin_chunks(
            "COPY copy_tcdc (id, tenant_id, note) FROM STDIN WITH CSV",
            &[ok_payload.as_bytes()],
            None,
        )
        .await;
    assert_eq!(ok.error_code, None, "streaming COPY with tenant CDC failed: {ok:?}");
    assert_eq!(ok.tag.as_deref(), Some("COPY 32868"));

    let cnt = db.query("SELECT COUNT(*) FROM copy_tcdc", &[]).unwrap();
    assert_eq!(as_i64(&cnt[0].values[0]), 32_868);

    let cdc_after_ok = db
        .tenant_manager
        .get_cdc_log(tenant.id)
        .expect("CDC log must contain materialized streaming COPY events");
    assert_eq!(
        cdc_after_ok.changes.len(),
        32_868,
        "needs_sst_commit_materialization + decode_row_auto must capture all 32,868 streamed rows"
    );
    assert!(
        cdc_after_ok
            .changes
            .iter()
            .all(|e| e.table_name == "copy_tcdc" && e.change_type == ChangeType::Insert && e.new_values.is_some()),
        "every streamed COPY CDC event must be a decoded Insert"
    );

    // Aborted streaming COPY (> 32,768 rows flushed to batch 0, then CopyFail 'f' frame)
    // must roll back cleanly with zero phantom rows and zero phantom CDC events.
    let mut abort_payload = String::new();
    for i in 40_001..=73_000 {
        let _ = writeln!(abort_payload, "{i},{},aborted-{i}", tenant.id);
    }
    let aborted = pg
        .copy_from_stdin_chunks(
            "COPY copy_tcdc (id, tenant_id, note) FROM STDIN WITH CSV",
            &[abort_payload.as_bytes()],
            Some("client aborted multi-batch COPY"),
        )
        .await;
    assert!(
        aborted.error_code.is_some(),
        "aborted COPY must return an ErrorResponse: {aborted:?}"
    );
    assert_eq!(aborted.tag, None);

    let cnt_after_abort = db.query("SELECT COUNT(*) FROM copy_tcdc", &[]).unwrap();
    assert_eq!(
        as_i64(&cnt_after_abort[0].values[0]),
        32_868,
        "aborted multi-batch COPY must not leave partial rows"
    );
    let cdc_after_abort = db.tenant_manager.get_cdc_log(tenant.id).unwrap();
    assert_eq!(
        cdc_after_abort.changes.len(),
        32_868,
        "aborted multi-batch COPY must produce zero phantom CDC events"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cross_lane_open_with_mode_memory_budget_v2_direct_redo_and_e2e2() {
    let bin = env!("CARGO_BIN_EXE_heliosdb-nano");
    let dir = TempDir::new().unwrap();
    let srv_dir = dir.path().join("unified_srv");
    let ready_file = dir.path().join("srv.ready");
    let cfg_path = dir.path().join("unified.toml");

    // Combine L1 (cache_size = 16 MiB MemoryBudget, row_format_v2 = true)
    // with L5 (durable_commit = true, wal_enabled = true -> DirectRedoLgwr).
    std::fs::write(
        &cfg_path,
        "[storage]\ncache_size = 16777216\nrow_format_v2 = true\ndurable_commit = true\nwal_enabled = true\n",
    )
    .unwrap();

    let child = Command::new(bin)
        .args([
            "start",
            "--data-dir",
            srv_dir.to_str().unwrap(),
            "--config",
            cfg_path.to_str().unwrap(),
            "--durable",
            "--port",
            "0",
            "--http-port",
            "0",
        ])
        .env("HELIOSDB_NANO_READY_FILE", &ready_file)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut guard = ChildGuard(Some(child));

    let sock = heliosdb_nano::admin::socket::default_socket_path(&srv_dir);
    let deadline = Instant::now() + Duration::from_secs(15);
    while (!ready_file.exists() || !heliosdb_nano::admin::client::is_listening(&sock)) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        heliosdb_nano::admin::client::is_listening(&sock),
        "admin socket did not become ready"
    );

    {
        let mut client =
            heliosdb_nano::admin::client::AdminClient::connect(&sock, heliosdb_nano::admin::BOOTSTRAP_SUPERUSER)
                .unwrap();
        client
            .simple_query("CREATE TABLE crash_v2 (id INT PRIMARY KEY, note TEXT)")
            .unwrap();
        client
            .simple_query("INSERT INTO crash_v2 VALUES (1, 'before_sigkill_v2'), (2, 'second_v2')")
            .unwrap();
        client
            .simple_query(
                "CREATE TABLE ja (id INT PRIMARY KEY, k INT); \
                 CREATE TABLE jb (id INT PRIMARY KEY, k INT); \
                 CREATE TABLE jc (k INT, flag INT); \
                 INSERT INTO ja VALUES (1, 10), (2, 20); \
                 INSERT INTO jb VALUES (1, 10), (2, 20); \
                 INSERT INTO jc VALUES (10, 1);",
            )
            .unwrap();
    }

    // F1-T1-06: SIGKILL the durable server so committed data relies on <data_dir>/redo/ replay.
    let mut child = guard.0.take().unwrap();
    let _ = child.kill();
    let _ = child.wait();
    assert!(srv_dir.join("redo").is_dir(), "durable server must create redo directory");

    // Reopen via EmbeddedDatabase::with_config exercising open_with_mode reconciliation
    // (MemoryBudget + is_existing_store + preflight_existing_store(..., direct_redo_active) + DirectRedoLgwr tail).
    let mut reopen_cfg = Config::default();
    reopen_cfg.storage.path = Some(srv_dir.clone());
    reopen_cfg.storage.memory_only = false;
    reopen_cfg.storage.cache_size = 16 * 1024 * 1024;
    reopen_cfg.storage.row_format_v2 = true;
    reopen_cfg.storage.durable_commit = true;
    reopen_cfg.storage.wal_enabled = true;
    reopen_cfg.storage.direct_redo_lgwr = Some(true);
    reopen_cfg.storage.version_gc_interval_secs = Some(0);
    let db = Arc::new(EmbeddedDatabase::with_config(reopen_cfg).unwrap());

    let budget = db.storage.memory_budget_snapshot();
    assert_eq!(
        budget.total_budget_bytes,
        16 * 1024 * 1024,
        "L1 MemoryBudget must remain wired in open_with_mode alongside DirectRedoLgwr"
    );

    let recovered = db
        .query("SELECT id, note FROM crash_v2 ORDER BY id", &[])
        .unwrap();
    assert_eq!(recovered.len(), 2);
    assert_eq!(recovered[0].values[1], Value::String("before_sigkill_v2".to_string()));
    assert_eq!(recovered[1].values[1], Value::String("second_v2".to_string()));

    let mut found_v2_magic = false;
    for item in db.storage.db().iterator(rocksdb::IteratorMode::From(
        b"data:crash_v2:",
        rocksdb::Direction::Forward,
    )) {
        let (k, v) = item.unwrap();
        if !k.starts_with(b"data:crash_v2:") {
            break;
        }
        if v.starts_with(&ROW_FORMAT_V2_MAGIC) {
            found_v2_magic = true;
            break;
        }
    }
    assert!(
        found_v2_magic,
        "SIGKILL-recovered V2 rows must carry ROW_FORMAT_V2_MAGIC"
    );

    // Serve PG wire on the recovered unified engine and verify F1-T1-04 + F4-T2-01.
    let addr = serve_pg(Arc::clone(&db)).await;
    let conn = format!("host=127.0.0.1 port={} user=postgres dbname=postgres", addr.port());
    let (client, connection) = timeout(TIMEOUT, tokio_postgres::connect(&conn, NoTls))
        .await
        .unwrap()
        .unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });

    // F1-T1-04: PG wire Simple & Extended EXPLAIN ANALYZE on recovered V2 table.
    for sql in [
        "EXPLAIN ANALYZE SELECT * FROM crash_v2 WHERE id = 1",
        "EXPLAIN (ANALYZE true) SELECT * FROM crash_v2 WHERE id = 1",
    ] {
        let simple_msgs = timeout(TIMEOUT, client.simple_query(sql))
            .await
            .unwrap()
            .unwrap();
        let has_plan = simple_msgs
            .iter()
            .any(|m| matches!(m, SimpleQueryMessage::Row(r) if !r.get(0).unwrap_or_default().trim().is_empty()));
        assert!(has_plan, "simple `{sql}` must return plan rows");

        let stmt = timeout(TIMEOUT, client.prepare(sql)).await.unwrap().unwrap();
        let ext_rows = timeout(TIMEOUT, client.query(&stmt, &[]))
            .await
            .unwrap()
            .unwrap();
        assert!(!ext_rows.is_empty(), "extended `{sql}` must return plan rows");
    }

    // F4-T2-01: correlated EXISTS / NOT EXISTS in JOIN ... ON must fail with SQLSTATE 0A000.
    for bad_join in [
        "SELECT ja.id, jb.id FROM ja JOIN jb ON ja.id = jb.id AND EXISTS (SELECT 1 FROM jc WHERE jc.k = ja.k)",
        "SELECT ja.id, jb.id FROM ja LEFT JOIN jb ON ja.id = jb.id AND NOT EXISTS (SELECT 1 FROM jc WHERE jc.k = ja.k)",
    ] {
        let err = timeout(TIMEOUT, client.simple_query(bad_join))
            .await
            .unwrap()
            .unwrap_err();
        let db_err = err.as_db_error().expect("PG DbError expected for 0A000");
        assert_eq!(db_err.code().code(), "0A000", "expected SQLSTATE 0A000 for `{bad_join}`");
        assert!(
            db_err.message().contains("correlated subquery in JOIN ... ON is not supported"),
            "unexpected 0A000 message: {}",
            db_err.message()
        );
    }
}
