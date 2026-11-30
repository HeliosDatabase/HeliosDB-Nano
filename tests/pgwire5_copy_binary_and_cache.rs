#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::approx_constant
)]
//! Comprehensive PostgreSQL wire verification for binary `COPY`, session-isolated
//! wire result caching, binary parameter/result codecs, suspended portals,
//! pipelining error recovery, structured constraint error fields, and session
//! formatting GUCs.

use heliosdb_nano::config::Config;
use heliosdb_nano::protocol::postgres::result_cache::wire_result_cache_stats;
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::EmbeddedDatabase;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_postgres::{NoTls, SimpleQueryMessage};

async fn serve_db(db: Arc<EmbeddedDatabase>) -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local_addr");
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(addr), db).expect("PgServer");
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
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

struct RawPg {
    stream: tokio::net::TcpStream,
    startup_params: HashMap<String, String>,
    backend_pid: i32,
    secret_key: i32,
}

impl RawPg {
    async fn connect_with_params(port: u16, kv: &[(&str, &str)]) -> Result<Self, (String, String)> {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("tcp connect");
        let mut body = 196_608i32.to_be_bytes().to_vec();
        for (k, v) in kv {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut pkt = i32::try_from(body.len() + 4).unwrap().to_be_bytes().to_vec();
        pkt.extend_from_slice(&body);
        stream.write_all(&pkt).await.unwrap();

        let mut raw = Self {
            stream,
            startup_params: HashMap::new(),
            backend_pid: 0,
            secret_key: 0,
        };
        loop {
            let (tag, frame) = raw.read_frame().await;
            match tag {
                b'S' => {
                    let (k, v) = parse_param_status(&frame);
                    raw.startup_params.insert(k, v);
                }
                b'K' if frame.len() >= 8 => {
                    raw.backend_pid = i32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]);
                    raw.secret_key = i32::from_be_bytes([frame[4], frame[5], frame[6], frame[7]]);
                }
                b'E' => {
                    let fields = parse_error_fields(&frame);
                    let code = fields.get(&b'C').cloned().unwrap_or_default();
                    let msg = fields.get(&b'M').cloned().unwrap_or_default();
                    return Err((code, msg));
                }
                b'Z' => return Ok(raw),
                _ => {}
            }
        }
    }

    async fn connect(port: u16) -> Self {
        Self::connect_with_params(port, &[("user", "postgres"), ("database", "postgres")])
            .await
            .expect("startup ok")
    }

    async fn send(&mut self, tag: u8, payload: &[u8]) {
        let mut frame = Vec::with_capacity(5 + payload.len());
        frame.push(tag);
        frame.extend_from_slice(&i32::try_from(payload.len() + 4).unwrap().to_be_bytes());
        frame.extend_from_slice(payload);
        self.stream.write_all(&frame).await.unwrap();
    }

    async fn send_raw_bytes(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.unwrap();
    }

    async fn read_frame(&mut self) -> (u8, Vec<u8>) {
        let fut = async {
            let mut hdr = [0u8; 5];
            self.stream.read_exact(&mut hdr).await.expect("read frame header");
            let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
            let body_len = usize::try_from(len).unwrap().saturating_sub(4);
            let mut body = vec![0u8; body_len];
            if body_len > 0 {
                self.stream.read_exact(&mut body).await.expect("read frame body");
            }
            (hdr[0], body)
        };
        tokio::time::timeout(Duration::from_secs(20), fut)
            .await
            .expect("wire frame timeout")
    }

    /// Send a Simple Query (`'Q'`) and collect every frame up to and including `'Z'`.
    async fn simple_frames(&mut self, sql: &str) -> Vec<(u8, Vec<u8>)> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        self.send(b'Q', &payload).await;
        self.collect_until_ready().await
    }

    async fn collect_until_ready(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        loop {
            let frame = self.read_frame().await;
            let done = frame.0 == b'Z';
            out.push(frame);
            if done {
                return out;
            }
        }
    }
}

fn parse_param_status(body: &[u8]) -> (String, String) {
    let mut parts = body.split(|b| *b == 0);
    let k = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
    let v = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
    (k, v)
}

fn parse_error_fields(body: &[u8]) -> HashMap<u8, String> {
    let mut map = HashMap::new();
    for part in body.split(|b| *b == 0) {
        if let Some((&tag, rest)) = part.split_first() {
            map.insert(tag, String::from_utf8_lossy(rest).into_owned());
        }
    }
    map
}

fn command_tag_of(frames: &[(u8, Vec<u8>)]) -> Option<String> {
    frames.iter().find_map(|(t, b)| {
        (*t == b'C').then(|| {
            let raw = b.strip_suffix(&[0]).unwrap_or(b);
            String::from_utf8_lossy(raw).into_owned()
        })
    })
}

fn ready_status_of(frames: &[(u8, Vec<u8>)]) -> Option<u8> {
    frames
        .iter()
        .rev()
        .find_map(|(t, b)| (*t == b'Z').then(|| b.first().copied()).flatten())
}

fn data_rows_text(frames: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<String>>> {
    let mut rows = Vec::new();
    for (tag, body) in frames {
        if *tag != b'D' || body.len() < 2 {
            continue;
        }
        let ncols = usize::try_from(i16::from_be_bytes([body[0], body[1]])).unwrap_or(0);
        let mut pos = 2usize;
        let mut row = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            let len = i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
            pos += 4;
            if len < 0 {
                row.push(None);
            } else {
                let n = usize::try_from(len).unwrap();
                row.push(Some(String::from_utf8_lossy(&body[pos..pos + n]).into_owned()));
                pos += n;
            }
        }
        rows.push(row);
    }
    rows
}

#[tokio::test]
async fn binary_copy_round_trip_all_core_types_and_chunked_streaming() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let port = serve_db(Arc::clone(&db)).await;
    let client = connect_pg(port, "postgres").await;

    let ddl = "CREATE TABLE copy_bin_src (
        id INT PRIMARY KEY,
        b BOOLEAN,
        i2 SMALLINT,
        i4 INT,
        i8 BIGINT,
        f4 REAL,
        f8 DOUBLE PRECISION,
        num NUMERIC(12, 3),
        txt TEXT,
        raw BYTEA,
        u UUID,
        d DATE,
        tm TIME,
        ts TIMESTAMP,
        tz TIMESTAMPTZ,
        iv INTERVAL,
        js JSON,
        jsb JSONB,
        ia INT[],
        ta TEXT[],
        vec VECTOR(3)
    )";
    client.batch_execute(ddl).await.unwrap();
    client
        .batch_execute(&ddl.replace("copy_bin_src", "copy_bin_dst"))
        .await
        .unwrap();

    client
        .batch_execute(
            "INSERT INTO copy_bin_src VALUES (
                1, true, -123, 456789, 9876543210, 1.5, -3.25, 12345.678,
                'hello\tworld\nline2', '\\x00ff5c0a41'::bytea,
                '550e8400-e29b-41d4-a716-446655440000',
                '2026-04-15', '13:45:30.123456',
                '2026-04-15 13:45:30.123456', '2026-04-15 13:45:30.123456+00',
                INTERVAL '2 days 3 hours 4 minutes 5 seconds',
                '{\"k\":1}', '{\"arr\":[true,false]}',
                '{10,NULL,-30}'::int[], ARRAY['alpha', 'beta,gamma', NULL],
                '[0.25,0.5,0.75]'
            );
            INSERT INTO copy_bin_src VALUES (
                2, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                NULL, NULL, NULL, NULL, NULL
            );",
        )
        .await
        .unwrap();

    // 1. COPY table TO STDOUT WITH (FORMAT binary)
    let mut raw = RawPg::connect(port).await;
    let out_frames = raw
        .simple_frames("COPY copy_bin_src TO STDOUT WITH (FORMAT binary)")
        .await;

    let copy_out = out_frames
        .iter()
        .find(|(t, _)| *t == b'H')
        .expect("CopyOutResponse 'H'");
    assert_eq!(copy_out.1[0], 1, "CopyOutResponse overall_format must be 1 (binary)");
    let ncols = usize::try_from(i16::from_be_bytes([copy_out.1[1], copy_out.1[2]])).unwrap();
    assert_eq!(ncols, 21);

    let mut binary_stream = Vec::new();
    for (t, b) in &out_frames {
        if *t == b'd' {
            binary_stream.extend_from_slice(b);
        }
    }
    assert!(
        binary_stream.starts_with(b"PGCOPY\n\xff\r\n\0"),
        "binary COPY stream must start with PGCOPY signature"
    );
    assert!(
        binary_stream.ends_with(&[0xff, 0xff]),
        "binary COPY stream must end with 0xffff trailer"
    );
    assert_eq!(command_tag_of(&out_frames).as_deref(), Some("COPY 2"));

    // 2. Stream back into COPY copy_bin_dst FROM STDIN WITH (FORMAT binary) in 3-byte chunks!
    let mut q = b"COPY copy_bin_dst FROM STDIN WITH (FORMAT binary)\0".to_vec();
    raw.send(b'Q', &q).await;
    let (in_tag, in_body) = raw.read_frame().await;
    assert_eq!(in_tag, b'G', "expected CopyInResponse 'G'");
    assert_eq!(in_body[0], 1, "CopyInResponse overall_format must be 1 (binary)");
    for chunk in binary_stream.chunks(3) {
        raw.send(b'd', chunk).await;
    }
    raw.send(b'c', &[]).await;
    let in_done = raw.collect_until_ready().await;
    assert_eq!(command_tag_of(&in_done).as_deref(), Some("COPY 2"));
    assert_eq!(ready_status_of(&in_done), Some(b'I'));

    // Verify row-by-row parity over tokio_postgres binary protocol!
    let src_raw: Vec<u8> = client
        .query_one("SELECT raw FROM copy_bin_src WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    let dst_raw: Vec<u8> = client
        .query_one("SELECT raw FROM copy_bin_dst WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(src_raw, vec![0x00, 0xff, 0x5c, 0x0a, 0x41]);
    assert_eq!(dst_raw, src_raw);

    let src_msgs = client
        .simple_query("SELECT id, b, i2, i4, i8, txt, u, d, ia, ta, vec FROM copy_bin_src ORDER BY id")
        .await
        .unwrap();
    let dst_msgs = client
        .simple_query("SELECT id, b, i2, i4, i8, txt, u, d, ia, ta, vec FROM copy_bin_dst ORDER BY id")
        .await
        .unwrap();
    let extract = |msgs: &[SimpleQueryMessage]| -> Vec<Vec<Option<String>>> {
        msgs.iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).map(str::to_string)).collect()),
                _ => None,
            })
            .collect()
    };
    assert_eq!(extract(&src_msgs), extract(&dst_msgs));

    // 3. COPY (SELECT ...) TO STDOUT WITH (FORMAT binary) and WITH (FORMAT csv, HEADER)
    let sub_bin = raw
        .simple_frames("COPY (SELECT id, txt FROM copy_bin_dst WHERE id = 1) TO STDOUT WITH (FORMAT binary)")
        .await;
    assert_eq!(command_tag_of(&sub_bin).as_deref(), Some("COPY 1"));
    let sub_csv = raw
        .simple_frames("COPY (SELECT id, txt FROM copy_bin_dst WHERE id = 1) TO STDOUT WITH (FORMAT csv, HEADER)")
        .await;
    assert_eq!(command_tag_of(&sub_csv).as_deref(), Some("COPY 1"));
    let csv_bytes: Vec<u8> = sub_csv
        .iter()
        .filter(|(t, _)| *t == b'd')
        .flat_map(|(_, b)| b.clone())
        .collect();
    let csv_str = String::from_utf8(csv_bytes).unwrap();
    assert!(csv_str.starts_with("id,txt\n"), "CSV header missing: {csv_str:?}");
    q.clear();
}

#[tokio::test]
async fn binary_copy_errors_grants_rls_partitions_and_triggers() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let port = serve_db(Arc::clone(&db)).await;
    let mut raw = RawPg::connect(port).await;

    raw.simple_frames("CREATE TABLE copy_gov (id INT PRIMARY KEY, tenant TEXT NOT NULL, score INT)")
        .await;

    // 1. Malformed binary header -> 22P04
    raw.send(b'Q', b"COPY copy_gov FROM STDIN WITH (FORMAT binary)\0").await;
    assert_eq!(raw.read_frame().await.0, b'G');
    raw.send(b'd', b"NOT_PGCOPY_HEADER_19B").await;
    raw.send(b'c', &[]).await;
    let bad_hdr = raw.collect_until_ready().await;
    let err_hdr = bad_hdr.iter().find(|(t, _)| *t == b'E').expect("ErrorResponse");
    assert_eq!(
        parse_error_fields(&err_hdr.1).get(&b'C').map(String::as_str),
        Some("22P04")
    );

    // 2. Truncated stream (valid header, missing 0xffff trailer) -> 22P04
    let mut valid_hdr = b"PGCOPY\n\xff\r\n\0".to_vec();
    valid_hdr.extend_from_slice(&0i32.to_be_bytes());
    valid_hdr.extend_from_slice(&0i32.to_be_bytes());
    raw.send(b'Q', b"COPY copy_gov FROM STDIN WITH (FORMAT binary)\0").await;
    assert_eq!(raw.read_frame().await.0, b'G');
    raw.send(b'd', &valid_hdr).await;
    raw.send(b'c', &[]).await;
    let trunc = raw.collect_until_ready().await;
    let err_trunc = trunc.iter().find(|(t, _)| *t == b'E').expect("ErrorResponse");
    assert_eq!(
        parse_error_fields(&err_trunc.1).get(&b'C').map(String::as_str),
        Some("22P04")
    );

    // 3. Wrong column count (2 instead of 3) -> 22P04
    let mut wrong_arity = valid_hdr.clone();
    wrong_arity.extend_from_slice(&2i16.to_be_bytes());
    wrong_arity.extend_from_slice(&(-1i32).to_be_bytes());
    wrong_arity.extend_from_slice(&(-1i32).to_be_bytes());
    wrong_arity.extend_from_slice(&(-1i16).to_be_bytes());
    raw.send(b'Q', b"COPY copy_gov FROM STDIN WITH (FORMAT binary)\0").await;
    assert_eq!(raw.read_frame().await.0, b'G');
    raw.send(b'd', &wrong_arity).await;
    raw.send(b'c', &[]).await;
    let arity = raw.collect_until_ready().await;
    let err_arity = arity.iter().find(|(t, _)| *t == b'E').expect("ErrorResponse");
    assert_eq!(
        parse_error_fields(&err_arity.1).get(&b'C').map(String::as_str),
        Some("22P04")
    );

    // Helper to build a valid 1-row binary COPY payload for (id: i32, tenant: &str, score: i32)
    let encode_gov_row = |id: i32, tenant: &str, score: i32| -> Vec<u8> {
        let mut buf = valid_hdr.clone();
        buf.extend_from_slice(&3i16.to_be_bytes());
        buf.extend_from_slice(&4i32.to_be_bytes());
        buf.extend_from_slice(&id.to_be_bytes());
        let tb = tenant.as_bytes();
        buf.extend_from_slice(&i32::try_from(tb.len()).unwrap().to_be_bytes());
        buf.extend_from_slice(tb);
        buf.extend_from_slice(&4i32.to_be_bytes());
        buf.extend_from_slice(&score.to_be_bytes());
        buf.extend_from_slice(&(-1i16).to_be_bytes());
        buf
    };

    // 4. Grants & RLS enforcement on binary COPY
    raw.simple_frames(
        "CREATE ROLE copy_reader LOGIN;
         CREATE ROLE copy_tenant LOGIN;
         GRANT SELECT ON copy_gov TO copy_reader;
         GRANT SELECT, INSERT ON copy_gov TO copy_tenant;
         ALTER TABLE copy_gov ENABLE ROW LEVEL SECURITY;
         CREATE POLICY tenant_iso ON copy_gov FOR ALL TO copy_tenant
             USING (tenant = 'acme') WITH CHECK (tenant = 'acme');",
    )
    .await;

    // `copy_reader` lacks INSERT -> refused with 42501 BEFORE CopyInResponse!
    let mut reader = RawPg::connect_with_params(port, &[("user", "copy_reader"), ("database", "postgres")])
        .await
        .unwrap();
    let denied_in = reader
        .simple_frames("COPY copy_gov FROM STDIN WITH (FORMAT binary)")
        .await;
    assert!(
        !denied_in.iter().any(|(t, _)| *t == b'G'),
        "must not send CopyInResponse without INSERT privilege"
    );
    let err_grant = denied_in.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(
        parse_error_fields(&err_grant.1).get(&b'C').map(String::as_str),
        Some("42501")
    );

    // `copy_tenant` inserting tenant='acme' succeeds; tenant='other' violates RLS WITH CHECK (42501)!
    let mut tenant_conn = RawPg::connect_with_params(port, &[("user", "copy_tenant"), ("database", "postgres")])
        .await
        .unwrap();
    tenant_conn
        .send(b'Q', b"COPY copy_gov FROM STDIN WITH (FORMAT binary)\0")
        .await;
    assert_eq!(tenant_conn.read_frame().await.0, b'G');
    tenant_conn.send(b'd', &encode_gov_row(1, "acme", 10)).await;
    tenant_conn.send(b'c', &[]).await;
    assert_eq!(
        command_tag_of(&tenant_conn.collect_until_ready().await).as_deref(),
        Some("COPY 1")
    );

    tenant_conn
        .send(b'Q', b"COPY copy_gov FROM STDIN WITH (FORMAT binary)\0")
        .await;
    assert_eq!(tenant_conn.read_frame().await.0, b'G');
    tenant_conn.send(b'd', &encode_gov_row(2, "other", 20)).await;
    tenant_conn.send(b'c', &[]).await;
    let rls_denied = tenant_conn.collect_until_ready().await;
    let err_rls = rls_denied.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(
        parse_error_fields(&err_rls.1).get(&b'C').map(String::as_str),
        Some("42501")
    );

    // 5. Partition routing + BEFORE INSERT trigger on binary COPY!
    raw.simple_frames(
        "CREATE TABLE part_events (id INT, label TEXT) PARTITION BY RANGE (id);
         CREATE TABLE part_events_low PARTITION OF part_events FOR VALUES FROM (1) TO (100);
         CREATE TABLE part_events_high PARTITION OF part_events FOR VALUES FROM (100) TO (200);
         CREATE TABLE trig_target (id INT PRIMARY KEY, val INT);
         CREATE FUNCTION bump_val() RETURNS TRIGGER AS $$
         BEGIN
             NEW.val := NEW.val + 100;
             RETURN NEW;
         END;
         $$ LANGUAGE plpgsql;
         CREATE TRIGGER trg_bump BEFORE INSERT ON trig_target
             FOR EACH ROW EXECUTE FUNCTION bump_val();",
    )
    .await;

    // Load 2 rows into partitioned parent via binary COPY
    let mut part_payload = valid_hdr.clone();
    for (id, lbl) in [(10i32, "low_row"), (150i32, "high_row")] {
        part_payload.extend_from_slice(&2i16.to_be_bytes());
        part_payload.extend_from_slice(&4i32.to_be_bytes());
        part_payload.extend_from_slice(&id.to_be_bytes());
        part_payload.extend_from_slice(&i32::try_from(lbl.len()).unwrap().to_be_bytes());
        part_payload.extend_from_slice(lbl.as_bytes());
    }
    part_payload.extend_from_slice(&(-1i16).to_be_bytes());
    raw.send(b'Q', b"COPY part_events FROM STDIN WITH (FORMAT binary)\0")
        .await;
    assert_eq!(raw.read_frame().await.0, b'G');
    raw.send(b'd', &part_payload).await;
    raw.send(b'c', &[]).await;
    assert_eq!(
        command_tag_of(&raw.collect_until_ready().await).as_deref(),
        Some("COPY 2")
    );
    let low_rows = data_rows_text(&raw.simple_frames("SELECT label FROM part_events_low").await);
    let high_rows = data_rows_text(&raw.simple_frames("SELECT label FROM part_events_high").await);
    assert_eq!(low_rows, vec![vec![Some("low_row".to_string())]]);
    assert_eq!(high_rows, vec![vec![Some("high_row".to_string())]]);

    // Load 1 row into trigger table via binary COPY -> BEFORE INSERT trigger adds 100!
    let mut trig_payload = valid_hdr.clone();
    trig_payload.extend_from_slice(&2i16.to_be_bytes());
    trig_payload.extend_from_slice(&4i32.to_be_bytes());
    trig_payload.extend_from_slice(&1i32.to_be_bytes());
    trig_payload.extend_from_slice(&4i32.to_be_bytes());
    trig_payload.extend_from_slice(&7i32.to_be_bytes());
    trig_payload.extend_from_slice(&(-1i16).to_be_bytes());
    raw.send(b'Q', b"COPY trig_target FROM STDIN WITH (FORMAT binary)\0")
        .await;
    assert_eq!(raw.read_frame().await.0, b'G');
    raw.send(b'd', &trig_payload).await;
    raw.send(b'c', &[]).await;
    assert_eq!(
        command_tag_of(&raw.collect_until_ready().await).as_deref(),
        Some("COPY 1")
    );
    let trig_rows = data_rows_text(&raw.simple_frames("SELECT val FROM trig_target WHERE id = 1").await);
    assert_eq!(trig_rows, vec![vec![Some("107".to_string())]]);
}

#[tokio::test]
async fn wire_result_cache_hits_byte_bounds_txn_bypass_and_isolation_per_key_component() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.memory_only = true;
    cfg.performance.result_cache_max_bytes = 4096;
    cfg.performance.result_cache_max_entry_bytes = 1024;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
    let port = serve_db(Arc::clone(&db)).await;

    let mut admin = RawPg::connect_with_params(port, &[("user", "heliosdb"), ("database", "postgres")])
        .await
        .unwrap();
    let setup_frames = admin
        .simple_frames(
            "CREATE TABLE rls_docs (id INT PRIMARY KEY, owner TEXT, body TEXT);
             INSERT INTO rls_docs VALUES (1, 'alice', 'alice_secret'), (2, 'bob', 'bob_secret');
             ALTER TABLE rls_docs ENABLE ROW LEVEL SECURITY;
             CREATE ROLE alice LOGIN;
             CREATE ROLE bob LOGIN;
             CREATE ROLE rls_bypasser LOGIN BYPASSRLS;
             GRANT SELECT ON rls_docs TO alice;
             GRANT SELECT ON rls_docs TO bob;
             GRANT SELECT ON rls_docs TO rls_bypasser;
             CREATE POLICY doc_owner_pol ON rls_docs FOR SELECT USING (owner = current_user);

             CREATE SCHEMA s_one;
             CREATE SCHEMA s_two;
             CREATE TABLE s_one.scoped_t (v TEXT);
             CREATE TABLE s_two.scoped_t (v TEXT);
             INSERT INTO s_one.scoped_t VALUES ('from_s_one');
             INSERT INTO s_two.scoped_t VALUES ('from_s_two');

             CREATE TABLE fmt_probe (
                 d DATE,
                 tz TIMESTAMPTZ,
                 iv INTERVAL,
                 raw BYTEA,
                 fl DOUBLE PRECISION
             );
             INSERT INTO fmt_probe VALUES (
                 '2026-07-04',
                 '2026-07-04 12:00:00+00',
                 INTERVAL '1 day 2 hours 3 minutes 4 seconds',
                 '\\x4142'::bytea,
                 1.23456789012345
             );",
        )
        .await;
    if let Some((_, err_body)) = setup_frames.iter().find(|(t, _)| *t == b'E') {
        panic!("setup failed: {:?}", parse_error_fields(err_body));
    }

    // 1. Repeated identical read hits the wire cache; write invalidates; open transaction bypasses!
    let puts_before = wire_result_cache_stats().puts;
    let r1 = data_rows_text(&admin.simple_frames("SELECT v FROM s_one.scoped_t").await);
    assert_eq!(r1, vec![vec![Some("from_s_one".to_string())]]);
    let after_miss = wire_result_cache_stats();
    assert!(
        after_miss.puts > puts_before,
        "cache miss must populate WireResultCache"
    );

    let hits_before = wire_result_cache_stats().hits;
    let r2 = data_rows_text(&admin.simple_frames("SELECT v FROM s_one.scoped_t").await);
    assert_eq!(r2, r1);
    assert!(
        wire_result_cache_stats().hits > hits_before,
        "second identical read must be served from WireResultCache"
    );

    // Inside a transaction that has written: NEVER serve stale cached rows and NEVER populate!
    admin.simple_frames("BEGIN").await;
    admin
        .simple_frames("INSERT INTO s_one.scoped_t VALUES ('staged_uncommitted')")
        .await;
    let hits_before_txn_read = wire_result_cache_stats().hits;
    let puts_before_txn_read = wire_result_cache_stats().puts;
    let in_txn_rows = data_rows_text(&admin.simple_frames("SELECT v FROM s_one.scoped_t ORDER BY v").await);
    assert_eq!(
        in_txn_rows,
        vec![
            vec![Some("from_s_one".to_string())],
            vec![Some("staged_uncommitted".to_string())]
        ]
    );
    assert_eq!(wire_result_cache_stats().hits, hits_before_txn_read);
    assert_eq!(wire_result_cache_stats().puts, puts_before_txn_read);
    admin.simple_frames("ROLLBACK").await;

    let post_rollback = data_rows_text(&admin.simple_frames("SELECT v FROM s_one.scoped_t ORDER BY v").await);
    assert_eq!(post_rollback, vec![vec![Some("from_s_one".to_string())]]);

    // 2. Per-entry byte cap (> 1024 bytes refused) & total byte cap (<= 4096 bytes)
    let stats_before_big = wire_result_cache_stats();
    let big_sql = format!("SELECT '{}' AS big_col", "x".repeat(2048));
    let _ = admin.simple_frames(&big_sql).await;
    let stats_after_big = wire_result_cache_stats();
    assert!(
        stats_after_big.refused_bytes > stats_before_big.refused_bytes,
        "oversized result (> max_entry_bytes) must be refused by WireResultCache"
    );
    assert!(stats_after_big.live_bytes <= 4096);

    // 3. Key component isolation: ROLE (`alice` vs `bob` on identical SQL text!)
    let mut alice = RawPg::connect_with_params(port, &[("user", "alice"), ("database", "postgres")])
        .await
        .unwrap();
    let mut bob = RawPg::connect_with_params(port, &[("user", "bob"), ("database", "postgres")])
        .await
        .unwrap();
    let alice_rows = data_rows_text(&alice.simple_frames("SELECT body FROM rls_docs ORDER BY id").await);
    let bob_rows = data_rows_text(&bob.simple_frames("SELECT body FROM rls_docs ORDER BY id").await);
    assert_eq!(alice_rows, vec![vec![Some("alice_secret".to_string())]]);
    assert_eq!(bob_rows, vec![vec![Some("bob_secret".to_string())]]);

    // Same connection switching via `SET ROLE alice` / `SET ROLE bob` must also isolate!
    admin.simple_frames("SET ROLE alice").await;
    let sr_alice = data_rows_text(&admin.simple_frames("SELECT body FROM rls_docs ORDER BY id").await);
    admin.simple_frames("SET ROLE bob").await;
    let sr_bob = data_rows_text(&admin.simple_frames("SELECT body FROM rls_docs ORDER BY id").await);
    admin.simple_frames("RESET ROLE").await;
    assert_eq!(sr_alice, vec![vec![Some("alice_secret".to_string())]]);
    assert_eq!(sr_bob, vec![vec![Some("bob_secret".to_string())]]);

    // 4. Key component isolation: `row_security` (`on` vs `off` on BYPASSRLS role)
    let mut bypasser = RawPg::connect_with_params(port, &[("user", "rls_bypasser"), ("database", "postgres")])
        .await
        .unwrap();
    bypasser.simple_frames("SET row_security = off").await;
    let all_docs = data_rows_text(&bypasser.simple_frames("SELECT body FROM rls_docs ORDER BY id").await);
    assert_eq!(all_docs.len(), 2);
    // `alice` running the exact same SQL immediately afterwards still only sees `alice_secret`!
    let alice_again = data_rows_text(&alice.simple_frames("SELECT body FROM rls_docs ORDER BY id").await);
    assert_eq!(alice_again, vec![vec![Some("alice_secret".to_string())]]);

    // 5. Key component isolation: `search_path` (`s_one` vs `s_two` on unqualified `scoped_t`)
    admin.simple_frames("SET search_path = s_one").await;
    let sp1 = data_rows_text(&admin.simple_frames("SELECT v FROM scoped_t").await);
    admin.simple_frames("SET search_path = s_two").await;
    let sp2 = data_rows_text(&admin.simple_frames("SELECT v FROM scoped_t").await);
    admin.simple_frames("RESET search_path").await;
    assert_eq!(sp1, vec![vec![Some("from_s_one".to_string())]]);
    assert_eq!(sp2, vec![vec![Some("from_s_two".to_string())]]);

    // 6. Key component isolation: `branch` (`main` vs `cache_br`)
    admin.simple_frames("CREATE DATABASE BRANCH cache_br").await;
    let main_rows = data_rows_text(&admin.simple_frames("SELECT v FROM s_two.scoped_t ORDER BY v").await);
    admin.simple_frames("USE BRANCH cache_br").await;
    admin
        .simple_frames("INSERT INTO s_two.scoped_t VALUES ('branch_only')")
        .await;
    let br_rows = data_rows_text(&admin.simple_frames("SELECT v FROM s_two.scoped_t ORDER BY v").await);
    admin.simple_frames("RESET heliosdb.branch").await;
    let main_after = data_rows_text(&admin.simple_frames("SELECT v FROM s_two.scoped_t ORDER BY v").await);
    assert_eq!(main_rows, vec![vec![Some("from_s_two".to_string())]]);
    assert_eq!(
        br_rows,
        vec![
            vec![Some("branch_only".to_string())],
            vec![Some("from_s_two".to_string())]
        ]
    );
    assert_eq!(main_after, main_rows);

    // 7. Key component isolation across ALL output-formatting GUCs:
    //    DateStyle, TimeZone, IntervalStyle, bytea_output, extra_float_digits!
    let iso_d = data_rows_text(&admin.simple_frames("SELECT d FROM fmt_probe").await);
    admin.simple_frames("SET DateStyle = 'German'").await;
    let ger_d = data_rows_text(&admin.simple_frames("SELECT d FROM fmt_probe").await);
    admin.simple_frames("RESET DateStyle").await;
    assert_eq!(iso_d, vec![vec![Some("2026-07-04".to_string())]]);
    assert_eq!(ger_d, vec![vec![Some("04.07.2026".to_string())]]);

    let utc_tz = data_rows_text(&admin.simple_frames("SELECT tz FROM fmt_probe").await);
    admin.simple_frames("SET TimeZone = '+02:00'").await;
    let plus2_tz = data_rows_text(&admin.simple_frames("SELECT tz FROM fmt_probe").await);
    admin.simple_frames("RESET TimeZone").await;
    assert_eq!(utc_tz, vec![vec![Some("2026-07-04 12:00:00.000000+00".to_string())]]);
    assert_eq!(plus2_tz, vec![vec![Some("2026-07-04 14:00:00.000000+02".to_string())]]);

    let pg_iv = data_rows_text(&admin.simple_frames("SELECT iv FROM fmt_probe").await);
    admin.simple_frames("SET IntervalStyle = 'iso_8601'").await;
    let iso_iv = data_rows_text(&admin.simple_frames("SELECT iv FROM fmt_probe").await);
    admin.simple_frames("RESET IntervalStyle").await;
    assert_eq!(pg_iv, vec![vec![Some("1 days 02:03:04".to_string())]]);
    assert_eq!(iso_iv, vec![vec![Some("P1DT2H3M4S".to_string())]]);

    let hex_ba = data_rows_text(&admin.simple_frames("SELECT raw FROM fmt_probe").await);
    admin.simple_frames("SET bytea_output = 'escape'").await;
    let esc_ba = data_rows_text(&admin.simple_frames("SELECT raw FROM fmt_probe").await);
    admin.simple_frames("RESET bytea_output").await;
    assert_eq!(hex_ba, vec![vec![Some("\\x4142".to_string())]]);
    assert_eq!(esc_ba, vec![vec![Some("AB".to_string())]]);

    let full_fl = data_rows_text(&admin.simple_frames("SELECT fl FROM fmt_probe").await);
    admin.simple_frames("SET extra_float_digits = -10").await;
    let short_fl = data_rows_text(&admin.simple_frames("SELECT fl FROM fmt_probe").await);
    admin.simple_frames("RESET extra_float_digits").await;
    assert_ne!(full_fl, short_fl);
}

#[tokio::test]
async fn extended_binary_bytea_portals_pipelining_cancel_and_protocol_details() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let port = serve_db(Arc::clone(&db)).await;
    let client = connect_pg(port, "postgres").await;

    // 1. Binary bytea parameter bind + binary bytea result over tokio-postgres
    client
        .batch_execute("CREATE TABLE bin_blob (id INT PRIMARY KEY, data BYTEA)")
        .await
        .unwrap();
    let payload: Vec<u8> = vec![0x00, 0x01, 0x5c, 0x7f, 0x80, 0xff];
    client
        .execute("INSERT INTO bin_blob VALUES ($1, $2)", &[&1i32, &payload])
        .await
        .unwrap();
    let got: Vec<u8> = client
        .query_one("SELECT data FROM bin_blob WHERE data = $1", &[&payload])
        .await
        .unwrap()
        .get(0);
    assert_eq!(got, payload);

    // 2. Parameter type inference on built-in backend/lock functions via prepare()
    let stmt_cancel = client.prepare("SELECT pg_cancel_backend($1)").await.unwrap();
    assert_eq!(
        stmt_cancel.params()[0].oid(),
        23,
        "pg_cancel_backend($1) must infer INT4"
    );
    let stmt_block = client.prepare("SELECT pg_blocking_pids($1)").await.unwrap();
    assert_eq!(stmt_block.params()[0].oid(), 23, "pg_blocking_pids($1) must infer INT4");

    // 3. SSLRequest (80877103 -> 'N') and GSSENCRequest (80877104 -> 'N') on TCP stream
    {
        let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        // Send GSSENCRequest first
        let mut gss = Vec::new();
        gss.extend_from_slice(&8i32.to_be_bytes());
        gss.extend_from_slice(&80_877_104i32.to_be_bytes());
        s.write_all(&gss).await.unwrap();
        let mut reply = [0u8; 1];
        s.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"N", "GSSENCRequest must be declined with 'N'");

        // Follow with SSLRequest on the same socket
        let mut ssl = Vec::new();
        ssl.extend_from_slice(&8i32.to_be_bytes());
        ssl.extend_from_slice(&80_877_103i32.to_be_bytes());
        s.write_all(&ssl).await.unwrap();
        s.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"N", "SSLRequest without TLS config must answer 'N'");

        // Complete normal startup on that very same socket!
        let mut body = 196_608i32.to_be_bytes().to_vec();
        for part in ["user", "postgres", "database", "postgres"] {
            body.extend_from_slice(part.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut startup = i32::try_from(body.len() + 4).unwrap().to_be_bytes().to_vec();
        startup.extend_from_slice(&body);
        s.write_all(&startup).await.unwrap();
        let mut saw_ready = false;
        while !saw_ready {
            let mut hdr = [0u8; 5];
            s.read_exact(&mut hdr).await.unwrap();
            let len = usize::try_from(i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]])).unwrap() - 4;
            let mut b = vec![0u8; len];
            s.read_exact(&mut b).await.unwrap();
            if hdr[0] == b'Z' {
                saw_ready = true;
            }
        }
        assert!(saw_ready);
    }

    // 4. Non-UTF8 `client_encoding` refused with 22023 on startup AND on SET!
    let startup_err = RawPg::connect_with_params(
        port,
        &[
            ("user", "postgres"),
            ("database", "postgres"),
            ("client_encoding", "LATIN1"),
        ],
    )
    .await
    .err()
    .expect("LATIN1 startup client_encoding must be refused");
    assert_eq!(startup_err.0, "22023");
    assert!(startup_err.1.contains("LATIN1"));

    let mut raw = RawPg::connect(port).await;
    assert_eq!(
        raw.startup_params.get("client_encoding").map(String::as_str),
        Some("UTF8")
    );
    assert_eq!(
        raw.startup_params.get("DateStyle").map(String::as_str),
        Some("ISO, MDY")
    );
    assert_eq!(raw.startup_params.get("TimeZone").map(String::as_str), Some("UTC"));
    assert_eq!(
        raw.startup_params.get("IntervalStyle").map(String::as_str),
        Some("postgres")
    );

    let set_enc_err = raw.simple_frames("SET client_encoding = 'SQL_ASCII'").await;
    let ef = parse_error_fields(&set_enc_err.iter().find(|(t, _)| *t == b'E').unwrap().1);
    assert_eq!(ef.get(&b'C').map(String::as_str), Some("22023"));

    // 5. ParameterStatus emitted on SET / RESET / RESET ALL / DISCARD ALL
    let set_ds = raw.simple_frames("SET DateStyle = 'Postgres, DMY'").await;
    let ps_ds: Vec<(String, String)> = set_ds
        .iter()
        .filter(|(t, _)| *t == b'S')
        .map(|(_, b)| parse_param_status(b))
        .collect();
    assert!(ps_ds.contains(&("DateStyle".to_string(), "Postgres, DMY".to_string())));

    let reset_all = raw.simple_frames("RESET ALL").await;
    assert_eq!(command_tag_of(&reset_all).as_deref(), Some("RESET"));
    let ps_reset: Vec<(String, String)> = reset_all
        .iter()
        .filter(|(t, _)| *t == b'S')
        .map(|(_, b)| parse_param_status(b))
        .collect();
    assert!(ps_reset.contains(&("DateStyle".to_string(), "ISO, MDY".to_string())));

    // 6. Empty query -> EmptyQueryResponse ('I'); Close of missing statement/portal -> CloseComplete ('3')
    let empty_f = raw.simple_frames("   /* comment only */  ").await;
    assert!(
        empty_f.iter().any(|(t, _)| *t == b'I'),
        "expected EmptyQueryResponse 'I'"
    );

    let mut close_stmt = vec![b'S'];
    close_stmt.extend_from_slice(b"never_existed_stmt\0");
    raw.send(b'C', &close_stmt).await;
    let mut close_portal = vec![b'P'];
    close_portal.extend_from_slice(b"never_existed_portal\0");
    raw.send(b'C', &close_portal).await;
    raw.send(b'H', &[]).await; // Flush
    let (c1, _) = raw.read_frame().await;
    let (c2, _) = raw.read_frame().await;
    assert_eq!(
        (c1, c2),
        (b'3', b'3'),
        "Close on missing statement/portal must emit CloseComplete"
    );
    raw.send(b'S', &[]).await;
    assert_eq!(raw.read_frame().await.0, b'Z');

    // 7. Suspended portal (max_rows = 2 -> PortalSuspended 's' -> resume -> CommandComplete)
    //    AND cancel during a suspended portal!
    raw.simple_frames(
        "CREATE TABLE five_rows (n INT PRIMARY KEY);
         INSERT INTO five_rows VALUES (1), (2), (3), (4), (5);",
    )
    .await;

    let send_parse_bind = |stmt_name: &str, portal_name: &str, sql: &str| -> Vec<u8> {
        let mut pipeline = Vec::new();
        // Parse
        let mut p = stmt_name.as_bytes().to_vec();
        p.push(0);
        p.extend_from_slice(sql.as_bytes());
        p.push(0);
        p.extend_from_slice(&0i16.to_be_bytes());
        pipeline.push(b'P');
        pipeline.extend_from_slice(&i32::try_from(p.len() + 4).unwrap().to_be_bytes());
        pipeline.extend_from_slice(&p);
        // Bind
        let mut b = portal_name.as_bytes().to_vec();
        b.push(0);
        b.extend_from_slice(stmt_name.as_bytes());
        b.push(0);
        b.extend_from_slice(&0i16.to_be_bytes());
        b.extend_from_slice(&0i16.to_be_bytes());
        b.extend_from_slice(&0i16.to_be_bytes());
        pipeline.push(b'B');
        pipeline.extend_from_slice(&i32::try_from(b.len() + 4).unwrap().to_be_bytes());
        pipeline.extend_from_slice(&b);
        pipeline
    };
    let append_execute = |pipeline: &mut Vec<u8>, portal_name: &str, max_rows: i32| {
        let mut e = portal_name.as_bytes().to_vec();
        e.push(0);
        e.extend_from_slice(&max_rows.to_be_bytes());
        pipeline.push(b'E');
        pipeline.extend_from_slice(&i32::try_from(e.len() + 4).unwrap().to_be_bytes());
        pipeline.extend_from_slice(&e);
    };
    let append_sync = |pipeline: &mut Vec<u8>| {
        pipeline.push(b'S');
        pipeline.extend_from_slice(&4i32.to_be_bytes());
    };

    let mut pipe1 = send_parse_bind("s_five", "p_five", "SELECT n FROM five_rows ORDER BY n");
    append_execute(&mut pipe1, "p_five", 2);
    append_sync(&mut pipe1);
    raw.send_raw_bytes(&pipe1).await;
    let batch1 = raw.collect_until_ready().await;
    assert_eq!(data_rows_text(&batch1).len(), 2);
    assert!(
        batch1.iter().any(|(t, _)| *t == b's'),
        "Execute(max_rows=2) on 5 rows must emit PortalSuspended ('s')"
    );

    // Resume for 2 more rows -> still suspended ('s'), then final row -> CommandComplete ('C')
    let mut pipe2 = Vec::new();
    append_execute(&mut pipe2, "p_five", 2);
    append_execute(&mut pipe2, "p_five", 2);
    append_sync(&mut pipe2);
    raw.send_raw_bytes(&pipe2).await;
    let batch2 = raw.collect_until_ready().await;
    assert_eq!(data_rows_text(&batch2).len(), 3);
    assert!(batch2.iter().any(|(t, _)| *t == b's'));
    assert!(batch2.iter().any(|(t, _)| *t == b'C'));

    // Cancel during a suspended portal (`pg_cancel_backend(pid)`) -> 57014 on resume!
    let mut pipe_susp = send_parse_bind("s_canc", "p_canc", "SELECT n FROM five_rows ORDER BY n");
    append_execute(&mut pipe_susp, "p_canc", 1);
    append_sync(&mut pipe_susp);
    raw.send_raw_bytes(&pipe_susp).await;
    let susp_frames = raw.collect_until_ready().await;
    assert!(susp_frames.iter().any(|(t, _)| *t == b's'));

    let cancelled_ok: bool = client
        .query_one("SELECT pg_cancel_backend($1)", &[&raw.backend_pid])
        .await
        .unwrap()
        .get(0);
    assert!(cancelled_ok);

    let mut pipe_resume = Vec::new();
    append_execute(&mut pipe_resume, "p_canc", 2);
    append_sync(&mut pipe_resume);
    raw.send_raw_bytes(&pipe_resume).await;
    let canc_frames = raw.collect_until_ready().await;
    let canc_err = canc_frames.iter().find(|(t, _)| *t == b'E').expect("57014 error");
    assert_eq!(
        parse_error_fields(&canc_err.1).get(&b'C').map(String::as_str),
        Some("57014")
    );

    // Cancel during COPY FROM STDIN (while waiting for CopyData) -> 57014 and connection stays usable!
    raw.send(b'Q', b"COPY five_rows FROM STDIN\0").await;
    assert_eq!(raw.read_frame().await.0, b'G');
    let _: bool = client
        .query_one("SELECT pg_cancel_backend($1)", &[&raw.backend_pid])
        .await
        .unwrap()
        .get(0);
    let copy_canc = raw.collect_until_ready().await;
    let copy_canc_err = copy_canc.iter().find(|(t, _)| *t == b'E').expect("COPY 57014");
    assert_eq!(
        parse_error_fields(&copy_canc_err.1).get(&b'C').map(String::as_str),
        Some("57014")
    );
    assert_eq!(
        data_rows_text(&raw.simple_frames("SELECT 42").await),
        vec![vec![Some("42".to_string())]]
    );

    // 8. Pipelining with an error in the middle (skip subsequent Bind/Execute until Sync)
    let mut bad_pipe = send_parse_bind("", "", "SELECT * FROM nonexistent_pipeline_tbl");
    append_execute(&mut bad_pipe, "", 0);
    // Append a second Parse+Bind+Execute BEFORE Sync that must be skipped!
    bad_pipe.extend_from_slice(&send_parse_bind("", "", "INSERT INTO five_rows VALUES (999)"));
    append_execute(&mut bad_pipe, "", 0);
    append_sync(&mut bad_pipe);
    raw.send_raw_bytes(&bad_pipe).await;
    let pipe_out = raw.collect_until_ready().await;
    let err_count = pipe_out.iter().filter(|(t, _)| *t == b'E').count();
    assert_eq!(err_count, 1, "pipeline error must skip remaining messages until Sync");
    let check_999 = data_rows_text(&raw.simple_frames("SELECT n FROM five_rows WHERE n = 999").await);
    assert!(check_999.is_empty(), "skipped pipelined INSERT must not have executed");
}

#[tokio::test]
async fn structured_constraint_error_fields_ready_states_and_unified_row_returning() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let port = serve_db(Arc::clone(&db)).await;
    let mut raw = RawPg::connect(port).await;

    raw.simple_frames(
        "CREATE TABLE err_parent (id INT PRIMARY KEY);
         INSERT INTO err_parent VALUES (1);
         CREATE TABLE err_child (
             id INT PRIMARY KEY,
             email TEXT NOT NULL,
             code TEXT UNIQUE,
             parent_id INT REFERENCES err_parent(id),
             age INT CHECK (age >= 18)
         );
         INSERT INTO err_child VALUES (1, 'a@b.c', 'C1', 1, 21);",
    )
    .await;

    // 1. NOT NULL (23502): S, V, C, M, D, s, t, c
    let nn = raw
        .simple_frames("INSERT INTO err_child VALUES (2, NULL, 'C2', 1, 25)")
        .await;
    let nn_f = parse_error_fields(&nn.iter().find(|(t, _)| *t == b'E').unwrap().1);
    assert_eq!(nn_f.get(&b'S').map(String::as_str), Some("ERROR"));
    assert_eq!(nn_f.get(&b'V').map(String::as_str), Some("ERROR"));
    assert_eq!(nn_f.get(&b'C').map(String::as_str), Some("23502"));
    assert_eq!(nn_f.get(&b's').map(String::as_str), Some("public"));
    assert_eq!(nn_f.get(&b't').map(String::as_str), Some("err_child"));
    assert_eq!(nn_f.get(&b'c').map(String::as_str), Some("email"));
    assert!(nn_f.contains_key(&b'D'));

    // 2. UNIQUE (23505): S, V, C, M, D, s, t, n
    let uq = raw
        .simple_frames("INSERT INTO err_child VALUES (3, 'x@y.z', 'C1', 1, 25)")
        .await;
    let uq_f = parse_error_fields(&uq.iter().find(|(t, _)| *t == b'E').unwrap().1);
    assert_eq!(uq_f.get(&b'C').map(String::as_str), Some("23505"));
    assert_eq!(uq_f.get(&b's').map(String::as_str), Some("public"));
    assert_eq!(uq_f.get(&b't').map(String::as_str), Some("err_child"));
    assert!(uq_f.get(&b'n').is_some_and(|n| !n.is_empty()));
    assert!(uq_f.contains_key(&b'D'));

    // 3. FOREIGN KEY (23503): S, V, C, M, D, s, t, n
    let fk = raw
        .simple_frames("INSERT INTO err_child VALUES (4, 'f@k.z', 'C4', 999, 25)")
        .await;
    let fk_f = parse_error_fields(&fk.iter().find(|(t, _)| *t == b'E').unwrap().1);
    assert_eq!(fk_f.get(&b'C').map(String::as_str), Some("23503"));
    assert_eq!(fk_f.get(&b's').map(String::as_str), Some("public"));
    assert_eq!(fk_f.get(&b't').map(String::as_str), Some("err_child"));
    assert!(fk_f.get(&b'n').is_some_and(|n| !n.is_empty()));

    // 4. CHECK (23514): S, V, C, M, D, s, t, n
    let ck = raw
        .simple_frames("INSERT INTO err_child VALUES (5, 'c@k.z', 'C5', 1, 12)")
        .await;
    let ck_f = parse_error_fields(&ck.iter().find(|(t, _)| *t == b'E').unwrap().1);
    assert_eq!(ck_f.get(&b'C').map(String::as_str), Some("23514"));
    assert_eq!(ck_f.get(&b's').map(String::as_str), Some("public"));
    assert_eq!(ck_f.get(&b't').map(String::as_str), Some("err_child"));
    assert!(ck_f.get(&b'n').is_some_and(|n| !n.is_empty()));

    // 5. SYNTAX_ERROR (42601) position field ('P') AND ReadyForQuery ('I' -> 'T' -> 'E' -> 'I')
    let b_ok = raw.simple_frames("BEGIN").await;
    assert_eq!(ready_status_of(&b_ok), Some(b'T'));
    let syn = raw.simple_frames("SELEC 1").await;
    let syn_f = parse_error_fields(&syn.iter().find(|(t, _)| *t == b'E').unwrap().1);
    assert_eq!(syn_f.get(&b'C').map(String::as_str), Some("42601"));
    assert!(syn_f.get(&b'P').is_some_and(|p| p.parse::<i32>().unwrap_or(0) >= 1));
    assert_eq!(ready_status_of(&syn), Some(b'E'));

    let aborted_probe = raw.simple_frames("SELECT 1").await;
    let ab_f = parse_error_fields(&aborted_probe.iter().find(|(t, _)| *t == b'E').unwrap().1);
    assert_eq!(ab_f.get(&b'C').map(String::as_str), Some("25P02"));
    assert_eq!(ready_status_of(&aborted_probe), Some(b'E'));

    let rb = raw.simple_frames("ROLLBACK").await;
    assert_eq!(ready_status_of(&rb), Some(b'I'));

    // 6. Unified row-returning & tags on BOTH Simple and Extended (tokio-postgres):
    //    `TABLE err_parent`, `VALUES (10, 'x'), (20, 'y')`, `(SELECT 99)`, `EXPLAIN ...`,
    //    and 0-row `UPDATE ... WHERE false RETURNING id, email`!
    let tbl_simple = raw.simple_frames("TABLE err_parent").await;
    assert_eq!(data_rows_text(&tbl_simple), vec![vec![Some("1".to_string())]]);
    assert_eq!(command_tag_of(&tbl_simple).as_deref(), Some("SELECT 1"));

    let vals_simple = raw.simple_frames("VALUES (10, 'ten'), (20, 'twenty')").await;
    assert_eq!(data_rows_text(&vals_simple).len(), 2);
    assert_eq!(command_tag_of(&vals_simple).as_deref(), Some("SELECT 2"));

    let paren_simple = raw.simple_frames("(SELECT 77)").await;
    assert_eq!(data_rows_text(&paren_simple), vec![vec![Some("77".to_string())]]);

    let exp_simple = raw.simple_frames("EXPLAIN SELECT * FROM err_parent").await;
    assert!(!data_rows_text(&exp_simple).is_empty());
    assert_eq!(command_tag_of(&exp_simple).as_deref(), Some("EXPLAIN"));

    // 0-row DML RETURNING MUST still emit RowDescription ('T') + 0 DataRows + "UPDATE 0"!
    let ret_zero = raw
        .simple_frames("UPDATE err_child SET age = 30 WHERE id = 9999 RETURNING id, email")
        .await;
    assert!(
        ret_zero.iter().any(|(t, _)| *t == b'T'),
        "0-row RETURNING must still emit RowDescription ('T')"
    );
    assert_eq!(data_rows_text(&ret_zero).len(), 0);
    assert_eq!(command_tag_of(&ret_zero).as_deref(), Some("UPDATE 0"));

    // 1-row DML RETURNING must emit RowDescription + 1 DataRow + "UPDATE 1" (not "SELECT 1")!
    let ret_one = raw
        .simple_frames("UPDATE err_child SET age = 30 WHERE id = 1 RETURNING id, age")
        .await;
    assert!(ret_one.iter().any(|(t, _)| *t == b'T'));
    assert_eq!(
        data_rows_text(&ret_one),
        vec![vec![Some("1".to_string()), Some("30".to_string())]]
    );
    assert_eq!(command_tag_of(&ret_one).as_deref(), Some("UPDATE 1"));

    // Verify `TABLE err_parent` and 0-row `RETURNING` over Extended protocol (`tokio-postgres`) too!
    let client = connect_pg(port, "postgres").await;
    let tbl_ext = client.query("TABLE err_parent", &[]).await.unwrap();
    assert_eq!(tbl_ext.len(), 1);
    assert_eq!(tbl_ext[0].get::<_, i32>(0), 1);

    let vals_ext = client.query("VALUES (11, 'eleven')", &[]).await.unwrap();
    assert_eq!(vals_ext.len(), 1);

    let ret_zero_ext = client
        .query("DELETE FROM err_child WHERE id = 8888 RETURNING id, email", &[])
        .await
        .unwrap();
    assert!(ret_zero_ext.is_empty());
}
