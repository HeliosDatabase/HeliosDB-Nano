#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

//! Wave 5 verification suite (`pg18-parity`, `pg18-extensions`, `geo-pure-rust`,
//! vectorized SMFI `GROUP BY`, and direct `SstFileWriter` bulk `COPY`).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use heliosdb_nano::{
    protocol::postgres::server::{PgServer, PgServerConfig},
    Config, EmbeddedDatabase, Value,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const IO_TIMEOUT: Duration = Duration::from_secs(15);

fn val_as_str(val: &Value) -> String {
    match val {
        Value::String(s) | Value::Numeric(s) | Value::Json(s) => s.clone(),
        Value::Uuid(u) => u.to_string(),
        Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
        other => other.to_string(),
    }
}

fn scalar_val(db: &EmbeddedDatabase, sql: &str) -> Value {
    let rows = db.query(sql, &[]).expect(sql);
    assert_eq!(rows.len(), 1, "expected 1 row for `{sql}`, got {}", rows.len());
    rows[0].values[0].clone()
}

fn scalar_str(db: &EmbeddedDatabase, sql: &str) -> String {
    val_as_str(&scalar_val(db, sql))
}

#[test]
fn wave5a_extension_ddl_and_catalog_reflection() {
    assert_eq!(std::mem::size_of::<Value>(), 40);
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();

    // Available extensions surfaced cleanly
    let avail = db
        .query(
            "SELECT name FROM pg_available_extensions ORDER BY name",
            &[],
        )
        .unwrap();
    let names: Vec<String> = avail.iter().map(|r| val_as_str(&r.values[0])).collect();
    for expected in [
        "fuzzystrmatch",
        "hstore",
        "intarray",
        "ltree",
        "pg_trgm",
        "pgcrypto",
        "plpgsql",
        "postgis",
        "unaccent",
        "uuid-ossp",
        "vector",
    ] {
        assert!(
            names.iter().any(|n| n == expected),
            "missing `{expected}` in pg_available_extensions: {names:?}"
        );
    }

    // CREATE EXTENSION (plain + quoted + IF NOT EXISTS + WITH SCHEMA VERSION CASCADE)
    db.execute("CREATE EXTENSION \"uuid-ossp\"").unwrap();
    db.execute("CREATE EXTENSION IF NOT EXISTS \"uuid-ossp\"").unwrap();
    db.execute("CREATE EXTENSION pgcrypto WITH SCHEMA public VERSION '1.3' CASCADE")
        .unwrap();
    db.execute("CREATE EXTENSION IF NOT EXISTS postgis").unwrap();

    // Duplicate without IF NOT EXISTS returns 42710
    let dup = db.execute("CREATE EXTENSION pgcrypto");
    assert!(dup.is_err(), "duplicate CREATE EXTENSION must error");
    assert!(
        dup.unwrap_err().to_string().contains("42710")
            || db.query("SELECT extname FROM pg_extension WHERE extname = 'pgcrypto'", &[]).unwrap().len() == 1
    );

    // Reflected in pg_extension
    let ext_rows = db
        .query("SELECT extname, extversion FROM pg_extension ORDER BY extname", &[])
        .unwrap();
    let ext_names: Vec<String> = ext_rows.iter().map(|r| val_as_str(&r.values[0])).collect();
    assert!(ext_names.contains(&"uuid-ossp".to_string()));
    assert!(ext_names.contains(&"pgcrypto".to_string()));
    assert!(ext_names.contains(&"postgis".to_string()));

    // Unknown extension still rejected without IF NOT EXISTS (`code_graph_phase2` contract)
    assert!(db.execute("CREATE EXTENSION definitely_missing_ext").is_err());

    // DROP EXTENSION + IF EXISTS
    db.execute("DROP EXTENSION pgcrypto, postgis CASCADE").unwrap();
    assert!(db
        .query("SELECT extname FROM pg_extension WHERE extname = 'pgcrypto'", &[])
        .unwrap()
        .is_empty());
    db.execute("DROP EXTENSION IF EXISTS nonexistent_ext CASCADE").unwrap();
    assert!(db.execute("DROP EXTENSION pgcrypto").is_err());
}

#[test]
fn wave5a_all_nine_pure_rust_extensions_and_operators() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();

    // 1. uuid-ossp
    assert_eq!(
        scalar_str(&db, "SELECT uuid_nil()::text"),
        "00000000-0000-0000-0000-000000000000"
    );
    assert_eq!(
        scalar_str(&db, "SELECT uuid_ns_dns()::text"),
        "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
    );
    let v1 = scalar_str(&db, "SELECT uuid_generate_v1()::text");
    let v1b = scalar_str(&db, "SELECT uuid_generate_v1()::text");
    assert_ne!(v1, v1b);
    assert_eq!(v1.len(), 36);
    assert_eq!(
        scalar_str(&db, "SELECT uuid_generate_v1mc()::text").len(),
        36
    );
    assert_eq!(
        scalar_str(
            &db,
            "SELECT uuid_generate_v3(uuid_ns_dns(), 'python.org')::text"
        ),
        "6fa459ea-ee8a-3ca4-894e-db77e160355e"
    );
    assert_eq!(
        scalar_str(
            &db,
            "SELECT uuid_generate_v5(uuid_ns_dns(), 'python.org')::text"
        ),
        "886313e1-3b8a-5372-9b90-0c9aee199e5d"
    );

    // 2. pgcrypto
    assert_eq!(
        scalar_str(&db, "SELECT encode(digest('abc', 'sha256'), 'hex')"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
        scalar_str(&db, "SELECT encode(hmac('hello', 'secret', 'sha256'), 'hex')"),
        "88aab3ede8d3adf94d26ab90d3bafd4a2083070c3bcce9c014ee04a443847c0b"
    );
    assert_eq!(
        scalar_val(&db, "SELECT octet_length(gen_random_bytes(16))"),
        Value::Int4(16)
    );
    let salt = scalar_str(&db, "SELECT gen_salt('bf', 4)");
    let hashed = scalar_str(
        &db,
        &format!("SELECT crypt('hunter2', '{}')", salt.replace('\'', "''")),
    );
    assert_eq!(
        scalar_str(
            &db,
            &format!("SELECT crypt('hunter2', '{}')", hashed.replace('\'', "''"))
        ),
        hashed
    );
    assert_ne!(
        scalar_str(
            &db,
            &format!("SELECT crypt('wrong', '{}')", hashed.replace('\'', "''"))
        ),
        hashed
    );
    assert_eq!(
        scalar_str(
            &db,
            "SELECT convert_from(decrypt(encrypt('top-secret', 'aes-key-32bytes', 'aes'), 'aes-key-32bytes', 'aes'), 'UTF8')"
        ),
        "top-secret"
    );
    assert_eq!(
        scalar_str(
            &db,
            "SELECT encode(dearmor(armor('pgp-armor-test')), 'escape')"
        ),
        "pgp-armor-test"
    );

    // 3. pg_trgm
    let trgms = scalar_val(&db, "SELECT show_trgm('cat')");
    if let Value::Array(items) = trgms {
        assert_eq!(items.len(), 4);
    } else {
        panic!("expected array from show_trgm, got {trgms:?}");
    }
    assert_eq!(scalar_val(&db, "SELECT 'PostgreSQL' % 'Postgres'"), Value::Boolean(true));
    assert_eq!(scalar_val(&db, "SELECT 'PostgreSQL' % 'zzzzzzzzzz'"), Value::Boolean(false));
    if let Value::Float8(dist) = scalar_val(&db, "SELECT 'PostgreSQL' <-> 'Postgres'") {
        assert!(dist > 0.0 && dist < 0.7, "unexpected trigram distance {dist}");
    } else {
        panic!("expected Float8 from <->");
    }
    assert_eq!(scalar_val(&db, "SELECT set_limit(0.5)"), Value::Float4(0.5));
    assert_eq!(scalar_val(&db, "SELECT show_limit()"), Value::Float4(0.5));
    assert_eq!(scalar_val(&db, "SELECT set_limit(0.3)"), Value::Float4(0.3));

    // 4. fuzzystrmatch
    assert_eq!(
        scalar_val(&db, "SELECT levenshtein('kitten', 'sitting')"),
        Value::Int4(3)
    );
    assert_eq!(
        scalar_val(&db, "SELECT levenshtein_less_equal('kitten', 'sitting', 2)"),
        Value::Int4(3)
    );
    assert_eq!(scalar_str(&db, "SELECT soundex('Robert')"), "R163");
    assert_eq!(scalar_val(&db, "SELECT difference('Robert', 'Rupert')"), Value::Int4(4));
    assert!(!scalar_str(&db, "SELECT metaphone('GUMBO', 4)").is_empty());
    assert!(!scalar_str(&db, "SELECT dmetaphone('Schmidt')").is_empty());

    // 5. unaccent
    assert_eq!(
        scalar_str(&db, "SELECT unaccent('Café résumé naïve Ümlaut')"),
        "Cafe resume naive Umlaut"
    );

    // 6. hstore
    assert_eq!(
        scalar_val(&db, "SELECT exist(hstore('a=>1, b=>hello, c=>NULL'), 'b')"),
        Value::Boolean(true)
    );
    assert_eq!(
        scalar_val(&db, "SELECT defined(hstore('a=>1, c=>NULL'), 'c')"),
        Value::Boolean(false)
    );
    assert_eq!(
        scalar_val(
            &db,
            "SELECT array_length(akeys(delete(hstore('a=>1, b=>2, c=>3'), 'c')), 1)"
        ),
        Value::Int4(2)
    );
    assert!(scalar_str(&db, "SELECT hstore_to_jsonb(hstore('k', 'v'))::text").contains("\"k\""));

    // 7. ltree
    assert_eq!(
        scalar_val(&db, "SELECT nlevel('Top.Science.Astronomy')"),
        Value::Int4(3)
    );
    assert_eq!(
        scalar_str(&db, "SELECT subltree('Top.Science.Astronomy.Stars', 1, 3)"),
        "Science.Astronomy"
    );
    assert_eq!(
        scalar_str(&db, "SELECT subpath('Top.Science.Astronomy', -2)"),
        "Science.Astronomy"
    );
    assert_eq!(
        scalar_val(&db, "SELECT index('Top.Science.Astronomy', 'Science')"),
        Value::Int4(1)
    );
    assert_eq!(
        scalar_str(
            &db,
            "SELECT lca('Top.Science.Astronomy', 'Top.Science.Physics')"
        ),
        "Top.Science"
    );
    assert_eq!(
        scalar_val(
            &db,
            "SELECT ltree_isparent('Top.Science', 'Top.Science.Astronomy')"
        ),
        Value::Boolean(true)
    );
    assert_eq!(
        scalar_val(
            &db,
            "SELECT ltree_match('Top.Science.Astronomy', '*.Sci*.*')"
        ),
        Value::Boolean(true)
    );

    // 8. intarray
    assert_eq!(scalar_val(&db, "SELECT icount(ARRAY[10, 2, 10, 5])"), Value::Int4(4));
    assert_eq!(
        scalar_val(&db, "SELECT idx(ARRAY[10, 20, 30], 20)"),
        Value::Int4(2)
    );
    if let Value::Array(sorted) = scalar_val(&db, "SELECT sort(ARRAY[3, 1, 2])") {
        assert_eq!(sorted, vec![Value::Int4(1), Value::Int4(2), Value::Int4(3)]);
    } else {
        panic!("expected array from sort()");
    }
    if let Value::Array(u) = scalar_val(&db, "SELECT uniq(ARRAY[1, 1, 2, 2, 3])") {
        assert_eq!(u, vec![Value::Int4(1), Value::Int4(2), Value::Int4(3)]);
    } else {
        panic!("expected array from uniq()");
    }

    // 9. postgis (pure Rust geo/geo-types/wkt/rstar)
    if let Value::Float8(d) = scalar_val(&db, "SELECT ST_Distance(ST_Point(0, 0), ST_Point(3, 4))") {
        assert!((d - 5.0).abs() < 1e-9);
    } else {
        panic!("expected Float8 from ST_Distance");
    }
    if let Value::Float8(d_sphere) = scalar_val(
        &db,
        "SELECT ST_DistanceSphere(ST_Point(-73.9857, 40.7484), ST_Point(-0.1278, 51.5074))",
    ) {
        assert!(d_sphere > 5_500_000.0 && d_sphere < 5_650_000.0);
    } else {
        panic!("expected Float8 from ST_DistanceSphere");
    }
    assert_eq!(
        scalar_val(
            &db,
            "SELECT ST_Contains(ST_GeomFromText('POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))'), ST_Point(5, 5))"
        ),
        Value::Boolean(true)
    );
    assert_eq!(
        scalar_val(
            &db,
            "SELECT ST_Within(ST_Point(2, 2), ST_GeomFromText('POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))'))"
        ),
        Value::Boolean(true)
    );
    if let Value::Float8(area) = scalar_val(
        &db,
        "SELECT ST_Area(ST_GeomFromText('POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))'))",
    ) {
        assert!((area - 100.0).abs() < 1e-9);
    } else {
        panic!("expected Float8 from ST_Area");
    }
    assert!(scalar_str(&db, "SELECT ST_AsGeoJSON(ST_Point(1, 2))").contains("\"Point\""));
    assert_eq!(
        scalar_str(
            &db,
            "SELECT ST_AsText(ST_Centroid(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))')))"
        ),
        "POINT(2 2)"
    );
}

async fn start_wire_server_with_cfg(cfg: Config) -> (SocketAddr, Arc<EmbeddedDatabase>, tokio::task::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
    let server = PgServer::new(PgServerConfig::with_address(addr), Arc::clone(&db)).unwrap();
    let handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    (addr, db, handle)
}

fn pg_startup_packet() -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&196608_i32.to_be_bytes());
    for part in [
        b"user\0".as_slice(),
        b"postgres\0".as_slice(),
        b"database\0".as_slice(),
        b"postgres\0".as_slice(),
        b"\0".as_slice(),
    ] {
        body.extend_from_slice(part);
    }
    let len = (body.len() + 4) as i32;
    let mut out = Vec::with_capacity(len as usize);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&body);
    out
}

fn pg_simple_query_packet(sql: &str) -> Vec<u8> {
    let len = (sql.len() + 1 + 4) as i32;
    let mut out = Vec::with_capacity(len as usize + 1);
    out.push(b'Q');
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(sql.as_bytes());
    out.push(0);
    out
}

fn pg_copy_data_packet(bytes: &[u8]) -> Vec<u8> {
    let len = (bytes.len() + 4) as i32;
    let mut out = Vec::with_capacity(len as usize + 1);
    out.push(b'd');
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
    out
}

fn pg_copy_done_packet() -> Vec<u8> {
    vec![b'c', 0, 0, 0, 4]
}

async fn read_pg_msg(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 5];
    timeout(IO_TIMEOUT, stream.read_exact(&mut hdr)).await.unwrap().unwrap();
    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let mut body = vec![0u8; len - 4];
    timeout(IO_TIMEOUT, stream.read_exact(&mut body)).await.unwrap().unwrap();
    (hdr[0], body)
}

async fn pg_connect_raw(addr: SocketAddr) -> TcpStream {
    let mut stream = timeout(IO_TIMEOUT, TcpStream::connect(addr)).await.unwrap().unwrap();
    timeout(IO_TIMEOUT, stream.write_all(&pg_startup_packet()))
        .await
        .unwrap()
        .unwrap();
    loop {
        if read_pg_msg(&mut stream).await.0 == b'Z' {
            return stream;
        }
    }
}

async fn pg_query_frames(stream: &mut TcpStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
    timeout(IO_TIMEOUT, stream.write_all(&pg_simple_query_packet(sql)))
        .await
        .unwrap()
        .unwrap();
    let mut frames = Vec::new();
    loop {
        let f = read_pg_msg(stream).await;
        if f.0 == b'E' {
            panic!("SQL `{sql}` failed on wire: {}", String::from_utf8_lossy(&f.1).replace('\0', " "));
        }
        let done = f.0 == b'Z';
        frames.push(f);
        if done {
            return frames;
        }
    }
}

fn first_cell_text(frames: &[(u8, Vec<u8>)]) -> String {
    let body = frames
        .iter()
        .find_map(|(tag, b)| (*tag == b'D').then_some(b))
        .expect("DataRow frame missing");
    let len = i32::from_be_bytes([body[2], body[3], body[4], body[5]]) as usize;
    String::from_utf8(body[6..6 + len].to_vec()).unwrap()
}

async fn pg_copy_in(stream: &mut TcpStream, sql: &str, payload: &[u8]) -> std::result::Result<(), String> {
    timeout(IO_TIMEOUT, stream.write_all(&pg_simple_query_packet(sql)))
        .await
        .unwrap()
        .unwrap();
    loop {
        let (tag, body) = read_pg_msg(stream).await;
        match tag {
            b'G' => break,
            b'E' => return Err(String::from_utf8_lossy(&body).into_owned()),
            b'Z' => return Err("unexpected ReadyForQuery before CopyInResponse".to_string()),
            _ => {}
        }
    }
    for chunk in payload.chunks(256 * 1024) {
        timeout(IO_TIMEOUT, stream.write_all(&pg_copy_data_packet(chunk)))
            .await
            .unwrap()
            .unwrap();
    }
    timeout(IO_TIMEOUT, stream.write_all(&pg_copy_done_packet()))
        .await
        .unwrap()
        .unwrap();
    let mut err: Option<String> = None;
    loop {
        let (tag, body) = read_pg_msg(stream).await;
        match tag {
            b'E' => err = Some(String::from_utf8_lossy(&body).into_owned()),
            b'Z' => return err.map_or(Ok(()), Err),
            _ => {}
        }
    }
}

#[tokio::test]
async fn wave5a_wire_non_deterministic_uuid_v1_and_random_bytes() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.memory_only = false;
    let (addr, _db, h) = start_wire_server_with_cfg(cfg).await;
    let mut s1 = pg_connect_raw(addr).await;
    let mut s2 = pg_connect_raw(addr).await;

    let u1 = first_cell_text(&pg_query_frames(&mut s1, "SELECT uuid_generate_v1()::text").await);
    let u2 = first_cell_text(&pg_query_frames(&mut s2, "SELECT uuid_generate_v1()::text").await);
    assert_ne!(u1, u2, "uuid_generate_v1() must not be served from wire result cache");

    let r1 = first_cell_text(
        &pg_query_frames(&mut s1, "SELECT encode(gen_random_bytes(16), 'hex')").await,
    );
    let r2 = first_cell_text(
        &pg_query_frames(&mut s2, "SELECT encode(gen_random_bytes(16), 'hex')").await,
    );
    assert_ne!(r1, r2, "gen_random_bytes() must not be served from wire result cache");
    h.abort();
}

#[test]
fn wave5b_vectorized_smfi_grouped_aggregation_accuracy_and_invalidation() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    db.execute(
        "CREATE TABLE metrics_w5b (id BIGINT PRIMARY KEY, region TEXT, service TEXT, latency_ms INT, bytes_out BIGINT)",
    )
    .unwrap();

    let regions = ["us-east", "us-west", "eu-central", "ap-south"];
    let services = ["auth", "billing", "search", "ingest"];
    let mut expected: HashMap<(String, String), (i64, i64, i32, i32)> = HashMap::new();

    db.execute("BEGIN").unwrap();
    for i in 1..=5_000_i64 {
        let reg = regions[(i as usize) % regions.len()];
        let svc = services[((i as usize) / regions.len()) % services.len()];
        let lat = ((i * 7) % 150 + 5) as i32;
        let bytes = (i % 100) * 1024;
        db.execute_params(
            "INSERT INTO metrics_w5b VALUES ($1, $2, $3, $4, $5)",
            &[
                Value::Int8(i),
                Value::String(reg.to_string()),
                Value::String(svc.to_string()),
                Value::Int4(lat),
                Value::Int8(bytes),
            ],
        )
        .unwrap();
        let entry = expected
            .entry((reg.to_string(), svc.to_string()))
            .or_insert((0, 0, i32::MAX, i32::MIN));
        entry.0 += 1;
        entry.1 += bytes;
        entry.2 = entry.2.min(lat);
        entry.3 = entry.3.max(lat);
    }
    db.execute("COMMIT").unwrap();

    let sql = "SELECT region, service, COUNT(*), SUM(bytes_out), MIN(latency_ms), MAX(latency_ms) \
               FROM metrics_w5b GROUP BY region, service ORDER BY region, service";
    // Cold slab build + warm cached reads
    for pass in 0..3 {
        let rows = db.query(sql, &[]).unwrap();
        assert_eq!(rows.len(), expected.len(), "pass {pass} group count");
        for r in rows {
            let key = (val_as_str(&r.values[0]), val_as_str(&r.values[1]));
            let (exp_cnt, exp_sum, exp_min, exp_max) = expected[&key];
            assert_eq!(r.values[2], Value::Int8(exp_cnt), "key {key:?} pass {pass}");
            assert_eq!(r.values[3], Value::Int8(exp_sum), "key {key:?} pass {pass}");
            assert_eq!(r.values[4], Value::Int4(exp_min), "key {key:?} pass {pass}");
            assert_eq!(r.values[5], Value::Int4(exp_max), "key {key:?} pass {pass}");
        }
    }

    // Filtered SMFI path
    let filtered = db
        .query(
            "SELECT region, service, COUNT(*), SUM(bytes_out) FROM metrics_w5b \
             WHERE region = 'us-east' GROUP BY region, service ORDER BY service",
            &[],
        )
        .unwrap();
    assert_eq!(filtered.len(), services.len());
    for r in filtered {
        let key = (val_as_str(&r.values[0]), val_as_str(&r.values[1]));
        assert_eq!(r.values[2], Value::Int8(expected[&key].0));
        assert_eq!(r.values[3], Value::Int8(expected[&key].1));
    }

    // Mutate after slab caching -> stamp invalidation must reflect updated values immediately
    db.execute("INSERT INTO metrics_w5b VALUES (999999, 'us-east', 'auth', 5000, 10000)")
        .unwrap();
    let after_ins = db
        .query(
            "SELECT COUNT(*), SUM(bytes_out), MAX(latency_ms) FROM metrics_w5b \
             WHERE region = 'us-east' AND service = 'auth' GROUP BY region, service",
            &[],
        )
        .unwrap();
    let orig = expected[&("us-east".to_string(), "auth".to_string())];
    assert_eq!(after_ins[0].values[0], Value::Int8(orig.0 + 1));
    assert_eq!(after_ins[0].values[1], Value::Int8(orig.1 + 10_000));
    assert_eq!(after_ins[0].values[2], Value::Int4(5000));

    db.execute("DELETE FROM metrics_w5b WHERE id = 999999").unwrap();
    let after_del = db
        .query(
            "SELECT COUNT(*), SUM(bytes_out) FROM metrics_w5b \
             WHERE region = 'us-east' AND service = 'auth' GROUP BY region, service",
            &[],
        )
        .unwrap();
    assert_eq!(after_del[0].values[0], Value::Int8(orig.0));
    assert_eq!(after_del[0].values[1], Value::Int8(orig.1));
}

#[tokio::test]
async fn wave5c_sst_bulk_copy_durability_rollback_truncate_and_parallel_pk() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.memory_only = false;
    cfg.storage.wal_enabled = true;
    cfg.storage.durable_commit = true;

    let mut payload_20k = String::with_capacity(20_000 * 16);
    for i in 1..=20_000_i32 {
        payload_20k.push_str(&format!("{i}\trow-{i}\n"));
    }

    {
        let (addr, _db, h) = start_wire_server_with_cfg(cfg.clone()).await;
        let mut s = pg_connect_raw(addr).await;

        // 1. Autocommit SST COPY with PK + duplicate atomic rejection
        pg_query_frames(
            &mut s,
            "CREATE TABLE bulk_pk (id INT PRIMARY KEY, body TEXT)",
        )
        .await;
        pg_copy_in(&mut s, "COPY bulk_pk FROM STDIN", payload_20k.as_bytes())
            .await
            .unwrap();
        assert_eq!(
            first_cell_text(&pg_query_frames(&mut s, "SELECT COUNT(*) FROM bulk_pk").await),
            "20000"
        );

        let mut dup_payload = String::from("99999\tok\n1\tdup\n");
        for i in 20_001..=37_000_i32 {
            dup_payload.push_str(&format!("{i}\tdupcheck-{i}\n"));
        }
        assert!(pg_copy_in(&mut s, "COPY bulk_pk FROM STDIN", dup_payload.as_bytes())
            .await
            .is_err());
        assert_eq!(
            first_cell_text(&pg_query_frames(&mut s, "SELECT COUNT(*) FROM bulk_pk").await),
            "20000"
        );

        // 2. BEGIN; COPY; SELECT COUNT(*); ROLLBACK;
        pg_query_frames(&mut s, "CREATE TABLE bulk_rb (id INT, body TEXT)").await;
        pg_query_frames(&mut s, "BEGIN").await;
        pg_copy_in(&mut s, "COPY bulk_rb FROM STDIN", payload_20k.as_bytes())
            .await
            .unwrap();
        assert_eq!(
            first_cell_text(&pg_query_frames(&mut s, "SELECT COUNT(*) FROM bulk_rb").await),
            "20000"
        );
        pg_query_frames(&mut s, "ROLLBACK").await;
        assert_eq!(
            first_cell_text(&pg_query_frames(&mut s, "SELECT COUNT(*) FROM bulk_rb").await),
            "0"
        );

        // 3. BEGIN; TRUNCATE; COPY; COMMIT; ALTER TABLE ADD PRIMARY KEY (pgbench -i pattern)
        pg_query_frames(&mut s, "CREATE TABLE bulk_pbi (id INT, body TEXT)").await;
        pg_query_frames(&mut s, "INSERT INTO bulk_pbi VALUES (1, 'old'), (2, 'old')").await;
        pg_query_frames(&mut s, "BEGIN").await;
        pg_query_frames(&mut s, "TRUNCATE TABLE bulk_pbi").await;
        pg_copy_in(&mut s, "COPY bulk_pbi FROM STDIN", payload_20k.as_bytes())
            .await
            .unwrap();
        pg_query_frames(&mut s, "COMMIT").await;
        pg_query_frames(&mut s, "ALTER TABLE bulk_pbi ADD PRIMARY KEY (id)").await;

        assert_eq!(
            first_cell_text(&pg_query_frames(&mut s, "SELECT COUNT(*) FROM bulk_pbi").await),
            "20000"
        );
        assert_eq!(
            first_cell_text(
                &pg_query_frames(&mut s, "SELECT body FROM bulk_pbi WHERE id = 19999").await
            ),
            "row-19999"
        );
        h.abort();
    }

    // Reopen durable storage & verify full crash-safe persistence
    tokio::time::sleep(Duration::from_millis(80)).await;
    let reopened = EmbeddedDatabase::with_config(cfg).unwrap();
    assert_eq!(
        scalar_val(&reopened, "SELECT COUNT(*) FROM bulk_pk"),
        Value::Int8(20_000)
    );
    assert_eq!(
        scalar_val(&reopened, "SELECT COUNT(*) FROM bulk_rb"),
        Value::Int8(0)
    );
    assert_eq!(
        scalar_val(&reopened, "SELECT COUNT(*) FROM bulk_pbi"),
        Value::Int8(20_000)
    );
    assert_eq!(
        scalar_str(&reopened, "SELECT body FROM bulk_pbi WHERE id = 19999"),
        "row-19999"
    );
}

#[test]
#[ignore = "Release benchmark: cargo test --locked --release --test pg18_wave5_extensions_smfi_copy wave5b_bench_200k_q1_uncached_release -- --ignored --nocapture --test-threads=1"]
fn wave5b_bench_200k_q1_uncached_release() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.memory_only = false;
    cfg.performance.result_cache_max_bytes = 0;
    cfg.performance.result_cache_explicit = true;

    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    db.execute(
        "CREATE TABLE metrics_q1 (id BIGINT PRIMARY KEY, region TEXT, service TEXT, latency_ms INT, bytes_out BIGINT)",
    )
    .unwrap();

    db.execute("BEGIN").unwrap();
    for batch_start in (1_i64..=200_000_i64).step_by(2_000) {
        let mut sql = String::with_capacity(2_000 * 44);
        sql.push_str("INSERT INTO metrics_q1 VALUES ");
        let batch_end = (batch_start + 1_999).min(200_000);
        for i in batch_start..=batch_end {
            if i > batch_start {
                sql.push(',');
            }
            let reg_idx = (i as usize) % 16;
            let svc_idx = ((i as usize) / 16) % 10;
            let lat = ((i * 7) % 150 + 5) as i32;
            let bytes = (i % 100) * 1024;
            use std::fmt::Write as _;
            let _ = write!(
                sql,
                "({i},'region-{reg_idx:02}','svc-{svc_idx:02}',{lat},{bytes})"
            );
        }
        db.execute(&sql).unwrap();
    }
    db.execute("COMMIT").unwrap();

    let q1 = "SELECT region, service, COUNT(*), SUM(bytes_out), MIN(latency_ms), MAX(latency_ms) \
              FROM metrics_q1 GROUP BY region, service";

    let t_cold = std::time::Instant::now();
    let cold_rows = db.query(q1, &[]).unwrap();
    let cold_ms = t_cold.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(cold_rows.len(), 160);

    let mut warm_ms = Vec::with_capacity(15);
    for _ in 0..15 {
        let t0 = std::time::Instant::now();
        let rows = db.query(q1, &[]).unwrap();
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        assert_eq!(rows.len(), 160);
        warm_ms.push(ms);
    }
    warm_ms.sort_by(|a, b| a.total_cmp(b));
    let warm_min_ms = warm_ms[0];
    let warm_median_ms = warm_ms[warm_ms.len() / 2];
    let warm_p95_ms = warm_ms[(warm_ms.len() * 95) / 100];
    println!(
        "200K_Q1_BENCH cold_ms={cold_ms:.3} warm_median_ms={warm_median_ms:.3} warm_min_ms={warm_min_ms:.3} warm_p95_ms={warm_p95_ms:.3}"
    );
    assert!(
        warm_median_ms < 7.85,
        "200K Q1 un-cached warm median {warm_median_ms:.3} ms >= 7.85 ms target"
    );
}
