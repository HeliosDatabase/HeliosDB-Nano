#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::too_many_lines
)]

use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::{EmbeddedDatabase, Result, Tuple, Value};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const TIMEOUT: Duration = Duration::from_secs(10);

fn q(db: &EmbeddedDatabase, sql: &str) -> Result<Vec<Tuple>> {
    db.query(sql, &[])
}

fn txt(v: &Value) -> String {
    match v {
        Value::String(s) | Value::Json(s) => s.clone(),
        Value::Array(items) => {
            let inner: Vec<String> = items.iter().map(txt).collect();
            format!("{{{}}}", inner.join(", "))
        }
        other => other.to_string(),
    }
}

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

fn put_cstr(buf: &mut BytesMut, value: &str) {
    buf.extend_from_slice(value.as_bytes());
    buf.put_u8(0);
}

fn frontend_message(tag: u8, body: BytesMut) -> BytesMut {
    let mut out = BytesMut::with_capacity(5 + body.len());
    out.put_u8(tag);
    out.put_i32((body.len() + 4) as i32);
    out.extend_from_slice(&body);
    out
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

    async fn send_bytes(&mut self, bytes: &[u8]) {
        timeout(TIMEOUT, self.stream.write_all(bytes)).await.unwrap().unwrap();
    }

    async fn simple_frames(&mut self, sql: &str) -> Vec<(u8, Vec<u8>)> {
        let mut body = BytesMut::new();
        put_cstr(&mut body, sql);
        let frame = frontend_message(b'Q', body);
        self.send_bytes(&frame).await;
        self.collect_until_ready().await
    }
}

#[test]
fn sql2023_json_constructors_queries_and_json_table() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path().to_str().unwrap()).unwrap();

    // JSON_OBJECT
    let rows = q(&db, "SELECT JSON_OBJECT('a' : 1, 'b' : NULL NULL ON NULL)").unwrap();
    assert_eq!(rows.len(), 1);
    let parsed: serde_json::Value = serde_json::from_str(&txt(&rows[0].values[0])).unwrap();
    assert_eq!(parsed, serde_json::json!({"a": 1, "b": null}));

    let rows = q(&db, "SELECT JSON_OBJECT('a' : 1, 'b' : NULL ABSENT ON NULL)").unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&txt(&rows[0].values[0])).unwrap();
    assert_eq!(parsed, serde_json::json!({"a": 1}));

    let dup_err = q(&db, "SELECT JSON_OBJECT('k' : 1, 'k' : 2 WITH UNIQUE KEYS)");
    assert!(dup_err.is_err(), "WITH UNIQUE KEYS must reject duplicate keys");

    // JSON_ARRAY
    let rows = q(&db, "SELECT JSON_ARRAY(1, NULL, 'a' ABSENT ON NULL)").unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&txt(&rows[0].values[0])).unwrap();
    assert_eq!(parsed, serde_json::json!([1, "a"]));

    let rows = q(&db, "SELECT JSON_ARRAY(1, NULL, 'a' NULL ON NULL)").unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&txt(&rows[0].values[0])).unwrap();
    assert_eq!(parsed, serde_json::json!([1, null, "a"]));

    // JSON_SCALAR & JSON_SERIALIZE
    let rows = q(
        &db,
        "SELECT JSON_SCALAR(NULL::text), JSON_SCALAR(42), JSON_SCALAR('hi')",
    )
    .unwrap();
    assert_eq!(rows[0].values[0], Value::Null);
    assert_eq!(txt(&rows[0].values[1]), "42");
    assert_eq!(txt(&rows[0].values[2]), "\"hi\"");

    let rows = q(&db, "SELECT JSON_SERIALIZE('{\"a\":1}'::jsonb RETURNING text)").unwrap();
    let ser: serde_json::Value = serde_json::from_str(&txt(&rows[0].values[0])).unwrap();
    assert_eq!(ser, serde_json::json!({"a": 1}));

    // JSON_EXISTS, JSON_VALUE, JSON_QUERY
    let rows = q(&db, "SELECT JSON_EXISTS('{\"a\":[1,2,3]}'::jsonb, '$.a[*] ? (@ == 2)')").unwrap();
    assert_eq!(rows[0].values[0], Value::Boolean(true));

    let rows = q(
        &db,
        "SELECT JSON_VALUE('{}'::jsonb, '$.missing' RETURNING INT4 DEFAULT -1 ON EMPTY)",
    )
    .unwrap();
    assert_eq!(txt(&rows[0].values[0]), "-1");

    let rows = q(&db, "SELECT JSON_QUERY('{\"a\":[1,2]}'::jsonb, '$.a' WITH WRAPPER)").unwrap();
    let wrapped: serde_json::Value = serde_json::from_str(&txt(&rows[0].values[0])).unwrap();
    assert_eq!(wrapped, serde_json::json!([[1, 2]]));

    // JSON_TABLE with ORDINALITY, EXISTS, and NESTED PATH LEFT-lateral semantics
    let rows = q(
        &db,
        "SELECT jt.ord, jt.id, jt.has_tags, jt.tag \
         FROM JSON_TABLE(\
           '[{\"id\":1,\"tags\":[\"a\",\"b\"]},{\"id\":2}]'::jsonb, \
           '$[*]' \
           COLUMNS (\
             ord FOR ORDINALITY, \
             id INT4 PATH '$.id', \
             has_tags BOOL EXISTS PATH '$.tags', \
             NESTED PATH '$.tags[*]' COLUMNS (tag TEXT PATH '$')\
           )\
         ) AS jt \
         ORDER BY jt.id, jt.tag NULLS LAST",
    )
    .unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(txt(&rows[0].values[1]), "1");
    assert_eq!(rows[0].values[2], Value::Boolean(true));
    assert_eq!(txt(&rows[0].values[3]), "a");
    assert_eq!(txt(&rows[1].values[1]), "1");
    assert_eq!(txt(&rows[1].values[3]), "b");
    assert_eq!(txt(&rows[2].values[1]), "2");
    assert_eq!(rows[2].values[2], Value::Boolean(false));
    assert_eq!(rows[2].values[3], Value::Null);

    // Lateral table correlation
    db.execute("CREATE TABLE jt_docs (id INT PRIMARY KEY, payload JSONB)")
        .unwrap();
    db.execute("INSERT INTO jt_docs VALUES (10, '{\"items\":[{\"sku\":\"X1\"},{\"sku\":\"Y2\"}]}')")
        .unwrap();
    let lat = q(
        &db,
        "SELECT d.id, j.sku FROM jt_docs d, \
         JSON_TABLE(d.payload, '$.items[*]' COLUMNS (sku TEXT PATH '$.sku')) AS j \
         ORDER BY j.sku",
    )
    .unwrap();
    assert_eq!(lat.len(), 2);
    assert_eq!(txt(&lat[0].values[0]), "10");
    assert_eq!(txt(&lat[0].values[1]), "X1");
    assert_eq!(txt(&lat[1].values[1]), "Y2");
}

#[test]
fn pg18_arrays_regex_format_math_guc_and_temporal_series() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path().to_str().unwrap()).unwrap();

    // Array functions
    let r = q(
        &db,
        "SELECT array_positions(ARRAY[1, 2, 1, NULL, 1], 1), array_positions(ARRAY[1, NULL, 2], NULL::int)",
    )
    .unwrap();
    assert_eq!(txt(&r[0].values[0]), "{1, 3, 5}");
    assert_eq!(txt(&r[0].values[1]), "{2}");

    let r = q(
        &db,
        "SELECT array_dims(ARRAY[]::int[]), array_ndims(ARRAY[]::int[]), cardinality(ARRAY[]::int[]), trim_array(ARRAY[1, 2, 3], 3)",
    )
    .unwrap();
    assert_eq!(r[0].values[0], Value::Null);
    assert_eq!(r[0].values[1], Value::Null);
    assert_eq!(txt(&r[0].values[2]), "0");
    assert_eq!(txt(&r[0].values[3]), "{}");
    assert!(q(&db, "SELECT trim_array(ARRAY[1, 2], 5)").is_err());

    // Regex functions (matching PG 18.4 live checks)
    let r = q(
        &db,
        "SELECT \
           regexp_count('ababab', 'ab', 2), \
           regexp_instr('ababab', 'ab', 2, 2, 1), \
           regexp_instr('foobarbaz', 'b(a)r', 1, 1, 0, '', 1), \
           regexp_substr('foobarbaz', 'b(a.)', 1, 1, '', 1), \
           regexp_match('foobar', 'o(o)(b)')",
    )
    .unwrap();
    assert_eq!(txt(&r[0].values[0]), "2");
    assert_eq!(txt(&r[0].values[1]), "7");
    assert_eq!(txt(&r[0].values[2]), "5");
    assert_eq!(txt(&r[0].values[3]), "ar");
    assert_eq!(txt(&r[0].values[4]), "{o, b}");

    // Format, quote_*, parse_ident, string & hash
    let r = q(
        &db,
        "SELECT \
           format('%2$s %1$I %3$L', 'MyCol', 'hi', 'a''b'), \
           quote_nullable(NULL), \
           parse_ident('\"MySchema\".tbl'), \
           starts_with('heliosdb', 'helios'), \
           chr(65), \
           ascii('A'), \
           translate('12345', '14', 'ax'), \
           to_hex(255)",
    )
    .unwrap();
    assert_eq!(txt(&r[0].values[0]), "hi \"MyCol\" 'a''b'");
    assert_eq!(txt(&r[0].values[1]), "NULL");
    assert_eq!(txt(&r[0].values[2]), "{MySchema, tbl}");
    assert_eq!(r[0].values[3], Value::Boolean(true));
    assert_eq!(txt(&r[0].values[4]), "A");
    assert_eq!(txt(&r[0].values[5]), "65");
    assert_eq!(txt(&r[0].values[6]), "a23x5");
    assert_eq!(txt(&r[0].values[7]), "ff");

    // Math & num_nulls / num_nonnulls
    let r = q(
        &db,
        "SELECT width_bucket(5.35, 0.024, 10.06, 5), gcd(48, 18), lcm(4, 6), \
         num_nonnulls(1, NULL, 'a'), num_nulls(1, NULL, NULL)",
    )
    .unwrap();
    assert_eq!(txt(&r[0].values[0]), "3");
    assert_eq!(txt(&r[0].values[1]), "6");
    assert_eq!(txt(&r[0].values[2]), "12");
    assert_eq!(txt(&r[0].values[3]), "2");
    assert_eq!(txt(&r[0].values[4]), "2");

    // Temporal generate_series
    let d_rows = q(
        &db,
        "SELECT gs::text FROM generate_series('2025-01-01'::date, '2025-01-03'::date, '1 day'::interval) AS gs",
    )
    .unwrap();
    assert_eq!(d_rows.len(), 3);
    assert!(txt(&d_rows[0].values[0]).starts_with("2025-01-01"));
    assert!(txt(&d_rows[2].values[0]).starts_with("2025-01-03"));

    let zero_step = q(
        &db,
        "SELECT * FROM generate_series('2025-01-01'::date, '2025-01-03'::date, '0 seconds'::interval)",
    );
    assert!(zero_step.is_err());

    // set_config + custom dotted GUC inside expressions
    let cfg = q(
        &db,
        "SELECT set_config('app.tenant_id', 'tenant_99', false), current_setting('app.tenant_id', true)",
    )
    .unwrap();
    assert_eq!(txt(&cfg[0].values[0]), "tenant_99");
    assert_eq!(txt(&cfg[0].values[1]), "tenant_99");
}

#[test]
fn pg_stat_views_expose_valid_schemas_and_live_counts() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path().to_str().unwrap()).unwrap();
    db.execute("CREATE TABLE stats_tbl (id INT PRIMARY KEY, name TEXT)")
        .unwrap();
    db.execute("INSERT INTO stats_tbl VALUES (1, 'a'), (2, 'b')").unwrap();

    for view in [
        "pg_stat_bgwriter",
        "pg_stat_database",
        "pg_stat_statements",
        "pg_stat_user_tables",
        "pg_stat_all_tables",
    ] {
        let rows = q(&db, &format!("SELECT * FROM {view}")).unwrap();
        if view == "pg_stat_user_tables" || view == "pg_stat_all_tables" {
            assert!(
                rows.iter().any(|r| r.values.iter().any(|v| txt(v) == "stats_tbl")),
                "{view} should list stats_tbl"
            );
        } else if view == "pg_stat_bgwriter" || view == "pg_stat_database" {
            assert!(!rows.is_empty(), "{view} must return at least 1 row");
        }
    }
}

#[tokio::test]
async fn extended_protocol_copy_from_stdin_and_to_stdout() {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path().to_str().unwrap()).unwrap());
    db.execute("CREATE TABLE ext_copy_t (id INT PRIMARY KEY, name TEXT)")
        .unwrap();
    let port = serve_pg(Arc::clone(&db)).await;
    let mut raw = RawPg::connect(port, "heliosdb").await;

    // Extended COPY FROM STDIN: Parse + Bind + Describe + Execute + Sync
    let mut p_body = BytesMut::new();
    put_cstr(&mut p_body, "copy_in");
    put_cstr(&mut p_body, "COPY ext_copy_t FROM STDIN");
    p_body.put_i16(0);

    let mut b_body = BytesMut::new();
    put_cstr(&mut b_body, "p_in");
    put_cstr(&mut b_body, "copy_in");
    b_body.put_i16(0);
    b_body.put_i16(0);
    b_body.put_i16(0);

    let mut d_body = BytesMut::new();
    d_body.put_u8(b'P');
    put_cstr(&mut d_body, "p_in");

    let mut e_body = BytesMut::new();
    put_cstr(&mut e_body, "p_in");
    e_body.put_i32(0);

    let mut out = BytesMut::new();
    out.extend_from_slice(&frontend_message(b'P', p_body));
    out.extend_from_slice(&frontend_message(b'B', b_body));
    out.extend_from_slice(&frontend_message(b'D', d_body));
    out.extend_from_slice(&frontend_message(b'E', e_body));
    raw.send_bytes(&out).await;

    let mut saw_no_data = false;
    loop {
        let (tag, _) = raw.read_frame().await;
        if tag == b'n' {
            saw_no_data = true;
        } else if tag == b'G' {
            break;
        } else if tag == b'E' {
            panic!("unexpected error before CopyInResponse");
        }
    }
    assert!(saw_no_data, "Describe portal on COPY should emit NoData");

    // Stream CopyData + CopyDone + Sync
    let mut c1 = BytesMut::new();
    c1.extend_from_slice(b"1\talpha\n2\tbeta\n");
    let mut tail = BytesMut::new();
    tail.extend_from_slice(&frontend_message(b'd', c1));
    tail.extend_from_slice(&frontend_message(b'c', BytesMut::new()));
    tail.extend_from_slice(&frontend_message(b'S', BytesMut::new()));
    raw.send_bytes(&tail).await;

    let frames = raw.collect_until_ready().await;
    let tag = frames
        .iter()
        .find(|(t, _)| *t == b'C')
        .map(|(_, b)| String::from_utf8_lossy(b).trim_end_matches('\0').to_string());
    assert_eq!(tag.as_deref(), Some("COPY 2"));

    // Extended COPY TO STDOUT
    let mut p2 = BytesMut::new();
    put_cstr(&mut p2, "");
    put_cstr(&mut p2, "COPY ext_copy_t TO STDOUT");
    p2.put_i16(0);
    let mut b2 = BytesMut::new();
    put_cstr(&mut b2, "");
    put_cstr(&mut b2, "");
    b2.put_i16(0);
    b2.put_i16(0);
    b2.put_i16(0);
    let mut e2 = BytesMut::new();
    put_cstr(&mut e2, "");
    e2.put_i32(0);
    let mut out2 = BytesMut::new();
    out2.extend_from_slice(&frontend_message(b'P', p2));
    out2.extend_from_slice(&frontend_message(b'B', b2));
    out2.extend_from_slice(&frontend_message(b'E', e2));
    out2.extend_from_slice(&frontend_message(b'S', BytesMut::new()));
    raw.send_bytes(&out2).await;

    let frames2 = raw.collect_until_ready().await;
    assert!(frames2.iter().any(|(t, _)| *t == b'H'), "expected CopyOutResponse");
    let copy_bytes: String = frames2
        .iter()
        .filter(|(t, _)| *t == b'd')
        .map(|(_, b)| String::from_utf8_lossy(b).into_owned())
        .collect();
    assert!(copy_bytes.contains("1\talpha") && copy_bytes.contains("2\tbeta"));

    // DO $$ ... EXCEPTION WHEN unique_violation ... END $$ atomic DML rollback over PGWire
    raw.simple_frames("CREATE TABLE do_atomic_t (id INT PRIMARY KEY)").await;
    let do_frames = raw
        .simple_frames(
            "DO $$ BEGIN \
               INSERT INTO do_atomic_t VALUES (1); \
               INSERT INTO do_atomic_t VALUES (1); \
             EXCEPTION WHEN unique_violation THEN NULL; \
             END $$;",
        )
        .await;
    assert!(!do_frames.iter().any(|(t, _)| *t == b'E'));
    let rows = q(&db, "SELECT COUNT(*) FROM do_atomic_t").unwrap();
    assert_eq!(txt(&rows[0].values[0]), "0");
}

#[test]
fn plpgsql_fast_vm_aliases_strict_cursors_diagnostics_and_dynamic_tg_argv() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path().to_str().unwrap()).unwrap();

    // 10k-iteration fast VM loop + ALIAS FOR + var%TYPE
    db.execute(
        "CREATE FUNCTION sum_loop(n INT) RETURNS BIGINT AS $$
         DECLARE
             limit_n ALIAS FOR $1;
             i limit_n%TYPE := 1;
             cur ALIAS FOR i;
             total BIGINT := 0;
         BEGIN
             WHILE cur <= limit_n LOOP
                 total := total + cur;
                 cur := cur + 1;
             END LOOP;
             RETURN total;
         END;
         $$ LANGUAGE plpgsql",
    )
    .unwrap();
    let rows = q(&db, "SELECT sum_loop(10000)").unwrap();
    assert_eq!(txt(&rows[0].values[0]), "50005000");

    // RETURNING ... INTO STRICT
    db.execute("CREATE TABLE ret_strict (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db.execute(
        "CREATE FUNCTION ins_strict(p_id INT, p_v INT) RETURNS INT AS $$
         DECLARE
             got INT;
         BEGIN
             INSERT INTO ret_strict VALUES (p_id, p_v) RETURNING v INTO STRICT got;
             RETURN got;
         END;
         $$ LANGUAGE plpgsql",
    )
    .unwrap();
    assert_eq!(txt(&q(&db, "SELECT ins_strict(1, 77)").unwrap()[0].values[0]), "77");

    db.execute(
        "CREATE FUNCTION upd_strict(p_id INT) RETURNS INT AS $$
         DECLARE
             got INT;
         BEGIN
             UPDATE ret_strict SET v = v + 1 WHERE id = p_id RETURNING v INTO STRICT got;
             RETURN got;
         END;
         $$ LANGUAGE plpgsql",
    )
    .unwrap();
    let no_row_err = q(&db, "SELECT upd_strict(999)").unwrap_err();
    assert_eq!(no_row_err.raised_sqlstate(), Some("P0002"));

    db.execute("INSERT INTO ret_strict VALUES (2, 10), (3, 10)").unwrap();
    db.execute(
        "CREATE FUNCTION multi_strict() RETURNS INT AS $$
         DECLARE
             got INT;
         BEGIN
             UPDATE ret_strict SET v = 20 WHERE v = 10 RETURNING id INTO STRICT got;
             RETURN got;
         END;
         $$ LANGUAGE plpgsql",
    )
    .unwrap();
    let multi_err = q(&db, "SELECT multi_strict()").unwrap_err();
    assert_eq!(multi_err.raised_sqlstate(), Some("P0003"));

    // FETCH / MOVE extended directions inside PL/pgSQL
    db.execute("CREATE TABLE cur_t (id INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO cur_t VALUES (1), (2), (3), (4)").unwrap();
    db.execute(
        "CREATE FUNCTION cur_probe() RETURNS TEXT AS $$
         DECLARE
             c SCROLL CURSOR FOR SELECT id FROM cur_t ORDER BY id;
             a INT;
             b INT;
         BEGIN
             OPEN c;
             MOVE FORWARD 2 FROM c;
             FETCH NEXT FROM c INTO a;
             FETCH BACKWARD FROM c INTO b;
             CLOSE c;
             RETURN a::text || ':' || b::text;
         END;
         $$ LANGUAGE plpgsql",
    )
    .unwrap();
    assert_eq!(txt(&q(&db, "SELECT cur_probe()").unwrap()[0].values[0]), "3:2");

    // RAISE ... USING + GET STACKED DIAGNOSTICS + GET CURRENT DIAGNOSTICS
    db.execute(
        "CREATE FUNCTION diag_probe() RETURNS TEXT AS $$
         DECLARE
             v_state TEXT;
             v_msg TEXT;
             v_tbl TEXT;
             v_col TEXT;
             v_con TEXT;
             v_sch TEXT;
             v_dt TEXT;
             v_ctx TEXT;
         BEGIN
             GET CURRENT DIAGNOSTICS v_ctx = PG_CONTEXT;
             RAISE EXCEPTION USING
                 ERRCODE = '23505',
                 MESSAGE = 'dup key',
                 TABLE = 'orders',
                 COLUMN = 'code',
                 CONSTRAINT = 'uq_code',
                 SCHEMA = 'public',
                 DATATYPE = 'text';
         EXCEPTION WHEN unique_violation THEN
             GET STACKED DIAGNOSTICS
                 v_state = RETURNED_SQLSTATE,
                 v_msg = MESSAGE_TEXT,
                 v_tbl = TABLE_NAME,
                 v_col = COLUMN_NAME,
                 v_con = CONSTRAINT_NAME,
                 v_sch = SCHEMA_NAME,
                 v_dt = PG_DATATYPE_NAME;
             RETURN v_state || '|' || v_msg || '|' || v_tbl || '|' || v_col || '|' || v_con || '|' || v_sch || '|' || v_dt || '|' || v_ctx;
         END;
         $$ LANGUAGE plpgsql",
    )
    .unwrap();
    let diag = txt(&q(&db, "SELECT diag_probe()").unwrap()[0].values[0]);
    assert!(
        diag.starts_with("23505|dup key|orders|code|uq_code|public|text|"),
        "{diag}"
    );

    // Dynamic trigger TG_ARGV[i]
    db.execute("CREATE TABLE dyn_trg_src (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db.execute("CREATE TABLE dyn_trg_log (picked TEXT)").unwrap();
    db.execute(
        "CREATE FUNCTION dyn_trg_fn() RETURNS TRIGGER AS $$
         DECLARE
             i INT := 1;
         BEGIN
             INSERT INTO dyn_trg_log VALUES (TG_ARGV[i]);
             RETURN NEW;
         END;
         $$ LANGUAGE plpgsql",
    )
    .unwrap();
    db.execute(
        "CREATE TRIGGER dyn_trg AFTER INSERT ON dyn_trg_src \
         FOR EACH ROW EXECUTE FUNCTION dyn_trg_fn('zero', 'first_arg', 'two')",
    )
    .unwrap();
    db.execute("INSERT INTO dyn_trg_src VALUES (1, 100)").unwrap();
    let logged = q(&db, "SELECT picked FROM dyn_trg_log").unwrap();
    assert_eq!(txt(&logged[0].values[0]), "first_arg");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_pg18_differential_parity() {
    if std::net::TcpStream::connect_timeout(
        &std::net::SocketAddr::from(([127, 0, 0, 1], 25433)),
        Duration::from_millis(500),
    )
    .is_err()
    {
        return;
    }
    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path().to_str().unwrap()).unwrap());
    let port = serve_pg(Arc::clone(&db)).await;

    let py = "/home/admin/HDB/Nano/tests/protocol_tests/venv/bin/python";
    if !std::path::Path::new(py).exists() {
        return;
    }

    let script = r#"
import json, sys, psycopg2
pg = psycopg2.connect("host=127.0.0.1 port=25433 user=bench password=benchpass dbname=benchdb connect_timeout=5")
pg.autocommit = True
hdb = psycopg2.connect(f"host=127.0.0.1 port={sys.argv[1]} user=heliosdb dbname=postgres connect_timeout=5")
hdb.autocommit = True
def norm(v):
    if isinstance(v, (dict, list)):
        return json.dumps(v, sort_keys=True)
    if isinstance(v, str):
        s = v.strip()
        if (s.startswith("{") and s.endswith("}")) or (s.startswith("[") and s.endswith("]")):
            try:
                return json.dumps(json.loads(s), sort_keys=True)
            except Exception:
                pass
    return v
cases = [
    ("json_scalar_null", "SELECT JSON_SCALAR(NULL::text)"),
    ("json_array_absent", "SELECT JSON_ARRAY(1, NULL, 'a' ABSENT ON NULL)::text"),
    ("json_array_null", "SELECT JSON_ARRAY(1, NULL, 'a' NULL ON NULL)::text"),
    ("json_query_wrap", """SELECT JSON_QUERY('{"a":[1,2]}'::jsonb, '$.a' WITH WRAPPER)::text"""),
    ("json_value_empty", """SELECT JSON_VALUE('{}'::jsonb, '$.missing' RETURNING INT4 DEFAULT -1 ON EMPTY)"""),
    ("json_table_nested", """SELECT jt.id, jt.tag FROM JSON_TABLE('[{"id":1,"tags":["a","b"]},{"id":2}]'::jsonb, '$[*]' COLUMNS (id int PATH '$.id', NESTED PATH '$.tags[*]' COLUMNS (tag text PATH '$'))) AS jt ORDER BY jt.id, jt.tag NULLS LAST"""),
    ("array_positions_1", "SELECT array_positions(ARRAY[1,2,1,NULL,1], 1)"),
    ("array_positions_null", "SELECT array_positions(ARRAY[1,NULL,2], NULL::int)"),
    ("array_empty_meta", "SELECT array_dims(ARRAY[]::int[]), array_ndims(ARRAY[]::int[]), cardinality(ARRAY[]::int[]), trim_array(ARRAY[1,2,3], 3)"),
    ("regexp_pg18", "SELECT regexp_count('ababab', 'ab', 2), regexp_instr('ababab', 'ab', 2, 2, 1), regexp_instr('foobarbaz', 'b(a)r', 1, 1, 0, '', 1), regexp_substr('foobarbaz', 'b(a.)', 1, 1, '', 1), regexp_match('foobar', 'o(o)(b)')"),
    ("format_ident_quote", "SELECT format('%2$s %1$I %3$L', 'MyCol', 'hi', 'a''b'), quote_nullable(NULL), parse_ident('\"MySchema\".tbl')"),
    ("math_width", "SELECT width_bucket(5.35, 0.024, 10.06, 5), gcd(48, 18), lcm(4, 6), num_nonnulls(1, NULL, 'a'), num_nulls(1, NULL, NULL)"),
    ("temporal_series", "SELECT gs::date::text FROM generate_series('2025-01-01'::date, '2025-01-03'::date, '1 day'::interval) AS gs ORDER BY 1"),
]
pc, hc = pg.cursor(), hdb.cursor()
for name, sql in cases:
    pc.execute(sql)
    pr = [tuple(norm(x) for x in r) for r in pc.fetchall()]
    hc.execute(sql)
    hr = [tuple(norm(x) for x in r) for r in hc.fetchall()]
    assert pr == hr, f"{name} mismatch:\nPG={pr}\nHDB={hr}"
print(f"{len(cases)}/{len(cases)} MATCH")
"#;

    let script_owned = script.to_string();
    let out = tokio::task::spawn_blocking(move || {
        std::process::Command::new(py)
            .arg("-c")
            .arg(script_owned)
            .arg(port.to_string())
            .output()
            .expect("run python diff check")
    })
    .await
    .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "PG18 diff failed:\nstdout={stdout}\nstderr={stderr}"
    );
    assert!(stdout.contains("13/13 MATCH"), "unexpected diff output: {stdout}");
    println!("{stdout}");
}
