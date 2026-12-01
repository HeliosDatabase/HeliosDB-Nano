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

use bytes::Bytes;
use futures::{pin_mut, SinkExt};
use heliosdb_nano::protocol::postgres::result_cache::wire_result_cache_stats;
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::{Config, EmbeddedDatabase, Tuple, Value};
use tempfile::TempDir;
use tokio_postgres::error::SqlState;
use tokio_postgres::NoTls;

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

async fn connect_pg(port: u16) -> tokio_postgres::Client {
    let dsn = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres connect_timeout=5");
    let (client, connection) = tokio_postgres::connect(&dsn, NoTls).await.expect("connect nano");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

fn first_simple_col0(msgs: &[tokio_postgres::SimpleQueryMessage]) -> String {
    msgs.iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
            _ => None,
        })
        .expect("expected SimpleQueryMessage::Row")
}

fn txt(v: &Value) -> String {
    match v {
        Value::String(s) | Value::Json(s) => s.clone(),
        Value::Array(items) => {
            let inner: Vec<String> = items.iter().map(txt).collect();
            format!("{{{}}}", inner.join(","))
        }
        other => other.to_string(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn extended_copy_in_and_sum_int4_regression() {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path().to_str().unwrap()).unwrap());
    let port = serve_pg(Arc::clone(&db)).await;
    let client = connect_pg(port).await;

    client
        .batch_execute("CREATE TABLE copy_sum_t (id INT PRIMARY KEY, s SMALLINT, v INT)")
        .await
        .unwrap();

    // Extended-protocol tokio-postgres::copy_in pipelines Bind + Execute + Sync
    // and finishes with CopyDone + Sync; Wave 5A must ignore Flush/Sync inside COPY IN.
    {
        let sink = client
            .copy_in("COPY copy_sum_t FROM STDIN")
            .await
            .expect("copy_in start");
        pin_mut!(sink);
        sink.as_mut()
            .send(Bytes::from_static(b"1\t10\t100\n2\t20\t200\n"))
            .await
            .expect("send chunk 1");
        sink.as_mut()
            .send(Bytes::from_static(b"3\t30\t300\n"))
            .await
            .expect("send chunk 2");
        let rows = sink.finish().await.expect("finish extended copy_in");
        assert_eq!(rows, 3);
    }

    // Extended prepare + binary execute on SUM(INT4) / SUM(INT2) previously failed with 22P03
    // ("a INT8 value cannot be sent as INT4 (OID 23) in binary format").
    let stmt = client
        .prepare("SELECT COUNT(*), SUM(v), SUM(s), SUM(CAST(v AS BIGINT)) FROM copy_sum_t")
        .await
        .expect("prepare SUM(int4)");
    let row = client.query_one(&stmt, &[]).await.expect("execute SUM(int4)");
    let cnt: i64 = row.get(0);
    let sum_v: i64 = row.get(1);
    let sum_s: i64 = row.get(2);
    let sum_cast: i64 = row.get(3);
    assert_eq!((cnt, sum_v, sum_s, sum_cast), (3, 600, 60, 600));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn extended_tpcb_untyped_prepare_and_param_infer() {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path().to_str().unwrap()).unwrap());
    let port = serve_pg(Arc::clone(&db)).await;
    let client = connect_pg(port).await;

    client
        .batch_execute(
            "CREATE TABLE tpcb_acc (aid INT PRIMARY KEY, abalance INT);
             CREATE TABLE tpcb_his (tid INT, aid INT, delta INT);
             INSERT INTO tpcb_acc VALUES (1, 1000), (2, 2000);",
        )
        .await
        .unwrap();

    let s_upd = client
        .prepare("UPDATE tpcb_acc SET abalance = abalance + $1 WHERE aid = $2")
        .await
        .expect("untyped prepare with arithmetic $1");
    let s_sel = client
        .prepare("SELECT abalance FROM tpcb_acc WHERE aid = $1")
        .await
        .unwrap();
    let s_ins = client
        .prepare("INSERT INTO tpcb_his (tid, aid, delta) VALUES ($1, $2, $3)")
        .await
        .unwrap();

    assert_eq!(s_upd.params()[0].oid(), 23);
    assert_eq!(s_upd.params()[1].oid(), 23);

    let delta = 42i32;
    let aid = 2i32;
    let tid = 7i32;
    client.batch_execute("BEGIN").await.unwrap();
    client.execute(&s_upd, &[&delta, &aid]).await.unwrap();
    let bal: i32 = client.query_one(&s_sel, &[&aid]).await.unwrap().get(0);
    client.execute(&s_ins, &[&tid, &aid, &delta]).await.unwrap();
    client.batch_execute("COMMIT").await.unwrap();
    assert_eq!(bal, 2042);

    let h: (i32, i32, i32) = {
        let r = client
            .query_one("SELECT tid, aid, delta FROM tpcb_his", &[])
            .await
            .unwrap();
        (r.get(0), r.get(1), r.get(2))
    };
    assert_eq!(h, (7, 2, 42));
}

#[test]
fn nullable_range_topk_and_widened_filtered_agg() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path().to_str().unwrap()).unwrap();
    db.execute("CREATE TABLE m_t (aid INT PRIMARY KEY, abalance INT)")
        .unwrap();
    let mut vals = Vec::new();
    for i in 1..=200 {
        if i % 15 == 0 {
            vals.push(format!("({i}, NULL)"));
        } else {
            vals.push(format!("({i}, {})", ((i * 37) % 97) - 40));
        }
    }
    db.execute(&format!("INSERT INTO m_t VALUES {}", vals.join(",")))
        .unwrap();

    // Nullable Range-TopK DESC (PG default NULLS FIRST), DESC NULLS LAST, ASC (default NULLS LAST), ASC NULLS FIRST.
    for order in [
        "ORDER BY abalance DESC LIMIT 10",
        "ORDER BY abalance DESC NULLS LAST LIMIT 10",
        "ORDER BY abalance ASC LIMIT 10",
        "ORDER BY abalance ASC NULLS FIRST LIMIT 10",
    ] {
        let range_sql = format!("SELECT aid, abalance FROM m_t WHERE aid BETWEEN 20 AND 140 {order}");
        let got: Vec<Tuple> = db.query(&range_sql, &[]).unwrap();
        // Force generic sort path via arithmetic wrapper on predicate so we cross-check oracle.
        let oracle_sql = format!("SELECT aid, abalance FROM m_t WHERE (aid + 0) BETWEEN 20 AND 140 {order}");
        let oracle: Vec<Tuple> = db.query(&oracle_sql, &[]).unwrap();
        assert_eq!(got.len(), 10);
        // Tie-break counts/keys match sorted balance order at top-10 (verify same multiset of abalance values).
        let got_bals: Vec<_> = got.iter().map(|t| t.values[1].clone()).collect();
        let oracle_bals: Vec<_> = oracle.iter().map(|t| t.values[1].clone()).collect();
        assert_eq!(got_bals, oracle_bals, "mismatch for {order}");
    }

    // Widening-cast SUM(CAST(abalance AS BIGINT)) unfiltered + filtered (WHERE aid >= $1)
    let r_unfiltered = db
        .query(
            "SELECT COUNT(*), SUM(CAST(abalance AS BIGINT)), SUM(abalance) FROM m_t",
            &[],
        )
        .unwrap();
    assert_eq!(r_unfiltered[0].values[0], Value::Int8(200));
    assert_eq!(r_unfiltered[0].values[1], r_unfiltered[0].values[2]);

    let r_filtered = db
        .query(
            "SELECT COUNT(*), SUM(CAST(abalance AS BIGINT)) FROM m_t WHERE aid >= 25",
            &[],
        )
        .unwrap();
    let r_oracle = db
        .query(
            "SELECT COUNT(*), SUM(CAST(abalance AS BIGINT)) FROM m_t WHERE (aid + 0) >= 25",
            &[],
        )
        .unwrap();
    assert_eq!(r_filtered[0].values, r_oracle[0].values);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_wire_cache_epoch_invalidation_and_timezone() {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path().to_str().unwrap()).unwrap());
    let port = serve_pg(Arc::clone(&db)).await;
    let c1 = connect_pg(port).await;
    let c2 = connect_pg(port).await;

    c1.batch_execute("CREATE TABLE l1_t (id INT PRIMARY KEY, v INT); INSERT INTO l1_t VALUES (1, 100);")
        .await
        .unwrap();

    let stmt = c1.prepare("SELECT v FROM l1_t WHERE id = 1").await.unwrap();
    assert_eq!(c1.query_one(&stmt, &[]).await.unwrap().get::<_, i32>(0), 100);
    let hits_before = wire_result_cache_stats().hits;
    // Second read hits connection L1 cache and increments hit metric.
    assert_eq!(c1.query_one(&stmt, &[]).await.unwrap().get::<_, i32>(0), 100);
    assert!(wire_result_cache_stats().hits > hits_before);

    // Concurrent write from c2 invalidates epoch; c1 must see new value 999 immediately.
    c2.execute("UPDATE l1_t SET v = 999 WHERE id = 1", &[]).await.unwrap();
    assert_eq!(c1.query_one(&stmt, &[]).await.unwrap().get::<_, i32>(0), 999);

    // Simple query L1 cache respects TimeZone session format changes.
    let tz_stmt = "SELECT TIMESTAMPTZ '2025-06-01 12:00:00+00'";
    c1.batch_execute("SET TimeZone = 'UTC'").await.unwrap();
    let r_utc = c1.simple_query(tz_stmt).await.unwrap();
    c1.batch_execute("SET TimeZone = 'America/New_York'").await.unwrap();
    let r_ny = c1.simple_query(tz_stmt).await.unwrap();
    let s_utc = first_simple_col0(&r_utc);
    let s_ny = first_simple_col0(&r_ny);
    assert_ne!(s_utc, s_ny, "L1 cache must isolate TimeZone switches");
}

#[test]
fn plpgsql_pure_compute_and_alias_record_safety() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.durable_commit = true;
    let db = EmbeddedDatabase::with_config(cfg).unwrap();

    db.execute("CREATE TABLE pl_t (id INT PRIMARY KEY, v INT)").unwrap();

    // Pure compute 10k-iteration DO block (exercises pure_compute bypass + tight-loop fast path).
    db.execute(
        "DO $$ DECLARE i INT := 0; s BIGINT := 0; BEGIN WHILE i < 10000 LOOP i := i + 1; s := s + i; END LOOP; END $$",
    )
    .unwrap();

    // Non-pure DO block (touches table + ALIAS + RECORD) must still run full transactional semantics.
    db.execute(
        "CREATE FUNCTION pl_alias_sum(a INT, b INT) RETURNS INT AS $$
         DECLARE
             x ALIAS FOR $1;
             y ALIAS FOR b;
         BEGIN
             RETURN x + y;
         END;
         $$ LANGUAGE plpgsql",
    )
    .unwrap();
    assert_eq!(
        db.query("SELECT pl_alias_sum(17, 25)", &[]).unwrap()[0].values[0],
        Value::Int4(42)
    );

    db.execute(
        "DO $$
         DECLARE
             r RECORD;
         BEGIN
             INSERT INTO pl_t VALUES (1, 50);
             SELECT id, v INTO r FROM pl_t WHERE id = 1;
             UPDATE pl_t SET v = r.v + 5 WHERE id = r.id;
         END $$",
    )
    .unwrap();
    assert_eq!(
        db.query("SELECT v FROM pl_t WHERE id = 1", &[]).unwrap()[0].values[0],
        Value::Int4(55)
    );
}

#[test]
fn pg18_compat_functions_unit_and_errors() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path().to_str().unwrap()).unwrap();

    // uuidv7, uuidv4, extractors
    let rows = db
        .query(
            "SELECT uuid_extract_version(uuidv7()),
                    uuid_extract_timestamp(uuidv7()) IS NOT NULL,
                    uuid_extract_version(uuidv4()),
                    uuid_extract_timestamp(uuidv4()) IS NULL,
                    uuid_extract_timestamp(uuidv7('10 seconds'::interval)) > uuid_extract_timestamp(uuidv7())",
            &[],
        )
        .unwrap();
    assert_eq!(rows[0].values[0], Value::Int2(7));
    assert_eq!(rows[0].values[1], Value::Boolean(true));
    assert_eq!(rows[0].values[2], Value::Int2(4));
    assert_eq!(rows[0].values[3], Value::Boolean(true));
    assert_eq!(rows[0].values[4], Value::Boolean(true));

    // date_bin + error cases
    let rows = db
        .query(
            "SELECT date_bin('15 minutes'::interval, TIMESTAMP '2025-02-16 20:38:40', TIMESTAMP '2025-02-16 20:05:00')::text",
            &[],
        )
        .unwrap();
    assert!(txt(&rows[0].values[0]).starts_with("2025-02-16 20:35:00"));
    assert!(db
        .query(
            "SELECT date_bin('0 seconds'::interval, TIMESTAMP '2025-02-16 20:38:40', TIMESTAMP '2025-02-16 20:05:00')",
            &[],
        )
        .is_err());

    // array_sort / reverse / shuffle / sample
    let rows = db
        .query(
            "SELECT array_sort(ARRAY[3,1,2,NULL]),
                    array_sort(ARRAY[3,1,2,NULL], true),
                    array_sort(ARRAY[3,1,2,NULL], true, false),
                    array_reverse(ARRAY[10,NULL,30]),
                    cardinality(array_shuffle(ARRAY[1,2,3,4])),
                    cardinality(array_sample(ARRAY[1,2,3,4], 2))",
            &[],
        )
        .unwrap();
    assert_eq!(txt(&rows[0].values[0]), "{1,2,3,NULL}");
    assert_eq!(txt(&rows[0].values[1]), "{NULL,3,2,1}");
    assert_eq!(txt(&rows[0].values[2]), "{3,2,1,NULL}");
    assert_eq!(txt(&rows[0].values[3]), "{30,NULL,10}");
    assert_eq!(rows[0].values[4], Value::Int8(4));
    assert_eq!(rows[0].values[5], Value::Int8(2));
    assert!(db.query("SELECT array_sample(ARRAY[1,2], 3)", &[]).is_err());

    // any_value + FILTER
    db.execute("CREATE TABLE av_t (grp TEXT, v INT)").unwrap();
    db.execute("INSERT INTO av_t VALUES ('a', NULL), ('a', 7), ('a', 9), ('b', NULL)")
        .unwrap();
    let rows = db
        .query(
            "SELECT grp, any_value(v), any_value(v) FILTER (WHERE v > 7) FROM av_t GROUP BY grp ORDER BY grp",
            &[],
        )
        .unwrap();
    assert_eq!(txt(&rows[0].values[0]), "a");
    assert_eq!(rows[0].values[1], Value::Int4(7));
    assert_eq!(rows[0].values[2], Value::Int4(9));
    assert_eq!(txt(&rows[1].values[0]), "b");
    assert_eq!(rows[1].values[1], Value::Null);
    assert_eq!(rows[1].values[2], Value::Null);

    // jsonb subscripting vs json rejection
    let rows = db
        .query(
            "SELECT ('{\"a\":[10,20],\"k\":null}'::jsonb)['a'][-1]::text,
                    (('{\"k\":null}'::jsonb)['k'] IS NULL)::text,
                    (('{\"k\":null}'::jsonb)['k'])::text,
                    (('{\"k\":null}'::jsonb)['missing'] IS NULL)::text",
            &[],
        )
        .unwrap();
    assert_eq!(txt(&rows[0].values[0]), "20");
    assert_eq!(txt(&rows[0].values[1]), "false");
    assert_eq!(txt(&rows[0].values[2]), "null");
    assert_eq!(txt(&rows[0].values[3]), "true");

    assert!(
        db.query("SELECT ('{\"a\":1}'::json)['a']", &[]).is_err(),
        "plain json (non-jsonb) must reject subscripting"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_pg18_differential_parity_wave5() {
    let pg_dsn = "host=127.0.0.1 port=25433 user=bench password=benchpass dbname=benchdb connect_timeout=2";
    let Ok((pg, pg_conn)) = tokio_postgres::connect(pg_dsn, NoTls).await else {
        return;
    };
    tokio::spawn(async move {
        let _ = pg_conn.await;
    });

    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path().to_str().unwrap()).unwrap());
    let port = serve_pg(Arc::clone(&db)).await;
    let nano = connect_pg(port).await;

    let sqls = [
        ("uuid_v7_ver", "SELECT uuid_extract_version(uuidv7())::int"),
        (
            "uuid_v4_ts_null",
            "SELECT (uuid_extract_timestamp(uuidv4()) IS NULL)::text",
        ),
        (
            "date_bin_15m",
            "SELECT date_bin('15 minutes'::interval, TIMESTAMP '2025-02-16 20:38:40', TIMESTAMP '2025-02-16 20:05:00')",
        ),
        ("array_sort_default", "SELECT array_sort(ARRAY[3,1,2,NULL])"),
        ("array_sort_desc", "SELECT array_sort(ARRAY[3,1,2,NULL], true)"),
        (
            "array_sort_desc_nulls_last",
            "SELECT array_sort(ARRAY[3,1,2,NULL], true, false)",
        ),
        ("array_reverse", "SELECT array_reverse(ARRAY[10,NULL,30])"),
        (
            "any_value_basic",
            "SELECT any_value(x)::text FROM (VALUES (NULL::int), (42)) AS t(x)",
        ),
        ("jsonb_sub_neg", "SELECT ('{\"a\":[10,20]}'::jsonb)['a'][-1]::text"),
        (
            "jsonb_sub_json_null",
            "SELECT (('{\"k\":null}'::jsonb)['k'] IS NULL)::text",
        ),
        (
            "jsonb_sub_missing_null",
            "SELECT (('{\"k\":null}'::jsonb)['missing'] IS NULL)::text",
        ),
    ];

    for (name, sql) in sqls {
        let pg_rows = pg.simple_query(sql).await.expect(name);
        let pg_val = first_simple_col0(&pg_rows);
        let nano_rows = nano.simple_query(sql).await.expect(name);
        let nano_val = first_simple_col0(&nano_rows);
        let nano_norm = if name == "date_bin_15m" {
            nano_val.trim_end_matches(".000000").to_string()
        } else {
            nano_val
        };
        assert_eq!(pg_val, nano_norm, "PG18 vs Nano parity mismatch on {name}");
    }

    // Verify invalid sample error code matches 22023 on both engines
    let pg_err = pg.simple_query("SELECT array_sample(ARRAY[1,2], 5)").await.unwrap_err();
    let nano_err = nano
        .simple_query("SELECT array_sample(ARRAY[1,2], 5)")
        .await
        .unwrap_err();
    assert_eq!(pg_err.code(), Some(&SqlState::INVALID_PARAMETER_VALUE));
    assert_eq!(nano_err.code(), Some(&SqlState::INVALID_PARAMETER_VALUE));
}
