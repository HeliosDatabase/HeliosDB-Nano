#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic)]

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use heliosdb_nano::config::Config;
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::{EmbeddedDatabase, Value};

struct TempTestDir(PathBuf);

impl TempTestDir {
    fn new(tag: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target").join(format!(
            "tmp_nl13_15_{tag}_{}_{}",
            std::process::id(),
            nanos
        ));
        std::fs::create_dir_all(&dir).expect("create temp test dir");
        Self(dir)
    }
}

impl Drop for TempTestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn to_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Null => None,
        Value::Int2(n) => Some(i64::from(*n)),
        Value::Int4(n) => Some(i64::from(*n)),
        Value::Int8(n) => Some(*n),
        other => panic!("expected integer or NULL, got {other:?}"),
    }
}

fn spawn_pg_wire(db: Arc<EmbeddedDatabase>) -> (tokio::runtime::Runtime, u16, tokio::task::JoinHandle<()>) {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let (port, handle) = rt.block_on(async {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let addr = probe.local_addr().unwrap();
        let port = addr.port();
        drop(probe);
        let srv = PgServer::new(PgServerConfig::with_address(addr).with_max_connections(32), db).expect("PgServer");
        let handle = tokio::spawn(async move {
            let _ = srv.serve().await;
        });
        for _ in 0..50 {
            if tokio::net::TcpStream::connect(addr).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        (port, handle)
    });
    (rt, port, handle)
}

#[test]
fn nl13_nextval_fast_txn_insert_wire_and_concurrent() {
    let dir = TempTestDir::new("nl13");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.0.clone());
    cfg.storage.memory_only = false;
    cfg.storage.durable_commit = true;
    cfg.performance.result_cache_max_bytes = 0;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).expect("open db"));

    db.execute("CREATE SEQUENCE nl13_seq START WITH 100 INCREMENT BY 1;")
        .expect("create sequence");
    db.execute("CREATE TABLE nl13_log (id BIGINT PRIMARY KEY, worker INT NOT NULL, note TEXT NOT NULL);")
        .expect("create nl13_log");

    // Embedded transactional + autocommit parameterized nextval + rollback safety
    db.execute("BEGIN").unwrap();
    db.execute_params(
        "INSERT INTO nl13_log VALUES (nextval('nl13_seq'), $1, 'txn1')",
        &[Value::Int4(1)],
    )
    .unwrap();
    let cur = to_i64(&db.query("SELECT currval('nl13_seq')", &[]).unwrap()[0].values[0]).unwrap();
    let last = to_i64(&db.query("SELECT lastval()", &[]).unwrap()[0].values[0]).unwrap();
    assert_eq!(cur, 100);
    assert_eq!(last, 100);
    db.execute("COMMIT").unwrap();

    db.execute("BEGIN").unwrap();
    db.execute_params(
        "INSERT INTO nl13_log VALUES (pg_catalog.nextval('nl13_seq'::text), $1, 'rolled')",
        &[Value::Int4(2)],
    )
    .unwrap();
    let rolled_id = to_i64(&db.query("SELECT currval('nl13_seq')", &[]).unwrap()[0].values[0]).unwrap();
    assert_eq!(rolled_id, 101);
    db.execute("ROLLBACK").unwrap();

    // Autocommit parameterized fast insert
    db.execute_params(
        "INSERT INTO nl13_log VALUES (nextval('nl13_seq'), $1, 'auto')",
        &[Value::Int4(3)],
    )
    .unwrap();

    // PG-wire extended protocol BEGIN ... INSERT(nextval, $1) ... currval ... COMMIT across concurrent tasks
    let (rt, port, srv_handle) = spawn_pg_wire(Arc::clone(&db));
    rt.block_on(async {
        let mut join_set = tokio::task::JoinSet::new();
        for w in 0..8_i32 {
            join_set.spawn(async move {
                let dsn = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres");
                let (mut client, conn) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
                    .await
                    .expect("connect wire");
                let conn_h = tokio::spawn(async move {
                    let _ = conn.await;
                });
                let ins = client
                    .prepare("INSERT INTO nl13_log VALUES (nextval('nl13_seq'), $1, 'wire')")
                    .await
                    .expect("prepare insert");
                let cur_stmt = client
                    .prepare("SELECT currval('nl13_seq'), lastval()")
                    .await
                    .expect("prepare currval");
                let mut seen = Vec::new();
                for _ in 0..10 {
                    let txn = client.transaction().await.expect("begin txn");
                    txn.execute(&ins, &[&w]).await.expect("exec nextval insert");
                    let row = txn.query_one(&cur_stmt, &[]).await.expect("query currval/lastval");
                    let c: i64 = row.get(0);
                    let l: i64 = row.get(1);
                    assert_eq!(c, l, "currval and lastval must agree in session");
                    seen.push(c);
                    txn.commit().await.expect("commit");
                }
                drop(cur_stmt);
                drop(ins);
                drop(client);
                let _ = conn_h.await;
                seen
            });
        }
        let mut wire_ids = Vec::new();
        while let Some(res) = join_set.join_next().await {
            wire_ids.extend(res.expect("worker panicked"));
        }
        assert_eq!(wire_ids.len(), 80);
        let uniq: HashSet<i64> = wire_ids.iter().copied().collect();
        assert_eq!(uniq.len(), 80, "all concurrent wire nextvals must be distinct");
        srv_handle.abort();
        tokio::time::sleep(Duration::from_millis(25)).await;
    });
    drop(rt);

    let rows = db
        .query("SELECT id FROM nl13_log ORDER BY id", &[])
        .expect("select all nl13_log");
    // 100 (txn1), 102 (auto), plus 80 wire inserts (103..=182); rolled_id=101 absent
    assert_eq!(rows.len(), 82);
    let ids: Vec<i64> = rows.iter().map(|r| to_i64(&r.values[0]).unwrap()).collect();
    assert!(!ids.contains(&101), "rolled back row 101 must not exist");
    let uniq: HashSet<i64> = ids.iter().copied().collect();
    assert_eq!(uniq.len(), 82);
}

#[test]
fn nl14_indexed_topk_full_width_row_cache_and_null_guard() {
    let dir = TempTestDir::new("nl14");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.0.clone());
    cfg.storage.memory_only = false;
    cfg.performance.result_cache_max_bytes = 0;
    let db = EmbeddedDatabase::with_config(cfg).expect("open db");

    db.execute("CREATE TABLE nl14_t (aid INT PRIMARY KEY, bid INT NOT NULL, abalance INT, filler TEXT NOT NULL);")
        .expect("create nl14_t");
    for i in 1..=200_i32 {
        db.execute(&format!(
            "INSERT INTO nl14_t VALUES ({i}, {}, {}, 'row-{i}');",
            (i % 5) + 1,
            (i * 17) % 1000 - 250
        ))
        .unwrap();
    }
    db.execute("CREATE INDEX idx_nl14_bal ON nl14_t(abalance);").unwrap();

    let desc_sql = "SELECT * FROM nl14_t ORDER BY abalance DESC LIMIT 20";
    let expected_desc = |nulls_first: bool, limit: usize| -> Vec<(i32, Option<i32>)> {
        let mut all: Vec<(i32, Option<i32>)> = db
            .query("SELECT aid, abalance FROM nl14_t", &[])
            .unwrap()
            .into_iter()
            .map(|r| {
                (
                    to_i64(&r.values[0]).unwrap() as i32,
                    to_i64(&r.values[1]).map(|x| x as i32),
                )
            })
            .collect();
        all.sort_by(|(a_id, a_b), (b_id, b_b)| match (a_b, b_b) {
            (None, None) => a_id.cmp(b_id),
            (None, Some(_)) => {
                if nulls_first {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Greater
                }
            }
            (Some(_), None) => {
                if nulls_first {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            }
            (Some(av), Some(bv)) => bv.cmp(av),
        });
        all.truncate(limit);
        all
    };

    // 1. Nullable column with 0 actual NULLs: two consecutive full-width scans (miss -> fill -> RowCache hit)
    for pass in 0..2 {
        let got: Vec<i32> = db
            .query(desc_sql, &[])
            .unwrap()
            .into_iter()
            .map(|r| to_i64(&r.values[2]).unwrap() as i32)
            .collect();
        let exp: Vec<i32> = expected_desc(true, 20).into_iter().map(|(_, b)| b.unwrap()).collect();
        assert_eq!(got, exp, "pass {pass} DESC LIMIT 20 mismatch");
    }

    // 2. Mutate top-20 via UPDATE, DELETE, INSERT -> RowCache must reflect immediately
    db.execute("UPDATE nl14_t SET abalance = 99999 WHERE aid = 1;").unwrap();
    db.execute("DELETE FROM nl14_t WHERE aid = 58;").unwrap();
    db.execute("INSERT INTO nl14_t VALUES (201, 1, 88888, 'row-201');")
        .unwrap();
    let got_after_mut: Vec<(i32, Option<i32>)> = db
        .query(desc_sql, &[])
        .unwrap()
        .into_iter()
        .map(|r| {
            (
                to_i64(&r.values[0]).unwrap() as i32,
                to_i64(&r.values[2]).map(|x| x as i32),
            )
        })
        .collect();
    assert_eq!(got_after_mut[0], (1, Some(99999)));
    assert_eq!(got_after_mut[1], (201, Some(88888)));
    assert_eq!(
        got_after_mut.iter().map(|(_, b)| *b).collect::<Vec<_>>(),
        expected_desc(true, 20).into_iter().map(|(_, b)| b).collect::<Vec<_>>()
    );

    // 3. Uncommitted write in transaction must be visible in-txn without polluting main
    db.execute("BEGIN").unwrap();
    db.execute("UPDATE nl14_t SET abalance = 100001 WHERE aid = 2;")
        .unwrap();
    let in_txn = db.query(desc_sql, &[]).unwrap();
    assert_eq!(to_i64(&in_txn[0].values[0]), Some(2));
    assert_eq!(to_i64(&in_txn[0].values[2]), Some(100001));
    db.execute("ROLLBACK").unwrap();
    let after_rb = db.query(desc_sql, &[]).unwrap();
    assert_eq!(to_i64(&after_rb[0].values[0]), Some(1));

    // 4. Now insert actual NULL keys ([0x00] enters ART): null_key_absent flips false
    db.execute("INSERT INTO nl14_t VALUES (202, 2, NULL, 'null-a'), (203, 3, NULL, 'null-b');")
        .unwrap();
    let pg_default_desc = db.query(desc_sql, &[]).unwrap();
    assert!(
        matches!(pg_default_desc[0].values[2], Value::Null) && matches!(pg_default_desc[1].values[2], Value::Null),
        "DESC default (NULLS FIRST) must put both NULL rows first when NULLs exist"
    );
    assert_eq!(to_i64(&pg_default_desc[2].values[2]), Some(99999));

    let desc_nulls_last = db
        .query(
            "SELECT aid, abalance FROM nl14_t ORDER BY abalance DESC NULLS LAST LIMIT 20",
            &[],
        )
        .unwrap();
    assert_eq!(to_i64(&desc_nulls_last[0].values[1]), Some(99999));
    assert_eq!(
        desc_nulls_last
            .iter()
            .filter(|r| matches!(r.values[1], Value::Null))
            .count(),
        0,
        "top 20 DESC NULLS LAST must exclude the 2 NULL rows when >20 non-NULL rows exist"
    );
}

#[test]
fn nl15_art_covering_and_smfi_dense_scalar_aggregates() {
    let dir = TempTestDir::new("nl15");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.0.clone());
    cfg.storage.memory_only = false;
    cfg.performance.result_cache_max_bytes = 0;
    let db = EmbeddedDatabase::with_config(cfg).expect("open db");

    // Part A: Covering ART index aggregates across Int2 (with i16::MIN & NULL), Int4 (with duplicates & negatives & NULL)
    db.execute("CREATE TABLE nl15_art (id INT PRIMARY KEY, s2 SMALLINT, b4 INT, b8 BIGINT);")
        .expect("create nl15_art");
    db.execute(&format!(
        "INSERT INTO nl15_art VALUES \
         (1, {}, -100, 1000000000000), \
         (2, 5, -100, 2000000000000), \
         (3, NULL, NULL, NULL), \
         (4, -3, 250, -500000000000), \
         (5, 5, 0, 500000000000);",
        i16::MIN
    ))
    .unwrap();
    db.execute("CREATE INDEX idx_nl15_s2 ON nl15_art(s2);").unwrap();
    db.execute("CREATE INDEX idx_nl15_b4 ON nl15_art(b4);").unwrap();
    db.execute("CREATE INDEX idx_nl15_b8 ON nl15_art(b8);").unwrap();

    let agg_s2 = db
        .query(
            "SELECT COUNT(*), COUNT(s2), SUM(s2), MIN(s2), MAX(s2) FROM nl15_art",
            &[],
        )
        .unwrap();
    assert_eq!(to_i64(&agg_s2[0].values[0]), Some(5));
    assert_eq!(to_i64(&agg_s2[0].values[1]), Some(4));
    assert_eq!(to_i64(&agg_s2[0].values[2]), Some(i64::from(i16::MIN) + 5 - 3 + 5));
    assert_eq!(to_i64(&agg_s2[0].values[3]), Some(i64::from(i16::MIN)));
    assert_eq!(to_i64(&agg_s2[0].values[4]), Some(5));

    let agg_b4 = db
        .query(
            "SELECT COUNT(*), COUNT(b4), SUM(b4), MIN(b4), MAX(b4) FROM nl15_art",
            &[],
        )
        .unwrap();
    assert_eq!(to_i64(&agg_b4[0].values[0]), Some(5));
    assert_eq!(to_i64(&agg_b4[0].values[1]), Some(4));
    assert_eq!(to_i64(&agg_b4[0].values[2]), Some(50));
    assert_eq!(to_i64(&agg_b4[0].values[3]), Some(-100));
    assert_eq!(to_i64(&agg_b4[0].values[4]), Some(250));

    let agg_b8 = db
        .query(
            "SELECT COUNT(*), COUNT(b8), SUM(b8), MIN(b8), MAX(b8) FROM nl15_art",
            &[],
        )
        .unwrap();
    assert_eq!(to_i64(&agg_b8[0].values[0]), Some(5));
    assert_eq!(to_i64(&agg_b8[0].values[1]), Some(4));
    assert_eq!(to_i64(&agg_b8[0].values[2]), Some(3_000_000_000_000));
    assert_eq!(to_i64(&agg_b8[0].values[3]), Some(-500_000_000_000));
    assert_eq!(to_i64(&agg_b8[0].values[4]), Some(2_000_000_000_000));

    // DML updates + deleted NULL row + branch isolation
    db.execute("DELETE FROM nl15_art WHERE id = 3;").unwrap();
    db.execute("UPDATE nl15_art SET b4 = 400 WHERE id = 5;").unwrap();
    let agg_b4_post = db
        .query("SELECT COUNT(*), COUNT(b4), SUM(b4) FROM nl15_art", &[])
        .unwrap();
    assert_eq!(to_i64(&agg_b4_post[0].values[0]), Some(4));
    assert_eq!(to_i64(&agg_b4_post[0].values[1]), Some(4));
    assert_eq!(to_i64(&agg_b4_post[0].values[2]), Some(450));

    // Active branch sees branch-only mutations, never main's ART shortcut
    db.execute("CREATE SOFT BRANCH b_nl15;").unwrap();
    db.execute("USE BRANCH b_nl15;").unwrap();
    db.execute("INSERT INTO nl15_art VALUES (6, 1, 1000, 0);").unwrap();
    let branch_agg = db.query("SELECT COUNT(*), SUM(b4) FROM nl15_art", &[]).unwrap();
    assert_eq!(to_i64(&branch_agg[0].values[0]), Some(5));
    assert_eq!(to_i64(&branch_agg[0].values[1]), Some(1450));
    db.execute("USE BRANCH main;").unwrap();
    let main_agg = db.query("SELECT COUNT(*), SUM(b4) FROM nl15_art", &[]).unwrap();
    assert_eq!(to_i64(&main_agg[0].values[0]), Some(4));
    assert_eq!(to_i64(&main_agg[0].values[1]), Some(450));

    // Part B: Unindexed integer table > 20,000 rows warmed by ANALYZE, staying exact across DML + TRUNCATE
    db.execute("CREATE TABLE nl15_unidx (id INT PRIMARY KEY, abalance INT);")
        .unwrap();
    let mut expected_sum = 0i64;
    let total_rows = 20_100i64;
    let mut id = 1i64;
    while id <= total_rows {
        let end = (id + 999).min(total_rows);
        let mut sql = String::from("INSERT INTO nl15_unidx VALUES ");
        for r in id..=end {
            if r > id {
                sql.push(',');
            }
            if r % 100 == 0 {
                sql.push_str(&format!("({r}, NULL)"));
            } else {
                let val = (r % 50) - 20;
                expected_sum += val;
                sql.push_str(&format!("({r}, {val})"));
            }
        }
        sql.push(';');
        db.execute(&sql).unwrap();
        id = end + 1;
    }

    // ANALYZE warms PagedScalarColumn dense_scalar for non-PK integer column `abalance`
    db.execute("ANALYZE nl15_unidx;").unwrap();

    let first = db
        .query("SELECT COUNT(*), COUNT(abalance), SUM(abalance) FROM nl15_unidx", &[])
        .unwrap();
    let non_null = total_rows - (total_rows / 100);
    assert_eq!(to_i64(&first[0].values[0]), Some(total_rows));
    assert_eq!(to_i64(&first[0].values[1]), Some(non_null));
    assert_eq!(to_i64(&first[0].values[2]), Some(expected_sum));

    // PK-range aggregate crossing 4096-row ScalarPage & 64-slot word boundaries right after unfiltered agg
    let mut range_cnt = 0_i64;
    let mut range_nn = 0_i64;
    let mut range_sum = 0_i64;
    for r in 3000_i64..=12000_i64 {
        range_cnt += 1;
        if r % 100 != 0 {
            range_nn += 1;
            range_sum += (r % 50) - 20;
        }
    }
    let pk_range = db
        .query(
            "SELECT COUNT(*), COUNT(abalance), SUM(abalance), MIN(abalance), MAX(abalance) FROM nl15_unidx WHERE id BETWEEN 3000 AND 12000",
            &[],
        )
        .unwrap();
    assert_eq!(to_i64(&pk_range[0].values[0]), Some(range_cnt));
    assert_eq!(to_i64(&pk_range[0].values[1]), Some(range_nn));
    assert_eq!(to_i64(&pk_range[0].values[2]), Some(range_sum));
    assert_eq!(to_i64(&pk_range[0].values[3]), Some(-20));
    assert_eq!(to_i64(&pk_range[0].values[4]), Some(29));

    let pk_count_only = db
        .query("SELECT COUNT(*) FROM nl15_unidx WHERE id BETWEEN 4097 AND 8192", &[])
        .unwrap();
    assert_eq!(to_i64(&pk_count_only[0].values[0]), Some(4096));

    // Mutate inside transactions (bypassing TableNumericAggCache stamp, hitting maintained dense_scalar!)
    db.execute("BEGIN").unwrap();
    db.execute("UPDATE nl15_unidx SET abalance = 500 WHERE id = 1;")
        .unwrap(); // old was (1%50)-20 = -19 -> delta +519
    db.execute("DELETE FROM nl15_unidx WHERE id = 2;").unwrap(); // old was (2%50)-20 = -18
    db.execute("INSERT INTO nl15_unidx VALUES (20101, 1000);").unwrap();
    db.execute("COMMIT").unwrap();

    expected_sum = expected_sum - (-19) + 500 - (-18) + 1000;
    let post_dml = db
        .query(
            "SELECT COUNT(*), COUNT(abalance), SUM(abalance), MAX(abalance) FROM nl15_unidx",
            &[],
        )
        .unwrap();
    assert_eq!(to_i64(&post_dml[0].values[0]), Some(total_rows)); // -1 + 1
    assert_eq!(to_i64(&post_dml[0].values[1]), Some(non_null));
    assert_eq!(to_i64(&post_dml[0].values[2]), Some(expected_sum));
    assert_eq!(to_i64(&post_dml[0].values[3]), Some(1000));

    // TRUNCATE invalidates cleanly
    db.execute("TRUNCATE TABLE nl15_unidx;").unwrap();
    let post_trunc = db
        .query("SELECT COUNT(*), COUNT(abalance), SUM(abalance) FROM nl15_unidx", &[])
        .unwrap();
    assert_eq!(to_i64(&post_trunc[0].values[0]), Some(0));
    assert_eq!(to_i64(&post_trunc[0].values[1]), Some(0));
    assert!(matches!(post_trunc[0].values[2], Value::Null));
}

#[test]
fn nl14_pgwire_simple_and_prepared_topk_fast_path() {
    let dir = TempTestDir::new("nl14_wire");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.0.clone());
    cfg.storage.memory_only = false;
    cfg.performance.result_cache_max_bytes = 0;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).expect("open db"));

    db.execute("CREATE TABLE nl14_wire (aid INT PRIMARY KEY, bid INT NOT NULL, abalance INT, filler TEXT NOT NULL);")
        .unwrap();
    for i in 1..=200_i32 {
        db.execute(&format!(
            "INSERT INTO nl14_wire VALUES ({i}, {}, {}, 'wire-{i}');",
            (i % 7) + 1,
            (i * 31) % 2000 - 500
        ))
        .unwrap();
    }
    db.execute("CREATE INDEX idx_nl14_wire_bal ON nl14_wire(abalance);")
        .unwrap();

    let (rt, port, srv_handle) = spawn_pg_wire(Arc::clone(&db));
    rt.block_on(async {
        let dsn = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres");
        let (client, conn) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect wire");
        let conn_h = tokio::spawn(async move {
            let _ = conn.await;
        });

        let proj_sql = "SELECT aid, bid, abalance FROM nl14_wire ORDER BY abalance DESC LIMIT 20";
        let full_asc_sql = "SELECT * FROM nl14_wire ORDER BY abalance ASC LIMIT 5";
        let param_limit_sql = "SELECT aid, abalance FROM nl14_wire ORDER BY abalance DESC LIMIT $1";

        // Simple query path (4 iterations so normalized plan cache admits + hits try_bounded_point_read_with_schema)
        let mut simple_desc = Vec::new();
        for pass in 0..4 {
            let msgs = client.simple_query(proj_sql).await.expect("simple query proj");
            let rows: Vec<(i32, i32, i32)> = msgs
                .into_iter()
                .filter_map(|m| match m {
                    tokio_postgres::SimpleQueryMessage::Row(r) => Some((
                        r.get(0).unwrap().parse().unwrap(),
                        r.get(1).unwrap().parse().unwrap(),
                        r.get(2).unwrap().parse().unwrap(),
                    )),
                    _ => None,
                })
                .collect();
            assert_eq!(rows.len(), 20, "simple pass {pass} row count");
            assert!(rows.windows(2).all(|w| w[0].2 >= w[1].2), "descending order");
            if pass == 0 {
                simple_desc = rows;
            } else {
                assert_eq!(rows, simple_desc, "simple pass {pass} consistency");
            }
        }

        // Extended prepared path (pinned plan + try_pgwire_autocommit_fast_select_prechecked_with_plan)
        let proj_stmt = client.prepare(proj_sql).await.expect("prepare proj");
        assert_eq!(proj_stmt.columns().len(), 3);
        assert_eq!(proj_stmt.columns()[0].name(), "aid");
        assert_eq!(proj_stmt.columns()[1].name(), "bid");
        assert_eq!(proj_stmt.columns()[2].name(), "abalance");
        for pass in 0..3 {
            let rows: Vec<(i32, i32, i32)> = client
                .query(&proj_stmt, &[])
                .await
                .expect("exec prepared proj")
                .into_iter()
                .map(|r| (r.get(0), r.get(1), r.get(2)))
                .collect();
            assert_eq!(rows, simple_desc, "prepared pass {pass} matches simple");
        }

        let asc_stmt = client.prepare(full_asc_sql).await.expect("prepare full asc");
        assert_eq!(asc_stmt.columns().len(), 4);
        let asc_rows = client.query(&asc_stmt, &[]).await.expect("exec asc");
        assert_eq!(asc_rows.len(), 5);
        assert!(asc_rows
            .windows(2)
            .all(|w| w[0].get::<_, i32>(2) <= w[1].get::<_, i32>(2)));

        let param_stmt = client
            .prepare_typed(param_limit_sql, &[tokio_postgres::types::Type::INT4])
            .await
            .expect("prepare param limit");
        let p_rows = client.query(&param_stmt, &[&12_i32]).await.expect("exec param limit");
        assert_eq!(p_rows.len(), 12);
        assert_eq!(p_rows[0].get::<_, i32>(0), simple_desc[0].0);

        // Live DML visibility across direct Top-K fast paths
        client
            .batch_execute("UPDATE nl14_wire SET abalance = 55555 WHERE aid = 1;")
            .await
            .expect("update aid=1");
        let after_upd_prep = client.query(&proj_stmt, &[]).await.expect("post-upd prepared");
        assert_eq!(after_upd_prep[0].get::<_, i32>(0), 1);
        assert_eq!(after_upd_prep[0].get::<_, i32>(2), 55555);
        let after_upd_simple: Vec<i32> = client
            .simple_query(proj_sql)
            .await
            .expect("post-upd simple")
            .into_iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(r) => Some(r.get(2).unwrap().parse().unwrap()),
                _ => None,
            })
            .collect();
        assert_eq!(after_upd_simple[0], 55555);

        drop(param_stmt);
        drop(asc_stmt);
        drop(proj_stmt);
        drop(client);
        let _ = conn_h.await;
        srv_handle.abort();
        tokio::time::sleep(Duration::from_millis(25)).await;
    });
}

#[test]
fn nl15_pgbench_lifecycle_post_pk_analyze_and_tls_resilience() {
    let dir = TempTestDir::new("nl15_pgbench");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.0.clone());
    cfg.storage.memory_only = false;
    cfg.storage.durable_commit = true;
    cfg.performance.result_cache_max_bytes = 0;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).expect("open db"));

    // Mirror `pgbench -i`: table created without PK, bulk-loaded, pre-PK VACUUM ANALYZE, then ADD PRIMARY KEY + ANALYZE
    db.execute("CREATE TABLE nl15_pgbench_like (aid INT NOT NULL, bid INT, abalance INT, filler CHAR(84));")
        .unwrap();
    let total_rows = 20_500_i64;
    let mut expected_sum = 0_i64;
    let mut aid = 1_i64;
    while aid <= total_rows {
        let end = (aid + 999).min(total_rows);
        let mut sql = String::from("INSERT INTO nl15_pgbench_like VALUES ");
        for r in aid..=end {
            if r > aid {
                sql.push(',');
            }
            let bal = (r % 37) - 10;
            expected_sum += bal;
            sql.push_str(&format!("({r}, {}, {bal}, 'pad-{r}')", (r % 10) + 1));
        }
        sql.push(';');
        db.execute(&sql).unwrap();
        aid = end + 1;
    }

    // Pre-PK VACUUM ANALYZE must skip building pre-PK dense_scalar before ADD PRIMARY KEY
    db.execute("VACUUM ANALYZE nl15_pgbench_like;").unwrap();
    let pre_pk_smfi = db
        .query(
            "SELECT column_name FROM pg_stat_smfi WHERE table_name = 'nl15_pgbench_like' AND has_dense_int = true",
            &[],
        )
        .unwrap();
    assert!(
        pre_pk_smfi.is_empty(),
        "pre-PK VACUUM ANALYZE must not warm dense_scalar"
    );

    db.execute("ALTER TABLE nl15_pgbench_like ADD PRIMARY KEY (aid);")
        .unwrap();
    // Seed an initial UPDATE before post-PK ANALYZE so worker TLS sees table epoch changes
    db.execute_params(
        "UPDATE nl15_pgbench_like SET abalance = abalance + $1 WHERE aid = $2",
        &[Value::Int4(5), Value::Int4(1)],
    )
    .unwrap();
    expected_sum += 5;

    db.execute("ANALYZE nl15_pgbench_like;").unwrap();
    let warmed_cols: HashSet<String> = db
        .query(
            "SELECT column_name FROM pg_stat_smfi WHERE table_name = 'nl15_pgbench_like' AND has_dense_int = true",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|r| match &r.values[0] {
            Value::String(s) => s.clone(),
            other => panic!("unexpected col: {other:?}"),
        })
        .collect();
    assert!(warmed_cols.contains("abalance"), "ANALYZE must warm unindexed abalance");
    assert!(warmed_cols.contains("bid"), "ANALYZE must warm unindexed bid");
    assert!(!warmed_cols.contains("aid"), "ANALYZE must skip ALTER-added PK aid");

    // Concurrent PG-wire autocommit & pgbench -N transactional UPDATEs must keep dense_scalar alive on all workers
    let (rt, port, srv_handle) = spawn_pg_wire(Arc::clone(&db));
    let wire_delta: i64 = rt.block_on(async {
        let mut join_set = tokio::task::JoinSet::new();
        for w in 0..8_i32 {
            join_set.spawn(async move {
                let dsn = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres");
                let (mut client, conn) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
                    .await
                    .expect("connect wire");
                let conn_h = tokio::spawn(async move {
                    let _ = conn.await;
                });
                let upd = client
                    .prepare("UPDATE nl15_pgbench_like SET abalance = abalance + $1 WHERE aid = $2")
                    .await
                    .expect("prepare upd");
                let sel = client
                    .prepare("SELECT abalance FROM nl15_pgbench_like WHERE aid = $1")
                    .await
                    .expect("prepare sel");
                let mut sum_d = 0_i64;
                for iter in 0..10_i32 {
                    let target_aid = w * 100 + iter + 1;
                    let delta = (iter % 5) + 1;
                    if iter % 2 == 0 {
                        client.execute(&upd, &[&delta, &target_aid]).await.expect("auto upd");
                    } else {
                        let txn = client.transaction().await.expect("begin txn");
                        txn.execute(&upd, &[&delta, &target_aid]).await.expect("txn upd");
                        let _ = txn.query_one(&sel, &[&target_aid]).await.expect("txn sel");
                        txn.commit().await.expect("commit txn");
                    }
                    sum_d += i64::from(delta);
                }
                drop(sel);
                drop(upd);
                drop(client);
                let _ = conn_h.await;
                sum_d
            });
        }
        let mut total_delta = 0_i64;
        while let Some(res) = join_set.join_next().await {
            total_delta += res.expect("worker panicked");
        }
        srv_handle.abort();
        tokio::time::sleep(Duration::from_millis(25)).await;
        total_delta
    });
    drop(rt);
    expected_sum += wire_delta;

    let still_warm = db
        .query(
            "SELECT column_name FROM pg_stat_smfi WHERE table_name = 'nl15_pgbench_like' AND has_dense_int = true AND column_name = 'abalance'",
            &[],
        )
        .unwrap();
    assert_eq!(
        still_warm.len(),
        1,
        "concurrent PG-wire autocommit & pgbench -N updates must keep dense_scalar alive without TLS poisoning"
    );

    let post_agg = db
        .query(
            "SELECT COUNT(*), COUNT(abalance), SUM(abalance) FROM nl15_pgbench_like",
            &[],
        )
        .unwrap();
    assert_eq!(to_i64(&post_agg[0].values[0]), Some(total_rows));
    assert_eq!(to_i64(&post_agg[0].values[1]), Some(total_rows));
    assert_eq!(to_i64(&post_agg[0].values[2]), Some(expected_sum));

    // PK-range aggregate immediately after post-OLTP unfiltered aggregate (dense_scalar fast path, crosses ScalarPage bounds)
    let mut range_sum_pg = 0_i64;
    for r in 4096_i64..=15000_i64 {
        range_sum_pg += (r % 37) - 10;
    }
    let post_range_agg = db
        .query(
            "SELECT COUNT(*), SUM(abalance) FROM nl15_pgbench_like WHERE aid BETWEEN 4096 AND 15000",
            &[],
        )
        .unwrap();
    assert_eq!(to_i64(&post_range_agg[0].values[0]), Some(10905));
    assert_eq!(to_i64(&post_range_agg[0].values[1]), Some(range_sum_pg));
}

#[test]
fn nl15_non_affine_unrelated_ddl_preserves_smfi_and_m5_embedded_and_wire() {
    let dir = TempTestDir::new("nl15_non_affine_m5");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.0.clone());
    cfg.storage.memory_only = false;
    cfg.storage.durable_commit = true;
    cfg.performance.result_cache_max_bytes = 0;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).expect("open db"));

    db.execute("CREATE TABLE src_rows (id INT PRIMARY KEY, bid INT NOT NULL, abalance INT NOT NULL, score INT NOT NULL, filler TEXT NOT NULL);")
        .unwrap();
    db.execute("CREATE TABLE non_aff_tbl (id INT PRIMARY KEY, bid INT NOT NULL, abalance INT NOT NULL, score INT NOT NULL, filler TEXT NOT NULL);")
        .unwrap();
    db.execute("CREATE TABLE aff_tbl (id INT PRIMARY KEY, bid INT NOT NULL, abalance INT NOT NULL, score INT NOT NULL, filler TEXT NOT NULL);")
        .unwrap();

    // Populate non-affine source (odds then evens so physical row_ids diverge from id order) and affine table.
    // Use >20_000 rows so ANALYZE enters the large-table SMFI slice warmup path across multiple ScalarPages.
    let n: i32 = 20_500;
    let mut non_aff_buf: Vec<i32> = Vec::with_capacity(n as usize);
    for id in (1..=n).step_by(2) {
        non_aff_buf.push(id);
    }
    for id in (2..=n).step_by(2) {
        non_aff_buf.push(id);
    }
    for chunk in non_aff_buf.chunks(1_000) {
        let mut sql = String::from("INSERT INTO src_rows VALUES ");
        for (i, &id) in chunk.iter().enumerate() {
            if i > 0 {
                sql.push(',');
            }
            let bid = (id % 10) + 1;
            let abal = (id % 200) - 75;
            let score = (id * 7919) % 100_000;
            sql.push_str(&format!("({id},{bid},{abal},{score},'row-payload-{id}')"));
        }
        sql.push(';');
        db.execute(&sql).unwrap();
    }
    db.execute("INSERT INTO non_aff_tbl SELECT id, bid, abalance, score, filler FROM src_rows;")
        .unwrap();

    let mut base_start = 1_i32;
    while base_start <= n {
        let end = (base_start + 999).min(n);
        let mut sql = String::from("INSERT INTO aff_tbl VALUES ");
        for id in base_start..=end {
            if id > base_start {
                sql.push(',');
            }
            let bid = (id % 10) + 1;
            let abal = (id % 200) - 75;
            let score = (id * 7919) % 100_000;
            sql.push_str(&format!("({id},{bid},{abal},{score},'row-payload-{id}')"));
        }
        sql.push(';');
        db.execute(&sql).unwrap();
        base_start = end + 1;
    }

    db.execute("CREATE INDEX idx_na_abalance ON non_aff_tbl(abalance);")
        .unwrap();
    db.execute("CREATE INDEX idx_na_score ON non_aff_tbl(score);").unwrap();
    db.execute("CREATE INDEX idx_af_score ON aff_tbl(score);").unwrap();
    db.execute("ANALYZE non_aff_tbl;").unwrap();
    db.execute("ANALYZE aff_tbl;").unwrap();

    let count_warm = |tbl: &str| -> HashSet<String> {
        db.query(
            &format!("SELECT column_name FROM pg_stat_smfi WHERE table_name = '{tbl}' AND has_dense_int = true"),
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|r| match &r.values[0] {
            Value::String(s) => s.clone(),
            other => panic!("unexpected col: {other:?}"),
        })
        .collect()
    };
    assert!(
        count_warm("non_aff_tbl").contains("abalance"),
        "pre-seq non_aff_tbl abalance missing"
    );

    // Unrelated DDL after ANALYZE must NOT invalidate non_aff_tbl / aff_tbl SMFI slices.
    db.execute("CREATE SEQUENCE de_unrelated_seq;").unwrap();
    assert!(
        count_warm("non_aff_tbl").contains("abalance"),
        "post-seq non_aff_tbl abalance missing"
    );
    db.execute("CREATE TABLE de_unrelated_tbl (id BIGINT PRIMARY KEY, val INT NOT NULL);")
        .unwrap();
    assert!(
        count_warm("non_aff_tbl").contains("abalance"),
        "post-tbl non_aff_tbl abalance missing"
    );

    for tbl in ["non_aff_tbl", "aff_tbl"] {
        let warmed = count_warm(tbl);
        assert!(
            warmed.contains("abalance"),
            "{tbl}: abalance must remain warm after unrelated DDL"
        );
        assert!(
            warmed.contains("bid"),
            "{tbl}: bid must remain warm after unrelated DDL"
        );
        assert!(
            warmed.contains("score"),
            "{tbl}: score must remain warm after unrelated DDL"
        );
    }

    // M3 range exactness (cold DenseMap build + warm L2-bitmap sweep) in embedded mode (>4,096 rows triggers bitmap sweep).
    let expected_501_18500: i64 = (501_i64..=18500_i64).map(|id| (id % 200) - 75).sum();
    for pass in 0..3 {
        let agg = db
            .query(
                "SELECT SUM(abalance), COUNT(*) FROM non_aff_tbl WHERE id BETWEEN 501 AND 18500",
                &[],
            )
            .unwrap();
        assert_eq!(
            to_i64(&agg[0].values[0]),
            Some(expected_501_18500),
            "pass {pass} non_aff_tbl M3 range SUM mismatch"
        );
        assert_eq!(to_i64(&agg[0].values[1]), Some(18000));
    }

    // Oracle for M5 Range + Top-K [10000 ..= 15000] (lo=10000, lo+5000=15000)
    let mut expected_rows: Vec<(i32, i32, i32)> = (10000_i32..=15000_i32)
        .map(|id| (id, (id % 10) + 1, (id * 7919) % 100_000))
        .collect();
    expected_rows.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
    expected_rows.truncate(20);
    let expected_scores: Vec<i32> = expected_rows.iter().map(|r| r.2).collect();

    // Embedded parameterized M5 on both non-affine (Mapped) and affine tables + zero-winner-fetch projection.
    for q in [
        "SELECT id, bid, score FROM non_aff_tbl WHERE id BETWEEN $1 AND $2 ORDER BY score DESC LIMIT 20",
        "SELECT id, bid, score FROM non_aff_tbl WHERE id BETWEEN $1 AND $2 + 5000 ORDER BY score DESC LIMIT 20",
        "SELECT id, bid, score FROM aff_tbl WHERE id BETWEEN $1 AND $2 ORDER BY score DESC LIMIT 20",
    ] {
        let hi_or_lo = if q.contains("+ 5000") { 10000_i32 } else { 15000_i32 };
        let got = db
            .query_params(q, &[Value::Int4(10000), Value::Int4(hi_or_lo)])
            .unwrap();
        assert_eq!(got.len(), 20, "embedded query: {q}");
        let got_scores: Vec<i32> = got.iter().map(|r| to_i64(&r.values[2]).unwrap() as i32).collect();
        assert_eq!(got_scores, expected_scores, "embedded scores: {q}");
        for r in &got {
            let id = to_i64(&r.values[0]).unwrap() as i32;
            let bid = to_i64(&r.values[1]).unwrap() as i32;
            let sc = to_i64(&r.values[2]).unwrap() as i32;
            assert!((10000..=15000).contains(&id));
            assert_eq!(bid, (id % 10) + 1);
            assert_eq!(sc, (id * 7919) % 100_000);
        }
    }

    for q in [
        "SELECT id, score FROM non_aff_tbl WHERE id BETWEEN $1 AND $2 ORDER BY score DESC LIMIT 20",
        "SELECT id, score FROM aff_tbl WHERE id BETWEEN $1 AND $2 ORDER BY score DESC LIMIT 20",
    ] {
        let got = db.query_params(q, &[Value::Int4(10000), Value::Int4(15000)]).unwrap();
        assert_eq!(got.len(), 20, "embedded zero-fetch: {q}");
        let got_scores: Vec<i32> = got.iter().map(|r| to_i64(&r.values[1]).unwrap() as i32).collect();
        assert_eq!(got_scores, expected_scores, "embedded zero-fetch scores: {q}");
    }

    // PG-wire verification for M3 range + M5 prepared (both $1..$2 and $1..$2+5000).
    let (rt, port, srv_handle) = spawn_pg_wire(Arc::clone(&db));
    rt.block_on(async {
        let dsn = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres");
        let (client, conn) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect wire");
        let conn_h = tokio::spawn(async move {
            let _ = conn.await;
        });

        let row = client
            .query_one(
                "SELECT SUM(abalance)::bigint, COUNT(*)::bigint FROM non_aff_tbl WHERE id BETWEEN 501 AND 18500",
                &[],
            )
            .await
            .expect("wire M3 range");
        assert_eq!(row.get::<_, i64>(0), expected_501_18500);
        assert_eq!(row.get::<_, i64>(1), 18000);

        let stmt_bounds = client
            .prepare("SELECT id, bid, score FROM non_aff_tbl WHERE id BETWEEN $1 AND $2 ORDER BY score DESC LIMIT 20")
            .await
            .expect("prepare M5 bounds");
        assert_eq!(stmt_bounds.params().len(), 2);
        let rows = client
            .query(&stmt_bounds, &[&10000_i32, &15000_i32])
            .await
            .expect("exec M5 bounds");
        assert_eq!(rows.len(), 20);
        let wire_scores: Vec<i32> = rows.iter().map(|r| r.get::<_, i32>(2)).collect();
        assert_eq!(wire_scores, expected_scores);

        let stmt_arith = client
            .prepare(
                "SELECT id, bid, score FROM non_aff_tbl WHERE id BETWEEN $1 AND $2 + 5000 ORDER BY score DESC LIMIT 20",
            )
            .await
            .expect("prepare M5 arith");
        let rows_arith = client
            .query(&stmt_arith, &[&10000_i32, &10000_i32])
            .await
            .expect("exec M5 arith");
        assert_eq!(rows_arith.len(), 20);
        let arith_scores: Vec<i32> = rows_arith.iter().map(|r| r.get::<_, i32>(2)).collect();
        assert_eq!(arith_scores, expected_scores);

        let stmt_id_score = client
            .prepare("SELECT id, score FROM aff_tbl WHERE id BETWEEN $1 AND $2 ORDER BY score DESC LIMIT 20")
            .await
            .expect("prepare M5 zero-fetch");
        let rows_zf = client
            .query(&stmt_id_score, &[&10000_i32, &15000_i32])
            .await
            .expect("exec M5 zero-fetch");
        assert_eq!(rows_zf.len(), 20);
        assert_eq!(
            rows_zf.iter().map(|r| r.get::<_, i32>(1)).collect::<Vec<i32>>(),
            expected_scores
        );

        // Same-column bounded Top-K (1m_row.m4_desc_secidx_limit20_qps shape): both Embedded & PG-wire
        let same_col_sql =
            "SELECT id, abalance FROM non_aff_tbl WHERE abalance <= $1 ORDER BY abalance DESC NULLS LAST LIMIT 20";
        for bound in [80_i32, -74_i32, -75_i32, -100_i32] {
            let expected_len = if bound < -75 { 0 } else { 20 };
            let emb = db.query_params(same_col_sql, &[Value::Int4(bound)]).unwrap();
            assert_eq!(emb.len(), expected_len, "embedded same-col bound={bound}");
            if expected_len > 0 {
                assert!(emb.iter().all(|r| to_i64(&r.values[1]) == Some(i64::from(bound))));
            }
        }
        let stmt_same_col = client.prepare(same_col_sql).await.expect("prepare same-col Top-K");
        let rows_sc = client
            .query(&stmt_same_col, &[&80_i32])
            .await
            .expect("exec same-col Top-K");
        assert_eq!(rows_sc.len(), 20);
        for r in &rows_sc {
            let rid = r.get::<_, i32>(0);
            let abal = r.get::<_, i32>(1);
            assert_eq!(abal, 80);
            assert_eq!((rid % 200) - 75, 80);
        }

        drop(stmt_bounds);
        drop(stmt_arith);
        drop(stmt_id_score);
        drop(stmt_same_col);
        drop(client);
        let _ = conn_h.await;
        srv_handle.abort();
    });
}
