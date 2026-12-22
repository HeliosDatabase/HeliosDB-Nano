#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic)]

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
            "tmp_v520_{tag}_{}_{}",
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

#[test]
fn track1_unlogged_fillfactor_and_analyze_parity() {
    let db = EmbeddedDatabase::new_in_memory().expect("open in-memory db");

    // 1. CREATE UNLOGGED TABLE with fillfactor and trailing comma compat
    db.execute(
        "CREATE UNLOGGED TABLE bench_unlogged (id INT PRIMARY KEY, bal BIGINT NOT NULL, note TEXT) WITH (fillfactor = 90);",
    )
    .expect("CREATE UNLOGGED TABLE WITH fillfactor should succeed");

    db.execute("INSERT INTO bench_unlogged VALUES (1, 100, 'a'), (2, 200, 'b'), (3, 300, 'c');")
        .expect("insert into unlogged table");

    // 2. Standard PostgreSQL ANALYZE forms
    db.execute("ANALYZE bench_unlogged;").expect("ANALYZE tbl");
    db.execute("ANALYZE VERBOSE bench_unlogged (bal, note);")
        .expect("ANALYZE VERBOSE tbl (cols)");
    db.execute("ANALYZE (VERBOSE) bench_unlogged;")
        .expect("ANALYZE (VERBOSE) tbl");
    db.execute("ANALYZE TABLE bench_unlogged;").expect("ANALYZE TABLE tbl");
    db.execute("ANALYZE;").expect("bare ANALYZE;");
    db.execute("VACUUM ANALYZE bench_unlogged;")
        .expect("VACUUM ANALYZE tbl");

    let stats = db
        .storage
        .catalog()
        .get_table_statistics("bench_unlogged")
        .expect("get_table_statistics")
        .expect("stats populated after ANALYZE");
    assert_eq!(stats.row_count, 3);

    // 3. ANALYZE inside BEGIN ... COMMIT succeeds without error (allowed in PostgreSQL),
    //    without leaking uncommitted row counts into committed catalog statistics,
    //    and refreshes to 4 after COMMIT + ANALYZE.
    db.execute("BEGIN;").expect("BEGIN");
    db.execute("INSERT INTO bench_unlogged VALUES (4, 400, 'd');")
        .expect("insert in txn");
    db.execute("ANALYZE bench_unlogged;").expect("ANALYZE inside txn");
    db.execute("COMMIT;").expect("COMMIT");
    db.execute("ANALYZE bench_unlogged;").expect("ANALYZE after commit");

    let stats_after = db
        .storage
        .catalog()
        .get_table_statistics("bench_unlogged")
        .expect("get_table_statistics")
        .expect("stats updated");
    assert_eq!(stats_after.row_count, 4);

    // 4. Nonexistent table fails cleanly
    let err = db.execute("ANALYZE nonexistent_tbl_v520;").unwrap_err();
    assert!(
        err.to_string().contains("nonexistent_tbl_v520"),
        "unexpected error for missing table: {err}"
    );

    let rows = db
        .query("SELECT COUNT(*), SUM(bal) FROM bench_unlogged;", &[])
        .expect("query unlogged table");
    assert_eq!(rows[0].values, vec![Value::Int8(4), Value::Int8(1000)]);
}

fn bulk_insert_range(db: &EmbeddedDatabase, tbl: &str, start_id: i64, count: i64) {
    let mut i = 0;
    while i < count {
        let end = (i + 500).min(count);
        let mut sql = format!("INSERT INTO {tbl} (id, fval, bal) VALUES ");
        for idx in i..end {
            if idx > i {
                sql.push(',');
            }
            let id = start_id + idx;
            let fval = idx;
            let bal = (idx % 100) + 1;
            sql.push_str(&format!("({id}, {fval}, {bal})"));
        }
        sql.push(';');
        db.execute(&sql).expect("bulk insert chunk");
        i = end;
    }
}

#[test]
fn track2_bigint_widening_sst_sharding_and_zonemap_acid() {
    let dir = TempTestDir::new("track2");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.0.clone());
    cfg.storage.memory_only = false;
    cfg.storage.durable_commit = false;
    cfg.performance.result_cache_max_bytes = 0;

    let db = EmbeddedDatabase::with_config(cfg).expect("open disk db with result_cache off");

    // 1. Int8 (BIGINT) widening accumulator: cancelling extremes + overflow detection + AVG
    db.execute("CREATE TABLE big_ints (id BIGINT PRIMARY KEY, v BIGINT NOT NULL);")
        .expect("create big_ints");
    db.execute(&format!(
        "INSERT INTO big_ints VALUES (1, {}), (2, 1), (3, -1);",
        i64::MAX
    ))
    .expect("insert cancelling extremes");
    let res = db
        .query("SELECT SUM(v), AVG(v) FROM big_ints;", &[])
        .expect("cancelling BIGINT SUM should succeed");
    assert_eq!(res[0].values[0], Value::Int8(i64::MAX));

    db.execute("INSERT INTO big_ints VALUES (4, 1);")
        .expect("push over i64::MAX");
    let overflow = db
        .query("SELECT SUM(v) FROM big_ints;", &[])
        .expect_err("SUM exceeding i64::MAX must error");
    assert!(
        overflow.to_string().contains("BIGINT SUM"),
        "unexpected overflow err: {overflow}"
    );
    let avg_ok = db
        .query("SELECT AVG(v) FROM big_ints;", &[])
        .expect("AVG over large Int8 must not overflow");
    assert!(matches!(avg_ok[0].values[0], Value::Float8(_)));

    // 2. High-offset integer PKs (1_000_000..1_035_000) exercising prefix_shard_bounds_smart
    // and persistent RocksDB live_files sharding after flush.
    db.execute("CREATE TABLE shard_hi (id BIGINT PRIMARY KEY, fval BIGINT, bal BIGINT NOT NULL);")
        .expect("create shard_hi");
    bulk_insert_range(&db, "shard_hi", 1_000_000, 35_000);
    db.storage.flush().expect("flush to SST");

    let expected_sum: i64 = (0..35_000).map(|idx| (idx % 100) + 1).sum();
    let expected_avg = expected_sum as f64 / 35_000.0;

    // Cold scan (populates numeric_agg_cache + SegmentZoneMap)
    let cold = db
        .query(
            "SELECT COUNT(*), COUNT(bal), SUM(bal), AVG(bal), MIN(bal), MAX(bal) FROM shard_hi;",
            &[],
        )
        .expect("cold M3 scan");
    assert_eq!(
        cold[0].values,
        vec![
            Value::Int8(35_000),
            Value::Int8(35_000),
            Value::Int8(expected_sum),
            Value::Float8(expected_avg),
            Value::Int8(1),
            Value::Int8(100),
        ]
    );

    // Repeat with slightly different projection/alias to ensure numeric_agg_cache works even with result_cache=0
    let warm = db
        .query("SELECT MIN(bal), MAX(bal), SUM(bal), COUNT(*) FROM shard_hi;", &[])
        .expect("warm numeric_agg_cache hit");
    assert_eq!(
        warm[0].values,
        vec![
            Value::Int8(1),
            Value::Int8(100),
            Value::Int8(expected_sum),
            Value::Int8(35_000),
        ]
    );

    // Filtered range queries exercising SegmentZoneMap build + pruning
    let range1 = db
        .query(
            "SELECT COUNT(*), SUM(bal) FROM shard_hi WHERE fval BETWEEN 10000 AND 19999;",
            &[],
        )
        .expect("first range scan (builds fval zone map)");
    let expected_range1_sum: i64 = (10_000..=19_999).map(|idx| (idx % 100) + 1).sum();
    assert_eq!(
        range1[0].values,
        vec![Value::Int8(10_000), Value::Int8(expected_range1_sum)]
    );

    let range2 = db
        .query(
            "SELECT COUNT(*), SUM(bal) FROM shard_hi WHERE fval >= 30000 AND fval < 34000;",
            &[],
        )
        .expect("second range query hits fval zone map");
    let expected_range2_sum: i64 = (30_000..34_000).map(|idx| (idx % 100) + 1).sum();
    assert_eq!(
        range2[0].values,
        vec![Value::Int8(4_000), Value::Int8(expected_range2_sum)]
    );

    // 3. ACID / MVCC / Branch / DDL invalidation checks with result_cache=0
    db.execute("INSERT INTO shard_hi VALUES (2000001, 40000, 555);")
        .expect("insert 1 row");
    let after_ins = db
        .query("SELECT COUNT(*), SUM(bal), MAX(bal) FROM shard_hi;", &[])
        .expect("after INSERT");
    assert_eq!(
        after_ins[0].values,
        vec![Value::Int8(35_001), Value::Int8(expected_sum + 555), Value::Int8(555)]
    );

    db.execute("UPDATE shard_hi SET bal = 655 WHERE id = 2000001;")
        .expect("update 1 row");
    let after_upd = db
        .query("SELECT SUM(bal), MAX(bal) FROM shard_hi;", &[])
        .expect("after UPDATE");
    assert_eq!(
        after_upd[0].values,
        vec![Value::Int8(expected_sum + 655), Value::Int8(655)]
    );

    db.execute("DELETE FROM shard_hi WHERE id = 2000001;")
        .expect("delete 1 row");
    let after_del = db
        .query("SELECT COUNT(*), SUM(bal), MAX(bal) FROM shard_hi;", &[])
        .expect("after DELETE");
    assert_eq!(
        after_del[0].values,
        vec![Value::Int8(35_000), Value::Int8(expected_sum), Value::Int8(100)]
    );

    // Transaction rollback
    db.execute("BEGIN;").expect("BEGIN");
    db.execute("UPDATE shard_hi SET bal = 9999 WHERE id = 1000000;")
        .expect("uncommitted UPDATE");
    let in_txn = db
        .query("SELECT SUM(bal) FROM shard_hi;", &[])
        .expect("uncommitted SUM");
    assert_eq!(in_txn[0].values[0], Value::Int8(expected_sum - 1 + 9999));
    db.execute("ROLLBACK;").expect("ROLLBACK");
    let after_rb = db
        .query("SELECT SUM(bal) FROM shard_hi;", &[])
        .expect("post-ROLLBACK SUM");
    assert_eq!(after_rb[0].values[0], Value::Int8(expected_sum));

    // Branch isolation
    db.execute("CREATE BRANCH b_zone;").expect("create branch");
    db.execute("USE BRANCH b_zone;").expect("switch to branch");
    db.execute("INSERT INTO shard_hi VALUES (2000002, 50000, 777);")
        .expect("insert on branch");
    let on_branch = db
        .query("SELECT COUNT(*), SUM(bal) FROM shard_hi;", &[])
        .expect("SUM on branch");
    assert_eq!(
        on_branch[0].values,
        vec![Value::Int8(35_001), Value::Int8(expected_sum + 777)]
    );
    db.execute("USE BRANCH main;").expect("switch back to main");
    let on_main = db
        .query("SELECT COUNT(*), SUM(bal) FROM shard_hi;", &[])
        .expect("SUM on main intact");
    assert_eq!(on_main[0].values, vec![Value::Int8(35_000), Value::Int8(expected_sum)]);

    // ALTER TABLE ADD COLUMN DEFAULT invalidates schema_gen cleanly
    db.execute("ALTER TABLE shard_hi ADD COLUMN bonus BIGINT DEFAULT 7;")
        .expect("ADD COLUMN DEFAULT 7");
    let after_alter = db
        .query("SELECT SUM(bonus), MIN(bonus), MAX(bonus) FROM shard_hi;", &[])
        .expect("SUM(bonus) after ALTER");
    assert_eq!(
        after_alter[0].values,
        vec![Value::Int8(35_000 * 7), Value::Int8(7), Value::Int8(7)]
    );

    // Critical NULL-safety test on SegmentZoneMap: NULL in filtered column must NEVER fold!
    db.execute("UPDATE shard_hi SET fval = NULL WHERE id < 1000100;")
        .expect("nullify 100 fval rows");
    let null_safe_1 = db
        .query("SELECT COUNT(*) FROM shard_hi WHERE fval > -1;", &[])
        .expect("zone map build with NULLs present");
    assert_eq!(null_safe_1[0].values[0], Value::Int8(34_900));
    let null_safe_2 = db
        .query("SELECT COUNT(*) FROM shard_hi WHERE fval >= 0;", &[])
        .expect("zone map reuse with NULLs present must not overcount NULL rows");
    assert_eq!(null_safe_2[0].values[0], Value::Int8(34_900));

    // TRUNCATE resets cache cleanly
    db.execute("TRUNCATE TABLE shard_hi;").expect("TRUNCATE");
    let after_trunc = db
        .query("SELECT COUNT(*), SUM(bal), MIN(bal), MAX(bal) FROM shard_hi;", &[])
        .expect("after TRUNCATE");
    assert_eq!(
        after_trunc[0].values,
        vec![Value::Int8(0), Value::Null, Value::Null, Value::Null]
    );

    // 4. UUID PKs exercising prefix_shard_bounds_smart across hex range
    db.execute("CREATE TABLE uuid_pks (id TEXT PRIMARY KEY, bal BIGINT NOT NULL);")
        .expect("create uuid_pks");
    let mut u = 0usize;
    while u < 35_000 {
        let end = (u + 500).min(35_000);
        let mut sql = String::from("INSERT INTO uuid_pks (id, bal) VALUES ");
        for idx in u..end {
            if idx > u {
                sql.push(',');
            }
            sql.push_str(&format!("('{idx:08x}-0000-4000-8000-{idx:012x}', {})", (idx % 10) + 1));
        }
        sql.push(';');
        db.execute(&sql).expect("insert uuid batch");
        u = end;
    }
    db.storage.flush().expect("flush uuid_pks");
    let uuid_sum: i64 = (0..35_000).map(|idx| (idx as i64 % 10) + 1).sum();
    let uuid_res = db
        .query("SELECT COUNT(*), SUM(bal) FROM uuid_pks;", &[])
        .expect("aggregate over 35k UUID PKs");
    assert_eq!(uuid_res[0].values, vec![Value::Int8(35_000), Value::Int8(uuid_sum)]);
}

async fn spawn_pg_server(db: Arc<EmbeddedDatabase>) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local_addr");
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(addr).with_max_connections(32), db).expect("PgServer");
    let handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(60)).await;
    (addr.port(), handle)
}

fn first_simple_scalar(msgs: &[tokio_postgres::SimpleQueryMessage]) -> Option<&str> {
    for msg in msgs {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
            return row.get(0);
        }
    }
    None
}

#[test]
fn track3_simple_protocol_fast_path_parity() {
    // Part A: nondurable simple-protocol fast paths
    {
        let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
        let dir = TempTestDir::new("track3_nondurable");
        let mut cfg = Config::default();
        cfg.storage.path = Some(dir.0.clone());
        cfg.storage.memory_only = false;
        cfg.storage.durable_commit = false;
        cfg.performance.result_cache_max_bytes = 0;
        let db = Arc::new(EmbeddedDatabase::with_config(cfg).expect("open db"));

        db.execute("CREATE TABLE pgbench_accounts (aid INT PRIMARY KEY, abalance INT NOT NULL);")
            .expect("create accounts");
        db.execute("INSERT INTO pgbench_accounts VALUES (1, 100), (2, 200);")
            .expect("seed accounts");
        db.execute(
            "CREATE TABLE pgbench_history (tid INT, bid INT, aid INT, delta INT, mtime TIMESTAMP, filler TEXT);",
        )
        .expect("create history");

        rt.block_on(async {
            let (port, srv_handle) = spawn_pg_server(Arc::clone(&db)).await;
            let (client, conn) = tokio_postgres::connect(
                &format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
                tokio_postgres::NoTls,
            )
            .await
            .expect("pgwire connect");
            let conn_handle = tokio::spawn(async move {
                let _ = conn.await;
            });

            // 1. Parenthesized signed deltas over Idle autocommit UPDATE (-M simple parity)
            client
                .simple_query("UPDATE pgbench_accounts SET abalance = abalance + (-42) WHERE aid = 1")
                .await
                .expect("UPDATE + (-42)");
            client
                .simple_query("UPDATE pgbench_accounts SET abalance = abalance + (-42) WHERE aid = 1")
                .await
                .expect("second UPDATE + (-42) hits TLS fast path");
            client
                .simple_query("UPDATE pgbench_accounts SET abalance = abalance - (-14) WHERE aid = 1")
                .await
                .expect("UPDATE - (-14)");

            let bal = first_simple_scalar(
                &client
                    .simple_query("SELECT abalance FROM public.pgbench_accounts WHERE aid = 1")
                    .await
                    .expect("select after autocommit updates"),
            )
            .map(str::to_string);
            assert_eq!(bal.as_deref(), Some("30"));

            // 2. Autocommit INSERT with NULL, escaped string literal, negative delta, CURRENT_TIMESTAMP / NOW(), public.
            client
                .simple_query(
                    "INSERT INTO public.pgbench_history VALUES (1, 1, 1, (-42), CURRENT_TIMESTAMP, 'hello''world')",
                )
                .await
                .expect("autocommit insert #1");
            client
                .simple_query("INSERT INTO pgbench_history VALUES (2, 1, 2, -10, NOW(), NULL)")
                .await
                .expect("autocommit insert #2");

            // 3. In-transaction TPC-B sequence with public. qualified SELECT and INSERT with string/NULL/CURRENT_TIMESTAMP
            client.simple_query("BEGIN").await.expect("BEGIN");
            client
                .simple_query("UPDATE pgbench_accounts SET abalance = abalance + (-5) WHERE aid = 1")
                .await
                .expect("in-txn UPDATE + (-5)");
            let in_txn_bal = first_simple_scalar(
                &client
                    .simple_query("SELECT abalance FROM public.pgbench_accounts WHERE aid = 1")
                    .await
                    .expect("in-txn public. SELECT"),
            )
            .map(str::to_string);
            assert_eq!(in_txn_bal.as_deref(), Some("25"));
            let in_txn_q_bal = first_simple_scalar(
                &client
                    .simple_query("SELECT abalance FROM \"public\".pgbench_accounts WHERE aid = 1")
                    .await
                    .expect("in-txn quoted public. SELECT"),
            )
            .map(str::to_string);
            assert_eq!(in_txn_q_bal.as_deref(), Some("25"));
            client
                .simple_query(
                    "INSERT INTO pgbench_history VALUES (3, NULL, 1, (-5), CURRENT_TIMESTAMP, 'in''txn, note')",
                )
                .await
                .expect("in-txn INSERT with string+NULL+escaping");
            client.simple_query("COMMIT").await.expect("COMMIT");

            let cnt = first_simple_scalar(
                &client
                    .simple_query("SELECT COUNT(*) FROM pgbench_history")
                    .await
                    .expect("count history"),
            )
            .map(str::to_string);
            assert_eq!(cnt.as_deref(), Some("3"));
            drop(client);
            let _ = conn_handle.await;
            srv_handle.abort();
            tokio::time::sleep(Duration::from_millis(40)).await;
        });
        drop(rt);
        drop(db);
    }

    // Part B: durable autocommit fast UPDATE & INSERT survive reopen
    let durable_dir = TempTestDir::new("track3_durable");
    {
        let rt = tokio::runtime::Runtime::new().expect("durable tokio runtime");
        let mut cfg = Config::default();
        cfg.storage.path = Some(durable_dir.0.clone());
        cfg.storage.memory_only = false;
        cfg.storage.durable_commit = true;
        cfg.performance.result_cache_max_bytes = 0;
        let db = Arc::new(EmbeddedDatabase::with_config(cfg).expect("open durable db"));

        db.execute("CREATE TABLE durable_accts (aid INT PRIMARY KEY, abalance INT NOT NULL);")
            .expect("create durable_accts");
        db.execute("INSERT INTO durable_accts VALUES (1, 100);")
            .expect("seed durable_accts");
        db.execute("CREATE TABLE durable_hist (id INT PRIMARY KEY, note TEXT, tag TEXT, ts TIMESTAMP);")
            .expect("create durable_hist");

        rt.block_on(async {
            let (port, srv_handle) = spawn_pg_server(Arc::clone(&db)).await;
            let (client, conn) = tokio_postgres::connect(
                &format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
                tokio_postgres::NoTls,
            )
            .await
            .expect("pgwire durable connect");
            let conn_handle = tokio::spawn(async move {
                let _ = conn.await;
            });

            client
                .simple_query("UPDATE durable_accts SET abalance = abalance + (-42) WHERE aid = 1")
                .await
                .expect("durable simple UPDATE #1");
            client
                .simple_query("UPDATE durable_accts SET abalance = abalance - (-10) WHERE aid = 1")
                .await
                .expect("durable simple UPDATE #2");
            client
                .simple_query("INSERT INTO durable_hist VALUES (1, 'pg''bench', NULL, CURRENT_TIMESTAMP)")
                .await
                .expect("durable simple INSERT #1");
            client
                .simple_query("INSERT INTO durable_hist VALUES (2, 'second', 'ok', NOW())")
                .await
                .expect("durable simple INSERT #2");

            drop(client);
            let _ = conn_handle.await;
            srv_handle.abort();
            tokio::time::sleep(Duration::from_millis(60)).await;
        });
        drop(rt);
        drop(db);
    }

    let mut reopen_cfg = Config::default();
    reopen_cfg.storage.path = Some(durable_dir.0.clone());
    reopen_cfg.storage.memory_only = false;
    reopen_cfg.storage.durable_commit = true;
    reopen_cfg.performance.result_cache_max_bytes = 0;
    let reopened = EmbeddedDatabase::with_config(reopen_cfg).expect("reopen durable db");
    let rows = reopened
        .query("SELECT abalance FROM durable_accts WHERE aid = 1;", &[])
        .expect("query reopened acct");
    assert_eq!(rows[0].values[0], Value::Int4(68));
    let hist = reopened
        .query("SELECT id, note, tag FROM durable_hist ORDER BY id;", &[])
        .expect("query reopened hist");
    assert_eq!(hist.len(), 2);
    assert_eq!(
        hist[0].values,
        vec![Value::Int4(1), Value::String("pg'bench".to_string()), Value::Null]
    );
    assert_eq!(
        hist[1].values,
        vec![
            Value::Int4(2),
            Value::String("second".to_string()),
            Value::String("ok".to_string())
        ]
    );
}

#[test]
fn track4_gucs_result_cache_and_durable_commit() {
    use heliosdb_nano::protocol::postgres::result_cache::wire_result_cache_stats;

    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let dir = TempTestDir::new("track4_gucs");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.0.clone());
    cfg.storage.memory_only = false;
    cfg.storage.durable_commit = true;
    cfg.performance.result_cache_max_bytes = 0; // off by default (v5.2.0 server default)
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).expect("open db"));
    db.execute("CREATE TABLE rc_probe (id INT PRIMARY KEY, v TEXT NOT NULL);")
        .expect("create rc_probe");
    db.execute("INSERT INTO rc_probe VALUES (1, 'alpha'), (2, 'beta');")
        .expect("seed rc_probe");

    rt.block_on(async {
        let (port, srv_handle) = spawn_pg_server(Arc::clone(&db)).await;
        let connect = || async {
            let (client, conn) = tokio_postgres::connect(
                &format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
                tokio_postgres::NoTls,
            )
            .await
            .expect("pgwire connect");
            let conn_handle = tokio::spawn(async move {
                let _ = conn.await;
            });
            (client, conn_handle)
        };

        let (client, conn_a) = connect().await;
        assert_eq!(
            first_simple_scalar(&client.simple_query("SHOW durable_commit").await.unwrap()),
            Some("on")
        );
        assert_eq!(
            first_simple_scalar(&client.simple_query("SHOW result_cache").await.unwrap()),
            Some("off")
        );
        // Extended SHOW agrees too
        let row = client.query_one("SHOW durable_commit", &[]).await.unwrap();
        assert_eq!(row.get::<_, &str>(0), "on");
        let row = client.query_one("SHOW result_cache", &[]).await.unwrap();
        assert_eq!(row.get::<_, &str>(0), "off");

        // SET / RESET durable_commit refused with SQLSTATE 55P02
        for stmt in [
            "SET durable_commit = off",
            "SET SESSION durable_commit = off",
            "SET LOCAL durable_commit = off",
            "RESET durable_commit",
        ] {
            let err = client.simple_query(stmt).await.unwrap_err();
            assert_eq!(
                err.as_db_error().map(|d| d.code().code()),
                Some("55P02"),
                "expected 55P02 for `{stmt}`, got {err:?}"
            );
            let err_ext = client.execute(stmt, &[]).await.unwrap_err();
            assert_eq!(
                err_ext.as_db_error().map(|d| d.code().code()),
                Some("55P02"),
                "expected extended 55P02 for `{stmt}`, got {err_ext:?}"
            );
        }

        // Invalid SET result_cache rejected with 22023
        let bad = client.simple_query("SET result_cache = banana").await.unwrap_err();
        assert_eq!(bad.as_db_error().map(|d| d.code().code()), Some("22023"));

        // With server default off, repeated query causes no puts
        let before_off = wire_result_cache_stats();
        assert_eq!(
            first_simple_scalar(
                &client
                    .simple_query("SELECT v FROM rc_probe WHERE id >= 1 ORDER BY id LIMIT 1")
                    .await
                    .unwrap()
            ),
            Some("alpha")
        );
        assert_eq!(
            first_simple_scalar(
                &client
                    .simple_query("SELECT v FROM rc_probe WHERE id >= 1 ORDER BY id LIMIT 1")
                    .await
                    .unwrap()
            ),
            Some("alpha")
        );
        let after_off = wire_result_cache_stats();
        assert_eq!(
            after_off.puts, before_off.puts,
            "off session must not populate wire cache"
        );

        // Enable result_cache on this session -> populates L2 & serves hits to another opted-in session
        client.simple_query("SET result_cache = on").await.unwrap();
        assert_eq!(
            first_simple_scalar(&client.simple_query("SHOW result_cache").await.unwrap()),
            Some("on")
        );
        let before_on = wire_result_cache_stats();
        assert_eq!(
            first_simple_scalar(
                &client
                    .simple_query("SELECT v FROM rc_probe WHERE id >= 1 ORDER BY id LIMIT 1")
                    .await
                    .unwrap()
            ),
            Some("alpha")
        );
        let after_store = wire_result_cache_stats();
        assert!(
            after_store.puts > before_on.puts,
            "expected wire cache put when result_cache=on"
        );

        let (client_b, conn_b) = connect().await;
        // Fresh session still sees server default off
        assert_eq!(
            first_simple_scalar(&client_b.simple_query("SHOW result_cache").await.unwrap()),
            Some("off")
        );
        client_b.simple_query("SET result_cache = on").await.unwrap();
        let before_hit = wire_result_cache_stats();
        assert_eq!(
            first_simple_scalar(
                &client_b
                    .simple_query("SELECT v FROM rc_probe WHERE id >= 1 ORDER BY id LIMIT 1")
                    .await
                    .unwrap()
            ),
            Some("alpha")
        );
        let after_hit = wire_result_cache_stats();
        assert!(
            after_hit.hits > before_hit.hits,
            "expected L2 hit for opted-in session B"
        );

        // Turn off again -> no new puts or hits, RESET & DISCARD ALL restore server default (off)
        client.simple_query("SET result_cache = off").await.unwrap();
        assert_eq!(
            first_simple_scalar(&client.simple_query("SHOW result_cache").await.unwrap()),
            Some("off")
        );
        let before_dis = wire_result_cache_stats();
        assert_eq!(
            first_simple_scalar(
                &client
                    .simple_query("SELECT v FROM rc_probe WHERE id >= 2 ORDER BY id LIMIT 1")
                    .await
                    .unwrap()
            ),
            Some("beta")
        );
        let after_dis = wire_result_cache_stats();
        assert_eq!(after_dis.puts, before_dis.puts);

        client.simple_query("SET result_cache = on").await.unwrap();
        client.simple_query("RESET result_cache").await.unwrap();
        assert_eq!(
            first_simple_scalar(&client.simple_query("SHOW result_cache").await.unwrap()),
            Some("off")
        );
        client.simple_query("SET result_cache = on").await.unwrap();
        client.simple_query("DISCARD ALL").await.unwrap();
        assert_eq!(
            first_simple_scalar(&client.simple_query("SHOW result_cache").await.unwrap()),
            Some("off")
        );

        drop(client_b);
        drop(client);
        let _ = conn_b.await;
        let _ = conn_a.await;
        srv_handle.abort();
        tokio::time::sleep(Duration::from_millis(40)).await;
    });
    drop(rt);
    drop(db);
}

#[test]
fn track2_pk_value_buckets_range_aggregates() {
    let dir = TempTestDir::new("pk_buckets");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.0.clone());
    cfg.storage.memory_only = false;
    cfg.performance.result_cache_max_bytes = 0; // explicitly uncached!
    let db = EmbeddedDatabase::with_config(cfg).expect("open db");

    db.execute("CREATE TABLE pk_bkt_t (id INT PRIMARY KEY, grp INT NOT NULL, bal BIGINT);")
        .expect("create pk_bkt_t");

    let mut id = 1_i64;
    while id <= 40_000 {
        let end = (id + 999).min(40_000);
        let mut sql = String::from("INSERT INTO pk_bkt_t (id, grp, bal) VALUES ");
        for row_id in id..=end {
            if row_id > id {
                sql.push(',');
            }
            if row_id % 500 == 0 {
                sql.push_str(&format!("({row_id}, {}, NULL)", row_id % 7));
            } else {
                sql.push_str(&format!("({row_id}, {}, {})", row_id % 7, (row_id % 25) - 5));
            }
        }
        sql.push(';');
        db.execute(&sql).expect("seed pk_bkt_t");
        id = end + 1;
    }
    db.storage.flush().expect("flush pk_bkt_t");

    let expected_stats = |lo: i64, hi: i64| -> (i64, i64, i64, Option<i64>, Option<i64>) {
        let mut cnt = 0i64;
        let mut non_null = 0i64;
        let mut sum = 0i64;
        let mut min_v: Option<i64> = None;
        let mut max_v: Option<i64> = None;
        for row_id in lo..=hi {
            cnt += 1;
            if row_id % 500 != 0 {
                let v = (row_id % 25) - 5;
                non_null += 1;
                sum += v;
                min_v = Some(min_v.map_or(v, |m| m.min(v)));
                max_v = Some(max_v.map_or(v, |m| m.max(v)));
            }
        }
        (cnt, non_null, sum, min_v, max_v)
    };

    // Build PkValueBuckets for bal (col 2) & id (col 0)
    let full = db
        .query(
            "SELECT COUNT(*), COUNT(bal), SUM(bal), MIN(bal), MAX(bal) FROM pk_bkt_t;",
            &[],
        )
        .expect("full bal");
    let (fc, fn_, fs, fmin, fmax) = expected_stats(1, 40_000);
    assert_eq!(full[0].values[0], Value::Int8(fc));
    assert_eq!(full[0].values[1], Value::Int8(fn_));
    assert_eq!(full[0].values[2], Value::Int8(fs));
    assert_eq!(full[0].values[3], Value::Int8(fmin.unwrap()));
    assert_eq!(full[0].values[4], Value::Int8(fmax.unwrap()));

    let full_id = db
        .query("SELECT COUNT(*), SUM(id), MIN(id), MAX(id) FROM pk_bkt_t;", &[])
        .expect("full id");
    let full_id_sum: i64 = (1..=40_000_i64).sum();
    assert_eq!(
        full_id[0].values,
        vec![
            Value::Int8(40_000),
            Value::Int8(full_id_sum),
            Value::Int4(1),
            Value::Int4(40_000)
        ]
    );

    // Wide non-boundary-aligned BETWEEN across interior buckets + boundary slices + NULLs
    let wide = db
        .query(
            "SELECT COUNT(*), COUNT(bal), SUM(bal), MIN(bal), MAX(bal), AVG(bal) FROM pk_bkt_t WHERE id BETWEEN 2345 AND 37654;",
            &[],
        )
        .expect("wide range");
    let (wc, wn, ws, wmin, wmax) = expected_stats(2345, 37654);
    assert_eq!(wide[0].values[0], Value::Int8(wc));
    assert_eq!(wide[0].values[1], Value::Int8(wn));
    assert_eq!(wide[0].values[2], Value::Int8(ws));
    assert_eq!(wide[0].values[3], Value::Int8(wmin.unwrap()));
    assert_eq!(wide[0].values[4], Value::Int8(wmax.unwrap()));
    let avg_diff = match &wide[0].values[5] {
        Value::Float8(f) => (*f - (ws as f64 / wn as f64)).abs(),
        other => panic!("expected Float8 avg, got {other:?}"),
    };
    assert!(avg_diff < 1e-9);

    // Narrow single-bucket range (includes id=10000 where bal IS NULL)
    let narrow = db
        .query(
            "SELECT COUNT(*), COUNT(bal), SUM(bal) FROM pk_bkt_t WHERE id BETWEEN 9998 AND 10002;",
            &[],
        )
        .expect("narrow range");
    let (nc, nn, ns, _, _) = expected_stats(9998, 10002);
    assert_eq!(
        narrow[0].values,
        vec![Value::Int8(nc), Value::Int8(nn), Value::Int8(ns)]
    );

    // Strict > / < inequality bounds
    let strict = db
        .query(
            "SELECT COUNT(*), SUM(bal) FROM pk_bkt_t WHERE id > 1000 AND id < 39000;",
            &[],
        )
        .expect("strict range");
    let (sc, _, ss, _, _) = expected_stats(1001, 38999);
    assert_eq!(strict[0].values, vec![Value::Int8(sc), Value::Int8(ss)]);

    // Disjoint range -> empty
    let disjoint = db
        .query(
            "SELECT COUNT(*), SUM(bal), MIN(bal) FROM pk_bkt_t WHERE id BETWEEN 50000 AND 60000;",
            &[],
        )
        .expect("disjoint range");
    assert_eq!(disjoint[0].values, vec![Value::Int8(0), Value::Null, Value::Null]);

    // Aggregate on col 0 with filter on col 0
    let id_range = db
        .query(
            "SELECT COUNT(*), SUM(id), MIN(id), MAX(id) FROM pk_bkt_t WHERE id BETWEEN 2345 AND 37654;",
            &[],
        )
        .expect("id range");
    let id_sum: i64 = (2345..=37654_i64).sum();
    assert_eq!(
        id_range[0].values,
        vec![
            Value::Int8(37654 - 2345 + 1),
            Value::Int8(id_sum),
            Value::Int4(2345),
            Value::Int4(37654)
        ]
    );

    // Post-UPDATE / post-DELETE invalidation & branch isolation
    db.execute("UPDATE pk_bkt_t SET bal = bal + 1000 WHERE id = 5001;")
        .expect("update 5001");
    db.execute("DELETE FROM pk_bkt_t WHERE id = 5002;")
        .expect("delete 5002");
    let after_mut = db
        .query(
            "SELECT COUNT(*), SUM(bal) FROM pk_bkt_t WHERE id BETWEEN 2345 AND 37654;",
            &[],
        )
        .expect("after mut");
    let expected_sum_after = ws + 1000 - ((5002 % 25) - 5);
    assert_eq!(
        after_mut[0].values,
        vec![Value::Int8(wc - 1), Value::Int8(expected_sum_after)]
    );

    db.execute("CREATE BRANCH b_bkt FROM main;").expect("branch");
    db.execute("USE BRANCH b_bkt;").expect("use branch");
    db.execute("INSERT INTO pk_bkt_t VALUES (5005, 1, 500000);")
        .expect_err("duplicate pk");
    db.execute("UPDATE pk_bkt_t SET bal = bal + 2000 WHERE id = 5003;")
        .expect("branch update");
    let on_branch = db
        .query("SELECT SUM(bal) FROM pk_bkt_t WHERE id BETWEEN 2345 AND 37654;", &[])
        .expect("branch agg");
    assert_eq!(on_branch[0].values[0], Value::Int8(expected_sum_after + 2000));
    db.execute("USE BRANCH main;").expect("back to main");
    let on_main = db
        .query("SELECT SUM(bal) FROM pk_bkt_t WHERE id BETWEEN 2345 AND 37654;", &[])
        .expect("main agg intact");
    assert_eq!(on_main[0].values[0], Value::Int8(expected_sum_after));
}

async fn pgwire_copy_in(
    client: &tokio_postgres::Client,
    stmt: &str,
    payload: &str,
) -> std::result::Result<u64, tokio_postgres::Error> {
    use futures::SinkExt as _;

    let sink = client.copy_in(stmt).await?;
    let mut sink = std::pin::pin!(sink);
    sink.send(bytes::Bytes::copy_from_slice(payload.as_bytes())).await?;
    sink.finish().await
}

#[test]
fn track5_transactional_copy_from_stdin_fast_path() {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let dir = TempTestDir::new("track5_txn_copy");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.0.clone());
    cfg.storage.memory_only = false;
    cfg.storage.durable_commit = true;
    cfg.performance.result_cache_max_bytes = 0;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).expect("open db"));

    db.execute("CREATE TABLE copy_t (id INT NOT NULL, bal BIGINT NOT NULL, note TEXT);")
        .expect("create copy_t");
    db.execute("CREATE TABLE copy_check_t (id INT PRIMARY KEY, bal INT CHECK (bal >= 0));")
        .expect("create copy_check_t");
    db.execute("CREATE TABLE copy_pk_t (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .expect("create copy_pk_t");

    rt.block_on(async {
        let (port, srv_handle) = spawn_pg_server(Arc::clone(&db)).await;
        let (client, conn) = tokio_postgres::connect(
            &format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
            tokio_postgres::NoTls,
        )
        .await
        .expect("pgwire connect");
        let conn_handle = tokio::spawn(async move {
            let _ = conn.await;
        });

        // 1. BEGIN; TRUNCATE copy_t; COPY copy_t FROM STDIN; COMMIT;
        client.simple_query("BEGIN").await.unwrap();
        client.simple_query("TRUNCATE copy_t").await.unwrap();
        let copied = pgwire_copy_in(
            &client,
            "COPY copy_t FROM STDIN",
            "1\t100\talpha\n2\t200\tbeta\n3\t300\t\\N\n",
        )
        .await
        .expect("transactional COPY into freshly truncated table");
        assert_eq!(copied, 3);
        // Visible inside the uncommitted transaction too
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT COUNT(*) FROM copy_t").await.unwrap()),
            Some("3")
        );
        client.simple_query("COMMIT").await.unwrap();
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT SUM(bal) FROM copy_t").await.unwrap()),
            Some("600")
        );

        // 2. BEGIN; COPY copy_t FROM STDIN; ROLLBACK; -> 0 new rows survive
        client.simple_query("BEGIN").await.unwrap();
        let rolled_back_cnt = pgwire_copy_in(&client, "COPY copy_t FROM STDIN", "4\t400\tgamma\n5\t500\tdelta\n")
            .await
            .expect("COPY before ROLLBACK");
        assert_eq!(rolled_back_cnt, 2);
        client.simple_query("ROLLBACK").await.unwrap();
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT COUNT(*) FROM copy_t").await.unwrap()),
            Some("3")
        );

        // 3. BEGIN; COPY with bad type or CHECK violation -> atomic abort, 0 rows, 25P02 until ROLLBACK
        client.simple_query("BEGIN").await.unwrap();
        let bad_type = pgwire_copy_in(&client, "COPY copy_check_t FROM STDIN", "1\t10\n2\tnot_an_int\n")
            .await
            .unwrap_err();
        assert!(!bad_type.to_string().is_empty());
        let aborted = client.simple_query("SELECT 1").await.unwrap_err();
        assert_eq!(aborted.as_db_error().map(|d| d.code().code()), Some("25P02"));
        client.simple_query("ROLLBACK").await.unwrap();
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT COUNT(*) FROM copy_check_t").await.unwrap()),
            Some("0")
        );

        client.simple_query("BEGIN").await.unwrap();
        let bad_check = pgwire_copy_in(&client, "COPY copy_check_t FROM STDIN", "1\t10\n2\t-5\n")
            .await
            .unwrap_err();
        assert!(!bad_check.to_string().is_empty());
        let aborted = client.simple_query("SELECT 1").await.unwrap_err();
        assert_eq!(aborted.as_db_error().map(|d| d.code().code()), Some("25P02"));
        client.simple_query("ROLLBACK").await.unwrap();
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT COUNT(*) FROM copy_check_t").await.unwrap()),
            Some("0")
        );

        // 4. Duplicate PK within the same transactional COPY batch -> atomic failure + 25P02
        client.simple_query("BEGIN").await.unwrap();
        let dup_batch = pgwire_copy_in(&client, "COPY copy_pk_t FROM STDIN", "10\ta\n10\tb\n")
            .await
            .unwrap_err();
        assert_eq!(dup_batch.as_db_error().map(|d| d.code().code()), Some("23505"));
        let aborted = client.simple_query("SELECT 1").await.unwrap_err();
        assert_eq!(aborted.as_db_error().map(|d| d.code().code()), Some("25P02"));
        client.simple_query("ROLLBACK").await.unwrap();
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT COUNT(*) FROM copy_pk_t").await.unwrap()),
            Some("0")
        );

        // 5. BEGIN; INSERT (1); COPY conflict (1) -> fails with 23505, ROLLBACK leaves table clean
        client.simple_query("BEGIN").await.unwrap();
        client
            .simple_query("INSERT INTO copy_pk_t VALUES (1, 'orig')")
            .await
            .unwrap();
        let conflict = pgwire_copy_in(&client, "COPY copy_pk_t FROM STDIN", "1\tdup\n2\tok\n")
            .await
            .unwrap_err();
        assert_eq!(conflict.as_db_error().map(|d| d.code().code()), Some("23505"));
        let aborted = client.simple_query("SELECT 1").await.unwrap_err();
        assert_eq!(aborted.as_db_error().map(|d| d.code().code()), Some("25P02"));
        client.simple_query("ROLLBACK").await.unwrap();
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT COUNT(*) FROM copy_pk_t").await.unwrap()),
            Some("0")
        );

        // 6. Seed id=1, then BEGIN; DELETE id=1; COPY (1, 'reloaded'); COMMIT -> succeeds
        client
            .simple_query("INSERT INTO copy_pk_t VALUES (1, 'before')")
            .await
            .unwrap();
        client.simple_query("BEGIN").await.unwrap();
        client.simple_query("DELETE FROM copy_pk_t WHERE id = 1").await.unwrap();
        let reloaded = pgwire_copy_in(&client, "COPY copy_pk_t FROM STDIN", "1\treloaded\n2\tsecond\n")
            .await
            .expect("COPY re-inserting deleted PK in same txn");
        assert_eq!(reloaded, 2);
        client.simple_query("COMMIT").await.unwrap();
        assert_eq!(
            first_simple_scalar(
                &client
                    .simple_query("SELECT name FROM copy_pk_t WHERE id = 1")
                    .await
                    .unwrap()
            ),
            Some("reloaded")
        );
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT COUNT(*) FROM copy_pk_t").await.unwrap()),
            Some("2")
        );

        drop(client);
        let _ = conn_handle.await;
        srv_handle.abort();
        tokio::time::sleep(Duration::from_millis(40)).await;
    });
}

#[test]
fn track5_workload_profiles_wire_behavior() {
    use heliosdb_nano::config::ProfileConfig;

    for (tag, profile, exp_durable, exp_rc) in [
        ("read_heavy", ProfileConfig::ReadHeavy, "on", "on"),
        ("oltp", ProfileConfig::Oltp, "on", "off"),
    ] {
        let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
        let dir = TempTestDir::new(&format!("track5_prof_{tag}"));
        let mut cfg = Config::with_profile(profile);
        cfg.storage.path = Some(dir.0.clone());
        cfg.storage.memory_only = false;
        let db = Arc::new(EmbeddedDatabase::with_config(cfg).expect("open profiled db"));

        rt.block_on(async {
            let (port, srv_handle) = spawn_pg_server(Arc::clone(&db)).await;
            let (client, conn) = tokio_postgres::connect(
                &format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
                tokio_postgres::NoTls,
            )
            .await
            .expect("pgwire connect");
            let conn_handle = tokio::spawn(async move {
                let _ = conn.await;
            });

            assert_eq!(
                first_simple_scalar(&client.simple_query("SHOW durable_commit").await.unwrap()),
                Some(exp_durable),
                "profile {tag} durable_commit"
            );
            assert_eq!(
                first_simple_scalar(&client.simple_query("SHOW result_cache").await.unwrap()),
                Some(exp_rc),
                "profile {tag} result_cache"
            );

            drop(client);
            let _ = conn_handle.await;
            srv_handle.abort();
            tokio::time::sleep(Duration::from_millis(40)).await;
        });
    }
}
