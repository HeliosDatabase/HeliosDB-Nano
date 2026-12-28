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

async fn copy_and_assert_tag(
    client: &tokio_postgres::Client,
    copy_sql: &str,
    row: &str,
    commit_first: bool,
    query_sql: &str,
    expected: &str,
) {
    let cnt = pgwire_copy_in(client, copy_sql, row).await.expect("copy_in");
    assert_eq!(cnt, 1);
    if commit_first {
        client.simple_query("COMMIT").await.unwrap();
    }
    assert_eq!(
        first_simple_scalar(&client.simple_query(query_sql).await.unwrap()),
        Some(expected)
    );
}

fn open_pgwire_copy_db(path: std::path::PathBuf) -> Arc<EmbeddedDatabase> {
    let mut cfg = Config::default();
    cfg.storage.path = Some(path);
    cfg.storage.memory_only = false;
    cfg.storage.durable_commit = true;
    cfg.performance.result_cache_max_bytes = 0;
    Arc::new(EmbeddedDatabase::with_config(cfg).expect("open db"))
}

#[test]
fn track5_pgwire_copy_from_stdin_with_in_txn_triggers_and_binary_ddl() {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let dir = TempTestDir::new("track5_pgwire_copy_ddl");
    let db = open_pgwire_copy_db(dir.0.clone());

    for sql in [
        "CREATE TABLE t_copy (id INT PRIMARY KEY, tag TEXT);",
        "CREATE FUNCTION tr_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         BEGIN NEW.tag = 'from-trg'; RETURN NEW; END; $$",
        "CREATE FUNCTION tr_fn2() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         BEGIN NEW.tag = 'from-new-trg'; RETURN NEW; END; $$",
    ] {
        db.execute(sql).expect("setup copy trigger sql");
    }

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

        // Case 1: BEGIN; CREATE TRIGGER ...; COPY t_copy FROM STDIN; COMMIT;
        client.simple_query("BEGIN").await.unwrap();
        client
            .simple_query("CREATE TRIGGER tr_copy BEFORE INSERT ON t_copy FOR EACH ROW EXECUTE FUNCTION tr_fn()")
            .await
            .unwrap();
        copy_and_assert_tag(
            &client,
            "COPY t_copy (id, tag) FROM STDIN",
            "1\torig\n",
            true,
            "SELECT tag FROM t_copy WHERE id = 1",
            "from-trg",
        )
        .await;

        // Case 2: BEGIN; RENAME + CREATE + CREATE TRIGGER + COPY; COMMIT;
        client.simple_query("BEGIN").await.unwrap();
        client
            .simple_query("ALTER TABLE t_copy RENAME TO t_copy_old")
            .await
            .unwrap();
        client
            .simple_query("CREATE TABLE t_copy (id INT PRIMARY KEY, tag TEXT)")
            .await
            .unwrap();
        client
            .simple_query("CREATE TRIGGER tr_new BEFORE INSERT ON t_copy FOR EACH ROW EXECUTE FUNCTION tr_fn2()")
            .await
            .unwrap();
        copy_and_assert_tag(
            &client,
            "COPY t_copy (id, tag) FROM STDIN",
            "2\torig\n",
            true,
            "SELECT tag FROM t_copy WHERE id = 2",
            "from-new-trg",
        )
        .await;
        copy_and_assert_tag(
            &client,
            "COPY t_copy_old (id, tag) FROM STDIN",
            "20\torig\n",
            false,
            "SELECT tag FROM t_copy_old WHERE id = 20",
            "from-trg",
        )
        .await;

        // Case 3: BEGIN; DROP TRIGGER + COPY; SELECT -> 'orig'; ROLLBACK; subsequent COPY still fires trigger
        client.simple_query("BEGIN").await.unwrap();
        client.simple_query("DROP TRIGGER tr_new ON t_copy").await.unwrap();
        copy_and_assert_tag(
            &client,
            "COPY t_copy (id, tag) FROM STDIN",
            "3\torig\n",
            false,
            "SELECT tag FROM t_copy WHERE id = 3",
            "orig",
        )
        .await;
        client.simple_query("ROLLBACK").await.unwrap();
        copy_and_assert_tag(
            &client,
            "COPY t_copy (id, tag) FROM STDIN",
            "4\torig\n",
            false,
            "SELECT tag FROM t_copy WHERE id = 4",
            "from-new-trg",
        )
        .await;

        drop(client);
        let _ = conn_handle.await;
        srv_handle.abort();
        tokio::time::sleep(Duration::from_millis(40)).await;
    });
}

#[test]
fn track5_pgwire_binary_copy_from_stdin_in_txn_create_table() {
    use futures::SinkExt as _;

    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let dir = TempTestDir::new("track5_pgwire_bin_copy_ddl");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.0.clone());
    cfg.storage.memory_only = false;
    cfg.storage.durable_commit = true;
    cfg.performance.result_cache_max_bytes = 0;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).expect("open db"));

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

        client.simple_query("BEGIN").await.unwrap();
        client
            .simple_query("CREATE TABLE t_bin (id INT PRIMARY KEY, v TEXT)")
            .await
            .unwrap();
        let mut bin_payload = Vec::new();
        bin_payload.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
        bin_payload.extend_from_slice(&0i32.to_be_bytes());
        bin_payload.extend_from_slice(&0i32.to_be_bytes());
        bin_payload.extend_from_slice(&2i16.to_be_bytes());
        bin_payload.extend_from_slice(&4i32.to_be_bytes());
        bin_payload.extend_from_slice(&7i32.to_be_bytes());
        bin_payload.extend_from_slice(&6i32.to_be_bytes());
        bin_payload.extend_from_slice(b"bin-ok");
        bin_payload.extend_from_slice(&(-1i16).to_be_bytes());
        let sink = client
            .copy_in("COPY t_bin FROM STDIN WITH (FORMAT binary)")
            .await
            .expect("binary copy_in on in-txn table");
        let mut sink = std::pin::pin!(sink);
        sink.send(bytes::Bytes::from(bin_payload)).await.unwrap();
        let bin_cnt = sink.finish().await.expect("binary copy finish");
        assert_eq!(bin_cnt, 1);
        client.simple_query("COMMIT").await.unwrap();
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT v FROM t_bin WHERE id = 7").await.unwrap()),
            Some("bin-ok")
        );

        drop(client);
        let _ = conn_handle.await;
        srv_handle.abort();
        tokio::time::sleep(Duration::from_millis(40)).await;
    });
}

async fn pgwire_binary_copy_int_row(
    client: &tokio_postgres::Client,
    copy_sql: &str,
    val: i32,
) -> std::result::Result<u64, tokio_postgres::Error> {
    use futures::SinkExt as _;

    let mut payload = Vec::new();
    payload.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    payload.extend_from_slice(&0i32.to_be_bytes());
    payload.extend_from_slice(&0i32.to_be_bytes());
    payload.extend_from_slice(&1i16.to_be_bytes());
    payload.extend_from_slice(&4i32.to_be_bytes());
    payload.extend_from_slice(&val.to_be_bytes());
    payload.extend_from_slice(&(-1i16).to_be_bytes());
    let sink = client.copy_in(copy_sql).await?;
    let mut sink = std::pin::pin!(sink);
    sink.send(bytes::Bytes::from(payload)).await?;
    sink.finish().await
}

#[test]
fn track5_pgwire_copy_from_stdin_schema_qualified_ddl_and_trigger() {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let dir = TempTestDir::new("track5_pgwire_copy_schema");
    let db = open_pgwire_copy_db(dir.0.clone());

    for sql in [
        "CREATE SCHEMA s1;",
        "CREATE TABLE public.p_tbl (id INT PRIMARY KEY, v TEXT);",
        "CREATE TABLE s1.p_tbl (id INT PRIMARY KEY, v TEXT);",
        "CREATE FUNCTION s1_tr_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         BEGIN NEW.v = 'trg-' || NEW.v; RETURN NEW; END; $$",
    ] {
        db.execute(sql).expect("setup schema copy sql");
    }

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

        // (a) DDL transaction forcing generic fallback must preserve s1 schema.
        client.simple_query("BEGIN").await.unwrap();
        client
            .simple_query("ALTER TABLE s1.p_tbl ADD COLUMN extra TEXT")
            .await
            .unwrap();
        assert_eq!(
            pgwire_copy_in(&client, "COPY s1.p_tbl (id, v) FROM STDIN", "1\thello\n")
                .await
                .expect("ddl-txn copy into s1.p_tbl"),
            1
        );
        client.simple_query("COMMIT").await.unwrap();
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT count(*) FROM public.p_tbl").await.unwrap()),
            Some("0")
        );
        assert_eq!(
            first_simple_scalar(
                &client
                    .simple_query("SELECT v FROM s1.p_tbl WHERE id = 1")
                    .await
                    .unwrap()
            ),
            Some("hello")
        );

        // (b) Trigger table COPY on s1.p_tbl must target s1.p_tbl and fire its trigger.
        client
            .simple_query("CREATE TRIGGER tr_s1 BEFORE INSERT ON s1.p_tbl FOR EACH ROW EXECUTE FUNCTION s1_tr_fn()")
            .await
            .unwrap();
        assert_eq!(
            pgwire_copy_in(&client, "COPY s1.p_tbl (id, v) FROM STDIN", "2\tworld\n")
                .await
                .expect("trigger copy into s1.p_tbl"),
            1
        );
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT count(*) FROM public.p_tbl").await.unwrap()),
            Some("0")
        );
        assert_eq!(
            first_simple_scalar(
                &client
                    .simple_query("SELECT v FROM s1.p_tbl WHERE id = 2")
                    .await
                    .unwrap()
            ),
            Some("trg-world")
        );

        drop(client);
        let _ = conn_handle.await;
        srv_handle.abort();
        tokio::time::sleep(Duration::from_millis(40)).await;
    });
}

#[test]
fn track5_pgwire_copy_from_stdin_temp_binary_shadowing_and_search_path() {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let dir = TempTestDir::new("track5_pgwire_copy_temp_sp");
    let db = open_pgwire_copy_db(dir.0.clone());

    for sql in [
        "CREATE SCHEMA s2;",
        "CREATE TABLE public.shad_t (id INT PRIMARY KEY);",
        "CREATE TABLE public.sp_t (id INT PRIMARY KEY);",
        "CREATE TABLE s2.sp_t (id INT PRIMARY KEY);",
    ] {
        db.execute(sql).expect("setup temp/search_path copy sql");
    }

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

        // (c) Binary COPY into a TEMP table.
        client.simple_query("CREATE TEMP TABLE tmp_bin (id INT)").await.unwrap();
        let bin_rows = pgwire_binary_copy_int_row(&client, "COPY tmp_bin FROM STDIN (FORMAT binary)", 42)
            .await
            .expect("binary copy into temp table");
        assert_eq!(bin_rows, 1);
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT id FROM tmp_bin").await.unwrap()),
            Some("42")
        );

        // (d) Text COPY into a TEMP table shadowing public.shad_t.
        client
            .simple_query("CREATE TEMP TABLE shad_t (id INT PRIMARY KEY)")
            .await
            .unwrap();
        assert_eq!(
            pgwire_copy_in(&client, "COPY shad_t FROM STDIN", "10\n")
                .await
                .expect("text copy into temp shadowing table"),
            1
        );
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT count(*) FROM public.shad_t").await.unwrap()),
            Some("0")
        );
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT id FROM shad_t").await.unwrap()),
            Some("10")
        );

        // (e) Text COPY honoring session search_path.
        client.simple_query("SET search_path TO s2").await.unwrap();
        assert_eq!(
            pgwire_copy_in(&client, "COPY sp_t FROM STDIN", "77\n")
                .await
                .expect("text copy honoring search_path"),
            1
        );
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT count(*) FROM public.sp_t").await.unwrap()),
            Some("0")
        );
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT id FROM s2.sp_t").await.unwrap()),
            Some("77")
        );

        drop(client);
        let _ = conn_handle.await;
        srv_handle.abort();
        tokio::time::sleep(Duration::from_millis(40)).await;
    });
}

async fn pgwire_copy_out_str(
    client: &tokio_postgres::Client,
    stmt: &str,
) -> std::result::Result<String, tokio_postgres::Error> {
    use futures::StreamExt as _;

    let stream = client.copy_out(stmt).await?;
    let mut stream = std::pin::pin!(stream);
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        out.extend_from_slice(&chunk?);
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

async fn pgwire_binary_copy_int_text_row(
    client: &tokio_postgres::Client,
    copy_sql: &str,
    id: i32,
    val: &str,
) -> std::result::Result<u64, tokio_postgres::Error> {
    use futures::SinkExt as _;

    let mut payload = Vec::new();
    payload.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    payload.extend_from_slice(&0i32.to_be_bytes());
    payload.extend_from_slice(&0i32.to_be_bytes());
    payload.extend_from_slice(&2i16.to_be_bytes());
    payload.extend_from_slice(&4i32.to_be_bytes());
    payload.extend_from_slice(&id.to_be_bytes());
    let val_bytes = val.as_bytes();
    payload.extend_from_slice(&(i32::try_from(val_bytes.len()).expect("len")).to_be_bytes());
    payload.extend_from_slice(val_bytes);
    payload.extend_from_slice(&(-1i16).to_be_bytes());
    let sink = client.copy_in(copy_sql).await?;
    let mut sink = std::pin::pin!(sink);
    sink.send(bytes::Bytes::from(payload)).await?;
    sink.finish().await
}

async fn connect_pgwire_copy_client(port: u16) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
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
}

#[test]
fn track5_pgwire_copy_quoted_public_and_pg_temp_isolation() {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let dir = TempTestDir::new("track5_pgwire_copy_quoted_schemas");
    let db = open_pgwire_copy_db(dir.0.clone());
    for sql in [
        "CREATE SCHEMA \"Public\";",
        "CREATE SCHEMA \"PG_TEMP\";",
        "CREATE TABLE public.q_tbl (id INT PRIMARY KEY, v TEXT);",
        "CREATE TABLE \"Public\".q_tbl (id INT PRIMARY KEY, v TEXT);",
        "CREATE TABLE \"PG_TEMP\".qt (id INT PRIMARY KEY, v TEXT);",
    ] {
        db.execute(sql).expect("setup quoted schema copy sql");
    }

    rt.block_on(async {
        let (port, srv_handle) = spawn_pg_server(Arc::clone(&db)).await;
        let (client, conn_handle) = connect_pgwire_copy_client(port).await;

        assert_eq!(
            pgwire_copy_in(&client, "COPY \"Public\".q_tbl FROM STDIN", "1\tquoted-txt\n")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            pgwire_binary_copy_int_text_row(
                &client,
                "COPY \"Public\".q_tbl FROM STDIN (FORMAT binary)",
                2,
                "quoted-bin"
            )
            .await
            .unwrap(),
            1
        );
        client.simple_query("BEGIN").await.unwrap();
        client
            .simple_query("ALTER TABLE \"Public\".q_tbl ADD COLUMN extra TEXT")
            .await
            .unwrap();
        assert_eq!(
            pgwire_copy_in(&client, "COPY \"Public\".q_tbl (id, v) FROM STDIN", "3\tquoted-ddl\n")
                .await
                .unwrap(),
            1
        );
        client.simple_query("COMMIT").await.unwrap();
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT count(*) FROM public.q_tbl").await.unwrap()),
            Some("0")
        );
        let pub_out = pgwire_copy_out_str(&client, "COPY \"Public\".q_tbl (id, v) TO STDOUT")
            .await
            .unwrap();
        assert!(
            pub_out.contains("1\tquoted-txt") && pub_out.contains("2\tquoted-bin") && pub_out.contains("3\tquoted-ddl")
        );

        client
            .simple_query("CREATE TEMP TABLE qt (id INT PRIMARY KEY, v TEXT)")
            .await
            .unwrap();
        assert_eq!(
            pgwire_copy_in(&client, "COPY \"PG_TEMP\".qt FROM STDIN", "10\tlit-pgtemp\n")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            pgwire_binary_copy_int_text_row(&client, "COPY \"PG_TEMP\".qt FROM STDIN (FORMAT binary)", 11, "lit-bin")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            pgwire_copy_in(&client, "COPY pg_temp.qt FROM STDIN", "20\tsess-temp\n")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT count(*) FROM pg_temp.qt").await.unwrap()),
            Some("1")
        );
        let pg_temp_out = pgwire_copy_out_str(&client, "COPY \"PG_TEMP\".qt TO STDOUT")
            .await
            .unwrap();
        assert!(
            !pg_temp_out.contains("sess-temp")
                && pg_temp_out.contains("10\tlit-pgtemp")
                && pg_temp_out.contains("11\tlit-bin")
        );

        drop(client);
        let _ = conn_handle.await;
        srv_handle.abort();
        tokio::time::sleep(Duration::from_millis(40)).await;
    });
}

async fn assert_pgwire_copy_err_code(port: u16, stmt: &str, binary: bool, expected_code: &str) {
    let (err_client, err_conn_handle) = connect_pgwire_copy_client(port).await;
    let err = if binary {
        pgwire_binary_copy_int_row(&err_client, stmt, 5).await.unwrap_err()
    } else {
        pgwire_copy_in(&err_client, stmt, "5\n").await.unwrap_err()
    };
    assert_eq!(
        err.as_db_error().map(|d| d.code().code()),
        Some(expected_code),
        "err={err:?}"
    );
    drop(err_client);
    let _ = err_conn_handle.await;
}

#[test]
fn track5_pgwire_copy_unquoted_case_and_quoted_special_columns() {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let dir = TempTestDir::new("track5_pgwire_copy_ident_case");
    let db = open_pgwire_copy_db(dir.0.clone());
    for sql in [
        "CREATE SCHEMA s1;",
        "CREATE TABLE s1.p_tbl (id INT PRIMARY KEY, v TEXT);",
        "CREATE SCHEMA \"s\"\"1\";",
        "CREATE TABLE \"s\"\"1\".\"p\"\"tbl\" (\"id\"\"col\" INT PRIMARY KEY, \"v,col)x\" TEXT);",
        "CREATE TABLE c_case (\"id\" INT, \"ID\" INT, \"Mixed\" INT);",
    ] {
        db.execute(sql).expect("setup ident case copy sql");
    }

    rt.block_on(async {
        let (port, srv_handle) = spawn_pg_server(Arc::clone(&db)).await;
        let (client, conn_handle) = connect_pgwire_copy_client(port).await;

        assert_eq!(
            pgwire_copy_in(&client, "COPY S1.P_Tbl (ID, V) FROM STDIN", "1\tlower-txt\n")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            pgwire_binary_copy_int_text_row(
                &client,
                "COPY S1.P_Tbl (ID, V) FROM STDIN (FORMAT binary)",
                2,
                "lower-bin"
            )
            .await
            .unwrap(),
            1
        );
        let s1_out = pgwire_copy_out_str(&client, "COPY S1.P_Tbl (ID, V) TO STDOUT")
            .await
            .unwrap();
        assert!(s1_out.contains("1\tlower-txt") && s1_out.contains("2\tlower-bin"));

        let q_stmt = "COPY \"s\"\"1\".\"p\"\"tbl\" (\"id\"\"col\", \"v,col)x\") FROM STDIN";
        assert_eq!(pgwire_copy_in(&client, q_stmt, "7\tspec-txt\n").await.unwrap(), 1);
        let q_bin = "COPY \"s\"\"1\".\"p\"\"tbl\" (\"id\"\"col\", \"v,col)x\") FROM STDIN (FORMAT binary)";
        assert_eq!(
            pgwire_binary_copy_int_text_row(&client, q_bin, 8, "spec-bin")
                .await
                .unwrap(),
            1
        );
        let q_out = pgwire_copy_out_str(
            &client,
            "COPY \"s\"\"1\".\"p\"\"tbl\" (\"id\"\"col\", \"v,col)x\") TO STDOUT WITH (FORMAT csv, HEADER true)",
        )
        .await
        .unwrap();
        assert!(
            q_out.contains("\"id\"\"col\",\"v,col)x\"") && q_out.contains("7,spec-txt") && q_out.contains("8,spec-bin")
        );

        assert_eq!(
            pgwire_binary_copy_int_row(&client, "COPY c_case (\"ID\") FROM STDIN (FORMAT binary)", 99)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT \"ID\" FROM c_case").await.unwrap()),
            Some("99")
        );
        assert_eq!(
            first_simple_scalar(
                &client
                    .simple_query("SELECT COALESCE(\"id\", -1) FROM c_case")
                    .await
                    .unwrap()
            ),
            Some("-1")
        );
        assert_eq!(
            first_simple_scalar(&client.simple_query("SELECT COUNT(*) FROM c_case").await.unwrap()),
            Some("1")
        );

        assert_pgwire_copy_err_code(port, "COPY c_case (mixed) FROM STDIN (FORMAT binary)", true, "42703").await;
        assert_pgwire_copy_err_code(port, "COPY c_case (mixed) FROM STDIN", false, "42703").await;

        drop(client);
        let _ = conn_handle.await;
        srv_handle.abort();
        tokio::time::sleep(Duration::from_millis(40)).await;
    });
}

#[test]
fn track5_pgwire_result_cache_isolates_temp_tables() {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let dir = TempTestDir::new("track5_pgwire_rc_temp");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.0.clone());
    cfg.storage.memory_only = false;
    cfg.storage.durable_commit = true;
    cfg.performance.result_cache_max_bytes = 16 * 1024 * 1024;
    cfg.performance.result_cache_max_entry_bytes = 1024 * 1024;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).expect("open rc db"));

    db.execute("CREATE TABLE rc_t (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO rc_t VALUES (1, 100)").unwrap();

    rt.block_on(async {
        let (port, srv_handle) = spawn_pg_server(Arc::clone(&db)).await;
        let (c1, h1) = connect_pgwire_copy_client(port).await;
        let (c2, h2) = connect_pgwire_copy_client(port).await;

        let q = "SELECT v FROM rc_t ORDER BY id";
        assert_eq!(first_simple_scalar(&c1.simple_query(q).await.unwrap()), Some("100"));
        assert_eq!(first_simple_scalar(&c1.simple_query(q).await.unwrap()), Some("100"));

        c2.simple_query("CREATE TEMP TABLE rc_t (id INT PRIMARY KEY, v INT)")
            .await
            .unwrap();
        c2.simple_query("INSERT INTO rc_t VALUES (1, 777)").await.unwrap();
        assert_eq!(
            first_simple_scalar(&c2.simple_query(q).await.unwrap()),
            Some("777"),
            "temp-table owning session must not read public.rc_t from result cache"
        );
        assert_eq!(
            first_simple_scalar(&c1.simple_query(q).await.unwrap()),
            Some("100"),
            "clean session must still observe public.rc_t"
        );

        drop(c1);
        drop(c2);
        let _ = h1.await;
        let _ = h2.await;
        srv_handle.abort();
        tokio::time::sleep(Duration::from_millis(40)).await;
    });
}

fn pg_frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&(i32::try_from(body.len() + 4).unwrap()).to_be_bytes());
    out.extend_from_slice(body);
    out
}

async fn read_until_ready(stream: &mut tokio::net::TcpStream) -> Vec<(u8, Vec<u8>)> {
    use tokio::io::AsyncReadExt as _;

    let mut msgs = Vec::new();
    loop {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).await.unwrap();
        let tag = hdr[0];
        let len = usize::try_from(u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]])).unwrap();
        let mut body = vec![0u8; len - 4];
        stream.read_exact(&mut body).await.unwrap();
        msgs.push((tag, body));
        if tag == b'Z' {
            break;
        }
    }
    msgs
}

async fn verify_track6_extended_and_savepoint(client: &tokio_postgres::Client) {
    // Warm shared plan cache for both tables before any DDL transaction.
    let warm1 = client.query_one("SELECT * FROM ext_ddl", &[]).await.unwrap();
    assert_eq!(warm1.get::<_, i32>(1), 10);
    let pre_stmt = client.prepare("SELECT * FROM ext_ddl2").await.unwrap();
    let warm2 = client.query_one(&pre_stmt, &[]).await.unwrap();
    assert_eq!(warm2.get::<_, i32>(1), 20);

    // 1. Fresh Extended Query inside BEGIN; DROP+CREATE with width change (2->3 cols) & param + RETURNING.
    client.simple_query("BEGIN").await.unwrap();
    client.simple_query("DROP TABLE ext_ddl").await.unwrap();
    client
        .simple_query("CREATE TABLE ext_ddl (id INT PRIMARY KEY, label TEXT, extra INT)")
        .await
        .unwrap();
    let ins_ret = client
        .query_one(
            "INSERT INTO ext_ddl VALUES ($1, $2, $3) RETURNING *",
            &[&1i32, &"hello", &42i32],
        )
        .await
        .expect("parameterized INSERT ... RETURNING * on in-txn table");
    assert_eq!(ins_ret.get::<_, i32>(0), 1);
    assert_eq!(ins_ret.get::<_, &str>(1), "hello");
    assert_eq!(ins_ret.get::<_, i32>(2), 42);
    let sel_rows = client
        .query("SELECT * FROM ext_ddl WHERE label = $1", &[&"hello"])
        .await
        .expect("fresh extended query after in-txn width change must succeed");
    assert_eq!(sel_rows.len(), 1);
    assert_eq!(sel_rows[0].get::<_, i32>(2), 42);
    client.simple_query("ROLLBACK").await.unwrap();

    // 2. Pre-prepared same-width INT->TEXT before BEGIN; DROP+CREATE must refuse with 0A000 (not 22P03).
    client.simple_query("BEGIN").await.unwrap();
    client.simple_query("DROP TABLE ext_ddl2").await.unwrap();
    client
        .simple_query("CREATE TABLE ext_ddl2 (id INT PRIMARY KEY, label TEXT)")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO ext_ddl2 VALUES (1, 'hello')")
        .await
        .unwrap();
    let pre_err = client
        .query(&pre_stmt, &[])
        .await
        .expect_err("pre-prepared INT->TEXT must fail with 0A000 after DROP+CREATE");
    assert_eq!(
        pre_err.as_db_error().map(|d| d.code().code()),
        Some("0A000"),
        "expected 0A000, got {pre_err:?}"
    );
    client.simple_query("ROLLBACK").await.unwrap();

    // 3. Same-width INT->TEXT in fresh extended query (after ROLLBACK, no pre-prepare).
    client.simple_query("BEGIN").await.unwrap();
    client.simple_query("DROP TABLE ext_ddl2").await.unwrap();
    client
        .simple_query("CREATE TABLE ext_ddl2 (id INT PRIMARY KEY, label TEXT)")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO ext_ddl2 VALUES (1, 'world')")
        .await
        .unwrap();
    let fresh_2 = client
        .query_one("SELECT * FROM ext_ddl2", &[])
        .await
        .expect("fresh extended query on same-width INT->TEXT must succeed");
    assert_eq!(fresh_2.get::<_, &str>(1), "world");
    client.simple_query("ROLLBACK").await.unwrap();

    // 4. SAVEPOINT + CREATE + Parse/Describe + ROLLBACK TO + CREATE (same len=1, diff revision) must refuse 0A000.
    client.simple_query("BEGIN").await.unwrap();
    client.simple_query("SAVEPOINT s1").await.unwrap();
    client
        .simple_query("CREATE TABLE t_sp (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    let sp_stmt = client.prepare("SELECT * FROM t_sp").await.unwrap();
    client.simple_query("ROLLBACK TO SAVEPOINT s1").await.unwrap();
    client
        .simple_query("CREATE TABLE t_sp (id INT PRIMARY KEY, label TEXT)")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO t_sp VALUES (1, 'rev2')")
        .await
        .unwrap();
    let sp_err = client
        .query(&sp_stmt, &[])
        .await
        .expect_err("SAVEPOINT+ROLLBACK TO+CREATE must detect DDL revision bump and return 0A000");
    assert_eq!(
        sp_err.as_db_error().map(|d| d.code().code()),
        Some("0A000"),
        "expected 0A000, got {sp_err:?}"
    );
    client.simple_query("ROLLBACK").await.unwrap();
}

async fn verify_track6_merge_returning(client: &tokio_postgres::Client) {
    // 5. MERGE INTO ... RETURNING * inside DDL txn over PGWire simple query.
    client.simple_query("BEGIN").await.unwrap();
    client
        .simple_query("ALTER TABLE m_tgt ADD COLUMN extra INT")
        .await
        .unwrap();
    let m_msgs = client
        .simple_query(
            "MERGE INTO m_tgt USING m_src ON m_tgt.id = m_src.id \
             WHEN MATCHED THEN UPDATE SET v = m_src.v, extra = 77 RETURNING *",
        )
        .await
        .expect("MERGE RETURNING * inside DDL txn must see new column");
    let mut saw_extra = false;
    for msg in m_msgs {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
            assert_eq!(row.len(), 5);
            assert_eq!(row.get(4), Some("77"));
            saw_extra = true;
        }
    }
    assert!(saw_extra, "expected MERGE RETURNING row");
    client.simple_query("ROLLBACK").await.unwrap();
}

async fn verify_track6_undescribed_parse(port: u16) {
    use tokio::io::AsyncWriteExt as _;

    // 6. Raw PGWire Parse (without Describe) -> BEGIN; DROP+CREATE (INT->TEXT); -> Bind+Execute adopts fresh schema.
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut startup_body = Vec::new();
    startup_body.extend_from_slice(&196_608_i32.to_be_bytes());
    startup_body.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
    let mut startup = Vec::new();
    startup.extend_from_slice(&(i32::try_from(startup_body.len() + 4).unwrap()).to_be_bytes());
    startup.extend_from_slice(&startup_body);
    stream.write_all(&startup).await.unwrap();
    let _ = read_until_ready(&mut stream).await;

    let mut parse_body = Vec::new();
    parse_body.extend_from_slice(b"s_undesc\0SELECT * FROM ext_pre\0");
    parse_body.extend_from_slice(&0i16.to_be_bytes());
    let mut wire_buf = pg_frame(b'P', &parse_body);
    wire_buf.extend_from_slice(&pg_frame(b'S', &[]));
    stream.write_all(&wire_buf).await.unwrap();
    let msgs = read_until_ready(&mut stream).await;
    assert!(msgs.iter().any(|(t, _)| *t == b'1'), "expected ParseComplete");

    for sql in [
        "BEGIN",
        "DROP TABLE ext_pre",
        "CREATE TABLE ext_pre (id INT PRIMARY KEY, label TEXT)",
        "INSERT INTO ext_pre VALUES (1, 'adopted')",
    ] {
        let mut q = sql.as_bytes().to_vec();
        q.push(0);
        stream.write_all(&pg_frame(b'Q', &q)).await.unwrap();
        let q_msgs = read_until_ready(&mut stream).await;
        assert!(
            !q_msgs.iter().any(|(t, _)| *t == b'E'),
            "DDL `{sql}` failed: {q_msgs:?}"
        );
    }

    let mut bind_body = Vec::new();
    bind_body.extend_from_slice(b"\0s_undesc\0");
    bind_body.extend_from_slice(&0i16.to_be_bytes());
    bind_body.extend_from_slice(&0i16.to_be_bytes());
    bind_body.extend_from_slice(&0i16.to_be_bytes());
    let mut exec_body = Vec::new();
    exec_body.push(0);
    exec_body.extend_from_slice(&0i32.to_be_bytes());
    let mut run_buf = pg_frame(b'B', &bind_body);
    run_buf.extend_from_slice(&pg_frame(b'E', &exec_body));
    run_buf.extend_from_slice(&pg_frame(b'S', &[]));
    stream.write_all(&run_buf).await.unwrap();
    let run_msgs = read_until_ready(&mut stream).await;
    assert!(
        !run_msgs.iter().any(|(t, _)| *t == b'E'),
        "undescribed pre-parsed query must adopt fresh TEXT schema cleanly: {run_msgs:?}"
    );
    let data_row = run_msgs.iter().find(|(t, _)| *t == b'D').expect("expected DataRow");
    assert!(String::from_utf8_lossy(&data_row.1).contains("adopted"));
    stream.write_all(&pg_frame(b'X', &[])).await.unwrap();
}

#[test]
fn track6_pgwire_extended_query_ddl_journal_and_merge_returning() {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let dir = TempTestDir::new("track6_pgwire_ext_ddl");
    let db = open_pgwire_copy_db(dir.0.clone());

    for sql in [
        "CREATE TABLE ext_ddl (id INT PRIMARY KEY, v INT);",
        "INSERT INTO ext_ddl VALUES (1, 10);",
        "CREATE TABLE ext_ddl2 (id INT PRIMARY KEY, v INT);",
        "INSERT INTO ext_ddl2 VALUES (1, 20);",
        "CREATE TABLE ext_pre (id INT PRIMARY KEY, v INT);",
        "INSERT INTO ext_pre VALUES (1, 30);",
        "CREATE TABLE m_tgt (id INT PRIMARY KEY, v INT);",
        "CREATE TABLE m_src (id INT PRIMARY KEY, v INT);",
        "INSERT INTO m_tgt VALUES (1, 10);",
        "INSERT INTO m_src VALUES (1, 99);",
    ] {
        db.execute(sql).unwrap();
    }

    rt.block_on(async {
        let (port, srv_handle) = spawn_pg_server(Arc::clone(&db)).await;
        let (client, conn_handle) = connect_pgwire_copy_client(port).await;
        verify_track6_extended_and_savepoint(&client).await;
        verify_track6_merge_returning(&client).await;
        drop(client);
        let _ = conn_handle.await;
        verify_track6_undescribed_parse(port).await;
        srv_handle.abort();
        tokio::time::sleep(Duration::from_millis(40)).await;
    });
}
