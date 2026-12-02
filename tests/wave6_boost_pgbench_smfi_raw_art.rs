#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

//! Integration & correctness suite for Wave 6 performance & storage boosts:
//! 1. `READ COMMITTED` Read-after-Write `O(1)` own-write overlay & foreign-only
//!    index removal census (including secondary-indexed column updates).
//! 2. Concurrent multi-statement TPC-B (`pgbench`) balance conservation under
//!    in-transaction fast PK `UPDATE` and `SELECT`.
//! 3. Zero-allocation lazy Reverse ART cursor (`DESC` Top-K, nullable `NULLS FIRST`/`LAST`,
//!    and >10-byte shared-prefix keys across `Node4`/`Node16`/`Node48`/`Node256`).
//! 4. Self-Maintaining Implicit Storage Accelerator (SMFI 2.0): Bloom short-circuits,
//!    1,024-row micro-block ZoneMap pruning, adaptive unindexed point micro-indexes,
//!    `DenseIntColumnCache` Range-TopK (`M5`) with live mutation consistency, `pg_stat_smfi`,
//!    and `EXPLAIN STORAGE` ZoneMap reporting.
//! 5. PL/pgSQL register-slot scalar loop VM (`WHILE`, `FOR .. REVERSE .. BY`, `IF`/`ELSIF`,
//!    labeled `EXIT`/`CONTINUE`, `22003` overflow + `EXCEPTION` variable state preservation).
//! 6. Differential verification against live PostgreSQL 18.4 (`127.0.0.1:25433` when online).

use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use tempfile::TempDir;

async fn serve_pg(db: Arc<EmbeddedDatabase>) -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local_addr");
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(addr).with_max_connections(64), db).expect("PgServer");
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    addr.port()
}

#[test]
fn read_after_write_rc_own_write_and_secondary_index_isolation() {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());

    db.execute(
        "CREATE TABLE raw_bench (
            id INT PRIMARY KEY,
            k INT NOT NULL,
            score INT,
            pad TEXT
        )",
    )
    .unwrap();
    db.execute("CREATE INDEX idx_raw_k ON raw_bench(k)").unwrap();
    db.execute("CREATE INDEX idx_raw_score ON raw_bench(score)").unwrap();

    let mut batch = Vec::with_capacity(500);
    for i in 1..=2_000_i32 {
        batch.push(vec![
            Value::Int4(i),
            Value::Int4(i * 10),
            Value::Int4(i * 100),
            Value::String("payload-padding-0123456789abcdef".to_string()),
        ]);
        if batch.len() == 500 {
            db.execute_many_params("INSERT INTO raw_bench VALUES ($1, $2, $3, $4)", &batch)
                .unwrap();
            batch.clear();
        }
    }

    // 1. Embedded READ COMMITTED Read-after-Write on BOTH non-indexed and secondary-indexed columns.
    db.execute("BEGIN").unwrap();
    db.execute_params(
        "UPDATE raw_bench SET score = score + $1 WHERE id = $2",
        &[Value::Int4(7), Value::Int4(42)],
    )
    .unwrap();
    let r1 = db
        .query_params("SELECT score FROM raw_bench WHERE id = $1", &[Value::Int4(42)])
        .unwrap();
    assert_eq!(r1.len(), 1);
    assert_eq!(r1[0].values[0], Value::Int4(4207));

    // Secondary-index lookup on the newly updated value inside the same RC transaction!
    let r2 = db
        .query_params("SELECT id FROM raw_bench WHERE score = $1", &[Value::Int4(4207)])
        .unwrap();
    assert_eq!(r2.len(), 1);
    assert_eq!(r2[0].values[0], Value::Int4(42));

    // Old secondary-index value must no longer match row 42 inside `txn`.
    let r_old = db
        .query_params("SELECT id FROM raw_bench WHERE score = $1", &[Value::Int4(4200)])
        .unwrap();
    assert!(r_old.is_empty());

    // Own delete must immediately hide row from PK point lookup.
    db.execute_params("DELETE FROM raw_bench WHERE id = $1", &[Value::Int4(43)])
        .unwrap();
    let r_del = db
        .query_params("SELECT score FROM raw_bench WHERE id = $1", &[Value::Int4(43)])
        .unwrap();
    assert!(r_del.is_empty());

    db.execute("ROLLBACK").unwrap();

    // After ROLLBACK, both rows must reflect original committed state.
    let after_rb_42 = db
        .query_params("SELECT score FROM raw_bench WHERE id = $1", &[Value::Int4(42)])
        .unwrap();
    assert_eq!(after_rb_42[0].values[0], Value::Int4(4200));
    let after_rb_43 = db
        .query_params("SELECT score FROM raw_bench WHERE id = $1", &[Value::Int4(43)])
        .unwrap();
    assert_eq!(after_rb_43[0].values[0], Value::Int4(4300));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_tpcb_pgwire_in_txn_fast_dml_preserves_exact_sums() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.durable_commit = false;
    cfg.server.max_connections = 64;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());

    db.execute("CREATE TABLE pgbench_branches (bid INT PRIMARY KEY, bbalance INT NOT NULL, filler TEXT)")
        .unwrap();
    db.execute(
        "CREATE TABLE pgbench_tellers (tid INT PRIMARY KEY, bid INT NOT NULL, tbalance INT NOT NULL, filler TEXT)",
    )
    .unwrap();
    db.execute(
        "CREATE TABLE pgbench_accounts (aid INT PRIMARY KEY, bid INT NOT NULL, abalance INT NOT NULL, filler TEXT)",
    )
    .unwrap();
    db.execute("CREATE TABLE pgbench_history (tid INT, bid INT, aid INT, delta INT)")
        .unwrap();

    for bid in 1..=3_i32 {
        db.execute_params(
            "INSERT INTO pgbench_branches VALUES ($1, 0, 'branch-pad')",
            &[Value::Int4(bid)],
        )
        .unwrap();
    }
    for tid in 1..=12_i32 {
        db.execute_params(
            "INSERT INTO pgbench_tellers VALUES ($1, $2, 0, 'teller-pad')",
            &[Value::Int4(tid), Value::Int4(((tid - 1) % 3) + 1)],
        )
        .unwrap();
    }
    let mut acct_batch = Vec::with_capacity(200);
    for aid in 1..=600_i32 {
        acct_batch.push(vec![
            Value::Int4(aid),
            Value::Int4(((aid - 1) % 3) + 1),
            Value::Int4(1_000),
            Value::String("x".repeat(84)),
        ]);
    }
    db.execute_many_params("INSERT INTO pgbench_accounts VALUES ($1, $2, $3, $4)", &acct_batch)
        .unwrap();

    let port = serve_pg(Arc::clone(&db)).await;

    let workers = 8usize;
    let txns_per_worker = 40usize;
    let mut handles = Vec::with_capacity(workers);

    for w in 0..workers {
        let connect_str = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres");
        handles.push(tokio::spawn(async move {
            let (client, conn) = tokio_postgres::connect(&connect_str, tokio_postgres::NoTls)
                .await
                .unwrap();
            tokio::spawn(async move {
                let _ = conn.await;
            });

            let st_upd_acct = client
                .prepare("UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2")
                .await
                .unwrap();
            let st_sel_acct = client
                .prepare("SELECT abalance FROM pgbench_accounts WHERE aid = $1")
                .await
                .unwrap();
            let st_upd_teller = client
                .prepare("UPDATE pgbench_tellers SET tbalance = tbalance + $1 WHERE tid = $2")
                .await
                .unwrap();
            let st_upd_branch = client
                .prepare("UPDATE pgbench_branches SET bbalance = bbalance + $1 WHERE bid = $2")
                .await
                .unwrap();
            let st_ins_hist = client
                .prepare("INSERT INTO pgbench_history VALUES ($1, $2, $3, $4)")
                .await
                .unwrap();

            for step in 0..txns_per_worker {
                let aid = i32::try_from(((w * 73 + step * 17) % 600) + 1).unwrap();
                let tid = i32::try_from(((w * 5 + step) % 12) + 1).unwrap();
                let bid = i32::try_from(((w + step) % 3) + 1).unwrap();
                let delta = if step % 2 == 0 { 13_i32 } else { -7_i32 };

                client.batch_execute("BEGIN").await.unwrap();
                assert_eq!(client.execute(&st_upd_acct, &[&delta, &aid]).await.unwrap(), 1);
                let row = client.query_one(&st_sel_acct, &[&aid]).await.unwrap();
                let _abal: i32 = row.get(0);
                assert_eq!(client.execute(&st_upd_teller, &[&delta, &tid]).await.unwrap(), 1);
                assert_eq!(client.execute(&st_upd_branch, &[&delta, &bid]).await.unwrap(), 1);
                assert_eq!(
                    client.execute(&st_ins_hist, &[&tid, &bid, &aid, &delta]).await.unwrap(),
                    1
                );
                client.batch_execute("COMMIT").await.unwrap();
            }
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    let expected_net_delta: i64 = (workers as i64) * 20 * (13 - 7); // 40 txns = 20 * (+13) + 20 * (-7) = +120 per worker
    let b_sum = db.query("SELECT SUM(bbalance) FROM pgbench_branches", &[]).unwrap();
    let t_sum = db.query("SELECT SUM(tbalance) FROM pgbench_tellers", &[]).unwrap();
    let a_sum = db.query("SELECT SUM(abalance) FROM pgbench_accounts", &[]).unwrap();
    let h_cnt = db
        .query("SELECT COUNT(*), SUM(delta) FROM pgbench_history", &[])
        .unwrap();

    assert_eq!(b_sum[0].values[0], Value::Int8(expected_net_delta));
    assert_eq!(t_sum[0].values[0], Value::Int8(expected_net_delta));
    assert_eq!(a_sum[0].values[0], Value::Int8(600_000 + expected_net_delta));
    assert_eq!(h_cnt[0].values[0], Value::Int8((workers * txns_per_worker) as i64));
    assert_eq!(h_cnt[0].values[1], Value::Int8(expected_net_delta));
}

#[test]
fn reverse_art_topk_desc_nulls_and_long_shared_prefixes() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();

    // 1. Nullable score with duplicate keys + Node256 fanout + wide trailing column.
    db.execute("CREATE TABLE scores (id INT PRIMARY KEY, score INT, pad TEXT)")
        .unwrap();
    db.execute("CREATE INDEX idx_scores_val ON scores(score)").unwrap();

    let mut rows = Vec::with_capacity(600);
    for i in 1..=1_500_i32 {
        let score = if i % 250 == 0 {
            Value::Null
        } else {
            Value::Int4((i * 37) % 1_000)
        };
        rows.push(vec![Value::Int4(i), score, Value::String("z".repeat(120))]);
        if rows.len() == 500 {
            db.execute_many_params("INSERT INTO scores VALUES ($1, $2, $3)", &rows)
                .unwrap();
            rows.clear();
        }
    }

    // PostgreSQL default DESC => NULLS FIRST (6 NULL rows, followed by highest non-NULLs).
    let desc_nf = db
        .query("SELECT id, score FROM scores ORDER BY score DESC LIMIT 10", &[])
        .unwrap();
    assert_eq!(desc_nf.len(), 10);
    for r in &desc_nf[..6] {
        assert_eq!(r.values[1], Value::Null);
    }
    for pair in desc_nf[6..].windows(2) {
        let Value::Int4(a) = pair[0].values[1] else {
            panic!("expected Int4");
        };
        let Value::Int4(b) = pair[1].values[1] else {
            panic!("expected Int4");
        };
        assert!(a >= b, "DESC violated: {a} < {b}");
    }

    // Explicit DESC NULLS LAST => highest non-NULLs first, no NULLs in top 10.
    let desc_nl = db
        .query(
            "SELECT id, score FROM scores ORDER BY score DESC NULLS LAST LIMIT 10",
            &[],
        )
        .unwrap();
    assert_eq!(desc_nl.len(), 10);
    for r in &desc_nl {
        assert_ne!(r.values[1], Value::Null);
    }

    // 2. Keys sharing a >10-byte prefix (> MAX_PREFIX_LEN) bounded by range scan in DESC & ASC.
    db.execute("CREATE TABLE long_keys (id INT PRIMARY KEY, code TEXT NOT NULL)")
        .unwrap();
    db.execute("CREATE INDEX idx_long_code ON long_keys(code)").unwrap();
    for i in 0..300_i32 {
        let code = format!("tenant_shared_prefix_2026_account_{i:04}");
        db.execute_params(
            "INSERT INTO long_keys VALUES ($1, $2)",
            &[Value::Int4(i), Value::String(code)],
        )
        .unwrap();
    }

    let sub_desc = db
        .query(
            "SELECT code FROM long_keys \
             WHERE code >= 'tenant_shared_prefix_2026_account_0100' \
               AND code <= 'tenant_shared_prefix_2026_account_0105' \
             ORDER BY code DESC LIMIT 4",
            &[],
        )
        .unwrap();
    let got_codes: Vec<String> = sub_desc
        .into_iter()
        .map(|t| match &t.values[0] {
            Value::String(s) => s.clone(),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(
        got_codes,
        vec![
            "tenant_shared_prefix_2026_account_0105",
            "tenant_shared_prefix_2026_account_0104",
            "tenant_shared_prefix_2026_account_0103",
            "tenant_shared_prefix_2026_account_0102",
        ]
    );
}

#[test]
fn smfi_v2_implicit_point_bloom_zonemap_and_dense_range_topk() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();

    // Table has ONLY a primary key (`id`); `ext_code` and `abalance` have NO explicit index!
    db.execute(
        "CREATE TABLE smfi_accounts (
            aid INT PRIMARY KEY,
            ext_code INT NOT NULL,
            abalance INT,
            filler TEXT
        )",
    )
    .unwrap();

    let mut batch = Vec::with_capacity(500);
    for aid in 1..=3_000_i32 {
        let bal = if aid == 1_500 {
            Value::Null
        } else {
            Value::Int4((aid * 73) % 50_000)
        };
        batch.push(vec![
            Value::Int4(aid),
            Value::Int4(aid * 10),
            bal,
            Value::String("smfi-pad-0123456789".to_string()),
        ]);
        if batch.len() == 500 {
            db.execute_many_params("INSERT INTO smfi_accounts VALUES ($1, $2, $3, $4)", &batch)
                .unwrap();
            batch.clear();
        }
    }

    // Query 1 & 2 on unindexed `ext_code` trigger SMFI observation + materialization;
    // Query 3 hits the implicit point micro-index; Query 4 hits Bloom negative fast-out!
    for code in [120_i32, 240, 29_990] {
        let rows = db
            .query_params(
                "SELECT aid FROM smfi_accounts WHERE ext_code = $1",
                &[Value::Int4(code)],
            )
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values[0], Value::Int4(code / 10));
    }
    let miss = db
        .query_params(
            "SELECT aid FROM smfi_accounts WHERE ext_code = $1",
            &[Value::Int4(-999_999)],
        )
        .unwrap();
    assert!(miss.is_empty());

    // Range query on `ext_code` exercises 1,024-row micro-block ZoneMap pruning (`aid` 2995..=3000 => block 2 only).
    let high_range = db
        .query_params(
            "SELECT aid FROM smfi_accounts WHERE ext_code >= $1 ORDER BY aid ASC",
            &[Value::Int4(29_950)],
        )
        .unwrap();
    assert_eq!(high_range.len(), 6);

    // M5 Range-TopK (`WHERE aid BETWEEN ... ORDER BY abalance DESC NULLS LAST LIMIT 5`)
    // materializes `DenseIntColumnCache` on Query #2 and serves Query #3 from RAM,
    // then stays exact across an autocommit fast `UPDATE`!
    for _ in 0..3 {
        let top = db
            .query_params(
                "SELECT aid, abalance FROM smfi_accounts \
                 WHERE aid BETWEEN $1 AND $2 \
                 ORDER BY abalance DESC NULLS LAST LIMIT 5",
                &[Value::Int4(1_000), Value::Int4(2_000)],
            )
            .unwrap();
        assert_eq!(top.len(), 5);
    }

    // Mutate row 1,234 to have the highest balance (`9_999_999`) via fast PK UPDATE,
    // and verify incremental `on_fast_row_committed` updates `DenseIntColumnCache`!
    db.execute_params(
        "UPDATE smfi_accounts SET abalance = $1 WHERE aid = $2",
        &[Value::Int4(9_999_999), Value::Int4(1_234)],
    )
    .unwrap();
    let top_after = db
        .query_params(
            "SELECT aid, abalance FROM smfi_accounts \
             WHERE aid BETWEEN $1 AND $2 \
             ORDER BY abalance DESC NULLS LAST LIMIT 3",
            &[Value::Int4(1_000), Value::Int4(2_000)],
        )
        .unwrap();
    assert_eq!(top_after[0].values[0], Value::Int4(1_234));
    assert_eq!(top_after[0].values[1], Value::Int4(9_999_999));

    // Mutate `ext_code` on row 12 (`120 -> 777_777`) and verify incremental `point_index` maintenance!
    db.execute_params(
        "UPDATE smfi_accounts SET ext_code = $1 WHERE aid = $2",
        &[Value::Int4(777_777), Value::Int4(12)],
    )
    .unwrap();
    assert!(db
        .query_params("SELECT aid FROM smfi_accounts WHERE ext_code = $1", &[Value::Int4(120)])
        .unwrap()
        .is_empty());
    let moved = db
        .query_params(
            "SELECT aid FROM smfi_accounts WHERE ext_code = $1",
            &[Value::Int4(777_777)],
        )
        .unwrap();
    assert_eq!(moved.len(), 1);
    assert_eq!(moved[0].values[0], Value::Int4(12));
    // Restore row 12's `ext_code` back to `120` for downstream assertions!
    db.execute_params(
        "UPDATE smfi_accounts SET ext_code = $1 WHERE aid = $2",
        &[Value::Int4(120), Value::Int4(12)],
    )
    .unwrap();

    // Verify `pg_stat_smfi` reports materialized Bloom, ZoneMap, PointIndex, and DenseInt hits!
    let stats = db
        .query(
            "SELECT column_name, has_bloom, has_zone_map, has_point_index, has_dense_int, \
                    bloom_short_circuits, point_hits, blocks_skipped, dense_topk_hits \
             FROM pg_stat_smfi WHERE table_name = 'smfi_accounts' ORDER BY column_name",
            &[],
        )
        .unwrap();
    // Cross-type string literal (`'120'` against INT `ext_code`) must NOT suffer a Bloom false negative,
    // and an unanalyzable runtime-error conjunct (`1 / 0 = 1`) must NOT be swallowed by a Bloom miss!
    let cross_type = db
        .query("SELECT aid FROM smfi_accounts WHERE ext_code = '120'", &[])
        .unwrap();
    assert_eq!(cross_type.len(), 1);
    assert_eq!(cross_type[0].values[0], Value::Int4(12));
    assert!(db
        .query(
            "SELECT aid FROM smfi_accounts WHERE (1 / 0) = 1 AND ext_code = -999999",
            &[]
        )
        .is_err());
    assert!(db
        .query_params(
            "SELECT aid FROM smfi_accounts WHERE aid = $2 AND ext_code = $1",
            &[Value::Int4(-999_999)]
        )
        .is_err());

    assert_eq!(stats.len(), 2, "stats={stats:?}");
    // Row 0: `abalance` (`dense_topk_hits >= 2`)
    assert_eq!(stats[0].values[0], Value::String("abalance".to_string()));
    assert_eq!(stats[0].values[4], Value::Boolean(true));
    assert!(matches!(stats[0].values[8], Value::Int8(n) if n >= 2));
    // Row 1: `ext_code` (`has_point_index = true`, `bloom_short_circuits >= 1`, `point_hits >= 1`, `blocks_skipped >= 1`)
    assert_eq!(stats[1].values[0], Value::String("ext_code".to_string()));
    assert_eq!(stats[1].values[1], Value::Boolean(true));
    assert_eq!(stats[1].values[2], Value::Boolean(true));
    assert_eq!(stats[1].values[3], Value::Boolean(true));
    assert!(matches!(stats[1].values[5], Value::Int8(n) if n >= 1));
    assert!(matches!(stats[1].values[6], Value::Int8(n) if n >= 1));
    assert!(matches!(stats[1].values[7], Value::Int8(n) if n >= 1));

    // Verify `EXPLAIN (STORAGE)` surfaces ZoneMap statistics!
    let explain = db
        .query(
            "EXPLAIN (STORAGE) SELECT * FROM smfi_accounts WHERE ext_code = 120",
            &[],
        )
        .unwrap();
    let explain_text: String = explain
        .iter()
        .filter_map(|t| match t.values.first() {
            Some(Value::String(s)) => Some(s.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        explain_text.contains("Zone Maps"),
        "expected EXPLAIN (STORAGE) to include SMFI Zone Maps section, got:\n{explain_text}"
    );
}

#[test]
fn plpgsql_register_loop_vm_correctness_and_overflow_exception() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();

    // 1. 10,000-iteration WHILE loop + IF/ELSIF/ELSE + CONTINUE/EXIT inside scalar UDF.
    db.execute(
        "CREATE FUNCTION fast_loop_sum(n INT) RETURNS BIGINT AS $$
         DECLARE
             i INT := 0;
             acc BIGINT := 0;
         BEGIN
             WHILE i < n LOOP
                 i := i + 1;
                 IF i % 7 = 0 THEN
                     CONTINUE;
                 ELSIF i > 9990 THEN
                     EXIT WHEN i = 9995;
                     acc := acc + i * 2;
                 ELSE
                     acc := acc + i;
                 END IF;
             END LOOP;
             RETURN acc;
         END;
         $$ LANGUAGE plpgsql;",
    )
    .unwrap();

    // Compute exact reference in Rust.
    let mut expected = 0i64;
    for step in 1..=10_000_i64 {
        if step % 7 == 0 {
            continue;
        } else if step > 9990 {
            if step == 9995 {
                break;
            }
            expected += step * 2;
        } else {
            expected += step;
        }
    }
    let res = db.query("SELECT fast_loop_sum(10000)", &[]).unwrap();
    assert_eq!(res[0].values[0], Value::Int8(expected));

    // 2. FOR .. REVERSE .. BY loop + labeled outer EXIT.
    db.execute(
        "CREATE FUNCTION fast_for_reverse() RETURNS INT AS $$
         DECLARE
             total INT := 0;
         BEGIN
             <<outer_loop>>
             FOR outer_i IN 1..5 LOOP
                 FOR j IN REVERSE 20..2 BY 3 LOOP
                     total := total + j;
                     IF outer_i = 3 AND j = 11 THEN
                         EXIT outer_loop;
                     END IF;
                 END LOOP;
             END LOOP;
             RETURN total;
         END;
         $$ LANGUAGE plpgsql;",
    )
    .unwrap();

    let mut exp_for = 0i32;
    'outer: for outer_i in 1..=5 {
        let mut j = 20;
        while j >= 2 {
            exp_for += j;
            if outer_i == 3 && j == 11 {
                break 'outer;
            }
            j -= 3;
        }
    }
    let res_for = db.query("SELECT fast_for_reverse()", &[]).unwrap();
    assert_eq!(res_for[0].values[0], Value::Int4(exp_for));

    // 3. INT4 overflow (`22003`) flushes pre-error variable state to EXCEPTION handler!
    db.execute(
        "CREATE FUNCTION fast_loop_overflow() RETURNS INT AS $$
         DECLARE
             x INT := 2147483645;
             steps INT := 0;
         BEGIN
             WHILE steps < 10 LOOP
                 steps := steps + 1;
                 x := x + 1;
             END LOOP;
             RETURN -1;
         EXCEPTION WHEN numeric_value_out_of_range THEN
             RETURN steps;
         END;
         $$ LANGUAGE plpgsql;",
    )
    .unwrap();
    // 2147483645 -> +1 (ok, steps=1: ...646) -> +1 (ok, steps=2: ...647) -> +1 (overflow on steps=3!)
    let ovf = db.query("SELECT fast_loop_overflow()", &[]).unwrap();
    assert_eq!(ovf[0].values[0], Value::Int4(3));

    // Ensure multithreaded cache hits on `LOOP_VM_CACHE` are race-free.
    let db_arc = Arc::new(db);
    let barrier = Arc::new(Barrier::new(4));
    let mut threads = Vec::new();
    for _ in 0..4 {
        let d = Arc::clone(&db_arc);
        let b = Arc::clone(&barrier);
        threads.push(thread::spawn(move || {
            b.wait();
            for _ in 0..10 {
                let r = d.query("SELECT fast_loop_sum(10000)", &[]).unwrap();
                assert_eq!(r[0].values[0], Value::Int8(expected));
            }
        }));
    }
    for t in threads {
        t.join().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_pg18_differential_parity_wave6() {
    let pg_conn_str = "host=127.0.0.1 port=25433 user=bench password=benchpass dbname=benchdb";
    let Ok((pg, pg_conn)) = tokio_postgres::connect(pg_conn_str, tokio_postgres::NoTls).await else {
        // Skip cleanly if external PostgreSQL 18.4 daemon is not running in this test environment.
        return;
    };
    tokio::spawn(async move {
        let _ = pg_conn.await;
    });

    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());
    let port = serve_pg(Arc::clone(&db)).await;
    let nano_conn_str = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres");
    let (nano, nano_conn) = tokio_postgres::connect(&nano_conn_str, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = nano_conn.await;
    });

    let setup = "
        DROP TABLE IF EXISTS w6_diff_tbl;
        CREATE TABLE w6_diff_tbl (id INT PRIMARY KEY, k INT, score INT);
        CREATE INDEX idx_w6_score ON w6_diff_tbl(score);
        INSERT INTO w6_diff_tbl VALUES
            (1, 10, 100), (2, 20, NULL), (3, 30, 300),
            (4, 20, 250), (5, 50, NULL), (6, 60, 300);
    ";
    pg.batch_execute(setup).await.unwrap();
    nano.batch_execute(setup).await.unwrap();

    // 1. Differential Top-K DESC NULLS FIRST & NULLS LAST + Range-TopK.
    for q in [
        "SELECT id, score FROM w6_diff_tbl ORDER BY score DESC, id ASC LIMIT 5",
        "SELECT id, score FROM w6_diff_tbl ORDER BY score DESC NULLS LAST, id ASC LIMIT 5",
        "SELECT id, score FROM w6_diff_tbl WHERE id BETWEEN 2 AND 6 ORDER BY score DESC LIMIT 4",
        "SELECT id, score FROM w6_diff_tbl WHERE k = 20 ORDER BY id DESC",
    ] {
        let pg_rows: Vec<(i32, Option<i32>)> = pg
            .query(q, &[])
            .await
            .unwrap()
            .into_iter()
            .map(|r| (r.get::<_, i32>(0), r.get::<_, Option<i32>>(1)))
            .collect();
        let nano_rows: Vec<(i32, Option<i32>)> = nano
            .query(q, &[])
            .await
            .unwrap()
            .into_iter()
            .map(|r| (r.get::<_, i32>(0), r.get::<_, Option<i32>>(1)))
            .collect();
        assert_eq!(nano_rows, pg_rows, "differential mismatch on query: {q}");
    }

    // 2. Differential Read-after-Write in READ COMMITTED with secondary-index mutation.
    for client in [&pg, &nano] {
        client.batch_execute("BEGIN").await.unwrap();
        client
            .execute("UPDATE w6_diff_tbl SET score = score + 55 WHERE id = $1", &[&3_i32])
            .await
            .unwrap();
    }
    let pg_raw: i32 = pg
        .query_one("SELECT score FROM w6_diff_tbl WHERE id = $1", &[&3_i32])
        .await
        .unwrap()
        .get(0);
    let nano_raw: i32 = nano
        .query_one("SELECT score FROM w6_diff_tbl WHERE id = $1", &[&3_i32])
        .await
        .unwrap()
        .get(0);
    assert_eq!(nano_raw, pg_raw);
    assert_eq!(nano_raw, 355);
    pg.batch_execute("ROLLBACK").await.unwrap();
    nano.batch_execute("ROLLBACK").await.unwrap();

    // 3. Differential PL/pgSQL FLOAT8 NaN loop semantics + Extended-Protocol binary scalar UDF OID.
    let fn_sql = "
        CREATE OR REPLACE FUNCTION w6_diff_nan_loop(n INT) RETURNS BIGINT AS $$
        DECLARE
            x FLOAT8 := 'NaN'::float8;
            acc BIGINT := 0;
            i INT := 0;
        BEGIN
            WHILE x <> x LOOP
                acc := -999;
                EXIT;
            END LOOP;
            WHILE i < n LOOP
                i := i + 1;
                IF x = 'NaN'::float8 AND x > 1e300::float8 THEN
                    acc := acc + i;
                END IF;
            END LOOP;
            RETURN acc;
        END;
        $$ LANGUAGE plpgsql;
    ";
    pg.batch_execute(fn_sql).await.unwrap();
    nano.batch_execute(fn_sql).await.unwrap();

    let pg_udf: i64 = pg
        .query_one("SELECT w6_diff_nan_loop($1)", &[&100_i32])
        .await
        .unwrap()
        .get(0);
    let nano_udf: i64 = nano
        .query_one("SELECT w6_diff_nan_loop($1)", &[&100_i32])
        .await
        .unwrap()
        .get(0);
    assert_eq!(nano_udf, pg_udf);
    assert_eq!(nano_udf, 5_050);

    pg.batch_execute("DROP FUNCTION IF EXISTS w6_diff_nan_loop(INT); DROP TABLE IF EXISTS w6_diff_tbl;")
        .await
        .unwrap();
}

#[test]
fn cross_db_proj_pk_select_cache_isolation_and_elided_mvcc_stability() {
    // 1. Two independent EmbeddedDatabase instances with identical table/column names
    //    at DIFFERENT column positions and types at the same initial `(0, 1)` stamp
    //    must NEVER collide in `PROJ_PK_SELECT_CACHE`.
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let db1 = EmbeddedDatabase::new(dir1.path()).unwrap();
    let db2 = EmbeddedDatabase::new(dir2.path()).unwrap();

    db1.execute("CREATE TABLE shared_t (id INT PRIMARY KEY, a TEXT, b INT)")
        .unwrap();
    db2.execute("CREATE TABLE shared_t (id INT PRIMARY KEY, b INT, a TEXT)")
        .unwrap();

    db1.execute("INSERT INTO shared_t VALUES (1, 'alpha', 111)").unwrap();
    db2.execute("INSERT INTO shared_t VALUES (1, 222, 'beta')").unwrap();

    let r1 = db1.query("SELECT a FROM shared_t WHERE id = 1", &[]).unwrap();
    let r2 = db2.query("SELECT a FROM shared_t WHERE id = 1", &[]).unwrap();
    assert_eq!(r1[0].values[0], Value::String("alpha".to_string()));
    assert_eq!(r2[0].values[0], Value::String("beta".to_string()));

    let p1 = db1
        .query_params("SELECT a FROM shared_t WHERE id = $1", &[Value::Int4(1)])
        .unwrap();
    let p2 = db2
        .query_params("SELECT a FROM shared_t WHERE id = $1", &[Value::Int4(1)])
        .unwrap();
    assert_eq!(p1[0].values[0], Value::String("alpha".to_string()));
    assert_eq!(p2[0].values[0], Value::String("beta".to_string()));

    // 2. Elided transactional commit after fast autocommit UPDATE must clear
    //    `hot_materialized_versions` so a subsequent UPDATE materializes the elided
    //    version for concurrent `REPEATABLE READ` snapshots.
    let dir_mvcc = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir_mvcc.path().to_path_buf());
    cfg.storage.time_travel_enabled = true;
    cfg.storage.elide_latest_version = true;
    let db_mvcc = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());

    db_mvcc
        .execute("CREATE TABLE elide_t (id INT PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    db_mvcc.execute("INSERT INTO elide_t VALUES (1, 10)").unwrap();
    // Fast autocommit UPDATE populates `hot_materialized_versions` for `("elide_t", 1)`.
    db_mvcc
        .execute_params(
            "UPDATE elide_t SET v = $1 WHERE id = $2",
            &[Value::Int4(20), Value::Int4(1)],
        )
        .unwrap();
    // Explicit transaction commits an ELIDED version `v = 30`.
    db_mvcc.execute("BEGIN").unwrap();
    db_mvcc
        .execute_params(
            "UPDATE elide_t SET v = $1 WHERE id = $2",
            &[Value::Int4(30), Value::Int4(1)],
        )
        .unwrap();
    db_mvcc.execute("COMMIT").unwrap();

    // Open a REPEATABLE READ session pinned at `v = 30`.
    let rr_sid = db_mvcc
        .create_session("postgres", heliosdb_nano::session::IsolationLevel::RepeatableRead)
        .unwrap();
    db_mvcc
        .execute_for_session(rr_sid, "BEGIN ISOLATION LEVEL REPEATABLE READ")
        .unwrap();
    let rr_first = db_mvcc
        .query_params_for_session(rr_sid, "SELECT v FROM elide_t WHERE id = $1", &[Value::Int4(1)])
        .unwrap();
    assert_eq!(rr_first[0].values[0], Value::Int4(30));

    // Overwrite row 1 in autocommit (`v = 40`): must materialize `v = 30` first!
    db_mvcc
        .execute_params(
            "UPDATE elide_t SET v = $1 WHERE id = $2",
            &[Value::Int4(40), Value::Int4(1)],
        )
        .unwrap();

    let rr_second = db_mvcc
        .query_params_for_session(rr_sid, "SELECT v FROM elide_t WHERE id = $1", &[Value::Int4(1)])
        .unwrap();
    assert_eq!(
        rr_second[0].values[0],
        Value::Int4(30),
        "REPEATABLE READ saw post-snapshot overwrite after elided commit!"
    );
    db_mvcc.execute_for_session(rr_sid, "COMMIT").unwrap();

    // 3. Uncommitted foreign INSERT must NOT block a concurrent READ COMMITTED PK UPDATE.
    let writer_sid = db_mvcc
        .create_session("postgres", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    let updater_sid = db_mvcc
        .create_session("postgres", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db_mvcc.execute_for_session(writer_sid, "BEGIN").unwrap();
    db_mvcc
        .execute_params_for_session(
            writer_sid,
            "INSERT INTO elide_t VALUES ($1, $2)",
            &[Value::Int4(999), Value::Int4(1)],
        )
        .unwrap();

    db_mvcc.execute_for_session(updater_sid, "BEGIN").unwrap();
    let updated = db_mvcc
        .execute_params_for_session(
            updater_sid,
            "UPDATE elide_t SET v = $1 WHERE id = $2",
            &[Value::Int4(77), Value::Int4(999)],
        )
        .unwrap();
    assert_eq!(updated, 0, "RC UPDATE must see 0 committed rows without blocking");
    db_mvcc.execute_for_session(updater_sid, "COMMIT").unwrap();
    db_mvcc.execute_for_session(writer_sid, "ROLLBACK").unwrap();
}

#[test]
fn smfi_zonemap_dedup_nan_ddl_and_topk_residual_nulls() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();

    // 1. Mid-block UPDATE on an SMFI-accelerated table must NEVER duplicate `row_id`
    //    in `MicroBlockSummary::row_ids`, and cross-conjunct cast errors must raise!
    db.execute(
        "CREATE TABLE smfi_edge (
            id INT PRIMARY KEY,
            ext_code INT NOT NULL,
            fval FLOAT8,
            f_finite FLOAT8 NOT NULL,
            other_int INT NOT NULL
        )",
    )
    .unwrap();

    let mut batch = Vec::with_capacity(500);
    for id in 1..=3_000_i32 {
        let fv = if id == 2_500 {
            Value::Float8(f64::NAN)
        } else {
            Value::Float8(f64::from(id))
        };
        let ffin = if id == 1 {
            Value::Float8(-0.0)
        } else {
            Value::Float8(f64::from(id))
        };
        batch.push(vec![Value::Int4(id), Value::Int4(id * 10), fv, ffin, Value::Int4(id)]);
        if batch.len() == 500 {
            db.execute_many_params("INSERT INTO smfi_edge VALUES ($1, $2, $3, $4, $5)", &batch)
                .unwrap();
            batch.clear();
        }
    }

    // Materialize SMFI on `ext_code` and `f_finite` (`-0.0 == 0.0` canonical key),
    // and verify `fval` (with `NaN`) never suffers cold-vs-warm SMFI drift!
    let cold_nan_eq = db
        .query_params(
            "SELECT id FROM smfi_edge WHERE fval = $1 ORDER BY id",
            &[Value::Float8(2_500.0)],
        )
        .unwrap();
    for _ in 0..3 {
        let r = db
            .query_params("SELECT id FROM smfi_edge WHERE ext_code >= $1", &[Value::Int4(29_950)])
            .unwrap();
        assert_eq!(r.len(), 6);
        let z0 = db
            .query_params("SELECT id FROM smfi_edge WHERE f_finite = $1", &[Value::Float8(0.0)])
            .unwrap();
        assert_eq!(z0.len(), 1);
        assert_eq!(z0[0].values[0], Value::Int4(1));
        let warm_nan_eq = db
            .query_params(
                "SELECT id FROM smfi_edge WHERE fval = $1 ORDER BY id",
                &[Value::Float8(2_500.0)],
            )
            .unwrap();
        assert_eq!(
            warm_nan_eq, cold_nan_eq,
            "SMFI must never diverge from cold scan on NaN columns"
        );
    }

    // Update mid-block row 2997 twice via fast PK UPDATE; subsequent range scan
    // must still return each matching row ONCE (no duplicate row 2997!).
    for new_code in [88_888_i32, 99_999_i32] {
        db.execute_params(
            "UPDATE smfi_edge SET ext_code = $1 WHERE id = $2",
            &[Value::Int4(new_code), Value::Int4(2_997)],
        )
        .unwrap();
    }
    let after_upd = db
        .query_params(
            "SELECT id FROM smfi_edge WHERE ext_code >= $1 ORDER BY id ASC",
            &[Value::Int4(29_950)],
        )
        .unwrap();
    assert_eq!(after_upd.len(), 6, "duplicate row_id emitted after mid-block UPDATE!");

    // Cross-conjunct invalid numeric parameter alongside a Bloom miss on `Filter(Scan)` must still error!
    assert!(
        db.query_params(
            "SELECT id FROM smfi_edge WHERE other_int = $1 AND ext_code = $2",
            &[Value::Numeric("not_a_num".to_string()), Value::Int4(-999_999)],
        )
        .is_err(),
        "invalid cross-type parameter must not be swallowed by Bloom short-circuit"
    );

    // Schema evolution (`ALTER TABLE ... ADD COLUMN ... DEFAULT` + `RENAME COLUMN`)
    // must keep SMFI and Range-TopK (`RowCache` shaping) consistent.
    db.execute("ALTER TABLE smfi_edge ADD COLUMN bonus INT DEFAULT 500")
        .unwrap();
    // Populate RowCache with unshaped pre-ADD-COLUMN row 100.
    let _ = db
        .query_params("SELECT id, bonus FROM smfi_edge WHERE id = $1", &[Value::Int4(100)])
        .unwrap();
    for _ in 0..3 {
        let top_bonus = db
            .query_params(
                "SELECT id, bonus FROM smfi_edge WHERE id BETWEEN $1 AND $2 ORDER BY bonus DESC, id ASC LIMIT 3",
                &[Value::Int4(95), Value::Int4(105)],
            )
            .unwrap();
        assert_eq!(top_bonus.len(), 3);
        assert_eq!(top_bonus[0].values[1], Value::Int4(500));
    }
    db.execute("ALTER TABLE smfi_edge RENAME COLUMN ext_code TO ext_code_v2")
        .unwrap();
    let renamed = db
        .query_params(
            "SELECT id FROM smfi_edge WHERE ext_code_v2 = $1",
            &[Value::Int4(99_999)],
        )
        .unwrap();
    assert_eq!(renamed.len(), 1);
    assert_eq!(renamed[0].values[0], Value::Int4(2_997));

    // 2. Ordered Index Top-K `DESC NULLS LAST` when a residual predicate discards
    //    all non-NULL candidates must still return matching NULL rows!
    db.execute("CREATE TABLE topk_res (id INT PRIMARY KEY, score INT, keep_row BOOLEAN)")
        .unwrap();
    db.execute("CREATE INDEX idx_topk_res_score ON topk_res(score)")
        .unwrap();
    for i in 1..=6_i32 {
        db.execute_params(
            "INSERT INTO topk_res VALUES ($1, $2, false)",
            &[Value::Int4(i), Value::Int4(i * 10)],
        )
        .unwrap();
    }
    for i in 7..=9_i32 {
        db.execute_params("INSERT INTO topk_res VALUES ($1, NULL, true)", &[Value::Int4(i)])
            .unwrap();
    }
    // `WHERE score <= 100 AND (score IS NULL OR score < 0)` bounds the index on `score`
    // (`upper = 100`), fetches the 6 non-NULL rows (`>= LIMIT 3`), discards all 6 via
    // the residual, and MUST still emit the 3 NULL rows!
    let res_nl = db
        .query(
            "SELECT id, score FROM topk_res \
             WHERE (score <= 100 OR score IS NULL) AND score IS NULL \
             ORDER BY score DESC NULLS LAST, id ASC LIMIT 3",
            &[],
        )
        .unwrap();
    assert_eq!(res_nl.len(), 3);

    // Also test range-bounded residual on `score <= 100` where non-NULLs fail odd check
    // and NULLs are absent vs present:
    let res_odd = db
        .query(
            "SELECT id FROM topk_res WHERE score <= 100 AND score % 2 = 1 ORDER BY score DESC NULLS LAST LIMIT 5",
            &[],
        )
        .unwrap();
    assert!(res_odd.is_empty());

    // 3. PL/pgSQL `loop_vm` corner cases: FLOAT8 `%` error, `NaN`, and mixed `"x"` + `x` quoting.
    db.execute(
        "CREATE FUNCTION loop_quoted_ident() RETURNS INT AS $$
         DECLARE
             x INT := 0;
         BEGIN
             WHILE x < 5 LOOP
                 \"x\" := x + 1;
             END LOOP;
             RETURN x;
         END;
         $$ LANGUAGE plpgsql;",
    )
    .unwrap();
    let q_res = db.query("SELECT loop_quoted_ident()", &[]).unwrap();
    assert_eq!(q_res[0].values[0], Value::Int4(5));

    assert!(
        db.execute(
            "DO $$
             DECLARE
                 f FLOAT8 := 5.5;
             BEGIN
                 WHILE f > 0.0 LOOP
                     f := f % 2.0;
                 END LOOP;
             END;
             $$;"
        )
        .is_err(),
        "FLOAT8 modulo must be rejected just like the interpreter and PostgreSQL"
    );
}

#[test]
fn smfi_v3_adaptive_tiers_null_grouping_on_the_fly_morph_and_unbounded_row_ids() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();

    db.execute(
        "CREATE TABLE smfi_adapt (
            id INT PRIMARY KEY,
            status TEXT,
            ext_key TEXT NOT NULL,
            abalance BIGINT NOT NULL,
            filler CHAR(84) NOT NULL
        )",
    )
    .unwrap();

    // Insert 5,000 rows (>= 4,096 so `PagedTypedColumnSlice` auto-materializes too):
    // - Rows 1..=1024 have `status = NULL` (an entire all-NULL 1,024-row block!).
    // - Rows 1025..=5000 cycle across 4 distinct `status` values + periodic NULLs.
    let statuses = ["ACTIVE", "PENDING", "ARCHIVED", "HOLD"];
    for chunk_start in (1..=5_000_i32).step_by(500) {
        let chunk_end = (chunk_start + 499).min(5_000);
        let mut values_sql = String::with_capacity(64 * 500);
        for id in chunk_start..=chunk_end {
            if !values_sql.is_empty() {
                values_sql.push(',');
            }
            let st_lit = if id <= 1_024 || id % 5 == 0 {
                "NULL".to_string()
            } else {
                format!("'{}'", statuses[(id as usize) % 4])
            };
            values_sql.push_str(&format!("({id}, {st_lit}, 'ek_{id:06}', {}, 'x')", i64::from(id) * 10));
        }
        db.execute(&format!("INSERT INTO smfi_adapt VALUES {values_sql}"))
            .unwrap();
    }

    // 1. Warm low-cardinality `status` and high-cardinality `ext_key`.
    for _ in 0..3 {
        let r = db
            .query("SELECT COUNT(*) FROM smfi_adapt WHERE status = 'ACTIVE'", &[])
            .unwrap();
        assert!(matches!(r[0].values[0], Value::Int8(n) if n > 0));
        let u = db
            .query("SELECT id FROM smfi_adapt WHERE ext_key = 'ek_004321'", &[])
            .unwrap();
        assert_eq!(u.len(), 1);
        assert_eq!(u[0].values[0], Value::Int4(4_321));
    }

    // Verify NULL grouping & IN-list & range queries on `status` match exact ground truth!
    let expected_nulls: i64 = (1..=5_000_i32).filter(|&id| id <= 1_024 || id % 5 == 0).count() as i64;
    let null_rows = db.query("SELECT id FROM smfi_adapt WHERE status IS NULL", &[]).unwrap();
    assert_eq!(null_rows.len() as i64, expected_nulls);

    let not_null_rows = db
        .query("SELECT id FROM smfi_adapt WHERE status IS NOT NULL", &[])
        .unwrap();
    assert_eq!(not_null_rows.len() as i64, 5_000 - expected_nulls);

    // 2. Warm PK point projection (`SELECT abalance FROM smfi_adapt WHERE id = $1`) > 16 misses.
    for probe_id in (100..=2_500_i32).step_by(100) {
        let res = db
            .query_params(
                "SELECT abalance FROM smfi_adapt WHERE id = $1",
                &[Value::Int4(probe_id)],
            )
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].values[0], Value::Int8(i64::from(probe_id) * 10));
    }

    // Check `pg_stat_smfi_tiers`:
    let tiers = db
        .query(
            "SELECT column_name, index_tier, null_grouped_rows, value_groups, paged_chunks, point_proj_hits \
             FROM pg_stat_smfi_tiers WHERE table_name = 'smfi_adapt' ORDER BY column_name",
            &[],
        )
        .unwrap();
    assert_eq!(
        tiers.len(),
        3,
        "expected abalance, ext_key, status in pg_stat_smfi_tiers: {tiers:?}"
    );
    // Row 0: abalance -> PAGED_COLUMN_SLICE
    assert_eq!(tiers[0].values[0], Value::String("abalance".to_string()));
    assert_eq!(tiers[0].values[1], Value::String("PAGED_COLUMN_SLICE".to_string()));
    assert!(matches!(tiers[0].values[4], Value::Int8(chunks) if chunks >= 2));
    assert!(matches!(tiers[0].values[5], Value::Int8(hits) if hits > 0));
    // Row 1: ext_key -> SELECTIVE_HASH_DIR
    assert_eq!(tiers[1].values[0], Value::String("ext_key".to_string()));
    assert_eq!(tiers[1].values[1], Value::String("SELECTIVE_HASH_DIR".to_string()));
    // Row 2: status -> LOW_CARD_GROUPED_BITMAP
    assert_eq!(tiers[2].values[0], Value::String("status".to_string()));
    assert_eq!(tiers[2].values[1], Value::String("LOW_CARD_GROUPED_BITMAP".to_string()));
    assert_eq!(tiers[2].values[2], Value::Int8(expected_nulls));
    assert_eq!(tiers[2].values[3], Value::Int8(4));

    // Verify `EXPLAIN (STORAGE)` surfaces SMFI bloom filters & adaptive tiers:
    let explain = db
        .query("EXPLAIN (STORAGE) SELECT id FROM smfi_adapt WHERE status = 'HOLD'", &[])
        .unwrap();
    let explain_txt = explain
        .iter()
        .filter_map(|r| match r.values.first() {
            Some(Value::String(s)) => Some(s.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        explain_txt.contains("LOW_CARD_GROUPED_BITMAP"),
        "EXPLAIN (STORAGE) should report adaptive SMFI tier, got:\n{explain_txt}"
    );

    // 3. On-the-fly morphing: inject 550 high-cardinality distinct values into `status` via fast PK UPDATEs!
    for id in 1..=550_i32 {
        db.execute_params(
            "UPDATE smfi_adapt SET status = $1 WHERE id = $2",
            &[Value::String(format!("UNIQ_STATUS_{id:04}")), Value::Int4(id)],
        )
        .unwrap();
    }

    // `status` must have morphed out of `LOW_CARD_GROUPED_BITMAP` on the fly with `tier_transitions >= 1`
    // while still answering equality queries with 100% accuracy!
    let morphed_row = db
        .query("SELECT id FROM smfi_adapt WHERE status = 'UNIQ_STATUS_0549'", &[])
        .unwrap();
    assert_eq!(morphed_row.len(), 1);
    assert_eq!(morphed_row[0].values[0], Value::Int4(549));

    let status_tier_after = db
        .query(
            "SELECT index_tier, tier_transitions FROM pg_stat_smfi_tiers \
             WHERE table_name = 'smfi_adapt' AND column_name = 'status'",
            &[],
        )
        .unwrap();
    assert_ne!(
        status_tier_after[0].values[0],
        Value::String("LOW_CARD_GROUPED_BITMAP".to_string()),
        "status should have morphed out of LOW_CARD_GROUPED_BITMAP after cardinality surge"
    );
    assert!(
        matches!(status_tier_after[0].values[1], Value::Int8(tr) if tr >= 1),
        "expected tier_transitions >= 1, got {:?}",
        status_tier_after[0].values
    );

    // 4. Unbounded sparse `row_id`s well past the old 2,000,000-row & 65,536-block caps:
    db.execute("CREATE TABLE smfi_unbounded (id SERIAL PRIMARY KEY, region TEXT, score BIGINT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO smfi_unbounded (id, region, score) VALUES (75000000, 'MARS', 750)")
        .unwrap();
    for i in 1..=20_i64 {
        let reg = if i % 2 == 0 { "'ORBIT'" } else { "NULL" };
        db.execute(&format!(
            "INSERT INTO smfi_unbounded (region, score) VALUES ({reg}, {})",
            1_000 + i
        ))
        .unwrap();
    }
    for _ in 0..3 {
        let hit = db
            .query(
                "SELECT score FROM smfi_unbounded WHERE region = 'ORBIT' ORDER BY id DESC LIMIT 1",
                &[],
            )
            .unwrap();
        assert_eq!(hit.len(), 1);
        assert_eq!(hit[0].values[0], Value::Int8(1_020));
    }
    let miss = db
        .query("SELECT id FROM smfi_unbounded WHERE region = 'JUPITER'", &[])
        .unwrap();
    assert!(miss.is_empty());
    let ub_stats = db
        .query(
            "SELECT has_bloom, has_zone_map FROM pg_stat_smfi \
             WHERE table_name = 'smfi_unbounded' AND column_name = 'region'",
            &[],
        )
        .unwrap();
    assert_eq!(ub_stats.len(), 1);
    assert_eq!(ub_stats[0].values[0], Value::Boolean(true));
    assert_eq!(ub_stats[0].values[1], Value::Boolean(true));
}

#[test]
fn smfi_v3_post_warmup_insert_autocommit_and_transactional_zero_false_negatives() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();

    db.execute("CREATE TABLE smfi_ins (id INT PRIMARY KEY, code TEXT, grp TEXT)")
        .unwrap();
    for id in 1..=300_i32 {
        db.execute(&format!(
            "INSERT INTO smfi_ins VALUES ({id}, 'code_{id:04}', 'G{}')",
            id % 3
        ))
        .unwrap();
    }

    // Warm both high-cardinality `code` (`SelectiveHashDirectory` + Bloom) and low-cardinality `grp` (`LowCardGroupedBitmap`).
    for _ in 0..3 {
        assert!(db
            .query("SELECT id FROM smfi_ins WHERE code = 'never_existed'", &[])
            .unwrap()
            .is_empty());
        assert!(!db
            .query("SELECT id FROM smfi_ins WHERE grp = 'G1'", &[])
            .unwrap()
            .is_empty());
    }

    // 1. Fast autocommit single-row INSERT after SMFI warmup MUST NEVER be missed by Bloom or point index!
    db.execute_params(
        "INSERT INTO smfi_ins VALUES ($1, $2, $3)",
        &[
            Value::Int4(301),
            Value::String("fresh_autocommit".to_string()),
            Value::String("G_NEW_AUTO".to_string()),
        ],
    )
    .unwrap();
    let r_auto = db
        .query("SELECT id FROM smfi_ins WHERE code = 'fresh_autocommit'", &[])
        .unwrap();
    assert_eq!(r_auto.len(), 1, "fast autocommit INSERT missed by warmed SMFI!");
    assert_eq!(r_auto[0].values[0], Value::Int4(301));
    let g_auto = db
        .query("SELECT id FROM smfi_ins WHERE grp = 'G_NEW_AUTO'", &[])
        .unwrap();
    assert_eq!(g_auto.len(), 1);

    // 2. Explicit session-transaction INSERT (`BEGIN ... INSERT ... COMMIT`) after SMFI warmup MUST NEVER be missed!
    let sid = db
        .create_session("postgres", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.execute_for_session(sid, "BEGIN").unwrap();
    db.execute_params_for_session(
        sid,
        "INSERT INTO smfi_ins VALUES ($1, $2, $3)",
        &[
            Value::Int4(302),
            Value::String("fresh_txn".to_string()),
            Value::String("G_NEW_TXN".to_string()),
        ],
    )
    .unwrap();
    db.execute_for_session(sid, "COMMIT").unwrap();

    let r_txn = db
        .query("SELECT id FROM smfi_ins WHERE code = 'fresh_txn'", &[])
        .unwrap();
    assert_eq!(r_txn.len(), 1, "transactional INSERT missed by warmed SMFI!");
    assert_eq!(r_txn[0].values[0], Value::Int4(302));

    // 3. Multi-row batch INSERT after re-warming SMFI MUST NEVER be missed!
    for _ in 0..3 {
        let _ = db
            .query("SELECT id FROM smfi_ins WHERE code = 'still_missing'", &[])
            .unwrap();
    }
    db.execute("INSERT INTO smfi_ins VALUES (303, 'fresh_batch_1', 'G0'), (304, 'fresh_batch_2', 'G1')")
        .unwrap();
    let r_batch = db
        .query("SELECT id FROM smfi_ins WHERE code = 'fresh_batch_2'", &[])
        .unwrap();
    assert_eq!(r_batch.len(), 1, "batch INSERT missed by warmed SMFI!");
    assert_eq!(r_batch[0].values[0], Value::Int4(304));
}

#[test]
fn smfi_v3_concurrent_m12_mixed_pk_select_and_fast_update_linearizability() {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());

    db.execute(
        "CREATE TABLE m12_accounts (
            aid INT PRIMARY KEY,
            bid INT NOT NULL,
            abalance BIGINT NOT NULL,
            filler CHAR(84) NOT NULL
        )",
    )
    .unwrap();

    for chunk_start in (1..=5_000_i32).step_by(500) {
        let chunk_end = (chunk_start + 499).min(5_000);
        let mut values_sql = String::with_capacity(48 * 500);
        for aid in chunk_start..=chunk_end {
            if !values_sql.is_empty() {
                values_sql.push(',');
            }
            values_sql.push_str(&format!("({aid}, 1, 1000, 'pad')"));
        }
        db.execute(&format!("INSERT INTO m12_accounts VALUES {values_sql}"))
            .unwrap();
    }

    // Warm SMFI `PagedTypedColumnSlice` on `abalance`.
    for aid in (1..=2_500_i32).step_by(100) {
        let rows = db
            .query_params("SELECT abalance FROM m12_accounts WHERE aid = $1", &[Value::Int4(aid)])
            .unwrap();
        assert_eq!(rows[0].values[0], Value::Int8(1_000));
    }

    let hits_before = match db
        .query(
            "SELECT point_proj_hits FROM pg_stat_smfi_tiers \
             WHERE table_name = 'm12_accounts' AND column_name = 'abalance'",
            &[],
        )
        .unwrap()
        .first()
        .map(|r| &r.values[0])
    {
        Some(Value::Int8(h)) => *h,
        other => panic!("expected PAGED_COLUMN_SLICE tier for abalance, got {other:?}"),
    };

    // Run 12 concurrent workers doing 80% PK projected SELECT + 20% fast autocommit PK UPDATE (`+1`).
    let barrier = Arc::new(std::sync::Barrier::new(12));
    let mut handles = Vec::with_capacity(12);
    for tid in 0..12_u64 {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            let mut updates_done = 0_i64;
            for step in 0..250_u64 {
                let aid = (((tid * 397 + step * 31) % 5_000) + 1) as i32;
                if step % 5 == 0 {
                    let n = db
                        .execute_params(
                            "UPDATE m12_accounts SET abalance = abalance + 1 WHERE aid = $1",
                            &[Value::Int4(aid)],
                        )
                        .unwrap();
                    assert_eq!(n, 1);
                    updates_done += 1;
                } else {
                    let rows = db
                        .query_params("SELECT abalance FROM m12_accounts WHERE aid = $1", &[Value::Int4(aid)])
                        .unwrap();
                    assert_eq!(rows.len(), 1);
                    match rows[0].values[0] {
                        Value::Int8(v) => assert!(v >= 1_000, "corrupted abalance {v}"),
                        ref other => panic!("unexpected value {other:?}"),
                    }
                }
            }
            updates_done
        }));
    }

    let total_updates: i64 = handles.into_iter().map(|h| h.join().unwrap()).sum();
    let sum_rows = db.query("SELECT SUM(abalance) FROM m12_accounts", &[]).unwrap();
    assert_eq!(
        sum_rows[0].values[0],
        Value::Int8(5_000 * 1_000 + total_updates),
        "exact balance conservation violated under concurrent M12!"
    );

    let hits_after = match db
        .query(
            "SELECT point_proj_hits FROM pg_stat_smfi_tiers \
             WHERE table_name = 'm12_accounts' AND column_name = 'abalance'",
            &[],
        )
        .unwrap()[0]
        .values[0]
    {
        Value::Int8(h) => h,
        ref other => panic!("unexpected hits {other:?}"),
    };
    assert!(
        hits_after > hits_before + 1_000,
        "SMFI PagedTypedColumnSlice was invalidated under concurrency! before={hits_before}, after={hits_after}"
    );
}

#[test]
fn tpcb_concurrent_commit_elision_current_timestamp_and_m4_desc_tight_art() {
    for (time_travel, elide) in [(true, true), (false, false)] {
        let dir = TempDir::new().unwrap();
        let mut cfg = Config::default();
        cfg.storage.path = Some(dir.path().to_path_buf());
        cfg.storage.time_travel_enabled = time_travel;
        cfg.storage.elide_latest_version = elide;
        let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());

        db.execute("CREATE TABLE tpcb_branches (bid INT PRIMARY KEY, bbalance BIGINT NOT NULL, filler CHAR(88))")
            .unwrap();
        db.execute(
            "CREATE TABLE tpcb_tellers (tid INT PRIMARY KEY, bid INT NOT NULL, tbalance BIGINT NOT NULL, filler CHAR(84))",
        )
        .unwrap();
        db.execute(
            "CREATE TABLE tpcb_accounts (aid INT PRIMARY KEY, bid INT NOT NULL, abalance BIGINT NOT NULL, filler CHAR(84))",
        )
        .unwrap();
        db.execute("CREATE TABLE tpcb_history (tid INT, bid INT, aid INT, delta BIGINT, mtime TIMESTAMP)")
            .unwrap();

        for bid in 1..=4_i32 {
            db.execute(&format!("INSERT INTO tpcb_branches VALUES ({bid}, 0, 'b')"))
                .unwrap();
        }
        for tid in 1..=16_i32 {
            db.execute(&format!(
                "INSERT INTO tpcb_tellers VALUES ({tid}, {}, 0, 't')",
                ((tid - 1) % 4) + 1
            ))
            .unwrap();
        }
        for aid in 1..=400_i32 {
            db.execute(&format!(
                "INSERT INTO tpcb_accounts VALUES ({aid}, {}, 0, 'a')",
                ((aid - 1) % 4) + 1
            ))
            .unwrap();
        }

        // If `time_travel` is enabled, pin a REPEATABLE READ session at the initial 0 state!
        let rr_sid = if time_travel {
            let sid = db
                .create_session("postgres", heliosdb_nano::session::IsolationLevel::RepeatableRead)
                .unwrap();
            db.execute_for_session(sid, "BEGIN ISOLATION LEVEL REPEATABLE READ")
                .unwrap();
            let init_b = db
                .query_params_for_session(sid, "SELECT SUM(bbalance) FROM tpcb_branches", &[])
                .unwrap();
            assert_eq!(init_b[0].values[0], Value::Int8(0));
            Some(sid)
        } else {
            None
        };

        // Spawn 8 concurrent TPC-B sessions executing the exact 5-statement transaction
        // (including `CURRENT_TIMESTAMP` in `INSERT INTO tpcb_history`)!
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let mut handles = Vec::with_capacity(8);
        for worker in 0..8_i32 {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let sid = db
                    .create_session("postgres", heliosdb_nano::session::IsolationLevel::ReadCommitted)
                    .unwrap();
                barrier.wait();
                let mut net_delta = 0_i64;
                for iter in 0..40_i32 {
                    let aid = ((worker * 47 + iter * 13) % 400) + 1;
                    let tid = ((worker * 7 + iter * 3) % 16) + 1;
                    let bid = ((tid - 1) % 4) + 1;
                    let delta = i64::from((iter % 11) - 5) * 10 + 1;

                    db.execute_for_session(sid, "BEGIN").unwrap();
                    db.execute_params_for_session(
                        sid,
                        "UPDATE tpcb_accounts SET abalance = abalance + $1 WHERE aid = $2",
                        &[Value::Int8(delta), Value::Int4(aid)],
                    )
                    .unwrap();
                    let raw = db
                        .query_params_for_session(
                            sid,
                            "SELECT abalance FROM tpcb_accounts WHERE aid = $1",
                            &[Value::Int4(aid)],
                        )
                        .unwrap();
                    assert_eq!(raw.len(), 1);
                    db.execute_params_for_session(
                        sid,
                        "UPDATE tpcb_tellers SET tbalance = tbalance + $1 WHERE tid = $2",
                        &[Value::Int8(delta), Value::Int4(tid)],
                    )
                    .unwrap();
                    db.execute_params_for_session(
                        sid,
                        "UPDATE tpcb_branches SET bbalance = bbalance + $1 WHERE bid = $2",
                        &[Value::Int8(delta), Value::Int4(bid)],
                    )
                    .unwrap();
                    db.execute_params_for_session(
                        sid,
                        "INSERT INTO tpcb_history (tid, bid, aid, delta, mtime) VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP)",
                        &[
                            Value::Int4(tid),
                            Value::Int4(bid),
                            Value::Int4(aid),
                            Value::Int8(delta),
                        ],
                    )
                    .unwrap();
                    db.execute_for_session(sid, "COMMIT").unwrap();
                    net_delta += delta;
                }
                net_delta
            }));
        }

        let expected_sum: i64 = handles.into_iter().map(|h| h.join().unwrap()).sum();

        // Verify pinned REPEATABLE READ snapshot STILL sees 0 across all 320 overwrite commits!
        if let Some(sid) = rr_sid {
            let rr_b = db
                .query_params_for_session(sid, "SELECT SUM(bbalance) FROM tpcb_branches", &[])
                .unwrap();
            assert_eq!(
                rr_b[0].values[0],
                Value::Int8(0),
                "REPEATABLE READ lost pre-image across multi-overwrite commits!"
            );
            db.execute_for_session(sid, "COMMIT").unwrap();
        }

        let sum_a = db.query("SELECT SUM(abalance) FROM tpcb_accounts", &[]).unwrap()[0].values[0].clone();
        let sum_t = db.query("SELECT SUM(tbalance) FROM tpcb_tellers", &[]).unwrap()[0].values[0].clone();
        let sum_b = db.query("SELECT SUM(bbalance) FROM tpcb_branches", &[]).unwrap()[0].values[0].clone();
        assert_eq!(sum_a, Value::Int8(expected_sum));
        assert_eq!(sum_t, Value::Int8(expected_sum));
        assert_eq!(sum_b, Value::Int8(expected_sum));

        let hist_cnt = db
            .query("SELECT COUNT(*) FROM tpcb_history WHERE mtime IS NOT NULL", &[])
            .unwrap();
        assert_eq!(hist_cnt[0].values[0], Value::Int8(8 * 40));

        // Verify M4-DESC tight-bound ART + projected batch fetch:
        let m4 = db
            .query_params(
                "SELECT aid, abalance FROM tpcb_accounts WHERE aid <= $1 ORDER BY aid DESC LIMIT 20",
                &[Value::Int4(257)],
            )
            .unwrap();
        assert_eq!(m4.len(), 20);
        for (idx, row) in m4.iter().enumerate() {
            assert_eq!(row.values[0], Value::Int4(257 - idx as i32));
        }
    }
}

#[test]
fn smfi3_low_card_exact_count_limit_disjunction_and_pk_range_pruning() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());

    db.execute(
        "CREATE TABLE w7_smfi_test (
            aid INT PRIMARY KEY,
            region_grp TEXT,
            payload TEXT NOT NULL
        )",
    )
    .unwrap();

    // Populate 4,000 rows:
    //  - aid % 10 == 0 => NULL (400 rows)
    //  - aid % 3 == 0  => 'us-west'
    //  - aid % 3 == 1  => 'eu-central'
    //  - aid % 3 == 2  => 'ap-south'
    let insert_sid = db
        .create_session("postgres", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.execute_for_session(insert_sid, "BEGIN").unwrap();
    for chunk_start in (1..=4_000_i32).step_by(200) {
        let mut sql = String::from("INSERT INTO w7_smfi_test VALUES ");
        let chunk_end = (chunk_start + 199).min(4_000);
        for aid in chunk_start..=chunk_end {
            if aid > chunk_start {
                sql.push_str(", ");
            }
            if aid % 10 == 0 {
                sql.push_str(&format!("({aid}, NULL, 'p-{aid}')"));
            } else {
                let reg = match aid % 3 {
                    0 => "'us-west'",
                    1 => "'eu-central'",
                    _ => "'ap-south'",
                };
                sql.push_str(&format!("({aid}, {reg}, 'p-{aid}')"));
            }
        }
        db.execute_for_session(insert_sid, &sql).unwrap();
    }
    db.execute_for_session(insert_sid, "COMMIT").unwrap();

    // Ground truth counters from simple arithmetic:
    let compute_expected = |rows: &[Option<String>]| -> (i64, i64, i64, i64, i64) {
        let mut us = 0;
        let mut nulls = 0;
        let mut us_or_null = 0;
        let mut us_le_1024 = 0;
        let mut null_le_1024 = 0;
        for (idx, reg) in rows.iter().enumerate() {
            let aid = idx as i32 + 1;
            let is_us = reg.as_deref() == Some("us-west");
            let is_null = reg.is_none();
            if is_us {
                us += 1;
                if aid <= 1024 {
                    us_le_1024 += 1;
                }
            }
            if is_null {
                nulls += 1;
                if aid <= 1024 {
                    null_le_1024 += 1;
                }
            }
            if is_us || is_null {
                us_or_null += 1;
            }
        }
        (us, nulls, us_or_null, us_le_1024, null_le_1024)
    };

    let mut ground: Vec<Option<String>> = (1..=4_000_i32)
        .map(|aid| {
            if aid % 10 == 0 {
                None
            } else {
                Some(
                    match aid % 3 {
                        0 => "us-west",
                        1 => "eu-central",
                        _ => "ap-south",
                    }
                    .to_string(),
                )
            }
        })
        .collect();

    let verify_all = |label: &str, ground: &[Option<String>]| {
        let (exp_us, exp_null, exp_or, exp_us_1024, exp_null_1024) = compute_expected(ground);
        // Repeat enough rounds so round 1..2 warms SMFI and round 3..4 hits hot LowCardGroupedBitmap!
        for _ in 0..3 {
            let c_us = db
                .query("SELECT COUNT(*) FROM w7_smfi_test WHERE region_grp = 'us-west'", &[])
                .unwrap();
            assert_eq!(c_us[0].values[0], Value::Int8(exp_us), "{label} COUNT(*) eq");

            let c_us_param = db
                .query_params(
                    "SELECT COUNT(*) FROM w7_smfi_test WHERE region_grp = $1",
                    &[Value::String("us-west".into())],
                )
                .unwrap();
            assert_eq!(
                c_us_param[0].values[0],
                Value::Int8(exp_us),
                "{label} COUNT(*) param eq"
            );

            let c_null = db
                .query("SELECT COUNT(*) FROM w7_smfi_test WHERE region_grp IS NULL", &[])
                .unwrap();
            assert_eq!(c_null[0].values[0], Value::Int8(exp_null), "{label} COUNT(*) IS NULL");

            let c_or = db
                .query(
                    "SELECT COUNT(*) FROM w7_smfi_test WHERE region_grp = 'us-west' OR region_grp IS NULL",
                    &[],
                )
                .unwrap();
            assert_eq!(c_or[0].values[0], Value::Int8(exp_or), "{label} COUNT(*) OR");

            let c_range = db
                .query(
                    "SELECT COUNT(*) FROM w7_smfi_test WHERE region_grp = 'us-west' AND aid <= 1024",
                    &[],
                )
                .unwrap();
            assert_eq!(c_range[0].values[0], Value::Int8(exp_us_1024), "{label} COUNT(*) range");

            let lim_us = db
                .query(
                    "SELECT aid FROM w7_smfi_test WHERE region_grp = 'us-west' LIMIT 15",
                    &[],
                )
                .unwrap();
            assert_eq!(lim_us.len(), 15.min(exp_us as usize), "{label} LIMIT eq");
            for r in &lim_us {
                let Value::Int4(aid) = r.values[0] else {
                    panic!("expected Int4 aid");
                };
                assert_eq!(ground[(aid - 1) as usize].as_deref(), Some("us-west"));
            }

            let lim_or = db
                .query(
                    "SELECT aid FROM w7_smfi_test WHERE region_grp IS NULL OR region_grp = 'eu-central' LIMIT 20",
                    &[],
                )
                .unwrap();
            assert_eq!(lim_or.len(), 20, "{label} LIMIT OR");
            for r in &lim_or {
                let Value::Int4(aid) = r.values[0] else {
                    panic!("expected Int4 aid");
                };
                let val = ground[(aid - 1) as usize].as_deref();
                assert!(val.is_none() || val == Some("eu-central"));
            }

            let proj_us = db
                .query_params(
                    "SELECT aid FROM w7_smfi_test WHERE region_grp = $1 AND aid <= 1024",
                    &[Value::String("us-west".into())],
                )
                .unwrap();
            assert_eq!(proj_us.len(), exp_us_1024 as usize, "{label} ART+SMFI eq");
            for r in &proj_us {
                let Value::Int4(aid) = r.values[0] else {
                    panic!("expected Int4 aid");
                };
                assert!(aid <= 1024);
                assert_eq!(ground[(aid - 1) as usize].as_deref(), Some("us-west"));
            }

            let proj_null = db
                .query(
                    "SELECT aid FROM w7_smfi_test WHERE region_grp IS NULL AND aid <= 1024",
                    &[],
                )
                .unwrap();
            assert_eq!(proj_null.len(), exp_null_1024 as usize, "{label} ART+SMFI IS NULL");
            for r in &proj_null {
                let Value::Int4(aid) = r.values[0] else {
                    panic!("expected Int4 aid");
                };
                assert!(aid <= 1024);
                assert!(ground[(aid - 1) as usize].is_none());
            }
        }
    };

    verify_all("initial", &ground);

    // Live mutations across value_groups & null_group must keep SMFI 100% linearizable:
    db.execute("UPDATE w7_smfi_test SET region_grp = NULL WHERE aid = 3")
        .unwrap();
    ground[2] = None;
    db.execute("UPDATE w7_smfi_test SET region_grp = 'us-west' WHERE aid = 10")
        .unwrap();
    ground[9] = Some("us-west".into());
    db.execute("UPDATE w7_smfi_test SET region_grp = 'ap-south' WHERE aid = 6")
        .unwrap();
    ground[5] = Some("ap-south".into());
    db.execute("DELETE FROM w7_smfi_test WHERE aid = 9 OR aid = 20")
        .unwrap();
    ground[8] = Some("deleted".into());
    ground[19] = Some("deleted".into());

    verify_all("post-mutation", &ground);

    // Cross-type literal matching and runtime error preservation across SMFI COUNT(*)/LIMIT/OR paths:
    let cross = db
        .query("SELECT COUNT(*) FROM w7_smfi_test WHERE aid = '1'", &[])
        .unwrap();
    assert_eq!(cross[0].values[0], Value::Int8(1));
    assert!(
        db.query(
            "SELECT COUNT(*) FROM w7_smfi_test WHERE (1 / 0) = 1 AND region_grp = 'nonexistent'",
            &[]
        )
        .is_err(),
        "division by zero must never be swallowed by SMFI COUNT(*) short-circuit"
    );
    assert!(
        db.query(
            "SELECT aid FROM w7_smfi_test WHERE (1 / 0) = 1 AND region_grp = 'nonexistent' LIMIT 5",
            &[]
        )
        .is_err(),
        "division by zero must never be swallowed by SMFI LIMIT short-circuit"
    );
    assert!(
        db.query(
            "SELECT COUNT(*) FROM w7_smfi_test WHERE (1 / 0) = 1 OR region_grp = 'nonexistent'",
            &[]
        )
        .is_err(),
        "division by zero must never be swallowed by SMFI OR short-circuit"
    );
}

#[test]
fn contended_tpcb_striped_condvar_and_flag_only_dirty_tracker() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());

    db.execute("CREATE TABLE ct_branches (bid INT PRIMARY KEY, bbalance BIGINT NOT NULL, filler CHAR(88))")
        .unwrap();
    db.execute(
        "CREATE TABLE ct_tellers (tid INT PRIMARY KEY, bid INT NOT NULL, tbalance BIGINT NOT NULL, filler CHAR(84))",
    )
    .unwrap();
    db.execute(
        "CREATE TABLE ct_accounts (aid INT PRIMARY KEY, bid INT NOT NULL, abalance BIGINT NOT NULL, filler CHAR(84))",
    )
    .unwrap();
    db.execute("CREATE TABLE ct_history (tid INT, bid INT, aid INT, delta BIGINT, mtime TIMESTAMP)")
        .unwrap();

    for bid in 1..=4_i32 {
        db.execute(&format!("INSERT INTO ct_branches VALUES ({bid}, 0, 'b')"))
            .unwrap();
    }
    for tid in 1..=16_i32 {
        db.execute(&format!(
            "INSERT INTO ct_tellers VALUES ({tid}, {}, 0, 't')",
            ((tid - 1) % 4) + 1
        ))
        .unwrap();
    }
    for aid in 1..=2_000_i32 {
        db.execute(&format!(
            "INSERT INTO ct_accounts VALUES ({aid}, {}, 0, 'a')",
            ((aid - 1) % 4) + 1
        ))
        .unwrap();
    }

    const THREADS: usize = 16;
    const TXNS_PER_THREAD: usize = 30;
    let barrier = Arc::new(Barrier::new(THREADS));
    let mut handles = Vec::with_capacity(THREADS);

    for t in 0..THREADS {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let sid = db
                .create_session("postgres", heliosdb_nano::session::IsolationLevel::ReadCommitted)
                .unwrap();
            db.execute_for_session(sid, "SET synchronous_commit = off").unwrap();
            barrier.wait();
            let mut sum_delta = 0_i64;
            for step in 0..TXNS_PER_THREAD {
                let aid = (((t * 173 + step * 37) % 2_000) + 1) as i32;
                let tid = ((t + step) % 16 + 1) as i32;
                let bid = ((t + step) % 4 + 1) as i32;
                let delta = ((t + step) % 11) as i64 - 5;

                db.execute_for_session(sid, "BEGIN").unwrap();
                db.execute_params_for_session(
                    sid,
                    "UPDATE ct_accounts SET abalance = abalance + $1 WHERE aid = $2",
                    &[Value::Int8(delta), Value::Int4(aid)],
                )
                .unwrap();
                let ab = db
                    .query_params_for_session(
                        sid,
                        "SELECT abalance FROM ct_accounts WHERE aid = $1",
                        &[Value::Int4(aid)],
                    )
                    .unwrap();
                assert_eq!(ab.len(), 1);
                db.execute_params_for_session(
                    sid,
                    "UPDATE ct_tellers SET tbalance = tbalance + $1 WHERE tid = $2",
                    &[Value::Int8(delta), Value::Int4(tid)],
                )
                .unwrap();
                db.execute_params_for_session(
                    sid,
                    "UPDATE ct_branches SET bbalance = bbalance + $1 WHERE bid = $2",
                    &[Value::Int8(delta), Value::Int4(bid)],
                )
                .unwrap();
                db.execute_params_for_session(
                    sid,
                    "INSERT INTO ct_history VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP)",
                    &[Value::Int4(tid), Value::Int4(bid), Value::Int4(aid), Value::Int8(delta)],
                )
                .unwrap();
                db.execute_for_session(sid, "COMMIT").unwrap();
                sum_delta += delta;
            }
            sum_delta
        }));
    }

    let expected_sum: i64 = handles.into_iter().map(|h| h.join().unwrap()).sum();
    let sum_a = db.query("SELECT SUM(abalance) FROM ct_accounts", &[]).unwrap()[0].values[0].clone();
    let sum_t = db.query("SELECT SUM(tbalance) FROM ct_tellers", &[]).unwrap()[0].values[0].clone();
    let sum_b = db.query("SELECT SUM(bbalance) FROM ct_branches", &[]).unwrap()[0].values[0].clone();
    assert_eq!(sum_a, Value::Int8(expected_sum));
    assert_eq!(sum_t, Value::Int8(expected_sum));
    assert_eq!(sum_b, Value::Int8(expected_sum));

    let hist_cnt = db
        .query("SELECT COUNT(*) FROM ct_history WHERE mtime IS NOT NULL", &[])
        .unwrap();
    assert_eq!(hist_cnt[0].values[0], Value::Int8((THREADS * TXNS_PER_THREAD) as i64));
    assert!(db.is_dirty());
}

#[test]
fn tpcb_pgwire_32_clients_small_worker_pool_no_starvation() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());

    db.execute("CREATE TABLE st_branches (bid INT PRIMARY KEY, bbalance BIGINT NOT NULL, filler CHAR(88))")
        .unwrap();
    db.execute(
        "CREATE TABLE st_tellers (tid INT PRIMARY KEY, bid INT NOT NULL, tbalance BIGINT NOT NULL, filler CHAR(84))",
    )
    .unwrap();
    db.execute(
        "CREATE TABLE st_accounts (aid INT PRIMARY KEY, bid INT NOT NULL, abalance BIGINT NOT NULL, filler CHAR(84))",
    )
    .unwrap();
    db.execute("CREATE TABLE st_history (tid INT, bid INT, aid INT, delta BIGINT)")
        .unwrap();

    for bid in 1..=8_i32 {
        db.execute(&format!("INSERT INTO st_branches VALUES ({bid}, 0, 'b')"))
            .unwrap();
    }
    for tid in 1..=32_i32 {
        db.execute(&format!(
            "INSERT INTO st_tellers VALUES ({tid}, {}, 0, 't')",
            ((tid - 1) % 8) + 1
        ))
        .unwrap();
    }
    for aid in 1..=400_i32 {
        db.execute(&format!(
            "INSERT INTO st_accounts VALUES ({aid}, {}, 0, 'a')",
            ((aid - 1) % 8) + 1
        ))
        .unwrap();
    }

    // Small 4-worker server runtime with 32 concurrent contending PGWire clients:
    // without `off_worker` in `LockManager::acquire_lock`, contended waiters pin
    // async worker threads and starve the lock-holder's `INSERT`/`COMMIT` packets.
    heliosdb_nano::runtime_offload::enable_for_server();
    let srv_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let port = srv_rt.block_on(serve_pg(Arc::clone(&db)));

    let cli_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();

    let net_delta = cli_rt.block_on(async {
        let mut joins = Vec::with_capacity(32);
        let ready = Arc::new(tokio::sync::Barrier::new(32));
        for w in 0..32_usize {
            let ready = Arc::clone(&ready);
            let conn_str = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres");
            joins.push(tokio::spawn(async move {
                let (c, conn) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls).await.unwrap();
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                c.batch_execute("SET synchronous_commit = off").await.unwrap();
                let s_ua = c
                    .prepare("UPDATE st_accounts SET abalance = abalance + $1 WHERE aid = $2")
                    .await
                    .unwrap();
                let s_sa = c
                    .prepare("SELECT abalance FROM st_accounts WHERE aid = $1")
                    .await
                    .unwrap();
                let s_ut = c
                    .prepare("UPDATE st_tellers SET tbalance = tbalance + $1 WHERE tid = $2")
                    .await
                    .unwrap();
                let s_ub = c
                    .prepare("UPDATE st_branches SET bbalance = bbalance + $1 WHERE bid = $2")
                    .await
                    .unwrap();
                let s_ih = c
                    .prepare("INSERT INTO st_history VALUES ($1, $2, $3, $4)")
                    .await
                    .unwrap();
                ready.wait().await;
                let mut sum = 0_i64;
                for step in 0..8_usize {
                    let aid = i32::try_from(((w * 29 + step * 17) % 400) + 1).unwrap();
                    let tid = i32::try_from(((w + step) % 32) + 1).unwrap();
                    let bid = ((tid - 1) / 4) + 1;
                    let delta = if step % 2 == 0 { 11_i64 } else { -3_i64 };
                    c.batch_execute("BEGIN").await.unwrap();
                    c.execute(&s_ua, &[&delta, &aid]).await.unwrap();
                    let row = c.query_one(&s_sa, &[&aid]).await.unwrap();
                    let _: i64 = row.get(0);
                    c.execute(&s_ut, &[&delta, &tid]).await.unwrap();
                    c.execute(&s_ub, &[&delta, &bid]).await.unwrap();
                    c.execute(&s_ih, &[&tid, &bid, &aid, &delta]).await.unwrap();
                    c.batch_execute("COMMIT").await.unwrap();
                    sum += delta;
                }
                sum
            }));
        }
        let mut total = 0_i64;
        for j in joins {
            total += j.await.unwrap();
        }
        total
    });

    let sum_a = db.query("SELECT SUM(abalance) FROM st_accounts", &[]).unwrap()[0].values[0].clone();
    let sum_t = db.query("SELECT SUM(tbalance) FROM st_tellers", &[]).unwrap()[0].values[0].clone();
    let sum_b = db.query("SELECT SUM(bbalance) FROM st_branches", &[]).unwrap()[0].values[0].clone();
    assert_eq!(sum_a, Value::Int8(net_delta));
    assert_eq!(sum_t, Value::Int8(net_delta));
    assert_eq!(sum_b, Value::Int8(net_delta));
    let hist = db.query("SELECT COUNT(*), SUM(delta) FROM st_history", &[]).unwrap();
    assert_eq!(hist[0].values[0], Value::Int8(32 * 8));
    assert_eq!(hist[0].values[1], Value::Int8(net_delta));
}
