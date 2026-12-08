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

#[test]
fn wave8_rc_pk_update_and_select_do_not_stall_on_secondary_index_removals() {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());
    db.execute("CREATE TABLE w8_sec (aid INT PRIMARY KEY, grp INT NOT NULL, bal BIGINT NOT NULL)")
        .unwrap();
    db.execute("CREATE INDEX idx_w8_sec_grp ON w8_sec(grp)").unwrap();
    for aid in 1..=200_i32 {
        db.execute(&format!("INSERT INTO w8_sec VALUES ({aid}, {}, 100)", (aid % 5) + 1))
            .unwrap();
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let port = rt.block_on(serve_pg(Arc::clone(&db)));
    let conn_str = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres");

    rt.block_on(async {
        let (holder, h_conn) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = h_conn.await;
        });
        // Hold an uncommitted secondary-index removal (aid = 1: grp changes 2 -> 99; PK unchanged).
        holder.batch_execute("BEGIN").await.unwrap();
        holder
            .execute("UPDATE w8_sec SET grp = 99 WHERE aid = 1", &[])
            .await
            .unwrap();

        // Other connections updating/reading disjoint PKs should see committed rows cleanly.
        let mut workers = Vec::new();
        for w in 0..8_i32 {
            let cs = conn_str.clone();
            workers.push(tokio::spawn(async move {
                let (c, conn) = tokio_postgres::connect(&cs, tokio_postgres::NoTls).await.unwrap();
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                let upd = c
                    .prepare("UPDATE w8_sec SET bal = bal + $1 WHERE aid = $2")
                    .await
                    .unwrap();
                let sel = c.prepare("SELECT bal FROM w8_sec WHERE aid = $1").await.unwrap();
                for step in 0..5_i32 {
                    let aid = 2 + ((w * 7 + step) % 198);
                    c.batch_execute("BEGIN").await.unwrap();
                    c.execute(&upd, &[&5_i64, &aid]).await.unwrap();
                    let bal: i64 = c.query_one(&sel, &[&aid]).await.unwrap().get(0);
                    assert!(bal >= 105);
                    c.batch_execute("COMMIT").await.unwrap();
                }
            }));
        }
        for j in workers {
            j.await.unwrap();
        }

        // Uncommitted secondary-index value must not leak to other readers, and PK change arms fallback.
        let (reader, r_conn) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = r_conn.await;
        });
        let seen_uncommitted = reader
            .query("SELECT aid FROM w8_sec WHERE grp = 99", &[])
            .await
            .unwrap();
        assert!(seen_uncommitted.is_empty());

        holder.batch_execute("COMMIT").await.unwrap();
        let seen_committed = reader
            .query("SELECT aid FROM w8_sec WHERE grp = 99", &[])
            .await
            .unwrap();
        assert_eq!(seen_committed.len(), 1);
        assert_eq!(seen_committed[0].get::<_, i32>(0), 1);

        // Changing a PK in an uncommitted txn must keep RC isolation accurate (miss returns 0 rows / falls back).
        holder.batch_execute("BEGIN").await.unwrap();
        holder
            .execute("UPDATE w8_sec SET aid = 999 WHERE aid = 1", &[])
            .await
            .unwrap();
        let old_pk_sel = reader.prepare("SELECT bal FROM w8_sec WHERE aid = $1").await.unwrap();
        let before_commit = reader.query(&old_pk_sel, &[&1_i32]).await.unwrap();
        assert_eq!(before_commit.len(), 1);
        holder.batch_execute("COMMIT").await.unwrap();
        let after_commit_old = reader.query(&old_pk_sel, &[&1_i32]).await.unwrap();
        assert!(after_commit_old.is_empty());
        let after_commit_new = reader.query(&old_pk_sel, &[&999_i32]).await.unwrap();
        assert_eq!(after_commit_new.len(), 1);
    });
}

#[test]
fn wave8_unsynced_batch_combiner_preserves_monotonic_counters_across_reopen() {
    let dir = TempDir::new().unwrap();
    {
        let mut cfg = Config::default();
        cfg.storage.path = Some(dir.path().to_path_buf());
        let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
        db.execute("CREATE TABLE w8_comb (id SERIAL PRIMARY KEY, worker INT NOT NULL, v INT NOT NULL)")
            .unwrap();

        heliosdb_nano::runtime_offload::enable_for_server();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let port = rt.block_on(serve_pg(Arc::clone(&db)));
        let conn_str = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres");

        rt.block_on(async {
            let ready = Arc::new(tokio::sync::Barrier::new(16));
            let mut joins = Vec::with_capacity(16);
            for w in 0..16_i32 {
                let cs = conn_str.clone();
                let ready = Arc::clone(&ready);
                joins.push(tokio::spawn(async move {
                    let (c, conn) = tokio_postgres::connect(&cs, tokio_postgres::NoTls).await.unwrap();
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    c.batch_execute("SET synchronous_commit = off").await.unwrap();
                    let ins = c
                        .prepare("INSERT INTO w8_comb (worker, v) VALUES ($1, $2)")
                        .await
                        .unwrap();
                    ready.wait().await;
                    for step in 0..25_i32 {
                        c.execute(&ins, &[&w, &step]).await.unwrap();
                    }
                }));
            }
            for j in joins {
                j.await.unwrap();
            }
        });
        let rows = db.query("SELECT COUNT(*), MAX(id) FROM w8_comb", &[]).unwrap();
        assert_eq!(rows[0].values[0], Value::Int8(400));
    }

    // Reopen and verify row counter persisted monotonically with no ID collisions.
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    let db2 = EmbeddedDatabase::with_config(cfg).unwrap();
    for step in 0..10_i32 {
        db2.execute(&format!("INSERT INTO w8_comb (worker, v) VALUES (99, {step})"))
            .unwrap();
    }
    let rows = db2
        .query("SELECT COUNT(*), MIN(id), MAX(id) FROM w8_comb", &[])
        .unwrap();
    assert_eq!(rows[0].values[0], Value::Int8(410));
    assert_eq!(rows[0].values[1], Value::Int4(1));
    assert_eq!(rows[0].values[2], Value::Int4(410));
}

#[test]
fn wave8_m4_desc_secidx_exact_range_and_prefix_decode() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    db.execute("CREATE TABLE w8_m4 (aid INT PRIMARY KEY, bid INT NOT NULL, score INT, pad TEXT)")
        .unwrap();
    db.execute("CREATE INDEX idx_w8_m4_score ON w8_m4(score)").unwrap();
    for aid in 1..=2500_i32 {
        if aid % 10 == 0 {
            db.execute(&format!(
                "INSERT INTO w8_m4 VALUES ({aid}, {}, NULL, 'n')",
                (aid % 7) + 1
            ))
            .unwrap();
        } else {
            let score = (aid * 37) % 2000;
            db.execute(&format!(
                "INSERT INTO w8_m4 VALUES ({aid}, {}, {score}, 'r{aid}')",
                (aid % 7) + 1
            ))
            .unwrap();
        }
    }

    let got_range = db
        .query(
            "SELECT aid, bid, score FROM w8_m4 WHERE score >= 200 AND score <= 1500 ORDER BY score DESC, aid ASC LIMIT 20",
            &[],
        )
        .unwrap();
    assert_eq!(got_range.len(), 20);
    for r in &got_range {
        match r.values[2] {
            Value::Int4(s) => assert!((200..=1500).contains(&s)),
            ref other => panic!("unexpected score in exact bound range: {other:?}"),
        }
    }

    // Exercise residual-elided DESC Top-K with ScanDecodeHint::Prefix (`aid, bid` prefix columns) and nullable upper bound.
    let got_desc = db
        .query(
            "SELECT aid, bid FROM w8_m4 WHERE score < 500 ORDER BY score DESC LIMIT 20",
            &[],
        )
        .unwrap();
    assert_eq!(got_desc.len(), 20);
    let check_ids = db
        .query(
            "SELECT aid FROM w8_m4 WHERE score IS NOT NULL AND score < 500 ORDER BY score DESC LIMIT 20",
            &[],
        )
        .unwrap();
    // Same top 20 scores (< 500, no NULLs leaked into DESC scan).
    let got_aids: Vec<Value> = got_desc.iter().map(|r| r.values[0].clone()).collect();
    let expected_aids: Vec<Value> = check_ids.iter().map(|r| r.values[0].clone()).collect();
    assert_eq!(got_aids.len(), expected_aids.len());
    for aid_val in &got_aids {
        let score_row = db
            .query(&format!("SELECT score FROM w8_m4 WHERE aid = {aid_val}"), &[])
            .unwrap();
        match score_row[0].values[0] {
            Value::Int4(s) => assert!(s < 500),
            ref other => panic!("NULL or unexpected score leaked into DESC exact bound: {other:?}"),
        }
    }
}

#[test]
fn wave8_copy_direct_casting_and_atomic_23505_rollback() {
    use bytes::Bytes;
    use futures::{pin_mut, SinkExt};

    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());
    db.execute(
        "CREATE TABLE w8_copy (id BIGINT PRIMARY KEY, s SMALLINT, i INT, f4 REAL, f8 DOUBLE PRECISION, flag BOOLEAN, code CHAR(6), tag TEXT)",
    )
    .unwrap();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let port = rt.block_on(serve_pg(Arc::clone(&db)));
    let conn_str = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres");

    rt.block_on(async {
        let (client, conn) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let sink = client.copy_in("COPY w8_copy FROM STDIN").await.unwrap();
        pin_mut!(sink);
        sink.as_mut()
            .send(Bytes::from_static(
                b"1\t -12 \t42\t1.5\t2.25\tt\tab\thello\n2\t300\t99\t-0.5\t8.5\tNO\t\t\\N\n",
            ))
            .await
            .unwrap();
        let inserted = sink.finish().await.unwrap();
        assert_eq!(inserted, 2);

        let r1 = client
            .query_one("SELECT s, i, f4, f8, flag, code, tag FROM w8_copy WHERE id = 1", &[])
            .await
            .unwrap();
        assert_eq!(r1.get::<_, i16>(0), -12);
        assert_eq!(r1.get::<_, i32>(1), 42);
        assert!((r1.get::<_, f32>(2) - 1.5).abs() < 1e-6);
        assert!((r1.get::<_, f64>(3) - 2.25).abs() < 1e-12);
        assert!(r1.get::<_, bool>(4));
        assert_eq!(r1.get::<_, &str>(5), "ab    ");
        assert_eq!(r1.get::<_, &str>(6), "hello");

        let r2 = client
            .query_one("SELECT flag, code, tag FROM w8_copy WHERE id = 2", &[])
            .await
            .unwrap();
        assert!(!r2.get::<_, bool>(0));
        assert_eq!(r2.get::<_, &str>(1), "      ");
        assert!(r2.get::<_, Option<String>>(2).is_none());

        // Atomic intra-batch 23505 rollback: row 10 followed by duplicate 10 leaves zero partial rows/claims.
        let bad_sink = client.copy_in("COPY w8_copy FROM STDIN").await.unwrap();
        pin_mut!(bad_sink);
        bad_sink
            .as_mut()
            .send(Bytes::from_static(
                b"10\t1\t1\t1\t1\t1\ta\tx\n10\t2\t2\t2\t2\t0\tb\ty\n",
            ))
            .await
            .unwrap();
        let err = bad_sink.finish().await.unwrap_err();
        let sqlstate = err.code().map(|c| c.code().to_string());
        assert_eq!(sqlstate.as_deref(), Some("23505"));

        // Key 10 must NOT remain claimed after the rolled-back COPY.
        client
            .execute(
                "INSERT INTO w8_copy VALUES (10, 1, 2, 3.0, 4.0, true, 'ok', 'after')",
                &[],
            )
            .await
            .unwrap();
        let cnt: i64 = client
            .query_one("SELECT COUNT(*) FROM w8_copy", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(cnt, 3);
    });
}

#[test]
fn wave8_small_txn_preserves_smfi_dict_and_scalar_slices() {
    use bytes::Bytes;
    use futures::{pin_mut, SinkExt};

    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());
    db.execute(
        "CREATE TABLE w8_smfi (id INT PRIMARY KEY, grp INT NOT NULL, cat VARCHAR(32) NOT NULL, val INT NOT NULL)",
    )
    .unwrap();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let port = rt.block_on(serve_pg(Arc::clone(&db)));
    let conn_str = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres");

    rt.block_on(async {
        let (c, conn) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let sink = c.copy_in("COPY w8_smfi FROM STDIN").await.unwrap();
        pin_mut!(sink);
        let mut payload = String::with_capacity(128 * 1024);
        for id in 1..=4_200_i32 {
            payload.push_str(&format!("{id}\t{}\tcat_{}\t{}\n", id % 10, id % 6, id * 3));
        }
        sink.as_mut().send(Bytes::from(payload)).await.unwrap();
        assert_eq!(sink.finish().await.unwrap(), 4_200);

        // Warm up LowCardGroupedBitmap (`WHERE cat = 'cat_2'`) plus `PagedScalarColumn`
        // + `PagedDictColumn` (`WHERE id = $1` selecting both `cat` and `val` across >= 20 rows).
        for _ in 0..24 {
            let res = c
                .query(
                    "SELECT id, cat, val FROM w8_smfi WHERE cat = 'cat_2' LIMIT 20",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(res.len(), 20);
        }
        let sel_pk = c.prepare("SELECT cat, val FROM w8_smfi WHERE id = $1").await.unwrap();
        for probe_id in 500..524_i32 {
            let r = c.query_one(&sel_pk, &[&probe_id]).await.unwrap();
            assert_eq!(r.get::<_, &str>(0), format!("cat_{}", probe_id % 6));
        }

        c.batch_execute("SET synchronous_commit = off").await.unwrap();
        let upd = c
            .prepare("UPDATE w8_smfi SET val = val + $1 WHERE id = $2")
            .await
            .unwrap();
        // Pick an id with `cat = 'cat_2'` (`id = 2`: `2 % 6 == 2`).
        c.batch_execute("BEGIN").await.unwrap();
        c.execute(&upd, &[&77_i32, &2_i32]).await.unwrap();
        c.batch_execute("COMMIT").await.unwrap();

        let row = c.query_one(&sel_pk, &[&2_i32]).await.unwrap();
        assert_eq!(row.get::<_, &str>(0), "cat_2");
        assert_eq!(row.get::<_, i32>(1), 2 * 3 + 77);

        let top = c
            .query(
                "SELECT id, cat, val FROM w8_smfi WHERE cat = 'cat_2' LIMIT 20",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(top.len(), 20);
        let row2 = top.iter().find(|r| r.get::<_, i32>(0) == 2).unwrap();
        assert_eq!(row2.get::<_, &str>(1), "cat_2");
        assert_eq!(row2.get::<_, i32>(2), 2 * 3 + 77);

        let tiers_before = c
            .query(
                "SELECT column_name, index_tier, point_proj_hits FROM pg_stat_smfi_tiers WHERE table_name = 'w8_smfi' ORDER BY column_name",
                &[],
            )
            .await
            .unwrap();
        let val_row_before = tiers_before
            .iter()
            .find(|r| r.get::<_, &str>(0) == "val")
            .expect("val tier snapshot present after small txn");
        assert_ne!(val_row_before.get::<_, &str>(1), "Learning");
        let val_hits_before: i64 = val_row_before.get(2);
        assert!(val_hits_before > 0, "SMFI val slice must remain active across small txn commit");

        // Probe fresh unseen row ids + parameterized low-card LIMIT 20 (bypasses ResultCache & RowCache).
        for fresh_id in 800..804_i32 {
            let r = c.query_one(&sel_pk, &[&fresh_id]).await.unwrap();
            assert_eq!(r.get::<_, &str>(0), format!("cat_{}", fresh_id % 6));
            assert_eq!(r.get::<_, i32>(1), fresh_id * 3);
        }
        let top2 = c
            .query(
                "SELECT id, cat, val FROM w8_smfi WHERE cat = $1 LIMIT 20",
                &[&"cat_3"],
            )
            .await
            .unwrap();
        assert_eq!(top2.len(), 20);
        let tiers_after = c
            .query(
                "SELECT column_name, index_tier, point_proj_hits FROM pg_stat_smfi_tiers WHERE table_name = 'w8_smfi' ORDER BY column_name",
                &[],
            )
            .await
            .unwrap();
        let val_row_after = tiers_after
            .iter()
            .find(|r| r.get::<_, &str>(0) == "val")
            .expect("val tier snapshot present after post-txn queries");
        assert_ne!(val_row_after.get::<_, &str>(1), "Learning");
        let val_hits_after: i64 = val_row_after.get(2);
        assert!(val_hits_after > val_hits_before);
    });
}

#[test]
fn wave9_escrow_32_thread_sum_conservation_with_rollbacks() {
    use heliosdb_nano::session::IsolationLevel;
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

    let mut cfg = Config::default();
    cfg.storage.memory_only = true;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
    db.execute("CREATE TABLE esc_branches (bid INT PRIMARY KEY, bbalance INT NOT NULL)")
        .unwrap();
    db.execute("CREATE TABLE esc_tellers (tid INT PRIMARY KEY, tbalance INT NOT NULL)")
        .unwrap();
    db.execute("CREATE TABLE esc_accounts (aid INT PRIMARY KEY, abalance INT NOT NULL)")
        .unwrap();

    db.execute("INSERT INTO esc_branches VALUES (1, 0)").unwrap();
    for tid in 1..=10_i32 {
        db.execute_params("INSERT INTO esc_tellers VALUES ($1, 0)", &[Value::Int4(tid)])
            .unwrap();
    }
    for aid in 1..=200_i32 {
        db.execute_params("INSERT INTO esc_accounts VALUES ($1, 1000)", &[Value::Int4(aid)])
            .unwrap();
    }

    const THREADS: usize = 32;
    const TXNS_PER_THREAD: usize = 80;
    let barrier = Arc::new(Barrier::new(THREADS));
    let expected_delta_sum = Arc::new(AtomicI64::new(0));
    let committed_txns = Arc::new(AtomicUsize::new(0));

    let mut handles = Vec::with_capacity(THREADS);
    for t_idx in 0..THREADS {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        let expected_delta_sum = Arc::clone(&expected_delta_sum);
        let committed_txns = Arc::clone(&committed_txns);
        handles.push(thread::spawn(move || {
            let sid = db
                .create_session(&format!("escrow_w_{t_idx}"), IsolationLevel::ReadCommitted)
                .unwrap();
            db.execute_in_session(sid, "SET synchronous_commit = off").unwrap();
            barrier.wait();

            let mut local_sum = 0_i64;
            let mut local_commits = 0_usize;
            for iter in 0..TXNS_PER_THREAD {
                let aid = ((t_idx * 13 + iter * 7) % 200 + 1) as i32;
                let tid = ((t_idx + iter) % 10 + 1) as i32;
                let delta = (((t_idx + iter) % 20 + 1) as i32) * if (t_idx + iter) % 2 == 0 { 3 } else { -2 };

                db.begin_transaction_for_session(sid).unwrap();
                let u_a = db
                    .execute_params_for_session(
                        sid,
                        "UPDATE esc_accounts SET abalance = abalance + $1 WHERE aid = $2",
                        &[Value::Int4(delta), Value::Int4(aid)],
                    )
                    .unwrap();
                assert_eq!(u_a, 1);

                let (rows, _) = db
                    .query_with_columns_for_session(
                        sid,
                        &format!("SELECT abalance FROM esc_accounts WHERE aid = {aid}"),
                    )
                    .unwrap();
                assert_eq!(rows.len(), 1);

                let u_t = db
                    .execute_params_for_session(
                        sid,
                        "UPDATE esc_tellers SET tbalance = tbalance + $1 WHERE tid = $2",
                        &[Value::Int4(delta), Value::Int4(tid)],
                    )
                    .unwrap();
                assert_eq!(u_t, 1);

                // Every worker hammers the single shared hot row `bid = 1`.
                let u_b = db
                    .execute_params_for_session(
                        sid,
                        "UPDATE esc_branches SET bbalance = bbalance + $1 WHERE bid = $2",
                        &[Value::Int4(delta), Value::Int4(1)],
                    )
                    .unwrap();
                assert_eq!(u_b, 1);

                if iter % 5 == 4 {
                    db.rollback_transaction_for_session(sid).unwrap();
                } else {
                    db.commit_transaction_for_session(sid).unwrap();
                    local_sum += i64::from(delta);
                    local_commits += 1;
                }
            }
            expected_delta_sum.fetch_add(local_sum, Ordering::Relaxed);
            committed_txns.fetch_add(local_commits, Ordering::Relaxed);
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    let expected_delta = expected_delta_sum.load(Ordering::Relaxed);
    assert_eq!(
        committed_txns.load(Ordering::Relaxed),
        THREADS * (TXNS_PER_THREAD - TXNS_PER_THREAD / 5)
    );

    let bsum = match db
        .query("SELECT bbalance FROM esc_branches WHERE bid = 1", &[])
        .unwrap()[0]
        .values[0]
    {
        Value::Int4(v) => i64::from(v),
        Value::Int8(v) => v,
        ref other => panic!("unexpected bbalance: {other:?}"),
    };
    let tsum = match db.query("SELECT SUM(tbalance) FROM esc_tellers", &[]).unwrap()[0].values[0] {
        Value::Int8(v) => v,
        Value::Int4(v) => i64::from(v),
        ref other => panic!("unexpected tsum: {other:?}"),
    };
    let asum = match db.query("SELECT SUM(abalance) FROM esc_accounts", &[]).unwrap()[0].values[0] {
        Value::Int8(v) => v,
        Value::Int4(v) => i64::from(v),
        ref other => panic!("unexpected asum: {other:?}"),
    };
    assert_eq!(bsum, expected_delta, "branch hot row must match committed escrow sum");
    assert_eq!(tsum, expected_delta, "tellers sum must match committed escrow sum");
    assert_eq!(
        asum,
        200_000 + expected_delta,
        "accounts sum must conserve total balance"
    );
}

#[test]
fn wave9_escrow_read_your_own_delta_under_contention() {
    use heliosdb_nano::session::IsolationLevel;

    let mut cfg = Config::default();
    cfg.storage.memory_only = true;
    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    db.execute("CREATE TABLE esc_ryow (id INT PRIMARY KEY, bal BIGINT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO esc_ryow VALUES (1, 1000)").unwrap();

    let s1 = db.create_session("ryow_1", IsolationLevel::ReadCommitted).unwrap();
    let s2 = db.create_session("ryow_2", IsolationLevel::ReadCommitted).unwrap();

    db.begin_transaction_for_session(s1).unwrap();
    db.begin_transaction_for_session(s2).unwrap();

    assert_eq!(
        db.execute_params_for_session(
            s1,
            "UPDATE esc_ryow SET bal = bal + $1 WHERE id = $2",
            &[Value::Int8(50), Value::Int4(1)],
        )
        .unwrap(),
        1
    );
    // Second concurrent escrow claim on the same row must succeed immediately.
    assert_eq!(
        db.execute_params_for_session(
            s2,
            "UPDATE esc_ryow SET bal = bal - $1 WHERE id = $2",
            &[Value::Int8(20), Value::Int4(1)],
        )
        .unwrap(),
        1
    );

    // Non-blocking own-read SELECT inside both open transactions.
    let r1 = db
        .query_with_columns_for_session(s1, "SELECT bal FROM esc_ryow WHERE id = 1")
        .unwrap()
        .0;
    let r2 = db
        .query_with_columns_for_session(s2, "SELECT bal FROM esc_ryow WHERE id = 1")
        .unwrap()
        .0;
    assert_eq!(r1[0].values[0], Value::Int8(1050));
    assert_eq!(r2[0].values[0], Value::Int8(980));

    db.commit_transaction_for_session(s1).unwrap();
    db.commit_transaction_for_session(s2).unwrap();

    let final_rows = db.query("SELECT bal FROM esc_ryow WHERE id = 1", &[]).unwrap();
    assert_eq!(final_rows[0].values[0], Value::Int8(1030));
}

#[test]
fn wave9_escrow_multi_delta_coalescing_and_savepoint_rollback() {
    use heliosdb_nano::session::IsolationLevel;

    let mut cfg = Config::default();
    cfg.storage.memory_only = true;
    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    db.execute("CREATE TABLE esc_sp (id INT PRIMARY KEY, bal INT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO esc_sp VALUES (1, 100)").unwrap();

    let s1 = db.create_session("sp_1", IsolationLevel::ReadCommitted).unwrap();
    let s2 = db.create_session("sp_2", IsolationLevel::ReadCommitted).unwrap();

    db.begin_transaction_for_session(s1).unwrap();
    db.execute_params_for_session(
        s1,
        "UPDATE esc_sp SET bal = bal + $1 WHERE id = $2",
        &[Value::Int4(30), Value::Int4(1)],
    )
    .unwrap();
    assert_eq!(
        db.query_with_columns_for_session(s1, "SELECT bal FROM esc_sp WHERE id = 1")
            .unwrap()
            .0[0]
            .values[0],
        Value::Int4(130)
    );

    db.execute_in_session(s1, "SAVEPOINT s_esc").unwrap();
    db.execute_params_for_session(
        s1,
        "UPDATE esc_sp SET bal = bal - $1 WHERE id = $2",
        &[Value::Int4(50), Value::Int4(1)],
    )
    .unwrap();
    db.execute_params_for_session(
        s1,
        "UPDATE esc_sp SET bal = bal + $1 WHERE id = $2",
        &[Value::Int4(10), Value::Int4(1)],
    )
    .unwrap();
    assert_eq!(
        db.query_with_columns_for_session(s1, "SELECT bal FROM esc_sp WHERE id = 1")
            .unwrap()
            .0[0]
            .values[0],
        Value::Int4(90)
    );

    // Concurrent session adds +200 while s1 holds savepointed escrow claims.
    db.begin_transaction_for_session(s2).unwrap();
    db.execute_params_for_session(
        s2,
        "UPDATE esc_sp SET bal = bal + $1 WHERE id = $2",
        &[Value::Int4(200), Value::Int4(1)],
    )
    .unwrap();

    db.execute_in_session(s1, "ROLLBACK TO SAVEPOINT s_esc").unwrap();
    assert_eq!(
        db.query_with_columns_for_session(s1, "SELECT bal FROM esc_sp WHERE id = 1")
            .unwrap()
            .0[0]
            .values[0],
        Value::Int4(130)
    );
    db.execute_params_for_session(
        s1,
        "UPDATE esc_sp SET bal = bal + $1 WHERE id = $2",
        &[Value::Int4(5), Value::Int4(1)],
    )
    .unwrap();
    assert_eq!(
        db.query_with_columns_for_session(s1, "SELECT bal FROM esc_sp WHERE id = 1")
            .unwrap()
            .0[0]
            .values[0],
        Value::Int4(135)
    );

    db.commit_transaction_for_session(s1).unwrap();
    db.commit_transaction_for_session(s2).unwrap();

    let final_rows = db.query("SELECT bal FROM esc_sp WHERE id = 1", &[]).unwrap();
    assert_eq!(final_rows[0].values[0], Value::Int4(335));
}

#[test]
fn wave9_escrow_int4_overflow_returns_22003_and_preserves_state() {
    use tokio_postgres::NoTls;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = TempDir::new().unwrap();
        let db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());
        db.execute("CREATE TABLE esc_ovf (id INT PRIMARY KEY, bal INT NOT NULL)")
            .unwrap();
        db.execute("INSERT INTO esc_ovf VALUES (1, 2147483640)").unwrap();
        let port = serve_pg(Arc::clone(&db)).await;

        let conn_str = format!("host=127.0.0.1 port={port} user=postgres");
        let (c1, h1) = tokio_postgres::connect(&conn_str, NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = h1.await;
        });

        let upd = c1
            .prepare("UPDATE esc_ovf SET bal = bal + $1 WHERE id = $2")
            .await
            .unwrap();

        c1.batch_execute("BEGIN").await.unwrap();
        c1.execute(&upd, &[&5_i32, &1_i32]).await.unwrap();
        c1.batch_execute("SAVEPOINT before_ovf").await.unwrap();

        let err = c1
            .execute(&upd, &[&10_i32, &1_i32])
            .await
            .expect_err("INT4 overflow must fail");
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("22003"),
            "overflow inside escrow/fallback must emit SQLSTATE 22003: {err:?}"
        );

        c1.batch_execute("ROLLBACK TO SAVEPOINT before_ovf").await.unwrap();
        c1.batch_execute("COMMIT").await.unwrap();

        let r = c1.query_one("SELECT bal FROM esc_ovf WHERE id = 1", &[]).await.unwrap();
        assert_eq!(r.get::<_, i32>(0), 2_147_483_645);

        let err2 = c1
            .execute(&upd, &[&10_i32, &1_i32])
            .await
            .expect_err("standalone INT4 overflow must fail");
        assert_eq!(err2.code().map(|c| c.code()), Some("22003"));

        let r2 = c1.query_one("SELECT bal FROM esc_ovf WHERE id = 1", &[]).await.unwrap();
        assert_eq!(r2.get::<_, i32>(0), 2_147_483_645);
    });
}

#[test]
fn wave9_escrow_blocks_non_escrow_update_delete_and_for_update() {
    use tokio_postgres::NoTls;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = TempDir::new().unwrap();
        let db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());
        db.execute("CREATE TABLE esc_blk (id INT PRIMARY KEY, bal INT NOT NULL, note TEXT)")
            .unwrap();
        db.execute("INSERT INTO esc_blk VALUES (1, 100, 'init')").unwrap();
        let port = serve_pg(Arc::clone(&db)).await;

        let conn_str = format!("host=127.0.0.1 port={port} user=postgres");
        let (c1, h1) = tokio_postgres::connect(&conn_str, NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = h1.await;
        });
        let (c2, h2) = tokio_postgres::connect(&conn_str, NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = h2.await;
        });

        let upd = c1
            .prepare("UPDATE esc_blk SET bal = bal + $1 WHERE id = $2")
            .await
            .unwrap();
        c1.batch_execute("BEGIN").await.unwrap();
        c1.execute(&upd, &[&25_i32, &1_i32]).await.unwrap();

        let e_nowait = c2
            .query("SELECT bal FROM esc_blk WHERE id = 1 FOR UPDATE NOWAIT", &[])
            .await
            .expect_err("FOR UPDATE NOWAIT must fail while escrow claim is active");
        assert_eq!(e_nowait.code().map(|c| c.code()), Some("55P03"));

        c2.batch_execute("BEGIN; SET LOCAL lock_timeout = '80ms'")
            .await
            .unwrap();
        let e_upd = c2
            .execute("UPDATE esc_blk SET note = 'blocked' WHERE id = 1", &[])
            .await
            .expect_err("non-escrow UPDATE must block against active escrow claim");
        assert_eq!(e_upd.code().map(|c| c.code()), Some("55P03"));
        c2.batch_execute("ROLLBACK").await.unwrap();

        c2.batch_execute("BEGIN; SET LOCAL lock_timeout = '80ms'")
            .await
            .unwrap();
        let e_del = c2
            .execute("DELETE FROM esc_blk WHERE id = 1", &[])
            .await
            .expect_err("DELETE must block against active escrow claim");
        assert_eq!(e_del.code().map(|c| c.code()), Some("55P03"));
        c2.batch_execute("ROLLBACK").await.unwrap();

        c1.batch_execute("COMMIT").await.unwrap();

        c2.execute("UPDATE esc_blk SET note = 'ok' WHERE id = 1", &[])
            .await
            .unwrap();
        let row = c2
            .query_one("SELECT bal, note FROM esc_blk WHERE id = 1", &[])
            .await
            .unwrap();
        assert_eq!(row.get::<_, i32>(0), 125);
        assert_eq!(row.get::<_, &str>(1), "ok");
    });
}

#[test]
fn wave9_escrow_time_travel_as_of_and_wal_replay() {
    use heliosdb_nano::session::IsolationLevel;
    use heliosdb_nano::storage::{WalOperation, WalSyncMode, WriteAheadLog, WriteGate};
    use rocksdb::{Options, DB};

    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.memory_only = false;
    cfg.storage.wal_enabled = true;
    cfg.storage.logical_wal_per_statement = true;
    cfg.storage.wal_checkpoint_on_close = false;
    cfg.storage.wal_checkpoint_interval_entries = 0;
    cfg.storage.wal_checkpoint_interval_secs = 0;

    let (scn_100, scn_125, scn_115) = {
        let db = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
        db.execute("CREATE TABLE esc_tt (id INT PRIMARY KEY, bal INT NOT NULL)")
            .unwrap();
        db.execute("INSERT INTO esc_tt VALUES (1, 100)").unwrap();

        let s = db.create_session("tt_escrow", IsolationLevel::ReadCommitted).unwrap();
        db.begin_transaction_for_session(s).unwrap();
        db.execute_params_for_session(
            s,
            "UPDATE esc_tt SET bal = bal + $1 WHERE id = $2",
            &[Value::Int4(25), Value::Int4(1)],
        )
        .unwrap();
        db.commit_transaction_for_session(s).unwrap();

        db.begin_transaction_for_session(s).unwrap();
        db.execute_params_for_session(
            s,
            "UPDATE esc_tt SET bal = bal - $1 WHERE id = $2",
            &[Value::Int4(10), Value::Int4(1)],
        )
        .unwrap();
        db.commit_transaction_for_session(s).unwrap();

        let find_scn = |expected: i32| {
            (1..=64_u64)
                .find(|scn| {
                    db.query(&format!("SELECT bal FROM esc_tt AS OF SCN {scn} WHERE id = 1"), &[])
                        .is_ok_and(|rows| rows.len() == 1 && rows[0].values[0] == Value::Int4(expected))
                })
                .unwrap_or_else(|| panic!("expected AS OF SCN history for balance {expected}"))
        };
        let s0 = find_scn(100);
        let s1 = find_scn(125);
        let s2 = find_scn(115);
        assert!(s0 < s1 && s1 < s2, "SCNs must advance: {s0} < {s1} < {s2}");
        (s0, s1, s2)
    };

    // Inspect retained logical WAL entries directly before reopening.
    {
        let mut opts = Options::default();
        opts.create_if_missing(false);
        opts.set_prefix_extractor(rocksdb::SliceTransform::create_fixed_prefix(5));
        let mut raw = None;
        for _ in 0..100 {
            if let Ok(handle) = DB::open(&opts, dir.path()) {
                raw = Some(Arc::new(handle));
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        let raw = raw.expect("open raw RocksDB for WAL inspection");
        let wal = WriteAheadLog::open(raw, WriteGate::open(), WalSyncMode::Sync).unwrap();
        let replayed = wal.replay().unwrap();
        let put_count = replayed
            .iter()
            .filter(|e| {
                matches!(
                    &e.operation,
                    WalOperation::Insert { table, key, .. } | WalOperation::Update { table, key, .. }
                        if table == "esc_tt" && key == b"data:esc_tt:1"
                )
            })
            .count();
        assert!(
            put_count >= 2,
            "expected escrow commits in logical WAL replay for data:esc_tt:1, found {put_count}"
        );
    }

    let reopened = EmbeddedDatabase::with_config(cfg).unwrap();
    let cur = reopened.query("SELECT bal FROM esc_tt WHERE id = 1", &[]).unwrap();
    assert_eq!(cur[0].values[0], Value::Int4(115));
    let r0 = reopened
        .query(&format!("SELECT bal FROM esc_tt AS OF SCN {scn_100} WHERE id = 1"), &[])
        .unwrap();
    let r1 = reopened
        .query(&format!("SELECT bal FROM esc_tt AS OF SCN {scn_125} WHERE id = 1"), &[])
        .unwrap();
    let r2 = reopened
        .query(&format!("SELECT bal FROM esc_tt AS OF SCN {scn_115} WHERE id = 1"), &[])
        .unwrap();
    assert_eq!(r0[0].values[0], Value::Int4(100));
    assert_eq!(r1[0].values[0], Value::Int4(125));
    assert_eq!(r2[0].values[0], Value::Int4(115));
}

#[test]
fn wave10_escrow_interleaved_multirow_and_add_column_default() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE esc_m (id INT PRIMARY KEY, bal INT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO esc_m VALUES (1, 100), (2, 200)").unwrap();

    let sid = db
        .create_session("esc_interleave", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    assert_eq!(
        db.execute_params_for_session(
            sid,
            "UPDATE esc_m SET bal = bal + $1 WHERE id = $2",
            &[Value::Int4(10), Value::Int4(1)],
        )
        .unwrap(),
        1
    );
    assert_eq!(
        db.execute_params_for_session(
            sid,
            "UPDATE esc_m SET bal = bal + $1 WHERE id = $2",
            &[Value::Int4(20), Value::Int4(2)],
        )
        .unwrap(),
        1
    );
    assert_eq!(
        db.execute_params_for_session(
            sid,
            "UPDATE esc_m SET bal = bal + $1 WHERE id = $2",
            &[Value::Int4(30), Value::Int4(1)],
        )
        .unwrap(),
        1
    );
    assert_eq!(
        db.execute_params_for_session(
            sid,
            "UPDATE esc_m SET bal = bal + $1 WHERE id = $2",
            &[Value::Int4(5), Value::Int4(2)],
        )
        .unwrap(),
        1
    );
    db.commit_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    let rows = db.query("SELECT id, bal FROM esc_m ORDER BY id", &[]).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].values[1], Value::Int4(140));
    assert_eq!(rows[1].values[1], Value::Int4(225));

    // Escrow delta after ALTER TABLE ADD COLUMN DEFAULT on pre-existing narrow rows.
    db.execute("CREATE TABLE esc_alter (id INT PRIMARY KEY, base INT)")
        .unwrap();
    db.execute("INSERT INTO esc_alter VALUES (1, 10)").unwrap();
    db.execute("ALTER TABLE esc_alter ADD COLUMN bonus INT DEFAULT 50")
        .unwrap();

    let sid2 = db
        .create_session("esc_alter_s", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.begin_transaction_for_session(sid2).unwrap();
    assert_eq!(
        db.execute_params_for_session(
            sid2,
            "UPDATE esc_alter SET bonus = bonus + $1 WHERE id = $2",
            &[Value::Int4(7), Value::Int4(1)],
        )
        .unwrap(),
        1
    );
    let in_txn = db
        .query_params_for_session(sid2, "SELECT bonus FROM esc_alter WHERE id = $1", &[Value::Int4(1)])
        .unwrap();
    assert_eq!(in_txn[0].values[0], Value::Int4(57));
    db.commit_transaction_for_session(sid2).unwrap();
    db.destroy_session(sid2).unwrap();

    let after = db.query("SELECT bonus FROM esc_alter WHERE id = 1", &[]).unwrap();
    assert_eq!(after[0].values[0], Value::Int4(57));
}

#[test]
fn wave10_cohort_escrow_c32_preserves_exact_sum_and_as_of_scn() {
    use heliosdb_nano::session::IsolationLevel;
    use std::sync::atomic::{AtomicI64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.memory_only = false;
    cfg.storage.time_travel_enabled = true;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
    db.execute("CREATE TABLE cohort_branch (bid INT PRIMARY KEY, bbalance BIGINT NOT NULL)")
        .unwrap();
    db.execute("CREATE TABLE cohort_acct (aid INT PRIMARY KEY, abalance BIGINT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO cohort_branch VALUES (1, 1000000)").unwrap();
    for aid in 1..=64_i32 {
        db.execute_params("INSERT INTO cohort_acct VALUES ($1, 1000)", &[Value::Int4(aid)])
            .unwrap();
    }
    let before_scn = db.storage.snapshot_manager().current_scn().saturating_sub(1);

    const THREADS: usize = 32;
    const TXNS_PER_THREAD: usize = 50;
    let barrier = Arc::new(Barrier::new(THREADS));
    let mid_barrier = Arc::new(Barrier::new(THREADS));
    let expected_delta = Arc::new(AtomicI64::new(0));
    let mid_samples = Arc::new(parking_lot::Mutex::new(Vec::<(u64, i64)>::new()));

    let mut handles = Vec::with_capacity(THREADS);
    for t_idx in 0..THREADS {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        let mid_barrier = Arc::clone(&mid_barrier);
        let expected_delta = Arc::clone(&expected_delta);
        let mid_samples = Arc::clone(&mid_samples);
        handles.push(thread::spawn(move || {
            let sid = db
                .create_session(&format!("cohort_w_{t_idx}"), IsolationLevel::ReadCommitted)
                .unwrap();
            db.execute_in_session(sid, "SET synchronous_commit = off").unwrap();
            barrier.wait();

            let mut local_sum = 0_i64;
            for iter in 0..TXNS_PER_THREAD {
                let aid = ((t_idx * 7 + iter * 13) % 64 + 1) as i32;
                let delta = if (t_idx + iter) % 2 == 0 { 11_i64 } else { -3_i64 };

                db.begin_transaction_for_session(sid).unwrap();
                assert_eq!(
                    db.execute_params_for_session(
                        sid,
                        "UPDATE cohort_acct SET abalance = abalance + $1 WHERE aid = $2",
                        &[Value::Int8(delta), Value::Int4(aid)],
                    )
                    .unwrap(),
                    1
                );
                assert_eq!(
                    db.execute_params_for_session(
                        sid,
                        "UPDATE cohort_branch SET bbalance = bbalance + $1 WHERE bid = $2",
                        &[Value::Int8(delta), Value::Int4(1)],
                    )
                    .unwrap(),
                    1
                );
                db.commit_transaction_for_session(sid).unwrap();
                local_sum += delta;

                if iter == TXNS_PER_THREAD / 2 {
                    // Quiesce in-flight commits so current_scn() - 1 is published
                    // in snapshot_manager before sampling AS OF SCN.
                    mid_barrier.wait();
                    if t_idx == 0 {
                        let scn = db.storage.snapshot_manager().current_scn().saturating_sub(1);
                        let row = db
                            .query(
                                &format!("SELECT bbalance FROM cohort_branch AS OF SCN {scn} WHERE bid = 1"),
                                &[],
                            )
                            .unwrap();
                        let val = match row[0].values[0] {
                            Value::Int8(v) => v,
                            Value::Int4(v) => i64::from(v),
                            ref other => panic!("unexpected value: {other:?}"),
                        };
                        mid_samples.lock().push((scn, val));
                    }
                    mid_barrier.wait();
                }
            }
            expected_delta.fetch_add(local_sum, Ordering::Relaxed);
            db.destroy_session(sid).unwrap();
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    let delta = expected_delta.load(Ordering::Relaxed);
    let final_b = db.query("SELECT SUM(bbalance) FROM cohort_branch", &[]).unwrap();
    let final_a = db.query("SELECT SUM(abalance) FROM cohort_acct", &[]).unwrap();
    let get_num = |v: &Value| match v {
        Value::Int8(x) => *x,
        Value::Int4(x) => i64::from(*x),
        Value::Float8(x) => *x as i64,
        other => panic!("unexpected sum value: {other:?}"),
    };
    assert_eq!(get_num(&final_b[0].values[0]), 1_000_000 + delta);
    assert_eq!(get_num(&final_a[0].values[0]), 64_000 + delta);

    let pre = db
        .query(
            &format!("SELECT bbalance FROM cohort_branch AS OF SCN {before_scn} WHERE bid = 1"),
            &[],
        )
        .unwrap();
    assert_eq!(get_num(&pre[0].values[0]), 1_000_000);

    // Every sampled intermediate SCN must still replay the exact same balance post-run.
    for (scn, val) in mid_samples.lock().iter().copied() {
        let replayed = db
            .query(
                &format!("SELECT bbalance FROM cohort_branch AS OF SCN {scn} WHERE bid = 1"),
                &[],
            )
            .unwrap();
        assert_eq!(
            get_num(&replayed[0].values[0]),
            val,
            "AS OF SCN {scn} drifted after later cohort folds"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pgwire_official_pgbench_end_extended_and_simple_literals() {
    use bytes::{BufMut, BytesMut};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    fn wire_msg(msg_type: u8, body: &[u8]) -> Vec<u8> {
        let mut buf = BytesMut::with_capacity(5 + body.len());
        buf.put_u8(msg_type);
        buf.put_i32((4 + body.len()) as i32);
        buf.extend_from_slice(body);
        buf.to_vec()
    }

    fn parse_frame(stmt: &str, sql: &str, oids: &[i32]) -> Vec<u8> {
        let mut body = BytesMut::new();
        body.extend_from_slice(stmt.as_bytes());
        body.put_u8(0);
        body.extend_from_slice(sql.as_bytes());
        body.put_u8(0);
        body.put_i16(oids.len() as i16);
        for &oid in oids {
            body.put_i32(oid);
        }
        wire_msg(b'P', &body)
    }

    fn bind_text_frame(stmt: &str, params: &[&str]) -> Vec<u8> {
        let mut body = BytesMut::new();
        body.put_u8(0); // unnamed portal
        body.extend_from_slice(stmt.as_bytes());
        body.put_u8(0);
        body.put_i16(0); // text param formats
        body.put_i16(params.len() as i16);
        for p in params {
            body.put_i32(p.len() as i32);
            body.extend_from_slice(p.as_bytes());
        }
        body.put_i16(0); // text result formats
        wire_msg(b'B', &body)
    }

    async fn read_frame(stream: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).await.unwrap();
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        stream.read_exact(&mut body).await.unwrap();
        (hdr[0], body)
    }

    async fn read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        loop {
            let m = read_frame(stream).await;
            let done = m.0 == b'Z';
            out.push(m);
            if done {
                return out;
            }
        }
    }

    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());
    let port = serve_pg(Arc::clone(&db)).await;

    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=postgres dbname=heliosdb"),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });

    client
        .batch_execute(
            "CREATE TABLE pg_b_acct (aid INT PRIMARY KEY, bid INT NOT NULL, abalance INT NOT NULL, filler CHAR(84));
             CREATE TABLE pg_b_branch (bid INT PRIMARY KEY, bbalance INT NOT NULL, filler CHAR(88));
             CREATE TABLE pg_b_hist (tid INT, bid INT, aid INT, delta INT, mtime TIMESTAMP);
             INSERT INTO pg_b_branch VALUES (1, 500, '');
             INSERT INTO pg_b_acct VALUES (42, 1, 100, ''), (7, 1, 200, '');
             CREATE TABLE post_copy_acct (aid INT NOT NULL, abalance INT NOT NULL);
             INSERT INTO post_copy_acct VALUES (1, 10), (2, 20), (3, 30);
             ALTER TABLE post_copy_acct ADD PRIMARY KEY (aid);",
        )
        .await
        .unwrap();

    // Post-ADD PRIMARY KEY point select & escrow update must engage cleanly.
    client
        .batch_execute("BEGIN; UPDATE post_copy_acct SET abalance = abalance + 25 WHERE aid = 3; END;")
        .await
        .unwrap();
    let post_pk_val: i32 = client
        .query_one("SELECT abalance FROM post_copy_acct WHERE aid = 3", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(post_pk_val, 55);

    // SimpleQuery SELECT 1 + literal BEGIN/UPDATE/SELECT/INSERT/END + ROLLBACK.
    let s1 = client.simple_query("SELECT 1").await.unwrap();
    assert!(matches!(
        s1.first(),
        Some(tokio_postgres::SimpleQueryMessage::RowDescription(_))
    ));
    let r1 = s1
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some(r),
            _ => None,
        })
        .expect("expected Row for SELECT 1");
    assert_eq!(r1.get(0), Some("1"));

    let b_msgs = client.simple_query("BEGIN;").await.unwrap();
    assert!(matches!(
        b_msgs.last(),
        Some(tokio_postgres::SimpleQueryMessage::CommandComplete(0))
    ));
    client
        .simple_query("UPDATE pg_b_acct SET abalance = abalance + -15 WHERE aid = 42;")
        .await
        .unwrap();
    let in_txn_msgs = client
        .simple_query("SELECT abalance FROM pg_b_acct WHERE aid = 42;")
        .await
        .unwrap();
    assert!(matches!(
        in_txn_msgs.first(),
        Some(tokio_postgres::SimpleQueryMessage::RowDescription(_))
    ));
    let in_txn_row = in_txn_msgs
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some(r),
            _ => None,
        })
        .expect("expected Row for in-txn literal SELECT");
    assert_eq!(in_txn_row.get(0), Some("85"));
    client
        .simple_query("INSERT INTO pg_b_hist (tid, bid, aid, delta, mtime) VALUES (1, 1, 42, -15, CURRENT_TIMESTAMP);")
        .await
        .unwrap();
    client.simple_query("END;").await.unwrap();

    let after_end: i32 = client
        .query_one("SELECT abalance FROM pg_b_acct WHERE aid = 42", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(after_end, 85);

    // Literal UPDATE followed by ROLLBACK must discard delta cleanly.
    client.simple_query("BEGIN;").await.unwrap();
    client
        .simple_query("UPDATE pg_b_acct SET abalance = abalance + 99 WHERE aid = 42;")
        .await
        .unwrap();
    client.simple_query("ROLLBACK;").await.unwrap();
    let after_rb: i32 = client
        .query_one("SELECT abalance FROM pg_b_acct WHERE aid = 42", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(after_rb, 85);

    // Raw libpq `-M extended` frames: Parse("", sql) + Bind + Describe('P', "") + Execute + Sync
    let mut raw = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut startup = BytesMut::new();
    startup.put_i32(0);
    startup.put_i32(196_608);
    startup.extend_from_slice(b"user\0postgres\0database\0heliosdb\0\0");
    let total_len = startup.len() as i32;
    startup[0..4].copy_from_slice(&total_len.to_be_bytes());
    raw.write_all(&startup).await.unwrap();
    let auth_msgs = read_until_ready(&mut raw).await;
    assert!(auth_msgs.iter().any(|(t, _)| *t == b'Z'));

    let desc_p = wire_msg(b'D', b"P\0");
    let exec_0 = wire_msg(b'E', b"\0\0\0\0\0");
    let sync = wire_msg(b'S', b"");

    // 1) BEGIN; via libpq extended pipeline
    let mut pkt = Vec::new();
    pkt.extend_from_slice(&parse_frame("", "BEGIN;", &[]));
    pkt.extend_from_slice(&bind_text_frame("", &[]));
    pkt.extend_from_slice(&desc_p);
    pkt.extend_from_slice(&exec_0);
    pkt.extend_from_slice(&sync);
    raw.write_all(&pkt).await.unwrap();
    let m_begin = read_until_ready(&mut raw).await;
    let tags: Vec<u8> = m_begin.iter().map(|(t, _)| *t).collect();
    assert_eq!(tags, vec![b'1', b'2', b'n', b'C', b'Z']);
    assert_eq!(m_begin[3].1, b"BEGIN\0");
    assert_eq!(m_begin[4].1, vec![b'T']);

    // 2) UPDATE via libpq extended pipeline
    pkt.clear();
    pkt.extend_from_slice(&parse_frame(
        "",
        "UPDATE pg_b_acct SET abalance = abalance + $1 WHERE aid = $2;",
        &[23, 23],
    ));
    pkt.extend_from_slice(&bind_text_frame("", &["25", "42"]));
    pkt.extend_from_slice(&desc_p);
    pkt.extend_from_slice(&exec_0);
    pkt.extend_from_slice(&sync);
    raw.write_all(&pkt).await.unwrap();
    let m_upd = read_until_ready(&mut raw).await;
    assert_eq!(
        m_upd.iter().map(|(t, _)| *t).collect::<Vec<_>>(),
        vec![b'1', b'2', b'n', b'C', b'Z']
    );
    assert_eq!(m_upd[3].1, b"UPDATE 1\0");

    // 3) SELECT twice (hits unnamed parse cache + RowDescription via Describe('P'))
    for _ in 0..2 {
        pkt.clear();
        pkt.extend_from_slice(&parse_frame(
            "",
            "SELECT abalance FROM pg_b_acct WHERE aid = $1;",
            &[23],
        ));
        pkt.extend_from_slice(&bind_text_frame("", &["42"]));
        pkt.extend_from_slice(&desc_p);
        pkt.extend_from_slice(&exec_0);
        pkt.extend_from_slice(&sync);
        raw.write_all(&pkt).await.unwrap();
        let m_sel = read_until_ready(&mut raw).await;
        assert_eq!(
            m_sel.iter().map(|(t, _)| *t).collect::<Vec<_>>(),
            vec![b'1', b'2', b'T', b'D', b'C', b'Z']
        );
        assert!(m_sel[3].1.ends_with(b"110"));
    }

    // 4) END; via libpq extended pipeline must return COMMIT command tag & Idle 'I'
    pkt.clear();
    pkt.extend_from_slice(&parse_frame("", "END;", &[]));
    pkt.extend_from_slice(&bind_text_frame("", &[]));
    pkt.extend_from_slice(&desc_p);
    pkt.extend_from_slice(&exec_0);
    pkt.extend_from_slice(&sync);
    raw.write_all(&pkt).await.unwrap();
    let m_end = read_until_ready(&mut raw).await;
    assert_eq!(
        m_end.iter().map(|(t, _)| *t).collect::<Vec<_>>(),
        vec![b'1', b'2', b'n', b'C', b'Z']
    );
    assert_eq!(m_end[3].1, b"COMMIT\0");
    assert_eq!(m_end[4].1, vec![b'I']);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn pgwire_simple_literal_concurrent_end_conserves_balance() {
    use std::sync::atomic::{AtomicI64, Ordering};

    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());
    let port = serve_pg(Arc::clone(&db)).await;

    let (admin, admin_conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=postgres dbname=heliosdb"),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = admin_conn.await;
    });
    admin
        .batch_execute(
            "CREATE TABLE s_branches (bid INT PRIMARY KEY, bbalance INT NOT NULL);
             CREATE TABLE s_accounts (aid INT PRIMARY KEY, bid INT NOT NULL, abalance INT NOT NULL);
             CREATE TABLE s_history (tid INT, bid INT, aid INT, delta INT, mtime TIMESTAMP);
             INSERT INTO s_branches VALUES (1, 10000);",
        )
        .await
        .unwrap();
    for aid in 1..=100_i32 {
        admin
            .execute("INSERT INTO s_accounts VALUES ($1, 1, 1000)", &[&aid])
            .await
            .unwrap();
    }

    let net_delta = Arc::new(AtomicI64::new(0));
    let mut handles = Vec::new();
    for wid in 0..16_usize {
        let d_acc = Arc::clone(&net_delta);
        handles.push(tokio::spawn(async move {
            let (client, conn) = tokio_postgres::connect(
                &format!("host=127.0.0.1 port={port} user=postgres dbname=heliosdb"),
                tokio_postgres::NoTls,
            )
            .await
            .unwrap();
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let mut local_delta = 0_i64;
            for step in 0..20_usize {
                let aid = ((wid * 17 + step * 7) % 100) + 1;
                let delta = if (wid + step) % 2 == 0 { 13_i64 } else { -5_i64 };
                client.simple_query("BEGIN;").await.unwrap();
                client
                    .simple_query(&format!(
                        "UPDATE s_accounts SET abalance = abalance + {delta} WHERE aid = {aid};"
                    ))
                    .await
                    .unwrap();
                let rows = client
                    .simple_query(&format!("SELECT abalance FROM s_accounts WHERE aid = {aid};"))
                    .await
                    .unwrap();
                assert!(matches!(
                    rows.first(),
                    Some(tokio_postgres::SimpleQueryMessage::RowDescription(_))
                ));
                assert!(rows
                    .iter()
                    .any(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_))));
                client
                    .simple_query(&format!(
                        "UPDATE s_branches SET bbalance = bbalance + {delta} WHERE bid = 1;"
                    ))
                    .await
                    .unwrap();
                client
                    .simple_query(&format!(
                        "INSERT INTO s_history (tid, bid, aid, delta, mtime) VALUES (1, 1, {aid}, {delta}, CURRENT_TIMESTAMP);"
                    ))
                    .await
                    .unwrap();
                client.simple_query("END;").await.unwrap();
                local_delta += delta;
            }
            d_acc.fetch_add(local_delta, Ordering::Relaxed);
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let expected_delta = net_delta.load(Ordering::Relaxed);
    let b_row = admin
        .query_one("SELECT bbalance FROM s_branches WHERE bid = 1", &[])
        .await
        .unwrap();
    let b_val: i32 = b_row.get(0);
    assert_eq!(i64::from(b_val), 10_000 + expected_delta);
    let a_sum: i64 = admin
        .query_one("SELECT SUM(abalance) FROM s_accounts", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(a_sum, 100_000 + expected_delta);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn smfi_sees_materialized_sync_on_escrow_commit_in_range_topk_and_pk_select() {
    use std::fmt::Write as _;

    let dir = TempDir::new().unwrap();
    let db = Arc::new(EmbeddedDatabase::new(dir.path()).unwrap());
    let port = serve_pg(Arc::clone(&db)).await;

    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=postgres dbname=heliosdb"),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });

    client
        .batch_execute(
            "CREATE TABLE esc_smfi (id INT PRIMARY KEY, bal BIGINT NOT NULL);
             CREATE TABLE esc_log (id INT);",
        )
        .await
        .unwrap();

    let mut sql = String::from("INSERT INTO esc_smfi VALUES ");
    for id in 1..=5_000_i64 {
        if id > 1 {
            sql.push(',');
        }
        let _ = write!(sql, "({id}, {})", id * 10);
    }
    client.batch_execute(&sql).await.unwrap();

    let pk_stmt = client.prepare("SELECT bal FROM esc_smfi WHERE id = $1").await.unwrap();
    for id in 1..=32_i32 {
        let bal: i64 = client.query_one(&pk_stmt, &[&id]).await.unwrap().get(0);
        assert_eq!(bal, i64::from(id) * 10);
    }

    let topk_stmt = client
        .prepare("SELECT id, bal FROM esc_smfi WHERE id BETWEEN $1 AND $2 ORDER BY bal DESC NULLS LAST LIMIT 1")
        .await
        .unwrap();
    for _ in 0..3 {
        let row = client.query_one(&topk_stmt, &[&1_i32, &100_i32]).await.unwrap();
        let top_id: i32 = row.get(0);
        let top_bal: i64 = row.get(1);
        assert_eq!((top_id, top_bal), (100, 1000));
    }

    client.batch_execute("SET synchronous_commit = on").await.unwrap();
    client.simple_query("BEGIN").await.unwrap();
    client
        .execute(
            "UPDATE esc_smfi SET bal = bal + $1 WHERE id = $2",
            &[&500_000_i64, &42_i32],
        )
        .await
        .unwrap();
    client
        .execute("INSERT INTO esc_log VALUES ($1)", &[&1_i32])
        .await
        .unwrap();
    client.simple_query("COMMIT").await.unwrap();
    client.batch_execute("SET synchronous_commit = off").await.unwrap();

    let updated_bal: i64 = client.query_one(&pk_stmt, &[&42_i32]).await.unwrap().get(0);
    assert_eq!(updated_bal, 500_420);

    let top_after = client.query_one(&topk_stmt, &[&1_i32, &100_i32]).await.unwrap();
    let winner_id: i32 = top_after.get(0);
    let winner_bal: i64 = top_after.get(1);
    assert_eq!((winner_id, winner_bal), (42, 500_420));
}
