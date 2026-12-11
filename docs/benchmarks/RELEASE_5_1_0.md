# HeliosDB-Nano v5.1.0 — Release Verification & Benchmark Report

> **Verification scope:** All `v5.1.0` benchmarks below were executed against the release-profile `heliosdb-nano` `5.1.0` binary built locally on `main` under cgroup resource guardrails (`CPUQuota=600%`, `CPUWeight=20`, `IOWeight=20`, `MemoryHigh=16G`, `MemoryMax=24G`, `nice -n 15`, `ionice -c 3`; Docker clients capped at `--cpus=4 --memory=4g`). Baseline `v5.0.0`, `Pre-5.0`, and `PostgreSQL 18.4` numbers are taken directly from [`RELEASE_5_0_0.md`](RELEASE_5_0_0.md) and fresh `pg35_run.py` runs against `PostgreSQL 18.4` on `127.0.0.1:25433`.

---

## Binary & Release Artifact Verification

### Local `v5.1.0` Build & Gate Status (Untagged Working Tree)

| Artifact / Gate | Result | Details |
|---|---|---|
| Binary (`cargo build --release --locked --bin heliosdb-nano`) | **`heliosdb-nano 5.1.0`** | Size `67.9M`; SHA-256 `77fb0d8cfdeaff8447da392ae34cc3e4994eba6126757e9ddade042952d57065` |
| Unit & integration library suite (`cargo test --locked --lib`) | **Passed** | `3937 passed, 0 failed, 6 ignored` |
| Doc tests (`cargo test --locked --doc`) | **Passed** | `46 passed, 0 failed, 22 ignored` |
| Crate dry-run (`cargo publish --dry-run --locked --allow-dirty`) | **Passed (`exit 0`)** | `741 files, 27.9MiB (6.3MiB compressed)` |

### Published `v5.0.1` Shipped Binaries & Containers (Prior Tagged Release)

Verified via `gh release view v5.0.1`, `gh run view 48587868852` (`7/7` release CI jobs `success`), and `docker manifest inspect`:

| Artifact / Tag | Size / Arch | SHA-256 Digest |
|---|---|---|
| `heliosdb-nano-v5.0.1-aarch64-apple-darwin.tar.gz` | `24,800,863` B | `b29cdf407a749fc999798e36bd101238d996c5b642209388c47a1a0a9849ca6c` |
| `heliosdb-nano-v5.0.1-aarch64-unknown-linux-gnu.tar.gz` | `26,152,028` B | `91abd1dc4fde97a506174ed89a647ec4fa79a412db4b701fcedfb267a6e7f632` |
| `heliosdb-nano-v5.0.1-x86_64-pc-windows-msvc.zip` | `26,722,220` B | `cf9dbc3c22f3ce1f67190d53a5c6d544613f147340211812e5f36d21e2aff46d` |
| `heliosdb-nano-v5.0.1-x86_64-unknown-linux-gnu.tar.gz` | `28,542,786` B | `79da44f5cc782eeee9249201f99c10813a917966505cc1a331052a5d257c1a9e` |
| `SHA256SUMS` | `468` B | Release checksum manifest |
| `ghcr.io/heliosdatabase/heliosdb-nano:5.0.1` & `:latest` (`linux/amd64`) | `amd64` | `sha256:c4da52967ba4049d601f461696710d8bd260700f1c15c34e6f11cc711b5af314` |
| `ghcr.io/heliosdatabase/heliosdb-nano:5.0.1` & `:latest` (`linux/arm64`) | `arm64` | `sha256:d7864db5f4b2d6b4766076773a1d17d2f65b0d8138d0de9bdece2f51c5b9f87d` |

---

## 1. Official 1-Node `pgbench` Suite (`v5.1.0`, `-s 1 -M prepared -n -T 10`)

Executed over PG-Wire (`port 25521` with `sync_off`; `port 25522` with `durable_commit = true`) under cgroup resource guardrails (`CPUQuota=600%`, `nice 15`) and `--cpus=4 --memory=4g` client limits. **Zero failed transactions** across all `v5.1.0` runs. Unthrottled `Nano v5.0.0` and `PG 18.4` (`max_connections = 100`) baselines are reproduced directly from [`RELEASE_5_0_0.md`](RELEASE_5_0_0.md).

| Workload | Clients | Nano v5.1.0 (Guarded) | v5.1.0 Avg Latency | Nano v5.0.0 (Unthrottled) | PG 18.4 | v5.1.0 / PG 18.4 | Failed Tx |
|---|---:|---:|---:|---:|---:|---:|---:|
| Select-Only (`-S`, `sync_off`) | `c=1` | **27,333.43 qps** | 0.037 ms | 28,480.70 qps | 17,696.52 qps | **1.54×** | 0 |
| Select-Only (`-S`, `sync_off`) | `c=8` | **182,067.22 qps** | 0.044 ms | 191,272.01 qps | 130,320.71 qps | **1.40×** | 0 |
| Select-Only (`-S`, `sync_off`) | `c=32` | **324,063.67 qps** | 0.099 ms | 344,440.66 qps | 262,302.09 qps | **1.24×** | 0 |
| Select-Only (`-S`, `sync_off`) | `c=64` | **328,053.03 qps** | 0.195 ms | 328,319.46 qps | 310,246.85 qps | **1.06×** | 0 |
| Select-Only (`-S`, `sync_off`) | `c=128` | **321,694.22 qps** | 0.398 ms | 345,136.24 qps | — (`max_conn=100`) | — | 0 |
| 5-Stmt TPC-B (`-b tpcb-like`, `sync_off`) | `c=1` | **2,699.28 tps** | 0.370 ms | 2,787.58 tps | 2,625.80 tps | **1.03×** | 0 |
| 5-Stmt TPC-B (`-b tpcb-like`, `sync_off`) | `c=8` | **14,521.09 tps** | 0.551 ms | 16,509.07 tps | 5,946.32 tps | **2.44×** | 0 |
| 5-Stmt TPC-B (`-b tpcb-like`, `sync_off`) | `c=32` | **30,487.86 tps** | 1.050 ms | 30,889.52 tps | 4,909.62 tps | **6.21×** | 0 |
| 5-Stmt TPC-B (`-b tpcb-like`, `sync_off`) | `c=64` | **34,791.64 tps** | 1.840 ms | 34,417.44 tps | 4,314.35 tps | **8.06×** | 0 |
| 5-Stmt TPC-B (`-b tpcb-like`, `sync_off`) | `c=128` | **34,208.95 tps** | 3.742 ms | 35,546.85 tps | — (`max_conn=100`) | — | 0 |
| 5-Stmt TPC-B Durable (`-b tpcb-like`, `sync_on`) | `c=1` | **96.29 tps** | 10.385 ms | 92.05 tps | 88.62 tps | **1.09×** | 0 |
| 5-Stmt TPC-B Durable (`-b tpcb-like`, `sync_on`) | `c=32` | **3,193.91 tps** | 10.019 ms | 3,099.07 tps | 96.50 tps | **33.10×** | 0 |
| 5-Stmt TPC-B Durable (`-b tpcb-like`, `sync_on`) | `c=64` | **3,531.21 tps** | 18.124 ms | 5,730.55 tps | 95.15 tps | **37.11×** | 0 |
| 5-Stmt TPC-B Durable (`-b tpcb-like`, `sync_on`) | `c=128` | **5,696.73 tps** | 22.469 ms | 6,042.02 tps | 91.38 tps (`c=90`) | **62.34×** | 0 |

---

## 2. Full 57-Metric PG-Wire Release Gate (`scripts/perf_gate.sh --protocol pgwire --tier release`)

`perf_gate_check.py` result: **`57 checked, 0 placeholder skipped, ok`**. Even under the `CPUQuota=600%` resource guardrail, `Nano v5.1.0` leads `PG 18.4` on **55 of 57** metrics (`13/15` `1m_row`, `6/6` `pgbench`, and **`36/36` Wire `pg35`** — up from `35/36` in `v5.0.0`).

### 2.1 `1m_row` Suite (1,000,000 Rows, Wire-to-Wire, Throughput — Higher Is Better)

| Metric | Pre-5.0 Base | Nano v5.0.0 (Unthrottled) | Nano v5.1.0 (Guarded) | PG 18.4 |
|---|---:|---:|---:|---:|
| `1m_row.copy_1m_rows_per_sec` | 165,692.86 | 304,063.64 | **303,371.80 rows/s** | 250,824.57 |
| `1m_row.m12_mixed_80_20_c32_ops` | 132,667.48 | 186,054.88 | **166,722.36 ops/s** | 168,512.56 |
| `1m_row.m4_desc_secidx_limit20_qps` | 7,444.01 | 7,452.10 | **6,703.92 qps** | 15.30 |
| `1m_row.m5_range_topk_qps` | 2,132.74 | 5,478.61 | **5,231.54 qps** | 827.46 |
| `1m_row.plpgsql_10k_loop_qps` | 649.26 | 655.85 | **633.91 qps** | 347.82 |
| `1m_row.point_pk_c1_qps` | 17,033.79 | 26,047.94 | **24,501.39 qps** | 13,329.95 |
| `1m_row.point_pk_c32_qps` | 194,197.49 | 244,422.80 | **246,483.09 qps** | 186,853.24 |
| `1m_row.raw_2stmt_rc_c1_tps` | 2,591.06 | 4,525.90 | **4,357.96 tps** | 4,363.35 |
| `1m_row.smfi_high_card_hit_qps` | 6,807.51 | 8,703.04 | **7,145.61 qps** | 19.49 |
| `1m_row.smfi_high_card_miss_qps` | 7,430.87 | 8,853.89 | **8,457.68 qps** | 19.49 |
| `1m_row.smfi_low_card_count_star_qps` | 7,939.42 | 12,573.28 | **11,242.08 qps** | 18.65 |
| `1m_row.smfi_low_card_limit20_qps` | 8,918.93 | 11,367.87 | **11,832.47 qps** | 10,808.94 |
| `1m_row.smfi_low_card_null_range_qps` | 4,556.42 | 5,504.64 | **5,228.79 qps** | 20.18 |
| `1m_row.tpcb_5stmt_c32_sync_off_tps` | 4,407.59 | 27,970.52 | **26,453.25 tps** | 12,600.21 |
| `1m_row.tpcb_5stmt_c32_sync_on_tps` | 735.12 | 1,049.28 | **756.57 tps** | 376.13 |

### 2.2 Gate `pgbench` Suite (`Pre-5.0` vs `v5.0.0` vs `v5.1.0` vs `PG 18.4`)

| Metric | Pre-5.0 Base | Nano v5.0.0 | Nano v5.1.0 | PG 18.4 |
|---|---:|---:|---:|---:|
| `pgbench.m12_mixed_80_20_c32_ops` | 151,612.90 | 219,417.46 | **187,754.17** | 176,988.47 |
| `pgbench.pgbench_select_c1_qps` | 17,986.79 | 25,743.85 | **25,054.09** | 14,620.26 |
| `pgbench.pgbench_select_c32_qps` | 197,708.94 | 258,212.67 | **233,222.98** | 187,791.35 |
| `pgbench.raw_2stmt_rc_c1_tps` | 2,760.24 | 5,168.99 | **4,621.67** | 4,016.16 |
| `pgbench.tpcb_5stmt_c32_sync_off_tps` | 6,414.98 | 27,236.80 | **27,006.60** | 25,847.14 |
| `pgbench.tpcb_5stmt_c32_sync_on_tps` | 655.84 | 665.50 | **659.05** | 434.76 |

### 2.3 Wire `pg35` All 35 Categories + Geomean (Latency in µs — Lower Is Better)

`pg35_geomean_us = 312.80 µs` (`0.66×` of Pre-5.0's `472.75 µs`, virtually matching `v5.0.0`'s `310.11 µs` while running under `CPUQuota=600%` guardrails, and **`5.52×` faster than PG 18.4**'s `1,728.02 µs`). `v5.1.0` now leads `PG 18.4` on all **36 of 36** Wire `pg35` metrics (`pg35_set_show_reset_us` improved from `291.12 µs` in `v5.0.0` to **`247.32 µs`** vs `PG 18.4`'s `252.54 µs`).

| Metric | Pre-5.0 Base (µs) | Nano v5.0.0 (µs) | Nano v5.1.0 (µs) | PG 18.4 (µs) |
|---|---:|---:|---:|---:|
| `pg35_geomean_us` | 472.75 | 310.11 | **312.80** | 1,728.02 |
| `pg35_create_table_us` | 871.88 | 886.26 | **924.38** | 21,974.91 |
| `pg35_create_index_us` | 799.29 | 921.67 | **813.72** | 22,362.62 |
| `pg35_alter_table_us` | 860.57 | 871.58 | **880.38** | 20,861.54 |
| `pg35_drop_table_us` | 418.51 | 456.23 | **467.80** | 10,695.82 |
| `pg35_create_drop_view_us` | 509.92 | 507.11 | **473.88** | 17,884.99 |
| `pg35_refresh_matview_us` | 1,575.41 | 1,680.62 | **1,667.83** | 13,915.78 |
| `pg35_truncate_us` | 2,479.22 | 2,120.86 | **1,876.50** | 67,159.84 |
| `pg35_insert_single_us` | 278.14 | 244.66 | **236.81** | 10,745.13 |
| `pg35_insert_multi_row_us` | 634.58 | 478.28 | **563.59** | 10,798.12 |
| `pg35_insert_select_us` | 534.25 | 414.68 | **440.61** | 10,886.37 |
| `pg35_update_point_us` | 344.62 | 251.99 | **275.30** | 10,605.10 |
| `pg35_delete_point_us` | 304.81 | 246.91 | **271.19** | 10,454.14 |
| `pg35_upsert_us` | 317.79 | 245.36 | **276.20** | 10,473.98 |
| `pg35_update_subquery_us` | 485.56 | 383.76 | **409.41** | 10,509.01 |
| `pg35_point_lookup_us` | 274.43 | 154.23 | **180.29** | 244.90 |
| `pg35_full_scan_filter_us` | 219.67 | 202.53 | **170.58** | 300.99 |
| `pg35_aggregation_us` | 220.36 | 149.42 | **167.26** | 335.18 |
| `pg35_inner_join_us` | 1,098.00 | 244.91 | **256.08** | 308.01 |
| `pg35_left_join_us` | 1,066.58 | 203.89 | **218.92** | 312.30 |
| `pg35_4_table_join_us` | 2,819.70 | 312.34 | **337.73** | 570.65 |
| `pg35_scalar_subquery_us` | 211.05 | 174.18 | **159.39** | 396.82 |
| `pg35_exists_subquery_us` | 214.67 | 157.25 | **147.06** | 519.88 |
| `pg35_in_subquery_us` | 232.77 | 179.68 | **169.64** | 446.85 |
| `pg35_cte_us` | 1,013.34 | 367.54 | **377.00** | 562.17 |
| `pg35_recursive_cte_us` | 691.30 | 270.77 | **284.00** | 371.33 |
| `pg35_window_funcs_us` | 305.74 | 196.65 | **205.62** | 545.13 |
| `pg35_union_us` | 238.97 | 189.32 | **156.77** | 350.25 |
| `pg35_distinct_us` | 202.53 | 133.59 | **169.15** | 249.72 |
| `pg35_order_limit_us` | 224.25 | 151.73 | **149.72** | 316.18 |
| `pg35_case_expr_us` | 237.07 | 201.51 | **191.35** | 282.55 |
| `pg35_like_between_in_us` | 245.01 | 163.85 | **175.32** | 308.38 |
| `pg35_string_ops_us` | 248.93 | 203.90 | **209.73** | 295.68 |
| `pg35_transaction_ctl_us` | 850.92 | 798.50 | **802.04** | 10,765.68 |
| `pg35_prepared_stmts_us` | 447.27 | 227.04 | **200.38** | 264.81 |
| `pg35_set_show_reset_us` | 299.39 | 291.12 | **247.32** | 252.54 |

---

## 3. Embedded `pg35` (`benches/public/pg35_run.py`, `ROUNDS=2`, 35/35 Faster Than PG 18.4)

Executed against `PostgreSQL 18.4` (`127.0.0.1:25433`). **35 of 35 categories** remain faster on `v5.1.0` than PG 18.4 (`v5.1.0` point lookup dropped further from `10.47 µs` in `v5.0.0` to **`6.79 µs`**; `INSERT single` dropped from `12.86 µs` to **`11.82 µs`**). As noted in [`PG35_BENCHMARK.md`](PG35_BENCHMARK.md), Embedded `pg35` runs Nano in-process and in memory against networked fsyncing PostgreSQL 18.4.

| Category | v5.0.0 (µs) | Nano v5.1.0 | PG 18.4 | PG / v5.1.0 |
|---|---:|---:|---:|---:|
| `CREATE TABLE` | 311.17 | 358.4 µs | 29.25 ms | **81.6×** |
| `CREATE INDEX` | 470.60 | 427.3 µs | 27.37 ms | **64.1×** |
| `ALTER TABLE` | 318.08 | 349.2 µs | 24.33 ms | **69.7×** |
| `DROP TABLE` | 240.10 | 219.0 µs | 12.23 ms | **55.9×** |
| `CREATE/DROP VIEW` | 183.61 | 193.0 µs | 23.50 ms | **121.8×** |
| `REFRESH MATVIEW` | 826.65 | 970.2 µs | 14.00 ms | **14.4×** |
| `TRUNCATE` | 262.79 | 270.1 µs | 74.65 ms | **276.4×** |
| `INSERT single` | 12.86 | 11.82 µs | 12.46 ms | **1,054.0×** |
| `INSERT multi-row` | 208.12 | 191.7 µs | 12.05 ms | **62.9×** |
| `INSERT..SELECT` | 180.76 | 170.2 µs | 12.48 ms | **73.3×** |
| `UPDATE point` | 29.42 | 32.27 µs | 11.93 ms | **369.5×** |
| `DELETE point` | 11.20 | 16.67 µs | 13.22 ms | **793.0×** |
| `UPSERT` | 77.52 | 77.16 µs | 10.97 ms | **142.2×** |
| `UPDATE+subquery` | 177.57 | 164.3 µs | 13.16 ms | **80.1×** |
| `Point lookup` | 10.47 | 6.79 µs | 193.4 µs | **28.5×** |
| `Full scan+filter` | 32.20 | 30.10 µs | 253.5 µs | **8.4×** |
| `Aggregation` | 3.95 | 3.77 µs | 265.5 µs | **70.4×** |
| `INNER JOIN` | 44.28 | 35.78 µs | 237.3 µs | **6.6×** |
| `LEFT JOIN` | 29.55 | 25.02 µs | 256.3 µs | **10.2×** |
| `4-table JOIN` | 81.67 | 79.48 µs | 515.4 µs | **6.5×** |
| `Scalar subquery` | 5.13 | 5.34 µs | 351.3 µs | **65.8×** |
| `EXISTS subquery` | 7.53 | 8.17 µs | 458.0 µs | **56.1×** |
| `IN subquery` | 8.25 | 7.79 µs | 366.2 µs | **47.0×** |
| `CTE` | 10.33 | 10.53 µs | 464.7 µs | **44.1×** |
| `Recursive CTE` | 7.73 | 6.43 µs | 299.7 µs | **46.6×** |
| `Window funcs` | 24.97 | 24.22 µs | 482.9 µs | **19.9×** |
| `UNION` | 10.61 | 11.28 µs | 315.4 µs | **28.0×** |
| `DISTINCT` | 2.69 | 2.91 µs | 231.5 µs | **79.6×** |
| `ORDER+LIMIT` | 112.92 | 121.3 µs | 275.8 µs | **2.3×** |
| `CASE expr` | 19.49 | 19.82 µs | 258.3 µs | **13.0×** |
| `LIKE/BETWEEN/IN` | 14.58 | 14.08 µs | 280.5 µs | **19.9×** |
| `String ops` | 17.20 | 16.39 µs | 274.0 µs | **16.7×** |
| `Transaction ctl` | 70.64 | 70.47 µs | 12.45 ms | **176.7×** |
| `Prepared stmts` | 9.00 | 9.38 µs | 416.1 µs | **44.4×** |
| `SET/SHOW/RESET` | 4.87 | 5.16 µs | 367.1 µs | **71.2×** |

---

## 4. Constant-Time Infinite-Depth Pagination (`tests/pagination_depth_curve.rs --release`)

All 5 pagination shapes passed with `ratio_vs_shallowest` bounded between **`0.92×` and `1.06×`** at `depth = 9,000` (`N = 10,000`, `page = 10`, p50 over 25 runs, output recorded in [`perf/pagination_depth_curve.json`](../../perf/pagination_depth_curve.json)).

| Query Shape | Pre-5.0 `d=0` | Pre-5.0 `d=9000` | v5.0.0 `d=9000` (ratio) | v5.1.0 `d=0` | v5.1.0 `d=9000` (ratio) |
|---|---:|---:|---:|---:|---:|
| `OFFSET, no ORDER BY` | 10.89 µs | 1,254.90 µs (`115.22×`) | 21.67 µs (`1.13×`) | 17.53 µs | **18.56 µs** (`1.06×`) |
| `OFFSET, ORDER BY id` | 36.32 µs | 4,812.22 µs (`132.50×`) | 17.47 µs (`0.92×`) | 16.70 µs | **15.29 µs** (`0.92×`) |
| `OFFSET, ORDER BY created_at DESC` | 5,361.35 µs | 8,880.17 µs (`1.66×`) | 18.88 µs (`0.93×`) | 20.13 µs | **18.66 µs** (`0.93×`) |
| `keyset, WHERE id > b` | 38.78 µs | 34.52 µs (`0.89×`) | 22.07 µs (`0.97×`) | 21.54 µs | **20.52 µs** (`0.95×`) |
| `keyset, tuple (created_at, id)` | 5,282.27 µs | 5,866.85 µs (`1.11×`) | 26.32 µs (`1.06×`) | 24.92 µs | **24.32 µs** (`0.98×`) |

---

## 5. 5-Mode Branch Scaling & Post-Churn Footprint (`v5.1.0`)

Executed under cgroup resource guardrails (`CPUQuota=600%`, `nice 15`) with client containers limited to `--cpus=4 --memory=4g`.

### 5.1 Part A — `main` Write Throughput vs. Branch Count (`0`, `1`, `10`, `50`/`100` Live Branches)

> **Harness caveat:** `pgbench` `c=1` and `c=8` point-`UPDATE` TPS measured continuous server throughput inside a persistent PG-Wire connection. In contrast, the fork/detach/bulk timings in parentheses invoked a separate short-lived `docker run --rm ... psql` client per SQL statement (~1.1 s container startup overhead per call).

| Mode | Branches | `main` `c=1` Point `UPDATE` TPS | `main` `c=8` Point `UPDATE` TPS | Notes / Per-Step Client-Wrapped Wall Time |
|---|---:|---:|---:|---|
| Baseline (`main` only) | `0` | `15,194.17` | `62,520.26` | Bulk 10k scan (`1st: 1,515.90 ms` / `2nd: 1,557.53 ms`, includes ~1.1 s `docker run` overhead) |
| **`SOFT`** (`mvcc`) | `1` | `14,481.52` | **70,325.02** | Fork `1,158.33 ms` (includes ~1.1 s `docker run`) |
| **`SOFT`** (`mvcc`) | `10` | `14,101.71` | **70,056.03** | Fork all 10 `12,135.14 ms` (10 `docker run` calls) |
| **`SOFT`** (`mvcc`) | `100` | `14,249.73` | **60,484.38** | Fork all 100 `126,275.53 ms` (100 `docker run` calls); zero freeze-hook tax across 1–100 branches |
| **`ADAPTIVE`** | `1` | — | **67,854.64** | Zero-hook MVCC before threshold trigger |
| **`ADAPTIVE`** | `10` | — | **64,087.95** | Zero-hook MVCC across 10 branches |
| **`ADAPTIVE`** | `100` | — | **65,138.00** | Zero-hook MVCC across 100 branches |
| **`EPHEMERAL`** | `1` | — | **63,331.63** | Zero-hook MVCC with auto-TTL & no rescue |
| **`EPHEMERAL`** | `10` | — | **64,709.67** | Zero-hook MVCC across 10 branches |
| **`EPHEMERAL`** | `100` | — | **65,424.34** | Zero-hook MVCC across 100 branches |
| **`HARD`** (`detached`) | `1` | — | **67,915.41** | Fork+wait `1,669.26 ms` (includes ~1.1 s `docker run`); zero parent write hook once detached |
| **`HARD`** (`detached`) | `10` | — | **61,650.42** | 10× fork+wait `14,946.93 ms` (10 `docker run` calls) |
| **`EAGER`** (`eager_cow`) | `1` | — | **53,203.99** | Synchronously checks write-gate Ribbon filter |
| **`EAGER`** (`eager_cow`) | `10` | — | **46,570.26** | 10 active freeze-hook branches |
| **`EAGER`** (`eager_cow`) | `50` | — | **28,382.59** | 50 active freeze-hook branches under `CPUQuota=600%` |

### 5.2 Part B — Post-Churn Branch Footprint & Scan Telemetry (`5,000` `UPDATE`s on `main`, `10,000` Rows)

Each branch was forked from a 10,000-row table, `main` received `5,000` `UPDATE`s, and `hdb_branches` was inspected after branch scans (where `1st` / `2nd` scan wall times also include ~1.1 s `docker run` startup per call):

| Branch | Mode | `storage_status` | `live_bytes` | `delta_bytes` | `frozen_bytes` | `hwm_bytes` | Scan Wall Time (`1st` / `2nd`, incl. ~1.1 s `docker run`) |
|---|---|---|---:|---:|---:|---:|---|
| `b_soft` | `soft` | `dedup_mvcc` | **1,166** | 0 | 0 | **1,166** | `1,269.36 ms` / `1,319.70 ms` |
| `b_adap` | `adaptive` | `dedup_hydrated(1/7)` | **2,758,224** | 0 | **1,997,788** | **2,758,224** | `1,419.82 ms` -> hydrate `1,282.12 ms` -> `1,331.91 ms` |
| `b_eager` | `eager` | `dedup_cow` | **998,952** | 0 | **997,786** | **998,952** | `1,167.33 ms` / `1,161.89 ms` |
| `b_hard` | `hard` | `detached` | **2,762,717** | 0 | **1,997,788** | **2,762,717** | `1,252.61 ms` / `1,235.69 ms` |
| `b_eph` | `ephemeral` | `dedup_mvcc` | **1,166** | 0 | 0 | **1,166** | `1,216.62 ms` / `1,186.34 ms` |

See [`docs/guides/branching-modes.md`](../guides/branching-modes.md) for SQL syntax, configuration keys, and live `SHOW BRANCHES` / `hdb_branches` / `hdb_branch_diff` examples.

---

## How to Reproduce

```bash
# 1. Full 57-metric PG-Wire release gate (PostgreSQL 18.4 on 127.0.0.1:25433)
PERF_GATE_TIER=release scripts/perf_gate.sh --protocol pgwire

# 2. Embedded pg35 suite beside PostgreSQL 18.4
benches/public/pg35_run.py out candidate=.

# 3. Constant-time infinite-depth pagination curve
cargo test --release --test pagination_depth_curve -- --ignored --nocapture
```
