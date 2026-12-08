# HeliosDB-Nano v5.0.0 vs Pre-5.0 & PostgreSQL 18.4: Release Benchmark

All measurements below were recorded on one host (16 logical CPUs, Linux `x86_64`) against stock **PostgreSQL 18.4** (`postgres:18.4`, `127.0.0.1:25433`) using the verified release build of **HeliosDB-Nano v5.0.0** (`rustc 1.100.0 (0ef1bc386 2026-11-09)`, `--release --locked`):

| Artifact / Suite | Scope | Verification |
|---|---|---|
| `heliosdb-nano` v5.0.0 release binary | Server + CLI + REPL | SHA-256 `0c76262b500a3d9e900c22f1c06d6d9c20ea89ed16c8cd18e693317da54fc03a` |
| 1-Node Official `pgbench` (`c = 1..128`) | `-S`, `-b tpcb-like` (`sync_off`), durable `-b tpcb-like` (`sync_on`) | Official `pgbench` (`-s 1 -M prepared -n -T 10`, `0` failed txs) + `/proc/<pid>/task` thread snapshots |
| Sharded 3-Node + `HeliosProxy` `pgbench` (`c = 1..64`) | 3 shards (`16,384` slots) via `HeliosProxy` | Official `pgbench` (`-S`, co-located single-key OLTP, 3-shard fan-out `-b tpcb-like`, `0` failed txs) |
| PG-Wire 57-Metric Gate (`release` & `ci`) | Wire `pg35`, `pgbench`, `1m_row` vs pre-5.0 & PG 18.4 | `perf_gate_check.py`: **57/57 passed** (`release`: **56/57 > 1.00× PG 18.4**) |
| Embedded `pg35` (`v4.42.0` vs `v5.0.0` vs PG 18.4) | 35 SQL categories, 2 rounds, 300 iterations | `benches/public/pg35_run.py`: **35/35 faster than PG 18.4** |
| Infinite-Depth Pagination Audit (`depth = 0..9,000`) | 5 query shapes (`N = 10,000`, `page = 10`, p50) | `perf/pagination_depth_curve.json` (`tests/pagination_depth_curve.rs`) |

---

## 1. Official 1-Node `pgbench` (`c = 1 .. 128`) vs PostgreSQL 18.4

Measured with official PostgreSQL `pgbench` (`-s 1`, `100,000` accounts, `-M prepared -n -T 10`), `0` failed transactions across every Nano run. Stock PostgreSQL 18.4 ships with `max_connections = 100` (durable `sync_on` high-concurrency cell capped at `c = 90` on PG; Nano tested up to `c = 128`).

### 1.1 Select-Only (`pgbench -S -M prepared`)

| Clients | Nano v5.0.0 (qps) | Nano Avg Latency | PG 18.4 (qps) | PG Avg Latency | Speedup vs PG |
|---:|---:|---:|---:|---:|---:|
| `c=1` | 28,480.70 | 0.035 ms | 17,696.52 | 0.057 ms | **1.61×** |
| `c=4` | 105,780.55 | 0.038 ms | 68,955.93 | 0.058 ms | **1.53×** |
| `c=8` | 191,272.01 | 0.042 ms | 130,320.71 | 0.061 ms | **1.47×** |
| `c=16` | 280,788.55 | 0.057 ms | 220,804.06 | 0.072 ms | **1.27×** |
| `c=32` | 344,440.66 | 0.093 ms | 262,302.09 | 0.122 ms | **1.31×** |
| `c=64` | 328,319.46 | 0.195 ms | 310,246.85 | 0.206 ms | **1.06×** |
| `c=128` | **345,136.24** | 0.371 ms | — (`max_conn=100`) | — | — |

### 1.2 Full 5-Statement TPC-B (`pgbench -b tpcb-like -M prepared`, `sync_off`)

| Clients | Nano v5.0.0 (tps) | Nano Avg Latency | PG 18.4 (tps) | PG Avg Latency | Speedup vs PG |
|---:|---:|---:|---:|---:|---:|
| `c=1` | 2,787.58 | 0.359 ms | 2,625.80 | 0.381 ms | **1.06×** |
| `c=4` | 8,487.54 | 0.471 ms | 6,504.02 | 0.615 ms | **1.30×** |
| `c=8` | 16,509.07 | 0.485 ms | 5,946.32 | 1.345 ms | **2.78×** |
| `c=16` | 25,547.81 | 0.626 ms | 5,257.07 | 3.044 ms | **4.86×** |
| `c=32` | 30,889.52 | 1.036 ms | 4,909.62 | 6.518 ms | **6.29×** |
| `c=64` | **34,417.44** | 1.860 ms | 4,314.35 | 14.834 ms | **7.98×** |
| `c=128` | **35,546.85** | 3.601 ms | — (`max_conn=100`) | — | — |

### 1.3 Durable Full TPC-B (`pgbench -b tpcb-like -M prepared`, `sync_on` / `nano-lgwr` vs PG `synchronous_commit=on`)

Under durable WAL sync (`durable_commit = true`), Nano v5.0.0 routes redo commit records through the adaptive `DirectRedoLgwr` (`"nano-lgwr"`) coalescing thread. At `c=1`, a single standalone commit is bounded by physical `fdatasync` latency (~10.8 ms on both engines). Under concurrency (`c = 32 .. 128`), `nano-lgwr` batches concurrent commit cohorts into single `fdatasync` flushes:

| Clients | Nano v5.0.0 (tps) | Nano Avg Latency | PG 18.4 (tps) | PG Avg Latency | Speedup vs PG |
|---:|---:|---:|---:|---:|---:|
| `c=1` | 92.05 | 10.864 ms | 88.62 | 11.285 ms | **1.04×** |
| `c=32` | **3,099.07** | 10.326 ms | 96.50 | 331.597 ms | **32.11×** |
| `c=64` | **5,730.55** | 11.168 ms | 95.15 | 672.639 ms | **60.23×** |
| `c=90` (PG cap) | — | — | 91.38 | 984.926 ms | — |
| `c=128` | **6,042.02** | 21.185 ms | — (`max_conn=100`) | — | **66.12×** (vs PG `c=90`) |

---

## 2. Adaptive Concurrency Controller & Idle Hibernation (`/proc/<pid>/task`)

Nano v5.0.0 activates write-combiner stripes (`hdb-comb-*`), L3-CCX PG wire I/O shards (`pgwire-io-0..7`), and `DirectRedoLgwr` (`nano-lgwr`) only when workload demand rises, and hibernates idle workers after the idle window elapses:

| Mode / Phase | Total OS Threads | `nano-lgwr` | `hdb-comb-*` | `pgwire-io-*` | Notes |
|---|---:|---:|---:|---:|---|
| `sync_off` cold startup | **25** | 0 | **0** | 1 (`pgwire-io-2`) | Cold baseline before load |
| `sync_off` active `c=64` | **42** | 0 | **1** (`hdb-comb-1`) | 17 (`pgwire-io-0..7`) | Full shard + combiner activation |
| `sync_off` after 13s idle | **32** | 0 | **0** | 8 (1/shard) | `hdb-comb-*` & extra I/O workers exited cleanly |
| `sync_on` cold startup | **26** | **1** | **0** | 1 (`pgwire-io-5`) | `nano-lgwr` armed, parked on `doorbell_cv` |
| `sync_on` active `c=128` | **42** | **1** | **1** (`hdb-comb-13`) | 16 (`pgwire-io-0..7`) | High-concurrency cohort coalescing |
| `sync_on` after 13s idle | **33** | **1** (parked 0% CPU) | **0** | 8 (1/shard) | Combiner hibernated; `nano-lgwr` parked |

---

## 3. Sharded 3-Node Nano v5.0.0 (`16,384` Slots) + `HeliosProxy` Official `pgbench`

Three `heliosdb-nano` v5.0.0 shard primaries (`shard-0`: `33,211`, `shard-1`: `33,434`, `shard-2`: `33,355` `pgbench_accounts` rows across 16,384 slots) behind `HeliosProxy` (with proxy result cache disabled so every query hits the live storage engine; `two_phase_commit = false`; `0` failed transactions):

| Clients | Select-Only `-S` (`-M prepared`) | Co-Located Single-Key OLTP (`-M prepared`) | 3-Shard Fan-Out `tpcb-like` (`-M simple`) |
|---:|---:|---:|---:|
| `c=1` | 4,197.65 qps (0.238 ms) | 809.43 tps (1.235 ms) | 287.74 tps (3.475 ms) |
| `c=4` | 12,018.31 qps (0.333 ms) | 2,499.56 tps (1.600 ms) | 819.17 tps (4.883 ms) |
| `c=8` | 22,025.18 qps (0.363 ms) | 4,312.80 tps (1.855 ms) | 1,510.25 tps (5.297 ms) |
| `c=16` | 36,524.23 qps (0.438 ms) | 7,125.43 tps (2.245 ms) | 2,320.42 tps (6.895 ms) |
| `c=32` | 44,384.45 qps (0.721 ms) | 8,412.91 tps (3.804 ms) | **2,814.57 tps** (11.369 ms) |
| `c=64` | **50,000.29 qps** (1.280 ms) | **9,464.89 tps** (6.762 ms) | 2,810.53 tps (22.771 ms) |

Operational notes observed on sharded fan-out `tpcb-like` (tracked for joint Nano/HeliosProxy follow-up):
- **`SHARD REFERENCE` fan-out writes** work through `HeliosProxy` under `-M simple` (`two_phase_commit = false`); under `two_phase_commit = true`, Nano 5.0 does not yet parse SQL `PREPARE TRANSACTION` / `COMMIT PREPARED`, and under `-M prepared`, `RoutePlan::BroadcastWrite` bind substitution in HeliosProxy returned a parameter-count mismatch on multi-parameter `UPDATE pgbench_tellers`. Single-shard `-M prepared` (`-S` and co-located OLTP) completed with `0` errors through `c=64`.

---

## 4. PG-Wire 57-Metric Performance Gate (`release` & `ci`) vs Pre-5.0 & PG 18.4

Both `scripts/perf_gate.sh --protocol pgwire` (`release` and `ci`) passed (`57 checked, 0 failed`). In `release`, Nano v5.0.0 outperforms PostgreSQL 18.4 on **56 of 57** metrics (`15/15` in `1m_row`, `6/6` in `pgbench`, `35/36` in Wire `pg35`), improving Wire `pg35_geomean_us` from **472.75 µs** (pre-5.0) to **310.11 µs** (**1.52× faster than pre-5.0**, **5.57× faster than PG 18.4** `1,728.02 µs`).

### 4.1 `1m_row` Suite (1,000,000 Rows, Wire-to-Wire, Throughput — Higher Is Better)

| Metric | Pre-5.0 Base | Nano v5.0.0 | PG 18.4 | v5 / Pre-5.0 | v5 / PG 18.4 |
|---|---:|---:|---:|---:|---:|
| `copy_1m_rows_per_sec` | 165,692.86 | **304,063.64** | 250,824.57 | **1.84×** | **1.21×** |
| `m12_mixed_80_20_c32_ops` | 132,667.48 | **186,054.88** | 168,512.56 | **1.40×** | **1.10×** |
| `m4_desc_secidx_limit20_qps` | 7,444.01 | **7,452.10** | 15.30 | 1.00× | **487.01×** |
| `m5_range_topk_qps` | 2,132.74 | **5,478.61** | 827.46 | **2.57×** | **6.62×** |
| `plpgsql_10k_loop_qps` | 649.26 | **655.85** | 347.82 | **1.01×** | **1.89×** |
| `point_pk_c1_qps` | 17,033.79 | **26,047.94** | 13,329.95 | **1.53×** | **1.95×** |
| `point_pk_c32_qps` | 194,197.49 | **244,422.80** | 186,853.24 | **1.26×** | **1.31×** |
| `raw_2stmt_rc_c1_tps` | 2,591.06 | **4,525.90** | 4,363.35 | **1.75×** | **1.04×** |
| `smfi_high_card_hit_qps` | 6,807.51 | **8,703.04** | 19.49 | **1.28×** | **446.62×** |
| `smfi_high_card_miss_qps` | 7,430.87 | **8,853.89** | 19.49 | **1.19×** | **454.39×** |
| `smfi_low_card_count_star_qps` | 7,939.42 | **12,573.28** | 18.65 | **1.58×** | **674.32×** |
| `smfi_low_card_limit20_qps` | 8,918.93 | **11,367.87** | 10,808.94 | **1.27×** | **1.05×** |
| `smfi_low_card_null_range_qps` | 4,556.42 | **5,504.64** | 20.18 | **1.21×** | **272.79×** |
| `tpcb_5stmt_c32_sync_off_tps` | 4,407.59 | **27,970.52** | 12,600.21 | **6.35×** | **2.22×** |
| `tpcb_5stmt_c32_sync_on_tps` | 735.12 | **1,049.28** | 376.13 | **1.43×** | **2.79×** |

### 4.2 Gate `pgbench` Summary (`100,000` Rows, Wire-to-Wire, Throughput — Higher Is Better)

| Metric | Pre-5.0 Base | Nano v5.0.0 | PG 18.4 | v5 / Pre-5.0 | v5 / PG 18.4 |
|---|---:|---:|---:|---:|---:|
| `pgbench.m12_mixed_80_20_c32_ops` | 151,612.90 | **219,417.46** | 176,988.47 | **1.45×** | **1.24×** |
| `pgbench.pgbench_select_c1_qps` | 17,986.79 | **25,743.85** | 14,620.26 | **1.43×** | **1.76×** |
| `pgbench.pgbench_select_c32_qps` | 197,708.94 | **258,212.67** | 187,791.35 | **1.31×** | **1.37×** |
| `pgbench.raw_2stmt_rc_c1_tps` | 2,760.24 | **5,168.99** | 4,016.16 | **1.87×** | **1.29×** |
| `pgbench.tpcb_5stmt_c32_sync_off_tps` | 6,414.98 | **27,236.80** | 25,847.14 | **4.25×** | **1.05×** |
| `pgbench.tpcb_5stmt_c32_sync_on_tps` | 655.84 | **665.50** | 434.76 | **1.01×** | **1.53×** |

*(Note: CI receipt checks 20k rows at 16 clients; release receipt checks 1M/100k rows at 32 clients. Full CI receipt passes 57/57 as well, with `pg35_geomean_us = 302.56 µs` vs PG 18.4 `1,686.76 µs`, `5.57×` faster.)*

### 4.3 Wire `pg35` All 35 Categories + Geomean (Latency in µs — Lower Is Better)

| Metric | Pre-5.0 Base (µs) | Nano v5.0.0 (µs) | PG 18.4 (µs) | v5 vs Pre-5.0 | PG / v5 |
|---|---:|---:|---:|---:|---:|
| `pg35_geomean_us` | 472.75 | **310.11** | 1,728.02 | **1.52× faster** | **5.57×** |
| `pg35_create_table_us` | 871.88 | 886.26 | 21,974.91 | 0.98× | **24.80×** |
| `pg35_create_index_us` | 799.29 | 921.67 | 22,362.62 | 0.87× | **24.26×** |
| `pg35_alter_table_us` | 860.57 | 871.58 | 20,861.54 | 0.99× | **23.94×** |
| `pg35_drop_table_us` | 418.51 | 456.23 | 10,695.82 | 0.92× | **23.44×** |
| `pg35_create_drop_view_us` | 509.92 | **507.11** | 17,884.99 | **1.01×** | **35.27×** |
| `pg35_refresh_matview_us` | 1,575.41 | 1,680.62 | 13,915.78 | 0.94× | **8.28×** |
| `pg35_truncate_us` | 2,479.22 | **2,120.86** | 67,159.84 | **1.17×** | **31.67×** |
| `pg35_insert_single_us` | 278.14 | **244.66** | 10,745.13 | **1.14×** | **43.92×** |
| `pg35_insert_multi_row_us` | 634.58 | **478.28** | 10,798.12 | **1.33×** | **22.58×** |
| `pg35_insert_select_us` | 534.25 | **414.68** | 10,886.37 | **1.29×** | **26.25×** |
| `pg35_update_point_us` | 344.62 | **251.99** | 10,605.10 | **1.37×** | **42.08×** |
| `pg35_delete_point_us` | 304.81 | **246.91** | 10,454.14 | **1.23×** | **42.34×** |
| `pg35_upsert_us` | 317.79 | **245.36** | 10,473.98 | **1.30×** | **42.69×** |
| `pg35_update_subquery_us` | 485.56 | **383.76** | 10,509.01 | **1.27×** | **27.38×** |
| `pg35_point_lookup_us` | 274.43 | **154.23** | 244.90 | **1.78×** | **1.59×** |
| `pg35_full_scan_filter_us` | 219.67 | **202.53** | 300.99 | **1.08×** | **1.49×** |
| `pg35_aggregation_us` | 220.36 | **149.42** | 335.18 | **1.47×** | **2.24×** |
| `pg35_inner_join_us` | 1,098.00 | **244.91** | 308.01 | **4.48×** | **1.26×** |
| `pg35_left_join_us` | 1,066.58 | **203.89** | 312.30 | **5.23×** | **1.53×** |
| `pg35_4_table_join_us` | 2,819.70 | **312.34** | 570.65 | **9.03×** | **1.83×** |
| `pg35_scalar_subquery_us` | 211.05 | **174.18** | 396.82 | **1.21×** | **2.28×** |
| `pg35_exists_subquery_us` | 214.67 | **157.25** | 519.88 | **1.37×** | **3.31×** |
| `pg35_in_subquery_us` | 232.77 | **179.68** | 446.85 | **1.30×** | **2.49×** |
| `pg35_cte_us` | 1,013.34 | **367.54** | 562.17 | **2.76×** | **1.53×** |
| `pg35_recursive_cte_us` | 691.30 | **270.77** | 371.33 | **2.55×** | **1.37×** |
| `pg35_window_funcs_us` | 305.74 | **196.65** | 545.13 | **1.55×** | **2.77×** |
| `pg35_union_us` | 238.97 | **189.32** | 350.25 | **1.26×** | **1.85×** |
| `pg35_distinct_us` | 202.53 | **133.59** | 249.72 | **1.52×** | **1.87×** |
| `pg35_order_limit_us` | 224.25 | **151.73** | 316.18 | **1.48×** | **2.08×** |
| `pg35_case_expr_us` | 237.07 | **201.51** | 282.55 | **1.18×** | **1.40×** |
| `pg35_like_between_in_us` | 245.01 | **163.85** | 308.38 | **1.50×** | **1.88×** |
| `pg35_string_ops_us` | 248.93 | **203.90** | 295.68 | **1.22×** | **1.45×** |
| `pg35_transaction_ctl_us` | 850.92 | **798.50** | 10,765.68 | **1.07×** | **13.48×** |
| `pg35_prepared_stmts_us` | 447.27 | **227.04** | 264.81 | **1.97×** | **1.17×** |
| `pg35_set_show_reset_us` | 299.39 | **291.12** | 252.54 | **1.03×** | 0.87× (`1.01×` in CI) |

---

## 5. Embedded `pg35` (`v4.42.0` vs `v5.0.0` vs PostgreSQL 18.4)

Run with `benches/public/pg35_run.py` (2 rounds, 300 iterations each). As noted in [`PG35_BENCHMARK.md`](PG35_BENCHMARK.md), Embedded `pg35` runs Nano in-process and in memory against networked fsyncing PostgreSQL 18.4, so ratios include deployment effects; compare releases by the `v4.42.0 / v5.0.0` column.

- **35/35 categories faster than PostgreSQL 18.4**.
- Embedded single-row write fast paths improved directly: `INSERT single` (`25.61 → 12.86 µs`, **1.99×**), `UPDATE point` (`36.49 → 29.42 µs`, **1.24×**), `DELETE point` (`12.88 → 11.20 µs`, **1.15×**), `REFRESH MATVIEW` (`840.90 → 826.65 µs`, **1.02×**).
- Several embedded sub-30µs categories carry modest overhead vs `v4.42.0` due to 5.0 runtime privilege checks, branch-epoch checks, and adaptive stats bookkeeping, all of which disappear over TCP wire (`pg35_geomean_us` improves `1.52×` on wire).

| Category | v4.42.0 (µs) | v5.0.0 (µs) | PG 18.4 (µs) | PG / v5.0.0 | v4.42.0 / v5.0.0 |
|---|---:|---:|---:|---:|---:|
| `CREATE TABLE` | 239.96 | 311.17 | 24,497.23 | 78.7× | 0.77× |
| `CREATE INDEX` | 335.37 | 470.60 | 25,175.75 | 53.5× | 0.71× |
| `ALTER TABLE` | 267.53 | 318.08 | 24,449.09 | 76.9× | 0.84× |
| `DROP TABLE` | 220.93 | 240.10 | 12,896.84 | 53.7× | 0.92× |
| `CREATE/DROP VIEW` | 119.28 | 183.61 | 23,427.79 | 127.6× | 0.65× |
| `REFRESH MATVIEW` | 840.90 | **826.65** | 15,670.79 | 19.0× | **1.02×** |
| `TRUNCATE` | 229.44 | 262.79 | 72,360.32 | 275.4× | 0.87× |
| `INSERT single` | 25.61 | **12.86** | 12,111.51 | 942.0× | **1.99×** |
| `INSERT multi-row` | 189.90 | 208.12 | 12,034.89 | 57.8× | 0.91× |
| `INSERT..SELECT` | 176.39 | 180.76 | 12,176.99 | 67.4× | 0.98× |
| `UPDATE point` | 36.49 | **29.42** | 11,225.17 | 381.5× | **1.24×** |
| `DELETE point` | 12.88 | **11.20** | 11,232.63 | 1,002.6× | **1.15×** |
| `UPSERT` | 66.64 | 77.52 | 11,038.59 | 142.4× | 0.86× |
| `UPDATE+subquery` | 154.62 | 177.57 | 11,153.13 | 62.8× | 0.87× |
| `Point lookup` | 3.38 | 10.47 | 187.46 | 17.9× | 0.32× |
| `Full scan+filter` | 27.45 | 32.20 | 268.19 | 8.3× | 0.85× |
| `Aggregation` | 1.18 | 3.95 | 279.49 | 70.8× | 0.30× |
| `INNER JOIN` | 23.57 | 44.28 | 249.05 | 5.6× | 0.53× |
| `LEFT JOIN` | 17.55 | 29.55 | 263.43 | 8.9× | 0.59× |
| `4-table JOIN` | 58.66 | 81.67 | 513.23 | 6.3× | 0.72× |
| `Scalar subquery` | 2.72 | 5.13 | 355.32 | 69.3× | 0.53× |
| `EXISTS subquery` | 5.30 | 7.53 | 451.67 | 59.9× | 0.70× |
| `IN subquery` | 6.11 | 8.25 | 397.89 | 48.2× | 0.74× |
| `CTE` | 6.52 | 10.33 | 465.91 | 45.1× | 0.63× |
| `Recursive CTE` | 3.22 | 7.73 | 306.51 | 39.6× | 0.42× |
| `Window funcs` | 19.50 | 24.97 | 490.05 | 19.6× | 0.78× |
| `UNION` | 8.61 | 10.61 | 330.65 | 31.2× | 0.81× |
| `DISTINCT` | 0.86 | 2.69 | 238.00 | 88.5× | 0.32× |
| `ORDER+LIMIT` | 94.16 | 112.92 | 285.87 | 2.5× | 0.83× |
| `CASE expr` | 16.22 | 19.49 | 254.65 | 13.1× | 0.83× |
| `LIKE/BETWEEN/IN` | 12.12 | 14.58 | 281.22 | 19.3× | 0.83× |
| `String ops` | 13.97 | 17.20 | 272.38 | 15.8× | 0.81× |
| `Transaction ctl` | 37.40 | 70.64 | 11,047.33 | 156.4× | 0.53× |
| `Prepared stmts` | 4.74 | 9.00 | 460.30 | 51.1× | 0.53× |
| `SET/SHOW/RESET` | 2.67 | 4.87 | 369.33 | 75.9× | 0.55× |

---

## 6. Constant-Time Infinite-Depth Pagination Audit (`depth = 0 .. 9,000`)

Measured by `tests/pagination_depth_curve.rs` (`N = 10,000`, `page = 10`, p50 over 25 runs with distinct SQL text per query so the SQL result cache is bypassed). Pre-5.0 exhibited linear `O(offset)` scans on `OFFSET` and full-table `~5.3–8.9 ms` scans on secondary `ORDER BY` and tuple keysets. v5.0.0 fixes both via ordered-index rank seek and lexicographic row-constructor `(a, b) < ($1, $2)` range pushdown:

| Query Shape | Pre-5.0 `d=0` | Pre-5.0 `d=9000` (ratio) | v5.0.0 `d=0` | v5.0.0 `d=9000` (ratio) | v5.0.0 Speedup at `d=9000` |
|---|---:|---:|---:|---:|---:|
| `OFFSET, no ORDER BY` | 10.89 µs | 1,254.90 µs (`115.22×`) | 19.12 µs | **21.67 µs** (`1.13×`) | **57.9×** |
| `OFFSET, ORDER BY id` | 36.32 µs | 4,812.22 µs (`132.50×`) | 19.03 µs | **17.47 µs** (`0.92×`) | **275.5×** |
| `OFFSET, ORDER BY created_at DESC` | 5,361.35 µs | 8,880.17 µs (`1.66×`) | 20.38 µs | **18.88 µs** (`0.93×`) | **470.3×** |
| `keyset, WHERE id > b` | 38.78 µs | 34.52 µs (`0.89×`) | 22.80 µs | **22.07 µs** (`0.97×`) | **1.56×** |
| `keyset, tuple (created_at, id)` | 5,282.27 µs | 5,866.85 µs (`1.11×`) | 24.78 µs | **26.32 µs** (`1.06×`) | **222.9×** |

---

## How to Reproduce

```bash
# 1. Full 57-metric PG-Wire release gate (requires PostgreSQL 18.4 on 127.0.0.1:25433)
PERF_GATE_TIER=release scripts/perf_gate.sh --protocol pgwire

# 2. Embedded pg35 suite beside PostgreSQL 18.4
benches/public/pg35_run.py out candidate=.

# 3. Constant-time infinite-depth pagination curve (rewrites perf/pagination_depth_curve.json)
cargo test --release --test pagination_depth_curve -- --ignored --nocapture
```
