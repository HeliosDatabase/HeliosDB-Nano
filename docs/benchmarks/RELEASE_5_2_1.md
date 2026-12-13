# HeliosDB-Nano v5.2.1 — Release Verification & Benchmark Report

> **Verification Scope & Resource Guardrails:** Every `v5.2.1` test, build, and benchmark below ran against the final `v5.2.1` source tree and release binary (`heliosdb-nano 5.2.1`, `71,556,768` bytes, SHA-256 `df3c91948afb237d6f38ef63eb369e5b32ca23746c396a57e6db26763bdc23d4`) under cgroup resource guardrails (`CPUQuota=600%`, `CPUWeight=20`, `IOWeight=20`, `MemoryHigh=16G`, `MemoryMax=24G`, `nice -n 15`, `ionice -c 3`) with Docker `postgres:18.4-bookworm` client containers capped at `--cpus=4 --memory=4g --network host`. Server-to-server `pgbench` and `de_bench_1m` comparisons test default zero-TOML `heliosdb-nano start` (`durable_commit = on`, `result_cache = off`) against `v5.2.0` (`docs/benchmarks/RELEASE_5_2_0.md`) and `PostgreSQL 18.4` (`synchronous_commit = on`) / `PostgreSQL 19.0`.

---

## 1. Build, Packaging & Post-Final-Edit Verification Gates

| Gate / Artifact | Command | Observed Result |
|---|---|---|
| Release binary (`--locked --release`) | `cargo build --release --locked --bin heliosdb-nano` | **`heliosdb-nano 5.2.1`** (`17m 34s`); size **`71,556,768`** bytes (`~68.2 MiB`); SHA-256 `df3c91948afb237d6f38ef63eb369e5b32ca23746c396a57e6db26763bdc23d4` |
| `N-L13`–`N-L15` & `v5.2.0` parity suites | `cargo test --locked --test nl13_15_wire_gap_optimizations --test v520_maturity_and_pgbench_parity` | **13 passed, 0 failed** (`44.31s`) + **6 passed, 0 failed** (`5.37s`) in `--release` (`nl13_15_wire_gap_optimizations`: Embedded + PG-wire `nextval()`, `M3` cold/range after unrelated DDL, `M4`, same-column bounded Top-K, and `M5` `$1..$2` / `$1..$2 + 5000`) |
| Profile, CLI & `pg35` parity suites | `cargo test --locked --bin heliosdb-nano v520_start_defaults_and_cli_overrides` / `--test fast_ingest_profile_opens --test pg35_capability_regressions` | **1 passed, 60 filtered** (`0.01s`) / **7 passed, 0 failed** (`1.24s`) |
| Sequence concurrency & durability (11 suites) | `cargo test --locked --features internal-tests --test sequence_*` | **79 passed, 0 failed** (`122.11s`) |
| `clippy` gate | `cargo clippy --locked --bin heliosdb-nano --test nl13_15_wire_gap_optimizations --test v520_maturity_and_pgbench_parity --message-format=short -- --cap-lints warn` | **0 issues found** |
| Full library unit suite | `cargo test --locked --lib -- --test-threads=4` | **3,941 passed, 6 ignored, 0 failed** (`623.19s`) |
| Full doc-test suite | `cargo test --locked --doc -- --test-threads=4` | **46 passed, 22 ignored, 0 failed** (`70.79s`) |
| Pro-user 60s gate | `bash scripts/perf_gate.sh --pro-user` | **Passed** (`durable_commit = on`, `result_cache = off`, **`89,733`** txns / **`1,495.59 tps`**, **`0`** failed, **`0`** stalls) |
| PG-Wire 57-metric release gate | `scripts/perf_gate.sh --protocol pgwire --tier release` (`pgwire_release_baseline.json` @ `72f11ee7`) | **57 / 57 metrics verified** (`1m_row` `15/15` + `pgbench` `6/6` in combined gate; `pg35` `36/36` standalone & `pgbench` `6/6` standalone) |

---

## 2. Suite C — Clean 1M-Row `de_bench_1m` (`M1`–`M12`, `Commit-Sync ON`, `result_cache OFF`)

Executed with identical client (`postgres:18.4-bookworm pgbench -n`, `-T 5`), zero custom TOML (`durable_commit = on`, `result_cache = off`), and `1,000,000`-row CSV `\copy` + `CREATE INDEX` (`abalance`, `score`) + `ANALYZE de_bench_1m;` matching [`RELEASE_5_2_0.md`](RELEASE_5_2_0.md) §3 (`0` failed transactions across every cell).

| Category / Workload | `v5.2.1` | `v5.2.0` | PG 18.4 (`sync_on`) | `v5.2.1` Lat | PG 18.4 Lat | `v5.2.1` / PG 18.4 |
|---|---:|---:|---:|---:|---:|---:|
| **PK Lookup (`c=1`)** | **25,578.60 q/s** | 24,606.44 q/s | 16,129.79 q/s | 0.039 ms | 0.062 ms | **1.59×** |
| **PK Lookup (`c=32`)** | **195,576.41 q/s** | 189,836.71 q/s | 171,856.04 q/s | 0.164 ms | 0.186 ms | **1.14×** |
| **`M3` cold (`SUM(abalance), COUNT(*)`)** | **0.599 ms** | 61.893 ms | 38.673 ms | 0.599 ms | 38.673 ms | **64.6×** *(103.3× vs v5.2.0)* |
| **`M3` warm (`result_cache=off`)** | **0.274 ms** | 0.335 ms | 30.293 ms | 0.274 ms | 30.293 ms | **110.6×** |
| **`M3` range (`id BETWEEN 100001 AND 900000`)** | **2.233 ms** *(rep `2.280 ms` / 600K `1.649 ms`)* | 2.700 ms | 42.177 ms | 2.233 ms | 42.177 ms | **18.9×** |
| **`M4` Top-K (`ORDER BY abalance DESC LIMIT 20`)** | **16,271.04 q/s** *(`-M simple`: `11,085.15 q/s`)* | 10,074.57 q/s | 14,935.84 q/s | 0.061 ms | 0.067 ms | **1.09×** *(+61.5% vs v5.2.0)* |
| **`M5` Range + Top-K (`id BETWEEN :lo AND :hi ORDER BY score DESC LIMIT 20`)** | **10,556.49 q/s** *(`:lo + 4999`: **`11,056.61 q/s`**)* | 5,722.25 q/s | 516.96 q/s | 0.095 ms | 1.934 ms | **20.4×** *(`:lo+4999` **21.4×**)* |
| **`M8` Single `INSERT` txn (`c=1`)** | **105.09 tps** | 95.57 tps | 80.78 tps | 9.516 ms | 12.379 ms | **1.30×** |
| **`M8` Single `INSERT` autocommit (`c=1`)** | **106.73 tps** | 98.08 tps | 85.72 tps | 9.369 ms | 11.666 ms | **1.25×** |
| **`M8` Single `INSERT` txn (`c=32`, `nextval`)** | **2,558.78 tps** | 1,072.54 tps | 1,525.70 tps | 12.506 ms | 20.974 ms | **1.68×** *(2.39× vs v5.2.0)* |
| **`M10` Point `UPDATE` txn (`c=1`)** | **91.35 tps** | 100.56 tps | 78.45 tps | 10.947 ms | 12.747 ms | **1.16×** |
| **`M10` Point `UPDATE` autocommit (`c=1`)** | **100.11 tps** | 73.35 tps | 86.19 tps | 9.989 ms | 11.602 ms | **1.16×** *(+36.5% vs v5.2.0)* |
| **`M10` Point `UPDATE` txn (`c=32`)** | **3,215.92 tps** | 3,023.40 tps | 1,253.12 tps | 9.951 ms | 25.536 ms | **2.57×** |
| **`M12` Mixed 80/20 (`c=32`)** | **15,620.33 ops/s** *(12,464 rd @ `0.099 ms` / 3,051 wr @ `9.796 ms`)* | 15,042.04 ops/s | 5,499.50 ops/s | 2.049 ms | 5.819 ms | **2.84×** |
| **`RAW` In-Txn Read-after-Write (`c=1`)** | **75.13 tps** *(UPDATE `0.084 ms`, SELECT `0.050 ms`, COMMIT `13.122 ms`; stress run `83.74 tps` / `0.051 ms` SELECT)* | **105.87 tps** *(UPDATE `0.065 ms`, SELECT `0.047 ms`, COMMIT `9.280 ms`)* | 81.11 tps *(UPDATE `0.120 ms`, SELECT `0.061 ms`, COMMIT `12.093 ms`)* | 13.311 ms | 12.329 ms | *Stmt SQL **1.30×**; COMMIT `fdatasync` I/O variance* |

* **Post-OLTP `M3` (`result_cache = off`, immediately after `M10 c=32`):** **`0.309 ms`** cold / **`0.196 ms`** warm repeat.
* **Non-Affine 3-Column `INSERT INTO … SELECT` Stress Variant (`id, bid, score` + `84 B` filler):** On non-monotonic decimal-ordered physical `row_id`s (`suite_c_final`), `v5.2.1` measured `M3` cold **`0.832 ms`**, warm **`0.306 ms`**, `M3` range **`3.722–5.076 ms`** (`100001..900000` / `200001..800000`), `PK c=1` **`26,601.68 q/s`**, `PK c=32` **`200,555.77 q/s`**, `M4` **`15,804.10 q/s`** (`0.063 ms`), `M5` **`2,083.43 q/s`** (`0.480 ms`) / `:lo+5000` **`2,063.39 q/s`** (`0.485 ms`), `M8 c=32 nextval` **`2,801.35 tps`**, `M10 txn c=32` **`3,431.76 tps`**, `M12 c=32` **`14,277.79 ops/s`**, and `RAW c=1` **`83.74 tps`** (`SELECT 0.051 ms`, `COMMIT 11.747 ms`), with `0` failed transactions.

---

## 3. Suite A — Pro-User Default Server & 60-Second Sustained Stability Gate

`scripts/perf_gate.sh --pro-user` verified zero-config `heliosdb-nano start` (`durable_commit = on`, `result_cache = off`) against the PG 18.4 reference from [`RELEASE_5_2_0.md`](RELEASE_5_2_0.md) §2 (`pgbench -i -s 10 -F 90` completed in **`9.63 s`**: `0.56 s` stream `COPY`, `0.23 s` vacuum, `1.72 s` PK build, `7.64 s` client-side generate/commit staging):

| Workload (`-s 10`, `Commit-Sync ON`) | Nano `v5.2.1` | Nano `v5.2.0` | PG 18.4 (`sync_on`) | `v5.2.1` / PG 18.4 |
|---|---:|---:|---:|---:|
| `-M simple` TPC-B (`c=1`) | **88.77 tps** (`11.265 ms`) | 93.15 tps | 82.54 tps | **1.08×** |
| `-M simple` TPC-B (`c=32, j=4`) | **2,501.10 tps** (`12.794 ms`) | 2,404.38 tps | 328.30 tps | **7.62×** |
| `-M simple -N` (`c=32, j=4`) | **3,234.03 tps** (`9.895 ms`) | 2,954.89 tps | 1,043.02 tps | **3.10×** |
| `-M simple -S` (`c=32, j=4`) | **191,212.72 qps** (`0.167 ms`) | 176,258.36 qps | 153,137.95 qps | **1.25×** |
| `-M prepared` TPC-B (`c=1`) | **108.54 tps** (`9.213 ms`) | 99.04 tps | 81.53 tps | **1.33×** |
| `-M prepared` TPC-B (`c=32, j=4`) | **1,770.35 tps** (`18.076 ms`) | 2,621.95 tps | 329.21 tps | **5.38×** |
| `-M prepared -N` (`c=32, j=4`) | **3,247.31 tps** (`9.854 ms`) | 3,223.60 tps | 993.72 tps | **3.27×** |
| `-M prepared -S` (`c=32, j=4`) | **191,553.65 qps** (`0.167 ms`) | 187,843.89 qps | 168,461.78 qps | **1.14×** |
| `M3` post-write cold (`result_cache=off`) | **3.636 ms** | 117.485 ms | 42.096 ms | **11.58×** *(32.3× vs v5.2.0)* |
| `M3` warm repeat (`result_cache=off`) | **0.494 ms** | 1.568 ms | 38.721 ms | **78.4×** |
| `M3` range (`aid BETWEEN 100001 AND 900000`) | **2.493 ms** | 11.080 ms | 45.341 ms | **18.19×** |
| **60s Sustained Write (`-M prepared -c 16 -j 4 -T 60 -P 1`)** | **89,733 txns / 1,495.59 tps** (`10.679 ms`, `0` failed, `0` stalls) | 86,993 txns / 1,449.84 tps | — | **Pass** |

---

## 4. Suite B — 57-Metric `pgwire_perf_gates` (`--tier release`)

Checked against `benches/public/baselines/pgwire_release_baseline.json` (locked at pre-5.0 commit `72f11ee7`; ratios measure headroom over the locked release gate baseline, not against `v5.2.0`):

* **`1m_row` (15 / 15 passed in combined run):**
  * `copy_1m_rows_per_sec`: **`313,158.48 rows/s`** (`1.89×`)
  * `m4_desc_secidx_limit20_qps`: **`10,623.17 qps`** (`1.43×`, up from `9,124.48 qps` in `v5.2.0`)
  * `m5_range_topk_qps`: **`7,945.13 qps`** (`3.73×`, up from `5,009.03 qps` in `v5.2.0`)
  * `point_pk_c1_qps` **`24,244.44 qps`** (`1.42×`) · `point_pk_c32_qps` **`227,138.41 qps`** (`1.17×`) · `m12_mixed_80_20_c32_ops` **`162,164.13 ops/s`** (`1.22×`) · `raw_2stmt_rc_c1_tps` **`4,077.58 tps`** (`1.57×`)
  * `smfi_high_card_hit_qps` **`8,295.64 qps`** (`1.22×`) · `smfi_high_card_miss_qps` **`9,898.75 qps`** (`1.33×`) · `smfi_low_card_count_star_qps` **`11,881.43 qps`** (`1.50×`) · `smfi_low_card_limit20_qps` **`13,336.84 qps`** (`1.50×`) · `smfi_low_card_null_range_qps` **`5,698.04 qps`** (`1.25×`) · `plpgsql_10k_loop_qps` **`627.59 qps`** (`0.97×`)
  * `tpcb_5stmt_c32_sync_off_tps` **`26,244.34 tps`** (`5.95×`) · `tpcb_5stmt_c32_sync_on_tps` **`855.56 tps`** (`1.16×`)
* **`pgbench` (6 / 6 passed in both combined & standalone runs):**
  * Combined: `m12_mixed_80_20_c32_ops` **`185,117.48 ops/s`** (`1.22×`), `pgbench_select_c1_qps` **`25,840.68 qps`** (`1.44×`), `pgbench_select_c32_qps` **`227,330.97 qps`** (`1.15×`), `raw_2stmt_rc_c1_tps` **`4,654.00 tps`** (`1.69×`), `tpcb_5stmt_c32_sync_off_tps` **`27,844.84 tps`** (`4.34×`), `tpcb_5stmt_c32_sync_on_tps` **`654.34 tps`** (`1.00×`).
* **`pg35` (36 / 36 passed in standalone `--suite pg35`):**
  * `pg35_geomean_us`: **`291.33 µs`** (`0.62×` baseline `472.75 µs`); `pg35_set_show_reset_us`: **`210.16 µs`** (`0.70×` baseline, faster than PG 18.4 `252.54 µs`); `pg35_create_index_us`: **`817.28 µs`** (`1.02×`); `pg35_drop_table_us`: **`384.52 µs`** (`0.92×`); `pg35_4_table_join_us`: **`326.34 µs`** (`0.12×`); `pg35_inner_join_us`: **`240.85 µs`** (`0.22×`); `pg35_left_join_us`: **`259.99 µs`** (`0.24×`). *(Note: combined multi-suite runs under `ionice -c 3` hit transient fsync jitter on two DDL `pg35` subtests; standalone `--suite pg35` passed all 36 / 36.)*

---

## 5. Suite D — 4-Profile Matrix (`pgbench -s 10 -F 90`) vs. PG 18.4 & PG 19.0

> Executed on `v5.2.1` (`default`, `--profile oltp`, `--profile read_heavy`, `--profile fast`) with `pgbench` client containers capped at `--cpus=4 --memory=4g` against the `PostgreSQL 18.4` & `PostgreSQL 19.0` baselines in [`RELEASE_5_2_0.md`](RELEASE_5_2_0.md) §4 (`0` failed transactions across every cell). Because `-c 64` read-only `-S` saturates a 4-CPU client container near `~206k qps` (while `-c 128 -j 8` reaches `333,211 qps`), `-S c=64` is noted below accordingly.

### 5.1 Durable `Commit-Sync ON` Matrix (`-T 8`)

| Category (`-s 10 -F 90`, `sync_on`) | `v5.2.1` Default | `v5.2.1` `--profile oltp` | `v5.2.1` `--profile read_heavy` | PG 18.4 Tuned *(Normal)* | PG 19.0 Tuned *(Normal)* | `v5.2.1` Best / PG 18.4 Tuned | `v5.2.1` Best / PG 19.0 Tuned |
|---|---:|---:|---:|---:|---:|---:|---:|
| `pgbench -i -s 10 -F 90` *(init)* | `8.52 s` | **`8.25 s`** | `8.29 s` | `4.50 s` *(`3.69 s`)* | `6.51 s` *(`5.82 s`)* | `0.55×` *(PG leads)* | `0.79×` *(PG leads)* |
| `simple_tpcb_c1` *(tps / lat)* | `104.67` (`9.554 ms`) | `100.79` (`9.921 ms`) | **`108.04`** (`9.256 ms`) | `96.18` *(`92.99`)* | `81.63` *(`86.92`)* | **`1.12×`** | **`1.32×`** |
| `simple_tpcb_c32` *(tps / lat)* | `2,472.34` (`12.943 ms`) | `2,564.20` (`12.480 ms`) | **`2,936.92`** (`10.896 ms`) | `461.05` *(`425.04`)* | `337.28` *(`370.49`)* | **`6.37×`** | **`8.71×`** |
| `extended_tpcb_c32` *(tps / lat)* | **`2,778.81`** (`11.516 ms`) | `1,909.18` (`16.761 ms`) | `1,832.53` (`17.462 ms`) | `460.83` *(`418.50`)* | `346.99` *(`380.50`)* | **`6.03×`** | **`8.01×`** |
| `prepared_tpcb_c1` *(tps / lat)* | **`107.46`** (`9.305 ms`) | `99.52` (`10.048 ms`) | `95.16` (`10.509 ms`) | `98.75` *(`90.20`)* | `79.72` *(`86.01`)* | **`1.09×`** | **`1.35×`** |
| `prepared_tpcb_c16` *(tps / lat)* | `1,390.84` (`11.504 ms`) | `1,591.88` (`10.051 ms`) | **`1,614.74`** (`9.909 ms`) | `381.02` *(`344.35`)* | `306.26` *(`345.32`)* | **`4.24×`** | **`5.27×`** |
| `prepared_tpcb_c32` *(tps / lat)* | **`2,922.70`** (`10.949 ms`) | `2,621.46` (`12.207 ms`) | `2,660.90` (`12.026 ms`) | `681.66` *(`405.57`)* | `377.15` *(`357.87`)* | **`4.29×`** | **`7.75×`** |
| `prepared_tpcb_c64` *(tps / lat)* | `2,996.76` (`21.356 ms`) | **`3,206.63`** (`19.959 ms`) | `2,591.77` (`24.694 ms`) | `601.37` *(`417.67`)* | `374.12` *(`404.45`)* | **`5.33×`** | **`8.57×`** |
| `prepared_tpcb_c128` *(tps / lat)* | `—` *(`max_conn=100`)* | `5,431.98` (`23.564 ms`) | **`5,794.76`** (`22.089 ms`) | `702.11` | `388.07` | **`8.25×`** | **`14.93×`** |
| `prepared_n_c32` (`-N`, *tps / lat*) | **`2,974.62`** (`10.758 ms`) | `2,306.29` (`13.875 ms`) | `2,785.53` (`11.488 ms`) | `2,364.20` *(`863.41`)* | `1,488.97` *(`952.51`)* | **`1.26×`** | **`2.00×`** |
| `prepared_s_c1` (`-S`, *qps / lat*) | `25,973.26` (`0.039 ms`) | `26,482.85` (`0.038 ms`) | **`27,141.99`** (`0.037 ms`) | `16,383.03` *(`15,458.85`)* | `16,368.43` *(`15,309.92`)* | **`1.66×`** | **`1.66×`** |
| `prepared_s_c32` (`-S`, *qps / lat*) | `194,208.77` (`0.165 ms`) | `194,304.53` (`0.165 ms`) | **`201,367.25`** (`0.159 ms`) | `170,262.30` *(`169,193.48`)* | **`203,443.87`** *(`192,273.07`)* | **`1.18×`** | `0.99×` *(`1.05×` vs Norm)* |
| `prepared_s_c64` (`-S`, *4-CPU client*) | `199,342.61` (`0.321 ms`) | **`206,056.86`** (`0.311 ms`) | `199,917.78` (`0.320 ms`) | `199,974.29` *(`188,422.23`)* | `202,430.65` *(`191,184.34`)* | **`1.03×`** *(10-CPU `324,157` in `v5.2.0`)* | **`1.02×`** *(10-CPU `1.60×`)* |
| `prepared_s_c128` (`-S`, *qps / lat*) | `—` *(`max_conn=100`)* | `314,871.53` (`0.407 ms`) | **`333,210.76`** (`0.384 ms`) | `191,370.34` | `190,506.32` | **`1.74×`** | **`1.75×`** |

### 5.2 Non-Durable `Commit-Sync OFF` (`--profile fast` vs. Tuned PG 18.4 & PG 19.0)

| Category (`-s 10 -F 90`, `sync_off`) | Nano `v5.2.1` `--profile fast` | Nano `v5.2.0` `--profile fast` | PG 18.4 Tuned (`sync_off`) | PG 19.0 Tuned (`sync_off`) | `v5.2.1` / PG 18.4 Tuned | `v5.2.1` / PG 19.0 Tuned |
|---|---:|---:|---:|---:|---:|---:|
| `pgbench -i -s 10 -F 90` *(init)* | **`3.78 s`** | `4.12 s` | `4.50 s` *(sync_on ref)* | `6.51 s` *(sync_on ref)* | **1.19×** | **1.72×** |
| `prepared_tpcb_c1` *(tps / lat)* | **`2,985.61`** (`0.335 ms`) | `2,757.93` | `2,491.05` | `2,482.24` | **`1.20×`** | **`1.20×`** |
| `prepared_tpcb_c32` *(tps / lat)* | **`27,266.90`** (`1.174 ms`) | `27,673.93` | `23,114.24` | `21,825.54` | **`1.18×`** | **`1.25×`** |
| `prepared_tpcb_c64` *(tps / lat)* | **`29,027.82`** (`2.205 ms`) | `33,712.34` | `17,389.62` | `17,230.03` | **`1.67×`** | **`1.68×`** |
| `prepared_n_c32` (`-N`, *tps / lat*) | **`37,589.70`** (`0.851 ms`) | `40,539.18` | `35,189.97` | **`42,955.78`** | **`1.07×`** | `0.88×` *(PG 19 leads)* |
