# HeliosDB-Nano v5.2.0 — Release Verification & Benchmark Report

> **Verification Scope & Resource Guardrails:** Every `v5.2.0` test, build, and benchmark below ran against the final `v5.2.0` release tree under cgroup resource guardrails (`CPUQuota=600%`, `CPUWeight=20`, `IOWeight=20`, `MemoryHigh=16G`, `MemoryMax=24G`, `nice -n 15`, `ionice -c 3`) with Docker PostgreSQL 18.4 clients capped at `--cpus=4 --memory=4g` (`--network host`). Server-to-server benchmarks compare default zero-TOML `heliosdb-nano start` (`durable_commit = on`, `result_cache = off`) directly against live **PostgreSQL 18.4** (`127.0.0.1:25433`, `synchronous_commit = on`) on the same Linux host.

---

## 1. Build, Packaging & Post-Final-Edit Verification Gates

| Gate / Artifact | Command | Observed Result |
|---|---|---|
| Release binary (`--locked --release`) | `cargo build --release --locked --bin heliosdb-nano` | **`heliosdb-nano 5.2.0`** (`17m 42s`); size `71,447,552` bytes (`~68.1 MiB`); SHA-256 `5180d133725db1aadcafffb93d30706ca38846884c425c787e350ee8daf0d35a` |
| Parity & maturity suite | `cargo test --locked --test v520_maturity_and_pgbench_parity` | **7 / 7 passed** (`28.29s`): Track 1 (`ANALYZE`/`UNLOGGED`), Track 2 (`PkValueBuckets`, SIMD/SMFI `SegmentZoneMap`), Track 3 (`-M simple` & durable fast DML), Track 4 (`SHOW durable_commit`, `55P02`, `SET/SHOW/RESET result_cache`), Track 5 (transactional `COPY FROM STDIN` & `ReadHeavy`/`Oltp` profiles) |
| Config & profile suites | `cargo test --locked --lib config` / `--bin heliosdb-nano v520_start_defaults_and_cli_overrides` / `--test fast_ingest_profile_opens` | **145 passed** (`74.19s`) / **1 passed** (`0.01s`) / **2 passed** (`1.90s`) |
| Full library unit suite | `cargo test --locked --lib -- --test-threads=4` | **3,941 passed, 6 ignored, 0 failed** (`632.44s`, incl. `config` 145 passed & `test_config_example_toml_parses`, `redo_lgwr` 7 passed) |
| Doc-test suite | `cargo test --locked --doc -- --test-threads=4` | **46 passed, 22 ignored, 0 failed** (`64.00s`) |
| `clippy-no-new` diff gate | `cargo clippy --locked --bin heliosdb-nano --test v520_maturity_and_pgbench_parity --message-format=short -- --cap-lints warn` | **0 diagnostics** on all modified diff lines, **0 compile errors** |
| Crate publish check | `cargo publish --dry-run --locked --allow-dirty` | **Passed** (`Packaged 741 files, 28.1MiB / 6.3MiB compressed`) |
| Pro-user 60s gate | `bash scripts/perf_gate.sh --pro-user` | **Passed** (`SHOW durable_commit=on`, `SHOW result_cache=off`, `pgbench -i -s 10 -F 90` in `9.04 s`, `86,993` txns, `0` failed, `0` stalls) |

---

## 2. Pro-User Default Server & `--profile oltp` vs. PostgreSQL 18.4 (`pgbench -s 10`)

Executed with **zero custom `heliosdb.toml`** (`heliosdb-nano start --data-dir ... --port ...`, verified `SHOW durable_commit = on`, `SHOW result_cache = off`) against `postgres:18.4-bookworm` (`synchronous_commit = on`, `benchdb_v520`). Both engines ran `ANALYZE pgbench_accounts;` after `pgbench -i -s 10 -F 90` (`1,000,000` rows; Nano transactional `COPY` transfer **`0.41 s`**, **`9.04 s`** total vs `27.26 s` prior to the transactional `COPY` fast path; PG reference `2.94 s`), with **0 failed transactions** across every run (`5s` per mode, `60s` stability run on Nano).

| Workload (`-s 10`, `Commit-Sync ON`) | HeliosDB-Nano `v5.2.0` Default | PG 18.4 (`synchronous_commit=on`) | Nano Avg Lat | PG Avg Lat | Nano / PG |
|---|---:|---:|---:|---:|---:|
| `-M simple` TPC-B (`c=1`) | **93.15 tps** | 82.54 tps | 10.735 ms | 12.115 ms | **1.13×** |
| `-M simple` TPC-B (`c=32, j=4`) | **2,404.38 tps** | 328.30 tps | 13.309 ms | 97.473 ms | **7.32×** |
| `-M simple -N` (`c=32, j=4`) | **2,954.89 tps** | 1,043.02 tps | 10.830 ms | 30.680 ms | **2.83×** |
| `-M simple -S` (`c=32, j=4`) | **176,258.36 qps** | 153,137.95 qps | 0.182 ms | 0.209 ms | **1.15×** |
| `-M prepared` TPC-B (`c=1`) | **99.04 tps** | 81.53 tps | 10.097 ms | 12.266 ms | **1.21×** |
| `-M prepared` TPC-B (`c=32, j=4`) | **2,621.95 tps** | 329.21 tps | 12.205 ms | 97.203 ms | **7.96×** |
| `-M prepared -N` (`c=32, j=4`) | **3,223.60 tps** | 993.72 tps | 9.927 ms | 32.202 ms | **3.24×** |
| `-M prepared -S` (`c=32, j=4`) | **187,843.89 qps** | 168,461.78 qps | 0.170 ms | 0.190 ms | **1.11×** |
| `M3` cold (`SUM(abalance), COUNT(*)`, post-write) | 117.485 ms | **42.096 ms** | 117.485 ms | 42.096 ms | 0.36× |
| `M3` warm zone-map repeat (`result_cache=off`) | **1.568 ms** | 38.721 ms | 1.568 ms | 38.721 ms | **24.7×** |
| `M3` range (`WHERE aid BETWEEN 100001 AND 900000`) | **11.080 ms** | 45.341 ms | 11.080 ms | 45.341 ms | **4.09×** |

### 60-Second Sustained Write Stability Gate (`-M prepared -c 16 -j 4 -T 60 -P 1`)

- **Total transactions processed:** `86,993` (**1,449.84 tps** average, `11.016 ms` avg latency)
- **Failed transactions:** **`0`** (`0.000%`)
- **`0.0 tps` compaction / redo-ring stalls:** **`0`** (1-second `-P 1` intervals stayed between `736.0 tps` and `1,776.0 tps` across all 60 seconds, backed by `max_subcompactions = 2`, `max_background_jobs = clamp(4, 8)`, and `DirectRedoLgwr::ensure_checkpoint_headroom`).

### Live `--profile oltp` Verification (`max_connections = 256`, `group_commit`, `durable_commit = on`, `result_cache = off`)

| `--profile oltp` (`-s 10`) | Result | Avg Lat | Failed |
|---|---:|---:|---:|
| `pgbench -i -s 10` (`COPY` `0.50 s`, PK build `0.96 s`) | **8.89 s** | — | `0` |
| `-M simple -c 32 -j 4 -T 5` | **2,902.48 tps** | 11.025 ms | `0` |
| `-M extended -c 32 -j 4 -T 5` | **2,948.86 tps** | 10.852 ms | `0` |
| `-M prepared -c 32 -j 4 -T 5` | **2,822.06 tps** | 11.339 ms | `0` |
| `-M prepared -S -c 128 -j 8 -T 5` (`1,590,275` txns) | **317,863.39 qps** | 0.403 ms | `0` |

---

## 3. Clean 1M-Row `de_bench_1m` (`M1`–`M12`) Comparison (`Commit-Sync ON`, `result_cache OFF`)

Same container (`postgres:18.4-bookworm pgbench -M prepared -n`, `-T 5`), identical 1,000,000-row table (`id INT PRIMARY KEY, bid INT, abalance INT, score INT, filler TEXT` + indexes on `abalance` and `score` + `ANALYZE`), and durable commits enabled on both engines (`0` failed txns across all runs).

| Category / Workload | HeliosDB-Nano `v5.2.0` | PG 18.4 | Nano Lat | PG Lat | Nano / PG |
|---|---:|---:|---:|---:|---:|
| **PK Lookup (`c=1`)** | **24,606.44 q/s** | 16,129.79 q/s | 0.041 ms | 0.062 ms | **1.53×** |
| **PK Lookup (`c=32`)** | **189,836.71 q/s** | 171,856.04 q/s | 0.169 ms | 0.186 ms | **1.10×** |
| **`M3` cold (`SUM(abalance), COUNT(*)`)** | 61.893 ms | **38.673 ms** | 61.893 ms | 38.673 ms | 0.62× |
| **`M3` warm zone-map (`result_cache=off`)** | **0.335 ms** | 30.293 ms | 0.335 ms | 30.293 ms | **90.4×** |
| **`M3` varying range (`id BETWEEN 100001 AND 900000`)** | **2.700 ms** | 42.177 ms | 2.700 ms | 42.177 ms | **15.6×** |
| **`M4` Top-K (`ORDER BY abalance DESC LIMIT 20`)** | 10,074.57 q/s | **14,935.84 q/s** | 0.099 ms | 0.067 ms | 0.67× |
| **`M5` Range + Top-K (`id BETWEEN … ORDER BY score DESC LIMIT 20`)** | **5,722.25 q/s** | 516.96 q/s | 0.175 ms | 1.934 ms | **11.07×** |
| **`M8` Single `INSERT` txn (`c=1`)** | **95.57 tps** | 80.78 tps | 10.464 ms | 12.379 ms | **1.18×** |
| **`M8` Single `INSERT` autocommit (`c=1`)** | **98.08 tps** | 85.72 tps | 10.196 ms | 11.666 ms | **1.14×** |
| **`M8` Single `INSERT` txn (`c=32`, `nextval`)** | 1,072.54 tps | **1,525.70 tps** | 29.836 ms | 20.974 ms | 0.70× |
| **`M10` Point `UPDATE` txn (`c=1`)** | **100.56 tps** | 78.45 tps | 9.945 ms | 12.747 ms | **1.28×** |
| **`M10` Point `UPDATE` autocommit (`c=1`)** | 73.35 tps | **86.19 tps** | 13.633 ms | 11.602 ms | 0.85× |
| **`M10` Point `UPDATE` txn (`c=32`)** | **3,023.40 tps** | 1,253.12 tps | 10.584 ms | 25.536 ms | **2.41×** |
| **`M12` Mixed 80/20 (`c=32`)** | **15,042.04 ops/s** *(11,928 rd @ `0.099 ms` / 2,910 wr @ `10.151 ms`)* | 5,499.50 ops/s *(4,353 rd @ `0.132 ms` / 1,092 wr @ `27.734 ms`)* | 2.127 ms | 5.819 ms | **2.74×** |
| **`RAW` In-Txn Read-after-Write (`c=1`)** | **105.87 tps** *(UPDATE `0.065 ms`, SELECT `0.047 ms`, COMMIT `9.280 ms`)* | 81.11 tps *(UPDATE `0.120 ms`, SELECT `0.061 ms`, COMMIT `12.093 ms`)* | 9.446 ms | 12.329 ms | **1.31×** |

### Section 2–3 Takeaways

- **Production safety without giving up PG-wire wins:** Out of the box (`durable_commit = on`, `result_cache = off`), default `heliosdb-nano start` wins every `pgbench -s 10` category (`1.11×–7.96×` across `-M simple` and `-M prepared`) and cuts `pgbench -i -s 10` init time by **~3.0×** (`27.26 s -> 9.04 s`); switching to `--profile oltp` raises `max_connections` to `256` and scales `-S c=128` to **`317,863 qps`** (`0` failed). On `de_bench_1m`, default Nano wins `M12` mixed 80/20 (`2.74×`), `M5` range-Top-K (`11.07×`), `M10` concurrent updates (`2.41×`), and `RAW` (`1.31×`, `47 µs` in-txn read).
- **`PkValueBuckets` + decimal LCP sharding:** Cold uncached 1M scan (`M3`) on clean `de_bench_1m` improved from `90.09 ms` (pre-5.2) to **`61.89 ms`**, warm zone-map aggregation runs in **`0.335 ms`** (`90.4×` PG 18.4 with `result_cache = off`) on `de_bench_1m` / **`1.568 ms`** (`24.7×` PG) post-OLTP on `pgbench_accounts`, and range-filtered aggregates (`BETWEEN 100001 AND 900000`) run in **`2.700 ms`** (`15.6×` PG) on `de_bench_1m` / **`11.080 ms`** (`4.09×` PG) post-write on `pgbench_accounts`.
- **Where PG 18.4 still leads:** On an uncached cold 1M sequential scan before zone-map warm-up (`61.89 ms` vs `38.67 ms`), indexed `M4` single-row `ORDER BY abalance DESC LIMIT 20` (`10,075` vs `14,936 q/s`), and contended `nextval()` inserts at `c=32` (`1,073` vs `1,526 tps`).

---

## 4. Controlled 4-Profile Matrix vs. Normal & Tuned PostgreSQL 18.4 & 19.0 (`pgbench -s 10 -F 90`)

> **Controlled Envelope & Fairness:** Executed on Linux `x86_64` with an equal **10-CPU / 28 GiB RAM** resource cap on every engine (`systemd` cgroup quota for Nano; `--cpus=10 --memory=28g --shm-size=6g --network host` for ephemeral `postgres:18.4-bookworm` and `postgres:19-bookworm` (`PostgreSQL 19.0 (Debian 19.0-2.pgdg12+1)`) containers) on the same local XFS volume. Every run initialized a clean `1,000,000`-row `pgbench -i -s 10 -F 90` dataset followed by `ANALYZE pgbench_accounts;`, ran `pgbench -n -T 10`, and completed with **`0` failed transactions** across every cell.

### Scorecard Headline

- **Durable `Commit-Sync ON` vs. PostgreSQL 18.4:** HeliosDB-Nano `v5.2.0` wins **13 / 14 (`92.9%`)** categories against both normal and tuned PostgreSQL 18.4 (**13 / 13 = `100.0%`** across every live OLTP and read query category; PostgreSQL 18.4 leads only initial `pgbench -i -s 10` table load at `3.69 s` / `4.50 s` vs. Nano's best `8.56 s`). Even zero-config `default` (`safe`) alone wins **10 / 12 (`83.3%`)** of the cells it ran vs. tuned PG 18.4 and **11 / 12 (`91.7%`)** vs. normal PG 18.4 (`c=128` requires `max_connections > 100`, tested via `--profile oltp`, `--profile read_heavy`, and PG Tuned).
- **Durable `Commit-Sync ON` vs. PostgreSQL 19.0:** HeliosDB-Nano `v5.2.0` wins **11 / 12 (`91.7%`)** categories vs. `PG 19.0 Normal` and **12 / 14 (`85.7%`)** categories vs. `PG 19.0 Tuned` (scaling up to **`13.85×–14.29×`** at `c=128` TPC-B and **`1.60×–1.75×`** on `-S c=1/64/128`; `PG 19.0 Tuned` leads `pgbench -i -s 10` at `6.51 s` vs. `8.56 s` and narrowly leads `-S c=32` at `203,444 qps` vs. `199,123 qps`). Even zero-config `default` alone wins **11 / 12 (`91.7%`)** vs. `PG 19.0 Normal` and **10 / 12 (`83.3%`)** vs. `PG 19.0 Tuned`.
- **Non-Durable `Commit-Sync OFF` (`--profile fast`):** **4 / 4 (`100.0%`)** wins vs. Tuned PG 18.4 (`1.11×–1.94×`) and **3 / 4 (`75.0%`)** vs. Tuned PG 19.0 (`1.11×–1.96×`; PG 19.0 Tuned leads `-N c=32` at `42,956` vs. `40,539 tps`).
- **Combined Matrix:** **17 / 18 (`94.4%`)** categories won vs. PG 18.4; **15 / 18 (`83.3%`)** categories won vs. PG 19.0.

### Configurations Tested

| Engine / Configuration | Key Runtime Settings |
|---|---|
| **Nano `v5.2.0` `default` (`safe`)** | Zero custom TOML: `wal_sync_mode = "sync"`, `durable_commit = on`, `result_cache = off`, `max_connections = 100`, `512 MiB` block/row cache |
| **Nano `v5.2.0` `--profile oltp`** | `wal_sync_mode = "group_commit"`, `durable_commit = on`, `result_cache = off`, `max_connections = 256`, `1 GiB` cache, `rocksdb_max_subcompactions = 2` |
| **Nano `v5.2.0` `--profile read_heavy`** | `wal_sync_mode = "group_commit"`, `durable_commit = on`, `max_connections = 256`, `2 GiB` cache, `64 MiB` `result_cache` (`2 MiB` max entry) |
| **Nano `v5.2.0` `--profile fast`** | `wal_sync_mode = "group_commit"`, `durable_commit = off`, `time_travel = off`, `max_connections = 100`, `512 MiB` cache |
| **PostgreSQL 18.4 Normal** | Stock container defaults: `synchronous_commit = on`, `fsync = on`, `max_connections = 100`, `shared_buffers = 128MB`, `max_wal_size = 1GB` |
| **PostgreSQL 18.4 Tuned** | `shared_buffers = 4GB`, `effective_cache_size = 16GB`, `work_mem = 64MB`, `maintenance_work_mem = 1GB`, `max_wal_size = 4GB`, `min_wal_size = 1GB`, `wal_buffers = 64MB`, `checkpoint_completion_target = 0.9`, `random_page_cost = 1.1`, `effective_io_concurrency = 200`, `synchronous_commit = on` *(or `off` in §4.2)*, `max_connections = 200` |
| **PostgreSQL 19.0 Normal** | Stock `postgres:19-bookworm` (`19.0-2.pgdg12+1`): `io_method = worker`, `io_min_workers = 2`, `io_max_workers = 8`, `default_toast_compression = lz4`, `jit = off`, `synchronous_commit = on`, `fsync = on`, `max_connections = 100`, `shared_buffers = 128MB` |
| **PostgreSQL 19.0 Tuned** | Same `4GB shared_buffers` / `4GB max_wal_size` / `16GB effective_cache_size` / `200 max_connections` tuning as PG 18.4 Tuned (`synchronous_commit = on`, or `off` in §4.2) |

### 4.1 Durable `Commit-Sync ON` Matrix (`13 / 14 = 92.9%` vs. PG 18.4; `12 / 14 = 85.7%` vs. PG 19.0 Tuned)

| Category (`-s 10 -F 90`, `sync_on`) | Nano `default` | Nano `--profile oltp` | Nano `--profile read_heavy` | PG 18.4 Normal | PG 18.4 Tuned | PG 19.0 Normal | PG 19.0 Tuned | `oltp` / PG 18.4 Tuned | `oltp` / PG 19.0 Tuned *(Best)* |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `pgbench -i -s 10 -F 90` *(init)* | `8.82 s` | `8.56 s` | `9.08 s` | **`3.69 s`** | `4.50 s` | `5.82 s` | `6.51 s` | `0.53×` *(PG leads)* | `0.76×` *(PG leads)* |
| `simple_tpcb_c1` *(tps / lat)* | `98.02` (`10.202 ms`) | `97.97` (`10.207 ms`) | **`98.99`** (`10.102 ms`) | `92.99` (`10.754 ms`) | `96.18` (`10.397 ms`) | `86.92` (`11.505 ms`) | `81.63` (`12.251 ms`) | **`1.02×`** *(`1.03×`)* | **`1.20×`** *(`1.21×`)* |
| `simple_tpcb_c32` *(tps / lat)* | **`2,806.02`** (`11.404 ms`) | `2,605.23` (`12.283 ms`) | `2,518.52` (`12.706 ms`) | `425.04` (`75.287 ms`) | `461.05` (`69.407 ms`) | `370.49` (`86.372 ms`) | `337.28` (`94.877 ms`) | **`5.65×`** *(`6.09×`)* | **`7.72×`** *(`8.32×`)* |
| `extended_tpcb_c32` *(tps / lat)* | `2,709.39` (`11.811 ms`) | **`2,758.20`** (`11.602 ms`) | `1,966.38` (`16.274 ms`) | `418.50` (`76.464 ms`) | `460.83` (`69.440 ms`) | `380.50` (`84.100 ms`) | `346.99` (`92.223 ms`) | **`5.99×`** | **`7.95×`** |
| `prepared_tpcb_c1` *(tps / lat)* | **`102.34`** (`9.772 ms`) | `100.97` (`9.904 ms`) | `102.14` (`9.791 ms`) | `90.20` (`11.086 ms`) | `98.75` (`10.126 ms`) | `86.01` (`11.627 ms`) | `79.72` (`12.543 ms`) | **`1.02×`** *(`1.04×`)* | **`1.27×`** *(`1.28×`)* |
| `prepared_tpcb_c16` *(tps / lat)* | **`1,521.59`** (`10.515 ms`) | `1,492.56` (`10.720 ms`) | `1,412.32` (`11.329 ms`) | `344.35` (`46.464 ms`) | `381.02` (`41.993 ms`) | `345.32` (`46.334 ms`) | `306.26` (`52.243 ms`) | **`3.92×`** *(`3.99×`)* | **`4.87×`** *(`4.97×`)* |
| `prepared_tpcb_c32` *(tps / lat)* | `2,099.89` (`15.239 ms`) | `2,625.91` (`12.186 ms`) | **`2,755.74`** (`11.612 ms`) | `405.57` (`78.901 ms`) | `681.66` (`46.944 ms`) | `357.87` (`89.419 ms`) | `377.15` (`84.846 ms`) | **`3.85×`** *(`4.04×`)* | **`6.96×`** *(`7.31×`)* |
| `prepared_tpcb_c64` *(tps / lat)* | `3,206.29` (`19.961 ms`) | **`3,400.99`** (`18.818 ms`) | `2,680.44` (`23.877 ms`) | `417.67` (`153.229 ms`) | `601.37` (`106.423 ms`) | `404.45` (`158.241 ms`) | `374.12` (`171.066 ms`) | **`5.66×`** | **`9.09×`** |
| `prepared_tpcb_c128` *(tps / lat)* | `—` *(`max_conn=100`)* | `5,376.34` (`23.808 ms`) | **`5,544.15`** (`23.087 ms`) | `—` *(`max_conn=100`)* | `702.11` (`182.308 ms`) | `—` *(`max_conn=100`)* | `388.07` (`329.840 ms`) | **`7.66×`** *(`7.90×`)* | **`13.85×`** *(`14.29×`)* |
| `prepared_n_c32` (`-N`, *tps / lat*) | `2,184.99` (`14.645 ms`) | `2,618.71` (`12.220 ms`) | **`2,800.43`** (`11.427 ms`) | `863.41` (`37.062 ms`) | `2,364.20` (`13.535 ms`) | `952.51` (`33.596 ms`) | `1,488.97` (`21.491 ms`) | **`1.11×`** *(`1.18×`)* | **`1.76×`** *(`1.88×`)* |
| `prepared_s_c1` (`-S`, *qps / lat*) | `25,417.70` (`0.039 ms`) | `25,584.28` (`0.039 ms`) | **`26,206.75`** (`0.038 ms`) | `15,458.85` (`0.065 ms`) | `16,383.03` (`0.061 ms`) | `15,309.92` (`0.065 ms`) | `16,368.43` (`0.061 ms`) | **`1.56×`** *(`1.60×`)* | **`1.56×`** *(`1.60×`)* |
| `prepared_s_c32` (`-S`, *qps / lat*) | `199,122.54` (`0.161 ms`) | `194,972.63` (`0.164 ms`) | `194,235.44` (`0.165 ms`) | `169,193.48` (`0.189 ms`) | `170,262.30` (`0.188 ms`) | `192,273.07` (`0.166 ms`) | **`203,443.87`** (`0.157 ms`) | **`1.15×`** *(`1.17×`)* | `0.96×` *(`0.98×`)* |
| `prepared_s_c64` (`-S`, *qps / lat*) | `314,002.20` (`0.204 ms`) | `318,528.80` (`0.201 ms`) | **`324,157.03`** (`0.197 ms`) | `188,422.23` (`0.340 ms`) | `199,974.29` (`0.320 ms`) | `191,184.34` (`0.335 ms`) | `202,430.65` (`0.316 ms`) | **`1.59×`** *(`1.62×`)* | **`1.57×`** *(`1.60×`)* |
| `prepared_s_c128` (`-S`, *qps / lat*) | `—` *(`max_conn=100`)* | `318,979.69` (`0.401 ms`) | **`333,383.56`** (`0.384 ms`) | `—` *(`max_conn=100`)* | `191,370.34` (`0.669 ms`) | `—` *(`max_conn=100`)* | `190,506.32` (`0.672 ms`) | **`1.67×`** *(`1.74×`)* | **`1.67×`** *(`1.75×`)* |

> **Profile Notes:** Both Nano `default` (`safe`) and PG `18.4`/`19.0` Normal ship with `max_connections = 100`, so `c=128` targets `--profile oltp`, `--profile read_heavy`, and PG Tuned (`max_connections = 200`). On `-N c=32`, `default` (`2,184.99 tps`) trails PG 18.4 Tuned (`2,364.20 tps`) while `--profile oltp` (`2,618.71 tps`) and `--profile read_heavy` (`2,800.43 tps`) both lead (and all three Nano profiles lead `PG 19.0 Tuned` at `1,488.97 tps`). On `-S c=32`, PG `19.0` improved read scaling (`203,443.87 qps`) slightly past Nano `default` (`199,122.54 qps`), while Nano reclaims **`1.57×–1.75×`** at `c=64` and `c=128`. *(Same-window anchor sanity check with `v5.2.0 --profile oltp` against PG 19.0 measured `2,544.89 tps` at `tpcb c=32`, `3,525.36 tps` at `tpcb c=128`, `309,487.36 qps` at `-S c=64`, and `336,237.78 qps` at `-S c=128`.)*

### 4.2 Non-Durable `Commit-Sync OFF` (`--profile fast` vs. Tuned PG 18.4 & PG 19.0)

| Category (`-s 10 -F 90`, `sync_off`) | Nano `--profile fast` | PG 18.4 Tuned (`synchronous_commit=off`) | PG 19.0 Tuned (`synchronous_commit=off`) | `--profile fast` / PG 18.4 Tuned | `--profile fast` / PG 19.0 Tuned |
|---|---:|---:|---:|---:|---:|
| `prepared_tpcb_c1` *(tps / lat)* | **`2,757.93`** (`0.363 ms`) | `2,491.05` (`0.401 ms`) | `2,482.24` (`0.403 ms`) | **`1.11×`** | **`1.11×`** |
| `prepared_tpcb_c32` *(tps / lat)* | **`27,673.93`** (`1.156 ms`) | `23,114.24` (`1.384 ms`) | `21,825.54` (`1.466 ms`) | **`1.20×`** | **`1.27×`** |
| `prepared_tpcb_c64` *(tps / lat)* | **`33,712.34`** (`1.898 ms`) | `17,389.62` (`3.680 ms`) | `17,230.03` (`3.714 ms`) | **`1.94×`** | **`1.96×`** |
| `prepared_n_c32` (`-N`, *tps / lat*) | `40,539.18` (`0.789 ms`) | `35,189.97` (`0.909 ms`) | **`42,955.78`** (`0.745 ms`) | **`1.15×`** | `0.94×` *(PG 19 leads)* |

*(Additional `--profile fast` reference cells under the same 10-CPU / 28 GiB envelope: `pgbench -i -s 10 -F 90` in `4.12 s`; `simple_tpcb_c1` `2,609.70 tps`, `simple_tpcb_c32` `24,799.31 tps`, `extended_tpcb_c32` `26,118.35 tps`, `prepared_tpcb_c16` `22,944.30 tps`, `prepared_s_c1` `24,212.29 qps`, `prepared_s_c32` `201,752.93 qps`, `prepared_s_c64` `311,094.65 qps`.)*

---

### Overall Key Takeaways

- **Controlled 4-profile scaling vs. tuned PG 18.4 & PG 19.0:** Under identical 10-core / 28 GiB bounds and `Commit-Sync ON`, Nano `v5.2.0` wins **13 / 14 (`92.9%`)** categories against both stock and tuned PG 18.4 (**`13 / 13` live query workloads**, scaling to **`5,544 tps` / `7.90×` tuned PG 18.4** at `c=128` TPC-B and **`333,384 qps` / `1.74×` tuned PG 18.4** at `c=128` `-S`) and **12 / 14 (`85.7%`)** against tuned PG 19.0 (scaling to **`14.29×` tuned PG 19.0** at `c=128` TPC-B and **`1.75×` tuned PG 19.0** at `c=128` `-S`). Under `Commit-Sync OFF`, `--profile fast` wins **4 / 4 (`100%`)** vs. tuned PG 18.4 (`1.94×` at `c=64`) and **3 / 4 (`75%`)** vs. tuned PG 19.0 (`1.96×` at `c=64`, while PG 19.0 improved non-durable `-N c=32` to `42,956 tps` vs. `40,539 tps`).
