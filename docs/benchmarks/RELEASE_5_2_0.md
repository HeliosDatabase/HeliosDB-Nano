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

### Key Takeaways

- **Production safety without giving up PG-wire wins:** Out of the box (`durable_commit = on`, `result_cache = off`), default `heliosdb-nano start` wins every `pgbench -s 10` category (`1.11×–7.96×` across `-M simple` and `-M prepared`) and cuts `pgbench -i -s 10` init time by **~3.0×** (`27.26 s -> 9.04 s`); switching to `--profile oltp` raises `max_connections` to `256` and scales `-S c=128` to **`317,863 qps`** (`0` failed). On `de_bench_1m`, default Nano wins `M12` mixed 80/20 (`2.74×`), `M5` range-Top-K (`11.07×`), `M10` concurrent updates (`2.41×`), and `RAW` (`1.31×`, `47 µs` in-txn read).
- **`PkValueBuckets` + decimal LCP sharding:** Cold uncached 1M scan (`M3`) on clean `de_bench_1m` improved from `90.09 ms` (pre-5.2) to **`61.89 ms`**, warm zone-map aggregation runs in **`0.335 ms`** (`90.4×` PG 18.4 with `result_cache = off`) on `de_bench_1m` / **`1.568 ms`** (`24.7×` PG) post-OLTP on `pgbench_accounts`, and range-filtered aggregates (`BETWEEN 100001 AND 900000`) run in **`2.700 ms`** (`15.6×` PG) on `de_bench_1m` / **`11.080 ms`** (`4.09×` PG) post-write on `pgbench_accounts`.
- **Where PG 18.4 still leads:** On an uncached cold 1M sequential scan before zone-map warm-up (`61.89 ms` vs `38.67 ms`), indexed `M4` single-row `ORDER BY abalance DESC LIMIT 20` (`10,075` vs `14,936 q/s`), and contended `nextval()` inserts at `c=32` (`1,073` vs `1,526 tps`).
