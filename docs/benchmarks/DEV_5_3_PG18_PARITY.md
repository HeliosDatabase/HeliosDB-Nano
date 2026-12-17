# HeliosDB-Nano `dev/5.3` — Pure-Rust PostgreSQL 18 Parity & Wave 5 Verification Report

> **Scope & Environment:** Verified against the `dev/5.3` release binary (`heliosdb-nano 5.2.1`, `74,474,640` bytes, SHA-256 `a81833f14b9d9368250bdaf061de3e113a6c68f3da5af7289865e090725b033a`) under cgroup resource guardrails and Docker `postgres:18.4-bookworm` client containers capped at `--cpus=4 --memory=4g --network host`. Wire benchmarks ran over `127.0.0.1` with `--strict-config`, `wal_enabled = true`, `durable_commit = true`, and `result_cache_max_bytes = 0`.
>
> *For the full `dev/5.3` vs. `v5.2.1` release report (covering symmetric `pgbench`, Embedded & PG-Wire `pg35`, wire-to-wire `ora35`, `pg_regress` 50K, and Wave 6 PL/pgSQL validation), see [`RELEASE_5_3_0.md`](RELEASE_5_3_0.md).*

---

## 1. Architectural Invariants Verified

| Invariant | Verification Method | Observed Result |
|---|---|---|
| **100% Pure Safe Rust in new modules** | `#![forbid(unsafe_code)]` enforced on line 1 of new Wave 1–5 `src/` modules (`src/sql/pg_frontend/mod.rs` + submodules, `src/sql/jsonpath/mod.rs`, `src/pg_scalar.rs`, `src/sql/collation.rs`, `src/sql/pg_ddl_exec.rs`, `src/sql/pg_eval_helpers.rs`, `src/sql/extensions/mod.rs`, `src/storage/smfi_batch_agg.rs`, `src/storage/sst_bulk_copy.rs`) | Verified (`clippy::unwrap_used`, `expect_used`, `panic`, `indexing_slicing` also denied in Wave 5 new modules) |
| **Zero new C / `-sys` / AGPL dependencies** | `cargo tree --locked \| grep -E -- "-sys" \| sort -u` | Same 7 pre-existing crates (`aws-lc-sys v0.45.0`, `clang-sys v1.8.1`, `dirs-sys-next v0.1.2`, `librocksdb-sys v0.16.0+8.10.0`, `linux-raw-sys v0.12.1`, `lz4-sys v1.11.1+lz4-1.10.0`, `zstd-sys v2.1.2+zstd.1.5.7`); **0** new `-sys` crates (`libpg_query`, `libicu`, `libgeos_c`, `proj-sys`, `openssl-sys` excluded) |
| **On-disk `Value` ABI stability** | `assert_eq!(std::mem::size_of::<Value>(), 40)` in `tests/pg18_wave5_extensions_smfi_copy.rs` | **`40` bytes** (`0` change) |
| **Minimal `embedded` profile buildability** | `cargo check --locked --lib --no-default-features --features embedded` | Exited `0` (**`0` errors, `0` warnings**, `16.72s`) |

---

## 2. Post-Final-Edit Test & Lint Gates

| Gate | Command | Observed Result |
|---|---|---|
| **Wave 5 `clippy` gate (lib + test)** | `cargo clippy --locked --lib --message-format=short` (filtered on Wave 5 files & non-`parser.rs` errors) + `cargo clippy --locked --test pg18_wave5_extensions_smfi_copy --message-format=short -- -A clippy::unwrap_used` | **`0` errors, `0` warnings** across all Wave 5 source and test files (`17` pre-existing `v3.60.0` `unwrap_used` errors only in untouched `src/sql/parser.rs`) |
| **Wave 1–5 + regression integration gate (10 suites)** | `cargo test --locked --test pg18_wave1_frontend_and_formatting --test pg18_wave2_parser_completeness --test pg18_wave3_types_jsonpath_icu --test pg18_wave4_catalog_inherits_rules --test pg18_wave5_extensions_smfi_copy --test post_5_0_qwen3_findings_n1_n6 --test release_5_0_pgbench_init_and_oversized_redo --test partition_catalog --test partition_other_features --test ddl_txn_rollback -- --test-threads=4` | **`45 passed, 1 ignored, 0 failed`** (`10.90s`; `wave5b_bench_200k_q1_uncached_release` marked `#[ignore]`) |
| **Code-graph Phase 2 regression (`TRUNCATE ... CASCADE`)** | `cargo test --locked --test code_graph_phase2 -- --test-threads=4` | **`18 passed, 0 failed`** (`0.38s`) |
| **Bulk `COPY` unit suite** | `cargo test --locked --lib copy_bulk_insert -- --test-threads=4` | **`15 passed, 3,937 filtered out, 0 failed`** (`0.31s`) |

---

## 3. Wave 5 Release Performance Verification (`--release`, `durable_commit = true`, `result_cache = off`)

### 3.1 Durable `pgbench -i -s 10` (`SstFileWriter` Bulk `COPY` + Parallel PK Backfill)

With `pg18-extensions`, `geo-pure-rust`, and `Direct SstFileWriter` bulk `COPY` (`SST_BULK_COPY_MIN_ROWS = 16_384`, staged via `PendingSstCopy` for `BEGIN; TRUNCATE ...; COPY ...; COMMIT`) plus parallel primary-key projection (`alter_add_primary_key_on_existing_columns`) and ART unique backfill (`ArtIndexManager::backfill_unique_index_encoded`):

| Metric (`pgbench -i -s 10`, `wal_enabled = true`, `durable_commit = true`) | Nano `dev/5.3` (Wave 5) | Nano `v5.2.1` (`RELEASE_5_2_1.md` ref) | PostgreSQL 18.4 (`RELEASE_5_2_1.md` Normal / Tuned) |
|---|---:|---:|---:|
| **`pgbench` internal init elapsed** | **`3.09 s`** | `8.52 s` (`-F 90` default) | `3.69 s` / `4.50 s` |
| **Full client process wall-clock (`PGBENCH_INIT_MS`)** | **`3.124 s`** (`3,124 ms`) | — | — |
| Client-side generate + bulk `COPY` phase | **`2.18 s`** *(stream 1M tuples in `0.53 s`)* | `7.64 s` *(stream `0.56 s`)* | — |
| Vacuum phase | **`0.38 s`** | `0.23 s` | — |
| Primary key index build phase | **`0.48 s`** | `1.72 s` | — |
| Verified row counts (`accounts \| branches \| tellers`) | **`1,000,000 \| 10 \| 100`** | `1,000,000 \| 10 \| 100` | `1,000,000 \| 10 \| 100` |

* **Target check (`< 3.69 s`):** **PASSED** (`3.09 s` `pgbench` internal / `3,124 ms` wall-clock).

### 3.2 Vectorized SMFI `GROUP BY` — Un-Cached 200K `Q1` Over PG Wire (`result_cache_max_bytes = 0`)

Table `metrics_q1 (id BIGINT PRIMARY KEY, region TEXT, service TEXT, latency_ms INT, bytes_out BIGINT)` populated with **200,000 rows** across **160 distinct `(region, service)` groups** (16 regions × 10 services), queried repeatedly in a persistent `psql` session (`\timing on`) with `SELECT region, service, COUNT(*), SUM(bytes_out), MIN(latency_ms), MAX(latency_ms) FROM metrics_q1 GROUP BY region, service`:

| Pass / Statistic (`result_cache = off`) | PG-Wire Latency (`ms`) | Target (`ms`) | Status |
|---|---:|---:|---|
| Cold pass (initial `SmfiColumnSlabCache` materialization, 160 groups) | `115.151 ms` | — | Verified (`160` rows) |
| **Warm median (15 un-cached passes)** | **`3.515 ms`** | **`< 7.85 ms`** | **PASSED (`2.23×` headroom)** |
| Warm minimum | `2.991 ms` | `< 7.85 ms` | **PASSED** |
| Warm p95 (`15` warm passes) | `7.314 ms` | `< 7.85 ms` | **PASSED** |

All 15 warm wire latencies (`ms`): `3.92, 7.314, 3.651, 3.43, 3.279, 3.515, 2.991, 3.846, 3.216, 3.003, 3.621, 3.127, 3.38, 5.135, 3.931`.

### 3.3 OLTP Parity Sanity Check (`pgbench -s 10 -M prepared -c 16 -j 4 -T 5`, `durable_commit = true`)

| Workload | `dev/5.3` (Wave 5) | Avg Latency | Failed Txns | `v5.2.1` (`-s 10 -F 90`) / PG 18.4 Tuned Ref |
|---|---:|---:|---:|---|
| `pgbench -S` (`select only`, `c=16, j=4`) | **`176,475.18 qps`** (`881,940` txns) | `0.091 ms` | `0` (`0.000%`) | Zero regression (`c=16` `-S` healthy over Docker loopback) |
| `pgbench` TPC-B (`c=16, j=4`, `durable_commit = true`) | **`1,609.78 tps`** (`8,062` txns) | `9.939 ms` | `0` (`0.000%`) | Matches/exceeds `v5.2.1` `prepared_tpcb_c16` (`1,390.84` default / `1,591.88` oltp); **`4.22×`** PG 18.4 Tuned (`381.02 tps`) |
