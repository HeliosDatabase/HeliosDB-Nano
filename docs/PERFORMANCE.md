# Performance — what's fast, and where we're still improving

We'd rather you trust our numbers than be dazzled by them. HeliosDB-Nano v5.x (`v5.0.0`–`v5.2.1`) is fast
and production-useful across embedded, single-node PG/MySQL wire, durable group-commit OLTP,
and sharded deployments — and where physical limits or narrow gaps remain, this page
states them plainly.

Full reproducible benchmark tables: [`docs/benchmarks/RELEASE_5_2_1.md`](benchmarks/RELEASE_5_2_1.md)
(latest `v5.2.1` results including `15 / 15` `de_bench_1m` wins vs. PG 18.4, `57 / 57` PG-wire release gate checks, Pro-User 60s stability, and 4-profile matrix), [`docs/benchmarks/RELEASE_5_2_0.md`](benchmarks/RELEASE_5_2_0.md)
(comparing `default`, `--profile oltp`, `--profile read_heavy`, and `--profile fast` against normal & tuned PostgreSQL 18.4 and 19.0),
[`docs/benchmarks/RELEASE_5_1_0.md`](benchmarks/RELEASE_5_1_0.md), [`docs/benchmarks/RELEASE_5_0_0.md`](benchmarks/RELEASE_5_0_0.md)
(comparing `v5.0.0` against pre-5.0 / `v4.42.0` and PostgreSQL 18.4), and historical Oracle 26ai [`docs/benchmarks/ORA35_BENCHMARK.md`](benchmarks/ORA35_BENCHMARK.md).

---

## Where Nano v5.x is genuinely strong

- **1M-Row `de_bench_1m` (`v5.2.1`: `15 / 15` categories win vs. PostgreSQL 18.4 under `Commit-Sync ON` and `result_cache = off`).**
  `v5.2.1` closes all three remaining `v5.2.0` `de_bench_1m` gaps via ART integer leaf covering scans, SMFI `ScalarPage` L2-bitmap sweeps with striped DDL isolation, direct autocommit Top-K, and `DEFAULT_SEQUENCE_CACHE = 512`:
  cold `M3` full scan **`0.599 ms`** (`64.6×` PG 18.4), `M3` warm **`0.274 ms`** (`110.6×` PG), `M3` 800K-row PK range **`2.233 ms`** (`18.9×` PG), `M4` Top-K **`16,271 q/s`** (`1.09×` PG), `M5` PK-range Top-K **`10,556–11,057 q/s`** (`20.4×–21.4×` PG), `M8 c=32 nextval` **`2,559 tps`** (`1.68×` PG), `M10 auto c=1` **`100.1 tps`** (`1.16×` PG), and `M12` mixed 80/20 **`15,620 ops/s`** (`2.84×` PG). See [`RELEASE_5_2_1.md`](benchmarks/RELEASE_5_2_1.md).

- **Controlled 4-profile matrix vs. normal & tuned PostgreSQL 18.4 & 19.0 (`pgbench -s 10 -F 90`).**
  Under equal envelopes and `Commit-Sync ON` (`durable_commit = on`, `result_cache = off` on `default` and `--profile oltp`), Nano wins **13 / 14 (`92.9%`)** categories against both normal and tuned PG 18.4 (**13 / 13 = `100%`** live query/OLTP categories: up to **`5,795 tps` / `8.25×` tuned PG 18.4** and **`14.93×` tuned PG 19.0** at `c=128` TPC-B, and **`333,211 qps` / `1.74×` tuned PG 18.4** at `c=128` `-S`), plus **4 / 4 (`100%`)** under `Commit-Sync OFF` vs. tuned PG 18.4 (`--profile fast`: **`3.78 s`** init, **`2,986 tps`** at `c=1`, **`29,028 tps`** at `c=64`). See [`RELEASE_5_2_1.md`](benchmarks/RELEASE_5_2_1.md) and [`RELEASE_5_2_0.md`](benchmarks/RELEASE_5_2_0.md).

- **High-concurrency OLTP & durable group commit (`c = 1 .. 128+`).** On official `pgbench`
  (`-M prepared`), Nano v5.0.0 scales past `c=32`: **345,136 qps** on `-S` at `c=128`
  (`344,441 qps` at `c=32`, `328,319 qps` at `c=64`), **35,547 tps** on full 5-statement
  `tpcb-like` (`sync_off`, `7.98×` PG 18.4 at `c=64`), and **5,731 tps (`60.2×` PG) at
  `c=64` / 6,042 tps (`66.1×` PG) at `c=128`** under durable `sync_on` via the adaptive
  `DirectRedoLgwr` (`"nano-lgwr"`) engine.
- **Adaptive runtime resource scaling & idle hibernation.** Write-gate combiner stripes
  (`hdb-comb-*`), L3-CCX PG wire I/O shards (`pgwire-io-*`), and `nano-lgwr` activate
  dynamically under concurrency (`25 → 42` OS threads under `c=64/128` load) and hibernate
  after the idle window (`~13s` down to `32–33` threads, with `nano-lgwr` parked at 0% CPU).
- **Constant-time infinite-depth pagination (`17–26 µs` at `depth = 9,000`).** Both indexed
  `LIMIT … OFFSET` and row-constructor keysets `(created_at, id) < ($1, $2)` now execute in
  `17.5–26.3 µs` at `depth = 9,000` (`0.92×–1.13×` depth-0 cost; **57.9×–470.3× faster** than
  pre-5.0). See [`perf/pagination_depth_curve.json`](../perf/pagination_depth_curve.json).
- **1-million-row wire workloads & joins.** The release PG-Wire gate passes **57/57** checks
  and beats PostgreSQL 18.4 on **56/57** metrics (`15/15` in `1m_row`, `6/6` in `pgbench`,
  `35/36` in Wire `pg35`). Wire `pg35` geomean dropped from `472.75 µs` (pre-5.0) to
  **`310.11 µs`** (`5.57×` faster than PG 18.4).
- **Embedded `pg35` (`35/35` faster than PG 18.4).** Embedded single-row write paths are
  nearly 2× faster than `v4.42.0` (`INSERT single` `25.61 → 12.86 µs`, `UPDATE point`
  `36.49 → 29.42 µs`, `DELETE point` `12.88 → 11.20 µs`). Note that Embedded `pg35` runs
  Nano in-process/in-memory against networked fsyncing PG 18.4 — see
  [`PG35_BENCHMARK.md`](benchmarks/PG35_BENCHMARK.md).
- **16,384-slot sharded clusters behind `HeliosProxy`.** Official `pgbench` against a
  3-shard Nano v5.0.0 cluster reaches **50,000 qps** on `-S`, **9,465 tps** on co-located
  single-key OLTP (`-M prepared`), and **2,815 tps** on 3-shard fan-out `tpcb-like` (`-M simple`).

## Where we're competitive or bounded

- **`SET / SHOW / RESET` over loopback TCP.** In the `v5.0.0` Wire `pg35` release gate,
  `pg35_set_show_reset_us` ran at **`291.12 µs`** vs PostgreSQL 18.4 **`252.54 µs`**
  (`0.87×`, improved from pre-5.0 `299.39 µs`); starting in `v5.1.0`, it improved to
  **`247.32 µs`** (`36 / 36` Wire `pg35` wins vs PG `252.54 µs`).
- **`pgbench -i -s 10` durable bulk init & narrow `PG 19.0 Tuned` edges (`v5.2.1`).**
  Even after the transactional `COPY` fast path cut `pgbench -i -s 10` from `27.26 s` to `8.25–8.52 s` durable
  (`0.41–0.56 s` stream transfer + `0.90–1.02 s` PK build + `0.23 s` vacuum, with `~6.7–7.2 s` in transactional `COPY … COMMIT` staging),
  PostgreSQL stays ahead on durable initial `pgbench -i` load (`3.69–4.50 s` PG 18.4; `5.82–6.51 s` PG 19.0; Nano `--profile fast` reaches `3.78 s`).
  On `de_bench_1m` (`Commit-Sync ON`), `v5.2.1` closes the prior `v5.2.0` gaps — `M3` cold (`0.599 ms` vs `38.67 ms` PG 18.4),
  `M4` (`16,271` vs `14,936 q/s`), and `M8` `nextval()` `c=32` (`2,559` vs `1,526 tps`) all beat PG 18.4 — while on 10-core `-s 10`,
  `PG 19.0 Tuned` narrowly leads `-S c=32` (`203,444` vs `201,367 qps`) and non-durable `-N c=32` (`42,956` vs `37,590–40,539 tps`).
- **Single-client durable autocommit (`c=1`, `durable_commit = true`).** At `c=1`, there is
  no concurrent cohort for `nano-lgwr` to coalesce, so throughput is bounded by physical
  `fdatasync` latency (`92.05 tps` / `10.864 ms` on Nano vs `88.62 tps` / `11.285 ms` on PG
  18.4). Batch statements in a transaction or allow concurrent clients (`c ≥ 4`) for
  group-commit coalescing, or use `durable_commit = false` when filesystem sync per commit is
  not required.
- **Multi-shard fan-out prepared write protocol (`tpcb-like` with `-M prepared`).** Single-shard
  prepared execution (`-S`, co-located OLTP) is 100% clean through `c=64`, and 3-shard
  fan-out `tpcb-like` runs cleanly with `-M simple`. Running 3-shard `tpcb-like` with
  `-M prepared` through `HeliosProxy` currently triggers a proxy broadcast bind-parameter
  substitution bug on `UPDATE pgbench_tellers`, and SQL `PREPARE TRANSACTION` (2PC) is not yet
  implemented when `two_phase_commit = true`.
- **Sequential-scan analytics over unindexed columns.** Point lookups, SMFI secondary-index
  queries (`272×–674×` PG 18.4), and `ORDER BY … LIMIT` top-k pushes (`487×` on `m4_desc_secidx`)
  bypass full scans; arbitrary unindexed analytical scans over many rows remain CPU/decode
  bound.
- **Bulk-loading into tables with multiple secondary indexes.** Set `SET bulk_load_mode = true`
  to defer heavyweight per-row work on large ingestions.

## How to reproduce

```bash
# 57-metric PG-Wire gate (requires PostgreSQL 18.4 on 127.0.0.1:25433)
PERF_GATE_TIER=release scripts/perf_gate.sh --protocol pgwire

# Embedded pg35 vs PostgreSQL 18.4
benches/public/pg35_run.py out candidate=.

# Constant-time pagination curve (rewrites perf/pagination_depth_curve.json)
cargo test --release --test pagination_depth_curve -- --ignored --nocapture
```
