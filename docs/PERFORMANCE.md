# Performance — what's fast, and where we're still improving

We'd rather you trust our numbers than be dazzled by them. HeliosDB-Nano v5.x (`v5.0.0`–`v5.3.1`) is fast and production-useful across embedded, single-node PG/MySQL wire, durable group-commit OLTP, and sharded deployments — and where physical limits or narrow gaps remain, this page states them plainly.

[At-a-glance scorecard](#at-a-glance-scorecard) · [Benchmark reports](#reproducible-benchmark-reports) · [Where Nano is strong](#where-nano-v5x-is-genuinely-strong) · [Competitive or bounded](#where-were-competitive-or-bounded) · [How to reproduce](#how-to-reproduce)

---

## At-a-glance scorecard

| Suite / Workload | Mode & Durability | Result vs. PG 18.4 / Baseline | Headline Figure |
|---|---|---|---|
| **`de_bench_1m`** (`1M` rows, `v5.2.1`+) | PG-wire · `Commit-Sync ON` · `result_cache = off` | **`15 / 15` (`100%`)** wins vs. PG 18.4 | Cold `M3` **`0.599 ms`** (`64.6×`), `M4` **`16,271 q/s`**, `M5` **`10,556–11,057 q/s`**, `M8` `nextval` **`2,559 tps`**, `200K Q1` **`3.047 ms`** |
| **`pgbench -s 10 -F 90`** (`v5.3.1` + `v5.2.1` matrix) | PG-wire · `Commit-Sync ON` (`default`, `oltp`, `read_heavy`) | **`14 / 14` (`100%`)** durable wins in `v5.3.1` (`2.95 s` init) | **`2.95 s`** durable init · up to **`5,795 tps`** (`8.25×` tuned PG 18.4 / `14.93×` PG 19.0) at `c=128`; **`180k–333k qps`** `-S` |
| **`pgbench -s 10 -F 90`** `--profile fast` (`v5.2.1`+) | PG-wire · `Commit-Sync OFF` vs. tuned PG 18.4 | **`4 / 4` (`100%`)** wins | **`3.78 s`** init · **`2,986 tps`** at `c=1` · **`28,284–29,028 tps`** at `c=64` |
| **Wire-to-wire `ora35`** (`34` / `35` categories) | PG-wire TCP · `Commit-Sync ON` (`fast` also tested) | **`1.97×` Oracle 26ai · `1.17×` PG 18.4** | **`1,952.57 µs`** durable (`376.30 µs` `--profile fast`, `10.22×` Oracle 26ai) · **`25 / 35`** wins vs. PG 18.4 |
| **57-metric PG-Wire release gate** | PG-wire (`1m_row` `15/15`, `pgbench` `6/6`, Wire `pg35`) | **`57 / 57`** checks pass · `36/36` `pg35` in `v5.1.0+` | Wire `pg35` geomean **`291.33 µs`** in `v5.2.1` (`5.57×`+ PG 18.4) |
| **Embedded `pg35` (`v5.3.1`)** | In-process library vs. networked fsyncing PG 18.4 | **`35 / 35` (`100%`)** faster | **`INSERT` `11.91 µs` (`1,077×`)**, **`UPDATE` `32.14 µs` (`425.5×`)**, **`DELETE` `11.34 µs` (`1,095×`)**, `LEFT JOIN` `24.64 µs` |
| **Infinite-depth pagination** (`depth = 0 .. 9,000`) | Embedded (`LIMIT … OFFSET` & keysets) | **Flat `17.5–26.3 µs`** (`0.92×–1.13×` depth-0 cost) | **`57.9×–470.3×` faster** than pre-5.0 at `depth = 9,000` |
| **16,384-slot sharded cluster** (`3` shards + `HeliosProxy`) | Sharded PG-wire (`v5.0.0`) | Linear single-key + fan-out scaling | **`50,000 qps`** `-S` · **`9,465 tps`** co-located OLTP · **`2,815 tps`** 3-shard `-M simple` |

### Reproducible benchmark reports

| Report | Scope & Engine Versions Compared |
|---|---|
| [`docs/benchmarks/RELEASE_5_3_1.md`](benchmarks/RELEASE_5_3_1.md) | `v5.3.1` results: `35/35` Embedded `pg35`, **`2.95 s`** durable `pgbench -i -s 10`, `180k qps` `-S c=32`, `2,525 tps` TPC-B `c=32`, LMSCloud `plpgsql.trace`, and `3,947` lib + `106` CodeKB/trigger + `72` Wave 1–5 tests |
| [`docs/benchmarks/RELEASE_5_3_0.md`](benchmarks/RELEASE_5_3_0.md) | `dev/5.3` full matrix vs. `v5.2.1`, wire `pg35`, wire `ora35`, vectorized SMFI `200K Q1` (`3.047 ms`), `pg_regress` 50K, and Wave 6 PL/pgSQL |
| [`docs/benchmarks/RELEASE_5_2_1.md`](benchmarks/RELEASE_5_2_1.md) | `v5.2.1` results: `15 / 15` `de_bench_1m` wins vs. PG 18.4, `57 / 57` PG-wire release gate checks, Pro-User 60s stability, and 4-profile matrix |
| [`docs/benchmarks/ORA35_BENCHMARK.md`](benchmarks/ORA35_BENCHMARK.md) | Wire-to-wire `ora35` TCP benchmark vs. Oracle AI Database 26ai Free and PostgreSQL 18.4 |
| [`docs/comparisons/nano-vs-pgrust.md`](comparisons/nano-vs-pgrust.md) | Head-to-head `v5.3.1` vs. `pgrust v0.4-beta` (compatibility, `unsafe` count, RSS, TPC-B, SMFI `200K Q1`, and architectural analysis) |
| [`docs/benchmarks/RELEASE_5_2_0.md`](benchmarks/RELEASE_5_2_0.md) | `default`, `--profile oltp`, `--profile read_heavy`, and `--profile fast` vs. normal & tuned PostgreSQL 18.4 and 19.0 |
| [`docs/benchmarks/RELEASE_5_1_0.md`](benchmarks/RELEASE_5_1_0.md) | `v5.1.0` PG-wire, `pg35`, and O(1) branching-mode scaling verification |
| [`docs/benchmarks/RELEASE_5_0_0.md`](benchmarks/RELEASE_5_0_0.md) | `v5.0.0` vs. pre-5.0 (`v4.42.0`) and PostgreSQL 18.4 (1-node, sharded, and concurrency scaling) |
| [`docs/benchmarks/PG35_BENCHMARK.md`](benchmarks/PG35_BENCHMARK.md) | Full 35-category Embedded `pg35` breakdown (and methodology note vs. networked fsyncing PG 18.4) |
| [`docs/benchmarks/ORA35_BENCHMARK.md`](benchmarks/ORA35_BENCHMARK.md) | Historical Oracle 26ai `ora35` benchmark comparison |
| [`perf/pagination_depth_curve.json`](../perf/pagination_depth_curve.json) | Raw pre-5.0 vs. `v5.0.0` latency curve from `depth = 0` to `depth = 9,000` |

---

## Where Nano v5.x is genuinely strong

### 1. 1M-Row Wire Workloads (`de_bench_1m`, `Commit-Sync ON` — `15 / 15` Wins)

> [!TIP]
> **`v5.2.1` closed every remaining `v5.2.0` `de_bench_1m` gap** (`15 / 15` wins vs. PostgreSQL 18.4 with `Commit-Sync ON` and `result_cache = off`) via ART integer leaf covering scans, SMFI `ScalarPage` L2-bitmap sweeps with striped DDL isolation, direct autocommit Top-K, and `DEFAULT_SEQUENCE_CACHE = 512`. See [`RELEASE_5_2_1.md`](benchmarks/RELEASE_5_2_1.md).

| `de_bench_1m` Workload (`1M` rows) | Nano `v5.2.1` | Speedup vs. PG 18.4 | Relative Gain (Log Scale) |
|---|---:|---:|---|
| **`M3` warm scan** (`result_cache = off`) | **`0.274 ms`** | **`110.6×`** | `████████████` |
| **`M3` cold full scan** | **`0.599 ms`** | **`64.6×`** | `███████████░` |
| **`M5` PK-range Top-K** | **`10,556–11,057 q/s`** | **`20.4×–21.4×`** | `█████████░░░` |
| **`M3` 800K-row PK range** | **`2.233 ms`** | **`18.9×`** | `█████████░░░` |
| **`M12` mixed 80/20** | **`15,620 ops/s`** | **`2.84×`** | `████░░░░░░░░` |
| **`M8` `c=32` `nextval`** | **`2,559 tps`** | **`1.68×`** | `███░░░░░░░░░` |
| **`M10` autocommit `c=1`** | **`100.1 tps`** | **`1.16×`** | `██░░░░░░░░░░` |
| **`M4` Top-K** | **`16,271 q/s`** | **`1.09×`** | `██░░░░░░░░░░` |

---

### 2. Controlled 4-Profile Matrix & High-Concurrency OLTP Scaling (`c = 1 .. 128+`)

```mermaid
xychart-beta
    title "Durable prepared_tpcb Scaling (pgbench -s 10 -F 90, Sync ON, TPS)"
    x-axis ["c=1", "c=16", "c=32", "c=64", "c=128"]
    y-axis "Transactions per second (TPS)" 0 --> 6200
    bar [107, 1615, 2923, 3207, 5795]
    line [99, 381, 682, 601, 702]
```

> **Chart key (`v5.2.1`):** Bars = HeliosDB-Nano Best (`107.46` → `1,614.74` → `2,922.70` → `3,206.63` → `5,794.76 tps`) · Line = PostgreSQL 18.4 Tuned (`98.75` → `381.02` → `681.66` → `601.37` → `702.11 tps`; PostgreSQL 19.0 Tuned peaks at `388.07 tps` at `c=128`).

#### Controlled 4-Profile Matrix vs. Normal & Tuned PG 18.4 & 19.0 (`pgbench -s 10 -F 90`)

Under equal resource envelopes (`durable_commit = on`, `result_cache = off` on `default` and `--profile oltp`), see [`RELEASE_5_2_1.md`](benchmarks/RELEASE_5_2_1.md) and [`RELEASE_5_2_0.md`](benchmarks/RELEASE_5_2_0.md):

| Durability Mode | Scorecard vs. PG 18.4 | Peak Results |
|---|---|---|
| **`Commit-Sync ON`** (`default`, `--profile oltp`, `--profile read_heavy`) | **`13 / 14` (`92.9%`)** overall against both normal & tuned PG 18.4 · **`13 / 13` (`100%`)** live query / OLTP categories | Up to **`5,795 tps`** (`8.25×` tuned PG 18.4 / `14.93×` tuned PG 19.0) at `c=128` TPC-B · **`333,211 qps`** (`1.74×` tuned PG 18.4) at `c=128` `-S` |
| **`Commit-Sync OFF`** (`--profile fast`) | **`4 / 4` (`100%`)** vs. tuned PG 18.4 | **`3.78 s`** init · **`2,986 tps`** at `c=1` · **`29,028 tps`** at `c=64` |

#### Peak Concurrency & Adaptive `DirectRedoLgwr` (`"nano-lgwr"`) Scaling (`v5.0.0`, `pgbench -M prepared`)

| Concurrency / Mode | Query Workload | Observed Throughput | Speedup vs. PG 18.4 |
|---|---|---:|---:|
| **`-S` read-only** (`c=32` / `c=64` / `c=128`) | Point `SELECT` | `344,441` / `328,319` / **`345,136 qps`** | Scales linearly past `c=32` |
| **5-stmt `tpcb-like`** (`sync_off`, `c=64`) | Full read-modify-write | **`35,547 tps`** | **`7.98×`** |
| **5-stmt `tpcb-like`** (`sync_on`, `c=64` via `nano-lgwr`) | Durable group commit | **`5,731 tps`** | **`60.2×`** |
| **5-stmt `tpcb-like`** (`sync_on`, `c=128` via `nano-lgwr`) | Durable group commit | **`6,042 tps`** | **`66.1×`** |

---

### 3. Adaptive Runtime Resource Scaling & Idle Hibernation

```mermaid
flowchart LR
    I["Idle Baseline - 25 OS threads - nano-lgwr parked at 0% CPU"] -->|"c = 64/128 concurrency burst"| A["Active Pool - 42 OS threads: hdb-comb-* + pgwire-io-* + nano-lgwr"]
    A -->|"~13s idle window"| H["Hibernated State - 32-33 OS threads - nano-lgwr parked at 0% CPU"]
```

| Dynamic Component | Role During Concurrency Spike | Idle Behavior |
|---|---|---|
| **`hdb-comb-*`** | Write-gate combiner stripes serialize commit coalescing | Dormant when no active writers |
| **`pgwire-io-*`** | L3-CCX PG-wire I/O shards scale packet handling (`25 → 42` OS threads at `c=64/128`) | Scales down after `~13s` idle window (`32–33` threads) |
| **`nano-lgwr`** (`DirectRedoLgwr`) | Adaptive durable group-commit redo writer | Parked at **`0%` CPU** when idle |

---

### 4. Constant-Time Deep Pagination, 57-Metric Wire Gate & Embedded `pg35`

#### Constant-Time Infinite-Depth Pagination (`17–26 µs` at `depth = 9,000`)

| Query Shape | Cost at `depth = 9,000` | Scaling vs. `depth = 0` | Speedup vs. Pre-5.0 | Data Source |
|---|---:|---:|---:|---|
| Indexed `LIMIT … OFFSET` & row-constructor keysets `(created_at, id) < ($1, $2)` | **`17.5–26.3 µs`** | **`0.92×–1.13×`** *(flat)* | **`57.9×–470.3×`** | [`perf/pagination_depth_curve.json`](../perf/pagination_depth_curve.json) |

#### 57-Metric PG-Wire Gate & Embedded `pg35`

| Suite | Coverage & Win Count | Key Numbers & Baseline Comparison |
|---|---|---|
| **PG-Wire release gate** (`57 / 57` pass) | **`56 / 57`** metrics beat PG 18.4 in `v5.0.0` (`15/15` `1m_row`, `6/6` `pgbench`, `35/36` Wire `pg35`; `36/36` in `v5.1.0+`) | Wire `pg35` geomean dropped from **`472.75 µs`** (pre-5.0) → **`310.11 µs`** (**`5.57×`** faster than PG 18.4) |
| **Embedded `pg35`** | **`35 / 35`** faster than PG 18.4 | `v5.3.1`: `INSERT single` **`11.91 µs`** (`1,077.0×`), `UPDATE point` **`32.14 µs`** (`425.5×`), `DELETE point` **`11.34 µs`** (`1,095.2×`) |

> [!NOTE]
> **Methodology distinction:** Embedded `pg35` runs Nano in-process/in-memory against networked fsyncing PostgreSQL 18.4 — see [`PG35_BENCHMARK.md`](benchmarks/PG35_BENCHMARK.md) for full details and fair server-to-server Wire `pg35` numbers.

---

### 5. 16,384-Slot Sharded Clusters Behind `HeliosProxy` (`3` Shards, `v5.0.0`)

| Official `pgbench` Mode (`3`-Shard Cluster) | Throughput | Notes |
|---|---:|---|
| **`-S` point reads** | **`50,000 qps`** | Partition-routed point reads |
| **Co-located single-key OLTP** (`-M prepared`) | **`9,465 tps`** | Single-shard fast path |
| **3-shard fan-out `tpcb-like`** (`-M simple`) | **`2,815 tps`** | Cross-shard simple protocol |

---

## Where we're competitive or bounded

| Area | Nano vs. PostgreSQL | Root Cause / Physical Limit | Status / Recommended Action |
|---|---|---|---|
| **`pgbench -i -s 10` durable bulk init** | **`2.95 s`** durable in `v5.3.1` (`8.25–8.52 s` in `v5.2.1`) vs. `3.69–4.50 s` PG 18.4 / `5.82–6.51 s` PG 19.0 | Direct `SstFileWriter` bulk `COPY` (`PendingSstCopy`) + parallel PK projection + ART backfill (`v5.3` Wave 5 / `v5.3.1`) | **Resolved (`1.25×–1.53×` faster than PG 18.4, durable)** |
| **Narrow `PG 19.0 Tuned` edges** (`10`-core `-s 10`) | `-S c=32`: `201,367` vs. `203,444 qps` · Non-durable `-N c=32`: `37,590–40,539` vs. `42,956 tps` | Narrow single-bucket ceiling on `PG 19.0 Tuned` while `v5.2.1` wins `M3` (`0.599` vs `38.67 ms`), `M4` (`16,271` vs `14,936 q/s`), `M8 c=32` (`2,559` vs `1,526 tps`) | Closed all `v5.2.0` `de_bench_1m` gaps in `v5.2.1`; wins `-S c=64/128` (`1.60×–1.75×`) |
| **`SET / SHOW / RESET`** (loopback TCP) | `v5.0.0`: `291.12 µs` vs. `252.54 µs` PG 18.4 (`0.87×`) → `v5.1.0+`: **`247.32 µs`** | Pre-5.0 (`299.39 µs`) session round-trip overhead | **Resolved in `v5.1.0+`** (`36 / 36` Wire `pg35` wins vs. PG `252.54 µs`) |
| **Single-client durable autocommit** (`c=1`, `durable_commit = true`) | **`92.05 tps`** (`10.864 ms`) vs. `88.62 tps` (`11.285 ms`) PG 18.4 | No concurrent cohort for `nano-lgwr` to coalesce; bounded by physical `fdatasync` latency | Batch statements in a transaction, allow concurrent clients (`c ≥ 4`) for group-commit coalescing, or use `durable_commit = false` when filesystem sync per commit is not required |
| **Multi-shard fan-out prepared `tpcb-like`** | `-M prepared` on 3-shard fan-out hits proxy bug; `2PC` unimplemented | Proxy broadcast bind-parameter substitution bug on `UPDATE pgbench_tellers`; `PREPARE TRANSACTION` (`two_phase_commit = true`) not yet implemented | Use `-M simple` for 3-shard fan-out, or keep `-M prepared` on single-shard / co-located OLTP (100% clean through `c=64`) |
| **Unindexed sequential analytical scans** | CPU / row-decode bound over many rows | Arbitrary full-table predicates without an index or SMFI hit must decode rows | Point lookups, SMFI secondary-index queries (`272×–674×` PG 18.4), and `ORDER BY … LIMIT` top-k pushes (`487×` on `m4_desc_secidx`) already bypass full scans |
| **Bulk-loading w/ multiple secondary indexes** | Per-row secondary index maintenance overhead | Eager index updates on large ingestions | Set `SET bulk_load_mode = true` to defer heavyweight per-row work |

### Deep dive: `pgbench -i -s 10` durable init optimization (`8.52 s` → **`2.95 s`**) & closed `de_bench_1m` gaps (`v5.2.1` → `v5.3.1`)

Transactional `COPY` first cut durable `pgbench -i -s 10` by ~3.2× (`27.26 s` → `8.25–8.52 s` in `v5.2.1`), and `v5.3` Wave 5 / `v5.3.1` eliminated the remaining staging cost (`~6.7–7.2 s`) via `Direct SstFileWriter` (`PendingSstCopy`) + parallel PK backfill, reaching **`2.95 s`** durable (`1.25×–1.53×` faster than PostgreSQL 18.4):

```text
pgbench -i -s 10 Durable Breakdown (v5.3.1: 2.95 s total vs. 8.25–8.52 s in v5.2.1)
├── Client generate + SstFileWriter COPY : 2.02 s  [██████████████░░░░░░]  (stream 1M tuples in 0.52 s)
├── VACUUM / stats pass                  : 0.40 s  [███░░░░░░░░░░░░░░░░░]
└── Parallel primary-key index build     : 0.49 s  [████░░░░░░░░░░░░░░░░]

Reference Init Totals:  Nano v5.3.1 Durable: 2.95 s | Nano --profile fast: 3.78 s | PG 18.4: 3.69–4.50 s | PG 19.0: 5.82–6.51 s
```

| Category Group | Comparison (`v5.2.1` vs. PostgreSQL) | Outcome |
|---|---|---|
| **Previously trailing `v5.2.0` `de_bench_1m` cells** (`Commit-Sync ON`) | `M3` cold (**`0.599 ms`** vs. `38.67 ms` PG 18.4) · `M4` (**`16,271`** vs. `14,936 q/s`) · `M8` `nextval()` `c=32` (**`2,559`** vs. `1,526 tps`) | **All 3 now beat PG 18.4** |
| **Remaining narrow `PG 19.0 Tuned` edges** (`10`-core `-s 10`) | `-S c=32`: `201,367` vs. **`203,444 qps`** · Non-durable `-N c=32`: `37,590–40,539` vs. **`42,956 tps`** | `PG 19.0 Tuned` leads narrowly |

---

## How to reproduce

| Benchmark / Gate | What It Measures | Prerequisites |
|---|---|---|
| **57-metric PG-Wire release gate** | `1m_row`, `pgbench`, and Wire `pg35` (`PERF_GATE_TIER=release`) | Live PostgreSQL 18.4 on `127.0.0.1:25433` |
| **Embedded `pg35`** | In-process/in-memory 35-query suite vs. PostgreSQL 18.4 | Same PostgreSQL 18.4 reference instance |
| **Constant-time pagination curve** | `depth = 0 .. 9,000` curve; rewrites `perf/pagination_depth_curve.json` | Ignored release integration test |

```bash
# 57-metric PG-Wire gate (requires PostgreSQL 18.4 on 127.0.0.1:25433)
PERF_GATE_TIER=release scripts/perf_gate.sh --protocol pgwire

# Embedded pg35 vs PostgreSQL 18.4
benches/public/pg35_run.py out candidate=.

# Constant-time pagination curve (rewrites perf/pagination_depth_curve.json)
cargo test --release --test pagination_depth_curve -- --ignored --nocapture
```
