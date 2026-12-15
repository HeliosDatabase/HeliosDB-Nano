# HeliosDB-Nano vs PostgreSQL 18.4 — the `pg35` benchmark

`pg35` is HeliosDB-Nano's primary, head-to-head performance benchmark: **35
SQL categories** run identically against an embedded HeliosDB-Nano instance and
a real **PostgreSQL 18.4** server, on the same machine, same data, same queries.
It is the *benchmark of record* — every engine change is gated against it so the
published numbers stay honest and erosion-tracked.

The harness is committed: [`tests/pg35_benchmark.rs`](../../tests/pg35_benchmark.rs);
the per-category history lives in
[`perf/v358_program/pg35_category_history.json`](../../perf/v358_program/pg35_category_history.json).

> **Read this honestly.** At 300 iterations Nano wins **all 35 categories** — 30
> of them by enormous margins (10×–35,000×), the four point/aggregate categories,
> and the five near-parity join/top-k categories (1.1×–5×). The category that
> used to classify as a PostgreSQL win, **Prepared stmts**, was the one that
> exposed a *real* `ROLLBACK TO SAVEPOINT` correctness bug (fixed in v3.60.3) —
> not a measurement artifact. With that fixed it is a decisive Nano win (~157×).
> See *The category that found a real bug* below.

> **Why Embedded `pg35` shows `3×`–`~1,000×` — and when it is real:** `pg35` runs Nano embedded inside the caller's process (no socket, no wire serialization, no per-statement IPC) against PostgreSQL 18.4 running as a local TCP daemon with synchronous commit. Do not cite embedded `pg35` as a TCP server-to-server benchmark — for server-to-server Wire `pg35` (`36 / 36` wins, `291.33 µs` geomean in `v5.2.1`) and durable `pgbench` comparisons, see [`RELEASE_5_2_1.md`](RELEASE_5_2_1.md) and [`PERFORMANCE.md`](../PERFORMANCE.md). *Do* use embedded `pg35` when evaluating replacing a local/sidecar PostgreSQL daemon with embedded `heliosdb-nano`, where eliminating TCP + IPC round-trips is the real architectural gain.

## Current release (`v5.2.1`) & strict baseline (`v4.42.0`)

- **Latest release (`v5.2.1`):** See [`RELEASE_5_2_1.md`](RELEASE_5_2_1.md) (Wire `pg35` `36 / 36` wins at `291.33 µs` geomean, `15 / 15` durable `de_bench_1m` wins, and `13 / 14` durable `pgbench -s 10` matrix wins vs. PG 18.4) and [`RELEASE_5_1_0.md`](RELEASE_5_1_0.md) / [`RELEASE_5_0_0.md`](RELEASE_5_0_0.md) for updated Embedded `pg35` `v5.x` runs (`35 / 35` faster than PG 18.4, with single-row writes nearly `2×` faster than `v4.42.0`).
- **Historical pre-5.0 strict baseline (`v4.42.0`, 2026-11-17):** The original strict-harness baseline run beside `4.41.1` is archived in [`RELEASE_4_42_0.md`](RELEASE_4_42_0.md). With the strict harness (every result checked, exactly 300 timed iterations) **Nano was already faster than PostgreSQL 18.4 in all 35 categories** (`4.41.1` was faster in 34 and slower in 4-table join). The `v3.60.3` table below is kept as history and is not the current release's result.

## The baseline — the best time each category has reached

Since 4.42.0 the suite has a baseline under the strict harness:
[`benches/public/pg35_baseline.json`](../../benches/public/pg35_baseline.json). For each of the 35
categories it holds the best (lowest) time per statement a release has reached and the release
that reached it. **A release that reaches a new best time in a category sets that category's
baseline; nothing else moves it.** A release that is slower in a category leaves the baseline
where it was, so the regression is measured against the best the engine has done, not against
the previous release.

`benches/public/pg35_baseline.py check` compares a run with it, `update` adds a release's rounds
([how to](REPRODUCING.md#6-compare-a-run-with-the-baseline)). The older
`perf/v358_program/pg35_category_history.json` is the history of the earlier, non-strict harness
(ratios to PostgreSQL from v3.5x to v3.60.3); its times are not comparable with the strict
harness and it is kept as history.

## Earlier run — v3.60.3 (2026-06-26)

**300 iterations/category**, against PostgreSQL 18.4. **Scoreboard: Nano 35 ·
PG 0 · ties 0.** (300 iterations to damp the shared-host noise on the near-parity
join categories; see *Methodology*.)

| Category | HeliosDB-Nano | PostgreSQL 18.4 | Result | Winner |
|---|---:|---:|---:|:--:|
| CREATE TABLE | 148us | 24.02ms | 162.06× faster | 🟢 Nano |
| CREATE INDEX | 384us | 18.73ms | 48.79× faster | 🟢 Nano |
| ALTER TABLE | 889us | 17.91ms | 20.14× faster | 🟢 Nano |
| DROP TABLE | 62.8us | 16.15ms | 256.96× faster | 🟢 Nano |
| CREATE/DROP VIEW | 215us | 20.15ms | 93.66× faster | 🟢 Nano |
| REFRESH MATVIEW | 557us | 11.30ms | 20.29× faster | 🟢 Nano |
| TRUNCATE | 213us | 70.86ms | 333.19× faster | 🟢 Nano |
| INSERT single | 9.61us | 10.71ms | 1114.78× faster | 🟢 Nano |
| INSERT multi-row | 205us | 12.38ms | 60.31× faster | 🟢 Nano |
| INSERT..SELECT | 514us | 12.94ms | 25.16× faster | 🟢 Nano |
| UPDATE point | 179us | 11.66ms | 65.30× faster | 🟢 Nano |
| DELETE point | 4.56us | 10.85ms | 2380.50× faster | 🟢 Nano |
| UPSERT | 54.0us | 10.01ms | 185.13× faster | 🟢 Nano |
| UPDATE+subquery | 188us | 17.21ms | 91.38× faster | 🟢 Nano |
| Point lookup | 2.91us | 311us | 106.67× faster | 🟢 Nano |
| Full scan+filter | 29.5us | 403us | 13.69× faster | 🟢 Nano |
| Aggregation | 0.81us | 393us | 488.09× faster | 🟢 Nano |
| INNER JOIN | 231us | 365us | 1.58× faster | 🟢 Nano |
| LEFT JOIN | 207us | 405us | 1.95× faster | 🟢 Nano |
| 4-table JOIN | 578us | 652us | 1.13× faster | 🟢 Nano |
| Scalar subquery | 2.02us | 471us | 232.75× faster | 🟢 Nano |
| EXISTS subquery | 0.29us | 594us | 2061.24× faster | 🟢 Nano |
| IN subquery | 5.60us | 511us | 91.16× faster | 🟢 Nano |
| CTE | 6.71us | 577us | 85.99× faster | 🟢 Nano |
| Recursive CTE | 2.83us | 399us | 140.79× faster | 🟢 Nano |
| Window funcs | 22.0us | 605us | 27.50× faster | 🟢 Nano |
| UNION | 10.3us | 491us | 47.61× faster | 🟢 Nano |
| DISTINCT | 0.63us | 303us | 484.42× faster | 🟢 Nano |
| ORDER+LIMIT | 77.5us | 371us | 4.79× faster | 🟢 Nano |
| CASE expr | 15.1us | 343us | 22.80× faster | 🟢 Nano |
| LIKE/BETWEEN/IN | 10.6us | 363us | 34.06× faster | 🟢 Nano |
| String ops | 12.7us | 360us | 28.40× faster | 🟢 Nano |
| Transaction ctl | 42.5us | 12.24ms | 287.86× faster | 🟢 Nano |
| Prepared stmts | 4.23us | 664us | 157.19× faster | 🟢 Nano |
| SET/SHOW/RESET | 7.20us | 566us | 78.60× faster | 🟢 Nano |

The five near-parity categories all land as Nano wins at 300 iterations: the
joins (INNER 1.58×, LEFT 1.95×, 4-table 1.13×) and ORDER+LIMIT (4.79×). These
are the only categories whose ratio is close enough to flip with shared-host
noise at low iteration counts — none of the blow-out 30 ever move.

## The category that found a real bug — Prepared stmts

Through v3.60.2 the benchmark reported *Prepared stmts* as a PostgreSQL win
(3.47ms vs ~750µs, "4.36× slower"), with a rising-with-iteration-count shape.
That was originally written off as a high-variance measurement artifact. It was
not — it was a real **`ROLLBACK TO SAVEPOINT` correctness bug**, and chasing the
"artifact" is what surfaced it.

The mechanism, end to end:

- The benchmark's **Transaction ctl** category (which runs immediately before
  *Prepared stmts*) executes `BEGIN / SAVEPOINT sp1 / INSERT … / ROLLBACK TO
  SAVEPOINT sp1 / COMMIT` every iteration.
- Nano applies secondary/PK **index** maintenance eagerly at statement time and
  reverts it through a per-transaction *undo log* that full `ROLLBACK` replays.
  `ROLLBACK TO SAVEPOINT` reverted the staged row data but **not** that undo log,
  so the post-savepoint `INSERT` left a **ghost PK-index entry** that survived
  `ROLLBACK TO SAVEPOINT` + `COMMIT`.
- The next iteration's identical `INSERT` then hit a **spurious duplicate-key
  error**; the benchmark closure returns early on that error, before its
  `COMMIT`, leaving the embedded connection **wedged inside an open
  transaction** for the rest of the run.
- An open transaction disables the ART point-lookup fast path, so **every later
  read** — including the *Prepared stmts* `EXECUTE` — fell back to a full-scan-
  like path: a point lookup that costs <1µs normally measured **~650µs**, which
  is the entire inflation. (A plain non-prepared `SELECT … WHERE id = 42` was
  equally slow; a fresh 3-row table's point lookup was ~450µs — proving it was
  global transaction state, not the prepared path or data size.)

**Fixed in v3.60.3:** savepoints now snapshot the undo-log position and
`ROLLBACK TO SAVEPOINT` replays exactly the index ops staged after the savepoint
(covering insert/update/delete, nested savepoints, and per-session
transactions). The connection is never wedged; *Prepared stmts* now measures at
its true ~4µs and is a **157× Nano win**, and *Transaction ctl* is a clean 288×.
Regression coverage:
[`tests/savepoint_rollback_regression_tests.rs`](../../tests/savepoint_rollback_regression_tests.rs).

## Evolution — how the boundary categories have moved

Per-category ratio = `nano_time / pg_time` (**< 1.0 = Nano faster**). The 30
blow-out categories are omitted (they are not close and don't move); these 5 are
the ones near parity.

| Snapshot | INNER JOIN | LEFT JOIN | 4-table JOIN | ORDER+LIMIT | Prepared stmts |
|---|---:|---:|---:|---:|---:|
| items1+4+8+lz4embedfix | 0.800 | 0.716 | 0.873 | 0.853 | 0.885 |
| item2c_copy_from_stdin | 0.822 | 0.760 | 0.954 | 1.027 | 0.938 |
| item1b_writepath_plancache_fix | 0.766 | 0.708 | 0.869 | 0.973 | 1.121 |
| candidate_c_volatile_counter | 0.732 | 0.680 | 0.815 | 0.684 | 1.066 |
| v3.58-13item-fixes-2026-06-18 | 0.852 | 0.767 | 1.022 | 0.877 | 1.054 |
| v3.58-13item-fixes-rerun-2026-06-18 | 0.854 | 0.796 | 0.977 | 1.036 | 1.023 |
| v3.60.1 (100-iter, shared host) | 0.870 | 0.714 | 1.080 | 0.541 | 1.940 |
| v3.60.2 (300-iter, shared host) | 0.645 | 0.625 | 0.754 | 0.172 | 4.359 |
| **v3.60.3 (300-iter, savepoint fix)** | **0.633** | **0.511** | **0.887** | **0.209** | **0.006** |

Reading it: **INNER/LEFT JOIN and 4-table JOIN are Nano-favoured** (the 300-iter
run pulls all three solidly < 1.0; v3.60.0's index-nested-loop `Arc` inner-fetch
helps). The dramatic move is **Prepared stmts crashing from 4.359 → 0.006**: not
a tuning gain but the savepoint-bug fix removing the wedged-transaction
inflation. Its pre-bug history hovered near 1.0× because on quieter runs the
duplicate-key error happened to land differently; the fix makes it
deterministically fast.

## Methodology & honesty notes

- **Identical workload.** The same 35 statement classes (DDL, DML, point ops,
  joins, subqueries, CTEs, window functions, aggregates, the extended protocol)
  run against embedded Nano and a real PostgreSQL 18.4 over `tokio-postgres`,
  same schema and row counts, timed the same way.
- **Asymmetry you must know before quoting these numbers.** The workload is
  identical; the *deployment* is not. Nano runs **embedded and in-memory**
  (`EmbeddedDatabase::new_in_memory()`, `durable_commit = false` by default) while
  PostgreSQL runs as a **separate server over TCP, on disk, with
  `synchronous_commit = on`**. The margins here therefore include
  in-process-vs-network and non-durable-vs-fsync effects on top of engine speed,
  which is most of why the DDL/DML ratios are so large. For a like-for-like
  wire-to-wire comparison — Nano also as a TCP server, `pgbench` against both —
  see [`heliosdb-nano-vs-postgresql-2026-08-28.md`](heliosdb-nano-vs-postgresql-2026-08-28.md),
  where the margins are a far more modest 1.3×–2.8×.
- **How to reproduce.** Start PostgreSQL 18.4 (a `postgres:18.4-bookworm`
  container on `127.0.0.1:25433`, user `bench`/`benchpass`, db `benchdb`) and run:

  ```
  benches/public/pg35_run.py out candidate=.
  ```

  Since 4.42.0 the harness is strict: it runs exactly 300 timed iterations per
  category, checks every result against an independent model on both engines,
  and refuses to start without a build receipt for its own binary and an
  identification of the PostgreSQL it measures. `pg35_run.py` builds the
  harness, writes those from what it actually built and probed, runs it and
  tabulates the receipts; the bare `cargo test` command of earlier releases no
  longer starts. Give it two source trees (`old=<tree> new=<tree>`) for an A/B
  in alternating order, or use `benches/public/release_bench.sh <rev>`, which
  prepares the older tree itself. The password can be changed through
  `PG35_CONNSTR`; host, port, user and database are fixed by the harness.
- **Why iteration count matters.** The five near-parity join/top-k categories sit
  close enough to 1.0× that a low-iteration run on this shared development host
  can flip one or two of them (a 200-iter pass here landed 33–1–1 with INNER JOIN
  a tie and 4-table JOIN a marginal PG win). The 300-iteration run damps that
  noise and lands a clean **35–0**. The *Prepared stmts* category is no longer
  noise-sensitive — the savepoint fix makes it deterministically ~4µs.
- **Not yet certified on an idle host.** This box runs other workloads
  concurrently, which inflates variance on the near-parity join categories. A
  *certified* number wants an **idle, dedicated host**; treat the join margins
  (1.1×–2×) as directional, not the headline.
- **No cherry-picking.** All 35 categories are reported every run. The harness
  and the full history JSON are in the repo for independent runs. The one
  category that ever classified against Nano turned out to be a real bug, and is
  documented above rather than dropped.
