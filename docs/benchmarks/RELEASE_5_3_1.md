# HeliosDB-Nano `v5.3.1` Release Benchmark & Verification Report

> **Scope & Environment:** All numbers below were measured on the `v5.3.1` release build (`target/release/heliosdb-nano`, LTO, `code-graph` + `graph-rag` + `mcp-endpoint` + `vector-persist` + `pg18-parity` enabled) on Linux x86_64 with `PostgreSQL 18.4 (Debian 18.4-1.pgdg12+1)` (`pgbench (PostgreSQL) 18.4`, `psql (PostgreSQL) 18.4`) and `result_cache = off`, `durable_commit = on` defaults unless noted. Historical full `pgbench -s 10 -F 90` 4-profile matrices (`v5.2.1` / `dev/5.3` Wave 5) and wire-to-wire `ora35` measurements are cross-referenced from [`RELEASE_5_3_0.md`](RELEASE_5_3_0.md), [`RELEASE_5_2_1.md`](RELEASE_5_2_1.md), and [`ORA35_BENCHMARK.md`](ORA35_BENCHMARK.md).

---

## 1. Test, Lint & Binary Invariants (`v5.3.1`)

| Verification Gate | Command / Scope | Observed Result |
|---|---|---|
| **Library Unit Suite** | `cargo test --locked --lib -- --test-threads=4` | **`3,947 passed, 6 ignored, 0 failed`** (`621.74s`; includes `std::mem::size_of::<Value>() == 40`) |
| **`code-embed` Unit Suite** | `cargo test --locked --lib --features code-embed,vector-persist -- code_graph::embed` | **`2 passed, 0 failed`** (`EmbedModelPreset`, E5 `"query: "` / `"passage: "` prefixes, XDG cache resolution) |
| **Rustdoc Doctests** | `cargo test --locked --doc -- --test-threads=4` | **`46 passed, 22 ignored, 0 failed`** (`70.09s`) |
| **CodeKB, Trigger & `v5.3.1` PL/pgSQL Suites** (`11` binaries) | `v531_codekb_upstream`, `graph_rag_ingest`, `graph_rag_phase3`, `code_graph_temporal`, `code_graph_phase2`, `mcp_auto_register`, `mcp_followups`, `mcp_result_cache_staleness`, `trigger_ddl_lifecycle`, `trigger_row_events`, `v531_plpgsql_triggers_cursors_arrays` | **`106 passed, 0 failed`** (`4.75s`) |
| **PG 18 Waves 1–5 & Procedural Suites** (`12` binaries) | `pg18_wave1..wave5`, `pg_compat_overloads_composite_srf`, `routine_transaction_scope`, `plpgsql5_constructs_and_exceptions`, `plpgsql_cursor_tests`, `plpgsql_pg_names_tests`, `srf5_table_lateral_ordinality`, `mysql5_stored_programs` | **`72 passed, 1 ignored, 0 failed`** (`16.15s`; `wave5b_bench_200k_q1_uncached_release` marked `#[ignore]`) |
| **Targeted Clippy (`--no-deps`)** | `--features code-graph,graph-rag,mcp-endpoint,vector-persist` (`--lib --bin heliosdb-nano --test ...`) and `--lib --features code-embed,vector-persist` | **`0` errors (`exit 0`)** on both passes (`unwrap_used = "deny"`, `#![forbid(unsafe_code)]` on Wave 1–5 + `event_triggers.rs` + `trace.rs`) |

---

## 2. Embedded `pg35` (`35 / 35` Faster Than PostgreSQL 18.4)

Measured via [`benches/public/pg35_run.py`](../../benches/public/pg35_run.py) (`ROUNDS=2`, 300 timed iterations per category after 2 warm-ups, median of 2 rounds). Nano runs embedded in-memory inside the test process; PostgreSQL 18.4 runs as a local TCP server with `fsync=on`, `synchronous_commit=on`. See [`PG35_BENCHMARK.md`](PG35_BENCHMARK.md) and [`REPRODUCING.md`](REPRODUCING.md) for deployment framing.

| # | Category | PostgreSQL 18.4 (`TCP, sync`) | Nano `v5.3.1` (`Embedded`) | Speedup (`× PG`) |
|---:|---|---:|---:|---:|
| 1 | `CREATE TABLE` | `29.54 ms` | **`477.7 µs`** | **`61.8×`** |
| 2 | `CREATE INDEX` | `27.12 ms` | **`417.0 µs`** | **`65.0×`** |
| 3 | `ALTER TABLE` | `25.80 ms` | **`350.9 µs`** | **`73.5×`** |
| 4 | `DROP TABLE` | `12.82 ms` | **`561.4 µs`** | **`22.8×`** |
| 5 | `CREATE/DROP VIEW` | `26.43 ms` | **`224.5 µs`** | **`117.7×`** |
| 6 | `REFRESH MATVIEW` | `17.39 ms` | **`897.4 µs`** | **`19.4×`** |
| 7 | `TRUNCATE` | `78.39 ms` | **`298.1 µs`** | **`263.0×`** |
| 8 | `INSERT single` | `12.83 ms` | **`11.91 µs`** | **`1,077.0×`** |
| 9 | `INSERT multi-row` | `12.81 ms` | **`204.0 µs`** | **`62.8×`** |
| 10 | `INSERT..SELECT` | `14.49 ms` | **`194.0 µs`** | **`74.7×`** |
| 11 | `UPDATE point` | `13.67 ms` | **`32.14 µs`** | **`425.5×`** |
| 12 | `DELETE point` | `12.42 ms` | **`11.34 µs`** | **`1,095.2×`** |
| 13 | `UPSERT` | `11.57 ms` | **`85.26 µs`** | **`135.7×`** |
| 14 | `UPDATE+subquery` | `12.82 ms` | **`187.2 µs`** | **`68.5×`** |
| 15 | `Point lookup` | `214.3 µs` | **`10.25 µs`** | **`20.9×`** |
| 16 | `Full scan+filter` | `272.9 µs` | **`31.95 µs`** | **`8.5×`** |
| 17 | `Aggregation` | `288.2 µs` | **`3.91 µs`** | **`73.8×`** |
| 18 | `INNER JOIN` | `258.2 µs` | **`42.98 µs`** | **`6.0×`** |
| 19 | `LEFT JOIN` | `249.8 µs` | **`24.64 µs`** | **`10.1×`** |
| 20 | `4-table JOIN` | `501.2 µs` | **`80.14 µs`** | **`6.3×`** |
| 21 | `Scalar subquery` | `345.6 µs` | **`5.40 µs`** | **`64.0×`** |
| 22 | `EXISTS subquery` | `453.7 µs` | **`7.25 µs`** | **`62.6×`** |
| 23 | `IN subquery` | `419.7 µs` | **`8.66 µs`** | **`48.5×`** |
| 24 | `CTE` | `457.6 µs` | **`9.84 µs`** | **`46.5×`** |
| 25 | `Recursive CTE` | `320.1 µs` | **`7.05 µs`** | **`45.4×`** |
| 26 | `Window funcs` | `512.0 µs` | **`26.18 µs`** | **`19.6×`** |
| 27 | `UNION` | `324.0 µs` | **`11.24 µs`** | **`28.8×`** |
| 28 | `DISTINCT` | `234.6 µs` | **`2.88 µs`** | **`81.4×`** |
| 29 | `ORDER+LIMIT` | `286.9 µs` | **`130.2 µs`** | **`2.2×`** |
| 30 | `CASE expr` | `260.9 µs` | **`19.54 µs`** | **`13.4×`** |
| 31 | `LIKE/BETWEEN/IN` | `280.8 µs` | **`14.00 µs`** | **`20.1×`** |
| 32 | `String ops` | `265.5 µs` | **`17.36 µs`** | **`15.3×`** |
| 33 | `Transaction ctl` | `13.55 ms` | **`75.82 µs`** | **`178.8×`** |
| 34 | `Prepared stmts` | `474.3 µs` | **`9.32 µs`** | **`50.9×`** |
| 35 | `SET/SHOW/RESET` | `400.0 µs` | **`5.37 µs`** | **`74.5×`** |

**Score:** **`35 / 35` (`100%`)** faster than PostgreSQL 18.4, with zero regression vs. `v5.2.1` and faster `INSERT single` (`11.91 vs 12.94 µs`), `DELETE point` (`11.34 vs 11.70 µs`), `LEFT JOIN` (`24.64 vs 28.14 µs`), `INNER JOIN` (`42.98 vs 51.97 µs`), and `4-table JOIN` (`80.14 vs 89.35 µs`).

---

## 3. PG-Wire `pgbench -s 10` (`Commit-Sync ON`, `result_cache = off`)

Measured against `target/release/heliosdb-nano` (`SHOW durable_commit` -> `on`, `SHOW result_cache` -> `off`) using `pgbench (18.4)` over TCP (`127.0.0.1`):

| Workload (`-s 10`, `1,000,000` `pgbench_accounts` rows) | Nano `v5.3.1` | Latency / Breakdown | Failed Txns | Reference Baseline |
|---|---:|---|---:|---|
| **`pgbench -i -s 10`** (durable init + PK + vacuum) | **`2.95 s`** | `generate+COPY 2.02 s`, `vacuum 0.40 s`, `PK 0.49 s` | `0` | **`2.9×` faster than `v5.2.1`** (`8.25–8.52 s`); beats PG 18.4 (`3.69–4.50 s`) |
| **`pgbench -S -c 32 -j 4 -M prepared -T 5`** | **`180,031.03 qps`** (`896,990` txns) | `0.178 ms` avg | **`0 (0.000%)`** | Saturated 4-thread client driver over loopback TCP |
| **`pgbench` TPC-B `-c 32 -j 4 -M prepared -T 5`** | **`2,525.43 tps`** (`12,643` txns) | `12.671 ms` avg | **`0 (0.000%)`** | **`3.70×` PG 18.4 Tuned** (`681.66 tps` at `c=32`); `dev/5.3` full matrix (`RELEASE_5_3_0.md`) peaks at `3,798.43 tps` (`c=64`) / `28,283.94 tps` (`--profile fast`) |

---

## 4. Wire-to-Wire `ora35` (`dev/5.3` Baseline vs. Oracle 26ai & PG 18.4)

Full apples-to-apples PG-Wire TCP table & reproduction methodology in [`ORA35_BENCHMARK.md`](ORA35_BENCHMARK.md) and [`REPRODUCING.md`](REPRODUCING.md):

- **Nano (`PG-Wire TCP`, `durable_commit=on`, `result_cache=off`):** **`1,952.57 µs`** 34-cat geomean (`1,814.24 µs` 35-cat), **`1.97×` faster than Oracle AI Database 26ai Free** (`3,847.61 µs`, **`24 / 1 / 9`**) and **`1.17×` faster than PostgreSQL 18.4** (`2,285.80 µs`, **`25 / 35` wins**).
- **Nano `--profile fast` (`TCP`, `durable_commit=off`, `result_cache=off`):** **`376.30 µs`** (**`10.22×` faster than Oracle 26ai**).

---

## 5. Enterprise PL/pgSQL & `SET plpgsql.trace` Verification

Validated unmodified against an enterprise `108`-routine / `9`-trigger backend (`21` schema/model SQL files + `8` reference/grant/trigger SQL files + demo client row) on the `v5.3.1` release binary:

- **DDL Import:** `ERR_TOTAL = 0` (`26` tables, `5` views, **`108` cataloged `pg_proc` routines**, **`9` triggers**).
- **Live Merge + Trigger + Dynamic SQL Trace (`SET plpgsql.trace = 'all'`):** Two consecutive `u1.mdb(...)` calls emitted **`103` hierarchical `[TRACE d=1..4]` notice frames** across `u1.mdb` → `u1.has_license` (parameterized cursor) → `INSERT INTO dboptions` → `EXCEPTION WHEN unique_violation` → `UPDATE dboptions` → `BEFORE UPDATE TRIGGER mdb_trigger` (`mdb_ftrigger()`) → `u1.add_alert` → `u1.gc('Debug Mode', 0)` (`EXECUTE DYNAMIC`) → `u1.id_to_user` → `INSERT INTO alerts` → `RETURN NEW`. See [`pg18-plpgsql-enterprise-proof-5.3.md`](../compatibility/pg18-plpgsql-enterprise-proof-5.3.md).
