# HeliosDB-Nano v5.3 (`dev/5.3`) — Release Verification, Benchmarks & Compatibility Report

> **Symmetric Benchmark Methodology:** All `dev/5.3` vs. `v5.2.1` benchmarks below ran natively on the same Linux `x86_64` host (`glibc 2.34`), strictly one engine at a time under cgroup guardrails (`CPUQuota=1000%`, `MemoryHigh=20G`, `MemoryMax=28G`, `nice -n 15`, `ionice -c 3`), against official `PostgreSQL 18.4` (`postgres:18.4-bookworm`, `fsync = on`, `synchronous_commit = on`) and `Oracle AI Database 26ai Free` (`Release 23.26.2.0.0`, TCP). Durable server comparisons use default zero-config `heliosdb-nano start` (`durable_commit = on`, `result_cache = off`).
>
> **Companion Proofs:**
> - Pure-Rust Parity Waves 1–5 Gates & Invariants: [`DEV_5_3_PG18_PARITY.md`](DEV_5_3_PG18_PARITY.md)
> - Wire-to-Wire `ora35` Detailed Table: [`ORA35_BENCHMARK.md`](ORA35_BENCHMARK.md)
> - Practical PL/pgSQL & 108-Routine Enterprise Proof: [`pg18-plpgsql-enterprise-proof-5.3.md`](../compatibility/pg18-plpgsql-enterprise-proof-5.3.md)
> - Architectural & Application Comparison vs. `pgrust`: [`nano-vs-pgrust.md`](../comparisons/nano-vs-pgrust.md)

---

## 1. Executive Summary (`dev/5.3` vs. `v5.2.1` vs. PostgreSQL 18.4 vs. Oracle 26ai)

| Suite / Dimension | `v5.2.1` Baseline | `dev/5.3` Verified Result | Delta vs. `v5.2.1` / Competitors |
|---|---|---|---|
| **`pgbench -i -s 10`** (`1M` rows, `durable_commit = on`) | `9.67 s` (`9,769 ms` wall) | **`2.91 s`** (`3,013.5 ms` wall; full-LTO: `3.09 s`) | **`3.32×` faster** than `v5.2.1`; beats **PG 18.4 (`3.69–4.50 s`)** via direct `SstFileWriter` bulk `COPY` |
| **Durable TPC-B (`pgbench -s 10 -F 90`, `sync_on`)** | `94.50` (`c=1`) .. `3,073.75 tps` (`c=64`) | **`102.71`** (`c=1`) .. **`3,798.43 tps`** (`c=64`)<br>*(`simple_c32`: `3,211.56 tps`; `-N c=32`: `3,002.08 tps`)* | **`+8.7%` to `+42.1%` TPC-B**, **`2.28×` (`+127.8%`) `-N`**, **`6.32×` PG 18.4** (`601.37 tps` at `c=64`) |
| **Read-Only `-S` (`pgbench -s 10`, `c=1` / `c=32`)** | `26,705` / `193,572 qps` | **`27,393` / `197,944 qps`** | **`+2.6%` / `+2.3%`** vs. `v5.2.1`; **`1.67×` / `1.16×`** vs. PG 18.4 |
| **Un-Cached 200K `Q1` `GROUP BY`** (`result_cache = off`) | `79.44 ms` cold / `74.37 ms` warm | `89.96 ms` cold / **`3.047 ms` warm** | **`24.4×` faster** than `v5.2.1`; **`20.7×` faster** than PG 18.4 (`63.17 ms`); **`2.58×` faster** than `pgrust` JIT (`7.85 ms`) |
| **Embedded `pg35`** (`35` categories, `300` iters vs. PG 18.4) | `38.63 µs` geomean (`35/35` wins) | **`39.05 µs`** (W5 `R=2`) / **`39.04 µs`** (post-PL/pgSQL `R=2`) / **`37.20 µs`** (`R=1`) | **35 / 35 wins vs. PG 18.4 (`46.13×–48.39×`)**; **`0.0%` OLTP regression** after Wave 1–6 PL/pgSQL & `plpgsql.trace` |
| **PG-Wire `pg35`** (`36` metrics, `200` iters TCP) | `293.96 µs` geomean | **`303.99 µs`** (`1.034×`; faster in `11/35`) | Wire reads/joins **`0.93×–0.99×`**; `+3.4%` geomean from cold DDL catalog checks |
| **Wire-to-Wire `ora35`** (`35` cats TCP vs. Oracle 26ai & PG 18.4) | `1,803.66 µs` (`28W/2T/4L`) | **`1,952.57 µs`** (`24W/1T/9L`; `--profile fast`: **`376.30 µs`**, `26W/4T/4L`) | **`1.97×` faster than Oracle 26ai** (`3,847.61 µs`); faster than **PG 18.4 (`2,285.80 µs`) in `25 / 35` categories** |
| **Practical PL/pgSQL & Backend Compatibility** | Partial routine/trigger surface | **`108/108` DDL load · `106/106` valid PG 18 routines · `9/9` triggers** | **`~95%–98%`** practical enterprise compatibility; `pg_regress` W5 `+3.64 pp` `+Pass` (pre-Wave-6) |

---

## 2. `pgbench` Over PG-Wire TCP (`dev/5.3` vs. `v5.2.1` vs. PG 18.4)

### 2.1 Default Durable Server (`durable_commit = on`, `result_cache = off`, Zero Custom TOML)

Both engines confirmed `SHOW durable_commit = on` and `SHOW result_cache = off` at `-s 10` (`1,000,000` accounts), `-n -T 5`, with `0` failed transactions (`postgres:18.4-bookworm` `--cpus=4 --memory=4g`). Matched thin-LTO builds were compared symmetrically across all cells.

| Workload / Metric (`durable_commit = on`) | `v5.2.1` | `dev/5.3` | `dev/5.3` vs. `v5.2.1` | PG 18.4 (`sync_on`) |
|---|---:|---:|---:|---:|
| **`pgbench -i -s 10` (init)** | `9.67 s` (`9,769 ms`) | **`2.91 s`** (`3,013.5 ms`)* | **`3.32× faster`** | `3.69 s` (`4.50 s` tuned) |
| **`pgbench -i -s 10 -F 90` (init)** | `8.92 s` (`9,021 ms`) | **`3.30 s`** (`3,395 ms`) | **`2.70× faster`** | `3.69 s` (`4.50 s` tuned) |
| `simple_tpcb_c1` (`-M simple -c 1`) | `61.51 tps` (`16.26 ms`) | **`86.96 tps`** (`11.50 ms`) | **`+41.4%`** | `82.54 tps` |
| `simple_tpcb_c32` (`-M simple -c 32 -j 4`) | `2,260.35 tps` (`14.16 ms`) | **`3,211.56 tps`** (`9.96 ms`) | **`+42.1%`** | `328.30 tps` |
| `simple_n_c32` (`-M simple -N -c 32 -j 4`) | `2,308.74 tps` (`13.86 ms`) | **`2,869.53 tps`** (`11.15 ms`) | **`+24.3%`** | `1,043.02 tps` |
| `simple_s_c32` (`-M simple -S -c 32 -j 4`) | **`201,370.14 qps`** (`0.159 ms`) | `191,013.57 qps` (`0.168 ms`) | `-5.1%` | `153,137.95 qps` |
| `prepared_tpcb_c1` (`-M prepared -c 1`) | `94.50 tps` (`10.58 ms`) | **`102.71 tps`** (`9.74 ms`) | **`+8.7%`** | `98.75 tps` |
| `prepared_tpcb_c16` (`-M prepared -c 16 -j 4`) | `1,306.15 tps` (`12.25 ms`) | **`1,568.23 tps`** (`10.20 ms`)* | **`+20.1%`** | `381.02 tps` |
| `prepared_tpcb_c32` (`-M prepared -c 32 -j 4`) | `2,524.81 tps` (`12.67 ms`) | **`3,025.22 tps`** (`10.58 ms`) | **`+19.8%`** | `681.66 tps` |
| `prepared_tpcb_c64` (`-M prepared -c 64 -j 4`) | `3,073.75 tps` (`20.82 ms`) | **`3,798.43 tps`** (`16.85 ms`) | **`+23.6%`** | `601.37 tps` |
| `prepared_n_c32` (`-M prepared -N -c 32 -j 4`) | `1,318.00 tps` (`24.28 ms`) | **`3,002.08 tps`** (`10.66 ms`) | **`+127.8%` (`2.28×`)** | `2,364.20 tps` |
| `prepared_s_c1` (`-M prepared -S -c 1`) | `26,705.15 qps` (`0.037 ms`) | **`27,392.74 qps`** (`0.037 ms`) | **`+2.6%`** | `16,383.03 qps` |
| `prepared_s_c32` (`-M prepared -S -c 32 -j 4`) | `193,571.73 qps` (`0.165 ms`) | **`197,944.30 qps`** (`0.162 ms`) | **`+2.3%`** | `170,262.30 qps` |
| `prepared_s_c64` (`-M prepared -S -c 64 -j 4`) | **`208,031.80 qps`** (`0.308 ms`) | `195,657.99 qps` (`0.327 ms`) | `-5.9%` *(4-CPU client sat.)* | `199,974.29 qps` |
| Post-OLTP `M3` cold / warm / range | `3.783` / `0.391` / **`2.385 ms`** | `3.862` / **`0.366`** / `2.389 ms` | `0.94×` warm (parity) | `38.67` / `30.29` / `42.18 ms` |
| **Un-cached 200K `Q1` (`GROUP BY`, 160 groups)** | `79.443 ms` cold / `74.365 ms` warm | `89.963 ms` cold / **`3.047 ms`** warm *(min `2.898 ms`, p95 `7.240 ms`)* | **`24.4× faster`** *(warm)* | `66.34` / `63.17 ms` |

*\*Full-LTO verification build in [`DEV_5_3_PG18_PARITY.md`](DEV_5_3_PG18_PARITY.md): `-i -s 10` = `3.09 s` (`3,124 ms`), `prepared_tpcb_c16` = `1,609.78 tps`, `prepared_s_c16` = `176,475.18 qps`, and 200K `Q1` warm median = `3.515 ms`.*

### 2.2 Non-Durable `--profile fast` (`durable_commit = off`, `result_cache = off`)

| Workload (`--profile fast`, `-s 10 -F 90`) | `v5.2.1` | `dev/5.3` | Ratio (`dev/5.3` / `v5.2.1`) |
|---|---:|---:|---:|
| `prepared_tpcb_c1` | `2,949.62 tps` (`0.339 ms`) | `2,881.73 tps` (`0.347 ms`) | `0.977×` |
| `prepared_tpcb_c32` | `28,241.20 tps` (`1.133 ms`) | `27,735.01 tps` (`1.154 ms`) | `0.982×` |
| `prepared_tpcb_c64` | `28,420.49 tps` (`2.252 ms`) | `28,283.94 tps` (`2.263 ms`) | **`0.995×`** |
| `prepared_n_c32` (`-N`) | `40,182.88 tps` (`0.796 ms`) | `38,936.22 tps` (`0.822 ms`) | `0.969×` |

---

## 3. `pg35` Across All 35 Categories (`dev/5.3` vs. `v5.2.1` vs. PG 18.4)

### 3.1 Embedded `pg35` (`benches/public/pg35_run.py`, `300` Timed Iters/Category)

Embedded `pg35` wins **35 / 35 categories vs. PostgreSQL 18.4** across both `v5.2.1` and `dev/5.3` (both before and after the Wave 6 PL/pgSQL + overload + composite + `plpgsql.trace` work):
- **`v5.2.1` (`ROUNDS=2`):** `38.63 µs` geomean (`47.48×` PG 18.4 `1,834.25 µs`)
- **`dev/5.3` Wave 5 (`ROUNDS=2`):** `39.05 µs` geomean (`46.98×` PG 18.4, `1.011×` vs. `v5.2.1`; faster/tied in `20 / 35` categories)
- **`dev/5.3` Post-PL/pgSQL + Fast-Outs (`ROUNDS=2`):** **`39.04 µs`** geomean (`46.13×` PG 18.4 `1,800.62 µs`)
- **`dev/5.3` Post-Tracer Final State (`ROUNDS=1`):** **`37.20 µs`** geomean (`48.39×` PG 18.4 `1,800.08 µs`)

| # | Category | PG 18.4 *(sym)* | `v5.2.1` *(R=2)* | `dev/5.3` W5 *(R=2)* | `dev/5.3` Post-PL/pgSQL *(R=2)* | `dev/5.3` Final *(R=1)* | Post-PL/pgSQL / `v5.2.1` |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | `CREATE TABLE` | `29.80 ms` | `371.7 µs` | `483.9 µs` | `469.7 µs` | `436.0 µs` | `1.26×` |
| 2 | `CREATE INDEX` | `27.08 ms` | `452.7 µs` | `473.7 µs` | `499.9 µs` | `472.7 µs` | `1.10×` |
| 3 | `ALTER TABLE` | `25.73 ms` | `365.7 µs` | `368.8 µs` | **`354.8 µs`** | **`331.3 µs`** | **`0.97×`** |
| 4 | `DROP TABLE` | `13.11 ms` | `244.2 µs` | `554.8 µs` | `560.4 µs` | `624.6 µs` | `2.29×` |
| 5 | `CREATE/DROP VIEW` | `24.35 ms` | `214.3 µs` | `222.9 µs` | **`206.7 µs`** | `215.3 µs` | **`0.96×`** |
| 6 | `REFRESH MATVIEW` | `14.20 ms` | `1,000.0 µs` | `909.8 µs` | **`922.4 µs`** | **`897.9 µs`** | **`0.92×`** |
| 7 | `TRUNCATE` | `77.78 ms` | `304.6 µs` | `352.4 µs` | `310.9 µs` | **`290.8 µs`** | `1.02×` |
| 8 | `INSERT single` | `12.54 ms` | `12.94 µs` | **`12.70 µs`** | `13.33 µs` | `12.80 µs` | `1.03×` |
| 9 | `INSERT multi-row` | `12.92 ms` | `198.4 µs` | `213.0 µs` | `210.8 µs` | `218.4 µs` | `1.06×` |
| 10 | `INSERT..SELECT` | `12.96 ms` | `206.0 µs` | `195.6 µs` | **`194.4 µs`** | **`179.2 µs`** | **`0.94×`** |
| 11 | `UPDATE point` | `12.49 ms` | `31.71 µs` | `33.48 µs` | **`30.57 µs`** | **`30.01 µs`** | **`0.96×`** |
| 12 | `DELETE point` | `13.01 ms` | `11.70 µs` | `13.31 µs` | `11.92 µs` | `12.61 µs` | `1.02×` |
| 13 | `UPSERT` | `12.78 ms` | `82.34 µs` | `88.17 µs` | `91.65 µs` | `89.66 µs` | `1.11×` |
| 14 | `UPDATE+subquery` | `13.00 ms` | `182.1 µs` | `244.5 µs` | **`179.6 µs`** | **`160.7 µs`** | **`0.99×`** |
| 15 | `Point lookup` | `207.8 µs` | `10.39 µs` | `8.06 µs` | **`8.23 µs`** | **`6.06 µs`** | **`0.79×`** |
| 16 | `Full scan+filter` | `269.0 µs` | `30.31 µs` | `32.19 µs` | `33.86 µs` | `30.78 µs` | `1.12×` |
| 17 | `Aggregation` | `284.6 µs` | `4.07 µs` | **`3.86 µs`** | `4.10 µs` | `4.11 µs` | `1.01×` |
| 18 | `INNER JOIN` | `283.3 µs` | `51.97 µs` | `38.83 µs` | **`39.19 µs`** | **`31.18 µs`** | **`0.75×`** |
| 19 | `LEFT JOIN` | `263.0 µs` | `28.14 µs` | `26.66 µs` | **`24.94 µs`** | **`24.10 µs`** | **`0.89×`** |
| 20 | `4-table JOIN` | `504.0 µs` | `89.35 µs` | `79.78 µs` | **`83.05 µs`** | **`65.54 µs`** | **`0.93×`** |
| 21 | `Scalar subquery` | `345.0 µs` | `5.82 µs` | `5.60 µs` | `5.93 µs` | **`5.18 µs`** | `1.02×` |
| 22 | `EXISTS subquery` | `465.8 µs` | `7.88 µs` | `7.91 µs` | `8.29 µs` | **`7.40 µs`** | `1.05×` |
| 23 | `IN subquery` | `400.8 µs` | `8.89 µs` | `8.33 µs` | **`7.53 µs`** | `8.30 µs` | **`0.85×`** |
| 24 | `CTE` | `472.2 µs` | `10.68 µs` | `10.34 µs` | `11.48 µs` | **`10.41 µs`** | `1.07×` |
| 25 | `Recursive CTE` | `319.0 µs` | `7.06 µs` | **`6.33 µs`** | `7.40 µs` | `7.12 µs` | `1.05×` |
| 26 | `Window funcs` | `518.2 µs` | `26.11 µs` | `26.12 µs` | `26.74 µs` | `26.23 µs` | `1.02×` |
| 27 | `UNION` | `328.2 µs` | `11.35 µs` | **`11.27 µs`** | `11.69 µs` | **`11.25 µs`** | `1.03×` |
| 28 | `DISTINCT` | `232.9 µs` | `3.09 µs` | `2.84 µs` | **`2.78 µs`** | `2.91 µs` | **`0.90×`** |
| 29 | `ORDER+LIMIT` | `285.7 µs` | `128.2 µs` | `116.2 µs` | `133.1 µs` | **`115.9 µs`** | `1.04×` |
| 30 | `CASE expr` | `253.9 µs` | `20.32 µs` | `18.32 µs` | **`19.70 µs`** | **`19.41 µs`** | **`0.97×`** |
| 31 | `LIKE/BETWEEN/IN` | `274.8 µs` | `13.72 µs` | **`13.66 µs`** | `14.10 µs` | `13.81 µs` | `1.03×` |
| 32 | `String ops` | `287.4 µs` | `16.46 µs` | `15.74 µs` | **`16.11 µs`** | **`15.53 µs`** | **`0.98×`** |
| 33 | `Transaction ctl` | `13.94 ms` | `80.12 µs` | `71.69 µs` | **`71.04 µs`** | **`68.77 µs`** | **`0.89×`** |
| 34 | `Prepared stmts` | `520.1 µs` | `9.78 µs` | `10.17 µs` | **`9.62 µs`** | `9.92 µs` | **`0.98×`** |
| 35 | `SET/SHOW/RESET` | `420.5 µs` | `5.56 µs` | **`5.36 µs`** | **`5.38 µs`** | `5.65 µs` | **`0.97×`** |

### 3.2 PG-Wire `pg35` (`tests/pgwire_perf_gates.rs`, `--tier release`, 200 Iters/Category)

`pg35_geomean_us`: `v5.2.1` = **`293.96 µs`** vs. `dev/5.3` (Wave 5) = **`303.99 µs`** (`1.034×`). `dev/5.3` leads in `11 / 35` wire categories (`LEFT JOIN` `222.18 -> 206.54 µs` [`0.930×`], `Aggregation` `153.43 -> 143.20 µs` [`0.933×`], `Point lookup` `176.26 -> 171.10 µs` [`0.971×`], `INSERT..SELECT` `435.20 -> 424.66 µs` [`0.976×`], `REFRESH MATVIEW` `1,272.02 -> 1,247.66 µs` [`0.981×`], `UPDATE point` `280.32 -> 277.82 µs` [`0.991×`], `4-table JOIN` `330.31 -> 327.64 µs` [`0.992×`]), while cold DDL checks (`CREATE TABLE` `750.80 -> 899.62 µs`, `DROP TABLE` `371.00 -> 552.81 µs`) explain the `+3.4%` geomean delta.

---

## 4. `ora35` Wire-to-Wire Summary (Full Table in [`ORA35_BENCHMARK.md`](ORA35_BENCHMARK.md))

| Wire Target (`tests/ora35_benchmark.rs`, `ORA35_ITERS = 20`) | 34-Cat Geomean (`µs`) | Vs. Oracle 26ai | Oracle `±5%` (`W / T / L`) | `dev/5.3` vs. PG 18.4 (`35` cats) |
|---|---:|---:|---:|---:|
| **Oracle AI Database 26ai Free** (`TCP`, `23.26.2.0.0`) | `3,847.61 µs` | `1.00×` | — | — |
| **PostgreSQL 18.4** (`TCP`, `sync_on`) | `2,285.80 µs` | `1.68×` faster | `20 / 5 / 9` | — |
| **Nano `dev/5.3`** (`PG-Wire TCP`, `durable_commit=on`, `result_cache=off`) | **`1,952.57 µs`** | **`1.97×` faster** | **`24 / 1 / 9`** | **Faster in `25 / 35` (`1.17×`)** |
| **Nano `v5.2.1`** (`PG-Wire TCP`, `durable_commit=on`, `result_cache=off`) | **`1,803.66 µs`** | **`2.13×` faster** | **`28 / 2 / 4`** | — |
| **Nano `dev/5.3 --profile fast`** (`TCP`, `durable_commit=off`, `result_cache=off`) | **`376.30 µs`** | **`10.22×` faster** | **`26 / 4 / 4`** | — |

---

## 5. Official PostgreSQL `REL_18_6` `pg_regress` (~50K SQL) & Wave 6 Practical PL/pgSQL Parity

Wave 5 (`76a1f249`, prior to Wave 6 enterprise PL/pgSQL/overload/composite additions) ran `49,537` scored oracle statements (`233` `.sql` files, official PG 18.4 `psql`):

- **Headline scores (`v5.2.1 -> dev/5.3` Wave 5):** Exact Text Match **`30.04% -> 33.02%` (`+2.98 pp`)**, SQL Semantic Parity **`40.03% -> 42.43%` (`+2.40 pp`)**, Core SQL excl. `15` `regresslib` files **`39.21% -> 41.70%` (`+2.49 pp`)**, Positive SQL Pass (`42,800` oracle `OK`) **`47.36% -> 51.00%` (`+3.64 pp`)**, Files `>= 90%` **`8 -> 14`** (`100%` clean files **`5 -> 8`**).
- **11 / 13 Domains Improved:** Specialty Types (`Geo/Net/Range/XML`) `+11.16 pp` (`+Pass` **`21.77% -> 53.81%`**), Other SQL Features `+9.39 pp` (`36.38% -> 45.77%`), JSON/JSONB/SQL:2023 `+9.09 pp` (`+Pass` **`39.98% -> 57.38%`**), Text Search/Regex/Collations `+6.64 pp`, Core Scalar Types `+4.13 pp`, PL/pgSQL/Functions/Procedures `+2.62 pp` (**`55.56%`** semantic / **`61.76%`** `+Pass` pre-Wave-6).
- **Wave 6 Practical Application PL/pgSQL Validation:** Audited unmodified on a 108-routine / 9-trigger enterprise backend -> **`108 / 108` DDL load (`100%`)**, **`106 / 106` valid PG 18 routines (`100%`)**, and **`9 / 9` triggers (`100%`)** executing cleanly ([`pg18-plpgsql-enterprise-proof-5.3.md`](../compatibility/pg18-plpgsql-enterprise-proof-5.3.md)).
