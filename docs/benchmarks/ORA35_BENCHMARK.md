# HeliosDB-Nano vs. Oracle AI Database 26ai Free & PostgreSQL 18.4 (`ora35` Wire-to-Wire Benchmark)

> **Apples-to-Apples Wire-to-Wire Methodology:** Unlike historical embedded baselines (preserved in [Appendix A](#appendix-a-historical-v3570-embedded-mode-baseline-2026-06-13)), the primary `v5.3` (`dev/5.3`) and `v5.2.1` benchmarks below execute **every engine as an isolated standalone TCP server process**, driven over the wire by the exact same `tests/ora35_benchmark.rs` harness (`tokio-postgres` Extended/Simple Query on loopback TCP `127.0.0.1` vs. `python-oracledb` thin mode to `Oracle AI Database 26ai Free Release 23.26.2.0.0` on `127.0.0.1:21521/FREEPDB1`).
> Both **HeliosDB-Nano** (`durable_commit = on`, `result_cache = off`) and **PostgreSQL 18.4** (`fsync = on`, `synchronous_commit = on`) run with strict per-commit disk durability enabled and wire result caching disabled.

---

## 1. Wire-to-Wire Scoreboard Summary (`ORA35_ITERS = 20`)

`dev/5.3` and `v5.2.1` `sync_on` arms ran `2` alternating fresh-cluster rounds (reporting per-category medians; `Oracle 26ai` reports the 6-run median); `dev/5.3 --profile fast` (`durable_commit = off`, `result_cache = off`) and paired `PostgreSQL 18.4` (`synchronous_commit = on`, `fsync = on`) ran `1` isolated round under the same harness (`200` customers, `50` products, `500` orders, `1,000` order items, `20` categories).

| Engine / Wire Mode (All Over TCP) | Wins vs. Oracle (`±5%` band) | Ties | Losses | N/A | 34-Cat Geomean (`µs`) | Geomean vs. Oracle 26ai | 35-Cat Geomean (`µs`) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Nano `dev/5.3` (`durable_commit = on`, `result_cache = off`)** | **24** | `1` | `9` | `1` | **`1,952.57 µs`** | **`1.97×` faster** | **`1,814.24 µs`** |
| **Nano `v5.2.1` (`durable_commit = on`, `result_cache = off`)** | **28** | `2` | `4` | `1` | **`1,803.66 µs`** | **`2.13×` faster** | **`1,685.46 µs`** |
| **Nano `dev/5.3 --profile fast` (`durable_commit = off`, `result_cache = off`)** | **26** | `4` | `4` | `1` | **`376.30 µs`** | **`10.22×` faster** | **`367.17 µs`** |
| **PostgreSQL 18.4 (`fsync = on`, `synchronous_commit = on`)** *(wire control)* | **20** | `5` | `9` | `1` | `2,285.80 µs` | `1.68×` faster | `2,164.78 µs` |
| **Oracle AI Database 26ai Free** (`Release 23.26.2.0.0`, Docker TCP) | — | — | — | — | `3,847.61 µs` | `1.00×` | — |

- **Why `Prepared stmts` (#34) is `N/A` on Oracle:** SQL-level `PREPARE` / `EXECUTE` / `DEALLOCATE` syntax is PostgreSQL-specific; `python-oracledb` uses driver-side statement caching rather than SQL `PREPARE`, so `ora35_benchmark` marks category #34 `N/A` on Oracle (`34` comparable categories).
- **Nano `dev/5.3` (`durable_commit = on`) vs. PostgreSQL 18.4 (`synchronous_commit = on`) in the same wire harness:** `dev/5.3` is **faster than PostgreSQL 18.4 in `25 / 35` categories** (`1.17×` faster 34-cat geomean; `1.19×` 35-cat geomean), leading across `13 / 14` DDL+DML write operations plus `Point lookup` (`2.53×`), `Aggregation` (`1.65×`), `INNER JOIN` (`2.29×`), `LEFT JOIN` (`2.48×`), `4-table JOIN` (`3.25×`), `Scalar subquery` (`1.14×`), `CTE` (`1.63×`), `Recursive CTE` (`2.14×`), `Prepared stmts` (`2.28×`), and `SET/SHOW/RESET` (`1.78×`).
- **Reading `dev/5.3` vs. `v5.2.1` on uncached single-client (`c=1`) 20-iter wire micro-queries:** Under `durable_commit = on`, `dev/5.3` beats `v5.2.1` on `INSERT single` (`10.34 vs. 10.86 ms`), `INSERT multi-row` (`9.68 vs. 13.07 ms`, `-25.9%`), `INSERT..SELECT` (`9.09 vs. 10.60 ms`), `UPSERT` (`10.20 vs. 11.60 ms`), `Transaction ctl` (`11.24 vs. 11.43 ms`), and `Prepared stmts` (`149 vs. 168 µs`). On uncached 200-row literal scans (`DISTINCT`, `LIKE/BETWEEN/IN`, `String ops`, `UNION`) and 20-iter DDL, Wave 1–6 PG 18 catalog/frontend checks add `~30–130 µs` on cold literal SQL (`1.08×` 34-cat geomean vs. `v5.2.1`), while on multi-client durable `pgbench` and 200K analytics `dev/5.3` leads `v5.2.1` by `2.28×–24.4×` ([`RELEASE_5_3_0.md`](RELEASE_5_3_0.md)).

---

## 2. All 35 Categories — Wire-to-Wire TCP Latencies (Lower Is Better)

| # | Category | `dev/5.3` `sync_on` | `v5.2.1` `sync_on` | `dev/5.3` `--profile fast` | PG 18.4 `sync_on` | Oracle 26ai | `dev/5.3` vs. Oracle | `dev/5.3` vs. PG 18.4 | `dev/5.3` / `v5.2.1` |
|---:|---|---:|---:|---:|---:|---:|---|---|---|
| 1 | `CREATE TABLE` | `22.67 ms` | `21.17 ms` | `563 µs` | `28.06 ms` | `230.49 ms` | **Nano `10.17×`** | **`1.24×`** | `1.07×` |
| 2 | `CREATE INDEX` | `25.95 ms` | `22.91 ms` | `677 µs` | `35.25 ms` | `155.65 ms` | **Nano `6.00×`** | **`1.36×`** | `1.13×` |
| 3 | `ALTER TABLE` | `23.84 ms` | `23.29 ms` | `638 µs` | `27.14 ms` | `62.01 ms` | **Nano `2.60×`** | **`1.14×`** | `1.02×` |
| 4 | `DROP TABLE` | `12.68 ms` | `11.72 ms` | `342 µs` | `12.70 ms` | `109.23 ms` | **Nano `8.61×`** | **`1.00×`** | `1.08×` |
| 5 | `CREATE/DROP VIEW` | `24.15 ms` | `22.72 ms` | `488 µs` | `23.66 ms` | `61.82 ms` | **Nano `2.56×`** | `1.02×` *(PG)* | `1.06×` |
| 6 | `REFRESH MATVIEW` | `12.46 ms` | `11.67 ms` | `429 µs` | `17.49 ms` | `58.16 ms` | **Nano `4.67×`** | **`1.40×`** | `1.07×` |
| 7 | `TRUNCATE` | `68.00 ms` | `59.65 ms` | `1.38 ms` | `79.82 ms` | `77.74 ms` | **Nano `1.14×`** | **`1.17×`** | `1.14×` |
| 8 | `INSERT single` | `10.34 ms` | `10.86 ms` | `219 µs` | `14.36 ms` | `14.27 ms` | **Nano `1.38×`** | **`1.39×`** | `0.95×` |
| 9 | `INSERT multi-row` | `9.68 ms` | `13.07 ms` | `374 µs` | `14.85 ms` | `21.06 ms` | **Nano `2.18×`** | **`1.53×`** | `0.74×` |
| 10 | `INSERT..SELECT` | `9.09 ms` | `10.60 ms` | `365 µs` | `10.33 ms` | `28.37 ms` | **Nano `3.12×`** | **`1.14×`** | `0.86×` |
| 11 | `UPDATE point` | `12.68 ms` | `11.73 ms` | `214 µs` | `12.88 ms` | `14.89 ms` | **Nano `1.17×`** | **`1.02×`** | `1.08×` |
| 12 | `DELETE point` | `11.71 ms` | `11.43 ms` | `229 µs` | `16.38 ms` | `14.69 ms` | **Nano `1.25×`** | **`1.40×`** | `1.02×` |
| 13 | `UPSERT` | `10.20 ms` | `11.60 ms` | `274 µs` | `12.06 ms` | `16.45 ms` | **Nano `1.61×`** | **`1.18×`** | `0.88×` |
| 14 | `UPDATE+subquery` | `12.73 ms` | `10.70 ms` | `426 µs` | `16.39 ms` | `15.14 ms` | **Nano `1.19×`** | **`1.29×`** | `1.19×` |
| 15 | `Point lookup` | `140 µs` | `135 µs` | `118 µs` | `353 µs` | `1.08 ms` | **Nano `7.73×`** | **`2.53×`** | `1.04×` |
| 16 | `Full scan+filter` | `427 µs` | `382 µs` | `411 µs` | `439 µs` | `420 µs` | ~tie (`1.02×`) | **`1.03×`** | `1.12×` |
| 17 | `Aggregation` | `275 µs` | `237 µs` | `276 µs` | `454 µs` | `362 µs` | **Nano `1.32×`** | **`1.65×`** | `1.16×` |
| 18 | `INNER JOIN` | `189 µs` | `166 µs` | `174 µs` | `435 µs` | `1.57 ms` | **Nano `8.27×`** | **`2.29×`** | `1.14×` |
| 19 | `LEFT JOIN` | `168 µs` | `141 µs` | `147 µs` | `416 µs` | `2.23 ms` | **Nano `13.28×`** | **`2.48×`** | `1.19×` |
| 20 | `4-table JOIN` | `253 µs` | `226 µs` | `241 µs` | `823 µs` | `3.98 ms` | **Nano `15.71×`** | **`3.25×`** | `1.12×` |
| 21 | `Scalar subquery` | `435 µs` | `371 µs` | `447 µs` | `498 µs` | `345 µs` | Oracle `1.26×` | **`1.14×`** | `1.17×` |
| 22 | `EXISTS subquery` | `776 µs` | `756 µs` | `726 µs` | `534 µs` | `377 µs` | Oracle `2.06×` | `1.45×` *(PG)* | `1.03×` |
| 23 | `IN subquery` | `2.73 ms` | `2.52 ms` | `2.70 ms` | `511 µs` | `498 µs` | Oracle `5.48×` | `5.34×` *(PG)* | `1.08×` |
| 24 | `CTE` | `481 µs` | `452 µs` | `437 µs` | `784 µs` | `822 µs` | **Nano `1.71×`** | **`1.63×`** | `1.06×` |
| 25 | `Recursive CTE` | `221 µs` | `215 µs` | `255 µs` | `471 µs` | `327 µs` | **Nano `1.48×`** | **`2.14×`** | `1.03×` |
| 26 | `Window funcs` | `937 µs` | `917 µs` | `939 µs` | `561 µs` | `530 µs` | Oracle `1.77×` | `1.67×` *(PG)* | `1.02×` |
| 27 | `UNION` | `480 µs` | `359 µs` | `371 µs` | `482 µs` | `373 µs` | Oracle `1.29×` | **`1.00×`** | `1.34×` |
| 28 | `DISTINCT` | `370 µs` | `271 µs` | `291 µs` | `304 µs` | `320 µs` | Oracle `1.16×` | `1.22×` *(PG)* | `1.37×` |
| 29 | `ORDER+LIMIT` | `527 µs` | `467 µs` | `497 µs` | `369 µs` | `2.09 ms` | **Nano `3.98×`** | `1.43×` *(PG)* | `1.13×` |
| 30 | `CASE expr` | `393 µs` | `347 µs` | `359 µs` | `329 µs` | `348 µs` | Oracle `1.13×` | `1.20×` *(PG)* | `1.13×` |
| 31 | `LIKE/BETWEEN/IN` | `387 µs` | `299 µs` | `314 µs` | `372 µs` | `354 µs` | Oracle `1.09×` | `1.04×` *(PG)* | `1.29×` |
| 32 | `String ops` | `436 µs` | `346 µs` | `375 µs` | `341 µs` | `374 µs` | Oracle `1.16×` | `1.28×` *(PG)* | `1.26×` |
| 33 | `Transaction ctl` | `11.24 ms` | `11.43 ms` | `428 µs` | `9.35 ms` | `14.06 ms` | **Nano `1.25×`** | `1.20×` *(PG)* | `0.98×` |
| 34 | `Prepared stmts` | `149 µs` | `168 µs` | `159 µs` | `341 µs` | `N/A` | N/A | **`2.28×`** | `0.89×` |
| 35 | `SET/SHOW/RESET` | `141 µs` | `130 µs` | `122 µs` | `251 µs` | `731 µs` | **Nano `5.20×`** | **`1.78×`** | `1.08×` |

---

## 3. Harnesses & Wire-to-Wire Reproduction Commands

- **Harness & helper:** [`tests/ora35_benchmark.rs`](../../tests/ora35_benchmark.rs), [`tests/support/ora35_client.py`](../../tests/support/ora35_client.py) (`python-oracledb` thin mode; no Instant Client required).

```bash
# 1. Start Oracle 26ai Free and wait until healthy
docker run -d --name ora26ai_bench_nano --cpus=6 --memory=8g \
  -e ORACLE_PWD=oracle -p 127.0.0.1:21521:1521 \
  container-registry.oracle.com/database/free:latest
docker inspect --format '{{.State.Health.Status}}' ora26ai_bench_nano

# 2. Start HeliosDB-Nano as a standalone TCP server (durable_commit=on, result_cache=off)
cargo build --release --locked --bin heliosdb-nano
./target/release/heliosdb-nano start \
  --data-dir /tmp/ora35_nano_data --listen 127.0.0.1 --port 25439 &

# 3. Run wire-to-wire ora35_benchmark against both TCP servers
ORA35_ITERS=20 \
ORA35_DSN=127.0.0.1:21521/FREEPDB1 \
ORA35_USER=system \
ORA35_PASSWORD=oracle \
ORA35_NANO_CONNSTR='host=127.0.0.1 port=25439 user=postgres dbname=postgres' \
ORA35_NANO_LABEL='HeliosDB-Nano v5.3 (PG-Wire TCP, durable_commit=on)' \
cargo test --release --test ora35_benchmark -- --nocapture --ignored
```

---

## Appendix A: Historical `v3.57.0` Embedded-Mode Baseline (`2026-06-13`)

> **Note:** The historical `2026-06-13` (`v3.57.0`) run executed HeliosDB-Nano **in-process / in-memory** against Docker TCP Oracle 26ai (`127.0.0.1:21521/FREEPDB1`) and PostgreSQL 18.4 (`127.0.0.1:25433`). From `v5.3` onward, wire-to-wire TCP (§1–2 above) is the canonical `ora35` methodology so both engines include network round-trip and durability serialization. Raw historical logs: [`perf/v357_vs_oracle/REPORT.md`](../../perf/v357_vs_oracle/REPORT.md), [`perf/v357_vs_postgresql_oracle/REPORT.md`](../../perf/v357_vs_postgresql_oracle/REPORT.md), [`perf/v357_vs_postgresql/REPORT.md`](../../perf/v357_vs_postgresql/REPORT.md).

| # | Category | Nano `µs` *(Oracle run)* | Oracle 26ai `µs` | Nano vs. Oracle | Nano `µs` *(PG control)* | PostgreSQL 18.4 `µs` | Nano vs. PG |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | `CREATE TABLE` | `144` | `202,170` | **Nano `1,405.86×`** | `147` | `14,450` | **Nano `98.34×`** |
| 2 | `CREATE INDEX` | `399` | `130,750` | **Nano `327.69×`** | `277` | `13,750` | **Nano `49.71×`** |
| 3 | `ALTER TABLE` | `625` | `59,810` | **Nano `95.68×`** | `615` | `14,850` | **Nano `24.13×`** |
| 4 | `DROP TABLE` | `58.3` | `91,880` | **Nano `1,576.40×`** | `59.0` | `10,910` | **Nano `184.88×`** |
| 5 | `CREATE/DROP VIEW` | `210` | `53,470` | **Nano `254.45×`** | `213` | `21,420` | **Nano `100.60×`** |
| 6 | `REFRESH MATVIEW` | `295` | `50,610` | **Nano `171.37×`** | `291` | `8,230` | **Nano `28.31×`** |
| 7 | `TRUNCATE` | `107` | `79,420` | **Nano `741.11×`** | `105` | `55,500` | **Nano `526.35×`** |
| 8 | `INSERT single` | `7.70` | `15,850` | **Nano `2,058.98×`** | `6.99` | `6,740` | **Nano `965.17×`** |
| 9 | `INSERT multi-row` | `134` | `18,420` | **Nano `137.67×`** | `156` | `6,840` | **Nano `43.98×`** |
| 10 | `INSERT..SELECT` | `405` | `28,100` | **Nano `69.33×`** | `372` | `5,350` | **Nano `14.38×`** |
| 11 | `UPDATE point` | `25.5` | `16,650` | **Nano `654.17×`** | `22.2` | `6,350` | **Nano `286.81×`** |
| 12 | `DELETE point` | `3.91` | `14,670` | **Nano `3,748.18×`** | `3.94` | `5,350` | **Nano `1,358.43×`** |
| 13 | `UPSERT` | `95.4` | `16,560` | **Nano `173.52×`** | `90.9` | `14,320` | **Nano `157.55×`** |
| 14 | `UPDATE+subquery` | `218` | `18,070` | **Nano `82.88×`** | `192` | `5,860` | **Nano `30.50×`** |
| 15 | `Point lookup` | `4.25` | `1,240` | **Nano `292.21×`** | `4.18` | `282` | **Nano `67.48×`** |
| 16 | `Full scan+filter` | `25.6` | `390` | **Nano `15.24×`** | `31.6` | `358` | **Nano `11.32×`** |
| 17 | `Aggregation` | `0.64` | `330` | **Nano `514.46×`** | `0.79` | `344` | **Nano `438.45×`** |
| 18 | `INNER JOIN` | `284` | `1,330` | **Nano `4.66×`** | `270` | `321` | **Nano `1.19×`** |
| 19 | `LEFT JOIN` | `267` | `2,310` | **Nano `8.67×`** | `261` | `332` | **Nano `1.27×`** |
| 20 | `4-table JOIN` | `836` | `3,400` | **Nano `4.06×`** | `593` | `588` | ~tie `1.01×` |
| 21 | `Scalar subquery` | `2.14` | `333` | **Nano `155.47×`** | `2.19` | `414` | **Nano `189.37×`** |
| 22 | `EXISTS subquery` | `0.34` | `355` | **Nano `1,034.39×`** | `0.30` | `511` | **Nano `1,687.02×`** |
| 23 | `IN subquery` | `5.90` | `585` | **Nano `99.15×`** | `5.34` | `432` | **Nano `80.88×`** |
| 24 | `CTE` | `24.9` | `948` | **Nano `38.12×`** | `25.6` | `594` | **Nano `23.21×`** |
| 25 | `Recursive CTE` | `2.67` | `338` | **Nano `126.77×`** | `2.61` | `444` | **Nano `170.15×`** |
| 26 | `Window funcs` | `22.5` | `457` | **Nano `20.31×`** | `22.7` | `593` | **Nano `26.11×`** |
| 27 | `UNION` | `8.69` | `320` | **Nano `36.81×`** | `9.46` | `419` | **Nano `44.29×`** |
| 28 | `DISTINCT` | `0.59` | `281` | **Nano `473.85×`** | `0.60` | `326` | **Nano `540.39×`** |
| 29 | `ORDER+LIMIT` | `379` | `1,940` | **Nano `5.11×`** | `393` | `404` | ~tie `1.03×` |
| 30 | `CASE expr` | `17.0` | `328` | **Nano `19.32×`** | `17.7` | `383` | **Nano `21.60×`** |
| 31 | `LIKE/BETWEEN/IN` | `12.1` | `323` | **Nano `26.66×`** | `11.9` | `377` | **Nano `31.79×`** |
| 32 | `String ops` | `13.9` | `366` | **Nano `26.40×`** | `13.9` | `368` | **Nano `26.44×`** |
| 33 | `Transaction ctl` | `0.41` | `13,320` | **Nano `32,340.04×`** | `0.40` | `7,490` | **Nano `18,869.83×`** |
| 34 | `Prepared stmts` | `642` | `N/A` | `N/A` | `649` | `686` | **Nano `1.06×`** |
| 35 | `SET/SHOW/RESET` | `5.89` | `658` | **Nano `111.76×`** | `7.17` | `609` | **Nano `84.82×`** |
