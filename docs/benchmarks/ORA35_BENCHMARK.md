# HeliosDB-Nano vs Oracle 26ai Free & PostgreSQL 18.4 (`ora35` Historical Comparison)

> **Historical Scope & Deployment Disclosure:** This report publishes the **2026-06-13 (`v3.57.0`)** `ora35_benchmark` and companion `pg35_benchmark` runs against **Oracle AI Database 26ai Free (`Release 23.26.2.0.0`)** and **PostgreSQL 18.4**. Just like [`PG35_BENCHMARK.md`](PG35_BENCHMARK.md), `ora35_benchmark` executes **HeliosDB-Nano in embedded in-memory mode** directly inside the test process against **Docker-hosted TCP servers** (`127.0.0.1:21521/FREEPDB1` for Oracle 26ai, `127.0.0.1:25433` for PostgreSQL 18.4), so raw ratios reflect both engine execution and the embedded-vs-networked-server deployment difference. For current `v5.x` wire-to-wire TCP benchmarks under matched `Commit-Sync ON` durability, see [`RELEASE_5_2_0.md`](RELEASE_5_2_0.md), [`RELEASE_5_1_0.md`](RELEASE_5_1_0.md), and [`RELEASE_5_0_0.md`](RELEASE_5_0_0.md).

---

## Scoreboard Summary (`v3.57.0`, `2026-06-13`)

| Comparison | Nano Wins | Opponent Wins | Ties | N/A | Win Rate (Comparable) |
|---|---:|---:|---:|---:|---:|
| **Nano vs. Oracle AI Database 26ai Free** | **34** | `0` | `0` | `1` | **34 / 34 (`100.0%`)** *(`34 / 35 = 97.1%` overall)* |
| **Nano vs. PostgreSQL 18.4** *(paired control)* | **33** | `0` | `2` | `0` | **33 / 35 (`94.3%`)** *(ties: `4-table JOIN`, `ORDER+LIMIT`)* |

- **Why `Prepared stmts` (#34) is `N/A` on Oracle:** SQL-level `PREPARE` / `EXECUTE` / `DEALLOCATE` syntax is PostgreSQL-specific; Oracle driver-side statement caching is not the same operation, so `ora35_benchmark` marks category #34 `N/A` rather than reporting an incomparable figure.
- **Inputs & Dataset:** HeliosDB-Nano `v3.57.0` (`20` timed iterations per category; `200` customers, `50` products, `500` orders, `1,000` order items, `20` categories) vs. `container-registry.oracle.com/database/free:latest` (`Oracle AI Database 26ai Free Release 23.26.2.0.0`) and `postgres:18.4-bookworm`.
- **Note on Paired Measurements:** The Oracle and PostgreSQL runs were executed as separate paired runs on the same `v3.57.0` tree; both Nano columns are preserved below (`Nano µs (Oracle run)` and `Nano µs (PG control)`), normalized from raw logs (`ms × 1,000 → µs`).

---

## All 35 Categories (Normalized Latency in `µs` — Lower Is Better)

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

---

## Harnesses, Raw Artifacts & How to Reproduce

- **Test harnesses:** [`tests/ora35_benchmark.rs`](../../tests/ora35_benchmark.rs), [`tests/support/ora35_client.py`](../../tests/support/ora35_client.py) (`python-oracledb` thin mode; no Instant Client required), [`tests/pg35_benchmark.rs`](../../tests/pg35_benchmark.rs)
- **Saved raw logs & reports (`v3.57.0`):**
  - [`perf/v357_vs_oracle/REPORT.md`](../../perf/v357_vs_oracle/REPORT.md) (`ora35_full_iters20_20260613T120857Z.log`)
  - [`perf/v357_vs_postgresql_oracle/REPORT.md`](../../perf/v357_vs_postgresql_oracle/REPORT.md)
  - [`perf/v357_vs_postgresql/REPORT.md`](../../perf/v357_vs_postgresql/REPORT.md) (`pg35_18_4_opusfix_r2_accepted_v357.log`)

From the repository root:

```bash
# 1. Start Oracle 26ai Free and wait until healthy
docker run -d --name ora26ai_bench_nano \
  -e ORACLE_PWD=oracle \
  -p 21521:1521 \
  container-registry.oracle.com/database/free:latest
docker inspect --format '{{.State.Health.Status}}' ora26ai_bench_nano

# 2. Run ora35_benchmark against Oracle 26ai Free
cargo test --release --test ora35_benchmark --no-run
ORA35_ITERS=20 \
ORA35_DSN=127.0.0.1:21521/FREEPDB1 \
ORA35_USER=system \
ORA35_PASSWORD=oracle \
cargo test --release --test ora35_benchmark -- --nocapture --ignored
```
