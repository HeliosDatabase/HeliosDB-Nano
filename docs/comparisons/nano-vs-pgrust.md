# HeliosDB-Nano (`v5.3.1`) vs. `pgrust` (`v0.4-beta`, Latest)

> **TL;DR:** **`pgrust` (`v0.4-beta`, `AGPL-3.0`)** is a line-by-line Rust port of PostgreSQL 18.6 achieving **`98.80%`** upstream `pg_regress` text fidelity on pure PostgreSQL syntax while remaining pre-production beta (targeting Q1 2027) at **`224.44 MiB` idle RSS** and **`~102–115 TPS`** durable write throughput. **HeliosDB-Nano `v5.3.1` (`Apache-2.0`)** delivers **`~99%` practical PostgreSQL application/ORM/PL/pgSQL compatibility** alongside **MySQL + SQLite + HTTP BaaS**, **embedded Rust crate mode**, **`312×` smaller `unsafe` surface**, **`3.9×` lower RAM**, **`30×–44.8×` higher durable OLTP write throughput**, **wire-to-wire `ora35` superiority over both Oracle 26ai (`1.97×`) and PG 18.4 (`1.17×`)**, **`2.58×` faster un-cached 200K `GROUP BY` *with* enforced `PRIMARY KEY`s**, **`0.45 ms` 5-mode CoW branching**, **AES-256-GCM/FIPS TDE**, **physical WAL standby**, and **0-RAM PQ-HNSW vectors + BM25 + Code-Graph/Graph-RAG MCP**.

---

## 1. Practical Application Compatibility (`v5.3.1` vs. `pgrust v0.4-beta`)

Raw `pg_regress` scores test PostgreSQL's internal C test harness (`CONTEXT:` stack text, `CREATE OPERATOR CLASS`, internal `"char"` / `oid` quirks), whereas **practical application compatibility** measures whether unmodified ORM apps, drivers (`psycopg2`, `sqlx`, `pgx`, JDBC, Drizzle), stored routines, and triggers run without rewrites:

| Compatibility Dimension | `pgrust v0.4-beta` (Latest) | HeliosDB-Nano `v5.3.1` | Practical Impact for Real Workloads |
|---|---|---|---|
| **Practical PG Application & Enterprise PL/pgSQL** | **`~99%` PG 18.6** | **`~99%` PG 18.4** | Verified unmodified on an enterprise 108-routine / 9-trigger backend: **`108/108` DDL load (`0` errors)**, **`108` cataloged routines**, **`9/9` triggers (`100%`)**, **`103` live `[TRACE d=...]` hierarchical notice frames**, overloading, composite types & **composite arrays** (`item_t[]`), `RETURNS SETOF`/`TABLE`, `RETURN NEXT`/`QUERY`, **`WITH`/`WITHOUT HOLD` & parameterized cursors**, **`WHERE CURRENT OF`**, **intra-`CALL`/`DO` `COMMIT`/`ROLLBACK`**, **`INSTEAD OF` view triggers**, **`REFERENCING` transition tables**, **`CONSTRAINT TRIGGER ... DEFERRABLE`**, **`EVENT TRIGGER`**, `GET STACKED DIAGNOSTICS`, and `SET plpgsql.trace` ([proof](../compatibility/pg18-plpgsql-enterprise-proof-5.3.md)) |
| **Upstream `pg_regress` (`REL_18_6`, `49,537` SQL)** | **`98.80%` semantic** (`99.12%` core, `99.94%` `+Pass`) | **`42.43%` semantic / `51.00%` `+Pass`** *(Wave 5 baseline, pre-Wave-6 & pre-`v5.3.1` PL/pgSQL)* | Nano closes functional application/PLpgSQL/trigger/cursor gaps cleanly without mimicking internal C-stack `CONTEXT:` messages ([PL/pgSQL guide](../compatibility/plpgsql.md)) |
| **PostgreSQL Extensions** | **`59` compiled contrib crates** (`pg_trgm`, `pgcrypto`, `pg_cron`, `postgres_fdw`, etc.) | **Pure-Rust built-ins (`pg18-extensions` + `geo-pure-rust`)**: `vector`, `uuid-ossp`, `pgcrypto`, `pg_trgm`, `citext`, `hstore`, `ltree`, `unaccent`, `fuzzystrmatch`, `intarray`, `postgis_core` | Zero external C libs / `.so` extension management on Nano |
| **MySQL Wire (`SQL/PSM`), SQLite & HTTP BaaS** | PostgreSQL wire only | **PG Wire + MySQL Wire (`:3306` + routines) + SQLite translator + REST/Auth/RPC/Realtime BaaS + Hrana** | Unmodified MySQL/MariaDB apps and full-stack BaaS apps run against the same ACID tables |
| **OLTP Indexes on Columnar / Hybrid Data** | **`pgrcolumnar` rejects `PRIMARY KEY` / `UNIQUE`** | **Enforces `PRIMARY KEY` / `UNIQUE` + FK constraints on all storage layouts** | `pgrust` cannot combine transactional `PRIMARY KEY` uniqueness with its `pgrcolumnar` layout; Nano keeps full OLTP integrity + SMFI |

---

## 2. Architecture, Licensing, Safety & Footprint

Measured across the `HeliosDB-Nano` repository tree (`v5.3.1`) and upstream [`pgrust v0.4-beta`](https://github.com/malisper/pgrust) (`df8a9bb4`):

| Dimension | `pgrust v0.4-beta` | HeliosDB-Nano `v5.3.1` |
|---|---|---|
| **License** | **`AGPL-3.0`** | **`Apache-2.0`** (permissive commercial / embedded use) |
| **Project Maturity** | **Pre-production Beta (`v0.4-beta`, targeting Q1 2027)** | **Production GA `v5.x` line** |
| **Rust Codebase Size** | `2,476,050` LOC across `935` crates | **`~519K` LOC (`src/`) in 1 crate** (`~4.8×` smaller) |
| **`unsafe` Footprint (`src/`)** | **`24,943` constructs** (`3,892 fn`, `660 impl`, `20,384 {}`) | **`~80` in `src/`** (**`312×` smaller**; `#![forbid(unsafe_code)]` across all `v5.3` / `v5.3.1` PG 18 parity, event-trigger & tracer modules) |
| **Cold Idle RSS** (`ps -o rss=`) | `224.44 MiB` (`2` processes) | **`57.19 MiB` (`1` process)** (`3.92×` smaller) |
| **Embedded In-Process Rust Library** | Roadmap | **Yes** (`--no-default-features --features embedded`, `35/35` `pg35` wins: `11.91 µs` INSERT, `11.34 µs` DELETE) |

---

## 3. Verified Head-to-Head Performance Highlights (`v5.3.1` & `v5.0.0` vs. `pgrust v0.4-beta`)

Cross-referencing measured `pgrust v0.4-beta` TCP runs against Nano's measured `v5.0.0` (`pgbench -s 1`), `dev/5.3` (`RELEASE_5_3_0.md` / `ORA35_BENCHMARK.md`), and `v5.3.1` (`RELEASE_5_3_1.md`):

| Workload | `pgrust v0.4-beta` | HeliosDB-Nano (`v5.0.0` / `v5.3.1`) | Outcome |
|---|---:|---:|---|
| **Durable TPC-B (`fsync=on`, `c=16..64`, `-M prepared`)** | `101.64`–`114.99 tps` (`139`–`630 ms`, `-s 1`) | **`4,555.53 tps`** (`14.05 ms`, `v5.0.0 -s 1 c=64`)<br>**`2,525–3,798 tps`** (`v5.3.1` / `dev/5.3 -s 10`, `0%` errors) | **Nano `25×–44.8×` faster** (adaptive `nano-lgwr` group commit vs. `pgrust` single-flush plateau) |
| **Async TPC-B (`sync_off`, `c=64`, `-M prepared`)** | `4,459.44 tps` (`14.35 ms`, `-s 1`) | **`33,404.78 tps`** (`v5.0.0 -s 1`)<br>**`28,283.94 tps`** (`dev/5.3 --profile fast -s 10`) | **Nano `6.3×–7.5×` faster** |
| **Wire-to-Wire `ora35` (`34`/`35` SQL categories over TCP)** | — | **`1,952.57 µs`** durable geomean (`1,814.24 µs` 35-cat)<br>**`376.30 µs`** `--profile fast` | **`1.97×` faster than Oracle 26ai** (`3,847.61 µs`) & **`1.17×` faster than PG 18.4** (`2,285.80 µs`; `10.22×` Oracle on `fast`) |
| **Un-Cached 200K `Q1` `GROUP BY` (160 groups, TCP)** | `7.848 ms` warm *(Heap+PK `Gravity JIT`)* / `48.999 ms` *(`pgrcolumnar`, no PK)* | **`3.047 ms` warm** (`dev/5.3` vectorized `SmfiColumnSlabCache` **with PK**) | **Nano `2.58×` faster than `pgrust` Heap JIT** and **`16.1×` faster than `pgrcolumnar`** |
| **Zero-DDL Selective Filter (`WHERE latency_ms = 42`, unseen literals)** | `2.639 ms` (`Gravity`), `18.399 ms` (`pgrcolumnar`) | **`0.124–0.268 ms`** (`SMFI 3.0` point index) | **Nano `10×–21×` faster** with zero `CREATE INDEX` |
| **Unseen Deep Pagination (`OFFSET 199930`, 200k rows)** | `30.923 ms` (`Heap`), `58.341 ms` (`pgrcolumnar`) | **`0.284–0.310 ms`** (in-RAM `ART`) | **Nano `~100×` faster** |
| **Bulk `pgbench -i -s 10` (`durable_commit = on`)** | PG-style heap `INSERT`/`COPY` | **`2.95 s`** (`v5.3.1` via `SstFileWriter` + parallel PK) | Faster than stock PG 18.4 (`3.69–4.50 s`) |

---

## 4. Platform Capabilities Unique to HeliosDB-Nano `v5.3.1`

- **5-Mode CoW Database Branching (`0.45 ms`, `0%` main tax):** `CREATE [SOFT|HARD|EAGER|EPHEMERAL] BRANCH`, 3-way `MERGE BRANCH`, and `AS OF TIMESTAMP / TRANSACTION` (`pgrust`: roadmap).
- **Security & Cryptography:** Built-in **AES-256-GCM TDE**, optional **FIPS 140-3 (`aws-lc-rs`)**, **hybrid post-quantum TLS (`X25519MLKEM768`)**, zero-knowledge client encryption (`ZKE`), and hash-chained audit logs (`pgrust`: standard PG TLS/`pgcrypto` under `AGPL-3.0`).
- **Built-in Physical Standby HA & `16,384`-Slot Sharding:** Native WAL streaming (`SWITCHOVER TO`, `pg_promote`) + `SHARD KEY` / `SHARD REFERENCE` + [`HeliosProxy`](https://github.com/HeliosDatabase/HeliosDB-Proxy) integration.
- **Native AI & Developer Workflows:** Persistent **0 B-RAM PQ-HNSW vector search** (`32×–192×` memory savings), BM25/Hybrid-RRF RAG search, **tree-sitter Code-Graph (`ast_diff` / LSP tools across branches)**, **built-in role-governed MCP server**, and [`SET plpgsql.trace`](../compatibility/pg18-plpgsql-enterprise-proof-5.3.md).

---

## 5. Why 1:1 C-Porting Hits a Wall: The Port-Then-Diverge Paradox

At first glance, mechanically porting PostgreSQL's 2.48-million-line C codebase line by line into Rust appears to guarantee "instant PostgreSQL compatibility." In practice, that strategy runs into an architectural dead end:

1. **You inherit every legacy PostgreSQL bottleneck on day one.** Translating PostgreSQL's executor, MVCC tuple headers, vacuum lifecycle, shared-buffer locking, and single-flush WAL pipeline 1:1 into `24,943` `unsafe` Rust blocks reproduces PostgreSQL's multi-process footprint (`224 MiB` idle), `~102–115 TPS` fsync-bound write plateau, and O(N) scan/vacuum trade-offs — all under an `AGPL-3.0` codebase nearly `5×` larger than HeliosDB-Nano.
2. **The moment you innovate, you diverge anyway — keeping the worst of both worlds.** To deliver modern speedups, a 1:1 port inevitably has to diverge from upstream PostgreSQL (for example, `pgrust`'s `pgrcolumnar` layout breaks `PRIMARY KEY` / `UNIQUE` enforcement, alongside custom JIT/storage hooks and divergent catalogs). Once a project diverges from PostgreSQL's C runtime and upstream release cadence, **it forfeits effortless upstream PG compatibility and C-extension binary stability**, yet **remains structurally constrained by PostgreSQL's 30-year-old heap/WAL internals** across the rest of the engine.
3. **Why Nano decouples the compatibility seam instead.** HeliosDB-Nano takes the opposite engineering boundary: it isolates **PG 18 SQL, catalog, trigger, cursor, and PL/pgSQL compatibility** inside a pure, memory-safe Rust frontend seam (`#![forbid(unsafe_code)]`, `Apache-2.0`), completely decoupled from a **clean-slate Rust storage engine** (`nano-lgwr` adaptive group commit, zero-hook MVCC branching, in-RAM `ART`, vectorized `SMFI 3.0`, `SstFileWriter` bulk ingestion, and `0`-RAM persistent `PQ-HNSW`). The result is **`~99%` practical PostgreSQL application & enterprise PL/pgSQL compatibility** today — without inheriting PostgreSQL's throughput ceilings, safety debt, or single-protocol limits.
