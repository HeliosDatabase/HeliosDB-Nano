# HeliosDB-Nano vs. PostgreSQL 18.4 / 19.0 + `pgvector`

> **TL;DR:** Use **HeliosDB-Nano `v5.2.1`** when you want standard Postgres drivers **plus** faster high-concurrency durable OLTP (**`8.25×` tuned PG 18.4 / `14.93×` PG 19.0** at `c=128`), **`0.599 ms`** cold 1M analytics (`64.6×` PG), zero-DDL SMFI 3.0 accelerators, **`0.45 ms` zero-tax database branching**, `0 B`-RAM PQ vectors + BM25 + BaaS + MCP in one binary. Use **PostgreSQL** when you depend on `PostGIS`/C extensions, SSI `SERIALIZABLE`, transactional DDL, or maximum durable bulk `COPY` load throughput.

---

## Verified `v5.2.1` Benchmarks (Identical Durability: `Commit-Sync ON`, `result_cache = off`)

Every PG-wire benchmark below runs unmodified `pgbench` / PostgreSQL drivers against zero-config `heliosdb-nano start` (`durable_commit = on`, `result_cache = off`) and live PostgreSQL 18.4 / 19.0 ([`RELEASE_5_2_1.md`](../benchmarks/RELEASE_5_2_1.md) · [`PERFORMANCE.md`](../PERFORMANCE.md)):

| Workload | HeliosDB-Nano `v5.2.1` | PG 18.4 Tuned | PG 19.0 Tuned | Result |
|---|---:|---:|---:|---|
| **`pgbench -s 10` TPC-B (`c=32`, simple / prepared)** | **`2,937` / `2,923 tps`** | `461` / `682 tps` | `337` / `377 tps` | **Nano `6.37×` / `4.29×`** *(PG 19: `8.71×` / `7.75×`)* |
| **`pgbench -s 10` TPC-B (`c=128`, prepared)** | **`5,795 tps`** | `702 tps` | `388 tps` | **Nano `8.25×`** *(PG 19: **`14.93×`**)* |
| **`pgbench -s 10` `-S` Reads (`c=1` / `c=128`)** | **`27,142` / `333,211 qps`** | `16,383` / `191,370 qps` | `16,368` / `190,506 qps` | **Nano `1.66×` / `1.74×`** *(PG 19 leads `-S c=32` `203k vs 201k`)* |
| **`1M`-Row Cold Scan (`M3`, `de_bench_1m`)** | **`0.599 ms`** | `38.67 ms` *(norm)* | — | **Nano `64.6×`** *(warm: **`110.6×`**)* |
| **`1M`-Row PK-Range Top-K (`M5`, `c=1`)** | **`10,556–11,057 q/s`** | `517 q/s` *(norm)* | — | **Nano `20.4×–21.4×`** |
| **`1M`-Row Mixed 80/20 (`M12`) & `nextval` (`M8`, `c=32`)** | **`15,620 ops/s` / `2,559 tps`** | `5,500 ops/s` / `1,526 tps` | — | **Nano `2.84×` / `1.68×`** |
| **Wire `pg35` (`36` SQL categories)** | **`36 / 36` wins (`291.3 µs`)** | Trailed | — | **Nano `100%` wins** |
| **Embedded `pg35` (in-process vs. local TCP PG)** | **`35 / 35` wins (`11.82 µs` INSERT)** | `12.46 ms` INSERT | — | **Nano `2.3×–1,054×`** *(no socket/IPC)* |
| **`pgbench -i -s 10` durable initial load** | `8.25–8.52 s` *(`fast`: **`3.78 s`**)* | **`3.69–4.50 s`** | `5.82–6.51 s` | **PG 18.4 leads durable bulk init** |

---

## Feature & Architecture Comparison

| Capability | HeliosDB-Nano (`v5.2.1`) | PostgreSQL 18.4 / 19 + Extensions |
|---|---|---|
| **Packaging & Ops** | **Single `~71 MB` static binary / embeddable Rust crate** | Server daemon + extension installs (`pgvector`, `PostgREST`, `GoTrue`, `PgBouncer`) |
| **Durable Group Commit** | Adaptive `DirectRedoLgwr` (`"nano-lgwr"`) scales `c=1..128+`, auto-hibernates at `0%` CPU | Fixed WAL writer; plateaus `~380–702 tps` under `synchronous_commit = on` |
| **Unindexed Lookups** | **SMFI 3.0** auto-maintains Bloom/ZoneMap/Hash accelerators with zero DDL | Sequential scan until explicit `CREATE INDEX` |
| **Vectors (`HNSW` + PQ)** | **Built-in in-RAM `f32` OR `0 B`-RAM persistent PQ-HNSW** (`32×`–`192×` savings) | `pgvector` extension (index must fit in memory for peak HNSW speed) |
| **Branching & Time Travel** | **`0.45 ms` 5-mode local/server branching** (`0%` main tax) + `AS OF` SQL | PITR restore / filesystem snapshots only |
| **MySQL + HTTP BaaS + MCP** | Built-in (`:3306`, `/auth/v1`, `/rest/v1`, `/realtime/v1`, MCP) | Separate external services |
| **Extensions & Strict SQL Semantics** | Built-in SQL:2023/PG 18 surface *(Snapshot Isolation, non-transactional DDL, C collation)* | **Full PG ecosystem (`PostGIS`, `TimescaleDB`, SSI `SERIALIZABLE`, ICU locales, transactional DDL)** |

---

## Which One Should You Pick?

- **Pick HeliosDB-Nano** when you want an embeddable or single-binary Postgres-compatible engine for **high-concurrency OLTP**, **zero-DDL SMFI analytics**, **`0 B`-RAM PQ vector + BM25 search**, **`0.45 ms` agent/CI database branches**, or **multi-protocol BaaS** without operational sprawl.
- **Pick PostgreSQL 18/19** when you require **third-party C extensions (`PostGIS`, `TimescaleDB`, `pg_partman`)**, **true SSI `SERIALIZABLE` write-skew prevention**, **transactional `ALTER TABLE` rollbacks**, or massive sustained **bulk `COPY` ingest** pipelines.

See also [Nano vs. Supabase](nano-vs-supabase.md), [Nano vs. SQLite/Turso/PGlite](nano-vs-sqlite-turso-pglite.md), and [Branching Comparison](../guides/branching-comparison.md).
