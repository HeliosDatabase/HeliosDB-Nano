# HeliosDB-Nano vs. SQLite, Turso (libSQL) & PGlite

> **TL;DR:** **SQLite / PGlite** win for `<2 MB` libraries, mobile/browser WASM, and zero-concurrency local files. Choose **HeliosDB-Nano** when you want **single-binary simplicity without outgrowing SQLite**: concurrent multi-writer durable OLTP (`5,795 tps` at `c=128`), real PostgreSQL + MySQL wire protocols (`psql`, Drizzle, Prisma), **`0.45 ms` zero-tax local branching with 3-way SQL `MERGE`**, and native PQ vectors + BM25 + BaaS + HA.

---

## Side-by-Side Comparison

| Capability | HeliosDB-Nano (`v5.2.1`) | SQLite | Turso / libSQL | PGlite |
|---|---|---|---|---|
| **Deployment Model** | **Both:** Embeddable Rust crate + standalone PG/MySQL/HTTP server (`~71 MB`) | Embedded C library (`~1 MB`) | Embedded C/Rust lib + cloud edge DB / `sqld` | In-process Postgres compiled to WASM |
| **PostgreSQL Compatibility** | **Native PG v3 wire** (`psql`, `psycopg`, Drizzle, Prisma, JDBC) + PG 18 / SQL:2023 | SQLite dialect (no PG wire) | SQLite dialect + HTTP Hrana | Postgres SQL in JS/WASM (optional proxy) |
| **MySQL Compatibility** | **Native MySQL v10 wire** (`--mysql`) | No | No | No |
| **Write Concurrency (`Sync ON`)** | **Lock-free MVCC + `nano-lgwr` group commit** (**`5,795 tps` @ `c=128`**) | **Single writer at a time** (`SQLITE_BUSY` under write concurrency) | Single-writer per DB; cloud multi-tenant isolation | Single process WASM instance |
| **Database Branching** | **`~0.45 ms` local/server**, **`0%` main tax** @ 100+ branches, 5 modes + 3-way SQL `MERGE` | Manual file copy | Cloud frame-log branches (`O(seconds)` control plane; no 3-way SQL `MERGE`) | Manual filesystem/snapshot copy |
| **Vector Search & FTS** | **Built-in PQ-HNSW (`0 B` RAM)** + **BM25** (`tsvector`) | Extensions (`sqlite-vec`, FTS5) | Native DiskANN (beta) / FTS | Bundled `pgvector` + PG FTS |
| **Built-in BaaS & MCP** | `/auth/v1`, `/rest/v1`, Realtime WS, **18-tool MCP server** | No | No | No |
| **HA & Horizontal Scale** | **Physical WAL standbys** (`SWITCHOVER TO`) + **16,384-slot sharding** | Litestream / LiteFS add-ons | libSQL replication / Turso cloud | None (single-node WASM) |
| **Python Drop-In** | Yes (`heliosdb_sqlite` + standard `psycopg`) | Stdlib `sqlite3` | `libsql` | JS/TS WASM only |
| **Best Fit** | Local/edge apps & AI agents that need **real PG SQL + concurrent writes + branching** | Mobile apps, config caches, `<5 MB` binaries | Distributed read-heavy SQLite at cloud edge | Browser playgrounds & unit-test mocks |

---

## Why Teams Graduate from SQLite / Turso / PGlite to Nano

1. **You hit `SQLITE_BUSY` or single-writer ceilings under agent / API concurrency:** Replacing `sqlite3` with Nano preserves single-node/embedded ergonomics while unlocking multi-client writes (`2,559–5,795 tps` durable) and concurrent reads (`333,211 qps`).
2. **You need real PostgreSQL drivers (`Prisma`, `Drizzle`, `psycopg`, `JDBC`) without rewriting SQLite SQL:** Nano speaks PG v3 wire natively while still accepting common SQLite idioms (`?` placeholders, `INSERT OR REPLACE`, `sqlite_master`) during migration ([Triple Compatibility](../guides/triple-compatibility.md)).
3. **You want Turso/Neon-style branching locally inside your own binary or Rust tests:** Fork `100+` isolated sandboxes in `0.45 ms` offline or in CI with zero cloud account or control-plane latency ([Branching Comparison](../guides/branching-comparison.md)).

## When SQLite, Turso, or PGlite Is Still Better

- **Strict binary-size budget (`<5 MB`) or browser WASM execution:** Use **SQLite** or **PGlite** — Nano's RocksDB + multi-protocol static binary is `~71 MB` (~28 MB compressed download).
- **Multi-region serverless edge SQLite read replicas managed for you:** Use **Turso**.

See also [SQLite Drop-In Tutorial](../guides/sqlite_drop_in_tutorial.md) and [Nano vs. PostgreSQL + pgvector](nano-vs-postgresql-pgvector.md).
