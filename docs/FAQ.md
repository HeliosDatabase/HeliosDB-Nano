# HeliosDB-Nano — Frequently Asked Questions (`v5.2.1`)

Direct technical answers covering architecture, `v5.2.1` performance vs. PostgreSQL 18.4/19.0, zero-tax database branching, Supabase BaaS replacement, vectors, MCP tooling, and honest trade-offs.

---

### What is HeliosDB-Nano?

HeliosDB-Nano is an Apache-2.0, single-binary (`~71 MB`) and embeddable Rust ACID SQL database that speaks **PostgreSQL 18 / SQL:2023**, **MySQL**, and **Supabase-compatible HTTP BaaS** simultaneously while building in `0.45 ms` zero-tax database branching, persistent PQ-HNSW vector search (`0 B` pinned index RAM), BM25 full-text search, TDE encryption, physical HA standbys, 16,384-slot sharding, and an 18-tool MCP server ([`README.md`](../README.md)).

### Is HeliosDB-Nano v5.2.1 faster than PostgreSQL 18.4 and PostgreSQL 19.0?

Yes — **HeliosDB-Nano `v5.2.1` beats tuned PostgreSQL 18.4 and 19.0 over the PostgreSQL wire protocol with identical durability (`Commit-Sync ON`, `result_cache = off`) as well as in-process (`pg35`)**. Over TCP PG-wire, `v5.2.1` wins **15 / 15 (`100%`)** 1M-row `de_bench_1m` categories (including `0.599 ms` cold scans = `64.6×` PG 18.4 and `11,057 q/s` range Top-K = `21.4×`), **13 / 13 (`100%`)** live `pgbench -s 10` OLTP/read categories (reaching **`5,795 tps`** = **`8.25×` tuned PG 18.4 / `14.93×` PG 19.0** at `c=128` TPC-B and **`333,211 qps`** `-S`), **4 / 4 (`100%`)** `sync_off` OLTP categories (`--profile fast`), and **36 / 36** Wire `pg35` categories (`291.3 µs` geomean). Embedded in-process (`pg35`), Nano wins **35 / 35** categories (`2.3×` to `1,054×` faster than local TCP PG 18.4). PostgreSQL 18.4 leads only durable `pgbench -i -s 10` bulk init (`3.69–4.50 s` vs. `8.25 s`, where Nano `--profile fast` finishes in `3.78 s`). See [`RELEASE_5_2_1.md`](benchmarks/RELEASE_5_2_1.md) and [`PERFORMANCE.md`](PERFORMANCE.md).

### Why does Embedded `pg35` show 2.3× to 1,054× speedups over PostgreSQL 18.4?

`pg35` runs Nano embedded inside the caller's process (no TCP socket, no wire serialization, and no per-statement IPC round-trip) against PostgreSQL 18.4 running as a local TCP daemon with synchronous commit. Do not cite embedded `pg35` as a server-to-server TCP result — use `pgbench`, `de_bench_1m`, and Wire `pg35` (`36 / 36` wins at `291.3 µs` geomean) for server-to-server comparisons. *Do* use embedded `pg35` when replacing a local or sidecar PostgreSQL daemon with embedded `heliosdb-nano`, where eliminating TCP + IPC round-trips is the real architectural win ([`PG35_BENCHMARK.md`](benchmarks/PG35_BENCHMARK.md)).

### Are writes durable by default in HeliosDB-Nano v5.x?

Yes — since `v5.2.0`, every persistent `heliosdb-nano start` server defaults to **`durable_commit = on` (`wal_sync_mode = "sync"`)** and **`result_cache = off`** (`safe` profile). Concurrent group-commit profiles (`--profile oltp`, `--profile balanced`, `--profile read_heavy`, `--profile agent`) keep `durable_commit = on`, while non-durable modes (`--profile fast`, `--profile fast_ingest`) require explicit opt-in ([Deployment Profiles](guides/deployment-profiles.md)).

### Is HeliosDB-Nano production-hardened under sustained OLTP stress, and do RLS and GRANTs work over server connections?

Yes — **Row-Level Security (`CREATE POLICY`, `ENABLE`/`FORCE ROW LEVEL SECURITY`) and `GRANT`/`REVOKE` privileges are enforced over PostgreSQL wire, MySQL wire, HTTP, MCP, and physical standbys (not embedded-only)**. Over HTTP the policies apply to the role in an app user's token by default; the grants of that role beside a server account need `[api] enforce_token_roles` ([BaaS Guide](guides/baas.md#policies-for-app-users)). Nano `v5.2.1` passes sustained `pgbench` TPC-B stress tests with **`0` failed transactions and `0` compaction/redo stalls**. Every persistent server starts with `durable_commit = on` and `result_cache = off`, clears **`3,941`** core tests + **`20`** RLS & **`9`** privilege test suites (`tests/rls_wire.rs`, `tests/rls_physical_standby.rs`, `tests/privilege_wire.rs`, `tests/privilege_http.rs`), and sustains **`89,733` txns (`1,495.59 tps`)** across 60s continuous durable writes and `5,795 tps` at `c=128` TPC-B with zero errors. AES-256-GCM encryption at rest is **intentionally opt-in** (like PostgreSQL/MySQL/Oracle TDE, Nano never ships a hardcoded default key — operators provide their own 256-bit key with wrong-key sentinel refusal and optional FIPS 140-3; [Privileges](compatibility/privileges.md) · [Encryption at Rest](guides/encryption-at-rest.md) · [`RELEASE_5_2_1.md`](benchmarks/RELEASE_5_2_1.md)).

### How does HeliosDB-Nano branching differ from Dolt, Doltgres, Neon, Xata, and Turso?

HeliosDB-Nano forks `100+` isolated branches in **`~0.45 ms`** inside a single binary or Rust crate while keeping `main` write throughput flat at **`~1.00×` (`~62.7k TPS` at `c=8`, `0%` slowdown)** across `0` to `100+` concurrent branches, with **5 online selectable storage modes** (`SOFT`, `ADAPTIVE`, `EAGER`, `HARD`, `EPHEMERAL`), `hdb_branch_diff`, and 3-way SQL `MERGE BRANCH`. By contrast, Dolt/Doltgres pay a permanent **`~2.0–3.4×` Merkle write tax on `main`** even with `0` branches, Neon/Xata require cloud control-plane APIs and separate compute VMs per branch, and Turso is cloud-bound with SQLite's single-writer lock ([Branching Comparison](guides/branching-comparison.md) · [Branching Modes](guides/branching-modes.md)).

### Can HeliosDB-Nano replace a self-hosted Supabase stack?

Yes for self-hosted, single-binary, edge, or air-gapped backends: one HeliosDB-Nano binary exposes PostgreSQL wire (`:5432`), JWT authentication (`/auth/v1` + Google OAuth redirect), PostgREST CRUD & SQL RPC (`/rest/v1`, `/rest/v1/rpc/:fn`), Row-Level Security (`CREATE POLICY`) driven automatically by JWT claims, Realtime WebSockets (`/realtime/v1/websocket`), and native persistent PQ-HNSW vector search without running ~12 containers ([BaaS Guide](guides/baas.md) · [Nano vs. Supabase](comparisons/nano-vs-supabase.md)). *(Hosted Supabase still leads if you need managed Edge Functions, S3 Object Storage UI, or a cloud Studio dashboard.)*

### Does HeliosDB-Nano work with Next.js, Prisma, Drizzle, FastAPI, psycopg, and WordPress?

Yes — HeliosDB-Nano implements PostgreSQL v3 wire (`psql`, `psycopg`, `pg`, `node-postgres`, `pgx`, Drizzle ORM, Prisma, SQLAlchemy, JDBC, Go) and MySQL v10 wire (`--mysql`, `mysql2`, PHP PDO, WordPress `6.9` `362/369` conformance) over the same ACID store ([ORM & Driver Compatibility](compatibility/orm-and-drivers.md) · [Triple Compatibility](guides/triple-compatibility.md)). See [`examples/starters/`](../examples/starters/README.md) for copy-paste starter templates.

### How does vector search and full-text search work without extensions?

Create columns with `VECTOR(dims)` and index with `CREATE INDEX ... USING hnsw (emb vector_cosine_ops)` (L2 `<->`, cosine `<=>`, negative inner product `<#>`) for either in-RAM `float32` HNSW or zero-pinned-RAM persistent RocksDB PQ-HNSW (`WITH (persistent = true, quantization = 'product', rerank_precision = 'i8')`, saving `32×`–`192×` code size). Combine vector distance with native BM25 (`tsvector` / `ts_rank_cd`) and standard relational `WHERE` filters in one SQL query ([Vector Search Guide](guides/vector_persistent_indexes.md) · [FTS Guide](compatibility/fts.md)).

### Does deep `LIMIT ... OFFSET` pagination stay fast past 9,000 rows?

Yes — the `9,000` figure in [`pagination_depth_curve.json`](../perf/pagination_depth_curve.json) is just the maximum offset of the 10,000-row CI test, not an engine cap. On a `1,000,000`-row persisted table, ART dense-PK `ORDER BY id ASC LIMIT 4 OFFSET 999990` executes in **`0.510 ms`** (`O(1)` up to `2M` rows), SMFI secondary-column sorts stay `O(1)` up to `250K` rows, and indexed keysets (`WHERE id > $1`) remain unbounded `O(log N + k)` at `10M+`–`100M+` rows ([Pagination Guide](guides/pagination.md)).

### Does HeliosDB-Nano provide an MCP server for Claude Code, Cursor, or Codex CLI?

Yes — `mcp-endpoint` (plus `code-graph` and `graph-rag`) is compiled into default release binaries and Cargo `default` features. Create a non-superuser `LOGIN` role (e.g., `CREATE ROLE agent LOGIN; GRANT ...`) and run `claude mcp add heliosdb -- heliosdb-nano mcp serve --data-dir ./mydata --role agent` for **18 role-governed tools** (SQL query, schema, branch create/list/diff/merge/drop, time travel, FTS/hybrid search, and Graph-RAG) or mount `/mcp` over HTTP/WS via `[[mcp.tokens]]` ([Agentic Operations](guides/agentic-operations.md)).

### How do I install HeliosDB-Nano without compiling Rust?

Install the prebuilt SHA-256-verified binary (`curl -fsSL https://raw.githubusercontent.com/HeliosDatabase/HeliosDB-Nano/main/scripts/install.sh | sh`), pull the multi-arch container (`ghcr.io/heliosdatabase/heliosdb-nano:latest`), download platform archives (Linux `x86_64`/`aarch64`, macOS Apple Silicon, Windows `x86_64`) from GitHub Releases, or run `cargo binstall heliosdb-nano` ([Install Channels](guides/install-channels.md)).

### What encryption, high availability, and sharding capabilities ship built-in?

Nano supports AES-256-GCM encryption at rest with optional FIPS 140-3 (`aws-lc-rs`), wrong-key sentinel refusal, and hash-chained audit logs ([Encryption at Rest](guides/encryption-at-rest.md)); verbatim physical WAL streaming standbys with `sync`/`semi-sync`, TLS, fencing, online `pg_promote`, and `SWITCHOVER TO` ([Physical Standby](guides/physical-standby.md)); and 16,384-slot `SHARD KEY` / `SHARD REFERENCE` / `SHARD LOCAL` horizontal sharding paired with [`HeliosProxy`](guides/connection-routing.md) ([Shard Node Guide](guides/shard-node.md)).

### How do SQL dialects, isolation levels, and DDL differ from stock PostgreSQL?

Postgres syntax is canonical while MySQL (`AUTO_INCREMENT`, `DATETIME`) and SQLite (`?` placeholders, `INSERT OR REPLACE`, `sqlite_master`) forms are accepted. Key SQL differences to keep in mind: (1) transactions provide **Snapshot Isolation** (`SERIALIZABLE` raises a wire warning unless configured to error and does not prevent write skew); (2) **DDL is not transactional** (`DROP TABLE` inside `BEGIN ... ROLLBACK` persists — use a branch sandbox first); (3) default text collation is `C` byte order; and (4) bare JSONB `?` is parsed as a parameter placeholder (use `col ?| ARRAY['key']`). See [Data Types & SQL Surface](compatibility/data-types.md).

### What are my exit options if we later move to stock PostgreSQL?

Because Nano speaks standard PostgreSQL wire, `pg_dump`-compatible exports, SQL/CSV `COPY`, and `Any2HeliosDB`, your schema, migrations, and Postgres drivers (`psql`, `psycopg`, Drizzle, Prisma, `pg`) port cleanly back to PostgreSQL or a multi-node `HeliosDB` cluster with minimal code changes ([Leaving Nano](guides/leaving-nano.md)).

### When should I NOT choose HeliosDB-Nano?

Do **not** choose HeliosDB-Nano when: (1) you require Postgres C-level extensions with no built-in equivalent (`PostGIS` geometry/spatial stacks, `TimescaleDB`, custom PG C hooks); (2) you depend on strict SSI `SERIALIZABLE` read-set conflict detection or transactional DDL inside single `BEGIN ... ROLLBACK` blocks; (3) you want a zero-ops cloud-managed control plane with Edge Functions and S3 storage UI out of the box (where managed Supabase/Neon fit), or `<2 MB` browser WASM (where SQLite/PGlite fit); (4) your primary bottleneck is durable multi-million-row `pgbench -i`-style bulk staging into brand-new tables; or (5) you run multi-shard fan-out `tpcb-like` writes via `-M prepared` + SQL `PREPARE TRANSACTION` 2PC (currently use `-M simple` for multi-shard fan-out writes, or wait for 2PC support). See [`PERFORMANCE.md`](PERFORMANCE.md#where-were-competitive-or-bounded).
