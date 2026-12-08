<p align="center"><img src="docs/assets/heliosdb-v5.0-header.jpg" alt="HeliosDB v5.0" width="100%"></p>

# HeliosDB Nano

[![Crates.io](https://img.shields.io/crates/v/heliosdb-nano.svg)](https://crates.io/crates/heliosdb-nano)
[![Downloads](https://img.shields.io/crates/d/heliosdb-nano.svg)](https://crates.io/crates/heliosdb-nano)
[![Latest release](https://img.shields.io/github/v/release/HeliosDatabase/HeliosDB-Nano)](https://github.com/HeliosDatabase/HeliosDB-Nano/releases/latest)
[![Tests](https://github.com/HeliosDatabase/HeliosDB-Nano/actions/workflows/tests.yml/badge.svg)](https://github.com/HeliosDatabase/HeliosDB-Nano/actions/workflows/tests.yml)
[![Documentation](https://docs.rs/heliosdb-nano/badge.svg)](https://docs.rs/heliosdb-nano)
[![GitHub stars](https://img.shields.io/github/stars/HeliosDatabase/HeliosDB-Nano?style=social)](https://github.com/HeliosDatabase/HeliosDB-Nano/stargazers)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

**One self-contained binary (about 53 MB on Linux x86_64, a 20 MB download): SQL + vector search + full-text search, speaking the PostgreSQL and MySQL wire protocols. Embed it as a Rust library or run it as a server.**

[Quickstart](#60-second-quickstart) · [What's New in 5.0](#whats-new-in-v50) · [Interactive REPL Demos](#interactive-repl-demos) · [Benchmarks](#benchmarks-v500-vs-postgresql-184) · [Pagination](#pagination--constant-time-at-any-depth) · [Branching](#git-like-branching--fork-test-discard-sandboxes) · [Shard Node](docs/guides/shard-node.md) · [Install](#install) · [Release Notes](docs/release-notes/v5.0.0.md)

## What's New in v5.0

- **Adaptive OLTP Concurrency (`c = 1 .. 128+`) & `nano-lgwr` Durable Group Commit:** `DirectRedoLgwr` (`"nano-lgwr"`), adaptive write-combiner stripes (`hdb-comb-*`), and L3-CCX PG-wire I/O shards (`pgwire-io-0..7`) activate dynamically under load and hibernate after idle periods (`~13s`). On official `pgbench` (`-s 1 -M prepared`), Nano v5.0.0 reaches **345,136 qps** (`-S`, `c=128`), **35,547 tps** (`tpcb-like` `sync_off`, `c=128`; **7.98×** PG 18.4 at `c=64`), and **5,731 tps (`60.2×` PG) at `c=64` / 6,042 tps (`66.1×` PG) at `c=128`** under durable `sync_on`.
- **Constant-Time `O(1)` / `O(log N)` Infinite-Depth Pagination:** Indexed `LIMIT … OFFSET` and row-constructor tuple keysets `(created_at, id) < ($1, $2)` now execute in **17.5–26.3 µs** at `depth = 9,000` (`0.92×–1.13×` depth-0 cost — **57.9× to 470.3× faster** than pre-5.0).
- **1-Node & 16,384-Slot Sharded Deployments (`heliosdb-nano shard`):** Verified with official `pgbench` both standalone and across a 3-shard cluster behind [`HeliosProxy`](https://github.com/HeliosDatabase/HeliosDB-Proxy) (**50,000 qps** `-S`, **9,465 tps** co-located OLTP, **2,815 tps** 3-shard fan-out `tpcb-like`).
- **SQL:2023 & PostgreSQL 18 Surface + Storage Modes:** Native `uuidv7()`, `JSON_TABLE` (`NESTED PATH`), `MERGE INTO … RETURNING`, Pipe SQL (`|>`), `STORAGE COLUMNAR` / `DICTIONARY` / `CAS`, live `EXPLAIN (STORAGE)` telemetry, and full `GRANT`/`REVOKE` role enforcement.

## Interactive REPL Demos

Recorded live from `heliosdb-nano repl` (`--memory` / `--pipe`) — raw Asciicast v2 sessions and SQL transcripts live in [`docs/assets/demos/`](docs/assets/demos/).

### 1. SQL:2023 `JSON_TABLE`, PG 18 `uuidv7()`, `MERGE` & `RETURNING`
![SQL:2023 JSON, uuidv7(), MERGE & RETURNING](docs/assets/demos/01-quickstart-sql-pg18.gif)

<details>
<summary>View exact SQL &amp; Asciicast recording (<code>01-quickstart-sql-pg18.cast</code>)</summary>

Download / replay locally: `asciinema play docs/assets/demos/01-quickstart-sql-pg18.cast`

```sql
CREATE TABLE orders (id UUID DEFAULT uuidv7() PRIMARY KEY, acct TEXT, meta JSONB, amt INT);
INSERT INTO orders (acct, meta, amt) VALUES
  ('Ada', '{"tier":"pro","reg":"eu"}', 120),
  ('Lin', '{"tier":"team","reg":"us"}', 450);
MERGE INTO orders AS o
USING (SELECT 'Ada' AS acct, 220 AS amt) AS s ON o.acct = s.acct
WHEN MATCHED THEN UPDATE SET amt = s.amt
WHEN NOT MATCHED THEN INSERT (acct, amt) VALUES (s.acct, s.amt);
SELECT left(id::text, 18) || '..' AS id, acct, JSON_VALUE(meta, '$.tier') AS tier, amt
FROM orders ORDER BY amt DESC;
SELECT jt.id, jt.tag FROM JSON_TABLE(
  '[{"id":1,"tags":["oltp","acid"]},{"id":2,"tags":["vector"]}]'::jsonb, '$[*]'
  COLUMNS (id INT PATH '$.id', NESTED PATH '$.tags[*]' COLUMNS (tag TEXT PATH '$'))
) AS jt ORDER BY jt.id, jt.tag;
```

</details>

### 2. Pipe SQL (`|>`), HNSW Vectors & BM25 Full-Text Search
![Pipe SQL (|>), HNSW Vectors & BM25 Full-Text Search](docs/assets/demos/02-pipe-sql-vectors-hybrid.gif)

<details>
<summary>View exact SQL &amp; Asciicast recording (<code>02-pipe-sql-vectors-hybrid.cast</code>)</summary>

Download / replay locally: `asciinema play docs/assets/demos/02-pipe-sql-vectors-hybrid.cast`

```sql
CREATE TABLE docs (id INT PRIMARY KEY, title TEXT, body TEXT, emb VECTOR(3));
CREATE INDEX docs_hnsw ON docs USING hnsw (emb vector_l2_ops);
INSERT INTO docs VALUES
  (1, 'Adaptive Group Commit', 'oltp durable storage', '[0.1, 0.2, 0.9]'),
  (2, 'Constant Depth Keyset', 'pagination sql index', '[0.2, 0.8, 0.2]'),
  (3, 'Pipe SQL Transforms', 'analytics sql pipe', '[0.8, 0.2, 0.1]');
FROM docs
|> WHERE id >= 1
|> EXTEND round((emb <-> '[0.1, 0.2, 0.9]') * 100) / 100 AS dist
|> ORDER BY dist ASC
|> SELECT id, title, dist
|> LIMIT 3;
SELECT id, title, round(ts_rank(to_tsvector(title || ' ' || body), websearch_to_tsquery('sql index')) * 1000) / 1000 AS score
FROM docs WHERE to_tsvector(title || ' ' || body) @@ websearch_to_tsquery('sql')
ORDER BY score DESC;
```

</details>

### 3. Git-Like Branching, Storage Modes & `EXPLAIN (STORAGE)`
![Git-Like Branching, Storage Modes & EXPLAIN (STORAGE)](docs/assets/demos/03-branches-time-travel-storage.gif)

<details>
<summary>View exact SQL &amp; Asciicast recording (<code>03-branches-time-travel-storage.cast</code>)</summary>

Download / replay locally: `asciinema play docs/assets/demos/03-branches-time-travel-storage.cast`

```sql
CREATE TABLE telemetry (id INT PRIMARY KEY, grp TEXT STORAGE DICTIONARY, reading INT STORAGE COLUMNAR);
INSERT INTO telemetry VALUES (1, 'edge-eu', 42), (2, 'edge-us', 87), (3, 'edge-eu', 91);
CREATE BRANCH staging FROM main WITH (label = 'pr-check', expires_in = '2h');
USE BRANCH staging;
UPDATE telemetry SET reading = 999 WHERE id = 2;
SELECT id, grp, reading FROM telemetry ORDER BY id;
USE BRANCH main;
SELECT id, grp, reading FROM telemetry ORDER BY id;
EXPLAIN (STORAGE) SELECT grp, SUM(reading) FROM telemetry GROUP BY grp;
```

</details>

### 4. Constant-Time Infinite-Depth Pagination & Prepared OLTP
![Constant-Time Infinite-Depth Pagination & Prepared OLTP](docs/assets/demos/04-adaptive-oltp-pagination.gif)

<details>
<summary>View exact SQL &amp; Asciicast recording (<code>04-adaptive-oltp-pagination.cast</code>)</summary>

Download / replay locally: `asciinema play docs/assets/demos/04-adaptive-oltp-pagination.cast`

```sql
CREATE TABLE events (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, kind TEXT NOT NULL);
INSERT INTO events SELECT g, 1700000000 + g, CASE WHEN g % 2 = 0 THEN 'click' ELSE 'view' END FROM generate_series(1, 10000) g;
SELECT id, ts, kind FROM events WHERE id > 10 ORDER BY id ASC LIMIT 5;
SELECT id, ts, kind FROM events WHERE id > 9000 ORDER BY id ASC LIMIT 5;
PREPARE get_evt (BIGINT) AS SELECT id, ts, kind FROM events WHERE id = $1;
EXECUTE get_evt(9001);
```

</details>

## 60-second quickstart

No Rust toolchain needed. Pick one:

```bash
# Docker (public image on GHCR; the server requires a password when it listens on 0.0.0.0)
docker run -d --name nano -p 5432:5432 -e HELIOSDB_PASSWORD=change-me \
  ghcr.io/heliosdatabase/heliosdb-nano
PGPASSWORD=change-me psql "host=localhost user=helios sslmode=require"

# ...or a prebuilt binary (Linux x86_64/arm64 with glibc >= 2.39, macOS Apple Silicon; checksum-verified)
curl -fsSL https://raw.githubusercontent.com/HeliosDatabase/HeliosDB-Nano/main/scripts/install.sh | sh
heliosdb-nano start --data-dir ./helios-data      # loopback only, no password needed
psql -h localhost -U helios
```

```sql
CREATE TABLE docs(id int, body text, emb vector(3));
INSERT INTO docs VALUES (1, 'hello', '[0.1,0.2,0.3]'), (2, 'world', '[0.9,0.8,0.7]');
SELECT id FROM docs ORDER BY emb <-> '[0.1,0.2,0.3]' LIMIT 5;
```

The Linux binary needs glibc ≥ 2.39 (Ubuntu 24.04, Debian 13 or newer); on older distros such as RHEL/Rocky 9, Ubuntu 22.04 or Debian 12 the installer stops without installing anything, so use Docker there. Windows and macOS Intel: see [Install](#install).
If Nano saves you a Postgres container, a ⭐ helps others find it.

## What you get

- **Wire & HTTP compatibility:** PostgreSQL (`psql`, `psycopg2`, `node-postgres`, JDBC, Prisma, Drizzle, SQLAlchemy…), MySQL (`--mysql`), and Hrana/libSQL HTTP SQL (`/v2/pipeline`) clients work unchanged; one-shot SQLite file import and SQLite compatibility helpers (`PRAGMA`, `sqlite_master`/`sqlite_schema`, `STRFTIME`, `JULIANDAY`, `INSERT OR REPLACE`). A MySQL client logs in with the same accounts, roles and passwords as a PostgreSQL client (`caching_sha2_password`; see [authentication](docs/guides/authentication.md) and [MySQL wire compatibility](docs/compatibility/mysql.md)).
- **Vector search:** HNSW indexes with `<->`, `<#>`, `<=>`, configured `[ai]` model providers (`embed()`, `generate()`), and RRF hybrid search (`hdb_hybrid_search`).
- **Full-text search:** `tsvector` / `tsquery` (`&`, `|`, `!`, `<->`, `phraseto_tsquery`, `plainto_tsquery`, `websearch_to_tsquery`) / `@@` / `setweight` / `ts_rank` / `ts_rank_cd`, BM25-backed (see [limits](docs/compatibility/fts.md)).
- **Branching and time travel:** git-like database branches with 3-way `MERGE BRANCH`, `AS OF TIMESTAMP` queries (including on branches), and disk-budgeted history GC.
- **Security & governance:** AES-256-GCM encryption at rest with online envelope key rotation, enforced `GRANT`/`REVOKE` and `CREATE POLICY` row-level security, SCRAM/MySQL/HTTP auth, TLS, and hash-chained tamper-evident audit logs (`audit verify`).
- **Built-in BaaS layer:** Auth (`/auth/v1`), PostgREST & SQL-backed application API (`/rest/v1`, `/rest/v1/rpc/:fn`, `/v1/documents`, `/v1/agents/memory`, `/v1/chat`, `/v1/schema`), and post-commit Realtime WebSockets (`/realtime/v1/websocket`) across all write paths.
- **Replication & Shard Node:** read-only physical standbys with online HA operations (`ALTER REPLICATION`, `FENCE`/`UNFENCE`, `DEMOTE`, `SWITCHOVER`), plus 16,384-slot shard-node ownership (`SHARD KEY`, `NSHRD001` online slot moves, and automatic rebalancing; see [High Availability](#high-availability) and [Shard Node](docs/guides/shard-node.md)).
- **Code graph, Graph-RAG & governed MCP (enabled by default):** code-graph indexing, SQL graph traversal (`hdb_graph_neighbors`, `hdb_graph_traverse`, `hdb_graph_path`), and role-governed MCP server (`heliosdb-nano mcp serve` and HTTP `/mcp`; use `--no-default-features --features embedded` for a minimal embedded Rust library build).

## Who it's for

- **Local-first apps** that want real Postgres/MySQL/libSQL-HTTP clients against a single file-backed process.
- **AI agent memory:** vectors, full-text, SQL graph traversal, and per-agent branches in one store, with a role-governed MCP server built in.
- **Edge and IoT:** one self-contained binary, no external services.
- **Hosting providers** offering per-tenant databases (multi-tenant RLS and resource limits are built in).

## How it compares

Rows where others win are deliberate. Competitor columns reflect their documented defaults as of 2026-10; check each project for the current state.

| | HeliosDB Nano | SQLite | DuckDB | PGlite | Postgres + pgvector |
|---|---|---|---|---|---|
| Wire protocol | PostgreSQL + MySQL + libSQL HTTP | none (library) | none (library/CLI) | PostgreSQL via an add-on socket server | PostgreSQL |
| Vector search | built-in HNSW | extension (sqlite-vec) | extension (vss) | pgvector bundled | extension |
| Graph | SQL (`hdb_graph_*`) + Rust / MCP | no | extension | no | extensions (e.g. Apache AGE) |
| Full-text search | built-in | FTS5 | extension | Postgres FTS | Postgres FTS |
| WASM / browser | **not shipped** | yes | yes | yes (it is WASM) | no |
| Embedded | yes | yes | yes | yes | no (server) |
| Branching / time travel | yes | no | no | no | no (managed vendors only) |
| Maturity and ecosystem | young | decades, ubiquitous | mature | young | decades, huge |
| License | Apache-2.0 | public domain | MIT | Apache-2.0 / PostgreSQL | PostgreSQL |

## Install

### Prebuilt binaries (fastest)

The one-line installer downloads the right archive from [GitHub Releases](https://github.com/HeliosDatabase/HeliosDB-Nano/releases/latest), verifies it against the release `SHA256SUMS`, and installs to `/usr/local/bin` (root) or `~/.local/bin`:

```bash
curl -fsSL https://raw.githubusercontent.com/HeliosDatabase/HeliosDB-Nano/main/scripts/install.sh | sh
heliosdb-nano --version
```

Release assets: Linux `x86_64` and `aarch64` (glibc ≥ 2.39, built on Ubuntu 24.04), macOS `aarch64` (Apple Silicon), Windows `x86_64` (`.zip`, manual download). **Not provided:** macOS Intel, Linux musl/Alpine — use Docker or build from source there. Manual download:

```bash
VER=<release-tag>
curl -sSfL -O "https://github.com/HeliosDatabase/HeliosDB-Nano/releases/download/$VER/heliosdb-nano-$VER-x86_64-unknown-linux-gnu.tar.gz"
tar xzf "heliosdb-nano-$VER-x86_64-unknown-linux-gnu.tar.gz"
./heliosdb-nano --version
```

### Docker

Published to GHCR on each release (`linux/amd64`, `linux/arm64`) as `ghcr.io/heliosdatabase/heliosdb-nano` (tags `latest`, `X.Y.Z`, `X.Y`, `vX.Y.Z`). The container listens on `0.0.0.0`, so it requires `HELIOSDB_PASSWORD` (or `HELIOSDB_PASSWORD_FILE`) and serves TLS with a generated self-signed certificate; mount a volume at `/data` to persist. There is no Docker Hub image. See [`deployment/docker/`](deployment/docker/) for compose files.

### Build from source (Cargo)

Compiling takes minutes. Install Rust first (`rustup`, <https://rustup.rs>): the default features need **Rust 1.88 or newer**, and the optional `code-embed` feature needs **Rust 1.92 or newer** for its ONNX Runtime bindings. Then:

```bash
cargo install heliosdb-nano --locked
heliosdb-nano --version

# Optional features
cargo install heliosdb-nano --locked --features code-graph,mcp-endpoint

# Embedded Rust library
cargo add heliosdb-nano

# From a checkout
git clone https://github.com/HeliosDatabase/HeliosDB-Nano.git
cd HeliosDB-Nano
cargo build --release --locked
./target/release/heliosdb-nano --version
```

Package-manager channels such as npm and Homebrew are not published; treat a channel as available only if it is listed on the releases page.

## Ecosystem

SDKs and migrations are open-source and designed for `HeliosDB-Nano` alongside `HeliosProxy` and PostgreSQL wire clients:

- **[HeliosDatabase/HeliosDB-SDKs](https://github.com/HeliosDatabase/HeliosDB-SDKs)** — Official client SDKs (Python, TypeScript, Rust, Go) + integrations (VS Code, n8n, Zapier, Make, Retool, AutoGen) + cross-platform CLI. Apache 2.0.
- **[HeliosDatabase/Any2HeliosDB](https://github.com/HeliosDatabase/Any2HeliosDB)** — Apache-2.0 `a2h` migration toolkit for moving Oracle, MySQL, PostgreSQL, and SQL Server into HeliosDB-Nano or stock PostgreSQL, with wizard setup, resumable loads, validation, CDC, and MCP support.
- **[HeliosDatabase/HeliosDB-Proxy](https://github.com/HeliosDatabase/HeliosDB-Proxy)** — Programmable Postgres data-plane (read/write splitting, 16,384-slot shard routing, WASM plugins, connection pooling). Apache 2.0.
- **[HeliosDatabase/HeliosDB-Proxy-Plugins](https://github.com/HeliosDatabase/HeliosDB-Proxy-Plugins)** — Plugin interfaces and examples for extending HeliosProxy. Apache 2.0.

**[HeliosDatabase/HeliosDB-CodeKB-MCP](https://github.com/HeliosDatabase/HeliosDB-CodeKB-MCP)** provides an MCP server that turns codebases and docs into queryable technical knowledge for Claude Code, Codex, and other MCP clients.

**Catalogue:** [heliosdb.com/sdks.html](https://www.heliosdb.com/sdks.html) · **Build with AI agents:** [heliosdb.com/build-with-agents.html](https://www.heliosdb.com/build-with-agents.html) · **LLM-discoverable index:** [heliosdb.com/llms.txt](https://www.heliosdb.com/llms.txt)

## Benchmarks (`v5.0.0` vs PostgreSQL 18.4)

Full v5.0.0 results, pre-5.0 deltas, `/proc/<pid>/task` adaptive thread-hibernation telemetry, and reproduction commands: **[`docs/benchmarks/RELEASE_5_0_0.md`](docs/benchmarks/RELEASE_5_0_0.md)** · **[honest limits (`docs/PERFORMANCE.md`)](docs/PERFORMANCE.md)** · **[`v5.0.0` release notes](docs/release-notes/v5.0.0.md)**.

- **Official 1-Node `pgbench` (`-s 1 -M prepared`, `0` failed txs):** Select-only (`-S`) reaches **344,441 qps** at `c=32` (`1.31×` PG 18.4) and **345,136 qps** at `c=128`; full 5-statement `tpcb-like` (`sync_off`) reaches **34,417 tps** at `c=64` (**7.98×** PG 18.4) and **35,547 tps** at `c=128`; durable `tpcb-like` (`sync_on` / `nano-lgwr`) reaches **3,099 tps** at `c=32` (**32.11×** PG), **5,731 tps** at `c=64` (**60.23×** PG), and **6,042 tps** at `c=128` (**66.12×** vs PG `c=90`).
- **Official 3-Shard + `HeliosProxy` `pgbench` (`16,384` slots, `c = 1..64`):** Select-only (`-S`, `-M prepared`) scales from `4,198` (`c=1`) to **50,000 qps** (`c=64`); co-located single-key OLTP (`-M prepared`) reaches **9,465 tps**; 3-shard broadcast fan-out `tpcb-like` (`-M simple`) reaches **2,815 tps**.
- **PG-Wire 57-Metric Gate (`release` & `ci`):** Both pass **57/57** checks. In `release`, Nano v5.0.0 beats PostgreSQL 18.4 on **56/57** metrics (**15/15** in `1m_row`, **6/6** in `pgbench`, **35/36** in Wire `pg35`), lowering Wire `pg35_geomean_us` from `472.75 µs` (pre-5.0) to **310.11 µs** (**5.57×** faster than PG 18.4 `1,728.02 µs`, **1.52×** faster than pre-5.0).
- **Embedded `pg35` ([methodology](docs/benchmarks/PG35_BENCHMARK.md)):** Faster than PostgreSQL 18.4 in **35/35** categories (runs Nano in-process/in-memory against networked fsyncing PG 18.4), with single-row writes nearly 2× faster than `v4.42.0` (`INSERT single` `25.61 → 12.86 µs`).

## Start the Server

```bash
# Persistent, all three protocols
heliosdb-nano start --data-dir ./mydata --mysql

# In-memory (great for dev/test)
heliosdb-nano start --memory --mysql

# With auth and TLS
heliosdb-nano start --data-dir ./mydata \
  --auth scram-sha-256 --password s3cret \
  --tls-cert cert.pem --tls-key key.pem

# Same-host / embedded mode — Unix sockets (no TCP)
# (both Unix sockets authenticate with the server's credential when one is set;
#  with the default --auth trust, as here, they ask for nothing. Both sockets
#  are mode 0770 — the server's user and group; --pg-socket-mode /
#  --mysql-socket-mode 0777 open them to every local user)
heliosdb-nano start --memory \
  --pg-socket-dir /tmp \
  --mysql --mysql-socket /tmp/heliosdb-mysql.sock
# then: psql -h /tmp  or  mysql --socket=/tmp/heliosdb-mysql.sock
```

Three servers start on one process:

| Protocol | Port | Connect |
|----------|-----:|---------|
| PostgreSQL wire | 5432 | `psql`, psycopg2, pgx, JDBC, Npgsql, node-postgres |
| PostgreSQL Unix socket | `/tmp/.s.PGSQL.5432` | `psql -h /tmp`, libpq-default apps |
| MySQL wire | 3306 | `mysql`, PyMySQL, SQLAlchemy, JDBC, mysql2 |
| MySQL Unix socket | `/tmp/heliosdb-mysql.sock` (configurable) | `mysql --socket=…`, PHP `mysqli`, WordPress |
| REST / HTTP | 8080 | `curl`, fetch, any HTTP client |

### Connection limits and timeouts

Each listener (PostgreSQL TCP, MySQL TCP, MySQL Unix socket) enforces its own
`--max-connections` / `[server] max_connections` ceiling (default **100**; the
flag wins over the config file). When a listener is full the server **accepts
the TCP connection and closes it immediately** — no PostgreSQL error packet is
sent — and logs `Connection limit reached (N), rejecting <addr>` at WARN. A
WARN is also logged once each time utilisation crosses
`--max-connections-warn-percent` / `[server] max_connections_warn_percent`
(default 80; 0 disables). `SHOW max_connections` reports the effective limit.

Connection lifetimes follow PostgreSQL's names, units and defaults. Values use
PostgreSQL duration syntax — a bare integer in the parameter's PostgreSQL base
unit, or an integer with `us`, `ms`, `s`, `min`, `h` or `d`; `0` disables — and
the same token works on the CLI, in `config.toml`, and in `SET` / `SHOW`:

| Parameter | Default | Scope | Effect |
|-----------|---------|-------|--------|
| `authentication_timeout` (bare = seconds) | `60s` | server (`SET` refused, 55P02) | A socket that has not finished the handshake — startup packet, TLS, password / SCRAM — is closed and its slot released. This is what stops an internet scanner from holding a connection slot forever. |
| `idle_session_timeout` (bare = ms) | `0` (off) | session (`SET` / `RESET`) | An authenticated session idle outside a transaction is closed with `FATAL 57P05 terminating connection due to idle-session timeout`. |
| `idle_in_transaction_session_timeout` (bare = ms) | `0` (off) | session (`SET` / `RESET`) | A session idle inside a transaction block is closed with `FATAL 25P03`; the transaction is rolled back. Inside a block the shorter of the two idle limits applies. |
| `tcp_keepalives_idle` / `tcp_keepalives_interval` (bare = seconds), `tcp_keepalives_count` | `0` (OS default) | server | `SO_KEEPALIVE` is always on for accepted PostgreSQL, MySQL and replication sockets, so half-open peers are reaped by the kernel; these tune the timers. (A replication connection gets keepalive only, never an idle timeout; it also detects a dead peer by its heartbeats and `[replication.physical] frame_timeout_secs`.) |

The two idle timeouts ship **disabled**, exactly as in PostgreSQL — the
availability fix for dead sockets is `authentication_timeout` (on by default)
plus TCP keepalive. A timeout never fires on a busy connection: it bounds only
the wait for the *next* client message, and the first byte of a message
disarms it. Replication connections are never subject to these timeouts. CLI flags:
`--authentication-timeout`, `--idle-session-timeout`,
`--idle-in-transaction-session-timeout`, `--tcp-keepalives-idle`,
`--tcp-keepalives-interval`, `--tcp-keepalives-count`,
`--max-connections-warn-percent`.

## Triple Compatibility — Same Data, Any Client

Start the server once, then connect from any of the three interfaces. They all read and write the same tables.

### Interactive REPL (zero setup)

```bash
$ heliosdb-nano repl --data-dir ./mydata
heliosdb> CREATE TABLE products (id SERIAL PRIMARY KEY, name TEXT, price DECIMAL(10,2));
OK
heliosdb> INSERT INTO products (name, price) VALUES ('Widget', 9.99), ('Gadget', 19.99);
INSERT 2
heliosdb> SELECT * FROM products WHERE price < 15;
 id |  name  | price
----+--------+-------
  1 | Widget |  9.99
(1 row)
```

For scripts and CI the same command runs SQL without a prompt (`sql` is an alias of `repl`):

```bash
$ heliosdb-nano sql --data-dir ./mydata -c "SELECT id, name FROM products" --format json
[{"id":1,"name":"Widget"},{"id":2,"name":"Gadget"}]
$ heliosdb-nano sql --data-dir ./mydata -f schema.sql      # `-f -` reads standard input
```

`--format` is `table` (the default), `csv`, `tsv`, `json`, `jsonl`, `vertical` or `markdown`. Results go to
stdout and errors to stderr; the exit code is 0 when every statement ran, 1 for a usage error, 2 when the
database cannot be opened and 3 when a statement failed. `-1` runs everything in one transaction (data
changes only: DDL is not transactional), `-t` drops headers, `--null TEXT` sets how NULL is written.

### PostgreSQL Client (`psql`)

```bash
$ psql -h 127.0.0.1 -p 5432 -U postgres
psql (server HeliosDB Nano)
postgres=# INSERT INTO products (name, price) VALUES ('Gizmo', 29.99);
INSERT 0 1
postgres=# SELECT COUNT(*) FROM products;
 count
-------
     3
```

### MySQL Client (`mysql`)

```bash
$ mysql -h 127.0.0.1 -P 3306 -u root
Server version: HeliosDB-Nano
mysql> SELECT * FROM products WHERE name LIKE 'G%';
+----+--------+-------+
| id | name   | price |
+----+--------+-------+
|  2 | Gadget | 19.99 |
|  3 | Gizmo  | 29.99 |
+----+--------+-------+
mysql> INSERT INTO products (name, price) VALUES ('Gear', 39.99);
Query OK, 1 row affected
```

### REST API (`curl`)

```bash
# Query
$ curl "http://localhost:8080/rest/v1/products?price=lt.50&select=id,name,price"
[{"id":1,"name":"Widget","price":"9.99"},{"id":2,"name":"Gadget","price":"19.99"}, ...]

# Insert
$ curl -X POST http://localhost:8080/rest/v1/products \
    -H 'Content-Type: application/json' \
    -d '{"name":"Gear 2","price":49.99}'

# Interactive API explorer (Swagger UI)
$ open http://localhost:8080/docs
```

## Vector Search

Native HNSW indexes — no extensions, no separate vector database. The default
path is in-process HNSW; `--features vector-persist` enables RocksDB-backed
persistent HNSW/PQ with `persistent = true`, `quantization = 'product'`, and
`rerank_precision = 'f32' | 'f16' | 'i8'`.

```sql
-- From any client (psql / mysql / REPL):
CREATE TABLE docs (
    id SERIAL PRIMARY KEY,
    title TEXT,
    embedding VECTOR(1536)
);

CREATE INDEX ON docs USING hnsw (embedding vector_cosine_ops);
CREATE INDEX docs_embedding_persistent ON docs USING hnsw (embedding)
WITH (persistent = true, quantization = 'product', rerank_precision = 'i8');

INSERT INTO docs (title, embedding)
VALUES ('Intro', '[0.1, 0.2, 0.3, ...]');

-- k-NN search
SELECT title, embedding <-> '[0.15, 0.25, ...]' AS distance
FROM docs
ORDER BY distance
LIMIT 10;
```

Distance operators: `<->` (L2), `<=>` (cosine), `<#>` (inner product).
Vector store IDs are namespace-scoped, and metadata/namespace filters are
applied before top-k selection in the REST/embedded vector-store API.

Via REST:

```bash
curl -X POST http://localhost:8080/v1/vectors/stores/docs/search \
    -H 'Content-Type: application/json' \
    -d '{"vector":[0.15,0.25],"top_k":5}'
```

## Full-Text Search

PostgreSQL-compatible FTS surface — no extensions, backed by built-in BM25:

```sql
-- Native tsvector / tsquery / @@ / ts_rank_cd:
SELECT title, ts_rank_cd(to_tsvector(body), to_tsquery('heliosdb')) AS rank
FROM articles
WHERE to_tsvector(body) @@ to_tsquery('heliosdb')
ORDER BY rank DESC
LIMIT 10;

-- Persistent tsvector column + GIN-style DDL:
CREATE TABLE articles (id SERIAL PRIMARY KEY, body TEXT, body_tsv TSVECTOR);
CREATE INDEX articles_body_fts ON articles USING gin (body_tsv);

-- Hybrid search (FTS + vector) in one query:
SELECT id, text,
       0.7 * (1.0 - (embedding <=> $1::vector))
     + 0.3 * ts_rank_cd(to_tsvector(text), plainto_tsquery($2)) AS score
FROM chunks
ORDER BY score DESC LIMIT 10;
```

Scope and honest limitations: see [docs/compatibility/fts.md](docs/compatibility/fts.md).

## Pagination — Constant-Time at Any Depth

In v5.0.0, **all five pagination shapes run in constant ~17–26 µs from depth 0 to depth 9,000** (`N = 10,000`, `page = 10`, embedded release path, p50 over 25 runs with distinct SQL text per query so the SQL result cache is bypassed; full curve in [`perf/pagination_depth_curve.json`](perf/pagination_depth_curve.json), harness in `tests/pagination_depth_curve.rs`):

| Shape | Pre-5.0 `d=9000` | v5.0.0 `d=0` | v5.0.0 `d=9000` | v5.0.0 Growth | Speedup vs Pre-5.0 |
|---|---:|---:|---:|---:|---:|
| `OFFSET`, no `ORDER BY` | 1,254.90 µs (`115.22×`) | 19.12 µs | **21.67 µs** | **1.13× — flat** | **57.9×** |
| `OFFSET` + `ORDER BY id` | 4,812.22 µs (`132.50×`) | 19.03 µs | **17.47 µs** | **0.92× — flat** | **275.5×** |
| `OFFSET` + `ORDER BY created_at DESC` | 8,880.17 µs (`1.66×`) | 20.38 µs | **18.88 µs** | **0.93× — flat** | **470.3×** |
| keyset, `WHERE id > $1` | 34.52 µs (`0.89×`) | 22.80 µs | **22.07 µs** | **0.97× — flat** | **1.56×** |
| keyset, tuple `(created_at, id)` | 5,866.85 µs (`1.11×`) | 24.78 µs | **26.32 µs** | **1.06× — flat** | **222.9×** |

How v5.0.0 achieves flat depth curves (and the practical caveats):

- **Ordered-index rank seek for `LIMIT … OFFSET`:** Indexed `ORDER BY … LIMIT … OFFSET` and primary-key-ordered scans seek directly to the target rank in the ART/SMFI index rather than walking and discarding `OFFSET` rows (`1,255–8,880 µs → 17.5–21.7 µs`). Complex unindexed `WHERE` filters with high selectivity still benefit from keyset cursors.
- **Row-constructor keyset index pushdown:** `(created_at, id) < ($1, $2)` now pushes the tuple cursor bounds onto an indexed range seek (`24.8–26.3 µs`) instead of performing a full post-scan filter.

```sql
-- Keyset on an indexed column — flat at any depth
SELECT id, created_at, subject
  FROM leads
 WHERE id < $1
 ORDER BY id DESC
 LIMIT 20;

-- LIMIT / OFFSET over an indexed sort key — constant-time in v5.0.0
SELECT id, created_at, subject
  FROM leads
 ORDER BY created_at DESC, id DESC
 LIMIT 20 OFFSET 100000;

-- Keyset (row-constructor tuple) — index-seek pushed down in v5.0.0
SELECT id, created_at, subject
  FROM leads
 WHERE (created_at, id) < ($1, $2)
 ORDER BY created_at DESC, id DESC
 LIMIT 20;

-- JOIN + pagination composes cleanly
SELECT l.id, l.subject, c.name AS company
  FROM leads l
  LEFT OUTER JOIN companies c ON l.company_id = c.id
 WHERE (l.created_at, l.id) < ($1, $2)
 ORDER BY l.created_at DESC, l.id DESC
 LIMIT 20;
```

Pitfalls: the sort key must be unique (always tail with `id` or another unique column); avoid floating-point sort keys; do not mix `ASC`/`DESC` directions inside the tuple. A `NULL` in a row-constructor comparison makes the whole comparison unknown (PostgreSQL semantics), so rows with a `NULL` sort key are excluded from every page — use `NOT NULL` sort keys.

Numbers above are reproduced by
`cargo test --release --test pagination_depth_curve -- --ignored --nocapture`,
which rewrites `perf/pagination_depth_curve.json`.

## Git-Like Branching — Fork-Test-Discard Sandboxes

Isolated copy-on-write branches: fork the database in an instant, test a
destructive change (a migration, an experiment, an AI agent's writes) against
real data, then discard the branch. `main` is never touched. This is the
recommended pattern for giving every agent run its own sandbox.

`AS OF` is optional: with none, or `AS OF NOW`, the branch forks from its parent's
current state; `AS OF TIMESTAMP '…'` forks `main` as it was then.

```sql
CREATE DATABASE BRANCH agent_run_42 FROM main AS OF NOW;
USE BRANCH agent_run_42;

-- Changes here are invisible to main
INSERT INTO products (name, price) VALUES ('Test', 0.01);
UPDATE products SET price = price * 1.1;   -- rehearse the scary change
SELECT COUNT(*), SUM(price) FROM products; -- validate it

USE BRANCH main;
DROP BRANCH agent_run_42;                  -- discard; main never changed
```

Branches can also fork from a past point in time:
`CREATE DATABASE BRANCH rewind FROM main AS OF TIMESTAMP '2026-08-24 09:00:00'`
(requires time-travel, which the `agent` profile keeps enabled).

**A branch is a fork.** It sees its parent as it was at its fork point: the `AS OF` anchor, or the
creation when there is none. What the parent does after that does not show on it: rows, `ADD COLUMN`,
`DROP TABLE`, a table it creates. The parent's write copies what a live child sees into the child's own
overlay, in the same write, so reads stay as cheap as they were and no history is pinned. A table of a
million rows dropped under a live child is a million copies, written in chunks.

What that write costs, per row written and per live child of the level written: one or two point reads
to see whether the child holds the row, and the first time, one more read and two keys for the copy. The
reads are paid on every write of the row, also when the child holds it already, so the cost follows the
number of live children and stays after the first touch: 100 branches of main made an `UPDATE` by primary
key about 16 times slower, on first touch and afterwards alike (about 1.4 times with one, 2.6 with ten;
debug build, as ratios). Drop the branches you are done with. With no branch at all, the hook is one atomic
load per write, and dropping every branch goes back to that.

One cost is not the hook's: with time travel on, `DELETE` of a row now writes its delete event in the
version index, branch or no branch, so that `AS OF` can return the row (below). An autocommit `DELETE` by
primary key also writes a snapshot record. Measured about 15% fewer such `DELETE`s per second, and about 30%
longer for a 10,000-row `DELETE` (debug build).

- **Per session.** `USE BRANCH x` moves that session only; so do `SET heliosdb.branch = 'x'` and the
  PostgreSQL startup forms `dbname=<db>@<branch>` and `options=-c heliosdb.branch=<branch>`. A physical
  standby takes all of them: binding a session writes nothing. HeliosProxy's `hba` and tenant rules do not
  match `db@branch` yet, so do not rely on it through the proxy.
- **Writes and constraints.** PRIMARY KEY, UNIQUE and FOREIGN KEY hold over the rows the branch sees.
  `TRUNCATE` on a branch empties the table on that branch only. Sequences are shared: `nextval` on a
  branch moves main's.
- **Schema.** `CREATE TABLE`, `DROP TABLE` and `ALTER TABLE … ADD COLUMN` apply to the branch only. Every
  other schema statement is refused (`0A000`). They run on the branch alone, and a live child keeps what
  it saw: it first takes its own copy of the table, in chunks (`55006` while it has staged writes of it).
  A schema statement on main, and a `CREATE` or `REFRESH MATERIALIZED VIEW`, is wholly before a fork of main
  or wholly after it: `CREATE BRANCH` waits for the running ones, and new ones wait for it to register.
- **Views, materialized views, functions and procedures are not forked: all branches share them**, as they
  share sequences. So what main does to one shows on every branch, at once, whatever its fork point:

  ```sql
  CREATE FUNCTION dbl(x INT) RETURNS INT AS $$ SELECT $1 * 2 $$ LANGUAGE sql;
  CREATE BRANCH dev;
  CREATE OR REPLACE FUNCTION dbl(x INT) RETURNS INT AS $$ SELECT $1 * 3 $$ LANGUAGE sql;
  USE BRANCH dev;
  SELECT dbl(21);    -- 63, not 42
  ```

  After `DROP VIEW v` on main, `SELECT * FROM v` on a branch fails (`42P01`) though the tables it read are
  all there; `CREATE OR REPLACE VIEW` changes what it returns there; a view main creates appears there. A
  view's body reads the session's branch. Rows are forked, though: a `REFRESH MATERIALIZED VIEW` on main does
  not change the rows a branch reads from it. A branch session cannot change any of these, so it cannot
  change them for main: `CREATE`, `REPLACE`, `DROP` and `REFRESH` of them on a branch are refused (`0A000`).
- **`AS OF` a past time** is materialized once, at creation, from main's version history: the rows that
  differ, as they were then. It needs `time_travel_enabled` and an anchor inside the retention window
  (`storage.version_retention`), and main as the parent: a branch keeps no history. The definitions are
  the current ones, so a column
  added since the anchor shows, NULL or padded. A table dropped since is gone, and one created since is
  there, empty. An anchor before a `DROP COLUMN`, `RENAME COLUMN`, `ALTER COLUMN … SET STORAGE`, `ALTER COLUMN … TYPE` or `RENAME
  TO` of a table on main, or a `REFRESH` of a materialized view, is refused (`0A000`, naming it): the rows as
  they were then cannot be read now. That refuses the branch as a whole, for any table of the store, not just
  that one: a branch holds every table at its anchor or none. It goes on for later anchors too: one is refused
  if some row's last version at it is from before that statement and the row has changed since, and one more
  versioned write of such a row, before the anchor, is what ends that. A row not changed since is what it is
  now. `AS OF NOW` always works. Such a statement run before 4.42.0 left no record, so nothing refuses an
  anchor before it, and its rows read by position, wrongly.
  `SELECT … AS OF` on a session bound to a branch is refused because only main has history. Every
  `UPDATE` and `DELETE` is versioned since 4.42.0, the autocommit primary-key fast path included, so `AS OF`,
  query or branch, and a later transaction's scan read it as of the time it committed.
- **A fork lands between DML statements.** A transaction is one write, and so is a statement on the simple
  protocol. Since 4.42.0 the extended protocol's autocommit `UPDATE`, `DELETE`, `INSERT … SELECT`,
  `INSERT … ON CONFLICT` and `TRUNCATE` of many rows on main are one write group too, so a fork, main's
  readers and a standby see each before or after, never half done.
- **Dropping reclaims.** `DROP BRANCH` deletes the branch's keys, in batches, and a finished merge deletes
  its source's, once no live branch reads through it. A crash on the way is finished by the next open.
  The name is free at once. A branch with a child cannot be dropped (`2BP01`, naming the child): a merged
  child counts until it is dropped itself, which loses nothing, its rows being in its target.
- **REST and MCP** are scoped: `/v1/branches/:name/…` and an MCP call that names a branch run on it alone.
  `heliosdb_branch_drop` exists.

> **`MERGE BRANCH` into main is three-way.** `SELECT * FROM hdb_branch_diff('dev', 'main')`
> lists what the branch changed against its fork point. A row both `main` and the branch
> changed differently is a conflict: the merge refuses it by default (`strategy = 'fail'`),
> `WITH (strategy = 'source_wins' | 'target_wins')` resolves it, `WITH (dry_run = true)`
> reports and writes nothing. Conflicts are detected into main, from a branch of main,
> with time travel on; into another branch the merge is still last-writer-wins.
> `WITH (delete_branch_after = true)` is honoured and works; on a branch with a child it is refused
> (`2BP01`) before anything is merged.
>
> A merge carries what the branch itself changed, and never what it only copied: a row
> the target changed after the fork stays the target's, unless the branch changed that
> same row. It carries the branch's schema changes too. When you need more than that, and
> an agent always does, use fork-test-discard as designed: drop the branch and re-run the
> validated SQL against `main`.
>
> A merge is **refused before anything changes** when it could not apply cleanly: the
> target changed the definition of a table the branch changed, even only its rows, or
> dropped and recreated one since the fork, even identically (`55000`); the branch was
> created by an earlier release, so it has no recorded fork point, and it changed rows
> (`55000`: recreate the branch, or copy its rows);
> a merged row's PRIMARY KEY / UNIQUE key is held by another target row (`23505`); or an open
> transaction with staged writes on one of the merge's tables, on `main` too, stands in the
> way (`55006`). The branch stays active and mergeable.
>
> On `main`, each table's changes land as one ordinary transaction, with versions and logical WAL:
> a reader or a crash sees a table's merge wholly or not at all, `AS OF` and replication see it like any
> commit, and a table whose changed rows would not fit in one atomic write is refused up front (`54000`).
> The merge holds a table's changed rows in memory. Tables land one after another.
>
> If a merge stops part way (a failed write, a crash), run the same statement again; the next
> writable open also tries (`55006` for what it holds until then). A table that already landed is left
> alone. If it cannot finish, `MERGE BRANCH x ABORT` abandons it: the branch is active again, and the
> statement lists the tables that may be partially changed. Nothing undoes what the merge already did to
> them.
>
> A merge does not duplicate a key, and writers do not race it. It holds each table it changes
> exclusively, as `ALTER TABLE` does: a statement writing such a table waits for it and then runs against
> what landed (an `INSERT` of a merged key gets its ordinary `23505`), and the merge waits for the writers
> already there, including an open transaction. Readers never wait. `[session] lock_timeout_ms` (default
> 30000) or a session's `SET lock_timeout` bounds every wait: after it, `55P03` naming what holds the table,
> with nothing changed. A
> `REPEATABLE READ` transaction keeps its snapshot, and if the merge changed a row it writes, its `COMMIT`
> gets a serialization failure (`40001`).
>
> **An earlier version of this warning said `MERGE BRANCH` "merges nothing and
> reports success". That was wrong** and is retracted — see `CHANGELOG.md`
> [4.16.0]. The evidence came from tests driving `BranchTransaction`, an API with
> no production callers whose on-disk key encoding the real merge never reads.
> Measured, the SQL path merges correctly and always did; it is pinned by
> `tests/branch_merge_surface_tests.rs`.

## Time-Travel Queries

```sql
-- As of a timestamp
SELECT * FROM products AS OF TIMESTAMP '2026-04-01 12:00:00';

-- As of a transaction
SELECT * FROM products AS OF TRANSACTION 12345;
```

## Built-in Backend-as-a-Service

Self-hosted Supabase/Firebase alternative — Auth, REST, Realtime, RLS in the same binary:

> **Set `[api] jwt_secret` before you rely on sessions.** When it is unset the server
> generates a fresh 256-bit key at every start and logs a warning: tokens issued by the
> previous process stop verifying after a restart. There is deliberately no built-in default
> key — a shipped signing secret would let anyone mint a valid session.
>
> ```toml
> [api]
> jwt_secret = "…64 hex chars from a password manager…"
> ```
>
> These endpoints are served on the HTTP listener (`--http-port`, default 8080). They were
> **not mounted at all before v4.27.0** — the router existed only as a library API, so every
> path below returned 404 on the released binary.

```bash
# Sign up
curl -X POST http://localhost:8080/auth/v1/signup \
    -H 'Content-Type: application/json' \
    -d '{"email":"alice@example.com","password":"s3cret"}'

# Google OAuth redirect
open http://localhost:8080/auth/v1/authorize?provider=google

# Realtime subscriptions (WebSocket)
wscat -c ws://localhost:8080/realtime/v1/websocket
```

RLS is automatic on REST endpoints via JWT claims. See [vs-supabase](https://heliosdb.com/vs-supabase.html).

### HTTP API authentication and exposure

The HTTP listener is the whole BaaS surface **and** `POST /v1/branches/main/query`,
which executes SQL. It shares the PostgreSQL wire `AuthManager`, so it can never
disagree with the wire about which users/credentials are valid.

* **Default bind is loopback.** `--http-listen` defaults to `127.0.0.1` and does
  **not** inherit `--listen`; binding the database on `0.0.0.0` never silently
  publishes the HTTP surface. Pass `--http-listen 0.0.0.0` to opt out.
* **A configured wire credential protects every HTTP route.** With `--auth
  password|md5|scram-sha-256` (or `--auth trust --password …`, which protects HTTP
  but leaves the wire open), every route except `/health` and CORS preflight
  requires `Authorization: Basic <base64(user:password)>`. The username is
  significant and unknown users fail closed. `/health` is always the fixed
  status-only `{"status":"ok"}` and never leaks a version or branch.
  BaaS requests that also carry an application JWT use
  `X-HeliosDB-Authorization: Basic <base64(user:password)>` for this outer
  check while retaining `Authorization: Bearer <app-jwt>` for the BaaS handler.
  When the dedicated header is present it is authoritative; malformed or wrong
  values never fall back to `Authorization`. MCP bearer tokens remain scoped to
  `/mcp`.
* **Non-loopback plaintext is refused at startup.** Authenticated HTTP over a
  non-loopback plaintext bind is *always* refused because Basic credentials would
  cross the network in the clear; `--allow-insecure-http` only ever applies to a
  trust-mode bind. Front the listener with a TLS terminator if you must expose it.
  Note the HTTP listener itself does **not** terminate TLS — a wire `--tls-cert`
  does not make it HTTPS. (Tracked as deferred HTTP TLS-termination item #53.)
* **The credential limiter counts only failed attempts.** Per peer, `--auth` failures
  are bounded by `[api] http_auth_max_failures` (default 10) inside
  `http_auth_failure_window_secs` (default 60); once spent the peer gets HTTP 429
  with `Retry-After` set to the configured window. A bounded number of simultaneous
  verifications (`http_auth_max_in_flight`, default 64) caps the CPU an
  unauthenticated peer can occupy, and distinct peers are capped by
  `http_auth_max_tracked_peers` (default 4096). All four keys reject `0` at startup.

### MySQL and Unix-socket authentication

The MySQL listeners authenticate against the same accounts and roles as the
PostgreSQL wire:

* `--mysql` (TCP) and `--mysql-socket <path>` (Unix domain socket) ask for the
  account's password whenever the server runs with `--auth password`, `md5` or
  `scram-sha-256`. The plugin is `caching_sha2_password` (the default of MySQL 8
  clients). Over TLS (`--mysql-tls-cert` / `--mysql-tls-key`) and over the Unix
  socket the password travels as it is; over plain TCP the client encrypts it with
  the server's RSA public key (`--get-server-public-key`,
  `allowPublicKeyRetrieval=true`; PHP `mysqli` does it by itself). A password in the
  clear on a connection without TLS is refused. `mysql_native_password` is not
  offered. A wrong password and an unknown user get the same error 1045.
* Every role that may log in (`CREATE ROLE … LOGIN PASSWORD`, or MySQL's
  `CREATE USER 'u'@'%' IDENTIFIED BY '…'`) logs in on both wires with the same
  password. Details: [MySQL wire compatibility](docs/compatibility/mysql.md).
* With `--auth trust` the MySQL listeners ask for nothing, like the PostgreSQL wire.
* The PostgreSQL Unix socket (`--pg-socket-dir`) is **not** an auth bypass: it uses
  the same `Arc<AuthManager>` as the TCP listener, so missing / wrong / unknown-user
  credentials fail there exactly as they do on `127.0.0.1:5432`. With `--auth trust`
  it remains credential-free, as before.
* Both sockets are created with mode **0770** (the server's user and group), not 0777;
  `--pg-socket-mode` / `--mysql-socket-mode` (`[server] pg_socket_mode`,
  `mysql_socket_mode`) change it.
* Server control (`SWITCHOVER`, `pg_promote()`, `SET NODE ALIAS`) needs an
  **administrator's session**: the server's admin socket (`<data-dir>/.s.hdb.admin`,
  mode 0600, the server's own user as role `postgres` without a password), or TLS as a
  superuser role that logged in with a password. Plain TCP, `trust`, the sockets above,
  HTTP and MCP are refused with SQLSTATE 42501. See
  [the admin socket and who may administer](docs/guides/authentication.md#the-admin-socket-and-who-may-administer).

## ORM & Driver Compatibility

| Language | PostgreSQL driver | MySQL driver | Tested ORMs |
|----------|------------------|--------------|-------------|
| Python | `psycopg2`, `asyncpg` | `PyMySQL`, `mysql-connector-python` | SQLAlchemy, Django ORM |
| Node.js | `pg`, `node-postgres` | `mysql2` | Prisma, Drizzle, TypeORM, Sequelize |
| Java | JDBC (postgresql) | JDBC (mysql-connector-j) | Hibernate, JPA |
| Go | `lib/pq`, `pgx` | `go-sql-driver/mysql` | GORM, ent |
| Rust | `tokio-postgres`, `sqlx` | `mysql_async`, `sqlx` | SeaORM, Diesel |
| PHP | PDO pgsql | `mysqli`, PDO mysql | Laravel Eloquent, WordPress |

**WordPress, current state.** The official WordPress 6.9 image installs against the MySQL listener (its own account, `caching_sha2_password` over plain TCP) and `wp-cli` creates posts, pages, comments, terms and options and lists them; of the 369 distinct statements of that run, 362 answer as MySQL answers. The front page does not yet render: `SELECT DISTINCT … ORDER BY` a column that is not selected is refused, and `SELECT *` sends column names in lower case where WordPress reads `$post->ID`. The run is `tests/conformance/apps/wordpress/run.sh`, the statements are replayed by `tests/mysql_wordpress_corpus.rs`.

## Data Types

All PostgreSQL types plus MySQL type aliases (automatically translated):

| Canonical | Aliases |
|-----------|---------|
| `BOOLEAN` | `BOOL`, `TINYINT(1)` |
| `SMALLINT` / `INTEGER` / `BIGINT` | `INT2`/`INT4`/`INT8`, `TINYINT`, `MEDIUMINT` |
| `REAL` / `DOUBLE PRECISION` | `FLOAT4`/`FLOAT8`, `FLOAT(N)` |
| `NUMERIC(p,s)` | `DECIMAL(p,s)` |
| `TEXT` | `VARCHAR(n)`, `LONGTEXT`, `MEDIUMTEXT`, `TINYTEXT` |
| `CHAR(n)` / `CHARACTER(n)` | fixed length, blank-padded (`bpchar`, OID 1042) |
| `BYTEA` | `BLOB`, `LONGBLOB`, `MEDIUMBLOB` |
| `TIMESTAMP` | `DATETIME` |
| `SERIAL` / `BIGSERIAL` | `INT AUTO_INCREMENT`, `BIGINT AUTO_INCREMENT` |
| `UUID`, `JSON`, `JSONB`, `VECTOR(n)`, `ARRAY` | — |
| `TSVECTOR`, `TSQUERY` | stored as JSON arrays of normalised tokens |

Text comparison and ordering use C (byte-order) collation — all upper-case ASCII sorts before
all lower-case, non-ASCII after ASCII — and `COLLATE` is not implemented (the MySQL DDL
translator, `src/protocol/mysql/translator.rs`, strips a `COLLATE` clause; `pg_database.datcollate`
reports `C.UTF-8`). See the SQL dialect notes in `docs/llms.txt`.

## Features at a Glance

- **Full SQL**: JOINs, CTEs, window functions, subqueries, set operations, aggregates, CASE
- **User-defined functions**: **scalar calls work** — `CREATE FUNCTION dbl(x INT) RETURNS INT AS $$ SELECT $1 * 2 $$ LANGUAGE sql` then `SELECT dbl(21)`, `SELECT id, dbl(id) FROM t`, `SELECT id FROM t WHERE dbl(id) = 2`, `SELECT public.dbl(21)` and bound-parameter `SELECT dbl($1)` all return `42`/rows, on the embedded API and both wires, and the definition survives a restart. `LANGUAGE plpgsql` bodies are written the PostgreSQL way: parameters and variables by their **bare names** (bound as parameters, never written into the statement text; a name that is also a column of the statement's tables is refused as ambiguous, `42702`), record variables, `SELECT … INTO [STRICT]`, `RETURNING … INTO`, `FOUND`, `GET DIAGNOSTICS … ROW_COUNT`, `RAISE` with its SQLSTATE, detail and hint, `EXCEPTION WHEN …` blocks that undo the block they catch in, `EXECUTE … USING`, and cursor variables (`OPEN` / `FETCH … INTO` / `MOVE` / `CLOSE`, `FOR r IN cursor LOOP`). The `$1` / `$name` spelling keeps working. In a `LANGUAGE sql` body the **`$` sigil** (`$1` / `$name`) is still required — a bare name there is a column reference. Scalar body reads and writes join the calling transaction on wire sessions and embedded RAII transaction handles, so they see its staged rows and follow its rollback/savepoints. Recursion is bounded by `[session] udf_max_call_depth` (default 32). `pg_proc` and `hdb_routines` list functions and procedures. ⚠️ Still absent: set-returning functions (`SELECT * FROM f()` errors as a missing table, and `RETURNS TABLE(...)`'s column list is discarded), overloading (the registry keys on the name alone, so two same-name functions collide), `CALL f()` for a *function*, non-`public.` schema qualification, `RETURN NEXT` / `RETURN QUERY` and `CALL` inside a function body (refused with an explicit error), `information_schema.routines` / `.parameters` (still empty), and the REST `/rest/v1/rpc/<fn>` endpoint (still HTTP 501). A function call inside an **embedded/REPL** explicit `BEGIN` is refused with an error (the body re-enters the executor and would deadlock on the global transaction lock)
- **Stored procedures**: `CREATE PROCEDURE p(a INT, b TEXT) LANGUAGE sql AS $$INSERT INTO t VALUES ($a, $b)$$` + `CALL p(1, 'x')` works, arguments included — in **both** `LANGUAGE sql` and `LANGUAGE plpgsql` bodies (plpgsql binding is new; it substituted nothing through 4.10.2), and now on **every client path**. In a `LANGUAGE plpgsql` body a parameter or `DECLARE`d variable is written by its bare name, as in PostgreSQL, and bound as a parameter of the statement (a name that is also a column of a table the statement reads is refused with `42702`; qualify it as `table.column` or `procedure_name.variable`). In a `LANGUAGE sql` body the **`$` sigil** is required, by name (`$a`) or positionally (`$1`): a bare parameter name there is a column reference and fails with `Column 'a' not found in schema`. The `$` spelling also keeps working in PL/pgSQL bodies, where its substitution is literal-aware: a `$1` inside `'a string'`, a `-- comment` or a `$tag$…$tag$` block is data, not a placeholder. **Through 4.11.0, `CALL` ran the body only on the simple-query / MySQL / REPL / embedded `execute()` path**: over the PostgreSQL *extended* protocol (psycopg with server-side bind, JDBC, sqlx, Drizzle, node-postgres) and through the REST/BaaS layer it was a silent no-op that reported one affected row, and `CALL nonexistent_proc()` reported success. Both paths now share one implementation; `CALL` reports 0 rows affected and errors if the procedure does not exist. One limitation remains: on the **embedded API and the REPL**, a `CALL` inside an explicit `BEGIN` is refused with an error (the body would re-enter the executor and deadlock on the global transaction lock) — issue it outside the transaction. A `BEGIN` over the PG or MySQL wire is a per-session transaction and is unaffected
- **`MERGE INTO`** (PostgreSQL 15 syntax): `MERGE INTO target [AS t] USING source [AS s] ON … WHEN MATCHED [AND …] THEN UPDATE SET … | DELETE | DO NOTHING`, `WHEN NOT MATCHED [BY TARGET] [AND …] THEN INSERT … | DO NOTHING`, `WHEN NOT MATCHED BY SOURCE …`, and `RETURNING` with `merge_action()`. The source is a table, a subquery, `VALUES` or a CTE; the target is a base table (a view is refused with `42809`). One statement is one unit: a failure in any action undoes all of them, and a target row that a second source row would change is the PostgreSQL error `21000`. Each action runs as the ordinary `INSERT`, `UPDATE` or `DELETE` of one row, so constraints, foreign keys, defaults, serial columns, indexes and branches behave as they do for those statements. The command tag is `MERGE n`. ⚠️ A subquery inside `ON`, a `WHEN` condition, `SET` or `VALUES` is refused (`0A000`): compute it in the `USING` source. `MERGE BRANCH` is a different statement.
- **SQL cursors**: `DECLARE name [BINARY] [INSENSITIVE] [[NO] SCROLL] CURSOR [WITH | WITHOUT HOLD] FOR query`, `FETCH` and `MOVE` in every direction (`NEXT`, `PRIOR`, `FIRST`, `LAST`, `ABSOLUTE n`, `RELATIVE n`, `FORWARD [n | ALL]`, `BACKWARD [n | ALL]`, `n`, `ALL`), `CLOSE name | ALL`, and `pg_cursors`. A cursor belongs to the session that declared it (the embedded handle is a session of its own). Without `HOLD` it needs a transaction block (`25P01` otherwise) and ends with it; `WITH HOLD` survives `COMMIT` and goes with the `ROLLBACK` of its transaction, `DISCARD ALL` or the end of the session. ⚠️ `DECLARE` runs the query once and keeps the whole result — every cursor is insensitive, and the result is bounded by `[session] cursor_max_rows` (default 100000; `54000` beyond it). A `FETCH` under a role or tenant other than the declaring one is refused (`42501`). `ROLLBACK TO SAVEPOINT` does not close cursors declared after the savepoint, and `BINARY` is recorded but rows are sent in the format the client asks for.
- **Failed transactions**: an error inside an explicit `BEGIN` **aborts the whole transaction** — PostgreSQL's aborted-transaction-block semantics, enforced by the engine rather than only by the PG wire handler, so the **embedded API, the REPL, the session API and the PostgreSQL wire** all behave the same way. Every following statement that reaches the transaction is refused with SQLSTATE `25P02` (`current transaction is aborted, commands ignored until end of transaction block`) until the block ends. **Statements that never reach the transaction are not refused**, and that set is not exhaustive: the pre-parse utility family (`SET` / `RESET`, `SET CONSTRAINTS`, `search_path`, `PRAGMA`, and the `VACUUM` / `REINDEX` / `CREATE DOMAIN` no-ops) is answered before the statement ever reaches the transaction — PostgreSQL refuses them — as are `SHOW` and `DISCARD` on the PostgreSQL wire, and the column-aware text read `query_with_columns` / `query_with_schema` (the REST layer's reader), which does not attach the embedded transaction at all and so returns committed-only rows with `Ok` inside an aborted block. Separately, the **MySQL listener keeps MySQL's own statement-level semantics** — a failed statement does NOT abort the block, so `BEGIN; bad; good; COMMIT;` commits `good`, exactly as InnoDB does (with one gap: rows the failed statement had already staged before failing are not discarded). On the **embedded API** `COMMIT` / `db.commit()` / `Transaction::commit()` rolls the transaction back and returns an error — nothing is committed, and a caller with no command tag to read cannot mistake a discarded transaction for a successful one; the **PostgreSQL wire** keeps answering such a `COMMIT` with the `ROLLBACK` command tag and no error, exactly as PostgreSQL does. `ROLLBACK` always succeeds, and `ROLLBACK TO SAVEPOINT s` is the one statement allowed through: it recovers the block and keeps the work that preceded the savepoint (this now works over the PG wire too, tagged `ROLLBACK`). Savepoints are **per transaction** (v4.41.0): they are destroyed at `COMMIT` and at `ROLLBACK`, exactly as PostgreSQL destroys them, and one connection can never see, `RELEASE` or `ROLLBACK TO` another connection's savepoint — two sessions may hold savepoints with the same name at the same time. A name that is not established in the **current** transaction is `3B001 invalid_savepoint_specification`. The whole family (`SAVEPOINT` / `RELEASE` / `ROLLBACK TO SAVEPOINT`) also works over the **extended query protocol**, so drivers that prepare server-side (Prisma nested transactions, JDBC `setSavepoint`) reach it. Before v4.41.0 the stack was process-wide and survived the transaction, so a stale savepoint could inject a dead transaction's write set into a live one
- **SQL session identity**: `current_user`, `session_user`, `current_role` and `current_setting('session_authorization')` report the login the connection actually authenticated with — the PostgreSQL-wire startup `user` (published only *after* authentication; a startup packet with no `user` is now refused with `08P01`), the MySQL login user (authenticated like the PostgreSQL one; under `--auth trust` either name is asserted by the client, never proved), the name passed to `create_session()` on the embedded API, or `heliosdb` for a session-less embedded call. Through 4.33 every one of them was a hard-coded literal — and two different literals, so `current_user` and `session_authorization` contradicted each other — which made `DEFAULT current_user` audit columns and `WHERE owner = current_user` predicates silently wrong. `SHOW session_authorization` answers the same name on the PG wire. Since 5.0 this identity is also what privileges are checked against, and `SET ROLE` / `SET SESSION AUTHORIZATION` switch it (see `docs/compatibility/privileges.md`); in 4.34–4.42 they were refused and nothing was enforced. The catalog's ownership columns (`pg_tables.tableowner`, `pg_class.relowner`) still report the bootstrap role, so `WHERE tableowner = current_user` no longer matches
- **Privileges**: `GRANT` / `REVOKE` are enforced on every route — tables, views, columns, sequences, functions and procedures, schemas and databases; ownership (DDL needs the owner, the creator owns what it creates, `ALTER … OWNER TO`); role membership (`GRANT role TO role`, `INHERIT` / `NOINHERIT`, `WITH ADMIN OPTION`); `WITH GRANT OPTION` and `REVOKE … CASCADE`; `SET ROLE` / `RESET ROLE` / `SET SESSION AUTHORIZATION`; `has_table_privilege` and its siblings. A refusal is SQLSTATE `42501` (`permission denied for table t`), and 1142 / 1044 in MySQL's wording on the MySQL wire. The embedded API is not a role and is not restricted; neither is a login that names no role in the catalog (the account given at start, or any name on a `trust` listener). ⚠️ `ALTER DEFAULT PRIVILEGES` and `SECURITY DEFINER` routines are not implemented (a routine runs with its caller's rights). See [privileges](docs/compatibility/privileges.md)
- **Materialized views**: `CREATE` / `REFRESH MATERIALIZED VIEW`, staleness tracking (`\dmv`, `pg_mv_staleness()`)
- **MVCC transactions**: **snapshot isolation**, with first-committer-wins write-write conflict detection (SQLSTATE `40001`). `READ COMMITTED` re-snapshots per statement; `REPEATABLE READ` takes one snapshot per transaction. ⚠️ **`SERIALIZABLE` is accepted as a name but served as snapshot isolation** — conflict validation sees only the transaction's *write* set, no read set is tracked anywhere in the engine (no SSI), so `SERIALIZABLE` is byte-identical to `REPEATABLE READ` and **does not prevent write skew**: two transactions can each read the rows the other is about to change and both commit. Requesting it raises a wire `WARNING` naming the anomaly; set `[storage] serializable_policy = "error"` to refuse the level outright rather than downgrade it. Real SSI is not implemented. ⚠️ **DDL is not transactional** — `BEGIN; DROP TABLE orders; ROLLBACK;` destroys the table permanently, and a `CREATE TABLE` inside a rolled-back transaction survives; only the DML in the block is undone. Run schema changes outside an explicit transaction, and take a dump or a branch before a destructive migration. `ALTER TABLE … ADD COLUMN` with a stable default (a literal, or an expression of stable functions) rewrites no row and takes one atomic catalog write at any table size; a volatile default rewrites every row in one atomic write, up to `[storage] max_atomic_rewrite_bytes` (default 256 MiB, `54000` above it)
- **COPY (PostgreSQL wire)**: `COPY … FROM STDIN` / `TO STDOUT` in text and CSV — works with `psql \copy` and high-throughput PG→Nano bulk migration
- **JSONB**: `->`, `->>`, `@>`, `?` operators
- **Full-text search**: `tsvector`, `tsquery`, `@@`, `ts_rank_cd`, `CREATE INDEX ... USING gin` (see [FTS scope](docs/compatibility/fts.md))
- **Keyset & deep pagination**: row-constructor comparison `WHERE (col, id) < ($1, $2)`, indexed `LIMIT … OFFSET`, and top-K sort — all five measured shapes hold flat at `17.5–26.3 µs` at `depth = 9,000` (see [Pagination](#pagination--constant-time-at-any-depth))
- **Foreign keys**: CASCADE, SET NULL, RESTRICT, deferred/audit/off validation modes, `NOT ENFORCED` constraints
- **Triggers**: trigger functions run. `CREATE TRIGGER … EXECUTE FUNCTION f(args)` fires row-level `BEFORE` and `AFTER` triggers for `INSERT`, `UPDATE [OF cols]` and `DELETE`, and statement-level `BEFORE` and `AFTER` triggers for those and for `TRUNCATE`, with `WHEN (…)`, several events per trigger and name-order firing, on every route (embedded `execute` and `execute_params`, the PostgreSQL simple and extended protocols, the MySQL wire, REST, `INSERT … SELECT`, `ON CONFLICT`, `RETURNING`, procedures, foreign-key actions). The function is PL/pgSQL: it reads `NEW.col` / `OLD.col`, assigns `NEW.col := …` in a `BEFORE` row trigger, has `TG_OP`, `TG_NAME`, `TG_WHEN`, `TG_LEVEL`, `TG_TABLE_NAME`, `TG_TABLE_SCHEMA`, `TG_NARGS` and `TG_ARGV[n]`, returns `NEW`, `OLD` or `NULL` (a `BEFORE` row trigger returning `NULL` skips the row), and may run SQL, which joins the firing statement's transaction and fires further triggers (64 levels at most). `RAISE EXCEPTION` fails the statement (`P0001` or the given SQLSTATE) and nothing of it stays; `RAISE NOTICE` reaches a PostgreSQL client. `CREATE OR REPLACE TRIGGER`, `DROP TRIGGER [IF EXISTS] name [ON table]`, `ALTER TABLE … ENABLE | DISABLE TRIGGER name | ALL | USER` and `ALTER TRIGGER … RENAME TO` work; a replaced function takes effect at once and a function a trigger runs cannot be dropped without `CASCADE`. MySQL (`FOR EACH ROW …`, `SET NEW.col`, `SIGNAL`) and SQLite (`BEGIN … END`, `WHEN`, `RAISE(ABORT, …)`, `RAISE(IGNORE)`) inline bodies run too. `information_schema.triggers`, `pg_trigger` and `hdb_triggers` list them. Limits: `INSTEAD OF` triggers on views, constraint/deferrable triggers and `REFERENCING` transition tables are refused at `CREATE TRIGGER` (`0A000`); local variables in a trigger function use the `$name` form, as in procedures; in a `BEFORE INSERT` trigger a generated key the statement did not supply is still `NULL`; a script that holds an inline body between other statements is split at the right semicolons. A dump (SQL and binary) carries the triggers and the functions they run and restores them after the rows, so restored rows do not fire them. A trigger created before 5.0 has no function recorded: when exactly one function of the database does what the trigger's stored `BEFORE INSERT` row rewrite does, the trigger is converted to run that function when the database is opened; any other such trigger behaves as it did (only the row rewrite applies) until it is re-created with `CREATE OR REPLACE TRIGGER`. The server lists both kinds in a warning when it opens the database.
- **Row-Level Security**: Per-tenant data isolation via policies
- **EXPLAIN**: Cost-based optimizer, ANALYZE, JSON/XML/YAML output
- **Code-graph** *(opt-in, `--features code-graph`)*: tree-sitter-backed AST index + `lsp_definition` / `lsp_references` / `lsp_call_hierarchy` / `lsp_hover` as Rust API & SQL table functions — see [code-graph overview](docs/code_graph/overview.md)
- **REST `/rest/v1/rpc/<fn>`**: invokes stored functions and procedures under caller `EXECUTE` privileges (replacing the earlier 501 stub)
- **AI & hybrid search SQL**: `embed`, `generate`, `hdb_hybrid_search`, and preview-only self-driving optimizer plans (outbound/local calls require explicit `[ai]` provider configuration)
- **Backup/Restore**: Compressed dumps (zstd/gzip/brotli)
- **Import/Export**: CSV, JSON, JSONL, Parquet, Arrow, SQL
- **Audit logging**: tamper-evident trail (SHA-256 hash chain, `heliosdb-nano audit verify`; see docs/guides/audit.md)
- **Encryption**: AES-256-GCM at rest, FIPS 140-3 mode — see [what is and isn't encrypted](#encryption-at-rest) before relying on it
- **Unix domain socket listeners** for both PostgreSQL (`--pg-socket-dir /tmp`) and MySQL (`--mysql-socket /tmp/heliosdb.sock`) — PHP `mysqli` / WordPress embedded-mode and libpq defaults work out of the box. The PostgreSQL UDS enforces the same `AuthManager` as the TCP listener; the MySQL UDS asks for the same credential, sent as it is on the local socket (see [MySQL and Unix-socket authentication](#mysql-and-unix-socket-authentication))

## Architecture

| Layer | Technology |
|-------|-----------|
| Storage engine | RocksDB (LSM-tree) |
| Columnar format | Apache Arrow |
| SQL parser | sqlparser-rs |
| Vector index | HNSW + Product Quantization |
| Wire protocols | PostgreSQL v3, MySQL v10 |
| HTTP server | Axum |
| Encryption | AES-256-GCM, AWS-LC FIPS |

## Encryption at rest

Set `[encryption] enabled = true` (off by default) and supply a key via
`[encryption.key_source]`. Values are sealed with AES-256-GCM.

**Encrypted.** Every row image written through any SQL, wire-protocol or library route — the
live row, its MVCC version history, row-id counters, the logical WAL entries that carry those
rows, branch row overlays, materialized-view delta records, the catalog (table schemas, index
definitions, sequences, roles and ACLs) and durable index snapshots. This holds on every write
route: autocommit, batch/`COPY`, explicit and session transactions, WAL replay, `RENAME TABLE`
and `MERGE BRANCH`.

**HNSW graph snapshots are not written at all** on an encrypted store: the graph library can only
write plaintext files, and a graph dump holds every vector. Each HNSW index is instead rebuilt
from its sealed rows at **every** open for the default in-process backend, so open time grows with the size of those vector indexes
(each rebuild is logged at INFO with its row count and duration). Graph dumps an unencrypted run
left in `<data_dir>/hnsw_snapshots/` are deleted at the first encrypted open — deleted, not
erased: their bytes can remain in free disk blocks until overwritten, so a store that held
vectors before encryption was enabled still needs the underlying disk wiped to be rid of them.

**Not encrypted — read this before relying on it:**

| Not sealed | Why it matters |
|---|---|
| **RocksDB keys** | Table names, column names, row ids, timestamps and branch ids are visible on disk. Only *values* are sealed |
| **Column sidecars for non-default `STORAGE` modes** (`col:`, `colz:`, `colp:`, `dict:`, `cas:`) | For a column declared `STORAGE COLUMNAR`, `DICTIONARY` or `CONTENT_ADDRESSED`, the row holds only a reference and the payload lives in a sidecar in the clear. With `time_travel` on (the default) the sealed version copy still holds the value; with time travel **off** there is no sealed copy anywhere |
| **Opt-in persistent HNSW/PQ graph records** (`--features vector-persist`, `__vidx:` metadata, adjacency, vector and PQ-code records) | These graph values remain unsealed, including vector payloads. The new authoritative `row_image:` overlays are sealed with the engine key, but that does not seal the older graph representation. Use disk encryption for this backend until the tracked graph-encryption gap is resolved |
| **Backup dumps** (`[dump]`, `--dump-on-shutdown`, `--dump-schedule`) | Written unencrypted; protect the dump directory separately |
| **Data written before enabling encryption** | Existing values are read as-is and never rewritten. Enabling encryption seals *new* writes; it does not retroactively seal an existing database |
| **The replication link** | A physical standby receives the primary's write groups verbatim: sealed values stay sealed (the standby needs the same key), and RocksDB keys and the replication token travel inside the link. Over TLS (`--replication-tls` / `--primary-tls`, required for a remote standby) the link is encrypted; plaintext stays on loopback unless `--allow-insecure-replication-remote` |

**Wrong-key protection.** A sentinel is sealed at first open and verified strictly on every
subsequent open, so a wrong or rotated key is refused up front rather than silently yielding
unreadable rows. Opening an encrypted directory with encryption *disabled* is refused for the
same reason. A pre-existing database without a sentinel gains one only after the configured key
is shown to open data that is already there — an ambiguous database is refused rather than
stamped with a key that might be wrong.

**Key rotation is not implemented.** AES-256-GCM here uses a random 96-bit nonce under a single
static key; NIST SP 800-38D caps random-nonce GCM at 2^32 invocations per key. High-volume
deployments should track write volume against that bound.

## High Availability

**Physical standby is enabled by default** — no feature flag needed. A standby is a read-only
**physical replica** of its primary: it applies the primary's RocksDB write groups verbatim, so its
data is identical to the primary's at the same sequence, and it serves read-only SQL while it applies.
Everything travels over **one replication connection** to the primary's `--replication-port`: the
bootstrap copy, the physical WAL, heartbeats and acknowledgements. Both nodes share one owner-only
32-byte token file:

```bash
install -d -m 700 /srv/nano   # owner-only parent of the data directories
head -c 32 /dev/urandom > replication.token && chmod 600 replication.token

# Primary: SQL on 5432, standbys on its replication port 5433
heliosdb-nano start --data-dir /srv/nano/primary --replication-role primary \
  --replication-port 5433 --replication-token-file replication.token

# Standby: --primary-host is the primary's REPLICATION port; an empty or absent
# data directory is bootstrapped from the primary, then followed
heliosdb-nano start --data-dir /srv/nano/standby --port 5442 --http-port 8081 \
  --replication-role standby --primary-host 127.0.0.1:5433 \
  --replication-token-file replication.token
```

- **Readiness**: `GET /ready` is 200 only while the standby is current (or briefly disconnected,
  `[replication] max_standby_lag`); on the PostgreSQL wire, `SELECT heliosdb_require_ready()`,
  `pg_is_in_recovery()`, `pg_last_wal_replay_lsn()` and `in_hot_standby` give HeliosDB Proxy the same
  answer. A primary's `/health` lists its standbys with their applied and durable positions.
- **Sync modes**: `[replication] sync_mode = "semi-sync"` makes a commit wait until `min_acks`
  standbys hold it durably, `"sync"` until they have applied it; `sync_timeout_ms` and
  `sync_timeout_action = "warn" | "fail"` decide what a commit does when they do not answer.
- **Remote standbys over TLS**: `--replication-tls` (with `--replication-tls-cert` /
  `--replication-tls-key`, or the PostgreSQL `--tls-cert` pair) lets the primary's replication port
  bind its `--listen` address; a standby reaches a non-loopback `--primary-host` over TLS by default,
  verified against `--primary-ca`. `--replication-tls-ca` adds mutual TLS. The token is still
  required. Plaintext over a network needs `--allow-insecure-replication-remote` (dev only).
- **Stays up**: a standby the primary refuses (another dataset, pruned WAL, wrong token) stays up in
  `needs_recovery`, refusing data reads with SQLSTATE 55000 that names the reason. It is rebuilt by
  starting it on a new, empty data directory. An interrupted bootstrap copy resumes where it
  stopped (the primary leases the snapshot for `[replication] snapshot_export_lease_secs`).
- **Online HA administration**: promote a running standby (`SELECT pg_promote(true, 60)` or
  `heliosdb-nano promote`), run a zero-data-loss planned switchover (`SWITCHOVER TO`), fence/unfence or
  demote a node for proxy-driven failover (`FENCE`, `UNFENCE`, `DEMOTE TO`), re-point standbys
  (`ALTER REPLICATION SET PRIMARY`), manage standby membership (`REMOVE`/`REFUSE`/`ADMIT STANDBY`),
  enable/disable primary replication (`ALTER REPLICATION SET ROLE PRIMARY | STANDALONE`), and tune
  `sync_mode` / `min_acks` / `max_standby_lag` online without restarts.
- **Current scope**: writes are never forwarded from a standby; key rotation is not supported while
  standbys are attached; a 4.41.x logical standby directory is not converted — rebuild it once.

Full guides: [docs/guides/physical-standby.md](docs/guides/physical-standby.md) and [docs/guides/ha-operations.md](docs/guides/ha-operations.md).

HA Cargo features:

| Flag | Description |
|------|-------------|
| `ha-tier1` | Physical standby, WAL archiving, online promotion, switchover, and fencing — **enabled by default** |
| `ha-full` | Convenience alias for `ha-tier1` |

Multi-primary replication is not implemented; **single-primary shard nodes** (`SHARD KEY`, `SHARD REFERENCE`, 16,384-slot maps, `heliosdb-nano shard`, and online `NSHRD001` slot transfers — see [docs/guides/shard-node.md](docs/guides/shard-node.md)) are shipped in v5.0.0. `SELECT * FROM hdb_features` (also under its older name `heliosdb_features`, or `\version` in the shell) lists what a binary contains.

```bash
cargo build --release --features ha-full    # everything
```

> **Tip — verify HA changes locally, not in CI**: the HA integration tests
> start real primary and standby daemons on loopback ports and wait on
> them, which is quick on a developer workstation but slow and flaky on
> the 2-CPU GitHub Actions runner. The release workflow gates on
> `cargo test --lib` only; if you're modifying anything under
> `src/replication/`, `src/storage/`, or the commit path, run the HA suites
> locally first (see [docs/guides/ha_testing.md](docs/guides/ha_testing.md)):
>
> ```bash
> cargo test --test physical_standby_serving --test physical_standby_sync \
>   --test physical_standby_refusals --test ha_integration --test replication_restart_gap
> ```

### Connection Routing & Load Balancing

For production deployments with multiple HeliosDB Nano instances, put **[HeliosProxy](https://github.com/HeliosDatabase/HeliosDB-Proxy)** in front — a standalone binary providing:

- Read/write splitting across primary + standbys
- Automatic failover with transaction replay (Oracle TAF-style) — on the Nano side this needs
  standby promotion, which is not available yet (plan phase P5)
- Connection pooling
- Health checks + circuit breakers
- TLS termination

### Recommended Production Setup

```
           ┌────────────────┐
    psql ─▶│                │──▶ HeliosDB Nano (primary, read+write; PostgreSQL, MySQL, HTTP)
           │  HeliosProxy   │──▶ HeliosDB Nano (standby, read-only; PostgreSQL)
           │                │──▶ HeliosDB Nano (standby, read-only; PostgreSQL)
           └────────────────┘
```

1. Deploy 1 primary + standbys. Standbys on other hosts replicate over TLS (`--replication-tls` on
   the primary, `--primary-ca` on each standby)
2. HeliosProxy in front for routing: it sends writes to the primary and reads to standbys whose
   `SELECT heliosdb_require_ready()` succeeds, with `pg_last_wal_replay_lsn()` for lag
3. Read-only queries load-balanced across ready standbys (standbys serve the PostgreSQL wire only;
   MySQL and REST go to the primary)

## Deploy

| Platform | Template |
|----------|----------|
| **Fly.io** | [deployment/flyio/](deployment/flyio/) |
| **Railway** | [deployment/railway/](deployment/railway/) |
| **Render** | [deployment/render/](deployment/render/) |
| **Docker** | [deployment/docker/](deployment/docker/) |

## Embedded Library (Rust)

For in-process use (no network, no daemon), add the crate as a dependency:

```toml
[dependencies]
heliosdb-nano = "5.0"
```

See **[the Rust API guide](https://docs.rs/heliosdb-nano)** for embedded usage and the [examples/](examples/) directory for working code.

## Building from Source

The `heliosdb-nano` binary builds with `cargo build --release`. Default features are `encryption + vector-search + ring-crypto + ha-tier1` — covers most embedded and single-node-server cases. Run `cargo info heliosdb-nano` (or `cargo metadata --no-deps --format-version 1 | jq '.packages[0].features'`) for the live list. Recipes for the non-obvious combinations:

```bash
# Default build — embedded + Postgres/MySQL wire + physical-standby HA.
cargo build --release

# Code-graph + MCP server (matches what heliosdb-codekb-mcp links).
# Adds tree-sitter parsers, _hdb_code_* tables, lsp_* APIs, and the
# JSON-RPC dispatcher for stdio / HTTP / WebSocket / SSE clients.
cargo build --release --features "code-graph,graph-rag,mcp-endpoint"

# In-process embedder (no external HTTP service for embeddings).
# Pulls fastembed-rs + ORT — adds ~30 MB to the binary. Needs Rust >= 1.92
# (the pinned ort 2.0.0-rc.15); the model downloads on first use.
cargo build --release --features "code-graph,code-embed"
# The ONNX Runtime ort downloads needs glibc >= 2.38 (Ubuntu 24.04, Debian 13,
# Fedora 39+, RHEL 10). On RHEL/AlmaLinux/Rocky 9, link Microsoft's release
# build (onnxruntime-linux-x64-1.24.x from github.com/microsoft/onnxruntime)
# instead, and keep its lib directory on LD_LIBRARY_PATH at run time:
ORT_LIB_PATH=/opt/onnxruntime-linux-x64-1.24.4/lib ORT_PREFER_DYNAMIC_LINK=1 \
  cargo build --release --features "code-graph,code-embed"

# FIPS 140-3 compliant crypto (AWS-LC FIPS Cert #4816, SHA-256, PBKDF2).
# `--no-default-features` is required to swap out ring-crypto.
cargo build --release --no-default-features \
  --features "fips,encryption,vector-search,ha-tier1"

# HA bundle — physical standby + A/B experiment routing.
cargo build --release --features "ha-full"
```

## SDKs & Integrations

Official client SDKs (Go, Python, TypeScript, Rust) and platform integrations (VS Code, Zapier, n8n, Retool, Make, AutoGen) live in a shared repository:

**[heliosdb-sdks](https://github.com/HeliosDatabase/HeliosDB-SDKs)** — works across HeliosDB-Nano deployments.

```bash
# JavaScript / TypeScript (Supabase-compatible fluent API)
npm install @heliosdb/client
```

```javascript
import { createClient } from '@heliosdb/client'
const db = createClient('http://localhost:8080', 'anon-key')
const { data } = await db.from('products').select('*').lt('price', 50)
```

## Agentic Operations (Claude Code, Codex CLI, MCP-aware tools)

**The canonical way for an AI agent to operate Nano is MCP**: build with
`--features mcp-endpoint`, create a role for the agent (`CREATE ROLE agent
LOGIN; GRANT SELECT, INSERT ON notes TO agent;`), then `claude mcp add
heliosdb -- heliosdb-nano mcp serve --data-dir ./mydata --role agent` (stdio;
the HTTP mount maps each bearer token to a role with `[[mcp.tokens]]`). Every
tool runs its SQL as that role — its grants, row-level security and
`current_user` apply — and the server refuses a role without LOGIN or a
superuser. Tool inputs (names, types, timestamps) are validated and quoted, a
query is one statement, results are capped (`truncated: true`), and errors
carry a code and a correlation id without naming objects the role may not see.
A role-bound session does not offer the branch tools or the in-process search
and graph tools, which work past the privilege checks. See the
`heliosdb-nano-mcp` skill for the catalog, the `[mcp]` policy and caps.

For any LLM that ingests a single reference file, [`docs/llms.txt`](docs/llms.txt)
condenses install, connect, the SQL dialect, vector operators, branch
sandboxes, time-travel, and the skill catalogue into one agent-readable page.

For agent deployments, set `profile = "agent"` in the config (see
[config.example.toml](config.example.toml)): group-commit writes plus
time-travel kept ON, so branchable sandboxes, `AS OF` queries, and vector
search all work out of the box.

HeliosDB-Nano also ships an **agentic-operations skill catalogue** — 19 SKILL.md files that give an LLM-driven coding agent a full A→Z catalogue of "verbs" for operating the database (install, connect, schema, DML, transactions, branches, time-travel, backup, vector, code-graph, graph-rag, MCP, server, tenant, deploy, observability, migrate).

```bash
# After git clone, Claude Code automatically picks up .claude/skills/ in this project.

# To install globally (~/.claude/skills/) so they apply in any project:
bash scripts/install-agent-skills.sh                # copy (default, frozen snapshot)
bash scripts/install-agent-skills.sh --symlink      # symlink (live updates)
```

Existing `~/.claude/skills/heliosdb-nano-*` directories are backed up to `*.bak.<unix-ts>` before being overwritten in either mode.

**Installed via `cargo install` (no git checkout)?** The skill files ship *inside* the published crate, so they are already on disk in cargo's registry cache — but `scripts/install-agent-skills.sh` is **not** packaged. Deploy them straight from the cache. The catalogue is plain [Anthropic `SKILL.md`](https://agentskills.io), so the same files also work in **OpenCode** and **OpenAI Codex**, which scan their own global skill dirs:

```bash
# Skills bundled inside the crate you installed (newest cached version):
SRC=$(ls -d ~/.cargo/registry/src/*/heliosdb-nano-*/.claude/skills 2>/dev/null | sort -V | tail -1)
echo "Deploying skills from: $SRC"

# Claude Code + OpenCode read ~/.claude/skills/ ; Codex + OpenCode read ~/.agents/skills/
for DEST in ~/.claude/skills ~/.agents/skills; do
  mkdir -p "$DEST"
  cp -r "$SRC"/heliosdb-nano-* "$DEST"/
  cp -r "$SRC"/_index "$DEST"/heliosdb-nano-_index   # verb-map + feature-matrix (reference docs, not a skill)
done
```

| Agent | Global skill dir(s) it scans | Notes |
|-------|------------------------------|-------|
| **Claude Code** | `~/.claude/skills/` | Auto-discovered at next session start. |
| **OpenCode** | `~/.claude/skills/`, `~/.agents/skills/`, `~/.config/opencode/skills/` | Loaded on demand via the native `skill` tool; if your permission policy is `ask`/`deny`, allow that tool. |
| **OpenAI Codex** | `~/.agents/skills/` (personal), `.agents/skills/` (per-repo, team), `/etc/codex/skills/` (admin). The Codex CLI also scans `~/.codex/skills/`. | Auto-selected by `description`, or invoke `/skills` / `$heliosdb-nano-…`. Restart Codex if new skills don't appear. |

The cache path exists once cargo has extracted the crate (`cargo install` does this). If cargo GC'd it, run `cargo fetch heliosdb-nano` or reinstall. To pin a specific version instead of newest-cached, replace the `SRC=` glob with `…/heliosdb-nano-<version>/.claude/skills`. The `_index` folder has no `SKILL.md`, so OpenCode/Codex ignore it as a skill (it stays available as reference docs).

| Skill | What it covers |
|-------|---------------|
| `heliosdb-nano-overview` | Top-level navigation; routes to the domain skills |
| `heliosdb-nano-install` | crates.io, source, feature flags (code-graph, mcp-endpoint, fips, ha-full…) |
| `heliosdb-nano-connect` | Embedded library, REPL, PG wire, MySQL wire, Python sqlite3 drop-in, TLS |
| `heliosdb-nano-schema` | DDL: tables, indexes (B-tree + HNSW), views; triggers (they run their function), and what user-defined functions can and cannot do |
| `heliosdb-nano-query` | DML, parameter styles (`?` `$1` `:name` `@name`), `ON CONFLICT`, `RETURNING` |
| `heliosdb-nano-transactions` | BEGIN/COMMIT/ROLLBACK, savepoints, bulk-load patterns |
| `heliosdb-nano-branches` | Fork-test-discard sandboxes: `CREATE/USE/DROP DATABASE BRANCH`, `AS OF` forks |
| `heliosdb-nano-time-travel` | `SELECT … AS OF TIMESTAMP '…'`, `\snapshots` |
| `heliosdb-nano-backup` | `dump`/`restore`, compression, append, partial restore, `--dump-schedule` |
| `heliosdb-nano-vector` | HNSW indexes, `<-> <#> <=>` operators, hybrid search |
| `heliosdb-nano-code-graph` | AST symbol index, LSP queries, git hook (`code-graph` feature) |
| `heliosdb-nano-graph-rag` | Knowledge graph + RAG ingest pipeline (`graph-rag` feature) |
| `heliosdb-nano-mcp` | MCP server, 17-tool catalog, stdio/HTTP/WS (`mcp-endpoint` feature) |
| `heliosdb-nano-server` | Daemon, TLS, auth, HA tier 1/2/3, user management |
| `heliosdb-nano-tenant` | Multi-tenant isolation modes, tiered plans, RLS policies |
| `heliosdb-nano-deploy` | Docker, Fly.io, Railway, Render, systemd template |
| `heliosdb-nano-observability` | Tracing, slow-query log, `/health`, `\stats`, `\optimize`, `\indexes` |
| `heliosdb-nano-migrate` | sqlite3 / Postgres / MySQL drop-in checklists |
| `heliosdb-nano-merge-validation` | This repo's 8-phase pre-merge validation methodology (contributors) |

Lookups: [`.claude/skills/_index/verb-map.md`](.claude/skills/_index/verb-map.md) (every CLI flag / REPL meta-command / public Rust API method / MCP tool) · [`.claude/skills/_index/feature-matrix.md`](.claude/skills/_index/feature-matrix.md) (cargo feature ↔ skill).

## Documentation

In-repo guides (`docs/`):

- [Upgrade between Nano versions](docs/guides/upgrade.md)
- [Database management — `CREATE` / `DROP DATABASE`](docs/guides/database_management.md)
- [Authentication — SCRAM-SHA-256, trust, password, TLS](docs/guides/authentication.md)
- [`information_schema` compatibility](docs/compatibility/information_schema.md)
- [SQLite drop-in tutorial](docs/guides/sqlite_drop_in_tutorial.md)
- [REPL demo](docs/guides/repl_demo.md)
- [Physical standby (HA)](docs/guides/physical-standby.md) · [HA testing](docs/guides/ha_testing.md) · [Replication history guard](docs/guides/replication-history-guard.md)
- [Audit logging](docs/guides/audit.md)
- [Tracing guide](docs/TRACING_GUIDE.md)
- [Full-text search](docs/compatibility/fts.md) · [PL/pgSQL compatibility](docs/compatibility/plpgsql.md) · [SQLite compatibility](docs/compatibility/sqlite.md)
- [Code-graph overview](docs/code_graph/overview.md)

Hosted docs:

- [Getting Started](https://heliosdb.com/nano.html)
- [API Explorer (Swagger UI)](http://localhost:8080/docs) — when running locally
- [vs Supabase](https://heliosdb.com/vs-supabase.html)
- [vs Firebase](https://heliosdb.com/vs-firebase.html)
- [vs PostgreSQL](https://heliosdb.com/vs-postgresql.html)
- [vs SQLite](https://heliosdb.com/vs-sqlite.html)
- [Migrate from MySQL](https://heliosdb.com/migrate-mysql.html)

## License

[Apache-2.0](LICENSE) — Apache License, Version 2.0

If Nano saves you a Postgres container, a ⭐ on [GitHub](https://github.com/HeliosDatabase/HeliosDB-Nano) helps others find it.
