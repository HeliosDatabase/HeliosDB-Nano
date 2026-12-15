<p align="center"><img src="docs/assets/heliosdb-v5-header.jpg" alt="HeliosDB v5" width="100%"></p>

# HeliosDB Nano

[![Crates.io](https://img.shields.io/crates/v/heliosdb-nano.svg)](https://crates.io/crates/heliosdb-nano)
[![Downloads](https://img.shields.io/crates/d/heliosdb-nano.svg)](https://crates.io/crates/heliosdb-nano)
[![Latest release](https://img.shields.io/github/v/release/HeliosDatabase/HeliosDB-Nano)](https://github.com/HeliosDatabase/HeliosDB-Nano/releases/latest)
[![Tests](https://github.com/HeliosDatabase/HeliosDB-Nano/actions/workflows/tests.yml/badge.svg)](https://github.com/HeliosDatabase/HeliosDB-Nano/actions/workflows/tests.yml)
[![Documentation](https://docs.rs/heliosdb-nano/badge.svg)](https://docs.rs/heliosdb-nano)
[![GitHub stars](https://img.shields.io/github/stars/HeliosDatabase/HeliosDB-Nano?style=social)](https://github.com/HeliosDatabase/HeliosDB-Nano/stargazers)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

**A single self-contained binary (~71 MB, ~28 MB download) or embeddable Rust crate unifying transactional SQL (SQL:2023 + PostgreSQL 18), native HNSW/PQ vector search, BM25 full-text search, copy-on-write branching, BaaS, and physical replication — speaking PostgreSQL, MySQL, and HTTP/PostgREST simultaneously.**

[Why Nano v5](#key-differentiators--features) · [How It Compares](#how-it-compares) · [Benchmarks (v5.2.1)](#benchmarks--proven-oltp--embedded-superiority-v521) · [Quickstart](#quickstart) · [Deployment Profiles](#3-choose-a-deployment-profile) · [Agent Skills Bundle](#4-deploy-the-agent-skills-bundle--mcp) · [Documentation Index](#documentation--feature-reference) · [Release Notes](docs/release-notes/v5.2.1.md)

---

## Key Differentiators & Features

- **Triple-Protocol Engine in One Process:** PostgreSQL wire (`psql`, `psycopg2`, `pgx`, Prisma, Drizzle, JDBC), MySQL wire (`--mysql`, `mysql2`, WordPress/PDO with shared roles & `caching_sha2_password`), and HTTP (`8080`: PostgREST, `/auth/v1`, `/realtime/v1`, Hrana/libSQL `/v2/pipeline`) all query and mutate the same ACID store — or embed cleanly via Rust (`heliosdb-nano = "5.2"`).
- **Adaptive OLTP Concurrency & `nano-lgwr` Group Commit:** Dynamic `DirectRedoLgwr` (`"nano-lgwr"`), write-combiner stripes, and L3-CCX PG-wire I/O shards scale from `c=1..128+` and hibernate at zero CPU when idle, with safe persistent server defaults (`durable_commit = on`, `result_cache = off`) out of the box and `--profile` / `--durable` / `--no-durable` / `SET result_cache` controls. Verified on official `pgbench` (`v5.2.1`): **15/15 (`100%`)** durable `de_bench_1m` wins vs. PG 18.4 (cold `M3` **`0.599 ms`**, `M4` **`16,271 q/s`**, `M5` **`10,556–11,057 q/s`**, `M8 nextval c=32` **`2,559 tps`**), **13/14 (`92.9%`)** durable `-s 10` matrix wins vs. normal & tuned PG 18.4 (up to **`8.25×` PG 18.4** / **`14.93×` PG 19.0** TPC-B at `c=128`; **4/4** `sync_off`), and **57/57** PG-Wire release gate checks verified ([`docs/benchmarks/RELEASE_5_2_1.md`](docs/benchmarks/RELEASE_5_2_1.md) · [`RELEASE_5_2_0.md`](docs/benchmarks/RELEASE_5_2_0.md)).
- **SMFI 3.0 Zero-DDL Indexing & Per-Column Storage:** Self-maintaining Bloom, ZoneMap, and hash accelerators speed up unindexed lookups automatically (`pg_stat_smfi`), alongside Zstd, `STORAGE DICTIONARY` / `COLUMNAR` / `CAS`, and live `EXPLAIN (STORAGE)`.
- **Zero-Tax `O(1)` Git-Like Branching & Time Travel:** Fork `1` or `100+` isolated sandboxes in `~0.45 ms` each (`CREATE [SOFT|HARD|EAGER|ADAPTIVE|EPHEMERAL] BRANCH … AS OF`, `ALTER BRANCH … DETACH`, `SET branch_mode`) while `main` sustains **`~1.00×` full OLTP speed (`~62.7k TPS` at `c=8` with `100` live branches)** — zero Dolt-style Merkle write tax on `main`, zero Neon/Xata per-branch compute VMs — with live/HWM telemetry in `SHOW BRANCHES`, SQL 3-way `MERGE BRANCH`, `hdb_branch_diff`, and `AS OF` history ([branching guide](docs/guides/branching.md) · [modes guide](docs/guides/branching-modes.md) · [competitor comparison](docs/guides/branching-comparison.md)).
- **Native Persistent Vectors (`0 B` RAM, `32×` PQ Savings) & BM25 FTS:** Run in-RAM `float32` HNSW or persistent RocksDB PQ-HNSW (`ProductPersistent` with **0 B pinned index RAM**), combined in one query with relational filters and `tsvector`/`ts_rank_cd` full-text scoring — zero extensions.
- **Constant-Time Deep Pagination:** Indexed keyset seeks (`WHERE id > $1`) scale `O(log N)` across any table size (`10M+` rows); ART dense-PK `LIMIT … OFFSET` stays `O(1)` up to `2M` rows (**0.51 ms** at `OFFSET 999,990` on 1M rows; **17.5–26.3 µs** embedded across all 5 shapes in [pagination guide](docs/guides/pagination.md)).
- **Built-in BaaS, 3-Level Multi-Tenancy & Enforced Security:** JWT `/auth/v1`, `/rest/v1` CRUD, `/rest/v1/rpc/:fn`, Realtime WebSockets; `SharedSchema+RLS`, `SchemaPerTenant`, `DatabasePerTenant`; full server-side `GRANT`/`REVOKE` & Row-Level Security (`CREATE POLICY`) enforced across **PG wire, MySQL wire, HTTP REST/Realtime, MCP, and physical standbys**; opt-in operator-key AES-256-GCM encryption at rest (+ FIPS 140-3 build) and hash-chained audit logs.
- **Scale-Up HA & 16,384-Slot Sharding:** Default-enabled physical standbys (`SWITCHOVER TO`, online `pg_promote`), horizontal 16,384-slot `SHARD KEY` clusters, and `HeliosProxy` read/write & shard routing (`50,000 qps` `-S` / `9,465 tps` OLTP on 3 shards).
- **Agent-Native Operations:** Built-in role-governed MCP server (`heliosdb-nano mcp serve`), AST code-graph + Graph-RAG, single-file [`docs/llms.txt`](docs/llms.txt), and **19 bundled `SKILL.md` skills** for Claude Code, Codex CLI, and OpenCode.

### How It Compares

Competitor columns reflect documented defaults as of 2026-10:

| Capability | HeliosDB Nano | SQLite | DuckDB | PGlite | Postgres + pgvector |
|---|---|---|---|---|---|
| Wire protocols | PG + MySQL + HTTP | None (library) | None (library/CLI) | PG (add-on proxy) | PostgreSQL |
| Vector search | Built-in HNSW & PQ | Extension (`sqlite-vec`) | Extension (`vss`) | Bundled `pgvector` | Extension |
| Full-text search | Built-in BM25 (`tsvector`) | FTS5 | Extension | Postgres FTS | Postgres FTS |
| Branching / time travel | Yes (`O(1)` zero-tax @ 100+ branches, 3-way `MERGE`, `AS OF`) | No | No | No | Managed vendors only |
| Embedded + Server | Both (1 binary / crate) | Embedded only | Embedded only | Embedded / WASM | Server only |
| HA & 16K-slot sharding | Built-in physical + shard | Add-ons | No | No | Replication + Citus |
| Built-in BaaS & MCP | Yes (`/auth`, `/rest`, MCP) | No | No | No | Separate stack |
| License | Apache-2.0 | Public domain | MIT | Apache-2.0 / PG | PostgreSQL |

## Benchmarks — Proven OLTP & Embedded Superiority (`v5.2.1`)

**HeliosDB-Nano `v5.2.1` decisively outperforms tuned PostgreSQL 18.4 and 19.0 both over TCP (`Commit-Sync ON`, `result_cache = off` by default) and embedded in-process** — winning **15 / 15 (`100%`)** 1M-row `de_bench_1m` workloads, **13 / 13 (`100%`)** durable live `pgbench -s 10` OLTP & read categories, **4 / 4 (`100%`)** `sync_off` OLTP categories, **36 / 36 (`100%`)** Wire `pg35` categories, and **35 / 35 (`100%`)** Embedded `pg35` categories.

### Server-to-Server PG-Wire (`pgbench -s 10` & `1M`-Row `de_bench_1m`)

| Workload (TCP PG-Wire, Identical Durability) | Nano `v5.2.1` | PG 18.4 Tuned | PG 19.0 Tuned | Nano Lead |
|---|---:|---:|---:|---:|
| **`pgbench` TPC-B (`c=32`, `sync_on`, simple / prepared)** | **`2,937` / `2,923 tps`** | `461` / `682 tps` | `337` / `377 tps` | **`6.37×` / `4.29×`** *(PG 19: `8.71×` / `7.75×`)* |
| **`pgbench` TPC-B (`c=64`, `sync_on`, prepared)** | **`3,207 tps`** | `601 tps` | `374 tps` | **`5.33×`** *(PG 19: **`8.57×`**)* |
| **`pgbench` TPC-B (`c=128`, `sync_on`, prepared)** | **`5,795 tps`** | `702 tps` | `388 tps` | **`8.25×`** *(PG 19: **`14.93×`**)* |
| **`pgbench -S` Point Reads (`c=1` / `c=128`)** | **`27,142` / `333,211 qps`** | `16,383` / `191,370 qps` | `16,368` / `190,506 qps` | **`1.66×` / `1.74×`** *(PG 19: **`1.75×`**)* |
| **`pgbench` `sync_off` (`c=64`, `--profile fast`)** | **`29,028 tps`** | `17,390 tps` | `17,230 tps` | **`1.67×`** *(`4/4` wins; init **`3.78 s`**)* |
| **`1M`-Row Mixed 80/20 (`M12`) & `UPDATE` (`M10`, `c=32`)** | **`15,620 ops/s` / `3,216 tps`** | `5,500 ops/s` / `1,253 tps` | — | **`2.84×` / `2.57×`** |
| **`1M`-Row `INSERT nextval()` (`M8`, `c=32`, `sync_on`)** | **`2,559 tps`** | `1,526 tps` | — | **`1.68×`** |
| **`1M`-Row Cold Scan (`M3`) & Range Top-K (`M5`, `sync_on`)** | **`0.599 ms` / `11,057 q/s`** | `38.67 ms` / `517 q/s` | — | **`64.6×` / `21.4×`** *(warm `M3`: **`110.6×`**)* |
| **Wire `pg35` (`36` SQL categories over TCP)** | **`36 / 36` wins (`291.3 µs`)** | `100%` trailed | — | **All `36` won** |

### In-Process Embedded (`pg35` — `35 / 35` Wins, `2.3×` to `1,054×` Faster)

Embedding `heliosdb-nano` directly inside your Rust/FFI process or AI agent eliminates TCP, wire serialization, and IPC round-trips altogether (**`35 / 35` faster** than local TCP PostgreSQL 18.4): **`INSERT single` `11.82 µs` (`1,054×`)**, **`DELETE point` `16.67 µs` (`793×`)**, **`UPDATE point` `32.27 µs` (`369.5×`)**, **`Aggregation` `3.77 µs` (`70.4×`)**, **`Point lookup` `6.79 µs` (`28.5×`)**.

*Sustained stress reliability (`v5.2.1`): **`0` failed transactions (`0.000%`)** across every `c=1..128` `pgbench -s 10` TPC-B and `1M`-row cell; **`89,733` txns (`1,495.59 tps`, `0` compaction/redo stalls)** in the 60s sustained `Commit-Sync ON` write gate; **`3,941`** lib unit tests + **`20`** RLS & **`9`** privilege test suites (`rls_wire`, `rls_physical_standby`, `privilege_wire`, `privilege_http`). Only remaining `sync_on` category where PG 18.4 leads: durable `pgbench -i -s 10` bulk init (`3.69–4.50 s` vs. `8.25 s`; `--profile fast` wins at **`3.78 s`**). Full reproducible reports & methodology: **[`RELEASE_5_2_1.md`](docs/benchmarks/RELEASE_5_2_1.md)** · **[`RELEASE_5_2_0.md`](docs/benchmarks/RELEASE_5_2_0.md)** · **[`RELEASE_5_1_0.md`](docs/benchmarks/RELEASE_5_1_0.md)** · **[`PERFORMANCE.md`](docs/PERFORMANCE.md)**.*

---

## Quickstart

### 1. Install

```bash
# Prebuilt binary (Linux x86_64/arm64 with glibc >= 2.39, macOS Apple Silicon; SHA-256 verified)
curl -fsSL https://raw.githubusercontent.com/HeliosDatabase/HeliosDB-Nano/main/scripts/install.sh | sh

# Docker (GHCR, required on older Linux distros or Alpine/musl; sets SCRAM auth + TLS)
docker run -d --name nano -p 5432:5432 -e HELIOSDB_PASSWORD=change-me \
  -v heliosdb_data:/data ghcr.io/heliosdatabase/heliosdb-nano:latest

# Cargo (CLI or embedded Rust dependency)
cargo install heliosdb-nano --locked   # or: cargo add heliosdb-nano
```

*All channels (`cargo-binstall`, manual tarballs, Windows `.zip`, feature flags, Fly.io/Railway/Render):* **[Install & Build Channels](docs/guides/install-channels.md)**.

### 2. Operate (Server, REPL, Wire Clients & SQL)

```bash
# Start multi-protocol server (PG :5432, MySQL :3306, HTTP/BaaS :8080; loopback trust default)
heliosdb-nano start --data-dir ./helios-data --mysql

# Connect with psql, mysql, curl, or attached REPL:
psql -h localhost -U helios
mysql -h 127.0.0.1 -P 3306 -u postgres
heliosdb-nano repl --data-dir ./helios-data --attach
# Or one-off scripted SQL (json / csv / markdown / table):
heliosdb-nano sql --data-dir ./helios-data -c "SELECT now();" --format json
```

```sql
CREATE TABLE docs (id UUID DEFAULT uuidv7() PRIMARY KEY, body TEXT, emb VECTOR(3));
CREATE INDEX ON docs USING hnsw (emb vector_cosine_ops);
INSERT INTO docs (body, emb) VALUES ('adaptive group commit', '[0.1,0.2,0.9]');

-- Hybrid vector + BM25 query, then fork an isolated agent sandbox:
SELECT id, body, emb <-> '[0.1,0.2,0.9]' AS dist FROM docs ORDER BY dist LIMIT 5;
CREATE BRANCH exp_1 FROM main AS OF NOW; USE BRANCH exp_1;
```

### 3. Choose a Deployment Profile

Persistent servers start in the `safe` durable posture out of the box (`durable_commit = on`, `result_cache = off`). Pick a workload profile via `--profile`, `HELIOSDB_PROFILE`, or `profile = "..."` in `heliosdb.toml`:

```bash
heliosdb-nano start --data-dir ./helios-data --profile oltp
heliosdb-nano config profiles                     # list effective settings; --toml <name> emits starter TOML
```

| Profile *(aliases)* | Workload Class | Key Settings *(Persistent Server)* |
|---|---|---|
| `safe` *(default)* | Strict durable OLTP / compliance | `sync` WAL, `durable_commit=on`, `result_cache=off`, `512 MiB` cache |
| `oltp` | High-concurrency OLTP (`pgbench`, SaaS, APIs) | `group_commit`, `durable_commit=on`, `1 GiB` cache, `256` conns, `result_cache=off` |
| `balanced` | General multi-writer apps with `AS OF` | `group_commit`, `time_travel=on`, keeps durable defaults |
| `read_heavy` (`read-heavy`, `web`) | Web, CMS, catalogs & dashboards | `group_commit`, `durable_commit=on`, `2 GiB` cache, `64 MiB` `result_cache`, `256` conns |
| `analytics` (`olap`, `htap`) | Reporting, wide joins & HTAP aggregates | `group_commit`, `durable_commit=on`, `2 GiB` cache, `4 GiB` join mem, `8` bg jobs |
| `vector` (`rag`) | High-recall HNSW/PQ vector & RAG | `group_commit`, `durable_commit=on`, `2 GiB` cache, `hnsw_m=32`, `ef=400`, PQ on |
| `agent` | AI coding agents & MCP sandboxes | `group_commit`, `time_travel=on` (`AS OF` branch anchors + tool loops) |
| `edge` (`low_memory`, `low-memory`) | Low-RAM containers, IoT & sidecars | `group_commit`, `durable_commit=on`, `64 MiB` cache, `16 MiB` memtable, `24h` retention |
| `fast` | CI / staging / crash-safe speed | `group_commit`, `time_travel=off`, `durable_commit=off` |
| `fast_ingest` (`fast-ingest`) | Rebuildable bulk imports & code-KB | `async` WAL, `lz4`, `durable_commit=off`, `2 GiB` cache, `256 MiB` memtable |

*Precedence: CLI flags (`--durable`, `--max-connections`, `--join-memory-limit-mb`, …) > explicit TOML keys > `--profile` / `HELIOSDB_PROFILE` > server defaults.* Full matrix & `pgbench` recipes: **[Deployment Profiles Guide](docs/guides/deployment-profiles.md)**.

### 4. Deploy the Agent Skills Bundle & MCP

HeliosDB-Nano bundles **19 [Agent Skills (`SKILL.md`)](https://agentskills.io)** inside the repo (`.claude/skills/`) and inside the crates.io package (`cargo install` cache):

```bash
# From a git clone (installs to ~/.claude/skills/; add --symlink for live updates):
bash scripts/install-agent-skills.sh

# Installed via Cargo (no git clone) -> Claude Code, Codex CLI & OpenCode:
SRC=$(ls -d ~/.cargo/registry/src/*/heliosdb-nano-*/.claude/skills 2>/dev/null | sort -V | tail -1)
for DEST in ~/.claude/skills ~/.agents/skills; do
  mkdir -p "$DEST" && cp -r "$SRC"/heliosdb-nano-* "$DEST"/ && cp -r "$SRC"/_index "$DEST"/heliosdb-nano-_index
done

# Register role-governed MCP server for Claude Code:
claude mcp add heliosdb -- heliosdb-nano mcp serve --data-dir ./helios-data --role agent
```

Full agent setup, MCP privileges, `profile = "agent"`, and all 19 skill descriptions: **[Agentic Operations Guide](docs/guides/agentic-operations.md)** · **[Single-file `docs/llms.txt`](docs/llms.txt)**.

---

## Documentation & Feature Reference

| Topic | Document | Summary |
|---|---|---|
| **Deployment Profiles** | [Workload Deployment Profiles](docs/guides/deployment-profiles.md) | 10 workload bundles (`oltp`, `read_heavy`, `analytics`, `vector`, `agent`, `edge`, `fast`, …), CLI/Docker/TOML precedence & `pgbench` guide |
| **Ecosystem & SDKs** | [Ecosystem Short Table Reference](docs/guides/ecosystem.md) | `HeliosDB-SDKs`, `Any2HeliosDB` (`a2h`), `HeliosProxy`, `Proxy-Plugins`, `CodeKB-MCP`, `@heliosdb/client` |
| **Branching** | [Git-Like Branching](docs/guides/branching.md) · [Modes Guide](docs/guides/branching-modes.md) · [vs. Dolt/Neon/Turso](docs/guides/branching-comparison.md) | `O(1)` zero-hook scaling (`100+` live branches, `0%` main slowdown), 5 online modes (`SOFT`/`HARD`/`EAGER`/`ADAPTIVE`/`EPHEMERAL`), live/HWM stats, 3-way `MERGE` |
| **Multi-Protocol Wire & CLI** | [Triple Compatibility — Same Data, Any Client](docs/guides/triple-compatibility.md) | `psql`, `mysql`, REPL/`sql` CLI, REST, Unix sockets, `max_connections` & PG timeouts |
| **Vector Search & PQ** | [Native Vector Search & Persistent HNSW/PQ](docs/guides/vector_persistent_indexes.md) | In-RAM `f32` vs `ProductPersistent` (`0 B` RAM, up to `32×`–`192×` code savings), `<->`/`<=>`/`<#>`, hybrid SQL |
| **Full-Text Search** | [Full-Text Search (BM25 + `tsvector`)](docs/compatibility/fts.md) | `tsvector`, `tsquery`, `@@`, `ts_rank_cd`, persistent GIN-style DDL, hybrid ranking & caveats |
| **Pagination** | [Constant-Time Pagination (`9K` Harness & `1M+` Scale)](docs/guides/pagination.md) | Unbounded `O(log N)` keysets, `O(1)` ART dense-PK `OFFSET <= 2M`, SMFI `<= 250K`, 5-shape benchmarks & pitfalls |
| **Time Travel** | [Time-Travel Queries (`AS OF`)](docs/guides/time-travel.md) | `AS OF TIMESTAMP / TRANSACTION`, `\snapshots`, historical branch forks, `version_retention` GC |
| **Built-in BaaS** | [Backend-as-a-Service (Auth, PostgREST, RPC, Realtime)](docs/guides/baas.md) | `/auth/v1`, `/rest/v1`, `/rest/v1/rpc/:fn`, `/realtime/v1`, `[api] jwt_secret`, HTTP Basic & rate limits |
| **ORMs & Drivers** | [ORM & Driver Compatibility](docs/compatibility/orm-and-drivers.md) | Python, Node.js, Java, Go, Rust, PHP drivers & ORMs + WordPress 6.9 conformance (`362/369`) |
| **Data Types & SQL** | [Data Types, SQL Surface & Architecture](docs/compatibility/data-types.md) | PG/MySQL type map, `C.UTF-8` collation, UDFs, procedures, `MERGE`, triggers, cursors, MVCC & audit limits |
| **Encryption at Rest** | [Encryption at Rest (AES-256-GCM TDE & FIPS)](docs/guides/encryption-at-rest.md) | What is sealed vs unencrypted keys/sidecars/dumps, sentinel wrong-key refusal, FIPS `aws-lc-rs` build |
| **High Availability** | [Physical Standby](docs/guides/physical-standby.md) · [Online HA Ops](docs/guides/ha-operations.md) | Verbatim WAL streaming replicas, `sync`/`semi-sync`, TLS, online `pg_promote`, `SWITCHOVER TO`, fencing |
| **Sharding** | [Operating a Sharded Cluster](docs/guides/shard-node.md) | 16,384-slot `SHARD KEY` / `SHARD REFERENCE` / `SHARD LOCAL`, `heliosdb-nano shard`, online `NSHRD001` moves |
| **Routing & Load Balancing** | [Connection Routing & `HeliosProxy`](docs/guides/connection-routing.md) | Read/write splitting (`heliosdb_require_ready()`), pooling, TLS termination, HA & shard topologies |
| **Agentic Operations** | [Agentic Operations & 19-Skill Bundle](docs/guides/agentic-operations.md) · [MCP Manifest (`server.json`)](server.json) | Role-bound MCP (`mcp serve` / `/mcp`), `profile = "agent"`, [`llms.txt`](llms.txt), code-graph & skill install |
| **Comparisons & FAQ** | [FAQ](docs/FAQ.md) · [vs. Supabase](docs/comparisons/nano-vs-supabase.md) · [vs. SQLite/Turso/PGlite](docs/comparisons/nano-vs-sqlite-turso-pglite.md) · [vs. Postgres + pgvector](docs/comparisons/nano-vs-postgresql-pgvector.md) | Direct AEO answers, trade-offs, and workload selection guides (`+` [vs. Dolt/Neon/Turso](docs/guides/branching-comparison.md)) |
| **Builder Starters** | [Zero-Friction Starters (`examples/starters/`)](examples/starters/README.md) | Copy-paste templates for Next.js + Drizzle, Single-Binary BaaS REST/Auth, AI Branch Sandbox, and FastAPI Hybrid RAG |

**More resources:** [Install & Feature Flags](docs/guides/install-channels.md) · [`llms.txt`](llms.txt) · [v5.2.1 Benchmarks](docs/benchmarks/RELEASE_5_2_1.md) · [`v5.2.1` JSON-LD](docs/release-notes/v5.2.1.jsonld) · [v5.2.0 Benchmarks](docs/benchmarks/RELEASE_5_2_0.md) · [v5.1.0 Benchmarks](docs/benchmarks/RELEASE_5_1_0.md) · [v5.0.0 Benchmarks](docs/benchmarks/RELEASE_5_0_0.md) · [Oracle 26ai (`ora35`)](docs/benchmarks/ORA35_BENCHMARK.md) · [Honest Limits (`PERFORMANCE.md`)](docs/PERFORMANCE.md) · [Authentication](docs/guides/authentication.md) · [Audit Logging](docs/guides/audit.md) · [`v5.2.1` Release Notes](docs/release-notes/v5.2.1.md) · [Hosted Docs](https://heliosdb.com/nano.html)

## License

[Apache-2.0](LICENSE) — If Nano saves you a Postgres container, a ⭐ on [GitHub](https://github.com/HeliosDatabase/HeliosDB-Nano) helps others find it.
