<p align="center"><img src="docs/assets/heliosdb-v5.0-header.jpg" alt="HeliosDB v5.0" width="100%"></p>

# HeliosDB Nano

[![Crates.io](https://img.shields.io/crates/v/heliosdb-nano.svg)](https://crates.io/crates/heliosdb-nano)
[![Downloads](https://img.shields.io/crates/d/heliosdb-nano.svg)](https://crates.io/crates/heliosdb-nano)
[![Latest release](https://img.shields.io/github/v/release/HeliosDatabase/HeliosDB-Nano)](https://github.com/HeliosDatabase/HeliosDB-Nano/releases/latest)
[![Tests](https://github.com/HeliosDatabase/HeliosDB-Nano/actions/workflows/tests.yml/badge.svg)](https://github.com/HeliosDatabase/HeliosDB-Nano/actions/workflows/tests.yml)
[![Documentation](https://docs.rs/heliosdb-nano/badge.svg)](https://docs.rs/heliosdb-nano)
[![GitHub stars](https://img.shields.io/github/stars/HeliosDatabase/HeliosDB-Nano?style=social)](https://github.com/HeliosDatabase/HeliosDB-Nano/stargazers)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

**A single self-contained binary (~71 MB, ~28 MB download) or embeddable Rust crate unifying transactional SQL (SQL:2023 + PostgreSQL 18), native HNSW/PQ vector search, BM25 full-text search, copy-on-write branching, BaaS, and physical replication — speaking PostgreSQL, MySQL, and HTTP/PostgREST simultaneously.**

[Why Nano v5.0](#key-differentiators--features) · [How It Compares](#how-it-compares) · [Quickstart](#quickstart) · [Agent Skills Bundle](#3-deploy-the-agent-skills-bundle--mcp) · [Documentation Index](#documentation--feature-reference) · [Release Notes](docs/release-notes/v5.0.0.md)

---

## Key Differentiators & Features

- **Triple-Protocol Engine in One Process:** PostgreSQL wire (`psql`, `psycopg2`, `pgx`, Prisma, Drizzle, JDBC), MySQL wire (`--mysql`, `mysql2`, WordPress/PDO with shared roles & `caching_sha2_password`), and HTTP (`8080`: PostgREST, `/auth/v1`, `/realtime/v1`, Hrana/libSQL `/v2/pipeline`) all query and mutate the same ACID store — or embed cleanly via Rust (`heliosdb-nano = "5.0"`).
- **Adaptive OLTP Concurrency & `nano-lgwr` Group Commit:** Dynamic `DirectRedoLgwr` (`"nano-lgwr"`), write-combiner stripes, and L3-CCX PG-wire I/O shards scale from `c=1..128+` and hibernate at zero CPU when idle. Verified on official `pgbench` (`-s 1 -M prepared`): **345,136 qps** (`-S`, `c=128`), **35,547 tps** (`tpcb-like` `sync_off`, **7.98×** PG 18.4 at `c=64`), **5,731–6,042 tps** durable `sync_on` (`60.2×–66.1×` PG 18.4), and **56/57** PG-Wire release gate wins ([`docs/benchmarks/RELEASE_5_0_0.md`](docs/benchmarks/RELEASE_5_0_0.md)).
- **SMFI 3.0 Zero-DDL Indexing & Per-Column Storage:** Self-maintaining Bloom, ZoneMap, and hash accelerators speed up unindexed lookups automatically (`pg_stat_smfi`), alongside Zstd, `STORAGE DICTIONARY` / `COLUMNAR` / `CAS`, and live `EXPLAIN (STORAGE)`.
- **Git-Like Zero-Copy Branching & Time Travel:** Fork production data in an instant (`CREATE BRANCH … AS OF`), run destructive migrations or parallel AI-agent/human experiments without touching `main`, merge 3-way (`MERGE BRANCH`), and query history (`AS OF TIMESTAMP / TRANSACTION`).
- **Native Persistent Vectors (`0 B` RAM, `32×` PQ Savings) & BM25 FTS:** Run in-RAM `float32` HNSW or persistent RocksDB PQ-HNSW (`ProductPersistent` with **0 B pinned index RAM**), combined in one query with relational filters and `tsvector`/`ts_rank_cd` full-text scoring — zero extensions.
- **Constant-Time Deep Pagination:** Indexed keyset seeks (`WHERE id > $1`) scale `O(log N)` across any table size (`10M+` rows); ART dense-PK `LIMIT … OFFSET` stays `O(1)` up to `2M` rows (**0.51 ms** at `OFFSET 999,990` on 1M rows; **17.5–26.3 µs** embedded across all 5 shapes in [pagination guide](docs/guides/pagination.md)).
- **Built-in BaaS, 3-Level Multi-Tenancy & TDE Security:** JWT `/auth/v1`, `/rest/v1` CRUD, `/rest/v1/rpc/:fn`, Realtime WebSockets; `SharedSchema+RLS`, `SchemaPerTenant`, `DatabasePerTenant`; AES-256-GCM encryption at rest (+ FIPS 140-3 build), `GRANT`/`REVOKE`, and hash-chained audit logs.
- **Scale-Up HA & 16,384-Slot Sharding:** Default-enabled physical standbys (`SWITCHOVER TO`, online `pg_promote`), horizontal 16,384-slot `SHARD KEY` clusters, and `HeliosProxy` read/write & shard routing (`50,000 qps` `-S` / `9,465 tps` OLTP on 3 shards).
- **Agent-Native Operations:** Built-in role-governed MCP server (`heliosdb-nano mcp serve`), AST code-graph + Graph-RAG, single-file [`docs/llms.txt`](docs/llms.txt), and **19 bundled `SKILL.md` skills** for Claude Code, Codex CLI, and OpenCode.

### How It Compares

Competitor columns reflect documented defaults as of 2026-10:

| Capability | HeliosDB Nano | SQLite | DuckDB | PGlite | Postgres + pgvector |
|---|---|---|---|---|---|
| Wire protocols | PG + MySQL + HTTP | None (library) | None (library/CLI) | PG (add-on proxy) | PostgreSQL |
| Vector search | Built-in HNSW & PQ | Extension (`sqlite-vec`) | Extension (`vss`) | Bundled `pgvector` | Extension |
| Full-text search | Built-in BM25 (`tsvector`) | FTS5 | Extension | Postgres FTS | Postgres FTS |
| Branching / time travel | Yes (CoW + `AS OF`) | No | No | No | Managed vendors only |
| Embedded + Server | Both (1 binary / crate) | Embedded only | Embedded only | Embedded / WASM | Server only |
| HA & 16K-slot sharding | Built-in physical + shard | Add-ons | No | No | Replication + Citus |
| Built-in BaaS & MCP | Yes (`/auth`, `/rest`, MCP) | No | No | No | Separate stack |
| License | Apache-2.0 | Public domain | MIT | Apache-2.0 / PG | PostgreSQL |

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

### 3. Deploy the Agent Skills Bundle & MCP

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
| **Ecosystem & SDKs** | [Ecosystem Short Table Reference](docs/guides/ecosystem.md) | `HeliosDB-SDKs`, `Any2HeliosDB` (`a2h`), `HeliosProxy`, `Proxy-Plugins`, `CodeKB-MCP`, `@heliosdb/client` |
| **Branching** | [Git-Like Branching Sandboxes](docs/guides/branching.md) | CoW `CREATE/USE/DROP BRANCH`, 3-way `MERGE BRANCH`, schema isolation, `hdb_branch_diff`, write costs |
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
| **Agentic Operations** | [Agentic Operations & 19-Skill Bundle](docs/guides/agentic-operations.md) | Role-bound MCP (`mcp serve` / `/mcp`), `profile = "agent"`, `docs/llms.txt`, code-graph & skill install |

**More resources:** [Install & Feature Flags](docs/guides/install-channels.md) · [v5.0.0 Benchmarks](docs/benchmarks/RELEASE_5_0_0.md) · [Honest Limits (`PERFORMANCE.md`)](docs/PERFORMANCE.md) · [Authentication](docs/guides/authentication.md) · [Audit Logging](docs/guides/audit.md) · [`v5.0.0` Release Notes](docs/release-notes/v5.0.0.md) · [Hosted Docs](https://heliosdb.com/nano.html)

## License

[Apache-2.0](LICENSE) — If Nano saves you a Postgres container, a ⭐ on [GitHub](https://github.com/HeliosDatabase/HeliosDB-Nano) helps others find it.
