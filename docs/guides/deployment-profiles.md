# Deployment Workload Profiles

HeliosDB-Nano ships 10 named workload profiles covering durable OLTP (`pgbench`), read-heavy web/APIs, analytics/HTAP, high-recall vector/RAG search, AI agent sandboxes, low-memory edge deployments, and rebuildable bulk ingestions.

What a profile tunes is **durability, caching, memory budgets, connection limits, and RocksDB compaction parallelism** — **never constraint correctness**. `PRIMARY KEY`, `UNIQUE`, `FOREIGN KEY`, and `CHECK` enforcement is invariant across every profile.

---

## Quick Usage (CLI, Docker, Environment & TOML)

```bash
# 1. Start a persistent server directly with a profile:
heliosdb-nano start --data-dir ./helios-data --profile oltp

# 2. Or set via environment variable (also honored by the official Docker image & --daemon):
HELIOSDB_PROFILE=read_heavy heliosdb-nano start --data-dir ./helios-data
docker run -d --name nano -p 5432:5432 \
  -e HELIOSDB_PASSWORD=change-me \
  -e HELIOSDB_PROFILE=oltp \
  -v heliosdb_data:/data ghcr.io/heliosdatabase/heliosdb-nano:latest

# 3. Inspect all profiles, export JSON, or generate a starter heliosdb.toml:
heliosdb-nano config profiles
heliosdb-nano config profiles --json
heliosdb-nano config profiles --toml vector > heliosdb.toml
heliosdb-nano config check --strict --config heliosdb.toml
```

---

## Complete Profile Matrix (Persistent Server Defaults)

When running `heliosdb-nano start --data-dir ...` (`!memory`), persistent servers default to `durable_commit = on` and `result_cache = off` unless the selected profile, `heliosdb.toml`, or CLI flag sets them explicitly:

| Profile | Aliases | Durable Commit | WAL Sync | Time Travel | Block/Row Cache | Max Conns | Result Cache | Specialized Overrides |
|---|---|---|---|---|---:|---:|---|---|
| **`safe`** *(default)* | — | `on` | `sync` | `on` | `512 MiB` | `100` | `off` | Strict compliance durability |
| **`oltp`** | — | `on` | `group_commit` | `on` | `1 GiB` | `256` | `off` | `rocksdb_max_subcompactions=2` (`pgbench` / SaaS / APIs) |
| **`balanced`** | — | `on` *(server default)* | `group_commit` | `on` | `512 MiB` | `100` | `off` *(server default)* | Leaves `durable_commit` unset in embedded API |
| **`read_heavy`** | `read-heavy`, `web` | `on` | `group_commit` | `on` | `2 GiB` | `256` | `64 MiB` (`2 MiB` max entry) | High-hit wire/query result caching for web/CMS/dashboards |
| **`analytics`** | `olap`, `htap` | `on` | `group_commit` | `on` | `2 GiB` | `100` | `off` | `join_memory_limit_mb=4096`, `rocksdb_max_background_jobs=8`, `rocksdb_max_subcompactions=4` |
| **`vector`** | `rag` | `on` | `group_commit` | `on` | `2 GiB` | `128` | `off` | `vector.hnsw_m=32`, `vector.hnsw_ef_construction=400`, `vector.enable_pq=true` |
| **`agent`** | — | `on` *(server default)* | `group_commit` | `on` | `512 MiB` | `100` | `off` *(server default)* | Guarantees `time_travel_enabled=true` for `AS OF` branch anchors + MCP loops |
| **`edge`** | `low_memory`, `low-memory` | `on` | `group_commit` | `on` | `64 MiB` | `64` | `off` | `write_buffer=16 MiB` (`2` max), `bg_jobs=2`, `subcompactions=1`, `version_retention="24h"`, `join_memory_limit_mb=128` |
| **`fast`** | — | **`off`** | `group_commit` | **`off`** | `512 MiB` | `100` | `off` *(server default)* | Process-crash-safe RocksDB WAL only (staging/CI benchmarks) |
| **`fast_ingest`** | `fast-ingest` | **`off`** | `async` | **`off`** | `2 GiB` | `100` | `off` | `lz4`, `write_buffer=256 MiB`, `L0_trigger=16`, `subcompactions=4`, code-index ingest shortcuts |

---

## Precedence Rules

Settings resolve strictly in this order (highest priority first):

1. **Explicit CLI flags** (`--durable` / `--no-durable`, `--result-cache` / `--no-result-cache`, `--max-connections`, `--join-memory-limit-mb`, `--listen`, `--port`, timeouts)
2. **Explicit keys in `heliosdb.toml`** under `[storage]`, `[performance]`, `[server]`, `[vector]` (for example `max_connections = 512` in TOML beats `--profile vector`)
3. **Workload profile** (`--profile` CLI flag > `HELIOSDB_PROFILE` env var > top-level `profile = "..."` in `heliosdb.toml`)
4. **Persistent server defaults** (`durable_commit = true`, `result_cache_max_bytes = 0` when `!memory`)
5. **Embedded struct defaults** (`Config::default()` — `durable_commit = false` in library mode)

Example overriding one knob while keeping the rest of a profile:

```bash
# Use OLTP durability & cache, bump client pool to 512, and temporarily enable wire caching:
heliosdb-nano start --data-dir ./data --profile oltp --max-connections 512 --result-cache
```

Inside any SQL session (without restarting the server), users can also inspect durability and toggle caching or group-commit sync per session:

```sql
SHOW durable_commit;        -- 'on' / 'off' (read-only server contract; SET raises 55P02)
SHOW result_cache;          -- 'on' / 'off'
SET result_cache = on;      -- opt this session into L1/L2 wire result cache
SET synchronous_commit = off; -- skip per-COMMIT fsync for this session's bulk writes
```

---

## Running `pgbench` & Choosing the Right Profile

HeliosDB-Nano v5.2.0 supports standard `pgbench -i` (`ANALYZE`, `CREATE UNLOGGED TABLE`, transactional `COPY ... FROM STDIN WITH (FREEZE ON)`), `-M simple`, `-M extended`, and `-M prepared` out of the box:

- **Default zero-config startup (`safe`):** Safe out-of-the-box (`durable_commit = on`, `result_cache = off`, `max_connections = 100`). Works immediately for standard `pgbench` runs up to `c = 90+` clients while guaranteeing per-commit `fdatasync` durability and uncached query measurements.
- **High-concurrency production OLTP (`--profile oltp`):** Sets `wal_sync_mode = "group_commit"`, `max_connections = 256`, `cache_size = 1 GiB`, and keeps `durable_commit = on` & `result_cache = off` — allowing `pgbench -c 128` or `-c 200` right out of the box without raising `max_connections` manually:

  ```bash
  heliosdb-nano start --data-dir ./pgbench-data --profile oltp
  pgbench -i -s 10 -F 90 -h 127.0.0.1 -p 5432 -U postgres postgres
  pgbench -M prepared -c 32 -j 4 -T 30 -P 1 -h 127.0.0.1 -p 5432 -U postgres postgres
  pgbench -M prepared -S -c 128 -j 8 -T 15 -h 127.0.0.1 -p 5432 -U postgres postgres
  ```

- **Max raw ingestion / CI staging (`--profile fast` or `--no-durable`):** Disables per-`COMMIT` `fsync` (`durable_commit = false`) when testing non-durable crash-safe throughput or ephemeral CI fixtures.

In controlled 10-CPU / 28 GiB `pgbench -s 10 -F 90` testing against normal and tuned PostgreSQL 18.4 (`0` failed transactions), `default` (`safe`), `--profile oltp`, and `--profile read_heavy` win **13 / 14 (`92.9%`)** `Commit-Sync ON` categories (scaling to `5,544 tps` / `7.90×` tuned PG at `c=128` TPC-B and `333,384 qps` / `1.74×` at `c=128` `-S`), while `--profile fast` wins **4 / 4 (`100%`)** `Commit-Sync OFF` categories (`33,712 tps` / `1.94×` tuned PG at `c=64`). Full tables and PostgreSQL tuning parameters: [`../benchmarks/RELEASE_5_2_0.md`](../benchmarks/RELEASE_5_2_0.md).
