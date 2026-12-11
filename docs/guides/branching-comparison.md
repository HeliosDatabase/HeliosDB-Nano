# Database Branching Comparison: HeliosDB-Nano vs. Dolt, Doltgres, Neon, Xata & Turso

Most databases that advertise "Git-like database branching" force an infrastructure compromise:

- **Dolt & Doltgres** store rows in a content-addressed Prolly Tree (Merkle DAG) to achieve `O(1)` diffs and forks, which adds a permanent **`~2.0–3.4×` write-latency tax on `main` even when zero branches exist**.
- **Neon & Xata** branch cleanly via cloud storage page-servers, but each branch requires a **separate cloud control-plane API call, compute endpoint/VM, and connection URL** — you cannot `USE BRANCH` or run SQL 3-way `MERGE BRANCH` across branches inside a single embedded binary.
- **Turso (libSQL)** branches in the cloud via frame logs (`O(seconds)` control plane), inherits SQLite's **single-writer lock**, and provides no in-SQL 3-way `MERGE BRANCH`.

**HeliosDB-Nano** keeps **native RocksDB LSM + `nano-lgwr` OLTP performance (`~62.7k TPS` at `c=8`) flat from `0` to `100+` live branches** inside a single local binary or Rust crate, and uniquely lets you pick **5 per-branch storage modes online with zero restart** (`SOFT`, `ADAPTIVE`, `EAGER`, `HARD`, `EPHEMERAL`).

*(See also the [Git-Like Branching Guide](branching.md) and the [Branching Modes Guide](branching-modes.md).)*

---

## 1. Best HeliosDB-Nano Branch Mode by Scenario (vs. Competitors)

Instead of one rigid storage model, HeliosDB-Nano lets you match each workflow's branch mode to its read/write profile:

| Workload Scenario | Best HeliosDB-Nano Mode | Why Nano Wins This Scenario | How Competitors Handle It |
|---|---|---|---|
| **`100+` parallel AI agent sandboxes** running concurrently against live `main` | **`SOFT`** (default) or **`EPHEMERAL`** | `~0.45 ms` fork, **`~1.00×` (`0%` slowdown)** on `main`, full deduplication (`EPHEMERAL` adds auto-TTL + `0` GC rescue writes) | Dolt/Doltgres pay Merkle write tax on every `main` write; Neon/Xata spin up `100+` separate cloud compute VMs; Turso is single-writer |
| **Mixed OLTP `main` + repeated analytics scans** on a branch over churned tables | **`ADAPTIVE`** | Keeps cold tables at `0 B` MVCC while auto-hydrating only high-churn scanned tables (`>= hydrate_threshold_rows`) in a rate-limited background worker | Neon/Xata pay network page-server hops on churned history; Dolt always walks Prolly chunks |
| **`time_travel_enabled = false`** deployments or nested sub-branches | **`EAGER`** (`eager_cow`) | Auto-selected when time travel is off; generation-cached CoW + `4 KiB` Ribbon filters sustain `~49k–55.4k TPS` with immediate native branch reads | No `0`-history CoW mode in Dolt/Doltgres; Neon relies on page-server PITR history |
| **Long-lived compliance, release freeze, or isolated perf sandbox** surviving `main` `DROP TABLE` & `VersionGc` | **`HARD`** (`detached`) | `O(1)` SQL return + throttled background copy (`bfrz:`) with zero parent freeze hooks once detached, while **still supporting `hdb_branch_diff` & 3-way `MERGE BRANCH`** | Dolt/Turso have no single-branch physical detach mode inside the same server (`dolt dump`/new DB loses 3-way SQL diff/merge) |
| **Throwaway CI / fuzz sandboxes** (`15m–1h` lifetime) | **`EPHEMERAL`** | Auto-TTL via `branch_ephemeral_default_ttl` + **never copies rescue bytes** if `VersionGc` passes fork horizon (fails closed `55000`) | Manual branch reaping or `dolt_gc()` compaction cycles needed elsewhere |

---

## 2. Architectural & `main` OLTP Cost Comparison

Measured `--release` numbers for HeliosDB-Nano are on 16-CPU Linux x86_64 over TCP PG wire (`10,000` rows; full table in [Git-Like Branching Guide](branching.md#measured-main-write-scaling-by-live-branch-count---release-16-cpu-linux-x86_64-10000-rows-tcp-wire)):

| Capability / Metric | HeliosDB-Nano | Dolt | Doltgres | Neon / Xata | Turso (libSQL) |
|---|---|---|---|---|---|
| **Storage Mechanism** | Native LSM (`nano-lgwr`) + 5 selectable branch modes (`SOFT`, `ADAPTIVE`, `EAGER`, `HARD`, `EPHEMERAL`) | Prolly Tree (Merkle DAG) | Prolly Tree (Merkle DAG, PG wire) | Cloud distributed storage page-server | Cloud bottomless / frame-log DB fork |
| **`CREATE BRANCH` Latency** | **`~0.45 ms`** (`O(1)` MVCC pin) | `O(1)` commit pointer | `O(1)` commit pointer | `~0.5–2 s` (cloud API) | Seconds (cloud API) |
| **`main` Write Tax at `0` Branches** | **`0%` (`11,715 TPS` `c=1`, `61,764 TPS` `c=8`)** | `~2.0–3.4×` write latency tax | `~2.0–3.4×` write latency tax | Local disk `0%`; cloud network page-server latency | SQLite single-writer lock |
| **`main` Scaling at `100` Live Branches** | **`~1.00×` (`12,017 TPS` `c=1`, `62,724 TPS` `c=8`)** | `~1.00×` (tax already paid upfront on all writes) | `~1.00×` (tax already paid upfront on all writes) | `~1.00×` until page history splits | Separate cloud DB instances |
| **Branch Switching & Isolation** | Same process/port (`USE BRANCH`, `db@branch`, REST `/v1/branches/:name`, embedded) | Same server (`dolt_checkout()`, `USE db/branch`) | Same server (`dolt_checkout()`, `USE db/branch`) | Separate compute endpoint & connection string | Separate DB URL & auth token |
| **Live + Durable HWM Storage Telemetry** | **`SHOW BRANCHES` & `hdb_branches`** (`live_bytes`, `delta_bytes`, `frozen_bytes`, durable `hwm_bytes`) | Basic commit metadata (`dolt_status`) | Basic commit metadata (`dolt_status`) | Cloud billing metrics | Cloud usage dashboard |

---

## 3. Direct Comparison: HeliosDB-Nano vs. Doltgres

Both **HeliosDB-Nano** and **Doltgres** expose Git-like branching directly over the PostgreSQL wire protocol, so teams evaluating PG-compatible branching frequently compare them head-to-head:

| Dimension | HeliosDB-Nano | Doltgres |
|---|---|---|
| **Primary Engine Architecture** | Multi-protocol RocksDB LSM + `nano-lgwr` group commit + SMFI accelerators | Go-based Prolly-Tree Merkle storage engine with PostgreSQL SQL frontend |
| **Branch Storage Modes** | **5 selectable online modes (`SOFT`, `ADAPTIVE`, `EAGER`, `HARD`, `EPHEMERAL`)** + zero-restart `ALTER BRANCH ... DETACH` & `SET branch_mode` | Single fixed Prolly-Tree CoW model (`O(n log n)` structural chunk hashing on writes) |
| **Protocols & Embedding** | **PostgreSQL + MySQL + HTTP/PostgREST/Auth/Realtime + Embedded Rust crate** on the same ACID data | PostgreSQL wire only (MySQL lives in separate **Dolt** binary) |
| **High-Concurrency OLTP** | Adaptive `c=1..128+` OLTP engine (`345k qps` point-selects, `35.5k tps` `tpcb-like`, `0%` zero-branch write tax) | High-write Prolly-Tree hashing limits raw OLTP throughput |
| **AI & Search Workloads** | **Built-in persistent HNSW / PQ vectors (`0 B` pinned index RAM), BM25 FTS (`tsvector`), built-in MCP server & 19 skills** | Relational SQL + JSON; vector/FTS capabilities are limited compared to specialized engines |
| **Security, HA & Scale-Out** | **AES-256-GCM TDE (+ FIPS 140-3), physical WAL standbys (`SWITCHOVER TO`, `pg_promote`), 16,384-slot sharding** | Git-style push/pull/clone remotes & MySQL/PG server replication |
| **Multi-Remote Git Commit History** | Point-in-time `AS OF` + fork-point `hdb_branch_diff` + 3-way `MERGE BRANCH` (single-node ACID + physical standby) | **Stronger** if you need distributed Git-like `push`/`pull`/`clone` DAG commits across offline peers |
| **Memory & Binary Footprint** | Single ~71 MB static/native Rust binary + embedded library | Single Go binary |

### When to Choose Which
- Choose **HeliosDB-Nano** when you want **full native OLTP throughput (`0%` Merkle tax)**, **per-branch mode control (`SOFT` -> `ADAPTIVE` -> `HARD` / `EPHEMERAL`)**, **built-in vectors/BM25/TDE/HA/sharding/MCP**, or **PostgreSQL + MySQL + HTTP + Rust embedded** in one engine.
- Choose **Dolt / Doltgres** when your primary requirement is **distributed Git-style push/pull/clone commit graphs** across disconnected repositories rather than maximum OLTP write throughput or multi-model features.
