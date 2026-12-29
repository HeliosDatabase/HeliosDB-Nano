# Git-Like Branching — Fork-Test-Discard Sandboxes

Isolated copy-on-write branches let you fork a database in an instant, test destructive schema migrations, application experiments, or AI agent writes against real data, and either inspect diffs or discard the branch — while `main` stays completely untouched.

This **fork-test-discard** workflow is the recommended pattern for giving every coding agent run or developer feature branch an isolated sandbox without provisioning extra servers.

## Basic Workflow

`AS OF` is optional: with none, or with `AS OF NOW`, the branch forks from its parent's current state; `AS OF TIMESTAMP '…'` forks `main` as it existed at that past timestamp.

```sql
CREATE DATABASE BRANCH agent_run_42 FROM main AS OF NOW;
USE BRANCH agent_run_42;

-- Changes here are invisible to main and to other sibling branches
INSERT INTO products (name, price) VALUES ('Test', 0.01);
UPDATE products SET price = price * 1.1;   -- rehearse the risky change
SELECT COUNT(*), SUM(price) FROM products; -- validate results

USE BRANCH main;
DROP BRANCH agent_run_42;                  -- discard; main never changed
```

Forking from historical state (requires time-travel enabled, which `profile = "agent"` keeps ON):

```sql
CREATE DATABASE BRANCH rewind FROM main AS OF TIMESTAMP '2026-08-24 09:00:00';
```

## Zero-Hook MVCC Forking, Copy-on-Write & `O(1)` Scaling

- **A branch is a fork.** It sees its parent as it stood at its fork point (its `AS OF` anchor, or creation time). Writes the parent performs afterwards — rows, `ADD COLUMN`, `DROP TABLE`, or new tables — do not appear on existing child branches.
- **Zero-hook MVCC fork-point branching (`time_travel_enabled = true`, default):** `CREATE BRANCH ... FROM main [AS OF NOW]` pins an MVCC fork timestamp (`O(1)`, `~0.45 ms`) with **zero write-gate freeze hook overhead** on `main` DML regardless of live branch count (`1, 10, 100+` branches stay at `0`-branch `main` throughput). Before `VersionGc` advances the retention horizon past a branch's fork point (or before `main` runs `DROP TABLE` / `RENAME TABLE`), only the post-fork delta is lazily materialized in chunks (`10,000` rows or `64 MiB`) into the branch overlay.
- **Cached copy-on-parent-write & partitioned filters (`branch -> sub_branch`, past `AS OF` anchors, or `time_travel_enabled = false`):** Sub-branches, historical-anchor forks, and non-time-travel databases use generation-cached catalog records, bounded row-membership bitsets (`CompactRowBitset`), and `4 KiB`-partitioned RocksDB Ribbon filters so `main` and branch throughput remain flat across L0->L1 SST compactions without compaction-driven read amplification.
- **Time-travel delete accounting.** Independent of branches, keeping time travel ON causes row `DELETE`s to record delete events in the version index so `AS OF` can reconstruct prior states (and autocommit PK `DELETE` writes a snapshot record). In debug measurements, this lowered autocommit PK `DELETE` throughput by `~15%` and lengthened a 10,000-row `DELETE` by `~30%`.

### Measured `main` Write Scaling by Live Branch Count (`--release`, 16-CPU Linux x86_64, `10,000` rows, TCP wire)

| Live Child Branches (`N`) | Fork Time (All `N`) | `c=1` Point `UPDATE` | `c=8` Point `UPDATE` | Bulk `10,000`-Row `UPDATE` (1st / Repeat) | `main` Throughput vs `0` Branches |
|---:|---:|---:|---:|---:|---:|
| **0** | — | `11,715 TPS` (`0.085 ms`) | `61,764 TPS` (`0.130 ms`) | `86.5 ms` / `91.9 ms` | **`1.00×` (baseline)** |
| **1** | `1 ms` | `12,577 TPS` (`0.080 ms`) | `62,979 TPS` (`0.127 ms`) | `83.6 ms` / `94.1 ms` | **`~1.00×` (no slowdown)** |
| **10** | `3 ms` | `11,906 TPS` (`0.084 ms`) | `62,708 TPS` (`0.128 ms`) | `76.2 ms` / `93.9 ms` | **`~1.00×` (no slowdown)** |
| **100** | `45 ms` (`0.45 ms`/branch) | `12,017 TPS` (`0.083 ms`) | `62,724 TPS` (`0.128 ms`) | `84.0 ms` / `94.8 ms` | **`~1.00×` (no slowdown)** |

Sustained across `2,000,000+` cumulative point `UPDATE`s and server restarts (`~56.8k–62.1k TPS` at `c=8` in default MVCC mode; `~49.0k–55.4k TPS` even with `time_travel_enabled = false` eager copy-on-write), with zero L0->L1 SST compaction cliff. Drop disposable branches (`DROP BRANCH` or `WITH (expires_in = '…')`) once finished to reclaim overlay and version-history disk space.

## Branching Modes & Storage Telemetry (`SHOW BRANCHES` / `hdb_branches`)

Choose per-branch storage behavior online with zero server restart:

```sql
-- Pick a mode verb directly (default is SOFT when omitted):
CREATE [SOFT | HARD | EAGER | ADAPTIVE | EPHEMERAL] [DATABASE] BRANCH <name>
  FROM main [WITH (hydrate_threshold_rows = 1000, detach_wait = true, expires_in = '1h')];

-- Upgrade or tune a live branch online:
ALTER BRANCH dev DETACH TABLE orders WAIT;
ALTER BRANCH exp SET (mode = 'adaptive', hydrate_threshold_rows = 500);
SET branch_mode = 'adaptive';
```

- **5 Modes:** `SOFT` (`mvcc`, zero-hook default), `ADAPTIVE` (auto-hydrates only churned tables `>= hydrate_threshold_rows`), `EAGER` (`eager_cow`, also automatic fallback when `time_travel_enabled = false`), `HARD` (`detached`, throttled background full copy with `hdb_branch_diff` & 3-way `MERGE BRANCH` preserved), and `EPHEMERAL` (auto-TTL, zero GC rescue writes; fails closed `55000` if collected).
- **Live + HWM Storage Telemetry:** `SHOW BRANCHES` (`11` cols) and `hdb_branches` (`18` cols) compute ad-hoc `live_bytes`, `delta_bytes`, `frozen_bytes`, `modified_rows`, and `storage_status` at query time alongside a background + durable peak High-Water Mark (`hwm_bytes`) that survives shrinks, restarts, and `MERGE BRANCH`.

Full mode pros/cons, `[storage]` tuning keys, and diagnostic queries: **[Branching Modes Guide](branching-modes.md)** · **[Competitor Comparison vs. Dolt, Doltgres, Neon, Xata & Turso](branching-comparison.md)**.

## Why Nano's Branching Is Unique vs. Dolt, Neon/Xata & Turso

Other branching databases force a trade-off between paying a permanent `2.0–3.4×` Merkle-tree hashing tax on every `main` write even at `0` branches (Dolt / Doltgres), provisioning separate cloud compute VMs and connection URLs per branch (Neon / Xata / Turso Cloud), or giving up in-SQL 3-way row diff and `MERGE BRANCH`. HeliosDB-Nano keeps `1.00×` native LSM + `nano-lgwr` OLTP speed from `0` to `100+` live branches in a single binary or embedded crate:

### Branching Architecture & `main` OLTP Cost

| Database | Branching Mechanism | `CREATE BRANCH` Cost | `main` Write Tax (`0` Branches) | `main` Slowdown (`100` Branches) | Endpoint / Switching |
|---|---|---|---|---|---|
| **HeliosDB-Nano** | MVCC Fork Pin + Lazy Delta Overlay | **`O(1)` (`~0.45 ms`)** | **`0%` (native LSM + LGWR)** | **`~1.00×` (flat `O(1)`)** | Same port/process (`USE BRANCH`, `db@branch`, or embedded) |
| **Dolt / Doltgres** | Content-Addressed Prolly Tree (Merkle DAG) | `O(1)` pointer | **`~2.0–3.4×` write latency tax** | `~1.00×` (paid upfront on all writes) | Same server (`dolt_checkout` / `USE db/branch`) + `dolt_gc()` |
| **Neon / Xata** | Cloud Storage Page-Server CoW | `~0.5–2 s` (control plane) | `0%` local; network page-server hop | `~1.00×` until page history splits | Separate cloud compute endpoint & connection string per branch |
| **Turso (libSQL)** | Cloud Bottomless / Frame-Log Fork | Seconds (control plane) | Single-writer SQLite lock | N/A (separate DB instances) | Separate cloud DB URL & auth token per branch (no local SQL branch/merge) |

### Capabilities Competitors Structurally Cannot Offer Simultaneously

| Capability | HeliosDB-Nano | Dolt / Doltgres | Turso (libSQL) | Neon / Xata |
|---|:---:|:---:|:---:|:---:|
| **High-Concurrency OLTP without Merkle or Single-Writer Tax** | **Yes** | No (Merkle CoW tax) | No (single-writer SQLite) | Yes (cloud-only) |
| **`100+` Live Sandboxes in One Single Binary (Zero Extra VMs)** | **Yes** | Yes | No (cloud multi-DB) | No (1 compute VM/branch) |
| **In-SQL Row Diff (`hdb_branch_diff`) & 3-Way `MERGE BRANCH` with Conflict Detection** | **Yes** | Yes | No (schema/dump only) | No (external diff tools) |
| **Triple Protocol on Same ACID Data (PostgreSQL + MySQL + Embedded)** | **Yes** | No (MySQL *or* PG build) | No (SQLite/HTTP) | No (PostgreSQL only) |
| **Native Persistent HNSW/PQ Vectors + Constant-Time Deep Pagination + AES-256-GCM TDE** | **Yes** | No | Basic F32/DiskANN only | Via extensions (`pgvector`) |

## Session Scoping & Wire Binding

Sessions bind to a branch via any of four mechanisms:

1. `USE BRANCH <name>;` (session-local)
2. `SET heliosdb.branch = '<name>';`
3. PostgreSQL startup parameter `dbname=<db>@<branch>`
4. PostgreSQL startup options `options=-c heliosdb.branch=<branch>`

- **Physical standbys** accept all four session-binding forms because switching a session's read branch performs zero writes.
- **`HeliosProxy` caveat:** `HeliosProxy`'s `hba` and tenant rules do not yet parse `db@branch` suffixes; use `USE BRANCH` or `SET heliosdb.branch` when routing through the proxy.

## Constraints, Sequences, Schema & Shared Objects

- **Constraints & `TRUNCATE`:** `PRIMARY KEY`, `UNIQUE`, and `FOREIGN KEY` constraints are enforced over the rows visible to the active branch. `TRUNCATE` clears rows on the active branch only.
- **Sequences are shared:** calling `nextval()` on a branch advances `main`'s sequence. `TRUNCATE … RESTART IDENTITY` on a branch starts a sequence that a column default calls `nextval` on over for `main` too, at once and also when the transaction is rolled back; generated `SERIAL` / `IDENTITY` primary keys start over on that branch only.
- **Table DDL:** `CREATE TABLE`, `DROP TABLE`, and `ALTER TABLE … ADD COLUMN` apply only to the branch where executed (`USE BRANCH ...`). All other DDL forms on a branch are refused (`0A000`). If a live child exists when `main` runs `DROP TABLE` or `RENAME TABLE`, MVCC children isolate **only the dropped/renamed table** per-table (`dedup_hydrated(k/n)`) instead of dropping out of zero-hook MVCC across untouched tables (or synchronously capture chunks under `EAGER`; `55006` if the child holds staged uncommitted writes on that table). Schema DDL and `CREATE` / `REFRESH MATERIALIZED VIEW` serialize cleanly before or after any `CREATE BRANCH` fork point.
- **Views, materialized-view definitions, functions & procedures are shared (not forked):** all branches share these definitions just as they share sequences. What `main` changes shows immediately on every branch:

  ```sql
  CREATE FUNCTION dbl(x INT) RETURNS INT AS $$ SELECT $1 * 2 $$ LANGUAGE sql;
  CREATE BRANCH dev;
  CREATE OR REPLACE FUNCTION dbl(x INT) RETURNS INT AS $$ SELECT $1 * 3 $$ LANGUAGE sql;
  USE BRANCH dev;
  SELECT dbl(21);    -- returns 63, not 42
  ```

  - After `DROP VIEW v` on `main`, querying `v` on a branch fails (`42P01`) even though underlying branch tables exist.
  - A view's query body reads tables on the caller's active branch, while materialized view **rows** are forked (so `REFRESH MATERIALIZED VIEW` on `main` does not alter rows already visible to a branch).
  - Branches cannot create, replace, drop, or refresh views/functions/procedures/materialized views (`0A000`).

## Historical (`AS OF TIMESTAMP`) Fork Rules

- Forking with `AS OF TIMESTAMP '…'` requires `time_travel_enabled`, an anchor inside `[storage] version_retention`, and `main` as parent (branches retain no version history of their own).
- Schema definitions are current, so columns added since the anchor show as `NULL` or padded default; tables dropped since are absent, and newly created tables appear empty.
- Anchors placed prior to `DROP COLUMN`, `RENAME COLUMN`, `ALTER COLUMN … SET STORAGE`, `ALTER COLUMN … TYPE`, `RENAME TO` on `main`, or `REFRESH MATERIALIZED VIEW` are refused (`0A000`, naming the table) when historical row layouts cannot be decoded safely across that schema barrier. Writing a fresh version of an affected row after the DDL barrier allows later anchors to succeed. `AS OF NOW` always succeeds.
- `SELECT … AS OF` inside a branch session is refused because only `main` stores historical versions. Since `4.42.0`, every `UPDATE`, `DELETE` (including autocommit PK fast path), `INSERT … SELECT`, `INSERT … ON CONFLICT`, and `TRUNCATE` commits atomically so forks never land half-way through a statement.

## Dropping, REST & MCP Scoping

- **Reclamation (`DROP BRANCH`):** deletes branch keys in batches (and post-merge source keys once no child reads through them). Interrupted cleanups resume cleanly on the next writable open, while the branch name becomes reusable immediately.
- **Child guard:** dropping a branch that still has live (or un-dropped merged) children is refused (`2BP01`, naming the child). Drop leaf children first.
- **REST & MCP:** REST branch endpoints (`/v1/branches/:name/…`) and MCP calls naming a branch execute strictly on that branch (`heliosdb_branch_drop` is provided).

## Three-Way `MERGE BRANCH` Specification

When you want to promote branch changes directly back into `main`:

```sql
-- Inspect exact diff against the branch's fork point:
SELECT * FROM hdb_branch_diff('dev', 'main');

-- Dry-run check without mutating main:
MERGE BRANCH dev INTO main WITH (dry_run = true);

-- Merge and drop source branch on success:
MERGE BRANCH dev INTO main WITH (strategy = 'fail', delete_branch_after = true);
```

- **Conflict detection & strategies:** Changes to the same row on both `main` and a direct branch of `main` (with time travel ON) trigger a conflict. By default (`strategy = 'fail'`) the merge refuses with nothing written. Specify `WITH (strategy = 'source_wins' | 'target_wins')` to resolve conflicts. Merges targeting non-`main` branches use last-writer-wins.
- **Scoped changes & schema:** `MERGE BRANCH` carries only what the branch changed (rows + supported branch schema changes) without overwriting independent changes made on `main` since the fork. For complex refactors across shared objects, use **fork-test-discard** as designed: drop the sandbox branch and replay validated SQL against `main`.
- **Up-front atomic refusal guards:** A merge is refused **before anything changes** if:
  - Target changed or dropped/recreated a table the branch modified (`55000`)
  - Branch was created on an older version lacking a recorded fork point (`55000`)
  - A merged row violates target `PRIMARY KEY` / `UNIQUE` (`23505`)
  - An open transaction holds uncommitted writes on an affected table (`55006`)
  - A table's merged change set exceeds single-atomic-write limits (`54000`)
  - `delete_branch_after = true` is requested on a branch with children (`2BP01`)
- **Durability, locking & abort:** Each changed table lands on `main` as an atomic transaction (carrying version history + logical WAL). If a crash or failure interrupts multi-table merge mid-way, re-running `MERGE BRANCH` finishes remaining tables; `MERGE BRANCH x ABORT` restores branch activity while reporting any tables already committed on `main`. While committing a table, merge acquires exclusive table locks bounded by `[session] lock_timeout_ms` (default `30000` / `SET lock_timeout`, returning `55P03` on timeout); `REPEATABLE READ` transactions observe serialization failure `40001` if they write rows altered by the merge. Covered by `tests/branch_merge_surface_tests.rs`.
