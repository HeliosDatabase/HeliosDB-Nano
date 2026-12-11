# Branching Modes Guide

HeliosDB-Nano lets you choose the storage strategy of every database branch independently — **online, per branch, and with zero server restart** — while exposing live ad-hoc byte usage and durable peak High-Water Mark (`hwm_bytes`) telemetry in `SHOW BRANCHES` and `hdb_branches`.

If you want the core branch semantics first (`AS OF`, session scoping, schema rules, 3-way `MERGE BRANCH`), start with the [Git-Like Branching Guide](branching.md). For competitive trade-offs, see the [Branching Comparison vs. Dolt, Doltgres, Neon, Xata & Turso](branching-comparison.md).

---

## 1. The 5 Branching Modes (Pros, Cons & Behavior)

Every branch mode uses the same SQL session (`USE BRANCH`, `SET heliosdb.branch`, `db@branch`), enforces the same ACID isolation, and supports `hdb_branch_diff` and 3-way `MERGE BRANCH` (preserving fork-point lineage via `created_from_snapshot` even after `HARD` detach or `ADAPTIVE` hydration):

| Mode Verb (`WITH (mode = ...)`) | Storage Mechanism | `CREATE BRANCH` Cost | `main` Write Overhead (`100+` Branches) | Branch Read Cost After Heavy `main` Churn | Deduplication | `VersionGc` & `main` `DROP TABLE` Behavior | 3-Way `MERGE BRANCH` | Best Fit |
|---|---|---|---|---|---|---|---|---|
| **`SOFT`** (`mvcc`, **default**) | MVCC fork timestamp pin (`time_travel_enabled = true`); lazy post-fork delta copy | `O(1)` (`~0.45 ms`) | **`0%` (`~1.00×`, no freeze hook)** | Reconstructs main-mutated rows from version history until rescued | Full (0 copied baseline bytes at fork) | Rescues post-fork delta before `VersionGc` advances or `main` drops/renames a specific table (per-table isolation) | Yes | Default OLTP `main` + many concurrent sandboxes / AI agents |
| **`ADAPTIVE`** (`adaptive`) | Starts zero-hook MVCC; background-hydrates individual tables when scans hit `>= hydrate_threshold_rows` post-fork `main` mutations | `O(1)` (`~0.45 ms`) | **`0%` (`~1.00×`)** | First scan may walk version history; background worker isolates hot table into `bfrz:` so subsequent scans run at native speed | Per-table (cold tables stay 0 B MVCC; hot tables isolate individually) | Same lazy safety net for non-hydrated tables; already-hydrated tables are independent | Yes | Long-lived analytics/test branches over churned hot tables + cold tables |
| **`EAGER`** (`eager_cow`) | Generation-cached copy-on-parent-write write-gate freeze hook | `O(1)` | Flat `~49k–55.4k TPS` at `c=8` (`4 KiB` Ribbon filters) | Native branch scan speed immediately (parent mutations isolated before landing) | Baseline (untouched rows stay deduplicated on `main`) | Independent of `VersionGc`; parent writes/drops materialize affected branch rows synchronously | Yes | `time_travel_enabled = false` deployments or heavy read branches |
| **`HARD`** (`detached`) | `O(1)` logical fork + throttled background full-table materialization into `bfrz:` with `isolated: true, frozen: true` and zero parent freeze hooks once detached | `O(1)` fork + background copy (`detach_wait = true` waits inline) | **`0%` (`~1.00×`)** once detached | Fastest possible isolated local branch scans (`0` version-chain walks) | None once detached (full materialized copy; branch mutations go to `bdata:`) | Completely immune to `VersionGc` and later `main` `DROP TABLE` / `RENAME TABLE` once `detached` | Yes (baseline in `bfrz:` skipped; only `bdata:`/`bdel:` merged) | Release checkpoints, audit/compliance snapshots, heavy perf branches |
| **`EPHEMERAL`** (`ephemeral`) | Zero-hook MVCC fork with automatic default TTL (`branch_ephemeral_default_ttl`) and **zero rescue materialization** | `O(1)` (`~0.45 ms`) | **`0%` (`~1.00×`)** | Same as `SOFT` while inside retention window | Full (`0` rescue writes ever performed) | Never writes `bdata:`/`bfrz:` rescue bytes if `VersionGc` passes fork horizon; transitions to `expired_gc` and fails closed (`55000`) | Yes (while still within retention window) | Disposable CI checks, throwaway fuzz/agent sandboxes |

> **Automatic `time_travel_enabled = false` fallback:** MVCC-backed modes (`SOFT`, `ADAPTIVE`, `EPHEMERAL`) require row version history on `main`. When `time_travel_enabled = false` in `heliosdb.toml`, HeliosDB-Nano automatically maps `SOFT`, `ADAPTIVE`, and `EPHEMERAL` (and `SHOW branch_mode`) to **`EAGER`** (`eager`) with `storage_status = 'dedup_cow'`.

---

## 2. SQL Syntax & Online Mode Management (Zero Restart)

### Creating Branches with Mode Verbs & Fine-Tuning (`WITH (...)`)

Syntax:

```sql
CREATE [SOFT | HARD | EAGER | ADAPTIVE | EPHEMERAL] [DATABASE] BRANCH [IF NOT EXISTS] <name>
  [FROM {CURRENT | <parent>}]
  [AS OF {NOW | TIMESTAMP <ts> | TRANSACTION <txn> | SCN <scn>}]
  [WITH (<option> = <value>, ...)];
```

If no mode verb and no `WITH (mode = ...)` are given, the branch inherits the session's `branch_mode` (which defaults to `[storage].branch_mode`, `"soft"` out of the box). Combining an explicit verb with a conflicting `WITH (mode = ...)` raises SQLSTATE `22023`; matching aliases (`SOFT`/`mvcc`, `HARD`/`detached`, `EAGER`/`eager_cow`) are accepted.

Examples:

```sql
-- 1. Zero-hook MVCC default (identical to `CREATE BRANCH dev`):
CREATE SOFT BRANCH dev FROM main;

-- 2. Adaptive: keep cold tables zero-copy, isolate any table after >= 1,000 main mutations:
CREATE ADAPTIVE BRANCH report_sand FROM main
  WITH (hydrate_threshold_rows = 1000, detach_rate_limit_mb_sec = 128);

-- 3. Hard detached clone: returns immediately while detaching in background (or wait inline):
CREATE HARD DATABASE BRANCH release_freeze FROM main WITH (detach_wait = true);

-- 4. Partial hard detach of two hot tables only:
CREATE HARD BRANCH hot_only FROM main
  WITH (detach_tables = 'orders,line_items', detach_rate_limit_mb_sec = 64);

-- 5. Disposable Ephemeral sandbox (auto-stamped with branch_ephemeral_default_ttl unless overridden):
CREATE EPHEMERAL BRANCH ci_run_91 FROM main WITH (expires_in = '15m', label = 'ci-pr-412');
```

| `WITH (...)` / `SET (...)` Option | Accepts | Effect |
|---|---|---|
| `mode` | `'soft'`/`'mvcc'`, `'hard'`/`'detached'`, `'eager'`/`'eager_cow'`, `'adaptive'`, `'ephemeral'` | Sets storage mode when no conflicting verb was supplied (or changes mode in `ALTER BRANCH ... SET`) |
| `hydrate_threshold_rows` | Non-negative integer | Overrides `[storage].branch_hydrate_threshold_rows` for this `ADAPTIVE` branch |
| `detach_tables` | `'t1,t2'` (comma-separated table list) | Restricts `HARD` detach / hydration to the listed tables |
| `detach_rate_limit_mb_sec` | Non-negative integer (`0` = unlimited) | Background clone throttle in MiB/s during `HARD` detach or `ADAPTIVE` hydration |
| `detach_wait` | Boolean (`true` / `false`) | Blocks `CREATE` / `ALTER ... SET (mode = 'hard')` until detach completes |
| `expires_in` | Duration (`'15m'`, `'2h'`, `'7d'`) | Sets/extends wall-clock expiry deadline |
| `label` | String | Arbitrary tag displayed in `hdb_branches` and `pg_database_branches()` |

### Online Mode Transitions (`ALTER BRANCH`)

You can upgrade or rebalance live branches online without disconnecting clients:

```sql
-- Detach specific hot tables first, waiting for completion:
ALTER DATABASE BRANCH dev DETACH TABLE orders, audit_events WAIT;

-- Detach the entire branch asynchronously or synchronously:
ALTER BRANCH dev DETACH;
ALTER BRANCH dev DETACH WAIT;

-- Tune options or change mode on an active branch:
ALTER BRANCH exp SET (
  mode = 'adaptive',
  hydrate_threshold_rows = 500,
  detach_rate_limit_mb_sec = 32,
  label = 'analytics-v2'
);
```

### Per-Session Default (`SET branch_mode`)

Change the default branch mode per connection/session (no restart):

```sql
SHOW branch_mode;                 -- e.g. 'soft' (or 'eager' if time_travel_enabled = false)
SET branch_mode = 'adaptive';     -- aliases 'mvcc' -> 'soft', 'detached' -> 'hard'
SET heliosdb.branch_mode = 'hard';
RESET branch_mode;                -- restores server default from heliosdb.toml
```

*(Aliases `heliosdb.branch_mode` and `hdb.branch_mode` map to `branch_mode`.)*

---

## 3. Configuration Parameters (`heliosdb.toml`)

Add or tune these keys under `[storage]` in `heliosdb.toml`:

| Parameter | Default | Allowed Values | Behavior |
|---|---|---|---|
| `branch_mode` | `"soft"` | `"soft"` (`"mvcc"`), `"hard"` (`"detached"`), `"eager"` (`"eager_cow"`), `"adaptive"`, `"ephemeral"` | Cluster/node default for `CREATE BRANCH` without a verb or session override; falls back to `"eager"` when `time_travel_enabled = false` |
| `branch_hydrate_threshold_rows` | `4096` | Non-negative integer | Post-fork `main` mutation count on a table that triggers background per-table hydration when an `ADAPTIVE` branch scans that table |
| `branch_detach_rate_limit_mb_sec` | `64` | `>= 0` (`0` = unlimited) | Background copy rate limit in MiB/s for `HARD` detach and `ADAPTIVE` hydration so production OLTP I/O is not saturated |
| `branch_hwm_interval_secs` | `5` | `>= 0` (`0` disables periodic sweep) | Interval in seconds between background `hwm_bytes` sweeps on active branches; ad-hoc queries, commits, detach, and `DROP`/`MERGE` always keep persisted HWM fresh |
| `branch_ephemeral_default_ttl` | `"1h"` | Positive duration (`> 0s`, e.g. `"15m"`, `"1h"`) | Automatic TTL applied to `CREATE EPHEMERAL BRANCH` when `WITH (expires_in = ...)` is omitted |

---

## 4. Storage Observability (`SHOW BRANCHES`, `hdb_branches` & HWM)

Both `SHOW BRANCHES` and `SELECT * FROM hdb_branches` compute **live ad-hoc storage stats at query time** and reconcile them against a **durable High-Water Mark (`hwm_bytes`)** maintained both by the demand-spawned background worker (zero threads spun up when no child branches exist) and on branch write/drop/merge/close paths.

### Column Reference

**`SHOW BRANCHES` (`11` columns):**
`branch_name`, `branch_id`, `parent_branch`, `created_at`, `state`, **`branch_mode`**, **`storage_status`**, **`live_bytes`**, **`delta_bytes`**, **`hwm_bytes`**, **`modified_rows`**

**`hdb_branches` (`18` columns):**
`branch_name`, `branch_id`, `parent_branch`, `created_at`, `state`, `expires_at`, `label`, `fork_point_lsn`, `size_bytes`, `modified_keys`, `commit_count`, `last_modified_at`, **`branch_mode`**, **`storage_status`**, **`live_bytes`**, **`delta_bytes`**, **`frozen_bytes`**, **`hwm_bytes`**

| Metric | Meaning |
|---|---|
| `live_bytes` | Exact current on-disk overlay size (`delta_bytes + frozen_bytes + bv:/bmeta:/bkey:` fork/version/index metadata, or `data:` + `col:` row size for `base`; drops to `0` when reclaimed) |
| `delta_bytes` | Bytes written/deleted directly by the branch (`bdata:` + `bdel:` — the working delta carried by `MERGE BRANCH`) |
| `frozen_bytes` | Bytes materialized into isolated baseline (`bfrz:` — populated by `HARD` detach, `ADAPTIVE` table hydration, `EAGER` freeze hooks, or lazy MVCC rescues) |
| `hwm_bytes` | Durable monotonic lifetime peak `max(live_bytes)` persisted across shrinks, restarts, `MERGE BRANCH`, and reclaim (`NULL` replaced by `0` only on unmeasured base; preserved even when `state` is `Merged` and `live_bytes = 0`) |
| `modified_rows` | Live count of branch-mutated/deleted delta entries (`bdata:` + `bdel:`) |
| `storage_status` | Lifecycle state: `base` (`main`), `dedup_mvcc` (zero-copy MVCC pin), `dedup_hydrated(k/n)` (`k` of `n` tables isolated via adaptive/partial-detach/main-DDL), `dedup_cow` (`EAGER` CoW), `detaching(done/total)` (background `HARD` copy running), `detached` (fully isolated `HARD` copy), `expired_gc` (`EPHEMERAL` horizon collected by `VersionGc`), `reclaimed` (`Merged` with `live_bytes = 0`) |

> **`pg_branch_stats()` compatibility:** Existing `pg_branch_stats()` retains its 6-column contract (`NULL` for `main` and untouched branches, positive counters when a branch has delta writes or frozen bytes).

### Practical Monitoring Queries

```sql
-- Quick operational overview of branch storage & lifetime peaks:
SHOW BRANCHES;

-- Inspect live footprint, delta vs isolated frozen bytes, and lifetime peak across restarts:
SELECT branch_name, state, branch_mode, storage_status,
       live_bytes, delta_bytes, frozen_bytes, hwm_bytes, modified_keys, commit_count
FROM hdb_branches
ORDER BY live_bytes DESC, hwm_bytes DESC;
```

---

## 5. Live Examples (`SHOW BRANCHES`, `hdb_branches` & `hdb_branch_diff`)

Recorded verbatim inside `heliosdb-nano repl` (`v5.1.0`) over seeded `customers` (300 rows) and `orders` (400 rows):

```sql
-- 1. Create one branch in each mode (+ hotfix_soft for a merge walkthrough)
CREATE SOFT BRANCH dev_soft FROM main WITH (label = 'feature-pricing');
CREATE ADAPTIVE BRANCH report_adap FROM main WITH (hydrate_threshold_rows = 50, label = 'bi-sandbox');
CREATE EAGER BRANCH qa_eager FROM main WITH (label = 'qa-suite');
CREATE HARD BRANCH rel_hard FROM main WITH (detach_wait = true, label = 'v5.1-freeze');
CREATE EPHEMERAL BRANCH ci_eph FROM main WITH (expires_in = '30m', label = 'pr-510');
CREATE SOFT BRANCH hotfix_soft FROM main WITH (label = 'hotfix-42');

-- 2. Mutate dev_soft so live_bytes peaks and then drops below hwm_bytes
USE BRANCH dev_soft;
BEGIN;
INSERT INTO orders SELECT id + 1000, (id % 300) + 1, 'draft', total + 25, payload FROM orders WHERE id <= 40;
UPDATE orders SET total = total + 10 WHERE id <= 10;
COMMIT;
DELETE FROM orders WHERE id > 1010;

-- 3. Merge hotfix_soft into main, then drive 80 updates on main (crossing report_adap's 50-row threshold)
USE BRANCH hotfix_soft;
INSERT INTO customers SELECT id + 1000, 'vip', 'eu', notes FROM customers WHERE id <= 15;
USE BRANCH main;
MERGE BRANCH hotfix_soft INTO main;
BEGIN;
UPDATE orders SET total = total + 5 WHERE id <= 80;
COMMIT;

-- 4. Scan report_adap to trigger background hydration of `orders` while keeping `customers` 0-copy
USE BRANCH report_adap;
SELECT COUNT(*), SUM(total) FROM orders;
USE BRANCH main;
```

### `SHOW BRANCHES;` Output (All 11 Columns)

```text
heliosdb [main] > SHOW BRANCHES;

┌─────────────┬───────────┬───────────────┬─────────────────────────────┬────────────────────────────┬─────────────┬─────────────────────┬────────────┬─────────────┬───────────┬───────────────┐
│ branch_name │ branch_id │ parent_branch │ created_at                  │ state                      │ branch_mode │ storage_status      │ live_bytes │ delta_bytes │ hwm_bytes │ modified_rows │
├─────────────┼───────────┼───────────────┼─────────────────────────────┼────────────────────────────┼─────────────┼─────────────────────┼────────────┼─────────────┼───────────┼───────────────┤
│ qa_eager    │         4 │ main          │ 2026-12-11 14:43:55.538 UTC │ Active                     │ eager       │ dedup_cow           │      25718 │           0 │     25718 │             0 │
│ report_adap │         3 │ main          │ 2026-12-11 14:43:51.377 UTC │ Active                     │ adaptive    │ dedup_hydrated(1/2) │     157140 │           0 │    157140 │             0 │
│ rel_hard    │         5 │ main          │ 2026-12-11 14:44:00.889 UTC │ Active                     │ hard        │ detached            │     269430 │           0 │    269430 │             0 │
│ hotfix_soft │         7 │ main          │ 2026-12-11 14:44:10.666 UTC │ Merged into branch 1 at 33 │ soft        │ dedup_mvcc          │       4065 │        3839 │      4065 │            15 │
│ ci_eph      │         6 │ main          │ 2026-12-11 14:44:06.341 UTC │ Active                     │ ephemeral   │ dedup_mvcc          │        226 │           0 │       226 │             0 │
│ main        │         1 │ NULL          │ NULL                        │ Active                     │ base        │ base                │     199539 │        NULL │    199539 │          NULL │
│ dev_soft    │         2 │ main          │ 2026-12-11 14:43:45.208 UTC │ Active                     │ soft        │ dedup_mvcc          │       6747 │        6521 │     15087 │            50 │
└─────────────┴───────────┴───────────────┴─────────────────────────────┴────────────────────────────┴─────────────┴─────────────────────┴────────────┴─────────────┴───────────┴───────────────┘
(7 rows)
```

### `hdb_branches` Output (`delta_bytes`, `frozen_bytes`, `hwm_bytes`, `commit_count`, `label`)

```text
heliosdb [main] > SELECT branch_name, state, branch_mode, storage_status, live_bytes, delta_bytes, frozen_bytes, hwm_bytes, modified_keys, commit_count, label FROM hdb_branches ORDER BY branch_id;

┌─────────────┬─────────────────────────────────────────────┬─────────────┬─────────────────────┬────────────┬─────────────┬──────────────┬───────────┬───────────────┬──────────────┬─────────────────┐
│ branch_name │ state                                       │ branch_mode │ storage_status      │ live_bytes │ delta_bytes │ frozen_bytes │ hwm_bytes │ modified_keys │ commit_count │ label           │
├─────────────┼─────────────────────────────────────────────┼─────────────┼─────────────────────┼────────────┼─────────────┼──────────────┼───────────┼───────────────┼──────────────┼─────────────────┤
│ main        │ Active                                      │ base        │ base                │     199539 │        NULL │         NULL │    199539 │          NULL │         NULL │ NULL            │
│ dev_soft    │ Active                                      │ soft        │ dedup_mvcc          │       6747 │        6521 │            0 │     15087 │            50 │            2 │ feature-pricing │
│ report_adap │ Active                                      │ adaptive    │ dedup_hydrated(1/2) │     157140 │           0 │       124985 │    157140 │          NULL │         NULL │ bi-sandbox      │
│ qa_eager    │ Active                                      │ eager       │ dedup_cow           │      25718 │           0 │        25492 │     25718 │          NULL │         NULL │ qa-suite        │
│ rel_hard    │ Active                                      │ hard        │ detached            │     269430 │           0 │       209669 │    269430 │          NULL │         NULL │ v5.1-freeze     │
│ ci_eph      │ Active                                      │ ephemeral   │ dedup_mvcc          │        226 │           0 │            0 │       226 │          NULL │         NULL │ pr-510          │
│ hotfix_soft │ Merged { into_branch: 1, at_timestamp: 33 } │ soft        │ dedup_mvcc          │       4065 │        3839 │            0 │      4065 │            15 │            1 │ hotfix-42       │
└─────────────┴─────────────────────────────────────────────┴─────────────┴─────────────────────┴────────────┴─────────────┴──────────────┴───────────┴───────────────┴──────────────┴─────────────────┘
(7 rows)
```

### `hdb_branch_diff('dev_soft', 'main')` Output

```text
heliosdb [main] > SELECT table_name, row_key, change, conflict FROM hdb_branch_diff('dev_soft', 'main') ORDER BY change, row_key_json LIMIT 8;

┌────────────┬─────────────┬────────┬──────────┐
│ table_name │ row_key     │ change │ conflict │
├────────────┼─────────────┼────────┼──────────┤
│ orders     │ (id)=(1001) │ insert │ false    │
│ orders     │ (id)=(1002) │ insert │ false    │
│ orders     │ (id)=(1003) │ insert │ false    │
│ orders     │ (id)=(1004) │ insert │ false    │
│ orders     │ (id)=(1005) │ insert │ false    │
│ orders     │ (id)=(1006) │ insert │ false    │
│ orders     │ (id)=(1007) │ insert │ false    │
│ orders     │ (id)=(1008) │ insert │ false    │
└────────────┴─────────────┴────────┴──────────┘
(8 rows)
```

*(Omitting `ORDER BY change` or filtering `change = 'update'` also surfaces the overlapping `orders` rows `(id)=(1..10)` flagged with `conflict = true` where both `dev_soft` and `main` modified `total` after fork.)*

### Interpreting Each Row

- **`dev_soft` (`soft` / `dedup_mvcc`):** Inserting 40 rows pushed peak storage to `hwm_bytes = 15087`, and deleting 30 rows reduced `live_bytes = 6747` (`delta_bytes = 6521`, `frozen_bytes = 0`) while `hwm_bytes` preserved the lifetime peak.
- **`report_adap` (`adaptive` / `dedup_hydrated(1/2)`):** Scanning `orders` after 80 post-fork `main` updates (`>= hydrate_threshold_rows = 50`) isolated `orders` (`frozen_bytes = 124985`) while leaving `customers` at 0 B MVCC deduplication.
- **`qa_eager` (`eager` / `dedup_cow`):** Synchronous CoW hooks isolated only the 80 parent-mutated rows into `frozen_bytes = 25492` (`delta_bytes = 0`).
- **`rel_hard` (`hard` / `detached`):** Full materialized table clone (`frozen_bytes = 209669`, `live_bytes = 269430`), immune to `VersionGc` and `main` `DROP TABLE`.
- **`ci_eph` (`ephemeral` / `dedup_mvcc`):** Zero data copies (`live_bytes = 226` metadata only) within its 30-minute TTL.
- **`hotfix_soft` (`soft` / `Merged` -> `reclaimed`):** While active in the same session, `hotfix_soft` retains `state = 'Merged { into_branch: 1, at_timestamp: 33 }'` and `hwm_bytes = 4065`; on subsequent store open (`reclaim_dead_levels()`), dead delta keys are reclaimed (`storage_status = 'reclaimed'`, `live_bytes = 0`, `delta_bytes = 0`, `frozen_bytes = 0`), while `hwm_bytes = 4065` remains durable.

### Guarded `v5.1.0` 5-Mode Scaling & Footprint Summary

Measured on `v5.1.0` under cgroup resource guardrails (`CPUQuota=600%`, `nice 15`) with client containers capped at `--cpus=4 --memory=4g` (full methodology and multi-client numbers in [`docs/benchmarks/RELEASE_5_1_0.md`](../benchmarks/RELEASE_5_1_0.md)):

| Mode | `main` `c=8` TPS (1 Branch) | `main` `c=8` TPS (10 Branches) | `main` `c=8` TPS (50 / 100 Branches) | Post-5k-Churn `live_bytes` (`10k`-Row Table) |
|---|---:|---:|---:|---:|
| **`SOFT`** (`mvcc`) | `70,325.02` | `70,056.03` | `60,484.38` (`100` branches) | **`1,166`** (`dedup_mvcc`) |
| **`ADAPTIVE`** | `67,854.64` | `64,087.95` | `65,138.00` (`100` branches) | **`2,758,224`** (`dedup_hydrated(1/7)`, `frozen=1,997,788`) |
| **`EPHEMERAL`** | `63,331.63` | `64,709.67` | `65,424.34` (`100` branches) | **`1,166`** (`dedup_mvcc`) |
| **`HARD`** (`detached`) | `67,915.41` | `61,650.42` | — | **`2,762,717`** (`detached`, `frozen=1,997,788`) |
| **`EAGER`** (`eager_cow`) | `53,203.99` | `46,570.26` | `28,382.59` (`50` branches) | **`998,952`** (`dedup_cow`, `frozen=997,786`) |

*(Baseline `0`-branch `main`: `62,520.26` TPS at `c=8` under `CPUQuota=600%`.)*

