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

## Copy-on-Write Mechanics & Performance Characteristics

- **A branch is a fork.** It sees its parent as it stood at its fork point (its `AS OF` anchor, or creation time). Writes the parent performs afterwards — rows, `ADD COLUMN`, `DROP TABLE`, or new tables — do not appear on existing child branches.
- **Copy on parent write.** When a parent writes or drops a row/table with live child branches, the engine copies what the live child needs to keep seeing into the child's overlay in the same write. Reads stay just as cheap as before and no parent history is pinned. (Dropping a million-row table while a live child exists performs a million chunked overlay copies.)
- **Per-write overhead scales with live children.** On every write to a table on a branched parent, the engine performs one or two point reads per live child of that level (plus, on first touch, one read and two overlay keys). Debug-build measured `UPDATE` ratios on `main`: `~1.4×` with 1 live child branch, `~2.6×` with 10, and `~16×` with 100 — continuing after first touch. **Drop branches when finished.** When zero child branches exist, the hook reduces to a single atomic load per write.
- **Time-travel delete accounting.** Independent of branches, keeping time travel ON causes row `DELETE`s to record delete events in the version index so `AS OF` can reconstruct prior states (and autocommit PK `DELETE` writes a snapshot record). In debug measurements, this lowered autocommit PK `DELETE` throughput by `~15%` and lengthened a 10,000-row `DELETE` by `~30%`.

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
- **Sequences are shared:** calling `nextval()` on a branch advances `main`'s sequence.
- **Table DDL:** `CREATE TABLE`, `DROP TABLE`, and `ALTER TABLE … ADD COLUMN` apply only to the branch where executed (`USE BRANCH ...`). All other DDL forms on a branch are refused (`0A000`). If a live child exists when `main` runs table DDL, the child synchronously captures its view in chunks (`55006` if the child holds staged uncommitted writes on that table). Schema DDL and `CREATE` / `REFRESH MATERIALIZED VIEW` serialize cleanly before or after any `CREATE BRANCH` fork point.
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
