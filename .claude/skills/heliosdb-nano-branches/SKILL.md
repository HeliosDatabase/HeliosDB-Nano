---
name: heliosdb-nano-branches
description: Database branching in HeliosDB-Nano — ephemeral fork-test-discard sandboxes. Create a branch from main or any other branch (a fork: what the parent does later does not show on it), make isolated changes, validate, then discard. The primary pattern for agent sandboxes, migration rehearsals, A/B experiments, and short-lived "what if" workspaces. MERGE BRANCH moves rows and, into main from a branch of main, detects rows both sides changed (refused by default; `strategy = 'source_wins' | 'target_wins'`, `dry_run = true`); `hdb_branch_diff` lists what a branch changed. Use this when the user says "branch", "fork the database", or wants to try a destructive change without affecting production data.
allowed-tools: Bash(heliosdb-nano *), Bash(psql *), Read
---

# Database Branching — Fork-Test-Discard Sandboxes

**Verified against HeliosDB-Nano 5.0.** Syntax below matches the green test suite
(`tests/branch_sql_integration_tests.rs`, `tests/branch_merge_surface_tests.rs`,
`tests/branch_merge3_matrix.rs`, `tests/branch_session_isolation.rs`,
`tests/branch_write_isolation.rs`, `tests/branch_schema_isolation.rs`,
`tests/branch_fork_point.rs`).

Branches are copy-on-write forks supporting both **fork → test → merge** (three-way
merge with `'fail'` conflict detection by default) and **fork → test → discard**.

## A branch is a fork

A branch sees its parent as it was at its fork point: the `AS OF` anchor, or the creation
when there is none. What the parent does after that does not show on it: rows, `ADD COLUMN`,
`DROP TABLE`, a table it creates. What the branch does shows only on it.

`AS OF` is optional and defaults to `NOW`:

```sql
CREATE DATABASE BRANCH dev FROM main;                        -- the same as AS OF NOW
CREATE DATABASE BRANCH dev FROM main AS OF NOW;
CREATE DATABASE BRANCH rewind FROM main AS OF TIMESTAMP '2026-08-24 09:00:00';
```

How it works, for what it costs:

- **Zero-hook MVCC fork-point branching (`time_travel_enabled = true`, default for `CREATE BRANCH … FROM main [AS OF NOW]`):**
  `CREATE BRANCH` pins an MVCC fork timestamp (`~0.45 ms`) and leaves `main`'s write-gate freeze hook **inactive (`0`
  per-write hook overhead)**. Point and bulk `UPDATE` throughput on `main` stays flat (`~1.00×`, `~62.7k TPS` at `c=8`,
  `~84 ms` per 10,000-row bulk `UPDATE`) across `0, 1, 10`, and `100+` concurrent live branches and across `2.0M+`
  writes/compactions — so parallel multi-agent swarms can hold dozens or hundreds of live branches simultaneously without
  taxing `main`.
- **Automatic lazy delta materialization & per-table `DROP`/`RENAME` isolation:** Before `VersionGc` advances the retention horizon past a branch's fork point, only the post-fork delta is lazily materialized in chunks of `10,000` rows or `64 MiB` into the branch overlay. When `main` runs `DROP TABLE` or `RENAME TABLE`, MVCC branches isolate only that affected table (`dedup_hydrated(k/n)`) and keep remaining tables in zero-hook MVCC.
- **5 per-branch storage modes (no restart required):**
  - `CREATE SOFT BRANCH ...` (`mvcc`, default): zero-hook MVCC fork pin; auto-falls back to `eager` if `time_travel_enabled = false`.
  - `CREATE ADAPTIVE BRANCH ... WITH (hydrate_threshold_rows = N)`: zero-hook MVCC that background-hydrates individual tables when scans hit `>= N` post-fork `main` mutations.
  - `CREATE EAGER BRANCH ...` (`eager_cow`): generation-cached copy-on-parent-write with `4 KiB`-partitioned Ribbon filters (`~49k–55.4k TPS`).
  - `CREATE HARD BRANCH ... [WITH (detach_tables = 't1,t2', detach_rate_limit_mb_sec = 64, detach_wait = true)]` (`detached`): throttled background full copy into `bfrz:`, immune to parent DDL and `VersionGc` once `detached`, while still supporting `hdb_branch_diff` and 3-way `MERGE BRANCH`.
  - `CREATE EPHEMERAL BRANCH ... [WITH (expires_in = '1h')]`: auto-TTL MVCC sandbox that never triggers `VersionGc` rescue copies and fails closed (`55000`) once `VersionGc` passes its fork horizon.
  - Online controls: `ALTER BRANCH <name> DETACH [TABLE t1, t2] [WAIT]`, `ALTER BRANCH <name> SET (...)`, `SET branch_mode = '...'`, `SHOW branch_mode`, `RESET branch_mode`.
- **Live + HWM telemetry on `SHOW BRANCHES` & `hdb_branches`:** Exposes `branch_mode`, `storage_status` (`base`, `dedup_mvcc`, `dedup_hydrated(k/n)`, `dedup_cow`, `detaching(done/total)`, `detached`, `expired_gc`, `reclaimed`), query-time `live_bytes`/`delta_bytes`/`frozen_bytes`/`modified_rows`, and durable lifetime peak `hwm_bytes`.
- **Time-travel delete accounting (branch or no branch):** With time travel on, `DELETE` writes a delete event per row,
  and an autocommit `DELETE` by primary key writes a snapshot record so `AS OF` can return the row (about 15% fewer
  such `DELETE`s per second, debug build).

**A schema statement on main is wholly before a fork of main or wholly after it**, never across one, and so
are `CREATE` and `REFRESH MATERIALIZED VIEW` and a `CREATE SCHEMA` with elements: `CREATE BRANCH` waits for the ones
running (30 s, then `55006`), and new ones wait for it to register. So a branch's definition of a table and its rows
always come from the same side of the statement. That wait is a lock wait: `lock_timeout` ends it with `55P03`,
`statement_timeout` or a cancel with `57014`, and nothing has run. A schema statement in a transaction that already
holds tables (its own earlier DDL, or a write) does not wait for a `CREATE BRANCH` that is waiting for the running
ones, so a migration's second statement is not stopped after its first landed; the `CREATE BRANCH` waits for it too.
While a `CREATE BRANCH` waits for a statement that is itself waiting for a table (behind an open transaction), every
other new schema statement on main waits with it, up to its `lock_timeout`: a long-open transaction stalls branch
creation and main's DDL together. `SET lock_timeout` lower for DDL that must not wait.

**A fork lands between DML statements.** A transaction is one write, and so is a statement on the simple protocol.
Since 4.42.0 the extended protocol's autocommit `UPDATE`, `DELETE`, `INSERT … SELECT`, `INSERT … ON CONFLICT` and
`TRUNCATE` of many rows on main are one write group too, so a fork sees each whole or not at all.

`CREATE BRANCH … AS OF` a past time rewrites nothing: it writes the rows that differ between the
anchor and now, once, at creation, in chunks. If it fails or crashes there is no such branch; the next
open deletes what it wrote. It needs `time_travel_enabled`, an anchor inside the retention window, and
main as the parent: a branch keeps no history. Definitions are the CURRENT ones: a column added since the
anchor shows on the branch, a table dropped since is gone, a table created since is there and empty.

**An anchor is refused (`0A000`, naming the table or view and why) when a row as it was cannot be read now**, where
`SELECT … AS OF` the same time is refused too: the two read by the same record and give the same answer. A rename
deletes a table's history. So: an anchor before a `RENAME TO` of a table, before a `REFRESH` of a materialized view
whose data table has an index or a column storage mode (that refresh still replaces the table), or before an `ALTER
COLUMN … SET STORAGE` that moved a column out of dictionary, content-addressed or columnar storage (the old versions
hold references the column no longer resolves); and a later anchor, past such a rename or refresh, if a row it moved
has no version at the anchor and has changed since (a row not changed since is what it is now). An anchor before a
`DROP COLUMN`, `RENAME COLUMN` or `SET STORAGE` into a storage mode is not refused (4.42.0+): each value reads under
its own column, the dropped one left out. The statement records all of this in its own write group,
`meta:table_layout:{t}` (and `meta:table_shape:{t}`). A rename records it on the old name too, so a table that takes
that name refuses an anchor from before the rename, whatever becomes of the renamed table. A `DROP TABLE` takes the
table's own records, and its version history. Any other `REFRESH MATERIALIZED VIEW` (4.42.0+) replaces the view's rows
in place, in one write that keeps their history, so a branch anchored before it reads the view as it was at the
anchor. **Such a statement run before 4.42.0 left no record**: nothing refuses an anchor before it, and its rows read
by position, wrongly.

Two consequences to expect. **One table's change refuses the branch as a whole**, whichever table you care
about: a branch holds every table at its anchor or none. And **a rename goes on refusing later anchors**: until each
row it moved is written again (a transaction's `UPDATE` of it is enough), an anchor is refused once such a row has
changed after it. `AS OF NOW` always works, and so does a time after the last such change.

**What `AS OF` can see.** Version history. A row deleted before 4.42.0 has no delete event: it is absent at every
time, as it always was. Since 4.42.0 every `UPDATE` and `DELETE` is versioned, the autocommit primary-key fast path
and the extended protocol's multi-row statements included (before, they recorded no version, and `AS OF` showed such a
row as of its last versioned write). This is the same for `SELECT … AS OF` and for a branch anchored there.
`SELECT … AS OF` on a session bound to a branch reads the parent's history at or before the fork point and the branch's own overlay history after the fork point; `hdb_branch_diff('dev AS OF …', 'main')` accepts `AS OF` on either side.

**A branch created by an earlier release** has no recorded fork point. It reads what its parent held when
4.42.0 first opened the store, and from then on it is a fork. `AS OF` it was given is not honoured.
`MERGE` refuses it for any table it changed rows of (`55000`). Recreate it to get a real one.

## Per session

The branch is session state. `USE BRANCH x` moves that session only; so do `SET heliosdb.branch = 'x'` and
the PostgreSQL startup forms `dbname=<db>@<branch>` and `options=-c heliosdb.branch=<branch>`. REST
`/v1/branches/:name/…` and an MCP call that names a branch run on it for that request. A physical standby
takes all of them: binding a session writes nothing. **HeliosProxy's `hba` and tenant rules do not match
`db@branch` yet: do not rely on it through the proxy.**

## What holds on a branch

- PRIMARY KEY, UNIQUE and FOREIGN KEY hold over the rows the branch sees: its own and what it inherits.
- `TRUNCATE` empties the table on that branch only.
- Sequences are shared: `nextval` on a branch moves main's.
- Transactions work: `BEGIN … COMMIT` on a branch is atomic there. Its reads are READ COMMITTED.
- `CREATE TABLE`, `CREATE TABLE … AS`, `DROP TABLE` and `ALTER TABLE … ADD COLUMN` apply to the branch only.
  Every other schema statement is refused (`0A000`) before it changes anything, naming the alternative:
  run it on the parent, or rehearse it in a `dump` / `restore` copy.

## What is not forked: views, materialized views, functions, procedures

All branches share them, as they share sequences. What main does to one shows on every branch at once,
whatever its fork point:

```sql
CREATE FUNCTION dbl(x INT) RETURNS INT AS $$ SELECT $1 * 2 $$ LANGUAGE sql;
CREATE BRANCH dev;
CREATE OR REPLACE FUNCTION dbl(x INT) RETURNS INT AS $$ SELECT $1 * 3 $$ LANGUAGE sql;
USE BRANCH dev;
SELECT dbl(21);    -- 63, not 42
```

After `DROP VIEW v` on main, `SELECT * FROM v` on a branch fails (`42P01`) though the tables it read are all
there. `CREATE OR REPLACE VIEW` changes what it returns there, and a view main creates appears there. A view's body
reads the session's branch. A materialized view's rows are a table's rows and are forked: `REFRESH` on main does not
change what a branch reads from it, but `DROP MATERIALIZED VIEW` on main removes it there. A branch session cannot
change any of these: `CREATE`, `REPLACE`, `DROP` and `REFRESH` of them on a branch are refused (`0A000`), so a branch
cannot change them for main either.

## When to use
- Give an LLM agent a sandboxed copy-on-write workspace (the primary use).
- Rehearse a migration on production data without touching production.
- A/B test a new schema or query plan.
- Compare aggregates across "real" vs. "what if".

## MERGE BRANCH — what is actually true

`MERGE BRANCH dev INTO main` **works and moves rows.** Pinned by
`tests/branch_merge_surface_tests.rs`, which asserts row *content* on the target after
a merge, plus branch deletions carrying over, rows unique to each side surviving, and
large diffs applying.

**Conflicts are detected** when the target is main, the branch was forked from main, and time
travel is on (the default). The comparison is against the fork point (main `AS OF` the branch's creation):

```sql
SELECT * FROM hdb_branch_diff('dev', 'main');          -- one row per row dev changed (+ optional table arg)
SELECT * FROM hdb_branch_diff_summary('dev', 'main');  -- per table: inserted, updated, deleted, conflicting
MERGE BRANCH dev INTO main WITH (dry_run = true);      -- the same rows, nothing written
MERGE BRANCH dev INTO main;                             -- strategy 'fail' (default): refused 55000 on a conflict
MERGE BRANCH dev INTO main WITH (strategy = 'target_wins');  -- or 'source_wins'
```

- A row changed only on main is kept; changed on both to the same value is no conflict; changed on both
  differently, or deleted on one side and changed on the other, is a conflict.
- Into another branch, or with time travel off, conflicts are not known: the default merge is
  last-writer-wins (the branch's rows win) and `fail` / `target_wins` are refused (0A000).
- `strategy = 'manual'` is refused (0A000). `conflict_resolution` is another name for `strategy`.
- `WITH (delete_branch_after = true)` **is** honoured and works. On a branch with a child, merged or not,
  it is refused (`2BP01`, naming the child) before anything is merged, as the drop would be.

A merge carries what the branch itself changed. A row it only copied, because its parent changed it,
is no change: the target keeps its own. So a row the target changed after the fork stays the target's
unless the branch changed that same row, and then the branch's wins. The branch's schema changes go too,
unless the target's definition moved (below). When the merge has finished, the source's keys are deleted,
once no live branch reads through it.

**Guidance:** before merging, read `hdb_branch_diff` or run the merge with `dry_run = true`; into a
branch (no conflict detection) prefer fork-test-discard. For anything else, check what the target did since the fork, or fork-test-discard and re-run the
validated SQL on the target.

### What MERGE refuses, and what it finishes

Besides conflicting rows (above), each of these
is refused **before anything changes**, the source stays `Active`, and it can be merged
once the cause is gone.

| SQLSTATE | Refused when |
|---|---|
| `55000` | The target changed the definition of a table the branch changed (columns, constraints, a new UNIQUE index) |
| `55000` | The target **dropped and recreated** a table since the fork, even with an identical definition, and the branch changed its schema or only its rows |
| `55000` | The target changed the definition of, renamed or dropped a table since the fork, and the branch changed its rows: they were written for the old definition and are copied by position. The message names the table and what changed |
| `55000` | The branch was **created by an earlier release**, so its fork point is not recorded, and it changed rows. Recreate it from the current target, or copy its rows. A branch that changed no rows still merges |
| `55000` | The branch wrote rows of a table whose definition comes from an ancestor branch that is not merged into the target, or that merged into a branch since dropped |
| `23505` | A row the merge would put on the target has a PRIMARY KEY / UNIQUE key another target row holds. The message names the table, the constraint and the key |
| `23514` | A row the branch holds in a partition no longer belongs there under the target's partitions (one added since the fork claims it, say). The message names the partition: move or delete the row on the branch. The check reads every row the branch holds in a partition, changed or not |
| `55006` | An open transaction has staged writes on the source branch, or of one of the merge's tables on the target, `main` included: retry after it commits or rolls back |
| `55006` | A statement on `main` has claimed a key a merged row holds and has not written its row yet: retry |
| `55006` | Another merge has not finished and holds one of the tables, or a schema statement on one of the merge's tables is still running after the statement's 30 s budget: retry |
| `54000` | A merge or `ADD COLUMN` on a branch carries more changed rows of a table than one atomic write can hold. Nothing was changed. The message names the table: copy those rows in smaller transactions, or change fewer per branch |

`MERGE BRANCH main INTO x`, and a branch into itself, are refused outright.

On `main`, each table's changes land as **one ordinary transaction**: versions, logical WAL, replication
wait, conflict detection and the column store all come from its commit. A reader or a crash sees a table's
merge wholly or not at all, and `AS OF` sees it like any commit. Tables land one after another, and the merge
holds a table's changed rows in memory.

The rows a branch `ADD COLUMN` copied are not changes either: a row `main` updated or deleted
after the branch's `ADD COLUMN` keeps `main`'s change, and `main` reads the same default for it: a
merge adds the column to `main` by missing value, one atomic write that rewrites no row (a volatile
default rewrites main's rows in that write, up to `[storage] max_atomic_rewrite_bytes`, and the
copies main's other live branches take of those rows count against it too). What such a column can
refuse is asked before the merge changes anything: `54000` above the cap, and `23502` for a
`NOT NULL` column with no value if a row of main would stay without one (a row the branch deleted
or changed will not).

**A merge that stopped part way is unfinished, not undone.** After a failed write or a crash the
error says `run it again to finish it` (SQLSTATE `55006`). Run the same `MERGE BRANCH` again; the
next writable open also tries. Reads and DML on the target keep working meanwhile. Refused with
`55006` until it is finished: DDL on its tables on the target (and on main, for tables a branch
target inherits; `DROP TABLE` of a parent whose partition child it holds is refused whole), `DROP
BRANCH` of either end, `CREATE BRANCH` over the source's name or with either end as the parent, a
merge of its target, and a restore. The rerun validates keys again, on the tables that have not landed,
so a key main wrote meanwhile refuses it (`23505`) until that row is gone. A table that landed is left
alone: what main changed in it since stays.

A schema statement on main already running when the merge arrives completes: the merge waits for it,
then plans against the new state (and is refused `55000` if the definition moved). A statement on
another table holds nothing up.

**It does not always finish.** A step can find a state it refuses. Then abandon it:

```sql
MERGE BRANCH dev ABORT;   -- returns one row per table that may be partially changed
```

The source is `Active` again and everything the merge held is released. **What the merge already
did to the target stays**: nothing keeps a pre-image to undo it with, so inspect the tables it
names (they also go to the log at WARN). On `main` a table landed whole or not at all, so there is
nothing to repair. Merging the branch again is validated from scratch and lands every table again: rows
that landed are the merge's own, so it usually finishes; if the target changed underneath, expect a refusal
and recreate the branch from the current target. A physical standby refuses `ABORT`: that is its primary's
call.

A merge does not duplicate a key, and writers do not race it. It holds each table it changes exclusively,
as `ALTER TABLE` does: a statement writing such a table waits for it and then runs against what landed (an
`INSERT` of a merged key gets its ordinary `23505`), and the merge waits for the writers already there,
including an open transaction. Readers never wait. `[session] lock_timeout_ms` (default 30000) or a session's
`SET lock_timeout` bounds every wait: after it, `55P03` naming what holds the table, with nothing changed; retry it. A `REPEATABLE READ`
transaction keeps its snapshot, and if the merge changed a row it writes, its `COMMIT` gets a serialization
failure (`40001`): retry it.

### History note — two stale warnings you may encounter

Older copies of this skill, and `README.md` at HEAD, say `MERGE BRANCH` *"merges
nothing and reports success"* or that its conflict detection is *"unreliable."*
**Both are wrong**, and [4.16.0] retracts them explicitly:

> Correction to the filed issue: #72 was recorded as "MERGE BRANCH is a silent no-op,
> reports completed with 0 conflicts and merges 0 rows". That is wrong. Measured, the
> SQL path merges correctly and always did.

The "merges nothing" evidence came from tests driving `BranchTransaction` — an API
with no production callers, whose on-disk key encoding the real merge implementation
does not read. Those tests were removed in [4.16.0].

## Verbs

| Verb | Surface | One-liner |
|------|---------|-----------|
| create | SQL | `CREATE DATABASE BRANCH dev FROM main AS OF NOW;` |
| create (idempotent) | SQL | `CREATE DATABASE BRANCH IF NOT EXISTS dev FROM main AS OF NOW;` |
| create from past | SQL | `CREATE DATABASE BRANCH rehearsal FROM main AS OF TIMESTAMP '2026-08-24 12:00:00';` |
| switch | SQL / REPL | `USE BRANCH dev;` / `\use dev` |
| current | REPL | `\show branch` |
| list | SQL / REPL | `SHOW BRANCHES;` · `SELECT * FROM pg_database_branches();` / `\branches` |
| merge | SQL | `MERGE BRANCH dev INTO main;` — see the MERGE section |
| merge + cleanup | SQL | `MERGE BRANCH dev INTO main WITH (delete_branch_after = true);` |
| drop | SQL | `DROP DATABASE BRANCH dev;` (`DROP BRANCH dev;` also parses) |
| library: create | Rust | `db.create_branch("dev")?` |
| library: switch | Rust | `db.switch_branch("dev")?` |
| library: merge | Rust | `db.merge_branch("dev")?` (merges source into current) |
| library: drop | Rust | `db.drop_branch("dev")?` |
| library: list | Rust | `db.list_branches()?` |

`CREATE BRANCH` and `CREATE DATABASE BRANCH` are both accepted, as are the `DROP` /
`MERGE` / `USE` short and long spellings (`src/sql/parser.rs:419-443`).
**`LIST BRANCHES` is not in the grammar** — use `SHOW BRANCHES`.

## Recipes

### Recipe 1: Migration rehearsal
```sql
-- 1. Branch off main
CREATE DATABASE BRANCH migration_v3_to_v4 FROM main AS OF NOW;

USE BRANCH migration_v3_to_v4;

-- 2. Run the migration
ALTER TABLE orders ADD COLUMN currency TEXT NOT NULL DEFAULT 'USD';
UPDATE orders SET currency = 'EUR' WHERE customer_country = 'DE';

-- 3. Validate
SELECT currency, COUNT(*) FROM orders GROUP BY currency;

-- 4a. Recommended: discard the rehearsal branch and re-run the validated
--     migration SQL directly on main. Deterministic, no merge semantics involved.
USE BRANCH main;
DROP DATABASE BRANCH migration_v3_to_v4;
ALTER TABLE orders ADD COLUMN currency TEXT NOT NULL DEFAULT 'USD';
UPDATE orders SET currency = 'EUR' WHERE customer_country = 'DE';

-- 4b. Alternative: MERGE it back. Carries the column and the branch's own rows; refused
--     if main changed the table's definition since the fork. Rows both changed are
--     refused (see them with WITH (dry_run = true)) unless a strategy is named.
-- USE BRANCH main;
-- MERGE BRANCH migration_v3_to_v4 INTO main WITH (delete_branch_after = true);
-- SELECT currency, COUNT(*) FROM orders GROUP BY currency;

-- 4c. Sad path: discard
USE BRANCH main;
DROP DATABASE BRANCH migration_v3_to_v4;
```

### Recipe 2: Time-travel branch (rehearse against earlier state)
```sql
CREATE DATABASE BRANCH rewind FROM main
  AS OF TIMESTAMP '2026-08-24 09:00:00';

USE BRANCH rewind;
-- the branch sees data as it was at 09:00; live writes to main don't appear here
```
Requires time-travel, which is **off under the `fast` and `fast_ingest` profiles** and
on under `safe`, `balanced` and `agent`. See *A branch is a fork* for what `AS OF` can see.

### Recipe 3: Embedded library
```rust
let db = EmbeddedDatabase::new("./mydata")?;

db.create_branch("dev")?;
db.switch_branch("dev")?;

db.execute("INSERT INTO posts (title) VALUES ('experimental')")?;

db.switch_branch("main")?;
db.merge_branch("dev")?;          // merges "dev" into the now-active "main"
db.drop_branch("dev")?;
```
The public helpers emitted unparseable SQL until v4.16.0 (`merge_branch` omitted
`INTO`; `list_branches` emitted `LIST BRANCHES`). On ≥4.16.0 they are pinned by
`list_branches_helper_emits_parseable_sql` and friends.

### Recipe 4: Per-agent sandboxes
```sql
-- Each agent run starts with its own ephemeral branch:
CREATE DATABASE BRANCH agent_run_42 FROM main AS OF NOW;
USE BRANCH agent_run_42;
-- … agent does whatever it needs …
USE BRANCH main;
DROP DATABASE BRANCH agent_run_42;       -- always discard at end
```
This is the recommended pattern for letting an LLM execute SQL against a real DB
without write risk to `main` — and the primary reason branches exist. Agent runs
should fork, test, and discard. If an agent merges, it should dry-run first
(`MERGE BRANCH … WITH (dry_run = true)` or `hdb_branch_diff`) and keep the default
`fail` strategy, so a row main changed meanwhile is never silently overwritten.

## Pitfalls
- **Conflict detection is into main only** (from a branch of main, time travel on). Into a branch a row
  both sides changed is last-writer-wins, the branch being last.
- **Merge is "source into current"** for the library API. `db.merge_branch("dev")`
  merges `dev` into whatever branch you are on. Switch first, then merge.
- **Branches are per-DB-instance.** A branch created on one node is local to that node (a
  physical standby replicates the whole store; there is no per-branch replication).
- **Branches are not free while they live.** A row its parent changes costs a copy on every live
  child that still reads it, and a table its parent drops is a copy of every row. A row the parent
  INSERTS gives every such child a tombstone (the row is not there at its fork point), which the child's
  reads load from then on, and which stays when the parent deletes the row again: a branch's reads of a
  table grow with the rows its parent inserted since the fork (about 15 ms per 100,000 rows on a
  point read, release build). Drop branches you no longer need: `DROP BRANCH` deletes the branch's
  keys, in batches; a crash on the way is finished by the next open. The name is free at once.
- **Long-lived branches diverge.** The longer a branch lives, the more likely an
  undetected merge conflict, and the more it holds. Treat branches as short-lived units of work.
- **Schema statements on a branch run alone.** `CREATE TABLE`, `CREATE TABLE … AS`,
  `DROP TABLE` and `ALTER TABLE … ADD COLUMN` wait for other statements on the branch
  (up to 30 s, then `55006`), and new statements wait for them. They are refused with
  `55006` while another open transaction has staged writes of the table: commit or roll
  it back and retry.
- **A schema statement on a branch with live descendants costs a copy.** A child reads through its
  parent, so it first takes its own copy of the table: every row it sees, in chunks, on its own. O(rows). It is
  refused `55006` when the child cannot be alone in time or has staged writes of the table. A merged child stays
  in its own children's chains, so a live grandchild counts.
- **DROP / MERGE wait for running statements.** A `DROP BRANCH` or `MERGE BRANCH`
  waits (up to 30 s) for the statements running on that branch, then takes it out
  of service; a statement that starts on the branch meanwhile is refused at once
  with SQLSTATE `55006` ("is being dropped or merged; retry"), and a session bound
  to a branch that is gone gets `3D000` until it `USE`s another branch.
- **The REST merge route** (`POST /v1/branches/:name/merge`) takes `strategy` `auto`
  (default), `manual` (= `fail`), `theirs` (= `source_wins`) or `ours` (= `target_wins`);
  `GET /v1/branches/:name/diff?target=main` returns the diff as JSON. In the shell:
  `\branch diff dev main`, `\branch merge dev main --dry-run --strategy target_wins`.
  MCP: `heliosdb_branch_diff`, and `strategy` / `dry_run` on `heliosdb_branch_merge`.

### Fixed in v4.18.0 — do not work around these any more
- **A branch that ever had a child could not be dropped.** The parent's children list
  was never pruned, so `DROP BRANCH` reported *has N child branch(es)* permanently,
  with no workaround. Fixed.
- **Merged branches vanished from the catalog.** `pg_database_branches()`,
  `pg_branch_stats()`, `pg_branches()` and `SHOW BRANCHES` filtered to `Active`, so
  merge history was unreachable. These four now report `Active` **and** `Merged`
  (`Dropped` stays hidden). **This changes row counts** — anything counting rows from
  those views now sees merged branches too. Operational listings (branch
  resolution, REST `/branches`, MCP) are deliberately still `Active`-only.

## Doc drift — sources that disagree with this file

| Source | Says | Status |
|---|---|---|
| Marketing repo Nano kit (v3.58.0) | "MERGE BRANCH is unreliable today" | Stale; also 3 majors behind |

When these disagree with `CHANGELOG.md` and the test suite, the changelog and tests win.

## See also
- `docs/guides/branching-modes.md` — full 5-mode pros/cons matrix, `[storage]` tuning parameters, and live/HWM telemetry queries.
- `docs/guides/branching-comparison.md` — best branch mode per scenario and comparison vs. Dolt, Doltgres, Neon, Xata & Turso.
- `heliosdb-nano-time-travel` — point-in-time queries; required for `AS OF TIMESTAMP` forks.
- `heliosdb-nano-transactions` — an alternative isolation surface for multi-step work.
- `tests/branch_sql_integration_tests.rs`, `tests/branch_merge_surface_tests.rs` — the behavior matrix.
- `docs/guides/ha_cluster_tutorial.md` — multi-node branching.
