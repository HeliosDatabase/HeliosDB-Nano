# Time-Travel Queries

HeliosDB-Nano versions `INSERT`, `UPDATE`, and `DELETE` commits on `main` (including the autocommit primary-key fast path) so applications and operators can inspect historical snapshots or fork recovery branches without restoring backups.

## SQL Query Syntax

```sql
-- Query state as of an exact timestamp
SELECT * FROM products AS OF TIMESTAMP '2026-04-01 12:00:00';

-- Query state as of a specific transaction sequence
SELECT * FROM products AS OF TRANSACTION 12345;
```

In the interactive REPL, list recorded snapshot points with:

```sql
\snapshots
```

## Forking a Branch from History

Combine time travel with zero-copy [Branching](branching.md) to investigate or extract pre-incident data safely:

```sql
CREATE DATABASE BRANCH rewind FROM main AS OF TIMESTAMP '2026-08-24 09:00:00';
USE BRANCH rewind;
SELECT COUNT(*) FROM products;
```

## Configuration, Retention & Operational Rules

- **Agent profile & retention:** Set `profile = "agent"` in `heliosdb.toml` (see [`config.example.toml`](../../config.example.toml)) to keep `time_travel_enabled = true` alongside group commit. History retention is disk-budgeted via `[storage] version_retention` so background GC reclaims expired versions automatically.
- **`main` owns history:** Branches do not retain independent version histories, so running `SELECT … AS OF` inside a branch session is refused; switch to `USE BRANCH main` for point-in-time queries, or fork a branch using `CREATE DATABASE BRANCH ... FROM main AS OF TIMESTAMP '…'`.
- **Schema barriers (`0A000`):** Historical queries/forks spanning an earlier `DROP COLUMN`, `RENAME COLUMN`, `ALTER COLUMN … SET STORAGE`, `ALTER COLUMN … TYPE`, `RENAME TO`, or `REFRESH MATERIALIZED VIEW` are refused explicitly when stored row positions cannot be decoded under the older layout. (`AS OF NOW` and timestamps after fresh row writes always succeed.)
- **Delete versioning cost:** With time travel ON, `DELETE` records an event in the version index (and autocommit PK `DELETE` writes a snapshot entry), reducing debug-build autocommit PK `DELETE` throughput by `~15%` and adding `~30%` to a 10,000-row bulk `DELETE`. Disabling time travel when point-in-time audit is unnecessary eliminates this overhead.
