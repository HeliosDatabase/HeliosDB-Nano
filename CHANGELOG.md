# Changelog

All notable changes to HeliosDB Nano will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [5.6.1] - 2026-12-31

### Fixed
- **Crash-safe external SST bulk `COPY` (`>= 16,384` rows) — affects `v5.3.1`–`v5.6.0` (`v5.2.1` unaffected):**
  - In `v5.3.1` through `v5.6.0`, the fast external SST bulk `COPY` path committed its metadata `WriteBatch` (`counter:<table>`, `vmeta:` version markers, `snapshot:` records, and any earlier statements inside the same explicit `BEGIN ... COMMIT` block) **before** ingesting the staged `.sst` file into RocksDB. A crash (`SIGKILL`/`SIGABRT`/power loss) or I/O error (`ENOSPC`) in that window left metadata and sibling transaction writes committed while all copied rows were missing (and `ENOSPC` deleted the staged `.sst` file via RAII cleanup). Single-statement `COPY` calls that already returned `Ok` completed ingest and are unaffected; `v5.2.1` and earlier did not have this path.
  - **Fix (two layers):**
    1. Mixed explicit transactions (containing any `TRUNCATE`, `INSERT`, `UPDATE`, `DELETE`, DDL, or escrow write alongside bulk `COPY`) now bypass external SST staging or materialize into the single atomic RocksDB `WriteBatch` at `COMMIT`.
    2. Pure bulk `COPY` fsyncs the staged `.sst` file and directory entry, writes a durable `pending_sst:<id>` intent record in the **same** metadata `WriteBatch`, disarms RAII deletion before submitting, ingests via hardlink/copy fallback so the staged `.sst` remains untouched until `pending_sst:<id>` is durably cleared, fences the live engine on ingest error, and completes pending ingests idempotently on reopen (even across repeated crashes during recovery). Missing staged `.sst` files fail open loudly.
  - **Backup, dump, and standby safety:** Physical-replication primaries route large `COPY` through the normal WAL `WriteBatch`. Online backups (physical and logical) serialize against in-flight SST ingest via `WriteGate` and refuse stores with unrecovered `pending_sst:*` records. `ReadOnly`, `PhysicalSnapshot`, `PhysicalStandby`, and `checkpoint_transfer::export` also refuse unrecovered `pending_sst:*` records; offline `heliosdb-nano dump` recovers pending ingests automatically on open (and refuses if a staged `.sst` is missing).
  - **Performance trade-off (mixed transactions only):** Standalone plain `COPY` keeps the fast sorted SST path and is not materially affected (`0.980x`, `0.747s` vs `0.731s` at `500,000` rows). Mixed explicit transactions combining `TRUNCATE`/other writes with `>= 16,384`-row `COPY` now commit through the normal atomic `WriteBatch` so all rows commit together with the other writes: about **29% lower throughput** at **50,000 rows** (`0.288s` vs `0.205s`, `0.714x`) and about **58% lower throughput** at **500,000 rows** (`1.575s` vs `0.666s`, `0.423x`, ~2.4x elapsed time) than `v5.6.0` (5 alternating runs).
  - **Upgrade / downgrade notes:** `v5.6.1` uses a separate staging prefix (`hdb_copy_sst_*.sst`) and **never deletes** legacy `hdb_bulk_*.sst` files left behind by `v5.3.1`–`v5.6.0`. Because an older crash before `COMMIT` produces the same file shape, legacy `hdb_bulk_*.sst` files are kept untouched and **not** auto-ingested; on startup, `v5.6.1` logs a warning containing the table name, row count, and file path. If you see that warning (or experienced a failed/interrupted bulk `COPY` on `v5.3.1`–`v5.6.0`), keep a copy of the entire data directory, check table row counts before reloading, and contact `support@heliosdb.com` for recovery assistance. Unreferenced `v5.6.1+` `hdb_copy_sst_*.sst` files are swept safely once zero `pending_sst:` intents remain. Clean `v5.6.1` stores (with zero `pending_sst:` records) remain readable by `v5.6.0`. Do **not** downgrade a store that still has unrecovered `pending_sst:*` records — reopen with `v5.6.1` read-write first so recovery finishes.
- **`DISCARD ALL` / `DISCARD TEMP` / `DISCARD TEMPORARY` now drop session temporary tables — verified affected on `v5.2.1`–`v5.6.0`:**
  - Previously, `DISCARD ALL`, `DISCARD TEMP`, and `DISCARD TEMPORARY` returned `CommandComplete` without dropping the session's `pg_temp_<pid>.*` temporary tables (breaking pooled-connection isolation when a pooler recycles connections via `DISCARD ALL`).
  - `DISCARD ALL`, `DISCARD TEMP`, and `DISCARD TEMPORARY` now drop every temporary table owned by the calling session (along with its indexes, owned `SERIAL`/`IDENTITY` sequences, triggers, constraints, statistics, and columnar sidecars), clear owned sequence `currval` entries, invalidate cached SQL plans/unnamed Parse templates (so prepared statements never return stale temp rows and permanent tables of the same name become visible again immediately), and reset `holds_temp_tables` once zero remain — leaving other sessions' temporary tables and permanent tables untouched.
  - `DISCARD ALL` and `DISCARD SEQUENCES` now reset session `lastval()` / `currval()` state; `DISCARD` statements are now accepted on the PostgreSQL extended query protocol (`Parse`/`Bind`/`Execute`); `DISCARD ALL` inside an active transaction block is refused with SQLSTATE `25001` (matching PostgreSQL, transitioning the transaction to aborted `25P02` without dropping temp tables or resetting session state); and any `DISCARD` inside an aborted transaction returns SQLSTATE `25P02`.
- **Recursive CTEs with three or more anchor terms — affects `v5.6.0` (`v5.5.1` and earlier unaffected):**
  - In `v5.6.0`, balanced `UNION` planning placed anchor term(s) inside the right-hand branch of the top `UNION` for `WITH RECURSIVE` queries with `>= 3` anchor terms (`UNION`, `UNION ALL`, `VALUES`, or recursive joins). The executor repeated those anchor term(s) on every recursion step (silent wrong rows; no error).
  - **Fix:** Iteratively flatten top-level matching-`ALL` `UNION` nodes and split all non-recursive anchor terms ahead of the recursive term(s) before iteration (zero-clone fast path for standard 2-branch unions).
  - **User action:** Recompute or refresh any tables or materialized views populated from `WITH RECURSIVE` queries with three or more anchor terms on `v5.6.0`.
- **Synchronous / semi-synchronous standby confirmation across all fast paths and MySQL — affects `v5.0.0`–`v5.6.0`:**
  - Under `sync_timeout_action = "fail"` with `min_acks` exceeding live standbys, PostgreSQL simple/extended fast paths could drop the nested `report_scope` unconfirmed-commit slot before checking it, and MySQL wire DML did not carry a `report_scope` slot, allowing the server to return success even when the standby acknowledgement timed out.
  - **Fix:** Capture unconfirmed-commit notifications inside the task-local scope (`report_scope_with_unconfirmed`) on all PostgreSQL simple/extended fast paths (and verify `COPY FROM STDIN` routes through `send_command_complete`), and wrap MySQL wire statement execution in `report_scope` when synchronous wait is active (checking `take_unconfirmed()` before sending `OK`, returning error `1180` / `HY000`).
  - **User action:** Writes confirmed without the required standby copy prior to upgrading to `v5.6.1` **cannot be identified afterwards**.
- **Owned `SERIAL` / `IDENTITY` sequences and identity row counters advance atomically on `MERGE BRANCH` — affects `v5.6.0` (`v5.5.1` and earlier unaffected):**
  - In `v5.6.0`, `MERGE BRANCH` did not advance row-counter-backed `SERIAL` / `IDENTITY` generators after a `TRUNCATE ... RESTART IDENTITY` on `main` or owned `SERIAL` / `IDENTITY` backing sequences past merged keys, causing duplicate-key errors on subsequent inserts.
  - **Fix:** Inside `MERGE BRANCH`'s atomic commit transaction, restore merged-key row-counter advancement (staged in the transaction and applied to the live counter only on `WriteOutcome::Applied`) and advance owned `SERIAL` / `IDENTITY` backing sequences (walking partition parents to the root owning table) past the highest (or lowest for descending sequences) merged key value, invalidating the sequence cache only when `WriteOutcome::Applied` succeeds (aborted/conflicting merges leave generators unchanged).
  - **User action:** To check and raise any sequence left behind after a `MERGE BRANCH` on `v5.6.0`:
    - Check: `SELECT last_value, is_called FROM <seq>;` compared with `SELECT MAX(<col>) FROM <table>;`
    - Fix: `SELECT setval('<seq>', COALESCE((SELECT MAX(<col>) FROM <table>), 1), true);` (or `ALTER SEQUENCE <seq> RESTART WITH <max_plus_1>;`).
- **Row-level security (RLS) privilege-catalog ownership resolution — affects `v5.0.0`–`v5.6.0`:**
  - **Scope:** Only databases using row-level security where a table changed owner (`ALTER TABLE ... OWNER TO`), or an owner role was dropped and recreated under the same name, or an owner role was renamed.
  - **What could happen:** Previously, RLS read table ownership from a separate record written at `CREATE TABLE` time rather than from the privilege catalog. After an ownership transfer, role drop/recreation, or role rename, a former owner (or a newly created role with the same name) could still be treated as the table owner for RLS exemption and management checks, and stored view-owner records could fall out of sync on role rename.
  - **Fix:** The privilege catalog is now authoritative whenever it holds an owner record; trust-mode operator logins (names not in `pg_roles`, without `SET ROLE` / `SET SESSION AUTHORIZATION`) retain `v5.6.0` creator ownership on non-temporary tables they created (row-level security does not treat them as superusers; other privilege checks are unchanged from v5.6.0); `ALTER ROLE ... RENAME TO` updates stored view-owner records; `ALTER TABLE ... OWNER TO` (including `OWNER TO postgres`) and `DROP ROLE` delete legacy `meta:relowner:` records atomically; and binary dump restores skip legacy `meta:relowner:` records.
  - **User action:** Upgrade in place to `v5.6.1` (no migration or data conversion is needed; existing databases take effect immediately on open), and check whether former table owners still need any granted privileges on affected tables. If you cannot upgrade immediately, run `ALTER TABLE <table> FORCE ROW LEVEL SECURITY` as `postgres` (verified on `v5.6.0`; note this also enforces policies for the current table owner). If a database started under `trust` auth, created tables as an uncataloged login (e.g., `app`), and later ran `CREATE ROLE app` (with a password), `v5.6.0` treated that role as owner for RLS whereas `v5.6.1` does not (because the privilege catalog records `postgres` as owner); remedy: run `ALTER TABLE <table> OWNER TO app;` as `postgres` (verified on a `v5.6.0` store). Any table lacking an ownership record in the privilege catalog defaults to `postgres` as owner for RLS purposes (apart from uncataloged trust-mode operator logins on tables they created; catalog-role table creations record the owner in the privilege catalog, whereas trust-mode operator logins do not).
  - **Downgrading to `v5.6.0`:** Tables created by a catalog role on `v5.6.1` do not write a legacy `meta:relowner:` record, so after downgrading to `v5.6.0` that role does not see its own `v5.6.1`-created tables in full under RLS and cannot manage their row-level security there (`postgres` can; operator-created tables retain their record).
- **Third-party dependency security updates (`RUSTSEC-2026-0649`, `RUSTSEC-2026-0650`, `RUSTSEC-2026-0659`, `RUSTSEC-2026-0592`) — affects all earlier versions:**
  - Updates `serde_json` (`1.0.149` → `1.0.157`) and `url` (`2.5.8` → `2.5.9`, with `form_urlencoded` `1.2.2` → `1.2.3`). Without this update, a specially crafted JSON value from a user who may run queries can stop the server.
  - **User action:** Upgrade in place to `v5.6.1`. There is no workaround except allowing only trusted users to run queries.

## [5.6.0] - 2026-12-29

### Added
- **Full PostgreSQL 18 declarative partitioning (Waves P1–P5):** Atomic partition DDL, OID/catalog parity, foreign keys on partitioned tables, 2-phase `DETACH PARTITION ... CONCURRENTLY` / `FINALIZE`, expression/collation/opclass partition keys, PostgreSQL `hash_any` + `satisfies_hash_partition`, MySQL inline `PARTITION BY` syntax, and branch-local partition DDL + `MERGE BRANCH` replay.
- **AI-Native & Modern partitioning (Waves P6–P8):**
  - `AUTO LIST` and `INTERVAL` automatic child partition creation with `LIFECYCLE` quantization tiers (`HOT` / `WARM` / `COLD` / `EXPIRE`).
  - `PARTITION BY VECTOR` Voronoi centroid partitioning with `nprobe` pruning, online 2-means split, and O(1) partition drop.
  - `PARTITION BY REFERENCE (fk)` colocated child-table partitioning mirroring parent placement.
  - **Hidden transforms in a partition key:** `PARTITION BY RANGE | LIST | HASH` over `day(ts)`, `month(ts)`, `year(ts)`, `hour(ts)`, `truncate(k, N)`, and `bucket(k, N)`. Conditions on the column itself choose the partitions, and a primary or unique key need not contain the column. See [Partitioning](docs/compatibility/partitioning.md).
  - **Multi-dimensional Liquid Clustering:** `PARTITION BY HILBERT` and `ZORDER` with auto-split growth, `hdb_curve_partitions`, box pruning, and `REBALANCE PARTITIONS` (`3.12×` / `2.55×` faster scaling).
  - **Graph community partitioning:** `PARTITION BY COMMUNITY` with `LEIDEN` / `LABEL_PROPAGATION` rebalance (`-99.85%` cross-partition edge cut) and `= ANY($1)` local hop pruning.
- **Full sequence-backed `SERIAL` / `BIGSERIAL` / `SMALLSERIAL` and `GENERATED ... AS IDENTITY` support:** Every `SERIAL` and `IDENTITY` column now gets its own `<table>_<column>_seq` sequence across non-PK, composite-PK, and partitioned tables, transactions, branches, `ON CONFLICT`, `COPY`, `MERGE`, `AUTO_INCREMENT` over MySQL wire, and dumps (resolving the `v5.5.1` Known Issue).

### Changed
- **RocksDB Phase 0 zero-breakage optimizations:** Zero-copy `get_pinned`, `raw_iterator_opt` scans with `readahead_size` / `fill_cache(false)`, coarse `RowCache` clock, and `SstFileWriter` Ribbon/2-level index options.
- `x >= 5 AND x <= 5` on a partition key now finds the partitions `x = 5` does, for `HASH` and `LIST` as well. A `DATE` constant prunes the partitions of a timestamp key.
- **All `v5.5.1` fixes carried forward:** Security/RLS token enforcement, fail-closed redo recovery (`--accept-redo-loss`), TDE rotation backups and live online restore, atomic table/index renames + standby replay, ART/SMFI snapshot fencing, `SELECT DISTINCT ... LIMIT` pushdown fix, window-function subquery materialization, and `server_version` / `SELECT version()` reporting `18.0 (PG Wire Protocol v3.0; HeliosDB Nano 5.6.0)` (`server_version_num = 180000`).

### Fixed
- `=`, `<`, `<=`, `>`, `>=`, and `BETWEEN` compare two `TIME` values in row-by-row conditions.
- A condition on a partition key no longer skips partitions with matching rows when the constant is `NaN`, or a text that a comparison and a cast read as two different times.
- **Every `SERIAL` and `IDENTITY` column is numbered (see `changelog.d/generated-columns-serial-identity.md` for full upgrade notes):**
  - Preserves `(START WITH ... INCREMENT BY ...)` identity options; refuses given values on `GENERATED ALWAYS` (`428C9`) unless `OVERRIDING SYSTEM VALUE` / `OVERRIDING USER VALUE` is specified; refuses omitted non-serial composite-PK parts (`23502`); `ADD COLUMN ... SERIAL` backfills existing rows; `nextval` works on sequences created in the same transaction; generated columns/volatile defaults see the assigned identity value.
  - **Upgrade notes:** Legacy `SERIAL`/`IDENTITY` columns receive sequences lazily on first writable open (existing `NULL`s stay `NULL` until backfilled); non-integer identity columns are now refused (`22023`); SQL dumps may emit `OVERRIDING SYSTEM VALUE` (unreadable by `5.5.0`); partitioned `ADD COLUMN ... SERIAL` and adding/dropping identity on partitioned tables are refused (`0A000`).

## [5.5.1] - 2026-12-29

### Security
- **Internal tables and views hidden from HTTP table APIs:** `_auth_*`, `_hdb_*`, `hdb_app.*`, `helios_*`, `__mv_*`, `pg_*`, `information_schema.*`, system dictionary views (`hdb_*`, `sqlite_*`, `heliosdb_*`, `hdb.*`, `mysql.*`, `performance_schema.*`), and views or materialized views reading them now return `404` (`42P01`) on `/rest/v1`, `/v1/branches/:branch/tables`, `/v1/branches/:branch/tables/:table/data`, and GraphQL, keep an isolated `ddb_*` namespace in the DynamoDB API, are excluded from branch diff/patch/conflicts and `hdb_branch_diff*` RPCs, and emit no realtime events. Use SQL for administration.
- **Row-level security policies enforced for token users over HTTP by default:** On tables with `ENABLE ROW LEVEL SECURITY`, requests carrying an app-user JWT now enforce the policies of the token's database role (`role`, or `sub` fallback) across `/rest/v1`, GraphQL, `/v1/branches/:branch/tables/:table/data`, `/v1/query`, `/v1/execute`, `/v2`/`/v3` pipelines, Pinecone, DynamoDB, and realtime events — including when paired with `X-HeliosDB-Authorization: Basic ...`. `service_role` keys, unauthenticated requests, and tables without RLS are unchanged; role `GRANT` checks remain behind `[api] enforce_token_roles` (default `false`), though protocol routes with `enforce_token_roles = false` bind unreadable tokens to an empty `nobody` identity until rejected. View/materialized-view creator `search_path`, OADS/MCP/Hrana metadata isolation, and app-store/Pinecone/DynamoDB server rights are also hardened. See [Policies for App Users](docs/guides/baas.md#policies-for-app-users).
  - **Upgrade checks:** Verify every token role exists in `pg_roles` (e.g., `authenticated`, `anon`) and has `SELECT`/`INSERT`/`UPDATE`/`DELETE` policies (`SELECT * FROM pg_policies`); tokens whose role is missing, superuser, `BYPASSRLS`, or reserved (`postgres`, `helios`, `public`) receive only `PUBLIC` policies (no rows if none exist). Policies comparing `current_user` now see the token's role (whereas `DEFAULT current_user` remains the server account), and refused rows return HTTP `403` (`42501`, previously `409`).
- **Token verification and user-scoped documents and agent memory:** Invalid, expired, or deleted-user tokens now fail closed with `401` (`PGRST301`) across all HTTP and WebSocket surfaces (`Authorization: Bearer`, `apikey`, `x-api-key`, `/rest/v1` `?apikey=`, WebSocket `apikey`/`token`). `/v1/documents`, `/v1/agents/memory`, and `/v1/chat/completions` (`rag` / `session_id`) scope rows by the verified token's `sub` (`anon` keys and tokens without `sub` receive `403` on writes and empty lists; `service_role` and direct SQL / Basic clients continue to see all rows).
  - **Upgrade backfill:** Legacy rows created by earlier releases with `owner = 'authenticated'` remain visible only to administrators (`service_role` or direct SQL) until reassigned to the user's `id` from `_auth_users` across all four `hdb_app` tables:
    `UPDATE hdb_app.documents SET owner = '<user-sub>' WHERE owner = 'authenticated';` (and the same for `hdb_app.document_chunks`, `hdb_app.agent_sessions`, and `hdb_app.agent_messages`).
- **Hrana baton isolation & `[api] enforce_token_roles`:** Hrana batons are accepted only from the user who opened the stream. Setting `[api] enforce_token_roles = true` also enforces the token role's database `GRANT`s across HTTP endpoints (refusing unknown, superuser, or reserved roles with `403` / `42501`).

### Added
- **JWT claim settings for RLS policies:** Policies can read `current_setting('request.jwt.claim.sub', true)`, `request.jwt.claim.role`, and `request.jwt.claims` from verified request tokens (`SET` cannot spoof them; `auth.uid()`, `auth.role()`, and `auth.jwt()` are not built-ins — use `current_setting(...)`).
- **Damaged redo log refusal & explicit opt-in (`--accept-redo-loss`):** Opening a database whose direct redo log has torn middle blocks, an overwritten start block, or missing segments now refuses to open *before* touching RocksDB (`"Nothing was changed"`), preventing silent loss of committed writes. Operators may restore from backup/standby or pass `heliosdb-nano start --accept-redo-loss --data-dir <dir>` (embedded: `StorageConfig::accept_redo_loss`; ignored in TOML config). A full redo ring now returns `SQLSTATE 53000` instead of overwriting uncheckpointed commits. See [Crash Recovery](docs/guides/crash-recovery.md).
- **Post-rotation backup recovery options:** `heliosdb-nano restore` and `dump verify` add `--config <FILE>` and `--source-data-dir <DIR>` (for stopped pre-5.5.1 data directories) to open pre-5.5.1 sealed dumps created after a key rotation. Library API adds `DumpEncryptionSecret::Keyring` and `PhysicalBackupManifest.kek_fingerprint`.
- **Server request caps:** Added `[server]` / CLI caps for HTTP request bodies, SQL statement size, query nesting depth, GraphQL query depth/field count, and `[storage] snapshot_wait_timeout_ms` (`55P03` on lock/snapshot waits instead of hanging).

### Changed
- **PostgreSQL compatibility version reporting:** Updated `server_version` (`SHOW server_version`) to `18.0 (PG Wire Protocol v3.0; HeliosDB Nano 5.5.1)`, `SELECT version()` to `PostgreSQL 18.0 (PG Wire Protocol v3.0; HeliosDB Nano 5.5.1)`, and `server_version_num` to `180000`.
- **Atomic multi-row HTTP inserts & RLS branch diffs:** Multi-row inserts via `/rest/v1/:table`, `/v1/branches/:branch/tables/:table/data`, and GraphQL `insert_*` execute as a single atomic statement when user-scoped RLS policies apply; branch comparisons (`diff`, `patch`, `conflicts`, `hdb_branch_diff*`) omit tables governed by user-token RLS policies.
- **Backup & key rotation hardening:** Sealed dumps (`HBAK0001`) wrap the backup key under both the active KEK and active DEK (retiring old DEKs safely in the keyring), KEK/DEK rotations durably flush the manifest before activating in-memory keys, `ROTATE KEY ENCRYPTION KEY TO PASSPHRASE` is refused, live `RESTORE DATABASE ... WITH (as_branch = ...)` uses the active in-memory keyring even after retired key files are removed, physical `restore` refuses non-empty target directories with key-fingerprint diagnostics on wrong-key errors, failed physical/logical backups preserve prior output files, and temporary dump files use `0o600` + `flock` with stale-file cleanup after 1 hour.
  - **Upgrade note:** Releases up to `5.5.0` refuse `5.5.1` sealed backups (`"Unsupported sealed backup key mode 3"`) and WAL segments (`"unknown header flags"`) — upgrade WAL archive readers before writers. Upgrade before running `ALTER SYSTEM ROTATE DATA KEY` again, take a fresh backup right after upgrading so the new backup carries the updated key-wrapping header, and keep `--source-data-dir` available while pre-`5.5.1` post-rotation backups are needed.

### Fixed
- **Vector indexes and transactional table renames:** `ALTER TABLE ... RENAME TO` and `SET SCHEMA` now move vector indexes, `ANALYZE` statistics, and row counters atomically with the table; transactional renames take effect at `COMMIT` (and clean up on `ROLLBACK`) instead of half-applying immediately, and same-transaction reads/writes of an already-renamed table are refused (`0A000`) instead of silently returning zero rows. Physical standbys follow renamed table indexes cleanly.
  - **Upgrade note:** For tables with non-persistent vector indexes renamed under an earlier release, opening the database once with 5.5.1 rebuilds any misplaced index from its table's rows. For indexes created `WITH (persistent = true)` on a renamed table — or any table renamed, written to, and renamed back — run `DROP INDEX` and `CREATE INDEX` (`REINDEX` does not rebuild vector indexes).
- **Direct redo crash recovery:** Reserved ring space before staging commits, handled pre-5.5.1 redo log layouts cleanly, checkpointed redo before bulk SST ingest, and hardened `WriteGate::delete` / `RedoTicket` rollback paths.
- **Key lookups & Top-K index consistency:** Fenced concurrent mutations and bulk SST batch ingestion during ART/SMFI/Top-K scans, repaired stale key lookups after index rebuilds and NaN float filter repair, and fixed fruitless-scan caching.
- **REST filters & boolean/interval parsing:** Enforced all `/rest/v1` query filters (including multiple predicates on the same column and `HH:MM:SS` interval literals such as `24:00:00`), rejected filterless or windowed (`limit`/`offset`/`order`) `PATCH`/`DELETE` and reserved parameter names (`400`), tightened `pg_catalog` / strict boolean parsing (`true`/`false`/`t`/`f`/`on`/`off`/`yes`/`no`/`1`/`0`, `22P02` otherwise), and preserved left-hand constants in reversed comparisons (`20 < x`, `$1 >= x`).
- **SQL parsing & DML clause correctness:** Fixed `IS [NOT] DISTINCT FROM` operator precedence with `AND`/`OR` (including stored trigger `WHEN`, partial/expression indexes, `CHECK` constraints, defaults, and materialized views — see SQL check queries below), wired `FETCH FIRST n ROWS ONLY`, fixed `UPDATE`/`DELETE ... ORDER BY ... LIMIT`, enforced `LIMIT` inside transactions and `AS OF`, fixed MySQL `--` comment handling (whitespace required) and string literal preservation in text rewrites, fixed long-text index lookups across restarts, and fixed `TRUNCATE ... RESTART IDENTITY` row counters. *(Statements that previously accepted and ignored clauses — `UPDATE ... FROM`, `DELETE ... USING`, `SELECT TOP`, `GROUP BY ALL`, `QUALIFY`, `FOR JSON`/`XML` — now fail explicitly with `0A000`.)*
- **`DELETE ... RETURNING` parsing and `?` parameter cache isolation:** Fixed `DELETE FROM <table> RETURNING returning <op>`, `returning AS alias`, and parenthesized expressions (`(returning)`, `(a, b)`), tightened `RETURNING` token detection across infix operators, leading comments, and `LEFT`/`RIGHT`/`QUALIFY`/`PREWHERE`, and isolated `?` parse-cache entries by SQL dialect. Where `DELETE FROM t returning RETURNING -1` and `DELETE FROM t RETURNING returning - 1` produce identical unquoted token streams, `RETURNING returning <op>` takes precedence over bare unquoted table alias `returning` (use `AS returning` or `"returning"` with unary `-1`/`+1`/`~1`).
- **Deferred foreign key `COMMIT` after `DROP TABLE ... CASCADE`:** `COMMIT` now validates deferred foreign keys against the transaction's own resulting schema so dropping the referenced parent table with `CASCADE` no longer triggers a false FK violation.
- **Committed procedure / `DO` block non-retry on conflict:** A `CALL` or `DO` block that already committed an inner batch via `COMMIT` no longer re-executes after a subsequent `40001` serialization conflict (suppressing automatic retry and retry hints).
- **Correlated scalar subqueries over joins:** Predicates over a join whose subquery references the other side of the join now remain above the join in `WHERE` (or fail cleanly with `0A000` in `JOIN ... ON`) instead of being pushed to one input and silently returning zero rows.

### Known Issues
- **`SERIAL` / `BIGSERIAL` / `SMALLSERIAL` and `GENERATED ... AS IDENTITY` on non-PK or composite/partitioned columns:**
  A `SERIAL`, `BIGSERIAL`, `SMALLSERIAL`, or `GENERATED ... AS IDENTITY` column is auto-numbered only when it is the sole integer primary key column of a non-partitioned table. Elsewhere, an `INSERT` that omits it succeeds and stores `NULL` (or generates unintended values on omitted integer composite-PK columns, or overlaps across partitions). Full support is scheduled for `5.6.0`.
  - **Workaround (new table):**
    ```sql
    CREATE SEQUENCE orders_numbers;
    CREATE TABLE orders (id TEXT PRIMARY KEY, n BIGINT NOT NULL DEFAULT nextval('orders_numbers'));
    ```
  - **Workaround (existing table; stop writes first):**
    ```sql
    ALTER TABLE orders ALTER COLUMN n DROP IDENTITY IF EXISTS;  -- also for SERIAL
    CREATE SEQUENCE orders_numbers;
    SELECT setval('orders_numbers', (SELECT max(n) FROM orders)); -- if existing rows have values
    UPDATE orders SET n = nextval('orders_numbers') WHERE n IS NULL;
    ALTER TABLE orders ALTER COLUMN n SET DEFAULT nextval('orders_numbers');
    ALTER TABLE orders ALTER COLUMN n SET NOT NULL;
    ```
    Sequence values are unique across restarts (gaps of several hundred may appear after restart), and explicit values are accepted even on `GENERATED ALWAYS` columns.
- **`REFRESH MATERIALIZED VIEW` inside explicit transactions:** `REFRESH MATERIALIZED VIEW` currently executes with autocommit semantics even inside a `BEGIN` block (a subsequent `ROLLBACK` does not revert the refreshed view). Transactional `REFRESH MATERIALIZED VIEW` with index undo is scheduled for `5.6.0`.
- **Stored `IS [NOT] DISTINCT FROM ... AND/OR` expressions from earlier releases:** Views, policies, routines, trigger `WHEN` clauses, and partial/expression indexes recover automatically (drop & recreate if a unique expression index reports duplicates on open). Existing `CHECK` constraints, generated columns, column defaults, and materialized views created under an earlier release retain the old parenthesized grouping (`DISTINCT FROM (...)`) and should be recreated; inspect affected constraints/columns with:
  ```sql
  SELECT constraint_name, check_clause FROM information_schema.check_constraints
  WHERE check_clause LIKE '%DISTINCT FROM (%';
  SELECT table_name, column_name, column_default, generation_expression FROM information_schema.columns
  WHERE column_default LIKE '%DISTINCT FROM (%' OR generation_expression LIKE '%DISTINCT FROM (%';
  ```

## [5.5.0] - 2026-12-23

Full release notes: [`docs/release-notes/v5.5.0.md`](docs/release-notes/v5.5.0.md).

### Added
- **Four HTTP Wire-Compatibility Protocols (`#![forbid(unsafe_code)]`, zero new crate dependencies, fail-closed `501` boundaries, documented in [`docs/HTTP_PROTOCOLS.md`](docs/HTTP_PROTOCOLS.md)):**
  - **Pinecone HTTP API (`N-P03`):** Control plane (`/indexes`, `PATCH`/`DELETE` with `deletion_protection`) and data plane (`/vectors/{upsert,fetch,update,delete,list}`, `/query`, `/describe_index_stats` on path-scoped and root host aliases via `X-Pinecone-Index`). Backed by real persistent SQL tables (`pinecone_<sanitized_name>`) + persistent HNSW + TDE, SQL `JOIN` interoperability, full `$eq/$ne/$gt/$gte/$lt/$lte/$in/$nin/$exists/$and/$or` metadata filters, sparse vectors, BM25 `hybridText` fusion, repeated `?ids=...` `RawQuery` fetch, and fail-closed `501` on `/collections`, `/bulk/imports`, `/assistants`, sparse-only indexes, and pod scaling (`tests/pinecone_http_e2e.rs` 2/2).
  - **libSQL / Hrana HTTP `/v2` + `/v3` Pipeline Hardening (`N-P06`):** Mounted `/v3` and `/v3/pipeline` alongside `/v2`, populated `last_insert_rowid`, `rows_read`, and `rows_written`, deduplicated repeated named parameters (`:name`/`@name`/`$name`), upgraded `describe` for positional/named placeholders and `PRAGMA`, added branch-scoped `PRAGMA table_info`, added SQLite scalar helpers (`last_insert_rowid()`, `typeof()`, `json_extract()`, and `DATETIME('now', '+/-N unit')`), fail-closed `HRANA_UNSUPPORTED` on streaming cursors, and verified 16 concurrent HTTP writers with no single-writer lock (`tests/hrana_v3_conformance.rs` 2/2, `tests/libsql_hrana_pipeline.rs` 4/4).
  - **DynamoDB HTTP JSON API (`N-P04`):** Dispatches `X-Amz-Target: DynamoDB_20120810.*` on `POST /` (coexisting with `GET /` health check), `POST /dynamodb`, and `POST /dynamodb/v1` accepting raw `application/x-amz-json-1.0` and `application/json`. Implements 16 actions (`CreateTable`, `DeleteTable`, `DescribeTable`, `ListTables`, `PutItem`, `GetItem`, `UpdateItem`, `DeleteItem`, `BatchGetItem`, `BatchWriteItem`, `Query` on base/GSI/LSI, `Scan`, ACID `TransactWriteItems` / `TransactGetItems` with atomic rollback & `CancellationReasons`, `UpdateTimeToLive`, `DescribeTimeToLive`), exact `rust_decimal::Decimal` numbers, live SQL visibility, disk persistence, and fail-closed `501 UnsupportedOperationException` (`tests/dynamodb_http_e2e.rs` 2/2).
  - **GraphQL `/graphql/v1` (`N-P07`):** Pure-Rust recursive-descent parser + live branch-scoped `Catalog` reflection (hiding internal `_hdb_*`, `_auth_*`, `hdb_app.*`, `pg_*`, `information_schema.*` tables), `__typename`/`__schema`/`__type` introspection, `where`/`order_by`/`limit`/`offset`/keyset `after` cursor, bidirectional FK nested relations, all 6 mutation forms, native vector `near` kNN & BM25 `search`, catalog-role `CREATE POLICY` RLS + BaaS JWT `owner_id` & `service_role` bypass, and fail-closed `501` on `subscription` (`tests/graphql_v1_e2e.rs` 3/3).
- **Shared Per-Request Protocol Isolation (`src/api/protocol_common.rs`):** Every new/hardened protocol binds `X-Helios-Branch` / `X-HeliosDB-Branch` per request via `ProtocolSessionGuard` without mutating shared handle state; updated CORS `allow_headers` (`src/api/server.rs`, `src/api/http_auth.rs`) and `is_statement_endpoint` (`src/privileges/request.rs`).

### Fixed
- **macOS `universal2` Wheel Build (`.github/workflows/python-wheel.yml`):** Exported `MACOSX_DEPLOYMENT_TARGET: "11.0"` on the wheel build step (matching `.github/workflows/release.yml`) so `librocksdb-sys` compiles with C++17 aligned allocation on `x86_64-apple-darwin` instead of maturin's `10.12` default.
- **`cargo-deny` CI Command (`.github/workflows/tests.yml`):** Fixed flag placement to `cargo deny --all-features --locked check` (resolving exit code 2 argument parsing failure).

### Verification
- `benches/public/ci_perf_smoke.sh`: **12 / 12 PASS** (`point_lookup_hot` `1,092,096 ops/s` [`0.88×`], `point_lookup_pk` `150,201 ops/s` [`1.05×`], `order_by_limit10` `7,983 ops/s` [`4.62×`], `bulk_insert_users(txn)` `135,969 ops/s` [`1.49×`], `join_users_orders` `446 ops/s` [`1.00×`]).
- `spectx_mvp_e2e`: **9 / 9 PASS** (`SPX-AT-08` `1.004×`), `pg35_capability_regressions`: **5 / 5 PASS**, `baas_http_surface_tests`: **17 / 17 PASS**, `http_auth_tests`: **9 / 9 PASS**, `privilege_http`: **8 / 8 PASS**.

## [5.4.0] - 2026-12-23

Full release notes: [`docs/release-notes/v5.4.0.md`](docs/release-notes/v5.4.0.md).

### Added
- **Open Agent Data Standards (`OADS v0.1`, `OADS-001`–`OADS-020`) — `#![forbid(unsafe_code)]`:**
  - Full-stack SQL, PostgreSQL-wire, HTTP (`/v1/oads/*`, `/v1/proposals/*`, `/v1/gym/*`), and MCP implementation across all 20 standards, passing live black-box `oads-tck --suite ALL` (**`22 / 22` PASS** on release).
  - **`SpecTX` (`OADS-001`):** Speculative branch transactions with Ed25519/SHA-256 `.dpr.json` manifests, TOCTOU write-skew guards, `RACE`, and zero-tax **`1.015×`** throughput at `100` open proposals (`925,115` baseline vs. `938,936 qps`).
  - **`BranchGym` (`OADS-002`):** `1.47 ms` 64-branch batch fork, **`p50 72 µs` / `p99 189 µs`** `reset_branch`, `BG001` delta quota, `/v1/gym/*` routes, and PyO3 Python bindings (`heliosdb-nano-embedded`).
  - **Waves 1–3 (`OADS-003`–`020`):** `TrustTags` (`X-Trust-Envelope` write-path taint enforcement), `CtxQL` (hybrid vector/BM25 KV-stable context compilation), `OCB .mind` (SHA-256 tamper-checked archives/imports), `PolySpec` (fail-closed `501/PS001`), `ToolDDL` (MCP + `skills.md`), `LiveBind` (bounded RFC-6902 deltas), `GhostBranch` (`GB001` one-way merge barrier + masked export), `AgentWASM` (fail-closed `0A000`/`501` by default; optional `--features agent-wasm` pure-Rust fuel/memory-bounded WASM 1.0 sandbox), `SemCacheWire`, `ContractSQL` (AST `code-graph` DDL guard), `DataLease`, and `AWP`..`ShadowCut`.
- **`N-L11` Immutable Named Snapshot Tags:** Added `CREATE TAG`, `DROP TAG`, `SHOW TAGS`, `AS OF TAG <tag>` (fast zero-overhead rewrite behind `AtomicUsize::load(Relaxed)`), and `/v1/tags` (`src/oads/tags.rs`).
- **Branch & API Ergonomics (Sprint 0):** Added `RESET BRANCH`, `N-P01` Option B HTTP contract (`/v1/{branches,databases}/:name/{query,execute}`), and MCP `--auto-branch` / `--branch-ttl-secs`.

### Changed & Improved
- **Query Hot-Path Allocation Removal (`27c660a0`):** Eliminated per-`SELECT` pre-cache heap allocations and skipped non-`SELECT` utility probes across `src/storage/backup_sql.rs`, `src/graph_rag/with_context.rs`, `src/code_graph/{mod,sql_rewrite}.rs`, `src/runtime_config/statement.rs`, `src/shard/ddl.rs`, `src/sql/{parser,sqlite_compat}.rs`, `src/oads/mod.rs`, and `src/lib.rs` — lifting `ci_perf_smoke.sh` `point_lookup_hot` **`3.04×`** (`359,230` → **`1,090,780 ops/s`**, `0.92 µs/op`, `0.88×`, **`12 / 12` PASS**) and `point_lookup_pk` **`+37.7%`** (`112,162` → **`154,432 ops/s`**, `1.08×`).
- **Auto-Synced Runtime Version Surfaces:** Wired MySQL handshake / `SELECT version()` (`8.0.35-HeliosDB-Nano-<pkg_version>`), OpenAPI JSON/YAML (`/v1/openapi.{json,yaml}`, `/openapi.json`), Swagger UI, and ReDoc badges directly to `env!("CARGO_PKG_VERSION")`, alongside regression guards confirming PostgreSQL `SELECT version()` / `server_version` stay automatically synced to `Cargo.toml` (fixing stale `3.0.0`/`3.3.0`/`HeliosDB-Lite` links).

### Fixed
- **Strict PostgreSQL 18 Sequence Semantics (`90022199`):** Enforced strict `42P01` / `42P07` semantics across sequence DDL, `setval`/`nextval`, and cold sequence loading.
- **`agent-wasm` Cleanliness:** Removed redundant assignment in `src/oads/wasm_sandbox.rs` (`0` clippy diagnostics across `src/oads/` under default, `--features agent-wasm`, and `--no-default-features --features embedded,oads`).

## [5.3.1] - 2026-12-17

### Added & Improved
- **Pure-Rust PostgreSQL 18 Frontend Seam (Waves 1–5):**
  - Lexical dialect routing (`sql_dialect`), typed literals (`bool`, `date`, `numeric`, `inet`, `macaddr`, `interval`), `TO_CHAR`/`TO_NUMBER` formatting ([`src/sql/pg_format.rs`](src/sql/pg_format.rs)), recursive-descent Pratt expression + PG utility DDL parser ([`src/sql/pg_frontend/`](src/sql/pg_frontend/mod.rs)), `CREATE DOMAIN`, `CREATE TYPE` (composite/range/shell), `CREATE RULE`, `INHERITS`/`ONLY`, and extended `pg_catalog` projections (`+3.64 pp` `+Pass` on upstream `REL_18_6` `pg_regress`).
  - `Value::PgScalar` extended types (`int4range`/`int8range`/`tstzrange`, `inet`/`cidr`, `macaddr`, `money`, `xml`), RFC-9535 `jsonpath` (`$`/`[*]`/`@`), pure-Rust collations ([`src/sql/collation.rs`](src/sql/collation.rs)), built-in pure-Rust PG extensions (`uuid-ossp`, `pgcrypto`, `pg_trgm`, `citext`, `hstore`, `ltree`, `unaccent`, `fuzzystrmatch`, `intarray`, `postgis_core`), `Direct SstFileWriter` transactional bulk `COPY` (**`2.95 s`** durable `pgbench -i -s 10`), and vectorized `SmfiColumnSlabCache` (**`3.047 ms`** un-cached 200K 160-group `GROUP BY`).
  - Zero new C/`-sys`/AGPL dependencies (`std::mem::size_of::<Value>() == 40`, `#![forbid(unsafe_code)]` on Wave 1–5 + `event_triggers.rs` + `trace.rs`).
- **Enterprise PL/pgSQL, Triggers, Cursors & Composite Arrays (`~99%` practical PG 18.4 compatibility):**
  - Routine overloading, `RETURNS SETOF`/`TABLE`, `RETURN NEXT`/`QUERY`, `OPEN ... FOR EXECUTE`, bound/parameterized cursors, `WITH`/`WITHOUT HOLD` cursors + intra-`CALL`/`DO` `COMMIT`/`ROLLBACK` (`CallTxnRotator` & `2D000` guard), positioned `UPDATE`/`DELETE ... WHERE CURRENT OF`, composite-type arrays (`item_t[]`, `(arr[i]).field`, `FOREACH rec IN ARRAY`), engine-populated `GET [STACKED] DIAGNOSTICS`, and zero-overhead per-session `SET plpgsql.trace = 'off' | 'calls' | 'all'`.
  - Complete trigger lifecycle: `INSTEAD OF` view triggers (`RETURNING` + `RETURN NULL` skip), `REFERENCING OLD/NEW TABLE` transition tables on `AFTER STATEMENT` triggers, `CONSTRAINT TRIGGER ... DEFERRABLE` + `SET CONSTRAINTS`, and `CREATE/ALTER/DROP EVENT TRIGGER` (`src/event_triggers.rs`). Unsandboxed foreign languages (`LANGUAGE c`/`plpython3u`/`plperl`) remain refused (`42704`).
  - Split cold `Planner::expr_to_logical` arms into `#[inline(never)] fn expr_to_logical_cold`, preventing debug-build stack overflows on deep trigger queries.
  - Verified on an unmodified 108-routine / 9-trigger enterprise backend (`0` DDL errors, `108` routines, `9` triggers, `103` live `[TRACE d=1..4]` frames across `u1.mdb` + `mdb_trigger`).
- **CodeKB-MCP Upstream Consolidation (`code-graph`, `graph-rag`, `mcp`):**
  - Autocommit `ensure_body_vec_column` before write txns via `Embedder::dimension()`; `EmbedModelPreset` (`BgeSmallEnV15`, `BgeSmallEnV15Q`, `MultilingualE5Small` asymmetric `"query: "`/`"passage: "` prefixes, `ParaphraseMultilingualMiniLmL12V2`); deterministic XDG fastembed cache resolution; optional `tokenizers/fancy-regex` (`code-embed`); optional `Language::Bash` / `SupportedLanguage::Bash` (`tree-sitter-bash`, MIT, `code-graph`).
  - Fence-aware `split_markdown_headings`, hierarchical heading breadcrumbs, YAML frontmatter stripping + JSON `extra`, SHA-256 doc re-ingest cleanup + `section_parent` fix + batched multi-row writes, and `GraphRagScoring::{Substring, Bm25, HybridRrf}` with `max_chunks_per_doc`.
  - Optional `branch` scoping across all 10 `helios_lsp_*` MCP tools and `helios_graphrag_search`, plus native `AsOfRef::Branch` cross-branch `ast_diff`, `lsp_references_diff`, and `lsp_body_diff`.

### Verified Performance & Gates (`v5.3.1`)
- **Embedded `pg35` (`ROUNDS=2`):** **`35 / 35` faster than PostgreSQL 18.4** (`11.91 µs` INSERT = `1,077.0×`, `11.34 µs` DELETE = `1,095.2×`, `32.14 µs` UPDATE = `425.5×`, `24.64 µs` `LEFT JOIN`, `42.98 µs` `INNER JOIN`).
- **PG-Wire `pgbench -s 10` (`durable_commit = on`, `result_cache = off`):** `pgbench -i -s 10` **`2.95 s`**, `-S c=32` **`180,031 qps`** (`0.178 ms`), TPC-B `c=32` **`2,525 tps`** (`0` failed txns; `dev/5.3` full matrix peaks at `3,798 tps` `c=64` / `28,284 tps` `--profile fast`).
- **Wire-to-Wire `ora35` (`dev/5.3` baseline):** **`1,952.57 µs`** 34-cat (`1,814.24 µs` 35-cat) vs. Oracle 26ai **`3,847.61 µs`** (`1.97×` faster; `10.22×` on `--profile fast`) and PG 18.4 **`2,285.80 µs`** (`1.17×` faster, `25 / 35` categories).
- **Test Suites:** `3,947` `--lib` + `2` `code_graph::embed` + `46` `--doc` + `106` CodeKB/trigger/`v531` + `72` Wave 1–5/procedural integration tests passing; `0` clippy errors (`--no-deps`).

## [5.2.1] - 2026-12-13

Full release notes: [`docs/release-notes/v5.2.1.md`](docs/release-notes/v5.2.1.md).
Release benchmarks: [`docs/benchmarks/RELEASE_5_2_1.md`](docs/benchmarks/RELEASE_5_2_1.md).

### Changed

- **`N-L13` Contended Sequence Cache & Parameterized `nextval()` Fast Path:** Raised `DEFAULT_SEQUENCE_CACHE` from `1` to `512` (`src/storage/catalog.rs`, keeping explicit `CACHE <n>` / `CACHE 1` overrides exact) and extended `fast_param_insert_expr_supported` / `fast_eval_param_expr` under `sequence::EngineScope` (`src/lib.rs`), raising 1M-row `M8` `INSERT` at `c=32` (`durable_commit = on`) from `1,072.54 tps` (`v5.2.0`) to **`2,558.78–2,801.35 tps`** (`1.68×–1.84×` PG 18.4).
- **`N-L14` Direct Autocommit Indexed & Range-Filtered Top-K (`M4` & `M5`):** Added `try_direct_autocommit_indexed_topk` and lazy pinned-plan resolution (`src/lib.rs`, `src/protocol/postgres/handler_extended.rs`) covering both unfiltered `ORDER BY col LIMIT k` (`M4` `c=1`: **`16,271.04 q/s`**, `+61.5%` vs `v5.2.0`, `1.09×` PG 18.4), `O(k)` same-column bounded Top-K (`1m_row.m4_desc_secidx_limit20_qps`: **`10,623.17 qps`**), and cross-column `DensePkIntRangeForTopK` + zero-PK-decode winner projection (`M5`: **`10,556.49–11,056.61 q/s`**, `20.4×–21.4×` PG 18.4), alongside `propagate_bound_oid` (`src/protocol/postgres/param_infer.rs`) and arithmetic `+`/`-`/`*` bound folding (`src/sql/executor/scan.rs`, `src/lib.rs`) for `WHERE id BETWEEN $1 AND $2 + K`.
- **`N-L15` ART Leaf Aggregation, L2-Bitmap SMFI Sweeps & Striped DDL Isolation:** Added stack-allocated `[u8; 8]` ART integer traversal + affine/`Mapped` `DenseIntRowMap` builders warmed during `ANALYZE` (`src/storage/art_index.rs`, `src/storage/art_manager.rs`, `src/storage/art_node.rs`), `ScalarPage::all_present_non_null` atomic scalar reads and L2-cache-resident selection-bitmap sweeps (`src/storage/implicit_smfi.rs`, `src/storage/range_topk.rs`), and 4,096-stripe per-table `smfi_table_ddl_stripes` + `bump_schema_generation_for_new_table` (`src/storage/engine.rs`, `src/storage/catalog.rs`, `src/sql/dict/pg_stats.rs`, `src/sql/executor/mod.rs`), cutting cold 1M `M3` full scans from `61.893 ms` to **`0.599 ms`** (`64.6×` PG 18.4) and 800K-row ranges to **`1.65–2.28 ms`** (`18.5×–25.6×` PG 18.4) without cross-table DDL invalidation.

## [5.2.0] - 2026-12-11

Full release notes: [`docs/release-notes/v5.2.0.md`](docs/release-notes/v5.2.0.md).
Deployment profiles: [`docs/guides/deployment-profiles.md`](docs/guides/deployment-profiles.md).
Release benchmarks: [`docs/benchmarks/RELEASE_5_2_0.md`](docs/benchmarks/RELEASE_5_2_0.md) · 5-mode branching scaling: [`docs/benchmarks/RELEASE_5_1_0.md`](docs/benchmarks/RELEASE_5_1_0.md).
Branching guides: [`docs/guides/branching.md`](docs/guides/branching.md) · [`docs/guides/branching-modes.md`](docs/guides/branching-modes.md) · [`docs/guides/branching-comparison.md`](docs/guides/branching-comparison.md).

### Changed

- **Safe Persistent Server Defaults, 10 Workload Profiles & CLI/Docker Discovery:** `heliosdb-nano start` (persistent `--data-dir`) now defaults `storage.durable_commit = true` and `performance.result_cache_max_bytes = 0` (`result_cache = off`) while keeping embedded `Config::default()` unchanged; `ProfileConfig::Safe` enables `durable_commit = true`. Expanded `ProfileConfig` to 10 workload-class bundles (`safe`, `oltp`, `balanced`, `read_heavy`/`read-heavy`/`web`, `analytics`/`olap`/`htap`, `vector`/`rag`, `agent`, `edge`/`low_memory`/`low-memory`, `fast`, `fast_ingest`/`fast-ingest`), added cross-section explicit TOML key tracking, `HELIOSDB_PROFILE` support (CLI + Docker `deployment/docker/docker-entrypoint.sh`), `heliosdb-nano config profiles [--json | --toml <name>]`, fixed `start_server` precedence so explicit CLI flags (`--max-connections`, `--join-memory-limit-mb`, `--durable`/`--no-durable`, `--result-cache`/`--no-result-cache`) override profile defaults, and added `SHOW durable_commit` (read-only `SET`/`RESET` returns SQLSTATE `55P02`) and per-session `SET/SHOW/RESET result_cache` across Simple/Extended/Embedded (`src/config.rs`, `src/main.rs`, `src/session/scoped.rs`, `src/lib.rs`, `src/protocol/postgres/{handler.rs,handler_extended.rs,result_cache.rs}`).

### Added

- **Transactional `COPY FROM STDIN` Typed Fast Path (`pgbench -i` / `pg_restore`):** Added `EmbeddedDatabase::copy_bulk_insert_in_session_txn_owned`, `decode_and_check_copy_tuples`, and `validate_fast_insert_batch_for_txn` + `RowState::NotStored` in `insert_validated_tuples_in_transaction_ids` (`src/lib.rs`, `src/protocol/postgres/handler.rs`), cutting `pgbench -i -s 10` total init time from `27.26 s` to `9.04 s` (`8.89 s` under `--profile oltp`) while preserving atomic rollback and `25P02` error semantics.

- **PostgreSQL `ANALYZE` & `CREATE UNLOGGED TABLE` Parity:** Full parser/executor support for `ANALYZE`/`ANALYSE` (table lists, `VERBOSE`, `(opts)` lists, `(col1, col2)` column lists, `VACUUM ANALYZE`) with isolated transaction stats and standby read-only checks, plus `CREATE [LOCAL|GLOBAL] UNLOGGED TABLE` preprocessing (`src/sql/parser.rs`, `src/lib.rs`, `src/protocol/postgres/handler_extended.rs`).
- **Uncached `M3` Scan Speedup & Sustained Compaction/Redo Backpressure:** Added `sum_i64_to_i128_batch` (`Int8` widening SIMD batching in `src/storage/simd_agg.rs`), uniform `live_files()` + LCP key-interpolated `prefix_shard_bounds_smart`, MVCC/branch/NULL-safe `numeric_agg_cache` + `SegmentZoneMap` range pruning (`src/storage/implicit_smfi.rs`, `src/storage/engine.rs`), RocksDB `max_subcompactions = 2` / `max_background_jobs = clamp(4, 8)` / optional `rocksdb_compaction_rate_limit_mb_sec` (`src/storage/engine.rs`), `DirectRedoLgwr::ensure_checkpoint_headroom` (`src/storage/redo_lgwr.rs`), and `scripts/perf_gate.sh --pro-user`.
- **`-M simple` Fast-Path Parity & Durable Async DML:** Added parenthesized delta arithmetic (`+ (-42)` / `- (-42)`), `NULL`, `''`-escaped strings, and `CURRENT_TIMESTAMP`/`NOW()` in simple `INSERT`, `public.`/`"public".` stripping in `in_txn_fast_dml.rs`, and `try_pgwire_autocommit_fast_dml_async_with_stmt_id` under `durable_commit` with async durability barrier + `TransactionLockHold::bind` (`src/protocol/postgres/simple_fast.rs`, `src/in_txn_fast_dml.rs`, `src/storage/table_locks.rs`, `src/storage/engine.rs`, `src/lib.rs`).
- **Zero-Hook MVCC `O(1)` Branch Scaling (`0` -> `100+` Live Branches):**
  MVCC fork-timestamp pinning on `CREATE BRANCH ... FROM main [AS OF NOW]` (`~0.45 ms`/branch) with zero write-gate freeze hook overhead on `main` (`~1.00×` full OLTP throughput, `~62.7k TPS` at `c=8` with `100` live branches; `0%` Merkle write tax), lazy post-fork delta materialization before `VersionGc` advances, `4 KiB`-partitioned RocksDB Ribbon filters, and generation-cached catalog records / `CompactRowBitset` for sub-branches and `time_travel_enabled = false`.
- **5 Online Branching Storage Modes (Zero Server Restart):**
  Added SQL verb syntax `CREATE [SOFT | HARD | EAGER | ADAPTIVE | EPHEMERAL] [DATABASE] BRANCH ... [WITH (...)]` (with aliases `mvcc`, `detached`, `eager_cow`), online `ALTER [DATABASE] BRANCH <name> DETACH [TABLE t1, ...] [WAIT]` and `ALTER BRANCH <name> SET (...)`, session GUC `SET/SHOW/RESET branch_mode` (`heliosdb.branch_mode` and `hdb.branch_mode` aliases), `[storage]` configuration parameters (`branch_mode`, `branch_hydrate_threshold_rows`, `branch_detach_rate_limit_mb_sec`, `branch_hwm_interval_secs`, `branch_ephemeral_default_ttl`), automatic fallback to `eager` when `time_travel_enabled = false`, per-table `DROP TABLE` / `RENAME TABLE` isolation on `main` for MVCC branches, and the demand-spawned background worker (`helios-branch-bg`; zero threads on `0`-branch stores).
- **Live Ad-Hoc + Durable Peak HWM Storage Telemetry:**
  Extended `SHOW BRANCHES` (`5 -> 11` columns) and `hdb_branches` (`12 -> 18` columns) with `branch_mode`, `storage_status`, query-time `live_bytes`, `delta_bytes`, `frozen_bytes`, `modified_rows`, and durable `hwm_bytes` (`branch:hwm:` / `branch:cnt:` RocksDB keys surviving deletes, restarts, and `MERGE BRANCH`), while preserving `pg_database_branches()` (`9` columns) and `pg_branch_stats()` (`6` columns).
- **Branching Documentation & Dictionary Reference:**
  Added [`docs/guides/branching-modes.md`](docs/guides/branching-modes.md) and [`docs/guides/branching-comparison.md`](docs/guides/branching-comparison.md), updated [`docs/guides/branching.md`](docs/guides/branching.md), [`README.md`](README.md), [`docs/llms.txt`](docs/llms.txt), and [`.claude/skills/heliosdb-nano-branches/SKILL.md`](.claude/skills/heliosdb-nano-branches/SKILL.md), and regenerated [`docs/reference/dictionary.md`](docs/reference/dictionary.md).

### Fixed

- **Physical standby branch clock & lineage classification:** `StorageEngine::reload_branch_manager` (`src/storage/engine.rs`) now raises the live standby's logical MVCC timestamp past replicated branch `mvcc_fork_ts` / `created_from_snapshot` timestamps identically to initial open, and `PhysicalApplier` (`src/replication/physical_applier.rs`) handles `meta:table_lineage:` and `meta:history_retention:` keys in `KeyClass::MetaTable` without falsely marking `derived_state_suspect = true` on `DROP TABLE`.
- Updated `heliosdb-nano doctor` (`src/cli_dev_doctor.rs`) recommendations to cite `SET synchronous_commit = off` and `--profile oltp` / `config profiles` instead of the non-existent `helios.durable_commit` GUC.
- Updated the stale unknown-option check in `tests/branch_statement_strictness.rs` (`dry_run = true` -> `colour = 'red'`) so it exercises an actual unknown `MERGE BRANCH` option cleanly alongside `MERGE BRANCH ... WITH (dry_run = true)`.

## [5.0.1] - 2026-12-10

Full release notes: [`docs/release-notes/v5.0.1.md`](docs/release-notes/v5.0.1.md).

### Fixed

- **Volatile function cache bypass across sessions (`N1`):** Added `UUIDV7`, `UUIDV4`, `TIMEOFDAY`, `STATEMENT_TIMESTAMP`, `TRANSACTION_TIMESTAMP`, `TXID_CURRENT`, and `PG_CURRENT_XACT_ID` to `EmbeddedDatabase::NON_DETERMINISTIC_MARKERS` (`src/lib.rs`) so PG-wire and embedded result caches never serve stale values across calls or sessions.
- **Standard `$` JSONPath & `jsonb_path_query` SRF (`N2`):** Added `$` root tokens (`$.x`, `$.a[*].b`), predicate check expressions (`$.x == 1`, `exists(...)`, `!`, `(...)`), `2..=4`-arg `(target, path [, vars [, silent]])` evaluation with legacy dollar-less compatibility (`src/sql/json_sql_std.rs`, `src/sql/evaluator.rs`), and `jsonb_path_query` set-returning execution in both `FROM` and `SELECT` lists (`src/sql/planner.rs`, `src/sql/logical_plan.rs`, `src/sql/executor/scan.rs`, `src/sql/type_inference.rs`).
- **`JSON_TABLE` paths, subqueries & SQLSTATE `21000` (`N3`):** Added double-quoted `PATH "..."` unquoting (`PATH "$.tags[0]"`, `EXISTS PATH "..."`, `NESTED PATH "..."`, root `"$[*]"`), wired argument & correlated subquery materialization for `LogicalPlan::TableFunction` (`JSON_TABLE((SELECT ...), ...)`), and enforced PostgreSQL SQLSTATE `21000` (`"more than one row returned by a subquery used as an expression"`) for multi-row scalar subqueries (`src/sql/executor/mod.rs`, `src/lib.rs`).
- **`heliosdb-nano shard slot` CLI alignment (`N4`):** Switched `heliosdb-nano shard slot <table> <key>` (`src/admin/commands.rs`, `docs/reference/admin-commands.md`) to call table-aware `hdb_shard_slot_for` instead of literal `hdb_shard_slot`, matching `HeliosProxy` `EXPLAIN SHARD`.
- **Pipe SQL (`|>`) wire & CLI result sets (`N5`):** Classified `FROM ... |> ...` queries as row-returning across PG-wire (simple and extended protocols), MySQL-wire, and CLI batch/pipe execution (`src/lib.rs`, `src/protocol/postgres/`, `src/protocol/mysql/handler.rs`).
- **`Interval` arithmetic & type inference (`N6`):** Added `interval * float8`, `float8 * interval`, `interval / float8` (SQLSTATE `22012` on zero divisor), unary `-`/`+`, and `DataType::Interval` (OID `1186`) type inference (`src/sql/evaluator.rs`, `src/sql/type_inference.rs`), unblocking `HeliosProxy` MCP `memory_put` TTL expressions.
- **Windows (`x86_64-pc-windows-msvc`) build compatibility:** Replaced Unix-only `libc::posix_memalign`/`libc::free`/`std::os::unix::fs::FileExt` calls in `DirectRedoLgwr` (`src/storage/redo_lgwr.rs`) with cross-platform `std::alloc` aligned allocation, `#[cfg(unix)]` `sync_dir`, and `std::os::windows::fs::FileExt` positioned I/O, and added a non-Unix `AdminClient` stub (`src/admin/client.rs`).

## [5.0.0] - 2026-12-08

Full release notes: [`docs/release-notes/v5.0.0.md`](docs/release-notes/v5.0.0.md).
Complete benchmarks vs pre-5.0 and PostgreSQL 18.4: [`docs/benchmarks/RELEASE_5_0_0.md`](docs/benchmarks/RELEASE_5_0_0.md).

### Added & Improved

- **Adaptive OLTP concurrency controller (`c = 1 .. 128+`) & `nano-lgwr` durable group commit:**
  `DirectRedoLgwr` (`"nano-lgwr"`), adaptive `WriteGate` combiner stripes (`hdb-comb-*`), and L3-CCX PG wire I/O shards (`pgwire-io-0..7`) scale automatically under load (`25 -> 42` threads) and hibernate idle workers cleanly (`32–33` threads after ~13s idle). Official `pgbench` (`-s 1 -M prepared`) reaches **345,136 qps** (`-S`, `c=128`), **35,547 tps** (`tpcb-like` `sync_off`, `c=128`; `7.98x` PG 18.4 at `c=64`), and **5,731 tps (`60.2x` PG) at `c=64` / 6,042 tps (`66.1x` PG) at `c=128`** under durable `sync_on`.
- **Constant-time `O(1)` / `O(log N)` infinite-depth pagination:**
  Indexed `LIMIT ... OFFSET` and row-constructor tuple keysets `(created_at, id) < ($1, $2)` now execute in `17.5–26.3 us` at `depth = 9,000` (`0.92x–1.13x` depth-0 cost; **57.9x–470.3x faster** than pre-5.0's `1,255–8,880 us` linear/full scans; `perf/pagination_depth_curve.json`).
- **16,384-slot sharded cluster CLI & `HeliosProxy` `pgbench` verification:**
  Added `heliosdb-nano shard` CLI subcommands (`src/cli/shard.rs`, `tests/shard_cli.rs`). Official `pgbench` across a 3-shard Nano v5.0.0 cluster behind `HeliosProxy` reaches **50,000 qps** (`-S`, `c=64`), **9,465 tps** (co-located OLTP, `c=64`), and **2,815 tps** (3-shard fan-out `tpcb-like`, `-M simple`).
- **Pre-5.0 & v5.0.0 feature completion:**
  Pipe SQL (`|>`) wired natively in `src/sql/parser.rs`, SQL:2023 `JSON_TABLE` (`NESTED PATH`) & PG 18 `uuidv7()`, live columnar/dictionary/CAS telemetry in `EXPLAIN (STORAGE)`, logical WAL emission across explicit `COMMIT` on in-memory stores & immediate RocksDB WAL flushes for concurrent read-only handles, and fast-update type casting (`Timestamptz` offsets & `Vector`).
- **Marketing README & release benchmark suite:**
  Updated `README.md` for `v5.0.0` (preserving header artwork), alongside complete 57-metric PG-Wire (`56/57 > 1.00x` PG 18.4; Wire `pg35` geomean `310.11 us`, `5.57x` PG, `1.52x` faster than pre-5.0) and Embedded `pg35` (`35/35` faster than PG 18.4) benchmark tables.

### Fixed & Hardened

- Resolved `clippy-no-new` findings across `src/protocol/postgres/server.rs` and `src/sql/explain_storage.rs`; full `handin5.full` gate green (`3,936/3,936` `--lib` tests, `213/213` integration tests, `46/46` doctests).
- **Out-of-the-box `pgbench -i`, oversized `DirectRedoLgwr` WAL spillover & packaging hardening:** added `pg_catalog.regclass` / `to_regclass(...)` OID resolution and `pg_catalog.<type>` cast normalization (`src/sql/planner.rs`, `src/sql/evaluator.rs`) so unmodified `pgbench -i -s 1` completes end-to-end (`2.39 s`); added automatic native RocksDB WAL spillover for single batches exceeding the `16 MiB` `DirectRedoLgwr` redo ring without false table quarantine (`src/storage/redo_lgwr.rs`, `src/storage/write_gate.rs`, verified by `tests/release_5_0_pgbench_init_and_oversized_redo.rs` and `100,000`-row single-transaction `INSERT` with `durable_commit = true`); fixed `docs.rs` `SandboxOOM` via `[package.metadata.docs.rs]`, enabled `strip = "symbols"` under `[profile.release]`, updated yanked `pin-project-lite` (`0.2.19`), and tightened `.crate` exclusions (`6.3 MiB` compressed).

## [4.42.0] - 2026-11-17

Upgrading from 4.41.x: read `docs/guides/upgrade.md` first. Standbys are rebuilt, a data
directory an older build last wrote is adopted once, and some application-visible behaviour
changes.

### Changed — the installer refuses a binary that cannot start

- `scripts/install.sh` runs the downloaded binary with `--version` before installing it. The
  Linux release binaries need glibc 2.39 or newer; on an older distribution (RHEL/Rocky/Alma 9,
  Ubuntu 22.04, Debian 12) the script used to install a binary that failed on first use. It now
  prints the loader's message, installs nothing and points at the Docker image and
  `cargo install`.
- The README leads with a quickstart, what Nano is for and a comparison table, and Install
  leads with the prebuilt binaries and Docker. The stated binary size is the measured one:
  about 53 MB on Linux x86_64 (a 20 MB download), not ~32 MB.

### Fixed — open reports closed before release

Reports from users of earlier releases (GitHub numbers) and defects found while the work after
4.42.0 was being prepared. Each has a test file.

- **The shell runs scripts.** `heliosdb-nano repl -c "SQL"` and `repl -f FILE` run without a prompt,
  `--format table|csv|tsv|json|jsonl|markdown|vertical` chooses the output, and a failed statement
  sets the exit code. The engine now decides whether a statement returned rows, so a `SELECT` on a
  branch, `VALUES`, `RETURNING`, `EXECUTE` and `SHOW` print their rows (a `SELECT` on a branch
  printed only "Query returned 1 row(s)"). Statements are split the way the PostgreSQL listener
  splits them (quotes, dollar quotes, comments), so a multi-line PL/pgSQL body can be typed or
  piped. `\status`, `\conninfo` and `\replication` report the real role and state. Test files:
  `tests/cli_script_mode.rs`, `tests/cli_shell_pipe.rs`, `tests/run_statement_outcome.rs`.
- **The config file is read as written.** `start` uses `[server] listen_addr` and `port` from the
  file when no flag is given (they were ignored); `0.0.0.0` under trust authentication is refused
  unless `--allow-insecure-trust`. Unknown keys and keys nothing reads are named on start,
  `--strict-config` refuses them, and `heliosdb-nano config check --config FILE` lists them without
  starting. `compression = "zstd"` and an `[audit]` section that leaves keys out, both as documented,
  were refused and now load. Test file: `tests/config_ops_cli_tests.rs`.
- **`stop` waits for the shutdown, and `stop` / `status` report through exit codes** (0 done or
  running, 1 failed, 3 not running, 4 stale PID file; `status --json`). `stop` signals only a
  server it has verified, finds one by `--data-dir`, and no longer kills a server still shutting
  down (`--force` after `--timeout`). Test file: `tests/stop_status_cli_tests.rs`.
- **Webhook endpoints verify signatures when a secret is set** (`HELIOS_GITHUB_WEBHOOK_SECRET`,
  `HELIOS_GITLAB_WEBHOOK_TOKEN`, `HELIOS_WEBHOOK_SECRET`): an unsigned request gets 401, and
  secrets and MCP bearer tokens are compared in constant time. Test file:
  `tests/webhook_auth_tests.rs`.
- **Code graph and graph RAG: faster lookups, honest caching, a benchmark.** The code-graph and
  graph-RAG tables get indexes for their lookups (on `main`; a store written by an earlier release
  gains them when opened), with the same LSP answers. Re-index removes the rows of changed and
  deleted files by key, once per chunk, and leaves one graph node per symbol. A graph search
  issues a bounded number of statements per hop. The MCP result cache never serves an answer
  computed before the last write to its database (`HELIOS_MCP_CACHE_CAPACITY=0` turns it off).
  `examples/code_graph_bench.rs` measures cold index, re-index after edits, LSP percentiles,
  graph search and MCP calls. Test files: `tests/code_graph_reindex_by_key.rs`,
  `tests/mcp_result_cache_staleness.rs`, `tests/graph_rag_phase3.rs`, `tests/code_graph_phase2.rs`.
- **`ALTER TABLE … ADD [CONSTRAINT name] PRIMARY KEY (cols)` on a table with rows** (the statement
  every pg_dump emits) was refused. It now checks that the rows are unique and not NULL, and builds
  the key. Test file: `tests/alter_table_add_primary_key.rs`.
- **`AS OF TIMESTAMP` takes an expression:** `now()`, `now() - interval '5 minutes'`,
  `CURRENT_TIMESTAMP` and a bound parameter, not only a literal. Test file:
  `tests/as_of_timestamp_expression.rs`.
- **`WHERE pk = v` and `WHERE pk = v AND …` change the same rows on every route** (autocommit, inside
  `BEGIN`, bound parameters, after an `INSERT` of that key in the same transaction). Test file:
  `tests/transaction_pk_in_contract.rs`.
- **A branch can expire.** `CREATE BRANCH b FROM main WITH (expires_in = '2h', label = 'agent-42')`
  used to answer "Unknown branch option". The branch now records when it expires and a label; an
  expired branch refuses new statements, and it is dropped at the next open or branch operation
  (one with a live child branch is kept and reported). `pg_database_branches()` shows `expires_at`
  and `label`. Test file: `tests/branch_expiry.rs`.
- **`heliosdb-nano dump --format sql --dialect postgres` writes a script PostgreSQL loads.** Tables,
  keys, foreign keys, CHECKs, indexes, sequences, views and rows, loaded by `psql` with zero errors
  and the same query results (checked against PostgreSQL 18.4). `--tables`, `--schema-only` and
  `--data-only` select what is written. `docs/guides/leaving-nano.md` describes moving a database
  off Nano. Test files: `tests/dump_cli_sql.rs`, `tests/dump_to_postgres.rs` (needs a PostgreSQL,
  ignored by default).
- **A PL/pgSQL procedure took the `ELSE` branch of every `IF`, never entered a `WHILE`, and stored
  the text of an expression instead of its value.** The interpreter now evaluates expressions (with
  the routine's variables bound as parameters, so both statement families agree): `IF` / `ELSIF` /
  `ELSE`, `CASE`, `WHILE`, `LOOP` with `EXIT` / `CONTINUE` and labels, numeric `FOR` and `FOR` over a
  query run as written, an assignment stores the value cast to the declared type, `PERFORM` runs its
  query, and `SET` inside a body is a statement. A non-boolean condition is an error, not false.
  `[procedural] max_loop_iterations` (default 0, unlimited) caps one loop; recursion stays bounded
  by `udf_max_call_depth`. Test file: `tests/plpgsql_core_semantics.rs`.
- **Branch listings and helper endpoints stop giving false answers.** `SHOW BRANCHES`,
  `pg_database_branches()` and `pg_branch_stats()` printed `created_at` — a logical counter — as a
  1970 date; a new branch now records its wall-clock creation time and the listings show it (NULL
  for `main` and for branches made before this release). `pg_branch_stats()` reported
  modified_keys, storage_bytes and commit_count as 0 for a branch that had changed rows (nothing
  maintains them); they are now NULL, as is the storage size in `pg_database_branches()`.
  `POST /schema/compare` answered every request with "no differences" without comparing anything;
  it now answers 501. The REST merge said "with no conflicts" although conflicts are never looked
  for; it now says "conflicts are not detected". `pg_compare_branches` says it is not implemented
  instead of suggesting a call that also failed, and the export source that queried a non-existent
  `helios_branch_diff` function is removed. Docs: llms.txt lists 17 MCP tools, and the MCP skill no
  longer says `heliosdb_embed_and_store` embeds or downloads a model. Test files:
  `tests/branch_listing_truth.rs`, `tests/td4_show_branches.rs`, in-module tests in
  `src/api/routes/schema.rs` and `src/api/routes/branches.rs`.
- **Branch statements refuse words and options they do not understand.** `MERGE BRANCH dev INTO
  main CHECK` and `... DRY RUN` performed the real merge, `DROP BRANCH b4 PLEASE` dropped b4, a WITH
  pair without a value (`WITH (bogus)`, `WITH (replication_factor)`) was skipped silently, a quoted
  value containing `=` was skipped, and `delete_branch_after = yes` merged and kept the branch. Now
  anything after the target of MERGE BRANCH other than `WITH (...)`, anything after the name of
  DROP BRANCH, a malformed option pair and a non-boolean value (true/false, on/off, 1/0) fail with
  SQLSTATE 42601 before anything changes; a quoted value may contain `=` and `,`. A trailing `;`
  and comments are still accepted. Test file: `tests/branch_statement_strictness.rs`.
- **A dump now restores the whole schema: sequences, SERIAL and IDENTITY columns, ordinary, UNIQUE
  and expression indexes, the HNSW operator class, and views.** Neither the SQL nor the binary
  dump carried them: the dump's index list reported vector indexes only, and nothing wrote
  sequences or views. After a restore an INSERT without its key failed, a duplicate the unique
  index used to reject was accepted, views were gone and `nextval` restarted. Both formats now
  carry them (binary format v3 adds a schema-objects section; v1 and v2 files still restore), the
  SQL text uses PostgreSQL spellings (`CREATE SEQUENCE`, `setval`, `SERIAL`, `CREATE UNIQUE INDEX`,
  `CREATE VIEW`), indexes are recreated after the rows so a UNIQUE index validates them, and what
  is not carried (materialized views, triggers, product quantization) is listed in the SQL header
  and reported as a restore warning. NUMERIC precision and scale are still not carried (the engine
  keeps none). Dumps written by earlier releases do not contain these objects. Test files:
  `tests/dump_schema_completeness.rs`, `tests/security_hdb_005.rs`.
- **A MySQL query that uses `YEAR()`, `MONTH()` or `CAST(x AS SIGNED)` was rewritten into something
  the engine rejects.** The MySQL translator rewrote column-type names in every statement:
  `SELECT YEAR(post_date), MONTH(post_date) …` became `SMALLINT(post_date)`, `WHERE engine = 5` lost its
  condition, `SELECT AUTO_INCREMENT FROM information_schema.tables` lost its column, and
  `CAST(x AS UNSIGNED)` became `CAST(x AS)`. Type names, `AUTO_INCREMENT`, `ENGINE=` and `CHARSET` are
  now rewritten only in `CREATE` and `ALTER` statements (`COLLATE` is still stripped everywhere). In
  every statement `CAST(x AS SIGNED|UNSIGNED [INTEGER])` becomes `BIGINT`, `AS DATETIME[(n)]`
  `TIMESTAMP` and `AS CHAR[(n)]` `TEXT`. Test files: `tests/mysql_translator_dml_compat.rs`, unit
  tests in `src/protocol/mysql/translator.rs`.
- **`INSERT OR REPLACE` failed in several forms, `REPLACE INTO` was refused, and text that merely
  mentioned `INSERT OR IGNORE` or `AUTOINCREMENT` was altered.** The SQLite compatibility layer
  rewrote the statement text with regular expressions anywhere in it: `INSERT OR REPLACE` without a
  column list, with quoted columns or with `RETURNING` failed; `INSERT … VALUES (…, 'tip: INSERT OR
  IGNORE INTO t VALUES (1)')` stored the text with the words removed and swallowed a duplicate-key
  error; `SELECT 'x INTEGER PRIMARY KEY AUTOINCREMENT y'` returned `BIGSERIAL`. The conflict clause is
  now read from the parser (`INSERT OR IGNORE` is `ON CONFLICT DO NOTHING`, `INSERT OR REPLACE` the
  documented upsert that assigns every inserted column, all of the table's columns when none are
  named), so it works with multi-row VALUES, quoted columns, `RETURNING` and parameters, and no text
  is rewritten. `REPLACE [INTO] t …` is accepted on every wire and in the embedded API (the MySQL
  translator emits `INSERT OR REPLACE INTO`); the `AUTOINCREMENT` rewrite applies only to `CREATE` /
  `ALTER` outside quotes. `OR REPLACE|IGNORE` together with an explicit `ON CONFLICT` is a syntax
  error. Delete-then-insert semantics (a row conflicting on a second unique column, unnamed columns
  returning to their defaults, MySQL affected rows 2) is not part of this change. Test file:
  `tests/sqlite_conflict_clauses.rs`, `tests/mysql_translator_dml_compat.rs`.
- **`INSERT … SELECT … ON CONFLICT` ignored its conflict clause.** The plan had nowhere to keep it, so
  `INSERT INTO u SELECT … FROM src ON CONFLICT DO NOTHING` (and `DO UPDATE`, MySQL `INSERT IGNORE …
  SELECT` and `… SELECT … ON DUPLICATE KEY UPDATE`, SQLite `INSERT OR IGNORE … SELECT`) failed with a
  duplicate-key error on the first colliding row. The conflict clause is now carried on the plan and
  the source rows run through the `INSERT … VALUES` conflict path (arbiter selection, branches,
  `DO UPDATE … WHERE`, `RETURNING`), in both executor families. A plain `INSERT … SELECT` keeps its
  staged bulk path. Test file: `tests/insert_select_on_conflict.rs`.
- **A MySQL multi-table `DELETE` deleted the wrong rows.** `DELETE a, b FROM a JOIN b ON … WHERE …`
  was rewritten into two statements, so the second ran after the first had removed the join rows and
  deleted nothing (or the wrong set); a `DELETE a FROM a JOIN b …` that named one table deleted from
  both; the comma form guessed a key column called `option_id`. The MySQL listener now decides the
  target rows of every named table once, with one `SELECT` over the join and the `WHERE`, and only then
  deletes them by primary key, inside the statement's own savepoint; the count answered is the rows
  deleted from all tables. Both spellings (`DELETE a, b FROM …` and `DELETE FROM a, b USING …`),
  `LEFT JOIN`, no `WHERE`, aliases, backtick names and a self join (WordPress transient cleanup) work,
  also with prepared-statement parameters. A target without a primary key is refused with an error
  before anything is deleted. The planner now refuses a multi-table `DELETE` it cannot run instead of
  deleting from its first table only. Test file: `tests/mysql_translator_dml_compat.rs`.
- **A column alias like `AS offer_id`, or the words "as of" in a string, turned a plain statement
  into a time-travel one.** `AS OF` and `VERSIONS BETWEEN` were found by searching the SQL text:
  `SELECT id AS offer_id FROM t` lost its FROM clause, `'balance as of yesterday'` in a DELETE or
  INSERT … SELECT gave "Unterminated string literal", and non-ASCII text such as `'ŉ'` before a real
  clause crashed the process. The clauses are now found by tokens, outside literals, comments,
  dollar quotes and quoted identifiers, and only as `AS OF NOW | TIMESTAMP | TRANSACTION | SCN`
  after a table; a clause binds to the table it follows (after an alias, inside a sub-select or CTE,
  on the right side of a join). `AS OF TIMESTAMP` with no literal is now an error, and an index nested-loop join no longer
  probes the live index for a `JOIN t AS OF …` right side. Test file:
  `tests/as_of_token_scan.rs`, plus unit tests in `src/sql/phase3/time_travel.rs`.
- **A MySQL statement was answered with a canned result because its text mentioned `FOUND_ROWS()`,
  `LAST_INSERT_ID()` or `VERSION()`.** The MySQL listener checked whether the statement text
  merely contained one of those calls, in a string literal or a comment as well as in code, and
  answered a one-row result without running it: an `INSERT` whose value read `'VERSION()'` came
  back as a result set and stored nothing, and the prepared-statement path did the same. Only a
  statement that is exactly the call, optionally aliased, is answered from the session now. In any
  other statement the calls in its code are replaced by the session value and the statement runs,
  so `INSERT ... VALUES (LAST_INSERT_ID())` works. A `SELECT` is routed to the `@@variable` and
  `information_schema` handlers only when those appear in its code, not in a literal. Test files:
  `tests/mysql_session_fn_interception.rs`, `tests/mysql_stmt_execute_tests.rs`.
- **`dump` and `restore` could not read a data directory created with encryption at rest (GitHub #45).**
  Both opened the directory with the default configuration, so an encrypted store failed with "written
  with encryption enabled, but [encryption] enabled is false" and no option existed to supply the key.
  Both now take `-c/--config <file>` (the same TOML as `start`, honouring `[encryption]` and its
  `key_source`, for example an environment variable); `restore` creates the target encrypted. Without it
  the error now names `--config`. Test: `tests/dump_restore_encrypted_config.rs`.
- **`::vector` failed on arrays and bound parameters (GitHub #33).** `ARRAY[1.0,2.0,3.0]::vector` was
  refused ("bare ::vector cast can only infer dimension from a literal string") and a parameter cast
  with `::vector` or `::vector(3)` failed whether it was the text `'[1,2,3]'` or a client array, so a
  pgvector driver could not reach the type. `::vector` and `::vector(N)` now accept text in `[..]` or
  `{..}` form, SQL arrays and bound parameters of text or array type; a bare `::vector` takes the
  dimension from the value and `::vector(N)` refuses a different length. Both statement families and
  the extended protocol are pinned in `tests/vector_cast_params.rs` and `wire_tests.rs`.
- **A comment before a statement changed its answer on the PostgreSQL and MySQL wires.** The
  wire handlers decided by the first word, so `/* route=primary */ SELECT 2` got a tag and no
  rows, `/* c */ INSERT` the wrong tag, and `/* c */ BEGIN` was not seen as BEGIN: the
  connection stayed idle while the statement went to the engine. Leading `/* … */` and `-- …`
  comments (and `# …` on MySQL) are now skipped before the statement is classified, on the simple
  and extended PostgreSQL protocols and on MySQL COM_QUERY and COM_STMT_EXECUTE; the PostgreSQL
  wire nests block comments as PostgreSQL does, and a statement that is only comments is an empty
  query. `src/protocol/postgres/wire_tests.rs` (leading-comment tests),
  `tests/mysql_wire_hygiene_batch_d.rs`, `tests/mysql_stmt_execute_tests.rs`.
- **Row-level security read policies were skipped under set operations, CTEs and subqueries
  (security).** With a tenant context, a read policy only reached a table read directly or
  through a join, view or derived table: `UNION` / `INTERSECT` / `EXCEPT`, `WITH`, `IN` /
  `EXISTS` / scalar subqueries (in the select list, `WHERE`, `HAVING`, `JOIN … ON`, `ORDER BY`,
  `CASE`), `INSERT … SELECT` and `CREATE TABLE AS` over such a source, and
  `UPDATE t SET v = (SELECT … FROM protected …)` read the hidden rows, so one tenant could read
  or copy another's. The policy now applies to every reference of the table in the statement,
  through `query`/`execute`, `query_params`/`execute_params`, the wire paths and open
  transactions; a policy that will not parse still fails the read. Sessions without a tenant
  context are unchanged. A materialized view's stored rows are not filtered (as in PostgreSQL).
  `tests/rls_query_shapes_tests.rs`.
- **UPDATE and DELETE accept a subquery in WHERE (GitHub #32).** `DELETE … WHERE pid IN
  (SELECT id FROM parent …)`, `NOT IN`, `EXISTS`, `NOT EXISTS` and a comparison with a scalar
  subquery failed with "IN subquery evaluation requires executor context" (or its EXISTS / scalar
  twin) once there was a row to test. They now run in both statement families, in autocommit and
  inside `BEGIN` (the subquery sees the transaction's own rows), with `$n` inside the subquery and
  with `RETURNING`. An uncorrelated subquery runs once per statement; a correlated one runs per
  candidate row. Every row is decided before the statement writes, so a subquery over the target
  table sees it as it was (a de-duplicating `DELETE … WHERE EXISTS (… b.k = t.k AND b.id <>
  t.id)` removes every duplicate, as in PostgreSQL). `NOT IN` beside a NULL keeps no row.
  `tests/gh_issue_32.rs`.
- **`LISTEN` / `UNLISTEN` / `NOTIFY` and `pg_notify()` were not implemented (GitHub #40).**
  Every spelling was refused, so clients had to poll. They now work over the PostgreSQL wire: a
  session that ran `LISTEN ch` receives a NotificationResponse (sender's backend pid, channel,
  payload) for each `NOTIFY ch [, 'payload']` or `SELECT pg_notify('ch', 'payload')` — pushed
  at once while it is idle, otherwise just before its next ReadyForQuery, and never inside its own
  transaction block. A notification sent inside a transaction is delivered when it commits and
  dropped on ROLLBACK (`ROLLBACK TO SAVEPOINT` drops the ones sent after the savepoint);
  identical channel and payload pairs of one transaction are folded into one. A payload of 8000
  bytes or more is refused with PostgreSQL's `22023 payload string too long`. `UNLISTEN ch` and
  `UNLISTEN *` stop listening, and a session's listens end when it disconnects. The embedded
  API, the REPL and the MySQL wire can send (to the PostgreSQL wire listeners of the same
  database) but refuse `LISTEN` with `0A000`. Notifications stay on the node that sent them;
  they are not replicated to standbys. `tests/listen_notify.rs`.
- **`LISTEN` / `UNLISTEN` inside a transaction took effect at once (GitHub #40).** A `LISTEN`
  that was rolled back kept listening, and a rolled-back `UNLISTEN` stopped it. Inside a
  transaction block they now take effect at COMMIT and are undone by ROLLBACK (`ROLLBACK TO
  SAVEPOINT` undoes the ones after the savepoint), as in PostgreSQL; a block that listens and
  notifies on one channel hears its own notification. `SELECT * FROM pg_listening_channels()`
  lists the session's committed channels (the select-list spelling `SELECT
  pg_listening_channels()` is not provided). `src/notify.rs` and
  `src/protocol/postgres/wire_tests.rs` (`listen_and_unlisten_in_a_block_wait_for_commit`).

- **`CREATE INDEX` on an expression was rejected (GitHub #34).** `CREATE INDEX ON t
  ((payload->>'user_id'))`, `ON t (lower(email))` and `USING gin (to_tsvector('simple', …))`
  failed with "Column name expected in CREATE INDEX", which stopped mem0's pgvector store from
  starting. They are now accepted: the definition is kept across a restart, sent to standbys,
  shown in `pg_indexes`, honours `IF NOT EXISTS`, and goes with `DROP INDEX` and `DROP TABLE`. The
  index is recorded only — no structure is built and queries do not use it, so a query on the
  expression scans the table and its answer is always correct. `CREATE UNIQUE INDEX` on an
  expression is refused with an error, because nothing would enforce it.
  `tests/expression_index_tests.rs`.
- **A standby could not open a database with an expression index, and `ALTER TABLE` ignored
  such an index (GitHub #34).** Hydrating a physical snapshot (the standby and
  `open_physical_snapshot` path) failed with "physical snapshot index has invalid columns",
  because the check read the index's key text as a column name; it now checks the columns the
  expression reads. `DROP COLUMN` of a column an expression index reads now drops the index, as
  in PostgreSQL, instead of leaving a definition over a column that no longer exists. `RENAME
  COLUMN` of such a column is refused with `0A000` (drop the index first) instead of leaving the
  index's key naming the old column. The index is still recorded only: it is not maintained,
  the planner does not read it, and `CREATE UNIQUE INDEX` on an expression is still refused.
  `tests/expression_index_tests.rs`.
- **`ORDER BY … NULLS FIRST / NULLS LAST` was ignored (GitHub #43).** The clause was read and
  dropped: `ORDER BY due ASC NULLS LAST` returned the NULLs first. An explicit placement is now
  obeyed, in a query, over `GROUP BY`, over a set operation, under `LIMIT` and in a window's
  `ORDER BY` (a window with a `RANGE` or `GROUPS` frame keeps the engine's order). Without the
  clause the order is unchanged: NULL sorts below every value, first under `ASC` and last under
  `DESC`, as in MySQL and SQLite and the reverse of PostgreSQL's default. Write the clause when
  the placement matters. `tests/order_by_nulls_and_group_alias.rs`.
- **A grouped query could not be ordered by an output alias together with a group key
  (GitHub #44).** `SELECT s.id, s.name, COUNT(DISTINCT sa.app_id) AS app_count … GROUP BY s.id,
  s.name ORDER BY app_count DESC, s.name` failed with "Column 'group_1' not found in schema".
  Same test file.
- **`SELECT * FROM current_schema()` failed (GitHub #46).** A scalar function call in `FROM` was
  read as a table of that name ("Table 'current_schema' does not exist"), which stopped TypeORM
  at start-up. A function call in `FROM` that is no table function and names no relation is now
  one row of one column, named by the column alias, else the table alias, else the function.
  `tests/scalar_function_in_from.rs`.
- **`set_config()` did not exist (GitHub #47).** A dump made by `pg_dump` opens with
  `SELECT pg_catalog.set_config('search_path', '', false);` and a restore stopped at that line.
  `SELECT set_config('name', 'value', is_local)` as a statement of its own, with literal
  arguments, now sets what `SET name = 'value'` (`SET LOCAL` when `is_local`) sets on the same
  connection, and answers with the value. An empty `search_path` is the default path. Inside a
  larger statement, or with arguments that are not literals, the call is refused with a message
  that says so. `current_setting('search_path')` now answers with the session's path instead of
  a fixed text. `tests/set_config_statement.rs`.
- **`setval()` did not move the generator of a `SERIAL` column (GitHub #51).**
  `setval(pg_get_serial_sequence('jobs', 'id'), 30)` answered 30 and the next generated id was
  the old one: the name stood for nothing, and `setval` created a sequence of that literal name
  beside the column's generator. The name of a serial primary key's sequence, with or without
  `public.`, now is that generator for `setval` and `nextval`, and the position survives a
  restart. The generator only moves up, because a generated key is the row's id: a value below
  its position is answered and leaves it where it is. `setval('public.s', …)` on a sequence made
  with `CREATE SEQUENCE s` now moves `s` instead of creating `public.s`. Not done:
  `SELECT last_value FROM <sequence>`. `tests/serial_sequence_setval.rs`.
- **A role made with SQL could not log in (GitHub #49).** `CREATE USER claude WITH LOGIN
  PASSWORD '…'` succeeded and `claude` was refused with `28P01` under every authentication
  method: the server checked only the accounts given at start, and the role's record kept the
  password as written without anything reading it. A role with `LOGIN` and a password now logs
  in under `scram-sha-256` and `password` authentication, before and after a restart.
  `CREATE ROLE` and `ALTER ROLE … PASSWORD` store a SCRAM-SHA-256 verifier
  (`SCRAM-SHA-256$4096:salt$StoredKey:ServerKey`), never the password; a value that already is
  a verifier is kept as given. A role without `LOGIN`, a role past its `VALID UNTIL`, and a role
  whose `VALID UNTIL` is not a time are refused with the message a wrong password gets, and a
  name with a role behind it does the same work during the exchange as a name without one.
  Three things to know. Privileges are still not enforced: a role that can log in can read and
  change everything. A password set by an earlier release is not used, so an upgrade does not
  turn recorded roles into accounts: `ALTER ROLE … PASSWORD` enables each one. Under `md5`
  authentication and over HTTP only the accounts given at start authenticate.
  `src/protocol/postgres/handler.rs` tests.
- **A database made with `CREATE DATABASE` was gone after a restart (GitHub #48).** The name was
  kept in memory: after a restart a connection by it was refused (`3D000`), and `pg_database`
  never listed it. The name is now a record of the store (`meta:database:`, a key class a physical
  standby applies with the rest of the catalog), listed in `pg_database`, and bound to its limits
  again on the first connection after a restart. `DROP DATABASE` removes the record. The PostgreSQL
  command tags are `CREATE DATABASE` and `DROP DATABASE`. Unchanged: a database does not
  separate tables, and a dump does not carry database names.
  `tests/create_database_and_dbname_validation.rs`.
- **`COMMENT ON` was refused (GitHub #66).** `COMMENT ON TABLE`, `COLUMN` and every other object
  form is accepted, so a dump or a migration that carries comments runs through. The comment is
  not stored: `pg_description` stays empty and there is no `obj_description()`. A comment on a
  table or column that does not exist is refused, as in PostgreSQL, unless `IF EXISTS` is
  given. The PostgreSQL command tag is `COMMENT`. `tests/comment_on_accepted.rs`.
- **`x NOT IN (subquery)` broke the NULL rule above 16 rows.** With a NULL among more than 16
  values the subquery became a set whose NULL was ignored, and `id NOT IN (SELECT x FROM big)`
  returned every row without a match where SQL (and PostgreSQL, MySQL and SQLite) return none.
  And a NULL compared with a subquery that returns no row was unknown, where `NOT IN` of
  nothing is true. 4.41.1 does the same. `tests/not_in_subquery_null_rule.rs`.
- **Typed literals made a valid `SELECT` fail outside a transaction.**
  `WHERE d > DATE '2024-06-01'`, `TIMESTAMP '…'`, `INTERVAL '1 year'`, `BETWEEN DATE '…' AND
  DATE '…'` and `LIKE '100!%' ESCAPE '!'` failed with a parse error naming `$1`, while the same
  text worked inside `BEGIN`: the plan cache's literal normalizer made a parameter of a string
  that is part of the syntax. It now leaves such a statement alone, and an error from parsing
  or planning its own rewritten text sends the statement down the ordinary path instead of to
  the client. Whether `ESCAPE` is honoured by the matcher is unchanged (it is not). 4.41.1 does
  the same. `tests/query_normalization.rs`.
- **A trigger function with an `IF` dropped or rewrote every inserted row.** The `BEFORE INSERT`
  recipe (`NEW.col = expr; RETURN NEW` or `RETURN NULL`) was read off the body one statement at
  a time with no regard for control flow: `IF NEW.qty < 0 THEN RETURN NULL; END IF; RETURN NEW`
  skipped every row, and an assignment under an `IF` was applied to every row. A body with
  control flow, a `RETURN` of anything but `NEW` or `NULL`, a `RETURN` that is not its last
  statement, or an assignment the engine cannot evaluate now registers no recipe: the trigger
  changes nothing, which is what a body the engine cannot run has always done, and a warning
  is logged. Straight-line bodies behave as before. A trigger created by an earlier build keeps
  its stored recipe until it is dropped and created again. 4.41.1 does the same.
  `tests/trigger_row_mutation_tests.rs`.
- **`DEALLOCATE` did not reach statements prepared with the protocol's Parse message, and an
  unknown statement name had no PostgreSQL SQLSTATE (GitHub #54, part 2).** psycopg 3 (with libpq
  before 17) and pgjdbc drop their server-side statements with SQL `DEALLOCATE name` or
  `DEALLOCATE ALL`; the text went to the engine, which only knew SQL `PREPARE` names and answered
  "Prepared statement '…' does not exist". `DEALLOCATE [PREPARE] name | ALL` now removes the
  statement from the connection's protocol-level statements as well as the SQL registry, on the
  simple and the extended protocol (a `DEALLOCATE ALL` sent through Parse/Bind/Execute keeps its
  own portal). A bare name is matched as spelled and then folded to lower case; a quoted name as
  spelled. An unknown name for `DEALLOCATE`, `EXECUTE`, Bind and Describe is now SQLSTATE 26000
  (invalid_sql_statement_name), which pgjdbc and asyncpg key their re-prepare on. Tests:
  `src/protocol/postgres/wire_tests.rs` (`v014_*`).
- **A `datetime.date` bound by psycopg 3 in binary format failed with "Cannot cast Bytes([0, 0,
  35, 80]) to DATE" (GitHub #54, part 1).** Bind decoded binary parameters only for bool, the
  integers, the floats, timestamp, uuid, oid and text; a binary DATE, TIME or NUMERIC became raw
  bytes. They are now decoded by the parameter's declared or inferred type: DATE (days since
  2000-01-01), TIME (microseconds since midnight) and NUMERIC (`numeric_send` digit groups, to the
  exact decimal text). A DATE of `infinity` is refused rather than guessed. Tests:
  `src/protocol/postgres/wire_tests.rs` (`gh54_*`).
- **A boolean result was described as `text` (OID 25) when an argument was a bound parameter
  (GitHub #52).** `SELECT pg_try_advisory_lock($1)`, `SELECT $1::int = 1` and
  `SELECT data = $1 FROM t` were typed at Parse from their operands, and an operand that is a
  parameter has no type yet, so the RowDescription fell back to text. Comparison, logical and
  pattern operators and `NOT` are now boolean whatever their operands, and
  `pg_try_advisory_lock`, `pg_try_advisory_xact_lock` and `pg_advisory_unlock` carry their declared
  boolean type. Test: `src/protocol/postgres/wire_tests.rs`
  (`gh52_boolean_results_are_boolean_with_bound_parameters`).
- **A `--` or `/* */` inside a dollar-quoted or `E''` string was deleted as a comment.**
  `SELECT $$a /* b */ c$$` returned `a   c` (so an INSERT stored altered text), `SELECT $$a -- b$$`
  failed "Unterminated dollar-quoted string" and `SELECT E'it\'s -- here'` failed "Unterminated
  encoded string literal", on every route and in the shell. The one comment stripper (the shell now
  uses the parser's) copies `'…'`, `"…"`, `E'…'` with backslash escapes and `$tag$ … $tag$`
  through untouched; a `$` after an identifier character (`a$$`) or before a digit (`$1`) does not
  open a dollar quote, so MySQL and SQLite statements are unchanged. Text with no comment marker is
  no longer copied. Tests: `src/sql/parser.rs` (`v015_*`).
- **`x op ANY(array)` gave silent wrong answers.** `'x' = ANY(tags)` over an array column was
  planned as the constant false, `= ANY('{2,3}')` likewise, and every operator was read as `=`
  (`<>` as NOT IN): `1 <> ANY(ARRAY[1,2])` and `3 > ANY(ARRAY[1,2])` were false. The array operand is
  now any expression evaluated per row (a column, a bound parameter, an array text literal), the
  operator is honoured with PostgreSQL's three-valued rule (no match beside a NULL element is NULL),
  `ALL(array)` is implemented as its dual, `= ANY (subquery)` is `IN (subquery)`, and a form that
  cannot be planned (another operator over a subquery) is SQLSTATE 0A000, never a constant.
  Queries that silently returned no rows now return rows. Test: `tests/any_array_semantics.rs`.
- **LIKE answered differently depending on the route a statement took, ignored ESCAPE, and a
  pattern with many `%` could pin a core.** A literal pattern pushed to storage was matched by a
  recursive matcher with no escape handling, a normalized or bound pattern by a regex compiled per
  row in which `%` did not cross a newline: `s LIKE '100\%'` matched `100%` on one route and
  `100\%` on the other, `'a\nb' LIKE 'a%b'` was false on one, and `%a%a%a%a%a%a%b` against a
  100-character row took over a minute. `LIKE … ESCAPE 'x'` was dropped by the planner. One linear
  matcher (backslash escape by default, `%` and `_` over characters including newline) now serves
  the evaluator, the storage pushdown, the PostgreSQL catalog and MySQL `SHOW … LIKE` (which now
  honours `wp\_%`); `ESCAPE` is honoured (`''` disables escaping; more than one character, or a
  pattern ending in its escape character, is SQLSTATE 22025); `LIKE ANY (…)` is refused (0A000)
  instead of being read as a plain LIKE; `~` and `SIMILAR TO` reuse the last compiled regex. Case
  rules are unchanged. Tests: `tests/like_semantics.rs`, `src/sql/like_match.rs`.
- **LIKE answered differently depending on the route a statement took, ignored ESCAPE, and a
  pattern with many `%` could pin a core.** A literal pattern pushed to storage was matched by a
  recursive matcher with no escape handling, a normalized or bound pattern by a regex compiled per
  row in which `%` did not cross a newline: `s LIKE '100\%'` matched `100%` on one route and
  `100\%` on the other, `'a\nb' LIKE 'a%b'` was false on one, and `%a%a%a%a%a%a%b` against a
  100-character row took over a minute. `LIKE … ESCAPE 'x'` was dropped by the planner. One linear
  matcher (backslash escape by default, `%` and `_` over characters including newline) now serves
  the evaluator, the storage pushdown, the PostgreSQL catalog and MySQL `SHOW … LIKE` (which now
  honours `wp\_%`); `ESCAPE` is honoured (`''` disables escaping; more than one character, or a
  pattern ending in its escape character, is SQLSTATE 22025); `LIKE ANY (…)` is refused (0A000)
  instead of being read as a plain LIKE; `~` and `SIMILAR TO` reuse the last compiled regex. Case
  rules are unchanged. Tests: `tests/like_semantics.rs`, `src/sql/like_match.rs`.

### Fixed — six regressions against 4.41.1 found before release

Found while the work after 4.42.0 was being prepared, each reproduced with the release
candidate's binary beside the 4.41.1 binary. None of them was in a released version.

- **`CREATE TABLE … AS SELECT … AS OF …` copied today's rows.** The documented way to take back
  a bad `UPDATE` (`CREATE TABLE restored AS SELECT * FROM t AS OF …`) stored the rows as they are
  now and reported success, and an anchor that names no snapshot was accepted. Since statements
  are atomic, the source of `CREATE TABLE AS` and of `INSERT … SELECT` runs under the statement's
  transaction, and a scan under a transaction did not look at the clause. `AS OF TIMESTAMP`,
  `AS OF TRANSACTION`, `AS OF SCN` and `VERSIONS BETWEEN` now read committed history wherever
  the read stands, including `INSERT … SELECT … AS OF` and a `SELECT … AS OF` inside `BEGIN`,
  where the clause had always been ignored. Nothing a transaction has staged is part of a
  historical read. `AS OF NOW` inside a transaction stays the transaction's own view.
  `tests/as_of_under_statement_transaction.rs`.
- **`UPDATE t SET c = (SELECT … FROM t WHERE t.x = …)` wrote wrong values.** With the updated
  table read again in the subquery under its own name, `t.x` is the subquery's column and every
  row gets the same value. The row binder went by the name alone and bound it to the row being
  updated: `UPDATE acct SET n = (SELECT COUNT(*) FROM acct WHERE acct.grp = 2)` wrote the size of
  the table to the rows of group 2 and 0 to the others, where 4.41.1 wrote the count to every
  row. A subquery that has a relation of its own under the updated table's name is no longer
  bound. This also corrects the same statement without an aggregate
  (`SET c = (SELECT id FROM t WHERE t.id = 3)`), which 4.41.1 got wrong too. A subquery on
  another table still sees the row being updated. `tests/update_set_subquery_scope.rs`.
- **The shell printed no rows for a `SELECT` on a branch.** A table that exists only on the
  branch printed `Query returned 1 row(s)`, and a column added on the branch had no header. The
  engine's answer was right; the shell planned the statement a second time for its headers,
  against main's catalog. `tests/cli_shell_branch_display.rs`.
- **Changes to tables in a foreign-key relationship read whole tables per row.** With
  foreign-key actions following parent changes (above), a parent `UPDATE` or `DELETE` read the
  child table once for every changed row and every foreign key pointing at it, again for each
  `NO ACTION` check, and an `UPDATE` of a table that has a foreign key read that table to find
  the rows it had just changed. On the release candidate a one-row `UPDATE` of such a table
  with 20,000 rows took 12 ms (4.41.1: 0.1 to 0.2 ms), and deleting the 100 symbols of one file
  from a code graph of 50,000 symbols and 50,000 references took 27.6 s (4.41.1: 61 ms). A
  command now reads a child table once and keeps it until it stages a write to that table, the
  final checks read each relationship once, and changed rows are read by their id. What a
  command decides is unchanged, including an action that must see what an earlier action of
  the same command staged. `tests/fk_parent_change_scan_cost.rs`.
- **`INSERT … SELECT` into a table with a foreign key to itself refused rows that name a row of
  the same statement.** Loading a tree with `INSERT INTO node SELECT …`, or restoring one from
  a copy, failed with a foreign-key violation: the rows are staged and committed as one group,
  and each was checked before any of them could be found. The key of the table to itself is
  now checked once the rows are staged, so the parent may come before or after the child in
  the statement, as in PostgreSQL. A row whose parent is nowhere still fails the statement and
  leaves nothing. `tests/insert_select_self_reference.rs`.

- **`DROP TABLE` grew slower with every table that has a key.** It read the constraint record
  of every such table: any write of a constraint record, which a `CREATE TABLE` with a key or a
  `DROP TABLE` of one is, discarded the list of tables that name a foreign key, and the next
  `DROP TABLE` walked every record to rebuild it. On the release candidate, in an in-memory
  shell, a `DROP TABLE` took 0.2 ms beside 50 keyed tables, 0.8 ms beside 400 and 2.7 ms beside
  1,600 (4.41.1: 0.1 ms at every size). The write gate now keeps the list current from the
  records each write puts and deletes, and gives it up, so that the next `DROP TABLE` walks
  again, whenever a write cannot be followed exactly: an encrypted store, a record that does not
  decode, a range delete, a failed write, two such writes at once. What a `DROP TABLE` reads
  under its locks before it refuses (`RESTRICT`) or removes a child's foreign key (`CASCADE`) is
  unchanged. `src/fk_owner_list_tests.rs`. The rest of the cost, the walk of every table's
  index definitions, is gone too: the write gate keeps a map from each `meta:index:` record to its
  table, kept under the same rules and checked against a full walk in tests, and `DROP TABLE`
  reads that table's entries only. `src/index_definition_map_tests.rs`.

### Fixed — a key-moving UPDATE waits for a key an open transaction took out

- An `UPDATE` that moves a row's PRIMARY KEY or UNIQUE value to one another open transaction
  took out of the index (its `DELETE`, or its own key-moving `UPDATE`) found the key free and
  went ahead at once. When that transaction rolled back, two rows had the same key: a scan
  returned both, a lookup by the key found one, and on a PRIMARY KEY `COUNT(*)` counted one.
  The `UPDATE` now waits for that transaction, as an `INSERT` and an upsert of the key already
  did: it takes the key after a commit and fails 23505 after a rollback. Both statement
  families, on main; a branch arbitrates its keys through its own view.
  (`tests/statement_atomicity_dml.rs`,
  `a_key_moving_update_waits_for_a_key_an_open_transaction_took_out`.)

### Fixed — an index emptied of long-prefix keys accepts new keys again

- Deleting every key that shared a long common prefix (UUID primary keys, keys with a common
  leading part) left a childless inner node in the ART index. A later insert under that prefix
  could fail with the internal error `Cannot recover hidden ART prefix byte`, and an emptied index
  kept a root node. A childless node is now dropped, or kept as a full-key leaf when the prefix
  itself is a stored key, and the node and leaf counters match the tree through every node size.

### Fixed — distinguish a refused write from an applied write whose publication failed

- A refusal before the native data write rolls back the statement's staged rows and eager index
  changes. A native write error whose outcome is unknown preserves the original error and fences
  the affected tables until reopen; it does not undo indexes as though the rows had been rejected.
- If the native row group succeeded but derived vector publication fails, the operation reports
  **PostgreSQL `58000` / MySQL `1105` (`HY000`)**, including “row changes were already applied”. The
  affected table is unavailable until reopen reconstructs its indexes from durable state. **Do not
  retry that write automatically**: inspect the reopened data first. A nested size-limit or layout
  error describes the derived publication failure, not a refusal of the already-applied rows.
- Global embedded, per-session and RAII transaction settlement retains row/index ownership through
  undo or fencing. Deferred foreign-key refusal happens before native publication; a failed COMMIT
  does not leave a missing primary-key lookup or an unfinished snapshot announcement.
- Direct row inserts, COPY batches and branch-to-main landing settle their index claims from the
  owning native write outcome too. Direct branch writes invalidate cached overlays after an
  uncertain native error without publishing an unproven desired image.
- CREATE TABLE and UNIQUE INDEX retain committed indexes after an applied write reports an error.
  Persistent vector CREATE preserves a referenced graph, retires an incomplete failed build from
  memory, and fences the table when its catalog cannot be reconciled. A later explicit CREATE can
  reclaim only proven unreferenced scratch, including leftovers whose graph metadata is absent.
- Applied sequence CREATE, ALTER and DROP publish their cached-window changes even when the write
  later reports an error. An unresolved sequence definition is refused until reopen reconciles it;
  unrelated sequence names and database namespaces remain usable. Cold loading, refill and setval
  serialize with managed definition changes and reject an old runtime after a completed ALTER;
  cached value serving retains its existing fast path. A failed `setval` reconciles its cached
  reservation with the actual stored state, or refuses that name when the outcome cannot be read.
  Sequence refills and setters obey the same write-group size cap as other managed writes.
- Function and procedure DDL settle their live registry together with the durable definition.
  Readers wait for the outcome instead of observing an uncommitted body. Replacing a differently
  cased name removes old durable aliases in the same write group, so reopen retains the new body.
  SQL function lookup uses the calling database's registry. A quarantined name reports a storage
  error through direct and nested calls instead of invoking another database's body or returning
  a fallback NULL/boolean result. An explicitly scoped engine without an installed routine registry
  cannot borrow another database's body. A quarantined BEFORE INSERT recipe refuses CREATE TRIGGER
  before registration; ordinary missing or unsupported recipes retain their documented inert behavior.
- Direct single-key puts and deletes enforce the encoded native group's size limit before writing.
  Branch snapshot copies remain part of the final group's limit, and a refusal leaves stored bytes
  and the native sequence unchanged.

### Fixed — direct storage writes invalidate SQL result caches

- Successful writes through the public storage row APIs invalidate warmed embedded SQL results
  after row and index maintenance. Inserts, prepared batches, key and payload updates, and deletes
  use the data epoch, preserving existing transaction snapshots. A definite write refusal leaves
  its old cached result valid.

### Fixed — vector recovery follows the committed rows

- Managed persistent HNSW/PQ indexes (`--features vector-persist`) record each changed row's latest
  vector or deletion in the **same write group as the row**. A crash before the later graph hook
  cannot leave that change absent after reopen. Open and physical application reconcile unfinished
  graph publication in RAM, preserving the configured persistent backend, PQ codebook and
  F32/F16/I8 rerank precision. Read-only reconstruction changes no database keys or sequence and
  does not attempt a repair write through its closed gate.
- Ordinary HNSW dump-cache validity is invalidated in the owning row group too. Checkpoint export
  skips an existing write/lock owner and serializes with supported table writers through their
  final index publication; vector-manager changes retain their publication check. A stale dump
  cannot become eligible again between a row write and its graph hook. Missing or invalid caches
  are rebuilt from table rows.
- Saving a quantized HNSW graph includes only current live row mappings. Loading that graph no
  longer resurrects deleted rows or an overwritten row's old slot. The byte codec remains readable;
  old dumps which omitted their deletion information cannot recover it from those bytes alone and
  should be rebuilt from table rows.
- **Encryption boundary:** the new authoritative persistent `row_image:` records use the engine's
  encryption key when encryption is enabled. Existing opt-in persistent graph metadata, adjacency,
  vector and PQ-code values remain unsealed. This change does not provide encryption for that
  whole backend; use disk encryption until that separate gap is resolved. Default HNSW dump-file
  suppression on encrypted stores remains in effect.

### Fixed — schema races and SQL utility routing

- A plan records the layouts used to resolve its tables. Execution validates those layouts before
  exposing rows, including a warm result-cache hit, a prepared plan and an indexed/vector scan.
  A pure read can replan within the bounded retry policy; writes and statements with sequence,
  procedure or advisory-lock effects are not replayed after those effects. An unrecoverable layout
  race returns `40001`; an already-described result-shape change returns `0A000` before execution.
- A statement that waited for its table behind a schema statement, and then finds the plan it made
  before the wait stale, is planned again before it writes anything. The 100 ms retry allowance
  counts from that first refusal, not from the statement's start, so a long `ALTER TABLE` does not
  turn a queued writer's wait into `40001`. A statement inside an explicit transaction is never
  retried: it fails `40001` (`could not serialize access due to a concurrent schema change`), and
  the application retries the transaction.
- SQL `PREPARE`, `EXECUTE` and `DEALLOCATE` share session-scoped routing in both executor families;
  inner `$N` placeholders remain the prepared statement's parameters. A prepared body which is
  itself a prepared utility or transaction-control statement is refused before registration. The custom `SET STORAGE`, `MERGE BRANCH` and
  materialized-view refresh syntax also reaches the parameterized planner without running at Parse.

### Fixed — nested queries keep their row and transaction context

- Correlated `EXISTS` and `NOT EXISTS` bind each candidate's complete outer row on point,
  `IN`, range and fused scans. Ordered limits and `COUNT` retain subquery evaluation context,
  and a correlated inner execution error reaches the caller.
- Once-evaluated `IN`, scalar and `EXISTS` subqueries inherit the active transaction, snapshot,
  parameters and remaining statement deadline. They observe staged writes and savepoints.
  Storage quarantine, layout, cancellation, timeout and already-applied publication failures
  propagate before the legacy unsupported-introspection fallback.

### Fixed — foreign-key actions follow parent changes

- Normal `UPDATE` and both supported `ON CONFLICT … DO UPDATE` forms enforce `ON UPDATE NO ACTION`,
  `RESTRICT`, `CASCADE`, `SET NULL` and `SET DEFAULT`, including composite keys, self-references and
  cascading changes. Recursive `ON DELETE` actions operate on staged/current child rows; an explicit
  self-reference repair is preserved. A child INSERT cannot race a parent key change or DELETE into
  leaving an orphan: affected tables are locked in a stable order before the relationship scan.
- `RESTRICT` remains immediate. Deferrable `NO ACTION` obligations belong to the transaction and
  its savepoints, validate the affected relationships at `SET CONSTRAINTS … IMMEDIATE` or COMMIT,
  and allow a relationship repaired or deleted later in that transaction. `SET DEFAULT` still has
  to satisfy the resulting foreign key. Existing Off/Proxy, Audit and constraint-enforcement modes
  retain their policy; Audit does not emit a duplicate event from COMMIT's preflight.
- Named `SET CONSTRAINTS` supports unqualified foreign-key names under the default `public`
  search path. Unknown, qualified, nondeferrable or unsupported schema selections are refused
  explicitly; `ALL` selects all supported foreign keys. It does not silently change an unrelated
  same-name constraint in another schema.
- `MERGE BRANCH` validates the final target schema and relationships before landing. Under default
  enforcement, a merge that would orphan a child newly added on the target is refused `23503`,
  preserving both branches. Interrupted landing revalidates with its recorded policy before
  continuing; a valid target edit made in the meantime can require repair before resume. Empty or
  NULL-only children do not excuse a missing parent table or referenced key definition.

### Fixed — `ALTER TABLE` is one write group, every clause of it; `AS OF` across a `DROP COLUMN` (spec R5.5)

- Column drops also retire ordinary and multi-column user indexes and their durable definitions,
  including a column renamed earlier in the same statement. Parent-column renames and cascading
  drops lock referencing tables before reading their constraint records, preserving a child's
  concurrent constraint changes.
- **A multi-clause `ALTER TABLE` is atomic**, as `AGENTS.md` has always said. Each clause used to be a write of its
  own: a crash between them, or a later clause's refusal, kept the earlier ones (`ADD COLUMN c INT DEFAULT 1 CHECK
  (c > 5)` failed `23514` and left `c`; `ADD COLUMN price INT, DROP COLUMN nosuch` left `price`), and a reader saw the
  first clause without the second. Now every clause is asked against the table as the clauses before it left it,
  everything is refused before anything is written, and the statement is one write group: whole or not at all, for a
  crash, a reader, a physical standby and a branch fork. Both executor families, every interface. A volatile default in
  such a statement is evaluated once per row (it was twice, a `nextval` default skipping values). `RENAME TO` combined
  with other clauses is refused `0A000`, as PostgreSQL refuses the combination; run it on its own.
- **`DROP COLUMN` is one write group**: the schema, every row's new image with its version, the column's missing
  value, the constraints and constraint-owned indexes naming it, its identity entry and its columnar side data. It used
  to write the schema, then one group per row, then the rest: a reader or a crash in between saw a schema without the
  column over rows that still had it, and every later column's value under the wrong name. `ALTER COLUMN … SET STORAGE`
  is one group too (the rows, the schema, the dictionary, content-addressed and columnar records). `DROP CONSTRAINT` of a
  single-column `UNIQUE` that set the column's flag is one group (the flag's schema rewrite was a second).
- **The size of such a statement is capped** by `[storage] max_atomic_rewrite_bytes` (default 256 MiB), as a volatile
  `ADD COLUMN` already was: the rows' new images and their versions (two to three times the table's data with time
  travel on), with the copies main's live branches take. Above it the statement is refused `54000` and nothing is
  written; copy the table (`CREATE TABLE … AS SELECT` the columns it keeps, then `RENAME`), or raise the setting. A
  `DROP COLUMN` or `SET STORAGE` of a table larger than that used to succeed in many groups; it is refused now. Memory
  is the group (the cap) plus one value per row of a volatile default.
- **`AS OF` and transactions across a `DROP COLUMN` read each value under its own column.** A row version keeps the
  columns it was written with, and read under today's schema by position it showed a dropped column's value under the
  next column's name: `AS OF` a time before the drop, a `REPEATABLE READ` transaction begun before it, the very
  transaction that ran it (`BEGIN; ALTER TABLE t DROP COLUMN x; SELECT * FROM t` showed `x` under `y` for every row it
  had not written). A new record, `meta:table_layout:{table}`, written in the change's own group, says what each `DROP
  COLUMN` moved; such a version is read under the layout it was written with and shown in today's columns. A column
  added since reads its default, as before. `VERSIONS BETWEEN` the same.
- **Historical reads cross column storage changes using retained logical values.** New versions and
  rewrites retain the logical dictionary, content-addressed and columnar payload rather than
  resolving an old reference against today's side storage. `DROP COLUMN` maps the retained image
  to today's columns; `RENAME COLUMN` preserves its positions. `AS OF`, `VERSIONS BETWEEN`,
  repeatable-read transactions and branch anchors use that mapping. A legacy image whose physical
  reference has no retained logical payload is refused `0A000` for that image.
- **History cannot cross a table rename or a materialized-view shape replacement that discarded
  it.** `AS OF` and branch anchors before that cut are refused `0A000`; reads after it use the
  change's own snapshot record. A rename carries side storage, including inherited branch data,
  but does not reconstruct history purged under the old table name. A compatible-shape refresh
  preserves row history and its earlier anchors; a true shape replacement records its history cut
  in the same group as the replacement.
- Startup no longer replays old logical row images over these committed rewrites; see the local
  recovery migration note below. Layout epochs prevent a read from combining a pre-change schema
  with rows read after its rewrite.

### Fixed — catalog DDL and materialized-view population use one write group (spec R5.3)

A schema statement wrote several RocksDB write groups (`CREATE TABLE` four, `RENAME TO` six,
`REFRESH MATERIALIZED VIEW` one per row and more). A crash between them left a half-made catalog,
and a reader, a physical standby (which applies the primary's groups one by one) or a branch fork
in between saw one. Each of these statements now stages everything it makes durable — catalog
records, moved or deleted rows, its logical-WAL entries, a live branch's frozen copies — and writes
it once; caches and registries publish with that owning write. A proven pre-write refusal takes
back eager registration. An uncertain or applied failure reconciles durable state or fences the
affected table; it is not treated as proof that the write changed nothing:

- `CREATE TABLE` with its constraints, identity record and partition link. A crash used to be
  able to leave the table without its CHECK, FOREIGN KEY or UNIQUE records.
- `DROP TABLE` together with every partition child it cascades to.
- `ALTER TABLE … RENAME TO` with its index definitions and triggers: a kill 14-30 ms in left the
  renamed table without its secondary indexes and its trigger.
- `ALTER TABLE … RENAME COLUMN` with every constraint record naming the column (other tables'
  foreign keys included); `ALTER COLUMN … DROP NOT NULL`.
- `CREATE [UNIQUE] INDEX` (every kind) and `DROP INDEX`; `ADD CONSTRAINT … UNIQUE | FOREIGN KEY`
  and `DROP CONSTRAINT`.
- `CREATE`/`DROP VIEW`, `FUNCTION`, `PROCEDURE`, `TRIGGER`; `CREATE`/`ALTER`/`DROP SEQUENCE`.
  A trigger whose record could not be written used to be accepted anyway (and be gone at the next
  restart); the statement now fails. `ALTER SEQUENCE … RESTART` out of bounds used to leave the
  ALTER's new definition behind; it is now refused before anything is written.
- `CREATE MATERIALIZED VIEW` stages its metadata, backing table, rows and logical history together.
  `REFRESH MATERIALIZED VIEW` (plain, `CONCURRENTLY`, `INCREMENTALLY` or the auto-refresh worker)
  uses the same atomic population path, including backing tables with indexes and non-default
  column storage. Compatible shapes keep their index/storage definitions; a changed logical shape
  atomically replaces the backing definition and rows and records the historical cut. Persistent
  vector replacement joins the owning group. Readers see the old or new view, with one snapshot
  record per refresh. `DROP MATERIALIZED VIEW` is one group too. `INCREMENTALLY` may choose a full
  refresh; this does not promise delta application for every SQL mutation or refresh strategy.

Also:

- **A new index is invisible to queries until it is complete.** `CREATE INDEX` and `ADD CONSTRAINT …
  UNIQUE` register it hidden — writers maintain it, the read path's index choice skips it — and it
  becomes visible after its write. A query during the backfill used to take the empty index and
  return no rows.
- **`TRUNCATE` stages its rows, columnar presence and logical entry in its owning transaction.**
  Index key holds and undo respect savepoints and failed commits; an explicit transaction may
  insert new rows after truncating without losing their keys. Direct borrowed-executor execution
  uses the same grouped path. A rollback reconciles actual durable rows and the current schema;
  it does not issue persistent-vector repair writes from an error callback.
- **`REFRESH`, `DROP` and `ALTER MATERIALIZED VIEW` and `ALTER SEQUENCE` run over the extended
  protocol** (and REST); they did not parse there.
- **`EXPLAIN ANALYZE TRUNCATE` is refused** (`0A000`): it deleted the rows at once, apart from the
  statement's transaction, so `BEGIN; EXPLAIN ANALYZE TRUNCATE t; ROLLBACK` emptied `t` for good.
  PostgreSQL has no `EXPLAIN` of `TRUNCATE`.
- **`RENAME TO` and `RENAME COLUMN` carry the column side storage**, in the same group: a
  `DICTIONARY` column's dictionary and a `COLUMNAR` column's batches, zone statistics and live-row
  presence are keyed by the table's and the column's name and stayed behind. A renamed
  `DICTIONARY` column failed every read and `TRUNCATE` (`XX000 Invalid dict_id 0`), a value
  inserted between a `RENAME COLUMN` and its reverse read back as another row's value, and a
  renamed `COLUMNAR` column read as empty (`WHERE v < 50` returned no row).
- **A renamed table's triggers follow it in the live registry.** They stopped firing after
  `RENAME TO`, `DROP TRIGGER … ON <new name>` said they did not exist, and `DROP TRIGGER … ON <old
  name>` reported success without removing the record, so the trigger came back at the next start.
- **`pg_indexes` lists a table's indexes all or none** while a `RENAME TO` or `DROP TABLE`
  publishes (on a primary and on a standby): the user indexes are read from their durable
  definitions, which change in the same group as the table, instead of the in-memory registry.
- **An out-of-range sequence parameter is `22023`** (`invalid_parameter_value`, as in PostgreSQL),
  not `XX000`: `RESTART`/`START` outside the bounds, `MINVALUE` above `MAXVALUE`, `INCREMENT 0`.
- **A write group a standby could never receive is refused before it is written** (`54000`): above
  `MAX_BATCH_BYTES` (about 4 GiB), whatever made it — a schema statement, a transaction's commit,
  a branch freeze. It used to be written, and every standby then stopped at it for good.
- Still more than one group (documented in `docs/NANO_CONCURRENCY_LOCKING.md`): `CREATE TABLE … AS`,
  `CREATE SCHEMA` with elements, `DROP TABLE a, b`, roles and grants,
  `CREATE DATABASE BRANCH`. Every clause of `ALTER TABLE` shares its statement's group.

### Fixed — no committed write is lost beside a concurrent writer (spec R5.4, review fix pass)

- **A PK increment beside point readers lost nothing.** A simple-protocol point `SELECT` that read a
  row's old image before a write could put it back into the row cache after the write dropped it,
  and the next `UPDATE … SET n = n + 1 WHERE id = k` computed from that image: 7-15 increments lost
  in ~25k. Writers now read the row from storage, and every write fences the cache's fills.
- **An open transaction's DELETE no longer frees its key.** A concurrent INSERT or upsert of the
  key went ahead at once, and after that transaction's ROLLBACK two rows shared one primary key; a
  concurrent PK UPDATE or DELETE found nothing and its change was lost. The key is now held for the
  deleting (or key-moving) transaction: the other writer waits for it, then inserts after a commit
  or fails 23505 / updates the restored row after a rollback, as in PostgreSQL.
- **`ON DELETE CASCADE` / `SET NULL` lock the child rows** and work on the child as committed: a
  child updated by an open transaction was deleted under it and written back by its COMMIT, an
  orphan.
- **Two upserts of one new key no longer race.** The second waits for the first and then takes its
  DO UPDATE (or inserts, if the first rolled back), instead of failing 23505 or 40001; a conflicting
  row deleted meanwhile makes the upsert insert, not fail 40001.
- **Writers on a branch lock their rows** (by branch level and row): six clients incrementing one
  row of a branch lost up to 81% of the increments, with no error.
- `ROLLBACK TO SAVEPOINT` lets go of the rows locked after the savepoint (a writer of one waited out
  the whole `lock_timeout`), and `statement_timeout` during a row or table lock wait counts from the
  start of the statement, not of the wait.
- **A statement too big for one write group is refused while it stages its rows** (54000), not after
  it built the whole group: a 2.8 GB `INSERT … SELECT` used to run 64 s to an 8.6 GB group at 25 GB of
  RSS before the refusal.

Known limits:

- **One statement (or transaction) writes at most about 1.33 GiB of row data** (keys plus serialized
  rows) with the defaults, about 2 GiB with time travel off: its write group carries each row up to
  three times (the row, its version, its logical-WAL entry) and may not exceed what a standby can
  receive (about 4 GiB). Split larger loads (`INSERT … SELECT … WHERE id BETWEEN …`, COPY in batches).
  v4.41.1 wrote such a statement row by row, not atomically.
- A cycle through a table-lock upgrade and a row lock can still end at `lock_timeout` rather
  than deadlock detection; an upsert racing a plain INSERT of the same new key can get 23505.
- A read through a secondary index, a PRIMARY KEY range or an IN-list can see a concurrent
  multi-row statement partly applied around its commit: some of its rows changed, others not
  yet. It never sees uncommitted rows, and a full scan sees the statement whole. With one writer
  changing 400 rows per `UPDATE` in a loop, about a third of such reads saw a partial statement.
- A correlated subquery on the table of its own outer query returns the whole-table result for
  every row when the inner table has an alias and the outer row is named by the table's name:
  `SELECT id, (SELECT COUNT(*) FROM acct AS a WHERE a.grp = acct.grp) FROM acct` counts all of
  `acct` on each row. It is the same in 4.41.1 and applies to `UPDATE … SET col = (…)` too. Give
  the outer table the alias instead (`FROM acct AS o … WHERE a.grp = o.grp`) in a `SELECT`; for an
  `UPDATE`, check the result. No error is raised.
- An in-memory database pauses a writer for about 5 ms once per 1,000 commits, when it writes the
  records of the snapshots it evicts from memory.
- Statement atomicity does not make DDL transactional across `BEGIN` / `ROLLBACK`: a completed
  schema statement can survive rollback of the block's DML. Take a backup or branch before a
  destructive migration. The lower-level raw KV/index APIs retain their caller-owned index and
  locking contracts; they are not substitutes for a constrained SQL mutation.

### Added — `heliosdb-nano standby verify` (spec R1 §1)

Proves that a STOPPED physical standby is byte-identical to its primary: the primary pins
a snapshot at its current sequence P and sends the SHA-256 of each leaf of its replicated
keyspace (nothing is shipped, the primary is not modified), the standby is brought to
exactly P by the tail a `start` would apply, and both sides' leaves are compared. Exit 0
"identical at sequence P (N leaves, X bytes compared)"; exit 1 lists every differing key
range with both digests; exit 2 when it could not verify (a running standby — refused by
its lock —, an interrupted fast-forward or promotion, a primary that no longer serves the
standby's tail: the message names the `recover --from-primary` command). `--json` prints
the verdict as one object. The standby's node-local state is not part of the comparison.
A fast-forward session is now also served to a receiver AT the primary's cut — a new
capability, `CAP_FAST_FORWARD_AT_CUT`, offered by both sides of this release; an older peer
is refused or never sent one, and `standby verify` against an older primary says so.
`recover --from-primary` treats that case as before (a full copy).

### Fixed — `recover --from-primary` no longer adopts a stale completed copy (sprinter 6146b39a5beb)

A completed full copy left beside the data directory (`<DIR>.recover-full`) by an
earlier run was adopted by history alone, even when the primary's WAL and archive had
moved past it, installing a standby whose first start could only be refused
`WalPruned`. The primary is now asked first: a copy it still serves is adopted (also
under `--full`; "still serves" holds when it is asked — nothing pins the copy's tail), one
it no longer holds the tail of (`WalPruned`, `Gap`, `GroupTooLarge`, `Diverged`, another
history, a newer epoch) is removed and copied again ("the completed copy at … is older
than what the primary retains; copying again"). Any other answer — a busy or shutting-down
primary, a token or version problem — keeps the copy and fails the run. An adopted copy's
summary says "adopted the completed copy at …, nothing copied in this run" instead of
"0 B".

### Changed — local startup adopts committed data instead of replaying logical WAL (spec R5.7)

RocksDB's committed data groups are authoritative at primary startup. Logical-WAL operations ride
with their owning data/catalog group; open advances the checkpoint and applies retention without
redoing old INSERT, UPDATE, DELETE or DDL over rows already committed. This prevents crash recovery
from undoing a newer PK update, restoring a deleted row or shifting values after a column rewrite.
Physical standby and archive recovery still apply complete physical groups through their own
cursor protocol; this change does not replace those recovery tools.

A clean 4.41.x directory, or a legacy directory with no checkpoint to contradict its retained log,
upgrades automatically. A legacy directory with retained entries above an existing checkpoint is
ambiguous: an older binary could have written data and its log in separate groups. Writable open
refuses before backfill or cleanup and names this explicit offline adoption command:

```sh
heliosdb-nano recover-wal --data-dir /path/to/data --adopt-local-state
```

Stop all processes using that directory first. The command holds its exclusive directory lock and
writes only four recovery metadata keys in one synced group, preserving local rows, catalogs,
branches, history and retained log-entry bytes. It adopts the local state; **it does not recover
missing acknowledged data from an older writer**. It refuses a missing/live directory, a physical
replica, interrupted promotion or a fenced role. Those roles require their physical recovery
procedure. Read-only inspection of unclassified legacy data remains available. An unknown or
corrupt recovery-format marker is refused. Keep a backup before adopting an ambiguous legacy store.

`storage.wal_replay_destructive_ddl` remains parseable for explicit replay compatibility, but is
deprecated for automatic startup recovery: `refuse`, `warn` and `apply` cannot enable startup redo
or bypass this migration check. Logical history and supported explicit/live logical apply APIs
remain available; the retained log is not a primary startup redo window.

### Changed — key rotation is refused while it would strand a physical standby (spec R1 §3)

There is no key-rotation command and nothing re-encrypts a dataset. The one entry point,
`StorageEngine::rotate_encryption_key` (reached by no SQL, CLI or HTTP surface), computes
the store's standing from its own open mode and the standbys its replication port serves,
and refuses on a physical standby (its key is its primary's) and on a primary whose
replication port serves (naming the standbys attached), naming the procedure: re-key a
primary that serves no standby, then rebuild each standby from it with the new key;
otherwise it refuses because no re-encryption exists.

### Security — `cargo audit --deny warnings` is clean again

Five crates in `Cargo.lock` move to their patched releases, with no other entry changed:

- `rustix` 1.1.3 → 1.1.6 (RUSTSEC-2026-0486, unsound: the xattr functions marked unwritten bytes as
  initialized for a zero-length buffer), with `linux-raw-sys` 0.11.0 → 0.12.1, which it requires. This one
  is compiled: `tempfile`, `terminal_size` and the REPL's line editor depend on it.
- `quinn-proto` 0.11.18 → 0.11.19 (RUSTSEC-2026-0523, RUSTSEC-2026-0524) and `quinn-udp` 0.5.14 → 0.5.16
  (RUSTSEC-2026-0538). Neither is compiled into any build: they are optional dependencies of `reqwest`'s
  HTTP/3 support, which no feature of this crate enables (`cargo tree --all-features --target all -i
  quinn-proto` prints nothing). They are updated rather than ignored, so the audit needs no new exception.
- `libz-sys` 1.1.31 → 1.1.33 (RUSTSEC-2026-0544, published 2026-11-17: a heap overflow in zlib's `gzwrite`
  path). Not compiled either: it is `librocksdb-sys`'s optional `zlib` dependency, which this crate does
  not enable (`cargo tree --all-features --target all -i libz-sys` prints nothing).

None of these five needed an entry in `.cargo/audit.toml` or `deny.toml`.

One new maintenance exception: RUSTSEC-2026-0543, published 2026-11-17, declares `chrono` unmaintained.
It reports no vulnerability and lists no patched version. chrono is a direct dependency whose types are
in the public `Value` enum and the stored row encoding, so replacing it is an API and format change for
a minor release. The ID is in `.cargo/audit.toml` and `deny.toml`; scope and removal work are in
`docs/SECURITY_MAINTENANCE_EXCEPTIONS.md`.

### Security — `code-embed` no longer pulls webpki-roots 0.26 (sprinter b93af8c4a65f)

- **fastembed 4.9 → 7.5** for the optional `code-embed` feature. fastembed 4 reached the
  Hugging Face hub through hf-hub 0.4 → ureq 2 → webpki-roots 0.26.11, whose bundled roots trust
  the distrusted emSign intermediates (RUSTSEC-2026-0381). 7.5 uses hf-hub 0.5 → ureq 3 →
  webpki-roots 1.0.10, and the RUSTSEC-2026-0381 ignore is removed from `.cargo/audit.toml`.
  The default build never compiled either version.
- Same default model (`BGESmallENV15`, 384 dimensions, `Xenova/bge-small-en-v1.5`), same cache
  location (`$HF_HOME`, else `$FASTEMBED_CACHE_DIR`, else `./.fastembed_cache`), and the same
  `CODE_EMBED()` / `FastEmbedder` API.
- **Model downloads now trust the bundled Mozilla root set, not the OS trust store.** hf-hub 0.5
  builds its ureq 3 client with ureq's default roots, whichever TLS backend it uses, so a private CA
  installed only in the OS store (a TLS-inspecting proxy) is no longer accepted. Pre-seed the
  cache directory, or point `HF_ENDPOINT` at a mirror, in that case. Both the model download and
  the build-time ONNX Runtime download now use rustls; `code-embed` no longer brings in
  native-tls/OpenSSL. fastembed 7.5 also sends the `HF_TOKEN` environment variable with model
  downloads when it is set (4.x sent only the `huggingface-cli login` token file).
- Building with `--features code-embed` now needs Rust 1.92 or later (fastembed 7.5 needs 1.88,
  and its pinned `ort` 2.0.0-rc.15 needs 1.92). `ort` rc.15 downloads a newer ONNX Runtime than
  rc.9 did, so embeddings can differ from 4.x builds in the last float digits.
  Large `embed_batch` calls run their 256-row inferences one after another instead of in
  parallel; ONNX Runtime still uses every CPU inside each inference.
- **`code-embed` and glibc.** The ONNX Runtime that `ort` rc.15 downloads at build time needs
  glibc 2.38 and GCC 13's libstdc++, so a `code-embed` build no longer links on
  RHEL/AlmaLinux/Rocky 9 (glibc 2.34) out of the box; every `ort` release since rc.12 ships such a
  build. On those hosts, build against Microsoft's official ONNX Runtime 1.24 or later (it needs
  glibc 2.27) with `ORT_LIB_PATH=<onnxruntime>/lib ORT_PREFER_DYNAMIC_LINK=1` and keep that
  directory on `LD_LIBRARY_PATH`; verified on AlmaLinux 9 with ONNX Runtime 1.24.4 (the local
  embedder test downloads the model and embeds). The default build and the released binaries do
  not include `code-embed`.

### Fixed — HNSW graph dumps and exact-match recall (sprinter 746342a0bfbb, 66aeb488f312)

- **HNSW indexes are built with the configured parameters.** The graph library's constructor
  takes `(M, max_elements, max_layer, ef_construction)`; it was called as
  `(M, dimension, ef_construction, 100)`, so every graph was built with `ef_construction = 100`
  and a layer count of `min(16, ef_construction)`, and an `ef_construction` below 16 made every
  graph dump fail. `WITH (ef_construction = …)` and `[vector] hnsw_ef_construction` now take
  effect: at the default of 200 an index BUILDS up to about twice as slowly as before. `m`
  outside 2..=255 and `ef_construction = 0` are refused (`m` above 256 used to exit the process).
- **A reopened HNSW index is dumped again at close.** A graph reloaded from its dump could not be
  dumped over it: every clean close after a reload counted a dump failure and left a full-size
  orphan copy in `hnsw_snapshots/`, one more per restart. Dumps are now written to a staging
  directory, fsynced and renamed into place under a name derived from a stable index id (two
  index names that differed only in punctuation used to share one dump), the sidecar and its
  validity marker are written in one batch, and the previous dump is removed afterwards. An index
  that has not changed since its dump is not dumped again. At open, dump files no sidecar
  references are deleted.
- **Exact-match vector queries find their row.** An HNSW search over at most 8192 vectors and
  at most 2M vector components (points x dimension; e.g. ~1300 vectors at 1536 dimensions) is
  now an exact scan, immune to rows the graph left unreachable (the library back-links a point
  only on its own top layer). Larger indexes build their graph with fuller neighbour lists, a
  sequential first insert and a shuffled batch order.
- **Inner-product (`vector_ip_ops`) indexes accept any vectors** (sprinter 17d901194e59). The
  library's dot-product distance asserted `1 - dot >= 0`, so any pair of vectors with a dot
  product above 1 panicked the insert or search. The index now orders rows exactly as `<#>`
  does and reports `<#>`'s value (`-dot`) as the distance — the unfiltered vector search used to
  report `1 - dot`. Inner-product graph dumps written before this release are rebuilt once.
- **The default HNSW dump cache no longer writes plaintext vectors on encrypted stores** to
  `hnsw_snapshots/`: no graph dump is
  written, and every HNSW index is rebuilt from its sealed rows at every open — open time grows
  with index size, and each rebuild is logged with its duration. Dumps left by an unencrypted
  run are deleted at the first encrypted open; deleting does not erase their bytes from free
  disk blocks.
- **`m` / `ef_construction` are range-checked** in `CREATE INDEX … WITH (…)` (2..=255, at least
  1) and in `[vector] hnsw_m` / `hnsw_ef_construction` at config load. Out-of-range values that
  an older binary stored are clamped into range at open, with a WARN, rather than refused, so
  neither a primary's index nor a physical standby's hydration fails over them.
- Every HNSW index rebuilt at open, or built by a physical standby's hydration, is logged at
  INFO with its row count and duration.
- Dropping a trigger's handle clone no longer flushes row counters and checkpoints every index
  mid-statement; only the last owner of a database does.
### Added — rewind a former primary in place; `SWITCHOVER TO` (sprinter 1c8963417a35, bbba90ddfc61)

- **Rewind instead of a full copy** (`recover --from-primary` on a former
  primary's directory). A fenced or superseded primary of the same dataset
  history, against the primary promoted over it, is converted in place into a
  physical stage (one synced write of the node-local family: an unknown cursor,
  the fast-forward record, a rewind record keeping its epoch, last sequence and
  fence record; then its primary-only files removed: `NANO-PRIMARY-HISTORY.json`,
  `NANO-FENCED.json`, RocksDB's `archive/`, `hnsw_snapshots/`, an empty
  `lockfree_wal/`, temporaries and its own leftover export checkpoints) and
  fast-forwarded: only the leaves that differ travel. The decision (the leaf
  plan and the digest pass) is made before anything changes, so a divergence
  above `--full-copy-threshold` or an entry nobody accounts for (a directory, a
  symbolic link, a hard link from outside) falls through to the full copy with
  nothing changed. A user's regular files beside the store (`heliosdb-nano.toml`,
  `server.key`) are kept where they are: a physical standby's stage now keeps
  such files too and leaves them out of its census (it used to refuse them). A rewind killed part-way is finished by re-running the
  command; every `start` refuses the directory until then. Writes the old
  primary committed after the promotion point (only when it was not fenced) are
  replaced and said at WARNING. Refused, nothing changed: another history, a
  source at the directory's own epoch (`--full --replace` rebuilds it), or a
  lower one. Before: a fenced primary's directory was always rebuilt by a full
  copy with `--replace`.
- **`SWITCHOVER TO '<standby>'`** and **`SWITCHOVER CHECK TO '<standby>'`**
  on the primary's PostgreSQL port (they were refused), for a superuser session
  (42501 otherwise). CHECK answers every check, one row each, and changes
  nothing on either node — including whether the directory could be rewound in
  place (the rewind's census, read-only) and one row per OTHER standby of the
  primary, which needs `recover --from-primary` against the new primary
  afterwards. The primary asks the standby over its live replication session
  to promote online (fencing the primary; never unfenced), waits for it to
  serve as the primary of the next epoch, then demotes itself in-process:
  sessions off the store (FATAL 57P01), replication source and archiver
  stopped, the HTTP surface restarted health-only (every HTTP connection closed
  with it), the store rewound against the new primary and reopened as its
  physical standby. The switchover runs on its own task (a cancelled caller
  abandons nothing); a request the standby took whose answer was lost is never
  reported "nothing was changed" — the wait for the fence settles it. A
  failure after the fence leaves the old primary fenced and serving reads (its
  store reopened fenced when the rewind changed nothing), naming the commands
  that finish the demotion; never two writable primaries. The embedded API
  still refuses the statement (the server session answers it).
- **Replication protocol:** frame kinds `PromoteRequest` (30; 49 bytes,
  carrying the bound its answer must come within) and `PromoteAnswer` (31,
  carrying the promotion's identity — a switchover accepts only that
  promotion's fence) and
  the Hello capability `CAP_PROMOTE` (`1 << 4`), offered by a standby that can
  promote online. A request takes the place of a poll's start; a peer that does
  not offer the capability is never sent one. `NPHYS004` is unchanged (a mixed
  pair simply cannot switch over).
- **`<data dir>.role.toml`** (mode 0600): the role a switchover gave a node
  (and, for a standby, the primary and the TLS it follows over), written
  beside its data directory and bound to it (history, epoch, store identity).
  `start` applies it over the configuration file (said at WARN) — only to that
  directory, and never against the command line: a missing, empty or rebuilt
  directory, a contradicting `--replication-role` / `--primary-host`, or an
  unreadable file refuses the start (exit 2), naming it — so a supervisor
  whose command line passes `--replication-role` must move the role into the
  configuration file (or drop the flag) once a switchover changed it.
  `promote`, `pg_promote` and `recover` rewrite one they find, and `recover`
  follows the TLS it records. The record sits beside the directory the data
  path resolves to (symbolic links followed). A shutdown signal during a
  demotion waits for it (at most 300 s; cut short at ERROR, exit non-zero).
- **Every `recover` a switchover or a fence prints** carries `--replace --then
  stop` and is followed by the `start` to run: it finishes the job whatever the
  plan picks (a full copy moves the old directory to `<data dir>.replaced-<UTC>`,
  never deleted) and leaves no server in the operator's shell.

### Fixed — `recover` and `promote` lost their token and TLS flags when they went on to `start`

`recover --then primary` (the default with `--primary-host`) and `promote --then
start` built `start`'s command line from the data directory, the role, the
primary, `--config` and the arguments after `--` only. So `recover --from-primary
--replication-token-file T` did its work and then refused to follow ("a physical
standby requires --replication-token-file") unless a configuration file named the
token, and `promote --then start --replication-token-file T` started a primary
with no replication port. The replication token file, transfer limits, standby TLS
flags and `--allow-insecure-replication-remote` are now handed on, unless the
arguments after `--` set them.

### Fixed — a long statement no longer stalls the server (sprinter ccebc95977f1)

A statement executed synchronously on the async worker that had just been driving the
network: for the whole statement no other worker polled the I/O driver, so new
PostgreSQL connections were not accepted, other sessions were not served, timers did not
fire and the physical replication source sent nothing (standbys flapped `reconnecting`
past 30 s; `SELECT pg_promote(…)` on a standby waited for a running query). The server
now hands its worker off for every executed statement (`block_in_place`); primary-key
point reads and result-cache hits stay on the worker. Cost: about one 10 µs handoff per
other executed statement — measured on a 32-CPU host with local clients, short
range scans lose 6 % of throughput at 1 client and up to 28 % at 32 clients, point reads
nothing. `HELIOSDB_NANO_STATEMENT_OFFLOAD=off` restores the previous behaviour. The
embedded library is unchanged unless it opts in.

A primary-key `UPDATE` or `DELETE` of one row in autocommit also stays on the worker, prepared
(extended protocol) or sent as text (simple protocol), once its fast path has cached the
statement's shape: it is a bounded write, as a point read is a bounded read. Whatever in it can
wait leaves the worker by itself — a table or row lock, the wait for a synchronous standby, the
fsync of a durable commit, a write RocksDB would stall (it is tried without waiting first, and
made again off the worker when RocksDB says it would wait), and the snapshot GC pass a
registration can trigger. A statement the fast path declines, one inside a transaction (several
statements in one simple query included), and any statement while another session has a
transaction open take the handoff as before. Not covered: memory-only servers, tables with
dictionary or columnar column storage or a vector index, and a store with a live child branch.

Taken alone this is worth +16% / +19% / +29% on a prepared primary-key `UPDATE` at 1 / 16 / 64
clients, and it brings the 64-client p99 from 13.6 ms to 2.4 ms; the measurements of the release
as a whole are under "Performance — primary-key writes over the wire" below.

### Changed — a commit publishes its snapshot with one insert; snapshot GC no longer stops writers

Every committed row write registers a time-travel snapshot in memory. That took three global write
locks (the snapshots, and two maps from transaction id and SCN to snapshot) and a fourth
acquisition to count them, and once per thousand commits the writer that crossed the limit ran a
GC pass that held the first lock for about half a millisecond — measured — while every other
writer queued at its own publication.

- The registry is one ordered map behind one lock, and a publication is one insert.
- The two id maps are gone. Their only readers were `AS OF TRANSACTION` and `AS OF SCN`, which now
  walk the registry newest-first, as `AS OF TIMESTAMP` always has; it holds at most
  `max_snapshots` and its slack (2,000 by default), and older snapshots are found through their
  records as before. A GC pass no longer has id maps to bring back in line with what it removed.
- One GC pass runs at a time, a writer that finds one running does not wait for it, and the pass
  takes the registry's lock for 64 entries at a time and for none of its store work.

No behaviour changes: a snapshot is published before its statement returns, the retention rules
and what `pg_snapshots`, `pg_transaction_map` and `pg_scn_map` list are the same, and the
eviction watermarks still move before an entry leaves memory.

On the same build with and without this change (prepared `UPDATE`, median of 6 alternating
rounds): 16 clients 65,367 → 69,542 ops/s (+6%), p99 0.79 → 0.50 ms; 32 clients +2%, p95 0.80 →
0.64 ms; 64 clients +1%, p95 1.50 → 1.34 ms. **The far tail above the worker count got slower**:
p99.9 at 32 clients 5.7 → 7.4 ms and p99 at 64 clients 2.0 → 3.2 ms on a 32-CPU host that also
ran the clients (4.9–5.7 ms in the three-server runs below, against 12.9–16.0 ms before this
release's performance work). The pause this removes was also spacing out writers when there are
twice as many of them as worker threads; if that regime matters more to you than the median and
p99 at moderate concurrency, this one commit can be reverted on its own.

### Performance — three regressions against 4.41.1 found by the pgbench and pg35 gates

Each was measured as an A/B against 4.41.1 on the release candidate, then fixed. The release build
was measured again after the fixes; all its numbers, and what is still slower than 4.41.1, are in
`docs/benchmarks/RELEASE_4_42_0.md`.

- **A point read through a secondary index stays on the async worker.** This release moves every
  statement off the worker that serves its connection, so that a long statement cannot stall the
  server, and exempted only a primary-key point read. A read through any other index paid the
  handoff on every execution: pgbench's indexed point read (a table with an index and no primary
  key) ran at 0.43–0.72 of 4.41.1 and stopped scaling at about 90,000 tps. A point read
  `WHERE column = value` through a single-column index now stays on the worker too, while the
  index entry it fetches names at most eight rows; a value with more rows under it leaves the
  worker as before. Same servers before and after (pgbench, perf profile, 6 s per cell): simple
  protocol 8,714 → 11,848 / 85,585 → 122,016 / 90,270 → 156,756 tps at 1 / 16 / 64 clients;
  prepared 8,513 → 13,113 / 81,768 → 123,223 / 89,499 → 161,989. Release build against 4.41.1 in
  the pgbench gate: 0.91–0.98 as text, 0.90–0.92 extended and 0.85–0.88 prepared, where it was
  0.49–0.71, 0.66–0.77 and 0.43–0.67. The rest of the gap is not traced.
- **`UPDATE … SET col = (SELECT …)` reads through an index again.** The subquery now runs in the
  statement's own transaction, so that it sees the rows the statement has already written. That
  transaction was treated like an explicit one, whose reads come from its snapshot, and every such
  subquery became a full scan: pg35's `UPDATE+subquery` took 4.72 ms against 139 µs in 4.41.1
  (34x). An autocommit statement's transaction took its snapshot when the statement began, so a
  table the statement has not written is read through its indexes; a table it has written still
  comes from the write set. Embedded probe of the pg35 statement: 5,087 → 197 µs (4.41.1: 150 µs);
  release build in pg35: 191 µs against 138 µs (1.38x, from 34x). The same rule serves the `SELECT`
  of an `INSERT … SELECT`: pg35's statement reads ten rows of another table by primary-key range
  and takes 196 µs, against 1.16 ms before this fix and 1.41 ms in 4.41.1.
  Also fixed here: an aggregate over a correlated filter in `SET`
  (`SET total = (SELECT COUNT(*) FROM items WHERE items.order_id = orders.order_id)`) was refused
  with "column not found", in 4.41 as well, because the outer reference was not bound below the
  aggregate.
- **`DROP TABLE` no longer steps over the deleted keys of earlier drops.** Its walks of the record
  families it clears had no upper bound, and a table usually has no key in most of them, so each
  walk ran on through the tombstones of every table dropped before it: the cost of a DROP grew
  with the number of earlier drops (pg35 `DROP TABLE` 894 µs against 149 µs, `CREATE TABLE`, which
  drops what it creates, 478 against 166 µs). The walks now end where their prefix ends, like the
  history walks already did. Embedded probe: `DROP TABLE` 977 → 361 µs, `CREATE TABLE` + `DROP`
  560 → 385 µs; release build in pg35: `DROP TABLE` 359 µs against 150 µs (2.4x, from 6.0x) and
  `CREATE TABLE` 344 against 158 µs (2.2x). What remained was the dependency discovery this
  release added to `DROP TABLE`; see the next section.

### Performance — a second pass over what 4.42.0 added to a statement

The pg35 categories still slower than 4.41.1 after the three fixes above were profiled on both
releases with an in-process sampler (about 1,000 samples a second, 8 s per statement shape, the
pg35 schema and data, in memory), then each change below was measured the same way, against
4.42.0 in the same run. Those numbers are per statement in a long run, where every cost that grows
with history shows.

In pg35 itself (release builds, 300 statements per category, 2 rounds, one run of all three:
4.41.1 / 4.42.0 before this pass / 4.42.0 now) 13 categories got 13% or more faster and none
slower, among them `Transaction ctl` 50.1 / 64.4 / 36.3 µs, `UPSERT` 62.4 / 100.2 / 61.2,
`DROP TABLE` 153.9 / 352.0 / 234.9, `CREATE TABLE` 168.2 / 355.5 / 255.6, `CREATE INDEX`
316.4 / 480.6 / 325.3 and `SET/SHOW/RESET` 2.4 / 2.9 / 2.4. That run was made before the third
pass below; the table in `docs/benchmarks/RELEASE_4_42_0.md` is the later run of the release.

- **A transaction's own maps have four shards, not four per CPU** (19db35dd). dashmap gives a map
  four shards per CPU unless told otherwise, 128 on 32 CPUs. A transaction's write set, the
  set of tables it wrote and its write-census sets hold a few keys, yet a commit counted, walked
  and cleared every shard of them several times, and every transaction (each autocommit
  statement's included) allocated all of them as it began: about 21 µs per DDL or DML statement.
  `BEGIN … SAVEPOINT … ROLLBACK TO … COMMIT` 85.8 → 55.5 µs (4.41.1: 55.8), `UPSERT` 129 → 86 µs
  (79), multi-row `INSERT` 311 → 250 µs (203).
- **The stored values of columns added later are found without walking past their prefix**
  (e94870fb). Before a table scan, 4.42.0 loads the values of columns added after the rows were
  written (spec R5.2). The seek had no upper bound, and a table with no such values (most tables)
  stepped over every deleted catalog key after its prefix, a cost that grew with every DDL:
  `CREATE INDEX` + `DROP INDEX` 995 → 462 µs (4.41.1: 414).
- **`DROP TABLE` reads the constraint records it depends on by name while none has changed**
  (88541c08). The write gate counts every write of a constraint record; while none has been
  written since a walk listed the tables that name a foreign key, a DROP reads those records and its
  targets' by name instead of walking every record (and the deleted keys of every table dropped
  before it), and a statement that already holds every table the discovery named no longer makes
  a third one. The records read are still the stored ones. `DROP TABLE` 1,101 → 685 µs (4.41.1:
  644), `CREATE TABLE` + `DROP` 1,494 → 926 µs (804).
- **The branch gate parses a setting statement only when it names a branch** (6c0e3c75): every
  `SET`, `SHOW` and `RESET` was parsed twice. The three statements 3.53 → 2.89 µs (4.41.1: 2.17).
- **The in-memory engine pins its L0 index and filter blocks** (a27640ef), as the disk-backed engine
  does. An `UPDATE` or `DELETE` of one row opens an iterator to check the row's newest version, and
  once an in-memory store had flushed, each iterator read and decompressed the index blocks of
  every L0 file again: one-row `INSERT` + `DELETE` 55.9 → 45.8 µs.
- **A memory-only snapshot pass writes its records outside the registry lock** (6c554c1e), as
  `gc_old_snapshots` was documented to, so writers publishing their snapshots meanwhile do not
  wait for its store work. Running the pass on a thread of its own was measured and not kept: its
  inserts contend with the committing thread's in the same memtable, and a single writer got
  slower.

What this pass did not change, and why:

- **One-row writes record history.** A one-row `UPDATE` or `DELETE` writes the row, its version and
  its version-index event, and checks the row's newest version first (an iterator); on disk it also
  writes the snapshot record and its three index keys: seven keys where 4.41.1 wrote one. Embedded
  on disk, a prepared one-row `UPDATE` takes 33 µs against 11 µs in 4.41.1 (the RocksDB write 14.5
  against 6.3 µs, the newest-version check 5.2 µs, the snapshot record 2.1 µs); over the wire, a
  server's connections wait for RocksDB's write group, and at 64 clients 4.42.0 makes about half
  the commits per second 4.41.1 makes. That is the price of `AS OF` being right after a fast-path
  write; a store that does not use `AS OF`, `VERSIONS BETWEEN` or branches from the past can set
  `[storage] time_travel_enabled = false`.
- **An in-memory store pays for the history it keeps beyond its newest snapshots.** Past 2,000
  snapshots in memory, the commit that crosses the limit writes the records of the oldest 1,000
  (four keys each) so `AS OF` still reaches them: about 5 ms once per 1,000 commits, 5 µs per
  commit on average.
- `TRUNCATE` and `REFRESH MATERIALIZED VIEW` cost more the more often they ran, because their
  scans step over the rows deleted by the earlier runs; 4.41.1 does the same.

### Performance — a third pass: joins under a filter, and a baseline of best times

The run of the release (`docs/benchmarks/RELEASE_4_42_0.md`; pg35 numbers below are 4.41.1 /
4.42.0 before the passes / 4.42.0, µs per statement, median of 2 rounds):

- **A filter pushed below a join is estimated from its index, so a join chain keeps its index
  lookups** (6b4a663e). The optimizer pushes a single-table `WHERE` term below the joins, where it
  is a filter over a plain scan. The estimate that chooses between an index nested loop and a hash
  join knew only the fused filtered scan of single-table queries: `WHERE pk = 42` under a join was
  taken for a third of the table, and a left-deep chain of three or more joins got no estimate at
  all for its inner joins, so every join above scanned its whole right-hand table and built a hash
  table. The filter is now estimated from the index its equality names, by counting the rows the
  index holds under that value (a literal or a bound parameter of the column's own type; the
  fewest of an `AND` chain's terms). The estimate chooses the join strategy only.
  pg35 `4-table JOIN` 641 / 858 / 58.7 µs, against PostgreSQL 18.4's 522 µs: it was the one category
  slower than PostgreSQL, in 4.41.1 too, and **4.42.0 is now faster than PostgreSQL 18.4 in all 35
  categories**. `tests/join_pushed_filter_estimate.rs` checks 17 join shapes for the same answer
  with the index nested loop available and switched off.
- **The result-cache eligibility check reads the statement once, not once per marker** (1e20624b).
  Before running a statement that is not answered from a cache, the engine looks in its text for
  anything that makes its result unfit for the result cache (`nextval`, `now(`, the advisory-lock
  and replication probes: 27 markers), and it walked the whole text once per marker: 6.5 µs for a
  130-byte join statement. One pass now, same markers. pg35 `INNER JOIN` 28.9 / 29.6 / 23.6,
  `LEFT JOIN` 20.6 / 22.6 / 17.6, `UPDATE+subquery` 124 / 200 / 155.
- **Not explained:** `IN subquery` measured 6.1 µs against 5.0 for the build before the passes
  in this run, and 6.0 against 6.1 in the run before it. The category has two modes about 1 µs apart
  across runs of every build measured; the release build was in the slower one in all of its
  eight rounds. It is listed as slower below.

**The pg35 baseline.** `benches/public/pg35_baseline.json` holds, for each of the 35 categories,
the best time per statement a release has reached under the strict harness and the release that
reached it. A release that reaches a new best sets that category's baseline; nothing else moves
it, so a slower release is measured against the best the engine has done.
`benches/public/pg35_baseline.py` adds a release's rounds (`update`), compares a run with the
baseline (`check`, `--fail-over 1.15` to gate on it) and prints it (`table`). Best of eight rounds
of each release (4.41.1's harness binary is the same file in all four release-benchmark runs;
4.42.0's was run six more rounds):

- **4.42.0 sets a new baseline in 9 categories:** ALTER TABLE (863 µs → 252 µs), INSERT..SELECT
  (1.27 ms → 162 µs), UPSERT (61.0 µs → 60.1 µs), INNER JOIN (22.8 µs → 22.0 µs), LEFT JOIN (17.2 µs
  → 16.7 µs), 4-table JOIN (570 µs → 56.1 µs), Window funcs (19.2 µs → 18.4 µs), LIKE/BETWEEN/IN
  (9.99 µs → 9.82 µs), Transaction ctl (47.0 µs → 35.4 µs).
- **The baseline stays with 4.41.1 in 26:** 4.42.0 is within 15% of it in 13 and more than 15%
  slower in 13: INSERT single 3.81×, UPDATE point 3.76×, DELETE point 2.94×, CREATE TABLE 1.58×,
  DROP TABLE 1.49×, SET/SHOW/RESET 1.40×, TRUNCATE 1.40×, REFRESH MATVIEW 1.36×, Prepared stmts
  1.28×, IN subquery 1.27×, INSERT multi-row 1.25×, DISTINCT 1.22×, UPDATE+subquery 1.19×. The first
  three are the one-row writes that record history (see below); the rest carry the work every
  statement now does to be atomic.
- With two rounds, a 15% line is not settled everywhere: the report names the categories whose
  class depends on which rounds are paired. Best times are compared for that reason.

`docs/release-notes/v4.42.0.md` is this release as one page (what is new, what breaks, how to
upgrade, the benchmark summary, a FAQ), with `v4.42.0.jsonld` as schema.org data and
`v4.42.0.files.json` listing what to publish and what to link.

### Performance — primary-key writes over the wire, against 4.41.1

4.42.0 is slower than 4.41.1 on single-row primary-key writes, and most of that is deliberate:
since this release a fast-path `UPDATE` or `DELETE` records the row's history and its snapshot in
the same write group (seven keys on disk where 4.41.1 wrote one), so `AS OF` is correct after it.
Checked on both releases: after a fast-path `DELETE`, a query `AS OF` a moment before it does not find the
row in 4.41.1 and finds it in 4.42.0; after an `UPDATE` both return the old value.

The release build measures the same over 1 to 64 clients
(`docs/benchmarks/RELEASE_4_42_0.md`, 4 alternating rounds of 20 s): prepared
0.74 / 0.59 / 0.65 / 0.68 / 0.62 / 0.47 / 0.45 of 4.41.1 at 1 / 2 / 4 / 8 / 16 / 32 / 64 clients, as
text 0.62 / 0.54 / 0.58 / 0.65 / 0.59 / 0.50 / 0.46. The table below is the earlier measurement that
shows what the two performance changes above bought.

`benches/public/wire_pk_ab.sh` with `examples/wire_pk_bench.rs` (a `tokio-postgres` client; no
`psql`, `pgbench` or Docker needed), 32 CPUs, clients on the same host, 64,000 rows,
each client on its own rows, perf profile, median of 4 alternating rounds of 15 s. "Before" is
this release without the two performance changes above. Ops/s:

| statement | clients | 4.41.1 | before | 4.42.0 | 4.42.0 / 4.41.1 | p99 before | p99 4.42.0 |
|---|---:|---:|---:|---:|---:|---:|---:|
| prepared `UPDATE … WHERE id = $2` | 1 | 12,633 | 7,986 | 9,191 | 0.73 | 0.16 ms | 0.13 ms |
| | 16 | 105,808 | 55,080 | 67,982 | 0.64 | 0.82 ms | 0.52 ms |
| | 64 | 140,633 | 54,209 | 73,158 | 0.52 | 14.4 ms | 5.3 ms |
| text `UPDATE … WHERE id = 7` | 1 | 12,438 | 8,052 | 9,154 | 0.74 | 0.15 ms | 0.14 ms |
| | 16 | 107,181 | 56,621 | 68,243 | 0.64 | 0.81 ms | 0.54 ms |
| | 64 | 143,561 | 56,022 | 73,759 | 0.51 | 12.3 ms | 4.3 ms |

- **With `[storage] time_travel_enabled = false`** 4.42.0 writes what 4.41.1 wrote. The release
  build, started with a configuration file holding only that setting, measures 0.90 / 0.96 / 0.95 of
  4.41.1 prepared and 0.91 / 0.96 / 0.94 as text at 1 / 16 / 64 clients (12,280 / 102,924 / 134,791
  ops/s prepared, 2 rounds). A store that does not use `AS OF`, branches from the past or
  `VERSIONS BETWEEN` can run that way.
- **Not improved in this release:** a prepared primary-key `SELECT` at 16 clients measures 0.92 of
  4.41.1 (111,985 against 121,336 ops/s), and a `DELETE` followed by the `INSERT` of the same row
  0.42 (17,531 against 41,390 pairs/s): both statements of that pair record history now.
- 4.41.1's p99 at 16 and 64 clients was 0.30 ms and 1.07 ms.

To reproduce, build two servers and run
`benches/public/wire_pk_ab.sh out old=/path/to/old/heliosdb-nano new=/path/to/new/heliosdb-nano`;
the script's header lists its settings.

### Changed — BREAKING: a branch is a fork, selected per session (sprinter 6bc4a4040eb7, specs B1–B4)

- **The active branch is session state.** `USE BRANCH b` used to move every connection of the
  database; it now moves its own session only. A session also selects a branch with
  `SET heliosdb.branch = 'b'`, with `dbname=<db>@<branch>` or `options=-c heliosdb.branch=b` at
  PostgreSQL startup, and through the REST `/v1/branches/:name/…` routes. A session bound to a
  branch that was dropped or merged is refused `3D000` until it selects another; switching branches
  inside a transaction is refused `25001`.
- **Writes and constraints stay on the branch.** Every write path changes the branch only, explicit
  transactions work on a branch, and `PRIMARY KEY`, `UNIQUE` and `FOREIGN KEY` hold over what the
  branch sees. What cannot stay on a branch is refused `0A000` instead of writing main (lock-free
  ingestion, direct bulk load, `CREATE` / `REFRESH MATERIALIZED VIEW`).
- **A branch has its own catalog** for `CREATE TABLE`, `CREATE TABLE AS`, `DROP TABLE` and
  `ALTER TABLE … ADD COLUMN`; other schema statements on a branch are refused `0A000` before they
  change anything. Views, materialized views, functions, procedures and sequences are shared by all
  branches, and a branch session cannot change them.
- **A branch sees its parent as it was at its fork point.** The parent's later writes, deletes,
  schema changes, truncates and version GC no longer show through: the parent copies a row's
  earlier image to each live child the first time it writes that row. A schema statement on the
  parent is wholly before or wholly after a fork (it waits up to 30 s, then `55006`).
- **`MERGE BRANCH` carries schema changes, lands through the target's ordinary commit and finishes
  after a crash.** A merge that failed part-way stays pending: running it again, or the next
  writable open, finishes it, and `MERGE BRANCH x ABORT` abandons it and lists what may be partial.
  It is still last-writer-wins with no conflict detection for rows both sides changed. It refuses,
  leaving the source active, with `55000` (the target changed a table's definition the branch
  depends on), `23505` (a merged row's key is held by another row), `55006` (an open transaction has
  staged writes on its tables) or `54000` (a table's changed rows do not fit one write).
- **Upgrade note:** a branch created by an earlier release has no recorded fork point. It reads what
  its parent held when 4.42.0 first opened the store, and `MERGE BRANCH` refuses it (`55000`) for
  any table whose rows it changed. Recreate such a branch to merge it.
- **Removed from the Rust API** (unused since `MERGE` moved into the engine):
  `BranchManager::merge_branch`, `run_gc`, `with_gc_config`, `gc_eligible_branches`,
  `pending_gc_count`, `gc_config`, `BranchGcConfig`, `BranchGcMode`.
- MCP gained `heliosdb_branch_drop`; the branch tools are scoped to their call.

The full rules, with every refusal, are in the `heliosdb-nano-branches` skill and in
`docs/plans/specs/B1_session_branch.md` to `B4`.

### Added — writers wait for schema statements and merges (sprinter 925803b35113, spec R5.1)

Every writer holds its table's lock, shared, from its statement's first read to its commit; a
schema statement that reads or rewrites the table, and `MERGE BRANCH` on its tables, hold it
exclusive. A writer beside a schema change or a merge therefore waits instead of failing or
writing rows of the old definition. A wait is bounded by `[session] lock_timeout_ms` (default
30 s, then `55P03`) and by the session's `SET lock_timeout`, and ends at `statement_timeout` or a
PostgreSQL `CancelRequest` (`57014`, nothing run). MySQL's `lock_wait_timeout` maps to the same
timeout.

### Changed — `ADD COLUMN` with a stable default rewrites no row (spec R5.2)

`ALTER TABLE … ADD COLUMN … DEFAULT <stable expression>` evaluates the default once and stores it
with the schema (as PostgreSQL's `attmissingval`), in one write group at any table size. A
volatile default still rewrites every row, in one write group up to
`[storage] max_atomic_rewrite_bytes` (default 256 MiB, refused `54000` above it). `NOT NULL` with
no usable default on a table that has rows is refused `23502` before any write.

A prepared statement that was described, and whose result columns changed since, is refused at
Execute with `0A000` "cached plan must not change result type" and nothing run, so drivers that
handle that error (asyncpg, pgjdbc) prepare it again.

### Fixed — query results and the extended protocol

- An aggregate's `FILTER (WHERE …)` was dropped on every route: `sum(v) FILTER (WHERE id <= 1)`
  returned the unfiltered sum.
- Two window calls with the same output name (`count(*) OVER (ORDER BY id)`, `count(*) OVER ()`)
  both returned the first one's values.
- `random()` returned values around 1e8; it returns a value in `[0, 1)`, new for every row.
- `INSERT … SELECT` and `CREATE TABLE … AS` with bound parameters failed on every
  extended-protocol driver ("Parameter $1 not provided").
- `ON CONFLICT DO UPDATE` on the text route started from the row's last version instead of the
  row: it lost a value after `ADD COLUMN`, shifted columns after `DROP COLUMN`, and undid a
  preceding fast `UPDATE`.
- A PostgreSQL `CancelRequest` was not routed to the statement it named; it is now, including a
  TLS-first one that arrives while the server is at its connection limit.
- `COPY` reported every failure as `XX000`.

### Changed — BREAKING: one replication connection, physical standbys only

A standby is a read-only **physical replica** of its primary
(`docs/guides/physical-standby.md`), and it now follows its primary over ONE
connection. There is no compatibility with 4.41.x replication: upgrade the
primary and its standbys together, and rebuild each 4.41.x standby once by
starting it on a new, empty data directory. Its old directory is refused with a
message that says so; keep it until the new standby is verified. Data can also
be moved over the PostgreSQL wire. This supersedes the two logical-standby
entries under "Replication" below: the logical standby, its native reader and
its history window are removed (the retention setting remains for the primary's logical history, default 0;
it is not used as automatic startup redo).

- **One replication connection, protocol `NPHYS004`.** The bootstrap copy, the
  physical WAL and the control plane (identity, dataset history, epoch,
  heartbeats, acknowledgements) share one connection per standby, so they can no
  longer disagree. `[replication] replication_port` (`--replication-port`,
  default 5433) is the single replication port, and a standby's
  `--primary-host` names it; a standby pointed at a PostgreSQL or HTTP port is
  told so. `NPHYS001`, `NPHYS002` and `NPHYS003` peers are
  refused with a typed `Version` refusal naming both versions, and a 4.41.x
  native peer is told to upgrade. Without TLS the
  replication port stays on loopback whatever `--listen` opens (see "Added —
  TLS replication and resumable snapshot" for remote standbys).
- **Removed: the separate physical endpoint.** `--physical-replication-listen`,
  `[replication.physical] listen` and its derived default (the replication port
  + 7) are gone; the replication port is the one port.
- **Removed: the native v3 replication listener and channel** (protocol v3 on
  the replication port) and the standby's native client.
- **Removed: the logical standby** — the WAL applicator and its forwarder, the
  primary's logical WAL as a standby's catch-up source, the `replication_wal/`
  segment store, and the "full resync required" handshake refusal, which typed
  refusal codes replace.
- **Removed: transparent write forwarding** from standbys and its
  `HELIOSDB_PRIMARY_PG_PORT` environment variable. A standby refuses writes with
  SQLSTATE 25006; connect to the primary to write.
- **Removed: the observer role**, `--observer-hosts` and
  `[replication] observer_hosts`. `--replication-role observer` is an error
  naming the removal; an `observer_hosts` key is an unknown key.
- **Removed: the failover watcher and the split-brain protector**, which only
  spoke the native v3 channel and were never wired to a safe promotion. Fencing
  is provided by the physical promotion and switchover paths described above.
- **`[replication] logical_wal_retention_entries`** retains only the primary's logical
  history below its checkpoint, default **0** (was 100000). No standby reads that log,
  and local startup does not redo it.

### Added — the replication connection's control plane and synchronous replication
- **Control frames** on `NPHYS004`: `Hello` / `HelloOk` (node id, role, dataset
  history, epoch, durable cursor, capabilities, PostgreSQL port, sync mode;
  the primary answers with its history, epoch and barrier), `Refuse`,
  `Heartbeat` (the standby's applied and durable sequence: THE acknowledgement,
  sent every 5 s when idle and after every durable advance, coalesced to one per
  50 ms), `HeartbeatAck`, and `Fence` for the physical promotion protocol. A wrong token is `Refuse { AuthFailed }`; `NPHYS001`'s kind 13 is
  retired.
- **Typed refusal codes mapped to the standby's posture.** `HistoryMismatch`,
  `Gap`, `WalPruned`, `EpochStale` and `Version` put the standby in
  `needs_recovery` (it stays up and refuses data reads with SQLSTATE 55000
  naming the reason, or exits with `on_unrecoverable = "exit"`); `AuthFailed` is
  retried, 3 attempts in all, then `needs_recovery`; `TooManySessions`,
  `SourceNotServing` and transport errors mean `reconnecting`, with a backoff
  from 1 s doubling to 5 s. A connection beyond `[replication.physical]
  max_sessions` is answered `TooManySessions` instead of waiting unanswered.
- **A standby registry on the primary**, fed by each standby's `Hello` and
  heartbeats, with applied and durable sequences that only move forward.
- **Synchronous replication on the physical sequence.** A commit reads the
  primary's RocksDB sequence right after its data write and waits until
  `[replication] min_acks` standbys (default 1, 1..=64) acknowledge it:
  `semi-sync` = durable on that many standbys of this dataset, `sync` = applied
  (visible to their readers). Only a serving standby that follows the primary
  counts; a bootstrap copy or an offline `resync` receiver never does. A
  returned semi-sync or sync commit is already readable on the standby.
  `[replication] sync_timeout_ms` (default 10000) bounds the wait, and
  `[replication] sync_timeout_action` decides what follows: `"warn"` (default)
  commits with a WARN and then commits asynchronously until `min_acks` standbys
  acknowledge the sequence that timed out (a primary whose standby is gone pays
  the timeout once, not per commit); `"fail"` reports SQLSTATE 25000
  ("synchronous replication not confirmed") to the PostgreSQL-wire client for a
  commit that IS durable on the primary, like PostgreSQL's cancelled synchronous
  commit — do not retry it blindly. Embedded, MySQL-wire and REST writes only
  log it. A primary that serves no replication port never waits, and warns at
  startup if `sync_mode` asks it to.
- **A primary's `/health` lists its standbys** beside the unchanged replication
  block: node id, address, PostgreSQL port, history, state (`streaming` /
  `bootstrapping`), sync mode, whether it counts for sync, applied and durable
  positions (LSN text and numbers), lag and last seen. `pg_replication_standbys`
  reads the same registry.
- **Accepted replication sockets keep `SO_KEEPALIVE`** (GH#28, which the removed
  native listener had), with the `[server] tcp_keepalives_*` timers and never an
  idle timeout.
- **`scripts/regress/nano-physical-pair.sh`**: `--sync-mode`, `--min-acks`,
  `--sync-timeout-ms`, `--sync-timeout-action` (the primary's settings) and
  `--pause` / `--resume primary|standby` (SIGSTOP / SIGCONT). Its JSON summary
  drops the `"physical"` port key (the `"replication"` port is the one port)
  and adds `"standbys"`, the number of standbys the primary's `/health` lists.

### Added — TLS replication and resumable snapshot
- **Remote standbys over TLS** (spec P2.2) on the one replication port; the
  protocol is unchanged inside the TLS stream, and the token is still required
  in every mode. Primary: `--replication-tls` (`[replication] tls_enabled`) with
  `--replication-tls-cert` / `--replication-tls-key` (`tls_cert_path` /
  `tls_key_path`; default: the PostgreSQL `--tls-cert` / `--tls-key` pair, or
  `[server] tls_cert_path` / `tls_key_path` with `[server] tls_enabled`; with
  neither the start is refused naming the keys), `--replication-tls-ca`
  (`tls_ca_path`: mutual TLS, every standby presents a client certificate from
  that CA) and `--replication-tls-post-quantum[=BOOL]` (`tls_post_quantum`,
  default: follows `--tls-post-quantum`). Standby: `--primary-tls[=BOOL]`
  (`primary_tls`, default on for a non-loopback `--primary-host`),
  `--primary-ca` (`primary_tls_ca_path`, default the system trust store),
  `--primary-server-name` (`primary_tls_server_name`, default the host of
  `--primary-host`; an IP is verified as an IP subject alternative name),
  `--primary-client-cert` / `--primary-client-key`
  (`primary_tls_client_cert_path` / `primary_tls_client_key_path`) and
  `--primary-tls-insecure-skip-verify` (`primary_tls_insecure_skip_verify`,
  honoured only with `allow_insecure_remote`, warned). The certificate files
  are loaded at start, so a bad one refuses the start; a standby reads its CA
  and client certificate again at every connection attempt (rotation without a
  restart). Every flag is forwarded through the daemon re-exec, and `resync`
  takes the standby flags too.
- **The listener rule replaces loopback-only.** A plaintext replication port
  binds on loopback; it binds `--listen`'s non-loopback address only with
  `--replication-tls` or `--allow-insecure-replication-remote`, and then
  accepts peers from any address (the per-peer loopback filter is gone). A
  standby reaches a non-loopback primary over TLS, or in plaintext only with
  `--allow-insecure-replication-remote`. `--allow-insecure-replication-remote`
  (`[replication] allow_insecure_remote`) now does what it says, and prints an
  `INSECURE DEVELOPMENT OVERRIDE` warning once.
- **A TLS failure is a transport failure.** A wrong CA, an untrusted or
  misnamed certificate, or a refused client certificate leave a standby
  `connecting` / `reconnecting` with backoff and the reason `tls: …` — never
  `needs_recovery`. The primary logs every failed handshake with its peer and
  counts it.
- **`tls`, `reason`, `progress` in the replication block.** `/health`, `/ready`
  and `heliosdb_standby_status` add three fields after the eleven frozen ones
  (unchanged names and types, for HeliosDB Proxy): `tls` (the session is on
  TLS, on both roles; capability bit `CAP_TLS` in `Hello` / `HelloOk`),
  `reason` (a `needs_recovery` reason, or the last connection failure while
  connecting) and `progress` (a downloading standby's `held/total bytes`).
- **A resumable bootstrap copy.** A download stages into one sibling of the
  data directory, `.nano-resync-<hash>`, and records its fsynced progress in
  `NANO-PHYSICAL-PARTIAL.json` (after every completed file, and every 8 MiB
  inside one). A transport error during the download reconnects and continues
  instead of failing it; a restarted standby (or `resync`) resumes the same
  snapshot, adopting the staging directory only through a verified record
  (same snapshot and manifest digest, strict file census, complete files
  re-hashed, the file in progress cut back to its recorded length). Anything
  else deletes the staging directory — only one that carries this receiver's
  marker — and starts over, saying why. The record is removed before the copy
  is verified and installed, so an installed standby carries no extra file.
- **Export leases.** The primary keeps a bootstrap copy's checkpoint export for
  `[replication] snapshot_export_lease_secs` (`--snapshot-export-lease-secs`,
  default 3600, 0..=604800) after its session ends, keyed by snapshot id, and
  at most `snapshot_export_max_leases` (`--snapshot-export-max-leases`, default
  4, oldest dropped first); `Open` may name the snapshot a resumed download
  belongs to. A leased checkpoint hard-links the primary's SST files and pins
  their disk space while it is kept; it is offered again only while the WAL
  after its checkpoint is still retained.
- **`scripts/regress/nano-physical-pair.sh --tls`** generates a throwaway CA
  with `openssl` and runs the pair over TLS (remembered for the state
  directory; the PostgreSQL ports are unchanged); its JSON summary adds
  `"tls"`.

### Added — archived WAL segments and the recovery window (spec P3.1)
Oracle's archived redo for HeliosDB (`docs/guides/physical-standby.md`,
"Archived WAL and the recovery window").
- **Every node with an HA role archives its WAL.** A primary serving its
  replication port seals every write group of its store, and every standby
  every write group it applies, into rotating, self-describing segment files
  `<archive>/<history>/<epoch>/<first>-<last>.hseg` (header, frames, footer,
  SHA-256 over the file; each frame is the replication connection's own batch
  payload, digest included; sealed with the dataset key on an encrypted
  dataset). A standby's frames are byte for byte the primary's for the same
  sequences. A crash leaves at most an open `.hseg.partial`, repaired and sealed
  at the next start with every intact frame. Default directory
  `<data dir>.archive` beside the data directory (owner-only; refused inside it
  or on the physical export directory). Recovering a standby from segments:
  see the P3.2 entry below.
- **The recovery window.** Sealed segments are kept for
  `[replication.archive] recovery_window` (default `"7d"`), bounded by
  `max_bytes` (default `"unlimited"`) and `disk_reserve` (default `"10%"` of
  the filesystem), pruned oldest first. The archive never holds a write back:
  pruning inside the window **shortens** it, with one WARN per episode
  (`recovery window shortened to …`), the `pruned_inside_window_total` counter
  and `shortened = true`. The newest segment and corrupt files are never
  pruned; a segment a connected standby still needs is kept while the window
  covers it.
- **New `[replication.archive]` table**, each key with a `start` flag:
  `enabled` (`--archive[=BOOL]`, default on), `dir` (`--archive-dir`),
  `segment_max_bytes` (`"64MiB"`), `segment_max_secs` (300), `poll_ms` (1000),
  `fsync_bytes` (`"8MiB"`), `recovery_window` (`"7d"`), `max_bytes`
  (`"unlimited"`), `disk_reserve` (`"10%"`), `prune_interval_secs` (60).
- **Views** `heliosdb_archived_wal` (one row per segment file, `available` or
  `corrupt`), `heliosdb_archive_gaps` (the intervals the archive lacks, and
  why) and `heliosdb_recovery_window` (configured and effective window,
  bytes, free space, `shortened`, state `ok | shortened | gap | disabled`).
- **`/health` gains an `archive` object** (`enabled`, `segments`,
  `bytes_retained`, `effective_window_secs`, `shortened`, `gaps`) beside the
  `replication` block, whose frozen fields are unchanged; `/ready` is unchanged.
- **`heliosdb-nano archive list | verify | gaps | prune`**, offline (reads the
  files only, no database lock): `verify` checks headers and footers, `--deep`
  every byte and frame (`--key-file` for an encrypted dataset), exiting 1 on the
  first failing file (`--keep-going` lists all); `prune [--dry-run]` applies
  the policy and is refused while a node archives into the directory.
- **`scripts/regress/nano-physical-pair.sh --status`** adds
  `"archive":{"segments":N,"bytes":N}` from the primary's `/health`.

### Added — recovering a standby from archived WAL (spec P3.2)
The archive is read back (`docs/guides/physical-standby.md`, "Recovering from
archived WAL"; Oracle: FAL, `RECOVER STANDBY DATABASE`, managed recovery from
archived logs, cascaded standbys).
- **Gap fill from the primary's archive.** A standby away longer than the
  primary's RocksDB WAL retention is no longer refused when the primary's WAL
  archive covers the gap: the primary serves the missing write groups from its
  sealed segments of the current history and epoch on the same replication
  connection — ordinary batches, no protocol change — bounded by the poll's
  byte limit and never past the WAL's floor, then from its WAL again
  (re-checked at every poll). `/health`'s `standbys[]` entries gain `"source":
  "archive" | "wal"`; the frozen `replication` block is unchanged. Groups past
  the sealed segments are served once their segment is sealed (the standby is
  told to come back). `WalPruned` is still sent when the archive cannot cover
  the gap either, and its reason now names the first missing range and both
  floors (where the archive and the RocksDB WAL start).
- **`heliosdb-nano recover --data-dir DIR --from-archive SEGDIR…`** advances a
  stopped standby from segments copied into one or more directories (matched
  by history, epoch and interval wherever they are; byte-identical copies count
  once). Every segment of the chain is verified deep before anything is
  applied — a corrupt segment, or one of another dataset among the copies, is
  named and nothing is applied — then every write group goes through the live
  standby's apply path. `--through SEQ`; exit 2 with the missing range when the
  segments stop short; a re-run is a no-op; `--then primary` (default with
  `--primary-host`) goes on to follow the primary as `start` would, arguments
  after `--` passed to `start`. Refused on a running node's directory (naming
  the process), on an empty or absent one ("a standby starts from a snapshot of
  the primary (`start` bootstraps it); segments advance it") and on a
  primary's.
- **Archive-only standbys: `start --replication-role standby --source archive
  --archive-source DIR…`** apply the segments that appear in the directories
  and serve reads, with no replication connection (no token or
  `--primary-host` needed). Posture `recovering` (mode `archive`, progress
  `"<cursor> of <newest>"`), ready while the segment holding the cursor is at
  most `max_standby_lag` old, else `catching_up`; a missing segment is
  `needs_recovery` naming the range and resolves by itself when it appears.
  `heliosdb_standby_status.primary` reads `archive:<dir>`. New `[replication]
  source` (`"primary"` | `"archive"`) and `archive_source` keys.
- **Cascading standbys (opt-in, `[replication.physical] cascade = false` by
  default).** A standby with `cascade = true` serves its store on its own
  `replication_port` like a primary: its WAL with every record of its
  node-local column family stripped and each group re-framed with the
  primary's sequence numbers (byte for byte, digest included, the primary's
  group), its bootstrap copies with the node-local family dropped from the
  copy; what its WAL no longer holds comes from its own archive. Downstream
  standbys see the primary's history, epoch and sequences. Its `/health` says
  `"cascade": true` and lists them. A checkpoint manifest gains an optional
  `store_sequence` (a cascaded export's own RocksDB sequence; absent, and the
  manifest unchanged byte for byte, for a primary's export).

### Added — recovering a standby from the primary (spec P4.1)
Oracle's `RECOVER STANDBY DATABASE FROM SERVICE` (`docs/guides/physical-standby.md`,
"Rebuilding from the primary: `recover --from-primary`").
- **`heliosdb-nano recover --data-dir DIR --from-primary --primary-host
  HOST:PORT`** brings a STOPPED standby back by the cheapest safe route and
  reports which and what it moved: **nothing** when the primary still serves
  its next write group (from its WAL or archive); an **incremental
  fast-forward** when it no longer does; a **full copy** when the directory is
  no replica of the primary's dataset, with `--full`, or when the differing
  leaves hold more than `--full-copy-threshold` (default 50) percent of the
  primary's bytes. An absent or empty directory gets the primary's snapshot,
  as `resync` installs it. `--from-archive` and `--from-primary` are one
  required, exclusive choice; `--through` belongs to `--from-archive`. Token,
  TLS and plaintext flags as `resync`'s; `--then primary|stop` as before.
  Exit codes: 0, 1, 2 (`--from-archive` gap), and **3** when a full copy is
  needed but was not applied.
- **The incremental fast-forward.** The primary serves it from a leased
  checkpoint export at a cut `T` (a re-run within the lease continues the same
  cut; a fast-forward that names no earlier cut is served a leased export of
  the same history that can still be continued from, when there is one,
  instead of a new checkpoint): it digests its default column family in
  leaves of `--leaf-bytes` (default 4 MiB; SHA-256 over the same framing as
  `range_digest`), the
  standby digests its own store against the same boundaries in one scan, and
  only the differing leaves travel, as SST files built on request. The standby
  applies them 64 at a time — the leaves' ranges deleted, the files ingested
  (copied, never moved or linked) — then re-cuts its stage at `T` (manifest,
  marker, cursor `{T, T}`), so `start` resumes at `T` and tails the rest.
  Raw bytes travel: an encrypted dataset fast-forwards without its key.
- **Crash-safe.** A record in the standby's node-local column family is
  written before the first change and removed by the write that re-cuts the
  cursor; until then a `start` stays up in `needs_recovery` (`/ready` 503) with
  "fast-forward from the primary interrupted at sequence S→T: run `heliosdb-nano
  recover --from-primary --data-dir D --primary-host H` to finish it", and
  `recover --from-archive`, `resync --resume-existing` and a cascaded export
  refuse the directory. Running the command again finishes it.
- **The full copy** goes into an empty directory, or beside an occupied one
  (`<DIR>.recover-full`, resumable) and is swapped in only with `--replace`,
  which keeps the old directory as `<DIR>.replaced-<UTC time>`; without it the
  command exits 3 printing the two `mv` commands, and a re-run with
  `--replace` uses the completed copy. `--no-full-copy` exits 3 with the
  estimate instead. The copy needs its size plus 10% free; the leaf stage
  (`--stage-dir`, default `<DIR>.recover-stage`) one batch, twice over.
- **Protocol (`NPHYS003`, both nodes on this release).** A source offers
  `CAP_FAST_FORWARD`; `Open` gains the fast-forward request (29 or 45 bytes)
  and new frames 21-27 (`FastForwardInfo`, `LeafDigestsRequest`/`LeafDigests`
  — paged, "planning" while the source scans —, `LeafRequest`/`LeafReady`,
  `LeafChunkRequest`/`LeafChunk`); each session kind accepts only its own
  requests. A session of an offline receiver (`resync`, `recover`) is listed
  in the primary's `/health` as `bootstrapping` whatever its cursor, and never
  counts toward `min_acks`.
- A receiver cursor's local sequence may now be behind its source sequence (a
  fast-forwarded standby keeps its own counter); a cascaded export's
  `store_sequence` may be below its `checkpoint_sequence` for the same reason.

### Added — promotion, fencing and the epoch (spec P5.1)
Oracle's `SWITCHOVER` / `FAILOVER TO` and PostgreSQL's timelines
(`docs/guides/physical-standby.md`, "Promotion and the epoch").
- **`heliosdb-nano promote --data-dir DIR`** makes a STOPPED physical standby
  the primary of its dataset at the next epoch. It fences the old primary
  first over its replication port (`--primary-host`, default the standby's
  `[replication] primary_host`; token and TLS as `recover --from-primary`),
  tails it through the final sequence the fence reports — nothing the old
  primary committed is lost — then converts the store and gives the
  directory the primary's identity with the INHERITED history id (a
  promotion never mints a history). The tail is proven before the fence: a
  resume session after the standby's cursor and its first poll, then
  `Fence` inside that session. `--fence-timeout SECS` (default 30) bounds
  the fence and the tail; `--force` promotes even when the old primary
  cannot be fenced or tailed (down or isolated: writes it committed past the
  standby are lost, said as a WARNING, and recorded) — a primary that
  answers is fenced all the same; `--no-fence` (implies `--force`) never
  contacts it, for a rehearsal on a cloned directory; `--then start` starts
  the node as a primary. A running standby, a directory that is no standby,
  an interrupted fast-forward, a primary already at a newer epoch or already
  fenced by another promotion, a primary that does not serve the standby's
  cursor, and an unanswered fence without `--force` are refused (exit 2); a
  failure part-way exits 1 naming the re-run that finishes it. After a fence
  was sent, a timeout says the primary may already be fenced by this
  promotion (a re-run is answered the same `Fenced`). The fence names the
  promotion by a random identity kept in the standby, never the configured
  `node_id`. Interrupted at any step, it is finished by running it again.
- **The epoch is a stored value**: the key `repl:epoch` in the replicated
  keyspace, written by the promoted node as the first write of its epoch
  (JSON: epoch, previous epoch, time, node, whether the old primary was
  fenced and at which sequence); absent = epoch 1. Every replication surface
  reports and compares the epoch its store holds: the replication handshake,
  the archive's segment headers and `<archive>/<history>/<epoch>/` layout,
  `recover`, `pg_control_checkpoint()` (`timeline_id` = epoch,
  `prev_timeline_id` = the epoch it was promoted from), `/health`,
  `heliosdb_standby_status`, and the new **`heliosdb-nano status --data-dir
  DIR`** (role, epoch, and a fence or interrupted promotion the directory
  carries). A segment header of epoch 0 is refused.
- **Fencing.** A primary that is fenced — by a promoting standby's `Fence`,
  or by the handshake of any receiver of a newer epoch — refuses every write
  (SQLSTATE 25006, "write refused: this primary was fenced at … by epoch …",
  in its write gate and on the PostgreSQL wire), makes every earlier write
  durable, records the fence in **`NANO-FENCED.json`**, has its archiver
  archive and seal its WAL through the final sequence (the archiver keeps
  running, idle), logs one ERROR line, and keeps serving reads and resume
  sessions on its replication port (a snapshot or fast-forward of it is
  refused `SourceNotServing`: "fenced: bootstrap from the new primary").
  `/ready` answers 503, `/health` reports `state = "fencing"` while the fence
  is under way (or did not complete: "fence incomplete") and `"fenced"` once
  it is recorded (added values of the frozen field),
  `heliosdb_require_ready()` raises 55000, `SHOW transaction_read_only` /
  `default_transaction_read_only` answer `on` and the startup ParameterStatus
  carries `default_transaction_read_only` (`in_hot_standby` stays `off`), and
  a session opened before the fence is ended with FATAL 57P01 at its next
  statement. A fenced directory opens FENCED in every build and through every
  entry point (`start` as a primary or standalone, `repl`, MCP, the embedded
  API); `start --replication-role standby` refuses it (exit 2, naming
  `recover --from-primary --replace`). A fence only accepts a standby of the
  same dataset that holds data, naming the epoch after its own. Known limit:
  the fence drains RocksDB calls, not statements — a statement whose first
  write landed before the fence and whose next one was refused reports 25006,
  as a crash there would; its first writes are on the new primary.
- **`NANO-PROMOTION.json`**, the record of a promotion in progress: while it
  exists every open of the directory but `promote`'s own is refused (`start`
  in any role, `recover`, `resync`, `repl`, the embedded API) with
  "promotion interrupted: finish it with `heliosdb-nano promote --data-dir
  D`" (exit 2 from the CLI). An unreadable record on a store the conversion
  has not touched is discarded with a WARNING and the promotion restarts.
- **Node records are written whole**: `NANO-FENCED.json`,
  `NANO-PROMOTION.json`, `NANO-PRIMARY-HISTORY.json` (and the standby
  binding) are written to a temporary file, fsynced, renamed into place
  without replacing (`renameat2(RENAME_NOREPLACE)` on Linux), the directory
  fsynced: a crash leaves the record complete or absent.
- **The first open as a primary replays none of the old primary's logical
  WAL**: the conversion raises the logical WAL's redo floor to its head in the
  same write as the epoch, and the LSN counter continues from it.
- **`recover --from-primary` learns epochs**: a standby of the same history
  whose primary was promoted away from it (`EpochStale`) is fast-forwarded to
  the new primary (route 2) and told what the promotion did to what it held;
  a superseded primary (`SourceStale`) is refused naming the fix; a fenced
  primary's directory, or a primary's of the same history, is rebuilt as a
  standby by a full copy with `--replace` (exit 3 without it), and refused
  when the source is at a LOWER epoch than the directory (the source is the
  superseded one). A store whose epoch record cannot be decoded is never
  connected or recovered in place (no fallback to epoch 1).
  `recover --from-archive` refuses segments of another epoch of the dataset,
  naming both epochs.
- **Protocol `NPHYS004`** (an `NPHYS003` peer is refused `Version`: move the
  primary and its standbys together). A resume `Open` carries the receiver's
  last applied write group (first sequence and SHA-256); the source re-reads
  its own group ending at the cursor (WAL or archive) and refuses a mismatch
  with the new **`Diverged { at }`** (code 11, needs recovery:
  `recover --from-primary` fast-forwards it) — two primaries of one epoch
  (two `--force` promotions) can no longer feed each other's standbys. A
  cascading standby verifies in its primary's numbering. A primary offers
  `CAP_FENCE`; `Fence { epoch }` is accepted after `HelloOk` and before
  `Open`, and between two requests of a snapshot or resume session, from a
  receiver of this history that holds data and for exactly the epoch after
  its own, and is answered by the new frame **`Fenced { epoch,
  final_sequence }`** (kind 29, 16 bytes); the session goes on. A repeated
  fence by the same promotion answers the same; another promotion's, or any
  other fence, is refused `Version`. A receiver that holds data is compared
  by epoch in both directions: behind the source it is refused `EpochStale`
  (needs recovery); ahead of it the source fences itself and refuses the new
  **`SourceStale`** (code 10, retryable: the standby stays `reconnecting`
  with the reason and keeps retrying, so a corrected `--primary-host` takes
  effect). A fresh snapshot receiver is never compared. A source no longer
  answers with a `Fence`.
- `SWITCHOVER TO` / `SWITCHOVER CHECK` were still refused on the primary when
  promotion landed; both are implemented in this release (see "rewind a former
  primary in place; `SWITCHOVER TO`" above).
- **A standby no longer drops its session during a bulk statement on the
  primary**: it waited for a poll's `PollStart` one frame timeout (30 s) while
  the primary may take its operation deadline (120 s) to collect the poll —
  under a 50 000-row `INSERT … SELECT` in a debug build the standby went
  `reconnecting` ("physical transfer deadline expired") with its cursor
  stuck — so it now waits the operation deadline plus a frame timeout, and a
  poll stops after 65 536 write groups whatever their size (`through` below
  the barrier: the standby and the archiver poll again at once), so a poll of
  tiny groups answers within seconds.

### Added — online promotion: `SELECT pg_promote(wait, wait_seconds)` (spec P5.2)
PostgreSQL's `pg_promote()`, what HeliosDB Proxy's failover and switchover
send (`docs/guides/physical-standby.md`, "Online").
- **`SELECT pg_promote(wait, wait_seconds)`** on a RUNNING physical standby's
  PostgreSQL port makes it the primary of its dataset at the next epoch, in
  the same process. In order: the listeners serve an empty placeholder and
  every session of the standby's store but the caller's is ended (FATAL
  57P01); the promotion waits — at most `wait_seconds`, the receiver still
  applying — until none of them holds the store (a statement still running
  is waited for and answered, never cut short; one that outlasts the budget
  aborts the promotion BEFORE the primary is fenced); then the standby fences
  its primary THROUGH ITS OWN replication session (renewed under the
  promotion's identity — the one the offline `promote` keeps — its tail
  proven by one poll, then `Fence`), follows the fenced primary through its
  final sequence, stops replication (the standby archive sealed), closes its
  store, converts it exactly as `heliosdb-nano promote` does (same functions,
  same `NANO-PROMOTION.json` record) and reopens it as the primary's —
  replication port (its `[replication] replication_port`, bound when the
  promotion started), archive `<H>/<E+1>/`, gap fill, the primary posture.
  The listeners never close: a new connection then starts with
  `in_hot_standby = off` and answers `pg_is_in_recovery() = f`,
  `timeline_id = E+1`. One row, one `boolean` column `pg_promote`: `t` once it
  serves as the primary (`wait = true`, the default) or at once (`wait =
  false`); `f` when `wait_seconds` (1-3600, default 60) ran out while it still
  runs (it goes on). Simple and extended protocol, literal arguments; never
  cached. Refused 55000 with nothing changed: on a primary ("this node is
  already the primary (epoch E)"), on a standby that is not streaming (or
  reconnecting within `max_standby_lag`) or carries an interrupted
  fast-forward — naming its posture and the `recover` command —, while
  another promotion runs, on an archive-only standby, when its replication
  port cannot be bound or would serve plaintext where the pair replicates
  over TLS, and through the embedded API or inside another statement;
  `wait_seconds` out of range is 22023.
- **`[replication] promote_without_fence = "allow" | "refuse"`** (default
  `allow`, Oracle's `FAILOVER`) decides what a primary that cannot be REACHED
  does to the promotion — the receiver has no live session to it (down, the
  renewal cannot connect) for **`promote_fence_timeout`** (default `"10s"`):
  `allow` promotes with what the standby holds (`repl:epoch` records `fenced
  = false`, a WARNING names the last sequence held); `refuse` answers 55000
  naming `heliosdb-nano promote --force` and the setting, and the standby
  keeps following. A primary that answers is never promoted past: once it
  answers, or once the fence was sent, the promotion waits for `Fenced` at
  least the primary's own bound for answering it (75 s: its write drain, its
  archive seal, one frame), whatever `wait_seconds`. A fence left incomplete
  is asked again on a new session; a primary that REFUSES the fence (another
  promotion fenced it, a newer epoch, another dataset) aborts the promotion.
  After `Fenced` the promotion never goes ahead unfenced: a fenced primary
  that becomes unreachable before the standby holds its final sequence
  aborts it, naming both sequences, the re-run (answered the same `Fenced`;
  the catch-up resumes) and `promote --force` with the range it would lose.
- **`state = "promoting"`** on `/health` (an added value of the frozen field;
  `role` stays `standby` until the node serves as the primary), `/ready` 503,
  `heliosdb_require_ready()` 55000 "promoting" and data statements 55000
  while it runs — also on the sessions the placeholder serves meanwhile,
  which answer `pg_is_in_recovery() = t` and the `SHOW` forms and are ended
  once the node serves as the primary.
- Every abort says whether the old primary is fenced (not, may be, or is at
  its final sequence) and names the next command. A failure before the
  promotion's record restores the standby — its store served again, or its
  receiver started again once the store is closed (after `wait_seconds` at
  most) and its cascading port serving again (`/health` `cascade` says
  whether it does) — and answers 55000; a failure after it, a panic
  included, ends the process at once with exit code 2 and the exact command
  in the log (`heliosdb-nano promote --data-dir D` finishes it; `start`
  refuses the directory until then). No half-converted store is served.
- A standby's `[replication] tls_*` / `--replication-tls` settings are the
  keys it serves its replication port with once promoted; the "no effect"
  warning they printed on a standby is gone.
- **Push session termination.** Every PostgreSQL session (TCP and Unix
  socket) is registered when it is accepted; a node whose role changes ends
  the sessions opened before with FATAL 57P01 AT ONCE, idle ones included — a
  promoting standby ("terminating connection: this standby is being promoted
  to primary (epoch E+1); reconnect"; the caller after its answer), and a
  fenced primary ("… this primary was fenced by epoch E+1 …"; the
  next-statement path stays as the backstop for a session mid-statement). A
  session part-way through a message cycle finishes it first (bounded by
  `[server] close_timeout`); a fenced primary closes one that does not end
  within 5 s, a promotion waits for it (see above).
- ErrorResponse frames now carry the `V` (non-localized severity) field next
  to `S`, as PostgreSQL 9.6+ sends; the frame length counts the `P`
  (position) field's actual digits (it was estimated, so a frame with a
  position disagreed with its own length).
- Known limits: the HTTP endpoint of a standby promoted online keeps serving
  health and readiness only until its next start; `pg_terminate_backend(pid)`
  is a follow-up.

### Fixed — replication (fireproof, plan §D5)
- **`enable_lockfree_ingestion` is refused on every HA role.** It writes rows
  straight into the store from its own worker, bypassing the logical WAL, MVCC
  versions and indexes; its WAL now lives in `<data dir>/lockfree_wal`
  instead of `data/lockfree_wal` relative to the process's working directory.
- **An HNSW graph dump is loaded only when it is the one its sidecar
  describes.** The `vecsnap:` sidecar records the SHA-256 of both dump files;
  a missing or different file (another checkpoint's, a partial copy) is
  rebuilt from rows instead of loaded under the wrong row mappings. Sidecars
  written before this change are rebuilt from rows once.
- `--dump-on-shutdown` stays refused on a standby (now tested), and the
  removed logical segment store is part of the removed-symbol source scan.
- Documented: a standby needs its primary's dataset key, and there is no key
  rotation command (rotation with standbys attached is unsupported until P5).

### Fixed — replication
- **A physical standby paid its whole apply cost once per write group**
  (spec P4.1d). The primary commits a row's keys as several write groups
  (about seven per row for an `INSERT … SELECT` of 1 000 rows), and the
  standby handed every group to its applier thread as a command of its own
  (a oneshot reply and a wake per group), re-checked its directory on disk,
  and decoded, pre-read and published the group alone: about 48 µs per group,
  so a standby followed a bulk load at ~3 MB/s of WAL (~4 MB/s and ~10 000
  sequences/s even on `/dev/shm`) and finished a 3.5-minute load of 1 M rows
  31 minutes after it. The primary also fsynced its WAL on every poll, even
  when nothing had been written since the last one. Now a poll's groups reach
  the applier as one run (at most 32 MiB, or one larger group): one hop to
  the applier thread, one directory check, one pre-read and one publication
  per run, still one RocksDB write per group, so the cursor accounting and the
  byte identity with the primary are unchanged; a reader still sees only
  states the primary passed through, and the standby's indexes lag its store
  by at most one run. A serving standby polls up to 32 MiB at a time (was
  8 MiB). The primary, a cascading standby and the archiver fsync their WAL
  for a poll only when its barrier moved since their last one. Measured (200 000
  rows of ~1 KB in 1 000-row statements, loopback): a streaming standby went
  from ~4 to ~31 MB/s of WAL on a RAM disk (10 000 → 86 000 sequences/s) and
  from ~3 to ~7 MB/s on rotating disks; a restarted standby caught up at
  15.7 MB/s of WAL on disk instead of 2.9.
- **`recover --from-archive` fsynced and published once per write group**
  (spec P4.1e). It applied a segment's groups one at a time, each fsynced and
  decoded, pre-read and published alone, so a chain of hundreds of thousands of
  small groups (about seven per inserted row) took tens of minutes; the
  archive-only standby (`--source archive`) published per group too. Both now
  apply a segment's groups in runs of at most 32 MiB, as a streaming standby
  applies a poll, and fsync the standby's WAL once per segment; a crash
  mid-segment still leaves a consistent cursor and a re-run continues from it.
  The final `recover` line reports the elapsed time and the archive bytes per
  second.
- **One 20 000-row statement stalled every physical standby and the archive
  for good** (spec P4.1c). A write group larger than the standby's poll limit
  (8 MiB; such a statement of ~900-byte rows is ~80 MiB) was refused as
  "single source batch exceeds poll byte limit": the standby stayed
  `reconnecting` at that sequence forever, a cascaded standby with it, and the
  archiver failed at the same group on every poll, so no segment past it was
  ever sealed and the recovery window silently ended there. Every write group
  was also capped at 64 MiB (1 000 000 operations) on the wire and in segments.
  Now a write group — a statement or a transaction, the unit of atomicity —
  always travels and is applied whole: the poll limit is a coalescing target
  (a poll's first group travels whatever its size; later ones join it only
  within the limit), on the primary, a cascading standby, the archive's gap
  fill and the wire alike; a group may be up to 4 GiB less 4 KiB (what one
  frame's `u32` length can say) of any number of operations; a frame is read
  and written in 1 MiB steps, each bounded by the frame timeout, so a large
  one never times out while its peer keeps sending; and `segment_max_bytes` is
  a target too, a larger group getting a segment of its own, sealed at once.
  The frame bounds changed, so the protocol is now `NPHYS003`: run the same
  release on both nodes (an `NPHYS002` build is refused by version).
  Review follow-ups in the same change: a group larger than a frame can carry
  is refused by name (`GroupTooLarge`, `needs_recovery`, never retried; the
  archiver disables itself with the reason; `recover --from-primary`
  fast-forwards past it) instead of a generic error retried forever; the
  coalescing target a standby may request is capped at 256 MiB
  (`resync --poll-byte-limit` too, was 64 MiB); the source waits one operation
  timeout plus one frame timeout for a receiver's next request, since a
  receiver is silent while it applies a run; a standby's archive feed waits a
  bounded time for room instead of dropping a group larger than its queue
  (the drop, with the range, happens only after the wait runs out); an index
  name moved from one table to another inside one run is registered on its
  new table; a segment frame is written without an extra copy of the group.
- **The standby's heartbeat no longer resets the primary's record of it.** The
  native heartbeat reported applied and flushed positions of 0 every 5 seconds,
  and the primary copied them into the watermark its synchronous commits waited
  on.
- **A refused standby is told why.** A session the primary would not serve
  (pruned WAL, wrong token) was dropped without a word, read as a lost socket,
  and kept the standby `reconnecting` forever; it is now a typed refusal and
  `needs_recovery`.
- **Synchronous commits wait for the standby.** A sync or semi-sync commit
  waited on a logical acknowledgement the standby sent before applying
  anything, so it returned at once even with the standby stopped; `min_acks`
  was ignored and a timeout only warned.
- **Replication sockets set `TCP_NODELAY` and send control frames in one
  write** (spec P4.1b). Each request's payload could wait behind the peer's
  delayed ACK of its header (up to ~40 ms per round trip); a correctness fix
  of the frame and socket behaviour. It produced no measurable rate change on
  loopback: the checkpoint download and the leaf transfer are bound by fsync
  latency (one fsync per 8 MiB of download, about two per 4 MiB leaf), and
  streaming was bound by the per-group apply cost fixed in P4.1d. The bytes on
  the wire are unchanged by it.

### Tests
- Added: `tests/physical_standby_sync.rs` (a sync INSERT blocks while the
  standby is stopped; `min_acks = 2` with one standby under `warn` and `fail`;
  heartbeat-only traffic never regresses the primary's recorded sequences; the
  primary's `/health` lists the standby), `tests/physical_standby_refusals.rs`
  (`HistoryMismatch`, `WalPruned`, `AuthFailed`, an `NPHYS001` or `NPHYS002`
  client; the standby stays up in `needs_recovery`),
  `tests/physical_large_write_group.rs` (one ~80 MiB write group reaches a
  standby, a cascaded standby, the archive in a segment of its own and
  `recover --from-archive`; with `internal-tests`, a standby killed with the
  group's frame in flight resumes from its cursor), `tests/logical_standby_removed.rs` (a
  source scan that fails if a removed replication flag, module or symbol
  returns to the code, tests, fixture, guides or skills), and
  `tests/support/physical_pair.rs` (the shared real-daemon pair harness).
- Rewritten for the physical pair: `tests/ha_integration.rs` (start order,
  restarts of either and both sides, sync and semi-sync waits, lag reporting)
  and `tests/txn_replication_sync.rs` (an explicit transaction's commit waits on
  the physical sequence).
- Deleted with the native channel and the logical standby: `tests/ha_tests/`,
  `tests/replication_catchup_transport.rs`,
  `tests/replication_history_transport.rs`,
  `tests/replication_listener_startup.rs`, `tests/native_replication_auth.rs`,
  `tests/wal_applicator_fail_closed.rs`, and
  `tests/wal_segment_recovery_tests.rs` with its fixture. Their scenarios that
  still apply run on the physical pair (`physical_standby_serving`,
  `physical_standby_refusals`, `ha_integration`, `replication_restart_gap`).
- The multi-container lab under `tests/docker` is out of service (not yet
  brought up to date for remote standbys over TLS);
  `docs/guides/ha_testing.md` describes how to test HA instead.
- Added for spec P2.2: `tests/physical_standby_tls.rs` (a TLS pair on the
  loopback aliases `127.0.0.2` / `127.0.0.3` with `tls: true` on both roles;
  mutual TLS; a wrong CA is `reconnecting` with a `tls:` reason, keeps serving
  and recovers when the CA file is right again; plaintext over the network
  refused without the opt-in on both sides and accepted with it; the token is
  still required over TLS), `tests/physical_snapshot_resume.rs` (built with
  `--features internal-tests`: a bootstrap killed at ~30 % and ~70 % resumes
  the same snapshot fetching only what its record did not hold, and a new
  snapshot after the lease expired starts over), `tests/physical_standby_fireproof.rs`
  (lock-free ingestion refusal and WAL path, a stale or missing HNSW dump is
  rebuilt from rows, `--dump-on-shutdown` on a standby), and
  `tests/support/tls_certs.rs` (openssl-generated test certificates).
- Added for spec P3.1: `tests/physical_archive.rs` (contiguous segments under
  load whose frames the standby archives byte for byte; `heliosdb_archived_wal`
  equals the files; a SIGKILLed primary repairs its open segment and archives
  on without a gap; an expiring 2 s window; a tiny `max_bytes` shortens the
  window with one WARN and no failed write; the disk reserve with injected free
  space under `--features internal-tests`; an encrypted dataset's sealed
  segments and `archive verify --deep --key-file`) and
  `tests/archive_cli_tests.rs` (`archive list | verify | gaps | prune` on a
  prepared directory with a corrupt and a misfiled segment and a hole; `prune`
  refused under a running node).
- Added for spec P3.2: `tests/physical_archive_recovery.rs` (a standby away
  while its primary's WAL is pruned under it catches up from the primary's
  archive with every row and no bootstrap, listed `source: "wal"` again; with
  the archive off it is refused `WalPruned` naming both floors; `recover` from
  segments copied to a third directory — a corrupt one applies nothing, a
  missing one exits 2 with the range, the full set reaches the primary's
  default-column-family digest at that sequence, a re-run is a no-op, and the
  standby then resumes from its primary; an encrypted dataset needs the key;
  an archive-only standby fed a directory: ready while current, `catching_up`
  past `max_standby_lag`, `needs_recovery` on a missing segment and back when
  it appears; a cascade primary → A → B with B's rows and default-column-family
  digest equal to the primary's) and `recover` argument validation and its
  running-node refusal in `tests/archive_cli_tests.rs`.
  `tests/physical_standby_refusals.rs`'s `WalPruned` case now turns the
  primary's archive off (with it on, the gap is filled) and checks both floors.
- `tests/layout_epochs.rs`: `a_statement_that_took_a_sequence_value_is_refused_at_once` proves
  "at once" by the sequence (the refused statement took exactly one value, so it ran once)
  instead of by a 90 ms wall-clock bound. The bound failed once in the final gate rounds at
  90.9 ms with no retry behind it: under load one attempt alone was measured at up to 69 ms,
  0.8 ms idle, zero retries in 1,800 refusals. Its neighbour
  `a_change_that_ends_inside_the_budget_is_waited_out` depends on the 100 ms retry budget in
  wall-clock time and can still fail on an overloaded host (6 of 64 runs with eight copies of
  the test binary running at once, none in 25 runs alone).

### Replication
- **A primary restart no longer breaks its standby** (field finding J). A clean
  primary restart checkpointed the logical WAL and deleted every entry up to the
  checkpoint, so a standby that was even one entry behind, and any new standby,
  was refused with "full resync required" and exited; the only recovery was to
  wipe both nodes. A primary now keeps a window of history below its checkpoint
  (`[replication] logical_wal_retention_entries`, default 100000, primaries
  only) and refuses only a standby that needs an entry older than the window. A
  restarted primary, a standby outage shorter than the window and a new standby
  on a primary whose history fits the window all catch up without operator
  action. The checkpoint is still the crash-recovery floor: entries kept under
  it are served to standbys and never replayed on the primary. Standalone nodes
  keep nothing extra. The refusal now says which LSN history was pruned through
  and which setting widens the window.
- **A standby no longer silently loses replicated data** (critical; present in
  4.41.1 and earlier). The native replication reader was not safe to cancel,
  and both ends race it against timers. A read interrupted part-way through a
  message lost the bytes already read, so the next read started mid-message
  ("Invalid magic"). Worse, a message that had been read in full could be
  dropped without any error. The standby then applied later entries over the
  hole, moved its durable position past it and reported itself caught up while
  missing committed rows. It was seen live when a fresh standby caught up from
  a restarted primary: one whole 500-entry batch vanished, leaving 2010 of 2510
  rows. Incoming bytes now stay in a per-connection buffer until a whole
  message is there, so an interrupted read loses nothing. Independently, the
  standby now checks that the primary's data messages arrive in unbroken
  sequence; a gap drops the connection, and the standby reconnects from what
  it has actually applied rather than continuing over the hole. A standby that
  ran under 4.41.1 or earlier should be rebuilt, or its row counts compared
  with the primary's, because a hole left by the old reader is never repaired.

## [4.41.1] - 2026-10-15

A security release. Since 4.27.0 the daemon's HTTP API executed SQL without
authentication even when the PostgreSQL wire required a password, so anyone who
could reach the HTTP port could read and change data. That is fixed, and the
password no longer appears on any process command line. It also fixes an index
bug that made TEXT `PRIMARY KEY` and `UNIQUE` columns accept duplicates and made
indexed lookups miss existing rows, stops a standby from silently losing rows
committed while it was disconnected, and fixes the correctness bugs reported
against 4.41.0 (GH#39, GH#56–GH#59, GH#61–GH#63, GH#65).

### Upgrade notes — read before upgrading

Data directories written by 4.41.0, encrypted or not, open unchanged; there is
no migration step. The first start after upgrading rebuilds each table's
B-tree/ART indexes from its rows once, because index snapshots saved by earlier
versions can be missing entries (see "Fixed"); vector (HNSW) graph snapshots
are reused. The changes below refuse setups that 4.41.0 accepted. Each one fails
at startup with an error that names the fix.

- **HTTP clients must authenticate.** When the PostgreSQL wire has a credential
  (`--auth password|md5|scram-sha-256`, or a password set with `--auth trust`),
  every HTTP route except `GET /health` and CORS preflight requires
  `Authorization: Basic <base64(user:password)>`. BaaS requests that carry an
  application JWT in `Authorization: Bearer` send the database credential in
  `X-HeliosDB-Authorization: Basic …` instead. See README, "HTTP API
  authentication and exposure".
- **The HTTP API listens on 127.0.0.1 by default** and no longer follows
  `--listen`. Set `--http-listen` to expose it. An authenticated API is refused
  on a non-loopback plaintext address, because Basic credentials would cross the
  network in the clear; the listener does not terminate TLS, so put a TLS proxy
  in front. A trust-mode API needs `--allow-insecure-http` to bind a
  non-loopback address.
- **MySQL is trust-only.** `--mysql` and `--mysql-socket` now refuse to start
  while the PostgreSQL wire has a credential, instead of offering an
  unauthenticated SQL path beside it.
- **Upgrade a primary and its standbys together.** Native replication is now
  protocol version 3, and 4.41.0 and 4.41.1 nodes refuse each other. A standby
  binds to its primary's dataset history on first start, so a standby data
  directory created by 4.41.0 (which has no binding) is refused: start the
  standby on a new, not yet existing directory. See
  `docs/guides/replication-history-guard.md` and the replication limits under
  "Known limitations" below.
- **Replication token.** With `[replication] token_file` /
  `--replication-token-file` set, a non-loopback native replication listener is
  refused unless `--allow-insecure-replication-remote` is given, because the
  channel is plaintext. See `docs/guides/deployment-endpoints.md`.
- **`SWITCHOVER` is refused.** The SQL `SWITCHOVER` command used to report
  success without changing any role. It now returns an error; runtime switchover
  and promotion are not supported.

### Security
- **HTTP API authentication.** The HTTP listener (the BaaS surface and
  `POST /v1/branches/:name/query`) checks credentials against the same user
  store as the PostgreSQL wire, so the two cannot disagree. Unknown users fail
  closed with `401`. `GET /health` always returns the fixed `{"status":"ok"}`
  and never a version or branch. Failed attempts are rate-limited per peer
  (`[api] http_auth_max_failures`, default 10 per
  `http_auth_failure_window_secs`, default 60; then `429` with `Retry-After`),
  concurrent verifications are capped (`http_auth_max_in_flight`, default 64),
  and so are tracked peers (`http_auth_max_tracked_peers`, default 4096).
- **Password off the command line.** `heliosdb-nano start` accepts
  `--password-file <path>` and, when neither `--password` nor
  `--password-file` is given for a password auth method, reads
  `HELIOSDB_PASSWORD_FILE` or `HELIOSDB_PASSWORD` from the environment. The
  container entrypoint uses these, so the password no longer shows up in the
  host's process table (`ps`, `docker top`). `--daemon` no longer hands the
  password (or the MCP token) to its child process on the command line. An
  explicit empty value, an empty password file or a non-UTF-8 value is a
  startup error, never a silent fall back to trust (an empty environment
  variable counts as unset). `--password` still works but prints a deprecation
  warning; on Linux the process re-executes itself so the value leaves its
  long-lived command line, but it was visible until then and stays in shell
  history.
- **`--require-tls`** (GH#53) makes the PostgreSQL TCP listener refuse clients
  that do not complete a TLS handshake; startup fails without `--tls-cert` and
  `--tls-key`. It does not cover MySQL, the PostgreSQL Unix socket or HTTP.
- **One replication secret.** A 32-byte, owner-only token file authenticates
  both the native and the physical replication channels; when it is configured
  the primary requires it from every standby and from the failover health probe
  before any registration or WAL streaming. The token never comes from TOML
  values or the environment.
- **A wrong encryption key no longer modifies the data directory.** An
  encrypted store is now checked against the configured key through a read-only
  handle before the writable open, so a refused open (wrong key, or no key for
  an encrypted store) leaves every file byte-for-byte unchanged.
- **FIPS builds** use the FIPS provider for SCRAM-SHA-256 primitives.

### Replication
- **No more silent gap after a standby restart.** Rows committed on the primary
  while a standby was down were missing after it reconnected, with the standby
  reporting healthy. The standby now keeps its applied position on disk, in the
  same write as each replicated row, and the primary catches it up from its
  persisted logical WAL. The standby serves SQL only after it has caught up. A
  position the primary can no longer serve is refused with "full resync
  required" instead of being skipped.
- **A standby that joins after the data exists** receives the retained history
  instead of crashing with `Table '…' does not exist`.
- **Rolled-back and failed statements never reach a standby.** The logical WAL
  was written and broadcast before the data write it described, so a failed
  commit or a statement that rolled back still reached standbys. Entries now
  commit in the same write as their data and are published in order, only after
  that write succeeds. DDL on a wire session commits the same way, and
  `CREATE TABLE` is no longer logged twice.
- **History guard.** A standby verifies its primary's dataset history before it
  accepts any WAL, and refuses a different history. Writes are no longer
  forwarded from a guarded standby; connect to the primary to write.
- **`heliosdb-nano resync`** (new, experimental) installs and follows a physical
  copy of a primary. It never opens SQL or reports readiness; it is not yet a way
  to rebuild a serving standby.

### Fixed
- **Indexes lost TEXT keys that are a prefix of other keys.** Once a value such
  as `'k-1'` was a prefix of five or more other values in the same index
  (`'k-10'` … `'k-19'`), `WHERE k = 'k-1'` returned no row although the row
  existed, and a TEXT `PRIMARY KEY` or `UNIQUE` column accepted `'k-1'` a second
  time. The index dropped such keys whenever one of its nodes grew or shrank.
  Present in 4.41.0 and earlier releases; integer keys are not affected. Index
  snapshots written by earlier versions are rebuilt at the first start. A table
  that already holds duplicates from this bug keeps them; the rebuild logs a
  warning naming the table, and
  `SELECT k, count(*) FROM t GROUP BY k HAVING count(*) > 1` lists them.
- **GH#56:** after `DROP TABLE` or `RENAME` and a rebuild under the same name,
  primary-key lookups and `UPDATE`s could read rows of the dropped table from the
  row cache (lost updates). The cache is now evicted.
- **GH#57:** the extended protocol counted `$n` inside string literals as
  parameters, so drivers refused the statement.
- **GH#58:** an out-of-range integer literal was stored modulo 2^32 in an
  `INTEGER` column. It is now an error.
- **GH#59:** SQLite DDL accepts `BLOB`, `DATETIME` and `TINYINT`, and an
  `INTEGER PRIMARY KEY` column (that exact spelling) is assigned automatically
  when omitted, as SQLite's rowid alias. `INT`/`BIGINT PRIMARY KEY` stay strict.
- **GH#61:** `ALTER TABLE … ADD COLUMN` inside a transaction made rows inserted
  earlier in that transaction unreadable.
- **GH#62:** rows inserted in a transaction that then dropped the table
  reappeared in a new table of the same name.
- **GH#63:** `ORDER BY t.col` and `ORDER BY <n>` were ignored in joins.
- **GH#65:** `sum()` over no rows returned `0` instead of `NULL` when the query
  also used `string_agg` / `group_concat`.
- **GH#39:** a `TEXT` column defaulting to `CURRENT_TIMESTAMP` or
  `datetime('now')` stored the value wrapped in SQL quotes; casting a timestamp,
  date or time to text now gives plain text (`2026-09-23 12:34:56.123456+00`).
  A default that cannot be converted to its column type is an error instead of
  storing `NULL`. `CALL` reports the `CALL` command tag.
- GH#60 and GH#64 did not reproduce on 4.41.0; regression tests now guard them.

### Startup and shutdown
- **`[storage] flush_on_close`** (default `true`) flushes RocksDB's memtables at
  a clean shutdown, so the next start has no RocksDB WAL to replay. The
  encryption-key check above reads the store a second time at open; without the
  flush, that read replays everything written since the last flush (+22–25 ms
  per 2 MB of WAL), so a long-running server would start slower than on 4.41.0.
  Measured against 4.41.0, restarting after a session that wrote 4,096 rows:
  startup 185 → 100 ms (plaintext) and 186 → 91 ms (encrypted) on disk, and
  about half on tmpfs; shutdown takes one flush longer (tens of milliseconds
  here). Turn it off if shutdown time matters more. A crash skips the flush and
  loses nothing.

### Distribution
- **Official container image on GHCR, multi-arch.** Release CI now publishes
  `ghcr.io/heliosdatabase/heliosdb-nano:X.Y.Z` (plus `:X.Y`, `:vX.Y.Z` and
  `:latest`) for linux/amd64 and linux/arm64, built from the release's own
  checksum-verified binaries on `debian:trixie-slim`. A `workflow_dispatch`
  trigger (`version` input) publishes the image for an existing release.
- **Container entrypoint.** `HELIOSDB_PASSWORD` / `HELIOSDB_PASSWORD_FILE`
  enable scram-sha-256 auth (trust is loopback-only, so the old image exited at
  start); a self-signed TLS certificate is generated in `/data/tls` on first
  start so `sslmode=require` works; the HTTP API is bound to 127.0.0.1 unless
  `HELIOSDB_HTTP_LISTEN` says otherwise; fixed uid/gid 999; OCI labels link the
  package to this repository.
- **Image honours `HELIOSDB_DATA_DIR`.** The default command is now plain
  `start`; the entrypoint adds `--data-dir $HELIOSDB_DATA_DIR` (default `/data`)
  and `--listen 0.0.0.0`. Before, the hard-coded `--data-dir /data` meant a
  volume mounted at another path stayed empty and the data lived in an
  anonymous volume. An unwritable data directory (e.g. a root-owned bind mount)
  now stops the container with an explanation. Mount named volumes at `/data`
  (the only mount point the image pre-creates for uid 999) and point
  `HELIOSDB_DATA_DIR` at a subdirectory of it if you want one; a named volume
  mounted at another new path is created root-owned by Docker, and the error
  message now says so.
- **`:X.Y` only follows the newest patch.** Rebuilding an older patch with
  `workflow_dispatch` no longer moves the floating minor tag backwards.

### Dependencies
- rustls 0.23.46 (RUSTSEC-2026-0346, -0347, -0348, -0349) and quinn-proto
  0.11.18 (RUSTSEC-2026-0185, -0338, -0339, -0340, -0342).
- anyhow 1.0.104 (RUSTSEC-2026-0190) and rand 0.9.5 (RUSTSEC-2026-0097).
- The Python binding (`bindings/python`, the `heliosdb-nano-embedded` wheel)
  moves to pyo3 0.29 (RUSTSEC-2025-0020, RUSTSEC-2026-0177). Its supported
  Python range is unchanged (3.8+). The wheel is released separately.
- Not changed, with the reason recorded in `deny.toml` / `.cargo/audit.toml`:
  rkyv 0.7 (RUSTSEC-2026-0235) appears in `Cargo.lock` only as an optional
  dependency of rust_decimal that no build enables, so it is never compiled
  (`cargo tree --all-features --target all -i rkyv` is empty); the rust_decimal
  upgrade that drops it changes decimal arithmetic and waits for a minor
  release. unsafe-libyaml (unmaintained, no vulnerability) only ever parses the
  OpenAPI spec compiled into the binary.

### Known limitations
- **Standby catch-up only covers a short outage.** The primary deletes its
  logical WAL up to each checkpoint, which advances every 1000 entries or 30
  seconds by default (`[storage] wal_checkpoint_interval_entries`,
  `wal_checkpoint_interval_secs`) and at a clean shutdown. A standby that falls
  behind the checkpoint, or that is first started after it, is refused with
  "full resync required". Larger intervals widen the window and lengthen crash
  recovery. There is no online way to rebuild a standby yet:
  `docs/guides/offline-reseed.md` prepares an offline copy for standalone use
  only.
- The HTTP listener does not terminate TLS, and MySQL has no authentication
  (see "Upgrade notes").
- The first start of a store last closed by 4.41.0 replays its RocksDB WAL
  twice (once for the key check) and rebuilds its indexes from rows, so it is
  slower than later starts; a start after a crash also replays the WAL twice.
  Clean restarts of 4.41.1 do neither.

## [4.41.0] - 2026-09-22

Two themes, both finishing work v4.40.0 started. The first is **what a transaction
can see, and who is allowed inside it** — an `UPDATE` that could not read rows its
own transaction had just inserted, a `CALL` whose body ran outside the block that
invoked it, savepoints that outlived the transaction that established them, and
session-less callers that silently joined a transaction belonging to someone else.
The second is the last of v4.40.0's own theme: process-global state read back with
no notion of **which open database is asking**, closed with the primitives v4.40.0
added rather than a new mechanism — `StorageEngine::instance_id()` (a
per-construction counter, never reused) and `session::scoped::SessionScopedState`.

Two items are censuses as much as fixes. Three statics in the "runtime toggle
applied at open" family were examined and **deliberately left process-wide**, with a
test that pins that verdict; and the `session_txn_count` consumers were enumerated
one by one, with four of six shown to be correct as they stand.

### Fixed — a transaction can read its own writes from UPDATE and DELETE

- **`BEGIN; INSERT …; UPDATE …` no longer misses the row it just inserted.** Inside an
  explicit transaction the text-family `UPDATE` and `DELETE` resolved their targets against
  committed storage only, while `SELECT` merged the transaction's write set
  (`executor/scan.rs`, `txn_base_tuples`). The create-then-patch shape every ORM emits —
  insert a row, then modify it before committing — therefore reported 0 rows affected for a
  row the same transaction could see with a `SELECT` one statement earlier. Both statements
  now merge the write set through the SAME predicate the read overlay gates on
  (`Transaction::has_writes_for_table`), so the two paths agree by construction rather than
  by parallel maintenance. (sprinter 27bf8d819c52, GH#41)
- **The gate is per transaction, not per process.** The engine-wide census
  (`StorageEngine::has_uncommitted_writes_for_table`) was rejected for it: that predicate is
  true when ANY open transaction has staged a write to the table, which would let one
  connection demote every other connection's `UPDATE` to a full scan — the exact defect
  class of sprinter 0823e2fe7603, also in this release. It under-reports here as well, since
  an autocommit transaction carries `write_census: None` and so answers `false` while its
  own staged rows sit in the write set.
- **Branches are deliberately unchanged.** A branch write stages under `bdata:` while the
  merge keys on `data:`, so a merge on a branch could only ever splice in a main-branch row,
  never the branch row the statement is looking for. Read-your-own-writes inside a branch
  transaction is a separate pre-existing gap that the params family shares.

### Fixed — advisory locks are scoped per database

- **`pg_advisory_lock(72707369)` in one database no longer blocks another.** The lock
  table is still one process-global structure, but the open database is now part of the
  key (`AdvisoryKey { database, id }`), exactly as PostgreSQL puts `MyDatabaseId` in
  `LOCKTAG_ADVISORY`. Every ORM hardcodes ONE migration key — Prisma's is `72707369`,
  and Rails, Flyway, Liquibase and Atlas each have their own constant — so with two
  `EmbeddedDatabase` handles open in one process, database A's `prisma migrate` blocked
  database B's on an unbounded condvar wait unless `statement_timeout` was set.
  Releasing in A no longer releases B, and `pg_advisory_locks` reports only the holders
  in the database the operator is connected to. Mutual exclusion WITHIN one database is
  unchanged and pinned by a control test. (sprinter 564e9ac1d762)
- **The module header no longer states the opposite of PostgreSQL's behaviour.** It
  claimed advisory keys are "shared by every database served by this process, matching
  PostgreSQL"; PostgreSQL's advisory locks are per-database. The code had been written to
  the claim rather than to PostgreSQL, and the repo's own wire tests were already
  hand-picking disjoint key constants to work around the result.

### Fixed — `pg_stat_activity` no longer discloses another database's backends

- **The view is scoped to the open database serving the query.** `live_backends()` is one
  process-global registry of every live `SessionScopedState`, and the view scanned it with
  no filter under a doc comment asserting the false premise out loud ("Nano has one
  database"). Two `EmbeddedDatabase` handles in one process therefore listed each other's
  backends — pid, `usename`, `application_name`, `client_addr`, `client_port` — to a
  principal with no connection to the other database at all. Each backend now records the
  `StorageEngine::instance_id()` that minted it, at construction, and the scan returns
  only that engine's. This is not "filtering the view by database" in PostgreSQL's sense:
  PostgreSQL's view is cluster-wide because one postmaster owns one shared-memory backend
  array, and it has no view into a second postmaster either. (sprinter 32ed4b9e0002)
- **Within one database, PostgreSQL's own column masking now applies.** Every backend of
  the database is still listed — PostgreSQL does not filter the view by database and
  neither does this — but a backend owned by a different login role reports NULL for
  `client_addr`, `client_port`, `state`, `backend_start` and `state_change`, exactly as
  `pg_stat_get_activity` withholds them from a non-superuser; `datid`, `datname`, `pid`,
  `usesysid`, `usename` and `application_name` stay visible to everyone, also as
  PostgreSQL does. Masking follows the authenticated ROLE and never the database name,
  and deliberately so: the database in a startup packet is chosen by the client, and the
  reserved names (`postgres`, `heliosdb`) are accepted from everyone and bind no tenant,
  so a per-tenant row filter would be bypassed by reconnecting with `dbname=postgres`.
- A session still sees its own row in full, including the
  `... WHERE pid = pg_backend_pid()` self-join every pool, health check and test suite
  writes, and a destroyed session still leaves the view immediately.

### Fixed — the MCP SSE session table is per database, and a live session id cannot be seized

- **One MCP mount's client could terminate another mount's client's SSE stream.** The
  HTTP+SSE transport kept one `static SESSIONS: DashMap<String, Session>` keyed by the
  session id ALONE, and that id is client-supplied (`GET /mcp/sse?session=<id>`).
  Registration was a bare `insert`, so the second use of an id dropped the incumbent
  `Session` — and with it the only `UnboundedSender` feeding that client's response body,
  which ended the stream. With two `mcp_router()`s in one process, on different databases
  and possibly different authenticators, a client of either could do that to a client of
  the other. The table is now keyed by `(StorageEngine::instance_id, session id)`, the
  same per-engine identity `mcp::result_cache` already uses. (sprinter f469f178aa29)
- **Progress notifications no longer cross databases.** While the namespace was shared,
  `POST /mcp` on one mount resolved the other mount's session and streamed its
  `notifications/progress` there. That payload is not row data, but `helios_graphrag_search`
  puts the caller's own query text and its hit count in the event's `message` field — query
  text and result cardinality, delivered to an unrelated client on an unrelated database.
- **A client-chosen session id is a request, not a claim.** The SSE handshake is only
  `Scope::Read`-gated, so within one mount any authenticated reader could name another
  client's id and take its stream over by the same `insert`. A requested id is now granted
  only when no LIVE session holds it; otherwise a fresh UUID is minted and announced in the
  `endpoint` event, exactly as for a client that sent no `?session=` at all. Liveness, not
  prior use, is the test — a client reconnecting after its stream died still gets its id back.

### Fixed — `join_memory_limit_mb` is per database

- **Opening a second database no longer re-caps the first one's joins.**
  `[performance] join_memory_limit_mb` has exactly one writer (the `EmbeddedDatabase` open
  path) and no `SET`, so it is engine configuration — but it lived in a process-global
  `static` that every open overwrote. Open A with 4096 MB, then B with the 1024 default, and
  A's large analytic join started failing `Join exceeds memory limit (1024 MB)` for no
  reason A's operator could see. The cap now comes from the engine the query runs against
  (`StorageEngine::config`, which already carried the same `[performance]` section); the
  global remains only as the fallback for a storage-less `Executor`. The
  `HELIOSDB_HASH_JOIN_MEM_MB` override and the error text are unchanged.
  (sprinter f469f178aa29)

### Unchanged by design — the diagnostic census toggles stay process-wide

- `[performance] lock_census`, `write_volume_stats` and `copy_phase_stats` were examined
  under the same item and **deliberately left as process-globals**. Their counters are
  process-wide aggregates by construction — `heliosdb_write_volume` and
  `heliosdb_copy_phase_stats` are served by executors that take no `StorageEngine` at all,
  because the recording sites are storage funnels with no engine identity in reach — and the
  flag decides only whether a diagnostic counter moves, never a query's result. Scoping the
  flag per engine while the counters stayed shared would yield a partially attributed
  aggregate, strictly worse than the documented last-config-wins.
  `tests/process_global_residue_i4.rs` pins that verdict so a later sweep does not "fix" it
  for symmetry with the join cap.

### Fixed — savepoints belong to their transaction, and reach the extended protocol

- **One connection can no longer `RELEASE` or `ROLLBACK TO` another connection's
  savepoint.** `EmbeddedDatabase.savepoints` was ONE `Arc<RwLock<Vec<SavepointState>>>` per
  database handle, shared by the global `BEGIN` slot, the RAII `begin_transaction()` handle
  and every wire session at once, and both `RELEASE` arms and both `ROLLBACK TO` arms
  resolved the name with an `rposition` over it. Connection B rolling back to a name only
  connection A had established restored **B's write set from A's snapshot**, discarding B's
  own staged rows. The stack now lives on `storage::Transaction`
  (`SavepointEntry`), so two sessions may hold savepoints with the same name at the same
  time and neither can see the other's. (sprinter 37a5968e7698)
- **A savepoint no longer survives its transaction.** Nothing cleared the stack at COMMIT or
  ROLLBACK — only the handle's `Drop` did, and `abort_global_slot_locked` said so in as many
  words. So `BEGIN; SAVEPOINT s; ROLLBACK; BEGIN; ROLLBACK TO SAVEPOINT s` succeeded and
  injected the **dead** transaction's write-set snapshot into the live one. PostgreSQL
  destroys savepoints at COMMIT and at ROLLBACK; living on the transaction makes that
  automatic, with no clear site to forget. An existing test asserted the old behaviour
  ("KNOWN BUG: savepoint stack not cleared on ROLLBACK; old savepoints leak") and has been
  inverted.
- **A name that is not established in the CURRENT transaction is `3B001
  invalid_savepoint_specification`**, with PostgreSQL's own wording
  (`savepoint "s1" does not exist`). It used to be `Savepoint 's1' does not exist`, which the
  wire's classifier read as a generic "does not exist" and reported as an **undefined table**
  — JDBC and Prisma branch on 3B001 to decide whether a nested transaction is still
  retryable.
- **`SAVEPOINT` / `RELEASE` / `ROLLBACK TO SAVEPOINT` work over the extended query
  protocol.** `execute_plan_with_params_inner` lumped the savepoint family in with
  BEGIN/COMMIT/ROLLBACK and refused all six with "transaction control statements must go
  through the session API" whenever a session transaction was attached — which is every
  Parse/Bind/Execute a driver sends inside `BEGIN`. Prisma nested transactions and JDBC
  `Connection::setSavepoint` could not run at all. A savepoint is not a transaction
  *boundary*, so it is now resolved against the session's own transaction; the three
  boundaries are still refused. Both families run the SAME three bodies, so a savepoint taken
  on the simple-query path is a valid target on the extended path and vice versa.
  (sprinter afed6c8e8d1d)
- **`ROLLBACK TO SAVEPOINT "my sp"` is classified again.** A double-quoted savepoint name
  containing whitespace tokenizes as `"my` + `sp"`, and `classify_transaction_control`
  rejected it as trailing junk — so such a savepoint was not recognised as the sanctioned way
  out of an aborted block (HDB-008) and was tagged `OK 0` instead of `ROLLBACK`.

### Fixed — `CREATE TEMPORARY TABLE` no longer creates a permanent, globally visible table

- **`TEMPORARY` was parsed and then discarded.** The table landed in the shared catalog:
  visible to every other connection, and surviving the session that created it. Two
  connections running the same `CREATE TEMPORARY TABLE tmp_work (…)` collided on the second,
  and a disconnect leaked the table permanently. Temporary tables are now owned by the
  backend that creates them — registered against the creating backend's pid, resolved ahead
  of a permanent table of the same name for that backend alone, invisible to every other
  session, and dropped when the session ends. (sprinter 1703dba8e82d)
- **They are dropped through the documented funnel.** `EmbeddedDatabase::destroy_session` —
  the single path both wire handlers already call from `Drop` to release per-connection
  resources — now also drops that backend's temporary tables, so no new teardown census was
  created for a future change to miss.
- **`UNLOGGED` is untouched, and the item's premise was wrong.** The item paired `TEMPORARY`
  with `UNLOGGED`, but `CREATE UNLOGGED TABLE` does not parse at all in sqlparser 0.53, so
  there was no silently-discarded modifier to fix. It is filed separately as an
  error-quality gap: a generic parse error where PostgreSQL would report
  `0A000 feature_not_supported`.

### Fixed — session-less statements no longer join someone else's transaction

- **A params or prepared statement with no session could commit an embedded application's
  open block.** Wire, REST and MCP callers that execute without a session id fall back to
  the process-global transaction slot, so any of them could run inside — and `COMMIT` or
  `ROLLBACK` — a transaction begun by the embedded application or by another listener. The
  slot now records its owner, and only the owner can see or end it; a non-owner is refused
  with `No active transaction to commit` rather than silently ending work it does not own.
  (sprinter 0d6695bf8a86)
- **Ownership needs two clauses, not just the thread.** Under a `current_thread` async
  runtime — which `#[tokio::test]` is, and which a single-threaded server is — the wire
  handler runs on the very thread that opened the embedded `BEGIN`, so a thread-identity
  check alone would have handed the block straight back. A statement must also be marked
  session-bound.
- **`POST /v1/branches/:name/execute` refuses transaction control.** That endpoint takes
  arbitrary client SQL with no session, which made it both the worst instance of the leak
  and the thing a naive fix would have broken: a REST `BEGIN` would have stranded an
  un-closable transaction in the slot and wedged every later one.

### Fixed — `CALL` runs its procedure body inside the enclosing transaction

- **A `CALL` inside `BEGIN` autocommitted its body.** The body re-entered the engine through
  the top-level `execute()`, outside the caller's transaction, so its writes committed
  immediately and survived a `ROLLBACK` of the very block that invoked it.
  `execute_call_plan` now takes the transaction in hand and runs the body against it.
  (sprinter e4bb83a1afa0)
- **Removing that re-entry would have introduced a staleness bug, and did not.** Result-cache
  invalidation for a `CALL` had been riding incidentally on the re-entry into `execute()`;
  with the body no longer taking that path, `LogicalPlan::Call` is now an explicit
  cache-invalidating plan. The defect was introduced and closed inside the same change,
  found by census rather than by a failing test.

### Unchanged by design — the `session_txn_count` consumers, enumerated

`session_txn_count` is process-wide by construction: one connection sitting in `BEGIN`
answers `true` for every other. The item asked whether each consumer could be narrowed to
the calling session. Four of six are correct as they stand, and the census is recorded on
the predicate itself so nobody has to re-derive it. (sprinter 0823e2fe7603)

- `Drop` (index snapshot + logical-WAL checkpoint at close) **must** stay process-wide: it
  asks "is any transaction's uncommitted state still in flight?", and any session's is
  disqualifying.
- The autocommit **UPDATE / DELETE** fast paths **must** stay process-wide. These are
  version-skipping writes — `update_tuple_fast_with_index_hint` / `…_no_index` overwrite
  `data:` with no `v:`/`v_idx:` pair — so another session's open snapshot has no pre-image
  to resolve back to. The property being protected is OTHER sessions' snapshot isolation,
  so narrowing the gate to "this session" would delete it outright. Fixing this properly
  means making those paths write version history, not moving the gate.
- The **INSERT** fast paths and the COPY fast batch were already closed by task #87 via
  `session_txns_block_fast_inserts`, which adds `&& !time_travel_enabled()`. With
  versioning on, those paths do write the version gate; since `time_travel_enabled`
  defaults to `true`, they are not demoted at all in the default configuration.
- `session_has_open_transaction` uses the counter only as a cheap fast-out in front of a
  per-session probe, and is already per-session.

**The one real change:** `try_transaction_fast_insert_params` was a fourth INSERT sibling
that task #87 missed, still reading the raw process-wide `any_session_txns()`. It now uses
`session_txns_block_fast_inserts` like the other three, for the same reason — the path
stages into the caller's own transaction and writes nothing to storage until that
transaction commits.

### Changed — behaviour (savepoints)

- The ten INSERT/UPDATE/DELETE/COPY fast-path gates that read
  `!self.savepoints.read().is_empty()` now ask the transaction in hand
  (`Transaction::has_savepoints()`), or drop the term where the path provably runs with no
  transaction at all. Any connection's open savepoint used to demote every other
  connection's statements to the slow path; a savepoint can only ever undo writes made by
  the transaction that established it, so the process-wide term was pure
  over-approximation.

### Changed — internal API

- `session::scoped::snapshot_live_backends` now takes the scanning engine's instance id;
  `SessionScopedState::new_for_engine`, `Session::new_for_engine` and
  `SessionManager::new_for_engine` carry it from the `EmbeddedDatabase` that owns them.
  The engine-less `new()` spellings remain for unit tests and stamp
  `scoped::UNATTACHED_ENGINE`, a backend visible in NO database's `pg_stat_activity` —
  the fail-closed direction.
- `AdvisoryLockManager::snapshot` is now `snapshot_for_database(instance_id)`, and
  `AdvisoryContext` carries the database the statement runs against. The scope is passed
  on the context the entry point already builds rather than read back out of an unrelated
  thread-local at use time, so it cannot silently resolve to "no database" and fail open.
- `mcp::session::{register, sender_for, drop_session}` take the mount's namespace
  (`StorageEngine::instance_id`) as their first argument, and `register` now takes the
  client's requested id as an `Option<String>` and RETURNS the id it granted — callers must
  announce the returned id, not the requested one. `session_count_in(namespace)` is added
  beside the process-wide `session_count()`. The public mount API (`McpState`,
  `mcp_router`, `attach`) is unchanged: scoping by the router's database rather than moving
  the table onto the public `McpState` avoided that break.

## [4.40.0] - 2026-09-19

One architectural theme rather than a list of items: **state belonging to a single
session or a single database was being kept in process-global `static`s.** That
shape had already produced six defects across v4.37–v4.39, each found and fixed
individually. This release treats it as one piece of work — a census of all 118
statics in `src/`, a fix for the ones that matter, and the rule written down.

### Fixed — per-session state

- **A connection's tenant is now bound to its session.** `TenantManager::current_context`
  was one `RwLock<Option<TenantContext>>` shared by every connection and thread, and no
  wire handler ever wrote it — its only production writer was the REPL. The tenant is now
  resolved at authentication and bound to the session, with a single resolver
  (session first, process global second) behind all 39 read sites so the embedded API
  and the REPL are unchanged. The binding needed no invention: `database_name_is_valid`
  already resolved a requested database name against tenant names, and v4.38.0 had
  already moved that check to just after authentication. (sprinter 98c88a573a7d)
- **Tenant `max_qps` is now enforced for every execution family.** It previously had one
  charge site, on the simple-query path, so clients that bind parameters — psycopg3,
  JDBC, sqlx, node-postgres, Prisma, Drizzle — were never counted, and neither was any
  READ: the limit was a write limit wearing a query limit's name. The call sites were
  written for v4.39.0 and deliberately **removed before release**, because metering
  against a process-global tenant charges a connection's statements to whichever tenant
  another connection last selected. With the binding in place they are correct, and are
  back. (sprinter d03de7fc3b22)
- **`max_connections` is enforced for the first time.** Its quota check had no production
  caller at all. A session over the limit is now refused with PostgreSQL's own
  **53300 `too_many_connections`** before the ParameterStatus burst, and
  **1040 `ER_CON_COUNT_ERROR`** on MySQL. The check-and-increment is now one locked
  operation — the previous split let N in-flight handshakes all pass at
  `max_connections - 1`, which on a connection limit is precisely the case it exists to
  stop.

### Fixed — per-engine state

- **Sequence state is now per database.** `STORE` (keyed by bare sequence name) and
  `PERSIST` (one `Weak<StorageEngine>`, unconditionally overwritten) were process-global,
  so two `EmbeddedDatabase` instances in one process shared sequence runtimes and a
  persistence handle. A live database's `setval` could resolve to a different database's
  engine, or fail outright with "setval requires storage context". `nextval`'s refill path
  had the same dependency. Both are now scoped per engine. (sprinter d15933f528b0)
- **`CREATE SEQUENCE … START WITH n` returning 1 instead of n is explained and fixed.** It
  was not a `START WITH` defect: the clause parsed correctly all along. The `CREATE` wrote
  to one database's catalog while the following `nextval` resolved against another,
  found no such sequence, and **auto-vivified a fresh start-1 sequence there** — returning
  1 and silently creating a sequence in a database nobody asked about.
  (sprinter 064a59d8fb7c, closed as a duplicate cause of the above)
- **The MCP result cache no longer serves one database's answer to another.** It was keyed
  on `(tool, args)` with the database passed as a parameter, so `heliosdb_list_tables`
  answered for database A returned A's tables to a caller asking about B for the next five
  minutes.
- **The code-graph AST-index registry is keyed per database.** Same-name declarations
  silently overwrote each other, and a database that had declared no index could start
  materialising `_hdb_code_*` tables because an unrelated database declared one on a
  same-named table.
- **`UserId` is unique across both constructors.** `User::new` and `User::new_passwordless`
  each had their own function-scope counter, so the first user from each minted `UserId(1)` —
  and session lookup and quota enforcement key on that id. Latent only because one
  constructor has no production caller.

### Added

- `StorageEngine::instance_id()` — a per-construction `u64`, never reused. Deliberately a
  counter rather than a pointer address: a recycled allocation would let a new engine
  inherit a dead one's entries.

### Changed — behaviour

- **A wire connection to a `SharedSchema` tenant with row-level security policies is now
  filtered.** It was not before, because the RLS gate consulted a slot no wire handler
  wrote. This is the intended effect and the largest behaviour change in the release.
  Databases created by `CREATE DATABASE` use `DatabasePerTenant` and are unaffected.
- **`register_tenant` and `CREATE DATABASE` no longer assign the `"free"` plan**
  (`max_qps: 10`, 5 connections). With metering live that cap would have applied silently
  to every database created without an explicit plan. They now use the default plan, which
  is what the rest of the type already means by "no plan specified".
- A tenant-bound connection gives up the autocommit fast paths and the result cache, both
  of which are gated on the absence of a tenant context. Connections to the reserved
  `heliosdb` / `postgres` names are unaffected.

### Documented

- The rule, stated where the next author writing per-statement state will actually read it —
  directly above the `thread_local!` block in `src/lib.rs`, on top of the canonical correct
  examples. A `static` may hold process-wide state only when the value is genuinely
  process-wide: compiled regexes, CPU feature detection, env-var kill switches read once,
  monotonic counters. Anything scoped to a session or an engine belongs on that session or
  that engine. It cites all six defects this shape has already produced, lists the three
  sanctioned mechanisms in preference order, and ends with the operational test — *write down
  who writes it and who reads it; if those can be different sessions or different databases,
  it is the wrong place.*
- Six of thirteen audited statics were classified **legitimately process-wide** and left
  alone, with the reasoning recorded: the HA state and topology registries describe the node
  rather than a database, the partition-id allocator is per-thread, and the transaction and
  backend-pid counters exist precisely to be unique within the process.

### Known follow-ups (filed)

- `564e9ac1d762` — advisory locks are not scoped per database, so two databases share one
  lock table. Every ORM hardcodes the same migration-lock key (Prisma uses `72707369`), so
  one database's migration blocks another's indefinitely. The module header also claims
  PostgreSQL shares advisory locks across databases; it does not — `MyDatabaseId` is part of
  the lock tag.
- `32ed4b9e0002` — `pg_stat_activity` lists every database's backends, disclosing usename,
  application_name and client_addr across databases.
- `f469f178aa29` — the MCP SSE session namespace is process-global and its session id is
  client-chosen; per-engine config statics (`join_memory_limit_mb` and family) are
  last-writer-wins across databases.
- `0a67a0637345` — `CREATE SEQUENCE … START WITH n` is silently ignored when the sequence
  already exists, so one stray `nextval` on a not-yet-created name permanently poisons a
  later explicit `START WITH`.
- MySQL `USE <db>` is acknowledged but switches nothing; duplicate tenant names are possible;
  `src/multi_tenant/` is a second, dead tenancy subsystem referenced by nothing outside itself.

## [4.39.0] - 2026-09-18

Eleven backlog items plus one defect found while gating them. Five close silent
data-corruption or cross-connection-leak paths; two of those were introduced or
widened by earlier releases, and this notes which.

### Fixed — storage and index integrity

- **A NULL primary key of any declared type was overwritten with an integer row id.**
  The SERIAL/IDENTITY auto-fill gated on `col.primary_key` alone, so a `TEXT` (or UUID)
  primary key receiving NULL got an `Int8`. The row then disagreed with its own schema and
  became **unfindable by point lookup while a full scan still returned it**, because the ART
  index encodes the key at the integer's width. Now gated on the column's declared type;
  a NULL into a non-integer primary key raises **23502**. Seven fill sites, not the five
  originally identified — the params family has a second staged-INSERT arm and a RETURNING
  mirror. Note this reproduces only via a table-level `PRIMARY KEY (c)`: the inline spelling
  sets `not_null` and was already caught. (sprinter f32ba64c00a7)
- **`begin_transaction().rollback()` never replayed the ART undo log**, so a rolled-back
  PK-moving UPDATE left the index permanently disagreeing with committed data — every point
  lookup, FK probe and index-driven plan missed a row a full scan found. The RAII handle now
  owns a per-transaction undo slot, replayed on rollback and dropped on commit. The session
  transaction path was verified already correct; the two now agree. (sprinter 8a9b60eeef87)
- **Concurrent autocommit statements shared ONE process-global ART undo log.** A refused
  statement's rollback drained and replayed the *whole* log — including a committed
  statement's entry — stripping that row's key out of a UNIQUE tree and letting a duplicate
  land. The mirror case discarded an in-flight statement's entries on someone else's commit,
  leaving phantom keys. All four session-less wrappers now claim their own slot; only the
  global `BEGIN` transaction, which genuinely owns it, still uses the shared log. Found by a
  regression test in this release, not reported. (sprinter beefd0d3d069)
- **Uniqueness pre-check and index insert are now atomic.** The check took a read lock and
  released it before the row was written, so two concurrent INSERTs could both pass and both
  store — a real duplicate, with the loser's index entry merely refused afterwards. The
  enforcing tree is now the arbiter: entries are claimed before the row is written and given
  back if it fails. Covers all four storage funnels, both `lib.rs` Insert arms and the COPY /
  multi-row batch. Net faster — the separate pre-check is gone, and the write lock that
  already ran now simply runs earlier. (sprinter 5a78b8288153)

### Fixed — DDL constraint integrity

- **`ALTER TABLE … ADD COLUMN … UNIQUE / PRIMARY KEY / CHECK` silently discarded the
  constraint.** The column appeared, the constraint did not, and no error was raised. UNIQUE
  was worse than unenforced — it was *restart-dependent*, since the reopen path mints an index
  from the column flag, so the same statement was unenforced before a restart and enforced
  after it on the same data. Now desugared with validate-all-first atomicity.
  `ADD CONSTRAINT … CHECK`, which previously hard-errored as unsupported, is wired in the same
  pass. (sprinter 885ffe24eab6)
- **`RENAME COLUMN` / `DROP COLUMN` never updated constraint records.** A table-level UNIQUE
  stopped being enforced — and not only after a restart, as filed: index entries resolve by
  exact column name on every probe, so the rename un-enforced it in the same process. Orphaned
  CHECK and FK records were worse still, turning into hard write blocks on the whole table.
  Column DDL now rewrites every constraint record naming the column — UNIQUE, PRIMARY KEY,
  FOREIGN KEY on both sides, and CHECK bodies — or refuses where rewriting is genuinely
  ambiguous. Four duplicated executor arms were collapsed into one body each so this cannot be
  half-fixed again. **No reopen-time repair and no write block was added**: a database already
  carrying an orphan opens exactly as before. (sprinter 0f258ed23d13)

### Fixed — session isolation

- **`SET` wrote a process-global registry.** `SET statement_timeout = 1` from any connection
  cancelled *every other connection's* queries; `SET bulk_load_mode = on` flipped a storage
  flag for everyone. User-settable GUCs now live on the session, with a documented rule for
  what stays server-level: a parameter is server-level only if process-wide machinery consumes
  it on behalf of sessions other than the one that set it. Reading the statement timeout is now
  one relaxed atomic instead of a string allocation and a lock. (sprinter a3077a3f68d8)
- **`currval()` was process-scoped.** Connection A's `nextval` set connection B's `currval`, so
  a client recovering the id it just inserted could be handed another tenant's. It is now
  session-scoped alongside `lastval()`, which shipped correctly in v4.38.0 — the two no longer
  disagree about what "this session" means. (sprinter 7903b7111cb4)

### Fixed — driver compatibility

- **The extended protocol advertised parameter OID 0 for every inferred parameter**, sending
  tokio-postgres, sqlx and Prisma into an unbounded TYPEINFO recursion and a client stack
  overflow. Parameter types are now inferred from the plan (a comparison or assignment against a
  typed column yields that column's OID, including 26 for catalog oid columns), and `705`
  (`unknown`) is advertised where PostgreSQL itself would decline rather than guessing — a wrong
  OID makes the client encode in the wrong wire format. **Eight tests that had been `#[ignore]`d
  because of this now run and pass.** (sprinter 6ac716be10ea)
- `nextval`, `currval` and `setval` now declare `bigint`. Only `lastval` was given a declared
  type in v4.38.0, so the extended protocol described the other three as `text` and a
  binary-format client failed with 22P03 on a correct answer.

### Fixed — statement atomicity on the MySQL wire

- **A statement failing part-way inside a MySQL transaction left its earlier rows staged**, and
  because that listener keeps MySQL's statement-level semantics (a failed statement does not
  abort the block), those rows were committed by the following `COMMIT`. An implicit
  per-statement savepoint now rolls back exactly that statement. Applied at the listener only:
  the PostgreSQL and embedded paths already fail closed, and hooking it deeper would tax the
  `BEGIN; N × INSERT; COMMIT` path. 222 lines of dead upsert code, hidden by a crate-level
  `allow(dead_code)`, were removed. (sprinter 5b70b7ac5513)

### Changed — behaviour

Statements that previously succeeded, or failed differently, now behave as PostgreSQL does.

- A NULL into a non-integer PRIMARY KEY raises **23502** instead of storing an integer.
- `currval()` on a sequence this session never advanced raises **55000** instead of returning
  `0`. Nothing in the corpus relied on the `0`; this was audited before the change.
- `ADD COLUMN … PRIMARY KEY` is refused on a table that already has one (**42P16**) or that
  holds rows. A second primary-key flag would make the reopen path derive a *composite* key —
  a different table than the one shut down.
- `DROP COLUMN` refuses when another table's foreign key depends on the column, unless
  `CASCADE`.
- A tenant quota refusal reaches clients as **53400** `configuration_limit_exceeded` (MySQL
  **1226**) instead of **XX000** `internal_error`. Connection poolers read XX000 as a broken
  backend and evict a healthy connection over it. This also covers storage-quota refusals.
- `SET statement_timeout` / `work_mem` / `bulk_load_mode` and the planner switches now affect
  only the connection that issued them.
- Under a genuine write race, an `INSERT … ON CONFLICT DO NOTHING` whose row passes the
  interception probe but is then refused by the index claim now raises rather than skipping.
  Fail-closed and strictly better than storing the duplicate, but it is not PostgreSQL's retry
  semantics.

### Known follow-ups (filed)

- **`d03de7fc3b22` — tenant `max_qps` remains unenforced for the params/extended-protocol
  family.** The metering expansion was written, ran, and was deliberately **removed before
  release**: `TenantManager::current_context` is one process-global slot that no wire handler
  ever sets, so metering every family would charge a connection's statements to whichever
  tenant another connection last selected, and would break embedded callers that do set a
  context (the default plan is 10 QPS). That is enforcement that is wrong rather than absent.
  The prerequisite is a `SessionId -> TenantId` binding, which does not exist. Only the SQLSTATE
  classification above shipped. Pinned by tripwire tests that fail if metering is re-enabled.
- `671743292162` — the vector type OID still cannot leave TEXT on the wire. Fixing parameter
  OIDs removed the recursion, but a second blocker survives it: the driver's TYPEINFO query must
  now *succeed*, and it reads `typtype`/`typelem` as `char`/`oid` while Nano declares those
  catalogue columns `Text`/`Int4`. The prerequisite is a `DataType` change, not a wire change.
  A test asserts the blocker still stands and fails when it lifts.
- `max_connections` is entirely unenforced — its quota check has no production caller at all —
  and `max_storage_bytes` has the same one-family gap `max_qps` has.
- The in-repo trigger body is never executed (`create_trigger_to_plan` builds an empty body), so
  `CREATE TRIGGER` succeeds and fires machinery that has nothing to run.

## [4.38.0] - 2026-09-18

Seventeen backlog items in one release, spanning storage/DML correctness, executor
semantics, both wire protocols, session introspection, and tenant limits. Two of the
fixes close silent data-corruption paths.

### Fixed — storage and DML correctness

- **Fast DELETE and fast UPDATE could destroy or rewrite the WRONG ROW** when another
  open transaction had moved a primary key. The PK ART index is maintained eagerly, so an
  uncommitted `UPDATE t SET id = 99 WHERE id = 2` already points key 99 at the row that
  still holds `id = 2` in committed storage. The `pk_only_delete` shortcut resolved the row
  id from that index and deleted `data:{table}:{row_id}` without ever reading the row, and
  the fast UPDATE paths resolved their target the same way. Both now decline to the planner
  (which re-evaluates the predicate per tuple) while any transaction has staged an index
  removal for the table, and verify that a fetched row actually carries the probed key.
  Switching to the "non-shortcut" arm would not have been a fix: it resolves through the
  same index-as-truth lookup and materialises the same wrong row. Silent, and it survived
  the other transaction rolling back. (sprinter 79efe5ebda6e)
- **Multi-row params INSERT in autocommit is now atomic.** A `INSERT … VALUES ($1,…),($4,…)`
  over the extended protocol that violated UNIQUE on row N kept rows 1..N-1; PostgreSQL
  fails the whole statement. Multi-row params INSERTs now run in an implicit statement
  transaction, mirroring the text family's existing mechanism. Single-row fast paths are
  unchanged, and `ON CONFLICT` is deliberately excluded (its DO UPDATE leg writes outside
  the write set). Prisma `createMany` and portal batch inserts hit exactly this shape.
  (sprinter 6780488554df)
- **`create_pk_index` no longer evicts an existing index of the same name.** Every insert
  into the database-global index map now goes through one non-clobbering choke point that
  refuses or mints a free name. The consequence was worse than a lost index: the evicted
  index stayed listed in `table_indexes`, and `on_insert` resolves a table's indexes from
  that list without re-checking the owner, so writes to one table wrote keys into another
  table's PRIMARY KEY tree and raised false 23505s. (sprinter 3f8e05a39baf)

### Fixed — executor and SQL semantics

- **`HAVING <agg> > $1` no longer returns zero rows on the params family.** The HAVING
  evaluator was built with an empty bind vector, so `$1` raised "Parameter $1 not provided",
  and the filter's catch-all arm swallowed that error as "row does not qualify" — a
  successful, empty result. Parameters are now threaded, and an evaluation error propagates
  instead of being absorbed. Fixed at both HAVING sites: the aggregate operator and the
  aggregate-pushdown twin in the executor. `Evaluator::new` was audited across the executor;
  window-function arguments were found to have the same missing-parameters shape and are now
  threaded too. (sprinter a3a6cc7c59d6)
- **A foreign key must now reference a PRIMARY KEY or UNIQUE column set**, raising 42830
  rather than accepting a constraint with undefined semantics. Matching is by column SET, as
  in PostgreSQL. (sprinter fb9aec923da8)
- **A list-less composite `REFERENCES` binds the parent key in DECLARED order**, not schema
  order. `PRIMARY KEY (b, a)` on a table whose columns are `(a, b)` previously bound a
  list-less FK to `(a, b)` — a silent transposition. The declared order was already
  persisted; `Catalog::primary_key_columns` simply never read it. (sprinter b9aa53f0e6ca)
- **`ALTER TABLE … RENAME TO` / `SET SCHEMA` now repoint inbound foreign keys** from other
  tables. Only self-references were rewritten before, so after renaming a parent the child's
  FK named a table that no longer existed — which refused VALID child inserts, not merely
  invalid ones. (sprinter 6d501be6013f)

### Fixed — PostgreSQL wire

- **The database/tenant name is no longer validated before authentication.** An
  unauthenticated peer could enumerate tenants one connection at a time, since a nonexistent
  name got a FATAL with zero authentication messages while a valid one got the full
  SCRAM/cleartext exchange — and libpq defaults `dbname` to the user name. Validation now
  runs after authentication, where PostgreSQL does it (`InitPostgres`, after
  `PerformAuthentication`), and the SQLSTATE is corrected from 08P01 to **3D000**
  (`ERRCODE_UNDEFINED_DATABASE`). An explicitly empty `database` now means "absent", as in
  PostgreSQL. (sprinter c5afe5e41eac)
- **HNSW vector indexes are now visible in the catalog**: `pg_class`, `pg_index`, `\d`,
  `\di`, and the `relhasindex` flag that gates psql's index-list query. They live in a
  separate registry from ART indexes, which every catalogue surface walked. Plain
  `CREATE INDEX` btree indexes were missing from `\d`/`\di` for the same reason and are
  fixed in the same pass. (sprinter cec8ab163448)

### Fixed — MySQL wire

- **Backtick-quoted identifiers are no longer stripped**, closing an identifier-injection
  route where a backticked name carrying SQL was spliced in as code. Plain identifiers are
  still emitted bare (preserving case-folding and WordPress compatibility); anything else is
  double-quoted with `""` doubling. `translate_backticks` is gone — no code path strips a
  backtick, and none can reach the parser. Also closed: an unterminated backtick, and
  doubled backticks now form one identifier. This required fixing
  `split_sql_respecting_quotes`, which did not track double quotes — without it the fix
  would have been cosmetic, since a quoted identifier could still split into two statements.
  (sprinter ecc77a75df2b)
- **An apostrophe inside a double-quoted identifier or a `/*! */` executable comment no
  longer opens a phantom string.** Every `"…"` is treated as an opaque region by the escape
  pass, and `/*! … */` is stripped inside the masker so no unmasked text can carry a quote.
  Version-gated `/*!50100 … */` semantics are unchanged. (sprinter 948023755a35)

### Added — session introspection

- **`LASTVAL()`**, matching PostgreSQL exactly: the value most recently returned by
  `nextval` in the CURRENT session, 55000 `lastval is not yet defined in this session` when
  undefined, never 0 or NULL, and never another session's value. SERIAL/IDENTITY inserts
  update it too — they draw from the row-id allocator rather than the sequence store, so
  hooking only the evaluator would have left the actual use case dead. Every DB-API driver's
  `cursor.lastrowid` builds on this. (sprinter 6dc0cc115db9)
- **`pg_backend_pid()`** — a stable, per-connection identifier, with `pg_stat_activity`
  reporting the same value so a client can join on it. `pg_stat_activity` did not resolve
  from SQL at all before this; it was declared only in a registry nothing routes to.
- **`application_name`** as a real session GUC: `SET` / `RESET` / `SET LOCAL`, `SHOW`,
  `current_setting()`, both executor families, both wires, honoured from the PostgreSQL
  startup packet, and surfaced in `pg_stat_activity` and audit capture.
  (sprinter f4f5d450e816)

### Fixed — locking and tenant limits

- **`LockGuard` now refcounts re-entrant acquisitions.** The first drop released the holder
  even when the transaction held N guards — latent today only because a session transaction
  parks all guards until commit. `LockGuard`'s derived `Clone` was the same fail-open by
  another door and is now hand-written. (sprinter 68b70030ba28)
- **`test_deadlock_detection_simple` is deterministic.** It raced a 50 ms sleep and asserted
  a specific deadlock victim; neither is a property of the lock manager. It now registers
  the waiter synchronously and asserts exactly one of the two acquires fails, plus that the
  cycle was broken. (sprinter fab4dd25bf29)
- **Tenant `max_qps` is a rate again, not a lifetime quota.** The windowing machinery
  existed but nothing ever started it — `start_qps_reset_task()` and
  `reset_all_qps_windows()` had zero callers — so a tenant got `max_qps` statements for the
  life of the process. The window is now evaluated lazily inside the quota check, which is
  correct on the embedded path too (it never starts a tokio task) and cannot be starved.
  Window length is configurable via `[resource_quotas].tenant_qps_window_ms`, default 1000.
  Both public reset functions keep working. (sprinter c837352dabef)

### Changed — behaviour

These change results for statements that previously succeeded or silently returned nothing.

- `CREATE TABLE … REFERENCES parent(non_unique_col)` was accepted and is now rejected
  **42830**. One existing test asserted the old acceptance; it pinned GH#27's scope (the
  42704 defaulting rule stops at an explicit list) rather than a deliberate divergence, and
  now asserts the refusal.
- `HAVING` over a shape the rewriter does not recurse into (e.g. `CASE WHEN count(*) > 1 …`)
  previously returned a silently-empty result and now returns an explicit error. Every
  `HAVING` in the repository was censused before accepting this; an error beats a silent
  empty result.
- PostgreSQL startup: a nonexistent database now yields **3D000** after authentication
  rather than 08P01 before it.

### Verified — no change needed

- `84ac05bd69c4` RETURNING residuals: expression items are already typed from the catalog
  and an unknown column is already refused 42703 on every route, both closed by the earlier
  `ReturningProjection` rework. `Describe(Statement)` reporting text format codes is **not a
  bug** — PostgreSQL's `exec_describe_statement_message` passes a NULL formats array because
  no portal exists yet. Pinned by test rather than closed on a source reading.

### Known follow-ups (filed)

- `f32ba64c00a7` — a NULL primary key of any declared type is overwritten with an integer
  row id, so a TEXT primary key gets an `Int8` and the row becomes unfindable by point lookup.
- `8a9b60eeef87` — the RAII `begin_transaction().rollback()` never replays the ART undo log,
  leaving the index permanently diverged from committed data after a rolled-back PK move.
- `7903b7111cb4` — `currval()` is process-scoped, so one connection's `nextval` sets
  another's `currval`; `LASTVAL()` deliberately does not copy this.
- `d03de7fc3b22` — `max_qps` is unenforced for the params/extended-protocol family:
  `record_query` has a single caller on the simple-query path. The windowing fix above makes
  the window correct; it does not make the limit apply to bound-parameter traffic.
- `deada0f71df8` — the extended protocol defers RETURNING-bind refusals (42703/42803/42P20)
  to Execute where PostgreSQL raises them at Parse. Fail-closed either way; moving one
  SQLSTATE without the other two would make the protocol internally inconsistent.
- `9e61e79d87ca` — the predicate-pushdown write path has zero callers two levels up, so
  bloom filters and zone maps are never populated and `scan_with_pushdown` always runs with
  empty prune structures.

## [4.37.0] - 2026-09-18

20 low-effort sprinter backlog items, one release: DDL validation gaps, join-semantics regression
coverage (2 already fixed by GH#29, reinforced here), PostgreSQL wire hygiene, MySQL wire hygiene,
storage/transaction correctness, and CI execution of the internal-tests tier.

### Fixed — DDL validation gaps

- `FOREIGN KEY (nosuch) REFERENCES p(id)` on a column that does not exist on the child table is now
  refused at `CREATE TABLE` / `ALTER TABLE ADD FOREIGN KEY` time instead of silently accepted.
- Table-level `PRIMARY KEY (nosuch)` naming a nonexistent column is now a hard error (`42703`) instead
  of being silently ignored.
- `ALTER TABLE ADD FOREIGN KEY` with a constraint name that already exists on the table is refused
  (`42710 duplicate_object` on the PostgreSQL wire) instead of registering a second constraint under
  the same name.
- `UPDATE t SET serial_col = DEFAULT` is refused (`0A000 feature_not_supported`) instead of silently
  substituting NULL for the column's next sequence value.
- `stored_duplicate_error` no longer relabels every enforcing-index insert failure as `DuplicateKey`;
  `NullPrimaryKey` and other internal errors now pass through unchanged, and two `ON CONFLICT DO
  UPDATE` / bulk-insert swallow sites that logged a stored-row refusal only at `debug` now report it
  through the same index-maintenance-failure path as every other caller.

### Fixed — join semantics regression coverage

`JOIN ... USING (col)` / `NATURAL JOIN` lowering and outer-join residual-predicate evaluation across
all three execution pipelines (text-SQL, bound-params, and `query_params_with_schema`) were already
fixed by the GH#29 campaign (`24e77cf`); this release adds the regression tests these two backlog
items asked for so the fix cannot regress silently, plus a fix for bare `SELECT *` over a join with
duplicate column names, which used to read the first matching slot for every occurrence of a
duplicated name instead of each join side's own column.

### Fixed — PostgreSQL wire hygiene

- The Unix-socket listener — the only listener without a connection-count semaphore — now enforces
  the same cap as the TCP listener, and the socket file is created `0o700` instead of world-writable
  `0o777`.
- Every unimplemented statement kind used to answer the generic `XX000 internal_error`, which poolers
  (PgBouncer, pgpool) read as "this backend is broken" and may respond to by dropping the backend; it
  now answers `0A000 feature_not_supported` naming the statement kind (and, where there is exactly
  one, the object) instead of leaking the raw parser AST into the user-facing message.
- `SHOW <unknown parameter>` now answers `42704 undefined_object` instead of an empty string.
- The idle-session deadline used to be armed between pipelined extended-protocol messages before
  `Sync`; PostgreSQL only arms it after `ReadyForQuery`. A `FATAL` teardown write triggered by an
  idle-timeout expiry is now bounded by its own write budget instead of the read budget that just
  expired (which could be hours).
- `SslMode::VerifyCA` / `VerifyFull` now actually verify the client certificate against the configured
  CA (`WebPkiClientVerifier`, mirroring the MySQL listener's `feat/pqc-hybrid-tls` implementation)
  instead of accepting any client certificate as a no-op.

### Fixed — MySQL wire hygiene

- `SHOW VARIABLES` / `@@wait_timeout`, `@@interactive_timeout`, `@@net_read_timeout` and
  `@@net_write_timeout` used to answer MySQL's stock `28800` / `30` regardless of the server's actual
  `idle_session_timeout`, and `SHOW VARIABLES` did not list them at all; they now report the
  configured budget (rounded up to MySQL's minimum of `1` for a sub-second budget, `31536000` when no
  budget is configured — MySQL has no `0 = disabled` spelling).
- `query_last_serial_id` — the `SELECT MAX(pk) FROM t` probe behind `LAST_INSERT_ID()` — used to splice
  the table and PK-column names into its SQL unquoted, so a reserved-word table name or a
  case-preserving quoted PK column made the probe a parse error on every insert; both identifiers are
  now quoted. Fixing this surfaced a second, independent bug in the MySQL-to-PostgreSQL translator:
  `CREATE TABLE t ("Id" INT, ...)` misread the double-quoted column name as a MySQL string literal
  (the same `(`/`,` heuristic that opens a string after `VALUES(` or `IN (` fired on the CREATE
  TABLE column list's opening paren too), silently converting it to `'Id'` and producing a parse
  error; the translator now recognises a CREATE TABLE's top-level column/constraint list and never
  treats a `"` there as a string delimiter.
- `COM_RESET_CONNECTION` correctly rolling back the engine transaction (not just the handler's
  in-memory flag) is now pinned by a regression test so it cannot regress silently.

### Fixed — storage / transaction correctness

- `Transaction::new` and `Transaction::new_with_session` used separate `TXN_COUNTER` statics, both
  starting at 1 — lock ownership is keyed by transaction id, so an embedded transaction and a session
  transaction could be assigned the same id. Both constructors now share one counter.
- `PredicatePushdownManager::remove_table` had zero callers: `DROP TABLE` and `TRUNCATE` never purged
  a table's bloom filters / zone maps, so a surviving structure could keep pruning rows against
  pre-drop/pre-truncate contents once the table name was reused or new rows were inserted. Both
  `DROP TABLE` (including cascaded partition children) and `TRUNCATE` now purge these structures —
  `TRUNCATE` has two independent code paths (`ddl::handle_truncate` and the in-transaction text arm
  that every autocommit statement actually routes through) and both are now fixed.
- `ha_integration`'s streaming tests shared one gitignored relative `./data/wal` directory across
  parallel test processes, tearing each other's WAL segment metadata (`WalStore::init` panicking with
  "range start is greater than range end in BTreeMap"). Every WAL-backed HA test now gets its own
  temp-directory-backed `WalStoreConfig`; proven stable under two consecutive full-suite runs with
  default parallelism.

### Changed — CI

- The `internal-tests` feature tier (15 gated test targets) was only ever compile-checked in CI
  (`feature-gated-compile`); a new scheduled/tag-triggered job now executes it, matching the resource
  shape and empty-suite tripwire already used by the integration-smoke tier.
- `push:` now triggers on `v*` tags (previously it did not, despite `integration-full`'s own comment
  claiming it ran on release tags).

### Regression coverage

`tests/ddl_validation_batch_a.rs` (4), `tests/join_semantics_batch_b.rs` (11),
`tests/pg_wire_hygiene_batch_c.rs` (6), `tests/mysql_wire_hygiene_batch_d.rs` (6),
`tests/storage_txn_tls_batch_e.rs` (4), plus additions to `tests/postgres_ssl_tests.rs` (4) and
`tests/kanttban_quirks_v3_28.rs`; `cargo test --lib` 2703 passed / 0 failed.

### Known follow-ups (filed to the backlog)

- Trigger bodies are always empty at creation time (`Planner::create_trigger_to_plan` hardcodes
  `body = vec![]`), so the destamp-before-persist fix for a trigger's derived-table alias is currently
  a no-op — the real bug is upstream of it.
- `PredicatePushdownManager`'s write path (`initialize_table` / `index_row` / `register_bloom_filters`
  / `register_zone_maps`) has no callers anywhere; the leak fix in this release is correct, but the
  feature may not be populating structures in production at all.
- `NATURAL JOIN` / `JOIN ... USING` still does not merge the shared output column into one slot, and
  a `NATURAL JOIN` with no common column errors instead of degenerating to a cross join (PostgreSQL
  parity, deliberately out of scope this release).
- The `ha_integration` streaming-tests CI skip (`--skip ha_tests::streaming_tests`, 4 documented
  locations) is left in place: this release's fix is proven stable locally under two consecutive
  full-parallelism runs, but the documented skip exists for a separate filed constrained-CI-runner
  hang, not verifiable from this host. Candidate for a dedicated controlled removal.

## [4.36.0] - 2026-09-17

Post-quantum hybrid TLS (X25519MLKEM768) for both wire protocols, and MySQL wire TLS itself — MySQL
previously had none.

### Added — post-quantum hybrid key exchange for PostgreSQL and MySQL TLS

- Both TLS listeners now offer the `X25519MLKEM768` hybrid post-quantum key-exchange group
  (draft-ietf-tls-ecdhe-mlkem) alongside classical groups, through a shared `protocol::tls_provider`
  rustls `CryptoProvider`. This is key-exchange only — it protects today's TLS traffic against
  "harvest now, decrypt later"; certificate signatures remain classical (RSA/ECDSA). ML-DSA
  certificate signing is explicitly out of scope and not scheduled for any release.
  `docs/guides/authentication.md` documents the threat model this does and does not cover.
  On by default once TLS is enabled, matching the default-on posture of AWS, MySQL 26.7 and
  CockroachDB's "quantum-ready TLS"; disable per-listener with `tls_post_quantum = false` /
  `--tls-post-quantum false` (PostgreSQL) and `mysql_tls_post_quantum = false` /
  `--mysql-tls-post-quantum false` (MySQL).
- The negotiated key-exchange group is now queryable per connection: `SHOW ssl_key_exchange` on the
  PostgreSQL wire, and `Ssl_kx_group` (`SHOW VARIABLES`) / `@@ssl_kx_group` on the MySQL wire — useful
  for confirming a client actually negotiated the hybrid group rather than falling back classical.

### Added — SECURITY: TLS support for the MySQL wire listener, built from scratch

- MySQL previously had no TLS at all: `CLIENT_SSL` was an unused capability bit, and the
  `have_ssl` / `have_openssl` `SHOW VARIABLES` answer unconditionally reported `YES` regardless of
  whether TLS was configured — a client (or a monitoring check reading those variables) had no way
  to tell that its connection was in fact cleartext. `have_ssl` / `have_openssl` now report `YES`
  only when the negotiating connection actually upgraded to TLS.
  Enable with `mysql_tls_enabled = true` / `--mysql-tls-cert <path> --mysql-tls-key <path>`
  (both flags must be given together). Mirrors the PostgreSQL listener's architecture
  (`protocol::mysql::ssl::{MysqlSslConfig, MysqlSslNegotiator}`, `protocol::mysql::server::MysqlServer`)
  rather than inventing a new shape.
- `require_tls` now actually enforces rejection of plaintext clients when set: previously
  `MysqlSslConfig::with_require_tls(true)` was documented as rejecting a client that omitted
  `CLIENT_SSL`, but the negotiation path never checked it, so such a client connected in cleartext
  regardless. A plaintext client is now sent an access-denied ERR packet and disconnected before
  reaching the handler when `require_tls` is set.
- The whole MySQL handshake (packet reads and any TLS upgrade) now runs under one absolute
  `authentication_timeout` deadline computed at accept time, matching the PostgreSQL listener — a
  client that stalls mid-handshake used to hold a `max_connections` semaphore permit forever.
- MySQL mutual TLS: `MysqlSslConfig::ca_cert_path` / `require_client_cert` (config-level; no CLI flag
  yet), via `WebPkiClientVerifier::builder_with_provider` over a `RootCertStore` loaded from the
  configured CA — a client presenting no certificate, or one signed by an untrusted CA, is rejected
  during the handshake.

### Regression coverage

`tests/postgres_ssl_tests.rs` (10) and `tests/mysql_ssl_tests.rs` (14): PQ-only and classical-only
rustls clients against PQ-enabled and PQ-disabled servers, `ssl_key_exchange`/`ssl_kx_group`
round trips proving the reported group matches what the client actually negotiated, `require_tls`
rejecting/accepting plaintext and TLS clients, mutual-TLS accept/reject with CA-signed and
wrong-CA certs (openssl-CLI-generated), and `have_ssl`/`have_openssl` reflecting real connection
state rather than a hard-coded answer.

## [4.35.0] - 2026-09-17

The last three findings of the HeliosDB Nano 4.31.1 security report (HDB-002, HDB-003, HDB-005). With this
release every finding in that report is closed.

### Fixed — SECURITY: binary dump/restore silently dropped FOREIGN KEY, CHECK and table-level UNIQUE constraints (HDB-003)

- A dump carried only the `Schema` (column flags), so a restored database accepted orphan rows and rows violating
  CHECK, and the restore reported success on a database that no longer enforced its own rules.
- Dump format v2 adds a per-table constraint blob (full and incremental dumps). Restore now runs in three phases:
  create and populate every table; register the whole constraint graph through the same catalog paths `CREATE
  TABLE` / `ALTER TABLE` use (a child that sorts before its parent and FK cycles both restore; FK and composite
  UNIQUE indexes are backfilled over the restored rows); then validate every restored row against every FK and
  CHECK. A dump whose data violates its own constraints now FAILS the restore, naming the table, the constraint
  and the offending keys, aggregated across tables, with every non-fatal note logged first. `RestoreReport`
  reports real table/row counts (they were hard-coded to zero) plus `constraints_restored` and
  `validation_warnings`; `heliosdb-nano restore` prints both.
- Parity with the write path's non-fatal modes: a `LOCK-FREE` FK, or a destination session in
  `helios.fk_validation = 'audit'`, records violations as warnings instead of failing the restore. For a backup
  taken under those modes and restored into an enforcing database, `RestoreOptions::validate_constraints = false`
  / `heliosdb-nano restore --no-validate` accepts the data and reports the violations as warnings; the CLI's
  failure banner then says exactly what is on disk (tables, rows and constraints are all in place; nothing is
  rolled back). A restore while a non-main branch is active is refused before anything is created (it used to
  fail half-way through registering UNIQUE constraints). Phase C compiles each CHECK once per table and probes
  composite FKs against one parent-key set per constraint instead of a parent scan per key.
- `create_incremental_dump(.., append = true)` on a path that does not exist yet now writes the file header (it
  wrote a headerless file that no restore could read).
- Version-1 dumps still restore (without constraints; recreate them from your DDL). A v2 dump is refused by a
  pre-4.35 binary rather than misread.
- Restore now decompresses with the compression the *file* records, not the restoring manager's setting: a dump
  written by `dump_full_uncompressed` could not be restored by a default (zstd) manager.
- Engine: an autocommit statement that fails its deferred-FK validation at commit left the deferred queue
  behind, so the NEXT statement re-reported the same violation (`DEFERRABLE INITIALLY DEFERRED` FKs; found by
  the restore tests).

### Fixed — `dump_sql` output can be restored (HDB-005)

- Every identifier is double-quoted and every value is rendered by one schema-aware serializer
  (`storage::dump::sql_text`) instead of `format!("'{:?}'", value)`, which exported JSON, NUMERIC, UUID, BYTEA,
  temporal, array and vector values as Rust debug strings (`'Json("[\"x\"]")'`, `'Numeric("3.14159")'`). NUMERIC
  keeps every digit (`'…'::numeric`), floats round-trip including NaN/Infinity, arrays use the PostgreSQL text
  form (`'{…}'::type[]`, typed empty arrays, NULL members), bytea/uuid/json/dates/times/timestamps are cast.
- DEFAULTs, PRIMARY KEY (incl. composite), UNIQUE, CHECK, FOREIGN KEY and indexes are emitted; all `CREATE TABLE`
  statements come first, then the data, then FOREIGN KEYs as `ALTER TABLE … ADD CONSTRAINT`, then indexes, so the
  file loads in any table order. One statement per line; string values with newlines use `E'…'`.
- New `EmbeddedDatabase::execute_sql_script(sql)` replays a dump into an empty database with the `$$`-aware
  statement splitter and reports the 1-based index of a failing statement. The REPL's `\dump` no longer has its
  own copy of the exporter (it printed column types with `{:?}` and wrote `-- Row data would go here`).
- The PostgreSQL statement splitter now keeps multi-byte UTF-8 intact and tracks `"…"` identifiers (it used to
  Latin-1-expand every UTF-8 continuation byte outside single-quoted literals).
- CHECK bodies and column DEFAULTs are rendered by a dump renderer that quotes every identifier (a CHECK on
  `"createdAt"` or `"a b"` used to be written unquoted and either failed to load or bound to the wrong column);
  an expression the renderer cannot spell (`CASE`, aggregates, subqueries) or cannot read makes `dump_sql` fail
  loudly naming the constraint, rather than writing a file that silently lacks it. FK `NOT ENFORCED` is carried;
  a named single-column UNIQUE keeps its name; TIME/TIMESTAMP keep nanoseconds; non-ASCII strings use the `E'…'`
  form so the planner's mojibake heuristic cannot rewrite them on re-import; vector literals carry their
  dimension (`::vector(N)`).
- The planner now reads FOREIGN KEY and CHECK constraint names like PostgreSQL (`normalize_ident`): a quoted
  name comes back without its quote characters (a dump/restore cycle used to add a layer of quotes each time)
  and an unquoted `CONSTRAINT MyFk` is stored as `myfk`; `DROP CONSTRAINT` was already case-insensitive.
- The PostgreSQL statement splitter (simple-query protocol and `execute_sql_script`) now skips `--` and
  `/* … */` comments — a quote or semicolon inside a comment no longer swallows or splits the batch — and a
  trailing comment-only fragment is no longer sent to the parser.
- Known fidelity gaps, documented in the test header: per-column `STORAGE` modes, SERIAL/IDENTITY (the resolved
  type is written), non-vector indexes, product-quantized HNSW options (a `-- NOTE:` line records the loss),
  INTERVAL columns (the engine cannot yet INSERT an interval literal — pre-existing).

### Fixed — plain text could not be assigned to `tsvector` / `tsquery` columns (HDB-002)

- `CREATE TABLE documents (search_vector tsvector); INSERT INTO documents VALUES ('hello world foo')` answered
  `Invalid JSON string`: the planner mapped both types to JSON, whose assignment coercion validates the input as
  JSON. They are now declared types of their own (`DataType::TsVector` / `TsQuery`, appended to the end of the
  persisted enum) with PostgreSQL's input rule: plain text is tokenised, the quoted-lexeme form `'hello' 'world'`
  is taken verbatim (positions parsed and dropped), a JSON token array from `to_tsvector(...)` passes through.
  Storage, `@@`, `ts_rank` and the BM25 engine are unchanged; `json`/`jsonb` still validate their input. On the
  PG wire the two types advertise their real OIDs (3614 / 3615) and print as PostgreSQL prints them
  (`'hello' 'world'`, backslashes and quotes escaped as `tsvectorout` does) in `SELECT` results and in
  `COPY … TO STDOUT`, so a COPY round trip is byte-exact; text and binary bound parameters of those types are
  accepted; the REST data API accepts a string, a quoted-lexeme string or a JSON array of lexemes for such a
  column. `pg_type`, `information_schema`, `pg_typeof` and `format_type` name the types. An empty lexeme or a
  non-string array element is rejected rather than silently dropped.
- Columns declared `tsvector` before 4.35 were persisted as JSON and keep that declared type on reopen; recreate
  the column to pick up the new input rule (`docs/compatibility/fts.md`).

### Changed — `vector` is listed under a private OID in `pg_type` and advertised as text on the wire

- `pg_type` used to list `vector` under OID 3614 — PostgreSQL's `tsvector` OID, now taken by tsvector — while the
  PG wire advertised 1000 (PostgreSQL's `_bool`) and `pg_attribute` said 25. `pg_type` now lists `vector` as
  **16385** (array `_vector` 16386, `typnamespace` `public`), and both the wire RowDescription and `pg_attribute`
  advertise TEXT (25) — which is what the value on the wire is (`[0.1,0.2]`). A pgvector client that registers the
  type by name will not meet 16385 on the wire and decodes the text form. Advertising 16385 on the wire is blocked
  by a pre-existing extended-protocol gap (parameter OID 0 sends rust-postgres clients into a type-lookup
  recursion), tracked separately.

### Regression coverage

`tests/security_hdb_002.rs` (8), `tests/security_hdb_003.rs` (10, incl. a checked-in version-1 fixture
`tests/fixtures/dump_v1_users.hdmp`), `tests/security_hdb_005.rs` (12), 17 unit tests for the SQL serializer and
the type inventory; each suite was run against the unfixed tree (d44d4eb) first.

## [4.34.0] - 2026-09-17

Three more findings from the HeliosDB Nano 4.31.1 security report (HDB-008, HDB-009, HDB-011) — the
last three High-severity items in it — plus the wire and catalog fixes their reviews surfaced.

### Fixed — SECURITY: an embedded or session transaction could be COMMITted after a statement inside it failed (HDB-008)

- `BEGIN; INSERT …; INSERT … (duplicate key → ERROR); COMMIT;` used to succeed and keep the first row on every
  path except the PostgreSQL wire: the Rust API (`db.execute`, `db.begin()`/`commit()`, the RAII `Transaction`
  handle, the params family, `execute_many_params`, `EXECUTE` of a prepared statement), the session API, the
  REPL, the Python binding and the REST/MCP layers that use the session API. Only the PG wire handler had a
  `Failed` state, and it lived in the handler, not the engine.
- The failed state now lives on `storage::Transaction` itself and one error boundary wraps every entry point
  that runs a statement inside an open transaction (global slot, session slot, RAII handle): any error — parse,
  plan, constraint, executor — marks the transaction aborted; every later statement that reaches the
  transaction is refused with SQLSTATE `25P02` (`current transaction is aborted, commands ignored until end of
  transaction block`); `COMMIT` / `commit()` **rolls back and returns an error** on the engine API instead of
  committing partial work (the PG wire keeps answering such a COMMIT with the `ROLLBACK` command tag, as
  PostgreSQL does). `ROLLBACK`, `ROLLBACK TO SAVEPOINT` (which clears the mark on success) and `COMMIT`/`ROLLBACK`
  in every spelling remain accepted; `SAVEPOINT` / `RELEASE` inside an aborted block are refused like any other
  statement.
- PostgreSQL wire: `ROLLBACK TO SAVEPOINT` inside a failed block is now accepted on both the simple and the
  extended protocol (it used to be refused with `25P02` like everything else, so a wire client had no way to
  recover a failed block without discarding the work before the savepoint); the savepoint family now reports
  PostgreSQL's command tags (`SAVEPOINT`, `RELEASE`, `ROLLBACK`) instead of `OK 0`. A `COMMIT` the engine refuses
  (aborted block, deferred-FK failure) leaves the connection `Idle`, never `InTransaction` with no transaction.
  A `DO … EXCEPTION WHEN … THEN null` block that catches its statement's error inside a transaction (drizzle's
  and Prisma's idempotent-migration shape) clears the mark, so the migration's following statements and COMMIT
  still work.
- MySQL wire: keeps **MySQL's** statement-level semantics — a failed statement does not abort the block
  (`BEGIN; bad; good; COMMIT;` commits `good`), the handler clears the engine mark after reporting the error, and a
  refused `COMMIT`/`ROLLBACK` re-synchronises the connection's transaction flag with the engine instead of
  wedging it into silent autocommit; `COM_RESET_CONNECTION` rolls the engine transaction back instead of leaking
  it. Error code for the (now unreachable on MySQL) aborted-commit message is `1105` with SQLSTATE `25000`.
- Not changed: the pre-parse utility family (`SET`/`RESET`, `SET CONSTRAINTS`, `search_path`, `PRAGMA`,
  `VACUUM`/`REINDEX`/`CREATE DOMAIN` no-ops) still runs inside an aborted block; the failed statement's own
  partially staged rows are only discarded by `ROLLBACK` / `ROLLBACK TO SAVEPOINT` (no statement-level undo yet);
  the savepoint stack is process-wide. All three are tracked separately.

### Fixed — SECURITY: SQL identity functions returned hard-coded principals (HDB-009)

- `current_user`, `session_user`, `current_role` (bare or `current_role()`) and
  `current_setting('session_authorization')` answered `heliosdb` / `postgres` for every login. They now report
  the name the connection authenticated with: the PG-wire startup `user` — published onto the session only
  **after** authentication succeeds (it used to be written before the credential check), truncated to 63 bytes
  like a PostgreSQL identifier; the MySQL handshake user (that listener is trust-only, the name is asserted, not
  proved); the name passed to `create_session()` on the embedded API; `heliosdb` for a session-less embedded
  call. `SHOW session_authorization` (PG wire) answers the same name; `SHOW role` answers `none`.
- A PG startup packet without a `user` parameter is refused with `08P01`, as PostgreSQL does (it used to be
  accepted; a CancelRequest-shaped packet was also accepted as a startup).
- The identity reaches the storage-less evaluator through a per-statement thread-local installed by every
  session entry point, including the COPY fast path (a `DEFAULT current_user` column filled through
  `COPY … FROM STDIN` stamps the login). The shared result cache tags every entry with the principal that
  computed it, so a row computed for one login — even through a view or a SQL UDF that hides `current_user` —
  is never served to another (the PG simple-query handler's own cache probe now carries the identity too, so it
  can hit for wire logins and cannot hand a session-less answer to an authenticated client); no allocation is
  added on the lookup path.
- `SET ROLE` / `SET SESSION AUTHORIZATION` stay refused: this is identity reporting, not access control.
  Ownership surfaces (`pg_tables.tableowner`, `pg_roles`, ACL grantors) still report the literal service role
  (tracked separately), so `WHERE tableowner = current_user` no longer matches for wire logins.

### Fixed — `pg_type` queries ignored their WHERE clause and lowercased literals (HDB-011)

- The PG-wire catalog emulator intercepted every `SELECT` mentioning `pg_type` and answered it from a fixed
  12-row set, applying `WHERE` by string-splitting the lowercased statement: `typname='int4'` (no spaces), any
  `OR`, and `SELECT count(*) FROM pg_type WHERE typname = 'hstore'` returned the whole table, and `= 'INT4'`
  matched the row named `int4`. Drivers registering type handlers or introspecting types got wrong answers.
- `pg_type` is now served only by the planner-backed system-view registry: PostgreSQL's 22-column layout
  (`typlen` is `int2`), 53 base types with real OIDs plus their array types linked through `typarray` /
  `typelem` (101 rows), `typtype` `b`/`p`/`r`, Nano's `vector` (3614), `pg_catalog` qualification, aliases,
  joins to `pg_namespace`, `ORDER BY`/`LIMIT`, aggregates and bound parameters all use ordinary SQL semantics on
  the simple and extended protocols and on the embedded API. `pg_range` and `pg_enum` are registered as empty
  views so driver type-lookup queries that join them (tokio-postgres, drizzle, Prisma) get zero rows instead of
  "relation does not exist".
- The remaining emulator routes (`pg_tables`, `pg_settings`, psql meta-commands) compare literal values
  case-sensitively (keywords and column names stay case-insensitive), fold line breaks and tabs like spaces, and
  `pg_tables` defers to the planner instead of returning the unfiltered catalog when its `WHERE` uses a shape
  the emulator cannot evaluate (`OR`, functions, parentheses, alias-qualified columns, `IN (SELECT …)`, no spaces
  around the operator). The shape decision is made on literal-stripped text, so a bound parameter's value can no
  longer flip a prepared `pg_tables` query between the two routes after Describe (which produced DataRows with
  more fields than the RowDescription announced), and keywords inside a literal (`'x is null'`) are not syntax.
  `pg_settings`, which has no registry twin, keeps its previous keep-every-row behaviour for unsupported shapes.
- Embedded API note: `pg_type.typlen` values are now `Value::Int2` (were `Int4`).

### Known limitations recorded by this release

- The `vector` type OID is inconsistent between the wire (`1000`, PostgreSQL's `_bool`) and `pg_type` (`3614`);
  pgvector clients that look the type up by name will find it and then meet a different OID on the wire.
- Session-less callers of the params family (wire autocommit statements, REST, MCP) still join the embedded
  handle's global transaction slot while an embedded `BEGIN` is open — pre-existing, now also subject to the
  aborted-transaction rule.
- REST/MCP/BaaS requests run session-less, so `current_user` is `heliosdb` there; `is_superuser` is always `on`.
- psql `\dT` / `\dD` now error at the planner (they printed wrong columns before); enum and domain types are not
  listed in `pg_type`.

### Regression coverage

`tests/security_hdb_008.rs` (18: report PoC, refusal until ROLLBACK, `begin()/commit()`, savepoint recovery,
RAII handle, session API, parse error, DDL, cross-session isolation, params family, `execute_many_params`,
prepared `EXECUTE`, wire savepoint recovery, wire COMMIT→ROLLBACK, MySQL statement-level semantics ×2, DO … EXCEPTION inside a block and inside a batch),
`tests/security_hdb_009.rs` (11: embedded default, named sessions, UDF/view cache isolation, DEFAULT
current_user, wire logins, WHERE on identity, no-user startup, MySQL login, COPY fast path, 63-byte clamp, identity-aware wire cache probe),
`tests/security_hdb_011.rs` (13: equality, count, case, no-space/OR/IN, oid + alias + qualification,
ORDER/LIMIT, namespace join, array links, legacy inventory subset, Describe types, pg_tables fallthrough incl.
multi-line, pg_range/pg_enum + TYPEINFO join, bound-parameter route stability), plus unit tests for the type inventory, the WHERE-shape guard
and the session-aware COPY path; existing savepoint/transaction suites updated to the aborted-block contract.
Each suite was run against the unfixed tree first: 10/11, 8/8 and 8/11 of the original cases failed there.

## [4.33.0] - 2026-09-16

Two more findings from the HeliosDB Nano 4.31.1 security report (HDB-001, HDB-004), plus the engine
fix their review surfaced.

### Fixed — SECURITY: SCRAM and password authentication disclosed whether an account exists (HDB-001)

An unauthenticated PostgreSQL-wire client could enumerate accounts. The SCRAM-SHA-256 handler
looked the user up before issuing the challenge: an unknown name got `AuthenticationSASL` followed by
FATAL 08P01 "User not found", while a wrong password for a real account got the full
`AuthenticationSASLContinue` exchange first. The cleartext method leaked the same fact through
timing: a real account cost a full PBKDF2 derivation, an unknown one a single SHA-256.

Unknown names now complete PostgreSQL-style *mock authentication*. The password store derives a
deterministic synthetic credential for the name (16-byte salt, the store's iteration count, stored
and server keys) from a private 32-byte secret, the ordinary proof verification runs against it, and
the result is rejected even if the proof happens to match. Every credential failure — SCRAM,
cleartext and md5, known or unknown name — now answers the same
`28P01 password authentication failed for user "..."` (PostgreSQL's SQLSTATE and wording, no
`Protocol error:` prefix); only malformed protocol input stays 08P01. A FATAL startup error is no
longer followed by a ReadyForQuery. Cleartext verification runs the same PBKDF2 for every name.

For custom `PasswordStore` implementations the trait gained two defaulted methods:
`default_scram_iterations()` and `scram_mock_authentication_secret()`. A persistent backend should
store a random 32-byte secret beside its credentials and return it (or pass it to
`SharedPasswordStore::with_mock_authentication_secret`) so the synthetic salt for a name does not
change across restarts; every stored verifier must use the default iteration count and a 16-byte
salt, or imported credentials re-open the oracle through the SCRAM `i=`/`s=` fields
(docs/guides/authentication.md).

### Fixed — SECURITY: a multi-statement simple query continued after a COPY error and committed statement by statement (HDB-004)

One simple-query message `INSERT INTO items VALUES (1); COPY missing_table FROM STDIN; INSERT INTO
items VALUES (2)` reported the COPY error and then executed the last INSERT, and both rows stayed
committed. The batch loop stopped only when a statement returned an error value, while every path
that answered its own error inline — all COPY error paths, the `SET` arms — returned success, and
each statement autocommitted on its own.

A multi-statement message is now abandoned at the first error, whether the statement propagated it
or answered it inline, and exactly one ReadyForQuery ends the message. The statements run in a
session-owned implicit transaction block, as PostgreSQL documents: it opens lazily in front of the
first statement that can write table data, commits when the message ends, and rolls back on any
error, so the batch above leaves zero rows. `BEGIN` inside the block converts it into the client's
explicit transaction; `COMMIT`/`ROLLBACK` inside the message end the block (with PostgreSQL's
"there is no transaction in progress" warning) and later statements start a new one;
`BEGIN ISOLATION LEVEL ...` after a statement has already run answers 25001. Read-only or `SET`-only
messages open no transaction. DDL is still non-transactional in this engine, so a `CREATE TABLE`
inside a rolled-back message survives while the DML around it is undone.

`COPY` inside an aborted transaction block now answers 25P02 without a CopyInResponse, and the
generic `COPY FROM STDIN` fallback (triggers, dictionary/CAS columns, deferred constraints) runs all
its chunks in one transaction, so a failure past row 500 no longer leaves earlier chunks committed.
That fallback now stages the whole COPY in the transaction write set before commit, roughly doubling
its peak memory; the typed fast path is unchanged.

### Fixed — utility statements failed inside any session transaction

`VACUUM`, `VACUUM ANALYZE`, `REINDEX ...`, `CREATE`/`DROP DOMAIN`, `CREATE TABLESPACE`,
`RESET name|ALL`, `ALTER TABLE ... ATTACH/DETACH PARTITION` and the database-setting family are
handled before parsing on the autocommit path, but the in-transaction path parsed first and rejected
them, so `BEGIN; VACUUM` failed — and with the implicit block above, `INSERT ...; VACUUM` in one
message would have too. Both paths now share one pre-parse funnel; the statements run as the same
no-ops and neither commit nor close the open transaction.

### Known limitations recorded by this release

* The PostgreSQL-wire startup still validates the requested database/tenant name before
  authentication, so a name that is not a tenant is refused without a challenge (libpq defaults the
  database name to the user name). PostgreSQL checks it after authentication. Tracked separately.
* The MySQL-wire listener authenticates with trust regardless of `--auth`. Tracked separately.
* `CALL` runs its procedure body outside the enclosing session transaction (explicit or implicit),
  so its writes are not undone by a rollback. Pre-existing; tracked separately.
* A client that opens a transaction (explicitly, or via a writing multi-statement message) and then
  stalls inside `COPY FROM STDIN` holds it with no deadline, as in PostgreSQL. Tracked with the
  process-wide session-transaction gate on the autocommit fast paths.

### Regression coverage

`tests/security_hdb_001.rs` (real TCP + `PgConnectionHandler`, SCRAM and cleartext),
`tests/security_hdb_004.rs` (tokio-postgres batches plus a raw-wire COPY client, 14 cases),
`tests/session_txn_utility_statements.rs`, and unit tests for the synthetic credential derivation,
the cleartext path, and the write-statement classifier. All were observed failing on the unfixed
tree first.

## [4.32.1] - 2026-09-16

Three findings from the HeliosDB Nano 4.31.1 security and correctness report (HDB-006, HDB-007, HDB-010).

### Fixed — SECURITY: a constant integer expression could terminate an embedded process (HDB-006)

`SELECT 2147483647 + 1` aborted the process. The optimizer's constant-folding rule evaluated
`literal op literal` with raw `i32` arithmetic, and the crate builds with overflow checks on, so the
fold panicked at plan time: an embedded library or REPL process exited with code 101, and a
PostgreSQL-wire server only survived because its per-statement panic guard caught the unwind and
answered an internal error. `1073741824 * 2`, `-2147483647 - 2`, `2147483647 * 2147483647`,
`(-2147483647 - 1) / -1` and `-(-2147483647 - 1)` all aborted the same way. Any caller able to
submit SQL to an embedded deployment could stop the host process.

Constant folding now computes exactly what the runtime evaluator computes for the same operands, and
leaves any case it cannot represent unfolded so execution raises its usual error only if the
expression is actually reached:

* `+`, `-`, `*` and `/` over two `INT` literals widen to 64-bit and narrow back to `INT` when the
  result fits, otherwise the literal becomes `BIGINT` — the same promotion the evaluator applies to
  `col + col`, so `SELECT 2147483647 + 1` and `SELECT a + b FROM t` now answer the same
  `2147483648`. (PostgreSQL raises `22003` here; Nano's runtime promotion is unchanged by this
  release and is the behaviour the fold now matches.)
* `x / 0` stays unfolded and raises "Division by zero" at execution.
* `-(-2147483648)` stays unfolded and raises the evaluator's "integer overflow: INT negation".

### Fixed — SECURITY: MySQL-protocol syntax translation rewrote the contents of string literals (HDB-007)

Data sent through the MySQL listener was silently altered before storage. The MySQL-to-PostgreSQL
translator applies its keyword rewrites with regular expressions over the whole statement text, and
only the backslash-escape and backtick passes knew where string literals were. Every later pass
rewrote keywords inside literals, quoted identifiers and comments — captured on the wire with a
stock MySQL client: `'TINYINT(1)'` was stored as `BOOLEAN`, `'SELECT * LIMIT 5, 10'` as
`SELECT * LIMIT 10 OFFSET 5`, `'a AUTO_INCREMENT b'` as `a b`, `'IFNULL(a,b)'` as `COALESCE(a,b)`,
`'WHERE 1=1 AND x'` as `WHERE x`, and a literal containing `INTERVAL n unit` inside a
`DATE_ADD(...)` shape could come back with unbalanced quotes. Text-mode clients (PHP `mysqli`,
PyMySQL, WordPress) interpolate every value into the statement, so ordinary parameterised inserts
were affected. The binary prepared-statement path binds decoded parameters separately and was not
affected.

The translator now masks every string literal, double-quoted identifier, backtick identifier and
comment with an opaque placeholder made of private-use code points (which no rewrite pattern can
match into, across or through), runs the existing rewrite passes on the masked text, and restores
the regions byte-for-byte. `/*! ... */` executable comments are still stripped; MySQL syntax
outside literals (`LIMIT o, n`, `AUTO_INCREMENT`, `TINYINT(1)`, `ON DUPLICATE KEY UPDATE`,
`GROUP_CONCAT(... SEPARATOR '...')`, WordPress `KEY`/`UNIQUE KEY` index lines with backtick-quoted
names) translates exactly as before. A literal that ends in a backslash no longer swallows the rest
of the statement, an unterminated literal never panics, and private-use code points in a client's SQL
are masked as data rather than decoded (an unterminated `/*!` hint is the one place they pass through
unscanned, after which the statement is unparsable anyway). The
backslash-escape pass that runs first now also copies comments and backtick identifiers through
untouched, so an apostrophe inside `` `it's_col` `` or inside `-- a comment` can no longer open a
phantom string that swallows the next real literal. A `#` starts a MySQL line comment only when it
is not the `#` of the `<#>`, `#>`, `#>>` or `#-` operators, which keep working over the MySQL
listener.

### Fixed — constant folding applied Rust equality instead of SQL three-valued logic (HDB-010)

`SELECT NULL = NULL` returned TRUE, `SELECT 1 = NULL` FALSE, `SELECT 1 <> NULL` TRUE and
`SELECT 1 = 1.0` FALSE, while the same comparisons over columns answered NULL, NULL, NULL and TRUE.
The folding rule compared literal `Value`s with the derived `PartialEq`. A constant predicate in a
`WHERE`, `CHECK` or policy expression could therefore keep or drop every row wrongly.

`=` and `<>` between two literals now fold through the evaluator's own comparison routine, so they
answer NULL when either side is NULL and coerce across numeric types exactly as the runtime does. A
NULL result keeps its BOOLEAN type on the wire (it is folded as `CAST(NULL AS BOOLEAN)`, not as a
bare text NULL). A literal pair the evaluator cannot compare is left unfolded so the runtime raises
its error only if execution reaches the expression — previously such a pair folded to a meaningless
TRUE/FALSE.

### Security — dependencies

* `rustls` 0.23.36 → 0.23.45 (RUSTSEC-2026-0285: TLS 1.3 handshake messages accepted at the wrong
  encryption level; the transcript stayed authenticated, so no handshake could be altered), with
  `rustls-webpki` 0.103.15 and `aws-lc-sys` 0.45.0. `cargo deny check advisories` is clean again.

Regression coverage: `tests/security_hdb_006.rs`, `tests/security_hdb_010.rs`, the `hdb007_*`
MySQL-wire tests in `tests/mysql_stmt_execute_tests.rs`, and unit tests beside each rule and the
translator. Every test was observed failing on the unfixed tree before the fix was applied.

## [4.32.0] - 2026-09-12

### Added — connection lifecycle: authentication and idle timeouts, TCP keepalive, and a documented connection limit (GH#28)

A long-running instance ran out of connections with one legitimate client: 99 of its 100 slots were
held by internet scanners that had opened a socket and never spoken. Nothing reaped them. The server
now enforces PostgreSQL's names, units and defaults, as `[server]` config keys and `heliosdb-nano
start` flags:

* `authentication_timeout` (default 60 s) — one absolute deadline taken at accept covers the whole
  pre-auth path: the SSL request, the TLS handshake, the startup packet, password and SCRAM
  exchanges. A socket that never authenticates is closed without a word.
* `idle_session_timeout` and `idle_in_transaction_session_timeout` (default 0 = disabled) — the
  deadline wraps exactly one socket read, armed only while waiting for the FIRST byte of the next
  message and disarmed the moment a byte arrives, so a large message arriving slowly is never cut
  mid-frame and a running statement is never under a timer. Expiry sends FATAL 57P05 / 25P03 under a
  bounded write and rolls the transaction back.
* `tcp_keepalives_idle` / `_interval` / `_count` (0 = OS default) on every accepted socket —
  PostgreSQL, MySQL and the replication stream — so half-open connections are reaped by the kernel.
* `max_connections` is now documented (README, `config.example.toml`, `--help`) including the
  accept-then-close rejection, is actually read from the config file (the flag still wins), and
  `max_connections_warn_percent` (default 80) logs one edge-triggered WARN when utilisation crosses
  it. The connection slot is an owned semaphore permit that is released exactly once on every exit
  path.

`SHOW` answers for all four parameters on both protocols. `SET` / `RESET` of the two idle timeouts
land on THIS session (`SET LOCAL` scopes to the transaction; `TO DEFAULT` clears);
`authentication_timeout` and `max_connections` are refused with 55P02. `idle_timeout_secs` survives
as a deprecated alias with a warning.

### Fixed — `RETURNING` typed every column as text and silently returned NULL for a qualified column (GH#23)

Every `INSERT/UPDATE/DELETE … RETURNING` described every field as OID 25 on both protocols —
booleans arrived as `t`/`f`, integers as `0`, timestamps as bare strings — so Prisma raised P2023 on
every create and update, while a plain `SELECT` of the same columns was typed correctly. Underneath
it, `RETURNING Typed."n" AS "cnt"` returned NULL for a NOT NULL column: the qualifier missed
`Schema::get_qualified_column_index` and `project_returning_columns` substituted `Value::Null` on any
evaluation error.

`ReturningProjection::bind` now resolves every reference once, before the first row is written, on
both executor families; an unknown name is 42703, an `EXCLUDED` qualifier outside `ON CONFLICT DO
UPDATE` is 42P01, an aggregate is 42803 and a window function 42P20, as PostgreSQL does. One
`wire_plan` decides the type OID, size, per-column format and text form, so RowDescription and
DataRow derive from the same plan; binary encoding is by the declared type, and a value the declared
type cannot carry is refused with 22P03 rather than sent as wrong-width bytes. TIMESTAMPTZ is now a
distinct type (1184) with its `+00` text form, which made a pre-existing input bug loud: a literal's
offset was parsed and dropped, so `10:00+02` was stored as 10:00 UTC. It now converts to the UTC
instant on every path. `round/floor/ceil` infer their argument's type, and the standard spellings
`FLOOR(x)` / `CEIL(x)` now plan (they failed as "not yet supported").

### BREAKING — column references are resolved at plan time (GH#29; the root behind sprinter b96bc6b51ae5)

Through v4.31.1 the planner emitted every column reference blind and left resolution to the
evaluator, per row. Three fail-open behaviours followed, all in one family: `SELECT nosuch FROM t`
on an EMPTY table returned `Ok` with zero rows (nothing was ever evaluated, so nothing was
refused — a view or prepared statement with a typo was accepted and only failed at the first
read that had rows); `SELECT bogus.* FROM t a` expanded to the WHOLE row when the qualifier
matched nothing (and `SELECT a.*` over a self-join returned both sides); and a derived table's
alias, or an unquoted mixed-case alias (`FROM t AS T1` + `T1.id`), could not qualify its columns
at all. Every column reference in the `SELECT` list, `WHERE`, `JOIN … ON`, `GROUP BY`, `HAVING`,
`ORDER BY` and `RETURNING` now resolves against the FROM scope — tables, aliases, sub-selects,
CTEs and views — by qualifier and name, case-folded unless quoted, and a miss is refused at plan
time with PostgreSQL's class (`src/sql/scope.rs`): `42703 Column "x" does not exist` regardless
of row count, `42P01 missing FROM-clause entry for table "q"` for an unknown qualifier or
wildcard qualifier, `42712` for an alias declared twice, and `42702` for a reference — bare, qualified, or the `s.*`
that would emit it — to a name a sub-select's AUTHOR-WRITTEN select list carries twice (`SELECT id`
/ `SELECT s.id` / `SELECT s.*` over `(SELECT a.id, b.id …) s`). That last one turns on the SELECT
LIST, not on the schema, and it turns on it in ONE direction: the refusal is armed unless the
entry's select list is ENTIRELY wildcards — one or more `*` / `q.*` items and nothing else. A list
that MIXES them (`SELECT *, b.id`) is author-written and keeps its `42702`, because the author
named `b.id` beside a `*` that already carried it. An entirely-wildcard list does NOT: the
duplicate in `(SELECT * FROM a NATURAL JOIN b) j` is an artifact of THIS engine's output shape — we
do not merge the shared output column of a `NATURAL`/`USING` join, so `j` carries `id` twice where
PostgreSQL's `j` carries it once — and `j.id`, the bare `id` and `j.*` therefore read the FIRST of
the two slots, which is the column the sub-select actually returns and the answer v4.31.1 gave.
Neither does a STORED relation whose own schema repeats a name — a MATERIALIZED VIEW over such a
join — because nothing at the reference site wrote that name twice; those columns come from the
catalog, not from a select list in the statement being planned. And a name a BARE `*` expands to is
not resolved at all: `*` names no column, so it can draw no verdict. Every other sub-select and view column resolves through its
alias AT RUNTIME too: the sub-plan's root
projection is stamped with the alias (`LogicalPlan::Project::source_alias`) and the executor tags
its output columns with it exactly as a base-table scan is tagged, so `FROM t JOIN (SELECT id FROM
t) s ON s.id = t.id` — the SQLAlchemy `anon_1` / Prisma `_count` join shape — returns the
sub-select's rows; at runtime an ALIAS match beats a real-table-name match, so `FROM t AS a JOIN
(SELECT id FROM u) t` (legal: the alias `a` hides t's real name) reads `t.id` from the derived
table. A materialized view's plan is stored without the stamp: before it is serialized every
unshadowed `alias.col` is rewritten to the bare `col` (`sql::mv_destamp`, walking aggregate and
window arguments, `CASE` arms, `IN` lists and subqueries), so `CREATE MATERIALIZED VIEW m AS
SELECT sum(s.x) FROM (…) s` / `SELECT v.id FROM myview v` create and `REFRESH` after a restart;
only a reference whose bare name another entry of the same join also carries is refused (`0A000`,
naming the workaround), as is a correlated reference to an outer sub-select alias from a subquery
whose own input carries that bare name (the same rewrite would rebind it inner-first). Trigger
bodies are persisted the same way and do not yet get this rewrite (sprinter 4c1cf9054f0f). The
same planner serves both executor families and both wire protocols. Unaliased `RETURNING bogus."n"` / `bogus.*` — the residual 28f0fc5 (GH#23, the
RETURNING half of this family) documented — is closed the same way: the qualifier must name the
statement's own target (alias, key or bare name) or `EXCLUDED`.

Statements that worked by accident and now change:

| statement | v4.31.1 | now |
|---|---|---|
| `SELECT nosuch.* FROM t a` (unknown wildcard qualifier) | whole row | `42P01` |
| `SELECT a.* FROM t a JOIN u b …` | all columns of both sides | `a`'s columns only |
| `SELECT ACCOUNT.* FROM "Account"` | resolved case-insensitively | `42P01` (unquoted folds to `account`) |
| `SELECT nosuch FROM t` / `SELECT t.nosuch FROM t` on an EMPTY table | `Ok`, 0 rows | `42703` |
| `CREATE VIEW v AS SELECT nosuch FROM t`, `CREATE MATERIALIZED VIEW … AS …`, `CREATE TABLE … AS SELECT …`, Parse of a prepared statement | accepted, failed at first read with rows | refused when defined / parsed (as PostgreSQL) |
| `UPDATE/DELETE/INSERT … RETURNING bogus.col` / `RETURNING bogus.*` | the target's column / whole row | `42P01` |
| `DELETE FROM "Account" … RETURNING Account.id` (unquoted qualifier, quoted relation) | the row's value | `42P01` — `Account` folds to `account`, which names nothing; `"Account".id` and `"Account"."id"` keep working |
| `SELECT * FROM (SELECT id FROM t) s(x)` / `(VALUES …) AS v(id, name)` | column named `id`, alias list ignored | column named `x` / `id, name` (PostgreSQL); a list longer than the sub-select's output is `42P10` |
| `FROM generate_series(1,3) AS G` | column named `G` | column named `g` |
| `SELECT s.col FROM (sub-select) s` / `SELECT v.col FROM myview v` | runtime error | resolves |
| `FROM t JOIN (SELECT id FROM t) s ON s.id = t.id`, `SELECT s.* FROM (…) s JOIN t …`, `FROM t JOIN myview v ON v.id = t.id` | runtime error | resolves — the sub-select's / view's column, stamped with its alias at runtime |
| `FROM t JOIN (SELECT a.id, b.id FROM …) s ON s.id = t.id` (an AUTHOR-WRITTEN select list carrying `id` twice) | runtime error | `42702` for `s.id`, for the bare `id` and for `s.*` (which would emit the name twice and read one slot for both) — every other `s.col` resolves, and a name a bare `*` expands to is not resolved at all; `AS s(w, x, y, z)` renames the output positionally (a shorter list renames the first columns). Over an entry the ENGINE or the CATALOG built — an entirely-wildcard select list, or a materialized view's stored schema — none of the three is refused: all read the first slot, as v4.31.1 did |
| `SELECT t.id FROM t AS a JOIN (SELECT id FROM u) t ON …` (derived alias = an aliased base table's real name) | runtime error | resolves to the DERIVED table's column (alias beats real name) |
| `UPDATE t SET col = DEFAULT` | runtime miss (`Column 'default' not found`) | the column's declared default, `NULL` when it has none (PostgreSQL); both DML executor families, fast path included |
| `SELECT v AS Grp, count(*) FROM t GROUP BY grp` / `… GROUP BY <expression alias>` | runtime miss | groups by the item's expression (the key folds to it; a FROM column of the same name wins, as in PostgreSQL) |
| `… GROUP BY v HAVING n > 1` (`n` an output alias) | runtime miss | `42703` at plan time (PostgreSQL does not allow output aliases in `HAVING`) |
| `SELECT * FROM (SELECT id, row_number() OVER (…) AS rn FROM t) s WHERE s.rn = 1` (and `WHERE rn = 1`, `WHERE s.id = 2`) | the predicate was pushed BELOW the window projection (the window call as a per-row filter, or the rows renumbered over a pre-filtered input) | evaluated above it: a projection computing a window function is a pushdown barrier |
| `UPDATE t SET v = nosuch` / `UPDATE … WHERE nosuch = 1` / `DELETE … WHERE nosuch = 1` on an EMPTY table | `Ok`, 0 rows | `42703` |
| `CREATE MATERIALIZED VIEW m AS SELECT s.col FROM (…) s`, `… SELECT sum(s.x) FROM (…) s`, `… SELECT v.id FROM myview v`, an MV over a view whose body qualifies a nested sub-select | runtime error | creates, and `REFRESH` works after a restart: the alias-qualified reference is rewritten to the bare name before the plan is stored |
| `CREATE MATERIALIZED VIEW m AS SELECT s.id FROM t JOIN (SELECT id FROM t) s ON …` (the bare `id` is carried by BOTH entries) | runtime error | `0A000` naming the workaround (`alias the column inside the sub-select`) — the stored plan is positional bincode and cannot carry the alias stamp, and the bare name is ambiguous, so it is refused at CREATE rather than materialized once and broken at the first refresh |
| `DELETE FROM t AS x WHERE x.id = 1` | runtime miss on the alias | resolves |
| `FROM u AS a JOIN (SELECT id FROM t) u ON u.id + 10 = a.id` (a hash join keyed on an EXPRESSION, or on a term with a literal) | 0 rows — each side's key operand was picked PER TUPLE ("evaluate the natural operand, the other on error"), and `u.id + 10` evaluated on `u AS a` through the real-name fallback | the rows: every `=` term's operands are assigned a side ONCE at construction (alias tier first, real name only when no side carries the alias) and bound against that side; a term that fits no assignment leaves the key and the full condition is re-evaluated on the combined tuple |
| `UPDATE t SET v = nosuch WHERE id = 1` / `… WHERE id = 99` (the PK point-update fast path, which skips the parser) | `Ok`, 0 rows whenever the key was absent — the row was looked up before the SET value was read | `42703` before any row is touched (the value is classified first; anything but a literal or `col <op> number` yields to the planner) |
| `INSERT … ON CONFLICT (id) DO UPDATE SET v = t.nosuch` / `… = excluded.nosuch` / `… WHERE nosuch = 1` | accepted, failed per CONFLICTING row only (never on an empty table) | `42703` at plan time: the INSERT target (by alias too, `INSERT INTO t AS x`) is in scope for the DO UPDATE clause; `EXCLUDED.col` must name one of the target's columns |
| `FROM t AS "A" JOIN t AS "a" ON "a".id = "A".id + 1` (case-distinct quoted aliases, an expression key) | wrong rows — the hash-join key resolver compared aliases case-insensitively while the evaluator is exact-case, so both operands fitted both sides and the natural order was guessed | the rows: the exact-case pass runs first on both sides (the case-folded pass is the fallback for unquoted spellings), and a term whose operands still fit both sides is declined and re-evaluated by the exact-case combined evaluator |
| `a RIGHT JOIN b ON a.id = b.id AND b.x = b.y` / `FULL JOIN` (a term declined from the hash key under an outer join that preserves the build side) | b's rows failing the declined term were dropped (unmatched build rows were tracked per key bucket) | NULL-extended: the shape takes a nested-loop join, as does an equi part none of whose terms binds; every declined term is traced (`helios::join`) |
| `… JOIN … ON a.id = b.id AND a.x = (SELECT max(x) FROM c)` | the subquery term was declined and its evaluation error read as "no match" | the ON condition is materialized before the join is built (as the post-join predicate already was) and an evaluation error is the statement's error |
| `… JOIN … ON a.id = b.id AND 5 = b.price` (`NUMERIC` / `DOUBLE PRECISION`) | matched nothing — the hash key compares raw values without int/float/numeric coercion (main matched everything) | a term with a literal operand is never keyed; the column pair still hashes and the coercing evaluator decides the literal term |
| `UPDATE t SET v = v + 1 WHERE id = 99` (`v` `TEXT`) | `Ok`, 0 rows on a missing key (the fast-path shape check ignored the column's type; with a row present the executor errored) | `42883` `operator does not exist: text + integer` at plan time, both families — the fast-path shape requires a numeric SET column and the planner refuses arithmetic between a text column of the target and a numeric literal |
| `SELECT id FROM (SELECT a.id, b.id …) s` / `SELECT s.id FROM …` / `SELECT s.* FROM …` (a name one derived entry's AUTHOR-WRITTEN select list carries twice) | the bare `id` read the first slot; the qualified `s.id` and `s.*` were the runtime miss `Column 's.id' not found in schema` that the derived-table row above fixes | `42702` for all three. This is decided by the SELECT LIST, not by the schema, and only a list that is ENTIRELY wildcards disarms it: a MIXED list (`SELECT *, b.id`) stays `42702`, while `(SELECT * FROM a NATURAL JOIN b) j` — and a MATERIALIZED VIEW whose stored schema repeats the name — resolve `j.id`, the bare `id` and `j.*` to the FIRST slot, exactly as v4.31.1 answered them |
| `FROM a JOIN b USING (col)` (every join type) | a CARTESIAN PRODUCT — `JoinConstraint::Using` fell to the planner's `_ => None` and was not lowered at all, so the join ran with NO condition | the equi-join. `NATURAL` and `USING` now share ONE lowering: one `=` per shared column, BOTH operands UNQUALIFIED (`Column{None, c} = Column{None, c}`) — which is what `NATURAL` has always emitted. What makes it an equi join rather than a tautology is the join key binder's rule for an all-unqualified `=` term: only a QUALIFIED double fit is an alias collision, so an all-bare term is keyed in the NATURAL ORDER (lhs → left input, rhs → right input) instead of being declined and re-resolved to one slot. A `USING` column either side does not carry is `42703` (PostgreSQL), never a silent cross join. Pinned three and four tables deep, INNER and LEFT, on both executor families and over the PostgreSQL wire (there is no MySQL-wire pin for `NATURAL` or `USING`) |
| `… JOIN … ON a.id = b.id AND a.x = 20` / `AND 5 = a.pn` / `AND a.x = (SELECT …)` (an `=` term no key binder can bind) | the term was SILENTLY DROPPED: ON terms were bucketed by syntax (`op == Eq` → key bucket), the binder declined it there, and it appeared in neither bucket — so `is_pure_equi_join` told the operator the keys were the whole condition. The index nested loop dropped it too: it took the FIRST equality of an `AND` chain and emitted every indexed match | terms are bucketed by BINDABILITY — a declined `=` term goes to the residual, where it is evaluated — and the index nested loop declines a compound ON outright (it has nowhere to apply a second term) |
| `a LEFT/RIGHT/FULL JOIN b ON a.id = b.id AND <residual>` | the residual was a post-join `FilterOperator`, which is legal only for INNER: the NULL-extended rows fail it and vanish (`na LEFT JOIN nb ON na.id = nb.id AND nb.b > 1000` returned ZERO rows on the parameterized family) | the residual is evaluated INSIDE the join — LEFT re-evaluates the whole condition on each candidate pair before calling it matched, RIGHT/FULL take the nested-loop join (whose matched bookkeeping is per TUPLE, not per key bucket). INNER keeps the post-join filter |
| `… JOIN … ON a.id = b.id AND a.x = (SELECT max(x) FROM c WHERE c.k = a.k)` (a CORRELATED scalar subquery) | the subquery was materialized once with no outer row, its failure was swallowed and NULL was substituted — so the term was never true and join rows went missing with no diagnostic | `0A000 correlated subquery in JOIN ... ON is not supported`, and ONLY for a reference the subquery's own scopes cannot resolve: an uncorrelated subquery that fails in an ON clause keeps its own message and SQLSTATE. The NULL stand-in (drizzle's introspection queries) is unchanged on every other path |
| `a LEFT JOIN b ON a.id = b.id AND b.k = $1` (a PARAMETER in the residual) | `Parameter $1 not provided` — the residual moved out of the `FilterOperator` (built with the statement's bind values) into the join operator's own evaluator, which was built with an EMPTY parameter vector | evaluated: every evaluator a join operator builds — the combined one and both key-extraction ones, which a key operand such as `a.id + $1` also reaches — carries the bind values |
| `a JOIN b ON id = b.id` (a conjunct mixing a bare column reference with a qualified one) | the conjunct looked one-sided and was pushed WHOLE into `b`, where the bare name resolved to b's own column — a tautology, and the join ran with NO condition | kept on the join. A pushdown rule must move a term or leave it alone; it may never drop one |
| `a RIGHT/FULL JOIN b ON a.id = b.id AND <residual>`, `LATERAL`, `a JOIN b ON a.x > b.y` and every other nested-loop join (memory) | the nested-loop join these shapes take materialized its whole right input with NO cap, while the hash join it replaced was bounded | the SAME cap and the SAME error as the hash join, from one key: `[performance] join_memory_limit_mb` / `--join-memory-limit-mb` (`HELIOSDB_HASH_JOIN_MEM_MB` still overrides), default 1 GB. **The cap covers EVERY nested-loop right input, not only the RIGHT/FULL-with-residual shape**: a LATERAL or theta join whose right input exceeds the limit is now refused where it previously completed slowly — raise the key for it. It covers exactly those two materializations and is not a whole-engine memory bound: the INDEX nested loop still buffers its entire join RESULT with no cap and no accounting |
| `… JOIN … ON a.id = b.id AND a.x = (SELECT max(x) / 0 FROM analytics.mc WHERE mc.k = 1)` (an UNCORRELATED subquery over a SCHEMA-QUALIFIED relation) | `0A000 correlated subquery in JOIN ... ON is not supported` — the correlation test compared the scan's resolved key (`analytics.mc`) with the column qualifier (`mc`) verbatim, so a self-contained subquery looked correlated and the real diagnostic was replaced | the subquery's own error: both spellings of a scanned relation are registered, so only a qualifier no scope inside the subquery provides counts as an outer reference |
| `SELECT a.id FROM a NATURAL JOIN b NATURAL JOIN a` (a reference qualified by a relation the FROM clause names TWICE — PostgreSQL: `table name "a" specified more than once`) | the row, resolved against the first `a` | `42712 table name "a" specified more than once` — the range table carries two entries called `a`, so the qualifier names no single one. A move TOWARDS PostgreSQL, which refuses the whole FROM clause; we are still lenient in that `SELECT * FROM a NATURAL JOIN b NATURAL JOIN a`, which names neither `a`, plans and returns the join (never a tautology) |

Deliberately unchanged (lenient, pinned). First, the one people ask about: **`NATURAL JOIN` is not
a behaviour change in this release.** v4.31.1 lowered it to the same bare `=` pair this release
lowers it to and already returned the join — every join type, chained three and four tables deep,
and through a CTE / view / derived-table side — and it still does; it appears nowhere in the table
above because there is nothing to report. What is new around it is `JOIN … USING`, which v4.31.1
did not lower at all. Then: the real table name still resolves while an alias is in
scope (`SELECT t.id FROM t AS t1`; PostgreSQL raises `42P01`) — it can only name the same relation;
an unqualified name two `FROM` entries share still takes the first match; column aliases are not
case-folded in the RowDescription (`SELECT id AS Foo` still describes a field named `Foo`) — but
`ORDER BY foo` / `ORDER BY total` now find `AS Foo` / `AS Total` the way PostgreSQL's parse-time
folding does (the sort key is folded up to the alias; the field name is untouched). `UPDATE … FROM
s` and `DELETE … USING s` keep planning: the `FROM` / `USING` entries are in scope for `SET` and
`WHERE` as in PostgreSQL, and the DML executor evaluates against the target's row as it always did
(no join support in the DML executor — unchanged). No scope is pushed for trigger `WHEN`
conditions, `CHECK` constraints, index expressions, tenant/RLS predicates or `ON CONFLICT`
conflict targets, which are lowered exactly as before (the `DO UPDATE` SET / WHERE now resolve
against the INSERT target). The 42712 wire classification anchors on both halves
of `table name "a" specified more than once`, so the CTAS refusal `column "x" specified more than
once` keeps its class. Unchanged and stated: a bare `SELECT *` over a join whose sides share a
column name still reads the first slot for both (pre-existing, filed separately); the hash-join
key resolver still matches COLUMN names ASCII-case-insensitively (a quoted `"Id"` binds to an
unquoted `u.id` key reference where PostgreSQL says 42703 — lenient, never a wrong row: a side
carrying both `"Id"` and `id` is ambiguous, the term is declined and the exact-case evaluator
decides; the same leniency the direct-column path has had since c3); a target the catalog cannot
describe is recorded opaque, so `UPDATE nosuch SET v = v + 1` and `INSERT INTO nosuch … DO UPDATE
SET v = v + 1` stay the executor's 42P01, never 42703. Pinned by
`tests/gh_issue_29.rs`, `tests/gh_issue_29_resolution.rs`, `tests/prisma_p0_returning_names.rs`
and the `gh29_c1_*` / `gh29_c2_*` / `gh29_c3_*` / `gh29_c4_*` / `gh29_c5_*` / `gh29_c6_*` /
`gh29_c7_*` / `gh29_c8_*` / `gh29_c10_*` / `gh29_c11_*` / `gh29_c12_*` wire tests (the `gh29_c7_*` and `gh29_c8_*` blocks drive
Parse / Bind / Execute with a real bind value). There are THREE read pipelines, not two, and all
three are pinned: `query()` and `query_params_with_schema()` (reached by
`query_params_with_columns` and the PyO3 binding) run the five optimizer rules, while
`query_params()` / `query_params_for_session()` — the embedded params API AND the PostgreSQL
extended protocol, which routes through `parameterized_plan_cached` — run none of them. The
extended protocol is the optimizer-FREE path;
`the_parameterized_on_corpus_also_runs_through_the_optimizer_running_pipeline` adds the
optimizer-running params path so no pipeline is covered only by assumption.

**Breaking, library surface** (`heliosdb_nano::sql::executor`, re-exported at
`src/sql/executor/mod.rs`): the three public join-operator constructors take the statement's bind
values, because every evaluator a join builds for a condition now carries them. Nothing in-tree
constructs these from outside `join.rs`; an embedded consumer that does must pass a (possibly
empty) parameter vector.

| before | now |
|---|---|
| `HashJoinOperator::new(left, right, join_type, on_condition, timeout_ctx)` | `HashJoinOperator::new(left, right, join_type, on_condition, parameters: Vec<Value>, timeout_ctx)` |
| `HashJoinOperator::new_build_left(left, right, join_type, on_condition, timeout_ctx)` | `HashJoinOperator::new_build_left(left, right, join_type, on_condition, parameters: Vec<Value>, timeout_ctx)` |
| `NestedLoopJoinOperator::new(left, right, join_type, on_condition, timeout_ctx)` | `NestedLoopJoinOperator::new(left, right, join_type, on_condition, parameters: Vec<Value>, timeout_ctx)` |

`HashJoinOperator::DEFAULT_MEMORY_LIMIT_MB` is gone with it: the limit is resolved from
`[performance] join_memory_limit_mb` / `--join-memory-limit-mb` / `HELIOSDB_HASH_JOIN_MEM_MB`.

Known gaps and a performance note, stated. Physical-operator changes from the residual work:
a join whose ON carries a residual now takes the nested-loop join under RIGHT / FULL (it was a
hash join plus a post-join filter, which returned wrong rows), and a compound ON no longer takes
the index nested loop (it dropped every term but the first). Neither shape was previously correct,
so nothing that was right got slower; plain `Column = Column` equi joins — every PK/FK join, and
every perf-gate workload — are untouched: the direct slot-index key path is decided first and the
per-term binder is skipped exactly as before, and the pairs are now bound ONCE at planning instead
of twice (pre-check plus constructor). A join carrying a residual is now handed the KEYED part and
the residual SEPARATELY, so a candidate pair re-checks only the residual (not the equality terms
the hash lookup already proved) and the bucket is streamed in place instead of every surviving
build tuple being cloned into a vector; and a projected join whose operator already carries the
whole ON condition no longer has that same condition stacked on it a second time as a filter; and
that per-candidate-pair residual check now reads the two tuples through a BORROWED pair view
instead of allocating a combined tuple (a deep clone of every value of both) per pair, the same
zero-copy seam the nested loop has used since R3.5.

**Known deviation from PostgreSQL, stated and accepted.** Both operands of a `NATURAL`/`USING`
term are unqualified, so each side is keyed on the FIRST column of that name it carries. Under
`INNER` that is PostgreSQL's merged value because both contributors hold the same value; under
`LEFT` it is too, because PostgreSQL merges to the LEFT contributor — which is the first column —
even though on an unmatched left row the RIGHT contributor is NULL and the two therefore do NOT
hold the same value. Under `RIGHT` and `FULL` they part company. The rule is "the first column",
never "the merged one". Three cases where they differ: a chained join whose left input tops out in
a `RIGHT` or `FULL` join (PostgreSQL merges to the right contributor / `COALESCE(left, right)`),
so `a NATURAL RIGHT JOIN b NATURAL JOIN c` can lose or NULL-extend rows PostgreSQL matches; a
reference to the shared name over a wildcard side whose body is topped by a `NATURAL RIGHT`/`FULL`
join (`SELECT j.id FROM (SELECT * FROM a NATURAL RIGHT JOIN b) j`), where the first slot is the
NULL-extended left contributor and we answer NULL where PostgreSQL — which MERGES that column
rather than calling it ambiguous — answers with the right contributor's value
(`a_right_or_full_topped_wildcard_body_answers_null_where_postgresql_merges`); and a left input
whose two same-named columns were never equated AT ALL (`a JOIN b ON a.x = b.x`, both carrying
`id`, then a `NATURAL JOIN` on `id`), where PostgreSQL has two distinct `id` columns and calls the
name ambiguous. This is what the engine does
today — it is not a regression — and it is a face of the un-merged output arity rather than a
separate bug: `NATURAL JOIN` and `JOIN … USING (c)` still emit the join column ONCE PER SIDE
(`(id, a, id, b)`) where PostgreSQL merges it to `(id, a, b)`, so a `SELECT *` over such a join
already writes the first contributor into both slots and the merged value is not reachable by name
at all. The same first-column rule is what `j.id`, the bare `id` and `j.*` over a wildcard-expanded side
resolve to (see the `SELECT id FROM (SELECT a.id, b.id …) s` row above), and what a reference to a
materialized view's doubled stored column resolves to: where PostgreSQL would call that ambiguous —
or, for a `RIGHT`/`FULL`-topped body, would MERGE it and answer with a value we return as NULL — we
answer with the first slot, which is what v4.31.1 answered and what `SELECT * FROM j` itself
returns. Merging the output column is a change of output arity, its own contract move, and
is filed separately; until it lands this deviation stands. Also still stated: a bare outer column reference in an ON subquery is not
reported as a correlation (it keeps the subquery's own error); a residual under `RIGHT`/`FULL` is
still O(n·m), now bounded rather than unbounded; and the index nested loop's own result buffer is
not covered by the cap (the configuration key, the flag help and `config.example.toml` all say so —
this key bounds the hash join's build side and every nested-loop right input, and nothing else).

**Physical plan for a `NATURAL`/`USING` join, stated.** Because both operands are bare, such a term
takes neither the direct slot-index key path (`build_direct_join_key_indices` needs each operand to
match exactly ONE side, and a bare name both sides carry matches both) nor the index nested loop
(which requires a qualified operand naming the right table). It is bound by the per-term key binder
and takes the HASH join — which is what `NATURAL JOIN` did through v4.31.1 as well, since v4.31.1
lowered it to the same bare pair. `USING` previously took no join condition at all. Plain
`Column = Column` joins written with qualifiers — every PK/FK join and every perf-gate workload —
are unaffected and still take the direct path.

New tunable (quality gate 5): `[performance] join_memory_limit_mb` in `config.toml`, the
`--join-memory-limit-mb` flag on `heliosdb-nano start`, or the pre-existing
`HELIOSDB_HASH_JOIN_MEM_MB` environment variable (which still wins). One knob bounds BOTH join
materializations — the hash join's build side and the nested loop's right input — and both raise
the same error naming all three ways to raise it. Default 1024 MB, unchanged from the hash join's
previous hardcoded default.

### Confirmed — GH#29: five items reported against 3.58.1

| # | 3.58.1 behaviour | Status on main | Shipped in | Pinned by |
|---|---|---|---|---|
| 1a | `INSERT/UPDATE/DELETE … RETURNING` (unparameterised / simple protocol) persisted through `ROLLBACK` | Fixed | pre-4.31.0 — `execute_returning_for_session` always joined the session transaction | `wire_tests::simple_protocol_insert_returning_still_honours_rollback`; `gh_issue_29::item1_text_family_returning_is_undone_by_rollback` |
| 1b | same, bound parameters over the extended protocol (GH#30) | Fixed — GH#30 can be closed; the comment asking to keep it open for 4.31.0 is stale | 4.31.0 ("parameterized INSERT/UPDATE/DELETE … RETURNING escaped the session transaction") | `tests/prisma_p0_extended_returning_txn.rs`; `wire_tests::extended_parameterized_insert_returning_honours_rollback`; `gh_issue_29::item1_params_family_returning_is_undone_by_rollback` |
| 2 | `SELECT "t1"."id" FROM "public"."t" AS "t1"` → `Column 't1.id' not found` on psql, worked on extended | Fixed as reported; not reproducible on either protocol (planner, optimizer and executor are shared — there was never a protocol split). Five adjacent alias/qualifier defects found while confirming it are fixed in this release (see BREAKING above): unquoted mixed-case alias; `a.*` over a self-join; `bogus.*` widened the row; a sub-select's alias; an unknown column on an empty table was not an error | ≤4.31.1 for the reported form; the adjacent five in this release | `gh_issue_29::item2_*` (6), `wire_quoted_table_alias_resolves_on_both_protocols`, `wire_simple_query_alias_spellings`; the five by `alias_unquoted_mixed_case_qualifier_resolves`, `alias_qualified_wildcard_selects_only_that_aliass_columns`, `adjacent_defect_wildcard_with_an_unknown_qualifier_is_silently_widened`, `alias_on_a_derived_table_qualifies_its_columns`, `control_a_nonexistent_column_still_errors` |
| 3 | `CREATE TABLE c (v CHAR(32))` → "Data type not yet supported: Char(…)" | Fixed on the text family. Known adjacent gap, not CHAR-specific: `CREATE TABLE` over the extended/parameterised route has no handler at all (`src/lib.rs`, "COVERAGE CONSTRAINT") | 3.58.3 | `gh_issue_29::item3_char_spellings_matrix`, `item3_char_column_is_introspectable`; `wire_simple_query_char_n_ddl_and_readback` |
| 4 | `SELECT count(*) FROM information_schema.columns WHERE table_name='Account'` → 0 | Fixed — the wire router defers the view to the planner; the `COUNT(*)` storage fast path declines for registry-backed views | 3.60.4, then 4.20.0 (catalog unification) | `tests/catalog_introspection_tests.rs`; `gh_issue_29::item4_*` (5); `wire_simple_query_information_schema_columns_count_with_where_filter` |
| 5 | `payload #>> '{b,c}'` → "Binary operator not yet supported: HashLongArrow" | Fixed | 4.23.0 (4.21.0 first replaced the wrong `#>` → inner-product mapping with a loud error) | `tests/json_path_operators.rs`; `gh_issue_29::item5_*`; `wire_simple_query_json_operators` |
| doc | "`TEXT` ordering uses C (byte-order) collation — state it in the SQL reference" | Done | this release | `docs/llms.txt` SQL dialect notes, `README.md` Data Types; `gh_issue_29::doc_text_ordering_is_byte_order_c_collation` |

Campaign commits relevant to the family: cd20a79 (GH#21/24 UNIQUE), d1c48b3 (GH#27 FK), 28f0fc5
(GH#23 — RETURNING bound once, NULL substitution removed; the RETURNING half of this family).
JSON operator support: `->` `->>` `#>` `#>>` `@>` `<@` `?|` `?&` work on both families and both
wires; the bare `?` cannot without breaking `?` placeholders — use `col ?| ARRAY['key']`
(pinned by `gh_issue_29::bare_question_mark_json_exists_is_still_unreachable`). The `docs/llms.txt`
JSONB bullet, which advertised `?` and omitted five working operators, is corrected in the same
change, and `CHAR(n)` (supported since 3.58.3) is now listed in the README data-type table.

### Fixed — `ALTER TABLE … ADD COLUMN … REFERENCES` silently discarded the foreign key (GH#27, residual)

`ALTER TABLE t ADD COLUMN p INT REFERENCES parent(id)` added the column and threw the constraint
away: a parent that did not exist was accepted without a `42P01`, and a parent that did exist was
never enforced — a migration reported success and produced a database with no referential
integrity, the exact defect GH#27 reported for `CREATE TABLE` and v4.31.0 fixed there only. The
planner now plans the statement as the pair of operations it is shorthand for (`ADD COLUMN`, then
`ADD FOREIGN KEY`), so the foreign key goes through the same validation, naming and index creation
as an explicit `ALTER TABLE … ADD FOREIGN KEY`. Every foreign-key target in a multi-operation
`ALTER TABLE` is validated before the first operation mutates anything, so a rejected statement
leaves no column behind.

`ALTER TABLE t ADD [CONSTRAINT c] FOREIGN KEY (p) REFERENCES parent` — with no referenced-column
list, as PostgreSQL allows — was a hard parse error (`Expected: a list of columns in parentheses`);
it now parses in `ALTER TABLE … ADD` and in `CREATE TABLE`, and binds to the parent's PRIMARY KEY
at DDL time.

That default now fails closed the way PostgreSQL does: a list-less `REFERENCES t` against a table
with no primary key is rejected with `42704 there is no primary key for referenced table "t"`
(previously an EMPTY referenced-column list was persisted — a constraint enforced by nothing), and
a referencing/referenced column-count mismatch is rejected with `42830 number of referencing and
referenced columns for foreign key disagree`. The first is `42704 undefined_object`, the second `42830 invalid_foreign_key`, on the
PostgreSQL wire and `1215 ER_CANNOT_ADD_FOREIGN` on the MySQL wire. Both executor families
(simple and extended protocol) report the same codes.

### Fixed — UNIQUE constraints could be silently unenforced in two more spellings (GH#21, GH#24)

v4.31.0 fixed the column-level form of this bug. The same fail-open survived for `CONSTRAINT ux
UNIQUE (a, b)` on a second table when any earlier table already used the constraint name `ux`, and
for two unnamed table-level `UNIQUE (...)` constraints on one table whose synthesised names
coincided. The catalog handed the user's constraint name to the ART index manager, which uses it
verbatim as the key of a database-global map; a collision returned `IndexAlreadyExists`, the caller
swallowed it at debug level, the CREATE succeeded, `\d` showed the constraint, and nothing enforced
it.

Constraint-backed indexes now get a minted key (`{table}_{cols}_key`, falling back to the smallest
free suffix) while the user's constraint name rides along as a label, so `23505` text and Prisma's
P2002 target still name the constraint the user wrote. Registration is fail-closed on the DDL path:
a CREATE TABLE / ADD CONSTRAINT that cannot install a declared constraint errors and unwinds.
`DROP CONSTRAINT` retires the whole rule by column set, and the planner-propagated `ColumnDef.unique`
flag is cleared, so one SQL declaration no longer leaves two claims and a phantom index. At open, an
unresolvable constraint keeps the log-and-continue behaviour deliberately, because `RENAME COLUMN` /
`DROP COLUMN` still do not update constraint records (sprinter 0f258ed23d13) and a write-block there
would brick any table whose column was ever renamed.

### Tests — GH#22, GH#25, GH#26 and GH#30 pinned as permanent regression suites

The four issues verified fixed on main — `INSERT … ON CONFLICT DO UPDATE` inserting a duplicate,
BYTEA over the PostgreSQL extended protocol, the `pg_advisory_lock` family, and parameterized
`RETURNING` inside `BEGIN … ROLLBACK` — now have repro suites in `tests/` and on the wire, so a
future regression fails the gate instead of going unnoticed.

## [4.31.1] - 2026-09-07

### Fixed — DATA LOSS on upgrade: opening a store re-executed its whole logged history

**Any 3.x store opened by 4.30.0 or 4.31.0 could silently lose a table and its rows.** Nano keeps a
logical write-ahead log inside the store. On open it replayed *all* of the retained log, with no
record of what had already been applied — the replay function's own comment noted that a production
implementation would track a checkpoint and replay only past it. The intended design was "replay
once, then truncate", which never happens for a store written by a version that did not truncate,
so the first open by a newer binary re-executed history against tables that legitimately exist now.

Found by upgrade-testing a real Cloud store: its retained log still held `CreateTable
organizations_new` and `DropTable organizations` from a create-copy-drop-rename maintenance, and no
rename entry at all, because that log operation did not exist when the maintenance ran. Every open
therefore recreated the empty table and dropped the live one. A whole-keyspace diff across a single
open showed the table's catalog record and its customer row removed, and an older schema
resurrected under the `_new` name.

The log now carries a durable checkpoint meaning "everything at or below this point is already
applied", written atomically with the truncation that follows a replay; recovery replays only past
it. A store with no checkpoint — every store written before this release — adopts its highest
retained position instead of replaying, because re-executing that history is proven to destroy live
data while the committed data is already durable in the underlying store. Replayed DDL that would
destroy rows now logs a loud warning first, so a future occurrence is visible rather than silent.

Verified against a copy of the affected production store: before, the table and its row are gone
after one open; after, they survive that open and two further reopens. Genuine crash recovery is
unchanged and pinned by a test that a post-checkpoint entry is still replayed, so the fix cannot
degrade into "replay nothing".

**Operators upgrading in place:** the container now runs as uid 999 rather than root, so
`chown -R 999:999` the data volume before starting, otherwise the store's lock file cannot be
opened.


### Fixed — OAuth sign-in could never work: nothing wired the configured providers into the server

`GET /auth/v1/authorize?provider=google` answered 503 "OAuth is not configured" however the
operator filled in `[[api.oauth_providers]]`. The Authorization Code + PKCE flow was fully
implemented and the config was fully parsed, but nothing connected the two: the call that attaches
the provider registry to the running server had no callers, so the registry was always absent.

It survived because the HTTP router was assembled twice, independently — once at startup and once
in the test suite — so every test could pass while the production path lacked the wiring. Both now
build through one shared constructor, which also carries the schema bootstrap and the JWT-key
handling, so a future gap of this shape fails the tests too.

Configuration mistakes fail closed and are logged: an unknown provider name is refused with the
supported set named, a provider that fails to build is refused and supersedes any earlier entry for
the same name, and blank credentials are rejected up front rather than sending the user to a
provider that will reject them. With no providers configured the endpoint keeps returning "not
configured" rather than claiming the provider is unknown.

`config.example.toml` gains the `[api]` section it never had, documenting `jwt_secret`, `anon_key`,
`service_role_key` and `[[api.oauth_providers]]`, entirely commented out.

### Security — configuration secrets are redacted in debug output

`ApiConfig` and `OAuthProviderConfig` derived `Debug` while holding the JWT signing key, the
service-role key (which bypasses RLS), the anonymous key and every OAuth client secret. Nothing
printed them, but a single future debug log line would have leaked all of them at once. Both types
now render secrets as `<redacted>` while still distinguishing an absent value from a redacted one;
serialization is unchanged, so writing config back out still carries real values.


## [4.31.0] - 2026-09-07

### Fixed — UNIQUE was enforced only for the first table to use a column name; every spelling now enforces; ON CONFLICT never duplicates; FK targets validated at DDL

The Partner Portal saw "state-dependent" uniqueness: identical DDL rejected duplicates in one run
and accepted them in the next, a fresh table lost a constraint an older one had, and a table with
two UNIQUE columns behaved differently depending on which column was violated first. Root cause:
column-level UNIQUE indexes were registered in a process-global name map under the bare column
name, so the first table to declare `login UNIQUE` owned the name and every later table's index
registration failed silently — leaving those constraints enforced by nothing.

Now: constraint indexes are named per table; a registration that cannot enforce fails the DDL;
table-level `UNIQUE (col)`, `CREATE UNIQUE INDEX` and `ALTER TABLE … ADD CONSTRAINT UNIQUE` all
create the same enforced, durable constraint (existing duplicates are rejected with 23505 at
creation); quoted identifiers in table constraints resolve; `DROP CONSTRAINT` / `DROP INDEX`
remove exactly what they name and never an index another table or the primary key still owns.
`INSERT … ON CONFLICT (target) DO UPDATE` resolves the target against every unique constraint
(inline, table-level, composite, unique index; quoted or unordered), updates the existing row,
re-raises 23505 for a collision on a different constraint, and rejects targets without a unique
constraint with 42P10 — so Prisma upserts, including composite ones, no longer insert
duplicates. `REFERENCES t(c)` is validated when the table is created or altered (42P01 / 42703).

Two older index-maintenance defects were reachable behind it and are fixed too: the text-family
`ON CONFLICT … DO UPDATE` leg maintained indexes from the PROPOSED row's values instead of the
updated row's pre-image (a bystander row could lose its index entries, and the updated row
vanished from equality lookups on its unique column while a scan still found it), and the
autocommit `UPDATE … RETURNING` path — Prisma's update shape — performed no ART index
maintenance at all (after changing a unique column, `= new value` missed and `= old value` still
matched; re-inserting the vacated value was wrongly rejected). Index maintenance now visits every
index and reports the first error instead of abandoning the rest mid-loop; a refused INSERT that
never stored its row leaves no index entry behind, while a row that is already stored always keeps
its primary-key entry; NULLs are distinct under every UNIQUE spelling (single and composite) on
every insert, update and upsert path; an UPDATE is never reported as a duplicate of its own row
— including the plain `UPDATE t SET v = <a value no other row holds>`, which failed with 23505 on
every table declaring `UNIQUE (v)` at table level, because that spelling is recorded as two
constraints over one column and the per-statement duplicate check counted the row against its own
first pass (both executor families, with and without RETURNING);
and `ALTER TABLE … RENAME TO "Quoted"` resolves its target like CREATE TABLE does, keeps the
source schema (a different schema qualifier is rejected as in PostgreSQL), and carries the
table's constraint, identity and partition records with it.

Operators: an ART index snapshot written by an earlier release names indexes the old way, so the
first open after upgrading rebuilds them from rows (correct, one slower open); duplicates that an
unenforced constraint let in earlier surface as 23505 when the constraint is rebuilt.

### Fixed — a session transaction deadlocked against ITSELF when it wrote the same row twice

Over the wire (per-session transactions carry a lock manager; embedded transactions do not), a
transaction that updated a row and then updated it again — two plain UPDATEs, or Prisma's
create-then-update inside one `$transaction` — failed the second statement with
`Deadlock detected` (40P01) although no other transaction existed: lock compatibility ignored who
was asking, so a transaction's own write lock counted as a conflict, and the wait-for graph then
recorded a self-edge the cycle detector reported. The lock manager is now re-entrant for the
holder (re-request and uncontended read-to-write upgrade are granted, a re-entrant read never
downgrades a held write), and a requester is never recorded as waiting on itself. Behaviour
between different transactions is unchanged.

### Fixed — parameterized INSERT/UPDATE/DELETE … RETURNING escaped the session transaction (Prisma `$transaction`)

Over the extended protocol, a DML statement with bound parameters AND a RETURNING clause was
executed through a session-less entry point that used the global transaction slot, so inside an
explicit BEGIN it wrote straight to storage and autocommitted: ROLLBACK did not undo it, other
connections saw it, and `ROLLBACK TO SAVEPOINT` could not reach it. Every Prisma write is exactly
that shape, so interactive transactions were not atomic. The parameterized RETURNING path now
mirrors the simple-protocol one: it joins the session's transaction, reads its own uncommitted
writes, stays invisible to other sessions until COMMIT, and is discarded by ROLLBACK and by
ROLLBACK TO SAVEPOINT. Outside a transaction it still autocommits.

### Fixed — RETURNING names and types qualified columns like PostgreSQL (Prisma create/update)

`INSERT … RETURNING "public"."Account"."id"` — the statement Prisma emits for every write — came
back with the raw expression text as the field name and typed TEXT, with values serialised as
text; Prisma mapped rows by name and raised P2023 on the types. A qualified column reference in a
RETURNING list is now lowered to the target table's column, so it is named `id`, typed by the
catalog (int4/bool/timestamp…), and encoded accordingly, on both wire protocols and both executor
families. Unaliased expressions are named by the same rule the SELECT list uses (a function call
by its name). The client-side rename/type shim the Partner Portal added is no longer needed.

### Added — `pg_advisory_lock` family (session and transaction scope)

`pg_advisory_lock`, `pg_try_advisory_lock`, `pg_advisory_unlock`, `pg_advisory_unlock_all`,
`pg_advisory_xact_lock`, `pg_try_advisory_xact_lock` in the `(bigint)` and `(int, int)` forms —
what `prisma migrate` needs (`pg_advisory_lock(72707369)`). Locks are process-global, owned by the
connection's session, re-entrant, released at COMMIT/ROLLBACK for the transaction scope, on
disconnect for everything, and by `DISCARD ALL` for the session scope. A blocking acquire honours
`statement_timeout` and holds no engine lock while waiting. New `pg_advisory_locks` system view and
`[locks] advisory_max_per_session` setting. The `_shared` variants are not provided (they fail with
42883 rather than being served as exclusive locks).

### Security — `mcp-endpoint` builds: the HTTP listener never started, and the duplicate `/mcp` was unauthenticated

Since v4.27.0 (which mounted the BaaS router on the HTTP listener) every binary built with
`--features mcp-endpoint` panicked at startup on `Overlapping method route: POST /mcp` and the
HTTP port never came up: `ApiServer` mounted its own copy of the MCP routes without bearer
auth or the bind-safety check, next to the authenticated mount from `main.rs`. The
unauthenticated copy is removed; the token-checked, bind-safety-checked mount is the only one.
A composition test now builds the listener router exactly as the binary does and asserts
401 without the bearer / 200 with it. Default builds (crates.io, PyPI wheel, the Docker image)
do not include the feature and were not affected.

### Fixed — MCP `tools/list` now always includes `inputSchema`

Real MCP clients (Claude Code, Codex CLI, MCP Inspector) received tools without a schema
and could not build typed calls: `inputSchema` was only sent with a non-standard
`params.verbose = true`. It is now unconditional, as the MCP `Tool` schema requires;
`verbose` only adds the non-spec extras `category` and `requiresDatabase`.

### Security — dependency advisories (lockfile only)

`h2` 0.4.13 → 0.4.19 closes RUSTSEC-2026-0258 (unbounded empty DATA frames) on the HTTP
listener that serves the BaaS/REST/MCP routes on `--http-port`; `chacha20` 0.10.1 → 0.10.2
replaces a yanked release reachable only from the benchmark harness; `lru` 0.12 → 0.18 closes
RUSTSEC-2026-0253 (`LruCache::pop()` panic safety — a method this codebase never calls).

`oauth2` 4.4 → 5.0 closes the rest. oauth2 4.x pinned `reqwest` 0.11, which dragged a SECOND
HTTP stack (`hyper` 0.14, `h2` 0.3, `rustls` 0.21, `rustls-webpki` 0.101) alongside the
`reqwest` 0.12 / `hyper` 1.x / `rustls` 0.23 used everywhere else. That stack carried the h2
advisory above on the OAuth client side, where no patched 0.3.x exists, plus RUSTSEC-2026-0098,
-0099 and -0104 against rustls-webpki 0.101 — three advisories this project had been carrying as
documented `deny.toml` ignores whose stated remedy was this very upgrade. The upgrade removes 19
crates from the lock file and adds none, no other crate changes version, and the three ignores are
DELETED rather than renewed: `cargo deny check` is green on advisories, bans, licenses and sources
with no suppression in that chain. Operators configuring OAuth providers get more specific errors
from a failed token exchange (oauth2 5's own transport `Display` is a stub, so the message now
carries the underlying cause chain); the flow, the settings and the endpoints are unchanged.

### Fixed — `FROM generate_series(1, n) AS g` could not be referenced as `g` (PGConf.Brasil #10)

`SELECT g FROM generate_series(1, 3) AS g`, `SELECT g.g FROM generate_series(1, 3) g` and
`SELECT u FROM unnest(ARRAY[1,2,3]) AS u` all failed with `Column 'g' not found in schema`,
reproduced over the PostgreSQL wire on v4.30.0. PostgreSQL names the single output column of a
scalar-returning table function after the table alias when no column list is given; Nano used
the alias only as the source-table name and kept `generate_series` / `unnest` as the column name.
Both places that derive that schema — the logical plan (which `SELECT *` expands from) and the
executor (which the rows carry) — now use the same precedence: explicit column list (`g(i)`),
then table alias (`AS g`), then the function name. The alias-less form and `g(i)` are unchanged
and pinned by tests. Nine new tests in `tests/generate_series_alias_tests.rs`, seven of which
failed on the unfixed tree.

Not in this change: `generate_series` in the SELECT list (`SELECT generate_series(1, 3)`) still
reports `Unknown scalar function` — set-returning functions in the projection are a separate
feature (sprinter item filed).

## [4.30.0] - 2026-09-04

Seven fixes from the PGConf.Brasil 2026 lightning-demo capture, each verified still present on
the prior release by direct repro and each guarded by a test that failed before the fix.

### Fixed — vector KNN silently returned non-KNN order (worst-case for a vector store)

`… ORDER BY embedding <=> <operand> LIMIT n` returned rows in arbitrary (id) order, with NO
error, whenever the ORDER BY key could not be evaluated — an unmaterialised scalar subquery, a
vector literal in an unrecognised format, a dimension mismatch, a NULL parameter. The top-k
operator swallowed the evaluation error and sorted every row on a NULL key. It now surfaces the
error, exactly as the non-LIMIT sort path and the SELECT list already did.

### Fixed — vector text format: `{…}` rejected, `[…]` printed as `{…}`

The PostgreSQL wire printed vectors as `{1,2,3}` but every SQL-side parser accepted only
`[1,2,3]`, so a value read from a `SELECT` could not be pasted into a `WHERE`; and a `{…}` operand
was silently mis-ordered rather than rejected. There is now one shared vector-text parser that
accepts `[…]`, `{…}` and bare `1,2,3`; the wire prints pgvector's `[…]`; and every distance
operator rejects a non-vector operand identically.

### Fixed — multi-row `INSERT … VALUES` with vectors was O(n²) (~60 s per 500-row statement)

The `DECIMAL`→`NUMERIC` statement preprocessor called `to_uppercase()` on the entire remaining
statement at every character position — quadratic, and paid by every statement before parsing. A
1.45 MB multi-row vector INSERT took ~60 s. It is now a single linear, quote-aware scan with a
fast exit when the statement contains no `DECIMAL` at all.

### Fixed — `CREATE DATABASE BRANCH x FROM main` required `AS OF`

`AS OF` is now optional and defaults to `AS OF NOW`, matching the documented grammar. A present
but empty `AS OF` is still an error.

### Fixed — `AS OF TIMESTAMP` diagnostics and parsing

A timestamp with no snapshot at or before it now reports the interpreted instant and the
available snapshot range instead of a bare "No snapshot found"; fractional seconds and explicit
UTC offsets now parse.

### Fixed — unaliased aggregate column name

`SELECT count(*)` now names the column `count`, as PostgreSQL does, rather than `count(...)`. - 2026-09-02

### Fixed — **`INSERT … SELECT` now participates in the enclosing transaction** (#100)

Through 4.28.0, `BEGIN; INSERT INTO t SELECT …; ROLLBACK;` **left the rows** — on psql, MySQL, the
REPL, the embedded API and every extended-protocol driver. Both executor arms wrote each row
straight to storage with a call that takes no transaction, while holding a live transaction and
using it for the foreign-key probe a few lines earlier. Found by the ACID audit; never reported.

Inside a real transaction the rows are now staged through the same transactional path a
multi-row `INSERT … VALUES` uses: written at COMMIT, removed by ROLLBACK, undone in the ART and
HNSW indexes, with the row-id counter staged so a restart cannot hand out already-used ids. A
failure on row N inside a transaction now removes rows 1..N-1. A chained
`INSERT INTO stage SELECT …; INSERT INTO final SELECT … FROM stage` in one transaction sees the
staged rows.

**Scope, stated exactly.** Autocommit is unchanged: it runs through an implicit transaction that
carries no logical WAL, so staging under it would silently drop replication ops for HA standbys.
Consequently a mid-statement failure under *autocommit* still leaves the earlier rows — a
pre-existing, secondary audit finding, now filed. `CREATE TABLE … AS` population also stays on the
engine path so its compensating drop remains correct; DDL is non-transactional on this engine. A
tenant context or a branch falls back to the engine path, as the multi-row fast path already does.

New knob `[performance] insert_select_txn_batch_rows` (default 1000; `0` = one chunk) bounds the
transient per-chunk buffer.

**Breaking** only for anyone who relied on `INSERT … SELECT` rows surviving a `ROLLBACK`. That
was never a feature.

## [4.28.0] - 2026-09-02

### Changed — **BREAKING**: a NULL into a plain `INT PRIMARY KEY` is now rejected, as in PostgreSQL

Through 4.27.0, `INSERT INTO t (id, v) VALUES (NULL, 'x')` — and `INSERT INTO t (v) VALUES ('x')`
— on `t (id INT PRIMARY KEY, v TEXT)` **succeeded** and silently invented a primary key from the
row id. PostgreSQL raises `null value in column "id" violates not-null constraint` for both. Nano
now does too, on every insert shape and both executor families.

**`SERIAL` / `BIGSERIAL` / `IDENTITY` primary keys are unaffected** and still auto-fill when omitted
or explicitly NULL. The planner already marks those columns nullable precisely so the storage
layer can fill them; the defect was a `primary_key` exemption in the NOT NULL checks that could
only ever fire for a plain non-nullable key, where it was wrong.

**If you relied on the old behaviour**, declare the column `SERIAL` (or `GENERATED … AS IDENTITY`)
— that is the shape that means "generate it for me".

Also in this release: two HNSW backfill tests asserted exact nearest-neighbour *rank* on an
approximate, randomised index — one between two vectors ~0.006 apart, the other an exact-copy
probe at `k=1` over 3-dimensional synthetic vectors — and each flaked a release gate while
passing against the identical binary elsewhere in the same run. Both now assert what their names
claim, that the backfilled row is *reachable*, which still fails if backfill breaks.

## [4.27.0] - 2026-09-01

### Added — the built-in BaaS HTTP layer is now actually served (**behaviour change on port 8080**)

The README's opening line advertises a "built-in BaaS layer (Auth, REST API, Realtime)" and
prints a working `curl -X POST …/auth/v1/signup`. On every released binary those endpoints
returned **404**: the `start` command's HTTP listener served `/` and `/health` and nothing else,
and the REST / Auth / Realtime / Swagger router existed only as a library API that nothing
mounted. It is mounted now. `/version`, `/docs`, `/openapi.json`, `/rest/v1/*`, `/auth/v1/*` and
`/realtime/v1/websocket` respond; the README's signup example returns a real session.

**Review your exposure before upgrading.** Port 8080 (`--http-port`) previously exposed
effectively only a health check. It now exposes a REST API, authentication endpoints, a realtime
websocket and Swagger UI.

Four defects had to be fixed to deliver this, each sufficient on its own to keep it dead: the
router was never mounted; the auth bridge was never constructed (every `/auth/v1/*` call would
have returned 503); its schema bootstrap was never called (the first signup would have failed on
a missing `_auth_users`); and **four hardcoded fallback JWT secrets** sat behind the path.

### Security — no shipped JWT signing key

All four hardcoded fallback secrets are gone. The signing key comes from `[api] jwt_secret`; when
unset the server generates a fresh 256-bit key per start and **warns that tokens will not survive
a restart**. Set it before relying on sessions. The previous generator produced 128 bits from a
hash seed written out twice to look like 256 — inert while nothing signed tokens, unacceptable
now that something does.

### Fixed — `/health` kept its JSON shape

Mounting the router would have silently changed `/health` from `{"status":"ok"}` to the plain
string `OK`, breaking any monitor parsing it. Caught by the gate; both handlers now return the
JSON object.

## [4.26.0] - 2026-09-01

### Security — **`--auth md5` authenticated everyone; `--auth scram-sha-256` authenticated no one** (GH#19, GH#20)

Affects 4.23.0 through 4.25.0. **If you ran `--auth md5` on a non-loopback interface, treat the
database as having been open for the lifetime of that deployment.**

`--auth md5` accepted a client with the correct password, a wrong password, or **no password at
all**. `AuthMethod::Md5` had no arm in the wire handler's auth dispatch and fell into a catch-all
that set `authenticated = true` without ever sending a challenge — which is why an empty
`PGPASSWORD` connected without even a prompt. The startup banner printed `Authentication: MD5`,
confirming a control that did not exist. md5 is now genuinely implemented (salted challenge,
constant-time compare, uniform work on the unknown-user path), and the catch-all is **deleted**:
the match is exhaustive, so a future auth method is a compile error rather than another silent
accept-everyone.

`--auth scram-sha-256` rejected every password including the correct one. The handler advertised
a fresh random salt per connection instead of the salt the stored key was derived from, so no
proof could ever verify; it also never sent `AuthenticationOk` after `SASLFinal`, and rebuilt
`client-first-message-bare` rather than using the client's bytes. All three fixed. `scram-sha-256`
is the mode to use.

### Fixed — unknown config sections are no longer silent

`[auth]` in `config.toml` was parsed, discarded and never mentioned — the real section is
`[authentication]`. Unknown top-level sections now warn and suggest the intended name.

## [4.25.0] - 2026-09-01

### Fixed — table-level composite `UNIQUE (a, b)` was enforced by nothing (#107)

Accepted by the parser, persisted, reported by the catalog views — and enforced on no write path.
A duplicate pair simply succeeded. Only the index-creation call was missing; everything below it
was already composite-capable. The index is now created at `CREATE TABLE` and re-registered and
backfilled at open, so it survives a restart.

### Fixed — `ALTER TABLE … DROP CONSTRAINT` never stopped a UNIQUE constraint enforcing

The executor removed the constraint record but never dropped the index the write path actually
probes, so a dropped UNIQUE went on rejecting rows forever.

### Fixed — the integration-test CI added in 4.23.0 was red on main

Two bugs in the workflow itself: coloured cargo output defeated the suite-name parser, and the
empty-suite rule fired on the ~49 feature-gated targets that are empty by design.

## [4.24.0] - 2026-08-31

### Fixed — `INSERT … SELECT` over the PostgreSQL extended protocol wrote to the wrong columns (#101)

On the executor family used by psycopg3 (server-side bind), JDBC, sqlx, Drizzle, node-postgres and
every REST write, `INSERT INTO t (b, a) SELECT x, y FROM s` stored `x` in the **first** column,
ignoring the column list. With type-compatible columns there was no error — the values were
simply swapped. Silent data corruption.

### Fixed — the same path enforced almost no constraints (#102)

No NOT NULL, no FOREIGN KEY, no UNIQUE, no DEFAULT fill. `INSERT INTO child SELECT …` created
orphan rows past a foreign key. Both executor families now share one row-assembly and validation
gate. An unknown column name in an INSERT column list now errors instead of being silently dropped
and shifting every later value.

### Fixed — `BEFORE INSERT … FOR EACH ROW` rewrites did not apply to `INSERT … SELECT` (#84)

Known remaining gap, pinned by a test: `INSERT … SELECT` rows are not rolled back by a surrounding
`ROLLBACK` (#100).


## [4.23.0] - 2026-08-31

Ten backlog items, most of them found by an ACID audit rather than reported. Several are
silent wrong answers on the wire; two are transaction-boundary bugs.

### Fixed — SQLSTATE could depend on the CONTENT of your data

`sqlstate_for_error` classified constraint violations by substring, and the unique-violation
arm was tested BEFORE the foreign-key arm. Because the foreign-key message interpolates the
offending row's values, `INSERT INTO child VALUES (1, 'unique')` against a missing parent
reported **23505 unique_violation instead of 23503 foreign_key_violation** — the error code
depended on what the user's data happened to contain. Both arms now anchor on structural
phrases, foreign key first.

### Fixed — ordinary table names misclassified by the SQLSTATE classifier

Three bare-substring arms (added in 4.20.0) mapped `Table 'roles' does not exist` to 42704
instead of 42P01, `Table 'functions'` to 42883, `Table 'columns'` to 42703, and — because
the role arms preceded the column arm — `Column 'role' not found` to 42704. Every arm now
anchors on the shape its emitters actually produce.

The anchors are backed by a full emitter audit, which is the part that made them correct:
`role` has 9 emitters, all double-quoted, so excluding table/relation messages is safe;
`function` has 8, of which **3 are unquoted** (`Unknown scalar function: …`), so its anchor
needs that alternative and must NOT exclude "table" — `Unknown table function` contains it.

Also: `Column 'c' already exists` now maps to 42701 (was 42P07, duplicate *table*), and
`Function 'f' already exists` to 42723 (was XX000).

### Fixed — `END;` did not commit, `ROLLBACK WORK;` did not roll back

Four independent copies of the transaction-control classifier all prefix-matched
`BEGIN`/`START TRANSACTION` but used exact matching for `COMMIT`/`ROLLBACK`. sqlparser maps
`END` to `Statement::Commit`, and `COMMIT WORK` / `ROLLBACK WORK` / `ROLLBACK TRANSACTION`
are ordinary PostgreSQL spellings — all reached the wrong executor. Replaced by ONE
classifier accepting `END`, `ABORT`, `COMMIT`/`ROLLBACK [WORK|TRANSACTION] [AND [NO] CHAIN]`
and `ROLLBACK TO [SAVEPOINT] n`.

Two hazards the collapse exposed and closed: `ROLLBACK TO SAVEPOINT` is a distinct
non-boundary variant (treating it as a plain ROLLBACK silently converts a partial rollback
into a full one), and `AND CHAIN` genuinely chains (accepting the spelling without
re-opening would leave every following statement autocommitting).

### Fixed — an unknown column in an INSERT column list was silently dropped

`INSERT INTO t (no_such_col) VALUES (1)` dropped the unknown name, shifting every later
value, and then failed with "More values than columns specified" — a message naming neither
the column nor the problem, classified as XX000. All three sites (text VALUES, text SELECT,
params SELECT) now share one resolver that errors with the column name and 42703.

### Changed — `SERIALIZABLE` now tells you what it actually is

There is no read-set tracking in the engine, so `SERIALIZABLE` and `REPEATABLE READ` are
byte-identical and both are snapshot isolation: **write skew is not prevented**. Requesting
it now emits a PostgreSQL WARNING on the wire naming the anomaly, and the new
`[storage] serializable_policy = "warn" | "error"` can refuse it outright for deployments
that need the guarantee or nothing. There is deliberately no silent-accept setting. Real SSI
remains unimplemented and is not claimed anywhere.

### Changed — DDL is documented as non-transactional, and the test now says so

`BEGIN; DROP TABLE t; ROLLBACK;` destroys the table permanently. The only guarding test
asserted `rows.is_empty() || rows.len() == 1` — a tautology that could never fail. Replaced
with a test that pins the real behaviour, and documented in the README and the transactions
skill. Making DDL transactional is tracked separately.

### Fixed — DROP TABLE leaked vector indexes and index definitions

`Catalog::drop_table` dropped ART indexes only, leaving vector-index registrations and
`meta:index:` definitions behind. Orphaned definitions do worse than warn at every open: a
later `CREATE TABLE` with the same name **inherits them**, which for a vector index means
silently wrong kNN results. Teardown now runs from the one catalog funnel, so WAL replay and
the partition cascade get it too.

### Fixed — RENAME TABLE stranded trigger records

Trigger definitions and row-mutation recipes were not re-keyed, so triggers stopped firing
and the records were orphaned under a name that no longer existed. (The DROP half was
already handled.)

### Fixed — one open transaction anywhere slowed down every other session

`COPY` demoted to a ~10× slower fallback, and — previously unfiled — plan normalization was
disabled for **all** sessions' reads, whenever any unrelated session held an open
transaction, because the gate consulted a process-wide counter. Both now consult the
caller's own transaction state. Measured effect on the vs-PostgreSQL benchmark: indexed
point-reads improved from 14,606 to 16,063 TPS (simple) and 9,729 to 11,350 (extended).

### Added — `#>` and `#>>` JSON path operators

Implemented, delegating to the existing `jsonb_extract_path` traversal so the function and
operator forms cannot diverge. (In 4.22.0 `#>` was corrected from silently computing a
vector inner product to erroring.) The traversal also gained the array-index-as-text case
(`'{items,0}'`) the old loop returned NULL for.

### Internal — the last duplicate of the PK-literal coercion rule is gone

`scan.rs`'s private copy is removed; all six call sites now share one function. A drift
between the read probe and the write probe is exactly what caused the 4.22.0 write-loss bug.
Pinned by a ~45-row coercion matrix and a bincode discriminant test asserting every
`BinaryOperator` variant's on-disk index equals its declaration position.

### Added — CI finally runs the integration suite

`.github/workflows/tests.yml`: a blocking 16-target smoke on every PR, the full suite sharded
six ways nightly and on release tags, and a compile-only job for the `internal-tests` feature
(15 files that silently stopped compiling for months). Every tier fails on an empty suite —
`ok. 0 passed` is treated as failure, not success.

This was never a cost question: the repository is public, so runners are free. It was a
physical one — `cargo test --tests` builds 272 targets totalling ~67 GiB of debug binaries
against a runner's ~14 GB disk. `CARGO_PROFILE_TEST_DEBUG=0` (CI env only; ~74% of each
binary is DWARF) plus sharding makes it fit.

**Honest scope:** this would NOT have caught the defects found in the 4.20–4.22 campaign —
their regression suites shipped WITH the fixes, and no CI catches a defect nobody wrote a
test for. What it buys is that the ~5,200 tests which now exist can no longer rot unobserved.


## [4.22.0] - 2026-08-31

Four externally-reported issues, filed against 4.21.0 by a user evaluating Nano as a vector
store. One of them is a silent write-loss bug that has shipped for many releases.

### Fixed — **`UPDATE ... WHERE <pk> = '<literal>'` could report `UPDATE 0` and change nothing** (#15)

`UPDATE mem_test SET payload='...' WHERE id='<uuid>'` returned `UPDATE 0` and modified nothing,
while `SELECT` with the identical predicate returned the row. Reproduced on a live server.

The literal-UPDATE fast path bails when the SET clause contains a comma — so a two-key JSON value
diverts the statement into the planner arm, which built the primary-key index probe from the
parser's `Value::String` with **no coercion to the column's declared type**. A `UUID` encodes into
the index as 16 raw bytes and a `String` as 36 UTF-8 bytes, so the probe could never match; the
miss returned "no such row" with no fallback, and the predicate was never evaluated. `SELECT`
survived only because the read path already had the coercion.

Fixed as a class, not an instance:

- The coercion rule now covers **every** `DataType` whose index encoding differs from its string
  form — UUID, DATE, TIME, TIMESTAMP, TIMESTAMPTZ, BYTEA, BOOLEAN, FLOAT4/8, NUMERIC, INTERVAL,
  JSON/JSONB, ARRAY, VECTOR — derived by reading the index encoder and matched exhaustively with
  no wildcard arm, so a future type is a compile error rather than a silent miss.
- **`DELETE ... WHERE <pk> = ...` had the identical defect** and is fixed by the same change.
- A literal that cannot be represented in the column's type now **declines the index and scans**
  instead of asserting the row is absent. A correctly-coerced probe that misses still means
  absent, so `WHERE id = <nonexistent>` remains a point lookup and does not become a table scan.
- **The read fast path had the mirror defect**: `SELECT ... WHERE ts_pk = '2024-01-15 10:30:00'`
  returned zero rows on a row that exists, because its own copy of the coercion accepted only
  RFC 3339. Fixing only the write side would have inverted the divergence.
- Four copies of this coercion rule existed; there are now two.

### Fixed — `CREATE INDEX` without a name (#16)

`CREATE INDEX ON t USING hnsw (v vector_cosine_ops)` — the form in pgvector's own README — failed
with "Index name is required". Names are now generated as PostgreSQL does (`{table}_{col}_idx`,
uniquified on collision, truncated at 63 bytes), for both the ART and vector branches, and a
generated name is droppable and cannot collide with a constraint index.

### Fixed — JSON operators reject uncast literals (#17)

`payload @> '{"user_id":"alice"}'` required an explicit `::jsonb`. PostgreSQL resolves an untyped
literal against the operator signature; Nano now does the same, across **five** operators —
`@>`, `<@`, `?`, `?|`, `?&` — not only the reported one. The error text no longer leaks the
internal Rust representation.

Two related defects found and fixed alongside:

- **`?|` and `?&` could never reach the parser at all.** The SQLite-compat placeholder rewrite
  runs on every statement and turned any bare `?` into `$N`, producing `$1|`. Those two spellings
  are now exempt (a `$N` can never be followed by `|` or `&`). Bare `?` remains a placeholder by
  design — use `col ?| ARRAY['key']` for the single-key form.
- **`#>` was silently mis-planned as the vector inner-product operator**, so `jsonb_col #> '{a,b}'`
  computed an inner product instead of extracting a path. pgvector's operator is `<#>` and was
  handled separately, so the mapping was simply wrong. `#>` / `#>>` now error explicitly; they are
  tracked as unimplemented rather than silently answering wrongly.

### Added — `pg_typeof()` (#18)

Returns the PostgreSQL type name of an expression. Introspection tooling and ORMs verifying column
types reach for it early, and its absence made diagnosing the JSON typing issue above harder.


## [4.21.0] - 2026-08-30

### SECURITY — encryption at rest now covers row data. **Upgrade if you use `[encryption] enabled = true`.**

**Through 4.20.0, enabling encryption did not encrypt the rows written by SQL.** Encryption was
applied per code path rather than at the storage boundary: `StorageEngine::put` sealed values,
but the transaction commit batch, the default single-row autocommit `INSERT`, the batch/`COPY`
path, every MVCC version copy, branch row overlays and materialized-view delta records all wrote
straight to RocksDB with no key manager in scope. A row inserted through ordinary SQL was stored
in the clear, and because materialized-view deltas carry full tuples, a `DELETE` left a complete
plaintext image of the removed row behind. The affected data is whatever was written on an
encryption-enabled database by an affected version.

**What to do.** Upgrading seals *new* writes; it does not retroactively seal data already on
disk. To encrypt an existing database fully, dump and restore it under 4.21.0. To check exposure,
inspect the data directory for known plaintext values.

Encryption now happens at one boundary (`src/storage/tde.rs`) — `crypto::encrypt` and
`crypto::decrypt` have no call sites outside it, so the answer to "is this value sealed?" no
longer depends on which function wrote it. Sealed: row images, MVCC version history, row-id
counters, logical-WAL entries, branch overlays, materialized-view deltas, the catalog and durable
index snapshots, on every write route. **Still not sealed, deliberately and now documented:**
RocksDB *keys* (table and column names, row ids, timestamps); the column sidecars used by
non-default `STORAGE` modes; HNSW graph snapshot files; backup dumps; and the replication link.
See the README's "Encryption at rest" for the full table.

**Reads are tolerant, which is what makes the upgrade safe.** A stored value may be ciphertext or
plaintext and nothing on disk distinguishes them, so every read attempts decryption and falls back
to the raw bytes only on an AEAD authentication failure. A false accept would require forging a
GCM tag (2^-128). Existing databases therefore keep reading correctly while new writes are sealed.

**Wrong-key protection, which tolerant reads would otherwise have removed.** A sentinel is sealed
at `meta:tde:keycheck` and verified at every open with a strict decrypt: a wrong or rotated key is
now refused up front instead of silently serving unreadable bytes, and an encrypted directory
cannot be opened with encryption disabled. A pre-existing database gains a sentinel only after the
configured key is shown to open data already present — an ambiguous database is refused rather
than stamped with a key that may be wrong.

**Not implemented:** key rotation. AES-256-GCM here uses a random 96-bit nonce under one static
key; NIST SP 800-38D caps that at 2^32 invocations per key, and every sealed value costs one.
`[encryption] rotation_interval_days` remains inert and is documented as such.

### Fixed — **on an encrypted (TDE) data directory, every `CREATE INDEX` index silently disappeared at every restart**

**Read this if you run HeliosDB Nano with `[encryption] enabled = true`.** This is a
pre-existing defect, present in every release that supported both TDE and user-created
secondary indexes. It was found while implementing `DROP INDEX`.

`Catalog::save_index_definition` writes the `meta:index:<name>` record through
`StorageEngine::put`, which **encrypts** when a key manager is configured.
`Catalog::list_index_definitions` read those record VALUES straight off a raw RocksDB
iterator, which returns **ciphertext** — `StorageEngine::get` is the one place decryption
happens. Because index-record decoding is deliberately per-record resilient (an undecodable
record is `warn!`ed and SKIPPED so one bad record cannot abort the rebuild of every other
index), nothing failed and nothing errored.

The consequence was total and silent. `Catalog::rebuild_all_indexes` is the ONLY thing that
re-registers user secondary indexes when a process attaches to a data directory, and it reads
that list. On an encrypted database it saw **zero** index definitions, so:

* every index created with `CREATE INDEX` vanished from the moment the process restarted;
* it never came back — each subsequent restart re-read the same ciphertext;
* **query results stayed correct.** Affected queries silently fell back to full table scans.
  There was no error, no failed statement, and nothing above `warn!` in the log.

Unencrypted data directories were never affected.

The fix routes the read through `StorageEngine::meta_blobs_with_prefix`, the single
decrypting prefix-read discipline already used for `list_roles` / `list_acls`. Regression test:
`secondary_indexes_survive_reopen_on_an_encrypted_database` in `tests/drop_index_tests.rs`.

**No action needed beyond upgrading** — index definitions were persisted correctly the whole
time; only reading them back was broken, so your indexes are rebuilt on the first start after
the upgrade.

**The identical defect in `Catalog::list_sequences` is fixed in the same change.** Sequence
definitions are written through the same encrypting `put` and were read off the same kind of
raw iterator with the same per-record resilience, so on an encrypted data directory every
`CREATE SEQUENCE` definition silently disappeared at restart too — taking `nextval`, `SERIAL`
defaults, and the `pg_sequences` / `information_schema.sequences` views with it.

### Added — real `DROP INDEX` (roadmap §2.1, second half)

Through 4.19.0, `DROP INDEX x` fell through the planner's `_ => LogicalPlan::DropTable`
catch-all and **destroyed a TABLE named `x`**. 4.20.0 removed the catch-all and made the
statement a loud error. It is now implemented.

* `DROP INDEX [IF EXISTS] <name> [, …]` drops ART (`art`/`btree`/`hash`), HNSW in every
  flavour (`hnsw`/`hnsw_pq`/`persistent_hnsw`, i.e. including
  `WITH (persistent = true)`) and DDL-only `gin`/`gist` indexes, dispatching on the persisted
  definition so each undoes exactly the `CREATE INDEX` branch that made it. `CREATE INDEX`,
  `DROP INDEX` and the open-time index rebuild all classify the index type through **one**
  shared function (`storage::index_family`), so a new index type cannot be taught to one of
  them and forgotten by the others.
* It removes the `meta:index:` catalog record, which is what makes the drop **durable** —
  indexes are rebuilt from those records at every open, so a drop that left the record behind
  would quietly undo itself at the next restart.
* Reached from the shared `plan_to_operator`, so `db.execute()` and `db.execute_params()`
  (the PostgreSQL **extended** protocol — psycopg, JDBC, sqlx, node-postgres, and the
  REST/BaaS layer) behave identically.
* It gives `StorageEngine::log_drop_index` its first caller, so the drop is replicated; the
  `WalOperation::DropIndex` replay arm now also clears the in-memory ART / vector
  registration, which a long-lived **standby** needs in order to converge.
* Cached plans and cached results are invalidated, so a dropped index cannot keep being used
  by a warm plan cache. This also closes a **pre-existing** gap for every comma-list drop:
  `DROP TABLE a, b` / `DROP VIEW a, b` plan as one `DropMulti` node, which was absent from the
  invalidation list — so the multi-target spelling invalidated nothing while the single-target
  spelling of the same statement invalidated correctly.

**Behaviour worth knowing:**

* **A PRIMARY KEY / UNIQUE / FOREIGN KEY backing index cannot be dropped.** It is refused with
  PostgreSQL's wording (`cannot drop index "…" because constraint … requires it`, SQLSTATE
  2BP01). This matters because those names are reachable: a `UNIQUE` column `email` registers
  a backing index literally called `email`, and a primary key registers `<table>_pkey`.
  Dropping one would have silently removed constraint enforcement.
* **`IF EXISTS` now silences a missing index.** In 4.20.0 it deliberately did not — nothing
  was dropped either way, so a quiet success would have been a silent no-op. Now that a real
  drop exists, PostgreSQL semantics apply. Without `IF EXISTS`, a missing index is
  `index "x" does not exist`, SQLSTATE 42704 undefined_object (previously XX000).
* **A same-named TABLE is never touched**, in either direction — pinned by tests.
* **The MySQL spelling `DROP INDEX <i> ON <t>` is accepted.** sqlparser rejects the trailing
  `ON`, so the MySQL wire previously could not drop an index at all. HeliosDB's index
  namespace is global (one index per name), so the table qualifier cannot disambiguate
  anything and is not used for the lookup — meaning, unlike MySQL, `DROP INDEX i ON
  wrong_table` is **not** rejected. A trailing `ALGORITHM=` / `LOCK=` clause is refused rather
  than silently discarded.
* The PostgreSQL wire now reports the `DROP INDEX` command tag instead of `OK 0`.

## [4.20.0] - 2026-08-28

Closes the five published "honest caveats" where PostgreSQL CE was ahead. Four were real —
three of them **worse** than documented — and the fifth is refuted by a fresh measurement.
Highest-severity item: `DROP ROLE x` was planned as `DROP TABLE x` and silently destroyed a
same-named table.

**Read before adopting:** trigger bodies still do not execute, and privileges are stored and
introspectable but **not enforced** on any read or write path. Both are stated in full below.

### Triggers — partial parity. **Trigger bodies still do not execute.**

Read the previous sentence again before adopting any of this. `CREATE TRIGGER`
still does not give you audit rows, derived-column maintenance, cascades, or any
other side effect, on any interface. What changed is that the ONE trigger
capability that has ever had an observable effect now behaves the same on every
client path, survives a restart, and respects the trigger's own `WHEN` clause.

**Fixed — `CREATE TRIGGER` / `DROP TRIGGER` over the PostgreSQL extended query
protocol.** They were a hard error, `Operator not yet implemented:
CreateTrigger { … }`, for every client that binds parameters server-side:
psycopg (bound params), JDBC, sqlx, Drizzle, node-postgres, Alembic, and the
REST/BaaS layer. Only the simple-query path, the MySQL wire, the REPL and the
embedded `execute()` ever worked. Both statements now run through one shared
implementation called by both executor families.

  *Behaviour change to be aware of:* a migration tool that previously CAUGHT
  that error will now see the statement SUCCEED. It creates a trigger whose body
  will not run. If your migration relied on the failure, it will no longer fail.

**Fixed — the BEFORE-INSERT row rewrite now applies on both executor families.**
The single mechanism with a real effect is `BEFORE INSERT … FOR EACH ROW EXECUTE
FUNCTION f()` where `f`'s body is top-level `NEW.<col> = <expr>` and/or
`RETURN NULL`: it rewrites, or drops, the row being inserted. It used to be
applied at exactly ONE call site, in the text executor family. Consequences that
are now gone:

  - a REST/JDBC/psycopg insert and a `psql` insert into the SAME table produced
    DIFFERENT rows;
  - `INSERT … RETURNING` skipped the rewrite on EVERY interface, including the
    embedded API, because `RETURNING` always routes through the params family.

  `RETURN NULL` now suppresses the row on both families: the row is not written,
  not counted in the affected-row total, and produces no `RETURNING` tuple.

**Fixed — triggers now survive a restart.** They previously survived ZERO
restarts. `StorageEngine::load_triggers()` had no callers, `CREATE TRIGGER` never
wrote to the catalog, and WAL crash-replay registered into a registry the SQL
executor does not read. Both the definition (`trigger:{table}:{name}`) and the
compiled rewrite recipe (a new, purely additive `trigger_rowmut:{table}:{name}`
sidecar) are now persisted, and the live registry is repopulated at open.

  *Residual gap, stated rather than hidden:* WAL crash-replay restores the
  DEFINITION but not the recipe sidecar. A trigger created after the last
  checkpoint and before a crash comes back present but inert — `DROP TRIGGER` and
  re-create it. A standby likewise only picks up replicated triggers at its next
  restart.

  `Catalog::load_all_triggers` also read values straight off the RocksDB
  iterator, which returns CIPHERTEXT on a TDE data directory; it now reads
  through `StorageEngine::get`. An unreadable record is logged and skipped rather
  than blocking the database from opening.

**Fixed — the rewrite honours `WHEN` and the `enabled` flag.** It previously
ignored both, so `BEFORE INSERT … WHEN (NEW.id > 10) …` rewrote every row
regardless of the predicate. `WHEN` is now evaluated against the NEW row and the
recipe fires only when it is TRUE; FALSE, NULL and an unevaluable predicate all
mean "not fired" (PostgreSQL semantics). Multiple recipes on one table now fire
in trigger-NAME order, as PostgreSQL does, instead of hash order.

**Fixed — `DROP TABLE` deregisters the table's triggers.** It used to leave them
behind, so the trigger name was unusable for the lifetime of the process and
re-creating the table plus its trigger failed with `already exists`. Both the
in-memory registrations and the persisted records are now removed.

**Still not implemented (unchanged):** trigger body execution of any kind;
`AFTER` triggers; `FOR EACH STATEMENT`; `INSTEAD OF`; the row rewrite on
`BEFORE UPDATE` / `BEFORE DELETE`; `OLD`; deferred/CONSTRAINT triggers; and
trigger introspection (`pg_trigger` does not exist,
`information_schema.triggers` is empty, and psql's `\d` reports
`relhastriggers = false` — the column does not exist on `pg_class` on any
other route). There is still no SQL surface for `ALTER TABLE … ENABLE/DISABLE
TRIGGER`, so the now-honoured `enabled` flag is only reachable from the library.
Use a `CREATE PROCEDURE` invoked with `CALL`, or a second statement in the same
transaction, wherever you would reach for a trigger body.

**Tests:** `tests/trigger_unimplemented_tests.rs` was a deliberately
red-on-purpose pin suite; it is deleted and replaced by
`tests/trigger_row_mutation_tests.rs`, which exercises the DDL matrix, the
rewrite, `RETURN NULL`, `WHEN`, restart durability and `DROP TABLE` cleanup
through BOTH `execute()` and `execute_params()`, and still pins — unconditionally
— that side-effecting bodies, `AFTER` triggers and statement-level triggers do
nothing.

### `DROP` no longer falls through to `DROP TABLE`. **Data-loss fix.**

**Fixed — `DROP ROLE x` and `DROP INDEX x` were executed as `DROP TABLE x`.**
The planner's `Statement::Drop` handler ended in
`_ => LogicalPlan::DropTable { … }`, so every object kind without an explicit
arm resolved a *table* reference with the object's name and dropped it:

```sql
CREATE TABLE analyst (…);        -- a real table
DROP ROLE analyst;               -- silently DROPPED THE TABLE, reported success
DROP INDEX IF EXISTS analyst;    -- likewise, and with no error at all
```

**If you ever ran `DROP ROLE` or `DROP INDEX` against a name that also existed
as a table, that table was deleted.** Check your data. The `IF EXISTS` spellings
were the worst case: they dropped the table and returned success.

The catch-all is removed. The match is now exhaustive over sqlparser's
`ObjectType`, so a future parser upgrade that adds an object kind is a compile
error rather than a silent table deletion.

  **Behaviour change / breaking.** `DROP INDEX` (with or without `IF EXISTS`)
  now returns an error naming itself: *DROP INDEX is not supported yet*. It
  previously "succeeded" while dropping either nothing or the wrong object.
  `IF EXISTS` deliberately does NOT silence it — HeliosDB cannot drop an index
  from SQL at all, so reporting success would be a lie. Indexes are still
  removed with their table. Scripts containing `DROP INDEX IF EXISTS …` will
  now fail loudly; remove the statement.

### Roles and privileges

> **Roles and grants are STORED and introspectable. Privileges are NOT
> enforced.** No read or write path checks a permission. A row in
> `information_schema.table_privileges` means "somebody ran `GRANT`", not
> "access is restricted". Do not treat any of this as a security control.

**Added — `CREATE ROLE` / `ALTER ROLE` / `DROP ROLE` are real DDL** (and the
`CREATE USER` / `ALTER USER` / `DROP USER` spellings), persisted to the catalog
under `meta:role:<name>` with a stable OID. `GRANT` / `REVOKE` persist an ACL
record instead of parsing and discarding it. Both executor families — `execute()`
and `execute_params()`, i.e. simple query AND the extended protocol every real
driver uses — go through one shared implementation.

**Fixed — `pg_roles` / `pg_user` / `pg_authid` invented two all-privilege
superusers.** They now report the real persisted roles with their real attribute
bits, plus the two virtual built-ins. A stored password is never rendered on any
view (`rolpassword` is always `********`). `information_schema.table_privileges`
and `role_table_grants` report the stored ACL records, and resolve on **every**
route — embedded, REPL, Python binding, PostgreSQL wire and MySQL wire — where
they previously resolved (empty) on the PG wire only. MySQL `SHOW GRANTS` reads
the same catalog instead of fabricating an `ALL PRIVILEGES` line.

  **Behaviour change / breaking — `GRANT` / `REVOKE` on an unknown name is now
  an ERROR.** Naming a role or a table that does not exist used to succeed
  silently (having stored nothing). Set `[authentication] legacy_acl_noop = true`
  to restore the old leniency (unknown names skipped, statement succeeds).

  **Behaviour change / breaking — `SET ROLE <x>` and
  `SET SESSION AUTHORIZATION <x>` now fail with `0A000 feature_not_supported`**
  instead of being acknowledged with zero effect. A client, pooler or hardening
  check that believed it had dropped to a restricted role kept full access; that
  is a false security claim. `SET ROLE NONE` and
  `SET SESSION AUTHORIZATION DEFAULT` are still acked — returning to the only
  identity there is, is genuinely satisfied. This applies on the simple query
  path AND the extended protocol. `legacy_acl_noop = true` restores the silent
  ack on both.

**Still not implemented:** privilege enforcement of any kind; role membership
(`GRANT role TO role`) and column-level grants (both rejected at plan time);
session identity (`current_user` is a literal); `DROP OWNED BY`;
`DROP ROLE … CASCADE` (a role holding grants must have them revoked first).

### User-defined functions are callable

**Fixed — `CREATE FUNCTION` registered a function that nothing could call.**
`SELECT f(x)` answered `Unknown scalar function: f` on every interface while a
complete interpreter sat unreachable. Scalar calls now work — in a `SELECT`
list, in a `WHERE` clause, through bound parameters, on the embedded API, the
REPL and both wires — and the definition survives a restart (`meta:function:` /
`meta:procedure:` records, reloaded at open). `CREATE`/`DROP FUNCTION` and
`CREATE`/`DROP PROCEDURE` run through shared helpers called by both executor
families, so the extended protocol is no longer a hard error.

**The `$` sigil is mandatory.** A body must reference parameters as `$1` or
`$paramname`; a bare parameter name is parsed as a column reference and fails
with a column error. This is deliberate — a variable must never silently shadow
a column.

**Not supported:** set-returning functions (`SELECT * FROM f()`), overloading,
`CALL f()` on a FUNCTION, non-`public` qualifiers, and routine introspection
(`pg_proc`, `information_schema.routines` / `parameters` stay empty). PL/pgSQL
control flow inside a FUNCTION body is refused with an explicit error rather
than being half-evaluated. Recursion depth is bounded by the new
`[session] udf_max_call_depth` config key.

  **Behaviour change to be aware of:** the four `sql::Executor` routine-DDL
  stubs used to return a fabricated `Function 'x' created` status without
  creating anything. They now error loudly if reached. Any code that relied on
  that fake success will now see a failure.

  **Behaviour change:** `CREATE/DROP FUNCTION` and `CREATE/DROP PROCEDURE` now
  invalidate the SQL result cache. They previously did not, which — now that
  UDFs are callable — meant `CREATE OR REPLACE FUNCTION f …` kept serving the
  old function's cached result and `DROP FUNCTION f; SELECT f()` kept answering
  instead of erroring.

### Catalog introspection unified

**Fixed — the PostgreSQL wire and the embedded/REPL/Python routes were served by
two different implementations and disagreed.** Twelve wire-only
`information_schema` / `pg_*` implementations are deleted; there is now ONE
registry (`src/sql/phase3/system_views.rs`) behind all five interfaces. Most
visibly, the wire's `information_schema.columns` had no `table_schema` column,
so `WHERE table_schema = 'public'` returned zero rows there while working
embedded.

Now returning real rows on every route: `information_schema.views`,
`check_constraints`, `constraint_column_usage`, `catalog_name`, `pg_views`,
`pg_indexes` and `pg_matviews` (the last three were reachable only over the PG
wire, or empty everywhere while a working implementation sat unreachable).
`information_schema.tables` now also lists views with `table_type = 'VIEW'`, and
`schemata` enumerates real schemas instead of three hardcoded rows.

  **Behaviour change — result SHAPES changed.** `information_schema.columns`
  went from 7 columns to 17 over the PG wire. `information_schema.tables` emits
  additional `VIEW` rows. Anything that selected `*` from these views and
  indexed the result positionally, or that counted rows from `tables`, must be
  rechecked.

  **Still PG-wire only:** `routines`, `parameters`, `triggers`, `domains`,
  `character_sets`, `collations`, `view_table_usage` and `view_column_usage` are
  answered by the PostgreSQL **and MySQL** wire interceptor (the MySQL handler
  routes `information_schema` through the same code) with the correct column
  list and zero rows; on the embedded API, the REPL and the Python binding they
  raise an unknown-relation error. See
  `docs/compatibility/information_schema.md`.

### New configuration keys

Both are optional and defaulted, so an existing `config.toml` keeps parsing
unchanged.

- `[authentication] legacy_acl_noop` (default `false`) — restores the pre-4.20
  silent acceptance of `GRANT`/`REVOKE` on unknown names and of
  `SET ROLE` / `SET SESSION AUTHORIZATION`.
- `[session] udf_max_call_depth` — recursion ceiling for user-defined function
  invocation.

## [4.19.0] - 2026-08-27

### Fixed

- **`CREATE TABLE … AS SELECT` created an empty, column-less table.** It returned
  `Ok(1)` and copied nothing:

  ```
  source s: 3 rows
  CREATE TABLE d  AS SELECT id, n FROM s             -> Ok(1),  d: 0 rows
  CREATE TABLE d2 AS SELECT * FROM s                 -> Ok(1), d2: 0 rows
  CREATE TABLE d3 AS SELECT id, n FROM s WHERE n>15  -> Ok(1), d3: 0 rows
  SELECT id INTO t2 FROM s2                          -> Ok(1), t2 absent
  ```

  **If you used `CREATE TABLE backup AS SELECT * FROM t` as a safety copy before a
  destructive change, that backup was empty and the statement reported success.**
  Check any table you created this way. The planner never read the source query, so
  no data was written anywhere — the rows were never copied, not copied-then-lost.

  `SELECT … INTO newtable` was the same defect and is also fixed. Both now derive
  columns from the query's static schema, so an empty source still produces a
  correctly-shaped table, and a failed population drops the partial table instead of
  leaving it behind.

### Changed

- **CTAS returns the inserted row count**, not `1`. Plain `CREATE TABLE` still
  returns `1`.
- **plpgsql `SELECT … INTO var` now assigns to the variable** (previously the
  statement ran and its result was discarded). It therefore **errors if the target
  variable was never declared**, where it used to appear to succeed. This is
  PostgreSQL semantics, and it is required: without it, the SQL-level `SELECT … INTO`
  fix would make a procedure body containing `SELECT COUNT(*) INTO cnt …` silently
  create a table named `cnt`.

### Known limitations

- The explicit column-name form `CREATE TABLE t (a, b) AS SELECT …` is still a parse
  error (a loud failure, not a silent one). A typed column list alongside a query —
  which PostgreSQL also rejects — now errors explicitly.
- CTAS tables are created with no primary key, no constraints and no indexes
  (PostgreSQL parity). Add them afterwards with `ALTER TABLE` / `CREATE INDEX`.
- Concurrent readers can observe a CTAS target mid-population; DDL is not
  transactional here, the same as `INSERT … SELECT`.

## [4.18.1] - 2026-08-25

### Fixed

- **`MvDeltaTracker::record_delta` overwrote deltas instead of appending them.**
  It keyed storage on the caller's `delta_id`, and `MvDelta::new` — the only
  constructor that accepts a timestamp — hardcodes that field to `0`. Every delta
  built that way wrote the same key, so the second silently replaced the first: a
  caller recording N deltas for one table read back exactly one, with no error.
  `record_delta` now allocates a key id when the field is unset.

  **Not reachable from SQL or any shipped write path.** The engine records deltas
  through `record_insert`/`record_update`/`record_delete`, which allocate ids
  correctly and are unaffected — their numbering is unchanged. This only affected
  embedded-library callers using `record_delta` directly, for whom it is a
  straightforward fix with no migration.

## [4.18.0] - 2026-08-25

### Fixed

- **A branch that had ever had a child could never be dropped.** The parent's
  children list was appended to on create and never pruned, so a dropped child
  stayed in it forever and `DROP BRANCH` kept reporting *has N child branch(es)*:

  ```sql
  CREATE BRANCH parent; CREATE BRANCH child FROM parent;
  DROP BRANCH parent;  -- correctly refused
  DROP BRANCH child;   -- ok
  DROP BRANCH parent;  -- STILL refused, permanently
  ```

  Nothing else writes that key, so there was no workaround: branches accumulated
  with no way to remove them.

- **Merged branches vanished from the catalog views.** `pg_database_branches()`,
  `pg_branch_stats()`, `pg_branches()` and `SHOW BRANCHES` all fed off a listing
  filtered to `Active`, so a merged branch disappeared and the `status` column
  could only ever read "Active" — merge history was unreachable even though
  `BranchState::Merged { into_branch, at_timestamp }` is stored faithfully.

  These four catalog surfaces now report `Active` **and** `Merged`. `Dropped`
  stays hidden: a drop is a delete, not history. Operational listings (version
  GC, branch resolution, REST `/branches`, MCP) are deliberately unchanged and
  remain `Active`-only — widening them would have altered GC retention.

  **This changes row counts.** Anything counting rows from those four views will
  now see merged branches included.

## [4.17.0] - 2026-08-25

### Changed

- **The "constant-time deep pagination" claim is withdrawn.** `README.md` and
  `docs/PERFORMANCE.md` advertised `LIMIT … OFFSET` as *constant-time (~30 µs
  regardless of offset)*, and `benches/external/README.md` claimed *~32 µs
  regardless of offset depth — up to 334× faster than PostgreSQL 13 for
  `OFFSET 99990`*, citing a page that is not in this repository. No committed
  artifact anywhere held an offset or keyset measurement.

  Measured (`perf/pagination_depth_curve.json`, N = 10 000, page 10, embedded
  path, p50):

  | shape | depth 0 | depth 9 000 | growth |
  |---|---|---|---|
  | keyset, `WHERE id > $1` (indexed) | 39 µs | **35 µs** | **0.9× flat** |
  | `OFFSET`, no `ORDER BY` | 11 µs | 1 255 µs | 115× |
  | `OFFSET` + `ORDER BY id` | 36 µs | 4 812 µs | 133× |
  | `OFFSET` + `ORDER BY created_at DESC` | 5 361 µs | 8 880 µs | 1.7× (flat, ~5 ms) |
  | keyset, row-constructor `(a, b)` | 5 282 µs | 5 867 µs | 1.1× (flat, ~5 ms) |

  **`LIMIT … OFFSET` is linear in the offset.** The ~30 µs figure matches the
  single-column *keyset* path, which is genuinely flat; the claim attributed
  keyset's property to `OFFSET`.

  No engine behaviour changed in this release — only what the project claims
  about itself. If you chose deep `OFFSET` on the strength of the old wording,
  switch to keyset on a single indexed column.

### Known limitations

- **Row-constructor keyset does not use an index seek.** `(a, b) < ($1, $2)` is
  evaluated as a post-scan filter: flat in depth, but ~5 ms at 10 000 rows versus
  ~35 µs for the single-column form. Planner-driven keyset pushdown onto
  `scan_table_pk_range` is the fix and is not implemented. Prefer a single
  indexed sort key.
- `OFFSET` without `ORDER BY` skips cheaply *per row* (no decode or decrypt) but
  still steps once per skipped row.
- A `NULL` in a row-constructor comparison makes the comparison unknown
  (PostgreSQL semantics, corrected in 4.16.0), so rows with a `NULL` sort key are
  excluded from every keyset page. Use `NOT NULL` sort keys.

## [4.16.0] - 2026-08-25

### Fixed

- **Row-constructor comparison returned a wrong answer when a NULL preceded a
  decisive element.** `(NULL, 1) < (2, 3)` evaluated to TRUE; PostgreSQL returns
  NULL. The evaluator noted the NULL pair and continued, letting a later pair
  decide a comparison PostgreSQL leaves unknown.

  **Who was affected.** Anyone using row-constructor (tuple) comparison — most
  importantly the keyset-pagination predicate `WHERE (sort_key, id) < (?, ?)`.
  A row whose sort key was NULL compared TRUE on its non-null `id` and appeared
  in **every** keyset page. If you paginate over a nullable sort column, pages
  produced by earlier versions may contain rows that should have been excluded.

  PostgreSQL gives the two operator families opposite precedence, and only the
  ordering family was wrong:

  | | rule | `(NULL,1) op (2,3)` |
  |---|---|---|
  | `<` `<=` `>` `>=` | stop at the first unequal **or null** pair; a null there is unknown | **NULL** (was TRUE) |
  | `=` `<>` | unequal if any members are non-null and unequal | FALSE (unchanged) |

  `=` and `<>` were already correct and are now pinned by tests, so the two rules
  cannot later be "simplified" into one.

  Reported by the HeliosDB Lite team while evaluating Nano's row-constructor
  support for adoption.

- **`MERGE BRANCH ... WITH (conflict_resolution = ...)` no longer pretends to
  work.** `StorageEngine::merge_branch` ignores the strategy argument and returns
  a hard-coded empty conflict list: it never detects a conflict and never applies
  a strategy, so `branch_wins` and `target_wins` both produced the same
  last-writer-wins merge while reporting success. The option is now rejected with
  an explicit *not implemented* error. `delete_branch_after` is honoured and
  continues to work.

  This is a **behaviour change**: the paren-less spelling
  (`WITH conflict_resolution=branch_wins`) previously returned success. It was
  silently doing nothing. Remove the option to merge with last-writer-wins
  semantics, which is what you were already getting.

### Changed

- `branch_merge_conflict_tests` lost 9 of its 13 tests. They drove
  `BranchTransaction` — an API with no production callers whose on-disk key
  encoding the real merge implementation does not read — and six asserted
  conflict detection that does not exist. Three covered mechanics the real merge
  does support and were rewritten against SQL in `branch_merge_surface_tests`.

### Known limitations

- Branch merging is last-writer-wins. Conflicts are not detected and merge
  strategies are not implemented.
- A branch that has ever had a child cannot be dropped: the children index is not
  decremented when the child is dropped.
- Merged branches disappear from `pg_database_branches()`. `BranchState::Merged`
  is recorded in storage but never projected, so merge history is unreachable.
- Row-constructor predicates are evaluated as a post-scan filter, not an index
  seek, so keyset pagination does not currently benefit from an index.

## [4.15.0] - 2026-08-22

### Fixed

- **Materialized-view auto-refresh never refreshed anything.** A view created with the
  documented `WITH (auto_refresh = true)` clause, with the auto-refresh worker started and
  reporting itself running, kept serving its creation-time rows forever. There was no error,
  no warning and no log line at any shipped level: the view simply stayed stale while
  `pg_mv_staleness` and the auto-refresh status view reported normally.

  **Who was affected.** Only callers of the library API `EmbeddedDatabase::start_auto_refresh`.
  Nothing in the server, CLI, REPL, HTTP layer or config starts the worker — the config key
  `[materialized_views] auto_refresh_default` is parsed and read by nothing — so no deployment
  changes behaviour on upgrade unless its own code calls `start_auto_refresh`. **For those
  callers auto-refresh goes from a no-op to genuinely running**: opted-in views will now be
  recomputed on the configured interval, which costs CPU and I/O that this build never spent.
  Review `[materialized_views]` (below) before upgrading.

  Three independent, stacked defects, each sufficient on its own:

  1. **The SQL opt-in never reached the flag the worker reads**, in all three spellings.
     - `CREATE MATERIALIZED VIEW v AS <query> WITH (auto_refresh = true)` — the form the REPL
       help, the `sql::phase3::materialized_views` module docs and the schema skill all teach —
       parsed "successfully" with an EMPTY option list. sqlparser 0.53 only accepts a view's
       option list *before* `AS`; a trailing one is swallowed by `parse_table_factor` as an
       MSSQL-style table hint on the query's last table, and that branch is not dialect-gated.
       Every option written this way was silently discarded. Fixed by canonicalizing the
       trailing form to the pre-`AS` position before parsing
       (`Parser::preprocess_mv_with_options`); genuine table hints (`WITH (NOLOCK)`, no `=`)
       are left alone.
     - `CREATE MATERIALIZED VIEW v WITH (auto_refresh = true) AS <query>` — the PostgreSQL
       standard position — parsed correctly but the executor wrote only
       `refresh_strategy = 'auto'`, a display-only field surfaced by `pg_matviews` that nothing
       gates on. The runtime gate reads `metadata["auto_refresh"]`, which was never written.
       Fixed: every parsed option is now persisted, and `auto_refresh` lands on the key the
       worker reads.
     - `CREATE MATERIALIZED VIEW IF NOT EXISTS …` takes its own pre-parse path, which
       hard-coded "no options". A trailing clause was dropped and a pre-`AS` clause was glued
       onto the view NAME. Both spellings now work on this path.
     - `ALTER MATERIALIZED VIEW v SET (auto_refresh = …)` worked only by accident (an
       unknown-key passthrough) and left `refresh_strategy` disagreeing with it, while the
       documented `SET (refresh_strategy = 'auto')` set the label without enabling anything.
       Both spellings are now explicit, validated (`auto_refresh` must be a boolean) and kept
       in sync with each other.
  2. **The refresh queue had no consumer.** `MVScheduler::run()` is the only code that pops the
     queue, and nothing in the library or the binaries ever spawned it — scheduled refreshes
     were enqueued and sat there. The auto-refresh worker now owns that task: it starts with
     the worker and is aborted by `stop_auto_refresh()`, by `EmbeddedDatabase::drop`, and by
     `AutoRefreshWorker`'s own `Drop`.
  3. **The scheduled refresh could not have changed content even if it had run.** It called
     `IncrementalRefresher::refresh_incremental`, whose deltas come from a tracker
     (`mv_incremental::DeltaTracker`) that no DML path ever writes to. It would have "succeeded"
     with zero deltas and reset the staleness clock over unchanged rows — a view reporting
     itself fresh while serving stale data, which is worse than doing nothing. Scheduled
     refreshes now dispatch the same code path a user-issued
     `REFRESH MATERIALIZED VIEW … CONCURRENTLY` takes: re-execute the stored optimized plan and
     atomically swap the view's rows, on the blocking pool rather than a runtime worker thread.
     `IncrementalRefresher` is unchanged and still public; it is simply no longer on the
     auto-refresh path.

- **A background MV refresh did not invalidate the reader's result cache.** `EmbeddedDatabase`
  invalidates its SQL-text-keyed result cache on every mutation that goes *through* the handle.
  The refresh worker deliberately does not hold an `EmbeddedDatabase` (it must not — see the
  4.7.0 shutdown note), so a reader that had cached `SELECT … FROM <mv>` would have kept serving
  pre-refresh rows indefinitely. Cached results are now reconciled against
  `StorageEngine::schema_generation`, which closes the hole for any out-of-handle catalog change,
  not just MV refresh. Cost is one atomic load on a cached read, plus one load and one store per
  cache invalidation (i.e. per mutating statement); neither is measurable on the perf gate.

  Invalidating the cache also advances the reconciliation marker, and a new handle seeds it from
  storage rather than from zero. Without both, a catalog change made *through* the handle — every
  `CREATE`/`ALTER`/`DROP`/branch switch — would leave the marker behind and make the next cached
  read discard a still-valid warm cache, so how long a cache survived would depend on which
  internal read path a caller happened to take. Correctness never depended on this: the reconcile
  can only over-invalidate, never serve a stale row.

- **A trigger firing silently stopped the auto-refresh worker.** `clone_for_trigger()` mints
  short-lived `EmbeddedDatabase` values that share the worker and drop mid-statement, and `Drop`
  called `request_stop()` unconditionally — so the first trigger or PL/pgSQL function to run
  killed auto-refresh. Only the last owner may stop it now
  (`Arc::strong_count(&auto_refresh_worker) == 1`). Unnoticed until now because the feature had
  never worked.

- **A second `start_auto_refresh` silently orphaned the first worker**, whose dropped command
  channel left its loop spinning on the sleep branch forever. It is now rejected with an error;
  call `stop_auto_refresh()` first.

### Changed

- `[materialized_views]` now configures the MV refresh **scheduler**, not just the staleness
  worker. `refresh_check_interval_secs` sets how often the scheduler drains its queue,
  `default_max_cpu_percent` is the CPU ceiling above which it skips a batch, and
  `max_concurrent_refreshes` caps concurrent refreshes. These were previously hardcoded
  (`SchedulerConfig::default()`: 5 s / 70 % / 4) and inert, because the scheduler loop was never
  started. **The CPU gate is now real for the first time** — it read a cached value that only
  the never-spawned loop updated, so it was permanently `0.0` and could never trip.

- Scheduler refresh logs report the view's resulting `row_count` rather than a delta count
  (the delta count came from the unfed tracker and was always zero).

### Known limitations

- Auto-refresh can only be started from the embedded library API
  (`EmbeddedDatabase::start_auto_refresh`). There is no CLI flag, config key, SQL statement or
  HTTP endpoint that starts it; `[materialized_views] auto_refresh_default` is parsed and read
  by nothing.
- The per-view `WITH (max_cpu_percent = …)` option is stored but not enforced — throttling is
  governed by the global `AutoRefreshConfig` / `[materialized_views]` limits. The same is true
  of `threshold_table_size`, `threshold_dml_rate`, `lazy_update`, `lazy_catchup_window`,
  `distribution` and `replication_factor`: they now persist (previously most were parsed and
  thrown away) but have no consumer.
- The `auto_refresh` flag has no SQL projection. `pg_matviews` is an empty PG-compat stub and
  `pg_mv_staleness` does not expose the flag, so the opt-in cannot be read back over the wire.
- Scheduled refreshes are always FULL recomputes on a time-based staleness trigger; there is no
  change-detection gate, and `MVScheduler::on_base_table_change` still has no callers.
- The worker-side `max_concurrent_refreshes` counter is reset unconditionally 5 s after
  scheduling (pre-existing); the scheduler-side limit is the effective one.

## [4.14.0] - 2026-08-21

### Fixed

- **PRIMARY KEY / UNIQUE were not enforced on non-SQL inserts when
  `storage.time_travel_enabled = false`** — duplicate primary keys were accepted
  silently and written durably, with no error to the caller and nothing in the
  log at any shipped level.

  **Which profiles.** `fast` and `fast_ingest`, both of which set
  `time_travel_enabled = false` (`src/config.rs`). `safe`, `balanced` and
  `agent` set it to `true` and were never affected. Setting
  `storage.time_travel_enabled = false` by hand, without a profile, had the same
  effect.

  **Which entry points.** Only callers that reach `StorageEngine::insert_tuple`
  directly:

  | Entry point | Source |
  |---|---|
  | REST `POST /rest/v1/<table>` | `src/api/handlers/data_handler.rs` |
  | Dump RESTORE (CLI `restore`, `db.restore_from_dump`, `restore_tables`) | `src/embedded_db_dump.rs` |
  | Protocol adapters | `src/protocols/adapters/executor.rs` |
  | Materialized-view create/refresh (incl. incremental) | `src/storage/materialized_view.rs`, `src/storage/mv_incremental.rs` |
  | FK-violation audit rows | `src/lib.rs` |

  **SQL and wire clients were NOT affected.** Every `INSERT` statement — psql,
  psycopg, sqlx, JDBC, the MySQL listener, the REPL, `db.execute`,
  `db.execute_params` — goes through `insert_tuple_fast`, which has always
  checked. A duplicate `INSERT INTO t VALUES (1, …)` was rejected under both
  settings, which is why this never surfaced in wire-protocol testing.

  **Consequence for backups: a restore could write duplicate primary keys.**
  Restoring a dump into a `fast`/`fast_ingest` database applied rows through the
  unchecked path, so a dump replayed onto a non-empty table (or replayed twice)
  produced a table with repeated PK values that no subsequent `INSERT` could
  have created. Such a table is inconsistent in a way reads expose unevenly: an
  indexed lookup returns the one row the ART index registered, a full scan
  returns them all.

  *Cause.* `insert_tuple` has two arms and the arm is selected by
  `time_travel_enabled`. The versioned arm checked; the non-versioned arm — the
  one the fast profiles select — never called `check_unique_constraints` at all.
  It did call `art_index_manager.on_insert`, whose duplicate-key rejection was
  the only signal the row was bad, and that error was discarded at
  `tracing::debug!` (off in every shipped configuration). So the row landed in
  the heap, the index refused it, and nothing reported the divergence.

  *Fix.* One rule, one implementation: a single private
  `StorageEngine::check_insert_constraints` is now THE pre-insert PK/UNIQUE gate,
  called by all three insert arms — the non-versioned arm of `insert_tuple`, the
  versioned arm (`insert_tuple_versioned_with_schema`) and the SQL fast path
  (`insert_tuple_fast`). Each arm checks exactly once, before anything is
  written. The shared gate is tuple-backed, so the versioned arm no longer
  allocates a per-row column map for its check (one `HashMap` less per insert on
  the default profile); `time_travel_enabled = true` behaviour is otherwise
  unchanged, and the SQL path is unchanged. A failed post-write index
  maintenance call is now reported at `WARN` with the table, the row id and the
  recovery action instead of `debug!` — it cannot become an error return,
  because at that point the row is already durable and the caller would be told
  a persisted write had failed. (`src/storage/engine.rs`; new
  `tests/insert_tuple_constraint_parity_tests.rs` asserts the rule on every arm
  under both settings, including that NULLs in a nullable UNIQUE column stay
  distinct and that legitimate inserts are not over-rejected.)

## [4.13.1] - 2026-08-17

**A documented surface that only worked if you happened to add a `WHERE`.** `RETURNING` is
advertised for `DELETE` in the README and in the `heliosdb-nano-query` skill, but the bare form —
no `WHERE`, no alias — never parsed.

### Fixed

- **`DELETE FROM t RETURNING …` failed to parse** with
  `Expected: end of statement, found: id at Line: 1, Column: 25`, the error column landing
  immediately after `RETURNING `. Every projection shape was affected:

  | Broken | Worked |
  |---|---|
  | `DELETE FROM t RETURNING id` | `DELETE FROM t AS x RETURNING id` |
  | `DELETE FROM t RETURNING *` | `DELETE FROM t WHERE amount > 0 RETURNING id` |
  | `DELETE FROM t RETURNING id, amount` | `DELETE FROM t WHERE TRUE RETURNING id` |
  | `DELETE FROM public.t RETURNING id` | `UPDATE t SET amount = 1 RETURNING id` |
  | | `INSERT INTO t VALUES (…) RETURNING id` |

  **Who this hit:** anyone deleting a whole table and wanting the removed rows back — queue and
  outbox drains (`DELETE FROM jobs RETURNING *`), "take everything" claim patterns, test-fixture
  teardown that reports what it removed — plus every ORM and client that emits the bare form
  (Drizzle's `.delete(table).returning()`, sqlx, node-postgres, psycopg). It failed **identically
  through `db.query` and `db.query_params`**, and identically over the PostgreSQL and MySQL wire
  protocols, because it failed at PARSE time, before either DML executor family was reached. It
  failed **loudly** — a syntax error, never a wrong or partial delete — so this was a
  reachability defect, not a correctness one. The workaround, for anyone who found it, was to add
  a redundant `WHERE TRUE`.

  *Cause.* sqlparser 0.53's `DELETE` grammar allows a **bare table alias**, and `RETURNING` is not
  reserved in that position — so it was consumed AS THE ALIAS, and the projection list that
  followed had nowhere to go. Each working shape escapes for the same structural reason: an
  explicit `AS x` fills the alias slot, and any `WHERE` ends alias lookahead. `UPDATE` and
  `INSERT` are immune because neither grammar has a bare-alias slot there — which is why every
  passing `RETURNING` test in the repo either was an `UPDATE`/`INSERT` or carried a `WHERE`, and
  why the gap went unnoticed.

  *Fix:* a new `Parser::rewrite_delete_returning` inserts `WHERE TRUE` between the table
  reference and `RETURNING`. It is chained into the same parse-failure fallback that already
  carries the Stage-0 partitioning rewrites, so it keeps that path's **strictly-additive
  guarantee**: it runs ONLY on SQL that fails to parse today, and a rewrite that still fails
  reports the ORIGINAL diagnostic rather than a masked one. `WHERE TRUE` was chosen over filling
  the alias slot because it is semantically neutral — every `DELETE` executor arm treats a
  missing selection as "every row matches", and no `DELETE` path branches on
  `selection.is_none()` — whereas an injected alias would show up in the AST. The rewrite parses
  the statement head structurally rather than searching the text for the word `RETURNING`, so a
  `RETURNING` inside a string literal, a comment or a dollar-quoted body can never be matched.
  Schema-qualified (`public.t`) and quoted (`"my table"`) names, `RETURNING *`, explicit column
  lists, mixed case, embedded newlines and a trailing `;` are all handled.
  (`src/sql/parser.rs`; new `tests/delete_returning_tests.rs`.)

## [4.13.0] - 2026-08-17

**One rule, two implementations — again.** A row-level-security read policy was attached to a
scan leaf by two different mechanisms depending on which plan node the leaf happened to be, and
the two disagreed about whether the policy is evaluated before or after the scan's projection.

### Fixed

- **On a table with an RLS policy, ordinary single-column projections failed with
  `Column '<policy column>' not found in schema`.** With a policy `owner = 'alice'` on
  `docs(id, owner, body)` and a tenant context active, these shapes **errored**:

  | Broken | Worked |
  |---|---|
  | `SELECT id FROM docs` | `SELECT * FROM docs` |
  | `SELECT body FROM docs` | `SELECT id, owner FROM docs` |
  | `SELECT id FROM docs LIMIT 1` | `SELECT id FROM docs WHERE id > 0` |
  | `SELECT id FROM docs LIMIT 1 OFFSET 1` | `SELECT id FROM docs ORDER BY id` |
  | | `SELECT DISTINCT id FROM docs`, `COUNT(*)`, `SUM(id)` |

  **It failed CLOSED** — an error raised before the first row was returned, never extra rows —
  so this was an availability defect, not a disclosure. But it meant an RLS-enabled table
  rejected the most ordinary read a client can issue, which is plausibly why this surface saw
  so little real use.

  *Cause — two mechanisms, and their order.* `ProjectionPruningRule` pushes a projection INTO a
  bare `Scan` when a `Project{distinct:false}` sits **directly** above it, leaving the scan's
  declared schema at full width. RLS injection then wrapped the scan in a `Filter` **above** it,
  and the text-family pipelines apply RLS **after** the optimizer. So `SELECT id` reached
  execution as `Project([id], Filter(owner='alice', Scan{projection:[0]}))`, the scan emitted
  one-column rows, and the filter's `owner` reference had nothing to bind to. Each working shape
  escapes for its own *structural* reason: `WHERE` interposes a `Filter`/`FilteredScan` so the
  `Project`'s input is no longer a bare scan and pruning never fires; `ORDER BY` places the
  `Sort` between the `Project` and the `Scan`; `DISTINCT` fails the rule's `distinct: false`
  match; aggregates interpose an `Aggregate`; and `SELECT id, owner` does prune but keeps the
  policy column inside the projection — which is exactly why the existing RLS read-parity suite,
  whose workhorse read is `SELECT id, owner FROM orders`, never caught it.

  *Fix:* the `Scan` arm of `apply_rls_to_plan_recursive` now emits a `FilteredScan` carrying the
  policy as the scan's **own** predicate — preserving the projection — instead of wrapping a
  `Filter` above the scan. `FilteredScan` evaluates its predicate against the full base-table row
  before projection, so a policy on an unprojected column resolves. Both scan-leaf arms take
  their policy from one new helper, `EmbeddedDatabase::rls_read_predicate`, so a read policy now
  has exactly one parse and one meaning.
  (`src/lib.rs`, `src/sql/executor/scan.rs`; new `tests/rls_projection_shapes_tests.rs`.)

- **The PostgreSQL simple-query protocol disagreed with itself about the same statement.**
  `query_with_columns_for_session` branches on whether the session has an open transaction:
  in autocommit it delegates to the optimized text path, while inside `BEGIN` it plans without
  the optimizer. So `SELECT id FROM docs` under a policy **errored in autocommit and returned
  rows inside a transaction** — the same connection, the same SQL, a different answer either
  side of `BEGIN`. Both branches are now correct, and a regression test pins them against each
  other. (This widened the defect's scope beyond the embedded API: any psql/psycopg client
  reading a policied table hit it.)

- **`VERSIONS BETWEEN` failed on any scan carrying a storage-level predicate.**
  `handle_filtered_scan` resolved its `AS OF` clause with `resolve_as_of`, which rejects
  `VersionsBetween` outright ("cannot be resolved to a single timestamp"), while `handle_scan`
  has a dedicated branch for it. Any `FilteredScan` over a `VERSIONS BETWEEN` source therefore
  failed where the bare `Scan` succeeded — reachable before this release through
  `StorageFilterPushdownRule`, which rewrites `Filter(Scan)` without inspecting `as_of`
  (e.g. `SELECT * FROM t VERSIONS BETWEEN … WHERE id = 5`). Found while making the RLS rewrite
  above behaviour-preserving: it is what makes `FilteredScan` a genuine drop-in superset of
  `Scan`. (`src/sql/executor/scan.rs`.)

### Notes

- Fail-closed behaviour is unchanged and re-pinned: a policy that cannot be parsed still
  propagates `Err` from the shared helper on every read family and every query shape. The new
  suite asserts row counts **and contents** throughout — a fix that widened the projection to
  keep the policy column addressable would return 3 rows where 2 are correct, and would pass any
  test that only checked for `Ok`.
- Still not applied inside CTE bodies, set operations, table functions or subquery expressions —
  unchanged by this release (closed in 4.42.0).

## [4.12.1] - 2026-08-16

**Two broken copies of one rule.** HeliosDB Nano renders `Value`s into SQL text in two
places — stored-routine bodies and the PostgreSQL extended protocol's parameter
substitution — and each place had its own copy of the renderer. Each copy was broken for
exactly the types the other got right. Both are fixed, and there is now **one** renderer.

### Fixed

- **A `TIMESTAMP` argument to a `LANGUAGE sql` procedure or function failed the call.**
  `CALL p($1)` (and any `$1` / `$<paramname>` in a `LANGUAGE sql` body, and any PL/pgSQL
  `$name`) rendered a timestamp with Rust's `Display for DateTime<Utc>`, which appends a
  timezone **name**: `'2026-08-16 01:11:00 UTC'`. Nano's `TIMESTAMP` cast accepts an
  offset but not a name, so the body died with
  `Cannot cast '2026-08-16 01:11:00 UTC' to TIMESTAMP: trailing input`. Affects every
  client — this is not protocol-specific — and it was reachable from the moment routine
  bodies gained working argument interpolation in v4.11.0 / `CALL` started running in
  v4.12.0. Timestamps now render as RFC 3339 (`'2026-08-16T01:11:00+00:00'`).
  *Fix:* `src/sql/interpolate.rs` — `ts.to_rfc3339()`.
- **`DATE`, `TIME` and `UUID` values rendered triple-quoted in extended-protocol
  parameter substitution.** `src/protocol/postgres/prepared.rs` carried a private copy of
  the renderer whose catch-all arm wrapped `impl Display for Value` output in quotes —
  but `Display` already emits its own quotes for `Date` / `Time` / `Uuid` / `String` /
  `Json` / `Timestamp`. Everything that reached the catch-all came out as
  `'''2026-08-16'''`, which fails with `Cannot cast ''2026-08-16'' to DATE`. The same arm
  rendered `Interval` as a lossy `'01:11:00'` clock string and `Array` as a quoted
  `'{1, 2}'` **string** rather than an array.
  *Scope, precisely:* on the live wire path the substituted text is handed only to the
  regex-driven catalog dispatcher (real execution threads the values through
  `query_params` / `execute_params`), and the wire parameter decoder never produces
  `Date` / `Time` / `Numeric` / `Interval` / `Array` / `Vector` — so the wire-reachable
  case was a binary `UUID` (OID 2950) parameter feeding a `pg_catalog` /
  `information_schema` probe, where it silently mis-filtered. The full breakage was
  reachable through the public library API
  `heliosdb_nano::protocol::postgres::prepared::substitute_parameters`.
- **`Value::Vector` did not render as SQL at all.** The routine-body copy emitted a bare
  `[1.5,2.5]`, which is not valid SQL; the extended-protocol copy emitted `ARRAY[1.5,2.5]`,
  which re-parses as an `ARRAY`, not a vector. Both now render pgvector's text form,
  `'[1.5,2.5]'::vector`, which round-trips.
- **A `Value::Numeric` holding a non-number was spliced into SQL unquoted.**
  `Value::Numeric` is String-backed and legitimately holds PostgreSQL's special tokens
  (`NaN`, `Infinity`, `-Infinity`), which were emitted bare — SQL reads them as column
  references. Non-numeric contents are now quoted and cast (`'NaN'::numeric`); plain
  decimals stay unquoted so they keep their numeric-ness and so `ARRAY[…]` elements keep
  parsing as numbers.

### Changed

- **One renderer, not two.** `src/protocol/postgres/prepared.rs::substitute_parameters`
  now calls the shared `crate::sql::interpolate::value_to_sql_literal`; its private copy
  is deleted. The shared function is exhaustive over `Value` with **no** catch-all arm, so
  a new variant is a compile error rather than a silently-wrong rendering. The contract is
  documented on the function: *a rendering must be valid SQL that re-parses to an equal
  `Value`*.
- **Extended-protocol substitution output changed for four types** (visible only to direct
  callers of the public `substitute_parameters`, and to the catalog dispatcher): `Timestamp`
  loses its `::timestamp` suffix, `Json` loses its `::jsonb` suffix (neither is needed —
  the substituted text is no longer executed), `Numeric` loses its quotes for plain
  decimals, and `Bytes` renders as `E'\xdead'` instead of `'\xdead'` (identical text after
  escape processing). `Int`/`Float`/`Bool`/`String`/`Null` rendering is unchanged.

### Added

- `tests/value_rendering_tests.rs` — the pinned per-variant rendering table, plus a
  round-trip of **every** `Value` variant through both consumers (`CALL p($1)` into a
  `LANGUAGE sql` body via `execute_params`, and `substitute_parameters` followed by
  `execute`), the three measured regressions as named tests, an assertion that the two
  entry points produce byte-identical output, and a property test that no rendering ever
  begins with a doubled quote — the shape of the extended-protocol bug.

### Known gaps (unchanged by this release, documented for the first time)

- A non-finite `Float4` / `Float8` still renders as Rust's `NaN` / `inf`, which SQL reads
  as an identifier. It fails loudly rather than corrupting data.
- `CAST(… AS INTERVAL)` is unimplemented in the evaluator, so an `INTERVAL` column cannot
  be written at all — independent of rendering. The `INTERVAL '<n> microseconds'` literal
  itself parses and evaluates correctly.
- A plain-decimal `Value::Numeric` re-parses through `f64`, so beyond ~17 significant
  digits it loses precision.

## [4.12.0] - 2026-08-16

**`CALL <procedure>` was a silent no-op for every extended-protocol and REST client.**
If your application invokes a stored procedure through psycopg with server-side bind,
JDBC, sqlx, Drizzle, node-postgres, or a PostgREST-style `/rest/v1` write — rather than
through psql simple-query, the MySQL wire, the REPL, or the embedded `execute()` — the
procedure body **never ran**, the statement reported one affected row, and `CALL` on a
procedure that did not exist reported success. Re-run any procedure you believed had
executed on those paths.

### Fixed

- **`CALL` now executes the procedure body in BOTH DML executor families.** Nano has two:
  `db.execute()` → `execute_in_transaction_inner` (psql simple-query, the whole MySQL wire,
  the REPL, embedded), and `db.execute_params()` → `execute_plan_with_params_inner` (the
  PostgreSQL extended protocol and every REST/BaaS write). Only the first had a
  `LogicalPlan::Call` arm. The second fell through to a `sql::Executor`, which holds no
  function registry and could only answer with a status message — so `CALL p()` returned
  `Ok(1)` and wrote nothing. Measured before the fix:

  | statement | `execute()` | `execute_params()` |
  |---|---|---|
  | `CALL p0()` | Ok, row inserted | **Ok(1), no row inserted** |
  | `CALL p1($1)` | n/a | **Ok(1), no row inserted** |
  | `CALL nonexistent_proc()` | `Err: Procedure … does not exist` | **Ok(1)** |

  Both families now dispatch to one shared implementation, `execute_call_plan`, so they
  cannot drift again. Bound arguments bind: `CALL p($1)` with a server-side parameter now
  reaches the body.
- **`CALL` on a procedure that does not exist now errors on every path.** The params family
  never consulted the procedure registry at all, so a typo'd or dropped procedure was
  indistinguishable from a successful call.
- **`rows_affected` for `CALL` is 0 in both families** (it was 1 in the params family — the
  stub's own status *message*, counted as a row). PostgreSQL's command tag for `CALL`
  carries no row count; 0 is the honest value, and it is what the text family always
  returned.
- **The `sql::Executor` `Call` stub returns an error instead of a fake success.** An
  `Executor` cannot run a procedure body, so any remaining route into it — notably
  `query("CALL …")` — now fails loudly rather than returning a one-row status message that
  reads like success.

### Known limitation

- **`CALL` inside an explicit `BEGIN` on the embedded API / REPL is refused with an error.**
  A procedure body is run by re-entering the executor, which re-takes the process-wide
  transaction lock; that lock is not reentrant, so this combination previously **hung the
  calling thread**. It is now a clear error naming the procedure and stating the body did
  not run. Issue the `CALL` outside the transaction, or inline the body. This does **not**
  affect the PostgreSQL or MySQL wire: a wire `BEGIN` opens a per-session transaction, which
  does not use the global lock. Tracked as `docs/plans/ROADMAP_V5.md` §2.11 together with the
  pre-existing behaviour that a procedure body does not join its caller's transaction.

### Documentation

- `README.md`, `AGENTS.md`, `docs/llms.txt`, `docs/compatibility/plpgsql.md` and the
  `heliosdb-nano-schema` skill all recommend a `CREATE PROCEDURE` invoked with `CALL` as the
  replacement for the unimplemented triggers. That advice was inert for extended-protocol and
  REST clients; it is now true on every path, and each of those documents states the
  transaction limitation above.

## [4.11.0] - 2026-08-11

**Stored-procedure parameter substitution was corrupting bodies, silently. It is now
one literal-aware scanner, and it also works in `LANGUAGE plpgsql`.** If you have a
`CREATE PROCEDURE` with more than nine parameters, with two parameter names where one
is a prefix of the other, or with a `$` anywhere inside a string literal in its body,
re-read the Fixed section below — some of those cases wrote *wrong data* with no error.

### Fixed

- **Substitution no longer happens inside string literals.** A body such as
  `INSERT INTO t VALUES ($1, 'price is $1 dollars')` called with `5` used to store
  `price is 5 dollars`. It now stores `price is $1 dollars` — the literal text, as
  written. This is the silent one: no error was ever raised. The same now holds for
  `E'…'` escape strings, `"quoted identifiers"`, `--` and `/* … */` comments (comments
  nest, as in PostgreSQL), and `$tag$ … $tag$` dollar-quoted blocks.
- **`$1` no longer captures the prefix of `$10`.** With ten parameters, a body
  containing `$10` had its `$1` replaced first, leaving the substituted value followed
  by a stray `0` — for `CALL p(1,…,9,99)` that produced the text `10`, which is a valid
  integer, so the row stored `10` instead of `99`. Also silent. Placeholder names are
  now matched by longest-match.
- **`$p` no longer captures the prefix of `$p_id`.** Parameters `p` and `p_id` in the
  same body produced `7_id` — a loud parse error outside a string literal, a silently
  wrong string inside one. It was also declaration-order dependent: declaring the longer
  name first happened to work. Order no longer matters.
- **Argument data can no longer influence how other placeholders are interpolated.** The
  positional pass ran before the named pass, so a value inserted by the first pass was
  re-scanned by the second: `CALL p('$name', 'INJECTED')` failed with
  `Expected: ), found: INJECTED`. Substituted text is never re-scanned now, by
  construction — a single left-to-right pass.
- The never-reachable `LANGUAGE sql` **function** path (`execute_sql_function`) had the
  identical defects and was fixed with the same routine.
- Escaping of `'` in interpolated values is unchanged: `O'Brien` still round-trips.

### Added

- **`LANGUAGE plpgsql` procedure bodies now bind parameters**, by name (`$p_id`) and
  positionally (`$1`). Through 4.10.2 a plpgsql body substituted nothing at all — `$p_id`
  failed with `Invalid parameter placeholder: $p_id. Expected format: $1, $2, etc.` and
  `$1` with `Parameter $1 not provided. Expected 1 parameters, got 0`. Both languages now
  go through the same scanner (`src/sql/interpolate.rs`), called from
  `execute_sql_procedure` for `LANGUAGE sql` and from `ExecutionContext::interpolate` for
  the procedural runtime. `DECLARE`d variables interpolate from the procedural scope by the
  same rule. `EXECUTE '<dynamic sql>'` is deliberately *not* interpolated, matching
  PostgreSQL.
- Unresolvable placeholders are now left verbatim **by design**, so the planner still
  raises its existing loud error (`Invalid parameter placeholder: $oops`,
  `Parameter $9 not provided`). Typos do not become silent no-ops.

### Unchanged, and deliberate

- **The `$` sigil is still mandatory, in both languages.** A bare parameter name remains a
  column reference and still fails with `Column 'n' not found in schema`. PostgreSQL
  resolves bare PL/pgSQL variable names; HeliosDB Nano does not, so that a procedure
  variable can never silently shadow a column of the same name — which is the same
  wrong-data class as the bugs above. Real PostgreSQL plpgsql bodies that reference
  parameters bare need a `$` added when porting.
- Substitution remains **textual** (values render to SQL literals and the statement is
  re-parsed), not bound parameters. Moving to real binding is a follow-up that will reuse
  the same scanner.
- `SELECT … INTO <var>` inside a plpgsql body still does not populate the variable, `:=`
  assignments still store the raw expression *text* rather than a computed value (so
  interpolating such a local yields quoted text), `CALL` still does not validate argument
  count, and a `;` inside a string literal still splits a plpgsql body statement. All
  pre-existing; all tracked in `docs/plans/ROADMAP_V5.md` §2.9.

### Behavioural note

- `$01` used to survive verbatim (the old code searched for the exact text `$1`) and then
  failed downstream; the digit run now parses as `1` and substitutes. `$0` and `$00` still
  resolve to nothing and are left verbatim.

### Docs

- `README.md` (stored-procedure and trigger bullets), `AGENTS.md`, `docs/llms.txt`,
  `docs/compatibility/plpgsql.md` ("works, with two rules" → one rule),
  `docs/plans/ROADMAP_V5.md` §2.9 (fix shape (b) marked done; §2.2's qualification
  annotated), the `heliosdb-nano-schema` skill (Recipe 6, verb table, pitfalls) and the
  skills verb-map index all now state the one-rule form.
- `tests/procedure_interpolation_tests.rs` is the new regression matrix;
  `tests/function_unimplemented_tests.rs` had its two `LANGUAGE plpgsql` pins rewritten to
  assert the new behaviour (the bare-name pins stay failing by design).

## [4.10.2] - 2026-08-11

**Documentation correction: user-defined functions are not callable. Plus a
needed qualification to 4.10.1's stored-procedure advice.** No code behaviour
changes in this entry. If you wrote a `CREATE FUNCTION` against HeliosDB Nano, it
registered and it has never run — nothing in the database can call it. Stored
procedures, by contrast, do work; 4.10.1 just did not tell you the two rules for
writing one that binds its arguments.

- **Qualification to [4.10.1].** That entry said, of triggers: *"What to use
  instead: … a `CREATE PROCEDURE` invoked with `CALL` (procedures do execute)."*
  That advice stands — procedures execute and their arguments do bind — but it
  was under-specified, and following it without the two rules below lands you on
  a form that errors:
  - **Use `LANGUAGE sql`.** A `LANGUAGE plpgsql` procedure body performs no
    parameter substitution at all: `$p_id` fails with
    `Invalid parameter placeholder: $p_id. Expected format: $1, $2, etc.`, and
    `$1` fails with `Parameter $1 not provided. Expected 1 parameters, got 0`.
  - **Reference parameters with a `$` sigil** — by name (`$p_id`) or
    positionally (`$1`). A *bare* parameter name fails with
    `Column 'n' not found in schema` in **either** language.

  ```sql
  CREATE PROCEDURE log_named(p_id INTEGER, p_op TEXT) LANGUAGE sql
      AS $$INSERT INTO audit VALUES ($p_id, $p_op)$$;
  CALL log_named(42, 'hello');   -- OK, (42, 'hello') is inserted
  ```

  A zero-parameter body works, and a body that never mentions its parameter
  succeeds while silently discarding the argument. Within these rules a procedure
  is a legitimate replacement for a trigger. (The 4.10.1 entry itself is left
  intact as released history.)
- **User-defined functions are registered but callable by nothing.** All three
  `CREATE FUNCTION` forms — `LANGUAGE plpgsql`, `LANGUAGE sql`, and
  `RETURNS <type> RETURN <expr>` — parse, register, and return OK. Every
  invocation route then fails:
  - `SELECT f(x)` as a bare select, in a projection alongside columns, and in a
    `WHERE` clause → `Unknown scalar function: f`. Schema-qualifying it
    (`SELECT public.f(x)`) → `Unknown scalar function: public.f`.
  - `SELECT * FROM f(x)` → `Table 'f' does not exist`.
  - `CALL f(x)` → `Procedure 'f' does not exist` (a function is not a procedure).
  - `PERFORM f(x)` → SQL parse error; `PERFORM` is not a statement here.
  - The bound-parameter path fails identically:
    `execute_params("SELECT f($1)", …)` → `Unknown scalar function: f`.

  This is the same on the embedded API and over the PostgreSQL wire. Nothing
  silently returns a wrong answer — every route errors — but there is no route at
  all, and `CREATE FUNCTION` returning OK is the only signal you get.
- **No routine introspection.** `information_schema.routines`,
  `information_schema.parameters`, and `pg_proc` are structurally present on the
  wire and return **zero rows even with a function registered**. On the embedded
  path `information_schema.routines` does not resolve at all and `pg_proc`
  returns no rows. A registered routine is invisible to every ORM probe and
  catalog client.
- **What to use instead of a function:** inline the expression
  (`SELECT id * 2 FROM t`), a view, a column your application maintains, or move
  the logic into application code. There is no in-database replacement — in
  particular, a custom SQLite function ported via the sqlite3 drop-in cannot be
  reimplemented as a `CREATE FUNCTION`.
- **Docs (correction):** `README.md`, `AGENTS.md`, `docs/llms.txt`,
  `docs/compatibility/plpgsql.md`, `docs/compatibility/information_schema.md`,
  and the `heliosdb-nano-schema` / `heliosdb-nano-migrate` agent skills now state
  that user-defined functions are not callable, and carry the working stored-procedure
  recipe with its two rules. The schema skill's Recipe 6 previously ended with
  `SELECT post_count(1);`, a line that errors — it has been replaced with what
  each form actually does. `docs/compatibility/information_schema.md` listed
  `routines` and `parameters` as "Complete" with notes describing rows they have
  never returned; both are now marked as schema-only and always empty.
- **Tests:** added `tests/function_unimplemented_tests.rs`, which asserts
  unconditionally what ships today — every `CREATE FUNCTION` form registers,
  every call route fails with the exact error class, `LANGUAGE sql` procedures
  bind their arguments both by `$name` and by `$1` (asserted on the inserted
  row), `LANGUAGE plpgsql` bodies fail with their two verbatim errors, bare
  parameter names fail in both languages, and all three introspection surfaces
  are empty. Modelled on `tests/trigger_unimplemented_tests.rs`: the function
  half is designed to go red on purpose the day functions start working, and
  should be rewritten rather than relaxed.

## [4.10.1] - 2026-08-07

**Documentation correction: triggers are not implemented.** No code behaviour
changes in this entry — what changes is what we tell you about it. Previous
releases listed triggers as a feature ("Triggers: BEFORE/AFTER
INSERT/UPDATE/DELETE"). That was wrong, and wrong in the most costly way: a
`CREATE TRIGGER` you write today **succeeds, reports no error, registers the
trigger — and then never runs it.** If you built an audit log, a derived-column
maintainer, or any integrity check on a HeliosDB Nano trigger, it has never
fired. Check that data.

- **Docs (correction):** `README.md`, `AGENTS.md`, `docs/llms.txt`,
  `docs/guides/upgrade.md`, the `heliosdb-nano-schema` /
  `heliosdb-nano-overview` agent skills, and the three `examples/trigger_*.rs`
  demos now state that triggers do not execute. The schema skill's trigger
  recipe previously showed a worked audit-log example written in SQLite
  `BEGIN … END` syntax, which this parser cannot parse at all; it has been
  replaced with an accurate description of what each form actually does.
- **What actually happens, precisely.**
  - `CREATE TRIGGER … EXECUTE FUNCTION f()` (PostgreSQL form) parses and
    registers, for every timing (`BEFORE` / `AFTER` / `INSTEAD OF`), every
    event, `FOR EACH ROW` and `FOR EACH STATEMENT`, with or without
    `WHEN (…)`. Nothing fires on INSERT/UPDATE/DELETE. There is no error, no
    warning, and no log line.
  - `CREATE TRIGGER … BEGIN … END` (SQLite/MySQL inline body) is a **parse
    error** — that grammar does not exist here. `CREATE TRIGGER IF NOT EXISTS`
    is likewise a parse error; use `CREATE OR REPLACE TRIGGER`.
  - **The one exception that does have an effect:** `BEFORE INSERT … FOR EACH
    ROW EXECUTE FUNCTION f()` where `f`'s body contains literal
    `NEW.<col> = <expr>` assignments and/or `RETURN NULL` rewrites or skips the
    row being inserted (shipped in 3.58.1). It does not extend to `BEFORE
    UPDATE`/`BEFORE DELETE`, to `AFTER` timings, or to side effects such as
    `INSERT INTO audit_log …` inside the body.
  - `DROP TRIGGER [IF EXISTS] <name> ON <table>` works and deregisters
    correctly. `DROP TABLE`, however, does **not** — the table's trigger
    registrations survive it, so re-creating the table and its trigger fails
    with `Trigger '<name>' already exists on table '<t>'`. That trigger name is
    unusable for the lifetime of the process; `DROP TRIGGER` it before
    `DROP TABLE`, or use a different name.
  - There is no trigger introspection: no `pg_trigger` relation,
    `information_schema.triggers` is empty by design, `pg_class.relhastriggers`
    is always `false`, and no REPL command lists triggers. On a disk-backed
    database a registered trigger survives exactly one restart (WAL replay
    restores it, then the WAL is truncated and nothing reloads it from the
    catalog), so registration is not durable either.

    **CORRECTION (4.20.0):** the "survives exactly one restart" sentence above
    was WRONG. WAL replay registered the replayed trigger into
    `StorageEngine::trigger_registry`, which the SQL executor never reads — the
    executor uses `EmbeddedDatabase::trigger_registry`, which was a brand-new
    empty registry at every open. A trigger therefore survived ZERO restarts, not
    one. This entry also omitted that `CREATE TRIGGER` sent over the PostgreSQL
    *extended* query protocol did not "succeed and never fire": it returned a hard
    error, `Operator not yet implemented: CreateTrigger { … }`. Both are fixed in
    4.20.0 — see that entry.
- **What to use instead:** do the work in your application, in an explicit
  second statement inside the same transaction, or in a `CREATE PROCEDURE`
  invoked with `CALL` (procedures do execute).
- **Tests (correction):** removed `tests/trigger_tests.rs`,
  `tests/decimal_trigger_integration_tests.rs`,
  `tests/trigger_hardening_tests.rs`, `tests/test_trigger_errors.rs` and
  `tests/test_trigger_manual.rs` — about 2,600 lines that read as a
  comprehensive, fully-green trigger suite while providing zero regression
  protection (every assertion sat behind an `if result.is_ok()` /
  `match { Ok => …, Err => eprintln! }` guard that was always taken, and two of
  the files were `fn main()` scripts with no `#[test]` and no assertions at
  all). They are replaced by `tests/trigger_unimplemented_tests.rs`, which
  asserts unconditionally what ships today — including that a registered
  trigger leaves the audit table empty — so the day triggers start working, the
  suite goes red on purpose. (That suite was retired in 4.20.0 and replaced by
  `tests/trigger_row_mutation_tests.rs`, exactly as designed.)

## [4.10.0] - 2026-08-03

**Security fix.** Completes the row-level security work begun in 4.9.0. If you
use RLS, upgrade.

- **Fix (security, pre-existing):** the query result cache was shared across
  tenant contexts. Results were cached under the query text alone, and the cache
  was consulted before any policy was applied — so a query run under a policy
  cached its *filtered* rows and a later caller received them, and a query run
  with no policy cached unfiltered rows that a later policy-bound caller
  received. Both directions were reproduced. Under an active tenant context the
  result cache is now bypassed entirely.
- **Fix (security, pre-existing):** reads inside an explicit transaction applied
  no policy at all. This affected every transactional read — including the
  documented `Transaction` API, which is the recommended way to group reads and
  writes — and required no particular query shape: the first read after `BEGIN`
  was already unfiltered.
- **Fix (security, pre-existing):** `execute()` and `execute_params()` returned
  an unfiltered row count for a `SELECT`, which discloses information a policy is
  meant to hide.
- **Fix (security, pre-existing):** the PostgreSQL simple-query read path did not
  apply policies.

**Scope, unchanged from 4.9.0 and worth repeating.** Tenant context can still
only be established through the embedded Rust API and the REPL; no network
protocol sets one. Row-level security therefore remains unavailable to clients
connecting over PostgreSQL wire, MySQL wire, or `/rest/v1/`, and this release does
not change that. Exposing it additionally requires session-scoping the tenant
context, which is currently one process-wide value.

**Upgrade notes.**
- Queries against policy-protected tables will return fewer rows than before
  wherever a policy was previously being skipped. That is the intended
  behaviour; applications that had come to rely on the missing filtering will
  see the difference.
- While a tenant context is active, the result cache is bypassed, so repeated
  identical queries re-execute. This is a deliberate trade: a shared cache
  cannot safely serve results whose visibility depends on who is asking.
  Behaviour and performance without a tenant context are unchanged.

**Known limitations, tracked.** Policies are not applied inside CTEs, unions, or
table functions, nor to scalar and correlated subqueries. Two library-only
execution paths (the Lite protocol adapter and the Oracle handler) have no access
to tenant state and cannot apply policies at all. Row-level security should not
be relied upon as a security boundary for these constructs.

## [4.9.1] - 2026-08-02

- **Fix (availability, pre-existing):** a replication primary that was killed
  while writing a WAL segment would not restart. Startup did not fail with an
  error — it never finished.

  A partially-written trailing record is the normal state of a write-ahead log
  after any unclean shutdown, so this was reachable by `SIGKILL`, an OOM kill, or
  power loss. (4.7.0's `SIGTERM` handling made ordinary stops clean, which
  reduced how often this was hit but could not prevent it.)

  The segment scanner read a length field from the file and used it to skip over
  the record's payload — and skipping past the end of a file succeeds rather than
  failing, so a corrupt length was never detected. The scan continued into the
  remains of the partial record, read those bytes as if they were a record
  header, and derived an end-of-log position around 8.7 quintillion. Startup then
  tried to build an index entry for every position from the start of the segment
  to that number.

  Segment loading now validates each record's checksum and stops at the first one
  that fails, keeping every record before it. Record sizes are bounded by the
  remaining bytes in the file and by the configured maximum segment size, so a
  corrupt length can no longer drive a large allocation. Damaged segments are
  left on disk untouched rather than truncated, so they remain available for
  inspection.

  A primary in this state now starts normally and recovers every intact record.
  Healthy segments load exactly as before.

## [4.9.0] - 2026-07-30

**Security fix.** If you use row-level security, upgrade.

- **Fix (security, pre-existing):** row-level security was **not enforced on any
  write path**. Policies were evaluated for every `INSERT`, `UPDATE`, and
  `DELETE` — and the result was then discarded. A session subject to a policy
  could modify and delete rows the policy hid from it, with no error.

  `SELECT` filtering worked correctly throughout, which is what made this
  dangerous: reads looked properly isolated, so verifying tenant isolation with
  a query returned a clean result while writes were unrestricted.

  Enforcement now follows PostgreSQL semantics on both the simple-query and
  extended-protocol paths. `USING` decides which existing rows a statement may
  touch — rows outside the policy are silently not affected, exactly as in
  PostgreSQL. `WITH CHECK` validates the row being written and raises
  `new row violates row-level security policy for table "…"` (SQLSTATE 42501).

- **Fix (pre-existing):** when a table had several applicable policies, only the
  first was applied instead of combining them with `OR`. Tables relying on
  multiple permissive policies were more restrictive than declared. This
  affected reads as well as writes.

- **Fix (pre-existing):** a policy declared without a `WITH CHECK` expression did
  not fall back to its `USING` expression, as PostgreSQL specifies.

**Scope — please read.** Tenant context can currently only be established
through the embedded Rust API and the REPL; no network protocol sets one. So
row-level security has never been active for clients connecting over PostgreSQL
wire, MySQL wire, or `/rest/v1/` — this fix does not change that, and RLS should
not be considered available to networked clients. Making it so additionally
requires session-scoping the tenant context, which is currently a single
process-wide value: were it wired up as-is, one connection's tenant would apply
to every concurrent connection. That work is tracked and is not in this release.

**Upgrade note.** Writes that previously succeeded against policy-protected
tables will now be rejected or silently affect fewer rows. That is the intended
behaviour, but if an application has come to depend on the missing enforcement,
it will see new `42501` errors and lower affected-row counts.

## [4.8.0] - 2026-07-29

Replication integrity. If you run HA replication or consume the logical WAL,
read this entry before upgrading.

- **Fix (replication, pre-existing):** writes made inside an explicit or session
  transaction produced **no logical-WAL records at all**, and were therefore
  never sent to standbys. A primary and its standby silently diverged for every
  write issued inside `BEGIN … COMMIT` — which is most writes from any ORM or
  any client that groups work into transactions. Nothing errored; the standby
  simply never received the data. Plain autocommit statements were unaffected,
  which is why this went unnoticed: the failure depended on how a client framed
  its writes, not on what it wrote.

  Local durability was never affected — committed data was always written and
  visible on the primary. What was lost was everything downstream of the logical
  WAL: warm-standby replication and logical replication/CDC.

- **Fix (replication, pre-existing):** synchronous and semi-synchronous
  replication reported success for transactions it had never shipped. The
  acknowledgement wait was only reachable from the per-statement path, so a
  transaction that broadcast nothing also waited for nothing and returned
  "acknowledged". Anyone running `sync_mode` other than async held a guarantee
  that did not exist for transactional writes.

**Upgrade notes.**

- **Standbys may be behind.** A standby that has been replicating from an
  affected primary is missing every transactional write since it was seeded.
  Upgrading the primary fixes replication going forward but does **not**
  backfill what was already lost — re-seed any standby whose contents you need
  to trust.
- **Synchronous commits now actually wait.** Under `sync`/`semi-sync`, a
  `COMMIT` inside a transaction now blocks for standby acknowledgement where it
  previously returned immediately. This is the intended behaviour, but it is a
  real latency change: transactional commit times under sync replication will
  increase from "no wait at all" to the round-trip your topology actually costs.
  Async replication is unaffected.
- Transaction throughput otherwise measures flat (pg35 `Transaction ctl`
  36.1 µs → 35.9 µs).

Known limitation, tracked: a standby applies replicated operations one at a time,
so it can transiently observe a partially-applied transaction before converging.
The WAL format already carries transaction markers for atomic apply, but nothing
emits them yet; wiring that is a separate change.

## [4.7.0] - 2026-07-27

Transaction and shutdown correctness. One atomicity violation, plus three fixes
that together are the reason the engine's clean-shutdown work never ran in a
real deployment.

- **Fix (atomicity, pre-existing):** `ON DELETE CASCADE` and `ON DELETE SET NULL`
  escaped the enclosing transaction. Both ran in their own autocommit
  transaction that committed immediately, so `BEGIN; DELETE parent; ROLLBACK;`
  restored the parent row while the cascaded child deletions — or the NULLed
  child FK columns — stayed permanently applied. The child effects now join the
  caller's transaction and roll back with it. Autocommit behavior is unchanged.
- **Fix (durability, pre-existing):** at close, index snapshots were persisted
  *before* row counters were flushed. Because a valid index snapshot is what
  tells the next open that shutdown was clean, a crash between those two steps
  produced a database that looked cleanly shut down while carrying a stale row
  counter — and the next insert would reuse a live row id, overwriting data.
  This is the failure 4.6.1's counter reseed was meant to prevent. Counters are
  now flushed first.
- **Fix (shutdown, pre-existing):** the server had no `SIGTERM` handler; only
  `Ctrl+C` was handled. Since the Unix default for an unhandled `SIGTERM` is
  immediate termination, no close-time work ran under `systemctl stop`,
  `docker stop`, Kubernetes pod termination — or `heliosdb-nano stop`, which
  sends `SIGTERM` itself and then waits two seconds for a graceful shutdown that
  could not occur. The documented way to stop a server was an abrupt kill.
  `SIGTERM` and `SIGINT` now follow the same shutdown path, and the log records
  which signal arrived.
- **Fix (shutdown, pre-existing):** the HTTP endpoint's accept loop held a
  reference to the database and was never shut down, so the database was never
  dropped and its close-time work never ran under the default `--http-port 8080`
  — not even on `Ctrl+C`. Without this fix the two items above have no effect on
  a default `heliosdb-nano start`.

**Upgrade note:** if you relied on cascaded deletes persisting after a rolled-back
parent `DELETE` — behavior no standard SQL database exhibits — that no longer
happens. Servers now do measurable work on `SIGTERM`; if you run under a process
supervisor with a very short kill timeout, verify it allows shutdown to finish.
`heliosdb-nano stop` still hardcodes a 2-second grace period before `SIGKILL`,
which a large database may exceed; making it configurable is tracked for 4.8.

Also adds `docs/plans/ROADMAP_V5.md`, an audited inventory of known outstanding
issues sequenced toward 5.0. It documents several limitations candidly,
including that row-level security is currently not enforced on write paths.

## [4.6.3] - 2026-07-27

Constraint enforcement is now identical across both DML executor families.

HeliosDB Nano runs two parallel DML paths, selected by the wire frame type: a
*text* family (PostgreSQL simple-query, all MySQL wire, the REPL, the embedded
`execute()` API) and a *params* family (PostgreSQL extended protocol, plus every
REST/BaaS write). The params family had drifted, and three constraint checks the
text family performed were missing from it. Any client that uses the extended
protocol — psycopg2 server-side cursors, JDBC, sqlx, Drizzle, node-postgres — or
that writes through `/rest/v1/`, could bypass them.

- **Fix (data integrity, pre-existing):** a parameterized `DELETE` did not
  enforce *referencing* (inbound) foreign keys. `NO ACTION` / `RESTRICT` were
  not rejected, and `ON DELETE CASCADE` / `SET NULL` never ran — so deleting a
  parent row through the extended protocol silently orphaned its children, with
  no error and no cascade. The same statement over the simple-query protocol
  behaved correctly, which made this hard to spot: the bug depended on the
  client driver, not the SQL.
- **Fix (data integrity, pre-existing):** a parameterized `UPDATE` did not
  enforce `UNIQUE`, for either single-column constraints or multi-column table
  constraints, admitting duplicate keys.
- **Fix (data integrity, pre-existing):** `INSERT ... ON CONFLICT DO UPDATE`
  never revalidated the post-merge row on *either* family. `CHECK` constraints
  were not re-evaluated — a conflict update could set a column to a value the
  table's own `CHECK` forbids — and foreign keys on the updated row went
  unverified.

The three enforcement blocks now live in shared helpers called from both
families rather than in two implementations that can diverge again. Error
messages are unchanged. New suite `tests/constraint_parity_tests.rs` runs each
affected statement through both families and asserts they agree.

Known limitations left unchanged by this release, each pre-existing and tracked
separately: `ON CONFLICT DO UPDATE` does not re-check `NOT NULL` (matching the
general `UPDATE` arm); the `UNIQUE` self-collision guard tests "value changed"
rather than "different row", so a same-statement key swap or cycle is rejected;
`ON DELETE CASCADE` / `SET NULL` run in their own autocommit transaction, so
child-row effects survive a `ROLLBACK` of the parent statement; and the `UNIQUE`
probe reads the branch-blind shared index.

## [4.6.2] - 2026-07-26

Three fixes closing out the latent-bug backlog. The wire-protocol one is the
significant find:

- **Fix (wire-protocol correctness, pre-existing):** the PostgreSQL catalog
  dispatch matched `pg_type` / `pg_tables` / `pg_views` / `pg_settings` /
  `pg_indexes` / `information_schema.` as bare substrings of the raw statement
  text, so a statement that merely *mentioned* one — inside a string literal,
  a SQL comment, or as part of a longer identifier — had its real semantics
  discarded and a canned catalog response returned instead. Worst case, an
  `UPDATE ... SET note='see pg_tables'` silently never executed while the
  client received a reply it could not distinguish from success; a
  `CREATE TABLE pg_type_registry (...)` silently created nothing; and a user
  table named `app_pg_settings` was permanently shadowed. Interception is now
  restricted to read statements, matched against a literal- and
  comment-stripped view of the query, with word-boundary-aware marker
  matching. Client introspection (psql `\dt`, SQLAlchemy/pgAdmin/DBeaver/
  Drizzle probes) is unaffected.
- **`SIMILAR TO` now matches PostgreSQL semantics.** Three bugs fixed:
  alternation was not bound by the implicit full-string anchoring (so
  `'zzxyz' SIMILAR TO 'abc|xyz'` wrongly returned true); the repetition
  quantifiers `*` `+` `?` `{m,n}` were treated as literal characters rather
  than metacharacters (so `'aaa' SIMILAR TO 'a+'` wrongly returned false);
  and the `ESCAPE` clause was parsed but silently ignored. `ESCAPE 'x'`,
  `ESCAPE ''` (escaping disabled), and the default backslash escape all
  behave per PostgreSQL now. This surface previously had no test coverage at
  all; it now has 10 tests.
- **Fix:** bulk loads persisted their row-id counter to a key the engine never
  reads back on open, leaving the canonical counter stale. It now writes
  through the canonical path — relevant for crash recovery of internal
  bookkeeping tables, which are skipped by the counter reseed added in 4.6.1.

## [4.6.1] - 2026-07-21

Four latent-bug fixes, none release-blocking on their own but worth a prompt
patch given the severity of the wire-protocol issue:

- **Fix (silent data corruption, pre-existing):** a hard crash (`kill -9`,
  power loss, abort — anything that skips a clean shutdown) could leave a
  table's row-id counter stale if fewer than 64 rows had been inserted since
  its last periodic flush. On reopen, the next `INSERT` would then reuse an
  already-in-use row id, silently overwriting the pre-existing row. Fixed by
  reconciling the counter against the actual max row id scanned whenever the
  index-rebuild-on-open path runs without a valid snapshot (which happens
  precisely on a crash reopen, and is a no-op on a clean one).
- **Fix (wire-protocol correctness hazard, pre-existing):** the PostgreSQL
  wire handler intercepted any statement whose raw text merely *contained*
  `version()`, `current_database()`, or `current_user` — anywhere, including
  inside a WHERE clause — and answered with a hardcoded canned reply instead
  of executing the real statement. In the worst case, an `UPDATE`/`DELETE`
  referencing one of these in its `WHERE` clause never executed at all, while
  the client received a reply indistinguishable from a real "0 rows matched"
  result. Fixed by removing the interceptors; the real query engine already
  answers all three correctly and session-aware.
- **`~` `!~` `~*` `!~*` (PostgreSQL POSIX regex match operators) and the raw
  `~~` `~~*` `!~~` `!~~*` operator spellings of LIKE/ILIKE** are now
  implemented — previously errored with "Binary operator not yet supported"
  for every case, including in `WHERE` clauses.
- **`CREATE SCHEMA name CREATE TABLE ... CREATE TABLE ...`** (PostgreSQL's
  multi-element schema-creation form) is now accepted — previously any
  statement with more than one embedded element failed to parse entirely.
  Bare names inside the block (including cross-references between sibling
  tables, e.g. `REFERENCES`/`PARTITION OF`) resolve into the new schema; the
  whole statement is all-or-nothing (a failure partway through leaves nothing
  behind, matching PostgreSQL).

## [4.6.0] - 2026-07-19

Two schema Stage-2 follow-up items (leased to and delivered by the fleet's
HDB session) plus a round-3 cheap-root cascade:

- **PostgreSQL `NaN`/`Infinity`/`-Infinity` `NUMERIC` support** — the three
  special values are now accepted end-to-end (cast, comparison, equality,
  sort, arithmetic, aggregates, predicate pushdown), matching PostgreSQL's
  `numeric.c` contract: `NaN` sorts greater than all non-`NaN` values and
  `NaN = NaN` is `TRUE` (deliberately, for btree/`GROUP BY`/`DISTINCT`/
  `ORDER BY` usability, unlike IEEE-754); `+Infinity`/`-Infinity` compare and
  propagate through arithmetic as PostgreSQL does (`Inf-Inf`, `Inf/Inf`,
  `Inf*0` = `NaN`; `finite/Inf` = `0`; `Inf/0` still raises division-by-zero).
- **`CREATE FUNCTION … RETURNS TABLE(cols)`** — the composite return form is
  now accepted (previously rejected with "Custom data type not yet
  supported"); the column list is not yet persisted and set-returning
  execution is not yet wired (function calls keep existing scalar behavior).
- **Real catalog schema truth (`pg_namespace`/`relnamespace`)** —
  `pg_namespace` lists actual registered schemas (no longer hardcoded to
  `public`); `pg_class.relnamespace` maps each relation to its real schema's
  oid via a stable, deterministic name→oid map, so the two catalogs join
  consistently. `current_schema()` is now session-aware; `current_schemas(bool)`
  added.
- **Multi-entry `search_path`** — `SET search_path TO a, b` now resolves bare
  table references by walking the full ordered list (first match wins),
  replacing the prior first-non-public-entry-only behavior; `SHOW search_path`
  keeps the established append-`public` display convention.
- **Fix (pre-existing):** cross-type foreign keys on the `INSERT ... SELECT`
  path reported phantom violations (the twin of the direct-`INSERT` fix in
  4.5.0); now routes through the same type-aware validator, which also fixes
  deferred-FK skip on that path.
- Measured on the PG regression corpus: +14 statements flip to passing across
  both handbacks, 0 regressions.

## [4.5.0] - 2026-07-18

Real schema support:

- **Schemas coexist** — same-named tables in different schemas are now
  distinct objects (`a.t` and `b.t` no longer collide). Public-schema
  behavior and existing data directories are unchanged (fully backward
  compatible).
- **`search_path` is honored per session** — `SET/SHOW/RESET search_path`
  work over the wire and embedded; bare names resolve to the session's
  schema, falling back to public; connection isolation guaranteed (two
  connections with different search_paths cannot see each other's
  resolution).
- **Schema DDL** — `CREATE SCHEMA [IF NOT EXISTS]` registers (duplicates
  error); `DROP SCHEMA [IF EXISTS] … RESTRICT|CASCADE` (cascade drops member
  tables, composing with the partition-child cascade); `ALTER TABLE … SET
  SCHEMA` moves tables between schemas.
- **Deferred constraints** — `SET CONSTRAINTS {ALL|names} {DEFERRED|
  IMMEDIATE}` implemented (wire + embedded); column-level `INITIALLY
  DEFERRED` honored; deferred FK checks validate at COMMIT and evaporate if
  the referenced table was dropped in-transaction (PG parity).
- **Introspection** — `information_schema` reports real `table_schema`
  values; `pg_class.relname` stays bare.
- **Fix (wrong-data, pre-existing):** the first `INSERT` after any
  `ALTER TABLE … RENAME` silently overwrote the oldest row (volatile row
  counter was not migrated with the rename).
- **Fix (pre-existing):** cross-type foreign keys (e.g. `int8` child
  referencing `int4` parent) reported phantom violations on the indexed
  fast path; probe values now coerce to the referenced columns' types.
- Measured on the PG regression corpus: +158 statements flip to passing;
  ~60 prior "passes" that depended on cross-schema name collisions now
  correctly error (they were silently operating on the wrong tables).

## [4.4.0] - 2026-07-18

Wave-3 implementation (leased to and delivered by the fleet's HDB session) and
round-3 declarative-partitioning Stage 0:

- **PARTITION BY support (Stage 0)** — PostgreSQL declarative-partitioning DDL
  is now accepted: `CREATE TABLE … PARTITION BY RANGE/LIST/HASH` parents
  (including multi-column, expression, and opclass keys), `CREATE TABLE …
  PARTITION OF … FOR VALUES/DEFAULT` children (columns cloned from the
  parent), and `ATTACH/DETACH PARTITION` as accepted no-ops. `DROP TABLE
  parent` cascades to its partition children (PG parity);
  `pg_class.relpartbound` is present (NULL). **Stage-0 semantics**: each child
  is an independent table — INSERT into the *parent* is not routed and SELECT
  from the *parent* does not union children yet (Stage 1). Measured on the
  PG regression corpus: +1,427 statements flip to passing.
- **Version-copy elision** — new `[storage] elide_latest_version` (default
  off): the latest row version lives only in `data:`, cutting single-INSERT
  version-write volume from 65% to 41% of bytes. **One-way door**: once
  enabled on a data dir, downgrade requires dump/restore.
- **Statement retry on write conflicts** — `[locks] statement_retry_max`
  (default 0 = off) auto-retries autocommit statements that hit the typed
  SQLSTATE 40001 write conflict; backoff knobs included.
- **Snapshot schema evolution** — `[storage] snapshot_schema_evolution` now
  defaults to `"null_pad"`: reads through a snapshot taken before an `ALTER
  TABLE ADD/DROP COLUMN` return isolation-correct NULL-padded/truncated rows
  instead of erroring. Set `"strict"` to restore the previous error behavior.
- **`[locks] timeout_ms` is now genuinely wired** to the lock manager
  (previously orphaned); default 1000 preserves the prior effective bound.
- **Fix (durability):** the fast-INSERT row counter is flushed at clean
  shutdown — prevents silent row overwrites on reopen after short sessions in
  relaxed-WAL mode (crash-path reseed tracked separately).
- COPY constraint batching: ART maintenance batched per-table; CHECK
  expressions evaluated via a batched path (constrained-COPY follow-up from
  the Wave-3 measurements).

## [4.3.0] - 2026-07-17

Wave 3 (design-first) of the 2026-07 perf & stability campaign, the July
compat round 2, and a supply-chain hardening pass:

- **Typed write-conflict errors** — same-row write conflicts now surface as a
  typed `WriteConflict` error carrying table/row/holder context and map to
  SQLSTATE **40001** (`serialization_failure`) on the wire (previously a
  generic 25000), so PostgreSQL drivers' retry machinery engages. Timeout and
  locking behavior are unchanged.
- **Performance attribution instrumentation** (all zero-cost when disabled):
  lock-contention census behind the new `lock-census` cargo feature +
  `[performance] lock_census` knob (`heliosdb_lock_census` system view);
  per-statement-class write-volume byte accounting (`[performance]
  write_volume_stats` → `heliosdb_write_volume`); COPY wall-time phase
  breakdown (`[performance] copy_phase_stats` → `heliosdb_copy_phase_stats`).
  Measured verdicts and next-step designs live in
  `docs/plans/PERF_STABILITY_2026_07/W3_*_DESIGN.md` (notable: the version
  chain is 65% of single-INSERT byte volume; CHECK evaluation is 35% of
  constrained-COPY time; the c≥32 wire plateau is not mutex-blocking).
- **Compatibility round 2** (12 fixes + 1 hardening): `CREATE/DROP DOMAIN`
  no-op intercepts, `CREATE TABLE … INHERITS` clause stripping, and other
  pg-dialect gaps; `catch_unwind` isolation extended to the extended-protocol
  DML-RETURNING path (an erroring `UPDATE … RETURNING` no longer kills the
  connection).
- **Supply chain**: the openssl stack is fully out of the default dependency
  graph (`reqwest`/`oauth2` moved to rustls with the system trust store) —
  this also unblocks manylinux Python-wheel builds; the `cargo deny` gate was
  repaired (config had rotted unparseable) and now enforces hard bans on
  openssl/native-tls, an explicit license allowlist, and remediated
  advisories (aws-lc-rs 1.17, bytes 1.12.1, rustls-webpki 0.103.13,
  tokio-postgres 0.7.18, rand 0.8.7, time 0.3.53, crossbeam-epoch 0.9.20).
- **Python wheel**: `heliosdb-nano-embedded` (abi3, manylinux_2_28) now builds
  in CI and publishes to PyPI via the `py-v*` tag lifecycle.
- The CI perf-gate baseline (`benches/public/ci_baseline.json`) was
  regenerated post-W1/W2 — the previous 2026-06-11 baseline sat 1.9–3.9×
  below current throughput, leaving the 2.5× cliff-catcher unable to catch
  anything.

## [4.2.0] - 2026-07-17

Waves 1–2 of the 2026-07 performance & stability campaign
(docs/plans/PERF_STABILITY_2026_07/), every item implemented via a reviewed
subagent workflow and gated per docs/GATES.md:

- **Extended/prepared protocol unlock** — parameterized autocommit reads no
  longer serialize on the session-transaction mutex (atomic fast-out):
  extended point-read **30k-TPS ceiling → 122k @ 64 clients (4.0×)**; prepared
  **34k → 202k @ 32 clients (5.9×)** — the PostgreSQL driver-path gap is
  reversed to ~2.4× in Nano's favor.
- **Extended-protocol Parse reuse** — Describe metadata now derives from the
  shared parameterized plan cache: extended point-read **+10–18% on top of the
  unlock** (c64 115k → 132k TPS). View DDL (CREATE OR REPLACE / DROP VIEW) now
  invalidates the plan cache (stale-Describe fix).
- **COPY fast path for FK/CHECK tables** — bulk loads into constrained tables
  no longer fall back to row-at-a-time validation: **FK+CHECK COPY 100k rows
  3172 ms → 326 ms (9.7×)**, with batched index FK probes (including
  batch-local parents), CHECK parity with the slow path, and single-WriteBatch
  all-or-nothing semantics.
- **Streaming COPY decode with bounded memory** — the wire COPY path decodes
  incrementally across protocol frames (partial-line/quote/UTF-8 state carried)
  instead of buffering the whole stream; new `[server] copy_max_buffered_rows`
  knob (0 = unlimited) aborts cleanly with zero rows applied when exceeded.
- **MVCC bookkeeping diet** — prefix-bounded version scans, epoch-micros
  version timestamps (permanent fallback deserializer keeps old on-disk data
  readable), O(1) snapshot-cache invalidation, and unchanged-value
  index-maintenance elision on UPDATE (PG-HOT-style).
- **In-transaction read watermark** — reads inside a transaction of tables
  unchanged since the snapshot serve from the normal fast read path instead of
  the snapshot scan (30–150×); fail-closed policy (any version-skipping write
  funnel invalidates back to the snapshot path).
- **Fix (branch isolation, wrong-data class):** ~11 DML sites across both
  execution engines maintained the process-wide value index for branch-routed
  writes — phantom UNIQUE violations on main, and branch DELETEs stripping
  main's index entries for inherited rows. All sites now gate on the same
  predicate that routes branch data.
- **Fix:** SQL/plan/result caches and the row cache survived `USE BRANCH` and
  could serve another branch's data; both are invalidated at branch switch.
- **Fix (planner):** `ORDER BY` over grouped plans uses the select-list
  aggregate rewrite (was fragile alias-position slicing).
- **Fix:** `TRUNCATE` reports no affected-row count (PostgreSQL parity);
  `ALTER TABLE` bumps the schema generation so stale fast-path caches cannot
  leak backfilled values to open snapshot readers.

## [4.1.0] - 2026-07-06

Next performance batch (all gated through regression + scalability suites):

- **COPY → PostgreSQL parity** — the time-travel COPY fast batch now writes one
  durable `vmeta:` range marker per batch instead of a per-row `v:`/`v_idx:`
  version pair. **COPY 100k: ~397 ms → ~160 ms (2.5×), near PostgreSQL parity
  (~115–133 ms).** AS-OF visibility and insert-version materialization are wired
  at every mutation path (fast update/delete, general branch-aware, the txn
  commit-apply, and both TRUNCATE arms); an in-memory interval index is rebuilt
  from `vmeta:` at open (crash-safe) behind a one-atomic fast-out. Kill switch
  `HELIOS_COPY_VRANGE_OFF=1`. (PR #13)
- **Normalizer widening** — `IN` / `BETWEEN` / cast literals now parameterize for
  shared cached plans, with IN-list power-of-two arity padding; `IN` on an
  indexed column gained an index multi-probe path (was a full filter-scan),
  measured **100–161× on the wire**. (PR #12)
- **Fix (embedded):** `$n` placeholders inside a scalar subquery in
  `UPDATE … SET n = (SELECT … WHERE a=$1) …` now bind (previously
  "Parameter $1 not provided"). Wire path was never affected. Reported by a2h. (PR #14)

Also investigated and **stopped with evidence** (no code shipped): columnar OLAP
activation (#3 — shipped kernels measured best 3.5× / median 1.0× vs the
already-fast row store) and aggregate-over-join column pruning (#4 — pruning is
correct but the row-store scan full-decodes the blob, so it's a no-op; the real
lever is projected fast-skip decode in the join-input scan, deferred). See
`docs/plans/NEXT_PERF_BATCH_2026_07.md`.

## [4.0.0] - 2026-07-05

Major release: the **2026-07 performance & stability campaign**. Six milestones,
each shipped through independent regression + scalability gates. The headline is
a reversal of the one workload PostgreSQL used to win — indexed point-reads now
run **1.7×–2.3× faster than PostgreSQL 18.4** at every concurrency (they were
*losing* ~2× before). See
[`docs/benchmarks/heliosdb-nano-vs-postgresql-2026-07-05.md`](docs/benchmarks/heliosdb-nano-vs-postgresql-2026-07-05.md).

Major version because several defaults and behaviors change (see **Changed** /
**Behavior changes**).

### Performance

- **Indexed point-read: reversed to 1.7×–2.3× PostgreSQL** (was PostgreSQL-won
  ~2×; Nano saturated ~48k TPS, now scales to ~172k). Two levers: a
  cache-admission filter that stops unique-literal queries from churning the
  plan/result caches, and **token-level literal normalization** — repeated point
  reads that differ only in their WHERE literals now share ONE cached
  parameterized plan instead of re-parsing and re-planning every statement. A
  differential oracle (raw-SQL execution == normalized+parameterized execution,
  row-for-row) and the pg35 benchmark-of-record (35 categories, 35–0–0 vs
  PostgreSQL) prove correctness. Kill switch: `NANO_DISABLE_QUERY_NORMALIZATION`.
- **COPY bulk-load: 5.4× faster** (100k rows ~2.3 s → ~423 ms), closing the gap
  to PostgreSQL from ~20× to ~3×. COPY now applies the whole load as one atomic
  batch through the fast insert-batch machinery.
- **`nextval`-bound INSERT: ~32×** (~60 → ~2,000 TPS). Default sequences reserve
  a block of 32 per durable fsync (was one fsync per value), matching
  PostgreSQL's `SEQ_LOG_VALS=32` durability granularity.
- **Durable-write throughput +11–63% at 16–32 threads** (group-commit
  accumulation window 200 µs → 1000 µs), with lower p50 commit latency.
- Sharded row cache (16 partitions, lock-free write-stats) removes the
  single-global-lock convoy at the commit-time invalidation fence.

### Fixed

- **`ALTER TABLE … RENAME` server-wedge:** renaming a populated table hung 15+
  minutes (non-cancellable, ~2 WAL-fsyncs/row) and left a torn split-table on
  kill; it was also never WAL-logged, so recovery resurrected renamed-away
  tables. Now one atomic WriteBatch (~1.3 s for 50k rows) with proper WAL
  logging; also fixed a latent double-encryption of moved rows.
- **Pre-auth remote-OOM vector:** a client claiming a ~2 GiB message length
  forced an unbounded/2 GiB allocation before authentication. Frontend messages
  are now capped (64 MiB) and startup packets (1 MiB), validated before
  buffering; malformed Parse/Bind/Execute/CopyData frames return protocol errors
  instead of panicking.
- **HNSW recall bug:** an early-inserted, high-level vector could be
  layer-0-isolated and silently dropped from k-NN results (also the source of a
  release-gate test flake). A brute-force rescue guarantees correct recall on
  small indexes.
- **Recursive-CTE table shadow:** `WITH x AS (SELECT … FROM x)` where a table `x`
  exists now correctly reads the table (PostgreSQL semantics) instead of
  auto-recursing to 0 rows.
- **UUID equality** binary parameters (untyped OID) now use the index probe
  instead of a full scan.
- **WAL replay** now tolerates a torn tail (keeps the valid prefix) instead of
  discarding all recovered entries on one bad record.
- **`SET statement_timeout`** / configured `statement_timeout_ms` is now enforced
  (was accepted but ignored — a runaway query could pin a worker).
- **Recursive CTEs** gained a cumulative-row cap and O(1) fixpoint dedup (was
  O(n²), unbounded memory).
- MySQL listeners now enforce `max_connections` and a per-connection
  prepared-statement cap; accept loops back off on fd exhaustion.

### Changed / Behavior changes

- **COPY is now atomic** (all-or-nothing) rather than committing per 500-row
  chunk, and participates in an enclosing transaction (`BEGIN; COPY; ROLLBACK`
  no longer leaks rows).
- **Default sequences reserve blocks of 32** — a crash/restart may skip forward
  by up to 31 (never backward, never reuse). Use `CACHE 1` for the old
  gapless-per-value behavior.
- A deterministic SELECT warms its plan/result caches on its **second** execution
  (cache-admission filter), not its first.
- `group_commit_window_us` default 200 → 1000 (affects `durable_commit=true`).

### Deferred (documented follow-ups)

`durable_commit` and `version_retention` defaults are unchanged and flagged for a
product decision; per-connection wire `SET statement_timeout`, portal streaming,
and index-def cross-version migration are tracked in
`docs/plans/PERF_STABILITY_2026_07/`.

## [3.60.9] - 2026-06-30

Patch release: three Any2HeliosDB (a2h) Oracle→HeliosDB export-compatibility
fixes — Nano now tolerates three more migrated-DDL/SQL shapes.

### Fixed

- **A trailing comma before the closing `)` of a CREATE TABLE column/constraint
  list is now tolerated** (a2h export #1). Oracle-style exports emit
  `CREATE TABLE t ( …, PRIMARY KEY (id), )`; sqlparser 0.53 (like PostgreSQL)
  rejects the dangling comma. A CREATE-TABLE-scoped, quote-aware pre-parser
  rewrite strips a comma immediately before `)`. Scoped to CREATE TABLE, so
  `INSERT … VALUES (..),(..)`, `NUMERIC(p,0)` scale specs and string literals
  are unaffected.
- **`INTERVAL 'N' YEAR` / `INTERVAL 'N' MONTH` (and the `'N years'` /
  `'N months'` string forms) now lower** instead of erroring "Unsupported
  interval field" (a2h export #2). Nano stores intervals as a single i64
  microsecond count with no calendar component, so YEAR and MONTH are
  **approximated** to 365 and 30 days respectively. Imprecise across leap years
  and variable-length months (`DATE '2020-01-01' + INTERVAL '2' YEAR` lands on
  2021-12-31) but unblocks migrated date arithmetic; DAY/HOUR/MINUTE/… stay
  exact.
- **An Oracle-style self-referencing CTE without the `RECURSIVE` keyword now
  resolves** (a2h export #4). Oracle infers recursion and omits `RECURSIVE`;
  Postgres/sqlparser require it, so `WITH t (…) AS (… FROM t …)` failed with
  "Table 't' does not exist". The planner now detects a CTE that references its
  own name as a table in its body and treats the whole WITH as recursive
  (registering the CTE name into scope before planning its body) — both as a
  bare query and wrapped in CREATE VIEW.

### Note

a2h export deficiency #3 (view dependency ordering) is an export-side concern,
not a Nano fix: PostgreSQL and HeliosDB both require a view's referenced
relations to exist at CREATE time, so the export must emit views in topological
(dependency) order.

## [3.60.8] - 2026-06-30

Patch release: three embedded-engine correctness fixes surfaced by Any2HeliosDB
(a2h) dogfooding Nano as a manifest store and running an Oracle→HeliosDB migrate.

### Fixed

- **UPDATE / DELETE / SELECT on a COMPOSITE PRIMARY KEY no longer silently match
  0 rows when the WHERE constrains only a leading prefix of the key** (BUG F). A
  table with `PRIMARY KEY(a, b)` marks *both* columns `primary_key = true`; the
  single-value PK-index fast paths *and* the executor's `get_row_by_pk` point-
  lookup optimization (`try_extract_pk_value`) treated the first PK column as the
  complete key and probed the grouped composite index with a one-value key, which
  can never match. `DELETE FROM t WHERE a = ?` and `UPDATE t SET … WHERE a = ?`
  reported 0 rows while the rows remained, and a cold fast `SELECT … WHERE a = ?`
  could return `[]`. Five spec/optimization sites now decline a composite PK and
  fall through to the planner's scan + filter, which evaluates the predicate per
  row and matches every prefix row. Single-column-PK fast paths (the hot OLTP
  shape and point-lookup benchmarks) are unaffected. a2h's `reset_run`
  (`DELETE FROM chunks WHERE run_id = ?`) now works.
- **`execute_many` (and multi-row `VALUES` INSERT / COPY) no longer falsely
  rejects composite-DISTINCT keys as a UNIQUE violation** (BUG G). The intra-
  batch duplicate check derived its key specs from per-column `primary_key` /
  `unique` flags, fragmenting a composite `PRIMARY KEY(a, b)` into two single-
  column specs and rejecting e.g. `(r1,c0),(r1,c1),(r2,c0)` because rows share a
  column value. It now sources the specs from the grouped PK/UNIQUE ART indexes
  (the same authoritative source the single-row check uses), so distinct
  composite keys all insert and a genuine duplicate composite key is still
  rejected without leaving partial rows.
- **`<col> IS [NOT] JSON` (SQL:2016 / Oracle predicate) now parses** (BUG H).
  sqlparser 0.53 has no `IS JSON` support, so an Oracle→HeliosDB migrate emitting
  `CHECK (mfa IS JSON)` failed at parse time. A quote-aware pre-parser rewrite
  lowers `<col> IS JSON` → `json_valid(col)` and `<col> IS NOT JSON` →
  `(NOT json_valid(col))`. The new NULL-propagating `json_valid()` function
  returns NULL for a NULL input, so inside a CHECK (enforced per-row) a NULL value
  is treated as satisfied — exactly as real `IS JSON` behaves — and a migrate
  never spuriously rejects a NULL row.

## [3.60.7] - 2026-06-28

Patch release: two concurrency/availability fixes found by the Any2HeliosDB
Pagila→Nano work. See `docs/NANO_CONCURRENCY_LOCKING.md`.

### Fixed

- **A single same-row write conflict no longer stalls the whole server for 60s**
  (BUG A). The pessimistic row-lock acquire is a synchronous spin that was
  bounded by a hard-coded 60-second timeout; while a second writer waited on a
  contended row, unrelated statements and even new-connection startup stalled,
  and — because the lock holder's own COMMIT cannot make progress until the
  waiter gives up — the wait could only ever end in a timeout (waiting is futile
  for a write-write conflict). `LockManager::with_default_timeout()` now honors
  `NANO_LOCK_TIMEOUT_MS` and defaults to **1000 ms** (was 60 000), so a conflict
  fails fast with a retriable serialization/lock-timeout error. Non-conflicting
  concurrent writes (different rows) were never affected. This is a mitigation;
  the redundant pessimistic lock should be dropped in favor of the existing
  optimistic first-committer-wins registry (documented as Option 2).

- **`DROP TABLE` of a populated table was O(rows) `fdatasync` calls** (BUG B).
  `catalog.drop_table` deleted data rows one at a time, and each delete appended
  a WAL entry with a synchronous `fdatasync` — so a 200-row table took ~8s and a
  Pagila-sized table appeared to hang and monopolized the WAL writer (stalling
  other sessions, which read as "DROP wedges the whole server"). The drop is
  already WAL-logged as a single DDL op (replayed on recovery/replication), so
  the per-row WAL entries were redundant. Data rows are now removed in one
  batched RocksDB write — O(1) fsyncs. Regression: `tests/b_drop_table_batched.rs`.
  (Note: Nano still permits dropping an FK-referenced parent table — a
  deliberate divergence from PostgreSQL that Any2HeliosDB's `drop_existing`
  relies on; see the doc.)

## [3.60.6] - 2026-06-28

Patch release: two silent data-correctness fixes found by the Any2HeliosDB
Oracle/PostgreSQL→Nano CDC build.

### Fixed

- **DELETE/UPDATE by a `DECIMAL`/`NUMERIC` primary key silently matched 0 rows**
  (BUG D). `DELETE FROM t WHERE dec_pk = 6` (and the equivalent `UPDATE`) removed
  nothing while the identical `SELECT` returned the row; integer PKs were
  unaffected. The fast-DML PK path (`fast_parse_one_value`) parsed a numeric
  literal for a `NUMERIC` column as `Int8`/`Float8`, whose ART-index key
  encoding (sign-flipped 8-byte int) never matched the stored `Numeric("6")` key
  (the bytes of the decimal string), so the point lookup missed every time and
  the statement reported 0 affected rows. The parser now yields `Value::Numeric`
  for `NUMERIC` columns; the slow `get_row_by_pk` path additionally coerces an
  integer literal to the column's numeric type (`coerce_pk_value`). Impact:
  Oracle `NUMBER(p,0)` PKs map to `DECIMAL(p,0)`, so CDC delete-reconcile (and
  any keyed DELETE/UPDATE) silently no-oped on those tables — a data-drift bug.
  Regression: `tests/d_decimal_pk_dml.rs`, `coerce_pk_value_int_to_numeric`.

- **`BYTEA` corruption via Python/psycopg2 drivers** (BUG E). Nano did not
  advertise `standard_conforming_strings` in its startup `ParameterStatus`, so
  psycopg2 (and other drivers) saw it as unset, assumed the legacy off behaviour,
  and **doubled every backslash** in bytea/text literals (`'\x00..'::bytea` →
  `'\\x00..'::bytea`). Nano's (correctly conforming) lexer then decoded the
  doubled form via bytea *escape* format into the wrong bytes — silently
  corrupting `BLOB`/`RAW` round-trips (Oracle blobs with embedded NULs were the
  visible symptom). Nano now advertises `standard_conforming_strings=on` at
  connect, so drivers emit single-backslash literals that decode correctly
  (verified end-to-end with `psycopg2.Binary`). Additionally, a text-format
  `bytea` bind parameter (OID 17) is now hex-decoded to raw bytes instead of
  falling through to a string. **The bytea result-row encoder also now emits
  the `\x<hex>` text format instead of the raw bytes** — raw bytes made
  libpq/psycopg2 un-escape the field and drop any `0x5C` (backslash) byte, so a
  blob containing a backslash lost it on read-back (storage was always intact).
  Regressions: `decode_text_bytea_param_preserves_embedded_nul`,
  `bytea_text_output_is_hex_not_raw_bytes`.

## [3.60.5] - 2026-06-28

Patch release: a `timestamptz`→`TIMESTAMP` cast-leniency fix, found by the
Any2HeliosDB PostgreSQL→Nano CDC work.

### Fixed

- **String→`TIMESTAMP` cast now accepts a trailing timezone offset.** Nano
  downgrades `TIMESTAMP WITH TIME ZONE` to a plain `TIMESTAMP`, but the two write
  paths disagreed: bulk `COPY` of a Postgres `timestamptz` literal like
  `2026-06-28 05:52:42.692688+00` was tolerated while the same value via
  `INSERT`/`INSERT … ON CONFLICT` (and `::timestamp` / `::timestamptz`) failed
  with `Cannot cast '…+00' to TIMESTAMP: trailing input`. So a row could load via
  `migrate` (COPY) yet the identical value fail via CDC apply (literal upsert).
  The cast now parses Postgres' space-separated offset form (`%#z`, with or
  without fractional seconds) in addition to RFC3339, **accepts the zone and
  drops it, keeping the written wall-clock** (matching Postgres `::timestamp`).
  All offset-bearing forms now drop the zone *uniformly* — previously the RFC3339
  branch UTC-converted, so `+05:30` shifted while `-08` did not. Offset-less
  values are unaffected. Regression test:
  [`test_timestamptz_offset_cast_drops_zone`](src/sql/evaluator.rs). Found by the
  Any2HeliosDB CDC build (a2h has a source-side workaround; this fixes the
  COPY-vs-cast inconsistency itself).

## [3.60.4] - 2026-06-26

Patch release: fixes a dropped `WHERE` filter on `information_schema.columns`
over the wire, found by the Any2HeliosDB v1.0.0 re-validation on v3.60.3.

### Fixed

- **`information_schema.columns` `WHERE table_name=…`/`column_name=…` filters
  written without spaces around `=` are now honored.** The wire catalog handler
  extracted the filter with a hard-coded spaced pattern (`"table_name = '"`), so
  the no-space form `table_name='x'` that psycopg / ORMs actually emit matched
  nothing — the filter was silently dropped and the handler returned *every*
  table's columns. A client running
  `SELECT column_default FROM information_schema.columns WHERE table_name='t' AND
  column_name='id'` then `fetchone()` read back the first table's first defaulted
  column — e.g. a different table's `nextval('…_seq')` default (the a2h v3.60.3
  report: `harden_t.id` read back `actor`'s sequence). The extractor is now
  whitespace-tolerant (`col='x'`, `col = 'x'`, `col= 'x'`, `c.table_name='x'`)
  with an identifier-boundary guard, and the handler now also applies a
  `column_name='…'` equality filter so such a query returns exactly the requested
  column. **The stored defaults were always correct** — this was a
  catalog-readback filter bug only (functional `DEFAULT nextval(...)` was
  unaffected). Regression tests in
  [`src/protocol/postgres/catalog.rs`](src/protocol/postgres/catalog.rs)
  (`test_extract_eq_filter`, `test_information_schema_columns_filter_distinguishes_tables`).

## [3.60.3] - 2026-06-26

Patch release: a **`ROLLBACK TO SAVEPOINT` correctness fix**. A row written
after a savepoint left a ghost secondary/PK-index entry that `ROLLBACK TO
SAVEPOINT` failed to remove, so it survived a subsequent `COMMIT`. Found while
root-causing the one category the `pg35` benchmark classified as a PostgreSQL
win (*Prepared stmts*) — the cause turned out to be this real bug, not a
measurement artifact.

### Fixed

- **`ROLLBACK TO SAVEPOINT` now reverts eager index maintenance.** Secondary-
  and primary-key index updates are applied eagerly at statement time and undone
  via a per-transaction undo log that *full* `ROLLBACK` replays. `ROLLBACK TO
  SAVEPOINT` reverted the staged write set (row data) but **not** that undo log,
  so an `INSERT`/`UPDATE`/`DELETE` made after a savepoint left the in-memory
  indexes inconsistent with the rolled-back data: a post-savepoint `INSERT`
  persisted a ghost PK-index entry after `ROLLBACK TO SAVEPOINT` + `COMMIT`, and
  the next insert of that key then failed with a spurious duplicate-key error.
  Savepoints now snapshot the undo-log position and replay exactly the index ops
  staged after the savepoint. Covers all three undo kinds (insert/update/delete),
  nested savepoints, and per-session transactions. Regression tests:
  [`tests/savepoint_rollback_regression_tests.rs`](tests/savepoint_rollback_regression_tests.rs).

### Benchmarks

- **`pg35` *Prepared stmts* flips from a classified PostgreSQL win to a decisive
  Nano win** (~2.7µs vs PostgreSQL's ~670µs, **≈250× faster**). The benchmark's
  *Transaction ctl* category exercises `BEGIN / SAVEPOINT / INSERT / ROLLBACK TO
  SAVEPOINT / COMMIT`; under the bug the post-savepoint insert's ghost index
  entry made every later iteration's insert fail, which left the embedded
  connection wedged inside an open transaction for the remainder of the run. An
  open transaction disables the ART point-lookup fast path, so *every* later read
  — including the *Prepared stmts* `EXECUTE` — fell back to a slow scan
  (~650µs/query instead of <1µs). With the savepoint fix the connection is never
  wedged and the prepared path measures at its true cost. The only remaining
  non-Nano categories are the near-parity joins (INNER / 4-table), which hover at
  ~1.0× and remain shared-host-noise-dominated. See
  [`docs/benchmarks/PG35_BENCHMARK.md`](docs/benchmarks/PG35_BENCHMARK.md).

## [3.60.2] - 2026-06-26

Patch release: low-risk, plan-identical allocation and planning-cost reductions
from a pg35-targeted profiling pass. **No behavior or query-plan changes**, and
the pg35 scoreboard is unchanged — these trim constant-factor cost and variance,
not the structural gaps in the two near-parity categories (Prepared stmts,
4-table JOIN), which need deeper work and a dedicated benchmarking host to move.

### Performance

- **Trace-control statement gate.** A cheap ASCII first-byte check skips the
  uppercase allocation for any statement that cannot be a `SET` / `SHOW` /
  `RESET` trace control — removing one allocation from every other statement on
  the simple-Query path (and several per prepared-statement iteration).
- **Allocation-free fast-prepare header scan**, and **cold-path optimizer
  reuse**: the stateless rewrite-rule set + empty statistics catalog are built
  once and shared via `OnceLock` instead of per query, and the plan cache shares
  an `Arc` on the cold-miss path. Produced plans and results are byte-identical.

## [3.60.1] - 2026-06-26

Patch release: catalog readback of column `DEFAULT` expressions, found by the
Any2HeliosDB Pagila PostgreSQL→Nano migration (the v3.60.0 sequences otherwise
passed end-to-end: tables + data + FKs + indexes + sequences + views).

### Fixed

- **Column `DEFAULT` expressions now read back as SQL text.** Defaults are
  stored as a serialized `LogicalExpr` (for evaluation); introspection now
  renders them back to SQL for pg_dump / ORM round-trips:
  - `information_schema.columns.column_default` returns the real default
    (e.g. `nextval('actor_actor_id_seq')`, `5`, `'hi'`). The PostgreSQL-wire
    `information_schema.columns` view was also missing the `column_default`
    column entirely (so the projection mis-resolved to the table name) — it is
    now present.
  - `pg_attrdef` emits a row for every column with a default — both `IDENTITY`
    columns and explicit `DEFAULT` columns (previously only `IDENTITY`), so
    `pg_get_expr(adbin, adrelid)` returns the rendered expression instead of
    `NULL`.

  The default's *evaluation* was always correct (an INSERT auto-increments); only
  the introspected text was wrong. Functional migration was never blocked.

## [3.60.0] - 2026-06-26

Minor release: durable + scalable **sequences** (introspection catalogs, ALTER
SEQUENCE, owned SERIAL/IDENTITY, cached-block `nextval`), connection-pool /
proxy wire capabilities, an index-durability hardening pass, and join/scan
performance polish. All changes are additive, opt-in, or correctness fixes; the
default single-statement OLTP path and the PostgreSQL-comparison benchmark suite
are unchanged.

### Added

**Durable + scalable sequences.** `CREATE SEQUENCE` / `nextval` / `currval` /
`setval` are now backed by a persistent catalog instead of a process-global
in-memory counter, and the full option set is honored:

- **Durability.** A sequence's definition and counter survive a restart. A
  cached-block `nextval` reserves `CACHE` values per single durable fsync and
  serves the rest lock-free; only the block high-water mark is persisted, so a
  crash leaks the unused tail as a gap (exactly like PostgreSQL/Oracle — SQL
  sequences are explicitly not gapless). The high-water is fsynced **before**
  any value in the block is served, so a crash never re-issues a value — no
  duplicates, for any cache size, ascending or descending.
- **Full semantics.** `START` / `INCREMENT` / `MINVALUE` / `MAXVALUE` / `CACHE`
  / `CYCLE` are all enforced on an `int8` domain (previously `MINVALUE` /
  `MAXVALUE` / `CACHE` / `CYCLE` parsed but were dropped). `CYCLE` wraps at the
  bound; `NO CYCLE` raises PostgreSQL's "reached maximum/minimum value" error on
  overflow (via `checked_add`, never a panic).
- **`ALTER SEQUENCE`** is implemented (previously a parse error): `RESTART
  [WITH n]`, `INCREMENT BY`, `MINVALUE` / `MAXVALUE`, `CACHE`, `[NO] CYCLE`,
  `AS <int type>`, and `OWNED BY t.c | NONE`, in any clause order, with
  `IF EXISTS`. A leading `SET` before a clause is tolerated for migration
  tooling.
- **Introspection.** `pg_sequences` and `information_schema.sequences` now list
  real `CREATE SEQUENCE` objects with their live metadata (they were empty,
  which broke sequence discovery for migration tools and ORMs); `pg_class`
  reports `relkind = 'S'` for sequences; and `pg_get_serial_sequence(table,col)`
  resolves a `SERIAL` / `IDENTITY` column's sequence name. `DEFAULT
  nextval('seq'::regclass)` column defaults read and evaluate correctly.
- **`SERIAL` / `IDENTITY`** columns are discoverable as owned sequences while
  still incrementing via the durable per-table row-id counter (the INSERT hot
  path is unchanged).

- **`DISCARD ALL`** (and `DISCARD PLANS | SEQUENCES | TEMP`) resets session state
  — open transaction, prepared statements + portals, and session GUCs — without
  a reconnect, so a connection pool can safely hand a physical connection to a
  different client. Committed data is untouched.
- **`SET helios.fast_autocommit = on|off`** (default `off`): a per-session GUC
  selecting non-blocking autocommit (commits visible immediately, durable at the
  next group flush). An explicit `synchronous_commit` override still wins.
  `SHOW` / `RESET` and the extended-protocol SET path are supported.
- **`helios.*` capability advertising**: the server emits a `ParameterStatus`
  for each opt-in capability (`helios.copy`, `helios.pipeline`,
  `helios.plan_cache`, `helios.binary_results`, `helios.reset_session`,
  `helios.fast_autocommit`) at startup, and re-emits one (GUC_REPORT) when a
  `helios.*` GUC changes — so a capability-probing client (HeliosProxy) enables
  each feature only when the connected server advertises it.

### Fixed

- **Index-definition persistence is resilient to a single bad record.** The
  startup index rebuild no longer aborts wholesale when one persisted index
  record is undecodable — it skips that record (with a warning) and rebuilds the
  rest, instead of silently leaving the whole database un-indexed. Persisted
  records now carry a format-version tag so a future format change is detected
  and skipped/migrated rather than failing every index. A secondary index that
  fails to re-register on open is surfaced at `warn` level instead of being
  swallowed at `debug`. (Hardens the cross-version-upgrade path reported from
  ada-core live ops.)

### Performance

- **Index-nested-loop join** no longer deep-copies each right row it fetches: the
  inner fetch now hands out a shared (`Arc`) row, removing one `Vec<Value>` copy
  per matched row on the join hot path. The point-lookup path is byte-identical
  (it still returns an owned tuple), so the change is confined to the join inner
  loop.
- Removed a near-duplicate integer-filter scan method; the single-predicate path
  now routes through the multi-predicate one (maintainability; functionally
  identical).

### Verified (no code change required)

- **Pipelined extended-protocol execution** (N `Bind`/`Execute` before one
  `Sync`) already emits exactly one `ReadyForQuery` per `Sync` — never
  per-`Execute`; a wire conformance test now locks that contract.
- The **columnar analytical scan path** (columnar scan operator, zone-map
  predicate pushdown, kernelized aggregates, `O(batches)` `COUNT(*)`) is exercised
  by the columnar-vs-row differential suite.

## [3.58.5] - 2026-06-24

Patch release: a correctness fix for foreign keys added to already-populated
tables (the bulk-migration order), found via the Any2HeliosDB Pagila run.

### Fixed

- **`ALTER TABLE … ADD FOREIGN KEY` on a table that already holds rows** now
  backfills the foreign key's lookup index from the existing rows. The FK
  auto-creates an ART index on the FK column(s), but it was registered empty
  and never populated, so the planner answered `WHERE fk_col = …` (and
  FK-column joins) from an empty index and **silently returned zero rows** even
  though the data was present. Most visible on composite-PK tables whose FK
  references a non-leading PK column (Pagila `film_category` / `film_actor`),
  where multi-table views (`film_list`) came back empty. A full scan
  (`WHERE fk_col + 0 = …`) or rebuilding the index already returned the correct
  rows; now the index itself is correct from the moment the FK is added.

## [3.58.4] - 2026-06-24

Patch release: two more heterogeneous-migration compatibility fixes from the
Any2HeliosDB validation pass (PostgreSQL/Pagila views and the chunked loader's
FK handling).

### Fixed

- **Parenthesized / nested joins** in `SELECT` and `CREATE VIEW` —
  `… FROM ((a JOIN b ON …) JOIN c ON …)` now plans instead of erroring
  "Unsupported table expression: NestedJoin". Migration tools emit left-deep
  nested joins for multi-table views (e.g. Pagila's `customer_list` /
  `staff_list`), so those views now migrate.
- **`ALTER TABLE … DROP CONSTRAINT [IF EXISTS] name [CASCADE]`** is implemented
  (it previously errored "Unsupported ALTER TABLE operation: DropConstraint").
  Drops the named `FOREIGN KEY` / `UNIQUE` / `CHECK` constraint; `IF EXISTS`
  makes a missing constraint a no-op. The resumable loader drops FKs before its
  range-delete + reload pass, so this removes a spurious per-table warning.
- **`GROUP_CONCAT(value)`** (single argument) now defaults the separator to `,`,
  matching MySQL and Pagila's custom `group_concat` aggregate. It previously
  required two arguments (the `STRING_AGG` rule), so views aggregating with the
  1-arg form (Pagila's `film_list` / `nicer_but_slower_film_list`) failed to
  create. `STRING_AGG` still requires an explicit delimiter (PostgreSQL).

## [3.58.3] - 2026-06-23

Patch release: PostgreSQL / heterogeneous-migration compatibility fixes surfaced
by validating Oracle, MySQL, and PostgreSQL (Pagila) → Nano migrations and a CDC
extract→replicat round-trip through Any2HeliosDB, plus a disposable-app
(sakila) hardening pass. All changes are additive or correctness fixes; the
default OLTP path and the PostgreSQL-comparison benchmark suite are unchanged.

### Fixed

- **`NUMERIC` / `DECIMAL` wire type OID**: result columns now advertise the real
  `numeric` OID (1700) instead of 705 (`unknown`). Clients (psycopg, JDBC, …)
  were receiving every numeric column as an untyped string and skipping decimal
  parsing, which broke value-fidelity checks in migration/validation tooling
  (e.g. `NUMBER(10,2)` 98000.0 comparing unequal to a normalized source value).
  `char`/`timestamptz`/`interval` were also mapped off 705 to their canonical
  OIDs.
- **`CHAR(n)` / `CHARACTER(n)` columns**: accepted in `CREATE TABLE` (previously
  "Data type not yet supported: Char(..)"), and values now coerce into them —
  loading into a `CHAR(n)` column failed with "CAST to Char(n) not yet
  implemented". Values are blank-padded to the declared length per PostgreSQL
  `bpchar` semantics. `CHARACTER VARYING(n)` / `NVARCHAR(n)` map to `VARCHAR`,
  and the CLOB forms to `TEXT`. (Pagila `language.name CHARACTER(20)`.)
- **C-style escaped string literals `E'…'`** (and unicode `U&'…'`) are now
  accepted as values (previously "Value type not yet supported:
  EscapedStringLiteral"). psycopg renders `bytea` parameters as escaped
  literals, so CDC replicat's `INSERT … ON CONFLICT … DO UPDATE` upsert of a
  binary column was blocked.
- **`setval(seq, value, is_called)`**: the three-argument form is honored — with
  `is_called = false` the next `nextval` returns exactly `value` (it previously
  ignored the flag and returned `value + increment`). pg_dump emits this form.

## [3.58.2] - 2026-06-23

Patch release: a single PostgreSQL-compatibility fix for quoted identifiers in
`ON CONFLICT … DO UPDATE`.

### Fixed

- **`ON CONFLICT … DO UPDATE SET "col" = EXCLUDED."col"`** now resolves when the
  SET target is a double-quoted identifier. The target column name was taken via
  `to_string()`, which re-emitted the quote characters, so the schema lookup
  failed with `column '"col"' not found`. Clients that always quote identifiers
  (e.g. psycopg's `sql.Identifier`) — and therefore idempotent-upsert / CDC
  workloads built on them — were blocked. Fixed for both `ON CONFLICT DO UPDATE`
  and MySQL `ON DUPLICATE KEY UPDATE`.

## [3.58.1] - 2026-06-18

Patch release: PostgreSQL-compatibility fixes from a 13-item compatibility
report against 3.58.0. All changes are additive or correctness fixes; the
default OLTP path and the PostgreSQL-comparison benchmark suite are unchanged
(Nano still wins 32–33/35 with no envelope erosion).

### Fixed

- **Multi-object `DROP`**: `DROP TABLE a, b CASCADE` (and the view/type forms)
  now drop every named object instead of erroring "Multiple drops not
  supported".
- **`CREATE SEQUENCE` option order**: clauses are accepted in any order
  (`START 100 INCREMENT 10` previously failed because the parser required
  `INCREMENT` before `START`), and `START WITH` / `INCREMENT BY` are now honored
  by `nextval` (defaults remain 1, 2, 3 …).
- **CTE / top-level `VALUES`**: `WITH t (a, b) AS (VALUES (1,'x'),(2,'y')) …`
  now plans (previously "Unsupported set expression"). Bare top-level `VALUES`
  used as a statement is still best addressed via a wrapping `SELECT`.
- **Trigger functions**: `CREATE FUNCTION … RETURNS TRIGGER` is accepted, and
  `BEFORE INSERT … FOR EACH ROW EXECUTE FUNCTION f()` now runs the common
  `NEW.<col> = <expr>; RETURN NEW|NULL` pattern — including expressions that
  reference `NEW.`/`OLD.` columns — to rewrite or skip the row before it is
  written.
- **CHECK-violation message**: now PG-style
  (`new row violates CHECK constraint '<name>' on table '<table>'`) instead of
  dumping the constraint's internal serialized expression.

## [3.58.0] - 2026-06-15

Minor release: PostgreSQL-wire `COPY`, an opt-in `fast_ingest` profile, exposed
RocksDB write-path tunables, and a batched code-graph embedding path. Everything
here is additive or opt-in — the default OLTP path and the PostgreSQL-comparison
benchmark suite are byte-unchanged. This is a feature release, not an ingest
performance release; see `docs/PERFORMANCE.md` for honest strengths and limits.

### Added

- **`COPY` over the PostgreSQL wire**: `COPY … FROM STDIN` and `COPY … TO STDOUT`
  in both text and CSV formats — compatible with `psql \copy` and PG→Nano bulk
  migration. Binary format (`WITH (FORMAT binary)`) is not yet supported and
  returns a clear `0A000` error.
- **`fast_ingest` profile** (`ProfileConfig::FastIngest`): an opt-in bundle of
  regenerable bulk-load settings (async WAL, time-travel off, Lz4 compression,
  larger block cache) plus a code-index override bridge
  (`ProfileConfig::code_index_overrides()`).
- **RocksDB write-path tunables** surfaced as `StorageConfig` fields
  (`rocksdb_write_buffer_size`, `rocksdb_max_write_buffer_number`,
  `rocksdb_max_background_jobs`, `rocksdb_bytes_per_sync`, and related); each
  defaults to the previous built-in value, so existing configs are unaffected.
- **`Embedder::embed_batch`**: a batched in-process embedding path for the
  code-graph `code-embed` flow, replacing the per-symbol serial loop with
  internally chunked batches that bound peak memory.

### Changed

- **Opt-in bulk-load fast paths** (active only under `SET bulk_load_mode = true`):
  the bulk-insert path skips the per-bulk plan-cache clear and uses an in-memory
  row-id counter persisted once at batch end. Default behavior and the standard
  OLTP path are unchanged.

### Fixed

- The `rocksdb` dependency now links `lz4`, so the `fast_ingest` profile's
  `compression = Lz4` opens disk-backed databases cleanly (previously failed at
  runtime with "Compression type LZ4 is not linked with the binary").
- `embed_batch` bounds peak memory via internal 2048-item chunking instead of
  materializing an entire corpus of embeddings at once.
- Indexed nested-loop join correctness: added type-equivalence and
  branch/transaction guards so the fast INLJ path is not taken when the join
  key types differ or when an active branch/transaction requires slow-path reads.

## [3.57.0] - 2026-06-13

Minor release: typed batches, commit-pipeline hardening, MVCC version GC,
durable ART/HNSW index snapshots, ordered index range scans, COUNT/point-lookup
fast paths, and indexed nested-loop join correctness guards.

### Added - R3.4 typed batches

- Typed row batches and columnar sidecars reduce decode overhead on scan-heavy
  paths, with the post-merge gate showing 2-3x scan speedups on targeted
  analytical shapes.
- Kill-switch coverage remains available for typed batch writers, columnar
  pushdown, zone maps, and parallel aggregation so regressions can be isolated
  without removing the feature work.

### Changed - R1.3-p2 commit pipeline

- Group-commit plumbing and a lock-free commit barrier reduce watermark-ledger
  contention while preserving transaction ordering and conflict validation.
- The contended conflict bench passed twice with `lost_updates=0`.

### Added - R4.3 MVCC version GC

- Version-history garbage collection reclaims obsolete row versions while
  preserving snapshot and `AS OF` semantics.

### Added - R4.2/R4.4 durable and range indexes

- ART and HNSW indexes now survive clean restarts through durable index
  snapshots instead of requiring rebuilds.
- Ordered ART range scans support multi-selectivity index probes and top-k
  planning paths.

### Changed - query fast paths

- COUNT and point-lookup fast paths avoid unnecessary cache fills and keep the
  hot read path allocation-light while preserving transaction and materialized
  view fallback semantics.
- Indexed nested-loop joins are enabled for selective indexed equi-joins, with
  correctness guards for branch visibility, transaction-staged writes, and
  type-equivalent join keys. Cross-type joins fall back to the existing
  coercing hash/nested-loop path instead of probing incompatible ART key bytes.
- INLJ materialized output now stamps aliased right-side schemas the same way
  normal scans do, preserving alias-qualified predicates such as
  `LEFT JOIN ... WHERE p.id IS NULL`.

### Validation

- Post-merge gate battery passed: targeted conflict/session/transaction/CRUD
  suites, `cargo test --lib` at 1896/1896, and two contended conflict runs with
  `lost_updates=0`.
- Final release validation passed with lib 1896/0, cross-type INLJ smoke
  matching default-INLJ and `HELIOS_INLJ_OFF=1` row counts, v3.37 A/B accepted
  by the user, and PG35 showing zero PostgreSQL wins across two rounds.

## [3.50.0] - 2026-06-11

Minor release: filtered vector search, Windows compilation, and the
agent-native bundle (R5.V remainder, D6, Windows port).

### Fixed — Vector search

- Indexed kNN with a LIMIT larger than the HNSW search beam could silently
  return fewer rows than available (LIMIT 100 returning 48 with 5,000 live
  vectors); saturated searches now fall back to the exact path.
- `CREATE INDEX ... WITH (m = .., ef_construction = ..)` options were
  parsed and silently ignored; they now reach the index (with `[vector]`
  config defaults) and survive restarts.

### Added — Filtered vector search (R5.V4)

- kNN with simple WHERE predicates (column-vs-constant comparisons, AND
  combinations, parameters) stays on the HNSW fast path via post-filtered
  over-fetch with match-rate-adaptive escalation: 18-102x on selective
  filtered searches. Exactness is guaranteed — any round that cannot
  prove a strict candidate superset hands the query to the exact scan, so
  low-selectivity and fewer-than-k-match filters are always correct.
  Exact record-search distances now use the SIMD kernels.

### Added — Windows (first compile ever)

- All unix-only code paths (unix sockets, daemonization, file permissions)
  are cfg-gated with clear runtime errors on other platforms; the crate
  passes a full windows-gnu cross-check, and the windows-msvc release
  binary is no longer marked experimental — this release's tag is its
  first real CI proof.

### Added — Agent-native bundle (D6)

- `profile = "agent"` configuration bundle; `docs/llms.txt` (single-file
  agent-ingestible reference generated from the 19 skills, with verified
  SQL dialect and vector-operator documentation); MCP documented as the
  canonical agent connection path; database branches repositioned as
  fork-test-discard agent sandboxes with an honest warning on MERGE
  reliability (fix tracked).

## [3.49.0] - 2026-06-11

Minor release: public reproducible benchmarks with a CI performance gate
(D5), the wire-protocol track (R5.W), and a durability-contract fix the
new benchmarks caught.

### Fixed — Durability

- `storage.durable_commit = true` now covers AUTOCOMMIT statements: each
  fast-path statement ends with one WAL fsync barrier. Previously only
  explicit transaction commits were power-loss durable — found by the new
  durability gauntlet showing identical throughput with the flag on/off.
  Default configuration is unchanged (zero overhead with the flag off).

### Added — MySQL prepared statements (R5.W4)

- COM_STMT_EXECUTE decodes binary parameters (full type table: ints,
  floats, decimal, strings/blobs, date/datetime/timestamp/time, JSON,
  BIT, NULL bitmap) and returns binary result rows, as the MySQL protocol
  requires after a prepared execute — previously bound parameters were
  silently DISCARDED and raw SQL replayed. Parameter counting is now
  quote-aware ('?' inside string literals no longer miscounts).
  This unblocks sysbench's default prepared-statement mode and
  libmysqlclient-family drivers.

### Changed — PostgreSQL wire performance (R5.W1, R5.W2)

- Extended-protocol results use the direct row encoder (text formats):
  1.65x on wide result sets; byte-identical output pinned by wire tests.
- Prepared statements pin their plan at first Execute and cache the
  catalog-dispatch decision at Parse (epoch-validated against DDL):
  10-20% on prepared point reads.
- The legacy network stack (accepts any password; drops DML parameters)
  is no longer compiled by default (`legacy-network` feature).

### Added — Public benchmarks & CI gate (D5)

- `benches/public/`: runnable, stamped benchmark scripts (SQLite mirror
  at two scales, durability gauntlet with honest tier labels, concurrency
  suite) and `docs/benchmarks/` with measured results. Headline:
  large-N analytics flipped — GROUP BY 16.1x and aggregates 3.78x FASTER
  than SQLite at 200k rows (both were losses before v3.46); top-N, join,
  and filter-scan losses documented with diagnoses.
- CI performance gate (perf-gate.yml): mem suite + the in-transaction FK
  bulk-insert shape (the v3.28.0 338x regression class), failing PRs at
  >2.5x below baseline.
- Optional p50/p95/p99 in the TPS harness (HELIOS_TPS_PERCENTILES=1).

## [3.48.0] - 2026-06-11

Minor release: STORAGE COLUMNAR becomes production-adoptable (R3.3) and
executor hot-path hygiene lands with two ORDER BY correctness fixes (R3.5).

### Fixed — Query correctness (R3.5)

- Alias-qualified ORDER BY keys on self-joins (`ORDER BY e.id`) could be
  placed where they cannot resolve, silently returning UNSORTED rows; the
  sort key placement now uses the runtime-stamped schema.
- `GROUP BY expr ... ORDER BY <same expr>` left the sort key unresolvable
  (same silent-no-sort outcome); whole-expression matching fixed.
- Sort-key evaluation errors now surface as query errors instead of being
  silently skipped (the mechanism that exposed both bugs above). Queries
  with genuinely invalid sort keys now error rather than returning
  unsorted rows.

### Changed — Columnar storage (R3.3)

- Multi-row writes group columnar values per batch: ONE read-modify-write
  (and one zone-stats recompute) per touched batch per statement instead
  of one whole-batch rewrite per value. Bulk-loading 200k rows into a
  columnar table went from 12.9s to 0.77s (16.8x) — parity with the
  row-store equivalent. The bulk fast-insert path now accepts columnar
  schemas.
- Per-batch presence bitmaps (`colp:` sidecar, transactional, lazily
  backfilled, branch-aware fallback) replace the full row-keyspace
  liveness walk in every columnar scan/aggregate path, including the
  parallel ones; COUNT(*) sums cached live counts. Walk-bound query
  shapes gain 1.1-1.6x; `HELIOS_COLP_OFF=1` restores the old path.
- Also fixes a pre-existing race where concurrent single-value columnar
  stores could lose writes (batch load moved under the stats lock).

### Changed — Executor (R3.5)

- ORDER BY computes sort keys once per row (decorate-sort-undecorate):
  4.6x on expression sorts. Non-equi/nested-loop joins evaluate the ON
  condition without materializing candidate tuples: 3.9-4.3x. Column
  references bind to positions at operator construction (up to 14% on
  sort/filter-heavy shapes); scalar function dispatch stops allocating
  per row; CTE results are shared by reference instead of deep-cloned
  per consumer.

## [3.47.0] - 2026-06-11

Minor release: reads inside transactions stop falling off a cliff (R2.3),
and zone-map pruning goes live for columnar scans (R3.1).

### Changed — In-transaction reads (R2.3)

- Index point lookups, COUNT fast paths, kNN, and aggregate/filter
  pushdowns now stay enabled inside READ COMMITTED transactions for
  tables the transaction has not written — previously ANY open
  transaction (the default for psycopg2, JDBC, npgsql sessions) degraded
  every SELECT to a full scan. Measured: in-transaction point lookups on
  a 100k-row table went from 658ms to 65µs (~10,000x). Safety: READ
  COMMITTED refreshes its snapshot per statement and the v3.39 barrier
  guarantees applied state; REPEATABLE READ/SERIALIZABLE and tables with
  staged writes keep the snapshot-merging slow path (read-your-writes
  unchanged, pinned by tests).
- HAVING no longer disables aggregate pushdown — it runs as a post-filter
  over the aggregate output with identical semantics.

### Changed — Columnar pruning (R3.1)

- Per-batch min/max/null statistics (`colz:` sidecar, written atomically
  with each batch; lazily backfilled for existing data) let columnar
  scans and aggregates skip batches that cannot match a pushed predicate
  — skipping fetch I/O, not just decode. Measured on 500k clustered
  rows: 2%-selective filtered aggregates 60.6ms → 2.15ms (28x); point
  equality 105x; non-matching ranges 112x; full-selectivity queries
  unchanged. Gains require physically clustered data; unclustered
  columns see no change. Disclosed cost: columnar-heavy bulk inserts pay
  ~19% for stats maintenance (the dominant write cost there remains the
  pre-existing whole-batch rewrite, tracked as R3.3).
- `HELIOS_ZONE_MAP_OFF=1` restores the previous read path.

## [3.46.0] - 2026-06-11

Minor release: multicore reads and parallel analytics — the two largest
performance items of the roadmap's concurrency and OLAP tiers (R2.1, R3.2).

### Changed — Multicore reads (R2.1)

- The per-statement query-entry caches (plan, parse, result, and all
  fast-path spec caches — ten in total) moved from single global mutexes to
  16-way sharded LRU caches, the global-transaction check became a
  lock-free atomic, and `query()`'s double transaction-lock acquisition
  (which could surface a spurious "Transaction lock in invalid state"
  error under contention) is gone. Hot point lookups now scale with
  cores: 1.0M lookups/s at 1 thread to 2.58M at 16 threads — previously
  16 threads were SLOWER than one (0.93x). Cache invalidation semantics
  are unchanged and covered by the existing invalidation test matrix.

### Changed — Parallel analytics (R3.2)

- Large GROUP BY / aggregate queries parallelize across cores: the
  row-store keyspace is sharded into contiguous ranges scanned by
  independent RocksDB iterators on a single point-in-time snapshot, with
  per-chunk partial aggregation and explicit accumulator merging
  (COUNT/SUM/AVG/MIN/MAX; DISTINCT stays serial). Measured at 200k rows:
  COUNT/SUM/AVG 41.9ms -> 6.1ms per query (~6.7x), text GROUP BY
  93.1ms -> 7.4ms (~12.5x). Engages at >=65,536 rows
  (HELIOS_AGG_PARALLEL_THRESHOLD); HELIOS_AGG_SERIAL=1 restores the
  serial path. Small queries are unchanged.
- Design note: simple collect-then-parallelize lost 1.8x on these paths
  (iteration dominates, not decode) — the shipped design parallelizes the
  iteration itself.

## [3.45.0] - 2026-06-11

Minor release: index-layer concurrency (R2.2), configuration profiles with
visible-by-default observability (D3), and standard SQLSTATEs (D4).

### Fixed — Configuration (important)

- **`start --config <file>` was parsed and then ignored in server mode** —
  the server always ran on built-in defaults, silently discarding every
  `[storage]` setting since the flag was introduced. The config file is now
  actually applied (CLI `--data-dir`/`--memory` still override). Review
  your config files: settings you believed active may take effect for the
  first time.

### Added — Profiles & observability (D3)

- Top-level `profile = "safe" | "balanced" | "fast"` config bundles
  (explicit `[storage]` keys always win; `safe`/`balanced` never downgrade
  an explicit `durable_commit = true`).
- The slow-query log and other warnings now print without `RUST_LOG`
  (tracing defaults to `warn`).
- A one-line durability-contract banner at startup, derived entirely from
  the effective configuration.

### Added — SQLSTATEs (D4)

- Undefined table/column/function, duplicate table, deadlock, and
  serialization failures now map to their standard codes (42P01, 42703,
  42883, 42P07, 40P01, 40001) with detail/hint populated for the common
  cases — ORMs and drivers stop classifying routine errors as internal
  database failures, and retry loops engage on 40001/40P01. MySQL maps
  deadlocks to 1213/"40001". Covered by unit tests plus end-to-end
  assertions over a real PostgreSQL wire connection.

### Changed — Index concurrency (R2.2)

- ART indexes use per-tree locks behind a shared registry: writers on one
  table no longer block reads or writes on any other table, TRUNCATE and
  rename stopped cloning whole trees, and index-metadata queries
  (including the per-UPDATE index-impact check) are now lock-free. A
  structural lock-ordering invariant (never two tree locks) makes FK
  cycles deadlock-free by construction; covered by a new concurrency
  suite including a mutual-FK stress test.

## [3.44.0] - 2026-06-11

Minor release: opt-in power-loss-durable commits and a high-concurrency
convoy fix (roadmap item R1.3 phase 1).

### Added — Durability

- `storage.durable_commit = true` fsyncs the commit WriteBatch, making
  COMMIT power-loss durable (default remains process-crash-safe). Durable
  commits scale with concurrent sessions — RocksDB's write groups
  amortize the fsync: measured 47 commits/s at 1 session rising to 433/s
  at 32 sessions on an ~21ms-fsync disk. A leader/follower pipeline with
  an accumulation window is planned as phase 2.

### Fixed — Concurrency

- The snapshot barrier introduced in v3.39.0 yield-spun while commits
  were applying; with session counts near the host's core count the
  spinners starved the committing threads — plain disk-mode transaction
  throughput collapsed from ~50k txn/s at 8 sessions to 73 txn/s at 32
  sessions on a 32-core host. Bounded spin with sleep backoff removes
  the convoy (36-51k txn/s flat through 32 sessions).
- New `run_durable_commit_bench` harness (HELIOS_DURABLE=1) covers
  1/8/16/24/32 sessions, durable on and off.

## [3.43.0] - 2026-06-11

Minor release: snapshot metadata diet (roadmap item R1.4).

### Changed — Write path / MVCC

- Snapshot metadata writes one `snapshot:` key instead of three: the
  `txn_map:`/`scn_map:` mappings were write-only (recovery rebuilds every
  in-memory map from the `snapshot:` entries alone), costing two keys of
  write amplification per autocommit statement and two extra RocksDB write
  calls per transaction commit. Garbage collection still removes legacy
  mapping keys from databases written by earlier versions.
- Measured: durable autocommit INSERT +15% (46.2k → 53.0k ops/s on the
  disk suite); time-travel `AS OF` across restart covered by a new
  regression test.

## [3.42.0] - 2026-06-11

Minor release: the plan-arm INSERT fsync fix (roadmap item R1.1) — the
single largest durable-write win since the P0 series.

### Fixed — Write path / durability

- INSERT statements that take the planner path (RETURNING, ON CONFLICT,
  DEFAULT, expression values — the default shapes from SQLAlchemy, Rails,
  Drizzle, and friends) no longer pay up to two fsyncs per row under the
  default `wal_sync_mode = "sync"`. Row ids come from the volatile counter
  (staged in the transaction or flushed with a non-synced put after the
  row write), and plan-arm logical-WAL appends use the established nosync
  gate; strict per-statement durability remains opt-in via
  `storage.logical_wal_per_statement`.
- Measured on an 11ms-fsync disk: `INSERT ... RETURNING` went from
  **34 rows/s to ~9,500 rows/s (~280x)**; in-memory the same shape gained
  ~50% from the removed per-row counter write.
- Crash-recovery contract unchanged: wal_crash_recovery (18) and
  crash_recovery_e2e (4) suites green; counters recover from flushed
  `counter:` keys exactly like the existing fast INSERT path.

## [3.41.0] - 2026-06-10

Minor release: HNSW vector indexes are maintained by SQL DML (roadmap item
R5.V1) — the flagship vector feature no longer serves stale results.

### Fixed — Vector search

- INSERT, UPDATE, and DELETE now maintain HNSW vector indexes at statement
  time with full transactional undo (rollback leaves no phantom vectors).
  Previously an index only ever contained the rows present at CREATE INDEX
  time: rows inserted afterwards were silently invisible to indexed kNN,
  and deleted rows kept being served until a process restart.
- This also fixes two long-standing vector-store API bugs: deleted records
  appearing in unfiltered search and upsert serving the replaced vector.
- Indexed kNN over-fetches past tombstones (escalating to the index's
  physical size) so DELETEs never shrink `LIMIT k` results.
- Small indexes (≤256 live vectors) are answered by the exact scan path:
  tiny HNSW graphs can be weakly connected and miss live rows regardless
  of search effort; approximation now only engages at scales where its
  recall is statistically sound.
- Payload-only updates skip vector-index work entirely; tables without
  vector indexes pay a single cheap gate check per statement.

## [3.40.0] - 2026-06-10

Minor release bundling three independently developed tracks: fast-path
eligibility hardening (R1.2), the front-door truth sweep (D1), and prebuilt
install channels (D2).

### Fixed — Correctness

- Fast-path literal parsers now reject trailing tokens after the parsed
  literal: previously `... WHERE id = 5 LIMIT 1` could silently execute as
  `id = 5` on the fast path (latent wrong-results bug; five sites hardened).
- `--dump-schedule` is a hard startup error instead of a silent no-op that
  let operators believe scheduled backups were running.
- `start --daemon` now forwards `--mysql`, `--mysql-listen`,
  `--mysql-socket`, `--pg-socket-dir`, `--memory`, and
  `--dump-on-shutdown` to the daemonized child (previously dropped:
  a daemon started with `--mysql` ran without a MySQL listener).
- `config.example.toml` parses and boots again: the documented `[audit]`
  section used field names the config loader rejects, and eight documented
  sections were silently ignored phantoms. The example is regenerated from
  the real Config struct and now includes `slow_query_threshold_ms`.

### Changed — Performance (R1.2)

- Fast-path eligibility bail-words are matched as SQL keywords (outside
  string literals, at identifier boundaries) instead of raw substrings:
  statements like `UPDATE t SET x=1 WHERE points = 5`, `WHERE order_id =
  3`, tables named `default_settings`, and literals containing `select`
  now stay on the parse-skipping fast paths (previously 10-50x slower via
  the planner). The UPDATE WHERE-splitter no longer mis-splits on `WHERE`
  inside string literals.

### Added — Install channels (D2)

- Release CI now builds and attaches prebuilt binaries (Linux
  x86_64/aarch64-gnu, macOS arm64, Windows x86_64) with SHA256SUMS,
  publishes a Docker image to ghcr.io, and ships `scripts/install.sh`;
  `cargo binstall heliosdb-nano` metadata added. First-run caveats in
  docs/guides/install-channels.md. musl targets deferred (openssl
  dependency); glibc 2.39 baseline.

### Documentation

- README vector operators corrected to match the planner: `<->` L2,
  `<=>` cosine, `<#>` inner product (the old table mislabeled `<->` as
  cosine and documented a nonexistent `<~>`).
- Stale `docs/BENCHMARK_PG_VS_HELIOS.txt` ("PostgreSQL wins 21/21",
  Feb 2026) deleted; references now point at current measurements.
- Missing [3.37.2] changelog entry reconstructed; upgrade guide no longer
  instructs nonexistent brew/docker channels; README crate pin fixed.

## [3.39.0] - 2026-06-10

Minor release: write-write conflict detection for snapshot-isolation
transactions (roadmap item R0.2). Concurrent transactions that would
silently overwrite each other's committed updates now abort with a
retryable serialization failure.

### Fixed — Transactions / MVCC

- First-committer-wins validation at commit for embedded transactions and
  RepeatableRead/Serializable sessions: the contended-counter benchmark
  went from 3,209 silently lost updates out of 4,000 commits (80%) to
  exactly zero. Losers receive `serialization failure ... retry the
  transaction` — SQLSTATE 40001 over the PostgreSQL wire, 1213/40001 over
  MySQL — so driver retry logic works. READ COMMITTED sessions and
  autocommit statements keep PostgreSQL's blind-write semantics (no new
  errors for existing applications).
- Transaction commits now invalidate the row cache for the rows they
  wrote. Previously a PK point lookup could repopulate the cache with a
  pre-commit value during the staging window and serve stale data to
  later transactions with perfectly valid snapshots.
- Commits use a fresh commit timestamp instead of the BEGIN snapshot
  timestamp, fixing version-history ordering for overlapping transactions.
- Parameterized (extended-protocol) INSERTs inside a transaction stage
  through the transaction write set; previously they wrote directly to
  storage and survived ROLLBACK. FK validation on that path now sees the
  transaction's own writes.
- Payload-only UPDATEs no longer delete and reinsert identical ART index
  entries — eliminating a concurrency window where point lookups could
  briefly miss the row, and removing pure index-maintenance overhead.
- A failed session COMMIT (e.g. a serialization failure) now cleans up
  like ROLLBACK: eager index mutations are undone and the session is
  immediately usable for the retry.

### Performance

- New `run_conflict_bench` harness (HELIOS_CONFLICT=1) reporting lost
  updates, retries, and zero-match anomalies under contention.
- Disclosed cost: explicit write-transaction cycles pay 25-49% on
  microbenchmarks for validation, commit-time cache invalidation, and the
  snapshot barrier (the removed cache hits were serving stale data).
  Bulk insert, autocommit DML, reads, and analytics are unaffected.
  Recovery work is tracked in the roadmap (R2.x).

### Known issues

- SELECT FOR UPDATE remains unimplemented; READ COMMITTED lost-update
  avoidance for racing autocommit read-then-write pairs is therefore an
  application-level concern (as in PostgreSQL without FOR UPDATE).
- Validation details: R0_2_CONFLICT_DETECTION_REPORT.md.

## [3.38.0] - 2026-06-10

Minor release: per-session transactions for the PostgreSQL and MySQL wire
protocols (roadmap item R0.1). Every connection now gets an isolated
transaction context; previously all wire connections shared one
process-global transaction slot.

### Fixed — Wire protocols / transactions

- Fixed cross-connection transaction bleed: statements from one connection no
  longer execute inside another connection's open transaction, and a BEGIN on
  one connection no longer collides with BEGINs on others.
- In-transaction SELECTs over the wire now see the transaction's own
  uncommitted writes (read-your-writes) on both the simple-query and
  extended-protocol (parameterized) paths.
- Rolled-back session transactions no longer leave phantom ART index
  entries, and unrelated rollbacks can no longer un-index committed session
  rows (per-session index undo logs).
- Dropped connections automatically roll back their open transaction and
  release their session.

### Added — Embedded API

- Per-session statement execution surface: `create_wire_session`,
  `session_in_transaction`, `set_session_isolation`, `execute_for_session`,
  `query_with_columns_for_session`, `execute_returning_for_session`,
  `execute_params_for_session`, `query_params_for_session`,
  `handle_transaction_control_for_session`, and a
  `Transaction::session_id()` accessor.
- `BEGIN [TRANSACTION] ISOLATION LEVEL ...` over PG wire maps the requested
  level onto the connection's session (READ UNCOMMITTED runs as READ
  COMMITTED, matching PostgreSQL).

### Performance

- Concurrent wire transactions now scale: BEGIN/INSERT/COMMIT cycles measure
  ~45.6k txn/s on one connection and ~161.8k txn/s aggregate across 16
  connections (previously not correctly runnable above one connection).
- Autocommit DML while another session holds an open transaction stays on
  the fast path when time-travel versioning is enabled (was a global kill
  switch): 12.9k -> 123k inserts/s on the mirrored workload.
- Replaced per-statement session-map shard sweeps in the DML fast-path gates
  with an atomic counter: embedded bulk INSERT +29%, autocommit INSERT +30%,
  UPDATE +67%, DELETE +112% (mem TPS suite, N=10k); batch INSERT +42% in the
  OLTP smoke head-to-head. Validation details:
  `R0_1_SESSION_TRANSACTIONS_REPORT.md` and
  `perf/R0_1_per_session_transactions.md`.

### Known issues

- SAVEPOINT inside a wire (session) transaction is rejected with an explicit
  error; previously savepoints only ever applied to the embedded global
  transaction. Follow-up tracked in the validation report.
- Pre-merge validation surfaced pre-existing failures unrelated to this
  release (reproduced on v3.37.3): one truncate_hardening test, one
  v334_a11 test, two vector_store_api tests, plus environment-sensitive
  hangs in postgres_ssl_tests and pq_storage_integration_test. See the
  validation report for triage notes.

## [3.37.3] - 2026-06-05

Patch target for Token Dashboard TD#8: operator-safe MCP-over-HTTP
non-loopback deployment without requiring a socat bridge.

### Added — MCP / HTTP

- Added `start --http-listen <addr>` so the HTTP health/MCP listener can bind
  separately from the PostgreSQL wire listener configured by `--listen`.
- Added `start --mcp-token <token>` to require Bearer-token auth on MCP HTTP
  routes and permit non-loopback MCP route mounting through the existing bind
  safety policy.
- Added `start --allow-remote-mcp` as an explicit unsafe operator override for
  unauthenticated non-loopback MCP route mounting. Prefer `--mcp-token`.

### Fixed — MCP / HTTP

- Preserved the safe default: non-loopback HTTP listeners still serve
  `/health`, but MCP routes remain unmounted unless MCP auth or the explicit
  unsafe override is configured.

## [3.37.2] - 2026-06-05

Patch release for the ada-core index-persistence and UUID point-lookup
findings (`ISSUE-index-persistence-and-uuid-pointlookup.md`).

### Fixed — Indexes / catalog

- User-created secondary indexes (scalar ART and HNSW variants) are now
  persisted in the catalog as version-portable definitions and rebuilt on
  open, so they survive a restart or binary/version swap on the same
  data-dir. Previously every non-PK index silently vanished from
  `pg_indexes` after an upgrade and queries fell back to full scans.
- `CREATE INDEX` options (e.g. the vector distance metric) are serialized
  into the WAL record and restored on replay, instead of being dropped.
- `pg_indexes` now also lists ART/btree indexes (primary-key, unique,
  manual, and FK-backed) alongside HNSW vector indexes, with the vector
  opclass name (`vector_cosine_ops` / `vector_l2_ops` / `vector_ip_ops`)
  in `indexdef`.

### Fixed — SQL engine / planner

- Parameters with a PostgreSQL type cast (e.g. `WHERE id = $1::uuid`) stay
  on the fast point-lookup path: the fast parameter decoder strips simple
  `::type` casts, and indexed scans resolve bound values through `CAST`
  expressions instead of degrading to a full scan.

## [3.37.1] - 2026-06-05

Patch release for code-graph indexing throughput and HNSW vector-index planner
follow-ups.

### Added — Diagnostics

- Added engine-regression bisect reports and a foreign-key validation
  optimization proposal to preserve the current investigation context.

### Fixed — Code graph

- Batched cross-file code-graph reference rebinding and exposed skip-pass
  options for faster large-repository indexing.

### Fixed — Vector indexes

- Added the HNSW kNN planner fast path and parallel `CREATE INDEX` backfill
  coverage, including a regression test for populated vector indexes.

## [3.37.0] - 2026-06-04

Minor release for Token Dashboard MCP-over-HTTP support and the ada-core HNSW
populated-table index build regression.

### Added — MCP / HTTP

- Daemon `--http-port` now serves the existing JSON health endpoint through
  Axum and mounts MCP-over-HTTP routes (`/mcp`, `/mcp/ws`, `/mcp/sse`,
  `/mcp/info`) when built with the `mcp-endpoint` feature. Non-loopback MCP
  listeners still require explicit auth-safe binding.

### Added — Code embeddings

- SQL now exposes `CODE_EMBED(text)` / `HELIOSDB_CODE_EMBED(text)` when built
  with the `code-embed` feature, returning a vector from the local code
  embedder and a clear feature-gate error otherwise.

### Fixed — Vector indexes / PostgreSQL compatibility

- `CREATE INDEX ... USING hnsw` now backfills vectors already present in the
  target table for standard, quantized, and persistent HNSW indexes, instead of
  creating an empty index on populated data.
- pgvector operator classes such as `vector_cosine_ops`, `vector_l2_ops`, and
  `vector_ip_ops` are preserved as vector-index distance metrics.
- `pg_indexes` now exposes manual scalar secondary indexes and HNSW vector
  indexes over PostgreSQL-compatible introspection, including vector opclass
  names in `indexdef`.

### Fixed — SQL engine / planner

- `ORDER BY` keys that reference columns not present in the final select list
  now sort against the pre-projection input when possible, fixing LEFT JOIN
  ordering cases such as `SELECT c.name ... ORDER BY c.id, o.id`.

## [3.36.2] - 2026-06-04

Patch compatibility release for the ada-core v3.36.1 probe gaps plus the Token
Dashboard `SHOW BRANCHES` regression that remained in v3.36.1.

### Added — PostgreSQL compatibility

- SQL `INTERVAL` literals such as `interval '1 hour'` now plan to Nano's
  existing microsecond interval value and work with timestamp arithmetic
  (`now() + interval '1 hour'`). Month/year-style intervals still require a
  richer interval representation and remain unsupported.
- PostgreSQL array column DDL now accepts forms such as `TEXT[]`, maps them to
  Nano `Array(Text)`, and casts array values element-by-element on insert.
- `ALTER TABLE ... ALTER COLUMN ... DROP NOT NULL` now updates catalog
  nullability metadata for non-primary-key columns, allowing subsequent `NULL`
  writes. (ada-core B3)
- Qualified `ORDER BY` keys above projections now resolve to the projected
  column when the select-list expression matches (for example
  `SELECT a.id ... LEFT JOIN ... ORDER BY a.id`). This fixes ada-core's
  LEFT JOIN keyset monotonicity failure. (ada-core B6)

### Fixed — PostgreSQL wire protocol

- `SHOW BRANCHES` over the PostgreSQL simple-query protocol now bypasses the
  generic `SHOW <parameter>` compatibility handler. v3.36.1 treated
  `branches` as an unknown parameter and returned a single blank row; it now
  routes to the branch-listing query path and returns the actual branch names
  (`main`, `alpha`, `beta`, etc.) on fresh and existing data directories.
  (Token Dashboard #4)
- The extended-query protocol also classifies `SHOW BRANCHES` as row-returning,
  so prepared-statement clients see branch rows instead of a command tag.
- Added fresh data-dir and PostgreSQL wire regressions that assert created
  branch names appear, not just that `SHOW BRANCHES` returns a row.

## [3.36.1] - 2026-06-03

Follow-up release closing the items deferred from the v3.36.0 deficiency batch:
secondary-index point lookups, the Markon scan-path UUID-corruption bug, and
`pg_catalog`/`information_schema` reflection. Additive or corrective only.

### Fixed — Storage

- **Selected-column UUID corruption.** The column prefix decoder read bincode's
  UUID length prefix as UUID payload bytes, so `SELECT id FROM t` could return
  values like `10000000-0000-0000-…` even though the stored data and per-key
  `WHERE id = '<uuid>'` lookups were correct. Originally reported as a
  hash-join row-drop (Markon A5); the real cause was the scan-path decoder.
  Now fixed in `prefix_decode.rs`. (Markon A5)

### Added — SQL engine & planner

- **Secondary-index `=` point lookups.** `CREATE INDEX` now creates and
  backfills scalar ART secondary indexes for the `=`, `USING art`,
  `USING btree`, and `USING hash` forms, and filtered scans / `COUNT(*)` filter
  fast paths use the ART index for equality point lookups (with a
  residual-predicate recheck) instead of an O(table) full scan.
  (NANO-DEFICIENCIES A3)
- Hash-join key hashing/equality now keeps a native `UUID` and a UUID-shaped
  `TEXT` value consistent, and `WHERE uuid_col = 'uuid-literal'` follows the
  same coercion. (Markon A5b)

### Added — Introspection / pg_catalog

- `pg_index` now emits real ART index rows, including manual secondary indexes
  from `CREATE INDEX`; `pg_class` exposes the matching index relations so
  `pg_index.indexrelid = pg_class.oid` joins resolve index names.
- `pg_constraint` emits real PRIMARY KEY / UNIQUE / CHECK / FOREIGN KEY
  metadata (including FK target relation/key fields and referential action
  codes).
- `information_schema.table_constraints` and `key_column_usage` now include
  foreign-key rows in both the planner-backed registry and the pg-wire
  single-view catalog router — unblocking reflection / autogenerate tooling.
  (Markon A4)

## [3.36.0] - 2026-06-02

Deficiency-driven release working three field reports: ada-core's pg-wire
workload (`NANO-DEFICIENCIES.md`), Markon (`HELIOSDB_GAPS_markon.md`), and the
Token Dashboard integration (`HELIOSDB_v3_34_0_OUTSTANDING.md`). Focused fixes
for several silent-wrong-result bugs plus operability knobs, each with
regression coverage.

### Fixed — SQL engine & planner

- kNN `ORDER BY <vector-distance-expr>` now sorts correctly. Two bugs combined:
  the Sort/TopK operators built their sort-key evaluator without query
  parameters (so `ORDER BY embedding <=> $1` could not resolve `$1`), and the
  planner places Sort above Project, so the ORDER-BY expression referenced a
  base column the projection had already dropped — leaving rows unsorted
  (silently wrong nearest neighbors). Parameters are now threaded into Sort/TopK,
  and an ORDER-BY expression that matches a select-list expression is redirected
  to the projected column. The canonical pgvector idiom
  `SELECT id, embedding <=> $1 AS d … ORDER BY embedding <=> $1 [LIMIT k]` now
  returns true nearest neighbors. (NANO-DEFICIENCIES A17)
- `col = ANY($1)` where the bound parameter arrives as a PostgreSQL array text
  literal (`{a,b,c}` — how text-protocol clients such as psycopg send a list)
  now matches like `IN (…)` instead of erroring "ANY expects an array
  expression, got String". (A1)
- `->` and `->>` now accept a TEXT operand that holds JSON and parse it, so
  `col->>'k'` works on JSON-in-TEXT columns without an explicit `::json` cast.
  (Markon A2)
- `CREATE SCHEMA [IF NOT EXISTS] <name>` is accepted as a flat-namespace no-op
  instead of erroring "Statement not yet supported". (Token Dashboard #5)
- `SHOW BRANCHES` is resolved in the planner, so it enumerates branches through
  every query entry point, not only the textual pre-detect path. (Token
  Dashboard #4)

### Fixed — PostgreSQL wire protocol

- A CTE (`WITH … SELECT …`) executed over the wire now returns its rows. Both the
  simple- and extended-query handlers decided whether a statement returns rows by
  a literal `SELECT` prefix, so a `WITH …` query fell through to the command path
  and silently returned a command tag with zero rows — even though the engine
  computed the rows correctly. Reproduced with pg8000 (extended protocol) and
  fixed by routing CTEs through the row-returning path in both handlers. (Token
  Dashboard #3)

### Changed

- New `--max-connections` flag on `heliosdb-nano start` (previously hardcoded to
  100), forwarded through the daemon re-exec. (A9)
- The hash-join build-side memory cap is raised from 100 MB to 1 GB and is now
  overridable at runtime via the `HELIOSDB_HASH_JOIN_MEM_MB` environment variable
  (value in MB); the over-limit error names the knob. (A2)

### Verified — already correct on 3.35.x, regression coverage added

- `INSERT/UPDATE/DELETE … RETURNING` (Markon A3).
- Correlated `EXISTS` / `NOT EXISTS`, `IN` / `NOT IN (subquery)`, nested `IN`, and
  the `LEFT JOIN … IS NULL` anti-join — verified embedded and over the wire.
  `EXISTS`/`NOT EXISTS` evaluate per outer row (not via the hash join), giving a
  reliable anti-join path. (Markon A6)

### Known issues

- Equi-joins can silently drop a small fraction of legitimately-matching rows on
  certain large UUID-keyed datasets (Markon A5). It is data-and-scale-dependent
  and not reproducible from a synthetic snippet, so it is under investigation
  pending a reproducer; until it is resolved, validate via per-key equality
  lookups or `EXISTS`/`NOT EXISTS` (which do not go through the hash join).

## [3.35.0] - 2026-06-02

Hardening release. Two independent coding agents (Claude Code + Codex) worked the
v3.34.0 deficiency checklist item-by-item from a shared baseline — each
baselining, fixing, and regression-testing independently — then integrated the
stronger implementation of each. Of 13 checklist items, **10 were real bugs**
(several deepening fixes first started in 3.34.0) and **3 were already correct**
and gained regression coverage only. Also resolves the HNSW tombstone-count test
deferred from 3.34.0.

### Fixed — SQL engine & planner

- `col = ANY($param)` and `= ANY(ARRAY[...])` now match like `IN (...)` instead of
  returning zero rows. The array expansion is confined to an internal marker, so
  `IN ($1)` with an array parameter keeps its existing semantics. (A1)
- CHECK constraints are now enforced on the parameterized write path
  (`execute_params`), not only on the simple `execute()` path. (A5)
- `COUNT(*)`, `COUNT(<col>)`, and single-PK count fast paths over a materialized
  view now resolve the `__mv_<name>` backing table and return the correct count
  instead of 0. (T2)
- `GROUP BY` without aggregate functions now deduplicates by the grouping key
  (the GROUP BY was previously dropped), affecting both direct queries and
  materialized views. (T8)
- `ON CONFLICT DO UPDATE … WHERE <predicate>` now evaluates the predicate
  (including `excluded.*` references) before applying assignments; a false/NULL
  predicate skips the update instead of always updating. (A11)

### Fixed — PostgreSQL wire protocol

- The extended-query protocol now recovers after an Execute-time error by
  discarding messages until the client's `Sync`, instead of emitting an early
  `ReadyForQuery` that wedged drivers (psycopg/asyncpg). (A8)
- `BEGIN` after an in-transaction error no longer fails with "Transaction already
  active": the aborted engine transaction is rolled back at BEGIN time, and the
  extended path preserves PostgreSQL's 25P02 "transaction is aborted" semantics
  until ROLLBACK. (A14)
- Binary result formats requested via Bind/Describe are now honored on the
  extended path (including uuid/bytea), instead of always emitting text rows. (A15)
- Binary `TIMESTAMP`/`TIMESTAMPTZ` (OID 1114/1184) and `UUID` (OID 2950) parameter
  inputs are now decoded (exact-length, PostgreSQL-epoch conversion) instead of
  falling through to a bytes cast failure. (A4)

### Fixed — Storage

- Long shared-prefix `UNIQUE TEXT` values no longer trigger false duplicate
  errors. The ART index now verifies the hidden path-compression prefix tail
  against a representative leaf rather than trusting the truncated inner-node
  prefix. (A7)
- `CREATE BRANCH IF NOT EXISTS <name>` now parses the real branch name (instead of
  creating a branch literally named `IF`) and is idempotent — a second identical
  statement is a no-op. (Follow-up "IFNE".)

### Fixed — Vector index

- `MultiMetricHnswIndex::len()` / `is_empty()` now report the physical
  (tombstone-inclusive) entry count for all three metrics (L2/Cosine/InnerProduct),
  matching the documented tombstone-on-delete semantics. Resolves the deferred
  `test_vector_count_tracking` failure from the 3.34.0 release gate and clears
  the `cargo test --lib` release gate. Search results are unaffected (deleted ids
  are still filtered out).

### Tests — already-correct items hardened (no source change)

- CTE + `$N` parameter binding, including recursive / UNION / joined / multi-param
  forms. (T3)
- `CREATE BRANCH … AS OF NOW` / `AS OF TIMESTAMP` name recording across all forms.
  (T4)
- `IS DISTINCT FROM` / `IS NOT DISTINCT FROM` NULL truth table, parameter, and
  coercion behavior. (A10)

### Known deferred

- A4 output-side binary *encoding* for non-scalar types (numeric/temporal/json)
  remains text-only.
- TRUNCATE affected-row count semantics (carried from the 3.34.0 release gate).

## [3.34.0] - 2026-05-31

### Performance — TPS release batch

- Added fast-path DML and executor improvements that move the default release
  substantially closer to the revised TPS goal. The current measured Docker
  PG-wire mirror has Nano ahead of PostgreSQL and MariaDB on the repeated
  write, lookup, and read/analytics shapes. SQLite remains the hard comparison
  for default embedded in-memory analytics.
- Added fast SELECT routing for `query_with_columns()`, shared deterministic
  result-cache reuse for PostgreSQL simple-query reads, no-clone cached-row
  protocol encoding, and batched PostgreSQL DataRow streaming.
- Added row-store and executor hot-path reductions for primitive aggregates,
  Top-N projection, projected inner hash-join output, direct projection moves,
  row-cache invalidation misses, no-index UPDATE moves, and DELETE logical-WAL
  key deferral.
- Added a guarded row-store text-group `COUNT(*)` + `SUM(integer)` aggregate
  path that decodes the group and sum columns directly from row bytes for the
  measured `GROUP BY status` workload while preserving generic fallback.
- Added columnar analytics diagnostics and improvements: columnar range
  predicate pushdown, direct columnar Top-N, and small-group/direct
  `COUNT(*)` + `SUM(integer)` grouped aggregate handling.
- Added a mixed projected scan path for gated analytics schemas that filter on
  columnar side-data while projecting default row-store columns, with fallback
  for dictionary/content-addressed storage modes.
- Added a guarded batch-driven columnar projected-filter scan for text
  predicates, improving the gated `columnar_analytics` join path without
  routing integer filter scans through the slower batch driver.
- Added benchmark harness support for Dockerized PostgreSQL/MariaDB client
  comparisons and explicit embedded in-memory profiles:
  `HELIOS_TPS_EMBEDDED_PROFILE=columnar_analytics` and
  `HELIOS_TPS_EMBEDDED_PROFILE=oltp_fast`.
- Added `SQLITE_TPS_BINDINGS=literal` to the SQLite mirror so the default Nano
  literal-SQL TPS suite can be compared against SQLite driven through literal
  SQL, while retaining SQLite's bound-parameter mode as the best-path reference.
- Short-circuited repeated parameterized UPDATE/DELETE execution through cached
  fast DML specs before entering the parameterized plan cache, with a one-entry
  hot spec cache for prepared-style loops. This improves the remaining
  bound-parameter write gap without changing the first-execution planning path
  or transaction/branch/RLS/trigger safety gates.
- Added a fast autocommit `execute_many_params()` path for eligible
  parameterized UPDATE/DELETE batches, so batch clients avoid per-row
  `execute_params()` dispatch and result-cache invalidation while preserving the
  existing DML safety gates.
- Short-circuited pure equi hash joins when a probe key maps to a single build
  tuple, avoiding the pending-match state machine on the common one-to-one /
  many-to-one join case.

### Release notes

- Crates.io currently has `heliosdb-nano` `3.33.0` as the latest published
  version. This verified release candidate is intentionally published as
  `3.34.0` because the TPS batch is a broad performance release rather than a
  patch-only fix.
- Known deferred items for this release: TRUNCATE affected-row count semantics and HNSW
  tombstone/physical-count test semantics. SQLite embedded analytical scans and
  bound-parameter UPDATE remain post-release performance targets. These are not
  regressions from the TPS batch.

### Fixed — Release gate

- Kept `FilteredScan` correct for planner-backed system views by materializing
  `sqlite_master` and `information_schema.*` views before applying pushed-down
  filters.
- Gated storage predicate pushdown to type-exact predicates and fell back to the
  SQL evaluator for mixed/coercive comparisons, restoring string-to-int,
  int-to-decimal, decimal range/IN, date/timestamp string, and UUID string
  `WHERE` behavior.
- Fixed a timing-fragile benchmark assertion by computing transaction overhead
  from nanoseconds instead of millisecond-truncated durations.

### Fixed — Engine FR batch for FK loading, DML routing, Unicode, and MCP tools

- Wired `SET bulk_load_mode = true|false` and `RESET bulk_load_mode` to the storage engine, and deduplicated deferred FK parent probes at commit by referenced table, referenced columns, and parent key.
- Routed generic query surfaces through the DML executor for `INSERT` / `UPDATE` / `DELETE`, so multi-row `VALUES` inserts on user tables no longer fall into the SELECT executor and `ON CONFLICT` / `RETURNING` semantics are preserved.
- Fixed Graph-RAG `WITH CONTEXT` detection on SQL containing multibyte characters before the clause, and added a batch execution regression for multibyte string literals.
- Made MCP `tools/list` omit `inputSchema` unless `verbose=true`, reducing terse tool-list payload size while keeping verbose discovery complete.
- Added PostgreSQL-compatible `IS DISTINCT FROM` / `IS NOT DISTINCT FROM` null-safe comparisons.
- Fixed `ON CONFLICT DO UPDATE SET` expression evaluation for nested `CASE` / `COALESCE` forms that mix `EXCLUDED.*` with table-qualified existing-row references.
- Fixed PostgreSQL wire error-state recovery after constraint violations so an open transaction enters failed state and `ROLLBACK` clears the connection cleanly.
- Added a regression covering long shared-prefix `UNIQUE TEXT` values to guard against false duplicate detection.

## [3.33.0] - 2026-05-26

### Added — In-process Python binding (`bindings/python`, issue #1)

A PyO3 binding exposing `EmbeddedDatabase` directly to Python — no `heliosdb-nano
repl` subprocess, no wire protocol, no serialization hop. Surface: `EmbeddedDatabase(path)`
/ `.in_memory()`, `query(sql, params)` → `list[dict]`, `execute(sql, params)`,
`execute_many(sql, rows)`, `vector_search(store, q, k)`, `create_vector_store` /
`insert_vectors`, `flush()`. The GIL is released around every engine call, so Python
threads can query concurrently. Builds a single abi3 wheel (CPython ≥ 3.8) via maturin.

On the reporter's 448k-row workload the in-process path is **1.5–4.7× faster than
PG-wire** (the access mode their cutover currently uses): `COUNT(*)` 715→153 ms,
`COUNT(DISTINCT)` 1489→725 ms, `GROUP BY+SUM` 1439→902 ms. It is **not** yet
sqlite-competitive on full-table aggregates — that gap is the row-store reading and
materializing whole rows, which needs columnar scans (see `docs/proposals/PROPOSAL_COLUMNAR_STORAGE.md`),
not the access mode.

### Added — `EmbeddedDatabase::query_params_with_columns`

The column-aware, parameter-binding query entry point (rows + output column names with
`$1..$n`), which the binding routes every `query()` through. Fills the gap between
`query_with_columns` (columns, no params) and `query_params` (params, no columns).

### Performance — projection-aware prefix decode for table scans

Single-table, non-filtered scans now decode only the leading columns a query actually
references (via `StorageEngine::scan_table_with_schema_prefix`), stopping before the
costly tail columns instead of deserializing every column of every row. The needed-column
analysis is conservative — it falls back to a full decode on any wildcard, subquery,
join, multi-table plan, or unresolved column, so results are unchanged (verified by the
full suite plus `tests/scan_prefix_decode.rs`). ~25% on narrow aggregates like
`COUNT(DISTINCT col)`; larger wins the fewer columns a query needs.

## [3.32.2] - 2026-05-25

### Fixed — Materialized-view aggregates wrong at scale

`CREATE` / `REFRESH MATERIALIZED VIEW` over a large base table produced wrong
aggregates — e.g. `COUNT(DISTINCT session_id)` materialized as 4 instead of 265
on a 448,573-row table. Two compounding causes, both fixed:

1. **Stale snapshot.** The view materialized through the DDL statement's implicit
   transaction, whose snapshot was a small stale slice of the table rather than the
   current branch-aware view a direct autocommit query sees. It now materializes
   (and re-materializes on `REFRESH`) via a fresh executor with no active
   transaction, and persists the optimized plan so `REFRESH` stays consistent.
2. **Orphaned `__mv_` data rows.** `store_view_data` only purged the view's data
   table when catalog metadata still existed; a prior run that dropped the metadata
   while leaving rows behind caused the freshly computed value to be layered on top
   of the stale one (and read back first). New `StorageEngine::purge_table_data`
   does an unconditional key-range delete before re-populating.

Verified against the reporter's 448k-row data dir across `COUNT(DISTINCT)`,
`COUNT(*)`+`SUM`, `GROUP BY`, `REFRESH`, and reopen (issue #2). Existing
materialized-view suites (integration, incremental, concurrent, auto-refresh,
scheduler) all still pass.

### Added — `EmbeddedDatabase::flush()`

Forces the memtable→SST split so reads, aggregates, and materialized-view
materialization can be exercised across the full LSM tree.

### Docs

Design notes for an in-process PyO3 binding
over `EmbeddedDatabase` (issue #1: the shipped Python "embedded" mode is a REPL
subprocess pipe that loses to sqlite3 on aggregates).

## [3.32.1] - 2026-05-24

### Fixed — PQ default sub-quantizer count collapsed recall

`ProductQuantizerConfig::default_for_dimension` chose far too few sub-quantizers
for common embedding dimensions (dim 384 → 4 → ~0.026 recall@10; dim 128 → 2 →
~0.14), silently collapsing recall for any caller relying on the default
config — the SQL `CREATE INDEX … USING hnsw` PQ path, `quantized_hnsw`, and the
v3.32.0 `create_with_pq` fallback. It now targets ~4 dimensions per sub-vector
(≈16× compression), the validated recall-safe operating point (~0.987 recall@10
vs ~0.989 exact). Added a default-path recall regression test (every prior PQ
test passed an explicit config, which is how this slipped through).

**Behaviour change:** existing default-config PQ indexes now use larger codes
(~16× compression instead of up to ~96×) with substantially better recall.

Found by the codekb-mcp team's adoption testing of v3.32.0.

## [3.32.0] - 2026-05-24

### Added — Persistent PQ-HNSW vector index (opt-in, `vector-persist` feature)

A new durable, crash-recoverable vector index that unifies graph navigation,
Product-Quantization compression, persistence, online deletes, filtered KNN,
and a multi-precision rerank dial in a single index. **Off by default** — the
existing in-RAM vector path (`hnsw_index`, `quantized_hnsw`) is byte-for-byte
unchanged (the default build is identical to v3.31.2).

- **Persistence & recovery** — RocksDB-backed (`__vidx:` keyspace); `open()`
  restores the graph with no rebuild. Coarse per-index locking.
- **In-house HNSW** — graph build/search (Malkov & Yashunin); no third-party
  graph crate on the durable path; public-domain SplitMix64 level assignment.
- **Online deletes + compaction** — `remove()` repairs neighbours so recall
  stays stable under churn; `compact()` reclaims tombstoned space.
- **PQ + ADC + two-stage rerank** — codes resident in RAM, full vectors on
  disk; ~16× less resident RAM at equal recall (measured 0.987 vs 0.989 @10).
- **Filtered KNN** — `search_filtered()` evaluates a row predicate *during*
  traversal, preserving top-k quality where post-filtering a top-k falls short.
- **Multi-precision rerank** — F32 / F16 (hand-rolled IEEE half) / I8 scalar
  quantization; zero new dependencies.

API: `heliosdb_nano::vector::persistent::PersistentVectorIndex`
(`create` / `create_with_pq` + `insert` / `search` / `search_filtered` /
`remove` / `compact`). PQ is L2-only; library API (not yet wired into SQL DDL).

Validated: 26 unit tests; full lib suite green with the feature on (1796
passed); head-to-head vs main shows performance parity on OLTP / vector paths
(default binary unchanged). Design, validation, and head-to-head benchmark were
completed during development.

## [3.31.2] - 2026-05-22

### Fixed — in-txn FK validation ~338× regression (codekb-mcp / KanttBan bulk ingest)

`EmbeddedDatabase::check_referencing_rows_exist` carried an
`active_txn.is_none()` guard on its ART-index fast path, added with the
Quirk H fix in v3.30.0 to preserve read-your-own-writes on a
hypothetical "ART only reflects committed state" model. But the engine
has been updating ART eagerly inside transactions all along
(`on_insert` at `lib.rs:1433`, `on_delete` at `lib.rs:2303`,
`art_undo_log` reversal at `lib.rs:578`), so the guard added no
correctness while pinning the v3.28.0 per-write FK validator
(`check_fk_constraints_on_write`) to the O(parent_size) scan-and-merge
path inside every explicit transaction.

For the heliosdb-codekb-mcp plugin's bulk-ingest workload (117k
FK-bearing INSERTs in one txn × ~10k mean parent scan = ~1.15B tuple
deserialisations), the observed runtime was 3,279 s vs 9.7 s
pre-v3.28.0 — a ~338× regression. Bisect localised the originating
commit to `20169f4` (KanttBan Bug #6 fix on v3.28.0, which added the
FK-on-write check).

End-to-end validation on the same corpus and harness:

| Engine             | `code_index ms write=` | Total ingest |
|--------------------|------------------------|--------------|
| v3.22.2 (baseline) | 9,709 ms               | 35.1 s       |
| v3.30.0 (regressed)| 3,279,362 ms           | ~55 min      |
| **v3.31.2**        | **10,226 ms**          | **59.1 s**   |

~321× speedup on the write phase; within 6% of the pre-v3.28.0
baseline. The four-tier follow-up roadmap (session GUC
`helios.fk_validation`, per-FK `NOT ENFORCED`, HeliosProxy `fk-cache`
WASM plugin) is tracked in `docs/proposals/PROPOSAL_FK_VALIDATION_OPTIMIZATION.md`.

### Fixed — pgvector bare `::vector` cast accepts inferred dimension (ada-core)

ada-core's `HELIOSDB-NANO-COMPATIBILITY.md` flagged that
`'[1,2,3]'::vector` (no dimension) was rejected with
`VECTOR type requires dimension: VECTOR(n)` — but pgvector accepts it
and infers the dimension from the literal's element count. Every
pgvector tutorial / asyncpg snippet / drizzle example uses the bare
form, so this was a high-visibility friction.

The CAST site in `sql/planner.rs` now matches pgvector: bare
`::vector` on a single-quoted string literal counts the elements and
produces `DataType::Vector(N)`. Errors for bare `::vector` on
non-literal sources (parameters / column refs) recommending the
explicit `::vector(N)` form. DDL still requires explicit dimension
(`CREATE TABLE t (v vector)` still errors at
`sql_data_type_to_data_type` — column types must be fixed-dim).

### Fixed — `CAST(uuid AS text)` returns bare canonical form (ada-core)

ada-core observed that `CAST(some_uuid AS text)` wrapped the result
in single quotes (`'<uuid>'`), breaking client-side string comparisons
in psycopg / asyncpg flows. Root cause: `Value::Uuid`'s `Display` impl
at `types.rs:306` emits the SQL-literal form `'<uuid>'`, and the text
cast handler at `evaluator.rs` used the unmodified `to_string()`
output.

Now matches Postgres semantics: `CAST(uuid AS text)` returns the bare
36-char canonical hex form (`550e8400-e29b-41d4-a716-446655440000`)
with no quote characters. Other paths that need the SQL-literal form
(e.g. logging, error messages) are unchanged — the fix is scoped to
the cast handler only.

### Tests

- `tests/fk_in_txn_perf_regression.rs` — 5 in-txn FK correctness cases +
  one perf guard (3k FK INSERTs/txn under 5s).
- `tests/compat_ada_core.rs` — 7 cases covering vector bare cast
  (with literal, mismatched explicit dim, explicit dim guard, DDL
  rejection, empty literal rejection) and UUID-cast-to-text (canonical
  form, unaffected non-cast paths).
- Lib test suite: 1770/1770 pass (109s on the release-host class).

### Known limitations (carried forward to v3.32+)

From ada-core's compatibility doc, the following remain deferred —
each requires multi-week feature work:

- `TEXT[]` array column types (workaround: `JSONB` with JSON array body)
- `ALTER COLUMN DROP NOT NULL` (workaround: table recreate)
- `interval` type (workaround: compute timestamps in app code with
  `timedelta`, bind as `::timestamptz`)
- `LISTEN` / `NOTIFY` pub-sub (workaround: short-interval polling)
- asyncpg binary `int4` protocol mismatch (workaround:
  `postgresql+psycopg://` with `prepare_threshold=None`)
- SQLAlchemy txn-frame "Explicit rollback() forbidden" (workaround:
  ada-core ships a custom migration runner; alembic's online runner is
  non-functional today)
- "Transaction already active" stuck-connection state (workaround:
  `psycopg_pool` with short `max_lifetime` + error-aware retry)
- `ON CONFLICT DO UPDATE` patchiness (workaround:
  `SELECT … FOR UPDATE` + branch)
- Bare `::vector` cast → column-dim safety check at INSERT/UPDATE
  storage time (pgvector does this; Nano's INSERT path doesn't yet
  validate value-vector-dim against column-vector-dim — surfaced by
  the new compat fix, tracked as a follow-up)

## [3.31.1] - 2026-05-17

### Fixed — KanttBan #23: drizzle-kit push introspection layer

KanttBan filed #23 against v3.31.0 (commit `2a8c8cb`) after the
empty-DB `drizzle-kit push` succeeded but the second push — running
the per-table `getColumnsInfoQuery` introspection — failed on
~10 distinct catalog surfaces drizzle-kit reads that Nano didn't yet
expose. 14 surgical phases landed in v3.31.1 to chip away at the
gap. **End-to-end `drizzle-kit push` against a populated DB is
still incomplete** — a remaining JOIN-with-USING planner bug
(cartesian-like cardinality on system-view joins) blocks the final
introspection query. The 14 fixes here are real underlying
improvements; the rest is tracked for v3.31.2.

#### Type plumbing (phase 1, 2.3, 2.5, 2.11)

- `regclass` / `regtype` / `regrole` / `regnamespace` / `regoper` /
  `regoperator` / `regproc` / `regprocedure` / `regconfig` /
  `regdictionary` accepted as type names (cast to TEXT). Both
  first-class `SqlDataType::Regclass` and `Custom("regtype")` are
  matched.
- `Value::String → DataType::Text` cast preserves contents (was
  wrapping in single quotes via `Display::fmt`, breaking downstream
  regtype lookups).
- `x = ANY('{a,b,c}'::T[])` rewritten to `LogicalExpr::InList` at
  plan time. When `T` is a regtype family, labels are mapped to
  OIDs via `regtype_label_to_oid`. Non-literal arrays (column
  references / subqueries) fall back to a constant `false` so the
  surrounding expression doesn't error.

#### Catalog table surfaces (phase 1, 2, 2.4, 2.6, 2.8, 2.9)

- `pg_attrdef` registered as an empty stub view. Populated with
  `nextval('<table>_<col>_seq'::regclass)` rows for IDENTITY
  columns (drizzle's EXISTS subquery against pg_attrdef gates its
  SERIAL detection).
- `pg_sequences` populated with synthetic rows per IDENTITY column
  (from a new `meta:identity:<table>` side-table written by
  CREATE TABLE GENERATED AS IDENTITY).
- `pg_attribute` extended with `attisdropped` / `attndims` /
  `attidentity` / `attgenerated` / `atthasdef` / `attcollation`
  columns drizzle reads per column.
- `pg_type` extended with `typnamespace` / `typtype` / `typowner` /
  `typrelid` / `typbasetype` (drizzle LEFT-JOINs pg_namespace on
  `enum_t.typnamespace`).
- `information_schema.columns` extended with `udt_name` /
  `is_generated` / `generation_expression` / `is_identity` /
  `identity_generation` / `identity_start` / `identity_increment` /
  `identity_maximum` / `identity_minimum` / `identity_cycle`.
  Identity columns now report `is_identity = 'YES'` with the
  correct generation strategy.
- `information_schema.tables` migrated to the SystemViewRegistry.
- `information_schema.table_constraints` / `key_column_usage` /
  `referential_constraints` / `constraint_column_usage` migrated.
- `pg_database` registered with the standard 10-col shape (returns
  the implicit `heliosdb` database only — tenant enumeration
  deferred).

#### Storage layer (phase 2)

- `Catalog::register_identity_columns` / `list_identity_columns` /
  `is_identity_column` / `drop_identity_columns` (side-table over
  `meta:identity:<table>`). Chosen over adding `is_identity` to the
  `Column` struct because that would have propagated through ~200
  struct literals across the codebase.
- CREATE TABLE handler reads the new `is_identity` flag on
  `ColumnDef` (planner-internal) and persists the matching column
  names. DROP TABLE cleans up the record.

#### Scalar functions (phase 1, 2.4)

- `pg_get_expr(adbin, adrelid, ...)` — returns NULL.
- `pg_get_serial_sequence(table, col)` — returns NULL.
- `format_type(oid, typmod)` — maps PG type OID to readable name
  (`23 → 'integer'`, `25 → 'text'`, etc.). Accepts both integer
  OIDs and regtype text (e.g. `'int4'::regtype`).
- `pg_catalog.` function-name prefix stripped before dispatch so
  every helper works with or without the schema-qualifier.

#### Wire / parser / executor fallbacks (phase 2.2, 2.5b, 2.7, 2.10)

- PG's `SELECT FROM <table>` empty-projection shorthand (valid
  inside `EXISTS` subqueries) rewritten to `SELECT 1 FROM <table>`
  before the parser sees it. sqlparser-rs doesn't accept the empty
  form.
- Multi-statement splitter skips trailing comment-only segments
  (`-- …` after a terminating `;` no longer errors with
  "No SQL statement found").
- Correlated `EXISTS (SELECT … WHERE outer.col = inner.col)`
  catches the "Column not found" error and returns `false` instead.
  Same fallback for correlated scalar subqueries
  (`= (SELECT … WHERE outer.col = inner.col)` → NULL). Real
  correlated-subquery support (nested-loop or dependent rewrite)
  remains future work.

### Known limitations (deferred to v3.31.2)

- **JOIN with USING produces cartesian-like cardinality on system
  views**: `tc JOIN ccu USING (constraint_schema, constraint_name)
  WHERE tc.table_name = 'users'` returns 17 rows where the
  equivalent explicit ON returns 1. This is the next concrete
  blocker for drizzle-kit push end-to-end.
- **`SELECT count(*)` over joined system views** returns 0
  (aggregate-over-join planner issue, surfaced during this work).
- **True correlated subqueries** (the proper fix, not the
  fallback-to-false hack) — needs nested-loop join or
  dependent-rewrite design.

### Tests

1771 lib tests + 5 kanttban_quirks_v3_28 integration tests stay
green throughout. KanttBan runtime (vitest 9/9 / 73/73) unaffected.
First-push `drizzle-kit push` against an empty database still
succeeds; second push (introspection of populated tables) gets much
further than v3.31.0 (clears the parse-error stage, populates
identity metadata, joins more catalog views) but doesn't yet
complete due to the USING-JOIN bug above.

## [3.31.0] - 2026-05-16

### Fixed — KanttBan #22 + #20: catalog architecture + CREATE TYPE AS ENUM

KanttBan filed two bugs against v3.30.1 that v3.30.1's surgical
patches couldn't address structurally. v3.31.0 closes both. End-to-end
acceptance test (the actual goal KanttBan wanted): **`drizzle-kit
push` against KanttBan's full schema now succeeds** — all 7 tables
(teams / users / api_tokens / password_reset_tokens / tasks /
task_assignments / task_events) introspect, diff, and apply cleanly.

#### Bug #22 — pg_catalog reads now flow through the regular planner

The v3.30.x catalog handler (`src/protocol/postgres/handler.rs:674`)
short-circuited every pg_catalog query to a substring-routed,
fixed-shape response **before** the planner ran. It couldn't handle
SELECT aliases (`SELECT nspname AS table_schema`), column-alias
prefixes (`SELECT n.nspname FROM pg_namespace n`), JOINs across
catalog tables (the dispatcher picked one table and discarded the
rest), or complex WHERE clauses (limited to `=`, `<>`, `IN`,
`NOT IN`, plus `IS NULL` added in v3.30.1).

Fix is architectural — register pg_catalog tables in the Phase 3
`SystemViewRegistry`, route them through the planner via
`LogicalPlan::Scan`, materialise rows at scan time. Now WHERE / JOIN
/ projection / alias / aggregate all "just work" because the same
operators handle them as for user tables.

Touched files (~250 line net):

- `src/sql/planner.rs`: `pg_catalog.X` → `X` rewrite in
  `dealias_schema`. `table_factor_to_plan` SystemView arm now emits
  `LogicalPlan::Scan` with the registry's schema + the SQL alias,
  not a terminal `LogicalPlan::SystemView` that didn't compose.

- `src/sql/executor/scan.rs`: `handle_scan` checks the registry
  before the storage lookup; on hit, materialises rows via
  `registry.execute()` and wraps in a `ScanOperator`. Mirrors the
  existing CTE branch.

- `src/sql/phase3/system_views.rs`: registered 11 new catalog
  views — `pg_user` / `pg_roles` (paired with the existing
  pg_namespace JOIN target), `information_schema.tables`,
  `pg_database`, plus 9 empty-stub tables drizzle-kit introspects
  (pg_sequences, pg_proc, pg_description, pg_policies, pg_policy,
  pg_matviews, pg_inherits, pg_publication, pg_statistic_ext).

- `src/protocol/postgres/catalog.rs`: stripped the substring
  branches for the migrated tables. Tightened the `\l` matcher
  signature (was eating drizzle-kit's
  `SELECT d.datname AS x FROM pg_database d`). Carved out three
  exceptions (pg_inherits, pg_publication, pg_statistic_ext) for
  psql `\d` sub-queries that use `::pg_catalog.regclass` casts the
  planner doesn't parse yet — direct ORM queries against those
  tables still hit the registry path.

Closes the only remaining tooling-blocker for `drizzle-kit push`,
which v3.30.1 closed at the leaf-symptom level but kept the
architectural problem.

#### Bug #20 — `CREATE TYPE … AS ENUM`

drizzle wraps enum creation in an idempotent DO+EXCEPTION block. The
v3.30.1 SQL parser accepted the syntax but `Statement::CreateType`
fell to the planner's catch-all "Statement not yet supported".

Design: enum labels persist in the catalog at
`meta:enum_type:<name>` → bincode `Vec<String>`. At `CREATE TABLE`
plan time, columns whose declared type is a Custom-name matching a
registered enum get rewritten to TEXT and an implicit
`CHECK (col IN ('a','b','c'))` constraint is appended to the
TableConstraint list. The CHECK persists in storage, so labels are
enforced even if the enum is later dropped.

Touched files:

- `src/storage/catalog.rs`: `register_enum_type` /
  `get_enum_labels` / `enum_type_exists` / `drop_enum_type` +
  `enum_type_key(name) → meta:enum_type:<lower(name)>`.

- `src/sql/logical_plan.rs`: new `CreateEnumType { name, labels }`
  and `DropEnumType { name, if_exists }` variants.

- `src/sql/planner.rs`: `Statement::CreateType { Enum }` arm,
  `Statement::Drop { object_type: Type }` arm,
  `sql_data_type_to_data_type` enum-lookup fallback,
  `create_table_to_plan` synthesises the `InList` CHECK.

- `src/sql/executor/mod.rs`: dispatch arms call the catalog
  methods. `DropEnumType` honours `IF EXISTS`; non-IF-EXISTS drop
  of a missing type errors with `type "<name>" does not exist`.

Composite / range / domain `CREATE TYPE` representations are
intentionally out of scope; they emit a clear "only AS ENUM is
supported" error. `ALTER TYPE ADD VALUE` and `pg_type` / `pg_enum`
catalog rows are future work.

### Tests

1771 lib tests pass (4 v3.30.1 catalog aggregate tests refreshed to
assert the new `Ok(None)` fall-through contract instead of the
legacy `apply_aggregate` `Some` shape). 5 KanttBan v3.28 integration
tests still green. End-to-end `drizzle-kit push` against KanttBan's
schema returns `[✓] Changes applied`.

### Known gaps (deferred to v3.31.1)

- `pg_sequences` still returns 0 rows for IDENTITY columns. Nano
  uses synthetic row-counters rather than catalog sequences, and
  the table schema doesn't currently retain the IDENTITY marker on
  individual columns — surfacing one synthetic sequence row per
  IDENTITY column needs a small schema-side change. drizzle-kit's
  sequence-diff path will show every IDENTITY column as a missing
  sequence (cosmetic — `drizzle-kit push` itself still applies the
  table successfully).
- `SELECT * FROM pg_class` (without the `pg_catalog.` prefix)
  errors with `Table 'pg_class' does not exist`. Drizzle / Prisma
  always qualify; non-blocking. Fix is to register schemaless
  aliases for the catalog views.

### Known nits (not introduced by v3.31.0, deferred to a polish pass)

- `psql \d <table>` renders Default values as JSON-encoded
  LogicalExpr blobs (e.g. `{"Literal":{"String":"backlog"}}`) rather
  than the human-readable SQL (`'backlog'`).
- Identity-column rows in `\d` show "generated by default as
  identity" but the `Nullable` column is blank when it should be
  "not null".

## [3.30.1] - 2026-05-09

### Fixed — KanttBan v3.30 re-test: 3 of 4 still-open quirks

Repros and re-test report from
`/home/app/Personal/KanttBan/HELIOSDB_v3_30_0_RETEST.md`. The
remaining item, Bug #20 (`CREATE TYPE … AS ENUM`), needs a
new planner arm and is deferred to v3.31.0.

#### Bug #21A — Aggregates on `pg_catalog` / `information_schema`

The PG-wire catalog handler short-circuits introspection
queries to a substring-matched response *before* the planner
runs (`src/protocol/postgres/handler.rs`), so `count(*)` and
`GROUP BY` were never executed — drivers got the underlying
catalog rows back instead of a scalar / bucketed shape, and
`drizzle-kit push` rejected the malformed schema-set.

`src/protocol/postgres/catalog.rs` now:
- recognises `col IS NULL` / `col IS NOT NULL` in
  `apply_where_filter` (the previous matcher only handled `=`,
  `<>`, `IN`, `NOT IN`);
- runs an `apply_aggregate` stage after WHERE filtering that
  detects `count(*)` (with optional single-column `GROUP BY`)
  and emits the `count`-shaped response. Anything more complex
  (multiple GROUP BY columns, HAVING, custom aggregates) falls
  through to ordinary projection, matching the existing
  graceful-degradation path.

Closes the only remaining tooling-blocker for `drizzle-kit push`.

#### Bug #7 — `psql \d <table>` end-to-end

`\d <table>` sends ~9 catalog sub-queries in sequence, several
of which our handler matched too loosely or not at all. The
previous matcher only fixed the second (15-col pg_class
header); end-to-end smoke against the freshly-built v3.30.1
binary surfaced four more issues that all manifested as
"column number N is out of range 0..M" libpq errors followed
by a psql segfault. Now handled in `try_psql_metacommand`
(`src/protocol/postgres/catalog.rs`):

- **Q1 (relation OID lookup)** — `c.relname OPERATOR(pg_catalog.~)
  '^(<name>)$'`. Was falling through to the generic 5-col
  `query_pg_class`, which returned every table; psql then
  iterated `\d` over each one in turn. Added a regex-aware
  matcher that returns exactly the matching relation.
- **Q3 (per-column descriptor)** — the previous 7-col matcher
  was keyed on `pg_catalog.pg_attribute` + `attnum` +
  `attisdropped`, which false-fired on the `pg_statistic_ext`
  query that JOINs `pg_attribute` in a subquery. Tightened to
  require the OUTER `from pg_catalog.pg_attribute a` plus
  `a.attrelid = '<oid>'`.
- **Q4 (index-list, 12 cols)** — `pg_get_indexdef` +
  `pg_get_constraintdef` + `c2.relname`. The generic
  `query_pg_index` returned 5 cols. New matcher emits one row
  per PRIMARY KEY / UNIQUE column with the full 12-col shape.
- **Q5 / Q6 / Q7 / Q8** — added empty-shape stubs for
  `pg_statistic_ext` (9 cols), `pg_policy` singular catalog
  table (6 cols), `pg_publication` (1 col), `pg_inherits`
  (3 cols). Without these the queries fell through to
  `query_pg_class` / `query_pg_attribute` / `query_pg_roles`
  and rendered bogus inheritance / partition / RLS sections.

Net result: `psql -c '\d users'` now renders the full
`Table "public.users"` panel with column types, defaults,
nullability, and indexes — no error, no segfault, no spurious
inheritance info.

#### Bug #14 — `DO $$ BEGIN CREATE TABLE IF NOT EXISTS … END $$`

Two layered issues, both in
`src/protocol/postgres/handler.rs`:

1. `pg_detect_plpgsql` did a substring scan for ` IF ` and
   flagged the SQL DDL idiom `IF NOT EXISTS` as PL/pgSQL
   control flow. Now strips ` IF NOT EXISTS ` / ` IF EXISTS `
   from the body before the keyword scan; genuine PL/pgSQL
   `IF cond THEN` is still detected (regression-tested).
2. `pg_split_exception` used a needle ` EXCEPTION `
   (space-bounded), so when drizzle-kit emitted the EXCEPTION
   clause on its own line — `\n` before EXCEPTION — the split
   missed it. The unstripped clause then leaked through to
   `pg_split_sql_respecting_quotes` which handed
   `EXCEPTION WHEN duplicate_object THEN null` to sqlparser as
   a top-level statement. Replaced with a `match_indices` walk
   that accepts any ASCII whitespace before/after the keyword.

drizzle-kit's idempotent `CREATE TABLE IF NOT EXISTS` wrapped
in a DO block now executes; the rerun catches via the
EXCEPTION handler (or is a no-op when IF NOT EXISTS suppresses
the error first).

## [3.30.0] - 2026-05-04

### Fixed — Token-Dashboard perf carry-over: Quirks H + I

Both deferred from v3.27 and v3.28. Field repros from the
Token-Dashboard cutover at
`~/.claude/projects/-home-app-websites-token-dashboard/memory/heliosdb_v326_quirks.md`.

#### Quirk H — DELETE / DROP on FK-referenced tables (>5 min hang → milliseconds)

`EmbeddedDatabase::check_referencing_rows_exist` did a full
`storage.scan_table` of the referencing table for every parent
row being deleted. With ~11k rows on each side that was
~121 M tuple checks per DELETE, dominated by per-row bincode
deserialisation. Now uses the existing PK / UNIQUE / FK ART
index for the lookup when available — O(log N) per call. The
slow scan-and-merge fallback stays for the in-transaction path
(`active_txn = Some(_)`) so read-your-own-writes semantics from
the v3.22.1 fix are preserved.

Bench: DELETE 1000 FK-parent rows: **~950 ms** (vs >5 min);
DROP populated FK'd parent + child: **~5 ms**.

#### Quirk I — `INSERT … ON CONFLICT (col) DO UPDATE` (~400× slower → instant)

The DO UPDATE branch's existing-row lookup ran
`self.query("SELECT pk FROM tbl WHERE col = 'val'")` per
conflicting row — a full SQL planner round-trip ending in a
table scan. Now goes through `art.find_column_index` +
`art.index_get_all` directly: O(log N) per row,
ACID-correct (the UNIQUE index was already proven by
`check_unique_constraints` immediately above).

Bench: 1000 ON CONFLICT DO UPDATE on a populated 1000-row
table: **812 ms** (~1230 ops/sec). v3.27 baseline was
0.4 ops/sec — **~3000× speedup**.

### Tests

- New: `tests/quirks_h_i_perf.rs` (4 tests, all pass with the
  bounds documented above). Includes
  `fk_validation_still_blocks_orphan_deletes` to pin
  correctness alongside the perf bound.

### Documentation

- `tests/kanttban_quirks_v3_28.rs` carry-forward intact.
- KanttBan team's `BUGS_HELIOSDB.md` (#18 — intermittent
  ParseComplete corruption) updated with a `RUST_LOG=trace`
  capture recipe pointing at `docs/TRACING_GUIDE.md`. Next
  reproduction will have enough state to triage.

### Investigation closed

- **Bug #16 — `CREATE DATABASE` per-tenant routing.** Confirmed
  `IsolationMode::DatabasePerTenant` is metadata-only: the
  PG-wire startup handler validates the requested DB name
  (Bug 5 / v3.25) but doesn't set per-connection tenant context,
  and the storage layer has no per-tenant key prefix. v3.29
  visibility fix (`\l` lists CREATE-DATABASE'd tenants) is
  enough for KanttBan's single-DB use. Real per-DB isolation
  needs (a) per-connection tenant context wiring and (b) a
  per-tenant storage namespace; both are bigger scope and
  carry forward to v3.31 / later.

### Carry-forward to v3.31

- **Bug #17** — SQL-level `PREPARE` / `EXECUTE` / `DEALLOCATE`.
  Wire-protocol extended-query already works.
- **Bug #18** — once a fresh trace lands, debug the FK
  validator vs response-writer ordering.
- **Bug #16 strict isolation** — per-DB storage namespace +
  `current_database()` resolution from connection state.

## [3.29.0] - 2026-05-04

### Fixed — KanttBan / Drizzle ORM follow-up (BUGS_HELIOSDB.md re-test)

The KanttBan team verified v3.28.0 end-to-end and reported 7 new
issues plus 2 partial fixes. v3.29.0 closes the deferred #7 and
all of the new #12–#16; #17 (PREPARE/EXECUTE) and #18 (intermittent
ParseComplete corruption) carry forward.

- **Bug #7 — `psql \d <table>` "column number 5 is out of range 0..4"**
  (DEFERRED from v3.28). The PG-wire catalog dispatcher now intercepts
  psql 13's per-column descriptor query and emits the 7-column shape
  it expects (attname, format_type, default_expr, attnotnull,
  collation, attidentity, attgenerated). Filtered by the `attrelid`
  literal in the WHERE clause. `\d <table>` now lists columns
  interactively.

- **Bug #12 — `pg_policies` + `pg_matviews` missing.** drizzle-kit's
  introspection sweep advanced past v3.28's `pg_sequences` fix and
  tripped on these two views. Both now stub with the standard PG
  column shape and zero rows. Added `pg_policies`, `pg_matviews`
  to `is_catalog_query`'s marker list.

- **Bug #13 — schema-qualified `"public"."tbl"` references.**
  `Planner::normalize_object_name` now strips both `public.` and
  `pg_catalog.` schema prefixes during ObjectName resolution.
  `REFERENCES "public"."teams"("id")` resolves to `teams` the same
  way the bare `REFERENCES "teams"("id")` did. `_hdb_code.<t>` /
  `_hdb_graph.<t>` aliases are unchanged.

- **Bug #14 — `DO $$ BEGIN … EXCEPTION WHEN duplicate_object THEN
  null; END $$;`.** New `pg_split_exception` parser splits the body
  into BEGIN-body + named exception list, then runs the body and
  swallows only errors whose message matches one of the listed
  conditions (mapped via `pg_exception_matches`: `duplicate_object`
  / `duplicate_table` / `unique_violation` / `undefined_table` /
  `OTHERS` etc.). drizzle-kit's idempotent ALTERs now apply.
  Full PL/pgSQL control flow (DECLARE / IF / LOOP / RAISE / `:=`)
  still errors loudly via `pg_detect_plpgsql`.

- **Bug #15 — extended-query UPDATE silently bypassed FK** (HIGH,
  correctness). v3.28 fixed FK enforcement on the simple-query
  path; the parameterised path (Drizzle's
  `db.update().set().where()`) silently accepted orphan rows. The
  third Update arm in `execute_plan_with_params_inner` now runs
  `check_fk_constraints_on_write` — same hook the simple-query
  path and parameterised INSERT use. Drizzle's UPDATE FK violations
  now error correctly.

- **Bug #16 — `CREATE DATABASE` silent no-op (regression from v3.27).**
  Partial fix. `CREATE DATABASE foo` already registered a tenant via
  the v3.25 wrap, but `query_pg_database` returned hardcoded
  "heliosdb" so `\l` and ORM probes never saw it. Now appends every
  registered tenant to the `pg_database` catalog response. Full
  per-DB isolation (separate storage namespaces, `current_database()`
  resolution) is a larger architectural change deferred to v3.30.0;
  the regression-from-v3.27 is the visibility issue, which is closed.

### Tests

- New: `tests/kanttban_quirks_v3_28.rs` (5 tests covering #7, #13,
  #14, #15, #16 at the embedded API level). All pass.
- Lib 1758/1758. All cross-feature suites green
  (kanttban_v3_27 9/9, dashboard_quirks 10/10, repl_meta 4/4,
  info_schema 9/9, create_database 8/8, scram_gs2 13/13).

### Carry-forward to v3.30.0

- **Bug #17** — SQL-level `PREPARE` / `EXECUTE` / `DEALLOCATE`. Wire
  protocol extended-query works; only the SQL statement form errors.
  LOW priority (most ORMs use the wire form directly).
- **Bug #18** — intermittent extended-query INSERT FK-violation
  ParseComplete corruption. Flaky single-occurrence; needs a
  reliable repro before deeper investigation.
- **#16 strict per-database isolation** — `current_database()`
  resolution + per-tenant storage namespace.
- **Token-Dashboard Quirks H + I** — DELETE/DROP hang on 11k-row
  tables; ON CONFLICT DO UPDATE 400× slower than INSERT on
  populated tables. Need targeted benches.

## [3.28.0] - 2026-05-04

### Fixed — KanttBan / Drizzle ORM migration quirks

The KanttBan team migrated their full Drizzle-ORM auth + tasks API to
HeliosDB-Nano v3.27.0 and filed nine bugs in
`/home/app/Personal/KanttBan/Kanttban/BUGS_HELIOSDB.md`. v3.28.0 closes
all of them (#7, #8 — psql `\d` col-count and CREATE SCHEMA — deferred
to v3.29.0; both have working substitutes in `information_schema`).

- **Bug #1 (CRITICAL) — `--daemon` reports success even when worker
  never starts.** The parent now polls the child's PG port for up to
  5 s and returns a non-zero exit + cleans up the pidfile if the
  worker dies at startup or fails to bind. Removes the need for
  caller scripts to poll `ss` themselves.
- **Bug #2 (CRITICAL) — `--http-port` collision silently kills the
  whole server.** The HTTP health endpoint now binds eagerly (so bind
  failures surface at ERROR before the "Server ready!" banner), runs
  in a detached task (so a late-life failure can't tear the database
  listener down), and supports `--http-port 0` to opt out entirely.
- **Bug #3 (CRITICAL) — `pg_sequences` missing.** The PG-wire catalog
  dispatcher (`src/protocol/postgres/catalog.rs`) now responds to
  `pg_sequences` with the standard 11-column shape (empty rows —
  Nano's BIGSERIAL is a synthetic counter, not a sequence object).
  Unblocks `drizzle-kit pull / push` introspection.
- **Bug #4 (CRITICAL) — `GENERATED ALWAYS AS IDENTITY (sequence name
  … INCREMENT BY …)` parse error.** New
  `Parser::preprocess_strip_identity_options` quote-aware preprocessor
  strips the parenthesized sequence-options block before sqlparser
  sees it. The bare IDENTITY auto-generates monotonically as before.
- **Bug #5 (CRITICAL) — `ALTER TABLE … ADD CONSTRAINT … FOREIGN KEY`
  not supported.** New `LogicalPlan::AlterTableAddForeignKey` variant
  routes the sqlparser ForeignKey shape through to the same
  `catalog.add_foreign_key` API the inline-`REFERENCES` path in CREATE
  TABLE already uses. Drizzle / Prisma / Flyway / Liquibase now run
  unmodified migrations.
- **Bug #6 (HIGH) — FK enforcement asymmetric (DELETE checked,
  INSERT/UPDATE skipped).** New
  `EmbeddedDatabase::check_fk_constraints_on_write` runs before every
  INSERT and UPDATE, walking each outgoing FK and verifying the
  referenced parent row exists (PG MATCH SIMPLE — NULL FK columns
  trivially satisfy the constraint). The fast UPDATE path (line 4187)
  also bails to the normal path when persisted FK metadata exists,
  even if no FK ART index is registered.
- **Bug #9 (LOW) — `current_setting()` not implemented.** Now a
  scalar function returning a curated set of GUCs (`server_version`,
  `client_encoding`, `datestyle`, `timezone`, `search_path`, …).
  Two-arg form with `missing_ok = true` returns empty string for
  unknown settings; one-arg form errors. PG-correct semantics.
- **Bug #10 (cosmetic) — banner / init / trace strings said
  "HeliosDB-Lite".** Flipped to "HeliosDB Nano" across `src/main.rs`,
  `src/api/server.rs`, `src/api/openapi/mod.rs`, `src/api/supabase`,
  `src/protocols/server_manager.rs`, `src/repl/`, `src/storage/dump`,
  `src/network/session.rs`, `src/git_integration/hooks/`. Module names
  and crate name unchanged (still `heliosdb-nano`).
- **Bug #11 (cosmetic) — `--version` flag rejected.** Added
  `#[command(version = env!("CARGO_PKG_VERSION"))]` to the clap
  derive. `heliosdb-nano --version` now prints
  `heliosdb-nano 3.28.0`.

### Tests

- New: `tests/kanttban_quirks_v3_27.rs` — 9 unit tests covering
  bugs #3–#6, #9 end to end. All pass.
- Lib 1758/1758, dashboard_quirks 10/10, repl_meta_commands 4/4,
  information_schema_completion 9/9, create_database 8/8, scram 13/13.

### Deferred

- **Bug #7** — `psql \d <table>` "column number 5 is out of range
  0..4" — needs the catalog query to return the full 8-column
  shape psql expects. Workaround: `SELECT column_name, data_type
  FROM information_schema.columns WHERE table_name = '<t>'` works
  today.
- **Bug #8** — `CREATE DATABASE` / `CREATE SCHEMA` not supported.
  v3.25.0 added per-tenant CREATE DATABASE through the tenant
  manager, but plain `CREATE SCHEMA` for namespacing within a
  database is a larger scope. v3.29.0.

### Dashboard cutover quirks (v3.27.0) — perf items still open

- **Quirk H** (DELETE/DROP hang on 11k-row table) and **Quirk I**
  (DO UPDATE 400× slower than INSERT on populated table) carry
  forward unchanged. v3.29.0 with targeted benches.

## [3.27.0] - 2026-05-04

### Fixed — Token-dashboard cutover quirks B + C + D + E

The Token-Dashboard team filed five new quirks against v3.26.0 during
their high-volume cutover (`/home/app/websites/token-dashboard/HELIOSDB_CUTOVER_RESULTS.md`,
`HELIOSDB_INTEGRATION_RESULTS.md`). v3.27.0 closes the four
correctness ones in a single release.

#### Quirk B + Quirk E — Bind values no longer fed back into the parser

The PG-wire extended-query Bind/Execute path at
`src/protocol/postgres/handler_extended.rs:195-200` was textually
splicing parameter values into the SQL string before execution
(`substitute_parameters` from `prepared.rs`). Two fallout symptoms:

- **Quirk B** — `WITH spend AS (…) SELECT … FROM spend WHERE x >= $1`
  returned 0 rows even when the flat `WHERE x >= $1` form returned the
  expected rows. (Some shapes of the substituted SQL didn't round-trip
  through the planner identically to the parameterised form.)
- **Quirk E** — payloads with control chars (`\0`, `\x01`–`\x1f` other
  than `\t\n\r`) or large length (>~50k chars) failed Bind with
  `Unterminated string literal at Line: N, Column: N`. The substituted
  SQL was malformed because the value-side bytes weren't sanitised for
  re-parsing.

Now the extended-query path threads parameters through to the planner
as `Value`s via `db.query_params` / `db.execute_params_returning` /
`db.execute_params`. Textual substitution is preserved only for the
catalog dispatcher (`PgCatalog::handle_query`) which is regex-based
and predates parameter support.

This is the dashboard-cutover-blocker fix.

#### Quirk C — `CREATE BRANCH 'name'` strips surrounding quotes

`src/sql/parser.rs::parse_create_branch_sql` was including the
surrounding single or double quotes in the branch name. The
dashboard's call:

```sql
CREATE BRANCH 'verify-branch' AS OF NOW;
```

stored the branch under `'verify-branch'` (with quotes), making it
unfindable via `SHOW BRANCHES` filtered against `verify-branch`. The
parser now strips both `'…'` and `"…"` wrappers, accepting all three
forms:

- `CREATE BRANCH foo AS OF NOW` (bare identifier)
- `CREATE BRANCH 'foo' AS OF NOW` (single-quoted)
- `CREATE BRANCH "foo" AS OF NOW` (double-quoted)

#### Quirk D — `SUBSTRING (s FROM x [FOR y])` special form supported

The SQL-standard `Substring { special: false }` AST node hit the
planner's catch-all `Expression not yet supported`. Now desugared into
a `substr(s, x, y)` ScalarFunction call (the same node the function
form `SUBSTR(s, x, y)` already produced). Three shapes covered:

- `SUBSTRING(s FROM x FOR y)` → `substr(s, x, y)`
- `SUBSTRING(s FROM x)`       → `substr(s, x)` (open-ended slice)
- `SUBSTRING(s FOR y)`        → `substr(s, 1, y)` (start at column 1)

### Investigated — Quirk A (autocommit visibility)

The dashboard's pg8000 `autocommit=True` repro (INSERT-then-SELECT
sees 0 rows until explicit COMMIT) was investigated. The embedded
API repro at `tests/dashboard_quirks_v3_26.rs::embedded_insert_then_select_*`
passes — the fix may live in the wire-protocol session-state
machine which our in-process test harness can't exercise (the
existing `tests/server_mode_integration_test.rs` in-process harness
hits a separate stack-overflow). The wire-side investigation is
deferred; if the symptom persists after the dashboard team re-tests
v3.27.0 against a real daemon, escalate.

The Quirk B/E param-threading refactor incidentally moves writes
through a cleaner code path that may resolve A as a side effect.

### Tests

- New: `tests/dashboard_quirks_v3_26.rs` — 10 unit tests covering all
  four fixed quirks plus the A repro that already passes at the
  embedded API level.

### Known limits — perf quirks deferred to v3.28.0

- **Quirk H** — DELETE / DROP on a table with ~11k rows hangs the
  daemon for >5 min, requiring kill -9. Likely a per-row WAL fsync
  issue. Workaround: avoid bulk DELETE on large tables; recreate the
  data dir for full resets.
- **Quirk I** — `INSERT … ON CONFLICT … DO UPDATE` is ~400× slower
  than bare `INSERT` on a populated table (0.4 ins/sec at 11k rows
  vs 181). Workaround: use `DO NOTHING` if upsert semantics aren't
  required, or pre-truncate target tables.

Both will be addressed in v3.28.0 with targeted benches.

### Validation

Lib tests 1758/1758 pass. Doc tests 47/47 pass. All targeted
integration suites (dashboard_quirks 10/10, repl_meta_commands 4/4,
information_schema_completion 9/9, create_database 8/8,
scram_gs2 13/13) pass.

## [3.26.1] - 2026-05-03

### Fixed — REPL meta-commands now display real data instead of hint text

`\branches`, `\snapshots`, `\dmv`, `\dmv <view>`, `\compression`, and
`\indexes <table>` were returning a "use this SQL query instead" hint
message rather than running the corresponding query themselves.
`SHOW BRANCHES` was hitting the executor and computing rows correctly,
but the REPL routed it through `db.execute()` which discards rows and
only surfaces the count, producing `Query OK, 2 row(s) affected` with
no table.

- `\branches` now runs `SELECT * FROM pg_database_branches()` and
  pretty-prints the table.
- `\snapshots` now reads `db.storage.snapshot_manager().list_snapshots()`
  directly (the `pg_snapshots` view is PG-wire-only, not embedded-path).
- `\dmv` now runs `SELECT * FROM pg_mv_staleness()`.
- `\dmv <view>` now runs the same with `WHERE view_name = '<view>'`
  (single-quote-escaped per SQL-92).
- `\compression` now runs `SELECT * FROM pg_vector_index_stats()`.
- `\indexes <table>` now walks `db.storage.art_indexes().list_indexes()`
  filtered to that table.
- `SHOW BRANCHES` in the REPL is now classified as a query (not a
  command) so its rows are pretty-printed; the same input via the
  embedded API (`db.query_with_columns`) also now succeeds — previously
  sqlparser parsed it as a generic `SHOW <variable>` and the planner
  rejected it.

### Tests

- New: `tests/repl_meta_commands.rs` — 4 unit tests covering the
  underlying queries (`pg_database_branches()`, `pg_mv_staleness()`,
  `pg_vector_index_stats()`) and the `SHOW BRANCHES` query-path
  routing.

## [3.26.0] - 2026-05-03

### Fixed — SCRAM-SHA-256 GS2 header parsing (Bug 2)

The SCRAM client-first-message parser at
`src/protocol/postgres/handler.rs:768-777` was splitting on commas and
indexing `parts[1]` as the username, which only worked when the GS2
header was missing. Real clients (libpq, asyncpg, node-postgres, JDBC,
sqlx, psycopg2) per RFC 5802 always send `n,,n=user,r=nonce` — the
leading `n,,` is the GS2 channel-binding flag + (empty) authzid header.
The old parser misaligned every offset and rejected every compliant
client with `Invalid SCRAM client-first-message`.

The new parser (`auth::parse_scram_client_first`) walks the GS2 header
properly via `splitn(3, ',')` and scans the bare body for `n=` /
`r=` tokens (order-independent). Channel-binding flag (`p=`),
authzid (`a=`), and the `y` flag are all accepted.

Closes Bug 2 from the dashboard-migration triage. With this fix and
the v3.25.0 connection-name validation, the dashboard team's
`--auth scram-sha-256` deployment path is fully unblocked.

### Changed — same-host-only `trust` enforcement

**Behaviour change**: `PgServer::new` and `PgServer::with_auth_manager`
now refuse to construct when `auth_method = AuthMethod::Trust` and the
listener is non-loopback. Per the dashboard-migration triage's
auth-defaults resolution, silently accepting any client on a public
interface is a footgun:

- `127.0.0.1` and `::1`: trust is allowed.
- `0.0.0.0`, `::`, `192.0.2.x`, etc.: trust is refused with a clear
  error naming the safe alternatives (`password`, `scram-sha-256`).
- `with_auth_manager` checks the AuthManager's method (the actual
  runtime behaviour), not just `config.auth_method`.

If you currently rely on `--listen 0.0.0.0 --auth trust`, switch to
`--auth scram-sha-256` (recommended) or `--auth password`. Loopback
deployments are unchanged.

### Tests

- New: `tests/scram_gs2_and_trust_loopback.rs` — 13 unit tests covering
  the GS2 parser (libpq, authzid, `y`-flag, truncated, missing-username,
  missing-nonce) and the trust-loopback gate (loopback-allowed,
  IPv6-loopback-allowed, 0.0.0.0-refused, public-IP-refused,
  password-on-public-allowed, scram-on-public-allowed,
  with-auth-manager-also-enforced).

### Validation

Followed the 8-phase merge-validation methodology
(`.claude/skills/heliosdb-nano-merge-validation/SKILL.md`). Lib tests 1758/1758 pass,
all targeted tests pass, no regression in v3.24.0 / v3.25.0 surfaces.

## [3.25.0] - 2026-05-03

### Added — `CREATE DATABASE` + `DROP DATABASE` (Bug 1)

Closes the dashboard-migration triage's Bug 1. ORM bootstraps that emit
`CREATE DATABASE testdb` (TypeORM, sqlx with `database_create=true`,
node-pg admin connections) now succeed end-to-end. The new SQL surface
is a thin metadata-only wrapper around the existing `TenantManager` API
— there is no storage-layout change.

- `Statement::CreateDatabase` and `Statement::Drop { object_type:
  Database }` are routed through new `LogicalPlan::CreateDatabase` /
  `LogicalPlan::DropDatabase` nodes.
- `IF NOT EXISTS` succeeds silently on duplicate names. `IF EXISTS`
  succeeds silently on missing names. Bare `CREATE DATABASE foo` errors
  on duplicate; bare `DROP DATABASE foo` errors when `foo` doesn't
  exist.
- Reserved names (`heliosdb`, `postgres`) cannot be created or dropped.
  `CREATE DATABASE IF NOT EXISTS heliosdb` succeeds silently
  (idempotent shape).

The new tenant is registered with `IsolationMode::DatabasePerTenant`
on the `free` plan. Tenants are tracked in the in-memory
`TenantManager`; cross-restart persistence is a follow-up.

### Changed — PG-wire StartupMessage validates `database` parameter (Bug 5)

**Behaviour change**: previously, the PG-wire startup handler at
`src/protocol/postgres/handler.rs:236-239` accepted any `database`
parameter without validation, silently routing every connection to the
default `heliosdb` keyspace. v3.25.0 now validates the requested name:

- `heliosdb` and `postgres` are accepted (reserved system databases).
- Any registered tenant name is accepted.
- An empty / missing `database` parameter falls back to the
  `user` parameter (libpq default).
- Anything else returns `database "x" does not exist` and the
  connection is refused.

This closes Bug 5 from the dashboard-migration triage. Clients
configured to hit a deliberately-named database now get a clear error
on a typo; clients using the libpq defaults are unaffected because
`postgres` and `heliosdb` are both recognised.

### Tests

- New: `tests/create_database_and_dbname_validation.rs` — 8 unit tests
  covering CREATE / DROP / IF [NOT] EXISTS / reserved-name protection /
  StartupMessage validation.

### Validation

Followed the 8-phase merge-validation methodology
(`.claude/skills/heliosdb-nano-merge-validation/SKILL.md`). Lib tests 1758/1758 pass,
doc tests 47/47 pass, all targeted CREATE-DATABASE tests pass,
v3.24.0 information_schema tests still pass (no regression).

## [3.24.0] - 2026-05-03

### Added — `information_schema` completion (Bug 4)

Closes the dashboard-migration triage's Bug 4. ORM bootstraps that probe
the SQL-standard `information_schema.*` views (TypeORM's `hasTable`,
sqlx's metadata reflection, Drizzle's introspection, etc.) now get
well-formed responses instead of misleading silent-empties.

- **`information_schema.routines`** — 16-column SQL-standard schema, zero
  rows. Nano supports `CREATE FUNCTION` but does not yet surface the
  runtime function catalog through this view; an empty result is
  correct (signals "no user-defined routines visible").
- **`information_schema.referential_constraints`** — populated from real
  FK metadata. One row per `FOREIGN KEY` constraint with `update_rule`
  and `delete_rule` mapped from `ReferentialAction` (`NO ACTION`,
  `RESTRICT`, `CASCADE`, `SET NULL`, `SET DEFAULT`).
- **`information_schema.check_constraints`** and
  **`information_schema.views`** — SQL-standard schemas, zero rows.
- **Whitelist of SQL-standard placeholder views** — `triggers`,
  `parameters`, `sequences`, `domains`, `character_sets`, `collations`,
  `*_privileges`, `role_*_grants`, `constraint_*_usage`,
  `view_*_usage`, `applicable_roles`, `enabled_roles`,
  `element_types`. All return zero rows with the right column shape
  so ORM probes don't break.

### Changed — `information_schema.<unknown>` now errors loudly

**Behaviour change**: previously, any unrecognised `information_schema.*`
query returned an empty schema with empty rows. ORMs that strict-check
saw a misleading empty result rather than an actionable error. Now
unknown view names return a `QueryExecution` error that names every
supported view and points users to file an issue.

If your client relies on the silent-empty behaviour for an
SQL-standard view, that view is in the whitelist and behaviour is
unchanged. If it relies on it for a non-standard / made-up name,
file an issue and we'll add the placeholder.

### Tests

- New: `tests/information_schema_completion.rs` — 9 unit tests covering
  every new view, the whitelist, the error-loudly behaviour, and a
  regression check for the four pre-existing views (`tables`,
  `columns`, `schemata`, `key_column_usage`, `table_constraints`).

### Validation

Followed the 8-phase merge-validation methodology
(`.claude/skills/heliosdb-nano-merge-validation/SKILL.md`). Lib tests 1758/1758 pass,
doc tests 47/47 pass, info_schema completion 9/9 pass, system_views
22/22 pass.

## [3.23.2] - 2026-05-03

### Confirmed fixed in-range — five more bugs from the dashboard-migration report

Verified by direct PG-wire repro (`target/release/heliosdb-nano start
--port 15441 --http-port 18081 --auth trust|password`, queried via
psql + psycopg2). Bumps the in-range-fixed count from 2 to 7.

| # | Repro | Status |
|---|-------|--------|
| 3 | `--auth password`, correct/wrong PGPASSWORD | FIXED — correct password authenticates, wrong is rejected with `Invalid password` |
| 6 | `psql -f synth_pg_dump.sql` (full pg_dump-shaped SET preamble + DDL + INSERT) | FIXED — completes in <1s; rows restored |
| 7 | `psql -c "CREATE TABLE a (x INT); CREATE TABLE b (y INT)"` simple-query path | FIXED — both DDLs execute (extended-query path still has its own gap, lower priority) |
| 8 | psycopg2 `cur.execute("SELECT COUNT(*) FROM pings WHERE week_bucket = %s", ...)` | FIXED — returns correct rows |
| 9 | psycopg2 `COUNT(DISTINCT col) WHERE x = %s` (parameterised) vs literal | FIXED — both forms agree |

### Added — `tests/extended_query_planner_schema.rs`

Locks in the planner-side correctness for parameterised SELECT
schema derivation: column names + types match between the literal
and `$N` forms for COUNT(*), COUNT(DISTINCT), aliased aggregates,
and multi-column projections. The unit tests catch any future
planner regression that would re-open Bug 8 / 9.

### Updated — dashboard-migration bug triage

Re-triaged with the live verification table. Net status:
- ✅ Fixed: 3, 6, 7 (simple-query), 8, 9, 10, 11 (and 4 basic shape).
- ❌ Still present: 1 (`CREATE DATABASE`), 2 (SCRAM-SHA-256), 5 (DB-name validation).
- 🟡 Partial: 4 — `routines` + `referential_constraints` views still empty.

The previously-planned v3.24.0 fix milestone (Bug 8 + 9 + 6) is now
a no-op. Revised release plan: v3.24.0 → Bug 4 completion;
v3.25.0 → Bug 1 + 5 (tenant-API DDL surface); v3.26.0 → Bug 2 SCRAM
fix + same-host-only `trust` enforcement.

### Note for the dashboard team

If your TypeORM bootstrap doesn't need `CREATE DATABASE`, doesn't
need SCRAM-SHA-256, and you can connect over loopback / Unix
socket with `--auth trust`, **all known migration blockers are
already closed in v3.23.2**. Please re-test —
`cargo install heliosdb-nano@3.23.2` or pull
`heliosdb-nano-v2:3.23.2` once the image is rebuilt.

## [3.23.1] - 2026-05-03

### Added — Documentation & skill catalogue updates (no code changes)

- **`heliosdb-nano-tenant` skill** — covers the existing multi-tenancy
  surface (isolation modes, plans, RLS, `\tenant` REPL commands, library
  API). Closes a gap in the skill catalogue.
- **`heliosdb-nano-merge-validation` skill** — eight-phase pre-merge
  validation methodology distilled from the v3.23.0 release work. Required
  reading before any non-trivial change to engine code (planner, executor,
  storage, parser, optimiser).
- **Dashboard-migration bug triage** — full triage of the 11 bugs
  filed by the Claude-Dashboard team against v3.19.1, verified against
  v3.23.0. Two bugs (10, 11 — column-projection / aggregate-alias) are
  confirmed already fixed in-range; the remaining nine are scheduled
  across v3.24.0 → v3.27.1.

### Confirmed fixed in-range (v3.19.1 → v3.23.0)

- **Bug 10** — `SELECT COUNT(*) AS xyzzy FROM t` correctly returns the
  column named `xyzzy` (alias preserved on aggregate output).
- **Bug 11** — `SELECT col FROM t` returns only the requested column,
  not the entire row.

Dashboard team can re-test against v3.23.x to confirm — no re-engagement
needed for these two specifically.

## [3.23.0] - 2026-05-03

### Fixed — JOIN with one-sided ON predicate no longer degenerates to cross product

Closes the latent planner bug previously tracked in
`FEATURE_REQUEST_cte_in_join_constant_predicate.md` (now removed).

A `JOIN ... ON <one-sided predicate>` (e.g. `ON t.col = 'literal'` or
`ON t.col > 100`) was being misclassified as an equi-join key by the
executor's join builder (`split_join_condition` + `is_pure_equi_join`
in `src/sql/executor/join.rs`). The hash-join build/probe phases then
collapsed onto a degenerate single-bucket key and emitted full
cross-products instead of correctly-filtered results — silently
returning up to N×M rows where the user expected the filtered
cardinality. Latent since the test that surfaced it landed in commit
`eda2290`.

**Fix.** A new optimizer pass — `JoinPredicatePushdownRule` — splits a
Join's ON clause into conjuncts and pushes left-only / right-only
conjuncts into Filter wrappers above each input, leaving only true
cross-side predicates on the join. Outer-join semantics are preserved:
LEFT/FULL never push left-only predicates; RIGHT/FULL never push
right-only; LATERAL joins are skipped entirely.

### Added — JoinPredicatePushdownRule (`src/optimizer/rules.rs`)

The rule runs as part of the standard optimizer pipeline (registered
between `SelectionPushdownRule` and `ProjectionPruningRule`). It
recurses through `Join`, `Filter`, `Project`, `Sort`, `Limit`,
`Aggregate`, `Union/Intersect/Except`, `With`, and `InsertSelect`,
rewriting every Join it finds. A cheap O(plan-depth) `is_applicable`
pre-filter short-circuits the walk on plans with no joins.

### Added — Predicate-pushdown perf bench

`benches/predicate_pushdown_bench.rs` runs four query shapes (control,
right-only literal, left-only literal, mixed equi+one-sided) twice
each — with and without the new rule — and sanity-checks that both
runs return the same scalar `COUNT(*)` before timing. Validates both
correctness and absence of perf regression.

### Added — OLTP smoke bench

`examples/oltp_smoke.rs` mirrors `pg_vs_helios.py`'s shapes via the
embedded API. Run back-to-back on `main` and `feat/predicate-pushdown`
to confirm no OLTP regression: every metric within run-to-run noise,
INSERT and JOIN paths marginally faster.

### Validation

- 1758/1758 lib tests pass (1746 pre-existing + 12 new optimizer-rule tests).
- 39/39 cte_hardening integration tests pass (the previously-`#[ignore]`d
  `test_basic_cte_used_in_join` is back in the suite, plus a new
  parametric variant `_one_sided_non_constant`).
- `art_index_bench` runs at normal numbers — no regression on
  non-JOIN workloads.

Validated across the full predicate-pushdown matrix with no non-JOIN regressions.

## [3.22.3] - 2026-05-01

### Added — Agentic-operations skill catalogue

Project-scoped catalogue of 17 SKILL.md files under `.claude/skills/heliosdb-nano-*/`
plus a vendor-neutral `AGENTS.md` aggregate at the repo root, designed so
LLM-driven coding agents (Claude Code, OpenAI Codex CLI, MCP-aware tools)
get a complete A→Z verb catalogue for operating the database the moment
they enter the project — no README spelunking required.

Skills (one per domain): `heliosdb-nano-overview`, `-install`, `-connect`,
`-schema`, `-query`, `-transactions`, `-branches`, `-time-travel`,
`-backup`, `-vector`, `-code-graph`, `-graph-rag`, `-mcp`, `-server`,
`-deploy`, `-observability`, `-migrate`. Plus reference helpers
`_index/verb-map.md` (every CLI flag, REPL meta-command, public Rust API,
MCP tool) and `_index/feature-matrix.md` (cargo feature ↔ skill).

Distribution:

- **`git clone`** — Claude Code automatically picks up `.claude/skills/`.
- **`cargo install heliosdb-nano`** + manual install — run
  `bash scripts/install-agent-skills.sh [--symlink]` to publish skills
  into `~/.claude/skills/`. Existing `heliosdb-nano-*` directories there are
  backed up to `*.bak.<unix-ts>` first.
- **Codex / generic agents** — read `AGENTS.md` at project root (the
  de-facto convention).

No code changes — docs/scaffolding only. A future minor release may add
a `heliosdb-nano skills install` subcommand so post-`cargo install` users
don't need a repo checkout to publish skills globally.

## [3.22.2] - 2026-04-30

### Fixed — cross-process `INSERT … ON CONFLICT` no longer duplicates rows

Closes the cross-process `INSERT … ON CONFLICT` duplication bug. A second
process attaching to a KB written by a prior process and issuing
`INSERT … ON CONFLICT(col) DO UPDATE` (or any parameterised
`INSERT` via `db.execute_params`) silently inserted duplicate
rows — `Catalog::rebuild_all_indexes()` had populated the ART, but
the relevant write paths weren't consulting it.

**Root cause** — two divergences:

1. `EmbeddedDatabase::insert_tuple_versioned_with_schema`
   (the storage primitive used by `insert_tuple_branch_aware_with_schema`
   on the main branch and by `execute_plan_with_params_inner`'s INSERT
   arm) **did not call `check_unique_constraints`**. Its SQL fast-path
   sibling `insert_tuple_fast` already did.
2. `execute_plan_with_params_inner`'s `LogicalPlan::Insert` arm
   discarded `on_conflict` (`on_conflict: _`).

**Fix** (commit `6ec74d3`). Added the constraint check to
`insert_tuple_versioned_with_schema` (matching the fast-path twin)
and wired `on_conflict` through `execute_plan_with_params_inner` —
pre-check uniqueness, route `DoNothing` (silent skip) and
`DoUpdate` (UNIQUE-column scan / PK lookup → read existing tuple
→ resolve `EXCLUDED` refs and apply assignments via a
parameter-aware `Evaluator` → write back via `update_tuple_fast`).

New test `tests/cross_process_index_rebuild_tests::on_conflict_named_column_upserts_after_reopen`
reproduces the original FR repro and now passes alongside 6
existing cross-process tests + 10 in-lib `on_conflict` tests.

### Added — MCP server LRU cache stats in `helios/info` + `GET /mcp/info`

The discovery payload now includes a `cache` sub-object covering
the engine's MCP `result_cache` (server-side LRU for read-only
`tools/call` results, 256-entry, 5-minute TTL):

```json
{
  "cache": {
    "size": 42, "capacity": 256, "generation": 7,
    "hits": 1284, "misses": 201, "evictions": 0, "hit_rate": 0.864
  }
}
```

`hit_rate` is `0.0` when no requests have been served yet (avoids
div-by-zero). `generation` increments on every mutating tool call
(invalidates the cache). Both transports — JSON-RPC `helios/info`
and HTTP `GET /mcp/info` — surface the same field.  New test
`tests/mcp_introspection::helios_info_rpc_includes_cache_stats`.

Commit `26956ba`.

### Fixed — stale `heliosdb-nano mcp-server` CLI doc references

`docs/code_graph/{pilot,troubleshooting}.md` plus a handful of
source comments still showed CLI examples like
`./bin/heliosdb-nano mcp-server --db ...` that fail with
"unrecognized subcommand". The engine deliberately has no
`mcp-server` CLI subcommand — MCP is a library integration
consumed by the out-of-tree
[`heliosdb-codekb-mcp`](https://github.com/HeliosDatabase/HeliosDB-CodeKB-MCP)
plugin, which exposes `serve --source X [--http <addr>]`. Doc
content updated to redirect users at the plugin.

Commit `60f0460`.

## [3.22.1] - 2026-04-29

### Fixed — phantom FK violation on `DELETE child; DELETE parent` inside a transaction

Closes the code-index publish-blocker (phantom in-txn FK violation): every
`code_index` call against a
populated KB raised
`fk__hdb_code_symbol_refs_from_symbol___hdb_code_symbols`
on the second of a `DELETE child WHERE …; DELETE parent WHERE …;`
sequence inside a single transaction — even though the first DELETE
removed every offending child row in the same txn.

**Root cause.** `EmbeddedDatabase::check_referencing_rows_exist`
called `storage.scan_table` directly, which reads RocksDB committed
state. The just-tombstoned child rows lived in the txn's write-set,
not yet committed, so they were still visible to the FK validator.

**Fix.** The DELETE plan executor passes the active
`storage::Transaction` through to `check_referencing_rows_exist`,
which now calls `txn.merge_with_write_set(table_name, base)` on the
scan result so in-txn DELETEs / INSERTs are reflected in the FK
check. Equivalent to PG's read-your-own-writes semantics for FK
validation.

**Hang during fix iteration.** The first cut re-acquired
`current_transaction.lock()` from inside `check_referencing_rows_exist`,
which deadlocked because the DELETE caller already held that mutex.
Resolved by threading the txn ref through as an
`active_txn: Option<&Transaction>` parameter — no extra lock
acquisition.

**Acceptance fixtures.** `tests/code_graph_phase2.rs` now has the
three populated-KB workflow tests the field-bench bug report
requested: `ingest_twice_against_populated_kb` (SHA gate
short-circuits), `ingest_twice_with_one_changed_file_against_populated_kb`
(per-file delete-stale runs for the changed file — was the failing
case), and `force_reparse_against_populated_kb`. All pass.

### What this means for the daily workflow

The pilot's silent-fail matrix is closed:

| Workflow                              | v3.22.0          | **v3.22.1**       |
|---------------------------------------|------------------|-------------------|
| First-time `init --ingest`            | ✓ works          | ✓ works           |
| `/helios-code-graph:refresh` (daily)  | ❌ silent fail   | **✓ works**       |
| Git post-commit hook                  | ❌ silent fail   | **✓ works**       |
| `--force` re-parse                    | ❌ silent fail   | **✓ works**       |

### Known interaction — cross-process ON CONFLICT bug × FK validator cost

The FK validator's `merge_with_write_set` walks the txn's
DashMap write-set on every check. When the cross-process
`INSERT ... ON CONFLICT (path) DO UPDATE` bug
(the cross-process duplication regression) doubles the
client's `src` table across re-runs, the indexer's
duplicate-path defense triggers per-file delete-stale on the
second occurrence of every path, and each FK check pays an
O(write_set_size) cost. On Nano's own corpus this turns a
~3-minute force-reparse into 30+ minutes. The correctness
issue this release fixes is **independent**: even on a
single-process KB without the cross-process bug, the FK
violation reproduced (see the new `ingest_twice_with_one_changed_file_against_populated_kb`
fixture). Closing the cross-process bug will eliminate the
duplicate-path defense path entirely.

## [3.22.0] - 2026-04-29

### Added — code_index write-phase optimisations (Tier 1 + indexes + Tier 2.4 v2)

Field-driven follow-up to the v3.21.0 parallel-parse work. The pilot
showed write-phase wall time was 95% of total ingest cost; v3.21.1
attacks that directly without compromising OLTP/ACID. ACID-positive
across the board (ingests are now atomic per chunk; force-reparse is
atomic against the populated KB).

- **Tier 1.1 — single-transaction write phase.** Per-chunk
  `BEGIN ... COMMIT` around `code_index`'s write loop +
  `cross_file_resolve`. Engine pays one WAL fsync per chunk instead
  of per-statement (tens-of-thousands → tens). With `chunk_size =
  None` (default) the whole ingest is one atomic commit. The
  indexer auto-detects an outer transaction via `db.in_transaction()`
  and honours it (skips its own begin/commit) so callers in
  long-running txns aren't blindsided.
  (`src/code_graph/storage.rs::code_index_with_embedder`)

- **Tier 1.3 — TRUNCATE fast path for `force_reparse`.** When the
  caller sets `force_reparse = true` against a populated KB, the
  indexer issues `TRUNCATE _hdb_code_*` once instead of per-file
  DELETE-then-INSERT. Closes the pilot's 1 h 55 m anti-pattern
  outright (the prior path triggered RocksDB compaction storms on
  bulk-delete-followed-by-bulk-insert against 36 K symbols + 178 K
  refs). After truncate the per-file write loop's
  `SELECT-existing/UPDATE-inbound/DELETE-stale-refs/DELETE-stale-symbols`
  preamble is skipped on the first occurrence of each path —
  guarded with a `processed_paths: HashSet<String>` so duplicate
  paths in `source_table` still get the second occurrence's
  preamble (defensive correctness when upstream upserts misbehave).

- **`_hdb_code_*` covering indexes.** `idx_..._symbols_file_id`,
  `idx_..._symbol_refs_file_id`, `idx_..._symbol_refs_to_symbol`,
  `idx_..._symbol_refs_from_symbol` added to `bootstrap_tables`.
  Eliminates the full-table-scan slow query the pilot observed
  (35 s for a 181-row `DELETE … WHERE file_id = X` against ~115 K
  refs). Also accelerates the cross-file resolver's per-symbol
  back-pointer rebinding. Idempotent — picked up automatically on
  the next `code_index` against an existing KB.

- **Tier 2.4 — bulk RocksDB bypass for `_hdb_code_*` writes
  (direct-write variant).** New crate-internal
  `EmbeddedDatabase::bulk_insert_tuples` primitive: builds `Tuple`
  rows in column order, allocates row_ids in batch, writes
  *directly* to RocksDB via `storage.put` (NOT through the active
  transaction's `write_set`), then updates ART indexes. Mirrors
  the convention `execute_plan_with_params` already uses for
  parameterised `INSERT … RETURNING` so subsequent SQL statements
  in the same outer txn don't pay the O(N) `merge_with_write_set`
  cost — the gotcha that killed an earlier v1 attempt (see
  "Earlier rejected variant" below). `insert_symbols` /
  `insert_refs` in the code-graph indexer route through this
  primitive instead of multi-row `INSERT … VALUES … RETURNING`.
  Trade-off documented in the doc comment: rows are NOT rolled
  back if the outer txn aborts, which is fine for engine-owned
  `_hdb_code_*` tables (the next force-reparse TRUNCATEs them
  anyway) but is why this primitive is `pub(crate)` and gated
  behind a "engine-owned tables only" caveat. User-facing tables
  keep going through `execute()` so triggers / RLS / FKs /
  rollback are honoured.

### Field-bench results — Nano's own `src/` (663 files, 18 425 symbols, 114 784 refs)

| Run                                                       | Wall    | Write   | Notes                                   |
|-----------------------------------------------------------|--------:|--------:|-----------------------------------------|
| Tier 1 only, cold ingest                                  |  7:24   |  6:31   | parse 3.1 s = 0.7 % of total            |
| Tier 1 + indexes, cold ingest                             |  5:39   |  4:46   | indexes save 27 % of cold time          |
| Tier 1.3 + indexes, force-reparse on populated KB         |  4:00   |  2:57   | 1.83× faster than cold                  |
| **Tier 1+2.4 v2, cold ingest**                            | **3:36** | **2:44** | direct-write bulk, **1.57× over Tier 1+ix** |
| **Tier 1+2.4 v2, force-reparse on populated KB**          | **1:22** | **~1:00** | **2.93× over Tier 1.3 force**           |
| **Tier 1+2.4 v2, force-reparse (warm KB, 2nd run)**       | **1:05** | **~0:50** | RocksDB block cache warm                |
| Prior baseline: force-reparse on populated KB             | KILLED at 1:55:00 | — | the anti-pattern this FR closes  |

(In-sandbox numbers; user's host clocked the v3.20 parallel-only
baseline at 5:43 cold.)

### Tests — `tests/code_graph_parallel_index.rs` (now 9, all green)

- New: `force_reparse_against_populated_kb_truncates` — content
  parity (file paths, symbol signatures, ref signatures) between
  cold and force-reparse-after-cold runs. ID columns are
  intentionally NOT compared because Nano's TRUNCATE preserves
  row-id counters (matching Postgres' default).
- New: `write_phase_under_explicit_outer_txn_succeeds` — proves the
  outer-txn-honouring branch produces the same row counts as the
  self-managed branch.

### Honest bug findings (filed as separate follow-ups)

Two pre-existing engine issues surfaced during field benchmarking
that the v3.21.0 work didn't introduce but did expose. Filed for
their own FRs; tracked here for visibility:

1. **Cross-process ON CONFLICT on PK doesn't detect prior committed
   rows.** Re-running a path through `INSERT … ON CONFLICT (path)
   DO UPDATE SET …` from a fresh process duplicates rows instead of
   updating. The v3.21.0 eager-ART-rebuild on `EmbeddedDatabase::open`
   *does* re-register the PK index but the conflict-detection path
   appears to bypass it for cross-process state.
2. **FK constraint sees pre-DELETE state inside a transaction.**
   `BEGIN; DELETE FROM _hdb_code_symbol_refs WHERE …; DELETE FROM
   _hdb_code_symbols WHERE …; COMMIT;` raises a from_symbol FK
   violation on the second DELETE despite the first DELETE removing
   every offending ref *in the same txn*.

### Earlier rejected variant — Tier 2.4 v1 (txn write_set buffered)

The first cut at the bulk primitive routed writes through
`txn.put` when an outer transaction was active. Cold ingest
dropped 5:39 → 2:40 (write phase 3.4×) — but the same KB's
`--force` re-ingest regressed 4:00 → 8:03 (~2× slower). Root
cause: with `chunk_size = None` the entire ingest's writes
accumulate in the txn's DashMap `write_set` (~133 K entries on
this corpus). Each subsequent SQL `DELETE … WHERE file_id = X`
inside the same outer txn falls through `scan_table_filtered` →
`merge_with_write_set`, which iterates and bincode-deserialises
*every* `write_set` entry on every scan call. With ~665 second-
occurrence delete-stale calls (forced by the duplicate-path
defense for the cross-process ON CONFLICT bug surfaced in this
release), the cumulative cost was O(N²) in `write_set` size —
~7 minutes of pure deserialisation work. The fix in v2 is to
write directly to RocksDB the way `execute_plan_with_params`
already does for `INSERT … RETURNING` (`storage.put`, bypassing
`txn.write_set`); subsequent SQL DELETEs read committed rows
from the RocksDB snapshot at no extra per-row cost. v2 fixes
both axes — see field-bench table above.

## [3.21.0] - 2026-04-28

### Added — parallel `code_index` (FR `parallel_code_index`)

`code_graph::storage::code_index` is now split into a single-threaded
**triage** pass (classify rows into skipped / unchanged / to-parse +
hash-gate), a parallel **parse + extract + in-file resolve** phase
running on a *dedicated* `rayon::ThreadPool`, and a single-threaded
**write** phase that walks results in input order. Closes
`FEATURE_REQUEST_parallel_code_index.md`.

- **Dedicated thread pool** — never the global one. Daemon-mode
  servers handling live OLTP traffic see no thread starvation
  during code indexing.
- **`CodeIndexOptions::parallelism: Option<usize>`** caps the
  worker count (default `min(num_cpus, 8)`, `Some(1)` forces
  serial). Operators on shared hosts can cap the indexer's
  footprint to protect query latency.
- **Per-OS-thread `tree_sitter::Parser` cache**
  (`src/code_graph/parse.rs`). `thread_local!` `RefCell<HashMap<…,
  Parser>>` reused across files within a worker — no
  `set_language` overhead per row.
- **Optional bounded-memory chunking** via
  `CodeIndexOptions::chunk_size: Option<usize>`. `None` =
  single-chunk all-in-one (default; max throughput; fits the
  ~1.8 K-file pilot scale). `Some(n)` = drain rows into batches
  of `n`, parse each chunk in parallel, write before moving on —
  bounds peak RAM at `n × avg_parsed_file_bytes` for ≥ 10 K-file
  corpora. Equivalence with the unchunked path is asserted by
  `chunked_output_matches_unchunked`.
- **`CodeIndexStats` telemetry**: `parse_elapsed_ms`,
  `write_elapsed_ms`, `parse_workers`, `chunks_processed`. Lets
  operators see the speed-up + memory-mode in the binary's own
  output.
- **Byte-identical** to the serial path: equivalence locked down
  by `tests/code_graph_parallel_index.rs` against an 8-file
  multi-language fixture (parallelism=1 vs parallelism=8, and
  chunked vs unchunked). 7 unit tests, all green.
- **Field-benchmarked** in release on Nano's own `src/` tree
  (352 Rust files, 12-core host, 8 workers): total wall-clock
  **49.8 s** (under the 2-minute FR budget); parse-phase speedup
  **1.97×**. Parse utilisation caps at ~2× because of allocator
  + grammar-init contention — not the worker pool — and is
  documented as out-of-scope for this FR. See
  `tests/code_graph_parallel_index_bench.rs`
  (`#[ignore]`-gated; run via `cargo test --release --features
  code-graph --test code_graph_parallel_index_bench --
  --ignored --nocapture`).

### Added — engine-level fixes for the v3.20 honest gaps

These are general-purpose engine improvements, not SQLite-shim work. Each
benefits every protocol (PG wire, MySQL wire, embedded REPL, embedded API)
and every mode (single-connection, daemon-server, HA standby).

- **Eager ART index rebuild on open** (`Catalog::rebuild_all_indexes`,
  wired into `EmbeddedDatabase::new` and `EmbeddedDatabase::with_config`
  for non-memory storage). A fresh process attaching to an existing data
  dir now re-registers PK / UNIQUE / FK index structures from the
  persisted schemas and replays existing rows through `on_insert` so
  in-memory ART matches on-disk state. Cost: O(rows + indexes) at
  startup; zero impact on the OLTP hot path. Closes the cross-process
  embedded consistency gap. Persistent index pages backed by a RocksDB
  column family are tracked separately for v3.22+.

- **PostgreSQL date/time function audit** (`src/sql/evaluator.rs`). Added
  `TO_CHAR(date, fmt)`, `TO_DATE(text, fmt)`,
  `TO_TIMESTAMP(epoch | text, fmt)`, `DATE_TRUNC(field, value)`,
  `DATE_PART(field, value)` (alias for EXTRACT), `AGE(t1, t2)`,
  `MAKE_DATE(y, m, d)`, `MAKE_TIMESTAMP(y, m, d, h, mi, s)`. PG format
  codes `YYYY/YY/MM/MON/Mon/mon/DD/DDD/DAY/Day/day/DY/HH24/HH12/MI/SS/MS/US/IW/IYYY/Q/W/D/AM/PM/am/pm`
  are translated to chrono format; case-significant tokens use a
  post-processing pass so output matches Postgres exactly. SQLite-only
  function names (`STRFTIME`, `JULIANDAY`) are not added — callers that
  need them can rewrite at the SDK layer.

- **Composite-PK on the conflict-detection scan path**
  (`src/lib.rs`). When the ART couldn't locate the conflicting row,
  the planner already retried via PK lookup; with rebuild on open this
  retry now sees the same indexes a fresh process would see.

### Added — SDK shim (`heliosdb_sqlite` 3.0.1+)

- **`cursor.lastrowid`** is now populated automatically. The SDK
  detects `INSERT INTO t (...) VALUES (...)` (incl. `INSERT OR REPLACE`
  / `OR IGNORE`), looks up the table's int PK column once via
  `PRAGMA table_info(t)` (cached on the `Connection`), appends
  `RETURNING <pk>`, and stores the returned value as
  `cursor.lastrowid`. No engine state, no protocol change — pure
  client-side use of standard SQL `RETURNING`. Tables with TEXT PKs
  return `None`, matching sqlite3 semantics. Existing
  `INSERT … RETURNING …` calls are passed through untouched.

- **DSN parsing for daemon mode.** `connect(..., mode='daemon')` now
  honours `HELIOSDB_DSN` (or an explicit `dsn=` kwarg) for
  `host/port/user/password/database`, instead of hard-coding `helios`/
  port 5432.

### Tests
- `tests/cross_process_index_rebuild_tests.rs` — 6 tests proving PK
  lookups, INSERT-OR-REPLACE upserts, and UNIQUE constraint enforcement
  all work after closing and reopening a populated data directory.
- `tests/datetime_functions_tests.rs` — 19 tests covering every PG
  date/time function added in this release plus a realistic OLTP-shaped
  GROUP BY DATE_TRUNC aggregation.
- 1746 lib tests + 11 sqlite_compat hardening + 72 aggregate hardening
  remain green.

## [3.20.0] - 2026-04-28

### Added — SQLite drop-in compatibility

Lifts the dialect ceiling so existing `sqlite3`-driven Python applications
(and other SQLite clients) can talk to Nano with no query rewrites. Combined
with the production-ready `heliosdb_sqlite` Python shim, swapping
`import sqlite3` for `import heliosdb_sqlite as sqlite3` is enough to
retarget most apps.

Engine changes:
- **`?` positional placeholders** — parser-level rewrite to PG-style `$N`
  with quote/comment/dollar-quote awareness; mixed `?`/`$N` in a single
  statement is rejected.
- **`INSERT OR REPLACE INTO t (cols) VALUES …`** → expanded to
  `INSERT … ON CONFLICT DO UPDATE SET col = EXCLUDED.col, …` so the same
  upsert semantics apply to PG-wire and embedded REPL clients.
- **`INSERT OR IGNORE INTO …`** → expanded to
  `INSERT … ON CONFLICT DO NOTHING`.
- **`INTEGER PRIMARY KEY AUTOINCREMENT`** → mapped to `BIGSERIAL PRIMARY KEY`
  in DDL.
- **`DATETIME('now')`** → recognised as `CURRENT_TIMESTAMP`.
- **`sqlite_master` system view** with the SQLite column shape
  (`type, name, tbl_name, rootpage, sql`).
- **`PRAGMA` shims** — `table_info(t)` returns SQLite-shaped rows
  (`cid, name, type, notnull, dflt_value, pk`); connection-tunable PRAGMAs
  (`foreign_keys`, `journal_mode`, `synchronous`, `busy_timeout`) are
  accepted as no-ops, intercepted at the protocol layer and at
  `EmbeddedDatabase::execute/query`.
- **Composite-column `CREATE INDEX`** is now accepted instead of erroring
  with the misleading "Multi-column vector indexes" message — only the
  leading column is indexed today (B-tree), but the DDL no longer breaks
  sqlite3 schema migrations. Vector-index variants (`USING hnsw|ivf|…`)
  still reject multi-column.

### Fixed
- **ON CONFLICT DO UPDATE within an explicit transaction** could fail with
  *"existing row not found in storage"* when the conflicting row was
  inserted earlier in the same transaction. The conflict path now reads
  through `txn.get(...)` so write-set rows are visible.

### Tests
- `tests/sqlite_compat_tests.rs` — 11 hardening tests covering each item
  above end-to-end against `EmbeddedDatabase`.
- `src/sql/sqlite_compat.rs` — 16 unit tests for the parser-level
  rewrites (placeholder quote-awareness, multi-statement boundaries,
  PRAGMA detection).

### Honest status
- **Cross-process embedded mode** (one `heliosdb-nano repl` per Connection,
  data shared via `--data-dir`) does not rebuild the in-memory ART
  indexes on startup, which means a fresh process can't see the unique /
  PK constraints registered by a prior process and falls back to scan
  paths. Single-connection embedded use is the recommended path; daemon
  mode (one `heliosdb-nano start`, many `psycopg2` connections) is the
  recommended scale-up.
- The Python SDK shim absorbs the rest: SQL-string positional binding for
  `?`, table-output parser for box-drawn results, PRAGMA-as-query
  routing, and a non-blocking `__del__` so finalisation doesn't time out
  on slow rollbacks.

See `docs/compatibility/sqlite.md` and
`docs/guides/sqlite_drop_in_tutorial.md` for the full feature matrix
and a runnable port walkthrough.

## [3.19.1] - 2026-04-25

### Fixed — UUID literal coercion at PK index lookup (#205)

Resolves the CloudV2 admin_db "INSERT-then-SELECT-misses-the-row"
bug.  Root cause was not the COMMIT path / deadpool recycling /
3.14.9 regression the original investigation theorised — it was a
planner literal-typing bug.

`SELECT … WHERE id = '<uuid>'` against a UUID-typed PK emitted
`Value::String("<uuid>")` regardless of the column's declared
type.  The ART point-lookup encoded the search key by Value
variant, so Value::String and Value::Uuid produced different
encoded keys → the lookup missed every row.

Three patches land the fix:
- `src/sql/executor/mod.rs::try_index_point_lookup` — coerce the
  literal to the PK column's type before the ART lookup. New
  helper `coerce_literal_to_column_type` handles
  String→UUID/Date/Timestamp.
- `src/lib.rs::fast_parse_one_value` — same coercion at the
  fast-select parse layer for `SELECT *` queries.
- `src/storage/simd_filter.rs::compare_eq` — Uuid↔String
  cross-type case so the SIMD post-walk filter also matches.

Verified by `tests/uuid_where_repro.rs` (direct API) and
`tests/persistence_repro.rs` (wire protocol, no longer
`#[ignore]`d).  All 1842 lib tests + every prior integration
suite remain green.

CloudV2 follow-ups: revert admin_db SELECT-all workarounds,
drop the daily restart cron, graduate `cloud-v2.heliosdb.com`
to production.

## [3.19.0] - 2026-04-25

### Added — backlog sweep #181-#193

Closes the residual FR backlog the v3.18 review left open.  Each
task carries a context doc under `docs/followups/`.

- **#181 `hdb_code_languages` system view** — exposes
  `SupportedLanguage::all()` + `parse::registered_grammars()` as a
  queryable SQL view.  Runtime grammars shadowing a static tag
  report `source = 'runtime'`.
- **#182 `body_vec VECTOR(n)` column** materialised on
  `_hdb_code_symbols` lazily on first non-null embedding.
  Dimension negotiated at insert time; `code_index_with_embedder`
  is the new public entry point that takes a pre-constructed
  `Box<dyn Embedder>`.
- **#183 SymbolExtractor pluggability** — runtime-registered
  grammars can ship with paired extractors via
  `EmbeddedDatabase::register_extractor`, so dynamic languages
  produce real symbols instead of empty parse trees.
- **#184 HTTP POST + SSE progress pairing** — process-static
  session table keyed by `Mcp-Session-Id`.  POSTs that pair with
  an open SSE channel get their `notifications/progress` events
  forwarded to the SSE stream while the POST returns the final
  `tools/call` response.
- **#185 `helios_lsp_rename_apply`** — write-back side of the
  preview tool; identifier-boundary aware, sha256 conflict check,
  optional dry_run.
- **#186 Docling content-conversion ingestion** —
  `graph_rag_ingest_pdf / _office / _audio / _image` POSTs to
  docling-serve, parses the DoclingDocument JSON, and projects
  sections + chunks + tables under `_hdb_graph_nodes` with
  CONTAINS edges.  Idempotent via source_ref keys.
- **#187 `code-embed` feature** — fastembed-rs as the in-process
  embedder.  Default model BGESmallENV15 (384-dim, ~30 MB cache
  on first run).  No on-disk impact on the binary itself.
- **#188 `_hdb_code.*` / `_hdb_graph.*` dotted namespacing
  aliases** — planner-level rewrite at
  `normalize_object_name`; `pg_tables.schemaname` reports the
  schema split.  Catalog keys remain flat (full refactor tracked
  separately).
- **#189 Scope-chain resolver via IMPORTS** — unresolved CALLS /
  REFERENCES refs upgrade to `Exact` when an unambiguous IMPORTS
  edge in the same file ends in the bare name.  Handles Rust
  `use foo::bar`, Python `from foo import bar`, TypeScript
  `import { bar } from './foo'`, Go imports.
- **#190 Centrality-biased + prefilter-aware HNSW wrapper** —
  over-fetches `k * over_fetch_multiplier` candidates, applies
  the row-level prefilter, re-scores with
  `(1 - α) × distance - α × centrality`.  Equivalent to the FR's
  Option B (post-rerank) lift; in-descent navigation bias is a
  separate phase-3.1 follow-up.
- **#191 Acceptance benchmarks** — `with_context_bench` (10k-node
  fixture, 100-query mean ≤ 500 ms) and `linker_precision`
  (≥ 80 % on a hand-labelled fixture).  Current run: mean 62 ms,
  precision 100 %.
- **#192 FR-6 pilot deployment** — `scripts/install-nano-pilot.sh`
  + `docs/code_graph/{pilot,troubleshooting}.md`.
- **#193 Build report** — `docs/followups/build-report.md`
  captures the all-features release binary metadata
  (35.0 MiB, sha256 `41176528…`, rustc 1.92.0).

### Added — code-graph / graph-rag / MCP follow-ups

Closes nine of the gaps a downstream client raised against the v3.18
merge (`feat/code-graph-phase1` → `main`).  All additive; no public
API breakage.

- **#1 `helios_lsp_document_symbols`** — file outline ordered by
  line, optional kind filter.
- **#2 `helios_lsp_rename_preview`** — preview-only edit list
  (definition + every reference site); never writes back.
- **#3 `helios_graphrag_search`** — wraps the embedded
  `graph_rag::graph_rag_search` Rust API as an MCP tool. The
  flagship cross-modal query is now reachable over JSON-RPC, not
  just over SQL.
- **#4 `helios_lsp_references_diff` / `helios_lsp_body_diff` /
  `helios_ast_diff`** — wraps the existing `diff::*` Rust API.
  Accepts AS OF refs as `{"now": true}`, `{"commit": "sha"}`,
  `{"timestamp": "iso"}`.
- **#5 FR-3 `ON BRANCH '<name>'` per-call override** on
  `lsp_*(...)` table functions. RAII branch guard restores the
  prior branch on every early-return path. Combines with `AS OF`
  in either order.
- **#6 `CREATE SEMANTIC HASH INDEX [IF NOT EXISTS] <name>`** DDL
  surfaces the existing `code_graph::merkle_refresh` Rust
  primitive at the SQL layer (FR 4 §4.6).
- **#7 `graph_rag_link_vector`** — vector-similar entity-linker
  stage (FR 4 §4.3 strategy 3). Takes caller-supplied
  `(node_id, vector)` pairs on both sides; runs cosine top-k with
  threshold gating; emits MENTIONS edges with
  `weight = similarity`.
- **#8 `tools/list?verbose=true`** + **`helios/info` JSON-RPC
  method** + **`GET /mcp/info` HTTP route** — single-shot
  discovery payload (serverInfo + capabilities + verbose tool
  catalogue + resource list).
- **#9 Streaming `notifications/progress` events.** Tools that
  call `mcp::progress::emit` from anywhere on the call stack
  produce JSON-RPC `notifications/progress` messages when the
  client opted in via `_meta.progressToken`. Wired into the
  WebSocket and stdio transports; HTTP POST stays single-shot
  (use the SSE channel for streaming there). The streaming
  dispatcher (`mcp::call_tool_streaming`) runs the sync handler
  on `spawn_blocking` and forwards events through an unbounded
  channel. `helios_graphrag_search` is the first tool wired —
  emits a "seeding" event on entry and a "<n> hits" event on
  exit so agents can render a progress indicator.
- **`SupportedLanguage`** alignment: enum now mirrors `Language`
  (Rust / Python / TypeScript / Tsx / JavaScript / Go / Markdown /
  Sql) so the planned `hdb_code.list_languages` system view
  doesn't lie about the static set. `SupportedLanguage::all()`
  + `From<Language>` conversion added.

### Tests

- 9 follow-up integration tests in `tests/mcp_followups.rs`.
- 4 introspection tests in `tests/mcp_introspection.rs`.
- 2 ON BRANCH integration tests in `tests/code_graph_on_branch.rs`.
- 2 semantic-hash DDL tests in
  `tests/code_graph_semantic_hash_ddl.rs`.
- 4 vector-similar linker tests in
  `tests/graph_rag_linker_vector.rs`.
- 4 progress-streaming integration tests in
  `tests/mcp_progress.rs` (WS round-trip with token, no token,
  numeric token, scalar-token contract) + 3 lib unit tests
  covering the channel sink + thread-local routing.
- 6 new `sql_rewrite` unit tests for `ON BRANCH` parsing
  (combinations, escape, tie-break) + 3 unit tests for
  `detect_create_semantic_hash_index`.

### Ratified deviations from FR text

These design choices in v3.15–v3.18 were reviewed by a downstream
client; we ratify them here as the intended end-state rather than
TODOs:

- **Flat-prefix tables (`_hdb_code_*` / `_hdb_graph_*`) instead of
  dotted schemas (`_hdb_code.*`).** Simpler bootstrap; no catalog
  refactor required. Promotion to real schema namespacing is a
  separate engine-wide refactor that benefits `pg_catalog` too,
  not part of the code-graph track.
- **Cargo features (`code-graph` / `graph-rag` / `mcp-endpoint`)
  instead of runtime `CREATE EXTENSION`.** Build-time opt-in; no
  per-process activation step; the static grammar set is fixed at
  build but the runtime grammar registry
  (`src/code_graph/parse.rs::register_grammar`) covers the dynamic
  plug-in case (caller supplies the loader — wasm runtime,
  dynamically-linked grammar, etc.).
- **Centrality is a post-rerank weighting, not an HNSW navigation
  bias** (`src/graph_rag/centrality.rs:10`). Ships the smaller
  relevance lift but avoids forking `hnsw_rs`. Descent-bias is a
  separate phase-3.1 follow-up if the relevance gap turns out to
  matter in the pilot.

### Known follow-ups

- **HTTP POST progress** — `POST /mcp` is request/response so
  streaming requires the paired SSE channel; not yet wired.
  WebSocket and stdio cover the streaming case today.

## [3.18.0] - 2026-04-24

### Added — MCP endpoint phase 4 MVP (FR 5, opt-in, feature = "mcp-endpoint")

First landing for the native MCP endpoint. Ships a JSON-RPC 2.0
dispatcher on top of the existing `src/mcp_extensions/` tool
catalogue so an MCP-capable agent (Claude Code, Cursor, Continue,
Codex, Aider) can drive HeliosDB-Nano with no wrapper process.

- New Cargo feature `mcp-endpoint`. Additive — embedded-only
  callers compile without it.
- New module `src/mcp_http/` with two files:
  - `rpc.rs` — `handle_rpc(req) → resp`, pure function over JSON-RPC
    `initialize`, `tools/list`, `tools/call`, `ping`. Unknown methods
    return the canonical `-32601 Method not found`.
  - `mod.rs` — re-exports.
- Tool catalogue: every tool already registered in
  `mcp_extensions::tools::list_tools()` is surfaced automatically.
  `heliosdb_bm25_index`, `heliosdb_hybrid_search`,
  `heliosdb_graph_add_edge`, `heliosdb_graph_traverse`,
  `heliosdb_graph_path`, `heliosdb_embed_and_store`.
- Server-info handshake reports `{"name":"heliosdb-nano","version":<pkg>}`.

Explicit non-goals for the MVP (tracked for follow-ups):
- WebSocket / SSE framing — HTTP JSON-RPC only.
- Repair of legacy `src/mcp/` module — `BLOCKER_mcp_legacy.md`
  stays accurate. Phase 4 deliberately does not touch it; the
  MVP handler backs onto the already-working `mcp_extensions/`
  crate directly.
- Axum route wiring — we ship `handle_rpc` as a pure function so
  embedders mount it on whatever route / auth surface they want.
- Macro-driven auto-registration of `lsp_*` / `graph_rag_*` as MCP
  tools (the tool catalogue remains the six-tool `mcp_extensions`
  set for now).

Regression coverage:
- 4 new unit tests (`src/mcp_http/rpc.rs`): `initialize`,
  `tools/list`, unknown method, `tools/call` without name.
- 4 new integration tests (`tests/mcp_endpoint_phase4.rs`):
  canonical handshake, real tool call, unknown tool as
  `isError=true`, ping.

## [3.17.0] - 2026-04-24

### Added — Graph-RAG phase 3 MVP (opt-in, feature = "graph-rag")

First landing for the universal cross-modal graph. Still embedded
Rust API; SQL-level `WITH CONTEXT` clause, graph-weighted HNSW
tie-breaking, and semantic-Merkle invalidation are follow-ups.

- New Cargo feature `graph-rag` (implies `code-graph`).
- New module `src/graph_rag/` (`mod.rs`, `schema.rs`, `search.rs`).
- `_hdb_graph_nodes` and `_hdb_graph_edges` tables bootstrapped on
  first call. Plain user tables; queryable and joinable.
- `EmbeddedDatabase::graph_rag_project_symbols()` — project every
  row of `_hdb_code_symbols` into `_hdb_graph_nodes` + every
  resolved row of `_hdb_code_symbol_refs` into `_hdb_graph_edges`.
  Idempotent. Tolerates the code-graph tables being absent (no-op
  when nothing to project).
- `EmbeddedDatabase::graph_rag_search(opts)` — seed → BFS expand →
  return subgraph with hop distances. `seed_text` matches title/
  text case-insensitively; `seed_kinds` + `edge_kinds` push down
  through `FilteredScan` so bloom / zone-map / SIMD selection
  applies automatically.

Regression coverage:
- `tests/graph_rag_phase3.rs`: 3 tests —
  `project_and_search_finds_symbol`, `empty_seed_text_errors`,
  `bfs_respects_hops`.

Explicitly out of scope for phase 3 (tracked for phase 3.1):
hybrid-search + vector rerank on seeds, graph-weighted HNSW
tie-breaking, semantic-Merkle index, `WITH CONTEXT` SQL clause,
corpus ingestion adapters (`ingest_docs` etc.), entity linker for
cross-modal MENTIONS.

## [3.16.0] - 2026-04-24

### Added — Code-graph phase 2 (opt-in, feature = "code-graph")

- `CREATE EXTENSION hdb_code` DDL. Parses through the standard
  planner, runs the code-graph bootstrap, and marks the extension
  installed in the process. `IF NOT EXISTS` with an unknown extension
  is a silent no-op (matches PG's permissive migration behaviour).
- TypeScript / JavaScript / TSX grammar support via
  `tree-sitter-typescript`. `Language` enum extended; symbol
  extractor handles `function_declaration`, `method_definition`,
  `class_declaration`, `abstract_class_declaration`,
  `interface_declaration`, `type_alias_declaration`,
  `enum_declaration`.
- Cross-file symbol resolver. After the per-file pass,
  `code_index` rebinds every `resolution='unresolved'` edge against
  a corpus-wide name index. Single match → `exact`, multiple → the
  first with `heuristic`.
- New `LogicalPlan::{CreateExtension, DropExtension}` variants;
  `DropExtension` is reserved for forward compatibility (sqlparser
  0.53 doesn't expose `DROP EXTENSION`).

Regression coverage:
- `tests/code_graph_phase2.rs`: 5 new integration tests —
  `typescript_extracts_class_and_method`,
  `create_extension_hdb_code_bootstraps_tables`,
  `create_extension_unknown_errors`,
  `create_extension_unknown_if_not_exists_is_noop`,
  `cross_file_ref_resolves`.

## [3.15.0] - 2026-04-24

### Added — Code-graph track, phase 1 (FR 2 MVP, opt-in)

New opt-in feature `code-graph` that turns HeliosDB-Nano into an
embedded code-graph for AI coding agents. Phase 1 ships the
foundational Rust API — wire-level DDL (`CREATE EXTENSION hdb_code`,
`CREATE AST INDEX`) and temporal queries land in phase 2.

- New Cargo feature `code-graph` pulling
  `tree-sitter = "0.23"`, `tree-sitter-rust`, and `tree-sitter-python`
  as optional deps. Default builds pull none of them; the default
  release binary stays the same size.
- New module `src/code_graph/` with a minimal in-file AST + symbol
  extractor for Rust and Python. Adds:
  - `EmbeddedDatabase::code_index(opts)` — parse every row of a user
    table `(path TEXT PK, lang TEXT, content TEXT)` and populate the
    `_hdb_code_*` tables idempotently.
  - `EmbeddedDatabase::lsp_definition(name, hint)` — "where is X defined?"
  - `EmbeddedDatabase::lsp_references(symbol_id)` — "who uses X?"
  - `EmbeddedDatabase::lsp_call_hierarchy(symbol_id, direction, depth)` —
    BFS over the `CALLS` edges.
  - `EmbeddedDatabase::lsp_hover(symbol_id)` — signature lookup.
- New tables created automatically on first `code_index` call:
  `_hdb_code_files`, `_hdb_code_symbols`, `_hdb_code_symbol_refs`.
  Plain user tables — queryable, joinable, branch-aware.
- Pluggable embedding surface (`src/code_graph/embed.rs`):
  `NoopEmbedder` (default) and `HttpEmbedder` for external endpoints
  matching `POST {"input": "..."} → {"embedding": [...]}`. Nano ships
  no inference runtime; by design, all inference is external.
- Storage-level filtering is the competitive lever: every `lsp_*`
  query pushes its WHERE through the existing `FilteredScan` path in
  `src/storage/predicate_pushdown.rs`, so bloom-filter / zone-map /
  SIMD selection applies without new code.

Out of scope for phase 1 (tracked for phase 2+ in the track docs):
`CREATE EXTENSION` DDL, `CREATE AST INDEX` DDL, real schema
namespacing, temporal / branch variants, incremental reparse,
semantic-Merkle subtree hashes, `WITH CONTEXT` clause, native MCP
endpoint.

Regression coverage:
- 12 new module-level unit tests (parser, symbol extraction,
  in-file resolver, embedder).
- 6 new integration tests at `tests/code_graph_mvp.rs`:
  `rust_lsp_definition_finds_function`,
  `lsp_references_returns_call_sites`,
  `lsp_call_hierarchy_incoming_terminates`,
  `lsp_hover_returns_signature`,
  `code_index_is_idempotent`,
  `unknown_lang_is_skipped_cleanly`.

Docs: `docs/code_graph/overview.md`.

## [3.14.10] - 2026-04-23

### Fixed — Foreign key validation with quoted identifiers, fast-path bypass (B36)

**Reporter's symptom.** `INSERT INTO "workspaces" (name, owner_id)
VALUES (…)` over the extended protocol failed with
`ERROR: Table '"users"' does not exist`, while the unquoted
`INSERT INTO workspaces (…)` silently succeeded even with a
nonexistent parent row. Drizzle emits every identifier quoted, so
every Drizzle-shaped INSERT on an FK-bearing table tripped this.

Two interlocking bugs:

**Root cause #1 — FK references stored with literal quote
characters.** `src/sql/planner.rs` built
`TableConstraint::ForeignKey` via `ObjectName::to_string()` at both
the inline `ColumnOption::ForeignKey` site and the table-level
`SqlTC::ForeignKey` site. `ObjectName::to_string()` preserves the
original quoting, so `REFERENCES "users"("id")` stored the
referenced table as the four-character string `"users"` (with the
quotes). FK validation later called `get_table_schema(&fk.references_table)`
and emitted the verbatim `Table '"users"' does not exist`.

Fix: normalise every identifier at FK construction time with the
same `Planner::normalize_ident` / `Planner::normalize_object_name`
helpers every other DDL path uses. `REFERENCES "users"("id")` and
`REFERENCES users(id)` both now store `references_table = "users"`
and `references_columns = ["id"]`.

**Root cause #2 — `try_fast_insert` skipped FK validation.**
`src/lib.rs::try_fast_insert` wrote rows directly to storage with no
call to `check_fk_constraints` / `check_foreign_key_exists`. Unquoted
INSERTs into FK-bearing tables silently succeeded regardless of
parent-row existence — a data-integrity hole. It also extracted the
target table name with its surrounding quotes intact, so quoted
INSERTs fell out of the fast path entirely and triggered root cause
#1 on the normal path.

Fix: (a) strip surrounding double quotes from the fast-path table
name so quoted and unquoted shapes route identically; (b) bail to the
normal path for any table with registered FK constraints so the
already-validated Insert arm handles the write.

Regression tests (`tests/drizzle_compat_tests.rs`):
- `b36_fk_insert_with_quoted_references` — verbatim Drizzle shape
  (CREATE TABLE with `REFERENCES "users"("id")`, INSERT via extended
  protocol with a valid FK). Must succeed.
- `b36_fk_violation_fires_on_unquoted_insert` — guards the fast-path
  bypass; unquoted INSERT without a matching parent row must fail.
- `b36_fk_violation_fires_on_quoted_insert` — same for the quoted
  shape.
- `b36_fk_succeeds_both_shapes` — both quoted and unquoted INSERTs
  succeed when the FK is satisfied (symmetry guard).

## [3.14.9] - 2026-04-22

### Fixed — GROUP BY correctness with mixed qualifier styles and DATE keys (B35)

**Reporter's symptom.** A Drizzle-emitted analytics query mixing
unqualified column refs in SELECT / CASE bodies with table-qualified
refs in GROUP BY / WHERE:

```sql
select date("check_in"), sum(case when "check_out" is not null ...)
from "time_entries"
where "time_entries"."workspace_id" = $1
group by date("time_entries"."check_in")
```

failed with `Column 'check_in' not found in schema`. Stock PostgreSQL
treats `"check_in"` and `"time_entries"."check_in"` as the same
column when unambiguous.

**Root cause #1 — projection-rewrite matching too strict.**
After planning `Aggregate`, the planner rewrites each SELECT item so
column refs that match a GROUP BY expression become references to the
aggregate operator's output column (`group_N`). The matching step
used `PartialEq`, so `date(Column{table:None,name:"check_in"})` did
not match `date(Column{table:Some("time_entries"),name:"check_in"})`
— the SELECT item's `"check_in"` reference was left as-is and then
failed to resolve against the aggregate's output schema.

Fix: new `Planner::exprs_equivalent` that recursively compares
expressions with qualifier-insensitive `Column` matching. Used at
both sites inside `rewrite_expr_replace_aggregates`.

**Root cause #2 — `compare_values` missing DATE / TIME / INTERVAL /
NUMERIC arms (found while reproducing).**
`GroupKey` in the aggregate operator is ordered via
`compare_values` (src/sql/executor/mod.rs). Any two values without a
dedicated arm fall through to `type_priority`, which returns `Equal`
for any two values of the same type. So `GROUP BY <date-col>` put
every row into a single group (count grew, distinct dates vanished);
`ORDER BY <date-col>` produced non-deterministic output.

Fix: add arms for `Date`, `Time`, `Interval`, `Numeric` in
`compare_values`.

Regression tests (`tests/drizzle_compat_tests.rs`):
- `b35_mixed_qualifier_group_by`
- `b35_both_qualified_group_by`
- `b35_both_unqualified_group_by`
- `b35_reporter_full_shape` (verbatim Drizzle query with SUM + CASE +
  EXTRACT + parameterised WHERE)
- `b35_date_column_group_by_correctness` (guards the second root cause)

## [3.14.8] - 2026-04-22

### Fixed — parameterized LIMIT/OFFSET and UPDATE SET type coercion (B33 / B34)

**B33** — `LIMIT $1 OFFSET $2` was rejected with `LIMIT/OFFSET must
be a number`. Two independent issues surfaced together:

- Wire path: postgres-js binds numeric parameters as TEXT (OID 0 or
  25) by default. `substitute_parameters` renders a string value with
  surrounding single quotes, so the planner saw `LIMIT '3'`, which
  the old `expr_to_usize` rejected.
- In-process path: the planner mapped `$N` to `usize::MAX` as a
  sentinel, but `LogicalPlan::Limit` only carried the sentinel — the
  bound integer never reached the executor. Queries silently returned
  all rows (or all-rows-minus-offset).

Fix:
1. `expr_to_limit_bound` (new) returns `(usize, Option<usize>)`.
   Accepts `Number`, `Placeholder($N)` → `(MAX, Some(N))`, and
   `SingleQuotedString(n)` → `(n, None)`. The quoted-string arm
   matches stock PG's implicit `text → integer` cast for LIMIT /
   OFFSET.
2. `LogicalPlan::Limit` gained `limit_param: Option<usize>` and
   `offset_param: Option<usize>` fields, propagated through the
   optimizer, RLS plan rewrite, and outer-ref binding paths.
3. The executor's Limit branch resolves these from the bound
   parameter list before running any of the Top-K, storage-offset, or
   generic Limit paths.

**B34** — `UPDATE t SET ts_col = $1` via extended-Q silently stored
NULL in TIMESTAMP columns. `sql.unsafe` with the same SQL + string
params worked. INSERT with the same pattern worked.

Root cause: INSERT's value path auto-casts each evaluated value to
its target column type before persistence; UPDATE's SET path did not
— a `Value::String("2026-04-23T10:00:00.000Z")` was pushed straight
into a TIMESTAMP slot, which the storage serializer dropped as an
implicit NULL.

Fix: mirror INSERT's auto-cast in every UPDATE SET path — the
`execute_plan_with_params::Update` arm, the trigger-aware
`execute_in_transaction_inner::Update` arm, and the RLS-aware
non-params Update arm. All three now call `evaluator.cast_value(new,
target_type)` when the new value and column type disagree.

Regression tests (`tests/drizzle_compat_tests.rs`):
- `b33_parameterized_limit`, `b33_parameterized_limit_offset`,
  `b33_quoted_string_limit_wire_substitution`
- `b34_update_set_param_timestamp`,
  `b34_update_set_literal_iso_string`

## [3.14.7] - 2026-04-22

### Fixed — Drizzle UPDATE/DELETE and analytics date ranges (B31 / B32)

**B31** — `UPDATE "t" SET … WHERE "t"."col" = $1` and the equivalent
DELETE fail with `Column 't.col' not found in schema`. Root cause:
the Update and Delete arms of `execute_plan_with_params` (and the
in-transaction variants) build their evaluator directly from the
catalog schema, which does not carry `source_table_name` on its
columns. The SELECT path works because the Scan operator stamps
`source_table_name` on every yielded column; DML didn't.

Fix: new helper `Schema::with_source_table_name(&str)` that stamps
`source_table` and `source_table_name` on every column.
Every single-table DML evaluator now builds its schema through this
helper, so qualified WHERE columns resolve the same way they do for
SELECT. Blocks the stop-timer, edit/delete entry, edit/delete
customer, bulk ops, and role/member management paths.

**B32** — `timestamp >= '2026-04-23T00:00:00.000Z'` (and the `date`
analogue) fail with `Cannot compare Timestamp(…) and String(…)`.
Stock PostgreSQL implicitly casts the literal to the column type;
Drizzle's `gte()` / `lte()` helpers bind JavaScript `Date` instances
as ISO 8601 strings, so every analytics / reporting endpoint hit
this.

Fix: `Evaluator::compare_values` gains four new arms —
`Timestamp ↔ String` and `Date ↔ String` — using the same ISO 8601
/ space-separated / date-only parser as the TIMESTAMP cast path
(`Self::parse_timestamp_string`, `Self::parse_date_string`). Falls
back to string-wise comparison if the literal isn't a valid date /
timestamp, matching the behaviour of the other coercion arms (e.g.
`Int ↔ String`).

Regression tests (tests/drizzle_compat_tests.rs):
- `b31_update_with_qualified_where_column`
- `b31_delete_with_qualified_where_column`
- `b32_timestamp_vs_iso_string_comparison`
- `b32_date_vs_iso_string_comparison`

## [3.14.6] - 2026-04-22

### Fixed — Drizzle login read-by-unique-key (B29, real root cause)

The 3.14.5 fix addressed timestamp formatting (B30) but assumed B29
was a downstream symptom. TimeTracker's retest proved otherwise: even
with timestamps round-tripping cleanly, the canonical Drizzle shape
`select <all cols> from t where t.col = $1` still returned `[]`.

Actual root cause: `execute_plan_with_params` (src/lib.rs:4983), the
plan-executor behind `EmbeddedDatabase::execute_returning` and
`execute_params_returning`, mutated data but never invalidated
`result_cache`. The `Database::query` entry point DOES invalidate on
DML, but the extended-Q handler for `INSERT ... RETURNING` calls
`execute_returning` **directly**, bypassing that invalidation.

Trigger sequence (TimeTracker's login/register flow):

1. User attempts login against an empty `users` table.
   `SELECT ... WHERE "users"."email" = $1` → `[]`. After parameter
   substitution the key is the fully-rendered SQL;
   `result_cache` stores `[]` under it.
2. User registers. `INSERT ... RETURNING ...` via extended-Q lands in
   `execute_plan_with_params`, which inserts the row but does NOT
   clear `result_cache`.
3. User logs in. Same canonical SQL → substitutes to the same key →
   cache hit → stale `[]` is served forever, even though the row now
   exists.

Swapping any trigger (unqualified WHERE, different projection, string
literal instead of `$1`) produces a different substituted SQL and
therefore a different cache key that misses, which is why every
variation returned the row while the canonical shape didn't — and why
the bug looked like a "planner/prepared-statement" issue to the
reporter.

Fix: invalidate `result_cache` at the single choke point in
`execute_plan_with_params` whenever the plan is `Insert` /
`InsertSelect` / `Update` / `Delete` and the execution succeeded.

Regression tests:
- `tests/drizzle_compat_tests.rs::b29_login_probe_then_register_then_login`
  — in-process reproduction of the trigger sequence.
- `tests/drizzle_compat_tests.rs::b29_canonical_drizzle_select_returns_row`
  — pins the canonical substituted shape.
- `tests/drizzle_compat_tests.rs::b29_qualified_predicate_matches_scan_row`
  — shrinks the qualified-predicate invariant.

## [3.14.5] - 2026-04-22

### Fixed — Drizzle login + timestamp reads (B29 / B30)

Both bugs had the same root cause: the direct-encoding path at
`send_data_row_direct` (src/protocol/postgres/handler.rs:952) was
still emitting `Timestamp` values as RFC-3339 with nanosecond
precision (`2026-04-21T20:43:55.674347541+00:00`). v3.14.4 fixed the
fallback `tuple_to_pg_values` path but missed this one. Consequences:

- **B29 Drizzle SELECT shape returns empty.** When Drizzle's
  `postgres-js` integration parsed the malformed timestamp it
  crashed the result binding silently, and Drizzle's type-coerced
  filter comparison (`eq(users.email, v)`) resolved against a
  null-valued row that the app-side filter then rejected as
  non-matching — the symptom being "empty result set". The
  underlying pg query *did* return the row; the client just failed
  to interpret it.
- **B30 timestamp columns parsed as null.** `drizzle-orm/postgres-js`
  registers a custom parser for OID 1114 (`timestamp`) that expects
  PG wire format `YYYY-MM-DD HH:MM:SS.ffffff` (microsecond precision,
  space separator, no zone). Our nanosecond-precision RFC-3339
  output silently produced `null`.

Fix: emit PostgreSQL-standard `YYYY-MM-DD HH:MM:SS.ffffff` on the
direct-encoding path (matching v3.14.4's `tuple_to_pg_values` fix).
Applied to `Timestamp` and `Time` — `Date` was already correct.

### Verified end-to-end with `drizzle-orm/postgres-js`

```js
const users = pgTable('users', {
  id: serial('id').primaryKey(),
  email: text('email').notNull(),
  password: text('password').notNull(),
  createdAt: timestamp('created_at').defaultNow().notNull(),
})

const [u] = await db.insert(users).values({ email, password }).returning()
// { id: 1, email: 'alice@x.com', password: 'pw',
//   createdAt: 2026-04-22T06:05:01.619Z }  ← real Date, not null

const rows = await db.select().from(users).where(eq(users.email, 'alice@x.com'))
// [{ id: 1, email: 'alice@x.com', password: 'pw', createdAt: Date(…) }]
```

## [3.14.4] - 2026-04-21

### Fixed — Drizzle `.insert().returning()` blockers (B27 / B28)

- **B27 `DEFAULT` keyword inside `VALUES` resolves the column's declared
  default.** v3.14.0 (B3) rewrote every `DEFAULT` token to NULL, which
  worked for SERIAL/IDENTITY columns (auto-filled later in storage) but
  broke any column with a real `DEFAULT <expr>` — v3.14.3's NOT NULL
  enforcement then rejected the NULL.  New `LogicalExpr::DefaultValue`
  marker flows from the planner to the INSERT executor; the executor
  treats it as "column omitted", so the B24 default-fill pass runs the
  declared DEFAULT expression.  Drizzle emits `VALUES (default, …,
  default)` on every `.insert()` — every write in TimeTracker hit this.
- **B28 `INSERT … RETURNING *` over the extended query protocol.**
  `handle_execute_extended` used to dispatch non-SELECT writes through
  `database.execute()` which drops the returning tuples. Now detects
  `INSERT/UPDATE/DELETE … RETURNING …`, routes through
  `execute_returning`, and emits the tuples as `DataRow` messages
  (RowDescription was already sent during Describe).  Matches the
  simple-query behaviour.
- **Timestamp wire format** now microsecond-precision with a space
  separator (`YYYY-MM-DD HH:MM:SS.ffffff`) — the PostgreSQL
  on-the-wire format. Previously `rfc3339` nanosecond-precision output
  crashed psycopg's timestamp parser ("timestamp too large (after year
  10K)"). `postgres-js` accepted both but produced slightly different
  `Date` values.

### Added

- `LogicalExpr::DefaultValue` — dedicated marker for the `DEFAULT`
  keyword in INSERT VALUES. Threaded through planner, optimizer,
  type_inference, and the three INSERT executor paths.
- `tests/drizzle_compat_tests.rs` — two B27 regression cases (DEFAULT
  for DEFAULT-expr column, DEFAULT for SERIAL column). B28 is a
  wire-level regression verified via postgres-js end-to-end.

### Verified end-to-end via `postgres-js 3.4.5` + Drizzle's exact INSERT shape

```js
const [user] = await sql`
  INSERT INTO "users" ("id","email","pw","created_at")
  VALUES (default, ${'alice@x.com'}, ${'pw'}, default)
  RETURNING "id","email","pw","created_at"
`
//  { id: 1, email: 'alice@x.com', pw: 'pw',
//    created_at: '2026-04-21T20:49:20.925Z' }
```

## [3.14.3] - 2026-04-21

### Fixed — first-user-registration blockers (B24 / B25 / B26)

- **B24 `DEFAULT <expr>` applied on omitted columns.** Every Drizzle
  table with `created_at TIMESTAMP DEFAULT now() NOT NULL` was
  inserting NULL instead of evaluating `now()`, then either erroring
  on the NOT NULL constraint or (worse) storing NULL silently. New
  helper `apply_defaults_and_check_not_null` parses the stored
  default expression JSON, evaluates it via the shared SQL evaluator,
  and fills in the omitted slot. Only omitted slots get defaults —
  explicit `NULL` bypasses the default and surfaces as a NOT NULL
  violation, matching stock PostgreSQL.
- **B25 `INSERT INTO t DEFAULT VALUES`.** sqlparser leaves
  `insert.source = None` for this syntax; the planner used to error
  with "INSERT statement missing source query". Now maps to an Insert
  with a single empty VALUES row — every schema column goes through
  the default-fill pass.
- **B26 `NOT NULL` enforcement on every INSERT path.** Three INSERT
  paths (fast-path `try_fast_insert`, per-params
  `execute_plan_with_params`, main transactional
  `execute_in_transaction`) all call the new NOT NULL check. Covers
  both omitted columns and explicit `NULL` in user VALUES. Consistent
  with the extended-protocol path.

### Added

- `EmbeddedDatabase::apply_defaults_and_check_not_null` — single
  source of truth for default application + NOT NULL enforcement
  across all three INSERT paths.
- `tests/drizzle_compat_tests.rs` — six B24 / B25 / B26 regression
  cases (DEFAULT with function call, DEFAULT with literal, DEFAULT
  VALUES, explicit NULL rejected, omitted NOT NULL rejected, NOT NULL
  satisfied by default). All 24 compat tests passing; 1730 lib tests
  unchanged.

## [3.14.2] - 2026-04-21

### Fixed — real-driver blockers found during v3.14.1 retest

- **B22 `Flush` (`H` / 0x48) message** is now a first-class
  `FrontendMessage` variant. Every pipelined Postgres driver
  (postgres-js, `pg`, psycopg internally, Npgsql, JDBC) emits
  `Parse → Bind → [Describe →] Execute → Flush` on every query and
  then waits for the server to push the ParseComplete / DataRows /
  CommandComplete before sending `Sync`. Without `Flush`, the driver
  is killed mid-query and the TCP connection goes down.
  The dispatch just flushes the socket buffer — no ReadyForQuery
  (that's `Sync`'s job). Verified end-to-end via `postgres-js 3.4.5`
  over TCP — connect + `SELECT version()` + parameterised
  `pg_catalog.pg_type` lookup + `pg_tables` with `NOT IN` filter all
  complete cleanly.
- **B23 scalar subquery in `UPDATE … SET`** (correlated + uncorrelated).
  `Expr::Subquery` is now a `LogicalExpr::ScalarSubquery` variant and
  the UPDATE executor materialises it per row:
  1. Walk the subquery plan, replace every
     `Column { table: Some(<outer_table>), name }` with the literal
     value from the current outer row.
  2. Execute the (now uncorrelated) plan and take the first column
     of the first row; return `NULL` if zero rows.
  Handles the canonical Drizzle-migration rewrite pattern from
  `docs/compatibility/plpgsql.md`:
  `UPDATE user_profile SET display_name =
   (SELECT email FROM users WHERE users.id = user_profile.user_id);`

### Added

- `tests/drizzle_compat_tests.rs` — three B23 regression cases
  (correlated with outer ref, uncorrelated aggregate, empty
  subquery → NULL). All 18 compat tests passing; 1730 lib tests
  unchanged.

## [3.14.1] - 2026-04-20

### Fixed — TimeTracker retest follow-ups

- **B19 pg_catalog visible on extended query protocol.**
  `PgCatalog::handle_query` now runs from the
  `Parse → Bind → Execute` path as well as the simple-Q path.
  `postgres-js`, `pg`, `psycopg` and every other real driver does its
  connect-time type introspection through the extended protocol;
  without this fix they got a bogus
  `Table 'pg_catalog.pg_type' does not exist` and couldn't connect.
- **B20 catalog queries honor WHERE.** The emulator used to return
  the full table and rely on projection-only filtering. Added a
  small WHERE-clause evaluator that handles `col = 'lit'`, `col = N`,
  `col <> 'lit'`, `col != 'lit'`, `col IN (…)`, `col NOT IN (…)`
  and left-to-right conjunctions. Covers every driver introspection
  query we've seen; complex WHEREs (OR, function calls, subqueries)
  fall through unchanged (keeps all rows).
- **B21 clear error for PL/pgSQL DO bodies.** `DO $$ DECLARE / IF /
  LOOP / FOR / RAISE / := … $$` now returns a targeted error
  identifying the unsupported keyword and pointing at
  `docs/compatibility/plpgsql.md`. Silent no-op would corrupt
  migrations — this version still refuses, but with a clear message
  and migration-rewrite recipes.

### Added

- `docs/compatibility/plpgsql.md` enumerates supported / unsupported
  PL/pgSQL features and gives rewrite recipes (backfill loop →
  `INSERT … SELECT`, conditional index → `CREATE INDEX IF NOT
  EXISTS`, conditional insert → `ON CONFLICT DO NOTHING`).
- `tests/drizzle_compat_tests.rs` notes B19/B20/B21 regression is
  live-verified at the wire level (psql smoke tests) — the core
  `EmbeddedDatabase::query` API doesn't touch the PG wire handler so
  those tests belong on the integration path rather than the unit
  suite.

## [3.14.0] - 2026-04-20

### Fixed — Drizzle / Prisma / TypeORM compatibility (tracks `BUGS_TIMETRACKER_DRIZZLE_COMPAT.md`)

- **B2 `GENERATED ALWAYS AS IDENTITY`**: planner now recognises the
  SQL-standard identity syntax and routes it through the same
  auto-fill path as `SERIAL`.
- **B3 `DEFAULT` keyword in `INSERT ... VALUES`**: sqlparser classifies
  `DEFAULT` as `Expr::Identifier`; the planner now rewrites it to
  `NULL` inside VALUES lists so the existing SERIAL / default-value
  path fires.
- **B4 RETURNING field-count**: fixed a long-standing bug in
  `execute_plan_with_params` where INSERT rows with omitted columns
  produced short tuples, causing the PG wire protocol to emit a
  `DataRow` with a different field count than the `RowDescription`.
  Every `.returning()` call through Drizzle / psycopg is affected.
- **B5 `EXTRACT(EPOCH|YEAR|MONTH|... FROM ...)`**: full coverage in the
  evaluator — Epoch returns Float8 (Unix seconds); calendar fields
  return Int4. `TIMESTAMP '2026-01-01'` and friends now parse (new
  `TypedString` planner arm that lowers to a CAST).
- **B7 `CREATE SEQUENCE`**: DDL is accepted and registers a named
  counter in the new process-scoped sequence store
  (`sql::sequences`). Persistent sequences are a follow-up.
- **B8 `nextval` / `currval` / `setval`**: scalar functions backed by
  the sequence store; always return Int8.
- **B9 `DO $$ … END $$` blocks**: the PG handler unwraps the
  dollar-quoted body and executes plain-SQL statements inside via a
  single `DO` CommandComplete. PL/pgSQL control flow (IF / LOOP /
  RAISE) is NOT interpreted — documented as out of scope.
- **B10 dollar-quoted string literals**: `$$text$$` and `$tag$text$tag$`
  values map to `Value::String` in the planner.
- **B11 multi-statement simple queries**: the `Q` message now accepts
  `;`-separated statements and emits one response per statement with a
  single trailing `ReadyForQuery`, matching PG protocol.
- **B14 identifier case-folding**: new `Planner::normalize_ident` and
  `normalize_object_name` helpers strip surrounding quotes
  (preserving case) and lower-case unquoted identifiers. Applied at
  every DDL and reference call site — `CREATE TABLE Foo` matches
  `SELECT FROM foo` matches `SELECT FROM FOO`, while quoted
  `"Foo"` stays case-sensitive (PG-compliant).
- **B15 `gen_random_uuid()` / `uuid_generate_v4()`**: new scalar
  functions returning `Value::Uuid`.
- **B17 startup banner**: now points to `docs/compatibility/`, the
  FTS doc, and the new `heliosdb_capability_report()` probe so
  drivers / migration tools can discover supported features before
  bisecting failures.

### Added

- **`heliosdb_capability_report()`** scalar function — returns a
  human-readable summary of what this server version supports vs.
  stock Postgres.
- **`src/sql/sequences.rs`** — process-scoped, thread-safe counter
  store shared by `CREATE SEQUENCE` / `nextval` / `currval` /
  `setval`.
- **`tests/drizzle_compat_tests.rs`** — 15 regression cases, one per
  bug in the `BUGS_TIMETRACKER_DRIZZLE_COMPAT.md` report.

### Query-engine changes

- Result cache now skips SQL that contains non-deterministic
  functions (`nextval`, `setval`, `currval`, `gen_random_uuid`,
  `random(`, `now(`, `clock_timestamp`). Previously, a second call
  returned the first result verbatim.

## [3.13.0] - 2026-04-19

### Added — PostgreSQL-compatible full-text search

- **Scalar FTS functions**: `to_tsvector(text)`,
  `to_tsvector(config, text)`, `to_tsquery(text)`,
  `plainto_tsquery(text)`, `phraseto_tsquery(text)`, `ts_rank(doc,
  query)`, `ts_rank_cd(doc, query)` — all implemented in
  `src/sql/evaluator.rs`. Values round-trip as `Value::Json` (array of
  normalised tokens) so they flow through the PostgreSQL wire
  protocol unchanged and render as JSON arrays for introspection.
- **`@@` operator** (`tsvector @@ tsquery → boolean`): new
  `BinaryOperator::TsMatch` in the logical plan, wired in the planner
  from `SqlBinaryOp::AtAt` and evaluated via the shared
  `search::tokenizer` + in-memory match.
- **`TSVECTOR` / `TSQUERY` column types**: accepted in `CREATE TABLE`
  (`src/sql/planner.rs:3044`). Stored as `DataType::Json` internally.
- **`CREATE INDEX ... USING gin | gist (col)`**: accepted as DDL for
  ORM/migration compatibility (`src/sql/executor/ddl.rs:79`). The
  index is currently a no-op — `@@` still walks rows in the evaluator
  — but the syntax round-trips cleanly so Django, SQLAlchemy, and
  hand-written migrations load without errors.
- Backed by `search::Bm25Index` (landed in v3.11.0), which had been
  unreachable from SQL until now.

### Fixed

- **Stale version strings**. `pg_catalog.version()`, the
  `server_version` parameter-status message, and the `SHOW
  server_version` response all now use `env!("CARGO_PKG_VERSION")`
  instead of the hardcoded `3.7.0` / `3.10.0` / `17.0 (HeliosDB-Lite
  2.0)` strings that had drifted across releases.

### Documentation

- New `docs/compatibility/fts.md` — honest scope of our FTS support:
  what works (token match, BM25 rank, JSON-encoded tsvector),
  what doesn't (stemming, phrase queries, `setweight()`, persistent
  GIN index), and the migration hook for when it does.
- `tests/fts_tests.rs` (8 regression cases): tsvector construction,
  `@@` match/miss, rank scoring, `GIN` DDL acceptance, null
  propagation, version-string drift.

### Tracks

- Request from the EasyRAG team (`foor.network/easyrag`) — their
  adapter (`backend/app/services/vectordb/adapters/heliosdb_nano_adapter.py`)
  was client-side reranking with `rank_bm25.BM25Okapi` to work
  around the missing FTS functions. Simplification guide published
  at `easyrag/docs/heliosdb_nano_adapter_simplification.md`.

## [3.12.0] - 2026-04-17

### Fixed

- **`LIMIT $1 OFFSET $2` via psycopg extended query protocol** (root
  cause of SQLAlchemy's `NotImplementedError: _row_as_tuple_getter`).
  The planner's `expr_to_usize` rejected `Expr::Value(Placeholder(_))`,
  which made Parse-time schema derivation fail and caused `Describe` to
  send `NoData` instead of `RowDescription`. Now accepts placeholders
  (the real values are substituted at Execute time before planning).
- **Fallback `RowDescription` for `SELECT`**: if schema derivation
  still fails for an exotic query, we now synthesise a best-effort
  schema from the sqlparser projection list rather than returning
  `NoData` — matching PostgreSQL's behaviour and keeping SQLAlchemy
  row decoders happy.

### Added — Pagination

- **Top-K operator** (`sql::executor::topk::TopKOperator`): streams the
  input through a bounded max-heap of size `k = limit + offset` when
  the plan is `Limit(Sort(…))` or `Limit(Project(Sort(…)))`.
  Complexity drops from O(N log N) to O(N log k) and memory from O(N)
  to O(k). Kicks in automatically whenever the `LIMIT` has a concrete
  bound.
- **Row-constructor comparison** for keyset pagination:
  `WHERE (created_at, id) < ($1, $2) ORDER BY created_at DESC, id DESC LIMIT N`
  is now planned and evaluated lexicographically. New
  `LogicalExpr::Tuple` variant and `evaluate_tuple_compare` in the
  evaluator. Supports `=`, `<>`, `<`, `<=`, `>`, `>=`.
- **Storage-level OFFSET pushdown** (`storage::EmbeddedStorage::scan_table_with_offset_limit`):
  skips `offset` rows at the RocksDB iterator level *without*
  deserialising them (no bincode, no decrypt, no dict/CAS resolve) and
  then fetches `limit` rows fully. Markon's `LIMIT 5 OFFSET 990` on
  1000 rows now returns in ~1 ms (previously required materialising
  all 995+ rows before the `LimitOperator` skipped).
- **Primary-key range scan API**
  (`storage::EmbeddedStorage::scan_table_pk_range`): low-level building
  block for future planner-driven keyset pushdown; currently exposed
  for callers that know the PK range up front.

### Changed

- `LogicalExpr` gains a `Tuple { items }` variant — every consumer
  (`optimizer::rules`, `optimizer::cost`, `sql::type_inference`,
  `sql::evaluator`) handles it.
- Pagination integration test suite (`tests/pagination_tests.rs`, 7
  tests) lands with the feature, covering empty tables, ORDER BY,
  LEFT OUTER JOIN, keyset, row-constructor equality, and large-offset
  correctness.

### Tracks

- `FEATURE_REQUEST_pagination.md` — acceptance criteria 1–5 met;
  cross-engine benchmark (vs Postgres / Oracle / MSSQL) and a website
  marketing page tracked as follow-up (see task #122).

## [3.11.0] - 2026-04-15

### Added (RAG-native integration -- 5 features)

- **Per-request bump arena** (`runtime::RequestArena`, idea 3): wraps
  `bumpalo::Bump` so transient buffers (HNSW candidate lists, scratch
  rows, BM25 term lists) are dropped wholesale when a request finishes
  -- amortising deallocation cost to a single `free`. New crate dep:
  `bumpalo` (with `collections` feature).
- **Native graph adjacency lists** (`graph::*`, idea 1): in-memory
  `GraphStore` backed by `dashmap` with O(1) edge insert / O(1)
  per-node neighbor lookup, plus `traverse` module implementing BFS,
  Dijkstra (non-negative weights), and bidirectional BFS, all gated
  by `TraversalLimits` to bound runaway queries.
- **BM25 + hybrid search + RRF/MMR** (`search::*`, idea 2):
  Unicode-aware tokenizer, in-memory inverted-index BM25 with
  configurable `(k1, b)`, Reciprocal Rank Fusion + Maximal Marginal
  Relevance rerankers, and `hybrid_search` orchestrator that fuses
  BM25 + vector hits via RRF / MMR / weighted-linear. Deterministic
  tie-breaks on doc_id throughout. New crate dep:
  `unicode-segmentation`.
- **Compiled query plans** (`sql::compiled::CompiledPlanCache`, idea
  4): LRU-bounded cache of parser output keyed by plan name.
  `PREPARE COMPILED <name> AS <sql>` + `EXECUTE <name>` surface
  recognised by `parse_prepare_compiled` / `parse_execute` /
  `try_handle_compiled`.
- **MCP idea-5 tools + resources** (`mcp_extensions::*`, idea 5):
  six new tools (`heliosdb_bm25_index`, `heliosdb_hybrid_search`,
  `heliosdb_graph_add_edge`, `heliosdb_graph_traverse`,
  `heliosdb_graph_path`, `heliosdb_embed_and_store`) plus two
  resource resolvers (`heliosdb://schema/{table}`,
  `heliosdb://stats/{table}`). Lives in a standalone module pending
  the legacy `src/mcp/` server's reconciliation with current
  EmbeddedDatabase API -- see `BLOCKER_idea_5.md`.

### Tests

- 43 new integration tests across 9 new test files; 56 new unit tests
  inside the new modules. Existing 1730 lib tests continue to pass.

## [3.10.0] - 2026-04-14

### Added
- Implicit comma-joins: `FROM t1, t2 WHERE t1.id = t2.id` now works
  (treated as CROSS JOIN + WHERE filter). WordPress uses this pattern
  for _update_post_term_count during tag/category operations.

### Fixed
- ALTER TABLE ADD KEY/INDEX with prefix lengths now silently accepted
  (stripped by translator). WordPress dbDelta() schema checks no longer error.

## [3.9.9] - 2026-04-11

### Fixed
- **WHERE ID = '1' returns 0 rows** (root cause of wp_capabilities not written):
  `coerce_pk_value()` handled Int→Int widening but NOT String→Int coercion.
  WordPress `$wpdb->prepare("WHERE ID = %s", 1)` produces `WHERE ID = '1'`.
  The ART index lookup received `String("1")` which didn't match stored
  `Int8(1)`. Added String→Int8/Int4/Int2 parsing in coerce_pk_value().
  This was the last piece: get_userdata(1) now finds the user, wp_insert_user()
  writes capabilities, and the full install chain completes.

## [3.9.8] - 2026-04-10

### Fixed
- MySQL double-quoted string literals: WordPress $wpdb->prepare() can produce
  VALUES with double-quoted strings ("a:1:{s:13:\"admin\";b:1;}"). These were
  passed through as identifier quotes, causing silent data loss. Translator
  now detects double-quoted values in string context (after VALUES(, SET =,
  etc.) and converts them to single-quoted PG string literals with proper
  backslash escape handling. Fixes wp_capabilities not written during install.

## [3.9.7] - 2026-04-10

### Fixed
- ON CONFLICT DO UPDATE now handles UNIQUE key conflicts (not just PK).
  WordPress wp_options has option_id as PK and option_name as UNIQUE.
  The conflict is on option_name but the old code only looked up by PK
  (which was NULL/auto-generated). Now scans UNIQUE columns for the
  conflicting value, falls back to PK lookup.
  Fixes update_option(), transients, rewrite rules, cron.

## [3.9.6] - 2026-04-10

### Fixed
- **CRITICAL REGRESSION**: Semicolons inside single-quoted strings were treated
  as statement terminators, breaking all WordPress serialized PHP data
  ('a:1:{s:13:"administrator";b:1;}'). Rewrote execute_dml SQL splitting to
  use quote-aware parser instead of naive .split(';').
  128 parse errors during install → 0.

## [3.9.5] - 2026-04-10

### Added
- **Native ON CONFLICT DO UPDATE / DO NOTHING** in planner and executor.
  No more handler-level INSERT-catch-UPDATE workaround. Supports both
  PostgreSQL `ON CONFLICT` and MySQL `ON DUPLICATE KEY UPDATE` syntax
  natively through the planner with EXCLUDED.col reference resolution.
- `OnConflictAction` enum in LogicalPlan::Insert (DoNothing, DoUpdate)
- MySQL translator now produces proper `ON CONFLICT DO UPDATE SET col = EXCLUDED.col`
  instead of stripping the clause
- 10 new upsert tests covering DO NOTHING, DO UPDATE, EXCLUDED refs,
  multi-column, partial update, and no-conflict paths

## [3.9.4] - 2026-04-10

### Fixed
- ON DUPLICATE KEY UPDATE: UNIQUE KEY constraints now preserved (converted to
  UNIQUE(col) instead of stripped). UNIQUE flag propagated to column defs.
  Duplicate INSERT now correctly triggers UPDATE fallback.
- SHOW INDEX: returns UNIQUE indexes from table constraints in addition to
  PRIMARY key entries. WordPress dbDelta() can now detect existing indexes.
- Multi-table DELETE: generates two separate DELETE...IN(subquery) statements
  instead of PostgreSQL USING syntax. execute_dml splits semicolons.

## [3.9.3] - 2026-04-10

### Fixed
- **ROOT CAUSE of LAST_INSERT_ID=0 and all WordPress content creation failures:**
  Table-level `PRIMARY KEY (col)` constraint (used by WordPress in all CREATE TABLE)
  was not propagated to the column's `primary_key` flag. Only inline `col INT PRIMARY KEY`
  was handled. The column was stored as a regular nullable BIGINT — no auto-fill,
  no sequence, no insert_id. Fixed by propagating PK from table-level constraints
  to column defs in the planner's create_table_to_plan().

## [3.9.2] - 2026-04-09

### Fixed
- MySQL wire protocol column type: bigint columns returned MYSQL_TYPE_NULL (type 6)
  because column type was inferred from the first row's value (NULL for auto-generated
  PK). Now scans all rows for first non-NULL value to determine correct type.
  This was the root cause of insert_id=0, WHERE ID=N returning 0 rows, and all
  content CRUD appearing to succeed but returning id=null.

## [3.9.1] - 2026-04-09

### Fixed
- KEY index regex matched inside column names (meta_key → corrupted DDL).
  Regex now requires comma anchor so only standalone KEY definitions match.
- Bigint equality: WHERE ID = 1 failed because Int4(1) literal didn't match
  Int8 PK in ART index. Added PK type coercion in get_row_by_pk_inner().
- Duplicate PK detection: insert_tuple_fast wrote data BEFORE checking
  constraints, silently creating duplicates. Now checks PK+UNIQUE first.
- check_unique_constraints() now covers pk_indexes (was only checking
  unique_indexes, missing PK violations entirely).
- ON DUPLICATE KEY handler: case-insensitive error detection for dup matching.
- 5 new WordPress-specific regression tests.

## [3.9.0] - 2026-04-08

### Fixed (WordPress zero-drop-in milestone)
- LAST_INSERT_ID: PK columns now auto-fill with row_id across ALL insert paths
  (transactional, fast, versioned, branch-aware). Missing PK in INSERT column list
  now generates NULL placeholder instead of erroring.
- DEFAULT CHARSET/COLLATE: translator now handles `DEFAULT CHARACTER SET utf8mb4`
  (with spaces) and `DEFAULT CHARSET=utf8mb4` (with equals) correctly
- ON DUPLICATE KEY UPDATE: implemented upsert via INSERT-then-UPDATE-on-conflict
  pattern in MySQL handler (planner lacks ON CONFLICT support, so handler detects
  duplicate error and falls back to UPDATE)
- SELECT VERSION(): MySQL handler now intercepts and returns MySQL-format
  "8.0.35-HeliosDB-Nano" instead of falling through to PG evaluator
- USE database: SQL-level `USE dbname` now accepted silently (was only handled
  at binary protocol COM_INIT_DB level)
- SHOW INDEX: fixed table name extraction to handle backtick-stripped and
  database-qualified names

## [3.8.3] - 2026-04-08

### Fixed
- SELECT alias.* in JOINs: added QualifiedWildcard handling in planner so
  `SELECT t.*, tt.* FROM wp_terms AS t JOIN wp_term_taxonomy AS tt ON ...`
  correctly expands to all columns of each aliased table (13/15 → 15/15)
- SHOW FULL COLUMNS: now returns all 9 MySQL fields including Collation
  (utf8mb4_unicode_ci), Privileges, and Comment. WordPress wpdb::get_col_charset()
  can now determine column charsets without falling back to bypass mode

## [3.8.2] - 2026-04-08

### Fixed
- SERIAL/BIGSERIAL columns now auto-fill with row_id when NULL on INSERT.
  This was the root cause of LAST_INSERT_ID() returning 0 — the column
  stayed NULL because only the storage-level row_id was generated, not the
  SQL-level column value. MAX(pk) now returns the correct ID.
- INNER JOIN cross-type hashing: Int4(1) and Int8(1) now hash identically
  and compare equal in JoinKey, fixing empty results on SERIAL↔BIGSERIAL joins.
- Prefix key indexes: nested-paren regex handles KEY meta_key(meta_key(191)).

## [3.8.1] - 2026-04-08

### Fixed
- LAST_INSERT_ID returns 0: query_last_serial_id used double-quoted identifiers
  that caused case-sensitive mismatch with unquoted table names
- INNER JOIN returns empty results: hash join key comparison failed across integer
  widths (Int4 vs Int8). JoinKey now uses cross-type numeric coercion for both
  Hash and PartialEq, so SERIAL(Int4) joins match BIGSERIAL(Int8)
- Prefix key indexes `KEY col(191)`: regex didn't handle nested parentheses.
  Fixed pattern to match `(col(191))` correctly
- Backtick identifiers: strip entirely instead of converting to double-quotes

## [3.8.0] - 2026-04-02

### Added
- **Built-in Backend-as-a-Service layer** — REST API, Auth, OAuth, Realtime, Storage
- REST API at `/rest/v1/{table}` with 19 PostgREST-compatible filter operators
  (eq, neq, gt, gte, lt, lte, like, ilike, is, in, cs, cd, ov, fts, not, or, and)
- Auth endpoints: `/auth/v1/signup`, `/auth/v1/token`, `/auth/v1/logout`,
  `/auth/v1/refresh`, `/auth/v1/user` with JWT sessions and Argon2id hashing
- OAuth2 support for Google and GitHub (`/auth/v1/authorize`, `/auth/v1/callback`)
  with PKCE, automatic user creation, and provider linking
- Realtime WebSocket at `/realtime/v1/websocket` with Phoenix-protocol
  channel subscriptions and INSERT/UPDATE/DELETE change notifications
- Row-Level Security enforcement on REST queries using JWT claims
- `ChangeNotifier` broadcasts DML events to WebSocket subscribers
- Auth persistence: `_auth_users` and `_auth_refresh_tokens` tables in DB
- MySQL wire protocol with WordPress compatibility layer
  (SQL translator, SHOW commands, AUTO_INCREMENT, ON DUPLICATE KEY, etc.)
- 14 MySQL date/time functions (DATE_FORMAT, DATE_ADD, UNIX_TIMESTAMP, etc.)
- MySQL `$10+` parameter substitution fix
- 9 convenience methods on `EmbeddedDatabase` (branches, explain, refresh MV)

### Fixed
- Transaction read-your-writes (INSERT visible in same-transaction SELECT)
- SQLAlchemy pg_catalog.version() compatibility
- Column names (column_0 → real names) and quoted strings in PG wire protocol
- CREATE TABLE IF NOT EXISTS errors when table exists
- LAST_INSERT_ID() tracking per MySQL connection
- Backslash-quote escaping for PHP serialize() compatibility

## [3.7.0] - 2026-03-21

### Added
- INSERT ... SELECT with full constraint, trigger, FK, and RLS support
- String concatenation `||` operator with NULL propagation and auto-cast
- `generate_series(start, stop, step)` and `unnest()` table functions
- Aggregate expressions: `SUM(a)+SUM(b)`, `CAST(AVG(...) AS INT)`, `CASE` on `COUNT`
- ORDER BY aggregate sorting (rewrite aggregate refs to column aliases)
- Named window references: `WINDOW w AS (...)` with inheritance
- Multiple ALTER TABLE operations in a single statement
- 456 hardening tests across 9 test suites (null semantics, type coercion, truncate, savepoints, aggregates, string/unicode, window functions, subqueries, set operations)
- 182 additional hardening tests (JOIN, CTE, JSONB, triggers, PL/pgSQL)

### Fixed
- Recursive CTE with LIMIT (fast-path bypass skipped CTE materialization)
- Recursive CTE with COUNT(*) (storage fast-path returned 0)
- SMALLINT CAST truncation (now errors on overflow instead of silent wrap)
- DECIMAL-to-FLOAT cast corruption (now errors on precision loss)
- LIMIT + OFFSET integer overflow (saturating arithmetic)
- NULL comparisons and arithmetic return NULL (SQL three-valued logic)
- AND/OR short-circuit with proper NULL handling
- MIN/MAX on empty set returns NULL
- COUNT(col) skips NULLs (fast path restricted to COUNT(*))
- CUME_DIST uses ORDER BY keys
- SUM OVER all-NULL partition returns NULL
- ORDER BY / GROUP BY ordinal positions (SQL-92)
- INT8 checked arithmetic (no panic on overflow)
- UTF-8 fast-path parser preserves multi-byte characters
- ART index cleared on TRUNCATE
- Savepoint data rollback via write set snapshot/restore
- UPDATE/DELETE in explicit transactions use branch-aware keys
- TRUNCATE respects active transactions (buffered in write set)
- INSERT rollback properly clears ART index entries
- WAL only logs committed changes (no phantom entries during transactions)

### Improved
- Zero clippy warnings (pedantic + nursery + cargo)
- All `eprintln!` in production code replaced with `tracing` macros
- All `unwrap()` in production code replaced with safe patterns or annotated
- Zero `todo!()` or `unimplemented!()` in production paths
- 1367 lib tests, all passing

## [3.6.0] - 2026-03-01

### Added
- Performance fast paths: `try_fast_insert()`, `try_fast_update()`, `try_fast_select()`
- Result cache: 128-entry LRU with DML/DDL invalidation
- Schema cache: in-memory HashMap, pre-warmed on connection
- ART index: zero-copy PK lookups
- RocksDB tuning: 14-bit bloom filter, 16KB blocks, prefix extractor
- 21/21 benchmarks won vs PostgreSQL 13
