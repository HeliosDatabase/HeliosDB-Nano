# Data Types, SQL Surface & Engine Architecture

## Supported Data Types

All core PostgreSQL types plus automatic MySQL type translation:

| Canonical Type | Accepted Aliases / Notes |
|---|---|
| `BOOLEAN` | `BOOL`, `TINYINT(1)` |
| `SMALLINT` / `INTEGER` / `BIGINT` | `INT2` / `INT4` / `INT8`, `TINYINT`, `MEDIUMINT` |
| `REAL` / `DOUBLE PRECISION` | `FLOAT4` / `FLOAT8`, `FLOAT(N)` |
| `NUMERIC(p,s)` | `DECIMAL(p,s)` |
| `TEXT` | `VARCHAR(n)`, `LONGTEXT`, `MEDIUMTEXT`, `TINYTEXT` |
| `CHAR(n)` / `CHARACTER(n)` | Fixed length, blank-padded (`bpchar`, OID `1042`) |
| `BYTEA` | `BLOB`, `LONGBLOB`, `MEDIUMBLOB` |
| `TIMESTAMP` | `DATETIME` |
| `SERIAL` / `BIGSERIAL` | `INT AUTO_INCREMENT`, `BIGINT AUTO_INCREMENT` |
| `UUID`, `JSON`, `JSONB`, `ARRAY` | Native `uuidv7()` (PG 18) & SQL:2023 `JSON_TABLE` / `JSON_VALUE` |
| `VECTOR(n)` | Aliases: `VECTOR_F16(n)`, `VECTOR_I8(n)`, `VECTOR_I16(n)`, `HALFVEC(n)` |
| `TSVECTOR`, `TSQUERY` | Stored as JSON arrays of normalized tokens; printed in PG lexeme format on wire |

**Collation behavior:** Text comparison and sorting use `C` (byte-order) collation (`upper-case ASCII < lower-case ASCII < non-ASCII`). Arbitrary `COLLATE` rules are not implemented (the MySQL DDL translator strips `COLLATE` clauses; `pg_database.datcollate` reports `C.UTF-8`). See [`docs/llms.txt`](../llms.txt) for dialect details.

---

## Architecture Stack

| Layer | Technology |
|---|---|
| Storage engine | RocksDB (LSM-tree) |
| Columnar format | Apache Arrow + per-column `DICTIONARY` / `COLUMNAR` / `CAS` |
| SQL parser | `sqlparser-rs` (with Pipe SQL `\|>` extension) |
| Vector index | HNSW + Product Quantization (`vector-persist`) |
| Wire protocols | PostgreSQL v3, MySQL v10 |
| HTTP server | Axum (`BaaS`, `/v2/pipeline`, `/mcp`) |
| Encryption | AES-256-GCM (`ring-crypto` default, optional `fips` via AWS-LC) |

---

## SQL & Engine Capabilities Reference

- **Full SQL + Pipe SQL (`|>`):** `JOIN`s, CTEs, window functions, subqueries, set operations, aggregates, `CASE`, SQL:2023 `JSON_TABLE` (`NESTED PATH`), PostgreSQL 18 `uuidv7()`, and FROM-first Pipe SQL (`FROM tbl |> WHERE ... |> EXTEND ... |> AGGREGATE ...`).
- **Per-Column Compression & SMFI 3.0:** Declare `STORAGE DICTIONARY`, `STORAGE COLUMNAR` (`1024`-row batches), or `STORAGE CONTENT_ADDRESSED` (`CAS`), migrate columns online with `ALTER TABLE ... ALTER COLUMN ... SET STORAGE ...`, inspect physical layout via `EXPLAIN (STORAGE)`, and monitor self-maintaining implicit Bloom/ZoneMap/Hash accelerators via `pg_stat_smfi` / `pg_stat_smfi_tiers`.
- **User-Defined Functions (`LANGUAGE sql` & `LANGUAGE plpgsql`):**
  - Scalar calls (`SELECT dbl(21)`, `WHERE`, expressions, bound `$1`, `public.dbl(21)`) run across embedded, PostgreSQL, MySQL, REST `/rest/v1/rpc/<fn>`, and survive restarts.
  - PL/pgSQL bodies support bare-name parameter/variable binding (ambiguous column/variable collision refused with `42702`), record variables, `SELECT … INTO [STRICT]`, `RETURNING … INTO`, `FOUND`, `GET DIAGNOSTICS … ROW_COUNT`, `RAISE`, catching `EXCEPTION WHEN …`, `EXECUTE … USING`, and cursor variables (`OPEN`/`FETCH`/`MOVE`/`CLOSE`, `FOR r IN cursor LOOP`), alongside literal-aware `$1`/`$name` placeholders. In `LANGUAGE sql`, `$1`/`$name` is required.
  - Recursion depth capped by `[session] udf_max_call_depth` (default `32`). Metadata visible in `pg_proc` and `hdb_routines`.
  - **Scope limits:** Set-returning table functions (`SELECT * FROM f()`), function overloading on the same name, `CALL` on a *function*, non-`public.` schema qualification, `RETURN NEXT`/`RETURN QUERY`, `CALL` inside function bodies, and `information_schema.routines`/`.parameters` are not implemented yet. On the embedded API and REPL, calling a function inside explicit `BEGIN` errors to avoid re-entrant global-txn lock deadlock (wire sessions are unaffected).
- **Stored Procedures (`CALL`):** `CREATE PROCEDURE ... LANGUAGE sql | plpgsql` + `CALL p(...)` works identically across simple query, extended PG wire (`psycopg2`, JDBC, `sqlx`, Drizzle, `node-postgres`), MySQL, REST RPC (`/rest/v1/rpc/<proc>`), and REPL/embedded (outside explicit REPL `BEGIN`).
- **`MERGE INTO`:** Full PostgreSQL 15 syntax (`WHEN MATCHED`, `WHEN NOT MATCHED [BY TARGET | BY SOURCE]`, `RETURNING` with `merge_action()`, atomic statement semantics, `21000` cardinality error). Subqueries inside `ON`/`WHEN`/`SET`/`VALUES` are refused (`0A000` — compute inside `USING`). Note `MERGE BRANCH` is a separate statement.
- **SQL Cursors:** `DECLARE ... [BINARY] [INSENSITIVE] [[NO] SCROLL] CURSOR [WITH | WITHOUT HOLD] FOR ...`, `FETCH`, `MOVE` (all directions), `CLOSE [name | ALL]`, and `pg_cursors`, scoped per session across extended & simple protocols, capped by `[session] cursor_max_rows` (default `100000`, `54000` above) and role/tenant-guarded (`42501`).
- **Failed Transactions & Per-Transaction Savepoints:**
  - Errors inside `BEGIN` abort PostgreSQL-semantics blocks (embedded, REPL, session API, PG wire -> `25P02` until `COMMIT`/`ROLLBACK` or `ROLLBACK TO SAVEPOINT`). Pre-parse utility commands (`SET`/`RESET`/`SHOW`/`DISCARD`/`PRAGMA`/no-op `VACUUM`/`REINDEX`) and REST `query_with_columns` do not enter the aborted txn state. Embedded `COMMIT` after abort rolls back and returns an `Err` (no silent success).
  - MySQL listeners preserve statement-level rollback semantics (`BEGIN; bad; good; COMMIT;` keeps `good`, though partial rows staged inside the failed statement itself remain a known gap).
  - Savepoints (`SAVEPOINT` / `RELEASE` / `ROLLBACK TO SAVEPOINT`) are strictly per-transaction, cleaned at commit/rollback (`3B001` on unknown name), and supported on extended protocol too.
- **Session Identity & `GRANT` / `REVOKE` Privileges:** `current_user`, `session_user`, `current_role`, `current_setting('session_authorization')` track authenticated logins across PG, MySQL, and `create_session()`, enforcing table/column/sequence/routine/schema/database ACLs, ownership, role inheritance, `SET ROLE`, `WITH GRANT OPTION`, and `CASCADE` (`42501`, MySQL `1142`/`1044`). `ALTER DEFAULT PRIVILEGES` and `SECURITY DEFINER` routines are not implemented. See [Privileges](privileges.md).
- **Materialized Views:** `CREATE` / `REFRESH MATERIALIZED VIEW`, staleness tracking (`\dmv`, `pg_mv_staleness()`).
- **MVCC Transactions & Transactional DDL:**
  - Snapshot isolation with first-committer-wins write-write conflict detection (`40001`). `READ COMMITTED` snapshots per statement; `REPEATABLE READ` per transaction. `SERIALIZABLE` aliases to snapshot isolation (no SSI read-set tracking -> emits wire `WARNING`, or error via `[storage] serializable_policy = "error"`).
  - **DDL is transactional (since 5.0):** `ROLLBACK` undoes a `CREATE`/`DROP TABLE` made inside `BEGIN`, as in PostgreSQL. `ALTER TABLE … ADD COLUMN` with stable defaults writes metadata atomically at `O(1)` time; volatile defaults rewrite rows atomically up to `[storage] max_atomic_rewrite_bytes` (default `256 MiB`, `54000` above).
- **Triggers (`PL/pgSQL`, MySQL & SQLite inline):** Row/statement `BEFORE` & `AFTER` triggers (`INSERT`, `UPDATE [OF cols]`, `DELETE`, `TRUNCATE`) across every execution path with `NEW`/`OLD`, `TG_*`, `WHEN (...)`, cascading triggers up to 64 levels, `RAISE EXCEPTION`, `ENABLE`/`DISABLE`/`RENAME`, dump/restore preservation, and `pg_trigger` / `hdb_triggers`. (`INSTEAD OF`, deferrable/constraint triggers, and `REFERENCING` transition tables are refused with `0A000`.)
- **Bulk I/O, Governance & Security:** PG-wire `COPY FROM STDIN` / `TO STDOUT` (text/CSV), compressed dumps (`zstd`/`gzip`/`brotli`), CSV/JSON/JSONL/Parquet/Arrow/SQL import/export, foreign-key validation modes ([`fk_validation_modes.md`](../guides/fk_validation_modes.md)), Row-Level Security (`CREATE POLICY`), `EXPLAIN (ANALYZE, FORMAT JSON|XML|YAML)`, cost-based optimizer, SHA-256 hash-chained audit logs ([`audit.md`](../guides/audit.md)), and opt-in AST code-graph (`--features code-graph`, [`overview.md`](../code_graph/overview.md)).
