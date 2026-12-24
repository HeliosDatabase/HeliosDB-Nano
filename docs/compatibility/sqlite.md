# SQLite Compatibility

HeliosDB Nano accepts a deliberate subset of SQLite-flavoured SQL so that
existing `sqlite3`-driven applications can be retargeted with a one-line
import swap. The table below is the authoritative reference for what is
supported, where the rewriting happens, and what to expect when a feature
isn't covered.

## Feature matrix

| Feature | Status | Where it's handled | Notes |
|---|---|---|---|
| `?` positional placeholders | ✅ | `src/sql/sqlite_compat.rs::rewrite_question_placeholders` | Quote-, comment- and dollar-quote-aware rewrite to `$1, $2, …`. Mixing `?` with `$N` in the same statement is rejected. |
| `:name`, `@name`, `$name` placeholders | ✅ (via SDK) | `heliosdb_sqlite/main.py::_bind_parameters` | The SDK pre-binds named parameters by string substitution before the SQL reaches the engine. |
| `INSERT OR REPLACE INTO t [(cols)] VALUES …`, `REPLACE [INTO] t …` | ✅ | planner (`Planner::sqlite_conflict_clause`), `src/sql/parser.rs::rewrite_replace_into` | Read from the parser, not rewritten as text. An upsert (`ON CONFLICT DO UPDATE SET col = EXCLUDED.col`) over every named column, or over every column of the table when none are named; works with multi-row VALUES, quoted columns, `RETURNING`, parameters and `… SELECT`. A row that conflicts on a second unique column raises instead of being deleted, and unnamed columns keep their old values (SQLite deletes the old rows). Combining it with `ON CONFLICT` is a syntax error. |
| `INSERT OR IGNORE INTO …` | ✅ | planner (`Planner::sqlite_conflict_clause`) | `ON CONFLICT DO NOTHING`. |
| `UPDATE OR IGNORE / REPLACE / FAIL / ROLLBACK t SET …` | ⚠️ | planner (`Planner::statement_to_plan`) | Runs as a plain `UPDATE`: a conflict is an error and no row is changed. |
| `INTEGER PRIMARY KEY AUTOINCREMENT` | ✅ | `src/sql/sqlite_compat.rs::rewrite_autoincrement` | Mapped to `BIGSERIAL PRIMARY KEY` in `CREATE` / `ALTER` statements only, never inside quoted text. |
| `DATETIME('now')` | ✅ | `src/sql/sqlite_compat.rs::rewrite_datetime_now` | Mapped to `CURRENT_TIMESTAMP`. Other `DATETIME(arg)` forms pass through unchanged. |
| `sqlite_master` / `sqlite_schema` introspection (also `main.`-qualified; `sqlite_temp_master` / `temp.sqlite_master`) | ✅ | `src/sql/dict/alias.rs`, `src/sql/dict/views.rs` (`hdb_schema_objects`) | An alias of the canonical view `hdb_schema_objects`: one row per user table, index, view, materialized view (`type = 'view'`) and trigger, columns `type, name, tbl_name, rootpage, sql`. `sql` is the DDL the SQL dump writes and re-creates the object; it is NULL for a trigger (its text is not kept). `rootpage` is a stable number derived from the name, not a page. The temporary-table variants list the calling session's temporary tables. |
| `PRAGMA table_info(t)` | ✅ | `src/lib.rs::handle_pragma_query`, `src/protocol/postgres/handler.rs::pragma_table_info`, `src/repl/shell.rs` | Returns SQLite-shaped rows `(cid, name, type, notnull, dflt_value, pk)`. |
| `PRAGMA foreign_keys = …`, `journal_mode = …`, `synchronous = …`, `busy_timeout = …` | ✅ no-op | same as above | Parsed and acknowledged silently. Foreign keys are always on; journal mode is RocksDB-managed. |
| Other `PRAGMA name [= value]` | ✅ no-op | `parse_pragma` | Unknown PRAGMAs return an empty result instead of raising. |
| `executescript("a; b; c;")` | ✅ | PostgreSQL simple-query protocol + SDK split-on-`;` | Multi-statement strings work over the wire and via the SDK shim. |
| Multi-column `CREATE INDEX` (B-tree) | ✅ | `src/sql/index_form_plan.rs`, `src/sql/executor/index_form_scan.rs` | Every column is indexed: equality on a leading run of the columns, plus a range on the next one, and `ORDER BY … LIMIT` on them read through the index (`EXPLAIN` names it). An index created before 5.0 holds its leading column only until it is dropped and created again. Vector indexes (`USING hnsw|ivf|…`) still reject multi-column with a clearer error. |
| Partial index (`CREATE [UNIQUE] INDEX … WHERE …`) | ✅ | `src/storage/index_form.rs` | The predicate is kept: the index holds, and a UNIQUE one constrains, only the rows it is true for. Used by a query whose `WHERE` implies it. |
| Expression index (`CREATE [UNIQUE] INDEX … (lower(c))`) | ✅ | `src/storage/index_form.rs` | Kept on every write, used when the query holds the same expression, may be UNIQUE. Immutable expressions only. |
| `INTEGER` type affinity | ✅ | parser type mapping | Maps to `INT4` (or `BIGSERIAL` when paired with `PRIMARY KEY AUTOINCREMENT`). |
| `BLOB` / `BOOLEAN` / `REAL` / `TEXT` types | ✅ | parser type mapping | Map to `BYTEA` / `BOOL` / `FLOAT4` / `TEXT` respectively. |
| `\|\|` string concat, `IFNULL`, `COALESCE`, `LENGTH`, `IFNULL`, `LIKE` | ✅ | evaluator | Same semantics as PostgreSQL. |
| `cursor.lastrowid` | ✅ | SDK auto-rewrite | Cursor.execute() detects INSERT statements, appends `RETURNING <pk>` (PK column cached per table via `PRAGMA table_info`), captures the returned value. Tables with TEXT PKs return `None`, matching sqlite3 semantics. |
| `STRFTIME(fmt, …)` / `JULIANDAY(d)` | ❌ engine; ⚠️ SDK rewrite optional | — | Not added to the engine — SQLite-specific names would be drift. Use the PG surface: `TO_CHAR(d, fmt)`, `EXTRACT(EPOCH FROM d) / 86400`, `DATE_TRUNC`, `DATE_PART`, `AGE`, `MAKE_DATE`, `MAKE_TIMESTAMP`. |
| User-defined Python functions, `register_adapter`/`register_converter` | ❌ | SDK raises `NotSupportedError` | Embedded mode runs in a separate process; in-process callbacks are not bridged. |
| Custom collations, loadable extensions | ❌ | SDK raises `NotSupportedError` | — |

## How rewriting works

`Parser::parse()` (in `src/sql/parser.rs`) runs SQLite-compat preprocessing
before any other rewrite, so downstream stages — including time-travel
rewriting, `STORAGE` clause stripping and the sqlparser front end —
operate on canonical PostgreSQL syntax. The PostgreSQL wire handler
short-circuits `PRAGMA` before the parser sees it; `EmbeddedDatabase`
short-circuits inside `query()` and `execute()`; the REPL formats
PRAGMA results with the SQLite-shaped schema directly.

## Embedded vs daemon mode

| | Embedded (`mode='embedded'`) | Daemon (`mode='daemon'`, `HELIOSDB_DSN=…`) |
|---|---|---|
| How it runs | One `heliosdb-nano repl` subprocess per `Connection` | Many `psycopg2` connections to one running `heliosdb-nano start` |
| Per-query latency | ~10–50 ms (subprocess RPC) | Sub-millisecond (PG wire) |
| Cross-connection consistency | ✅ — every new process re-registers PK / UNIQUE / FK indexes and replays existing rows through `on_insert` on open. Cross-connection upserts and uniqueness checks behave correctly. | Single shared process — full consistency. |
| Setup | Zero — only the binary on `PATH` (or `HELIOSDB_BIN=`) | Run `heliosdb-nano start --port … --auth=trust` (or with passwords) |
| Recommended for | Dev, CI, single-process scripts | Production, multi-user, long-lived dashboards |

## Honest gaps

- **Persistent ART pages** — indexes are rebuilt from data on open
  (O(rows + indexes) one-time cost). For multi-million-row data
  directories, that startup cost can be material. A storage-level index
  column family would make opens O(small).
- **`STRFTIME` / `JULIANDAY` engine functions** — intentionally not
  added. The PostgreSQL surface (`TO_CHAR`, `TO_NUMBER`, `EXTRACT`, `DATE_TRUNC`,
  `DATE_PART`, `AGE`, `MAKE_DATE`, `MAKE_TIMESTAMP`, etc.) is the
  canonical home. SDKs can rewrite SQLite-specific names if desired.

## See also

- `docs/guides/sqlite_drop_in_tutorial.md` — runnable end-to-end port.
- `tests/sqlite_compat_tests.rs` — every item in this matrix has at
  least one assertion against a live `EmbeddedDatabase`.
- `src/sql/sqlite_compat.rs` — pre-parser rewrites + 16 unit tests.
