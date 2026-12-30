# HeliosDB-Nano: Performance, Stability, and PG/MySQL Compatibility — Improvement Catalog

**Branch:** `cursor/performance-compat-analysis-7c1b`  
**Audience:** Implementers (including lower-capability models)  
**Scope:** Repository analysis on `main` lineage (HeliosDB-Nano 5.x). No code changes in this document—only findings and step-by-step remediation plans.

---

## How to use this document

Each finding has:

1. **ID** — stable reference for PRs and tracking  
2. **Category** — `PERF` | `STAB` | `PG` | `MYSQL` | `WIRE` | `UNWIRED`  
3. **Severity** — `P0` (correctness/outage) → `P3` (polish/docs)  
4. **Evidence** — files, tests, or docs that prove the gap  
5. **Solution** — concrete code changes, ordered steps, and acceptance criteria  

Implement one finding per PR when possible; cross-reference dependencies in §Dependencies.

---

## Executive summary

| Area | Top issues | Expected impact |
|------|------------|-----------------|
| **Performance** | Unused `ParallelFilterEngine`; no columnar scan in executor; global `current_transaction` mutex on embedded handle; cold-open index rebuild | Analytics 6–27× vs SQLite; concurrency ceiling at ~16 threads on embedded hot path |
| **Stability** | DDL atomicity / in-txn schema drift (R5 design); FK `ON DELETE/UPDATE SET DEFAULT` mis-handled; stale wire tests/comments | Standby torn reads, wire client disconnects, silent FK semantic bugs |
| **PostgreSQL** | Empty catalogue stubs (`pg_publication`, privileges views); `PREPARE TRANSACTION` not parsed; config `statement_timeout_ms` doc stale | ORM/migration tooling false negatives; sharded 2PC blocked |
| **MySQL** | WordPress corpus gaps (`DISTINCT … ORDER BY`, `SQL_CALC_FOUND_ROWS`, `guid` UPDATE); `extended.rs` dead code; session vars stored but no effect | WordPress/admin UIs; legacy clients expecting native_password |
| **Unwired** | `StorageEngine::parallel_filter_engine` never used; EXPLAIN STORAGE accessor stubs; Hrana streaming cursors; partial BaaS handlers | Features advertised in types/docs but not on hot paths |

**Already improved (do not re-litigate without re-measuring):** sharded plan/parse/result caches (`src/sharded_lru.rs`), statement offload (`src/runtime_offload.rs`), extended-protocol `CREATE TABLE` / most `ALTER` routed in `execute_plan_with_params_inner` (`src/lib.rs` ~29347+).

---

## Dependencies between findings

```mermaid
flowchart TD
  P1_5[P1-05 Columnar scan] --> P1_06[P1-06 Vectorized agg]
  R5_01[R5-01 DDL atomicity] --> STAB_02[STAB-02 DataRow width guard]
  PG_02[PG-02 PREPARE TRANSACTION] --> SHARD[HeliosProxy 2PC in proxy repo]
  MYSQL_01[MYSQL-01 DISTINCT ORDER BY] --> WP[WordPress corpus gaps shrink]
```

---

# Part A — Performance improvements

## PERF-01 — Wire `ParallelFilterEngine` into scan path (unused field)

| | |
|---|---|
| **Severity** | P1 |
| **Evidence** | `StorageEngine` holds `parallel_filter_engine: Arc<ParallelFilterEngine>` (`src/storage/engine.rs` ~3363, constructed ~5983/~6447). Grep shows **no** `self.parallel_filter_engine` use outside construction. Module exists: `src/storage/parallel_filter.rs`. |
| **Impact** | Large filtered scans leave SIMD/parallel block filtering on the table; P1#6 parallel decode only yielded ~1.1–1.4× (`perf/P1_6_parallel_scan.md`). |

### Solution

1. **Identify scan funnel** — In `src/storage/engine.rs`, locate `scan_table_with_schema_opt` (and any wrapper used by `sql/executor/scan.rs`).
2. **Eligibility predicate** — Before row-at-a-time decode, if:
   - filter is a simple conjunction of column predicates compatible with `ParallelFilterEngine` / `AdaptiveParallelFilter`,
   - table row count ≥ configurable threshold (reuse `ParallelFilterConfig::min_rows_for_parallel`),
   then call `self.parallel_filter_engine.filter_batches(...)` (see unit tests in `parallel_filter.rs` ~634+).
3. **Integrate row IDs** — Engine should receive a bitmap or list of surviving `row_id`s, then decode only those rows (combine with existing `prefix_decode` / `compute_scan_prefix_hint`).
4. **Fallback** — On ineligible plans or engine error, fall back to current path unchanged.
5. **Metrics** — Increment `ParallelFilterStats` and expose via `pg_stat_*` or debug logging optional.
6. **Tests** — Extend `tests/` scan benchmarks or add `#[ignore]` perf test comparing serial vs parallel on 1M-row table with selective predicate.

**Acceptance:** `rg 'parallel_filter_engine\\.' src/storage/engine.rs` shows ≥1 call on hot scan path; targeted integration test passes.

---

## PERF-02 — Columnar scan operator (P1#5; largest analytics gap)

| | |
|---|---|
| **Severity** | P0 for analytics workloads |
| **Evidence** | `perf/P1_5_columnar_scan.md`; `ColumnarStore` in `src/storage/columnar.rs` not wired into executor; `ColumnStorageMode::Columnar` still resolved row-wise in scans. |
| **Impact** | Documented 6–27× slower than SQLite on `COUNT(DISTINCT)`, filters, `GROUP BY` on wide tables. |

### Solution (Phase 1 — minimum viable)

1. **Planner hook** — In `src/sql/planner.rs`, when `LogicalPlan::TableScan` references a set of columns `C` and every column in `C` has storage mode `Columnar` (read from catalog), tag plan with `ScanSource::Columnar { columns: C }`.
2. **New operator** — `src/sql/executor/columnar_scan.rs`: for each column, iterate `col:{table}:{column}:{batch}` keys (existing `ColumnarStore` API), zip by `row_id`, build narrow `Tuple` (non-projected columns = `Null`).
3. **Wire in executor** — In `src/sql/executor/mod.rs` `plan_to_operator`, dispatch `ScanSource::Columnar` to `ColumnarScanOperator`; pipe into existing `Filter` / `Aggregate` operators unchanged.
4. **Parallelism** — Per-column batch decode via rayon (same pattern as P1#6 in `scan_table_with_schema_opt`).
5. **EXPLAIN** — Show `Columnar Scan` with column list when this path is taken.
6. **Tests** — `CREATE TABLE t (a INT STORAGE COLUMNAR, b INT STORAGE COLUMNAR);` insert 10k rows; `SELECT COUNT(DISTINCT a) WHERE b > 5` must use columnar scan (assert via `EXPLAIN` text or internal flag).

**Phase 2+:** Vectorized aggregation over Arrow batches (`arrow` crate already dependency) — see full design in `perf/P1_5_columnar_scan.md`.

**Acceptance:** On all-columnar table, analytics query latency improves ≥3× vs baseline on 100k-row fixture (document in PR).

---

## PERF-03 — Per-session transaction mutex (embedded global handle)

| | |
|---|---|
| **Severity** | P1 concurrency |
| **Evidence** | `EmbeddedDatabase::current_transaction: Arc<Mutex<Option<Transaction>>>` (`src/lib.rs` ~1899). `global_txn_active` optimizes autocommit skip (~1900–1905) but explicit `BEGIN` on embedded API still serializes all connections sharing one `EmbeddedDatabase`. `perf/P0_4_lock_churn.md` notes remaining convoy after cache sharding. |
| **Impact** | Multi-threaded embedded apps using one `EmbeddedDatabase` serialize transactions; server mode uses per-session scoped state (`session/scoped.rs`) — less affected. |

### Solution

1. **Audit callers** — Server wire paths already use `SessionScopedState` (~`execute_for_session`). List all `current_transaction.lock()` sites in `lib.rs` (`rg 'current_transaction'`).
2. **Embedder contract** — Document: one `EmbeddedDatabase` per thread OR use `begin_transaction()` RAII only from owning thread (`global_txn_owner` token at ~1907).
3. **Improvement (optional)** — Move global slot to `thread_local` + `HashMap<SessionId, Transaction>` for embedded multi-connection bridge, mirroring scoped sessions.
4. **Fast path** — Ensure `global_txn_active` load is on every `query()`/`execute()` entry before mutex (verify no regression).

**Acceptance:** `cargo test` row_cache + transaction suites; benchmark `HELIOS_CACHE_CONC=1` shows no regression; document threading model in `docs/PERFORMANCE.md`.

---

## PERF-04 — Persistent ART / index hydration on open

| | |
|---|---|
| **Severity** | P2 startup |
| **Evidence** | `docs/compatibility/sqlite.md` “Honest gaps”: indexes rebuilt from data on open O(rows). ROADMAP/STANDBY plans discuss `rebuild_all_indexes`. |
| **Impact** | Multi-million-row data directories pay large one-time open cost. |

### Solution

1. **Storage CF for ART pages** — New RocksDB column family `art:{table}:{index_id}` storing serialized ART nodes (design in proposals; align with `Catalog::rebuild_all_indexes` in `src/storage/catalog.rs`).
2. **Write path** — On index insert/delete, update ART CF incrementally (primary path already maintains in-memory ART).
3. **Read path** — `open_with_mode`: if ART CF generation matches catalog generation, mmap/load ART; else fall back to rebuild scan.
4. **Migration** — Background job `REINDEX INDEX CONCURRENTLY` or automatic on first open after upgrade.

**Acceptance:** Open time on 1M-row pgbench dataset drops ≥10× vs full rebuild (measure with `time heliosdb-nano repl --attach`).

---

## PERF-05 — `bulk_load_mode` and secondary index deferral (document + defaults)

| | |
|---|---|
| **Severity** | P2 |
| **Evidence** | `docs/PERFORMANCE.md` recommends `SET bulk_load_mode = true` for multi-index ingest; wired in `lib.rs` ~13646+ (`suspend_smfi_for_bulk_load`). |
| **Impact** | Operators may miss the GUC; ingest remains slow. |

### Solution

1. Add to `config.example.toml` and MySQL `init_connect` docs a commented recommendation for bulk ETL.
2. Optional: auto-enable when `COPY` > N rows (configurable).
3. Expose `SHOW bulk_load_mode` in `pg_settings`.

**Acceptance:** Docs PR + one integration test that COPY with bulk mode finishes faster than without (ratio assertion loose).

---

## PERF-06 — DDL scan bounding (R5 F7 / pg35 regression)

| | |
|---|---|
| **Severity** | P2 |
| **Evidence** | `docs/plans/specs/R5_statement_atomicity.md` F7: DROP TABLE +140% vs v4.41.1; `drop_table_taking_partition_children` ~11 full-keyspace iterators (`catalog.rs`). |
| **Impact** | DDL latency and standby apply lag under churn. |

### Solution

1. In `Catalog::drop_table_taking_partition_children`, replace repeated `IteratorMode::Start` scans with single raw iterator + `seek` to `meta:` prefixes known for table (index registry, SMFI, columnar families).
2. Use in-memory registries to skip families table never used.
3. Re-run pg35 DDL category benchmark; target within ±3% of v4.41.1 per R5 acceptance.

**Acceptance:** `physical_ddl_window` tests + pg35 DDL category not regressed.

---

# Part B — Stability improvements

## STAB-01 — R5 statement atomicity / DDL write grouping

| | |
|---|---|
| **Severity** | P0 HA/standby |
| **Evidence** | Full design `docs/plans/specs/R5_statement_atomicity.md` (findings F1–F7, F5 in-txn ADD COLUMN narrow rows / malformed DataRow). |
| **Impact** | Torn DDL on standby; clients disconnect on width mismatch; `physical_ddl_window_repro` failures. |

### Solution (high level — follow design doc)

1. Merge dependency: B3 `write_ddl_batch` / R1 replay fence on implementing branch.
2. Implement cap `MAX_DDL_GROUPS` and single write-group semantics per statement class (§0 decisions table in R5 design).
3. **F5 fix** — On in-transaction `ADD COLUMN`, widen staged insert/update tuples in `Transaction` write set before commit; see `add_column_to_rows` / `engine.rs`.
4. **DataRow guard** — `encode_data_row_direct` (`protocol/postgres/handler.rs` ~3995): if field count ≠ RowDescription, emit SQLSTATE `22023` / internal error, never write malformed `'D'` message (R5 §4.3).
5. **F4** — Evaluate non-literal `DEFAULT` on `ADD COLUMN`; reject `NOT NULL` without default on non-empty table with `23502`.

**Acceptance:** `tests/physical_ddl_window.rs` torn/window 0; `nano-r tests/physical_ddl_window_repro.rs` cases pass.

---

## STAB-02 — Foreign key `ON DELETE/UPDATE SET DEFAULT` treated as RESTRICT

| | |
|---|---|
| **Severity** | P1 semantic |
| **Evidence** | `src/lib.rs` ~43147: `SET DEFAULT is not implemented yet - treat as RESTRICT` with `tracing::warn!`. PostgreSQL and MySQL both implement SET DEFAULT when default exists. |
| **Impact** | Silent divergence from PG/MySQL; deletes/updates fail or cascade wrongly. |

### Solution

1. In FK enforcement module (`fk_update.rs`, `lib.rs` cascade paths), add branch for `ReferentialAction::SetDefault`:
   - Resolve child column default from catalog (`default_expr` / `pg_attrdef` path).
   - `UPDATE` child column to default value (validate default is not nullable violation).
2. If default missing or would violate NOT NULL, use PostgreSQL error (`23503` / appropriate subclass).
3. Remove “treat as RESTRICT” branch; replace with explicit `0A000` only if intentionally unsupported subset — **prefer full implementation**.
4. Tests in `tests/` mirroring PostgreSQL FK SET DEFAULT scenarios.

**Acceptance:** New `tests/fk_set_default.rs` green; no warn log on legal SET DEFAULT.

---

## STAB-03 — Statement panic isolation on wire

| | |
|---|---|
| **Severity** | P2 |
| **Evidence** | `runtime_offload.rs` tests `catch_unwind` for statement panic; `#![deny(clippy::unwrap_used)]` on lib but user SQL can still panic in UDF paths. |
| **Impact** | Rare connection drop without clean ErrorResponse. |

### Solution

1. Wrap `offload_statement` closures at wire boundary (`handler.rs`, `handler_extended.rs`, MySQL handler) with `catch_unwind` → SQLSTATE `XX000` + disconnect policy matching PostgreSQL (connection unsafe).
2. Log panic payload server-side only.

**Acceptance:** Test with `heliosdb_test_hold` or injected panicking UDF (if `internal-tests` feature).

---

## STAB-04 — Refresh stale extended-protocol CREATE TABLE test narrative

| | |
|---|---|
| **Severity** | P3 maintenance |
| **Evidence** | `gh27_adjacent_gap_extended_protocol_create_table_should_report_42p01` in `wire_tests.rs` ~6253 still comments “unimplemented”, but `execute_plan_with_params_inner` has `CreateTable` arm ~29347. Test is **not** `#[ignore]`. |
| **Impact** | Misleading docs for implementers; test may already pass. |

### Solution

1. Run: `cargo test gh27_adjacent_gap_extended_protocol_create_table_should_report_42p01 -- --nocapture`.
2. If pass: update comment block ~6233–6245 to “resolved in sprinter 15bfe577751a”.
3. If fail: fix routing until 42P01 + legal CREATE passes; then update comments.

**Acceptance:** Test green; comment matches reality.

---

# Part C — PostgreSQL compatibility gaps

## PG-01 — Empty catalogue relations (migrations / ORM probes)

| | |
|---|---|
| **Severity** | P2 |
| **Evidence** | `src/sql/phase3/system_views.rs`: `pg_publication`, `pg_statistic_ext` → `Ok(vec![])` (~4694); descriptions still say “empty stub” (~2871, 2887). `pg_attrdef` partially implemented via `execute_pg_attrdef` but catalogue metadata lags. |
| **Impact** | Tools probing logical replication or extended stats see empty catalogues; may skip features or mis-detect capability. |

### Solution

1. **pg_publication** — Minimal rows: zero publications by default; support `CREATE PUBLICATION` if already parsed, else document `0A000` refusal with populated view header columns only.
2. **pg_statistic_ext** — Return column layout matching PG 18; zero rows until `CREATE STATISTICS` implemented.
3. **pg_attrdef** — Ensure `execute_pg_attrdef` covers all tables with column defaults; update stub description strings to “populated”.
4. Sync `docs/compatibility/information_schema.md` and `protocol/postgres/catalog.rs` empty-view whitelist comments.

**Acceptance:** `psql \d+` on table with DEFAULT shows default; `SELECT * FROM pg_attrdef` non-empty for that table.

---

## PG-02 — `PREPARE TRANSACTION` / `COMMIT PREPARED` (2PC)

| | |
|---|---|
| **Severity** | P1 sharding |
| **Evidence** | `classify("PREPARE TRANSACTION 'gid'")` → `None` (`handler.rs` ~428); `docs/PERFORMANCE.md` lists 2PC unimplemented; WAL has `CommitPrepared` record type (`wal_manager.rs`) but SQL surface missing. |
| **Impact** | Multi-shard fan-out with `two_phase_commit = true` impossible; blocks HeliosProxy coordinated commit. |

### Solution

1. **Parser/classifier** — Distinguish `PREPARE name AS` (prepared statement) from `PREPARE TRANSACTION 'gid'` (`sql_prepared.rs` already has helpers).
2. **Executor** — Implement transaction prepare: assign global id, flush WAL, mark transaction prepared in `StorageEngine` / session state.
3. **COMMIT PREPARED / ROLLBACK PREPARED** — Wire to WAL `CommitPrepared` / abort paths.
4. **GUC** — Honor `two_phase_commit` / shard config (`sql/explain_distributed.rs` already models).
5. **Tests** — `tests/two_phase_commit.rs` single-node; document proxy-side requirements separately.

**Acceptance:** `PREPARE TRANSACTION 't1'; COMMIT PREPARED 't1';` succeeds on single node; documented in `docs/guides/shard-node.md`.

---

## PG-03 — `information_schema` privilege and role views

| | |
|---|---|
| **Severity** | P2 |
| **Evidence** | `docs/compatibility/information_schema.md` table: `column_privileges`, `role_*`, `applicable_roles`, etc. **always empty** though enforcement via `has_*_privilege` works. |
| **Impact** | Security audit tools and GUI clients show no grants. |

### Solution

1. Implement view executors in `system_views.rs` reading ACL storage used by `GRANT`/`REVOKE` (same source as `table_privileges`).
2. Filter `role_table_grants` to current role when `current_role` available in `DictContext`.
3. Add tests in `tests/information_schema_completion.rs` — flip from empty whitelist to populated assertions.

**Acceptance:** After `GRANT SELECT ON t TO r`, `role_table_grants` contains row.

---

## PG-04 — `view_table_usage` / `view_column_usage`

| | |
|---|---|
| **Severity** | P3 |
| **Evidence** | `information_schema.md` ~90–91; `catalog.rs` whitelist notes always empty. |
| **Impact** | BI tools dependency graphs incomplete. |

### Solution

1. On `CREATE VIEW`, parse view definition AST and record `(view, referenced_table, column)` edges in catalog sidecar.
2. Implement view queries joining stored edges.
3. Invalidate on `CREATE OR REPLACE VIEW` / `DROP VIEW`.

**Acceptance:** `SELECT * FROM information_schema.view_table_usage WHERE view_name = 'v'` returns base tables.

---

## PG-05 — Privileges subset documented as refused

| | |
|---|---|
| **Severity** | P2 |
| **Evidence** | `docs/compatibility/privileges.md`: `ALTER DEFAULT PRIVILEGES`, `SECURITY DEFINER`, `SET LOCAL ROLE`, large objects `GRANT` → `0A000`. |
| **Impact** | Expected for enterprise PG; document clearly and ensure stable SQLSTATE. |

### Solution

1. For each refused feature, add explicit parser or executor check with stable `0A000` and detail message (no silent ignore).
2. Add negative tests per feature in `tests/privilege_*`.
3. Optional: implement `SECURITY DEFINER` as SECURITY INVOKER + escalation flag long-term.

**Acceptance:** Each refusal documented + test snapshot SQLSTATE.

---

## PG-06 — Config vs implementation: `statement_timeout_ms`

| | |
|---|---|
| **Severity** | P3 docs |
| **Evidence** | `config.rs` ~1605 says `statement_timeout_ms` “Currently not implemented”; session layer implements `statement_timeout_ms` GUC (`session/scoped.rs`, `role_limits.rs`). |
| **Impact** | Operators trust wrong config comment. |

### Solution

1. Update `config.rs` doc comment to point at session GUC + `SET statement_timeout`.
2. Wire global default from config into session init if not already (`effective_statement_timeout_ms` in `lib.rs`).

**Acceptance:** Doc-only or small wire-up PR; `SHOW statement_timeout` reflects config default.

---

## PG-07 — Triggers / constraints refused subset

| | |
|---|---|
| **Severity** | P2 |
| **Evidence** | `docs/compatibility/data-types.md` ~61: `INSTEAD OF`, deferrable/constraint triggers, `REFERENCING` → `0A000`. |
| **Impact** | ORMs using constraint triggers for upserts may fail. |

### Solution

1. Keep refusal but improve ERROR `DETAIL` with link to doc section.
2. Roadmap: `INSTEAD OF` on views ties to `try_handle_view_instead_of_dml` — audit partial support.

**Acceptance:** Error messages actionable; compatibility matrix unchanged unless feature implemented.

---

# Part D — MySQL compatibility gaps

## MYSQL-01 — `SELECT DISTINCT … ORDER BY` non-selected columns

| | |
|---|---|
| **Severity** | P1 WordPress |
| **Evidence** | Fixture lines `gap:1` / `gap:2` in `tests/fixtures/wordpress_core_queries.sql` (~282, 393): `SELECT DISTINCT t.term_id, tr.object_id … ORDER BY t.name ASC`. `docs/compatibility/orm-and-drivers.md` calls this out. |
| **Impact** | Term/category queries in WP admin fail or return wrong order. |

### Solution

1. **Planner** — For `SELECT DISTINCT` with `ORDER BY` expressions not in select list, PostgreSQL/MySQL allow when ORDER BY expression is functionally dependent or use hidden sort keys.
2. Implement MySQL mode: add order expressions to sort key in distinct operator (standard “duplicate removal + sort” plan).
3. Files: `src/sql/planner.rs` (distinct planning), `src/sql/executor/` distinct operator.
4. Re-run corpus line 282 — mark `ok:1` in fixture when fixed.

**Acceptance:** `mysql_wordpress_corpus` gap count decreases; new unit test for DISTINCT+ORDER BY pattern.

---

## MYSQL-02 — `SQL_CALC_FOUND_ROWS` + `FOUND_ROWS()`

| | |
|---|---|
| **Severity** | P1 WordPress |
| **Evidence** | Fixture `gap:1` ~307, 317: `SELECT SQL_CALC_FOUND_ROWS wp_posts.ID … LIMIT 0, 10`. |
| **Impact** | Search admin pagination wrong. |

### Solution

1. **Translator** — `src/protocol/mysql/translator.rs`: strip or flag `SQL_CALC_FOUND_ROWS` before PG planning; set session flag `calc_found_rows = true` on query.
2. **Execution** — Run query without LIMIT for count path is **wrong**; instead execute full select into counter up to optimization, or run separate `COUNT(*)` with same WHERE (MySQL semantic approximation — document deviation if any).
3. **Wire** — Implement `SELECT FOUND_ROWS()` answering last calc (`handler.rs` / session state).

**Acceptance:** Corpus lines 307/317 become `ok:1`; `FOUND_ROWS()` test.

---

## MYSQL-03 — `UPDATE wp_posts SET guid = ''` affecting 0 rows

| | |
|---|---|
| **Severity** | P2 WordPress |
| **Evidence** | `gap:0` ~296, 336, 347 — MySQL affects 0 rows; Nano differs. |
| **Impact** | Install/upgrade scripts may think update failed. |

### Solution

1. Diagnose: likely `guid` column type, trigger, RLS, or empty string vs NULL semantics.
2. Capture row count from MySQL replay vs Nano (`mysql_wordpress_corpus` diagnostic).
3. Fix predicate evaluation or match MySQL `CLIENT_FOUND_ROWS` behavior if needed.

**Acceptance:** Rows affected match MySQL (`ok:0`).

---

## MYSQL-04 — Result column alias casing (`SELECT *` → lowercase)

| | |
|---|---|
| **Severity** | P2 WordPress/PHP |
| **Evidence** | `docs/compatibility/orm-and-drivers.md` ~23: `SELECT *` returns aliases lowercased; PHP expects `$post->ID`. |
| **Impact** | Front-end wrong field access. |

### Solution

1. **Metadata** — In MySQL resultset encoding (`protocol/mysql/handler.rs`), preserve catalog column name case from `information_schema` / table schema.
2. Do not force `to_lowercase()` on Field definitions when `character_set_results` binary or when column has quoted mixed-case name.
3. Test: `SELECT ID FROM wp_posts` returns column label `ID`.

**Acceptance:** WordPress front page manual test or PHP mysqli fetch object property case test.

---

## MYSQL-05 — Session variables stored but ineffective

| | |
|---|---|
| **Severity** | P3 |
| **Evidence** | `docs/compatibility/mysql.md` table: `group_concat_max_len`, `innodb_strict_mode`, `unique_checks`, etc. “stored, no effect”. Translator maps `GROUP_CONCAT` → `STRING_AGG` but truncation not applied. |
| **Impact** | Apps setting vars believe behavior changed. |

### Solution

1. **Priority vars** — Implement `group_concat_max_len` in aggregate executor for `STRING_AGG`/`GROUP_CONCAT` path (truncate with warning or error per MySQL).
2. **`unique_checks=OFF`** — Already documented effect for FK; verify `INSERT` unique index fast path respects session flag.
3. **Docs** — For vars that remain storage-only, emit WARNING on SET (MySQL compatibility) or document in `mysql.md`.

**Acceptance:** Setting `group_concat_max_len = 10` truncates or errors on long concat test.

---

## MYSQL-06 — `mysql_native_password` not offered

| | |
|---|---|
| **Severity** | P3 legacy clients |
| **Evidence** | `docs/compatibility/mysql.md` ~35–37: only `caching_sha2_password`; native password clients cannot authenticate. |
| **Impact** | Old PHP/mysql clients without sha2. |

### Solution

1. Optional compile-time or `--mysql-auth-native` flag registering `mysql_native_password` plugin (read-only security review).
2. Or document migration path to sha2 + RSA key retrieval (already documented).

**Acceptance:** Product decision — implement or keep doc-only.

---

## MYSQL-07 — `extended.rs` module isolation

| | |
|---|---|
| **Severity** | P3 architecture |
| **Evidence** | `src/protocol/mysql/extended.rs` `#![allow(dead_code)]`, duplicate stub `StatusFlags` / `PacketHeader` “until handler module is wired”. |
| **Impact** | Compression / multi-statement features may duplicate handler logic. |

### Solution

1. Refactor: import `StatusFlags`, `PacketHeader` from `handler.rs` (or `common` submodule).
2. Wire compression behind `feature = "compression"` in connection startup (`extended.rs` ~515+).
3. Remove dead_code allow after integration.

**Acceptance:** `cargo clippy` no dead_code on mysql protocol; compression integration test if feature enabled.

---

# Part E — Unwired / partial features

## UNWIRED-01 — `EXPLAIN (STORAGE)` accessor stubs

| | |
|---|---|
| **Severity** | P2 observability |
| **Evidence** | `engine.rs` ~17208–17249: `bloom_manager`, `zone_map_manager`, `dictionary_store`, `content_store`, `columnar_store` return `None` with comments. |
| **Impact** | `EXPLAIN (STORAGE)` incomplete vs marketing SMFI/CAS/COLUMNAR. |

### Solution

1. Hold weak refs or lazy accessors to `dict_manager`, SMFI bloom/zone structures per table.
2. Implement accessors returning stats structs used by explain printer in `sql/explain*.rs`.
3. Tests: `EXPLAIN (STORAGE)` on table with `STORAGE DICTIONARY` shows non-empty dictionary section.

**Acceptance:** At least dictionary + columnar accessors return `Some` on configured tables.

---

## UNWIRED-02 — Hrana streaming cursors

| | |
|---|---|
| **Severity** | P3 |
| **Evidence** | `api/handlers/hrana_handler.rs` ~1182: “Hrana streaming cursors are not implemented”. |
| **Impact** | libSQL clients using stream cursors get hard error. |

### Solution

1. Implement batch fetch from existing query cursor over HTTP stream body.
2. Or return `501` with JSON hint to use non-streaming pipeline (document).

**Acceptance:** Client test in `tests/hrana_*` or explicit doc in BaaS guide.

---

## UNWIRED-03 — Partial BaaS API handlers (Pinecone / DynamoDB / GraphQL)

| | |
|---|---|
| **Severity** | P3 |
| **Evidence** | `pinecone_handler.rs`, `dynamodb_handler.rs`, `graphql_parser.rs` return “not implemented” for subsets. |
| **Impact** | HTTP clients probing compatibility see 501. |

### Solution

1. Maintain machine-readable capability manifest (`server.json` / OpenAPI) listing implemented actions.
2. Per action: implement or remove route registration to avoid false advertising.

**Acceptance:** `server.json` matches handler match arms.

---

## UNWIRED-04 — HeliosProxy multi-shard prepared broadcast (external repo)

| | |
|---|---|
| **Severity** | P1 sharded OLTP |
| **Evidence** | `docs/PERFORMANCE.md`; `RELEASE_5_0_0.md`: `RoutePlan::BroadcastWrite` bind parameter mismatch on `UPDATE pgbench_tellers`. Proxy sources: `https://github.com/HeliosDatabase/heliosdb-proxy` (not in this repo). |
| **Impact** | `-M prepared` fan-out writes fail parameter binding. |

### Solution (proxy repo)

1. In broadcast write path, ensure each shard receives substituted SQL with same parameter count as shard-local `Parse`.
2. Add regression test mirroring pgbench tellers update in proxy CI.
3. Nano side: keep `tests/proxy_compat5.rs` green.

**Acceptance:** 3-shard `pgbench -M prepared` per RELEASE_5_0_0 criteria (0 errors).

---

## UNWIRED-05 — SQLite `UPDATE OR IGNORE` / `REPLACE` semantics

| | |
|---|---|
| **Severity** | P2 SQLite subset |
| **Evidence** | `docs/compatibility/sqlite.md` ~17: `UPDATE OR IGNORE` runs as plain UPDATE. |
| **Impact** | SQLite ports see errors where SQLite ignored. |

### Solution

1. Planner: map `OR IGNORE` on UPDATE to skip conflicting rows (same as insert ignore semantics on unique violation).
2. Tests in `tests/sqlite_compat_tests.rs`.

**Acceptance:** Matrix row marked ✅.

---

# Part F — Verification checklist (for implementers)

After each change:

```bash
# Default gate
cargo test --lib
cargo test --test mysql_wordpress_corpus
cargo test --test information_schema_completion
cargo test --test proxy_compat5
cargo test gh27_adjacent_gap_extended_protocol_create_table_should_report_42p01

# Performance (optional, release)
PERF_GATE_TIER=ci scripts/perf_gate.sh --protocol pgwire
cargo test --release --test pagination_depth_curve -- --ignored --nocapture
```

---

# Part G — Suggested implementation order

| Wave | IDs | Rationale |
|------|-----|-----------|
| 1 | STAB-01, STAB-02, STAB-04 | Correctness before perf |
| 2 | MYSQL-01, MYSQL-02, MYSQL-04 | High-visibility MySQL/WordPress |
| 3 | PERF-02, PERF-01 | Analytics + scan throughput |
| 4 | PG-02, UNWIRED-04 | Sharding / 2PC |
| 5 | PG-01, PG-03, PG-04 | Catalogue completeness |
| 6 | PERF-03, PERF-04, PERF-06 | Concurrency + startup + DDL |
| 7 | Remaining P3 items | Polish |

---

# References

- [PERFORMANCE.md](../PERFORMANCE.md) — bounded areas and reproduction commands  
- [docs/compatibility/mysql.md](../compatibility/mysql.md) — MySQL session vars and auth  
- [docs/compatibility/information_schema.md](../compatibility/information_schema.md) — view population status  
- [perf/SUMMARY.md](../../perf/SUMMARY.md) — historical P0–P2 perf branch results  
- [docs/plans/specs/R5_statement_atomicity.md](../plans/specs/R5_statement_atomicity.md) — DDL atomicity design  
- [docs/plans/specs/S1_statement_off_worker.md](../plans/specs/S1_statement_off_worker.md) — offload (implemented)  
- [tests/proxy_compat5.rs](../../tests/proxy_compat5.rs) — HeliosProxy PG wire contract  

---

*Generated by repository analysis on branch `cursor/performance-compat-analysis-7c1b`. Update this file when findings are fixed (mark ID as DONE with commit SHA).*