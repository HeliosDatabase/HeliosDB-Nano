# HeliosDB-Nano v5.3 Roadmap — Pure-Rust PostgreSQL 18 Parity & Wave 5 Acceleration (`dev/5.3`)

## Architectural Invariants

1. **Zero C / Zero C FFI / Zero AGPL:**
   - **Zero C binaries or C `-sys` bindings:** `libpg_query`/`pg_query`, `libicu`, `libgeos_c`/`proj-sys`, and `openssl-sys` are excluded.
   - **Zero `AGPL`/`GPL` code:** `pgrust` source is never copied or adapted (`AGPL-3.0` firewall). Upstream PostgreSQL 18 grammar, keyword tables, and built-in OID metadata (`PostgreSQL License`, MIT/BSD-equivalent) + permissive Rust crates (`Apache-2.0`, `MIT`, `Unicode-3.0`) are the sole specification & dependency sources.
   - **Zero new `unsafe`:** All new PG 18 modules (`src/sql/pg_frontend/`, `src/sql/jsonpath/`, `src/sql/pg_types/`, `src/sql/collation.rs`, `src/sql/extensions/`) enforce `#![forbid(unsafe_code)]`.
2. **Feature-Gate Hierarchy (`Cargo.toml`):**
   - Umbrella feature **`pg18-parity`** (enabled in `default`, omitted from minimal `embedded`) expands to:
     - `pg18-parser` — Custom pure-Rust PG 18 token normalizer + performance-optimized recursive-descent/Pratt parser
     - `pg18-types` — `jsonpath`, `range`/`multirange`, `inet`/`cidr`/`macaddr`, geometric types, `domain`, scaled `NUMERIC`, special temporal literals, `oid`/`reg*`
     - `pg18-icu` — Pure-Rust `icu4x` collations (`C` / `C.UTF-8` stays default for `0%` ART/SMFI penalty)
     - `pg18-extensions` — Pure-Rust virtual extensions (`vector`, `uuid-ossp`, `pgcrypto`, `pg_trgm`, `citext`, `hstore`, `ltree`, `unaccent`, `fuzzystrmatch`, `intarray`, `btree_gist`, `btree_gin`)
     - `geo-pure-rust` — Pure-Rust `postgis_core` / spatial functions via permissive `geo`, `wkt`, and `rstar`
3. **`StorageEngine`, On-Disk `Value` & OLTP Fast-Path Invariant (`0.0%` Regression):**
   - `StorageEngine` (`RocksDB` + `DirectRedoLgwr` + `SnapshotManager` zero-hook MVCC + `BranchManager` 5 modes + ART + SMFI 3.0 + PQ-HNSW + TDE + standby + 16K-slot sharding) preserves existing data directories, `.hdb` dumps, and physical WAL standbys cleanly (`DataType` append-only tail, `sizeof(Value) == 40`).
   - Zero-allocation OLTP recognizers (`try_direct_autocommit_*`, `fast_select_rows_*`, `resolve_pinned_plan`) continue running ahead of the general SQL parser.
   - Protocol-aware `?` routing (`sql_dialect = 'postgres'` on PG wire keeps `?` as a PG operator while MySQL/SQLite/`SET sql_dialect = 'polyglot'`/explicit `query(sql, params)` keep positional placeholders).

---

## Five-Wave Plan (`dev/5.3`, Target: `38.1%` -> `96%–98.5%+` Non-C `pg_regress`)

| Wave | Scope | Primary Gap Closed | Target Parity |
|---|---|---|---|
| **Wave 1** | Dialect `?` GUC + pure-Rust PG 18 token normalizer (`type 'lit'`, `=>` named args, `pg_catalog.`, `OPERATOR(...)`), PG output header/numeric scale formatting, JSON string auto-coercion, `pg_input_is_valid`, sandboxed opt-in `COPY FROM` | Eliminates fixture cascades (`3,318`), formatting diffs (`5,356`), txn aborts, JSON literal errors (`356`), named args (`116`) | `~62%–68%` |
| **Wave 2** | Custom performance-optimized pure-Rust PG 18 recursive-descent + Pratt parser (`pg18-parser`), 4-tier PG keywords, multi-action `ALTER TABLE`, `ENUM ADD/RENAME VALUE`, `AS RANGE`, `DOMAIN`, `RULE`, `STATISTICS`, `COLLATION`, `COLLATE`, `AT TIME ZONE`, `IS JSON`, PL/pgSQL `ISNULL` | Eliminates `sqlparser-rs` grammar ceiling across `~10K+` error/skipped statements | `~78%–84%` |
| **Wave 3** | Append-only `DataType` tail + single `Value::PgScalar(Arc<PgScalar>)`, full SQL:2023 `jsonpath` + `JSON_TABLE` array paths (`N2`, `N3`, `21000` multi-row scalar subquery), `Range`/`Multirange`, temporal specials (`today`/`infinity`), `Interval * Float8` (`N6`), `inet`/`cidr`/`macaddr`, geo scalars, `oid`/`reg*`, pure-Rust `icu4x` collations | Resolves type, range, temporal, JSONPath, network, and ICU collation suites | `~88%–92%` |
| **Wave 4** | 1:1 PG 18 built-in OID catalog tables (`OID < 16384`), complete virtual `pg_catalog` (`pg_attribute`, `pg_type`, `pg_constraint`, `pg_depend`, `pg_class.relowner`, `pg_policies`, etc.), fast indexed catalog joins (fixing `cluster.sql`), complete `DdlJournal` atomic DDL rollback, virtual `INHERITS` & `CREATE RULE` | Enables unmodified `pgbench -i --init-steps=dtgpf`, `psql \d+`, `pg_dump`, DBeaver/DataGrip | `~94%–96%` |
| **Wave 5** | Pure-Rust virtual extensions (`vector`, `uuid-ossp`, `pgcrypto`, `pg_trgm`, `citext`, `hstore`, `ltree`, `unaccent`, `fuzzystrmatch`, `intarray`, `postgis_core`), AlloyDB-style SMFI/ART pushdowns, safe-Rust vectorized SMFI batch `GROUP BY` (`< 7.85 ms` on 200K `Q1`), and Direct `SstFileWriter` bulk `COPY` (`< 3.69 s` durable `pgbench -i -s 10`, `14/14` wins) | Closes `pg_regress` contrib/analytics and durable `pgbench -i` gap with zero regressions | `~97%–98.5%+` |

---

## Implementation Status (`dev/5.3` — Waves 1–5 Complete)

All five pure-Rust waves (`pg18-parity` umbrella feature + `pg18-extensions` + `geo-pure-rust` + vectorized SMFI batch `GROUP BY` + direct `SstFileWriter` bulk `COPY` + parallel PK backfill) are implemented on branch `dev/5.3` with `#![forbid(unsafe_code)]`, zero new `-sys` crates, `std::mem::size_of::<Value>() == 40`, and `0` warnings on `--no-default-features --features embedded`.

- **Verified suites:** `pg18_wave1_frontend_and_formatting`, `pg18_wave2_parser_completeness`, `pg18_wave3_types_jsonpath_icu`, `pg18_wave4_catalog_inherits_rules`, `pg18_wave5_extensions_smfi_copy`, `post_5_0_qwen3_findings_n1_n6`, `release_5_0_pgbench_init_and_oversized_redo`, `partition_catalog`, `partition_other_features`, `ddl_txn_rollback` (**45 passed, 1 `#[ignore]` bench, 0 failed**), `code_graph_phase2` (**18/18**), and `copy_bulk_insert` lib tests (**15/15**).
- **Verified Wave 5 release targets:** Durable `pgbench -i -s 10` (`durable_commit = true`) completed in **`3.09 s`** (`3,124 ms` wall-clock, `< 3.69 s` target, `1,000,000` accounts), and un-cached 200K `Q1` vectorized SMFI `GROUP BY` (`result_cache_max_bytes = 0`, 160 groups) measured **`3.515 ms`** warm PG-wire median (`< 7.85 ms` target). Full details are recorded in [DEV_5_3_PG18_PARITY.md](../benchmarks/DEV_5_3_PG18_PARITY.md).

*(Out of scope for `dev/5.3` and tracked locally for `v6.0`: full replacement of `librocksdb-sys` with pure-Rust `HeliosCore` LSM storage.)*
