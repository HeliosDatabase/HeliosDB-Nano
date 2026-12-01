### Added

- **Lock-free `LogicalClock` (`src/storage/clock.rs`)**: Replaced the global `RwLock<u64>` MVCC timestamp lock with an atomic timestamp counter and lightweight commit serializer (`AtomicU64` + commit mutex), eliminating shared-lock atomic cache-line bouncing on concurrent snapshot reads.
- **Zero-allocation binary/text PGWire `DataRow` encoder (`src/protocol/postgres/direct_row_encode.rs`)**: Encodes mixed text and binary (`format = 1`) wire result rows directly into `write_buf` in 64 KiB chunks while preserving `22P03` and `54000` validation.
- **Projected PK fast-select (`src/fast_projected_select.rs`)**: Extended the bypass-planner, zero-offload PK point-lookup fast path and `RowCache::get_arc` lookup to column-projected queries (`SELECT col1 [, col2 ...] FROM tbl WHERE pk = <lit|$1>`).
- **Reverse ART iteration & SIMD parallel aggregates (`src/storage/simd_agg.rs`, `src/storage/range_topk.rs`)**: Added LIFO-stack reverse range scans (`DESC` / `DESC NULLS LAST` / `M5` exact indexed range + Top-K) and 24-shard parallel RocksDB raw-iterator scans with AVX2 `Int2`/`Int4` batch summation (`M3`).

### Changed

- **Lock-free connection state (`src/protocol/postgres/{prepared,result_cache,handler,server}.rs`)**: Removed internal `Arc<RwLock<...>>` locks from `PreparedStatementManager` using inline unnamed slots, sharded `WireResultCache` across 16 shards with per-shard 128-bit bloom filters, added `read_buf` direct buffer receives and Linux `SO_REUSEPORT` accept workers, and enabled arithmetic (`+`, `-`, `*`) parameter OID inference (`param_infer.rs`).
- **Single-lock `RESET ALL` & in-memory role switches**: `RESET ALL`, `DISCARD ALL`, `SET ROLE`, and `SET SESSION AUTHORIZATION` execute in memory without spawning transactions or WAL `fdatasync`s; `RESET ALL` preserves `SET ROLE` and `SET SESSION AUTHORIZATION` per PostgreSQL semantics without invalidating the global wire result cache, and `SessionScopedState::reset_all_gucs` drains active overrides in one lock pass.
- **Storage cache & snapshot concurrency**: Sharded `SnapshotManager::snapshot_cache` into 16 `ShardedLruCache` partitions (`32,768` cap), sized `RowCache::for_cache_size` dynamically, and enabled zero-allocation `RowCacheKeyBorrow` lookups.

### Fixed

- **Fallback `INSERT` & `INSERT ... SELECT` durability**: Added autocommit durability barriers and WAL LSN progression to non-fast-path `LogicalPlan::Insert` and `LogicalPlan::InsertSelect` completions.
- **MVCC conflict detection on concurrent fast `UPDATE`/`DELETE`**: Recorded fast-path row writes in `WriteConflictRegistry` so `REPEATABLE READ` / `SERIALIZABLE` writers reliably raise SQLSTATE `40001` instead of silently overwriting, safely allowing concurrent fast `UPDATE`/`DELETE` alongside unrelated open `READ COMMITTED` transactions under versioned storage.
- **Session utility transaction scoping (`try_handle_utility_statement`)**: Checked `global_txn_visible()` instead of the process-wide global transaction flag so session-scoped autocommit utilities succeed concurrently with an open handle-level transaction.
