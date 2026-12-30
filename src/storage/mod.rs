//! Storage layer for HeliosDB Nano
//!
//! RocksDB storage engine with MVCC, WAL, branching, and vector indexes.

#![allow(deprecated)]

// Spec R5.5: the storage half of one ALTER TABLE statement as one write group.
pub(crate) mod alter_batch;
pub mod backup;
pub mod backup_sql;
mod branch;
/// What a branch changed, and a merge's conflict strategy.
pub mod branch_diff;
// sprinter 6bc4a4040eb7 (phase B3): the branch CATALOG overlay — a branch's own
// definitions (and drops) of tables, `bmeta:{level}:table:{t}`, resolved
// through the session's chain by every catalog reader.
pub mod branch_catalog;
pub mod clock;
pub use clock::LogicalClock;
// sprinter 6bc4a4040eb7 (phase B4): a branch is a fork: the write gate's hook that
// freezes what a live child sees before its parent changes it.
pub(crate) mod branch_freeze;
// sprinter 6bc4a4040eb7 (phase B2): the branch view — every read and write of
// a table on a branch. An ordinary module (it used to be a `#[path]` child of
// `engine`), so the write-gate funnel scan checks its writes like any other.
pub(crate) mod branch_view;
mod branch_worker;
pub(crate) mod catalog;
pub mod catalog_history;
pub mod commit_bus;
#[cfg(test)]
pub(crate) use catalog::BRANCH_FK_CACHE_HITS;
mod copy_marker;
pub mod crash_point;
// Spec R5.3: one catalog DDL statement, one durable write group.
pub mod ddl_batch;
pub mod ddl_journal;
pub mod ddl_pending;
mod dirty_tracker;
// Spec P3.1: the WAL archiver measures its filesystem with the same helper.
pub(crate) mod disk;
pub mod dump;
mod engine;
#[cfg(test)]
pub(crate) use engine::SNAPSHOT_ROWS_READ;
mod gin_index;
// Where the generated keys of a table count from after `TRUNCATE … RESTART IDENTITY`.
mod identity_restart;
// The authoritative map of every key prefix in the default column family.
pub mod internal_relations; // Which catalogued tables belong to the engine
pub mod keyspace;
// Spec R5.6: per-table layout epochs; a statement reads its catalog and its rows
// under one view.
pub mod layout_epochs;
mod lock_manager;
mod materialized_view;
mod mv_auto_refresh;
pub(crate) mod mv_delta;
pub(crate) mod mv_delta_apply;
mod mv_incremental;
mod mv_scheduler;
mod mv_system_views;
mod mvcc;
pub mod partition_catalog;
pub mod partition_community;
pub mod partition_curve;
pub mod partition_lifecycle;
mod partition_merge;
pub mod partition_vector;
pub mod pg_objects;
mod prefix_decode;
pub(crate) mod range_topk;
pub mod rename_lineage;
pub mod shard_catalog;
pub(crate) mod simd_agg;
pub(crate) mod vector_row;
// Spec P5.1: the replication epoch as a stored value (`repl:epoch`), read by
// the engine at every open in every build (`replication::epoch` re-exports it
// for the HA code, which a build without an HA feature does not compile).
pub mod replication_epoch;
// Spec P5.1 §11.A: the fence and promotion records every engine open reads
// (a fenced primary's directory opens fenced, an interrupted promotion's in
// no mode), in every build.
pub mod replication_records;
// Spec P2.1: the commit path's wait for standby acknowledgements of the
// physical sequence, and the slot an unconfirmed commit is reported in.
pub mod replication_wait;
// Spec R5.2: the one funnel every full-row decode goes through, and the missing
// values (`meta:attmissing:`) it answers from.
pub(crate) mod row_shape;
// Spec R5.4 (P12): per-row write locks and per-table change epochs.
pub mod row_locks;
/// Commit-time backward validation (`SERIALIZABLE`) and snapshot-validated index probes (`H1`).
pub mod serializable;
pub mod statistics;
mod stats;
pub(crate) mod store_view;
// Spec P3.1: archived WAL segments of an encrypted dataset are sealed with
// the dataset key through the same codec.
pub mod tde;
pub mod time_travel;
pub mod memory_budget;
pub mod row_format_v2;
// Spec R5.1: the per-table writer lock.
pub(crate) mod table_locks;
// Spec R5.5: what a row version written before a table's layout changed needs to be
// read under its definition now (`meta:table_layout:`).
pub(crate) mod table_layout;
pub(crate) mod table_moves;
mod transaction;
pub(crate) use engine::AsOfSnapshotReader;
pub(crate) use transaction::{StagedEscrowDelta, StatementQueryReadGuard};
mod vector_index;
pub mod version_gc;
mod view_catalog;
mod wal;
pub(crate) use wal::statement_capture::Guard as StatementWalCaptureGuard;
pub(crate) mod wal_recovery;
// The one decision of whether this process may write to the RocksDB store.
mod write_gate;
pub(crate) mod write_outcome;

// Storage-level filtering modules
pub mod bloom_filter;
pub mod implicit_smfi;
pub mod predicate_pushdown;
pub mod simd_filter;
pub(crate) mod smfi_batch_agg;
pub(crate) mod sst_bulk_copy;
pub mod zone_map;

// Lock-free high-performance ingestion subsystem
pub mod lockfree;

// Per-column storage optimization modules
pub mod columnar;
pub mod compression;
pub mod conflict;
pub mod content_addr;
pub mod dictionary;
// R3.4 typed columnar batch format v2 + vectorized kernels
pub mod group_commit;
pub mod redo_lgwr;
mod redo_scan;
pub mod typed_batch;
pub mod typed_kernels;

// Row-level caching
pub mod row_cache;

// ART (Adaptive Radix Tree) Index
pub mod art_index;
pub mod art_manager;
pub mod art_node;
pub mod index_form;

// Durable index snapshots (R4.2) & crash-incremental WAL replay (N-L02)
pub mod index_snapshot;
pub mod index_wal_replay;

// Self-Maintaining Filter Index (SMFI) modules - Phase 1-4
pub mod columnar_zone_summary;
pub mod filter_consolidation_worker;
pub mod filter_index_delta;
pub mod parallel_filter;
pub mod speculative_filter;

pub use branch::{
    BranchCloseGuard, BranchDrainState, BranchDrains, BranchExclusiveGuard, BranchHold, BranchId,
    BranchLiveStorageStats, BranchManager, BranchMetadata, BranchOptions, BranchRegistry, BranchState, BranchStats,
    BranchStorageMode, BranchStorageTelemetry, BranchTransaction, GitLinkMetadata, MergeConflict, MergeResult,
    MergeStrategy, BRANCH_CNT_PREFIX, BRANCH_CREATED_AT_UNIX_MS, BRANCH_DETACH_RATE_LIMIT_MB_SEC, BRANCH_DETACH_STATE,
    BRANCH_DETACH_TABLES, BRANCH_DETACH_WAIT, BRANCH_DRAIN_TIMEOUT, BRANCH_EPHEMERAL_EXPIRED_HORIZON,
    BRANCH_EXPIRES_AT_UNIX_MS, BRANCH_HYDRATE_THRESHOLD_ROWS, BRANCH_LABEL, BRANCH_MVCC_FORK_TS, BRANCH_STORAGE_MODE,
    GIT_COMMIT_PREFIX, GIT_CONFIG_KEY, GIT_DDL_HISTORY_PREFIX, GIT_LINK_PREFIX, GIT_PR_PREFIX,
    GIT_SCHEMA_SNAPSHOT_PREFIX,
};
pub(crate) use branch_view::OverlayCacheScope;
pub use branch_view::{
    branch_row_key, branch_tombstone_key, BranchArbitration, BranchKeyClaim, BranchStagedWrites, BranchUniqueConflict,
    BranchView, KeyState, LevelEntry, COMMITTED_OVERLAY_MAX_ENTRIES, COMMITTED_OVERLAY_ROW_BUDGET,
};
pub use catalog::Catalog;
pub use ddl_batch::DdlBatch;
pub use dirty_tracker::{Change, ChangeType, DirtyTracker, DirtyTrackerError};
pub use dump::{
    CompressionType as DumpCompressionType, DumpManager, DumpMetadata, DumpMode, DumpOptions, DumpOutputFormat,
    DumpReport, DumpType, RestoreExisting, RestoreOptions, RestoreReport, RestoreSelection, RestoreValidation,
    SqlDialect as DumpSqlDialect, SqlDumpOptions,
};
pub use engine::{
    is_rocksdb_name, DirectBulkLoadResult, LogicalCatchup, StorageEngine, StorageStats, SynchronousCommitOverrideGuard,
    TableKind,
};
pub(crate) use engine::{
    ColumnarAggregateOp, ColumnarAggregateSpec, SimpleIntHavingOp, SimpleIntHavingSpec, StackDataKey,
};
pub use gin_index::{GinIndex, GinIndexManager, GinIndexStats};
pub use index_snapshot::{IndexOpenReport, IndexSnapshotPersistReport};
pub use keyspace::{Classified, KeyClass};
pub use layout_epochs::{LayoutEpochs, LayoutStamp, StatementScope};
pub use lock_manager::{LockGuard, LockManager, LockState, LockType, StatementRetryPolicy};
pub use materialized_view::{MaterializedViewCatalog, MaterializedViewMetadata};
pub use mv_auto_refresh::{AutoRefreshConfig, AutoRefreshWorker};
pub use mv_delta::{
    Delta as MvDelta, DeltaOperation as MvDeltaOperation, DeltaSet as MvDeltaSet, DeltaTracker as MvDeltaTracker,
    DeltaType as MvDeltaType,
};
pub use mv_incremental::{
    Delta as IncDelta, DeltaOperation, DeltaSet as IncDeltaSet, DeltaTracker as IncDeltaTracker, IncrementalRefresher,
    RefreshCost, RefreshResult, RefreshStrategy,
};
pub use mv_scheduler::{CpuMonitor, MVScheduler, Priority, RefreshTask, SchedulerConfig, SchedulerStats};
pub use mv_system_views::{AutoRefreshStatus, CpuUsageInfo, MvSystemViews};
pub use mvcc::{Snapshot, SnapshotId};
pub use redo_lgwr::DirectRedoLgwr;
pub use row_shape::data_row_arity_refusals;
pub use statistics::{ColumnStatistics, StatisticsAnalyzer, StatisticsCache, TableStatistics};
pub use stats::{DatabaseStats, GlobalStatsCollector, ReplicationRole, StatsSnapshot};
pub use time_travel::{GcConfig, Scn, SnapshotManager, SnapshotMetadata, TransactionId};
#[doc(hidden)]
pub use transaction::debug_next_commit_stamped;
pub use transaction::{
    RowLockHold, Transaction, TransactionSavepointSnapshot, UncommittedWriteCensus, UncommittedWriteHold,
};
pub(crate) use vector_index::exact_distance;
pub use vector_index::{
    PersistentPolicy, StandardDumpState, StandardIndexDump, StoredVectorRecord, StoredVectorSearchResult,
    VectorIndexManager, VectorIndexMetadata, VectorIndexStats, VectorIndexType, VectorIndexUndoOp,
};
pub use version_gc::{VersionGcConfig, VersionGcCycleStats, VersionStorageStats};
pub use view_catalog::{ViewCatalog, ViewMetadata};
pub use wal::{
    CleanupStats, ReplayStats, WalEntry, WalIntegrityReport, WalMetrics, WalOperation, WalSyncMode, WriteAheadLog,
};
pub use wal_recovery::WalAdoptionReport;
pub use write_gate::{GateMode, WriteGate};

// Storage-level filtering exports
pub use bloom_filter::{
    BlockBloomFilter, BloomFilter, BloomFilterConfig, BloomFilterStats, ColumnBloomFilter, TableBloomFilters,
};
pub use predicate_pushdown::{
    analyze_for_pushdown, AnalyzedPredicate, PredicateOp, PredicatePushdownManager, PushdownAnalysis, PushdownConfig,
    PushdownStats,
};
pub use simd_filter::{
    simd_capabilities, CombinedPredicate, FilterOp, FilterPredicate, FilterResult, SimdCapabilities, SimdFilterStats,
    SimdLevel, SimdPredicateFilteringEngine,
};
pub use zone_map::{BlockZoneMap, ColumnZoneMap, RangeOp, TableZoneMap, ValueRange};

// SMFI exports - Self-Maintaining Filter Index
pub use columnar_zone_summary::{
    BlockDecision, BlockZoneSummary, ColumnZoneSummary, Histogram, HistogramBucket, HyperLogLog, McvEntry,
    SummaryMatch, TableZoneSummaries,
};
pub use filter_consolidation_worker::{
    ConsolidationConfig, ConsolidationHistoryEntry, ConsolidationStats, FilterConsolidationWorker,
};
pub use filter_index_delta::{
    BloomFilterDelta,
    // Bulk load suspension support
    BulkLoadGuard,
    BulkLoadReason,
    BulkLoadResult,
    FilterDelta,
    FilterDeltaStats,
    FilterDeltaType,
    FilterIndexConfig,
    FilterIndexDeltaTracker,
    SuspendedTableInfo,
    TableFilterDeltas,
    ZoneMapDelta,
    DEFAULT_BULK_LOAD_THRESHOLD,
};
pub use parallel_filter::{
    AdaptiveParallelFilter, ParallelBlockScanner, ParallelFilterConfig, ParallelFilterEngine, ParallelFilterStats,
};
pub use speculative_filter::{
    FilterStatus, PatternStats, PatternType, QueryPattern, QueryPatternTracker, SpeculativeConfig,
    SpeculativeFilterManager, SpeculativeFilterMeta, SpeculativeFilterStats,
};

// Lock-free ingestion exports
pub use lockfree::{
    // Row ID generation
    BatchRowIdAllocator,
    // High-level API
    BulkInsertResult,
    HierarchicalRowIdGenerator,
    IngestionError,
    IngestionResult,
    // Configuration
    IngestionSafetyLevel,
    IngestionStats,
    LockFreeIngestionConfig,
    LockFreeIngestionEngine,
    // WAL management
    PartitionedWalManager,
    RecoveryResult,
    RowIdGenerator,
    // Write buffer
    TransactionBuffer,
    TransactionHandle,
    WalOp,
    WalPartition,
    WalRecord,
    WalRecovery,
    WriteOp,
};

// Per-column storage optimization exports
pub use catalog::PersistedIndexDefinition;
pub use catalog::StoredComment;
// The ONE index-type → owning-structure classifier, shared by CREATE INDEX,
// DROP INDEX and the open-time rebuild so the mapping cannot drift again.
pub use catalog::{index_family, IndexFamily};
// Spec P1.2: the vector families a physical standby's hook builds.
#[cfg(feature = "ha-tier1")]
pub(crate) use catalog::physical_vector_family;
// The ONE physical-teardown body behind that classifier, shared by DROP INDEX
// (`sql::executor::ddl::handle_drop_index`) and DROP TABLE
// (`Catalog::drop_table_taking_partition_children`).
pub(crate) use catalog::teardown_index_structures;
pub use catalog::{PersistedSeqState, PersistedSequence, DEFAULT_SEQUENCE_CACHE};
// Role / ACL catalog (HC4 storage slice). Read and enforced by
// `crate::privileges`.
pub use catalog::{
    is_reserved_role_name, AclRecord, RoleRecord, BUILTIN_HELIOS_ROLE_OID, BUILTIN_POSTGRES_ROLE_OID, FIRST_ROLE_OID,
    RESERVED_ROLE_NAMES,
};
pub use columnar::{BatchPresence, ColumnBatch, ColumnarStats, ColumnarStore, BATCH_SIZE};
pub use compression::{
    ColumnCompressionMetadata, CompressionCodec, CompressionConfig, CompressionManager, CompressionStats,
};
pub use content_addr::{ContentAddressedStore, CAS_MIN_SIZE};
pub use dictionary::{ColumnDictionary, DictionaryManager, DictionaryStats};
pub use row_cache::{RowCache, RowCacheConfig, RowCacheFillTicket, RowCacheKey, RowCacheStats};

// ART Index exports
pub use art_index::{AdaptiveRadixTree, ArtIndexError, ArtIndexStats, ArtIndexType, ArtIterator, ArtResult};
pub use art_manager::{
    ArtIndexManager, ArtManagerStats, EnforcedUniqueIndex, ForeignKeyInfo, KeyHold, RowState, SharedArtIndex,
    UniqueConflict,
};
pub use art_node::{ArtNode, LeafNode, Node16, Node256, Node4, Node48, NodeHeader, RowId, MAX_PREFIX_LEN};

use crate::Value;

/// Key type
pub type Key = Vec<u8>;

/// Versioned value with timestamp
#[derive(Debug, Clone)]
pub struct VersionedValue {
    /// Value
    pub value: Option<Value>,
    /// Timestamp
    pub timestamp: u64,
    /// Deleted flag
    pub deleted: bool,
}

impl VersionedValue {
    /// Create a new versioned value
    pub fn new(value: Value, timestamp: u64) -> Self {
        Self {
            value: Some(value),
            timestamp,
            deleted: false,
        }
    }

    /// Create a tombstone (deleted)
    pub fn tombstone(timestamp: u64) -> Self {
        Self {
            value: None,
            timestamp,
            deleted: true,
        }
    }

    /// Check if deleted
    pub fn is_deleted(&self) -> bool {
        self.deleted
    }
}
