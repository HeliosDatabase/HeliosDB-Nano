#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
//! Unified storage memory budget partitioning `config.storage.cache_size`
//! across RocksDB block cache + `WriteBufferManager` memtable arena,
//! `RowCache`, `RowLocks::escrow_cache`, `SmfiColumnSlabCache`, and
//! `WriteConflictRegistry`.

use std::sync::atomic::{AtomicUsize, Ordering};

use rocksdb::{Cache, WriteBufferManager};

use crate::config::StorageConfig;

const MIN_TOTAL_BUDGET_BYTES: usize = 1024 * 1024;
const MIN_SUBSYSTEM_BYTES: usize = 64 * 1024;
const MAX_ESCROW_BUDGET_BYTES: usize = 64 * 1024 * 1024;
const MAX_SMFI_SLAB_BUDGET_BYTES: usize = 64 * 1024 * 1024;
const MAX_CONFLICT_BUDGET_BYTES: usize = 64 * 1024 * 1024;
const MAX_WRITE_BUFFER_BUDGET_BYTES: usize = 128 * 1024 * 1024;

/// Point-in-time accounting snapshot across all budgeted storage subsystems.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryBudgetSnapshot {
    pub total_budget_bytes: usize,
    pub rocksdb_block_cache_budget_bytes: usize,
    pub rocksdb_write_buffer_budget_bytes: usize,
    pub rocksdb_cache_used_bytes: usize,
    pub rocksdb_cache_pinned_bytes: usize,
    pub rocksdb_write_buffer_used_bytes: usize,
    pub row_cache_budget_bytes: usize,
    pub row_cache_used_bytes: usize,
    pub escrow_cache_budget_bytes: usize,
    pub escrow_cache_used_bytes: usize,
    pub smfi_slab_budget_bytes: usize,
    pub smfi_slab_used_bytes: usize,
    pub conflict_budget_bytes: usize,
    pub conflict_used_bytes: usize,
    pub total_tracked_used_bytes: usize,
}

/// Shared memory budget and live accounting coordinator for one [`super::StorageEngine`].
pub struct MemoryBudget {
    total_budget_bytes: usize,
    rocksdb_block_cache_bytes: usize,
    rocksdb_write_buffer_bytes: usize,
    row_cache_bytes: usize,
    escrow_cache_bytes: usize,
    smfi_slab_cache_bytes: usize,
    conflict_registry_bytes: usize,
    rocksdb_cache: Cache,
    write_buffer_manager: WriteBufferManager,
    row_cache_used: AtomicUsize,
    escrow_cache_used: AtomicUsize,
    smfi_slab_used: AtomicUsize,
    conflict_used: AtomicUsize,
}

impl std::fmt::Debug for MemoryBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryBudget")
            .field("total_budget_bytes", &self.total_budget_bytes)
            .field("rocksdb_block_cache_bytes", &self.rocksdb_block_cache_bytes)
            .field("rocksdb_write_buffer_bytes", &self.rocksdb_write_buffer_bytes)
            .field("row_cache_bytes", &self.row_cache_bytes)
            .field("escrow_cache_bytes", &self.escrow_cache_bytes)
            .field("smfi_slab_cache_bytes", &self.smfi_slab_cache_bytes)
            .field("conflict_registry_bytes", &self.conflict_registry_bytes)
            .field("row_cache_used", &self.row_cache_used.load(Ordering::Relaxed))
            .field("escrow_cache_used", &self.escrow_cache_used.load(Ordering::Relaxed))
            .field("smfi_slab_used", &self.smfi_slab_used.load(Ordering::Relaxed))
            .field("conflict_used", &self.conflict_used.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl MemoryBudget {
    /// Build a partitioned budget from `StorageConfig`.
    pub fn from_storage_config(sc: &StorageConfig) -> Self {
        Self::build(sc.cache_size, sc.rocksdb_write_buffer_size)
    }

    /// Build a partitioned budget from a raw `cache_size` byte count.
    pub fn with_cache_size(cache_size: usize) -> Self {
        Self::build(cache_size, None)
    }

    fn build(cache_size: usize, explicit_write_buffer_size: Option<usize>) -> Self {
        let effective = cache_size.max(MIN_TOTAL_BUDGET_BYTES);
        let row_cache_bytes = (effective.saturating_mul(12) / 100).max(MIN_SUBSYSTEM_BYTES);
        let escrow_cache_bytes =
            (effective.saturating_mul(6) / 100).clamp(MIN_SUBSYSTEM_BYTES, MAX_ESCROW_BUDGET_BYTES);
        let smfi_slab_cache_bytes =
            (effective.saturating_mul(8) / 100).clamp(MIN_SUBSYSTEM_BYTES, MAX_SMFI_SLAB_BUDGET_BYTES);
        let conflict_registry_bytes =
            (effective.saturating_mul(4) / 100).clamp(MIN_SUBSYSTEM_BYTES, MAX_CONFLICT_BUDGET_BYTES);

        let rocksdb_write_buffer_bytes = match explicit_write_buffer_size {
            Some(wb) => wb.max(MIN_SUBSYSTEM_BYTES),
            None => (effective.saturating_mul(20) / 100).clamp(256 * 1024, MAX_WRITE_BUFFER_BUDGET_BYTES),
        };

        let in_process_sum = row_cache_bytes
            .saturating_add(escrow_cache_bytes)
            .saturating_add(smfi_slab_cache_bytes)
            .saturating_add(conflict_registry_bytes);

        let rocksdb_block_cache_bytes = effective
            .saturating_sub(in_process_sum.saturating_add(rocksdb_write_buffer_bytes))
            .max(256 * 1024);

        let shared_rocksdb_cache_bytes = rocksdb_block_cache_bytes.saturating_add(rocksdb_write_buffer_bytes);
        let rocksdb_cache = Cache::new_lru_cache(shared_rocksdb_cache_bytes);
        let write_buffer_manager = WriteBufferManager::new_write_buffer_manager_with_cache(
            rocksdb_write_buffer_bytes,
            false,
            rocksdb_cache.clone(),
        );

        Self {
            total_budget_bytes: cache_size,
            rocksdb_block_cache_bytes,
            rocksdb_write_buffer_bytes,
            row_cache_bytes,
            escrow_cache_bytes,
            smfi_slab_cache_bytes,
            conflict_registry_bytes,
            rocksdb_cache,
            write_buffer_manager,
            row_cache_used: AtomicUsize::new(0),
            escrow_cache_used: AtomicUsize::new(0),
            smfi_slab_used: AtomicUsize::new(0),
            conflict_used: AtomicUsize::new(0),
        }
    }

    #[inline]
    pub fn total_budget_bytes(&self) -> usize {
        self.total_budget_bytes
    }

    #[inline]
    pub fn rocksdb_block_cache_bytes(&self) -> usize {
        self.rocksdb_block_cache_bytes
    }

    #[inline]
    pub fn rocksdb_write_buffer_bytes(&self) -> usize {
        self.rocksdb_write_buffer_bytes
    }

    #[inline]
    pub fn per_memtable_write_buffer_bytes(&self) -> usize {
        (self.rocksdb_write_buffer_bytes / 2).max(256 * 1024)
    }

    #[inline]
    pub fn row_cache_bytes(&self) -> usize {
        self.row_cache_bytes
    }

    #[inline]
    pub fn escrow_cache_bytes(&self) -> usize {
        self.escrow_cache_bytes
    }

    #[inline]
    pub fn smfi_slab_cache_bytes(&self) -> usize {
        self.smfi_slab_cache_bytes
    }

    #[inline]
    pub fn conflict_registry_bytes(&self) -> usize {
        self.conflict_registry_bytes
    }

    #[inline]
    pub fn rocksdb_cache(&self) -> &Cache {
        &self.rocksdb_cache
    }

    #[inline]
    pub fn write_buffer_manager(&self) -> &WriteBufferManager {
        &self.write_buffer_manager
    }

    #[inline]
    pub fn set_row_cache_used(&self, bytes: usize) {
        self.row_cache_used.store(bytes, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_row_cache_delta(&self, added: usize, removed: usize) {
        add_sub_atomic(&self.row_cache_used, added, removed);
    }

    #[inline]
    pub fn set_escrow_used(&self, bytes: usize) {
        self.escrow_cache_used.store(bytes, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_escrow_delta(&self, added: usize, removed: usize) {
        add_sub_atomic(&self.escrow_cache_used, added, removed);
    }

    #[inline]
    pub fn set_smfi_slab_used(&self, bytes: usize) {
        self.smfi_slab_used.store(bytes, Ordering::Relaxed);
    }

    #[inline]
    pub fn set_conflict_used(&self, bytes: usize) {
        self.conflict_used.store(bytes, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_conflict_delta(&self, added: usize, removed: usize) {
        add_sub_atomic(&self.conflict_used, added, removed);
    }

    /// Take a consistent-enough live usage snapshot across all budgeted subsystems.
    pub fn snapshot(&self) -> MemoryBudgetSnapshot {
        let rocksdb_cache_used_bytes = self.rocksdb_cache.get_usage();
        let rocksdb_cache_pinned_bytes = self.rocksdb_cache.get_pinned_usage();
        let rocksdb_write_buffer_used_bytes = self.write_buffer_manager.get_usage();
        let row_cache_used_bytes = self.row_cache_used.load(Ordering::Relaxed);
        let escrow_cache_used_bytes = self.escrow_cache_used.load(Ordering::Relaxed);
        let smfi_slab_used_bytes = self.smfi_slab_used.load(Ordering::Relaxed);
        let conflict_used_bytes = self.conflict_used.load(Ordering::Relaxed);
        let total_tracked_used_bytes = rocksdb_cache_used_bytes
            .saturating_add(row_cache_used_bytes)
            .saturating_add(escrow_cache_used_bytes)
            .saturating_add(smfi_slab_used_bytes)
            .saturating_add(conflict_used_bytes);
        MemoryBudgetSnapshot {
            total_budget_bytes: self.total_budget_bytes,
            rocksdb_block_cache_budget_bytes: self.rocksdb_block_cache_bytes,
            rocksdb_write_buffer_budget_bytes: self.rocksdb_write_buffer_bytes,
            rocksdb_cache_used_bytes,
            rocksdb_cache_pinned_bytes,
            rocksdb_write_buffer_used_bytes,
            row_cache_budget_bytes: self.row_cache_bytes,
            row_cache_used_bytes,
            escrow_cache_budget_bytes: self.escrow_cache_bytes,
            escrow_cache_used_bytes,
            smfi_slab_budget_bytes: self.smfi_slab_cache_bytes,
            smfi_slab_used_bytes,
            conflict_budget_bytes: self.conflict_registry_bytes,
            conflict_used_bytes,
            total_tracked_used_bytes,
        }
    }
}

static EDGE_RECLAIM_HOOK: std::sync::OnceLock<fn()> = std::sync::OnceLock::new();

/// Register an optional allocator page-purge hook invoked after bulk flushes on edge profiles.
pub fn register_edge_reclaim_hook(hook: fn()) {
    let _ = EDGE_RECLAIM_HOOK.set(hook);
}

#[inline]
pub(crate) fn run_edge_reclaim_hook() {
    if let Some(hook) = EDGE_RECLAIM_HOOK.get() {
        hook();
    }
}

#[inline]
fn add_sub_atomic(counter: &AtomicUsize, added: usize, removed: usize) {
    if added > removed {
        counter.fetch_add(added - removed, Ordering::Relaxed);
    } else if removed > added {
        let diff = removed - added;
        let mut cur = counter.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_sub(diff);
            match counter.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_budget_partitions_cache_size_without_overflow() {
        let mut sc = StorageConfig::default();
        sc.cache_size = 128 * 1024 * 1024;
        let budget = MemoryBudget::from_storage_config(&sc);
        assert_eq!(budget.total_budget_bytes(), 128 * 1024 * 1024);
        let allocated_sum = budget
            .rocksdb_block_cache_bytes()
            .saturating_add(budget.rocksdb_write_buffer_bytes())
            .saturating_add(budget.row_cache_bytes())
            .saturating_add(budget.escrow_cache_bytes())
            .saturating_add(budget.smfi_slab_cache_bytes())
            .saturating_add(budget.conflict_registry_bytes());
        assert!(allocated_sum <= 128 * 1024 * 1024);

        budget.record_row_cache_delta(4096, 0);
        budget.record_escrow_delta(2048, 512);
        budget.set_smfi_slab_used(1024);
        budget.set_conflict_used(512);
        let snap = budget.snapshot();
        assert_eq!(snap.row_cache_used_bytes, 4096);
        assert_eq!(snap.escrow_cache_used_bytes, 1536);
        assert_eq!(snap.smfi_slab_used_bytes, 1024);
        assert_eq!(snap.conflict_used_bytes, 512);
        assert!(snap.total_tracked_used_bytes >= 7168);
    }

    #[test]
    fn memory_budget_edge_profile_respects_64mib_cap() {
        let mut sc = StorageConfig::default();
        sc.cache_size = 64 * 1024 * 1024;
        sc.rocksdb_write_buffer_size = Some(16 * 1024 * 1024);
        let budget = MemoryBudget::from_storage_config(&sc);
        let allocated_sum = budget
            .rocksdb_block_cache_bytes()
            .saturating_add(budget.rocksdb_write_buffer_bytes())
            .saturating_add(budget.row_cache_bytes())
            .saturating_add(budget.escrow_cache_bytes())
            .saturating_add(budget.smfi_slab_cache_bytes())
            .saturating_add(budget.conflict_registry_bytes());
        assert!(
            allocated_sum <= 64 * 1024 * 1024,
            "edge profile budget sum {} exceeded 64 MiB",
            allocated_sum
        );
    }
}
