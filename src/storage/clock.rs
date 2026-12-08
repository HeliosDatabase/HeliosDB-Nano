//! Lock-free-reader logical MVCC clock (`LogicalClock`).
//!
//! Readers sample the current commit frontier via a single `Acquire` atomic
//! load (`now()`) on a dedicated 64-byte cache line, eliminating reader/writer
//! false sharing under concurrent OLTP load.
//!
//! Clock advancement and commit announcement remain strictly serialized behind
//! a dedicated 64-byte cache-line-isolated `parking_lot::Mutex<()>`
//! (`allocate_with`) so commit timestamps stay monotonic and every announced
//! in-flight commit is visible in the conflict registry ring **before** the
//! published atomic counter advances past it.

use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;

#[repr(align(64))]
#[derive(Debug)]
struct CacheAlignedU64(AtomicU64);

#[repr(align(64))]
#[derive(Debug)]
struct CacheAlignedMutex(Mutex<()>);

/// Shared monotonically non-decreasing logical MVCC clock.
#[derive(Debug)]
pub struct LogicalClock {
    value: CacheAlignedU64,
    advance_lock: CacheAlignedMutex,
}

impl LogicalClock {
    /// Construct a logical clock starting at `initial`.
    #[inline]
    pub fn new(initial: u64) -> Self {
        Self {
            value: CacheAlignedU64(AtomicU64::new(initial)),
            advance_lock: CacheAlignedMutex(Mutex::new(())),
        }
    }

    /// Read the current logical timestamp without taking a lock.
    #[inline]
    pub fn now(&self) -> u64 {
        self.value.0.load(Ordering::Acquire)
    }

    /// Atomically increment and publish the next logical timestamp.
    #[inline]
    pub fn next(&self) -> u64 {
        let _guard = self.advance_lock.0.lock();
        let next = self.value.0.load(Ordering::Relaxed).saturating_add(1);
        self.value.0.store(next, Ordering::Release);
        next
    }

    /// Increment the clock under the serializer mutex and invoke `announce(next)`
    /// **before** publishing `next` via `Release` store.
    ///
    /// This preserves single-writer ordering for commit-flight registration and
    /// guarantees that any reader observing `now() >= next` also observes the
    /// announcement in `WriteConflictRegistry`.
    #[inline]
    pub fn allocate_with<R>(&self, announce: impl FnOnce(u64) -> R) -> (u64, R) {
        let _guard = self.advance_lock.0.lock();
        let next = self.value.0.load(Ordering::Relaxed).saturating_add(1);
        let res = announce(next);
        self.value.0.store(next, Ordering::Release);
        (next, res)
    }

    /// Raise the clock to at least `floor`; never lowers it.
    #[inline]
    pub fn raise_to(&self, floor: u64) {
        if self.now() >= floor {
            return;
        }
        let _guard = self.advance_lock.0.lock();
        if self.value.0.load(Ordering::Relaxed) < floor {
            self.value.0.store(floor, Ordering::Release);
        }
    }
}
