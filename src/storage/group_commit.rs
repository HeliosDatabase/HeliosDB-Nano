//! Hybrid Option 2 + Option 1 durability coordinator & `nano-lgwr` WAL flusher.
//!
//! Durability tiers:
//! 1. **Option 2 (`DirectRedoLgwr`)**: Pre-allocated circular segments opened
//!    with `O_DIRECT | O_DSYNC` + lock-free 4 KiB-aligned in-memory ring +
//!    `"nano-lgwr"` 200 us heartbeat and 0 us demand beats.
//! 2. **Option 1 (`DedicatedWalFlusher`)**: Dedicated `"nano-lgwr"` OS thread
//!    calling `db.flush_wal(true)` with 0 us pre-sleep and automatic in-flight
//!    cohort coalescing (used for dynamic `SET synchronous_commit = on`
//!    sessions on `durable_commit = false` stores and physical-replication
//!    primaries).
//! 3. **Fallback closure mode**: Used by standalone unit tests exercising
//!    [`GroupCommitter::wait_durable`] with custom closures.

use parking_lot::{Condvar, Mutex};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

const DEFAULT_WAL_FLUSHER_IDLE_HIBERNATE: Duration = Duration::from_secs(5);
const COHORT_EWMA_IDLE_DECAY_WINDOW: Duration = Duration::from_millis(250);

/// Dedicated `"nano-lgwr"` OS thread flushing RocksDB's WAL (`Option 1`).
struct DedicatedWalFlusher {
    db: Arc<rocksdb::DB>,
    inner: Arc<WalFlusherInner>,
    idle_hibernate: Duration,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

struct WalFlusherInner {
    thread_alive: AtomicBool,
    state: Mutex<WalFlusherState>,
    flusher_cv: Condvar,
    waiter_cv: Condvar,
    async_notify: tokio::sync::Notify,
}

struct WalFlusherState {
    accumulating: u64,
    requested: u64,
    completed: u64,
    in_flight_gen: u64,
    in_flight_seq: u64,
    durable_seq: u64,
    waiters_in_gen: u32,
    active_sync_waiters: u32,
    ewma_cohort_x16: u32,
    ewma_flush_us: u64,
    last_flush_at: Option<Instant>,
    thread_alive: bool,
    stop: bool,
    failed: std::collections::BTreeMap<u64, String>,
}

struct ActiveWalWaiterGuard<'a> {
    inner: &'a WalFlusherInner,
    armed: bool,
}

impl<'a> ActiveWalWaiterGuard<'a> {
    fn new(inner: &'a WalFlusherInner) -> Self {
        Self { inner, armed: false }
    }

    fn arm_locked(&mut self, st: &mut WalFlusherState) {
        if !self.armed {
            st.active_sync_waiters = st.active_sync_waiters.saturating_add(1);
            self.armed = true;
        }
    }
}

impl Drop for ActiveWalWaiterGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut st = self.inner.state.lock();
            st.active_sync_waiters = st.active_sync_waiters.saturating_sub(1);
        }
    }
}

impl DedicatedWalFlusher {
    fn new(db: Arc<rocksdb::DB>) -> Self {
        Self::with_idle_hibernate(db, DEFAULT_WAL_FLUSHER_IDLE_HIBERNATE)
    }

    fn with_idle_hibernate(db: Arc<rocksdb::DB>, idle_hibernate: Duration) -> Self {
        Self {
            db,
            inner: Arc::new(WalFlusherInner {
                thread_alive: AtomicBool::new(false),
                state: Mutex::new(WalFlusherState {
                    accumulating: 1,
                    requested: 0,
                    completed: 0,
                    in_flight_gen: 0,
                    in_flight_seq: 0,
                    durable_seq: 0,
                    waiters_in_gen: 0,
                    active_sync_waiters: 0,
                    ewma_cohort_x16: 16,
                    ewma_flush_us: 4_000,
                    last_flush_at: None,
                    thread_alive: false,
                    stop: false,
                    failed: std::collections::BTreeMap::new(),
                }),
                flusher_cv: Condvar::new(),
                waiter_cv: Condvar::new(),
                async_notify: tokio::sync::Notify::new(),
            }),
            idle_hibernate,
            thread: Mutex::new(None),
        }
    }

    fn ensure_started(&self) -> std::result::Result<(), String> {
        if self.inner.thread_alive.load(Ordering::Acquire) {
            return Ok(());
        }
        self.ensure_started_slow()
    }

    fn ensure_started_slow(&self) -> std::result::Result<(), String> {
        let mut handle_slot = self.thread.lock();
        let prev_handle = {
            let st = self.inner.state.lock();
            if st.stop {
                return Err("nano-lgwr stopped before WAL flush completed".to_string());
            }
            if st.thread_alive {
                return Ok(());
            }
            handle_slot.take()
        };
        if let Some(prev) = prev_handle {
            if prev.thread().id() != std::thread::current().id() {
                let _ = prev.join();
            }
        }
        let db = Arc::clone(&self.db);
        let inner = Arc::clone(&self.inner);
        let idle_hibernate = self.idle_hibernate;
        let mut st = self.inner.state.lock();
        if st.stop {
            return Err("nano-lgwr stopped before WAL flush completed".to_string());
        }
        if st.thread_alive {
            return Ok(());
        }
        let handle = std::thread::Builder::new()
            .name("nano-lgwr".to_string())
            .spawn(move || Self::flusher_loop(db, inner, idle_hibernate))
            .map_err(|e| format!("failed to spawn nano-lgwr WAL flusher thread: {e}"))?;
        self.inner.thread_alive.store(true, Ordering::Release);
        st.thread_alive = true;
        *handle_slot = Some(handle);
        Ok(())
    }

    fn compute_target_cohort(st: &WalFlusherState) -> u32 {
        let ewma_cohort = st.ewma_cohort_x16.saturating_add(8) / 16;
        st.waiters_in_gen.max(st.active_sync_waiters).max(ewma_cohort)
    }

    fn flusher_loop(db: Arc<rocksdb::DB>, inner: Arc<WalFlusherInner>, idle_hibernate: Duration) {
        loop {
            let (target_gen, covered_seq, waiters_this_gen) = {
                let mut st = inner.state.lock();
                while !st.stop && st.requested <= st.completed {
                    if inner.flusher_cv.wait_for(&mut st, idle_hibernate).timed_out()
                        && !st.stop
                        && st.requested <= st.completed
                        && st.active_sync_waiters == 0
                    {
                        inner.thread_alive.store(false, Ordering::Release);
                        st.thread_alive = false;
                        return;
                    }
                }
                if st.stop && st.requested <= st.completed {
                    inner.thread_alive.store(false, Ordering::Release);
                    st.thread_alive = false;
                    return;
                }
                if let Some(last_flush) = st.last_flush_at {
                    if Instant::now().saturating_duration_since(last_flush) > COHORT_EWMA_IDLE_DECAY_WINDOW {
                        st.ewma_cohort_x16 = 16;
                    }
                }
                // Adaptive arrival-quiescence cohorting across c = 1 .. 128+ with no fixed c=32 cap.
                let mut target_cohort = Self::compute_target_cohort(&st);
                if !st.stop && target_cohort >= 2 && st.waiters_in_gen < target_cohort {
                    let outer_budget_us = (st.ewma_flush_us / 20).clamp(250, 2_500);
                    let quiet_gap_us = (outer_budget_us / 3).clamp(150, 450);
                    let outer_deadline = Instant::now() + Duration::from_micros(outer_budget_us);
                    loop {
                        if st.stop {
                            break;
                        }
                        target_cohort = target_cohort.max(Self::compute_target_cohort(&st));
                        if st.waiters_in_gen >= target_cohort {
                            break;
                        }
                        let now = Instant::now();
                        if now >= outer_deadline {
                            break;
                        }
                        let step_wait =
                            Duration::from_micros(quiet_gap_us).min(outer_deadline.saturating_duration_since(now));
                        let prev_waiters = st.waiters_in_gen;
                        let timed_out = inner.flusher_cv.wait_for(&mut st, step_wait).timed_out();
                        if timed_out && st.waiters_in_gen == prev_waiters {
                            break;
                        }
                    }
                }
                let gen = st.accumulating;
                let waiters = st.waiters_in_gen;
                let covered_seq = db.latest_sequence_number();
                st.waiters_in_gen = 0;
                st.accumulating = gen.saturating_add(1);
                st.in_flight_gen = gen;
                st.in_flight_seq = covered_seq;
                (gen, covered_seq, waiters)
            };

            let flush_start = Instant::now();
            let res = db.flush_wal(true).map_err(|e| e.to_string());
            let flush_us = u64::try_from(flush_start.elapsed().as_micros())
                .unwrap_or(u64::MAX)
                .clamp(100, 200_000);

            {
                let mut st = inner.state.lock();
                let now = Instant::now();
                let sample_x16 = waiters_this_gen.max(1).saturating_mul(16);
                let decayed = st
                    .last_flush_at
                    .is_some_and(|t| now.saturating_duration_since(t) > COHORT_EWMA_IDLE_DECAY_WINDOW);
                st.ewma_cohort_x16 = if decayed {
                    sample_x16
                } else {
                    (st.ewma_cohort_x16.saturating_mul(3) + sample_x16 + 2) / 4
                };
                st.ewma_flush_us = (st.ewma_flush_us.saturating_mul(7).saturating_add(flush_us)) / 8;
                st.last_flush_at = Some(now);
                st.completed = st.completed.max(target_gen);
                match res {
                    Ok(()) => {
                        st.durable_seq = st.durable_seq.max(covered_seq);
                    }
                    Err(msg) => {
                        st.failed.insert(target_gen, msg);
                        let cutoff = st.completed.saturating_sub(ERROR_RETENTION_GENS);
                        st.failed.retain(|g, _| *g > cutoff);
                    }
                }
                inner.waiter_cv.notify_all();
            }
            inner.async_notify.notify_waiters();
        }
    }

    fn wait_durable(&self, target_seq: u64) -> std::result::Result<(), String> {
        self.ensure_started()?;
        let _wait = crate::session::scoped::SessionScopedState::enter_current_wait("LWLock", "WALWrite");
        let mut active_guard = ActiveWalWaiterGuard::new(&self.inner);
        let (my_gen, mut st) = loop {
            let mut st = self.inner.state.lock();
            if target_seq > 0 && st.durable_seq >= target_seq {
                return Ok(());
            }
            if !st.thread_alive {
                drop(st);
                self.ensure_started_slow()?;
                continue;
            }
            active_guard.arm_locked(&mut st);
            let g = if target_seq > 0 && st.in_flight_gen > st.completed && st.in_flight_seq >= target_seq {
                st.in_flight_gen
            } else {
                let g = st.accumulating;
                st.waiters_in_gen = st.waiters_in_gen.saturating_add(1);
                st.requested = st.requested.max(g);
                self.inner.flusher_cv.notify_one();
                g
            };
            break (g, st);
        };
        while st.completed < my_gen {
            if st.stop {
                return Err("nano-lgwr stopped before WAL flush completed".to_string());
            }
            self.inner.waiter_cv.wait(&mut st);
        }
        match st.failed.get(&my_gen) {
            Some(msg) => Err(msg.clone()),
            None => Ok(()),
        }
    }

    async fn wait_durable_async(&self, target_seq: u64) -> std::result::Result<(), String> {
        self.ensure_started()?;
        let _wait = crate::session::scoped::SessionScopedState::enter_current_wait("LWLock", "WALWrite");
        let mut active_guard = ActiveWalWaiterGuard::new(&self.inner);
        let my_gen = loop {
            let mut st = self.inner.state.lock();
            if target_seq > 0 && st.durable_seq >= target_seq {
                return Ok(());
            }
            if !st.thread_alive {
                drop(st);
                self.ensure_started_slow()?;
                continue;
            }
            active_guard.arm_locked(&mut st);
            if target_seq > 0 && st.in_flight_gen > st.completed && st.in_flight_seq >= target_seq {
                break st.in_flight_gen;
            }
            let g = st.accumulating;
            st.waiters_in_gen = st.waiters_in_gen.saturating_add(1);
            st.requested = st.requested.max(g);
            self.inner.flusher_cv.notify_one();
            break g;
        };

        loop {
            let notified = self.inner.async_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let st = self.inner.state.lock();
                if st.completed >= my_gen {
                    return match st.failed.get(&my_gen) {
                        Some(msg) => Err(msg.clone()),
                        None => Ok(()),
                    };
                }
                if st.stop {
                    return Err("nano-lgwr stopped before WAL flush completed".to_string());
                }
            }
            notified.await;
        }
    }
}

impl Drop for DedicatedWalFlusher {
    fn drop(&mut self) {
        {
            let mut st = self.inner.state.lock();
            st.stop = true;
            self.inner.flusher_cv.notify_all();
            self.inner.waiter_cv.notify_all();
        }
        self.inner.async_notify.notify_waiters();
        if let Some(handle) = self.thread.lock().take() {
            if handle.thread().id() != std::thread::current().id() {
                let _ = handle.join();
            }
        }
    }
}

/// Hybrid durability coordinator (`DirectRedoLgwr` / `DedicatedWalFlusher` / closure fallback).
pub struct GroupCommitter {
    state: Mutex<State>,
    cv: Condvar,
    notify_async: tokio::sync::Notify,
    window: Duration,
    direct_redo: OnceLock<Arc<super::redo_lgwr::DirectRedoLgwr>>,
    wal_flusher: OnceLock<DedicatedWalFlusher>,
}

struct State {
    /// Generation currently accepting joiners. Starts at 1.
    accumulating: u64,
    /// Highest generation whose flush has finished (successfully or not).
    completed: u64,
    /// A leader has claimed `accumulating` and is collecting its cohort.
    leader_present: bool,
    /// A `flush_wal` call is in flight (at most one at a time).
    flush_in_progress: bool,
    /// Number of committers currently joined in `accumulating`.
    cohort_size: u32,
    /// Size of the most recently closed cohort (used to avoid artificial sleep at `c=1`).
    last_cohort_size: u32,
    /// Completion timestamp of the most recent flush.
    last_completed_at: Option<Instant>,
    /// Failed flushes by generation.
    failed: std::collections::BTreeMap<u64, String>,
}

const ERROR_RETENTION_GENS: u64 = 1024;

impl GroupCommitter {
    pub fn new(window: Duration) -> Self {
        Self {
            state: Mutex::new(State {
                accumulating: 1,
                completed: 0,
                leader_present: false,
                flush_in_progress: false,
                cohort_size: 0,
                last_cohort_size: 0,
                last_completed_at: None,
                failed: std::collections::BTreeMap::new(),
            }),
            cv: Condvar::new(),
            notify_async: tokio::sync::Notify::new(),
            window,
            direct_redo: OnceLock::new(),
            wal_flusher: OnceLock::new(),
        }
    }

    /// Install Option 2 `DirectRedoLgwr` (`O_DIRECT` pre-allocated pulse ring).
    pub fn install_direct_redo(&self, redo: Arc<super::redo_lgwr::DirectRedoLgwr>) {
        let _ = self.direct_redo.set(redo);
    }

    /// Install Option 1 RocksDB `Arc<DB>` for the dedicated `"nano-lgwr"` WAL flusher.
    pub fn install_db(&self, db: Arc<rocksdb::DB>) {
        let _ = self.wal_flusher.set(DedicatedWalFlusher::new(db));
    }

    /// Accumulation window this committer was configured with.
    pub fn window(&self) -> Duration {
        self.window
    }

    /// Block until durability covering prior writes completes.
    pub fn wait_durable<F>(&self, flush: F) -> std::result::Result<(), String>
    where
        F: FnOnce() -> std::result::Result<(), String>,
    {
        self.wait_durable_at_seq(0, flush)
    }

    /// Block until durability covering at least RocksDB sequence `target_seq` completes.
    pub fn wait_durable_at_seq<F>(&self, target_seq: u64, flush: F) -> std::result::Result<(), String>
    where
        F: FnOnce() -> std::result::Result<(), String>,
    {
        if let Some(redo) = self.direct_redo.get() {
            let target = redo.latest_reserved_lsn();
            if redo.durable_lsn() >= target {
                return Ok(());
            }
            let _wait = crate::session::scoped::SessionScopedState::enter_current_wait("LWLock", "WALWrite");
            return redo.request_and_wait_durable(target).map_err(|e| e.to_string());
        }
        if let Some(flusher) = self.wal_flusher.get() {
            return flusher.wait_durable(target_seq);
        }

        let _wait = crate::session::scoped::SessionScopedState::enter_current_wait("LWLock", "WALWrite");
        let mut st = self.state.lock();
        let my_gen = st.accumulating;
        if st.leader_present {
            st.cohort_size = st.cohort_size.saturating_add(1);
            while st.completed < my_gen {
                self.cv.wait(&mut st);
            }
            return match st.failed.get(&my_gen) {
                Some(msg) => Err(msg.clone()),
                None => Ok(()),
            };
        }

        st.leader_present = true;
        st.cohort_size = 1;

        let effective_window = if self.window.is_zero() || st.flush_in_progress {
            Duration::ZERO
        } else if st.last_cohort_size >= 4 {
            self.window
        } else if st.last_cohort_size >= 2 {
            self.window / 2
        } else if st
            .last_completed_at
            .is_some_and(|t| t.elapsed() <= self.window.saturating_mul(2))
        {
            self.window / 4
        } else {
            Duration::ZERO
        };

        if !effective_window.is_zero() {
            drop(st);
            std::thread::sleep(effective_window);
            st = self.state.lock();
        }

        while st.flush_in_progress {
            self.cv.wait(&mut st);
        }

        debug_assert_eq!(st.accumulating, my_gen);
        st.last_cohort_size = st.cohort_size;
        st.cohort_size = 0;
        st.accumulating = my_gen + 1;
        st.leader_present = false;
        st.flush_in_progress = true;
        drop(st);

        let result = flush();

        let mut st = self.state.lock();
        st.flush_in_progress = false;
        st.last_completed_at = Some(Instant::now());
        st.completed = st.completed.max(my_gen);
        if let Err(msg) = &result {
            st.failed.insert(my_gen, msg.clone());
            let cutoff = st.completed.saturating_sub(ERROR_RETENTION_GENS);
            st.failed.retain(|gen, _| *gen > cutoff);
        }
        self.cv.notify_all();
        self.notify_async.notify_waiters();
        result
    }

    /// Async non-blocking durability wait for Tokio server tasks.
    pub async fn wait_durable_async(&self, db: std::sync::Arc<rocksdb::DB>) -> std::result::Result<(), String> {
        self.wait_durable_async_at_seq(db, 0).await
    }

    /// Async non-blocking durability wait covering at least RocksDB sequence `target_seq`.
    pub async fn wait_durable_async_at_seq(
        &self,
        db: std::sync::Arc<rocksdb::DB>,
        target_seq: u64,
    ) -> std::result::Result<(), String> {
        if let Some(redo) = self.direct_redo.get() {
            let target = redo.latest_reserved_lsn();
            if redo.durable_lsn() >= target {
                return Ok(());
            }
            let _wait = crate::session::scoped::SessionScopedState::enter_current_wait("LWLock", "WALWrite");
            return redo
                .request_and_wait_durable_async(target)
                .await
                .map_err(|e| e.to_string());
        }
        if let Some(flusher) = self.wal_flusher.get() {
            return flusher.wait_durable_async(target_seq).await;
        }
        // Fallback when `install_db` wasn't called yet: initialize lazily if needed.
        let flusher = self.wal_flusher.get_or_init(|| DedicatedWalFlusher::new(db));
        flusher.wait_durable_async(target_seq).await
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[test]
    fn single_committer_flushes_once() {
        let gc = GroupCommitter::new(Duration::ZERO);
        let flushes = AtomicUsize::new(0);
        gc.wait_durable(|| {
            flushes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .unwrap();
        assert_eq!(flushes.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn cohort_shares_one_flush() {
        let gc = Arc::new(GroupCommitter::new(Duration::from_millis(50)));
        let flushes = Arc::new(AtomicUsize::new(0));
        let threads = 8;
        let mut handles = Vec::new();
        for _ in 0..threads {
            let gc = Arc::clone(&gc);
            let flushes = Arc::clone(&flushes);
            handles.push(std::thread::spawn(move || {
                gc.wait_durable(|| {
                    flushes.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(20));
                    Ok(())
                })
                .unwrap();
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let n = flushes.load(Ordering::SeqCst);
        assert!(
            n >= 1 && n < threads,
            "expected grouped flushes, got {n} for {threads} committers"
        );
    }

    #[test]
    fn flush_error_propagates_to_whole_generation() {
        let gc = Arc::new(GroupCommitter::new(Duration::from_millis(30)));
        let attempts = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let gc = Arc::clone(&gc);
            let attempts = Arc::clone(&attempts);
            handles.push(std::thread::spawn(move || {
                gc.wait_durable(|| {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(10));
                    Err("disk on fire".to_string())
                })
            }));
        }
        let mut errs = 0;
        for h in handles {
            if h.join().unwrap().is_err() {
                errs += 1;
            }
        }
        assert_eq!(errs, 4);
    }

    #[test]
    fn generations_advance_after_completion() {
        let gc = GroupCommitter::new(Duration::ZERO);
        for _ in 0..3 {
            gc.wait_durable(|| Ok(())).unwrap();
        }
        let st = gc.state.lock();
        assert_eq!(st.accumulating, 4);
        assert_eq!(st.completed, 3);
        assert!(!st.leader_present);
        assert!(!st.flush_in_progress);
    }

    #[test]
    fn error_does_not_poison_next_generation() {
        let gc = GroupCommitter::new(Duration::ZERO);
        assert!(gc.wait_durable(|| Err("boom".into())).is_err());
        assert!(gc.wait_durable(|| Ok(())).is_ok());
    }

    #[test]
    fn failures_are_recorded_per_generation() {
        let gc = GroupCommitter::new(Duration::ZERO);
        assert!(gc.wait_durable(|| Err("gen1 fsync lost".into())).is_err());
        assert!(gc.wait_durable(|| Err("gen2 fsync lost".into())).is_err());
        assert!(gc.wait_durable(|| Ok(())).is_ok());
        let st = gc.state.lock();
        assert_eq!(st.failed.get(&1).map(String::as_str), Some("gen1 fsync lost"));
        assert_eq!(st.failed.get(&2).map(String::as_str), Some("gen2 fsync lost"));
        assert!(!st.failed.contains_key(&3));
    }

    #[test]
    fn adaptive_wal_flusher_coalesces_c64_and_c128_cohorts() {
        for concurrency in [64usize, 128usize] {
            let dir = tempfile::tempdir().unwrap();
            let mut opts = rocksdb::Options::default();
            opts.create_if_missing(true);
            let db = Arc::new(rocksdb::DB::open(&opts, dir.path()).unwrap());
            db.put(b"seed", b"1").unwrap();

            let flusher = Arc::new(DedicatedWalFlusher::with_idle_hibernate(
                Arc::clone(&db),
                Duration::from_secs(5),
            ));
            let barrier = Arc::new(std::sync::Barrier::new(concurrency));
            let mut handles = Vec::with_capacity(concurrency);
            for i in 0..concurrency {
                let flusher = Arc::clone(&flusher);
                let barrier = Arc::clone(&barrier);
                let db_w = Arc::clone(&db);
                handles.push(std::thread::spawn(move || {
                    barrier.wait();
                    db_w.put(format!("k{i}").as_bytes(), b"v").unwrap();
                    flusher.wait_durable(0).unwrap();
                }));
            }
            for h in handles {
                h.join().unwrap();
            }

            let st = flusher.inner.state.lock();
            assert!(
                st.completed >= 1 && st.completed <= 16,
                "expected adaptive coalescing for c={concurrency}, got {} flushes",
                st.completed
            );
            assert_eq!(st.active_sync_waiters, 0);
        }
    }

    #[test]
    fn wal_flusher_hibernates_after_idle_and_respawns() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        let db = Arc::new(rocksdb::DB::open(&opts, dir.path()).unwrap());
        db.put(b"k1", b"v1").unwrap();

        let flusher = DedicatedWalFlusher::with_idle_hibernate(Arc::clone(&db), Duration::from_millis(50));
        flusher.wait_durable(0).unwrap();
        assert!(flusher.inner.thread_alive.load(Ordering::Acquire));

        let deadline = Instant::now() + Duration::from_secs(2);
        while flusher.inner.thread_alive.load(Ordering::Acquire) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            !flusher.inner.thread_alive.load(Ordering::Acquire),
            "nano-lgwr flusher should hibernate after idle timeout"
        );

        db.put(b"k2", b"v2").unwrap();
        flusher.wait_durable(0).unwrap();
        assert!(
            flusher.inner.thread_alive.load(Ordering::Acquire),
            "nano-lgwr flusher should respawn cleanly on demand"
        );
        let st = flusher.inner.state.lock();
        assert!(st.completed >= 2);
        assert_eq!(st.active_sync_waiters, 0);
    }
}
