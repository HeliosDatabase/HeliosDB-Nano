//! Sliding-window rate limiting and per-role concurrency / rate budgets for MCP.
//!
//! Uses a true timestamp deque rather than tumbling fixed buckets so a burst
//! straddling a window boundary can never double the allowed rate.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use dashmap::DashMap;
use once_cell::sync::Lazy;

/// True sliding-window rate limiter.
#[derive(Debug)]
pub struct SlidingWindowLimiter {
    max_calls: u32,
    window: Duration,
    timestamps: Mutex<VecDeque<Instant>>,
}

impl SlidingWindowLimiter {
    /// Build a sliding-window limiter allowing at most `max_calls` inside any
    /// contiguous `window`.
    #[must_use]
    pub fn new(max_calls: u32, window: Duration) -> Self {
        let clamped_window = if window.is_zero() {
            Duration::from_millis(1)
        } else {
            window
        };
        Self {
            max_calls,
            window: clamped_window,
            timestamps: Mutex::new(VecDeque::new()),
        }
    }

    /// Build a per-minute sliding-window limiter (`window = 60s`).
    #[must_use]
    pub fn per_minute(max_calls_per_minute: u32) -> Self {
        Self::new(max_calls_per_minute, Duration::from_secs(60))
    }

    /// Admit one call at `Instant::now()`, or return the wait time until the
    /// oldest call in the window expires (`Err(retry_after)`).
    ///
    /// # Errors
    /// Returns the remaining duration before a slot opens when the window is full.
    pub fn try_acquire(&self) -> Result<(), Duration> {
        if self.max_calls == 0 {
            return Err(self.window);
        }
        let now = Instant::now();
        let mut guard = match self.timestamps.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        while let Some(&oldest) = guard.front() {
            if now.saturating_duration_since(oldest) >= self.window {
                guard.pop_front();
            } else {
                break;
            }
        }
        if guard.len() >= self.max_calls as usize {
            let retry_after = guard
                .front()
                .map(|&oldest| self.window.saturating_sub(now.saturating_duration_since(oldest)))
                .unwrap_or(Duration::from_millis(1))
                .max(Duration::from_millis(1));
            return Err(retry_after);
        }
        guard.push_back(now);
        Ok(())
    }
}

/// Configured per-role statement and concurrency limits shared across sessions
/// of the same role on one database instance.
#[derive(Debug, Clone, Copy)]
pub struct RoleLimits {
    /// Maximum statements allowed inside `window` (`None` = unlimited).
    pub max_statements: Option<u32>,
    /// Sliding window duration for `max_statements` (defaults to 60s).
    pub window: Duration,
    /// Maximum statements running concurrently for this role (`None` = unlimited).
    pub max_concurrent: Option<usize>,
}

impl Default for RoleLimits {
    fn default() -> Self {
        Self {
            max_statements: None,
            window: Duration::from_secs(60),
            max_concurrent: None,
        }
    }
}

impl RoleLimits {
    /// Convenience constructor for `statements_per_minute` + optional concurrency cap.
    #[must_use]
    pub fn per_minute(statements_per_minute: u32, max_concurrent: Option<usize>) -> Self {
        Self {
            max_statements: Some(statements_per_minute),
            window: Duration::from_secs(60),
            max_concurrent,
        }
    }
}

#[derive(Debug)]
struct RoleBudgetState {
    limits: RoleLimits,
    limiter: Option<SlidingWindowLimiter>,
    running: AtomicUsize,
}

impl RoleBudgetState {
    fn from_limits(limits: RoleLimits) -> Self {
        let limiter = limits
            .max_statements
            .map(|max| SlidingWindowLimiter::new(max, limits.window));
        Self {
            limits,
            limiter,
            running: AtomicUsize::new(0),
        }
    }
}

static ROLE_BUDGETS: Lazy<DashMap<(u64, String), Arc<RoleBudgetState>>> = Lazy::new(DashMap::new);

/// Configure or replace shared per-role limits for `(db_instance_id, role)`.
pub fn set_role_limits(db_instance_id: u64, role: &str, limits: RoleLimits) {
    let key = (db_instance_id, role.to_ascii_lowercase());
    ROLE_BUDGETS.insert(key, Arc::new(RoleBudgetState::from_limits(limits)));
}

/// Remove configured per-role limits for `(db_instance_id, role)`.
pub fn clear_role_limits(db_instance_id: u64, role: &str) {
    ROLE_BUDGETS.remove(&(db_instance_id, role.to_ascii_lowercase()));
}

/// Reason a per-role budget check refused a call.
#[derive(Debug, Clone, Copy)]
pub enum RoleLimitRefusal {
    Concurrency,
    Rate { retry_after: Duration },
}

/// RAII permit decrementing the per-role running counter on drop.
#[derive(Debug)]
pub struct RoleCallPermit {
    state: Arc<RoleBudgetState>,
}

impl Drop for RoleCallPermit {
    fn drop(&mut self) {
        self.state.running.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Acquire a per-role concurrency + rate slot if limits are configured for `(db_instance_id, role)`.
///
/// # Errors
/// Returns [`RoleLimitRefusal`] when the role's concurrency cap or sliding-window rate is exceeded.
pub fn acquire_role_slot(db_instance_id: u64, role: &str) -> Result<Option<RoleCallPermit>, RoleLimitRefusal> {
    let key = (db_instance_id, role.to_ascii_lowercase());
    let Some(entry) = ROLE_BUDGETS.get(&key) else {
        return Ok(None);
    };
    let state = Arc::clone(entry.value());
    drop(entry);

    let running = state.running.fetch_add(1, Ordering::AcqRel) + 1;
    if let Some(max_conc) = state.limits.max_concurrent {
        if running > max_conc {
            state.running.fetch_sub(1, Ordering::AcqRel);
            return Err(RoleLimitRefusal::Concurrency);
        }
    }

    if let Some(limiter) = &state.limiter {
        if let Err(retry_after) = limiter.try_acquire() {
            state.running.fetch_sub(1, Ordering::AcqRel);
            return Err(RoleLimitRefusal::Rate { retry_after });
        }
    }

    Ok(Some(RoleCallPermit { state }))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn sliding_window_blocks_until_oldest_expires() {
        let limiter = SlidingWindowLimiter::new(2, Duration::from_millis(80));
        assert!(limiter.try_acquire().is_ok());
        assert!(limiter.try_acquire().is_ok());
        let wait = limiter.try_acquire().unwrap_err();
        assert!(wait >= Duration::from_millis(1));
        std::thread::sleep(Duration::from_millis(90));
        assert!(limiter.try_acquire().is_ok());
    }
}
