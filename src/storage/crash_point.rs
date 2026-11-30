//! Deterministic process-exit crash points for schema and transaction atomicity tests.
//!
//! Compiled to a zero-cost no-op unless the `internal-tests` Cargo feature is active.
//! When `HELIOSDB_NANO_TEST_CRASH_AT=<name>:<detail>[:<nth>]` matches [`hit`], the
//! process terminates immediately via `std::process::exit(0)` without running `Drop`
//! handlers or close-time checkpoints, leaving only the RocksDB WAL bytes already
//! written on disk.

#[cfg(feature = "internal-tests")]
use std::sync::atomic::{AtomicU64, Ordering};

/// Environment variable controlling deterministic crash injection in `internal-tests` builds.
pub const CRASH_AT_ENV: &str = "HELIOSDB_NANO_TEST_CRASH_AT";

#[cfg(feature = "internal-tests")]
static MATCH_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Trigger a crash point if `HELIOSDB_NANO_TEST_CRASH_AT` matches `name` and `detail`.
///
/// Supported patterns:
/// - `<name>:<detail>` — exits on the first matching hit (`nth = 1`).
/// - `<name>:*` — matches any `detail` for `<name>` on the first hit.
/// - `<name>:<detail>:<nth>` / `<name>:*:<nth>` — exits on the `nth` (1-based) matching hit.
#[inline]
pub fn hit(name: &str, detail: &str) {
    #[cfg(feature = "internal-tests")]
    {
        hit_impl(name, detail);
    }
    #[cfg(not(feature = "internal-tests"))]
    {
        let _ = (name, detail);
    }
}

#[cfg(feature = "internal-tests")]
#[cold]
fn hit_impl(name: &str, detail: &str) {
    let Ok(spec) = std::env::var(CRASH_AT_ENV) else {
        return;
    };
    if spec.is_empty() {
        return;
    }
    let mut parts = spec.splitn(3, ':');
    let Some(spec_name) = parts.next() else {
        return;
    };
    let spec_detail = parts.next().unwrap_or("*");
    let target_nth: u64 = match parts.next() {
        Some(raw) => match raw.parse::<u64>() {
            Ok(n) if n >= 1 => n,
            _ => return,
        },
        None => 1,
    };

    if spec_name != name {
        return;
    }
    if spec_detail != "*" && spec_detail != detail {
        return;
    }

    let seen = MATCH_COUNTER.fetch_add(1, Ordering::SeqCst) + 1;
    if seen == target_nth {
        tracing::warn!("{CRASH_AT_ENV}: terminating process at crash point {name}:{detail} (occurrence {seen})");
        std::process::exit(0);
    }
}
