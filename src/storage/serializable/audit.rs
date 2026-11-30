//! Thread-local declaration scopes for Layer 1/2 writes and test-build read/write audits.

use std::cell::Cell;

thread_local! {
    /// Depth of declared Layer-1 / Layer-2 write scopes on this thread.
    /// While `> 0`, `WriteGate` Layer-3 skips coarse safety-net publication.
    static DECLARED_WRITE_DEPTH: Cell<u32> = const { Cell::new(0) };
}

/// RAII guard marking a `WriteGate` call on this thread as already declared
/// by a Layer-1 or Layer-2 serializable publisher (or internal non-conflict permit).
pub struct DeclaredWriteGuard {
    _private: (),
}

impl DeclaredWriteGuard {
    #[inline]
    pub fn enter() -> Self {
        DECLARED_WRITE_DEPTH.with(|d| d.set(d.get().saturating_add(1)));
        Self { _private: () }
    }
}

impl Drop for DeclaredWriteGuard {
    #[inline]
    fn drop(&mut self) {
        DECLARED_WRITE_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
    }
}

#[inline]
pub fn is_write_declared() -> bool {
    DECLARED_WRITE_DEPTH.with(|d| d.get() > 0)
}
