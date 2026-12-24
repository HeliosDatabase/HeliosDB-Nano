//! The stack a thread has left.
//!
//! Expressions, plans and routine bodies are trees, and the code that reads them
//! calls itself once per level. A statement decides how deep its tree is, so
//! those functions ask here before they go one level down: a statement that is
//! too deep is refused with SQLSTATE 54001, as PostgreSQL does, instead of
//! ending the process.

use crate::{Error, Result};
use std::cell::Cell;

/// Stack of the threads that run the statements of a server. Only the part a
/// statement uses takes memory.
pub const STATEMENT_THREAD_STACK: usize = 16 * 1024 * 1024;

/// What [`check`] leaves for the function that asks and all it calls before the
/// next check.
const RESERVE: usize = 256 * 1024;

/// What [`remaining_or_assumed`] answers where the platform does not say: less
/// than the smallest default stack leaves (1 MiB on Windows, 2 MiB for a thread).
const ASSUMED: usize = 768 * 1024;

/// `LOWEST` before the first question, and when the platform has no answer.
const NOT_ASKED: usize = 0;
const UNKNOWN: usize = 1;

thread_local! {
    /// Lowest address of this thread's stack, which grows downwards.
    static LOWEST: Cell<usize> = const { Cell::new(NOT_ASKED) };
}

/// Bytes left on the stack of the running thread, where the platform says.
pub fn remaining() -> Option<usize> {
    let lowest = LOWEST
        .try_with(|cell| {
            if cell.get() == NOT_ASKED {
                cell.set(lowest_address().unwrap_or(UNKNOWN));
            }
            cell.get()
        })
        .unwrap_or(UNKNOWN);
    if lowest == UNKNOWN {
        return None;
    }
    let marker = 0u8;
    let here = std::ptr::from_ref(std::hint::black_box(&marker)) as usize;
    here.checked_sub(lowest)
}

/// [`remaining`], or a careful guess.
pub fn remaining_or_assumed() -> usize {
    remaining().unwrap_or(ASSUMED)
}

/// `54001` when the running thread has too little stack left to go deeper.
#[inline]
pub fn check() -> Result<()> {
    match remaining() {
        Some(left) if left < RESERVE => Err(too_deep()),
        _ => Ok(()),
    }
}

/// PostgreSQL's error for a statement that needs more stack than there is.
#[cold]
#[inline(never)]
pub fn too_deep() -> Error {
    Error::sql_state("54001", "stack depth limit exceeded")
}

#[cfg(target_os = "linux")]
fn lowest_address() -> Option<usize> {
    // musl answers for the main thread with what is mapped so far, not with how
    // far that stack can grow.
    if cfg!(target_env = "musl") && std::thread::current().name() == Some("main") {
        return None;
    }
    let mut attributes = std::mem::MaybeUninit::<libc::pthread_attr_t>::uninit();
    let mut lowest: *mut libc::c_void = std::ptr::null_mut();
    let mut size: libc::size_t = 0;
    // SAFETY: `pthread_getattr_np` initialises `attributes` when it returns 0, and
    // only then are they read and destroyed; the other pointers are to locals.
    let answered = unsafe {
        if libc::pthread_getattr_np(libc::pthread_self(), attributes.as_mut_ptr()) != 0 {
            return None;
        }
        let answered = libc::pthread_attr_getstack(attributes.as_ptr(), &raw mut lowest, &raw mut size) == 0;
        libc::pthread_attr_destroy(attributes.as_mut_ptr());
        answered
    };
    (answered && size > 0 && !lowest.is_null()).then_some(lowest as usize)
}

#[cfg(target_os = "macos")]
fn lowest_address() -> Option<usize> {
    // SAFETY: both calls only read the attributes of the calling thread.
    let (highest, size) = unsafe {
        let thread = libc::pthread_self();
        (
            libc::pthread_get_stackaddr_np(thread) as usize,
            libc::pthread_get_stacksize_np(thread),
        )
    };
    // Some releases report 512 KiB for the main thread whatever it has.
    if size < 1024 * 1024 {
        return None;
    }
    highest.checked_sub(size)
}

#[cfg(windows)]
fn lowest_address() -> Option<usize> {
    #[link(name = "kernel32")]
    extern "system" {
        fn GetCurrentThreadStackLimits(low: *mut usize, high: *mut usize);
    }
    let mut low = 0usize;
    let mut high = 0usize;
    // SAFETY: the call writes the limits of the calling thread's stack to the two locals.
    unsafe { GetCurrentThreadStackLimits(&raw mut low, &raw mut high) };
    (low != 0 && low < high).then_some(low)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn lowest_address() -> Option<usize> {
    None
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn levels() -> usize {
        let frame = [0u8; 1024];
        if check().is_err() {
            return 0;
        }
        let below = levels();
        std::hint::black_box(&frame);
        below + 1
    }

    /// A function that calls itself until `check` refuses returns, on a stack of
    /// any size, and has used most of it by then.
    #[test]
    fn a_recursion_that_checks_ends_before_the_stack_does() {
        for size in [1024 * 1024, 2 * 1024 * 1024, STATEMENT_THREAD_STACK] {
            let (left, levels) = std::thread::Builder::new()
                .stack_size(size)
                .spawn(|| (remaining(), levels_if_known()))
                .unwrap()
                .join()
                .unwrap();
            if let Some(left) = left {
                assert!(left > size / 2 && left <= size + 64 * 1024, "{left} of {size}");
                assert!(levels > 100, "{levels} levels of {size}");
            }
        }
    }

    /// `levels`, on platforms where it ends.
    fn levels_if_known() -> usize {
        if remaining().is_some() {
            levels()
        } else {
            0
        }
    }

    #[test]
    fn the_refusal_is_the_one_of_postgresql() {
        match too_deep() {
            Error::Raised { sqlstate, message, .. } => {
                assert_eq!(sqlstate, "54001");
                assert_eq!(message, "stack depth limit exceeded");
            }
            other => panic!("{other:?}"),
        }
    }
}
