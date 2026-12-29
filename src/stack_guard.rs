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
/// next check. A debug build needs far more for the same calls, so it leaves more
/// where there is more: a quarter of what a stack has above the usual 2 MiB, up
/// to [`MOST_RESERVED`].
const RESERVE: usize = 256 * 1024;
const USUAL_STACK: usize = 2 * 1024 * 1024;
const MOST_RESERVED: usize = 2 * 1024 * 1024;

/// What [`remaining_or_assumed`] answers where the platform does not say: less
/// than the smallest default stack leaves (1 MiB on Windows, 2 MiB for a thread).
const ASSUMED: usize = 768 * 1024;

/// `LOWEST` before the first question, and when the platform has no answer.
const NOT_ASKED: usize = 0;
const UNKNOWN: usize = 1;

thread_local! {
    /// Lowest address of this thread's stack, which grows downwards, and what
    /// `check` leaves of it.
    static LOWEST: Cell<(usize, usize)> = const { Cell::new((NOT_ASKED, RESERVE)) };
}

fn reserve_of(size: usize) -> usize {
    if !cfg!(debug_assertions) {
        return RESERVE;
    }
    (RESERVE + size.saturating_sub(USUAL_STACK) / 4).min(MOST_RESERVED)
}

/// Bytes left on the stack of the running thread, where the platform says.
pub fn remaining() -> Option<usize> {
    remaining_and_reserve().map(|(left, _)| left)
}

/// The first question of a thread. Its answer holds for as long as the thread runs.
#[cold]
#[inline(never)]
fn ask_once(cell: &Cell<(usize, usize)>) -> (usize, usize) {
    let answer = match stack_of_thread() {
        Some((lowest, size)) => (lowest, reserve_of(size)),
        None => (UNKNOWN, RESERVE),
    };
    cell.set(answer);
    answer
}

// Asked for every expression of every row.
#[inline]
fn remaining_and_reserve() -> Option<(usize, usize)> {
    let (lowest, reserve) = LOWEST
        .try_with(|cell| match cell.get() {
            (NOT_ASKED, _) => ask_once(cell),
            known => known,
        })
        .unwrap_or((UNKNOWN, RESERVE));
    if lowest == UNKNOWN {
        return None;
    }
    let marker = 0u8;
    let here = std::ptr::from_ref(std::hint::black_box(&marker)) as usize;
    here.checked_sub(lowest).map(|left| (left, reserve))
}

/// [`remaining`], or a careful guess.
pub fn remaining_or_assumed() -> usize {
    remaining().unwrap_or(ASSUMED)
}

/// `54001` when the running thread has too little stack left to go deeper.
#[inline]
pub fn check() -> Result<()> {
    match remaining_and_reserve() {
        Some((left, reserve)) if left < reserve => Err(too_deep()),
        _ => Ok(()),
    }
}

/// PostgreSQL's error for a statement that needs more stack than there is.
#[cold]
#[inline(never)]
pub fn too_deep() -> Error {
    Error::sql_state("54001", "stack depth limit exceeded")
}

/// The lowest address of the running thread's stack, and its size.
#[cfg(target_os = "linux")]
fn stack_of_thread() -> Option<(usize, usize)> {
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
    (answered && size > 0 && !lowest.is_null()).then_some((lowest as usize, size))
}

#[cfg(target_os = "macos")]
fn stack_of_thread() -> Option<(usize, usize)> {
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
    highest.checked_sub(size).map(|lowest| (lowest, size))
}

#[cfg(windows)]
fn stack_of_thread() -> Option<(usize, usize)> {
    #[link(name = "kernel32")]
    extern "system" {
        fn GetCurrentThreadStackLimits(low: *mut usize, high: *mut usize);
    }
    let mut low = 0usize;
    let mut high = 0usize;
    // SAFETY: the call writes the limits of the calling thread's stack to the two locals.
    unsafe { GetCurrentThreadStackLimits(&raw mut low, &raw mut high) };
    (low != 0 && low < high).then(|| (low, high - low))
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn stack_of_thread() -> Option<(usize, usize)> {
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
            let (left, actual, levels) = std::thread::Builder::new()
                .stack_size(size)
                .spawn(|| {
                    (
                        remaining(),
                        stack_of_thread().map(|(_, actual)| actual),
                        levels_if_known(),
                    )
                })
                .unwrap()
                .join()
                .unwrap();
            if let Some(left) = left {
                // `pthread_attr_setstacksize` guarantees at least `size`; glibc's
                // stack cache may satisfy a 2 MiB request with an 8 MiB stack.
                let actual = actual.unwrap_or(size);
                assert!(actual >= size, "actual {actual} < requested {size}");
                assert!(
                    left > actual / 2 && left <= actual + 64 * 1024,
                    "{left} of {actual} (requested {size})"
                );
                assert!(levels > 100, "{levels} levels of {actual}");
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
    fn a_debug_build_keeps_more_of_a_larger_stack_in_reserve() {
        const KIB: usize = 1024;
        for (size, reserve) in [
            (1024, 256),
            (2048, 256),
            (4096, 768),
            (16 * 1024, 2048),
            (64 * 1024, 2048),
        ] {
            let reserve = if cfg!(debug_assertions) { reserve } else { 256 };
            assert_eq!(reserve_of(size * KIB), reserve * KIB, "{size} KiB");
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
