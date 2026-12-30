//! Parsed PL/pgSQL routine bodies, kept between calls.
//!
//! A routine's body is parsed once and reused by every later call. The key is
//! the body text itself, so `CREATE OR REPLACE` (a new body) can never reach a
//! stale tree, and a dropped routine's entry is simply never asked for again
//! (it is also removed by `forget`). The objects a body names are not part of
//! the cached tree: each statement of the body is planned against the
//! catalog when it runs, so a table altered or dropped since the last call is
//! seen by the next one.
//!
//! The cache is bounded: when it holds `CAPACITY` bodies it is emptied and
//! refilled by the calls that follow.

use std::collections::HashMap;
use std::sync::Arc;

use once_cell::sync::Lazy;
use parking_lot::Mutex;

use super::procedural::{ProceduralBlock, ProceduralParser};

/// Most bodies kept at once.
const CAPACITY: usize = 1024;

/// Parse results by body text. A parse error is cached too: the body is the
/// same text, so it fails the same way.
#[derive(Clone, Debug)]
struct CachedParseError {
    sqlstate: Option<String>,
    message: String,
}

static BLOCKS: Lazy<Mutex<HashMap<String, std::result::Result<Arc<ProceduralBlock>, CachedParseError>>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));

/// Calls served from the cache, and parses done (for tests and measurements).
static HITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static PARSES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The parsed block of a PL/pgSQL body, parsing it only on its first use,
/// preserving structured SQLSTATE errors (such as `54001` nesting depth).
pub fn parsed_block_checked(body: &str) -> crate::Result<Arc<ProceduralBlock>> {
    if let Some(found) = BLOCKS.lock().get(body) {
        HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return match found {
            Ok(b) => Ok(Arc::clone(b)),
            Err(e) => Err(match &e.sqlstate {
                Some(code) => crate::Error::sql_state(code.clone(), e.message.clone()),
                None => crate::Error::sql_parse(e.message.clone()),
            }),
        };
    }
    PARSES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    // Parse outside the lock: a long body must not hold up other sessions.
    let parsed = match ProceduralParser::new(body).parse_block() {
        Ok(block) => Ok(Arc::new(block)),
        // Too deep for this thread: one with a larger stack may read it.
        Err(error) if error.raised_sqlstate() == Some("54001") => return Err(error),
        Err(error) => Err(CachedParseError {
            sqlstate: error.raised_sqlstate().map(str::to_string),
            message: error.to_string(),
        }),
    };
    let mut blocks = BLOCKS.lock();
    if blocks.len() >= CAPACITY {
        blocks.clear();
    }
    blocks.insert(body.to_string(), parsed.clone());
    match parsed {
        Ok(b) => Ok(b),
        Err(e) => Err(match e.sqlstate {
            Some(code) => crate::Error::sql_state(code, e.message),
            None => crate::Error::sql_parse(e.message),
        }),
    }
}

/// The parsed block of a PL/pgSQL body, parsing it only on its first use.
/// The error is the parser's message.
pub fn parsed_block(body: &str) -> std::result::Result<Arc<ProceduralBlock>, String> {
    parsed_block_checked(body).map_err(|e| e.to_string())
}

/// Drop the cached tree of a body (its routine was replaced or dropped).
pub fn forget(body: &str) {
    BLOCKS.lock().remove(body);
}

/// `(hits, parses)` since the process started.
pub fn stats() -> (u64, u64) {
    (
        HITS.load(std::sync::atomic::Ordering::Relaxed),
        PARSES.load(std::sync::atomic::Ordering::Relaxed),
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn a_body_is_parsed_once() {
        let body = "BEGIN RETURN 4242; END; -- routine_cache unit test";
        let (_, p0) = stats();
        let a = parsed_block(body).unwrap();
        let (_, p1) = stats();
        let b = parsed_block(body).unwrap();
        let (_, p2) = stats();
        assert!(Arc::ptr_eq(&a, &b));
        assert!(p1 > p0);
        // Other tests may parse concurrently; this body itself was not parsed again.
        assert!(Arc::ptr_eq(&parsed_block(body).unwrap(), &a));
        let _ = p2;
    }

    #[test]
    fn forget_makes_the_next_call_parse_again() {
        let body = "BEGIN RETURN 4343; END; -- routine_cache forget test";
        let a = parsed_block(body).unwrap();
        forget(body);
        let b = parsed_block(body).unwrap();
        assert!(!Arc::ptr_eq(&a, &b));
    }

    #[test]
    fn a_parse_error_is_kept_as_an_error() {
        let body = "BEGIN IF THEN END; -- routine_cache error test";
        assert!(parsed_block(body).is_err());
        assert!(parsed_block(body).is_err());
    }
}
