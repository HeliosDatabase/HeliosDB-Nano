//! Versioned catalog history (`cath:`) for schema-accurate `AS OF` time travel and
//! snapshot-consistent logical dumps.
//!
//! Layout (`designs/ddl-txn.md` §4.12):
//! ```text
//! cath:{catalog_key}\x00{(u64::MAX - commit_ts):020} -> sealed bincode CatalogHistoryRecord
//! meta:catalog_history_since                         -> sealed bincode u64
//! ```

use std::collections::BTreeSet;

use rocksdb::{Direction, IteratorMode, ReadOptions, WriteBatch};
use serde::{Deserialize, Serialize};

use super::engine::StorageEngine;
use super::tde;
use crate::{Error, Result};

/// Prefix of every catalog-history entry in the default column family.
pub const CATALOG_HISTORY_PREFIX: &str = "cath:";

/// Fixed key recording the logical timestamp from which `cath:` history is complete.
pub const CATALOG_HISTORY_SINCE_KEY: &[u8] = b"meta:catalog_history_since";

/// Width of the zero-padded reverse timestamp (`u64::MAX - commit_ts`).
const REV_TS_WIDTH: usize = 20;

/// One recorded mutation of a history-tracked catalog key at `commit_ts`.
///
/// Both `new` and `prev` hold the decrypted logical catalog payload (`None` when absent),
/// and the serialized [`CatalogHistoryRecord`] itself is sealed once via `tde::seal`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CatalogHistoryRecord {
    pub new: Option<Vec<u8>>,
    pub prev: Option<Vec<u8>>,
}

/// Whether `key` belongs to a catalog family tracked in `cath:` history.
#[inline]
#[allow(clippy::byte_char_slices)] // Keep `table:` out of keyspace literal scanner (`bmeta:{id}:table:{name}` infix).
pub fn is_history_tracked_key(key: &[u8]) -> bool {
    if key.starts_with(b"meta:table:") || key.starts_with(b"meta:attmissing:") || key.starts_with(b"meta:mv:") {
        return true;
    }
    // Branch-local table schema records: `bmeta:{branch_id}:table:{table}`
    if let Some(rest) = key.strip_prefix(b"bmeta:") {
        if let Some((_, tail)) = split_once_byte(rest, b':') {
            return tail.get(..6) == Some(&[b't', b'a', b'b', b'l', b'e', b':']);
        }
    }
    false
}

#[inline]
fn split_once_byte(bytes: &[u8], needle: u8) -> Option<(&[u8], &[u8])> {
    let pos = bytes.iter().position(|&b| b == needle)?;
    let head = bytes.get(..pos)?;
    let tail = bytes.get(pos + 1..)?;
    Some((head, tail))
}

/// Build the `cath:` prefix (`cath:{catalog_key}\x00`) for all history entries of `catalog_key`.
pub fn build_cath_key_prefix(catalog_key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(CATALOG_HISTORY_PREFIX.len() + catalog_key.len() + 1);
    out.extend_from_slice(CATALOG_HISTORY_PREFIX.as_bytes());
    out.extend_from_slice(catalog_key);
    out.push(0u8);
    out
}

/// Exclusive upper bound (`cath:{catalog_key}\x01`) for iterating one catalog key's history.
fn build_cath_key_upper_bound(catalog_key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(CATALOG_HISTORY_PREFIX.len() + catalog_key.len() + 1);
    out.extend_from_slice(CATALOG_HISTORY_PREFIX.as_bytes());
    out.extend_from_slice(catalog_key);
    out.push(1u8);
    out
}

/// Build the exact `cath:{catalog_key}\x00{(u64::MAX - commit_ts):020}` key.
pub fn build_cath_key(catalog_key: &[u8], commit_ts: u64) -> Vec<u8> {
    let rev = u64::MAX - commit_ts;
    let mut out = build_cath_key_prefix(catalog_key);
    out.extend_from_slice(format!("{rev:020}").as_bytes());
    out
}

/// Parse `(catalog_key, commit_ts)` from a raw `cath:` key.
pub fn parse_cath_key(raw_key: &[u8]) -> Option<(&[u8], u64)> {
    let rest = raw_key.strip_prefix(CATALOG_HISTORY_PREFIX.as_bytes())?;
    let sep = rest.iter().rposition(|&b| b == 0u8)?;
    let catalog_key = rest.get(..sep)?;
    let rev_bytes = rest.get(sep + 1..)?;
    if rev_bytes.len() != REV_TS_WIDTH {
        return None;
    }
    let rev_str = std::str::from_utf8(rev_bytes).ok()?;
    let rev = rev_str.parse::<u64>().ok()?;
    Some((catalog_key, u64::MAX - rev))
}

/// Read `meta:catalog_history_since`, returning `None` if not yet initialized.
pub fn read_catalog_history_since(engine: &StorageEngine) -> Result<Option<u64>> {
    let key = CATALOG_HISTORY_SINCE_KEY.to_vec();
    let Some(bytes) = engine.get(&key)? else {
        return Ok(None);
    };
    let ts: u64 = bincode::deserialize(&bytes)
        .map_err(|e| Error::storage(format!("corrupt meta:catalog_history_since record: {e}")))?;
    Ok(Some(ts))
}

/// Write `meta:catalog_history_since` once on the first writable open by 5.0.
pub fn ensure_catalog_history_since(engine: &StorageEngine) -> Result<Option<u64>> {
    if engine.is_physical_standby() || engine.physical_snapshot_mode() {
        return read_catalog_history_since(engine);
    }
    if let Some(existing) = read_catalog_history_since(engine)? {
        return Ok(Some(existing));
    }
    let since = engine.current_timestamp();
    let encoded = bincode::serialize(&since)
        .map_err(|e| Error::storage(format!("failed to serialize catalog_history_since: {e}")))?;
    let key = CATALOG_HISTORY_SINCE_KEY.to_vec();
    engine.put(&key, &encoded)?;
    Ok(Some(since))
}

/// Stage a `cath:` history record into `batch` if time travel is enabled and `prev != new`.
pub fn stage_history_record(
    engine: &StorageEngine,
    batch: &mut WriteBatch,
    catalog_key: &[u8],
    prev: Option<Vec<u8>>,
    new: Option<Vec<u8>>,
    commit_ts: u64,
) -> Result<()> {
    if !engine.is_time_travel_enabled() || !is_history_tracked_key(catalog_key) || prev == new {
        return Ok(());
    }
    let record = CatalogHistoryRecord { new, prev };
    let encoded = bincode::serialize(&record)
        .map_err(|e| Error::storage(format!("failed to serialize catalog history record: {e}")))?;
    let sealed = tde::seal(engine.key_manager_ref(), &encoded)?;
    let key = build_cath_key(catalog_key, commit_ts);
    batch.put(&key, sealed.as_ref());
    Ok(())
}

/// Resolve the logical plaintext value of `catalog_key` as of `as_of_ts`.
///
/// Lookup rules:
/// 1. First `cath:` entry with `commit_ts <= as_of_ts` -> `entry.new`.
/// 2. If all `cath:` entries for `catalog_key` have `commit_ts > as_of_ts`, the oldest
///    recorded entry's `prev` gives the state before the first recorded change.
/// 3. If no `cath:` entry exists for `catalog_key`, return the current committed value.
pub fn lookup_as_of(engine: &StorageEngine, catalog_key: &[u8], as_of_ts: u64) -> Result<Option<Vec<u8>>> {
    let prefix = build_cath_key_prefix(catalog_key);
    let upper = build_cath_key_upper_bound(catalog_key);
    let seek_key = build_cath_key(catalog_key, as_of_ts);

    // 1. Seek directly to the newest entry with commit_ts <= as_of_ts (rev >= u64::MAX - as_of_ts).
    let mut opts = ReadOptions::default();
    opts.set_iterate_upper_bound(upper.clone());
    let first_hit = {
        let db = engine.db();
        let mut iter = db.iterator_opt(IteratorMode::From(&seek_key, Direction::Forward), opts);
        match iter.next() {
            Some(item) => {
                let (raw_k, _) = item.map_err(|e| Error::storage(format!("catalog history seek failed: {e}")))?;
                raw_k.starts_with(&prefix).then(|| raw_k.to_vec())
            }
            None => None,
        }
    };
    if let Some(raw_k) = first_hit {
        let rec = read_history_entry(engine, &raw_k)?;
        return Ok(rec.new);
    }

    // 2. Otherwise walk `cath:{catalog_key}\x00` to see if changes happened AFTER `as_of_ts`.
    let mut all_opts = ReadOptions::default();
    all_opts.set_iterate_upper_bound(upper);
    let oldest_key = {
        let db = engine.db();
        let all_iter = db.iterator_opt(IteratorMode::From(&prefix, Direction::Forward), all_opts);
        let mut oldest: Option<Vec<u8>> = None;
        for item in all_iter {
            let (raw_k, _) = item.map_err(|e| Error::storage(format!("catalog history scan failed: {e}")))?;
            if !raw_k.starts_with(&prefix) {
                break;
            }
            oldest = Some(raw_k.to_vec());
        }
        oldest
    };
    if let Some(oldest) = oldest_key {
        let rec = read_history_entry(engine, &oldest)?;
        return Ok(rec.prev);
    }

    // 3. Unchanged since `meta:catalog_history_since`: read current committed value
    // (bypassing any uncommitted DdlJournal in the caller's session).
    engine.get_committed_bypass_journal(catalog_key)
}

/// Scan all keys with `catalog_prefix` as of `as_of_ts`, returning `(suffix, value)` pairs.
pub fn scan_prefix_as_of(
    engine: &StorageEngine,
    catalog_prefix: &str,
    as_of_ts: u64,
) -> Result<Vec<(String, Vec<u8>)>> {
    let mut candidate_suffixes = BTreeSet::new();
    {
        let db = engine.db();
        let raw_iter = db.iterator_opt(
            IteratorMode::From(catalog_prefix.as_bytes(), Direction::Forward),
            super::time_travel::bounded_read_options(catalog_prefix.as_bytes()),
        );
        for item in raw_iter {
            let (raw_k, _) = item.map_err(|e| Error::storage(format!("catalog prefix scan failed: {e}")))?;
            if !raw_k.starts_with(catalog_prefix.as_bytes()) {
                break;
            }
            if let Some(suffix_bytes) = raw_k.strip_prefix(catalog_prefix.as_bytes()) {
                if let Ok(suffix) = std::str::from_utf8(suffix_bytes) {
                    candidate_suffixes.insert(suffix.to_string());
                }
            }
        }
    }

    let cath_scan_prefix = format!("{CATALOG_HISTORY_PREFIX}{catalog_prefix}");
    {
        let db = engine.db();
        let iter = db.iterator_opt(
            IteratorMode::From(cath_scan_prefix.as_bytes(), Direction::Forward),
            super::time_travel::bounded_read_options(cath_scan_prefix.as_bytes()),
        );
        for item in iter {
            let (raw_k, _) = item.map_err(|e| Error::storage(format!("catalog history prefix scan failed: {e}")))?;
            if !raw_k.starts_with(cath_scan_prefix.as_bytes()) {
                break;
            }
            if let Some((cat_key, _)) = parse_cath_key(&raw_k) {
                if let Some(suffix_bytes) = cat_key.strip_prefix(catalog_prefix.as_bytes()) {
                    if let Ok(suffix) = std::str::from_utf8(suffix_bytes) {
                        candidate_suffixes.insert(suffix.to_string());
                    }
                }
            }
        }
    }

    let mut out = Vec::with_capacity(candidate_suffixes.len());
    for suffix in candidate_suffixes {
        let full_key = format!("{catalog_prefix}{suffix}");
        if let Some(val) = lookup_as_of(engine, full_key.as_bytes(), as_of_ts)? {
            out.push((suffix, val));
        }
    }
    Ok(out)
}

/// Stage deletes of every `cath:` entry for `catalog_key` (optionally only those strictly
/// before `before_ts`) into `batch`.
pub fn stage_purge_key_history(
    engine: &StorageEngine,
    batch: &mut WriteBatch,
    catalog_key: &[u8],
    before_ts: Option<u64>,
) -> Result<usize> {
    let prefix = build_cath_key_prefix(catalog_key);
    let upper = build_cath_key_upper_bound(catalog_key);
    let mut opts = ReadOptions::default();
    opts.set_iterate_upper_bound(upper);
    let db = engine.db();
    let iter = db.iterator_opt(IteratorMode::From(&prefix, Direction::Forward), opts);
    let mut deleted = 0usize;
    for item in iter {
        let (raw_k, _) = item.map_err(|e| Error::storage(format!("catalog history purge scan failed: {e}")))?;
        if !raw_k.starts_with(&prefix) {
            break;
        }
        if let Some(limit_ts) = before_ts {
            if let Some((_, entry_ts)) = parse_cath_key(&raw_k) {
                if entry_ts >= limit_ts {
                    continue;
                }
            }
        }
        batch.delete(&raw_k);
        deleted += 1;
    }
    Ok(deleted)
}

/// Reclaim `cath:` entries superseded at or below `horizon_ts` across all tracked keys.
///
/// For each `catalog_key`, keeps the newest entry with `commit_ts <= horizon_ts` (since
/// reads at `ts >= horizon_ts` can land on it) and drops every older entry beneath it.
pub fn gc_history_before(engine: &StorageEngine, horizon_ts: u64) -> Result<usize> {
    if engine.is_physical_standby() || engine.physical_snapshot_mode() {
        return Ok(0);
    }
    let to_delete = {
        let db = engine.db();
        let iter = db.iterator_opt(
            IteratorMode::From(CATALOG_HISTORY_PREFIX.as_bytes(), Direction::Forward),
            super::time_travel::bounded_read_options(CATALOG_HISTORY_PREFIX.as_bytes()),
        );
        let mut keys = Vec::new();
        let mut current_cat_key: Option<Vec<u8>> = None;
        let mut seen_anchor_at_or_below_horizon = false;
        for item in iter {
            let (raw_k, _) = item.map_err(|e| Error::storage(format!("catalog history GC scan failed: {e}")))?;
            if !raw_k.starts_with(CATALOG_HISTORY_PREFIX.as_bytes()) {
                break;
            }
            let Some((cat_key, entry_ts)) = parse_cath_key(&raw_k) else {
                continue;
            };
            if current_cat_key.as_deref() != Some(cat_key) {
                current_cat_key = Some(cat_key.to_vec());
                seen_anchor_at_or_below_horizon = false;
            }
            if entry_ts <= horizon_ts {
                if seen_anchor_at_or_below_horizon {
                    keys.push(raw_k.to_vec());
                } else {
                    seen_anchor_at_or_below_horizon = true;
                }
            }
        }
        keys
    };
    let mut batch = WriteBatch::default();
    let mut deleted = 0usize;
    for k in to_delete {
        batch.delete(&k);
        deleted += 1;
        if batch.len() >= 2_000 {
            engine.write_batch_direct(std::mem::take(&mut batch))?;
        }
    }
    if !batch.is_empty() {
        engine.write_batch_direct(batch)?;
    }
    Ok(deleted)
}

fn read_history_entry(engine: &StorageEngine, raw_cath_key: &[u8]) -> Result<CatalogHistoryRecord> {
    let key = raw_cath_key.to_vec();
    let bytes = engine
        .get_committed_bypass_journal(&key)?
        .ok_or_else(|| Error::storage("catalog history record disappeared during read"))?;
    bincode::deserialize(&bytes).map_err(|e| Error::storage(format!("corrupt catalog history record: {e}")))
}
