#![forbid(unsafe_code)]
//! Shared zero-panic utilities for OADS Wave 1–3 storage-backed providers.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use super::core::error::OadsError;
use crate::api::models::data::value_to_json;
use crate::session::IsolationLevel;
use crate::storage::StorageEngine;
use crate::{EmbeddedDatabase, Tuple};

/// Return `"sha256:<64-lowercase-hex>"` for `bytes`.
#[must_use]
pub fn oci_digest(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    format!("sha256:{}", hex::encode(h.finalize()))
}

/// Pure-Rust RFC 2104 HMAC-SHA256 returning lowercase hex (no extra crate dependency).
#[must_use]
pub fn hmac_sha256_hex(key: &[u8], message: &[u8]) -> String {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let mut hk = Sha256::new();
        hk.update(key);
        let d = hk.finalize();
        for (dst, src) in key_block.iter_mut().zip(d.iter()) {
            *dst = *src;
        }
    } else {
        for (dst, src) in key_block.iter_mut().zip(key.iter()) {
            *dst = *src;
        }
    }
    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for ((ip, op), kb) in ipad.iter_mut().zip(opad.iter_mut()).zip(key_block.iter()) {
        *ip ^= *kb;
        *op ^= *kb;
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(message);
    let inner_digest = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_digest);
    hex::encode(outer.finalize())
}

/// Constant-time HMAC-SHA256 hex verification.
#[must_use]
pub fn verify_hmac_sha256_hex(key: &[u8], message: &[u8], sig_hex: &str) -> bool {
    let expected = hmac_sha256_hex(key, message);
    expected
        .as_bytes()
        .ct_eq(sig_hex.trim().to_ascii_lowercase().as_bytes())
        .unwrap_u8()
        == 1
}

/// Current Unix epoch in milliseconds.
#[must_use]
pub fn current_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Current Unix epoch in seconds.
#[must_use]
pub fn current_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Current approximate database SCN (`current_transaction_id - 1`).
#[must_use]
pub fn current_scn(db: &EmbeddedDatabase) -> u64 {
    db.storage.snapshot_manager().current_transaction_id().saturating_sub(1)
}

/// Validate a SQL identifier or logical OADS object name (`[A-Za-z0-9_.-]`).
#[must_use]
pub fn is_safe_ident(raw: &str) -> bool {
    let s = raw.trim();
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

/// Persist a JSON-serializable record under `key` in RocksDB raw KV.
pub fn kv_put_json<T: Serialize>(storage: &StorageEngine, key: &str, value: &T) -> Result<(), OadsError> {
    let bytes = serde_json::to_vec(value).map_err(|e| OadsError::Internal(format!("serialize {key}: {e}")))?;
    storage
        .put_raw_kv(key.as_bytes(), &bytes)
        .map_err(|e| OadsError::Internal(format!("put {key}: {e}")))
}

/// Load a single JSON record from RocksDB raw KV.
pub fn kv_get_json<T: DeserializeOwned>(storage: &StorageEngine, key: &str) -> Result<Option<T>, OadsError> {
    let raw = storage
        .get_raw_kv(key.as_bytes())
        .map_err(|e| OadsError::Internal(format!("get {key}: {e}")))?;
    match raw {
        Some(bytes) => {
            let val = serde_json::from_slice(&bytes).map_err(|e| OadsError::Internal(format!("decode {key}: {e}")))?;
            Ok(Some(val))
        }
        None => Ok(None),
    }
}

/// Load all valid JSON records under `prefix` from RocksDB raw KV.
pub fn kv_load_prefix_json<T: DeserializeOwned>(
    storage: &StorageEngine,
    prefix: &str,
) -> Result<Vec<(String, T)>, OadsError> {
    let entries = storage
        .scan_prefix_raw_kv(prefix.as_bytes())
        .map_err(|e| OadsError::Internal(format!("scan {prefix}: {e}")))?;
    let mut out = Vec::with_capacity(entries.len());
    for (k, v) in entries {
        if let (Ok(key), Ok(val)) = (String::from_utf8(k), serde_json::from_slice::<T>(&v)) {
            out.push((key, val));
        }
    }
    Ok(out)
}

/// Delete a key from RocksDB raw KV.
pub fn kv_delete(storage: &StorageEngine, key: &str) -> Result<(), OadsError> {
    storage
        .delete_raw_kv(key.as_bytes())
        .map_err(|e| OadsError::Internal(format!("delete {key}: {e}")))
}

/// Convert query tuples into JSON arrays (row-major).
#[must_use]
pub fn json_rows_from_tuples(rows: &[Tuple]) -> Vec<Vec<serde_json::Value>> {
    rows.iter()
        .map(|t| t.values.iter().map(value_to_json).collect())
        .collect()
}

/// Execute a read-only SQL query against `branch` in an isolated session.
pub fn query_on_branch(
    db: &EmbeddedDatabase,
    branch: &str,
    sql: &str,
    read_only: bool,
) -> Result<(Vec<String>, Vec<Tuple>), crate::Error> {
    let role = match crate::privileges::access::current_principal(&db.storage) {
        crate::privileges::Principal::Role { name, operator: false } => Some(name),
        _ => None,
    };
    let sid = if let Some(ref r) = role {
        let s = db.create_session(r, IsolationLevel::ReadCommitted)?;
        let _ = db.set_session_login_user(s, Some(r.to_string()));
        s
    } else {
        db.create_session("heliosdb", IsolationLevel::ReadCommitted)?
    };
    let res = (|| {
        if let Ok(lock) = db.session_manager.get_session(sid) {
            let scoped = Arc::clone(&lock.read().scoped);
            if branch != "main" {
                db.storage.bind_session_branch(&scoped, branch)?;
            }
            if read_only {
                scoped.set_guc("default_transaction_read_only", crate::sql::SettingValue::Boolean(true));
            }
        }
        let (rows, cols) = db.query_with_columns_for_session(sid, sql)?;
        Ok((cols, rows))
    })();
    let _ = db.destroy_session(sid);
    res
}

/// Execute a DML/DDL SQL statement against `branch` in an isolated session.
pub fn execute_on_branch(db: &EmbeddedDatabase, branch: &str, sql: &str) -> Result<u64, crate::Error> {
    let role = match crate::privileges::access::current_principal(&db.storage) {
        crate::privileges::Principal::Role { name, operator: false } => Some(name),
        _ => None,
    };
    let sid = if let Some(ref r) = role {
        let s = db.create_session(r, IsolationLevel::ReadCommitted)?;
        let _ = db.set_session_login_user(s, Some(r.to_string()));
        s
    } else {
        db.create_session("heliosdb", IsolationLevel::ReadCommitted)?
    };
    let res = (|| {
        if branch != "main" {
            if let Ok(lock) = db.session_manager.get_session(sid) {
                let scoped = Arc::clone(&lock.read().scoped);
                db.storage.bind_session_branch(&scoped, branch)?;
            }
        }
        db.execute_for_session(sid, sql)
    })();
    let _ = db.destroy_session(sid);
    res
}

/// Ensure `sql` does not reference hidden/private tables, views, or routines on `branch`.
pub fn ensure_sql_no_private_tables(
    db: &EmbeddedDatabase,
    branch: &str,
    sql: &str,
    read_only_only: bool,
) -> Result<(), OadsError> {
    db.with_request_branch_scope(branch, || {
        crate::api::internal_tables::check_sql_reads_no_private_tables(db, sql, read_only_only)
    })
    .map_err(|e| OadsError::PermissionDenied(e.to_string()))
}

/// Ensure `table` is neither a hidden internal table nor a view reading private tables on `branch`.
pub fn ensure_relation_not_private(db: &EmbeddedDatabase, branch: &str, table: &str) -> Result<(), OadsError> {
    let hidden = db
        .with_request_branch_scope(branch, || {
            Ok(crate::api::internal_tables::is_hidden_table(table)
                || crate::api::internal_tables::view_reads_private_table(db, table)
                || table.starts_with("_helios_mcp_"))
        })
        .map_err(|e| OadsError::PermissionDenied(e.to_string()))?;
    if hidden {
        return Err(OadsError::PermissionDenied(format!(
            "access to internal or private relation '{table}' is denied"
        )));
    }
    Ok(())
}

/// Return true if `sql` starts with a read-only keyword (`SELECT`, `WITH`, `SHOW`, `EXPLAIN`).
#[must_use]
pub fn is_read_only_sql(sql: &str) -> bool {
    let t = sql.trim_start();
    crate::starts_with_icase(t, "SELECT")
        || crate::starts_with_icase(t, "WITH")
        || crate::starts_with_icase(t, "SHOW")
        || crate::starts_with_icase(t, "EXPLAIN")
}

/// Return lowercase ASCII tokens (alphanumeric runs) from `text`.
#[must_use]
pub fn tokenize_ascii(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            cur.push(ch.to_ascii_lowercase());
        } else if !cur.is_empty() {
            out.push(std::mem::take(&mut cur));
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// Compute cosine similarity between two float slices; returns `None` on empty or mismatched lengths.
#[must_use]
pub fn cosine_similarity(a: &[f64], b: &[f64]) -> Option<f64> {
    if a.is_empty() || a.len() != b.len() {
        return None;
    }
    let mut dot = 0.0f64;
    let mut na = 0.0f64;
    let mut nb = 0.0f64;
    for (&x, &y) in a.iter().zip(b.iter()) {
        if !x.is_finite() || !y.is_finite() {
            return None;
        }
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    let denom = na.sqrt() * nb.sqrt();
    if denom == 0.0 || !denom.is_finite() {
        Some(0.0)
    } else {
        Some((dot / denom).clamp(-1.0, 1.0))
    }
}

/// Check if `table` matches an allowlist/protected list supporting `"*"` wildcard.
#[must_use]
pub fn table_matches(patterns: &[String], table: &str) -> bool {
    patterns.iter().any(|p| p == "*" || p.eq_ignore_ascii_case(table))
}
