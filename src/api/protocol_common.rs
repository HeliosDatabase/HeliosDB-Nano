//! Shared helpers for HTTP wire-compatibility protocols (Pinecone, Hrana, DynamoDB, GraphQL).
//!
//! Enforces strict per-request session and branch isolation so concurrent HTTP
//! requests never leak branch or transaction state across the shared
//! `Arc<EmbeddedDatabase>`.

#![forbid(unsafe_code)]

use axum::http::HeaderMap;
use std::sync::Arc;

use crate::api::models::ApiError;
use crate::api::server::AppState;
use crate::session::{IsolationLevel, SessionId};
use crate::EmbeddedDatabase;

/// RAII guard that destroys the per-request database session on drop.
///
/// Destroying the session automatically rolls back any uncommitted transaction
/// and releases session-scoped branch bindings.
pub struct ProtocolSessionGuard {
    db: Arc<EmbeddedDatabase>,
    session_id: SessionId,
    catalog_role: Option<String>,
}

impl ProtocolSessionGuard {
    /// Underlying database session identifier.
    #[inline]
    pub fn session_id(&self) -> SessionId {
        self.session_id
    }

    /// Resolved catalog role bound to this session, if any.
    #[inline]
    pub fn catalog_role(&self) -> Option<&str> {
        self.catalog_role.as_deref()
    }
}

impl Drop for ProtocolSessionGuard {
    fn drop(&mut self) {
        let _ = self.db.destroy_session(self.session_id);
    }
}

/// Extract an optional branch name from `X-Helios-Branch` (preferred) or `X-HeliosDB-Branch`.
///
/// Rejects empty strings, ASCII control characters, whitespace inside names, or
/// excessively long names with `400 Bad Request`.
pub fn extract_branch_header(headers: &HeaderMap) -> Result<Option<String>, ApiError> {
    let raw = headers
        .get("x-helios-branch")
        .or_else(|| headers.get("x-heliosdb-branch"));
    let Some(header_val) = raw else {
        return Ok(None);
    };
    let s = header_val
        .to_str()
        .map_err(|_| ApiError::bad_request("branch header must be valid UTF-8"))?;
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(ApiError::bad_request("branch header must not be empty"));
    }
    if trimmed.len() > 128
        || trimmed
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || c == '\0')
    {
        return Err(ApiError::bad_request(format!(
            "invalid branch name '{trimmed}'"
        )));
    }
    Ok(Some(trimmed.to_string()))
}

/// Open an isolated per-request session bound to optional `role` and `branch`.
///
/// Never calls `db.switch_branch()` on the shared `EmbeddedDatabase` handle.
pub fn open_protocol_session(
    db: &Arc<EmbeddedDatabase>,
    role: Option<&str>,
    branch: Option<&str>,
    surface_kind: &'static str,
) -> Result<ProtocolSessionGuard, ApiError> {
    let branch_name = branch.unwrap_or("main");
    if branch_name != "main" && !db.storage.active_branch_exists(branch_name) {
        return Err(ApiError::not_found(format!(
            "branch '{branch_name}' does not exist or is not active"
        )));
    }

    let catalog_role = match role {
        Some("service_role") | None => None,
        Some(candidate) => {
            let snap = crate::privileges::catalog::snapshot(&db.storage).map_err(ApiError::from)?;
            snap.role(candidate).map(|_| candidate.to_string())
        }
    };

    let sid = if let Some(ref r) = catalog_role {
        let created = db
            .create_session(r, IsolationLevel::ReadCommitted)
            .map_err(ApiError::from)?;
        db.set_session_login_user(created, Some(r.clone()))
            .map_err(ApiError::from)?;
        created
    } else {
        db.create_session(role.unwrap_or("heliosdb"), IsolationLevel::ReadCommitted)
            .map_err(ApiError::from)?
    };

    let guard = ProtocolSessionGuard {
        db: Arc::clone(db),
        session_id: sid,
        catalog_role,
    };

    let _ = db.set_session_surface_override(sid, "http", surface_kind);
    let _ = db.set_session_database_name(sid, "heliosdb");

    if branch_name != "main" {
        let lock = db
            .session_manager
            .get_session(sid)
            .map_err(ApiError::from)?;
        let scoped = Arc::clone(&lock.read().scoped);
        db.storage
            .bind_session_branch(&scoped, branch_name)
            .map_err(ApiError::from)?;
    }

    Ok(guard)
}

/// Safely double-quote a SQL identifier, escaping embedded double quotes.
pub fn quote_sql_ident(ident: &str) -> Result<String, ApiError> {
    if ident.is_empty() || ident.contains('\0') {
        return Err(ApiError::bad_request("SQL identifier must be non-empty and contain no NUL bytes"));
    }
    let escaped = ident.replace('"', "\"\"");
    Ok(format!("\"{escaped}\""))
}

/// Build a deterministic, SQL-safe lowercase identifier from `prefix` and `name`.
///
/// When `name` contains characters outside `[a-z0-9_]` (or uppercase letters),
/// appends a short FNV-1a 64-bit hex suffix so distinct names (e.g. `a-b` and `a_b`)
/// never collide.
pub fn sanitize_table_ident(prefix: &str, name: &str) -> String {
    let mut cleaned = String::with_capacity(prefix.len() + 1 + name.len() + 9);
    cleaned.push_str(prefix);
    cleaned.push('_');
    let mut needs_hash = false;
    for ch in name.chars() {
        if ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_' {
            cleaned.push(ch);
        } else {
            needs_hash = true;
            if ch.is_ascii_uppercase() {
                cleaned.push(ch.to_ascii_lowercase());
            } else {
                cleaned.push('_');
            }
        }
    }
    // Truncate long base before optional hash so identifiers stay <= 63 bytes.
    let max_base = if needs_hash { 54 } else { 63 };
    if cleaned.len() > max_base {
        cleaned.truncate(max_base);
        needs_hash = true;
    }
    if needs_hash {
        let hash = fnv1a_64(name.as_bytes());
        cleaned.push('_');
        cleaned.push_str(&format!("{:08x}", hash & 0xffff_ffff));
    }
    cleaned
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Extract caller catalog role from request task-local account or Bearer JWT role claim.
pub fn extract_caller_role(headers: &HeaderMap, state: &AppState) -> Result<Option<String>, ApiError> {
    if let Some(account) = crate::privileges::request::account() {
        return Ok(Some(account.to_string()));
    }
    let bearer_tok = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer ").or_else(|| s.strip_prefix("bearer ")));
    if let Some(token) = bearer_tok {
        if let Some(bridge) = &state.auth_bridge {
            let claim = bridge
                .decode_role_claim(token)
                .map_err(|e| ApiError::unauthorized(e.to_string()))?;
            return Ok(claim);
        }
    }
    Ok(None)
}

/// Extract BaaS JWT `user_id` (`sub`) and whether a `service_role` API key bypassed RLS.
pub fn extract_baas_user_id(headers: &HeaderMap, state: &AppState) -> (Option<String>, bool) {
    let Some(bridge) = state.auth_bridge.as_ref() else {
        return (None, false);
    };

    if let Some(key) = headers
        .get("apikey")
        .or_else(|| headers.get("x-api-key"))
        .and_then(|v| v.to_str().ok())
    {
        if let Ok(user) = bridge.get_user(key) {
            if user.role == "service_role" {
                return (None, true);
            }
        }
    }

    let user_id = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer ").or_else(|| s.strip_prefix("bearer ")))
        .and_then(|token| bridge.get_user(token).ok())
        .map(|u| u.id);
    (user_id, false)
}

/// Run a synchronous closure on a `ProtocolSessionGuard` with its catalog role pinned.
pub fn run_as_role<T>(role: Option<&str>, f: impl FnOnce() -> T) -> T {
    if let Some(r) = role {
        let _guard = crate::privileges::request::pin_account(r);
        f()
    } else {
        f()
    }
}

/// Escape a single SQL string literal value (prefer `$1..$N` parameters whenever possible).
pub fn quote_sql_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
