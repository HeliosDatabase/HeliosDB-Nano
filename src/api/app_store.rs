//! SQL-backed application storage (`hdb_app` schema) for REST document, RAG,
//! and agent-memory endpoints as well as embedded/REPL convenience methods.
//!
//! Every operation executes parameterized SQL through a role-bound database
//! session so catalog `GRANT`s, `current_user`, row-level security policies,
//! and `audit::sink` apply identically to SQL wire connections.

use chrono::Utc;
use serde_json::{json, Value as JsonValue};
use std::collections::HashMap;
use std::sync::Arc;

use crate::api::caller::{Caller, RowScope};
use crate::api::models::ApiError;
use crate::api::server::AppState;
use crate::search::bm25::Bm25Index;
use crate::search::reranker::{rrf_fuse, RrfParams};
use crate::session::{IsolationLevel, SessionId};
use crate::types::{AgentMessage, AgentSession, DocumentData, DocumentMetadata};
use crate::{EmbeddedDatabase, Error, Result, Tuple, Value};

/// Stored chunk record from `hdb_app.document_chunks`.
#[derive(Debug, Clone)]
pub struct StoredChunk {
    pub chunk_id: String,
    pub doc_id: String,
    pub index: usize,
    pub start_offset: usize,
    pub end_offset: usize,
    pub content: String,
    pub embedding: Option<Vec<f32>>,
    pub metadata: Option<HashMap<String, JsonValue>>,
}

/// Stored document record with optional chunks.
#[derive(Debug, Clone)]
pub struct StoredDocument {
    pub id: String,
    pub collection: String,
    pub owner: String,
    pub content: String,
    pub metadata: HashMap<String, JsonValue>,
    pub created_at: String,
    pub updated_at: String,
}

/// Stored session record from `hdb_app.agent_sessions`.
#[derive(Debug, Clone)]
pub struct StoredSession {
    pub session_id: String,
    pub owner: String,
    pub token_limit: Option<usize>,
    pub summarization: Option<String>,
    pub summary: Option<String>,
    pub metadata: HashMap<String, JsonValue>,
    pub created_at: String,
    pub updated_at: String,
    pub message_count: usize,
    pub token_count: usize,
}

/// Ensure schema `hdb_app` and its four application tables exist on `main`.
pub fn ensure_app_schema(db: &EmbeddedDatabase) -> Result<()> {
    let cat = db.storage.catalog();
    if cat.table_exists("hdb_app.documents").unwrap_or(false)
        && cat.table_exists("hdb_app.document_chunks").unwrap_or(false)
        && cat.table_exists("hdb_app.agent_sessions").unwrap_or(false)
        && cat.table_exists("hdb_app.agent_messages").unwrap_or(false)
    {
        return Ok(());
    }
    if crate::standby_posture::in_recovery(Some(&db.storage)) || !db.storage.write_gate().is_open() {
        return Err(Error::sql_state(
            "25006",
            "cannot initialize hdb_app schema on a read-only database",
        ));
    }
    db.with_request_branch_scope("main", || {
        let _super_guard = crate::privileges::request::pin_account("postgres");
        let _rows = crate::privileges::request::with_own_rights();
        db.execute("CREATE SCHEMA IF NOT EXISTS hdb_app")?;
        db.execute(
            "CREATE TABLE IF NOT EXISTS hdb_app.documents (\
                id TEXT PRIMARY KEY, \
                collection TEXT NOT NULL, \
                owner TEXT NOT NULL, \
                content TEXT NOT NULL, \
                metadata TEXT, \
                created_at TEXT NOT NULL, \
                updated_at TEXT NOT NULL\
            )",
        )?;
        db.execute(
            "CREATE TABLE IF NOT EXISTS hdb_app.document_chunks (\
                chunk_id TEXT PRIMARY KEY, \
                doc_id TEXT NOT NULL, \
                collection TEXT NOT NULL, \
                owner TEXT NOT NULL, \
                chunk_index INT NOT NULL, \
                start_offset INT NOT NULL, \
                end_offset INT NOT NULL, \
                content TEXT NOT NULL, \
                embedding TEXT, \
                metadata TEXT\
            )",
        )?;
        db.execute(
            "CREATE TABLE IF NOT EXISTS hdb_app.agent_sessions (\
                session_id TEXT PRIMARY KEY, \
                owner TEXT NOT NULL, \
                token_limit INT, \
                summarization TEXT, \
                summary TEXT, \
                metadata TEXT, \
                created_at TEXT NOT NULL, \
                updated_at TEXT NOT NULL\
            )",
        )?;
        db.execute(
            "CREATE TABLE IF NOT EXISTS hdb_app.agent_messages (\
                msg_id TEXT PRIMARY KEY, \
                session_id TEXT NOT NULL, \
                owner TEXT NOT NULL, \
                msg_index INT NOT NULL, \
                role TEXT NOT NULL, \
                content TEXT NOT NULL, \
                name TEXT, \
                function_call TEXT, \
                tool_calls TEXT, \
                embedding TEXT, \
                metadata TEXT, \
                created_at TEXT NOT NULL\
            )",
        )?;
        Ok(())
    })
}

fn record_http_audit(session: u64, role: Option<&str>, sql: &str, outcome: &str, rows: u64) {
    if crate::audit::sink::active().is_none() {
        return;
    }
    let ctx = crate::audit::sink::Context {
        session,
        role: role.unwrap_or("heliosdb").to_string(),
        client: "http".to_string(),
        database: "heliosdb".to_string(),
        branch: "main".to_string(),
    };
    let _ = crate::audit::sink::record_statement(&ctx, sql, outcome, rows);
}

/// Whose rows of `hdb_app` a session reaches, on top of what the grants and
/// policies of its role allow.
#[derive(Debug, Clone, PartialEq, Eq)]
enum OwnRows {
    /// Every row: an account of the server, a service key, the embedded API.
    All,
    /// The rows of this app user.
    Of(String),
    /// None: a token that names no user.
    Nobody,
}

/// Role-scoped database session for `hdb_app.*` SQL queries and DML.
pub struct AppSession<'a> {
    pub db: &'a EmbeddedDatabase,
    sid: SessionId,
    catalog_role: Option<String>,
    server_rights: bool,
    ai_role: Option<String>,
    owner: String,
    own_rows: OwnRows,
    audit_http: bool,
}

impl Drop for AppSession<'_> {
    fn drop(&mut self) {
        let _ = self.db.destroy_session(self.sid);
    }
}

impl<'a> AppSession<'a> {
    /// Open an `AppSession` for HTTP handlers. An app user reaches the rows
    /// they own, and owns the rows they create.
    pub fn open_http(state: &'a AppState, caller: &Caller) -> std::result::Result<Self, ApiError> {
        let enforce = state
            .auth_bridge
            .as_ref()
            .is_some_and(|bridge| bridge.enforces_token_roles());
        let listener_account = crate::privileges::request::account();
        let use_server_rights = matches!(caller, Caller::User { .. })
            && (enforce
                || match listener_account.as_deref() {
                    None => true,
                    Some(acc) => {
                        crate::storage::is_reserved_role_name(acc)
                            || crate::privileges::catalog::snapshot(&state.db.storage)
                                .map_err(ApiError::from)?
                                .role(acc)
                                .is_none_or(|r| r.rolsuper)
                    }
                });
        let mut session = if use_server_rights {
            let mut s = Self::open_internal(&state.db, Some("postgres"), true).map_err(ApiError::from)?;
            s.server_rights = true;
            s.ai_role = match caller.sql_role().as_deref() {
                Some("service_role") | None => None,
                Some(candidate) => crate::privileges::catalog::snapshot(&state.db.storage)
                    .map_err(ApiError::from)?
                    .role(candidate)
                    .map(|_| candidate.to_string()),
            };
            s
        } else {
            let role = caller.sql_role();
            Self::open_internal(&state.db, role.as_deref(), true).map_err(ApiError::from)?
        };
        match caller.row_scope() {
            RowScope::All => {}
            RowScope::Owner(user) => {
                session.owner = user.to_string();
                session.own_rows = OwnRows::Of(user.to_string());
            }
            RowScope::Nobody => session.own_rows = OwnRows::Nobody,
        }
        Ok(session)
    }

    /// Open an `AppSession` for embedded/REPL callers (uses active request/session role if any).
    pub fn open_embedded(db: &'a EmbeddedDatabase) -> Result<Self> {
        let role = crate::privileges::request::account()
            .map(|a| a.to_string())
            .or_else(|| {
                let current = crate::privileges::access::current_user_name();
                (!current.is_empty()).then_some(current)
            });
        Self::open_internal(db, role.as_deref(), false)
    }

    fn open_internal(db: &'a EmbeddedDatabase, role: Option<&str>, audit_http: bool) -> Result<Self> {
        ensure_app_schema(db)?;
        let catalog_role = match role {
            Some("service_role") | Some("postgres") | Some("helios") | None => None,
            Some(candidate) => {
                let snap = crate::privileges::catalog::snapshot(&db.storage)?;
                snap.role(candidate).map(|_| candidate.to_string())
            }
        };
        let sid = if let Some(ref r) = catalog_role {
            let created = db.create_session(r, IsolationLevel::ReadCommitted)?;
            db.set_session_login_user(created, Some(r.clone()))?;
            created
        } else {
            let created = db.create_session(role.unwrap_or("heliosdb"), IsolationLevel::ReadCommitted)?;
            if role.is_some() {
                db.set_session_login_user(created, None)?;
            }
            created
        };
        if audit_http {
            let _ = db.set_session_surface_override(sid, "http", "token");
        }
        let _ = db.set_session_database_name(sid, "heliosdb");
        if let Ok(lock) = db.session_manager.get_session(sid) {
            let scoped = Arc::clone(&lock.read().scoped);
            db.storage.bind_session_branch(&scoped, "main")?;
        }
        let owner = catalog_role
            .clone()
            .or_else(|| role.map(ToString::to_string))
            .unwrap_or_else(|| "postgres".to_string());
        Ok(Self {
            db,
            sid,
            catalog_role,
            server_rights: false,
            ai_role: None,
            owner,
            own_rows: OwnRows::All,
            audit_http,
        })
    }

    pub fn owner(&self) -> &str {
        &self.owner
    }

    /// The owner of a row this session creates.
    ///
    /// # Errors
    ///
    /// 42501 for a token that names no user.
    pub fn new_owner(&self) -> Result<Value> {
        if self.own_rows == OwnRows::Nobody {
            return Err(Error::sql_state(
                "42501",
                "the token names no user who could own the row",
            ));
        }
        Ok(Value::String(self.owner.clone()))
    }

    /// The condition that keeps a statement on an `hdb_app` table to the rows
    /// of the session's user, written after `keyword` (`WHERE` or `AND`); its
    /// parameter is added to `params`. Every statement that reads, changes or
    /// deletes rows for an HTTP request carries it.
    pub fn own_rows(&self, keyword: &str, params: &mut Vec<Value>) -> String {
        match &self.own_rows {
            OwnRows::All => String::new(),
            OwnRows::Of(user) => {
                params.push(Value::String(user.clone()));
                format!(" {keyword} owner = ${}", params.len())
            }
            OwnRows::Nobody => format!(" {keyword} 1 = 0"),
        }
    }

    pub fn role_for_ai(&self) -> Option<&str> {
        self.ai_role.as_deref().or(self.catalog_role.as_deref())
    }

    pub fn query(&self, sql: &str, params: &[Value]) -> Result<Vec<Tuple>> {
        let _pin = if self.server_rights {
            Some(crate::privileges::request::pin_account("postgres"))
        } else {
            self.catalog_role
                .as_deref()
                .map(crate::privileges::request::pin_account)
        };
        let _own_rights = self
            .server_rights
            .then(crate::privileges::request::with_own_rights);
        let res = self.db.query_params_for_session(self.sid, sql, params);
        if self.audit_http {
            match &res {
                Ok(rows) => record_http_audit(self.sid.0, self.role_for_ai(), sql, "ok", rows.len() as u64),
                Err(err) => {
                    let code = crate::protocol::postgres::handler::sqlstate_for_error(err);
                    record_http_audit(self.sid.0, self.role_for_ai(), sql, code, 0);
                }
            }
        }
        res
    }

    pub fn exec(&self, sql: &str, params: &[Value]) -> Result<u64> {
        let _pin = if self.server_rights {
            Some(crate::privileges::request::pin_account("postgres"))
        } else {
            self.catalog_role
                .as_deref()
                .map(crate::privileges::request::pin_account)
        };
        let _own_rights = self
            .server_rights
            .then(crate::privileges::request::with_own_rights);
        let res = self.db.execute_params_for_session(self.sid, sql, params);
        if self.audit_http {
            match &res {
                Ok(affected) => record_http_audit(self.sid.0, self.role_for_ai(), sql, "ok", *affected),
                Err(err) => {
                    let code = crate::protocol::postgres::handler::sqlstate_for_error(err);
                    record_http_audit(self.sid.0, self.role_for_ai(), sql, code, 0);
                }
            }
        }
        res
    }
}

// ── Value decode helpers ─────────────────────────────────────────────────────

fn val_str(row: &Tuple, idx: usize) -> String {
    match row.values.get(idx) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }
}

fn val_opt_str(row: &Tuple, idx: usize) -> Option<String> {
    match row.values.get(idx) {
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Null) | None => None,
        Some(other) => Some(other.to_string()),
    }
}

fn val_i64(row: &Tuple, idx: usize) -> i64 {
    match row.values.get(idx) {
        Some(Value::Int2(v)) => i64::from(*v),
        Some(Value::Int4(v)) => i64::from(*v),
        Some(Value::Int8(v)) => *v,
        _ => 0,
    }
}

fn val_opt_usize(row: &Tuple, idx: usize) -> Option<usize> {
    match row.values.get(idx) {
        Some(Value::Int2(v)) if *v >= 0 => Some(*v as usize),
        Some(Value::Int4(v)) if *v >= 0 => Some(*v as usize),
        Some(Value::Int8(v)) if *v >= 0 => Some(*v as usize),
        _ => None,
    }
}

pub fn parse_metadata_map(raw: Option<&str>) -> HashMap<String, JsonValue> {
    let Some(s) = raw.filter(|s| !s.is_empty()) else {
        return HashMap::new();
    };
    match serde_json::from_str::<JsonValue>(s) {
        Ok(JsonValue::Object(map)) => map.into_iter().collect(),
        _ => HashMap::new(),
    }
}

pub fn encode_metadata_map(map: &HashMap<String, JsonValue>) -> Value {
    if map.is_empty() {
        Value::Null
    } else {
        let obj: serde_json::Map<String, JsonValue> = map.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        Value::String(JsonValue::Object(obj).to_string())
    }
}

pub fn encode_opt_json(val: Option<&JsonValue>) -> Value {
    match val {
        Some(JsonValue::Null) | None => Value::Null,
        Some(v) => Value::String(v.to_string()),
    }
}

fn decode_vec_f32(raw: Option<&str>) -> Option<Vec<f32>> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    serde_json::from_str::<Vec<f32>>(s).ok()
}

fn encode_vec_f32(vec: Option<&[f32]>) -> Value {
    match vec {
        Some(v) => match serde_json::to_string(v) {
            Ok(s) => Value::String(s),
            Err(_) => Value::Null,
        },
        None => Value::Null,
    }
}

pub fn estimate_tokens(text: &str) -> usize {
    let words = text.split_whitespace().count();
    let chars_div = text.len().div_ceil(4);
    words.max(chars_div)
}

pub fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }
    let mut dot = 0.0f64;
    let mut na = 0.0f64;
    let mut nb = 0.0f64;
    for (x, y) in a.iter().zip(b.iter()) {
        let xf = f64::from(*x);
        let yf = f64::from(*y);
        dot += xf * yf;
        na += xf * xf;
        nb += yf * yf;
    }
    let denom = (na * nb).sqrt();
    if denom <= f64::EPSILON {
        0.0
    } else {
        (dot / denom) as f32
    }
}

/// Split UTF-8 text into `(start_char_offset, end_char_offset, slice)` chunks cleanly on character boundaries.
pub fn split_into_chunks(
    content: &str,
    strategy: &str,
    chunk_size: usize,
    overlap: usize,
    min_chunk_size: Option<usize>,
) -> Vec<(usize, usize, String)> {
    if content.is_empty() {
        return Vec::new();
    }
    let size = chunk_size.max(8);
    let ov = overlap.min(size.saturating_sub(1));
    let min_sz = min_chunk_size.unwrap_or(1);

    let chars: Vec<(usize, char)> = content.char_indices().collect();
    let total_chars = chars.len();
    let slice_chars = |start_c: usize, end_c: usize| -> String {
        let start_b = chars.get(start_c).map_or(content.len(), |(b, _)| *b);
        let end_b = chars.get(end_c).map_or(content.len(), |(b, _)| *b);
        content.get(start_b..end_b).unwrap_or("").to_string()
    };

    let mut out = Vec::new();
    let strat = strategy.trim().to_ascii_lowercase();
    if strat == "paragraph" {
        let mut cursor_b = 0usize;
        for part in content.split("\n\n") {
            let start_b = cursor_b;
            let end_b = start_b.saturating_add(part.len());
            cursor_b = (end_b + 2).min(content.len());
            let trimmed = part.trim();
            if trimmed.len() >= min_sz {
                let start_c = content.get(..start_b).map_or(0, |s| s.chars().count());
                let end_c = start_c + part.chars().count();
                out.push((start_c, end_c, trimmed.to_string()));
            }
        }
        if !out.is_empty() {
            return out;
        }
    }

    let mut start_c = 0usize;
    while start_c < total_chars {
        let mut end_c = (start_c + size).min(total_chars);
        if end_c < total_chars && strat != "fixed" {
            // Snap back to sentence/word boundary if available in the second half of the window.
            let half = start_c + (size / 2);
            let mut snapped = None;
            let mut probe = end_c;
            while probe > half {
                probe -= 1;
                if let Some((_, ch)) = chars.get(probe) {
                    if matches!(ch, '.' | '!' | '?' | '\n') {
                        snapped = Some(probe + 1);
                        break;
                    }
                }
            }
            if snapped.is_none() {
                let mut ws_probe = end_c;
                while ws_probe > half {
                    ws_probe -= 1;
                    if chars.get(ws_probe).is_some_and(|(_, ch)| ch.is_whitespace()) {
                        snapped = Some(ws_probe + 1);
                        break;
                    }
                }
            }
            if let Some(boundary) = snapped {
                end_c = boundary;
            }
        }
        let text = slice_chars(start_c, end_c);
        if text.chars().count() >= min_sz || out.is_empty() {
            out.push((start_c, end_c, text));
        }
        if end_c >= total_chars {
            break;
        }
        let step = end_c.saturating_sub(start_c);
        let retreat = ov.min(step.saturating_sub(1));
        start_c = end_c.saturating_sub(retreat);
    }
    out
}

/// Produce `<mark>...</mark>` snippets around query terms in `content`.
pub fn build_highlights(content: &str, query: &str) -> Vec<String> {
    let terms: Vec<String> = query
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .filter(|t| t.len() >= 2)
        .map(|t| t.to_lowercase())
        .collect();
    if terms.is_empty() || content.is_empty() {
        return Vec::new();
    }
    let lower = content.to_lowercase();
    let mut snippets = Vec::new();
    for term in &terms {
        if let Some(byte_pos) = lower.find(term.as_str()) {
            // Find safe UTF-8 boundaries ~40 bytes before and ~60 bytes after in `content`.
            let mut win_start = byte_pos.saturating_sub(40);
            while win_start > 0 && !content.is_char_boundary(win_start) {
                win_start -= 1;
            }
            let mut win_end = (byte_pos + term.len() + 60).min(content.len());
            while win_end < content.len() && !content.is_char_boundary(win_end) {
                win_end += 1;
            }
            if let Some(window) = content.get(win_start..win_end) {
                // Case-preserving highlight of the first occurrence in `window`.
                let win_lower = window.to_lowercase();
                if let Some(rel) = win_lower.find(term.as_str()) {
                    let match_end = rel + term.len();
                    if window.is_char_boundary(rel) && window.is_char_boundary(match_end) {
                        let before = window.get(..rel).unwrap_or("");
                        let matched = window.get(rel..match_end).unwrap_or("");
                        let after = window.get(match_end..).unwrap_or("");
                        snippets.push(format!("{before}<mark>{matched}</mark>{after}"));
                    }
                }
            }
        }
        if snippets.len() >= 3 {
            break;
        }
    }
    snippets
}

// ── Document Operations ──────────────────────────────────────────────────────

pub fn parse_doc_row(row: &Tuple) -> StoredDocument {
    StoredDocument {
        id: val_str(row, 0),
        collection: val_str(row, 1),
        owner: val_str(row, 2),
        content: val_str(row, 3),
        metadata: parse_metadata_map(val_opt_str(row, 4).as_deref()),
        created_at: val_str(row, 5),
        updated_at: val_str(row, 6),
    }
}

pub fn parse_chunk_row(row: &Tuple) -> StoredChunk {
    let meta_map = parse_metadata_map(val_opt_str(row, 7).as_deref());
    StoredChunk {
        chunk_id: val_str(row, 0),
        doc_id: val_str(row, 1),
        index: val_i64(row, 2).max(0) as usize,
        start_offset: val_i64(row, 3).max(0) as usize,
        end_offset: val_i64(row, 4).max(0) as usize,
        content: val_str(row, 5),
        embedding: decode_vec_f32(val_opt_str(row, 6).as_deref()),
        metadata: (!meta_map.is_empty()).then_some(meta_map),
    }
}

pub fn insert_document_and_chunks(
    sess: &AppSession<'_>,
    collection: &str,
    id: &str,
    content: &str,
    metadata: &HashMap<String, JsonValue>,
    chunk_spec: Option<(&str, usize, usize, Option<usize>)>,
    embed: bool,
) -> Result<(StoredDocument, Option<Vec<StoredChunk>>)> {
    let owner = sess.new_owner()?;
    let now = Utc::now().to_rfc3339();
    // Pre-compute embeddings if requested BEFORE mutating rows so an unconfigured
    // provider fails cleanly with 0A000 (HTTP 422) without leaving partial rows!
    let planned_chunks = chunk_spec.map(|(strat, sz, ov, min_sz)| split_into_chunks(content, strat, sz, ov, min_sz));
    let chunk_embeddings: Option<Vec<Vec<f32>>> = if embed {
        let _pin = sess.role_for_ai().map(crate::privileges::request::pin_account);
        if let Some(ref parts) = planned_chunks {
            let texts: Vec<String> = parts.iter().map(|(_, _, t)| t.clone()).collect();
            if texts.is_empty() {
                Some(Vec::new())
            } else {
                Some(sess.db.ai_runtime.embed_texts(&texts, None)?)
            }
        } else {
            let vec = sess.db.ai_runtime.embed_one(content, None)?;
            Some(vec![vec])
        }
    } else {
        None
    };

    sess.exec(
        "INSERT INTO hdb_app.documents (id, collection, owner, content, metadata, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
        &[
            Value::String(id.to_string()),
            Value::String(collection.to_string()),
            owner.clone(),
            Value::String(content.to_string()),
            encode_metadata_map(metadata),
            Value::String(now.clone()),
            Value::String(now.clone()),
        ],
    )?;

    let stored_chunks = if let Some(parts) = planned_chunks {
        let mut built = Vec::with_capacity(parts.len());
        for (idx, (start_off, end_off, text)) in parts.into_iter().enumerate() {
            let cid = format!("{id}#chunk-{idx}");
            let emb = chunk_embeddings.as_ref().and_then(|all| all.get(idx)).cloned();
            sess.exec(
                "INSERT INTO hdb_app.document_chunks \
                 (chunk_id, doc_id, collection, owner, chunk_index, start_offset, end_offset, content, embedding, metadata) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                &[
                    Value::String(cid.clone()),
                    Value::String(id.to_string()),
                    Value::String(collection.to_string()),
                    owner.clone(),
                    Value::Int4(idx as i32),
                    Value::Int4(start_off as i32),
                    Value::Int4(end_off as i32),
                    Value::String(text.clone()),
                    encode_vec_f32(emb.as_deref()),
                    Value::Null,
                ],
            )?;
            built.push(StoredChunk {
                chunk_id: cid,
                doc_id: id.to_string(),
                index: idx,
                start_offset: start_off,
                end_offset: end_off,
                content: text,
                embedding: emb,
                metadata: None,
            });
        }
        Some(built)
    } else if let Some(mut single_emb) = chunk_embeddings {
        // Store a single full-document embedding chunk when embed=true without explicit chunking.
        if let Some(vec) = single_emb.pop() {
            let cid = format!("{id}#chunk-0");
            let char_len = content.chars().count();
            sess.exec(
                "INSERT INTO hdb_app.document_chunks \
                 (chunk_id, doc_id, collection, owner, chunk_index, start_offset, end_offset, content, embedding, metadata) \
                 VALUES ($1, $2, $3, $4, 0, 0, $5, $6, $7, NULL)",
                &[
                    Value::String(cid),
                    Value::String(id.to_string()),
                    Value::String(collection.to_string()),
                    owner.clone(),
                    Value::Int4(char_len as i32),
                    Value::String(content.to_string()),
                    encode_vec_f32(Some(&vec)),
                ],
            )?;
        }
        None
    } else {
        None
    };

    Ok((
        StoredDocument {
            id: id.to_string(),
            collection: collection.to_string(),
            owner: sess.owner().to_string(),
            content: content.to_string(),
            metadata: metadata.clone(),
            created_at: now.clone(),
            updated_at: now,
        },
        stored_chunks,
    ))
}

pub fn load_document(sess: &AppSession<'_>, collection: Option<&str>, doc_id: &str) -> Result<Option<StoredDocument>> {
    let mut params = vec![Value::String(doc_id.to_string())];
    let in_collection = match collection {
        Some(coll) => {
            params.push(Value::String(coll.to_string()));
            " AND collection = $2"
        }
        None => "",
    };
    let own = sess.own_rows("AND", &mut params);
    let rows = sess.query(
        &format!(
            "SELECT id, collection, owner, content, metadata, created_at, updated_at \
             FROM hdb_app.documents WHERE id = $1{in_collection}{own}"
        ),
        &params,
    )?;
    Ok(rows.first().map(parse_doc_row))
}

pub fn load_document_chunks(sess: &AppSession<'_>, doc_id: &str) -> Result<Vec<StoredChunk>> {
    let mut params = vec![Value::String(doc_id.to_string())];
    let own = sess.own_rows("AND", &mut params);
    let rows = sess.query(
        &format!(
            "SELECT chunk_id, doc_id, chunk_index, start_offset, end_offset, content, embedding, metadata \
             FROM hdb_app.document_chunks WHERE doc_id = $1{own} ORDER BY chunk_index ASC"
        ),
        &params,
    )?;
    Ok(rows.iter().map(parse_chunk_row).collect())
}

pub fn rechunk_stored_document(
    sess: &AppSession<'_>,
    doc: &StoredDocument,
    strategy: &str,
    chunk_size: usize,
    overlap: usize,
    min_chunk_size: Option<usize>,
    embed: bool,
) -> Result<Vec<StoredChunk>> {
    let parts = split_into_chunks(&doc.content, strategy, chunk_size, overlap, min_chunk_size);
    let embeddings = if embed && !parts.is_empty() {
        let _pin = sess.role_for_ai().map(crate::privileges::request::pin_account);
        let texts: Vec<String> = parts.iter().map(|(_, _, t)| t.clone()).collect();
        Some(sess.db.ai_runtime.embed_texts(&texts, None)?)
    } else {
        None
    };

    let mut params = vec![Value::String(doc.id.clone())];
    let own = sess.own_rows("AND", &mut params);
    sess.exec(
        &format!("DELETE FROM hdb_app.document_chunks WHERE doc_id = $1{own}"),
        &params,
    )?;

    let mut out = Vec::with_capacity(parts.len());
    for (idx, (start_off, end_off, text)) in parts.into_iter().enumerate() {
        let cid = format!("{}#chunk-{idx}", doc.id);
        let emb = embeddings.as_ref().and_then(|all| all.get(idx)).cloned();
        sess.exec(
            "INSERT INTO hdb_app.document_chunks \
             (chunk_id, doc_id, collection, owner, chunk_index, start_offset, end_offset, content, embedding, metadata) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NULL)",
            &[
                Value::String(cid.clone()),
                Value::String(doc.id.clone()),
                Value::String(doc.collection.clone()),
                Value::String(doc.owner.clone()),
                Value::Int4(idx as i32),
                Value::Int4(start_off as i32),
                Value::Int4(end_off as i32),
                Value::String(text.clone()),
                encode_vec_f32(emb.as_deref()),
            ],
        )?;
        out.push(StoredChunk {
            chunk_id: cid,
            doc_id: doc.id.clone(),
            index: idx,
            start_offset: start_off,
            end_offset: end_off,
            content: text,
            embedding: emb,
            metadata: None,
        });
    }
    Ok(out)
}

pub fn search_visible_documents(
    sess: &AppSession<'_>,
    collection: Option<&str>,
    query: &str,
    search_type: &str,
    limit: usize,
    filter: Option<&HashMap<String, JsonValue>>,
) -> Result<Vec<(StoredDocument, f32)>> {
    if limit == 0 || query.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut params = Vec::new();
    let condition = match collection {
        Some(coll) => {
            params.push(Value::String(coll.to_string()));
            format!(" WHERE collection = $1{}", sess.own_rows("AND", &mut params))
        }
        None => sess.own_rows("WHERE", &mut params),
    };
    let rows = sess.query(
        &format!(
            "SELECT id, collection, owner, content, metadata, created_at, updated_at \
             FROM hdb_app.documents{condition} ORDER BY created_at ASC, id ASC"
        ),
        &params,
    )?;
    let docs: Vec<StoredDocument> = rows
        .iter()
        .map(parse_doc_row)
        .filter(|d| {
            filter.is_none_or(|flt| {
                flt.iter()
                    .all(|(k, v)| d.metadata.get(k).is_some_and(|actual| actual == v))
            })
        })
        .collect();
    if docs.is_empty() {
        return Ok(Vec::new());
    }

    let mode = search_type.trim().to_ascii_lowercase();
    let bm25 = Bm25Index::new();
    for (slot, doc) in docs.iter().enumerate() {
        bm25.add_document(slot as u64, &doc.content);
    }
    let pool = limit.saturating_mul(4).max(32);
    let bm25_hits = bm25.score(query, Some(pool));

    let want_semantic = mode == "semantic" || (mode != "fulltext" && sess.db.ai_runtime.has_default_embedding());
    if !want_semantic {
        return Ok(bm25_hits
            .into_iter()
            .take(limit)
            .filter_map(|h| docs.get(h.doc_id as usize).cloned().map(|d| (d, h.score as f32)))
            .collect());
    }

    // Semantic or hybrid with configured provider:
    let _pin = sess.role_for_ai().map(crate::privileges::request::pin_account);
    let q_vec = sess.db.ai_runtime.embed_one(query, None)?;
    drop(_pin);

    let mut vec_scored: Vec<(u64, f32)> = Vec::new();
    for (slot, doc) in docs.iter().enumerate() {
        let chunks = load_document_chunks(sess, &doc.id)?;
        let mut best_sim: Option<f32> = None;
        for ch in &chunks {
            if let Some(ref emb) = ch.embedding {
                let sim = cosine_similarity(&q_vec, emb);
                best_sim = Some(best_sim.map_or(sim, |prev| prev.max(sim)));
            }
        }
        if let Some(sim) = best_sim {
            vec_scored.push((slot as u64, sim));
        }
    }
    vec_scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

    if mode == "semantic" {
        return Ok(vec_scored
            .into_iter()
            .take(limit)
            .filter_map(|(slot, sim)| docs.get(slot as usize).cloned().map(|d| (d, sim)))
            .collect());
    }

    // Hybrid RRF (k = 60)
    let bm25_ranked: Vec<u64> = bm25_hits.iter().map(|h| h.doc_id).collect();
    let vec_ranked: Vec<u64> = vec_scored.iter().take(pool).map(|(slot, _)| *slot).collect();
    if vec_ranked.is_empty() {
        return Ok(bm25_hits
            .into_iter()
            .take(limit)
            .filter_map(|h| docs.get(h.doc_id as usize).cloned().map(|d| (d, h.score as f32)))
            .collect());
    }
    let fused = rrf_fuse(&[bm25_ranked, vec_ranked], RrfParams { k: 60.0 });
    Ok(fused
        .into_iter()
        .take(limit)
        .filter_map(|(slot, score)| docs.get(slot as usize).cloned().map(|d| (d, score as f32)))
        .collect())
}

// ── Agent Session Operations ─────────────────────────────────────────────────

pub fn load_session(sess: &AppSession<'_>, session_id: &str) -> Result<Option<StoredSession>> {
    let mut params = vec![Value::String(session_id.to_string())];
    let own = sess.own_rows("AND", &mut params);
    let rows = sess.query(
        &format!(
            "SELECT session_id, owner, token_limit, summarization, summary, metadata, created_at, updated_at \
             FROM hdb_app.agent_sessions WHERE session_id = $1{own}"
        ),
        &params,
    )?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let msg_rows = sess.query(
        &format!("SELECT content FROM hdb_app.agent_messages WHERE session_id = $1{own}"),
        &params,
    )?;
    let message_count = msg_rows.len();
    let token_count: usize = msg_rows.iter().map(|r| estimate_tokens(&val_str(r, 0))).sum();
    Ok(Some(StoredSession {
        session_id: val_str(row, 0),
        owner: val_str(row, 1),
        token_limit: val_opt_usize(row, 2),
        summarization: val_opt_str(row, 3),
        summary: val_opt_str(row, 4),
        metadata: parse_metadata_map(val_opt_str(row, 5).as_deref()),
        created_at: val_str(row, 6),
        updated_at: val_str(row, 7),
        message_count,
        token_count,
    }))
}

pub fn list_visible_sessions(
    sess: &AppSession<'_>,
    limit: usize,
    offset: usize,
) -> Result<(Vec<StoredSession>, usize)> {
    let mut params = Vec::new();
    let own = sess.own_rows("WHERE", &mut params);
    let all_rows = sess.query(
        &format!(
            "SELECT session_id, owner, token_limit, summarization, summary, metadata, created_at, updated_at \
             FROM hdb_app.agent_sessions{own} ORDER BY created_at DESC, session_id ASC"
        ),
        &params,
    )?;
    let total = all_rows.len();
    let mut out = Vec::new();
    for row in all_rows.into_iter().skip(offset).take(limit) {
        let sid = val_str(&row, 0);
        let mut params = vec![Value::String(sid.clone())];
        let own = sess.own_rows("AND", &mut params);
        let msg_rows = sess.query(
            &format!("SELECT content FROM hdb_app.agent_messages WHERE session_id = $1{own}"),
            &params,
        )?;
        let message_count = msg_rows.len();
        let token_count: usize = msg_rows.iter().map(|r| estimate_tokens(&val_str(r, 0))).sum();
        out.push(StoredSession {
            session_id: sid,
            owner: val_str(&row, 1),
            token_limit: val_opt_usize(&row, 2),
            summarization: val_opt_str(&row, 3),
            summary: val_opt_str(&row, 4),
            metadata: parse_metadata_map(val_opt_str(&row, 5).as_deref()),
            created_at: val_str(&row, 6),
            updated_at: val_str(&row, 7),
            message_count,
            token_count,
        });
    }
    Ok((out, total))
}

pub fn append_session_message(
    sess: &AppSession<'_>,
    session_id: &str,
    role: &str,
    content: &str,
    name: Option<&str>,
    function_call: Option<&str>,
    tool_calls: Option<&JsonValue>,
    metadata: Option<&HashMap<String, JsonValue>>,
) -> Result<(i32, AgentMessage)> {
    let existing = load_session(sess, session_id)?
        .ok_or_else(|| Error::query_execution(format!("Session '{session_id}' not found")))?;
    let idx_rows = sess.query(
        "SELECT COALESCE(MAX(msg_index), -1) FROM hdb_app.agent_messages WHERE session_id = $1",
        &[Value::String(session_id.to_string())],
    )?;
    let next_idx = idx_rows.first().map_or(0, |r| val_i64(r, 0) + 1) as i32;
    let msg_id = format!("{session_id}:{next_idx}:{}", uuid::Uuid::new_v4());
    let now = Utc::now().to_rfc3339();
    let emb = if sess.db.ai_runtime.has_default_embedding() && !content.trim().is_empty() {
        let _pin = sess.role_for_ai().map(crate::privileges::request::pin_account);
        sess.db.ai_runtime.embed_one(content, None).ok()
    } else {
        None
    };
    let meta_val = match metadata {
        Some(m) => encode_metadata_map(m),
        None => Value::Null,
    };

    sess.exec(
        "INSERT INTO hdb_app.agent_messages \
         (msg_id, session_id, owner, msg_index, role, content, name, function_call, tool_calls, embedding, metadata, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
        &[
            Value::String(msg_id.clone()),
            Value::String(session_id.to_string()),
            Value::String(existing.owner),
            Value::Int4(next_idx),
            Value::String(role.to_string()),
            Value::String(content.to_string()),
            name.map_or(Value::Null, |n| Value::String(n.to_string())),
            function_call.map_or(Value::Null, |fc| Value::String(fc.to_string())),
            encode_opt_json(tool_calls),
            encode_vec_f32(emb.as_deref()),
            meta_val,
            Value::String(now.clone()),
        ],
    )?;
    let mut params = vec![Value::String(now.clone()), Value::String(session_id.to_string())];
    let own = sess.own_rows("AND", &mut params);
    sess.exec(
        &format!("UPDATE hdb_app.agent_sessions SET updated_at = $1 WHERE session_id = $2{own}"),
        &params,
    )?;

    let meta_json = metadata.map_or_else(
        || json!({}),
        |m| JsonValue::Object(m.iter().map(|(k, v)| (k.clone(), v.clone())).collect()),
    );
    Ok((
        next_idx,
        AgentMessage {
            id: msg_id,
            role: role.to_string(),
            content: content.to_string(),
            created_at: now.clone(),
            name: name.unwrap_or("").to_string(),
            function_call: function_call.map(ToString::to_string),
            tool_calls: tool_calls.cloned(),
            metadata: meta_json,
            timestamp: now,
        },
    ))
}

pub fn load_session_messages_raw(
    sess: &AppSession<'_>,
    session_id: &str,
) -> Result<Vec<(usize, AgentMessage, Option<Vec<f32>>)>> {
    let mut params = vec![Value::String(session_id.to_string())];
    let own = sess.own_rows("AND", &mut params);
    let rows = sess.query(
        &format!(
            "SELECT msg_id, msg_index, role, content, name, function_call, tool_calls, embedding, metadata, \
             created_at FROM hdb_app.agent_messages WHERE session_id = $1{own} ORDER BY msg_index ASC"
        ),
        &params,
    )?;
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        let idx = val_i64(r, 1).max(0) as usize;
        let ts = val_str(r, 9);
        let tc = val_opt_str(r, 6).and_then(|s| serde_json::from_str::<JsonValue>(&s).ok());
        let meta = val_opt_str(r, 8)
            .and_then(|s| serde_json::from_str::<JsonValue>(&s).ok())
            .unwrap_or_else(|| json!({}));
        let emb = decode_vec_f32(val_opt_str(r, 7).as_deref());
        out.push((
            idx,
            AgentMessage {
                id: val_str(r, 0),
                role: val_str(r, 2),
                content: val_str(r, 3),
                created_at: ts.clone(),
                name: val_opt_str(r, 4).unwrap_or_default(),
                function_call: val_opt_str(r, 5),
                tool_calls: tc,
                metadata: meta,
                timestamp: ts,
            },
            emb,
        ));
    }
    Ok(out)
}

pub fn to_agent_session_type(s: StoredSession) -> AgentSession {
    let meta_obj: serde_json::Map<String, JsonValue> = s.metadata.into_iter().collect();
    AgentSession {
        id: s.session_id.clone(),
        name: s.session_id.clone(),
        created_at: s.created_at,
        updated_at: s.updated_at,
        session_id: s.session_id,
        message_count: s.message_count as u32,
        token_count: s.token_count as u32,
        metadata: JsonValue::Object(meta_obj),
    }
}

pub fn to_document_data(doc: StoredDocument, chunks: &[StoredChunk]) -> DocumentData {
    let metadata = (!doc.metadata.is_empty()).then(|| {
        let obj: serde_json::Map<String, JsonValue> = doc.metadata.into_iter().collect();
        JsonValue::Object(obj)
    });
    DocumentData {
        id: doc.id,
        content: doc.content,
        metadata,
        created_at: doc.created_at,
        updated_at: doc.updated_at,
        chunks: chunks.iter().map(|c| c.chunk_id.clone()).collect(),
    }
}

pub fn to_document_metadata(doc: StoredDocument) -> DocumentMetadata {
    let size = doc.content.len();
    let metadata = (!doc.metadata.is_empty()).then(|| {
        let obj: serde_json::Map<String, JsonValue> = doc.metadata.into_iter().collect();
        JsonValue::Object(obj)
    });
    DocumentMetadata {
        id: doc.id,
        size,
        created_at: doc.created_at,
        updated_at: doc.updated_at,
        content: doc.content,
        metadata,
    }
}
